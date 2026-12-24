"""Value-first tests for Milestone 1 WP3: scanner lifecycle, close-time sync, and atomicity."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertCandidate, AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zones
from app.engine.bt7h_signals import (
    BT7H_STRATEGY_ID,
    build_mtf_feature_snapshot,
    compute_bt7h_event_id,
)
from app.engine.indicators import trend_magic
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
)
from app.main import create_app
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService, compute_scanner_405m_closed_corrupted
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import Bt7hHistoricalEventInput, SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import SIGNALR_RECORD_SEPARATOR, SignalRMarketHub, SignalRTickEvent

TEST_PASSWORD_HASH = PasswordHasher().hash("wp3-test-passphrase")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _MutableClock:
    def __init__(self, initial_utc: int) -> None:
        self.now = initial_utc

    def __call__(self) -> int:
        return self.now


class _MockSignalRTransport:
    def __init__(self) -> None:
        self.sent_frames: list[dict[str, Any]] = []
        self.incoming: asyncio.Queue[str | Exception] = asyncio.Queue()
        self.closed = False

    async def send(self, data: str) -> None:
        for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
            if chunk.strip():
                frame = json.loads(chunk)
                self.sent_frames.append(frame)
                if frame.get("protocol") == "json":
                    await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)
                elif (
                    frame.get("target") in {"SubscribeContractQuotes", "SubscribeContractTrades"}
                    and frame.get("invocationId") is not None
                ):
                    comp = {"type": 3, "invocationId": frame["invocationId"]}
                    await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    async def recv(self) -> str:
        item = await self.incoming.get()
        if isinstance(item, Exception):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True
        await self.incoming.put(ConnectionError("mock socket closed"))


class _FakeWsClient:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed = True


def _wire_bars_for_payload(payload: dict[str, Any]) -> list[dict[str, Any]]:
    raw_start = str(payload["startTime"]).replace("Z", "+00:00")
    raw_end = str(payload["endTime"]).replace("Z", "+00:00")
    req_start = int(datetime.fromisoformat(raw_start).timestamp())
    req_end = int(datetime.fromisoformat(raw_end).timestamp())
    unit = int(payload["unit"])
    unit_num = int(payload["unitNumber"])
    step = unit_num * 60 if unit == 2 else unit_num * 3600
    tf = f"{unit_num}m" if unit == 2 else ("1d" if unit == 4 else f"{unit_num}h")
    cursor = first_bucket_open_at_or_after(req_start, tf)
    bars: list[dict[str, Any]] = []
    while cursor + step <= req_end:
        if has_open_session_in_range(cursor, cursor + step):
            bars.append(
                {
                    "t": datetime.fromtimestamp(cursor, tz=UTC).isoformat(),
                    "o": 6000.0,
                    "h": 6002.0,
                    "l": 5998.0,
                    "c": 6001.0,
                    "v": 10.0,
                }
            )
        cursor += step
    return bars


async def _wait_for_condition(
    predicate: Any,
    *,
    timeout_sec: float,
    interval_sec: float = 0.02,
    desc: str,
) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval_sec)
    raise AssertionError(f"Timed out after {timeout_sec:.1f}s waiting for {desc}")


async def test_wp3_f01_scanner_persists_without_ws_and_handles_rollover_and_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: F-01 scanner subscribes all 7 FUT/FX roots independently of WS across rollovers.

    Defect caught: Closing last browser WS tab stopping SignalR hub or partial lookup failing all.
    """
    base_now = _et_ts(2026, 11, 10, 18, 5, 0)
    clock = _MutableClock(base_now)
    contract_state = {
        "suffix": "Z26",
        "fail_mgc": True,
    }

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-scanner-secret-xyz"})
        if request.url.path == "/api/Contract/search":
            body = json.loads(request.content.decode("utf-8"))
            sym = str(body["searchText"]).upper()
            if sym == "MGC" and contract_state["fail_mgc"]:
                return httpx.Response(500, json={"errorMessage": "MGC lookup failed"})
            sfx = contract_state["suffix"]
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.{sym}.{sfx}",
                            "symbolId": f"F.US.{sym}",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                json={"success": True, "bars": _wire_bars_for_payload(payload)},
            )
        return httpx.Response(404)

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        upstream_max_retries=0,
        signalr_reconnect_initial_delay_sec=0.02,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    broadcaster = WsBroadcaster()
    transports: list[_MockSignalRTransport] = []

    async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
        tr = _MockSignalRTransport()
        transports.append(tr)
        return tr

    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(rest_handler)) as up_http:
            auth = TopstepAuthService(settings, up_http)
            await auth.login("alice", "super-secret-api-key", live=False)
            rest = TopstepRestClient(settings, auth, up_http)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.02,
                reconnect_max_delay_sec=0.05,
            )
            stop_calls = 0
            orig_hub_stop = hub.stop

            async def spy_hub_stop() -> None:
                nonlocal stop_calls
                stop_calls += 1
                await orig_hub_stop()

            monkeypatch.setattr(hub, "stop", spy_hub_stop)

            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=hub,
                recovery_timeframes=("1m", "135m", "405m"),
                clock=clock,
            )
            await live_feed.start()
            await live_feed.on_auth_connected()

            wait_timeout = 25.0 if sys.platform == "win32" else 15.0
            await _wait_for_condition(
                lambda: live_feed.feed_state == "LIVE",
                timeout_sec=wait_timeout,
                desc=f"initial scanner LIVE state (last={live_feed.feed_state})",
            )
            assert live_feed.feed_state == "LIVE"

            assert set(live_feed.active_contracts) == {
                "CON.F.US.MES.Z26",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MYM.Z26",
                "CON.F.US.6E.Z26",
                "CON.F.US.6B.Z26",
                "CON.F.US.6A.Z26",
            }
            snap = live_feed.get_status_snapshot()
            assert snap["scanner"]["enabled"] is True
            assert "MGC" in snap["scanner"]["symbol_errors"]
            assert snap["scanner"]["contracts"]["CON.F.US.MES.Z26"]["ready"] is True
            assert "super-secret-api-key" not in json.dumps(snap)

            # Subscribe a browser WS tab on a separate contract (MGC H26), then close the tab.
            ws1 = _FakeWsClient()
            sess = broadcaster.register(ws1)
            await live_feed.subscribe_ws_contract("CON.F.US.MGC.H26")
            broadcaster.subscribe(sess.client_id, "CON.F.US.MGC.H26", "135m")
            assert "CON.F.US.MGC.H26" in live_feed.active_contracts

            await broadcaster.unregister(sess.client_id)
            await live_feed.sync_ws_contracts()
            assert "CON.F.US.MGC.H26" not in live_feed.active_contracts
            assert set(live_feed.active_contracts) == {
                "CON.F.US.MES.Z26",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MYM.Z26",
                "CON.F.US.6E.Z26",
                "CON.F.US.6B.Z26",
                "CON.F.US.6A.Z26",
            }
            assert stop_calls == 0

            # Contract rollover + MGC recovery + mode switch sim -> live
            contract_state["suffix"] = "H27"
            contract_state["fail_mgc"] = False
            await auth.login("alice", "super-secret-api-key", live=True)
            await live_feed.on_auth_connected()
            await _wait_for_condition(
                lambda: (
                    live_feed.feed_state == "LIVE"
                    and "CON.F.US.MGC.H27" in live_feed.active_contracts
                ),
                timeout_sec=wait_timeout,
                desc=(
                    "rollover LIVE state with CON.F.US.MGC.H27 "
                    f"(last_state={live_feed.feed_state}, "
                    f"active={sorted(live_feed.active_contracts)})"
                ),
            )
            assert live_feed.feed_state == "LIVE"

            assert set(live_feed.active_contracts) == {
                "CON.F.US.MES.H27",
                "CON.F.US.MNQ.H27",
                "CON.F.US.MYM.H27",
                "CON.F.US.MGC.H27",
                "CON.F.US.6E.H27",
                "CON.F.US.6B.H27",
                "CON.F.US.6A.H27",
            }
            assert all(
                live_feed.get_status_snapshot()["contracts"][cid]["live_mode"] is True
                for cid in live_feed.active_contracts
            )
            await live_feed.stop()
    finally:
        await broadcaster.close_all()
        sqlite_store.close()


async def test_wp3_f02_shared_close_time_persists_405m_before_135m_signal(
    tmp_path: Path,
) -> None:
    """Contract: At shared close T, 405m persists & watermarks BEFORE 135m signal evaluation runs.

    Defect caught: Ascending TF signaling firing 135m alert logic before 405m bar is in Parquet.
    """
    t_open = _et_ts(2026, 11, 10, 18, 0)  # 405m [18:00, 00:45), 3rd 135m [22:30, 00:45)
    t_135_3 = _et_ts(2026, 11, 10, 22, 30)
    t_next = _et_ts(2026, 11, 11, 0, 45)
    clock = _MutableClock(t_next + 5)

    settings = Settings(data_dir=tmp_path / "data")
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    observed_order: list[str] = []
    saw_405m_persisted_inside_135m = False
    saw_405m_wm_inside_135m = False

    async def on_signal(evt: AggregatedBarEvent, tag: str | None) -> None:
        nonlocal saw_405m_persisted_inside_135m, saw_405m_wm_inside_135m
        observed_order.append(f"{evt.timeframe}:{tag}")
        if evt.timeframe == "135m" and evt.bar.is_closed:
            key_405 = StorageDatasetKey("topstepx", False, evt.contract_id, "405m")
            bars_405 = await parquet_store.read_bars(key_405, start_ts=t_open, end_ts=t_open)
            wm_405 = await sqlite_store.get_watermark(key_405)
            saw_405m_persisted_inside_135m = len(bars_405) == 1 and bars_405[0].is_closed
            saw_405m_wm_inside_135m = wm_405 is not None and wm_405.last_closed_bar_time == t_open

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        ) as up_http:
            auth = TopstepAuthService(settings, up_http)
            rest = TopstepRestClient(settings, auth, up_http)
            agg = BarAggregator(timeframes=("1m", "15m", "45m", "135m", "405m"))
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=agg,
                recovery_timeframes=("1m", "15m", "45m", "135m", "405m"),
                on_bar_signal=on_signal,
                clock=clock,
            )
            cid = "CON.F.US.MES.Z26"
            await svc.set_active_contracts([cid], live_mode=False)
            svc._transition_all_contracts("LIVE", broadcast=False)

            # Seed open 135m & 405m bars via live ticks, then cross 00:45 ET boundary.
            svc.handle_hub_event(
                SignalRTickEvent(cid, False, t_135_3 + 60, 6000.0, 5.0, "GatewayTrade", 1.0)
            )
            await svc.flush_pending_tasks()
            observed_order.clear()

            svc.handle_hub_event(
                SignalRTickEvent(cid, False, t_next + 2, 6005.0, 4.0, "GatewayTrade", 2.0)
            )
            await svc.flush_pending_tasks()

            assert saw_405m_persisted_inside_135m is True
            assert saw_405m_wm_inside_135m is True
            assert observed_order.index("405m:None") < observed_order.index("135m:None")
            assert svc.get_status_snapshot()["contracts"][cid]["last_135m_close_utc"] == t_next
    finally:
        sqlite_store.close()


async def test_wp3_f04_atomic_sqlite_claim_and_rollback_and_d01_states(tmp_path: Path) -> None:
    """Contract: Single SQLite transaction enforces 1st-per-zone reservation and clean rollback.

    Defect caught: Duplicate alerts when outbox is PENDING/FAILED/EXPIRED or partial commit.
    """
    store = SqliteStore(tmp_path / "atomicity.db")
    store.initialize()
    try:
        cid = "CON.F.US.MES.Z26"
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m: list[OHLCVBar] = []
        cur = t0
        for idx in range(22):
            _, b_end = bucket_bounds(cur, "405m", root_symbol="MES")
            if idx == 19:
                bar = OHLCVBar(cur, 6010.0, 6012.0, 5995.0, 5998.0, 100.0, is_closed=True)
            elif idx == 20:
                bar = OHLCVBar(cur, 5999.0, 6012.0, 5998.0, 6010.0, 120.0, is_closed=True)
            else:
                bar = OHLCVBar(
                    cur, 6004.0, 6007.0, 6003.0, 6005.0 + (idx % 3), 90.0, is_closed=True
                )
            bars_405m.append(bar)
            cur = b_end
        zones = compute_bt7h_zones(
            bars_405m,
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            root_symbol="MES",
        )
        low_zone = next(z for z in zones if z.kind == "LOW" and z.status == "ACTIVE")

        b1_time = low_zone.activated_at_close_utc
        _, b1_close = bucket_bounds(b1_time, "135m", root_symbol="MES")
        prev_135 = OHLCVBar(b1_time - 8100, 6006.0, 6007.0, 6001.0, 6002.0, 50.0, is_closed=True)
        curr_135_1 = OHLCVBar(b1_time, 6003.0, 6009.0, 6001.0, 6008.0, 60.0, is_closed=True)
        snap1 = build_mtf_feature_snapshot(
            bars_by_tf={"405m": bars_405m, "135m": [prev_135, curr_135_1]},
            zone=low_zone,
            prev_135m=prev_135,
            curr_135m=curr_135_1,
            trigger_close_utc=b1_close,
            tick_size=0.25,
            root_symbol="MES",
        )
        evt_id_1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            bar_135m_time_utc=curr_135_1.time,
        )

        # Inject a SQLite trigger failure on bt7h_signal_events to prove full rollback.
        with store._lock:
            conn = store._ensure_conn_locked()
            conn.execute(
                """
                CREATE TRIGGER fail_bt7h_event_insert
                BEFORE INSERT ON bt7h_signal_events
                BEGIN
                    SELECT RAISE(ABORT, 'injected mid-transaction failure');
                END;
                """
            )
            conn.commit()

        with pytest.raises(sqlite3.DatabaseError, match="injected mid-transaction failure"):
            await store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id_1,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=cid,
                zone=low_zone,
                case_type="CASE_1_SUPER_REVERSE",
                curr_135m=curr_135_1,
                bar_135m_close_utc=b1_close,
                snapshot=snap1,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=BT7H_CALCULATION_VERSION,
                direction="LONG",
                payload_text="Alert 1",
                created_at_utc=b1_close,
                expires_at_utc=b1_close + 90,
            )

        assert await store.list_bt7h_signal_events() == []
        assert await store.list_outbox_alerts() == []
        assert (
            await store.get_bt7h_zone_claim(
                provider="topstepx",
                live_mode=True,
                contract_id=cid,
                calculation_version=BT7H_CALCULATION_VERSION,
                zone_id=low_zone.zone_id,
            )
            is None
        )

        with store._lock:
            conn = store._ensure_conn_locked()
            conn.execute("DROP TRIGGER fail_bt7h_event_insert")
            conn.commit()

        # First event claims zone + creates outbox row (telegram_sent=False while PENDING).
        res1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_135_1,
            bar_135m_close_utc=b1_close,
            snapshot=snap1,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="Alert 1",
            created_at_utc=b1_close,
            expires_at_utc=b1_close + 90,
        )
        assert res1.claimed_first_in_zone is True
        assert res1.event.is_first_in_zone is True
        assert res1.event.outbox_id is not None
        assert res1.event.telegram_status == "PENDING"
        assert res1.event.telegram_sent is False
        assert res1.outbox_result is not None and res1.outbox_result.inserted is True

        # Even if first outbox transitions to FAILED or EXPIRED, claim stays reserved!
        for idx, terminal in enumerate(("FAILED", "EXPIRED"), start=1):
            if terminal == "FAILED":
                await store.mark_outbox_failed(
                    res1.event.outbox_id, b1_close + 5, "perm fail"
                )
            else:
                with store._lock:
                    c = store._ensure_conn_locked()
                    c.execute(
                        "UPDATE alert_outbox SET status = 'EXPIRED' WHERE id = ?",
                        (res1.event.outbox_id,),
                    )
                    c.commit()

            b_next_t = b1_close + idx * 8100
            _, b_next_close = bucket_bounds(b_next_t, "135m", root_symbol="MES")
            curr_next = OHLCVBar(b_next_t, 6001.0, 6009.0, 6000.0, 6007.0, 55.0, is_closed=True)
            evt_id_n = compute_bt7h_event_id(
                provider="topstepx",
                live_mode=True,
                contract_id=cid,
                calculation_version=BT7H_CALCULATION_VERSION,
                zone_id=low_zone.zone_id,
                bar_135m_time_utc=curr_next.time,
            )
            snap_n = build_mtf_feature_snapshot(
                bars_by_tf={"405m": bars_405m, "135m": [curr_135_1, curr_next]},
                zone=low_zone,
                prev_135m=curr_135_1,
                curr_135m=curr_next,
                trigger_close_utc=b_next_close,
                tick_size=0.25,
                root_symbol="MES",
            )
            res_n = await store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id_n,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=cid,
                zone=low_zone,
                case_type="CASE_3_MEDIUM_REVERSE",
                curr_135m=curr_next,
                bar_135m_close_utc=b_next_close,
                snapshot=snap_n,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=BT7H_CALCULATION_VERSION,
                direction="LONG",
                payload_text="Should not enqueue",
                created_at_utc=b_next_close,
                expires_at_utc=b_next_close + 90,
            )
            assert res_n.claimed_first_in_zone is False
            assert res_n.event.is_first_in_zone is False
            assert res_n.event.outbox_id is None
            assert res_n.outbox_result is None
            assert len(await store.list_outbox_alerts()) == 1

        # When outbox row is DELIVERED, derived telegram_sent flips to True.
        with store._lock:
            c = store._ensure_conn_locked()
            c.execute(
                "UPDATE alert_outbox SET status = 'DELIVERED' WHERE id = ?",
                (res1.event.outbox_id,),
            )
            c.commit()
        fetched = await store.get_bt7h_signal_event(evt_id_1)
        assert fetched is not None
        assert fetched.telegram_status == "DELIVERED"
        assert fetched.telegram_sent is True
        assert len(await store.list_bt7h_signal_events(contract_id=cid)) == 3
    finally:
        store.close()


async def test_wp3_alert_service_complete_405m_validation_and_1st_per_zone_telegram(
    tmp_path: Path,
) -> None:
    """Contract: AlertService ignores partial 15m->405m fragments and sends 1 Telegram per zone.

    Defect caught: Treating partial 15m boundary fragments as closed 405m zones or double-sending.
    """
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 11, 2, 18, 0)
    # Build 2 closed 405m bars forming a BT_7H_LOW zone (bot=5990, top=6010, mid=6000)
    b0_open = t0
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b2_open = bucket_bounds(b1_open, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b2_open, "405m", root_symbol="MES")
    b3_open = b2_end
    _, b3_end = bucket_bounds(b3_open, "405m", root_symbol="MES")

    bar_405_0 = OHLCVBar(b0_open, 6010.0, 6012.0, 5989.0, 5990.0, 500.0, is_closed=True)  # Red
    bar_405_1 = OHLCVBar(b1_open, 5990.0, 6012.0, 5989.0, 6010.0, 600.0, is_closed=True)  # Green

    # Partial 15m fragment inside b2_open (only 2 of 27 15m bars, closing below mid=6000!)
    # Even after b2_end elapses, require_complete_buckets must reject this incomplete 405m bar.
    partial_15m = [
        OHLCVBar(b2_open, 6008.0, 6009.0, 5985.0, 5988.0, 40.0, is_closed=True),
        OHLCVBar(b2_open + 900, 5988.0, 5990.0, 5986.0, 5989.0, 40.0, is_closed=True),
    ]
    # Also seed 27 closed 15m bars inside b1_open so 15m TM warms up cleanly.
    warmup_15m: list[OHLCVBar] = []
    cur_15 = b1_open
    for i in range(27):
        _, end_15 = bucket_bounds(cur_15, "15m", root_symbol="MES")
        warmup_15m.append(
            OHLCVBar(
                cur_15,
                5995.0 + (i % 5),
                6005.0,
                5994.0,
                6001.0 + (i % 4),
                20.0,
                is_closed=True,
            )
        )
        cur_15 = end_15

    # Three 135m bars inside b2_open: prev closes 6002, curr1 sweeps mid=6000 -> 6004 (Case 1),
    # then curr2 closes 5997 and curr3 (in b3_open, while partial_15m covers b2 and future_405_3
    # in b3 has b3_end > t_135_3_end) closes 6003 (Case 3 on same zone -> no 2nd Telegram).
    t_135_0 = b2_open
    _, t_135_1 = bucket_bounds(t_135_0, "135m", root_symbol="MES")
    _, t_135_2 = bucket_bounds(t_135_1, "135m", root_symbol="MES")
    _, t_135_1_end = bucket_bounds(t_135_1, "135m", root_symbol="MES")

    bar_135_0 = OHLCVBar(t_135_0, 6008.0, 6009.0, 6001.0, 6002.0, 100.0, is_closed=True)
    bar_135_1 = OHLCVBar(t_135_1, 6002.0, 6005.0, 5999.0, 6004.0, 110.0, is_closed=True)
    bar_135_2 = OHLCVBar(t_135_2, 6004.0, 6004.5, 5996.0, 5997.0, 115.0, is_closed=True)
    _, t_135_3 = bucket_bounds(t_135_2, "135m", root_symbol="MES")
    _, t_135_3_end = bucket_bounds(t_135_3, "135m", root_symbol="MES")
    bar_135_3 = OHLCVBar(t_135_3, 5997.5, 6004.0, 5997.0, 6003.0, 120.0, is_closed=True)

    # Write a future 405m bar at b3_open (bucket_end b3_end > t_135_3_end) to test causal guard.
    future_405_3 = OHLCVBar(b3_open, 6010.0, 6011.0, 5980.0, 5985.0, 700.0, is_closed=True)

    clock = _MutableClock(t_135_1_end + 5)
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-wp3-secret",
        telegram_chat_id="-100999888777",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    sent_texts: list[str] = []
    sent_payloads: list[dict[str, Any]] = []

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content.decode("utf-8"))
        sent_payloads.append(payload)
        sent_texts.append(payload["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

    try:
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            [bar_405_0, bar_405_1, future_405_3],
            root_symbol="MES",
            now_utc=b3_end + 60,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "15m"),
            [*warmup_15m, *partial_15m],
            root_symbol="MES",
            now_utc=b3_end + 60,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_135_0, bar_135_1],
            root_symbol="MES",
            now_utc=t_135_1_end + 5,
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            # Event 1: CASE_1_SUPER_REVERSE on BT_7H_LOW -> 1 Telegram + 1 DB event
            evt1 = AggregatedBarEvent(cid, True, "135m", bar_135_1, root_symbol="MES")
            res1 = await alert_svc.handle_bar_signal(evt1, tag=None)
            assert len(res1) == 1
            assert res1[0].inserted is True
            stats1 = await alert_svc.process_once()
            assert stats1.delivered == 1
            assert len(sent_texts) == 1
            assert sent_payloads[0].get("parse_mode") == "HTML"
            assert "BT_7H_LOW" in sent_texts[0]
            assert "CASE_1_SUPER_REVERSE" in sent_texts[0]
            assert "<pre>" in sent_texts[0]
            assert "  15m │" in sent_texts[0] and " 405m │" in sent_texts[0]

            # Event 2: While b2_open only has partial_15m (missing closed 405m at b2_open),
            # P2-R04-001 blocks carrying pre-gap LOW zone across missing b2_open -> empty result.
            assert t_135_3_end < b3_end
            clock.now = t_135_3_end + 5
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [bar_135_2, bar_135_3],
                root_symbol="MES",
                now_utc=t_135_3_end + 5,
            )
            evt3 = AggregatedBarEvent(cid, True, "135m", bar_135_3, root_symbol="MES")
            res3_gap = await alert_svc.handle_bar_signal(evt3, tag=None)
            assert res3_gap == []

            # Complete remaining 25 15m bars in b2_open cleanly (> mid=6000) so b2 forms as a
            # complete 405m bucket; future_405_3 at b3_open (b3_end > t_135_3_end) stays excluded
            # causally and Case 3 fires on same zone -> 2nd DB event, still only 1 Telegram.
            rest_b2_15m = [
                OHLCVBar(b2_open + i * 900, 6002.0, 6006.0, 6001.0, 6005.0, 40.0, is_closed=True)
                for i in range(2, 27)
            ]
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "15m"),
                rest_b2_15m,
                root_symbol="MES",
                now_utc=t_135_3_end + 5,
            )
            res3 = await alert_svc.handle_bar_signal(evt3, tag=None)
            assert res3 == []
            await alert_svc.process_once()
            assert len(sent_texts) == 1

            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 2
            assert events[0].case_type == "CASE_1_SUPER_REVERSE"
            assert events[0].is_first_in_zone is True
            assert events[0].telegram_sent is True
            assert events[1].case_type == "CASE_3_MEDIUM_REVERSE"
            assert events[1].is_first_in_zone is False
            assert events[1].telegram_sent is False
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_wp3_scanner_toggle_on_via_app_triggers_contract_discovery(tmp_path: Path) -> None:
    """Contract: Toggling scanner ON via AlertService while authed resolves scanner contracts.

    Defect caught: Scanner toggle enabling AlertEngine without subscribing LiveFeedService.
    """
    search_calls: list[str] = []

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-toggle-test"})
        if request.url.path == "/api/Contract/search":
            body = json.loads(request.content.decode("utf-8"))
            sym = str(body["searchText"]).upper()
            search_calls.append(sym)
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.{sym}.Z26",
                            "symbolId": f"F.US.{sym}",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404)

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        alert_scanner_enabled=False,
        signalr_enabled=False,
    )
    up_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))
    tg_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    try:
        app = create_app(
            settings=settings,
            http_client=up_http,
            telegram_http_client=tg_http,
        )
        async with app.router.lifespan_context(app):
            await app.state.topstep_auth.login("alice", "key", live=False)
            await app.state.live_feed_service.on_auth_connected()
            assert search_calls == []
            assert app.state.live_feed_service.active_contracts == ()

            app.state.alert_service.set_scanner_enabled(True)
            for _ in range(100):
                if len(app.state.live_feed_service.active_contracts) == 7:
                    break
                await asyncio.sleep(0.01)

            assert set(app.state.live_feed_service.active_contracts) == {
                "CON.F.US.MES.Z26",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MYM.Z26",
                "CON.F.US.MGC.Z26",
                "CON.F.US.6E.Z26",
                "CON.F.US.6B.Z26",
                "CON.F.US.6A.Z26",
            }
    finally:
        await tg_http.aclose()
        await up_http.aclose()


async def test_wp3_cold_start_15m_bootstrap_warms_405m_and_alerts_without_405m_parquet(
    tmp_path: Path,
) -> None:
    """Contract: P1-004 cold-start 15m bootstrap warms 405m BT_7H & TM without pre-seeded 405m.

    Defect caught: Cold-start scanner missing 405m history (< 2 bars) or marking ready on failure.
    """
    cid = "CON.F.US.MES.Z26"
    # Anchor at 2026-11-16 09:45 ET (right after 07:30..09:45 135m bar) with 14 days of 15m bars.
    t_now = _et_ts(2026, 11, 16, 9, 46, 0)
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)  # Sunday 18:00..00:45 -> Red
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)  # Monday 00:45..07:30 -> Green
    clock = _MutableClock(t_now)

    # First test: 15m fetch outage keeps scanner_ready=False.
    fail_15m = {"fail": True}

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-boot-test"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {"id": cid, "symbolId": "F.US.MES", "activeContract": True}
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            unit = int(payload["unit"])
            unit_num = int(payload["unitNumber"])
            if unit == 2 and unit_num == 15 and fail_15m["fail"]:
                return httpx.Response(503, json={"errorMessage": "15m history outage"})
            raw_start = str(payload["startTime"]).replace("Z", "+00:00")
            raw_end = str(payload["endTime"]).replace("Z", "+00:00")
            req_start = int(datetime.fromisoformat(raw_start).timestamp())
            req_end = int(datetime.fromisoformat(raw_end).timestamp())
            step = unit_num * 60 if unit == 2 else unit_num * 3600
            tf = f"{unit_num}m" if unit == 2 else ("1d" if unit == 4 else f"{unit_num}h")
            cursor = first_bucket_open_at_or_after(req_start, tf)
            bars: list[dict[str, Any]] = []
            while cursor + step <= req_end:
                if has_open_session_in_range(cursor, cursor + step, root_symbol="MES"):
                    o_p, h_p, l_p, c_p = 6002.0, 6005.0, 6000.5, 6004.0
                    # Form BT_7H_LOW [bot=5990, top=6010, mid=6000] on 15m->405m:
                    if b_zone_405_prev <= cursor < b_zone_405_curr:
                        o_p, h_p, l_p, c_p = 6010.0, 6011.0, 5989.0, 5990.0
                    elif b_zone_405_curr <= cursor < b_curr_135:
                        if cursor >= b_prev_135:
                            o_p, h_p, l_p, c_p = 6002.0, 6011.0, 6001.0, 6010.0
                        else:
                            o_p, h_p, l_p, c_p = 5992.0, 6008.0, 5991.0, 6006.0
                    elif b_curr_135 <= cursor < b_curr_135 + 8100:
                        # 135m trigger bar sweeps mid=6000 and closes bullish at 6004 (Case 1)
                        o_p, h_p, l_p, c_p = 6001.0, 6005.0, 5999.0, 6004.0
                    bars.append(
                        {
                            "t": datetime.fromtimestamp(cursor, tz=UTC).isoformat(),
                            "o": o_p,
                            "h": h_p,
                            "l": l_p,
                            "c": c_p,
                            "v": 25.0,
                        }
                    )
                cursor += step
            limit = int(payload.get("limit", 5000))
            return httpx.Response(200, json={"success": True, "bars": bars[-limit:]})
        return httpx.Response(404)

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-boot-secret",
        telegram_chat_id="-10011223344",
        upstream_max_retries=0,
        signalr_reconnect_initial_delay_sec=0.02,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    sent_texts: list[str] = []
    sent_payloads: list[dict[str, Any]] = []

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content.decode("utf-8"))
        sent_payloads.append(payload)
        sent_texts.append(payload["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

    async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    try:
        up_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
        try:
            auth = TopstepAuthService(settings, up_http)
            await auth.login("alice", "api-key", live=True)
            rest = TopstepRestClient(settings, auth, up_http)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.02,
                reconnect_max_delay_sec=0.05,
            )
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                recovery_timeframes=("1m",),
                on_bar_signal=alert_svc.handle_bar_signal,
                clock=clock,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=14,
                scanner_retry_interval_sec=0.05,
            )
            await live_feed.start()
            await live_feed.on_auth_connected()
            wait_timeout = 25.0 if sys.platform == "win32" else 15.0
            await _wait_for_condition(
                lambda: live_feed.feed_state == "LIVE",
                timeout_sec=wait_timeout,
                desc=f"initial scanner LIVE state (last={live_feed.feed_state})",
            )
            assert live_feed.feed_state == "LIVE"

            # While 15m bootstrap failed, scanner_ready MUST remain False.
            snap_fail = live_feed.get_status_snapshot()
            assert snap_fail["scanner"]["contracts"][cid]["ready"] is False

            # Recover 15m history -> watchdog retries bootstrap -> ready becomes True.
            fail_15m["fail"] = False
            await asyncio.sleep(0.06)
            await live_feed.run_watchdog_tick()
            for _ in range(100):
                if live_feed.get_status_snapshot()["scanner"]["contracts"][cid]["ready"]:
                    break
                await asyncio.sleep(0.01)

            assert live_feed.get_status_snapshot()["scanner"]["contracts"][cid]["ready"] is True
            # No 405m.parquet exists, yet 15m bootstrap warms 405m BT_7H + Trend Magic!
            assert (
                await parquet_store.read_bars(StorageDatasetKey("topstepx", True, cid, "405m"))
                == []
            )

            curr_135 = OHLCVBar(b_curr_135, 6001.0, 6005.0, 5999.0, 6004.0, 225.0, is_closed=True)
            res = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", curr_135, root_symbol="MES"),
                tag=None,
            )
            # bt7h_v3 drops color filter on CASE_5_POST_BREAK, so invalidated HIGH also alerts.
            assert len(res) == 2
            await alert_svc.process_once()
            assert len(sent_texts) == 2
            row_405m = next(
                line for line in sent_texts[0].splitlines() if line.startswith(" 405m │")
            )
            assert "5996" in row_405m
            assert "🟢" in row_405m
            assert "N/A" not in row_405m

            # Independently derive the 405m Trend Magic oracle from the 405m OHLC schedule.
            oracle_405: list[OHLCVBar] = []
            c405 = first_bucket_open_at_or_after(t_now - 14 * 86400, "405m")
            while True:
                _, c405_end = bucket_bounds(c405, "405m", root_symbol="MES")
                if c405_end > b_curr_135:
                    break
                if has_open_session_in_range(c405, c405_end, root_symbol="MES"):
                    if c405 == b_zone_405_prev:
                        oracle_405.append(
                            OHLCVBar(c405, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True)
                        )
                    elif c405 == b_zone_405_curr:
                        oracle_405.append(
                            OHLCVBar(c405, 5992.0, 6011.0, 5991.0, 6010.0, 100.0, is_closed=True)
                        )
                    else:
                        oracle_405.append(
                            OHLCVBar(c405, 6002.0, 6005.0, 6000.5, 6004.0, 100.0, is_closed=True)
                        )
                c405 = c405_end
            expected_tm = trend_magic(oracle_405)[-1]
            assert expected_tm.is_bull is True
            assert expected_tm.value == pytest.approx(5996.0)

            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 2
            assert events[0].tm_405m_dir == "BULL"
            assert events[0].tm_405m_value == pytest.approx(expected_tm.value)
            await live_feed.stop()
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_wp3_quarantine_gaps_and_full_15m_merge_without_truncation(
    tmp_path: Path,
) -> None:
    """Contract: P1-001/P2-002 reject defective coverage & non-adjacent gaps, and merge >=20 bars.

    Defect caught: Bypassing quarantine on event.bar, stitching across gaps, or skipping >=20 merge.
    """
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 11, 2, 18, 0)
    _, b1 = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2 = bucket_bounds(b1, "405m", root_symbol="MES")
    _, b3 = bucket_bounds(b2, "405m", root_symbol="MES")
    _, b4 = bucket_bounds(b3, "405m", root_symbol="MES")

    # Build 22 closed 15m bars -> covers b1 + extra, plus 25 direct 45m/135m bars (>= 20!)
    # and a newer 15m healing window for the latest 135m bar without direct 135m entry.
    t_135_list: list[int] = []
    cur = t0
    for _ in range(25):
        _, c_end = bucket_bounds(cur, "135m", root_symbol="MES")
        t_135_list.append(cur)
        cur = c_end

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-gap-secret",
        telegram_chat_id="-10044556677",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_135_list[-1] + 8200)

    try:
        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            # 1) Non-adjacent 405m bars across an open-session gap must NOT form a fake BT_7H zone.
            gap_405_red = OHLCVBar(t0, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True)
            # Skip b1 (open session!), write b2 as Green:
            gap_405_green = OHLCVBar(b2, 5990.0, 6012.0, 5989.0, 6010.0, 100.0, is_closed=True)
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "405m"),
                [gap_405_red, gap_405_green],
                root_symbol="MES",
                now_utc=clock.now,
            )
            prev_adj = OHLCVBar(
                t_135_list[9], 6005.0, 6006.0, 6001.0, 6002.0, 50.0, is_closed=True
            )
            curr_adj = OHLCVBar(
                t_135_list[10], 6001.0, 6005.0, 5998.0, 6004.0, 60.0, is_closed=True
            )
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [prev_adj, curr_adj],
                root_symbol="MES",
                now_utc=clock.now,
            )
            res_gap_405 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", curr_adj, root_symbol="MES"), tag=None
            )
            assert res_gap_405 == []
            assert await sqlite_store.list_bt7h_signal_events() == []

            # Now fill b1 as Red so [b1, b2] is genuinely adjacent and forms BT_7H_LOW (mid=6000),
            # plus contiguous closed 405m bars through b7 (closing above mid=6000).
            adj_405_bars = [
                OHLCVBar(b1, 6008.0, 6009.0, 5989.0, 5990.0, 100.0, is_closed=True)
            ]
            c_405 = b3
            _, t23_end = bucket_bounds(t_135_list[23], "135m", root_symbol="MES")
            while True:
                _, c_405_end = bucket_bounds(c_405, "405m", root_symbol="MES")
                if c_405_end > t23_end:
                    break
                adj_405_bars.append(
                    OHLCVBar(c_405, 6002.0, 6006.0, 6001.0, 6005.0, 100.0, is_closed=True)
                )
                c_405 = c_405_end
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "405m"),
                adj_405_bars,
                root_symbol="MES",
                now_utc=clock.now,
            )

            # 2) Non-adjacent prev_135m (missing open-session bar before curr) must NOT match.
            # Write >= 22 direct 135m bars ending at idx 21 (skipping idx 22!) + curr at idx 23.
            direct_135_bars = [
                OHLCVBar(
                    t_135_list[i],
                    6002.0 if i != 21 else 5998.0,
                    6005.0,
                    5995.0,
                    6003.0 if i != 21 else 5996.0,
                    50.0,
                    is_closed=True,
                )
                for i in range(22)
            ]
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                direct_135_bars,
                root_symbol="MES",
                now_utc=clock.now,
            )
            # Put a Case-3 candidate at idx 23 (no idx 22 in Parquet!):
            non_adj_curr = OHLCVBar(
                t_135_list[23], 6001.0, 6005.0, 6000.5, 6004.0, 60.0, is_closed=True
            )
            res_non_adj = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", non_adj_curr, root_symbol="MES"), tag=None
            )
            assert res_non_adj == []
            assert await sqlite_store.list_bt7h_signal_events() == []

            # 3) Heal idx 22 ONLY via 15m bars (while direct 135m already has >= 20 bars!)
            # and verify Case 3 now evaluates cleanly because min_direct_before_fallback is gone.
            _, t22_end = bucket_bounds(t_135_list[22], "135m", root_symbol="MES")
            heal_15m: list[OHLCVBar] = []
            c15 = t_135_list[22]
            while c15 < t22_end:
                heal_15m.append(
                    OHLCVBar(c15, 5998.0, 5999.0, 5995.0, 5996.0, 15.0, is_closed=True)
                )
                c15 += 900
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "15m"),
                heal_15m,
                root_symbol="MES",
                now_utc=clock.now,
            )

            # 4) Defective coverage (CORRUPTED on 1m underlying curr, or PROVIDER_GAP on prev_135m)
            # must block evaluation without claiming bt7h_zone_alert_claims.
            key_1m = StorageDatasetKey("topstepx", True, cid, "1m")
            _, curr_end_23 = bucket_bounds(t_135_list[23], "135m", root_symbol="MES")
            await sqlite_store.record_coverage(
                key_1m,
                t_135_list[23],
                t_135_list[23] + 60,
                status="CORRUPTED",
                quarantined_count=1,
            )
            res_corrupt = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", non_adj_curr, root_symbol="MES"), tag=None
            )
            assert res_corrupt == []
            assert await sqlite_store.list_bt7h_signal_events() == []

            # Heal 1m CORRUPTED, then mark PROVIDER_GAP on prev_135m (idx 22) -> still blocked.
            await sqlite_store.record_coverage(
                key_1m,
                t_135_list[23],
                t_135_list[23] + 60,
                status="COMPLETE",
                heal_existing=True,
            )
            key_135 = StorageDatasetKey("topstepx", True, cid, "135m")
            await sqlite_store.record_coverage(
                key_135,
                t_135_list[22],
                t22_end,
                status="PROVIDER_GAP",
                provider_gap=True,
            )
            res_pgap = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", non_adj_curr, root_symbol="MES"), tag=None
            )
            assert res_pgap == []
            assert await sqlite_store.list_bt7h_signal_events() == []

            # Heal idx 22 PROVIDER_GAP -> now >=20 direct 135m + 15m-healed idx 22 merges & fires!
            await sqlite_store.record_coverage(
                key_135,
                t_135_list[22],
                t22_end,
                status="COMPLETE",
                heal_existing=True,
            )
            res_ok = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", non_adj_curr, root_symbol="MES"), tag=None
            )
            assert len(res_ok) == 1
            evts = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(evts) == 1
            assert evts[0].case_type == "CASE_3_MEDIUM_REVERSE"
            assert evts[0].bar_135m_close_utc == curr_end_23
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_wp3_scanner_disable_cleans_up_and_watchdog_recovers_auth_and_rollover(
    tmp_path: Path,
) -> None:
    """Contract: P1-002/P1-003/P2-001/P2-003 disable cleanup, toggle serialization, and watchdog.

    Defect caught: Stale scanner contracts left active on disable, or watchdog skipping retry_login
    / rollover contract discovery.
    """
    state = {"login_ok": False, "suffix": "Z26", "fail_mgc": True}
    base_now = _et_ts(2026, 11, 16, 9, 46, 0)
    clock = _MutableClock(base_now)
    mono_ref = [100.0]

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            if not state["login_ok"]:
                return httpx.Response(503, json={"errorMessage": "Temp auth outage"})
            return httpx.Response(200, json={"success": True, "token": "jwt-wd-test"})
        if request.url.path == "/api/Contract/search":
            body = json.loads(request.content.decode("utf-8"))
            sym = str(body["searchText"]).upper()
            if sym == "MGC" and state["fail_mgc"]:
                return httpx.Response(500, json={"errorMessage": "MGC lookup err"})
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.{sym}.{state['suffix']}",
                            "symbolId": f"F.US.{sym}",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        upstream_max_retries=0,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.02,
        signalr_replaced_reconnect_delay_sec=0.02,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)

    async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    try:
        up_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            # Initial login succeeds, then token ages & fails transiently -> can_retry_login=True.
            state["login_ok"] = True
            await auth.login("alice", "api-key", live=False)
            auth._clear_session_state("Simulated refresh outage", clear_credentials=False)
            assert auth.is_connected is False and auth.can_retry_login is True

            rest = TopstepRestClient(settings, auth, up_http)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.01,
                reconnect_max_delay_sec=0.02,
            )
            alert_svc = AlertService(
                settings,
                AlertEngine(scanner_enabled=True),
                sqlite_store,
                TelegramClient(settings, tg_http),
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                recovery_timeframes=("1m",),
                on_bar_signal=alert_svc.handle_bar_signal,
                clock=clock,
                monotonic_clock=lambda: mono_ref[0],
                scanner_symbols=("MES", "MGC"),
                scanner_bootstrap_days=2,
                scanner_retry_interval_sec=0.5,
                scanner_rollover_interval_sec=10.0,
            )
            alert_svc.set_on_scanner_toggled(live_feed.set_scanner_enabled)
            await live_feed.start()

            # Watchdog tick triggers retry_login() -> on_auth_connected() -> discovers MES.
            await live_feed.run_watchdog_tick()
            for _ in range(100):
                if (
                    live_feed.feed_state == "LIVE"
                    and "CON.F.US.MES.Z26" in live_feed.active_contracts
                ):
                    break
                await asyncio.sleep(0.01)
            assert set(live_feed.active_contracts) == {"CON.F.US.MES.Z26"}
            assert "MGC" in live_feed.get_status_snapshot()["scanner"]["symbol_errors"]

            # MGC recovers -> watchdog retries after scanner_retry_interval_sec and picks up MGC.
            state["fail_mgc"] = False
            mono_ref[0] += 1.0
            await live_feed.run_watchdog_tick()
            for _ in range(100):
                if "CON.F.US.MGC.Z26" in live_feed.active_contracts:
                    break
                await asyncio.sleep(0.01)
            assert set(live_feed.active_contracts) == {"CON.F.US.MES.Z26", "CON.F.US.MGC.Z26"}

            # Unattended contract rollover Z26 -> H27 after scanner_rollover_interval_sec.
            state["suffix"] = "H27"
            mono_ref[0] += 11.0
            await live_feed.run_watchdog_tick()
            for _ in range(100):
                if set(live_feed.active_contracts) == {"CON.F.US.MES.H27", "CON.F.US.MGC.H27"}:
                    break
                await asyncio.sleep(0.01)
            assert set(live_feed.active_contracts) == {"CON.F.US.MES.H27", "CON.F.US.MGC.H27"}

            # Rapid toggle False -> True -> False serializes and leaves zero scanner contracts.
            await live_feed.set_active_contracts(["CON.F.US.MYM.H27"], live_mode=False)
            alert_svc.set_scanner_enabled(False)
            alert_svc.set_scanner_enabled(True)
            alert_svc.set_scanner_enabled(False)
            if alert_svc._scanner_toggle_task is not None:
                await alert_svc._scanner_toggle_task

            snap_off = live_feed.get_status_snapshot()
            assert snap_off["scanner"]["enabled"] is False
            assert snap_off["scanner"]["contracts"] == {}
            assert "CON.F.US.MES.H27" not in live_feed.active_contracts
            assert "CON.F.US.MGC.H27" not in live_feed.active_contracts
            assert "CON.F.US.MYM.H27" in live_feed.active_contracts
            assert snap_off["contracts"]["CON.F.US.MYM.H27"]["scanner_ready"] is False

            # Clearing manual contract and verifying hub stops cleanly when nothing remains.
            await live_feed.set_active_contracts([], live_mode=False)
            assert live_feed.active_contracts == ()
            await live_feed.stop()
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_wp3_405m_active_zone_invalidated_across_mid_and_trailing_gaps(
    tmp_path: Path,
) -> None:
    """Contract: P2-R04-001 clears active 405m zones across mid-stream and trailing 405m gaps.

    Defect caught: Carrying unverified pre-gap BT_7H zones across missing/defective 405m bars
    or missing trailing shared-close 405m buckets blocked by a quarantined 15m sub-bar.
    """
    cid = "CON.F.US.MES.Z26"
    # Mon/Tue sequence in 2026-11:
    # b0: Sun 18:00..Mon 00:45 (Red), b1: Mon 00:45..07:30 (Green -> activates LOW mid=6000)
    # b2: Mon 07:30..14:15 (shared close with 12:00..14:15 135m at 14:15 ET)
    b0 = _et_ts(2026, 11, 15, 18, 0, 0)
    b1 = _et_ts(2026, 11, 16, 0, 45, 0)
    b2 = _et_ts(2026, 11, 16, 7, 30, 0)
    b2_end = _et_ts(2026, 11, 16, 14, 15, 0)
    b3 = _et_ts(2026, 11, 16, 14, 15, 0)
    b3_end = _et_ts(2026, 11, 16, 22, 30, 0)

    def make_bar(
        ts: int, o: float, h: float, low_p: float, c: float, v: float = 10.0
    ) -> OHLCVBar:
        return OHLCVBar(
            time=ts, open=o, high=h, low=low_p, close=c, volume=v, is_closed=True
        )

    async def run_scenario(scenario: str) -> None:
        sub_dir = tmp_path / scenario
        sqlite_store = SqliteStore(sub_dir / "meta.db")
        sqlite_store.initialize()
        settings = Settings(
            data_dir=sub_dir / "data",
            app_password_hash=TEST_PASSWORD_HASH,
            alert_scanner_enabled=True,
            telegram_bot_token="",
            telegram_chat_id="",
        )
        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            tg_client = TelegramClient(settings, tg_http)
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
            k405 = StorageDatasetKey("topstepx", False, cid, "405m")
            k135 = StorageDatasetKey("topstepx", False, cid, "135m")
            k15 = StorageDatasetKey("topstepx", False, cid, "15m")

            # Active BT_7H_LOW: b0 close=5990 (red), b1 close=6010 (green) -> mid=6000
            bars_405 = [
                make_bar(b0, 6010.0, 6011.0, 5989.0, 5990.0),
                make_bar(b1, 5992.0, 6011.0, 5991.0, 6010.0),
            ]
            if scenario in {"mid_missing", "mid_corrupted"}:
                if scenario == "mid_corrupted":
                    # Write corrupted b2 bar that looks bullish, marked CORRUPTED in coverage.
                    bars_405.append(make_bar(b2, 6002.0, 6008.0, 6001.0, 6006.0))
                    await sqlite_store.record_coverage(
                        k405, b2, b2_end, status="CORRUPTED", quarantined_count=1
                    )
                # b3: single bar after gap (cannot verify pre-gap LOW zone across missing/bad b2)
                bars_405.append(make_bar(b3, 6002.0, 6006.0, 6001.0, 6005.0))
                await parquet_store.upsert_bars(k405, bars_405, root_symbol="MES")
                prev_135_ts = _et_ts(2026, 11, 16, 18, 0, 0)
                curr_135_ts = _et_ts(2026, 11, 16, 20, 15, 0)
                prev_135 = make_bar(prev_135_ts, 6003.0, 6008.0, 6002.0, 6007.0)
                curr_135 = make_bar(curr_135_ts, 6002.0, 6006.0, 5999.0, 6005.0)
                await parquet_store.upsert_bars(k135, [prev_135, curr_135], root_symbol="MES")
                trig_bar = curr_135
                trig_close = b3_end
            else:
                # Trailing shared-close gap: b0, b1 clean; b2 missing from 405m and has 26/27
                # clean 15m sub-bars with [07:30, 07:45) quarantined as CORRUPTED.
                await parquet_store.upsert_bars(k405, bars_405, root_symbol="MES")
                bars_15_b2: list[OHLCVBar] = []
                cur_15 = b2
                while cur_15 < b2_end:
                    if cur_15 != b2:
                        bars_15_b2.append(make_bar(cur_15, 6002.0, 6005.0, 6001.0, 6004.0))
                    cur_15 += 900
                await parquet_store.upsert_bars(k15, bars_15_b2, root_symbol="MES")
                await sqlite_store.record_coverage(
                    k15, b2, b2 + 900, status="CORRUPTED", quarantined_count=1
                )
                prev_135 = make_bar(_et_ts(2026, 11, 16, 9, 45, 0), 6002.0, 6008.0, 6001.0, 6006.0)
                curr_135 = make_bar(_et_ts(2026, 11, 16, 12, 0, 0), 6001.0, 6006.0, 5999.0, 6004.0)
                await parquet_store.upsert_bars(k135, [prev_135, curr_135], root_symbol="MES")
                trig_bar = curr_135
                trig_close = b2_end

            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=lambda: trig_close + 5,
            )
            blocked_res = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(
                    contract_id=cid,
                    live_mode=False,
                    root_symbol="MES",
                    timeframe="135m",
                    bar=trig_bar,
                ),
                tag=None,
            )
            assert blocked_res == []
            assert await sqlite_store.list_outbox_alerts() == []
            assert await sqlite_store.list_bt7h_signal_events(limit=10) == []
            with sqlite_store._lock:
                claims = (
                    sqlite_store._ensure_conn_locked()
                    .execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims")
                    .fetchone()[0]
                )
            assert claims == 0

            if scenario == "trailing_quarantined_15m":
                # Heal the quarantined 15m bar so shared 405m b2 forms cleanly -> alert fires!
                await parquet_store.upsert_bars(
                    k15, [make_bar(b2, 6002.0, 6005.0, 6001.0, 6004.0)], root_symbol="MES"
                )
                await sqlite_store.record_coverage(
                    k15, b2, b2 + 900, status="COMPLETE", heal_existing=True
                )
                healed_res = await alert_svc.handle_bar_signal(
                    AggregatedBarEvent(
                        contract_id=cid,
                        live_mode=False,
                        root_symbol="MES",
                        timeframe="135m",
                        bar=trig_bar,
                    ),
                    tag=None,
                )
                assert len(healed_res) == 1
                assert healed_res[0].inserted is True
                with sqlite_store._lock:
                    healed_claims = (
                        sqlite_store._ensure_conn_locked()
                        .execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims")
                        .fetchone()[0]
                    )
                assert healed_claims == 1
        finally:
            await tg_http.aclose()
            await up_http.aclose()
            sqlite_store.close()

    await run_scenario("mid_missing")
    await run_scenario("mid_corrupted")
    await run_scenario("trailing_quarantined_15m")


async def test_wp3_on_auth_connected_mode_switch_races_stop_on_empty_and_jwt_rotation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: P1-001 & P2-F02-003 isolate hub on mode switch, stop on empty, & rotate JWT.

    Defect caught: Stale hub ticks/token_stale race during sim<->live switch, 0-contract
    update_contracts reconnect, stale start() after disconnect, and stale JWT with rollover.
    """
    clock_now = _et_ts(2026, 11, 16, 10, 0, 0)
    transports: list[_MockSignalRTransport] = []
    state: dict[str, Any] = {
        "token": "jwt-sim-1",
        "suffix": "Z26",
        "fail_all_search": False,
        "search_live_barrier": None,
        "search_live_entered": None,
    }
    update_contracts_calls: list[tuple[list[str], bool | None]] = []
    hub_start_observations: list[tuple[bool, tuple[str, ...]]] = []

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        t = _MockSignalRTransport()
        transports.append(t)
        return t

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": state["token"]})
        if request.url.path == "/api/Contract/search":
            body = json.loads(request.content.decode("utf-8"))
            sym = str(body["searchText"]).upper()
            is_live_req = bool(body.get("live", False))
            if (
                is_live_req
                and state["search_live_barrier"] is not None
                and sym == "MES"
            ):
                if state["search_live_entered"] is not None:
                    state["search_live_entered"].set()
                await state["search_live_barrier"].wait()
            if state["fail_all_search"] or sym != "MES":
                return httpx.Response(503, json={"errorMessage": f"{sym} search down"})
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.MES.{state['suffix']}",
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.03,
        signalr_replaced_reconnect_delay_sec=0.03,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.01,
                reconnect_max_delay_sec=0.03,
            )
            orig_update = hub.update_contracts
            orig_start = hub.start

            async def spy_update(
                contracts: list[str], *, live_mode: bool | None = None
            ) -> None:
                update_contracts_calls.append((list(contracts), live_mode))
                await orig_update(contracts, live_mode=live_mode)

            def spy_start() -> asyncio.Task[None]:
                hub_start_observations.append((hub.live_mode, hub.contracts))
                return orig_start()

            monkeypatch.setattr(hub, "update_contracts", spy_update)
            monkeypatch.setattr(hub, "start", spy_start)

            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=2,
                recovery_timeframes=("1m",),
                clock=lambda: clock_now,
            )
            await auth.login("alice", "key-sim", live=False)
            await live_feed.on_auth_connected()
            wait_timeout = 25.0 if sys.platform == "win32" else 15.0
            await _wait_for_condition(
                lambda: live_feed.feed_state == "LIVE",
                timeout_sec=wait_timeout,
                desc=f"initial scanner LIVE state (last={live_feed.feed_state})",
            )
            assert live_feed.feed_state == "LIVE"
            assert live_feed.feed_state == "LIVE"
            assert hub.live_mode is False

            # (a) Watchdog hub_token_stale race during sim -> live switch.
            entered_evt = asyncio.Event()
            release_evt = asyncio.Event()
            state["token"] = "jwt-live-1"
            state["suffix"] = "H27"
            state["search_live_entered"] = entered_evt
            state["search_live_barrier"] = release_evt
            try:
                await auth.login("alice", "key-live", live=True)

                auth_task = asyncio.create_task(live_feed.on_auth_connected())
                try:
                    await asyncio.wait_for(entered_evt.wait(), timeout=2.0)
                    assert hub.is_connected is False
                    assert live_feed.feed_state == "DISCONNECTED"
                    transports_before_wd = len(transports)
                    await asyncio.wait_for(live_feed.run_watchdog_tick(), timeout=1.0)
                    assert hub.is_connected is False
                    assert len(transports) == transports_before_wd
                finally:
                    release_evt.set()
                    await auth_task
                    state["search_live_barrier"] = None
                    state["search_live_entered"] = None
                for _ in range(100):
                    if (
                        live_feed.feed_state == "LIVE"
                        and "CON.F.US.MES.H27" in live_feed.active_contracts
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert live_feed.feed_state == "LIVE"
                assert hub.live_mode is True
                assert (
                    await sqlite_store.list_quality_issues(
                        StorageDatasetKey("topstepx", False, "CON.F.US.MES.Z26", "1m")
                    )
                    == []
                )

                # (b) Mode switch where all scanner lookups fail -> stop hub, no update([])
                update_contracts_calls.clear()
                transports_before_empty = len(transports)
                state["token"] = "jwt-sim-2"
                state["fail_all_search"] = True
                await auth.login("alice", "key-sim-2", live=False)
                await live_feed.on_auth_connected()
                assert live_feed.active_contracts == ()
                assert live_feed.feed_state == "DISCONNECTED"
                assert hub.is_connected is False
                assert len(transports) == transports_before_empty
                assert all(len(c_list) > 0 for c_list, _lm in update_contracts_calls)

                # (c) Reconnect in sim, then on_auth_disconnected + mode-switched on_auth_connected.
                state["fail_all_search"] = False
                state["suffix"] = "Z26"
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if live_feed.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)
                assert set(live_feed.active_contracts) == {"CON.F.US.MES.Z26"}

                await live_feed.on_auth_disconnected()
                assert hub.is_connected is False
                assert live_feed.feed_state == "DISCONNECTED"

                hub_start_observations.clear()
                state["token"] = "jwt-live-2"
                state["suffix"] = "H27"
                await auth.login("alice", "key-live-2", live=True)
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if live_feed.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)
                assert hub_start_observations
                assert all(
                    lm is True and cids == ("CON.F.US.MES.H27",)
                    for lm, cids in hub_start_observations
                )

                # (d) Same-mode rotated JWT re-auth w/ scanner_changed=True reconnects w/ new JWT.
                transports_before_rot = len(transports)
                state["token"] = "jwt-live-3"
                state["suffix"] = "M27"
                await auth.login("alice", "key-live-3", live=True)
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if (
                        live_feed.feed_state == "LIVE"
                        and "CON.F.US.MES.M27" in live_feed.active_contracts
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert live_feed.feed_state == "LIVE"
                assert set(live_feed.active_contracts) == {"CON.F.US.MES.M27"}
                assert len(transports) > transports_before_rot
                assert hub.connected_token_digest == auth.current_token_digest
            finally:
                release_evt.set()
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_bootstrap_15m_honest_readiness_under_defects_and_unaligned_partial(
    tmp_path: Path,
) -> None:
    """Contract: P2-R04-002 keeps scanner_ready=False until >=2 clean complete 405m buckets exist.

    Defect caught: Marking scanner ready on 54-79 unaligned 15m bars (<2 complete 405m buckets)
    or defective CORRUPTED/PROVIDER_GAP/TRUNCATED coverage intervals.
    """
    cid = "CON.F.US.MES.Z26"
    t_now = _et_ts(2026, 11, 16, 14, 20, 0)
    b0 = _et_ts(2026, 11, 15, 18, 0, 0)  # [18:00, 00:45)
    b1 = _et_ts(2026, 11, 16, 0, 45, 0)  # [00:45, 07:30)
    b2 = _et_ts(2026, 11, 16, 7, 30, 0)  # [07:30, 14:15)
    b2_end = _et_ts(2026, 11, 16, 14, 15, 0)

    mode = {"scenario": "unaligned_67"}

    def make_wire_bar(ts: int) -> dict[str, Any]:
        return {
            "t": datetime.fromtimestamp(ts, tz=UTC).isoformat(),
            "o": 6000.0,
            "h": 6002.0,
            "l": 5998.0,
            "c": 6001.0,
            "v": 10.0,
        }

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p2r04002"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {"id": cid, "symbolId": "F.US.MES", "activeContract": True}
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            unit = int(payload["unit"])
            unit_num = int(payload["unitNumber"])
            if unit == 2 and unit_num == 15:
                if mode["scenario"] == "unaligned_67":
                    # 20 bars from b0 tail + 27 bars of b1 + 20 bars from b2 head = 67 bars
                    # -> Only 1 complete 27-bar 405m bucket (b1)!
                    bars: list[dict[str, Any]] = []
                    for i in range(7, 27):
                        bars.append(make_wire_bar(b0 + i * 900))
                    for i in range(27):
                        bars.append(make_wire_bar(b1 + i * 900))
                    for i in range(20):
                        bars.append(make_wire_bar(b2 + i * 900))
                    return httpx.Response(200, json={"success": True, "bars": bars})
                if mode["scenario"] == "corrupted_15m":
                    bars_corrupt: list[dict[str, Any]] = []
                    # Provide 2 complete buckets b1 & b2, plus an invalid bar in b2 to trigger
                    # CORRUPTED coverage across that fetch interval.
                    cur = b1
                    while cur < b2_end:
                        if cur == b2:
                            bars_corrupt.append(
                                {
                                    "t": datetime.fromtimestamp(cur, tz=UTC).isoformat(),
                                    "o": 6000.0,
                                    "h": 5990.0,  # high < low -> quarantined CORRUPTED
                                    "l": 6005.0,
                                    "c": 6001.0,
                                    "v": 10.0,
                                }
                            )
                        else:
                            bars_corrupt.append(make_wire_bar(cur))
                        cur += 900
                    return httpx.Response(200, json={"success": True, "bars": bars_corrupt})
                if mode["scenario"] == "clean_full":
                    cur = b0
                    clean_bars: list[dict[str, Any]] = []
                    while cur < b2_end:
                        if has_open_session_in_range(cur, cur + 900, root_symbol="MES"):
                            clean_bars.append(make_wire_bar(cur))
                        cur += 900
                    return httpx.Response(200, json={"success": True, "bars": clean_bars})
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.03,
        signalr_replaced_reconnect_delay_sec=0.03,
    )
    mono_ref = [100.0]
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.01,
                reconnect_max_delay_sec=0.03,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=2,
                scanner_retry_interval_sec=1.0,
                recovery_timeframes=("1m",),
                clock=lambda: t_now,
                monotonic_clock=lambda: mono_ref[0],
            )
            await auth.login("alice", "key", live=False)
            try:
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if live_feed.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)

                snap_unaligned = live_feed.get_status_snapshot()
                assert snap_unaligned["feed_state"] == "LIVE"
                assert snap_unaligned["contracts"][cid]["scanner_ready"] is False
                assert snap_unaligned["scanner"]["contracts"][cid]["ready"] is False

                # Now test PROVIDER_GAP and TRUNCATED on 15m across b2 (<2 clean 405m buckets).
                key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
                for bad_status, p_gap, trunc in (
                    ("PROVIDER_GAP", True, False),
                    ("TRUNCATED", False, True),
                ):
                    with sqlite_store._lock:
                        conn = sqlite_store._ensure_conn_locked()
                        conn.execute("DELETE FROM coverage_intervals WHERE timeframe = '15m'")
                        conn.commit()
                    await sqlite_store.record_coverage(
                        key_15m,
                        b2,
                        b2_end,
                        status=bad_status,
                        provider_gap=p_gap,
                        truncated=trunc,
                    )
                    await live_feed.trigger_recovery(now_utc=t_now)
                    snap_bad = live_feed.get_status_snapshot()
                    assert snap_bad["contracts"][cid]["scanner_ready"] is False

                # Also verify CORRUPTED 15m fetch keeps scanner_ready=False.
                mode["scenario"] = "corrupted_15m"
                await parquet_store.upsert_bars(key_15m, [], root_symbol="MES")
                with sqlite_store._lock:
                    conn = sqlite_store._ensure_conn_locked()
                    conn.execute("DELETE FROM coverage_intervals WHERE timeframe = '15m'")
                    conn.commit()
                await live_feed.trigger_recovery(now_utc=t_now)
                assert live_feed.get_status_snapshot()["contracts"][cid]["scanner_ready"] is False

                # Heal coverage cleanly -> watchdog retry brings scanner_ready=True.
                mode["scenario"] = "clean_full"
                with sqlite_store._lock:
                    conn = sqlite_store._ensure_conn_locked()
                    conn.execute("DELETE FROM coverage_intervals WHERE timeframe = '15m'")
                    conn.commit()
                mono_ref[0] += 2.0
                await live_feed.run_watchdog_tick()
                for _ in range(100):
                    if live_feed.get_status_snapshot()["contracts"][cid]["scanner_ready"]:
                        break
                    await asyncio.sleep(0.01)
                snap_ready = live_feed.get_status_snapshot()
                assert snap_ready["contracts"][cid]["scanner_ready"] is True
                assert snap_ready["scanner"]["contracts"][cid]["ready"] is True
            finally:
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_telegram_secrets_redacted_in_scanner_status_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: P2-SEC-001 redacts telegram_bot_token and telegram_chat_id in status telemetry.

    Defect caught: Leaking Telegram credentials through scanner_symbol_errors or status API.
    """
    tg_token = "987654321:AAExampleTelegramSecretToken"
    tg_chat = "-1009988776655"
    settings = Settings(
        data_dir=tmp_path / "data",
        telegram_bot_token=tg_token,
        telegram_chat_id=tg_chat,
        signalr_enabled=False,
    )

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-sec-redaction"})
        return httpx.Response(404)

    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)

            async def failing_search(_search_text: str, *, live: bool = False) -> list[Any]:
                raise RuntimeError(f"discovery leak token={tg_token} chat={tg_chat} live={live}")

            monkeypatch.setattr(rest, "search_contracts", failing_search)
            hub = SignalRMarketHub(settings, auth_service=auth)
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
            )
            await auth.login("alice", "api-key-secret", live=False)
            try:
                await live_feed.on_auth_connected()
                snap = live_feed.get_status_snapshot()
                dumped = json.dumps(snap)
                assert tg_token not in dumped
                assert tg_chat not in dumped
                assert (
                    snap["scanner"]["symbol_errors"]["MES"]
                    == "discovery leak token=***REDACTED*** chat=***REDACTED*** live=False"
                )
            finally:
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_resolve_scanner_aborts_when_mode_or_gen_changes_on_hub_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: P1-001 aborts stale scanner registration if mode/gen changes while waiting lock.

    Defect caught: Applying stale eff_live scanner contracts after _hub_lifecycle_lock contention.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    search_done = asyncio.Event()
    update_calls: list[tuple[list[str], bool | None]] = []

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-lock-race"})
        if request.url.path == "/api/Contract/search":
            search_done.set()
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": "CON.F.US.MES.Z26",
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ],
                },
            )
        return httpx.Response(404)

    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(settings, auth_service=auth)

            async def spy_update(
                contracts: list[str], *, live_mode: bool | None = None
            ) -> None:
                update_calls.append((list(contracts), live_mode))

            monkeypatch.setattr(hub, "update_contracts", spy_update)

            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
            )
            await auth.login("alice", "key", live=False)
            await live_feed.start()
            try:
                # Sub-scenario 1: ONLY _generation bumps while waiting on _hub_lifecycle_lock
                # (auth.live remains False).
                search_done.clear()
                async with live_feed._hub_lifecycle_lock:
                    resolve_gen_task = asyncio.create_task(
                        live_feed.resolve_and_register_scanner_contracts(live_mode=False)
                    )
                    await search_done.wait()
                    await asyncio.sleep(0)
                    live_feed._bump_generation_and_cancel_live_tasks()

                assert await resolve_gen_task == {}
                assert update_calls == []
                assert live_feed.active_contracts == ()

                # Sub-scenario 2: ONLY auth.live changes while waiting on _hub_lifecycle_lock
                # (_generation stays unchanged).
                search_done.clear()
                async with live_feed._hub_lifecycle_lock:
                    resolve_mode_task = asyncio.create_task(
                        live_feed.resolve_and_register_scanner_contracts(live_mode=False)
                    )
                    await search_done.wait()
                    await asyncio.sleep(0)
                    await auth.login("alice", "key", live=True)

                assert await resolve_mode_task == {}
                assert update_calls == []
                assert live_feed.active_contracts == ()
            finally:
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_second_trigger_while_first_outbox_pending_claims_zero_extra_outbox(
    tmp_path: Path,
) -> None:
    """Contract: Second signal on same zone while outbox row #1 is PENDING writes zero new outbox.

    Defect caught: Duplicate Telegram outbox enqueue when 1st alert has not yet been delivered.
    """
    cid = "CON.F.US.MES.Z26"
    b0 = _et_ts(2026, 11, 2, 18, 0)
    _, b1 = bucket_bounds(b0, "405m", root_symbol="MES")
    _, b2 = bucket_bounds(b1, "405m", root_symbol="MES")
    t135_0 = b2
    _, t135_1 = bucket_bounds(t135_0, "135m", root_symbol="MES")
    _, t135_2 = bucket_bounds(t135_1, "135m", root_symbol="MES")
    _, t135_1_end = bucket_bounds(t135_1, "135m", root_symbol="MES")
    _, t135_2_end = bucket_bounds(t135_2, "135m", root_symbol="MES")

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-pending-test",
        telegram_chat_id="-10011223344",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            [
                OHLCVBar(b0, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True),
                OHLCVBar(b1, 5992.0, 6011.0, 5991.0, 6010.0, 100.0, is_closed=True),
                OHLCVBar(b2, 6002.0, 6006.0, 6001.0, 6005.0, 100.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        bar0 = OHLCVBar(t135_0, 6008.0, 6009.0, 6001.0, 6002.0, 50.0, is_closed=True)
        bar1 = OHLCVBar(t135_1, 6002.0, 6005.0, 5999.0, 6004.0, 60.0, is_closed=True)
        bar2 = OHLCVBar(t135_2, 6003.0, 6004.0, 5998.0, 6003.0, 65.0, is_closed=True)
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar0, bar1, bar2],
            root_symbol="MES",
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            clock = _MutableClock(t135_1_end + 5)
            alert_svc = AlertService(
                settings,
                AlertEngine(scanner_enabled=True),
                sqlite_store,
                TelegramClient(settings, tg_http),
                TopstepAuthService(settings, up_http),
                parquet_store=parquet_store,
                clock=clock,
            )
            res1 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bar1, root_symbol="MES"),
                tag=None,
            )
            assert len(res1) == 1 and res1[0].inserted is True
            outbox_rows = await sqlite_store.list_outbox_alerts()
            assert len(outbox_rows) == 1 and outbox_rows[0].status == "PENDING"

            # Second trigger while outbox #1 is still PENDING: 0 new outbox rows, 2nd event saved.
            clock.now = t135_2_end + 5
            res2 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bar2, root_symbol="MES"),
                tag=None,
            )
            assert res2 == []
            assert len(await sqlite_store.list_outbox_alerts()) == 1
            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 2
            assert events[0].is_first_in_zone is True and events[0].telegram_status == "PENDING"
            assert events[1].is_first_in_zone is False and events[1].outbox_id is None
            assert events[1].telegram_sent is False
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_wp3_provisional_bar_f03_gate_and_alert_engine_provisional_handling(
    tmp_path: Path,
) -> None:
    """Contract: LiveFeed broadcasts provisional bars without _emit_signal & BT_7H skips them.

    Defect caught: Emitting on_bar_signal for open ticks (breaking F03) or letting BT_7H
    process provisional bars forwarded directly into AlertService.handle_bar_signal.
    """
    cid = "CON.F.US.MES.Z26"
    b0 = _et_ts(2026, 11, 2, 18, 0)
    _, b1 = bucket_bounds(b0, "405m", root_symbol="MES")
    _, b2 = bucket_bounds(b1, "405m", root_symbol="MES")
    t135_0 = b2
    _, t135_1 = bucket_bounds(t135_0, "135m", root_symbol="MES")
    clock = _MutableClock(t135_1 + 30)

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-prov-secret",
        telegram_chat_id="-10011223344",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    broadcaster = WsBroadcaster()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            [
                OHLCVBar(b0, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True),
                OHLCVBar(b1, 5992.0, 6011.0, 5991.0, 6010.0, 100.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            [OHLCVBar(t135_0, 6008.0, 6009.0, 6001.0, 6002.0, 50.0, is_closed=True)],
            root_symbol="MES",
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            rest = TopstepRestClient(settings, auth, up_http)
            engine = AlertEngine(scanner_enabled=True)
            seen_provisional: list[str] = []

            def eval_prov(evt: AggregatedBarEvent) -> list[AlertCandidate]:
                if not evt.bar.is_closed and evt.timeframe == "135m":
                    seen_provisional.append(f"{evt.timeframe}:{evt.bar.close}")
                    return [
                        AlertCandidate(
                            strategy_id="prov-strategy",
                            strategy_version="1",
                            live_mode=evt.live_mode,
                            contract_id=evt.contract_id,
                            root_symbol=evt.root_symbol,
                            timeframe=evt.timeframe,
                            bar_time=evt.bar.time,
                            direction="LONG",
                            reason="Provisional intrabar test",
                        )
                    ]
                return []

            engine.register_evaluator("prov-strategy", eval_prov, allow_provisional=True)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                TelegramClient(settings, tg_http),
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            emitted_to_signal: list[tuple[str, bool]] = []

            async def track_signal(evt: AggregatedBarEvent, tag: str | None) -> None:
                emitted_to_signal.append((evt.timeframe, evt.bar.is_closed))
                await alert_svc.handle_bar_signal(evt, tag)

            ws_client = _FakeWsClient()
            sess = broadcaster.register(ws_client)
            broadcaster.subscribe(sess.client_id, cid, "135m")

            agg = BarAggregator(timeframes=("1m", "15m", "45m", "135m", "405m"))
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                aggregator=agg,
                recovery_timeframes=("1m", "15m", "45m", "135m", "405m"),
                on_bar_signal=track_signal,
                clock=clock,
            )
            await svc.set_active_contracts([cid], live_mode=False)
            svc._transition_all_contracts("LIVE", broadcast=False)

            # (a) Live tick produces provisional open bar -> broadcast via WS, NOT _emit_signal.
            svc.handle_hub_event(
                SignalRTickEvent(cid, False, t135_1 + 10, 5998.0, 2.0, "GatewayTrade", 1.0)
            )
            svc.handle_hub_event(
                SignalRTickEvent(cid, False, t135_1 + 20, 6004.0, 2.0, "GatewayTrade", 2.0)
            )
            await svc.flush_pending_tasks()

            assert emitted_to_signal == []
            for _ in range(50):
                if any(
                    msg.get("type") == "bar_update" and msg.get("timeframe") == "135m"
                    for msg in ws_client.sent
                ):
                    break
                await asyncio.sleep(0.005)
            assert any(
                msg.get("type") == "bar_update"
                and msg.get("timeframe") == "135m"
                and msg.get("bar", {}).get("is_closed") is False
                for msg in ws_client.sent
            )
            assert svc.get_status_snapshot()["contracts"][cid]["last_135m_close_utc"] is None

            # (b) Explicit provisional 135m event to AlertService.handle_bar_signal reaches
            # AlertEngine(allow_provisional=True), while BT_7H ignores provisional bars.
            prov_evt = AggregatedBarEvent(
                contract_id=cid,
                live_mode=False,
                timeframe="135m",
                bar=OHLCVBar(t135_1, 6002.0, 6005.0, 5998.0, 6004.0, 4.0, is_closed=False),
                root_symbol="MES",
            )
            res = await alert_svc.handle_bar_signal(prov_evt, tag=None)
            assert len(res) == 1 and res[0].inserted is True
            assert seen_provisional == ["135m:6004.0"]
            assert await sqlite_store.list_bt7h_signal_events(contract_id=cid) == []
            outbox_rows = await sqlite_store.list_outbox_alerts()
            assert len(outbox_rows) == 1
            assert outbox_rows[0].strategy_id == "prov-strategy"
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        await broadcaster.close_all()
        sqlite_store.close()


async def test_wp3_concurrent_zone_claim_gather_and_idempotent_resend(
    tmp_path: Path,
) -> None:
    """Contract: Concurrent asyncio.gather claim on one zone wins once & resends idempotently.

    Defect caught: Race allowing two concurrent triggers on one zone to enqueue two outboxes.
    """
    cid = "CON.F.US.MES.Z26"
    b0 = _et_ts(2026, 11, 2, 18, 0)
    _, b1 = bucket_bounds(b0, "405m", root_symbol="MES")
    _, b2 = bucket_bounds(b1, "405m", root_symbol="MES")
    zones = compute_bt7h_zones(
        [
            OHLCVBar(b0, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True),
            OHLCVBar(b1, 5992.0, 6011.0, 5991.0, 6010.0, 100.0, is_closed=True),
        ],
        live_mode=True,
        contract_id=cid,
        root_symbol="MES",
    )
    low_zone = next(z for z in zones if z.kind == "LOW")
    t135_1 = b2
    _, t135_1_end = bucket_bounds(t135_1, "135m", root_symbol="MES")
    t135_2 = t135_1_end
    _, t135_2_end = bucket_bounds(t135_2, "135m", root_symbol="MES")

    prev_bar = OHLCVBar(b1, 6003.0, 6005.0, 6001.0, 6002.0, 50.0, is_closed=True)
    curr_1 = OHLCVBar(t135_1, 6002.0, 6005.0, 5999.0, 6004.0, 60.0, is_closed=True)
    curr_2 = OHLCVBar(t135_2, 6003.0, 6004.0, 5998.0, 6003.5, 65.0, is_closed=True)

    snap_1 = build_mtf_feature_snapshot(
        bars_by_tf={"135m": [prev_bar, curr_1], "405m": []},
        zone=low_zone,
        prev_135m=prev_bar,
        curr_135m=curr_1,
        trigger_close_utc=t135_1_end,
        tick_size=0.25,
        root_symbol="MES",
    )
    snap_2 = build_mtf_feature_snapshot(
        bars_by_tf={"135m": [curr_1, curr_2], "405m": []},
        zone=low_zone,
        prev_135m=curr_1,
        curr_135m=curr_2,
        trigger_close_utc=t135_2_end,
        tick_size=0.25,
        root_symbol="MES",
    )
    evt_id_1 = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=low_zone.zone_id,
        bar_135m_time_utc=curr_1.time,
    )
    evt_id_2 = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=low_zone.zone_id,
        bar_135m_time_utc=curr_2.time,
    )

    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        r1, r2 = await asyncio.gather(
            sqlite_store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id_1,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=cid,
                zone=low_zone,
                case_type="CASE_1_SUPER_REVERSE",
                curr_135m=curr_1,
                bar_135m_close_utc=t135_1_end,
                snapshot=snap_1,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=BT7H_CALCULATION_VERSION,
                direction="LONG",
                payload_text="Concurrent claim 1",
                created_at_utc=t135_1_end,
                expires_at_utc=t135_1_end + 90,
            ),
            sqlite_store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id_2,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=cid,
                zone=low_zone,
                case_type="CASE_2_STRONG_REVERSE",
                curr_135m=curr_2,
                bar_135m_close_utc=t135_2_end,
                snapshot=snap_2,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=BT7H_CALCULATION_VERSION,
                direction="LONG",
                payload_text="Concurrent claim 2",
                created_at_utc=t135_2_end,
                expires_at_utc=t135_2_end + 90,
            ),
        )
        assert {r1.claimed_first_in_zone, r2.claimed_first_in_zone} == {True, False}
        outbox_rows = await sqlite_store.list_outbox_alerts()
        assert len(outbox_rows) == 1
        assert len(await sqlite_store.list_bt7h_signal_events(contract_id=cid)) == 2
        claim_rec = await sqlite_store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            claim_group="UNIFIED",
        )
        assert claim_rec is not None and claim_rec.outbox_id == outbox_rows[0].id

        winner = r1 if r1.claimed_first_in_zone else r2
        loser = r2 if winner is r1 else r1
        params_by_event = {
            evt_id_1: ("CASE_1_SUPER_REVERSE", curr_1, t135_1_end, snap_1, "Concurrent claim 1"),
            evt_id_2: ("CASE_2_STRONG_REVERSE", curr_2, t135_2_end, snap_2, "Concurrent claim 2"),
        }

        w_case, w_bar, w_close, w_snap, w_txt = params_by_event[winner.event.event_id]
        resend_winner = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=winner.event.event_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type=w_case,
            curr_135m=w_bar,
            bar_135m_close_utc=w_close,
            snapshot=w_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text=w_txt,
            created_at_utc=w_close,
            expires_at_utc=w_close + 90,
        )
        assert resend_winner.claimed_first_in_zone is False
        assert resend_winner.outbox_result is not None
        assert resend_winner.outbox_result.inserted is False
        assert resend_winner.outbox_result.record.id == claim_rec.outbox_id
        assert resend_winner.event.outbox_id == claim_rec.outbox_id

        l_case, l_bar, l_close, l_snap, l_txt = params_by_event[loser.event.event_id]
        resend_loser = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=loser.event.event_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type=l_case,
            curr_135m=l_bar,
            bar_135m_close_utc=l_close,
            snapshot=l_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text=l_txt,
            created_at_utc=l_close,
            expires_at_utc=l_close + 90,
        )
        assert resend_loser.claimed_first_in_zone is False
        assert resend_loser.outbox_result is None
        assert resend_loser.event.outbox_id is None
        assert len(await sqlite_store.list_outbox_alerts()) == 1
        assert len(await sqlite_store.list_bt7h_signal_events(contract_id=cid)) == 2
    finally:
        sqlite_store.close()


async def test_wp3_watchdog_scanner_refresh_nonblocking_while_search_stalled(
    tmp_path: Path,
) -> None:
    """Contract: P2-R03-001 runs watchdog scanner refresh in background without blocking tick.

    Defect caught: Inline await resolve_and_register_scanner_contracts stalling watchdog loop.
    """
    t_now = _et_ts(2026, 11, 16, 10, 0, 0)
    mono_ref = [100.0]
    clock = _MutableClock(t_now)
    entered_refresh = asyncio.Event()
    release_refresh = asyncio.Event()
    state = {"suffix": "Z26", "stall_search": False}

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-watchdog-nonblock"})
        if request.url.path == "/api/Contract/search":
            if state["stall_search"]:
                entered_refresh.set()
                await release_refresh.wait()
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.MES.{state['suffix']}",
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.03,
        signalr_replaced_reconnect_delay_sec=0.03,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.01,
                reconnect_max_delay_sec=0.03,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=2,
                scanner_retry_interval_sec=0.5,
                scanner_rollover_interval_sec=5.0,
                recovery_timeframes=("1m",),
                clock=clock,
                monotonic_clock=lambda: mono_ref[0],
            )
            await auth.login("alice", "key", live=False)
            try:
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if live_feed.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)
                assert set(live_feed.active_contracts) == {"CON.F.US.MES.Z26"}

                # Stall next Contract/search on rollover tick -> run_watchdog_tick returns fast!
                state["suffix"] = "H27"
                state["stall_search"] = True
                mono_ref[0] += 6.0
                await asyncio.wait_for(live_feed.run_watchdog_tick(), timeout=1.0)
                await asyncio.wait_for(entered_refresh.wait(), timeout=1.0)
                first_task = live_feed._scanner_refresh_task
                assert first_task is not None and not first_task.done()

                # Subsequent tick does not stampede and still stays non-blocking.
                mono_ref[0] += 1.0
                await asyncio.wait_for(live_feed.run_watchdog_tick(), timeout=1.0)
                assert live_feed._scanner_refresh_task is first_task

                # Release search barrier and verify rollover completes cleanly.
                release_refresh.set()
                await asyncio.wait_for(first_task, timeout=2.0)
                assert "CON.F.US.MES.H27" in live_feed.active_contracts
            finally:
                release_refresh.set()
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_scanner_disable_mid_recovery_does_not_strand_browser_contract(
    tmp_path: Path,
) -> None:
    """Contract: P1-001 decoupling ensures set_scanner_enabled(False) never strands browser WS.

    Defect caught: Cancelling _scanner_refresh_task propagating CancelledError into shared
    _recovery_task and leaving remaining browser/manual contracts stranded in RECOVERING.
    """
    cid_browser = "CON.F.US.MGC.Z26"
    cid_scanner = "CON.F.US.MES.Z26"
    t_now = _et_ts(2026, 11, 16, 10, 0, 0)
    mono_ref = [100.0]
    entered_recovery = asyncio.Event()
    release_recovery = asyncio.Event()
    hold_recovery = {"active": False}

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p1001-mid-rec"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": cid_scanner,
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            if hold_recovery["active"] and payload.get("contractId") == cid_scanner:
                entered_recovery.set()
                await release_recovery.wait()
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.03,
        signalr_replaced_reconnect_delay_sec=0.03,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.01,
                reconnect_max_delay_sec=0.03,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=2,
                scanner_rollover_interval_sec=5.0,
                recovery_timeframes=("1m",),
                clock=lambda: t_now,
                monotonic_clock=lambda: mono_ref[0],
            )
            await auth.login("alice", "key", live=False)
            try:
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if live_feed.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)

                # Register a browser WS contract while connected.
                await live_feed.subscribe_ws_contract(cid_browser, live_mode=False)
                for _ in range(100):
                    snap = live_feed.get_status_snapshot()
                    if (
                        live_feed.feed_state == "LIVE"
                        and snap["contracts"].get(cid_browser, {}).get("state") == "LIVE"
                    ):
                        break
                    await asyncio.sleep(0.01)

                # Trigger background scanner refresh + recovery with barrier held on MES;
                # healthy browser contract MGC must stay LIVE uninterrupted (P1-005).
                hold_recovery["active"] = True
                for cid in live_feed.active_contracts:
                    live_feed._contracts[cid].scanner_bootstrapped = False
                mono_ref[0] += 40.0
                await live_feed.run_watchdog_tick()
                await asyncio.wait_for(entered_recovery.wait(), timeout=2.0)
                assert live_feed.get_status_snapshot()["contracts"][cid_browser]["state"] == "LIVE"

                # Disable scanner mid-recovery; must NOT strand browser contract in RECOVERING.
                await live_feed.set_scanner_enabled(False)
                release_recovery.set()

                for _ in range(100):
                    snap_after = live_feed.get_status_snapshot()
                    if (
                        live_feed.feed_state == "LIVE"
                        and snap_after["contracts"].get(cid_browser, {}).get("state") == "LIVE"
                    ):
                        break
                    await asyncio.sleep(0.01)

                final_snap = live_feed.get_status_snapshot()
                assert live_feed.feed_state == "LIVE"
                assert set(live_feed.active_contracts) == {cid_browser}
                assert final_snap["contracts"][cid_browser]["state"] == "LIVE"
                assert final_snap["scanner"]["enabled"] is False
                assert final_snap["scanner"]["contracts"] == {}
            finally:
                release_recovery.set()
                await live_feed.stop()
    finally:
        sqlite_store.close()


async def test_wp3_alert_service_aborts_write_on_mid_await_toggle_or_feed_degradation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: P1-002 aborts SQLite BT_7H/outbox writes if scanner toggles or feed degrades.

    Defect caught: Writing bt7h_signal_events / bt7h_zone_alert_claims / alert_outbox after
    scanner_enabled was disabled/toggled or feed degraded during async Parquet/coverage awaits.
    """
    cid = "CON.F.US.MES.Z26"
    b0 = _et_ts(2026, 11, 2, 18, 0)
    _, b1 = bucket_bounds(b0, "405m", root_symbol="MES")
    _, b2 = bucket_bounds(b1, "405m", root_symbol="MES")
    t135_0 = b2
    _, t135_1 = bucket_bounds(t135_0, "135m", root_symbol="MES")
    _, t135_1_end = bucket_bounds(t135_1, "135m", root_symbol="MES")

    async def run_race(case_name: str) -> None:
        sub_dir = tmp_path / case_name
        settings = Settings(
            data_dir=sub_dir / "data",
            app_password_hash=TEST_PASSWORD_HASH,
            telegram_bot_token="123456:tg-p1002-race",
            telegram_chat_id="-10011223344",
        )
        sqlite_store = SqliteStore(sub_dir / "meta.db")
        sqlite_store.initialize()
        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "405m"),
                [
                    OHLCVBar(b0, 6010.0, 6011.0, 5989.0, 5990.0, 100.0, is_closed=True),
                    OHLCVBar(b1, 5992.0, 6011.0, 5991.0, 6010.0, 100.0, is_closed=True),
                ],
                root_symbol="MES",
            )
            bar0 = OHLCVBar(t135_0, 6008.0, 6009.0, 6001.0, 6002.0, 50.0, is_closed=True)
            bar1 = OHLCVBar(t135_1, 6002.0, 6005.0, 5999.0, 6004.0, 60.0, is_closed=True)
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [bar0, bar1],
                root_symbol="MES",
            )

            live_allowed = {"ok": True}
            alert_svc = AlertService(
                settings,
                AlertEngine(scanner_enabled=True),
                sqlite_store,
                TelegramClient(settings, tg_http),
                TopstepAuthService(settings, up_http),
                parquet_store=parquet_store,
                is_live_alerts_allowed=lambda _cid: live_allowed["ok"],
                clock=lambda: t135_1_end + 5,
            )

            orig_read_bars = parquet_store.read_bars
            entered_read = asyncio.Event()
            release_read = asyncio.Event()
            armed = {"flag": True}

            async def suspended_read_bars(*args: Any, **kwargs: Any) -> list[OHLCVBar]:
                if armed["flag"]:
                    armed["flag"] = False
                    entered_read.set()
                    await release_read.wait()
                return await orig_read_bars(*args, **kwargs)

            monkeypatch.setattr(parquet_store, "read_bars", suspended_read_bars)

            task = asyncio.create_task(
                alert_svc.handle_bar_signal(
                    AggregatedBarEvent(cid, True, "135m", bar1, root_symbol="MES"),
                    tag=None,
                )
            )
            try:
                await asyncio.wait_for(entered_read.wait(), timeout=2.0)
                if case_name == "disable":
                    alert_svc.set_scanner_enabled(False)
                elif case_name == "epoch_flip":
                    alert_svc.set_scanner_enabled(False)
                    alert_svc.set_scanner_enabled(True)
                elif case_name == "degraded":
                    live_allowed["ok"] = False
            finally:
                release_read.set()

            res = await asyncio.wait_for(task, timeout=2.0)
            assert res == []
            assert await sqlite_store.list_outbox_alerts() == []
            assert await sqlite_store.list_bt7h_signal_events(contract_id=cid) == []
            with sqlite_store._lock:
                claims = (
                    sqlite_store._ensure_conn_locked()
                    .execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims")
                    .fetchone()[0]
                )
            assert claims == 0
        finally:
            await tg_http.aclose()
            await up_http.aclose()
            sqlite_store.close()

    await run_race("disable")
    await run_race("epoch_flip")
    await run_race("degraded")


async def test_wp3_mode_switch_prunes_scanner_and_resets_mode_before_rest(
    tmp_path: Path,
) -> None:
    """Contract: P2-F02-001 prunes scanner IDs and resets runtime live_mode before unlocked REST.

    Defect caught: Stale scanner contracts orphaned in _explicit_contracts/_contracts or manual/WS
    contracts left on stale live_mode while on_auth_connected awaits _resolve_scanner_contracts_map.
    """
    t_now = _et_ts(2026, 11, 16, 10, 0, 0)
    entered_search = asyncio.Event()
    release_search = asyncio.Event()
    state: dict[str, Any] = {
        "suffix": "Z26",
        "pause_live_search": False,
        "live_search_calls": 0,
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p2f02001"})
        if request.url.path == "/api/Contract/search":
            body = json.loads(request.content.decode("utf-8"))
            is_live_req = bool(body.get("live", False))
            if is_live_req and state["pause_live_search"]:
                state["live_search_calls"] += 1
                if state["live_search_calls"] == 1:
                    entered_search.set()
                    await release_search.wait()
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {
                            "id": f"CON.F.US.MES.{state['suffix']}",
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200, json={"success": True, "bars": _wire_bars_for_payload(payload)}
            )
        return httpx.Response(404)

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    async def setup_sim_with_manual(
        sub_name: str,
    ) -> tuple[
        SqliteStore,
        httpx.AsyncClient,
        TopstepAuthService,
        LiveFeedService,
    ]:
        sub_dir = tmp_path / sub_name
        settings = Settings(
            data_dir=sub_dir / "data",
            signalr_reconnect_initial_delay_sec=0.01,
            signalr_reconnect_max_delay_sec=0.03,
            signalr_replaced_reconnect_delay_sec=0.03,
        )
        sqlite_store = SqliteStore(sub_dir / "meta.db")
        sqlite_store.initialize()
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        auth = TopstepAuthService(settings, client)
        rest = TopstepRestClient(settings, auth, client)
        hub = SignalRMarketHub(
            settings,
            auth_service=auth,
            ws_factory=ws_factory,
            reconnect_initial_delay_sec=0.01,
            reconnect_max_delay_sec=0.03,
        )
        live_feed = LiveFeedService(
            settings,
            auth,
            rest,
            parquet_store,
            sqlite_store,
            signalr_hub=hub,
            scanner_enabled=True,
            scanner_symbols=("MES",),
            scanner_bootstrap_days=2,
            recovery_timeframes=("1m",),
            clock=lambda: t_now,
        )
        await auth.login("alice", "key-sim", live=False)
        await live_feed.on_auth_connected()
        for _ in range(100):
            if live_feed.feed_state == "LIVE":
                break
            await asyncio.sleep(0.01)
        assert set(live_feed.active_contracts) == {"CON.F.US.MES.Z26"}
        return sqlite_store, client, auth, live_feed

    # (a) set_scanner_enabled(False) mid-search does NOT orphan old Z26 in explicit/contracts.
    entered_search.clear()
    release_search.clear()
    state["suffix"] = "Z26"
    state["pause_live_search"] = True
    state["live_search_calls"] = 0
    s_a, c_a, auth_a, lf_a = await setup_sim_with_manual("case_a")
    try:
        try:
            await auth_a.login("alice", "key-live", live=True)
            t1 = asyncio.create_task(lf_a.on_auth_connected())
            await asyncio.wait_for(entered_search.wait(), timeout=2.0)
            # Before REST returns, Z26 must ALREADY be pruned from _explicit_contracts/_contracts.
            assert "CON.F.US.MES.Z26" not in lf_a._explicit_contracts
            assert "CON.F.US.MES.Z26" not in lf_a._contracts

            t_disable = asyncio.create_task(lf_a.set_scanner_enabled(False))
            await asyncio.sleep(0)
            release_search.set()
            await asyncio.gather(t1, t_disable)
            assert lf_a.active_contracts == ()
            assert lf_a._explicit_contracts == set()
        finally:
            release_search.set()
            await lf_a.stop()
            await c_a.aclose()
    finally:
        s_a.close()

    # (b) Superseding on_auth_connected() mid-search must NOT keep Z26 alongside new M27.
    entered_search.clear()
    release_search.clear()
    state["suffix"] = "Z26"
    state["pause_live_search"] = True
    state["live_search_calls"] = 0
    s_b, c_b, auth_b, lf_b = await setup_sim_with_manual("case_b")
    try:
        try:
            state["suffix"] = "H27"
            await auth_b.login("alice", "key-live-1", live=True)
            t1 = asyncio.create_task(lf_b.on_auth_connected())
            await asyncio.wait_for(entered_search.wait(), timeout=2.0)

            state["suffix"] = "M27"
            await auth_b.login("alice", "key-live-2", live=True)
            t2 = asyncio.create_task(lf_b.on_auth_connected())
            await asyncio.sleep(0)
            release_search.set()
            await asyncio.gather(t1, t2)
            for _ in range(100):
                if (
                    lf_b.feed_state == "LIVE"
                    and set(lf_b.active_contracts) == {"CON.F.US.MES.M27"}
                ):
                    break
                await asyncio.sleep(0.01)
            assert set(lf_b.active_contracts) == {"CON.F.US.MES.M27"}
            assert "CON.F.US.MES.Z26" not in lf_b._explicit_contracts
        finally:
            release_search.set()
            await lf_b.stop()
            await c_b.aclose()
    finally:
        s_b.close()

    # (c) subscribe_ws_contract() mid-search sees pre-reset live_mode==True with zero mismatches.
    entered_search.clear()
    release_search.clear()
    state["suffix"] = "Z26"
    state["pause_live_search"] = True
    state["live_search_calls"] = 0
    s_c, c_c, auth_c, lf_c = await setup_sim_with_manual("case_c")
    try:
        try:
            # Add a pre-existing WS contract in SIM before switching to LIVE.
            await lf_c.subscribe_ws_contract("CON.F.US.MNQ.Z26", live_mode=False)
            assert lf_c._contracts["CON.F.US.MNQ.Z26"].live_mode is False

            state["suffix"] = "H27"
            await auth_c.login("alice", "key-live", live=True)
            t1 = asyncio.create_task(lf_c.on_auth_connected())
            await asyncio.wait_for(entered_search.wait(), timeout=2.0)

            # While search is paused, MNQ already transitioned to live_mode=True, and new WS
            # subscribe + LIVE tick on MGC do NOT quarantine as mismatched_live_mode.
            assert lf_c._contracts["CON.F.US.MNQ.Z26"].live_mode is True
            await lf_c.subscribe_ws_contract("CON.F.US.MGC.Z26")
            assert lf_c._contracts["CON.F.US.MGC.Z26"].live_mode is True
            lf_c.handle_hub_event(
                SignalRTickEvent("CON.F.US.MGC.Z26", True, t_now + 5, 2500.0, 1.0, "Quote", 1.0)
            )
            release_search.set()
            await t1
            for _ in range(100):
                if lf_c.feed_state == "LIVE":
                    break
                await asyncio.sleep(0.01)
            assert set(lf_c.active_contracts) == {
                "CON.F.US.MES.H27",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MGC.Z26",
            }
            assert (
                await s_c.list_quality_issues(
                    StorageDatasetKey("topstepx", False, "CON.F.US.MGC.Z26", "1m")
                )
                == []
            )
            assert (
                await s_c.list_quality_issues(
                    StorageDatasetKey("topstepx", True, "CON.F.US.MGC.Z26", "1m")
                )
                == []
            )
        finally:
            release_search.set()
            await lf_c.stop()
            await c_c.aclose()
    finally:
        s_c.close()


async def test_wp3_stacked_active_zones_beyond_two_and_same_bar_outbox_separation(
    tmp_path: Path,
) -> None:
    """Contract: AlertService evaluates all 3+ active zones (not capped at 2) and two stacked
    zones triggering on the SAME 135m bar produce 2 distinct alert_outbox rows idempotently.

    Defect caught: Evaluating only 1 zone per direction via active_bt7h_zones_at, capping live
    scanner at 2 zones, or colliding on alert_outbox UNIQUE without :zone_id scoping.
    """
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 11, 2, 18, 0)
    b_opens = [t0]
    for _ in range(7):
        _, b_end = bucket_bounds(b_opens[-1], "405m", root_symbol="MES")
        b_opens.append(first_bucket_open_at_or_after(b_end, "405m"))

    # Build 6 closed 405m bars creating 3 stacked active HIGH zones:
    # - HIGH #1 (b1): O=6200, C=6180, mid=6190
    # - HIGH #2 (b3): O=6150, C=6130, mid=6140
    # - HIGH #3 (b5): O=6100, C=6080, mid=6090
    # None of them are invalidated; b6 stays below 6090 so all 3 stay ACTIVE.
    bars_405 = [
        OHLCVBar(b_opens[0], 6190.0, 6202.0, 6188.0, 6201.0, 300.0, is_closed=True),  # Green
        # Red -> HIGH #1 (mid 6190)
        OHLCVBar(b_opens[1], 6200.0, 6201.0, 6179.0, 6180.0, 300.0, is_closed=True),
        OHLCVBar(b_opens[2], 6140.0, 6155.0, 6138.0, 6152.0, 300.0, is_closed=True),  # Green
        # Red -> HIGH #2 (mid 6140)
        OHLCVBar(b_opens[3], 6150.0, 6151.0, 6129.0, 6130.0, 300.0, is_closed=True),
        OHLCVBar(b_opens[4], 6090.0, 6105.0, 6088.0, 6102.0, 300.0, is_closed=True),  # Green
        # Red -> HIGH #3 (mid 6090)
        OHLCVBar(b_opens[5], 6100.0, 6101.0, 6079.0, 6080.0, 300.0, is_closed=True),
        OHLCVBar(b_opens[6], 6080.0, 6085.0, 6075.0, 6078.0, 300.0, is_closed=True),  # Red
    ]
    _, b5_end = bucket_bounds(b_opens[5], "405m", root_symbol="MES")
    assert b5_end == b_opens[6]

    # Inside b_opens[6] (while all 3 HIGHs are ACTIVE), build two 135m bars where curr_135m
    # sweeps high=6195.0 (crossing ALL 3 mids 6090, 6140, 6190) and closes bearish at 6075.0!
    t_135_0 = b_opens[6]
    _, t_135_1 = bucket_bounds(t_135_0, "135m", root_symbol="MES")
    _, t_135_1_end = bucket_bounds(t_135_1, "135m", root_symbol="MES")
    bar_135_0 = OHLCVBar(t_135_0, 6078.0, 6080.0, 6074.0, 6076.0, 100.0, is_closed=True)
    bar_135_1 = OHLCVBar(t_135_1, 6192.0, 6195.0, 6074.0, 6075.0, 150.0, is_closed=True)

    # Seed 15m bars for b_opens[0..5] + t_135_0..t_135_1 so MTF snapshot builds cleanly.
    bars_15m: list[OHLCVBar] = []
    for b_idx in range(6):
        _, b_end = bucket_bounds(b_opens[b_idx], "405m", root_symbol="MES")
        cur_15 = b_opens[b_idx]
        while cur_15 < b_end:
            s_open, s_end = bucket_bounds(cur_15, "15m", root_symbol="MES")
            if has_open_session_in_range(s_open, s_end, root_symbol="MES"):
                bars_15m.append(
                    OHLCVBar(s_open, 6080.0, 6085.0, 6075.0, 6082.0, 20.0, is_closed=True)
                )
            cur_15 = s_end

    clock = _MutableClock(t_135_1_end + 5)
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-wp3-stacked",
        telegram_chat_id="-100999888777",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    sent_texts: list[str] = []

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_texts)}})

    try:
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=clock.now,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=clock.now,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_135_0, bar_135_1],
            root_symbol="MES",
            now_utc=clock.now,
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            evt = AggregatedBarEvent(cid, True, "135m", bar_135_1, root_symbol="MES")
            results = await alert_svc.handle_bar_signal(evt, tag=None)
            assert len(results) == 3
            assert all(r.inserted for r in results)
            assert len({r.record.id for r in results}) == 3
            assert all(
                r.record.strategy_version.startswith(f"{BT7H_CALCULATION_VERSION}:")
                for r in results
            )

            # Re-evaluating the exact same 135m bar must remain strictly idempotent (zero new rows).
            dup_results = await alert_svc.handle_bar_signal(evt, tag=None)
            assert len(dup_results) == 3
            assert all(r.inserted is False for r in dup_results)
            assert {r.record.id for r in dup_results} == {r.record.id for r in results}

            stats = await alert_svc.process_once()
            assert stats.delivered == 3
            assert len(sent_texts) == 3

            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 3
            assert {e.zone_id for e in events} == {
                r.record.strategy_version.split(":", 1)[1] for r in results
            }
            assert all(e.is_first_in_zone and e.telegram_sent for e in events)
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_sqlite_legacy_bt7h_schema_migration_preserves_rows_indexes_and_idempotency(
    tmp_path: Path,
) -> None:
    """Contract: Opening a pre-existing SQLite DB with legacy bt7h_zone_alert_claims (no
    claim_group) and legacy bt7h_signal_events (4-case CHECK constraint) atomically migrates
    both tables, preserves 100% of seeded rows and all 3 indexes, allows CASE_5/CASE_6 inserts
    and independent BREAK claims, and stays idempotent on reopen.

    Defect caught: Legacy DB upgrade dropping rows/indexes, failing to set claim_group='REVERSE',
    blocking CASE_5/CASE_6 inserts with CHECK constraint errors, or failing on repeated reopen.
    """
    db_path = tmp_path / "legacy_meta.db"
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    b135_0 = b1_end
    _, b135_0_end = bucket_bounds(b135_0, "135m", root_symbol="MES")

    legacy_conn = sqlite3.connect(str(db_path))
    try:
        legacy_conn.executescript(
            """
            CREATE TABLE alert_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                strategy_id TEXT NOT NULL,
                strategy_version TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                bar_time INTEGER NOT NULL,
                direction TEXT NOT NULL,
                alert_kind TEXT NOT NULL DEFAULT 'ENTRY',
                payload_text TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('PENDING', 'DELIVERED', 'EXPIRED', 'FAILED')
                ),
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 4,
                created_at_utc INTEGER NOT NULL,
                expires_at_utc INTEGER NOT NULL,
                next_attempt_at_utc INTEGER NOT NULL,
                delivered_at_utc INTEGER,
                updated_at_utc INTEGER NOT NULL,
                last_error TEXT,
                UNIQUE (
                    strategy_id, strategy_version, live_mode,
                    contract_id, timeframe, bar_time, direction
                )
            );
            CREATE TABLE bt7h_zone_alert_claims (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                first_event_id TEXT NOT NULL,
                first_bar_135m_time_utc INTEGER NOT NULL,
                outbox_id INTEGER,
                claimed_at_utc INTEGER NOT NULL,
                UNIQUE (provider, live_mode, contract_id, calculation_version, zone_id)
            );
            CREATE TABLE bt7h_signal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                zone_start_time_utc INTEGER NOT NULL,
                zone_activated_at_close_utc INTEGER NOT NULL,
                zone_bot REAL NOT NULL,
                zone_mid REAL NOT NULL,
                zone_top REAL NOT NULL,
                zone_width_ticks REAL NOT NULL,
                bar_135m_time_utc INTEGER NOT NULL,
                bar_135m_close_utc INTEGER NOT NULL,
                session_bucket_version TEXT NOT NULL,
                ny_session_bucket TEXT NOT NULL CHECK (
                    ny_session_bucket IN ('ASIA', 'LONDON', 'NY_RTH', 'NY_PM')
                ),
                case_type TEXT NOT NULL CHECK (
                    case_type IN (
                        'CASE_1_SUPER_REVERSE',
                        'CASE_2_STRONG_REVERSE',
                        'CASE_3_MEDIUM_REVERSE',
                        'CASE_4_WEAK_REVERSE'
                    )
                ),
                is_first_in_zone INTEGER NOT NULL,
                observed_live INTEGER NOT NULL DEFAULT 0,
                observed_historical INTEGER NOT NULL DEFAULT 0,
                outbox_id INTEGER,
                quality_flags_json TEXT NOT NULL DEFAULT '{}',
                bar_open REAL NOT NULL,
                bar_high REAL NOT NULL,
                bar_low REAL NOT NULL,
                bar_close REAL NOT NULL,
                bar_volume REAL NOT NULL,
                sweep_depth_ticks REAL NOT NULL,
                wick_ratio REAL NOT NULL,
                body_ratio REAL NOT NULL,
                tm_15m_value REAL, tm_15m_dir TEXT, tm_15m_dist_ticks REAL,
                tm_15m_bars_since_flip INTEGER,
                cci_15m REAL, atr_15m REAL, vol_15m REAL,
                vol_sma20_15m REAL, vol_ratio_15m REAL,
                bar_15m_dir TEXT, source_15m_bar_close_utc INTEGER,
                tm_45m_value REAL, tm_45m_dir TEXT, tm_45m_dist_ticks REAL,
                tm_45m_bars_since_flip INTEGER,
                cci_45m REAL, atr_45m REAL, vol_45m REAL,
                vol_sma20_45m REAL, vol_ratio_45m REAL,
                bar_45m_dir TEXT, source_45m_bar_close_utc INTEGER,
                tm_135m_value REAL, tm_135m_dir TEXT, tm_135m_dist_ticks REAL,
                tm_135m_bars_since_flip INTEGER,
                cci_135m REAL, atr_135m REAL, vol_135m REAL,
                vol_sma20_135m REAL, vol_ratio_135m REAL,
                bar_135m_dir TEXT, source_135m_bar_close_utc INTEGER,
                tm_405m_value REAL, tm_405m_dir TEXT, tm_405m_dist_ticks REAL,
                tm_405m_bars_since_flip INTEGER,
                cci_405m REAL, atr_405m REAL, vol_405m REAL,
                vol_sma20_405m REAL, vol_ratio_405m REAL,
                bar_405m_dir TEXT, source_405m_bar_close_utc INTEGER,
                mfe_1bar_ticks REAL, mae_1bar_ticks REAL, horizon_1bar_complete INTEGER,
                mfe_3bar_ticks REAL, mae_3bar_ticks REAL, horizon_3bar_complete INTEGER,
                mfe_6bar_ticks REAL, mae_6bar_ticks REAL, horizon_6bar_complete INTEGER,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE (
                    provider, live_mode, contract_id,
                    calculation_version, zone_id, bar_135m_time_utc
                )
            );
            CREATE INDEX idx_bt7h_signal_events_lookup
                ON bt7h_signal_events (symbol, contract_id, bar_135m_time_utc DESC);
            CREATE INDEX idx_bt7h_signal_events_zone
                ON bt7h_signal_events (
                    provider, live_mode, contract_id, calculation_version, zone_id
                );
            CREATE INDEX idx_bt7h_signal_events_outbox_id
                ON bt7h_signal_events (outbox_id) WHERE outbox_id IS NOT NULL;
            """
        )
        legacy_conn.execute(
            """
            INSERT INTO alert_outbox (
                strategy_id, strategy_version, live_mode, contract_id, timeframe,
                bar_time, direction, alert_kind, payload_text, status,
                attempt_count, max_attempts, created_at_utc, expires_at_utc,
                next_attempt_at_utc, delivered_at_utc, updated_at_utc, last_error
            ) VALUES (
                'bt7h_135m_revert', 'bt7h_v2:z-legacy', 1, 'CON.F.US.MES.Z26', '135m',
                ?, 'LONG', 'ENTRY', 'legacy msg', 'DELIVERED',
                1, 4, ?, ?, ?, ?, ?, NULL
            )
            """,
            (b135_0, b135_0_end, b135_0_end + 90, b135_0_end, b135_0_end, b135_0_end),
        )
        legacy_conn.execute(
            """
            INSERT INTO bt7h_zone_alert_claims (
                provider, live_mode, contract_id, calculation_version, zone_id,
                zone_kind, first_event_id, first_bar_135m_time_utc, outbox_id, claimed_at_utc
            ) VALUES (
                'topstepx', 1, 'CON.F.US.MES.Z26', 'bt7h_v2', 'z-legacy',
                'LOW', 'bt7h-evt-legacy-rev', ?, 1, ?
            )
            """,
            (b135_0, b135_0_end),
        )
        legacy_conn.execute(
            """
            INSERT INTO bt7h_signal_events (
                event_id, provider, live_mode, symbol, contract_id, calculation_version,
                zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
                zone_bot, zone_mid, zone_top, zone_width_ticks,
                bar_135m_time_utc, bar_135m_close_utc, session_bucket_version,
                ny_session_bucket, case_type, is_first_in_zone, observed_live,
                observed_historical, outbox_id, quality_flags_json,
                bar_open, bar_high, bar_low, bar_close, bar_volume,
                sweep_depth_ticks, wick_ratio, body_ratio,
                created_at_utc, updated_at_utc
            ) VALUES (
                'bt7h-evt-legacy-rev', 'topstepx', 1, 'MES', 'CON.F.US.MES.Z26', 'bt7h_v2',
                'z-legacy', 'LOW', ?, ?,
                5990.0, 6000.0, 6010.0, 80.0,
                ?, ?, 'ny_research_v1',
                'ASIA', 'CASE_1_SUPER_REVERSE', 1, 1,
                0, 1, '{}',
                6002.0, 6008.0, 5999.0, 6006.0, 100.0,
                4.0, 0.2, 0.4,
                ?, ?
            )
            """,
            (t0, b1_end, b135_0, b135_0_end, b135_0_end, b135_0_end),
        )
        legacy_conn.commit()
    finally:
        legacy_conn.close()

    store = SqliteStore(db_path)
    store.initialize()
    try:
        # Verify legacy event & claim survived intact with claim_group='REVERSE'
        legacy_ev = await store.get_bt7h_signal_event("bt7h-evt-legacy-rev")
        assert legacy_ev is not None
        assert legacy_ev.case_type == "CASE_1_SUPER_REVERSE"
        assert legacy_ev.telegram_sent is True
        legacy_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
        )
        assert legacy_claim is not None
        assert legacy_claim.claim_group == "REVERSE"
        assert legacy_claim.first_event_id == "bt7h-evt-legacy-rev"

        # Verify all 3 indexes preserved
        raw = sqlite3.connect(str(db_path))
        try:
            idx_names = {
                r[0]
                for r in raw.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' "
                    "AND tbl_name = 'bt7h_signal_events'"
                ).fetchall()
            }
            assert {
                "idx_bt7h_signal_events_lookup",
                "idx_bt7h_signal_events_zone",
                "idx_bt7h_signal_events_outbox_id",
            }.issubset(idx_names)
        finally:
            raw.close()

        # Verify CASE_6_CLOSE_BREAK + BREAK claim works on same z-legacy zone
        from app.engine.bt7h import BT7HZone

        z_legacy = BT7HZone(
            zone_id="z-legacy",
            kind="LOW",
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            bar1_time_utc=t0,
            bar2_time_utc=t0,
            activated_at_close_utc=b1_end,
            invalidated_at_close_utc=b2_end,
            closed_by_bar_time_utc=b1_end,
            bot=5990.0,
            mid=6000.0,
            top=6010.0,
            status="CLOSED",
        )
        b_c6 = OHLCVBar(
            time=b2_end - 8_100,
            open=5995.0,
            high=5999.0,
            low=5993.0,
            close=5998.0,
            volume=100.0,
            is_closed=True,
        )
        b_prev = OHLCVBar(
            time=b_c6.time - 8_100,
            open=5998.0,
            high=5999.0,
            low=5994.0,
            close=5996.0,
            volume=100.0,
            is_closed=True,
        )
        b15 = [
            OHLCVBar(
                time=b1_end + i * 900,
                open=6000.0,
                high=6002.0,
                low=5998.0,
                close=6000.0,
                volume=10.0,
                is_closed=True,
            )
            for i in range(60)
        ]
        b45 = [
            OHLCVBar(
                time=b1_end + i * 2700,
                open=6000.0,
                high=6002.0,
                low=5998.0,
                close=6000.0,
                volume=10.0,
                is_closed=True,
            )
            for i in range(20)
        ]
        b405 = [
            OHLCVBar(
                time=t0,
                open=6005.0,
                high=6006.0,
                low=5998.0,
                close=6000.0,
                volume=10.0,
                is_closed=True,
            ),
            OHLCVBar(
                time=b1_end,
                open=6005.0,
                high=6006.0,
                low=5994.0,
                close=5998.0,
                volume=10.0,
                is_closed=True,
            ),
        ]
        snap = build_mtf_feature_snapshot(
            bars_by_tf={"15m": b15, "45m": b45, "135m": [b_prev, b_c6], "405m": b405},
            zone=z_legacy,
            prev_135m=b_prev,
            curr_135m=b_c6,
            trigger_close_utc=b2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        brk_res = await store.record_bt7h_live_event_and_claim_outbox(
            event_id="bt7h-evt-legacy-brk",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=z_legacy,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_c6,
            bar_135m_close_utc=b2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="break msg",
            created_at_utc=b2_end,
            expires_at_utc=b2_end + 90,
        )
        assert brk_res.claimed_first_in_zone is True
        assert brk_res.claim.claim_group == "BREAK"
        assert brk_res.outbox_result is not None
        assert (
            brk_res.outbox_result.record.strategy_version
            == f"{BT7H_CALCULATION_VERSION}:z-legacy:break"
        )
    finally:
        store.close()

    # Re-open to verify migration idempotency
    store2 = SqliteStore(db_path)
    store2.initialize()
    try:
        assert len(await store2.list_bt7h_signal_events(zone_id="z-legacy")) == 2
        rev_claim = await store2.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="REVERSE",
        )
        brk_claim = await store2.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="BREAK",
        )
        assert rev_claim is not None and rev_claim.first_event_id == "bt7h-evt-legacy-rev"
        assert brk_claim is not None and brk_claim.first_event_id == "bt7h-evt-legacy-brk"
    finally:
        store2.close()


async def test_wp3_bt7h_per_zone_one_reverse_plus_one_break_claim_and_outbox(
    tmp_path: Path,
) -> None:
    """Contract: Every BT_7H zone may independently claim at most 1 REVERSE Telegram alert
    and at most 1 BREAK Telegram alert (CASE_6 followed by CASE_5 sends 1 Break Telegram
    while logging both rows in bt7h_signal_events), and pre-upgrade REVERSE formation reclaim
    never affects BREAK claims.

    Defect caught: BREAK claim blocked by existing REVERSE claim, second BREAK event sending
    duplicate Telegram, or outbox strategy_version collision between REVERSE and BREAK.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    from app.engine.bt7h import BT7HZone

    zone = BT7HZone(
        zone_id="z-rev-and-brk",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=b2_end,
        closed_by_bar_time_utc=b1_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    b_rev = OHLCVBar(
        time=b1_end,
        open=6002.0,
        high=6008.0,
        low=5999.0,
        close=6006.0,
        volume=100.0,
        is_closed=True,
    )
    _, b_rev_end = bucket_bounds(b_rev.time, "135m", root_symbol="MES")
    b_c6 = OHLCVBar(
        time=b2_end - 8_100,
        open=5996.0,
        high=5999.0,
        low=5992.0,
        close=5998.0,
        volume=100.0,
        is_closed=True,
    )
    b_c5 = OHLCVBar(
        time=b2_end,
        open=5998.0,
        high=6000.0,
        low=5996.0,
        close=6000.0,
        volume=100.0,
        is_closed=True,
    )
    _, b_c5_end = bucket_bounds(b_c5.time, "135m", root_symbol="MES")

    b15 = [
        OHLCVBar(
            time=b1_end + i * 900,
            open=6000.0,
            high=6002.0,
            low=5998.0,
            close=6000.0,
            volume=10.0,
            is_closed=True,
        )
        for i in range(5)
    ]
    b45 = [
        OHLCVBar(
            time=b1_end + i * 2700,
            open=6000.0,
            high=6002.0,
            low=5998.0,
            close=6000.0,
            volume=10.0,
            is_closed=True,
        )
        for i in range(3)
    ]
    b405 = [
        OHLCVBar(
            time=t0,
            open=6005.0,
            high=6006.0,
            low=5998.0,
            close=6000.0,
            volume=10.0,
            is_closed=True,
        )
    ]

    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        snap_rev = build_mtf_feature_snapshot(
            bars_by_tf={"15m": b15, "45m": b45, "135m": [b_rev], "405m": b405},
            zone=zone,
            prev_135m=b_rev,
            curr_135m=b_rev,
            trigger_close_utc=b_rev_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        res_rev = await store.record_bt7h_live_event_and_claim_outbox(
            event_id="evt-rev-1",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=b_rev,
            bar_135m_close_utc=b_rev_end,
            snapshot=snap_rev,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version="bt7h_v2",
            direction="LONG",
            payload_text="rev alert",
            created_at_utc=b_rev_end,
            expires_at_utc=b_rev_end + 90,
        )
        assert res_rev.claimed_first_in_zone is True
        assert res_rev.claim.claim_group == "REVERSE"
        assert res_rev.outbox_result is not None
        assert (
            res_rev.outbox_result.record.strategy_version
            == f"bt7h_v2:{zone.zone_id}"
        )

        # CASE_6_CLOSE_BREAK on same zone claims independent BREAK alert
        res_c6 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id="evt-brk-c6",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_c6,
            bar_135m_close_utc=b2_end,
            snapshot=snap_rev,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version="bt7h_v2",
            direction="SHORT",
            payload_text="c6 alert",
            created_at_utc=b2_end,
            expires_at_utc=b2_end + 90,
        )
        assert res_c6.claimed_first_in_zone is True
        assert res_c6.claim.claim_group == "BREAK"
        assert res_c6.outbox_result is not None
        assert (
            res_c6.outbox_result.record.strategy_version
            == f"bt7h_v2:{zone.zone_id}:break"
        )

        # CASE_5_POST_BREAK on #1 of next 405m bar is logged; zero 2nd BREAK Telegram
        res_c5 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id="evt-brk-c5",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_5_POST_BREAK",
            curr_135m=b_c5,
            bar_135m_close_utc=b_c5_end,
            snapshot=snap_rev,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version="bt7h_v2",
            direction="SHORT",
            payload_text="c5 alert",
            created_at_utc=b_c5_end,
            expires_at_utc=b_c5_end + 90,
        )
        assert res_c5.claimed_first_in_zone is False
        assert res_c5.event.is_first_in_zone is False
        assert res_c5.outbox_result is None

        assert len(await store.list_outbox_alerts()) == 2
        assert len(await store.list_bt7h_signal_events(zone_id=zone.zone_id)) == 3
    finally:
        store.close()


def _build_4tf_bars_ending_at(
    trigger_close_utc: int,
    *,
    base_price: float,
    volume: float = 40.0,
    curr_135m_override: OHLCVBar | None = None,
) -> dict[str, list[OHLCVBar]]:
    """Build 25 closed causal bars for 15m/45m/135m/405m ending <= trigger_close_utc."""
    bars_by_tf: dict[str, list[OHLCVBar]] = {}
    for tf, lookback_days in (("15m", 2), ("45m", 4), ("135m", 7), ("405m", 16)):
        cursor = first_bucket_open_at_or_after(trigger_close_utc - lookback_days * 86_400, tf)
        tf_bars: list[OHLCVBar] = []
        idx = 0
        while True:
            b_start, b_end = bucket_bounds(cursor, tf, root_symbol="MES")
            if b_end > trigger_close_utc:
                break
            if has_open_session_in_range(b_start, b_end, root_symbol="MES"):
                p = base_price + (idx % 3) * 0.25
                tf_bars.append(
                    OHLCVBar(
                        time=b_start,
                        open=p,
                        high=p + 1.5,
                        low=p - 1.0,
                        close=p + 0.5,
                        volume=volume,
                        is_closed=True,
                    )
                )
                idx += 1
            cursor = b_end
        assert len(tf_bars) >= 25
        bars_by_tf[tf] = tf_bars[-25:]
    if curr_135m_override is not None:
        bars_by_tf["135m"] = [
            b for b in bars_by_tf["135m"] if b.time < curr_135m_override.time
        ] + [curr_135m_override]
    return bars_by_tf


def _assert_event_matches_4tf_snapshot(event: Any, snap: Any) -> None:
    for tf in ("15m", "45m", "135m", "405m"):
        tf_snap = snap.by_timeframe[tf]
        assert tf_snap.tm_value is not None
        assert tf_snap.source_bar_close_utc is not None
        assert getattr(event, f"tm_{tf}_value") == pytest.approx(tf_snap.tm_value)
        assert getattr(event, f"source_{tf}_bar_close_utc") == tf_snap.source_bar_close_utc


def _seed_legacy_bt7h_db(
    db_path: Path,
    *,
    include_claim_group_col: bool = False,
    include_claims_unique: bool = True,
    seeded_claim_group: str = "REVERSE",
    seeded_claim_id: int = 1,
) -> tuple[int, int, int, int]:
    """Create a legacy BT_7H SQLite DB with 5-col claims UNIQUE and 4-case events CHECK."""
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    b135_0 = b1_end
    _, b135_0_end = bucket_bounds(b135_0, "135m", root_symbol="MES")

    claim_group_col_ddl = (
        "claim_group TEXT NOT NULL DEFAULT 'REVERSE'," if include_claim_group_col else ""
    )
    claims_unique_ddl = (
        ",\n                UNIQUE (provider, live_mode, contract_id, calculation_version, zone_id)"
        if include_claims_unique
        else ""
    )

    legacy_conn = sqlite3.connect(str(db_path))
    try:
        legacy_conn.executescript(
            f"""
            CREATE TABLE alert_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                strategy_id TEXT NOT NULL,
                strategy_version TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                bar_time INTEGER NOT NULL,
                direction TEXT NOT NULL,
                alert_kind TEXT NOT NULL DEFAULT 'ENTRY',
                payload_text TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('PENDING', 'DELIVERED', 'EXPIRED', 'FAILED')
                ),
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 4,
                created_at_utc INTEGER NOT NULL,
                expires_at_utc INTEGER NOT NULL,
                next_attempt_at_utc INTEGER NOT NULL,
                delivered_at_utc INTEGER,
                updated_at_utc INTEGER NOT NULL,
                last_error TEXT,
                UNIQUE (
                    strategy_id, strategy_version, live_mode,
                    contract_id, timeframe, bar_time, direction
                )
            );
            CREATE TABLE bt7h_zone_alert_claims (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                {claim_group_col_ddl}
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                first_event_id TEXT NOT NULL,
                first_bar_135m_time_utc INTEGER NOT NULL,
                outbox_id INTEGER,
                claimed_at_utc INTEGER NOT NULL{claims_unique_ddl}
            );
            CREATE TABLE bt7h_signal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                zone_start_time_utc INTEGER NOT NULL,
                zone_activated_at_close_utc INTEGER NOT NULL,
                zone_bot REAL NOT NULL,
                zone_mid REAL NOT NULL,
                zone_top REAL NOT NULL,
                zone_width_ticks REAL NOT NULL,
                bar_135m_time_utc INTEGER NOT NULL,
                bar_135m_close_utc INTEGER NOT NULL,
                session_bucket_version TEXT NOT NULL,
                ny_session_bucket TEXT NOT NULL CHECK (
                    ny_session_bucket IN ('ASIA', 'LONDON', 'NY_RTH', 'NY_PM')
                ),
                case_type TEXT NOT NULL CHECK (
                    case_type IN (
                        'CASE_1_SUPER_REVERSE',
                        'CASE_2_STRONG_REVERSE',
                        'CASE_3_MEDIUM_REVERSE',
                        'CASE_4_WEAK_REVERSE'
                    )
                ),
                is_first_in_zone INTEGER NOT NULL,
                observed_live INTEGER NOT NULL DEFAULT 0,
                observed_historical INTEGER NOT NULL DEFAULT 0,
                outbox_id INTEGER,
                quality_flags_json TEXT NOT NULL DEFAULT '{{}}',
                bar_open REAL NOT NULL,
                bar_high REAL NOT NULL,
                bar_low REAL NOT NULL,
                bar_close REAL NOT NULL,
                bar_volume REAL NOT NULL,
                sweep_depth_ticks REAL NOT NULL,
                wick_ratio REAL NOT NULL,
                body_ratio REAL NOT NULL,
                tm_15m_value REAL, tm_15m_dir TEXT, tm_15m_dist_ticks REAL,
                tm_15m_bars_since_flip INTEGER,
                cci_15m REAL, atr_15m REAL, vol_15m REAL,
                vol_sma20_15m REAL, vol_ratio_15m REAL,
                bar_15m_dir TEXT, source_15m_bar_close_utc INTEGER,
                tm_45m_value REAL, tm_45m_dir TEXT, tm_45m_dist_ticks REAL,
                tm_45m_bars_since_flip INTEGER,
                cci_45m REAL, atr_45m REAL, vol_45m REAL,
                vol_sma20_45m REAL, vol_ratio_45m REAL,
                bar_45m_dir TEXT, source_45m_bar_close_utc INTEGER,
                tm_135m_value REAL, tm_135m_dir TEXT, tm_135m_dist_ticks REAL,
                tm_135m_bars_since_flip INTEGER,
                cci_135m REAL, atr_135m REAL, vol_135m REAL,
                vol_sma20_135m REAL, vol_ratio_135m REAL,
                bar_135m_dir TEXT, source_135m_bar_close_utc INTEGER,
                tm_405m_value REAL, tm_405m_dir TEXT, tm_405m_dist_ticks REAL,
                tm_405m_bars_since_flip INTEGER,
                cci_405m REAL, atr_405m REAL, vol_405m REAL,
                vol_sma20_405m REAL, vol_ratio_405m REAL,
                bar_405m_dir TEXT, source_405m_bar_close_utc INTEGER,
                mfe_1bar_ticks REAL, mae_1bar_ticks REAL, horizon_1bar_complete INTEGER,
                mfe_3bar_ticks REAL, mae_3bar_ticks REAL, horizon_3bar_complete INTEGER,
                mfe_6bar_ticks REAL, mae_6bar_ticks REAL, horizon_6bar_complete INTEGER,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE (
                    provider, live_mode, contract_id,
                    calculation_version, zone_id, bar_135m_time_utc
                )
            );
            CREATE INDEX idx_bt7h_signal_events_lookup
                ON bt7h_signal_events (symbol, contract_id, bar_135m_time_utc DESC);
            CREATE INDEX idx_bt7h_signal_events_zone
                ON bt7h_signal_events (
                    provider, live_mode, contract_id, calculation_version, zone_id
                );
            CREATE INDEX idx_bt7h_signal_events_outbox_id
                ON bt7h_signal_events (outbox_id) WHERE outbox_id IS NOT NULL;
            """
        )
        legacy_conn.execute(
            """
            INSERT INTO alert_outbox (
                strategy_id, strategy_version, live_mode, contract_id, timeframe,
                bar_time, direction, alert_kind, payload_text, status,
                attempt_count, max_attempts, created_at_utc, expires_at_utc,
                next_attempt_at_utc, delivered_at_utc, updated_at_utc, last_error
            ) VALUES (
                'bt7h_135m_revert', 'bt7h_v2:z-legacy', 1, 'CON.F.US.MES.Z26', '135m',
                ?, 'LONG', 'ENTRY', 'legacy msg', 'DELIVERED',
                1, 4, ?, ?, ?, ?, ?, NULL
            )
            """,
            (b135_0, b135_0_end, b135_0_end + 90, b135_0_end, b135_0_end, b135_0_end),
        )
        if include_claim_group_col:
            legacy_conn.execute(
                """
                INSERT INTO bt7h_zone_alert_claims (
                    id, provider, live_mode, contract_id, calculation_version, zone_id,
                    claim_group, zone_kind, first_event_id, first_bar_135m_time_utc,
                    outbox_id, claimed_at_utc
                ) VALUES (?, 'topstepx', 1, 'CON.F.US.MES.Z26', 'bt7h_v2', 'z-legacy',
                          ?, 'LOW', 'bt7h-evt-legacy-rev', ?, 1, ?)
                """,
                (seeded_claim_id, seeded_claim_group, b135_0, b135_0_end),
            )
        else:
            legacy_conn.execute(
                """
                INSERT INTO bt7h_zone_alert_claims (
                    id, provider, live_mode, contract_id, calculation_version, zone_id,
                    zone_kind, first_event_id, first_bar_135m_time_utc,
                    outbox_id, claimed_at_utc
                ) VALUES (?, 'topstepx', 1, 'CON.F.US.MES.Z26', 'bt7h_v2', 'z-legacy',
                          'LOW', 'bt7h-evt-legacy-rev', ?, 1, ?)
                """,
                (seeded_claim_id, b135_0, b135_0_end),
            )
        legacy_conn.execute(
            """
            INSERT INTO bt7h_signal_events (
                event_id, provider, live_mode, symbol, contract_id, calculation_version,
                zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
                zone_bot, zone_mid, zone_top, zone_width_ticks,
                bar_135m_time_utc, bar_135m_close_utc, session_bucket_version,
                ny_session_bucket, case_type, is_first_in_zone, observed_live,
                observed_historical, outbox_id, quality_flags_json,
                bar_open, bar_high, bar_low, bar_close, bar_volume,
                sweep_depth_ticks, wick_ratio, body_ratio,
                created_at_utc, updated_at_utc
            ) VALUES (
                'bt7h-evt-legacy-rev', 'topstepx', 1, 'MES', 'CON.F.US.MES.Z26', 'bt7h_v2',
                'z-legacy', 'LOW', ?, ?,
                5990.0, 6000.0, 6010.0, 80.0,
                ?, ?, 'ny_research_v1',
                'ASIA', 'CASE_1_SUPER_REVERSE', 1, 1,
                0, 1, '{}',
                6002.0, 6008.0, 5999.0, 6006.0, 100.0,
                4.0, 0.2, 0.4,
                ?, ?
            )
            """,
            (t0, b1_end, b135_0, b135_0_end, b135_0_end, b135_0_end),
        )
        legacy_conn.commit()
    finally:
        legacy_conn.close()
    return t0, b1_end, b2_end, b135_0


async def test_sqlite_bt7h_concurrent_migration_race_preserves_break_claims(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: If connection A inspects legacy BT_7H schema before acquiring BEGIN IMMEDIATE
    and connection B completes migration and commits a BREAK claim first, connection A re-checks
    inside BEGIN IMMEDIATE, skips rebuild, and preserves both REVERSE and BREAK claims intact.

    Defect caught: Check-then-act migration race (BT7H-P1-001) overwriting or colliding on
    concurrently committed BREAK claims.
    """
    from app.engine.bt7h import BT7HZone

    db_path = tmp_path / "race_meta.db"
    t0, b1_end, b2_end, _ = _seed_legacy_bt7h_db(db_path)

    z_legacy = BT7HZone(
        zone_id="z-legacy",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=b2_end,
        closed_by_bar_time_utc=b1_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    b_c6 = OHLCVBar(
        time=b2_end - 8_100,
        open=5995.0,
        high=5999.0,
        low=5993.0,
        close=5998.0,
        volume=100.0,
        is_closed=True,
    )
    b_prev = OHLCVBar(
        time=b_c6.time - 8_100,
        open=5998.0,
        high=5999.0,
        low=5994.0,
        close=5996.0,
        volume=100.0,
        is_closed=True,
    )
    snap = build_mtf_feature_snapshot(
        bars_by_tf={"135m": [b_prev, b_c6]},
        zone=z_legacy,
        prev_135m=b_prev,
        curr_135m=b_c6,
        trigger_close_utc=b2_end,
        tick_size=0.25,
        root_symbol="MES",
    )

    real_connect = sqlite3.connect
    race_injected = False

    class _RaceHookConnection(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            nonlocal race_injected
            if sql.strip().upper() == "BEGIN IMMEDIATE" and not race_injected:
                race_injected = True
                monkeypatch.setattr(sqlite3, "connect", real_connect)
                store_b = SqliteStore(db_path)
                store_b.initialize()
                try:
                    brk_res = store_b._record_bt7h_live_event_and_claim_outbox_sync(
                        event_id="bt7h-evt-race-brk",
                        provider="topstepx",
                        live_mode=True,
                        symbol="MES",
                        contract_id="CON.F.US.MES.Z26",
                        zone=z_legacy,
                        case_type="CASE_6_CLOSE_BREAK",
                        curr_135m=b_c6,
                        bar_135m_close_utc=b2_end,
                        snapshot=snap,
                        strategy_id=BT7H_STRATEGY_ID,
                        strategy_version=BT7H_CALCULATION_VERSION,
                        direction="SHORT",
                        payload_text="race break msg",
                        created_at_utc=b2_end,
                        expires_at_utc=b2_end + 90,
                    )
                    assert brk_res.claim.claim_group == "BREAK"
                    assert brk_res.claim.id == 2
                    assert brk_res.claim.outbox_id == 2
                finally:
                    store_b.close()
            return super().execute(sql, parameters)

    def hooked_connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        kwargs["factory"] = _RaceHookConnection
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", hooked_connect)
    store_a = SqliteStore(db_path)
    store_a.initialize()
    try:
        assert race_injected is True
        rev_claim = await store_a.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="REVERSE",
        )
        brk_claim = await store_a.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="BREAK",
        )
        assert rev_claim is not None
        assert rev_claim.claim_group == "REVERSE"
        assert rev_claim.id == 1
        assert rev_claim.outbox_id == 1
        assert brk_claim is not None
        assert brk_claim.claim_group == "BREAK"
        assert brk_claim.id == 2
        assert brk_claim.outbox_id == 2
    finally:
        store_a.close()


async def test_sqlite_bt7h_legacy_5col_unique_with_claim_group_col_normalizes_to_reverse(
    tmp_path: Path,
) -> None:
    """Contract: Under bt7h_v3 Q3 preservation, migrating a legacy claims table that already
    carries claim_group preserves the existing claim_group value verbatim (no overwrite) while
    keeping row id and outbox_id.

    Defect caught: Destructive overwrite of existing bt7h_v2 claim_group values during migration.
    """
    db_path = tmp_path / "legacy_5col_with_col.db"
    _seed_legacy_bt7h_db(
        db_path,
        include_claim_group_col=True,
        seeded_claim_group="BREAK",
        seeded_claim_id=7,
    )

    store = SqliteStore(db_path)
    store.initialize()
    try:
        rev_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="REVERSE",
        )
        brk_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="BREAK",
        )
        assert rev_claim is None
        assert brk_claim is not None
        assert brk_claim.claim_group == "BREAK"
        assert brk_claim.id == 7
        assert brk_claim.outbox_id == 1
    finally:
        store.close()


async def test_sqlite_bt7h_hybrid_schema_with_both_6col_and_5col_unique_migrates_cleanly(
    tmp_path: Path,
) -> None:
    """Contract: If bt7h_zone_alert_claims has BOTH a 6-col UNIQUE index and a leftover 5-col
    UNIQUE constraint, _inspect_bt7h_schema_locked detects the legacy 5-col index (scanning all
    unique indexes without breaking early), rebuilds the table, drops the 5-col UNIQUE, and
    allows both REVERSE and BREAK claims on the same zone.

    Defect caught: BT7H-P1-002 breaking out of PRAGMA index_list loop after finding the 6-col
    unique index, leaving a legacy 5-col UNIQUE constraint active and causing IntegrityError on
    the second claim_group for the same zone.
    """
    from app.engine.bt7h import BT7HZone

    db_path = tmp_path / "hybrid_claims_schema.db"
    t0, b1_end, b2_end, _ = _seed_legacy_bt7h_db(
        db_path,
        include_claim_group_col=True,
        seeded_claim_group="REVERSE",
        seeded_claim_id=3,
    )
    # Add a 6-col UNIQUE index on top of the existing 5-col table UNIQUE constraint so
    # PRAGMA index_list returns the 6-col index first followed by the legacy 5-col autoindex.
    with sqlite3.connect(str(db_path)) as raw:
        raw.execute(
            """
            CREATE UNIQUE INDEX idx_bt7h_claims_6col_hybrid
                ON bt7h_zone_alert_claims (
                    provider, live_mode, contract_id, calculation_version, zone_id, claim_group
                )
            """
        )
        raw.commit()
        pre_unique_col_sets = [
            [
                str(col_row[2])
                for col_row in raw.execute(
                    f'PRAGMA index_info("{str(idx_row[1]).replace(chr(34), chr(34) * 2)}")'
                ).fetchall()
            ]
            for idx_row in raw.execute("PRAGMA index_list(bt7h_zone_alert_claims)").fetchall()
            if int(idx_row[2]) == 1
        ]
        assert [
            "provider",
            "live_mode",
            "contract_id",
            "calculation_version",
            "zone_id",
            "claim_group",
        ] in pre_unique_col_sets
        assert [
            "provider",
            "live_mode",
            "contract_id",
            "calculation_version",
            "zone_id",
        ] in pre_unique_col_sets

    store = SqliteStore(db_path)
    store.initialize()
    try:
        with sqlite3.connect(str(db_path)) as post_raw:
            post_unique_col_sets = [
                [
                    str(col_row[2])
                    for col_row in post_raw.execute(
                        f'PRAGMA index_info("{str(idx_row[1]).replace(chr(34), chr(34) * 2)}")'
                    ).fetchall()
                ]
                for idx_row in post_raw.execute(
                    "PRAGMA index_list(bt7h_zone_alert_claims)"
                ).fetchall()
                if int(idx_row[2]) == 1
            ]
        assert post_unique_col_sets == [
            [
                "provider",
                "live_mode",
                "contract_id",
                "calculation_version",
                "zone_id",
                "claim_group",
            ]
        ]

        z_legacy = BT7HZone(
            zone_id="z-legacy",
            kind="LOW",
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            bar1_time_utc=t0,
            bar2_time_utc=t0,
            activated_at_close_utc=b1_end,
            invalidated_at_close_utc=b2_end,
            closed_by_bar_time_utc=b1_end,
            bot=5990.0,
            mid=6000.0,
            top=6010.0,
            status="CLOSED",
        )
        b_prev = OHLCVBar(
            time=b2_end - 16_200,
            open=5998.0,
            high=5999.0,
            low=5994.0,
            close=5996.0,
            volume=100.0,
            is_closed=True,
        )
        b_brk = OHLCVBar(
            time=b2_end - 8_100,
            open=5995.0,
            high=5999.0,
            low=5993.0,
            close=5998.0,
            volume=100.0,
            is_closed=True,
        )
        snap = build_mtf_feature_snapshot(
            bars_by_tf={"135m": [b_prev, b_brk]},
            zone=z_legacy,
            prev_135m=b_prev,
            curr_135m=b_brk,
            trigger_close_utc=b2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        brk_res = await store.record_bt7h_live_event_and_claim_outbox(
            event_id="bt7h-evt-hybrid-brk",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=z_legacy,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_brk,
            bar_135m_close_utc=b2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="hybrid break alert",
            created_at_utc=b2_end,
            expires_at_utc=b2_end + 90,
        )
        assert brk_res.claimed_first_in_zone is True
        assert brk_res.claim.claim_group == "BREAK"

        rev_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="REVERSE",
        )
        brk_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="BREAK",
        )
        assert rev_claim is not None
        assert rev_claim.id == 3
        assert rev_claim.claim_group == "REVERSE"
        assert brk_claim is not None
        assert brk_claim.claim_group == "BREAK"
    finally:
        store.close()


@pytest.mark.parametrize(
    ("case_label", "legacy_index_sql"),
    [
        (
            "permuted_5col",
            """
            CREATE UNIQUE INDEX idx_legacy_permuted
                ON bt7h_zone_alert_claims (
                    zone_id, contract_id, provider, live_mode, calculation_version
                )
            """,
        ),
        (
            "subset_4col",
            """
            CREATE UNIQUE INDEX idx_legacy_subset
                ON bt7h_zone_alert_claims (
                    provider, live_mode, contract_id, zone_id
                )
            """,
        ),
        (
            "partial_5col",
            """
            CREATE UNIQUE INDEX idx_legacy_partial_5col
                ON bt7h_zone_alert_claims (
                    zone_id, contract_id, provider, live_mode, calculation_version
                )
                WHERE zone_kind = 'LOW'
            """,
        ),
    ],
)
async def test_sqlite_bt7h_hybrid_schema_with_permuted_or_subset_legacy_unique_migrates_cleanly(
    tmp_path: Path,
    case_label: str,
    legacy_index_sql: str,
) -> None:
    """Contract: If bt7h_zone_alert_claims has claim_group and a 6-col UNIQUE index PLUS any
    permuted 5-col, subset, or partial legacy UNIQUE index blocking multi-group zone claims,
    _inspect_bt7h_schema_locked detects it, initialize() drops the legacy index via table rebuild,
    and both REVERSE and BREAK claims succeed on the same zone.

    Defect caught: BT7H-P1-002 / BT7H-P2-R6-002 exact-ordered-list index matching missing
    permuted 5-column or subset/partial unique indexes on bt7h_zone_alert_claims.
    """
    db_path = tmp_path / f"hybrid_permuted_{case_label}.db"
    t0, b1_end, b2_end, _ = _seed_legacy_bt7h_db(
        db_path,
        include_claim_group_col=True,
        include_claims_unique=False,
        seeded_claim_group="REVERSE",
        seeded_claim_id=4,
    )
    with sqlite3.connect(str(db_path)) as raw:
        raw.execute(
            """
            CREATE UNIQUE INDEX idx_bt7h_claims_6col_permuted
                ON bt7h_zone_alert_claims (
                    claim_group, zone_id, calculation_version, contract_id, live_mode, provider
                )
            """
        )
        raw.execute(legacy_index_sql)
        raw.commit()
        pre_unique_sets = [
            frozenset(
                str(col_row[2])
                for col_row in raw.execute(
                    f'PRAGMA index_info("{str(idx_row[1]).replace(chr(34), chr(34) * 2)}")'
                ).fetchall()
            )
            for idx_row in raw.execute("PRAGMA index_list(bt7h_zone_alert_claims)").fetchall()
            if int(idx_row[2]) == 1
        ]
        assert len(pre_unique_sets) == 2
        assert (
            frozenset(
                {
                    "provider",
                    "live_mode",
                    "contract_id",
                    "calculation_version",
                    "zone_id",
                    "claim_group",
                }
            )
            in pre_unique_sets
        )

    store = SqliteStore(db_path)
    store.initialize()
    try:
        with sqlite3.connect(str(db_path)) as post_raw:
            post_unique_entries = [
                (
                    int(idx_row[4]),
                    [
                        str(col_row[2])
                        for col_row in post_raw.execute(
                            f'PRAGMA index_info("{str(idx_row[1]).replace(chr(34), chr(34) * 2)}")'
                        ).fetchall()
                    ],
                )
                for idx_row in post_raw.execute(
                    "PRAGMA index_list(bt7h_zone_alert_claims)"
                ).fetchall()
                if int(idx_row[2]) == 1
            ]
        assert post_unique_entries == [
            (
                0,
                [
                    "provider",
                    "live_mode",
                    "contract_id",
                    "calculation_version",
                    "zone_id",
                    "claim_group",
                ],
            )
        ]

        z_legacy = BT7HZone(
            zone_id="z-legacy",
            kind="LOW",
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            bar1_time_utc=t0,
            bar2_time_utc=t0,
            activated_at_close_utc=b1_end,
            invalidated_at_close_utc=b2_end,
            closed_by_bar_time_utc=b1_end,
            bot=5990.0,
            mid=6000.0,
            top=6010.0,
            status="CLOSED",
        )
        b_prev = OHLCVBar(
            time=b2_end - 16_200,
            open=5998.0,
            high=5999.0,
            low=5994.0,
            close=5996.0,
            volume=100.0,
            is_closed=True,
        )
        b_brk = OHLCVBar(
            time=b2_end - 8_100,
            open=5995.0,
            high=5999.0,
            low=5993.0,
            close=5998.0,
            volume=100.0,
            is_closed=True,
        )
        snap = build_mtf_feature_snapshot(
            bars_by_tf={"135m": [b_prev, b_brk]},
            zone=z_legacy,
            prev_135m=b_prev,
            curr_135m=b_brk,
            trigger_close_utc=b2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        brk_res = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=f"bt7h-evt-hybrid-permuted-{case_label}-brk",
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=z_legacy,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_brk,
            bar_135m_close_utc=b2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="hybrid permuted break alert",
            created_at_utc=b2_end,
            expires_at_utc=b2_end + 90,
        )
        assert brk_res.claimed_first_in_zone is True
        assert brk_res.claim.claim_group == "BREAK"

        rev_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="REVERSE",
        )
        brk_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-legacy",
            claim_group="BREAK",
        )
        assert rev_claim is not None
        assert rev_claim.id == 4
        assert rev_claim.claim_group == "REVERSE"
        assert brk_claim is not None
        assert brk_claim.claim_group == "BREAK"
    finally:
        store.close()


async def test_sqlite_bt7h_mid_migration_error_rolls_back_atomically(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Any error during BT_7H schema migration (even during index recreation after
    table swap inside BEGIN IMMEDIATE) rolls back the entire transaction cleanly, leaving both
    legacy schemas, all 3 original indexes, and seeded rows completely intact.

    Defect caught: BT7H-P2-002 split-transaction migration committing claims rebuild or table
    swap before index recreation fails, leaving database half-migrated or missing indexes.
    """
    db_path = tmp_path / "rollback_meta.db"
    _seed_legacy_bt7h_db(db_path, seeded_claim_id=5)

    real_connect = sqlite3.connect
    saw_events_rename = False

    class _FailOnIndexRecreationConnection(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            nonlocal saw_events_rename
            upper_sql = " ".join(sql.split()).upper()
            if upper_sql == "ALTER TABLE BT7H_SIGNAL_EVENTS__NEW RENAME TO BT7H_SIGNAL_EVENTS":
                saw_events_rename = True
            if (
                saw_events_rename
                and upper_sql.startswith("CREATE INDEX")
                and "IDX_BT7H_SIGNAL_EVENTS_OUTBOX_ID" in upper_sql
            ):
                raise RuntimeError("injected mid-migration failure")
            return super().execute(sql, parameters)

    def fail_connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        kwargs["factory"] = _FailOnIndexRecreationConnection
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", fail_connect)
    store = SqliteStore(db_path)
    with pytest.raises(RuntimeError, match="injected mid-migration failure"):
        store.initialize()
    assert saw_events_rename is True

    monkeypatch.setattr(sqlite3, "connect", real_connect)
    raw = sqlite3.connect(str(db_path))
    raw.row_factory = sqlite3.Row
    try:
        claims_cols = {
            str(r["name"])
            for r in raw.execute("PRAGMA table_info(bt7h_zone_alert_claims)").fetchall()
        }
        assert "claim_group" not in claims_cols

        events_ddl = str(
            raw.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'bt7h_signal_events'"
            ).fetchone()["sql"]
        )
        assert "'CASE_5_POST_BREAK'" not in events_ddl
        assert "'CASE_6_CLOSE_BREAK'" not in events_ddl

        temp_tables = {
            str(r["name"])
            for r in raw.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%__new'"
            ).fetchall()
        }
        assert temp_tables == set()

        event_indexes = {
            str(r["name"]): str(r["sql"])
            for r in raw.execute(
                """
                SELECT name, sql
                FROM sqlite_master
                WHERE type = 'index' AND tbl_name = 'bt7h_signal_events' AND sql IS NOT NULL
                """
            ).fetchall()
        }
        assert {
            "idx_bt7h_signal_events_lookup",
            "idx_bt7h_signal_events_zone",
            "idx_bt7h_signal_events_outbox_id",
        }.issubset(event_indexes.keys())
        assert "WHERE outbox_id IS NOT NULL" in event_indexes["idx_bt7h_signal_events_outbox_id"]

        claim_row = raw.execute(
            "SELECT id, first_event_id, outbox_id FROM bt7h_zone_alert_claims"
        ).fetchone()
        assert claim_row is not None
        assert int(claim_row["id"]) == 5
        assert str(claim_row["first_event_id"]) == "bt7h-evt-legacy-rev"
        assert int(claim_row["outbox_id"]) == 1

        event_row = raw.execute(
            "SELECT event_id, case_type, outbox_id FROM bt7h_signal_events"
        ).fetchone()
        assert event_row is not None
        assert str(event_row["event_id"]) == "bt7h-evt-legacy-rev"
        assert str(event_row["case_type"]) == "CASE_1_SUPER_REVERSE"
        assert int(event_row["outbox_id"]) == 1
    finally:
        raw.close()


async def test_sqlite_bt7h_same_key_reclassification_reverse_to_break_updates_outbox_linkage(
    tmp_path: Path,
) -> None:
    """Contract: Reclassifying an existing (zone_id, bar_135m_time_utc) row across claim groups
    (REVERSE -> BREAK) replaces outbox_id and is_first_in_zone with the BREAK claim's outcome
    (either the new BREAK outbox_id + True, or None + False if BREAK was already claimed by
    another bar), never keeping the old REVERSE outbox_id.

    Defect caught: BT7H-P1-003 COALESCE keeping REVERSE outbox_id=1 and is_first_in_zone=True
    after reclassification to CASE_6_CLOSE_BREAK.
    """
    from app.engine.bt7h import BT7HZone

    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    zone1 = BT7HZone(
        zone_id="z-reclass-1",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=b2_end,
        closed_by_bar_time_utc=b1_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    zone2 = BT7HZone(
        zone_id="z-reclass-2",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=b1_end,
        activated_at_close_utc=b2_end,
        invalidated_at_close_utc=b2_end + 24_300,
        closed_by_bar_time_utc=b2_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    b_bar = OHLCVBar(
        time=b2_end - 8_100,
        open=5996.0,
        high=6002.0,
        low=5995.0,
        close=5999.0,
        volume=100.0,
        is_closed=True,
    )
    b_other = OHLCVBar(
        time=b2_end,
        open=5996.0,
        high=5999.0,
        low=5994.0,
        close=5998.0,
        volume=100.0,
        is_closed=True,
    )
    _, b_other_end = bucket_bounds(b_other.time, "135m", root_symbol="MES")
    b_reclass2 = OHLCVBar(
        time=b_other_end,
        open=5996.0,
        high=5999.0,
        low=5994.0,
        close=5998.0,
        volume=100.0,
        is_closed=True,
    )
    _, b_reclass2_end = bucket_bounds(b_reclass2.time, "135m", root_symbol="MES")

    b_bar_corrected = OHLCVBar(
        time=b_bar.time,
        open=5996.0,
        high=6002.0,
        low=5991.0,
        close=5997.0,
        volume=150.0,
        is_closed=True,
    )
    bars_4tf_live = _build_4tf_bars_ending_at(
        b2_end, base_price=6000.0, curr_135m_override=b_bar
    )
    bars_4tf_brk = _build_4tf_bars_ending_at(
        b2_end, base_price=5982.0, curr_135m_override=b_bar_corrected
    )

    snap = build_mtf_feature_snapshot(
        bars_by_tf=bars_4tf_live,
        zone=zone1,
        prev_135m=b_bar,
        curr_135m=b_bar,
        trigger_close_utc=b2_end,
        tick_size=0.25,
        root_symbol="MES",
    )
    snap_brk = build_mtf_feature_snapshot(
        bars_by_tf=bars_4tf_brk,
        zone=zone1,
        prev_135m=b_bar,
        curr_135m=b_bar_corrected,
        trigger_close_utc=b2_end,
        tick_size=0.25,
        root_symbol="MES",
    )
    for tf in ("15m", "45m", "135m", "405m"):
        assert snap.by_timeframe[tf].tm_value is not None
        assert snap_brk.by_timeframe[tf].tm_value is not None
        assert snap.by_timeframe[tf].tm_value != pytest.approx(snap_brk.by_timeframe[tf].tm_value)

    store = SqliteStore(tmp_path / "reclass.db")
    store.initialize()
    try:
        # Scenario A: same-key REVERSE (outbox_id=1) -> BREAK (claims outbox_id=2, expires id=1)
        evt_id_1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone1.zone_id,
            bar_135m_time_utc=b_bar.time,
        )
        res1_rev = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone1,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=b_bar,
            bar_135m_close_utc=b2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="rev 1",
            created_at_utc=b2_end,
            expires_at_utc=b2_end + 90,
        )
        assert res1_rev.event.outbox_id == 1
        assert res1_rev.event.is_first_in_zone is True
        outbox_1_before = await store.get_outbox_alert(1)
        assert outbox_1_before is not None
        assert outbox_1_before.status == "PENDING"

        res1_brk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone1,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_bar_corrected,
            bar_135m_close_utc=b2_end,
            snapshot=snap_brk,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="brk 1",
            created_at_utc=b2_end + 1,
            expires_at_utc=b2_end + 91,
        )
        assert res1_brk.event.case_type == "CASE_6_CLOSE_BREAK"
        assert res1_brk.event.outbox_id == 2
        assert res1_brk.event.is_first_in_zone is True
        assert res1_brk.event.bar_close == pytest.approx(5997.0)
        assert res1_brk.event.sweep_depth_ticks == pytest.approx(36.0)
        _assert_event_matches_4tf_snapshot(res1_brk.event, snap_brk)
        outbox_1_after = await store.get_outbox_alert(1)
        outbox_2_after = await store.get_outbox_alert(2)
        assert outbox_1_after is not None and outbox_1_after.status == "EXPIRED"
        assert outbox_1_after.last_error == "Superseded by cross-group BT_7H reclassification"
        assert outbox_2_after is not None and outbox_2_after.status == "PENDING"

        # Scenario B: BREAK already claimed by b_other (outbox_id=3); b_reclass2 starts as
        # REVERSE (outbox_id=4) then reclassifies to CASE_6_CLOSE_BREAK -> outbox_id=None, False
        # and superseded outbox_id=4 expires while outbox_id=3 stays PENDING.
        evt_other = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone2.zone_id,
            bar_135m_time_utc=b_other.time,
        )
        res_other_brk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_other,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone2,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_other,
            bar_135m_close_utc=b_other_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="other brk",
            created_at_utc=b_other_end,
            expires_at_utc=b_other_end + 90,
        )
        assert res_other_brk.event.outbox_id == 3

        evt_reclass2 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone2.zone_id,
            bar_135m_time_utc=b_reclass2.time,
        )
        res2_rev = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_reclass2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone2,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=b_reclass2,
            bar_135m_close_utc=b_reclass2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="rev 2",
            created_at_utc=b_reclass2_end,
            expires_at_utc=b_reclass2_end + 90,
        )
        assert res2_rev.event.outbox_id == 4
        assert res2_rev.event.is_first_in_zone is True

        res2_brk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_reclass2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone2,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=b_reclass2,
            bar_135m_close_utc=b_reclass2_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="brk 2 suppressed",
            created_at_utc=b_reclass2_end + 1,
            expires_at_utc=b_reclass2_end + 91,
        )
        assert res2_brk.event.case_type == "CASE_6_CLOSE_BREAK"
        assert res2_brk.event.outbox_id is None
        assert res2_brk.event.is_first_in_zone is False
        outbox_3_after = await store.get_outbox_alert(3)
        outbox_4_after = await store.get_outbox_alert(4)
        assert outbox_3_after is not None and outbox_3_after.status == "PENDING"
        assert outbox_4_after is not None and outbox_4_after.status == "EXPIRED"
        pending_rows = await store.list_outbox_alerts(status="PENDING")
        assert sorted(row.id for row in pending_rows) == [2, 3]
    finally:
        store.close()


async def test_sqlite_bt7h_historical_to_live_reclassification_resets_or_preserves_excursions(
    tmp_path: Path,
) -> None:
    """Contract: When live upsert reclassifies an existing historical row across claim groups
    (REVERSE <-> BREAK), observed_historical resets to False and all 9 MFE/MAE excursion fields
    reset to NULL while outbox_id links to the new claim group's outbox. When live re-upserts
    within the same claim group, observed_historical and all 9 excursion fields are preserved.

    Defect caught: BT7H-P1-002 / BT7H-P2-003 leaving opposite-polarity REVERSE MFE/MAE scores
    and observed_historical=True attached to a live-reclassified BREAK signal row.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    zone1 = BT7HZone(
        zone_id="z-hist-live-cross",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=b2_end,
        closed_by_bar_time_utc=b1_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    zone2 = BT7HZone(
        zone_id="z-hist-live-same",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=b1_end,
        activated_at_close_utc=b2_end,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="ACTIVE",
    )
    prev_bar = OHLCVBar(
        time=b1_end - 8_100,
        open=6006.0,
        high=6007.0,
        low=6001.0,
        close=6002.0,
        volume=80.0,
        is_closed=True,
    )
    curr_bar = OHLCVBar(
        time=b1_end,
        open=5998.0,
        high=6004.0,
        low=5994.0,
        close=5999.0,
        volume=120.0,
        is_closed=True,
    )
    _, curr_close = bucket_bounds(curr_bar.time, "135m", root_symbol="MES")

    rev_bars_4tf = _build_4tf_bars_ending_at(
        curr_close, base_price=6000.0, curr_135m_override=curr_bar
    )
    brk_bars_4tf = _build_4tf_bars_ending_at(
        curr_close, base_price=5982.0, curr_135m_override=curr_bar
    )
    rev_snap = build_mtf_feature_snapshot(
        bars_by_tf=rev_bars_4tf,
        zone=zone1,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
    )
    brk_snap = build_mtf_feature_snapshot(
        bars_by_tf=brk_bars_4tf,
        zone=zone1,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
        extra_quality_flags={
            "break_invalidation_timing": "same_405m_close",
            "signal_direction": "SHORT",
        },
    )
    for tf in ("15m", "45m", "135m", "405m"):
        assert rev_snap.by_timeframe[tf].tm_value is not None
        assert brk_snap.by_timeframe[tf].tm_value is not None
        assert rev_snap.by_timeframe[tf].tm_value != pytest.approx(
            brk_snap.by_timeframe[tf].tm_value
        )

    store = SqliteStore(tmp_path / "hist_to_live_reclass.db")
    store.initialize()
    try:
        evt_cross = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone1.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        evt_same = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone2.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_cross,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone1,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_bar,
                    bar_135m_close_utc=curr_close,
                    snapshot=rev_snap,
                    updated_at_utc=curr_close + 10,
                    mfe_1bar_ticks=4.0,
                    mae_1bar_ticks=20.0,
                    horizon_1bar_complete=True,
                    mfe_3bar_ticks=8.0,
                    mae_3bar_ticks=24.0,
                    horizon_3bar_complete=True,
                    mfe_6bar_ticks=12.0,
                    mae_6bar_ticks=28.0,
                    horizon_6bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_same,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone2,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_bar,
                    bar_135m_close_utc=curr_close,
                    snapshot=rev_snap,
                    updated_at_utc=curr_close + 10,
                    mfe_1bar_ticks=4.0,
                    mae_1bar_ticks=20.0,
                    horizon_1bar_complete=True,
                    mfe_3bar_ticks=8.0,
                    mae_3bar_ticks=24.0,
                    horizon_3bar_complete=True,
                    mfe_6bar_ticks=12.0,
                    mae_6bar_ticks=28.0,
                    horizon_6bar_complete=True,
                ),
            ]
        )

        # Cross-group: historical REVERSE -> live CASE_6_CLOSE_BREAK resets excursions & flag.
        live_cross = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_cross,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone1,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=brk_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="live break reclass",
            created_at_utc=curr_close + 20,
            expires_at_utc=curr_close + 110,
        )
        assert live_cross.event.case_type == "CASE_6_CLOSE_BREAK"
        assert live_cross.event.observed_live is True
        assert live_cross.event.observed_historical is False
        assert live_cross.claim.claim_group == "BREAK"
        assert live_cross.claim.outbox_id is not None
        assert live_cross.event.outbox_id == live_cross.claim.outbox_id
        assert live_cross.event.is_first_in_zone is True
        _assert_event_matches_4tf_snapshot(live_cross.event, brk_snap)
        assert live_cross.event.mfe_1bar_ticks is None
        assert live_cross.event.mae_1bar_ticks is None
        assert live_cross.event.horizon_1bar_complete is None
        assert live_cross.event.mfe_3bar_ticks is None
        assert live_cross.event.mae_3bar_ticks is None
        assert live_cross.event.horizon_3bar_complete is None
        assert live_cross.event.mfe_6bar_ticks is None
        assert live_cross.event.mae_6bar_ticks is None
        assert live_cross.event.horizon_6bar_complete is None

        # Same-group: historical REVERSE -> live CASE_2_STRONG_REVERSE preserves excursions.
        live_same = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_same,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone2,
            case_type="CASE_2_STRONG_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=rev_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="live same group",
            created_at_utc=curr_close + 25,
            expires_at_utc=curr_close + 115,
        )
        # P1-003: same direction and identical bar_close preserves historical excursions.
        assert live_same.event.case_type == "CASE_2_STRONG_REVERSE"
        assert live_same.event.observed_live is True
        assert live_same.event.observed_historical is True
        assert live_same.event.mfe_1bar_ticks == pytest.approx(4.0)
        assert live_same.event.mae_1bar_ticks == pytest.approx(20.0)
        assert live_same.event.horizon_1bar_complete is True
        assert live_same.event.mfe_3bar_ticks == pytest.approx(8.0)
        assert live_same.event.mae_3bar_ticks == pytest.approx(24.0)
        assert live_same.event.horizon_3bar_complete is True
        assert live_same.event.mfe_6bar_ticks == pytest.approx(12.0)
        assert live_same.event.mae_6bar_ticks == pytest.approx(28.0)
        assert live_same.event.horizon_6bar_complete is True
    finally:
        store.close()


async def test_sqlite_bt7h_live_to_historical_reclassification_relinks_outbox_and_flags(
    tmp_path: Path,
) -> None:
    """Contract: When historical upsert reclassifies a live row across claim groups, it preserves
    observed_live, updates outbox_id/is_first_in_zone from bt7h_zone_alert_claims for new_group
    (matching first_event_id -> (outbox_id, True), else (None, False)) without writing to claims
    or alert_outbox, and clears stale break_invalidation_timing / signal_direction flags. Same-group
    historical enrichment preserves outbox_id & is_first_in_zone.

    Defect caught: BT7H-P1-001 / BT7H-P2-002 keeping REVERSE outbox_id/telegram_sent=True on
    CASE_6_CLOSE_BREAK or leaving stale break_invalidation_timing when BREAK -> REVERSE.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    def _zone(zone_id: str, bar2_time: int) -> BT7HZone:
        return BT7HZone(
            zone_id=zone_id,
            kind="LOW",
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version="bt7h_v2",
            bar1_time_utc=t0,
            bar2_time_utc=bar2_time,
            activated_at_close_utc=b1_end,
            invalidated_at_close_utc=b2_end,
            closed_by_bar_time_utc=b1_end,
            bot=5990.0,
            mid=6000.0,
            top=6010.0,
            status="CLOSED",
        )

    zone_rev_to_brk = _zone("z-lh-rev-to-brk", t0)
    zone_brk_to_rev = _zone("z-lh-brk-to-rev", b1_end)
    zone_same_rev = _zone("z-lh-same-rev", b2_end)
    zone_same_brk = _zone("z-lh-same-brk", b2_end + 24_300)
    zone_reclaim_hit = _zone("z-lh-existing-claim", b2_end + 48_600)

    prev_bar = OHLCVBar(
        time=b1_end - 8_100,
        open=6006.0,
        high=6007.0,
        low=6001.0,
        close=6002.0,
        volume=80.0,
        is_closed=True,
    )
    curr_bar = OHLCVBar(
        time=b1_end,
        open=5998.0,
        high=6004.0,
        low=5994.0,
        close=5999.0,
        volume=120.0,
        is_closed=True,
    )
    curr_bar_hist = OHLCVBar(
        time=b1_end,
        open=5998.0,
        high=6004.0,
        low=5992.0,
        close=5997.0,
        volume=150.0,
        is_closed=True,
    )
    _, curr_close = bucket_bounds(curr_bar.time, "135m", root_symbol="MES")
    bars_4tf_live = _build_4tf_bars_ending_at(
        curr_close, base_price=6000.0, volume=40.0, curr_135m_override=curr_bar
    )
    bars_4tf_hist = _build_4tf_bars_ending_at(
        curr_close, base_price=5982.0, volume=45.0, curr_135m_override=curr_bar_hist
    )

    def _snap(
        zone: BT7HZone,
        extra: dict[str, Any] | None = None,
        *,
        corrected: bool = False,
    ) -> Any:
        c_bar = curr_bar_hist if corrected else curr_bar
        bars_by_tf = bars_4tf_hist if corrected else bars_4tf_live
        return build_mtf_feature_snapshot(
            bars_by_tf=bars_by_tf,
            zone=zone,
            prev_135m=prev_bar,
            curr_135m=c_bar,
            trigger_close_utc=curr_close,
            tick_size=0.25,
            root_symbol="MES",
            extra_quality_flags=extra,
        )

    expected_live_snap = _snap(zone_rev_to_brk)
    expected_hist_snap = _snap(zone_rev_to_brk, corrected=True)
    for tf in ("15m", "45m", "135m", "405m"):
        live_tm = expected_live_snap.by_timeframe[tf].tm_value
        hist_tm = expected_hist_snap.by_timeframe[tf].tm_value
        assert live_tm is not None
        assert hist_tm is not None
        assert hist_tm != pytest.approx(live_tm)

    store = SqliteStore(tmp_path / "live_to_hist_reclass.db")
    store.initialize()
    try:
        # 1) REVERSE (delivered outbox_id=1) -> historical CASE_6_CLOSE_BREAK (no BREAK claim)
        evt_1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone_rev_to_brk.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        live_1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_rev_to_brk,
            case_type="CASE_4_WEAK_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(zone_rev_to_brk),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="live weak reverse",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_1.event.outbox_id == 1
        assert live_1.event.is_first_in_zone is True
        assert live_1.event.observed_live is True
        assert await store.mark_outbox_delivered(1, curr_close + 1) is True

        # 2) BREAK (delivered outbox_id=2) -> historical CASE_1_SUPER_REVERSE (clears break flags)
        evt_2 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone_brk_to_rev.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        live_2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_brk_to_rev,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(
                zone_brk_to_rev,
                {"break_invalidation_timing": "same_405m_close", "signal_direction": "SHORT"},
            ),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="live close break",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_2.event.outbox_id == 2
        assert await store.mark_outbox_delivered(2, curr_close + 1) is True

        # 3) Same-group REVERSE -> REVERSE
        evt_3 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone_same_rev.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        live_3 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_3,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_same_rev,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(zone_same_rev),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="live same rev",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_3.event.outbox_id == 3

        # 4) Same-group BREAK (POST_BREAK -> CLOSE_BREAK) updates break_invalidation_timing
        evt_4 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone_same_brk.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        live_4 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_4,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_same_brk,
            case_type="CASE_5_POST_BREAK",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(
                zone_same_brk,
                {"break_invalidation_timing": "prev_405m_close", "signal_direction": "SHORT"},
            ),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="live same brk",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_4.event.outbox_id == 4

        # 5) Existing BREAK claim (outbox_id=5) then live reclassified to REVERSE (outbox_id=6),
        #    then historical restores CASE_6_CLOSE_BREAK -> relinks to BREAK outbox_id=5 & True.
        evt_5 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone_reclaim_hit.zone_id,
            bar_135m_time_utc=curr_bar.time,
        )
        live_5_brk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_5,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_reclaim_hit,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(
                zone_reclaim_hit,
                {"break_invalidation_timing": "same_405m_close", "signal_direction": "SHORT"},
            ),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="live brk first",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_5_brk.event.outbox_id == 5
        await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_5,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone_reclaim_hit,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=_snap(zone_reclaim_hit),
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="live rev override",
            created_at_utc=curr_close + 1,
            expires_at_utc=curr_close + 91,
        )

        with store._lock:
            conn = store._ensure_conn_locked()
            outbox_count_before = int(
                conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0]
            )
            claims_count_before = int(
                conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0]
            )

        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_1,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone_rev_to_brk,
                    case_type="CASE_6_CLOSE_BREAK",
                    curr_135m=curr_bar_hist,
                    bar_135m_close_utc=curr_close,
                    snapshot=_snap(
                        zone_rev_to_brk,
                        {
                            "break_invalidation_timing": "same_405m_close",
                            "signal_direction": "SHORT",
                        },
                        corrected=True,
                    ),
                    updated_at_utc=curr_close + 50,
                    mfe_1bar_ticks=10.0,
                    mae_1bar_ticks=2.0,
                    horizon_1bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_2,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone_brk_to_rev,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_bar_hist,
                    bar_135m_close_utc=curr_close,
                    snapshot=_snap(zone_brk_to_rev, corrected=True),
                    updated_at_utc=curr_close + 50,
                    mfe_1bar_ticks=6.0,
                    mae_1bar_ticks=3.0,
                    horizon_1bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_3,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone_same_rev,
                    case_type="CASE_2_STRONG_REVERSE",
                    curr_135m=curr_bar_hist,
                    bar_135m_close_utc=curr_close,
                    snapshot=_snap(zone_same_rev, corrected=True),
                    updated_at_utc=curr_close + 50,
                    mfe_1bar_ticks=7.0,
                    mae_1bar_ticks=1.0,
                    horizon_1bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_4,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone_same_brk,
                    case_type="CASE_6_CLOSE_BREAK",
                    curr_135m=curr_bar_hist,
                    bar_135m_close_utc=curr_close,
                    snapshot=_snap(
                        zone_same_brk,
                        {
                            "break_invalidation_timing": "same_405m_close",
                            "signal_direction": "SHORT",
                        },
                        corrected=True,
                    ),
                    updated_at_utc=curr_close + 50,
                    mfe_1bar_ticks=9.0,
                    mae_1bar_ticks=2.5,
                    horizon_1bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_5,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone_reclaim_hit,
                    case_type="CASE_6_CLOSE_BREAK",
                    curr_135m=curr_bar_hist,
                    bar_135m_close_utc=curr_close,
                    snapshot=_snap(
                        zone_reclaim_hit,
                        {
                            "break_invalidation_timing": "same_405m_close",
                            "signal_direction": "SHORT",
                        },
                        corrected=True,
                    ),
                    updated_at_utc=curr_close + 50,
                    mfe_1bar_ticks=11.0,
                    mae_1bar_ticks=1.5,
                    horizon_1bar_complete=True,
                ),
            ]
        )

        # Verify historical upsert never touched alert_outbox or bt7h_zone_alert_claims,
        # and old DELIVERED outbox rows remain intact.
        with store._lock:
            conn = store._ensure_conn_locked()
            assert int(conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0]) == (
                outbox_count_before
            )
            assert int(
                conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0]
            ) == claims_count_before
        outbox_1 = await store.get_outbox_alert(1)
        outbox_2 = await store.get_outbox_alert(2)
        assert outbox_1 is not None and outbox_1.status == "DELIVERED"
        assert outbox_2 is not None and outbox_2.status == "DELIVERED"

        ev1 = await store.get_bt7h_signal_event(evt_1)
        assert ev1 is not None
        assert ev1.case_type == "CASE_6_CLOSE_BREAK"
        assert ev1.outbox_id is None
        assert ev1.is_first_in_zone is False
        assert ev1.telegram_sent is False
        assert ev1.observed_live is True
        assert ev1.observed_historical is True
        assert ev1.bar_close == pytest.approx(5997.0)
        assert ev1.sweep_depth_ticks == pytest.approx(32.0)
        _assert_event_matches_4tf_snapshot(ev1, _snap(zone_rev_to_brk, corrected=True))
        assert ev1.mfe_1bar_ticks == pytest.approx(10.0)
        assert ev1.mae_1bar_ticks == pytest.approx(2.0)
        flags1 = json.loads(ev1.quality_flags_json)
        assert flags1["signal_direction"] == "SHORT"
        assert flags1["break_invalidation_timing"] == "same_405m_close"
        assert await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version="bt7h_v2",
            zone_id=zone_rev_to_brk.zone_id,
            claim_group="BREAK",
        ) is None

        ev2 = await store.get_bt7h_signal_event(evt_2)
        assert ev2 is not None
        assert ev2.case_type == "CASE_1_SUPER_REVERSE"
        assert ev2.outbox_id is None
        assert ev2.is_first_in_zone is False
        assert ev2.telegram_sent is False
        assert ev2.observed_live is True
        assert ev2.observed_historical is True
        assert ev2.bar_close == pytest.approx(5997.0)
        assert ev2.sweep_depth_ticks == pytest.approx(32.0)
        _assert_event_matches_4tf_snapshot(ev2, _snap(zone_brk_to_rev, corrected=True))
        assert ev2.mfe_1bar_ticks == pytest.approx(6.0)
        assert ev2.mae_1bar_ticks == pytest.approx(3.0)
        flags2 = json.loads(ev2.quality_flags_json)
        assert "break_invalidation_timing" not in flags2
        assert "signal_direction" not in flags2

        ev3 = await store.get_bt7h_signal_event(evt_3)
        assert ev3 is not None
        assert ev3.case_type == "CASE_2_STRONG_REVERSE"
        assert ev3.outbox_id == 3
        assert ev3.is_first_in_zone is True
        assert ev3.observed_live is True
        assert ev3.observed_historical is True
        assert ev3.bar_close == pytest.approx(5997.0)
        assert ev3.sweep_depth_ticks == pytest.approx(32.0)
        _assert_event_matches_4tf_snapshot(ev3, _snap(zone_same_rev, corrected=True))
        assert ev3.mfe_1bar_ticks == pytest.approx(7.0)
        assert ev3.mae_1bar_ticks == pytest.approx(1.0)

        ev4 = await store.get_bt7h_signal_event(evt_4)
        assert ev4 is not None
        assert ev4.case_type == "CASE_6_CLOSE_BREAK"
        assert ev4.outbox_id == 4
        assert ev4.is_first_in_zone is True
        assert ev4.bar_close == pytest.approx(5997.0)
        assert ev4.sweep_depth_ticks == pytest.approx(32.0)
        _assert_event_matches_4tf_snapshot(ev4, _snap(zone_same_brk, corrected=True))
        assert ev4.mfe_1bar_ticks == pytest.approx(9.0)
        assert ev4.mae_1bar_ticks == pytest.approx(2.5)
        assert json.loads(ev4.quality_flags_json)["break_invalidation_timing"] == (
            "same_405m_close"
        )

        ev5 = await store.get_bt7h_signal_event(evt_5)
        assert ev5 is not None
        assert ev5.case_type == "CASE_6_CLOSE_BREAK"
        assert ev5.outbox_id == 5
        assert ev5.is_first_in_zone is True
        assert ev5.observed_live is True
        assert ev5.observed_historical is True
        assert ev5.bar_close == pytest.approx(5997.0)
        assert ev5.sweep_depth_ticks == pytest.approx(32.0)
        _assert_event_matches_4tf_snapshot(ev5, _snap(zone_reclaim_hit, corrected=True))
        assert ev5.mfe_1bar_ticks == pytest.approx(11.0)
        assert ev5.mae_1bar_ticks == pytest.approx(1.5)
    finally:
        store.close()


async def test_sqlite_bt7h_three_step_live_reverse_hist_break_live_break_expires_reverse_outbox(
    tmp_path: Path,
) -> None:
    """Contract: In a 3-step Live REVERSE (PENDING) -> Historical BREAK -> Live BREAK sequence
    on the same (zone_id, bar_135m_time_utc), the final Live BREAK claim must expire the
    still-PENDING opposite-group REVERSE outbox row found via bt7h_zone_alert_claims, leaving
    only the new BREAK outbox PENDING.

    Defect caught: BT7H-P1-R5-001 / BT7H-P2-004 checking only bt7h_signal_events.outbox_id
    after Historical BREAK already relinked bt7h_signal_events.outbox_id=None, leaving the
    superseded REVERSE outbox PENDING alongside the new BREAK outbox.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    zone = BT7HZone(
        zone_id="z-3step-reclass",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version="bt7h_v2",
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=b2_end,
        closed_by_bar_time_utc=b1_end,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="CLOSED",
    )
    prev_bar = OHLCVBar(
        time=b2_end - 16_200,
        open=6006.0,
        high=6007.0,
        low=6001.0,
        close=6002.0,
        volume=80.0,
        is_closed=True,
    )
    curr_bar = OHLCVBar(
        time=b2_end - 8_100,
        open=5998.0,
        high=6004.0,
        low=5994.0,
        close=5999.0,
        volume=120.0,
        is_closed=True,
    )
    _, curr_close = bucket_bounds(curr_bar.time, "135m", root_symbol="MES")
    assert curr_close == b2_end
    bars_4tf = _build_4tf_bars_ending_at(
        curr_close, base_price=6000.0, curr_135m_override=curr_bar
    )
    rev_snap = build_mtf_feature_snapshot(
        bars_by_tf=bars_4tf,
        zone=zone,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
    )
    brk_snap = build_mtf_feature_snapshot(
        bars_by_tf=bars_4tf,
        zone=zone,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
        extra_quality_flags={
            "break_invalidation_timing": "same_405m_close",
            "signal_direction": "SHORT",
        },
    )
    evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=zone.zone_id,
        bar_135m_time_utc=curr_bar.time,
    )

    store = SqliteStore(tmp_path / "three_step_reclass.db")
    store.initialize()
    try:
        # Step 1: Live REVERSE claims outbox_id=1 (PENDING).
        res_rev = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=rev_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="step 1 live reverse",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert res_rev.event.outbox_id == 1
        assert res_rev.claim.claim_group == "REVERSE"

        # Step 2: Historical BREAK reclassifies event and clears outbox_id=None (no BREAK claim).
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_id,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone,
                    case_type="CASE_6_CLOSE_BREAK",
                    curr_135m=curr_bar,
                    bar_135m_close_utc=curr_close,
                    snapshot=brk_snap,
                    updated_at_utc=curr_close + 10,
                )
            ]
        )
        mid_event = await store.get_bt7h_signal_event(evt_id)
        assert mid_event is not None
        assert mid_event.case_type == "CASE_6_CLOSE_BREAK"
        assert mid_event.outbox_id is None
        outbox_1_mid = await store.get_outbox_alert(1)
        assert outbox_1_mid is not None and outbox_1_mid.status == "PENDING"

        # Step 3: Live BREAK claims outbox_id=2 and must expire REVERSE outbox_id=1.
        res_brk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=brk_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="step 3 live break",
            created_at_utc=curr_close + 20,
            expires_at_utc=curr_close + 110,
        )
        assert res_brk.claimed_first_in_zone is True
        assert res_brk.claim.claim_group == "BREAK"
        assert res_brk.event.outbox_id == 2
        assert res_brk.event.is_first_in_zone is True

        outbox_1_after = await store.get_outbox_alert(1)
        outbox_2_after = await store.get_outbox_alert(2)
        assert outbox_1_after is not None
        assert outbox_1_after.status == "EXPIRED"
        assert outbox_1_after.last_error == "Superseded by cross-group BT_7H reclassification"
        assert outbox_2_after is not None and outbox_2_after.status == "PENDING"

        pending_rows = await store.list_outbox_alerts(status="PENDING")
        assert [row.id for row in pending_rows] == [2]
    finally:
        store.close()


async def test_sqlite_bt7h_partial_6col_unique_index_migrates_and_enforces_single_break_claim(
    tmp_path: Path,
) -> None:
    """Contract: If bt7h_zone_alert_claims has a partial 6-column UNIQUE index (e.g.
    WHERE claim_group = 'REVERSE') instead of a full non-partial 6-column UNIQUE constraint,
    _inspect_bt7h_schema_locked detects partial=1, initialize() rebuilds the table with a full
    6-col UNIQUE constraint, and 2 consecutive live BREAK events on the same zone produce
    exactly 1 BREAK claim.

    Defect caught: BT7H-P1-R5-002 treating any 6-col unique index as valid without checking
    PRAGMA index_list.partial == 0, allowing duplicate BREAK claims on the same zone.
    """
    db_path = tmp_path / "partial_6col_unique.db"
    t0, b1_end, b2_end, _ = _seed_legacy_bt7h_db(
        db_path,
        include_claim_group_col=True,
        include_claims_unique=False,
        seeded_claim_group="REVERSE",
        seeded_claim_id=9,
    )
    with sqlite3.connect(str(db_path)) as raw:
        raw.execute(
            """
            CREATE UNIQUE INDEX idx_bt7h_claims_partial_reverse
                ON bt7h_zone_alert_claims (
                    provider, live_mode, contract_id, calculation_version, zone_id, claim_group
                )
                WHERE claim_group = 'REVERSE'
            """
        )
        raw.commit()
        pre_indexes = raw.execute("PRAGMA index_list(bt7h_zone_alert_claims)").fetchall()
        assert any(int(row[2]) == 1 and int(row[4]) == 1 for row in pre_indexes)

    store = SqliteStore(db_path)
    store.initialize()
    try:
        with sqlite3.connect(str(db_path)) as post_raw:
            post_indexes = post_raw.execute("PRAGMA index_list(bt7h_zone_alert_claims)").fetchall()
            post_unique_entries = [
                (
                    int(row[4]),
                    [
                        str(col_row[2])
                        for col_row in post_raw.execute(
                            f'PRAGMA index_info("{str(row[1]).replace(chr(34), chr(34) * 2)}")'
                        ).fetchall()
                    ],
                )
                for row in post_indexes
                if int(row[2]) == 1
            ]
        assert post_unique_entries == [
            (
                0,
                [
                    "provider",
                    "live_mode",
                    "contract_id",
                    "calculation_version",
                    "zone_id",
                    "claim_group",
                ],
            )
        ]

        cid = "CON.F.US.MES.Z26"
        zone = BT7HZone(
            zone_id="z-partial-brk",
            kind="LOW",
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version="bt7h_v2",
            bar1_time_utc=t0,
            bar2_time_utc=t0,
            activated_at_close_utc=b1_end,
            invalidated_at_close_utc=b2_end,
            closed_by_bar_time_utc=b1_end,
            bot=5990.0,
            mid=6000.0,
            top=6010.0,
            status="CLOSED",
        )
        bar_1 = OHLCVBar(
            time=b2_end - 8_100,
            open=5995.0,
            high=5999.0,
            low=5993.0,
            close=5998.0,
            volume=100.0,
            is_closed=True,
        )
        _, bar_1_end = bucket_bounds(bar_1.time, "135m", root_symbol="MES")
        bar_2 = OHLCVBar(
            time=bar_1_end,
            open=5997.0,
            high=6000.0,
            low=5994.0,
            close=5996.0,
            volume=110.0,
            is_closed=True,
        )
        _, bar_2_end = bucket_bounds(bar_2.time, "135m", root_symbol="MES")

        snap_1 = build_mtf_feature_snapshot(
            bars_by_tf=_build_4tf_bars_ending_at(
                bar_1_end, base_price=5996.0, curr_135m_override=bar_1
            ),
            zone=zone,
            prev_135m=bar_1,
            curr_135m=bar_1,
            trigger_close_utc=bar_1_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        snap_2 = build_mtf_feature_snapshot(
            bars_by_tf=_build_4tf_bars_ending_at(
                bar_2_end, base_price=5996.0, curr_135m_override=bar_2
            ),
            zone=zone,
            prev_135m=bar_1,
            curr_135m=bar_2,
            trigger_close_utc=bar_2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        evt_1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone.zone_id,
            bar_135m_time_utc=bar_1.time,
        )
        evt_2 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=zone.zone_id,
            bar_135m_time_utc=bar_2.time,
        )

        res_1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_6_CLOSE_BREAK",
            curr_135m=bar_1,
            bar_135m_close_utc=bar_1_end,
            snapshot=snap_1,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="break 1",
            created_at_utc=bar_1_end,
            expires_at_utc=bar_1_end + 90,
        )
        res_2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bar_2,
            bar_135m_close_utc=bar_2_end,
            snapshot=snap_2,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="break 2",
            created_at_utc=bar_2_end,
            expires_at_utc=bar_2_end + 90,
        )
        assert res_1.claimed_first_in_zone is True
        assert res_2.claimed_first_in_zone is False
        assert res_2.event.is_first_in_zone is False
        assert res_2.event.outbox_id is None

        with store._lock:
            conn = store._ensure_conn_locked()
            brk_claim_count = int(
                conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM bt7h_zone_alert_claims
                    WHERE zone_id = 'z-partial-brk' AND claim_group = 'BREAK'
                    """
                ).fetchone()[0]
            )
        assert brk_claim_count == 1
    finally:
        store.close()


async def test_sqlite_bt7h_historical_refresh_clears_recoverable_mtf_flags_preserves_sticky(
    tmp_path: Path,
) -> None:
    """Contract: When an initial live BT_7H snapshot records missing_15m_bars=True (with
    tm_15m_value=None) and sticky context flags (live_captured, gap_in_405m_history,
    defective_135m_bar), a subsequent historical upsert with complete 15m MTF data clears
    missing_15m_bars from quality_flags_json and updates tm_15m_value while preserving sticky
    non-recoverable flags.

    Defect caught: BT7H-P1-R5-003 OR-merging recoverable missing/stale/warmup MTF flags from
    existing_json so stale missing_15m_bars=True persisted even after 15m data was repaired.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, b1_end = bucket_bounds(t0, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")
    cid = "CON.F.US.MES.Z26"

    zone = BT7HZone(
        zone_id="z-mtf-flag-recover",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=t0,
        bar2_time_utc=t0,
        activated_at_close_utc=b1_end,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=5990.0,
        mid=6000.0,
        top=6010.0,
        status="ACTIVE",
    )
    prev_bar = OHLCVBar(
        time=b1_end - 8_100,
        open=6006.0,
        high=6007.0,
        low=6001.0,
        close=6002.0,
        volume=80.0,
        is_closed=True,
    )
    curr_bar = OHLCVBar(
        time=b1_end,
        open=5998.0,
        high=6004.0,
        low=5994.0,
        close=5999.0,
        volume=120.0,
        is_closed=True,
    )
    _, curr_close = bucket_bounds(curr_bar.time, "135m", root_symbol="MES")

    complete_4tf = _build_4tf_bars_ending_at(
        curr_close, base_price=6000.0, curr_135m_override=curr_bar
    )
    degraded_bars = {
        "45m": complete_4tf["45m"][-5:],  # triggers warmup_45m_tm & warmup_45m_vol_sma20
        "135m": complete_4tf["135m"],
        "405m": complete_4tf["405m"],
    }
    degraded_snap = build_mtf_feature_snapshot(
        bars_by_tf=degraded_bars,
        zone=zone,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
        extra_quality_flags={
            "live_captured": True,
            "gap_in_405m_history": True,
            "defective_135m_bar": True,
        },
    )
    degraded_flags = json.loads(degraded_snap.quality_flags_json)
    assert degraded_snap.by_timeframe["15m"].tm_value is None
    assert degraded_flags["missing_15m_bars"] is True
    assert degraded_flags["warmup_45m_tm"] is True

    refreshed_snap = build_mtf_feature_snapshot(
        bars_by_tf=complete_4tf,
        zone=zone,
        prev_135m=prev_bar,
        curr_135m=curr_bar,
        trigger_close_utc=curr_close,
        tick_size=0.25,
        root_symbol="MES",
        extra_quality_flags={"historical_backfill": True},
    )
    refreshed_flags = json.loads(refreshed_snap.quality_flags_json)
    assert refreshed_snap.by_timeframe["15m"].tm_value is not None
    assert "missing_15m_bars" not in refreshed_flags
    assert "warmup_45m_tm" not in refreshed_flags

    evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=zone.zone_id,
        bar_135m_time_utc=curr_bar.time,
    )

    store = SqliteStore(tmp_path / "mtf_flag_recover.db")
    store.initialize()
    try:
        live_res = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_bar,
            bar_135m_close_utc=curr_close,
            snapshot=degraded_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="degraded live",
            created_at_utc=curr_close,
            expires_at_utc=curr_close + 90,
        )
        assert live_res.event.tm_15m_value is None
        assert json.loads(live_res.event.quality_flags_json)["missing_15m_bars"] is True

        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_id,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=cid,
                    zone=zone,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_bar,
                    bar_135m_close_utc=curr_close,
                    snapshot=refreshed_snap,
                    updated_at_utc=curr_close + 30,
                )
            ]
        )

        ev_after = await store.get_bt7h_signal_event(evt_id)
        assert ev_after is not None
        _assert_event_matches_4tf_snapshot(ev_after, refreshed_snap)
        flags_after = json.loads(ev_after.quality_flags_json)
        assert "missing_15m_bars" not in flags_after
        assert "warmup_45m_tm" not in flags_after
        assert "warmup_45m_vol_sma20" not in flags_after
        assert flags_after["live_captured"] is True
        assert flags_after["historical_backfill"] is True
        assert flags_after["gap_in_405m_history"] is True
        assert flags_after["defective_135m_bar"] is True
    finally:
        store.close()


def test_405m_gate_scanner_empty_bars_pure_adapter_predicate() -> None:
    """Contract: DR-001 pure scanner closed_corrupted predicate handles empty and non-empty
    bars_405m with strict half-open [start, end) boundary semantics.

    Defect caught: Off-by-one boundary on trigger_close_utc or bars_405m[0].time, or crashing
    when bars_405m is empty.
    """
    assert compute_scanner_405m_closed_corrupted([], 200, [(200, 230)]) is False
    assert compute_scanner_405m_closed_corrupted([], 200, [(199, 230)]) is True
    assert compute_scanner_405m_closed_corrupted([], 200, []) is False

    b1 = OHLCVBar(100, 6000.0, 6002.0, 5998.0, 6001.0, 10.0, is_closed=True)
    b2 = OHLCVBar(150, 6001.0, 6003.0, 5999.0, 6002.0, 10.0, is_closed=True)
    assert compute_scanner_405m_closed_corrupted([b1, b2], 200, [(50, 100), (200, 230)]) is False
    assert compute_scanner_405m_closed_corrupted([b1, b2], 200, [(120, 140)]) is True
    assert compute_scanner_405m_closed_corrupted([b1, b2], 200, [(199, 230)]) is True


async def _run_scanner_gate_scenario(
    tmp_path: Path,
    *,
    scenario: str,
    fault_mode: str = "none",
    retry_once: bool = False,
    monkeypatch: pytest.MonkeyPatch | None = None,
) -> dict[str, Any]:
    """Run AlertService live scanner over 23 tradable 405m bars yielding both REVERSE & BREAK."""
    import app.engine.bt7h_signals as bt7h_sig_mod

    cid = "CON.F.US.MES.Z26"
    bars_405_rev: list[OHLCVBar] = []
    cur_r = first_bucket_open_at_or_after(_et_ts(2026, 11, 1, 18, 0), "405m")
    while len(bars_405_rev) < 24:
        b_open, b_end = bucket_bounds(cur_r, "405m", root_symbol="MES")
        if has_open_session_in_range(b_open, b_end, root_symbol="MES"):
            idx = len(bars_405_rev)
            if idx < 20:
                op = 5989.5 + (idx % 2) * 0.5
                cl = op + 0.5
                bars_405_rev.append(
                    OHLCVBar(b_open, op, cl + 1.0, op - 1.0, cl, 100.0, is_closed=True)
                )
            elif idx == 20:
                # Green anchor for HIGH zone: mid_body = 6010
                bars_405_rev.append(
                    OHLCVBar(b_open, 6000.0, 6021.0, 5999.0, 6020.0, 120.0, is_closed=True)
                )
            elif idx == 21:
                # Red confirms HIGH zone [5990, 6018], mid = 6004 (< 6010), flips TM to BEAR
                bars_405_rev.append(
                    OHLCVBar(b_open, 6018.0, 6019.0, 5989.0, 5990.0, 120.0, is_closed=True)
                )
            elif idx == 22:
                # Red anchor for LOW zone: mid_body = 5985
                bars_405_rev.append(
                    OHLCVBar(b_open, 5990.0, 5991.0, 5979.0, 5980.0, 120.0, is_closed=True)
                )
            else:
                # idx == 23 (closes 17:00 ET before maintenance gap): LOW zone [5980, 6002], BULL
                bars_405_rev.append(
                    OHLCVBar(b_open, 5980.0, 6003.0, 5979.0, 6002.0, 120.0, is_closed=True)
                )
        cur_r = first_bucket_open_at_or_after(b_end, "405m")

    # Bar 24 (opens 18:00 ET after maintenance break): closes at 6006 (> HIGH mid 6004)
    prev_405_close = bucket_bounds(bars_405_rev[-1].time, "405m", root_symbol="MES")[1]
    next_open = first_bucket_open_at_or_after(prev_405_close, "405m")
    while True:
        b_open, b_end = bucket_bounds(next_open, "405m", root_symbol="MES")
        if has_open_session_in_range(b_open, b_end, root_symbol="MES"):
            bar_405_22 = OHLCVBar(b_open, 5995.0, 6008.0, 5992.0, 6006.0, 150.0, is_closed=True)
            break
        next_open = first_bucket_open_at_or_after(b_end, "405m")

    # 135m bars inside & after bar_405_22:
    # 135m[1] (s1) triggers CASE_1 REVERSE on LOW; 135m[3] (s3) triggers CASE_5 POST_BREAK on HIGH.
    s0 = bar_405_22.time
    _, s1 = bucket_bounds(s0, "135m", root_symbol="MES")
    _, s2 = bucket_bounds(s1, "135m", root_symbol="MES")
    _, s1_end = bucket_bounds(s1, "135m", root_symbol="MES")
    _, s2_end = bucket_bounds(s2, "135m", root_symbol="MES")
    assert s2_end == bucket_bounds(bar_405_22.time, "405m", root_symbol="MES")[1]
    s3, s3_end = bucket_bounds(
        first_bucket_open_at_or_after(s2_end, "135m"), "135m", root_symbol="MES"
    )

    bar_135_0 = OHLCVBar(s0, 5995.0, 5997.0, 5992.0, 5994.0, 80.0, is_closed=True)
    bar_135_rev = OHLCVBar(s1, 5993.0, 6007.0, 5990.0, 6006.0, 90.0, is_closed=True)
    bar_135_mid = OHLCVBar(s2, 6005.0, 6007.0, 6004.5, 6006.5, 85.0, is_closed=True)
    # 135m[3]: prev=6006.5 (>6004), open=6007, low=6004.5 (<=6018), close=6005 (<open, >=6004)
    bar_135_brk = OHLCVBar(s3, 6007.0, 6008.0, 6004.5, 6005.0, 95.0, is_closed=True)

    clock = _MutableClock(s1_end + 5)
    run_dir = tmp_path / f"{scenario}_{fault_mode}_{int(retry_once)}"
    run_dir.mkdir(parents=True, exist_ok=True)
    settings = Settings(
        data_dir=run_dir / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-gate-secret",
        telegram_chat_id="-100999888777",
        alert_retry_backoff_sec=[0.01],
        alert_max_retries=2,
    )
    sqlite_store = SqliteStore(run_dir / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    sent_texts: list[str] = []
    send_attempts = 0

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        nonlocal send_attempts
        send_attempts += 1
        if retry_once and send_attempts in (1, 3):
            return httpx.Response(500, json={"ok": False, "description": "transient 500"})
        payload = json.loads(request.content.decode("utf-8"))
        sent_texts.append(payload["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": send_attempts}})

    try:
        key_405 = StorageDatasetKey("topstepx", True, cid, "405m")
        await parquet_store.upsert_bars(
            key_405,
            [*bars_405_rev, bar_405_22],
            root_symbol="MES",
            now_utc=s3_end + 60,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_135_0, bar_135_rev, bar_135_mid, bar_135_brk],
            root_symbol="MES",
            now_utc=s3_end + 60,
        )

        # Configure coverage defects for 405m
        start_405 = bars_405_rev[0].time
        if scenario == "external_exact_touch":
            # Strictly outside [start_405, trigger_close_utc) for BOTH triggers (s1_end, s3_end)
            await sqlite_store.record_coverage(
                key_405, start_405 - 50, start_405, status="CORRUPTED"
            )
            await sqlite_store.record_coverage(key_405, s3_end, s3_end + 30, status="CORRUPTED")
        elif scenario == "repaired_pgap":
            # Repaired PROVIDER_GAP inside [start_405, s1_end) covered by COMPLETE 15m spans
            gap_s = bars_405_rev[3].time
            gap_e = bucket_bounds(gap_s, "405m", root_symbol="MES")[1]
            await sqlite_store.record_coverage(key_405, gap_s, gap_e, status="PROVIDER_GAP")
            await sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", True, cid, "15m"),
                gap_s,
                gap_e,
                status="COMPLETE",
            )
            b3 = bars_405_rev[3]
            sub_15s: list[OHLCVBar] = []
            c15 = gap_s
            while c15 < gap_e:
                sub_15s.append(
                    OHLCVBar(
                        c15,
                        b3.open,
                        b3.high,
                        b3.low,
                        b3.close,
                        b3.volume / 27.0,
                        is_closed=True,
                    )
                )
                c15 += 900
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "15m"),
                sub_15s,
                root_symbol="MES",
                now_utc=s3_end + 60,
            )
        elif scenario == "interior_defect":
            # Maintenance-break defect between bar 3 and bar 4 touches zero 405m bars
            day1_close = bucket_bounds(bars_405_rev[3].time, "405m", root_symbol="MES")[1]
            await sqlite_store.record_coverage(
                key_405, day1_close + 60, day1_close + 120, status="CORRUPTED"
            )
        elif scenario == "crossing_defect":
            # Defect crossing s3_end [s3_end - 1, s3_end + 30) touches zero closed 405m bars
            await sqlite_store.record_coverage(
                key_405, s3_end - 1, s3_end + 30, status="CORRUPTED"
            )
        elif scenario == "interior_bar_defect":
            # Interior defect touching an early closed bar [bars_405_rev[2].time, +60)
            await sqlite_store.record_coverage(
                key_405, bars_405_rev[2].time, bars_405_rev[2].time + 60, status="CORRUPTED"
            )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            ctx_mp = monkeypatch.context() if monkeypatch is not None else None
            mp = ctx_mp.__enter__() if ctx_mp is not None else None
            try:
                if fault_mode == "derive_fail" and mp is not None:
                    def _boom_derive(**_kw: Any) -> Any:
                        raise RuntimeError("injected derive fail")

                    mp.setattr(
                        bt7h_sig_mod, "_derive_optional_405m_gate_fields", _boom_derive
                    )
                elif fault_mode == "format_fail" and mp is not None:
                    def _boom_fmt(*_a: Any, **_kw: Any) -> str:
                        raise RuntimeError("injected format fail")

                    mp.setattr(
                        bt7h_sig_mod, "_format_405m_gate_telegram_line", _boom_fmt
                    )

                # Trigger 1: REVERSE (CASE_1_SUPER_REVERSE) at s1_end
                res_rev = await alert_svc.handle_bar_signal(
                    AggregatedBarEvent(cid, True, "135m", bar_135_rev, root_symbol="MES"),
                    tag=None,
                )
                assert len(res_rev) == 1
                await alert_svc.process_once()
                if retry_once:
                    clock.now += 2
                    await alert_svc.process_once()

                # Trigger 2: BREAK (CASE_5_POST_BREAK) at s3_end
                clock.now = s3_end + 5
                res_brk = await alert_svc.handle_bar_signal(
                    AggregatedBarEvent(cid, True, "135m", bar_135_brk, root_symbol="MES"),
                    tag=None,
                )
                assert len(res_brk) == 1
                await alert_svc.process_once()
                if retry_once:
                    clock.now += 2
                    await alert_svc.process_once()
            finally:
                if ctx_mp is not None:
                    ctx_mp.__exit__(None, None, None)

            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            events_by_case = {e.case_type: e for e in events}
            with sqlite3.connect(run_dir / "meta.db") as conn:
                claims = conn.execute(
                    "SELECT zone_id, claim_group, first_event_id "
                    "FROM bt7h_zone_alert_claims ORDER BY claim_group"
                ).fetchall()
                outbox_rows = conn.execute(
                    "SELECT strategy_version, status, attempt_count, payload_text "
                    "FROM alert_outbox ORDER BY id"
                ).fetchall()

            return {
                "events_by_case": events_by_case,
                "claims": claims,
                "outbox_rows": outbox_rows,
                "sent_texts": sent_texts,
                "send_attempts": send_attempts,
            }
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


async def test_405m_gate_dr001_dr_new_01_scanner_scoping_and_legacy_sqlite_parity(
    tmp_path: Path,
) -> None:
    """Contract: DR-001 & DR-NEW-01 scanner cutoff/window scoping keeps usable non-N/A Gate on
    exact-touch external defects and repaired provider gaps, degrades to N/A on interior/crossing
    defects, and preserves 100% legacy bt7h_signal_events.quality_flags_json and semantic
    event/claim parity across REVERSE and BREAK with zero ephemeral Gate keys in SQLite.

    Defect caught: Transient closed_405m_corrupted leaking into quality_flags_json/SQLite,
    dataset-wide defective_405m_coverage corrupting Gate on external/repaired spans, or missing
    degradation on interior/crossing defects.
    """
    baseline = await _run_scanner_gate_scenario(tmp_path, scenario="baseline_clean")
    ext_touch = await _run_scanner_gate_scenario(tmp_path, scenario="external_exact_touch")
    repaired = await _run_scanner_gate_scenario(tmp_path, scenario="repaired_pgap")
    interior = await _run_scanner_gate_scenario(tmp_path, scenario="interior_defect")
    crossing = await _run_scanner_gate_scenario(tmp_path, scenario="crossing_defect")
    interior_bar = await _run_scanner_gate_scenario(tmp_path, scenario="interior_bar_defect")

    # Baseline, exact-touch, and repaired gap emit usable non-N/A Gate on REVERSE & BREAK
    for name, res in (("baseline", baseline), ("ext_touch", ext_touch), ("repaired", repaired)):
        assert len(res["sent_texts"]) == 2, name
        assert "🟢 OK (LONG Allowed ·" in res["sent_texts"][0], name
        assert "🔴 NO LONG (Spike ·" in res["sent_texts"][1], name
        assert "405m GATE [FUT]: N/A" not in res["sent_texts"][0], name
        assert "405m GATE [FUT]: N/A" not in res["sent_texts"][1], name

    # Interior non-bar & interior bar defects degrade Gate to N/A on both REVERSE & BREAK
    for name, res in (("interior", interior), ("interior_bar", interior_bar)):
        assert len(res["sent_texts"]) == 2, name
        assert res["sent_texts"][0].endswith("\n⚪ 405m GATE [FUT]: N/A"), name
        assert res["sent_texts"][1].endswith("\n⚪ 405m GATE [FUT]: N/A"), name

    # Crossing defect [s3_end - 1, s3_end + 30) leaves REVERSE at s1_end OK and degrades BREAK
    assert len(crossing["sent_texts"]) == 2
    assert "🟢 OK (LONG Allowed ·" in crossing["sent_texts"][0]
    assert crossing["sent_texts"][1].endswith("\n⚪ 405m GATE [FUT]: N/A")

    # Exact SQLite quality_flags_json and semantic parity on identical underlying coverage
    assert ext_touch["claims"] == crossing["claims"]
    assert baseline["claims"] == repaired["claims"]
    assert len(ext_touch["claims"]) == 2  # 1 BREAK + 1 REVERSE

    for case_name in ("CASE_1_SUPER_REVERSE", "CASE_5_POST_BREAK"):
        ev_ext = ext_touch["events_by_case"][case_name]
        ev_int = interior["events_by_case"][case_name]
        ev_cross = crossing["events_by_case"][case_name]
        assert ev_ext.event_id == ev_cross.event_id
        assert ev_ext.zone_kind == ev_cross.zone_kind
        assert ev_ext.case_type == ev_cross.case_type
        assert ev_ext.is_first_in_zone == ev_cross.is_first_in_zone
        assert ev_ext.telegram_sent == ev_cross.telegram_sent
        assert json.loads(ev_ext.quality_flags_json) == json.loads(ev_cross.quality_flags_json)
        assert ev_ext.tm_405m_value == ev_cross.tm_405m_value
        assert ev_ext.tm_405m_dir == ev_cross.tm_405m_dir
        assert ev_ext.cci_405m == ev_cross.cci_405m
        assert ev_ext.tm_405m_bars_since_flip == ev_cross.tm_405m_bars_since_flip

        ev_base = baseline["events_by_case"][case_name]
        ev_rep = repaired["events_by_case"][case_name]
        assert ev_base.event_id == ev_rep.event_id
        assert ev_base.tm_405m_value == ev_rep.tm_405m_value
        assert ev_base.tm_405m_dir == ev_rep.tm_405m_dir
        assert ev_base.cci_405m == ev_rep.cci_405m
        assert ev_base.tm_405m_bars_since_flip == ev_rep.tm_405m_bars_since_flip
        assert "defective_405m_coverage" not in json.loads(ev_rep.quality_flags_json)

        # No ephemeral Gate key may ever enter SQLite quality_flags_json
        for ev in (
            ev_base,
            ev_rep,
            ev_ext,
            ev_int,
            ev_cross,
            interior_bar["events_by_case"][case_name],
        ):
            parsed_flags = json.loads(ev.quality_flags_json)
            for forbidden_key in (
                "closed_405m_corrupted",
                "gate_405m",
                "gate_405m_closed_corrupted",
            ):
                assert forbidden_key not in parsed_flags


async def test_405m_gate_dr003_service_fault_injection_reverse_and_break_and_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: DR-003 injected failures in optional 405m derivation or Gate formatter never
    block alert emission, alter event_id/claims/quality_flags_json, or break outbox dedup/retries
    across both REVERSE and BREAK.

    Defect caught: Gate enrichment exception aborting scanner persistence or breaking outbox retry.
    """
    baseline = await _run_scanner_gate_scenario(
        tmp_path, scenario="baseline_clean", fault_mode="none", retry_once=True
    )
    derive_fail = await _run_scanner_gate_scenario(
        tmp_path,
        scenario="baseline_clean",
        fault_mode="derive_fail",
        retry_once=True,
        monkeypatch=monkeypatch,
    )
    format_fail = await _run_scanner_gate_scenario(
        tmp_path,
        scenario="baseline_clean",
        fault_mode="format_fail",
        retry_once=True,
        monkeypatch=monkeypatch,
    )

    assert baseline["claims"] == derive_fail["claims"] == format_fail["claims"]
    for res in (baseline, derive_fail, format_fail):
        assert res["send_attempts"] == 4  # 2 events x (1 failed 500 + 1 retry 200)
        assert len(res["sent_texts"]) == 2
        assert all(row[1] == "DELIVERED" and row[2] == 2 for row in res["outbox_rows"])
        assert [row[0] for row in res["outbox_rows"]] == [row[0] for row in baseline["outbox_rows"]]

    for case_name in ("CASE_1_SUPER_REVERSE", "CASE_5_POST_BREAK"):
        ev_b = baseline["events_by_case"][case_name]
        ev_d = derive_fail["events_by_case"][case_name]
        ev_f = format_fail["events_by_case"][case_name]
        assert ev_b.event_id == ev_d.event_id == ev_f.event_id
        assert (
            json.loads(ev_b.quality_flags_json)
            == json.loads(ev_d.quality_flags_json)
            == json.loads(ev_f.quality_flags_json)
        )

    for idx, case_name in enumerate(("CASE_1_SUPER_REVERSE", "CASE_5_POST_BREAK")):
        ev_id = baseline["events_by_case"][case_name].event_id
        expected_base = baseline["sent_texts"][idx].rsplit("\n", 1)[0]
        assert expected_base.endswith(f"⚠️ <code>{ev_id}</code>")
        assert derive_fail["sent_texts"][idx] == expected_base
        assert format_fail["sent_texts"][idx] == expected_base
        assert "405m GATE" not in derive_fail["sent_texts"][idx]
        assert "405m GATE" not in format_fail["sent_texts"][idx]
