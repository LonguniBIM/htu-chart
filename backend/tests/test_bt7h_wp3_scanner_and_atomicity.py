"""Value-first tests for Milestone 1 WP3: scanner lifecycle, close-time sync, and atomicity."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator
from app.engine.bt7h import BT7H_CALCULATION_VERSION, compute_bt7h_zones
from app.engine.bt7h_signals import (
    BT7H_STRATEGY_ID,
    build_mtf_feature_snapshot,
    compute_bt7h_event_id,
)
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
from app.services.alert_service import AlertService
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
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


async def test_wp3_f01_scanner_persists_without_ws_and_handles_rollover_and_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: F-01 scanner subscribes MES/MNQ/MYM/MGC independently of WS and handles rollover.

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

            for _ in range(100):
                if live_feed.feed_state == "LIVE":
                    break
                await asyncio.sleep(0.01)

            assert set(live_feed.active_contracts) == {
                "CON.F.US.MES.Z26",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MYM.Z26",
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
            }
            assert stop_calls == 0

            # Contract rollover + MGC recovery + mode switch sim -> live
            contract_state["suffix"] = "H27"
            contract_state["fail_mgc"] = False
            await auth.login("alice", "super-secret-api-key", live=True)
            await live_feed.on_auth_connected()
            for _ in range(100):
                if (
                    live_feed.feed_state == "LIVE"
                    and "CON.F.US.MGC.H27" in live_feed.active_contracts
                ):
                    break
                await asyncio.sleep(0.01)

            assert set(live_feed.active_contracts) == {
                "CON.F.US.MES.H27",
                "CON.F.US.MNQ.H27",
                "CON.F.US.MYM.H27",
                "CON.F.US.MGC.H27",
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
    bar_405_1 = OHLCVBar(b1_open, 5992.0, 6012.0, 5991.0, 6010.0, 600.0, is_closed=True)  # Green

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
    bar_135_3 = OHLCVBar(t_135_3, 5997.5, 6004.0, 6000.5, 6003.0, 120.0, is_closed=True)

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

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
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
            assert "BT_7H_LOW" in sent_texts[0]
            assert "Case 1" in sent_texts[0]
            assert "15m:" in sent_texts[0] and "405m:" in sent_texts[0]

            # Event 2 on same zone; t_135_3_end < b3_end so future_405_3 is excluded,
            # and partial_15m on b2_open is rejected by complete-bucket validation!
            assert t_135_3_end < b3_end
            clock.now = t_135_3_end + 5
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [bar_135_2, bar_135_3],
                root_symbol="MES",
                now_utc=t_135_3_end + 5,
            )
            evt3 = AggregatedBarEvent(cid, True, "135m", bar_135_3, root_symbol="MES")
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
                if len(app.state.live_feed_service.active_contracts) == 4:
                    break
                await asyncio.sleep(0.01)

            assert set(app.state.live_feed_service.active_contracts) == {
                "CON.F.US.MES.Z26",
                "CON.F.US.MNQ.Z26",
                "CON.F.US.MYM.Z26",
                "CON.F.US.MGC.Z26",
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
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    sent_texts: list[str] = []

    async def tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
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
            for _ in range(100):
                if live_feed.feed_state == "LIVE":
                    break
                await asyncio.sleep(0.01)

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
            assert len(res) == 1
            await alert_svc.process_once()
            assert len(sent_texts) == 1
            assert "405m: N/A" not in sent_texts[0]
            assert "405m: " in sent_texts[0]
            assert len(await sqlite_store.list_bt7h_signal_events(contract_id=cid)) == 1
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
            gap_405_green = OHLCVBar(b2, 5992.0, 6012.0, 5991.0, 6010.0, 100.0, is_closed=True)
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

            # Now fill b1 as Red so [b1, b2] is genuinely adjacent and forms BT_7H_LOW (mid=6000).
            adj_405_b1 = OHLCVBar(b1, 6008.0, 6009.0, 5989.0, 5990.0, 100.0, is_closed=True)
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "405m"),
                [adj_405_b1],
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
