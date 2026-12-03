"""Regression and unit tests for MYM/MGC 15m-complete HTF PROVIDER_GAP healing and [LIVE] label."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, cast

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zone_id
from app.engine.bt7h_signals import (
    BT7H_SESSION_BUCKET_VERSION,
    BT7HMtfSnapshot,
    BT7HTfSnapshot,
    compute_bt7h_event_id,
    format_bt7h_telegram_message,
    format_bt7h_test_telegram_message,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
)
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import SIGNALR_RECORD_SEPARATOR, SignalRMarketHub

TEST_PASSWORD_HASH = PasswordHasher().hash("mym-pgap-bugfix-pass")
CID_MYM = "CON.F.US.MYM.Z26"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _MutableClock:
    def __init__(self, initial_utc: int) -> None:
        self.now = initial_utc

    def __call__(self) -> int:
        return self.now


class _StubHub:
    def __init__(self) -> None:
        self.is_connected = True
        self.last_event_monotonic: float | None = 100.0
        self.queue_overflow_count = 0
        self.connected_token_digest: str | None = None
        self._on_event: Any = None

    def has_pending_subscription(self, _cid: str) -> bool:
        return False

    async def update_contracts(self, _contracts: Any, *, live_mode: bool) -> None:
        return None

    async def sync_contracts(self, _contracts: Any, *, live_mode: bool) -> None:
        return None

    async def trigger_reconnect(self) -> None:
        return None

    async def stop(self) -> None:
        self.is_connected = False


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


def _wire_bar(
    ts: int | str,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    vol: float = 5.0,
) -> dict[str, Any]:
    return {"t": ts, "o": open_p, "h": high_p, "l": low_p, "c": close_p, "v": vol}


async def test_bug1_mym_15m_complete_heals_htf_provider_gap_and_fires_bt7h_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: When 15m REST coverage is COMPLETE, stale PROVIDER_GAP on 45m/135m/405m/1m
    must not block AlertService or wipe resampled 405m BT_7H zones.

    Defect caught: Illiquid zero-trade 1m minutes stamped PROVIDER_GAP on HTFs, causing
    AlertService._bucket_intersects_defective_coverage and _load_causal_tf_bars to drop
    MYM BT_7H alerts even though 15m coverage was 100% COMPLETE.
    """
    cid = CID_MYM
    live_mode = False
    t_now = _et_ts(2026, 11, 16, 9, 46, 0)
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    _, prev_135_end = bucket_bounds(b_prev_135, "135m", root_symbol="MYM")
    _, zone_405_curr_end = bucket_bounds(b_zone_405_curr, "405m", root_symbol="MYM")
    history_start = _et_ts(2026, 11, 13, 18, 0, 0)

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(history_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            bars_15m.append(
                OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-mym-secret",
        telegram_chat_id="-10099887766",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(
            key_15m,
            bars_15m[0].time,
            curr_135_end,
            status="COMPLETE",
        )

        # Simulate stale PROVIDER_GAP stamped by zero-trade 1m recovery on 405m, 135m, 45m, and 1m
        for tf, g_s, g_e in (
            ("405m", b_zone_405_prev, zone_405_curr_end),
            ("135m", b_prev_135, curr_135_end),
            ("45m", b_prev_135, curr_135_end),
            ("1m", b_prev_135 + 60, b_prev_135 + 120),
        ):
            await sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", live_mode, cid, tf),
                g_s,
                g_e,
                status="PROVIDER_GAP",
                provider_gap=True,
            )

        tg_bodies: list[dict[str, Any]] = []

        def _capture_tg(req: httpx.Request) -> httpx.Response:
            tg_bodies.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p201"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(_capture_tg)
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
            curr_135 = OHLCVBar(
                b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True
            )
            results = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert len(results) == 1
            stats = await alert_svc.process_once()
            assert stats.delivered == 1
            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 1
            expected_zone_id = compute_bt7h_zone_id(
                provider="topstepx",
                live_mode=live_mode,
                contract_id=cid,
                calculation_version=BT7H_CALCULATION_VERSION,
                kind="LOW",
                bar1_time_utc=b_zone_405_curr,
                bar2_time_utc=b_zone_405_curr,
            )
            assert events[0].zone_id == expected_zone_id
            assert events[0].zone_kind == "LOW"
            assert events[0].case_type == "CASE_1_SUPER_REVERSE"
            assert "defective_405m_coverage" not in events[0].quality_flags_json
            assert "defective_135m_coverage" not in events[0].quality_flags_json
            assert "defective_45m_coverage" not in events[0].quality_flags_json
            assert len(tg_bodies) == 1
            tg_text = str(tg_bodies[0]["text"])
            assert "🤖 <b>[LIVE] MYM · BT_7H_LOW</b>" in tg_text
            assert "<code>CON.F.US.MYM.Z26</code>" in tg_text
            assert "[SIM]" not in tg_text
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_bug1_live_feed_1m_recovery_skips_15m_aligned_htf_pgap_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: _recover_higher_timeframes_from_1m skips writing PROVIDER_GAP on all
    _HTF_15M_ALIGNED_TFS where 15m is already COMPLETE (without writing fake COMPLETE on HTFs),
    while non-15m-aligned 5m still records PROVIDER_GAP.

    Defect caught: 1m recovery stamped PROVIDER_GAP onto 15m-aligned HTFs despite COMPLETE 15m.
    """
    t0 = int(datetime(2026, 11, 9, 12, 30, tzinfo=UTC).timestamp())
    old_gap = t0 + 120
    now_ts = int(datetime(2026, 11, 10, 19, 20, 10, tzinfo=UTC).timestamp())
    closed_end = int(datetime(2026, 11, 10, 19, 20, 0, tzinfo=UTC).timestamp())
    tfs = ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m", "1d")
    complete_15m_start = bucket_open_utc(t0, "1d")

    settings1 = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite1 = SqliteStore(tmp_path / "meta.db")
    sqlite1.initialize()
    try:
        parquet1 = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite1)
        key_15m_p1 = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        await sqlite1.record_coverage(
            key_15m_p1, complete_15m_start, closed_end, status="COMPLETE"
        )

        class _ZeroTradeGapRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                bars = [
                    _wire_bar(ts, 42000.0, 42002.0, 41999.0, 42001.0, 2.0)
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_end), 60)
                    if ts != old_gap
                    and has_open_session_in_range(ts, ts + 60, root_symbol="MYM")
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1"})
            )
        ) as auth_http1:
            auth1 = TopstepAuthService(settings1, auth_http1)
            await auth1.login("alice", "key-p1")
            svc1 = LiveFeedService(
                settings1,
                auth1,
                _ZeroTradeGapRest(),
                parquet1,
                sqlite1,
                aggregator=BarAggregator(timeframes=tfs),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=tfs,
                initial_backfill_bars=1852,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc1.set_active_contracts([CID_MYM], live_mode=False)
                svc1._last_connected_utc = now_ts - 60
                await svc1.trigger_recovery(now_utc=now_ts)

                # All 15m-aligned HTFs must have ZERO PROVIDER_GAP intervals over COMPLETE 15m
                for aligned_tf in ("15m", "45m", "1h", "135m", "4h", "405m", "1d"):
                    cov_rows = await sqlite1.get_coverage_intervals(
                        StorageDatasetKey("topstepx", False, CID_MYM, aligned_tf)
                    )
                    assert not any(c.status == "PROVIDER_GAP" for c in cov_rows), (
                        f"Unexpected PROVIDER_GAP on {aligned_tf}: {cov_rows}"
                    )
                    if aligned_tf == "15m":
                        assert await sqlite1.is_interval_complete(
                            key_15m_p1, complete_15m_start, closed_end
                        )
                    else:
                        # Must NOT fabricate COMPLETE over the skipped [t0, t0+bucket) range
                        _, first_end = bucket_bounds(t0, aligned_tf, root_symbol="MYM")
                        assert not await sqlite1.is_interval_complete(
                            StorageDatasetKey("topstepx", False, CID_MYM, aligned_tf),
                            t0,
                            first_end,
                        )

                # 5m is NOT 15m-aligned, so overlapping 5m bucket still records PROVIDER_GAP
                cov_5m = await sqlite1.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MYM, "5m")
                )
                assert any(c.status == "PROVIDER_GAP" for c in cov_5m)
            finally:
                await svc1.stop()
    finally:
        sqlite1.close()


async def test_bug1_scanner_bootstrap_heals_derived_htf_pgap_and_preserves_corrupted_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: _bootstrap_scanner_15m_history clears pre-existing PROVIDER_GAP on all
    _SCANNER_15M_DERIVED_HTFS when 15m is COMPLETE, preserves independent CORRUPTED rows
    on 405m, and never creates 405m.parquet.

    Defect caught: Scanner 15m bootstrap left stale HTF PROVIDER_GAP intervals blocking readiness.
    """
    t_boot_now = _et_ts(2026, 11, 16, 9, 46, 0)
    boot_start = max(0, bucket_open_utc(t_boot_now - 14 * 86400, "405m"))
    closed_405m_end = latest_closed_bucket_end_utc(t_boot_now, "405m", root_symbol="MYM")

    def rest_handler_p2(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p2"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {"id": CID_MYM, "symbolId": "F.US.MYM", "activeContract": True}
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            unit = int(payload["unit"])
            unit_num = int(payload["unitNumber"])
            step = unit_num * 60 if unit == 2 else unit_num * 3600
            tf = f"{unit_num}m" if unit == 2 else ("1d" if unit == 4 else f"{unit_num}h")
            raw_start = str(payload["startTime"]).replace("Z", "+00:00")
            raw_end = str(payload["endTime"]).replace("Z", "+00:00")
            req_start = int(datetime.fromisoformat(raw_start).timestamp())
            req_end = int(datetime.fromisoformat(raw_end).timestamp())
            cursor = first_bucket_open_at_or_after(req_start, tf)
            bars: list[dict[str, Any]] = []
            while cursor + step <= req_end:
                if has_open_session_in_range(cursor, cursor + step, root_symbol="MYM"):
                    bars.append(
                        {
                            "t": datetime.fromtimestamp(cursor, tz=UTC).isoformat(),
                            "o": 42000.0,
                            "h": 42005.0,
                            "l": 41998.0,
                            "c": 42003.0,
                            "v": 20.0,
                        }
                    )
                cursor += step
            limit = int(payload.get("limit", 5000))
            return httpx.Response(200, json={"success": True, "bars": bars[-limit:]})
        return httpx.Response(404)

    settings2 = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        upstream_max_retries=0,
        signalr_reconnect_initial_delay_sec=0.02,
        signalr_reconnect_max_delay_sec=0.05,
    )
    sqlite2 = SqliteStore(tmp_path / "meta.db")
    sqlite2.initialize()
    try:
        parquet2 = ParquetStore(settings2.data_dir, sqlite_store=sqlite2)
        for derived_htf in ("45m", "1h", "135m", "4h", "405m", "1d"):
            htf_start = first_bucket_open_at_or_after(boot_start, derived_htf)
            htf_end = latest_closed_bucket_end_utc(
                closed_405m_end, derived_htf, root_symbol="MYM"
            )
            open_spans: list[tuple[int, int]] = []
            cur_htf = htf_start
            while cur_htf < htf_end:
                b_s, b_e = bucket_bounds(cur_htf, derived_htf, root_symbol="MYM")
                if b_e <= cur_htf or b_e > htf_end:
                    break
                if has_open_session_in_range(cur_htf, b_e, root_symbol="MYM"):
                    if open_spans and open_spans[-1][1] == b_s:
                        open_spans[-1] = (open_spans[-1][0], b_e)
                    else:
                        open_spans.append((b_s, b_e))
                cur_htf = b_e
            for g_s, g_e in open_spans:
                await sqlite2.record_coverage(
                    StorageDatasetKey("topstepx", False, CID_MYM, derived_htf),
                    g_s,
                    g_e,
                    status="PROVIDER_GAP",
                    provider_gap=True,
                )
        # Keep an unrelated 135m span outside 15m bootstrap window to confirm only
        # complete 15m spans clear
        await sqlite2.record_coverage(
            StorageDatasetKey("topstepx", False, CID_MYM, "135m"),
            boot_start - 8100,
            boot_start,
            status="PROVIDER_GAP",
            provider_gap=True,
        )
        # Place an independent non-overlapping CORRUPTED row on 405m
        await sqlite2.record_coverage(
            StorageDatasetKey("topstepx", False, CID_MYM, "405m"),
            boot_start - 24_300,
            boot_start,
            status="CORRUPTED",
            quarantined_count=1,
        )

        async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
            return _MockSignalRTransport()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(rest_handler_p2)
        ) as up_http2:
            auth2 = TopstepAuthService(settings2, up_http2)
            await auth2.login("alice", "key-p2", live=False)
            rest2 = TopstepRestClient(settings2, auth2, up_http2)
            hub2 = SignalRMarketHub(
                settings2,
                auth_service=auth2,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.02,
                reconnect_max_delay_sec=0.05,
            )
            svc2 = LiveFeedService(
                settings2,
                auth2,
                rest2,
                parquet2,
                sqlite2,
                signalr_hub=hub2,
                recovery_timeframes=("1m",),
                clock=lambda: t_boot_now,
                scanner_symbols=("MYM",),
                scanner_bootstrap_days=14,
                scanner_retry_interval_sec=0.05,
            )
            try:
                await svc2.start()
                await svc2.on_auth_connected()
                for _ in range(100):
                    if svc2.get_status_snapshot()["scanner"]["contracts"].get(CID_MYM, {}).get(
                        "ready"
                    ):
                        break
                    await asyncio.sleep(0.01)

                assert (
                    svc2.get_status_snapshot()["scanner"]["contracts"][CID_MYM]["ready"]
                    is True
                )
                for derived_htf in ("45m", "1h", "135m", "4h", "405m", "1d"):
                    rows = await sqlite2.get_coverage_intervals(
                        StorageDatasetKey("topstepx", False, CID_MYM, derived_htf)
                    )
                    if derived_htf == "135m":
                        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
                            (boot_start - 8100, boot_start, "PROVIDER_GAP")
                        ]
                    elif derived_htf == "405m":
                        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
                            (boot_start - 24_300, boot_start, "CORRUPTED")
                        ]
                    else:
                        assert not any(r.status == "PROVIDER_GAP" for r in rows), (
                            f"Stale PROVIDER_GAP remained on {derived_htf}: {rows}"
                        )
                assert (
                    await parquet2.read_bars(
                        StorageDatasetKey("topstepx", False, CID_MYM, "405m")
                    )
                    == []
                )
                assert not list(settings2.data_dir.rglob("*405m.parquet"))
            finally:
                await svc2.stop()
    finally:
        sqlite2.close()


def test_bug2_bt7h_telegram_displays_live_label_even_when_live_mode_false_red_repro() -> None:
    """Contract: format_bt7h_telegram_message and format_bt7h_test_telegram_message display
    [LIVE] even when live_mode=False (Combine/Practice API mode).

    Defect caught: Telegram alerts displayed [SIM] instead of [LIVE] when TOPSTEPX_LIVE=false.
    """
    trigger_close_utc = _et_ts(2026, 11, 10, 11, 15)
    zone = BT7HZone(
        zone_id="zone-live-label-test",
        kind="LOW",
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=trigger_close_utc - 48_600,
        bar2_time_utc=trigger_close_utc - 24_300,
        activated_at_close_utc=trigger_close_utc - 8_100,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=7359.0,
        mid=7382.125,
        top=7405.25,
        status="ACTIVE",
    )
    curr_135m = OHLCVBar(
        trigger_close_utc - 8_100, 7380.0, 7395.0, 7378.0, 7392.75, 10.0, is_closed=True
    )

    def _tf_snap(
        tf: str,
        tm_dir: Literal["BULL", "BEAR"] | None,
        tm_value: float | None,
    ) -> BT7HTfSnapshot:
        return BT7HTfSnapshot(
            timeframe=tf,
            tm_value=tm_value,
            tm_dir=tm_dir,
            tm_dist_ticks=None,
            tm_bars_since_flip=None,
            cci_20=None,
            atr_5=None,
            volume=None,
            vol_sma20=None,
            vol_ratio=None,
            bar_dir=None,
            source_bar_close_utc=None,
        )

    snap = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _tf_snap("15m", "BULL", 7388.5),
            "45m": _tf_snap("45m", "BULL", 7385.25),
            "135m": _tf_snap("135m", "BULL", 7379.0),
            "405m": _tf_snap("405m", "BEAR", 7412.5),
        },
        zone_width_ticks=185.0,
        sweep_depth_ticks=12.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )
    event_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=zone.zone_id,
        bar_135m_time_utc=curr_135m.time,
    )
    msg = format_bt7h_telegram_message(
        event_id=event_id,
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=False,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=snap,
    )
    assert "🤖 <b>[LIVE] MES · BT_7H_LOW</b>" in msg
    assert "[SIM]" not in msg

    test_msg = format_bt7h_test_telegram_message(live_mode=False, now_utc=trigger_close_utc)
    assert "🤖 <b>[LIVE] MES · BT_7H_LOW</b>" in test_msg
    assert "[SIM]" not in test_msg


async def test_sqlite_clear_provider_gap_intervals_cases(tmp_path: Path) -> None:
    """Contract: SqliteStore.clear_provider_gap_intervals subtracts complete_ranges only from
    PROVIDER_GAP rows (full delete, left/right trim, split into 2+ pieces), preserves
    CORRUPTED/TRUNCATED/COMPLETE rows, and never inserts synthetic COMPLETE rows.

    Defect caught: Deleting non-PROVIDER_GAP rows, corrupting flags on split, or fabricating
    COMPLETE coverage rows.
    """
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        key = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        # 1. Full removal
        await store.record_coverage(key, 1000, 2000, status="PROVIDER_GAP", provider_gap=True)
        # 2. Left trim
        await store.record_coverage(key, 3000, 4000, status="PROVIDER_GAP", provider_gap=True)
        # 3. Right trim
        await store.record_coverage(key, 5000, 6000, status="PROVIDER_GAP", provider_gap=True)
        # 4. Split into 2 pieces (preserve metadata flags)
        await store.record_coverage(
            key,
            7000,
            10000,
            status="PROVIDER_GAP",
            quarantined_count=2,
            truncated=True,
            provider_gap=True,
        )
        # 5. Untouched CORRUPTED, TRUNCATED, and COMPLETE rows
        await store.record_coverage(
            key, 11000, 12000, status="CORRUPTED", quarantined_count=3
        )
        await store.record_coverage(key, 13000, 14000, status="TRUNCATED", truncated=True)
        await store.record_coverage(key, 15000, 16000, status="COMPLETE")

        # Empty/invalid ranges must be a no-op with zero transactions/commits
        conn = store._ensure_conn_locked()
        before_changes = conn.total_changes
        traced_empty: list[str] = []
        conn.set_trace_callback(traced_empty.append)
        try:
            assert await store.clear_provider_gap_intervals(key, [(500, 500), (900, 800)]) == 0
        finally:
            conn.set_trace_callback(None)
        assert conn.in_transaction is False
        assert conn.total_changes == before_changes
        assert traced_empty == []

        # Non-overlapping ranges must return 0, perform zero writes/commits,
        # and leave conn.in_transaction False.
        traced_non_overlap: list[str] = []
        conn.set_trace_callback(traced_non_overlap.append)
        try:
            assert (
                await store.clear_provider_gap_intervals(key, [(100, 500), (20000, 21000)])
                == 0
            )
        finally:
            conn.set_trace_callback(None)
        assert conn.in_transaction is False
        assert conn.total_changes == before_changes
        assert not any(
            stmt.strip().upper().startswith(("BEGIN", "COMMIT", "DELETE", "UPDATE", "INSERT"))
            for stmt in traced_non_overlap
        )

        modified = await store.clear_provider_gap_intervals(
            key,
            [
                (900, 2100),      # removes [1000, 2000)
                (2900, 3400),     # left trims [3000, 4000) -> [3400, 4000)
                (5600, 6100),     # right trims [5000, 6000) -> [5000, 5600)
                (8000, 9000),     # splits [7000, 10000) -> [7000, 8000), [9000, 10000)
                (11000, 14500),   # overlaps CORRUPTED & TRUNCATED -> must NOT touch them
            ],
        )
        assert modified == 4

        intervals = await store.get_coverage_intervals(key)
        by_status = [(iv.start_ts, iv.end_ts, iv.status) for iv in intervals]
        assert by_status == [
            (3400, 4000, "PROVIDER_GAP"),
            (5000, 5600, "PROVIDER_GAP"),
            (7000, 8000, "PROVIDER_GAP"),
            (9000, 10000, "PROVIDER_GAP"),
            (11000, 12000, "CORRUPTED"),
            (13000, 14000, "TRUNCATED"),
            (15000, 16000, "COMPLETE"),
        ]
        split_pieces = [iv for iv in intervals if iv.start_ts in (7000, 9000)]
        assert len(split_pieces) == 2
        for piece in split_pieces:
            assert piece.quarantined_count == 2
            assert piece.truncated is True
            assert piece.provider_gap is True

        # Zero synthetic COMPLETE rows were added over cleared [1000, 2000)
        assert not await store.is_interval_complete(key, 1000, 2000)
    finally:
        store.close()


async def test_alert_service_preserves_corrupted_truncated_and_uncovered_15m_blocking(
    tmp_path: Path,
) -> None:
    """Contract: Even when 15m is COMPLETE, CORRUPTED/TRUNCATED on HTFs or 1m, or partial/missing
    15m COMPLETE coverage under a PROVIDER_GAP, must continue blocking AlertService and invalidating
    405m zones; direct HTF bars inside PROVIDER_GAP must never be trusted over 15m resampled bars.

    Defect caught: Over-broad PROVIDER_GAP bypass allowing CORRUPTED/TRUNCATED, uncovered 15m gaps,
    or corrupted direct Parquet bars inside PROVIDER_GAP to leak into BT_7H alerts.
    """
    cid = CID_MYM
    live_mode = False
    t_now = _et_ts(2026, 11, 16, 9, 46, 0)
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    _, prev_135_end = bucket_bounds(b_prev_135, "135m", root_symbol="MYM")
    _, zone_405_curr_end = bucket_bounds(b_zone_405_curr, "405m", root_symbol="MYM")
    history_start = _et_ts(2026, 11, 13, 18, 0, 0)

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(history_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            bars_15m.append(
                OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-mym-strict",
        telegram_chat_id="-10099887766",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_135m = StorageDatasetKey("topstepx", live_mode, cid, "135m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        # Leave last 15m of b_prev_135..prev_135_end uncovered first -> partial 15m COMPLETE!
        await sqlite_store.record_coverage(
            key_15m, bars_15m[0].time, prev_135_end - 900, status="COMPLETE"
        )
        await sqlite_store.record_coverage(
            key_135m, b_prev_135, prev_135_end, status="PROVIDER_GAP", provider_gap=True
        )
        # Also write a bogus direct 405m bar inside a 405m PROVIDER_GAP
        # (would break zone if trusted)
        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_zone_405_curr, 43000.0, 43010.0, 42990.0, 42995.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(
            key_405m, b_zone_405_prev, zone_405_curr_end, status="PROVIDER_GAP", provider_gap=True
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p201"})
            )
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
            curr_135 = OHLCVBar(
                b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True
            )

            # 1) Partial 15m COMPLETE leaves 135m PROVIDER_GAP uncovered -> MUST block
            res_partial = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert res_partial == []

            # Complete 15m coverage, then add TRUNCATED on 135m prev bar -> MUST still block
            await sqlite_store.record_coverage(
                key_15m, prev_135_end - 900, curr_135_end, status="COMPLETE", heal_existing=True
            )
            await sqlite_store.record_coverage(
                key_135m, b_prev_135, b_prev_135 + 900, status="TRUNCATED", truncated=True
            )
            res_trunc = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert res_trunc == []

            # Heal TRUNCATED on 135m, then add CORRUPTED on 405m zone bar -> MUST block zone
            await sqlite_store.record_coverage(
                key_135m, b_prev_135, b_prev_135 + 900, status="COMPLETE", heal_existing=True
            )
            await sqlite_store.record_coverage(
                key_405m,
                b_zone_405_curr,
                b_zone_405_curr + 900,
                status="CORRUPTED",
                quarantined_count=1,
            )
            res_corrupt_405 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert res_corrupt_405 == []

            # Clear 405m CORRUPTED via COMPLETE heal -> remaining 405m PROVIDER_GAP is healed
            # by 15m COMPLETE, and bogus direct 405m bar inside PROVIDER_GAP is ignored.
            await sqlite_store.record_coverage(
                key_405m,
                b_zone_405_curr,
                b_zone_405_curr + 900,
                status="COMPLETE",
                heal_existing=True,
            )
            res_ok = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert len(res_ok) == 1
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_01_p2_01_stale_direct_htf_never_overwrites_15m_after_bootstrap(
    tmp_path: Path,
) -> None:
    """Contract: Bogus/stale direct 405m and 135m Parquet bars inside cleared PROVIDER_GAP
    intervals must never overwrite authoritative COMPLETE 15m-resampled bars either before or
    after _bootstrap_scanner_15m_history clears HTF PROVIDER_GAP rows.
    """
    cid = CID_MYM
    live_mode = False
    t_now = _et_ts(2026, 11, 16, 9, 46, 0)
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    _, prev_135_end = bucket_bounds(b_prev_135, "135m", root_symbol="MYM")
    _, zone_405_curr_end = bucket_bounds(b_zone_405_curr, "405m", root_symbol="MYM")
    boot_start = max(0, bucket_open_utc(t_now - 7 * 86400, "405m"))

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(boot_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            bars_15m.append(
                OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-mym-p101",
        telegram_chat_id="-10099887766",
        upstream_max_retries=0,
        signalr_reconnect_initial_delay_sec=0.02,
        signalr_reconnect_max_delay_sec=0.05,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p101"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {"id": cid, "symbolId": "F.US.MYM", "activeContract": True}
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            unit = int(payload["unit"])
            unit_num = int(payload["unitNumber"])
            step = unit_num * 60 if unit == 2 else unit_num * 3600
            tf = f"{unit_num}m" if unit == 2 else ("1d" if unit == 4 else f"{unit_num}h")
            raw_start = str(payload["startTime"]).replace("Z", "+00:00")
            raw_end = str(payload["endTime"]).replace("Z", "+00:00")
            req_start = int(datetime.fromisoformat(raw_start).timestamp())
            req_end = int(datetime.fromisoformat(raw_end).timestamp())
            cursor_r = first_bucket_open_at_or_after(req_start, tf)
            bars_r: list[dict[str, Any]] = []
            while cursor_r + step <= req_end:
                if has_open_session_in_range(cursor_r, cursor_r + step, root_symbol="MYM"):
                    bars_r.append(
                        {
                            "t": datetime.fromtimestamp(cursor_r, tz=UTC).isoformat(),
                            "o": 42000.0,
                            "h": 42005.0,
                            "l": 41998.0,
                            "c": 42003.0,
                            "v": 20.0,
                        }
                    )
                cursor_r += step
            limit = int(payload.get("limit", 5000))
            return httpx.Response(200, json={"success": True, "bars": bars_r[-limit:]})
        return httpx.Response(404)

    async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_135m = StorageDatasetKey("topstepx", live_mode, cid, "135m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")

        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(key_15m, boot_start, curr_135_end, status="COMPLETE")

        # Seed bogus direct 405m (42995.0) and 135m (200.0 vs 300.0) bars inside PROVIDER_GAP
        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_zone_405_curr, 43000.0, 43010.0, 42990.0, 42995.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(
            key_405m, b_zone_405_prev, zone_405_curr_end, status="PROVIDER_GAP", provider_gap=True
        )
        await parquet_store.upsert_bars(
            key_135m,
            [OHLCVBar(b_prev_135, 200.0, 305.0, 195.0, 300.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(
            key_135m, b_prev_135, prev_135_end, status="PROVIDER_GAP", provider_gap=True
        )

        up_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            await auth.login("alice", "key-p101", live=live_mode)
            rest = TopstepRestClient(settings, auth, up_http)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.02,
                reconnect_max_delay_sec=0.05,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                recovery_timeframes=("1m",),
                clock=clock,
                scanner_symbols=("MYM",),
                scanner_bootstrap_days=7,
                scanner_retry_interval_sec=0.05,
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

            # 1) BEFORE bootstrap: 15m-resampled bars must win over bogus direct Parquet bars
            bars_405_pre, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=curr_135_end,
            )
            bars_135_pre, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="135m",
                trigger_close_utc=curr_135_end,
            )
            assert {b.time: b for b in bars_405_pre}[b_zone_405_curr].close == 42010.0
            assert {b.time: b for b in bars_135_pre}[b_prev_135].close == 42010.0

            # 2) Run _bootstrap_scanner_15m_history -> clears HTF PROVIDER_GAP rows in SQLite
            await live_feed.start()
            try:
                await live_feed.on_auth_connected()
                for _ in range(100):
                    if (
                        live_feed.get_status_snapshot()["scanner"]["contracts"]
                        .get(cid, {})
                        .get("ready")
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert (
                    live_feed.get_status_snapshot()["scanner"]["contracts"][cid]["ready"] is True
                )
            finally:
                await live_feed.stop()

            assert await sqlite_store.get_coverage_intervals(key_405m) == []
            assert await sqlite_store.get_coverage_intervals(key_135m) == []

            # 3) AFTER bootstrap: stale direct Parquet bars still MUST NOT overwrite 15m-resampled
            bars_405_post, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=curr_135_end,
            )
            bars_135_post, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="135m",
                trigger_close_utc=curr_135_end,
            )
            assert {b.time: b for b in bars_405_post}[b_zone_405_curr].close == 42010.0
            assert {b.time: b for b in bars_135_post}[b_prev_135].close == 42010.0

            # 4) Full handle_bar_signal AFTER bootstrap uses 15m-resampled 405m/135m OHLCV
            curr_135 = OHLCVBar(
                b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True
            )
            results = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            assert len(results) == 1
            events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(events) == 1
            assert events[0].zone_bot == 41992.0
            assert events[0].zone_top == 42010.0
            assert events[0].tm_135m_value is not None and events[0].tm_135m_value > 41000.0
            assert events[0].atr_135m is not None and events[0].atr_135m < 50.0
            assert events[0].outbox_id is not None
            outbox_rec = await sqlite_store.get_outbox_alert(events[0].outbox_id)
            assert outbox_rec is not None
            assert "42995" not in outbox_rec.payload_text
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_02_p2_02_clear_provider_gap_rollback_on_split_insert_failure(
    tmp_path: Path,
) -> None:
    """Contract: If a split INSERT fails inside clear_provider_gap_intervals, SQLite rolls
    back immediately (conn.in_transaction is False) so subsequent independent commits never
    persist a partial split or deleted PROVIDER_GAP.
    """
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        key_sim = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        key_live = StorageDatasetKey("topstepx", True, CID_MYM, "405m")
        await store.record_coverage(key_sim, 100, 500, status="PROVIDER_GAP", provider_gap=True)

        conn = store._ensure_conn_locked()
        conn.execute(
            """
            CREATE TRIGGER inject_split_fail
            BEFORE INSERT ON coverage_intervals
            WHEN NEW.live_mode = 0 AND NEW.timeframe = '405m' AND NEW.start_ts = 300
            BEGIN
                SELECT RAISE(ABORT, 'inject split fail');
            END
            """
        )
        conn.commit()

        with pytest.raises(sqlite3.IntegrityError, match="inject split fail"):
            await store.clear_provider_gap_intervals(key_sim, [(200, 300)])

        assert conn.in_transaction is False

        # Independent write on live_mode=True commits cleanly without touching live_mode=False
        await store.record_coverage(key_live, 1000, 2000, status="COMPLETE")
        sim_intervals = await store.get_coverage_intervals(key_sim)
        assert [(iv.start_ts, iv.end_ts, iv.status) for iv in sim_intervals] == [
            (100, 500, "PROVIDER_GAP")
        ]
    finally:
        store.close()


async def test_p1_03_load_causal_tf_bars_observes_concurrent_corrupted_coverage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: AlertService._load_causal_tf_bars fetches target coverage AFTER reading
    Parquet direct bars so a concurrent CORRUPTED commit during read_bars is observed and
    filtered out cleanly.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = b_405_end + 60

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_405, 43000.0, 43010.0, 42990.0, 42995.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(key_405m, b_405, b_405_end, status="COMPLETE")

        orig_read_bars = parquet_store.read_bars
        injected = False

        async def racing_read_bars(
            key: StorageDatasetKey, **kwargs: Any
        ) -> list[OHLCVBar]:
            nonlocal injected
            bars = await orig_read_bars(key, **kwargs)
            if key == key_405m and not injected:
                injected = True
                await sqlite_store.record_coverage(
                    key_405m,
                    b_405,
                    b_405_end,
                    status="CORRUPTED",
                    quarantined_count=1,
                )
            return bars

        monkeypatch.setattr(parquet_store, "read_bars", racing_read_bars)

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p201"})
            )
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
            bars, flags, defective = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert injected is True
            assert bars == []
            assert flags.get("defective_405m_coverage") is True
            assert defective == [(b_405, b_405_end)]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_01_partial_15m_complete_inside_405m_does_not_clear_pgap_or_expose_stale_direct(
    tmp_path: Path,
) -> None:
    """Contract: Partial 15m COMPLETE covering only a single 15m sub-span inside a 405m
    PROVIDER_GAP bucket must NOT clear that 405m PROVIDER_GAP during _bootstrap_scanner_15m_history,
    nor allow a stale direct 405m bar to count toward readiness or leak into _load_causal_tf_bars.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = _et_ts(2026, 11, 16, 9, 46, 0)
    boot_start = b_405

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
    clock = _MutableClock(t_now)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-p101-partial"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "contracts": [
                        {"id": cid, "symbolId": "F.US.MYM", "activeContract": True}
                    ],
                },
            )
        if request.url.path == "/api/History/retrieveBars":
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404)

    async def ws_factory(*_args: Any, **_kwargs: Any) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")

        # Seed only ONE 15m bar + COMPLETE interval inside [b_405, b_405_end), leaving the rest
        # of the 405m bucket as a 15m PROVIDER_GAP.
        await parquet_store.upsert_bars(
            key_15m,
            [OHLCVBar(b_405, 42000.0, 42005.0, 41998.0, 42003.0, 10.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(key_15m, b_405, b_405 + 900, status="COMPLETE")
        await sqlite_store.record_coverage(
            key_15m,
            b_405 + 900,
            b_405_end,
            status="PROVIDER_GAP",
            provider_gap=True,
        )
        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_405, 43000.0, 43010.0, 42990.0, 42995.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(
            key_405m, b_405, b_405_end, status="PROVIDER_GAP", provider_gap=True
        )

        up_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            await auth.login("alice", "key-p101-partial", live=live_mode)
            rest = TopstepRestClient(settings, auth, up_http)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                reconnect_initial_delay_sec=0.02,
                reconnect_max_delay_sec=0.05,
            )
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=hub,
                recovery_timeframes=("1m",),
                clock=clock,
                scanner_symbols=("MYM",),
                scanner_bootstrap_days=1,
                scanner_retry_interval_sec=0.05,
            )
            await live_feed.set_active_contracts([cid], live_mode=live_mode)
            live_feed._running = True
            c_state = live_feed._contracts[cid]
            ready = await live_feed._bootstrap_scanner_15m_history(
                cid=cid,
                c_state=c_state,
                eff_now=t_now,
                expected_gen=live_feed._generation,
                expected_scanner_gen=live_feed._scanner_generation,
            )
            assert ready is False
            assert c_state.scanner_bootstrapped is False

            cov_405 = await sqlite_store.get_coverage_intervals(key_405m)
            assert [(c.start_ts, c.end_ts, c.status) for c in cov_405] == [
                (b_405, b_405_end, "PROVIDER_GAP")
            ]

            # Double-check AlertService._load_causal_tf_bars filters stale direct 42995.0 bar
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
            bars_405, flags_405, defective_405 = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert bars_405 == []
            assert flags_405.get("defective_405m_coverage") is True
            assert defective_405 == [(b_405, b_405_end)]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()
    assert boot_start == b_405


async def test_p2_01_complete_15m_metadata_missing_15m_subbar_keeps_pgap_rejects_stale_405m(
    tmp_path: Path,
) -> None:
    """Contract: If 15m SQLite coverage claims COMPLETE across a 405m bucket while a 15m sub-bar
    is missing from 15m.parquet, _bootstrap_scanner_15m_history must NOT clear 405m PROVIDER_GAP,
    stale direct 405m bars must NOT count toward readiness, and AlertService._load_causal_tf_bars
    must return empty with defective_405m_coverage.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = _et_ts(2026, 11, 16, 7, 35, 0)
    boot_start = max(0, bucket_open_utc(t_now - 86400, "405m"))
    closed_15m_end = latest_closed_bucket_end_utc(t_now, "15m", root_symbol="MYM")

    # Populate all 15m bars inside [b_405, b_405_end) EXCEPT omit the second 15m bar (b_405 + 900)
    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(b_405, "15m")
    while cursor + 900 <= b_405_end:
        if cursor != b_405 + 900 and has_open_session_in_range(
            cursor, cursor + 900, root_symbol="MYM"
        ):
            bars_15m.append(
                OHLCVBar(cursor, 42000.0, 42005.0, 41998.0, 42003.0, 10.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        upstream_max_retries=0,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        # SQLite claims 15m is COMPLETE across the entire bootstrap window despite missing bar
        await sqlite_store.record_coverage(key_15m, boot_start, closed_15m_end, status="COMPLETE")

        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_405, 42990.0, 43010.0, 42980.0, 43000.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )
        await sqlite_store.record_coverage(
            key_405m, b_405, b_405_end, status="PROVIDER_GAP", provider_gap=True
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p201"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            await auth.login("alice", "key-p201", live=live_mode)
            rest = TopstepRestClient(settings, auth, up_http)
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=clock,
                scanner_symbols=("MYM",),
                scanner_bootstrap_days=1,
            )
            await live_feed.set_active_contracts([cid], live_mode=live_mode)
            live_feed._running = True
            c_state = live_feed._contracts[cid]
            ready = await live_feed._bootstrap_scanner_15m_history(
                cid=cid,
                c_state=c_state,
                eff_now=t_now,
                expected_gen=live_feed._generation,
                expected_scanner_gen=live_feed._scanner_generation,
            )
            assert ready is False
            assert c_state.scanner_bootstrapped is False

            cov_405 = await sqlite_store.get_coverage_intervals(key_405m)
            assert [(c.start_ts, c.end_ts, c.status) for c in cov_405] == [
                (b_405, b_405_end, "PROVIDER_GAP")
            ]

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
            bars_405, flags_405, defective_405 = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert bars_405 == []
            assert flags_405.get("defective_405m_coverage") is True
            assert defective_405 == [(b_405, b_405_end)]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_02_concurrent_15m_corrupted_after_resample_drops_bar_keeps_defective_ranges(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: If a concurrent 15m CORRUPTED commit lands after src_bars read/resample and
    before cov_15m_after in _load_causal_tf_bars, the resampled 405m bar is dropped,
    defective_15m_for_405m is set, and defective ranges remain non-empty.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = b_405_end + 60

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(b_405, "15m")
    while cursor + 900 <= b_405_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            bars_15m.append(
                OHLCVBar(cursor, 42000.0, 42005.0, 41998.0, 42003.0, 10.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(key_15m, b_405, b_405_end, status="COMPLETE")
        await sqlite_store.record_coverage(
            key_405m, b_405, b_405_end, status="PROVIDER_GAP", provider_gap=True
        )

        orig_get_cov = sqlite_store.get_coverage_intervals
        cov_15m_calls = 0
        injected = False

        async def racing_get_coverage_intervals(key: StorageDatasetKey) -> list[Any]:
            nonlocal cov_15m_calls, injected
            if key == key_15m:
                cov_15m_calls += 1
                # Call 1: initial pgap_target check
                # Call 2: _read_clean_closed_bars(15m)
                # Call 3: cov_15m_after right after resample_complete_buckets
                if cov_15m_calls == 3 and not injected:
                    injected = True
                    await sqlite_store.record_coverage(
                        key_15m,
                        b_405,
                        b_405 + 900,
                        status="CORRUPTED",
                        quarantined_count=1,
                    )
            return await orig_get_cov(key)

        monkeypatch.setattr(sqlite_store, "get_coverage_intervals", racing_get_coverage_intervals)

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p201"})
            )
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
            bars, flags, defective = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert injected is True
            assert bars == []
            assert flags.get("defective_15m_for_405m") is True
            assert flags.get("defective_405m_coverage") is True
            assert defective == [(b_405, b_405_end)]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()
