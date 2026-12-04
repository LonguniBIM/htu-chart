"""Pre-fix RED->GREEN regression tests for BT_7H self-triggering, Case 1-4, and upgrade healing."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Literal

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent
from app.engine.bt7h import (
    BT7H_CALCULATION_VERSION,
    BT7HZone,
    compute_bt7h_zone_id,
    compute_bt7h_zones,
)
from app.engine.bt7h_signals import (
    BT7H_STRATEGY_ID,
    build_mtf_feature_snapshot,
    classify_bt7h_135m_case,
    compute_bt7h_event_id,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import NY_TZ, bucket_bounds, has_open_session_in_range
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService
from app.services.bt7h_dataset_service import Bt7hDatasetService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

TEST_PASSWORD_HASH = PasswordHasher().hash("bt7h-self-trigger-red-repro")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _MutableClock:
    def __init__(self, initial_utc: int) -> None:
        self.now = initial_utc

    def __call__(self) -> int:
        return self.now


def _sample_zone(kind: Literal["HIGH", "LOW"], mid: float = 6000.0) -> BT7HZone:
    b1 = _et_ts(2026, 11, 9, 18, 0)
    b2 = _et_ts(2026, 11, 10, 0, 45)
    _, act_close = bucket_bounds(b2, "405m", root_symbol="MES")
    return BT7HZone(
        zone_id=compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version=BT7H_CALCULATION_VERSION,
            kind=kind,
            bar1_time_utc=b1,
            bar2_time_utc=b2,
        ),
        kind=kind,
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=b1,
        bar2_time_utc=b2,
        activated_at_close_utc=act_close,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=mid - 10.0,
        mid=mid,
        top=mid + 10.0,
        status="ACTIVE",
    )


def _seed_clean_sub_bars(
    start_ts: int,
    end_ts: int,
    tf: str,
    price: float,
    root_symbol: str = "MES",
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    cur = start_ts
    while cur < end_ts:
        b_open, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        if has_open_session_in_range(b_open, b_end, root_symbol=root_symbol):
            bars.append(
                OHLCVBar(
                    time=b_open,
                    open=price,
                    high=price + 1.0,
                    low=price - 1.0,
                    close=price + 0.25,
                    volume=50.0,
                    is_closed=True,
                )
            )
        cur = b_end
    return bars


def _build_formation_and_retest_fixture(
    zone_kind: Literal["HIGH", "LOW"],
) -> tuple[
    int,
    int,
    int,
    int,
    int,
    list[OHLCVBar],
    list[OHLCVBar],
    list[OHLCVBar],
    list[OHLCVBar],
]:
    b0_open = _et_ts(2026, 11, 10, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")

    t_f0 = b1_open
    _, t_f1 = bucket_bounds(t_f0, "135m", root_symbol="MES")
    _, t_f2 = bucket_bounds(t_f1, "135m", root_symbol="MES")
    _, t_f2_end = bucket_bounds(t_f2, "135m", root_symbol="MES")
    assert t_f2 < b1_end == t_f2_end

    t_retest = b1_end
    _, t_retest_end = bucket_bounds(t_retest, "135m", root_symbol="MES")

    if zone_kind == "HIGH":
        bar_405_0 = OHLCVBar(b0_open, 6000.0, 6022.0, 5999.0, 6020.0, 400.0, is_closed=True)
        bar_405_1 = OHLCVBar(b1_open, 6020.0, 6021.0, 5999.0, 6000.0, 500.0, is_closed=True)
        f0 = OHLCVBar(t_f0, 6020.0, 6021.0, 6014.0, 6016.0, 100.0, is_closed=True)
        f1 = OHLCVBar(t_f1, 6016.0, 6018.0, 6011.0, 6014.0, 110.0, is_closed=True)
        f2 = OHLCVBar(t_f2, 6009.0, 6014.0, 5999.0, 6000.0, 120.0, is_closed=True)
        # Genuine post-zone retest: open < mid, high >= mid, close < mid & bullish -> CASE_2
        retest = OHLCVBar(t_retest, 6002.0, 6012.0, 6001.0, 6008.0, 130.0, is_closed=True)
    else:
        bar_405_0 = OHLCVBar(b0_open, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True)
        bar_405_1 = OHLCVBar(b1_open, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True)
        f0 = OHLCVBar(t_f0, 6000.0, 6006.0, 5999.0, 6004.0, 100.0, is_closed=True)
        f1 = OHLCVBar(t_f1, 6004.0, 6009.0, 6002.0, 6006.0, 110.0, is_closed=True)
        f2 = OHLCVBar(t_f2, 6011.0, 6021.0, 6006.0, 6020.0, 120.0, is_closed=True)
        # Genuine post-zone retest: open > mid, low <= mid, close > mid & bearish -> CASE_2
        retest = OHLCVBar(t_retest, 6018.0, 6019.0, 6008.0, 6012.0, 130.0, is_closed=True)

    bars_15m = _seed_clean_sub_bars(b0_open, t_retest_end, "15m", 6010.0)
    bars_45m = _seed_clean_sub_bars(b0_open, t_retest_end, "45m", 6010.0)
    return (
        b0_open,
        t_f2_end,
        t_retest,
        t_retest_end,
        b1_end,
        [bar_405_0, bar_405_1],
        [f0, f1, f2, retest],
        bars_15m,
        bars_45m,
    )


@pytest.mark.parametrize("zone_kind", ["HIGH", "LOW"])
async def test_defect_a_live_alert_no_formation_self_trigger_and_retest_claims_first_red_repro(
    tmp_path: Path,
    zone_kind: Literal["HIGH", "LOW"],
) -> None:
    """Contract: A 3rd 135m formation sub-candle (bar_open < activated_at_close == bar_close)
    must never trigger AlertService, leaving the genuine post-zone retest to fire
    CASE_2_STRONG_REVERSE, claim is_first_in_zone=True, insert 1 outbox row, and send Telegram.

    Defect caught: Live scanner evaluating all_active_bt7h_zones_at(zones, trigger_close_utc)
    self-triggers on the 3rd formation 135m sub-candle and steals the 1st-per-zone claim.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        t_f2_end,
        t_retest,
        t_retest_end,
        _b1_end,
        bars_405,
        bars_135,
        bars_15m,
        bars_45m,
    ) = _build_formation_and_retest_fixture(zone_kind)
    f0, f1, f2, retest = bars_135

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-live-red-repro",
        telegram_chat_id="-100123456789",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_f2_end + 5)
    sent_texts: list[str] = []

    async def _tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_texts)}})

    try:
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "45m"),
            bars_45m,
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [f0, f1, f2],
            root_symbol="MES",
            now_utc=t_f2_end + 5,
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(_tg_handler))
        try:
            alert_svc = AlertService(
                settings,
                AlertEngine(scanner_enabled=True),
                sqlite_store,
                TelegramClient(settings, tg_http),
                TopstepAuthService(settings, up_http),
                parquet_store=parquet_store,
                clock=clock,
            )

            res_form = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", f2, root_symbol="MES"),
                tag=None,
            )
            assert res_form == []
            await alert_svc.process_once()
            assert sent_texts == []
            with sqlite3.connect(tmp_path / "meta.db") as conn:
                assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 0
                assert (
                    conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0] == 0
                )
                assert conn.execute("SELECT COUNT(*) FROM bt7h_signal_events").fetchone()[0] == 0

            clock.now = t_retest_end + 5
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [retest],
                root_symbol="MES",
                now_utc=clock.now,
            )
            res_retest = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", retest, root_symbol="MES"),
                tag=None,
            )
            assert len(res_retest) == 1
            assert res_retest[0].inserted is True
            stats = await alert_svc.process_once()
            assert stats.delivered == 1
            assert len(sent_texts) == 1
            with sqlite3.connect(tmp_path / "meta.db") as conn:
                assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 1
                assert (
                    conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0] == 1
                )

            live_events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(live_events) == 1
            assert live_events[0].bar_135m_time_utc == t_retest
            assert live_events[0].case_type == "CASE_2_STRONG_REVERSE"
            assert live_events[0].is_first_in_zone is True
            assert live_events[0].telegram_sent is True
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        sqlite_store.close()


@pytest.mark.parametrize("zone_kind", ["HIGH", "LOW"])
async def test_defect_a_historical_dataset_service_no_formation_self_trigger_red_repro(
    tmp_path: Path,
    zone_kind: Literal["HIGH", "LOW"],
) -> None:
    """Contract: Bt7hDatasetService.scan_historical excludes the 3rd 135m formation sub-candle
    and detects only the post-zone retest with CASE_2_STRONG_REVERSE and zero outbox/claims.

    Defect caught: Historical scanner evaluating all_active_bt7h_zones_at(zones, trigger_close_utc)
    records a bogus signal event on the 3rd formation sub-candle.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        _t_f2_end,
        t_retest,
        t_retest_end,
        _b1_end,
        bars_405,
        bars_135,
        bars_15m,
        bars_45m,
    ) = _build_formation_and_retest_fixture(zone_kind)
    f0, _f1, f2, _retest = bars_135

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    try:
        now_ts = t_retest_end + 5
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "45m"),
            bars_45m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            bars_135,
            root_symbol="MES",
            now_utc=now_ts,
        )

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        scan_res = await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=f0.time,
            end_ts=t_retest_end,
        )
        assert scan_res["events_detected"] == 1
        hist_page = await dataset_svc.query_events(contract_id=cid, live_mode=False)
        assert hist_page.total_count == 1
        assert hist_page.items[0].bar_135m_time_utc == t_retest
        assert f2.time not in [ev.bar_135m_time_utc for ev in hist_page.items]
        assert hist_page.items[0].case_type == "CASE_2_STRONG_REVERSE"
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0] == 0
    finally:
        sqlite_store.close()


@pytest.mark.parametrize(
    ("zone_kind", "prev_ohlc", "curr_ohlc", "expected"),
    [
        # LOW non-gap reclaim: curr_open < mid and curr_close > mid -> CASE_3 (not CASE_1)
        ("LOW", (6001, 6002, 5997, 5998), (5999, 6004, 5998, 6003), "CASE_3_MEDIUM_REVERSE"),
        # LOW gap-down reclaim: prev_close >= mid, curr_open < mid, curr_close > mid -> CASE_3
        ("LOW", (6000, 6003, 5999, 6002), (5999, 6004, 5998, 6003), "CASE_3_MEDIUM_REVERSE"),
        # LOW boundary: curr_open == mid and prev_close < mid -> CASE_3 (not CASE_1)
        ("LOW", (6001, 6002, 5997, 5998), (6000, 6004, 5999, 6003), "CASE_3_MEDIUM_REVERSE"),
        # HIGH non-gap reclaim: curr_open > mid and curr_close < mid -> CASE_3 (not CASE_1)
        ("HIGH", (5999, 6003, 5998, 6002), (6001, 6002, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
        # HIGH gap-up reclaim: prev_close <= mid, curr_open > mid, curr_close < mid -> CASE_3
        ("HIGH", (6000, 6001, 5997, 5998), (6001, 6002, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
        # HIGH boundary: curr_open == mid and prev_close > mid -> CASE_3 (not CASE_1)
        ("HIGH", (5999, 6003, 5998, 6002), (6000, 6001, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
    ],
)
def test_defect_b_reclaim_from_breached_side_is_case_3_not_case_1_red_repro(
    zone_kind: Literal["HIGH", "LOW"],
    prev_ohlc: tuple[float, float, float, float],
    curr_ohlc: tuple[float, float, float, float],
    expected: str,
) -> None:
    """Contract: Reclaim candles opening on the breached side of mid (or at mid after a breached
    prior close) must classify as CASE_3_MEDIUM_REVERSE, never CASE_1_SUPER_REVERSE.

    Defect caught: Missing open-side guard in classify_bt7h_135m_case allowing breached-side opens
    to be swallowed by CASE_1_SUPER_REVERSE.
    """
    zone = _sample_zone(zone_kind, mid=6000.0)
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    prev_bar = OHLCVBar(t_prev, *prev_ohlc, volume=100.0, is_closed=True)
    curr_bar = OHLCVBar(t_curr, *curr_ohlc, volume=100.0, is_closed=True)
    assert classify_bt7h_135m_case(zone, prev_bar, curr_bar) == expected


async def test_p2_01_upgrade_reclaim_expires_pending_outbox_and_filters_legacy_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: When a legacy formation claim + still-PENDING formation outbox row exist on an
    upgraded DB, AlertService on post-zone retest_1 atomically reclaims the claim, demotes legacy
    is_first_in_zone=0, expires the PENDING legacy outbox row before process_once(), delivers only
    retest_1, filters pre-activation rows out of list/query/CSV reads, and never overwrites
    retest_1's valid post-zone claim on retest_2.

    Defect caught: Legacy formation claims suppressing post-zone retests, stale PENDING formation
    outbox rows leaking to Telegram, or pre-activation rows appearing in list/query/CSV exports.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        t_f2_end,
        t_retest_1,
        t_retest_1_end,
        b1_end,
        bars_405,
        bars_135_base,
        _bars_15m,
        _bars_45m,
    ) = _build_formation_and_retest_fixture("HIGH")
    f0, f1, f2, retest_1 = bars_135_base
    t_retest_2 = t_retest_1_end
    _, t_retest_2_end = bucket_bounds(t_retest_2, "135m", root_symbol="MES")
    retest_2 = OHLCVBar(t_retest_2, 6002.0, 6012.0, 6001.0, 6008.0, 140.0, is_closed=True)
    bars_15m = _seed_clean_sub_bars(_b0_open, t_retest_2_end, "15m", 6010.0)
    bars_45m = _seed_clean_sub_bars(_b0_open, t_retest_2_end, "45m", 6010.0)

    high_zone = [
        z
        for z in compute_bt7h_zones(bars_405, live_mode=True, contract_id=cid, root_symbol="MES")
        if z.kind == "HIGH"
    ][0]
    assert f2.time < high_zone.activated_at_close_utc == b1_end == retest_1.time

    legacy_evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=high_zone.zone_id,
        bar_135m_time_utc=f2.time,
    )
    legacy_snap = build_mtf_feature_snapshot(
        bars_by_tf={"15m": bars_15m, "45m": bars_45m, "135m": [f0, f1, f2], "405m": bars_405},
        zone=high_zone,
        prev_135m=f1,
        curr_135m=f2,
        trigger_close_utc=t_f2_end,
        tick_size=0.25,
        root_symbol="MES",
    )

    # --- Scenario A (P1-01 + P2-02): Reclaim expires still-PENDING legacy outbox before send ---
    live_dir = tmp_path / "scenario_a"
    live_settings = Settings(
        data_dir=live_dir / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-upgrade-a",
        telegram_chat_id="-100123456789",
    )
    live_sqlite = SqliteStore(live_dir / "meta.db")
    live_sqlite.initialize()
    live_parquet = ParquetStore(live_settings.data_dir, sqlite_store=live_sqlite)
    clock_a = _MutableClock(t_retest_1_end + 5)
    sent_a: list[str] = []

    async def _tg_a(request: httpx.Request) -> httpx.Response:
        sent_a.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_a)}})

    try:
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=t_retest_2_end + 5,
        )
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=t_retest_2_end + 5,
        )
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "45m"),
            bars_45m,
            root_symbol="MES",
            now_utc=t_retest_2_end + 5,
        )
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [f0, f1, f2, retest_1],
            root_symbol="MES",
            now_utc=t_retest_1_end + 5,
        )

        # Keep legacy outbox status PENDING with active TTL across retest_1
        legacy_res = await live_sqlite.record_bt7h_live_event_and_claim_outbox(
            event_id=legacy_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=high_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=f2,
            bar_135m_close_utc=t_f2_end,
            snapshot=legacy_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BEAR",
            payload_text="LEGACY_FORMATION_DO_NOT_SEND",
            created_at_utc=t_f2_end + 1,
            expires_at_utc=t_retest_2_end + 3600,
        )
        assert legacy_res.claimed_first_in_zone is True
        assert legacy_res.outbox_result is not None
        legacy_outbox_id = legacy_res.outbox_result.record.id

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(_tg_a))
        try:
            alert_svc = AlertService(
                live_settings,
                AlertEngine(scanner_enabled=True),
                live_sqlite,
                TelegramClient(live_settings, tg_http),
                TopstepAuthService(live_settings, up_http),
                parquet_store=live_parquet,
                clock=clock_a,
            )

            # Run handle_bar_signal FIRST and verify legacy outbox already EXPIRED before dispatch
            res_1 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", retest_1, root_symbol="MES"),
                tag=None,
            )
            assert len(res_1) == 1
            assert res_1[0].inserted is True
            with sqlite3.connect(live_dir / "meta.db") as conn:
                legacy_outbox_row = conn.execute(
                    "SELECT status, last_error FROM alert_outbox WHERE id = ?",
                    (legacy_outbox_id,),
                ).fetchone()
                assert legacy_outbox_row is not None
                assert legacy_outbox_row[0] == "EXPIRED"
                assert "claim reclaim" in str(legacy_outbox_row[1])

            stats_1 = await alert_svc.process_once()
            assert stats_1.delivered == 1
            assert len(sent_a) == 1
            assert "LEGACY_FORMATION_DO_NOT_SEND" not in sent_a[0]
            assert "CASE_2_STRONG_REVERSE" in sent_a[0]

            # Second post-zone retest_2 must not reclaim or send a second Telegram
            clock_a.now = t_retest_2_end + 5
            await live_parquet.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [retest_2],
                root_symbol="MES",
                now_utc=clock_a.now,
            )
            res_2 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", retest_2, root_symbol="MES"),
                tag=None,
            )
            assert res_2 == []
            stats_2 = await alert_svc.process_once()
            assert stats_2.delivered == 0
            assert len(sent_a) == 1

            # Raw SQL verifies legacy formation row is preserved with is_first_in_zone=0,
            # while single-row audit lookup still works and list/query/CSV exclude legacy rows.
            with sqlite3.connect(live_dir / "meta.db") as conn:
                legacy_db = conn.execute(
                    "SELECT is_first_in_zone FROM bt7h_signal_events WHERE event_id = ?",
                    (legacy_evt_id,),
                ).fetchone()
                assert legacy_db is not None and int(legacy_db[0]) == 0
            audit_row = await live_sqlite.get_bt7h_signal_event(legacy_evt_id)
            assert audit_row is not None
            assert audit_row.is_first_in_zone is False

            listed = await live_sqlite.list_bt7h_signal_events(contract_id=cid)
            assert len(listed) == 2
            assert [ev.bar_135m_time_utc for ev in listed] == [retest_1.time, retest_2.time]
            assert legacy_evt_id not in {ev.event_id for ev in listed}
            assert listed[0].is_first_in_zone is True
            assert listed[0].telegram_sent is True
            assert listed[1].is_first_in_zone is False
            assert listed[1].telegram_sent is False

            page_asc = await live_sqlite.query_bt7h_signal_events(contract_id=cid, order="asc")
            page_desc = await live_sqlite.query_bt7h_signal_events(contract_id=cid, order="desc")
            assert page_asc.total_count == 2
            assert page_desc.total_count == 2
            assert len(page_asc.items) == 2
            assert len(page_desc.items) == 2
            assert page_asc.items[0].bar_135m_time_utc == retest_1.time
            assert page_desc.items[0].bar_135m_time_utc == retest_2.time
            assert page_desc.items[1].bar_135m_time_utc == retest_1.time
            assert all(
                ev.bar_135m_time_utc >= ev.zone_activated_at_close_utc for ev in page_asc.items
            )

            dataset_svc = Bt7hDatasetService(
                live_settings,
                parquet_store=live_parquet,
                sqlite_store=live_sqlite,
                clock=clock_a,
            )
            csv_text, csv_page = await dataset_svc.export_events_csv(contract_id=cid)
            assert csv_page.total_count == 2
            assert legacy_evt_id not in csv_text
            assert listed[0].event_id in csv_text
            assert listed[1].event_id in csv_text
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        live_sqlite.close()


async def test_p2_04_upgrade_pre_retest_process_once_expires_formation_outbox_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Before any retest arrives, AlertService.process_once() expires still-PENDING
    legacy formation outbox alerts (counting them in stats.expired) with zero Telegram deliveries.

    Defect caught: Stale PENDING formation outbox rows dispatched before a retest arrives.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        t_f2_end,
        _t_retest_1,
        _t_retest_1_end,
        _b1_end,
        bars_405,
        bars_135_base,
        bars_15m,
        bars_45m,
    ) = _build_formation_and_retest_fixture("HIGH")
    f0, f1, f2, _retest_1 = bars_135_base

    high_zone = [
        z
        for z in compute_bt7h_zones(bars_405, live_mode=True, contract_id=cid, root_symbol="MES")
        if z.kind == "HIGH"
    ][0]
    legacy_evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=high_zone.zone_id,
        bar_135m_time_utc=f2.time,
    )
    legacy_snap = build_mtf_feature_snapshot(
        bars_by_tf={"15m": bars_15m, "45m": bars_45m, "135m": [f0, f1, f2], "405m": bars_405},
        zone=high_zone,
        prev_135m=f1,
        curr_135m=f2,
        trigger_close_utc=t_f2_end,
        tick_size=0.25,
        root_symbol="MES",
    )

    pre_settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-upgrade-p204",
        telegram_chat_id="-100123456789",
    )
    pre_sqlite = SqliteStore(tmp_path / "meta.db")
    pre_sqlite.initialize()
    pre_parquet = ParquetStore(pre_settings.data_dir, sqlite_store=pre_sqlite)
    clock_1 = _MutableClock(t_f2_end + 10)
    sent_1: list[str] = []

    async def _tg_1(request: httpx.Request) -> httpx.Response:
        sent_1.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_1)}})

    try:
        seeded_1 = await pre_sqlite.record_bt7h_live_event_and_claim_outbox(
            event_id=legacy_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=high_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=f2,
            bar_135m_close_utc=t_f2_end,
            snapshot=legacy_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BEAR",
            payload_text="LEGACY_PRE_RETEST_PENDING",
            created_at_utc=t_f2_end + 1,
            expires_at_utc=t_f2_end + 3600,
        )
        assert seeded_1.outbox_result is not None
        pending_outbox_id = seeded_1.outbox_result.record.id

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(_tg_1))
        try:
            alert_svc = AlertService(
                pre_settings,
                AlertEngine(scanner_enabled=True),
                pre_sqlite,
                TelegramClient(pre_settings, tg_http),
                TopstepAuthService(pre_settings, up_http),
                parquet_store=pre_parquet,
                clock=clock_1,
            )
            stats = await alert_svc.process_once()
            assert stats.expired == 1
            assert stats.delivered == 0
            assert sent_1 == []
            with sqlite3.connect(tmp_path / "meta.db") as conn:
                row_1 = conn.execute(
                    "SELECT status, last_error FROM alert_outbox WHERE id = ?",
                    (pending_outbox_id,),
                ).fetchone()
                assert row_1 is not None
                assert row_1[0] == "EXPIRED"
                assert "Suppressed pre-activation" in str(row_1[1])
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        pre_sqlite.close()


async def test_p2_04_upgrade_direct_claim_due_expires_formation_outbox_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Direct SqliteStore.claim_due_outbox_alerts() atomically expires legacy
    pre-activation formation PENDING rows and returns ONLY valid post-zone PENDING rows.

    Defect caught: Direct claim_due_outbox_alerts() returning legacy formation PENDING rows
    without expiring them first.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        t_f2_end,
        t_retest_1,
        t_retest_1_end,
        _b1_end,
        bars_405,
        bars_135_base,
        bars_15m,
        bars_45m,
    ) = _build_formation_and_retest_fixture("HIGH")
    f0, f1, f2, _retest_1 = bars_135_base

    high_zone = [
        z
        for z in compute_bt7h_zones(bars_405, live_mode=True, contract_id=cid, root_symbol="MES")
        if z.kind == "HIGH"
    ][0]
    legacy_evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=high_zone.zone_id,
        bar_135m_time_utc=f2.time,
    )
    legacy_snap = build_mtf_feature_snapshot(
        bars_by_tf={"15m": bars_15m, "45m": bars_45m, "135m": [f0, f1, f2], "405m": bars_405},
        zone=high_zone,
        prev_135m=f1,
        curr_135m=f2,
        trigger_close_utc=t_f2_end,
        tick_size=0.25,
        root_symbol="MES",
    )

    claim_sqlite = SqliteStore(tmp_path / "meta.db")
    claim_sqlite.initialize()
    try:
        seeded_legacy = await claim_sqlite.record_bt7h_live_event_and_claim_outbox(
            event_id=legacy_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=high_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=f2,
            bar_135m_close_utc=t_f2_end,
            snapshot=legacy_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BEAR",
            payload_text="LEGACY_DIRECT_CLAIM_PENDING",
            created_at_utc=t_f2_end + 1,
            expires_at_utc=t_retest_1_end + 3600,
        )
        assert seeded_legacy.outbox_result is not None
        legacy_ob_id = seeded_legacy.outbox_result.record.id

        low_405 = [
            OHLCVBar(
                bars_405[0].time, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True
            ),
            OHLCVBar(
                bars_405[1].time, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True
            ),
        ]
        low_zone = [
            z
            for z in compute_bt7h_zones(
                low_405, live_mode=True, contract_id=cid, root_symbol="MES"
            )
            if z.kind == "LOW"
        ][0]
        valid_bar = OHLCVBar(t_retest_1, 6018.0, 6019.0, 6008.0, 6012.0, 130.0, is_closed=True)
        valid_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            bar_135m_time_utc=valid_bar.time,
        )
        valid_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": [f2, valid_bar],
                "405m": low_405,
            },
            zone=low_zone,
            prev_135m=f2,
            curr_135m=valid_bar,
            trigger_close_utc=t_retest_1_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        seeded_valid = await claim_sqlite.record_bt7h_live_event_and_claim_outbox(
            event_id=valid_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type="CASE_2_STRONG_REVERSE",
            curr_135m=valid_bar,
            bar_135m_close_utc=t_retest_1_end,
            snapshot=valid_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BULL",
            payload_text="VALID_POST_ZONE_PENDING",
            created_at_utc=t_retest_1_end + 1,
            expires_at_utc=t_retest_1_end + 3600,
        )
        assert seeded_valid.outbox_result is not None
        valid_ob_id = seeded_valid.outbox_result.record.id

        # Call claim_due_outbox_alerts directly without expire_stale_outbox_alerts / process_once
        due = await claim_sqlite.claim_due_outbox_alerts(now_utc=t_retest_1_end + 10)
        assert len(due) == 1
        assert due[0].id == valid_ob_id

        with sqlite3.connect(tmp_path / "meta.db") as conn:
            legacy_row = conn.execute(
                "SELECT status, last_error FROM alert_outbox WHERE id = ?",
                (legacy_ob_id,),
            ).fetchone()
            assert legacy_row is not None
            assert legacy_row[0] == "EXPIRED"
            assert "Suppressed pre-activation" in str(legacy_row[1])
    finally:
        claim_sqlite.close()


async def test_p2_01_upgrade_historical_rescan_refreshes_case_type_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Bt7hDatasetService.scan_historical refreshes misclassified CASE_1_SUPER_REVERSE
    reclaim rows to CASE_3_MEDIUM_REVERSE while preserving observed_live, is_first_in_zone, and
    outbox_id.

    Defect caught: Historical re-scan retaining stale CASE_1_SUPER_REVERSE labels on reclaim rows.
    """
    cid = "CON.F.US.MES.Z26"
    b0_open = _et_ts(2026, 11, 10, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")

    t_prev = b1_end
    _, t_curr = bucket_bounds(t_prev, "135m", root_symbol="MES")
    _, t_curr_end = bucket_bounds(t_curr, "135m", root_symbol="MES")

    low_405 = [
        OHLCVBar(b0_open, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True),
        OHLCVBar(b1_open, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True),
    ]
    low_zone = [
        z
        for z in compute_bt7h_zones(low_405, live_mode=False, contract_id=cid, root_symbol="MES")
        if z.kind == "LOW"
    ][0]
    # Post-zone reclaim: prev_close < mid=6010, curr_open=6008 < mid, curr_close=6014 -> CASE_3
    prev_135 = OHLCVBar(t_prev, 6012.0, 6013.0, 6004.0, 6005.0, 100.0, is_closed=True)
    curr_reclaim = OHLCVBar(t_curr, 6008.0, 6015.0, 6006.0, 6014.0, 120.0, is_closed=True)
    h_15m = _seed_clean_sub_bars(b0_open, t_curr_end, "15m", 6010.0)
    h_45m = _seed_clean_sub_bars(b0_open, t_curr_end, "45m", 6010.0)

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    try:
        now_ts = t_curr_end + 5
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            low_405,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            h_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "45m"),
            h_45m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            [prev_135, curr_reclaim],
            root_symbol="MES",
            now_utc=now_ts,
        )

        # Seed ONLY the misclassified post-zone CASE_1_SUPER_REVERSE reclaim row
        reclaim_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            bar_135m_time_utc=curr_reclaim.time,
        )
        reclaim_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": h_15m,
                "45m": h_45m,
                "135m": [prev_135, curr_reclaim],
                "405m": low_405,
            },
            zone=low_zone,
            prev_135m=prev_135,
            curr_135m=curr_reclaim,
            trigger_close_utc=t_curr_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        seeded_reclaim = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=reclaim_evt_id,
            provider="topstepx",
            live_mode=False,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_reclaim,
            bar_135m_close_utc=t_curr_end,
            snapshot=reclaim_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BULL",
            payload_text="legacy misclassified reclaim alert",
            created_at_utc=t_curr_end + 1,
            expires_at_utc=t_curr_end + 3600,
        )
        assert seeded_reclaim.outbox_result is not None
        legacy_reclaim_outbox_id = seeded_reclaim.outbox_result.record.id
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET status = 'DELIVERED', delivered_at_utc = ? WHERE id = ?",
                (t_curr_end + 2, legacy_reclaim_outbox_id),
            )
            conn.commit()
            outbox_before = conn.execute(
                "SELECT delivered_at_utc, attempt_count, payload_text "
                "FROM alert_outbox WHERE id = ?",
                (legacy_reclaim_outbox_id,),
            ).fetchone()
            assert outbox_before is not None

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        scan_res = await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=t_curr,
            end_ts=t_curr_end,
        )
        assert scan_res["events_detected"] == 1
        assert scan_res["events_updated"] == 1

        page = await dataset_svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 1
        assert len(page.items) == 1
        ev = page.items[0]
        assert ev.event_id == reclaim_evt_id
        assert ev.case_type == "CASE_3_MEDIUM_REVERSE"
        assert ev.observed_live is True
        assert ev.observed_historical is True
        assert ev.is_first_in_zone is True
        assert ev.outbox_id == legacy_reclaim_outbox_id
        assert ev.telegram_sent is True
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            outbox_after = conn.execute(
                "SELECT delivered_at_utc, attempt_count, payload_text "
                "FROM alert_outbox WHERE id = ?",
                (legacy_reclaim_outbox_id,),
            ).fetchone()
            assert outbox_after == outbox_before
    finally:
        sqlite_store.close()


async def test_p2_02_upgrade_queries_and_export_exclude_legacy_formation_rows_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: query_events, list_bt7h_signal_events, and export_events_csv exclude pre-existing
    legacy pre-activation formation rows (bar_135m_time_utc < zone_activated_at_close_utc)
    while get_bt7h_signal_event retains direct single-row audit lookup.

    Defect caught: Pre-upgrade formation rows polluting research queries and CSV exports.
    """
    cid = "CON.F.US.MES.Z26"
    b0_open = _et_ts(2026, 11, 10, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")

    t_f0 = b1_open
    _, t_f1 = bucket_bounds(t_f0, "135m", root_symbol="MES")
    _, t_f2 = bucket_bounds(t_f1, "135m", root_symbol="MES")
    _, t_f2_end = bucket_bounds(t_f2, "135m", root_symbol="MES")
    t_prev = b1_end
    _, t_curr = bucket_bounds(t_prev, "135m", root_symbol="MES")
    _, t_curr_end = bucket_bounds(t_curr, "135m", root_symbol="MES")

    low_405 = [
        OHLCVBar(b0_open, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True),
        OHLCVBar(b1_open, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True),
    ]
    low_zone = [
        z
        for z in compute_bt7h_zones(low_405, live_mode=False, contract_id=cid, root_symbol="MES")
        if z.kind == "LOW"
    ][0]
    f0 = OHLCVBar(t_f0, 6000.0, 6006.0, 5999.0, 6004.0, 100.0, is_closed=True)
    f1 = OHLCVBar(t_f1, 6004.0, 6009.0, 6002.0, 6006.0, 110.0, is_closed=True)
    f2 = OHLCVBar(t_f2, 6011.0, 6021.0, 6006.0, 6020.0, 120.0, is_closed=True)
    prev_135 = OHLCVBar(t_prev, 6012.0, 6013.0, 6004.0, 6005.0, 100.0, is_closed=True)
    curr_reclaim = OHLCVBar(t_curr, 6008.0, 6015.0, 6006.0, 6014.0, 120.0, is_closed=True)
    h_15m = _seed_clean_sub_bars(b0_open, t_curr_end, "15m", 6010.0)
    h_45m = _seed_clean_sub_bars(b0_open, t_curr_end, "45m", 6010.0)

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    try:
        legacy_form_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            bar_135m_time_utc=f2.time,
        )
        legacy_form_snap = build_mtf_feature_snapshot(
            bars_by_tf={"15m": h_15m, "45m": h_45m, "135m": [f0, f1, f2], "405m": low_405},
            zone=low_zone,
            prev_135m=f1,
            curr_135m=f2,
            trigger_close_utc=t_f2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        valid_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=low_zone.zone_id,
            bar_135m_time_utc=curr_reclaim.time,
        )
        valid_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": h_15m,
                "45m": h_45m,
                "135m": [f0, f1, f2, prev_135, curr_reclaim],
                "405m": low_405,
            },
            zone=low_zone,
            prev_135m=prev_135,
            curr_135m=curr_reclaim,
            trigger_close_utc=t_curr_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        await sqlite_store.upsert_bt7h_historical_events_batch(
            [
                {
                    "event_id": legacy_form_evt_id,
                    "provider": "topstepx",
                    "live_mode": False,
                    "symbol": "MES",
                    "contract_id": cid,
                    "zone": low_zone,
                    "case_type": "CASE_1_SUPER_REVERSE",
                    "curr_135m": f2,
                    "bar_135m_close_utc": t_f2_end,
                    "snapshot": legacy_form_snap,
                    "updated_at_utc": t_f2_end + 1,
                },
                {
                    "event_id": valid_evt_id,
                    "provider": "topstepx",
                    "live_mode": False,
                    "symbol": "MES",
                    "contract_id": cid,
                    "zone": low_zone,
                    "case_type": "CASE_3_MEDIUM_REVERSE",
                    "curr_135m": curr_reclaim,
                    "bar_135m_close_utc": t_curr_end,
                    "snapshot": valid_snap,
                    "updated_at_utc": t_curr_end + 1,
                },
            ]
        )

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: t_curr_end + 5,
        )
        page = await dataset_svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 1
        assert len(page.items) == 1
        assert page.items[0].event_id == valid_evt_id

        listed = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
        assert [ev.event_id for ev in listed] == [valid_evt_id]

        csv_text, csv_page = await dataset_svc.export_events_csv(
            contract_id=cid,
            live_mode=False,
        )
        assert csv_page.total_count == 1
        assert valid_evt_id in csv_text
        assert legacy_form_evt_id not in csv_text

        # Single-row audit lookup remains intact
        audit = await sqlite_store.get_bt7h_signal_event(legacy_form_evt_id)
        assert audit is not None
        assert audit.bar_135m_time_utc == f2.time
    finally:
        sqlite_store.close()


def test_legacy_formation_outbox_expiry_uses_outbox_index_without_table_scan(
    tmp_path: Path,
) -> None:
    """Contract: _expire_legacy_bt7h_formation_outbox_locked uses idx_bt7h_signal_events_outbox_id
    without performing a full table scan on bt7h_signal_events.

    Defect caught: Uncorrelated IN (...) subquery causing SCAN bt7h_signal_events under self._lock
    every 1s dispatch tick.
    """
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            plan_rows = conn.execute(
                f"EXPLAIN QUERY PLAN {SqliteStore._EXPIRE_LEGACY_BT7H_FORMATION_OUTBOX_SQL}",
                (1_700_000_000,),
            ).fetchall()
        plan_text = " | ".join(str(row[3]) for row in plan_rows)
        assert "SCAN bt7h_signal_events" not in plan_text
        assert "LIST SUBQUERY" not in plan_text
        assert "CORRELATED SCALAR SUBQUERY" in plan_text
        assert "idx_bt7h_signal_events_outbox_id" in plan_text
        assert "outbox_id=?" in plan_text
    finally:
        sqlite_store.close()


async def test_live_upsert_conflict_refreshes_case_type_preserving_outbox(
    tmp_path: Path,
) -> None:
    """Contract: Live conflict upsert refreshes case_type (CASE_1_SUPER_REVERSE ->
    CASE_3_MEDIUM_REVERSE) while preserving existing outbox_id, is_first_in_zone=True,
    and single alert_outbox row.

    Defect caught: _BT7H_LIVE_INSERT_SQL ON CONFLICT skipping case_type update or resetting outbox.
    """
    cid = "CON.F.US.MES.Z26"
    b0_open = _et_ts(2026, 11, 10, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")
    t_prev = b1_end
    _, t_curr = bucket_bounds(t_prev, "135m", root_symbol="MES")
    _, t_curr_end = bucket_bounds(t_curr, "135m", root_symbol="MES")

    low_405 = [
        OHLCVBar(b0_open, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True),
        OHLCVBar(b1_open, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True),
    ]
    low_zone = [
        z
        for z in compute_bt7h_zones(low_405, live_mode=True, contract_id=cid, root_symbol="MES")
        if z.kind == "LOW"
    ][0]
    prev_135 = OHLCVBar(t_prev, 6012.0, 6013.0, 6004.0, 6005.0, 100.0, is_closed=True)
    curr_reclaim = OHLCVBar(t_curr, 6008.0, 6015.0, 6006.0, 6014.0, 120.0, is_closed=True)
    h_15m = _seed_clean_sub_bars(b0_open, t_curr_end, "15m", 6010.0)
    h_45m = _seed_clean_sub_bars(b0_open, t_curr_end, "45m", 6010.0)
    evt_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=low_zone.zone_id,
        bar_135m_time_utc=curr_reclaim.time,
    )
    snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": h_15m,
            "45m": h_45m,
            "135m": [prev_135, curr_reclaim],
            "405m": low_405,
        },
        zone=low_zone,
        prev_135m=prev_135,
        curr_135m=curr_reclaim,
        trigger_close_utc=t_curr_end,
        tick_size=0.25,
        root_symbol="MES",
    )

    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        first = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_reclaim,
            bar_135m_close_utc=t_curr_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BULL",
            payload_text="initial alert",
            created_at_utc=t_curr_end + 1,
            expires_at_utc=t_curr_end + 3600,
        )
        assert first.outbox_result is not None
        original_outbox_id = first.outbox_result.record.id
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET status = 'DELIVERED', delivered_at_utc = ? WHERE id = ?",
                (t_curr_end + 2, original_outbox_id),
            )
            conn.commit()

        conflict = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=low_zone,
            case_type="CASE_3_MEDIUM_REVERSE",
            curr_135m=curr_reclaim,
            bar_135m_close_utc=t_curr_end,
            snapshot=snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BULL",
            payload_text="re-evaluated alert",
            created_at_utc=t_curr_end + 10,
            expires_at_utc=t_curr_end + 3600,
        )
        assert conflict.event.case_type == "CASE_3_MEDIUM_REVERSE"
        assert conflict.event.outbox_id == original_outbox_id
        assert conflict.event.is_first_in_zone is True
        assert conflict.event.telegram_sent is True
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 1
    finally:
        sqlite_store.close()


async def test_p1_02_upgrade_reclaim_rolls_back_atomically_on_event_insert_failure(
    tmp_path: Path,
) -> None:
    """Contract: If record_bt7h_live_event_and_claim_outbox fails mid-transaction during legacy
    claim reclaim (e.g. on bt7h_signal_events INSERT), all 3 tables (bt7h_zone_alert_claims,
    alert_outbox, bt7h_signal_events) roll back cleanly, and retrying after clearing the fault
    completes the reclaim, legacy outbox expiry, and new outbox enqueue atomically.

    Defect caught: Partial commit leaving reclaimed claim or expired outbox without signal event.
    """
    cid = "CON.F.US.MES.Z26"
    (
        _b0_open,
        t_f2_end,
        _t_retest_1,
        t_retest_1_end,
        _b1_end,
        bars_405,
        bars_135,
        bars_15m,
        bars_45m,
    ) = _build_formation_and_retest_fixture("HIGH")
    f0, f1, f2, retest_1 = bars_135
    high_zone = [
        z
        for z in compute_bt7h_zones(bars_405, live_mode=True, contract_id=cid, root_symbol="MES")
        if z.kind == "HIGH"
    ][0]

    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        legacy_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=high_zone.zone_id,
            bar_135m_time_utc=f2.time,
        )
        legacy_snap = build_mtf_feature_snapshot(
            bars_by_tf={"15m": bars_15m, "45m": bars_45m, "135m": [f0, f1, f2], "405m": bars_405},
            zone=high_zone,
            prev_135m=f1,
            curr_135m=f2,
            trigger_close_utc=t_f2_end,
            tick_size=0.25,
            root_symbol="MES",
        )
        seeded = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=legacy_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=high_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=f2,
            bar_135m_close_utc=t_f2_end,
            snapshot=legacy_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BEAR",
            payload_text="legacy pending formation outbox",
            created_at_utc=t_f2_end + 1,
            expires_at_utc=t_retest_1_end + 3600,
        )
        assert seeded.outbox_result is not None
        legacy_outbox_id = seeded.outbox_result.record.id

        retest_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=high_zone.zone_id,
            bar_135m_time_utc=retest_1.time,
        )
        retest_snap = build_mtf_feature_snapshot(
            bars_by_tf={"15m": bars_15m, "45m": bars_45m, "135m": bars_135, "405m": bars_405},
            zone=high_zone,
            prev_135m=f2,
            curr_135m=retest_1,
            trigger_close_utc=t_retest_1_end,
            tick_size=0.25,
            root_symbol="MES",
        )

        # Inject mid-transaction failure at bt7h_signal_events INSERT
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute(
                """
                CREATE TRIGGER abort_bt7h_event_insert
                BEFORE INSERT ON bt7h_signal_events
                BEGIN
                    SELECT RAISE(ABORT, 'injected reclaim failure');
                END
                """
            )
            conn.commit()

        with pytest.raises(sqlite3.DatabaseError, match="injected reclaim failure"):
            await sqlite_store.record_bt7h_live_event_and_claim_outbox(
                event_id=retest_evt_id,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=cid,
                zone=high_zone,
                case_type="CASE_2_STRONG_REVERSE",
                curr_135m=retest_1,
                bar_135m_close_utc=t_retest_1_end,
                snapshot=retest_snap,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=BT7H_CALCULATION_VERSION,
                direction="BEAR",
                payload_text="retest_1 alert",
                created_at_utc=t_retest_1_end + 1,
                expires_at_utc=t_retest_1_end + 3600,
            )

        # All 3 tables must remain completely unchanged after rollback
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            claim = conn.execute(
                "SELECT first_event_id, first_bar_135m_time_utc, outbox_id "
                "FROM bt7h_zone_alert_claims WHERE zone_id = ?",
                (high_zone.zone_id,),
            ).fetchone()
            assert claim is not None
            assert claim[0] == legacy_evt_id
            assert int(claim[1]) == f2.time
            assert int(claim[2]) == legacy_outbox_id

            assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 1
            outbox_status = conn.execute(
                "SELECT status FROM alert_outbox WHERE id = ?",
                (legacy_outbox_id,),
            ).fetchone()
            assert outbox_status is not None and outbox_status[0] == "PENDING"

            assert conn.execute("SELECT COUNT(*) FROM bt7h_signal_events").fetchone()[0] == 1
            legacy_first = conn.execute(
                "SELECT is_first_in_zone FROM bt7h_signal_events WHERE event_id = ?",
                (legacy_evt_id,),
            ).fetchone()
            assert legacy_first is not None and int(legacy_first[0]) == 1

            conn.execute("DROP TRIGGER abort_bt7h_event_insert")
            conn.commit()

        # Retry after clearing the injected fault -> full atomic reclaim succeeds
        retried = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=retest_evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=cid,
            zone=high_zone,
            case_type="CASE_2_STRONG_REVERSE",
            curr_135m=retest_1,
            bar_135m_close_utc=t_retest_1_end,
            snapshot=retest_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="BEAR",
            payload_text="retest_1 alert",
            created_at_utc=t_retest_1_end + 2,
            expires_at_utc=t_retest_1_end + 3600,
        )
        assert retried.claimed_first_in_zone is True
        assert retried.outbox_result is not None
        assert retried.outbox_result.inserted is True
        new_outbox_id = retried.outbox_result.record.id
        assert new_outbox_id != legacy_outbox_id

        with sqlite3.connect(tmp_path / "meta.db") as conn:
            claim_after = conn.execute(
                "SELECT first_event_id, first_bar_135m_time_utc, outbox_id "
                "FROM bt7h_zone_alert_claims WHERE zone_id = ?",
                (high_zone.zone_id,),
            ).fetchone()
            assert claim_after is not None
            assert claim_after[0] == retest_evt_id
            assert int(claim_after[1]) == retest_1.time
            assert int(claim_after[2]) == new_outbox_id

            old_ob = conn.execute(
                "SELECT status FROM alert_outbox WHERE id = ?",
                (legacy_outbox_id,),
            ).fetchone()
            new_ob = conn.execute(
                "SELECT status FROM alert_outbox WHERE id = ?",
                (new_outbox_id,),
            ).fetchone()
            assert old_ob is not None and old_ob[0] == "EXPIRED"
            assert new_ob is not None and new_ob[0] == "PENDING"

            legacy_first_after = conn.execute(
                "SELECT is_first_in_zone FROM bt7h_signal_events WHERE event_id = ?",
                (legacy_evt_id,),
            ).fetchone()
            retest_first_after = conn.execute(
                "SELECT is_first_in_zone FROM bt7h_signal_events WHERE event_id = ?",
                (retest_evt_id,),
            ).fetchone()
            assert legacy_first_after is not None and int(legacy_first_after[0]) == 0
            assert retest_first_after is not None and int(retest_first_after[0]) == 1
    finally:
        sqlite_store.close()
