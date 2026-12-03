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


async def test_p2_01_upgrade_reclaims_legacy_formation_claim_and_refreshes_case_type_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: On upgraded DBs, AlertService atomically reclaims a legacy formation-bar claim
    (first_bar_135m_time_utc < zone.activated_at_close_utc), demotes the legacy formation event
    to is_first_in_zone=False, sends 1 Telegram for the first post-zone retest without reclaiming
    on subsequent post-zone retests; Bt7hDatasetService refreshes misclassified CASE_1_SUPER_REVERSE
    reclaim rows to CASE_3_MEDIUM_REVERSE while preserving observed_live, is_first_in_zone,
    and outbox_id.

    Defect caught: Legacy pre-upgrade formation claims suppressing post-zone alerts after upgrade,
    or historical re-scans leaving stale CASE_1_SUPER_REVERSE labels on reclaim rows.
    """
    cid = "CON.F.US.MES.Z26"

    # --- Part 1: Live reclaim of legacy formation claim + valid claim preservation ---
    live_dir = tmp_path / "live_upgrade"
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

    live_settings = Settings(
        data_dir=live_dir / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-upgrade",
        telegram_chat_id="-100123456789",
    )
    live_sqlite = SqliteStore(live_dir / "meta.db")
    live_sqlite.initialize()
    live_parquet = ParquetStore(live_settings.data_dir, sqlite_store=live_sqlite)
    clock = _MutableClock(t_retest_1_end + 5)
    sent_texts: list[str] = []

    async def _tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_texts)}})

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

        # Pre-seed legacy formation self-trigger claim (first_bar_135m_time_utc == f2.time < b1_end)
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
            payload_text="legacy formation self-trigger alert",
            created_at_utc=t_f2_end + 1,
            expires_at_utc=t_f2_end + 3600,
        )
        assert legacy_res.claimed_first_in_zone is True
        assert legacy_res.outbox_result is not None
        with sqlite3.connect(live_dir / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET status = 'DELIVERED', delivered_at_utc = ? WHERE id = ?",
                (t_f2_end + 2, legacy_res.outbox_result.record.id),
            )
            conn.commit()

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
        )
        tg_http = httpx.AsyncClient(transport=httpx.MockTransport(_tg_handler))
        try:
            alert_svc = AlertService(
                live_settings,
                AlertEngine(scanner_enabled=True),
                live_sqlite,
                TelegramClient(live_settings, tg_http),
                TopstepAuthService(live_settings, up_http),
                parquet_store=live_parquet,
                clock=clock,
            )

            # Genuine post-zone retest_1 atomically reclaims the legacy formation claim
            res_1 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", retest_1, root_symbol="MES"),
                tag=None,
            )
            assert len(res_1) == 1
            assert res_1[0].inserted is True
            stats_1 = await alert_svc.process_once()
            assert stats_1.delivered == 1
            assert len(sent_texts) == 1

            # Second post-zone retest_2 sees valid post-zone claim and NEVER overwrites it
            clock.now = t_retest_2_end + 5
            await live_parquet.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "135m"),
                [retest_2],
                root_symbol="MES",
                now_utc=clock.now,
            )
            res_2 = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", retest_2, root_symbol="MES"),
                tag=None,
            )
            assert res_2 == []
            stats_2 = await alert_svc.process_once()
            assert stats_2.delivered == 0
            assert len(sent_texts) == 1

            events = await live_sqlite.list_bt7h_signal_events(contract_id=cid)
            by_bar = {ev.bar_135m_time_utc: ev for ev in events}
            assert by_bar[f2.time].is_first_in_zone is False
            assert by_bar[retest_1.time].is_first_in_zone is True
            assert by_bar[retest_1.time].telegram_sent is True
            assert by_bar[retest_2.time].is_first_in_zone is False
            assert by_bar[retest_2.time].telegram_sent is False

            with sqlite3.connect(live_dir / "meta.db") as conn:
                claim_row = conn.execute(
                    "SELECT first_event_id, first_bar_135m_time_utc, outbox_id "
                    "FROM bt7h_zone_alert_claims WHERE zone_id = ?",
                    (high_zone.zone_id,),
                ).fetchone()
                assert claim_row is not None
                assert claim_row[0] == by_bar[retest_1.time].event_id
                assert int(claim_row[1]) == retest_1.time
                assert int(claim_row[2]) == res_1[0].record.id
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        live_sqlite.close()

    # --- Part 2: Historical case_type refresh preserving live provenance ---
    hist_dir = tmp_path / "hist_refresh"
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
    # prev closes below mid=6010, curr opens below mid (6008 < 6010) and reclaims 6014 -> CASE_3
    prev_135 = OHLCVBar(t_prev, 6012.0, 6013.0, 6004.0, 6005.0, 100.0, is_closed=True)
    curr_reclaim = OHLCVBar(t_curr, 6008.0, 6015.0, 6006.0, 6014.0, 120.0, is_closed=True)
    h_15m = _seed_clean_sub_bars(b0_open, t_curr_end, "15m", 6010.0)
    h_45m = _seed_clean_sub_bars(b0_open, t_curr_end, "45m", 6010.0)

    hist_settings = Settings(data_dir=hist_dir / "data", app_password_hash=TEST_PASSWORD_HASH)
    hist_sqlite = SqliteStore(hist_dir / "meta.db")
    hist_sqlite.initialize()
    hist_parquet = ParquetStore(hist_settings.data_dir, sqlite_store=hist_sqlite)
    try:
        now_ts = t_curr_end + 5
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            low_405,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            h_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "45m"),
            h_45m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            [prev_135, curr_reclaim],
            root_symbol="MES",
            now_utc=now_ts,
        )

        # Pre-seed misclassified live CASE_1_SUPER_REVERSE row from pre-upgrade code
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=False,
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
        seeded = await hist_sqlite.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=False,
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
            payload_text="legacy misclassified case_1 alert",
            created_at_utc=t_curr_end + 1,
            expires_at_utc=t_curr_end + 3600,
        )
        assert seeded.outbox_result is not None
        legacy_outbox_id = seeded.outbox_result.record.id
        with sqlite3.connect(hist_dir / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET status = 'DELIVERED', delivered_at_utc = ? WHERE id = ?",
                (t_curr_end + 2, legacy_outbox_id),
            )
            conn.commit()

        dataset_svc = Bt7hDatasetService(
            hist_settings,
            parquet_store=hist_parquet,
            sqlite_store=hist_sqlite,
            clock=lambda: now_ts,
        )
        scan_res = await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=t_prev,
            end_ts=t_curr_end,
        )
        assert scan_res["events_detected"] == 1
        assert scan_res["events_updated"] == 1

        page = await dataset_svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 1
        ev = page.items[0]
        assert ev.case_type == "CASE_3_MEDIUM_REVERSE"
        assert ev.observed_live is True
        assert ev.observed_historical is True
        assert ev.is_first_in_zone is True
        assert ev.outbox_id == legacy_outbox_id
        assert ev.telegram_sent is True
    finally:
        hist_sqlite.close()
