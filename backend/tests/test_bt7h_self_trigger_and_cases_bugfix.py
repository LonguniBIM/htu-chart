"""Pre-fix RED->GREEN regression tests for BT_7H self-triggering and Case 1-4 disjointness."""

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
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zone_id
from app.engine.bt7h_signals import classify_bt7h_135m_case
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


@pytest.mark.parametrize("zone_kind", ["HIGH", "LOW"])
async def test_defect_a_formation_135m_no_self_trigger_and_retest_claims_first_red_repro(
    tmp_path: Path,
    zone_kind: Literal["HIGH", "LOW"],
) -> None:
    """Contract: A 3rd 135m formation sub-candle (bar_open < activated_at_close == bar_close)
    must trigger neither AlertService nor Bt7hDatasetService, leaving the genuine post-zone
    first retest (bar_open == activated_at_close) to fire CASE_2_STRONG_REVERSE, claim
    is_first_in_zone=True, and deliver Telegram.

    Defect caught: Evaluating all_active_bt7h_zones_at(zones, trigger_close_utc) allows the 3rd
    135m sub-candle inside the forming 405m bar to self-trigger and steal the 1st-per-zone claim.
    """
    cid = "CON.F.US.MES.Z26"
    b0_open = _et_ts(2026, 11, 10, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")

    # 3 formation 135m bars inside b1 [00:45, 07:30) and 1 post-zone retest [07:30, 09:45)
    t_f0 = b1_open
    _, t_f1 = bucket_bounds(t_f0, "135m", root_symbol="MES")
    _, t_f2 = bucket_bounds(t_f1, "135m", root_symbol="MES")
    _, t_f2_end = bucket_bounds(t_f2, "135m", root_symbol="MES")
    assert t_f2 < b1_end == t_f2_end

    t_retest = b1_end
    _, t_retest_end = bucket_bounds(t_retest, "135m", root_symbol="MES")

    if zone_kind == "HIGH":
        # Green anchor -> Red confirmation -> BT_7H_HIGH [6000, 6020], mid=6010
        bar_405_0 = OHLCVBar(b0_open, 6000.0, 6022.0, 5999.0, 6020.0, 400.0, is_closed=True)
        bar_405_1 = OHLCVBar(b1_open, 6020.0, 6021.0, 5999.0, 6000.0, 500.0, is_closed=True)
        # Formation 135m bars: f1 closes above mid=6010, f2 (3rd sub-candle) sweeps/closes below mid
        f0 = OHLCVBar(t_f0, 6020.0, 6021.0, 6014.0, 6016.0, 100.0, is_closed=True)
        f1 = OHLCVBar(t_f1, 6016.0, 6018.0, 6011.0, 6014.0, 110.0, is_closed=True)
        f2 = OHLCVBar(t_f2, 6009.0, 6014.0, 5999.0, 6000.0, 120.0, is_closed=True)
        # Genuine post-zone retest: open < mid, high >= mid, close < mid & bullish -> CASE_2
        retest = OHLCVBar(t_retest, 6002.0, 6012.0, 6001.0, 6008.0, 130.0, is_closed=True)
    else:
        # Red anchor -> Green confirmation -> BT_7H_LOW [6000, 6020], mid=6010
        bar_405_0 = OHLCVBar(b0_open, 6020.0, 6021.0, 5999.0, 6000.0, 400.0, is_closed=True)
        bar_405_1 = OHLCVBar(b1_open, 6000.0, 6021.0, 5999.0, 6020.0, 500.0, is_closed=True)
        # Formation 135m bars: f1 closes below mid=6010, f2 (3rd sub-candle) sweeps/closes above mid
        f0 = OHLCVBar(t_f0, 6000.0, 6006.0, 5999.0, 6004.0, 100.0, is_closed=True)
        f1 = OHLCVBar(t_f1, 6004.0, 6009.0, 6002.0, 6006.0, 110.0, is_closed=True)
        f2 = OHLCVBar(t_f2, 6011.0, 6021.0, 6006.0, 6020.0, 120.0, is_closed=True)
        # Genuine post-zone retest: open > mid, low <= mid, close > mid & bearish -> CASE_2
        retest = OHLCVBar(t_retest, 6018.0, 6019.0, 6008.0, 6012.0, 130.0, is_closed=True)

    bars_15m = _seed_clean_sub_bars(b0_open, t_retest_end, "15m", 6010.0)
    bars_45m = _seed_clean_sub_bars(b0_open, t_retest_end, "45m", 6010.0)

    # --- 1. Live AlertService check ---
    live_dir = tmp_path / "live"
    live_settings = Settings(
        data_dir=live_dir / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-red-repro",
        telegram_chat_id="-100123456789",
    )
    live_sqlite = SqliteStore(live_dir / "meta.db")
    live_sqlite.initialize()
    live_parquet = ParquetStore(live_settings.data_dir, sqlite_store=live_sqlite)
    clock = _MutableClock(t_f2_end + 5)
    sent_texts: list[str] = []

    async def _tg_handler(request: httpx.Request) -> httpx.Response:
        sent_texts.append(json.loads(request.content.decode("utf-8"))["text"])
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_texts)}})

    try:
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            [bar_405_0, bar_405_1],
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await live_parquet.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "45m"),
            bars_45m,
            root_symbol="MES",
            now_utc=t_retest_end + 5,
        )
        await live_parquet.upsert_bars(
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
                live_settings,
                AlertEngine(scanner_enabled=True),
                live_sqlite,
                TelegramClient(live_settings, tg_http),
                TopstepAuthService(live_settings, up_http),
                parquet_store=live_parquet,
                clock=clock,
            )

            # Formation 3rd sub-candle f2 MUST NOT trigger against the zone it forms!
            res_form = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", f2, root_symbol="MES"),
                tag=None,
            )
            assert res_form == []
            await alert_svc.process_once()
            assert sent_texts == []
            with sqlite3.connect(live_dir / "meta.db") as conn:
                claims_cnt = conn.execute(
                    "SELECT COUNT(*) FROM bt7h_zone_alert_claims"
                ).fetchone()[0]
                events_cnt = conn.execute(
                    "SELECT COUNT(*) FROM bt7h_signal_events"
                ).fetchone()[0]
                assert claims_cnt == 0
                assert events_cnt == 0

            # Genuine post-zone retest MUST fire CASE_2_STRONG_REVERSE, claim first, and send TG.
            clock.now = t_retest_end + 5
            await live_parquet.upsert_bars(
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

            live_events = await live_sqlite.list_bt7h_signal_events(contract_id=cid)
            assert len(live_events) == 1
            assert live_events[0].bar_135m_time_utc == t_retest
            assert live_events[0].case_type == "CASE_2_STRONG_REVERSE"
            assert live_events[0].is_first_in_zone is True
            assert live_events[0].telegram_sent is True
        finally:
            await tg_http.aclose()
            await up_http.aclose()
    finally:
        live_sqlite.close()

    # --- 2. Historical Bt7hDatasetService parity check ---
    hist_dir = tmp_path / "hist"
    hist_settings = Settings(data_dir=hist_dir / "data", app_password_hash=TEST_PASSWORD_HASH)
    hist_sqlite = SqliteStore(hist_dir / "meta.db")
    hist_sqlite.initialize()
    hist_parquet = ParquetStore(hist_settings.data_dir, sqlite_store=hist_sqlite)
    try:
        now_ts = t_retest_end + 5
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            [bar_405_0, bar_405_1],
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "45m"),
            bars_45m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await hist_parquet.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            [f0, f1, f2, retest],
            root_symbol="MES",
            now_utc=now_ts,
        )

        dataset_svc = Bt7hDatasetService(
            hist_settings,
            parquet_store=hist_parquet,
            sqlite_store=hist_sqlite,
            clock=lambda: now_ts,
        )
        scan_res = await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=t_f0,
            end_ts=t_retest_end,
        )
        assert scan_res["events_detected"] == 1
        hist_page = await dataset_svc.query_events(contract_id=cid, live_mode=False)
        assert hist_page.total_count == 1
        assert hist_page.items[0].bar_135m_time_utc == t_retest
        assert hist_page.items[0].case_type == "CASE_2_STRONG_REVERSE"
    finally:
        hist_sqlite.close()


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
