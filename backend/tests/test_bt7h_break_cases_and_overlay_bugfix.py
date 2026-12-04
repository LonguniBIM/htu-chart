"""Pre-fix RED->GREEN regression tests for BT_7H overlay selection & CASE_5/CASE_6 breaks."""

from __future__ import annotations

import json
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
    bt7h_zones_to_overlay_boxes,
    compute_bt7h_zone_id,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
)
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService
from app.services.bt7h_dataset_service import Bt7hDatasetService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

TEST_PASSWORD_HASH = PasswordHasher().hash("bt7h-break-cases-test")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


def _make_active_zone(
    *,
    bar_open_utc: int,
    kind: Literal["HIGH", "LOW"],
    bot: float,
    top: float,
) -> BT7HZone:
    _, activated_close = bucket_bounds(bar_open_utc, "405m", root_symbol="MES")
    return BT7HZone(
        zone_id=compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version=BT7H_CALCULATION_VERSION,
            kind=kind,
            bar1_time_utc=bar_open_utc,
            bar2_time_utc=bar_open_utc,
        ),
        kind=kind,
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=bar_open_utc,
        bar2_time_utc=bar_open_utc,
        activated_at_close_utc=activated_close,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=bot,
        mid=(bot + top) / 2.0,
        top=top,
        status="ACTIVE",
    )


def test_bt7h_low_overlay_retains_containing_zone_when_ref_dips_below_mid_red_repro() -> None:
    """Contract: Active BT_7H_LOW zones containing reference_price in [bot, top] must take
    top priority in bt7h_zones_to_overlay_boxes even when intrabar reference_price dips below mid.

    Defect caught: _select_active_zones_for_side demotes LOW zones with mid > reference_price
    to fallback before checking containment, dropping the live tested zone from the 2-per-side
    overlay.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, t1 = bucket_bounds(t0, "405m", root_symbol="MES")
    _, t2 = bucket_bounds(t1, "405m", root_symbol="MES")
    _, right_edge = bucket_bounds(t2, "405m", root_symbol="MES")

    zones = [
        _make_active_zone(bar_open_utc=t0, kind="LOW", bot=3550.1, top=3575.8),  # mid 3562.95
        _make_active_zone(bar_open_utc=t1, kind="LOW", bot=3625.8, top=3663.8),  # mid 3644.8
        _make_active_zone(bar_open_utc=t2, kind="LOW", bot=3675.8, top=3775.5),  # mid 3725.65
    ]

    boxes = bt7h_zones_to_overlay_boxes(
        zones,
        right_edge_time_utc=right_edge,
        reference_price=3718.1,
        max_active_per_side=2,
    )
    low_mids = sorted(b["midpoint"] for b in boxes if b["kind"] == "bt7h_low")
    assert low_mids == [pytest.approx(3644.8), pytest.approx(3725.65)]


def test_bt7h_high_overlay_retains_containing_zone_when_ref_pokes_above_mid_red_repro() -> None:
    """Contract: Active BT_7H_HIGH zones containing reference_price in [bot, top] must take
    top priority in bt7h_zones_to_overlay_boxes even when intrabar reference_price pokes above mid.

    Defect caught: _select_active_zones_for_side demotes HIGH zones with mid < reference_price
    to fallback before checking containment, dropping the live tested zone from the 2-per-side
    overlay.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0)
    _, t1 = bucket_bounds(t0, "405m", root_symbol="MES")
    _, t2 = bucket_bounds(t1, "405m", root_symbol="MES")
    _, right_edge = bucket_bounds(t2, "405m", root_symbol="MES")

    zones = [
        _make_active_zone(bar_open_utc=t0, kind="HIGH", bot=3800.0, top=3830.0),  # mid 3815.0
        _make_active_zone(bar_open_utc=t1, kind="HIGH", bot=3750.0, top=3780.0),  # mid 3765.0
        _make_active_zone(bar_open_utc=t2, kind="HIGH", bot=3690.0, top=3730.0),  # mid 3710.0
    ]

    boxes = bt7h_zones_to_overlay_boxes(
        zones,
        right_edge_time_utc=right_edge,
        reference_price=3718.0,
        max_active_per_side=2,
    )
    high_mids = sorted(b["midpoint"] for b in boxes if b["kind"] == "bt7h_high")
    assert high_mids == [pytest.approx(3710.0), pytest.approx(3765.0)]


def _bar(
    ts: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    volume: float = 100.0,
) -> OHLCVBar:
    return OHLCVBar(
        time=ts,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
        is_closed=True,
    )


def _closed_series(
    *,
    start_ts: int,
    tf: str,
    count: int,
    base_price: float,
    root_symbol: str = "MES",
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    cur = first_bucket_open_at_or_after(start_ts, tf)
    while len(bars) < count:
        b_start, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        if has_open_session_in_range(b_start, b_end, root_symbol=root_symbol):
            bars.append(_bar(b_start, base_price, base_price + 1.0, base_price - 1.0, base_price))
        next_cur = first_bucket_open_at_or_after(b_end, tf)
        cur = next_cur if next_cur > cur else cur + 60
    return bars


async def test_bt7h_live_alert_and_historical_scan_parity_for_case5_and_case6_breaks(
    tmp_path: Path,
) -> None:
    """Contract: Live AlertService and historical Bt7hDatasetService detect identical
    REVERSE + CASE_6_CLOSE_BREAK + CASE_5_POST_BREAK events (including across CME 17:00->18:00 ET
    maintenance breaks), while AlertService delivers 1 REVERSE + 1 BREAK Telegram per zone with
    correct SHORT/LONG direction and '(405m INVALIDATED)' formatting.

    Defect caught: Live/historical parity divergence on break events, early return before
    checking break zones when reverse candidates are empty, or duplicate BREAK Telegrams.
    """
    # Start Monday 2025-01-13 18:00 ET so bar 3 is 14:15->17:00 ET (short 2-subcandle bar)
    # and bar 4 opens at 18:00 ET across the 17:00->18:00 ET maintenance break.
    t0 = _et_ts(2025, 1, 13, 18, 0)
    cid = "CON.F.US.MES.H25"
    bars_405m = _closed_series(start_ts=t0, tf="405m", count=7, base_price=6010.0)
    # 0: Red [6010 -> 6000] (mid_body 6005)
    # 1: Green [5995 -> 6015] -> confirms BT_7H_LOW [5995, 6015] mid=6005
    # 2: Green [6008 -> 6018] (holds above 6005; gives REVERSE opportunity on 135m)
    # 3 (short 14:15-17:00 ET): Red [6014 -> 5998] -> closes < 6005, invalidates LOW at 17:00 ET!
    # 4 (18:00 ET post-break): Red [5998 -> 5990]
    # 5: Green [5985 -> 6025] -> irrelevant
    bars_405m[0] = _bar(bars_405m[0].time, 6010.0, 6012.0, 5998.0, 6000.0)
    bars_405m[1] = _bar(bars_405m[1].time, 5995.0, 6016.0, 5994.0, 6015.0)
    bars_405m[2] = _bar(bars_405m[2].time, 6008.0, 6020.0, 6000.0, 6018.0)
    bars_405m[3] = _bar(bars_405m[3].time, 6014.0, 6015.0, 5997.0, 5998.0)
    bars_405m[4] = _bar(bars_405m[4].time, 5998.0, 6005.0, 5989.0, 5990.0)
    bars_405m[5] = _bar(bars_405m[5].time, 5990.0, 5992.0, 5982.0, 5985.0)
    bars_405m[6] = _bar(bars_405m[6].time, 5985.0, 5988.0, 5980.0, 5982.0)

    _, b1_end = bucket_bounds(bars_405m[1].time, "405m", root_symbol="MES")
    _, b3_end = bucket_bounds(bars_405m[3].time, "405m", root_symbol="MES")
    assert b3_end == _et_ts(2025, 1, 14, 17, 0)

    bars_135m = _closed_series(start_ts=t0, tf="135m", count=24, base_price=6010.0)
    bars_45m = _closed_series(start_ts=t0, tf="45m", count=72, base_price=6010.0)
    bars_15m = _closed_series(start_ts=t0, tf="15m", count=216, base_price=6010.0)
    for i in range(len(bars_135m)):
        bars_135m[i] = _bar(bars_135m[i].time, 6012.0, 6016.0, 6008.0, 6011.0)

    idx_rev = next(i for i, b in enumerate(bars_135m) if b.time == b1_end)
    idx_c6 = next(
        i
        for i, b in enumerate(bars_135m)
        if bucket_bounds(b.time, "135m", root_symbol="MES")[1] == b3_end
    )
    idx_c5 = idx_c6 + 1
    assert bars_135m[idx_c5].time == _et_ts(2025, 1, 14, 18, 0)

    # 1) REVERSE CASE_1 on idx_rev: open 6007 > 6005, low 6002 <= 6005, close 6012 > open
    bars_135m[idx_rev] = _bar(bars_135m[idx_rev].time, 6007.0, 6013.0, 6002.0, 6012.0)
    # 2) prev before CLOSE_BREAK closes < 6005
    bars_135m[idx_c6 - 1] = _bar(bars_135m[idx_c6 - 1].time, 6008.0, 6009.0, 5996.0, 5997.0)
    # 3) CLOSE_BREAK (#2 on short 14:15-17:00 ET bar): close 6001 < 6005, high 6002 >= 5995
    bars_135m[idx_c6] = _bar(bars_135m[idx_c6].time, 5996.0, 6002.0, 5995.0, 6001.0)
    # 4) POST_BREAK (#1 at 18:00 ET across break): close 6005 <= 6005, high 6005 >= 5995
    bars_135m[idx_c5] = _bar(bars_135m[idx_c5].time, 6000.0, 6005.0, 5999.0, 6005.0)

    now_ts = bars_135m[-1].time + 9000
    live_db = SqliteStore(tmp_path / "live.db")
    hist_db = SqliteStore(tmp_path / "hist.db")
    live_db.initialize()
    hist_db.initialize()
    sent_messages: list[str] = []

    def tg_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sendMessage"):
            body = json.loads(request.content.decode("utf-8"))
            sent_messages.append(str(body["text"]))
            return httpx.Response(
                200, json={"ok": True, "result": {"message_id": len(sent_messages)}}
            )
        return httpx.Response(404)

    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
    try:
        parquet_live = ParquetStore(tmp_path / "pq_live", sqlite_store=live_db)
        parquet_hist = ParquetStore(tmp_path / "pq_hist", sqlite_store=hist_db)
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_live.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, tf), seq, root_symbol="MES", now_utc=now_ts
            )
            await parquet_hist.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, tf), seq, root_symbol="MES", now_utc=now_ts
            )

        settings = Settings(
            app_password_hash=TEST_PASSWORD_HASH,
            data_dir=tmp_path,
            telegram_bot_token="bot-token-redacted",
            telegram_chat_id="12345",
            alert_ttl_seconds=3600,
        )
        auth = TopstepAuthService(settings, up_http)
        engine = AlertEngine(scanner_enabled=True)
        tg_client = TelegramClient(settings, tg_http)
        alert_svc = AlertService(
            settings,
            engine,
            live_db,
            tg_client,
            auth,
            parquet_store=parquet_live,
            clock=lambda: bars_135m[idx_c5].time + 8_100,
        )

        # Evaluate idx_rev, idx_c6, idx_c5 live
        for bar in (bars_135m[idx_rev], bars_135m[idx_c6], bars_135m[idx_c5]):
            await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bar, root_symbol="MES"),
                tag=None,
            )

        delivery_stats = await alert_svc.process_once()
        # Exactly 2 Telegram alerts: 1 REVERSE (CASE_1) + 1 BREAK (CASE_6); CASE_5 suppressed!
        assert delivery_stats.delivered == 2
        assert len(sent_messages) == 2
        assert "CASE_1_SUPER_REVERSE" in sent_messages[0]
        assert "CASE_6_CLOSE_BREAK · SHORT (405m INVALIDATED)" in sent_messages[1]

        live_events = await live_db.list_bt7h_signal_events(contract_id=cid)
        assert [(e.case_type, e.is_first_in_zone, e.telegram_sent) for e in live_events] == [
            ("CASE_1_SUPER_REVERSE", True, True),
            ("CASE_6_CLOSE_BREAK", True, True),
            ("CASE_5_POST_BREAK", False, False),
        ]

        # Run historical scan on identical data and assert full event parity
        dataset_svc = Bt7hDatasetService(
            settings, parquet_store=parquet_hist, sqlite_store=hist_db, clock=lambda: now_ts
        )
        await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=True,
            start_ts=bars_135m[idx_rev].time,
            end_ts=bars_135m[idx_c5].time + 1,
        )
        hist_events = await hist_db.list_bt7h_signal_events(contract_id=cid)
        assert [
            (e.event_id, e.case_type, e.zone_id, e.bar_135m_time_utc) for e in hist_events
        ] == [
            (e.event_id, e.case_type, e.zone_id, e.bar_135m_time_utc) for e in live_events
        ]
        # Verify break quality_flags parity with exact literal values
        expected_break_flags = [
            ("CASE_6_CLOSE_BREAK", "same_405m_close", "SHORT"),
            ("CASE_5_POST_BREAK", "prev_405m_close", "SHORT"),
        ]
        for (expected_case, expected_timing, expected_dir), live_ev, hist_ev in zip(
            expected_break_flags, live_events[1:], hist_events[1:], strict=True
        ):
            assert live_ev.case_type == expected_case
            assert hist_ev.case_type == expected_case
            lf = json.loads(live_ev.quality_flags_json)
            hf = json.loads(hist_ev.quality_flags_json)
            assert lf["break_invalidation_timing"] == expected_timing
            assert hf["break_invalidation_timing"] == expected_timing
            assert lf["signal_direction"] == expected_dir
            assert hf["signal_direction"] == expected_dir
    finally:
        await tg_http.aclose()
        await up_http.aclose()
        live_db.close()
        hist_db.close()


async def test_bt7h_live_alert_and_historical_scan_parity_for_high_zone_long_breaks(
    tmp_path: Path,
) -> None:
    """Contract: On a BT_7H_HIGH zone, live AlertService and historical Bt7hDatasetService
    detect identical REVERSE (SHORT) + CASE_6_CLOSE_BREAK (LONG) + CASE_5_POST_BREAK (LONG)
    events, enqueue alert_outbox with direction='LONG' for BREAK, format '(405m INVALIDATED)',
    and score historical +1/+3/+6 MFE/MAE using LONG polarity.

    Defect caught: Asymmetric HIGH-zone break direction ('SHORT' instead of 'LONG'), broken
    LONG MFE/MAE excursion scoring, or live/historical parity divergence on HIGH breakouts.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    cid = "CON.F.US.MES.H25"
    bars_405m = _closed_series(start_ts=t0, tf="405m", count=7, base_price=5990.0)
    # 0: Green [6000 -> 6010] (mid_body 6005)
    # 1: Red [6015 -> 5995] -> confirms BT_7H_HIGH [5995, 6015] mid=6005
    # 2: Red [6002 -> 5992] (holds below 6005; gives REVERSE opportunity on 135m)
    # 3 (short 14:15-17:00 ET): Green [5998 -> 6012] -> closes > 6005, invalidates HIGH at 17:00 ET!
    # 4 (18:00 ET post-break): Green [6012 -> 6020]
    # 5..6: Green [6020 -> 6025], [6025 -> 6028]
    bars_405m[0] = _bar(bars_405m[0].time, 6000.0, 6012.0, 5998.0, 6010.0)
    bars_405m[1] = _bar(bars_405m[1].time, 6015.0, 6016.0, 5994.0, 5995.0)
    bars_405m[2] = _bar(bars_405m[2].time, 6002.0, 6004.0, 5990.0, 5992.0)
    bars_405m[3] = _bar(bars_405m[3].time, 5998.0, 6013.0, 5997.0, 6012.0)
    bars_405m[4] = _bar(bars_405m[4].time, 6012.0, 6022.0, 6010.0, 6020.0)
    bars_405m[5] = _bar(bars_405m[5].time, 6020.0, 6026.0, 6018.0, 6025.0)
    bars_405m[6] = _bar(bars_405m[6].time, 6025.0, 6030.0, 6024.0, 6028.0)

    _, b1_end = bucket_bounds(bars_405m[1].time, "405m", root_symbol="MES")
    _, b3_end = bucket_bounds(bars_405m[3].time, "405m", root_symbol="MES")
    assert b3_end == _et_ts(2025, 1, 14, 17, 0)

    bars_135m = _closed_series(start_ts=t0, tf="135m", count=24, base_price=5992.0)
    bars_45m = _closed_series(start_ts=t0, tf="45m", count=72, base_price=5992.0)
    bars_15m = _closed_series(start_ts=t0, tf="15m", count=216, base_price=5992.0)
    for i in range(len(bars_135m)):
        bars_135m[i] = _bar(bars_135m[i].time, 5991.0, 5994.0, 5989.0, 5992.0)

    idx_rev = next(i for i, b in enumerate(bars_135m) if b.time == b1_end)
    idx_c6 = next(
        i
        for i, b in enumerate(bars_135m)
        if bucket_bounds(b.time, "135m", root_symbol="MES")[1] == b3_end
    )
    idx_c5 = idx_c6 + 1
    assert bars_135m[idx_c5].time == _et_ts(2025, 1, 14, 18, 0)

    # 1) REVERSE CASE_1 on idx_rev: open 6003 < 6005, high 6008 >= 6005, close 5998 < open
    bars_135m[idx_rev] = _bar(bars_135m[idx_rev].time, 6003.0, 6008.0, 5997.0, 5998.0)
    # 2) prev before CLOSE_BREAK closes > 6005
    bars_135m[idx_c6 - 1] = _bar(bars_135m[idx_c6 - 1].time, 6002.0, 6014.0, 6001.0, 6013.0)
    # 3) CLOSE_BREAK (#2 on short 14:15-17:00 ET bar):
    #    open 6014 >= 6005, close 6009 < open & > 6005, low 6008 <= top (6015)
    bars_135m[idx_c6] = _bar(bars_135m[idx_c6].time, 6014.0, 6015.0, 6008.0, 6009.0)
    # 4) POST_BREAK (#1 at 18:00 ET across break): open 6010 >= 6005, close 6005 < open & >= 6005,
    #    low 6005 <= top (6015)
    bars_135m[idx_c5] = _bar(bars_135m[idx_c5].time, 6010.0, 6011.0, 6005.0, 6005.0)
    # 5) Future bars after idx_c5 with asymmetric upside vs downside to verify LONG MFE/MAE polarity
    bars_135m[idx_c5 + 1] = _bar(bars_135m[idx_c5 + 1].time, 6006.0, 6015.0, 6003.0, 6014.0)
    bars_135m[idx_c5 + 2] = _bar(bars_135m[idx_c5 + 2].time, 6014.0, 6020.0, 6012.0, 6018.0)
    bars_135m[idx_c5 + 3] = _bar(bars_135m[idx_c5 + 3].time, 6018.0, 6024.0, 6016.0, 6022.0)

    now_ts = bars_135m[-1].time + 9000
    live_db = SqliteStore(tmp_path / "live_high.db")
    hist_db = SqliteStore(tmp_path / "hist_high.db")
    live_db.initialize()
    hist_db.initialize()
    sent_messages: list[str] = []

    def tg_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sendMessage"):
            body = json.loads(request.content.decode("utf-8"))
            sent_messages.append(str(body["text"]))
            return httpx.Response(
                200, json={"ok": True, "result": {"message_id": len(sent_messages)}}
            )
        return httpx.Response(404)

    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
    try:
        parquet_live = ParquetStore(tmp_path / "pq_live_high", sqlite_store=live_db)
        parquet_hist = ParquetStore(tmp_path / "pq_hist_high", sqlite_store=hist_db)
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_live.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, tf), seq, root_symbol="MES", now_utc=now_ts
            )
            await parquet_hist.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, tf), seq, root_symbol="MES", now_utc=now_ts
            )

        settings = Settings(
            app_password_hash=TEST_PASSWORD_HASH,
            data_dir=tmp_path,
            telegram_bot_token="bot-token-redacted",
            telegram_chat_id="12345",
            alert_ttl_seconds=3600,
        )
        auth = TopstepAuthService(settings, up_http)
        engine = AlertEngine(scanner_enabled=True)
        tg_client = TelegramClient(settings, tg_http)
        alert_svc = AlertService(
            settings,
            engine,
            live_db,
            tg_client,
            auth,
            parquet_store=parquet_live,
            clock=lambda: bars_135m[idx_c5].time + 8_100,
        )

        for bar in (bars_135m[idx_rev], bars_135m[idx_c6], bars_135m[idx_c5]):
            await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bar, root_symbol="MES"),
                tag=None,
            )

        delivery_stats = await alert_svc.process_once()
        assert delivery_stats.delivered == 2
        assert len(sent_messages) == 2
        assert "CASE_1_SUPER_REVERSE" in sent_messages[0]
        assert "CASE_6_CLOSE_BREAK · LONG (405m INVALIDATED)" in sent_messages[1]

        outbox_rows = await live_db.list_outbox_alerts()
        assert len(outbox_rows) == 2
        rev_outbox = next(r for r in outbox_rows if not r.strategy_version.endswith(":break"))
        brk_outbox = next(r for r in outbox_rows if r.strategy_version.endswith(":break"))
        assert rev_outbox.direction == "SHORT"
        assert brk_outbox.direction == "LONG"

        live_events = await live_db.list_bt7h_signal_events(contract_id=cid)
        assert [(e.case_type, e.is_first_in_zone, e.telegram_sent) for e in live_events] == [
            ("CASE_1_SUPER_REVERSE", True, True),
            ("CASE_6_CLOSE_BREAK", True, True),
            ("CASE_5_POST_BREAK", False, False),
        ]

        dataset_svc = Bt7hDatasetService(
            settings, parquet_store=parquet_hist, sqlite_store=hist_db, clock=lambda: now_ts
        )
        await dataset_svc.scan_historical(
            contract_id=cid,
            live_mode=True,
            start_ts=bars_135m[idx_rev].time,
            end_ts=bars_135m[idx_c5].time + 1,
        )
        hist_events = await hist_db.list_bt7h_signal_events(contract_id=cid)
        assert [
            (e.event_id, e.case_type, e.zone_id, e.bar_135m_time_utc) for e in hist_events
        ] == [
            (e.event_id, e.case_type, e.zone_id, e.bar_135m_time_utc) for e in live_events
        ]

        expected_break_flags = [
            ("CASE_6_CLOSE_BREAK", "same_405m_close", "LONG"),
            ("CASE_5_POST_BREAK", "prev_405m_close", "LONG"),
        ]
        for (expected_case, expected_timing, expected_dir), live_ev, hist_ev in zip(
            expected_break_flags, live_events[1:], hist_events[1:], strict=True
        ):
            assert live_ev.case_type == expected_case
            assert hist_ev.case_type == expected_case
            lf = json.loads(live_ev.quality_flags_json)
            hf = json.loads(hist_ev.quality_flags_json)
            assert lf["break_invalidation_timing"] == expected_timing
            assert hf["break_invalidation_timing"] == expected_timing
            assert lf["signal_direction"] == expected_dir
            assert hf["signal_direction"] == expected_dir

        # Independent LONG MFE/MAE verification (tick_size = 0.25):
        # CASE_6 (entry=6009.0), +1 bar = idx_c5 [low=6005.0, high=6011.0]:
        # LONG MFE = (6011 - 6009)/0.25 = 8.0, MAE = (6009 - 6005)/0.25 = 16.0.
        hist_c6 = hist_events[1]
        assert hist_c6.mfe_1bar_ticks == pytest.approx(8.0)
        assert hist_c6.mae_1bar_ticks == pytest.approx(16.0)
        assert hist_c6.mfe_3bar_ticks == pytest.approx((6020.0 - 6009.0) / 0.25)
        assert hist_c6.mae_3bar_ticks == pytest.approx((6009.0 - 6003.0) / 0.25)

        # CASE_5 (entry=6005.0), +1 bar = idx_c5+1 [low=6003.0, high=6015.0]:
        # LONG MFE = (6015 - 6005)/0.25 = 40.0, MAE = (6005 - 6003)/0.25 = 8.0.
        hist_c5 = hist_events[2]
        assert hist_c5.mfe_1bar_ticks == pytest.approx(40.0)
        assert hist_c5.mae_1bar_ticks == pytest.approx(8.0)
        assert hist_c5.mfe_3bar_ticks == pytest.approx((6024.0 - 6005.0) / 0.25)
        assert hist_c5.mae_3bar_ticks == pytest.approx((6005.0 - 6003.0) / 0.25)
    finally:
        await tg_http.aclose()
        await up_http.aclose()
        live_db.close()
        hist_db.close()
