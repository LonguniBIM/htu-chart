"""Value-first unit tests for pure 135m BT_7H Case 1-4 signals, 4-TF snapshots, and formatting."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zone_id
from app.engine.bt7h_signals import (
    BT7H_SESSION_BUCKET_VERSION,
    BT7HCaseType,
    build_mtf_feature_snapshot,
    classify_bt7h_135m_case,
    classify_ny_research_session_bucket,
    compute_bt7h_event_id,
    format_bt7h_telegram_message,
)
from app.engine.indicators import step_trend_magic
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds, first_bucket_open_at_or_after

NY_TZ = ZoneInfo("America/New_York")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


def _bar(
    ts: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    volume: float = 100.0,
    *,
    is_closed: bool = True,
) -> OHLCVBar:
    return OHLCVBar(
        time=ts,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
        is_closed=is_closed,
    )


def _sample_zone(kind: str, mid: float = 6000.0) -> BT7HZone:
    b1 = _et_ts(2026, 11, 9, 18, 0)
    b2 = _et_ts(2026, 11, 10, 0, 45)
    _, act_close = bucket_bounds(b2, "405m", root_symbol="MES")
    zone_kind = "LOW" if kind == "LOW" else "HIGH"
    return BT7HZone(
        zone_id=compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version=BT7H_CALCULATION_VERSION,
            kind=zone_kind,
            bar1_time_utc=b1,
            bar2_time_utc=b2,
        ),
        kind=zone_kind,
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


def _closed_series(
    *,
    start_ts: int,
    tf: str,
    count: int,
    base_price: float = 6000.0,
    root_symbol: str = "MES",
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    cur = first_bucket_open_at_or_after(start_ts, tf)
    for idx in range(count):
        _, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        # Oscillate strongly around base_price so CCI crosses 0 and triggers TM flips.
        phase = idx % 14
        offset = (phase - 6) * 1.5
        o = base_price + offset
        c = o + (2.0 if phase >= 6 else -2.0)
        h = max(o, c) + 1.25
        low_p = min(o, c) - 1.25
        bars.append(_bar(cur, o, h, low_p, c, volume=100.0 + idx * 5.0))
        cur = b_end
    return bars


@pytest.mark.parametrize(
    ("zone_kind", "prev_ohlc", "curr_ohlc", "expected"),
    [
        # BT_7H_LOW Cases 1-4 + boundaries
        ("LOW", (6005, 6006, 6001, 6002), (5999, 6004, 5998, 6003), "CASE_1_SUPER_REVERSE"),
        # LOW Case 1 boundary: low == mid, close > mid, close > open
        ("LOW", (6005, 6006, 6001, 6002), (6001, 6004, 6000, 6002), "CASE_1_SUPER_REVERSE"),
        # LOW Case 1 takes priority over Case 3 when prev.close < mid also holds
        ("LOW", (6001, 6002, 5997, 5998), (5999, 6004, 5998, 6003), "CASE_1_SUPER_REVERSE"),
        # LOW Case 2: low <= mid, close > mid, bearish body
        ("LOW", (6005, 6006, 6001, 6002), (6004, 6005, 5999, 6001), "CASE_2_STRONG_REVERSE"),
        # LOW Case 2 boundary: doji (close == open > mid, low == mid) + priority over Case 3
        ("LOW", (6001, 6002, 5997, 5998), (6002, 6004, 6000, 6002), "CASE_2_STRONG_REVERSE"),
        # LOW Case 3: prev.close < mid, curr.low > mid, curr.close > mid
        ("LOW", (6000, 6001, 5995, 5996), (6001, 6005, 6000.25, 6004), "CASE_3_MEDIUM_REVERSE"),
        # LOW Case 4: prev.close < mid, curr bullish, curr.close < mid
        ("LOW", (6000, 6001, 5995, 5996), (5996, 5999.5, 5995.5, 5999), "CASE_4_WEAK_REVERSE"),
        # LOW Case 4 boundary: prev.close < mid, curr bullish, curr.close == mid
        ("LOW", (6000, 6001, 5995, 5996), (5997, 6000.5, 5996.5, 6000), "CASE_4_WEAK_REVERSE"),
        # LOW non-match: prev.close == mid (not < mid), curr.low > mid
        ("LOW", (5998, 6001, 5997, 6000), (6001, 6004, 6000.5, 6003), None),
        # LOW non-match: prev.close < mid, curr bearish with close <= mid
        ("LOW", (6000, 6001, 5995, 5996), (5999, 6000, 5994, 5995), None),
        # BT_7H_HIGH Cases 1-4 + boundaries (symmetric mirror)
        ("HIGH", (5995, 5999, 5994, 5998), (6001, 6002, 5996, 5997), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 1 boundary: high == mid, close < mid, close < open
        ("HIGH", (5995, 5999, 5994, 5998), (5999, 6000, 5996, 5998), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 1 priority over Case 3
        ("HIGH", (5999, 6003, 5998, 6002), (6001, 6002, 5996, 5997), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 2: high >= mid, close < mid, bullish body
        ("HIGH", (5995, 5999, 5994, 5998), (5996, 6001, 5995, 5999), "CASE_2_STRONG_REVERSE"),
        # HIGH Case 2 boundary: doji (close == open < mid, high == mid) + priority over Case 3
        ("HIGH", (5999, 6003, 5998, 6002), (5998, 6000, 5996, 5998), "CASE_2_STRONG_REVERSE"),
        # HIGH Case 3: prev.close > mid, curr.high < mid, curr.close < mid
        ("HIGH", (6000, 6005, 5999, 6004), (5999, 5999.75, 5995, 5996), "CASE_3_MEDIUM_REVERSE"),
        # HIGH Case 4: prev.close > mid, curr bearish, curr.close > mid
        ("HIGH", (6000, 6005, 5999, 6004), (6004, 6004.5, 6000.5, 6001), "CASE_4_WEAK_REVERSE"),
        # HIGH Case 4 boundary: prev.close > mid, curr bearish, curr.close == mid
        ("HIGH", (6000, 6005, 5999, 6004), (6003, 6003.5, 5999.5, 6000), "CASE_4_WEAK_REVERSE"),
        # HIGH non-match: prev.close == mid (not > mid), curr.high < mid
        ("HIGH", (6002, 6003, 5999, 6000), (5999, 5999.5, 5996, 5997), None),
        # HIGH non-match: prev.close > mid, curr bullish with close >= mid
        ("HIGH", (6000, 6005, 5999, 6004), (6001, 6006, 6000, 6005), None),
    ],
)
def test_classify_bt7h_135m_case_matrix_and_boundaries(
    zone_kind: str,
    prev_ohlc: tuple[float, float, float, float],
    curr_ohlc: tuple[float, float, float, float],
    expected: BT7HCaseType | None,
) -> None:
    """Contract: classify_bt7h_135m_case enforces exact Case 1-4 priority and HIGH/LOW symmetry.

    Defect caught: Wrong inequality direction on mid equality, doji handling, or priority inversion.
    """
    zone = _sample_zone(zone_kind, mid=6000.0)
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    prev_bar = _bar(t_prev, *prev_ohlc, is_closed=True)
    curr_bar = _bar(t_curr, *curr_ohlc, is_closed=True)
    assert classify_bt7h_135m_case(zone, prev_bar, curr_bar) == expected


def test_classify_bt7h_135m_case_rejects_unclosed_bars() -> None:
    """Contract: Provisional (is_closed=False) 135m bars never trigger Case 1-4 signals.

    Defect caught: Emitting intrabar signals before the 135m candle closes.
    """
    zone = _sample_zone("LOW", mid=6000.0)
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    closed_prev = _bar(t_prev, 6005, 6006, 6001, 6002, is_closed=True)
    open_curr = _bar(t_curr, 5999, 6004, 5998, 6003, is_closed=False)
    open_prev = _bar(t_prev, 6005, 6006, 6001, 6002, is_closed=False)
    closed_curr = _bar(t_curr, 5999, 6004, 5998, 6003, is_closed=True)
    assert classify_bt7h_135m_case(zone, closed_prev, open_curr) is None
    assert classify_bt7h_135m_case(zone, open_prev, closed_curr) is None


def test_ny_research_session_buckets_and_event_id_determinism() -> None:
    """Contract: D-03 session buckets use half-open NY intervals and D-01 event_id is deterministic.

    Defect caught: Off-by-one misclassification at 00:00/09:30/16:00/18:00 ET or unstable IDs.
    """
    assert BT7H_SESSION_BUCKET_VERSION == "ny_research_v1"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 10, 18, 0, 0)) == "ASIA"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 10, 23, 59, 59)) == "ASIA"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 0, 0, 0)) == "LONDON"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 9, 29, 59)) == "LONDON"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 9, 30, 0)) == "NY_RTH"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 15, 59, 59)) == "NY_RTH"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 16, 0, 0)) == "NY_PM"
    assert classify_ny_research_session_bucket(_et_ts(2026, 11, 11, 17, 59, 59)) == "NY_PM"

    z = _sample_zone("LOW", mid=6000.0)
    id1 = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=z.zone_id,
        bar_135m_time_utc=1_762_800_000,
    )
    id2 = compute_bt7h_event_id(
        provider="TOPSTEPX",
        live_mode=True,
        contract_id="con.f.us.mes.z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=z.zone_id,
        bar_135m_time_utc=1_762_800_000,
    )
    id_sim = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=z.zone_id,
        bar_135m_time_utc=1_762_800_000,
    )
    assert id1.startswith("bt7h-evt-")
    assert len(id1) == len("bt7h-evt-") + 16
    assert id1 == id2
    assert id1 != id_sim


def test_build_mtf_feature_snapshot_zero_lookahead_and_missing_tf_graceful() -> None:
    """Contract: Snapshot computes 4-TF TM/Volume strictly <= trigger_close_utc without crashing.

    Defect caught: Post-trigger bar look-ahead leakage or crashes when 15m/45m bars are missing.
    """
    start = _et_ts(2026, 11, 2, 18, 0)
    bars_135m = _closed_series(start_ts=start, tf="135m", count=70, base_price=6000.0)
    prev_135m = bars_135m[-2]
    curr_135m = bars_135m[-1]
    _, trigger_close_utc = bucket_bounds(curr_135m.time, "135m", root_symbol="MES")

    bars_405m = _closed_series(start_ts=start, tf="405m", count=30, base_price=6000.0)
    bars_45m = _closed_series(start_ts=start, tf="45m", count=220, base_price=6000.0)
    bars_15m = _closed_series(start_ts=start, tf="15m", count=650, base_price=6000.0)

    # Filter causal slices independently and append future/unclosed bars after trigger_close_utc.
    causal_405m = [
        b
        for b in bars_405m
        if bucket_bounds(b.time, "405m", root_symbol="MES")[1] <= trigger_close_utc
    ]
    causal_45m = [
        b
        for b in bars_45m
        if bucket_bounds(b.time, "45m", root_symbol="MES")[1] <= trigger_close_utc
    ]
    causal_15m = [
        b
        for b in bars_15m
        if bucket_bounds(b.time, "15m", root_symbol="MES")[1] <= trigger_close_utc
    ]
    future_15m = [
        b
        for b in bars_15m
        if bucket_bounds(b.time, "15m", root_symbol="MES")[1] > trigger_close_utc
    ]
    assert len(causal_405m) >= 20
    assert len(causal_15m) >= 20

    zone = _sample_zone("LOW", mid=6000.0)
    clean_snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": causal_15m,
            "45m": causal_45m,
            "135m": bars_135m,
            "405m": causal_405m,
        },
        zone=zone,
        prev_135m=prev_135m,
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        tick_size=0.25,
        root_symbol="MES",
    )

    # Inject post-trigger bars and unclosed bars: snapshot must remain identical.
    future_405m = _bar(
        trigger_close_utc, 6100.0, 6200.0, 6090.0, 6190.0, volume=99999.0, is_closed=True
    )
    open_135m = _bar(
        trigger_close_utc, 6000.0, 6300.0, 5990.0, 6250.0, volume=88888.0, is_closed=False
    )
    polluted_snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": [*causal_15m, *future_15m, open_135m],
            "45m": [*causal_45m, future_405m],
            "135m": [*bars_135m, open_135m],
            "405m": [*causal_405m, future_405m],
        },
        zone=zone,
        prev_135m=prev_135m,
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert polluted_snap == clean_snap

    # Cross-check 135m Trend Magic against direct step_trend_magic reference loop.
    tm_state = None
    expected_pt = None
    for b in bars_135m:
        tm_state, pt = step_trend_magic(tm_state, b)
        if pt is not None:
            expected_pt = pt
    assert expected_pt is not None
    tm135 = clean_snap.by_timeframe["135m"]
    assert tm135.tm_value == pytest.approx(expected_pt.value)
    assert tm135.tm_dir == ("BULL" if expected_pt.is_bull else "BEAR")
    assert tm135.cci_20 == pytest.approx(expected_pt.cci)
    assert tm135.atr_5 == pytest.approx(expected_pt.atr)
    assert tm135.tm_dist_ticks == pytest.approx((curr_135m.close - expected_pt.value) / 0.25)
    assert tm135.source_bar_close_utc == trigger_close_utc
    assert tm135.vol_sma20 == pytest.approx(sum(b.volume for b in bars_135m[-20:]) / 20.0)

    # Missing 15m + short (<20) 45m warmup must degrade gracefully to None + quality flags.
    sparse_snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": [],
            "45m": causal_45m[-5:],
            "135m": bars_135m,
            "405m": causal_405m,
        },
        zone=zone,
        prev_135m=prev_135m,
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert sparse_snap.by_timeframe["15m"].tm_value is None
    assert sparse_snap.by_timeframe["15m"].vol_sma20 is None
    assert sparse_snap.quality_flags["missing_15m_bars"] is True
    assert sparse_snap.by_timeframe["45m"].tm_value is None
    assert sparse_snap.by_timeframe["45m"].vol_sma20 is None
    assert sparse_snap.by_timeframe["45m"].atr_5 is not None
    assert sparse_snap.quality_flags["warmup_45m_tm"] is True
    assert sparse_snap.quality_flags["warmup_45m_vol_sma20"] is True

    # Telegram formatter includes required fields & 4-TF Trend Magic summary.
    event_id = compute_bt7h_event_id(
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        zone_id=zone.zone_id,
        bar_135m_time_utc=curr_135m.time,
    )
    msg = format_bt7h_telegram_message(
        event_id=event_id,
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=clean_snap,
    )
    for token in (
        "[LIVE]",
        "MES (CON.F.US.MES.Z26)",
        "BT_7H_LOW",
        "Case 1",
        "CASE_1_SUPER_REVERSE",
        "6000",
        "15m:",
        "45m:",
        "135m:",
        "405m:",
        "ICT (UTC+7)",
        event_id,
    ):
        assert token in msg
