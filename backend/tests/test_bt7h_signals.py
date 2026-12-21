"""Value-first unit tests for pure 135m BT_7H Case 1-4 signals, 4-TF snapshots, and formatting."""

from __future__ import annotations

import itertools
from datetime import datetime
from typing import Any, Literal, cast
from zoneinfo import ZoneInfo

import pytest

from app.engine.alert_engine import format_vn_timestamp
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zone_id
from app.engine.bt7h_signals import (
    BT7H_MTF_TIMEFRAMES,
    BT7H_SESSION_BUCKET_VERSION,
    BT7HCaseType,
    BT7HMtfSnapshot,
    BT7HTfSnapshot,
    _matching_bt7h_135m_cases,
    bt7h_claim_group_for_case,
    bt7h_direction_for_case,
    build_mtf_feature_snapshot,
    classify_bt7h_135m_break_case,
    classify_bt7h_135m_case,
    classify_ny_research_session_bucket,
    compute_bt7h_event_id,
    format_bt7h_telegram_message,
    format_bt7h_test_telegram_message,
    format_ny_timestamp,
)
from app.engine.indicators import TrendMagic405mAgeCertainty, evaluate_trend_magic_405m_gate
from app.engine.instruments import INSTRUMENTS, InstrumentSpec, infer_asset_class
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
        ("LOW", (6005, 6006, 6001, 6002), (6001, 6004, 5998, 6003), "CASE_1_SUPER_REVERSE"),
        # LOW Case 1 boundary: low == mid, open > mid, close > open > mid
        ("LOW", (6005, 6006, 6001, 6002), (6001, 6004, 6000, 6002), "CASE_1_SUPER_REVERSE"),
        # LOW Case 1 boundary: open == mid with prev.close >= mid, low <= mid, close > open
        ("LOW", (6005, 6006, 6000, 6000), (6000, 6004, 5999, 6002), "CASE_1_SUPER_REVERSE"),
        # LOW Case 1 takes priority over prev.close < mid when gap-up open > mid sweeps mid
        ("LOW", (6001, 6002, 5997, 5998), (6001, 6004, 5998, 6003), "CASE_1_SUPER_REVERSE"),
        # LOW Case 2: open > mid, low <= mid, close > mid, bearish body
        ("LOW", (6005, 6006, 6001, 6002), (6004, 6005, 5999, 6001), "CASE_2_STRONG_REVERSE"),
        # LOW Case 2 boundary: doji (close == open > mid, low == mid) + prev.close < mid
        ("LOW", (6001, 6002, 5997, 5998), (6002, 6004, 6000, 6002), "CASE_2_STRONG_REVERSE"),
        # LOW Case 3: prev.close < mid, curr.low > mid, curr.close > mid
        ("LOW", (6000, 6001, 5995, 5996), (6001, 6005, 6000.25, 6004), "CASE_3_MEDIUM_REVERSE"),
        # LOW Case 3 non-gap reclaim: open < mid (even if low <= mid), close > mid
        ("LOW", (6001, 6002, 5997, 5998), (5999, 6004, 5998, 6003), "CASE_3_MEDIUM_REVERSE"),
        # LOW Case 3 gap-down reclaim: prev.close >= mid, open < mid, close > mid
        ("LOW", (6005, 6006, 6001, 6002), (5999, 6004, 5998, 6003), "CASE_3_MEDIUM_REVERSE"),
        # LOW Case 3 boundary: open == mid and prev.close < mid, close > mid
        ("LOW", (6001, 6002, 5997, 5998), (6000, 6004, 5999, 6003), "CASE_3_MEDIUM_REVERSE"),
        # LOW Case 4: prev.close < mid, curr.open <= mid, curr bullish, curr.close < mid
        ("LOW", (6000, 6001, 5995, 5996), (5996, 5999.5, 5995.5, 5999), "CASE_4_WEAK_REVERSE"),
        # LOW Case 4 boundary: prev.close < mid, curr.open < mid, curr bullish, curr.close == mid
        ("LOW", (6000, 6001, 5995, 5996), (5997, 6000.5, 5996.5, 6000), "CASE_4_WEAK_REVERSE"),
        # LOW non-match: prev.close == mid (not < mid), curr.low > mid
        ("LOW", (5998, 6001, 5997, 6000), (6001, 6004, 6000.5, 6003), None),
        # LOW Case 4 (v3 colorless/no-proximity): prev.close < mid, curr.close <= mid on FUT
        ("LOW", (6000, 6001, 5995, 5996), (5999, 6000, 5994, 5995), "CASE_4_WEAK_REVERSE"),
        # BT_7H_HIGH Cases 1-4 + boundaries (symmetric mirror)
        ("HIGH", (5995, 5999, 5994, 5998), (5999, 6002, 5996, 5997), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 1 boundary: high == mid, open < mid, close < open < mid
        ("HIGH", (5995, 5999, 5994, 5998), (5999, 6000, 5996, 5998), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 1 boundary: open == mid with prev.close <= mid, high >= mid, close < open
        ("HIGH", (5995, 6000, 5994, 6000), (6000, 6001, 5996, 5998), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 1 takes priority over prev.close > mid when gap-down open < mid sweeps mid
        ("HIGH", (5999, 6003, 5998, 6002), (5999, 6002, 5996, 5997), "CASE_1_SUPER_REVERSE"),
        # HIGH Case 2: open < mid, high >= mid, close < mid, bullish body
        ("HIGH", (5995, 5999, 5994, 5998), (5996, 6001, 5995, 5999), "CASE_2_STRONG_REVERSE"),
        # HIGH Case 2 boundary: doji (close == open < mid, high == mid) + prev.close > mid
        ("HIGH", (5999, 6003, 5998, 6002), (5998, 6000, 5996, 5998), "CASE_2_STRONG_REVERSE"),
        # HIGH Case 3: prev.close > mid, curr.high < mid, curr.close < mid
        ("HIGH", (6000, 6005, 5999, 6004), (5999, 5999.75, 5995, 5996), "CASE_3_MEDIUM_REVERSE"),
        # HIGH Case 3 non-gap reclaim: open > mid (even if high >= mid), close < mid
        ("HIGH", (5999, 6003, 5998, 6002), (6001, 6002, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
        # HIGH Case 3 gap-up reclaim: prev.close <= mid, open > mid, close < mid
        ("HIGH", (5995, 5999, 5994, 5998), (6001, 6002, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
        # HIGH Case 3 boundary: open == mid and prev.close > mid, close < mid
        ("HIGH", (5999, 6003, 5998, 6002), (6000, 6001, 5996, 5997), "CASE_3_MEDIUM_REVERSE"),
        # HIGH Case 4: prev.close > mid, curr.open >= mid, curr bearish, curr.close > mid
        ("HIGH", (6000, 6005, 5999, 6004), (6004, 6004.5, 6000.5, 6001), "CASE_4_WEAK_REVERSE"),
        # HIGH Case 4 boundary: prev.close > mid, curr.open > mid, curr bearish, curr.close == mid
        ("HIGH", (6000, 6005, 5999, 6004), (6003, 6003.5, 5999.5, 6000), "CASE_4_WEAK_REVERSE"),
        # HIGH non-match: prev.close == mid (not > mid), curr.high < mid
        ("HIGH", (6002, 6003, 5999, 6000), (5999, 5999.5, 5996, 5997), None),
        # HIGH Case 4 (v3 colorless/no-proximity): prev.close > mid, curr.close >= mid on FUT
        ("HIGH", (6000, 6005, 5999, 6004), (6001, 6006, 6000, 6005), "CASE_4_WEAK_REVERSE"),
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


def _assert_low_regime_invariants(
    result: BT7HCaseType | None,
    *,
    mid: float,
    prev_close: float,
    curr_open: float,
    curr_low: float,
    curr_close: float,
) -> None:
    if result == "CASE_1_SUPER_REVERSE":
        assert curr_close > mid
        assert curr_close > curr_open
        assert curr_low <= mid
        assert curr_open >= mid
        if curr_open == mid:
            assert prev_close >= mid
    elif result == "CASE_2_STRONG_REVERSE":
        assert curr_close > mid
        assert curr_close <= curr_open
        assert curr_low <= mid
        assert curr_open >= mid
        if curr_open == mid:
            assert prev_close >= mid
    elif result == "CASE_3_MEDIUM_REVERSE":
        assert curr_close > mid
        assert prev_close < mid or curr_open < mid
        if curr_open > mid:
            assert curr_low > mid
    elif result == "CASE_4_WEAK_REVERSE":
        assert prev_close < mid
        assert curr_close <= mid
    else:
        assert result is None
        if curr_close > mid:
            assert prev_close >= mid and curr_open >= mid and curr_low > mid
        else:
            assert prev_close >= mid


def _assert_high_regime_invariants(
    result: BT7HCaseType | None,
    *,
    mid: float,
    prev_close: float,
    curr_open: float,
    curr_high: float,
    curr_close: float,
) -> None:
    if result == "CASE_1_SUPER_REVERSE":
        assert curr_close < mid
        assert curr_close < curr_open
        assert curr_high >= mid
        assert curr_open <= mid
        if curr_open == mid:
            assert prev_close <= mid
    elif result == "CASE_2_STRONG_REVERSE":
        assert curr_close < mid
        assert curr_close >= curr_open
        assert curr_high >= mid
        assert curr_open <= mid
        if curr_open == mid:
            assert prev_close <= mid
    elif result == "CASE_3_MEDIUM_REVERSE":
        assert curr_close < mid
        assert prev_close > mid or curr_open > mid
        if curr_open < mid:
            assert curr_high < mid
    elif result == "CASE_4_WEAK_REVERSE":
        assert prev_close > mid
        assert curr_close >= mid
    else:
        assert result is None
        if curr_close < mid:
            assert prev_close <= mid and curr_open <= mid and curr_high < mid
        else:
            assert prev_close <= mid


def test_classify_bt7h_135m_case_exhaustive_disjointness_reachability_and_symmetry() -> None:
    """Contract: Across the 525-bar Cartesian grid around mid (including == mid and doji),
    _matching_bt7h_135m_cases returns <= 1 match per bar, classify_bt7h_135m_case satisfies
    independent OHLC regime invariants for LOW & HIGH, all 4 cases are reachable without gaps,
    and HIGH mirrors LOW cleanly.

    Defect caught: Overlapping case predicates, unreachable cases without gaps, or HIGH/LOW drift.
    """
    mid = 6000.0
    low_zone = _sample_zone("LOW", mid=mid)
    high_zone = _sample_zone("HIGH", mid=mid)
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    grid = (5998.0, 5999.0, 6000.0, 6001.0, 6002.0)

    seen_low_no_gap: set[BT7HCaseType | None] = set()
    seen_high_no_gap: set[BT7HCaseType | None] = set()
    checked = 0

    for prev_close, curr_open, curr_low, curr_high, curr_close in itertools.product(grid, repeat=5):
        if curr_low > min(curr_open, curr_close) or curr_high < max(curr_open, curr_close):
            continue
        checked += 1

        prev_bar = _bar(t_prev, prev_close, prev_close, prev_close, prev_close, is_closed=True)
        curr_bar = _bar(t_curr, curr_open, curr_high, curr_low, curr_close, is_closed=True)
        low_matches = _matching_bt7h_135m_cases(low_zone, prev_bar, curr_bar)
        assert len(low_matches) <= 1
        low_res = classify_bt7h_135m_case(low_zone, prev_bar, curr_bar)
        assert low_res == (low_matches[0] if low_matches else None)
        _assert_low_regime_invariants(
            low_res,
            mid=mid,
            prev_close=prev_close,
            curr_open=curr_open,
            curr_low=curr_low,
            curr_close=curr_close,
        )

        # Exact algebraic reflection symmetry: reflect(x) = 2*mid - x, swap high<->low
        def _reflect(x: float) -> float:
            return 2.0 * mid - x

        r_prev = _reflect(prev_close)
        r_open = _reflect(curr_open)
        r_high = _reflect(curr_low)
        r_low = _reflect(curr_high)
        r_close = _reflect(curr_close)
        r_prev_bar = _bar(t_prev, r_prev, r_prev, r_prev, r_prev, is_closed=True)
        r_curr_bar = _bar(t_curr, r_open, r_high, r_low, r_close, is_closed=True)
        high_matches = _matching_bt7h_135m_cases(high_zone, r_prev_bar, r_curr_bar)
        assert len(high_matches) <= 1
        high_res = classify_bt7h_135m_case(high_zone, r_prev_bar, r_curr_bar)
        assert high_res == (high_matches[0] if high_matches else None)
        _assert_high_regime_invariants(
            high_res,
            mid=mid,
            prev_close=r_prev,
            curr_open=r_open,
            curr_high=r_high,
            curr_close=r_close,
        )
        assert high_res == low_res

        if prev_close == curr_open:
            seen_low_no_gap.add(low_res)
            seen_high_no_gap.add(high_res)

    assert checked == 525
    expected_all = {
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_4_WEAK_REVERSE",
        None,
    }
    assert seen_low_no_gap == expected_all
    assert seen_high_no_gap == expected_all


def test_classify_bt7h_135m_case_fails_closed_on_overlapping_predicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: classify_bt7h_135m_case raises RuntimeError if >1 case predicate matches.

    Defect caught: Silently picking a higher-numbered/lower-numbered case if predicates overlap.
    """
    from app.engine import bt7h_signals

    zone = _sample_zone("LOW", mid=6000.0)
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    prev_bar = _bar(t_prev, 6001, 6002, 6000, 6001, is_closed=True)
    curr_bar = _bar(t_curr, 6001, 6004, 5999, 6003, is_closed=True)

    monkeypatch.setattr(
        bt7h_signals,
        "_matching_bt7h_135m_cases",
        lambda _z, _p, _c, **_kw: ("CASE_1_SUPER_REVERSE", "CASE_3_MEDIUM_REVERSE"),
    )
    with pytest.raises(RuntimeError, match="Overlapping BT_7H Case 1-4 predicates matched"):
        classify_bt7h_135m_case(zone, prev_bar, curr_bar)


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

    # Missing 15m + short (<20) non-stale 45m warmup must degrade gracefully to None + flags.
    sparse_45m_times = [b.time for b in causal_45m[-5:]]
    sparse_45m = [
        _bar(sparse_45m_times[0], 100.0, 101.0, 99.0, 100.0, 10.0),  # TR=2
        _bar(sparse_45m_times[1], 100.0, 102.0, 98.0, 100.0, 10.0),  # TR=4
        _bar(sparse_45m_times[2], 100.0, 102.0, 98.0, 100.0, 10.0),  # TR=4
        _bar(sparse_45m_times[3], 100.0, 103.0, 97.0, 100.0, 10.0),  # TR=6
        _bar(sparse_45m_times[4], 100.0, 102.0, 98.0, 100.0, 10.0),  # TR=4 -> ATR5=4.0
    ]
    sparse_snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": [],
            "45m": sparse_45m,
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
    assert sparse_snap.by_timeframe["45m"].atr_5 == pytest.approx(4.0)
    assert sparse_snap.quality_flags["warmup_45m_tm"] is True
    assert sparse_snap.quality_flags["warmup_45m_vol_sma20"] is True
    assert "stale_45m_bar" not in sparse_snap.quality_flags

    # P1-002: >=20 valid 15m/45m/135m bars missing exact closing bar at trigger_close_utc
    # must NULL all TF telemetry fields and set stale_{tf}_bar=True (and format N/A).
    assert len(causal_15m[:-1]) >= 20
    assert len(causal_45m[:-1]) >= 20
    causal_135m = [
        b
        for b in bars_135m
        if bucket_bounds(b.time, "135m", root_symbol="MES")[1] <= trigger_close_utc
    ]
    assert len(causal_135m[:-1]) >= 20
    stale_snap = build_mtf_feature_snapshot(
        bars_by_tf={
            "15m": causal_15m[:-1],
            "45m": causal_45m[:-1],
            "135m": causal_135m[:-1],
            "405m": causal_405m,
        },
        zone=zone,
        prev_135m=prev_135m,
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        tick_size=0.25,
        root_symbol="MES",
    )
    for stale_tf in ("15m", "45m", "135m"):
        assert stale_snap.quality_flags[f"stale_{stale_tf}_bar"] is True
        tf_s = stale_snap.by_timeframe[stale_tf]
        for field_name in (
            "tm_value",
            "tm_dir",
            "tm_dist_ticks",
            "tm_bars_since_flip",
            "cci_20",
            "atr_5",
            "volume",
            "vol_sma20",
            "vol_ratio",
            "bar_dir",
            "source_bar_close_utc",
        ):
            assert getattr(tf_s, field_name) is None
    assert stale_snap.by_timeframe["405m"].tm_value is not None
    stale_msg = format_bt7h_telegram_message(
        event_id="bt7h-evt-stale-check",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=stale_snap,
    )
    stale_dir = stale_snap.by_timeframe["405m"].tm_dir
    assert stale_dir in ("BULL", "BEAR")
    stale_dir_icon = "🟢" if stale_dir == "BULL" else "🔴"
    stale_lines = stale_msg.splitlines()
    for stale_tf in (" 135m ", "  45m ", "  15m "):
        tf_row = next(line for line in stale_lines if line.startswith(f"{stale_tf}│"))
        assert "│ N/A" in tf_row
        expected_suffix = "│  N/A</pre>" if stale_tf == "  15m " else "│  N/A"
        assert tf_row.endswith(expected_suffix)
    row_405m = next(line for line in stale_lines if line.startswith(" 405m │"))
    assert stale_dir_icon in row_405m
    assert not row_405m.endswith("</pre>")
    assert "N/A" not in row_405m
    stale_tm_start = stale_lines.index("<pre>  TF  │ Level    │  Dir")
    assert [line[:7] for line in stale_lines[stale_tm_start + 2 : stale_tm_start + 6]] == [
        " 405m │",
        " 135m │",
        "  45m │",
        "  15m │",
    ]
    assert "· Case 1" not in stale_msg
    assert "· NY_RTH" not in stale_msg

    # Telegram formatter includes required HTML grid sections & 4-TF Trend Magic summary.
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
    assert "· Case 1" not in msg
    assert "· NY_RTH" not in msg
    for token in (
        "🤖 <b>[LIVE] MES · BT_7H_LOW</b>",
        "🔴 CASE_1_SUPER_REVERSE · <code>CON.F.US.MES.Z26</code>",
        "🎯 <b>ZONE (135m Close:",
        "│ Mid  │ 6000     │",
        "📊 <b>TREND MAGIC (20,5,1)</b>",
        "⏳ <b>TIMEZONE</b>",
        "<pre>",
        "</pre>",
        " 405m │",
        " 135m │",
        "  45m │",
        "  15m │",
        f"NY: {format_ny_timestamp(trigger_close_utc)}",
        f"VN: {format_vn_timestamp(trigger_close_utc)}",
        f"⚠️ <code>{event_id}</code>",
    ):
        assert token in msg


def test_build_mtf_feature_snapshot_hand_derived_metrics_and_wick_symmetry() -> None:
    """Contract: Snapshot matches hand-derived TM flips, ATR5, vol_ratio, and LOW/HIGH wicks.

    Defect caught: Off-by-one TM flip counter, wrong vol_ratio, or asymmetric wick_ratio math.
    """
    start = _et_ts(2026, 11, 2, 18, 0)
    cur = first_bucket_open_at_or_after(start, "135m")
    series: list[OHLCVBar] = []
    for _ in range(19):
        _, b_end = bucket_bounds(cur, "135m", root_symbol="MES")
        series.append(_bar(cur, 100.0, 102.0, 98.0, 100.0, volume=50.0))
        cur = b_end

    # Bar 19 (20th): initial TM point (BULL, up_t=96.0, no flip yet -> tm_bars_since_flip=None)
    _, end_19 = bucket_bounds(cur, "135m", root_symbol="MES")
    series.append(_bar(cur, 100.0, 104.0, 100.0, 102.0, volume=50.0))
    cur = end_19
    low_zone = _sample_zone("LOW", mid=6000.0)
    snap_20 = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=low_zone,
        prev_135m=series[-2],
        curr_135m=series[-1],
        trigger_close_utc=end_19,
        tick_size=0.25,
        root_symbol="MES",
    )
    tm_20 = snap_20.by_timeframe["135m"]
    assert tm_20.tm_dir == "BULL"
    assert tm_20.tm_value == pytest.approx(96.0)
    assert tm_20.atr_5 == pytest.approx(4.0)
    assert tm_20.cci_20 == pytest.approx(2000.0 / 3.0)
    assert tm_20.tm_bars_since_flip is None
    assert tm_20.vol_sma20 == pytest.approx(50.0)
    assert tm_20.vol_ratio == pytest.approx(1.0)
    assert tm_20.bar_dir == "BULL"

    # Bar 20 (21st): CCI flips negative -> BEAR flip (tm_bars_since_flip == 0)
    _, end_20 = bucket_bounds(cur, "135m", root_symbol="MES")
    series.append(_bar(cur, 100.0, 99.0, 95.0, 97.0, volume=100.0))
    cur = end_20
    snap_21 = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=low_zone,
        prev_135m=series[-2],
        curr_135m=series[-1],
        trigger_close_utc=end_20,
        tick_size=0.25,
        root_symbol="MES",
    )
    tm_21 = snap_21.by_timeframe["135m"]
    assert tm_21.tm_dir == "BEAR"
    assert tm_21.tm_value == pytest.approx(96.0)
    assert tm_21.atr_5 == pytest.approx(4.6)
    assert tm_21.cci_20 == pytest.approx(-2000.0 / 3.0)
    assert tm_21.tm_bars_since_flip == 0
    assert tm_21.vol_sma20 == pytest.approx(52.5)
    assert tm_21.vol_ratio == pytest.approx(100.0 / 52.5)
    assert tm_21.bar_dir == "BEAR"

    # Bar 21 (22nd): stays BEAR -> tm_bars_since_flip == 1
    _, end_21 = bucket_bounds(cur, "135m", root_symbol="MES")
    series.append(_bar(cur, 97.0, 98.0, 94.0, 96.0, volume=105.0))
    snap_22 = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=low_zone,
        prev_135m=series[-2],
        curr_135m=series[-1],
        trigger_close_utc=end_21,
        tick_size=0.25,
        root_symbol="MES",
    )
    tm_22 = snap_22.by_timeframe["135m"]
    assert tm_22.tm_bars_since_flip == 1
    assert tm_22.tm_dist_ticks == pytest.approx(0.0)
    assert tm_22.vol_sma20 == pytest.approx(55.25)
    assert tm_22.vol_ratio == pytest.approx(105.0 / 55.25)

    # Distinct LOW vs HIGH rejection wick_ratio, body_ratio, sweep_depth_ticks, and zero-range bar.
    curr_low_trig = _bar(end_21, 5999.0, 6004.0, 5997.0, 6001.0)
    snap_low = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=low_zone,
        prev_135m=series[-1],
        curr_135m=curr_low_trig,
        trigger_close_utc=end_21 + 8100,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert snap_low.zone_width_ticks == pytest.approx(80.0)
    assert snap_low.sweep_depth_ticks == pytest.approx(12.0)
    assert snap_low.wick_ratio == pytest.approx(2.0 / 7.0)
    assert snap_low.body_ratio == pytest.approx(2.0 / 7.0)

    high_zone = _sample_zone("HIGH", mid=6000.0)
    curr_high_trig = _bar(end_21, 6001.0, 6005.0, 5997.0, 5998.0)
    snap_high = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=high_zone,
        prev_135m=series[-1],
        curr_135m=curr_high_trig,
        trigger_close_utc=end_21 + 8100,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert snap_high.sweep_depth_ticks == pytest.approx(20.0)
    assert snap_high.wick_ratio == pytest.approx(0.5)
    assert snap_high.body_ratio == pytest.approx(3.0 / 8.0)

    zero_range = _bar(end_21, 6000.0, 6000.0, 6000.0, 6000.0)
    snap_zero = build_mtf_feature_snapshot(
        bars_by_tf={"135m": series},
        zone=low_zone,
        prev_135m=series[-1],
        curr_135m=zero_range,
        trigger_close_utc=end_21 + 8100,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert snap_zero.wick_ratio == pytest.approx(0.0)
    assert snap_zero.body_ratio == pytest.approx(0.0)


def test_format_bt7h_telegram_message_emojis_and_missing_tfs() -> None:
    """Contract: Telegram formatter renders exact Mẫu 2 HTML grid, icons, escaping, and padding.

    Defect caught: Broken ASCII grid borders, wrong case icons, unescaped HTML, or N/A fallback.
    """
    assert BT7H_MTF_TIMEFRAMES == ("15m", "45m", "135m", "405m")
    trigger_close_utc = _et_ts(2026, 11, 10, 11, 15)
    zone = BT7HZone(
        zone_id="zone-emoji-test",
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
    curr_135m = _bar(trigger_close_utc - 8_100, 7380.0, 7395.0, 7378.0, 7392.75)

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

    mixed_snap = BT7HMtfSnapshot(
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
    msg_mixed = format_bt7h_telegram_message(
        event_id="bt7h-evt-sample-test",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=False,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=mixed_snap,
    )
    expected_lines = [
        "🤖 <b>[LIVE] MES · BT_7H_LOW</b>",
        "🔴 CASE_1_SUPER_REVERSE · <code>CON.F.US.MES.Z26</code>",
        "",
        "🎯 <b>ZONE (135m Close: 7392.75)</b>",
        "<pre>┌──────┬──────────┐",
        "│ Top  │ 7405.25  │",
        "│ Mid  │ 7382.125 │",
        "│ Bot  │ 7359     │",
        "└──────┴──────────┘</pre>",
        "",
        "📊 <b>TREND MAGIC (20,5,1)</b>",
        "<pre>  TF  │ Level    │  Dir",
        "──────┼──────────┼──────",
        " 405m │ 7412.5   │  🔴",
        " 135m │ 7379     │  🟢",
        "  45m │ 7385.25  │  🟢",
        "  15m │ 7388.5   │  🟢</pre>",
        "",
        "⏳ <b>TIMEZONE</b>",
        f"NY: {format_ny_timestamp(trigger_close_utc)}",
        f"VN: {format_vn_timestamp(trigger_close_utc)}",
        "⚠️ <code>bt7h-evt-sample-test</code>",
        "⚪ 405m GATE [FUT]: N/A",
    ]
    assert msg_mixed.splitlines() == expected_lines
    assert "· Case 1" not in msg_mixed
    assert "· NY_RTH" not in msg_mixed

    # All 4 case color icons render deterministically.
    case_icons: tuple[tuple[BT7HCaseType, str], ...] = (
        ("CASE_1_SUPER_REVERSE", "🔴"),
        ("CASE_2_STRONG_REVERSE", "🟠"),
        ("CASE_3_MEDIUM_REVERSE", "🟢"),
        ("CASE_4_WEAK_REVERSE", "🔵"),
    )
    for case_name, expected_icon in case_icons:
        case_msg = format_bt7h_telegram_message(
            event_id="bt7h-evt-case",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=zone,
            case_type=case_name,
            curr_135m=curr_135m,
            trigger_close_utc=trigger_close_utc,
            snapshot=mixed_snap,
        )
        assert f"{expected_icon} {case_name} · <code>CON.F.US.MES.Z26</code>" in case_msg

    missing_lower_snap = BT7HMtfSnapshot(
        by_timeframe={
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
    msg_missing = format_bt7h_telegram_message(
        event_id="bt7h-evt-missing-tfs",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_2_STRONG_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=missing_lower_snap,
    )
    missing_lines = msg_missing.splitlines()
    assert "🟠 CASE_2_STRONG_REVERSE · <code>CON.F.US.MES.Z26</code>" in missing_lines
    missing_tm_idx = missing_lines.index("<pre>  TF  │ Level    │  Dir")
    assert missing_lines[missing_tm_idx + 2 : missing_tm_idx + 6] == [
        " 405m │ 7412.5   │  🔴",
        " 135m │ N/A      │  N/A",
        "  45m │ N/A      │  N/A",
        "  15m │ N/A      │  N/A</pre>",
    ]

    unexpected_dir_snap = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _tf_snap("15m", cast(Literal["BULL", "BEAR"], "FLAT"), 7380.0),
            "45m": _tf_snap("45m", None, 7385.0),
            "135m": _tf_snap("135m", "BULL", None),
            "405m": _tf_snap("405m", "BULL", 7412.5),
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
    msg_fallback = format_bt7h_telegram_message(
        event_id="evt-<tag>&x",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_3_MEDIUM_REVERSE",
        curr_135m=curr_135m,
        trigger_close_utc=trigger_close_utc,
        snapshot=unexpected_dir_snap,
    )
    fallback_lines = msg_fallback.splitlines()
    assert "🟢 CASE_3_MEDIUM_REVERSE · <code>CON.F.US.MES.Z26</code>" in fallback_lines
    fallback_tm_idx = fallback_lines.index("<pre>  TF  │ Level    │  Dir")
    assert fallback_lines[fallback_tm_idx + 2 : fallback_tm_idx + 6] == [
        " 405m │ 7412.5   │  🟢",
        " 135m │ N/A      │  N/A",
        "  45m │ N/A      │  N/A",
        "  15m │ 7380     │  FLAT</pre>",
    ]
    assert "⚠️ <code>evt-&lt;tag&gt;&amp;x</code>" in msg_fallback
    assert "<tag>&x" not in msg_fallback

    # Wide 5+ digit MYM prices expand both tables dynamically while keeping uniform border widths.
    mym_zone = BT7HZone(
        zone_id="zone-mym-wide",
        kind="HIGH",
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MYM.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=trigger_close_utc - 48_600,
        bar2_time_utc=trigger_close_utc - 24_300,
        activated_at_close_utc=trigger_close_utc - 8_100,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=51000.0,
        mid=51192.125,
        top=51384.25,
        status="ACTIVE",
    )
    mym_curr = _bar(trigger_close_utc - 8_100, 51200.0, 51300.0, 51150.0, 51180.5)
    mym_snap = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _tf_snap("15m", "BEAR", 51210.25),
            "45m": _tf_snap("45m", "BEAR", 51250.125),
            "135m": _tf_snap("135m", "BULL", 51100.0),
            "405m": _tf_snap("405m", "BEAR", 51390.5),
        },
        zone_width_ticks=384.25,
        sweep_depth_ticks=15.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )
    msg_mym = format_bt7h_telegram_message(
        event_id="bt7h-evt-mym-wide",
        symbol="MYM",
        contract_id="CON.F.US.MYM.Z26",
        live_mode=True,
        zone=mym_zone,
        case_type="CASE_4_WEAK_REVERSE",
        curr_135m=mym_curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=mym_snap,
    )
    assert "🔵 CASE_4_WEAK_REVERSE · <code>CON.F.US.MYM.Z26</code>" in msg_mym
    pre_blocks = msg_mym.split("<pre>")[1:]
    assert len(pre_blocks) == 2
    zone_box_lines = pre_blocks[0].split("</pre>")[0].splitlines()
    tm_box_lines = pre_blocks[1].split("</pre>")[0].splitlines()
    assert len({len(line) for line in zone_box_lines}) == 1
    assert len(zone_box_lines[0]) == 1 + 6 + 1 + (9 + 2) + 1
    assert zone_box_lines == [
        "┌──────┬───────────┐",
        "│ Top  │ 51384.25  │",
        "│ Mid  │ 51192.125 │",
        "│ Bot  │ 51000     │",
        "└──────┴───────────┘",
    ]
    assert len(tm_box_lines) == 6
    tm_divider_2 = 6 + 1 + (9 + 2)
    assert all(
        line[6] in ("│", "┼") and line[tm_divider_2] in ("│", "┼") for line in tm_box_lines
    )
    assert all(
        not line.endswith(("│", "┐", "┤", "┘")) and line == line.rstrip() for line in tm_box_lines
    )
    assert "  45m │ 51250.125 │  🔴" in tm_box_lines


def test_telegram_tm_table_open_right_no_jagged_border_red_repro() -> None:
    """Contract: TREND MAGIC table uses open-right layout with aligned internal dividers.

    Defect caught: Closing right border after wide emoji misaligns right edge in Telegram Desktop.
    """
    assert BT7H_MTF_TIMEFRAMES == ("15m", "45m", "135m", "405m")
    trigger_close_utc = _et_ts(2026, 11, 10, 11, 15)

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

    def _assert_open_right_tm_block(
        msg: str,
        *,
        expected_val_w: int,
        expected_suffixes: tuple[str, str, str, str],
    ) -> None:
        pre_blocks = msg.split("<pre>")[1:]
        assert len(pre_blocks) == 2
        tm_lines = pre_blocks[1].split("</pre>")[0].splitlines()
        divider_1 = 6
        divider_2 = 6 + 1 + expected_val_w + 2
        for line in tm_lines:
            assert not line.endswith(("│", "┐", "┤", "┘"))
            assert line == line.rstrip()
            assert not line.startswith(("│", "┌", "├", "└"))
        assert len(tm_lines) == 6
        for idx, line in enumerate(tm_lines):
            expected_sep = "┼" if idx == 1 else "│"
            assert line[divider_1] == expected_sep
            assert line[divider_2] == expected_sep
        for data_row, expected_prefix, suffix in zip(
            tm_lines[2:],
            (" 405m │", " 135m │", "  45m │", "  15m │"),
            expected_suffixes,
            strict=True,
        ):
            assert data_row.startswith(expected_prefix)
            assert data_row.endswith(suffix)
            assert data_row == data_row.rstrip()

    mes_zone = _sample_zone("LOW", mid=7382.125)
    mes_curr = _bar(trigger_close_utc - 8_100, 7380.0, 7395.0, 7378.0, 7392.75)
    mes_snap = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _tf_snap("15m", "BULL", 7388.5),
            "45m": _tf_snap("45m", "BEAR", 7385.25),
            "135m": _tf_snap("135m", None, None),
            "405m": _tf_snap("405m", cast(Literal["BULL", "BEAR"], "<tag>&x"), 7412.5),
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
    mes_msg = format_bt7h_telegram_message(
        event_id="bt7h-evt-open-right-mes",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=mes_zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=mes_curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=mes_snap,
    )
    _assert_open_right_tm_block(
        mes_msg,
        expected_val_w=8,
        expected_suffixes=("│  &lt;tag&gt;&amp;x", "│  N/A", "│  🔴", "│  🟢"),
    )

    mym_zone = _sample_zone("HIGH", mid=51192.125)
    mym_curr = _bar(trigger_close_utc - 8_100, 51200.0, 51300.0, 51150.0, 51180.5)
    mym_snap = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _tf_snap("15m", "BEAR", 51210.25),
            "45m": _tf_snap("45m", "BEAR", 51250.125),
            "135m": _tf_snap("135m", "BULL", 51100.0),
            "405m": _tf_snap("405m", "BULL", 51390.5),
        },
        zone_width_ticks=384.25,
        sweep_depth_ticks=15.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )
    mym_msg = format_bt7h_telegram_message(
        event_id="bt7h-evt-open-right-mym",
        symbol="MYM",
        contract_id="CON.F.US.MYM.Z26",
        live_mode=True,
        zone=mym_zone,
        case_type="CASE_4_WEAK_REVERSE",
        curr_135m=mym_curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=mym_snap,
    )
    _assert_open_right_tm_block(
        mym_msg,
        expected_val_w=9,
        expected_suffixes=("│  🟢", "│  🟢", "│  🔴", "│  🔴"),
    )


def test_bt7h_claim_group_and_direction_helpers() -> None:
    """Contract: bt7h_claim_group_for_case returns UNIFIED for bt7h_v3 and legacy REVERSE/BREAK
    for bt7h_v2; bt7h_direction_for_case enforces Smart-6 (6A FADE, 5/6B CONT).

    Defect caught: Legacy claim group leak into bt7h_v3 or inverted Smart-6 trade direction.
    """
    for rev_case in (
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_4_WEAK_REVERSE",
    ):
        c = cast(BT7HCaseType, rev_case)
        assert bt7h_claim_group_for_case(c) == "UNIFIED"
        assert bt7h_claim_group_for_case(c, calculation_version="bt7h_v2") == "REVERSE"
        assert bt7h_direction_for_case("LOW", c) == "LONG"
        assert bt7h_direction_for_case("HIGH", c) == "SHORT"

    assert bt7h_claim_group_for_case("CASE_6A_CLOSE_BREAK_INSIDE") == "UNIFIED"
    assert (
        bt7h_claim_group_for_case("CASE_6A_CLOSE_BREAK_INSIDE", calculation_version="bt7h_v2")
        == "BREAK"
    )
    assert bt7h_direction_for_case("LOW", "CASE_6A_CLOSE_BREAK_INSIDE") == "LONG"
    assert bt7h_direction_for_case("HIGH", "CASE_6A_CLOSE_BREAK_INSIDE") == "SHORT"

    for brk_case in ("CASE_5_POST_BREAK", "CASE_6B_CLOSE_BREAK_OUTSIDE"):
        c = cast(BT7HCaseType, brk_case)
        assert bt7h_claim_group_for_case(c) == "UNIFIED"
        assert bt7h_claim_group_for_case(c, calculation_version="bt7h_v2") == "BREAK"
        assert bt7h_direction_for_case("LOW", c) == "SHORT"
        assert bt7h_direction_for_case("HIGH", c) == "LONG"

    assert bt7h_claim_group_for_case("CASE_6_CLOSE_BREAK", calculation_version="bt7h_v2") == "BREAK"
    assert bt7h_direction_for_case("LOW", "CASE_6_CLOSE_BREAK") == "SHORT"
    assert bt7h_direction_for_case("HIGH", "CASE_6_CLOSE_BREAK") == "LONG"

    with pytest.raises(ValueError, match="Unsupported case_type"):
        bt7h_claim_group_for_case(cast(BT7HCaseType, "CASE_99_BOGUS"))
    with pytest.raises(ValueError, match="Unsupported zone_kind"):
        bt7h_direction_for_case(cast(Literal["HIGH", "LOW"], "MID"), "CASE_5_POST_BREAK")


def test_classify_bt7h_135m_break_case_truth_table_and_symmetry() -> None:
    """Contract: classify_bt7h_135m_break_case implements bt7h_v3 Mode A (OUTSIDE_ZONE) with no
    color/proximity filter, splitting CLOSE_BREAK into 6A (touching/inside) vs 6B (outside),
    suppressing POST_BREAK_FAKEOUT, and maintaining exact LOW<->HIGH mirror symmetry.

    Defect caught: Legacy color/proximity filters remaining active, fakeout alerts firing,
    wrong 6A/6B boundary inequality, or broken HIGH mirror symmetry.
    """
    # LOW zone: [5990, 6010], mid = 6000
    low_zone = _sample_zone("LOW", mid=6000.0)
    # HIGH mirror zone: [5990, 6010], mid = 6000
    high_zone = _sample_zone("HIGH", mid=6000.0)
    t0 = _et_ts(2025, 1, 13, 18, 0)
    t1 = t0 + 8_100

    # LOW: prev_close < 6000
    prev_below = _bar(t0, 5995.0, 5999.0, 5990.0, 5994.0)
    curr_touch_eq_mid = _bar(t1, 5994.0, 6000.0, 5993.0, 6000.0)
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_touch_eq_mid, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_touch_eq_mid, break_timing="CLOSE_BREAK"
        )
        is None
    )

    curr_close_below_mid = _bar(t1, 5992.0, 5999.0, 5991.0, 5998.0)
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_close_below_mid, break_timing="CLOSE_BREAK"
        )
        == "CASE_6A_CLOSE_BREAK_INSIDE"
    )

    # Exact boundary curr_high == zone.bot (5990) -> 6A; curr_high=5989.75 < 5990 -> 6B;
    # POST_BREAK fires CASE_5 for both (no proximity filter).
    curr_exact_bot = _bar(t1, 5985.0, 5990.0, 5984.0, 5989.0)
    curr_far_below = _bar(t1, 5985.0, 5989.75, 5984.0, 5989.0)
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_exact_bot, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_far_below, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_exact_bot, break_timing="CLOSE_BREAK"
        )
        == "CASE_6A_CLOSE_BREAK_INSIDE"
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_far_below, break_timing="CLOSE_BREAK"
        )
        == "CASE_6B_CLOSE_BREAK_OUTSIDE"
    )

    # Bearish candle still triggers C5 (color filter removed); fakeout close > mid rejected.
    curr_bear = _bar(t1, 5996.0, 5997.0, 5992.0, 5994.0)
    curr_reclaim = _bar(t1, 5994.0, 6002.0, 5993.0, 6001.0)
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_bear, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_reclaim, break_timing="POST_BREAK"
        )
        is None
    )

    # Exact HIGH mirror: reflection x -> 2*6000 - x, high <-> low
    def _mirror(bar: OHLCVBar) -> OHLCVBar:
        m2 = 2.0 * 6000.0
        return _bar(
            bar.time,
            m2 - bar.open,
            m2 - bar.low,
            m2 - bar.high,
            m2 - bar.close,
            is_closed=bar.is_closed,
        )

    for cand in (
        curr_touch_eq_mid,
        curr_close_below_mid,
        curr_exact_bot,
        curr_far_below,
        curr_bear,
        curr_reclaim,
    ):
        for timing in ("POST_BREAK", "CLOSE_BREAK"):
            low_res = classify_bt7h_135m_break_case(
                low_zone, prev_below, cand, break_timing=cast(Any, timing)
            )
            high_res = classify_bt7h_135m_break_case(
                high_zone,
                _mirror(prev_below),
                _mirror(cand),
                break_timing=cast(Any, timing),
            )
            assert high_res == low_res

    # Explicit negative tests: prev_close on non-broken side (prev_close >= mid for LOW,
    # prev_close <= mid for HIGH) while all curr_* predicates hold -> None for both break timings.
    prev_low_eq_mid = _bar(t0, 5996.0, 6001.0, 5995.0, 6000.0)
    prev_low_above_mid = _bar(t0, 6001.0, 6004.0, 5999.0, 6002.0)
    for bad_prev in (prev_low_eq_mid, prev_low_above_mid):
        for timing in ("POST_BREAK", "CLOSE_BREAK"):
            assert (
                classify_bt7h_135m_break_case(
                    low_zone, bad_prev, curr_close_below_mid, break_timing=cast(Any, timing)
                )
                is None
            )
            assert (
                classify_bt7h_135m_break_case(
                    high_zone,
                    _mirror(bad_prev),
                    _mirror(curr_close_below_mid),
                    break_timing=cast(Any, timing),
                )
                is None
            )

    # Unclosed bar -> None; invalid break_timing or non-increasing times -> ValueError
    unclosed = _bar(t1, 5992.0, 5999.0, 5991.0, 5998.0, is_closed=False)
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_below, unclosed, break_timing="POST_BREAK"
        )
        is None
    )
    with pytest.raises(ValueError, match="break_timing"):
        classify_bt7h_135m_break_case(
            low_zone, prev_below, curr_close_below_mid, break_timing=cast(Any, "INVALID")
        )
    with pytest.raises(ValueError, match="strictly <"):
        classify_bt7h_135m_break_case(
            low_zone, curr_close_below_mid, prev_below, break_timing="POST_BREAK"
        )


def test_format_bt7h_telegram_message_case5_and_case6_formatting() -> None:
    """Contract: format_bt7h_telegram_message renders CASE_5_POST_BREAK (🟣) and
    CASE_6_CLOSE_BREAK (⚡) with trade direction and '(405m INVALIDATED)' on line 2 while
    keeping CASE_1..4 line 2 unchanged.

    Defect caught: Missing breakout direction / invalidation status on Telegram line 2 or
    regression in CASE_1..4 formatting.
    """
    trigger_close_utc = _et_ts(2025, 1, 14, 11, 45)
    curr = _bar(trigger_close_utc - 8_100, 5992.0, 5999.0, 5991.0, 5998.0)

    def _tf_snap(
        tf: str,
        tm_dir: Literal["BULL", "BEAR"],
        tm_value: float,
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
            "15m": _tf_snap("15m", "BEAR", 6002.0),
            "45m": _tf_snap("45m", "BEAR", 6005.0),
            "135m": _tf_snap("135m", "BEAR", 6010.0),
            "405m": _tf_snap("405m", "BEAR", 6015.0),
        },
        zone_width_ticks=80.0,
        sweep_depth_ticks=0.0,
        wick_ratio=0.1,
        body_ratio=0.75,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )
    low_zone = _sample_zone("LOW", mid=6000.0)
    high_zone = _sample_zone("HIGH", mid=6000.0)

    msg_c5_low = format_bt7h_telegram_message(
        event_id="bt7h-evt-c5-low",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=low_zone,
        case_type="CASE_5_POST_BREAK",
        curr_135m=curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=snap,
    )
    assert msg_c5_low.splitlines()[1] == (
        "🟣 CASE_5_POST_BREAK · SHORT (405m INVALIDATED) · <code>CON.F.US.MES.Z26</code>"
    )

    msg_c6_high = format_bt7h_telegram_message(
        event_id="bt7h-evt-c6-high",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=high_zone,
        case_type="CASE_6_CLOSE_BREAK",
        curr_135m=curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=snap,
    )
    assert msg_c6_high.splitlines()[1] == (
        "⚡ CASE_6_CLOSE_BREAK · LONG (405m INVALIDATED) · <code>CON.F.US.MES.Z26</code>"
    )

    msg_c1 = format_bt7h_telegram_message(
        event_id="bt7h-evt-c1",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=low_zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr,
        trigger_close_utc=trigger_close_utc,
        snapshot=snap,
    )
    assert msg_c1.splitlines()[1] == "🔴 CASE_1_SUPER_REVERSE · <code>CON.F.US.MES.Z26</code>"


def test_405m_gate_telegram_10_row_truth_table_and_boundary_cci_escaping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: DR-004 full 10-row FUT/FX Telegram truth table, precedence, and HTML escaping
    for >130 / <-130 spike boundaries (130.0, 130.01, 130.049, 130.1 both signs).

    Defect caught: Wrong precedence across age/CCI, unescaped '<-130' breaking Telegram HTML,
    inverted LONG/SHORT advisory lines, or missing FX/FUT truth-table rows.
    """
    assert infer_asset_class("MES") == "FUT"
    assert infer_asset_class("UNKNOWN_ROOT", "CON.F.US.EURUSD.H26") == "FUT"

    monkeypatch.setitem(
        INSTRUMENTS,
        "EURUSD",
        InstrumentSpec(
            root_symbol="EURUSD",
            name="EUR/USD",
            exchange="FX",
            tick_size=0.0001,
            tick_value=10.0,
            asset_class="FX",
        ),
    )
    assert infer_asset_class("EURUSD") == "FX"

    trigger_close_utc = _et_ts(2025, 1, 14, 11, 45)
    curr = _bar(trigger_close_utc - 8_100, 5992.0, 5999.0, 5991.0, 5998.0)
    low_zone = _sample_zone("LOW", mid=6000.0)  # CASE_1 -> LONG
    high_zone = _sample_zone("HIGH", mid=6000.0)  # CASE_1 -> SHORT

    def _mk_snap(
        tm_dir: Literal["BULL", "BEAR"] | None,
        cci: float | None,
        tm_age: int | None,
        age_certainty: TrendMagic405mAgeCertainty,
    ) -> BT7HMtfSnapshot:
        tf_405 = BT7HTfSnapshot(
            timeframe="405m",
            tm_value=6010.0 if tm_dir else None,
            tm_dir=tm_dir,
            tm_dist_ticks=None,
            tm_bars_since_flip=None,
            cci_20=cci,
            atr_5=5.0,
            volume=100.0,
            vol_sma20=100.0,
            vol_ratio=1.0,
            bar_dir=tm_dir,
            source_bar_close_utc=trigger_close_utc,
            tm_age=tm_age,
            age_certainty=age_certainty,
        )
        return BT7HMtfSnapshot(
            by_timeframe={"405m": tf_405},
            zone_width_ticks=80.0,
            sweep_depth_ticks=8.0,
            wick_ratio=0.4,
            body_ratio=0.5,
            ny_session_bucket="NY_RTH",
            session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
            quality_flags={},
            quality_flags_json="{}",
        )

    def _last_line(
        *,
        symbol: str,
        contract_id: str,
        zone: BT7HZone,
        snap: BT7HMtfSnapshot,
        gate_405m_closed_corrupted: bool = False,
    ) -> str:
        msg = format_bt7h_telegram_message(
            event_id="bt7h-evt-tt",
            symbol=symbol,
            contract_id=contract_id,
            live_mode=True,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr,
            trigger_close_utc=trigger_close_utc,
            snapshot=snap,
            gate_405m_closed_corrupted=gate_405m_closed_corrupted,
        )
        return msg.splitlines()[-1]

    # Row 1: FUT not cci_valid (and gate_405m_closed_corrupted=True)
    assert (
        _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=low_zone,
            snap=_mk_snap(None, None, None, "unavailable"),
        )
        == "⚪ 405m GATE [FUT]: N/A"
    )
    assert (
        _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=low_zone,
            snap=_mk_snap("BULL", 50.0, 3, "exact"),
            gate_405m_closed_corrupted=True,
        )
        == "⚪ 405m GATE [FUT]: N/A"
    )

    # Row 2: FUT bull signed_cci > 130 (even with lower_bound age<8, spike wins)
    bull_spike = _mk_snap("BULL", 142.0, 2, "lower_bound")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=bull_spike
        )
        == "🔴 NO LONG (Spike · CCI +142) — Avoid"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=bull_spike
        )
        == "🟢 OK (SHORT Allowed · Age ≥2, CCI +142)"
    )

    # Row 3: FUT bear signed_cci > 130
    bear_spike = _mk_snap("BEAR", -142.0, 5, "exact")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=bear_spike
        )
        == "🔴 NO SHORT (Spike · CCI -142) — Avoid"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=bear_spike
        )
        == "🟢 OK (LONG Allowed · Age 5, CCI -142)"
    )

    # Row 4: FUT bull <=130 age>=8
    bull_late = _mk_snap("BULL", 85.0, 8, "lower_bound")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=bull_late
        )
        == "🟡 CAUTION LONG (Late · Age ≥8, CCI +85)"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=bull_late
        )
        == "🟢 OK (SHORT Allowed · Age ≥8, CCI +85)"
    )

    # Row 5: FUT bear <=130 age>=8
    bear_late = _mk_snap("BEAR", -85.0, 9, "exact")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=bear_late
        )
        == "🟡 CAUTION SHORT (Late · Age 9, CCI -85)"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=bear_late
        )
        == "🟢 OK (LONG Allowed · Age 9, CCI -85)"
    )

    # Row 6: FUT <=130 lower_bound age<8
    unproven = _mk_snap("BULL", 55.0, 7, "lower_bound")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=unproven
        )
        == "⚪ 405m GATE [FUT]: N/A (Age ≥7 unproven · CCI +55)"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=unproven
        )
        == "⚪ 405m GATE [FUT]: N/A (Age ≥7 unproven · CCI +55)"
    )

    # Row 7: FUT <=130 exact age<8
    ok_2way = _mk_snap("BEAR", -64.0, 4, "exact")
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=low_zone, snap=ok_2way
        )
        == "🟢 OK (LONG Allowed · Age 4, CCI -64)"
    )
    assert (
        _last_line(
            symbol="MES", contract_id="CON.F.US.MES.Z26", zone=high_zone, snap=ok_2way
        )
        == "🟢 OK (SHORT Allowed · Age 4, CCI -64)"
    )

    # Row 8: FX cci_valid bull
    fx_bull = _mk_snap("BULL", 20.0, 3, "exact")
    assert (
        _last_line(
            symbol="EURUSD", contract_id="CON.FX.EURUSD", zone=low_zone, snap=fx_bull
        )
        == "🟢 OK (Aligned TM405)"
    )
    assert (
        _last_line(
            symbol="EURUSD", contract_id="CON.FX.EURUSD", zone=high_zone, snap=fx_bull
        )
        == "🔴 COUNTER-TM405 — Avoid"
    )

    # Row 9: FX cci_valid bear
    fx_bear = _mk_snap("BEAR", -20.0, 3, "exact")
    assert (
        _last_line(
            symbol="EURUSD", contract_id="CON.FX.EURUSD", zone=high_zone, snap=fx_bear
        )
        == "🟢 OK (Aligned TM405)"
    )
    assert (
        _last_line(
            symbol="EURUSD", contract_id="CON.FX.EURUSD", zone=low_zone, snap=fx_bear
        )
        == "🔴 COUNTER-TM405 — Avoid"
    )

    # Row 10: FX not cci_valid
    assert (
        _last_line(
            symbol="EURUSD",
            contract_id="CON.FX.EURUSD",
            zone=low_zone,
            snap=_mk_snap(None, None, None, "unavailable"),
        )
        == "⚪ 405m GATE [FX]: N/A"
    )

    # Boundary CCI values (130.0, 130.01, 130.049, 130.1) on both signs + HTML escaping
    assert (
        _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=low_zone,
            snap=_mk_snap("BULL", 130.0, 4, "exact"),
        )
        == "🟢 OK (LONG Allowed · Age 4, CCI +130)"
    )
    assert (
        _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=high_zone,
            snap=_mk_snap("BEAR", -130.0, 4, "exact"),
        )
        == "🟢 OK (SHORT Allowed · Age 4, CCI -130)"
    )
    for boundary_val in (130.01, 130.049, 130.1):
        bull_line = _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=low_zone,
            snap=_mk_snap("BULL", boundary_val, 4, "exact"),
        )
        assert bull_line == "🔴 NO LONG (Spike · CCI &gt;130) — Avoid"
        bear_line = _last_line(
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            zone=high_zone,
            snap=_mk_snap("BEAR", -boundary_val, 4, "exact"),
        )
        assert bear_line == "🔴 NO SHORT (Spike · CCI &lt;-130) — Avoid"

    # Direct gate truth check on 130.0 vs 130.01
    g_not_spike = evaluate_trend_magic_405m_gate(
        asset_class="FUT",
        cci_valid=True,
        tm_dir="bear",
        tm_age=4,
        age_certainty="exact",
        cci=-130.0,
        source_status="ok",
        source_bar_time=100,
        source_bar_close_utc=200,
    )
    assert g_not_spike.level == "ok" and g_not_spike.reason_code == "ok"
    g_spike = evaluate_trend_magic_405m_gate(
        asset_class="FUT",
        cci_valid=True,
        tm_dir="bear",
        tm_age=4,
        age_certainty="exact",
        cci=-130.01,
        source_status="ok",
        source_bar_time=100,
        source_bar_close_utc=200,
    )
    assert g_spike.level == "block" and g_spike.reason_code == "cci_spike"


def test_405m_gate_non_blocking_fallback_4096_and_test_tg(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Contract: DR-003 non-blocking snapshot derivation & formatter boundaries, >4096 fallback
    to exact legacy base_message, and active + N/A Test TG coverage.

    Defect caught: Gate error crashing Telegram formatting, overflowing 4096-char Telegram limit,
    altering legacy quality_flags_json, or Test TG missing active 405m Gate sample.
    """
    import app.engine.bt7h_signals as bt7h_sig_mod

    trigger_close_utc = _et_ts(2025, 1, 14, 11, 45)
    start_ts = trigger_close_utc - 40 * 24_300
    bars_405 = _closed_series(
        start_ts=start_ts,
        tf="405m",
        count=30,
        base_price=6000.0,
        root_symbol="MES",
    )
    # Build bars_135m ending cleanly at trigger_close_utc
    bars_135 = _closed_series(
        start_ts=trigger_close_utc - 2 * 8_100,
        tf="135m",
        count=2,
        base_price=6000.0,
        root_symbol="MES",
    )
    low_zone = _sample_zone("LOW", mid=6000.0)

    baseline_snap = build_mtf_feature_snapshot(
        bars_by_tf={"405m": bars_405, "135m": bars_135},
        zone=low_zone,
        prev_135m=bars_135[-2],
        curr_135m=bars_135[-1],
        trigger_close_utc=trigger_close_utc,
        tick_size=0.25,
        root_symbol="MES",
    )

    # Fault (a): optional 405m derivation raises -> exact legacy base_message fallback (P1-003)
    def _boom_derive(**_kwargs: Any) -> Any:
        raise RuntimeError("injected optional 405m derivation error")

    with monkeypatch.context() as mp:
        mp.setattr(bt7h_sig_mod, "_derive_optional_405m_gate_fields", _boom_derive)
        with caplog.at_level("WARNING"):
            degraded_snap = build_mtf_feature_snapshot(
                bars_by_tf={"405m": bars_405, "135m": bars_135},
                zone=low_zone,
                prev_135m=bars_135[-2],
                curr_135m=bars_135[-1],
                trigger_close_utc=trigger_close_utc,
                tick_size=0.25,
                root_symbol="MES",
            )
        assert degraded_snap.gate_405m_derivation_failed is True
        assert "gate_405m_derivation_failed" not in degraded_snap.quality_flags
        assert degraded_snap.quality_flags_json == baseline_snap.quality_flags_json
        assert degraded_snap.quality_flags == baseline_snap.quality_flags
        assert degraded_snap.by_timeframe["405m"].tm_age is None
        assert degraded_snap.by_timeframe["405m"].age_certainty == "unavailable"
        degraded_rev = format_bt7h_telegram_message(
            event_id="bt7h-evt-fallback",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=degraded_snap,
        )
        degraded_brk = format_bt7h_telegram_message(
            event_id="bt7h-evt-fallback-brk",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=degraded_snap,
        )

    # Fault (b): formatter raises -> exact legacy base_message equal to Fault (a) fallback
    def _boom_fmt(*_args: Any, **_kwargs: Any) -> str:
        raise RuntimeError("injected formatter error")

    with monkeypatch.context() as mp:
        mp.setattr(bt7h_sig_mod, "_format_405m_gate_telegram_line", _boom_fmt)
        fallback_rev = format_bt7h_telegram_message(
            event_id="bt7h-evt-fallback",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=baseline_snap,
        )
        fallback_brk = format_bt7h_telegram_message(
            event_id="bt7h-evt-fallback-brk",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=baseline_snap,
        )
    assert "405m GATE" not in degraded_rev
    assert "405m GATE" not in degraded_brk
    assert "405m GATE" not in fallback_rev
    assert "405m GATE" not in fallback_brk
    assert degraded_rev == fallback_rev
    assert degraded_brk == fallback_brk
    assert fallback_rev.endswith("⚠️ <code>bt7h-evt-fallback</code>")
    assert fallback_brk.endswith("⚠️ <code>bt7h-evt-fallback-brk</code>")

    # > 4096 char limit guard -> falls back to exact legacy base_message
    huge_id = "e" * 3565
    near_limit_msg = format_bt7h_telegram_message(
        event_id=huge_id,
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=low_zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=bars_135[-1],
        trigger_close_utc=trigger_close_utc,
        snapshot=baseline_snap,
    )
    assert len(near_limit_msg) <= 4096
    assert near_limit_msg.endswith(f"⚠️ <code>{huge_id}</code>")
    assert "405m GATE" not in near_limit_msg

    # Offline Test TG active sample vs N/A snapshot
    test_tg_msg = format_bt7h_test_telegram_message(live_mode=True, now_utc=trigger_close_utc)
    assert "🧪 <b>[TEST FORMAT]</b>" in test_tg_msg
    assert test_tg_msg.splitlines()[-1] == "🟢 OK (LONG Allowed · Age 4, CCI -64)"

    # Telegram Gate preserves exact canonical source_status, source_bar_time, and
    # source_bar_close_utc from compute_canonical_405m_gate_from_bars for warmup and ok bars
    from app.engine.indicators import compute_canonical_405m_gate_from_bars

    captured_gates: list[Any] = []
    orig_eval = bt7h_sig_mod.evaluate_trend_magic_405m_gate

    def _capturing_eval(**kw: Any) -> Any:
        g = orig_eval(**kw)
        captured_gates.append(g)
        return g

    for label, sub_bars in (("warmup", bars_405[:5]), ("ok", bars_405)):
        snap_p = build_mtf_feature_snapshot(
            bars_by_tf={"405m": sub_bars, "135m": bars_135},
            zone=low_zone,
            prev_135m=bars_135[-2],
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            tick_size=0.25,
            root_symbol="MES",
        )
        for forbidden_flag in (
            "gate_405m_derivation_failed",
            "gate_405m_source_status",
            "gate_405m_source_bar_time",
            "gate_405m_source_bar_close_utc",
        ):
            assert forbidden_flag not in snap_p.quality_flags, label
            assert forbidden_flag not in snap_p.quality_flags_json, label

        expected_gate = compute_canonical_405m_gate_from_bars(
            sub_bars,
            root_symbol="MES",
            asset_class="FUT",
            effective_as_of_utc=trigger_close_utc,
        )
        assert snap_p.gate_405m_source_status == expected_gate.source_status, label
        assert snap_p.gate_405m_source_bar_time == expected_gate.source_bar_time, label
        assert snap_p.gate_405m_source_bar_close_utc == expected_gate.source_bar_close_utc, label

        captured_gates.clear()
        with monkeypatch.context() as mp:
            mp.setattr(bt7h_sig_mod, "evaluate_trend_magic_405m_gate", _capturing_eval)
            format_bt7h_telegram_message(
                event_id=f"bt7h-evt-parity-{label}",
                symbol="MES",
                contract_id="CON.F.US.MES.Z26",
                live_mode=True,
                zone=low_zone,
                case_type="CASE_1_SUPER_REVERSE",
                curr_135m=bars_135[-1],
                trigger_close_utc=trigger_close_utc,
                snapshot=snap_p,
            )
        assert len(captured_gates) == 1, label
        assert captured_gates[0] == expected_gate, label

    # P2-001 (Round 6): Custom exception whose __str__ raises RuntimeError never aborts
    # optional 405m derivation or Telegram Gate enrichment fallback.
    class _BrokenStrError(Exception):
        def __str__(self) -> str:
            raise RuntimeError("broken __str__")

    def _boom_broken_str_derive(**_kwargs: Any) -> Any:
        raise _BrokenStrError("hidden")

    def _boom_broken_str_fmt(*_args: Any, **_kwargs: Any) -> str:
        raise _BrokenStrError("hidden")

    with monkeypatch.context() as mp:
        mp.setattr(bt7h_sig_mod, "_derive_optional_405m_gate_fields", _boom_broken_str_derive)
        broken_snap = build_mtf_feature_snapshot(
            bars_by_tf={"405m": bars_405, "135m": bars_135},
            zone=low_zone,
            prev_135m=bars_135[-2],
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            tick_size=0.25,
            root_symbol="MES",
        )
        assert broken_snap.gate_405m_derivation_failed is True
        broken_derive_msg = format_bt7h_telegram_message(
            event_id="bt7h-evt-broken-str",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=broken_snap,
        )
        assert "405m GATE" not in broken_derive_msg

    with monkeypatch.context() as mp:
        mp.setattr(bt7h_sig_mod, "_format_405m_gate_telegram_line", _boom_broken_str_fmt)
        broken_fmt_msg = format_bt7h_telegram_message(
            event_id="bt7h-evt-broken-str",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=low_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bars_135[-1],
            trigger_close_utc=trigger_close_utc,
            snapshot=baseline_snap,
        )
        assert broken_fmt_msg == broken_derive_msg

