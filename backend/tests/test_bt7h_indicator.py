"""Unit tests for pure BT_7H 405m state machine and causal overlay projection."""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

import pytest

from app.engine.bt7h import (
    BT7H_CALCULATION_VERSION,
    BT7HState,
    BT7HZone,
    active_bt7h_zones_at,
    all_active_bt7h_zones_at,
    bt7h_zones_to_overlay_boxes,
    compute_bt7h_zone_id,
    compute_bt7h_zones,
    eligible_bt7h_break_zones_for_ltf_bar,
    eligible_bt7h_zones_for_ltf_bar,
    step_bt7h_state,
)
from app.engine.indicators import evaluate_rule_spec, validate_rule_spec
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds

NY_TZ = ZoneInfo("America/New_York")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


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


def test_bt7h_low_gap_inclusive_wick_survival_and_globex_mid_close() -> None:
    """Contract: BT_7H_LOW v2 confirms >50% mid-body, survives wicks, and closes on close < mid.

    Defect caught: Using pre-v2 min(bar1.close, bar2.open), closing on wick sweeps, or
    computing close times with naive +24300 instead of Globex bucket_bounds.
    """
    # Friday 10:00 ET (bar1 closes 16:45 ET, clamped by 17:00 ET maintenance if late) -> Red
    # Sunday 18:00 ET (after weekend gap, closes 00:45 ET Monday) -> Green
    t_fri_0730 = _et_ts(2025, 1, 10, 7, 30)  # [07:30, 14:15)
    t_fri_1415 = _et_ts(2025, 1, 10, 14, 15)  # [14:15, 17:00) clamped at 17:00 ET (< 24300s!)
    t_sun_1800 = _et_ts(2025, 1, 12, 18, 0)  # [18:00, 00:45)
    t_mon_0045 = _et_ts(2025, 1, 13, 0, 45)  # [00:45, 07:30)
    t_mon_0730 = _et_ts(2025, 1, 13, 7, 30)  # [07:30, 14:15)
    t_mon_1415 = _et_ts(2025, 1, 13, 14, 15)  # [14:15, 17:00)

    bars = [
        _bar(t_fri_0730, 6010.0, 6012.0, 6004.0, 6006.0),  # Red
        # Gap-forming Red bar1 closing at 5990.0 (mid_body = 5998.0, truncated Friday session)
        _bar(t_fri_1415, 6006.0, 6007.0, 5988.0, 5990.0),
        # Weekend gap up to 5996.0 -> Green bar2 closing at 6010.0 (> 5998.0 -> immediate LOW)
        # bot = 5996.0, top = 6010.0, mid = 6003.0
        _bar(t_sun_1800, 5996.0, 6012.0, 5994.0, 6010.0),
        # Wick sweep BELOW bot (5985.0 < 5996.0), close at exact mid (6003.0) -> stays ACTIVE
        _bar(t_mon_0045, 6009.0, 6010.0, 5985.0, 6003.0),
        # Unclosed bar closing below mid must be ignored completely
        _bar(t_mon_0730, 6000.0, 6001.0, 5980.0, 5982.0, is_closed=False),
    ]

    active_zones = compute_bt7h_zones(
        bars,
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.H25",
        root_symbol="MES",
    )
    low_active = [item for item in active_zones if item.kind == "LOW"]
    assert len(low_active) == 1
    z = low_active[0]
    assert z.kind == "LOW"
    assert z.status == "ACTIVE"
    assert z.bar1_time_utc == t_sun_1800
    assert z.bar2_time_utc == t_sun_1800
    assert z.bot == pytest.approx(5996.0)
    assert z.top == pytest.approx(6010.0)
    assert z.mid == pytest.approx(6003.0)
    assert z.activated_at_close_utc == bucket_bounds(t_sun_1800, "405m", root_symbol="MES")[1]
    assert z.invalidated_at_close_utc is None
    assert z.closed_by_bar_time_utc is None

    # Now close t_mon_0730 with close=5999.75 < mid (6003.0) -> CLOSED (mid_body=5999.875)
    bars_with_close = bars[:-1] + [
        _bar(t_mon_0730, 6000.0, 6002.0, 5995.0, 5999.75, is_closed=True),
        _bar(t_mon_1415, 5999.75, 6005.0, 5998.0, 6004.0, is_closed=True),
    ]
    closed_zones = compute_bt7h_zones(
        bars_with_close,
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.H25",
        root_symbol="MES",
    )
    # First LOW zone closed at t_mon_0730; t_mon_1415 closes > 5999.875 and opens next LOW.
    low_zones = [item for item in closed_zones if item.kind == "LOW"]
    assert len(low_zones) == 2
    first_low = low_zones[0]
    assert first_low.zone_id == z.zone_id
    assert first_low.status == "CLOSED"
    assert first_low.closed_by_bar_time_utc == t_mon_0730
    expected_close_end = bucket_bounds(t_mon_0730, "405m", root_symbol="MES")[1]
    assert first_low.invalidated_at_close_utc == expected_close_end

    second_low = low_zones[1]
    assert second_low.status == "ACTIVE"
    assert second_low.bar1_time_utc == t_mon_1415
    assert second_low.bar2_time_utc == t_mon_1415
    # t_mon_1415 is [14:15, 17:00) -> bucket_bounds end is 17:00 ET, strictly < t_mon_1415 + 24300
    expected_mon_1415_end = _et_ts(2025, 1, 13, 17, 0)
    assert second_low.activated_at_close_utc == expected_mon_1415_end
    assert second_low.activated_at_close_utc != t_mon_1415 + 24300


def test_bt7h_high_symmetry_and_independent_tracks() -> None:
    """Contract: BT_7H_HIGH uses first_red_open..confirm_close with independent tracks.

    Defect caught: Asymmetric HIGH math or cross-track interference when closing/opening on one bar.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    t1 = _et_ts(2025, 1, 14, 0, 45)
    t2 = _et_ts(2025, 1, 14, 7, 30)
    t3 = _et_ts(2025, 1, 14, 14, 15)

    bars = [
        # Green bar0 closing at 6010.0 (mid_body = 6010.0)
        _bar(t0, 6010.0, 6012.0, 6005.0, 6010.0),
        # Red bar1 open=6008.0, close=6000.0 (< 6010.0) -> HIGH [6000.0, 6008.0], mid=6004.0
        # bar1 mid_body = 6004.0
        _bar(t1, 6008.0, 6009.0, 5998.0, 6000.0),
        # Green bar2 open=6002.0, close=6004.0 (== HIGH.mid=6004.0 -> HIGH stays ACTIVE;
        # == bar1 mid_body -> enters pending-LOW with first_bar_open=6002.0)
        _bar(t2, 6002.0, 6015.0, 6000.0, 6004.0),
        # Green bar3 close=6005.25 (> 6004.0) -> closes HIGH & confirms pending-LOW [6002, 6005.25]
        _bar(t3, 6004.0, 6008.0, 6003.0, 6005.25),
    ]

    zones = compute_bt7h_zones(bars, contract_id="CON.F.US.MES.H25", root_symbol="MES")
    high_z = [z for z in zones if z.kind == "HIGH"][0]
    low_z = [z for z in zones if z.kind == "LOW"][0]

    assert high_z.top == pytest.approx(6008.0)
    assert high_z.bot == pytest.approx(6000.0)
    assert high_z.mid == pytest.approx(6004.0)
    assert high_z.status == "CLOSED"
    assert high_z.closed_by_bar_time_utc == t3
    assert high_z.invalidated_at_close_utc == bucket_bounds(t3, "405m", root_symbol="MES")[1]

    assert low_z.status == "ACTIVE"
    assert low_z.bar1_time_utc == t2
    assert low_z.bar2_time_utc == t3
    assert low_z.bot == pytest.approx(6002.0)
    assert low_z.top == pytest.approx(6005.25)
    assert low_z.mid == pytest.approx(6003.625)


def test_bt7h_prefix_invariance_zero_repaint_and_deterministic_zone_id() -> None:
    """Contract: compute_bt7h_zones(bars[:k]) never repaints prior zones or mutates zone_id.

    Defect caught: Look-ahead repainting of zone bounds/status or unstable zone_id across prefixes.
    """
    t0 = _et_ts(2025, 1, 14, 18, 0)
    t1 = _et_ts(2025, 1, 15, 0, 45)
    t2 = _et_ts(2025, 1, 15, 7, 30)
    t3 = _et_ts(2025, 1, 15, 14, 15)
    t4 = _et_ts(2025, 1, 15, 18, 0)
    t5 = _et_ts(2025, 1, 16, 0, 45)

    bars = [
        _bar(t0, 6020.0, 6022.0, 6008.0, 6010.0),  # Red (mid_body=6015)
        _bar(t1, 6011.0, 6025.0, 6010.0, 6023.0),  # Green -> opens LOW [6011, 6023], mid 6017
        _bar(t2, 6022.0, 6024.0, 6017.0, 6018.0),  # Red -> pending-HIGH (mid_body(t1)=6017)
        # Red -> closes LOW (< 6017) & confirms HIGH [6014, 6022]
        _bar(t3, 6018.0, 6019.0, 6012.0, 6014.0),
        _bar(t4, 6014.0, 6028.0, 6013.0, 6026.0),  # Green -> closes HIGH (> 6018), opens LOW
        _bar(t5, 6026.0, 6027.0, 6019.0, 6021.0),  # Red -> pending-HIGH (mid_body(t4)=6020)
    ]

    full_zones = compute_bt7h_zones(
        bars, provider="topstepx", live_mode=False, contract_id="CON.F.US.MES.H25"
    )
    full_by_id = {z.zone_id: z for z in full_zones}

    for k in range(1, len(bars) + 1):
        prefix_zones = compute_bt7h_zones(
            bars[:k], provider="topstepx", live_mode=False, contract_id="CON.F.US.MES.H25"
        )
        for pz in prefix_zones:
            assert pz.zone_id in full_by_id
            fz = full_by_id[pz.zone_id]
            assert (pz.kind, pz.bot, pz.mid, pz.top) == (fz.kind, fz.bot, fz.mid, fz.top)
            assert (pz.bar1_time_utc, pz.bar2_time_utc, pz.activated_at_close_utc) == (
                fz.bar1_time_utc,
                fz.bar2_time_utc,
                fz.activated_at_close_utc,
            )
            if pz.status == "CLOSED":
                assert fz.status == "CLOSED"
                assert pz.invalidated_at_close_utc == fz.invalidated_at_close_utc
                assert pz.closed_by_bar_time_utc == fz.closed_by_bar_time_utc

    # Verify zone_id separates live_mode, contract_id, provider, and calculation_version.
    id_sim = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t1,
        bar2_time_utc=t1,
    )
    id_live = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t1,
        bar2_time_utc=t1,
    )
    id_other_cid = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MNQ.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t1,
        bar2_time_utc=t1,
    )
    id_other_provider = compute_bt7h_zone_id(
        provider="other_feed",
        live_mode=False,
        contract_id="CON.F.US.MES.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t1,
        bar2_time_utc=t1,
    )
    id_other_version = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.H25",
        calculation_version="bt7h_v1",
        kind="LOW",
        bar1_time_utc=t1,
        bar2_time_utc=t1,
    )
    assert id_sim == full_zones[0].zone_id
    assert len({id_sim, id_live, id_other_cid, id_other_provider, id_other_version}) == 5


def test_bt7h_active_zones_half_open_close_causality_and_overlay_projection() -> None:
    """Contract: active_bt7h_zones_at enforces [activated, invalidated) half-open bounds and
    bt7h_zones_to_overlay_boxes emits #a855f7 boxes with bar1 anchor & show_closed=False default.

    Defect caught: Revealing zone at bar2_time_utc bar-open before close, keeping closed zone
    active at invalidated_at_close_utc, or showing closed zones by default.
    """
    t0 = _et_ts(2025, 1, 15, 18, 0)
    t1 = _et_ts(2025, 1, 16, 0, 45)
    t2 = _et_ts(2025, 1, 16, 7, 30)

    bars = [
        _bar(t0, 6020.0, 6021.0, 6009.0, 6010.0),  # Red (mid_body=6015)
        _bar(t1, 6010.0, 6025.0, 6009.0, 6022.0),  # Green -> LOW [6010, 6022], mid 6016
        _bar(t2, 6020.0, 6021.0, 6011.0, 6012.0),  # Red -> closes LOW (< 6016) & opens HIGH
    ]
    zones = compute_bt7h_zones(bars, contract_id="CON.F.US.MES.H25", root_symbol="MES")
    low_z = [z for z in zones if z.kind == "LOW"][0]
    high_z = [z for z in zones if z.kind == "HIGH"][0]

    # At bar2_time_utc (t1) and 1s before activated_at_close_utc: LOW must NOT be active yet.
    assert active_bt7h_zones_at(zones, t1) == (None, None)
    assert active_bt7h_zones_at(zones, low_z.activated_at_close_utc - 1) == (None, None)

    # Exactly at activated_at_close_utc and 1s before invalidated_at_close_utc: LOW is active.
    assert active_bt7h_zones_at(zones, low_z.activated_at_close_utc) == (None, low_z)
    assert low_z.invalidated_at_close_utc is not None
    assert active_bt7h_zones_at(zones, low_z.invalidated_at_close_utc - 1) == (None, low_z)

    # Exactly at invalidated_at_close_utc: LOW is closed (None) and HIGH becomes active.
    assert active_bt7h_zones_at(zones, low_z.invalidated_at_close_utc) == (high_z, None)

    # Default show_closed=False hides closed LOW box.
    default_boxes = bt7h_zones_to_overlay_boxes(zones, right_edge_time_utc=t2 + 900)
    assert len(default_boxes) == 1
    assert default_boxes[0]["kind"] == "bt7h_high"
    assert default_boxes[0]["label"] == "BT7H_H"

    # Overlay boxes with show_closed=True & RuleSpec integration
    boxes = bt7h_zones_to_overlay_boxes(zones, right_edge_time_utc=t2 + 900, show_closed=True)
    assert len(boxes) == 2
    low_box = [b for b in boxes if b["kind"] == "bt7h_low"][0]
    high_box = [b for b in boxes if b["kind"] == "bt7h_high"][0]

    assert low_box["direction"] == "bullish"
    assert low_box["start_time"] == t1
    assert low_box["end_time"] == t2
    assert low_box["detected_at_time"] == low_z.activated_at_close_utc
    assert low_box["invalidated_at_close_utc"] == low_z.invalidated_at_close_utc
    assert low_box["source_bar_refs"] == [t1, t1]
    assert low_box["invalidated"] is True
    assert low_box["history_truncated"] is False
    assert low_box["label"] == "BT7H_L"
    assert low_box["color"] == "#a855f7"
    assert low_box["midpoint"] == pytest.approx(6016.0)

    assert high_box["direction"] == "bearish"
    assert high_box["start_time"] == t2
    assert high_box["end_time"] == t2 + 900
    assert high_box["detected_at_time"] == high_z.activated_at_close_utc
    assert high_box["invalidated_at_close_utc"] is None
    assert high_box["invalidated"] is False
    assert high_box["history_truncated"] is False
    assert high_box["label"] == "BT7H_H"
    assert high_box["color"] == "#a855f7"

    # RuleSpec validation defaults show_closed=False + history_truncated / initial_state propagation
    default_spec = validate_rule_spec(
        {
            "name": "BT_7H Test",
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
    )
    assert default_spec.detection_rule.show_closed is False
    active_only = evaluate_rule_spec(
        default_spec,
        bars,
        right_edge_time_utc=t2 + 900,
        root_symbol="MES",
        history_truncated=True,
    )
    assert active_only["history_truncated"] is True
    assert len(active_only["boxes"]) == 1
    assert active_only["boxes"][0]["kind"] == "bt7h_high"
    assert active_only["boxes"][0]["history_truncated"] is True

    init_state, _ = step_bt7h_state(
        BT7HState(history_truncated=True),
        bars[0],
        contract_id="CON.F.US.MES.H25",
        root_symbol="MES",
    )
    resumed = evaluate_rule_spec(
        default_spec,
        bars[1:],
        right_edge_time_utc=t2 + 900,
        contract_id="CON.F.US.MES.H25",
        root_symbol="MES",
        initial_state=init_state,
    )
    assert resumed["history_truncated"] is True
    assert len(resumed["boxes"]) == 1
    assert resumed["boxes"][0]["start_time"] == t2

    # step_bt7h_state rejects invalid state/bar & preserves history_truncated
    s0, emitted0 = step_bt7h_state(None, _bar(t0, 100.0, 101.0, 99.0, 100.0, is_closed=False))
    assert emitted0 == []
    assert s0.bars_processed == 0
    s1, _ = step_bt7h_state(BT7HState(history_truncated=True), bars[0], root_symbol="MES")
    assert s1.history_truncated is True
    assert isinstance(low_z, BT7HZone)


def test_bt7h_v2_real_mes_fixtures_all_four() -> None:
    """Contract: All 4 real MES 405m fixtures produce exact bt7h_v2 bounds and activation times.

    Defect caught: Off-by-one 50% mid-body threshold, wrong bar1 anchor on pending confirmation,
    or missing virtual gap interpolation on real MES futures bars.
    """
    cid = "CON.F.US.MES.Z26"

    # 1. draw-8fdfa7: multi-candle pending LOW
    z_low = compute_bt7h_zones(
        [
            _bar(1793906100, 7429.25, 7430.0, 7350.0, 7353.0),
            _bar(1793919600, 7359.0, 7382.0, 7355.0, 7379.75),
            _bar(1793943900, 7379.75, 7410.0, 7378.0, 7405.25),
        ],
        live_mode=True,
        contract_id=cid,
        root_symbol="MES",
    )
    assert len(z_low) == 1
    assert z_low[0].kind == "LOW"
    assert z_low[0].bar1_time_utc == 1793919600
    assert z_low[0].bar2_time_utc == 1793943900
    assert z_low[0].bot == pytest.approx(7359.0)
    assert z_low[0].top == pytest.approx(7405.25)
    assert z_low[0].mid == pytest.approx(7382.125)

    # 2. draw-f5c594: immediate HIGH
    z_high_1 = compute_bt7h_zones(
        [
            _bar(1794548700, 7614.0, 7635.0, 7613.0, 7634.0),
            _bar(1794573000, 7634.0, 7636.0, 7570.0, 7571.25),
        ],
        live_mode=True,
        contract_id=cid,
        root_symbol="MES",
    )
    assert len(z_high_1) == 1
    assert z_high_1[0].kind == "HIGH"
    assert z_high_1[0].bar1_time_utc == 1794573000
    assert z_high_1[0].bar2_time_utc == 1794573000
    assert z_high_1[0].bot == pytest.approx(7571.25)
    assert z_high_1[0].top == pytest.approx(7634.0)
    assert z_high_1[0].mid == pytest.approx(7602.625)

    # 3. draw-9ce06c: immediate HIGH
    z_high_2 = compute_bt7h_zones(
        [
            _bar(1795067100, 7390.5, 7428.0, 7389.0, 7427.0),
            _bar(1795091400, 7427.0, 7428.0, 7228.0, 7229.0),
        ],
        live_mode=True,
        contract_id=cid,
        root_symbol="MES",
    )
    assert len(z_high_2) == 1
    assert z_high_2[0].kind == "HIGH"
    assert z_high_2[0].bot == pytest.approx(7229.0)
    assert z_high_2[0].top == pytest.approx(7427.0)
    assert z_high_2[0].mid == pytest.approx(7328.0)

    # 4. draw-035226: virtual gap HIGH
    z_high_gap = compute_bt7h_zones(
        [
            _bar(1794400200, 7611.5, 7655.0, 7610.0, 7650.75),
            _bar(1794424500, 7651.0, 7652.0, 7640.0, 7641.75),
            _bar(1794438000, 7616.5, 7620.0, 7600.0, 7603.25),
        ],
        live_mode=True,
        contract_id=cid,
        root_symbol="MES",
    )
    assert len(z_high_gap) == 1
    assert z_high_gap[0].kind == "HIGH"
    assert z_high_gap[0].bar1_time_utc == 1794424500
    assert z_high_gap[0].bar2_time_utc == 1794438000
    assert z_high_gap[0].bot == pytest.approx(7616.5)
    assert z_high_gap[0].top == pytest.approx(7651.0)
    assert z_high_gap[0].mid == pytest.approx(7633.75)


def test_bt7h_v2_same_bar_virtual_gap_invalidation_and_pending_cancellation() -> None:
    """Contract: Virtual gap checks same-bar close invalidation and skips fresh anchor;
    non-gap opposite color cancels pending and immediately evaluates fresh anchor pair.

    Defect caught: Leaving a gap-confirmed zone ACTIVE when bar.close reverses across mid,
    running fresh-anchor creation on a resolved_via_gap bar, or failing to transition on cancel.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    _, t1 = bucket_bounds(t0, "405m", root_symbol="MES")
    _, t2 = bucket_bounds(t1, "405m", root_symbol="MES")
    _, t3 = bucket_bounds(t2, "405m", root_symbol="MES")
    _, t4 = bucket_bounds(t3, "405m", root_symbol="MES")

    # Case A: Pending-LOW resolves via upward gap open > anchor_mid_body, then closes < mid.
    # Also verify resolved_via_gap=True does NOT create a pending-HIGH on [t1(Green), t2(Red)].
    bars_gap_inv = [
        _bar(t0, 6100.0, 6102.0, 6058.0, 6060.0),  # Red: mid_body = 6080.0
        _bar(t1, 6062.0, 6076.0, 6060.0, 6075.0),  # Green <= 6080 -> pending-LOW (open=6062)
        # Gap up open=6090 (> 6080 -> LOW [6062, 6090], mid=6076), then dumps close=6070 (< 6076)
        _bar(t2, 6090.0, 6092.0, 6068.0, 6070.0),
        # Next bar t3 is Red (6069 -> 6050): because t2 was Red and resolved_via_gap skipped
        # fresh-anchor, t2->t3 is Red->Red so NO phantom HIGH was opened on t2.
        _bar(t3, 6069.0, 6070.0, 6048.0, 6050.0),
    ]
    zones_gap_inv = compute_bt7h_zones(
        bars_gap_inv, contract_id="CON.F.US.MES.H25", root_symbol="MES"
    )
    assert len(zones_gap_inv) == 1
    z_a = zones_gap_inv[0]
    assert z_a.kind == "LOW"
    assert z_a.status == "CLOSED"
    assert z_a.bot == pytest.approx(6062.0)
    assert z_a.top == pytest.approx(6090.0)
    assert z_a.mid == pytest.approx(6076.0)
    assert z_a.activated_at_close_utc == bucket_bounds(t2, "405m", root_symbol="MES")[1]
    assert z_a.invalidated_at_close_utc == bucket_bounds(t2, "405m", root_symbol="MES")[1]
    assert z_a.closed_by_bar_time_utc == t2

    # Case B: Pending-HIGH resolves via downward gap open < anchor_mid_body, then closes > mid.
    bars_high_gap_inv = [
        _bar(t0, 6000.0, 6042.0, 5998.0, 6040.0),  # Green: mid_body = 6020.0
        _bar(t1, 6038.0, 6040.0, 6024.0, 6025.0),  # Red >= 6020 -> pending-HIGH (open=6038)
        # Gap down open=6010 (< 6020 -> HIGH [6010, 6038], mid=6024), then rallies close=6030
        _bar(t2, 6010.0, 6032.0, 6008.0, 6030.0),
    ]
    zones_high_inv = compute_bt7h_zones(
        bars_high_gap_inv, contract_id="CON.F.US.MES.H25", root_symbol="MES"
    )
    assert len(zones_high_inv) == 1
    z_b = zones_high_inv[0]
    assert z_b.kind == "HIGH"
    assert z_b.status == "CLOSED"
    assert z_b.bot == pytest.approx(6010.0)
    assert z_b.top == pytest.approx(6038.0)
    assert z_b.mid == pytest.approx(6024.0)
    assert z_b.closed_by_bar_time_utc == t2

    # Case C: Pending-LOW cancelled by Red bar without gap -> falls through to create HIGH.
    bars_cancel_transition = [
        _bar(t0, 6100.0, 6102.0, 6058.0, 6060.0),  # Red: mid_body = 6080.0
        _bar(t1, 6062.0, 6076.0, 6060.0, 6075.0),  # Green <= 6080 -> pending-LOW (mid=6068.5)
        # Red bar without upward gap (open=6074 <= 6080) cancels pending-LOW and closes
        # 6065 < 6068.5 -> immediately confirms BT_7H_HIGH [6065, 6074].
        _bar(t2, 6074.0, 6075.0, 6064.0, 6065.0),
        _bar(t3, 6066.0, 6069.0, 6065.0, 6068.0),  # Green <= 6069.5 -> pending-LOW
        _bar(t4, 6068.0, 6069.0, 6060.0, 6061.0),  # Red cancels pending-LOW -> HIGH [6061, 6068]
    ]
    zones_cancel = compute_bt7h_zones(
        bars_cancel_transition, contract_id="CON.F.US.MES.H25", root_symbol="MES"
    )
    assert [z.kind for z in zones_cancel] == ["HIGH", "HIGH"]
    assert zones_cancel[0].bot == pytest.approx(6065.0)
    assert zones_cancel[0].top == pytest.approx(6074.0)
    assert zones_cancel[1].bot == pytest.approx(6061.0)
    assert zones_cancel[1].top == pytest.approx(6068.0)


def test_bt7h_v2_overlay_2_above_2_below_cap_vs_all_active_zones() -> None:
    """Contract: Chart overlay caps active zones at 2-nearest-above + 2-nearest-below while
    all_active_bt7h_zones_at returns ALL 3+ stacked active zones per side.

    Defect caught: Returning >2 active boxes per side to chart, picking farthest zones instead of
    nearest to reference_price, or dropping 3rd+ active zones in all_active_bt7h_zones_at.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    t_bounds = [t0]
    for _ in range(7):
        t_bounds.append(bucket_bounds(t_bounds[-1], "405m", root_symbol="MES")[1])

    # Create 3 stacked active HIGH zones (mids: 6190, 6150, 6110) and
    # 3 stacked active LOW zones (mids: 6010, 6050, 6070).
    def _mk_zone(idx: int, kind: Literal["HIGH", "LOW"], bot: float, top: float) -> BT7HZone:
        ts_bar = t_bounds[idx]
        _, ts_close = bucket_bounds(ts_bar, "405m", root_symbol="MES")
        return BT7HZone(
            zone_id=f"z-{kind.lower()}-{idx}",
            kind=kind,
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.H25",
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=ts_bar,
            bar2_time_utc=ts_bar,
            activated_at_close_utc=ts_close,
            invalidated_at_close_utc=None,
            closed_by_bar_time_utc=None,
            bot=bot,
            mid=(bot + top) / 2.0,
            top=top,
            status="ACTIVE",
        )

    zones = [
        _mk_zone(0, "HIGH", 6180.0, 6200.0),  # mid 6190
        _mk_zone(1, "HIGH", 6140.0, 6160.0),  # mid 6150
        _mk_zone(2, "HIGH", 6100.0, 6120.0),  # mid 6110
        _mk_zone(3, "LOW", 6000.0, 6020.0),   # mid 6010
        _mk_zone(4, "LOW", 6040.0, 6060.0),   # mid 6050
        _mk_zone(5, "LOW", 6060.0, 6080.0),   # mid 6070
    ]

    all_highs, all_lows = all_active_bt7h_zones_at(zones, t_bounds[-1])
    assert len(all_highs) == 3
    assert len(all_lows) == 3

    # Reference price at 6090 -> nearest 2 HIGHs above: 6110, 6150 (NOT 6190);
    # nearest 2 LOWs below: 6070, 6050 (NOT 6010).
    boxes = bt7h_zones_to_overlay_boxes(
        zones,
        right_edge_time_utc=t_bounds[-1],
        reference_price=6090.0,
        max_active_per_side=2,
    )
    high_mids = sorted(b["midpoint"] for b in boxes if b["kind"] == "bt7h_high")
    low_mids = sorted(b["midpoint"] for b in boxes if b["kind"] == "bt7h_low")
    assert high_mids == [pytest.approx(6110.0), pytest.approx(6150.0)]
    assert low_mids == [pytest.approx(6050.0), pytest.approx(6070.0)]


def test_eligible_bt7h_zones_for_ltf_bar_bounds_and_validation() -> None:
    """Contract: eligible_bt7h_zones_for_ltf_bar enforces activated <= bar_open_utc and
    bar_close_utc < invalidated (excluding formation sub-candles and same-bar gap invalidations)
    while validating strict int timestamps and bar_open_utc < bar_close_utc.

    Defect caught: Self-triggering on 3rd 135m formation sub-candle, leaking zones across
    invalidation boundaries, or accepting bool / inverted bounds.
    """
    b0_open = _et_ts(2025, 1, 15, 18, 0)
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b1_end = bucket_bounds(b1_open, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b1_end, "405m", root_symbol="MES")

    # 3rd formation 135m sub-candle inside b1: [f2_open, b1_end)
    _, f1_open = bucket_bounds(b1_open, "135m", root_symbol="MES")
    _, f2_open = bucket_bounds(f1_open, "135m", root_symbol="MES")
    _, f2_end = bucket_bounds(f2_open, "135m", root_symbol="MES")
    assert f2_open < b1_end == f2_end

    # Post-zone 135m bars: [b1_end, r0_end) and [r_last_open, b2_end)
    _, r0_end = bucket_bounds(b1_end, "135m", root_symbol="MES")
    _, r1_end = bucket_bounds(r0_end, "135m", root_symbol="MES")
    r_last_open = r1_end
    _, r_last_end = bucket_bounds(r_last_open, "135m", root_symbol="MES")
    assert r_last_end == b2_end

    def _zone(
        zid: str,
        kind: Literal["HIGH", "LOW"],
        activated: int,
        invalidated: int | None,
    ) -> BT7HZone:
        return BT7HZone(
            zone_id=zid,
            kind=kind,
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.H25",
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=b0_open,
            bar2_time_utc=b1_open,
            activated_at_close_utc=activated,
            invalidated_at_close_utc=invalidated,
            closed_by_bar_time_utc=b1_end if invalidated is not None else None,
            bot=6000.0,
            mid=6010.0,
            top=6020.0,
            status="ACTIVE" if invalidated is None else "CLOSED",
        )

    z_high_earlier = _zone("z-high-z-earlier", "HIGH", b0_open, None)
    z_high_b = _zone("z-high-b", "HIGH", b1_end, b2_end)
    z_high_a = _zone("z-high-a", "HIGH", b1_end, None)
    z_low = _zone("z-low", "LOW", b1_end, b2_end)
    z_same_bar_gap = _zone("z-gap-same-bar", "LOW", b1_end, b1_end)
    z_later_high = _zone("z-high-later", "HIGH", b2_end, None)
    zones = [z_high_b, z_high_a, z_high_earlier, z_low, z_same_bar_gap, z_later_high]

    # Formation sub-candle [f2_open, b1_end): z_high_earlier (activated b0_open) is eligible,
    # while b1_end zones (activated == b1_end > f2_open) are excluded.
    assert eligible_bt7h_zones_for_ltf_bar(
        zones, bar_open_utc=f2_open, bar_close_utc=b1_end
    ) == ([z_high_earlier], [])

    # First post-zone 135m bar [b1_end, r0_end): primary sort by activated_at_close_utc puts
    # z_high_earlier (larger zone_id, earlier activated) before z_high_a < z_high_b;
    # z_same_bar_gap (activated == invalidated == b1_end) and z_later_high excluded.
    highs, lows = eligible_bt7h_zones_for_ltf_bar(
        zones, bar_open_utc=b1_end, bar_close_utc=r0_end
    )
    assert highs == [z_high_earlier, z_high_a, z_high_b]
    assert lows == [z_low]

    # Last 135m bar of b2 [r_last_open, b2_end): bar_close_utc == b2_end == invalidated ->
    # z_high_b and z_low excluded, uninvalidated z_high_earlier and z_high_a remain eligible.
    highs_end, lows_end = eligible_bt7h_zones_for_ltf_bar(
        zones, bar_open_utc=r_last_open, bar_close_utc=b2_end
    )
    assert highs_end == [z_high_earlier, z_high_a]
    assert lows_end == []

    # Input validation: reject bool and bar_open_utc >= bar_close_utc
    with pytest.raises(ValueError, match="bar_open_utc"):
        eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=True, bar_close_utc=r0_end)
    with pytest.raises(ValueError, match="bar_close_utc"):
        eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=b1_end, bar_close_utc=False)
    with pytest.raises(ValueError, match="strictly <"):
        eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=b1_end, bar_close_utc=b1_end)
    with pytest.raises(ValueError, match="strictly <"):
        eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=r0_end, bar_close_utc=b1_end)


def test_bt7h_overlay_selection_containing_tier_priority_and_outer_boundary() -> None:
    """Contract: _select_active_zones_for_side ranks containing [bot, top] first, then
    outer-boundary primary zones, then strictly past-boundary fallback zones, keeping
    strictly-outside reference_price behavior unchanged.

    Defect caught: Containing active zone dropped in favor of primary/fallback, or wrong
    tier ordering between outer-boundary primary and past-boundary fallback zones.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    t_bounds = [t0]
    for _ in range(5):
        t_bounds.append(bucket_bounds(t_bounds[-1], "405m", root_symbol="MES")[1])

    def _mk(idx: int, kind: Literal["HIGH", "LOW"], bot: float, top: float) -> BT7HZone:
        ts_bar = t_bounds[idx]
        _, ts_close = bucket_bounds(ts_bar, "405m", root_symbol="MES")
        return BT7HZone(
            zone_id=f"z-{kind.lower()}-{idx}",
            kind=kind,
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.H25",
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=ts_bar,
            bar2_time_utc=ts_bar,
            activated_at_close_utc=ts_close,
            invalidated_at_close_utc=None,
            closed_by_bar_time_utc=None,
            bot=bot,
            mid=(bot + top) / 2.0,
            top=top,
            status="ACTIVE",
        )

    # LOW zones:
    # - fallback (bot > ref=3718.1): [3730, 3750] (mid 3740)
    # - containing (bot <= ref <= top, ref < mid): [3675.8, 3775.5] (mid 3725.65)
    # - primary (top < ref): [3625.8, 3663.8] (mid 3644.8), [3550.1, 3575.8] (mid 3562.95)
    low_zones = [
        _mk(0, "LOW", 3550.1, 3575.8),
        _mk(1, "LOW", 3625.8, 3663.8),
        _mk(2, "LOW", 3675.8, 3775.5),
        _mk(3, "LOW", 3730.0, 3750.0),
    ]
    low_boxes = bt7h_zones_to_overlay_boxes(
        low_zones,
        right_edge_time_utc=t_bounds[-1],
        reference_price=3718.1,
        max_active_per_side=2,
    )
    assert sorted(b["midpoint"] for b in low_boxes) == [
        pytest.approx(3644.8),
        pytest.approx(3725.65),
    ]

    # Boundary equality: reference_price == z.bot counts as containing for LOW,
    # and primary beats fallback when only 1 containing zone exists.
    low_boxes_eq = bt7h_zones_to_overlay_boxes(
        [
            _mk(0, "LOW", 3600.0, 3620.0),  # primary: mid 3610
            _mk(1, "LOW", 3718.1, 3750.0),  # containing at bot==ref: mid 3734.05
            # fallback (bot > ref): mid 3730 (closer mid, but fallback!)
            _mk(2, "LOW", 3720.0, 3740.0),
        ],
        right_edge_time_utc=t_bounds[-1],
        reference_price=3718.1,
        max_active_per_side=2,
    )
    assert sorted(b["midpoint"] for b in low_boxes_eq) == [
        pytest.approx(3610.0),
        pytest.approx(3734.05),
    ]

    # HIGH zones: containing > primary (bot > ref) > fallback (top < ref)
    high_zones = [
        _mk(0, "HIGH", 3800.0, 3830.0),  # primary: mid 3815
        _mk(1, "HIGH", 3750.0, 3780.0),  # primary: mid 3765
        _mk(2, "HIGH", 3690.0, 3730.0),  # containing (ref=3718 > mid=3710): mid 3710
        _mk(3, "HIGH", 3660.0, 3680.0),  # fallback (top < ref): mid 3670
    ]
    high_boxes = bt7h_zones_to_overlay_boxes(
        high_zones,
        right_edge_time_utc=t_bounds[-1],
        reference_price=3718.0,
        max_active_per_side=2,
    )
    assert sorted(b["midpoint"] for b in high_boxes) == [
        pytest.approx(3710.0),
        pytest.approx(3765.0),
    ]


def test_eligible_bt7h_break_zones_for_ltf_bar_bounds_and_cme_maintenance() -> None:
    """Contract: eligible_bt7h_break_zones_for_ltf_bar selects strictly post-activation zones
    with activated < invalidated and invalidated in {prev_bar_close_utc, bar_close_utc},
    including across CME 17:00->18:00 ET daily and weekend maintenance breaks, remaining
    strictly disjoint from eligible_bt7h_zones_for_ltf_bar.

    Defect caught: Missing POST_BREAK across CME maintenance breaks, missing CLOSE_BREAK on
    short 14:15-17:00 ET 405m bar, leaking same-bar gap zones or older dead zones.
    """
    # Friday 2025-01-17 07:30 ET (405m: 07:30->14:15 ET) & 14:15 ET (short: 14:15->17:00 ET)
    fri_morning_open = _et_ts(2025, 1, 17, 7, 30)
    _, fri_morning_end = bucket_bounds(fri_morning_open, "405m", root_symbol="MES")
    fri_pm_open = fri_morning_end  # 14:15 ET
    _, fri_pm_end = bucket_bounds(fri_pm_open, "405m", root_symbol="MES")
    assert fri_pm_end == _et_ts(2025, 1, 17, 17, 0)

    # Short 405m bar [14:15, 17:00) has 2 135m sub-candles: #1 [14:15, 16:30), #2 [16:30, 17:00)
    _, fri_sub1_end = bucket_bounds(fri_pm_open, "135m", root_symbol="MES")
    fri_sub2_open = fri_sub1_end
    _, fri_sub2_end = bucket_bounds(fri_sub2_open, "135m", root_symbol="MES")
    assert fri_sub2_end == fri_pm_end

    # Weekend maintenance break -> Sunday 2025-01-19 18:00 ET (#1 [18:00, 20:15))
    sun_open = _et_ts(2025, 1, 19, 18, 0)
    _, sun_sub1_end = bucket_bounds(sun_open, "135m", root_symbol="MES")

    def _zone(
        zid: str,
        kind: Literal["HIGH", "LOW"],
        activated: int,
        invalidated: int | None,
    ) -> BT7HZone:
        return BT7HZone(
            zone_id=zid,
            kind=kind,
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.H25",
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=fri_morning_open,
            bar2_time_utc=fri_morning_open,
            activated_at_close_utc=activated,
            invalidated_at_close_utc=invalidated,
            closed_by_bar_time_utc=fri_pm_open if invalidated is not None else None,
            bot=6000.0,
            mid=6010.0,
            top=6020.0,
            status="ACTIVE" if invalidated is None else "CLOSED",
        )

    earlier_act = _et_ts(2025, 1, 17, 0, 45)
    z_close_break_low = _zone("z-cb-low", "LOW", fri_morning_end, fri_pm_end)
    z_same_bar_gap = _zone("z-gap-same", "LOW", fri_pm_end, fri_pm_end)
    z_not_yet_active = _zone("z-not-yet-active", "LOW", fri_sub2_open + 60, fri_sub2_end)
    z_old_dead = _zone("z-old-dead", "HIGH", earlier_act, fri_morning_end)
    z_still_active = _zone("z-active", "HIGH", fri_morning_end, None)
    z_future = _zone("z-future", "LOW", sun_sub1_end, None)
    assert (
        fri_sub2_open
        < z_not_yet_active.activated_at_close_utc
        < (z_not_yet_active.invalidated_at_close_utc or 0)
        == fri_sub2_end
    )
    assert z_not_yet_active.closed_by_bar_time_utc is not None
    assert eligible_bt7h_break_zones_for_ltf_bar(
        [z_not_yet_active],
        prev_bar_close_utc=fri_sub1_end,
        bar_open_utc=fri_sub2_open,
        bar_close_utc=fri_sub2_end,
    ) == ([], [])
    zones = [z_close_break_low, z_same_bar_gap, z_old_dead, z_still_active, z_future]

    # On Friday #2 [16:30, 17:00) (prev_close = 16:30): z_close_break_low is CLOSE_BREAK
    rev_h2, rev_l2 = eligible_bt7h_zones_for_ltf_bar(
        zones, bar_open_utc=fri_sub2_open, bar_close_utc=fri_sub2_end
    )
    brk_h2, brk_l2 = eligible_bt7h_break_zones_for_ltf_bar(
        zones,
        prev_bar_close_utc=fri_sub1_end,
        bar_open_utc=fri_sub2_open,
        bar_close_utc=fri_sub2_end,
    )
    assert brk_h2 == []
    assert brk_l2 == [(z_close_break_low, "CLOSE_BREAK")]
    assert {z.zone_id for z in (*rev_h2, *rev_l2)}.isdisjoint(
        {z.zone_id for z, _ in (*brk_h2, *brk_l2)}
    )

    # Across weekend break on Sunday #1 [18:00, 20:15) (prev_close = Fri 17:00): POST_BREAK
    rev_hs, rev_ls = eligible_bt7h_zones_for_ltf_bar(
        zones, bar_open_utc=sun_open, bar_close_utc=sun_sub1_end
    )
    brk_hs, brk_ls = eligible_bt7h_break_zones_for_ltf_bar(
        zones,
        prev_bar_close_utc=fri_pm_end,
        bar_open_utc=sun_open,
        bar_close_utc=sun_sub1_end,
    )
    assert brk_hs == []
    assert brk_ls == [(z_close_break_low, "POST_BREAK")]
    assert {z.zone_id for z in (*rev_hs, *rev_ls)}.isdisjoint(
        {z.zone_id for z, _ in (*brk_hs, *brk_ls)}
    )

    # Validation checks
    with pytest.raises(ValueError, match="prev_bar_close_utc"):
        eligible_bt7h_break_zones_for_ltf_bar(
            zones, prev_bar_close_utc=True, bar_open_utc=sun_open, bar_close_utc=sun_sub1_end
        )
    with pytest.raises(ValueError, match="bar_open_utc"):
        eligible_bt7h_break_zones_for_ltf_bar(
            zones, prev_bar_close_utc=fri_pm_end, bar_open_utc=False, bar_close_utc=sun_sub1_end
        )
    with pytest.raises(ValueError, match="bar_close_utc"):
        eligible_bt7h_break_zones_for_ltf_bar(
            zones, prev_bar_close_utc=fri_pm_end, bar_open_utc=sun_open, bar_close_utc=True
        )
    with pytest.raises(ValueError, match="prev_bar_close_utc <= bar_open_utc < bar_close_utc"):
        eligible_bt7h_break_zones_for_ltf_bar(
            zones,
            prev_bar_close_utc=sun_open + 1,
            bar_open_utc=sun_open,
            bar_close_utc=sun_sub1_end,
        )
    with pytest.raises(ValueError, match="prev_bar_close_utc <= bar_open_utc < bar_close_utc"):
        eligible_bt7h_break_zones_for_ltf_bar(
            zones,
            prev_bar_close_utc=fri_pm_end,
            bar_open_utc=sun_sub1_end,
            bar_close_utc=sun_sub1_end,
        )


def test_eligible_bt7h_break_zones_rejects_gap_expired_unverified_zones() -> None:
    """Contract: eligible_bt7h_break_zones_for_ltf_bar must reject gap-expired unverified
    zones (invalidated_at_close_utc != None with closed_by_bar_time_utc=None) for both
    POST_BREAK and CLOSE_BREAK, while keeping actual 405m-closed zones eligible.

    Defect caught: compute_bt7h_zones_with_gaps._expire_active_at sets
    invalidated_at_close_utc=gap_close_utc with closed_by_bar_time_utc=None; omitting the
    closed_by_bar_time_utc is not None guard leaks false POST_BREAK / CLOSE_BREAK signals
    in historical scans.
    """
    fri_morning_open = _et_ts(2025, 1, 17, 7, 30)
    _, fri_morning_end = bucket_bounds(fri_morning_open, "405m", root_symbol="MES")
    fri_pm_open = fri_morning_end  # 14:15 ET
    _, fri_pm_end = bucket_bounds(fri_pm_open, "405m", root_symbol="MES")
    _, fri_sub1_end = bucket_bounds(fri_pm_open, "135m", root_symbol="MES")
    fri_sub2_open = fri_sub1_end
    _, fri_sub2_end = bucket_bounds(fri_sub2_open, "135m", root_symbol="MES")
    sun_open = _et_ts(2025, 1, 19, 18, 0)
    _, sun_sub1_end = bucket_bounds(sun_open, "135m", root_symbol="MES")

    def _make_closed_zone(
        zid: str,
        kind: Literal["HIGH", "LOW"],
        *,
        closed_by: int | None,
    ) -> BT7HZone:
        return BT7HZone(
            zone_id=zid,
            kind=kind,
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.H25",
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=fri_morning_open,
            bar2_time_utc=fri_morning_open,
            activated_at_close_utc=fri_morning_end,
            invalidated_at_close_utc=fri_pm_end,
            closed_by_bar_time_utc=closed_by,
            bot=6000.0,
            mid=6010.0,
            top=6020.0,
            status="CLOSED",
        )

    gap_low = _make_closed_zone("z-gap-low", "LOW", closed_by=None)
    gap_high = _make_closed_zone("z-gap-high", "HIGH", closed_by=None)
    real_low = _make_closed_zone("z-real-low", "LOW", closed_by=fri_pm_open)
    real_high = _make_closed_zone("z-real-high", "HIGH", closed_by=fri_pm_open)
    zones = [gap_low, gap_high, real_low, real_high]

    # CLOSE_BREAK on the 405m close 135m bar: only real 405m-closed zones are eligible.
    cb_highs, cb_lows = eligible_bt7h_break_zones_for_ltf_bar(
        zones,
        prev_bar_close_utc=fri_sub1_end,
        bar_open_utc=fri_sub2_open,
        bar_close_utc=fri_sub2_end,
    )
    assert cb_highs == [(real_high, "CLOSE_BREAK")]
    assert cb_lows == [(real_low, "CLOSE_BREAK")]

    # POST_BREAK on the first 135m bar after gap_close_utc: only real 405m-closed zones qualify.
    pb_highs, pb_lows = eligible_bt7h_break_zones_for_ltf_bar(
        zones,
        prev_bar_close_utc=fri_pm_end,
        bar_open_utc=sun_open,
        bar_close_utc=sun_sub1_end,
    )
    assert pb_highs == [(real_high, "POST_BREAK")]
    assert pb_lows == [(real_low, "POST_BREAK")]
