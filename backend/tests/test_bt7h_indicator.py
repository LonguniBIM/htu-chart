"""Unit tests for pure BT_7H 405m state machine and causal overlay projection."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.engine.bt7h import (
    BT7H_CALCULATION_VERSION,
    BT7HState,
    BT7HZone,
    active_bt7h_zones_at,
    bt7h_zones_to_overlay_boxes,
    compute_bt7h_zone_id,
    compute_bt7h_zones,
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
    """Contract: BT_7H_LOW bridges gaps, survives wick sweeps, and closes on close < mid.

    Defect caught: Using bar2.open alone instead of min(bar1.close, bar2.open), closing on wick
    sweeps, or computing close times with naive +24300 instead of Globex bucket_bounds.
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
        # Gap-forming Red bar1 closing at 5990.0 (truncated Friday afternoon session)
        _bar(t_fri_1415, 6006.0, 6007.0, 5988.0, 5990.0),
        # Weekend gap up to 5996.0 -> Green bar2 closing at 6010.0
        # bot = min(5990.0, 5996.0) = 5990.0, top = 6010.0, mid = 6000.0
        _bar(t_sun_1800, 5996.0, 6012.0, 5994.0, 6010.0),
        # Wick sweep BELOW bot (5985.0 < 5990.0), close at exact mid (6000.0) -> stays ACTIVE
        _bar(t_mon_0045, 6009.0, 6010.0, 5985.0, 6000.0),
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
    # [t_fri_1415, t_sun_1800] opens LOW; [t_sun_1800, t_mon_0045] opens HIGH.
    low_active = [item for item in active_zones if item.kind == "LOW"]
    assert len(low_active) == 1
    z = low_active[0]
    assert z.kind == "LOW"
    assert z.status == "ACTIVE"
    assert z.bar1_time_utc == t_fri_1415
    assert z.bar2_time_utc == t_sun_1800
    assert z.bot == pytest.approx(5990.0)
    assert z.top == pytest.approx(6010.0)
    assert z.mid == pytest.approx(6000.0)
    assert z.activated_at_close_utc == bucket_bounds(t_sun_1800, "405m", root_symbol="MES")[1]
    assert z.invalidated_at_close_utc is None
    assert z.closed_by_bar_time_utc is None

    # Now close t_mon_0730 with close=5999.75 < mid (6000.0) -> CLOSED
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
    # First LOW zone closed at t_mon_0730; [t_mon_0730 (Red), t_mon_1415 (Green)] opens next LOW.
    low_zones = [item for item in closed_zones if item.kind == "LOW"]
    assert len(low_zones) == 2
    first_low = low_zones[0]
    assert first_low.zone_id == z.zone_id
    assert first_low.status == "CLOSED"
    assert first_low.closed_by_bar_time_utc == t_mon_0730
    expected_close_end = bucket_bounds(t_mon_0730, "405m", root_symbol="MES")[1]
    assert first_low.invalidated_at_close_utc == expected_close_end

    # Verify second LOW started immediately from [t_mon_0730, t_mon_1415]
    second_low = low_zones[1]
    assert second_low.status == "ACTIVE"
    assert second_low.bar1_time_utc == t_mon_0730
    assert second_low.bar2_time_utc == t_mon_1415
    # t_mon_1415 is [14:15, 17:00) -> bucket_bounds end is 17:00 ET, strictly < t_mon_1415 + 24300
    expected_mon_1415_end = _et_ts(2025, 1, 13, 17, 0)
    assert second_low.activated_at_close_utc == expected_mon_1415_end
    assert second_low.activated_at_close_utc != t_mon_1415 + 24300


def test_bt7h_high_symmetry_and_independent_tracks() -> None:
    """Contract: BT_7H_HIGH uses max(bar1.close, bar2.open)..bar2.close with independent tracks.

    Defect caught: Asymmetric HIGH math or cross-track interference when closing/opening on one bar.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    t1 = _et_ts(2025, 1, 14, 0, 45)
    t2 = _et_ts(2025, 1, 14, 7, 30)
    t3 = _et_ts(2025, 1, 14, 14, 15)

    bars = [
        # Green bar1 closing at 6010.0 (doji close == open counts as Green)
        _bar(t0, 6010.0, 6012.0, 6005.0, 6010.0),
        # Gap down open=6008.0 (< bar1.close=6010.0), Red bar2 closing at 6000.0
        # HIGH: top = max(6010.0, 6008.0) = 6010.0, bot = 6000.0, mid = 6005.0
        _bar(t1, 6008.0, 6009.0, 5998.0, 6000.0),
        # Wick above top (6015.0) while closing at exact mid (6005.0) -> HIGH stays ACTIVE,
        # and [t1(Red), t2(Green)] opens a LOW zone simultaneously.
        _bar(t2, 6005.0, 6015.0, 6000.0, 6005.0),
        # Close 6005.25 > 6005.0 -> closes HIGH; still >= LOW mid (6002.5) -> LOW stays ACTIVE
        _bar(t3, 6004.0, 6008.0, 6003.0, 6005.25),
    ]

    zones = compute_bt7h_zones(bars, contract_id="CON.F.US.MES.H25", root_symbol="MES")
    high_z = [z for z in zones if z.kind == "HIGH"][0]
    low_z = [z for z in zones if z.kind == "LOW"][0]

    assert high_z.top == pytest.approx(6010.0)
    assert high_z.bot == pytest.approx(6000.0)
    assert high_z.mid == pytest.approx(6005.0)
    assert high_z.status == "CLOSED"
    assert high_z.closed_by_bar_time_utc == t3
    assert high_z.invalidated_at_close_utc == bucket_bounds(t3, "405m", root_symbol="MES")[1]

    assert low_z.status == "ACTIVE"
    assert low_z.bot == pytest.approx(6000.0)
    assert low_z.top == pytest.approx(6005.0)
    assert low_z.mid == pytest.approx(6002.5)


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
        _bar(t0, 6020.0, 6022.0, 6008.0, 6010.0),  # Red
        _bar(t1, 6011.0, 6025.0, 6010.0, 6023.0),  # Green -> opens LOW [6010, 6023], mid 6016.5
        _bar(t2, 6022.0, 6024.0, 6017.0, 6018.0),  # Red -> opens HIGH [6018, 6023], mid 6020.5
        _bar(t3, 6018.0, 6019.0, 6012.0, 6014.0),  # Red -> closes LOW (< 6016.5)
        _bar(t4, 6014.0, 6028.0, 6013.0, 6026.0),  # Green -> closes HIGH (> 6020.5), opens LOW
        _bar(t5, 6026.0, 6027.0, 6019.0, 6021.0),  # Red -> opens HIGH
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
        bar1_time_utc=t0,
        bar2_time_utc=t1,
    )
    id_live = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t0,
        bar2_time_utc=t1,
    )
    id_other_cid = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MNQ.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t0,
        bar2_time_utc=t1,
    )
    id_other_provider = compute_bt7h_zone_id(
        provider="other_feed",
        live_mode=False,
        contract_id="CON.F.US.MES.H25",
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=t0,
        bar2_time_utc=t1,
    )
    id_other_version = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.H25",
        calculation_version="bt7h_v2",
        kind="LOW",
        bar1_time_utc=t0,
        bar2_time_utc=t1,
    )
    assert id_sim == full_zones[0].zone_id
    assert len({id_sim, id_live, id_other_cid, id_other_provider, id_other_version}) == 5


def test_bt7h_active_zones_half_open_close_causality_and_overlay_projection() -> None:
    """Contract: active_bt7h_zones_at enforces [activated_at_close_utc, invalidated_at_close_utc)
    and bt7h_zones_to_overlay_boxes emits #a855f7 boxes with bar2 anchor & close detected_at_time.

    Defect caught: Revealing zone at bar2_time_utc bar-open before close, or keeping closed zone
    active at invalidated_at_close_utc.
    """
    t0 = _et_ts(2025, 1, 15, 18, 0)
    t1 = _et_ts(2025, 1, 16, 0, 45)
    t2 = _et_ts(2025, 1, 16, 7, 30)

    bars = [
        _bar(t0, 6020.0, 6021.0, 6009.0, 6010.0),  # Red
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

    # Overlay boxes & RuleSpec integration
    boxes = bt7h_zones_to_overlay_boxes(zones, right_edge_time_utc=t2 + 900)
    assert len(boxes) == 2
    low_box = [b for b in boxes if b["kind"] == "bt7h_low"][0]
    high_box = [b for b in boxes if b["kind"] == "bt7h_high"][0]

    assert low_box["direction"] == "bullish"
    assert low_box["start_time"] == t1
    assert low_box["end_time"] == t2
    assert low_box["detected_at_time"] == low_z.activated_at_close_utc
    assert low_box["invalidated_at_close_utc"] == low_z.invalidated_at_close_utc
    assert low_box["source_bar_refs"] == [t0, t1]
    assert low_box["invalidated"] is True
    assert low_box["history_truncated"] is False
    assert low_box["color"] == "#a855f7"
    assert low_box["midpoint"] == pytest.approx(6016.0)

    assert high_box["direction"] == "bearish"
    assert high_box["start_time"] == t2
    assert high_box["end_time"] == t2 + 900
    assert high_box["detected_at_time"] == high_z.activated_at_close_utc
    assert high_box["invalidated_at_close_utc"] is None
    assert high_box["invalidated"] is False
    assert high_box["history_truncated"] is False
    assert high_box["color"] == "#a855f7"

    # RuleSpec validation + show_closed=False + history_truncated / initial_state propagation
    spec = validate_rule_spec(
        {
            "name": "BT_7H Test",
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": False},
        }
    )
    active_only = evaluate_rule_spec(
        spec,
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
        spec,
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
