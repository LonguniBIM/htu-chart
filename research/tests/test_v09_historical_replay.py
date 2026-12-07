"""WP3C IG-06 / V09 tests: dual replay legacy_v1_1650 vs topstep_50k_combine_dll1000_v1, honest REPRODUCED / NOT_REPRODUCED."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from research.archive.config import ensure_backend_engine_on_path
from research.eval.replay_v09 import (
    PROFILE_ID_LEGACY_V1_1650,
    V09_PROVENANCE_LABEL,
    HistoricalClaimReference,
    HistoricalReplayTradeFixture,
    audit_new02_denominator,
    build_legacy_v1_1650_profile,
    run_v09_dual_historical_replay,
)
from research.features.policies import (
    POLICY_ID_CHAMPION_PURE_135M,
    build_default_policy_records,
)
from research.sim.engine import compute_135m_atr_stop_plan
from research.sim.profiles import PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _et_ts(y: int, m: int, d: int, hh: int, mm: int) -> int:
    return int(datetime(y, m, d, hh, mm, 0, tzinfo=NY_TZ).astimezone(UTC).timestamp())


def _bar(t: int, o: float, h: float, l_px: float, c: float) -> OHLCVBar:
    return OHLCVBar(time=t, open=o, high=h, low=l_px, close=c, volume=50.0, is_closed=True)


def _champion_policy():
    return {p.policy_id: p for p in build_default_policy_records(now_utc=1796600000)}[
        POLICY_ID_CHAMPION_PURE_135M
    ]


def test_v09_dual_replay_reproduced_and_cutoff_divergence_1650_vs_1605() -> None:
    """V09 reproduces legacy_v1_1650 claim while honestly exposing 16:05 ET vs 16:50 ET cutoff divergence."""
    pol = _champion_policy()
    stop_plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)

    # Trade enters at 15:50 ET; at 16:05 ET price is flat (active flattens ~0 / small loss),
    # while at 16:30 ET price hits 2.0R TP (legacy 16:50 ET wins!).
    t_enter = _et_ts(2026, 12, 8, 15, 50)
    t_1605 = _et_ts(2026, 12, 8, 16, 5)
    t_1630 = _et_ts(2026, 12, 8, 16, 30)
    t_1650 = _et_ts(2026, 12, 8, 16, 50)

    bars = (
        _bar(t_enter, 6000.0, 6000.5, 5999.75, 6000.25),
        _bar(t_1605, 6000.25, 6000.5, 6000.0, 6000.25),
        _bar(t_1630, 6000.5, 6006.0, 6000.25, 6005.5),  # hits TP cleanly before 16:50 ET
        _bar(t_1650, 6005.5, 6005.75, 6005.0, 6005.25),
    )

    fx = HistoricalReplayTradeFixture(
        opportunity_id="opp_v09_1",
        event_id="ev_v09_1",
        root_symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=stop_plan,
        rr_target=2.0,
        decision_time_utc=t_enter,
        order_eligible_utc=t_enter,
        bars_1m=bars,
    )

    # First verify NEW-02 25 - 5 + 1 = 21 denominator arithmetic helper
    denom_21 = audit_new02_denominator(
        raw_signal_count=25,
        excluded_count=5,
        reconciled_overlap_adjust=1,
        expected_denominator=21,
    )
    assert denom_21.matches is True
    assert denom_21.computed_denominator == 21

    # Independently calculated scalar expected legacy net PnL:
    # 18 contracts * (18 TP ticks * $1.25/tick - $1.22 RT commission) = 18 * 21.28 = $383.04
    denom_1 = audit_new02_denominator(
        raw_signal_count=1,
        excluded_count=0,
        reconciled_overlap_adjust=0,
        expected_denominator=1,
    )
    strict_claim = HistoricalClaimReference(
        claim_id="claim_v09_repro_strict",
        source_bundle_sha256="a" * 64,
        expected_filled_trades=1,
        expected_wins=1,
        expected_net_pnl_dollars=383.04,
        denominator_audit=denom_1,
        pnl_tolerance_dollars=0.01,
    )
    report = run_v09_dual_historical_replay(
        campaign_id="camp_v09",
        policy=pol,
        fixtures=[fx],
        claim_reference=strict_claim,
        now_utc=1796600000,
    )
    assert report.reproduction_status == "REPRODUCED"
    assert report.legacy_summary.total_net_pnl_dollars == pytest.approx(383.04)
    assert report.provenance_label == V09_PROVENANCE_LABEL
    assert report.blocks_fresh_shadow_capture is False
    assert report.legacy_summary.profile_id == PROFILE_ID_LEGACY_V1_1650
    assert report.active_summary.profile_id == PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1
    assert report.cutoff_divergence_count == 1
    assert report.row_deltas[0].legacy_exit_reason == "TAKE_PROFIT"
    assert report.row_deltas[0].active_exit_reason == "TIME_FLATTEN"
    assert report.legacy_summary.total_net_pnl_dollars > report.active_summary.total_net_pnl_dollars

    erun = report.to_evaluation_run_dict(
        eval_run_id="erun_v09_1",
        campaign_id="camp_v09",
        policy_id=POLICY_ID_CHAMPION_PURE_135M,
    )
    assert erun["run_kind"] == "V09_HISTORICAL_REPLAY"
    assert erun["outcome_status"] == "REPRODUCED"


def test_v09_honest_not_reproduced_never_blocks_fresh_shadow_capture() -> None:
    """When archived claim PnL/wins do not match deterministic physics, V09 emits NOT_REPRODUCED cleanly."""
    pol = _champion_policy()
    assert build_legacy_v1_1650_profile().dll_enabled is False
    stop_plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)

    t_enter = _et_ts(2026, 12, 8, 10, 0)
    t_sl = _et_ts(2026, 12, 8, 10, 5)
    t_flat = _et_ts(2026, 12, 8, 16, 5)

    bars = (
        _bar(t_enter, 6000.0, 6000.25, 5999.75, 6000.0),
        _bar(t_sl, 5999.5, 5999.75, 5996.0, 5997.0),  # hits SL
        _bar(t_flat, 5997.0, 5997.25, 5996.75, 5997.0),
    )
    fx = HistoricalReplayTradeFixture(
        opportunity_id="opp_v09_loss",
        event_id="ev_v09_loss",
        root_symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=stop_plan,
        rr_target=2.0,
        decision_time_utc=t_enter,
        order_eligible_utc=t_enter,
        bars_1m=bars,
        expected_legacy_pnl_dollars=500.0,  # Inflated scratch claim vs actual SL loss
    )

    claim = HistoricalClaimReference(
        claim_id="claim_v09_mismatch",
        source_bundle_sha256="b" * 64,
        expected_filled_trades=1,
        expected_wins=1,
        expected_net_pnl_dollars=500.0,
        denominator_audit=audit_new02_denominator(
            raw_signal_count=25,
            excluded_count=5,
            reconciled_overlap_adjust=1,
            expected_denominator=21,
        ),
        pnl_tolerance_dollars=2.0,
    )

    report = run_v09_dual_historical_replay(
        campaign_id="camp_v09",
        policy=pol,
        fixtures=[fx],
        claim_reference=claim,
        now_utc=1796600000,
    )
    assert report.reproduction_status == "NOT_REPRODUCED"
    assert report.provenance_label == V09_PROVENANCE_LABEL
    assert report.blocks_fresh_shadow_capture is False
    assert len(report.mismatch_reasons) >= 2
    assert report.row_deltas[0].legacy_vs_expected_delta is not None
    assert report.row_deltas[0].legacy_vs_expected_delta < -500.0


def test_v09_expected_legacy_exit_reason_mismatch_triggers_not_reproduced() -> None:
    """P1-005: Mismatch between HistoricalReplayTradeFixture.expected_legacy_exit_reason and actual exit_reason triggers NOT_REPRODUCED."""
    pol = _champion_policy()
    stop_plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)

    t_enter = _et_ts(2026, 12, 8, 15, 50)
    t_1630 = _et_ts(2026, 12, 8, 16, 30)
    bars = (
        _bar(t_enter, 6000.0, 6000.5, 5999.75, 6000.25),
        _bar(t_1630, 6000.5, 6006.0, 6000.25, 6005.5),  # hits TAKE_PROFIT cleanly
    )
    fx = HistoricalReplayTradeFixture(
        opportunity_id="opp_v09_exit_mismatch",
        event_id="ev_v09_exit_mismatch",
        root_symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=stop_plan,
        rr_target=2.0,
        decision_time_utc=t_enter,
        order_eligible_utc=t_enter,
        bars_1m=bars,
        expected_legacy_pnl_dollars=383.04,
        expected_legacy_exit_reason="STOP_LOSS",
    )
    claim = HistoricalClaimReference(
        claim_id="claim_v09_exit_reason",
        source_bundle_sha256="c" * 64,
        expected_filled_trades=1,
        expected_wins=1,
        expected_net_pnl_dollars=383.04,
        denominator_audit=audit_new02_denominator(
            raw_signal_count=1,
            excluded_count=0,
            reconciled_overlap_adjust=0,
            expected_denominator=1,
        ),
        pnl_tolerance_dollars=0.01,
    )

    report = run_v09_dual_historical_replay(
        campaign_id="camp_v09",
        policy=pol,
        fixtures=[fx],
        claim_reference=claim,
        now_utc=1796600000,
    )
    assert report.reproduction_status == "NOT_REPRODUCED"
    assert any("STOP_LOSS" in r and "TAKE_PROFIT" in r for r in report.mismatch_reasons)
