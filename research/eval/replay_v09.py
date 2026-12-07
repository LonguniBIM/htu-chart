"""WP3C IG-06 / V09: Parallel dual historical replay (legacy_v1_1650 vs topstep_50k_combine_dll1000_v1) (SPEC §7.3)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from research.archive.config import ensure_backend_engine_on_path
from research.features.policies import PolicyDefinitionRecord
from research.sim.engine import (
    ActionOutcomeRecord,
    StopAnchorPlan,
    TradeDirection,
    simulate_single_action,
)
from research.sim.profiles import (
    AccountCostProfile,
    build_topstep_50k_combine_profile,
    compute_effective_flatten_utc,
)

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

PROFILE_ID_LEGACY_V1_1650 = "legacy_v1_1650"
V09_PROVENANCE_LABEL = "PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION"


def build_legacy_v1_1650_profile(*, created_at_utc: int = 0) -> AccountCostProfile:
    """Historical V09-only legacy profile (16:50 ET cutoff, DLL disabled; SPEC §6.1, §7.3)."""
    return AccountCostProfile(
        profile_id=PROFILE_ID_LEGACY_V1_1650,
        program_name="Legacy V09 Historical Diagnostic Profile (16:50 ET, DLL Off)",
        starting_balance=50_000.0,
        dll_enabled=False,
        dll_dollars=1_000.0,
        mll_dollars=2_000.0,
        account_max_contracts=50,
        account_official_close_et="16:55",
        account_liquidation_start_et="16:50",
        operational_buffer_sec=0,
        risk_budget_dollars=250.0,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        round_turn_fees={
            "MES": 1.22,
            "MNQ": 1.22,
            "MYM": 1.22,
            "MGC": 1.92,
        },
        created_at_utc=created_at_utc,
    )


@dataclass(frozen=True)
class HistoricalReplayTradeFixture:
    """Single archived historical trade input for V09 dual replay."""

    opportunity_id: str
    event_id: str
    root_symbol: str
    contract_id: str
    entry_timeframe: str
    direction: TradeDirection
    stop_plan: StopAnchorPlan
    rr_target: float
    decision_time_utc: int
    order_eligible_utc: int
    bars_1m: tuple[OHLCVBar, ...]
    expected_legacy_pnl_dollars: float | None = None
    expected_legacy_exit_reason: str | None = None


@dataclass(frozen=True)
class DenominatorAudit:
    """Explicit NEW-02 / F16 denominator reconciliation (e.g., 25 - 5 + 1 = 21)."""

    raw_signal_count: int
    excluded_count: int
    reconciled_overlap_adjust: int
    expected_denominator: int
    computed_denominator: int
    matches: bool


def audit_new02_denominator(
    *,
    raw_signal_count: int,
    excluded_count: int,
    reconciled_overlap_adjust: int,
    expected_denominator: int,
) -> DenominatorAudit:
    computed = int(raw_signal_count) - int(excluded_count) + int(reconciled_overlap_adjust)
    return DenominatorAudit(
        raw_signal_count=int(raw_signal_count),
        excluded_count=int(excluded_count),
        reconciled_overlap_adjust=int(reconciled_overlap_adjust),
        expected_denominator=int(expected_denominator),
        computed_denominator=computed,
        matches=(computed == int(expected_denominator)),
    )


@dataclass(frozen=True)
class HistoricalClaimReference:
    """Archived scratch claim target strictly tagged PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION."""

    claim_id: str
    source_bundle_sha256: str
    expected_filled_trades: int
    expected_wins: int
    expected_net_pnl_dollars: float
    denominator_audit: DenominatorAudit
    pnl_tolerance_dollars: float = 2.0
    provenance_label: str = V09_PROVENANCE_LABEL


@dataclass(frozen=True)
class ProfileReplaySummary:
    """Aggregated replay statistics for one account cost profile."""

    profile_id: str
    total_fixtures: int
    filled_count: int
    wins: int
    wr_fraction: float | None
    total_net_pnl_dollars: float
    data_unresolved_count: int
    outcomes: tuple[ActionOutcomeRecord, ...]


@dataclass(frozen=True)
class DualReplayRowDelta:
    """Row-level comparison between legacy_v1_1650, confirmed active profile, and scratch expectation."""

    event_id: str
    legacy_status: str
    legacy_exit_reason: str
    legacy_net_pnl: float | None
    active_status: str
    active_exit_reason: str
    active_net_pnl: float | None
    expected_legacy_pnl: float | None
    legacy_vs_expected_delta: float | None
    legacy_vs_active_delta: float | None
    cutoff_divergence: bool


@dataclass(frozen=True)
class V09DualReplayReport:
    """Complete honest V09 parallel historical replay diagnostic report (IG-06)."""

    claim_id: str
    source_bundle_sha256: str
    provenance_label: str
    reproduction_status: Literal["REPRODUCED", "NOT_REPRODUCED"]
    blocks_fresh_shadow_capture: Literal[False]
    denominator_audit: DenominatorAudit
    legacy_summary: ProfileReplaySummary
    active_summary: ProfileReplaySummary
    cutoff_divergence_count: int
    row_deltas: tuple[DualReplayRowDelta, ...]
    mismatch_reasons: tuple[str, ...]
    report_sha256: str
    created_at_utc: int

    def to_evaluation_run_dict(self, *, eval_run_id: str, campaign_id: str, policy_id: str) -> dict[str, Any]:
        summary_payload = {
            "claim_id": self.claim_id,
            "source_bundle_sha256": self.source_bundle_sha256,
            "provenance_label": self.provenance_label,
            "reproduction_status": self.reproduction_status,
            "blocks_fresh_shadow_capture": self.blocks_fresh_shadow_capture,
            "legacy_filled": self.legacy_summary.filled_count,
            "legacy_net_pnl": self.legacy_summary.total_net_pnl_dollars,
            "active_filled": self.active_summary.filled_count,
            "active_net_pnl": self.active_summary.total_net_pnl_dollars,
            "cutoff_divergence_count": self.cutoff_divergence_count,
            "mismatch_reasons": list(self.mismatch_reasons),
            "report_sha256": self.report_sha256,
        }
        return {
            "eval_run_id": eval_run_id,
            "campaign_id": campaign_id,
            "run_kind": "V09_HISTORICAL_REPLAY",
            "champion_policy_id": policy_id,
            "challenger_policy_id": None,
            "outcome_status": self.reproduction_status,
            "n_groups": self.legacy_summary.total_fixtures,
            "pbo_value": None,
            "pbo_status": "NOT_ESTIMABLE",
            "psi_value": None,
            "psi_status": "NOT_ESTIMABLE",
            "summary_json": json.dumps(summary_payload, sort_keys=True),
            "created_at_utc": self.created_at_utc,
        }


def _summarize_outcomes(profile_id: str, outcomes: Sequence[ActionOutcomeRecord]) -> ProfileReplaySummary:
    filled = [o for o in outcomes if o.outcome_status in {"FILLED", "FILLED_CLOSED"}]
    unresolved = [o for o in outcomes if o.outcome_status == "DATA_UNRESOLVED"]
    wins = sum(1 for o in filled if o.net_pnl_dollars is not None and o.net_pnl_dollars > 0.0)
    total_pnl = sum(float(o.net_pnl_dollars) for o in filled if o.net_pnl_dollars is not None)
    wr = (wins / float(len(filled))) if filled else None
    return ProfileReplaySummary(
        profile_id=profile_id,
        total_fixtures=len(outcomes),
        filled_count=len(filled),
        wins=wins,
        wr_fraction=round(wr, 6) if wr is not None else None,
        total_net_pnl_dollars=round(total_pnl, 4),
        data_unresolved_count=len(unresolved),
        outcomes=tuple(outcomes),
    )


def run_v09_dual_historical_replay(
    *,
    campaign_id: str,
    policy: PolicyDefinitionRecord,
    fixtures: Sequence[HistoricalReplayTradeFixture],
    claim_reference: HistoricalClaimReference,
    legacy_profile: AccountCostProfile | None = None,
    active_profile: AccountCostProfile | None = None,
    now_utc: int | None = None,
) -> V09DualReplayReport:
    """Execute dual replay under legacy_v1_1650 and topstep_50k_combine_dll1000_v1 (IG-06 / V09).

    Records honest REPRODUCED or NOT_REPRODUCED strictly under
    PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION without ever blocking WP5A shadow collection.
    """
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    leg_prof = legacy_profile or build_legacy_v1_1650_profile(created_at_utc=ts)
    act_prof = active_profile or build_topstep_50k_combine_profile(created_at_utc=ts)

    legacy_outcomes: list[ActionOutcomeRecord] = []
    active_outcomes: list[ActionOutcomeRecord] = []
    row_deltas: list[DualReplayRowDelta] = []
    per_row_mismatches: list[str] = []
    cutoff_div_count = 0

    for fx in fixtures:
        eff_leg = compute_effective_flatten_utc(
            ts_utc=fx.order_eligible_utc,
            profile=leg_prof,
            root_symbol=fx.root_symbol,
        )
        eff_act = compute_effective_flatten_utc(
            ts_utc=fx.order_eligible_utc,
            profile=act_prof,
            root_symbol=fx.root_symbol,
        )

        out_leg = simulate_single_action(
            campaign_id=campaign_id,
            run_id=f"v09_legacy_{claim_reference.claim_id}",
            opportunity_id=fx.opportunity_id,
            event_id=fx.event_id,
            policy=policy,
            profile=leg_prof,
            provider="topstepx",
            live_mode=False,
            contract_id=fx.contract_id,
            source_kind="native",
            root_symbol=fx.root_symbol,
            entry_timeframe=fx.entry_timeframe,
            direction=fx.direction,
            stop_plan=fx.stop_plan,
            rr_target=fx.rr_target,
            decision_time_utc=fx.decision_time_utc,
            order_eligible_utc=fx.order_eligible_utc,
            processing_delay_sec=0,
            effective_flatten_utc=eff_leg,
            bars_1m=fx.bars_1m,
            now_utc=ts,
        )
        out_act = simulate_single_action(
            campaign_id=campaign_id,
            run_id=f"v09_active_{claim_reference.claim_id}",
            opportunity_id=fx.opportunity_id,
            event_id=fx.event_id,
            policy=policy,
            profile=act_prof,
            provider="topstepx",
            live_mode=False,
            contract_id=fx.contract_id,
            source_kind="native",
            root_symbol=fx.root_symbol,
            entry_timeframe=fx.entry_timeframe,
            direction=fx.direction,
            stop_plan=fx.stop_plan,
            rr_target=fx.rr_target,
            decision_time_utc=fx.decision_time_utc,
            order_eligible_utc=fx.order_eligible_utc,
            processing_delay_sec=0,
            effective_flatten_utc=eff_act,
            bars_1m=fx.bars_1m,
            now_utc=ts,
        )

        legacy_outcomes.append(out_leg)
        active_outcomes.append(out_act)

        leg_vs_exp = (
            round(out_leg.net_pnl_dollars - fx.expected_legacy_pnl_dollars, 4)
            if (out_leg.net_pnl_dollars is not None and fx.expected_legacy_pnl_dollars is not None)
            else None
        )
        leg_vs_act = (
            round(out_leg.net_pnl_dollars - out_act.net_pnl_dollars, 4)
            if (out_leg.net_pnl_dollars is not None and out_act.net_pnl_dollars is not None)
            else None
        )
        cutoff_div = (
            out_leg.exit_reason != out_act.exit_reason
            or out_leg.outcome_status != out_act.outcome_status
            or (leg_vs_act is not None and abs(leg_vs_act) > 1e-6)
        )
        if cutoff_div:
            cutoff_div_count += 1

        if (
            fx.expected_legacy_exit_reason is not None
            and out_leg.exit_reason != fx.expected_legacy_exit_reason
        ):
            per_row_mismatches.append(
                f"Fixture {fx.event_id} legacy exit_reason {out_leg.exit_reason!r} "
                f"!= expected {fx.expected_legacy_exit_reason!r}"
            )

        row_deltas.append(
            DualReplayRowDelta(
                event_id=fx.event_id,
                legacy_status=out_leg.outcome_status,
                legacy_exit_reason=out_leg.exit_reason,
                legacy_net_pnl=out_leg.net_pnl_dollars,
                active_status=out_act.outcome_status,
                active_exit_reason=out_act.exit_reason,
                active_net_pnl=out_act.net_pnl_dollars,
                expected_legacy_pnl=fx.expected_legacy_pnl_dollars,
                legacy_vs_expected_delta=leg_vs_exp,
                legacy_vs_active_delta=leg_vs_act,
                cutoff_divergence=cutoff_div,
            )
        )

    leg_sum = _summarize_outcomes(leg_prof.profile_id, legacy_outcomes)
    act_sum = _summarize_outcomes(act_prof.profile_id, active_outcomes)

    mismatches: list[str] = []
    if not claim_reference.denominator_audit.matches:
        mismatches.append(
            f"Denominator audit mismatch: computed={claim_reference.denominator_audit.computed_denominator} "
            f"!= expected={claim_reference.denominator_audit.expected_denominator}"
        )
    if leg_sum.data_unresolved_count > 0:
        mismatches.append(f"Legacy replay has {leg_sum.data_unresolved_count} DATA_UNRESOLVED fixtures")
    if leg_sum.filled_count != claim_reference.expected_filled_trades:
        mismatches.append(
            f"Legacy filled count {leg_sum.filled_count} != expected {claim_reference.expected_filled_trades}"
        )
    if leg_sum.wins != claim_reference.expected_wins:
        mismatches.append(
            f"Legacy win count {leg_sum.wins} != expected {claim_reference.expected_wins}"
        )
    pnl_diff = abs(leg_sum.total_net_pnl_dollars - claim_reference.expected_net_pnl_dollars)
    if pnl_diff > claim_reference.pnl_tolerance_dollars:
        mismatches.append(
            f"Legacy net PnL {leg_sum.total_net_pnl_dollars:.2f} deviates from expected "
            f"{claim_reference.expected_net_pnl_dollars:.2f} by {pnl_diff:.2f} > tolerance "
            f"{claim_reference.pnl_tolerance_dollars:.2f}"
        )
    mismatches.extend(per_row_mismatches)

    status: Literal["REPRODUCED", "NOT_REPRODUCED"] = (
        "REPRODUCED" if not mismatches else "NOT_REPRODUCED"
    )
    hash_payload = json.dumps(
        {
            "claim_id": claim_reference.claim_id,
            "source_bundle_sha256": claim_reference.source_bundle_sha256,
            "reproduction_status": status,
            "legacy_pnl": leg_sum.total_net_pnl_dollars,
            "active_pnl": act_sum.total_net_pnl_dollars,
            "cutoff_divergence_count": cutoff_div_count,
            "mismatches": mismatches,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    report_sha = hashlib.sha256(hash_payload.encode("utf-8")).hexdigest()

    return V09DualReplayReport(
        claim_id=claim_reference.claim_id,
        source_bundle_sha256=claim_reference.source_bundle_sha256,
        provenance_label=V09_PROVENANCE_LABEL,
        reproduction_status=status,
        blocks_fresh_shadow_capture=False,
        denominator_audit=claim_reference.denominator_audit,
        legacy_summary=leg_sum,
        active_summary=act_sum,
        cutoff_divergence_count=cutoff_div_count,
        row_deltas=tuple(row_deltas),
        mismatch_reasons=tuple(mismatches),
        report_sha256=report_sha,
        created_at_utc=ts,
    )
