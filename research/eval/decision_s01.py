"""WP5A-Decision S01: Predeclared 1-look paired block ablations (Holm alpha=0.10) & Option A conjunction (SPEC §7.4)."""

from __future__ import annotations

import itertools
import json
import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from research.eval.campaign import (
    CampaignEligibilityPolicy,
    CampaignGovernanceError,
    CommonUniverseAudit,
    OpportunityOutcomeRow,
    OptionAMetrics,
    compute_option_a_metrics,
    evaluate_common_universe_missingness,
    evaluate_option_a_truth_case,
    filter_clean_oos_records,
)

S01_MIN_GROUPS = 30
S01_MIN_FILLED_TRADES = 30
S01_MIN_ACTIVE_WEEKS = 8
S01_MIN_PER_CLASS_OBS = 8
S01_MIN_PAIRED_BLOCKS = 10


class ConfirmatoryLookExhaustedError(CampaignGovernanceError):
    """Raised when a campaign attempts more than 1 predeclared confirmatory S01 look."""


@dataclass(frozen=True)
class S01ReadinessCheck:
    """Readiness floor audit for S01 Rule Challenger decision (SPEC §7.4 table)."""

    passed: bool
    n_groups: int
    champion_filled_trades: int
    active_weeks: int
    champion_wins: int
    champion_losses: int
    paired_blocks: int
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class ChallengerAblationInput:
    """Complete predeclared challenger arm input for S01 paired block ablation."""

    challenger_policy_id: str
    challenger_rows: tuple[OpportunityOutcomeRow, ...]
    cost_stress_2x_survived: bool
    ambiguity_100pct_survived: bool
    dll_breach_count: int
    mll_blown: bool


@dataclass(frozen=True)
class S01ChallengerDecision:
    """Decision record for one challenger arm in an S01 paired block family."""

    challenger_policy_id: str
    outcome_status: Literal["STATISTICALLY_ELIGIBLE", "REJECTED", "INSUFFICIENT_EVIDENCE"]
    n_paired_blocks: int
    mean_block_diff_dollars: float | None
    raw_p_value: float | None
    holm_adjusted_p_value: float | None
    holm_significant: bool
    champion_metrics: OptionAMetrics | None
    challenger_metrics: OptionAMetrics | None
    missingness_audit: CommonUniverseAudit | None
    readiness: S01ReadinessCheck
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class S01FamilyDecisionReport:
    """Full 1-look confirmatory S01 paired ablation report across all predeclared challengers."""

    campaign_id: str
    champion_policy_id: str
    confirmatory_look_number: int
    holm_alpha: float
    excluded_oct_dec_2026_count: int
    decisions: tuple[S01ChallengerDecision, ...]
    created_at_utc: int

    def to_evaluation_run_dicts(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for idx, dec in enumerate(self.decisions, start=1):
            summary = {
                "confirmatory_look_number": self.confirmatory_look_number,
                "holm_alpha": self.holm_alpha,
                "n_paired_blocks": dec.n_paired_blocks,
                "mean_block_diff_dollars": dec.mean_block_diff_dollars,
                "raw_p_value": dec.raw_p_value,
                "holm_adjusted_p_value": dec.holm_adjusted_p_value,
                "holm_significant": dec.holm_significant,
                "reasons": list(dec.reasons),
            }
            out.append(
                {
                    "eval_run_id": f"s01_{self.campaign_id}_{idx:02d}_{dec.challenger_policy_id}",
                    "campaign_id": self.campaign_id,
                    "run_kind": "S01_DECISION",
                    "champion_policy_id": self.champion_policy_id,
                    "challenger_policy_id": dec.challenger_policy_id,
                    "outcome_status": dec.outcome_status,
                    "n_groups": dec.readiness.n_groups,
                    "pbo_value": None,
                    "pbo_status": "NOT_ESTIMABLE",
                    "psi_value": None,
                    "psi_status": "NOT_ESTIMABLE",
                    "summary_json": json.dumps(summary, sort_keys=True),
                    "created_at_utc": self.created_at_utc,
                }
            )
        return out


def paired_block_sign_flip_pvalue(
    block_diffs: Sequence[float],
    *,
    seed: int = 20261207,
    max_exact_blocks: int = 14,
    n_permutations: int = 10_000,
) -> float:
    """One-sided paired block sign-flip permutation p-value testing H1: mean(block_diffs) > 0."""
    n = len(block_diffs)
    if n == 0:
        return 1.0
    diffs = [float(d) for d in block_diffs]
    obs_sum = sum(diffs)
    if all(abs(d) <= 1e-12 for d in diffs):
        return 1.0

    if n <= max_exact_blocks:
        total = 1 << n
        ge_count = 0
        for signs in itertools.product((-1.0, 1.0), repeat=n):
            perm_sum = sum(s * d for s, d in zip(signs, diffs))
            if perm_sum >= obs_sum - 1e-12:
                ge_count += 1
        return ge_count / float(total)

    rng = random.Random(seed)
    ge_count = 0
    for _ in range(n_permutations):
        perm_sum = sum((d if rng.getrandbits(1) else -d) for d in diffs)
        if perm_sum >= obs_sum - 1e-12:
            ge_count += 1
    # Phipson-Smyth (+1)/(M+1) unbiased Monte Carlo p-value
    return (ge_count + 1.0) / float(n_permutations + 1)


def apply_holm_bonferroni(
    raw_p_values: Mapping[str, float],
    *,
    alpha: float = 0.10,
) -> dict[str, tuple[float, bool]]:
    """Apply Holm-Bonferroni step-down familywise error control at level ``alpha``."""
    m = len(raw_p_values)
    if m == 0:
        return {}
    ordered = sorted(raw_p_values.items(), key=lambda kv: (kv[1], kv[0]))
    adjusted: dict[str, tuple[float, bool]] = {}
    running_max = 0.0
    rejected_prefix = True
    for rank_zero, (key, p_raw) in enumerate(ordered):
        mult = m - rank_zero
        adj_p = min(1.0, max(running_max, float(p_raw) * float(mult)))
        running_max = adj_p
        if rejected_prefix and adj_p <= alpha:
            sig = True
        else:
            rejected_prefix = False
            sig = False
        adjusted[key] = (round(adj_p, 6), sig)
    return adjusted


def _check_s01_readiness(
    *,
    adequately_observed_champ: Sequence[OpportunityOutcomeRow],
    adequately_observed_chal: Sequence[OpportunityOutcomeRow],
    min_paired_blocks: int,
) -> S01ReadinessCheck:
    n_groups = len({r.group_id for r in adequately_observed_champ})
    active_weeks = len({r.week_key for r in adequately_observed_champ})
    paired_blocks = len({r.block_key for r in adequately_observed_champ})

    champ_filled = [r for r in adequately_observed_champ if r.status == "FILLED"]
    champ_wins = sum(1 for r in champ_filled if r.net_pnl_dollars is not None and r.net_pnl_dollars > 0.0)
    champ_losses = len(champ_filled) - champ_wins

    chal_filled = [r for r in adequately_observed_chal if r.status == "FILLED"]
    chal_wins = sum(1 for r in chal_filled if r.net_pnl_dollars is not None and r.net_pnl_dollars > 0.0)
    chal_losses = len(chal_filled) - chal_wins

    req_blocks = max(S01_MIN_PAIRED_BLOCKS, int(min_paired_blocks))
    reasons: list[str] = []
    if n_groups < S01_MIN_GROUPS:
        reasons.append(f"N_groups={n_groups} < {S01_MIN_GROUPS}")
    if len(champ_filled) < S01_MIN_FILLED_TRADES:
        reasons.append(f"champion_filled_trades={len(champ_filled)} < {S01_MIN_FILLED_TRADES}")
    if active_weeks < S01_MIN_ACTIVE_WEEKS:
        reasons.append(f"active_weeks={active_weeks} < {S01_MIN_ACTIVE_WEEKS}")
    if champ_wins < S01_MIN_PER_CLASS_OBS or champ_losses < S01_MIN_PER_CLASS_OBS:
        reasons.append(
            f"champion class balance (wins={champ_wins}, non_wins={champ_losses}) < {S01_MIN_PER_CLASS_OBS}"
        )
    if chal_wins < S01_MIN_PER_CLASS_OBS or chal_losses < S01_MIN_PER_CLASS_OBS:
        reasons.append(
            f"challenger class balance (wins={chal_wins}, non_wins={chal_losses}) < {S01_MIN_PER_CLASS_OBS}"
        )
    if paired_blocks < req_blocks:
        reasons.append(f"paired_blocks={paired_blocks} < {req_blocks}")

    return S01ReadinessCheck(
        passed=(len(reasons) == 0),
        n_groups=n_groups,
        champion_filled_trades=len(champ_filled),
        active_weeks=active_weeks,
        champion_wins=champ_wins,
        champion_losses=champ_losses,
        paired_blocks=paired_blocks,
        reasons=tuple(reasons),
    )


def evaluate_s01_paired_ablations(
    *,
    campaign_id: str,
    champion_policy_id: str,
    champion_rows: Sequence[OpportunityOutcomeRow],
    challengers: Sequence[ChallengerAblationInput],
    policy: CampaignEligibilityPolicy,
    confirmatory_look_number: int = 1,
    permutation_seed: int = 20261207,
    now_utc: int | None = None,
) -> S01FamilyDecisionReport:
    """Execute predeclared 1-look paired block ablation (Holm alpha=0.10) with Option A + guardrails."""
    if confirmatory_look_number != 1:
        raise ConfirmatoryLookExhaustedError(
            f"S01 permits strictly 1 predeclared confirmatory look; got confirmatory_look_number={confirmatory_look_number}"
        )

    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    comp = policy.validate_completeness()

    # Permanently exclude INSPECTED_OCT_DEC_2026 from clean OOS counts
    champ_clean_res = filter_clean_oos_records(champion_rows)
    clean_champ_rows = champ_clean_res.clean_rows
    common_universe_ids = tuple(dict.fromkeys(r.opportunity_id for r in clean_champ_rows))

    # Stage 1: per-challenger missingness, readiness, Option A metrics, and raw paired-block p-values
    arm_state: list[dict[str, Any]] = []
    raw_p_map: dict[str, float] = {}

    for arm in challengers:
        chal_clean_res = filter_clean_oos_records(arm.challenger_rows)
        clean_chal_rows = chal_clean_res.clean_rows

        if not comp.is_complete:
            arm_state.append(
                {
                    "arm": arm,
                    "early_status": "INSUFFICIENT_EVIDENCE",
                    "early_reasons": comp.reasons,
                    "missingness": None,
                    "readiness": S01ReadinessCheck(False, 0, 0, 0, 0, 0, 0, comp.reasons),
                    "champ_metrics": None,
                    "chal_metrics": None,
                    "block_diffs": (),
                    "raw_p": None,
                }
            )
            continue

        audit = evaluate_common_universe_missingness(
            common_universe_opportunity_ids=common_universe_ids,
            champion_rows=clean_champ_rows,
            challenger_rows=clean_chal_rows,
            policy=policy,
        )
        obs_id_set = set(audit.adequately_observed_ids)
        obs_champ = [r for r in clean_champ_rows if r.opportunity_id in obs_id_set]
        obs_chal = [r for r in clean_chal_rows if r.opportunity_id in obs_id_set]

        readiness = _check_s01_readiness(
            adequately_observed_champ=obs_champ,
            adequately_observed_chal=obs_chal,
            min_paired_blocks=policy.min_paired_blocks,
        )

        if audit.status != "OK" or not readiness.passed:
            reasons = (*audit.reasons, *readiness.reasons)
            arm_state.append(
                {
                    "arm": arm,
                    "early_status": "INSUFFICIENT_EVIDENCE",
                    "early_reasons": reasons,
                    "missingness": audit,
                    "readiness": readiness,
                    "champ_metrics": None,
                    "chal_metrics": None,
                    "block_diffs": (),
                    "raw_p": None,
                }
            )
            continue

        n_common = len(audit.adequately_observed_ids)
        champ_m = compute_option_a_metrics(
            policy_id=champion_policy_id,
            rows=obs_champ,
            n_common_offered=n_common,
            baseline_deployed_fills=None,
            eligibility_policy=policy,
        )
        chal_m = compute_option_a_metrics(
            policy_id=arm.challenger_policy_id,
            rows=obs_chal,
            n_common_offered=n_common,
            baseline_deployed_fills=champ_m.deployed_fills,
            eligibility_policy=policy,
        )

        # Paired block differences (USD per block across common adequately_observed blocks)
        block_keys = sorted({r.block_key for r in obs_champ})
        champ_by_block: dict[str, float] = {b: 0.0 for b in block_keys}
        chal_by_block: dict[str, float] = {b: 0.0 for b in block_keys}
        for r in obs_champ:
            if r.status == "FILLED" and r.net_pnl_dollars is not None:
                champ_by_block[r.block_key] += float(r.net_pnl_dollars)
        for r in obs_chal:
            if r.status == "FILLED" and r.net_pnl_dollars is not None:
                chal_by_block[r.block_key] += float(r.net_pnl_dollars)

        block_diffs = tuple(chal_by_block[b] - champ_by_block[b] for b in block_keys)
        raw_p = paired_block_sign_flip_pvalue(block_diffs, seed=permutation_seed)
        raw_p_map[arm.challenger_policy_id] = raw_p

        arm_state.append(
            {
                "arm": arm,
                "early_status": None,
                "early_reasons": (),
                "missingness": audit,
                "readiness": readiness,
                "champ_metrics": champ_m,
                "chal_metrics": chal_m,
                "block_diffs": block_diffs,
                "raw_p": raw_p,
            }
        )

    # Stage 2: Holm-Bonferroni adjustment across all testable challengers in the family
    holm_results = apply_holm_bonferroni(raw_p_map, alpha=float(policy.holm_alpha))

    decisions: list[S01ChallengerDecision] = []
    for st in arm_state:
        arm: ChallengerAblationInput = st["arm"]
        if st["early_status"] is not None:
            decisions.append(
                S01ChallengerDecision(
                    challenger_policy_id=arm.challenger_policy_id,
                    outcome_status=st["early_status"],
                    n_paired_blocks=st["readiness"].paired_blocks,
                    mean_block_diff_dollars=None,
                    raw_p_value=None,
                    holm_adjusted_p_value=None,
                    holm_significant=False,
                    champion_metrics=None,
                    challenger_metrics=None,
                    missingness_audit=st["missingness"],
                    readiness=st["readiness"],
                    reasons=st["early_reasons"],
                )
            )
            continue

        adj_p, holm_sig = holm_results[arm.challenger_policy_id]
        block_diffs = st["block_diffs"]
        mean_diff = sum(block_diffs) / float(len(block_diffs)) if block_diffs else 0.0

        opt_status, opt_reasons = evaluate_option_a_truth_case(
            policy=policy,
            champion_metrics=st["champ_metrics"],
            challenger_metrics=st["chal_metrics"],
            cost_stress_2x_survived=arm.cost_stress_2x_survived,
            ambiguity_100pct_survived=arm.ambiguity_100pct_survived,
            dll_breach_count=arm.dll_breach_count,
            mll_blown=arm.mll_blown,
            readiness_floor_met=True,
            missingness_audit_ok=True,
        )

        final_reasons = list(opt_reasons)
        final_status = opt_status
        if final_status == "STATISTICALLY_ELIGIBLE" and not holm_sig:
            final_status = "REJECTED"
            final_reasons.append(
                f"Holm-Bonferroni adjusted p={adj_p:.4f} > alpha={policy.holm_alpha:.2f}"
            )

        decisions.append(
            S01ChallengerDecision(
                challenger_policy_id=arm.challenger_policy_id,
                outcome_status=final_status,
                n_paired_blocks=len(block_diffs),
                mean_block_diff_dollars=round(mean_diff, 4),
                raw_p_value=round(float(st["raw_p"]), 6),
                holm_adjusted_p_value=adj_p,
                holm_significant=holm_sig,
                champion_metrics=st["champ_metrics"],
                challenger_metrics=st["chal_metrics"],
                missingness_audit=st["missingness"],
                readiness=st["readiness"],
                reasons=tuple(final_reasons),
            )
        )

    return S01FamilyDecisionReport(
        campaign_id=campaign_id,
        champion_policy_id=champion_policy_id,
        confirmatory_look_number=confirmatory_look_number,
        holm_alpha=float(policy.holm_alpha),
        excluded_oct_dec_2026_count=len(champ_clean_res.excluded_rows),
        decisions=tuple(decisions),
        created_at_utc=ts,
    )
