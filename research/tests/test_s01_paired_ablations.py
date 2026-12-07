"""WP5A-Decision S01 tests: 1-look paired block ablation (Holm alpha=0.10), Option A conjunction, guardrails, readiness floor."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from research.eval.campaign import CampaignEligibilityPolicy, OpportunityOutcomeRow
from research.eval.decision_s01 import (
    ChallengerAblationInput,
    ConfirmatoryLookExhaustedError,
    apply_holm_bonferroni,
    evaluate_s01_paired_ablations,
)


def _policy() -> CampaignEligibilityPolicy:
    return CampaignEligibilityPolicy(
        wr_representation="FRACTION_0_TO_1",
        retention_denominator_selector="BASELINE_DEPLOYED_FILLS",
        paired_block_unit_selector="GLOBEX_TRADING_DAY",
        mandatory_completeness_check=True,
        zero_fill_policy="INSUFFICIENT_EVIDENCE",
        min_wr_delta=0.04,
        min_e_margin=0.05,
        min_direct_e_delta=0.15,
        max_wr_giveback=0.02,
        max_opp_val_drop_usd=5.0,
        min_retention_pct=60.0,
        max_unresolved_pct=5.0,
        holm_alpha=0.10,
    )


def _build_synthetic_panel(
    *,
    n_groups: int,
    n_weeks: int,
    n_blocks: int,
    champ_win_every_k: int = 2,
    chal_bonus_dollars: float = 80.0,
    chal_flip_loss_to_win: bool = True,
    chal_policy_id: str = "CHAMPION_ADAPT_TF",
) -> tuple[list[OpportunityOutcomeRow], list[OpportunityOutcomeRow]]:
    base_t = int(datetime(2027, 1, 10, 15, 0, tzinfo=UTC).timestamp())
    champ_rows: list[OpportunityOutcomeRow] = []
    chal_rows: list[OpportunityOutcomeRow] = []

    for i in range(n_groups):
        week_idx = i % n_weeks
        block_idx = i % n_blocks
        is_champ_win = (i % champ_win_every_k) == 0
        c_pnl = 200.0 if is_champ_win else -150.0
        c_r = c_pnl / 250.0

        # Challenger improves consistently across blocks
        if chal_flip_loss_to_win and not is_champ_win and (i % 5 == 1):
            ch_pnl = 180.0
        else:
            ch_pnl = c_pnl + chal_bonus_dollars
        ch_r = ch_pnl / 250.0

        champ_rows.append(
            OpportunityOutcomeRow(
                opportunity_id=f"opp_{i:03d}",
                event_id=f"ev_{i:03d}",
                group_id=f"grp_{i:03d}",
                policy_id="CHAMPION_PURE_135M",
                decision_time_utc=base_t + i * 86400,
                block_key=f"day_{block_idx:02d}",
                week_key=f"2027-W{week_idx + 2:02d}",
                status="FILLED",
                net_pnl_dollars=c_pnl,
                net_r_deployed=c_r,
            )
        )
        chal_rows.append(
            OpportunityOutcomeRow(
                opportunity_id=f"opp_{i:03d}",
                event_id=f"ev_{i:03d}",
                group_id=f"grp_{i:03d}",
                policy_id=chal_policy_id,
                decision_time_utc=base_t + i * 86400,
                block_key=f"day_{block_idx:02d}",
                week_key=f"2027-W{week_idx + 2:02d}",
                status="FILLED",
                net_pnl_dollars=ch_pnl,
                net_r_deployed=ch_r,
            )
        )
    return champ_rows, chal_rows


def test_s01_readiness_floor_below_30_groups_fails_closed_insufficient_evidence() -> None:
    """Below N_groups=30 or <8 active weeks or <10 paired blocks fails closed as INSUFFICIENT_EVIDENCE."""
    pol = _policy()
    champ_small, chal_small = _build_synthetic_panel(n_groups=24, n_weeks=6, n_blocks=8)
    rep = evaluate_s01_paired_ablations(
        campaign_id="camp_s01_small",
        champion_policy_id="CHAMPION_PURE_135M",
        champion_rows=champ_small,
        challengers=[
            ChallengerAblationInput(
                challenger_policy_id="CHAMPION_ADAPT_TF",
                challenger_rows=tuple(chal_small),
                cost_stress_2x_survived=True,
                ambiguity_100pct_survived=True,
                dll_breach_count=0,
                mll_blown=False,
            )
        ],
        policy=pol,
        confirmatory_look_number=1,
        now_utc=1800000000,
    )
    dec = rep.decisions[0]
    assert dec.outcome_status == "INSUFFICIENT_EVIDENCE"
    assert dec.readiness.passed is False
    assert any("N_groups=24 < 30" in r for r in dec.reasons)
    assert any("active_weeks=6 < 8" in r for r in dec.reasons)
    assert any("paired_blocks=8 < 10" in r for r in dec.reasons)


def test_s01_holm_alpha_010_one_look_and_safety_rejections() -> None:
    """S01 passes strong challenger under Holm alpha=0.10, rejects noisy/unsafe arms, and bars look #2."""
    pol = _policy()
    champ_rows, chal_strong = _build_synthetic_panel(
        n_groups=40,
        n_weeks=10,
        n_blocks=12,
        chal_bonus_dollars=90.0,
        chal_flip_loss_to_win=True,
        chal_policy_id="CHAMPION_ADAPT_TF",
    )
    _, chal_noise = _build_synthetic_panel(
        n_groups=40,
        n_weeks=10,
        n_blocks=12,
        chal_bonus_dollars=0.0,
        chal_flip_loss_to_win=False,
        chal_policy_id="CHALLENGER_NOISE",
    )
    _, chal_dll_fail = _build_synthetic_panel(
        n_groups=40,
        n_weeks=10,
        n_blocks=12,
        chal_bonus_dollars=100.0,
        chal_flip_loss_to_win=True,
        chal_policy_id="CHALLENGER_DLL_BREACH",
    )

    rep = evaluate_s01_paired_ablations(
        campaign_id="camp_s01_full",
        champion_policy_id="CHAMPION_PURE_135M",
        champion_rows=champ_rows,
        challengers=[
            ChallengerAblationInput("CHAMPION_ADAPT_TF", tuple(chal_strong), True, True, 0, False),
            ChallengerAblationInput("CHALLENGER_NOISE", tuple(chal_noise), True, True, 0, False),
            ChallengerAblationInput("CHALLENGER_DLL_BREACH", tuple(chal_dll_fail), True, True, 1, False),
        ],
        policy=pol,
        confirmatory_look_number=1,
        now_utc=1800000000,
    )
    by_id = {d.challenger_policy_id: d for d in rep.decisions}

    assert by_id["CHAMPION_ADAPT_TF"].outcome_status == "STATISTICALLY_ELIGIBLE"
    assert by_id["CHAMPION_ADAPT_TF"].holm_significant is True
    assert by_id["CHAMPION_ADAPT_TF"].holm_adjusted_p_value is not None
    assert by_id["CHAMPION_ADAPT_TF"].holm_adjusted_p_value <= 0.10

    assert by_id["CHALLENGER_NOISE"].outcome_status == "REJECTED"
    assert by_id["CHALLENGER_NOISE"].holm_significant is False

    assert by_id["CHALLENGER_DLL_BREACH"].outcome_status == "REJECTED"
    assert any("DLL" in r for r in by_id["CHALLENGER_DLL_BREACH"].reasons)

    # Second confirmatory look is strictly barred
    with pytest.raises(ConfirmatoryLookExhaustedError):
        evaluate_s01_paired_ablations(
            campaign_id="camp_s01_full",
            champion_policy_id="CHAMPION_PURE_135M",
            champion_rows=champ_rows,
            challengers=[],
            policy=pol,
            confirmatory_look_number=2,
        )

    # Verify Holm-Bonferroni step-down monotonicity directly
    holm = apply_holm_bonferroni({"A": 0.02, "B": 0.04, "C": 0.15}, alpha=0.10)
    assert holm["A"] == (0.06, True)
    assert holm["B"] == (0.08, True)
    assert holm["C"] == (0.15, False)
    assert len(rep.to_evaluation_run_dicts()) == 3
