"""WP5B / WP5C IG-08 tests: S04 feasibility-gated 1-3 feature logistic & action-conditioned EV, S05 calibrated NIST CUSUM."""

from __future__ import annotations

import random
from datetime import UTC, datetime

import pytest

from research.eval.splits import GroupedObservation
from research.ml.cusum_s05 import (
    _simulate_two_sided_cusum_arl,
    calibrate_nist_cusum_arl,
    run_nist_cusum_monitor,
)
from research.ml.logistic_s04 import (
    check_wp5c_feasibility_gate,
    evaluate_wp5b_logistic_s04,
)


def _make_ml_observations(
    *,
    n_groups: int,
    n_weeks: int,
    informative_signal: bool,
    seed: int = 20261207,
) -> list[GroupedObservation]:
    rng = random.Random(seed)
    base_t = 1800000000
    obs: list[GroupedObservation] = []
    for g in range(n_groups):
        f1 = rng.gauss(0.0, 1.0)
        f2 = rng.gauss(0.0, 1.0)
        if informative_signal:
            score = 1.8 * f1 - 0.9 * f2
            y = 1 if (score + rng.gauss(0.0, 0.5)) > 0.0 else 0
        else:
            y = 1 if rng.random() < 0.5 else 0
        # Action-conditioned asymmetric real payoffs (not naive P*RR - (1-P))
        net_pnl = 240.0 if y == 1 else -255.0
        t_dec = base_t + g * 14400
        t_end = t_dec + 3600
        obs.append(
            GroupedObservation(
                event_id=f"ev_ml_{g:03d}",
                opportunity_id=f"opp_ml_{g:03d}",
                group_id=f"grp_ml_{g:03d}",
                decision_time_utc=t_dec,
                label_end_utc=t_end,
                features={"sweep_depth_z": f1, "wick_ratio_z": f2, "vol_ratio_z": rng.gauss(0.0, 1.0)},
                label=float(y),
                net_pnl_dollars=net_pnl,
                week_key=f"2027-W{(g % n_weeks) + 1:02d}",
            )
        )
    return obs


def test_s04_wp5b_and_wp5c_feasibility_floors_fail_closed() -> None:
    """Below WP5B floor (N_groups<60, <16w, >3 features) and WP5C floor (<200g) fail closed."""
    small_obs = _make_ml_observations(n_groups=40, n_weeks=10, informative_signal=True)
    rep_small = evaluate_wp5b_logistic_s04(
        small_obs,
        feature_names=("sweep_depth_z", "wick_ratio_z"),
        now_utc=1800000000,
    )
    assert rep_small.status == "INSUFFICIENT_EVIDENCE"
    assert rep_small.feasibility.passed is False
    assert any("N_groups=40 < 60" in r for r in rep_small.reasons)
    assert any("active_weeks=10 < 16" in r for r in rep_small.reasons)

    # More than 3 features is rejected for WP5B
    large_obs = _make_ml_observations(n_groups=80, n_weeks=20, informative_signal=True)
    rep_4feat = evaluate_wp5b_logistic_s04(
        large_obs,
        feature_names=("sweep_depth_z", "wick_ratio_z", "vol_ratio_z", "extra_f4"),
        now_utc=1800000000,
    )
    assert rep_4feat.status == "INSUFFICIENT_EVIDENCE"
    assert any("1..3" in r for r in rep_4feat.reasons)

    # WP5C complex model floor check (< 200 groups fails closed)
    wp5c_low = check_wp5c_feasibility_gate(
        n_groups=120,
        eval_groups=50,
        active_weeks=30,
        rollover_span_count=1,
        wp5b_passed=True,
    )
    assert wp5c_low.passed is False
    assert wp5c_low.status == "INSUFFICIENT_EVIDENCE"
    assert len(wp5c_low.reasons) == 4

    wp5c_ok = check_wp5c_feasibility_gate(
        n_groups=210,
        eval_groups=70,
        active_weeks=48,
        rollover_span_count=2,
        wp5b_passed=True,
    )
    assert wp5c_ok.passed is True
    assert wp5c_ok.status == "FEASIBILITY_READY"


def test_s04_regularized_logistic_beats_intercept_and_baseline_on_informative_signal_and_rejects_noise() -> None:
    """S04 passes when 1-3 feature logistic beats intercept-only & baseline via action EV, fails on pure noise."""
    informative = _make_ml_observations(n_groups=100, n_weeks=20, informative_signal=True, seed=101)
    rep_pass = evaluate_wp5b_logistic_s04(
        informative,
        feature_names=("sweep_depth_z", "wick_ratio_z"),
        n_splits=5,
        embargo_sec=300,
        l2_lambda=1.0,
        now_utc=1800000000,
    )
    assert rep_pass.status == "FEASIBILITY_PASS"
    assert rep_pass.beats_intercept_only is True
    assert rep_pass.beats_deterministic_baseline is True
    assert rep_pass.oof_log_loss is not None and rep_pass.intercept_only_log_loss is not None
    assert rep_pass.oof_log_loss < rep_pass.intercept_only_log_loss
    assert rep_pass.model_action_ev_total_net_dollars is not None
    assert rep_pass.baseline_total_net_dollars is not None
    assert rep_pass.model_action_ev_total_net_dollars > rep_pass.baseline_total_net_dollars
    erun = rep_pass.to_evaluation_run_dict(
        eval_run_id="erun_s04_1",
        campaign_id="camp_wp5b",
        policy_id="CHAMPION_PURE_135M",
    )
    assert erun["run_kind"] == "S04_ML_FEASIBILITY"
    assert erun["outcome_status"] == "FEASIBILITY_PASS"

    # Pure random noise must NOT pass S04
    noisy = _make_ml_observations(n_groups=100, n_weeks=20, informative_signal=False, seed=202)
    rep_noise = evaluate_wp5b_logistic_s04(
        noisy,
        feature_names=("sweep_depth_z", "wick_ratio_z"),
        n_splits=5,
        embargo_sec=300,
        l2_lambda=1.0,
        now_utc=1800000000,
    )
    assert rep_noise.status == "FEASIBILITY_FAIL"
    assert rep_noise.beats_intercept_only is False


def test_s05_calibrated_nist_cusum_detects_negative_drift_and_never_auto_mutates() -> None:
    """S05 calibrates ARL0 >= target, detects -1.5 sigma degradation quickly, and NEVER auto-mutates."""
    cal = calibrate_nist_cusum_arl(
        target_arl0=200.0,
        k_allowance=0.5,
        n_simulations=250,
        seed=20261207,
    )
    assert cal.estimated_arl0 >= 200.0
    assert cal.estimated_arl1_neg_1sigma < 25.0

    # In-control stable stream stays IN_CONTROL
    stable_stream = [0.20 + (0.05 if i % 2 == 0 else -0.05) for i in range(40)]
    rep_ok = run_nist_cusum_monitor(
        stable_stream,
        baseline_mean=0.20,
        baseline_std=1.0,
        calibration=cal,
        now_utc=1800000000,
    )
    assert rep_ok.status == "IN_CONTROL"
    assert rep_ok.first_alert_index is None
    assert rep_ok.auto_mutate_strategy is False
    assert rep_ok.requires_owner_review is True

    # Sustained -1.5 sigma negative shift triggers DRIFT_ALERT_NEGATIVE cleanly without mutating
    drifted_stream = [0.20] * 10 + [-1.30] * 15
    rep_drift = run_nist_cusum_monitor(
        drifted_stream,
        baseline_mean=0.20,
        baseline_std=1.0,
        calibration=cal,
        now_utc=1800000000,
    )
    assert rep_drift.status == "DRIFT_ALERT_NEGATIVE"
    assert rep_drift.first_alert_index is not None
    assert 10 <= rep_drift.first_alert_index < 20
    assert rep_drift.auto_mutate_strategy is False
    assert rep_drift.requires_owner_review is True
    erun = rep_drift.to_evaluation_run_dict(
        eval_run_id="erun_s05_1",
        campaign_id="camp_wp5b",
        policy_id="CHAMPION_PURE_135M",
    )
    assert erun["run_kind"] == "S05_CUSUM_MONITOR"
    assert erun["outcome_status"] == "DRIFT_ALERT_NEGATIVE"


def test_s04_excludes_inspected_oct_dec_2026_observations() -> None:
    """P1-002: INSPECTED_OCT_DEC_2026 observations are excluded before counting groups/weeks/classes or CV."""
    nov_start = int(datetime(2026, 11, 1, 12, 0, tzinfo=UTC).timestamp())
    oct_dec_obs = [
        GroupedObservation(
            event_id=f"ev_nov_{g:03d}",
            opportunity_id=f"opp_nov_{g:03d}",
            group_id=f"grp_nov_{g:03d}",
            decision_time_utc=nov_start + g * 14400,
            label_end_utc=nov_start + g * 14400 + 3600,
            features=obs.features,
            label=obs.label,
            net_pnl_dollars=obs.net_pnl_dollars,
            week_key=f"2026-W{(g % 20) + 30:02d}",
        )
        for g, obs in enumerate(
            _make_ml_observations(n_groups=100, n_weeks=20, informative_signal=True, seed=303)
        )
    ]
    rep = evaluate_wp5b_logistic_s04(
        oct_dec_obs,
        feature_names=("sweep_depth_z", "wick_ratio_z"),
        n_splits=5,
        embargo_sec=300,
        l2_lambda=1.0,
        now_utc=1800000000,
    )
    assert rep.status == "INSUFFICIENT_EVIDENCE"
    assert rep.feasibility.passed is False
    assert rep.feasibility.n_groups == 0
    assert rep.feasibility.active_weeks == 0

    # Mixed sample: 100 Oct-Dec 2026 + 30 Jan 2027 -> only 30 clean groups remain (< 60 floor)
    clean_30 = _make_ml_observations(n_groups=30, n_weeks=10, informative_signal=True, seed=404)
    rep_mixed = evaluate_wp5b_logistic_s04(
        oct_dec_obs + clean_30,
        feature_names=("sweep_depth_z", "wick_ratio_z"),
        n_splits=5,
        embargo_sec=300,
        l2_lambda=1.0,
        now_utc=1800000000,
    )
    assert rep_mixed.status == "INSUFFICIENT_EVIDENCE"
    assert rep_mixed.feasibility.n_groups == 30


def test_s05_cusum_upper_bound_expands_and_never_fabricates_arl0() -> None:
    """P1-001: Small k_allowance expands upper h > 8.0 and unattainable targets raise ValueError instead of fabricating ARL0."""
    cal = calibrate_nist_cusum_arl(
        target_arl0=500.0,
        k_allowance=0.1,
        n_simulations=100,
        seed=20261207,
    )
    assert cal.h_threshold > 8.0
    assert cal.estimated_arl0 >= 500.0

    # Exact returned h_threshold must preserve ARL0 >= target_arl0 and match estimated_arl0 without rounding drift
    for tgt, k_val, n_sim, sd in (
        (500.0, 0.1, 100, 31),
        (20.0, 0.1, 1, 60),
        (20.001, 0.5, 400, 19),
    ):
        c_check = calibrate_nist_cusum_arl(
            target_arl0=tgt,
            k_allowance=k_val,
            n_simulations=n_sim,
            seed=sd,
        )
        max_steps = int(max(tgt * 8.0, 2000))
        re_arl0 = _simulate_two_sided_cusum_arl(
            k=k_val,
            h=c_check.h_threshold,
            shift_sigma=0.0,
            n_simulations=n_sim,
            max_steps=max_steps,
            seed=sd,
        )
        assert re_arl0 >= tgt
        assert c_check.estimated_arl0 >= tgt
        assert re_arl0 == c_check.estimated_arl0

    # Unattainable ARL0 even at expanded upper bound raises ValueError rather than fabricating estimated_arl0
    with pytest.raises(ValueError, match="target_arl0"):
        calibrate_nist_cusum_arl(
            target_arl0=10000.0,
            k_allowance=0.01,
            n_simulations=20,
            seed=20261207,
        )
