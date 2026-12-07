"""WP5B / WP5C S04: Feasibility-gated 1-3 feature regularized logistic & action-conditioned EV (SPEC §7.4, §7.6, IG-08)."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from research.eval.campaign import (
    INSPECTED_OCT_DEC_2026_END_UTC,
    INSPECTED_OCT_DEC_2026_START_UTC,
)
from research.eval.splits import (
    FoldLocalStandardizer,
    GroupedObservation,
    build_grouped_purged_splits,
    count_groups,
    verify_no_label_support_leakage,
)

WP5B_MIN_FEASIBILITY_GROUPS = 60
WP5B_MIN_EVAL_GROUPS = 50
WP5B_MIN_ACTIVE_WEEKS = 16
WP5B_MIN_MINORITY_CLASS = 15
WP5B_MAX_FEATURES = 3

WP5C_MIN_FEASIBILITY_GROUPS = 200
WP5C_MIN_EVAL_GROUPS = 60
WP5C_MIN_ACTIVE_WEEKS = 45
WP5C_MIN_ROLLOVER_SPANS = 2


def _sigmoid(z: float) -> float:
    if z >= 35.0:
        return 1.0 - 1e-15
    if z <= -35.0:
        return 1e-15
    return 1.0 / (1.0 + math.exp(-z))


def _solve_linear_system(matrix: list[list[float]], rhs: list[float]) -> list[float]:
    """Deterministic Gaussian elimination with partial pivoting for small (<= 4x4) systems."""
    n = len(rhs)
    aug = [row[:] + [rhs[i]] for i, row in enumerate(matrix)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(aug[r][col]))
        if abs(aug[pivot][col]) < 1e-12:
            raise ValueError("Singular Hessian in regularized logistic fit")
        aug[col], aug[pivot] = aug[pivot], aug[col]
        piv_val = aug[col][col]
        for j in range(col, n + 1):
            aug[col][j] /= piv_val
        for r in range(n):
            if r == col:
                continue
            factor = aug[r][col]
            for j in range(col, n + 1):
                aug[r][j] -= factor * aug[col][j]
    return [aug[i][n] for i in range(n)]


@dataclass(frozen=True)
class RegularizedLogisticModel:
    """Pure-Python L2-regularized logistic regression (1-3 features, unpenalized intercept)."""

    feature_names: tuple[str, ...]
    intercept: float
    weights: tuple[float, ...]
    l2_lambda: float

    @classmethod
    def fit(
        cls,
        X_rows: Sequence[Mapping[str, float]],
        y: Sequence[int],
        feature_names: Sequence[str],
        *,
        l2_lambda: float = 1.0,
        max_iter: int = 35,
        tol: float = 1e-7,
    ) -> RegularizedLogisticModel:
        names = tuple(feature_names)
        if not (1 <= len(names) <= WP5B_MAX_FEATURES):
            raise ValueError(
                f"WP5B regularized logistic requires 1..{WP5B_MAX_FEATURES} features, got {len(names)}"
            )
        if l2_lambda <= 0.0:
            raise ValueError(f"l2_lambda must be > 0, got {l2_lambda}")
        n = len(X_rows)
        if n == 0 or n != len(y):
            raise ValueError("X_rows and y must be non-empty and equal length")

        d = len(names)
        # Design matrix with intercept at index 0
        X = [[1.0] + [float(row[name]) for name in names] for row in X_rows]
        y_f = [1.0 if int(v) > 0 else 0.0 for v in y]
        beta = [0.0] * (d + 1)

        for _ in range(max_iter):
            grad = [0.0] * (d + 1)
            hess = [[0.0] * (d + 1) for _ in range(d + 1)]
            for i in range(n):
                xi = X[i]
                z = sum(beta[j] * xi[j] for j in range(d + 1))
                p = _sigmoid(z)
                w = max(p * (1.0 - p), 1e-9)
                err = p - y_f[i]
                for j in range(d + 1):
                    grad[j] += err * xi[j]
                    for k in range(d + 1):
                        hess[j][k] += w * xi[j] * xi[k]

            # L2 penalty on weights only (index >= 1); tiny ridge on intercept for numerical stability
            hess[0][0] += 1e-8
            for j in range(1, d + 1):
                grad[j] += l2_lambda * beta[j]
                hess[j][j] += l2_lambda

            step = _solve_linear_system(hess, grad)
            max_step = max(abs(s) for s in step)
            for j in range(d + 1):
                beta[j] -= step[j]
            if max_step < tol:
                break

        return cls(
            feature_names=names,
            intercept=beta[0],
            weights=tuple(beta[1:]),
            l2_lambda=float(l2_lambda),
        )

    def predict_proba_one(self, features: Mapping[str, float]) -> float:
        z = self.intercept + sum(
            self.weights[i] * float(features[name]) for i, name in enumerate(self.feature_names)
        )
        return _sigmoid(z)


@dataclass(frozen=True)
class ActionConditionedPayoffModel:
    """Fold-local empirical net payoff estimator replacing naive P * RR - (1 - P) (SPEC §7.6)."""

    mean_win_net_dollars: float
    mean_loss_net_dollars: float

    @classmethod
    def fit(cls, train_observations: Sequence[GroupedObservation]) -> ActionConditionedPayoffModel:
        wins = [
            float(o.net_pnl_dollars)
            for o in train_observations
            if o.net_pnl_dollars is not None and float(o.net_pnl_dollars) > 0.0
        ]
        losses = [
            float(o.net_pnl_dollars)
            for o in train_observations
            if o.net_pnl_dollars is not None and float(o.net_pnl_dollars) <= 0.0
        ]
        mean_win = (sum(wins) / float(len(wins))) if wins else 0.0
        mean_loss = (sum(losses) / float(len(losses))) if losses else 0.0
        return cls(mean_win_net_dollars=mean_win, mean_loss_net_dollars=mean_loss)

    def expected_net_dollars(self, win_probability: float) -> float:
        p = min(1.0, max(0.0, float(win_probability)))
        return p * self.mean_win_net_dollars + (1.0 - p) * self.mean_loss_net_dollars


@dataclass(frozen=True)
class WP5BFeasibilityCheck:
    """Readiness floor check for WP5B 1-3 feature logistic (SPEC §7.4 table)."""

    passed: bool
    n_groups: int
    eval_groups: int
    active_weeks: int
    minority_class_count: int
    feature_count: int
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class WP5CFeasibilityCheck:
    """Readiness floor check for WP5C complex models (SPEC §7.4 table)."""

    passed: bool
    status: Literal["FEASIBILITY_READY", "INSUFFICIENT_EVIDENCE"]
    n_groups: int
    eval_groups: int
    active_weeks: int
    rollover_span_count: int
    wp5b_passed: bool
    reasons: tuple[str, ...]


def check_wp5c_feasibility_gate(
    *,
    n_groups: int,
    eval_groups: int,
    active_weeks: int,
    rollover_span_count: int,
    wp5b_passed: bool,
) -> WP5CFeasibilityCheck:
    """Enforce WP5C complex-model readiness floor (N_groups>=200, >=60 eval, >=45w, >=2 rolls)."""
    reasons: list[str] = []
    if not wp5b_passed:
        reasons.append("WP5B feasibility gate must PASS before WP5C complex modeling")
    if n_groups < WP5C_MIN_FEASIBILITY_GROUPS:
        reasons.append(f"N_groups={n_groups} < {WP5C_MIN_FEASIBILITY_GROUPS}")
    if eval_groups < WP5C_MIN_EVAL_GROUPS:
        reasons.append(f"eval_groups={eval_groups} < {WP5C_MIN_EVAL_GROUPS}")
    if active_weeks < WP5C_MIN_ACTIVE_WEEKS:
        reasons.append(f"active_weeks={active_weeks} < {WP5C_MIN_ACTIVE_WEEKS}")
    if rollover_span_count < WP5C_MIN_ROLLOVER_SPANS:
        reasons.append(f"rollover_span_count={rollover_span_count} < {WP5C_MIN_ROLLOVER_SPANS}")
    passed = len(reasons) == 0
    return WP5CFeasibilityCheck(
        passed=passed,
        status="FEASIBILITY_READY" if passed else "INSUFFICIENT_EVIDENCE",
        n_groups=n_groups,
        eval_groups=eval_groups,
        active_weeks=active_weeks,
        rollover_span_count=rollover_span_count,
        wp5b_passed=wp5b_passed,
        reasons=tuple(reasons),
    )


@dataclass(frozen=True)
class S04LogisticEvaluationReport:
    """Complete WP5B S04 grouped-purged CV evaluation report (IG-08)."""

    status: Literal["FEASIBILITY_PASS", "FEASIBILITY_FAIL", "INSUFFICIENT_EVIDENCE"]
    feature_names: tuple[str, ...]
    feasibility: WP5BFeasibilityCheck
    oof_count: int
    oof_log_loss: float | None
    intercept_only_log_loss: float | None
    oof_brier_score: float | None
    intercept_only_brier_score: float | None
    model_action_ev_total_net_dollars: float | None
    baseline_total_net_dollars: float | None
    model_selected_trades: int
    beats_intercept_only: bool
    beats_deterministic_baseline: bool
    reasons: tuple[str, ...]
    created_at_utc: int

    def to_evaluation_run_dict(self, *, eval_run_id: str, campaign_id: str, policy_id: str) -> dict[str, Any]:
        summary = {
            "feature_names": list(self.feature_names),
            "oof_count": self.oof_count,
            "oof_log_loss": self.oof_log_loss,
            "intercept_only_log_loss": self.intercept_only_log_loss,
            "oof_brier_score": self.oof_brier_score,
            "intercept_only_brier_score": self.intercept_only_brier_score,
            "model_action_ev_total_net_dollars": self.model_action_ev_total_net_dollars,
            "baseline_total_net_dollars": self.baseline_total_net_dollars,
            "beats_intercept_only": self.beats_intercept_only,
            "beats_deterministic_baseline": self.beats_deterministic_baseline,
            "reasons": list(self.reasons),
        }
        return {
            "eval_run_id": eval_run_id,
            "campaign_id": campaign_id,
            "run_kind": "S04_ML_FEASIBILITY",
            "champion_policy_id": policy_id,
            "challenger_policy_id": "WP5B_LOGISTIC_S04",
            "outcome_status": self.status,
            "n_groups": self.feasibility.n_groups,
            "pbo_value": None,
            "pbo_status": "NOT_ESTIMABLE",
            "psi_value": None,
            "psi_status": "NOT_ESTIMABLE",
            "summary_json": json.dumps(summary, sort_keys=True),
            "created_at_utc": self.created_at_utc,
        }


def _log_loss(y_true: Sequence[int], probs: Sequence[float]) -> float:
    eps = 1e-12
    total = 0.0
    for y, p in zip(y_true, probs):
        pc = min(1.0 - eps, max(eps, float(p)))
        total += -(y * math.log(pc) + (1 - y) * math.log(1.0 - pc))
    return total / float(len(y_true))


def _brier_score(y_true: Sequence[int], probs: Sequence[float]) -> float:
    return sum((float(p) - float(y)) ** 2 for y, p in zip(y_true, probs)) / float(len(y_true))


def evaluate_wp5b_logistic_s04(
    observations: Sequence[GroupedObservation],
    *,
    feature_names: Sequence[str],
    n_splits: int = 5,
    embargo_sec: int = 0,
    l2_lambda: float = 1.0,
    ev_threshold_dollars: float = 0.0,
    now_utc: int | None = None,
) -> S04LogisticEvaluationReport:
    """Run strictly feasibility-gated 1-3 feature regularized logistic under grouped purged CV (S04)."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    names = tuple(feature_names)

    # Permanently exclude INSPECTED_OCT_DEC_2026 observations before any group/week/class counts or CV (SPEC §7.1, §7.4).
    clean_observations = [
        o
        for o in observations
        if not (
            INSPECTED_OCT_DEC_2026_START_UTC
            <= int(o.decision_time_utc)
            <= INSPECTED_OCT_DEC_2026_END_UTC
        )
    ]

    n_groups = count_groups(clean_observations)
    active_weeks = len({o.week_key for o in clean_observations if o.week_key is not None})
    pos_count = sum(1 for o in clean_observations if o.label > 0.5)
    neg_count = len(clean_observations) - pos_count
    minority = min(pos_count, neg_count)

    feas_reasons: list[str] = []
    if not (1 <= len(names) <= WP5B_MAX_FEATURES):
        feas_reasons.append(f"WP5B requires 1..{WP5B_MAX_FEATURES} features, got {len(names)}")
    if n_groups < WP5B_MIN_FEASIBILITY_GROUPS:
        feas_reasons.append(f"N_groups={n_groups} < {WP5B_MIN_FEASIBILITY_GROUPS}")
    if active_weeks < WP5B_MIN_ACTIVE_WEEKS:
        feas_reasons.append(f"active_weeks={active_weeks} < {WP5B_MIN_ACTIVE_WEEKS}")
    if minority < WP5B_MIN_MINORITY_CLASS:
        feas_reasons.append(f"minority_class_count={minority} < {WP5B_MIN_MINORITY_CLASS}")

    if feas_reasons:
        feas = WP5BFeasibilityCheck(
            passed=False,
            n_groups=n_groups,
            eval_groups=0,
            active_weeks=active_weeks,
            minority_class_count=minority,
            feature_count=len(names),
            reasons=tuple(feas_reasons),
        )
        return S04LogisticEvaluationReport(
            status="INSUFFICIENT_EVIDENCE",
            feature_names=names,
            feasibility=feas,
            oof_count=0,
            oof_log_loss=None,
            intercept_only_log_loss=None,
            oof_brier_score=None,
            intercept_only_brier_score=None,
            model_action_ev_total_net_dollars=None,
            baseline_total_net_dollars=None,
            model_selected_trades=0,
            beats_intercept_only=False,
            beats_deterministic_baseline=False,
            reasons=tuple(feas_reasons),
            created_at_utc=ts,
        )

    folds = build_grouped_purged_splits(clean_observations, n_splits=n_splits, embargo_sec=embargo_sec)
    oof_y: list[int] = []
    oof_p_model: list[float] = []
    oof_p_intercept: list[float] = []
    oof_eval_groups: set[str] = set()
    model_total_net = 0.0
    baseline_total_net = 0.0
    model_selected = 0

    for fold in folds:
        if not verify_no_label_support_leakage(clean_observations, fold, embargo_sec=embargo_sec):
            raise RuntimeError(f"Label-support leakage detected in fold {fold.fold_index}")
        if not fold.train_indices or not fold.test_indices:
            continue

        train_obs = [clean_observations[i] for i in fold.train_indices]
        test_obs = [clean_observations[i] for i in fold.test_indices]
        train_y = [1 if o.label > 0.5 else 0 for o in train_obs]
        if len(set(train_y)) < 2:
            continue

        # Strictly fold-local standardization & payoff estimation
        scaler = FoldLocalStandardizer.fit(train_obs, names)
        X_train = scaler.transform_many(train_obs)
        X_test = scaler.transform_many(test_obs)
        model = RegularizedLogisticModel.fit(X_train, train_y, names, l2_lambda=l2_lambda)
        payoff_model = ActionConditionedPayoffModel.fit(train_obs)
        p_intercept = sum(train_y) / float(len(train_y))

        for obs, x_te in zip(test_obs, X_test):
            y_te = 1 if obs.label > 0.5 else 0
            p_hat = model.predict_proba_one(x_te)
            ev_hat = payoff_model.expected_net_dollars(p_hat)
            actual_pnl = float(obs.net_pnl_dollars) if obs.net_pnl_dollars is not None else 0.0

            oof_y.append(y_te)
            oof_p_model.append(p_hat)
            oof_p_intercept.append(p_intercept)
            oof_eval_groups.add(obs.group_id)

            baseline_total_net += actual_pnl
            if ev_hat > ev_threshold_dollars:
                model_total_net += actual_pnl
                model_selected += 1

    eval_groups = len(oof_eval_groups)
    if eval_groups < WP5B_MIN_EVAL_GROUPS or not oof_y:
        msg = f"eval_groups={eval_groups} < {WP5B_MIN_EVAL_GROUPS} after grouped purging"
        feas = WP5BFeasibilityCheck(
            passed=False,
            n_groups=n_groups,
            eval_groups=eval_groups,
            active_weeks=active_weeks,
            minority_class_count=minority,
            feature_count=len(names),
            reasons=(msg,),
        )
        return S04LogisticEvaluationReport(
            status="INSUFFICIENT_EVIDENCE",
            feature_names=names,
            feasibility=feas,
            oof_count=len(oof_y),
            oof_log_loss=None,
            intercept_only_log_loss=None,
            oof_brier_score=None,
            intercept_only_brier_score=None,
            model_action_ev_total_net_dollars=None,
            baseline_total_net_dollars=None,
            model_selected_trades=model_selected,
            beats_intercept_only=False,
            beats_deterministic_baseline=False,
            reasons=(msg,),
            created_at_utc=ts,
        )

    ll_model = _log_loss(oof_y, oof_p_model)
    ll_inter = _log_loss(oof_y, oof_p_intercept)
    br_model = _brier_score(oof_y, oof_p_model)
    br_inter = _brier_score(oof_y, oof_p_intercept)

    beats_inter = (ll_model < ll_inter) and (br_model < br_inter)
    beats_base = model_total_net > baseline_total_net

    reasons: list[str] = []
    if not beats_inter:
        reasons.append(
            f"Did not beat intercept-only model (log_loss {ll_model:.4f} vs {ll_inter:.4f}, "
            f"brier {br_model:.4f} vs {br_inter:.4f})"
        )
    if not beats_base:
        reasons.append(
            f"Did not beat frozen deterministic baseline ({model_total_net:.2f} vs {baseline_total_net:.2f} USD)"
        )

    feas = WP5BFeasibilityCheck(
        passed=True,
        n_groups=n_groups,
        eval_groups=eval_groups,
        active_weeks=active_weeks,
        minority_class_count=minority,
        feature_count=len(names),
        reasons=(),
    )
    status: Literal["FEASIBILITY_PASS", "FEASIBILITY_FAIL"] = (
        "FEASIBILITY_PASS" if (beats_inter and beats_base) else "FEASIBILITY_FAIL"
    )
    return S04LogisticEvaluationReport(
        status=status,
        feature_names=names,
        feasibility=feas,
        oof_count=len(oof_y),
        oof_log_loss=round(ll_model, 6),
        intercept_only_log_loss=round(ll_inter, 6),
        oof_brier_score=round(br_model, 6),
        intercept_only_brier_score=round(br_inter, 6),
        model_action_ev_total_net_dollars=round(model_total_net, 4),
        baseline_total_net_dollars=round(baseline_total_net, 4),
        model_selected_trades=model_selected,
        beats_intercept_only=beats_inter,
        beats_deterministic_baseline=beats_base,
        reasons=tuple(reasons),
        created_at_utc=ts,
    )
