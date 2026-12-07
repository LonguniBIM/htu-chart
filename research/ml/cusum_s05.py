"""WP5B / WP5C S05: Calibrated NIST CUSUM ARL descriptive drift monitor (SPEC §7.6, IG-08).

CRITICAL INVARIANT: Descriptive drift alerts NEVER auto-mutate active strategies.
"""

from __future__ import annotations

import json
import math
import random
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal


@dataclass(frozen=True)
class CusumCalibration:
    """Calibrated NIST tabular CUSUM parameters (k, h) verified against target in-control ARL0."""

    k_allowance: float
    h_threshold: float
    target_arl0: float
    estimated_arl0: float
    estimated_arl1_neg_1sigma: float
    n_simulations: int
    seed: int


def _simulate_two_sided_cusum_arl(
    *,
    k: float,
    h: float,
    shift_sigma: float,
    n_simulations: int,
    max_steps: int,
    seed: int,
) -> float:
    rng = random.Random(seed)
    total_rl = 0
    for _ in range(n_simulations):
        c_pos = 0.0
        c_neg = 0.0
        rl = max_steps
        for step in range(1, max_steps + 1):
            z = rng.gauss(shift_sigma, 1.0)
            c_pos = max(0.0, c_pos + (z - k))
            c_neg = max(0.0, c_neg + (-z - k))
            if c_pos > h or c_neg > h:
                rl = step
                break
        total_rl += rl
    return total_rl / float(n_simulations)


def calibrate_nist_cusum_arl(
    *,
    target_arl0: float = 200.0,
    k_allowance: float = 0.5,
    n_simulations: int = 400,
    seed: int = 20261207,
) -> CusumCalibration:
    """Calibrate NIST tabular CUSUM decision interval ``h`` via binary search to achieve ``ARL0 >= target_arl0``."""
    if target_arl0 < 20.0:
        raise ValueError(f"target_arl0 must be >= 20.0, got {target_arl0}")
    if k_allowance <= 0.0:
        raise ValueError(f"k_allowance must be > 0.0, got {k_allowance}")

    max_steps = int(max(target_arl0 * 8.0, 2000))
    lo, hi = 1.0, 8.0
    max_h = 64.0
    est_hi = _simulate_two_sided_cusum_arl(
        k=k_allowance,
        h=hi,
        shift_sigma=0.0,
        n_simulations=n_simulations,
        max_steps=max_steps,
        seed=seed,
    )
    while est_hi < target_arl0 and hi < max_h:
        lo = hi
        hi = min(max_h, hi * 2.0)
        est_hi = _simulate_two_sided_cusum_arl(
            k=k_allowance,
            h=hi,
            shift_sigma=0.0,
            n_simulations=n_simulations,
            max_steps=max_steps,
            seed=seed,
        )
    if est_hi < target_arl0:
        raise ValueError(
            f"Cannot calibrate CUSUM h <= {max_h} to achieve target_arl0={target_arl0} "
            f"(k_allowance={k_allowance}, max_observed_arl0={est_hi:.2f})"
        )

    best_h = hi

    for _ in range(14):
        mid = 0.5 * (lo + hi)
        est = _simulate_two_sided_cusum_arl(
            k=k_allowance,
            h=mid,
            shift_sigma=0.0,
            n_simulations=n_simulations,
            max_steps=max_steps,
            seed=seed,
        )
        if est >= target_arl0:
            best_h = mid
            hi = mid
        else:
            lo = mid

    # Round UP to 4 decimals so monotonicity guarantees returned h_threshold preserves ARL0 >= target_arl0.
    returned_h = math.ceil(best_h * 10000.0) / 10000.0
    best_arl0 = _simulate_two_sided_cusum_arl(
        k=k_allowance,
        h=returned_h,
        shift_sigma=0.0,
        n_simulations=n_simulations,
        max_steps=max_steps,
        seed=seed,
    )
    if best_arl0 < target_arl0:
        raise ValueError(
            f"Calibrated h_threshold={returned_h} yielded estimated_arl0={best_arl0:.2f} < target_arl0={target_arl0}"
        )

    est_arl1 = _simulate_two_sided_cusum_arl(
        k=k_allowance,
        h=returned_h,
        shift_sigma=-1.0,
        n_simulations=n_simulations,
        max_steps=max_steps,
        seed=seed + 1,
    )
    return CusumCalibration(
        k_allowance=float(k_allowance),
        h_threshold=returned_h,
        target_arl0=float(target_arl0),
        estimated_arl0=round(best_arl0, 2),
        estimated_arl1_neg_1sigma=round(est_arl1, 2),
        n_simulations=n_simulations,
        seed=seed,
    )


@dataclass(frozen=True)
class CusumStepPoint:
    """Single step in the NIST two-sided tabular CUSUM trajectory."""

    index: int
    value: float
    z_score: float
    c_pos: float
    c_neg: float
    alert_triggered: bool


@dataclass(frozen=True)
class CusumMonitorReport:
    """Descriptive NIST CUSUM drift monitor report (never auto-mutates active strategy)."""

    status: Literal["IN_CONTROL", "DRIFT_ALERT_NEGATIVE", "DRIFT_ALERT_POSITIVE", "INSUFFICIENT_OBSERVATIONS"]
    calibration: CusumCalibration
    baseline_mean: float
    baseline_std: float
    observed_count: int
    first_alert_index: int | None
    max_c_pos: float
    max_c_neg: float
    trajectory: tuple[CusumStepPoint, ...]
    auto_mutate_strategy: Literal[False] = False
    requires_owner_review: Literal[True] = True
    created_at_utc: int = 0

    def to_evaluation_run_dict(self, *, eval_run_id: str, campaign_id: str, policy_id: str) -> dict[str, Any]:
        summary = {
            "status": self.status,
            "k_allowance": self.calibration.k_allowance,
            "h_threshold": self.calibration.h_threshold,
            "target_arl0": self.calibration.target_arl0,
            "estimated_arl0": self.calibration.estimated_arl0,
            "estimated_arl1_neg_1sigma": self.calibration.estimated_arl1_neg_1sigma,
            "first_alert_index": self.first_alert_index,
            "max_c_pos": self.max_c_pos,
            "max_c_neg": self.max_c_neg,
            "auto_mutate_strategy": self.auto_mutate_strategy,
            "requires_owner_review": self.requires_owner_review,
        }
        return {
            "eval_run_id": eval_run_id,
            "campaign_id": campaign_id,
            "run_kind": "S05_CUSUM_MONITOR",
            "champion_policy_id": policy_id,
            "challenger_policy_id": None,
            "outcome_status": self.status,
            "n_groups": self.observed_count,
            "pbo_value": None,
            "pbo_status": "NOT_ESTIMABLE",
            "psi_value": None,
            "psi_status": "NOT_ESTIMABLE",
            "summary_json": json.dumps(summary, sort_keys=True),
            "created_at_utc": self.created_at_utc,
        }


def run_nist_cusum_monitor(
    observations: Sequence[float],
    *,
    baseline_mean: float,
    baseline_std: float,
    calibration: CusumCalibration,
    now_utc: int | None = None,
) -> CusumMonitorReport:
    """Run calibrated two-sided NIST CUSUM over standardized post-baseline trade returns (S05)."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    if baseline_std <= 1e-12 or not math.isfinite(baseline_std):
        raise ValueError(f"baseline_std must be finite and > 0, got {baseline_std}")
    if not observations:
        return CusumMonitorReport(
            status="INSUFFICIENT_OBSERVATIONS",
            calibration=calibration,
            baseline_mean=float(baseline_mean),
            baseline_std=float(baseline_std),
            observed_count=0,
            first_alert_index=None,
            max_c_pos=0.0,
            max_c_neg=0.0,
            trajectory=(),
            created_at_utc=ts,
        )

    c_pos = 0.0
    c_neg = 0.0
    max_pos = 0.0
    max_neg = 0.0
    first_alert_idx: int | None = None
    first_alert_dir: Literal["DRIFT_ALERT_NEGATIVE", "DRIFT_ALERT_POSITIVE"] | None = None
    steps: list[CusumStepPoint] = []

    for idx, val in enumerate(observations):
        z = (float(val) - float(baseline_mean)) / float(baseline_std)
        c_pos = max(0.0, c_pos + (z - calibration.k_allowance))
        c_neg = max(0.0, c_neg + (-z - calibration.k_allowance))
        max_pos = max(max_pos, c_pos)
        max_neg = max(max_neg, c_neg)
        triggered = (c_neg > calibration.h_threshold) or (c_pos > calibration.h_threshold)
        if triggered and first_alert_idx is None:
            first_alert_idx = idx
            first_alert_dir = (
                "DRIFT_ALERT_NEGATIVE" if c_neg >= c_pos else "DRIFT_ALERT_POSITIVE"
            )
        steps.append(
            CusumStepPoint(
                index=idx,
                value=float(val),
                z_score=round(z, 6),
                c_pos=round(c_pos, 6),
                c_neg=round(c_neg, 6),
                alert_triggered=triggered,
            )
        )

    final_status: Literal["IN_CONTROL", "DRIFT_ALERT_NEGATIVE", "DRIFT_ALERT_POSITIVE"] = (
        first_alert_dir if first_alert_dir is not None else "IN_CONTROL"
    )
    return CusumMonitorReport(
        status=final_status,
        calibration=calibration,
        baseline_mean=float(baseline_mean),
        baseline_std=float(baseline_std),
        observed_count=len(observations),
        first_alert_index=first_alert_idx,
        max_c_pos=round(max_pos, 6),
        max_c_neg=round(max_neg, 6),
        trajectory=tuple(steps),
        auto_mutate_strategy=False,
        requires_owner_review=True,
        created_at_utc=ts,
    )
