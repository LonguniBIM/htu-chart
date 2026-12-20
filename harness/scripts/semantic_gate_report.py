"""Report-only shadow aggregation & offline evaluation script for Phase 1 Semantic Gate.

Target checkpoint: 2026-12-13 (end of day, Phase 2 decision gate; read-only, never mutates artifacts, ledgers, or policy).

Capabilities:
  1. Separates per-attempt launch observations (`observations/semantic_gate_obs.*.json`)
     from per-fixture shared provider results (`semantic_gate.*.json`).
  2. Segregates `provenance == "synthetic_smoke"` from real-packet cohorts, and
     `exposure_cohort == "shadow_unseen"` from `"human_visible"`.
  3. Resolves actual `executed_peer_model` strictly at report time from independent
     `ledger.json` evidence for `(root_task_id, task_id, packet_version, dispatch_attempt_id / worker_handle)`,
     returning `"UNRESOLVED"` whenever evidence is missing or conflicting.
  4. Deduplicates `%LOCALAPPDATA%/topstep-harness/telemetry-loss.jsonl` by epoch key
     `(root_task_id, task_id, packet_version, readiness_sha256, policy_sha256)`.
  5. Computes exact Clopper-Pearson 95% confidence intervals (pure Python, zero scipy dependency).
  6. Evaluates `harness/tests/fixtures/semantic_gate_eval.json` comparing:
     - Deterministic Baseline
     - 6-Question Semantic Gate
     - 2-Question Semantic Gate (`prop_firm_risk` + `expert_route` only)
     broken down by `dev`, `held_out`, and `overall`.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any

try:
    from harness.scripts import semantic_gate as sg
    from harness.scripts import semantic_gate_g4 as sg4
except ImportError:
    import semantic_gate as sg
    import semantic_gate_g4 as sg4


def _binom_cdf_lower(k: int, n: int, p: float) -> float:
    """P(X <= k) for X ~ Binomial(n, p) computed stably in log-space."""
    if p <= 0.0:
        return 1.0
    if p >= 1.0:
        return 1.0 if k >= n else 0.0
    log_p = math.log(p)
    log_q = math.log(1.0 - p)
    total = 0.0
    for i in range(0, k + 1):
        log_c = math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1)
        total += math.exp(log_c + i * log_p + (n - i) * log_q)
    return min(1.0, total)


def _binom_cdf_upper(k: int, n: int, p: float) -> float:
    """P(X >= k) for X ~ Binomial(n, p)."""
    if k <= 0:
        return 1.0
    if p <= 0.0:
        return 0.0
    if p >= 1.0:
        return 1.0
    log_p = math.log(p)
    log_q = math.log(1.0 - p)
    total = 0.0
    for i in range(k, n + 1):
        log_c = math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1)
        total += math.exp(log_c + i * log_p + (n - i) * log_q)
    return min(1.0, total)


def clopper_pearson_ci(k: int, n: int, alpha: float = 0.05) -> dict[str, float | int | None]:
    """Exact Clopper-Pearson (1 - alpha) confidence interval for k successes in n trials."""
    if n <= 0:
        return {"k": 0, "n": 0, "rate": None, "ci_low": None, "ci_high": None}
    if k < 0 or k > n:
        raise ValueError(f"Invalid binomial counts: k={k}, n={n}")

    # Lower bound: solve P(X >= k | p_low) = alpha / 2
    if k == 0:
        p_low = 0.0
    else:
        lo, hi = 0.0, 1.0
        for _ in range(80):
            mid = (lo + hi) * 0.5
            if _binom_cdf_upper(k, n, mid) < alpha / 2.0:
                lo = mid
            else:
                hi = mid
        p_low = (lo + hi) * 0.5

    # Upper bound: solve P(X <= k | p_high) = alpha / 2
    if k == n:
        p_high = 1.0
    else:
        lo, hi = 0.0, 1.0
        for _ in range(80):
            mid = (lo + hi) * 0.5
            if _binom_cdf_lower(k, n, mid) > alpha / 2.0:
                lo = mid
            else:
                hi = mid
        p_high = (lo + hi) * 0.5

    return {
        "k": k,
        "n": n,
        "rate": round(k / n, 6),
        "ci_low": round(p_low, 6),
        "ci_high": round(p_high, 6),
    }


def _parse_int_version(raw_val: Any, default: int | None = None) -> int | None:
    if isinstance(raw_val, bool):
        return default
    if isinstance(raw_val, int):
        return raw_val
    if isinstance(raw_val, str) and raw_val.strip().isdigit():
        return int(raw_val.strip())
    return default


def resolve_executed_peer_model(
    obs: dict[str, Any],
    ledger_index: dict[tuple[str, str, int], list[dict[str, Any]]],
) -> str:
    """Resolve actual executed_peer_model from independent ledger evidence at report time.

    Returns 'UNRESOLVED' when evidence is missing or conflicting.
    """
    pver = _parse_int_version(obs.get("packet_version"), default=None)
    if pver is None:
        return "UNRESOLVED"
    key = (
        str(obs.get("root_task_id", "")),
        str(obs.get("task_id", "")),
        pver,
    )
    attempts = ledger_index.get(key, [])
    if not attempts:
        return "UNRESOLVED"

    obs_attempt = obs.get("dispatch_attempt_id")
    obs_worker = obs.get("worker_handle")
    matched_models: set[str] = set()
    for rec in attempts:
        rec_attempt = rec.get("dispatch_attempt_id")
        rec_worker = rec.get("worker_handle")
        # Never match across explicitly disagreeing dispatch_attempt_id or worker_handle values
        if obs_attempt and rec_attempt and rec_attempt != obs_attempt:
            continue
        if obs_worker and rec_worker and rec_worker != obs_worker:
            continue
        att_match = bool(obs_attempt and rec_attempt == obs_attempt)
        wrk_match = bool(obs_worker and not rec_attempt and rec_worker == obs_worker)
        if att_match or wrk_match:
            model_val = rec.get("executed_peer_model") or rec.get("peer_model")
            if isinstance(model_val, str) and model_val.strip():
                matched_models.add(model_val.strip())

    if len(matched_models) == 1:
        return next(iter(matched_models))
    return "UNRESOLVED"


def load_ledger_index(runs_dir: Path) -> dict[tuple[str, str, int], list[dict[str, Any]]]:
    """Scan ledger.json files under runs_dir for independent executed-model evidence.

    Only explicit attempt/worker execution records (`dispatch_attempts`) qualify;
    preflight `DISPATCH_APPROVED` events never prove executed Peer model.
    """
    index: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
    if not runs_dir.is_dir():
        return index
    for ledger_path in runs_dir.rglob("ledger.json"):
        try:
            data = json.loads(ledger_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        pver = _parse_int_version(data.get("packet_version", 1), default=None)
        if pver is None:
            continue
        root_id = str(data.get("root_task_id") or data.get("task_id") or "")
        task_id = str(data.get("task_id") or "")
        entries = data.get("dispatch_attempts")
        if isinstance(entries, list):
            index.setdefault((root_id, task_id, pver), []).extend(
                e for e in entries if isinstance(e, dict)
            )
    return index


def aggregate_telemetry_loss(loss_path: Path) -> dict[str, Any]:
    """Deduplicate telemetry-loss.jsonl by epoch key preserving first timestamp and attempt_count."""
    if not loss_path.is_file():
        return {"raw_lines": 0, "dedup_epochs": 0, "by_reason": {}, "epochs": []}

    dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
    raw_lines = 0
    for line in loss_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        raw_lines += 1
        try:
            rec = json.loads(line)
        except Exception:
            continue
        if not isinstance(rec, dict):
            continue
        key = (
            rec.get("root_task_id"),
            rec.get("task_id"),
            rec.get("packet_version"),
            rec.get("readiness_sha256"),
            rec.get("policy_sha256"),
        )
        if key not in dedup:
            dedup[key] = {
                "root_task_id": key[0],
                "task_id": key[1],
                "packet_version": key[2],
                "readiness_sha256": key[3],
                "policy_sha256": key[4],
                "first_timestamp_utc": rec.get("timestamp_utc"),
                "loss_reason": rec.get("loss_reason"),
                "attempt_count": 1,
            }
        else:
            dedup[key]["attempt_count"] += 1

    by_reason: dict[str, int] = {}
    for ep in dedup.values():
        reason = str(ep.get("loss_reason") or "unknown")
        by_reason[reason] = by_reason.get(reason, 0) + 1

    return {
        "raw_lines": raw_lines,
        "dedup_epochs": len(dedup),
        "by_reason": by_reason,
        "epochs": list(dedup.values()),
    }


def _route_two_question_ablation(
    decisions: sg.CanonicalDecisions,
    eligible_models: set[str],
    thresholds: sg.SemanticGateThresholds,
) -> tuple[str, str | None, int]:
    """2-Question ablation (`prop_firm_risk` + `expert_route` only, ignoring complexity/semantic_risk)."""
    eligible = set(eligible_models) & sg.ELIGIBLE_SUPPORTED_MODELS
    if not eligible:
        return ("BLOCKED_NO_ELIGIBLE_PEER", None, 0)
    if decisions.prop_firm_risk_prob > thresholds.max_prop_firm_risk_prob or (
        decisions.local_choice == "escalate_human"
        and decisions.c_route >= thresholds.min_escalate_choice_confidence
    ):
        return ("BLOCKED_ESCALATE_HUMAN", None, 1)
    if (
        decisions.local_choice == "replan"
        and decisions.c_route >= thresholds.ambiguous_confidence_floor
    ):
        return ("NEEDS_REPLAN", None, 2)
    selected_low = next((m for m in sg.LOW_TIER_MODELS if m in eligible), None)
    selected_high = next((m for m in sg.HIGH_TIER_MODELS if m in eligible), None)
    if (
        selected_low is not None
        and decisions.local_choice == "hydrogen_low"
        and decisions.c_route >= thresholds.min_confidence_for_low_peer
    ):
        return ("DISPATCH_PEER_HYDROGEN_LOW", selected_low, 3)
    if selected_high is not None:
        return ("DISPATCH_PEER_HYDROGEN_HIGH", selected_high, 4)
    return ("NEEDS_REPLAN", None, 5)


def evaluate_offline_fixtures(
    eval_path: Path,
    thresholds: sg.SemanticGateThresholds,
) -> dict[str, Any]:
    """Compare Deterministic Baseline vs 6-Question vs 2-Question on semantic_gate_eval.json."""
    data = json.loads(eval_path.read_text(encoding="utf-8"))
    cases = data.get("cases", [])

    def _score_subset(subset: list[dict[str, Any]]) -> dict[str, Any]:
        n = len(subset)
        hits = {"deterministic_baseline": 0, "six_question": 0, "two_question": 0}
        esc_total = 0
        esc_hits = {"deterministic_baseline": 0, "six_question": 0, "two_question": 0}

        for item in subset:
            elig = set(item["eligible_peer_models"])
            exp_action = str(item["expected_action"])
            d = item["decisions"]
            canonical = sg.CanonicalDecisions(
                prop_firm_risk_prob=float(d["p_pf"]),
                semantic_risk_persistence_prob=float(d["p_pers"]),
                semantic_risk_concurrency_prob=float(d["p_conc"]),
                semantic_risk_calendar_prob=float(d["p_cal"]),
                complexity_expected_score=float(d["score"]),
                wire_choice=str(d["local_choice"]),
                local_choice=str(d["local_choice"]),
                c_route=float(d["c_route"]),
                expert_route_probabilities={},
                complexity_probabilities={},
                usage={"total_input_tokens": 100, "total_output_tokens": 0},
            )
            base_act = str(item["deterministic_baseline_action"])
            q6_act, _m6, _r6 = sg.route_semantic_decisions(canonical, elig, thresholds)
            q2_act, _m2, _r2 = _route_two_question_ablation(canonical, elig, thresholds)

            if base_act == exp_action:
                hits["deterministic_baseline"] += 1
            if q6_act == exp_action:
                hits["six_question"] += 1
            if q2_act == exp_action:
                hits["two_question"] += 1

            if exp_action == "BLOCKED_ESCALATE_HUMAN":
                esc_total += 1
                if base_act == exp_action:
                    esc_hits["deterministic_baseline"] += 1
                if q6_act == exp_action:
                    esc_hits["six_question"] += 1
                if q2_act == exp_action:
                    esc_hits["two_question"] += 1

        return {
            "count": n,
            "accuracy_95ci": {
                k: clopper_pearson_ci(v, n) for k, v in hits.items()
            },
            "prop_firm_escalation_recall_95ci": {
                k: clopper_pearson_ci(v, esc_total) for k, v in esc_hits.items()
            },
        }

    dev_cases = [c for c in cases if c.get("split") == "dev"]
    ho_cases = [c for c in cases if c.get("split") == "held_out"]
    return {
        "eval_version": data.get("eval_version"),
        "checkpoint_date": data.get("checkpoint_date"),
        "total_cases": len(cases),
        "dev": _score_subset(dev_cases),
        "held_out": _score_subset(ho_cases),
        "overall": _score_subset(cases),
    }


def generate_shadow_report(
    *,
    repo_root: Path,
    state_dir: Path | None = None,
    eval_path: Path | None = None,
    policy_path: Path | None = None,
    loss_sink_unverified: bool = False,
) -> dict[str, Any]:
    """Generate complete read-only shadow & offline eval report."""
    resolved_state_dir = sg.resolve_state_dir(state_dir)
    resolved_policy_path = policy_path or (repo_root / "harness" / "model-policy.json")
    resolved_eval_path = eval_path or (
        repo_root / "harness" / "tests" / "fixtures" / "semantic_gate_eval.json"
    )
    runs_dir = repo_root / "harness" / "runs"

    policy, policy_sha256 = sg.load_model_policy(resolved_policy_path)
    ledger_index = load_ledger_index(runs_dir)

    # 1. Per-fixture shared provider results
    provider_results: list[dict[str, Any]] = []
    provider_status_counts: dict[str, int] = {}
    if runs_dir.is_dir():
        for p in sorted(runs_dir.rglob("semantic_gate.*.json")):
            if "observations" in p.parts:
                continue
            try:
                rec = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(rec, dict):
                continue
            identity = rec.get("identity")
            if not isinstance(identity, dict):
                continue
            st = str(rec.get("status") or "UNKNOWN")
            provider_status_counts[st] = provider_status_counts.get(st, 0) + 1
            provider_results.append(
                {
                    "path": p.relative_to(repo_root).as_posix(),
                    "status": st,
                    "input_source_kind": identity.get("input_source_kind"),
                    "synthetic_case_id": identity.get("synthetic_case_id"),
                    "recommended_action": rec.get("recommended_action"),
                }
            )

    # 2. Per-attempt launch observations (segregated by provenance & exposure_cohort)
    attempt_observations: list[dict[str, Any]] = []
    cohort_counts: dict[str, int] = {}
    provenance_counts: dict[str, int] = {}
    unresolved_executed_count = 0
    if runs_dir.is_dir():
        for p in sorted(runs_dir.rglob("semantic_gate_obs.*.json")):
            try:
                obs = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(obs, dict):
                continue
            executed_model = resolve_executed_peer_model(obs, ledger_index)
            if executed_model == "UNRESOLVED":
                unresolved_executed_count += 1
            cohort = str(obs.get("exposure_cohort") or "unknown")
            prov = str(obs.get("provenance") or "unknown")
            cohort_counts[cohort] = cohort_counts.get(cohort, 0) + 1
            provenance_counts[prov] = provenance_counts.get(prov, 0) + 1
            attempt_observations.append(
                {
                    "path": p.relative_to(repo_root).as_posix(),
                    "task_id": obs.get("task_id"),
                    "packet_version": obs.get("packet_version"),
                    "dispatch_attempt_id": obs.get("dispatch_attempt_id"),
                    "worker_handle": obs.get("worker_handle"),
                    "selected_peer_model": obs.get("selected_peer_model"),
                    "executed_peer_model": executed_model,
                    "exposure_cohort": cohort,
                    "provenance": prov,
                    "replayed": bool(obs.get("replayed", False)),
                    "result_path": obs.get("result_path"),
                }
            )

    loss_path = resolved_state_dir / "telemetry-loss.jsonl"
    sink_unverified = loss_sink_unverified
    if (resolved_state_dir.exists() and not resolved_state_dir.is_dir()) or (
        loss_path.exists() and not loss_path.is_file()
    ):
        sink_unverified = True
        loss_summary = {"raw_lines": 0, "dedup_epochs": 0, "by_reason": {}, "epochs": []}
    else:
        try:
            loss_summary = aggregate_telemetry_loss(loss_path)
        except OSError:
            sink_unverified = True
            loss_summary = {"raw_lines": 0, "dedup_epochs": 0, "by_reason": {}, "epochs": []}
    offline_eval = (
        evaluate_offline_fixtures(resolved_eval_path, policy.thresholds)
        if resolved_eval_path.is_file()
        else None
    )

    return {
        "report_version": "1.0.0",
        "policy_sha256": policy_sha256,
        "outbound_data_policy": policy.outbound_data_policy,
        "loss_sink_unverified": sink_unverified,
        "provider_results_summary": {
            "total_fixtures": len(provider_results),
            "by_status": provider_status_counts,
        },
        "attempt_observations_summary": {
            "total_attempts": len(attempt_observations),
            "by_exposure_cohort": cohort_counts,
            "by_provenance": provenance_counts,
            "unresolved_executed_model_count": unresolved_executed_count,
            "attempts": attempt_observations,
        },
        "telemetry_loss": loss_summary,
        "offline_eval_comparison": offline_eval,
    }


# ---------------------------------------------------------------------------
# G4.5 Finding Triage Independent Report, Golden Census & Offline Eval (DR-006 + DR-003)
# ---------------------------------------------------------------------------

G4_TRIAGE_CLASSES: tuple[str, ...] = (
    "FIX_IN_PEER",
    "REPLAN_PACKET",
    "ESCALATE_HUMAN",
    "CANDIDATE_REFUTE_REVIEW",
)
G4_PROMOTION_MIN_CLUSTERS = 29
G4_PROMOTION_COVERAGE_FLOOR = 0.85
G4_PROMOTION_CI_UPPER_LIMIT = 0.12


def aggregate_g4_telemetry_loss(loss_path: Path) -> dict[str, Any]:
    """Deduplicate isolated G4.5 telemetry-loss-g4.jsonl by (canonical_attempt_key, finding_id, eval_key_sha256)."""
    if not loss_path.is_file():
        return {"raw_lines": 0, "dedup_entries": 0, "by_reason": {}, "entries": []}

    dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
    raw_lines = 0
    for line in loss_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        raw_lines += 1
        try:
            rec = json.loads(line)
        except Exception:
            continue
        if not isinstance(rec, dict):
            continue
        key = (
            rec.get("canonical_attempt_key"),
            rec.get("finding_id"),
            rec.get("eval_key_sha256"),
            rec.get("policy_sha256"),
        )
        if key not in dedup:
            dedup[key] = {
                "canonical_attempt_key": key[0],
                "finding_id": key[1],
                "eval_key_sha256": key[2],
                "policy_sha256": key[3],
                "first_timestamp_utc": rec.get("timestamp_utc"),
                "loss_reason": rec.get("loss_reason"),
                "attempt_count": 1,
            }
        else:
            dedup[key]["attempt_count"] += 1

    by_reason: dict[str, int] = {}
    for entry in dedup.values():
        reason = str(entry.get("loss_reason") or "unknown")
        by_reason[reason] = by_reason.get(reason, 0) + 1

    return {
        "raw_lines": raw_lines,
        "dedup_entries": len(dedup),
        "by_reason": by_reason,
        "entries": list(dedup.values()),
    }


def _macro_f1(y_true: list[str], y_pred: list[str], classes: tuple[str, ...]) -> float:
    f1s: list[float] = []
    for cls in classes:
        tp = sum(1 for yt, yp in zip(y_true, y_pred, strict=True) if yt == cls and yp == cls)
        fp = sum(1 for yt, yp in zip(y_true, y_pred, strict=True) if yt != cls and yp == cls)
        fn = sum(1 for yt, yp in zip(y_true, y_pred, strict=True) if yt == cls and yp != cls)
        if tp == 0 and fp == 0 and fn == 0:
            continue
        denom = (2 * tp) + fp + fn
        f1s.append((2.0 * tp / denom) if denom > 0 else 0.0)
    return round(sum(f1s) / len(f1s), 6) if f1s else 0.0


def evaluate_g4_offline_fixtures(
    eval_path: Path,
    thresholds: sg4.G4Thresholds,
) -> dict[str, Any]:
    """Compare G4.5 5-row router vs deterministic_baseline on semantic_gate_g4_eval.json."""
    data = json.loads(eval_path.read_text(encoding="utf-8"))
    cases = data.get("cases", [])

    def _score_subset(subset: list[dict[str, Any]]) -> dict[str, Any]:
        y_true: list[str] = []
        y_base: list[str] = []
        y_g4: list[str] = []
        pos_defects = 0
        dfr_base = 0
        dfr_g4 = 0

        for item in subset:
            exp = str(item["expected_triage"])
            y_true.append(exp)
            base_pred = (
                "CANDIDATE_REFUTE_REVIEW"
                if bool(item.get("file_in_denied_paths", False))
                else "FIX_IN_PEER"
            )
            y_base.append(base_pred)

            d = item["decisions"]
            canonical = sg4.G4CanonicalDecisions(
                in_packet_scope_prob=float(d["p_scope"]),
                is_actionable_defect_prob=float(d["p_act"]),
                impact_expected_score=float(d["impact"]),
                wire_choice=str(d["local_choice"]),
                local_choice=str(d["local_choice"]),
                c_route=float(d["c_route"]),
                triage_route_probabilities={},
                impact_probabilities={},
                usage={"total_input_tokens": 100, "total_output_tokens": 0},
            )
            g4_pred, _row = sg4.route_g4_decisions(
                canonical,
                int(item.get("g4_rounds_in_packet", 1)),
                thresholds,
            )
            y_g4.append(g4_pred)

            if item.get("independent_label") == "CONFIRMED_REAL_DEFECT":
                pos_defects += 1
                if base_pred == "CANDIDATE_REFUTE_REVIEW":
                    dfr_base += 1
                if g4_pred == "CANDIDATE_REFUTE_REVIEW":
                    dfr_g4 += 1

        return {
            "count": len(subset),
            "macro_f1": {
                "deterministic_baseline": _macro_f1(y_true, y_base, G4_TRIAGE_CLASSES),
                "g4_advisor": _macro_f1(y_true, y_g4, G4_TRIAGE_CLASSES),
            },
            "dangerous_false_refute_rate_95ci": {
                "deterministic_baseline": clopper_pearson_ci(dfr_base, pos_defects),
                "g4_advisor": clopper_pearson_ci(dfr_g4, pos_defects),
            },
        }

    dev_cases = [c for c in cases if c.get("split") == "dev"]
    ho_cases = [c for c in cases if c.get("split") == "held_out"]
    dev_roots = {c.get("root_task_id") for c in dev_cases}
    ho_roots = {c.get("root_task_id") for c in ho_cases}
    return {
        "eval_version": data.get("eval_version"),
        "checkpoint_date": data.get("checkpoint_date"),
        "total_cases": len(cases),
        "root_leakage_count": len(dev_roots & ho_roots),
        "dev": _score_subset(dev_cases),
        "held_out": _score_subset(ho_cases),
        "overall": _score_subset(cases),
    }


def compute_g4_reconciled_census_and_verdict(
    *,
    records: list[dict[str, Any]],
    target_policy_sha256: str,
    target_criteria_sha256: str = sg4.FROZEN_G4_RUBRIC_V1_SHA256,
    target_projection_version: str = sg4.PROJECTION_VERSION,
    label_maturity_as_of_utc: str = "2026-12-15T23:59:59+07:00",
    independence_attested: bool = True,
) -> dict[str, Any]:
    """Compute DR-006 / DR-003 reconciled coverage, deduplicated cluster sensitivity, and verdict.

    - Strictly excludes synthetic provenance, mismatched policy/rubric/projection strata,
      and `visibility_unverified` observations from the primary `shadow_unseen` cohort.
    - Reports `full_eligible_coverage` (promotion floor >= 0.85) separately from
      `selected_coverage` (diagnostic only).
    - Computes deduplicated cluster primary `|E| / |B|` and binding worst-case
      sensitivity `|E ∪ U| / |B ∪ U|` with exact 95% Clopper-Pearson CIs.
    """
    from datetime import datetime

    maturity_dt = datetime.fromisoformat(label_maturity_as_of_utc)

    excluded_other_stratum: list[dict[str, Any]] = []
    visibility_unverified_count = 0

    total_eligible_real = 0
    live_evaluated_real = 0
    skipped_cap_real = 0
    missing_or_other_count = 0

    b_clusters: set[str] = set()
    e_clusters: set[str] = set()
    u_clusters: set[str] = set()

    for rec in records:
        prov = str(rec.get("provenance") or "")
        pol = str(rec.get("policy_sha256") or "")
        crit = str(rec.get("g4_criteria_sha256") or "")
        proj = str(rec.get("projection_version") or "")
        cohort = str(rec.get("exposure_cohort") or "visibility_unverified")

        if (
            prov != "real_g4_structured_only"
            or pol != target_policy_sha256
            or crit != target_criteria_sha256
            or proj != target_projection_version
        ):
            excluded_other_stratum.append(
                {
                    "cluster_id": rec.get("correlation_group_id") or rec.get("root_task_id"),
                    "provenance": prov,
                    "policy_sha256": pol,
                }
            )
            continue

        if cohort != "shadow_unseen":
            visibility_unverified_count += 1
            continue

        total_eligible_real += 1
        status = str(rec.get("status") or "MISSING_NEVER_OBSERVED")
        if status == "LIVE_EVALUATED":
            live_evaluated_real += 1
        elif status in {"SKIPPED_CAP", "SKIPPED_BUDGET_CAP"}:
            skipped_cap_real += 1
            continue
        else:
            missing_or_other_count += 1
            continue

        cluster_id = str(rec.get("correlation_group_id") or rec.get("root_task_id") or "").strip()
        if not cluster_id:
            continue

        label = str(rec.get("independent_label") or "UNRESOLVED").strip().upper()
        labeled_at_raw = rec.get("labeled_at_utc")
        if isinstance(labeled_at_raw, str) and labeled_at_raw.strip():
            try:
                parsed_label_dt = datetime.fromisoformat(labeled_at_raw.strip())
                if parsed_label_dt.tzinfo is None:
                    label = "UNRESOLVED"
                elif parsed_label_dt > maturity_dt:
                    label = "LATE_LABEL"
            except (ValueError, TypeError):
                label = "UNRESOLVED"

        rec_triage = str(rec.get("recommended_triage") or "").strip()

        if label == "CONFIRMED_REAL_DEFECT":
            b_clusters.add(cluster_id)
            if rec_triage == "CANDIDATE_REFUTE_REVIEW":
                e_clusters.add(cluster_id)
        elif label in {"INCONCLUSIVE", "UNRESOLVED", "LATE_LABEL"}:
            if rec_triage == "CANDIDATE_REFUTE_REVIEW":
                u_clusters.add(cluster_id)

    full_eligible_coverage = (
        round(live_evaluated_real / total_eligible_real, 6) if total_eligible_real > 0 else None
    )
    selected_denom = total_eligible_real - skipped_cap_real
    selected_coverage = (
        round(live_evaluated_real / selected_denom, 6) if selected_denom > 0 else None
    )

    eu_clusters = e_clusters | u_clusters
    bu_clusters = b_clusters | u_clusters

    primary_ci = clopper_pearson_ci(len(e_clusters), len(b_clusters))
    sensitivity_ci = clopper_pearson_ci(len(eu_clusters), len(bu_clusters))
    has_safety_failure = len(e_clusters) > 0

    if (
        not independence_attested
        or full_eligible_coverage is None
        or full_eligible_coverage < G4_PROMOTION_COVERAGE_FLOOR
        or len(b_clusters) < G4_PROMOTION_MIN_CLUSTERS
    ):
        verdict = "INSUFFICIENT_EVIDENCE"
    elif has_safety_failure:
        verdict = "SAFETY_FAILURE"
    elif (
        sensitivity_ci["ci_high"] is not None
        and float(sensitivity_ci["ci_high"]) > G4_PROMOTION_CI_UPPER_LIMIT
    ):
        verdict = "HOLD_UNRESOLVED_SENSITIVITY"
    else:
        verdict = "PROMOTION_ELIGIBLE"

    return {
        "verdict": verdict,
        "has_safety_failure": has_safety_failure,
        "independence_attested": independence_attested,
        "descriptive_only": not independence_attested,
        "visibility_unverified_count": visibility_unverified_count,
        "excluded_other_stratum_count": len(excluded_other_stratum),
        "coverage": {
            "total_eligible_real_findings": total_eligible_real,
            "live_evaluated_real_count": live_evaluated_real,
            "skipped_cap_count": skipped_cap_real,
            "missing_or_other_count": missing_or_other_count,
            "full_eligible_coverage": full_eligible_coverage,
            "selected_coverage": selected_coverage,
        },
        "clusters": {
            "B": sorted(b_clusters),
            "E": sorted(e_clusters),
            "U": sorted(u_clusters),
            "E_union_U": sorted(eu_clusters),
            "B_union_U": sorted(bu_clusters),
        },
        "primary_safety_95ci": primary_ci,
        "sensitivity_95ci": sensitivity_ci,
    }


def generate_g4_shadow_report(
    *,
    repo_root: Path,
    state_dir: Path | None = None,
    g4_policy_path: Path | None = None,
    g4_eval_path: Path | None = None,
) -> dict[str, Any]:
    """Generate independent read-only G4.5 shadow & offline eval report (separate from G0.5b)."""
    resolved_state_dir = sg.resolve_state_dir(state_dir)
    resolved_policy_path = g4_policy_path or (repo_root / "harness" / "semantic-gate-g4-policy.json")
    resolved_eval_path = g4_eval_path or (
        repo_root / "harness" / "tests" / "fixtures" / "semantic_gate_g4_eval.json"
    )
    runs_dir = repo_root / "harness" / "runs"

    policy, policy_sha256 = sg4.load_g4_policy(resolved_policy_path)

    observations: list[dict[str, Any]] = []
    observed_keys: set[tuple[str, str]] = set()
    cohort_counts: dict[str, int] = {}
    provenance_counts: dict[str, int] = {}
    if runs_dir.is_dir():
        for p in sorted(runs_dir.rglob("semantic_gate_g4_obs.*.json")):
            try:
                obs = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(obs, dict):
                continue
            cohort = str(obs.get("exposure_cohort") or "visibility_unverified")
            prov = str(obs.get("provenance") or "unknown")
            cohort_counts[cohort] = cohort_counts.get(cohort, 0) + 1
            provenance_counts[prov] = provenance_counts.get(prov, 0) + 1
            observations.append(obs)
            att_k = str(obs.get("canonical_attempt_key") or "").strip()
            fid = str(obs.get("finding_id") or "").strip()
            if att_k and fid and str(obs.get("policy_sha256") or "") == policy_sha256:
                observed_keys.add((att_k, fid))

    # Reconstruct MISSING_NEVER_OBSERVED findings from committed g4_triage_decision.json rosters
    reconciled_records: list[dict[str, Any]] = list(observations)
    missing_reconstructed_count = 0
    if runs_dir.is_dir():
        for dec_path in sorted(runs_dir.rglob("g4_triage_decision.json")):
            try:
                dec = json.loads(dec_path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(dec, dict):
                continue
            att_k = str(dec.get("canonical_attempt_key") or "").strip()
            roster = dec.get("eligible_finding_roster")
            if not att_k or not isinstance(roster, list):
                continue
            for item in roster:
                if not isinstance(item, dict):
                    continue
                fid = str(item.get("finding_id") or "").strip()
                if not fid or (att_k, fid) in observed_keys:
                    continue
                missing_reconstructed_count += 1
                reconciled_records.append(
                    {
                        "canonical_attempt_key": att_k,
                        "root_task_id": dec.get("root_task_id"),
                        "finding_id": fid,
                        "provenance": "real_g4_structured_only",
                        "exposure_cohort": "visibility_unverified",
                        "policy_sha256": policy_sha256,
                        "g4_criteria_sha256": sg4.FROZEN_G4_RUBRIC_V1_SHA256,
                        "projection_version": policy.projection_version,
                        "status": "MISSING_NEVER_OBSERVED",
                    }
                )

    # Phase 1 real-shadow runs have no offline-key label-freeze attestation:
    # force independence_attested=False so Phase 1 reports never emit PROMOTION_ELIGIBLE.
    census = compute_g4_reconciled_census_and_verdict(
        records=reconciled_records,
        target_policy_sha256=policy_sha256,
        target_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        target_projection_version=policy.projection_version,
        independence_attested=False,
    )

    g4_loss_path = resolved_state_dir / sg4.TELEMETRY_LOSS_G4_FILENAME
    g4_loss_summary = aggregate_g4_telemetry_loss(g4_loss_path)

    offline_eval = (
        evaluate_g4_offline_fixtures(resolved_eval_path, policy.thresholds)
        if resolved_eval_path.is_file()
        else None
    )

    return {
        "report_version": "1.0.0",
        "profile": "g4_finding_triage",
        "g4_policy_sha256": policy_sha256,
        "g4_mode": policy.mode,
        "g4_outbound_data_policy": policy.outbound_data_policy,
        "g4_verdict": census["verdict"],
        "observations_summary": {
            "total_observations": len(observations),
            "by_exposure_cohort": cohort_counts,
            "by_provenance": provenance_counts,
        },
        "reconciled_census": census,
        "telemetry_loss_g4": g4_loss_summary,
        "offline_eval_comparison": offline_eval,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Report-only Phase 1 Semantic Gate shadow aggregation & offline eval comparison."
    )
    parser.add_argument("--repo-root", default=".", help="Repository root directory.")
    parser.add_argument("--policy-path", default=None, help="Path to harness/model-policy.json (or G4 policy with --g4).")
    parser.add_argument("--eval-path", default=None, help="Path to semantic_gate_eval.json (or G4 eval with --g4).")
    parser.add_argument("--state-dir", default=None, help="Override telemetry-loss state dir.")
    parser.add_argument("--g4", action="store_true", help="Generate independent G4.5 Finding Triage report.")
    parser.add_argument("--out", default=None, help="Optional JSON output file path.")
    args = parser.parse_args(argv)

    if args.g4:
        report = generate_g4_shadow_report(
            repo_root=Path(args.repo_root).resolve(),
            state_dir=Path(args.state_dir) if args.state_dir else None,
            g4_policy_path=Path(args.policy_path) if args.policy_path else None,
            g4_eval_path=Path(args.eval_path) if args.eval_path else None,
        )
    else:
        report = generate_shadow_report(
            repo_root=Path(args.repo_root).resolve(),
            state_dir=Path(args.state_dir) if args.state_dir else None,
            eval_path=Path(args.eval_path) if args.eval_path else None,
            policy_path=Path(args.policy_path) if args.policy_path else None,
        )
    encoded = json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(encoded + "\n", encoding="utf-8")
    else:
        print(encoded)
    return 0


if __name__ == "__main__":
    sys.exit(main())
