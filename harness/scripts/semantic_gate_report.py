"""Report-only shadow aggregation & offline evaluation script for Phase 1 Semantic Gate.

Target checkpoint: 2026-12-24 (read-only; never mutates artifacts, ledgers, or policy).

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
except ImportError:
    import semantic_gate as sg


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
    epoch_event_models: set[str] = set()
    for rec in attempts:
        rec_attempt = rec.get("dispatch_attempt_id")
        rec_worker = rec.get("worker_handle")
        # Never match across explicitly disagreeing dispatch_attempt_id values even if worker_handle was reused
        if obs_attempt and rec_attempt and rec_attempt != obs_attempt:
            continue
        att_match = bool(obs_attempt and rec_attempt == obs_attempt)
        wrk_match = bool(obs_worker and not rec_attempt and rec_worker == obs_worker)
        if att_match or wrk_match:
            model_val = rec.get("executed_peer_model") or rec.get("peer_model")
            if isinstance(model_val, str) and model_val.strip():
                matched_models.add(model_val.strip())
        elif not rec_attempt and not rec_worker:
            # task_runner.py DISPATCH_APPROVED event (epoch-scoped fallback when unambiguous)
            model_val = rec.get("executed_peer_model") or rec.get("peer_model")
            if isinstance(model_val, str) and model_val.strip():
                epoch_event_models.add(model_val.strip())

    if len(matched_models) == 1:
        return next(iter(matched_models))
    if not matched_models and len(epoch_event_models) == 1:
        return next(iter(epoch_event_models))
    return "UNRESOLVED"


def load_ledger_index(runs_dir: Path) -> dict[tuple[str, str, int], list[dict[str, Any]]]:
    """Scan ledger.json files under runs_dir for independent executed-model evidence.

    Supports both explicit `dispatch_attempts` entries and real `task_runner.py`
    `events` (`kind == "DISPATCH_APPROVED"`, `detail.peer_model`).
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
        events = data.get("events")
        if isinstance(events, list):
            for ev in events:
                if not isinstance(ev, dict) or ev.get("kind") != "DISPATCH_APPROVED":
                    continue
                detail = ev.get("detail")
                if isinstance(detail, dict) and isinstance(detail.get("peer_model"), str):
                    index.setdefault((root_id, task_id, pver), []).append(
                        {"peer_model": detail["peer_model"]}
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
    if (
        sg.LOW_MODEL in eligible
        and decisions.local_choice == "hydrogen_low"
        and decisions.c_route >= thresholds.min_confidence_for_low_peer
    ):
        return ("DISPATCH_PEER_HYDROGEN_LOW", sg.LOW_MODEL, 3)
    if sg.HIGH_MODEL in eligible:
        return ("DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4)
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
            if not isinstance(rec, dict) or "identity" not in rec:
                continue
            st = str(rec.get("status") or "UNKNOWN")
            provider_status_counts[st] = provider_status_counts.get(st, 0) + 1
            provider_results.append(
                {
                    "path": p.relative_to(repo_root).as_posix(),
                    "status": st,
                    "input_source_kind": rec.get("identity", {}).get("input_source_kind"),
                    "synthetic_case_id": rec.get("identity", {}).get("synthetic_case_id"),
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

    loss_summary = aggregate_telemetry_loss(resolved_state_dir / "telemetry-loss.jsonl")
    offline_eval = (
        evaluate_offline_fixtures(resolved_eval_path, policy.thresholds)
        if resolved_eval_path.is_file()
        else None
    )

    return {
        "report_version": "1.0.0",
        "policy_sha256": policy_sha256,
        "outbound_data_policy": policy.outbound_data_policy,
        "loss_sink_unverified": loss_sink_unverified,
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Report-only Phase 1 Semantic Gate shadow aggregation & offline eval comparison."
    )
    parser.add_argument("--repo-root", default=".", help="Repository root directory.")
    parser.add_argument("--policy-path", default=None, help="Path to harness/model-policy.json.")
    parser.add_argument("--eval-path", default=None, help="Path to semantic_gate_eval.json.")
    parser.add_argument("--state-dir", default=None, help="Override telemetry-loss state dir.")
    parser.add_argument("--out", default=None, help="Optional JSON output file path.")
    args = parser.parse_args(argv)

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
