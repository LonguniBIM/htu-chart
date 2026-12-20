"""Read-only Peer model performance tracker and Before/After comparison report.

Compares S-L-P harness task execution metrics across Peer model cohorts
(Baseline: ``gemini-4-hydrogen-*`` vs Candidate: ``gemini-helium-*``) by scanning
``harness/runs/*/ledger.json``, ``observations/semantic_gate_obs.*.json``, and
``readiness*.json`` without mutating any run artifact.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_VERSION = "1.0.0"


def _binom_cdf_lower(k: int, n: int, p: float) -> float:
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


def classify_model_cohort(model_name: str | None) -> str:
    """Map a Peer model slug into its comparison cohort."""
    if not isinstance(model_name, str) or not model_name.strip():
        return "unattributed"
    norm = model_name.strip().lower()
    if "helium" in norm:
        return "helium"
    if "hydrogen" in norm:
        return "hydrogen"
    return "other"


def _parse_iso_ts(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _summarize_numbers(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {"n": 0, "mean": None, "median": None, "p90": None}
    ordered = sorted(values)
    p90_idx = min(len(ordered) - 1, max(0, math.ceil(0.9 * len(ordered)) - 1))
    return {
        "n": len(ordered),
        "mean": round(statistics.fmean(ordered), 3),
        "median": round(statistics.median(ordered), 3),
        "p90": round(ordered[p90_idx], 3),
    }


def _safe_load_json(path: Path) -> dict[str, Any] | None:
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return obj if isinstance(obj, dict) else None


def _resolve_peer_model_for_run(
    run_dir: Path,
    ledger: dict[str, Any],
) -> tuple[str | None, str, str, list[str]]:
    """Return (primary_model, cohort, attribution_source, all_observed_models)."""
    events = ledger.get("events")
    dispatched: list[str] = []
    if isinstance(events, list):
        for ev in events:
            if not isinstance(ev, dict):
                continue
            if ev.get("kind") == "DISPATCH_APPROVED":
                detail = ev.get("detail")
                if isinstance(detail, dict):
                    pm = detail.get("peer_model") or detail.get("model")
                    if isinstance(pm, str) and pm.strip():
                        dispatched.append(pm.strip())
    if dispatched:
        unique_models = list(dict.fromkeys(dispatched))
        primary = dispatched[-1]
        return primary, classify_model_cohort(primary), "ledger_dispatch", unique_models

    obs_dir = run_dir / "observations"
    obs_models: list[str] = []
    if obs_dir.is_dir():
        for obs_path in sorted(obs_dir.glob("semantic_gate_obs.*.json")):
            obs = _safe_load_json(obs_path)
            if not obs:
                continue
            pm = obs.get("selected_peer_model")
            if isinstance(pm, str) and pm.strip():
                obs_models.append(pm.strip())
    if obs_models:
        unique_obs = list(dict.fromkeys(obs_models))
        primary = obs_models[-1]
        return primary, classify_model_cohort(primary), "semantic_gate_obs", unique_obs

    for readiness_path in sorted(run_dir.glob("readiness*.json")):
        readiness = _safe_load_json(readiness_path)
        if not readiness:
            continue
        eligible = readiness.get("eligible_peer_models")
        if isinstance(eligible, list) and eligible:
            clean = [m.strip() for m in eligible if isinstance(m, str) and m.strip()]
            cohorts = {classify_model_cohort(m) for m in clean}
            if len(cohorts) == 1 and "unattributed" not in cohorts:
                primary = clean[0]
                return primary, next(iter(cohorts)), "readiness_family", clean

    return None, "unattributed", "unattributed", []


def extract_run_record(run_dir: Path, ledger_path: Path) -> dict[str, Any] | None:
    """Extract normalized performance metrics from a single run directory."""
    ledger = _safe_load_json(ledger_path)
    if ledger is None:
        return None

    primary_model, cohort, attribution_source, observed_models = _resolve_peer_model_for_run(
        run_dir, ledger
    )
    events = ledger.get("events") if isinstance(ledger.get("events"), list) else []

    dispatches = 0
    candidates_from_events = 0
    g3_passed = 0
    g3_failed = 0
    g4_passed = 0
    g4_changes_requested = 0
    g4_blocked = 0
    reopen_requests = 0
    replans = 0
    peer_round_failed = 0
    wall_clock_exceeded = 0
    first_g5_verified_ts: datetime | None = None

    peer_round_durations_sec: list[float] = []
    last_dispatch_ts: datetime | None = None

    for ev in events:
        if not isinstance(ev, dict):
            continue
        kind = str(ev.get("kind") or "")
        ev_ts = _parse_iso_ts(ev.get("ts_utc"))
        if kind == "DISPATCH_APPROVED":
            dispatches += 1
            last_dispatch_ts = ev_ts
        elif kind == "CANDIDATE_READY":
            candidates_from_events += 1
            if last_dispatch_ts is not None and ev_ts is not None:
                delta = (ev_ts - last_dispatch_ts).total_seconds()
                if delta >= 0.0:
                    peer_round_durations_sec.append(delta)
            last_dispatch_ts = None
        elif kind == "G3_PASSED":
            g3_passed += 1
        elif kind == "G3_FAILED":
            g3_failed += 1
        elif kind == "G4_PASSED":
            g4_passed += 1
        elif kind == "G4_CHANGES_REQUESTED":
            g4_changes_requested += 1
        elif kind in {"G4_BLOCKED", "G4_BLOCKED_INFRA", "G4_BLOCKED_AUTH"}:
            g4_blocked += 1
        elif kind == "REOPEN_REQUEST":
            reopen_requests += 1
        elif kind == "REPLAN_APPLIED":
            replans += 1
        elif kind == "PEER_ROUND_FAILED":
            peer_round_failed += 1
        elif kind == "WALL_CLOCK_EXCEEDED":
            wall_clock_exceeded += 1
        elif kind == "G5_VERIFIED" and first_g5_verified_ts is None:
            first_g5_verified_ts = ev_ts

    state = str(ledger.get("state") or "UNKNOWN")
    is_verified = state == "VERIFIED" or first_g5_verified_ts is not None

    total_candidates = ledger.get("total_candidates")
    if isinstance(total_candidates, bool) or not isinstance(total_candidates, int):
        total_candidates = 0
    effective_candidates = max(candidates_from_events, total_candidates)

    g4_rounds_total = ledger.get("g4_rounds_total")
    if isinstance(g4_rounds_total, bool) or not isinstance(g4_rounds_total, int):
        g4_rounds_total = g4_passed + g4_changes_requested

    created_ts = _parse_iso_ts(ledger.get("created_at_utc"))
    updated_ts = _parse_iso_ts(ledger.get("updated_at_utc"))
    task_wall_sec: float | None = None
    if is_verified and created_ts is not None:
        end_ts = first_g5_verified_ts or updated_ts
        if end_ts is not None:
            wall = (end_ts - created_ts).total_seconds()
            if wall >= 0.0:
                task_wall_sec = wall

    spent_usd = ledger.get("spent_api_equiv_usd", 0.0)
    if isinstance(spent_usd, bool) or not isinstance(spent_usd, (int, float)):
        spent_usd = 0.0
    spent_usd_f = float(spent_usd) if math.isfinite(float(spent_usd)) else 0.0

    peer_usage_usd = 0.0
    reviewer_usage_usd = 0.0
    usage_map = ledger.get("usage_by_conversation")
    if isinstance(usage_map, dict):
        for rec in usage_map.values():
            if not isinstance(rec, dict):
                continue
            billed = rec.get("billed_usd", 0.0)
            if isinstance(billed, bool) or not isinstance(billed, (int, float)):
                continue
            billed_f = float(billed)
            if not math.isfinite(billed_f):
                continue
            rec_cohort = classify_model_cohort(rec.get("model"))
            if rec_cohort in {"hydrogen", "helium"}:
                peer_usage_usd += billed_f
            else:
                reviewer_usage_usd += billed_f

    g4_first_pass = bool(g4_passed > 0 and g4_changes_requested == 0)

    return {
        "run_dir": run_dir.name,
        "root_task_id": str(ledger.get("root_task_id") or run_dir.name),
        "task_id": str(ledger.get("task_id") or run_dir.name),
        "state": state,
        "is_verified": is_verified,
        "primary_model": primary_model,
        "cohort": cohort,
        "attribution_source": attribution_source,
        "observed_models": observed_models,
        "created_at_utc": ledger.get("created_at_utc"),
        "updated_at_utc": ledger.get("updated_at_utc"),
        "peer_dispatches": dispatches,
        "candidates": effective_candidates,
        "g3_passed": g3_passed,
        "g3_failed": g3_failed,
        "g4_passed": g4_passed,
        "g4_changes_requested": g4_changes_requested,
        "g4_blocked": g4_blocked,
        "g4_rounds_total": g4_rounds_total,
        "g4_first_pass": g4_first_pass,
        "reopen_requests": reopen_requests,
        "replans": replans,
        "peer_round_failed": peer_round_failed,
        "wall_clock_exceeded": wall_clock_exceeded,
        "peer_round_durations_sec": peer_round_durations_sec,
        "task_wall_sec": task_wall_sec,
        "spent_api_equiv_usd": round(spent_usd_f, 6),
        "peer_usage_usd": round(peer_usage_usd, 6),
        "reviewer_usage_usd": round(reviewer_usage_usd, 6),
    }


def aggregate_cohort(records: list[dict[str, Any]], cohort_name: str) -> dict[str, Any]:
    """Aggregate normalized run records for a single Peer model cohort."""
    tasks_total = len(records)
    verified_records = [r for r in records if r["is_verified"]]
    tasks_verified = len(verified_records)

    g3_passed = sum(int(r["g3_passed"]) for r in records)
    g3_failed = sum(int(r["g3_failed"]) for r in records)
    g4_passed = sum(int(r["g4_passed"]) for r in records)
    g4_changes = sum(int(r["g4_changes_requested"]) for r in records)
    g4_blocked = sum(int(r["g4_blocked"]) for r in records)

    g4_eligible_tasks = [r for r in records if (r["g4_passed"] + r["g4_changes_requested"]) > 0]
    g4_first_pass_count = sum(1 for r in g4_eligible_tasks if r["g4_first_pass"])

    peer_round_secs: list[float] = []
    for r in records:
        peer_round_secs.extend(float(x) for x in r["peer_round_durations_sec"])

    verified_wall_secs = [
        float(r["task_wall_sec"]) for r in verified_records if r["task_wall_sec"] is not None
    ]
    verified_candidates = [float(r["candidates"]) for r in verified_records if r["candidates"] > 0]
    verified_g4_rounds = [
        float(r["g4_rounds_total"]) for r in verified_records if r["g4_rounds_total"] > 0
    ]

    all_costs = [float(r["spent_api_equiv_usd"]) for r in records]
    verified_costs = [float(r["spent_api_equiv_usd"]) for r in verified_records]

    attribution_breakdown: dict[str, int] = {}
    model_breakdown: dict[str, int] = {}
    state_breakdown: dict[str, int] = {}
    timestamps: list[str] = []
    for r in records:
        src = str(r["attribution_source"])
        attribution_breakdown[src] = attribution_breakdown.get(src, 0) + 1
        mdl = str(r["primary_model"] or "unattributed")
        model_breakdown[mdl] = model_breakdown.get(mdl, 0) + 1
        st = str(r["state"])
        state_breakdown[st] = state_breakdown.get(st, 0) + 1
        for k in ("created_at_utc", "updated_at_utc"):
            val = r.get(k)
            if isinstance(val, str) and val.strip():
                timestamps.append(val.strip())

    return {
        "cohort": cohort_name,
        "tasks_total": tasks_total,
        "tasks_verified": tasks_verified,
        "verified_rate": clopper_pearson_ci(tasks_verified, tasks_total),
        "peer_dispatches_total": sum(int(r["peer_dispatches"]) for r in records),
        "candidates_total": sum(int(r["candidates"]) for r in records),
        "candidates_per_verified_task": _summarize_numbers(verified_candidates),
        "g3_passed": g3_passed,
        "g3_failed": g3_failed,
        "g3_pass_rate": clopper_pearson_ci(g3_passed, g3_passed + g3_failed),
        "g4_passed": g4_passed,
        "g4_changes_requested": g4_changes,
        "g4_blocked": g4_blocked,
        "g4_pass_rate": clopper_pearson_ci(g4_passed, g4_passed + g4_changes),
        "g4_first_pass_rate": clopper_pearson_ci(g4_first_pass_count, len(g4_eligible_tasks)),
        "g4_rounds_per_verified_task": _summarize_numbers(verified_g4_rounds),
        "peer_round_wall_sec": _summarize_numbers(peer_round_secs),
        "task_wall_sec_verified": _summarize_numbers(verified_wall_secs),
        "reopen_requests_total": sum(int(r["reopen_requests"]) for r in records),
        "replans_total": sum(int(r["replans"]) for r in records),
        "peer_round_failed_total": sum(int(r["peer_round_failed"]) for r in records),
        "wall_clock_exceeded_total": sum(int(r["wall_clock_exceeded"]) for r in records),
        "spent_api_equiv_usd_total": round(sum(all_costs), 6),
        "spent_api_equiv_usd_per_task": _summarize_numbers(all_costs),
        "spent_api_equiv_usd_per_verified_task": _summarize_numbers(verified_costs),
        "attribution_breakdown": attribution_breakdown,
        "model_breakdown": model_breakdown,
        "state_breakdown": state_breakdown,
        "date_range_utc": [min(timestamps), max(timestamps)] if timestamps else [],
    }


def _delta(after: float | None, before: float | None) -> float | None:
    if after is None or before is None:
        return None
    return round(after - before, 6)


def build_comparison(
    baseline_metrics: dict[str, Any],
    candidate_metrics: dict[str, Any],
) -> dict[str, Any]:
    """Compute Before (Hydrogen) vs After (Helium) deltas."""
    return {
        "baseline_cohort": baseline_metrics.get("cohort", "hydrogen"),
        "candidate_cohort": candidate_metrics.get("cohort", "helium"),
        "deltas_candidate_minus_baseline": {
            "verified_rate": _delta(
                candidate_metrics["verified_rate"]["rate"],
                baseline_metrics["verified_rate"]["rate"],
            ),
            "g3_pass_rate": _delta(
                candidate_metrics["g3_pass_rate"]["rate"],
                baseline_metrics["g3_pass_rate"]["rate"],
            ),
            "g4_pass_rate": _delta(
                candidate_metrics["g4_pass_rate"]["rate"],
                baseline_metrics["g4_pass_rate"]["rate"],
            ),
            "g4_first_pass_rate": _delta(
                candidate_metrics["g4_first_pass_rate"]["rate"],
                baseline_metrics["g4_first_pass_rate"]["rate"],
            ),
            "candidates_per_verified_task_mean": _delta(
                candidate_metrics["candidates_per_verified_task"]["mean"],
                baseline_metrics["candidates_per_verified_task"]["mean"],
            ),
            "g4_rounds_per_verified_task_mean": _delta(
                candidate_metrics["g4_rounds_per_verified_task"]["mean"],
                baseline_metrics["g4_rounds_per_verified_task"]["mean"],
            ),
            "peer_round_wall_sec_median": _delta(
                candidate_metrics["peer_round_wall_sec"]["median"],
                baseline_metrics["peer_round_wall_sec"]["median"],
            ),
            "task_wall_sec_verified_median": _delta(
                candidate_metrics["task_wall_sec_verified"]["median"],
                baseline_metrics["task_wall_sec_verified"]["median"],
            ),
            "spent_api_equiv_usd_per_verified_task_mean": _delta(
                candidate_metrics["spent_api_equiv_usd_per_verified_task"]["mean"],
                baseline_metrics["spent_api_equiv_usd_per_verified_task"]["mean"],
            ),
        },
    }


def scan_runs(runs_dir: Path) -> list[dict[str, Any]]:
    """Scan all run directories containing ledger.json under ``runs_dir``."""
    records: list[dict[str, Any]] = []
    if not runs_dir.is_dir():
        return records
    for child in sorted(runs_dir.iterdir()):
        if not child.is_dir():
            continue
        ledger_path = child / "ledger.json"
        if not ledger_path.is_file():
            continue
        rec = extract_run_record(child, ledger_path)
        if rec is not None:
            records.append(rec)
    return records


def build_report(
    *,
    repo_root: Path,
    runs_dir: Path | None = None,
    baseline_path: Path | None = None,
) -> dict[str, Any]:
    """Build full performance tracking report across Peer model cohorts."""
    effective_runs = (runs_dir or (repo_root / "harness" / "runs")).resolve()
    records = scan_runs(effective_runs)

    by_cohort: dict[str, list[dict[str, Any]]] = {
        "hydrogen": [],
        "helium": [],
        "other": [],
        "unattributed": [],
    }
    for rec in records:
        by_cohort.setdefault(rec["cohort"], []).append(rec)

    cohorts = {name: aggregate_cohort(items, name) for name, items in by_cohort.items()}

    baseline_source = "live_runs"
    baseline_metrics = cohorts["hydrogen"]
    if baseline_path is not None and baseline_path.is_file():
        loaded = _safe_load_json(baseline_path)
        if loaded and isinstance(loaded.get("metrics"), dict):
            baseline_metrics = loaded["metrics"]
            baseline_source = baseline_path.as_posix()

    comparison = build_comparison(baseline_metrics, cohorts["helium"])

    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "runs_dir": effective_runs.as_posix(),
        "total_ledgers_scanned": len(records),
        "baseline_source": baseline_source,
        "baseline_metrics": baseline_metrics,
        "cohorts": cohorts,
        "comparison": comparison,
    }


def _fmt_pct(ci_obj: dict[str, Any]) -> str:
    rate = ci_obj.get("rate")
    k = ci_obj.get("k", 0)
    n = ci_obj.get("n", 0)
    if rate is None or n == 0:
        return "N/A (0/0)"
    return f"{rate * 100:.1f}% ({k}/{n})"


def _fmt_num(val: float | None, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val:.2f}{suffix}"


def _fmt_delta(val: float | None, *, is_pct: bool = False, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    if is_pct:
        return f"{val * 100:+.1f} pp"
    return f"{val:+.2f}{suffix}"


def render_markdown(report: dict[str, Any]) -> str:
    """Render a concise Before (Hydrogen) vs After (Helium) Markdown comparison table."""
    cohorts = report["cohorts"]
    h = report.get("baseline_metrics") or cohorts["hydrogen"]
    he = cohorts["helium"]
    d = report["comparison"]["deltas_candidate_minus_baseline"]

    lines = [
        "# Peer Model Performance Tracking: Hydrogen (Before) vs Helium (After)",
        "",
        f"- **Generated (UTC):** `{report['generated_at_utc']}`",
        f"- **Total ledgers scanned:** `{report['total_ledgers_scanned']}`",
        f"- **Baseline source:** `{report['baseline_source']}`",
        f"- **Other / Unattributed ledgers:** `{cohorts['other']['tasks_total']}` other, `{cohorts['unattributed']['tasks_total']}` unattributed",
        "",
        "| Metric | Hydrogen (Before) | Helium (After) | Delta (Helium - Hydrogen) |",
        "| :--- | ---: | ---: | ---: |",
        f"| Tasks attributed | {h['tasks_total']} | {he['tasks_total']} | {he['tasks_total'] - h['tasks_total']:+d} |",
        f"| Tasks VERIFIED (`G5`) | {h['tasks_verified']} | {he['tasks_verified']} | {he['tasks_verified'] - h['tasks_verified']:+d} |",
        f"| End-to-end VERIFIED rate | {_fmt_pct(h['verified_rate'])} | {_fmt_pct(he['verified_rate'])} | {_fmt_delta(d['verified_rate'], is_pct=True)} |",
        f"| `G3` build-verifier pass rate | {_fmt_pct(h['g3_pass_rate'])} | {_fmt_pct(he['g3_pass_rate'])} | {_fmt_delta(d['g3_pass_rate'], is_pct=True)} |",
        f"| `G4` review pass rate | {_fmt_pct(h['g4_pass_rate'])} | {_fmt_pct(he['g4_pass_rate'])} | {_fmt_delta(d['g4_pass_rate'], is_pct=True)} |",
        f"| `G4` first-pass rate (no rework) | {_fmt_pct(h['g4_first_pass_rate'])} | {_fmt_pct(he['g4_first_pass_rate'])} | {_fmt_delta(d['g4_first_pass_rate'], is_pct=True)} |",
        f"| Candidates / VERIFIED task (mean) | {_fmt_num(h['candidates_per_verified_task']['mean'])} | {_fmt_num(he['candidates_per_verified_task']['mean'])} | {_fmt_delta(d['candidates_per_verified_task_mean'])} |",
        f"| `G4` rounds / VERIFIED task (mean) | {_fmt_num(h['g4_rounds_per_verified_task']['mean'])} | {_fmt_num(he['g4_rounds_per_verified_task']['mean'])} | {_fmt_delta(d['g4_rounds_per_verified_task_mean'])} |",
        f"| Peer round wall-clock median | {_fmt_num(h['peer_round_wall_sec']['median'], 's')} | {_fmt_num(he['peer_round_wall_sec']['median'], 's')} | {_fmt_delta(d['peer_round_wall_sec_median'], suffix='s')} |",
        f"| Verified task wall-clock median | {_fmt_num(h['task_wall_sec_verified']['median'], 's')} | {_fmt_num(he['task_wall_sec_verified']['median'], 's')} | {_fmt_delta(d['task_wall_sec_verified_median'], suffix='s')} |",
        f"| API-equiv USD / VERIFIED task (mean) | {_fmt_num(h['spent_api_equiv_usd_per_verified_task']['mean'], ' USD')} | {_fmt_num(he['spent_api_equiv_usd_per_verified_task']['mean'], ' USD')} | {_fmt_delta(d['spent_api_equiv_usd_per_verified_task_mean'], suffix=' USD')} |",
        f"| Reopen requests / Replans | {h['reopen_requests_total']} / {h['replans_total']} | {he['reopen_requests_total']} / {he['replans_total']} | - |",
        f"| Peer round failures / Wall-clock timeouts | {h['peer_round_failed_total']} / {h['wall_clock_exceeded_total']} | {he['peer_round_failed_total']} / {he['wall_clock_exceeded_total']} | - |",
        "",
    ]
    if he["tasks_total"] == 0:
        lines.append(
            "> **Status:** Waiting for post-cutover `gemini-helium-*` runs. Re-run this script after landing Helium tasks to populate the **After** column and deltas."
        )
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Track and compare Peer model performance (Hydrogen vs Helium)."
    )
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--runs-dir", type=Path, default=None)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--save-baseline", type=Path, default=None)
    parser.add_argument(
        "--baseline-cohort",
        choices=("hydrogen", "helium"),
        default="hydrogen",
    )
    parser.add_argument("--out-json", type=Path, default=None)
    parser.add_argument("--out-md", type=Path, default=None)
    parser.add_argument("--format", choices=("json", "markdown"), default="markdown")
    args = parser.parse_args(argv)

    report = build_report(
        repo_root=args.repo_root.resolve(),
        runs_dir=args.runs_dir.resolve() if args.runs_dir else None,
        baseline_path=args.baseline.resolve() if args.baseline else None,
    )

    if args.save_baseline is not None:
        snapshot = {
            "schema_version": SCHEMA_VERSION,
            "captured_at_utc": report["generated_at_utc"],
            "cohort": args.baseline_cohort,
            "total_ledgers_scanned": report["total_ledgers_scanned"],
            "metrics": report["cohorts"][args.baseline_cohort],
        }
        args.save_baseline.parent.mkdir(parents=True, exist_ok=True)
        args.save_baseline.write_text(
            json.dumps(snapshot, indent=2) + "\n", encoding="utf-8"
        )

    if args.out_json is not None:
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    md_text = render_markdown(report)
    if args.out_md is not None:
        args.out_md.parent.mkdir(parents=True, exist_ok=True)
        args.out_md.write_text(md_text, encoding="utf-8")

    if args.format == "json":
        print(json.dumps(report, indent=2))
    else:
        print(md_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
