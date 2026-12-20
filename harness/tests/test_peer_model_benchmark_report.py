"""Tests for harness/scripts/peer_model_benchmark_report.py."""

from __future__ import annotations

import json
from pathlib import Path

from harness.scripts import peer_model_benchmark_report as report_mod


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def test_classify_model_cohort() -> None:
    """Helium and Hydrogen slugs map to separate comparison cohorts."""
    assert report_mod.classify_model_cohort("gemini-helium-high") == "helium"
    assert report_mod.classify_model_cohort("gemini-helium-low") == "helium"
    assert report_mod.classify_model_cohort("gemini-4-hydrogen-high") == "hydrogen"
    assert report_mod.classify_model_cohort("gemini-4-hydrogen-low") == "hydrogen"
    assert report_mod.classify_model_cohort("gemini-4-neon-medium") == "other"
    assert report_mod.classify_model_cohort(None) == "unattributed"
    assert report_mod.classify_model_cohort("") == "unattributed"


def test_attribution_precedence_and_before_after_deltas(tmp_path: Path) -> None:
    """Tracker attributes runs across dispatch/obs/readiness and computes exact deltas."""
    runs_dir = tmp_path / "runs"

    # Run 1 (Hydrogen via ledger DISPATCH_APPROVED): 2 G4 rounds, 1 G3 pass, VERIFIED
    _write_json(
        runs_dir / "task-h1" / "ledger.json",
        {
            "root_task_id": "task-h1",
            "task_id": "task-h1",
            "state": "VERIFIED",
            "created_at_utc": "2026-12-10T00:00:00+00:00",
            "updated_at_utc": "2026-12-10T00:20:00+00:00",
            "total_candidates": 2,
            "g4_rounds_total": 2,
            "spent_api_equiv_usd": 4.0,
            "events": [
                {
                    "ts_utc": "2026-12-10T00:00:00+00:00",
                    "kind": "DISPATCH_APPROVED",
                    "detail": {"peer_model": "gemini-4-hydrogen-high"},
                },
                {
                    "ts_utc": "2026-12-10T00:05:00+00:00",
                    "kind": "CANDIDATE_READY",
                    "detail": {},
                },
                {"ts_utc": "2026-12-10T00:06:00+00:00", "kind": "G3_PASSED", "detail": {}},
                {
                    "ts_utc": "2026-12-10T00:10:00+00:00",
                    "kind": "G4_CHANGES_REQUESTED",
                    "detail": {},
                },
                {
                    "ts_utc": "2026-12-10T00:11:00+00:00",
                    "kind": "DISPATCH_APPROVED",
                    "detail": {"peer_model": "gemini-4-hydrogen-high"},
                },
                {
                    "ts_utc": "2026-12-10T00:15:00+00:00",
                    "kind": "CANDIDATE_READY",
                    "detail": {},
                },
                {"ts_utc": "2026-12-10T00:16:00+00:00", "kind": "G3_PASSED", "detail": {}},
                {"ts_utc": "2026-12-10T00:19:00+00:00", "kind": "G4_PASSED", "detail": {}},
                {"ts_utc": "2026-12-10T00:20:00+00:00", "kind": "G5_VERIFIED", "detail": {}},
            ],
        },
    )

    # Run 2 (Helium via semantic_gate_obs): 1st-pass G4 VERIFIED, faster and cheaper
    _write_json(
        runs_dir / "task-he1" / "ledger.json",
        {
            "root_task_id": "task-he1",
            "task_id": "task-he1",
            "state": "VERIFIED",
            "created_at_utc": "2026-12-20T00:00:00+00:00",
            "updated_at_utc": "2026-12-20T00:10:00+00:00",
            "total_candidates": 1,
            "g4_rounds_total": 1,
            "spent_api_equiv_usd": 2.0,
            "events": [
                {"ts_utc": "2026-12-20T00:03:00+00:00", "kind": "CANDIDATE_READY", "detail": {}},
                {"ts_utc": "2026-12-20T00:04:00+00:00", "kind": "G3_PASSED", "detail": {}},
                {"ts_utc": "2026-12-20T00:09:00+00:00", "kind": "G4_PASSED", "detail": {}},
                {"ts_utc": "2026-12-20T00:10:00+00:00", "kind": "G5_VERIFIED", "detail": {}},
            ],
        },
    )
    _write_json(
        runs_dir / "task-he1" / "observations" / "semantic_gate_obs.1.json",
        {"selected_peer_model": "gemini-helium-high"},
    )

    # Run 3 (Helium via readiness_family fallback): failed G3, not verified
    _write_json(
        runs_dir / "task-he2" / "ledger.json",
        {
            "root_task_id": "task-he2",
            "task_id": "task-he2",
            "state": "NEEDS_REPLAN",
            "created_at_utc": "2026-12-20T01:00:00+00:00",
            "updated_at_utc": "2026-12-20T01:05:00+00:00",
            "spent_api_equiv_usd": 1.0,
            "events": [
                {"ts_utc": "2026-12-20T01:04:00+00:00", "kind": "G3_FAILED", "detail": {}},
            ],
        },
    )
    _write_json(
        runs_dir / "task-he2" / "readiness.json",
        {"eligible_peer_models": ["gemini-helium-high", "gemini-helium-low"]},
    )

    report = report_mod.build_report(repo_root=tmp_path, runs_dir=runs_dir)
    h = report["cohorts"]["hydrogen"]
    he = report["cohorts"]["helium"]
    deltas = report["comparison"]["deltas_candidate_minus_baseline"]

    assert h["tasks_total"] == 1
    assert h["tasks_verified"] == 1
    assert h["g4_first_pass_rate"]["rate"] == 0.0
    assert h["peer_round_wall_sec"]["median"] == 270.0
    assert h["task_wall_sec_verified"]["median"] == 1200.0
    assert h["attribution_breakdown"] == {"ledger_dispatch": 1}

    assert he["tasks_total"] == 2
    assert he["tasks_verified"] == 1
    assert he["g3_pass_rate"]["rate"] == 0.5
    assert he["g4_first_pass_rate"]["rate"] == 1.0
    assert he["task_wall_sec_verified"]["median"] == 600.0
    assert he["attribution_breakdown"] == {"semantic_gate_obs": 1, "readiness_family": 1}

    assert deltas["g4_first_pass_rate"] == 1.0
    assert deltas["task_wall_sec_verified_median"] == -600.0
    assert deltas["spent_api_equiv_usd_per_verified_task_mean"] == -2.0


def test_frozen_baseline_snapshot_preserved_when_old_runs_removed(tmp_path: Path) -> None:
    """Passing --baseline renders saved Hydrogen metrics even if live runs_dir has only Helium."""
    baseline_path = tmp_path / "baseline-hydrogen.json"
    runs_before = tmp_path / "runs_before"
    _write_json(
        runs_before / "old-h1" / "ledger.json",
        {
            "root_task_id": "old-h1",
            "state": "VERIFIED",
            "created_at_utc": "2026-12-10T00:00:00+00:00",
            "updated_at_utc": "2026-12-10T00:10:00+00:00",
            "total_candidates": 2,
            "g4_rounds_total": 2,
            "spent_api_equiv_usd": 5.0,
            "events": [
                {
                    "ts_utc": "2026-12-10T00:00:00+00:00",
                    "kind": "DISPATCH_APPROVED",
                    "detail": {"peer_model": "gemini-4-hydrogen-high"},
                },
                {"ts_utc": "2026-12-10T00:10:00+00:00", "kind": "G5_VERIFIED", "detail": {}},
            ],
        },
    )

    rc = report_mod.main(
        [
            "--repo-root",
            str(tmp_path),
            "--runs-dir",
            str(runs_before),
            "--save-baseline",
            str(baseline_path),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    assert baseline_path.is_file()

    # Now compare against a new runs_dir with only Helium runs
    runs_after = tmp_path / "runs_after"
    _write_json(
        runs_after / "new-he1" / "ledger.json",
        {
            "root_task_id": "new-he1",
            "state": "VERIFIED",
            "created_at_utc": "2026-12-20T00:00:00+00:00",
            "updated_at_utc": "2026-12-20T00:05:00+00:00",
            "total_candidates": 1,
            "g4_rounds_total": 1,
            "spent_api_equiv_usd": 2.5,
            "events": [
                {
                    "ts_utc": "2026-12-20T00:00:00+00:00",
                    "kind": "DISPATCH_APPROVED",
                    "detail": {"peer_model": "gemini-helium-high"},
                },
                {"ts_utc": "2026-12-20T00:05:00+00:00", "kind": "G5_VERIFIED", "detail": {}},
            ],
        },
    )

    report = report_mod.build_report(
        repo_root=tmp_path,
        runs_dir=runs_after,
        baseline_path=baseline_path,
    )
    assert report["baseline_metrics"]["tasks_total"] == 1
    assert report["cohorts"]["helium"]["tasks_total"] == 1
    assert report["comparison"]["deltas_candidate_minus_baseline"]["spent_api_equiv_usd_per_verified_task_mean"] == -2.5

    md = report_mod.render_markdown(report)
    assert "| Tasks attributed | 1 | 1 | +0 |" in md
    assert "-2.50 USD" in md
