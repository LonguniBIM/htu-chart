"""Tests for receipt.py gate adjudication (VERIFIED / FAILED / BLOCKED)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from harness.scripts.receipt import evaluate_receipt, render_receipt_markdown

REPO_ROOT = Path(__file__).resolve().parents[2]


def _verifier(sha: str, status: str = "VERIFIED", phase: int = 1, frozen: bool = False) -> dict:
    step_ok = status == "VERIFIED"
    step_status = "PASSED" if step_ok else "FAILED"
    step_exit = 0 if step_ok else 1
    steps = [
        {"name": "arch_check", "command": ["python", "harness/scripts/arch_check.py"], "status": step_status, "exit_code": step_exit},
        {"name": "harness_ruff", "command": ["ruff", "check", "harness"], "status": step_status, "exit_code": step_exit},
        {"name": "harness_pytest", "command": ["pytest", "harness/tests", "-q"], "status": step_status, "exit_code": step_exit},
    ]
    if frozen:
        steps.append({"name": "upstream_fork_clean", "command": ["git", "status"], "status": "PASSED", "exit_code": 0})
    if phase >= 1:
        steps.extend(
            [
                {"name": "backend_ruff", "command": ["ruff", "check", "backend"], "status": step_status, "exit_code": step_exit},
                {"name": "backend_pytest", "command": ["pytest", "backend/tests", "-q"], "status": step_status, "exit_code": step_exit},
            ]
        )
    if phase >= 3:
        steps.extend(
            [
                {"name": "frontend_typecheck", "command": ["pnpm", "--dir", "frontend", "typecheck"], "status": step_status, "exit_code": step_exit},
                {"name": "frontend_build", "command": ["pnpm", "--dir", "frontend", "build"], "status": step_status, "exit_code": step_exit},
                {"name": "frontend_test", "command": ["pnpm", "--dir", "frontend", "test"], "status": step_status, "exit_code": step_exit},
            ]
        )
    payload: dict = {
        "status": status,
        "phase": phase,
        "git_sha": sha,
        "worktree_dirty": False,
        "steps": steps,
    }
    if frozen:
        payload["source_mode"] = "frozen_commit_archive"
    return payload


def _review(sha: str, passes: int = 2, independent: bool = True, findings: list[dict] | None = None) -> dict:
    return {
        "revision_sha": sha,
        "passes_completed": passes,
        "independent_contexts": independent,
        "review_gate_status": "CHANGES_REQUESTED" if findings else "PASSED",
        "consolidated_findings": findings or [],
    }


def test_bugfix_without_valid_red_proof_is_blocked() -> None:
    base = "1" * 40
    cand = "2" * 40

    missing = evaluate_receipt(
        task_id="BUG-01",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof=None,
    )
    assert missing["conclusion"] == "BLOCKED"

    import_err = evaluate_receipt(
        task_id="BUG-01",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "ModuleNotFoundError: No module named 'app'",
            "green_sha": cand,
            "green_exit_code": 0,
        },
    )
    assert import_err["conclusion"] == "BLOCKED"


def test_single_pass_or_stale_sha_review_is_blocked() -> None:
    base = "1" * 40
    cand = "2" * 40
    stale = "3" * 40

    one_pass = evaluate_receipt(
        task_id="P1-01",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand, passes=1),
    )
    assert one_pass["conclusion"] == "BLOCKED"

    stale_sha = evaluate_receipt(
        task_id="P1-01",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(stale, passes=2),
    )
    assert stale_sha["conclusion"] == "BLOCKED"


def test_open_blocking_finding_or_unreviewed_fix_claim_fails() -> None:
    base = "1" * 40
    cand = "2" * 40
    finding = {"id": "P2-01", "severity": "high", "blocking": True, "title": "Bypassable CSRF", "evidence": "backend/app/api.py:12"}

    open_res = evaluate_receipt(
        task_id="P1-02",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand, findings=[finding]),
    )
    assert open_res["conclusion"] == "FAILED"

    claimed_fixed = evaluate_receipt(
        task_id="P1-02",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand, findings=[finding]),
        dispositions={"dispositions": [{"id": "P2-01", "status": "FIXED", "rationale": "fixed"}]},
    )
    assert claimed_fixed["conclusion"] == "FAILED"


def test_verified_when_all_gates_pass_and_cli_writes_markdown_table(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    sec_file = repo / "backend" / "app" / "security.py"
    sec_file.parent.mkdir(parents=True, exist_ok=True)
    sec_file.write_text("\n".join(f"# line {i}" for i in range(1, 61)) + "\n", encoding="utf-8")
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    sec_file.write_text("\n".join(f"# cand line {i}" for i in range(1, 61)) + "\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "verifier.json"
    r_path = tmp_path / "review.json"
    red_path = tmp_path / "red.json"
    disp_path = tmp_path / "disp.json"
    out_dir = tmp_path / "out"

    v_path.write_text(json.dumps(_verifier(cand)), encoding="utf-8")
    r_path.write_text(
        json.dumps(
            _review(
                cand,
                findings=[{"id": "P1-99", "severity": "medium", "blocking": True, "title": "False positive", "evidence": "backend/app/security.py:44"}],
            )
        ),
        encoding="utf-8",
    )
    red_path.write_text(
        json.dumps(
            {
                "red_sha": base,
                "red_exit_code": 1,
                "red_failure_reason": "AssertionError: expected 403 on missing CSRF token, got 200",
                "green_sha": cand,
                "green_exit_code": 0,
            }
        ),
        encoding="utf-8",
    )
    disp_path.write_text(
        json.dumps(
            {
                "dispositions": [
                    {
                        "id": "P1-99",
                        "status": "REFUTED_WITH_EVIDENCE",
                        "rationale": "GET route is read-only; CSRF only applies to mutations.",
                        "evidence_ref": "backend/app/security.py:44",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "BUG-42",
            "--phase",
            "1",
            "--base-sha",
            base,
            "--candidate-sha",
            cand,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--bugfix",
            "--red-proof-json",
            str(red_path),
            "--dispositions-json",
            str(disp_path),
            "--repo-root",
            str(repo),
            "--behavior",
            "Reject mutating requests without valid X-CSRF-Token.",
            "--out-dir",
            str(out_dir),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    receipt_json = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert receipt_json["conclusion"] == "VERIFIED"
    assert len(receipt_json["artifact_hashes"]["verifier_json_sha256"]) == 64

    md_text = (out_dir / "receipt.md").read_text(encoding="utf-8")
    for required_row in (
        "Hành vi được bảo vệ",
        "RED trước sửa",
        "GREEN sau sửa",
        "Kiểm tra liên quan",
        "Review gate",
        "Verifier gate",
        "Kết luận",
    ):
        assert required_row in md_text


def test_receipt_records_agy_fallback_provenance_in_json_and_markdown() -> None:
    base = "1" * 40
    cand = "2" * 40
    review = _review(cand)
    review.update(
        {
            "review_backend": "agy",
            "review_model": "claude-opus-5-5-medium",
            "fallback_used": True,
            "fallback_reason": "codex_quota_exhausted (pass1.stderr.log: matched 'usage_limit_reached')",
        }
    )
    receipt = evaluate_receipt(
        task_id="P3-01",
        phase=3,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand, phase=3),
        review_data=review,
    )
    assert receipt["conclusion"] == "VERIFIED"
    assert receipt["review_summary"]["review_backend"] == "agy"
    assert receipt["review_summary"]["review_model"] == "claude-opus-5-5-medium"
    assert receipt["review_summary"]["fallback_used"] is True
    md = render_receipt_markdown(receipt)
    assert "agy/claude-opus-5-5-medium, fallback" in md


def test_receipt_blocks_non_bool_independent_contexts_failed_gate_and_nonblocking_critical() -> None:
    """NC-03: String 'false' independent_contexts, FAILED gate status, or critical+blocking=False must never verify."""
    base = "1" * 40
    cand = "2" * 40

    str_false_review = _review(cand)
    str_false_review["independent_contexts"] = "false"
    res_str = evaluate_receipt(
        task_id="NC-03A",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=str_false_review,
    )
    assert res_str["conclusion"] == "BLOCKED"

    failed_gate_review = _review(cand)
    failed_gate_review["review_gate_status"] = "FAILED"
    res_failed_gate = evaluate_receipt(
        task_id="NC-03B",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=failed_gate_review,
    )
    assert res_failed_gate["conclusion"] == "BLOCKED"

    critical_unblocked_review = _review(
        cand,
        findings=[{"id": "P2-99", "severity": "critical", "blocking": False, "title": "Critical bypass", "evidence": "backend/app/auth.py:10"}],
    )
    res_crit = evaluate_receipt(
        task_id="NC-03C",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=critical_unblocked_review,
    )
    assert res_crit["conclusion"] == "FAILED"


def test_receipt_blocks_dirty_worktree_empty_steps_and_failed_step_despite_verified_status() -> None:
    """NC-04: Contradictory verifier payloads (dirty worktree, empty steps, failed step) must block receipt."""
    base = "1" * 40
    cand = "2" * 40

    dirty_verifier = _verifier(cand)
    dirty_verifier["worktree_dirty"] = True
    res_dirty = evaluate_receipt(
        task_id="NC-04A",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=dirty_verifier,
        review_data=_review(cand),
    )
    assert res_dirty["conclusion"] == "BLOCKED"

    empty_steps = _verifier(cand)
    empty_steps["steps"] = []
    res_empty = evaluate_receipt(
        task_id="NC-04B",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=empty_steps,
        review_data=_review(cand),
    )
    assert res_empty["conclusion"] == "BLOCKED"

    failed_step = _verifier(cand)
    failed_step["steps"] = [{"command": ["pytest"], "status": "FAILED", "exit_code": 1}]
    res_step = evaluate_receipt(
        task_id="NC-04C",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=failed_step,
        review_data=_review(cand),
    )
    assert res_step["conclusion"] == "FAILED"


def test_receipt_rejects_refuted_disposition_with_nonexistent_file_or_line(tmp_path: Path) -> None:
    """NC-05: REFUTED_WITH_EVIDENCE must point to an existing blob and valid line range in candidate_sha."""
    repo = tmp_path / "git_nc05"
    sec_file = repo / "backend" / "app" / "security.py"
    sec_file.parent.mkdir(parents=True, exist_ok=True)
    sec_file.write_text("# base\n", encoding="utf-8")
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    sec_file.write_text("\n".join(f"# line {i}" for i in range(1, 21)) + "\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    finding = {"id": "P1-55", "severity": "high", "blocking": True, "title": "Real bug", "evidence": "backend/app/security.py:5"}

    bad_file_res = evaluate_receipt(
        task_id="NC-05A",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand, findings=[finding]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-55",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Claimed false positive",
                    "evidence_ref": "nonexistent/file.py:999999",
                }
            ]
        },
        repo_root=repo,
    )
    assert bad_file_res["conclusion"] == "FAILED"

    bad_line_res = evaluate_receipt(
        task_id="NC-05B",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand, findings=[finding]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-55",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Line out of range",
                    "evidence_ref": "backend/app/security.py:999999",
                }
            ]
        },
        repo_root=repo,
    )
    assert bad_line_res["conclusion"] == "FAILED"
    assert any("exceeds" in msg for msg in bad_line_res["failures"])


def test_receipt_blocks_invalid_red_proof_shas_and_boolean_exit_codes() -> None:
    """NC-06: red_sha must equal base_sha (40-hex), green_sha must equal candidate_sha, and exit codes must be strict ints."""
    base = "1" * 40
    cand = "2" * 40

    bad_red_sha = evaluate_receipt(
        task_id="NC-06A",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": "banana",
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": cand,
            "green_exit_code": 0,
        },
    )
    assert bad_red_sha["conclusion"] == "BLOCKED"

    mismatched_red_sha = evaluate_receipt(
        task_id="NC-06B",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": "3" * 40,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": cand,
            "green_exit_code": 0,
        },
    )
    assert mismatched_red_sha["conclusion"] == "BLOCKED"

    empty_green_sha = evaluate_receipt(
        task_id="NC-06C",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": "",
            "green_exit_code": 0,
        },
    )
    assert empty_green_sha["conclusion"] == "BLOCKED"

def test_receipt_blocks_bool_red_exit_code_with_valid_green() -> None:
    """NC-06: Boolean red_exit_code=True must be rejected even when green_exit_code=0."""
    base = "1" * 40
    cand = "2" * 40
    res = evaluate_receipt(
        task_id="NC-06D",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": True,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": cand,
            "green_exit_code": 0,
        },
    )
    assert res["conclusion"] == "BLOCKED"


def test_receipt_blocks_bool_green_exit_code_with_valid_red() -> None:
    """NC-06: Boolean green_exit_code=False must be rejected even when red_exit_code=1."""
    base = "1" * 40
    cand = "2" * 40
    res = evaluate_receipt(
        task_id="NC-06E",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": cand,
            "green_exit_code": False,
        },
    )
    assert res["conclusion"] == "BLOCKED"


def test_receipt_blocks_mismatched_pytest_k_selector() -> None:
    """P1-04: red_test_command and green_test_command differing only by -k selector must block."""
    base = "1" * 40
    cand = "2" * 40

    k_mismatch = evaluate_receipt(
        task_id="P1-04-K",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: broken",
            "green_sha": cand,
            "green_exit_code": 0,
            "red_test_command": "pytest harness/tests/test_x.py -k broken -q",
            "green_test_command": "pytest harness/tests/test_x.py -k healthy -q",
        },
    )
    assert k_mismatch["conclusion"] == "BLOCKED"


def test_receipt_blocks_pytest_addopts_mismatch_in_red_green_commands() -> None:
    """P1-01: Test-affecting env vars such as PYTEST_ADDOPTS must NOT be stripped during target comparison."""
    base = "1" * 40
    cand = "2" * 40

    addopts_mismatch = evaluate_receipt(
        task_id="P1-01-ADDOPTS",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: real bug",
            "green_sha": cand,
            "green_exit_code": 0,
            "red_test_command": "PYTHONPATH=. pytest harness/tests/test_x.py -q",
            "green_test_command": "PYTEST_ADDOPTS=--ignore=harness/tests/test_x.py pytest harness/tests/test_x.py -q",
        },
    )
    assert addopts_mismatch["conclusion"] == "BLOCKED"


def test_receipt_blocks_uv_directory_mismatch_in_red_green_commands() -> None:
    """P1-002: uv run --directory backend vs --directory frontend must not collapse to the same target."""
    base = "1" * 40
    cand = "2" * 40

    dir_mismatch = evaluate_receipt(
        task_id="P1-002-UVDIR",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: backend failed",
            "green_sha": cand,
            "green_exit_code": 0,
            "red_test_command": "uv run --directory backend pytest tests -q",
            "green_test_command": "uv run --directory frontend pytest tests -q",
        },
    )
    assert dir_mismatch["conclusion"] == "BLOCKED"


def test_receipt_rejects_refuted_evidence_when_commit_missing_in_git_even_if_file_exists_on_disk(
    tmp_path: Path,
) -> None:
    """P1-003 & S2-001: REFUTED_WITH_EVIDENCE must fail closed if candidate_sha is missing in git, never falling back to disk."""
    base = "1" * 40
    missing_cand = "f" * 40
    disk_file = tmp_path / "backend" / "app" / "security.py"
    disk_file.parent.mkdir(parents=True, exist_ok=True)
    disk_file.write_text("\n".join(f"# line {i}" for i in range(1, 60)) + "\n", encoding="utf-8")

    finding = {"id": "P1-DISK", "severity": "high", "blocking": True, "title": "Bug", "evidence": "backend/app/security.py:10"}
    res = evaluate_receipt(
        task_id="P1-003-NODISK",
        phase=1,
        base_sha=base,
        candidate_sha=missing_cand,
        verifier_data=_verifier(missing_cand),
        review_data=_review(missing_cand, findings=[finding]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-DISK",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "File exists on disk, not in missing git commit",
                    "evidence_ref": "backend/app/security.py:10",
                }
            ]
        },
        repo_root=tmp_path,
    )
    assert res["conclusion"] != "VERIFIED"


def test_receipt_blocks_verifier_phase_mismatch_and_missing_phase_steps() -> None:
    """P1-C01: phase=0 verifier_data or phase=3 verifier lacking frontend step must block phase=3 receipt."""
    base = "1" * 40
    cand = "2" * 40

    phase0_v = _verifier(cand, phase=0)
    res_mismatch = evaluate_receipt(
        task_id="P1-C01-PHASE",
        phase=3,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase0_v,
        review_data=_review(cand),
    )
    assert res_mismatch["conclusion"] == "BLOCKED"

    phase3_no_fe = _verifier(cand, phase=1)
    phase3_no_fe["phase"] = 3
    res_no_fe = evaluate_receipt(
        task_id="P1-C01-NOFE",
        phase=3,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase3_no_fe,
        review_data=_review(cand),
    )
    assert res_no_fe["conclusion"] == "BLOCKED"


def test_receipt_preserves_root_and_drive_root_directory_targets() -> None:
    """P1-C02: --directory / vs . and --directory=C:/ vs C: must stay distinct and block."""
    base = "1" * 40
    cand = "2" * 40

    root_vs_dot = evaluate_receipt(
        task_id="P1-C02-ROOT",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: root",
            "green_sha": cand,
            "green_exit_code": 0,
            "red_test_command": "uv run --directory / pytest tests -q",
            "green_test_command": "uv run --directory . pytest tests -q",
        },
    )
    assert root_vs_dot["conclusion"] == "BLOCKED"

    drive_root_vs_rel = evaluate_receipt(
        task_id="P1-C02-DRIVE",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        is_bugfix=True,
        red_proof={
            "red_sha": base,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: drive",
            "green_sha": cand,
            "green_exit_code": 0,
            "red_test_command": "uv run --directory=C:/ pytest tests -q",
            "green_test_command": "uv run --directory=C: pytest tests -q",
        },
    )
    assert drive_root_vs_rel["conclusion"] == "BLOCKED"


def test_receipt_blocks_when_mandatory_phase_steps_are_missing() -> None:
    """P1-002: Missing mandatory step names for the given phase must return BLOCKED."""
    base = "1" * 40
    cand = "2" * 40

    phase0_only_arch = _verifier(cand, phase=0)
    phase0_only_arch["steps"] = [s for s in phase0_only_arch["steps"] if s["name"] == "arch_check"]
    res_p0 = evaluate_receipt(
        task_id="P1-002-P0",
        phase=0,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase0_only_arch,
        review_data=_review(cand),
    )
    assert res_p0["conclusion"] == "BLOCKED"
    assert any("harness_ruff" in b or "harness_pytest" in b for b in res_p0["blockers"])

    phase1_missing_be_pytest = _verifier(cand, phase=1)
    phase1_missing_be_pytest["steps"] = [
        s for s in phase1_missing_be_pytest["steps"] if s["name"] != "backend_pytest"
    ]
    res_p1 = evaluate_receipt(
        task_id="P1-002-P1",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase1_missing_be_pytest,
        review_data=_review(cand),
    )
    assert res_p1["conclusion"] == "BLOCKED"
    assert any("backend_pytest" in b for b in res_p1["blockers"])

    phase3_missing_be = _verifier(cand, phase=3)
    phase3_missing_be["steps"] = [s for s in phase3_missing_be["steps"] if s["name"] != "backend_pytest"]
    res_p3 = evaluate_receipt(
        task_id="P1-002-P3",
        phase=3,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase3_missing_be,
        review_data=_review(cand),
    )
    assert res_p3["conclusion"] == "BLOCKED"
    assert any("backend_pytest" in b for b in res_p3["blockers"])

    phase5_missing_fe = _verifier(cand, phase=5)
    phase5_missing_fe["steps"] = [s for s in phase5_missing_fe["steps"] if s["name"] != "frontend_build"]
    res_p5 = evaluate_receipt(
        task_id="P1-002-P5",
        phase=5,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=phase5_missing_fe,
        review_data=_review(cand),
    )
    assert res_p5["conclusion"] == "BLOCKED"
    assert any("frontend_build" in b for b in res_p5["blockers"])


def test_receipt_require_frozen_blocks_missing_or_none_review_tree_hash() -> None:
    """S2-001: require_frozen=True must block when review_data omits frozen_tree_sha256 or sets it to None."""
    base = "1" * 40
    cand = "2" * 40
    frozen_v = _verifier(cand, phase=1, frozen=True)
    frozen_v["frozen_tree_sha256"] = "a" * 64

    review_missing = _review(cand)
    res_missing = evaluate_receipt(
        task_id="S2-001-MISSING",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=frozen_v,
        review_data=review_missing,
        require_frozen=True,
    )
    assert res_missing["conclusion"] == "BLOCKED"

    review_none = _review(cand)
    review_none["frozen_tree_sha256"] = None
    res_none = evaluate_receipt(
        task_id="S2-001-NONE",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=frozen_v,
        review_data=review_none,
        require_frozen=True,
    )
    assert res_none["conclusion"] == "BLOCKED"


def test_receipt_blocks_none_verifier_steps_without_crashing() -> None:
    """P1-07: verifier_data with steps=None must return BLOCKED without TypeError."""
    base = "1" * 40
    cand = "2" * 40
    none_steps_v = _verifier(cand)
    none_steps_v["steps"] = None
    none_steps_res = evaluate_receipt(
        task_id="P1-07-NONE",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=none_steps_v,
        review_data=_review(cand),
    )
    assert none_steps_res["conclusion"] == "BLOCKED"


def test_receipt_rejects_git_tree_object_in_evidence_ref(tmp_path: Path) -> None:
    """P1-02: REFUTED_WITH_EVIDENCE pointing to a git directory tree (e.g. backend:1) must fail."""
    base = "1" * 40
    repo = tmp_path / "git_tree_ref"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    pkg = repo / "backend"
    pkg.mkdir()
    (pkg / "mod.py").write_text("a = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    real_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    finding = {"id": "P1-TREE", "severity": "high", "blocking": True, "title": "Bug", "evidence": "backend/mod.py:1"}
    tree_ref_res = evaluate_receipt(
        task_id="P1-02-TREE",
        phase=1,
        base_sha=base,
        candidate_sha=real_sha,
        verifier_data=_verifier(real_sha),
        review_data=_review(real_sha, findings=[finding]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-TREE",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Citing directory instead of file blob",
                    "evidence_ref": "backend:1",
                }
            ]
        },
        repo_root=repo,
    )
    assert tree_ref_res["conclusion"] == "FAILED"


def test_receipt_cli_refuses_overwrite_write_once(tmp_path: Path) -> None:
    """Write-once receipt output: re-running receipt.py into an existing out_dir must fail with exit 2."""
    base = "1" * 40
    cand = "2" * 40
    v_path = tmp_path / "verifier.json"
    r_path = tmp_path / "review.json"
    out_dir = tmp_path / "out_once"
    v_path.write_text(json.dumps(_verifier(cand)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")

    cmd = [
        sys.executable,
        str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
        "--task-id",
        "P1-ONCE",
        "--phase",
        "1",
        "--base-sha",
        base,
        "--candidate-sha",
        cand,
        "--verifier-json",
        str(v_path),
        "--review-json",
        str(r_path),
        "--out-dir",
        str(out_dir),
    ]
    first = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert first.returncode == 0
    original_bytes = (out_dir / "receipt.json").read_bytes()

    second = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert second.returncode == 2
    assert (out_dir / "receipt.json").read_bytes() == original_bytes


def test_receipt_task_manifest_require_frozen_and_git_commit_evidence(tmp_path: Path) -> None:
    """Verify --task-manifest enforcement, --require-frozen hash check, and git-blob evidence_ref check."""
    repo = tmp_path / "git_repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    src = repo / "mod.py"
    src.write_text("line1 = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "mod.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    src.write_text("line1 = 1\nline2 = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "mod.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    # Add an untracked dirty file after cand_sha; REFUTED_WITH_EVIDENCE citing it must fail against cand_sha blob
    (repo / "dirty_only.py").write_text("x = 1\n", encoding="utf-8")
    finding = {"id": "P1-88", "severity": "high", "blocking": True, "title": "Bug", "evidence": "mod.py:1"}
    dirty_ref_res = evaluate_receipt(
        task_id="NC-05-GIT",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha, findings=[finding]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-88",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Claims dirty file proves innocence",
                    "evidence_ref": "dirty_only.py:1",
                }
            ]
        },
        repo_root=repo,
    )
    assert dirty_ref_res["conclusion"] == "FAILED"

    # Mismatched red_test_command / green_test_command must block
    mismatch_cmd_res = evaluate_receipt(
        task_id="NC-06-CMD",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha),
        is_bugfix=True,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: boom",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": "pytest harness/tests/test_a.py",
            "green_test_command": "pytest harness/tests/test_b.py",
        },
        repo_root=repo,
    )
    assert mismatch_cmd_res["conclusion"] == "BLOCKED"

    # --require-frozen rejects worktree mode and mismatched hashes
    frozen_v = _verifier(cand_sha, frozen=True)
    frozen_v["frozen_tree_sha256"] = "a" * 64
    frozen_r = _review(cand_sha)
    frozen_r["frozen_tree_sha256"] = "b" * 64
    mismatch_frozen = evaluate_receipt(
        task_id="NC-09-HASH",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=frozen_v,
        review_data=frozen_r,
        require_frozen=True,
    )
    assert mismatch_frozen["conclusion"] == "BLOCKED"

    # --task-manifest prevents omitting --bugfix
    v_path = tmp_path / "v.json"
    r_path = tmp_path / "r.json"
    m_path = tmp_path / "manifest.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")
    m_path.write_text(
        json.dumps({"task_id": "BUG-MAN", "is_bugfix": True, "base_sha": base_sha}),
        encoding="utf-8",
    )
    proc_omit_bugfix = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "BUG-MAN",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--task-manifest",
            str(m_path),
            "--out-dir",
            str(tmp_path / "out_man"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_omit_bugfix.returncode == 2


def test_g5_receipt_blocks_paused_halted_or_over_cap_ledger_and_attempts(
    tmp_path: Path,
) -> None:
    """G5 receipt.py refuses VERIFIED (BLOCKED, rc=2) for halted/over-cap ledger or attempts."""
    from harness.scripts import task_runner

    repo = tmp_path / "repo_g5_cap"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "v_g5.json"
    r_path = tmp_path / "r_g5.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    # 1. Ledger in PAUSED_BUDGET -> receipt must BLOCK (rc=2, conclusion=BLOCKED).
    paused_ledger = repo / "harness" / "runs" / "T-G5-PAUSED" / "ledger.json"
    l_paused = task_runner.init_or_load_ledger(
        paused_ledger, root_task_id="T-G5-PAUSED", base_sha=base_sha, budget_usd=6.0
    )
    l_paused["state"] = "PAUSED_BUDGET"
    l_paused["candidate_sha"] = cand_sha
    task_runner.save_ledger(paused_ledger, l_paused)

    out_paused = tmp_path / "out_g5_paused"
    proc_paused = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-PAUSED",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_paused),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    receipt_paused = json.loads((out_paused / "receipt.json").read_text(encoding="utf-8"))
    assert proc_paused.returncode == 2
    assert receipt_paused["conclusion"] == "BLOCKED"

    # 2. Ledgerless task whose attempts/ dir exceeds max_g4_rounds_per_root_task (7 > 6).
    attempts_root = repo / "harness" / "runs" / "T-G5-ATTEMPTS" / "attempts"
    for idx in range(7):
        att = attempts_root / f"20261124T00000{idx}Z-{cand_sha[:12]}"
        att.mkdir(parents=True, exist_ok=True)
        (att / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": cand_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "CHANGES_REQUESTED",
                }
            ),
            encoding="utf-8",
        )

    out_att = tmp_path / "out_g5_attempts"
    proc_att = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-ATTEMPTS",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_att),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    receipt_att = json.loads((out_att / "receipt.json").read_text(encoding="utf-8"))
    assert proc_att.returncode == 2
    assert receipt_att["conclusion"] == "BLOCKED"

    # 3. --require-ledger without ledger.json blocks; skipped G4 (ACTIVE_PEER_G1 w/o G4) blocks.
    out_req = tmp_path / "out_g5_req"
    proc_req = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-NO-LEDGER",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--require-ledger",
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_req),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_req.returncode == 2
    rec_req = json.loads((out_req / "receipt.json").read_text(encoding="utf-8"))
    assert rec_req["conclusion"] == "BLOCKED"

    skipped_ledger = repo / "harness" / "runs" / "T-G5-SKIP" / "ledger.json"
    l_skip = task_runner.init_or_load_ledger(
        skipped_ledger, root_task_id="T-G5-SKIP", base_sha=base_sha, budget_usd=6.0
    )
    l_skip["state"] = "ACTIVE_PEER_G1"
    l_skip["candidate_sha"] = cand_sha
    task_runner.save_ledger(skipped_ledger, l_skip)
    out_skip = tmp_path / "out_g5_skip"
    proc_skip = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-SKIP",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--ledger",
            str(skipped_ledger),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_skip),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_skip.returncode == 2
    rec_skip = json.loads((out_skip / "receipt.json").read_text(encoding="utf-8"))
    assert rec_skip["conclusion"] == "BLOCKED"

    # 4. Happy path READY_FOR_ACCEPTANCE transitions ledger -> VERIFIED and hashes ledger.json.
    ok_ledger = repo / "harness" / "runs" / "T-G5-OK" / "ledger.json"
    l_ok = task_runner.init_or_load_ledger(
        ok_ledger, root_task_id="T-G5-OK", base_sha=base_sha, budget_usd=6.0
    )
    l_ok["state"] = "READY_FOR_ACCEPTANCE"
    l_ok["candidate_sha"] = cand_sha
    l_ok["g4_rounds_total"] = 1
    task_runner.save_ledger(ok_ledger, l_ok)
    out_ok = tmp_path / "out_g5_ok"
    proc_ok = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-OK",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_ok),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_ok.returncode == 0
    ok_receipt = json.loads((out_ok / "receipt.json").read_text(encoding="utf-8"))
    assert ok_receipt["conclusion"] == "VERIFIED"
    assert len(ok_receipt["artifact_hashes"]["ledger_json_sha256"]) == 64
    assert json.loads(ok_ledger.read_text(encoding="utf-8"))["state"] == "VERIFIED"

    # 5. Valid dispositions from ACTIVE_PEER_G1 with last_g4_candidate_sha == cand_sha -> VERIFIED.
    disp_ledger = repo / "harness" / "runs" / "T-G5-DISP" / "ledger.json"
    l_disp = task_runner.init_or_load_ledger(
        disp_ledger, root_task_id="T-G5-DISP", base_sha=base_sha, budget_usd=6.0
    )
    l_disp["state"] = "ACTIVE_PEER_G1"
    l_disp["last_g4_candidate_sha"] = cand_sha
    l_disp["consecutive_failed_candidates"] = 1
    task_runner.save_ledger(disp_ledger, l_disp)
    r_disp = tmp_path / "r_disp.json"
    r_disp.write_text(
        json.dumps(
            _review(
                cand_sha,
                findings=[{"id": "P1-77", "severity": "medium", "blocking": True, "title": "FP", "evidence": "mod.py:1"}],
            )
        ),
        encoding="utf-8",
    )
    d_path = tmp_path / "disp_ok.json"
    d_path.write_text(
        json.dumps(
            {
                "dispositions": [
                    {
                        "id": "P1-77",
                        "status": "REFUTED_WITH_EVIDENCE",
                        "rationale": "Line 1 sets constant x = 2 safely.",
                        "evidence_ref": "mod.py:1",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    out_disp = tmp_path / "out_g5_disp"
    proc_disp = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-DISP",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_disp),
            "--dispositions-json",
            str(d_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_disp),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_disp.returncode == 0
    disp_after = json.loads(disp_ledger.read_text(encoding="utf-8"))
    assert disp_after["state"] == "VERIFIED"
    assert disp_after["candidate_sha"] == cand_sha
    assert disp_after["consecutive_failed_candidates"] == 0

    # 6. g4-tracker.json > 6 blocks G5 even when attempts/ dir is empty (custom --out-dir).
    tracker_path = task_runner.default_g4_tracker_path("T-G5-TRACKER", repo_root=repo)
    tracker = task_runner.load_g4_tracker(tracker_path, task_id="T-G5-TRACKER")
    tracker["completed_rounds"] = 7
    task_runner.save_g4_tracker(tracker_path, tracker)
    out_trk = tmp_path / "out_g5_tracker"
    proc_trk = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "T-G5-TRACKER",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_trk),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_trk.returncode == 2
    rec_trk = json.loads((out_trk / "receipt.json").read_text(encoding="utf-8"))
    assert rec_trk["conclusion"] == "BLOCKED"


def test_g5_receipt_evaluates_and_writes_atomically_under_ledger_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent PAUSED_BUDGET mutation and receipt.main never emit VERIFIED on PAUSED ledger."""
    import threading

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo = tmp_path / "repo_g5_atomic"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "v_atom.json"
    r_path = tmp_path / "r_atom.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    # 1. Deterministic check: mutation right before _ledger_lock acquisition makes G5 see PAUSED.
    ledger_det = repo / "harness" / "runs" / "T-G5-DET" / "ledger.json"
    l_det = task_runner.init_or_load_ledger(
        ledger_det, root_task_id="T-G5-DET", base_sha=base_sha, budget_usd=1.0
    )
    l_det["state"] = "READY_FOR_ACCEPTANCE"
    l_det["candidate_sha"] = cand_sha
    task_runner.save_ledger(ledger_det, l_det)

    orig_lock = task_runner._ledger_lock
    mutated_once = False

    def _mutating_lock_wrapper(p: Path):
        nonlocal mutated_once
        if not mutated_once and p.resolve() == ledger_det.resolve():
            mutated_once = True
            with orig_lock(ledger_det):
                cur = task_runner.load_ledger(ledger_det)
                cur["state"] = "PAUSED_BUDGET"
                task_runner.save_ledger(ledger_det, cur)
        return orig_lock(p)

    monkeypatch.setattr(task_runner, "_ledger_lock", _mutating_lock_wrapper)
    out_det = tmp_path / "out_g5_det"
    rc_det = receipt_mod.main(
        [
            "--task-id",
            "T-G5-DET",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_det),
        ]
    )
    assert rc_det == 2
    assert json.loads((out_det / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == (
        "BLOCKED"
    )
    monkeypatch.setattr(task_runner, "_ledger_lock", orig_lock)

    # 2. Barrier race between receipt.main and concurrent record_usage exceeding budget.
    ledger_race = repo / "harness" / "runs" / "T-G5-RACE" / "ledger.json"
    l_race = task_runner.init_or_load_ledger(
        ledger_race, root_task_id="T-G5-RACE", base_sha=base_sha, budget_usd=1.0
    )
    l_race["state"] = "READY_FOR_ACCEPTANCE"
    l_race["candidate_sha"] = cand_sha
    task_runner.save_ledger(ledger_race, l_race)

    out_race = tmp_path / "out_g5_race"
    barrier = threading.Barrier(2)
    g5_rc_box: list[int] = []

    def _run_g5() -> None:
        barrier.wait(timeout=5.0)
        g5_rc_box.append(
            receipt_mod.main(
                [
                    "--task-id",
                    "T-G5-RACE",
                    "--phase",
                    "1",
                    "--base-sha",
                    base_sha,
                    "--candidate-sha",
                    cand_sha,
                    "--verifier-json",
                    str(v_path),
                    "--review-json",
                    str(r_path),
                    "--repo-root",
                    str(repo),
                    "--out-dir",
                    str(out_race),
                ]
            )
        )

    def _run_over_budget() -> None:
        barrier.wait(timeout=5.0)
        task_runner.record_usage(
            ledger_race, model="gpt-6.2-sol", input_tokens=1_000_000, counter_mode="delta"
        )

    t_g5 = threading.Thread(target=_run_g5)
    t_spend = threading.Thread(target=_run_over_budget)
    t_g5.start()
    t_spend.start()
    t_g5.join(timeout=10.0)
    t_spend.join(timeout=10.0)

    rec_race = json.loads((out_race / "receipt.json").read_text(encoding="utf-8"))
    led_race_after = json.loads(ledger_race.read_text(encoding="utf-8"))
    if led_race_after["state"] == "PAUSED_BUDGET":
        assert g5_rc_box[0] == 2
        assert rec_race["conclusion"] == "BLOCKED"
    else:
        assert led_race_after["state"] == "VERIFIED"
        assert g5_rc_box[0] == 0
        assert rec_race["conclusion"] == "VERIFIED"


def test_g5_receipt_blocks_union_over_cap_across_attempts_and_custom_out_dir(
    tmp_path: Path,
) -> None:
    """6 legacy attempts/ dirs + 1 custom --out-dir in g4-tracker = 7 > 6 blocks G5."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo = tmp_path / "repo_g5_union"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "v_union.json"
    r_path = tmp_path / "r_union.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    attempts_root = repo / "harness" / "runs" / "T-G5-UNION" / "attempts"
    for idx in range(6):
        p_sha = f"{idx + 1}" * 40
        p_dir = attempts_root / f"att-{idx}-{p_sha[:12]}"
        p_dir.mkdir(parents=True, exist_ok=True)
        (p_dir / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": p_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "CHANGES_REQUESTED",
                    "blocking_open_count": 1,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )

    tracker_path = task_runner.default_g4_tracker_path("T-G5-UNION", repo_root=repo)
    tracker = task_runner.load_g4_tracker(tracker_path, task_id="T-G5-UNION")
    custom_out = (tmp_path / "custom_out_g5").resolve().as_posix()
    tracker["completed_rounds"] = 1
    tracker["completed_attempts"] = {
        custom_out: {"candidate_sha": cand_sha, "status": "PASSED"}
    }
    task_runner.save_g4_tracker(tracker_path, tracker)

    ledger_path = repo / "harness" / "runs" / "T-G5-UNION" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-G5-UNION", base_sha=base_sha, budget_usd=6.0
    )
    ledger["state"] = "READY_FOR_ACCEPTANCE"
    ledger["candidate_sha"] = cand_sha
    task_runner.save_ledger(ledger_path, ledger)

    out_union = tmp_path / "out_g5_union"
    rc_union = receipt_mod.main(
        [
            "--task-id",
            "T-G5-UNION",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_union),
        ]
    )
    assert rc_union == 2
    rec_union = json.loads((out_union / "receipt.json").read_text(encoding="utf-8"))
    assert rec_union["conclusion"] == "BLOCKED"
    assert any("7" in b and "max_g4_rounds_per_root_task" in b for b in rec_union["blockers"])


def test_g5_receipt_blocks_per_sha_cap_and_verifies_ledger_hash_exact(
    tmp_path: Path,
) -> None:
    """Exceeding max_g4_invocations_per_candidate_sha (2) blocks G5 even with rounds <= 6."""
    import hashlib

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo = tmp_path / "repo_g5_sha_cap"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "v_sha.json"
    r_path = tmp_path / "r_sha.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    # 1. Two BLOCKED_INFRA + one PASSED attempt on same SHA -> 1 round <= 6, yet 3 > 2 -> BLOCKED.
    attempts_sha = repo / "harness" / "runs" / "T-G5-SHA-FS" / "attempts"
    for idx, st in enumerate(("BLOCKED_INFRA", "BLOCKED_INFRA", "PASSED")):
        d = attempts_sha / f"att-{idx}-{cand_sha[:12]}"
        d.mkdir(parents=True, exist_ok=True)
        (d / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": cand_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": st,
                    "blocking_open_count": 0,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )
    led_fs = repo / "harness" / "runs" / "T-G5-SHA-FS" / "ledger.json"
    l_fs = task_runner.init_or_load_ledger(
        led_fs, root_task_id="T-G5-SHA-FS", base_sha=base_sha, budget_usd=6.0
    )
    l_fs["state"] = "READY_FOR_ACCEPTANCE"
    l_fs["candidate_sha"] = cand_sha
    l_fs["g4_rounds_total"] = 1
    task_runner.save_ledger(led_fs, l_fs)

    out_fs = tmp_path / "out_g5_sha_fs"
    rc_fs = receipt_mod.main(
        [
            "--task-id",
            "T-G5-SHA-FS",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_fs),
        ]
    )
    assert rc_fs == 2
    rec_fs = json.loads((out_fs / "receipt.json").read_text(encoding="utf-8"))
    assert rec_fs["conclusion"] == "BLOCKED"
    assert any("max_g4_invocations_per_candidate_sha" in b for b in rec_fs["blockers"])

    # 2. Ledger g4_invocations_by_sha[cand_sha] == 3 with rounds <= 6 -> BLOCKED.
    led_map = repo / "harness" / "runs" / "T-G5-SHA-LED" / "ledger.json"
    l_map = task_runner.init_or_load_ledger(
        led_map, root_task_id="T-G5-SHA-LED", base_sha=base_sha, budget_usd=6.0
    )
    l_map["state"] = "READY_FOR_ACCEPTANCE"
    l_map["candidate_sha"] = cand_sha
    l_map["g4_rounds_total"] = 1
    l_map["g4_invocations_by_sha"] = {cand_sha: 3}
    task_runner.save_ledger(led_map, l_map)

    out_map = tmp_path / "out_g5_sha_led"
    rc_map = receipt_mod.main(
        [
            "--task-id",
            "T-G5-SHA-LED",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_map),
        ]
    )
    assert rc_map == 2
    rec_map = json.loads((out_map / "receipt.json").read_text(encoding="utf-8"))
    assert rec_map["conclusion"] == "BLOCKED"
    assert any("g4_invocations_by_sha" in b for b in rec_map["blockers"])

    # 3. Valid VERIFIED run checks exact sha256(ledger.json) recorded in artifact_hashes.
    led_ok = repo / "harness" / "runs" / "T-G5-SHA-OK" / "ledger.json"
    l_ok = task_runner.init_or_load_ledger(
        led_ok, root_task_id="T-G5-SHA-OK", base_sha=base_sha, budget_usd=6.0
    )
    l_ok["state"] = "READY_FOR_ACCEPTANCE"
    l_ok["candidate_sha"] = cand_sha
    l_ok["g4_rounds_total"] = 1
    l_ok["g4_invocations_by_sha"] = {cand_sha: 2}
    task_runner.save_ledger(led_ok, l_ok)
    expected_ledger_sha = hashlib.sha256(led_ok.read_bytes()).hexdigest()

    out_ok = tmp_path / "out_g5_sha_ok"
    rc_ok = receipt_mod.main(
        [
            "--task-id",
            "T-G5-SHA-OK",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_ok),
        ]
    )
    assert rc_ok == 0
    rec_ok = json.loads((out_ok / "receipt.json").read_text(encoding="utf-8"))
    assert rec_ok["conclusion"] == "VERIFIED"
    assert rec_ok["artifact_hashes"]["ledger_json_sha256"] == expected_ledger_sha


def test_g5_root_discovery_foreign_ledger_paused_with_findings_and_human_override(
    tmp_path: Path,
) -> None:
    """Verify root discovery, foreign ledger rejection, PAUSED+findings -> BLOCKED, and cap=7."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo = tmp_path / "repo_g5_a6"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    v_path = tmp_path / "v_a6.json"
    r_ok_path = tmp_path / "r_a6_ok.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_ok_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    # 1. Root discovery + PAUSED_BUDGET with CHANGES_REQUESTED (1 open finding) -> BLOCKED (rc=2).
    r_cr_path = tmp_path / "r_a6_cr.json"
    cr_review = _review(
        cand_sha,
        findings=[
            {
                "id": "P1-01",
                "severity": "high",
                "blocking": True,
                "file": "mod.py",
                "line_start": 1,
                "line_end": 1,
                "title": "Open blocking finding",
                "evidence": "mod.py:1",
                "status": "OPEN",
            }
        ],
    )
    cr_review["blocking_open_count"] = 1
    r_cr_path.write_text(json.dumps(cr_review), encoding="utf-8")

    root_led_path = repo / "harness" / "runs" / "ROOT" / "ledger.json"
    l_root = task_runner.init_or_load_ledger(
        root_led_path, root_task_id="ROOT", task_id="CHILD-V2", base_sha=base_sha, budget_usd=6.0
    )
    l_root["state"] = "PAUSED_BUDGET"
    l_root["candidate_sha"] = cand_sha
    task_runner.save_ledger(root_led_path, l_root)

    out_root = tmp_path / "out_g5_root_paused"
    rc_root = receipt_mod.main(
        [
            "--task-id",
            "CHILD-V2",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_cr_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_root),
        ]
    )
    assert rc_root == 2
    rec_root = json.loads((out_root / "receipt.json").read_text(encoding="utf-8"))
    assert rec_root["conclusion"] == "BLOCKED"
    assert rec_root["failures"]

    # 2. Foreign --ledger OTHER/ledger.json with --task-id CHILD-V2 -> BLOCKED (rc=2).
    other_led_path = repo / "harness" / "runs" / "OTHER" / "ledger.json"
    l_other = task_runner.init_or_load_ledger(
        other_led_path, root_task_id="OTHER", base_sha=base_sha, budget_usd=6.0
    )
    l_other["state"] = "READY_FOR_ACCEPTANCE"
    l_other["candidate_sha"] = cand_sha
    task_runner.save_ledger(other_led_path, l_other)

    out_foreign = tmp_path / "out_g5_foreign"
    rc_foreign = receipt_mod.main(
        [
            "--task-id",
            "CHILD-V2",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_ok_path),
            "--ledger",
            str(other_led_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_foreign),
        ]
    )
    assert rc_foreign == 2
    rec_foreign = json.loads((out_foreign / "receipt.json").read_text(encoding="utf-8"))
    assert rec_foreign["conclusion"] == "BLOCKED"
    assert any("Ledger task mismatch" in b for b in rec_foreign["blockers"])

    # 3. Human-approved extended circuit_breakers (max_total_candidates=7, max_g4_rounds=7) -> OK.
    ext_led_path = repo / "harness" / "runs" / "T-G5-EXT" / "ledger.json"
    l_ext = task_runner.init_or_load_ledger(
        ext_led_path, root_task_id="T-G5-EXT", base_sha=base_sha, budget_usd=6.0
    )
    l_ext["state"] = "READY_FOR_ACCEPTANCE"
    l_ext["candidate_sha"] = cand_sha
    l_ext["total_candidates"] = 7
    l_ext["g4_rounds_total"] = 7
    l_ext["circuit_breakers"]["max_total_candidates_per_root_task"] = 7
    l_ext["circuit_breakers"]["max_g4_rounds_per_root_task"] = 7
    task_runner.save_ledger(ext_led_path, l_ext)

    out_ext = tmp_path / "out_g5_ext"
    rc_ext = receipt_mod.main(
        [
            "--task-id",
            "T-G5-EXT",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_ok_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_ext),
        ]
    )
    assert rc_ext == 0
    rec_ext = json.loads((out_ext / "receipt.json").read_text(encoding="utf-8"))
    assert rec_ext["conclusion"] == "VERIFIED"


def test_g5_ledgerless_root_packet_blocks_child_over_cap(tmp_path: Path) -> None:
    """Without ledger.json, CHILD-V2 declaring Root Task ID=ROOT shares ROOT's 6 attempts."""
    from harness.scripts import receipt as receipt_mod

    repo = tmp_path / "repo_g5_root_nolog"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    src = repo / "mod.py"
    src.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    src.write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    root_attempts = repo / "harness" / "runs" / "ROOT" / "attempts"
    for idx in range(6):
        p_sha = f"{idx + 1}" * 40
        att = root_attempts / f"att-{idx}-{p_sha[:12]}"
        att.mkdir(parents=True, exist_ok=True)
        (att / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": p_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "CHANGES_REQUESTED",
                    "blocking_open_count": 1,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )
    child_att = repo / "harness" / "runs" / "CHILD-V2" / "attempts" / f"att-7-{cand_sha[:12]}"
    child_att.mkdir(parents=True, exist_ok=True)
    (child_att / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": cand_sha,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )

    pkt = tmp_path / "child_packet.md"
    pkt.write_text(
        "# Task Packet\n\n- **Root Task ID**: `ROOT`\n- **Task ID**: `CHILD-V2`\n",
        encoding="utf-8",
    )
    v_path = tmp_path / "v_nolog_root.json"
    r_path = tmp_path / "r_nolog_root.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    out_dir = tmp_path / "out_g5_nolog_root"
    rc = receipt_mod.main(
        [
            "--task-id",
            "CHILD-V2",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--task-packet",
            str(pkt),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 2
    rec = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert rec["conclusion"] == "BLOCKED"
    assert any("7" in b and "max_g4_rounds_per_root_task" in b for b in rec["blockers"])


def test_g5_receipt_blocks_per_packet_ledger_and_ledgerless_ceilings(tmp_path: Path) -> None:
    """G5 blocks when ledger or ledgerless tracker exceeds per-packet round/candidate caps."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand_sha = "c" * 40
    base_sha = "b" * 40
    rec_g4 = receipt_mod.evaluate_receipt(
        task_id="T-PKT-CAP",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha),
        repo_root=tmp_path,
        ledger_data={
            "schema_version": 1,
            "root_task_id": "T-PKT-CAP",
            "task_id": "T-PKT-CAP",
            "state": "READY_FOR_ACCEPTANCE",
            "candidate_sha": cand_sha,
            "g4_rounds_total": 4,
            "g4_rounds_in_packet": 4,
            "candidates_in_packet": 2,
            "total_candidates": 4,
            "g4_invocations_by_sha": {cand_sha: 1},
            "active_g4_reservations": {},
        },
        require_ledger=True,
    )
    assert rec_g4["conclusion"] == "BLOCKED"
    assert any("g4_rounds_in_packet=4/3" in b for b in rec_g4["blockers"])

    rec_cand = receipt_mod.evaluate_receipt(
        task_id="T-PKT-CAND",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha),
        repo_root=tmp_path,
        ledger_data={
            "schema_version": 1,
            "root_task_id": "T-PKT-CAND",
            "task_id": "T-PKT-CAND",
            "state": "READY_FOR_ACCEPTANCE",
            "candidate_sha": cand_sha,
            "g4_rounds_total": 2,
            "g4_rounds_in_packet": 2,
            "candidates_in_packet": 4,
            "total_candidates": 4,
            "g4_invocations_by_sha": {cand_sha: 1},
            "active_g4_reservations": {},
        },
        require_ledger=True,
    )
    assert rec_cand["conclusion"] == "BLOCKED"
    assert any("candidates_in_packet=4/3" in b for b in rec_cand["blockers"])

    pkt = tmp_path / "harness" / "runs" / "T-NOLOG-PKT" / "packet.md"
    pkt.parent.mkdir(parents=True, exist_ok=True)
    pkt.write_text("# Packet\n\n- **Packet Version**: `1`\n", encoding="utf-8")
    epoch = task_runner.extract_packet_epoch(pkt)
    assert epoch is not None
    trk_path = task_runner.default_g4_tracker_path("T-NOLOG-PKT", repo_root=tmp_path)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-NOLOG-PKT")
    trk["packet_rounds"][epoch] = 4
    task_runner.save_g4_tracker(trk_path, trk)

    rec_nolog = receipt_mod.evaluate_receipt(
        task_id="T-NOLOG-PKT",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha),
        repo_root=tmp_path,
        packet_candidate=pkt,
    )
    assert rec_nolog["conclusion"] == "BLOCKED"
    assert any("max_g4_rounds_per_packet_version" in b for b in rec_nolog["blockers"])


def test_g5_receipt_blocks_corrupt_root_and_sibling_g4_tracker(tmp_path: Path) -> None:
    """Corrupt root or sibling g4-tracker.json fails closed with rc=2 (BLOCKED)."""
    from harness.scripts import receipt as receipt_mod

    repo = tmp_path / "repo_corrupt_g5"
    repo.mkdir()
    base_sha = "1" * 40
    cand_sha = "2" * 40
    root_dir = repo / "harness" / "runs" / "ROOT-CORR"
    root_dir.mkdir(parents=True, exist_ok=True)
    (root_dir / "g4-tracker.json").write_text("{corrupt", encoding="utf-8")
    v_path = tmp_path / "v_corr.json"
    r_path = tmp_path / "r_corr.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    out_root = tmp_path / "out_corr_root"
    rc_root = receipt_mod.main(
        [
            "--task-id",
            "ROOT-CORR",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_root),
        ]
    )
    assert rc_root == 2
    rec_root = json.loads((out_root / "receipt.json").read_text(encoding="utf-8"))
    assert rec_root["conclusion"] == "BLOCKED"
    assert any("g4-tracker.json" in b for b in rec_root["blockers"])

    # Valid root tracker, corrupt sibling tracker discovered via packet.md.
    (root_dir / "g4-tracker.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "task_id": "ROOT-CORR",
                "completed_rounds": 1,
                "sha_invocations": {},
                "in_flight": {},
                "completed_attempts": {},
                "attempts": {},
            }
        ),
        encoding="utf-8",
    )
    sib_dir = repo / "harness" / "runs" / "SIB-CORR"
    sib_dir.mkdir(parents=True, exist_ok=True)
    (sib_dir / "packet.md").write_text(
        "# P\n\n- **Root Task ID**: `ROOT-CORR`\n", encoding="utf-8"
    )
    (sib_dir / "g4-tracker.json").write_text("{bad-sibling", encoding="utf-8")
    child_pkt = tmp_path / "child_v2.md"
    child_pkt.write_text("# P\n\n- **Root Task ID**: `ROOT-CORR`\n", encoding="utf-8")

    out_sib = tmp_path / "out_corr_sib"
    rc_sib = receipt_mod.main(
        [
            "--task-id",
            "CHILD-CLEAN",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--task-packet",
            str(child_pkt),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_sib),
        ]
    )
    assert rc_sib == 2
    rec_sib = json.loads((out_sib / "receipt.json").read_text(encoding="utf-8"))
    assert rec_sib["conclusion"] == "BLOCKED"
    assert any("sibling g4-tracker.json" in b for b in rec_sib["blockers"])


def test_g5_receipt_blocks_hybrid_tracker_packet_cap_and_wrong_type_tracker(
    tmp_path: Path,
) -> None:
    """G5 blocks when tracker packet rounds > 3 even with low-count ledger, or bad field type."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand_sha = "e" * 40
    base_sha = "d" * 40
    pkt = tmp_path / "harness" / "runs" / "T-HYB-G5" / "packet.md"
    pkt.parent.mkdir(parents=True, exist_ok=True)
    pkt.write_text("# P\n\n- **Root Task ID**: `T-HYB-G5`\n- **Packet Version**: `1`\n")
    epoch = task_runner.extract_packet_epoch(pkt)
    assert epoch is not None

    trk_path = task_runner.default_g4_tracker_path("T-HYB-G5", repo_root=tmp_path)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-HYB-G5")
    trk["completed_rounds"] = 4
    trk["packet_rounds"][epoch] = 4
    task_runner.save_g4_tracker(trk_path, trk)

    rec_hyb = receipt_mod.evaluate_receipt(
        task_id="T-HYB-G5",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=_verifier(cand_sha),
        review_data=_review(cand_sha),
        repo_root=tmp_path,
        packet_candidate=pkt,
        ledger_data={
            "schema_version": 1,
            "root_task_id": "T-HYB-G5",
            "task_id": "T-HYB-G5",
            "state": "READY_FOR_ACCEPTANCE",
            "candidate_sha": cand_sha,
            "g4_rounds_total": 4,
            "g4_rounds_in_packet": 1,
            "candidates_in_packet": 1,
            "total_candidates": 4,
            "g4_invocations_by_sha": {cand_sha: 1},
            "active_g4_reservations": {},
        },
        require_ledger=True,
    )
    assert rec_hyb["conclusion"] == "BLOCKED"
    assert any("max_g4_rounds_per_packet_version" in b for b in rec_hyb["blockers"])

    # Valid-JSON wrong-field-type tracker fails closed via receipt CLI too.
    repo = tmp_path / "repo_g5_bad_type"
    repo.mkdir()
    root_dir = repo / "harness" / "runs" / "ROOT-G5BT"
    root_dir.mkdir(parents=True, exist_ok=True)
    (root_dir / "g4-tracker.json").write_text(
        json.dumps({"schema_version": 1, "task_id": "ROOT-G5BT", "in_flight": ["x"]}),
        encoding="utf-8",
    )
    v_path = tmp_path / "v_g5bt.json"
    r_path = tmp_path / "r_g5bt.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")
    out_bt = tmp_path / "out_g5bt"
    rc_bt = receipt_mod.main(
        [
            "--task-id",
            "ROOT-G5BT",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_bt),
        ]
    )
    assert rc_bt == 2
    assert json.loads((out_bt / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == (
        "BLOCKED"
    )


def test_g5_receipt_blocks_combined_legacy_plus_fs_sha_and_wrong_typed_ledger_maps(
    tmp_path: Path,
) -> None:
    """G5 enforces counter-only + FS SHA sum and rejects wrong-typed ledger.json maps."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand_sha = "f" * 40
    base_sha = "0" * 40
    repo = tmp_path / "repo_g5_sha_mix"
    repo.mkdir()
    trk_path = task_runner.default_g4_tracker_path("T-G5-SHAMIX", repo_root=repo)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-G5-SHAMIX")
    trk["completed_rounds"] = 1
    trk["sha_invocations"][cand_sha] = 1
    task_runner.save_g4_tracker(trk_path, trk)

    for idx in (1, 2):
        att = repo / "harness" / "runs" / "T-G5-SHAMIX" / "attempts" / f"r{idx}-{cand_sha[:12]}"
        att.mkdir(parents=True, exist_ok=True)
        (att / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": cand_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "PASSED" if idx == 2 else "BLOCKED_INFRA",
                    "blocking_open_count": 0,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )

    v_path = tmp_path / "v_mix.json"
    r_path = tmp_path / "r_mix.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")
    out_mix = tmp_path / "out_g5_mix"
    rc_mix = receipt_mod.main(
        [
            "--task-id",
            "T-G5-SHAMIX",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_mix),
        ]
    )
    assert rc_mix == 2
    rec_mix = json.loads((out_mix / "receipt.json").read_text(encoding="utf-8"))
    assert rec_mix["conclusion"] == "BLOCKED"
    assert any(
        "union=3" in b and "max_g4_invocations_per_candidate_sha" in b
        for b in rec_mix["blockers"]
    )

    # Wrong-typed ledger map fails closed in receipt CLI too.
    for idx, bad_field in enumerate(
        (
            {"active_g4_reservations": ["live"]},
            {"g4_invocations_by_sha": []},
        ),
        start=1,
    ):
        task_id = f"T-G5-BADMAP-{idx}"
        led_path = repo / "harness" / "runs" / task_id / "ledger.json"
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=task_id, base_sha=base_sha, budget_usd=6.0
        )
        led["state"] = "READY_FOR_ACCEPTANCE"
        led["candidate_sha"] = cand_sha
        task_runner.save_ledger(led_path, led)
        raw = json.loads(led_path.read_text(encoding="utf-8"))
        raw.update(bad_field)
        led_path.write_text(json.dumps(raw), encoding="utf-8")

        out_bad = tmp_path / f"out_badmap_{idx}"
        rc_bad = receipt_mod.main(
            [
                "--task-id",
                task_id,
                "--phase",
                "1",
                "--base-sha",
                base_sha,
                "--candidate-sha",
                cand_sha,
                "--verifier-json",
                str(v_path),
                "--review-json",
                str(r_path),
                "--ledger",
                str(led_path),
                "--repo-root",
                str(repo),
                "--out-dir",
                str(out_bad),
            ]
        )
        assert rc_bad == 2
        rec_bad = json.loads((out_bad / "receipt.json").read_text(encoding="utf-8"))
        assert rec_bad["conclusion"] == "BLOCKED"
        assert any("Invalid ledger.json" in b for b in rec_bad["blockers"])


def test_g5_receipt_blocks_malformed_breaker_caps_and_missing_spent(tmp_path: Path) -> None:
    """G5 rejects malformed circuit_breakers cap values or missing spent_api_equiv_usd."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand_sha = "e" * 40
    base_sha = "a" * 40
    repo = tmp_path / "repo_g5_bad_cb"
    repo.mkdir()
    v_path = tmp_path / "v_cb.json"
    r_path = tmp_path / "r_cb.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")

    for idx, mutate_kind in enumerate(("str_cap", "bool_cap", "zero_cap", "drop_spent"), start=1):
        tid = f"T-G5-BADCB-{idx}"
        led_path = repo / "harness" / "runs" / tid / "ledger.json"
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=tid, base_sha=base_sha, budget_usd=6.0
        )
        led["state"] = "READY_FOR_ACCEPTANCE"
        led["candidate_sha"] = cand_sha
        task_runner.save_ledger(led_path, led)
        raw = json.loads(led_path.read_text(encoding="utf-8"))
        if mutate_kind == "str_cap":
            raw["circuit_breakers"]["max_g4_rounds_per_root_task"] = "100"
        elif mutate_kind == "bool_cap":
            raw["circuit_breakers"]["max_g4_rounds_per_root_task"] = True
        elif mutate_kind == "zero_cap":
            raw["circuit_breakers"]["max_g4_rounds_per_root_task"] = 0
        else:
            raw.pop("spent_api_equiv_usd", None)
        led_path.write_text(json.dumps(raw), encoding="utf-8")

        out_dir = tmp_path / f"out_cb_{idx}"
        rc = receipt_mod.main(
            [
                "--task-id",
                tid,
                "--phase",
                "1",
                "--base-sha",
                base_sha,
                "--candidate-sha",
                cand_sha,
                "--verifier-json",
                str(v_path),
                "--review-json",
                str(r_path),
                "--ledger",
                str(led_path),
                "--repo-root",
                str(repo),
                "--out-dir",
                str(out_dir),
            ]
        )
        assert rc == 2
        rec = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
        assert rec["conclusion"] == "BLOCKED"
        assert any("Invalid ledger.json" in b for b in rec["blockers"])


def test_g5_receipt_refuses_publish_when_ledger_save_raises_and_retries_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PermissionError on G5 ledger persistence leaves no receipt.json so retry succeeds."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand_sha = "1" * 40
    base_sha = "0" * 40
    repo = tmp_path / "repo_g5_atomic"
    repo.mkdir()
    led_path = repo / "harness" / "runs" / "T-G5-ATOMIC" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        led_path, root_task_id="T-G5-ATOMIC", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "READY_FOR_ACCEPTANCE"
    led["candidate_sha"] = cand_sha
    led["g4_rounds_total"] = 1
    led["g4_rounds_in_packet"] = 1
    led["g4_invocations_by_sha"][cand_sha] = 1
    task_runner.save_ledger(led_path, led)

    v_path = tmp_path / "v_atom.json"
    r_path = tmp_path / "r_atom.json"
    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")
    out_dir = tmp_path / "out_g5_atomic"

    orig_save = task_runner.save_ledger
    fail_once = {"armed": True}

    def _flaky_save(path: Path, payload: dict) -> None:
        if fail_once["armed"] and path.resolve() == led_path.resolve():
            fail_once["armed"] = False
            raise PermissionError("simulated locked ledger.json")
        orig_save(path, payload)

    monkeypatch.setattr(task_runner, "save_ledger", _flaky_save)

    argv = [
        "--task-id",
        "T-G5-ATOMIC",
        "--phase",
        "1",
        "--base-sha",
        base_sha,
        "--candidate-sha",
        cand_sha,
        "--verifier-json",
        str(v_path),
        "--review-json",
        str(r_path),
        "--ledger",
        str(led_path),
        "--repo-root",
        str(repo),
        "--out-dir",
        str(out_dir),
    ]
    rc_err = receipt_mod.main(argv)
    assert rc_err == 2
    assert not (out_dir / "receipt.json").exists()
    assert not (out_dir / "receipt.md").exists()
    assert json.loads(led_path.read_text(encoding="utf-8"))["state"] == "READY_FOR_ACCEPTANCE"

    # Also verify receipt.md write failure rolls back BOTH receipt.json and ledger.json.
    monkeypatch.setattr(
        receipt_mod,
        "render_receipt_markdown",
        lambda _rec: (_ for _ in ()).throw(OSError("simulated disk full on receipt.md")),
    )
    rc_md_err = receipt_mod.main(argv)
    assert rc_md_err == 2
    assert not (out_dir / "receipt.json").exists()
    assert not (out_dir / "receipt.md").exists()
    assert json.loads(led_path.read_text(encoding="utf-8"))["state"] == "READY_FOR_ACCEPTANCE"
    monkeypatch.undo()

    rc_retry = receipt_mod.main(argv)
    assert rc_retry == 0
    rec_ok = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert rec_ok["conclusion"] == "VERIFIED"
    assert json.loads(led_path.read_text(encoding="utf-8"))["state"] == "VERIFIED"


def test_fixed_disposition_resolves_historical_finding_via_autodiscovery_and_cli(
    tmp_path: Path,
) -> None:
    """H3: FIXED resolves a finding raised in a valid 2-pass review on sha1 and absent on sha2."""
    import hashlib

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40

    prior_finding = {
        "id": "P1-01",
        "severity": "high",
        "blocking": True,
        "category": "correctness",
        "file": "backend/app/api.py",
        "title": "Missing bounds check",
        "evidence": "backend/app/api.py:12",
        "source_ids": ["P1-01"],
    }
    prior_review = _review(sha1, findings=[prior_finding])
    current_review = _review(sha2, findings=[])
    dispositions = {
        "dispositions": [
            {
                "id": "P1-01",
                "status": "FIXED",
                "raised_on_sha": sha1,
                "verified_on_sha": sha2,
            }
        ]
    }

    # 1. Auto-discovered from <repo_root>/harness/runs/<task_id>/attempts/*/consolidated-review.json
    repo_auto = tmp_path / "repo_auto"
    att_dir = repo_auto / "harness" / "runs" / "H3-AUTO" / "attempts" / f"att1-{sha1[:12]}"
    att_dir.mkdir(parents=True, exist_ok=True)
    (att_dir / "consolidated-review.json").write_text(json.dumps(prior_review), encoding="utf-8")

    res_auto = evaluate_receipt(
        task_id="H3-AUTO",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=current_review,
        dispositions=dispositions,
        repo_root=repo_auto,
    )
    assert res_auto["conclusion"] == "VERIFIED"
    assert res_auto["review_summary"]["resolved_blocking"] == [
        {
            "id": "P1-01",
            "status": "FIXED",
            "raised_on_sha": sha1,
            "verified_on_sha": sha2,
        }
    ]

    # 2. Auto-discovered via bound root/sibling attempt dir when ledger_data / expected_root_task_id is set
    repo_root_bound = tmp_path / "repo_root_bound"
    root_att = repo_root_bound / "harness" / "runs" / "H3-ROOT" / "attempts" / f"att1-{sha1[:12]}"
    root_att.mkdir(parents=True, exist_ok=True)
    (root_att / "consolidated-review.json").write_text(json.dumps(prior_review), encoding="utf-8")
    led_path = repo_root_bound / "harness" / "runs" / "H3-ROOT" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        led_path, root_task_id="H3-ROOT", task_id="H3-CHILD", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "READY_FOR_ACCEPTANCE"
    led["candidate_sha"] = sha2
    led["g4_rounds_total"] = 2
    led["g4_invocations_by_sha"][sha2] = 1
    task_runner.save_ledger(led_path, led)

    res_bound = evaluate_receipt(
        task_id="H3-CHILD",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=current_review,
        dispositions=dispositions,
        repo_root=repo_root_bound,
        ledger_data=led,
        expected_root_task_id="H3-ROOT",
    )
    assert res_bound["conclusion"] == "VERIFIED"
    assert len(res_bound["review_summary"]["resolved_blocking"]) == 1

    # 3. CLI --prior-review-json hashes deterministically and resolves FIXED
    v_path = tmp_path / "v_cli.json"
    r_path = tmp_path / "r_cli.json"
    pr_path = tmp_path / "prior_cli.json"
    d_path = tmp_path / "disp_cli.json"
    v_path.write_text(json.dumps(_verifier(sha2, phase=3)), encoding="utf-8")
    r_path.write_text(json.dumps(current_review), encoding="utf-8")
    pr_path.write_text(json.dumps(prior_review), encoding="utf-8")
    d_path.write_text(json.dumps(dispositions), encoding="utf-8")
    expected_prior_hash = hashlib.sha256(pr_path.read_bytes()).hexdigest()

    out_cli = tmp_path / "out_cli_fixed"
    rc_cli = receipt_mod.main(
        [
            "--task-id",
            "H3-CLI",
            "--phase",
            "3",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            sha2,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--dispositions-json",
            str(d_path),
            "--prior-review-json",
            str(pr_path),
            "--repo-root",
            str(tmp_path / "empty_repo"),
            "--out-dir",
            str(out_cli),
        ]
    )
    assert rc_cli == 0
    rec_cli = json.loads((out_cli / "receipt.json").read_text(encoding="utf-8"))
    assert rec_cli["conclusion"] == "VERIFIED"
    assert rec_cli["artifact_hashes"]["prior_review_json_sha256"] == [expected_prior_hash]
    assert rec_cli["review_summary"]["resolved_blocking"] == [
        {
            "id": "P1-01",
            "status": "FIXED",
            "raised_on_sha": sha1,
            "verified_on_sha": sha2,
        }
    ]


def test_fixed_disposition_resolves_via_explicit_prior_reviews_param() -> None:
    """H3: evaluate_receipt accepts prior_reviews=[...] and resolves historical FIXED."""
    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40
    prior_finding = {
        "id": "P1-01",
        "severity": "medium",
        "blocking": True,
        "category": "persistence",
        "file": "harness/scripts/receipt.py",
        "title": "Unreachable FIXED branch",
        "evidence": "harness/scripts/receipt.py:500",
    }
    res = evaluate_receipt(
        task_id="H3-PARAM",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-01",
                    "status": "FIXED",
                    "raised_on_sha": sha1,
                    "verified_on_sha": sha2,
                }
            ]
        },
        prior_reviews=[_review(sha1, findings=[prior_finding])],
    )
    assert res["conclusion"] == "VERIFIED"
    assert res["review_summary"]["resolved_blocking"] == [
        {
            "id": "P1-01",
            "status": "FIXED",
            "raised_on_sha": sha1,
            "verified_on_sha": sha2,
        }
    ]


def test_fixed_disposition_rejects_finding_still_present_or_renamed_on_candidate(
    tmp_path: Path,
) -> None:
    """H3 negative controls: still-present or renamed defect on candidate_sha must FAIL."""
    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40

    prior_finding = {
        "id": "P1-01",
        "severity": "high",
        "blocking": True,
        "category": "Correctness",
        "file": "backend/app/api.py",
        "title": "Missing   bounds check",
        "evidence": "backend/app/api.py:12",
    }
    repo = tmp_path / "repo_rename"
    att = repo / "harness" / "runs" / "H3-NEG" / "attempts" / f"att1-{sha1[:12]}"
    att.mkdir(parents=True, exist_ok=True)
    (att / "consolidated-review.json").write_text(
        json.dumps(_review(sha1, findings=[prior_finding])),
        encoding="utf-8",
    )

    disp_fixed = {
        "dispositions": [
            {
                "id": "P1-01",
                "status": "FIXED",
                "raised_on_sha": sha1,
                "verified_on_sha": sha2,
            }
        ]
    }

    # 1. Finding still present in sha2's consolidated_findings marked FIXED -> FAILED
    still_present = evaluate_receipt(
        task_id="H3-NEG",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[prior_finding]),
        dispositions=disp_fixed,
        repo_root=repo,
    )
    assert still_present["conclusion"] == "FAILED"
    assert any("P1-01" in msg and "FIXED" in msg for msg in still_present["failures"])

    # 2. Defect renamed to P1-02 on sha2 with normalized identical (file, category, title) -> FAILED
    renamed_finding = {
        "id": "P1-02",
        "severity": "high",
        "blocking": True,
        "category": "correctness",
        "file": "backend\\app\\api.py",
        "title": "missing bounds check",
        "evidence": "backend/app/api.py:12",
    }
    renamed_res = evaluate_receipt(
        task_id="H3-NEG",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[renamed_finding]),
        dispositions=disp_fixed,
        repo_root=repo,
    )
    assert renamed_res["conclusion"] == "FAILED"
    assert any("P1-01" in msg for msg in renamed_res["failures"])


def test_fixed_disposition_rejects_invalid_shas_prior_reviews_and_unknown_ids(
    tmp_path: Path,
) -> None:
    """H3 negative controls: invalid SHAs, missing/1-pass prior review, or unknown IDs fail closed."""
    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40
    sha3 = "c" * 40

    prior_finding = {
        "id": "P1-01",
        "severity": "high",
        "blocking": True,
        "category": "correctness",
        "file": "mod.py",
        "title": "Real issue",
        "evidence": "mod.py:1",
    }

    bad_cases = [
        (
            "raised_eq_cand",
            {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha2, "verified_on_sha": sha2},
            [_review(sha2, findings=[prior_finding])],
        ),
        (
            "missing_raised_sha",
            {"id": "P1-01", "status": "FIXED", "verified_on_sha": sha2},
            None,
        ),
        (
            "non_hex_raised_sha",
            {"id": "P1-01", "status": "FIXED", "raised_on_sha": "Z" * 40, "verified_on_sha": sha2},
            None,
        ),
        (
            "verified_neq_cand",
            {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha3},
            [_review(sha1, findings=[prior_finding])],
        ),
        (
            "missing_prior_review",
            {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha2},
            None,
        ),
        (
            "single_pass_prior_review",
            {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha2},
            [_review(sha1, passes=1, findings=[prior_finding])],
        ),
        (
            "unknown_finding_id",
            {"id": "P1-999", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha2},
            [_review(sha1, findings=[prior_finding])],
        ),
    ]

    for label, disp_item, prior_list in bad_cases:
        repo = tmp_path / f"repo_{label}"
        if prior_list is not None:
            for idx, pr in enumerate(prior_list):
                att = repo / "harness" / "runs" / f"H3-{label}" / "attempts" / f"att{idx}"
                att.mkdir(parents=True, exist_ok=True)
                (att / "consolidated-review.json").write_text(json.dumps(pr), encoding="utf-8")

        res = evaluate_receipt(
            task_id=f"H3-{label}",
            phase=3,
            base_sha=base_sha,
            candidate_sha=sha2,
            verifier_data=_verifier(sha2, phase=3),
            review_data=_review(sha2, findings=[]),
            dispositions={"dispositions": [disp_item]},
            repo_root=repo,
        )
        assert res["conclusion"] == "FAILED", f"{label} unexpectedly returned {res['conclusion']}"


def test_fixed_disposition_ledger_guard_blocks_active_peer_g1_on_passed_review(
    tmp_path: Path,
) -> None:
    """H3 ledger guard: historical FIXED cannot bypass READY_FOR_ACCEPTANCE when sha2 PASSED."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40
    prior_finding = {
        "id": "P1-01",
        "severity": "high",
        "blocking": True,
        "category": "correctness",
        "file": "mod.py",
        "title": "Old issue",
        "evidence": "mod.py:1",
    }

    repo = tmp_path / "repo_ledger_guard"
    att = repo / "harness" / "runs" / "H3-GUARD" / "attempts" / f"att1-{sha1[:12]}"
    att.mkdir(parents=True, exist_ok=True)
    (att / "consolidated-review.json").write_text(
        json.dumps(_review(sha1, findings=[prior_finding])),
        encoding="utf-8",
    )
    led_path = repo / "harness" / "runs" / "H3-GUARD" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        led_path, root_task_id="H3-GUARD", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "ACTIVE_PEER_G1"
    led["last_g4_candidate_sha"] = sha2
    led["g4_rounds_total"] = 1
    led["g4_invocations_by_sha"][sha2] = 1
    task_runner.save_ledger(led_path, led)

    v_path = tmp_path / "v_guard.json"
    r_path = tmp_path / "r_guard.json"
    d_path = tmp_path / "d_guard.json"
    v_path.write_text(json.dumps(_verifier(sha2, phase=3)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(sha2, findings=[])), encoding="utf-8")
    d_path.write_text(
        json.dumps(
            {
                "dispositions": [
                    {
                        "id": "P1-01",
                        "status": "FIXED",
                        "raised_on_sha": sha1,
                        "verified_on_sha": sha2,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    out_dir = tmp_path / "out_guard"
    rc = receipt_mod.main(
        [
            "--task-id",
            "H3-GUARD",
            "--phase",
            "3",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            sha2,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--dispositions-json",
            str(d_path),
            "--ledger",
            str(led_path),
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 2
    rec = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert rec["conclusion"] == "BLOCKED"
    assert json.loads(led_path.read_text(encoding="utf-8"))["state"] == "ACTIVE_PEER_G1"


def test_fixed_disposition_rejects_malformed_stale_and_unknown_dispositions(
    tmp_path: Path,
) -> None:
    """H3 negative controls: malformed structure, stale REFUTED, unknown status, and candidate_sha mismatch fail closed."""
    base_sha = "0" * 40
    sha1 = "a" * 40
    sha2 = "b" * 40
    sha3 = "c" * 40

    # 1. Malformed dispositions payloads
    for idx, bad_disp in enumerate(
        (
            {"dispositions": "not-a-list"},
            {"dispositions": ["not-a-dict"]},
            {"dispositions": [{"id": "", "status": "FIXED"}]},
            {
                "dispositions": [
                    {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha2},
                    {"id": "P1-01", "status": "FIXED", "raised_on_sha": sha1, "verified_on_sha": sha2},
                ]
            },
        )
    ):
        res_bad = evaluate_receipt(
            task_id=f"H3-MAL-{idx}",
            phase=3,
            base_sha=base_sha,
            candidate_sha=sha2,
            verifier_data=_verifier(sha2, phase=3),
            review_data=_review(sha2, findings=[]),
            dispositions=bad_disp,
            repo_root=tmp_path,
        )
        assert res_bad["conclusion"] != "VERIFIED"

    # 2. Stale REFUTED_WITH_EVIDENCE (not in blocking or advisory) -> FAILED
    stale_refuted = evaluate_receipt(
        task_id="H3-STALE-REF",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-GONE",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Not in sha2 review",
                    "evidence_ref": "mod.py:1",
                }
            ]
        },
        repo_root=tmp_path,
    )
    assert stale_refuted["conclusion"] == "FAILED"

    # 3. Unknown disposition status on unmatched item -> FAILED
    unknown_status = evaluate_receipt(
        task_id="H3-UNK-STATUS",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[]),
        dispositions={"dispositions": [{"id": "P1-01", "status": "WONTFIX"}]},
        repo_root=tmp_path,
    )
    assert unknown_status["conclusion"] == "FAILED"

    # 4. Unmatched FIXED with candidate_sha mismatch -> FAILED
    cand_mismatch = evaluate_receipt(
        task_id="H3-CAND-MISMATCH",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=_review(sha2, findings=[]),
        dispositions={
            "dispositions": [
                {
                    "id": "P1-01",
                    "status": "FIXED",
                    "candidate_sha": sha3,
                    "raised_on_sha": sha1,
                    "verified_on_sha": sha2,
                }
            ]
        },
        repo_root=tmp_path,
    )
    assert cand_mismatch["conclusion"] == "FAILED"

    # 5. Advisory finding in sha2 with REFUTED_WITH_EVIDENCE does not falsely fail as stale
    adv_finding = {"id": "ADV-01", "severity": "low", "blocking": False, "title": "Style nit", "evidence": "mod.py:1"}
    adv_review = _review(sha2, findings=[adv_finding])
    adv_review["review_gate_status"] = "PASSED"
    adv_res = evaluate_receipt(
        task_id="H3-ADV-OK",
        phase=3,
        base_sha=base_sha,
        candidate_sha=sha2,
        verifier_data=_verifier(sha2, phase=3),
        review_data=adv_review,
        dispositions={
            "dispositions": [
                {
                    "id": "ADV-01",
                    "status": "REFUTED_WITH_EVIDENCE",
                    "rationale": "Intentional style",
                }
            ]
        },
        repo_root=tmp_path,
    )
    assert adv_res["conclusion"] == "VERIFIED"


def test_h7_frontend_receipt_blocks_missing_frontend_test_phase3() -> None:
    """H7: Phase >= 3 receipt evaluation must BLOCK when frontend_test step is absent."""
    base = "1" * 40
    cand = "2" * 40
    verifier = _verifier(cand, phase=3)
    verifier["steps"] = [s for s in verifier["steps"] if s["name"] != "frontend_test"]

    res = evaluate_receipt(
        task_id="H7-FE-TEST-MISSING",
        phase=3,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=verifier,
        review_data=_review(cand),
    )
    assert res["conclusion"] == "BLOCKED"
    assert any("frontend_test" in blocker for blocker in res["blockers"])


def _setup_frozen_cleanup_fixture(
    tmp_path: Path,
    *,
    task_id: str = "H8-CLEAN",
    with_ledger: bool = True,
    verifier_status: str = "VERIFIED",
) -> dict[str, Path | str]:
    import os
    import stat

    from harness.scripts import task_runner

    base = "1" * 40
    cand = "2" * 40
    repo = tmp_path / "repo"
    run_dir = repo / "harness" / "runs" / task_id
    att_dir = run_dir / "attempts" / f"a1-{cand[:12]}"
    att_frozen = att_dir / "frozen"
    att_src = att_frozen / "topstep-chart-app"
    run_frozen = run_dir / "frozen"
    run_src = run_frozen / "topstep-chart-app"
    run_guard = run_frozen / "_site_guard"

    for d in (att_src, run_src, run_guard, att_dir / "prompts"):
        d.mkdir(parents=True, exist_ok=True)

    ro_src_file = att_src / "README.md"
    ro_src_file.write_text("frozen source\n", encoding="utf-8")
    os.chmod(ro_src_file, stat.S_IREAD)
    (run_src / "README.md").write_text("verifier frozen\n", encoding="utf-8")
    (run_guard / "sitecustomize.py").write_text("# guard\n", encoding="utf-8")

    patch_file = att_frozen / "candidate.patch"
    patch_file.write_text("diff --git a/x b/x\n", encoding="utf-8")
    prompt_file = att_dir / "prompts" / "pass1.txt"
    prompt_file.write_text("pass1 prompt\n", encoding="utf-8")
    log_file = att_dir / "pass1.stderr.log"
    log_file.write_text("stderr ok\n", encoding="utf-8")

    v_path = run_dir / "verifier.json"
    v_path.write_text(json.dumps(_verifier(cand, status=verifier_status, phase=1)), encoding="utf-8")
    r_path = att_dir / "consolidated-review.json"
    r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")
    (run_dir / "packet.md").write_text(f"- **Root Task ID**: `{task_id}`\n", encoding="utf-8")
    (run_dir / "readiness.json").write_text(json.dumps({"task_id": task_id}), encoding="utf-8")

    led_path = run_dir / "ledger.json"
    if with_ledger:
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=task_id, base_sha=base, budget_usd=6.0
        )
        led["state"] = "READY_FOR_ACCEPTANCE"
        led["candidate_sha"] = cand
        led["g4_rounds_total"] = 1
        led["g4_rounds_in_packet"] = 1
        led["g4_invocations_by_sha"][cand] = 1
        task_runner.save_ledger(led_path, led)

    trk_path = run_dir / "g4-tracker.json"
    trk = task_runner.load_g4_tracker(trk_path, task_id=task_id)
    trk["completed_attempts"][att_dir.name] = {
        "attempt_dir": str(att_dir),
        "candidate_sha": cand,
        "status": "PASSED",
    }
    task_runner.save_g4_tracker(trk_path, trk)

    other_run_src = repo / "harness" / "runs" / "UNRELATED-TASK" / "frozen" / "topstep-chart-app"
    other_run_src.mkdir(parents=True, exist_ok=True)
    (other_run_src / "keep.txt").write_text("unrelated\n", encoding="utf-8")

    return {
        "base": base,
        "cand": cand,
        "repo": repo,
        "run_dir": run_dir,
        "att_dir": att_dir,
        "att_src": att_src,
        "run_src": run_src,
        "run_guard": run_guard,
        "patch_file": patch_file,
        "prompt_file": prompt_file,
        "log_file": log_file,
        "v_path": v_path,
        "r_path": r_path,
        "led_path": led_path,
        "trk_path": trk_path,
        "other_run_src": other_run_src,
    }


def test_post_verified_receipt_cleans_frozen_trees_and_preserves_audit_artifacts(
    tmp_path: Path,
) -> None:
    """Positive: VERIFIED receipt deletes frozen working trees, writes frozen-cleanup.json, keeps audit files."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8-POS")
    out_dir = Path(fx["att_dir"])
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8-POS",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--ledger",
            str(fx["led_path"]),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    assert not Path(fx["att_src"]).exists()
    assert not Path(fx["run_src"]).exists()
    assert not Path(fx["run_guard"]).exists()

    cleanup_report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert cleanup_report["status"] == "CLEANED"
    assert cleanup_report["deleted_count"] == 3
    assert cleanup_report["error_count"] == 0

    for preserved in (
        Path(fx["patch_file"]),
        Path(fx["prompt_file"]),
        Path(fx["log_file"]),
        Path(fx["r_path"]),
        Path(fx["v_path"]),
        out_dir / "receipt.json",
        out_dir / "receipt.md",
        Path(fx["led_path"]),
        Path(fx["run_dir"]) / "packet.md",
        Path(fx["run_dir"]) / "readiness.json",
        Path(fx["other_run_src"]) / "keep.txt",
    ):
        assert preserved.is_file(), f"Expected preserved artifact missing: {preserved}"


def test_non_verified_receipt_does_not_delete_frozen_trees(tmp_path: Path) -> None:
    """Negative 1: FAILED/BLOCKED receipt must leave all frozen working trees intact."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(
        tmp_path, task_id="H8-FAIL", with_ledger=False, verifier_status="FAILED"
    )
    out_dir = Path(fx["att_dir"])
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8-FAIL",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 1
    assert Path(fx["att_src"]).is_dir()
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["run_guard"]).is_dir()
    assert not (out_dir / "frozen-cleanup.json").exists()


def _publish_verified_frozen_fixture(
    fx: dict[str, Path | str],
    *,
    task_id: str,
    with_receipt_json: bool = True,
    with_receipt_md: bool = True,
    with_g5_verified_event: bool = True,
    ledger_state: str = "VERIFIED",
) -> Path:
    """Publish durable receipt.json, receipt.md, and ledger state for direct cleanup tests."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    cand = str(fx["cand"])
    out_dir = Path(fx["att_dir"])
    led_path = Path(fx["led_path"])

    if led_path.is_file():
        led = task_runner.load_ledger(led_path)
        led["state"] = ledger_state
        led["candidate_sha"] = cand
        if with_g5_verified_event:
            task_runner._append_event(led, "G5_VERIFIED", {"candidate_sha": cand})
        task_runner.save_ledger(led_path, led)

    receipt_payload = {
        "schema_version": 1,
        "task_id": task_id,
        "phase": 1,
        "base_sha": str(fx["base"]),
        "candidate_sha": cand,
        "generated_at_utc": "2026-11-28T00:00:00+00:00",
        "is_bugfix": False,
        "behavior_summary": "Frozen cleanup verification fixture.",
        "gates": {
            "red_to_green": "NOT_APPLICABLE",
            "verifier": "PASSED",
            "review": "PASSED",
        },
        "red_to_green_detail": "",
        "commands_summary": ["pytest -q"],
        "review_summary": {
            "review_backend": "codex",
            "review_model": "gpt-6.2-sol",
            "passes_completed": 2,
            "unresolved_blocking": [],
        },
        "debate_summary": {},
        "artifact_hashes": {},
        "failures": [],
        "blockers": [],
        "conclusion": "VERIFIED",
    }
    if with_receipt_json:
        (out_dir / "receipt.json").write_text(
            json.dumps(receipt_payload, indent=2) + "\n", encoding="utf-8"
        )
    if with_receipt_md:
        (out_dir / "receipt.md").write_text(
            receipt_mod.render_receipt_markdown(receipt_payload), encoding="utf-8"
        )
    return out_dir


def test_cleanup_skips_when_active_reservation_or_orphan_lock_exists(
    tmp_path: Path,
) -> None:
    """Negative 2: Active reservation in ledger/tracker or orphan .review-attempt.lock skips deletion."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    # Case A: active reservation in ledger/tracker
    fx_res = _setup_frozen_cleanup_fixture(tmp_path / "case_res", task_id="H8-RES")
    out_res = _publish_verified_frozen_fixture(fx_res, task_id="H8-RES")
    led = task_runner.load_ledger(Path(fx_res["led_path"]))
    led["active_g4_reservations"] = {"res-1": {"candidate_sha": str(fx_res["cand"])}}
    task_runner.save_ledger(Path(fx_res["led_path"]), led)

    res_report = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_res["repo"]),
        task_id="H8-RES",
        out_dir=out_res,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-RES", "candidate_sha": str(fx_res["cand"])},
        verifier_path=Path(fx_res["v_path"]),
        review_path=Path(fx_res["r_path"]),
        ledger_path=Path(fx_res["led_path"]),
        tracker_path=Path(fx_res["trk_path"]),
    )
    assert res_report["status"] == "SKIPPED"
    assert "active_g4_reservations" in res_report["reason"]
    assert json.loads((out_res / "frozen-cleanup.json").read_text(encoding="utf-8"))["status"] == "SKIPPED"
    assert Path(fx_res["att_src"]).is_dir()
    assert Path(fx_res["run_src"]).is_dir()

    # Case B: unresolved orphan .review-attempt.lock
    fx_lock = _setup_frozen_cleanup_fixture(tmp_path / "case_lock", task_id="H8-LOCK")
    out_lock = _publish_verified_frozen_fixture(fx_lock, task_id="H8-LOCK")
    orphan_att = Path(fx_lock["run_dir"]) / "attempts" / "a2-orphan"
    orphan_att.mkdir(parents=True, exist_ok=True)
    (orphan_att / ".review-attempt.lock").write_text(json.dumps({"pid": 999999}), encoding="utf-8")

    lock_report = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_lock["repo"]),
        task_id="H8-LOCK",
        out_dir=out_lock,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-LOCK", "candidate_sha": str(fx_lock["cand"])},
        verifier_path=Path(fx_lock["v_path"]),
        review_path=Path(fx_lock["r_path"]),
        ledger_path=Path(fx_lock["led_path"]),
        tracker_path=Path(fx_lock["trk_path"]),
    )
    assert lock_report["status"] == "SKIPPED"
    assert ".review-attempt.lock" in lock_report["reason"]
    assert Path(fx_lock["att_src"]).is_dir()
    assert Path(fx_lock["run_src"]).is_dir()


def test_cleanup_refuses_symlink_or_junction_escaping_runs_root(tmp_path: Path) -> None:
    """Negative 3: Path-escape link pointing outside harness/runs/ must fail closed (REFUSED)."""
    import os

    from harness.scripts import receipt as receipt_mod

    external_secret = tmp_path / "outside_secret"
    external_secret.mkdir()
    secret_file = external_secret / "keep.txt"
    secret_file.write_text("DO_NOT_DELETE\n", encoding="utf-8")

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8-ESC")
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8-ESC")

    # Replace <run_dir>/frozen/topstep-chart-app with a link pointing outside harness/runs/
    run_src = Path(fx["run_src"])
    receipt_mod.cleanup_readonly_tree(run_src)
    if os.name == "nt":
        proc = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(run_src), str(external_secret)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"mklink /J failed: {proc.stderr or proc.stdout}"
    else:
        os.symlink(str(external_secret), str(run_src), target_is_directory=True)

    report = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx["repo"]),
        task_id="H8-ESC",
        out_dir=out_dir,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-ESC", "candidate_sha": str(fx["cand"])},
        verifier_path=Path(fx["v_path"]),
        review_path=Path(fx["r_path"]),
        ledger_path=Path(fx["led_path"]),
        tracker_path=Path(fx["trk_path"]),
    )
    assert report["status"] == "REFUSED"
    refused_entries = [t for t in report["targets"] if t["status"] == "REFUSED"]
    assert len(refused_entries) == 1
    assert Path(refused_entries[0]["path"]) == run_src
    assert external_secret.is_dir()
    assert secret_file.read_text(encoding="utf-8") == "DO_NOT_DELETE\n"


def test_cleanup_oserror_does_not_rollback_verified_and_retry_cli_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Negative 4 + Retry CLI: OSError records ERROR without failing VERIFIED; --cleanup-frozen-only retries cleanly."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8-RETRY")
    out_dir = Path(fx["att_dir"])

    def _boom(_path: Path) -> None:
        raise OSError("simulated file lock")

    monkeypatch.setattr(receipt_mod, "cleanup_readonly_tree", _boom)
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8-RETRY",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--ledger",
            str(fx["led_path"]),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    assert json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == "VERIFIED"
    assert json.loads(Path(fx["led_path"]).read_text(encoding="utf-8"))["state"] == "VERIFIED"
    err_report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert err_report["status"] == "ERROR"
    assert err_report["error_count"] == 3
    assert Path(fx["att_src"]).is_dir()

    monkeypatch.undo()
    retry_rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
        ]
    )
    assert retry_rc == 0
    cleaned_report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert cleaned_report["status"] == "CLEANED"
    assert cleaned_report["deleted_count"] == 3
    assert not Path(fx["att_src"]).exists()
    assert not Path(fx["run_src"]).exists()
    assert not Path(fx["run_guard"]).exists()


def test_cleanup_frozen_only_refuses_non_verified_receipt(tmp_path: Path) -> None:
    """Negative 5: --cleanup-frozen-only must refuse non-VERIFIED receipt and delete nothing."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8-NONVER", with_ledger=False)
    out_dir = Path(fx["att_dir"])
    bad_receipt = out_dir / "receipt.json"
    bad_receipt.write_text(
        json.dumps({"task_id": "H8-NONVER", "conclusion": "FAILED"}),
        encoding="utf-8",
    )

    rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(bad_receipt),
        ]
    )
    assert rc != 0
    assert Path(fx["att_src"]).is_dir()
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["run_guard"]).is_dir()


def _create_dir_link(link_path: Path, target_path: Path) -> None:
    import os

    if os.name == "nt":
        proc = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link_path), str(target_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"mklink /J failed: {proc.stderr or proc.stdout}"
    else:
        os.symlink(str(target_path), str(link_path), target_is_directory=True)


def test_cleanup_refuses_harness_or_runs_junction_even_with_resolved_external_hints(
    tmp_path: Path,
) -> None:
    """P2-001: Junction on harness or harness/runs must be refused even when hints are already resolved."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    for link_level in ("runs", "harness"):
        case_root = tmp_path / f"case_{link_level}"
        repo = case_root / "repo"
        external_base = case_root / "outside_store"
        if link_level == "runs":
            runs_dir = external_base
            (repo / "harness").mkdir(parents=True, exist_ok=True)
            link_path = repo / "harness" / "runs"
        else:
            runs_dir = external_base / "runs"
            repo.mkdir(parents=True, exist_ok=True)
            link_path = repo / "harness"

        task_id = f"H8-JUNC-{link_level.upper()}"
        cand = "2" * 40
        base = "1" * 40
        ext_run = runs_dir / task_id
        ext_att = ext_run / "attempts" / f"a1-{cand[:12]}"
        ext_run_src = ext_run / "frozen" / "topstep-chart-app"
        ext_att_src = ext_att / "frozen" / "topstep-chart-app"
        ext_run_src.mkdir(parents=True, exist_ok=True)
        ext_att_src.mkdir(parents=True, exist_ok=True)

        run_sentinel = ext_run_src / "sentinel.txt"
        att_sentinel = ext_att_src / "sentinel.txt"
        run_sentinel.write_text("KEEP_RUN_SENTINEL\n", encoding="utf-8")
        att_sentinel.write_text("KEEP_ATT_SENTINEL\n", encoding="utf-8")

        v_path = ext_run / "verifier.json"
        r_path = ext_att / "consolidated-review.json"
        v_path.write_text(json.dumps(_verifier(cand, status="VERIFIED", phase=1)), encoding="utf-8")
        r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")

        led_path = ext_run / "ledger.json"
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=task_id, base_sha=base, budget_usd=6.0
        )
        led["state"] = "VERIFIED"
        led["candidate_sha"] = cand
        task_runner._append_event(led, "G5_VERIFIED", {"candidate_sha": cand})
        task_runner.save_ledger(led_path, led)

        trk_path = ext_run / "g4-tracker.json"
        trk = task_runner.load_g4_tracker(trk_path, task_id=task_id)
        task_runner.save_g4_tracker(trk_path, trk)

        receipt_payload = {
            "schema_version": 1,
            "task_id": task_id,
            "phase": 1,
            "base_sha": base,
            "candidate_sha": cand,
            "generated_at_utc": "2026-11-28T00:00:00+00:00",
            "is_bugfix": False,
            "behavior_summary": "Junction escape guard.",
            "gates": {"red_to_green": "NOT_APPLICABLE", "verifier": "PASSED", "review": "PASSED"},
            "red_to_green_detail": "",
            "commands_summary": ["pytest -q"],
            "review_summary": {"review_backend": "codex", "passes_completed": 2, "unresolved_blocking": []},
            "debate_summary": {},
            "artifact_hashes": {},
            "failures": [],
            "blockers": [],
            "conclusion": "VERIFIED",
        }
        (ext_att / "receipt.json").write_text(json.dumps(receipt_payload), encoding="utf-8")
        (ext_att / "receipt.md").write_text(
            receipt_mod.render_receipt_markdown(receipt_payload), encoding="utf-8"
        )

        _create_dir_link(link_path, external_base)

        # Pass ALREADY-RESOLVED external paths directly as hints
        report = receipt_mod.cleanup_verified_frozen_trees(
            repo_root=repo,
            task_id=task_id,
            out_dir=ext_att,
            receipt_data=receipt_payload,
            verifier_path=v_path,
            review_path=r_path,
            ledger_path=led_path,
            tracker_path=trk_path,
        )
        assert report["status"] == "REFUSED"
        assert report["deleted_count"] == 0
        assert report["refused_count"] >= 1
        assert run_sentinel.read_text(encoding="utf-8") == "KEEP_RUN_SENTINEL\n"
        assert att_sentinel.read_text(encoding="utf-8") == "KEEP_ATT_SENTINEL\n"


def test_cleanup_skips_without_durable_receipt_md_or_g5_verified_ledger(
    tmp_path: Path,
) -> None:
    """P1-001/P2-002: Missing/empty receipt.md, missing receipt.json, or unverified/missing ledger skips cleanup."""
    from harness.scripts import receipt as receipt_mod

    # 1. Missing receipt.md (direct + --cleanup-frozen-only)
    fx_nomd = _setup_frozen_cleanup_fixture(tmp_path / "no_md", task_id="H8-NOMD")
    out_nomd = _publish_verified_frozen_fixture(fx_nomd, task_id="H8-NOMD", with_receipt_md=False)
    rep_nomd = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_nomd["repo"]),
        task_id="H8-NOMD",
        out_dir=out_nomd,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-NOMD", "candidate_sha": str(fx_nomd["cand"])},
        verifier_path=Path(fx_nomd["v_path"]),
        review_path=Path(fx_nomd["r_path"]),
        ledger_path=Path(fx_nomd["led_path"]),
        tracker_path=Path(fx_nomd["trk_path"]),
    )
    assert rep_nomd["status"] == "SKIPPED"
    assert Path(fx_nomd["att_src"]).is_dir()
    assert Path(fx_nomd["run_src"]).is_dir()
    rc_nomd = receipt_mod.main(
        ["--cleanup-frozen-only", "--receipt-json", str(out_nomd / "receipt.json")]
    )
    assert rc_nomd == 2
    assert Path(fx_nomd["att_src"]).is_dir()
    assert Path(fx_nomd["run_src"]).is_dir()

    # 2. Empty receipt.md (0 bytes)
    fx_emp = _setup_frozen_cleanup_fixture(tmp_path / "empty_md", task_id="H8-EMPTYMD")
    out_emp = _publish_verified_frozen_fixture(fx_emp, task_id="H8-EMPTYMD", with_receipt_md=False)
    (out_emp / "receipt.md").write_text("", encoding="utf-8")
    rep_emp = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_emp["repo"]),
        task_id="H8-EMPTYMD",
        out_dir=out_emp,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-EMPTYMD", "candidate_sha": str(fx_emp["cand"])},
        verifier_path=Path(fx_emp["v_path"]),
        review_path=Path(fx_emp["r_path"]),
        ledger_path=Path(fx_emp["led_path"]),
        tracker_path=Path(fx_emp["trk_path"]),
    )
    assert rep_emp["status"] == "SKIPPED"
    rc_emp = receipt_mod.main(
        ["--cleanup-frozen-only", "--receipt-json", str(out_emp / "receipt.json")]
    )
    assert rc_emp == 2
    assert Path(fx_emp["att_src"]).is_dir()

    # 3. Missing receipt.json on disk
    fx_nojson = _setup_frozen_cleanup_fixture(tmp_path / "no_json", task_id="H8-NOJSON")
    out_nojson = _publish_verified_frozen_fixture(
        fx_nojson, task_id="H8-NOJSON", with_receipt_json=False
    )
    rep_nojson = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_nojson["repo"]),
        task_id="H8-NOJSON",
        out_dir=out_nojson,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-NOJSON", "candidate_sha": str(fx_nojson["cand"])},
        verifier_path=Path(fx_nojson["v_path"]),
        review_path=Path(fx_nojson["r_path"]),
        ledger_path=Path(fx_nojson["led_path"]),
        tracker_path=Path(fx_nojson["trk_path"]),
    )
    assert rep_nojson["status"] == "SKIPPED"
    assert Path(fx_nojson["att_src"]).is_dir()

    # 4. Missing ledger.json on disk
    fx_noled = _setup_frozen_cleanup_fixture(
        tmp_path / "no_ledger", task_id="H8-NOLED", with_ledger=False
    )
    out_noled = _publish_verified_frozen_fixture(fx_noled, task_id="H8-NOLED")
    rep_noled = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_noled["repo"]),
        task_id="H8-NOLED",
        out_dir=out_noled,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-NOLED", "candidate_sha": str(fx_noled["cand"])},
        verifier_path=Path(fx_noled["v_path"]),
        review_path=Path(fx_noled["r_path"]),
        ledger_path=None,
        tracker_path=Path(fx_noled["trk_path"]),
    )
    assert rep_noled["status"] == "SKIPPED"
    rc_noled = receipt_mod.main(
        ["--cleanup-frozen-only", "--receipt-json", str(out_noled / "receipt.json")]
    )
    assert rc_noled == 2
    assert Path(fx_noled["att_src"]).is_dir()

    # 5. Ledger has state=VERIFIED but lacks G5_VERIFIED event
    fx_noev = _setup_frozen_cleanup_fixture(tmp_path / "no_g5_event", task_id="H8-NOEV")
    out_noev = _publish_verified_frozen_fixture(
        fx_noev, task_id="H8-NOEV", with_g5_verified_event=False
    )
    rep_noev = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_noev["repo"]),
        task_id="H8-NOEV",
        out_dir=out_noev,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-NOEV", "candidate_sha": str(fx_noev["cand"])},
        verifier_path=Path(fx_noev["v_path"]),
        review_path=Path(fx_noev["r_path"]),
        ledger_path=Path(fx_noev["led_path"]),
        tracker_path=Path(fx_noev["trk_path"]),
    )
    assert rep_noev["status"] == "SKIPPED"
    assert "G5_VERIFIED" in rep_noev["reason"]
    rc_noev = receipt_mod.main(
        ["--cleanup-frozen-only", "--receipt-json", str(out_noev / "receipt.json")]
    )
    assert rc_noev == 2
    assert Path(fx_noev["att_src"]).is_dir()

    # 6. Ledger still in READY_FOR_ACCEPTANCE (not VERIFIED)
    fx_notver = _setup_frozen_cleanup_fixture(tmp_path / "not_verified", task_id="H8-RFA")
    out_notver = _publish_verified_frozen_fixture(
        fx_notver,
        task_id="H8-RFA",
        with_g5_verified_event=False,
        ledger_state="READY_FOR_ACCEPTANCE",
    )
    rep_notver = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_notver["repo"]),
        task_id="H8-RFA",
        out_dir=out_notver,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-RFA", "candidate_sha": str(fx_notver["cand"])},
        verifier_path=Path(fx_notver["v_path"]),
        review_path=Path(fx_notver["r_path"]),
        ledger_path=Path(fx_notver["led_path"]),
        tracker_path=Path(fx_notver["trk_path"]),
    )
    assert rep_notver["status"] == "SKIPPED"
    assert Path(fx_notver["att_src"]).is_dir()


def test_cleanup_acquires_tracker_locks_before_ledger_locks_in_dag_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-002: Cleanup must acquire g4-tracker.json lock BEFORE custom a-ledger.json to prevent deadlocks."""
    import shutil
    import threading
    import time
    from contextlib import contextmanager

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8-DAG")
    a_ledger_path = Path(fx["run_dir"]) / "a-ledger.json"
    shutil.move(str(fx["led_path"]), str(a_ledger_path))
    fx["led_path"] = a_ledger_path
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8-DAG")
    trk_path = Path(fx["trk_path"])
    assert a_ledger_path.as_posix() < trk_path.as_posix()

    orig_lock = task_runner._ledger_lock
    helper_holds_tracker = threading.Event()
    cleanup_entering_first_lock = threading.Event()
    helper_done = threading.Event()
    helper_errors: list[BaseException] = []
    cleanup_lock_order: list[Path] = []
    cleanup_tid = threading.get_ident()

    @contextmanager
    def _instrumented_lock(path: Path):
        if threading.get_ident() == cleanup_tid and path.name in {
            "g4-tracker.json",
            "a-ledger.json",
        }:
            cleanup_lock_order.append(path.resolve())
            cleanup_entering_first_lock.set()
        with orig_lock(path):
            yield

    monkeypatch.setattr(task_runner, "_ledger_lock", _instrumented_lock)

    def _helper_dag_worker() -> None:
        try:
            with orig_lock(trk_path):
                helper_holds_tracker.set()
                assert cleanup_entering_first_lock.wait(timeout=5.0)
                time.sleep(0.05)
                with orig_lock(a_ledger_path):
                    pass
            helper_done.set()
        except BaseException as exc:  # pragma: no cover - captured for assertion
            helper_errors.append(exc)

    worker = threading.Thread(target=_helper_dag_worker, daemon=True)
    worker.start()
    assert helper_holds_tracker.wait(timeout=5.0)

    report = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx["repo"]),
        task_id="H8-DAG",
        out_dir=out_dir,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-DAG", "candidate_sha": str(fx["cand"])},
        verifier_path=Path(fx["v_path"]),
        review_path=Path(fx["r_path"]),
        ledger_path=a_ledger_path,
        tracker_path=trk_path,
    )
    worker.join(timeout=5.0)
    assert not worker.is_alive()
    assert not helper_errors
    assert helper_done.is_set()
    assert cleanup_lock_order == [trk_path.resolve(), a_ledger_path.resolve()]
    assert report["status"] == "CLEANED"
    assert report["deleted_count"] == 3


def test_cleanup_records_error_report_when_discovery_or_guard_lock_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-003: PermissionError in discovery and TimeoutError in guard lock record ERROR without failing VERIFIED."""
    from contextlib import contextmanager

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    # Sub-case A: PermissionError inside _discover_frozen_tree_targets (attempts/ iterdir)
    fx_perm = _setup_frozen_cleanup_fixture(tmp_path / "perm", task_id="H8-PERM")
    out_perm = Path(fx_perm["att_dir"])
    attempts_dir = (Path(fx_perm["run_dir"]) / "attempts").resolve()
    orig_iterdir = Path.iterdir
    attempts_iter_calls = {"count": 0}

    def _perm_iterdir(self: Path):
        if self.resolve() == attempts_dir:
            attempts_iter_calls["count"] += 1
            if attempts_iter_calls["count"] >= 2:
                raise PermissionError("simulated permission denied on attempts/")
        return orig_iterdir(self)

    monkeypatch.setattr(Path, "iterdir", _perm_iterdir)
    rc_perm = receipt_mod.main(
        [
            "--task-id",
            "H8-PERM",
            "--phase",
            "1",
            "--base-sha",
            str(fx_perm["base"]),
            "--candidate-sha",
            str(fx_perm["cand"]),
            "--verifier-json",
            str(fx_perm["v_path"]),
            "--review-json",
            str(fx_perm["r_path"]),
            "--ledger",
            str(fx_perm["led_path"]),
            "--repo-root",
            str(fx_perm["repo"]),
            "--out-dir",
            str(out_perm),
        ]
    )
    monkeypatch.undo()

    assert rc_perm == 0
    assert json.loads((out_perm / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == "VERIFIED"
    perm_led = json.loads(Path(fx_perm["led_path"]).read_text(encoding="utf-8"))
    assert perm_led["state"] == "VERIFIED"
    assert any(ev.get("kind") == "G5_VERIFIED" for ev in perm_led.get("events", []))
    assert Path(fx_perm["att_src"]).is_dir()
    assert Path(fx_perm["run_src"]).is_dir()
    perm_cleanup = json.loads((out_perm / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert perm_cleanup["status"] == "ERROR"
    assert perm_cleanup["error_count"] == 1
    assert perm_cleanup["deleted_count"] == 0
    assert "PermissionError" in perm_cleanup["reason"]

    # Sub-case B: TimeoutError during guard lock acquisition
    fx_to = _setup_frozen_cleanup_fixture(tmp_path / "timeout", task_id="H8-TOUT")
    out_to = Path(fx_to["att_dir"])
    orig_lock = task_runner._ledger_lock

    @contextmanager
    def _timeout_after_publish(path: Path):
        if (out_to / "receipt.json").exists() and path.name in {
            "g4-tracker.json",
            "ledger.json",
        }:
            raise TimeoutError("simulated lock timeout during cleanup guard")
        with orig_lock(path):
            yield

    monkeypatch.setattr(task_runner, "_ledger_lock", _timeout_after_publish)
    rc_to = receipt_mod.main(
        [
            "--task-id",
            "H8-TOUT",
            "--phase",
            "1",
            "--base-sha",
            str(fx_to["base"]),
            "--candidate-sha",
            str(fx_to["cand"]),
            "--verifier-json",
            str(fx_to["v_path"]),
            "--review-json",
            str(fx_to["r_path"]),
            "--ledger",
            str(fx_to["led_path"]),
            "--repo-root",
            str(fx_to["repo"]),
            "--out-dir",
            str(out_to),
        ]
    )
    monkeypatch.undo()

    assert rc_to == 0
    assert json.loads((out_to / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == "VERIFIED"
    to_led = json.loads(Path(fx_to["led_path"]).read_text(encoding="utf-8"))
    assert to_led["state"] == "VERIFIED"
    assert any(ev.get("kind") == "G5_VERIFIED" for ev in to_led.get("events", []))
    assert Path(fx_to["att_src"]).is_dir()
    assert Path(fx_to["run_src"]).is_dir()
    to_cleanup = json.loads((out_to / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert to_cleanup["status"] == "ERROR"
    assert to_cleanup["error_count"] == 1
    assert to_cleanup["deleted_count"] == 0
    assert "TimeoutError" in to_cleanup["reason"]


def test_cleanup_refuses_target_containing_out_dir_or_protected_artifacts(
    tmp_path: Path,
) -> None:
    """P2-001: Cleanup must REFUSE any frozen target containing out_dir, receipt.*, or evidence files."""
    from harness.scripts import receipt as receipt_mod

    # Sub-case A: --out-dir inside <run>/frozen/topstep-chart-app/evidence
    fx = _setup_frozen_cleanup_fixture(tmp_path / "out_inside", task_id="H8-PROT-OUT")
    out_dir = Path(fx["run_src"]) / "evidence"
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8-PROT-OUT",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--ledger",
            str(fx["led_path"]),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    assert json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))["conclusion"] == "VERIFIED"
    assert (out_dir / "receipt.md").is_file()
    cleanup_report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert cleanup_report["status"] == "REFUSED"
    assert cleanup_report["refused_count"] == 1
    assert cleanup_report["deleted_count"] == 2
    refused_targets = [t for t in cleanup_report["targets"] if t["status"] == "REFUSED"]
    assert len(refused_targets) == 1
    assert Path(refused_targets[0]["path"]) == Path(fx["run_src"])
    assert "Refused target containing protected receipt/artifact path" in refused_targets[0]["error"]
    assert Path(fx["run_src"]).is_dir()
    assert not Path(fx["att_src"]).exists()
    assert not Path(fx["run_guard"]).exists()

    # Sub-case B: verifier_path inside <run>/frozen/_site_guard/evidence/verifier.json
    fx_art = _setup_frozen_cleanup_fixture(tmp_path / "art_inside", task_id="H8-PROT-ART")
    nested_v = Path(fx_art["run_guard"]) / "evidence" / "verifier.json"
    nested_v.parent.mkdir(parents=True, exist_ok=True)
    nested_v.write_text(Path(fx_art["v_path"]).read_text(encoding="utf-8"), encoding="utf-8")
    out_art = Path(fx_art["att_dir"])
    rc_art = receipt_mod.main(
        [
            "--task-id",
            "H8-PROT-ART",
            "--phase",
            "1",
            "--base-sha",
            str(fx_art["base"]),
            "--candidate-sha",
            str(fx_art["cand"]),
            "--verifier-json",
            str(nested_v),
            "--review-json",
            str(fx_art["r_path"]),
            "--ledger",
            str(fx_art["led_path"]),
            "--repo-root",
            str(fx_art["repo"]),
            "--out-dir",
            str(out_art),
        ]
    )
    assert rc_art == 0
    art_report = json.loads((out_art / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert art_report["status"] == "REFUSED"
    assert art_report["refused_count"] == 1
    assert art_report["deleted_count"] == 2
    assert nested_v.is_file()
    assert Path(fx_art["run_guard"]).is_dir()


def test_receipt_main_flushes_and_fsyncs_before_cleanup_and_rolls_back_on_fsync_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-001 & P2-002: receipt.json and receipt.md must flush+fsync before cleanup, and fsync OSError rolls back."""
    import os

    from harness.scripts import receipt as receipt_mod

    # Sub-case A: Spy on os.fsync ordering relative to cleanup_readonly_tree
    fx_ok = _setup_frozen_cleanup_fixture(tmp_path / "fsync_ok", task_id="H8-FSYNC-OK")
    out_ok = Path(fx_ok["att_dir"])
    events: list[tuple[str, int]] = []
    orig_fsync = os.fsync
    orig_cleanup = receipt_mod.cleanup_readonly_tree

    def _spy_fsync(fd: int) -> None:
        if (
            (out_ok / "receipt.json").exists()
            and not (out_ok / "receipt.md").exists()
            and not (out_ok / "frozen-cleanup.json").exists()
        ):
            size = (out_ok / "receipt.json").stat().st_size
            assert size > 0
            events.append(("fsync_receipt_json", size))
        elif (
            (out_ok / "receipt.md").exists()
            and not (out_ok / "frozen-cleanup.json").exists()
        ):
            size = (out_ok / "receipt.md").stat().st_size
            assert size > 0
            events.append(("fsync_receipt_md", size))
        orig_fsync(fd)

    def _spy_cleanup(target: Path) -> None:
        events.append(("cleanup", 1))
        orig_cleanup(target)

    monkeypatch.setattr(os, "fsync", _spy_fsync)
    monkeypatch.setattr(receipt_mod, "cleanup_readonly_tree", _spy_cleanup)
    rc_ok = receipt_mod.main(
        [
            "--task-id",
            "H8-FSYNC-OK",
            "--phase",
            "1",
            "--base-sha",
            str(fx_ok["base"]),
            "--candidate-sha",
            str(fx_ok["cand"]),
            "--verifier-json",
            str(fx_ok["v_path"]),
            "--review-json",
            str(fx_ok["r_path"]),
            "--ledger",
            str(fx_ok["led_path"]),
            "--repo-root",
            str(fx_ok["repo"]),
            "--out-dir",
            str(out_ok),
        ]
    )
    monkeypatch.undo()

    assert rc_ok == 0
    names = [name for name, _ in events]
    assert "fsync_receipt_json" in names
    assert "fsync_receipt_md" in names
    assert "cleanup" in names
    assert names.index("fsync_receipt_json") < names.index("fsync_receipt_md")
    assert names.index("fsync_receipt_md") < names.index("cleanup")
    assert not Path(fx_ok["att_src"]).exists()

    # Sub-case A2: Verify _fsync_dir_if_supported POSIX branch calls fsync + close cleanly
    dir_calls: list[str] = []
    monkeypatch.setattr(os, "O_RDONLY", 0, raising=False)
    monkeypatch.setattr(os, "open", lambda _p, _f: 77)
    monkeypatch.setattr(os, "fsync", lambda fd: dir_calls.append(f"fsync:{fd}"))
    monkeypatch.setattr(os, "close", lambda fd: dir_calls.append(f"close:{fd}"))
    receipt_mod._fsync_dir_if_supported(out_ok)
    monkeypatch.undo()
    assert dir_calls == ["fsync:77", "close:77"]

    # Sub-case B: os.fsync raising OSError during receipt.md publication rolls back everything
    fx_err = _setup_frozen_cleanup_fixture(tmp_path / "fsync_err", task_id="H8-FSYNC-ERR")
    out_err = Path(fx_err["att_dir"])
    orig_ledger_bytes = Path(fx_err["led_path"]).read_bytes()

    def _fail_md_fsync(fd: int) -> None:
        if (out_err / "receipt.md").exists():
            raise OSError("simulated fsync EIO on receipt.md")
        orig_fsync(fd)

    monkeypatch.setattr(os, "fsync", _fail_md_fsync)
    rc_err = receipt_mod.main(
        [
            "--task-id",
            "H8-FSYNC-ERR",
            "--phase",
            "1",
            "--base-sha",
            str(fx_err["base"]),
            "--candidate-sha",
            str(fx_err["cand"]),
            "--verifier-json",
            str(fx_err["v_path"]),
            "--review-json",
            str(fx_err["r_path"]),
            "--ledger",
            str(fx_err["led_path"]),
            "--repo-root",
            str(fx_err["repo"]),
            "--out-dir",
            str(out_err),
        ]
    )
    monkeypatch.undo()

    assert rc_err == 2
    assert not (out_err / "receipt.json").exists()
    assert not (out_err / "receipt.md").exists()
    assert not (out_err / "frozen-cleanup.json").exists()
    assert Path(fx_err["led_path"]).read_bytes() == orig_ledger_bytes
    assert Path(fx_err["att_src"]).is_dir()
    assert Path(fx_err["run_src"]).is_dir()
    assert Path(fx_err["run_guard"]).is_dir()


def test_cleanup_skips_direct_orphan_review_attempt_lock_in_run_or_custom_dir(
    tmp_path: Path,
) -> None:
    """P1-002: Direct .review-attempt.lock in run_dir or custom review_path.parent must skip cleanup."""
    from harness.scripts import receipt as receipt_mod

    # Sub-case A: unresolved .review-attempt.lock directly in run_dir (without consolidated-review.json)
    fx_run = _setup_frozen_cleanup_fixture(tmp_path / "direct_run", task_id="H8-DIRLOCK-RUN")
    out_run = _publish_verified_frozen_fixture(fx_run, task_id="H8-DIRLOCK-RUN")
    run_lock = Path(fx_run["run_dir"]) / ".review-attempt.lock"
    run_lock.write_text(json.dumps({"pid": 424242}), encoding="utf-8")

    rep_run = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_run["repo"]),
        task_id="H8-DIRLOCK-RUN",
        out_dir=out_run,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-DIRLOCK-RUN", "candidate_sha": str(fx_run["cand"])},
        verifier_path=Path(fx_run["v_path"]),
        review_path=Path(fx_run["r_path"]),
        ledger_path=Path(fx_run["led_path"]),
        tracker_path=Path(fx_run["trk_path"]),
    )
    assert rep_run["status"] == "SKIPPED"
    assert ".review-attempt.lock" in rep_run["reason"]
    assert Path(fx_run["att_src"]).is_dir()
    assert Path(fx_run["run_src"]).is_dir()
    assert Path(fx_run["run_guard"]).is_dir()

    # Sub-case B: unresolved .review-attempt.lock directly in custom review_path.parent
    fx_cust = _setup_frozen_cleanup_fixture(tmp_path / "direct_custom", task_id="H8-DIRLOCK-CUST")
    out_cust = _publish_verified_frozen_fixture(fx_cust, task_id="H8-DIRLOCK-CUST")
    custom_rev_dir = Path(fx_cust["run_dir"]) / "custom_review_out"
    custom_rev_dir.mkdir(parents=True, exist_ok=True)
    custom_rev = custom_rev_dir / "review.json"
    custom_rev.write_text(Path(fx_cust["r_path"]).read_text(encoding="utf-8"), encoding="utf-8")
    (custom_rev_dir / ".review-attempt.lock").write_text("{corrupt-json", encoding="utf-8")

    rep_cust = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_cust["repo"]),
        task_id="H8-DIRLOCK-CUST",
        out_dir=out_cust,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-DIRLOCK-CUST", "candidate_sha": str(fx_cust["cand"])},
        verifier_path=Path(fx_cust["v_path"]),
        review_path=custom_rev,
        ledger_path=Path(fx_cust["led_path"]),
        tracker_path=Path(fx_cust["trk_path"]),
    )
    assert rep_cust["status"] == "SKIPPED"
    assert ".review-attempt.lock" in rep_cust["reason"]
    assert Path(fx_cust["att_src"]).is_dir()
    assert Path(fx_cust["run_src"]).is_dir()
    assert Path(fx_cust["run_guard"]).is_dir()

    # Sub-case C: dry_run=True lock in run_dir does not block cleanup
    run_lock.write_text(json.dumps({"pid": 424242, "dry_run": True}), encoding="utf-8")
    rep_dry = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx_run["repo"]),
        task_id="H8-DIRLOCK-RUN",
        out_dir=out_run,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-DIRLOCK-RUN", "candidate_sha": str(fx_run["cand"])},
        verifier_path=Path(fx_run["v_path"]),
        review_path=Path(fx_run["r_path"]),
        ledger_path=Path(fx_run["led_path"]),
        tracker_path=Path(fx_run["trk_path"]),
    )
    assert rep_dry["status"] == "CLEANED"
    assert not Path(fx_run["att_src"]).exists()


def test_cleanup_frozen_only_recovers_custom_ledger_path_without_ledger_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-003: --cleanup-frozen-only --receipt-json <path> recovers custom a-ledger.json without --ledger."""
    import shutil

    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path / "custom_led", task_id="H8-CUST-LED")
    custom_ledger = (Path(fx["run_dir"]) / "a-ledger.json").resolve()
    shutil.move(str(fx["led_path"]), str(custom_ledger))
    assert not Path(fx["led_path"]).exists()
    out_dir = Path(fx["att_dir"])

    def _boom(_path: Path) -> None:
        raise OSError("simulated file lock during initial cleanup")

    monkeypatch.setattr(receipt_mod, "cleanup_readonly_tree", _boom)
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8-CUST-LED",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--ledger",
            str(custom_ledger),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    monkeypatch.undo()

    assert rc == 0
    rec_data = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert rec_data["conclusion"] == "VERIFIED"
    assert rec_data["ledger_path"] == str(custom_ledger)
    err_report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert err_report["status"] == "ERROR"
    assert err_report["ledger_path"] == str(custom_ledger)
    assert Path(fx["att_src"]).is_dir()

    retry_rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
        ]
    )
    assert retry_rc == 0
    cleaned = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert cleaned["status"] == "CLEANED"
    assert cleaned["deleted_count"] == 3
    assert cleaned["ledger_path"] == str(custom_ledger)
    assert not Path(fx["att_src"]).exists()
    assert not Path(fx["run_src"]).exists()
    assert not Path(fx["run_guard"]).exists()

    # Security guard: tampered ledger_path escaping harness/runs must be refused
    fx_esc = _setup_frozen_cleanup_fixture(tmp_path / "esc_led", task_id="H8-ESC-LED")
    out_esc = _publish_verified_frozen_fixture(fx_esc, task_id="H8-ESC-LED")
    outside_led = tmp_path / "outside-ledger.json"
    shutil.copy2(str(fx_esc["led_path"]), str(outside_led))
    tampered = json.loads((out_esc / "receipt.json").read_text(encoding="utf-8"))
    tampered["ledger_path"] = str(outside_led)
    (out_esc / "receipt.json").write_text(json.dumps(tampered, indent=2), encoding="utf-8")

    esc_rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_esc / "receipt.json"),
        ]
    )
    assert esc_rc == 2
    assert Path(fx_esc["att_src"]).is_dir()
    assert Path(fx_esc["run_src"]).is_dir()


def test_cleanup_skips_when_concurrent_g4_reservation_appears_inside_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrency: active_g4_reservations appearing inside lock before guard read must SKIP cleanup."""
    from contextlib import contextmanager

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    fx = _setup_frozen_cleanup_fixture(tmp_path / "concurrent", task_id="H8-CONC")
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8-CONC")
    led_path = Path(fx["led_path"]).resolve()
    orig_lock = task_runner._ledger_lock
    injected = {"done": False}

    @contextmanager
    def _inject_reservation_on_lock(path: Path):
        with orig_lock(path):
            if path.resolve() == led_path and not injected["done"]:
                injected["done"] = True
                led = json.loads(led_path.read_text(encoding="utf-8"))
                led["active_g4_reservations"] = {
                    "res-concurrent": {"candidate_sha": str(fx["cand"])}
                }
                led_path.write_text(json.dumps(led, indent=2) + "\n", encoding="utf-8")
            yield

    monkeypatch.setattr(task_runner, "_ledger_lock", _inject_reservation_on_lock)
    report = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx["repo"]),
        task_id="H8-CONC",
        out_dir=out_dir,
        receipt_data={"conclusion": "VERIFIED", "task_id": "H8-CONC", "candidate_sha": str(fx["cand"])},
        verifier_path=Path(fx["v_path"]),
        review_path=Path(fx["r_path"]),
        ledger_path=led_path,
        tracker_path=Path(fx["trk_path"]),
    )
    monkeypatch.undo()

    assert injected["done"] is True
    assert report["status"] == "SKIPPED"
    assert "active_g4_reservations" in report["reason"]
    assert Path(fx["att_src"]).is_dir()
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["run_guard"]).is_dir()


def test_h8b_cleanup_cli_refuses_junctioned_harness_runs_attempt_and_repo_root(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """H8B P1-001/P2-001: --cleanup-frozen-only refuses junctioned harness, runs, attempt_dir, and repo_root."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    def _build_external_published_task(
        *,
        runs_dir: Path,
        task_id: str,
        out_dir_override: Path | None = None,
    ) -> dict[str, Path]:
        cand = "2" * 40
        base = "1" * 40
        ext_run = runs_dir / task_id
        ext_att = ext_run / "attempts" / f"a1-{cand[:12]}"
        ext_run_src = ext_run / "frozen" / "topstep-chart-app"
        ext_att_src = ext_att / "frozen" / "topstep-chart-app"
        ext_run_src.mkdir(parents=True, exist_ok=True)
        ext_att_src.mkdir(parents=True, exist_ok=True)

        run_sentinel = ext_run_src / "sentinel.txt"
        att_sentinel = ext_att_src / "sentinel.txt"
        run_sentinel.write_text("KEEP_RUN\n", encoding="utf-8")
        att_sentinel.write_text("KEEP_ATT\n", encoding="utf-8")

        v_path = ext_run / "verifier.json"
        r_path = ext_att / "consolidated-review.json"
        v_path.write_text(json.dumps(_verifier(cand, status="VERIFIED", phase=1)), encoding="utf-8")
        r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")

        led_path = ext_run / "ledger.json"
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=task_id, base_sha=base, budget_usd=6.0
        )
        led["state"] = "VERIFIED"
        led["candidate_sha"] = cand
        task_runner._append_event(led, "G5_VERIFIED", {"candidate_sha": cand})
        task_runner.save_ledger(led_path, led)

        trk_path = ext_run / "g4-tracker.json"
        trk = task_runner.load_g4_tracker(trk_path, task_id=task_id)
        task_runner.save_g4_tracker(trk_path, trk)

        out_dir = out_dir_override or ext_att
        out_dir.mkdir(parents=True, exist_ok=True)
        receipt_payload = {
            "schema_version": 1,
            "task_id": task_id,
            "phase": 1,
            "base_sha": base,
            "candidate_sha": cand,
            "generated_at_utc": "2026-11-28T00:00:00+00:00",
            "is_bugfix": False,
            "behavior_summary": "H8B junction containment test.",
            "gates": {"red_to_green": "NOT_APPLICABLE", "verifier": "PASSED", "review": "PASSED"},
            "red_to_green_detail": "",
            "commands_summary": ["pytest -q"],
            "review_summary": {"review_backend": "codex", "passes_completed": 2, "unresolved_blocking": []},
            "debate_summary": {},
            "artifact_hashes": {},
            "failures": [],
            "blockers": [],
            "conclusion": "VERIFIED",
        }
        (out_dir / "receipt.json").write_text(json.dumps(receipt_payload), encoding="utf-8")
        (out_dir / "receipt.md").write_text(
            receipt_mod.render_receipt_markdown(receipt_payload), encoding="utf-8"
        )
        return {
            "receipt_json": out_dir / "receipt.json",
            "run_sentinel": run_sentinel,
            "att_sentinel": att_sentinel,
        }

    # Case 1: junctioned harness -> outside_store
    c1 = tmp_path / "case_harness"
    repo1 = c1 / "repo"
    repo1.mkdir(parents=True)
    ext1 = c1 / "outside_store"
    info1 = _build_external_published_task(runs_dir=ext1 / "runs", task_id="H8B-J-HARN")
    _create_dir_link(repo1 / "harness", ext1)
    log_receipt1 = (
        repo1 / "harness" / "runs" / "H8B-J-HARN" / "attempts" / f"a1-{'2' * 12}" / "receipt.json"
    )
    capsys.readouterr()
    rc1 = receipt_mod.main(["--cleanup-frozen-only", "--receipt-json", str(log_receipt1)])
    out1 = capsys.readouterr().out
    assert rc1 == 2
    assert "status=REFUSED" in out1
    assert info1["run_sentinel"].read_text(encoding="utf-8") == "KEEP_RUN\n"
    assert info1["att_sentinel"].read_text(encoding="utf-8") == "KEEP_ATT\n"

    # Case 2: junctioned harness/runs -> outside_store
    c2 = tmp_path / "case_runs_direct"
    repo2 = c2 / "repo"
    (repo2 / "harness").mkdir(parents=True)
    ext2 = c2 / "outside_store"
    info2 = _build_external_published_task(runs_dir=ext2, task_id="H8B-J-RUNS1")
    _create_dir_link(repo2 / "harness" / "runs", ext2)
    log_receipt2 = (
        repo2 / "harness" / "runs" / "H8B-J-RUNS1" / "attempts" / f"a1-{'2' * 12}" / "receipt.json"
    )
    capsys.readouterr()
    rc2 = receipt_mod.main(["--cleanup-frozen-only", "--receipt-json", str(log_receipt2)])
    out2 = capsys.readouterr().out
    assert rc2 == 2
    assert "status=REFUSED" in out2
    assert info2["run_sentinel"].read_text(encoding="utf-8") == "KEEP_RUN\n"
    assert info2["att_sentinel"].read_text(encoding="utf-8") == "KEEP_ATT\n"

    # Case 3: junctioned harness/runs -> outside_store/harness/runs (tricks .resolve() inference!)
    c3 = tmp_path / "case_runs_nested"
    repo3 = c3 / "repo"
    (repo3 / "harness").mkdir(parents=True)
    ext3 = c3 / "outside_store"
    ext3_runs = ext3 / "harness" / "runs"
    info3 = _build_external_published_task(runs_dir=ext3_runs, task_id="H8B-J-RUNS2")
    _create_dir_link(repo3 / "harness" / "runs", ext3_runs)
    log_receipt3 = (
        repo3 / "harness" / "runs" / "H8B-J-RUNS2" / "attempts" / f"a1-{'2' * 12}" / "receipt.json"
    )
    capsys.readouterr()
    rc3 = receipt_mod.main(["--cleanup-frozen-only", "--receipt-json", str(log_receipt3)])
    out3 = capsys.readouterr().out
    assert rc3 == 2
    assert "status=REFUSED" in out3
    assert info3["run_sentinel"].read_text(encoding="utf-8") == "KEEP_RUN\n"
    assert info3["att_sentinel"].read_text(encoding="utf-8") == "KEEP_ATT\n"

    # Case 4: junctioned attempt_dir -> outside_attempt
    c4 = tmp_path / "case_attempt"
    repo4 = c4 / "repo"
    task4 = "H8B-J-ATT"
    cand4 = "2" * 40
    base4 = "1" * 40
    run4 = repo4 / "harness" / "runs" / task4
    att_parent4 = run4 / "attempts"
    att_parent4.mkdir(parents=True)
    ext4 = c4 / "outside_attempt"
    ext4_src = ext4 / "frozen" / "topstep-chart-app"
    ext4_src.mkdir(parents=True)
    ext4_sentinel = ext4_src / "sentinel.txt"
    ext4_sentinel.write_text("KEEP_EXT_ATT\n", encoding="utf-8")
    (run4 / "verifier.json").write_text(
        json.dumps(_verifier(cand4, status="VERIFIED", phase=1)), encoding="utf-8"
    )
    (ext4 / "consolidated-review.json").write_text(json.dumps(_review(cand4)), encoding="utf-8")
    led4_path = run4 / "ledger.json"
    led4 = task_runner.init_or_load_ledger(led4_path, root_task_id=task4, base_sha=base4, budget_usd=6.0)
    led4["state"] = "VERIFIED"
    led4["candidate_sha"] = cand4
    task_runner._append_event(led4, "G5_VERIFIED", {"candidate_sha": cand4})
    task_runner.save_ledger(led4_path, led4)
    trk4_path = run4 / "g4-tracker.json"
    task_runner.save_g4_tracker(trk4_path, task_runner.load_g4_tracker(trk4_path, task_id=task4))
    rec4 = {
        "schema_version": 1,
        "task_id": task4,
        "phase": 1,
        "base_sha": base4,
        "candidate_sha": cand4,
        "generated_at_utc": "2026-11-28T00:00:00+00:00",
        "is_bugfix": False,
        "behavior_summary": "H8B junctioned attempt test.",
        "gates": {"red_to_green": "NOT_APPLICABLE", "verifier": "PASSED", "review": "PASSED"},
        "red_to_green_detail": "",
        "commands_summary": ["pytest -q"],
        "review_summary": {"review_backend": "codex", "passes_completed": 2, "unresolved_blocking": []},
        "debate_summary": {},
        "artifact_hashes": {},
        "failures": [],
        "blockers": [],
        "conclusion": "VERIFIED",
    }
    (ext4 / "receipt.json").write_text(json.dumps(rec4), encoding="utf-8")
    (ext4 / "receipt.md").write_text(receipt_mod.render_receipt_markdown(rec4), encoding="utf-8")
    _create_dir_link(att_parent4 / f"a1-{cand4[:12]}", ext4)
    log_receipt4 = att_parent4 / f"a1-{cand4[:12]}" / "receipt.json"
    capsys.readouterr()
    rc4 = receipt_mod.main(["--cleanup-frozen-only", "--receipt-json", str(log_receipt4)])
    out4 = capsys.readouterr().out
    assert rc4 == 2
    assert "status=REFUSED" in out4
    assert ext4_sentinel.read_text(encoding="utf-8") == "KEEP_EXT_ATT\n"

    # Case 5: --repo-root itself is a junction pointing to real_repo
    c5 = tmp_path / "case_repo_root"
    real_repo5 = c5 / "real_repo"
    info5 = _build_external_published_task(
        runs_dir=real_repo5 / "harness" / "runs", task_id="H8B-J-REPO"
    )
    repo_link5 = c5 / "repo_junction"
    _create_dir_link(repo_link5, real_repo5)
    log_receipt5 = (
        repo_link5 / "harness" / "runs" / "H8B-J-REPO" / "attempts" / f"a1-{'2' * 12}" / "receipt.json"
    )
    capsys.readouterr()
    rc5 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(log_receipt5),
            "--repo-root",
            str(repo_link5),
        ]
    )
    out5 = capsys.readouterr().out
    assert rc5 == 2
    assert "status=REFUSED" in out5
    assert info5["run_sentinel"].read_text(encoding="utf-8") == "KEEP_RUN\n"
    assert info5["att_sentinel"].read_text(encoding="utf-8") == "KEEP_ATT\n"


def test_h8b_cleanup_cli_returns_nonzero_2_on_refused_target(tmp_path: Path) -> None:
    """H8B P2-001: --cleanup-frozen-only returns exit code 2 when any frozen target is REFUSED."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8B-RET2")
    out_dir = Path(fx["run_src"]) / "evidence"
    out_dir.mkdir(parents=True, exist_ok=True)
    fx["att_dir"] = out_dir
    _publish_verified_frozen_fixture(fx, task_id="H8B-RET2")

    rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--repo-root",
            str(fx["repo"]),
        ]
    )
    assert rc == 2
    report = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert report["status"] == "REFUSED"
    assert report["refused_count"] >= 1
    assert Path(fx["run_src"]).is_dir()
    assert (out_dir / "receipt.json").is_file()


def test_h8b_cleanup_cross_task_ledger_and_foreign_hint_isolated_plus_blank_sha(
    tmp_path: Path,
) -> None:
    """H8B P1-002: Reject cross-task ledgers, foreign TASK-ACTIVE hints, and blank/invalid candidate_sha."""
    import shutil

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    def _create_sibling_tasks(repo: Path, old_cand: str) -> dict[str, Path]:
        act_cand = "9" * 40
        act_base = "8" * 40
        act_run = repo / "harness" / "runs" / "TASK-ACTIVE"
        act_att = act_run / "attempts" / f"a1-{act_cand[:12]}"
        act_run_src = act_run / "frozen" / "topstep-chart-app"
        act_att_src = act_att / "frozen" / "topstep-chart-app"
        act_run_src.mkdir(parents=True, exist_ok=True)
        act_att_src.mkdir(parents=True, exist_ok=True)
        (act_run_src / "active.txt").write_text("KEEP_ACTIVE_RUN\n", encoding="utf-8")
        (act_att_src / "active.txt").write_text("KEEP_ACTIVE_ATT\n", encoding="utf-8")
        act_v = act_run / "verifier.json"
        act_v.write_text(json.dumps(_verifier(act_cand, status="VERIFIED", phase=1)), encoding="utf-8")

        act_led_path = act_run / "a-ledger.json"
        act_led = task_runner.init_or_load_ledger(
            act_led_path, root_task_id="TASK-ACTIVE", base_sha=act_base, budget_usd=6.0
        )
        act_led["state"] = "REVIEW_FROZEN_G4"
        act_led["candidate_sha"] = act_cand
        act_led["active_g4_reservations"] = {"res-act": {"candidate_sha": act_cand}}
        task_runner.save_ledger(act_led_path, act_led)

        other_run = repo / "harness" / "runs" / "TASK-OTHER"
        other_src = other_run / "frozen" / "topstep-chart-app"
        other_src.mkdir(parents=True, exist_ok=True)
        (other_src / "other.txt").write_text("KEEP_OTHER\n", encoding="utf-8")
        other_led_path = other_run / "a-ledger.json"
        other_led = task_runner.init_or_load_ledger(
            other_led_path, root_task_id="TASK-OTHER", base_sha=act_base, budget_usd=6.0
        )
        other_led["state"] = "VERIFIED"
        other_led["candidate_sha"] = old_cand
        task_runner._append_event(other_led, "G5_VERIFIED", {"candidate_sha": old_cand})
        task_runner.save_ledger(other_led_path, other_led)

        return {
            "act_att": act_att,
            "act_run_src": act_run_src,
            "act_att_src": act_att_src,
            "act_v": act_v,
            "act_led_path": act_led_path,
            "other_src": other_src,
            "other_led_path": other_led_path,
        }

    # 1. Mismatched --ledger (both in-flight TASK-ACTIVE and VERIFIED TASK-OTHER), each isolated
    for led_case in ("act_led_path", "other_led_path"):
        fx_old = _setup_frozen_cleanup_fixture(tmp_path / f"case_led_{led_case}", task_id="TASK-OLD")
        repo = Path(fx_old["repo"])
        out_old = _publish_verified_frozen_fixture(fx_old, task_id="TASK-OLD")
        sib = _create_sibling_tasks(repo, str(fx_old["cand"]))
        bad_led = sib[led_case]

        rc_led = receipt_mod.main(
            [
                "--cleanup-frozen-only",
                "--receipt-json",
                str(out_old / "receipt.json"),
                "--ledger",
                str(bad_led),
                "--repo-root",
                str(repo),
            ]
        )
        assert rc_led == 2
        rep_led = json.loads((out_old / "frozen-cleanup.json").read_text(encoding="utf-8"))
        assert rep_led["status"] in {"SKIPPED", "REFUSED"}
        assert "foreign task" in rep_led["reason"].lower() or "ledger" in rep_led["reason"].lower()
        assert (sib["act_run_src"] / "active.txt").is_file()
        assert (sib["act_att_src"] / "active.txt").is_file()
        assert (sib["other_src"] / "other.txt").is_file()
        assert Path(fx_old["att_src"]).is_dir()
        assert Path(fx_old["run_src"]).is_dir()

    # 2. Foreign verifier_path hint pointing into TASK-ACTIVE (isolated fixture, no prior frozen-cleanup.json)
    fx_fv = _setup_frozen_cleanup_fixture(tmp_path / "case_foreign_verifier", task_id="TASK-OLD")
    repo_fv = Path(fx_fv["repo"])
    out_fv = _publish_verified_frozen_fixture(fx_fv, task_id="TASK-OLD")
    sib_fv = _create_sibling_tasks(repo_fv, str(fx_fv["cand"]))
    rec_with_foreign_v = json.loads((out_fv / "receipt.json").read_text(encoding="utf-8"))
    rec_with_foreign_v["verifier_path"] = str(sib_fv["act_v"])
    (out_fv / "receipt.json").write_text(json.dumps(rec_with_foreign_v), encoding="utf-8")
    rc_fv = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_fv / "receipt.json"),
            "--repo-root",
            str(repo_fv),
        ]
    )
    assert rc_fv == 2
    rep_fv = json.loads((out_fv / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert rep_fv["status"] == "REFUSED"
    assert "verifier_path" in rep_fv["reason"] and "foreign task" in rep_fv["reason"].lower()
    assert (sib_fv["act_run_src"] / "active.txt").is_file()
    assert (sib_fv["act_att_src"] / "active.txt").is_file()
    assert Path(fx_fv["att_src"]).is_dir()
    assert Path(fx_fv["run_src"]).is_dir()

    # 3. Foreign out_dir inside TASK-ACTIVE for task_id=TASK-OLD (isolated fixture)
    fx_fo = _setup_frozen_cleanup_fixture(tmp_path / "case_foreign_outdir", task_id="TASK-OLD")
    repo_fo = Path(fx_fo["repo"])
    out_fo = _publish_verified_frozen_fixture(fx_fo, task_id="TASK-OLD")
    sib_fo = _create_sibling_tasks(repo_fo, str(fx_fo["cand"]))
    foreign_out = sib_fo["act_att"] / "foreign_receipt_out"
    foreign_out.mkdir(parents=True, exist_ok=True)
    shutil.copy2(str(out_fo / "receipt.md"), str(foreign_out / "receipt.md"))
    rec_valid = json.loads((out_fo / "receipt.json").read_text(encoding="utf-8"))
    (foreign_out / "receipt.json").write_text(json.dumps(rec_valid), encoding="utf-8")
    rep_fout = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=repo_fo,
        task_id="TASK-OLD",
        out_dir=foreign_out,
        receipt_data=rec_valid,
        ledger_path=Path(fx_fo["led_path"]),
        tracker_path=Path(fx_fo["trk_path"]),
    )
    assert rep_fout["status"] == "REFUSED"
    assert "out_dir" in rep_fout["reason"] and "foreign task" in rep_fout["reason"].lower()
    assert (sib_fo["act_run_src"] / "active.txt").is_file()
    assert (sib_fo["act_att_src"] / "active.txt").is_file()

    # 4. Blank or invalid candidate_sha on receipt.json -> SKIPPED specifically on candidate_sha
    for idx, bad_sha in enumerate(("", "   ", "not-a-sha")):
        fx_sha = _setup_frozen_cleanup_fixture(tmp_path / f"case_bad_sha_{idx}", task_id="TASK-OLD")
        repo_sha = Path(fx_sha["repo"])
        out_sha = _publish_verified_frozen_fixture(fx_sha, task_id="TASK-OLD")
        bad_rec = json.loads((out_sha / "receipt.json").read_text(encoding="utf-8"))
        bad_rec["candidate_sha"] = bad_sha
        (out_sha / "receipt.json").write_text(json.dumps(bad_rec), encoding="utf-8")
        rc_sha = receipt_mod.main(
            [
                "--cleanup-frozen-only",
                "--receipt-json",
                str(out_sha / "receipt.json"),
                "--repo-root",
                str(repo_sha),
            ]
        )
        assert rc_sha == 2
        rep_sha = json.loads((out_sha / "frozen-cleanup.json").read_text(encoding="utf-8"))
        assert rep_sha["status"] == "SKIPPED"
        assert "candidate_sha" in rep_sha["reason"]
        assert Path(fx_sha["att_src"]).is_dir()
        assert Path(fx_sha["run_src"]).is_dir()


def test_h8b_cleanup_retry_preserves_extra_protected_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8B P1-003: Persist extra_protected_paths and honor them on flagless --cleanup-frozen-only retry."""
    from harness.scripts import receipt as receipt_mod

    fx = _setup_frozen_cleanup_fixture(tmp_path, task_id="H8B-PROT-RETRY")
    out_dir = Path(fx["att_dir"])

    disp_inside = Path(fx["run_src"]) / "evidence" / "dispositions.json"
    disp_inside.parent.mkdir(parents=True, exist_ok=True)
    disp_inside.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    manifest_inside = Path(fx["run_src"]) / "evidence" / "task-manifest.json"
    manifest_inside.write_text(
        json.dumps(
            {
                "task_id": "H8B-PROT-RETRY",
                "is_bugfix": False,
                "base_sha": str(fx["base"]),
            }
        ),
        encoding="utf-8",
    )

    orig_cleanup = receipt_mod.cleanup_readonly_tree

    def _fail_on_att(path: Path) -> None:
        if path.resolve() == Path(fx["att_src"]).resolve():
            raise OSError("simulated transient lock on attempt frozen tree")
        orig_cleanup(path)

    monkeypatch.setattr(receipt_mod, "cleanup_readonly_tree", _fail_on_att)
    rc = receipt_mod.main(
        [
            "--task-id",
            "H8B-PROT-RETRY",
            "--phase",
            "1",
            "--base-sha",
            str(fx["base"]),
            "--candidate-sha",
            str(fx["cand"]),
            "--verifier-json",
            str(fx["v_path"]),
            "--review-json",
            str(fx["r_path"]),
            "--dispositions-json",
            str(disp_inside),
            "--task-manifest",
            str(manifest_inside),
            "--ledger",
            str(fx["led_path"]),
            "--repo-root",
            str(fx["repo"]),
            "--out-dir",
            str(out_dir),
        ]
    )
    monkeypatch.undo()

    assert rc == 0
    rec_json = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    fc_init = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert "extra_protected_paths" in rec_json
    assert "extra_protected_paths" in fc_init
    assert str(disp_inside.resolve()) in [str(Path(p).resolve()) for p in rec_json["extra_protected_paths"]]
    assert str(manifest_inside.resolve()) in [str(Path(p).resolve()) for p in rec_json["extra_protected_paths"]]
    assert disp_inside.is_file()
    assert manifest_inside.is_file()
    assert Path(fx["att_src"]).is_dir()

    # Flagless retry must still protect disp_inside & manifest_inside and return rc == 2 (REFUSED)
    retry_rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
        ]
    )
    assert retry_rc == 2
    fc_retry = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc_retry["status"] == "REFUSED"
    assert fc_retry["refused_count"] == 1
    assert disp_inside.is_file()
    assert manifest_inside.is_file()
    assert Path(fx["run_src"]).is_dir()
    assert not Path(fx["att_src"]).exists()


def test_h8c_retry_preserves_sibling_extra_protected_across_refused_retry(
    tmp_path: Path,
) -> None:
    """H8C P1-001/P2-001: Preserve extra_protected_paths from frozen-cleanup.json across refused retries."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    fx = _setup_frozen_cleanup_fixture(tmp_path / "main_task", task_id="H8C-PROT-RETRY")
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8C-PROT-RETRY")
    repo = Path(fx["repo"])

    disp_inside = Path(fx["run_src"]) / "evidence" / "dispositions.json"
    disp_inside.parent.mkdir(parents=True, exist_ok=True)
    disp_inside.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    # Ensure receipt.json itself does NOT carry extra_protected_paths
    rec_before = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert "extra_protected_paths" not in rec_before

    # Foreign task artifacts
    f_cand = "9" * 40
    f_base = "8" * 40
    f_run = repo / "harness" / "runs" / "TASK-FOREIGN"
    f_src = f_run / "frozen" / "topstep-chart-app"
    f_src.mkdir(parents=True, exist_ok=True)
    (f_src / "keep.txt").write_text("KEEP_FOREIGN\n", encoding="utf-8")
    f_v_path = f_run / "verifier.json"
    f_v_path.write_text(json.dumps(_verifier(f_cand, status="VERIFIED", phase=1)), encoding="utf-8")
    f_manifest = f_run / "task-manifest.json"
    f_manifest.write_text(json.dumps({"task_id": "TASK-FOREIGN"}), encoding="utf-8")
    f_led_path = f_run / "a-ledger.json"
    f_led = task_runner.init_or_load_ledger(
        f_led_path, root_task_id="TASK-FOREIGN", base_sha=f_base, budget_usd=6.0
    )
    f_led["state"] = "VERIFIED"
    f_led["candidate_sha"] = str(fx["cand"])
    task_runner._append_event(f_led, "G5_VERIFIED", {"candidate_sha": str(fx["cand"])})
    task_runner.save_ledger(f_led_path, f_led)

    # Retry #1: pass --dispositions-json on CLI only -> records extra_protected_paths in frozen-cleanup.json
    rc1 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--dispositions-json",
            str(disp_inside),
            "--repo-root",
            str(repo),
        ]
    )
    assert rc1 == 2
    fc1 = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc1["status"] == "REFUSED"
    disp_res = str(disp_inside.resolve())
    assert disp_res in [str(Path(p).resolve()) for p in fc1.get("extra_protected_paths", [])]
    assert disp_inside.is_file()

    # Retry #2: foreign ledger -> must refuse/skip, preserve extra_protected_paths, and NOT poison ledger_path
    rc2 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--ledger",
            str(f_led_path),
            "--repo-root",
            str(repo),
        ]
    )
    assert rc2 == 2
    fc2 = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2["status"] in {"SKIPPED", "REFUSED"}
    assert disp_res in [str(Path(p).resolve()) for p in fc2.get("extra_protected_paths", [])]
    assert fc2.get("ledger_path") != str(f_led_path)
    assert fc2.get("ledger_path") != str(f_led_path.resolve())
    assert (f_src / "keep.txt").is_file()
    assert disp_inside.is_file()

    # Retry #2b: foreign verifier -> must refuse, preserve extra_protected_paths
    rc2b = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--verifier-json",
            str(f_v_path),
            "--repo-root",
            str(repo),
        ]
    )
    assert rc2b == 2
    fc2b = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2b["status"] in {"SKIPPED", "REFUSED"}
    assert disp_res in [str(Path(p).resolve()) for p in fc2b.get("extra_protected_paths", [])]
    assert (f_src / "keep.txt").is_file()
    assert disp_inside.is_file()

    # Retry #2c: foreign --task-manifest (extra_err branch) on an isolated sub-fixture
    # so foreign-task contamination does not mask Retry #3's in-task target refusal check.
    fx_fm = _setup_frozen_cleanup_fixture(tmp_path / "foreign_manifest", task_id="H8C-PROT-FM")
    out_fm = _publish_verified_frozen_fixture(fx_fm, task_id="H8C-PROT-FM")
    disp_fm = Path(fx_fm["run_src"]) / "evidence" / "dispositions.json"
    disp_fm.parent.mkdir(parents=True, exist_ok=True)
    disp_fm.write_text(json.dumps({"dispositions": []}), encoding="utf-8")
    rc_fm1 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_fm / "receipt.json"),
            "--dispositions-json",
            str(disp_fm),
            "--repo-root",
            str(fx_fm["repo"]),
        ]
    )
    assert rc_fm1 == 2
    rc2c = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_fm / "receipt.json"),
            "--task-manifest",
            str(f_manifest),
            "--repo-root",
            str(fx_fm["repo"]),
        ]
    )
    assert rc2c == 2
    fc2c = json.loads((out_fm / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2c["status"] == "REFUSED"
    disp_fm_res = str(disp_fm.resolve())
    assert disp_fm_res in [str(Path(p).resolve()) for p in fc2c.get("extra_protected_paths", [])]
    assert disp_fm.is_file()

    # Retry #2d: junctioned --repo-root in a CLEAN isolated sub-fixture (no pre-existing frozen-cleanup.json)
    fx_junc = _setup_frozen_cleanup_fixture(tmp_path / "junc_isolated", task_id="H8C-JUNC-ISO")
    out_junc = _publish_verified_frozen_fixture(fx_junc, task_id="H8C-JUNC-ISO")
    repo_junc = Path(fx_junc["repo"])
    disp_junc = Path(fx_junc["run_src"]) / "evidence" / "dispositions.json"
    disp_junc.parent.mkdir(parents=True, exist_ok=True)
    disp_junc.write_text(json.dumps({"dispositions": []}), encoding="utf-8")
    assert not (out_junc / "frozen-cleanup.json").exists()

    repo_link = tmp_path / "repo_junction_isolated"
    _create_dir_link(repo_link, repo_junc)

    # Passing real non-junction out_junc/receipt.json with junctioned --repo-root refuses AND persists frozen-cleanup.json
    rc2d = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_junc / "receipt.json"),
            "--dispositions-json",
            str(disp_junc),
            "--repo-root",
            str(repo_link),
        ]
    )
    assert rc2d == 2
    assert (out_junc / "frozen-cleanup.json").is_file()
    fc2d = json.loads((out_junc / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2d["status"] == "REFUSED"
    disp_junc_res = str(disp_junc.resolve())
    assert disp_junc_res in [str(Path(p).resolve()) for p in fc2d.get("extra_protected_paths", [])]
    assert disp_junc.is_file()

    # Flagless retry with real --repo-root still honors persisted extra_protected_paths
    rc2d_retry = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_junc / "receipt.json"),
            "--repo-root",
            str(repo_junc),
        ]
    )
    assert rc2d_retry == 2
    fc2d_retry = json.loads((out_junc / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2d_retry["status"] == "REFUSED"
    assert fc2d_retry["refused_count"] == 1
    assert fc2d_retry["deleted_count"] == 2
    assert disp_junc_res in [str(Path(p).resolve()) for p in fc2d_retry.get("extra_protected_paths", [])]
    junc_targets = {
        str(Path(t["path"]).resolve()): t for t in fc2d_retry.get("targets", [])
    }
    assert junc_targets[str(Path(fx_junc["run_src"]).resolve())]["status"] == "REFUSED"
    assert disp_junc.is_file()
    assert Path(fx_junc["run_src"]).is_dir()
    assert not Path(fx_junc["att_src"]).exists()
    assert not Path(fx_junc["run_guard"]).exists()

    # Passing --receipt-json THROUGH the repo_link junction also refuses and never writes through the junction
    fx_junc_thru = _setup_frozen_cleanup_fixture(tmp_path / "junc_thru", task_id="H8C-JUNC-THRU")
    out_junc_thru = _publish_verified_frozen_fixture(fx_junc_thru, task_id="H8C-JUNC-THRU")
    repo_link_thru = tmp_path / "repo_junction_thru"
    _create_dir_link(repo_link_thru, Path(fx_junc_thru["repo"]))
    log_receipt_thru = (
        repo_link_thru
        / "harness"
        / "runs"
        / "H8C-JUNC-THRU"
        / "attempts"
        / f"a1-{str(fx_junc_thru['cand'])[:12]}"
        / "receipt.json"
    )
    rc_thru = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(log_receipt_thru),
            "--repo-root",
            str(repo_link_thru),
        ]
    )
    assert rc_thru == 2
    assert not (out_junc_thru / "frozen-cleanup.json").exists()
    assert Path(fx_junc_thru["run_src"]).is_dir()

    # Retry #3: valid state and NO extra CLI flags -> keeps protected target REFUSED and evidence intact
    # without foreign-task contamination in frozen-cleanup.json.
    rc3 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--repo-root",
            str(repo),
        ]
    )
    assert rc3 == 2
    fc3_text = (out_dir / "frozen-cleanup.json").read_text(encoding="utf-8")
    assert "TASK-FOREIGN" not in fc3_text
    fc3 = json.loads(fc3_text)
    assert fc3["status"] == "REFUSED"
    assert fc3["refused_count"] == 1
    fc3_targets = {str(Path(t["path"]).resolve()): t for t in fc3.get("targets", [])}
    assert fc3_targets[str(Path(fx["run_src"]).resolve())]["status"] == "REFUSED"
    assert disp_res in [str(Path(p).resolve()) for p in fc3.get("extra_protected_paths", [])]
    assert disp_inside.is_file()
    assert Path(fx["run_src"]).is_dir()


def test_h8c_retry_unreadable_or_corrupt_sibling_cleanup_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8C P2-002: Unreadable, corrupt, non-dict, or symlinked frozen-cleanup.json fails closed."""
    import os

    from harness.scripts import receipt as receipt_mod

    # Case 1: PermissionError reading sibling frozen-cleanup.json
    fx1 = _setup_frozen_cleanup_fixture(tmp_path / "case_perm", task_id="H8C-PERM")
    out1 = _publish_verified_frozen_fixture(fx1, task_id="H8C-PERM")
    disp1 = Path(fx1["run_src"]) / "evidence" / "dispositions.json"
    disp1.parent.mkdir(parents=True, exist_ok=True)
    disp1.write_text("{}", encoding="utf-8")
    fc1_path = out1 / "frozen-cleanup.json"
    orig_fc1 = json.dumps({"schema_version": 1, "extra_protected_paths": [str(disp1)]}, indent=2)
    fc1_path.write_text(orig_fc1, encoding="utf-8")

    orig_read_text = Path.read_text

    def _perm_read_text(self: Path, *args: object, **kwargs: object) -> str:
        if os.path.abspath(self) == os.path.abspath(fc1_path):
            raise PermissionError("simulated unreadable frozen-cleanup.json")
        return orig_read_text(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "read_text", _perm_read_text)
    rc1 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out1 / "receipt.json"),
            "--repo-root",
            str(fx1["repo"]),
        ]
    )
    assert rc1 != 0
    assert Path(fx1["att_src"]).is_dir()
    assert Path(fx1["run_src"]).is_dir()
    assert Path(fx1["run_guard"]).is_dir()
    assert disp1.is_file()

    rep1 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx1["repo"]),
        task_id="H8C-PERM",
        out_dir=out1,
        receipt_data=json.loads(orig_read_text(out1 / "receipt.json", encoding="utf-8")),
        verifier_path=Path(fx1["v_path"]),
        review_path=Path(fx1["r_path"]),
        ledger_path=Path(fx1["led_path"]),
        tracker_path=Path(fx1["trk_path"]),
    )
    monkeypatch.undo()
    assert rep1["status"] in {"ERROR", "REFUSED"}
    assert rep1["deleted_count"] == 0
    assert Path(fx1["att_src"]).is_dir()
    assert Path(fx1["run_src"]).is_dir()
    assert Path(fx1["run_guard"]).is_dir()
    assert fc1_path.read_text(encoding="utf-8") == orig_fc1

    # Case 2: Invalid JSON & non-dict JSON in sibling frozen-cleanup.json
    for idx, bad_text in enumerate(("{not valid json", "[]", json.dumps({"extra_protected_paths": "not-a-list"}))):
        fx2 = _setup_frozen_cleanup_fixture(tmp_path / f"case_bad_{idx}", task_id=f"H8C-BAD-{idx}")
        out2 = _publish_verified_frozen_fixture(fx2, task_id=f"H8C-BAD-{idx}")
        fc2_path = out2 / "frozen-cleanup.json"
        fc2_path.write_text(bad_text, encoding="utf-8")

        rc2 = receipt_mod.main(
            [
                "--cleanup-frozen-only",
                "--receipt-json",
                str(out2 / "receipt.json"),
                "--repo-root",
                str(fx2["repo"]),
            ]
        )
        assert rc2 != 0
        assert Path(fx2["att_src"]).is_dir()
        assert Path(fx2["run_src"]).is_dir()
        assert Path(fx2["run_guard"]).is_dir()
        assert fc2_path.read_text(encoding="utf-8") == bad_text

        rep2 = receipt_mod.cleanup_verified_frozen_trees(
            repo_root=Path(fx2["repo"]),
            task_id=f"H8C-BAD-{idx}",
            out_dir=out2,
            receipt_data=json.loads((out2 / "receipt.json").read_text(encoding="utf-8")),
            verifier_path=Path(fx2["v_path"]),
            review_path=Path(fx2["r_path"]),
            ledger_path=Path(fx2["led_path"]),
            tracker_path=Path(fx2["trk_path"]),
        )
        assert rep2["status"] in {"ERROR", "REFUSED"}
        assert rep2["deleted_count"] == 0
        assert Path(fx2["att_src"]).is_dir()
        assert Path(fx2["run_src"]).is_dir()
        assert Path(fx2["run_guard"]).is_dir()
        assert fc2_path.read_text(encoding="utf-8") == bad_text

    # Case 3: Symlink/junction at sibling frozen-cleanup.json
    fx3 = _setup_frozen_cleanup_fixture(tmp_path / "case_symlink", task_id="H8C-SYMLINK")
    out3 = _publish_verified_frozen_fixture(fx3, task_id="H8C-SYMLINK")
    fc3_path = out3 / "frozen-cleanup.json"
    outside_target = tmp_path / "outside_fc_dir"
    outside_target.mkdir()
    outside_file = tmp_path / "outside_fc.json"
    outside_file.write_text(json.dumps({"extra_protected_paths": []}), encoding="utf-8")

    used_real_symlink = False
    try:
        os.symlink(str(outside_file), str(fc3_path))
        used_real_symlink = True
    except OSError:
        # Windows without Developer Mode: create a real directory junction at frozen-cleanup.json
        _create_dir_link(fc3_path, outside_target)

    rc3 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out3 / "receipt.json"),
            "--repo-root",
            str(fx3["repo"]),
        ]
    )
    assert rc3 != 0
    assert Path(fx3["att_src"]).is_dir()
    assert Path(fx3["run_src"]).is_dir()
    assert Path(fx3["run_guard"]).is_dir()

    rep3 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx3["repo"]),
        task_id="H8C-SYMLINK",
        out_dir=out3,
        receipt_data=json.loads((out3 / "receipt.json").read_text(encoding="utf-8")),
        verifier_path=Path(fx3["v_path"]),
        review_path=Path(fx3["r_path"]),
        ledger_path=Path(fx3["led_path"]),
        tracker_path=Path(fx3["trk_path"]),
    )
    assert rep3["status"] == "REFUSED"
    assert rep3["deleted_count"] == 0
    assert receipt_mod.is_reparse_or_symlink(fc3_path)
    if used_real_symlink:
        assert fc3_path.is_symlink()
    assert Path(fx3["att_src"]).is_dir()
    assert Path(fx3["run_src"]).is_dir()
    assert Path(fx3["run_guard"]).is_dir()

    # Case 4: Broken symlink (or dangling junction fallback) at sibling frozen-cleanup.json
    fx4 = _setup_frozen_cleanup_fixture(tmp_path / "case_broken_symlink", task_id="H8C-BROKEN-LINK")
    out4 = _publish_verified_frozen_fixture(fx4, task_id="H8C-BROKEN-LINK")
    fc4_path = out4 / "frozen-cleanup.json"
    missing_file4 = tmp_path / "missing_fc_target.json"
    broken_dir4 = tmp_path / "broken_fc_dir"
    used_broken_symlink = False
    try:
        os.symlink(str(missing_file4), str(fc4_path))
        used_broken_symlink = True
    except OSError:
        broken_dir4.mkdir()
        _create_dir_link(fc4_path, broken_dir4)
        broken_dir4.rmdir()

    assert not fc4_path.exists()
    assert receipt_mod.is_reparse_or_symlink(fc4_path)
    rc4 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out4 / "receipt.json"),
            "--repo-root",
            str(fx4["repo"]),
        ]
    )
    assert rc4 == 2
    assert Path(fx4["att_src"]).is_dir()
    assert Path(fx4["run_src"]).is_dir()
    assert Path(fx4["run_guard"]).is_dir()

    rep4 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx4["repo"]),
        task_id="H8C-BROKEN-LINK",
        out_dir=out4,
        receipt_data=json.loads((out4 / "receipt.json").read_text(encoding="utf-8")),
        verifier_path=Path(fx4["v_path"]),
        review_path=Path(fx4["r_path"]),
        ledger_path=Path(fx4["led_path"]),
        tracker_path=Path(fx4["trk_path"]),
    )
    assert rep4["status"] == "REFUSED"
    assert rep4["deleted_count"] == 0
    assert receipt_mod.is_reparse_or_symlink(fc4_path)
    if used_broken_symlink:
        assert fc4_path.is_symlink()
    assert Path(fx4["att_src"]).is_dir()
    assert Path(fx4["run_src"]).is_dir()
    assert Path(fx4["run_guard"]).is_dir()

    # Case 5: UnicodeDecodeError (invalid UTF-8 bytes) in sibling frozen-cleanup.json
    fx5 = _setup_frozen_cleanup_fixture(tmp_path / "case_bad_utf8", task_id="H8C-BAD-UTF8")
    out5 = _publish_verified_frozen_fixture(fx5, task_id="H8C-BAD-UTF8")
    fc5_path = out5 / "frozen-cleanup.json"
    bad_utf8 = b"\xff\xfe\x80\x81invalid-utf8"
    fc5_path.write_bytes(bad_utf8)

    rc5 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out5 / "receipt.json"),
            "--repo-root",
            str(fx5["repo"]),
        ]
    )
    assert rc5 == 1
    assert fc5_path.read_bytes() == bad_utf8
    assert Path(fx5["att_src"]).is_dir()
    assert Path(fx5["run_src"]).is_dir()
    assert Path(fx5["run_guard"]).is_dir()

    rep5 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx5["repo"]),
        task_id="H8C-BAD-UTF8",
        out_dir=out5,
        receipt_data=json.loads((out5 / "receipt.json").read_text(encoding="utf-8")),
        verifier_path=Path(fx5["v_path"]),
        review_path=Path(fx5["r_path"]),
        ledger_path=Path(fx5["led_path"]),
        tracker_path=Path(fx5["trk_path"]),
    )
    assert rep5["status"] == "ERROR"
    assert rep5["deleted_count"] == 0
    assert fc5_path.read_bytes() == bad_utf8
    assert Path(fx5["att_src"]).is_dir()
    assert Path(fx5["run_src"]).is_dir()
    assert Path(fx5["run_guard"]).is_dir()

    # Case 6: lstat OSError on sibling frozen-cleanup.json
    fx6 = _setup_frozen_cleanup_fixture(tmp_path / "case_lstat_err", task_id="H8C-LSTAT-ERR")
    out6 = _publish_verified_frozen_fixture(fx6, task_id="H8C-LSTAT-ERR")
    fc6_path = out6 / "frozen-cleanup.json"
    orig_fc6 = json.dumps({"schema_version": 1, "extra_protected_paths": []}, indent=2)
    fc6_path.write_text(orig_fc6, encoding="utf-8")

    orig_lstat = Path.lstat

    def _fail_lstat(self: Path, *args: object, **kwargs: object) -> os.stat_result:
        if os.path.abspath(self) == os.path.abspath(fc6_path):
            raise OSError("simulated lstat failure on frozen-cleanup.json")
        return orig_lstat(self)

    monkeypatch.setattr(Path, "lstat", _fail_lstat)
    rc6 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out6 / "receipt.json"),
            "--repo-root",
            str(fx6["repo"]),
        ]
    )
    assert rc6 == 1
    assert Path(fx6["att_src"]).is_dir()
    assert Path(fx6["run_src"]).is_dir()
    assert Path(fx6["run_guard"]).is_dir()

    rep6 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx6["repo"]),
        task_id="H8C-LSTAT-ERR",
        out_dir=out6,
        receipt_data=json.loads((out6 / "receipt.json").read_text(encoding="utf-8")),
        verifier_path=Path(fx6["v_path"]),
        review_path=Path(fx6["r_path"]),
        ledger_path=Path(fx6["led_path"]),
        tracker_path=Path(fx6["trk_path"]),
    )
    monkeypatch.undo()
    assert rep6["status"] == "ERROR"
    assert rep6["deleted_count"] == 0
    assert fc6_path.read_text(encoding="utf-8") == orig_fc6
    assert Path(fx6["att_src"]).is_dir()
    assert Path(fx6["run_src"]).is_dir()
    assert Path(fx6["run_guard"]).is_dir()


def test_h8c_retry_concurrent_report_writers_preserve_both_extra_protected_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8C P1-001/P2-H8C-001: _write_frozen_cleanup_report locks the full read-merge-write cycle."""
    import os
    import threading
    from contextlib import contextmanager

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    fx = _setup_frozen_cleanup_fixture(tmp_path / "conc_main", task_id="H8C-CONC")
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8C-CONC")

    path_a = Path(fx["run_src"]) / "evidence" / "dispositions.json"
    path_a.parent.mkdir(parents=True, exist_ok=True)
    path_a.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    path_b = Path(fx["att_src"]) / "evidence" / "task-manifest.json"
    path_b.parent.mkdir(parents=True, exist_ok=True)
    path_b.write_text(json.dumps({"task_id": "H8C-CONC"}), encoding="utf-8")

    report_path_res = str((out_dir / "frozen-cleanup.json").resolve())
    lock_events: list[str] = []
    events_mu = threading.Lock()
    owner_tid: int | None = None
    owner_depth = 0

    orig_ledger_lock = task_runner._ledger_lock
    orig_load_sibling = receipt_mod._load_sibling_frozen_cleanup
    orig_atomic_write = task_runner._atomic_write_json

    @contextmanager
    def _spied_lock(lp: Path):
        nonlocal owner_tid, owner_depth
        is_report = str(lp.resolve()) == report_path_res
        tid = threading.get_ident()
        with orig_ledger_lock(lp):
            entered_here = False
            try:
                if is_report:
                    with events_mu:
                        assert owner_tid in (None, tid), "report lock entered concurrently by another thread"
                        owner_tid = tid
                        owner_depth += 1
                        entered_here = True
                        if owner_depth == 1:
                            lock_events.append("enter")
                yield
            finally:
                if is_report and entered_here:
                    with events_mu:
                        owner_depth -= 1
                        if owner_depth == 0:
                            owner_tid = None
                            lock_events.append("exit")

    def _spied_load(d: Path):
        if str((d / "frozen-cleanup.json").resolve()) == report_path_res:
            with events_mu:
                assert owner_tid == threading.get_ident() and owner_depth >= 1, (
                    "_load_sibling_frozen_cleanup ran without report lock"
                )
                lock_events.append("load")
        return orig_load_sibling(d)

    def _spied_write(target: Path, data: dict):
        if str(target.resolve()) == report_path_res:
            with events_mu:
                assert owner_tid == threading.get_ident() and owner_depth >= 1, (
                    "_atomic_write_json ran without report lock"
                )
                lock_events.append("write")
        return orig_atomic_write(target, data)

    monkeypatch.setattr(task_runner, "_ledger_lock", _spied_lock)
    monkeypatch.setattr(receipt_mod, "_load_sibling_frozen_cleanup", _spied_load)
    monkeypatch.setattr(task_runner, "_atomic_write_json", _spied_write)

    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def _writer(prot_path: Path, tag: str) -> None:
        try:
            barrier.wait(timeout=5.0)
            receipt_mod._write_frozen_cleanup_report(
                out_dir,
                {
                    "schema_version": 1,
                    "cleaned_at_utc": "2026-11-28T00:00:00+00:00",
                    "task_id": "H8C-CONC",
                    "status": "REFUSED",
                    "reason": f"concurrent_{tag}",
                    "deleted_count": 0,
                    "refused_count": 1,
                    "error_count": 0,
                    "targets": [],
                    "extra_protected_paths": [str(prot_path)],
                },
            )
        except BaseException as exc:
            errors.append(exc)

    t1 = threading.Thread(target=_writer, args=(path_a, "a"))
    t2 = threading.Thread(target=_writer, args=(path_b, "b"))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    monkeypatch.undo()

    assert not t1.is_alive() and not t2.is_alive()
    assert not errors
    assert lock_events.count("enter") == 2
    assert lock_events.count("load") == 2
    assert lock_events.count("write") == 2
    assert lock_events.count("exit") == 2

    fc = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    saved = {str(Path(os.path.abspath(p))) for p in fc.get("extra_protected_paths", [])}
    assert str(Path(os.path.abspath(path_a))) in saved
    assert str(Path(os.path.abspath(path_b))) in saved

    # Unpatched multi-round stress check with synchronized Barrier(2) threads
    for round_idx in range(10):
        round_dir = tmp_path / f"conc_round_{round_idx}"
        round_dir.mkdir(parents=True)
        ra_path = round_dir / "a.json"
        rb_path = round_dir / "b.json"
        b_round = threading.Barrier(2)
        round_errs: list[BaseException] = []

        def _round_writer(prot: Path) -> None:
            try:
                b_round.wait(timeout=5.0)
                receipt_mod._write_frozen_cleanup_report(
                    round_dir,
                    {
                        "schema_version": 1,
                        "cleaned_at_utc": "2026-11-28T00:00:00+00:00",
                        "task_id": f"H8C-CONC-{round_idx}",
                        "status": "REFUSED",
                        "deleted_count": 0,
                        "refused_count": 1,
                        "error_count": 0,
                        "targets": [],
                        "extra_protected_paths": [str(prot)],
                    },
                )
            except BaseException as exc:
                round_errs.append(exc)

        rt1 = threading.Thread(target=_round_writer, args=(ra_path,))
        rt2 = threading.Thread(target=_round_writer, args=(rb_path,))
        rt1.start()
        rt2.start()
        rt1.join(timeout=10.0)
        rt2.join(timeout=10.0)
        assert not round_errs
        fc_round = json.loads((round_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
        saved_round = {str(Path(os.path.abspath(p))) for p in fc_round.get("extra_protected_paths", [])}
        assert str(Path(os.path.abspath(ra_path))) in saved_round
        assert str(Path(os.path.abspath(rb_path))) in saved_round

    # Flagless CLI retry must keep BOTH protected frozen trees REFUSED and intact
    retry_rc = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--repo-root",
            str(fx["repo"]),
        ]
    )
    assert retry_rc == 2
    fc_retry = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc_retry["status"] == "REFUSED"
    assert fc_retry["refused_count"] == 2
    assert fc_retry["deleted_count"] == 1
    assert not Path(fx["run_guard"]).exists()
    saved_retry = {str(Path(os.path.abspath(p))) for p in fc_retry.get("extra_protected_paths", [])}
    assert str(Path(os.path.abspath(path_a))) in saved_retry
    assert str(Path(os.path.abspath(path_b))) in saved_retry
    assert path_a.is_file()
    assert path_b.is_file()
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["att_src"]).is_dir()


def test_h8c_retry_preserves_symlink_rejected_extra_protected_across_retry(
    tmp_path: Path,
) -> None:
    """H8C P2-H8C-002: Retain symlink/junction-rejected extra_protected_paths in REFUSED reports across retries."""
    import os

    from harness.scripts import receipt as receipt_mod

    # Case 1: CLI _run_cleanup_frozen_only extra_err branch
    fx = _setup_frozen_cleanup_fixture(tmp_path / "cli_sym", task_id="H8C-SYM-CLI")
    out_dir = _publish_verified_frozen_fixture(fx, task_id="H8C-SYM-CLI")
    outside_dir = tmp_path / "outside_cli_ev"
    outside_dir.mkdir(parents=True)
    outside_disp = outside_dir / "dispositions.json"
    outside_disp.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    ev_link = Path(fx["run_src"]) / "evidence_link"
    _create_dir_link(ev_link, outside_dir)
    disp_via_link = ev_link / "dispositions.json"
    disp_abs = str(Path(os.path.abspath(disp_via_link)))

    assert not (out_dir / "frozen-cleanup.json").exists()
    rc1 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--dispositions-json",
            str(disp_via_link),
            "--repo-root",
            str(fx["repo"]),
        ]
    )
    assert rc1 == 2
    fc1 = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc1["status"] == "REFUSED"
    assert fc1["deleted_count"] == 0
    assert disp_abs in [str(Path(os.path.abspath(p))) for p in fc1.get("extra_protected_paths", [])]
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["att_src"]).is_dir()
    assert outside_disp.is_file()

    # Flagless retry #2 must reload disp_via_link from frozen-cleanup.json, refuse again, and delete nothing
    rc2 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(out_dir / "receipt.json"),
            "--repo-root",
            str(fx["repo"]),
        ]
    )
    assert rc2 == 2
    fc2 = json.loads((out_dir / "frozen-cleanup.json").read_text(encoding="utf-8"))
    assert fc2["status"] == "REFUSED"
    assert fc2["deleted_count"] == 0
    assert disp_abs in [str(Path(os.path.abspath(p))) for p in fc2.get("extra_protected_paths", [])]
    assert Path(fx["run_src"]).is_dir()
    assert Path(fx["att_src"]).is_dir()
    assert outside_disp.is_file()

    # Case 2: Direct cleanup_verified_frozen_trees extra_err branch
    fx2 = _setup_frozen_cleanup_fixture(tmp_path / "api_sym", task_id="H8C-SYM-API")
    out2 = _publish_verified_frozen_fixture(fx2, task_id="H8C-SYM-API")
    rec2 = json.loads((out2 / "receipt.json").read_text(encoding="utf-8"))
    outside_dir2 = tmp_path / "outside_api_ev"
    outside_dir2.mkdir(parents=True)
    outside_disp2 = outside_dir2 / "dispositions.json"
    outside_disp2.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    ev_link2 = Path(fx2["run_src"]) / "evidence_link"
    _create_dir_link(ev_link2, outside_dir2)
    disp_via_link2 = ev_link2 / "dispositions.json"
    disp_abs2 = str(Path(os.path.abspath(disp_via_link2)))

    rep1 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx2["repo"]),
        task_id="H8C-SYM-API",
        out_dir=out2,
        receipt_data=rec2,
        verifier_path=Path(fx2["v_path"]),
        review_path=Path(fx2["r_path"]),
        ledger_path=Path(fx2["led_path"]),
        tracker_path=Path(fx2["trk_path"]),
        extra_protected_paths=[disp_via_link2],
    )
    assert rep1["status"] == "REFUSED"
    assert rep1["deleted_count"] == 0
    assert disp_abs2 in [str(Path(os.path.abspath(p))) for p in rep1.get("extra_protected_paths", [])]
    assert Path(fx2["run_src"]).is_dir()
    assert Path(fx2["att_src"]).is_dir()

    # Retry without extra_protected_paths must still REFUSE and preserve frozen trees
    rep2 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx2["repo"]),
        task_id="H8C-SYM-API",
        out_dir=out2,
        receipt_data=rec2,
        verifier_path=Path(fx2["v_path"]),
        review_path=Path(fx2["r_path"]),
        ledger_path=Path(fx2["led_path"]),
        tracker_path=Path(fx2["trk_path"]),
    )
    assert rep2["status"] == "REFUSED"
    assert rep2["deleted_count"] == 0
    assert disp_abs2 in [str(Path(os.path.abspath(p))) for p in rep2.get("extra_protected_paths", [])]
    assert Path(fx2["run_src"]).is_dir()
    assert Path(fx2["att_src"]).is_dir()
    assert outside_disp2.is_file()


def test_h8c_retry_concurrent_writer_during_cleanup_protects_frozen_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8C P1-001/P2-H8C-003: Serialize sibling read -> protection -> deletion -> write per out_dir."""
    import os
    import threading
    from contextlib import contextmanager

    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    # Part 1: Writer B holds out_dir report lock before atomic write; cleanup thread A must wait
    # until B finishes writing extra_protected_paths before A reads frozen-cleanup.json and deletes.
    fx1 = _setup_frozen_cleanup_fixture(tmp_path / "race_wait_b", task_id="H8C-RACE-A")
    out1 = _publish_verified_frozen_fixture(fx1, task_id="H8C-RACE-A")
    rec1 = json.loads((out1 / "receipt.json").read_text(encoding="utf-8"))

    target_t = Path(fx1["run_src"])
    evidence_file = target_t / "evidence" / "dispositions.json"
    evidence_file.parent.mkdir(parents=True, exist_ok=True)
    evidence_file.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    att_prot = Path(fx1["att_src"]) / "evidence" / "task-manifest.json"
    att_prot.parent.mkdir(parents=True, exist_ok=True)
    att_prot.write_text(json.dumps({"task_id": "H8C-RACE-A"}), encoding="utf-8")

    report1_res = str((out1 / "frozen-cleanup.json").resolve())
    orig_lock = task_runner._ledger_lock
    orig_atomic_write = task_runner._atomic_write_json

    b_ready_to_write = threading.Event()
    a_entered_report_lock_attempt = threading.Event()
    b_errors: list[BaseException] = []
    tid_a = threading.get_ident()
    tid_b_holder: dict[str, int | None] = {"tid": None}

    @contextmanager
    def _spied_lock_part1(lp: Path):
        if (
            threading.get_ident() == tid_a
            and str(lp.resolve()) == report1_res
            and not a_entered_report_lock_attempt.is_set()
        ):
            a_entered_report_lock_attempt.set()
        with orig_lock(lp):
            yield

    def _spied_write_part1(target: Path, data: dict):
        if threading.get_ident() == tid_b_holder["tid"] and str(target.resolve()) == report1_res:
            b_ready_to_write.set()
            assert a_entered_report_lock_attempt.wait(timeout=5.0), (
                "cleanup thread A never attempted out_dir report lock"
            )
        return orig_atomic_write(target, data)

    def _writer_b_part1() -> None:
        tid_b_holder["tid"] = threading.get_ident()
        try:
            receipt_mod._write_frozen_cleanup_report(
                out1,
                {
                    "schema_version": 1,
                    "cleaned_at_utc": "2026-11-28T00:00:00+00:00",
                    "task_id": "H8C-RACE-A",
                    "status": "REFUSED",
                    "reason": "writer_b_protected",
                    "deleted_count": 0,
                    "refused_count": 1,
                    "error_count": 0,
                    "targets": [],
                    "extra_protected_paths": [str(evidence_file)],
                },
            )
        except BaseException as exc:  # pragma: no cover - captured for assertion
            b_errors.append(exc)

    monkeypatch.setattr(task_runner, "_ledger_lock", _spied_lock_part1)
    monkeypatch.setattr(task_runner, "_atomic_write_json", _spied_write_part1)

    t_b1 = threading.Thread(target=_writer_b_part1, daemon=True)
    t_b1.start()
    assert b_ready_to_write.wait(timeout=5.0)

    rep1 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx1["repo"]),
        task_id="H8C-RACE-A",
        out_dir=out1,
        receipt_data=rec1,
        verifier_path=Path(fx1["v_path"]),
        review_path=Path(fx1["r_path"]),
        ledger_path=Path(fx1["led_path"]),
        tracker_path=Path(fx1["trk_path"]),
        extra_protected_paths=[att_prot],
    )
    t_b1.join(timeout=5.0)
    monkeypatch.undo()

    assert not t_b1.is_alive()
    assert not b_errors
    assert evidence_file.is_file(), "Target T was deleted because cleanup read stale frozen-cleanup.json!"
    assert target_t.is_dir()
    assert att_prot.is_file()
    assert Path(fx1["att_src"]).is_dir()
    assert not Path(fx1["run_guard"]).exists()
    assert rep1["status"] == "REFUSED"
    assert rep1["refused_count"] == 2
    assert rep1["deleted_count"] == 1
    targets1 = {str(Path(t["path"]).resolve()): t for t in rep1.get("targets", [])}
    assert targets1[str(target_t.resolve())]["status"] == "REFUSED"
    assert targets1[str(Path(fx1["att_src"]).resolve())]["status"] == "REFUSED"
    fc1 = json.loads((out1 / "frozen-cleanup.json").read_text(encoding="utf-8"))
    saved1 = {str(Path(os.path.abspath(p))) for p in fc1.get("extra_protected_paths", [])}
    assert str(Path(os.path.abspath(att_prot))) in saved1
    assert str(Path(os.path.abspath(evidence_file))) in saved1

    # Part 2: Cleanup A acquires out_dir report lock before reading sibling metadata;
    # writer B signaled right before target discovery must wait until A completes full cycle.
    fx2 = _setup_frozen_cleanup_fixture(tmp_path / "race_b_waits", task_id="H8C-RACE-B")
    out2 = _publish_verified_frozen_fixture(fx2, task_id="H8C-RACE-B")
    rec2 = json.loads((out2 / "receipt.json").read_text(encoding="utf-8"))

    att_prot2 = Path(fx2["att_src"]) / "evidence" / "task-manifest.json"
    att_prot2.parent.mkdir(parents=True, exist_ok=True)
    att_prot2.write_text(json.dumps({"task_id": "H8C-RACE-B"}), encoding="utf-8")
    disp2 = Path(fx2["run_src"]) / "evidence" / "dispositions.json"
    disp2.parent.mkdir(parents=True, exist_ok=True)
    disp2.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    report2_res = str((out2 / "frozen-cleanup.json").resolve())
    orig_discover = receipt_mod._discover_frozen_tree_targets

    timeline: list[tuple[str, str]] = []
    timeline_mu = threading.Lock()
    lock_owner: dict[str, int | None] = {"tid": None, "depth": 0}
    a_at_discover = threading.Event()
    b2_errors: list[BaseException] = []
    tid_b2_holder: dict[str, int | None] = {"tid": None}

    def _tag_for_tid(tid: int) -> str:
        if tid == tid_a:
            return "A"
        if tid == tid_b2_holder["tid"]:
            return "B"
        return "OTHER"

    @contextmanager
    def _spied_lock_part2(lp: Path):
        is_rep = str(lp.resolve()) == report2_res
        tid = threading.get_ident()
        with orig_lock(lp):
            entered_outer = False
            if is_rep:
                with timeline_mu:
                    assert lock_owner["tid"] in (None, tid)
                    lock_owner["tid"] = tid
                    lock_owner["depth"] += 1
                    if lock_owner["depth"] == 1:
                        entered_outer = True
                        timeline.append((_tag_for_tid(tid), "lock_enter"))
            try:
                yield
            finally:
                if is_rep:
                    with timeline_mu:
                        lock_owner["depth"] -= 1
                        if lock_owner["depth"] == 0:
                            lock_owner["tid"] = None
                            if entered_outer:
                                timeline.append((_tag_for_tid(tid), "lock_exit"))

    def _spied_discover_part2(**kwargs: object):
        with timeline_mu:
            assert lock_owner["tid"] == tid_a and lock_owner["depth"] >= 1, (
                "_discover_frozen_tree_targets ran without holding out_dir report lock"
            )
            timeline.append(("A", "discover"))
        a_at_discover.set()
        return orig_discover(**kwargs)  # type: ignore[arg-type]

    def _spied_write_part2(target: Path, data: dict):
        if str(target.resolve()) == report2_res:
            tid = threading.get_ident()
            with timeline_mu:
                assert lock_owner["tid"] == tid and lock_owner["depth"] >= 1
                timeline.append((_tag_for_tid(tid), "write"))
        return orig_atomic_write(target, data)

    def _writer_b_part2() -> None:
        tid_b2_holder["tid"] = threading.get_ident()
        try:
            assert a_at_discover.wait(timeout=5.0)
            receipt_mod._write_frozen_cleanup_report(
                out2,
                {
                    "schema_version": 1,
                    "cleaned_at_utc": "2026-11-28T00:00:00+00:00",
                    "task_id": "H8C-RACE-B",
                    "status": "REFUSED",
                    "reason": "writer_b_late",
                    "deleted_count": 0,
                    "refused_count": 1,
                    "error_count": 0,
                    "targets": [],
                    "extra_protected_paths": [str(disp2)],
                },
            )
        except BaseException as exc:  # pragma: no cover - captured for assertion
            b2_errors.append(exc)

    monkeypatch.setattr(task_runner, "_ledger_lock", _spied_lock_part2)
    monkeypatch.setattr(receipt_mod, "_discover_frozen_tree_targets", _spied_discover_part2)
    monkeypatch.setattr(task_runner, "_atomic_write_json", _spied_write_part2)

    t_b2 = threading.Thread(target=_writer_b_part2, daemon=True)
    t_b2.start()

    rep2 = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=Path(fx2["repo"]),
        task_id="H8C-RACE-B",
        out_dir=out2,
        receipt_data=rec2,
        verifier_path=Path(fx2["v_path"]),
        review_path=Path(fx2["r_path"]),
        ledger_path=Path(fx2["led_path"]),
        tracker_path=Path(fx2["trk_path"]),
        extra_protected_paths=[att_prot2],
    )
    t_b2.join(timeout=5.0)
    monkeypatch.undo()

    assert not t_b2.is_alive()
    assert not b2_errors
    assert rep2["status"] == "REFUSED"
    assert timeline == [
        ("A", "lock_enter"),
        ("A", "discover"),
        ("A", "write"),
        ("A", "lock_exit"),
        ("B", "lock_enter"),
        ("B", "write"),
        ("B", "lock_exit"),
    ]
    fc2 = json.loads((out2 / "frozen-cleanup.json").read_text(encoding="utf-8"))
    saved2 = {str(Path(os.path.abspath(p))) for p in fc2.get("extra_protected_paths", [])}
    assert str(Path(os.path.abspath(att_prot2))) in saved2
    assert str(Path(os.path.abspath(disp2))) in saved2


def test_h8c_retry_refused_repo_junction_does_not_poison_foreign_out_dir(
    tmp_path: Path,
) -> None:
    """H8C P1-H8C-004: Refused junctioned repo_root must not write frozen-cleanup.json into foreign task out_dir."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    def _add_verified_task(repo: Path, tid: str, *, cand_digit: str) -> dict[str, Path]:
        base = str(int(cand_digit) - 1) * 40
        cand = cand_digit * 40
        run_dir = repo / "harness" / "runs" / tid
        att_dir = run_dir / "attempts" / f"a1-{cand[:12]}"
        att_src = att_dir / "frozen" / "topstep-chart-app"
        run_src = run_dir / "frozen" / "topstep-chart-app"
        run_guard = run_dir / "frozen" / "_site_guard"
        for d in (att_src, run_src, run_guard):
            d.mkdir(parents=True, exist_ok=True)
        (att_src / "README.md").write_text(f"{tid} att\n", encoding="utf-8")
        (run_src / "README.md").write_text(f"{tid} run\n", encoding="utf-8")
        (run_guard / "sitecustomize.py").write_text("# guard\n", encoding="utf-8")
        v_path = run_dir / "verifier.json"
        v_path.write_text(json.dumps(_verifier(cand, status="VERIFIED", phase=1)), encoding="utf-8")
        r_path = att_dir / "consolidated-review.json"
        r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")
        (run_dir / "packet.md").write_text(f"- **Root Task ID**: `{tid}`\n", encoding="utf-8")
        led_path = run_dir / "ledger.json"
        led = task_runner.init_or_load_ledger(
            led_path, root_task_id=tid, base_sha=base, budget_usd=6.0
        )
        led["state"] = "VERIFIED"
        led["candidate_sha"] = cand
        task_runner._append_event(led, "G5_VERIFIED", {"candidate_sha": cand})
        task_runner.save_ledger(led_path, led)
        trk_path = run_dir / "g4-tracker.json"
        trk = task_runner.load_g4_tracker(trk_path, task_id=tid)
        trk["completed_attempts"][att_dir.name] = {
            "attempt_dir": str(att_dir),
            "candidate_sha": cand,
            "status": "PASSED",
        }
        task_runner.save_g4_tracker(trk_path, trk)
        out_dir = _publish_verified_frozen_fixture(
            {
                "base": base,
                "cand": cand,
                "att_dir": att_dir,
                "led_path": led_path,
            },
            task_id=tid,
        )
        return {
            "run_dir": run_dir,
            "att_dir": out_dir,
            "att_src": att_src,
            "run_src": run_src,
            "run_guard": run_guard,
            "v_path": v_path,
            "r_path": r_path,
            "led_path": led_path,
            "trk_path": trk_path,
        }

    # Case 1: Direct cleanup_verified_frozen_trees with junctioned repo_root and foreign out_dir in TASK-OTHER
    fx_old = _setup_frozen_cleanup_fixture(tmp_path / "api_case", task_id="TASK-OLD")
    repo = Path(fx_old["repo"])
    out_old = _publish_verified_frozen_fixture(fx_old, task_id="TASK-OLD")
    rec_old = json.loads((out_old / "receipt.json").read_text(encoding="utf-8"))
    disp_old = Path(fx_old["run_src"]) / "evidence" / "dispositions.json"
    disp_old.parent.mkdir(parents=True, exist_ok=True)
    disp_old.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    other = _add_verified_task(repo, "TASK-OTHER", cand_digit="3")
    other_fc_path = other["att_dir"] / "frozen-cleanup.json"
    clean_other_report = {
        "schema_version": 1,
        "cleaned_at_utc": "2026-11-28T00:00:00+00:00",
        "task_id": "TASK-OTHER",
        "status": "SKIPPED",
        "reason": "prior_clean_state",
        "deleted_count": 0,
        "refused_count": 0,
        "error_count": 0,
        "targets": [],
        "extra_protected_paths": [],
    }
    clean_other_text = json.dumps(clean_other_report, indent=2) + "\n"
    other_fc_path.write_text(clean_other_text, encoding="utf-8")

    repo_link = tmp_path / "repo_junction_api"
    _create_dir_link(repo_link, repo)

    rep_poison = receipt_mod.cleanup_verified_frozen_trees(
        repo_root=repo_link,
        task_id="TASK-OLD",
        out_dir=other["att_dir"],
        receipt_data=rec_old,
        verifier_path=Path(fx_old["v_path"]),
        review_path=Path(fx_old["r_path"]),
        ledger_path=Path(fx_old["led_path"]),
        tracker_path=Path(fx_old["trk_path"]),
        extra_protected_paths=[disp_old],
    )
    assert rep_poison["status"] == "REFUSED"
    assert other_fc_path.read_text(encoding="utf-8") == clean_other_text
    assert "TASK-OLD" not in other_fc_path.read_text(encoding="utf-8")

    # Subsequent cleanup retry for TASK-OTHER on real repo_root must still succeed (CLEANED / exit 0)
    rc_other = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(other["att_dir"] / "receipt.json"),
            "--repo-root",
            str(repo),
        ]
    )
    assert rc_other == 0
    fc_other = json.loads(other_fc_path.read_text(encoding="utf-8"))
    assert fc_other["status"] == "CLEANED"
    assert fc_other["deleted_count"] == 3
    assert not other["att_src"].exists()
    assert not other["run_src"].exists()
    assert not other["run_guard"].exists()

    # Case 2: CLI --cleanup-frozen-only for TASK-OLD with junctioned --repo-root and receipt inside TASK-OTHER2
    fx_cli = _setup_frozen_cleanup_fixture(tmp_path / "cli_case", task_id="TASK-OLD")
    repo_cli = Path(fx_cli["repo"])
    out_cli_old = _publish_verified_frozen_fixture(fx_cli, task_id="TASK-OLD")
    disp_cli_old = Path(fx_cli["run_src"]) / "evidence" / "dispositions.json"
    disp_cli_old.parent.mkdir(parents=True, exist_ok=True)
    disp_cli_old.write_text(json.dumps({"dispositions": []}), encoding="utf-8")

    other2 = _add_verified_task(repo_cli, "TASK-OTHER2", cand_digit="5")
    foreign_nested = other2["run_dir"] / "nested_foreign"
    foreign_nested.mkdir(parents=True, exist_ok=True)
    nested_receipt = foreign_nested / "receipt.json"
    nested_receipt.write_text((out_cli_old / "receipt.json").read_text(encoding="utf-8"), encoding="utf-8")
    nested_fc_path = foreign_nested / "frozen-cleanup.json"
    other2_fc_path = other2["att_dir"] / "frozen-cleanup.json"
    other2_fc_path.write_text(clean_other_text.replace("TASK-OTHER", "TASK-OTHER2"), encoding="utf-8")

    repo_cli_link = tmp_path / "repo_junction_cli"
    _create_dir_link(repo_cli_link, repo_cli)

    rc_cli_poison = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(nested_receipt),
            "--dispositions-json",
            str(disp_cli_old),
            "--repo-root",
            str(repo_cli_link),
        ]
    )
    assert rc_cli_poison == 2
    assert not nested_fc_path.exists()
    assert "TASK-OLD" not in other2_fc_path.read_text(encoding="utf-8")

    rc_other2 = receipt_mod.main(
        [
            "--cleanup-frozen-only",
            "--receipt-json",
            str(other2["att_dir"] / "receipt.json"),
            "--repo-root",
            str(repo_cli),
        ]
    )
    assert rc_other2 == 0
    fc_other2 = json.loads(other2_fc_path.read_text(encoding="utf-8"))
    assert fc_other2["status"] == "CLEANED"
    assert fc_other2["deleted_count"] == 3
    assert not other2["att_src"].exists()
    assert not other2["run_src"].exists()
    assert not other2["run_guard"].exists()


def _setup_bugfix_git_repo(
    repo: Path,
    *,
    buggy_impl: str = "def add(a: int, b: int) -> int:\n    return a - b\n",
    fixed_impl: str = "def add(a: int, b: int) -> int:\n    return a + b\n",
) -> tuple[str, str]:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)

    (repo / "calc.py").write_text(buggy_impl, encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base buggy"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    (repo / "calc.py").write_text(fixed_impl, encoding="utf-8")
    tests_dir = repo / "tests"
    tests_dir.mkdir(parents=True, exist_ok=True)
    (tests_dir / "test_bug.py").write_text(
        "from calc import add\n\ndef test_add_regression() -> None:\n    assert add(2, 3) == 5\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand fix"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    return base_sha, cand_sha


def test_receipt_require_frozen_bugfix_reexecutes_red_to_green_end_to_end(tmp_path: Path) -> None:
    """H6-RED-PROOF-REEXEC: evaluate_receipt(..., is_bugfix=True, require_frozen=True) verifies in frozen trees."""
    repo = tmp_path / "repo_ok"
    base_sha, cand_sha = _setup_bugfix_git_repo(repo)
    tree_hash = "c" * 64
    v_data = _verifier(cand_sha, frozen=True)
    v_data["frozen_tree_sha256"] = tree_hash
    r_data = _review(cand_sha)
    r_data["frozen_tree_sha256"] = tree_hash

    cmd = f'"{sys.executable}" -m pytest tests/test_bug.py -q'
    res = evaluate_receipt(
        task_id="H6-POS",
        phase=1,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_data=v_data,
        review_data=r_data,
        is_bugfix=True,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        repo_root=repo,
        require_frozen=True,
    )
    assert res["conclusion"] == "VERIFIED", res
    assert res["gates"]["red_to_green"] == "PASSED"
    assert res["red_proof_verification"]["executed"] is True
    assert res["red_proof_verification"]["overlaid_test_files"] == ["tests/test_bug.py"]


def test_receipt_require_frozen_bugfix_fails_on_forged_red_and_blocks_missing_commands(
    tmp_path: Path,
) -> None:
    """H6-RED-PROOF-REEXEC: require_frozen=True fails on forged RED and blocks missing test commands."""
    repo_forged = tmp_path / "repo_forged"
    base_f, cand_f = _setup_bugfix_git_repo(
        repo_forged,
        buggy_impl="def add(a: int, b: int) -> int:\n    return a + b\n",
        fixed_impl="def add(a: int, b: int) -> int:\n    return a + b\n",
    )
    tree_hash = "d" * 64
    v_f = _verifier(cand_f, frozen=True)
    v_f["frozen_tree_sha256"] = tree_hash
    r_f = _review(cand_f)
    r_f["frozen_tree_sha256"] = tree_hash
    cmd = f'"{sys.executable}" -m pytest tests/test_bug.py -q'

    res_forged = evaluate_receipt(
        task_id="H6-FORGED-RED",
        phase=1,
        base_sha=base_f,
        candidate_sha=cand_f,
        verifier_data=v_f,
        review_data=r_f,
        is_bugfix=True,
        red_proof={
            "red_sha": base_f,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: claimed failure",
            "green_sha": cand_f,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        repo_root=repo_forged,
        require_frozen=True,
    )
    assert res_forged["conclusion"] == "FAILED"
    assert res_forged["gates"]["red_to_green"] == "FAILED"
    assert res_forged["red_proof_verification"]["executed"] is True

    # Missing red_test_command / green_test_command with require_frozen=True must BLOCK
    res_missing_cmds = evaluate_receipt(
        task_id="H6-NO-CMDS",
        phase=1,
        base_sha=base_f,
        candidate_sha=cand_f,
        verifier_data=v_f,
        review_data=r_f,
        is_bugfix=True,
        red_proof={
            "red_sha": base_f,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: claimed failure",
            "green_sha": cand_f,
            "green_exit_code": 0,
        },
        repo_root=repo_forged,
        require_frozen=True,
    )
    assert res_missing_cmds["conclusion"] == "BLOCKED"
    assert res_missing_cmds["gates"]["red_to_green"] == "BLOCKED"
    assert res_missing_cmds["red_proof_verification"]["executed"] is False


def test_receipt_cli_verify_red_proof_flag_runs_reexecution(tmp_path: Path) -> None:
    """H6-RED-PROOF-REEXEC: --verify-red-proof triggers frozen RED->GREEN re-execution even without --require-frozen."""
    repo = tmp_path / "repo_cli"
    base_sha, cand_sha = _setup_bugfix_git_repo(repo)

    v_path = tmp_path / "verifier.json"
    r_path = tmp_path / "review.json"
    red_path = tmp_path / "red.json"
    out_dir = tmp_path / "out_cli"

    v_path.write_text(json.dumps(_verifier(cand_sha)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand_sha)), encoding="utf-8")
    cmd = f'"{sys.executable}" -m pytest tests/test_bug.py -q'
    red_path.write_text(
        json.dumps(
            {
                "red_sha": base_sha,
                "red_exit_code": 1,
                "red_failure_reason": "AssertionError: assert -1 == 5",
                "green_sha": cand_sha,
                "green_exit_code": 0,
                "red_test_command": cmd,
                "green_test_command": cmd,
            }
        ),
        encoding="utf-8",
    )

    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "receipt.py"),
            "--task-id",
            "H6-CLI",
            "--phase",
            "1",
            "--base-sha",
            base_sha,
            "--candidate-sha",
            cand_sha,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--bugfix",
            "--red-proof-json",
            str(red_path),
            "--verify-red-proof",
            "--repo-root",
            str(repo),
            "--out-dir",
            str(out_dir),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    receipt_json = json.loads((out_dir / "receipt.json").read_text(encoding="utf-8"))
    assert receipt_json["conclusion"] == "VERIFIED"
    assert receipt_json["red_proof_verification"]["executed"] is True
    assert receipt_json["red_proof_verification"]["overlaid_test_files"] == ["tests/test_bug.py"]


def test_g5_receipt_blocks_escalate_to_human_ledger(tmp_path: Path) -> None:
    """H5: receipt.py returns BLOCKED (exit 2) on ESCALATE_TO_HUMAN or human_cap_increases_used > 1."""
    from harness.scripts import receipt, task_runner

    base = "1" * 40
    cand = "2" * 40
    escalated_ledger = {
        "schema_version": 2,
        "root_task_id": "H5-ESC-G5",
        "task_id": "H5-ESC-G5-A",
        "packet_version": 2,
        "base_sha": base,
        "candidate_sha": cand,
        "state": "ESCALATE_TO_HUMAN",
        "total_candidates": 6,
        "candidates_in_packet": 1,
        "g4_rounds_total": 2,
        "g4_rounds_in_packet": 1,
        "human_cap_increases_used": 1,
        "g4_invocations_by_sha": {cand: 1},
        "active_g4_reservations": {},
        "budget_limit_usd": 6.0,
        "spent_api_equiv_usd": 0.0,
        "circuit_breakers": dict(task_runner.DEFAULT_CIRCUIT_BREAKERS),
    }

    res = evaluate_receipt(
        task_id="H5-ESC-G5",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        ledger_data=escalated_ledger,
        require_ledger=True,
    )
    assert res["conclusion"] == "BLOCKED"
    assert any("halted in state 'ESCALATE_TO_HUMAN'" in b for b in res["blockers"])

    v_path = tmp_path / "verifier.json"
    r_path = tmp_path / "review.json"
    l_esc_path = tmp_path / "ledger_escalated.json"
    v_path.write_text(json.dumps(_verifier(cand)), encoding="utf-8")
    r_path.write_text(json.dumps(_review(cand)), encoding="utf-8")
    l_esc_path.write_text(json.dumps(escalated_ledger), encoding="utf-8")

    out_esc = tmp_path / "out_esc"
    rc_esc = receipt.main(
        [
            "--task-id",
            "H5-ESC-G5",
            "--phase",
            "1",
            "--base-sha",
            base,
            "--candidate-sha",
            cand,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--ledger",
            str(l_esc_path),
            "--require-ledger",
            "--repo-root",
            str(tmp_path),
            "--out-dir",
            str(out_esc),
        ]
    )
    assert rc_esc == 2
    rec_esc = json.loads((out_esc / "receipt.json").read_text(encoding="utf-8"))
    assert rec_esc["conclusion"] == "BLOCKED"
    assert any("halted in state 'ESCALATE_TO_HUMAN'" in b for b in rec_esc["blockers"])

    # Defense-in-depth: human_cap_increases_used == 2 blocks even if state is READY_FOR_ACCEPTANCE.
    over_cap_ledger = dict(escalated_ledger)
    over_cap_ledger["state"] = "READY_FOR_ACCEPTANCE"
    over_cap_ledger["human_cap_increases_used"] = 2

    res_over = evaluate_receipt(
        task_id="H5-ESC-G5",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data=_review(cand),
        ledger_data=over_cap_ledger,
        require_ledger=True,
    )
    assert res_over["conclusion"] == "BLOCKED"
    assert any("human_cap_increases_used" in b for b in res_over["blockers"])

    l_over_path = tmp_path / "ledger_over_cap.json"
    l_over_path.write_text(json.dumps(over_cap_ledger), encoding="utf-8")
    out_over = tmp_path / "out_over"
    rc_over = receipt.main(
        [
            "--task-id",
            "H5-ESC-G5",
            "--phase",
            "1",
            "--base-sha",
            base,
            "--candidate-sha",
            cand,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--ledger",
            str(l_over_path),
            "--require-ledger",
            "--repo-root",
            str(tmp_path),
            "--out-dir",
            str(out_over),
        ]
    )
    assert rc_over == 2
    rec_over = json.loads((out_over / "receipt.json").read_text(encoding="utf-8"))
    assert rec_over["conclusion"] == "BLOCKED"
    assert any("human_cap_increases_used" in b for b in rec_over["blockers"])


def test_h1_receipt_accepts_verified_unsupported_and_fails_closed_on_spoofed_or_empty_evidence() -> None:
    """H1: UNSUPPORTED non-blocking findings pass only with verified=False; spoofed or empty evidence fails closed."""
    base = "1" * 40
    cand = "2" * 40

    # 1. Valid UNSUPPORTED finding (downgraded by consolidator with reproduction_result.verified == False)
    valid_unsupported = {
        "id": "P1-U1",
        "severity": "high",
        "blocking": False,
        "status": "UNSUPPORTED",
        "title": "Unverified claim",
        "evidence": "backend/app/main.py:10",
        "reproduction_result": {
            "verified": False,
            "kind": None,
            "command": None,
            "exit_code": None,
            "reason": "missing reproduction",
            "output_sha256": None,
        },
    }
    res_ok = evaluate_receipt(
        task_id="H1-REC-1",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data={
            "revision_sha": cand,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "consolidated_findings": [valid_unsupported],
        },
    )
    assert res_ok["conclusion"] == "VERIFIED"
    assert res_ok["review_summary"]["unsupported_findings"] == 1
    assert res_ok["review_summary"]["unresolved_blocking"] == []

    # 2. Spoofed UNSUPPORTED variants must fail closed (FAILED).
    spoofed_cases = [
        {
            "id": "P1-S1",
            "severity": "high",
            "blocking": False,
            "status": "UNSUPPORTED",
            "title": "Missing repro result",
            "evidence": "backend/app/main.py:10",
        },
        {
            "id": "P1-S2",
            "severity": "high",
            "blocking": False,
            "status": "UNSUPPORTED",
            "title": "Forged verified=True",
            "evidence": "backend/app/main.py:10",
            "reproduction_result": {"verified": True, "reason": "actually failed"},
        },
        {
            "id": "P1-S3",
            "severity": "high",
            "blocking": True,
            "status": "UNSUPPORTED",
            "title": "Contradictory blocking=True",
            "evidence": "backend/app/main.py:10",
            "reproduction_result": {"verified": False, "reason": "missing"},
        },
        {
            "id": "P1-S4",
            "severity": "medium",
            "blocking": False,
            "status": "UNSUPPORTED",
            "title": "String boolean verified",
            "evidence": "backend/app/main.py:10",
            "reproduction_result": {"verified": "false"},
        },
    ]
    for idx, spoofed in enumerate(spoofed_cases):
        res_spoof = evaluate_receipt(
            task_id=f"H1-SPOOF-{idx}",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data={
                "revision_sha": cand,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "consolidated_findings": [spoofed],
            },
        )
        assert res_spoof["conclusion"] == "FAILED", f"Spoofed case {spoofed['id']} was not rejected!"
        assert res_spoof["review_summary"]["unresolved_blocking"]

    # 3. Empty or whitespace-only 'evidence' in consolidated_findings -> BLOCKED.
    for bad_ev in ("", "   \t\n ", None):
        res_ev = evaluate_receipt(
            task_id="H1-EMPTY-EV",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data=_review(
                cand,
                findings=[
                    {
                        "id": "P1-E1",
                        "severity": "low",
                        "blocking": False,
                        "status": "OPEN",
                        "title": "Empty evidence",
                        "evidence": bad_ev,
                    }
                ],
            ),
        )
        assert res_ev["conclusion"] == "BLOCKED"
        assert any("evidence" in b.lower() for b in res_ev["blockers"])


def test_h1_v2_receipt_blocks_missing_evidence_and_invalid_reproduction_even_when_unsupported() -> None:
    """H1-v2: Absent 'evidence' or malformed/empty 'reproduction' must BLOCK even on UNSUPPORTED/advisory findings."""
    base = "1" * 40
    cand = "2" * 40

    # 1. Missing 'evidence' key on advisory and UNSUPPORTED findings -> BLOCKED
    missing_ev_cases = [
        {
            "id": "P1-NOEV-ADV",
            "severity": "low",
            "blocking": False,
            "status": "OPEN",
            "title": "Advisory without evidence key",
        },
        {
            "id": "P1-NOEV-UNSUP",
            "severity": "high",
            "blocking": False,
            "status": "UNSUPPORTED",
            "title": "UNSUPPORTED without evidence key",
            "reproduction_result": {"verified": False, "reason": "missing reproduction"},
        },
    ]
    for idx, bad_finding in enumerate(missing_ev_cases):
        res_missing = evaluate_receipt(
            task_id=f"H1-V2-NOEV-{idx}",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data={
                "revision_sha": cand,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "consolidated_findings": [bad_finding],
            },
        )
        assert res_missing["conclusion"] == "BLOCKED"
        assert any("evidence" in b.lower() for b in res_missing["blockers"])

    # 2. Invalid/non-dict/whitespace-command reproduction on UNSUPPORTED finding -> BLOCKED
    bad_repro_values = [
        "pytest tests/test_x.py",
        123,
        {"kind": "bash", "command": "echo hi", "expected_failure_pattern": ""},
        {"kind": "pytest", "command": "", "expected_failure_pattern": ""},
        {"kind": "vitest", "command": "   \t\n ", "expected_failure_pattern": ""},
        {"kind": "static_assert", "expected_failure_pattern": ""},
    ]
    for idx, bad_repro in enumerate(bad_repro_values):
        res_bad_repro = evaluate_receipt(
            task_id=f"H1-V2-REPRO-{idx}",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data={
                "revision_sha": cand,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "consolidated_findings": [
                    {
                        "id": f"P1-BR-{idx}",
                        "severity": "high",
                        "blocking": False,
                        "status": "UNSUPPORTED",
                        "title": "Unsupported with bad reproduction",
                        "evidence": "backend/app/main.py:10",
                        "reproduction": bad_repro,
                        "reproduction_result": {"verified": False, "reason": "invalid"},
                    }
                ],
            },
        )
        assert res_bad_repro["conclusion"] == "BLOCKED"
        assert any("reproduction" in b.lower() for b in res_bad_repro["blockers"])

    # 3. Positive control: UNSUPPORTED finding with valid evidence and valid reproduction -> VERIFIED
    res_valid = evaluate_receipt(
        task_id="H1-V2-OK",
        phase=1,
        base_sha=base,
        candidate_sha=cand,
        verifier_data=_verifier(cand),
        review_data={
            "revision_sha": cand,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "consolidated_findings": [
                {
                    "id": "P1-VALID-U",
                    "severity": "high",
                    "blocking": False,
                    "status": "UNSUPPORTED",
                    "title": "Valid unsupported with failing repro",
                    "evidence": "backend/app/main.py:10",
                    "reproduction": {
                        "kind": "pytest",
                        "command": "pytest tests/test_ok.py -q",
                        "expected_failure_pattern": "AssertionError",
                    },
                    "reproduction_result": {
                        "verified": False,
                        "kind": "pytest",
                        "command": "pytest tests/test_ok.py -q",
                        "exit_code": 0,
                        "reason": "reproduction command passed (exit 0); expected failure",
                        "output_sha256": None,
                    },
                }
            ],
        },
    )
    assert res_valid["conclusion"] == "VERIFIED"


def test_h1_v2_receipt_enforces_strict_reproduction_schema_on_unsupported_and_open() -> None:
    """P1-H1-001 / P2-H1-002: Missing/non-str expected_failure_pattern or extra keys in reproduction must BLOCK."""
    base = "1" * 40
    cand = "2" * 40

    bad_schema_repros = [
        {"kind": "pytest", "command": "pytest tests/test_x.py -q"},
        {"kind": "pytest", "command": "pytest tests/test_x.py -q", "expected_failure_pattern": 123},
        {"kind": "pytest", "command": "pytest tests/test_x.py -q", "expected_failure_pattern": "", "extra": 1},
    ]

    for idx, bad_repro in enumerate(bad_schema_repros):
        # 1. UNSUPPORTED (blocking=False) with invalid reproduction schema -> BLOCKED
        res_unsup = evaluate_receipt(
            task_id=f"H1-SCHEMA-U-{idx}",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data={
                "revision_sha": cand,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "consolidated_findings": [
                    {
                        "id": f"P1-SU-{idx}",
                        "severity": "high",
                        "blocking": False,
                        "status": "UNSUPPORTED",
                        "title": "Unsupported with bad repro schema",
                        "evidence": "backend/app/main.py:10",
                        "reproduction": bad_repro,
                        "reproduction_result": {"verified": False, "reason": "invalid"},
                    }
                ],
            },
        )
        assert res_unsup["conclusion"] == "BLOCKED"
        assert res_unsup["conclusion"] != "VERIFIED"
        assert any("reproduction" in b.lower() for b in res_unsup["blockers"])

        # 2. OPEN (blocking=True) with invalid reproduction schema -> BLOCKED (not merely FAILED)
        res_open = evaluate_receipt(
            task_id=f"H1-SCHEMA-O-{idx}",
            phase=1,
            base_sha=base,
            candidate_sha=cand,
            verifier_data=_verifier(cand),
            review_data={
                "revision_sha": cand,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "CHANGES_REQUESTED",
                "consolidated_findings": [
                    {
                        "id": f"P1-SO-{idx}",
                        "severity": "high",
                        "blocking": True,
                        "status": "OPEN",
                        "title": "Open with bad repro schema",
                        "evidence": "backend/app/main.py:10",
                        "reproduction": bad_repro,
                        "reproduction_result": {"verified": True, "reason": "failed"},
                    }
                ],
            },
        )
        assert res_open["conclusion"] == "BLOCKED"
        assert res_open["conclusion"] != "VERIFIED"
        assert any("reproduction" in b.lower() for b in res_open["blockers"])


def test_h2_receipt_accepts_valid_round2_deferred_backlog_and_round1_without_h2_fields() -> None:
    """H2: Valid Round 2+ DEFERRED_BACKLOG passes G5 and records count; Round 1 without H2 fields still passes."""
    base = "1" * 40
    r1_sha = "2" * 40
    r2_sha = "3" * 40

    # 1. Valid Round 1 PASSED review without H2 keys evaluates normally.
    res_r1 = evaluate_receipt(
        task_id="H2-R1-COMPAT",
        phase=1,
        base_sha=base,
        candidate_sha=r1_sha,
        verifier_data=_verifier(r1_sha),
        review_data=_review(r1_sha),
    )
    assert res_r1["conclusion"] == "VERIFIED"
    assert res_r1["review_summary"]["deferred_backlog_findings"] == 0

    # 2. Valid Round 2+ DEFERRED_BACKLOG with Round 2+ ledger -> VERIFIED.
    r2_review = {
        "revision_sha": r2_sha,
        "passes_completed": 2,
        "independent_contexts": True,
        "review_gate_status": "PASSED",
        "scope_freeze_applied": True,
        "scope_freeze_base_sha": r1_sha,
        "deferred_backlog_count": 1,
        "consolidated_findings": [
            {
                "id": "P1-DEF-1",
                "severity": "high",
                "blocking": False,
                "status": "DEFERRED_BACKLOG",
                "deferred_reason": "outside_round2_fix_diff",
                "title": "Pre-existing bug in untouched module",
                "evidence": "backend/app/untouched.py:12",
                "reproduction": {
                    "kind": "pytest",
                    "command": "pytest tests/test_untouched.py -q",
                    "expected_failure_pattern": "AssertionError",
                },
            }
        ],
    }
    r2_ledger = {
        "schema_version": 2,
        "root_task_id": "H2-R2-OK",
        "task_id": "H2-R2-OK",
        "packet_version": 1,
        "base_sha": base,
        "candidate_sha": r2_sha,
        "state": "READY_FOR_ACCEPTANCE",
        "g4_rounds_total": 2,
        "g4_rounds_in_packet": 2,
        "g4_invocations_by_sha": {r1_sha: 1, r2_sha: 1},
        "total_candidates": 2,
        "candidates_in_packet": 2,
        "spent_api_equiv_usd": 0.1,
        "budget_limit_usd": 6.0,
        "active_g4_reservations": {},
        "events": [
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
            {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
        ],
    }
    res_r2 = evaluate_receipt(
        task_id="H2-R2-OK",
        phase=1,
        base_sha=base,
        candidate_sha=r2_sha,
        verifier_data=_verifier(r2_sha),
        review_data=r2_review,
        ledger_data=r2_ledger,
    )
    assert res_r2["conclusion"] == "VERIFIED"
    assert res_r2["review_summary"]["deferred_backlog_findings"] == 1
    assert res_r2["review_summary"]["unresolved_blocking"] == []


def test_h2_receipt_fails_closed_on_spoofed_or_invalid_deferred_backlog() -> None:
    """H2: Round 1, spoofed scope_freeze metadata, blocking=True, or critical SEC-001/002 DEFERRED_BACKLOG must BLOCK."""
    base = "1" * 40
    r1_sha = "2" * 40
    r2_sha = "3" * 40

    def _base_r2_ledger(g4_pkt: int = 2, events: list[dict] | None = None) -> dict:
        return {
            "schema_version": 2,
            "root_task_id": "H2-GUARD",
            "task_id": "H2-GUARD",
            "packet_version": 1,
            "base_sha": base,
            "candidate_sha": r2_sha,
            "state": "READY_FOR_ACCEPTANCE",
            "g4_rounds_total": g4_pkt,
            "g4_rounds_in_packet": g4_pkt,
            "g4_invocations_by_sha": {r2_sha: 1},
            "total_candidates": 2,
            "candidates_in_packet": 2,
            "spent_api_equiv_usd": 0.1,
            "budget_limit_usd": 6.0,
            "active_g4_reservations": {},
            "events": (
                events
                if events is not None
                else [
                    {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
                    {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
                ]
            ),
        }

    def _deferred_finding(**overrides: object) -> dict:
        item: dict = {
            "id": "P1-DEF",
            "severity": "high",
            "blocking": False,
            "status": "DEFERRED_BACKLOG",
            "title": "Out of diff issue",
            "evidence": "backend/app/untouched.py:10",
            "plan_ref": "F02",
            "reproduction": {
                "kind": "pytest",
                "command": "pytest tests/test_untouched.py -q",
                "expected_failure_pattern": "AssertionError",
            },
        }
        item.update(overrides)
        return item

    # 1. Round 1 ledger (g4_rounds_in_packet == 1) with DEFERRED_BACKLOG -> BLOCKED
    res_r1_blocked = evaluate_receipt(
        task_id="H2-GUARD",
        phase=1,
        base_sha=base,
        candidate_sha=r2_sha,
        verifier_data=_verifier(r2_sha),
        review_data={
            "revision_sha": r2_sha,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [_deferred_finding()],
        },
        ledger_data=_base_r2_ledger(
            g4_pkt=1,
            events=[{"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}}],
        ),
    )
    assert res_r1_blocked["conclusion"] == "BLOCKED"

    # 2. Post-replan forged g4_rounds_in_packet=2 without distinct prior SHA in current packet_version -> BLOCKED
    res_replan_forged = evaluate_receipt(
        task_id="H2-GUARD",
        phase=1,
        base_sha=base,
        candidate_sha=r2_sha,
        verifier_data=_verifier(r2_sha),
        review_data={
            "revision_sha": r2_sha,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [_deferred_finding()],
        },
        ledger_data=_base_r2_ledger(
            g4_pkt=2,
            events=[
                {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
                {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
                {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
            ],
        ),
    )
    assert res_replan_forged["conclusion"] == "BLOCKED"

    # 3. Spoofed review metadata & non-deferrable findings -> BLOCKED
    bad_review_variants = [
        {
            "scope_freeze_applied": False,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [_deferred_finding()],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": None,
            "consolidated_findings": [_deferred_finding()],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r2_sha,
            "consolidated_findings": [_deferred_finding()],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": "bad-sha",
            "consolidated_findings": [_deferred_finding()],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [_deferred_finding(blocking=True)],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [
                _deferred_finding(
                    id="P2-SEC1",
                    severity="critical",
                    title="SEC-001 order placement via /api/Order/place",
                    plan_ref="SEC-001",
                )
            ],
        },
        {
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": r1_sha,
            "consolidated_findings": [
                _deferred_finding(
                    id="P2-SEC2",
                    severity="critical",
                    title="TOPSTEPX_API_KEY exposed in browser localStorage",
                    plan_ref="SEC-002",
                )
            ],
        },
    ]
    for idx, variant in enumerate(bad_review_variants):
        res_bad = evaluate_receipt(
            task_id="H2-GUARD",
            phase=1,
            base_sha=base,
            candidate_sha=r2_sha,
            verifier_data=_verifier(r2_sha),
            review_data={
                "revision_sha": r2_sha,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                **variant,
            },
            ledger_data=_base_r2_ledger(),
        )
        assert res_bad["conclusion"] == "BLOCKED", f"Variant {idx} was not BLOCKED: {res_bad}"


def test_h2_round2_receipt_blocks_missing_repro_empty_events_and_csrf_secret_leak() -> None:
    """H2 round 2: enforce non-null reproduction, positive ledger G4 SHA proof, and CSRF+secret rejection."""
    base = "1" * 40
    r1_sha = "2" * 40
    r2_sha = "3" * 40
    other_sha = "4" * 40

    def _valid_deferred(**overrides: object) -> dict:
        item: dict = {
            "id": "P1-DEF-H2",
            "severity": "high",
            "blocking": False,
            "status": "DEFERRED_BACKLOG",
            "title": "Untouched bug",
            "evidence": "backend/app/untouched.py:15",
            "plan_ref": "F02",
            "reproduction": {
                "kind": "pytest",
                "command": "pytest tests/test_untouched.py -q",
                "expected_failure_pattern": "AssertionError",
            },
        }
        item.update(overrides)
        return item

    def _r2_review(findings: list[dict], sf_base: str = r1_sha) -> dict:
        return {
            "revision_sha": r2_sha,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "scope_freeze_applied": True,
            "scope_freeze_base_sha": sf_base,
            "consolidated_findings": findings,
        }

    def _ledger(events: list[dict], *, pv: int = 1, g4_pkt: int = 2) -> dict:
        return {
            "schema_version": 2,
            "root_task_id": "H2-NEG",
            "task_id": "H2-NEG",
            "packet_version": pv,
            "base_sha": base,
            "candidate_sha": r2_sha,
            "state": "READY_FOR_ACCEPTANCE",
            "g4_rounds_total": g4_pkt,
            "g4_rounds_in_packet": g4_pkt,
            "g4_invocations_by_sha": {r2_sha: 1},
            "total_candidates": 2,
            "candidates_in_packet": 2,
            "spent_api_equiv_usd": 0.1,
            "budget_limit_usd": 6.0,
            "active_g4_reservations": {},
            "events": events,
        }

    valid_events = [
        {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
        {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
    ]

    # 1. DEFERRED_BACKLOG missing 'reproduction' key or 'reproduction': None -> BLOCKED
    no_repro_key = _valid_deferred()
    no_repro_key.pop("reproduction")
    for bad_finding in (no_repro_key, _valid_deferred(reproduction=None)):
        res = evaluate_receipt(
            task_id="H2-NEG",
            phase=1,
            base_sha=base,
            candidate_sha=r2_sha,
            verifier_data=_verifier(r2_sha),
            review_data=_r2_review([bad_finding]),
            ledger_data=_ledger(valid_events),
        )
        assert res["conclusion"] == "BLOCKED"
        assert any("reproduction" in b.lower() for b in res["blockers"])

    # 2. g4_rounds_in_packet=2 without positive prior G4 SHA proof in current packet_version -> BLOCKED
    bad_ledgers = [
        _ledger([]),
        _ledger([{"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": "bad-sha"}}]),
        _ledger([{"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}}]),
        _ledger(valid_events, pv=2),  # packet_version=2 missing REPLAN_APPLIED for pv=2
        _ledger(
            [
                {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": other_sha}},
                {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
            ]
        ),  # scope_freeze_base_sha=r1_sha not in valid prior G4 SHAs for packet
    ]
    for idx, bad_led in enumerate(bad_ledgers):
        res_led = evaluate_receipt(
            task_id="H2-NEG",
            phase=1,
            base_sha=base,
            candidate_sha=r2_sha,
            verifier_data=_verifier(r2_sha),
            review_data=_r2_review([_valid_deferred()]),
            ledger_data=bad_led,
        )
        assert res_led["conclusion"] == "BLOCKED", f"Bad ledger {idx} was not BLOCKED: {res_led}"

    # 3. Critical CSRF + access token leak marked DEFERRED_BACKLOG -> BLOCKED (not VERIFIED)
    csrf_secret_finding = _valid_deferred(
        id="P2-CSRF-TOK",
        severity="critical",
        category="security",
        plan_ref="F01",
        title="CSRF errors expose access tokens in browser responses",
    )
    res_csrf = evaluate_receipt(
        task_id="H2-NEG",
        phase=1,
        base_sha=base,
        candidate_sha=r2_sha,
        verifier_data=_verifier(r2_sha),
        review_data=_r2_review([csrf_secret_finding]),
        ledger_data=_ledger(valid_events),
    )
    assert res_csrf["conclusion"] == "BLOCKED"
    assert res_csrf["conclusion"] != "VERIFIED"

    # 4. Positive control: G4_BLOCKED in current packet_version=2 after REPLAN_APPLIED -> VERIFIED
    res_ok = evaluate_receipt(
        task_id="H2-NEG",
        phase=1,
        base_sha=base,
        candidate_sha=r2_sha,
        verifier_data=_verifier(r2_sha),
        review_data=_r2_review([_valid_deferred()]),
        ledger_data=_ledger(
            [
                {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": other_sha}},
                {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
                {"kind": "G4_BLOCKED", "detail": {"candidate_sha": r1_sha}},
                {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
            ],
            pv=2,
        ),
    )
    assert res_ok["conclusion"] == "VERIFIED"

    # 5. P1-H2-002 / P2-H2-002 negative control: G4_INVOCATION_RESERVED never proves a prior completed G4 round -> BLOCKED
    for res_ledger in (
        _ledger(
            [
                {"kind": "G4_INVOCATION_RESERVED", "detail": {"candidate_sha": r1_sha}},
                {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
            ],
            pv=1,
        ),
        _ledger(
            [
                {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": other_sha}},
                {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
                {"kind": "G4_INVOCATION_RESERVED", "detail": {"candidate_sha": r1_sha}},
                {"kind": "G4_PASSED", "detail": {"candidate_sha": r2_sha}},
            ],
            pv=2,
        ),
    ):
        res_reserved = evaluate_receipt(
            task_id="H2-NEG",
            phase=1,
            base_sha=base,
            candidate_sha=r2_sha,
            verifier_data=_verifier(r2_sha),
            review_data=_r2_review([_valid_deferred()]),
            ledger_data=res_ledger,
        )
        assert res_reserved["conclusion"] == "BLOCKED"
        assert res_reserved["conclusion"] != "VERIFIED"













def test_t25_receipt_refuses_qualified_false_and_accepts_legacy_report(tmp_path: Path) -> None:
    """Slice 3 (T25): receipt.py refuses qualified=false reports (e.g. --consolidate-only) while accepting legacy reports."""
    from harness.scripts import receipt

    sha = "a" * 40
    legacy_report = {
        "revision_sha": sha,
        "passes_completed": 2,
        "independent_contexts": True,
        "review_gate_status": "PASSED",
        "consolidated_findings": [],
    }
    st_legacy, errs_legacy, _ = receipt._evaluate_review_gate(legacy_report, sha, None, tmp_path)
    assert st_legacy == "PASSED", errs_legacy

    unqualified = dict(legacy_report, qualified=False)
    st_unq, errs_unq, _ = receipt._evaluate_review_gate(unqualified, sha, None, tmp_path)
    assert st_unq == "BLOCKED"
    assert any("qualified=false" in e for e in errs_unq)
