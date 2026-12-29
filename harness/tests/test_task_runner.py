"""Tests for task_runner.py durable ledger, circuit breakers, and budget accounting."""

from __future__ import annotations

import concurrent.futures
import json
import math
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest

from harness.scripts import brief_gate, task_runner
from harness.scripts.schema_utils import run_managed_cmd


def _git(cwd: Path, *args: str) -> str:
    git_bin = shutil.which("git") or "git"
    proc = run_managed_cmd([git_bin, *args], cwd=cwd, timeout_sec=30.0)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr}")
    return proc.stdout.strip()


def _setup_repo_with_valid_packet(
    root: Path,
    *,
    root_task_id: str = "T-RUN-01",
    packet_version: int = 1,
    budget_usd: float = 6.0,
) -> tuple[str, Path, Path]:
    if not (root / ".git").exists():
        _git(root, "init")
        _git(root, "config", "user.email", "test@example.com")
        _git(root, "config", "user.name", "Test User")
        prompt = (
            root
            / ".agents"
            / "skills"
            / "slp-orchestrator"
            / "references"
            / "peer-system-prompt.md"
        )
        prompt.parent.mkdir(parents=True, exist_ok=True)
        prompt.write_text("# Peer\nRead-only.\n", encoding="utf-8")

        owned = root / "backend" / "app" / "feature.py"
        owned.parent.mkdir(parents=True, exist_ok=True)
        owned.write_text("VALUE = 1\n", encoding="utf-8")

        denied = root / "backend" / "app" / "protected.py"
        denied.write_text("SECRET = 1\n", encoding="utf-8")

        _git(root, "add", ".")
        _git(root, "commit", "-m", "base")

    base_sha = _git(root, "rev-parse", "HEAD")
    pkt = root / f"packet_v{packet_version}.md"
    pkt.write_text(
        "\n".join(
            [
                f"# Task Packet: `{root_task_id}`",
                "",
                f"- **Root Task ID**: `{root_task_id}`",
                f"- **Task ID**: `{root_task_id}`",
                f"- **Packet Version**: `{packet_version}`",
                "- **Phase**: `1`",
                "- **Audit Refs**: `None`",
                f"- **Base SHA**: `{base_sha}`",
                "- **Is Bugfix**: `No`",
                "- **Risk Tags**: `None`",
                f"- **Budget USD**: `{budget_usd:.2f}`",
                "",
                "## 1. Outcome & Behavioral Contract",
                "Update feature.py value.",
                "",
                "## 2. Write Scope & Do-Not-Touch",
                "- **Owned Paths (may create/edit)**:",
                "  - `backend/app/feature.py` (modify)",
                "- **Denied Paths**:",
                "  - `backend/app/protected.py`",
                "  - `../lightweight-charts/**`",
                "",
                "## 3. Acceptance & Test Contract",
                '- "When feature runs, if wrong value, test fails at assert VALUE == 2."',
                "",
                "## 4. Required Local Checks",
                "- `pytest backend/tests -q`",
                "",
            ]
        ),
        encoding="utf-8",
    )
    readiness = root / f"readiness_v{packet_version}.json"
    rc = brief_gate.main(
        ["--packet", str(pkt), "--repo-root", str(root), "--out", str(readiness)]
    )
    assert rc == 0
    return base_sha, pkt, readiness


def test_atomic_ledger_write_preserves_prior_file_and_root_id(tmp_path: Path) -> None:
    """Failed serialization keeps prior ledger intact; mismatched root_task_id is rejected."""
    ledger_path = tmp_path / "runs" / "T-ATOMIC" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-ATOMIC",
        base_sha="1" * 40,
        budget_usd=6.0,
    )
    original_bytes = ledger_path.read_bytes()

    broken = dict(ledger)
    broken["bad_obj"] = {1, 2, 3}
    with pytest.raises(TypeError):
        task_runner.save_ledger(ledger_path, broken)
    assert ledger_path.read_bytes() == original_bytes

    with pytest.raises(ValueError, match="Root task mismatch"):
        task_runner.init_or_load_ledger(ledger_path, root_task_id="T-OTHER")


def test_check_dispatch_blocks_stale_packet_and_excluded_models(tmp_path: Path) -> None:
    """Edited packet.md after readiness.json and excluded models must block dispatch (rc=2)."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path)
    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )

    # Excluded / opaque model -> BLOCKED (rc=2)
    rc_model = task_runner.main(
        [
            "check-dispatch",
            "--ledger",
            str(ledger_path),
            "--readiness",
            str(readiness),
            "--packet",
            str(pkt),
            "--peer-model",
            "flash",
            "--repo-root",
            str(tmp_path),
        ]
    )
    assert rc_model == 2
    assert task_runner.load_ledger(ledger_path)["state"] == "BLOCKED"

    # Reset to fresh ledger and verify stale packet.md blocks with BLOCKED_BRIEF
    ledger_path2 = tmp_path / "ledger2.json"
    task_runner.init_or_load_ledger(
        ledger_path2,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    pkt.write_text(pkt.read_text(encoding="utf-8") + "\n# Tampered\n", encoding="utf-8")
    rc_stale = task_runner.main(
        [
            "check-dispatch",
            "--ledger",
            str(ledger_path2),
            "--readiness",
            str(readiness),
            "--packet",
            str(pkt),
            "--peer-model",
            "gemini-helium-high",
            "--repo-root",
            str(tmp_path),
        ]
    )
    state = task_runner.load_ledger(ledger_path2)["state"]
    assert state == "BLOCKED_BRIEF"
    assert rc_stale == 2


@pytest.mark.parametrize("signal", ["BLOCKED", "REOPEN_REQUEST", "DEPENDENCY_REQUEST"])
def test_peer_escalations_route_to_needs_replan_without_candidate_increment(
    tmp_path: Path,
    signal: str,
) -> None:
    """Peer escalations transition to NEEDS_REPLAN with zero failure counter increments."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path)
    ledger_path = tmp_path / f"ledger_{signal}.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    ok, _, rc, _ = task_runner.check_dispatch(
        ledger_path, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok and rc == 0

    outcome, ledger, rec_rc = task_runner.record_peer_outcome(
        ledger_path,
        signal=signal,
        signal_payload={"evidence": "feature.py:1", "reason": "needs replan"},
        repo_root=tmp_path,
    )
    assert rec_rc == 0
    assert outcome == signal
    assert ledger["state"] == "NEEDS_REPLAN"
    assert ledger["candidates_in_packet"] == 0
    assert ledger["total_candidates"] == 0
    assert ledger["consecutive_failed_candidates"] == 0

    # Automatic Peer retry is forbidden from NEEDS_REPLAN until Coordinator replans
    ok_retry, _, rc_retry, _ = task_runner.check_dispatch(
        ledger_path, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_retry and rc_retry == 2


def test_zero_token_startup_error_allows_one_retry_then_blocks_infra(tmp_path: Path) -> None:
    """0-token startup error classifies as INFRA_STARTUP_ERROR, allows 1 retry, then blocks."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path)
    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    ok, _, _, _ = task_runner.check_dispatch(
        ledger_path, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok

    first_outcome, l1, rc1 = task_runner.record_peer_outcome(
        ledger_path,
        status="ERROR",
        exit_code=1,
        total_tokens=0,
        error_message="failed to start conversation: backend returned an empty conversation id",
        repo_root=tmp_path,
    )
    assert first_outcome == "INFRA_STARTUP_ERROR"
    assert rc1 == 0
    assert l1["state"] == "ACTIVE_PEER_G1"
    assert l1["transient_retries_in_stage"] == 1
    assert l1["total_candidates"] == 0
    assert l1["consecutive_failed_candidates"] == 0

    _, l2, rc2 = task_runner.record_peer_outcome(
        ledger_path,
        status="ERROR",
        exit_code=1,
        total_tokens=0,
        error_message="failed to start conversation: backend returned an empty conversation id",
        repo_root=tmp_path,
    )
    second_state = l2["state"]
    assert second_state == "BLOCKED_INFRA"
    assert rc2 == 2


def test_scope_violation_circuit_breakers_and_replan_durability(tmp_path: Path) -> None:
    """Enforce 2-fail reassess, 1-auto-replan, and 6-total-candidate breakers across restarts."""
    base_sha, pkt1, readiness1 = _setup_repo_with_valid_packet(tmp_path, packet_version=1)
    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=10.0,
    )

    # Candidate 1: touches denied file -> SCOPE_VIOLATION (1st failure, still ACTIVE_PEER_G1)
    ok_d1, _, _, _ = task_runner.check_dispatch(
        ledger_path, readiness1, pkt1, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok_d1
    (tmp_path / "backend" / "app" / "protected.py").write_text("SECRET = 2\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/protected.py")
    _git(tmp_path, "commit", "-m", "bad scope")
    c1 = _git(tmp_path, "rev-parse", "HEAD")

    out1, l1, rc1 = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=c1,
        readiness_path=readiness1,
        packet_path=pkt1,
        base_sha=base_sha,
        repo_root=tmp_path,
    )
    assert out1 == "SCOPE_VIOLATION"
    assert rc1 == 1
    assert l1["state"] == "ACTIVE_PEER_G1"
    assert l1["candidate_sha"] is None
    assert l1["total_candidates"] == 1
    assert l1["consecutive_failed_candidates"] == 1

    # Candidate 2: valid scope, fails at G3 -> consecutive_failed_candidates == 2 -> NEEDS_REPLAN
    _git(tmp_path, "reset", "--hard", base_sha)
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "valid scope cand 2")
    c2 = _git(tmp_path, "rev-parse", "HEAD")

    out2, l2, rc2 = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=c2,
        readiness_path=readiness1,
        packet_path=pkt1,
        base_sha=base_sha,
        repo_root=tmp_path,
    )
    assert out2 == "CANDIDATE_READY"
    assert rc2 == 0
    assert l2["candidate_sha"] == c2
    assert l2["state"] == "VERIFY_FROZEN_G3"

    lg3, rc_g3 = task_runner.record_gate_outcome(
        ledger_path, gate="G3", outcome="FAILED", candidate_sha=c2
    )
    assert rc_g3 == 1
    assert lg3["state"] == "NEEDS_REPLAN"
    assert lg3["consecutive_failed_candidates"] == 2
    assert lg3["total_candidates"] == 2

    # Apply auto-replan #1 (packet_version=2): preserves total_candidates=2, resets per-packet
    _git(tmp_path, "reset", "--hard", base_sha)
    b2, pkt2, readiness2 = _setup_repo_with_valid_packet(tmp_path, packet_version=2)
    l_rep1, rc_rep1, _ = task_runner.record_replan(ledger_path, readiness2, packet_path=pkt2)
    assert rc_rep1 == 0
    assert l_rep1["auto_replans_used"] == 1
    assert l_rep1["total_candidates"] == 2
    assert l_rep1["candidates_in_packet"] == 0
    assert l_rep1["consecutive_failed_candidates"] == 0
    assert l_rep1["state"] == "ACTIVE_PEER_G1"

    # Attempt auto-replan #2 when NOT in NEEDS_REPLAN / auto-replan exhausted -> rejected (rc=2)
    b3, pkt3, readiness3 = _setup_repo_with_valid_packet(tmp_path, packet_version=3)
    l_rep2, rc_rep2, _ = task_runner.record_replan(
        ledger_path, readiness3, packet_path=pkt3, human_approved=False
    )
    assert rc_rep2 == 2
    assert l_rep2["state"] == "ACTIVE_PEER_G1"

    # Human-approved replan resumes, then hitting 6 total_candidates triggers PAUSED_BUDGET
    l_hum, rc_hum, _ = task_runner.record_replan(
        ledger_path, readiness3, packet_path=pkt3, human_approved=True
    )
    assert rc_hum == 0 and l_hum["state"] == "ACTIVE_PEER_G1"
    active_base = b3
    active_pkt = pkt3
    active_readiness = readiness3
    for idx in range(3, 7):
        (tmp_path / "backend" / "app" / "feature.py").write_text(
            f"VALUE = {idx}\n", encoding="utf-8"
        )
        _git(tmp_path, "add", "backend/app/feature.py")
        _git(tmp_path, "commit", "-m", f"cand {idx}")
        c_sha = _git(tmp_path, "rev-parse", "HEAD")
        _, _, _ = task_runner.record_peer_outcome(
            ledger_path,
            signal="CANDIDATE_READY",
            candidate_sha=c_sha,
            readiness_path=active_readiness,
            packet_path=active_pkt,
            base_sha=active_base,
            repo_root=tmp_path,
        )
        _, rc_p3 = task_runner.record_gate_outcome(
            ledger_path, gate="G3", outcome="PASSED", candidate_sha=c_sha
        )
        assert rc_p3 == 0
        l_fail, rc_fail = task_runner.record_gate_outcome(
            ledger_path, gate="G4", outcome="CHANGES_REQUESTED", candidate_sha=c_sha
        )
        if idx == 4:
            assert l_fail["state"] == "NEEDS_REPLAN"
            b4, pkt4, readiness4 = _setup_repo_with_valid_packet(tmp_path, packet_version=4)
            # 2nd auto-replan from NEEDS_REPLAN when auto_replans_used==1 -> PAUSED_BUDGET
            l_pause, rc_pause, _ = task_runner.record_replan(
                ledger_path, readiness4, packet_path=pkt4, human_approved=False
            )
            assert rc_pause == 2 and l_pause["state"] == "PAUSED_BUDGET"
            l_hum2, rc_hum2, _ = task_runner.record_replan(
                ledger_path, readiness4, packet_path=pkt4, human_approved=True
            )
            assert rc_hum2 == 0 and l_hum2["state"] == "ACTIVE_PEER_G1"
            assert l_hum2["total_candidates"] == 4
            active_base = b4
            active_pkt = pkt4
            active_readiness = readiness4
        if idx == 6:
            assert rc_fail == 2
            assert l_fail["total_candidates"] == 6
            assert l_fail["state"] == "PAUSED_BUDGET"
            assert b2 == base_sha


def test_cumulative_usage_dedup_and_80_100_budget_reservation(tmp_path: Path) -> None:
    """Cumulative conversation_id counters bill only positive deltas and enforce 80%/100%."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, budget_usd=6.0)
    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )

    # Turn 1 (gemini-4-neon: $3/1M input, $15/1M output+thinking, $0.30/1M cache)
    # 1,000,000 input -> $3.00
    l1, d1, rc1 = task_runner.record_usage(
        ledger_path,
        model="gemini-4-neon-high",
        input_tokens=1_000_000,
        output_tokens=0,
        thinking_tokens=0,
        cache_read_tokens=0,
        conversation_id="conv-abc",
        counter_mode="cumulative",
    )
    assert rc1 == 0
    assert d1 == pytest.approx(3.0)
    assert l1["spent_api_equiv_usd"] == pytest.approx(3.0)
    assert l1["budget_warning"] is False

    # Turn 2 cumulative on same conv-abc: 1.5M input, 0.1M output -> delta 0.5M in + 0.1M out
    # Expected delta = $1.50 + $1.50 = $3.00? Wait: keep under $6.00 to test 80% ($4.80) first:
    # Use 1.2M input (+0.2M = $0.60) + 0.08M output ($1.20) -> delta $1.80 -> total $4.80 (80%!)
    l2, d2, rc2 = task_runner.record_usage(
        ledger_path,
        model="gemini-4-neon-high",
        input_tokens=1_200_000,
        output_tokens=80_000,
        thinking_tokens=0,
        cache_read_tokens=0,
        conversation_id="conv-abc",
        counter_mode="cumulative",
    )
    assert rc2 == 0
    assert d2 == pytest.approx(1.80)
    assert l2["spent_api_equiv_usd"] == pytest.approx(4.80)
    assert l2["budget_warning"] is True

    # Replay same cumulative totals -> 0.00 delta billed
    l3, d3, rc3 = task_runner.record_usage(
        ledger_path,
        model="gemini-4-neon-high",
        input_tokens=1_200_000,
        output_tokens=80_000,
        conversation_id="conv-abc",
        counter_mode="cumulative",
    )
    assert rc3 == 0 and d3 == pytest.approx(0.0)
    assert l3["spent_api_equiv_usd"] == pytest.approx(4.80)

    # Atomic reservation within remaining ($4.80 + $1.00 = $5.80 <= $6.00) succeeds
    ok_res, l_res, rc_res = task_runner.reserve_budget(ledger_path, "pass1", 1.00)
    assert ok_res and rc_res == 0
    assert l_res["active_reservations"]["pass1"] == pytest.approx(1.00)

    # Reservation exceeding 100% ($5.80 + $0.50 = $6.30 > $6.00) rejects & sets PAUSED_BUDGET
    ok_over, l_over, rc_over = task_runner.reserve_budget(ledger_path, "pass2", 0.50)
    assert not ok_over and rc_over == 2
    assert l_over["state"] == "PAUSED_BUDGET"
    assert "pass2" not in l_over["active_reservations"]

    # Release pass1 lowers reserved back to 0
    l_rel = task_runner.release_reservation(ledger_path, "pass1")
    assert l_rel["active_reservations"] == {}


def test_wall_clock_deadline_and_managed_subprocess_timeout(tmp_path: Path) -> None:
    """Expired root_task_wall_clock pauses dispatch; managed stage kills timed-out subprocess."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path)
    ledger_path = tmp_path / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    ledger["created_at_utc"] = (datetime.now(UTC) - timedelta(seconds=6000)).isoformat()
    task_runner.save_ledger(ledger_path, ledger)

    ok, l_exp, rc_exp, _ = task_runner.check_dispatch(
        ledger_path, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok and rc_exp == 2
    assert l_exp["state"] == "PAUSED_BUDGET"

    with pytest.raises(subprocess.TimeoutExpired):
        task_runner.run_managed_stage_cmd(
            "brief_generation",
            [sys.executable, "-c", "import time; time.sleep(5)"],
            timeout_override=0.2,
        )


def test_p2_001_002_003_state_preconditions_and_path_normalization(tmp_path: Path) -> None:
    """P2-001/002/003: Enforce dotfile normalization, state preconditions, and G5 SHA."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path)
    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-RUN-01",
        base_sha=base_sha,
        budget_usd=6.0,
    )

    # P2-001: leading dot on .env / .agents must NOT be stripped by normalization
    scope_errs = task_runner._check_write_scope(
        [".env.local"],
        ["backend/app/feature.py"],
        [".env*"],
    )
    assert scope_errs and any("Forbidden secret env" in e or "Denied" in e for e in scope_errs)

    # P2-003: record_peer_outcome must fail while still in INTAKE_G0 (before check_dispatch)
    with pytest.raises(ValueError, match="ACTIVE_PEER_G1"):
        task_runner.record_peer_outcome(
            ledger_path,
            signal="CANDIDATE_READY",
            candidate_sha="2" * 40,
            readiness_path=readiness,
            packet_path=pkt,
            repo_root=tmp_path,
        )

    # P2-002: G3/G4/G5 from INTAKE_G0 must return rc=2 and leave state untouched
    l_bad_gate, rc_bad_gate = task_runner.record_gate_outcome(
        ledger_path, gate="G5", outcome="VERIFIED", candidate_sha="2" * 40
    )
    assert rc_bad_gate == 2
    assert l_bad_gate["state"] == "INTAKE_G0"

    # Dispatch -> CANDIDATE_READY -> G3 PASSED -> G4 PASSED -> G5 VERIFIED
    ok, _, rc_d, _ = task_runner.check_dispatch(
        ledger_path, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok and rc_d == 0

    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 99\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "good cand")
    cand_sha = _git(tmp_path, "rev-parse", "HEAD")

    # P2-003: diverged base_sha must be rejected
    with pytest.raises(ValueError, match="diverges from readiness"):
        task_runner.record_peer_outcome(
            ledger_path,
            signal="CANDIDATE_READY",
            candidate_sha=cand_sha,
            readiness_path=readiness,
            packet_path=pkt,
            base_sha="9" * 40,
            repo_root=tmp_path,
        )

    out_c, l_c, rc_c = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=cand_sha,
        readiness_path=readiness,
        packet_path=pkt,
        repo_root=tmp_path,
    )
    assert out_c == "CANDIDATE_READY" and rc_c == 0
    assert l_c["state"] == "VERIFY_FROZEN_G3"

    # G4 cannot run before G3 passes
    l_skip_g3, rc_skip = task_runner.record_gate_outcome(
        ledger_path, gate="G4", outcome="PASSED", candidate_sha=cand_sha
    )
    assert rc_skip == 2 and l_skip_g3["state"] == "VERIFY_FROZEN_G3"

    l_g3, rc_g3 = task_runner.record_gate_outcome(
        ledger_path, gate="G3", outcome="PASSED", candidate_sha=cand_sha
    )
    assert rc_g3 == 0 and l_g3["state"] == "REVIEW_FROZEN_G4"

    l_g4, rc_g4 = task_runner.record_gate_outcome(
        ledger_path, gate="G4", outcome="PASSED", candidate_sha=cand_sha
    )
    assert rc_g4 == 0 and l_g4["state"] == "READY_FOR_ACCEPTANCE"

    # G5 without candidate_sha or mismatched SHA must NOT transition to VERIFIED
    l_no_sha, rc_no_sha = task_runner.record_gate_outcome(
        ledger_path, gate="G5", outcome="VERIFIED", candidate_sha=None
    )
    assert rc_no_sha == 2 and l_no_sha["state"] == "READY_FOR_ACCEPTANCE"

    l_g5, rc_g5 = task_runner.record_gate_outcome(
        ledger_path, gate="G5", outcome="VERIFIED", candidate_sha=cand_sha
    )
    assert rc_g5 == 0 and l_g5["state"] == "VERIFIED"

    # Neither human_approved=False nor human_approved=True can overwrite VERIFIED
    _, pkt2, r2 = _setup_repo_with_valid_packet(tmp_path, packet_version=2)
    l_rep_v, rc_rep_v, _ = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True
    )
    assert rc_rep_v == 2 and l_rep_v["state"] == "VERIFIED"


def test_p2_005_006_concurrent_reservations_and_nan_bool_guards(tmp_path: Path) -> None:
    """P2-005/006: Concurrent reserve_budget never exceeds 100%; NaN/Inf/bool rejected."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, budget_usd=5.0)
    ledger_path = tmp_path / "ledger.json"

    bad_bool_true: object = True
    bad_bool_false: object = False
    with pytest.raises(ValueError):
        task_runner.init_or_load_ledger(
            ledger_path,
            root_task_id="T-BAD",
            base_sha=base_sha,
            budget_usd=bad_bool_true,  # non-numeric bool
        )
    with pytest.raises(ValueError):
        task_runner.init_or_load_ledger(
            ledger_path, root_task_id="T-BAD", base_sha=base_sha, budget_usd=math.nan
        )

    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-CONC", base_sha=base_sha, budget_usd=5.0
    )
    with pytest.raises(ValueError):
        task_runner.reserve_budget(ledger_path, "bad-inf", math.inf)
    with pytest.raises(ValueError):
        task_runner.reserve_budget(ledger_path, "bad-bool", bad_bool_false)

    # 8 concurrent workers each trying to reserve $1.00 against $5.00 budget -> max 5 succeed
    def _worker(idx: int) -> bool:
        ok, _, _ = task_runner.reserve_budget(ledger_path, f"worker-{idx}", 1.0)
        return ok

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_worker, range(8)))

    final_ledger = task_runner.load_ledger(ledger_path)
    total_reserved = sum(final_ledger["active_reservations"].values())
    assert sum(1 for r in results if r) == 5
    assert total_reserved == pytest.approx(5.0)
    assert total_reserved <= 5.0
    assert final_ledger["state"] == "PAUSED_BUDGET"

    # P2-002: auto-replan (human_approved=False) must NOT overwrite PAUSED_BUDGET
    _, pkt2, r2 = _setup_repo_with_valid_packet(tmp_path, packet_version=2)
    l_refuse, rc_refuse, _ = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=False
    )
    assert rc_refuse == 2
    assert l_refuse["state"] == "PAUSED_BUDGET"


def test_p1_001_003_004_005_006_007_hardening(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover 0-token BLOCKED stderr, prose signal, crash, exact scope, policy, idempotency."""
    base_sha, pkt, readiness = _setup_repo_with_valid_packet(tmp_path, budget_usd=3.0)

    # P1-006: root_task_id path traversal rejected
    with pytest.raises(ValueError, match="Invalid root_task_id"):
        task_runner.default_ledger_path("../escape", repo_root=tmp_path)

    # P1-003: exact owned-file match rejects parent/prefix paths
    scope_errs = task_runner._check_write_scope(
        ["backend/app"],
        ["backend/app/feature.py"],
        ["**/secret.py"],
    )
    assert scope_errs and any("outside Owned Paths" in e for e in scope_errs)
    glob_errs = task_runner._check_write_scope(
        ["secret.py"],
        ["secret.py"],
        ["**/secret.py"],
    )
    assert glob_errs and any("Denied Paths" in e for e in glob_errs)

    ledger_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=3.0
    )

    # P1-005: idempotent reservation_id does not double-count on retry
    ok1, l_d1, rc_d1, _ = task_runner.check_dispatch(
        ledger_path,
        readiness,
        pkt,
        "gemini-helium-high",
        repo_root=tmp_path,
        reserve_usd=2.0,
        reservation_id="peer-r1",
    )
    assert ok1 and rc_d1 == 0
    assert l_d1["active_reservations"]["peer-r1"] == pytest.approx(2.0)
    ok2, l_d2, rc_d2, _ = task_runner.check_dispatch(
        ledger_path,
        readiness,
        pkt,
        "gemini-helium-high",
        repo_root=tmp_path,
        reserve_usd=2.0,
        reservation_id="peer-r1",
    )
    assert ok2 and rc_d2 == 0
    assert sum(l_d2["active_reservations"].values()) == pytest.approx(2.0)

    # P1-001: 0-token startup error with "BLOCKED" in stderr still classifies as INFRA_STARTUP_ERROR
    out_inf, l_inf, rc_inf = task_runner.record_peer_outcome(
        ledger_path,
        raw_output="ERROR: BLOCKED by backend empty conversation id",
        exit_code=1,
        total_tokens=0,
        repo_root=tmp_path,
    )
    assert out_inf == "INFRA_STARTUP_ERROR" and rc_inf == 0
    assert l_inf["state"] == "ACTIVE_PEER_G1"

    # P1-001: non-zero-token Peer crash classifies as PEER_ROUND_FAILED and counts failure
    out_crash, l_crash, rc_crash = task_runner.record_peer_outcome(
        ledger_path,
        raw_output="Traceback: crashed mid-round",
        exit_code=1,
        total_tokens=250,
        repo_root=tmp_path,
    )
    assert out_crash == "PEER_ROUND_FAILED" and rc_crash == 1
    assert l_crash["total_candidates"] == 1
    assert l_crash["consecutive_failed_candidates"] == 1

    # P1-001: prose mentioning REOPEN_REQUEST must NOT override CANDIDATE_READY + candidate_sha
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 7\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "cand prose")
    c_sha = _git(tmp_path, "rev-parse", "HEAD")

    out_prose, l_prose, rc_prose = task_runner.record_peer_outcome(
        ledger_path,
        raw_output="Note: do not raise REOPEN_REQUEST lightly.\nCANDIDATE_READY",
        candidate_sha=c_sha,
        readiness_path=readiness,
        packet_path=pkt,
        repo_root=tmp_path,
    )
    assert out_prose == "CANDIDATE_READY" and rc_prose == 0
    assert l_prose["state"] == "VERIFY_FROZEN_G3"

    # P1-004: stale SHA at G3 is rejected; G3 BLOCKED transitions to BLOCKED
    l_stale_g3, rc_stale_g3 = task_runner.record_gate_outcome(
        ledger_path, gate="G3", outcome="PASSED", candidate_sha="0" * 40
    )
    assert rc_stale_g3 == 2 and l_stale_g3["state"] == "VERIFY_FROZEN_G3"

    l_blk_g3, rc_blk_g3 = task_runner.record_gate_outcome(
        ledger_path, gate="G3", outcome="BLOCKED", candidate_sha=c_sha
    )
    assert rc_blk_g3 == 2 and l_blk_g3["state"] == "BLOCKED"

    # P1-005: post-VERIFIED record_usage keeps state == VERIFIED & reserve_budget refuses
    l_v = task_runner.load_ledger(ledger_path)
    l_v["state"] = "VERIFIED"
    task_runner.save_ledger(ledger_path, l_v)
    l_post_u, _, rc_post_u = task_runner.record_usage(
        ledger_path, model="gemini-4-neon-high", input_tokens=2_000_000
    )
    assert rc_post_u == 0 and l_post_u["state"] == "VERIFIED"
    ok_post_r, l_post_r, rc_post_r = task_runner.reserve_budget(ledger_path, "after-done", 0.1)
    assert not ok_post_r and rc_post_r == 2 and l_post_r["state"] == "VERIFIED"

    # P1-007: malformed model-policy.json fails closed in check_dispatch
    ledger_pol = tmp_path / "ledger_pol.json"
    task_runner.init_or_load_ledger(
        ledger_pol, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=3.0
    )
    pol_file = tmp_path / "harness" / "model-policy.json"
    pol_file.parent.mkdir(parents=True, exist_ok=True)
    pol_file.write_text("{invalid", encoding="utf-8")
    ok_pol, l_pol, rc_pol, _ = task_runner.check_dispatch(
        ledger_pol, readiness, pkt, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_pol and rc_pol == 2 and l_pol["state"] == "BLOCKED"

    # P1-006: run_review_gate_step command construction & outer timeout
    captured: list[tuple[list[str], float]] = []

    def _fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.append((cmd, float(_kwargs.get("timeout_sec", 0.0))))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    monkeypatch.setattr(task_runner, "run_managed_cmd", _fake_run)
    task_runner.run_brief_gate_step(
        pkt, tmp_path / "r_out.json", repo_root=tmp_path, ledger=l_v
    )
    task_runner.run_verifier_gate_step(
        phase=0, commit_sha=c_sha, out_json=tmp_path / "v.json", repo_root=tmp_path, ledger=l_v
    )
    task_runner.run_review_gate_step(
        commit_sha=c_sha,
        task_id="T-RUN-01",
        packet_path=pkt,
        out_dir=tmp_path / "rev_out",
        base_sha=base_sha,
        repo_root=tmp_path,
        ledger=l_v,
    )
    task_runner.run_receipt_gate_step(
        task_id="T-RUN-01",
        phase=0,
        base_sha=base_sha,
        candidate_sha=c_sha,
        verifier_json=tmp_path / "v.json",
        review_json=tmp_path / "rev_out" / "consolidated-review.json",
        readiness_json=readiness,
        out_dir=tmp_path / "rec_out",
        repo_root=tmp_path,
        ledger=l_v,
    )
    brief_cmd, _ = captured[0]
    ver_cmd, _ = captured[1]
    rev_cmd, rev_timeout = captured[2]
    rec_cmd, _ = captured[3]
    assert "--out" in brief_cmd and "--json" in brief_cmd
    assert "--strict-clean" in ver_cmd and "--commit" in ver_cmd
    assert "--repo-root" in rev_cmd and "--base" in rev_cmd
    assert "--timeout" in rev_cmd and "--idle-timeout" in rev_cmd
    assert "--agy-idle-timeout" in rev_cmd
    assert rev_cmd[rev_cmd.index("--agy-idle-timeout") + 1] == "630"
    assert rev_timeout >= 5520.0
    assert "--task-manifest" in rec_cmd and "--candidate-sha" in rec_cmd


def test_a4_redos_crash_renames_policy_e2e_and_missing_ledger_cli(tmp_path: Path) -> None:
    """P2-001/P2-002/F1-01/F1-02/F1-05: Linear regex, crash handling, git mv, --policy, CLI."""
    # P2-001: 80 '#' chars must evaluate linearly without ReDoS
    t0 = time.monotonic()
    assert task_runner._extract_peer_signal("#" * 80) is None
    assert (time.monotonic() - t0) < 0.1
    assert task_runner._extract_peer_signal("[receipt] BLOCKED — gate failed") is None

    # F1-05: missing --ledger CLI exits 2 cleanly
    rc_missing = task_runner.main(["status", "--ledger", str(tmp_path / "does_not_exist.json")])
    assert rc_missing == 2

    # F1-02: custom --policy propagates via readiness.json through check_dispatch & record_replan
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=5.0)
    custom_pol = tmp_path / "custom-policy.json"
    custom_pol.write_text(
        json.dumps({"excluded_model_prefixes": ["banned-custom"]}),
        encoding="utf-8",
    )
    r_pol = tmp_path / "readiness_pol.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt1),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(custom_pol),
                "--out",
                str(r_pol),
            ]
        )
        == 0
    )
    ledger_path = tmp_path / "ledger_e2e.json"
    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=5.0
    )
    ok_d, _, rc_d, _ = task_runner.check_dispatch(
        ledger_path, r_pol, pkt1, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok_d and rc_d == 0

    # P2-002: exit_code=1 with total_tokens=200 & CANDIDATE_READY/[receipt] BLOCKED -> failed
    out_cr, l_cr, rc_cr = task_runner.record_peer_outcome(
        ledger_path,
        raw_output="[receipt] BLOCKED\nCANDIDATE_READY",
        exit_code=1,
        total_tokens=200,
        repo_root=tmp_path,
    )
    assert out_cr == "PEER_ROUND_FAILED" and rc_cr == 1
    assert l_cr["total_candidates"] == 1 and l_cr["consecutive_failed_candidates"] == 1

    # P2-002: CANDIDATE_READY with candidate_sha=None -> PEER_ROUND_FAILED & persists counters
    out_none, l_none, rc_none = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=None,
        repo_root=tmp_path,
    )
    assert out_none == "PEER_ROUND_FAILED" and rc_none == 1
    assert l_none["total_candidates"] == 2 and l_none["state"] == "NEEDS_REPLAN"

    # Replan with custom --policy and bumped budget on human_approved=True
    _, pkt2, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=2, budget_usd=9.5)
    r_pol2 = tmp_path / "readiness_pol2.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt2),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(custom_pol),
                "--out",
                str(r_pol2),
            ]
        )
        == 0
    )
    l_rep, rc_rep, _ = task_runner.record_replan(
        ledger_path, r_pol2, human_approved=True, repo_root=tmp_path
    )
    assert rc_rep == 0 and l_rep["budget_limit_usd"] == pytest.approx(9.5)

    # F1-01: git mv from denied file into owned path must fail as SCOPE_VIOLATION (--no-renames)
    _git(tmp_path, "rm", "-f", "backend/app/feature.py")
    _git(tmp_path, "mv", "backend/app/protected.py", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "sneaky rename from denied")
    rename_sha = _git(tmp_path, "rev-parse", "HEAD")

    out_mv, l_mv, rc_mv = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=rename_sha,
        readiness_path=r_pol2,
        packet_path=pkt2,
        repo_root=tmp_path,
    )
    assert out_mv == "SCOPE_VIOLATION" and rc_mv == 1
    assert l_mv["candidate_sha"] is None


def test_g4_circuit_breakers_ledger_backfill_replan_and_idempotent_gates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify G4 cap defaults/backfill, dispatch/replan counters, idempotent gates, and --ledger."""
    base_sha, pkt1, r1 = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    assert ledger["g4_rounds_total"] == 0
    assert ledger["g4_rounds_in_packet"] == 0
    assert ledger["g4_invocations_by_sha"] == {}
    assert ledger["circuit_breakers"]["max_g4_rounds_per_root_task"] == 6
    assert ledger["circuit_breakers"]["max_g4_rounds_per_packet_version"] == 3
    assert ledger["circuit_breakers"]["max_g4_invocations_per_candidate_sha"] == 2

    # Legacy ledger missing new G4 fields must backfill cleanly on load_ledger.
    legacy = json.loads(ledger_path.read_text(encoding="utf-8"))
    for k in (
        "g4_rounds_total",
        "g4_rounds_in_packet",
        "g4_invocations_by_sha",
        "last_g4_candidate_sha",
        "last_g4_status",
    ):
        legacy.pop(k, None)
    for k in (
        "max_g4_rounds_per_root_task",
        "max_g4_rounds_per_packet_version",
        "max_g4_invocations_per_candidate_sha",
    ):
        legacy["circuit_breakers"].pop(k, None)
    ledger_path.write_text(json.dumps(legacy, indent=2) + "\n", encoding="utf-8")
    backfilled = task_runner.load_ledger(ledger_path)
    assert backfilled["g4_rounds_total"] == 0
    assert backfilled["circuit_breakers"]["max_g4_rounds_per_root_task"] == 6

    # check_dispatch enforces g4_rounds_in_packet >= 3 -> NEEDS_REPLAN; replan resets packet cap.
    backfilled["g4_rounds_total"] = 3
    backfilled["g4_rounds_in_packet"] = 3
    task_runner.save_ledger(ledger_path, backfilled)
    ok_pkt, l_pkt, rc_pkt, _ = task_runner.check_dispatch(
        ledger_path, r1, pkt1, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_pkt and rc_pkt == 2 and l_pkt["state"] == "NEEDS_REPLAN"

    _, pkt2, r2 = _setup_repo_with_valid_packet(tmp_path, packet_version=2, budget_usd=6.0)
    l_rep, rc_rep, _ = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=False, repo_root=tmp_path
    )
    assert rc_rep == 0
    assert l_rep["g4_rounds_in_packet"] == 0
    assert l_rep["g4_rounds_total"] == 3

    # check_dispatch enforces g4_rounds_total >= 6 -> PAUSED_BUDGET.
    l_rep["g4_rounds_total"] = 6
    task_runner.save_ledger(ledger_path, l_rep)
    ok_root, l_root, rc_root, _ = task_runner.check_dispatch(
        ledger_path, r2, pkt2, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_root and rc_root == 2 and l_root["state"] == "PAUSED_BUDGET"

    # Idempotent record_gate_outcome for G4 PASSED and G5 VERIFIED on same SHA only.
    cand_sha = "a" * 40
    l_root["state"] = "READY_FOR_ACCEPTANCE"
    l_root["candidate_sha"] = cand_sha
    task_runner.save_ledger(ledger_path, l_root)
    l_g4_idem, rc_g4_idem = task_runner.record_gate_outcome(
        ledger_path, gate="G4", outcome="PASSED", candidate_sha=cand_sha
    )
    assert rc_g4_idem == 0 and l_g4_idem["state"] == "READY_FOR_ACCEPTANCE"
    _, rc_g4_bad = task_runner.record_gate_outcome(
        ledger_path, gate="G4", outcome="PASSED", candidate_sha="b" * 40
    )
    assert rc_g4_bad == 2

    l_g5, rc_g5 = task_runner.record_gate_outcome(
        ledger_path, gate="G5", outcome="VERIFIED", candidate_sha=cand_sha
    )
    assert rc_g5 == 0 and l_g5["state"] == "VERIFIED"
    l_g5_idem, rc_g5_idem = task_runner.record_gate_outcome(
        ledger_path, gate="G5", outcome="VERIFIED", candidate_sha=cand_sha
    )
    assert rc_g5_idem == 0 and l_g5_idem["state"] == "VERIFIED"

    # run_receipt_gate_step includes --ledger when available.
    seen_cmds: list[list[str]] = []
    monkeypatch.setattr(
        task_runner,
        "run_managed_cmd",
        lambda cmd, **_kw: (
            seen_cmds.append(cmd)
            or subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")
        ),
    )
    task_runner.run_receipt_gate_step(
        task_id="T-RUN-01",
        phase=2,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        verifier_json=tmp_path / "v.json",
        review_json=tmp_path / "r.json",
        readiness_json=r2,
        out_dir=tmp_path / "rec_out",
        repo_root=tmp_path,
        ledger=l_g5_idem,
    )
    assert "--ledger" in seen_cmds[0]
    assert str(ledger_path) in seen_cmds[0]


def test_human_approved_ceiling_overrides_and_root_wrapper_forwarding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ceiling overrides require --human-approved, avoid duplicate candidate count, forward root."""
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    ledger_path = tmp_path / "harness" / "runs" / "ROOT" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="ROOT", base_sha=base_sha, budget_usd=6.0
    )
    led["total_candidates"] = 6
    led["g4_rounds_total"] = 6
    led["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_path, led)

    pkt2_text = (
        pkt1.read_text(encoding="utf-8")
        .replace("- **Root Task ID**: `T-RUN-01`", "- **Root Task ID**: `ROOT`")
        .replace("- **Task ID**: `T-RUN-01`", "- **Task ID**: `CHILD-V2`")
        .replace("- **Packet Version**: `1`", "- **Packet Version**: `2`")
    )
    pkt2 = tmp_path / "packet_root_v2.md"
    pkt2.write_text(pkt2_text, encoding="utf-8")
    r2 = tmp_path / "readiness_root_v2.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt2),
                "--repo-root",
                str(tmp_path),
                "--out",
                str(r2),
            ]
        )
        == 0
    )

    # Without --human-approved, ceiling override is rejected with rc == 2.
    _, rc_no_human, msg_no_human = task_runner.record_replan(
        ledger_path,
        r2,
        packet_path=pkt2,
        human_approved=False,
        max_total_candidates=7,
        repo_root=tmp_path,
    )
    assert rc_no_human == 2
    assert "human-approved" in msg_no_human

    # With --human-approved via CLI, max_total_candidates=7 and auto-bumped max_g4_rounds=7 apply.
    rc_cli = task_runner.main(
        [
            "record-replan",
            "--ledger",
            str(ledger_path),
            "--readiness",
            str(r2),
            "--packet",
            str(pkt2),
            "--human-approved",
            "--max-total-candidates",
            "7",
            "--repo-root",
            str(tmp_path),
        ]
    )
    assert rc_cli == 0
    updated = task_runner.load_ledger(ledger_path)
    assert updated["task_id"] == "CHILD-V2"
    assert updated["circuit_breakers"]["max_total_candidates_per_root_task"] == 7
    assert updated["circuit_breakers"]["max_g4_rounds_per_root_task"] == 7

    # Duplicate CANDIDATE_READY on the same SHA must not double-increment total_candidates.
    (tmp_path / "backend" / "app" / "feature.py").write_text("x = 42\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "cand same sha")
    same_sha = _git(tmp_path, "rev-parse", "HEAD")

    out1, led1, rc1 = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=same_sha,
        readiness_path=r2,
        packet_path=pkt2,
        repo_root=tmp_path,
    )
    assert out1 == "CANDIDATE_READY" and rc1 == 0
    assert led1["total_candidates"] == 7

    led1["state"] = "ACTIVE_PEER_G1"
    task_runner.save_ledger(ledger_path, led1)
    out2, led2, rc2 = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=same_sha,
        readiness_path=r2,
        packet_path=pkt2,
        repo_root=tmp_path,
    )
    assert out2 == "CANDIDATE_READY" and rc2 == 0
    assert led2["total_candidates"] == 7

    # Both run_review_gate_step & run_receipt_gate_step forward ROOT/ledger.json for CHILD-V2.
    seen_cmds: list[list[str]] = []
    monkeypatch.setattr(
        task_runner,
        "run_managed_cmd",
        lambda cmd, **_kw: (
            seen_cmds.append(cmd)
            or subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")
        ),
    )
    task_runner.run_review_gate_step(
        commit_sha=same_sha,
        task_id="CHILD-V2",
        packet_path=pkt2,
        out_dir=tmp_path / "rev_child",
        base_sha=base_sha,
        repo_root=tmp_path,
        ledger=None,
    )
    task_runner.run_receipt_gate_step(
        task_id="CHILD-V2",
        phase=2,
        base_sha=base_sha,
        candidate_sha=same_sha,
        verifier_json=tmp_path / "v.json",
        review_json=tmp_path / "r.json",
        readiness_json=r2,
        out_dir=tmp_path / "rec_child",
        repo_root=tmp_path,
        ledger=None,
    )
    assert "--ledger" in seen_cmds[0] and str(ledger_path.resolve()) in seen_cmds[0]
    assert "--ledger" in seen_cmds[1] and str(ledger_path.resolve()) in seen_cmds[1]


def test_record_replan_refuses_in_flight_g4_and_forwards_task_packet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """record_replan refuses replans during in-flight G4; wrapper forwards --task-packet."""
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    pkt2_text = pkt1.read_text(encoding="utf-8").replace(
        "- **Packet Version**: `1`", "- **Packet Version**: `2`"
    )
    pkt2 = tmp_path / "packet_inflight_v2.md"
    pkt2.write_text(pkt2_text, encoding="utf-8")
    r2 = tmp_path / "readiness_inflight_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "REVIEW_FROZEN_G4"
    led["active_g4_reservations"] = {"res-live": {"candidate_sha": base_sha}}
    task_runner.save_ledger(ledger_path, led)

    _, rc_active, msg_active = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_active == 2
    assert "active in flight" in msg_active

    # Also block when ledger active_g4_reservations is empty yet g4-tracker in_flight is set.
    led["active_g4_reservations"] = {}
    task_runner.save_ledger(ledger_path, led)
    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"]["res-trk"] = {"candidate_sha": base_sha}
    task_runner.save_g4_tracker(t_path, t_data)

    _, rc_trk, msg_trk = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_trk == 2
    assert "active in flight" in msg_trk

    # run_receipt_gate_step forwards --task-packet when passed.
    cmds: list[list[str]] = []
    monkeypatch.setattr(
        task_runner,
        "run_managed_cmd",
        lambda cmd, **_kw: (
            cmds.append(cmd)
            or subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")
        ),
    )
    task_runner.run_receipt_gate_step(
        task_id="T-RUN-01",
        phase=2,
        base_sha=base_sha,
        candidate_sha=base_sha,
        verifier_json=tmp_path / "v.json",
        review_json=tmp_path / "r.json",
        readiness_json=r2,
        out_dir=tmp_path / "rec_pkt",
        task_packet=pkt2,
        repo_root=tmp_path,
        ledger=None,
    )
    assert "--task-packet" in cmds[0] and str(pkt2) in cmds[0]


def test_packet_epoch_discover_child_runs_and_merge_packet_rounds(tmp_path: Path) -> None:
    """extract_packet_epoch, discover_child_runs_for_root, and merge preserve epochs."""
    p1 = tmp_path / "p1.md"
    p1.write_text("# Packet\n\n- **Packet Version**: `1`\nBody A\n", encoding="utf-8")
    p1_edit = tmp_path / "p1_edit.md"
    p1_edit.write_text("# Packet\n\n- **Packet Version**: `1`\nBody B\n", encoding="utf-8")
    p2 = tmp_path / "p2.md"
    p2.write_text("# Packet\n\n- **Packet Version**: `2`\nBody A\n", encoding="utf-8")

    e1 = task_runner.extract_packet_epoch(p1)
    e1_edit = task_runner.extract_packet_epoch(p1_edit)
    e2 = task_runner.extract_packet_epoch(p2)
    assert e1 is not None and e1.startswith("v1:")
    assert e1_edit is not None and e1_edit != e1
    assert e2 is not None and e2.startswith("v2:")
    assert task_runner.extract_packet_epoch(tmp_path / "missing.md") is None

    runs = tmp_path / "harness" / "runs"
    (runs / "ROOT").mkdir(parents=True)
    (runs / "SIB-PKT" / "attempts").mkdir(parents=True)
    (runs / "SIB-PKT" / "packet-v2.md").write_text(
        "# P\n\n- **Root Task ID**: `ROOT`\n", encoding="utf-8"
    )
    (runs / "SIB-READY").mkdir(parents=True)
    (runs / "SIB-READY" / "readiness.json").write_text(
        json.dumps({"root_task_id": "ROOT"}), encoding="utf-8"
    )
    (runs / "OTHER").mkdir(parents=True)
    (runs / "OTHER" / "packet.md").write_text(
        "# P\n\n- **Root Task ID**: `OTHER`\n", encoding="utf-8"
    )
    found = task_runner.discover_child_runs_for_root(
        "ROOT", repo_root=tmp_path, exclude_ids={"SELF"}
    )
    assert [p.name for p in found] == ["SIB-PKT", "SIB-READY"]

    t_root = task_runner.load_g4_tracker(runs / "ROOT" / "g4-tracker.json", task_id="ROOT")
    t_root["completed_attempts"]["att-1"] = {
        "candidate_sha": "1" * 40,
        "status": "CHANGES_REQUESTED",
        "packet_epoch": e1,
    }
    t_root["packet_rounds"][e1] = 2
    t_sib = task_runner.load_g4_tracker(runs / "SIB-PKT" / "g4-tracker.json", task_id="SIB-PKT")
    t_sib["completed_attempts"]["att-2"] = {
        "candidate_sha": "2" * 40,
        "status": "PASSED",
        "packet_epoch": e1,
    }
    t_sib["in_flight"]["res-3"] = {"candidate_sha": "3" * 40, "packet_epoch": e1}
    merged = task_runner.merge_g4_trackers(t_root, t_sib)
    assert merged is not None
    assert merged["packet_rounds"][e1] == 3
    assert task_runner.count_tracker_packet_rounds(merged, e1) == 4


def test_merge_g4_trackers_idempotent_gcounter_and_rejects_corrupt_types(
    tmp_path: Path,
) -> None:
    """CRDT GCounter merges counter-only rounds/packets/SHAs idempotently; bad types raise."""
    pkt = tmp_path / "p_idemp.md"
    pkt.write_text("# P\n\n- **Packet Version**: `1`\n", encoding="utf-8")
    epoch = task_runner.extract_packet_epoch(pkt)
    assert epoch is not None
    sha1 = "a" * 40
    sha2 = "b" * 40

    root = task_runner.load_g4_tracker(tmp_path / "root_trk.json", task_id="ROOT")
    root["completed_rounds"] = 2
    root["packet_rounds"][epoch] = 2
    root["sha_invocations"][sha1] = 1

    child = task_runner.load_g4_tracker(tmp_path / "child_trk.json", task_id="CHILD-V1")
    child["completed_rounds"] = 1
    child["packet_rounds"][epoch] = 1
    child["sha_invocations"][sha1] = 1
    child["sha_invocations"][sha2] = 1

    m1 = task_runner.merge_g4_trackers(root, child)
    assert m1 is not None
    assert m1["completed_rounds"] == 3
    assert m1["packet_rounds"][epoch] == 3
    assert m1["sha_invocations"][sha1] == 2
    assert m1["sha_invocations"][sha2] == 1

    m2 = task_runner.merge_g4_trackers(m1, child)
    m3 = task_runner.merge_g4_trackers(m2, child)
    assert m2 == m1 and m3 == m1

    # Valid-JSON wrong-type fields must raise ValueError instead of being reset to {}.
    for bad_payload in (
        {"schema_version": 1, "task_id": "ROOT", "in_flight": ["x"]},
        {"schema_version": 1, "task_id": "ROOT", "packet_rounds": []},
        {"schema_version": 1, "task_id": "ROOT", "sha_invocations": {sha1: True}},
        {"schema_version": 1, "task_id": "", "completed_rounds": 0},
        {"schema_version": True, "task_id": "ROOT"},
    ):
        bad_path = tmp_path / "bad_trk.json"
        bad_path.write_text(json.dumps(bad_payload), encoding="utf-8")
        with pytest.raises(ValueError):
            task_runner.load_g4_tracker(bad_path)

    # record_replan refuses corrupt g4-tracker.json fail-closed.
    replan_repo = tmp_path / "replan_repo"
    replan_repo.mkdir()
    _, pkt1, _ = _setup_repo_with_valid_packet(replan_repo, packet_version=1)
    pkt2_text = pkt1.read_text(encoding="utf-8").replace(
        "- **Packet Version**: `1`", "- **Packet Version**: `2`"
    )
    pkt2 = tmp_path / "replan_pkt_v2.md"
    pkt2.write_text(pkt2_text, encoding="utf-8")
    r2 = tmp_path / "replan_r2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(replan_repo), "--out", str(r2)]
        )
        == 0
    )
    led_path = replan_repo / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    base_sha = _git(replan_repo, "rev-parse", "HEAD")
    task_runner.init_or_load_ledger(
        led_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    trk_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=replan_repo)
    trk_path.write_text(
        json.dumps({"schema_version": 1, "task_id": "T-RUN-01", "in_flight": ["x"]}),
        encoding="utf-8",
    )
    _, rc_rep, msg_rep = task_runner.record_replan(
        led_path,
        r2,
        packet_path=pkt2,
        human_approved=True,
        repo_root=replan_repo,
    )
    assert rc_rep == 2
    assert "corrupt g4-tracker.json" in msg_rep


def test_ensure_ledger_defaults_rejects_wrong_typed_maps_and_counters(tmp_path: Path) -> None:
    """load_ledger rejects malformed map/counter field types instead of resetting them."""
    led_path = tmp_path / "ledger.json"
    task_runner.init_or_load_ledger(
        led_path, root_task_id="T-BAD-LED", base_sha="0" * 40, budget_usd=6.0
    )
    base_data = json.loads(led_path.read_text(encoding="utf-8"))
    for bad_patch in (
        {"active_g4_reservations": ["live"]},
        {"g4_invocations_by_sha": []},
        {"circuit_breakers": []},
        {"g4_rounds_total": "1"},
        {"g4_rounds_in_packet": True},
        {"g4_invocations_by_sha": {"abc": -1}},
        {"active_g4_reservations": {"r1": "bad"}},
        {"active_reservations": {"r1": True}},
        {"packet_version": True},
        {"auto_replans_used": -1},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": "100"}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": True}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": None}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": 0}},
        {"deadlines_sec": []},
        {"deadlines_sec": {"reviewer_pass_total": "bad"}},
        {"deadlines_sec": {"reviewer_pass_total": True}},
        {"deadlines_sec": {"reviewer_pass_total": -1}},
        {"deadlines_sec": {"reviewer_pass_total": 0}},
        {"deadlines_sec": {"reviewer_agy_pass_idle": -1}},
    ):
        corrupted = dict(base_data)
        corrupted.update(bad_patch)
        bad_file = tmp_path / "bad_ledger.json"
        bad_file.write_text(json.dumps(corrupted), encoding="utf-8")
        with pytest.raises(ValueError):
            task_runner.load_ledger(bad_file)

    legacy_dl = dict(base_data)
    legacy_dl["deadlines_sec"] = {
        k: v
        for k, v in base_data["deadlines_sec"].items()
        if k != "reviewer_agy_pass_idle"
    }
    leg_file = tmp_path / "legacy_deadlines_ledger.json"
    leg_file.write_text(json.dumps(legacy_dl), encoding="utf-8")
    loaded_legacy = task_runner.load_ledger(leg_file)
    assert loaded_legacy["deadlines_sec"]["reviewer_agy_pass_idle"] == 630

    missing_spent = dict(base_data)
    missing_spent.pop("spent_api_equiv_usd", None)
    ms_file = tmp_path / "missing_spent.json"
    ms_file.write_text(json.dumps(missing_spent), encoding="utf-8")
    with pytest.raises(ValueError):
        task_runner.load_ledger(ms_file)

    pol_path = tmp_path / "pol_zero_cap.json"
    pol_path.write_text(
        json.dumps(
            {
                "circuit_breakers": {
                    "max_g4_rounds_per_root_task": 0,
                    "max_transient_retries_per_provider_pass": 0,
                }
            }
        ),
        encoding="utf-8",
    )
    cb = task_runner.load_circuit_breakers(policy_path=pol_path)
    assert cb["max_g4_rounds_per_root_task"] == 6
    assert cb["max_transient_retries_per_provider_pass"] == 0

    pol_dl_valid = tmp_path / "pol_dl_valid.json"
    pol_dl_valid.write_text(
        json.dumps(
            {
                "circuit_breakers": {
                    "deadlines_sec": {
                        "reviewer_agy_pass_idle": 1000.5,
                        "reviewer_pass_idle": 0,
                        "reviewer_pass_total": 950.5,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    dl_valid = task_runner.load_deadlines_sec(policy_path=pol_dl_valid)
    assert dl_valid["reviewer_agy_pass_idle"] == 1000.5
    assert dl_valid["reviewer_pass_idle"] == 0
    assert dl_valid["reviewer_pass_total"] == 950.5

    pol_dl_invalid = tmp_path / "pol_dl_invalid.json"
    pol_dl_invalid.write_text(
        json.dumps(
            {
                "circuit_breakers": {
                    "deadlines_sec": {
                        "reviewer_pass_total": 0,
                        "reviewer_agy_pass_idle": -1,
                        "reviewer_pass_idle": True,
                        "verifier_step": "bad",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    dl_invalid = task_runner.load_deadlines_sec(policy_path=pol_dl_invalid)
    assert dl_invalid == task_runner.DEFAULT_DEADLINES_SEC

    backfilled_float = task_runner.load_ledger(leg_file, policy_path=pol_dl_valid)
    assert backfilled_float["deadlines_sec"]["reviewer_agy_pass_idle"] == 1000.5

    pol_dl_zero = tmp_path / "pol_dl_zero.json"
    pol_dl_zero.write_text(
        json.dumps({"circuit_breakers": {"deadlines_sec": {"reviewer_agy_pass_idle": 0}}}),
        encoding="utf-8",
    )
    leg_no_dl = dict(base_data)
    leg_no_dl.pop("deadlines_sec", None)
    leg_no_dl_file = tmp_path / "legacy_no_deadlines.json"
    leg_no_dl_file.write_text(json.dumps(leg_no_dl), encoding="utf-8")
    backfilled_zero = task_runner.load_ledger(leg_no_dl_file, policy_path=pol_dl_zero)
    assert backfilled_zero["deadlines_sec"]["reviewer_agy_pass_idle"] == 0

    for bad_dl in ({"reviewer_pass_total": 0}, {"reviewer_agy_pass_idle": -1}):
        bad_init_path = tmp_path / f"bad_init_{len(bad_dl)}_{next(iter(bad_dl))}.json"
        with pytest.raises(ValueError):
            task_runner.init_or_load_ledger(
                bad_init_path,
                root_task_id="T-BAD-INIT-DL",
                base_sha="0" * 40,
                budget_usd=6.0,
                deadlines_sec=bad_dl,
            )
        assert not bad_init_path.exists()


def test_run_review_gate_step_outer_timeout_handles_late_quota_and_sequential_agy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_review_gate_step scales outer_timeout for late Codex quota + sequential 2-pass AGY."""
    import os
    from harness.scripts import codex_room_sync

    # 1. Verify outer_timeout formula scales with qualified_routes and default pass_total=600.
    repo_scale = tmp_path / "repo_scale"
    (repo_scale / "harness").mkdir(parents=True)
    (repo_scale / "harness" / "model-policy.json").write_text(
        json.dumps(
            {
                "roles": {
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-carbon-high", "gemini-4-neon-high"]
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    pkt_scale = tmp_path / "pkt_scale.md"
    pkt_scale.write_text("# Task Packet\n", encoding="utf-8")
    seen_timeouts: list[float] = []
    seen_cmds: list[list[str]] = []

    def _spy_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_timeouts.append(float(kwargs.get("timeout_sec", 0.0)))
        seen_cmds.append(list(cmd))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    with monkeypatch.context() as mp:
        mp.setattr(task_runner, "run_managed_cmd", _spy_run)
        task_runner.run_review_gate_step(
            commit_sha="a" * 40,
            task_id="T-SCALE",
            packet_path=pkt_scale,
            out_dir=tmp_path / "scale_out",
            repo_root=repo_scale,
            ledger={"deadlines_sec": {"reviewer_pass_total": 600, "reviewer_pass_idle": 180}},
        )
        task_runner.run_review_gate_step(
            commit_sha="a" * 40,
            task_id="T-FLOAT-DL",
            packet_path=pkt_scale,
            out_dir=tmp_path / "float_out",
            repo_root=repo_scale,
            ledger={
                "deadlines_sec": {
                    "reviewer_pass_total": 950.5,
                    "reviewer_pass_idle": 0,
                    "reviewer_agy_pass_idle": 1000.5,
                }
            },
        )
    assert seen_timeouts[0] == pytest.approx(6120.0)
    float_cmd = seen_cmds[1]
    assert float_cmd[float_cmd.index("--timeout") + 1] == "950.5"
    assert float_cmd[float_cmd.index("--idle-timeout") + 1] == "0"
    assert float_cmd[float_cmd.index("--agy-idle-timeout") + 1] == "1000.5"

    # 2. Live integration: reviewer_pass_total=4 (new 24.8s ceiling vs 20.8s old ceiling):
    # Codex hits transient -> quota (2 * 3.55s), and both sequential AGY passes hit
    # transient -> success (4 * 3.55s = 21.30s active sleep > 20.8s old ceiling, < 24.8s).
    repo_dir = tmp_path / "repo_live_timeout"
    repo_dir.mkdir(parents=True)
    _git(repo_dir, "init")
    _git(repo_dir, "config", "user.email", "peer@example.com")
    _git(repo_dir, "config", "user.name", "Peer")
    (repo_dir / "harness").mkdir(parents=True)
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(
            {
                "excluded_model_prefixes": list(task_runner.DEFAULT_EXCLUDED_MODEL_PREFIXES),
                "roles": {
                    "independent_reviewer": {"primary": "gpt-6.2-sol"},
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-carbon-high"]
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    (repo_dir / "app.py").write_text("print('ok')\n", encoding="utf-8")
    _git(repo_dir, "add", ".")
    _git(repo_dir, "commit", "-m", "init")
    sha = _git(repo_dir, "rev-parse", "HEAD")

    pkt = tmp_path / "pkt_live.md"
    pkt.write_text("# Task Packet\n", encoding="utf-8")

    fake_home = tmp_path / "fake_home"
    rt_root = fake_home / ".codex-runtime"
    for role in ("pass1", "pass2"):
        r_dir = rt_root / f"topstep-review-{role}"
        r_dir.mkdir(parents=True, exist_ok=True)
        (r_dir / "config.toml").write_text(
            (
                f'model = "{codex_room_sync.EXPECTED_REVIEW_MODEL}"\n'
                f'model_reasoning_effort = "{codex_room_sync.EXPECTED_REASONING_EFFORT}"\n'
                'sandbox_mode = "read-only"\n'
                'approval_policy = "never"\n'
                "[features]\n"
                "multi_agent = false\n"
                "multi_agent_v2 = false\n"
                "agent_message_board = false\n"
            ),
            encoding="utf-8",
        )

    codex_state_dir = tmp_path / "codex_retry_state"
    codex_state_dir.mkdir(parents=True)
    codex_py = tmp_path / "codex_stub.py"
    codex_py.write_text(
        (
            "import pathlib, sys, time\n"
            "if sys.argv[1:2] == ['app-server']:\n"
            "    sys.exit(0)\n"
            "args = sys.argv[1:]\n"
            "out_name = pathlib.Path(args[args.index('-o') + 1]).stem\n"
            "_ = sys.stdin.read()\n"
            f"sf = pathlib.Path({str(codex_state_dir)!r}) / (out_name + '.cnt')\n"
            "n = int(sf.read_text()) + 1 if sf.is_file() else 1\n"
            "sf.write_text(str(n))\n"
            "time.sleep(3.55)\n"
            "if n == 1:\n"
            "    sys.stderr.write('error: temporary network connection reset\\n')\n"
            "else:\n"
            "    sys.stderr.write('error: usage_limit_reached 429\\n')\n"
            "sys.exit(1)\n"
        ),
        encoding="utf-8",
    )
    agy_state_dir = tmp_path / "agy_retry_state"
    agy_state_dir.mkdir(parents=True)
    agy_py = tmp_path / "agy_stub.py"
    agy_py.write_text(
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"sf = pathlib.Path({str(agy_state_dir)!r}) / (lens + '.cnt')\n"
            "n = int(sf.read_text()) + 1 if sf.is_file() else 1\n"
            "sf.write_text(str(n))\n"
            "time.sleep(3.55)\n"
            "if n == 1:\n"
            "    sys.stderr.write('error: temporary network connection reset\\n')\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', "
            "'model': 'gemini-4-carbon-high', "
            "'usage': {'input_tokens': 4000, 'output_tokens': 800}, "
            "'structured_output': payload}}), flush=True)\n"
        ),
        encoding="utf-8",
    )

    worktree_root = str(Path(task_runner.__file__).resolve().parents[2])
    launcher_py = tmp_path / "review_launcher.py"
    launcher_py.write_text(
        (
            "import sys\n"
            f"sys.path.insert(0, {worktree_root!r})\n"
            "from harness.scripts import codex_room_review\n"
            "codex_room_review.verify_role = "
            "lambda role, root, **_kw: {'ok': True, 'errors': []}\n"
            f"codex_room_review.resolve_codex_command = "
            f"lambda: [sys.executable, '-u', {str(codex_py)!r}]\n"
            f"codex_room_review.resolve_agy_command = "
            f"lambda: [sys.executable, '-u', {str(agy_py)!r}]\n"
            "sys.exit(codex_room_review.main(sys.argv[1:]))\n"
        ),
        encoding="utf-8",
    )

    orig_run_managed = task_runner.run_managed_cmd
    seen_live_timeouts: list[float] = []

    def _run_with_launcher(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_live_timeouts.append(float(kwargs.get("timeout_sec", 0.0)))
        wrapped_cmd = [cmd[0], str(launcher_py), *cmd[2:]]
        return orig_run_managed(wrapped_cmd, **kwargs)

    monkeypatch.setattr(task_runner, "run_managed_cmd", _run_with_launcher)
    monkeypatch.setenv("HOME", str(fake_home))
    if os.name == "nt":
        monkeypatch.setenv("USERPROFILE", str(fake_home))

    ledger_path = task_runner.default_ledger_path("T-OUTER-TIMEOUT", repo_root=repo_dir)
    ledger = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-OUTER-TIMEOUT", base_sha=sha, budget_usd=6.0
    )
    ledger["state"] = "REVIEW_FROZEN_G4"
    ledger["candidate_sha"] = sha
    ledger["deadlines_sec"]["reviewer_pass_total"] = 4
    ledger["deadlines_sec"]["reviewer_pass_idle"] = 6
    task_runner.save_ledger(ledger_path, ledger)

    proc = task_runner.run_review_gate_step(
        commit_sha=sha,
        task_id="T-OUTER-TIMEOUT",
        packet_path=pkt,
        out_dir=tmp_path / "live_timeout_out",
        base_sha=sha,
        repo_root=repo_dir,
        ledger=ledger,
        ledger_path=ledger_path,
    )
    assert seen_live_timeouts == [pytest.approx(24.8)]
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["active_g4_reservations"] == {}
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.044)


def test_g4_retry_count_matches_ledger_override_across_wrapper_and_reviewer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ledger retry=0 overrides policy retry=1 in both run_review_gate_step and reviewer."""
    import os
    from harness.scripts import codex_room_review, codex_room_sync

    repo_dir = tmp_path / "repo_retry_parity"
    repo_dir.mkdir(parents=True)
    _git(repo_dir, "init")
    _git(repo_dir, "config", "user.email", "peer@example.com")
    _git(repo_dir, "config", "user.name", "Peer")
    (repo_dir / "harness").mkdir(parents=True)
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(
            {
                "excluded_model_prefixes": list(task_runner.DEFAULT_EXCLUDED_MODEL_PREFIXES),
                "roles": {
                    "independent_reviewer": {"primary": "gpt-6.2-sol"},
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-carbon-high"]
                    },
                },
                "circuit_breakers": {
                    "max_transient_retries_per_provider_pass": 1,
                },
            }
        ),
        encoding="utf-8",
    )
    (repo_dir / "app.py").write_text("print('ok')\n", encoding="utf-8")
    _git(repo_dir, "add", ".")
    _git(repo_dir, "commit", "-m", "init")
    sha = _git(repo_dir, "rev-parse", "HEAD")

    pkt = tmp_path / "pkt_parity.md"
    pkt.write_text("# Task Packet\n", encoding="utf-8")

    fake_home = tmp_path / "fake_home"
    rt_root = fake_home / ".codex-runtime"
    for role in ("pass1", "pass2"):
        r_dir = rt_root / f"topstep-review-{role}"
        r_dir.mkdir(parents=True, exist_ok=True)
        (r_dir / "config.toml").write_text(
            (
                f'model = "{codex_room_sync.EXPECTED_REVIEW_MODEL}"\n'
                f'model_reasoning_effort = "{codex_room_sync.EXPECTED_REASONING_EFFORT}"\n'
                'sandbox_mode = "read-only"\n'
                'approval_policy = "never"\n'
                "[features]\n"
                "multi_agent = false\n"
                "multi_agent_v2 = false\n"
                "agent_message_board = false\n"
            ),
            encoding="utf-8",
        )

    calls_dir = tmp_path / "parity_calls"
    calls_dir.mkdir(parents=True)
    codex_py = tmp_path / "codex_transient_stub.py"
    codex_py.write_text(
        (
            "import json, pathlib, sys\n"
            "if sys.argv[1:2] == ['app-server']:\n"
            "    sys.exit(1)\n"
            "args = sys.argv[1:]\n"
            "out_stem = pathlib.Path(args[args.index('-o') + 1]).stem\n"
            "_ = sys.stdin.read()\n"
            f"cf = pathlib.Path({str(calls_dir)!r}) / (out_stem + '.cnt')\n"
            "cnt = int(cf.read_text()) + 1 if cf.is_file() else 1\n"
            "cf.write_text(str(cnt))\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 1000000, 'cached_input_tokens': 0, "
            "'output_tokens': 0}}), flush=True)\n"
            "sys.stderr.write('error: temporary network connection reset\\n')\n"
            "sys.exit(1)\n"
        ),
        encoding="utf-8",
    )

    # 1. Direct codex_room_review.main --ledger (no --max-transient-retries flag) uses ledger=0.
    direct_ledger_path = task_runner.default_ledger_path("T-PARITY-DIRECT", repo_root=repo_dir)
    direct_ledger = task_runner.init_or_load_ledger(
        direct_ledger_path, root_task_id="T-PARITY-DIRECT", base_sha=sha, budget_usd=6.0
    )
    direct_ledger["state"] = "REVIEW_FROZEN_G4"
    direct_ledger["candidate_sha"] = sha
    direct_ledger["circuit_breakers"]["max_transient_retries_per_provider_pass"] = 0
    task_runner.save_ledger(direct_ledger_path, direct_ledger)

    out_direct = tmp_path / "out_parity_direct"
    with monkeypatch.context() as mp:
        mp.setattr(
            codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
        )
        mp.setattr(
            codex_room_review,
            "resolve_codex_command",
            lambda: [sys.executable, "-u", str(codex_py)],
        )
        rc_direct = codex_room_review.main(
            [
                "--commit",
                sha,
                "--task-id",
                "T-PARITY-DIRECT",
                "--ledger",
                str(direct_ledger_path),
                "--out-dir",
                str(out_direct),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "codex",
            ]
        )

    pass1_direct = int((calls_dir / "pass1.cnt").read_text())
    pass2_direct = int((calls_dir / "pass2.cnt").read_text())
    rep_direct = json.loads((out_direct / "consolidated-review.json").read_text(encoding="utf-8"))
    led_direct_after = task_runner.load_ledger(direct_ledger_path)
    assert rc_direct == 2
    assert pass1_direct == 1 and pass2_direct == 1
    assert rep_direct["review_gate_status"] == "BLOCKED_INFRA"
    assert led_direct_after["active_g4_reservations"] == {}
    assert led_direct_after["spent_api_equiv_usd"] == pytest.approx(5.0)

    # 2. Wrapper run_review_gate_step (ledger=None, loads disk ledger) passes retry=0 & deadline.
    for f in calls_dir.glob("*.cnt"):
        f.unlink()
    wrap_ledger_path = task_runner.default_ledger_path("T-PARITY-WRAP", repo_root=repo_dir)
    wrap_ledger = task_runner.init_or_load_ledger(
        wrap_ledger_path, root_task_id="T-PARITY-WRAP", base_sha=sha, budget_usd=6.0
    )
    wrap_ledger["state"] = "REVIEW_FROZEN_G4"
    wrap_ledger["candidate_sha"] = sha
    wrap_ledger["circuit_breakers"]["max_transient_retries_per_provider_pass"] = 0
    task_runner.save_ledger(wrap_ledger_path, wrap_ledger)

    worktree_root = str(Path(task_runner.__file__).resolve().parents[2])
    launcher_py = tmp_path / "parity_launcher.py"
    launcher_py.write_text(
        (
            "import sys\n"
            f"sys.path.insert(0, {worktree_root!r})\n"
            "from harness.scripts import codex_room_review\n"
            "codex_room_review.verify_role = "
            "lambda role, root, **_kw: {'ok': True, 'errors': []}\n"
            f"codex_room_review.resolve_codex_command = "
            f"lambda: [sys.executable, '-u', {str(codex_py)!r}]\n"
            "sys.exit(codex_room_review.main(sys.argv[1:]))\n"
        ),
        encoding="utf-8",
    )
    orig_run_managed = task_runner.run_managed_cmd
    seen_wrap_timeouts: list[float] = []
    seen_wrap_cmds: list[list[str]] = []

    def _wrap_launcher(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_wrap_timeouts.append(float(kwargs.get("timeout_sec", 0.0)))
        seen_wrap_cmds.append(list(cmd))
        return orig_run_managed([cmd[0], str(launcher_py), *cmd[2:]], **kwargs)

    monkeypatch.setattr(task_runner, "run_managed_cmd", _wrap_launcher)
    monkeypatch.setenv("HOME", str(fake_home))
    if os.name == "nt":
        monkeypatch.setenv("USERPROFILE", str(fake_home))

    out_wrap = tmp_path / "out_parity_wrap"
    proc = task_runner.run_review_gate_step(
        commit_sha=sha,
        task_id="T-PARITY-WRAP",
        packet_path=pkt,
        out_dir=out_wrap,
        base_sha=sha,
        repo_root=repo_dir,
        ledger=None,
        ledger_path=wrap_ledger_path,
    )

    pass1_wrap = int((calls_dir / "pass1.cnt").read_text())
    pass2_wrap = int((calls_dir / "pass2.cnt").read_text())
    rep_wrap = json.loads((out_wrap / "consolidated-review.json").read_text(encoding="utf-8"))
    led_wrap_after = task_runner.load_ledger(wrap_ledger_path)
    assert proc.returncode == 2
    assert seen_wrap_timeouts == [pytest.approx(2820.0)]
    assert "--max-transient-retries" in seen_wrap_cmds[0]
    idx_flag = seen_wrap_cmds[0].index("--max-transient-retries")
    assert seen_wrap_cmds[0][idx_flag + 1] == "0"
    assert pass1_wrap == 1 and pass2_wrap == 1
    assert rep_wrap["review_gate_status"] == "BLOCKED_INFRA"
    assert led_wrap_after["active_g4_reservations"] == {}
    assert led_wrap_after["spent_api_equiv_usd"] == pytest.approx(5.0)


def test_stale_g4_record_replan_reclaims_dead_pid_while_keeping_live_and_legacy_blocked(
    tmp_path: Path,
) -> None:
    """record_replan reclaims dead-PID pre-dispatch reservations while keeping live/legacy blocked."""
    import os
    from datetime import datetime, timedelta, timezone

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    pkt2_text = pkt1.read_text(encoding="utf-8").replace(
        "- **Packet Version**: `1`", "- **Packet Version**: `2`"
    )
    pkt2 = tmp_path / "packet_reclaim_v2.md"
    pkt2.write_text(pkt2_text, encoding="utf-8")
    r2 = tmp_path / "readiness_reclaim_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    proc = subprocess.Popen(
        [sys.executable, "-c", "pass"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    proc.wait(timeout=10)
    dead_pid = int(proc.pid)

    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    dead_res_id = f"{dead_pid}-dead-replan"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 111222333,
                "reservation_id": dead_res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )

    # 1. Dead-PID pre-dispatch reservation -> reclaimed cleanly and replan succeeds.
    led["state"] = "NEEDS_REPLAN"
    led["active_g4_reservations"] = {
        dead_res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 111222333,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    led["g4_invocations_by_sha"] = {base_sha: 1}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"][dead_res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 111222333,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    t_data["sha_invocations"][base_sha] = 1
    task_runner.save_g4_tracker(t_path, t_data)

    led_after, rc_dead, msg_dead = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_dead == 0, msg_dead
    assert led_after["packet_version"] == 2
    assert led_after["active_g4_reservations"] == {}
    assert led_after["g4_invocations_by_sha"][base_sha] == 0
    assert (att1 / ".reclaimed.json").is_file()
    assert task_runner.load_g4_tracker(t_path)["in_flight"] == {}
    assert any(ev.get("kind") == "G4_RESERVATION_RECLAIMED" for ev in led_after["events"])

    # 2. Live os.getpid() within hard_deadline_utc -> still blocked.
    pkt3 = tmp_path / "packet_reclaim_v3.md"
    pkt3.write_text(
        pkt1.read_text(encoding="utf-8").replace(
            "- **Packet Version**: `1`", "- **Packet Version**: `3`"
        ),
        encoding="utf-8",
    )
    r3 = tmp_path / "readiness_reclaim_v3.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt3), "--repo-root", str(tmp_path), "--out", str(r3)]
        )
        == 0
    )
    led_live = task_runner.load_ledger(ledger_path)
    led_live["active_g4_reservations"] = {
        "res-live-pid": {
            "candidate_sha": base_sha,
            "pid": os.getpid(),
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led_live)
    _, rc_live, msg_live = task_runner.record_replan(
        ledger_path, r3, packet_path=pkt3, human_approved=True, repo_root=tmp_path
    )
    assert rc_live == 2
    assert "active in flight" in msg_live

    # 3. Legacy synthetic reservation (no pid, no hard_deadline_utc) -> still blocked.
    led_leg = task_runner.load_ledger(ledger_path)
    led_leg["active_g4_reservations"] = {"res-legacy": {"candidate_sha": base_sha}}
    task_runner.save_ledger(ledger_path, led_leg)
    _, rc_leg, msg_leg = task_runner.record_replan(
        ledger_path, r3, packet_path=pkt3, human_approved=True, repo_root=tmp_path
    )
    assert rc_leg == 2
    assert "active in flight" in msg_leg


def test_terminate_matching_process_tree_posix_killpg_esrch_falls_back_to_kill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POSIX os.killpg(ProcessLookupError) falls back to os.kill and verifies exit."""
    from harness.scripts import schema_utils

    killed_state = {"alive": True, "killpg_calls": 0, "kill_calls": 0}

    def _fake_identity(pid: int) -> tuple[bool, int | None]:
        assert pid == 4242
        return (True, 999111) if killed_state["alive"] else (False, None)

    def _fake_killpg(pgid: int, sig: int) -> None:
        killed_state["killpg_calls"] += 1
        raise ProcessLookupError("no such process group")

    def _fake_kill(pid: int, sig: int) -> None:
        killed_state["kill_calls"] += 1
        killed_state["alive"] = False

    monkeypatch.setattr(schema_utils.os, "name", "posix")
    monkeypatch.setattr(schema_utils.signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(schema_utils.os, "killpg", _fake_killpg, raising=False)
    monkeypatch.setattr(schema_utils.os, "kill", _fake_kill, raising=False)
    monkeypatch.setattr(schema_utils, "get_process_identity", _fake_identity)

    assert schema_utils.terminate_matching_process_tree(4242, 999111) is True
    assert killed_state["killpg_calls"] == 1
    assert killed_state["kill_calls"] == 1

    # Fail closed if target stays alive even after os.killpg/os.kill raise ProcessLookupError.
    clock = {"t": 0.0}

    def _stay_alive(pid: int) -> tuple[bool, int | None]:
        return True, 999111

    def _kill_raises(pid: int, sig: int) -> None:
        raise ProcessLookupError("race or unkillable")

    def _fast_monotonic() -> float:
        clock["t"] += 1.0
        return clock["t"]

    monkeypatch.setattr(schema_utils, "get_process_identity", _stay_alive)
    monkeypatch.setattr(schema_utils.os, "kill", _kill_raises, raising=False)
    monkeypatch.setattr(schema_utils.time, "monotonic", _fast_monotonic)
    monkeypatch.setattr(schema_utils.time, "sleep", lambda _s: None)

    assert schema_utils.terminate_matching_process_tree(4242, 999111) is False


def test_reclaim_stale_g4_reservations_never_reclaims_missing_pid_even_when_expired(
    tmp_path: Path,
) -> None:
    """Missing/invalid pid is never reclaimed even when hard_deadline_utc is expired."""
    from datetime import datetime, timedelta, timezone

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    pkt2 = tmp_path / "packet_missing_pid_v2.md"
    pkt2.write_text(
        pkt1.read_text(encoding="utf-8").replace(
            "- **Packet Version**: `1`", "- **Packet Version**: `2`"
        ),
        encoding="utf-8",
    )
    r2 = tmp_path / "readiness_missing_pid_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(hours=2)).isoformat()
    expired_iso = (now_dt - timedelta(minutes=10)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = "missing-pid-expired"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "reservation_id": res_id,
                "hard_deadline_utc": expired_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    led["state"] = "NEEDS_REPLAN"
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": expired_iso,
        }
    }
    led["g4_invocations_by_sha"] = {base_sha: 1}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": expired_iso,
    }
    t_data["sha_invocations"][base_sha] = 1
    task_runner.save_g4_tracker(t_path, t_data)

    reclaim_res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert reclaim_res["reclaimed"] == []
    assert not (att1 / ".reclaimed.json").exists()
    assert res_id in task_runner.load_g4_tracker(t_path)["in_flight"]
    assert task_runner.load_g4_tracker(t_path)["sha_invocations"][base_sha] == 1
    assert res_id in task_runner.load_ledger(ledger_path)["active_g4_reservations"]

    _, rc_replan, msg_replan = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_replan == 2
    assert "active in flight" in msg_replan


def test_reclaim_stage_a_crash_consistency_on_save_ledger_and_save_tracker_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Faults during Stage A save_ledger/save_g4_tracker leave no marker and retry refunds once."""
    from datetime import datetime, timedelta, timezone

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    pkt2 = tmp_path / "packet_fault_v2.md"
    pkt2.write_text(
        pkt1.read_text(encoding="utf-8").replace(
            "- **Packet Version**: `1`", "- **Packet Version**: `2`"
        ),
        encoding="utf-8",
    )
    r2 = tmp_path / "readiness_fault_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    proc = subprocess.Popen(
        [sys.executable, "-c", "pass"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    proc.wait(timeout=10)
    dead_pid = int(proc.pid)

    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-fault-stage-a"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    led["state"] = "NEEDS_REPLAN"
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    led["g4_invocations_by_sha"] = {base_sha: 1}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    t_data["sha_invocations"][base_sha] = 1
    task_runner.save_g4_tracker(t_path, t_data)

    # Fault 1: save_ledger raises OSError -> nothing persisted, no .reclaimed.json written.
    orig_save_ledger = task_runner.save_ledger
    orig_save_tracker = task_runner.save_g4_tracker

    def _fail_ledger(_p: Path, _d: dict[str, object]) -> None:
        raise OSError("simulated ledger disk failure")

    monkeypatch.setattr(task_runner, "save_ledger", _fail_ledger)
    with pytest.raises(OSError, match="simulated ledger disk failure"):
        task_runner.reclaim_stale_g4_reservations(
            tracker_path=t_path,
            ledger_path=ledger_path,
            attempt_roots=[att1.parent],
            repo_root=tmp_path,
            now_utc=now_dt,
        )
    assert not (att1 / ".reclaimed.json").exists()
    assert res_id in task_runner.load_ledger(ledger_path)["active_g4_reservations"]
    assert res_id in task_runner.load_g4_tracker(t_path)["in_flight"]

    # Fault 2: save_ledger succeeds, save_g4_tracker raises OSError -> no .reclaimed.json written.
    monkeypatch.setattr(task_runner, "save_ledger", orig_save_ledger)

    def _fail_tracker(_p: Path, _d: dict[str, object]) -> None:
        raise OSError("simulated tracker disk failure")

    monkeypatch.setattr(task_runner, "save_g4_tracker", _fail_tracker)
    with pytest.raises(OSError, match="simulated tracker disk failure"):
        task_runner.reclaim_stale_g4_reservations(
            tracker_path=t_path,
            ledger_path=ledger_path,
            attempt_roots=[att1.parent],
            repo_root=tmp_path,
            now_utc=now_dt,
        )
    assert not (att1 / ".reclaimed.json").exists()
    led_mid = task_runner.load_ledger(ledger_path)
    assert led_mid["active_g4_reservations"] == {}
    assert led_mid["g4_invocations_by_sha"][base_sha] == 0
    assert res_id in task_runner.load_g4_tracker(t_path)["in_flight"]
    assert task_runner.load_g4_tracker(t_path)["sha_invocations"][base_sha] == 1

    # Retry succeeds and finishes tracker refund + writes .reclaimed.json without double ledger refund.
    monkeypatch.setattr(task_runner, "save_g4_tracker", orig_save_tracker)
    led_after, rc_replan, msg_replan = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_replan == 0, msg_replan
    assert (att1 / ".reclaimed.json").is_file()
    assert led_after["active_g4_reservations"] == {}
    assert led_after["g4_invocations_by_sha"][base_sha] == 0
    trk_after = task_runner.load_g4_tracker(t_path)
    assert trk_after["in_flight"] == {}
    assert trk_after["sha_invocations"][base_sha] == 0
    reclaim_evs = [ev for ev in led_after["events"] if ev.get("kind") == "G4_RESERVATION_RECLAIMED"]
    assert len(reclaim_evs) == 1


def test_reconcile_raw_logs_codex_uses_gpt_rate_even_with_agy_provenance(
    tmp_path: Path,
) -> None:
    """Codex raw logs bill at gpt-6.2-sol ($2.50/1M) even if pass1.provenance.json is AGY."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=50.0)
    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=50.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)

    (att1 / "pass1.provenance.json").write_text(
        json.dumps({"backend": "agy", "model": "claude-opus-5-5-medium"}),
        encoding="utf-8",
    )
    (att1 / "pass1.codex-failed.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 1_000_000, "cached_input_tokens": 0, "output_tokens": 0},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (att1 / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "conversation_id": "conv-agy-1",
                "model": "claude-opus-5-5-medium",
                "usage": {"input_tokens": 1_000_000, "cache_read_tokens": 0, "output_tokens": 0},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    assert task_runner._reconcile_raw_logs_for_reclaim(att1, led, repo_root=tmp_path) is True
    # Codex log: 1M * $2.50 = $2.50; AGY log: 1M * $5.00 = $5.00 => total $7.50 (NOT $10.00).
    assert led["spent_api_equiv_usd"] == pytest.approx(7.50, abs=1e-6)
    # Second reclaim pass is idempotent.
    assert task_runner._reconcile_raw_logs_for_reclaim(att1, led, repo_root=tmp_path) is False
    assert led["spent_api_equiv_usd"] == pytest.approx(7.50, abs=1e-6)


def test_lock_order_consistency_missing_canonical_and_existing_child_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """record_replan and reclaim acquire all sorted trackers (incl. missing root) before ledger."""
    from contextlib import contextmanager

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(
        tmp_path, root_task_id="ROOT", packet_version=1, budget_usd=6.0
    )
    pkt2_text = pkt1.read_text(encoding="utf-8").replace(
        "- **Packet Version**: `1`", "- **Packet Version**: `2`"
    )
    pkt2 = tmp_path / "packet_lock_v2.md"
    pkt2.write_text(pkt2_text, encoding="utf-8")
    r2 = tmp_path / "readiness_lock_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    child_a_dir = tmp_path / "harness" / "runs" / "CHILD-A"
    child_a_dir.mkdir(parents=True, exist_ok=True)
    child_a_ledger = child_a_dir / "ledger.json"
    led = task_runner.init_or_load_ledger(
        child_a_ledger,
        root_task_id="ROOT",
        task_id="CHILD-A",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    led["state"] = "NEEDS_REPLAN"
    task_runner.save_ledger(child_a_ledger, led)
    (child_a_dir / "readiness.json").write_text(
        json.dumps({"root_task_id": "ROOT", "task_id": "CHILD-A", "status": "VALID"}),
        encoding="utf-8",
    )
    child_a_tracker = task_runner.default_g4_tracker_path("CHILD-A", repo_root=tmp_path)
    task_runner.save_g4_tracker(
        child_a_tracker, task_runner.load_g4_tracker(child_a_tracker, task_id="CHILD-A")
    )

    zz_dir = tmp_path / "harness" / "runs" / "ZZ-CHILD-B"
    zz_dir.mkdir(parents=True, exist_ok=True)
    (zz_dir / "packet.md").write_text(
        "# Packet\n\n- **Root Task ID**: `ROOT`\n- **Packet Version**: `1`\n",
        encoding="utf-8",
    )
    zz_tracker = task_runner.default_g4_tracker_path("ZZ-CHILD-B", repo_root=tmp_path)
    task_runner.save_g4_tracker(
        zz_tracker, task_runner.load_g4_tracker(zz_tracker, task_id="ZZ-CHILD-B")
    )

    # Canonical root tracker intentionally does NOT exist yet on disk.
    root_tracker = task_runner.default_g4_tracker_path("ROOT", repo_root=tmp_path)
    assert not root_tracker.exists()

    acquired: list[Path] = []
    orig_lock = task_runner._ledger_lock

    @contextmanager
    def _recording_lock(path: Path):
        acquired.append(Path(path).resolve())
        with orig_lock(path):
            yield

    monkeypatch.setattr(task_runner, "_ledger_lock", _recording_lock)

    led_after, rc_rep, msg_rep = task_runner.record_replan(
        child_a_ledger, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_rep == 0, msg_rep
    assert led_after["packet_version"] == 2

    expected_trackers_sorted = sorted(
        [
            child_a_tracker.resolve(),
            root_tracker.resolve(),
            zz_tracker.resolve(),
        ],
        key=lambda p: p.as_posix(),
    )
    ledger_res = child_a_ledger.resolve()
    assert ledger_res in acquired
    ledger_idx = acquired.index(ledger_res)
    for t_res in expected_trackers_sorted:
        assert t_res in acquired, f"Missing lock for {t_res}"
        assert acquired.index(t_res) < ledger_idx
    pre_ledger_locks = acquired[:ledger_idx]
    assert pre_ledger_locks == sorted(pre_ledger_locks, key=lambda p: p.as_posix())
    assert all(p == ledger_res for p in acquired[ledger_idx:])

    acquired.clear()
    task_runner.reclaim_stale_g4_reservations(
        tracker_path=root_tracker,
        ledger_path=child_a_ledger,
        attempt_roots=[child_a_dir / "attempts"],
        extra_tracker_paths=[zz_tracker, child_a_tracker],
        repo_root=tmp_path,
    )
    assert ledger_res in acquired
    ledger_idx_2 = acquired.index(ledger_res)
    assert acquired[:ledger_idx_2] == expected_trackers_sorted
    assert acquired[ledger_idx_2:] == [ledger_res]


def test_get_process_identity_posix_zombie_stat_returns_dead(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """POSIX /proc/<pid>/stat with Z/X/x state (even with parens in comm) returns (False, None)."""
    from harness.scripts import schema_utils

    fake_proc = tmp_path / "proc"
    stat_file = fake_proc / "12345" / "stat"
    stat_file.parent.mkdir(parents=True, exist_ok=True)
    real_path_cls = Path

    class _FakeProcPath:
        def __new__(cls, *args: object, **kwargs: object) -> Path:
            raw = str(args[0]) if args else ""
            if raw == "/proc/12345/stat":
                return stat_file
            if raw.startswith("/proc"):
                return fake_proc / raw[len("/proc") :].lstrip("/")
            return real_path_cls(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(schema_utils.os, "name", "posix")
    monkeypatch.setattr(schema_utils.os, "kill", lambda _pid, _sig: None)
    monkeypatch.setattr(schema_utils, "Path", _FakeProcPath)

    def _stat_line(state: str) -> str:
        return (
            f"12345 (my (weird) proc) {state} 1 12345 12345 0 -1 4194304 "
            "0 0 0 0 0 0 0 0 20 0 1 0 987654 0 0 18446744073709551615 "
            "0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0"
        )

    for dead_state in ("Z", "X", "x"):
        stat_file.write_text(_stat_line(dead_state), encoding="utf-8")
        assert schema_utils.get_process_identity(12345) == (False, None)

    stat_file.write_text(_stat_line("S"), encoding="utf-8")
    assert schema_utils.get_process_identity(12345) == (True, 987654)


def test_terminate_matching_process_tree_posix_pid_reuse_skips_kill_and_unknown_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POSIX killpg fallback re-checks identity before os.kill; reused PID skips kill, None fails closed."""
    from harness.scripts import schema_utils

    # Case A: PID reused between killpg(ESRCH) and os.kill fallback -> skip os.kill and return True.
    state_a = {"checks": 0, "kill_calls": 0}

    def _reused_identity(pid: int) -> tuple[bool, int | None]:
        assert pid == 4242
        state_a["checks"] += 1
        if state_a["checks"] <= 2:
            return True, 999111
        return True, 888222

    def _fake_killpg(_pgid: int, _sig: int) -> None:
        raise ProcessLookupError("no such process group")

    def _fake_kill(_pid: int, _sig: int) -> None:
        state_a["kill_calls"] += 1

    monkeypatch.setattr(schema_utils.os, "name", "posix")
    monkeypatch.setattr(schema_utils.signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(schema_utils.os, "killpg", _fake_killpg, raising=False)
    monkeypatch.setattr(schema_utils.os, "kill", _fake_kill, raising=False)
    monkeypatch.setattr(schema_utils, "get_process_identity", _reused_identity)

    assert schema_utils.terminate_matching_process_tree(4242, 999111) is True
    assert state_a["kill_calls"] == 0

    # Case B: fallback identity returns (True, None) -> skip os.kill and fail closed (False).
    state_b = {"checks": 0, "kill_calls": 0}

    def _unknown_on_fallback(pid: int) -> tuple[bool, int | None]:
        assert pid == 4242
        state_b["checks"] += 1
        if state_b["checks"] <= 2:
            return True, 999111
        return True, None

    def _fake_kill_b(_pid: int, _sig: int) -> None:
        state_b["kill_calls"] += 1

    monkeypatch.setattr(schema_utils, "get_process_identity", _unknown_on_fallback)
    monkeypatch.setattr(schema_utils.os, "kill", _fake_kill_b, raising=False)

    assert schema_utils.terminate_matching_process_tree(4242, 999111) is False
    assert state_b["kill_calls"] == 0


def test_terminate_matching_process_tree_posix_kills_separate_session_descendants_and_waits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """POSIX termination discovers separate-session descendants before killing parent and waits for all."""
    from harness.scripts import schema_utils

    fake_proc = tmp_path / "proc"
    real_path_cls = Path

    class _FakeProcTreePath:
        def __new__(cls, *args: object, **kwargs: object) -> Path:
            raw = str(args[0]) if args else ""
            if raw == "/proc":
                return fake_proc
            if raw.startswith("/proc/"):
                return fake_proc / raw[len("/proc/") :]
            return real_path_cls(*args, **kwargs)  # type: ignore[arg-type]

    def _write_proc_stat(pid: int, ppid: int, starttime: int) -> None:
        pdir = fake_proc / str(pid)
        pdir.mkdir(parents=True, exist_ok=True)
        (pdir / "stat").write_text(
            f"{pid} (worker) S {ppid} {pid} {pid} 0 -1 4194304 "
            f"0 0 0 0 0 0 0 0 20 0 1 0 {starttime} 0 0 18446744073709551615 "
            "0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0",
            encoding="utf-8",
        )

    def _setup_tree() -> dict[str, object]:
        for child in list(fake_proc.iterdir()) if fake_proc.exists() else []:
            shutil.rmtree(child)
        _write_proc_stat(1000, 1, 111)
        _write_proc_stat(2000, 1000, 222)
        _write_proc_stat(3000, 2000, 333)
        return {
            "alive": {1000: True, 2000: True, 3000: True},
            "ct": {1000: 111, 2000: 222, 3000: 333},
            "killed": [],
            "stubborn": set(),
        }

    state = _setup_tree()

    def _fake_identity(pid: int) -> tuple[bool, int | None]:
        alive_map = state["alive"]  # type: ignore[assignment]
        ct_map = state["ct"]  # type: ignore[assignment]
        if alive_map.get(pid):
            return True, ct_map[pid]
        return False, None

    def _mark_killed(pid: int) -> None:
        killed_list = state["killed"]  # type: ignore[assignment]
        killed_list.append(pid)
        stubborn = state["stubborn"]  # type: ignore[assignment]
        alive_map = state["alive"]  # type: ignore[assignment]
        if pid not in stubborn:
            alive_map[pid] = False
        # Simulate reparenting of child 2000 to PID 1 when parent 1000 dies.
        if pid == 1000 and (fake_proc / "1000").exists():
            shutil.rmtree(fake_proc / "1000")
            if alive_map.get(2000):
                _write_proc_stat(2000, 1, 222)

    def _fake_killpg(pgid: int, _sig: int) -> None:
        # 2000 and 3000 are in separate sessions, so killpg(1000) only hits 1000.
        if pgid == 1000:
            _mark_killed(1000)
            return
        raise ProcessLookupError("not a group leader")

    def _fake_kill(pid: int, _sig: int) -> None:
        _mark_killed(pid)

    monkeypatch.setattr(schema_utils.os, "name", "posix")
    monkeypatch.setattr(schema_utils.signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(schema_utils, "Path", _FakeProcTreePath)
    monkeypatch.setattr(schema_utils, "get_process_identity", _fake_identity)
    monkeypatch.setattr(schema_utils.os, "killpg", _fake_killpg, raising=False)
    monkeypatch.setattr(schema_utils.os, "kill", _fake_kill, raising=False)

    assert schema_utils.terminate_matching_process_tree(1000, 111) is True
    assert set(state["killed"]) == {1000, 2000, 3000}  # type: ignore[arg-type]

    # Subcase 2: verified grandchild 3000 refuses to die -> return False.
    state = _setup_tree()
    state["stubborn"] = {3000}
    clock = {"t": 0.0}

    def _fast_monotonic() -> float:
        clock["t"] += 1.0
        return clock["t"]

    monkeypatch.setattr(schema_utils.time, "monotonic", _fast_monotonic)
    monkeypatch.setattr(schema_utils.time, "sleep", lambda _s: None)
    assert schema_utils.terminate_matching_process_tree(1000, 111) is False
    assert 3000 in state["killed"]  # type: ignore[operator]

    # Subcase 3: ps fallback when /proc is unavailable.
    shutil.rmtree(fake_proc)
    state = {
        "alive": {1000: True, 2000: True, 3000: True},
        "ct": {1000: 111, 2000: 222, 3000: 333},
        "killed": [],
        "stubborn": set(),
    }

    def _fake_ps_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        if cmd[:2] == ["ps", "-eo"]:
            return subprocess.CompletedProcess(
                args=cmd,
                returncode=0,
                stdout=" 1000 1\n 2000 1000\n 3000 2000\n",
                stderr="",
            )
        return subprocess.CompletedProcess(args=cmd, returncode=1, stdout="", stderr="")

    monkeypatch.setattr(schema_utils.subprocess, "run", _fake_ps_run)
    assert schema_utils.terminate_matching_process_tree(1000, 111) is True
    assert set(state["killed"]) == {1000, 2000, 3000}  # type: ignore[arg-type]


def test_record_replan_refuses_orphan_live_or_legacy_attempt_lock_with_empty_maps(
    tmp_path: Path,
) -> None:
    """record_replan fails closed (rc==2) on live or legacy orphan .review-attempt.lock even with empty maps."""
    import os

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    pkt2 = tmp_path / "packet_orphan_v2.md"
    pkt2.write_text(
        pkt1.read_text(encoding="utf-8").replace(
            "- **Packet Version**: `1`", "- **Packet Version**: `2`"
        ),
        encoding="utf-8",
    )
    r2 = tmp_path / "readiness_orphan_v2.json"
    assert (
        brief_gate.main(
            ["--packet", str(pkt2), "--repo-root", str(tmp_path), "--out", str(r2)]
        )
        == 0
    )

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "NEEDS_REPLAN"
    led["active_g4_reservations"] = {}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"] = {}
    task_runner.save_g4_tracker(t_path, t_data)

    now_dt = datetime.now(UTC)
    future_iso = (now_dt + timedelta(hours=1)).isoformat()
    att_live = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / "orphan-live"
    att_live.mkdir(parents=True, exist_ok=True)
    (att_live / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
            }
        ),
        encoding="utf-8",
    )

    led_live, rc_live, msg_live = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_live == 2
    assert "active in flight" in msg_live
    assert led_live["packet_version"] == 1

    # Replace with legacy orphan lock (no pid/deadline) -> still refused.
    (att_live / ".review-attempt.lock").write_text(
        json.dumps({"candidate_sha": base_sha, "task_id": "T-RUN-01"}),
        encoding="utf-8",
    )
    led_legacy, rc_legacy, msg_legacy = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_legacy == 2
    assert "active in flight" in msg_legacy
    assert led_legacy["packet_version"] == 1

    # Replace with corrupt non-JSON orphan lock -> still refused.
    (att_live / ".review-attempt.lock").write_text("existing lock\n", encoding="utf-8")
    led_corrupt, rc_corrupt, msg_corrupt = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_corrupt == 2
    assert "active in flight" in msg_corrupt
    assert led_corrupt["packet_version"] == 1

    # dry_run=True lock does not block replan.
    (att_live / ".review-attempt.lock").write_text(
        json.dumps({"dry_run": True, "candidate_sha": base_sha}),
        encoding="utf-8",
    )
    led_dry, rc_dry, msg_dry = task_runner.record_replan(
        ledger_path, r2, packet_path=pkt2, human_approved=True, repo_root=tmp_path
    )
    assert rc_dry == 0, msg_dry
    assert led_dry["packet_version"] == 2


def test_reclaim_dead_wrapper_terminates_live_active_child_and_refuses_unkillable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-002/P2-001: dead wrapper PID kills live .active-pass-*.pid.json child or refuses reclaim."""
    from datetime import datetime, timedelta, timezone

    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-orphan-child"
    (att1 / ".dispatch-started.json").write_text(
        json.dumps({"reservation_id": res_id, "candidate_sha": base_sha}),
        encoding="utf-8",
    )
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    active_pid_file = att1 / ".active-pass-pass1.pid.json"
    active_pid_file.write_text(
        json.dumps({"pid": 42420, "process_create_time": 777888, "pass_name": "pass1"}),
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_data)

    state = {"child_alive": True, "allow_kill": False, "term_calls": []}

    def _fake_identity(pid: int) -> tuple[bool, int | None]:
        if pid == dead_pid:
            return False, None
        if pid == 42420:
            return (True, 777888) if state["child_alive"] else (False, None)
        return False, None

    def _fake_terminate(pid: int, ct: int | None) -> bool:
        state["term_calls"].append((pid, ct))
        if state["allow_kill"] and pid == 42420 and ct == 777888:
            state["child_alive"] = False
            return True
        return False

    monkeypatch.setattr(task_runner, "get_process_identity", _fake_identity)
    monkeypatch.setattr(task_runner, "terminate_matching_process_tree", _fake_terminate)

    # Subcase 1: child refuses to die -> fail closed, preserve in_flight and active pid file.
    res_fail = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_fail["reclaimed"] == []
    assert state["term_calls"] == [(42420, 777888)]
    assert active_pid_file.is_file()
    assert res_id in task_runner.load_g4_tracker(t_path)["in_flight"]
    assert res_id in task_runner.load_ledger(ledger_path)["active_g4_reservations"]

    # Subcase 2: child terminates cleanly -> unlink active pid file and reclaim Stage C.
    state["allow_kill"] = True
    state["term_calls"].clear()
    res_ok = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert state["term_calls"] == [(42420, 777888)]
    assert not active_pid_file.exists()
    assert len(res_ok["reclaimed"]) == 1
    assert task_runner.load_g4_tracker(t_path)["in_flight"] == {}
    assert task_runner.load_ledger(ledger_path)["active_g4_reservations"] == {}

    # Subcase 3: corrupt .active-pass-*.pid.json fails closed without reclaiming.
    att2 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att2-{base_sha[:12]}"
    att2.mkdir(parents=True, exist_ok=True)
    res_id_2 = f"{dead_pid}-corrupt-active-pid"
    (att2 / ".dispatch-started.json").write_text(
        json.dumps({"reservation_id": res_id_2, "candidate_sha": base_sha}),
        encoding="utf-8",
    )
    (att2 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id_2,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    corrupt_pid_file = att2 / ".active-pass-pass1.pid.json"
    corrupt_pid_file.write_text("{corrupt", encoding="utf-8")
    led2 = task_runner.load_ledger(ledger_path)
    led2["state"] = "REVIEW_FROZEN_G4"
    led2["active_g4_reservations"] = {
        res_id_2: {
            "candidate_sha": base_sha,
            "out_dir": task_runner._norm_attempt_dir(att2),
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led2)
    t_data2 = task_runner.load_g4_tracker(t_path)
    t_data2["in_flight"][res_id_2] = {
        "candidate_sha": base_sha,
        "out_dir": task_runner._norm_attempt_dir(att2),
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_data2)
    res_corrupt = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att2.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_corrupt["reclaimed"] == []
    assert corrupt_pid_file.is_file()
    assert res_id_2 in task_runner.load_g4_tracker(t_path)["in_flight"]
    assert res_id_2 in task_runner.load_ledger(ledger_path)["active_g4_reservations"]


def test_reclaim_stage_b_consolidated_preserves_unmaterialized_legacy_rounds(
    tmp_path: Path,
) -> None:
    """P2-002: Stage B CONSOLIDATED reclaim snapshots legacy rounds before inserting attempt."""
    from datetime import datetime, timedelta, timezone

    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-stage-b-legacy"

    (att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "PASSED",
                "passes_completed": 2,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["completed_rounds"] = 2
    t_data["packet_rounds"] = {"v1": 2}
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "packet_epoch": "v1",
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_data)

    res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res["reclaimed"]) == 1
    assert res["reclaimed"][0]["stage"] == "CONSOLIDATED"
    t_after = task_runner.load_g4_tracker(t_path)
    assert t_after["completed_rounds"] == 3
    assert t_after["packet_rounds"]["v1"] == 3


def test_h4b_reclaim_p2_002_malformed_raw_usage_blocks_reclaim_and_prevents_auto_resume(
    tmp_path: Path,
) -> None:
    """P2-002: Stage C reclaim marks BLOCKED and omits stage_c_dirs_by_sha on malformed raw usage."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-malformed-usage"

    (att1 / ".dispatch-started.json").write_text(
        json.dumps({"reservation_id": res_id, "candidate_sha": base_sha}), encoding="utf-8"
    )
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": -5, "cached_input_tokens": 0, "output_tokens": "bad"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_data)

    res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res["stage_c_dirs_by_sha"] == {}
    assert len(res["reclaimed"]) == 1
    assert res["reclaimed"][0]["gate_status"] == "BLOCKED"

    consol = json.loads((att1 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert consol["review_gate_status"] == "BLOCKED"
    assert any("malformed" in err.lower() for err in consol["errors"])

    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["state"] == "BLOCKED"
    assert led_after["last_g4_status"] == "BLOCKED"

    # P2-002 (Stage B CONSOLIDATED): BLOCKED_INFRA (interrupted_reclaimed=True) with malformed
    # usage in pass1.raw.jsonl must force BLOCKED, omit stage_c_dirs_by_sha, and record detail.
    att_b = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att2-{base_sha[:12]}"
    att_b.mkdir(parents=True, exist_ok=True)
    norm_att_b = task_runner._norm_attempt_dir(att_b)
    res_id_b = f"{dead_pid}-stage-b-malformed"
    (att_b / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 1,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )
    (att_b / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": -3, "cached_input_tokens": 0, "output_tokens": "bad"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    led_b = task_runner.load_ledger(ledger_path)
    led_b["state"] = "REVIEW_FROZEN_G4"
    led_b["candidate_sha"] = base_sha
    led_b["active_g4_reservations"] = {
        res_id_b: {
            "candidate_sha": base_sha,
            "out_dir": norm_att_b,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led_b)
    t_b = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_b["in_flight"][res_id_b] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att_b,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_b)

    res_b = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att_b.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert base_sha not in res_b["stage_c_dirs_by_sha"]
    assert res_b["stage_c_dirs_by_sha"] == {}
    assert len(res_b["reclaimed"]) == 1
    assert res_b["reclaimed"][0]["stage"] == "CONSOLIDATED"
    assert res_b["reclaimed"][0]["gate_status"] == "BLOCKED"
    assert res_b["reclaimed"][0].get("malformed_usage_errors")

    t_b_after = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    assert t_b_after["completed_attempts"][norm_att_b]["status"] == "BLOCKED"
    assert t_b_after["attempts"][res_id_b]["status"] == "BLOCKED"

    led_b_after = task_runner.load_ledger(ledger_path)
    assert led_b_after["state"] == "BLOCKED"
    assert led_b_after["last_g4_status"] == "BLOCKED"
    reclaim_ev = [
        ev for ev in led_b_after.get("events", []) if ev.get("kind") == "G4_RESERVATION_RECLAIMED"
    ][-1]
    assert reclaim_ev["detail"].get("malformed_usage_errors")


def test_h4b_reclaim_p1_002_stage_b_crash_recovery_preserves_interrupted_reclaimed_auto_link(
    tmp_path: Path,
) -> None:
    """P1-002: Stage B CONSOLIDATED preserves stage_c_dirs_by_sha when interrupted_reclaimed is True."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-stage-b-crash"

    (att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 1,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["g4_invocations_by_sha"] = {base_sha: 1}
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["sha_invocations"] = {base_sha: 1}
    t_data["in_flight"][res_id] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t_data)

    res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res["reclaimed"]) == 1
    assert res["reclaimed"][0]["stage"] == "CONSOLIDATED"
    assert res["stage_c_dirs_by_sha"] == {base_sha: [att1]}

    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["state"] == "BLOCKED_INFRA"
    assert led_after["last_g4_status"] == "BLOCKED_INFRA"
    assert led_after["g4_invocations_by_sha"][base_sha] == 1
    assert led_after["g4_rounds_total"] == 0


def test_h4b_reclaim_p1_002_orphan_stage_c_crash_before_ledger_and_tracker_save(
    tmp_path: Path,
) -> None:
    """P1-002: Orphan Stage C crash before ledger/tracker save recovers via Stage B without double-counting."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    # Case 1: Ledger + Tracker mode where Stage C wrote consolidated-review.json on an orphan
    # (empty active_g4_reservations & empty in_flight) and crashed before save_ledger / save_g4_tracker.
    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)

    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / ".dispatch-started.json").write_text(
        json.dumps({"dispatched_at_utc": past_iso, "candidate_sha": base_sha}),
        encoding="utf-8",
    )
    (att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 0,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["g4_invocations_by_sha"] = {base_sha: 1}
    led["active_g4_reservations"] = {}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["sha_invocations"] = {base_sha: 1}
    t_data["in_flight"] = {}
    t_data["completed_attempts"] = {}
    task_runner.save_g4_tracker(t_path, t_data)

    res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res["reclaimed"]) == 1
    assert res["reclaimed"][0]["stage"] == "CONSOLIDATED"
    assert res["stage_c_dirs_by_sha"] == {base_sha: [att1]}

    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["state"] == "BLOCKED_INFRA"
    assert led_after["last_g4_status"] == "BLOCKED_INFRA"
    assert led_after["last_g4_candidate_sha"] == base_sha
    assert led_after["g4_invocations_by_sha"][base_sha] == 1
    assert led_after["g4_rounds_total"] == 0

    trk_after = task_runner.load_g4_tracker(t_path)
    assert trk_after["completed_attempts"][norm_att1]["status"] == "BLOCKED_INFRA"
    assert trk_after["completed_rounds"] == 0
    assert trk_after["sha_invocations"][base_sha] == 1

    # Second call now sees settled tracker + ledger, stays non-mutating, and preserves stage_c_dirs_by_sha.
    res_settled = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_settled["reclaimed"] == []
    assert res_settled["stage_c_dirs_by_sha"] == {base_sha: [att1]}
    assert res_settled["mutated_tracker"] is False
    assert res_settled["mutated_ledger"] is False
    led_settled = task_runner.load_ledger(ledger_path)
    assert len(led_settled["events"]) == len(led_after["events"])
    assert led_settled["g4_invocations_by_sha"][base_sha] == 1
    assert led_settled["g4_rounds_total"] == 0
    trk_settled = task_runner.load_g4_tracker(t_path)
    assert trk_settled["completed_rounds"] == 0
    assert trk_settled["sha_invocations"][base_sha] == 1

    # Case 2: Ledgerless mode where tracker crashed before saving completed_attempts.
    t_less_path = task_runner.default_g4_tracker_path("T-LESS-ORPHAN", repo_root=tmp_path)
    t_less = task_runner.load_g4_tracker(t_less_path, task_id="T-LESS-ORPHAN")
    t_less["sha_invocations"] = {base_sha: 1}
    task_runner.save_g4_tracker(t_less_path, t_less)
    att_less = tmp_path / "harness" / "runs" / "T-LESS-ORPHAN" / "attempts" / f"att1-{base_sha[:12]}"
    att_less.mkdir(parents=True, exist_ok=True)
    (att_less / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-LESS-ORPHAN",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att_less / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 0,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )
    res_less = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_less_path,
        ledger_path=None,
        attempt_roots=[att_less.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res_less["reclaimed"]) == 1
    assert res_less["stage_c_dirs_by_sha"] == {base_sha: [att_less]}
    assert (
        task_runner.load_g4_tracker(t_less_path)["completed_attempts"][
            task_runner._norm_attempt_dir(att_less)
        ]["status"]
        == "BLOCKED_INFRA"
    )


def test_h4b_reclaim_p1_002_p2_001_orphan_blocked_stage_c_recovers_usage_and_ledger(
    tmp_path: Path,
) -> None:
    """P1-002 & P2-001: Orphan Stage C BLOCKED crash recovers raw usage, ledger, and tracker."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    # Case 1: Orphan consolidated-review.json with review_gate_status=="BLOCKED" and partial valid
    # + malformed raw usage crashed before save_ledger / save_g4_tracker.
    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)

    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / "pass1.raw.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "turn.completed",
                        "usage": {
                            "input_tokens": 100000,
                            "cached_input_tokens": 0,
                            "output_tokens": 50000,
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "turn.completed",
                        "usage": {
                            "input_tokens": 1000,
                            "cached_input_tokens": 0,
                            "output_tokens": "bad",
                        },
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    (att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED",
                "interrupted_reclaimed": True,
                "passes_completed": 0,
                "blocking_open_count": 0,
                "errors": ["Unbillable malformed token usage in pass1.raw.jsonl."],
            }
        ),
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["g4_invocations_by_sha"] = {base_sha: 1}
    led["active_g4_reservations"] = {}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["sha_invocations"] = {base_sha: 1}
    t_data["in_flight"] = {}
    t_data["completed_attempts"] = {}
    task_runner.save_g4_tracker(t_path, t_data)

    res = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res["reclaimed"]) == 1
    assert res["reclaimed"][0]["stage"] == "CONSOLIDATED"
    assert res["reclaimed"][0]["gate_status"] == "BLOCKED"
    assert res["stage_c_dirs_by_sha"] == {}

    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["state"] == "BLOCKED"
    assert led_after["last_g4_status"] == "BLOCKED"
    assert led_after["last_g4_candidate_sha"] == base_sha
    assert led_after["spent_api_equiv_usd"] > 0.0
    assert led_after["g4_rounds_total"] == 0
    reclaim_evs = [
        ev for ev in led_after.get("events", []) if ev.get("kind") == "G4_RESERVATION_RECLAIMED"
    ]
    assert len(reclaim_evs) == 1
    assert reclaim_evs[0]["detail"].get("malformed_usage_errors")

    trk_after = task_runner.load_g4_tracker(t_path)
    assert trk_after["completed_attempts"][norm_att1]["status"] == "BLOCKED"
    assert trk_after["completed_rounds"] == 1
    assert trk_after["sha_invocations"][base_sha] == 1

    # Subsequent reclaim is idempotent and never adds BLOCKED to stage_c_dirs_by_sha.
    res_again = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_again["reclaimed"] == []
    assert res_again["stage_c_dirs_by_sha"] == {}
    assert res_again["mutated_tracker"] is False
    assert res_again["mutated_ledger"] is False
    assert task_runner.load_ledger(ledger_path)["spent_api_equiv_usd"] == pytest.approx(
        led_after["spent_api_equiv_usd"], abs=1e-9
    )

    # Case 2: Tracker already saved BLOCKED while ledger remained BLOCKED_INFRA on matching SHA.
    led_infra = task_runner.load_ledger(ledger_path)
    led_infra["state"] = "BLOCKED_INFRA"
    led_infra["last_g4_status"] = "BLOCKED_INFRA"
    led_infra["candidate_sha"] = base_sha
    task_runner.save_ledger(ledger_path, led_infra)

    res_partial = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert len(res_partial["reclaimed"]) == 1
    assert res_partial["reclaimed"][0]["gate_status"] == "BLOCKED"
    assert res_partial["stage_c_dirs_by_sha"] == {}
    assert task_runner.load_ledger(ledger_path)["state"] == "BLOCKED"
    assert task_runner.load_ledger(ledger_path)["last_g4_status"] == "BLOCKED"

    # Case 3: Reconciled valid usage exceeds budget_limit_usd -> PAUSED_BUDGET takes precedence.
    led_budget = task_runner.load_ledger(ledger_path)
    led_budget["state"] = "REVIEW_FROZEN_G4"
    led_budget["budget_limit_usd"] = 0.01
    led_budget["usage_by_conversation"] = {}
    led_budget["spent_api_equiv_usd"] = 0.0
    task_runner.save_ledger(ledger_path, led_budget)
    t_reset = task_runner.load_g4_tracker(t_path)
    t_reset["completed_attempts"] = {}
    task_runner.save_g4_tracker(t_path, t_reset)

    res_budget = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_budget["stage_c_dirs_by_sha"] == {}
    led_budget_after = task_runner.load_ledger(ledger_path)
    assert led_budget_after["state"] == "PAUSED_BUDGET"
    assert led_budget_after["last_g4_status"] == "BLOCKED"
    assert task_runner.load_g4_tracker(t_path)["completed_attempts"][norm_att1]["status"] == "BLOCKED"


def test_h4b_reclaim_p1_001_idempotent_autolink_preflight_and_terminal_clear(
    tmp_path: Path,
) -> None:
    """P1-001: Settled BLOCKED_INFRA auto-links across _preflight_g4_caps and clears on terminal."""
    from harness.scripts import codex_room_review

    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    (tmp_path / "harness").mkdir(parents=True, exist_ok=True)
    (tmp_path / "harness" / "model-policy.json").write_text(
        json.dumps(
            {
                "excluded_model_prefixes": list(task_runner.DEFAULT_EXCLUDED_MODEL_PREFIXES),
                "roles": {
                    "independent_reviewer": {"primary": "gpt-6.2-sol"},
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-carbon-high"]
                    },
                },
                "circuit_breakers": {
                    "max_g4_rounds_per_root_task": 6,
                    "max_g4_rounds_per_packet_version": 3,
                    "max_g4_invocations_per_candidate_sha": 2,
                    "max_transient_retries_per_provider_pass": 1,
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "candidate")
    cand_sha = _git(tmp_path, "rev-parse", "HEAD")

    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    run_dir = tmp_path / "harness" / "runs" / "T-RUN-01"
    ledger_path = run_dir / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    att1 = run_dir / "attempts" / f"att1-{cand_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)

    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "hard_deadline_utc": future_iso,
                "candidate_sha": cand_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": cand_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 1,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )

    led["state"] = "BLOCKED_INFRA"
    led["candidate_sha"] = cand_sha
    led["last_g4_candidate_sha"] = cand_sha
    led["last_g4_status"] = "BLOCKED_INFRA"
    led["g4_invocations_by_sha"] = {cand_sha: 1}
    led["active_g4_reservations"] = {}
    task_runner.save_ledger(ledger_path, led)

    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t_data["sha_invocations"] = {cand_sha: 1}
    t_data["completed_attempts"] = {
        norm_att1: {
            "candidate_sha": cand_sha,
            "status": "BLOCKED_INFRA",
            "completed_at_utc": past_iso,
        }
    }
    task_runner.save_g4_tracker(t_path, t_data)

    # Calling _preflight_g4_caps without --resume-from after crash between reclaim and
    # reservation must auto-link att1 and reserve att2 without refunding sha_invocations.
    att2 = run_dir / "attempts" / f"att2-{cand_sha[:12]}"
    args = codex_room_review._build_parser().parse_args(
        [
            "--commit",
            cand_sha,
            "--task-id",
            "T-RUN-01",
            "--task-packet",
            str(pkt),
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(tmp_path),
            "--out-dir",
            str(att2),
            "--backend",
            "codex",
        ]
    )
    assert args.resume_from is None
    rc, trk_out, res_id = codex_room_review._preflight_g4_caps(
        args, att2, tmp_path, cand_sha, ledger_path
    )
    assert rc is None
    assert trk_out == t_path
    assert res_id is not None
    assert args.resume_from == att1

    led_reserved = task_runner.load_ledger(ledger_path)
    assert led_reserved["g4_invocations_by_sha"][cand_sha] == 2
    assert res_id in led_reserved["active_g4_reservations"]
    trk_reserved = task_runner.load_g4_tracker(t_path)
    assert trk_reserved["sha_invocations"][cand_sha] == 2
    assert res_id in trk_reserved["in_flight"]

    # While att2 is actively reserved (live PID), att1 must NOT be returned in stage_c_dirs_by_sha.
    res_active = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_active["stage_c_dirs_by_sha"] == {}

    # Once a subsequent attempt finishes with PASSED, CHANGES_REQUESTED, or BLOCKED,
    # att1 is superseded and must no longer be returned in stage_c_dirs_by_sha.
    for terminal_status, ledger_state in (
        ("PASSED", "READY_FOR_ACCEPTANCE"),
        ("CHANGES_REQUESTED", "ACTIVE_PEER_G1"),
        ("BLOCKED", "BLOCKED"),
    ):
        att2.mkdir(parents=True, exist_ok=True)
        (att2 / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": cand_sha,
                    "review_gate_status": terminal_status,
                    "passes_completed": 2,
                }
            ),
            encoding="utf-8",
        )
        t_term = task_runner.load_g4_tracker(t_path)
        t_term["in_flight"] = {}
        t_term["completed_attempts"][task_runner._norm_attempt_dir(att2)] = {
            "candidate_sha": cand_sha,
            "status": terminal_status,
            "completed_at_utc": now_dt.isoformat(),
        }
        task_runner.save_g4_tracker(t_path, t_term)

        led_term = task_runner.load_ledger(ledger_path)
        led_term["active_g4_reservations"] = {}
        led_term["state"] = ledger_state
        led_term["last_g4_status"] = terminal_status
        led_term["last_g4_candidate_sha"] = cand_sha
        task_runner.save_ledger(ledger_path, led_term)

        res_term = task_runner.reclaim_stale_g4_reservations(
            tracker_path=t_path,
            ledger_path=ledger_path,
            attempt_roots=[att1.parent],
            repo_root=tmp_path,
            now_utc=now_dt,
        )
        assert res_term["reclaimed"] == []
        assert res_term["stage_c_dirs_by_sha"] == {}


def test_h4b_reclaim_p2_002_raw_log_write_failed_blocks_stage_c_and_stage_b(
    tmp_path: Path,
) -> None:
    """P2-002: raw_log_write_failed in pass*.stderr.log marks BLOCKED and blocks auto-resume."""
    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    dead_pid = int(dead_proc.pid)

    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    ledger_path = tmp_path / "harness" / "runs" / "T-RUN-01" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-RUN-01", base_sha=base_sha, budget_usd=6.0
    )
    t_path = task_runner.default_g4_tracker_path("T-RUN-01", repo_root=tmp_path)

    # Subcase 1: Stage C with empty pass1.raw.jsonl and raw_log_write_failed in pass1.stderr.log.
    att1 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att1-{base_sha[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id_1 = f"{dead_pid}-stderr-empty-raw"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id_1,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / "pass1.raw.jsonl").write_text("", encoding="utf-8")
    (att1 / "pass1.stderr.log").write_text(
        "[codex_room_review] pass=pass1 terminated: raw_log_write_failed: disk full\n",
        encoding="utf-8",
    )

    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = base_sha
    led["active_g4_reservations"] = {
        res_id_1: {
            "candidate_sha": base_sha,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)
    t1 = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t1["in_flight"][res_id_1] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t1)

    res1 = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att1.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res1["stage_c_dirs_by_sha"] == {}
    assert len(res1["reclaimed"]) == 1
    assert res1["reclaimed"][0]["gate_status"] == "BLOCKED"
    consol1 = json.loads((att1 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert consol1["review_gate_status"] == "BLOCKED"
    assert any("raw_log_write_failed" in e for e in consol1["errors"])
    led1_after = task_runner.load_ledger(ledger_path)
    assert led1_after["state"] == "BLOCKED"
    assert led1_after["last_g4_status"] == "BLOCKED"
    ev1 = [e for e in led1_after["events"] if e.get("kind") == "G4_RESERVATION_RECLAIMED"][-1]
    assert any("raw_log_write_failed" in err for err in ev1["detail"].get("malformed_usage_errors", []))
    assert task_runner.load_g4_tracker(t_path)["completed_attempts"][norm_att1]["status"] == "BLOCKED"

    # Subcase 2: Stage C with valid pass1.raw.jsonl usage BEFORE raw_log_write_failed still bills
    # valid usage while blocking auto-resume.
    att2 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att2-{base_sha[:12]}"
    att2.mkdir(parents=True, exist_ok=True)
    norm_att2 = task_runner._norm_attempt_dir(att2)
    res_id_2 = f"{dead_pid}-stderr-valid-raw"
    (att2 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id_2,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-RUN-01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att2 / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 50000, "cached_input_tokens": 0, "output_tokens": 10000},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (att2 / "pass1.stderr.log").write_text(
        "[codex_room_review] pass=pass1 terminated: raw_log_write_failed: No space left\n",
        encoding="utf-8",
    )
    led2 = task_runner.load_ledger(ledger_path)
    led2["state"] = "REVIEW_FROZEN_G4"
    led2["candidate_sha"] = base_sha
    led2["active_g4_reservations"] = {
        res_id_2: {
            "candidate_sha": base_sha,
            "out_dir": norm_att2,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led2)
    t2 = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t2["in_flight"][res_id_2] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att2,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t2)

    res2 = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att2.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res2["stage_c_dirs_by_sha"] == {}
    assert res2["reclaimed"][0]["gate_status"] == "BLOCKED"
    led2_after = task_runner.load_ledger(ledger_path)
    assert led2_after["state"] == "BLOCKED"
    assert led2_after["spent_api_equiv_usd"] > 0.0

    # Subcase 3: Stage B defense-in-depth forces BLOCKED when pass1.stderr.log has marker.
    att3 = tmp_path / "harness" / "runs" / "T-RUN-01" / "attempts" / f"att3-{base_sha[:12]}"
    att3.mkdir(parents=True, exist_ok=True)
    norm_att3 = task_runner._norm_attempt_dir(att3)
    res_id_3 = f"{dead_pid}-stage-b-stderr"
    (att3 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": base_sha,
                "review_gate_status": "BLOCKED_INFRA",
                "interrupted_reclaimed": True,
                "passes_completed": 1,
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )
    (att3 / "pass1.stderr.log").write_text(
        "[codex_room_review] pass=pass1 terminated: raw_log_write_failed: io error\n",
        encoding="utf-8",
    )
    led3 = task_runner.load_ledger(ledger_path)
    led3["state"] = "REVIEW_FROZEN_G4"
    led3["candidate_sha"] = base_sha
    led3["active_g4_reservations"] = {
        res_id_3: {
            "candidate_sha": base_sha,
            "out_dir": norm_att3,
            "packet_version": 1,
            "task_id": "T-RUN-01",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led3)
    t3 = task_runner.load_g4_tracker(t_path, task_id="T-RUN-01")
    t3["in_flight"][res_id_3] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att3,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_path, t3)

    res3 = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_path,
        ledger_path=ledger_path,
        attempt_roots=[att3.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res3["stage_c_dirs_by_sha"] == {}
    assert res3["reclaimed"][0]["stage"] == "CONSOLIDATED"
    assert res3["reclaimed"][0]["gate_status"] == "BLOCKED"
    assert task_runner.load_ledger(ledger_path)["state"] == "BLOCKED"
    assert task_runner.load_g4_tracker(t_path)["completed_attempts"][norm_att3]["status"] == "BLOCKED"

    # Subcase 4: Ledgerless Stage C with raw_log_write_failed in pass1.stderr.log.
    t_less_path = task_runner.default_g4_tracker_path("T-LESS-STDERR", repo_root=tmp_path)
    att_less = (
        tmp_path / "harness" / "runs" / "T-LESS-STDERR" / "attempts" / f"att1-{base_sha[:12]}"
    )
    att_less.mkdir(parents=True, exist_ok=True)
    norm_att_less = task_runner._norm_attempt_dir(att_less)
    res_id_less = f"{dead_pid}-less-stderr"
    (att_less / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_id_less,
                "hard_deadline_utc": future_iso,
                "candidate_sha": base_sha,
                "task_id": "T-LESS-STDERR",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att_less / "pass1.stderr.log").write_text(
        "[codex_room_review] pass=pass1 terminated: raw_log_write_failed: broken pipe\n",
        encoding="utf-8",
    )
    t_less = task_runner.load_g4_tracker(t_less_path, task_id="T-LESS-STDERR")
    t_less["in_flight"][res_id_less] = {
        "candidate_sha": base_sha,
        "out_dir": norm_att_less,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_less_path, t_less)

    res_less = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_less_path,
        ledger_path=None,
        attempt_roots=[att_less.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert res_less["stage_c_dirs_by_sha"] == {}
    assert res_less["reclaimed"][0]["gate_status"] == "BLOCKED"
    consol_less = json.loads((att_less / "consolidated-review.json").read_text(encoding="utf-8"))
    assert consol_less["review_gate_status"] == "BLOCKED"
    assert (
        task_runner.load_g4_tracker(t_less_path)["completed_attempts"][norm_att_less]["status"]
        == "BLOCKED"
    )


def _make_split_packet_and_readiness(
    root: Path,
    template_pkt: Path,
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    budget_usd: float = 6.0,
) -> tuple[Path, Path]:
    pkt_text = (
        template_pkt.read_text(encoding="utf-8")
        .replace("- **Root Task ID**: `T-RUN-01`", f"- **Root Task ID**: `{root_task_id}`")
        .replace("- **Task ID**: `T-RUN-01`", f"- **Task ID**: `{task_id}`")
        .replace("- **Packet Version**: `1`", f"- **Packet Version**: `{packet_version}`")
        .replace("- **Budget USD**: `6.00`", f"- **Budget USD**: `{budget_usd:.2f}`")
    )
    pkt_path = root / f"packet_{task_id}_v{packet_version}.md"
    pkt_path.write_text(pkt_text, encoding="utf-8")
    r_path = root / f"readiness_{task_id}_v{packet_version}.json"
    rc = brief_gate.main(
        ["--packet", str(pkt_path), "--repo-root", str(root), "--out", str(r_path)]
    )
    assert rc == 0
    return pkt_path, r_path


def test_h5_reached_cap_forces_split_replan_and_escalates_on_second_cap_increase(
    tmp_path: Path,
) -> None:
    """H5: Reached cap requires split replan, allows max 1 human cap increase, 2nd -> ESCALATE_TO_HUMAN."""
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    ledger_path = tmp_path / "harness" / "runs" / "ROOT" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="ROOT", base_sha=base_sha, budget_usd=6.0
    )
    assert led["human_cap_increases_used"] == 0
    assert led["split_replan_history"] == []

    led["total_candidates"] = 6
    led["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_path, led)

    # 1. Reached cap + unchanged task_id ('ROOT') -> refused (rc == 2), caps & state untouched.
    pkt_unchanged, r_unchanged = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT", task_id="ROOT", packet_version=2, budget_usd=6.0
    )
    led_unch, rc_unch, msg_unch = task_runner.record_replan(
        ledger_path,
        r_unchanged,
        packet_path=pkt_unchanged,
        human_approved=True,
        max_total_candidates=7,
        repo_root=tmp_path,
    )
    assert rc_unch == 2
    assert "splits the packet" in msg_unch
    assert led_unch["state"] == "PAUSED_BUDGET"
    assert led_unch["human_cap_increases_used"] == 0
    assert led_unch["circuit_breakers"]["max_total_candidates_per_root_task"] == 6
    assert led_unch["split_replan_history"] == []

    # 2. Invalid split_children on split packet ROOT-PART-A -> refused (rc == 2), no mutation.
    pkt_part_a, r_part_a = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT",
        task_id="ROOT-PART-A",
        packet_version=2,
        budget_usd=6.0,
    )
    bad_children_cases = [
        [],
        ["ROOT", "ROOT-PART-A"],
        ["ROOT-PART-B"],
        ["ROOT-PART-A", "ROOT-PART-A"],
        ["../escape", "ROOT-PART-A"],
    ]
    for bad_children in bad_children_cases:
        led_bad, rc_bad, _ = task_runner.record_replan(
            ledger_path,
            r_part_a,
            packet_path=pkt_part_a,
            human_approved=True,
            max_total_candidates=7,
            split_children=bad_children,
            repo_root=tmp_path,
        )
        assert rc_bad == 2
        assert led_bad["state"] == "PAUSED_BUDGET"
        assert led_bad["human_cap_increases_used"] == 0
        assert led_bad["circuit_breakers"]["max_total_candidates_per_root_task"] == 6

    # Invalid split_children even when not requires_split -> still rejected (rc == 2).
    clean_ledger_path = tmp_path / "harness" / "runs" / "ROOT-CLEAN" / "ledger.json"
    clean_led = task_runner.init_or_load_ledger(
        clean_ledger_path, root_task_id="ROOT-CLEAN", base_sha=base_sha, budget_usd=6.0
    )
    clean_led["state"] = "NEEDS_REPLAN"
    task_runner.save_ledger(clean_ledger_path, clean_led)
    pkt_clean_v2, r_clean_v2 = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-CLEAN",
        task_id="ROOT-CLEAN-A",
        packet_version=2,
        budget_usd=6.0,
    )
    _, rc_bad_clean, _ = task_runner.record_replan(
        clean_ledger_path,
        r_clean_v2,
        packet_path=pkt_clean_v2,
        human_approved=True,
        split_children=["ROOT-CLEAN", "ROOT-CLEAN-A"],
        repo_root=tmp_path,
    )
    assert rc_bad_clean == 2
    assert task_runner.load_ledger(clean_ledger_path)["state"] == "NEEDS_REPLAN"

    # 3. Valid structured split replan via CLI (1st cap increase) -> succeeds (rc == 0).
    rc_split_cli = task_runner.main(
        [
            "record-replan",
            "--ledger",
            str(ledger_path),
            "--readiness",
            str(r_part_a),
            "--packet",
            str(pkt_part_a),
            "--human-approved",
            "--max-total-candidates",
            "7",
            "--split-children",
            "ROOT-PART-A,ROOT-PART-B",
            "--split-reason",
            "Isolate H5 failure mode",
            "--repo-root",
            str(tmp_path),
        ]
    )
    assert rc_split_cli == 0
    after_split = task_runner.load_ledger(ledger_path)
    assert after_split["state"] == "ACTIVE_PEER_G1"
    assert after_split["task_id"] == "ROOT-PART-A"
    assert after_split["human_cap_increases_used"] == 1
    assert after_split["circuit_breakers"]["max_total_candidates_per_root_task"] == 7
    assert len(after_split["split_replan_history"]) == 1
    hist = after_split["split_replan_history"][0]
    assert hist["from_task_id"] == "ROOT"
    assert hist["to_task_id"] == "ROOT-PART-A"
    assert hist["split_children"] == ["ROOT-PART-A", "ROOT-PART-B"]
    assert hist["split_reason"] == "Isolate H5 failure mode"
    assert hist["cap_increased"] is True

    # 4a. Second human-approved cap increase (--max-g4-rounds 8) -> ESCALATE_TO_HUMAN (rc == 2).
    pkt_part_c, r_part_c = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT",
        task_id="ROOT-PART-C",
        packet_version=3,
        budget_usd=6.0,
    )
    rc_esc_g4 = task_runner.main(
        [
            "record-replan",
            "--ledger",
            str(ledger_path),
            "--readiness",
            str(r_part_c),
            "--packet",
            str(pkt_part_c),
            "--human-approved",
            "--max-g4-rounds",
            "8",
            "--split-children",
            "ROOT-PART-C",
            "--repo-root",
            str(tmp_path),
        ]
    )
    assert rc_esc_g4 == 2
    escalated = task_runner.load_ledger(ledger_path)
    assert escalated["state"] == "ESCALATE_TO_HUMAN"
    assert escalated["human_cap_increases_used"] == 1
    assert escalated["circuit_breakers"]["max_g4_rounds_per_root_task"] == 6
    assert escalated["task_id"] == "ROOT-PART-A"
    assert any(ev.get("kind") == "ESCALATE_TO_HUMAN" for ev in escalated["events"])

    # 4b. Second human-approved cap increase via budget_usd raise -> ESCALATE_TO_HUMAN (rc == 2).
    budget_ledger_path = tmp_path / "harness" / "runs" / "ROOT-BUDGET" / "ledger.json"
    b_led = task_runner.init_or_load_ledger(
        budget_ledger_path, root_task_id="ROOT-BUDGET", base_sha=base_sha, budget_usd=6.0
    )
    b_led["total_candidates"] = 6
    b_led["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(budget_ledger_path, b_led)

    pkt_b_a, r_b_a = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-BUDGET",
        task_id="ROOT-BUDGET-A",
        packet_version=2,
        budget_usd=6.0,
    )
    _, rc_b1, msg_b1 = task_runner.record_replan(
        budget_ledger_path,
        r_b_a,
        packet_path=pkt_b_a,
        human_approved=True,
        max_total_candidates=7,
        split_children=["ROOT-BUDGET-A"],
        repo_root=tmp_path,
    )
    assert rc_b1 == 0, msg_b1
    assert task_runner.load_ledger(budget_ledger_path)["human_cap_increases_used"] == 1

    pkt_b_c, r_b_c = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-BUDGET",
        task_id="ROOT-BUDGET-C",
        packet_version=3,
        budget_usd=10.0,
    )
    led_b2, rc_b2, msg_b2 = task_runner.record_replan(
        budget_ledger_path,
        r_b_c,
        packet_path=pkt_b_c,
        human_approved=True,
        split_children=["ROOT-BUDGET-C"],
        repo_root=tmp_path,
    )
    assert rc_b2 == 2
    assert "ESCALATE_TO_HUMAN" in msg_b2
    assert led_b2["state"] == "ESCALATE_TO_HUMAN"
    assert led_b2["human_cap_increases_used"] == 1
    assert led_b2["budget_limit_usd"] == pytest.approx(6.0)
    assert any(ev.get("kind") == "ESCALATE_TO_HUMAN" for ev in led_b2["events"])


def test_h5_escalate_to_human_is_terminal_and_corrupt_fields_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """ESCALATE_TO_HUMAN refuses dispatch/replan/peer/gate/G4; corrupt H5 ledger fields raise."""
    from harness.scripts import codex_room_review

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    ledger_path = tmp_path / "harness" / "runs" / "ROOT-TERM" / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="ROOT-TERM", base_sha=base_sha, budget_usd=6.0
    )

    # Backfill check on legacy ledger missing H5 fields.
    raw = json.loads(ledger_path.read_text(encoding="utf-8"))
    raw.pop("human_cap_increases_used", None)
    raw.pop("split_replan_history", None)
    ledger_path.write_text(json.dumps(raw, indent=2) + "\n", encoding="utf-8")
    loaded = task_runner.load_ledger(ledger_path)
    assert loaded["human_cap_increases_used"] == 0
    assert loaded["split_replan_history"] == []

    # Transition to ESCALATE_TO_HUMAN and verify all mutating entrypoints refuse (rc == 2).
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "cand for terminal check")
    cand_sha = _git(tmp_path, "rev-parse", "HEAD")

    loaded["state"] = "ESCALATE_TO_HUMAN"
    loaded["candidate_sha"] = cand_sha
    loaded["total_candidates"] = 1
    loaded["g4_rounds_total"] = 1
    loaded["human_cap_increases_used"] = 0
    events_before_non_sat = len(loaded.get("events", []))
    task_runner.save_ledger(ledger_path, loaded)

    pkt_a, r_a = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-TERM", task_id="ROOT-TERM-A", packet_version=2
    )
    # Non-saturated ESCALATE_TO_HUMAN ledger must still refuse record_replan without mutating events.
    led_non_sat, rc_non_sat, msg_non_sat = task_runner.record_replan(
        ledger_path,
        r_a,
        packet_path=pkt_a,
        human_approved=True,
        repo_root=tmp_path,
    )
    assert rc_non_sat == 2
    assert "Refusing replan: ledger is halted in ESCALATE_TO_HUMAN." in msg_non_sat
    assert led_non_sat["state"] == "ESCALATE_TO_HUMAN"
    assert len(led_non_sat["events"]) == events_before_non_sat

    loaded["total_candidates"] = 6
    loaded["g4_rounds_total"] = 6
    loaded["human_cap_increases_used"] = 1
    task_runner.save_ledger(ledger_path, loaded)

    ok_disp, led_disp, rc_disp, _ = task_runner.check_dispatch(
        ledger_path, r_a, pkt_a, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok_disp is False and rc_disp == 2
    assert led_disp["state"] == "ESCALATE_TO_HUMAN"

    led_rep, rc_rep, msg_rep = task_runner.record_replan(
        ledger_path,
        r_a,
        packet_path=pkt_a,
        human_approved=True,
        split_children=["ROOT-TERM-A"],
        repo_root=tmp_path,
    )
    assert rc_rep == 2
    assert "Refusing replan: ledger is halted in ESCALATE_TO_HUMAN." in msg_rep
    assert led_rep["state"] == "ESCALATE_TO_HUMAN"

    out_peer, led_peer, rc_peer = task_runner.record_peer_outcome(
        ledger_path,
        signal="CANDIDATE_READY",
        candidate_sha=cand_sha,
        readiness_path=r_a,
        packet_path=pkt_a,
        repo_root=tmp_path,
    )
    assert out_peer == "ESCALATE_TO_HUMAN" and rc_peer == 2
    assert led_peer["state"] == "ESCALATE_TO_HUMAN"
    assert led_peer["total_candidates"] == 6

    led_gate, rc_gate = task_runner.record_gate_outcome(
        ledger_path, gate="G4", outcome="CHANGES_REQUESTED", candidate_sha=cand_sha
    )
    assert rc_gate == 2
    assert led_gate["state"] == "ESCALATE_TO_HUMAN"
    assert led_gate["g4_rounds_total"] == 6

    # G4 codex_room_review refuses execution and does not overwrite ESCALATE_TO_HUMAN.
    capsys.readouterr()
    rc_g4_cli = codex_room_review.main(
        [
            "--task-id",
            "ROOT-TERM",
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(tmp_path),
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(tmp_path / "g4_out_escalated"),
        ]
    )
    g4_stderr = capsys.readouterr().err
    assert rc_g4_cli == 2
    assert "ESCALATE_TO_HUMAN" in g4_stderr
    assert task_runner.load_ledger(ledger_path)["state"] == "ESCALATE_TO_HUMAN"

    # Corrupt H5 fields raise ValueError on load_ledger.
    corrupt_cases: list[tuple[str, object]] = [
        ("human_cap_increases_used", True),
        ("human_cap_increases_used", -1),
        ("human_cap_increases_used", "1"),
        ("split_replan_history", "not-a-list"),
        ("split_replan_history", ["not-a-dict"]),
    ]
    base_snapshot = json.loads(ledger_path.read_text(encoding="utf-8"))
    for field, bad_val in corrupt_cases:
        corrupt = dict(base_snapshot)
        corrupt[field] = bad_val
        ledger_path.write_text(json.dumps(corrupt, indent=2) + "\n", encoding="utf-8")
        with pytest.raises(ValueError):
            task_runner.load_ledger(ledger_path)


def test_h5_escalate_to_human_preserved_across_g4_reclaim_abort_and_outcome(
    tmp_path: Path,
) -> None:
    """ESCALATE_TO_HUMAN is never overwritten by Stage C reclaim, G4 abort, or G4 outcome."""
    from harness.scripts import codex_room_review

    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 7\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "cand for g4 terminal checks")
    cand_sha = _git(tmp_path, "rev-parse", "HEAD")

    dead_pid = 999998
    now_dt = datetime.now(UTC)
    past_iso = (now_dt - timedelta(minutes=5)).isoformat()
    future_iso = (now_dt + timedelta(minutes=30)).isoformat()

    # 1. Stage C dead-PID orphan reclaim (stage_c_gate == BLOCKED) preserves ESCALATE_TO_HUMAN.
    ledger_blk = tmp_path / "harness" / "runs" / "ROOT-SC-BLK" / "ledger.json"
    t_blk = task_runner.default_g4_tracker_path("ROOT-SC-BLK", repo_root=tmp_path)
    att_blk = tmp_path / "harness" / "runs" / "ROOT-SC-BLK" / "attempts" / f"att1-{cand_sha[:12]}"
    att_blk.mkdir(parents=True, exist_ok=True)
    norm_blk = task_runner._norm_attempt_dir(att_blk)
    res_blk = f"{dead_pid}-sc-blk"
    (att_blk / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_blk,
                "hard_deadline_utc": future_iso,
                "candidate_sha": cand_sha,
                "task_id": "ROOT-SC-BLK",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att_blk / "pass1.stderr.log").write_text(
        "[codex_room_review] pass=pass1 terminated: raw_log_write_failed: disk full\n",
        encoding="utf-8",
    )
    led1 = task_runner.init_or_load_ledger(
        ledger_blk, root_task_id="ROOT-SC-BLK", base_sha=base_sha, budget_usd=6.0
    )
    led1["state"] = "ESCALATE_TO_HUMAN"
    led1["human_cap_increases_used"] = 1
    led1["active_g4_reservations"] = {
        res_blk: {
            "candidate_sha": cand_sha,
            "out_dir": norm_blk,
            "packet_version": 1,
            "task_id": "ROOT-SC-BLK",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_blk, led1)
    tr1 = task_runner.load_g4_tracker(t_blk, task_id="ROOT-SC-BLK")
    tr1["in_flight"][res_blk] = {
        "candidate_sha": cand_sha,
        "out_dir": norm_blk,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_blk, tr1)

    rec1 = task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_blk,
        ledger_path=ledger_blk,
        attempt_roots=[att_blk.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert rec1["reclaimed"][0]["gate_status"] == "BLOCKED"
    loaded_blk = task_runner.load_ledger(ledger_blk)
    assert loaded_blk["state"] == "ESCALATE_TO_HUMAN"
    assert loaded_blk["active_g4_reservations"] == {}

    pkt_sc, r_sc = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-SC-BLK", task_id="ROOT-SC-BLK-A", packet_version=2
    )
    _, rc_rep_blk, _ = task_runner.record_replan(
        ledger_blk, r_sc, packet_path=pkt_sc, human_approved=True, repo_root=tmp_path
    )
    assert rc_rep_blk == 2
    assert task_runner.load_ledger(ledger_blk)["state"] == "ESCALATE_TO_HUMAN"

    # 2. Stage C dead-PID orphan reclaim (over_budget == True) preserves ESCALATE_TO_HUMAN.
    ledger_ob = tmp_path / "harness" / "runs" / "ROOT-SC-OB" / "ledger.json"
    t_ob = task_runner.default_g4_tracker_path("ROOT-SC-OB", repo_root=tmp_path)
    att_ob = tmp_path / "harness" / "runs" / "ROOT-SC-OB" / "attempts" / f"att1-{cand_sha[:12]}"
    att_ob.mkdir(parents=True, exist_ok=True)
    norm_ob = task_runner._norm_attempt_dir(att_ob)
    res_ob = f"{dead_pid}-sc-ob"
    (att_ob / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456,
                "reservation_id": res_ob,
                "hard_deadline_utc": future_iso,
                "candidate_sha": cand_sha,
                "task_id": "ROOT-SC-OB",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att_ob / ".dispatch-started.json").write_text(json.dumps({"started": True}), encoding="utf-8")
    led2 = task_runner.init_or_load_ledger(
        ledger_ob, root_task_id="ROOT-SC-OB", base_sha=base_sha, budget_usd=6.0
    )
    led2["state"] = "ESCALATE_TO_HUMAN"
    led2["spent_api_equiv_usd"] = 10.0
    led2["human_cap_increases_used"] = 1
    led2["active_g4_reservations"] = {
        res_ob: {
            "candidate_sha": cand_sha,
            "out_dir": norm_ob,
            "packet_version": 1,
            "task_id": "ROOT-SC-OB",
            "base_sha": base_sha,
            "pid": dead_pid,
            "process_create_time": 123456,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_ob, led2)
    tr2 = task_runner.load_g4_tracker(t_ob, task_id="ROOT-SC-OB")
    tr2["in_flight"][res_ob] = {
        "candidate_sha": cand_sha,
        "out_dir": norm_ob,
        "pid": dead_pid,
        "process_create_time": 123456,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(t_ob, tr2)

    task_runner.reclaim_stale_g4_reservations(
        tracker_path=t_ob,
        ledger_path=ledger_ob,
        attempt_roots=[att_ob.parent],
        repo_root=tmp_path,
        now_utc=now_dt,
    )
    assert task_runner.load_ledger(ledger_ob)["state"] == "ESCALATE_TO_HUMAN"

    # 3. _release_g4_reservation_on_abort and _record_g4_outcome preserve ESCALATE_TO_HUMAN.
    led3 = task_runner.load_ledger(ledger_ob)
    res_abort = "res-abort-esc"
    led3["active_g4_reservations"] = {
        res_abort: {
            "candidate_sha": cand_sha,
            "out_dir": norm_ob,
            "packet_version": 1,
            "task_id": "ROOT-SC-OB",
            "base_sha": base_sha,
        }
    }
    task_runner.save_ledger(ledger_ob, led3)
    tr3 = task_runner.load_g4_tracker(t_ob, task_id="ROOT-SC-OB")
    tr3["in_flight"][res_abort] = {"candidate_sha": cand_sha, "out_dir": norm_ob}
    task_runner.save_g4_tracker(t_ob, tr3)

    codex_room_review._release_g4_reservation_on_abort(
        t_ob,
        ledger_ob,
        res_abort,
        git_top=tmp_path,
        candidate_sha=cand_sha,
        out_dir=att_ob,
        owns_lock=False,
    )
    assert task_runner.load_ledger(ledger_ob)["state"] == "ESCALATE_TO_HUMAN"

    res_out = "res-outcome-esc"
    led4 = task_runner.load_ledger(ledger_ob)
    led4["g4_rounds_total"] = 2
    led4["active_g4_reservations"] = {
        res_out: {
            "candidate_sha": cand_sha,
            "out_dir": norm_ob,
            "packet_version": 1,
            "task_id": "ROOT-SC-OB",
            "base_sha": base_sha,
        }
    }
    task_runner.save_ledger(ledger_ob, led4)
    tr4 = task_runner.load_g4_tracker(t_ob, task_id="ROOT-SC-OB")
    tr4["in_flight"][res_out] = {"candidate_sha": cand_sha, "out_dir": norm_ob}
    task_runner.save_g4_tracker(t_ob, tr4)

    report_out: dict[str, object] = {"review_gate_status": "PASSED", "errors": []}
    pass_states = {
        p: codex_room_review.PassState(pass_name=p, lens=lens)
        for p, lens in codex_room_review.PASS_LENS_MAP.items()
    }
    resulting_res = codex_room_review._record_g4_outcome(
        t_ob,
        ledger_ob,
        res_out,
        task_id="ROOT-SC-OB",
        git_top=tmp_path,
        out_dir=att_ob,
        candidate_sha=cand_sha,
        report=report_out,
        states=pass_states,
        reused_passes=[],
        active_backend="codex",
        active_model=None,
        primary_model=None,
        route_models_by_tag={},
    )
    assert resulting_res == "STALE_RESERVATION"
    loaded_after_res = task_runner.load_ledger(ledger_ob)
    assert loaded_after_res["state"] == "ESCALATE_TO_HUMAN"
    assert loaded_after_res["g4_rounds_total"] == 2

    resulting_direct = codex_room_review._record_g4_outcome(
        t_ob,
        ledger_ob,
        None,
        task_id="ROOT-SC-OB",
        git_top=tmp_path,
        out_dir=att_ob,
        candidate_sha=cand_sha,
        report=report_out,
        states=pass_states,
        reused_passes=[],
        active_backend="codex",
        active_model=None,
        primary_model=None,
        route_models_by_tag={},
    )
    assert resulting_direct == "ESCALATE_TO_HUMAN"
    loaded_after_out = task_runner.load_ledger(ledger_ob)
    assert loaded_after_out["state"] == "ESCALATE_TO_HUMAN"
    assert loaded_after_out["g4_rounds_total"] == 2


def test_h5_tracker_union_g4_cap_and_pre_reservation_budget_pause_require_split(
    tmp_path: Path,
) -> None:
    """Tracker/attempt union G4 round cap (==6) and reserve_budget PAUSED_BUDGET force split."""
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)

    # 1. effective_g4_rounds == 6 (5 CHANGES_REQUESTED + 1 BLOCKED in tracker) when g4_rounds_total == 5.
    ledger_g4 = tmp_path / "harness" / "runs" / "ROOT-G4U" / "ledger.json"
    led_g4 = task_runner.init_or_load_ledger(
        ledger_g4, root_task_id="ROOT-G4U", base_sha=base_sha, budget_usd=6.0
    )
    led_g4["g4_rounds_total"] = 5
    led_g4["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_g4, led_g4)

    t_g4_path = task_runner.default_g4_tracker_path("ROOT-G4U", repo_root=tmp_path)
    t_g4 = task_runner.load_g4_tracker(t_g4_path, task_id="ROOT-G4U")
    for idx in range(5):
        att_dir = tmp_path / "harness" / "runs" / "ROOT-G4U" / "attempts" / f"att-{idx}"
        t_g4["completed_attempts"][task_runner._norm_attempt_dir(att_dir)] = {
            "candidate_sha": f"{idx}" * 40,
            "status": "CHANGES_REQUESTED",
        }
    blk_dir = tmp_path / "harness" / "runs" / "ROOT-G4U" / "attempts" / "att-blk"
    t_g4["completed_attempts"][task_runner._norm_attempt_dir(blk_dir)] = {
        "candidate_sha": "f" * 40,
        "status": "BLOCKED",
    }
    task_runner.save_g4_tracker(t_g4_path, t_g4)

    pkt_same, r_same = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-G4U", task_id="ROOT-G4U", packet_version=2
    )
    _, rc_same, msg_same = task_runner.record_replan(
        ledger_g4, r_same, packet_path=pkt_same, human_approved=True, repo_root=tmp_path
    )
    assert rc_same == 2 and "splits the packet" in msg_same

    pkt_split, r_split = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-G4U", task_id="ROOT-G4U-A", packet_version=2
    )
    led_g4_ok, rc_g4_ok, msg_g4_ok = task_runner.record_replan(
        ledger_g4, r_split, packet_path=pkt_split, human_approved=True, repo_root=tmp_path
    )
    assert rc_g4_ok == 0, msg_g4_ok
    assert led_g4_ok["circuit_breakers"]["max_g4_rounds_per_root_task"] == 7
    assert led_g4_ok["human_cap_increases_used"] == 1

    # 2. reserve_budget -> PAUSED_BUDGET (BUDGET_RESERVATION_REJECTED) forces split even with committed == 0.
    ledger_res = tmp_path / "harness" / "runs" / "ROOT-RESB" / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_res, root_task_id="ROOT-RESB", base_sha=base_sha, budget_usd=6.0
    )
    ok_res, led_res, rc_res = task_runner.reserve_budget(ledger_res, "res-over", 10.0)
    assert not ok_res and rc_res == 2 and led_res["state"] == "PAUSED_BUDGET"

    pkt_res_same, r_res_same = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-RESB",
        task_id="ROOT-RESB",
        packet_version=2,
        budget_usd=12.0,
    )
    _, rc_res_same, msg_res_same = task_runner.record_replan(
        ledger_res, r_res_same, packet_path=pkt_res_same, human_approved=True, repo_root=tmp_path
    )
    assert rc_res_same == 2 and "splits the packet" in msg_res_same

    pkt_res_split, r_res_split = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-RESB",
        task_id="ROOT-RESB-A",
        packet_version=2,
        budget_usd=12.0,
    )
    led_res_ok, rc_res_ok, msg_res_ok = task_runner.record_replan(
        ledger_res, r_res_split, packet_path=pkt_res_split, human_approved=True, repo_root=tmp_path
    )
    assert rc_res_ok == 0, msg_res_ok
    assert led_res_ok["budget_limit_usd"] == pytest.approx(12.0)
    assert led_res_ok["human_cap_increases_used"] == 1


def test_h5_pure_split_after_rejected_reservation_does_not_burn_cap_increase(
    tmp_path: Path,
) -> None:
    """Pure split after BUDGET_RESERVATION_REJECTED succeeds without incrementing human_cap_increases_used."""
    base_sha, pkt1, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)
    ledger_path = tmp_path / "harness" / "runs" / "ROOT-SPLIT" / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="ROOT-SPLIT", base_sha=base_sha, budget_usd=6.0
    )

    # 1. Trigger reserve_budget exceeding $6.00 limit -> PAUSED_BUDGET (BUDGET_RESERVATION_REJECTED).
    ok_res1, led_res1, rc_res1 = task_runner.reserve_budget(ledger_path, "res-over-1", 10.0)
    assert not ok_res1 and rc_res1 == 2 and led_res1["state"] == "PAUSED_BUDGET"
    assert any(ev.get("kind") == "BUDGET_RESERVATION_REJECTED" for ev in led_res1["events"])
    assert led_res1["spent_api_equiv_usd"] <= 6.0

    # 2. Unchanged task_id replan is still refused without consuming cap increase.
    pkt_same, r_same = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-SPLIT",
        task_id="ROOT-SPLIT",
        packet_version=2,
        budget_usd=6.0,
    )
    led_same, rc_same, msg_same = task_runner.record_replan(
        ledger_path, r_same, packet_path=pkt_same, human_approved=True, repo_root=tmp_path
    )
    assert rc_same == 2 and "splits the packet" in msg_same
    assert led_same["human_cap_increases_used"] == 0

    # 3. Pure split replan (same $6.00 budget, no cap overrides) -> succeeds with cap_increased=False.
    pkt_a, r_a = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-SPLIT",
        task_id="ROOT-SPLIT-A",
        packet_version=2,
        budget_usd=6.0,
    )
    led_a, rc_a, msg_a = task_runner.record_replan(
        ledger_path, r_a, packet_path=pkt_a, human_approved=True, repo_root=tmp_path
    )
    assert rc_a == 0, msg_a
    assert led_a["human_cap_increases_used"] == 0
    assert led_a["state"] == "ACTIVE_PEER_G1"
    assert led_a["split_replan_history"][-1]["cap_increased"] is False

    # 4. Genuine 1st cap increase (budget $6.00 -> $8.00) -> succeeds, human_cap_increases_used == 1.
    pkt_cap1, r_cap1 = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-SPLIT",
        task_id="ROOT-SPLIT-A",
        packet_version=3,
        budget_usd=8.0,
    )
    led_cap1, rc_cap1, msg_cap1 = task_runner.record_replan(
        ledger_path, r_cap1, packet_path=pkt_cap1, human_approved=True, repo_root=tmp_path
    )
    assert rc_cap1 == 0, msg_cap1
    assert led_cap1["human_cap_increases_used"] == 1
    assert led_cap1["budget_limit_usd"] == pytest.approx(8.0)
    assert led_cap1["state"] == "ACTIVE_PEER_G1"

    # 5. Another rejected reservation over $8.00 + pure split (same $8.00 budget) -> still succeeds.
    ok_res2, led_res2, rc_res2 = task_runner.reserve_budget(ledger_path, "res-over-2", 12.0)
    assert not ok_res2 and rc_res2 == 2 and led_res2["state"] == "PAUSED_BUDGET"
    assert any(
        ev.get("kind") == "BUDGET_RESERVATION_REJECTED"
        and ev.get("detail", {}).get("reservation_id") == "res-over-2"
        for ev in led_res2["events"]
    )

    pkt_b, r_b = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-SPLIT",
        task_id="ROOT-SPLIT-B",
        packet_version=4,
        budget_usd=8.0,
    )
    led_b, rc_b, msg_b = task_runner.record_replan(
        ledger_path, r_b, packet_path=pkt_b, human_approved=True, repo_root=tmp_path
    )
    assert rc_b == 0, msg_b
    assert led_b["human_cap_increases_used"] == 1
    assert led_b["state"] == "ACTIVE_PEER_G1"
    assert led_b["split_replan_history"][-1]["cap_increased"] is False

    # 6. Genuine 2nd cap increase ($8.00 -> $10.00 on ROOT-SPLIT-C) -> ESCALATE_TO_HUMAN.
    pkt_c, r_c = _make_split_packet_and_readiness(
        tmp_path,
        pkt1,
        root_task_id="ROOT-SPLIT",
        task_id="ROOT-SPLIT-C",
        packet_version=5,
        budget_usd=10.0,
    )
    led_c, rc_c, msg_c = task_runner.record_replan(
        ledger_path, r_c, packet_path=pkt_c, human_approved=True, repo_root=tmp_path
    )
    assert rc_c == 2 and "ESCALATE_TO_HUMAN" in msg_c
    assert led_c["state"] == "ESCALATE_TO_HUMAN"
    assert led_c["human_cap_increases_used"] == 1


def test_h5_wall_clock_extension_ceiling_headroom_split_cycle_and_task_id_mismatch(
    tmp_path: Path,
) -> None:
    """Verify wall-clock extension/2nd-escalation, headroom validation, split anti-cycle, and task_id guard."""
    base_sha, pkt1, r1 = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=6.0)

    # 1. Wall-clock pause -> 1st split extends root_task_wall_clock so check_dispatch succeeds; 2nd escalates.
    ledger_wc = tmp_path / "harness" / "runs" / "ROOT-WC" / "ledger.json"
    led_wc = task_runner.init_or_load_ledger(
        ledger_wc, root_task_id="ROOT-WC", base_sha=base_sha, budget_usd=6.0
    )
    led_wc["created_at_utc"] = (datetime.now(UTC) - timedelta(seconds=6000)).isoformat()
    task_runner.save_ledger(ledger_wc, led_wc)

    pkt_wc1, r_wc1 = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-WC", task_id="ROOT-WC", packet_version=1
    )
    ok_w1, led_w1, rc_w1, _ = task_runner.check_dispatch(
        ledger_wc, r_wc1, pkt_wc1, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_w1 and rc_w1 == 2 and led_w1["state"] == "PAUSED_BUDGET"

    pkt_wc2, r_wc2 = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-WC", task_id="ROOT-WC-A", packet_version=2
    )
    led_wc_ok, rc_wc_ok, msg_wc_ok = task_runner.record_replan(
        ledger_wc, r_wc2, packet_path=pkt_wc2, human_approved=True, repo_root=tmp_path
    )
    assert rc_wc_ok == 0, msg_wc_ok
    assert led_wc_ok["human_cap_increases_used"] == 1
    assert led_wc_ok["deadlines_sec"]["root_task_wall_clock"] > 6000

    ok_w2, led_w2, rc_w2, msg_w2 = task_runner.check_dispatch(
        ledger_wc, r_wc2, pkt_wc2, "gemini-helium-high", repo_root=tmp_path
    )
    assert ok_w2 is True and rc_w2 == 0, msg_w2

    # 2nd wall-clock expiration + human_approved replan -> ESCALATE_TO_HUMAN.
    led_w2["created_at_utc"] = (
        datetime.now(UTC)
        - timedelta(seconds=int(led_w2["deadlines_sec"]["root_task_wall_clock"]) + 600)
    ).isoformat()
    task_runner.save_ledger(ledger_wc, led_w2)
    ok_w3, led_w3, rc_w3, _ = task_runner.check_dispatch(
        ledger_wc, r_wc2, pkt_wc2, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_w3 and rc_w3 == 2 and led_w3["state"] == "PAUSED_BUDGET"

    pkt_wc3, r_wc3 = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-WC", task_id="ROOT-WC-B", packet_version=3
    )
    led_wc_esc, rc_wc_esc, msg_wc_esc = task_runner.record_replan(
        ledger_wc, r_wc3, packet_path=pkt_wc3, human_approved=True, repo_root=tmp_path
    )
    assert rc_wc_esc == 2 and "ESCALATE_TO_HUMAN" in msg_wc_esc
    assert led_wc_esc["state"] == "ESCALATE_TO_HUMAN"

    # 2. Non-increasing ceiling overrides return rc == 2 without burning human_cap_increases_used.
    ledger_hr = tmp_path / "harness" / "runs" / "ROOT-HR" / "ledger.json"
    led_hr = task_runner.init_or_load_ledger(
        ledger_hr, root_task_id="ROOT-HR", base_sha=base_sha, budget_usd=6.0
    )
    led_hr["total_candidates"] = 6
    led_hr["g4_rounds_total"] = 6
    led_hr["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_hr, led_hr)
    pkt_hr, r_hr = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-HR", task_id="ROOT-HR-A", packet_version=2
    )
    for bad_kw in (
        {"max_total_candidates": 6},
        {"max_total_candidates": 5},
        {"max_g4_rounds": 6},
        {"max_g4_rounds": 5},
    ):
        led_bad_hr, rc_bad_hr, _ = task_runner.record_replan(
            ledger_hr,
            r_hr,
            packet_path=pkt_hr,
            human_approved=True,
            repo_root=tmp_path,
            **bad_kw,
        )
        assert rc_bad_hr == 2
        assert led_bad_hr["human_cap_increases_used"] == 0
        assert led_bad_hr["state"] == "PAUSED_BUDGET"

    # 3. Split cycle (ROOT-CYC -> ROOT-CYC-A -> ROOT-CYC) and ancestor split_children refused.
    ledger_cyc = tmp_path / "harness" / "runs" / "ROOT-CYC" / "ledger.json"
    led_cyc = task_runner.init_or_load_ledger(
        ledger_cyc, root_task_id="ROOT-CYC", base_sha=base_sha, budget_usd=6.0
    )
    led_cyc["total_candidates"] = 6
    led_cyc["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_cyc, led_cyc)
    pkt_cyc_a, r_cyc_a = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-CYC", task_id="ROOT-CYC-A", packet_version=2
    )
    led_cyc_1, rc_cyc_1, msg_cyc_1 = task_runner.record_replan(
        ledger_cyc,
        r_cyc_a,
        packet_path=pkt_cyc_a,
        human_approved=True,
        max_total_candidates=7,
        split_children=["ROOT-CYC-A", "ROOT-CYC-B"],
        repo_root=tmp_path,
    )
    assert rc_cyc_1 == 0, msg_cyc_1

    led_cyc_1["total_candidates"] = 7
    led_cyc_1["human_cap_increases_used"] = 0
    led_cyc_1["state"] = "PAUSED_BUDGET"
    task_runner.save_ledger(ledger_cyc, led_cyc_1)

    pkt_cyc_back, r_cyc_back = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-CYC", task_id="ROOT-CYC", packet_version=3
    )
    _, rc_cyc_back, msg_cyc_back = task_runner.record_replan(
        ledger_cyc,
        r_cyc_back,
        packet_path=pkt_cyc_back,
        human_approved=True,
        max_total_candidates=8,
        repo_root=tmp_path,
    )
    assert rc_cyc_back == 2 and "non-ancestor" in msg_cyc_back

    pkt_cyc_b, r_cyc_b = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-CYC", task_id="ROOT-CYC-B", packet_version=3
    )
    _, rc_anc_child, msg_anc_child = task_runner.record_replan(
        ledger_cyc,
        r_cyc_b,
        packet_path=pkt_cyc_b,
        human_approved=True,
        max_total_candidates=8,
        split_children=["ROOT-CYC", "ROOT-CYC-B"],
        repo_root=tmp_path,
    )
    assert rc_anc_child == 2 and "ancestor" in msg_anc_child

    # 4. Sibling split readiness.json task_id mismatch rejected by check_dispatch & record_peer_outcome.
    ledger_mis = tmp_path / "harness" / "runs" / "ROOT-MIS" / "ledger.json"
    led_mis = task_runner.init_or_load_ledger(
        ledger_mis,
        root_task_id="ROOT-MIS",
        task_id="ROOT-PART-A",
        base_sha=base_sha,
        budget_usd=6.0,
    )
    led_mis["state"] = "ACTIVE_PEER_G1"
    task_runner.save_ledger(ledger_mis, led_mis)

    pkt_sib_b, r_sib_b = _make_split_packet_and_readiness(
        tmp_path, pkt1, root_task_id="ROOT-MIS", task_id="ROOT-PART-B", packet_version=1
    )
    ok_mis, led_mis_after, rc_mis, msg_mis = task_runner.check_dispatch(
        ledger_mis, r_sib_b, pkt_sib_b, "gemini-helium-high", repo_root=tmp_path
    )
    assert not ok_mis and rc_mis == 2
    assert led_mis_after["state"] == "BLOCKED_BRIEF"
    assert "task_id" in msg_mis

    led_mis_after["state"] = "ACTIVE_PEER_G1"
    task_runner.save_ledger(ledger_mis, led_mis_after)
    (tmp_path / "backend" / "app" / "feature.py").write_text("VALUE = 99\n", encoding="utf-8")
    _git(tmp_path, "add", "backend/app/feature.py")
    _git(tmp_path, "commit", "-m", "cand for sibling mismatch")
    cand_mis = _git(tmp_path, "rev-parse", "HEAD")

    with pytest.raises(ValueError, match="task_id"):
        task_runner.record_peer_outcome(
            ledger_mis,
            signal="CANDIDATE_READY",
            candidate_sha=cand_mis,
            readiness_path=r_sib_b,
            packet_path=pkt_sib_b,
            repo_root=tmp_path,
        )
    assert r1.exists()


def test_x04_usage_legacy_v1_case3_and_agy_stream_reclaim(tmp_path: Path) -> None:
    """DR-003 RED->GREEN: legacy v1->v2 Case 3 baseline conversion and AGY stream v2 metadata."""
    # 1. Legacy v1 record (output=100, thinking=40, billed_usd=0.0021) continued with
    #    cumulative normalized_v1 (output=130, thinking=0) must convert prev.output + prev.thinking
    #    to 140 before diffing, resulting in delta_usd == 0.0 (no 30-token overcharge).
    ledger_path = tmp_path / "ledger_c3.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-X04-RED", base_sha="0" * 40, budget_usd=6.0
    )
    ledger["usage_by_conversation"]["conv-c3"] = {
        "model": "gemini-4-neon-medium",
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "output_tokens": 100,
        "thinking_tokens": 40,
        "billed_usd": 0.0021,
    }
    ledger["spent_api_equiv_usd"] = 0.0021
    delta_usd, rc = task_runner.apply_usage_to_ledger_dict(
        ledger,
        model="gemini-4-neon-medium",
        input_tokens=0,
        output_tokens=130,
        thinking_tokens=0,
        cache_read_tokens=0,
        conversation_id="conv-c3",
        counter_mode="cumulative",
    )
    assert rc == 0
    assert delta_usd == pytest.approx(0.0, abs=1e-9)
    rec = ledger["usage_by_conversation"]["conv-c3"]
    assert rec["output_tokens"] == 140
    assert rec["thinking_tokens"] == 0
    assert rec["billed_usd"] == pytest.approx(0.0021, abs=1e-9)

    # 2. AGY stream JSONL reclaim must bill exact $0.1463082 (no thinking double-count)
    #    and persist v2 semantic 4-tuple + diagnostic_thinking_tokens=2713.
    att_dir = tmp_path / "attempts" / "att1"
    att_dir.mkdir(parents=True)
    raw_lines = [
        json.dumps(
            {
                "event": "init",
                "conversation_id": "7076f85c-5581-408e-9ee1-8bdd7127057b",
                "init": {"model": "gemini-4-neon-medium"},
            }
        ),
        json.dumps(
            {
                "event": "result",
                "conversation_id": "7076f85c-5581-408e-9ee1-8bdd7127057b",
                "result": {
                    "status": "SUCCESS",
                    "usage": {
                        "input_tokens": 26224,
                        "output_tokens": 3670,
                        "thinking_tokens": 2713,
                        "cache_read_tokens": 41954,
                        "total_tokens": 29894,
                    },
                },
            }
        ),
    ]
    (att_dir / "pass1.raw.jsonl").write_text("\n".join(raw_lines) + "\n", encoding="utf-8")
    ledger_agy = task_runner.init_or_load_ledger(
        tmp_path / "ledger_agy.json", root_task_id="T-X04-AGY", base_sha="0" * 40, budget_usd=6.0
    )
    assert task_runner._reconcile_raw_logs_for_reclaim(att_dir, ledger_agy, repo_root=tmp_path)
    assert ledger_agy["spent_api_equiv_usd"] == pytest.approx(0.1463082, abs=1e-9)
    agy_rec = ledger_agy["usage_by_conversation"]["7076f85c-5581-408e-9ee1-8bdd7127057b"]
    assert agy_rec.get("usage_schema_version") == 2
    assert agy_rec.get("source_format") == "agy_stream_json_v1"
    assert agy_rec.get("cache_included_in_input") is False
    assert agy_rec.get("thinking_included_in_output") is True
    assert agy_rec.get("diagnostic_thinking_tokens") == 2713
    assert agy_rec.get("thinking_tokens") == 0


def test_x04_usage_q02_four_tuples_and_validation_fail_closed() -> None:
    """DR-003 Q02: all 4 (cache_in_in, think_in_out) tuples, AGY Neon fixture, and fail-closed guards."""
    expected_q02 = (
        (True, True, 0.00288),
        (True, False, 0.00348),
        (False, True, 0.00468),
        (False, False, 0.00528),
    )
    for cache_in, think_in, exp_usd in expected_q02:
        cost = task_runner.compute_usage_cost_usd(
            "gemini-4-neon-medium",
            input_tokens=1000,
            cache_read_tokens=600,
            output_tokens=100,
            thinking_tokens=40,
            source_format="provider_explicit_v1",
            cache_included_in_input=cache_in,
            thinking_included_in_output=think_in,
        )
        assert cost == pytest.approx(exp_usd, abs=1e-9)

    # Neon clean AGY fixture: 26224 in, 3670 out, 2713 think, 41954 cache, 29894 total -> $0.1463082
    neon_cost = task_runner.compute_usage_cost_usd(
        "gemini-4-neon-medium",
        input_tokens=26224,
        output_tokens=3670,
        thinking_tokens=2713,
        cache_read_tokens=41954,
        source_format="agy_stream_json_v1",
        total_tokens=29894,
    )
    assert neon_cost == pytest.approx(0.1463082, abs=1e-9)

    # Fail-closed validation checks
    with pytest.raises(ValueError, match="Unknown usage source_format"):
        task_runner.normalize_usage_counters(100, 10, source_format="unknown_v9")
    with pytest.raises(ValueError, match="strict bool"):
        task_runner.normalize_usage_counters(
            100,
            10,
            source_format="provider_explicit_v1",
            cache_included_in_input=cast(Any, "true"),
            thinking_included_in_output=False,
        )
    with pytest.raises(ValueError, match="requires explicit boolean"):
        task_runner.normalize_usage_counters(100, 10, source_format="provider_explicit_v1")
    with pytest.raises(ValueError, match="cache_read_tokens"):
        task_runner.normalize_usage_counters(
            input_tokens=50,
            cache_read_tokens=100,
            output_tokens=10,
            source_format="codex_jsonl_v1",
        )
    with pytest.raises(ValueError, match="thinking_tokens"):
        task_runner.normalize_usage_counters(
            input_tokens=50,
            output_tokens=10,
            thinking_tokens=20,
            source_format="agy_stream_json_v1",
        )
    with pytest.raises(ValueError, match="total_tokens"):
        task_runner.normalize_usage_counters(
            input_tokens=26224,
            output_tokens=3670,
            thinking_tokens=2713,
            cache_read_tokens=41954,
            source_format="agy_stream_json_v1",
            total_tokens=30000,
        )


def test_x04_usage_4tuple_guard_and_legacy_cases_x04a_to_x04e(tmp_path: Path) -> None:
    """DR-003 X-04a..X-04e: 4-tuple identity guard, v1->v2 Cases 1-4, anti-aliasing, and rollback shadow."""
    # X-04a: provider_explicit_v1 (True, True) then (False, False) on identical tokens & conv_key
    l_a = task_runner.init_or_load_ledger(
        tmp_path / "l_a.json", root_task_id="T-X04A", base_sha="0" * 40, budget_usd=6.0
    )
    l_a["active_reservations"]["r1"] = 1.25
    d1, rc1 = task_runner.apply_usage_to_ledger_dict(
        l_a,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        cache_read_tokens=600,
        output_tokens=100,
        thinking_tokens=40,
        conversation_id="conv-x04a",
        counter_mode="cumulative",
        source_format="provider_explicit_v1",
        cache_included_in_input=True,
        thinking_included_in_output=True,
    )
    assert rc1 == 0 and d1 == pytest.approx(0.00288, abs=1e-9)
    initial_spent = l_a["spent_api_equiv_usd"]
    snapshot_rec = json.dumps(l_a["usage_by_conversation"]["conv-x04a"], sort_keys=True)
    d2, rc2 = task_runner.apply_usage_to_ledger_dict(
        l_a,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        cache_read_tokens=600,
        output_tokens=100,
        thinking_tokens=40,
        conversation_id="conv-x04a",
        counter_mode="cumulative",
        source_format="provider_explicit_v1",
        cache_included_in_input=False,
        thinking_included_in_output=False,
    )
    assert rc2 == 2 and d2 == 0.0
    assert l_a["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert l_a["spent_api_equiv_usd"] == initial_spent
    assert l_a["active_reservations"] == {"r1": 1.25}
    assert json.dumps(l_a["usage_by_conversation"]["conv-x04a"], sort_keys=True) == snapshot_rec
    assert any(ev.get("kind") == "USAGE_SEMANTICS_MISMATCH" for ev in l_a["events"])

    # X-04b + X-04e: Legacy v1 Case 3 (output=100, thinking=40, billed_usd=0.0021) + incoming (110, 50)
    l_b = task_runner.init_or_load_ledger(
        tmp_path / "l_b.json", root_task_id="T-X04B", base_sha="0" * 40, budget_usd=6.0
    )
    l_b["usage_by_conversation"]["conv-x04b"] = {
        "model": "gemini-4-neon-medium",
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "output_tokens": 100,
        "thinking_tokens": 40,
        "billed_usd": 0.0021,
    }
    l_b["spent_api_equiv_usd"] = 0.0021
    delta_b, rc_b = task_runner.apply_usage_to_ledger_dict(
        l_b,
        model="gemini-4-neon-medium",
        input_tokens=0,
        output_tokens=110,
        thinking_tokens=50,
        cache_read_tokens=0,
        conversation_id="conv-x04b",
        counter_mode="cumulative",
        source_format="normalized_v1",
    )
    assert rc_b == 0
    assert abs(delta_b - 0.0003) < 1e-8
    rec_b = l_b["usage_by_conversation"]["conv-x04b"]
    assert rec_b["billable_output_tokens"] == 160
    assert rec_b["output_tokens"] == 160
    assert rec_b["thinking_tokens"] == 0
    assert rec_b["diagnostic_thinking_tokens"] == 50
    assert rec_b["billed_usd"] == pytest.approx(0.0024, abs=1e-9)
    # X-04e: legacy reader evaluates output_tokens + thinking_tokens == 160
    legacy_out = int(rec_b["output_tokens"]) + int(rec_b["thinking_tokens"])
    assert legacy_out == 160

    # Legacy Cases 1 & 2 (prev.thinking_tokens == 0) upgrade seamlessly
    l_c12 = task_runner.init_or_load_ledger(
        tmp_path / "l_c12.json", root_task_id="T-C12", base_sha="0" * 40, budget_usd=6.0
    )
    l_c12["usage_by_conversation"]["case1"] = {
        "model": "gemini-4-neon-medium",
        "input_tokens": 1000,
        "cache_read_tokens": 0,
        "output_tokens": 100,
        "thinking_tokens": 0,
        "billed_usd": 0.0045,
    }
    l_c12["usage_by_conversation"]["case2"] = {
        "model": "gemini-4-neon-medium",
        "input_tokens": 1000,
        "cache_read_tokens": 0,
        "output_tokens": 100,
        "thinking_tokens": 0,
        "billed_usd": 0.0045,
    }
    l_c12["spent_api_equiv_usd"] = 0.0090
    d_c1, rc_c1 = task_runner.apply_usage_to_ledger_dict(
        l_c12,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        output_tokens=120,
        thinking_tokens=30,
        conversation_id="case1",
        source_format="normalized_v1",
    )
    assert rc_c1 == 0 and d_c1 == pytest.approx(50 * 15.0 / 1e6, abs=1e-9)
    assert l_c12["usage_by_conversation"]["case1"]["billed_usd"] == pytest.approx(0.00525, abs=1e-9)
    d_c2, rc_c2 = task_runner.apply_usage_to_ledger_dict(
        l_c12,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        output_tokens=150,
        thinking_tokens=40,
        conversation_id="case2",
        source_format="agy_stream_json_v1",
    )
    assert rc_c2 == 0 and d_c2 == pytest.approx(50 * 15.0 / 1e6, abs=1e-9)
    assert l_c12["usage_by_conversation"]["case2"]["diagnostic_thinking_tokens"] == 40
    assert l_c12["usage_by_conversation"]["case2"]["thinking_tokens"] == 0

    # X-04c: Legacy Case 4 (prev.thinking_tokens > 0 + incoming thinking_included_in_output=True)
    l_c = task_runner.init_or_load_ledger(
        tmp_path / "l_c.json", root_task_id="T-X04C", base_sha="0" * 40, budget_usd=6.0
    )
    l_c["usage_by_conversation"]["conv-x04c"] = {
        "model": "gemini-4-neon-medium",
        "input_tokens": 1000,
        "cache_read_tokens": 0,
        "output_tokens": 100,
        "thinking_tokens": 40,
        "billed_usd": 0.0051,
    }
    l_c["spent_api_equiv_usd"] = 0.0051
    l_c["active_reservations"]["r_c"] = 0.5
    d_c, rc_c = task_runner.apply_usage_to_ledger_dict(
        l_c,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        output_tokens=160,
        thinking_tokens=50,
        conversation_id="conv-x04c",
        source_format="agy_stream_json_v1",
    )
    assert rc_c == 2 and d_c == 0.0
    assert l_c["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert l_c["spent_api_equiv_usd"] == pytest.approx(0.0051, abs=1e-9)
    assert l_c["active_reservations"] == {"r_c": 0.5}
    assert l_c["usage_by_conversation"]["conv-x04c"]["output_tokens"] == 100

    # X-04d: Anti-aliasing on provider_session_id and attempt_raw_log_key across renamed conv_key
    l_d = task_runner.init_or_load_ledger(
        tmp_path / "l_d.json", root_task_id="T-X04D", base_sha="0" * 40, budget_usd=6.0
    )
    d_d1, rc_d1 = task_runner.apply_usage_to_ledger_dict(
        l_d,
        model="gemini-4-neon-medium",
        input_tokens=1000,
        output_tokens=100,
        thinking_tokens=20,
        conversation_id="conv-primary",
        source_format="agy_stream_json_v1",
        provider_session_id="sess-uuid-1",
        attempt_raw_log_key="att1:pass1.raw.jsonl",
    )
    assert rc_d1 == 0 and d_d1 > 0.0
    # Same conv_key on a retry log file with different attempt_raw_log_key is allowed
    _, rc_retry_ok = task_runner.apply_usage_to_ledger_dict(
        l_d,
        model="gemini-4-neon-medium",
        input_tokens=1500,
        output_tokens=120,
        thinking_tokens=25,
        conversation_id="conv-primary",
        source_format="agy_stream_json_v1",
        provider_session_id="sess-uuid-1",
        attempt_raw_log_key="att1:pass1.retry0.raw.jsonl",
    )
    assert rc_retry_ok == 0
    spent_before_alias = l_d["spent_api_equiv_usd"]

    # Renamed conv_key reusing provider_session_id fails closed
    d_alias1, rc_alias1 = task_runner.apply_usage_to_ledger_dict(
        l_d,
        model="gemini-4-neon-medium",
        input_tokens=1500,
        output_tokens=120,
        thinking_tokens=25,
        conversation_id="agy_raw:att1:pass1.raw.jsonl",
        source_format="agy_stream_json_v1",
        provider_session_id="sess-uuid-1",
    )
    assert rc_alias1 == 2 and d_alias1 == 0.0
    assert l_d["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert l_d["spent_api_equiv_usd"] == spent_before_alias
    assert "agy_raw:att1:pass1.raw.jsonl" not in l_d["usage_by_conversation"]

    # Renamed conv_key reusing attempt_raw_log_key also fails closed
    l_d2 = task_runner.init_or_load_ledger(
        tmp_path / "l_d2.json", root_task_id="T-X04D2", base_sha="0" * 40, budget_usd=6.0
    )
    task_runner.apply_usage_to_ledger_dict(
        l_d2,
        model="gpt-6.2-sol",
        input_tokens=1000,
        output_tokens=100,
        conversation_id="codex_raw:att1:pass1.raw.jsonl",
        source_format="normalized_v1",
        attempt_raw_log_key="att1:pass1.raw.jsonl",
    )
    spent_d2 = l_d2["spent_api_equiv_usd"]
    d_alias2, rc_alias2 = task_runner.apply_usage_to_ledger_dict(
        l_d2,
        model="gpt-6.2-sol",
        input_tokens=1000,
        output_tokens=100,
        conversation_id="codex_renamed:att1:pass1.raw.jsonl",
        source_format="normalized_v1",
        attempt_raw_log_key="att1:pass1.raw.jsonl",
    )
    assert rc_alias2 == 2 and d_alias2 == 0.0
    assert l_d2["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert l_d2["spent_api_equiv_usd"] == spent_d2


def test_x04_usage_auto_reclaim_manual_parity_cli_and_halted_state(tmp_path: Path) -> None:
    """DR-003: auto/reclaim/manual parity on Neon AGY + Codex uncached logs, CLI fail-closed, and budget/halt checks."""
    from harness.scripts import codex_room_review

    conv_id = "7076f85c-5581-408e-9ee1-8bdd7127057b"
    att_dir = tmp_path / "attempts" / "att_parity"
    att_dir.mkdir(parents=True)
    # Multi-turn AGY fixture matching canary-neon-medium/case1_clean_feature/pass1.raw.jsonl
    agy_lines = [
        json.dumps({"event": "init", "conversation_id": conv_id, "init": {"model": "gemini-4-neon-medium"}}),
        json.dumps({"event": "step_update", "step_update": {"conversation_id": conv_id, "usage": {"input_tokens": 20302, "output_tokens": 1265, "thinking_tokens": 800, "cache_read_tokens": 0, "total_tokens": 21567}}}),
        json.dumps({"event": "step_update", "step_update": {"conversation_id": conv_id, "usage": {"input_tokens": 3397, "output_tokens": 337, "thinking_tokens": 51, "cache_read_tokens": 20303, "total_tokens": 3734}}}),
        json.dumps({"event": "step_update", "step_update": {"conversation_id": conv_id, "usage": {"input_tokens": 2525, "output_tokens": 2068, "thinking_tokens": 1862, "cache_read_tokens": 21651, "total_tokens": 4593}}}),
        json.dumps({"event": "result", "result": {"conversation_id": conv_id, "status": "SUCCESS", "usage": {"input_tokens": 26224, "output_tokens": 3670, "thinking_tokens": 2713, "cache_read_tokens": 41954, "total_tokens": 29894}}}),
    ]
    (att_dir / "pass1.raw.jsonl").write_text("\n".join(agy_lines) + "\n", encoding="utf-8")
    # Codex log where input_tokens=1000 includes cached_input_tokens=600 -> uncached=400, cache=600, out=100
    (att_dir / "pass2.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 1000, "cached_input_tokens": 600, "output_tokens": 100},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    # 1. Auto (_plan_raw_log_billing + _apply_bill_entries_in_memory)
    l_auto = task_runner.init_or_load_ledger(
        tmp_path / "l_auto.json", root_task_id="T-PAR-AUTO", base_sha="0" * 40, budget_usd=6.0
    )
    states = {
        "pass1": codex_room_review.PassState(pass_name="pass1", lens="correctness_and_tests", backend="agy", model="gemini-4-neon-medium", is_complete=True),
        "pass2": codex_room_review.PassState(pass_name="pass2", lens="security_and_invariants", backend="codex", model="gpt-6.2-sol", is_complete=True),
    }
    entries, errs = codex_room_review._plan_raw_log_billing(
        out_dir=att_dir,
        states=states,
        reused_passes=[],
        active_backend="agy",
        active_model="gemini-4-neon-medium",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
    )
    assert errs == []
    codex_room_review._apply_bill_entries_in_memory(l_auto, entries)

    # 2. Reclaim (_reconcile_raw_logs_for_reclaim)
    l_reclaim = task_runner.init_or_load_ledger(
        tmp_path / "l_reclaim.json", root_task_id="T-PAR-REC", base_sha="0" * 40, budget_usd=6.0
    )
    assert task_runner._reconcile_raw_logs_for_reclaim(att_dir, l_reclaim, repo_root=tmp_path)

    # 3. Manual CLI record-usage
    l_manual_path = tmp_path / "l_manual.json"
    task_runner.init_or_load_ledger(
        l_manual_path, root_task_id="T-PAR-MAN", base_sha="0" * 40, budget_usd=6.0
    )
    norm_out = task_runner._norm_attempt_dir(att_dir)
    rc_m1 = task_runner.main(
        [
            "record-usage",
            "--ledger",
            str(l_manual_path),
            "--model",
            "gemini-4-neon-medium",
            "--input-tokens",
            "26224",
            "--output-tokens",
            "3670",
            "--thinking-tokens",
            "2713",
            "--cache-read-tokens",
            "41954",
            "--total-tokens",
            "29894",
            "--conversation-id",
            conv_id,
            "--source-format",
            "agy_stream_json_v1",
            "--provider-session-id",
            conv_id,
            "--attempt-raw-log-key",
            f"{norm_out}:pass1.raw.jsonl",
        ]
    )
    rc_m2 = task_runner.main(
        [
            "record-usage",
            "--ledger",
            str(l_manual_path),
            "--model",
            "gpt-6.2-sol",
            "--input-tokens",
            "400",
            "--output-tokens",
            "100",
            "--thinking-tokens",
            "0",
            "--cache-read-tokens",
            "600",
            "--conversation-id",
            f"codex_raw:{norm_out}:pass2.raw.jsonl",
            "--attempt-raw-log-key",
            f"{norm_out}:pass2.raw.jsonl",
        ]
    )
    assert rc_m1 == 0 and rc_m2 == 0
    l_manual = task_runner.load_ledger(l_manual_path)

    # Codex uncached (400*2.5 + 600*0.25 + 100*12) / 1e6 = 0.00235 (never double-subtracted!)
    # AGY Neon = 0.1463082 -> total = 0.1486582
    expected_total = 0.1463082 + 0.00235
    assert l_auto["spent_api_equiv_usd"] == pytest.approx(expected_total, abs=1e-9)
    assert l_reclaim["spent_api_equiv_usd"] == pytest.approx(expected_total, abs=1e-9)
    assert l_manual["spent_api_equiv_usd"] == pytest.approx(expected_total, abs=1e-9)
    assert l_auto["usage_by_conversation"] == l_reclaim["usage_by_conversation"] == l_manual["usage_by_conversation"]

    # CLI record-usage fails closed (exit 2) when --thinking-tokens > 0 without --source-format
    rc_no_fmt = task_runner.main(
        [
            "record-usage",
            "--ledger",
            str(l_manual_path),
            "--model",
            "gemini-4-neon-medium",
            "--input-tokens",
            "100",
            "--output-tokens",
            "50",
            "--thinking-tokens",
            "10",
            "--conversation-id",
            "conv-missing-fmt",
        ]
    )
    assert rc_no_fmt == 2

    # Budget limit pause (rc == 2, state == PAUSED_BUDGET)
    l_budget_path = tmp_path / "l_budget.json"
    task_runner.init_or_load_ledger(
        l_budget_path, root_task_id="T-BUD", base_sha="0" * 40, budget_usd=0.10
    )
    rc_over = task_runner.main(
        [
            "record-usage",
            "--ledger",
            str(l_budget_path),
            "--model",
            "gemini-4-neon-medium",
            "--input-tokens",
            "26224",
            "--output-tokens",
            "3670",
            "--thinking-tokens",
            "2713",
            "--cache-read-tokens",
            "41954",
            "--conversation-id",
            "conv-over",
            "--source-format",
            "agy_stream_json_v1",
        ]
    )
    assert rc_over == 2
    assert task_runner.load_ledger(l_budget_path)["state"] == "PAUSED_BUDGET"

    # PAUSED_USAGE_SEMANTICS_MISMATCH behaves as halted state across runner APIs
    l_halt_path = tmp_path / "l_halt.json"
    l_halt = task_runner.init_or_load_ledger(
        l_halt_path, root_task_id="T-HALT", base_sha="0" * 40, budget_usd=6.0
    )
    l_halt["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
    l_halt["candidate_sha"] = "a" * 40
    task_runner.save_ledger(l_halt_path, l_halt)
    ok_res, _, rc_res = task_runner.reserve_budget(l_halt_path, "r1", 0.5)
    assert not ok_res and rc_res == 2
    _, rc_gate = task_runner.record_gate_outcome(
        l_halt_path, gate="G4", outcome="PASSED", candidate_sha="a" * 40
    )
    assert rc_gate == 2
    halt_repo = tmp_path / "halt_repo"
    halt_repo.mkdir()
    _, pkt1, r1 = _setup_repo_with_valid_packet(halt_repo, root_task_id="T-HALT")
    _, pkt2, r2 = _setup_repo_with_valid_packet(halt_repo, root_task_id="T-HALT", packet_version=2)
    _ = pkt1, r1
    _, rc_rep, _ = task_runner.record_replan(
        l_halt_path, r2, packet_path=pkt2, human_approved=True, repo_root=halt_repo
    )
    assert rc_rep == 2


def test_g4_fix_retry_raw_key_anti_aliasing(tmp_path: Path) -> None:
    """P1-002: Retrying a conversation preserves prior attempt_raw_log_keys for anti-aliasing."""
    ledger = task_runner.init_or_load_ledger(
        tmp_path / "l_p1_002.json",
        root_task_id="T-G4-P1002",
        base_sha="0" * 40,
        budget_usd=6.0,
    )
    d1, rc1 = task_runner.apply_usage_to_ledger_dict(
        ledger,
        model="gpt-6.2-sol",
        input_tokens=1000,
        output_tokens=100,
        conversation_id="codex_conv_a",
        source_format="normalized_v1",
        attempt_raw_log_key="att1:pass1.raw.jsonl",
    )
    assert rc1 == 0 and d1 > 0.0

    # Retry on the same conversation with a new raw log key updates cumulative usage
    _, rc2 = task_runner.apply_usage_to_ledger_dict(
        ledger,
        model="gpt-6.2-sol",
        input_tokens=1500,
        output_tokens=120,
        conversation_id="codex_conv_a",
        source_format="normalized_v1",
        attempt_raw_log_key="att1:pass1.retry0.raw.jsonl",
    )
    assert rc2 == 0
    rec = ledger["usage_by_conversation"]["codex_conv_a"]
    assert rec["attempt_raw_log_key"] == "att1:pass1.retry0.raw.jsonl"
    assert rec["attempt_raw_log_keys"] == [
        "att1:pass1.raw.jsonl",
        "att1:pass1.retry0.raw.jsonl",
    ]
    spent_before = ledger["spent_api_equiv_usd"]

    # Replaying the earlier raw log key under a renamed conversation key must fail closed
    d_alias, rc_alias = task_runner.apply_usage_to_ledger_dict(
        ledger,
        model="gpt-6.2-sol",
        input_tokens=1000,
        output_tokens=100,
        conversation_id="codex_renamed_conv_b",
        source_format="normalized_v1",
        attempt_raw_log_key="att1:pass1.raw.jsonl",
    )
    assert rc_alias == 2
    assert d_alias == 0.0
    assert ledger["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert ledger["spent_api_equiv_usd"] == spent_before
    assert "codex_renamed_conv_b" not in ledger["usage_by_conversation"]


def _write_escalation_policy(
    policy_path: Path,
    *,
    enable_escalated_peer: Any = True,
    escalation_models: list[str] | None = None,
) -> None:
    policy_path.parent.mkdir(parents=True, exist_ok=True)
    policy_path.write_text(
        json.dumps(
            {
                "schema_version": "3.0.0",
                "excluded_model_prefixes": [
                    "gemini-3.8-flash",
                    "gemini-4-argon",
                    "gemini-pro-orchestrator-argon",
                    "gemini-3.7-flash",
                    "gemini-2.5-pro",
                ],
                "roles": {
                    "peer_default": {"selected_model": "gemini-helium-high"},
                    "peer_low_risk": {"selected_model": "gemini-4-hydrogen-low"},
                    "peer_escalation": {
                        "enable_escalated_peer": enable_escalated_peer,
                        "escalation_only_peer_models": (
                            escalation_models
                            if escalation_models is not None
                            else ["gemini-4-neon-medium"]
                        ),
                    },
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def test_mint_escalation_grant_happy_path_and_cli(tmp_path: Path) -> None:
    """Contract: Valid preconditions mint HMAC-signed single-use grant and reserve budget.

    Defect caught: Missing grant file, invalid HMAC key, missing reservation, or broken CLI mint.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-MINT-01")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)

    readiness = tmp_path / "readiness_esc.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )

    ledger_path = tmp_path / "harness" / "runs" / "T-MINT-01" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-MINT-01",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    ledger["state"] = "ACTIVE_PEER_G1"
    ledger["failed_candidates_in_packet"] = 2
    task_runner.save_ledger(ledger_path, ledger)

    g4_review = tmp_path / "harness" / "runs" / "T-MINT-01" / "g4" / "consolidated-review.json"
    g4_review.parent.mkdir(parents=True, exist_ok=True)
    g4_review.write_text(
        json.dumps(
            {
                "root_task_id": "T-MINT-01",
                "task_id": "T-MINT-01",
                "packet_version": 1,
                "revision_sha": "a" * 40,
                "review_gate_status": "CHANGES_REQUESTED",
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )

    fixed_now = datetime(2026, 12, 7, 10, 0, 0, tzinfo=UTC)
    ok, led_after, rc, token = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-1",
        "gemini-4-neon-medium",
        reserve_usd=2.0,
        reservation_id="res-esc-1",
        g4_review_path=g4_review,
        ttl_sec=600,
        repo_root=tmp_path,
        policy_path=pol_path,
        now_utc=fixed_now,
    )
    assert ok is True
    assert rc == 0
    assert token.startswith("[ESCALATION_GRANT:T-MINT-01:grant-") and token.endswith("]")
    grant_id = token[1:-1].split(":")[2]

    key_path = tmp_path / "harness" / "runs" / ".escalation-hmac.key"
    assert key_path.is_file()
    assert len(key_path.read_bytes().strip()) == 64

    grant_path = (
        tmp_path / "harness" / "runs" / "T-MINT-01" / "escalation-grants" / f"{grant_id}.json"
    )
    assert grant_path.is_file()
    grant_obj = json.loads(grant_path.read_text(encoding="utf-8"))
    assert grant_obj["consumed_at_utc"] is None
    assert grant_obj["worker_name"] == "peer-neon-1"
    assert grant_obj["allowed_model"] == "gemini-4-neon-medium"
    assert grant_obj["reservation_id"] == "res-esc-1"
    assert grant_obj["expires_at_utc"] == (fixed_now + timedelta(seconds=600)).isoformat()
    assert led_after["active_reservations"] == {"res-esc-1": 2.0}
    assert led_after["events"][-1]["kind"] == "ESCALATION_GRANT_MINTED"

    # CLI mint-escalation-grant with owner_override succeeds and reserves additional budget
    rc_cli = task_runner.main(
        [
            "mint-escalation-grant",
            "--ledger",
            str(ledger_path),
            "--readiness",
            str(readiness),
            "--packet",
            str(pkt),
            "--worker-name",
            "peer-neon-2",
            "--reserve-usd",
            "1.5",
            "--reservation-id",
            "res-esc-2",
            "--owner-override",
            "--owner-override-reason",
            "Approved T3 escalation canary",
            "--repo-root",
            str(tmp_path),
            "--policy",
            str(pol_path),
        ]
    )
    assert rc_cli == 0
    led_cli = task_runner.load_ledger(ledger_path, repo_root=tmp_path, policy_path=pol_path)
    assert led_cli["active_reservations"] == {"res-esc-1": 2.0, "res-esc-2": 1.5}


def test_mint_escalation_grant_preconditions_fail_closed_without_mutation(
    tmp_path: Path,
) -> None:
    """Contract: Any violated mint precondition returns (False, ledger, 2, msg) with zero mutation.

    Defect caught: Weak policy/failed-candidate/worker/TTL/budget check or partial reservation leak.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-MINT-NEG")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)

    readiness = tmp_path / "readiness_neg.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )
    ledger_path = tmp_path / "harness" / "runs" / "T-MINT-NEG" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-MINT-NEG",
        base_sha=base_sha,
        budget_usd=4.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    ledger["state"] = "ACTIVE_PEER_G1"
    ledger["failed_candidates_in_packet"] = 1
    task_runner.save_ledger(ledger_path, ledger)

    g4_review = tmp_path / "g4_review.json"
    g4_review.write_text(
        json.dumps(
            {
                "root_task_id": "T-MINT-NEG",
                "task_id": "T-MINT-NEG",
                "packet_version": 1,
                "revision_sha": "b" * 40,
                "review_gate_status": "CHANGES_REQUESTED",
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )

    # 1. failed_candidates_in_packet < 2 without owner_override
    ok, led_out, rc, _ = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-1",
        reserve_usd=1.0,
        reservation_id="r-fail-cnt",
        g4_review_path=g4_review,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 2. owner_override=True with empty reason
    ok, led_out, rc, _ = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-1",
        reserve_usd=1.0,
        reservation_id="r-empty-reason",
        owner_override=True,
        owner_override_reason="   ",
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # Set failed_candidates_in_packet = 2 for subsequent negative checks
    ledger["failed_candidates_in_packet"] = 2
    task_runner.save_ledger(ledger_path, ledger)

    # 3. Missing / wrong-packet g4_review_path when owner_override=False
    bad_g4 = tmp_path / "bad_g4.json"
    bad_g4.write_text(
        json.dumps({"root_task_id": "T-OTHER", "review_gate_status": "CHANGES_REQUESTED"}),
        encoding="utf-8",
    )
    for g4_cand in (None, tmp_path / "nonexistent.json", bad_g4):
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-1",
            reserve_usd=1.0,
            reservation_id="r-bad-g4",
            g4_review_path=g4_cand,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 4. Invalid worker names
    for bad_worker in ("", "Upper", "all", "coordinator", "coordinator-1", "a" * 25):
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            bad_worker,
            reserve_usd=1.0,
            reservation_id="r-bad-worker",
            g4_review_path=g4_review,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 5. Invalid TTL and budget overrun
    for bad_ttl in (59, 3601, True):
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-1",
            reserve_usd=1.0,
            reservation_id="r-bad-ttl",
            g4_review_path=g4_review,
            ttl_sec=cast(int, bad_ttl),
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    for bad_usd in (0.0, -1.0, 4.5, math.nan):
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-1",
            reserve_usd=bad_usd,
            reservation_id="r-bad-usd",
            g4_review_path=g4_review,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 6. Non-escalation or excluded peer_model
    for bad_model in ("gemini-helium-high", "gemini-3.8-flash"):
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-1",
            bad_model,
            reserve_usd=1.0,
            reservation_id="r-bad-model",
            g4_review_path=g4_review,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 7. enable_escalated_peer false or non-bool fails closed
    for idx, bad_flag in enumerate((False, "true", 1)):
        _write_escalation_policy(pol_path, enable_escalated_peer=bad_flag)
        readiness_flag = tmp_path / f"readiness_flag_{idx}.json"
        assert (
            brief_gate.main(
                [
                    "--packet",
                    str(pkt),
                    "--repo-root",
                    str(tmp_path),
                    "--policy",
                    str(pol_path),
                    "--out",
                    str(readiness_flag),
                ]
            )
            == 0
        )
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness_flag,
            pkt,
            "peer-neon-1",
            reserve_usd=1.0,
            reservation_id="r-flag",
            g4_review_path=g4_review,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # 8. Non-mintable ledger states (PAUSED_BUDGET, BLOCKED, REVIEW_FROZEN_G4, etc.) fail closed
    _write_escalation_policy(pol_path, enable_escalated_peer=True)
    readiness_frozen = tmp_path / "readiness_frozen.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness_frozen),
            ]
        )
        == 0
    )
    for blocked_state in ("PAUSED_BUDGET", "BLOCKED", "REVIEW_FROZEN_G4", "VERIFIED"):
        ledger_blocked = task_runner.load_ledger(
            ledger_path, repo_root=tmp_path, policy_path=pol_path
        )
        ledger_blocked["state"] = blocked_state
        task_runner.save_ledger(ledger_path, ledger_blocked)
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness_frozen,
            pkt,
            "peer-neon-1",
            reserve_usd=1.0,
            reservation_id="r-state",
            g4_review_path=g4_review,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    grants_dir = tmp_path / "harness" / "runs" / "T-MINT-NEG" / "escalation-grants"
    assert not grants_dir.exists() or list(grants_dir.glob("*.json")) == []


def test_mint_escalation_grant_rolls_back_reservation_when_grant_write_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Failure writing grant JSON does not persist budget reservation to ledger.json.

    Defect caught: Reservation leaked into ledger.json after grant file creation fails.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-MINT-RB")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)
    readiness = tmp_path / "readiness_rb.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )
    ledger_path = tmp_path / "harness" / "runs" / "T-MINT-RB" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-MINT-RB",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    ledger["state"] = "ACTIVE_PEER_G1"
    task_runner.save_ledger(ledger_path, ledger)

    def _fail_grant_write(target_path: Path, data: dict[str, Any]) -> None:
        if "escalation-grants" in target_path.as_posix():
            raise OSError("Simulated grant write failure")
        task_runner._atomic_write_bytes(
            target_path,
            (json.dumps(data, indent=2, allow_nan=False) + "\n").encode("utf-8"),
        )

    monkeypatch.setattr(task_runner, "_atomic_write_json", _fail_grant_write)

    with pytest.raises(OSError, match="Simulated grant write failure"):
        task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-1",
            reserve_usd=2.0,
            reservation_id="res-rb",
            owner_override=True,
            owner_override_reason="Testing rollback",
            repo_root=tmp_path,
            policy_path=pol_path,
        )

    persisted = task_runner.load_ledger(ledger_path, repo_root=tmp_path, policy_path=pol_path)
    assert persisted["active_reservations"] == {}
    assert all(ev["kind"] != "ESCALATION_GRANT_MINTED" for ev in persisted["events"])


def test_c2a_fix_mint_from_needs_replan_and_consecutive_failures(tmp_path: Path) -> None:
    """Contract: 2 consecutive G4 failures moving ledger to NEEDS_REPLAN allow grant minting
    and transition ledger state to ACTIVE_PEER_G1 so Peer outcomes can be recorded.

    Defect caught: P1-01/P1-02/P2-01/P1-05 blocking minting on real G4 failure transitions or
    leaving ledger in a state rejected by record_peer_outcome.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-C2A-REPLAN")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)

    readiness = tmp_path / "readiness_c2a.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )

    ledger_path = tmp_path / "harness" / "runs" / "T-C2A-REPLAN" / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-C2A-REPLAN",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )

    # Simulate 2 consecutive G4 CHANGES_REQUESTED failures via _apply_candidate_failure_breakers
    # without incrementing failed_candidates_in_packet (the codex_room_review:_record_g4_outcome path).
    cand_sha = "c" * 40
    with task_runner._ledger_lock(ledger_path):
        led = task_runner.load_ledger(ledger_path, repo_root=tmp_path, policy_path=pol_path)
        led["state"] = "REVIEW_FROZEN_G4"
        led["consecutive_failed_candidates"] = 2
        led["failed_candidates_in_packet"] = 0
        led["g4_invocations_by_sha"] = {cand_sha: 1}
        led["last_g4_candidate_sha"] = cand_sha
        task_runner._apply_candidate_failure_breakers(led)
        task_runner.save_ledger(ledger_path, led)

    assert task_runner.load_ledger(ledger_path)["state"] == "NEEDS_REPLAN"

    # Real Codex G4 consolidated-review.json only binds via revision_sha + CHANGES_REQUESTED
    g4_review = tmp_path / "harness" / "runs" / "T-C2A-REPLAN" / "g4" / "consolidated-review.json"
    g4_review.parent.mkdir(parents=True, exist_ok=True)
    g4_review.write_text(
        json.dumps(
            {
                "revision_sha": cand_sha,
                "review_gate_status": "CHANGES_REQUESTED",
                "blocking_open_count": 1,
                "consolidated_findings": [{"id": "P1-01", "blocking": True, "status": "OPEN"}],
            }
        ),
        encoding="utf-8",
    )

    ok, led_after, rc, token = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-c2a",
        "gemini-4-neon-medium",
        reserve_usd=2.0,
        reservation_id="res-c2a-1",
        g4_review_path=g4_review,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    assert ok is True
    assert rc == 0
    assert token.startswith("[ESCALATION_GRANT:T-C2A-REPLAN:grant-")
    assert led_after["state"] == "ACTIVE_PEER_G1"

    # Peer outcome recording works immediately in the post-mint state
    outcome, led_peer, peer_rc = task_runner.record_peer_outcome(
        ledger_path,
        signal="BLOCKED",
        raw_output="BLOCKED: missing prerequisite",
        repo_root=tmp_path,
    )
    assert outcome == "BLOCKED" and peer_rc == 0
    assert led_peer["state"] == "NEEDS_REPLAN"

    # Owner override from INTAKE_G0 / BRIEF_GATE_G05 also transitions to ACTIVE_PEER_G1
    for init_state, res_id in (("INTAKE_G0", "res-intake"), ("BRIEF_GATE_G05", "res-brief")):
        with task_runner._ledger_lock(ledger_path):
            led_s = task_runner.load_ledger(ledger_path, repo_root=tmp_path, policy_path=pol_path)
            led_s["state"] = init_state
            task_runner.save_ledger(ledger_path, led_s)
        ok_s, led_post, rc_s, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-c2a",
            "gemini-4-neon-medium",
            reserve_usd=0.5,
            reservation_id=res_id,
            owner_override=True,
            owner_override_reason=f"Allow from {init_state}",
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok_s is True and rc_s == 0
        assert led_post["state"] == "ACTIVE_PEER_G1"

    # Non-mintable terminal/frozen states still fail closed
    for blocked_state in (
        "PAUSED_BUDGET",
        "PAUSED_USAGE_SEMANTICS_MISMATCH",
        "BLOCKED",
        "BLOCKED_BRIEF",
        "BLOCKED_AUTH",
        "BLOCKED_INFRA",
        "ESCALATE_TO_HUMAN",
        "VERIFIED",
        "REVIEW_FROZEN_G4",
        "READY_FOR_ACCEPTANCE",
    ):
        with task_runner._ledger_lock(ledger_path):
            led_b = task_runner.load_ledger(ledger_path, repo_root=tmp_path, policy_path=pol_path)
            led_b["state"] = blocked_state
            task_runner.save_ledger(ledger_path, led_b)
        ok_b, led_b_after, rc_b, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-c2a",
            "gemini-4-neon-medium",
            reserve_usd=0.25,
            reservation_id=f"res-{blocked_state}",
            owner_override=True,
            owner_override_reason="Must fail closed",
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok_b is False and rc_b == 2
        assert f"res-{blocked_state}" not in led_b_after["active_reservations"]


def test_c2a_fix_g4_evidence_requires_positive_packet_binding_and_cr(tmp_path: Path) -> None:
    """Contract: Unbound G4 JSONs or non-CHANGES_REQUESTED reviews are rejected when minting.

    Defect caught: P1-03/P2-02 accepting {'consolidated_findings': []} or unbound G4 JSONs.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-C2A-G4")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)
    readiness = tmp_path / "readiness_g4.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )
    pkt_sha = json.loads(readiness.read_text(encoding="utf-8"))["packet_sha256"]

    ledger_path = tmp_path / "harness" / "runs" / "T-C2A-G4" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-C2A-G4",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    led["state"] = "ACTIVE_PEER_G1"
    led["failed_candidates_in_packet"] = 2
    led["consecutive_failed_candidates"] = 2
    led["last_g4_candidate_sha"] = "d" * 40
    task_runner.save_ledger(ledger_path, led)

    bad_payloads = [
        {"consolidated_findings": []},
        {"review_gate_status": "CHANGES_REQUESTED", "consolidated_findings": []},
        {"root_task_id": "T-C2A-G4", "review_gate_status": "CHANGES_REQUESTED"},
        {"revision_sha": "e" * 40, "review_gate_status": "CHANGES_REQUESTED"},
        {
            "root_task_id": "T-C2A-G4",
            "task_id": "T-C2A-G4",
            "review_gate_status": "PASSED",
            "blocking_open_count": 0,
        },
    ]
    for idx, payload in enumerate(bad_payloads):
        g4_file = tmp_path / f"bad_g4_{idx}.json"
        g4_file.write_text(json.dumps(payload), encoding="utf-8")
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            readiness,
            pkt,
            "peer-neon-g4",
            "gemini-4-neon-medium",
            reserve_usd=1.0,
            reservation_id=f"res-bad-{idx}",
            g4_review_path=g4_file,
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}

    # Positive binding via packet_sha256 + blocking_open_count >= 1 succeeds
    good_g4 = tmp_path / "good_g4_sha.json"
    good_g4.write_text(
        json.dumps({"packet_sha256": pkt_sha, "blocking_open_count": 1}),
        encoding="utf-8",
    )
    ok_g, led_g, rc_g, _ = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-g4",
        "gemini-4-neon-medium",
        reserve_usd=1.0,
        reservation_id="res-good-sha",
        g4_review_path=good_g4,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    assert ok_g is True and rc_g == 0 and "res-good-sha" in led_g["active_reservations"]


def test_c2a_fix_readiness_requires_matching_nonempty_task_id(tmp_path: Path) -> None:
    """Contract: readiness.json missing or empty task_id fails closed without mutation.

    Defect caught: P1-04/P2-03 skipping task_id check when readiness omits task_id.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-C2A-TID")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)
    readiness = tmp_path / "readiness_tid.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )
    base_readiness = json.loads(readiness.read_text(encoding="utf-8"))

    ledger_path = tmp_path / "harness" / "runs" / "T-C2A-TID" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-C2A-TID",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    led["state"] = "ACTIVE_PEER_G1"
    task_runner.save_ledger(ledger_path, led)

    for idx, bad_tid in enumerate((None, "", "   ", "WRONG-TASK")):
        r_obj = dict(base_readiness)
        if bad_tid is None:
            r_obj.pop("task_id", None)
        else:
            r_obj["task_id"] = bad_tid
        r_path = tmp_path / f"readiness_bad_tid_{idx}.json"
        r_path.write_text(json.dumps(r_obj), encoding="utf-8")
        ok, led_out, rc, _ = task_runner.mint_escalation_grant(
            ledger_path,
            r_path,
            pkt,
            "peer-neon-tid",
            "gemini-4-neon-medium",
            reserve_usd=1.0,
            reservation_id=f"res-tid-{idx}",
            owner_override=True,
            owner_override_reason="Test task_id check",
            repo_root=tmp_path,
            policy_path=pol_path,
        )
        assert ok is False and rc == 2 and led_out["active_reservations"] == {}


def test_c2a_fix2_g4_blocked_with_blockers_accepted(tmp_path: Path) -> None:
    """Contract: Bound G4 report with review_gate_status=='BLOCKED' and blocking_open_count>=1 is accepted.

    Defect caught: C2A-P1-01/P2-C2A-02 gating blocking_open_count behind `not has_explicit_status`.
    """
    base_sha, pkt, _ = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-C2A-FIX2-G4")
    pol_path = tmp_path / "harness" / "model-policy.json"
    _write_escalation_policy(pol_path, enable_escalated_peer=True)
    readiness = tmp_path / "readiness_fix2.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(tmp_path),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )
    pkt_sha = json.loads(readiness.read_text(encoding="utf-8"))["packet_sha256"]

    ledger_path = tmp_path / "harness" / "runs" / "T-C2A-FIX2-G4" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-C2A-FIX2-G4",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    led["state"] = "ACTIVE_PEER_G1"
    led["failed_candidates_in_packet"] = 2
    led["consecutive_failed_candidates"] = 2
    led["last_g4_candidate_sha"] = "d" * 40
    task_runner.save_ledger(ledger_path, led)

    # BLOCKED with blocking_open_count=0 remains rejected
    blocked_zero = tmp_path / "blocked_g4_zero.json"
    blocked_zero.write_text(
        json.dumps(
            {
                "packet_sha256": pkt_sha,
                "review_gate_status": "BLOCKED",
                "blocking_open_count": 0,
            }
        ),
        encoding="utf-8",
    )
    err_zero = task_runner._validate_g4_review_for_packet(
        blocked_zero,
        root_task_id="T-C2A-FIX2-G4",
        task_id="T-C2A-FIX2-G4",
        packet_version=1,
        packet_sha256=pkt_sha,
        base_sha=base_sha,
    )
    assert err_zero is not None

    # BLOCKED with blocking_open_count=1 and positive packet binding is accepted
    blocked_g4 = tmp_path / "blocked_g4.json"
    blocked_g4.write_text(
        json.dumps(
            {
                "packet_sha256": pkt_sha,
                "review_gate_status": "BLOCKED",
                "blocking_open_count": 1,
            }
        ),
        encoding="utf-8",
    )
    err = task_runner._validate_g4_review_for_packet(
        blocked_g4,
        root_task_id="T-C2A-FIX2-G4",
        task_id="T-C2A-FIX2-G4",
        packet_version=1,
        packet_sha256=pkt_sha,
        base_sha=base_sha,
    )
    assert err is None

    ok, led_out, rc, token = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        "peer-neon-fix2",
        "gemini-4-neon-medium",
        reserve_usd=1.0,
        reservation_id="res-blocked-1",
        g4_review_path=blocked_g4,
        repo_root=tmp_path,
        policy_path=pol_path,
    )
    assert ok is True and rc == 0
    assert token.startswith("[ESCALATION_GRANT:T-C2A-FIX2-G4:grant-")
    assert "res-blocked-1" in led_out["active_reservations"]


def test_unified_harness_suite_rule_across_verifier_and_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contract: build_verifier and task_runner share schema_utils.needs_full_harness_suite and unified deadlines.

    Defect caught: Divergent harness-touch detection or outer verifier_total killing long full-harness runs.
    """
    from harness.scripts import build_verifier, schema_utils

    # 1. Policy and DEFAULT_DEADLINES_SEC carry updated product defaults (360 / 600 / 5400).
    assert task_runner.DEFAULT_DEADLINES_SEC["verifier_step"] == 360
    assert task_runner.DEFAULT_DEADLINES_SEC["verifier_total"] == 600
    assert task_runner.DEFAULT_DEADLINES_SEC["root_task_wall_clock"] == 5400
    assert task_runner.FULL_HARNESS_VERIFIER_STEP_TIMEOUT_SEC == 600
    assert task_runner.FULL_HARNESS_VERIFIER_TOTAL_TIMEOUT_SEC == 900

    live_policy = json.loads(
        (Path(__file__).resolve().parents[1] / "model-policy.json").read_text(encoding="utf-8")
    )
    live_dl = live_policy["circuit_breakers"]["deadlines_sec"]
    assert live_dl["verifier_step"] == 360
    assert live_dl["verifier_total"] == 600
    assert live_dl["root_task_wall_clock"] == 5400

    # 2. Pure rule agreement across path classes & None fail-safe.
    assert schema_utils.needs_full_harness_suite(None) is True
    assert schema_utils.needs_full_harness_suite(["harness/scripts/x.py"]) is True
    assert schema_utils.needs_full_harness_suite([".agents/skills/s/SKILL.md"]) is True
    assert schema_utils.needs_full_harness_suite(["AGENTS.md"]) is True
    assert schema_utils.needs_full_harness_suite(["backend/app/config.py"]) is False
    assert schema_utils.needs_full_harness_suite(["docs/AGENTS.md"]) is False

    # 3. Git-backed agreement between build_verifier._select_harness_pytest_targets and task_runner.run_verifier_gate_step.
    base_sha, _pkt, _readiness = _setup_repo_with_valid_packet(tmp_path, root_task_id="T-UNIFIED-RULE")
    for rel in build_verifier.CORE_HARNESS_GUARD_TESTS:
        guard = tmp_path / rel
        guard.parent.mkdir(parents=True, exist_ok=True)
        guard.write_text("def test_ok():\n    assert 1 == 1\n", encoding="utf-8")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-m", "add guard tests")

    ledger_path = tmp_path / "harness" / "runs" / "T-UNIFIED-RULE" / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="T-UNIFIED-RULE",
        base_sha=base_sha,
        budget_usd=6.0,
        repo_root=tmp_path,
    )
    ledger_before = ledger_path.read_text(encoding="utf-8")

    captured: list[tuple[list[str], float]] = []

    def _fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.append((list(cmd), float(kwargs.get("timeout_sec", 0.0))))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    monkeypatch.setattr(task_runner, "run_managed_cmd", _fake_run)

    cases = [
        ("harness/scripts/x.py", True, 600, 900),
        (".agents/skills/s/SKILL.md", True, 600, 900),
        ("AGENTS.md", True, 600, 900),
        ("backend/app/config.py", False, 360, 600),
        ("docs/AGENTS.md", False, 360, 600),
    ]
    for rel_path, expect_full, expect_step, expect_total in cases:
        target = tmp_path / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f"# modified {rel_path}\n", encoding="utf-8")
        _git(tmp_path, "add", rel_path)
        _git(tmp_path, "commit", "-m", f"modify {rel_path}")
        sha = _git(tmp_path, "rev-parse", "HEAD")

        changed = schema_utils.changed_files_for_commit(tmp_path, sha)
        assert changed == [rel_path]
        assert schema_utils.needs_full_harness_suite(changed) is expect_full
        expected_targets = ["harness/tests"] if expect_full else list(build_verifier.CORE_HARNESS_GUARD_TESTS)
        assert build_verifier._select_harness_pytest_targets(tmp_path, changed) == expected_targets

        captured.clear()
        task_runner.run_verifier_gate_step(
            phase=1,
            commit_sha=sha,
            out_json=tmp_path / "verifier.json",
            repo_root=tmp_path,
            ledger=ledger,
        )
        assert len(captured) == 1
        cmd, outer_timeout = captured[0]
        assert cmd[cmd.index("--step-timeout") + 1] == str(expect_step)
        assert cmd[cmd.index("--total-timeout") + 1] == str(expect_total)
        assert outer_timeout == float(expect_total)

    # Unknown/nonexistent commit_sha -> fail-safe full harness limits (600 / 900).
    assert schema_utils.changed_files_for_commit(tmp_path, "deadbeef" * 5) is None
    assert schema_utils.changed_files_for_commit(tmp_path, "") is None
    captured.clear()
    task_runner.run_verifier_gate_step(
        phase=1,
        commit_sha="deadbeef" * 5,
        out_json=tmp_path / "verifier.json",
        repo_root=tmp_path,
        ledger=ledger,
    )
    cmd_unknown, outer_unknown = captured[0]
    assert cmd_unknown[cmd_unknown.index("--step-timeout") + 1] == "600"
    assert cmd_unknown[cmd_unknown.index("--total-timeout") + 1] == "900"
    assert outer_unknown == 900.0

    # run_verifier_gate_step does not mutate ledger.json on disk.
    assert ledger_path.read_text(encoding="utf-8") == ledger_before
























def test_release_pre_dispatch_reservation_idempotent_owner_and_state_preserved(
    tmp_path: Path,
) -> None:
    """Slice 2 (T18, T20, RC-9): release_pre_dispatch_reservation refunds once, preserves ledger state, enforces owner PID."""
    import os
    from datetime import datetime, timedelta, timezone

    base_sha, _, _ = _setup_repo_with_valid_packet(tmp_path, packet_version=1, budget_usd=10.0)
    now_dt = datetime.now(timezone.utc)
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    for initial_state in ("REVIEW_FROZEN_G4", "BLOCKED_INFRA"):
        task_id = f"T-REL-{initial_state}"
        ledger_path = tmp_path / "harness" / "runs" / task_id / "ledger.json"
        led = task_runner.init_or_load_ledger(
            ledger_path, root_task_id=task_id, base_sha=base_sha, budget_usd=10.0
        )
        att_dir = tmp_path / "harness" / "runs" / task_id / "attempts" / f"att-{base_sha[:12]}"
        att_dir.mkdir(parents=True, exist_ok=True)
        res_id = f"{os.getpid()}-preflight-rel-{initial_state}"

        led["state"] = initial_state
        led["candidate_sha"] = base_sha
        led["g4_invocations_by_sha"] = {base_sha: 1}
        led["active_g4_reservations"] = {
            res_id: {
                "candidate_sha": base_sha,
                "out_dir": task_runner._norm_attempt_dir(att_dir),
                "packet_version": 1,
                "task_id": task_id,
                "base_sha": base_sha,
                "pid": os.getpid(),
                "reserved_at_utc": now_dt.isoformat(),
                "hard_deadline_utc": future_iso,
            }
        }
        task_runner.save_ledger(ledger_path, led)

        t_path = task_runner.default_g4_tracker_path(task_id, repo_root=tmp_path)
        t_data = task_runner.load_g4_tracker(t_path, task_id=task_id)
        t_data["sha_invocations"] = {base_sha: 1}
        t_data["in_flight"][res_id] = {
            "candidate_sha": base_sha,
            "out_dir": task_runner._norm_attempt_dir(att_dir),
            "pid": os.getpid(),
            "reserved_at_utc": now_dt.isoformat(),
            "hard_deadline_utc": future_iso,
        }
        task_runner.save_g4_tracker(t_path, t_data)

        # Wrong owner PID must be refused
        wrong = task_runner.release_pre_dispatch_reservation(
            res_id,
            tracker_path=t_path,
            ledger_path=ledger_path,
            out_dir=att_dir,
            candidate_sha=base_sha,
            reason="BLOCKED_AUTH:login_required",
            owner_pid=os.getpid() + 99999,
            repo_root=tmp_path,
        )
        assert wrong["released"] is False
        assert wrong.get("owner_mismatch") is True

        # Owning PID releases cleanly
        rel1 = task_runner.release_pre_dispatch_reservation(
            res_id,
            tracker_path=t_path,
            ledger_path=ledger_path,
            out_dir=att_dir,
            candidate_sha=base_sha,
            reason="BLOCKED_AUTH:login_required",
            owner_pid=os.getpid(),
            repo_root=tmp_path,
        )
        assert rel1["released"] is True

        led_after = task_runner.load_ledger(ledger_path, repo_root=tmp_path)
        t_after = task_runner.load_g4_tracker(t_path, task_id=task_id)
        assert led_after["state"] == initial_state
        assert led_after["g4_invocations_by_sha"][base_sha] == 0
        assert res_id not in led_after["active_g4_reservations"]
        assert t_after["sha_invocations"][base_sha] == 0
        assert res_id not in t_after["in_flight"]
        marker = json.loads((att_dir / ".reclaimed.json").read_text(encoding="utf-8"))
        assert marker["stage"] == "PRE_DISPATCH"
        assert marker["reason"] == "BLOCKED_AUTH:login_required"
        assert not (att_dir / "consolidated-review.json").exists()

        # Duplicate call is idempotent and does not underflow or double-refund
        rel2 = task_runner.release_pre_dispatch_reservation(
            res_id,
            tracker_path=t_path,
            ledger_path=ledger_path,
            out_dir=att_dir,
            candidate_sha=base_sha,
            reason="BLOCKED_AUTH:login_required",
            owner_pid=os.getpid(),
            repo_root=tmp_path,
        )
        assert rel2["released"] is False
        assert rel2["already_released"] is True
        assert task_runner.load_ledger(ledger_path)["g4_invocations_by_sha"][base_sha] == 0

        # P1-04 / P2-04: crash window after ledger+tracker saved but before .reclaimed.json written
        (att_dir / ".reclaimed.json").unlink()
        assert not (att_dir / ".reclaimed.json").exists()
        rel3 = task_runner.release_pre_dispatch_reservation(
            res_id,
            tracker_path=t_path,
            ledger_path=ledger_path,
            out_dir=att_dir,
            candidate_sha=base_sha,
            reason="BLOCKED_AUTH:login_required",
            owner_pid=os.getpid(),
            repo_root=tmp_path,
        )
        assert rel3["already_released"] is True
        assert (att_dir / ".reclaimed.json").is_file()
        repaired = json.loads((att_dir / ".reclaimed.json").read_text(encoding="utf-8"))
        assert repaired["reason"] == "BLOCKED_AUTH:login_required"
