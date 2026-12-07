"""Tests for brief_gate.py G0.5 Layer 1 & Layer 2 validation and receipt compatibility."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

from harness.scripts import brief_gate, receipt
from harness.scripts.schema_utils import run_managed_cmd

REPO_ROOT = Path(__file__).resolve().parents[2]


def _git(cwd: Path, *args: str) -> str:
    git_bin = shutil.which("git") or "git"
    proc = run_managed_cmd([git_bin, *args], cwd=cwd, timeout_sec=30.0)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr}")
    return proc.stdout.strip()


def _init_git_repo(root: Path, extra_files: dict[str, str] | None = None) -> str:
    _git(root, "init")
    _git(root, "config", "user.email", "test@example.com")
    _git(root, "config", "user.name", "Test User")
    prompt_path = (
        root / ".agents" / "skills" / "slp-orchestrator" / "references" / "peer-system-prompt.md"
    )
    prompt_path.parent.mkdir(parents=True, exist_ok=True)
    prompt_path.write_text("# Peer System Prompt\nStay strictly read-only.\n", encoding="utf-8")

    existing = root / "backend" / "app" / "domain.py"
    existing.parent.mkdir(parents=True, exist_ok=True)
    existing.write_text("def calc() -> int:\n    return 1\n", encoding="utf-8")

    if extra_files:
        for rel, content in extra_files.items():
            fp = root / rel
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_text(content, encoding="utf-8")

    _git(root, "add", ".")
    _git(root, "commit", "-m", "base commit")
    return _git(root, "rev-parse", "HEAD")


def _render_packet(
    base_sha: str,
    *,
    root_task_id: str = "T-PURE-01",
    task_id: str = "T-PURE-01",
    packet_version: str = "1",
    phase: str = "1",
    is_bugfix: str = "No",
    risk_tags: str = "None",
    budget_usd: str = "4.00",
    owned_lines: list[str] | None = None,
    denied_lines: list[str] | None = None,
    extra_sections: str = "",
    sensitivity_line: str = (
        '- "When pure domain calc runs, if formula regresses, '
        'test fails at assert calc() == 1, because contract requires 1."'
    ),
    checks_section: str = "## 4. Required Local Checks\n- `pytest backend/tests -q`\n",
    peer_prompt_sha256: str | None = None,
    omit_root_task_id: bool = False,
) -> str:
    owned = owned_lines or ["  - `backend/app/domain.py` (modify)"]
    denied = denied_lines or ["  - `frontend/**`", "  - `../lightweight-charts/**`"]
    lines = [f"# Task Packet: `{task_id}`", ""]
    if not omit_root_task_id:
        lines.append(f"- **Root Task ID**: `{root_task_id}`")
    lines.extend(
        [
            f"- **Task ID**: `{task_id}`",
            f"- **Packet Version**: `{packet_version}`",
            f"- **Phase**: `{phase}`",
            "- **Audit Refs**: `None`",
            f"- **Base SHA**: `{base_sha}`",
            f"- **Is Bugfix**: `{is_bugfix}`",
            f"- **Risk Tags**: `{risk_tags}`",
            f"- **Budget USD**: `{budget_usd}`",
        ]
    )
    if peer_prompt_sha256 is not None:
        lines.append(f"- **Peer Prompt SHA256**: `{peer_prompt_sha256}`")
    lines.extend(
        [
            "",
            "## 1. Outcome & Behavioral Contract",
            "Pure domain behavior.",
            extra_sections,
            "",
            "## 2. Write Scope & Do-Not-Touch",
            "- **Owned Paths (may create/edit)**:",
            *owned,
            "- **Denied Paths**:",
            *denied,
            "",
            "## 3. Acceptance & Test Contract",
            sensitivity_line,
            "",
            checks_section,
        ]
    )
    return "\n".join(lines)


def test_missing_empty_and_whitespace_packets_return_blocked_brief(tmp_path: Path) -> None:
    """Missing, 0-byte, and whitespace-only packets must halt at G0.5 with rc=2."""
    base_sha = _init_git_repo(tmp_path)
    missing = tmp_path / "missing.md"
    assert brief_gate.main(["--packet", str(missing), "--repo-root", str(tmp_path)]) == 2

    zero = tmp_path / "zero.md"
    zero.write_bytes(b"")
    out_zero = tmp_path / "out_zero.json"
    rc_zero = brief_gate.main(
        ["--packet", str(zero), "--repo-root", str(tmp_path), "--out", str(out_zero)]
    )
    assert rc_zero == 2
    res_zero = json.loads(out_zero.read_text(encoding="utf-8"))
    assert res_zero["status"] == "BLOCKED_BRIEF"
    assert res_zero["base_sha"] == ""

    ws = tmp_path / "whitespace.md"
    ws.write_text("   \n\t \n", encoding="utf-8")
    out_ws = tmp_path / "out_ws.json"
    rc_ws = brief_gate.main(
        ["--packet", str(ws), "--repo-root", str(tmp_path), "--out", str(out_ws)]
    )
    assert rc_ws == 2
    assert json.loads(out_ws.read_text(encoding="utf-8"))["status"] == "BLOCKED_BRIEF"
    assert base_sha


def test_layer1_structural_and_scope_overlap_block(tmp_path: Path) -> None:
    """Missing headers, unreachable SHA, overlap, traversal, and bad policy block at rc=2."""
    base_sha = _init_git_repo(tmp_path)

    # 1. Missing Root Task ID
    p_no_root = tmp_path / "p_no_root.md"
    p_no_root.write_text(_render_packet(base_sha, omit_root_task_id=True), encoding="utf-8")
    res_no_root = brief_gate.validate_brief(p_no_root, repo_root=tmp_path)
    assert res_no_root["status"] == "BLOCKED_BRIEF"

    # 2. Unreachable base_sha
    p_bad_sha = tmp_path / "p_bad_sha.md"
    p_bad_sha.write_text(_render_packet("f" * 40), encoding="utf-8")
    assert brief_gate.main(["--packet", str(p_bad_sha), "--repo-root", str(tmp_path)]) == 2

    # 3. Missing (new)/(modify) marker
    p_no_mode = tmp_path / "p_no_mode.md"
    p_no_mode.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/app/domain.py`"]),
        encoding="utf-8",
    )
    assert brief_gate.main(["--packet", str(p_no_mode), "--repo-root", str(tmp_path)]) == 2

    # 4. Overlap owned vs denied glob
    p_overlap = tmp_path / "p_overlap.md"
    p_overlap.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `backend/app/domain.py` (modify)"],
            denied_lines=["  - `backend/**`"],
        ),
        encoding="utf-8",
    )
    res_overlap = brief_gate.validate_brief(p_overlap, repo_root=tmp_path)
    assert res_overlap["status"] == "BLOCKED_BRIEF"
    assert any("overlap" in err.lower() for err in res_overlap["errors"])

    # 5. Traversal in owned_paths
    p_trav = tmp_path / "p_trav.md"
    p_trav.write_text(
        _render_packet(base_sha, owned_lines=["  - `../escape.py` (new)"]),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_trav, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # 6. Peer Prompt SHA256 mismatch
    p_prompt = tmp_path / "p_prompt.md"
    p_prompt.write_text(_render_packet(base_sha, peer_prompt_sha256="0" * 64), encoding="utf-8")
    assert brief_gate.validate_brief(p_prompt, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # 7. Invalid --policy JSON
    bad_policy = tmp_path / "bad_policy.json"
    bad_policy.write_text("{broken json", encoding="utf-8")
    p_ok = tmp_path / "p_ok.md"
    p_ok.write_text(_render_packet(base_sha), encoding="utf-8")
    rc_pol = brief_gate.main(
        ["--packet", str(p_ok), "--repo-root", str(tmp_path), "--policy", str(bad_policy)]
    )
    assert rc_pol == 2


def test_git_blob_path_mode_mismatch_returns_needs_replan(tmp_path: Path) -> None:
    """(modify) missing in base_sha or (new) already committed must return NEEDS_REPLAN (rc=1)."""
    base_sha = _init_git_repo(tmp_path)

    p_missing_mod = tmp_path / "p_missing_mod.md"
    p_missing_mod.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/app/does_not_exist.py` (modify)"]),
        encoding="utf-8",
    )
    out1 = tmp_path / "r1.json"
    rc1 = brief_gate.main(
        ["--packet", str(p_missing_mod), "--repo-root", str(tmp_path), "--out", str(out1)]
    )
    assert rc1 == 1
    assert json.loads(out1.read_text(encoding="utf-8"))["status"] == "NEEDS_REPLAN"

    p_dup_new = tmp_path / "p_dup_new.md"
    p_dup_new.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/app/domain.py` (new)"]),
        encoding="utf-8",
    )
    out2 = tmp_path / "r2.json"
    rc2 = brief_gate.main(
        ["--packet", str(p_dup_new), "--repo-root", str(tmp_path), "--out", str(out2)]
    )
    assert rc2 == 1
    assert json.loads(out2.read_text(encoding="utf-8"))["status"] == "NEEDS_REPLAN"


def test_layer2_risk_contracts_and_model_eligibility(tmp_path: Path) -> None:
    """Risk-flagged packets require contracts and exclude gemini-4-hydrogen-low."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "backend/app/ws_broadcaster.py": "def run():\n    pass\n",
            "backend/app/session_calendar.py": "def rth():\n    pass\n",
            "backend/app/security.py": "def check():\n    pass\n",
        },
    )

    # Concurrency path without Atomicity/Rollback/Concurrency Contract
    p_ws = tmp_path / "p_ws.md"
    p_ws.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/app/ws_broadcaster.py` (modify)"]),
        encoding="utf-8",
    )
    out_ws = tmp_path / "out_ws.json"
    rc_ws = brief_gate.main(
        ["--packet", str(p_ws), "--repo-root", str(tmp_path), "--out", str(out_ws)]
    )
    res_ws = json.loads(out_ws.read_text(encoding="utf-8"))
    assert rc_ws == 1
    assert res_ws["status"] == "NEEDS_REPLAN"
    assert res_ws["risk_flags"]["touches_concurrency_or_ws"] is True
    assert "gemini-4-hydrogen-low" not in res_ws["eligible_peer_models"]
    assert "gemini-4-hydrogen-high" in res_ws["eligible_peer_models"]

    # Bugfix without Pre-Fix RED section
    p_bug = tmp_path / "p_bug.md"
    p_bug.write_text(_render_packet(base_sha, is_bugfix="Yes"), encoding="utf-8")
    res_bug = brief_gate.validate_brief(p_bug, repo_root=tmp_path)
    assert res_bug["status"] == "NEEDS_REPLAN"
    assert res_bug["risk_flags"]["is_bugfix"] is True
    assert "gemini-4-hydrogen-low" not in res_bug["eligible_peer_models"]

    # Security + Session Calendar missing contracts
    p_sec_cal = tmp_path / "p_sec_cal.md"
    p_sec_cal.write_text(
        _render_packet(
            base_sha,
            owned_lines=[
                "  - `backend/app/security.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
        ),
        encoding="utf-8",
    )
    res_sc = brief_gate.validate_brief(p_sec_cal, repo_root=tmp_path)
    assert res_sc["status"] == "NEEDS_REPLAN"
    assert res_sc["risk_flags"]["touches_security_or_auth"] is True
    assert res_sc["risk_flags"]["touches_session_calendar"] is True
    assert "gemini-4-hydrogen-low" not in res_sc["eligible_peer_models"]

    # Adding all required contracts + 5-col matrix turns status VALID while blocking hydrogen-low
    contracts = (
        "\n### Atomicity / Rollback / Concurrency Contract\n"
        "Use asyncio locks and cancellation rollback.\n"
        "### Security / Read-Only Invariants\n"
        "Enforce SEC-001 and F01 loopback bind.\n"
        "### Session Calendar Contract\n"
        "Use America/New_York 18:00 Globex boundary (R05).\n"
        "### Boundary & Failure Matrix\n"
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
        "| Concurrent WS client reconnect | Re-subscribes without duplicate bars | "
        "Updates active ws client registry under asyncio lock | "
        "On disconnect, cancels background task cleanly | test_ws_reconnect |\n"
        "| Globex 18:00 America/New_York session rollover | Opens new trading day bucket | "
        "Emits rollover session boundary event | "
        "Rejects naive UTC timestamp without tz conversion | test_globex_rollover |\n"
    )
    p_full = tmp_path / "p_full.md"
    p_full.write_text(
        _render_packet(
            base_sha,
            owned_lines=[
                "  - `backend/app/ws_broadcaster.py` (modify)",
                "  - `backend/app/security.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=contracts,
        ),
        encoding="utf-8",
    )
    res_full = brief_gate.validate_brief(p_full, repo_root=tmp_path)
    assert res_full["status"] == "VALID"
    assert res_full["eligible_peer_models"] == ["gemini-4-hydrogen-high"]


def test_pure_domain_valid_write_once_and_receipt_manifest_compat(tmp_path: Path) -> None:
    """Pure domain packet passes G0.5, grants hydrogen-low, writes once, passes receipt."""
    base_sha = _init_git_repo(tmp_path)
    pkt = tmp_path / "packet.md"
    pkt.write_text(
        _render_packet(
            base_sha,
            root_task_id="P1-PURE",
            task_id="P1-PURE",
            owned_lines=[
                "  - `backend/app/domain.py` (modify)",
                "  - `backend/app/pure_helper.py` (new)",
            ],
            denied_lines=[
                "  - `backend/app/other.py`",
                "  - `frontend/**`",
                "  - `../lightweight-charts/**`",
            ],
        ),
        encoding="utf-8",
    )

    out_path = tmp_path / "runs" / "P1-PURE" / "readiness.json"
    rc = brief_gate.main(
        ["--packet", str(pkt), "--repo-root", str(tmp_path), "--out", str(out_path)]
    )
    assert rc == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["status"] == "VALID"
    assert payload["is_bugfix"] is False
    assert all(flag is False for flag in payload["risk_flags"].values())
    assert "gemini-4-hydrogen-high" in payload["eligible_peer_models"]
    assert "gemini-4-hydrogen-low" in payload["eligible_peer_models"]

    # Write-once refusal must fail with exit 2 and not overwrite existing file
    original_bytes = out_path.read_bytes()
    rc_dup = brief_gate.main(
        ["--packet", str(pkt), "--repo-root", str(tmp_path), "--out", str(out_path)]
    )
    assert rc_dup == 2
    assert out_path.read_bytes() == original_bytes

    # Direct receipt._validate_task_manifest compatibility
    ns = argparse.Namespace(bugfix=False, base_sha=base_sha, task_id="P1-PURE")
    assert receipt._validate_task_manifest(out_path, ns) is None


def test_self_validate_r2_brief_gate_runner_schema_and_cli(tmp_path: Path) -> None:
    """Self-validate a packet with the exact R2-BRIEF-GATE-RUNNER schema via CLI."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            ".agents/skills/slp-orchestrator/references/task-packet-template.md": "# T\n",
        },
    )
    pkt = tmp_path / "r2_packet.md"
    pkt.write_text(
        _render_packet(
            base_sha,
            root_task_id="R2-BRIEF-GATE-RUNNER",
            task_id="R2-BRIEF-GATE-RUNNER",
            phase="0",
            risk_tags="persistence, concurrency",
            budget_usd="6.00",
            owned_lines=[
                "  - `harness/scripts/brief_gate.py` (new)",
                "  - `harness/scripts/task_runner.py` (new)",
                "  - `.agents/skills/slp-orchestrator/references/task-packet-template.md` (modify)",
                "  - `harness/tests/test_brief_gate.py` (new)",
                "  - `harness/tests/test_task_runner.py` (new)",
            ],
            denied_lines=[
                "  - `backend/**`",
                "  - `frontend/**`",
                "  - `../lightweight-charts/**`",
                "  - `.references/**`",
                "  - `.env*`",
                "  - `harness/scripts/schema_utils.py`",
                "  - `harness/scripts/receipt.py`",
            ],
            extra_sections=(
                "\n1. **Atomicity / Rollback / Concurrency Contract**:\n"
                "   - Persist state atomically with fsync + os.replace.\n"
                "\n### Boundary & Failure Matrix\n"
                "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                "| :--- | :--- | :--- | :--- | :--- |\n"
                "| Atomic ledger persistence write | Writes valid JSON via temp + os.replace | "
                "Replaces target ledger atomically | "
                "Preserves prior ledger on write failure | test_atomic_ledger |\n"
                "| Concurrent dispatch lock acquisition | Serializes state checks under lock | "
                "Updates reservation only after validation | "
                "Releases lock cleanly on timeout or error | test_concurrent_dispatch |\n"
            ),
            checks_section=(
                "## 4. Required Local Checks Before `CANDIDATE_READY`\n"
                "- `python harness/scripts/arch_check.py --root .`\n"
            ),
        ),
        encoding="utf-8",
    )
    proc = run_managed_cmd(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "brief_gate.py"),
            "--packet",
            str(pkt),
            "--repo-root",
            str(tmp_path),
            "--json",
        ],
        timeout_sec=30.0,
    )
    assert proc.returncode == 0, proc.stderr
    data = json.loads(proc.stdout)
    assert data["status"] == "VALID"
    assert data["eligible_peer_models"] == ["gemini-4-hydrogen-high"]


def test_p2_004_glob_dot_env_and_case_insensitive_overlap_block(tmp_path: Path) -> None:
    """P2-004: Reject globs, //, internal '.', .env secrets, and case-variant overlaps."""
    base_sha = _init_git_repo(tmp_path)

    # 1. Glob in owned_paths
    p_glob = tmp_path / "p_glob.md"
    p_glob.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/app/*.py` (modify)"]),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_glob, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # 2. Internal '.' or '//'
    p_dot = tmp_path / "p_dot.md"
    p_dot.write_text(
        _render_packet(base_sha, owned_lines=["  - `backend/./app//domain.py` (modify)"]),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_dot, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # 3. Forbidden .env in owned_paths (while .env.example is allowed if valid)
    p_env = tmp_path / "p_env.md"
    p_env.write_text(
        _render_packet(base_sha, owned_lines=["  - `.env.local` (new)"]),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_env, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # 4. Case-insensitive overlap (Backend/App/Domain.py vs backend/**)
    p_case = tmp_path / "p_case.md"
    p_case.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `Backend/App/Domain.py` (modify)"],
            denied_lines=["  - `backend/**`", "  - `../lightweight-charts/**`"],
        ),
        encoding="utf-8",
    )
    res_case = brief_gate.validate_brief(p_case, repo_root=tmp_path)
    assert res_case["status"] == "BLOCKED_BRIEF"
    assert any("overlap" in err.lower() for err in res_case["errors"])


def test_p2_007_strips_html_comments_and_rejects_template_placeholders(tmp_path: Path) -> None:
    """P2-007: HTML-commented contracts cannot satisfy Layer 2; template placeholders fail."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={"backend/app/ws_broadcaster.py": "def run():\n    pass\n"},
    )
    commented_contract = (
        "\n<!--\n### Atomicity / Rollback / Concurrency Contract\n"
        "Locking inside comment must be ignored.\n-->\n"
    )
    p_comment = tmp_path / "p_comment.md"
    p_comment.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `backend/app/ws_broadcaster.py` (modify)"],
            extra_sections=commented_contract,
        ),
        encoding="utf-8",
    )
    res_comment = brief_gate.validate_brief(p_comment, repo_root=tmp_path)
    assert res_comment["status"] == "NEEDS_REPLAN"

    # Sensitivity placeholder must fail even when other headers are valid
    p_placeholder = tmp_path / "p_placeholder.md"
    p_placeholder.write_text(
        _render_packet(
            base_sha,
            sensitivity_line=(
                '- "When <scenario>, if <specific defect>, '
                'test fails at <assertion>, because contract requires <expected>."'
            ),
        ),
        encoding="utf-8",
    )
    res_ph = brief_gate.validate_brief(p_placeholder, repo_root=tmp_path)
    assert res_ph["status"] == "NEEDS_REPLAN"

    # Unedited task-packet-template.md must never validate as VALID
    tpl = REPO_ROOT / ".agents" / "skills" / "slp-orchestrator" / "references"
    tpl_file = tpl / "task-packet-template.md"
    res_tpl = brief_gate.validate_brief(tpl_file, repo_root=tmp_path)
    assert res_tpl["status"] != "VALID"


def test_p1_003_zero_depth_globstar_and_nested_headings_and_policy_union(tmp_path: Path) -> None:
    """Zero-depth **/ globstars overlap, nested headings stay intact, policy keeps defaults."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "secret.py": "S = 1\n",
            "backend/cfg.py": "C = 1\n",
            "backend/app/security.py": "SEC = 1\n",
            "backend_extra/x.py": "X = 1\n",
        },
    )

    # Zero-depth **/ globstars: **/secret.py vs secret.py and backend/**/cfg.py vs backend/cfg.py
    p_glob1 = tmp_path / "p_glob1.md"
    p_glob1.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `secret.py` (modify)"],
            denied_lines=["  - `**/secret.py`", "  - `../lightweight-charts/**`"],
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_glob1, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    p_glob2 = tmp_path / "p_glob2.md"
    p_glob2.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `backend/cfg.py` (modify)"],
            denied_lines=["  - `backend/**/cfg.py`", "  - `../lightweight-charts/**`"],
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_glob2, repo_root=tmp_path)["status"] == "BLOCKED_BRIEF"

    # backend/** must NOT block backend_extra/x.py
    p_extra = tmp_path / "p_extra.md"
    p_extra.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `backend_extra/x.py` (modify)"],
            denied_lines=["  - `backend/**`", "  - `../lightweight-charts/**`"],
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_extra, repo_root=tmp_path)["status"] == "VALID"

    # Nested heading + numbered bold item must not pop enclosing ### Security heading
    nested_sec = (
        "\n### Security / Read-Only Invariants\n"
        "1. **Boundary**: Loopback bind only.\n"
        "2. **Read-Only**: Enforce SEC-001.\n"
    )
    p_nested = tmp_path / "p_nested.md"
    p_nested.write_text(
        _render_packet(
            base_sha,
            owned_lines=["  - `backend/app/security.py` (modify)"],
            extra_sections=nested_sec,
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_nested, repo_root=tmp_path)["status"] == "VALID"

    # Policy with excluded_model_prefixes=[] still retains DEFAULT_EXCLUDED_MODEL_PREFIXES
    policy = tmp_path / "harness" / "model-policy.json"
    policy.parent.mkdir(parents=True, exist_ok=True)
    policy.write_text(json.dumps({"excluded_model_prefixes": ["custom-banned"]}), encoding="utf-8")
    prefixes, sha, pol_path, err = brief_gate._load_policy(tmp_path, policy)
    assert err is None and sha is not None and pol_path is not None
    assert "gemini-3.8-flash" in prefixes
    assert "custom-banned" in prefixes

    # Template with Layer 1 headers filled but Layer 2 boilerplate left unedited -> NEEDS_REPLAN
    tpl_file = (
        REPO_ROOT / ".agents" / "skills" / "slp-orchestrator" / "references"
        / "task-packet-template.md"
    )
    tpl_text = tpl_file.read_text(encoding="utf-8")
    filled = (
        tpl_text.replace("<TASK_ID>", "T-TPL-01")
        .replace("<ROOT_TASK_ID>", "T-TPL-01")
        .replace("<0..6>", "1")
        .replace("<F01..F08 / R01..R06 / None>", "None")
        .replace("<40-char lowercase git SHA>", base_sha)
        .replace("<Yes | No>", "Yes")
        .replace(
            "<None | persistence, concurrency, websocket, security, auth, session_calendar>",
            "concurrency",
        )
        .replace("<positive float, e.g. 6.00>", "6.00")
        .replace("  - `<path/to/new_file.py>` (new)\n", "")
        .replace("  - `backend/**`\n", "")
        .replace("<path/to/existing_file.py>", "backend/app/domain.py")
    )
    p_tpl_l1 = tmp_path / "p_tpl_l1.md"
    p_tpl_l1.write_text(filled, encoding="utf-8")
    rc_tpl = brief_gate.main(["--packet", str(p_tpl_l1), "--repo-root", str(tmp_path)])
    assert rc_tpl == 1


def test_a4_indented_sub_bullets_strict_risk_tags_and_policy_path(tmp_path: Path) -> None:
    """F1-03/P2-003/F1-02: Indented key:value sub-bullets, strict Risk Tags, policy_path."""
    base_sha = _init_git_repo(tmp_path)

    # Indented key: value child bullets under bulleted risk headers must satisfy Layer 2
    indented_contracts = (
        "\n- **Pre-Fix RED Reproduction**:\n"
        "  - **Command**: `pytest backend/tests/test_bug.py -q`\n"
        "  - **Observed**: Fails on base SHA with AssertionError.\n"
        "- **Atomicity / Rollback / Concurrency Contract**:\n"
        "  - **Locking**: Exclusive file lock + atomic os.replace.\n"
        "### Boundary & Failure Matrix\n"
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
        "| Ledger persistence failure | Fails closed with rc=2 | "
        "None (no partial write) | Keeps prior ledger intact via os.replace | test_ledger_fail |\n"
        "| Concurrent dispatch contention | Serializes under file lock | "
        "Single reservation granted | Rejects stale snapshot cleanly | test_lock_contention |\n"
    )
    p_ind = tmp_path / "p_ind.md"
    p_ind.write_text(
        _render_packet(
            base_sha,
            is_bugfix="Yes",
            risk_tags="persistence, concurrency",
            extra_sections=indented_contracts,
        ),
        encoding="utf-8",
    )
    custom_pol = tmp_path / "custom-policy.json"
    custom_pol.write_text(json.dumps({"excluded_model_prefixes": []}), encoding="utf-8")
    res_ind = brief_gate.validate_brief(p_ind, repo_root=tmp_path, policy_path=custom_pol)
    assert res_ind["status"] == "VALID"
    assert res_ind["policy_path"] == custom_pol.resolve().as_posix()

    # Invalid Risk Tags (slash, typo, none+tag, empty) must BLOCKED_BRIEF (rc=2)
    for bad_tag in ("persistence / concurrency", "unknown_tag", "None, persistence", ""):
        p_bad = tmp_path / "p_bad_tag.md"
        p_bad.write_text(_render_packet(base_sha, risk_tags=bad_tag), encoding="utf-8")
        res_bad = brief_gate.validate_brief(p_bad, repo_root=tmp_path)
        assert res_bad["status"] == "BLOCKED_BRIEF"
        assert brief_gate.main(["--packet", str(p_bad), "--repo-root", str(tmp_path)]) == 2


def test_boundary_failure_matrix_risk_scoping_validation_and_policy_guard(tmp_path: Path) -> None:
    """HG-02: Enforce 5-col Boundary & Failure Matrix on risky packets without over-blocking T0."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "backend/app/storage/ledger.py": "def save():\n    pass\n",
            "backend/app/session_calendar.py": "def rth():\n    pass\n",
        },
    )

    # 1. Pure-domain T0 packet without matrix remains VALID and admits hydrogen-low
    p_t0 = tmp_path / "p_t0.md"
    p_t0.write_text(_render_packet(base_sha), encoding="utf-8")
    res_t0 = brief_gate.validate_brief(p_t0, repo_root=tmp_path)
    assert res_t0["status"] == "VALID"
    assert "gemini-4-hydrogen-low" in res_t0["eligible_peer_models"]

    # 2. Pure-domain bugfix (with Pre-Fix RED) needs no matrix but blocks hydrogen-low
    p_bug_pure = tmp_path / "p_bug_pure.md"
    p_bug_pure.write_text(
        _render_packet(
            base_sha,
            is_bugfix="Yes",
            extra_sections=(
                "\n### Pre-Fix RED Reproduction\n"
                "Run `pytest backend/tests/test_domain.py -q` on base SHA -> AssertionError.\n"
            ),
        ),
        encoding="utf-8",
    )
    res_bug_pure = brief_gate.validate_brief(p_bug_pure, repo_root=tmp_path)
    assert res_bug_pure["status"] == "VALID"
    assert res_bug_pure["eligible_peer_models"] == ["gemini-4-hydrogen-high"]

    # 3. Persistence packet missing Boundary & Failure Matrix -> NEEDS_REPLAN
    p_no_matrix = tmp_path / "p_no_matrix.md"
    p_no_matrix.write_text(
        _render_packet(
            base_sha,
            risk_tags="persistence",
            owned_lines=["  - `backend/app/storage/ledger.py` (modify)"],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Use fsync + os.replace.\n"
            ),
        ),
        encoding="utf-8",
    )
    res_no_matrix = brief_gate.validate_brief(p_no_matrix, repo_root=tmp_path)
    assert res_no_matrix["status"] == "NEEDS_REPLAN"
    assert any("Boundary & Failure Matrix" in e for e in res_no_matrix["errors"])

    # 4. Placeholder / empty / TBD / bare N/A / wrong columns -> NEEDS_REPLAN
    bad_matrices = [
        (
            "### Boundary & Failure Matrix\n"
            "| Input / State Class | Required Observable Outcome | Permitted Side Effects |\n"
            "| :--- | :--- | :--- |\n"
            "| Persistence write | OK | Disk |\n"
        ),
        (
            "### Boundary & Failure Matrix\n"
            "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
            "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
            "| :--- | :--- | :--- | :--- | :--- |\n"
            "| Persistence write | TBD | None | Preserves prior | test_save |\n"
        ),
        (
            "### Boundary & Failure Matrix\n"
            "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
            "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
            "| :--- | :--- | :--- | :--- | :--- |\n"
            "| Persistence write | Atomic save | N/A | Preserves prior | test_save |\n"
        ),
        (
            "### Boundary & Failure Matrix\n"
            "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
            "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
            "| :--- | :--- | :--- | :--- | :--- |\n"
            "| <placeholder> | Atomic save | None | Preserves prior | test_save |\n"
        ),
    ]
    for idx, bad_mat in enumerate(bad_matrices):
        p_bad_mat = tmp_path / f"p_bad_mat_{idx}.md"
        p_bad_mat.write_text(
            _render_packet(
                base_sha,
                risk_tags="persistence",
                owned_lines=["  - `backend/app/storage/ledger.py` (modify)"],
                extra_sections=(
                    "\n### Atomicity / Rollback / Concurrency Contract\n"
                    "Use fsync + os.replace.\n"
                    f"{bad_mat}"
                ),
            ),
            encoding="utf-8",
        )
        assert brief_gate.validate_brief(p_bad_mat, repo_root=tmp_path)["status"] == "NEEDS_REPLAN"

    # 5. Multi-risk (persistence + session_calendar) missing session_calendar coverage -> NEEDS_REPLAN
    p_missing_dim = tmp_path / "p_missing_dim.md"
    p_missing_dim.write_text(
        _render_packet(
            base_sha,
            risk_tags="persistence, session_calendar",
            owned_lines=[
                "  - `backend/app/storage/ledger.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Use fsync + os.replace.\n"
                "### Session Calendar Contract\n"
                "Use America/New_York 18:00 Globex boundary (R05).\n"
                "### Boundary & Failure Matrix\n"
                "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                "| :--- | :--- | :--- | :--- | :--- |\n"
                "| Corrupt ledger write | Fails closed | None | "
                "Keeps prior ledger intact | test_ledger |\n"
            ),
        ),
        encoding="utf-8",
    )
    res_missing_dim = brief_gate.validate_brief(p_missing_dim, repo_root=tmp_path)
    assert res_missing_dim["status"] == "NEEDS_REPLAN"
    assert any("touches_session_calendar" in e for e in res_missing_dim["errors"])

    # 6. Justified NOT_APPLICABLE: <reason> for touches_session_calendar passes VALID
    p_na_dim = tmp_path / "p_na_dim.md"
    p_na_dim.write_text(
        _render_packet(
            base_sha,
            risk_tags="persistence, session_calendar",
            owned_lines=[
                "  - `backend/app/storage/ledger.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Use fsync + os.replace.\n"
                "### Session Calendar Contract\n"
                "Use America/New_York 18:00 Globex boundary (R05).\n"
                "### Boundary & Failure Matrix\n"
                "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                "| :--- | :--- | :--- | :--- | :--- |\n"
                "| Corrupt ledger write | Fails closed | None | "
                "Keeps prior ledger intact | test_ledger |\n"
                "| session_calendar (NOT_APPLICABLE: metadata rename only) | "
                "No behavioral change | None | No boundary change | test_metadata |\n"
            ),
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_na_dim, repo_root=tmp_path)["status"] == "VALID"

    # 7. Session Constraint 3: Neon never enters eligible_peer_models even with enable_escalated_peer
    v3_pol = tmp_path / "policy_v3.json"
    v3_pol.write_text(
        json.dumps(
            {
                "schema_version": "3.0.0",
                "excluded_model_prefixes": ["gemini-3.8-flash"],
                "enable_escalated_peer": True,
                "escalation_only_peer_models": ["gemini-4-neon-medium"],
            }
        ),
        encoding="utf-8",
    )
    res_v3 = brief_gate.validate_brief(p_t0, repo_root=tmp_path, policy_path=v3_pol)
    assert res_v3["status"] == "VALID"
    assert "gemini-4-neon-medium" not in res_v3["eligible_peer_models"]
    assert set(res_v3["eligible_peer_models"]) == {
        "gemini-4-hydrogen-high",
        "gemini-4-hydrogen-low",
    }

    # 8. Malformed escalation_only_peer_models in policy fails closed (BLOCKED_BRIEF)
    bad_pol = tmp_path / "policy_bad_esc.json"
    bad_pol.write_text(
        json.dumps(
            {
                "schema_version": "3.0.0",
                "excluded_model_prefixes": ["gemini-3.8-flash"],
                "escalation_only_peer_models": "gemini-4-neon-medium",
            }
        ),
        encoding="utf-8",
    )
    res_bad_pol = brief_gate.validate_brief(p_t0, repo_root=tmp_path, policy_path=bad_pol)
    assert res_bad_pol["status"] == "BLOCKED_BRIEF"


def test_g4_fix_not_applicable_rejects_punctuation_and_placeholders(tmp_path: Path) -> None:
    """P1-006: Boundary & Failure Matrix rejects punctuation-only/placeholder NOT_APPLICABLE reasons."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={"backend/app/ws_hub.py": "def ping() -> int:\n    return 1\n"},
    )
    bad_reasons = ["---", "...", "TBD", "TODO", "???", "N/A", "<reason>"]
    for idx, bad_reason in enumerate(bad_reasons):
        # 1. Rejected as a note line below the 5-column table
        p_note = tmp_path / f"p_na_note_{idx}.md"
        p_note.write_text(
            _render_packet(
                base_sha,
                risk_tags="concurrency",
                owned_lines=["  - `backend/app/ws_hub.py` (modify)"],
                extra_sections=(
                    "\n### Atomicity / Rollback / Concurrency Contract\n"
                    "Single-writer lock protects state.\n"
                    "### Boundary & Failure Matrix\n"
                    "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                    "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                    "| :--- | :--- | :--- | :--- | :--- |\n"
                    "| Generic check | Returns OK | None | Preserves state | test_basic |\n"
                    f"Concurrency NOT_APPLICABLE: {bad_reason}\n"
                ),
            ),
            encoding="utf-8",
        )
        res_note = brief_gate.validate_brief(p_note, repo_root=tmp_path)
        assert res_note["status"] == "NEEDS_REPLAN", (
            f"Expected NEEDS_REPLAN for note reason {bad_reason!r}, got {res_note}"
        )
        assert res_note["errors"]

        # 2. Rejected inside a table cell
        p_cell = tmp_path / f"p_na_cell_{idx}.md"
        p_cell.write_text(
            _render_packet(
                base_sha,
                risk_tags="concurrency",
                owned_lines=["  - `backend/app/ws_hub.py` (modify)"],
                extra_sections=(
                    "\n### Atomicity / Rollback / Concurrency Contract\n"
                    "Single-writer lock protects state.\n"
                    "### Boundary & Failure Matrix\n"
                    "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                    "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                    "| :--- | :--- | :--- | :--- | :--- |\n"
                    f"| Concurrency (NOT_APPLICABLE: {bad_reason}) | No async state | None | "
                    "No lock needed | test_basic |\n"
                ),
            ),
            encoding="utf-8",
        )
        res_cell = brief_gate.validate_brief(p_cell, repo_root=tmp_path)
        assert res_cell["status"] == "NEEDS_REPLAN", (
            f"Expected NEEDS_REPLAN for cell reason {bad_reason!r}, got {res_cell}"
        )
        assert res_cell["errors"]

    # Substantive alphanumeric justification passes VALID
    p_good = tmp_path / "p_na_good.md"
    p_good.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency",
            owned_lines=["  - `backend/app/ws_hub.py` (modify)"],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Boundary & Failure Matrix\n"
                "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
                "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
                "| :--- | :--- | :--- | :--- | :--- |\n"
                "| Generic check | Returns OK | None | Preserves state | test_basic |\n"
                "Concurrency NOT_APPLICABLE: Pure synchronous helper without shared mutable state.\n"
            ),
        ),
        encoding="utf-8",
    )
    assert brief_gate.validate_brief(p_good, repo_root=tmp_path)["status"] == "VALID"


def test_g4_fix2_not_applicable_note_checked_even_when_row_covered(tmp_path: Path) -> None:
    """P1-004: Valid risk row in matrix must NOT mask malformed NOT_APPLICABLE notes."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={"backend/app/ws_hub.py": "def ping() -> int:\n    return 1\n"},
    )
    risk_flags = {
        "touches_persistence": False,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": False,
    }
    header = (
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
        "| Concurrency: duplicate WS frame | Deduplicate cleanly | None | Preserves state | test_ws |\n"
    )
    for bad_note in (
        "Concurrency NOT_APPLICABLE: ---",
        "Concurrency NOT_APPLICABLE: TBD",
        "Concurrency NOT_APPLICABLE: ",
        "Concurrency NOT_APPLICABLE",
    ):
        errors = brief_gate._validate_boundary_failure_matrix(f"{header}{bad_note}\n", risk_flags)
        assert errors, f"Expected error for malformed note {bad_note!r} despite row_covered=True"

    p_bad = tmp_path / "p_na_masked.md"
    p_bad.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency",
            owned_lines=["  - `backend/app/ws_hub.py` (modify)"],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Boundary & Failure Matrix\n"
                f"{header}"
                "Concurrency NOT_APPLICABLE: ---\n"
            ),
        ),
        encoding="utf-8",
    )
    res_bad = brief_gate.validate_brief(p_bad, repo_root=tmp_path)
    assert res_bad["status"] == "NEEDS_REPLAN"
    assert res_bad["errors"]

    ok_errors = brief_gate._validate_boundary_failure_matrix(
        f"{header}Concurrency NOT_APPLICABLE: No async cancellation path in helper.\n",
        risk_flags,
    )
    assert ok_errors == []


def test_g4_fix3_multi_directive_not_applicable_no_reason_borrowing(tmp_path: Path) -> None:
    """P1-002 & P2-002: Earlier NOT_APPLICABLE directive must not borrow a later directive's reason."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "backend/app/ws_hub.py": "def ping() -> int:\n    return 1\n",
            "backend/app/session_calendar.py": "def cal() -> int:\n    return 1\n",
        },
    )
    concurrency_only_flags = {
        "touches_persistence": False,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": False,
    }
    both_flags = {
        "touches_persistence": False,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": True,
    }
    header = (
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
    )
    concurrency_row = (
        "| Concurrency: duplicate WS frame | Deduplicate cleanly | None | "
        "Preserves state | test_ws |\n"
    )
    generic_row = "| Generic check | Returns OK | None | Preserves state | test_basic |\n"

    # Case 1 (P1-002): punctuation-only first directive before a valid second directive (even with valid row)
    p1_note = "Concurrency NOT_APPLICABLE: ---; NOT_APPLICABLE: No cancellation path."
    p1_errors = brief_gate._validate_boundary_failure_matrix(
        f"{header}{concurrency_row}{p1_note}\n",
        concurrency_only_flags,
    )
    assert p1_errors, f"Expected rejection for multi-directive punctuation note {p1_note!r}"

    p_p1 = tmp_path / "p_g4_fix3_p1.md"
    p_p1.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency",
            owned_lines=["  - `backend/app/ws_hub.py` (modify)"],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Boundary & Failure Matrix\n"
                f"{header}{concurrency_row}{p1_note}\n"
            ),
        ),
        encoding="utf-8",
    )
    res_p1 = brief_gate.validate_brief(p_p1, repo_root=tmp_path)
    assert res_p1["status"] == "NEEDS_REPLAN"
    assert res_p1["errors"]

    # Case 2 (P2-002): empty first directive followed by '; Calendar NOT_APPLICABLE: <valid reason>'
    p2_note = "Concurrency NOT_APPLICABLE: ; Calendar NOT_APPLICABLE: No time buckets are used."
    p2_errors = brief_gate._validate_boundary_failure_matrix(
        f"{header}{generic_row}{p2_note}\n",
        both_flags,
    )
    assert p2_errors, f"Expected rejection for empty first directive in {p2_note!r}"
    assert not brief_gate._is_valid_not_applicable_text(p2_note)

    p_p2 = tmp_path / "p_g4_fix3_p2.md"
    p_p2.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency, session_calendar",
            owned_lines=[
                "  - `backend/app/ws_hub.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Session Calendar Contract\n"
                "Use America/New_York 18:00 Globex boundary (R05).\n"
                "### Boundary & Failure Matrix\n"
                f"{header}{generic_row}{p2_note}\n"
            ),
        ),
        encoding="utf-8",
    )
    res_p2 = brief_gate.validate_brief(p_p2, repo_root=tmp_path)
    assert res_p2["status"] == "NEEDS_REPLAN"
    assert res_p2["errors"]

    # Case 3: Multi-directive inside a table cell also rejects empty/punctuation first reason
    cell_bad = (
        "| Concurrency (NOT_APPLICABLE: ---); Calendar (NOT_APPLICABLE: No time buckets are used.) "
        "| Returns OK | None | Preserves state | test_basic |\n"
    )
    assert brief_gate._validate_boundary_failure_matrix(f"{header}{cell_bad}", both_flags)

    # Case 4: Valid multi-directive note where EVERY directive carries its own substantive reason passes
    valid_note = (
        "Concurrency NOT_APPLICABLE: Pure sync helper without shared state; "
        "Calendar NOT_APPLICABLE: No time buckets are used."
    )
    assert brief_gate._validate_boundary_failure_matrix(
        f"{header}{generic_row}{valid_note}\n",
        both_flags,
    ) == []


def test_g4_fix4_multi_directive_markdown_dimension_label_no_reason_borrowing(
    tmp_path: Path,
) -> None:
    """P1-001 & P2-003: Markdown-wrapped trailing dimension labels must not mask empty/punctuation reasons."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "backend/app/ws_hub.py": "def ping() -> int:\n    return 1\n",
            "backend/app/session_calendar.py": "def cal() -> int:\n    return 1\n",
        },
    )
    both_flags = {
        "touches_persistence": False,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": True,
    }
    header = (
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
    )
    generic_row = "| Generic check | Returns OK | None | Preserves state | test_basic |\n"

    bold_note = "Concurrency NOT_APPLICABLE: ---; **Calendar** NOT_APPLICABLE: No time buckets are used."
    assert brief_gate._extract_not_applicable_reasons(bold_note) == [
        "---",
        "No time buckets are used.",
    ]
    bold_errors = brief_gate._validate_boundary_failure_matrix(
        f"{header}{generic_row}{bold_note}\n",
        both_flags,
    )
    assert bold_errors, f"Expected rejection for Markdown bold dimension note {bold_note!r}"
    assert any("NOT_APPLICABLE" in err for err in bold_errors)

    for variant_note in (
        "Concurrency NOT_APPLICABLE: ---; _Calendar_ NOT_APPLICABLE: No time buckets are used.",
        "Concurrency NOT_APPLICABLE: ---; __Calendar__ NOT_APPLICABLE: No time buckets are used.",
        "Concurrency NOT_APPLICABLE: ---; `Calendar` NOT_APPLICABLE: No time buckets are used.",
        "Concurrency NOT_APPLICABLE: ---; ~~Calendar~~ NOT_APPLICABLE: No time buckets are used.",
        "Concurrency NOT_APPLICABLE: ; **Calendar** NOT_APPLICABLE: No time buckets are used.",
    ):
        errs = brief_gate._validate_boundary_failure_matrix(
            f"{header}{generic_row}{variant_note}\n",
            both_flags,
        )
        assert errs, f"Expected rejection for Markdown variant note {variant_note!r}"
        assert any("NOT_APPLICABLE" in err for err in errs)

    p_bold = tmp_path / "p_g4_fix4_bold.md"
    p_bold.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency, session_calendar",
            owned_lines=[
                "  - `backend/app/ws_hub.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Session Calendar Contract\n"
                "Use America/New_York 18:00 Globex boundary (R05).\n"
                "### Boundary & Failure Matrix\n"
                f"{header}{generic_row}{bold_note}\n"
            ),
        ),
        encoding="utf-8",
    )
    res_bold = brief_gate.validate_brief(p_bold, repo_root=tmp_path)
    assert res_bold["status"] == "NEEDS_REPLAN"
    assert any("NOT_APPLICABLE" in err for err in res_bold["errors"])

    cell_bold = (
        "| Concurrency NOT_APPLICABLE: ---; **Calendar** NOT_APPLICABLE: No time buckets are used. "
        "| Returns OK | None | Preserves state | test_basic |\n"
    )
    cell_errs = brief_gate._validate_boundary_failure_matrix(f"{header}{cell_bold}", both_flags)
    assert cell_errs
    assert any("NOT_APPLICABLE" in err for err in cell_errs)

    valid_bold_note = (
        "Concurrency NOT_APPLICABLE: Pure **sync** helper without shared state; "
        "**Calendar** NOT_APPLICABLE: No time buckets are used."
    )
    assert brief_gate._extract_not_applicable_reasons(valid_bold_note) == [
        "Pure **sync** helper without shared state",
        "No time buckets are used.",
    ]
    assert (
        brief_gate._validate_boundary_failure_matrix(
            f"{header}{generic_row}{valid_bold_note}\n",
            both_flags,
        )
        == []
    )


def test_g4_fix5_linear_markdown_label_strip_no_redos(tmp_path: Path) -> None:
    """P1-001 & P2-001: Linear label stripping handles compound Markdown labels without ReDoS."""
    base_sha = _init_git_repo(
        tmp_path,
        extra_files={
            "backend/app/ws_hub.py": "def ping() -> int:\n    return 1\n",
            "backend/app/session_calendar.py": "def cal() -> int:\n    return 1\n",
        },
    )
    both_flags = {
        "touches_persistence": False,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": True,
    }
    all_flags = {
        "touches_persistence": True,
        "touches_concurrency_or_ws": True,
        "touches_session_calendar": True,
    }
    header = (
        "| Input / State Class | Required Observable Outcome | Permitted Side Effects | "
        "Rollback / Failure Behavior | Acceptance Oracle / Test Ref |\n"
        "| :--- | :--- | :--- | :--- | :--- |\n"
    )
    generic_row = "| Generic check | Returns OK | None | Preserves state | test_basic |\n"

    # 1. P1-001: Compound Markdown label **Session**-**Calendar** must not leak '**Session**-'
    compound_note = (
        "Concurrency NOT_APPLICABLE: ---; "
        "**Session**-**Calendar** NOT_APPLICABLE: No time buckets."
    )
    errors = brief_gate._validate_boundary_failure_matrix(
        f"{header}{generic_row}{compound_note}\n",
        both_flags,
    )
    assert errors, f"Expected rejection for compound Markdown label note {compound_note!r}"
    assert any("NOT_APPLICABLE" in err for err in errors)
    assert brief_gate._extract_not_applicable_reasons(compound_note) == [
        "---",
        "No time buckets.",
    ]

    for bad_variant in (
        "Concurrency NOT_APPLICABLE: ---; **Persistence** / **Concurrency** NOT_APPLICABLE: No state.",
        "Concurrency NOT_APPLICABLE: ---; _Session_-_Calendar_ NOT_APPLICABLE: No time buckets.",
        "Concurrency NOT_APPLICABLE: ---; __Session_Calendar__ NOT_APPLICABLE: No time buckets.",
        "Concurrency NOT_APPLICABLE: ---; **Storage** & **DB** NOT_APPLICABLE: No disk.",
    ):
        variant_errs = brief_gate._validate_boundary_failure_matrix(
            f"{header}{generic_row}{bad_variant}\n",
            all_flags,
        )
        assert variant_errs, f"Expected rejection for {bad_variant!r}"
        assert any("NOT_APPLICABLE" in err for err in variant_errs)

    p_compound = tmp_path / "p_g4_fix5_compound.md"
    p_compound.write_text(
        _render_packet(
            base_sha,
            risk_tags="concurrency, session_calendar",
            owned_lines=[
                "  - `backend/app/ws_hub.py` (modify)",
                "  - `backend/app/session_calendar.py` (modify)",
            ],
            extra_sections=(
                "\n### Atomicity / Rollback / Concurrency Contract\n"
                "Single-writer lock protects state.\n"
                "### Session Calendar Contract\n"
                "Use America/New_York 18:00 Globex boundary (R05).\n"
                "### Boundary & Failure Matrix\n"
                f"{header}{generic_row}{compound_note}\n"
            ),
        ),
        encoding="utf-8",
    )
    res_compound = brief_gate.validate_brief(p_compound, repo_root=tmp_path)
    assert res_compound["status"] == "NEEDS_REPLAN"
    assert any("NOT_APPLICABLE" in err for err in res_compound["errors"])

    # 2. Valid _Calendar_ / __Calendar__ labels pass cleanly (including note_covered matching)
    for italic_label in ("_Calendar_", "__Calendar__"):
        valid_note = (
            "Concurrency NOT_APPLICABLE: Pure sync helper without shared state; "
            f"{italic_label} NOT_APPLICABLE: No date bucketing needed."
        )
        assert (
            brief_gate._validate_boundary_failure_matrix(
                f"{header}{generic_row}{valid_note}\n",
                both_flags,
            )
            == []
        )
        p_valid = tmp_path / f"p_g4_fix5_{italic_label.strip('_').lower()}_{len(italic_label)}.md"
        p_valid.write_text(
            _render_packet(
                base_sha,
                risk_tags="concurrency, session_calendar",
                owned_lines=[
                    "  - `backend/app/ws_hub.py` (modify)",
                    "  - `backend/app/session_calendar.py` (modify)",
                ],
                extra_sections=(
                    "\n### Atomicity / Rollback / Concurrency Contract\n"
                    "Single-writer lock protects state.\n"
                    "### Session Calendar Contract\n"
                    "Use America/New_York 18:00 Globex boundary (R05).\n"
                    "### Boundary & Failure Matrix\n"
                    f"{header}{generic_row}{valid_note}\n"
                ),
            ),
            encoding="utf-8",
        )
        res_valid = brief_gate.validate_brief(p_valid, repo_root=tmp_path)
        assert res_valid["status"] == "VALID", f"Expected VALID for {italic_label!r}, got {res_valid}"

    # Valid reason ending with a risk keyword before ';' must not be truncated
    lock_note = (
        "Concurrency NOT_APPLICABLE: No shared lock; "
        "**Calendar** NOT_APPLICABLE: No date bucketing needed."
    )
    assert brief_gate._extract_not_applicable_reasons(lock_note) == [
        "No shared lock",
        "No date bucketing needed.",
    ]
    assert (
        brief_gate._validate_boundary_failure_matrix(
            f"{header}{generic_row}{lock_note}\n",
            both_flags,
        )
        == []
    )

    # 3. P2-001: Linear O(n) execution immune to ReDoS backtracking on 4000+ '*' inputs
    assert not hasattr(brief_gate, "MATRIX_NEXT_DIRECTIVE_PREFIX_RE")
    for adversarial in (
        "Concurrency NOT_APPLICABLE: " + "*" * 4000 + "!; NOT_APPLICABLE: valid reason.",
        "Concurrency NOT_APPLICABLE: " + "*" * 10000 + " **Calendar** NOT_APPLICABLE: valid reason.",
        "Concurrency NOT_APPLICABLE: " + "_*" * 5000 + "!; **Session**-**Calendar** NOT_APPLICABLE: valid reason.",
    ):
        t0 = time.perf_counter()
        extracted = brief_gate._extract_not_applicable_reasons(adversarial)
        elapsed = time.perf_counter() - t0
        assert elapsed < 0.5, f"Linear strip took {elapsed:.3f}s (>= 0.5s)"
        assert not brief_gate._is_valid_not_applicable_text(adversarial)
        assert len(extracted) == 2





