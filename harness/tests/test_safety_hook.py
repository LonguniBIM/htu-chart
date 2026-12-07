"""End-to-end stdin/stdout tests for Antigravity PreToolUse safety_hook.py."""

from __future__ import annotations

import concurrent.futures
import json
import shutil
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from harness.scripts import brief_gate, task_runner
from harness.scripts.schema_utils import run_managed_cmd

REPO_ROOT = Path(__file__).resolve().parents[2]
HOOK_SCRIPT = REPO_ROOT / "harness" / "scripts" / "safety_hook.py"


def _invoke_hook_with_script(
    script: Path,
    name: str,
    args: dict[str, object],
    cwd: str | None = None,
) -> dict[str, str]:
    payload: dict[str, object] = {
        "hookEventName": "PreToolUse",
        "toolCall": {
            "id": "call_1",
            "name": name,
            "args": args,
        },
    }
    if cwd is not None:
        payload["cwd"] = cwd
    proc = subprocess.run(
        [sys.executable, str(script)],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(proc.stdout.strip())


def _invoke_hook(path: str, content: str = "", cwd: str | None = None) -> dict[str, str]:
    return _invoke_hook_with_script(
        HOOK_SCRIPT,
        "write_file",
        {"Path": path, "Content": content},
        cwd=cwd,
    )


def _invoke_hook_call(
    name: str,
    args: dict[str, object],
    cwd: str | None = None,
) -> dict[str, str]:
    return _invoke_hook_with_script(HOOK_SCRIPT, name, args, cwd=cwd)


def test_hook_asks_before_modifying_lightweight_charts_or_env(tmp_path: Path) -> None:
    coord_cwd = str(tmp_path / "topstep-chart-app")
    lwc_file = str(tmp_path / "lightweight-charts" / "src" / "index.ts")
    env_file = str(tmp_path / "topstep-chart-app" / ".env")
    prod_env_file = str(tmp_path / "topstep-chart-app" / ".env.production")
    example_env_file = str(tmp_path / "topstep-chart-app" / ".env.example")

    assert _invoke_hook(lwc_file, "x", cwd=coord_cwd)["decision"] == "ask"
    assert _invoke_hook(env_file, "TOPSTEPX_API_KEY=x", cwd=coord_cwd)["decision"] == "ask"
    assert _invoke_hook(prod_env_file, "X=1", cwd=coord_cwd)["decision"] == "ask"
    assert _invoke_hook(example_env_file, "X=placeholder", cwd=coord_cwd)["decision"] == "allow"


def test_hook_denies_prop_firm_order_endpoints_in_app_code(tmp_path: Path) -> None:
    coord_cwd = str(tmp_path / "topstep-chart-app")
    res_be = _invoke_hook(
        str(tmp_path / "topstep-chart-app" / "backend" / "app" / "topstep" / "client.py"),
        'await client.post("/api/Order/place")',
        cwd=coord_cwd,
    )
    assert res_be["decision"] == "deny"

    res_fe = _invoke_hook(
        str(tmp_path / "topstep-chart-app" / "frontend" / "src" / "ws.ts"),
        'const url = "wss://rtc.topstepx.com/hubs/user";',
        cwd=coord_cwd,
    )
    assert res_fe["decision"] == "deny"


def test_hook_allows_safe_app_code(tmp_path: Path) -> None:
    peer_cwd = str(tmp_path / "worktrees" / "run1" / "swarm-peer-safe")
    res = _invoke_hook(
        str(Path(peer_cwd) / "backend" / "app" / "engine" / "instruments.py"),
        "MES_TICK_SIZE = 1.25\n",
        cwd=peer_cwd,
    )
    assert res["decision"] == "allow"


def test_hook_denies_nc08_relative_and_swarm_worktree_readonly_bypasses(tmp_path: Path) -> None:
    """Contract: Prop Firm Read-Only protection covers relative and swarm-worktree paths.

    Defect caught: NC-08 path-normalization bypass returning 'allow' on relative or worktree paths.
    """
    coord_cwd = str(tmp_path / "topstep-chart-app")
    peer_cwd = str(tmp_path / "worktrees" / "abc123" / "swarm-peer-r3")

    res_rel = _invoke_hook_call(
        "write_file",
        {
            "Path": "backend/app/api/routes_orders.py",
            "Content": 'await client.post("/api/Order/place")',
        },
        cwd=coord_cwd,
    )
    assert res_rel["decision"] == "deny"

    res_wt = _invoke_hook_call(
        "write_file",
        {
            "Path": str(Path(peer_cwd) / "backend" / "app" / "topstep" / "client.py"),
            "Content": 'URL = "/api/Order/place"',
        },
        cwd=peer_cwd,
    )
    assert res_wt["decision"] == "deny"

    res_fe_rel = _invoke_hook_call(
        "edit_file",
        {
            "Path": "frontend/src/ws.ts",
            "Replacement": "export function submit() { return cancelOrder(); }",
        },
        cwd=coord_cwd,
    )
    assert res_fe_rel["decision"] == "deny"

    res_mjs_rel = _invoke_hook_call(
        "write_file",
        {"Path": "server.mjs", "Content": 'const hub = "/hubs/user";'},
        cwd=coord_cwd,
    )
    assert res_mjs_rel["decision"] == "deny"

    res_safe_rel = _invoke_hook_call(
        "write_file",
        {
            "Path": "backend/app/engine/calc.py",
            "Content": "def tick() -> float:\n    return 0.25\n",
        },
        cwd=peer_cwd,
    )
    assert res_safe_rel["decision"] == "allow"


def test_hook_denies_readonly_inside_frozen_harness_runs_checkout(tmp_path: Path) -> None:
    """Contract: Frozen checkout nested under harness/runs/ still enforces SEC-001 on app code.

    Defect caught: G3-001 ancestor '/harness/runs/' short-circuit returning 'allow' on frozen tree.
    """
    frozen_root = tmp_path / "harness" / "runs" / "attempt-1" / "frozen" / "topstep-chart-app"
    copied_hook = frozen_root / "harness" / "scripts" / "safety_hook.py"
    copied_hook.parent.mkdir(parents=True, exist_ok=True)
    copied_hook.write_text(HOOK_SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")

    res = _invoke_hook_with_script(
        copied_hook,
        "write_file",
        {
            "Path": "backend/app/api/routes_orders.py",
            "Content": 'await client.post("/api/Order/place")',
        },
        cwd=str(frozen_root),
    )
    assert res["decision"] == "deny"


def test_hook_omitted_or_relative_cwd_in_peer_worktree_enforces_peer_deny(tmp_path: Path) -> None:
    """Contract: Omitted or relative cwd inside a Peer worktree still sets is_peer=True.

    Defect caught: P1-005 raw cwd_str check missing peer worktree status when cwd is omitted/'.'.
    """
    peer_root = tmp_path / "worktrees" / "run1" / "swarm-peer-x"
    copied_hook = peer_root / "harness" / "scripts" / "safety_hook.py"
    copied_hook.parent.mkdir(parents=True, exist_ok=True)
    copied_hook.write_text(HOOK_SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")

    for cwd_arg in (None, "."):
        res = _invoke_hook_with_script(
            copied_hook,
            "write_file",
            {"Path": "../lightweight-charts/src/index.ts", "Content": "x"},
            cwd=cwd_arg,
        )
        assert res["decision"] == "deny"


def test_hook_protects_peer_worktree_boundaries_and_model_policy(tmp_path: Path) -> None:
    """Contract: Peer worktrees cannot edit protected harness/fork/env files or corrupt policy.

    Defect caught: Peer writing hooks.json, harness/runs, .env, fork, or invalid model-policy.
    """
    peer_cwd = str(tmp_path / "worktrees" / "5e658d7c" / "swarm-peer-r3")
    coord_root = tmp_path / "topstep-chart-app"
    coord_cwd = str(coord_root)

    for protected_rel in (
        "../lightweight-charts/src/index.ts",
        ".env",
        ".agents/hooks.json",
        "harness/runs/R3/packet.md",
    ):
        res = _invoke_hook_call(
            "write_file",
            {"Path": protected_rel, "Content": "x"},
            cwd=peer_cwd,
        )
        assert res["decision"] == "deny", f"Expected deny for peer write to {protected_rel}"

    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": ".agents/hooks.json", "Content": "{}"},
            cwd=coord_cwd,
        )["decision"]
        == "ask"
    )
    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": "harness/runs/R3/packet.md", "Content": "# Packet"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )

    valid_policy = {
        "schema_version": "2.0.0",
        "excluded_model_prefixes": [
            "gemini-3.8-flash",
            "gemini-4-argon",
            "gemini-pro-orchestrator-argon",
            "gemini-3.7-flash",
            "gemini-2.5-pro",
        ],
        "roles": {
            "peer_default": {"selected_model": "gemini-4-hydrogen-high"},
            "peer_low_risk": {"selected_model": "gemini-4-hydrogen-low"},
        },
    }
    policy_path = coord_root / "harness" / "model-policy.json"
    policy_path.parent.mkdir(parents=True, exist_ok=True)
    policy_path.write_text(json.dumps(valid_policy, indent=2) + "\n", encoding="utf-8")

    bad_policy = json.dumps(
        {
            "schema_version": "2.0.0",
            "excluded_model_prefixes": ["gemini-3.8-flash"],
            "roles": {"peer_default": {"selected_model": "gemini-3.8-flash-high"}},
        }
    )
    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": "harness/model-policy.json", "Content": bad_policy},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": "harness/model-policy.json", "Content": "{not-json"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    # P1-002: Append=True, single-block replace, AllowMultiple=True, and missing target
    assert (
        _invoke_hook_call(
            "write_file",
            {
                "Path": "harness/model-policy.json",
                "Content": json.dumps(valid_policy),
                "Append": True,
            },
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "replace_file_content",
            {
                "TargetFile": "harness/model-policy.json",
                "TargetContent": '"gemini-4-hydrogen-high"',
                "ReplacementContent": '"gemini-3.8-flash-high"',
            },
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "multi_replace_file_content",
            {
                "TargetFile": "harness/model-policy.json",
                "ReplacementChunks": [
                    {
                        "TargetContent": "gemini-4-hydrogen",
                        "ReplacementContent": "gemini-4-argon",
                        "AllowMultiple": True,
                    }
                ],
            },
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "replace_file_content",
            {
                "TargetFile": "harness/model-policy.json",
                "TargetContent": '"nonexistent-target"',
                "ReplacementContent": '"gemini-4-hydrogen-high"',
            },
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )


def test_hook_guards_swarm_and_invoke_subagent_model_and_peer_dispatch(tmp_path: Path) -> None:
    """Contract: Excluded models, missing swarm model, and peer-coder subagent dispatch are denied.

    Defect caught: Spawning Peer with excluded/missing/display-name model or legacy flash tier.
    """
    coord_cwd = str(tmp_path / "topstep-chart-app")
    peer_cwd = str(tmp_path / "worktrees" / "5e658d7c" / "swarm-peer-r3")

    for bad_model in (
        "gemini-3.8-flash-high",
        "gemini-4-argon-medium",
        "Gemini 4 Argon Medium",
        "Gemini 3.8 Flash (High)",
        "Orchestrator (Argon)",
    ):
        assert (
            _invoke_hook_call(
                "swarm",
                {
                    "action": "add",
                    "name": "peer-1",
                    "model": bad_model,
                    "workspace": "share",
                },
                cwd=coord_cwd,
            )["decision"]
            == "deny"
        )

    assert (
        _invoke_hook_call(
            "swarm",
            {"action": "add", "name": "peer-1", "workspace": "share"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-1",
                "model": "gemini-4-hydrogen-high",
                "workspace": "share",
            },
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "helper",
                "model": "gemini-4-hydrogen-high",
                "workspace": "share",
            },
            cwd=peer_cwd,
        )["decision"]
        == "deny"
    )

    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "peer-coder", "Model": "gemini-4-hydrogen-high"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "general", "Role": "Peer coder", "Model": "gemini-4-hydrogen-high"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "general", "Model": "flash"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "research", "Model": "Gemini 4 Argon Medium"},
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )
    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "browser", "Model": "flash"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )
    assert (
        _invoke_hook_call(
            "invoke_subagent",
            {"TypeName": "browser", "Model": "flash"},
            cwd=peer_cwd,
        )["decision"]
        == "deny"
    )


def test_hook_guards_run_command_without_blocking_search_or_tests(tmp_path: Path) -> None:
    """Contract: run_command denies order network calls and protected writes, allows safe cmds.

    Defect caught: Over-blocking rg/pytest/git commit/2>&1 or allowing curl/redirection to secrets.
    """
    coord_cwd = str(tmp_path / "topstep-chart-app")

    for safe_cmd in (
        "rg /api/Order backend",
        "pytest harness/tests -q",
        'git commit -m "Deploy .agents/hooks.json (RED -> GREEN)"',
        "git status ../lightweight-charts 2>&1",
    ):
        assert (
            _invoke_hook_call(
                "run_command",
                {"CommandLine": safe_cmd},
                cwd=coord_cwd,
            )["decision"]
            == "allow"
        )

    for bad_cmd in (
        "curl -X POST http://127.0.0.1:8000/api/Order/place",
        "echo '{}' > .agents/hooks.json",
        "echo '{}' > .agents//hooks.json",
        "echo '{}' > harness/model-policy.json",
        "echo x >> .env",
        'git commit -m "ok" && echo bad > .env',
        'git commit -m "ok"\ncurl -X POST http://127.0.0.1:8000/api/Order/place',
        'git commit -m "$(Invoke-RestMethod http://127.0.0.1:8000/api/Order/place)"',
        'git commit -m "ok" > .agents/hooks.json',
        "git -C ../lightweight-charts status",
        "cp .env .env.leak",
        "Tee-Object .agents/hooks.json",
        "Set-Content ../lightweight-charts/src/x.ts bad",
    ):
        assert (
            _invoke_hook_call(
                "run_command",
                {"CommandLine": bad_cmd},
                cwd=coord_cwd,
            )["decision"]
            == "deny"
        )

    peer_cwd = str(tmp_path / "worktrees" / "5e658d7c" / "swarm-peer-r3")
    assert (
        _invoke_hook_call(
            "run_command",
            {"CommandLine": "echo x > harness/runs/R3/packet.md"},
            cwd=peer_cwd,
        )["decision"]
        == "deny"
    )


def test_hook_fails_closed_on_corrupt_disk_policy_and_non_object_payload(
    tmp_path: Path,
) -> None:
    """Contract: Corrupt on-disk model-policy.json and non-dict stdin payloads fail closed.

    Defect caught: Corrupt policy bypassed or AttributeError on JSON array/null stdin payload.
    """
    coord_root = tmp_path / "topstep-chart-app"
    pol = coord_root / "harness" / "model-policy.json"
    pol.parent.mkdir(parents=True, exist_ok=True)
    pol.write_text("{corrupt", encoding="utf-8")

    res_corrupt = _invoke_hook_call(
        "write_file",
        {"Path": "backend/app/engine/calc.py", "Content": "X = 1\n"},
        cwd=str(coord_root),
    )
    assert res_corrupt["decision"] == "deny"

    for raw_stdin in ("[]", "null"):
        proc = subprocess.run(
            [sys.executable, str(HOOK_SCRIPT)],
            input=raw_stdin,
            capture_output=True,
            text=True,
            check=True,
        )
        assert json.loads(proc.stdout.strip())["decision"] == "deny"

    wt_mjs = _invoke_hook_call(
        "write_file",
        {
            "Path": str(tmp_path / "worktrees" / "run9" / "topic" / "server.mjs"),
            "Content": 'const u = "/hubs/user";',
        },
        cwd=str(coord_root),
    )
    assert wt_mjs["decision"] == "deny"


def test_hook_hard_disables_neon_peer_escalation_with_role_separation(tmp_path: Path) -> None:
    """Contract: Neon Peer swarm dispatches are unconditionally denied; CLI/G4/Hydrogen allowed.

    Defect caught: enable_escalated_peer toggle allowing Neon Peer or leaking into CLI/G4 roles.
    """
    coord_root = tmp_path / "topstep-chart-app"
    coord_cwd = str(coord_root)
    pol_path = coord_root / "harness" / "model-policy.json"
    pol_path.parent.mkdir(parents=True, exist_ok=True)
    pol_path.write_text(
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
                "enable_escalated_peer": True,
                "escalation_only_peer_models": [
                    "gemini-4-neon-medium",
                    "custom-escalation-model",
                ],
                "roles": {
                    "cli_coordinator": {"selected_model": "gemini-4-neon-medium"},
                    "app_coordinator": {"planner_label": "Gemini 4 Neon Medium"},
                    "peer_default": {"selected_model": "gemini-4-hydrogen-high"},
                    "peer_low_risk": {"selected_model": "gemini-4-hydrogen-low"},
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    for neon_variant in (
        "gemini-4-neon-medium",
        "Gemini 4 Neon Medium",
        "Gemini 4 Neon (Medium)",
        "Gemini-4-Neon-(Medium)",
        "custom-escalation-model",
    ):
        res_add = _invoke_hook_call(
            "swarm",
            {"action": "add", "name": "peer-1", "model": neon_variant, "workspace": "share"},
            cwd=coord_cwd,
        )
        assert res_add["decision"] == "deny"

        res_model = _invoke_hook_call(
            "swarm",
            {"action": "model", "name": "peer-1", "model": neon_variant},
            cwd=coord_cwd,
        )
        assert res_model["decision"] == "deny"

    # Role Separation Invariant (R2 §4B): CLI Coordinator & G4 reviewer run_command allowed
    assert (
        _invoke_hook_call(
            "run_command",
            {"CommandLine": 'agy --model gemini-4-neon-medium --prompt "Coordinate"'},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )
    assert (
        _invoke_hook_call(
            "run_command",
            {
                "CommandLine": (
                    "python harness/scripts/codex_room_review.py "
                    "--backend agy --model gemini-4-neon-medium --root ."
                )
            },
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )

    # Valid Hydrogen Peer swarm calls remain allowed
    for valid_peer in ("gemini-4-hydrogen-high", "gemini-4-hydrogen-low"):
        assert (
            _invoke_hook_call(
                "swarm",
                {"action": "add", "name": "peer-1", "model": valid_peer, "workspace": "share"},
                cwd=coord_cwd,
            )["decision"]
            == "allow"
        )
    assert (
        _invoke_hook_call(
            "swarm",
            {"action": "model", "name": "peer-1", "model": "gemini-4-hydrogen-high"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )

    # Malformed escalation_only_peer_models fails closed
    pol_path.write_text(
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
                "escalation_only_peer_models": "gemini-4-neon-medium",
            }
        ),
        encoding="utf-8",
    )
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-1",
                "model": "gemini-4-hydrogen-high",
                "workspace": "share",
            },
            cwd=coord_cwd,
        )["decision"]
        == "deny"
    )


def test_task_runner_check_dispatch_rejects_neon_peer_before_ledger_mutation(
    tmp_path: Path,
) -> None:
    """Contract: task_runner.check_dispatch rejects Neon Peer (rc=2) before mutating ledger.

    Defect caught: Neon Peer accepted via enable_escalated_peer or mutating reservations/counters.
    """
    git_bin = shutil.which("git") or "git"
    run_managed_cmd([git_bin, "init"], cwd=tmp_path, timeout_sec=30.0)
    run_managed_cmd(
        [git_bin, "config", "user.email", "test@example.com"], cwd=tmp_path, timeout_sec=30.0
    )
    run_managed_cmd([git_bin, "config", "user.name", "Test User"], cwd=tmp_path, timeout_sec=30.0)
    prompt_path = (
        tmp_path
        / ".agents"
        / "skills"
        / "slp-orchestrator"
        / "references"
        / "peer-system-prompt.md"
    )
    prompt_path.parent.mkdir(parents=True, exist_ok=True)
    prompt_path.write_text("# Peer Prompt\n", encoding="utf-8")
    feat = tmp_path / "backend" / "app" / "feature.py"
    feat.parent.mkdir(parents=True, exist_ok=True)
    feat.write_text("VALUE = 1\n", encoding="utf-8")
    run_managed_cmd([git_bin, "add", "."], cwd=tmp_path, timeout_sec=30.0)
    run_managed_cmd([git_bin, "commit", "-m", "init"], cwd=tmp_path, timeout_sec=30.0)
    base_sha = run_managed_cmd(
        [git_bin, "rev-parse", "HEAD"], cwd=tmp_path, timeout_sec=30.0
    ).stdout.strip()

    pol_path = tmp_path / "harness" / "model-policy.json"
    pol_path.parent.mkdir(parents=True, exist_ok=True)
    pol_path.write_text(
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

    pkt = tmp_path / "packet.md"
    pkt.write_text(
        "\n".join(
            [
                "# Task Packet: `T-ESC-01`",
                "- **Root Task ID**: `T-ESC-01`",
                "- **Task ID**: `T-ESC-01`",
                "- **Packet Version**: `1`",
                "- **Phase**: `1`",
                "- **Audit Refs**: `None`",
                f"- **Base SHA**: `{base_sha}`",
                "- **Is Bugfix**: `No`",
                "- **Risk Tags**: `None`",
                "- **Budget USD**: `6.00`",
                "## 1. Outcome & Behavioral Contract",
                "Update VALUE.",
                "## 2. Write Scope & Do-Not-Touch",
                "- **Owned Paths (may create/edit)**:",
                "  - `backend/app/feature.py` (modify)",
                "- **Denied Paths**:",
                "  - `../lightweight-charts/**`",
                "## 3. Acceptance & Test Contract",
                '- "When feature runs, if wrong value, test fails at assert VALUE == 2."',
                "## 4. Required Local Checks",
                "- `pytest backend/tests -q`",
            ]
        ),
        encoding="utf-8",
    )
    readiness = tmp_path / "readiness.json"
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

    # Even if readiness.json is tampered to include gemini-4-neon-medium, check_dispatch rejects
    tampered = json.loads(readiness.read_text(encoding="utf-8"))
    tampered["eligible_peer_models"] = ["gemini-4-hydrogen-high", "gemini-4-neon-medium"]
    readiness.write_text(json.dumps(tampered), encoding="utf-8")

    ledger_path = tmp_path / "harness" / "runs" / "T-ESC-01" / "ledger.json"
    task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-ESC-01", base_sha=base_sha, budget_usd=6.0
    )

    for bad_peer in ("gemini-4-neon-medium", "Gemini 4 Neon Medium"):
        ok, led_after, rc, _ = task_runner.check_dispatch(
            ledger_path,
            readiness,
            pkt,
            bad_peer,
            repo_root=tmp_path,
            policy_path=pol_path,
            reserve_usd=2.5,
            reservation_id="res-neon",
        )
        assert ok is False
        assert rc == 2
        assert led_after["active_reservations"] == {}
        assert led_after["total_candidates"] == 0
        assert led_after["candidates_in_packet"] == 0
        assert led_after["state"] == "INTAKE_G0"

    # Policy rollback to 2.0.0 still enforces unconditional Neon Peer denial
    pol_path.write_text(
        json.dumps({"schema_version": "2.0.0", "excluded_model_prefixes": ["gemini-3.8-flash"]}),
        encoding="utf-8",
    )
    readiness_v2 = tmp_path / "readiness_v2.json"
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
                str(readiness_v2),
            ]
        )
        == 0
    )
    ok_v2, led_v2, rc_v2, _ = task_runner.check_dispatch(
        ledger_path,
        readiness_v2,
        pkt,
        "gemini-4-neon-medium",
        repo_root=tmp_path,
        policy_path=pol_path,
        reserve_usd=1.0,
        reservation_id="res-v2",
    )
    assert ok_v2 is False and rc_v2 == 2
    assert led_v2["active_reservations"] == {}

    # Valid Hydrogen dispatch succeeds on the same untouched ledger
    ok_h, led_h, rc_h, _ = task_runner.check_dispatch(
        ledger_path,
        readiness_v2,
        pkt,
        "gemini-4-hydrogen-high",
        repo_root=tmp_path,
        policy_path=pol_path,
        reserve_usd=1.5,
        reservation_id="res-h",
    )
    assert ok_h is True and rc_h == 0
    assert led_h["state"] == "ACTIVE_PEER_G1"
    assert led_h["active_reservations"] == {"res-h": 1.5}


def _setup_escalation_fixture(
    coord_root: Path,
    *,
    root_task_id: str = "T-OPT1-01",
    enable_escalated_peer: bool = True,
    worker_name: str = "peer-neon-1",
    reserve_usd: float = 2.0,
    budget_usd: float = 6.0,
    ttl_sec: int = 900,
    now_utc: datetime | None = None,
) -> tuple[Path, Path, Path, str, Path]:
    git_bin = shutil.which("git") or "git"
    run_managed_cmd([git_bin, "init"], cwd=coord_root, timeout_sec=30.0)
    run_managed_cmd(
        [git_bin, "config", "user.email", "test@example.com"], cwd=coord_root, timeout_sec=30.0
    )
    run_managed_cmd([git_bin, "config", "user.name", "Test User"], cwd=coord_root, timeout_sec=30.0)
    prompt_path = (
        coord_root
        / ".agents"
        / "skills"
        / "slp-orchestrator"
        / "references"
        / "peer-system-prompt.md"
    )
    prompt_path.parent.mkdir(parents=True, exist_ok=True)
    prompt_path.write_text("# Peer Prompt\n", encoding="utf-8")
    feat = coord_root / "backend" / "app" / "feature.py"
    feat.parent.mkdir(parents=True, exist_ok=True)
    feat.write_text("VALUE = 1\n", encoding="utf-8")
    run_managed_cmd([git_bin, "add", "."], cwd=coord_root, timeout_sec=30.0)
    run_managed_cmd([git_bin, "commit", "-m", "init"], cwd=coord_root, timeout_sec=30.0)
    base_sha = run_managed_cmd(
        [git_bin, "rev-parse", "HEAD"], cwd=coord_root, timeout_sec=30.0
    ).stdout.strip()

    pol_path = coord_root / "harness" / "model-policy.json"
    pol_path.parent.mkdir(parents=True, exist_ok=True)
    pol_path.write_text(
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
                    "peer_default": {"selected_model": "gemini-4-hydrogen-high"},
                    "peer_low_risk": {"selected_model": "gemini-4-hydrogen-low"},
                    "peer_escalation": {
                        "enable_escalated_peer": True,
                        "escalation_only_peer_models": [
                            "gemini-4-neon-medium",
                            "custom-escalation-model",
                        ],
                    },
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    pkt = coord_root / "packet.md"
    pkt.write_text(
        "\n".join(
            [
                f"# Task Packet: `{root_task_id}`",
                f"- **Root Task ID**: `{root_task_id}`",
                f"- **Task ID**: `{root_task_id}`",
                "- **Packet Version**: `1`",
                "- **Phase**: `1`",
                "- **Audit Refs**: `None`",
                f"- **Base SHA**: `{base_sha}`",
                "- **Is Bugfix**: `No`",
                "- **Risk Tags**: `None`",
                f"- **Budget USD**: `{budget_usd:.2f}`",
                "## 1. Outcome & Behavioral Contract",
                "Update VALUE.",
                "## 2. Write Scope & Do-Not-Touch",
                "- **Owned Paths (may create/edit)**:",
                "  - `backend/app/feature.py` (modify)",
                "- **Denied Paths**:",
                "  - `../lightweight-charts/**`",
                "## 3. Acceptance & Test Contract",
                '- "When feature runs, if wrong value, test fails at assert VALUE == 2."',
                "## 4. Required Local Checks",
                "- `pytest backend/tests -q`",
            ]
        ),
        encoding="utf-8",
    )
    readiness = coord_root / "readiness.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(pkt),
                "--repo-root",
                str(coord_root),
                "--policy",
                str(pol_path),
                "--out",
                str(readiness),
            ]
        )
        == 0
    )

    ledger_path = coord_root / "harness" / "runs" / root_task_id / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id=root_task_id,
        base_sha=base_sha,
        budget_usd=budget_usd,
        repo_root=coord_root,
        policy_path=pol_path,
    )
    ledger["state"] = "ACTIVE_PEER_G1"
    ledger["failed_candidates_in_packet"] = 2
    task_runner.save_ledger(ledger_path, ledger)

    g4_review = coord_root / "harness" / "runs" / root_task_id / "g4_review.json"
    g4_review.write_text(
        json.dumps(
            {
                "root_task_id": root_task_id,
                "task_id": root_task_id,
                "packet_version": 1,
                "revision_sha": "a" * 40,
                "review_gate_status": "CHANGES_REQUESTED",
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )

    ok, _, rc, token = task_runner.mint_escalation_grant(
        ledger_path,
        readiness,
        pkt,
        worker_name,
        "gemini-4-neon-medium",
        reserve_usd=reserve_usd,
        reservation_id=f"res-{worker_name}",
        g4_review_path=g4_review,
        ttl_sec=ttl_sec,
        repo_root=coord_root,
        policy_path=pol_path,
        now_utc=now_utc,
    )
    assert ok is True and rc == 0

    if not enable_escalated_peer:
        pol_obj = json.loads(pol_path.read_text(encoding="utf-8"))
        pol_obj["roles"]["peer_escalation"]["enable_escalated_peer"] = False
        pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")

    grant_id = token[1:-1].split(":")[2]
    grant_path = (
        coord_root
        / "harness"
        / "runs"
        / root_task_id
        / "escalation-grants"
        / f"{grant_id}.json"
    )
    return pol_path, ledger_path, grant_path, token, coord_root


def test_option1_grant_single_use_and_replay_denied(tmp_path: Path) -> None:
    """Contract: Valid bound grant allows first swarm(add) and denies replay & model switching.

    Defect caught: Default-off bypass, replay allowance, or swarm(action=model) Neon allowance.
    """
    coord_root = tmp_path / "topstep-chart-app"
    coord_root.mkdir()
    pol_path, _, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        enable_escalated_peer=False,
        worker_name="peer-neon-1",
    )
    coord_cwd = str(coord_root)

    # Default-off (enable_escalated_peer=False) must deny even with a valid minted grant
    res_disabled = _invoke_hook_call(
        "swarm",
        {
            "action": "add",
            "name": "peer-neon-1",
            "model": "gemini-4-neon-medium",
            "workspace": "share",
            "brief": f"Fix issue {token}",
        },
        cwd=coord_cwd,
    )
    assert res_disabled["decision"] == "deny"
    assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # Enable opt-in flag in policy
    pol_obj = json.loads(pol_path.read_text(encoding="utf-8"))
    pol_obj["roles"]["peer_escalation"]["enable_escalated_peer"] = True
    pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")

    # swarm(action="model") for Neon remains unconditionally denied even with valid grant token
    res_model = _invoke_hook_call(
        "swarm",
        {
            "action": "model",
            "name": "peer-neon-1",
            "model": "gemini-4-neon-medium",
            "brief": f"Switch {token}",
        },
        cwd=coord_cwd,
    )
    assert res_model["decision"] == "deny"
    assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # Peer worktree cannot invoke swarm(action="add") or write key/grant artifacts
    peer_cwd = str(tmp_path / "worktrees" / "run1" / "swarm-peer-x")
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-1",
                "model": "gemini-4-neon-medium",
                "workspace": "share",
                "brief": f"Fix {token}",
            },
            cwd=peer_cwd,
        )["decision"]
        == "deny"
    )
    for protected in (
        "harness/runs/.escalation-hmac.key",
        f"harness/runs/T-OPT1-01/escalation-grants/{grant_path.name}",
    ):
        assert (
            _invoke_hook_call(
                "write_file",
                {"Path": protected, "Content": "tamper"},
                cwd=peer_cwd,
            )["decision"]
            == "deny"
        )

    # First coordinator swarm(add) consumes grant and returns allow
    res_first = _invoke_hook_call(
        "swarm",
        {
            "action": "add",
            "name": "peer-neon-1",
            "model": "Gemini 4 Neon Medium",
            "workspace": "share",
            "brief": f"Implement fix {token}",
        },
        cwd=coord_cwd,
    )
    assert res_first["decision"] == "allow"
    consumed_val = json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"]
    assert isinstance(consumed_val, str) and len(consumed_val) > 0

    # Second replay with the same token is denied
    res_replay = _invoke_hook_call(
        "swarm",
        {
            "action": "add",
            "name": "peer-neon-1",
            "model": "gemini-4-neon-medium",
            "workspace": "share",
            "brief": f"Replay {token}",
        },
        cwd=coord_cwd,
    )
    assert res_replay["decision"] == "deny"


def test_option1_grant_rejects_forged_expired_wrong_worker_and_budget(tmp_path: Path) -> None:
    """Contract: Forged HMAC, expired TTL, wrong worker/model, path traversal, or bad budget deny.

    Defect caught: Grant validation skipping HMAC, TTL, worker binding, or live ledger budget.
    """
    # 1. Wrong worker, wrong model, n>1, tasks, path traversal, forged HMAC, missing/exceeded budget
    coord_a = tmp_path / "case_a" / "topstep-chart-app"
    coord_a.mkdir(parents=True)
    _, ledger_a, grant_a, token_a, _ = _setup_escalation_fixture(
        coord_a,
        root_task_id="T-OPT1-A",
        worker_name="peer-neon-a",
        reserve_usd=2.0,
        budget_usd=6.0,
    )
    cwd_a = str(coord_a)

    bad_calls = [
        {"action": "add", "name": "other-peer", "model": "gemini-4-neon-medium", "brief": token_a},
        {"action": "add", "name": "peer-neon-a", "model": "custom-escalation-model", "brief": token_a},
        {"action": "add", "name": "peer-neon-a", "model": "gemini-4-neon-medium", "n": 2, "brief": token_a},
        {
            "action": "add",
            "name": "peer-neon-a",
            "model": "gemini-4-neon-medium",
            "tasks": ["a"],
            "brief": token_a,
        },
        {
            "action": "add",
            "name": "peer-neon-a",
            "model": "gemini-4-neon-medium",
            "brief": "[ESCALATION_GRANT:../escape:grant-1]",
        },
        {
            "action": "add",
            "name": "peer-neon-a",
            "model": "gemini-4-neon-medium",
            "brief": f"{token_a} {token_a}",
        },
    ]
    for bad_args in bad_calls:
        assert _invoke_hook_call("swarm", bad_args, cwd=cwd_a)["decision"] == "deny"
        assert json.loads(grant_a.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # Missing reservation / halted state / budget overrun in ledger.json
    orig_ledger = ledger_a.read_text(encoding="utf-8")
    led_obj = json.loads(orig_ledger)
    led_obj["active_reservations"] = {}
    ledger_a.write_text(json.dumps(led_obj), encoding="utf-8")
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-a",
                "model": "gemini-4-neon-medium",
                "brief": token_a,
            },
            cwd=cwd_a,
        )["decision"]
        == "deny"
    )

    led_obj = json.loads(orig_ledger)
    led_obj["state"] = "PAUSED_BUDGET"
    ledger_a.write_text(json.dumps(led_obj), encoding="utf-8")
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-a",
                "model": "gemini-4-neon-medium",
                "brief": token_a,
            },
            cwd=cwd_a,
        )["decision"]
        == "deny"
    )

    led_obj = json.loads(orig_ledger)
    led_obj["spent_api_equiv_usd"] = 5.0  # 5.0 + 2.0 reserved > 6.0 limit
    ledger_a.write_text(json.dumps(led_obj), encoding="utf-8")
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-a",
                "model": "gemini-4-neon-medium",
                "brief": token_a,
            },
            cwd=cwd_a,
        )["decision"]
        == "deny"
    )
    ledger_a.write_text(orig_ledger, encoding="utf-8")

    # Tampered grant JSON (forged worker or bad HMAC)
    grant_obj = json.loads(grant_a.read_text(encoding="utf-8"))
    grant_obj["hmac_sha256"] = "0" * 64
    grant_a.write_text(json.dumps(grant_obj), encoding="utf-8")
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-a",
                "model": "gemini-4-neon-medium",
                "brief": token_a,
            },
            cwd=cwd_a,
        )["decision"]
        == "deny"
    )
    assert json.loads(grant_a.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # 2. Expired TTL
    coord_b = tmp_path / "case_b" / "topstep-chart-app"
    coord_b.mkdir(parents=True)
    past = datetime.now(UTC) - timedelta(seconds=120)
    _, _, grant_b, token_b, _ = _setup_escalation_fixture(
        coord_b,
        root_task_id="T-OPT1-B",
        worker_name="peer-neon-b",
        ttl_sec=60,
        now_utc=past,
    )
    assert (
        _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-b",
                "model": "gemini-4-neon-medium",
                "brief": token_b,
            },
            cwd=str(coord_b),
        )["decision"]
        == "deny"
    )
    assert json.loads(grant_b.read_text(encoding="utf-8"))["consumed_at_utc"] is None


def test_option1_grant_concurrent_consumption_single_winner(tmp_path: Path) -> None:
    """Contract: Parallel swarm(add) calls racing on one grant yield exactly 1 allow, rest deny.

    Defect caught: Check-then-consume TOCTOU race allowing double consumption under concurrency.
    """
    coord_root = tmp_path / "conc" / "topstep-chart-app"
    coord_root.mkdir(parents=True)
    _, _, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        root_task_id="T-OPT1-CONC",
        worker_name="peer-neon-conc",
    )
    coord_cwd = str(coord_root)
    workers = 8
    barrier = threading.Barrier(workers)

    def _attempt() -> str:
        barrier.wait(timeout=10.0)
        res = _invoke_hook_call(
            "swarm",
            {
                "action": "add",
                "name": "peer-neon-conc",
                "model": "gemini-4-neon-medium",
                "workspace": "share",
                "brief": f"Concurrent launch {token}",
            },
            cwd=coord_cwd,
        )
        return res["decision"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        decisions = list(pool.map(lambda _: _attempt(), range(workers)))

    assert decisions.count("allow") == 1
    assert decisions.count("deny") == workers - 1
    consumed_val = json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"]
    assert isinstance(consumed_val, str) and len(consumed_val) > 0


def test_c2a_fix_stale_grant_after_replan_denied(tmp_path: Path) -> None:
    """Contract: Grants minted for packet_version=1/task_id/base_sha are denied after replan or outside ACTIVE_PEER_G1.

    Defect caught: P2-04 allowing cross-replan grant reuse when packet_version/task_id/base_sha changed.
    """
    coord_root = tmp_path / "replan_case" / "topstep-chart-app"
    coord_root.mkdir(parents=True)
    _, ledger_path, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        root_task_id="T-C2A-REPLAN-HOOK",
        worker_name="peer-neon-replan",
    )
    cwd = str(coord_root)
    orig_ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    swarm_args = {
        "action": "add",
        "name": "peer-neon-replan",
        "model": "gemini-4-neon-medium",
        "workspace": "share",
        "brief": f"Escalation after replan check {token}",
    }

    mismatches = [
        {"packet_version": 2},
        {"task_id": "T-C2A-REPLAN-HOOK-v2"},
        {"base_sha": "f" * 40},
        {"state": "INTAKE_G0"},
        {"state": "BRIEF_GATE_G05"},
        {"state": "NEEDS_REPLAN"},
    ]
    for patch in mismatches:
        mutated = dict(orig_ledger)
        mutated.update(patch)
        ledger_path.write_text(json.dumps(mutated), encoding="utf-8")
        assert _invoke_hook_call("swarm", swarm_args, cwd=cwd)["decision"] == "deny"
        assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # Restore exact matching ledger state -> allow and record valid UTC ISO timestamp
    ledger_path.write_text(json.dumps(orig_ledger), encoding="utf-8")
    assert _invoke_hook_call("swarm", swarm_args, cwd=cwd)["decision"] == "allow"
    consumed_val = json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"]
    parsed_dt = datetime.fromisoformat(consumed_val)
    assert parsed_dt.tzinfo is not None


def test_c2a_fix_ledger_lock_blocks_revoked_reservation(tmp_path: Path) -> None:
    """Contract: Hook waits on ledger.json.lock so a concurrent reservation revocation blocks grant consumption.

    Defect caught: P2-05 TOCTOU race allowing grant consumption after reservation revocation.
    """
    coord_root = tmp_path / "lock_case" / "topstep-chart-app"
    coord_root.mkdir(parents=True)
    _, ledger_path, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        root_task_id="T-C2A-LOCK",
        worker_name="peer-neon-lock",
    )
    cwd = str(coord_root)
    hook_done = threading.Event()
    waiting_flag = tmp_path / "hook_waiting_for_lock.flag"
    probe_script = tmp_path / "hook_lock_probe.py"
    probe_script.write_text(
        "\n".join(
            [
                "import sys",
                "from pathlib import Path",
                f"sys.path.insert(0, {str(REPO_ROOT)!r})",
                "from harness.scripts import safety_hook",
                "orig_acquire = safety_hook._acquire_os_lock",
                "def _wrapped_acquire(fh, timeout_sec=10.0):",
                "    if Path(fh.name).name == 'ledger.json.lock':",
                f"        Path({str(waiting_flag)!r}).write_text('1', encoding='utf-8')",
                "    return orig_acquire(fh, timeout_sec=timeout_sec)",
                "safety_hook._acquire_os_lock = _wrapped_acquire",
                "sys.exit(safety_hook.main())",
            ]
        ),
        encoding="utf-8",
    )

    def _run_hook() -> dict[str, str]:
        try:
            return _invoke_hook_with_script(
                probe_script,
                "swarm",
                {
                    "action": "add",
                    "name": "peer-neon-lock",
                    "model": "gemini-4-neon-medium",
                    "workspace": "share",
                    "brief": f"Lock test {token}",
                },
                cwd=cwd,
            )
        finally:
            hook_done.set()

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        with task_runner._ledger_lock(ledger_path):
            fut = pool.submit(_run_hook)
            # Wait until the hook subprocess actually reaches ledger.json.lock acquisition.
            deadline = time.monotonic() + 5.0
            while not waiting_flag.exists():
                assert time.monotonic() < deadline, "Hook did not reach ledger.json.lock"
                time.sleep(0.01)
            # While ledger lock is held, safety_hook must wait instead of reading/allowing early.
            assert hook_done.wait(timeout=0.15) is False
            led = task_runner.load_ledger(ledger_path)
            led.setdefault("active_reservations", {}).pop("res-peer-neon-lock", None)
            task_runner.save_ledger(ledger_path, led)

        res = fut.result(timeout=10.0)

    assert res["decision"] == "deny"
    assert "missing from active_reservations" in res.get("reason", "")
    assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None


def test_c2a_fix_strict_nested_enable_escalated_peer_and_peer_mint_cli_denied(
    tmp_path: Path,
) -> None:
    """Contract: Top-level enable_escalated_peer fallback is ignored and Peer CLI mint is denied.

    Defect caught: P2-07 top-level fallback enabling escalation, P2-06 Peer invoking mint-escalation-grant.
    """
    coord_root = tmp_path / "policy_cli_case" / "topstep-chart-app"
    coord_root.mkdir(parents=True)
    pol_path, _, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        root_task_id="T-C2A-POL",
        worker_name="peer-neon-pol",
    )

    # P2-07: Remove nested flag, set top-level fallback to true -> must deny
    pol_obj = json.loads(pol_path.read_text(encoding="utf-8"))
    pol_obj["enable_escalated_peer"] = True
    pol_obj["roles"]["peer_escalation"].pop("enable_escalated_peer", None)
    pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")

    res_fallback = _invoke_hook_call(
        "swarm",
        {
            "action": "add",
            "name": "peer-neon-pol",
            "model": "gemini-4-neon-medium",
            "workspace": "share",
            "brief": f"Fallback test {token}",
        },
        cwd=str(coord_root),
    )
    assert res_fallback["decision"] == "deny"
    assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # P2-06: Peer worktree run_command containing mint-escalation-grant is unconditionally denied
    peer_cwd = str(tmp_path / "worktrees" / "run1" / "swarm-peer-x")
    for peer_cmd in (
        "python harness/scripts/task_runner.py mint-escalation-grant --ledger x",
        "python -m task_runner mint-escalation-grant",
    ):
        assert (
            _invoke_hook_call("run_command", {"CommandLine": peer_cmd}, cwd=peer_cwd)["decision"]
            == "deny"
        )

    # Coordinator mint-escalation-grant CLI remains allowed; any Peer command containing it is denied
    assert (
        _invoke_hook_call(
            "run_command",
            {"CommandLine": "python harness/scripts/task_runner.py mint-escalation-grant --ledger x"},
            cwd=str(coord_root),
        )["decision"]
        == "allow"
    )
    assert (
        _invoke_hook_call(
            "run_command",
            {"CommandLine": 'git commit -m "Fix mint-escalation-grant guard"'},
            cwd=peer_cwd,
        )["decision"]
        == "deny"
    )


def test_c2a_fix2_reservation_amount_mismatch_denied(tmp_path: Path) -> None:
    """Contract: Grant consumption denies when active_reservations[res_id] != signed reserve_usd.

    Defect caught: P2-C2A-01 allowing re-allocated reservation with a different amount to authorize old grant.
    """
    coord_root = tmp_path / "res_amount_case" / "topstep-chart-app"
    coord_root.mkdir(parents=True)
    _, ledger_path, grant_path, token, _ = _setup_escalation_fixture(
        coord_root,
        root_task_id="T-C2A-FIX2-RES",
        worker_name="peer-neon-res",
        reserve_usd=2.0,
        budget_usd=6.0,
    )
    cwd = str(coord_root)
    swarm_args = {
        "action": "add",
        "name": "peer-neon-res",
        "model": "gemini-4-neon-medium",
        "workspace": "share",
        "brief": f"Reservation amount test {token}",
    }

    for bad_amount in (1.0, 2.5):
        led = task_runner.load_ledger(ledger_path)
        led["active_reservations"]["res-peer-neon-res"] = bad_amount
        task_runner.save_ledger(ledger_path, led)

        res = _invoke_hook_call("swarm", swarm_args, cwd=cwd)
        assert res["decision"] == "deny"
        assert "reserve_usd" in res.get("reason", "")
        assert json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"] is None

    # Restoring exact signed reserve_usd allows consumption
    led = task_runner.load_ledger(ledger_path)
    led["active_reservations"]["res-peer-neon-res"] = 2.0
    task_runner.save_ledger(ledger_path, led)

    res_ok = _invoke_hook_call("swarm", swarm_args, cwd=cwd)
    assert res_ok["decision"] == "allow"
    assert isinstance(json.loads(grant_path.read_text(encoding="utf-8"))["consumed_at_utc"], str)


def test_c2a_fix2_peer_mint_cli_denied_unconditionally(tmp_path: Path) -> None:
    """Contract: Peer run_command containing mint-escalation-grant is denied even inside commit messages.

    Defect caught: P2-C2A-03/C2A-P1-03 scrubbing git commit -m before checking mint-escalation-grant.
    """
    peer_cwd = str(tmp_path / "worktrees" / "run1" / "swarm-peer-x")
    coord_cwd = str(tmp_path / "topstep-chart-app")

    for peer_cmd in (
        'git commit -m "Fix mint-escalation-grant guard"',
        'git -C repo commit -m "Docs: MINT-ESCALATION-GRANT"',
    ):
        res = _invoke_hook_call("run_command", {"CommandLine": peer_cmd}, cwd=peer_cwd)
        assert res["decision"] == "deny"
        assert "mint-escalation-grant" in res.get("reason", "")

    assert (
        _invoke_hook_call(
            "run_command",
            {"CommandLine": "python harness/scripts/task_runner.py mint-escalation-grant --ledger x"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )


def test_hook_denies_coordinator_direct_edits_to_product_code_and_allows_peer_worktree(
    tmp_path: Path,
) -> None:
    """Contract: Coordinator is mechanically blocked from editing backend/, frontend/, research/."""
    coord_cwd = str(tmp_path / "topstep-chart-app")
    peer_cwd = str(tmp_path / "worktrees" / "run2" / "swarm-peer-code")

    for rel_path in (
        "backend/app/engine/calc.py",
        "frontend/src/chart.ts",
        "research/eval/campaign.py",
    ):
        res_coord = _invoke_hook_call(
            "write_file",
            {"Path": rel_path, "Content": "x = 1\n"},
            cwd=coord_cwd,
        )
        assert res_coord["decision"] == "deny"
        assert "slp-orchestrator" in res_coord.get("reason", "")

        res_peer = _invoke_hook_call(
            "write_file",
            {"Path": rel_path, "Content": "x = 1\n"},
            cwd=peer_cwd,
        )
        assert res_peer["decision"] == "allow"

    # Coordinator is still allowed to edit docs/ and harness/runs/
    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": "docs/handoff.md", "Content": "# Handoff\n"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )
    assert (
        _invoke_hook_call(
            "write_file",
            {"Path": "harness/runs/t1/packet.md", "Content": "# Packet\n"},
            cwd=coord_cwd,
        )["decision"]
        == "allow"
    )


def test_hook_git_push_requires_verified_receipt_for_product_code_commits(tmp_path: Path) -> None:
    """Contract: git push is denied when HEAD touches product code without a matching VERIFIED receipt.json."""
    repo = tmp_path / "topstep-chart-app"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)

    # 1. Docs-only commit is allowed to push without product receipt
    (repo / "docs").mkdir()
    (repo / "docs" / "note.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "docs/note.md"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "docs"], check=True, capture_output=True)
    assert (
        _invoke_hook_call("run_command", {"CommandLine": "git push origin main"}, cwd=str(repo))[
            "decision"
        ]
        == "allow"
    )

    # 2. Product-code commit without receipt.json is DENIED
    (repo / "research").mkdir()
    (repo / "research" / "mod.py").write_text("X = 1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "research/mod.py"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "feat"], check=True, capture_output=True)
    head_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    res_denied = _invoke_hook_call(
        "run_command", {"CommandLine": "git push origin main"}, cwd=str(repo)
    )
    assert res_denied["decision"] == "deny"
    assert "VERIFIED" in res_denied.get("reason", "")

    # 3. Once a matching VERIFIED receipt.json (using canonical receipt.py 'conclusion' key) exists, git push is ALLOWED
    run_dir = repo / "harness" / "runs" / "task-001"
    run_dir.mkdir(parents=True)
    (run_dir / "receipt.json").write_text(
        json.dumps({"conclusion": "VERIFIED", "candidate_sha": head_sha}),
        encoding="utf-8",
    )
    res_ok = _invoke_hook_call(
        "run_command", {"CommandLine": "git push origin main"}, cwd=str(repo)
    )
    assert res_ok["decision"] == "allow"

    # 4. Legacy 'verdict' key remains accepted for backward compatibility
    (run_dir / "receipt.json").write_text(
        json.dumps({"verdict": "VERIFIED", "candidate_sha": head_sha}),
        encoding="utf-8",
    )
    res_legacy_ok = _invoke_hook_call(
        "run_command", {"CommandLine": "git push origin main"}, cwd=str(repo)
    )
    assert res_legacy_ok["decision"] == "allow"




