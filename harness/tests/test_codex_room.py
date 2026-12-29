"""Tests for Codex Room runtime sync isolation and 2-pass review consolidation."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from harness.scripts import codex_room_review
from harness.scripts.codex_room_review import (
    DEFAULT_AGY_FALLBACK_MODEL,
    _build_parser,
    _detect_codex_quota_error,
    _extract_agy_structured_output,
    _run_agy_pass,
    _run_codex_pass,
    consolidate_reviews,
    validate_strict_json_schema,
)
from harness.scripts.codex_room_sync import (
    compute_route_plan_wall_budget_sec,
    resolve_reviewer_route_plan,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = REPO_ROOT / "harness" / "codex-room" / "schemas" / "review-output.schema.json"
OVERLAYS_DIR = REPO_ROOT / "harness" / "codex-room" / "overlays"


def test_sync_isolates_runtime_forces_readonly_and_never_touches_base_home(tmp_path: Path) -> None:
    base_home = tmp_path / "base_codex"
    runtime_root = tmp_path / "codex_runtime"
    base_home.mkdir()

    base_toml = "\n".join(
        [
            'model = "gpt-6-astra"',
            'sandbox_mode = "danger-full-access"',
            'approval_policy = "on-request"',
            "",
            "http_headers = {",
            '  x-openai-actor-authorization = "cockpit-tools",',
            '  x-cockpit-instance-id = ".codex",',
            "}",
            "",
            "[features]",
            "multi_agent = true",
            "multi_agent_v2 = true",
            "agent_message_board = true",
            "",
            "[agents.helper]",
            'model = "gpt-6.2-sol"',
            "",
            '[projects."D:\\\\01_DCMvn\\\\Workspace\\\\Lightchart"]',
            'trust_level = "trusted"',
            "",
            "[mcp_servers.node_repl.env]",
            """NODE_REPL_TRUSTED_SERVICES = '{"browser":"C:/a/b.mjs","sky":"@oai/sky"}'""",
        ]
    )
    (base_home / "config.toml").write_text(base_toml, encoding="utf-8")
    (base_home / "auth.json").write_text('{"token":"synthetic-auth"}\n', encoding="utf-8")

    base_cfg_sha_before = hashlib.sha256((base_home / "config.toml").read_bytes()).hexdigest()
    auth_sha_before = hashlib.sha256((base_home / "auth.json").read_bytes()).hexdigest()

    from harness.scripts import codex_launch, codex_room_sync

    # Sync is retired: running main(--role all) never copies auth.json or mutates base_home
    assert (
        codex_room_sync.main(
            ["--role", "all", "--base-home", str(base_home), "--runtime-root", str(runtime_root)]
        )
        == 0
    )
    assert not (runtime_root / "topstep-review-pass1" / "auth.json").exists()
    assert not (runtime_root / "topstep-review-pass2" / "auth.json").exists()

    # Command lock profile enforces model, effort, approval, read-only/verified-box, and disabled features
    fake_exe = tmp_path / "codex.exe"
    fake_exe.write_bytes(b"codex")
    cmd = codex_launch.build_codex_exec_command(
        fake_exe,
        openai_base_url="http://127.0.0.1:9999/key",
        cwd=tmp_path,
        box_verified=True,
    )
    ok_cmd, errs_cmd = codex_launch.verify_codex_command(cmd, {}, box_verified=True)
    assert ok_cmd, errs_cmd
    ok_unverified, _ = codex_launch.verify_codex_command(cmd, {}, box_verified=False)
    assert not ok_unverified
    assert 'approval_policy="never"' in cmd
    assert "agents.enabled=false" in cmd
    assert 'web_search="disabled"' in cmd
    for feat in ("multi_agent", "multi_agent_v2", "agent_message_board", "apps", "plugins", "image_generation"):
        assert feat in cmd

    # Role instructions moved into prompt files verbatim
    assert "READ-ONLY" in (codex_room_review.PROMPTS_DIR / "pass1-correctness.md").read_text(encoding="utf-8")
    assert "READ-ONLY" in (codex_room_review.PROMPTS_DIR / "pass2-security.md").read_text(encoding="utf-8")

    assert hashlib.sha256((base_home / "config.toml").read_bytes()).hexdigest() == base_cfg_sha_before
    assert hashlib.sha256((base_home / "auth.json").read_bytes()).hexdigest() == auth_sha_before


def test_verify_role_rejects_tampered_multi_agent_flag(tmp_path: Path) -> None:
    from harness.scripts import codex_launch

    fake_exe = tmp_path / "codex.exe"
    fake_exe.write_bytes(b"codex")
    cmd = codex_launch.build_codex_exec_command(
        fake_exe,
        openai_base_url="http://127.0.0.1:9999/key",
        cwd=tmp_path,
        box_verified=True,
    )
    tampered_cmd = [*cmd, "--enable", "multi_agent"]
    ok, errs = codex_launch.verify_codex_command(tampered_cmd, {}, box_verified=True)
    assert ok is False
    assert any("multi_agent" in err for err in errs)

    ok_eff, eff_errs = codex_launch.check_effective_locks(
        {
            "config": {
                "approval_policy": "never",
                "web_search": "disabled",
                "project_doc_max_bytes": 0,
                "project_root_markers": [],
                "agents": {"enabled": True},
                "features": {"multi_agent": True},
            }
        }
    )
    assert ok_eff is False
    assert any("multi_agent" in err for err in eff_errs)


def test_review_schema_meets_strict_structured_outputs_rules() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert validate_strict_json_schema(schema) == []


def _sample_pass(sha: str, lens: str, verdict: str = "APPROVE", findings: list[dict] | None = None) -> dict:
    return {
        "revision_sha": sha,
        "lens": lens,
        "verdict": verdict,
        "summary": "Review completed.",
        "findings": findings or [],
        "test_quality_issues": [],
        "unverified_areas": [],
    }


def _sample_finding(
    fid: str,
    sev: str,
    title: str,
    file: str = "backend/app/security.py",
    line: int = 42,
    reproduction: dict[str, Any] | None = None,
) -> dict:
    return {
        "id": fid,
        "severity": sev,
        "category": "security",
        "file": file,
        "line_start": line,
        "line_end": line + 3,
        "title": title,
        "behavior_affected": "Auth check",
        "trigger_condition": "Missing CSRF header",
        "evidence": f"{file}:{line} skips CSRF",
        "verification_method": "Send POST without X-CSRF-Token",
        "reproduction": reproduction,
        "plan_ref": "F01",
    }


def test_consolidate_blocks_on_stale_or_missing_pass() -> None:
    sha = "a" * 40
    stale = "b" * 40
    res_stale = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests"),
        _sample_pass(stale, "security_and_invariants"),
        expected_sha=sha,
    )
    assert res_stale["review_gate_status"] == "BLOCKED"
    assert any("mismatch" in e for e in res_stale["errors"])

    res_missing = consolidate_reviews(_sample_pass(sha, "correctness_and_tests"), None, expected_sha=sha)
    assert res_missing["review_gate_status"] == "BLOCKED"


def test_consolidate_dedups_matching_findings_and_blocks_single_pass_finding(tmp_path: Path) -> None:
    sha = "c" * 40
    frozen = tmp_path / "frozen_nc6"
    (frozen / "tests").mkdir(parents=True)
    (frozen / "tests" / "test_repro_nc6.py").write_text(
        "def test_csrf() -> None:\n"
        "    assert False, 'csrf missing'\n\n"
        "def test_apikey_leak() -> None:\n"
        "    assert False, 'apiKey leaked'\n",
        encoding="utf-8",
    )
    repro_csrf = {
        "kind": "pytest",
        "command": "pytest tests/test_repro_nc6.py -k test_csrf -q",
        "expected_failure_pattern": "csrf missing",
    }
    repro_key = {
        "kind": "pytest",
        "command": "pytest tests/test_repro_nc6.py -k test_apikey_leak -q",
        "expected_failure_pattern": "apiKey leaked",
    }
    f1 = _sample_finding("P1-01", "medium", "Missing CSRF header validation")
    f2_dup = _sample_finding("P2-01", "high", "  missing csrf header validation ", reproduction=repro_csrf)
    f2_only = _sample_finding("P2-02", "critical", "Unredacted apiKey in exception", line=88, reproduction=repro_key)

    res = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f1]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [f2_dup, f2_only]),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert res["review_gate_status"] == "CHANGES_REQUESTED"
    assert res["blocking_open_count"] == 2
    assert res["unsupported_count"] == 0
    assert len(res["consolidated_findings"]) == 2
    deduped = next(item for item in res["consolidated_findings"] if item["line_start"] == 42)
    assert deduped["severity"] == "high"
    assert deduped["detected_by"] == ["pass1", "pass2"]
    assert deduped["reproduction_result"]["verified"] is True
    single = next(item for item in res["consolidated_findings"] if item["line_start"] == 88)
    assert single["detected_by"] == ["pass2"]
    assert single["status"] == "OPEN"
    assert single["reproduction_result"]["verified"] is True


def test_consolidate_passes_only_when_both_passes_clear_blocking_findings() -> None:
    sha = "d" * 40
    advisory = _sample_finding("P1-01", "low", "Rename helper for clarity")
    res = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "APPROVE", [advisory]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
    )
    assert res["review_gate_status"] == "PASSED"
    assert res["blocking_open_count"] == 0
    assert res["advisory_count"] == 1


def _write_fake_codex_script(script_path: Path, body: str) -> list[str]:
    if "app-server" not in body and "time.sleep(60)" not in body:
        body = (
            "import sys as _sys\n"
            "if _sys.argv[1:2] == ['app-server']:\n"
            "    _sys.exit(0)\n"
            + body
        )
    script_path.write_text(body, encoding="utf-8")
    return [sys.executable, "-u", str(script_path)]


def _init_mini_git_repo(repo_dir: Path) -> tuple[Path, str]:
    import subprocess

    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo_dir, check=True, capture_output=True)
    (repo_dir / "README.md").write_text("mini repo\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo_dir, check=True, capture_output=True, text=True
    ).stdout.strip()
    return repo_dir, sha


def test_run_codex_pass_resets_idle_timeout_on_streaming_activity(tmp_path: Path) -> None:
    """When stdout streams events faster than idle_timeout_sec, total runtime > idle_timeout_sec succeeds."""
    out_dir = tmp_path / "run"
    out_dir.mkdir()
    runtime_dir = tmp_path / "rt"
    runtime_dir.mkdir()
    script = tmp_path / "fake_codex_active.py"
    prefix = _write_fake_codex_script(
        script,
        (
            "import json, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = args[args.index('-o') + 1]\n"
            "_ = sys.stdin.read()\n"
            "for i in range(6):\n"
            "    print(json.dumps({'event': 'tick', 'i': i}), flush=True)\n"
            "    time.sleep(0.12)\n"
            "with open(out_path, 'w', encoding='utf-8') as fh:\n"
            "    json.dump({'revision_sha': 'a'*40, 'lens': 'correctness_and_tests', 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}, fh)\n"
        ),
    )

    result = _run_codex_pass(
        codex_prefix=prefix,
        role="pass1",
        runtime_dir=runtime_dir,
        repo_root=REPO_ROOT,
        schema_path=SCHEMA_PATH,
        prompt_text="review prompt",
        out_dir=out_dir,
        pass_name="pass1",
        model=None,
        timeout_sec=10.0,
        idle_timeout_sec=0.45,
    )
    assert result is not None
    assert result["verdict"] == "APPROVE"
    raw_lines = (out_dir / "pass1.raw.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(raw_lines) == 6


def test_run_codex_pass_terminates_on_idle_timeout_and_preserves_logs(tmp_path: Path) -> None:
    """When process stops emitting output past idle_timeout_sec, it is terminated cleanly with diagnostics."""
    out_dir = tmp_path / "run"
    out_dir.mkdir()
    runtime_dir = tmp_path / "rt"
    runtime_dir.mkdir()
    script = tmp_path / "fake_codex_hang.py"
    prefix = _write_fake_codex_script(
        script,
        (
            "import sys, time\n"
            "_ = sys.stdin.read()\n"
            "print('{\"event\":\"started\"}', flush=True)\n"
            "time.sleep(30)\n"
        ),
    )

    result = _run_codex_pass(
        codex_prefix=prefix,
        role="pass1",
        runtime_dir=runtime_dir,
        repo_root=REPO_ROOT,
        schema_path=SCHEMA_PATH,
        prompt_text="review prompt",
        out_dir=out_dir,
        pass_name="pass1",
        model=None,
        timeout_sec=10.0,
        idle_timeout_sec=0.35,
    )
    assert result is None
    assert "started" in (out_dir / "pass1.raw.jsonl").read_text(encoding="utf-8")
    assert "idle_timeout=" in (out_dir / "pass1.stderr.log").read_text(encoding="utf-8")


def test_run_codex_pass_enforces_hard_total_timeout_cap(tmp_path: Path) -> None:
    """Even with continuous stdout activity, hard timeout_sec terminates the pass cleanly."""
    out_dir = tmp_path / "run"
    out_dir.mkdir()
    runtime_dir = tmp_path / "rt"
    runtime_dir.mkdir()
    script = tmp_path / "fake_codex_spin.py"
    prefix = _write_fake_codex_script(
        script,
        (
            "import sys, time\n"
            "_ = sys.stdin.read()\n"
            "for i in range(200):\n"
            "    print(f'{{\"i\":{i}}}', flush=True)\n"
            "    time.sleep(0.05)\n"
        ),
    )

    result = _run_codex_pass(
        codex_prefix=prefix,
        role="pass2",
        runtime_dir=runtime_dir,
        repo_root=REPO_ROOT,
        schema_path=SCHEMA_PATH,
        prompt_text="review prompt",
        out_dir=out_dir,
        pass_name="pass2",
        model=None,
        timeout_sec=0.45,
        idle_timeout_sec=5.0,
    )
    assert result is None
    assert "total_timeout=" in (out_dir / "pass2.stderr.log").read_text(encoding="utf-8")


def test_codex_room_review_parser_defaults_enable_parallel_and_idle_watchdog() -> None:
    args = _build_parser().parse_args([])
    assert args.timeout == 1800.0
    assert args.idle_timeout == 270.0
    assert args.sequential is False
    assert args.backend == "auto"
    assert args.fallback_model is None
    assert args.resume_from is None


def test_extract_agy_structured_output_parses_stream_json_and_rejects_failed_status() -> None:
    sha = "e" * 40
    payload = _sample_pass(sha, "correctness_and_tests")
    stream_lines = [
        json.dumps({"event": "init", "init": {"model": DEFAULT_AGY_FALLBACK_MODEL}}) + "\n",
        json.dumps(
            {
                "event": "result",
                "result": {
                    "status": "SUCCESS",
                    "structured_output": payload,
                    "response": json.dumps(payload),
                },
            }
        )
        + "\n",
    ]
    assert _extract_agy_structured_output(stream_lines) == payload

    fenced_lines = [
        json.dumps(
            {
                "event": "result",
                "result": {
                    "status": "SUCCESS",
                    "response": f"```json\n{json.dumps(payload)}\n```",
                },
            }
        )
        + "\n",
    ]
    assert _extract_agy_structured_output(fenced_lines) == payload

    failed_lines = [
        json.dumps({"event": "result", "result": {"status": "ERROR", "structured_output": payload}}) + "\n",
    ]
    assert _extract_agy_structured_output(failed_lines) is None


def test_run_agy_pass_passes_readonly_flags_and_writes_schema_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "run"
    out_dir.mkdir()
    prompt_file = out_dir / "pass1.prompt.md"
    prompt_file.write_text("review prompt", encoding="utf-8")
    args_capture = tmp_path / "captured_args.json"
    sha = "f" * 40
    script = tmp_path / "fake_agy.py"
    prefix = _write_fake_codex_script(
        script,
        (
            "import json, sys\n"
            f"with open({str(args_capture)!r}, 'w', encoding='utf-8') as fh:\n"
            "    json.dump(sys.argv[1:], fh)\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': 'correctness_and_tests', 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'init', 'init': {'model': 'claude-opus-5-5-medium'}}), flush=True)\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    result = _run_agy_pass(
        agy_prefix=prefix,
        role="pass1",
        repo_root=REPO_ROOT,
        schema_path=SCHEMA_PATH,
        prompt_text="review prompt",
        prompt_file=prompt_file,
        out_dir=out_dir,
        pass_name="pass1",
        model="claude-opus-5-5-medium",
        timeout_sec=10.0,
        idle_timeout_sec=5.0,
    )
    assert result is not None
    assert result["revision_sha"] == sha
    assert json.loads((out_dir / "pass1.json").read_text(encoding="utf-8")) == result
    captured = json.loads(args_capture.read_text(encoding="utf-8"))
    assert "--sandbox" in captured
    assert "--mode" in captured and captured[captured.index("--mode") + 1] == "plan"
    assert "--model" in captured and captured[captured.index("--model") + 1] == "claude-opus-5-5-medium"
    assert "--output-format" in captured and captured[captured.index("--output-format") + 1] == "stream-json"
    assert "--json-schema" in captured


def test_auto_backend_prioritizes_codex_and_falls_back_to_agy_on_quota_exhaustion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_dir, head_sha = _init_policy_repo(
        tmp_path / "repo_a", qualified_routes=[DEFAULT_AGY_FALLBACK_MODEL]
    )
    agy_called = tmp_path / "agy_called.flag"

    codex_ok_script = tmp_path / "fake_codex_ok.py"
    codex_ok_prefix = _write_fake_codex_script(
        codex_ok_script,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = args[args.index('-o') + 1]\n"
            "prompt = sys.stdin.read()\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'codex ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "with open(out_path, 'w', encoding='utf-8') as fh:\n"
            "    json.dump(payload, fh)\n"
        ),
    )

    codex_quota_script = tmp_path / "fake_codex_quota.py"
    codex_quota_prefix = _write_fake_codex_script(
        codex_quota_script,
        (
            "import json, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "_ = sys.stdin.read()\n"
            "print(json.dumps({'type': 'error', "
            "'message': 'usage_limit_reached - Codex CLI quota exhausted'}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )

    codex_crash_script = tmp_path / "fake_codex_crash.py"
    codex_crash_prefix = _write_fake_codex_script(
        codex_crash_script,
        (
            "import sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "_ = sys.stdin.read()\n"
            "sys.stderr.write('Error: unexpected internal parser failure\\n')\n"
            "sys.exit(1)\n"
        ),
    )

    agy_ok_script = tmp_path / "fake_agy_ok.py"
    agy_ok_prefix = _write_fake_codex_script(
        agy_ok_script,
        (
            "import json, pathlib, sys\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy opus ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_ok_prefix)

    # Case A: Codex CLI healthy -> auto prioritizes Codex CLI and never calls agy.
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_ok_prefix)
    out_a = tmp_path / "out_codex_ok"
    rc_a = codex_room_review.main(["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_a), "--backend", "auto"])
    assert rc_a == 0
    report_a = json.loads((out_a / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report_a["review_backend"] == "codex"
    assert report_a["fallback_used"] is False
    assert not agy_called.exists()

    # Case B: Codex CLI hits quota -> fallback to qualified agy route and archive failed logs.
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_quota_prefix)
    out_b = tmp_path / "out_auto_fallback"
    rc_b = codex_room_review.main(["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_b), "--backend", "auto"])
    assert rc_b == 0
    assert agy_called.exists()
    assert (out_b / "pass1.codex-failed.raw.jsonl").is_file()
    report_b = json.loads((out_b / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report_b["review_gate_status"] == "PASSED"
    assert report_b["review_backend"] == "agy"
    assert report_b["review_model"] == DEFAULT_AGY_FALLBACK_MODEL
    assert report_b["fallback_used"] is True
    assert "usage_limit_reached" in str(report_b["fallback_reason"])

    # Case C: --backend codex never falls back even on quota exhaustion.
    agy_called.unlink()
    out_c = tmp_path / "out_strict_codex"
    rc_c = codex_room_review.main(["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_c), "--backend", "codex"])
    assert rc_c == 2
    assert not agy_called.exists()
    assert _detect_codex_quota_error(out_c) is not None

    # Case D: --backend auto does NOT silently fall back on non-quota Codex failure.
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_crash_prefix)
    out_d = tmp_path / "out_non_quota_fail"
    rc_d = codex_room_review.main(["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_d), "--backend", "auto"])
    assert rc_d == 2
    assert not agy_called.exists()


def test_codex_partial_blocking_finding_preserved_across_agy_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When one Codex pass returns a blocking finding and the other hits quota, fallback must not erase it."""
    repo_dir, head_sha = _init_policy_repo(
        tmp_path / "repo_partial", qualified_routes=["gemini-4-carbon-high"]
    )

    codex_partial_script = tmp_path / "fake_codex_partial.py"
    codex_partial_prefix = _write_fake_codex_script(
        codex_partial_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {head_sha!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'CHANGES_REQUESTED', 'summary': 'found blocking bug', "
            "'findings': [{'id': 'C-1', 'severity': 'high', 'category': 'bug', 'file': 'backend/app/main.py', "
            "'line_start': 10, 'line_end': 12, 'title': 'Blocking bug from Codex pass1', "
            "'behavior_affected': 'b', 'trigger_condition': 't', 'evidence': 'e', "
            "'verification_method': 'v', 'reproduction': {'kind': 'static_assert', "
            "'command': 'grep:README.md:mini repo', 'expected_failure_pattern': 'mini repo'}, 'plan_ref': 'F03'}], "
            "'test_quality_issues': ['codex tqi'], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed'}), flush=True)\n"
            "else:\n"
            "    print(json.dumps({'type': 'error', "
            "'message': 'usage_limit_reached - Codex CLI quota exhausted'}), flush=True)\n"
            "    sys.exit(1)\n"
        ),
    )

    agy_approve_script = tmp_path / "fake_agy_approve.py"
    agy_approve_prefix = _write_fake_codex_script(
        agy_approve_script,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy approve', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_partial_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_approve_prefix)

    out_dir = tmp_path / "out_partial_fallback"
    rc = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--backend", "auto", "--fail-on-blocking"]
    )
    assert rc == 1
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["blocking_open_count"] == 1
    assert any(f["id"] == "C-1" and f["status"] == "OPEN" for f in report["consolidated_findings"])
    assert "codex tqi" in report["test_quality_issues"]


def test_consolidate_blocks_incomplete_payload_swapped_lenses_and_unknown_severity() -> None:
    """NC-01 & NC-02: Incomplete schema, swapped lenses, or unknown severity must block consolidation."""
    sha = "a" * 40
    incomplete_p1 = {"revision_sha": sha, "lens": "correctness_and_tests"}
    valid_p2 = _sample_pass(sha, "security_and_invariants")
    res_incomplete = consolidate_reviews(incomplete_p1, valid_p2, expected_sha=sha)
    assert res_incomplete["review_gate_status"] == "BLOCKED"
    assert res_incomplete["errors"]

    swapped = consolidate_reviews(
        _sample_pass(sha, "security_and_invariants"),
        _sample_pass(sha, "correctness_and_tests"),
        expected_sha=sha,
    )
    assert swapped["review_gate_status"] == "BLOCKED"
    assert swapped["independent_contexts"] is False

    bad_sev_finding = _sample_finding("P1-77", "blocker", "Unknown severity label")
    res_bad_sev = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [bad_sev_finding]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
    )
    assert res_bad_sev["review_gate_status"] == "BLOCKED"
    assert res_bad_sev["errors"]


def test_verify_role_rejects_tampered_model_and_auto_refuses_fallback_on_preflight_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NC-07: Wrong model or reasoning effort fails command/lock verification and blocks --backend auto without agy fallback."""
    from harness.scripts import codex_launch

    fake_exe = tmp_path / "codex.exe"
    fake_exe.write_bytes(b"codex")
    cmd = codex_launch.build_codex_exec_command(
        fake_exe,
        openai_base_url="http://127.0.0.1:9999/key",
        cwd=tmp_path,
        box_verified=True,
    )
    tampered_model_cmd = [x if x != "gpt-6.2-sol" else "gemini-3.8-flash" for x in cmd]
    ok_model, errs_model = codex_launch.verify_codex_command(
        tampered_model_cmd, {}, box_verified=True
    )
    assert ok_model is False
    assert any("gpt-6.2-sol" in err for err in errs_model)

    tampered_effort_cmd = [
        x if x != 'model_reasoning_effort="medium"' else 'model_reasoning_effort="low"' for x in cmd
    ]
    ok_effort, errs_effort = codex_launch.verify_codex_command(
        tampered_effort_cmd, {}, box_verified=True
    )
    assert ok_effort is False
    assert any("model_reasoning_effort" in err for err in errs_effort)

    agy_called = tmp_path / "agy_should_not_run.flag"
    agy_script = tmp_path / "fake_agy.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        f"import pathlib\npathlib.Path({str(agy_called)!r}).write_text('ran', encoding='utf-8')\n",
    )
    monkeypatch.setattr(
        codex_room_review,
        "verify_role",
        lambda role, root: {"ok": False, "errors": ["tampered model"]},
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_preflight")
    out_dir = tmp_path / "out_preflight_block"
    rc = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--backend", "auto"]
    )
    assert rc == 2
    assert not agy_called.exists()
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "BLOCKED"


def test_codex_room_review_inspects_frozen_commit_and_enforces_write_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NC-09: Review subprocesses must see committed bytes in frozen-src/, not dirty worktree edits, and refuse overwrite."""
    import subprocess

    repo = tmp_path / "git_repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    target = repo / "sample.txt"
    target.write_text("COMMITTED_V1\n", encoding="utf-8")
    subprocess.run(["git", "add", "sample.txt"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    committed_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    # Dirty working tree edit after committed_sha
    target.write_text("DIRTY_UNCOMMITTED\n", encoding="utf-8")

    observed_file = tmp_path / "observed_pass1.txt"
    codex_script = tmp_path / "fake_codex_read.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "cwd_arg = pathlib.Path(args[args.index('-C') + 1])\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            "content = (cwd_arg / 'topstep-chart-app' / 'sample.txt').read_text(encoding='utf-8').strip()\n"
            "if lens == 'correctness_and_tests':\n"
            f"    pathlib.Path({str(observed_file)!r}).write_text(content, encoding='utf-8')\n"
            f"payload = {{'revision_sha': {committed_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': content, 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )

    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)

    out_dir = tmp_path / "review_out"
    rc = codex_room_review.main(
        ["--commit", committed_sha, "--repo-root", str(repo), "--out-dir", str(out_dir), "--backend", "codex"]
    )
    assert rc == 0
    assert observed_file.read_text(encoding="utf-8") == "COMMITTED_V1"
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert "frozen_tree_sha256" in report and len(report["frozen_tree_sha256"]) == 64

    # Write-once protection: running again on same out_dir must fail with exit 2
    rc_dup = codex_room_review.main(
        ["--commit", committed_sha, "--repo-root", str(repo), "--out-dir", str(out_dir), "--backend", "codex"]
    )
    assert rc_dup == 2


def test_schema_utils_rejects_type_masquerading_and_extra_properties() -> None:
    """NC-01: Strict schema validator rejects string booleans, bool-as-int, extra keys, and wrong item types."""
    from harness.scripts.schema_utils import (
        is_hex_sha40,
        is_strict_bool,
        is_strict_int,
        validate_instance_against_schema,
    )

    assert is_strict_int(1) is True
    assert is_strict_int(True) is False
    assert is_strict_bool(False) is True
    assert is_strict_bool("false") is False
    assert is_hex_sha40("a" * 40) is True
    assert is_hex_sha40("A" * 40) is False
    assert is_hex_sha40("short") is False

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    bad_payload = _sample_pass("a" * 40, "correctness_and_tests")
    bad_payload["extra_field"] = "unexpected"
    bad_payload["test_quality_issues"] = [123]
    bad_finding = _sample_finding("F1", "high", "Bug")
    bad_finding["line_start"] = True
    bad_payload["findings"] = [bad_finding]

    errs = validate_instance_against_schema(bad_payload, schema)
    assert any("additionalProperties" in e for e in errs)
    assert any("test_quality_issues[0]" in e for e in errs)
    assert any("findings[0].line_start" in e for e in errs)


def test_agy_backend_runs_in_frozen_src_and_detects_candidate_patch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NC-09: Direct --backend agy executes with cwd=frozen-src and provides candidate.patch + frozen bytes."""
    import subprocess

    repo = tmp_path / "git_repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    target = repo / "app.py"
    target.write_text("V = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "v1"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    target.write_text("V = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "v2"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    # Dirty edit after cand_sha must NOT be visible in agy cwd
    target.write_text("V = 999\n", encoding="utf-8")

    agy_script = tmp_path / "fake_agy_frozen.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            "content = pathlib.Path('topstep-chart-app/app.py').read_text(encoding='utf-8').strip()\n"
            f"payload = {{'revision_sha': {cand_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': content, 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "agy_frozen_out"
    rc = codex_room_review.main(
        ["--commit", cand_sha, "--base", base_sha, "--repo-root", str(repo), "--out-dir", str(out_dir), "--backend", "agy"]
    )
    assert rc == 0
    pass1_res = json.loads((out_dir / "pass1.json").read_text(encoding="utf-8"))
    assert pass1_res["summary"] == "V = 2"
    assert (out_dir / "frozen" / "topstep-chart-app").is_dir()
    assert (out_dir / "frozen" / "candidate.patch").is_file()
    assert "V = 2" in (out_dir / "frozen" / "candidate.patch").read_text(encoding="utf-8")


def test_materialize_frozen_tree_from_gitignored_nested_subdir_and_codex_skip_git_check(
    tmp_path: Path,
) -> None:
    """Reject-fixes 1-3: gitignored nested repo_root must still archive full repo, use topstep-chart-app basename, and pass --skip-git-repo-check."""
    import subprocess

    from harness.scripts.schema_utils import materialize_frozen_tree

    repo = tmp_path / "topstep-chart-app"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    (repo / ".gitignore").write_text("harness/runs/\n", encoding="utf-8")
    (repo / "tracked.txt").write_text("HELLO\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    nested_repo_root = repo / "harness" / "runs" / "attempt-1" / "frozen" / "topstep-chart-app"
    nested_repo_root.mkdir(parents=True)

    info = codex_room_review.resolve_commit_info(nested_repo_root, "HEAD", None)
    assert info["candidate_sha"] == sha

    dest = tmp_path / "out" / "frozen" / "topstep-chart-app"
    mat = materialize_frozen_tree(nested_repo_root, sha, dest)
    assert (dest / "tracked.txt").read_text(encoding="utf-8") == "HELLO\n"
    assert mat["file_count"] == 2

    args_capture = tmp_path / "codex_args.json"
    codex_script = tmp_path / "fake_codex_args.py"
    prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            f"pathlib.Path({str(args_capture)!r}).write_text(json.dumps(args), encoding='utf-8')\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': 'correctness_and_tests', 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )
    run_out = tmp_path / "codex_run"
    run_out.mkdir()
    res = _run_codex_pass(
        codex_prefix=prefix,
        role="pass1",
        runtime_dir=tmp_path / "rt",
        repo_root=dest,
        schema_path=SCHEMA_PATH,
        prompt_text="review",
        out_dir=run_out,
        pass_name="pass1",
        model=None,
        timeout_sec=10.0,
        idle_timeout_sec=5.0,
    )
    assert res is not None
    captured = json.loads(args_capture.read_text(encoding="utf-8"))
    assert "--skip-git-repo-check" in captured
    assert captured[captured.index("-C") + 1] == str(dest)


def test_dry_run_refuses_completed_out_dir_without_mutating_existing_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-03 & S2-002: --dry-run must refuse overwrite and leave existing artifacts untouched."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_dry")
    out_dir = tmp_path / "completed_run"
    out_dir.mkdir()
    report_path = out_dir / "consolidated-review.json"
    prompt_path = out_dir / "pass1.prompt.md"
    report_path.write_text('{"review_gate_status": "PASSED"}\n', encoding="utf-8")
    prompt_path.write_text("original prompt\n", encoding="utf-8")
    report_bytes = report_path.read_bytes()
    prompt_bytes = prompt_path.read_bytes()

    rc = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--dry-run"]
    )
    assert rc == 2
    assert report_path.read_bytes() == report_bytes
    assert prompt_path.read_bytes() == prompt_bytes


def test_primary_reviewer_model_lock_blocks_unapproved_model_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-01 & S2-001: apply_safety_locks and codex backend must lock primary model to gpt-6.2-sol."""
    from harness.scripts.codex_room_sync import apply_safety_locks

    with pytest.raises(ValueError, match="gpt-6.2-sol"):
        apply_safety_locks({}, model_override="gemini-3.8-flash")

    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_lock")
    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    out_dir = tmp_path / "wrong_model_out"
    rc = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--backend", "codex", "--model", "other-model"]
    )
    assert rc == 2
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "BLOCKED"
    assert any("gpt-6.2-sol" in err for err in report["errors"])


def test_consolidate_short_circuits_schema_invalid_duplicate() -> None:
    """P1-06: Schema errors must short-circuit before finding dedup so malformed field types never TypeError."""
    sha = "a" * 40
    bad_f1 = _sample_finding("P1-1", "high", "Dup title")
    bad_f1["evidence"] = 123
    bad_f2 = _sample_finding("P2-1", "high", "Dup title")
    bad_f2["evidence"] = "valid"
    res_bad = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [bad_f1]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [bad_f2]),
        expected_sha=sha,
    )
    assert res_bad["review_gate_status"] == "BLOCKED"
    assert res_bad["consolidated_findings"] == []
    assert res_bad["errors"]


def test_consolidate_blocks_contradictory_changes_requested_without_blocking_findings() -> None:
    """S2-003: CHANGES_REQUESTED verdict with 0 blocking findings must block instead of passing."""
    sha = "a" * 40
    res_contradictory = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", []),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
    )
    assert res_contradictory["review_gate_status"] == "BLOCKED"
    assert any("CHANGES_REQUESTED" in e for e in res_contradictory["errors"])


def test_agy_relative_out_dir_with_large_prompt_passes_absolute_prompt_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-03: Relative --out-dir must resolve to absolute path so agy in frozen cwd can read >16k prompt file."""
    repo_dir, sha = _init_mini_git_repo(tmp_path / "repo_rel_out")
    packet_file = tmp_path / "big_packet.md"
    marker = "UNIQUE_PACKET_MARKER_P103"
    packet_file.write_text(marker + "\n" + ("X" * 18000), encoding="utf-8")

    agy_script = tmp_path / "fake_agy_read_prompt.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, re, sys\n"
            "args = sys.argv[1:]\n"
            "cli_prompt = args[args.index('-p') + 1]\n"
            "m = re.search(r'`([^`]+\\.prompt\\.md)`', cli_prompt)\n"
            "assert m is not None, f'Expected prompt file ref in: {cli_prompt[:200]}'\n"
            "p = pathlib.Path(m.group(1))\n"
            "assert p.is_absolute(), f'Prompt path must be absolute, got {p}'\n"
            "text = p.read_text(encoding='utf-8')\n"
            f"assert {marker!r} in text\n"
            "lens = 'security_and_invariants' if 'pass2' in p.name else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': str(p), 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    monkeypatch.chdir(tmp_path)

    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--task-packet",
            str(packet_file),
            "--out-dir",
            "rel_review_out",
            "--backend",
            "agy",
        ]
    )
    assert rc == 0


def test_codex_room_review_atomic_lock_blocks_concurrent_same_out_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-04 & S2-003: Atomic .review-attempt.lock must prevent concurrent runs and block before materialization."""
    import concurrent.futures
    import threading

    repo_dir, sha = _init_mini_git_repo(tmp_path / "repo_lock_race")
    out_dir = tmp_path / "shared_attempt"

    # Part A: Pre-existing lock blocks BEFORE materialize_frozen_tree is called.
    locked_dir = tmp_path / "prelocked_attempt"
    locked_dir.mkdir()
    (locked_dir / ".review-attempt.lock").write_text("existing lock\n", encoding="utf-8")

    def _forbid_materialize(*_args, **_kwargs):
        raise AssertionError("materialize_frozen_tree must not be called when lock already exists")

    monkeypatch.setattr(codex_room_review, "materialize_frozen_tree", _forbid_materialize)
    rc_pre = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(locked_dir), "--backend", "agy"]
    )
    assert rc_pre == 2
    monkeypatch.undo()

    # Part B: Two concurrent invocations racing on the exact same out_dir: exactly 1 wins (0), 1 loses (2).
    barrier = threading.Barrier(2)
    orig_resolve = codex_room_review.resolve_commit_info

    def _sync_resolve(*args, **kwargs):
        res = orig_resolve(*args, **kwargs)
        barrier.wait(timeout=5.0)
        return res

    agy_script = tmp_path / "fake_agy_race.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, sys, time\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "time.sleep(0.15)\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_commit_info", _sync_resolve)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    argv = ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--backend", "agy"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(codex_room_review.main, argv)
        f2 = pool.submit(codex_room_review.main, argv)
        results = sorted([f1.result(), f2.result()])

    assert results == [0, 2]
    assert (out_dir / ".review-attempt.lock").is_file()
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "PASSED"


def test_merge_prior_pass_findings_preserves_invalid_or_contradictory_prior_pass_across_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-003: Contradictory/invalid prior Codex pass must NOT be washed away by agy fallback."""
    repo_dir, sha = _init_policy_repo(
        tmp_path / "repo_merge_contradict", qualified_routes=["gemini-4-carbon-high"]
    )

    contradictory_p1 = _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [])
    agy_approve_p1 = _sample_pass(sha, "correctness_and_tests", "APPROVE", [])
    preserved = codex_room_review._merge_prior_pass_findings(agy_approve_p1, contradictory_p1, sha)
    assert preserved["verdict"] == "CHANGES_REQUESTED"
    assert preserved["findings"] == []

    # End-to-end: Codex pass1 returns contradictory CHANGES_REQUESTED + [], pass2 hits quota, agy APPROVEs -> BLOCKED (rc == 2)
    codex_script = tmp_path / "fake_codex_contradict.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {sha!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'CHANGES_REQUESTED', 'summary': 'contradictory', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "else:\n"
            "    print(json.dumps({'type': 'error', "
            "'message': 'usage_limit_reached - Codex CLI quota exhausted'}), flush=True)\n"
            "    sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_approve_end.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy approve', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_contradict_fallback"
    rc = codex_room_review.main(
        ["--commit", "HEAD", "--repo-root", str(repo_dir), "--out-dir", str(out_dir), "--backend", "auto"]
    )
    assert rc == 2
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "BLOCKED"


def test_consolidate_blocks_contradictory_pass_even_when_other_pass_has_blocking_finding() -> None:
    """P1-003: Pass 1 CHANGES_REQUESTED with [] must block even when Pass 2 has a valid blocking finding."""
    sha = "a" * 40
    high_finding = _sample_finding("P2-10", "high", "Real security bug")
    res = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", []),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [high_finding]),
        expected_sha=sha,
    )
    assert res["review_gate_status"] == "BLOCKED"
    assert any("Pass 1" in e and "CHANGES_REQUESTED" in e for e in res["errors"])


def test_agy_sandbox_paths_are_strictly_inside_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NC-09b: Both candidate.patch and large prompt_file must live inside the agy/codex sandbox cwd."""
    import subprocess

    repo = tmp_path / "git_repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    target = repo / "app.py"
    target.write_text("X = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "v1"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    target.write_text("X = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "v2"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    packet_file = tmp_path / "large_packet.md"
    packet_file.write_text("LARGE_PACKET_NC09B\n" + ("P" * 18000), encoding="utf-8")

    observed_calls: list[dict[str, Path]] = []
    orig_watchdog = codex_room_review._run_subprocess_with_watchdog

    def _spy_watchdog(*args, **kwargs):
        observed_calls.append({"cwd": Path(kwargs["cwd"]).resolve()})
        return orig_watchdog(*args, **kwargs)

    orig_run_agy = codex_room_review._run_agy_pass
    observed_prompts: list[Path] = []

    def _spy_run_agy(*args, **kwargs):
        observed_prompts.append(Path(kwargs["prompt_file"]).resolve())
        return orig_run_agy(*args, **kwargs)

    agy_script = tmp_path / "fake_agy_sandbox.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, re, sys\n"
            "args = sys.argv[1:]\n"
            "cli_prompt = args[args.index('-p') + 1]\n"
            "m = re.search(r'`([^`]+\\.prompt\\.md)`', cli_prompt)\n"
            "assert m is not None\n"
            "p_path = pathlib.Path(m.group(1)).resolve()\n"
            "cwd_path = pathlib.Path.cwd().resolve()\n"
            "assert p_path.is_relative_to(cwd_path), f'{p_path} not inside {cwd_path}'\n"
            "patch_path = cwd_path / 'candidate.patch'\n"
            "assert patch_path.is_file() and patch_path.resolve().is_relative_to(cwd_path)\n"
            "lens = 'security_and_invariants' if 'pass2' in p_path.name else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {cand_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'sandbox ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(codex_room_review, "_run_subprocess_with_watchdog", _spy_watchdog)
    monkeypatch.setattr(codex_room_review, "_run_agy_pass", _spy_run_agy)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_nc09b"
    rc = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(repo),
            "--task-packet",
            str(packet_file),
            "--out-dir",
            str(out_dir),
            "--backend",
            "agy",
        ]
    )
    assert rc == 0
    assert len(observed_calls) == 2
    assert len(observed_prompts) == 2
    patch_file = (out_dir / "frozen" / "candidate.patch").resolve()
    for call_meta, p_file in zip(observed_calls, observed_prompts, strict=True):
        cwd = call_meta["cwd"]
        assert patch_file.is_relative_to(cwd)
        assert p_file.is_relative_to(cwd)
        assert (cwd / "topstep-chart-app").is_dir()


def _commit_repo_change(repo_dir: Path, message: str) -> str:
    import subprocess

    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", message],
        cwd=repo_dir,
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repo_dir,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _write_repo_model_policy(
    repo_dir: Path,
    *,
    qualified_routes: list[str] | None = None,
    quota_pools: dict[str, str] | None = None,
    max_transient_retries: int = 1,
) -> Path:
    policy_dir = repo_dir / "harness"
    policy_dir.mkdir(parents=True, exist_ok=True)
    policy = {
        "schema_version": "2.0.0",
        "effective_date": "2026-11-24",
        "excluded_model_prefixes": [
            "gemini-3.8-flash",
            "gemini-4-argon",
            "gemini-pro-orchestrator-argon",
            "gemini-3.7-flash",
            "gemini-2.5-pro",
        ],
        "roles": {
            "independent_reviewer_primary": {
                "backend": "codex",
                "selected_model": "gpt-6.2-sol",
                "selected_effort": "medium",
            },
            "independent_reviewer_fallbacks": {
                "qualified_routes": qualified_routes if qualified_routes is not None else [],
                "quota_pools": quota_pools
                if quota_pools is not None
                else {
                    "gpt-6.2-sol": "openai_codex",
                    "claude-opus-5-5-medium": "anthropic_agy",
                    "gemini-4-carbon-high": "gemini_agy",
                    "gemini-4-neon-high": "gemini_agy",
                },
            },
        },
        "circuit_breakers": {
            "max_transient_retries_per_provider_pass": max_transient_retries,
        },
    }
    policy_path = policy_dir / "model-policy.json"
    policy_path.write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
    return policy_path


def _init_policy_repo(
    repo_dir: Path,
    *,
    qualified_routes: list[str] | None = None,
    quota_pools: dict[str, str] | None = None,
    max_transient_retries: int = 1,
) -> tuple[Path, str]:
    repo_path, _ = _init_mini_git_repo(repo_dir)
    _write_repo_model_policy(
        repo_path,
        qualified_routes=qualified_routes,
        quota_pools=quota_pools,
        max_transient_retries=max_transient_retries,
    )
    sha = _commit_repo_change(repo_path, "add policy")
    return repo_path, sha


def test_nc11_tool_output_with_usage_limit_does_not_trigger_quota_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NC-11: Tool/message JSONL events quoting usage_limit_reached or 429 must not fall back."""
    repo_dir, _ = _init_policy_repo(
        tmp_path / "repo_nc11", qualified_routes=["gemini-4-carbon-high"]
    )

    agy_called = tmp_path / "agy_called_nc11.flag"
    codex_script = tmp_path / "fake_codex_nc11.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "_ = sys.stdin.read()\n"
            "print(json.dumps({'type': 'item.completed', 'item': {'id': 'i1', "
            "'type': 'mcp_tool_call', 'output': 'test: usage_limit_reached 429'}}), flush=True)\n"
            "print(json.dumps({'type': 'item.completed', 'item': {'id': 'i2', "
            "'type': 'agent_message', 'text': 'Quoted usage_limit_reached'}}), flush=True)\n"
            "sys.stderr.write('Error: internal parser crash\\n')\n"
            "sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_nc11.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'ERROR'}}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_nc11"
    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 2
    assert not agy_called.exists()
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["fallback_used"] is False
    assert report["review_gate_status"] == "BLOCKED"


def test_auth_error_401_token_revoked_halts_with_blocked_auth_no_retry_no_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Auth 401/token_revoked must fail closed as BLOCKED_AUTH with no retry or fallback."""
    repo_dir, _ = _init_policy_repo(
        tmp_path / "repo_auth", qualified_routes=["gemini-4-carbon-high"]
    )

    calls_file = tmp_path / "codex_auth_calls.txt"
    agy_called = tmp_path / "agy_called_auth.flag"
    codex_script = tmp_path / "fake_codex_auth.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "_ = sys.stdin.read()\n"
            f"p = pathlib.Path({str(calls_file)!r})\n"
            "prev = p.read_text(encoding='utf-8') if p.is_file() else ''\n"
            "p.write_text(prev + 'call\\n', encoding='utf-8')\n"
            "print(json.dumps({'type': 'error', "
            "'message': '401 Unauthorized: token_revoked'}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_auth.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import pathlib\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_auth"
    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
            "--sequential",
        ]
    )
    assert rc == 2
    assert not agy_called.exists()
    assert len(calls_file.read_text(encoding="utf-8").splitlines()) == 2
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "BLOCKED_AUTH"
    assert report["fallback_used"] is False


def test_auto_backend_blocks_infra_when_qualified_routes_empty_without_cli_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When qualified_routes is [] and no --fallback-model is given, quota returns BLOCKED_INFRA."""
    repo_dir, _ = _init_policy_repo(tmp_path / "repo_empty_routes", qualified_routes=[])

    agy_called = tmp_path / "agy_called_empty.flag"
    codex_script = tmp_path / "fake_codex_quota_empty.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "_ = sys.stdin.read()\n"
            "print(json.dumps({'type': 'turn.failed', "
            "'error': {'message': 'You\\u2019ve hit your usage limit'}}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_empty.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import pathlib\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_empty_routes"
    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 2
    assert not agy_called.exists()
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "BLOCKED_INFRA"
    assert report["fallback_used"] is False
    assert "openai_codex" in report["exhausted_quota_pools"]


def test_mid_run_quota_fallback_reuses_pass1_and_runs_only_pass2_on_qualified_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pass 1 on Codex + Pass 2 curly-apostrophe quota must reuse Pass 1 and run ONLY Pass 2."""
    repo_dir, head_sha = _init_policy_repo(
        tmp_path / "repo_mid_fallback", qualified_routes=["gemini-4-carbon-high"]
    )

    agy_invocations = tmp_path / "agy_invocations.jsonl"
    codex_script = tmp_path / "fake_codex_p1_ok_p2_curly.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {head_sha!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'p1 codex ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "else:\n"
            "    print(json.dumps({'type': 'turn.failed', "
            "'error': {'message': 'You\\u2019ve hit your usage limit'}}), flush=True)\n"
            "    sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_p2_only.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "model = args[args.index('--model') + 1]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"log_p = pathlib.Path({str(agy_invocations)!r})\n"
            "prev = log_p.read_text(encoding='utf-8') if log_p.is_file() else ''\n"
            "log_p.write_text(prev + json.dumps({'model': model, 'lens': lens}) + '\\n', "
            "encoding='utf-8')\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'p2 agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'init', 'init': {'model': model}}), flush=True)\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_mid_fallback"
    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 0
    calls = [json.loads(ln) for ln in agy_invocations.read_text(encoding="utf-8").splitlines()]
    assert calls == [{"model": "gemini-4-carbon-high", "lens": "security_and_invariants"}]

    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "PASSED"
    assert report["pass1_backend"] == "codex"
    assert report["pass1_model"] == "gpt-6.2-sol"
    assert report["pass2_backend"] == "agy"
    assert report["pass2_model"] == "gemini-4-carbon-high"
    assert report["reused_passes"] == []
    assert report["exhausted_quota_pools"] == ["openai_codex"]
    assert (out_dir / "pass1.provenance.json").is_file()
    assert (out_dir / "pass2.provenance.json").is_file()


def test_qualified_routes_skips_shared_exhausted_quota_pool_and_advances_across_pools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shared exhausted pool must be skipped (neon_invocations == 0); distinct pool proceeds."""
    # Part A: Two gemini_agy models -> carbon hits RESOURCE_EXHAUSTED, neon must NOT be called.
    repo_a, sha_a = _init_policy_repo(
        tmp_path / "repo_pool_skip",
        qualified_routes=["gemini-4-carbon-high", "gemini-4-neon-high"],
    )

    codex_quota_script = tmp_path / "fake_codex_q_pool.py"
    codex_prefix = _write_fake_codex_script(
        codex_quota_script,
        (
            "import json, sys\n"
            "_ = sys.stdin.read()\n"
            "print(json.dumps({'type': 'error', 'message': 'usage_limit_reached'}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )

    agy_models_called = tmp_path / "agy_models_called.txt"
    agy_pool_script = tmp_path / "fake_agy_pool_skip.py"
    agy_prefix = _write_fake_codex_script(
        agy_pool_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "model = args[args.index('--model') + 1]\n"
            f"p = pathlib.Path({str(agy_models_called)!r})\n"
            "prev = p.read_text(encoding='utf-8') if p.is_file() else ''\n"
            "p.write_text(prev + model + '\\n', encoding='utf-8')\n"
            "if model == 'gemini-4-carbon-high':\n"
            "    err = {'error_code': 429, 'status': 'RESOURCE_EXHAUSTED', "
            "'short_error': 'quota limit reached'}\n"
            "    sys.stderr.write('AGY_ERROR: ' + json.dumps(err) + '\\n')\n"
            "    sys.exit(1)\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha_a!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_a = tmp_path / "out_pool_skip"
    rc_a = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_a),
            "--out-dir",
            str(out_a),
            "--backend",
            "auto",
        ]
    )
    assert rc_a == 2
    called_models = agy_models_called.read_text(encoding="utf-8").splitlines()
    neon_invocations = sum(1 for m in called_models if m == "gemini-4-neon-high")
    assert neon_invocations == 0
    report_a = json.loads((out_a / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report_a["review_gate_status"] == "BLOCKED_INFRA"
    assert report_a["exhausted_quota_pools"] == ["openai_codex", "gemini_agy"]

    # Part B: Distinct second pool (anthropic_agy) succeeds after gemini_agy exhausted.
    agy_models_called.unlink()
    _write_repo_model_policy(
        repo_a, qualified_routes=["gemini-4-carbon-high", "claude-opus-5-5-medium"]
    )
    sha_b = _commit_repo_change(repo_a, "add opus route")
    agy_pool_script.write_text(
        agy_pool_script.read_text(encoding="utf-8").replace(sha_a, sha_b),
        encoding="utf-8",
    )
    out_b = tmp_path / "out_pool_advance"
    rc_b = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_a),
            "--out-dir",
            str(out_b),
            "--backend",
            "auto",
        ]
    )
    assert rc_b == 0
    report_b = json.loads((out_b / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report_b["review_gate_status"] == "PASSED"
    assert report_b["review_model"] == "claude-opus-5-5-medium"
    assert report_b["exhausted_quota_pools"] == ["openai_codex", "gemini_agy"]


def test_transient_rate_or_transport_retries_only_failed_pass_once_then_blocks_infra(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Transient error retries ONLY failed pass at most once, archiving .retry0.*."""
    repo_dir, head_sha = _init_policy_repo(
        tmp_path / "repo_transient", qualified_routes=["gemini-4-carbon-high"]
    )

    p1_calls = tmp_path / "transient_p1_calls.txt"
    p2_calls = tmp_path / "transient_p2_calls.txt"
    codex_script = tmp_path / "fake_codex_transient_recover.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"p1_p = pathlib.Path({str(p1_calls)!r})\n"
            f"p2_p = pathlib.Path({str(p2_calls)!r})\n"
            "target_p = p2_p if out_path.name == 'pass2.json' else p1_p\n"
            "prev = target_p.read_text(encoding='utf-8') if target_p.is_file() else ''\n"
            "seen = len(prev.splitlines())\n"
            "target_p.write_text(prev + out_path.name + '\\n', encoding='utf-8')\n"
            "if out_path.name == 'pass2.json' and seen == 0:\n"
            "    print(json.dumps({'type': 'error', 'message': 'rate_limit_exceeded', "
            "'retry_after_sec': 0.01}), flush=True)\n"
            "    sys.exit(1)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'recovered', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)

    out_ok = tmp_path / "out_transient_recover"
    rc_ok = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_ok),
            "--backend",
            "auto",
        ]
    )
    assert rc_ok == 0
    assert len(p1_calls.read_text(encoding="utf-8").splitlines()) == 1
    assert len(p2_calls.read_text(encoding="utf-8").splitlines()) == 2
    assert (out_ok / "pass2.codex-gpt-6.2-sol-retry0.raw.jsonl").is_file()

    # Persistent 503 after 1 retry -> BLOCKED_INFRA (rc == 2), no agy fallback.
    agy_called = tmp_path / "agy_no_transient_fb.flag"
    codex_always_503 = tmp_path / "fake_codex_503.py"
    codex_503_prefix = _write_fake_codex_script(
        codex_always_503,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {head_sha!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "else:\n"
            "    sys.stderr.write('HTTP 503 upstream connect error\\n')\n"
            "    sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_unused_503.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import pathlib\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_503_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_fail = tmp_path / "out_transient_fail"
    rc_fail = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_fail),
            "--backend",
            "auto",
        ]
    )
    assert rc_fail == 2
    assert not agy_called.exists()
    report_fail = json.loads((out_fail / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report_fail["review_gate_status"] == "BLOCKED_INFRA"
    assert (out_fail / "pass1.provenance.json").is_file()


def test_agy_typed_classifier_handles_auth_quota_and_zero_token_startup_race(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AGY classifier distinguishes 401/UNAUTHENTICATED, quota, and 0-token startup retry."""
    d_auth = tmp_path / "agy_auth_dir"
    d_auth.mkdir()
    (d_auth / "pass1.stderr.log").write_text(
        'AGY_ERROR: {"error_code": 401, "status": "UNAUTHENTICATED"}\n',
        encoding="utf-8",
    )
    res_auth = codex_room_review.classify_agy_failure(d_auth, "pass1")
    assert res_auth.category == codex_room_review.OUTCOME_AUTH_ERROR

    d_quota = tmp_path / "agy_quota_dir"
    d_quota.mkdir()
    quota_ev = {
        "event": "result",
        "result": {"status": "ERROR", "error": "individual quota reached"},
    }
    (d_quota / "pass1.raw.jsonl").write_text(
        json.dumps(quota_ev) + "\n",
        encoding="utf-8",
    )
    res_quota = codex_room_review.classify_agy_failure(d_quota, "pass1")
    assert res_quota.category == codex_room_review.OUTCOME_CONFIRMED_QUOTA

    # End-to-end 0-token startup race recovers on single retry.
    repo_dir, head_sha = _init_mini_git_repo(tmp_path / "repo_agy_race")
    calls_dir = tmp_path / "agy_race_calls"
    calls_dir.mkdir()
    agy_script = tmp_path / "fake_agy_startup_race.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"p = pathlib.Path({str(calls_dir)!r}) / f'{{lens}}.log'\n"
            "prev = p.read_text(encoding='utf-8') if p.is_file() else ''\n"
            "seen = len(prev.splitlines())\n"
            "p.write_text(prev + lens + '\\n', encoding='utf-8')\n"
            "if lens == 'correctness_and_tests' and seen == 0:\n"
            "    err_ev = {'event': 'result', 'result': {'status': 'ERROR', "
            "'error': 'failed to start conversation', 'usage': {'total_tokens': 0}}}\n"
            "    print(json.dumps(err_ev), flush=True)\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {head_sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    out_dir = tmp_path / "out_agy_race"
    rc = codex_room_review.main(
        [
            "--commit",
            "HEAD",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "agy",
        ]
    )
    assert rc == 0
    assert (out_dir / f"pass1.agy-{DEFAULT_AGY_FALLBACK_MODEL}-retry0.raw.jsonl").is_file()


def test_resume_from_reuses_matching_provenance_and_rejects_stale_provenance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--resume-from reuses pass1 iff all 7 provenance fields match; rejects stale packet/SHA."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_resume", qualified_routes=["gemini-4-neon-medium"]
    )

    packet_a = tmp_path / "packet_a.md"
    packet_a.write_text("# Task Packet A\n", encoding="utf-8")
    packet_b = tmp_path / "packet_b.md"
    packet_b.write_text("# Task Packet B (changed)\n", encoding="utf-8")

    codex_calls_dir = tmp_path / "resume_codex_calls"
    codex_calls_dir.mkdir()
    codex_script = tmp_path / "fake_codex_resume.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"d = pathlib.Path({str(codex_calls_dir)!r})\n"
            "f = d / out_path.name\n"
            "prev = f.read_text(encoding='utf-8') if f.is_file() else ''\n"
            "f.write_text(prev + 'called\\n', encoding='utf-8')\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'codex p1', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "else:\n"
            "    q_ev = {'type': 'error', 'message': 'usage_limit_reached'}\n"
            "    print(json.dumps(q_ev), flush=True)\n"
            "    sys.exit(1)\n"
        ),
    )
    agy_calls_dir = tmp_path / "resume_agy_calls"
    agy_calls_dir.mkdir()
    agy_script = tmp_path / "fake_agy_resume.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"d = pathlib.Path({str(agy_calls_dir)!r})\n"
            "f = d / f'{lens}.txt'\n"
            "prev = f.read_text(encoding='utf-8') if f.is_file() else ''\n"
            "f.write_text(prev + 'called\\n', encoding='utf-8')\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(
        codex_room_review,
        "resolve_agy_command",
        lambda: (_ for _ in ()).throw(FileNotFoundError("agy unavailable")),
    )

    # Run 1: pass1 succeeds on Codex, pass2 hits quota, AGY unavailable -> BLOCKED_INFRA.
    run1_dir = tmp_path / "resume_run1"
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--task-packet",
            str(packet_a),
            "--out-dir",
            str(run1_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc1 == 2
    assert (run1_dir / "pass1.provenance.json").is_file()

    # Run 2: --resume-from run1 with matching packet + SHA and qualified --fallback-model -> reuses pass1.
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    for item in codex_calls_dir.iterdir():
        item.unlink()
    for item in agy_calls_dir.iterdir():
        item.unlink()
    run2_dir = tmp_path / "resume_run2"
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--task-packet",
            str(packet_a),
            "--resume-from",
            str(run1_dir),
            "--fallback-model",
            "gemini-4-neon-medium",
            "--out-dir",
            str(run2_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc2 == 0
    assert not (codex_calls_dir / "pass1.json").exists()
    assert (codex_calls_dir / "pass2.json").is_file()
    assert not (agy_calls_dir / "correctness_and_tests.txt").exists()
    assert (agy_calls_dir / "security_and_invariants.txt").is_file()
    report2 = json.loads((run2_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert "pass1" in report2["reused_passes"]
    assert report2["pass1_backend"] == "codex"
    assert report2["pass2_backend"] == "agy"

    # Run 3: --resume-from run1 with CHANGED packet_sha256 -> pass1 must NOT be reused!
    for item in codex_calls_dir.iterdir():
        item.unlink()
    for item in agy_calls_dir.iterdir():
        item.unlink()
    run3_dir = tmp_path / "resume_run3_stale_packet"
    rc3 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--task-packet",
            str(packet_b),
            "--resume-from",
            str(run1_dir),
            "--fallback-model",
            "gemini-4-neon-medium",
            "--out-dir",
            str(run3_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc3 == 0
    assert (codex_calls_dir / "pass1.json").is_file()
    report3 = json.loads((run3_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert "pass1" not in report3["reused_passes"]

    # Run 4: --resume-from run1 on a NEW candidate_sha -> pass1 must NOT be reused!
    (repo_dir / "extra.txt").write_text("new commit\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "commit 2")
    codex_script.write_text(
        codex_script.read_text(encoding="utf-8").replace(sha1, sha2),
        encoding="utf-8",
    )
    agy_script.write_text(
        agy_script.read_text(encoding="utf-8").replace(sha1, sha2),
        encoding="utf-8",
    )
    run4_dir = tmp_path / "resume_run4_stale_sha"
    rc4 = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--repo-root",
            str(repo_dir),
            "--task-packet",
            str(packet_a),
            "--resume-from",
            str(run1_dir),
            "--fallback-model",
            "gemini-4-neon-medium",
            "--out-dir",
            str(run4_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc4 == 0
    report4 = json.loads((run4_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert "pass1" not in report4["reused_passes"]


def test_live_model_policy_v3_promotes_neon_medium_branch3() -> None:
    """Repo harness/model-policy.json v3.0.0 promotes gemini-4-neon-medium per SPEC-3 Branch 3."""
    from harness.scripts.codex_room_sync import load_model_policy

    policy, excluded, err = load_model_policy(REPO_ROOT, require_exists=True)
    assert err is None
    assert policy is not None
    assert policy["schema_version"] == "3.0.0"

    roles = policy["roles"]
    assert roles["cli_coordinator"]["selected_model"] == "gemini-4-neon-medium"
    assert roles["app_coordinator"]["required"] is False
    assert roles["app_coordinator"]["deprecated"] is True
    assert roles["peer_escalation"]["enable_escalated_peer"] is True
    assert roles["peer_escalation"]["qualification_status"] == "option1_bounded_grant_active"
    assert (
        roles["peer_escalation"]["qualification_evidence"]
        == "harness/evidence/cycle2-benchmarks/x06-summary.json"
    )
    assert (
        roles["cli_coordinator"]["optional_t3_benchmark_status"]
        == "not_promoted_neon_medium_retained"
    )
    assert (
        roles["cli_coordinator"]["t3_benchmark_evidence"]
        == "harness/evidence/cycle2-benchmarks/t3-summary.json"
    )

    routes, routes_err = codex_room_review.extract_qualified_routes(policy, excluded)
    assert routes_err is None
    assert routes == ["gemini-4-neon-medium"]
    assert "gemini-4-carbon-high" not in routes
    assert "claude-opus-5-5-medium" not in routes
    assert codex_room_review.resolve_quota_pool("gemini-4-neon-medium", policy) == "gemini_agy"

    fb = roles["independent_reviewer_fallbacks"]
    assert fb["removed_routes"] == ["gemini-4-carbon-high"]
    assert "claude-opus-5-5-medium" in fb["unqualified_candidates_requiring_canary"]
    assert (
        fb["qualification_evidence"]["gemini-4-neon-medium"]
        == "harness/evidence/canary-neon-medium/canary-report.json"
    )
    assert (
        fb["rejected_qualification_evidence"]["claude-opus-5-5-medium"]
        == "harness/evidence/canary-opus-5-5-medium/canary-report.json"
    )

    plan = resolve_reviewer_route_plan(policy, excluded)
    assert plan.primary.backend == "codex"
    assert plan.primary.model == "gpt-6.2-sol"
    assert plan.primary.parallel_passes is True
    assert len(plan.fallbacks) == 1
    neon_route = plan.fallbacks[0]
    assert neon_route.backend == "agy"
    assert neon_route.model == "gemini-4-neon-medium"
    assert neon_route.parallel_passes is False
    assert neon_route.launch_stagger_sec == pytest.approx(0.0)
    assert neon_route.quota_pool == "gemini_agy"
    assert neon_route.max_transient_retries == 1

    neon_report_path = REPO_ROOT / fb["qualification_evidence"]["gemini-4-neon-medium"]
    opus_report_path = REPO_ROOT / fb["rejected_qualification_evidence"]["claude-opus-5-5-medium"]
    neon_report = json.loads(neon_report_path.read_text(encoding="utf-8"))
    opus_report = json.loads(opus_report_path.read_text(encoding="utf-8"))
    assert neon_report["passed"] is True
    assert opus_report["passed"] is False

    prompts_dir = REPO_ROOT / "harness" / "codex-room" / "prompts"
    live_contract_sha = codex_room_review.compute_execution_contract_sha256(
        backend="agy",
        model=neon_route.model,
        parallel_passes=neon_route.parallel_passes,
        launch_stagger_sec=neon_route.launch_stagger_sec,
        quota_pool=neon_route.quota_pool,
        max_transient_retries=neon_route.max_transient_retries,
        review_script_sha256=hashlib.sha256(
            (REPO_ROOT / "harness" / "scripts" / "codex_room_review.py").read_bytes()
        ).hexdigest(),
        sync_script_sha256=hashlib.sha256(
            (REPO_ROOT / "harness" / "scripts" / "codex_room_sync.py").read_bytes()
        ).hexdigest(),
        pass1_prompt_sha256=hashlib.sha256(
            (prompts_dir / "pass1-correctness.md").read_bytes()
        ).hexdigest(),
        pass2_prompt_sha256=hashlib.sha256(
            (prompts_dir / "pass2-security.md").read_bytes()
        ).hexdigest(),
        schema_sha256=hashlib.sha256(SCHEMA_PATH.read_bytes()).hexdigest(),
    )
    # Historical canary-neon-medium evidence is kept unchanged; TP-20261229-02 rotated
    # execution_contract_sha256 per Spec R5 (re-qualified by L4).
    assert len(neon_report["execution_contract_sha256"]) == 64
    assert len(live_contract_sha) == 64


def _setup_ledger_for_g4_test(
    repo_dir: Path,
    task_id: str,
    *,
    state: str,
    candidate_sha: str | None = None,
    last_g4_candidate_sha: str | None = None,
    last_g4_status: str | None = None,
    g4_rounds_total: int = 0,
    g4_rounds_in_packet: int = 0,
    g4_invocations_by_sha: dict[str, int] | None = None,
) -> Path:
    from harness.scripts import task_runner

    ledger_path = repo_dir / "harness" / "runs" / task_id / "ledger.json"
    ledger = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id=task_id,
        base_sha="0" * 40,
        budget_usd=6.0,
    )
    ledger["state"] = state
    ledger["candidate_sha"] = candidate_sha
    ledger["last_g4_candidate_sha"] = last_g4_candidate_sha
    ledger["last_g4_status"] = last_g4_status
    ledger["g4_rounds_total"] = g4_rounds_total
    ledger["g4_rounds_in_packet"] = g4_rounds_in_packet
    ledger["g4_invocations_by_sha"] = dict(g4_invocations_by_sha or {})
    task_runner.save_ledger(ledger_path, ledger)
    return ledger_path


def _install_counting_codex_stub(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sha: str,
    *,
    pass1_verdict: str = "APPROVE",
    pass1_findings: list[dict] | None = None,
    emit_usage: bool = False,
) -> Path:
    calls_dir = tmp_path / f"cli_calls_{sha[:8]}"
    calls_dir.mkdir(parents=True, exist_ok=True)
    script_path = tmp_path / f"fake_codex_{sha[:8]}.py"
    findings_json = json.dumps(pass1_findings or [])
    usage_line = (
        'print(json.dumps({"type": "turn.completed", "usage": '
        '{"input_tokens": 10000, "cached_input_tokens": 2000, '
        '"output_tokens": 1500}}), flush=True)\n'
        if emit_usage
        else ""
    )
    prefix = _write_fake_codex_script(
        script_path,
        (
            "import json, pathlib, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            f"cd = pathlib.Path({str(calls_dir)!r})\n"
            "cf = cd / f'{out_path.stem}.log'\n"
            "prev = cf.read_text(encoding='utf-8') if cf.is_file() else ''\n"
            "cf.write_text(prev + out_path.name + '\\n', encoding='utf-8')\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
            f"verdict = 'APPROVE' if is_p2 else {pass1_verdict!r}\n"
            f"findings = [] if is_p2 else {findings_json}\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': verdict, "
            "'summary': 'stub review', 'findings': findings, "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            f"{usage_line}"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix)
    return calls_dir


def _count_calls(calls_dir: Path) -> int:
    if not calls_dir.is_dir():
        return 0
    total = 0
    for lf in calls_dir.glob("*.log"):
        total += len([ln for ln in lf.read_text(encoding="utf-8").splitlines() if ln.strip()])
    return total


def test_g4_hard_cap_blocks_paused_budget_and_root_ceiling_without_spawning_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PAUSED_BUDGET or g4_rounds_total == 6 halts preflight with rc=2 and 0 CLI spawns."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_root_cap", qualified_routes=[])
    calls_file = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    ledger_paused = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-PAUSED",
        state="PAUSED_BUDGET",
        candidate_sha=sha1,
    )
    rc_paused = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-PAUSED",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    paused_data = json.loads(ledger_paused.read_text(encoding="utf-8"))
    assert rc_paused == 2
    assert _count_calls(calls_file) == 0
    assert paused_data["state"] == "PAUSED_BUDGET"
    assert not (repo_dir / "harness" / "runs" / "T-G4-PAUSED" / "attempts").exists()

    ledger_cap = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-ROOT-CAP",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
        g4_rounds_total=6,
        g4_rounds_in_packet=1,
    )
    rc_cap = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-ROOT-CAP",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    cap_data = json.loads(ledger_cap.read_text(encoding="utf-8"))
    assert rc_cap == 2
    assert _count_calls(calls_file) == 0
    assert cap_data["state"] == "PAUSED_BUDGET"
    assert not (repo_dir / "harness" / "runs" / "T-G4-ROOT-CAP" / "attempts").exists()


def test_g4_hard_cap_blocks_packet_ceiling_and_needs_replan_without_spawning_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """g4_rounds_in_packet == 3 or state=NEEDS_REPLAN halts preflight with rc=2 and 0 CLI."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_pkt_cap", qualified_routes=[])
    calls_file = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    ledger_pkt = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-PKT-CAP",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
        g4_rounds_total=3,
        g4_rounds_in_packet=3,
    )
    rc_pkt = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-PKT-CAP",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    pkt_data = json.loads(ledger_pkt.read_text(encoding="utf-8"))
    assert rc_pkt == 2
    assert _count_calls(calls_file) == 0
    assert pkt_data["state"] == "NEEDS_REPLAN"

    ledger_replan = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-REPLAN",
        state="NEEDS_REPLAN",
        candidate_sha=sha1,
        g4_rounds_total=2,
        g4_rounds_in_packet=2,
    )
    rc_replan = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-REPLAN",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    replan_data = json.loads(ledger_replan.read_text(encoding="utf-8"))
    assert rc_replan == 2
    assert _count_calls(calls_file) == 0
    assert replan_data["state"] == "NEEDS_REPLAN"


def test_g4_hard_cap_blocks_duplicate_same_sha_and_third_resume(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Reject 2nd invocation on same SHA without --resume-from and 3rd even with --resume-from."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_dup_sha", qualified_routes=[])
    calls_file = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    ledger_dup = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-DUP",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
    )
    rc_first = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-DUP",
            "--attempt-id",
            "att-1",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_first == 0
    assert _count_calls(calls_file) == 2

    # Force state back to REVIEW_FROZEN_G4 to verify per-SHA guard blocks re-roll independently.
    data_dup = json.loads(ledger_dup.read_text(encoding="utf-8"))
    data_dup["state"] = "REVIEW_FROZEN_G4"
    ledger_dup.write_text(json.dumps(data_dup, indent=2) + "\n", encoding="utf-8")

    rc_second = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-DUP",
            "--attempt-id",
            "att-2",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_second == 2
    assert _count_calls(calls_file) == 2

    # Resume case: 2 completed BLOCKED_INFRA attempts on sha2 -> 3rd fails on per-SHA cap.
    (repo_dir / "file2.txt").write_text("v2\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "commit sha2")
    calls_file2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    prior_dir1 = repo_dir / "harness" / "runs" / "T-G4-RES" / "attempts" / f"att-1-{sha2[:12]}"
    prior_dir2 = repo_dir / "harness" / "runs" / "T-G4-RES" / "attempts" / f"att-2-{sha2[:12]}"
    for p_dir in (prior_dir1, prior_dir2):
        p_dir.mkdir(parents=True, exist_ok=True)
        (p_dir / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": sha2,
                    "passes_completed": 1,
                    "independent_contexts": False,
                    "review_gate_status": "BLOCKED_INFRA",
                    "blocking_open_count": 0,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )
    _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-RES",
        state="BLOCKED_INFRA",
        candidate_sha=sha2,
        last_g4_candidate_sha=sha2,
        last_g4_status="BLOCKED_INFRA",
        g4_invocations_by_sha={sha2: 2},
    )
    _ = capsys.readouterr()
    rc_third = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-G4-RES",
            "--attempt-id",
            "att-3",
            "--resume-from",
            str(prior_dir2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_third = capsys.readouterr().err
    assert rc_third == 2
    assert _count_calls(calls_file2) == 0
    assert "Duplicate G4 invocation" in err_third
    assert "count=2" in err_third


def test_g4_hard_cap_blocks_ledgerless_attempts_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without ledger.json, 6 existing attempt dirs under attempts/ block the 7th G4 call."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_nolog", qualified_routes=[])
    calls_file = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    attempts_root = repo_dir / "harness" / "runs" / "T-NOLOG" / "attempts"
    for idx in range(6):
        prior_sha = f"{idx + 1}" * 40
        att_dir = attempts_root / f"20261124T00000{idx}Z-{prior_sha[:12]}"
        att_dir.mkdir(parents=True, exist_ok=True)
        (att_dir / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": prior_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "CHANGES_REQUESTED",
                    "blocking_open_count": 1,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )

    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-NOLOG",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    assert _count_calls(calls_file) == 0


def test_g4_updates_ledger_usage_rounds_and_breakers_on_changes_requested(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CHANGES_REQUESTED increments g4_rounds_total/in_packet, spend, and failure counters."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_usage", qualified_routes=[])
    finding = _sample_finding(
        "P1-10",
        "high",
        "Missing lock around shared buffer",
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:mini repo",
            "expected_failure_pattern": "mini repo",
        },
    )
    _install_counting_codex_stub(
        tmp_path,
        monkeypatch,
        sha1,
        pass1_verdict="CHANGES_REQUESTED",
        pass1_findings=[finding],
        emit_usage=True,
    )
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-G4-USAGE",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
    )

    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-USAGE",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    updated = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert rc == 1
    assert updated["spent_api_equiv_usd"] == pytest.approx(0.077, abs=1e-6)
    assert updated["g4_rounds_total"] == 1
    assert updated["g4_rounds_in_packet"] == 1
    assert updated["last_g4_candidate_sha"] == sha1
    assert updated["last_g4_status"] == "CHANGES_REQUESTED"
    assert updated["consecutive_failed_candidates"] == 1
    assert updated["candidate_sha"] is None
    assert updated["state"] == "ACTIVE_PEER_G1"


def test_g4_require_ledger_agy_dedup_and_resume_reuse_no_double_charge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify --require-ledger, AGY cumulative usage dedup, and no double-charge on reuse."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_agy_led", qualified_routes=[])
    calls_file = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    # --require-ledger without ledger.json must fail closed before spawning any CLI.
    rc_req = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-NO-LEDGER-REQ",
            "--require-ledger",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_req == 2
    assert _count_calls(calls_file) == 0

    # canary-* tasks bypass ledger/attempts enforcement cleanly.
    rc_canary = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "canary-case1",
            "--out-dir",
            str(tmp_path / "canary_out"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_canary == 0

    # AGY resume-from reuse: pass1 reused, pass2 runs with cumulative usage -> no double charge.
    prior_dir = repo_dir / "harness" / "runs" / "T-AGY-DEDUP" / "attempts" / f"att1-{sha1[:12]}"
    prior_dir.mkdir(parents=True, exist_ok=True)
    frozen_meta_dir = tmp_path / "probe_frozen"
    from harness.scripts.schema_utils import materialize_frozen_tree

    c_info = codex_room_review.resolve_commit_info(repo_dir, sha1, None)
    fmeta = materialize_frozen_tree(
        repo_dir, sha1, frozen_meta_dir, base_sha=c_info["base_sha"]
    )
    policy_sha = hashlib.sha256(
        (repo_dir / "harness" / "model-policy.json").read_bytes()
    ).hexdigest()
    schema_sha = hashlib.sha256(codex_room_review.SCHEMA_PATH.read_bytes()).hexdigest()
    default_pkt_sha = hashlib.sha256(
        b"No Task Packet file supplied; review candidate commit against AGENTS.md, "
        b"implementation_plan.md, and docs/WORKSPACE_PROTOCOL.md."
    ).hexdigest()
    p1_payload = _sample_pass(sha1, "correctness_and_tests", "APPROVE", [])
    (prior_dir / "pass1.json").write_text(json.dumps(p1_payload), encoding="utf-8")
    # Put high token usage in prior_dir/pass1.raw.jsonl to prove reused pass1 is not re-billed.
    (prior_dir / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "event": "result",
                "conversation_id": "conv-old-p1",
                "result": {
                    "status": "SUCCESS",
                    "usage": {"input_tokens": 500000, "output_tokens": 50000},
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (prior_dir / "pass1.provenance.json").write_text(
        json.dumps(
            {
                "candidate_sha": sha1,
                "base_sha": c_info["base_sha"],
                "packet_sha256": default_pkt_sha,
                "policy_sha256": policy_sha,
                "schema_sha256": schema_sha,
                "lens": "correctness_and_tests",
                "frozen_tree_sha256": fmeta["frozen_tree_sha256"],
                "backend": "agy",
                "model": "gemini-4-carbon-high",
            }
        ),
        encoding="utf-8",
    )

    agy_state_file = tmp_path / "agy_dedup_calls.txt"
    agy_script = tmp_path / "fake_agy_dedup.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            f"sf = pathlib.Path({str(agy_state_file)!r})\n"
            "n = len(sf.read_text(encoding='utf-8').splitlines()) if sf.is_file() else 0\n"
            "sf.write_text(('x\\n' * (n + 1)), encoding='utf-8')\n"
            "if n == 0:\n"
            "    print(json.dumps({'event': 'result', 'conversation_id': 'conv-agy-1', "
            "'result': {'status': 'ERROR', 'conversation_id': 'conv-agy-1', "
            "'error': '503 unavailable', "
            "'usage': {'input_tokens': 100000, 'cache_read_tokens': 0, "
            "'output_tokens': 10000, 'thinking_tokens': 4000}}}), flush=True)\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': 'security_and_invariants', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'conversation_id': 'conv-agy-1', "
            "'result': {'status': 'SUCCESS', 'conversation_id': 'conv-agy-1', "
            "'structured_output': payload, "
            "'usage': {'input_tokens': 150000, 'cache_read_tokens': 0, "
            "'output_tokens': 10000, 'thinking_tokens': 4000}}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    ledger_agy = _setup_ledger_for_g4_test(
        repo_dir,
        "T-AGY-DEDUP",
        state="BLOCKED_INFRA",
        candidate_sha=sha1,
        last_g4_candidate_sha=sha1,
        last_g4_status="BLOCKED_INFRA",
        g4_invocations_by_sha={sha1: 1},
    )
    (prior_dir / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "passes_completed": 1,
                "independent_contexts": False,
                "review_gate_status": "BLOCKED_INFRA",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    rc_agy = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-AGY-DEDUP",
            "--attempt-id",
            "att2",
            "--resume-from",
            str(prior_dir),
            "--ledger",
            str(ledger_agy),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "agy",
            "--model",
            "gemini-4-carbon-high",
        ]
    )
    assert rc_agy == 0
    att2_report = json.loads(
        (
            repo_dir / "harness" / "runs" / "T-AGY-DEDUP" / "attempts" / f"att2-{sha1[:12]}"
            / "consolidated-review.json"
        ).read_text(encoding="utf-8")
    )
    assert att2_report["reused_passes"] == ["pass1"]
    led_after = json.loads(ledger_agy.read_text(encoding="utf-8"))
    assert led_after["state"] == "READY_FOR_ACCEPTANCE"
    assert led_after["g4_rounds_total"] == 1
    assert led_after["last_g4_status"] == "PASSED"
    # Retry reported 100k and final reported 150k on conv-agy-1 -> high-water 150k ($0.375) +
    # 10k out ($0.15) = $0.525 (no 250k double-count, no thinking dup, no pass1 reuse charge).
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.525, abs=1e-6)


def test_g4_archived_retry_missing_fallback_usage_and_budget_pause_exit_two(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bill archived transient retries + primary before missing fallback, and exit 2 on PAUSED."""
    # 1. Codex pass1 hits transient error after emitting usage, retries & succeeds;
    #    pass2 hits quota; fallback agy CLI missing -> primary + retry usage billed, rc == 2.
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_retry_bill", qualified_routes=["gemini-4-carbon-high"]
    )
    retry_p1 = tmp_path / "p1_retried.flag"
    retry_p2 = tmp_path / "p2_retried.flag"
    codex_script = tmp_path / "fake_codex_retry_bill.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"rf1 = pathlib.Path({str(retry_p1)!r})\n"
            f"rf2 = pathlib.Path({str(retry_p2)!r})\n"
            "if out_path.name == 'pass1.json' and not rf1.is_file():\n"
            "    rf1.write_text('1', encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "    sys.stderr.write('503 service unavailable\\n')\n"
            "    sys.exit(1)\n"
            "if out_path.name == 'pass2.json' and not rf2.is_file():\n"
            "    rf2.write_text('1', encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "    sys.stderr.write('503 service unavailable\\n')\n"
            "    sys.exit(1)\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "else:\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "    print(json.dumps({'type': 'error', 'message': 'usage_limit_reached'}), "
            "flush=True)\n"
            "    sys.exit(1)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(
        codex_room_review,
        "resolve_agy_command",
        lambda: (_ for _ in ()).throw(FileNotFoundError("agy missing")),
    )

    ledger_retry = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-RETRY-BILL", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    rc_retry = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-RETRY-BILL",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc_retry == 2
    led_retry = json.loads(ledger_retry.read_text(encoding="utf-8"))
    assert led_retry["state"] == "BLOCKED_INFRA"
    assert led_retry["active_g4_reservations"] == {}
    # 4 turn.completed logs (pass1.retry0 + pass1 + pass2.retry0 + pass2.codex-failed):
    # each = 10k * $2.50/1M ($0.025) + 1k * $12/1M ($0.012) = $0.037 -> 4 * 0.037 = $0.148
    assert led_retry["spent_api_equiv_usd"] == pytest.approx(0.148, abs=1e-6)

    # 2. Both passes APPROVE (PASSED), yet G4 spend exceeds budget -> PAUSED_BUDGET & rc=2.
    repo2, sha2 = _init_policy_repo(tmp_path / "repo_tight_budget", qualified_routes=[])
    _install_counting_codex_stub(tmp_path, monkeypatch, sha2, emit_usage=True)
    from harness.scripts import task_runner

    ledger_tight = repo2 / "harness" / "runs" / "T-G4-TIGHT" / "ledger.json"
    lt = task_runner.init_or_load_ledger(
        ledger_tight, root_task_id="T-G4-TIGHT", base_sha="0" * 40, budget_usd=0.05
    )
    lt["state"] = "REVIEW_FROZEN_G4"
    lt["candidate_sha"] = sha2
    task_runner.save_ledger(ledger_tight, lt)

    rc_tight = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-G4-TIGHT",
            "--repo-root",
            str(repo2),
            "--backend",
            "codex",
        ]
    )
    lt_after = json.loads(ledger_tight.read_text(encoding="utf-8"))
    assert lt_after["spent_api_equiv_usd"] == pytest.approx(0.077, abs=1e-6)
    assert lt_after["state"] == "PAUSED_BUDGET"
    assert rc_tight == 2


def test_g4_custom_out_dir_bypass_and_concurrent_race_at_cap_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Block ledgerless custom --out-dir bypass and serialize concurrent threads at cap=6."""
    import threading

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_custom_out", qualified_routes=[])
    calls_dir = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    # 1. Ledgerless task with custom --out-dir outside attempts/: 2nd call on same SHA -> rc=2.
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-CUSTOM-OUT",
            "--out-dir",
            str(tmp_path / "custom_1"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc1 == 0
    assert _count_calls(calls_dir) == 2

    rc_dup = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-CUSTOM-OUT",
            "--out-dir",
            str(tmp_path / "custom_2"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_dup == 2
    assert _count_calls(calls_dir) == 2
    assert not (tmp_path / "custom_2" / "frozen").exists()

    # 2. Seed tracker to 5 completed rounds on T-RACE-CAP and race 2 threads on custom --out-dir.
    from harness.scripts import task_runner

    (repo_dir / "r5.txt").write_text("r5\n", encoding="utf-8")
    sha_a = _commit_repo_change(repo_dir, "race sha a")
    (repo_dir / "r6.txt").write_text("r6\n", encoding="utf-8")
    sha_b = _commit_repo_change(repo_dir, "race sha b")

    tracker_path = task_runner.default_g4_tracker_path("T-RACE-CAP", repo_root=repo_dir)
    tracker = task_runner.load_g4_tracker(tracker_path, task_id="T-RACE-CAP")
    tracker["completed_rounds"] = 5
    task_runner.save_g4_tracker(tracker_path, tracker)

    race_calls = tmp_path / "race_calls"
    race_calls.mkdir()
    race_script = tmp_path / "fake_codex_race.py"
    race_prefix = _write_fake_codex_script(
        race_script,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "time.sleep(0.15)\n"
            f"rcd = pathlib.Path({str(race_calls)!r})\n"
            "(rcd / f'{out_path.parent.name}_{out_path.stem}.log').write_text('1', "
            "encoding='utf-8')\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
            "sha_val = None\n"
            "for ln in prompt.splitlines():\n"
            "    if ln.strip().startswith('- **Candidate SHA**:'):\n"
            "        sha_val = ln.split('`')[1]\n"
            "        break\n"
            "payload = {'revision_sha': sha_val, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: race_prefix)

    barrier = threading.Barrier(2)
    results: dict[str, int] = {}
    out_a = tmp_path / "race_out_a"
    out_b = tmp_path / "race_out_b"

    def _worker(tag: str, target_sha: str, target_out: Path) -> None:
        barrier.wait(timeout=5.0)
        results[tag] = codex_room_review.main(
            [
                "--commit",
                target_sha,
                "--task-id",
                "T-RACE-CAP",
                "--out-dir",
                str(target_out),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "codex",
            ]
        )

    t1 = threading.Thread(target=_worker, args=("a", sha_a, out_a))
    t2 = threading.Thread(target=_worker, args=("b", sha_b, out_b))
    t1.start()
    t2.start()
    t1.join(timeout=15.0)
    t2.join(timeout=15.0)

    assert sorted(results.values()) == [0, 2]
    loser_out = out_a if results["a"] == 2 else out_b
    assert not (loser_out / "frozen").exists()
    assert not (loser_out / ".review-attempt.lock").exists()
    tracker_after = json.loads(tracker_path.read_text(encoding="utf-8"))
    assert tracker_after["completed_rounds"] == 6
    assert tracker_after["in_flight"] == {}

    # 7th distinct-SHA call with custom --out-dir must also exit 2.
    (repo_dir / "r7.txt").write_text("r7\n", encoding="utf-8")
    sha_c = _commit_repo_change(repo_dir, "race sha c")
    out_c = tmp_path / "race_out_c"
    rc7 = codex_room_review.main(
        [
            "--commit",
            sha_c,
            "--task-id",
            "T-RACE-CAP",
            "--out-dir",
            str(out_c),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc7 == 2
    assert not (out_c / "frozen").exists()


def test_g4_union_counts_legacy_attempts_and_custom_out_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preflight counts exact union of legacy attempts/ dirs and custom --out-dir runs."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_union_g4", qualified_routes=[])
    attempts_root = repo_dir / "harness" / "runs" / "T-UNION-G4" / "attempts"
    for idx in range(5):
        p_sha = f"{idx + 1}" * 40
        p_dir = attempts_root / f"20261124T00000{idx}Z-{p_sha[:12]}"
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

    calls1 = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    custom_out_6 = tmp_path / "custom_union_6"
    rc6 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-UNION-G4",
            "--out-dir",
            str(custom_out_6),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc6 == 0
    assert _count_calls(calls1) == 2

    (repo_dir / "u7.txt").write_text("u7\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "union commit 7")
    calls2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    custom_out_7 = tmp_path / "custom_union_7"
    rc7 = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-UNION-G4",
            "--out-dir",
            str(custom_out_7),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc7 == 2
    assert _count_calls(calls2) == 0
    assert not (custom_out_7 / "frozen").exists()


def test_g4_blocks_inflight_resume_and_non_infra_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject --resume-from when active in-flight exists or prior verdict != BLOCKED_INFRA."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_res_guard", qualified_routes=[])
    finding = _sample_finding(
        "P1-99",
        "high",
        "Blocking finding",
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:mini repo",
            "expected_failure_pattern": "mini repo",
        },
    )
    calls_dir = _install_counting_codex_stub(
        tmp_path,
        monkeypatch,
        sha1,
        pass1_verdict="CHANGES_REQUESTED",
        pass1_findings=[finding],
    )
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-RES-GUARD", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out1 = repo_dir / "harness" / "runs" / "T-RES-GUARD" / "attempts" / f"att1-{sha1[:12]}"
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-GUARD",
            "--out-dir",
            str(out1),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc1 == 1
    assert _count_calls(calls_dir) == 2

    # Sequential --resume-from after CHANGES_REQUESTED must fail closed even if state tampered.
    led_tamper = task_runner.load_ledger(ledger_path)
    led_tamper["state"] = "BLOCKED_INFRA"
    task_runner.save_ledger(ledger_path, led_tamper)
    out2 = tmp_path / "res_after_cr"
    rc_after_cr = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-GUARD",
            "--resume-from",
            str(out1),
            "--out-dir",
            str(out2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_after_cr == 2
    assert _count_calls(calls_dir) == 2

    # Concurrent in-flight reservation must block --resume-from on BLOCKED_INFRA ledger.
    (repo_dir / "res2.txt").write_text("r2\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "inflight resume commit")
    calls2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    prior_inf = (
        repo_dir / "harness" / "runs" / "T-RES-INFLIGHT" / "attempts" / f"att1-{sha2[:12]}"
    )
    prior_inf.mkdir(parents=True, exist_ok=True)
    (prior_inf / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha2,
                "review_gate_status": "BLOCKED_INFRA",
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    led_inf = _setup_ledger_for_g4_test(
        repo_dir,
        "T-RES-INFLIGHT",
        state="BLOCKED_INFRA",
        candidate_sha=sha2,
        last_g4_candidate_sha=sha2,
        g4_invocations_by_sha={sha2: 1},
    )
    t_inf_path = task_runner.default_g4_tracker_path("T-RES-INFLIGHT", repo_root=repo_dir)
    t_inf = task_runner.load_g4_tracker(t_inf_path, task_id="T-RES-INFLIGHT")
    t_inf["in_flight"]["active-1"] = {
        "candidate_sha": sha2,
        "out_dir": task_runner._norm_attempt_dir(prior_inf),
    }
    task_runner.save_g4_tracker(t_inf_path, t_inf)
    ld_inf = task_runner.load_ledger(led_inf)
    ld_inf["active_g4_reservations"] = {"active-1": {"candidate_sha": sha2}}
    ld_inf["last_g4_status"] = "BLOCKED_INFRA"
    task_runner.save_ledger(led_inf, ld_inf)

    rc_inf = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-RES-INFLIGHT",
            "--resume-from",
            str(prior_inf),
            "--out-dir",
            str(tmp_path / "res_inflight_out"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_inf == 2
    assert _count_calls(calls2) == 0

    # Finalization guard: prior CHANGES_REQUESTED on sha1 must never become READY_FOR_ACCEPTANCE.
    led_final = task_runner.load_ledger(ledger_path)
    led_final["state"] = "REVIEW_FROZEN_G4"
    led_final["candidate_sha"] = sha1
    task_runner.save_ledger(ledger_path, led_final)
    t_guard_path = task_runner.default_g4_tracker_path("T-RES-GUARD", repo_root=repo_dir)
    p1_state = codex_room_review.PassState(
        pass_name="pass1", lens="correctness_and_tests", backend="codex", model="gpt-6.2-sol"
    )
    p2_state = codex_room_review.PassState(
        pass_name="pass2",
        lens="security_and_invariants",
        backend="codex",
        model="gpt-6.2-sol",
    )
    final_state = codex_room_review._record_g4_outcome(
        t_guard_path,
        ledger_path,
        None,
        task_id="T-RES-GUARD",
        git_top=repo_dir,
        out_dir=tmp_path / "res_finalize_probe",
        candidate_sha=sha1,
        report={"review_gate_status": "PASSED", "errors": []},
        states={"pass1": p1_state, "pass2": p2_state},
        reused_passes=["pass1", "pass2"],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
    )
    assert final_state == "BLOCKED"
    led_checked = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_checked["state"] == "BLOCKED"
    assert led_checked["candidate_sha"] is None


def test_g4_codex_and_agy_retries_preserve_all_archives_and_bill_accurately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex retry + quota -> AGY fallback retry preserves all archives and bills both."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_dual_retry", qualified_routes=["gemini-4-carbon-high"]
    )
    codex_calls = tmp_path / "dual_codex_count.txt"
    codex_script = tmp_path / "fake_codex_dual_retry.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "    sys.exit(0)\n"
            f"cf = pathlib.Path({str(codex_calls)!r})\n"
            "n = len(cf.read_text(encoding='utf-8').splitlines()) if cf.is_file() else 0\n"
            "cf.write_text('x\\n' * (n + 1), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
            "if n == 0:\n"
            "    sys.stderr.write('503 service unavailable\\n')\n"
            "    sys.exit(1)\n"
            "print(json.dumps({'type': 'error', 'message': 'usage_limit_reached'}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    agy_calls = tmp_path / "dual_agy_count.txt"
    agy_script = tmp_path / "fake_agy_dual_retry.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            f"af = pathlib.Path({str(agy_calls)!r})\n"
            "n = len(af.read_text(encoding='utf-8').splitlines()) if af.is_file() else 0\n"
            "af.write_text('x\\n' * (n + 1), encoding='utf-8')\n"
            "if n == 0:\n"
            "    print(json.dumps({'event': 'result', 'conversation_id': 'conv-dual-p2', "
            "'result': {'status': 'ERROR', 'conversation_id': 'conv-dual-p2', "
            "'error': '503 service unavailable', "
            "'usage': {'input_tokens': 100000, 'cache_read_tokens': 0, "
            "'output_tokens': 10000, 'thinking_tokens': 2000}}}), flush=True)\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': 'security_and_invariants', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'conversation_id': 'conv-dual-p2', "
            "'result': {'status': 'SUCCESS', 'conversation_id': 'conv-dual-p2', "
            "'structured_output': payload, "
            "'usage': {'input_tokens': 150000, 'cache_read_tokens': 0, "
            "'output_tokens': 10000, 'thinking_tokens': 2000}}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-DUAL-RETRY", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = repo_dir / "harness" / "runs" / "T-DUAL-RETRY" / "attempts" / f"att1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-DUAL-RETRY",
            "--out-dir",
            str(out_dir),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 0
    assert (out_dir / "pass2.codex-gpt-6.2-sol-retry0.raw.jsonl").is_file()
    assert (out_dir / "pass2.codex-failed.raw.jsonl").is_file()
    assert (out_dir / "pass2.agy-gemini-4-carbon-high-retry0.raw.jsonl").is_file()
    assert (out_dir / "pass2.raw.jsonl").is_file()

    # Wait: pass1 ($0.037) + codex p2 retry0 ($0.037) + codex p2 failed ($0.037) +
    # agy high-water 150k/10k ($0.525) = $0.636.
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.636, abs=1e-6)
    assert led_after["state"] == "READY_FOR_ACCEPTANCE"


def test_g4_cross_process_os_lock_race_for_sixth_slot(tmp_path: Path) -> None:
    """Two real OS child processes racing for the 6th G4 slot serialize with rc {0, 2}."""
    repo_dir, _ = _init_policy_repo(tmp_path / "repo_proc_race", qualified_routes=[])
    (repo_dir / "pr5.txt").write_text("p5\n", encoding="utf-8")
    sha_a = _commit_repo_change(repo_dir, "proc race sha a")
    (repo_dir / "pr6.txt").write_text("p6\n", encoding="utf-8")
    sha_b = _commit_repo_change(repo_dir, "proc race sha b")

    attempts_root = repo_dir / "harness" / "runs" / "T-PROC-RACE" / "attempts"
    for idx in range(5):
        p_sha = f"{idx + 1}" * 40
        p_dir = attempts_root / f"20261124T00000{idx}Z-{p_sha[:12]}"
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

    fake_codex = tmp_path / "proc_fake_codex.py"
    _write_fake_codex_script(
        fake_codex,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "time.sleep(0.25)\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
            "sha_val = None\n"
            "for ln in prompt.splitlines():\n"
            "    if ln.strip().startswith('- **Candidate SHA**:'):\n"
            "        sha_val = ln.split('`')[1]\n"
            "        break\n"
            "payload = {'revision_sha': sha_val, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )

    go_flag = tmp_path / "proc_go.flag"
    driver = tmp_path / "proc_driver.py"
    driver.write_text(
        (
            "import pathlib, sys, time\n"
            "from harness.scripts import codex_room_review\n"
            "repo_root, sha, out_dir, ready_f, go_f, codex_sc = sys.argv[1:7]\n"
            "codex_room_review.verify_role = lambda role, root: {'ok': True, 'errors': []}\n"
            "codex_room_review.resolve_codex_command = lambda: [sys.executable, codex_sc]\n"
            "pathlib.Path(ready_f).write_text('1', encoding='utf-8')\n"
            "deadline = time.monotonic() + 15.0\n"
            "while not pathlib.Path(go_f).is_file() and time.monotonic() < deadline:\n"
            "    time.sleep(0.01)\n"
            "rc = codex_room_review.main([\n"
            "    '--commit', sha, '--task-id', 'T-PROC-RACE',\n"
            "    '--out-dir', out_dir, '--repo-root', repo_root, '--backend', 'codex',\n"
            "])\n"
            "sys.exit(rc)\n"
        ),
        encoding="utf-8",
    )

    ready_a = tmp_path / "ready_a.flag"
    ready_b = tmp_path / "ready_b.flag"
    out_a = tmp_path / "proc_out_a"
    out_b = tmp_path / "proc_out_b"
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)

    proc_a = subprocess.Popen(
        [
            sys.executable,
            str(driver),
            str(repo_dir),
            sha_a,
            str(out_a),
            str(ready_a),
            str(go_flag),
            str(fake_codex),
        ],
        env=env,
        cwd=str(REPO_ROOT),
    )
    proc_b = subprocess.Popen(
        [
            sys.executable,
            str(driver),
            str(repo_dir),
            sha_b,
            str(out_b),
            str(ready_b),
            str(go_flag),
            str(fake_codex),
        ],
        env=env,
        cwd=str(REPO_ROOT),
    )
    import time

    deadline = time.monotonic() + 15.0
    while (not ready_a.is_file() or not ready_b.is_file()) and time.monotonic() < deadline:
        time.sleep(0.02)
    go_flag.write_text("go\n", encoding="utf-8")
    rc_a = proc_a.wait(timeout=30)
    rc_b = proc_b.wait(timeout=30)

    assert sorted([rc_a, rc_b]) == [0, 2]
    loser_out = out_a if rc_a == 2 else out_b
    assert not (loser_out / "frozen").exists()
    assert not (loser_out / ".review-attempt.lock").exists()
    from harness.scripts import task_runner

    t_path = task_runner.default_g4_tracker_path("T-PROC-RACE", repo_root=repo_dir)
    t_after = json.loads(t_path.read_text(encoding="utf-8"))
    assert t_after["completed_rounds"] == 1
    assert t_after["in_flight"] == {}
    assert len(t_after["completed_attempts"]) == 6


def test_g4_persists_non_canonical_attempts_across_out_dir_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Custom X/attempts/* discovered on call 6 are persisted in tracker across out-dir switch."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_persist_ext", qualified_routes=[])
    custom_x_attempts = tmp_path / "custom_x" / "attempts"
    for idx in range(5):
        p_sha = f"{idx + 1}" * 40
        p_dir = custom_x_attempts / f"a{idx + 1}-{p_sha[:12]}"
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

    calls1 = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    out6 = custom_x_attempts / f"a6-{sha1[:12]}"
    rc6 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-EXT-PERSIST",
            "--out-dir",
            str(out6),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc6 == 0
    assert _count_calls(calls1) == 2

    t_path = task_runner.default_g4_tracker_path("T-EXT-PERSIST", repo_root=repo_dir)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-EXT-PERSIST")
    canon_attempts = repo_dir / "harness" / "runs" / "T-EXT-PERSIST" / "attempts"
    union_check = task_runner.collect_g4_attempt_union([canon_attempts], t_data)
    assert union_check["total_rounds"] == 6

    (repo_dir / "ext7.txt").write_text("ext7\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "ext switch commit 7")
    calls2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    out7 = tmp_path / "custom_y" / "a7"
    rc7 = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-EXT-PERSIST",
            "--out-dir",
            str(out7),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc7 == 2
    assert _count_calls(calls2) == 0

    # G5 receipt.py also observes >= 6 rounds from g4-tracker.json (and blocks at 7).
    extra_canon = canon_attempts / f"a_extra-{sha2[:12]}"
    extra_canon.mkdir(parents=True, exist_ok=True)
    (extra_canon / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha2,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    v_path = tmp_path / "v_ext.json"
    r_path = tmp_path / "r_ext.json"
    v_path.write_text(
        json.dumps({"status": "VERIFIED", "phase": 1, "git_sha": sha2, "steps": []}),
        encoding="utf-8",
    )
    r_path.write_text(
        json.dumps(
            {
                "revision_sha": sha2,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    rec_eval = receipt_mod.evaluate_receipt(
        task_id="T-EXT-PERSIST",
        phase=1,
        base_sha="0" * 40,
        candidate_sha=sha2,
        verifier_data=json.loads(v_path.read_text(encoding="utf-8")),
        review_data=json.loads(r_path.read_text(encoding="utf-8")),
        repo_root=repo_dir,
    )
    assert rec_eval["conclusion"] == "BLOCKED"
    assert any("7" in b and "max_g4_rounds_per_root_task" in b for b in rec_eval["blockers"])


def test_g4_rejects_resume_from_missing_consolidated_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--resume-from to a directory missing consolidated-review.json fails closed (rc == 2)."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_missing_rev", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    empty_dir = tmp_path / "empty_prior_dir"
    empty_dir.mkdir()
    _setup_ledger_for_g4_test(
        repo_dir,
        "T-RES-EMPTY-LED",
        state="BLOCKED_INFRA",
        candidate_sha=sha1,
        last_g4_candidate_sha=sha1,
        last_g4_status="BLOCKED_INFRA",
        g4_invocations_by_sha={sha1: 1},
    )
    rc_led = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-EMPTY-LED",
            "--resume-from",
            str(empty_dir),
            "--out-dir",
            str(tmp_path / "out_res_empty_led"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_led == 2
    assert _count_calls(calls) == 0

    # Also fail closed in ledgerless mode when sha1 was already invoked once.
    t_path = task_runner.default_g4_tracker_path("T-RES-EMPTY-NOLOG", repo_root=repo_dir)
    t_nolog = task_runner.load_g4_tracker(t_path, task_id="T-RES-EMPTY-NOLOG")
    t_nolog["in_flight"]["res-abort"] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(empty_dir),
    }
    t_nolog["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(t_path, t_nolog)
    codex_room_review._release_g4_reservation_on_abort(
        t_path, None, "res-abort", git_top=repo_dir, candidate_sha=sha1
    )
    t_after_abort = task_runner.load_g4_tracker(t_path, task_id="T-RES-EMPTY-NOLOG")
    norm_empty = task_runner._norm_attempt_dir(empty_dir)
    assert t_after_abort["completed_attempts"][norm_empty]["status"] == "ABORTED"

    rc_nolog = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-EMPTY-NOLOG",
            "--resume-from",
            str(empty_dir),
            "--out-dir",
            str(tmp_path / "out_res_empty_nolog"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_nolog == 2
    assert _count_calls(calls) == 0

    # Zero prior SHA invocations: empty tracker (effective_sha == 0) must still fail closed.
    out_zero_nolog = tmp_path / "out_res_zero_nolog"
    rc_zero_nolog = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-EMPTY-ZERO-NOLOG",
            "--resume-from",
            str(empty_dir),
            "--out-dir",
            str(out_zero_nolog),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_zero_nolog == 2
    assert _count_calls(calls) == 0
    assert not (out_zero_nolog / "frozen").exists()
    assert not (out_zero_nolog / ".review-attempt.lock").exists()
    t_zero_path = task_runner.default_g4_tracker_path(
        "T-RES-EMPTY-ZERO-NOLOG", repo_root=repo_dir
    )
    if t_zero_path.is_file():
        assert task_runner.load_g4_tracker(t_zero_path)["in_flight"] == {}

    # Zero prior SHA invocations: fresh REVIEW_FROZEN_G4 ledger (sha_count == 0) fails closed.
    led_zero_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-RES-EMPTY-ZERO-LED",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
    )
    out_zero_led = tmp_path / "out_res_zero_led"
    rc_zero_led = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-EMPTY-ZERO-LED",
            "--resume-from",
            str(empty_dir),
            "--out-dir",
            str(out_zero_led),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_zero_led == 2
    assert _count_calls(calls) == 0
    assert not (out_zero_led / "frozen").exists()
    assert not (out_zero_led / ".review-attempt.lock").exists()
    assert task_runner.load_ledger(led_zero_path)["active_g4_reservations"] == {}
    t_zero_led_path = task_runner.default_g4_tracker_path(
        "T-RES-EMPTY-ZERO-LED", repo_root=repo_dir
    )
    if t_zero_led_path.is_file():
        assert task_runner.load_g4_tracker(t_zero_led_path)["in_flight"] == {}


def test_g4_persists_lock_only_attempts_across_out_dir_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """5 bare lock-only dirs block fail-closed; 5 completed attempts seed across --out-dir switch."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_lock_ext", qualified_routes=[])
    custom_x_attempts = tmp_path / "custom_lock_x" / "attempts"
    for idx in range(5):
        p_sha = f"{idx + 1}" * 40
        p_dir = custom_x_attempts / f"a{idx + 1}-{p_sha[:12]}"
        p_dir.mkdir(parents=True, exist_ok=True)
        (p_dir / ".review-attempt.lock").write_text(
            json.dumps({"candidate_sha": p_sha, "task_id": "T-EXT-LOCK"}),
            encoding="utf-8",
        )

    calls0 = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    out6_lock = custom_x_attempts / f"a6-{sha1[:12]}"
    rc6_lock = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-EXT-LOCK",
            "--out-dir",
            str(out6_lock),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc6_lock == 2
    assert _count_calls(calls0) == 0
    assert not out6_lock.exists()

    repo_dir_c, sha1_c = _init_policy_repo(tmp_path / "repo_completed_ext", qualified_routes=[])
    custom_completed_attempts = tmp_path / "custom_completed_x" / "attempts"
    for idx in range(5):
        p_sha = f"{idx + 1}" * 40
        p_dir = custom_completed_attempts / f"a{idx + 1}-{p_sha[:12]}"
        p_dir.mkdir(parents=True, exist_ok=True)
        (p_dir / ".review-attempt.lock").write_text(
            json.dumps({"candidate_sha": p_sha, "task_id": "T-EXT-COMPLETED"}),
            encoding="utf-8",
        )
        (p_dir / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": p_sha,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "review_gate_status": "CHANGES_REQUESTED",
                    "blocking_open_count": 0,
                    "consolidated_findings": [],
                }
            ),
            encoding="utf-8",
        )

    calls1 = _install_counting_codex_stub(tmp_path, monkeypatch, sha1_c)
    out6 = custom_completed_attempts / f"a6-{sha1_c[:12]}"
    rc6 = codex_room_review.main(
        [
            "--commit",
            sha1_c,
            "--task-id",
            "T-EXT-COMPLETED",
            "--out-dir",
            str(out6),
            "--repo-root",
            str(repo_dir_c),
            "--backend",
            "codex",
        ]
    )
    assert rc6 == 0
    assert _count_calls(calls1) == 2

    (repo_dir_c / "l7.txt").write_text("l7\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir_c, "completed ext commit 7")
    calls2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    rc7 = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-EXT-COMPLETED",
            "--out-dir",
            str(tmp_path / "custom_completed_y" / "a7"),
            "--repo-root",
            str(repo_dir_c),
            "--backend",
            "codex",
        ]
    )
    assert rc7 == 2
    assert _count_calls(calls2) == 0

    t_path = task_runner.default_g4_tracker_path("T-EXT-COMPLETED", repo_root=repo_dir_c)
    t_data = task_runner.load_g4_tracker(t_path, task_id="T-EXT-COMPLETED")
    canon_attempts = repo_dir_c / "harness" / "runs" / "T-EXT-COMPLETED" / "attempts"
    assert task_runner.collect_g4_attempt_union([canon_attempts], t_data)["total_rounds"] >= 6

    extra = canon_attempts / f"att-extra-{sha2[:12]}"
    extra.mkdir(parents=True, exist_ok=True)
    (extra / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha2,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    rec = receipt_mod.evaluate_receipt(
        task_id="T-EXT-COMPLETED",
        phase=1,
        base_sha="0" * 40,
        candidate_sha=sha2,
        verifier_data={"status": "VERIFIED", "phase": 1, "git_sha": sha2, "steps": []},
        review_data={
            "revision_sha": sha2,
            "passes_completed": 2,
            "independent_contexts": True,
            "review_gate_status": "PASSED",
            "blocking_open_count": 0,
            "consolidated_findings": [],
        },
        repo_root=repo_dir_c,
    )
    assert rec["conclusion"] == "BLOCKED"
    assert any("7" in b and "max_g4_rounds_per_root_task" in b for b in rec["blockers"])


def test_g4_pauses_budget_when_committed_spend_with_active_reservations_exceeds_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """spent + active_reservations > limit pauses G4 at finalize and blocks G5 receipt."""
    from harness.scripts import receipt as receipt_mod
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_committed_bud", qualified_routes=[])
    _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=True)

    ledger_path = repo_dir / "harness" / "runs" / "T-COMMITTED-BUD" / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-COMMITTED-BUD", base_sha="0" * 40, budget_usd=10.0
    )
    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = sha1
    led["spent_api_equiv_usd"] = 9.0
    led["active_reservations"] = {"res-1": 0.99}
    task_runner.save_ledger(ledger_path, led)

    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-COMMITTED-BUD",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["spent_api_equiv_usd"] == pytest.approx(9.077, abs=1e-6)
    assert led_after["state"] == "PAUSED_BUDGET"

    # Even if state were coerced back to READY_FOR_ACCEPTANCE, G5 still blocks on committed > limit.
    led_tamper = task_runner.load_ledger(ledger_path)
    led_tamper["state"] = "READY_FOR_ACCEPTANCE"
    led_tamper["candidate_sha"] = sha1
    task_runner.save_ledger(ledger_path, led_tamper)
    v_path = tmp_path / "v_comm.json"
    r_path = tmp_path / "r_comm.json"
    v_path.write_text(
        json.dumps(
            {
                "status": "VERIFIED",
                "phase": 1,
                "git_sha": sha1,
                "worktree_dirty": False,
                "steps": [
                    {"name": "arch_check", "status": "PASSED", "exit_code": 0},
                    {"name": "harness_ruff", "status": "PASSED", "exit_code": 0},
                    {"name": "harness_pytest", "status": "PASSED", "exit_code": 0},
                    {"name": "backend_ruff", "status": "PASSED", "exit_code": 0},
                    {"name": "backend_pytest", "status": "PASSED", "exit_code": 0},
                ],
            }
        ),
        encoding="utf-8",
    )
    r_path.write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "PASSED",
                "blocking_open_count": 0,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    out_g5 = tmp_path / "out_g5_comm"
    rc_g5 = receipt_mod.main(
        [
            "--task-id",
            "T-COMMITTED-BUD",
            "--phase",
            "1",
            "--base-sha",
            "0" * 40,
            "--candidate-sha",
            sha1,
            "--verifier-json",
            str(v_path),
            "--review-json",
            str(r_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_g5),
        ]
    )
    assert rc_g5 == 2
    rec_g5 = json.loads((out_g5 / "receipt.json").read_text(encoding="utf-8"))
    assert rec_g5["conclusion"] == "BLOCKED"
    assert any("committed spend" in b for b in rec_g5["blockers"])


def test_g4_root_discovery_foreign_ledger_monotonic_counter_and_reused_billing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify root discovery, foreign ledger rejection, monotonic legacy_untracked_rounds, reuse."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_a6_cov", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    # 1. Root ledger ROOT paused while child task_id=CHILD-V2 runs without --ledger.
    root_ledger = _setup_ledger_for_g4_test(
        repo_dir, "ROOT", state="PAUSED_BUDGET", candidate_sha=sha1
    )
    r_data = task_runner.load_ledger(root_ledger)
    r_data["task_id"] = "CHILD-V2"
    task_runner.save_ledger(root_ledger, r_data)
    rc_root = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-V2",
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_root == 2
    assert _count_calls(calls) == 0

    # 2. Foreign --ledger OTHER/ledger.json with --task-id PAUSED-TASK must be rejected (rc == 2).
    _setup_ledger_for_g4_test(
        repo_dir, "PAUSED-TASK", state="PAUSED_BUDGET", candidate_sha=sha1
    )
    other_ledger = _setup_ledger_for_g4_test(
        repo_dir, "OTHER", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    rc_foreign = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "PAUSED-TASK",
            "--ledger",
            str(other_ledger),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_foreign == 2
    assert _count_calls(calls) == 0

    # 3. Counter-only tracker (completed_rounds=5) + 1 filesystem dir across 2 consecutive calls.
    mono_tracker_path = task_runner.default_g4_tracker_path("T-MONO-CNT", repo_root=repo_dir)
    mono_tracker = task_runner.load_g4_tracker(mono_tracker_path, task_id="T-MONO-CNT")
    mono_tracker["completed_rounds"] = 5
    mono_tracker.pop("legacy_untracked_rounds", None)
    task_runner.save_g4_tracker(mono_tracker_path, mono_tracker)

    mono_att1 = (
        repo_dir / "harness" / "runs" / "T-MONO-CNT" / "attempts" / f"att1-{sha1[:12]}"
    )
    mono_att1.mkdir(parents=True, exist_ok=True)
    (mono_att1 / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "CHANGES_REQUESTED",
                "blocking_open_count": 1,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )

    (repo_dir / "mono2.txt").write_text("m2\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "mono commit 2")
    calls2 = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    for idx in range(2):
        rc_m = codex_room_review.main(
            [
                "--commit",
                sha2,
                "--task-id",
                "T-MONO-CNT",
                "--out-dir",
                str(tmp_path / f"mono_out_{idx}"),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc_m == 2
        assert _count_calls(calls2) == 0
        t_cur = task_runner.load_g4_tracker(mono_tracker_path, task_id="T-MONO-CNT")
        u_cur = task_runner.collect_g4_attempt_union(
            [repo_dir / "harness" / "runs" / "T-MONO-CNT" / "attempts"], t_cur
        )
        assert u_cur["total_rounds"] == 6

    # 4. Direct _bill_pass_raw_logs(..., reused_passes=["pass1"]) skips billing pass1.raw.jsonl.
    bill_dir = tmp_path / "direct_bill_dir"
    bill_dir.mkdir()
    (bill_dir / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 10000, "cached_input_tokens": 0, "output_tokens": 1000},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    p1 = codex_room_review.PassState(
        pass_name="pass1", lens="correctness_and_tests", backend="codex", model="gpt-6.2-sol"
    )
    p2 = codex_room_review.PassState(
        pass_name="pass2", lens="security_and_invariants", backend="codex", model="gpt-6.2-sol"
    )
    led_reused = _setup_ledger_for_g4_test(
        repo_dir, "T-BILL-REUSE", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    codex_room_review._bill_pass_raw_logs(
        led_reused,
        out_dir=bill_dir,
        states={"pass1": p1, "pass2": p2},
        reused_passes=["pass1"],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
    )
    assert json.loads(led_reused.read_text(encoding="utf-8"))["spent_api_equiv_usd"] == 0.0
    codex_room_review._bill_pass_raw_logs(
        led_reused,
        out_dir=bill_dir,
        states={"pass1": p1, "pass2": p2},
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
    )
    assert json.loads(led_reused.read_text(encoding="utf-8"))["spent_api_equiv_usd"] == (
        pytest.approx(0.037, abs=1e-6)
    )


def test_g4_ledgerless_root_packet_blocks_child_task_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without ledger.json, CHILD-V2 declaring Root Task ID=ROOT shares ROOT's 6 attempts."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_nolog_root", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)

    root_attempts = repo_dir / "harness" / "runs" / "ROOT" / "attempts"
    for idx in range(6):
        p_sha = f"{idx + 1}" * 40
        p_dir = root_attempts / f"att-{idx}-{p_sha[:12]}"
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

    pkt = tmp_path / "child_v2_packet.md"
    pkt.write_text(
        "# Task Packet\n\n- **Root Task ID**: `ROOT`\n- **Task ID**: `CHILD-V2`\n",
        encoding="utf-8",
    )
    child_out = tmp_path / "child_v2_out"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-V2",
            "--task-packet",
            str(pkt),
            "--out-dir",
            str(child_out),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    assert _count_calls(calls) == 0
    assert not (child_out / "frozen").exists()


def test_g4_resume_preserves_blocking_findings_when_provenance_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Provenance-mismatched --resume-from preserves prior CHANGES_REQUESTED findings."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_res_preserve", qualified_routes=[])
    finding = _sample_finding(
        "P1-77",
        "high",
        "Critical unhandled exception",
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:mini repo",
            "expected_failure_pattern": "mini repo",
        },
    )
    findings_json = json.dumps([finding])

    p2_fail_flag = tmp_path / "p2_fail_once.flag"
    codex_script = tmp_path / "fake_codex_res_preserve.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"flag = pathlib.Path({str(p2_fail_flag)!r})\n"
            "if not flag.is_file():\n"
            "    if out_path.name == 'pass1.json':\n"
            f"        payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            f"'verdict': 'CHANGES_REQUESTED', 'summary': 'bad', 'findings': {findings_json}, "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "        out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "        sys.exit(0)\n"
            "    print(json.dumps({'type': 'error', 'message': 'usage_limit_reached'}), "
            "flush=True)\n"
            "    sys.exit(1)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'new clean pass', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)

    pkt = tmp_path / "pkt_res_1.md"
    pkt.write_text("# Task Packet v1\n", encoding="utf-8")
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-RES-PRESERVE", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    att1 = repo_dir / "harness" / "runs" / "T-RES-PRESERVE" / "attempts" / f"att1-{sha1[:12]}"
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-PRESERVE",
            "--task-packet",
            str(pkt),
            "--out-dir",
            str(att1),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc1 == 2

    # Invalidate 7-tuple provenance by editing packet, and return APPROVE on resumed passes.
    pkt.write_text("# Task Packet v1 amended\n", encoding="utf-8")
    p2_fail_flag.write_text("1", encoding="utf-8")
    att2 = repo_dir / "harness" / "runs" / "T-RES-PRESERVE" / "attempts" / f"att2-{sha1[:12]}"
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RES-PRESERVE",
            "--task-packet",
            str(pkt),
            "--resume-from",
            str(att1),
            "--out-dir",
            str(att2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc2 == 1
    report2 = json.loads((att2 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report2["review_gate_status"] == "CHANGES_REQUESTED"
    assert report2["blocking_open_count"] == 1
    assert any(f.get("id") == "P1-77" for f in report2["consolidated_findings"])
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] != "READY_FOR_ACCEPTANCE"
    assert led_after["candidate_sha"] is None


def test_g4_stale_reservation_ignored_after_replan_barrier(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stale G4 completion after packet_version replan bills spend without clobbering state."""
    import threading

    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_stale_res", qualified_routes=[])
    entered_flag = tmp_path / "codex_entered.flag"
    release_flag = tmp_path / "codex_release.flag"

    codex_script = tmp_path / "fake_codex_barrier.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            f"entered = pathlib.Path({str(entered_flag)!r})\n"
            f"release = pathlib.Path({str(release_flag)!r})\n"
            "entered.write_text('1', encoding='utf-8')\n"
            "deadline = time.monotonic() + 15.0\n"
            "while not release.is_file() and time.monotonic() < deadline:\n"
            "    time.sleep(0.02)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 0, 'output_tokens': 1000}}), "
            "flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-STALE-RES", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    rc_box: list[int] = []

    def _run_g4() -> None:
        rc_box.append(
            codex_room_review.main(
                [
                    "--commit",
                    sha1,
                    "--task-id",
                    "T-STALE-RES",
                    "--out-dir",
                    str(tmp_path / "stale_res_out"),
                    "--repo-root",
                    str(repo_dir),
                    "--backend",
                    "codex",
                ]
            )
        )

    th = threading.Thread(target=_run_g4)
    th.start()
    import time

    deadline = time.monotonic() + 15.0
    while not entered_flag.is_file() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert entered_flag.is_file()

    # Simulate packet_version advance while stale G4 is blocked inside reviewer subprocess.
    with task_runner._ledger_lock(ledger_path):
        cur = task_runner.load_ledger(ledger_path)
        cur["packet_version"] = 2
        cur["task_id"] = "T-STALE-RES-V2"
        cur["candidate_sha"] = None
        cur["g4_rounds_in_packet"] = 0
        cur["state"] = "ACTIVE_PEER_G1"
        task_runner.save_ledger(ledger_path, cur)

    release_flag.write_text("go\n", encoding="utf-8")
    th.join(timeout=20.0)

    assert rc_box == [2]
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] == "ACTIVE_PEER_G1"
    assert led_after["candidate_sha"] is None
    assert led_after["g4_rounds_in_packet"] == 0
    assert led_after["g4_rounds_total"] == 0
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.074, abs=1e-6)
    assert any(ev.get("kind") == "G4_STALE_RESERVATION_IGNORED" for ev in led_after["events"])


def test_codex_5h_window_exhausted_preflight_triggers_agy_fallback_and_strips_pii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Real JSON-RPC app-server probe detects 5h window 100%, skips codex exec, strips PII."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_5h_guard", qualified_routes=["gemini-4-carbon-high"]
    )
    rt_root = tmp_path / "codex_rt_5h"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    exec_calls = tmp_path / "codex_exec_5h_calls"
    exec_calls.mkdir()
    pct_file = tmp_path / "codex_window_pct.txt"
    fake_codex = tmp_path / "fake_codex_app_server.py"
    codex_prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, os, pathlib, sys\n"
            f"pct_p = pathlib.Path({str(pct_file)!r})\n"
            f"exec_d = pathlib.Path({str(exec_calls)!r})\n"
            "if len(sys.argv) > 1 and sys.argv[1] == 'app-server':\n"
            "    assert pathlib.Path(os.environ['CODEX_HOME']).name == 'topstep-review-pass1'\n"
            "    pct = float(pct_p.read_text(encoding='utf-8').strip())\n"
            "    for raw in sys.stdin:\n"
            "        raw = raw.strip()\n"
            "        if not raw:\n"
            "            continue\n"
            "        msg = json.loads(raw)\n"
            "        mid = msg.get('id')\n"
            "        method = msg.get('method')\n"
            "        if method == 'initialize':\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': "
            "{'userAgent': 'codex-test'}}), flush=True)\n"
            "        elif method == 'account/rateLimits/read':\n"
            "            res = {'rateLimits': {'limitId': 'codex', "
            "'accountId': 'acct-secret-pii-999', "
            "'primary': {'usedPercent': pct, 'windowDurationMins': 300, 'resetsAt': 1795651200}, "
            "'secondary': {'usedPercent': 12.0, 'windowDurationMins': 10080, "
            "'resetsAt': 1796000000}, "
            "'credits': {'hasCredits': True, 'unlimited': False, 'balance': '50.0'}, "
            "'ordinaryUsageAllowed': True, 'spendControlReached': False}}\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': res}), "
            "flush=True)\n"
            "    sys.exit(0)\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "(exec_d / f'{out_path.stem}.log').write_text('exec\\n', encoding='utf-8')\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'codex ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )

    agy_calls = tmp_path / "agy_5h_calls"
    agy_calls.mkdir()
    fake_agy = tmp_path / "fake_agy_5h.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, pathlib, sys\n"
            f"ad = pathlib.Path({str(agy_calls)!r})\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            "(ad / f'{lens}.log').write_text('agy\\n', encoding='utf-8')\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    # Case 1: primary.usedPercent == 90.0 under --backend auto -> 0 codex exec calls, agy fallback.
    pct_file.write_text("90.0", encoding="utf-8")
    out_auto = tmp_path / "out_5h_auto"
    rc_auto = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_auto),
            "--backend",
            "auto",
        ]
    )
    assert rc_auto == 0
    assert _count_calls(exec_calls) == 0
    assert _count_calls(agy_calls) == 2
    rep_auto = json.loads((out_auto / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_auto["review_backend"] == "agy"
    assert rep_auto["fallback_used"] is True
    assert "codex_5h_window_exhausted" in rep_auto["fallback_reason"]
    assert "openai_codex" in rep_auto["exhausted_quota_pools"]
    rl_snap_text = (out_auto / "codex-ratelimits-preflight.json").read_text(encoding="utf-8")
    assert "accountId" not in rl_snap_text
    assert "acct-secret-pii-999" not in rl_snap_text

    # Case 2: primary.usedPercent == 90.0 under --backend codex -> 0 calls -> BLOCKED_INFRA.
    for old_f in agy_calls.iterdir():
        old_f.unlink()
    out_codex_only = tmp_path / "out_5h_codex_only"
    rc_only = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_codex_only),
            "--backend",
            "codex",
        ]
    )
    assert rc_only == 2
    assert _count_calls(exec_calls) == 0
    assert _count_calls(agy_calls) == 0
    rep_only = json.loads(
        (out_codex_only / "consolidated-review.json").read_text(encoding="utf-8")
    )
    assert rep_only["review_gate_status"] == "BLOCKED_INFRA"

    # Case 3: primary.usedPercent == 89.0 (< 90) under --backend auto -> codex exec runs (2 calls).
    pct_file.write_text("89.0", encoding="utf-8")
    out_ok = tmp_path / "out_5h_ok"
    rc_ok = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_ok),
            "--backend",
            "auto",
        ]
    )
    assert rc_ok == 0
    assert _count_calls(exec_calls) == 2
    assert _count_calls(agy_calls) == 0
    rep_ok = json.loads((out_ok / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_ok["review_backend"] == "codex"
    assert rep_ok["fallback_used"] is False

    # Case 4: Top-level ordinaryUsageAllowed=False triggers codex_usage_disallowed cleanly.
    disallowed, d_reason, d_snap = codex_room_review.evaluate_codex_window_exhaustion(
        {"ordinaryUsageAllowed": False, "rateLimits": {"primary": {"usedPercent": 20}}}
    )
    assert disallowed is True
    assert d_reason is not None and "codex_usage_disallowed" in d_reason
    assert isinstance(d_snap, dict) and d_snap.get("ordinaryUsageAllowed") is False


def test_codex_window_guard_secondary_snake_case_invalid_config_and_probe_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """5h guard handles secondary 100%, snake_case fields, invalid config, and probe timeout."""
    sec_hit, sec_reason, _ = codex_room_review.evaluate_codex_window_exhaustion(
        {"rateLimits": {"primary": {"usedPercent": 10.0}, "secondary": {"usedPercent": 100.0}}}
    )
    assert sec_hit is True
    assert sec_reason is not None and "secondary_window_exhausted" in sec_reason

    snake_hit, snake_reason, _ = codex_room_review.evaluate_codex_window_exhaustion(
        {"rate_limits": {"primary": {"used_percent": 90.0}}}
    )
    assert snake_hit is True
    assert snake_reason is not None and "codex_5h_window_exhausted" in snake_reason

    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_bad_cfg", qualified_routes=["gemini-4-carbon-high"]
    )
    pol_path = repo_dir / "harness" / "model-policy.json"
    pol = json.loads(pol_path.read_text(encoding="utf-8"))
    pol["roles"]["independent_reviewer_primary"]["primary_window_exhausted_percent"] = "ninety"
    pol_path.write_text(json.dumps(pol, indent=2), encoding="utf-8")
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    rt_root = tmp_path / "rt_bad_cfg"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    out_dir = tmp_path / "out_bad_cfg"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 2
    assert _count_calls(calls) == 0

    pid_file = tmp_path / "hung_probe.pid"
    hanging_script = tmp_path / "fake_codex_hang_probe.py"
    hang_prefix = _write_fake_codex_script(
        hanging_script,
        (
            "import os, pathlib, time\n"
            f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
            "time.sleep(60)\n"
        ),
    )
    res = codex_room_review.probe_codex_rate_limits(
        hang_prefix,
        rt_root / "topstep-review-pass1",
        init_timeout_sec=0.25,
        read_timeout_sec=0.25,
    )
    assert res is None
    hung_pid = int(pid_file.read_text(encoding="utf-8").strip())
    import time as _time

    deadline = _time.monotonic() + 1.5
    while _is_pid_alive(hung_pid) and _time.monotonic() < deadline:
        _time.sleep(0.05)
    assert not _is_pid_alive(hung_pid)


def test_g4_canary_prefix_with_attempts_or_packet_enforces_caps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """canary-* task_id cannot bypass G4 caps when attempts/ or Root Task ID is present."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_canary_cap", qualified_routes=[])
    root_attempts = repo_dir / "harness" / "runs" / "ROOT" / "attempts"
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
    pkt = tmp_path / "canary_packet.md"
    pkt.write_text("# Task Packet\n\n- **Root Task ID**: `ROOT`\n", encoding="utf-8")
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    out_dir = repo_dir / "harness" / "runs" / "canary-bypass" / "attempts" / f"r1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "canary-bypass",
            "--task-packet",
            str(pkt),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    assert _count_calls(calls) == 0
    assert not out_dir.exists()


def test_g4_sibling_child_runs_union_persists_tracker_and_fails_closed_on_corrupt_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sibling child attempts count toward root cap, persist, and corrupt tracker blocks."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_sib_union", qualified_routes=[])
    root_attempts = repo_dir / "harness" / "runs" / "ROOT" / "attempts"
    for idx in range(5):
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

    c1_dir = repo_dir / "harness" / "runs" / "CHILD-V1"
    c1_dir.mkdir(parents=True, exist_ok=True)
    (c1_dir / "packet.md").write_text(
        "# Packet\n\n- **Root Task ID**: `ROOT`\n- **Packet Version**: `1`\n",
        encoding="utf-8",
    )
    c1_sha = "6" * 40
    c1_att = c1_dir / "attempts" / f"att-6-{c1_sha[:12]}"
    c1_att.mkdir(parents=True, exist_ok=True)
    (c1_att / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": c1_sha,
                "passes_completed": 2,
                "independent_contexts": True,
                "review_gate_status": "CHANGES_REQUESTED",
                "blocking_open_count": 1,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    c2_pkt = tmp_path / "child_v2_packet.md"
    c2_pkt.write_text(
        "# Packet\n\n- **Root Task ID**: `ROOT`\n- **Packet Version**: `2`\n",
        encoding="utf-8",
    )

    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    rt_root = tmp_path / "rt_sib"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    out_c2 = repo_dir / "harness" / "runs" / "CHILD-V2" / "attempts" / f"r7-{sha1[:12]}"
    rc_c2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-V2",
            "--task-packet",
            str(c2_pkt),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_c2),
            "--backend",
            "codex",
        ]
    )
    assert rc_c2 == 2
    assert _count_calls(calls) == 0
    assert not out_c2.exists()
    root_tracker = json.loads(
        (repo_dir / "harness" / "runs" / "ROOT" / "g4-tracker.json").read_text(
            encoding="utf-8"
        )
    )
    assert len(root_tracker["completed_attempts"]) == 6

    # Corrupt root g4-tracker.json fails closed (rc=2, no CLI calls).
    (repo_dir / "harness" / "runs" / "ROOT" / "g4-tracker.json").write_text(
        "{corrupt-json", encoding="utf-8"
    )
    out_bad = tmp_path / "out_corrupt_trk"
    rc_bad = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-V2",
            "--task-packet",
            str(c2_pkt),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_bad),
            "--backend",
            "codex",
        ]
    )
    assert rc_bad == 2
    assert _count_calls(calls) == 0
    assert not out_bad.exists()


def test_g4_ledgerless_packet_epoch_cap_blocks_fourth_round_same_packet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ledgerless G4 stops on 4th round for same packet.md and resets after packet bump."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_pkt_epoch", qualified_routes=[])
    pkt_path = repo_dir / "harness" / "runs" / "T-PKT-EP" / "packet.md"
    pkt_path.parent.mkdir(parents=True, exist_ok=True)
    pkt_path.write_text(
        "# Packet\n\n- **Root Task ID**: `T-PKT-EP`\n- **Packet Version**: `1`\n",
        encoding="utf-8",
    )
    rt_root = tmp_path / "rt_pkt_ep"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    (rt_root / "topstep-review-pass2").mkdir(parents=True)

    shas = [sha1]
    for idx in range(2, 6):
        (repo_dir / "app.py").write_text(f"x = {idx}\n", encoding="utf-8")
        shas.append(_commit_repo_change(repo_dir, f"c{idx}"))

    for idx in range(3):
        calls = _install_counting_codex_stub(tmp_path, monkeypatch, shas[idx])
        out_r = pkt_path.parent / "attempts" / f"r{idx + 1}-{shas[idx][:12]}"
        rc = codex_room_review.main(
            [
                "--commit",
                shas[idx],
                "--task-id",
                "T-PKT-EP",
                "--task-packet",
                str(pkt_path),
                "--runtime-root",
                str(rt_root),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_r),
                "--backend",
                "codex",
            ]
        )
        assert rc == 0
        assert _count_calls(calls) == 2

    calls4 = _install_counting_codex_stub(tmp_path, monkeypatch, shas[3])
    out_4 = pkt_path.parent / "attempts" / f"r4-{shas[3][:12]}"
    rc4 = codex_room_review.main(
        [
            "--commit",
            shas[3],
            "--task-id",
            "T-PKT-EP",
            "--task-packet",
            str(pkt_path),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_4),
            "--backend",
            "codex",
        ]
    )
    assert rc4 == 2
    assert _count_calls(calls4) == 0
    assert not out_4.exists()

    # Bump Packet Version -> new epoch allows round 4/6.
    pkt_path.write_text(
        "# Packet\n\n- **Root Task ID**: `T-PKT-EP`\n- **Packet Version**: `2`\n",
        encoding="utf-8",
    )
    calls5 = _install_counting_codex_stub(tmp_path, monkeypatch, shas[3])
    rc5 = codex_room_review.main(
        [
            "--commit",
            shas[3],
            "--task-id",
            "T-PKT-EP",
            "--task-packet",
            str(pkt_path),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_4),
            "--backend",
            "codex",
        ]
    )
    assert rc5 == 0
    assert _count_calls(calls5) == 2


def test_g4_preflight_blocks_when_spent_plus_reserved_exceeds_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G4 preflight blocks PAUSED_BUDGET when spent + active_reservations exceeds limit."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_preflight_res", qualified_routes=[])
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-PRE-BUD",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
    )
    ledger = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
    ledger["budget_limit_usd"] = 1.0
    ledger["spent_api_equiv_usd"] = 0.7
    ledger["active_reservations"] = {"peer-1": 0.4}
    task_runner.save_ledger(ledger_path, ledger)

    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    out_dir = repo_dir / "harness" / "runs" / "T-PRE-BUD" / "attempts" / f"r1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-PRE-BUD",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    assert _count_calls(calls) == 0
    assert not out_dir.exists()
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] == "PAUSED_BUDGET"
    assert any(ev.get("kind") == "BUDGET_EXCEEDED_G4_PREFLIGHT" for ev in led_after["events"])


def _is_pid_alive(pid: int) -> bool:
    import ctypes

    if os.name == "nt":
        process_query_limited = 0x1000
        still_active = 259
        error_access_denied = 5
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = k32.OpenProcess(process_query_limited, False, pid)
        if not handle:
            return ctypes.get_last_error() == error_access_denied
        try:
            exit_code = ctypes.c_ulong(0)
            if not k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == still_active
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_codex_5h_allowlist_strips_nested_oauth_cookies_and_unknown_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """codex-ratelimits-preflight.json allows only safe primitives and strips OAuth secrets."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_allowlist", qualified_routes=["gemini-4-carbon-high"]
    )
    rt_root = tmp_path / "rt_allowlist"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    fake_codex = tmp_path / "fake_codex_oauth_probe.py"
    codex_prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, sys\n"
            "if sys.argv[1:2] == ['app-server']:\n"
            "    for raw in sys.stdin:\n"
            "        raw = raw.strip()\n"
            "        if not raw: continue\n"
            "        msg = json.loads(raw)\n"
            "        mid, method = msg.get('id'), msg.get('method')\n"
            "        if method == 'initialize':\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': {}}), "
            "flush=True)\n"
            "        elif method == 'account/rateLimits/read':\n"
            "            res = {\n"
            "                'access_token': 'secret-top-at',\n"
            "                'cookies': 'secret-cookie-1',\n"
            "                'rateLimits': {\n"
            "                    'limitId': 'codex',\n"
            "                    'accountId': 'secret-acct',\n"
            "                    'accessToken': 'secret-camel-at',\n"
            "                    'refresh_token': 'secret-rt',\n"
            "                    'oauthToken': 'secret-oauth',\n"
            "                    'primary': {'usedPercent': 92.5, 'resetsAt': 1795651200, "
            "'window_minutes': 300, 'refreshToken': 'secret-nested-rt'},\n"
            "                    'secondary': {'usedPercent': 10.0, 'resetsAt': 1796000000},\n"
            "                    'credits': {'hasCredits': True, 'unlimited': False, "
            "'balance': '99', 'sessionKey': 'secret-cred'},\n"
            "                },\n"
            "            }\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': res}), "
            "flush=True)\n"
            "    sys.exit(0)\n"
            "sys.exit(1)\n"
        ),
    )
    fake_agy = tmp_path / "fake_agy_allowlist.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_allowlist"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 0
    snap_raw = (out_dir / "codex-ratelimits-preflight.json").read_text(encoding="utf-8")
    assert "secret-" not in snap_raw
    for bad_key in (
        "access_token",
        "accessToken",
        "refresh_token",
        "refreshToken",
        "oauthToken",
        "cookies",
        "accountId",
        "sessionKey",
        "balance",
    ):
        assert bad_key not in snap_raw
    snap = json.loads(snap_raw)
    assert set(snap.keys()) == {
        "limitId",
        "planType",
        "ordinaryUsageAllowed",
        "spendControlReached",
        "rateLimitReachedType",
        "primary",
        "secondary",
        "credits",
    }
    assert set(snap["primary"].keys()) == {"usedPercent", "windowDurationMins", "resetsAt"}
    assert snap["primary"]["windowDurationMins"] == 300
    assert set(snap["credits"].keys()) == {"hasCredits", "unlimited"}
    _, _, snake_snap = codex_room_review.evaluate_codex_window_exhaustion(
        {
            "rate_limits": {
                "primary": {"used_percent": 50.0, "window_minutes": 300, "resets_at": 1795530291}
            }
        }
    )
    assert isinstance(snake_snap, dict)
    assert snake_snap["primary"]["windowDurationMins"] == 300


def test_g4_hybrid_packet_cap_blocks_when_ledger_packet_lower_than_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hybrid G4 blocks NEEDS_REPLAN when tracker packet rounds == 3 even if ledger has 0."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_hybrid_pkt", qualified_routes=[])
    pkt = repo_dir / "harness" / "runs" / "T-HYB-PKT" / "packet.md"
    pkt.parent.mkdir(parents=True, exist_ok=True)
    pkt.write_text("# Packet\n\n- **Root Task ID**: `T-HYB-PKT`\n- **Packet Version**: `1`\n")
    epoch = task_runner.extract_packet_epoch(pkt)
    assert epoch is not None

    trk_path = task_runner.default_g4_tracker_path("T-HYB-PKT", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-HYB-PKT")
    trk["completed_rounds"] = 3
    trk["packet_rounds"][epoch] = 3
    task_runner.save_g4_tracker(trk_path, trk)

    (repo_dir / "app.py").write_text("x = 99\n", encoding="utf-8")
    sha4 = _commit_repo_change(repo_dir, "cand4")
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-HYB-PKT",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha4,
        g4_rounds_total=3,
        g4_rounds_in_packet=0,
    )
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha4)
    out_dir = pkt.parent / "attempts" / f"r4-{sha4[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha4,
            "--task-id",
            "T-HYB-PKT",
            "--task-packet",
            str(pkt),
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    assert _count_calls(calls) == 0
    assert not out_dir.exists()
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] == "NEEDS_REPLAN"
    assert any(ev.get("kind") == "G4_PACKET_CAP_REPLAN" for ev in led_after["events"])


def test_g4_counter_only_sha_invocations_sum_across_trackers_and_block_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Distinct counter-only sha_invocations sum across root/sibling and stay idempotent."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_sha_gcounter", qualified_routes=[])
    root_trk_path = task_runner.default_g4_tracker_path("ROOT-SHA", repo_root=repo_dir)
    root_trk = task_runner.load_g4_tracker(root_trk_path, task_id="ROOT-SHA")
    root_trk["completed_rounds"] = 1
    root_trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(root_trk_path, root_trk)

    c1_dir = repo_dir / "harness" / "runs" / "CHILD-S1"
    c1_dir.mkdir(parents=True, exist_ok=True)
    (c1_dir / "packet.md").write_text(
        "# P\n\n- **Root Task ID**: `ROOT-SHA`\n", encoding="utf-8"
    )
    c1_trk = task_runner.load_g4_tracker(c1_dir / "g4-tracker.json", task_id="CHILD-S1")
    c1_trk["completed_rounds"] = 1
    c1_trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(c1_dir / "g4-tracker.json", c1_trk)

    resume_dir = tmp_path / "prior_infra"
    resume_dir.mkdir()
    (resume_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": sha1, "review_gate_status": "BLOCKED_INFRA"}),
        encoding="utf-8",
    )
    c2_pkt = tmp_path / "c2_sha.md"
    c2_pkt.write_text("# P\n\n- **Root Task ID**: `ROOT-SHA`\n", encoding="utf-8")

    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    for idx in (1, 2):
        out_dir = (
            repo_dir / "harness" / "runs" / "CHILD-S2" / "attempts" / f"r{idx}-{sha1[:12]}"
        )
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                "CHILD-S2",
                "--task-packet",
                str(c2_pkt),
                "--resume-from",
                str(resume_dir),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc == 2
        assert _count_calls(calls) == 0
        assert not out_dir.exists()

    persisted = json.loads(root_trk_path.read_text(encoding="utf-8"))
    assert persisted["sha_invocations"][sha1] == 2
    assert persisted["completed_rounds"] == 2


def test_g4_valid_json_wrong_field_type_tracker_fails_closed_no_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Valid-JSON tracker with malformed field types blocks G4 before creating artifacts."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_bad_type_trk", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    root_trk = repo_dir / "harness" / "runs" / "ROOT-BT" / "g4-tracker.json"
    root_trk.parent.mkdir(parents=True, exist_ok=True)
    root_trk.write_text(
        json.dumps({"schema_version": 1, "task_id": "ROOT-BT", "in_flight": ["x"]}),
        encoding="utf-8",
    )
    out1 = repo_dir / "harness" / "runs" / "ROOT-BT" / "attempts" / f"r1-{sha1[:12]}"
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "ROOT-BT",
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out1),
            "--backend",
            "codex",
        ]
    )
    assert rc1 == 2
    assert _count_calls(calls) == 0
    assert not out1.exists()

    # Valid root tracker + wrong-type sibling tracker also fails closed.
    root_trk.write_text(
        json.dumps({"schema_version": 1, "task_id": "ROOT-BT", "completed_rounds": 0}),
        encoding="utf-8",
    )
    sib_dir = repo_dir / "harness" / "runs" / "SIB-BT"
    sib_dir.mkdir(parents=True, exist_ok=True)
    (sib_dir / "packet.md").write_text("# P\n\n- **Root Task ID**: `ROOT-BT`\n")
    (sib_dir / "g4-tracker.json").write_text(
        json.dumps({"schema_version": 1, "task_id": "SIB-BT", "packet_rounds": []}),
        encoding="utf-8",
    )
    child_pkt = tmp_path / "child_bt.md"
    child_pkt.write_text("# P\n\n- **Root Task ID**: `ROOT-BT`\n")
    out2 = repo_dir / "harness" / "runs" / "CHILD-BT" / "attempts" / f"r1-{sha1[:12]}"
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-BT",
            "--task-packet",
            str(child_pkt),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out2),
            "--backend",
            "codex",
        ]
    )
    assert rc2 == 2
    assert _count_calls(calls) == 0
    assert not out2.exists()


def test_g4_child_in_flight_does_not_persist_zombie_lock_in_root_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rejecting a sibling while CHILD-V1 is in_flight must not leave a zombie lock in ROOT."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_zombie_lock", qualified_routes=[])
    rt_root = tmp_path / "rt_zombie"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    (rt_root / "topstep-review-pass2").mkdir(parents=True)

    c1_dir = repo_dir / "harness" / "runs" / "CHILD-V1"
    c1_dir.mkdir(parents=True, exist_ok=True)
    (c1_dir / "packet.md").write_text(
        "# P\n\n- **Root Task ID**: `ROOT-ZF`\n", encoding="utf-8"
    )
    c1_trk_path = c1_dir / "g4-tracker.json"
    c1_trk = task_runner.load_g4_tracker(c1_trk_path, task_id="CHILD-V1")
    c1_trk["in_flight"]["live-c1"] = {"candidate_sha": sha1, "out_dir": "custom_c1_out"}
    task_runner.save_g4_tracker(c1_trk_path, c1_trk)

    c2_pkt = tmp_path / "c2_zf.md"
    c2_pkt.write_text("# P\n\n- **Root Task ID**: `ROOT-ZF`\n", encoding="utf-8")
    (repo_dir / "app.py").write_text("x = 2\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "cand2")

    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha2)
    out_c2 = repo_dir / "harness" / "runs" / "CHILD-V2" / "attempts" / f"r1-{sha2[:12]}"
    rc_blocked = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "CHILD-V2",
            "--task-packet",
            str(c2_pkt),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_c2),
            "--backend",
            "codex",
        ]
    )
    assert rc_blocked == 2
    assert _count_calls(calls) == 0
    assert not out_c2.exists()
    root_trk_path = task_runner.default_g4_tracker_path("ROOT-ZF", repo_root=repo_dir)
    if root_trk_path.is_file():
        assert json.loads(root_trk_path.read_text(encoding="utf-8")).get("in_flight") == {}

    # Simulate CHILD-V1 finishing and clearing its own in_flight slot; CHILD-V2 must succeed.
    c1_trk["in_flight"] = {}
    task_runner.save_g4_tracker(c1_trk_path, c1_trk)
    rc_ok = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "CHILD-V2",
            "--task-packet",
            str(c2_pkt),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_c2),
            "--backend",
            "codex",
        ]
    )
    assert rc_ok == 0
    assert _count_calls(calls) == 2
    assert json.loads(root_trk_path.read_text(encoding="utf-8")).get("in_flight") == {}


def test_g4_counter_only_sha_plus_fs_attempt_stays_blocked_across_two_preflights(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Counter-only SHA residual + 1 FS attempt stays sha_count=2 across repeated preflights."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_mix_sha", qualified_routes=[])
    trk_path = task_runner.default_g4_tracker_path("T-MIX-SHA", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-MIX-SHA")
    trk["completed_rounds"] = 1
    trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(trk_path, trk)

    r1_dir = repo_dir / "harness" / "runs" / "T-MIX-SHA" / "attempts" / f"r1-{sha1[:12]}"
    r1_dir.mkdir(parents=True, exist_ok=True)
    (r1_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": sha1, "review_gate_status": "BLOCKED_INFRA"}),
        encoding="utf-8",
    )

    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    for idx in (2, 3):
        out_dir = (
            repo_dir / "harness" / "runs" / "T-MIX-SHA" / "attempts" / f"r{idx}-{sha1[:12]}"
        )
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                "T-MIX-SHA",
                "--resume-from",
                str(r1_dir),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc == 2
        assert _count_calls(calls) == 0
        assert not out_dir.exists()

    persisted = json.loads(trk_path.read_text(encoding="utf-8"))
    assert persisted["sha_invocations"][sha1] == 2
    assert persisted["imported_legacy_sha"]["T-MIX-SHA"][sha1] == 1


def test_g4_malformed_ledger_map_types_fail_closed_without_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wrong-typed ledger.json map fields fail closed in G4 preflight before spawning CLI."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_bad_led_map", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    for idx, bad_field in enumerate(
        (
            {"active_g4_reservations": ["live"]},
            {"g4_invocations_by_sha": []},
        ),
        start=1,
    ):
        task_id = f"T-BAD-LED-{idx}"
        ledger_path = _setup_ledger_for_g4_test(
            repo_dir, task_id, state="REVIEW_FROZEN_G4", candidate_sha=sha1
        )
        raw = json.loads(ledger_path.read_text(encoding="utf-8"))
        raw.update(bad_field)
        ledger_path.write_text(json.dumps(raw), encoding="utf-8")

        out_dir = repo_dir / "harness" / "runs" / task_id / "attempts" / f"r1-{sha1[:12]}"
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                task_id,
                "--ledger",
                str(ledger_path),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc == 2
        assert _count_calls(calls) == 0
        assert not out_dir.exists()


def test_g4_mid_run_tracker_corruption_bills_tokens_and_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mid-run corrupt g4-tracker.json still bills token usage and persists BLOCKED."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_mid_corr", qualified_routes=[])
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-MID-CORR", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    trk_path = repo_dir / "harness" / "runs" / "T-MID-CORR" / "g4-tracker.json"
    fake_codex = tmp_path / "fake_codex_corrupt_trk.py"
    prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, pathlib, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 2000, 'output_tokens': 1500}}), "
            "flush=True)\n"
            "if is_p2:\n"
            f"    pathlib.Path({str(trk_path)!r}).write_text('{{corrupt', encoding='utf-8')\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix)

    out_dir = repo_dir / "harness" / "runs" / "T-MID-CORR" / "attempts" / f"r1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-MID-CORR",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc == 2
    rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep["review_gate_status"] == "BLOCKED"
    assert any("Corrupt g4-tracker.json" in err for err in rep["errors"])
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] == "BLOCKED"
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.077, abs=1e-6)
    assert any(ev.get("kind") == "G4_TRACKER_CORRUPT_BLOCKED" for ev in led_after["events"])


def test_codex_window_allowlist_coerces_wrong_typed_allowlisted_fields() -> None:
    """Wrong-typed values inside allowlisted fields coerce cleanly to defaults/None."""
    exhausted, reason, snap = codex_room_review.evaluate_codex_window_exhaustion(
        {
            "rateLimits": {
                "limitId": 123,
                "planType": ["pro"],
                "ordinaryUsageAllowed": "yes",
                "spendControlReached": {"flag": True},
                "rateLimitReachedType": 42,
                "primary": {
                    "usedPercent": True,
                    "windowDurationMins": True,
                    "resetsAt": "soon",
                },
                "secondary": ["bad"],
                "credits": {"hasCredits": "true", "unlimited": 1},
            }
        }
    )
    assert exhausted is False
    assert reason is None
    assert snap == {
        "limitId": "codex",
        "planType": None,
        "ordinaryUsageAllowed": None,
        "spendControlReached": None,
        "rateLimitReachedType": None,
        "primary": {"usedPercent": None, "windowDurationMins": None, "resetsAt": None},
        "secondary": None,
        "credits": {"hasCredits": None, "unlimited": None},
    }


def test_agy_auto_fallback_serializes_passes_while_codex_stays_parallel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """agy fallback serializes passes by default while codex runs in parallel by default."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_agy_seq", qualified_routes=["gemini-4-carbon-high"]
    )
    rt_root = tmp_path / "rt_agy_seq"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    active_dir = tmp_path / "active_agy"
    active_dir.mkdir()
    pct_file = tmp_path / "pct_seq.txt"
    pct_file.write_text("94.0", encoding="utf-8")

    fake_codex = tmp_path / "fake_codex_seq.py"
    codex_prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, pathlib, sys\n"
            f"pct_p = pathlib.Path({str(pct_file)!r})\n"
            "if sys.argv[1:2] == ['app-server']:\n"
            "    pct = float(pct_p.read_text(encoding='utf-8').strip())\n"
            "    for raw in sys.stdin:\n"
            "        raw = raw.strip()\n"
            "        if not raw: continue\n"
            "        msg = json.loads(raw)\n"
            "        mid, method = msg.get('id'), msg.get('method')\n"
            "        if method == 'initialize':\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': {}}), "
            "flush=True)\n"
            "        elif method == 'account/rateLimits/read':\n"
            "            res = {'rateLimits': {'primary': {'usedPercent': pct}}}\n"
            "            print(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': res}), "
            "flush=True)\n"
            "    sys.exit(0)\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'codex ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )

    max_file = tmp_path / "max_active.txt"
    fake_agy = tmp_path / "fake_agy_seq.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, pathlib, sys, time\n"
            f"ad = pathlib.Path({str(active_dir)!r})\n"
            f"mf = pathlib.Path({str(max_file)!r})\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            "lock = ad / f'{lens}.active'\n"
            "lock.write_text('1', encoding='utf-8')\n"
            "try:\n"
            "    cur = len(list(ad.glob('*.active')))\n"
            "    prev = int(mf.read_text(encoding='utf-8')) if mf.is_file() else 0\n"
            "    mf.write_text(str(max(prev, cur)), encoding='utf-8')\n"
            "    time.sleep(0.08)\n"
            "finally:\n"
            "    lock.unlink(missing_ok=True)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )

    seq_calls: list[bool] = []
    orig_exec = codex_room_review._execute_two_passes

    def _spy_exec(fn, k1, k2, *, sequential=False):
        seq_calls.append(bool(sequential))
        return orig_exec(fn, k1, k2, sequential=sequential)

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    monkeypatch.setattr(codex_room_review, "_execute_two_passes", _spy_exec)

    rc_auto = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(tmp_path / "out_auto_seq"),
            "--backend",
            "auto",
        ]
    )
    assert rc_auto == 0
    assert int(max_file.read_text(encoding="utf-8")) == 1
    assert seq_calls[-1] is True

    pct_file.write_text("10.0", encoding="utf-8")
    rc_codex = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(tmp_path / "out_codex_par"),
            "--backend",
            "codex",
        ]
    )
    assert rc_codex == 0
    assert seq_calls[-1] is False


def test_agy_plain_text_stderr_zero_token_startup_race_retries_archives_and_degrades(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Plain-text 0-token agy stderr race retries once, archives stderr, or BLOCKED_INFRA."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_agy_stderr_race", qualified_routes=["gemini-4-carbon-high"]
    )
    fail_forever = tmp_path / "fail_forever.flag"
    calls_dir = tmp_path / "agy_stderr_calls"
    calls_dir.mkdir()
    fake_agy = tmp_path / "fake_agy_stderr_race.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, pathlib, sys\n"
            f"cd = pathlib.Path({str(calls_dir)!r})\n"
            f"ff = pathlib.Path({str(fail_forever)!r})\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            "lf = cd / f'{lens}.log'\n"
            "prev = lf.read_text(encoding='utf-8') if lf.is_file() else ''\n"
            "seen = len(prev.splitlines())\n"
            "lf.write_text(prev + 'call\\n', encoding='utf-8')\n"
            "if ff.is_file() or (lens == 'correctness_and_tests' and seen == 0):\n"
            "    sys.stderr.write("
            "'error: failed to start conversation: backend returned an empty conversation id\\n')\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', "
            "'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_ok = tmp_path / "out_stderr_recover"
    rc_ok = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_ok),
            "--backend",
            "agy",
        ]
    )
    assert rc_ok == 0
    retry_logs = list(out_ok.glob("pass1.*retry0*.stderr.log"))
    assert len(retry_logs) == 1
    assert "empty conversation id" in retry_logs[0].read_text(encoding="utf-8")

    fail_forever.write_text("1", encoding="utf-8")
    (calls_dir / "correctness_and_tests.log").unlink()
    out_inf = tmp_path / "out_stderr_blocked_infra"
    rc_inf = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_inf),
            "--backend",
            "agy",
        ]
    )
    assert rc_inf == 2
    rep_inf = json.loads((out_inf / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_inf["review_gate_status"] == "BLOCKED_INFRA"
    assert len(list(out_inf.glob("pass1.*retry0*.stderr.log"))) == 1
    p1_lines = (calls_dir / "correctness_and_tests.log").read_text(encoding="utf-8").splitlines()
    assert len(p1_lines) == 2


def test_classify_agy_failure_rejects_nonzero_or_bool_tokens_with_startup_stderr(
    tmp_path: Path,
) -> None:
    """Non-zero or bool token counts with startup stderr classify as SCHEMA_OR_POLICY."""
    stderr_msg = (
        "error: failed to start conversation: backend returned an empty conversation id\n"
    )
    for idx, raw_content in enumerate(
        (
            json.dumps({"usage": {"input_tokens": 12}}) + "\n",
            json.dumps(
                {
                    "event": "result",
                    "result": {
                        "status": "ERROR",
                        "error": "failed to start conversation",
                        "usage": {"total_tokens": 42},
                    },
                }
            )
            + "\n",
            json.dumps(
                {
                    "event": "result",
                    "result": {
                        "status": "ERROR",
                        "error": "failed to start conversation",
                        "usage": {"total_tokens": False},
                    },
                }
            )
            + "\n",
            json.dumps({"usage": {"input_tokens": "invalid"}}) + "\n",
            json.dumps({"usage": {"cache_read_tokens": {}, "output_tokens": []}}) + "\n",
        ),
        start=1,
    ):
        d = tmp_path / f"neg_tok_{idx}"
        d.mkdir()
        (d / "pass1.raw.jsonl").write_text(raw_content, encoding="utf-8")
        (d / "pass1.stderr.log").write_text(stderr_msg, encoding="utf-8")
        failure = codex_room_review.classify_agy_failure(d, "pass1", returncode=1)
        assert failure.category == codex_room_review.OUTCOME_SCHEMA_OR_POLICY

    # Structured JSON error on stderr with 0 tokens still triggers OUTCOME_TRANSIENT.
    d_json_err = tmp_path / "json_stderr_startup"
    d_json_err.mkdir()
    (d_json_err / "pass1.raw.jsonl").write_text("", encoding="utf-8")
    (d_json_err / "pass1.stderr.log").write_text(
        json.dumps(
            {
                "error_code": 500,
                "short_error": "failed to start conversation: empty conversation id",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    f_json = codex_room_review.classify_agy_failure(d_json_err, "pass1", returncode=1)
    assert f_json.category == codex_room_review.OUTCOME_TRANSIENT


def test_g4_rejects_malformed_circuit_breakers_and_missing_spent_without_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Malformed ledger circuit_breakers or missing spent_api_equiv_usd fails closed preflight."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_bad_cb", qualified_routes=[])
    calls = _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    bad_cases = (
        {"circuit_breakers": {"max_g4_rounds_per_root_task": "100"}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": True}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": None}},
        {"circuit_breakers": {"max_g4_rounds_per_root_task": 0}},
        {"__drop_spent__": True},
    )
    for idx, case in enumerate(bad_cases, start=1):
        task_id = f"T-BAD-CB-{idx}"
        ledger_path = _setup_ledger_for_g4_test(
            repo_dir, task_id, state="REVIEW_FROZEN_G4", candidate_sha=sha1
        )
        raw = json.loads(ledger_path.read_text(encoding="utf-8"))
        if case.get("__drop_spent__"):
            raw.pop("spent_api_equiv_usd", None)
        else:
            raw.update(case)
        ledger_path.write_text(json.dumps(raw), encoding="utf-8")

        out_dir = repo_dir / "harness" / "runs" / task_id / "attempts" / f"r1-{sha1[:12]}"
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                task_id,
                "--ledger",
                str(ledger_path),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc == 2
        assert _count_calls(calls) == 0
        assert not (out_dir / "frozen").exists()
        assert not out_dir.exists()


def test_g4_agy_malformed_pass1_usage_classifies_blocked_and_bills_pass2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Malformed usage in pass1 yields BLOCKED report without crashing and still bills pass2."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_malformed_usage", qualified_routes=["gemini-4-carbon-high"]
    )
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-MAL-USAGE", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    fake_agy = tmp_path / "fake_agy_mal_usage.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "if not is_p2:\n"
            "    print(json.dumps({'usage': {'input_tokens': 'invalid', 'output_tokens': {}}}), "
            "flush=True)\n"
            "    sys.stderr.write('error: failed to start conversation\\n')\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': 'security_and_invariants', "
            "'verdict': 'APPROVE', 'summary': 'p2 ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', "
            "'model': 'gemini-4-carbon-high', "
            "'usage': {'input_tokens': 5000, 'output_tokens': 1000}, "
            "'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    out_dir = repo_dir / "harness" / "runs" / "T-MAL-USAGE" / "attempts" / f"r1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-MAL-USAGE",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "agy",
        ]
    )
    assert rc == 2
    rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep["review_gate_status"] == "BLOCKED"
    led = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led["state"] == "BLOCKED"
    assert led["spent_api_equiv_usd"] == pytest.approx(0.0275)


def test_g4_agy_alias_model_bills_via_route_and_unpriceable_model_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unknown AGY event model alias falls back to route pricing; unpriceable usage blocks."""
    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_agy_alias_bill", qualified_routes=["gemini-4-carbon-high"]
    )
    fake_agy = tmp_path / "fake_agy_alias.py"
    agy_prefix = _write_fake_codex_script(
        fake_agy,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', "
            "'model': 'agy-custom-alias', "
            "'usage': {'input_tokens': 4000, 'output_tokens': 800}, "
            "'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    led_ok = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-ALIAS-OK", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_ok = repo_dir / "harness" / "runs" / "T-AGY-ALIAS-OK" / "attempts" / f"r1-{sha1[:12]}"
    rc_ok = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-AGY-ALIAS-OK",
            "--ledger",
            str(led_ok),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_ok),
            "--backend",
            "agy",
        ]
    )
    assert rc_ok == 0
    assert json.loads(led_ok.read_text(encoding="utf-8"))["spent_api_equiv_usd"] == pytest.approx(
        0.044
    )

    # Unpriceable event + route model fails closed (rc=2, BLOCKED).
    led_bad = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-UNPRICED", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_bad = repo_dir / "harness" / "runs" / "T-AGY-UNPRICED" / "attempts" / f"r1-{sha1[:12]}"
    rc_bad = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-AGY-UNPRICED",
            "--ledger",
            str(led_bad),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_bad),
            "--backend",
            "agy",
            "--fallback-model",
            "unpriced-route-model",
        ]
    )
    assert rc_bad == 2
    rep_bad = json.loads((out_bad / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_bad["review_gate_status"] == "BLOCKED"
    assert json.loads(led_bad.read_text(encoding="utf-8"))["state"] == "BLOCKED"

    # Completed APPROVE pass with malformed string token value fails closed (rc=2, BLOCKED).
    fake_str_tok = tmp_path / "fake_agy_str_tok.py"
    str_tok_prefix = _write_fake_codex_script(
        fake_str_tok,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', "
            "'model': 'gemini-4-carbon-high', "
            "'usage': {'input_tokens': '10000', 'output_tokens': 500}, "
            "'structured_output': payload}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: str_tok_prefix)
    led_str = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-STR-TOK", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_str = repo_dir / "harness" / "runs" / "T-AGY-STR-TOK" / "attempts" / f"r1-{sha1[:12]}"
    rc_str = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-AGY-STR-TOK",
            "--ledger",
            str(led_str),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_str),
            "--backend",
            "agy",
        ]
    )
    assert rc_str == 2
    rep_str = json.loads((out_str / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_str["review_gate_status"] == "BLOCKED"
    assert json.loads(led_str.read_text(encoding="utf-8"))["state"] == "BLOCKED"


def test_g4_ledgerless_edited_packet_same_version_stays_blocked_until_version_bumps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Editing packet.md body/whitespace without bumping Packet Version still blocks round 4."""
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_pkt_bucket", qualified_routes=[])
    pkt_path = repo_dir / "harness" / "runs" / "T-PKT-BUCKET" / "packet.md"
    pkt_path.parent.mkdir(parents=True, exist_ok=True)
    pkt_path.write_text(
        "# Packet\n\n- **Root Task ID**: `T-PKT-BUCKET`\n- **Packet Version**: `1`\nBody A\n",
        encoding="utf-8",
    )
    rt_root = tmp_path / "rt_pkt_bkt"
    (rt_root / "topstep-review-pass1").mkdir(parents=True)
    (rt_root / "topstep-review-pass2").mkdir(parents=True)

    shas = [sha1]
    for idx in range(2, 6):
        (repo_dir / "app.py").write_text(f"x = {idx}\n", encoding="utf-8")
        shas.append(_commit_repo_change(repo_dir, f"c{idx}"))

    for idx in range(3):
        calls = _install_counting_codex_stub(tmp_path, monkeypatch, shas[idx])
        out_r = pkt_path.parent / "attempts" / f"r{idx + 1}-{shas[idx][:12]}"
        rc = codex_room_review.main(
            [
                "--commit",
                shas[idx],
                "--task-id",
                "T-PKT-BUCKET",
                "--task-packet",
                str(pkt_path),
                "--runtime-root",
                str(rt_root),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_r),
                "--backend",
                "codex",
            ]
        )
        assert rc == 0
        assert _count_calls(calls) == 2

    # Edit packet body while keeping Packet Version: 1 -> must STILL block 4th round!
    pkt_path.write_text(
        "# Packet\n\n- **Root Task ID**: `T-PKT-BUCKET`\n- **Packet Version**: `1`\nBody B\n\n",
        encoding="utf-8",
    )
    calls4 = _install_counting_codex_stub(tmp_path, monkeypatch, shas[3])
    out_4 = pkt_path.parent / "attempts" / f"r4-{shas[3][:12]}"
    rc4 = codex_room_review.main(
        [
            "--commit",
            shas[3],
            "--task-id",
            "T-PKT-BUCKET",
            "--task-packet",
            str(pkt_path),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_4),
            "--backend",
            "codex",
        ]
    )
    assert rc4 == 2
    assert _count_calls(calls4) == 0
    assert not out_4.exists()

    # Bump Packet Version: 2 -> opens new bucket and allows round 4.
    pkt_path.write_text(
        "# Packet\n\n- **Root Task ID**: `T-PKT-BUCKET`\n- **Packet Version**: `2`\nBody B\n",
        encoding="utf-8",
    )
    calls5 = _install_counting_codex_stub(tmp_path, monkeypatch, shas[3])
    rc5 = codex_room_review.main(
        [
            "--commit",
            shas[3],
            "--task-id",
            "T-PKT-BUCKET",
            "--task-packet",
            str(pkt_path),
            "--runtime-root",
            str(rt_root),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_4),
            "--backend",
            "codex",
        ]
    )
    assert rc5 == 0
    assert _count_calls(calls5) == 2


def test_probe_codex_rate_limits_terminates_process_before_stdin_eof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """probe_codex_rate_limits kills child tree before closing stdin so EOF cannot wake it."""
    raced_flag = tmp_path / "raced_eof.flag"
    script = tmp_path / "raw_stdin_blocking_probe.py"
    script.write_text(
        (
            "import pathlib, sys\n"
            "_ = sys.stdin.read()\n"
            f"pathlib.Path({str(raced_flag)!r}).write_text('raced', encoding='utf-8')\n"
        ),
        encoding="utf-8",
    )
    rt_dir = tmp_path / "rt_eof_probe"
    rt_dir.mkdir(parents=True)

    events: list[str] = []
    orig_spawn = codex_room_review.spawn_managed_process
    orig_term = codex_room_review.terminate_process_tree

    class _StdinCloseSpy:
        def __init__(self, wrapped: Any) -> None:
            self._wrapped = wrapped

        def write(self, data: str) -> int:
            return int(self._wrapped.write(data))

        def flush(self) -> None:
            self._wrapped.flush()

        def close(self) -> None:
            events.append("stdin_close")
            self._wrapped.close()

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

    def _spy_spawn(*args: Any, **kwargs: Any) -> tuple[Any, Any]:
        proc, job_handle = orig_spawn(*args, **kwargs)
        if proc.stdin is not None:
            proc.stdin = _StdinCloseSpy(proc.stdin)
        return proc, job_handle

    def _spy_term(proc: Any, *, job_handle: int | None = None) -> None:
        events.append("terminate")
        orig_term(proc, job_handle=job_handle)

    monkeypatch.setattr(codex_room_review, "spawn_managed_process", _spy_spawn)
    monkeypatch.setattr(codex_room_review, "terminate_process_tree", _spy_term)

    res = codex_room_review.probe_codex_rate_limits(
        [sys.executable, "-u", str(script)],
        rt_dir,
        init_timeout_sec=0.2,
        read_timeout_sec=0.2,
    )
    assert res is None
    assert not raced_flag.exists()
    assert events.index("terminate") < events.index("stdin_close")


def _install_1m_token_codex_stub(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sha: str,
    *,
    tag: str,
) -> None:
    script_path = tmp_path / f"fake_codex_1m_{tag}.py"
    prefix = _write_fake_codex_script(
        script_path,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "is_p2 = 'security_and_invariants' in prompt\n"
            "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 1000000, 'cached_input_tokens': 0, "
            "'output_tokens': 0}}), flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix)


def test_g4_atomic_billing_saves_ledger_before_tracker_and_reconciles_on_abort(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """First save_ledger failure in _record_g4_outcome reconciles $5.00 & marks tracker ABORTED."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_atomic_bill", qualified_routes=[])
    _install_1m_token_codex_stub(tmp_path, monkeypatch, sha1, tag="atomic")
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-ATOMIC-BILL", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = tmp_path / "out_atomic_bill"
    norm_out = task_runner._norm_attempt_dir(out_dir)

    orig_save_ledger = task_runner.save_ledger
    orig_save_tracker = task_runner.save_g4_tracker
    outcome_save_failed = False
    tracker_statuses_written: list[str] = []
    saved_spent_snapshots: list[float] = []

    def _faulty_save_ledger(path: Path, data: dict[str, Any]) -> None:
        nonlocal outcome_save_failed
        if path.resolve() == ledger_path.resolve():
            saved_spent_snapshots.append(float(data.get("spent_api_equiv_usd", 0.0)))
        if (
            not outcome_save_failed
            and path.resolve() == ledger_path.resolve()
            and float(data.get("spent_api_equiv_usd", 0.0)) > 0.0
        ):
            outcome_save_failed = True
            raise PermissionError("injected first save_ledger failure in _record_g4_outcome")
        orig_save_ledger(path, data)

    def _spy_save_tracker(path: Path, data: dict[str, Any]) -> None:
        comp = data.get("completed_attempts", {}).get(norm_out)
        if isinstance(comp, dict) and isinstance(comp.get("status"), str):
            tracker_statuses_written.append(comp["status"])
        orig_save_tracker(path, data)

    monkeypatch.setattr(task_runner, "save_ledger", _faulty_save_ledger)
    monkeypatch.setattr(task_runner, "save_g4_tracker", _spy_save_tracker)

    with pytest.raises(PermissionError):
        codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                "T-G4-ATOMIC-BILL",
                "--out-dir",
                str(out_dir),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "codex",
            ]
        )

    assert outcome_save_failed is True
    assert "PASSED" not in tracker_statuses_written
    assert 2.5 not in [round(v, 4) for v in saved_spent_snapshots]
    assert all(round(v, 4) in (0.0, 5.0) for v in saved_spent_snapshots)
    ledger = task_runner.load_ledger(ledger_path)
    tracker = task_runner.load_g4_tracker(
        task_runner.default_g4_tracker_path("T-G4-ATOMIC-BILL", repo_root=repo_dir)
    )
    assert ledger["spent_api_equiv_usd"] == pytest.approx(5.0)
    assert ledger["active_g4_reservations"] == {}
    assert ledger["state"] == "BLOCKED"
    assert tracker["in_flight"] == {}
    assert tracker["completed_attempts"][norm_out]["status"] != "PASSED"
    assert tracker["completed_attempts"][norm_out]["status"] == "ABORTED"


def test_g4_output_write_failure_cleans_partial_json_and_bills_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PermissionError mid-write on consolidated-review.md cleans both files & bills $5.00."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_out_err", qualified_routes=[])
    _install_1m_token_codex_stub(tmp_path, monkeypatch, sha1, tag="outerr")
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-OUT-ERR", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = tmp_path / "out_write_err"
    norm_out = task_runner._norm_attempt_dir(out_dir)
    orig_path_open = Path.open
    md_created_before_error = False

    class _PartialFailWriter:
        def __init__(self, fh: Any) -> None:
            self._fh = fh

        def __enter__(self) -> _PartialFailWriter:
            self._fh.__enter__()
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
            return self._fh.__exit__(exc_type, exc, tb)

        def write(self, data: str) -> int:
            nonlocal md_created_before_error
            self._fh.write(data[:16])
            self._fh.flush()
            md_created_before_error = True
            raise PermissionError("simulated mid-write PermissionError")

        def __getattr__(self, name: str) -> Any:
            return getattr(self._fh, name)

    def _deny_md_mid_write(self: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        fh = orig_path_open(self, mode, *args, **kwargs)
        if self.name == "consolidated-review.md" and "x" in mode:
            return _PartialFailWriter(fh)
        return fh

    monkeypatch.setattr(Path, "open", _deny_md_mid_write)
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-OUT-ERR",
            "--out-dir",
            str(out_dir),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )

    ledger = task_runner.load_ledger(ledger_path)
    tracker = task_runner.load_g4_tracker(
        task_runner.default_g4_tracker_path("T-G4-OUT-ERR", repo_root=repo_dir)
    )
    assert rc == 2
    assert md_created_before_error is True
    assert not (out_dir / "consolidated-review.json").exists()
    assert not (out_dir / "consolidated-review.md").exists()
    assert ledger["spent_api_equiv_usd"] == pytest.approx(5.0)
    assert ledger["active_g4_reservations"] == {}
    assert ledger["state"] == "BLOCKED"
    assert tracker["in_flight"] == {}
    assert tracker["completed_attempts"][norm_out]["status"] == "BLOCKED"


def test_g4_codex_pass1_to_agy_fallback_archives_logs_and_preserves_findings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When pass1 succeeds on Codex before pass2 hits quota, AGY preserves logs + findings."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_p1_preserve", qualified_routes=["gemini-4-carbon-high"]
    )
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-P1-PRESERVE",
        state="BLOCKED_INFRA",
        candidate_sha=sha1,
        last_g4_candidate_sha=sha1,
        last_g4_status="BLOCKED_INFRA",
        g4_invocations_by_sha={sha1: 1},
    )
    prior_dir = tmp_path / "prior_blocked_infra"
    prior_dir.mkdir(parents=True)
    (prior_dir / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "review_gate_status": "BLOCKED_INFRA",
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    (prior_dir / "pass1.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "lens": "correctness_and_tests",
                "verdict": "CHANGES_REQUESTED",
                "summary": "prior pass1 finding",
                "findings": [
                    {
                        "id": "P1-OLD",
                        "severity": "high",
                        "category": "bug",
                        "file": "app.py",
                        "line_start": 1,
                        "line_end": 2,
                        "title": "Prior finding",
                        "behavior_affected": "old",
                        "trigger_condition": "old",
                        "evidence": "old",
                        "verification_method": "old",
                        "reproduction": {
                            "kind": "static_assert",
                            "command": "grep:README.md:mini repo",
                            "expected_failure_pattern": "mini repo",
                        },
                        "plan_ref": "R03",
                    }
                ],
                "test_quality_issues": [],
                "unverified_areas": [],
            }
        ),
        encoding="utf-8",
    )

    codex_script = tmp_path / "fake_codex_p1_preserve.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "if sys.argv[1:2] == ['app-server']:\n"
            "    sys.exit(1)\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "if 'security_and_invariants' in prompt:\n"
            "    sys.stderr.write('error: usage_limit_reached 429\\n')\n"
            "    sys.exit(1)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'CHANGES_REQUESTED', 'summary': 'codex pass1', "
            "'findings': [{'id': 'P1-NEW-CODEX', 'severity': 'high', "
            "'category': 'bug', 'file': 'app.py', 'line_start': 3, 'line_end': 4, "
            "'title': 'Codex new finding', 'behavior_affected': 'b', "
            "'trigger_condition': 't', 'evidence': 'e', 'verification_method': 'v', "
            "'reproduction': {'kind': 'static_assert', 'command': 'grep:README.md:mini repo', "
            "'expected_failure_pattern': 'mini repo'}, 'plan_ref': 'R03'}], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 1000000, 'cached_input_tokens': 0, "
            "'output_tokens': 0}}), flush=True)\n"
        ),
    )
    agy_script = tmp_path / "fake_agy_p1_preserve.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "prompt = args[args.index('-p') + 1]\n"
            "lens = 'security_and_invariants' if 'security_and_invariants' in prompt "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'agy ok', 'findings': [], 'test_quality_issues': [], "
            "'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', "
            "'model': 'gemini-4-carbon-high', "
            "'usage': {'input_tokens': 4000, 'output_tokens': 800}, "
            "'structured_output': payload}}), flush=True)\n"
        ),
    )

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_dir = tmp_path / "out_p1_preserve"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-P1-PRESERVE",
            "--resume-from",
            str(prior_dir),
            "--out-dir",
            str(out_dir),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "auto",
            "--fail-on-blocking",
        ]
    )

    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    finding_ids = {
        sid
        for f in report.get("consolidated_findings", [])
        for sid in [f.get("id"), *(f.get("source_ids") or [])]
        if isinstance(sid, str)
    }
    ledger = task_runner.load_ledger(ledger_path)
    assert rc == 1
    assert {"P1-OLD", "P1-NEW-CODEX"} <= finding_ids
    assert (out_dir / "pass1.codex-completed.raw.jsonl").is_file()
    assert ledger["spent_api_equiv_usd"] == pytest.approx(2.544)


def test_g4_preflight_reservation_rolls_back_on_ledger_or_tracker_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preflight save_ledger failure leaves tracker clean; tracker failure rolls back ledger."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_preflight_rb", qualified_routes=[])
    _install_counting_codex_stub(tmp_path, monkeypatch, sha1)
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-PRE-RB", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    tracker_path = task_runner.default_g4_tracker_path("T-PRE-RB", repo_root=repo_dir)

    orig_save_ledger = task_runner.save_ledger
    orig_save_tracker = task_runner.save_g4_tracker
    fail_mode = "ledger"

    def _faulty_save_ledger(path: Path, data: dict[str, Any]) -> None:
        if fail_mode == "ledger" and path.resolve() == ledger_path.resolve():
            raise PermissionError("simulated preflight save_ledger PermissionError")
        orig_save_ledger(path, data)

    def _faulty_save_tracker(path: Path, data: dict[str, Any]) -> None:
        if (
            fail_mode == "tracker"
            and path.resolve() == tracker_path.resolve()
            and data.get("in_flight")
        ):
            raise PermissionError("simulated preflight save_g4_tracker PermissionError")
        orig_save_tracker(path, data)

    monkeypatch.setattr(task_runner, "save_ledger", _faulty_save_ledger)
    monkeypatch.setattr(task_runner, "save_g4_tracker", _faulty_save_tracker)

    rc_fail = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-PRE-RB",
            "--out-dir",
            str(tmp_path / "out_rb_1"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_fail == 2
    assert task_runner.load_g4_tracker(tracker_path)["in_flight"] == {}
    assert task_runner.load_ledger(ledger_path)["active_g4_reservations"] == {}

    fail_mode = "tracker"
    rc_t_fail = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-PRE-RB",
            "--out-dir",
            str(tmp_path / "out_rb_2"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_t_fail == 2
    assert task_runner.load_ledger(ledger_path)["active_g4_reservations"] == {}
    assert task_runner.load_g4_tracker(tracker_path)["in_flight"] == {}

    fail_mode = "none"
    rc_retry = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-PRE-RB",
            "--out-dir",
            str(tmp_path / "out_rb_3"),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_retry == 0


def test_g4_lock_loser_does_not_bill_foreign_raw_logs_on_abort(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Task losing .review-attempt.lock race releases its reservation with $0.0 billed."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_lock_race", qualified_routes=[])
    _setup_ledger_for_g4_test(
        repo_dir, "T-RACE-A", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    ledger_b_path = _setup_ledger_for_g4_test(
        repo_dir, "T-RACE-B", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    shared_out_dir = tmp_path / "shared_race_out"

    orig_exec = codex_room_review._execute_after_preflight

    def _race_winner_writes_lock(*args: Any, **kwargs: Any) -> int:
        shared_out_dir.mkdir(parents=True, exist_ok=True)
        (shared_out_dir / ".review-attempt.lock").write_text(
            json.dumps({"task_id": "T-RACE-A", "candidate_sha": sha1}),
            encoding="utf-8",
        )
        (shared_out_dir / "pass1.raw.jsonl").write_text(
            json.dumps(
                {
                    "type": "turn.completed",
                    "usage": {
                        "input_tokens": 1000000,
                        "cached_input_tokens": 0,
                        "output_tokens": 0,
                    },
                }
            )
            + "\n",
            encoding="utf-8",
        )
        return orig_exec(*args, **kwargs)

    monkeypatch.setattr(
        codex_room_review, "_execute_after_preflight", _race_winner_writes_lock
    )
    rc_b = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-RACE-B",
            "--out-dir",
            str(shared_out_dir),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )

    ledger_b = task_runner.load_ledger(ledger_b_path)
    tracker_b = task_runner.load_g4_tracker(
        task_runner.default_g4_tracker_path("T-RACE-B", repo_root=repo_dir)
    )
    assert rc_b == 2
    assert ledger_b["spent_api_equiv_usd"] == 0.0
    assert ledger_b["active_g4_reservations"] == {}
    assert tracker_b["in_flight"] == {}
    assert task_runner._norm_attempt_dir(shared_out_dir) not in tracker_b["completed_attempts"]


def test_codex_room_review_raises_timeouts_50pct_and_caps_agy_idle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Default CLI + --idle-timeout>=180 enforce AGY floor, cap by timeout, & honor overrides."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(
        tmp_path / "repo_50pct_timeouts", qualified_routes=["gemini-4-carbon-high"]
    )
    codex_seen: list[tuple[float, float]] = []
    agy_seen: list[tuple[float, float]] = []
    probe_state: dict[str, Any] = {"result": None}

    def _spy_codex(**kwargs: Any) -> dict[str, Any]:
        codex_seen.append((float(kwargs["timeout_sec"]), float(kwargs["idle_timeout_sec"])))
        pass_name = str(kwargs["pass_name"])
        lens = "security_and_invariants" if pass_name == "pass2" else "correctness_and_tests"
        return _sample_pass(sha1, lens)

    def _spy_agy(**kwargs: Any) -> dict[str, Any]:
        agy_seen.append((float(kwargs["timeout_sec"]), float(kwargs["idle_timeout_sec"])))
        pass_name = str(kwargs["pass_name"])
        lens = "security_and_invariants" if pass_name == "pass2" else "correctness_and_tests"
        return _sample_pass(sha1, lens)

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root, **_kw: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: ["codex"])
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: ["agy"])
    monkeypatch.setattr(
        codex_room_review, "probe_codex_rate_limits", lambda *a, **kw: probe_state["result"]
    )
    monkeypatch.setattr(codex_room_review, "_run_codex_pass", _spy_codex)
    monkeypatch.setattr(codex_room_review, "_run_agy_pass", _spy_agy)

    def _run_agy_case(
        out_name: str, extra_args: list[str], *, fallback_auto: bool = False
    ) -> tuple[float, float]:
        agy_seen.clear()
        probe_state["result"] = (
            {"rateLimits": {"primary": {"usedPercent": 95.0}}} if fallback_auto else None
        )
        backend = "auto" if fallback_auto else "agy"
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / out_name),
                "--backend",
                backend,
                *extra_args,
            ]
        )
        assert rc == 0
        return agy_seen[0]

    assert (
        codex_room_review.main(
            [
                "--commit",
                sha1,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_codex_def"),
                "--backend",
                "codex",
            ]
        )
        == 0
    )
    codex_kw = codex_seen[0]
    agy_def = _run_agy_case("out_agy_def", [])
    agy_270 = _run_agy_case("out_agy_270", ["--idle-timeout", "270"])
    auto_270 = _run_agy_case("out_auto_270", ["--idle-timeout", "270"], fallback_auto=True)
    agy_400_270 = _run_agy_case("out_agy_400_270", ["--timeout", "400", "--idle-timeout", "270"])
    auto_400_270 = _run_agy_case(
        "out_auto_400_270", ["--timeout", "400", "--idle-timeout", "270"], fallback_auto=True
    )
    agy_200 = _run_agy_case("out_agy_200", ["--idle-timeout", "200"])
    agy_explicit_200 = _run_agy_case("out_agy_explicit_200", ["--agy-idle-timeout", "200"])
    agy_5 = _run_agy_case("out_agy_5", ["--idle-timeout", "5"])
    agy_0 = _run_agy_case("out_agy_0", ["--idle-timeout", "0"])

    assert codex_kw == (1800.0, 270.0)
    assert agy_def == (1800.0, 630.0)
    assert agy_270 == (1800.0, 630.0)
    assert auto_270 == (1800.0, 630.0)
    assert agy_400_270 == (400.0, 400.0)
    assert auto_400_270 == (400.0, 400.0)
    assert agy_200 == (1800.0, 630.0)
    assert agy_explicit_200 == (1800.0, 200.0)
    assert agy_5 == (1800.0, 5.0)
    assert agy_0 == (1800.0, 0.0)

    # Policy deadlines_sec.reviewer_agy_pass_idle = 500 is honored when no CLI flag is passed.
    pol_path = repo_dir / "harness" / "model-policy.json"
    pol_obj = json.loads(pol_path.read_text(encoding="utf-8"))
    pol_obj.setdefault("circuit_breakers", {})["deadlines_sec"] = {
        "reviewer_agy_pass_idle": 500
    }
    pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")
    _commit_repo_change(repo_dir, "set policy reviewer_agy_pass_idle=500")
    sha2 = subprocess.check_output(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True
    ).strip()

    def _spy_agy_for_sha(target_sha: str) -> Any:
        def _spy(**kwargs: Any) -> dict[str, Any]:
            agy_seen.append((float(kwargs["timeout_sec"]), float(kwargs["idle_timeout_sec"])))
            pass_name = str(kwargs["pass_name"])
            lens = "security_and_invariants" if pass_name == "pass2" else "correctness_and_tests"
            return _sample_pass(target_sha, lens)

        return _spy

    monkeypatch.setattr(codex_room_review, "_run_agy_pass", _spy_agy_for_sha(sha2))
    probe_state["result"] = None
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha2,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_policy"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    agy_policy = agy_seen[0]

    # Ledger deadlines_sec.reviewer_agy_pass_idle = 480 overrides policy 500.
    led_path = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-LED-IDLE", state="REVIEW_FROZEN_G4", candidate_sha=sha2
    )
    led_data = task_runner.load_ledger(led_path)
    led_data["deadlines_sec"]["reviewer_agy_pass_idle"] = 480
    task_runner.save_ledger(led_path, led_data)
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha2,
                "--task-id",
                "T-AGY-LED-IDLE",
                "--ledger",
                str(led_path),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_ledger"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    agy_ledger = agy_seen[0]

    assert agy_policy == (1800.0, 500.0)
    assert agy_ledger == (1800.0, 480.0)

    # Legacy ledger backfill preserves finite float (1000.5) and 0 idle deadlines from policy.
    pol_obj["circuit_breakers"]["deadlines_sec"] = {"reviewer_agy_pass_idle": 1000.5}
    pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")
    _commit_repo_change(repo_dir, "set policy reviewer_agy_pass_idle=1000.5")
    sha3 = subprocess.check_output(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True
    ).strip()
    monkeypatch.setattr(codex_room_review, "_run_agy_pass", _spy_agy_for_sha(sha3))
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha3,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_ledgerless_float"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    ledgerless_float = agy_seen[0]

    led_leg_float = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-LEG-FLOAT", state="REVIEW_FROZEN_G4", candidate_sha=sha3
    )
    raw_leg_float = json.loads(led_leg_float.read_text(encoding="utf-8"))
    raw_leg_float["deadlines_sec"].pop("reviewer_agy_pass_idle", None)
    led_leg_float.write_text(json.dumps(raw_leg_float), encoding="utf-8")
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha3,
                "--task-id",
                "T-AGY-LEG-FLOAT",
                "--ledger",
                str(led_leg_float),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_legacy_float"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    legacy_float = agy_seen[0]
    backfilled_float = task_runner.load_ledger(led_leg_float, repo_root=repo_dir)
    assert backfilled_float["deadlines_sec"]["reviewer_agy_pass_idle"] == 1000.5

    pol_obj["circuit_breakers"]["deadlines_sec"] = {"reviewer_agy_pass_idle": 0}
    pol_path.write_text(json.dumps(pol_obj, indent=2), encoding="utf-8")
    _commit_repo_change(repo_dir, "set policy reviewer_agy_pass_idle=0")
    sha4 = subprocess.check_output(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True
    ).strip()
    monkeypatch.setattr(codex_room_review, "_run_agy_pass", _spy_agy_for_sha(sha4))
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha4,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_ledgerless_zero"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    ledgerless_zero = agy_seen[0]

    led_leg_zero = _setup_ledger_for_g4_test(
        repo_dir, "T-AGY-LEG-ZERO", state="REVIEW_FROZEN_G4", candidate_sha=sha4
    )
    raw_leg_zero = json.loads(led_leg_zero.read_text(encoding="utf-8"))
    raw_leg_zero.pop("deadlines_sec", None)
    led_leg_zero.write_text(json.dumps(raw_leg_zero), encoding="utf-8")
    agy_seen.clear()
    assert (
        codex_room_review.main(
            [
                "--commit",
                sha4,
                "--task-id",
                "T-AGY-LEG-ZERO",
                "--ledger",
                str(led_leg_zero),
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(tmp_path / "out_agy_legacy_zero"),
                "--backend",
                "agy",
            ]
        )
        == 0
    )
    legacy_zero = agy_seen[0]
    backfilled_zero = task_runner.load_ledger(led_leg_zero, repo_root=repo_dir)
    assert backfilled_zero["deadlines_sec"]["reviewer_agy_pass_idle"] == 0

    assert legacy_float == ledgerless_float == (1800.0, 1000.5)
    assert legacy_zero == ledgerless_zero == (1800.0, 0.0)
    assert (
        codex_room_review.main(
            ["--commit", sha4, "--repo-root", str(repo_dir), "--agy-idle-timeout", "-1"]
        )
        == 2
    )


def test_g4_new_candidate_sha_passes_after_prior_sha_changes_requested(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """New candidate sha2 returning PASSED after sha1 CHANGES_REQUESTED reaches acceptance."""
    import hashlib
    from harness.scripts import task_runner

    repo_dir, base_sha = _init_policy_repo(tmp_path / "repo_sha1_cr_sha2_pass")
    (repo_dir / "app.py").write_text("x = 1\n", encoding="utf-8")
    sha1 = _commit_repo_change(repo_dir, "candidate sha1")

    pkt_path = tmp_path / "packet.md"
    pkt_path.write_text("# Task Packet\n", encoding="utf-8")
    readiness_path = tmp_path / "readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "status": "VALID",
                "root_task_id": "T-CR-TO-PASS",
                "packet_version": 1,
                "packet_path": str(pkt_path),
                "packet_sha256": hashlib.sha256(pkt_path.read_bytes()).hexdigest(),
                "base_sha": base_sha,
                "owned_paths": ["app.py"],
                "denied_paths": [],
            }
        ),
        encoding="utf-8",
    )

    led_path = tmp_path / "ledger_cr_to_pass.json"
    led = task_runner.init_or_load_ledger(
        led_path, root_task_id="T-CR-TO-PASS", base_sha=base_sha, budget_usd=6.0
    )
    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = sha1
    task_runner.save_ledger(led_path, led)

    target_sha: dict[str, str] = {"val": sha1}
    emit_cr: dict[str, bool] = {"val": True}

    def _stub_codex_pass(**kwargs: Any) -> dict[str, Any]:
        csha = target_sha["val"]
        assert csha in str(kwargs["prompt_text"])
        pname = str(kwargs["pass_name"])
        lens = "security_and_invariants" if pname == "pass2" else "correctness_and_tests"
        if emit_cr["val"] and pname == "pass1":
            return _sample_pass(
                csha,
                lens,
                verdict="CHANGES_REQUESTED",
                findings=[
                    _sample_finding(
                        "P1-1",
                        "medium",
                        "Fix candidate sha1",
                        reproduction={
                            "kind": "static_assert",
                            "command": "grep:README.md:mini repo",
                            "expected_failure_pattern": "mini repo",
                        },
                    )
                ],
            )
        return _sample_pass(csha, lens)

    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root, **_kw: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: ["codex"])
    monkeypatch.setattr(codex_room_review, "probe_codex_rate_limits", lambda *a, **kw: None)
    monkeypatch.setattr(codex_room_review, "_run_codex_pass", _stub_codex_pass)

    # Round 1: sha1 receives CHANGES_REQUESTED.
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-CR-TO-PASS",
            "--ledger",
            str(led_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(tmp_path / "out_r1_sha1"),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc1 == 1
    led_r1 = task_runner.load_ledger(led_path)
    assert led_r1["state"] == "ACTIVE_PEER_G1"
    assert led_r1["last_g4_candidate_sha"] == sha1
    assert led_r1["last_g4_status"] == "CHANGES_REQUESTED"

    # Commit sha2 and advance ledger cleanly: CANDIDATE_READY -> G3 PASSED -> REVIEW_FROZEN_G4.
    (repo_dir / "app.py").write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "app.py"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "commit", "-m", "candidate sha2"],
        check=True,
        capture_output=True,
    )
    sha2 = subprocess.check_output(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True
    ).strip()
    sig, led_g3_wait, rc_peer = task_runner.record_peer_outcome(
        led_path,
        signal="CANDIDATE_READY",
        candidate_sha=sha2,
        readiness_path=readiness_path,
        packet_path=pkt_path,
        base_sha=base_sha,
        repo_root=repo_dir,
    )
    assert sig == "CANDIDATE_READY"
    assert rc_peer == 0
    assert led_g3_wait["state"] == "VERIFY_FROZEN_G3"

    led_g4_wait, rc_g3 = task_runner.record_gate_outcome(
        led_path, gate="G3", outcome="PASSED", candidate_sha=sha2
    )
    assert rc_g3 == 0
    assert led_g4_wait["state"] == "REVIEW_FROZEN_G4"
    assert led_g4_wait["candidate_sha"] == sha2

    # Round 2: new sha2 returns APPROVE on both passes -> READY_FOR_ACCEPTANCE.
    target_sha["val"] = sha2
    emit_cr["val"] = False
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-CR-TO-PASS",
            "--ledger",
            str(led_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(tmp_path / "out_r2_sha2"),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc2 == 0
    led_after = task_runner.load_ledger(led_path)
    assert led_after["state"] == "READY_FOR_ACCEPTANCE"
    assert led_after["candidate_sha"] == sha2
    assert led_after["last_g4_candidate_sha"] == sha2
    assert led_after["last_g4_status"] == "PASSED"
    assert "G4_BLOCKED_PRIOR_CHANGES_REQUESTED" not in [
        e["kind"] for e in led_after["events"]
    ]

    # Re-evaluating the same sha1 after CHANGES_REQUESTED still fails closed (BLOCKED).
    led_same_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-SAME-SHA-CR",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
        last_g4_candidate_sha=sha1,
        last_g4_status="CHANGES_REQUESTED",
    )
    target_sha["val"] = sha1
    rc_same = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-SAME-SHA-CR",
            "--ledger",
            str(led_same_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(tmp_path / "out_same_sha1"),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    led_same = task_runner.load_ledger(led_same_path)
    assert rc_same == 2
    assert led_same["state"] == "BLOCKED"
    assert "G4_BLOCKED_PRIOR_CHANGES_REQUESTED" in [
        e["kind"] for e in led_same["events"]
    ]


def _spawn_exited_pid() -> int:
    proc = subprocess.Popen(
        [sys.executable, "-c", "pass"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    proc.wait(timeout=10)
    assert not _is_pid_alive(proc.pid)
    return int(proc.pid)


def test_stale_g4_dead_pid_pre_dispatch_reclaims_refunds_and_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dead-PID pre-dispatch reservation is reclaimed, refunded, and allows G4 PASSED."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_h4_pre", qualified_routes=[])
    calls_dir = _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=True)
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-H4-PRE", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    dead_pid = _spawn_exited_pid()
    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    att1 = repo_dir / "harness" / "runs" / "T-H4-PRE" / "attempts" / f"att1-{sha1[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-1-{sha1[:8]}"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 123456789,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": sha1,
                "task_id": "T-H4-PRE",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )

    led = task_runner.load_ledger(ledger_path)
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": sha1,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-H4-PRE",
            "base_sha": "0" * 40,
            "pid": dead_pid,
            "process_create_time": 123456789,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    led["g4_invocations_by_sha"] = {sha1: 1}
    task_runner.save_ledger(ledger_path, led)

    trk_path = task_runner.default_g4_tracker_path("T-H4-PRE", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-H4-PRE")
    trk["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 123456789,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(trk_path, trk)

    att2 = repo_dir / "harness" / "runs" / "T-H4-PRE" / "attempts" / f"att2-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-H4-PRE",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(att2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc == 0
    assert _count_calls(calls_dir) == 2
    reclaimed_meta = json.loads((att1 / ".reclaimed.json").read_text(encoding="utf-8"))
    assert reclaimed_meta["stage"] == "PRE_DISPATCH"

    led_after = task_runner.load_ledger(ledger_path)
    trk_after = task_runner.load_g4_tracker(trk_path)
    assert led_after["state"] == "READY_FOR_ACCEPTANCE"
    assert led_after["active_g4_reservations"] == {}
    assert led_after["g4_invocations_by_sha"][sha1] == 1
    assert trk_after["in_flight"] == {}
    assert trk_after["sha_invocations"][sha1] == 1
    assert any(
        ev.get("kind") == "G4_RESERVATION_RECLAIMED"
        and ev.get("detail", {}).get("stage") == "PRE_DISPATCH"
        for ev in led_after["events"]
    )
    union = task_runner.collect_g4_attempt_union([att1.parent], trk_after, candidate_sha=sha1)
    assert union["total_rounds"] == 1
    assert union["sha_count"] == 1
    lock_written = json.loads((att2 / ".review-attempt.lock").read_text(encoding="utf-8"))
    assert lock_written["pid"] == os.getpid()
    assert isinstance(lock_written["process_create_time"], int)
    assert isinstance(lock_written["reservation_id"], str) and lock_written["reservation_id"]
    assert isinstance(lock_written["hard_deadline_utc"], str)
    disp_written = json.loads((att2 / ".dispatch-started.json").read_text(encoding="utf-8"))
    assert disp_written["candidate_sha"] == sha1
    assert disp_written["reservation_id"] == lock_written["reservation_id"]


def test_sr01_partial_pass_blocker_preserved_billed_and_capped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SR-01: Killed attempt with pass1 blocker & corrupt pass2 surfaces blocker, bills once, caps at 2."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_sr01", qualified_routes=[])
    calls_dir = _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=False)
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-SR01", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    dead_pid = _spawn_exited_pid()
    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    att1 = repo_dir / "harness" / "runs" / "T-SR01" / "attempts" / f"att1-{sha1[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-1-{sha1[:8]}"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 987654321,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": sha1,
                "task_id": "T-SR01",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / ".dispatch-started.json").write_text(
        json.dumps(
            {
                "reservation_id": res_id,
                "dispatched_at_utc": past_iso,
                "candidate_sha": sha1,
                "base_sha": "0" * 40,
            }
        ),
        encoding="utf-8",
    )
    # Intentionally omit pass1.provenance.json and consolidated-review.json; corrupt pass2.json.
    blocker = _sample_finding(
        "P1-SR01",
        "high",
        "Critical data loss bug",
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:mini repo",
            "expected_failure_pattern": "mini repo",
        },
    )
    p1_payload = _sample_pass(
        sha1,
        "correctness_and_tests",
        verdict="CHANGES_REQUESTED",
        findings=[blocker],
    )
    (att1 / "pass1.json").write_text(json.dumps(p1_payload), encoding="utf-8")
    (att1 / "pass2.json").write_text("{truncated_json", encoding="utf-8")
    (att1 / "pass1.raw.jsonl").write_text(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {
                    "input_tokens": 1000000,
                    "cached_input_tokens": 0,
                    "output_tokens": 0,
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )

    led = task_runner.load_ledger(ledger_path)
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": sha1,
            "out_dir": norm_att1,
            "packet_version": 1,
            "task_id": "T-SR01",
            "base_sha": "0" * 40,
            "pid": dead_pid,
            "process_create_time": 987654321,
            "reserved_at_utc": past_iso,
            "hard_deadline_utc": future_iso,
        }
    }
    led["g4_invocations_by_sha"] = {sha1: 1}
    task_runner.save_ledger(ledger_path, led)

    trk_path = task_runner.default_g4_tracker_path("T-SR01", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-SR01")
    trk["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 987654321,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(trk_path, trk)

    # Replacement Attempt 2 runs with clean APPROVE stubs, must surface Attempt 1's blocker.
    att2 = repo_dir / "harness" / "runs" / "T-SR01" / "attempts" / f"att2-{sha1[:12]}"
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-SR01",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(att2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc2 == 1
    assert _count_calls(calls_dir) == 2

    # Truncated pass2.json moved aside; valid pass1.json kept; synthesized consolidated-review.json exists.
    assert (att1 / "pass2.corrupt.json").is_file()
    assert not (att1 / "pass2.json").is_file()
    assert (att1 / "pass1.json").is_file()
    rep1 = json.loads((att1 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep1["review_gate_status"] == "BLOCKED_INFRA"
    assert rep1["interrupted_reclaimed"] is True
    assert rep1["passes_completed"] == 1
    assert any(f.get("id") == "P1-SR01" for f in rep1["consolidated_findings"])

    rep2 = json.loads((att2 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep2["review_gate_status"] == "CHANGES_REQUESTED"
    assert rep2["blocking_open_count"] >= 1
    assert any(f.get("id") == "P1-SR01" for f in rep2["consolidated_findings"])

    led_after = task_runner.load_ledger(ledger_path)
    trk_after = task_runner.load_g4_tracker(trk_path)
    assert led_after["spent_api_equiv_usd"] == pytest.approx(2.5, abs=1e-6)
    assert led_after["g4_invocations_by_sha"][sha1] == 2
    assert trk_after["sha_invocations"][sha1] == 2

    # Attempt 3 fails closed (max_g4_invocations_per_candidate_sha == 2) & does not double-bill.
    att3 = repo_dir / "harness" / "runs" / "T-SR01" / "attempts" / f"att3-{sha1[:12]}"
    rc3 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-SR01",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(att3),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc3 == 2
    assert _count_calls(calls_dir) == 2
    assert task_runner.load_ledger(ledger_path)["spent_api_equiv_usd"] == pytest.approx(
        2.5, abs=1e-6
    )


def test_sr02_whole_attempt_deadline_and_stale_finalizer_fencing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SR-02: Live PID within hard_deadline_utc is not reclaimed; reclaimed wrapper writes 0 files/rounds."""
    import threading
    import time
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    # 1. Live os.getpid() past single-pass 900s yet within hard_deadline_utc must NOT be reclaimed.
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_sr02_live", qualified_routes=[])
    calls_live = _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=True)
    ledger_live = _setup_ledger_for_g4_test(
        repo_dir, "T-SR02-LIVE", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    now_dt = datetime.now(timezone.utc)
    past_1200s = (now_dt - timedelta(seconds=1200)).isoformat()
    future_deadline = (now_dt + timedelta(seconds=3600)).isoformat()
    live_pid = os.getpid()
    live_res_id = f"{live_pid}-live-1"
    att_live1 = repo_dir / "harness" / "runs" / "T-SR02-LIVE" / "attempts" / f"att1-{sha1[:12]}"
    att_live1.mkdir(parents=True, exist_ok=True)
    norm_live1 = task_runner._norm_attempt_dir(att_live1)

    led_l = task_runner.load_ledger(ledger_live)
    led_l["active_g4_reservations"] = {
        live_res_id: {
            "candidate_sha": sha1,
            "out_dir": norm_live1,
            "packet_version": 1,
            "task_id": "T-SR02-LIVE",
            "base_sha": "0" * 40,
            "pid": live_pid,
            "reserved_at_utc": past_1200s,
            "hard_deadline_utc": future_deadline,
        }
    }
    task_runner.save_ledger(ledger_live, led_l)
    trk_live_path = task_runner.default_g4_tracker_path("T-SR02-LIVE", repo_root=repo_dir)
    trk_l = task_runner.load_g4_tracker(trk_live_path, task_id="T-SR02-LIVE")
    trk_l["in_flight"][live_res_id] = {
        "candidate_sha": sha1,
        "out_dir": norm_live1,
        "pid": live_pid,
        "reserved_at_utc": past_1200s,
        "hard_deadline_utc": future_deadline,
    }
    task_runner.save_g4_tracker(trk_live_path, trk_l)

    att_live2 = repo_dir / "harness" / "runs" / "T-SR02-LIVE" / "attempts" / f"att2-{sha1[:12]}"
    rc_live = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-SR02-LIVE",
            "--ledger",
            str(ledger_live),
            "--out-dir",
            str(att_live2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    assert rc_live == 2
    assert _count_calls(calls_live) == 0
    assert live_res_id in task_runner.load_g4_tracker(trk_live_path)["in_flight"]

    # 2. Reclaimed stale wrapper resuming in _finalize_and_exit / _record_g4_outcome writes 0 outputs/rounds.
    repo_fence, sha_f = _init_policy_repo(tmp_path / "repo_sr02_fence", qualified_routes=[])
    entered_flag = tmp_path / "sr02_entered.flag"
    release_flag = tmp_path / "sr02_release.flag"
    codex_script = tmp_path / "fake_codex_sr02_fence.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "sys.stdin.read()\n"
            f"entered = pathlib.Path({str(entered_flag)!r})\n"
            f"release = pathlib.Path({str(release_flag)!r})\n"
            "entered.write_text('1', encoding='utf-8')\n"
            "deadline = time.monotonic() + 15.0\n"
            "while not release.is_file() and time.monotonic() < deadline:\n"
            "    time.sleep(0.02)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha_f!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 1000000, 'cached_input_tokens': 0, 'output_tokens': 0}}), "
            "flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)

    ledger_fence = _setup_ledger_for_g4_test(
        repo_fence, "T-SR02-FENCE", state="REVIEW_FROZEN_G4", candidate_sha=sha_f
    )
    trk_fence_path = task_runner.default_g4_tracker_path("T-SR02-FENCE", repo_root=repo_fence)
    out_fence = tmp_path / "sr02_fence_out"
    rc_box: list[int] = []

    def _run_stale() -> None:
        rc_box.append(
            codex_room_review.main(
                [
                    "--commit",
                    sha_f,
                    "--task-id",
                    "T-SR02-FENCE",
                    "--ledger",
                    str(ledger_fence),
                    "--out-dir",
                    str(out_fence),
                    "--repo-root",
                    str(repo_fence),
                    "--backend",
                    "codex",
                ]
            )
        )

    th = threading.Thread(target=_run_stale)
    th.start()
    deadline = time.monotonic() + 15.0
    while not entered_flag.is_file() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert entered_flag.is_file()

    # Simulate external reclaim clearing both tracker in_flight and ledger active_g4_reservations.
    with task_runner._ledger_lock(trk_fence_path):
        with task_runner._ledger_lock(ledger_fence):
            cur_t = task_runner.load_g4_tracker(trk_fence_path)
            cur_t["in_flight"].clear()
            task_runner.save_g4_tracker(trk_fence_path, cur_t)
            cur_l = task_runner.load_ledger(ledger_fence)
            cur_l["active_g4_reservations"].clear()
            cur_l["state"] = "BLOCKED_INFRA"
            task_runner.save_ledger(ledger_fence, cur_l)

    release_flag.write_text("go\n", encoding="utf-8")
    th.join(timeout=20.0)

    assert rc_box == [2]
    assert not (out_fence / "consolidated-review.json").exists()
    assert not (out_fence / "consolidated-review.md").exists()
    led_f_after = task_runner.load_ledger(ledger_fence)
    trk_f_after = task_runner.load_g4_tracker(trk_fence_path)
    assert led_f_after["g4_rounds_total"] == 0
    assert led_f_after["g4_rounds_in_packet"] == 0
    assert trk_f_after["completed_rounds"] == 0
    assert trk_f_after["completed_attempts"] == {}
    assert trk_f_after["attempts"] == {}
    assert led_f_after["spent_api_equiv_usd"] == pytest.approx(5.0, abs=1e-6)
    assert any(ev.get("kind") == "G4_STALE_RESERVATION_IGNORED" for ev in led_f_after["events"])


def test_sr02_hard_deadline_kills_live_child_and_early_provenance_persists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Expired hard_deadline_utc terminates matching child tree; Pass 1 provenance writes early."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import schema_utils, task_runner

    # 1. Expired hard_deadline_utc kills live child process matching (pid, create_time) and reclaims.
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_sr02_kill", qualified_routes=[])
    calls_dir = _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=False)
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-SR02-KILL", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        alive, child_ct = schema_utils.get_process_identity(child.pid)
        assert alive is True
        assert isinstance(child_ct, int)
        # Refuse killing when expected_create_time is None.
        assert schema_utils.terminate_matching_process_tree(child.pid, None) is False

        now_dt = datetime.now(timezone.utc)
        past_reserved = (now_dt - timedelta(seconds=300)).isoformat()
        expired_deadline = (now_dt - timedelta(seconds=10)).isoformat()
        att1 = repo_dir / "harness" / "runs" / "T-SR02-KILL" / "attempts" / f"att1-{sha1[:12]}"
        att1.mkdir(parents=True, exist_ok=True)
        norm_att1 = task_runner._norm_attempt_dir(att1)
        res_id = f"{child.pid}-expired-1"
        (att1 / ".review-attempt.lock").write_text(
            json.dumps(
                {
                    "reservation_id": res_id,
                    "pid": child.pid,
                    "process_create_time": child_ct,
                    "hard_deadline_utc": expired_deadline,
                    "candidate_sha": sha1,
                    "task_id": "T-SR02-KILL",
                    "dry_run": False,
                    "created_at_utc": past_reserved,
                }
            ),
            encoding="utf-8",
        )
        led = task_runner.load_ledger(ledger_path)
        led["active_g4_reservations"] = {
            res_id: {
                "candidate_sha": sha1,
                "out_dir": norm_att1,
                "packet_version": 1,
                "task_id": "T-SR02-KILL",
                "base_sha": "0" * 40,
                "pid": child.pid,
                "process_create_time": child_ct,
                "reserved_at_utc": past_reserved,
                "hard_deadline_utc": expired_deadline,
            }
        }
        led["g4_invocations_by_sha"] = {sha1: 1}
        task_runner.save_ledger(ledger_path, led)
        trk_path = task_runner.default_g4_tracker_path("T-SR02-KILL", repo_root=repo_dir)
        trk = task_runner.load_g4_tracker(trk_path, task_id="T-SR02-KILL")
        trk["in_flight"][res_id] = {
            "candidate_sha": sha1,
            "out_dir": norm_att1,
            "pid": child.pid,
            "process_create_time": child_ct,
            "reserved_at_utc": past_reserved,
            "hard_deadline_utc": expired_deadline,
        }
        trk["sha_invocations"][sha1] = 1
        task_runner.save_g4_tracker(trk_path, trk)

        att2 = repo_dir / "harness" / "runs" / "T-SR02-KILL" / "attempts" / f"att2-{sha1[:12]}"
        rc = codex_room_review.main(
            [
                "--commit",
                sha1,
                "--task-id",
                "T-SR02-KILL",
                "--ledger",
                str(ledger_path),
                "--out-dir",
                str(att2),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "codex",
            ]
        )
        assert rc == 0
        assert _count_calls(calls_dir) == 2
        alive_after, _ = schema_utils.get_process_identity(child.pid)
        assert alive_after is False
        led_after = task_runner.load_ledger(ledger_path)
        assert any(
            ev.get("kind") == "G4_RESERVATION_RECLAIMED"
            and ev.get("detail", {}).get("reason") == "hard_timeout"
            for ev in led_after["events"]
        )
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)

    # 2. Pass 1 provenance is written immediately when Pass 1 completes even if Pass 2 aborts.
    repo_p, sha_p = _init_policy_repo(tmp_path / "repo_early_prov", qualified_routes=[])
    ledger_p = _setup_ledger_for_g4_test(
        repo_p, "T-EARLY-PROV", state="REVIEW_FROZEN_G4", candidate_sha=sha_p
    )
    codex_ep = tmp_path / "fake_codex_early_prov.py"
    prefix_ep = _write_fake_codex_script(
        codex_ep,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "prompt = sys.stdin.read()\n"
            "if out_path.name == 'pass2.json':\n"
            "    time.sleep(0.3)\n"
            "    sys.exit(99)\n"
            f"payload = {{'revision_sha': {sha_p!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix_ep)
    out_ep = repo_p / "harness" / "runs" / "T-EARLY-PROV" / "attempts" / f"ep-{sha_p[:12]}"
    # Simulate exception during Pass 2 collection so _record_and_classify is bypassed.
    orig_exec_two = codex_room_review._execute_two_passes

    def _abort_on_p2(runner: Any, p1_kw: dict[str, Any], p2_kw: dict[str, Any], *, sequential: bool) -> Any:
        assert runner(**p1_kw) is not None
        assert (out_ep / "pass1.provenance.json").is_file()
        raise RuntimeError("simulated mid-flight kill during pass2")

    monkeypatch.setattr(codex_room_review, "_execute_two_passes", _abort_on_p2)
    with pytest.raises(RuntimeError, match="simulated mid-flight kill"):
        codex_room_review.main(
            [
                "--commit",
                sha_p,
                "--task-id",
                "T-EARLY-PROV",
                "--ledger",
                str(ledger_p),
                "--out-dir",
                str(out_ep),
                "--repo-root",
                str(repo_p),
                "--backend",
                "codex",
            ]
        )
    monkeypatch.setattr(codex_room_review, "_execute_two_passes", orig_exec_two)
    prov1 = json.loads((out_ep / "pass1.provenance.json").read_text(encoding="utf-8"))
    assert prov1["candidate_sha"] == sha_p
    assert prov1["lens"] == "correctness_and_tests"
    assert prov1["backend"] == "codex"
    assert prov1["model"] == "gpt-6.2-sol"


def test_p1_001_reclaimed_archived_pass_blocker_blocks_ledgerless_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Archived pass1.codex-failed.json blocker persists through reclaim & blocks ledgerless APPROVE."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1001_arch", qualified_routes=[])
    _install_counting_codex_stub(tmp_path, monkeypatch, sha1, emit_usage=False)
    dead_pid = _spawn_exited_pid()
    now_dt = datetime.now(timezone.utc)
    past_iso = (now_dt - timedelta(seconds=60)).isoformat()
    future_iso = (now_dt + timedelta(hours=1)).isoformat()

    att1 = repo_dir / "harness" / "runs" / "T-P1001-NOLOG" / "attempts" / f"att1-{sha1[:12]}"
    att1.mkdir(parents=True, exist_ok=True)
    norm_att1 = task_runner._norm_attempt_dir(att1)
    res_id = f"{dead_pid}-p1001-1"
    (att1 / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_pid,
                "process_create_time": 555666777,
                "reservation_id": res_id,
                "hard_deadline_utc": future_iso,
                "candidate_sha": sha1,
                "task_id": "T-P1001-NOLOG",
                "dry_run": False,
                "created_at_utc": past_iso,
            }
        ),
        encoding="utf-8",
    )
    (att1 / ".dispatch-started.json").write_text(
        json.dumps(
            {
                "reservation_id": res_id,
                "dispatched_at_utc": past_iso,
                "candidate_sha": sha1,
                "base_sha": "0" * 40,
            }
        ),
        encoding="utf-8",
    )
    blocker = _sample_finding(
        "P1-ARCH-01",
        "high",
        "Archived pass blocker bug",
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:mini repo",
            "expected_failure_pattern": "mini repo",
        },
    )
    archived_p1 = _sample_pass(
        sha1,
        "correctness_and_tests",
        verdict="CHANGES_REQUESTED",
        findings=[blocker],
    )
    (att1 / "pass1.codex-failed.json").write_text(json.dumps(archived_p1), encoding="utf-8")

    trk_path = task_runner.default_g4_tracker_path("T-P1001-NOLOG", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-P1001-NOLOG")
    trk["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": norm_att1,
        "pid": dead_pid,
        "process_create_time": 555666777,
        "reserved_at_utc": past_iso,
        "hard_deadline_utc": future_iso,
    }
    trk["sha_invocations"][sha1] = 1
    task_runner.save_g4_tracker(trk_path, trk)

    # Re-run WITHOUT a ledger using clean APPROVE stubs -> must fail closed, never PASSED.
    att2 = repo_dir / "harness" / "runs" / "T-P1001-NOLOG" / "attempts" / f"att2-{sha1[:12]}"
    rc2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-P1001-NOLOG",
            "--out-dir",
            str(att2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc2 == 2
    rep1 = json.loads((att1 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep1["review_gate_status"] == "BLOCKED_INFRA"
    assert rep1["blocking_open_count"] >= 1
    assert any(f.get("id") == "P1-ARCH-01" for f in rep1["consolidated_findings"])

    rep2 = json.loads((att2 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep2["review_gate_status"] == "BLOCKED"

    # Also verify _record_g4_outcome directly in ledgerless mode when APPROVE passes complete.
    att3 = repo_dir / "harness" / "runs" / "T-P1001-NOLOG" / "attempts" / f"att3-{sha1[:12]}"
    att3.mkdir(parents=True, exist_ok=True)
    trk3 = task_runner.load_g4_tracker(trk_path)
    trk3["in_flight"]["res-direct-nolog"] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(att3),
    }
    task_runner.save_g4_tracker(trk_path, trk3)
    direct_report = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    assert direct_report["review_gate_status"] == "PASSED"
    states_ok = {
        "pass1": codex_room_review.PassState(pass_name="pass1", lens="correctness_and_tests"),
        "pass2": codex_room_review.PassState(pass_name="pass2", lens="security_and_invariants"),
    }
    codex_room_review._record_g4_outcome(
        trk_path,
        None,
        "res-direct-nolog",
        task_id="T-P1001-NOLOG",
        git_top=repo_dir,
        out_dir=att3,
        candidate_sha=sha1,
        report=direct_report,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(att3, direct_report),
    )
    assert direct_report["review_gate_status"] == "BLOCKED"
    rep3 = json.loads((att3 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep3["review_gate_status"] == "BLOCKED"
    trk_after = task_runner.load_g4_tracker(trk_path)
    assert trk_after["attempts"]["res-direct-nolog"]["status"] == "BLOCKED"


def test_p1_005_corrupt_tracker_with_mismatched_reservation_preserves_active_peer_g1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Corrupt g4-tracker.json + stale/epoch-mismatched reservation preserves ACTIVE_PEER_G1."""
    import threading
    import time
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1005", qualified_routes=[])
    entered_flag = tmp_path / "p1005_entered.flag"
    release_flag = tmp_path / "p1005_release.flag"
    fake_codex = tmp_path / "fake_codex_p1005.py"
    prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"entered = pathlib.Path({str(entered_flag)!r})\n"
            f"release = pathlib.Path({str(release_flag)!r})\n"
            "entered.write_text('1', encoding='utf-8')\n"
            "deadline = time.monotonic() + 15.0\n"
            "while not release.is_file() and time.monotonic() < deadline:\n"
            "    time.sleep(0.02)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 2000, 'output_tokens': 1500}}), "
            "flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix)

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-P1005", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    trk_path = repo_dir / "harness" / "runs" / "T-P1005" / "g4-tracker.json"
    out_dir = tmp_path / "p1005_out"
    rc_box: list[int] = []

    def _run_g4() -> None:
        rc_box.append(
            codex_room_review.main(
                [
                    "--commit",
                    sha1,
                    "--task-id",
                    "T-P1005",
                    "--ledger",
                    str(ledger_path),
                    "--out-dir",
                    str(out_dir),
                    "--repo-root",
                    str(repo_dir),
                    "--backend",
                    "codex",
                ]
            )
        )

    th = threading.Thread(target=_run_g4)
    th.start()
    deadline = time.monotonic() + 15.0
    while not entered_flag.is_file() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert entered_flag.is_file()

    # Advance ledger to packet_version=2 / ACTIVE_PEER_G1 and corrupt g4-tracker.json.
    with task_runner._ledger_lock(ledger_path):
        cur = task_runner.load_ledger(ledger_path)
        cur["packet_version"] = 2
        cur["candidate_sha"] = None
        cur["g4_rounds_in_packet"] = 0
        cur["state"] = "ACTIVE_PEER_G1"
        task_runner.save_ledger(ledger_path, cur)
    trk_path.write_text("{corrupt", encoding="utf-8")

    release_flag.write_text("go\n", encoding="utf-8")
    th.join(timeout=20.0)

    assert rc_box == [2]
    assert not (out_dir / "consolidated-review.json").exists()
    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["state"] == "ACTIVE_PEER_G1"
    assert led_after["active_g4_reservations"] == {}
    assert led_after["g4_rounds_total"] == 0
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.077, abs=1e-6)
    ev_kinds = [ev.get("kind") for ev in led_after["events"]]
    assert "G4_STALE_RESERVATION_IGNORED" in ev_kinds
    assert "G4_TRACKER_CORRUPT_BLOCKED" not in ev_kinds

    # Re-reconciling raw logs is idempotent (no double billing).
    assert task_runner._reconcile_raw_logs_for_reclaim(out_dir, led_after, repo_root=repo_dir) is False
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.077, abs=1e-6)


def test_p1_006_epoch_mismatch_stale_finalizer_adds_zero_rounds_and_zero_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Epoch-mismatched stale finalizer writes 0 consolidated-review.json and adds 0 rounds."""
    import threading
    import time
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1006", qualified_routes=[])
    entered_flag = tmp_path / "p1006_entered.flag"
    release_flag = tmp_path / "p1006_release.flag"
    fake_codex = tmp_path / "fake_codex_p1006.py"
    prefix = _write_fake_codex_script(
        fake_codex,
        (
            "import json, pathlib, sys, time\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            f"entered = pathlib.Path({str(entered_flag)!r})\n"
            f"release = pathlib.Path({str(release_flag)!r})\n"
            "entered.write_text('1', encoding='utf-8')\n"
            "deadline = time.monotonic() + 15.0\n"
            "while not release.is_file() and time.monotonic() < deadline:\n"
            "    time.sleep(0.02)\n"
            "lens = 'security_and_invariants' if out_path.name == 'pass2.json' "
            "else 'correctness_and_tests'\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': lens, 'verdict': 'APPROVE', "
            "'summary': 'ok', 'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
            "out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 10000, 'cached_input_tokens': 1000, 'output_tokens': 1000}}), "
            "flush=True)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: prefix)

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-P1006", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = tmp_path / "p1006_out"
    rc_box: list[int] = []

    def _run_g4() -> None:
        rc_box.append(
            codex_room_review.main(
                [
                    "--commit",
                    sha1,
                    "--task-id",
                    "T-P1006",
                    "--ledger",
                    str(ledger_path),
                    "--out-dir",
                    str(out_dir),
                    "--repo-root",
                    str(repo_dir),
                    "--backend",
                    "codex",
                ]
            )
        )

    th = threading.Thread(target=_run_g4)
    th.start()
    deadline = time.monotonic() + 15.0
    while not entered_flag.is_file() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert entered_flag.is_file()

    # Keep reservation in active_g4_reservations but bump packet_version so epoch mismatches.
    with task_runner._ledger_lock(ledger_path):
        cur = task_runner.load_ledger(ledger_path)
        cur["packet_version"] = 2
        cur["g4_rounds_in_packet"] = 0
        task_runner.save_ledger(ledger_path, cur)

    release_flag.write_text("go\n", encoding="utf-8")
    th.join(timeout=20.0)

    assert rc_box == [2]
    assert not (out_dir / "consolidated-review.json").exists()
    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["g4_rounds_total"] == 0
    assert led_after["g4_rounds_in_packet"] == 0
    assert any(ev.get("kind") == "G4_STALE_RESERVATION_IGNORED" for ev in led_after["events"])


def test_preflight_g4_caps_lock_order_matches_record_replan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_preflight_g4_caps locks all sorted trackers (incl. missing root) before ledger."""
    from contextlib import contextmanager
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_lock_order", qualified_routes=[])

    # Create CHILD-A ledger bound to ROOT, plus existing CHILD-A and ZZ-CHILD-B trackers,
    # while ROOT/g4-tracker.json does NOT exist yet on disk.
    child_a_dir = repo_dir / "harness" / "runs" / "CHILD-A"
    child_a_dir.mkdir(parents=True, exist_ok=True)
    child_a_pkt = child_a_dir / "packet.md"
    child_a_pkt.write_text(
        "# Packet\n\n- **Root Task ID**: `ROOT`\n- **Packet Version**: `1`\n",
        encoding="utf-8",
    )
    ledger_path = child_a_dir / "ledger.json"
    led = task_runner.init_or_load_ledger(
        ledger_path,
        root_task_id="ROOT",
        task_id="CHILD-A",
        base_sha="0" * 40,
        budget_usd=6.0,
    )
    led["state"] = "REVIEW_FROZEN_G4"
    led["candidate_sha"] = sha1
    task_runner.save_ledger(ledger_path, led)

    child_a_tracker = task_runner.default_g4_tracker_path("CHILD-A", repo_root=repo_dir)
    task_runner.save_g4_tracker(
        child_a_tracker, task_runner.load_g4_tracker(child_a_tracker, task_id="CHILD-A")
    )

    zz_dir = repo_dir / "harness" / "runs" / "ZZ-CHILD-B"
    zz_dir.mkdir(parents=True, exist_ok=True)
    (zz_dir / "packet.md").write_text(
        "# Packet\n\n- **Root Task ID**: `ROOT`\n- **Packet Version**: `1`\n",
        encoding="utf-8",
    )
    zz_tracker = task_runner.default_g4_tracker_path("ZZ-CHILD-B", repo_root=repo_dir)
    task_runner.save_g4_tracker(
        zz_tracker, task_runner.load_g4_tracker(zz_tracker, task_id="ZZ-CHILD-B")
    )

    root_tracker = task_runner.default_g4_tracker_path("ROOT", repo_root=repo_dir)
    assert not root_tracker.exists()

    acquired: list[Path] = []
    first_acquired: list[Path] = []
    active_counts: dict[Path, int] = {}
    new_lock_after_ledger: list[Path] = []
    orig_lock = task_runner._ledger_lock

    @contextmanager
    def _recording_lock(path: Path):
        res = Path(path).resolve()
        acquired.append(res)
        if res not in first_acquired:
            if ledger_path.resolve() in first_acquired:
                new_lock_after_ledger.append(res)
            first_acquired.append(res)
        active_counts[res] = active_counts.get(res, 0) + 1
        try:
            with orig_lock(path):
                yield
        finally:
            active_counts[res] -= 1
            if active_counts[res] == 0:
                del active_counts[res]

    monkeypatch.setattr(task_runner, "_ledger_lock", _recording_lock)

    out_dir = child_a_dir / "attempts" / f"r1-{sha1[:12]}"
    args = _build_parser().parse_args(
        [
            "--commit",
            sha1,
            "--task-id",
            "CHILD-A",
            "--task-packet",
            str(child_a_pkt),
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "codex",
        ]
    )
    rc, trk_out, res_id = codex_room_review._preflight_g4_caps(
        args, out_dir, repo_dir, sha1, ledger_path
    )
    assert rc is None
    assert trk_out == root_tracker
    assert res_id is not None

    expected_trackers_sorted = sorted(
        [
            child_a_tracker.resolve(),
            root_tracker.resolve(),
            zz_tracker.resolve(),
        ],
        key=lambda p: p.as_posix(),
    )
    ledger_res = ledger_path.resolve()
    assert ledger_res in first_acquired
    assert new_lock_after_ledger == []
    ledger_idx = first_acquired.index(ledger_res)
    for t_res in expected_trackers_sorted:
        assert t_res in first_acquired, f"Missing lock for {t_res}"
        assert first_acquired.index(t_res) < ledger_idx
    pre_ledger_locks = first_acquired[:ledger_idx]
    assert pre_ledger_locks == sorted(pre_ledger_locks, key=lambda p: p.as_posix())


def test_corrupt_tracker_without_ledger_and_active_reservation_id_returns_stale_without_writing(
    tmp_path: Path,
) -> None:
    """Corrupt tracker with non-None reservation_id and no ledger fails closed as STALE_RESERVATION."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p2002", qualified_routes=[])
    trk_path = task_runner.default_g4_tracker_path("T-P2002", repo_root=repo_dir)
    trk_path.parent.mkdir(parents=True, exist_ok=True)
    trk_path.write_text("{corrupt", encoding="utf-8")

    states_ok = {
        "pass1": codex_room_review.PassState(pass_name="pass1", lens="correctness_and_tests"),
        "pass2": codex_room_review.PassState(pass_name="pass2", lens="security_and_invariants"),
    }

    # Case 1: ledger_path=None with non-None reservation_id -> STALE_RESERVATION, 0 outputs.
    out_none = tmp_path / "p2002_out_none"
    out_none.mkdir(parents=True, exist_ok=True)
    report_none = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    res_none = codex_room_review._record_g4_outcome(
        trk_path,
        None,
        "res-p2002-1",
        task_id="T-P2002",
        git_top=repo_dir,
        out_dir=out_none,
        candidate_sha=sha1,
        report=report_none,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_none, report_none),
    )
    assert res_none == "STALE_RESERVATION"
    assert not (out_none / "consolidated-review.json").exists()
    assert not (out_none / "consolidated-review.md").exists()

    # Case 2: missing ledger_path file with non-None reservation_id -> STALE_RESERVATION, 0 outputs.
    out_missing = tmp_path / "p2002_out_missing"
    out_missing.mkdir(parents=True, exist_ok=True)
    report_missing = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    res_missing = codex_room_review._record_g4_outcome(
        trk_path,
        tmp_path / "does_not_exist_ledger.json",
        "res-p2002-2",
        task_id="T-P2002",
        git_top=repo_dir,
        out_dir=out_missing,
        candidate_sha=sha1,
        report=report_missing,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_missing, report_missing),
    )
    assert res_missing == "STALE_RESERVATION"
    assert not (out_missing / "consolidated-review.json").exists()
    assert not (out_missing / "consolidated-review.md").exists()

    # Case 3: reservation_id=None with ledger_path=None preserves corrupt-tracker BLOCKED output.
    out_no_res = tmp_path / "p2002_out_no_res"
    out_no_res.mkdir(parents=True, exist_ok=True)
    report_no_res = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    res_no_res = codex_room_review._record_g4_outcome(
        trk_path,
        None,
        None,
        task_id="T-P2002",
        git_top=repo_dir,
        out_dir=out_no_res,
        candidate_sha=sha1,
        report=report_no_res,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_no_res, report_no_res),
    )
    assert res_no_res is None
    assert report_no_res["review_gate_status"] == "BLOCKED"
    assert (out_no_res / "consolidated-review.json").is_file()


def test_watchdog_tracks_active_pid_and_cleans_up_on_exit(tmp_path: Path) -> None:
    """_run_subprocess_with_watchdog writes active_pid_path while running and unlinks on exit."""
    active_pid_path = tmp_path / ".active-pass-pass1.pid.json"
    observed_path = tmp_path / "observed_pid.json"
    script = tmp_path / "check_active_pid.py"
    script.write_text(
        "\n".join(
            [
                "import json, os, pathlib, time",
                f"pid_file = pathlib.Path({str(active_pid_path)!r})",
                f"obs_file = pathlib.Path({str(observed_path)!r})",
                "deadline = time.monotonic() + 5.0",
                "while not pid_file.is_file() and time.monotonic() < deadline:",
                "    time.sleep(0.02)",
                "if pid_file.is_file():",
                "    data = json.loads(pid_file.read_text(encoding='utf-8'))",
                "    data['self_pid'] = os.getpid()",
                "    obs_file.write_text(json.dumps(data), encoding='utf-8')",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    rc, _stdout, _stderr, term_reason = codex_room_review._run_subprocess_with_watchdog(
        [sys.executable, "-u", str(script)],
        pass_name="pass1",
        timeout_sec=10.0,
        idle_timeout_sec=10.0,
        active_pid_path=active_pid_path,
    )
    assert rc == 0
    assert term_reason is None
    assert observed_path.is_file()
    obs = json.loads(observed_path.read_text(encoding="utf-8"))
    assert obs["pid"] == obs["self_pid"]
    assert obs["pass_name"] == "pass1"
    assert not active_pid_path.exists()

    # Timeout case also cleans up active_pid_path and flushes termination_reason to stderr_log_path.
    hang_script = tmp_path / "hang_pass.py"
    hang_script.write_text("import time; time.sleep(30.0)\n", encoding="utf-8")
    timeout_pid_path = tmp_path / ".active-pass-pass2.pid.json"
    timeout_raw = tmp_path / "pass2.raw.jsonl"
    timeout_stderr = tmp_path / "pass2.stderr.log"
    _rc_to, _out_to, err_to, term_to = codex_room_review._run_subprocess_with_watchdog(
        [sys.executable, "-u", str(hang_script)],
        pass_name="pass2",
        timeout_sec=0.2,
        idle_timeout_sec=0.2,
        active_pid_path=timeout_pid_path,
        raw_log_path=timeout_raw,
        stderr_log_path=timeout_stderr,
    )
    assert term_to is not None
    assert not timeout_pid_path.exists()
    assert timeout_raw.is_file()
    assert term_to in timeout_stderr.read_text(encoding="utf-8")
    assert term_to in "".join(err_to)


def test_watchdog_streams_raw_jsonl_while_running_and_reclaim_bills(
    tmp_path: Path,
) -> None:
    """P1-001: _run_subprocess_with_watchdog streams raw_log_path/stderr_log_path live before exit."""
    import threading
    import time
    from datetime import datetime, timedelta, timezone
    from harness.scripts import schema_utils, task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1001_stream", qualified_routes=[])
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-STREAM-01", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    att_dir = repo_dir / "harness" / "runs" / "T-STREAM-01" / "attempts" / f"att1-{sha1[:12]}"
    att_dir.mkdir(parents=True, exist_ok=True)
    raw_log = att_dir / "pass1.raw.jsonl"
    stderr_log = att_dir / "pass1.stderr.log"
    active_pid_path = att_dir / ".active-pass-pass1.pid.json"
    emitted_flag = tmp_path / "stream_emitted.flag"

    script = tmp_path / "streaming_reviewer.py"
    script.write_text(
        "\n".join(
            [
                "import json, pathlib, sys, time",
                "print(json.dumps({'type': 'turn.completed', 'usage': "
                "{'input_tokens': 1000000, 'cached_input_tokens': 0, 'output_tokens': 0}}), flush=True)",
                "print('live stderr line', file=sys.stderr, flush=True)",
                f"pathlib.Path({str(emitted_flag)!r}).write_text('1', encoding='utf-8')",
                "time.sleep(30.0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    result_box: list[tuple[int, list[str], list[str], str | None]] = []

    def _run_wd() -> None:
        result_box.append(
            codex_room_review._run_subprocess_with_watchdog(
                [sys.executable, "-u", str(script)],
                pass_name="pass1",
                timeout_sec=30.0,
                idle_timeout_sec=30.0,
                active_pid_path=active_pid_path,
                raw_log_path=raw_log,
                stderr_log_path=stderr_log,
            )
        )

    th = threading.Thread(target=_run_wd)
    th.start()
    try:
        deadline = time.monotonic() + 10.0
        while not (
            emitted_flag.is_file()
            and active_pid_path.is_file()
            and raw_log.is_file()
            and "turn.completed" in raw_log.read_text(encoding="utf-8")
            and stderr_log.is_file()
            and "live stderr line" in stderr_log.read_text(encoding="utf-8")
        ) and time.monotonic() < deadline:
            time.sleep(0.02)

        # Assert streamed logs are already flushed to disk WHILE the subprocess is still alive.
        assert active_pid_path.is_file()
        pid_meta = json.loads(active_pid_path.read_text(encoding="utf-8"))
        alive, _ = schema_utils.get_process_identity(pid_meta["pid"])
        assert alive is True
        assert "turn.completed" in raw_log.read_text(encoding="utf-8")
        assert "live stderr line" in stderr_log.read_text(encoding="utf-8")
    finally:
        if active_pid_path.is_file():
            pid_meta = json.loads(active_pid_path.read_text(encoding="utf-8"))
            schema_utils.terminate_matching_process_tree(
                pid_meta["pid"], pid_meta["process_create_time"]
            )
        th.join(timeout=10.0)

    assert not active_pid_path.exists()
    assert len(result_box) == 1

    # Reclaim with dead wrapper PID bills the streamed usage into ledger.json.
    dead_proc = subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    dead_proc.wait(timeout=10)
    now_dt = datetime.now(timezone.utc)
    future_iso = (now_dt + timedelta(hours=1)).isoformat()
    res_id = f"{dead_proc.pid}-stream-reclaim"
    (att_dir / ".dispatch-started.json").write_text(
        json.dumps({"reservation_id": res_id, "candidate_sha": sha1}), encoding="utf-8"
    )
    (att_dir / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": dead_proc.pid,
                "process_create_time": 111222,
                "reservation_id": res_id,
                "candidate_sha": sha1,
                "hard_deadline_utc": future_iso,
            }
        ),
        encoding="utf-8",
    )
    trk_path = task_runner.default_g4_tracker_path("T-STREAM-01", repo_root=repo_dir)
    trk = task_runner.load_g4_tracker(trk_path, task_id="T-STREAM-01")
    trk["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(att_dir),
        "pid": dead_proc.pid,
        "process_create_time": 111222,
        "hard_deadline_utc": future_iso,
    }
    task_runner.save_g4_tracker(trk_path, trk)

    led = task_runner.load_ledger(ledger_path)
    led["active_g4_reservations"] = {
        res_id: {
            "candidate_sha": sha1,
            "out_dir": task_runner._norm_attempt_dir(att_dir),
            "packet_version": 1,
            "task_id": "T-STREAM-01",
            "base_sha": "0" * 40,
            "pid": dead_proc.pid,
            "process_create_time": 111222,
            "hard_deadline_utc": future_iso,
        }
    }
    task_runner.save_ledger(ledger_path, led)

    task_runner.reclaim_stale_g4_reservations(
        tracker_path=trk_path,
        ledger_path=ledger_path,
        attempt_roots=[att_dir.parent],
        repo_root=repo_dir,
        now_utc=now_dt,
    )
    led_after = task_runner.load_ledger(ledger_path)
    assert led_after["spent_api_equiv_usd"] == pytest.approx(2.50, abs=1e-6)


def test_record_g4_outcome_valid_tracker_missing_ledger_returns_stale_without_outputs(
    tmp_path: Path,
) -> None:
    """P1-003: Valid tracker + non-None missing ledger_path fails closed as STALE_RESERVATION."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1003", qualified_routes=[])
    trk_path = task_runner.default_g4_tracker_path("T-P1003", repo_root=repo_dir)
    out_dir = repo_dir / "harness" / "runs" / "T-P1003" / "attempts" / f"att1-{sha1[:12]}"
    out_dir.mkdir(parents=True, exist_ok=True)
    res_id = "res-p1003-missing-ledger"

    trk = task_runner.load_g4_tracker(trk_path, task_id="T-P1003")
    trk["completed_rounds"] = 1
    trk["packet_rounds"] = {"v1": 1}
    trk["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(out_dir),
        "packet_epoch": "v1",
    }
    task_runner.save_g4_tracker(trk_path, trk)

    missing_ledger = repo_dir / "harness" / "runs" / "T-P1003" / "ledger.json"
    assert not missing_ledger.exists()

    states_ok = {
        "pass1": codex_room_review.PassState(pass_name="pass1", lens="correctness_and_tests"),
        "pass2": codex_room_review.PassState(pass_name="pass2", lens="security_and_invariants"),
    }
    report = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    assert report["review_gate_status"] == "PASSED"

    res = codex_room_review._record_g4_outcome(
        trk_path,
        missing_ledger,
        res_id,
        task_id="T-P1003",
        git_top=repo_dir,
        out_dir=out_dir,
        candidate_sha=sha1,
        report=report,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_dir, report),
    )
    assert res == "STALE_RESERVATION"
    assert not (out_dir / "consolidated-review.json").exists()
    assert not (out_dir / "consolidated-review.md").exists()
    trk_after = task_runner.load_g4_tracker(trk_path)
    assert trk_after["completed_rounds"] == 1
    assert trk_after["packet_rounds"] == {"v1": 1}

    # With reservation_id=None and non-None missing ledger_path, must still fail closed as BLOCKED.
    out_dir_no_res = repo_dir / "harness" / "runs" / "T-P1003" / "attempts" / f"att2-{sha1[:12]}"
    out_dir_no_res.mkdir(parents=True, exist_ok=True)
    report_no_res = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    codex_room_review._record_g4_outcome(
        trk_path,
        missing_ledger,
        None,
        task_id="T-P1003",
        git_top=repo_dir,
        out_dir=out_dir_no_res,
        candidate_sha=sha1,
        report=report_no_res,
        states=states_ok,
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_dir_no_res, report_no_res),
    )
    assert report_no_res["review_gate_status"] == "BLOCKED"
    assert any("ledger" in err.lower() for err in report_no_res["errors"])


def test_h4b_reclaim_p1_001_preflight_blocks_orphan_lock_across_shas_and_ledger_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """P1-001: _preflight_g4_caps blocks on any unresolved orphan .review-attempt.lock across SHAs."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_h4b_p1001", qualified_routes=[])
    (repo_dir / "change2.txt").write_text("v2\n", encoding="utf-8")
    sha2 = _commit_repo_change(repo_dir, "second commit")

    monkeypatch.setattr(
        codex_room_review,
        "verify_role",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("reviewer must not run")),
    )
    monkeypatch.setattr(
        codex_room_review,
        "materialize_frozen_tree",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("materialize must not run")),
    )

    future_iso = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

    # Case A: ledger_path is None with orphan live lock for a DIFFERENT SHA (sha1) while reviewing sha2.
    orphan_a = repo_dir / "harness" / "runs" / "T-H4B-NOLOG" / "attempts" / f"orphan-{sha1[:12]}"
    orphan_a.mkdir(parents=True, exist_ok=True)
    (orphan_a / ".review-attempt.lock").write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "hard_deadline_utc": future_iso,
                "candidate_sha": sha1,
                "task_id": "T-H4B-NOLOG",
                "dry_run": False,
            }
        ),
        encoding="utf-8",
    )
    out_a = repo_dir / "harness" / "runs" / "T-H4B-NOLOG" / "attempts" / f"att2-{sha2[:12]}"
    rc_a = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-NOLOG",
            "--out-dir",
            str(out_a),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_a = capsys.readouterr().err
    assert rc_a == 2
    assert "Active G4 review already in flight" in err_a
    assert not out_a.exists()

    # Case B: ledger_path is not None with corrupt orphan lock in sibling child run across SHAs.
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-H4B-LED", state="REVIEW_FROZEN_G4", candidate_sha=sha2
    )
    orphan_b = repo_dir / "harness" / "runs" / "T-H4B-LED" / "attempts" / "orphan-corrupt"
    orphan_b.mkdir(parents=True, exist_ok=True)
    (orphan_b / ".review-attempt.lock").write_text("corrupt lock\n", encoding="utf-8")
    out_b = repo_dir / "harness" / "runs" / "T-H4B-LED" / "attempts" / f"att2-{sha2[:12]}"
    rc_b = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-LED",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_b),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_b = capsys.readouterr().err
    assert rc_b == 2
    assert "Active G4 review already in flight" in err_b
    assert not out_b.exists()

    # Case C: missing-SHA .review-attempt.lock (not exempted) and bare other-SHA lock with dispatch artifact -> rc == 2.
    (orphan_b / ".review-attempt.lock").write_text(
        json.dumps({"task_id": "T-H4B-LED"}), encoding="utf-8"
    )
    out_c = repo_dir / "harness" / "runs" / "T-H4B-LED" / "attempts" / f"att3-{sha2[:12]}"
    rc_c = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-LED",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_c),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_c = capsys.readouterr().err
    assert rc_c == 2
    assert "Active G4 review already in flight" in err_c
    assert not out_c.exists()

    (orphan_b / ".review-attempt.lock").write_text(
        json.dumps({"candidate_sha": sha1, "task_id": "T-H4B-LED"}), encoding="utf-8"
    )
    (orphan_b / ".dispatch-started.json").write_text(
        json.dumps({"candidate_sha": sha1}), encoding="utf-8"
    )
    out_d = repo_dir / "harness" / "runs" / "T-H4B-LED" / "attempts" / f"att4-{sha2[:12]}"
    rc_d = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-LED",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_d),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_d = capsys.readouterr().err
    assert rc_d == 2
    assert "Active G4 review already in flight" in err_d
    assert not out_d.exists()

    # Case D: bare {"candidate_sha": sha1} .review-attempt.lock with ZERO dispatch artifacts
    # must fail closed in BOTH ledgerless and ledger modes (Option 1 parity).
    bare_nolog = repo_dir / "harness" / "runs" / "T-H4B-NOLOG-BARE" / "attempts" / f"bare-{sha1[:12]}"
    bare_nolog.mkdir(parents=True, exist_ok=True)
    (bare_nolog / ".review-attempt.lock").write_text(
        json.dumps({"candidate_sha": sha1}), encoding="utf-8"
    )
    out_bare_nolog = repo_dir / "harness" / "runs" / "T-H4B-NOLOG-BARE" / "attempts" / f"att2-{sha2[:12]}"
    rc_bare_nolog = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-NOLOG-BARE",
            "--out-dir",
            str(out_bare_nolog),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_bare_nolog = capsys.readouterr().err
    assert rc_bare_nolog == 2
    assert "Active G4 review already in flight" in err_bare_nolog
    assert not out_bare_nolog.exists()

    ledger_bare_path = _setup_ledger_for_g4_test(
        repo_dir, "T-H4B-LED-BARE", state="REVIEW_FROZEN_G4", candidate_sha=sha2
    )
    bare_led = repo_dir / "harness" / "runs" / "T-H4B-LED-BARE" / "attempts" / f"bare-{sha1[:12]}"
    bare_led.mkdir(parents=True, exist_ok=True)
    (bare_led / ".review-attempt.lock").write_text(
        json.dumps({"candidate_sha": sha1}), encoding="utf-8"
    )
    out_bare_led = repo_dir / "harness" / "runs" / "T-H4B-LED-BARE" / "attempts" / f"att2-{sha2[:12]}"
    rc_bare_led = codex_room_review.main(
        [
            "--commit",
            sha2,
            "--task-id",
            "T-H4B-LED-BARE",
            "--ledger",
            str(ledger_bare_path),
            "--out-dir",
            str(out_bare_led),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
    )
    err_bare_led = capsys.readouterr().err
    assert rc_bare_led == 2
    assert "Active G4 review already in flight" in err_bare_led
    assert not out_bare_led.exists()

    # Verify dry_run=True lock does NOT falsely block when resolved.
    (orphan_b / ".review-attempt.lock").write_text(
        json.dumps({"dry_run": True, "candidate_sha": sha1}), encoding="utf-8"
    )
    assert task_runner.has_unresolved_orphan_attempt_locks([orphan_b.parent]) is False


def test_h4b_reclaim_p2_001_watchdog_terminates_on_raw_log_write_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-001/P1-002: raw_log write/flush failure fails closed as BLOCKED before auth/quota fallback."""
    import time

    script = tmp_path / "emit_and_sleep.py"
    script.write_text(
        "\n".join(
            [
                "import json, sys, time",
                "print(json.dumps({'type': 'turn.completed', 'usage': {'input_tokens': 10}}), flush=True)",
                "time.sleep(30.0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    raw_log = tmp_path / "pass1.raw.jsonl"
    stderr_log = tmp_path / "pass1.stderr.log"
    active_pid_path = tmp_path / ".active-pass-pass1.pid.json"

    class _FailingWriter:
        def __init__(self, inner: Any, *, fail_write: bool = True, fail_flush: bool = True) -> None:
            self._inner = inner
            self._fail_write = fail_write
            self._fail_flush = fail_flush

        def write(self, data: str) -> int:
            if self._fail_write:
                raise OSError("disk full")
            return self._inner.write(data)

        def flush(self) -> None:
            if self._fail_flush:
                raise OSError("disk full")
            self._inner.flush()

        def close(self) -> None:
            self._inner.close()

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    orig_path_open = Path.open
    target_paths: dict[Path, tuple[bool, bool]] = {
        raw_log.resolve(): (True, True),
    }

    def _patched_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        fh = orig_path_open(self, *args, **kwargs)
        mode = str(args[0]) if args else str(kwargs.get("mode", "r"))
        resolved = self.resolve()
        if resolved in target_paths and "w" in mode:
            fw, ff = target_paths[resolved]
            return _FailingWriter(fh, fail_write=fw, fail_flush=ff)
        return fh

    monkeypatch.setattr(Path, "open", _patched_open)

    t0 = time.monotonic()
    _rc, _stdout, stderr_lines, term_reason = codex_room_review._run_subprocess_with_watchdog(
        [sys.executable, "-u", str(script)],
        pass_name="pass1",
        timeout_sec=10.0,
        idle_timeout_sec=10.0,
        active_pid_path=active_pid_path,
        raw_log_path=raw_log,
        stderr_log_path=stderr_log,
    )
    elapsed = time.monotonic() - t0
    assert elapsed < 8.0
    assert term_reason is not None
    assert "raw_log_write_failed: disk full" in term_reason
    assert any("raw_log_write_failed: disk full" in line for line in stderr_lines)
    assert not active_pid_path.exists()

    # Fast-exit stub that writes pass1.json and exits 0 must still fail closed (return None) in _run_codex_pass.
    fast_out = tmp_path / "fast_codex_out"
    fast_out.mkdir(parents=True, exist_ok=True)
    target_paths[(fast_out / "pass1.raw.jsonl").resolve()] = (True, True)
    fast_script = tmp_path / "fast_codex_stub.py"
    fast_script.write_text(
        "\n".join(
            [
                "import json, pathlib, sys",
                "args = sys.argv[1:]",
                "out_path = pathlib.Path(args[args.index('-o') + 1])",
                "_ = sys.stdin.read()",
                "payload = {'revision_sha': '0'*40, 'lens': 'correctness_and_tests', "
                "'verdict': 'APPROVE', 'summary': 'ok', 'findings': [], "
                "'test_quality_issues': [], 'unverified_areas': []}",
                "out_path.write_text(json.dumps(payload), encoding='utf-8')",
                "print(json.dumps({'type': 'turn.completed', 'usage': {'input_tokens': 10}}), flush=True)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    res = _run_codex_pass(
        [sys.executable, "-u", str(fast_script)],
        "pass1",
        tmp_path,
        tmp_path,
        SCHEMA_PATH,
        "review prompt",
        fast_out,
        "pass1",
        None,
        5.0,
    )
    assert res is None
    _rc_meta, term_meta = codex_room_review._pop_pass_exec_meta(fast_out, "pass1")
    assert term_meta is not None
    assert "raw_log_write_failed: disk full" in term_meta

    # P1-002: End-to-end backend="auto" with qualified AGY fallback route must NOT fall back
    # when raw_log write() or flush() raises OSError alongside quota markers on stderr.
    repo_dir, sha_auto = _init_policy_repo(
        tmp_path / "repo_raw_write_auto",
        qualified_routes=["gemini-4-carbon-high"],
    )
    agy_called = tmp_path / "agy_called_raw_write.flag"
    quota_codex_script = tmp_path / "codex_quota_plus_raw.py"
    codex_prefix = _write_fake_codex_script(
        quota_codex_script,
        (
            "import json, sys\n"
            "if sys.argv[1:2] == ['app-server']: sys.exit(1)\n"
            "_ = sys.stdin.read()\n"
            "sys.stderr.write('429 Too Many Requests: usage_limit_reached\\n')\n"
            "sys.stderr.flush()\n"
            "print(json.dumps({'type': 'turn.completed', 'usage': {'input_tokens': 10}}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    agy_script = tmp_path / "agy_should_not_run.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'ERROR'}}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    for mode_label, fail_w, fail_f in [("write_err", True, False), ("flush_err", False, True)]:
        out_auto = tmp_path / f"out_raw_{mode_label}"
        target_paths[(out_auto / "pass1.raw.jsonl").resolve()] = (fail_w, fail_f)
        target_paths[(out_auto / "pass2.raw.jsonl").resolve()] = (fail_w, fail_f)
        rc_auto = codex_room_review.main(
            [
                "--commit",
                sha_auto,
                "--task-id",
                f"T-RAW-{mode_label}",
                "--out-dir",
                str(out_auto),
                "--repo-root",
                str(repo_dir),
                "--backend",
                "auto",
            ]
        )
        assert rc_auto == 2
        assert not agy_called.exists()
        consol_auto = json.loads((out_auto / "consolidated-review.json").read_text(encoding="utf-8"))
        assert consol_auto["review_gate_status"] == "BLOCKED"
        assert any("raw_log_write_failed" in e for e in consol_auto["errors"])

    # Also verify classify_agy_failure prioritizes raw_log_write_failed over AGY auth/quota markers.
    agy_fail_dir = tmp_path / "agy_raw_prio"
    agy_fail_dir.mkdir(parents=True, exist_ok=True)
    (agy_fail_dir / "pass1.stderr.log").write_text(
        'AGY_ERROR: {"error_code": 429, "status": "RESOURCE_EXHAUSTED", "short_error": "quota"}\n'
        "[codex_room_review] pass=pass1:agy terminated: raw_log_write_failed: disk full\n",
        encoding="utf-8",
    )
    (agy_fail_dir / "pass1.raw.jsonl").write_text(
        json.dumps({"event": "result", "result": {"status": "ERROR", "error_code": 401, "error": "unauthenticated"}})
        + "\n",
        encoding="utf-8",
    )
    agy_cls = codex_room_review.classify_agy_failure(
        agy_fail_dir,
        "pass1",
        returncode=1,
        termination_reason="[codex_room_review] pass=pass1:agy terminated: raw_log_write_failed: disk full\n",
    )
    assert agy_cls.category == codex_room_review.OUTCOME_SCHEMA_OR_POLICY
    assert "raw_log_write_failed" in agy_cls.reason


def test_h4b_reclaim_p1_001_raw_log_error_after_watchdog_timeout_beats_quota_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-001: raw_log write/flush failure during watchdog timeout termination still beats quota fallback."""
    import threading

    script = tmp_path / "quota_then_hang.py"
    script.write_text(
        "\n".join(
            [
                "import json, sys, time",
                "if sys.argv[1:2] == ['app-server']:",
                "    sys.exit(0)",
                "_ = sys.stdin.read() if not sys.stdin.isatty() else ''",
                "sys.stderr.write('429 Too Many Requests: usage_limit_reached\\n')",
                "sys.stderr.flush()",
                "print(json.dumps({'type': 'turn.completed', 'usage': {'input_tokens': 10}}), flush=True)",
                "time.sleep(30.0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    class _SyncBlockingFailingWriter:
        def __init__(self, inner: Any, allow_raise: threading.Event) -> None:
            self._inner = inner
            self._allow_raise = allow_raise

        def write(self, data: str) -> int:
            self._allow_raise.wait(timeout=5.0)
            raise OSError("disk full")

        def flush(self) -> None:
            self._allow_raise.wait(timeout=5.0)
            raise OSError("disk full")

        def close(self) -> None:
            self._inner.close()

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    orig_path_open = Path.open
    orig_terminate = codex_room_review.terminate_process_tree
    gate_by_raw_path: dict[Path, threading.Event] = {}

    def _patched_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        fh = orig_path_open(self, *args, **kwargs)
        mode = str(args[0]) if args else str(kwargs.get("mode", "r"))
        resolved = self.resolve()
        if resolved in gate_by_raw_path and "w" in mode:
            return _SyncBlockingFailingWriter(fh, gate_by_raw_path[resolved])
        return fh

    def _patched_terminate(proc: Any, *, job_handle: Any = None) -> None:
        orig_terminate(proc, job_handle=job_handle)
        for ev in gate_by_raw_path.values():
            ev.set()

    monkeypatch.setattr(Path, "open", _patched_open)
    monkeypatch.setattr(codex_room_review, "terminate_process_tree", _patched_terminate)

    # Direct watchdog test: idle_timeout triggers first, raw_log write raises during terminate/join.
    raw_log = tmp_path / "direct.raw.jsonl"
    stderr_log = tmp_path / "direct.stderr.log"
    gate_by_raw_path[raw_log.resolve()] = threading.Event()
    _rc, _stdout, stderr_lines, term_reason = codex_room_review._run_subprocess_with_watchdog(
        [sys.executable, "-u", str(script)],
        pass_name="pass1",
        timeout_sec=5.0,
        idle_timeout_sec=0.25,
        raw_log_path=raw_log,
        stderr_log_path=stderr_log,
    )
    assert term_reason is not None
    assert "raw_log_write_failed: disk full" in term_reason
    assert any("raw_log_write_failed: disk full" in line for line in stderr_lines)
    assert "raw_log_write_failed: disk full" in stderr_log.read_text(encoding="utf-8")

    # End-to-end backend="auto" with qualified AGY fallback route must block (rc == 2), not fall back.
    repo_dir, sha_auto = _init_policy_repo(
        tmp_path / "repo_raw_after_timeout",
        qualified_routes=["gemini-4-carbon-high"],
    )
    agy_called = tmp_path / "agy_called_after_timeout.flag"
    agy_script = tmp_path / "agy_pass_if_called.py"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            f"pathlib.Path({str(agy_called)!r}).write_text('called', encoding='utf-8')\n"
            "print(json.dumps({'event': 'result', 'result': {'status': 'ERROR'}}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(
        codex_room_review, "resolve_codex_command", lambda: [sys.executable, "-u", str(script)]
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    out_auto = tmp_path / "out_raw_after_timeout"
    gate_by_raw_path[(out_auto / "pass1.raw.jsonl").resolve()] = threading.Event()
    gate_by_raw_path[(out_auto / "pass2.raw.jsonl").resolve()] = threading.Event()
    rc_auto = codex_room_review.main(
        [
            "--commit",
            sha_auto,
            "--task-id",
            "T-RAW-TIMEOUT-PRIO",
            "--out-dir",
            str(out_auto),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "auto",
            "--idle-timeout",
            "0.25",
            "--timeout",
            "5",
        ]
    )
    assert rc_auto == 2
    assert not agy_called.exists()
    consol = json.loads((out_auto / "consolidated-review.json").read_text(encoding="utf-8"))
    assert consol["review_gate_status"] == "BLOCKED"
    assert any("raw_log_write_failed" in e for e in consol["errors"])
    assert "raw_log_write_failed: disk full" in (out_auto / "pass1.stderr.log").read_text(
        encoding="utf-8"
    )


def test_h4b_reclaim_p1_002_preflight_auto_links_crashed_orphan_stage_c(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-002: preflight auto-links crashed orphan Stage C attempt in both ledger and ledgerless modes."""
    from datetime import datetime, timedelta, timezone
    from harness.scripts import task_runner

    for mode in ("ledger", "ledgerless"):
        repo_dir, sha1 = _init_policy_repo(tmp_path / f"repo_orphan_c_{mode}", qualified_routes=[])
        calls_dir = _install_counting_codex_stub(tmp_path / f"calls_{mode}", monkeypatch, sha1)
        task_id = f"T-ORPHAN-C-{mode.upper()}"
        dead_pid = _spawn_exited_pid()
        now_dt = datetime.now(timezone.utc)
        past_iso = (now_dt - timedelta(seconds=60)).isoformat()
        future_iso = (now_dt + timedelta(hours=1)).isoformat()

        att1 = repo_dir / "harness" / "runs" / task_id / "attempts" / f"att1-{sha1[:12]}"
        att1.mkdir(parents=True, exist_ok=True)
        (att1 / ".review-attempt.lock").write_text(
            json.dumps(
                {
                    "pid": dead_pid,
                    "process_create_time": 987654321,
                    "hard_deadline_utc": future_iso,
                    "candidate_sha": sha1,
                    "task_id": task_id,
                    "dry_run": False,
                    "created_at_utc": past_iso,
                }
            ),
            encoding="utf-8",
        )
        (att1 / ".dispatch-started.json").write_text(
            json.dumps(
                {
                    "dispatched_at_utc": past_iso,
                    "candidate_sha": sha1,
                    "base_sha": "0" * 40,
                }
            ),
            encoding="utf-8",
        )
        p1_payload = _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE", findings=[])
        (att1 / "pass1.json").write_text(json.dumps(p1_payload), encoding="utf-8")
        (att1 / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "revision_sha": sha1,
                    "generated_at_utc": now_dt.isoformat(),
                    "passes_completed": 1,
                    "independent_contexts": False,
                    "pass1_verdict": "APPROVE",
                    "pass2_verdict": None,
                    "review_gate_status": "BLOCKED_INFRA",
                    "interrupted_reclaimed": True,
                    "blocking_open_count": 0,
                    "advisory_count": 0,
                    "consolidated_findings": [],
                    "test_quality_issues": [],
                    "unverified_areas": [],
                    "errors": ["Interrupted G4 attempt reclaimed (dead_pid)."],
                }
            ),
            encoding="utf-8",
        )

        ledger_path: Path | None = None
        if mode == "ledger":
            ledger_path = _setup_ledger_for_g4_test(
                repo_dir,
                task_id,
                state="REVIEW_FROZEN_G4",
                candidate_sha=sha1,
                g4_invocations_by_sha={sha1: 1},
            )

        att2 = repo_dir / "harness" / "runs" / task_id / "attempts" / f"att2-{sha1[:12]}"
        cli_args = [
            "--commit",
            sha1,
            "--task-id",
            task_id,
            "--out-dir",
            str(att2),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
        ]
        if ledger_path is not None:
            cli_args.extend(["--ledger", str(ledger_path)])
        rc = codex_room_review.main(cli_args)
        assert rc == 0
        assert _count_calls(calls_dir) == 2
        rep2 = json.loads((att2 / "consolidated-review.json").read_text(encoding="utf-8"))
        assert rep2["review_gate_status"] == "PASSED"
        assert rep2["passes_completed"] == 2
        if ledger_path is not None:
            led_after = task_runner.load_ledger(ledger_path)
            assert led_after["state"] == "READY_FOR_ACCEPTANCE"
            assert led_after["g4_invocations_by_sha"][sha1] == 2
            assert led_after["g4_rounds_total"] == 1


def test_schema_utils_min_length_validation() -> None:
    """H1: validate_instance_against_schema enforces minLength on strings and rejects invalid schema minLength."""
    from harness.scripts.schema_utils import validate_instance_against_schema

    schema = {
        "type": "object",
        "additionalProperties": False,
        "required": ["evidence"],
        "properties": {"evidence": {"type": "string", "minLength": 1}},
    }
    assert validate_instance_against_schema({"evidence": "x"}, schema) == []
    empty_errs = validate_instance_against_schema({"evidence": ""}, schema)
    assert any("minLength" in e for e in empty_errs)

    bad_schema = {"type": "string", "minLength": True}
    bad_errs = validate_instance_against_schema("abc", bad_schema)
    assert any("minLength" in e for e in bad_errs)


def test_h1_missing_reproduction_downgrades_blocking_finding_to_unsupported() -> None:
    """H1: Blocking severity without reproduction becomes UNSUPPORTED non-blocking and passes receipt."""
    from harness.scripts.receipt import evaluate_receipt

    sha = "a" * 40
    base = "b" * 40
    f_high = _sample_finding("P1-NO-REPRO", "high", "Unverified race condition", reproduction=None)
    report = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_high]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
    )
    assert report["review_gate_status"] == "PASSED"
    assert report["blocking_open_count"] == 0
    assert report["unsupported_count"] == 1
    assert report["advisory_count"] == 1
    finding = report["consolidated_findings"][0]
    assert finding["status"] == "UNSUPPORTED"
    assert finding["blocking"] is False
    assert finding["reproduction_result"]["verified"] is False
    md = codex_room_review.render_consolidated_markdown(report)
    assert "UNSUPPORTED" in md
    assert "Unsupported (Non-Blocking) Findings" in md

    rec = evaluate_receipt(
        task_id="H1-UNSUPPORTED-REC",
        phase=0,
        base_sha=base,
        candidate_sha=sha,
        verifier_data={
            "status": "VERIFIED",
            "phase": 0,
            "git_sha": sha,
            "worktree_dirty": False,
            "steps": [
                {"name": "arch_check", "command": ["python", "arch_check.py"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_ruff", "command": ["ruff", "check", "harness"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_pytest", "command": ["pytest", "harness/tests"], "status": "PASSED", "exit_code": 0},
            ],
        },
        review_data=report,
    )
    assert rec["conclusion"] == "VERIFIED"


def test_h1_passing_pytest_reproduction_downgrades_to_unsupported(tmp_path: Path) -> None:
    """H1: Blocking finding whose pytest reproduction exits 0 in frozen tree becomes UNSUPPORTED."""
    sha = "d" * 40
    frozen = tmp_path / "frozen_pass"
    (frozen / "tests").mkdir(parents=True)
    (frozen / "tests" / "test_ok.py").write_text("def test_ok() -> None:\n    assert 1 + 1 == 2\n", encoding="utf-8")

    f_high = _sample_finding(
        "P1-PASS",
        "high",
        "Claimed assertion failure",
        reproduction={
            "kind": "pytest",
            "command": "pytest tests/test_ok.py -q",
            "expected_failure_pattern": "AssertionError",
        },
    )
    report = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_high]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report["review_gate_status"] == "PASSED"
    assert report["blocking_open_count"] == 0
    assert report["unsupported_count"] == 1
    item = report["consolidated_findings"][0]
    assert item["status"] == "UNSUPPORTED"
    assert item["blocking"] is False
    assert item["reproduction_result"]["verified"] is False
    assert item["reproduction_result"]["exit_code"] == 0


def test_h1_failing_pytest_reproduction_stays_open_blocks_receipt_and_consolidate_only(
    tmp_path: Path,
) -> None:
    """H1: Real failing pytest reproduction stays OPEN/blocking and fails receipt; mismatch downgrades."""
    from harness.scripts.receipt import evaluate_receipt

    repo_dir, sha = _init_mini_git_repo(tmp_path / "repo_h1_fail")
    (repo_dir / "tests").mkdir()
    (repo_dir / "tests" / "test_bug.py").write_text(
        "def test_bug_repro() -> None:\n"
        "    assert 1 == 2, 'csrf_bypass_detected'\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add repro test"], check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    f_real = _sample_finding(
        "P1-REAL",
        "high",
        "Real CSRF bypass",
        reproduction={
            "kind": "pytest",
            "command": "pytest tests/test_bug.py -q",
            "expected_failure_pattern": "csrf_bypass_detected",
        },
    )
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(cand_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_real])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(cand_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    out_dir = tmp_path / "consolidate_out"
    rc = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc == 1
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["blocking_open_count"] == 1
    assert report["unsupported_count"] == 0
    item = report["consolidated_findings"][0]
    assert item["status"] == "OPEN"
    assert item["blocking"] is True
    assert item["reproduction_result"]["verified"] is True
    assert item["reproduction_result"]["exit_code"] == 1
    assert item["reproduction_result"]["output_sha256"]

    rec = evaluate_receipt(
        task_id="H1-REAL-BLOCK",
        phase=0,
        base_sha=sha,
        candidate_sha=cand_sha,
        verifier_data={
            "status": "VERIFIED",
            "phase": 0,
            "git_sha": cand_sha,
            "worktree_dirty": False,
            "steps": [
                {"name": "arch_check", "command": ["python", "arch_check.py"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_ruff", "command": ["ruff", "check", "harness"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_pytest", "command": ["pytest", "harness/tests"], "status": "PASSED", "exit_code": 0},
            ],
        },
        review_data=report,
    )
    # T25: --consolidate-only marks qualified=false so receipt.py blocks it;
    # a qualified report with the same blocking finding fails receipt with FAILED.
    assert report["qualified"] is False
    assert rec["conclusion"] == "BLOCKED"
    qualified_report = dict(report, qualified=True)
    rec_qual = evaluate_receipt(
        task_id="H1-REAL-BLOCK-QUAL",
        phase=0,
        base_sha=sha,
        candidate_sha=cand_sha,
        verifier_data={
            "status": "VERIFIED",
            "phase": 0,
            "git_sha": cand_sha,
            "worktree_dirty": False,
            "steps": [
                {"name": "arch_check", "command": ["python", "arch_check.py"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_ruff", "command": ["ruff", "check", "harness"], "status": "PASSED", "exit_code": 0},
                {"name": "harness_pytest", "command": ["pytest", "harness/tests"], "status": "PASSED", "exit_code": 0},
            ],
        },
        review_data=qualified_report,
    )
    assert rec_qual["conclusion"] == "FAILED"

    # Pattern mismatch downgrades even when pytest fails.
    f_mismatch = _sample_finding(
        "P1-MISMATCH",
        "high",
        "Mismatched pattern",
        reproduction={
            "kind": "pytest",
            "command": "pytest tests/test_bug.py -q",
            "expected_failure_pattern": "DIFFERENT_TOKEN_NEVER_PRINTED",
        },
    )
    res_mis = consolidate_reviews(
        _sample_pass(cand_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_mismatch]),
        _sample_pass(cand_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=cand_sha,
        frozen_tree=repo_dir,
        verify_reproduction=True,
    )
    assert res_mis["review_gate_status"] == "PASSED"
    assert res_mis["unsupported_count"] == 1
    assert res_mis["consolidated_findings"][0]["status"] == "UNSUPPORTED"


def test_h1_pytest_import_error_exit5_and_shell_injection_downgrade_to_unsupported(
    tmp_path: Path,
) -> None:
    """H1: ImportError, pytest exit 5, and shell/response-file injection are rejected safely as UNSUPPORTED."""
    sha = "e" * 40
    frozen = tmp_path / "frozen_bad_repro"
    (frozen / "tests").mkdir(parents=True)
    (frozen / "tests" / "test_import_err.py").write_text(
        "import nonexistent_pkg_xyz_123\n\ndef test_never() -> None:\n    assert False\n",
        encoding="utf-8",
    )
    (frozen / "tests" / "test_ok.py").write_text(
        "def test_ok() -> None:\n    assert True\n",
        encoding="utf-8",
    )
    sentinel = tmp_path / "pwned.txt"
    findings = [
        _sample_finding(
            "P1-IMP",
            "high",
            "Import error non-repro",
            line=1,
            reproduction={
                "kind": "pytest",
                "command": "pytest tests/test_import_err.py -q",
                "expected_failure_pattern": "",
            },
        ),
        _sample_finding(
            "P1-EX5",
            "high",
            "Exit 5 zero collected",
            line=2,
            reproduction={
                "kind": "pytest",
                "command": "pytest tests/test_ok.py -k nonexistent_selector -q",
                "expected_failure_pattern": "",
            },
        ),
        _sample_finding(
            "P1-INJ",
            "critical",
            "Shell injection attempt",
            line=3,
            reproduction={
                "kind": "pytest",
                "command": f"pytest tests/test_ok.py; python -c \"open({str(sentinel)!r}, 'w').write('x')\"",
                "expected_failure_pattern": "",
            },
        ),
        _sample_finding(
            "P1-AT",
            "medium",
            "Response file attempt",
            line=4,
            reproduction={
                "kind": "pytest",
                "command": "pytest @evil.rsp",
                "expected_failure_pattern": "",
            },
        ),
    ]
    report = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", findings),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report["review_gate_status"] == "PASSED"
    assert report["blocking_open_count"] == 0
    assert report["unsupported_count"] == 4
    assert all(f["status"] == "UNSUPPORTED" and f["blocking"] is False for f in report["consolidated_findings"])
    assert not sentinel.exists()


def test_h1_static_assert_grep_and_arch_check_positive_and_negative(tmp_path: Path) -> None:
    """H1: static_assert grep and arch_check verify real violations and reject misses/traversal/clean trees."""
    sha = "f" * 40
    frozen = tmp_path / "frozen_static"
    (frozen / "backend" / "app").mkdir(parents=True)
    (frozen / "backend" / "app" / "orders.py").write_text(
        "def submit():\n    url = '/api/Order/place'\n    return url\n",
        encoding="utf-8",
    )
    (frozen / "harness" / "scripts").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "harness" / "scripts" / "arch_check.py",
        frozen / "harness" / "scripts" / "arch_check.py",
    )
    outside = tmp_path / "outside.txt"
    outside.write_text("SECRET_OUTSIDE\n", encoding="utf-8")

    # Positive grep + positive arch_check -> OPEN/blocking
    f_grep_ok = _sample_finding(
        "P2-GREP-OK",
        "critical",
        "Forbidden order endpoint",
        line=2,
        reproduction={
            "kind": "static_assert",
            "command": r"grep:backend/app/orders.py:/api/Order/place",
            "expected_failure_pattern": "/api/Order/place",
        },
    )
    f_arch_ok = _sample_finding(
        "P2-ARCH-OK",
        "high",
        "SEC-001 violation in frozen tree",
        line=3,
        reproduction={
            "kind": "static_assert",
            "command": "arch_check",
            "expected_failure_pattern": "SEC-001",
        },
    )
    # Negative controls: miss, path traversal, disallowed static_assert cmd -> UNSUPPORTED
    f_grep_miss = _sample_finding(
        "P2-GREP-MISS",
        "high",
        "Non-matching grep",
        line=4,
        reproduction={
            "kind": "static_assert",
            "command": "grep:backend/app/orders.py:NOT_IN_FILE",
            "expected_failure_pattern": "",
        },
    )
    f_grep_trav = _sample_finding(
        "P2-GREP-TRAV",
        "high",
        "Path traversal grep",
        line=5,
        reproduction={
            "kind": "static_assert",
            "command": "grep:../outside.txt:SECRET_OUTSIDE",
            "expected_failure_pattern": "SECRET_OUTSIDE",
        },
    )
    f_bad_cmd = _sample_finding(
        "P2-BAD-CMD",
        "medium",
        "Arbitrary shell command in static_assert",
        line=6,
        reproduction={
            "kind": "static_assert",
            "command": "cat backend/app/orders.py",
            "expected_failure_pattern": "",
        },
    )
    res = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(
            sha,
            "security_and_invariants",
            "CHANGES_REQUESTED",
            [f_grep_ok, f_arch_ok, f_grep_miss, f_grep_trav, f_bad_cmd],
        ),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert res["review_gate_status"] == "CHANGES_REQUESTED"
    assert res["blocking_open_count"] == 2
    assert res["unsupported_count"] == 3
    by_id = {f["id"]: f for f in res["consolidated_findings"]}
    assert by_id["P2-GREP-OK"]["status"] == "OPEN" and by_id["P2-GREP-OK"]["blocking"] is True
    assert by_id["P2-ARCH-OK"]["status"] == "OPEN" and by_id["P2-ARCH-OK"]["blocking"] is True
    assert by_id["P2-GREP-MISS"]["status"] == "UNSUPPORTED"
    assert by_id["P2-GREP-TRAV"]["status"] == "UNSUPPORTED"
    assert by_id["P2-BAD-CMD"]["status"] == "UNSUPPORTED"

    # Negative arch_check on a clean frozen tree -> UNSUPPORTED (exit 0)
    clean_frozen = tmp_path / "frozen_clean"
    (clean_frozen / "harness" / "scripts").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "harness" / "scripts" / "arch_check.py",
        clean_frozen / "harness" / "scripts" / "arch_check.py",
    )
    res_clean = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [f_arch_ok]),
        expected_sha=sha,
        frozen_tree=clean_frozen,
        verify_reproduction=True,
    )
    assert res_clean["review_gate_status"] == "PASSED"
    assert res_clean["blocking_open_count"] == 0
    assert res_clean["unsupported_count"] == 1
    assert res_clean["consolidated_findings"][0]["reproduction_result"]["exit_code"] == 0


def test_h1_empty_whitespace_evidence_and_malformed_reproduction_block_nc4() -> None:
    """H1 / NC-4: Empty/whitespace evidence and malformed reproduction objects must BLOCK consolidation."""
    sha = "a" * 40
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    for bad_ev in ("", "   \t\n "):
        f_bad_ev = _sample_finding("P1-EV", "low", "Empty evidence")
        f_bad_ev["evidence"] = bad_ev
        res_ev = consolidate_reviews(
            _sample_pass(sha, "correctness_and_tests", "APPROVE", [f_bad_ev]),
            _sample_pass(sha, "security_and_invariants", "APPROVE", []),
            expected_sha=sha,
        )
        assert res_ev["review_gate_status"] == "BLOCKED"
        assert any("evidence" in e.lower() for e in res_ev["errors"])
        assert codex_room_review._validate_pass_payload(
            _sample_pass(sha, "correctness_and_tests", "APPROVE", [f_bad_ev]),
            schema,
            expected_sha=sha,
            expected_lens="correctness_and_tests",
        )

    malformed_repros = [
        {"kind": "pytest", "command": "pytest -q", "expected_failure_pattern": "", "extra": 1},
        {"kind": "bash", "command": "echo hi", "expected_failure_pattern": ""},
        {"kind": "pytest", "command": "", "expected_failure_pattern": ""},
        {"kind": "static_assert", "command": "   ", "expected_failure_pattern": ""},
    ]
    for idx, bad_repro in enumerate(malformed_repros):
        f_bad_r = _sample_finding(f"P1-BR-{idx}", "high", "Bad repro", reproduction=bad_repro)
        res_r = consolidate_reviews(
            _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_bad_r]),
            _sample_pass(sha, "security_and_invariants", "APPROVE", []),
            expected_sha=sha,
        )
        assert res_r["review_gate_status"] == "BLOCKED"
        assert res_r["errors"]


def test_h1_v2_dedup_tries_all_reproduction_candidates_and_strips_internal_key(tmp_path: Path) -> None:
    """H1-v2: Dedup preserves all reproduction candidates and adopts the first verified reproduction."""
    sha = "a" * 40
    frozen = tmp_path / "frozen_dup_repro"
    (frozen / "tests").mkdir(parents=True)
    (frozen / "tests" / "test_dup_repro.py").write_text(
        "def test_ok() -> None:\n"
        "    assert True\n\n"
        "def test_real_bug() -> None:\n"
        "    assert False, 'real_token_detected'\n",
        encoding="utf-8",
    )

    bad_repro = {
        "kind": "pytest",
        "command": "pytest tests/test_dup_repro.py -k test_ok -q",
        "expected_failure_pattern": "real_token_detected",
    }
    good_repro = {
        "kind": "pytest",
        "command": "pytest tests/test_dup_repro.py -k test_real_bug -q",
        "expected_failure_pattern": "real_token_detected",
    }
    f_p1 = _sample_finding("P1-DUP", "high", "Missing auth check", line=10, reproduction=bad_repro)
    f_p2 = _sample_finding("P2-DUP", "high", "  missing auth check ", line=10, reproduction=good_repro)

    report = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_p1]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [f_p2]),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["blocking_open_count"] == 1
    assert report["unsupported_count"] == 0
    item = report["consolidated_findings"][0]
    assert item["status"] == "OPEN"
    assert item["blocking"] is True
    assert item["detected_by"] == ["pass1", "pass2"]
    assert item["reproduction"] == good_repro
    assert item["reproduction_result"]["verified"] is True
    assert "_repro_candidates" not in item

    # When every candidate fails verification, finding downgrades cleanly and strips internal key.
    other_bad_repro = {
        "kind": "pytest",
        "command": "pytest tests/test_dup_repro.py -k nonexistent -q",
        "expected_failure_pattern": "real_token_detected",
    }
    f_p1_fail = _sample_finding("P1-FAIL", "high", "No repro works", line=11, reproduction=bad_repro)
    f_p2_fail = _sample_finding("P2-FAIL", "high", "no repro works", line=11, reproduction=other_bad_repro)
    report_fail = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_p1_fail]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [f_p2_fail]),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report_fail["review_gate_status"] == "PASSED"
    assert report_fail["blocking_open_count"] == 0
    assert report_fail["unsupported_count"] == 1
    item_fail = report_fail["consolidated_findings"][0]
    assert item_fail["status"] == "UNSUPPORTED"
    assert item_fail["blocking"] is False
    assert item_fail["reproduction_result"]["verified"] is False
    assert "_repro_candidates" not in item_fail


def test_h1_v2_consolidate_only_frozen_tree_validation_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H1-v2: --consolidate-only --frozen-tree must verify directory & SHA-256 before consolidating."""
    from harness.scripts.schema_utils import materialize_frozen_tree

    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_frozen_val")
    (repo_dir / "tests").mkdir()
    (repo_dir / "tests" / "test_fail.py").write_text(
        "def test_fail() -> None:\n    assert False, 'real_failure'\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add test"], check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    finding = _sample_finding(
        "P1-FT",
        "high",
        "Failing test",
        reproduction={
            "kind": "pytest",
            "command": "pytest tests/test_fail.py -q",
            "expected_failure_pattern": "real_failure",
        },
    )
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(cand_sha, "correctness_and_tests", "CHANGES_REQUESTED", [finding])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(cand_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    repro_calls: list[Any] = []
    orig_verify = codex_room_review._verify_finding_reproduction

    def _spy_verify(*args: Any, **kwargs: Any) -> dict[str, Any]:
        repro_calls.append((args, kwargs))
        return orig_verify(*args, **kwargs)

    monkeypatch.setattr(codex_room_review, "_verify_finding_reproduction", _spy_verify)

    # 1. Missing --frozen-tree directory -> exit 2 (BLOCKED), no reproduction executed.
    out_missing = tmp_path / "out_missing"
    rc_missing = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_missing),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--frozen-tree",
            str(tmp_path / "nonexistent_frozen"),
        ]
    )
    assert rc_missing == 2
    rep_missing = json.loads((out_missing / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_missing["review_gate_status"] == "BLOCKED"
    assert rep_missing["errors"]
    assert repro_calls == []

    # 2. Tampered --frozen-tree hash mismatch -> exit 2 (BLOCKED), no reproduction executed.
    tampered_dir = tmp_path / "tampered_frozen"
    materialize_frozen_tree(repo_dir, cand_sha, tampered_dir)
    extra = tampered_dir / "tamper.txt"
    extra.write_text("tampered\n", encoding="utf-8")

    out_tampered = tmp_path / "out_tampered"
    rc_tampered = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_tampered),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--frozen-tree",
            str(tampered_dir),
        ]
    )
    assert rc_tampered == 2
    rep_tampered = json.loads((out_tampered / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_tampered["review_gate_status"] == "BLOCKED"
    assert any("mismatch" in e.lower() for e in rep_tampered["errors"])
    assert repro_calls == []

    # 3. Symlink / Windows junction --frozen-tree -> exit 2 (BLOCKED), no reproduction executed.
    valid_dir = tmp_path / "valid_frozen"
    materialize_frozen_tree(repo_dir, cand_sha, valid_dir)
    link_dir = tmp_path / "linked_frozen"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(valid_dir.resolve()), str(link_dir))
    else:
        os.symlink(str(valid_dir.resolve()), str(link_dir), target_is_directory=True)
    try:
        out_link = tmp_path / "out_link"
        rc_link = codex_room_review.main(
            [
                "--commit",
                cand_sha,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_link),
                "--consolidate-only",
                str(p1_path),
                str(p2_path),
                "--frozen-tree",
                str(link_dir),
            ]
        )
        assert rc_link == 2
        rep_link = json.loads((out_link / "consolidated-review.json").read_text(encoding="utf-8"))
        assert rep_link["review_gate_status"] == "BLOCKED"
        assert repro_calls == []
    finally:
        codex_room_review.cleanup_readonly_tree(link_dir)

    # 4. Valid verified --frozen-tree -> runs consolidation and verification normally.
    out_valid = tmp_path / "out_valid"
    rc_valid = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_valid),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--frozen-tree",
            str(valid_dir),
            "--fail-on-blocking",
        ]
    )
    assert rc_valid == 1
    rep_valid = json.loads((out_valid / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_valid["review_gate_status"] == "CHANGES_REQUESTED"
    assert rep_valid["blocking_open_count"] == 1
    assert len(repro_calls) == 1


def test_h1_v2_vitest_reproduction_and_junction_cleanup_on_failure_and_exception(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H1-v2: vitest reproduction attaches node_modules junction and always detaches without mutating target."""
    from harness.scripts import red_proof_verifier
    from harness.scripts.schema_utils import is_reparse_or_symlink

    repo_root = tmp_path / "repo"
    vitest_dir = repo_root / "frontend" / "node_modules" / "vitest"
    vitest_dir.mkdir(parents=True)
    (vitest_dir / "vitest.mjs").write_text("// stub vitest entry\n", encoding="utf-8")
    sentinel = vitest_dir / "sentinel.txt"
    sentinel.write_text("keep-intact", encoding="utf-8")

    frozen_tree = tmp_path / "frozen"
    (frozen_tree / "frontend" / "src").mkdir(parents=True)
    link_path = frozen_tree / "frontend" / "node_modules"

    monkeypatch.setattr(shutil, "which", lambda name: sys.executable if "node" in name else None)
    sha = "b" * 40
    vitest_repro = {
        "kind": "vitest",
        "command": "pnpm --dir frontend test src/chart.test.ts",
        "expected_failure_pattern": "vitest_repro_boom",
    }

    # 1. Valid failing vitest output -> OPEN/blocking, junction attached during run and detached after.
    saw_link: list[bool] = []

    def _fake_vitest_fail(*_args: Any, **_kwargs: Any) -> tuple[int, str, str, bool, str | None]:
        saw_link.append(is_reparse_or_symlink(link_path) and link_path.exists())
        return 1, "Tests  1 failed (1)\nAssertionError: vitest_repro_boom", "", False, None

    monkeypatch.setattr(red_proof_verifier, "_run_managed_test", _fake_vitest_fail)
    f_vitest = _sample_finding("P1-VIT", "high", "Frontend state bug", reproduction=vitest_repro)
    res_ok = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_vitest]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
        frozen_tree=frozen_tree,
        repo_root=repo_root,
        verify_reproduction=True,
    )
    assert saw_link == [True]
    assert res_ok["review_gate_status"] == "CHANGES_REQUESTED"
    assert res_ok["blocking_open_count"] == 1
    assert res_ok["consolidated_findings"][0]["reproduction_result"]["verified"] is True
    assert not link_path.exists()
    assert not is_reparse_or_symlink(link_path)
    assert sentinel.read_text(encoding="utf-8") == "keep-intact"

    # 2. Vitest reports no tests executed -> UNSUPPORTED, junction detached, sentinel intact.
    def _fake_vitest_no_tests(*_args: Any, **_kwargs: Any) -> tuple[int, str, str, bool, str | None]:
        saw_link.append(is_reparse_or_symlink(link_path) and link_path.exists())
        return 1, "Test Files  0 passed\nTests  no tests", "", False, None

    monkeypatch.setattr(red_proof_verifier, "_run_managed_test", _fake_vitest_no_tests)
    res_no_tests = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_vitest]),
        _sample_pass(sha, "security_and_invariants", "APPROVE", []),
        expected_sha=sha,
        frozen_tree=frozen_tree,
        repo_root=repo_root,
        verify_reproduction=True,
    )
    assert saw_link == [True, True]
    assert res_no_tests["review_gate_status"] == "PASSED"
    assert res_no_tests["unsupported_count"] == 1
    assert not link_path.exists()
    assert not is_reparse_or_symlink(link_path)
    assert sentinel.read_text(encoding="utf-8") == "keep-intact"

    # 3. Runner raises exception mid-flight -> finally block still detaches junction safely.
    def _fake_vitest_crash(*_args: Any, **_kwargs: Any) -> tuple[int, str, str, bool, str | None]:
        saw_link.append(is_reparse_or_symlink(link_path) and link_path.exists())
        raise RuntimeError("simulated runner crash")

    monkeypatch.setattr(red_proof_verifier, "_run_managed_test", _fake_vitest_crash)
    with pytest.raises(RuntimeError, match="simulated runner crash"):
        codex_room_review._verify_test_reproduction(
            "vitest",
            vitest_repro["command"],
            vitest_repro["expected_failure_pattern"],
            frozen_tree=frozen_tree,
            repo_root=repo_root,
            timeout_sec=5.0,
        )
    assert saw_link == [True, True, True]
    assert not link_path.exists()
    assert not is_reparse_or_symlink(link_path)
    assert sentinel.read_text(encoding="utf-8") == "keep-intact"


def test_h1_v2_grep_redos_times_out_promptly_in_isolated_subprocess(tmp_path: Path) -> None:
    """H1-v2: Catastrophic backtracking in grep static_assert times out promptly in child process."""
    import time

    frozen = tmp_path / "frozen_redos"
    (frozen / "backend" / "app").mkdir(parents=True)
    (frozen / "backend" / "app" / "target.py").write_text("a" * 30 + "!\n", encoding="utf-8")

    started = time.monotonic()
    res = codex_room_review._verify_finding_reproduction(
        {
            "kind": "static_assert",
            "command": "grep:backend/app/target.py:(a+)+b",
            "expected_failure_pattern": "",
        },
        frozen_tree=frozen,
        repo_root=None,
        timeout_sec=0.5,
    )
    elapsed = time.monotonic() - started
    assert res["verified"] is False
    assert elapsed < 5.0
    assert "timed out" in res["reason"].lower()
    assert res.get("error") == "grep reproduction timed out"

    # Invalid regex also fails cleanly without hanging.
    res_bad_re = codex_room_review._verify_finding_reproduction(
        {
            "kind": "static_assert",
            "command": "grep:backend/app/target.py:([unclosed",
            "expected_failure_pattern": "",
        },
        frozen_tree=frozen,
        repo_root=None,
        timeout_sec=1.0,
    )
    assert res_bad_re["verified"] is False
    assert "invalid regex" in res_bad_re["reason"].lower()

    # Empty pattern in grep: fails cleanly without crashing.
    res_empty_re = codex_room_review._verify_finding_reproduction(
        {
            "kind": "static_assert",
            "command": "grep:backend/app/target.py:",
            "expected_failure_pattern": "",
        },
        frozen_tree=frozen,
        repo_root=None,
        timeout_sec=1.0,
    )
    assert res_empty_re["verified"] is False


def test_h1_v2_grep_deeply_nested_parens_returns_unverified_without_recursion_error(
    tmp_path: Path,
) -> None:
    """P2-H1-003: Deeply nested regex compiles inside isolated worker and catches RecursionError cleanly."""
    frozen = tmp_path / "frozen_deep_regex"
    (frozen / "backend" / "app").mkdir(parents=True)
    (frozen / "backend" / "app" / "target.py").write_text("a\n", encoding="utf-8")

    deep_pattern = ("(" * 700) + "a" + (")" * 700)
    res = codex_room_review._verify_finding_reproduction(
        {
            "kind": "static_assert",
            "command": f"grep:backend/app/target.py:{deep_pattern}",
            "expected_failure_pattern": "",
        },
        frozen_tree=frozen,
        repo_root=None,
        timeout_sec=5.0,
    )
    assert res["verified"] is False
    assert res["exit_code"] == 2
    assert "invalid regex" in res["reason"].lower()


def test_h1_v2_consolidate_only_fails_closed_if_frozen_tree_mutated_during_repro(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-H1-002 / P2-H1-001: --consolidate-only re-verifies frozen_tree hash after reproduction and BLOCKS on mutation."""
    from harness.scripts.schema_utils import materialize_frozen_tree

    repo_dir = tmp_path / "repo"
    (repo_dir / "tests").mkdir(parents=True)
    subprocess.run(["git", "init", str(repo_dir)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
    (repo_dir / "tests" / "test_pass.py").write_text(
        "def test_ok():\n    assert True\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
    cand_sha = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    finding = _sample_finding(
        "P1-MUT",
        "high",
        "Mutating test",
        reproduction={
            "kind": "pytest",
            "command": "pytest tests/test_pass.py -q",
            "expected_failure_pattern": "boom",
        },
    )
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(cand_sha, "correctness_and_tests", "CHANGES_REQUESTED", [finding])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(cand_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    def _mutating_verify(*_args: Any, **kwargs: Any) -> dict[str, Any]:
        ft = kwargs.get("frozen_tree")
        assert isinstance(ft, Path)
        (ft / "mutated_during_repro.txt").write_text("dirty\n", encoding="utf-8")
        return {
            "verified": False,
            "kind": "pytest",
            "command": "pytest tests/test_pass.py -q",
            "exit_code": 0,
            "reason": "passed",
            "output_sha256": None,
        }

    monkeypatch.setattr(codex_room_review, "_verify_finding_reproduction", _mutating_verify)

    # 1. Explicit --frozen-tree mutated during reproduction -> BLOCKED (exit 2), no stale PASSED/hash written.
    valid_dir = tmp_path / "valid_frozen"
    materialize_frozen_tree(repo_dir, cand_sha, valid_dir)
    out_explicit = tmp_path / "out_explicit"
    rc_explicit = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_explicit),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--frozen-tree",
            str(valid_dir),
        ]
    )
    assert rc_explicit == 2
    rep_explicit = json.loads((out_explicit / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_explicit["review_gate_status"] == "BLOCKED"
    assert "frozen_tree_sha256" not in rep_explicit
    assert any("mismatch" in e.lower() or "read-only" in e.lower() for e in rep_explicit["errors"])

    # 2. Default materialized snapshot mutated during reproduction -> also BLOCKED (exit 2).
    out_default = tmp_path / "out_default"
    rc_default = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_default),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
        ]
    )
    assert rc_default == 2
    rep_default = json.loads((out_default / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_default["review_gate_status"] == "BLOCKED"
    assert "frozen_tree_sha256" not in rep_default
    assert any("mismatch" in e.lower() or "read-only" in e.lower() for e in rep_default["errors"])


def _git_commit_file(repo_dir: Path, rel_path: str, content: str, message: str) -> str:
    target = repo_dir / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", message], check=True, capture_output=True)
    return subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _h2_failing_repro(rel_test_path: str = "tests/test_repro.py", pat: str = "h2_repro_fail") -> dict[str, Any]:
    return {
        "kind": "pytest",
        "command": f"pytest {rel_test_path} -q",
        "expected_failure_pattern": pat,
    }


def test_h2_round1_does_not_defer_verified_out_of_diff_finding(tmp_path: Path) -> None:
    """H2: Round 1 (including post-REPLAN_APPLIED Round 1) keeps all verified blocking findings OPEN."""
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_r1")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    _git_commit_file(
        repo_dir,
        "backend/app/untouched.py",
        "\n".join(f"line_{i} = {i}" for i in range(1, 25)) + "\n",
        "add untouched",
    )
    r1_sha = _git_commit_file(
        repo_dir,
        "backend/app/changed.py",
        "def ok() -> int:\n    return 1\n",
        "round 1 candidate",
    )

    finding = _sample_finding(
        "P1-R1",
        "high",
        "Out-of-diff finding in Round 1",
        file="backend/app/untouched.py",
        line=10,
        reproduction=_h2_failing_repro(),
    )
    replan_round1_ledger = {
        "packet_version": 2,
        "g4_rounds_in_packet": 0,
        "events": [
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": base_sha}},
            {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
        ],
    }
    report = consolidate_reviews(
        _sample_pass(r1_sha, "correctness_and_tests", "CHANGES_REQUESTED", [finding]),
        _sample_pass(r1_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r1_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=replan_round1_ledger,
        out_dir=tmp_path / "runs" / "T-R1" / "attempts" / "att-1",
    )
    assert report["scope_freeze_applied"] is False
    assert report["scope_freeze_base_sha"] is None
    assert report["deferred_backlog_count"] == 0
    assert report["backlog_path"] is None
    assert report["blocking_open_count"] == 1
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["consolidated_findings"][0]["status"] == "OPEN"
    assert report["consolidated_findings"][0]["blocking"] is True
    assert not (tmp_path / "runs" / "T-R1" / "backlog-findings.json").exists()


def test_h2_round2_admits_in_diff_and_pure_deletion_hunk_findings(tmp_path: Path) -> None:
    """H2: Round 2 admits findings overlapping changed hunks including pure-deletion sites."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_indiff")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    (repo_dir / "backend" / "app").mkdir(parents=True, exist_ok=True)
    (repo_dir / "backend" / "app" / "mod.py").write_text(
        "\n".join(f"x_{i} = {i}" for i in range(1, 21)) + "\n",
        encoding="utf-8",
    )
    r1_sha = _git_commit_file(
        repo_dir,
        "backend/app/del_target.py",
        "\n".join(f"d_{i} = {i}" for i in range(1, 11)) + "\n",
        "round 1",
    )

    mod_lines = (repo_dir / "backend" / "app" / "mod.py").read_text(encoding="utf-8").splitlines()
    mod_lines[14] = "x_15 = 999"
    (repo_dir / "backend" / "app" / "mod.py").write_text("\n".join(mod_lines) + "\n", encoding="utf-8")
    del_lines = (repo_dir / "backend" / "app" / "del_target.py").read_text(encoding="utf-8").splitlines()
    # Pure deletion of lines 4..6
    r2_sha = _git_commit_file(
        repo_dir,
        "backend/app/del_target.py",
        "\n".join([*del_lines[:3], *del_lines[6:]]) + "\n",
        "round 2 fix + pure deletion",
    )

    f_mod = _sample_finding(
        "P1-MOD",
        "high",
        "Regression in modified line",
        file="backend/app/mod.py",
        line=15,
        reproduction=_h2_failing_repro(),
    )
    f_del = _sample_finding(
        "P2-DEL",
        "medium",
        "Missing cleanup at deleted lines",
        file="backend/app/del_target.py",
        line=3,
        reproduction=_h2_failing_repro(),
    )
    f_del["line_end"] = 4

    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_mod]),
        _sample_pass(r2_sha, "security_and_invariants", "CHANGES_REQUESTED", [f_del]),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
    )
    assert report["scope_freeze_applied"] is True
    assert report["scope_freeze_base_sha"] == r1_sha
    assert report["blocking_open_count"] == 2
    assert report["deferred_backlog_count"] == 0
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert all(f["status"] == "OPEN" and f["blocking"] is True for f in report["consolidated_findings"])


def test_h2_round2_admits_regression_matching_prior_round_even_when_untouched(tmp_path: Path) -> None:
    """H2: Findings matching Round 1 in the same packet_version stay OPEN even if untouched in Round 2."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_reg")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(
        repo_dir,
        "backend/app/legacy.py",
        "\n".join(f"val_{i} = {i}" for i in range(1, 20)) + "\n",
        "round 1",
    )
    r2_sha = _git_commit_file(
        repo_dir,
        "backend/app/other.py",
        "other = 1\n",
        "round 2 only touches other.py",
    )

    runs_dir = tmp_path / "harness" / "runs" / "T-REG"
    r1_att = runs_dir / "attempts" / f"att1-{r1_sha[:12]}"
    r1_att.mkdir(parents=True)
    r1_finding = _sample_finding(
        "P1-OLD-1",
        "high",
        "Unfixed auth bypass",
        file="backend/app/legacy.py",
        line=10,
        reproduction=_h2_failing_repro(),
    )
    r1_report = {
        "revision_sha": r1_sha,
        "passes_completed": 2,
        "independent_contexts": True,
        "review_gate_status": "CHANGES_REQUESTED",
        "consolidated_findings": [{**r1_finding, "status": "OPEN", "blocking": True}],
    }
    (r1_att / "consolidated-review.json").write_text(json.dumps(r1_report), encoding="utf-8")

    # Round 2 raises same issue with shifted line (+2) and new ID on untouched legacy.py.
    r2_finding = _sample_finding(
        "P1-R2-NEWID",
        "high",
        "Unfixed auth bypass",
        file="backend/app/legacy.py",
        line=12,
        reproduction=_h2_failing_repro(),
    )
    ledger_r2 = {
        "packet_version": 1,
        "g4_rounds_in_packet": 1,
        "events": [{"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}}],
    }
    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [r2_finding]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_r2,
        attempt_roots=[runs_dir / "attempts"],
    )
    assert report["scope_freeze_applied"] is True
    assert report["scope_freeze_base_sha"] == r1_sha
    assert report["blocking_open_count"] == 1
    assert report["deferred_backlog_count"] == 0
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["consolidated_findings"][0]["status"] == "OPEN"


def test_h2_round2_never_defers_critical_sec001_or_sec002_findings(tmp_path: Path) -> None:
    """H2: Critical SEC-001 (Prop Firm) and SEC-002 (Zero-Secret) findings stay OPEN outside diff."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_sec")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/base.py", "ok = True\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fix.py", "fixed = True\n", "r2")

    f_sec1 = _sample_finding(
        "P2-SEC1",
        "critical",
        "SEC-001 order placement via /api/Order/place",
        file="backend/app/topstep_client.py",
        line=5,
        reproduction=_h2_failing_repro(),
    )
    f_sec1["plan_ref"] = "SEC-001"
    f_sec2 = _sample_finding(
        "P2-SEC2",
        "critical",
        "TOPSTEPX_API_KEY exposed in frontend html",
        file="frontend/src/cfg.ts",
        line=8,
        reproduction=_h2_failing_repro(),
    )
    f_sec2["plan_ref"] = "SEC-002"

    # Helper sanity: non-critical SEC-001 and non-SEC critical are False
    assert codex_room_review._is_critical_prop_firm_or_secret_finding(f_sec1) is True
    assert codex_room_review._is_critical_prop_firm_or_secret_finding(f_sec2) is True
    assert codex_room_review._is_critical_prop_firm_or_secret_finding({**f_sec1, "severity": "high"}) is False
    assert codex_room_review._is_critical_prop_firm_or_secret_finding(
        _sample_finding("P1-CRASH", "critical", "Unhandled crash in parser", file="backend/app/p.py")
    ) is False

    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "CHANGES_REQUESTED", [f_sec1, f_sec2]),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
    )
    assert report["scope_freeze_applied"] is True
    assert report["blocking_open_count"] == 2
    assert report["deferred_backlog_count"] == 0
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert all(f["status"] == "OPEN" and f["blocking"] is True for f in report["consolidated_findings"])


def test_h2_round2_defers_out_of_diff_finding_persists_and_dedups_backlog(tmp_path: Path) -> None:
    """H2: Verified out-of-diff blocking findings defer to DEFERRED_BACKLOG, unverified stay UNSUPPORTED, and backlog dedups."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_defer")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(
        repo_dir,
        "backend/app/untouched.py",
        "\n".join(f"u_{i} = {i}" for i in range(1, 40)) + "\n",
        "r1",
    )
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "fixed = 1\n", "r2")

    f_high_ood = _sample_finding(
        "P1-OOD-1",
        "high",
        "Pre-existing bug in untouched file",
        file="backend/app/untouched.py",
        line=10,
        reproduction=_h2_failing_repro(),
    )
    f_med_ood = _sample_finding(
        "P2-OOD-2",
        "medium",
        "Pre-existing medium issue",
        file="backend/app/untouched.py",
        line=20,
        reproduction=_h2_failing_repro(),
    )
    f_unverified = _sample_finding(
        "P1-UNVER",
        "high",
        "Unverified claim in untouched file",
        file="backend/app/untouched.py",
        line=30,
        reproduction=None,
    )

    att2_dir = tmp_path / "runs" / "T-DEFER" / "attempts" / "att-2"
    att2_dir.mkdir(parents=True)
    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_high_ood, f_unverified]),
        _sample_pass(r2_sha, "security_and_invariants", "CHANGES_REQUESTED", [f_med_ood]),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
        out_dir=att2_dir,
    )
    expected_backlog = tmp_path / "runs" / "T-DEFER" / "backlog-findings.json"
    assert report["scope_freeze_applied"] is True
    assert report["scope_freeze_base_sha"] == r1_sha
    assert report["blocking_open_count"] == 0
    assert report["deferred_backlog_count"] == 2
    assert report["unsupported_count"] == 1
    assert report["review_gate_status"] == "PASSED"
    assert report["backlog_path"] == str(expected_backlog)
    assert expected_backlog.is_file()

    by_id = {f["id"]: f for f in report["consolidated_findings"]}
    assert by_id["P1-OOD-1"]["status"] == "DEFERRED_BACKLOG"
    assert by_id["P1-OOD-1"]["blocking"] is False
    assert by_id["P1-OOD-1"]["deferred_reason"] == "outside_round2_fix_diff"
    assert by_id["P2-OOD-2"]["status"] == "DEFERRED_BACKLOG"
    assert by_id["P2-OOD-2"]["blocking"] is False
    assert by_id["P1-UNVER"]["status"] == "UNSUPPORTED"
    assert by_id["P1-UNVER"]["blocking"] is False

    backlog_doc = json.loads(expected_backlog.read_text(encoding="utf-8"))
    assert backlog_doc["scope_freeze_base_sha"] == r1_sha
    assert backlog_doc["revision_sha"] == r2_sha
    assert backlog_doc["deferred_at_utc"]
    assert len(backlog_doc["findings"]) == 2

    # Second call targeting same backlog_out deduplicates cleanly without inflating count.
    consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_high_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
        backlog_out=expected_backlog,
    )
    backlog_doc_2 = json.loads(expected_backlog.read_text(encoding="utf-8"))
    assert len(backlog_doc_2["findings"]) == 2

    # Refuses writing backlog inside frozen_tree (fail-closed BLOCKED).
    bad_backlog = repo_dir / "backlog-findings.json"
    rep_bad_path = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_high_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
        backlog_out=bad_backlog,
    )
    assert rep_bad_path["review_gate_status"] == "BLOCKED"
    assert not bad_backlog.exists()


def test_h2_consolidate_only_cli_with_scope_freeze_flags_and_fail_closed(tmp_path: Path) -> None:
    """H2: --consolidate-only wires --scope-freeze-base-sha, --prior-review, --backlog-out and fails closed."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_cli")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    f_ood = _sample_finding(
        "P1-CLI-OOD",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    backlog_file = tmp_path / "custom-backlog.json"
    out_pass = tmp_path / "out_pass"
    rc_pass = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_pass),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--scope-freeze-base-sha",
            r1_sha,
            "--backlog-out",
            str(backlog_file),
            "--fail-on-blocking",
        ]
    )
    assert rc_pass == 0
    rep_pass = json.loads((out_pass / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_pass["review_gate_status"] == "PASSED"
    assert rep_pass["scope_freeze_applied"] is True
    assert rep_pass["scope_freeze_base_sha"] == r1_sha
    assert rep_pass["deferred_backlog_count"] == 1
    assert rep_pass["backlog_path"] == str(backlog_file)
    assert backlog_file.is_file()

    # With --prior-review containing same finding, Round 2 admits it -> exit 1 under --fail-on-blocking.
    prior_rev_path = tmp_path / "prior_r1.json"
    prior_rev_path.write_text(
        json.dumps(
            {
                "revision_sha": r1_sha,
                "consolidated_findings": [{**f_ood, "status": "OPEN", "blocking": True}],
            }
        ),
        encoding="utf-8",
    )
    out_admit = tmp_path / "out_admit"
    rc_admit = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_admit),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--scope-freeze-base-sha",
            r1_sha,
            "--prior-review",
            str(prior_rev_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_admit == 1
    rep_admit = json.loads((out_admit / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_admit["review_gate_status"] == "CHANGES_REQUESTED"
    assert rep_admit["blocking_open_count"] == 1
    assert rep_admit["deferred_backlog_count"] == 0

    # Fail-closed BLOCKED (exit 2) cases: invalid base SHA, same SHA, unreachable SHA, missing/corrupt prior review.
    bad_prior = tmp_path / "bad_prior.json"
    bad_prior.write_text("{not-json", encoding="utf-8")
    fail_cases = [
        (["--scope-freeze-base-sha", "not-a-sha"], "invalid_sha"),
        (["--scope-freeze-base-sha", r2_sha], "same_sha"),
        (["--scope-freeze-base-sha", "9" * 40], "unreachable_sha"),
        (["--scope-freeze-base-sha", r1_sha, "--prior-review", str(tmp_path / "missing.json")], "missing_prior"),
        (["--scope-freeze-base-sha", r1_sha, "--prior-review", str(bad_prior)], "corrupt_prior"),
    ]
    for extra_args, label in fail_cases:
        out_err = tmp_path / f"out_{label}"
        rc_err = codex_room_review.main(
            [
                "--commit",
                r2_sha,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_err),
                "--consolidate-only",
                str(p1_path),
                str(p2_path),
                *extra_args,
            ]
        )
        assert rc_err == 2, f"Expected exit 2 for {label}"
        rep_err = json.loads((out_err / "consolidated-review.json").read_text(encoding="utf-8"))
        assert rep_err["review_gate_status"] == "BLOCKED"


def test_h2_round2_csrf_secret_leak_not_suppressed_and_pure_csrf_allowed(tmp_path: Path) -> None:
    """P2-H2-001: Critical CSRF findings exposing secret/auth tokens must return True and stay OPEN."""
    probe = {
        "id": "P2-CSRF-AT",
        "severity": "critical",
        "category": "security",
        "plan_ref": "F01",
        "title": "CSRF errors expose access tokens in browser responses",
    }
    assert codex_room_review._is_critical_prop_firm_or_secret_finding(probe) is True

    for noun in ("bearer token", "refresh token", "session token", "jwt", "api key", "credential", "password"):
        assert (
            codex_room_review._is_critical_prop_firm_or_secret_finding(
                {
                    "id": "P2-CSRF-N",
                    "severity": "critical",
                    "category": "security",
                    "plan_ref": "F01",
                    "title": f"CSRF error handler leaks {noun} in response logs",
                }
            )
            is True
        )

    pure_csrf = _sample_finding(
        "P2-CSRF-ONLY",
        "critical",
        "Missing CSRF token validation on frontend POST form",
        file="backend/app/routes.py",
        line=15,
    )
    assert codex_room_review._is_critical_prop_firm_or_secret_finding(pure_csrf) is False

    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_csrf")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/auth.py", "auth = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/other.py", "other = 2\n", "r2")

    f_csrf_leak = _sample_finding(
        "P2-CSRF-LEAK",
        "critical",
        "CSRF errors expose access tokens in browser responses",
        file="backend/app/auth.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_csrf_leak["line_end"] = 1
    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "CHANGES_REQUESTED", [f_csrf_leak]),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
    )
    assert report["blocking_open_count"] == 1
    assert report["deferred_backlog_count"] == 0
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["consolidated_findings"][0]["status"] == "OPEN"


def test_h2_round2_reused_reviewer_id_at_different_line_is_not_prior_match(tmp_path: Path) -> None:
    """P1-H2-004: Reused transient reviewer ID (e.g. P1-1) on unrelated line/title defers in Round 2."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_reused_id")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(
        repo_dir,
        "backend/app/module.py",
        "\n".join(f"v_{i} = {i}" for i in range(1, 220)) + "\n",
        "r1",
    )
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "fixed = 1\n", "r2")

    r1_finding = _sample_finding(
        "P1-1",
        "high",
        "Missing rate limit at top of module",
        file="backend/app/module.py",
        line=10,
        reproduction=_h2_failing_repro(),
    )
    r1_finding["category"] = "reliability"
    r1_finding["plan_ref"] = "R01"

    r2_finding = _sample_finding(
        "P1-1",
        "high",
        "Unbounded cache growth in helper",
        file="backend/app/module.py",
        line=200,
        reproduction=_h2_failing_repro(),
    )
    r2_finding["category"] = "performance"
    r2_finding["plan_ref"] = "R03"

    prior_review = {
        "revision_sha": r1_sha,
        "consolidated_findings": [{**r1_finding, "status": "OPEN", "blocking": True}],
    }
    att_dir = tmp_path / "runs" / "T-REUSE-ID" / "attempts" / "att-2"
    att_dir.mkdir(parents=True)
    report = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [r2_finding]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
        prior_reviews=[prior_review],
        out_dir=att_dir,
    )
    assert report["review_gate_status"] == "PASSED"
    assert report["blocking_open_count"] == 0
    assert report["deferred_backlog_count"] == 1
    assert report["consolidated_findings"][0]["status"] == "DEFERRED_BACKLOG"


def test_h2_backlog_out_confined_from_repo_and_outside_root_run_dir(tmp_path: Path) -> None:
    """P2-H2-004: --backlog-out into repo source dirs or outside root_run_dir must fail closed BLOCKED (exit 2)."""
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_confine")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    f_ood = _sample_finding(
        "P1-CONF",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    escape_targets = [
        ("rel_repo_backend", Path("backend/app/new-backlog.json"), tmp_path / "out_rel"),
        ("abs_repo_backend", repo_dir / "backend" / "app" / "new-backlog.json", tmp_path / "out_abs"),
        (
            "outside_attempts_root",
            tmp_path / "outside-backlog.json",
            tmp_path / "runs" / "T-CONF" / "attempts" / "att-2",
        ),
    ]
    for label, bad_target, out_dir in escape_targets:
        out_dir.mkdir(parents=True, exist_ok=True)
        rc = codex_room_review.main(
            [
                "--commit",
                r2_sha,
                "--repo-root",
                str(repo_dir),
                "--out-dir",
                str(out_dir),
                "--consolidate-only",
                str(p1_path),
                str(p2_path),
                "--scope-freeze-base-sha",
                r1_sha,
                "--backlog-out",
                str(bad_target),
            ]
        )
        assert rc == 2, f"Expected exit 2 for {label}"
        rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
        assert rep["review_gate_status"] == "BLOCKED"
        assert not (repo_dir / "backend" / "app" / "new-backlog.json").exists()
        assert not (tmp_path / "outside-backlog.json").exists()


def test_h2_persist_backlog_findings_concurrent_threads_no_lost_updates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-H2-003: Concurrent _persist_backlog_findings calls preserve all distinct deferred findings."""
    import threading
    import time

    target = tmp_path / "runs" / "T-CONC" / "backlog-findings.json"
    orig_read_text = Path.read_text

    def _delayed_read_text(self: Path, *args: Any, **kwargs: Any) -> str:
        content = orig_read_text(self, *args, **kwargs)
        if self.name == "backlog-findings.json":
            time.sleep(0.04)
        return content

    monkeypatch.setattr(Path, "read_text", _delayed_read_text)

    f1 = _sample_finding("P1-C1", "high", "First deferred issue", file="backend/app/a.py", line=10)
    f2 = _sample_finding("P1-C2", "high", "Second deferred issue", file="backend/app/b.py", line=20)
    barrier = threading.Barrier(2)
    results: list[str | None] = []
    res_lock = threading.Lock()

    def _worker(finding: dict[str, Any]) -> None:
        barrier.wait(timeout=5.0)
        err = codex_room_review._persist_backlog_findings(
            target,
            [finding],
            scope_freeze_base_sha="1" * 40,
            revision_sha="2" * 40,
            deferred_at_utc="2026-11-28T00:00:00+00:00",
        )
        with res_lock:
            results.append(err)

    t1 = threading.Thread(target=_worker, args=(f1,))
    t2 = threading.Thread(target=_worker, args=(f2,))
    t1.start()
    t2.start()
    t1.join(timeout=15.0)
    t2.join(timeout=15.0)

    assert results == [None, None]
    doc = json.loads(orig_read_text(target, encoding="utf-8"))
    titles = {item["title"] for item in doc["findings"]}
    assert titles == {"First deferred issue", "Second deferred issue"}


def test_h2_prior_g4_discovery_rejects_g4_invocation_reserved(tmp_path: Path) -> None:
    """P1-H2-002 / P2-H2-002: G4_INVOCATION_RESERVED never counts as a prior completed G4 round."""
    r1_sha = "a" * 40
    old_sha = "c" * 40

    ledger_pv1 = {
        "packet_version": 1,
        "g4_rounds_in_packet": 1,
        "events": [
            {"kind": "G4_INVOCATION_RESERVED", "detail": {"candidate_sha": r1_sha}},
        ],
    }
    shas_pv1, saw_replan_pv1 = codex_room_review._extract_packet_prior_g4_shas(
        ledger_pv1,
        extra_event_kinds=frozenset({"G4_BLOCKED", "G4_INVOCATION_RESERVED"}),
    )
    assert shas_pv1 == []
    assert saw_replan_pv1 is False

    ledger_pv2 = {
        "packet_version": 2,
        "g4_rounds_in_packet": 1,
        "events": [
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": old_sha}},
            {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
            {"kind": "G4_INVOCATION_RESERVED", "detail": {"candidate_sha": r1_sha}},
        ],
    }
    shas_pv2, saw_replan_pv2 = codex_room_review._extract_packet_prior_g4_shas(
        ledger_pv2,
        extra_event_kinds=frozenset({"G4_BLOCKED", "G4_INVOCATION_RESERVED"}),
    )
    assert shas_pv2 == []
    assert saw_replan_pv2 is True

    # Consolidating r2_sha with only G4_INVOCATION_RESERVED on r1_sha does NOT trigger scope freeze.
    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_reserved")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    cand_sha = _git_commit_file(repo_dir, "backend/app/changed.py", "c = 1\n", "r2")
    finding = _sample_finding(
        "P1-RES",
        "high",
        "Out-of-diff finding must remain OPEN without completed prior G4",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    finding["line_end"] = 1
    report = consolidate_reviews(
        _sample_pass(cand_sha, "correctness_and_tests", "CHANGES_REQUESTED", [finding]),
        _sample_pass(cand_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=cand_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data={
            "packet_version": 1,
            "g4_rounds_in_packet": 1,
            "events": [
                {"kind": "G4_INVOCATION_RESERVED", "detail": {"candidate_sha": r1_sha}},
            ],
        },
        out_dir=tmp_path / "runs" / "T-RES" / "attempts" / "att-2",
    )
    assert report["scope_freeze_applied"] is False
    assert report["scope_freeze_base_sha"] is None
    assert report["deferred_backlog_count"] == 0
    assert report["blocking_open_count"] == 1
    assert report["review_gate_status"] == "CHANGES_REQUESTED"
    assert report["consolidated_findings"][0]["status"] == "OPEN"


def test_h2_auto_discovered_prior_review_missing_or_corrupt_fails_closed_blocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-H2-001 / P2-H2-001: Missing, unreadable, corrupt, or invalid prior consolidated-review.json -> BLOCKED (exit 2), zero deferral."""
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_disc_fail")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    f_ood = _sample_finding(
        "P1-DISC-OOD",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1

    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    from harness.scripts import task_runner

    runs_dir = tmp_path / "runs" / "T-DISC-FAIL"
    attempts_dir = runs_dir / "attempts"
    att1_dir = attempts_dir / f"att1-{r1_sha[:12]}"
    att1_dir.mkdir(parents=True)
    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-DISC-FAIL", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    def _assert_blocked_no_deferral(rep: dict[str, Any]) -> None:
        assert rep["review_gate_status"] == "BLOCKED"
        assert rep["scope_freeze_applied"] is False
        assert rep["scope_freeze_base_sha"] is None
        assert rep["deferred_backlog_count"] == 0
        assert rep["backlog_path"] is None
        assert all(f["status"] != "DEFERRED_BACKLOG" for f in rep["consolidated_findings"])
        assert not (runs_dir / "backlog-findings.json").exists()

    # 1. Missing consolidated-review.json for prior completed G4 round r1_sha (direct + CLI)
    rep_missing = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[attempts_dir],
        out_dir=attempts_dir / "att2-direct-missing",
    )
    _assert_blocked_no_deferral(rep_missing)

    out_cli_missing = attempts_dir / "att2-cli-missing"
    rc_missing = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DISC-FAIL",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli_missing),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_missing == 2
    _assert_blocked_no_deferral(
        json.loads((out_cli_missing / "consolidated-review.json").read_text(encoding="utf-8"))
    )

    # 2. Corrupt JSON in prior consolidated-review.json -> BLOCKED (exit 2), zero deferral
    prior_rev_file = att1_dir / "consolidated-review.json"
    prior_rev_file.write_text("{corrupt-json", encoding="utf-8")
    out_cli_corrupt = attempts_dir / "att2-cli-corrupt"
    rc_corrupt = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DISC-FAIL",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli_corrupt),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_corrupt == 2
    _assert_blocked_no_deferral(
        json.loads((out_cli_corrupt / "consolidated-review.json").read_text(encoding="utf-8"))
    )

    # 3. Missing consolidated_findings list in prior consolidated-review.json -> BLOCKED (exit 2)
    prior_rev_file.write_text(
        json.dumps({"revision_sha": r1_sha, "review_gate_status": "CHANGES_REQUESTED"}),
        encoding="utf-8",
    )
    out_cli_bad_schema = attempts_dir / "att2-cli-badschema"
    rc_bad_schema = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DISC-FAIL",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli_bad_schema),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_bad_schema == 2
    _assert_blocked_no_deferral(
        json.loads((out_cli_bad_schema / "consolidated-review.json").read_text(encoding="utf-8"))
    )

    # 4. Unreadable prior consolidated-review.json (OSError on read_text) -> BLOCKED, zero deferral
    prior_rev_file.write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    orig_read_text = Path.read_text

    def _deny_prior_read(self: Path, *args: Any, **kwargs: Any) -> str:
        if self == prior_rev_file:
            raise PermissionError("simulated unreadable prior review")
        return orig_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _deny_prior_read)
    rep_unreadable = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[attempts_dir],
        out_dir=attempts_dir / "att2-unreadable",
    )
    _assert_blocked_no_deferral(rep_unreadable)


def test_h2_persist_backlog_findings_cross_process_lock_and_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-H2-003: Cross-process locking serializes writes; lock timeout/os.replace failure fails closed without corruption."""
    target = tmp_path / "runs" / "T-XPROC" / "backlog-findings.json"
    seed_err = codex_room_review._persist_backlog_findings(
        target,
        [_sample_finding("P1-SEED", "high", "Initial seeded finding", file="backend/app/seed.py", line=1)],
        scope_freeze_base_sha="1" * 40,
        revision_sha="2" * 40,
        deferred_at_utc="2026-11-28T00:00:00+00:00",
    )
    assert seed_err is None
    go_flag = tmp_path / "go.flag"

    worker_code = (
        "import json, sys, time\n"
        "from pathlib import Path\n"
        "from harness.scripts import codex_room_review\n"
        "target = Path(sys.argv[1])\n"
        "go_flag = Path(sys.argv[2])\n"
        "fid = sys.argv[3]\n"
        "title = sys.argv[4]\n"
        "file_path = sys.argv[5]\n"
        "orig_read = Path.read_text\n"
        "def slow_read(self, *a, **kw):\n"
        "    txt = orig_read(self, *a, **kw)\n"
        "    if self.name == 'backlog-findings.json':\n"
        "        time.sleep(0.15)\n"
        "    return txt\n"
        "Path.read_text = slow_read\n"
        "while not go_flag.exists():\n"
        "    time.sleep(0.01)\n"
        "err = codex_room_review._persist_backlog_findings(\n"
        "    target,\n"
        "    [{'id': fid, 'severity': 'high', 'category': 'correctness', 'file': file_path, 'line_start': 10, 'title': title}],\n"
        "    scope_freeze_base_sha='1' * 40,\n"
        "    revision_sha='2' * 40,\n"
        "    deferred_at_utc='2026-11-28T00:00:00+00:00',\n"
        ")\n"
        "if err:\n"
        "    print(err, file=sys.stderr)\n"
        "    sys.exit(2)\n"
    )
    env = dict(os.environ)
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{REPO_ROOT}{os.pathsep}{existing_pp}" if existing_pp else str(REPO_ROOT)

    p1 = subprocess.Popen(
        [
            sys.executable,
            "-c",
            worker_code,
            str(target),
            str(go_flag),
            "P1-XP-1",
            "Cross process finding one",
            "backend/app/xp1.py",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    p2 = subprocess.Popen(
        [
            sys.executable,
            "-c",
            worker_code,
            str(target),
            str(go_flag),
            "P1-XP-2",
            "Cross process finding two",
            "backend/app/xp2.py",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    go_flag.write_text("go\n", encoding="utf-8")
    out1, err1 = p1.communicate(timeout=20)
    out2, err2 = p2.communicate(timeout=20)
    assert p1.returncode == 0, f"p1 failed: {out1} {err1}"
    assert p2.returncode == 0, f"p2 failed: {out2} {err2}"

    doc = json.loads(target.read_text(encoding="utf-8"))
    assert {item["title"] for item in doc["findings"]} == {
        "Initial seeded finding",
        "Cross process finding one",
        "Cross process finding two",
    }
    snapshot_before_failures = target.read_text(encoding="utf-8")

    new_finding = _sample_finding(
        "P1-FAIL", "high", "Should not be written on failure", file="backend/app/fail.py", line=5
    )

    # Lock timeout fails closed and preserves existing backlog-findings.json intact.
    def _timeout_lock(_fh: Any, timeout_sec: float = 10.0) -> None:
        raise TimeoutError("simulated lock timeout")

    with monkeypatch.context() as mp:
        mp.setattr(codex_room_review, "_acquire_backlog_file_lock", _timeout_lock)
        lock_err = codex_room_review._persist_backlog_findings(
            target,
            [new_finding],
            scope_freeze_base_sha="1" * 40,
            revision_sha="3" * 40,
            deferred_at_utc="2026-11-28T00:01:00+00:00",
        )
    assert lock_err is not None and "locking" in lock_err.lower()
    assert target.read_text(encoding="utf-8") == snapshot_before_failures

    # os.replace failure fails closed, cleans temp files, and preserves existing backlog-findings.json.
    def _fail_replace(_src: Any, _dst: Any) -> None:
        raise OSError("simulated replace failure")

    with monkeypatch.context() as mp:
        mp.setattr(os, "replace", _fail_replace)
        replace_err = codex_room_review._persist_backlog_findings(
            target,
            [new_finding],
            scope_freeze_base_sha="1" * 40,
            revision_sha="3" * 40,
            deferred_at_utc="2026-11-28T00:01:00+00:00",
        )
    assert replace_err is not None and "failed writing" in replace_err.lower()
    assert target.read_text(encoding="utf-8") == snapshot_before_failures
    assert list(target.parent.glob(".backlog-findings-*.tmp")) == []


def test_h2_malformed_completed_g4_sha_or_replan_fails_closed_blocked(tmp_path: Path) -> None:
    """P1-H2-A3-001: Malformed/missing candidate_sha in completed G4 events or REPLAN_APPLIED fails closed BLOCKED."""
    r1_sha_valid = "a" * 40
    old_sha = "b" * 40

    # Unit checks: never skip malformed completed events or fall back to an earlier SHA.
    bad_ledgers: list[tuple[dict[str, Any], str]] = [
        (
            {
                "packet_version": 1,
                "g4_rounds_in_packet": 1,
                "events": [{"kind": "G4_CHANGES_REQUESTED", "detail": {}}],
            },
            "missing candidate_sha",
        ),
        (
            {
                "packet_version": 1,
                "g4_rounds_in_packet": 2,
                "events": [
                    {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha_valid}},
                    {"kind": "G4_PASSED", "detail": {"candidate_sha": "not-40-hex"}},
                ],
            },
            "non-40-hex after valid event",
        ),
        (
            {
                "packet_version": 1,
                "g4_rounds_in_packet": 1,
                "events": [{"kind": "G4_BLOCKED", "detail": {"candidate_sha": 12345}}],
            },
            "non-str candidate_sha in G4_BLOCKED",
        ),
        (
            {
                "packet_version": 1,
                "g4_rounds_in_packet": 1,
                "events": [
                    {
                        "kind": "G4_RESERVATION_RECLAIMED",
                        "detail": {"stage": "CONSOLIDATED", "candidate_sha": "deadbeef"},
                    }
                ],
            },
            "bad candidate_sha in consolidated reclaim",
        ),
        (
            {
                "packet_version": 2,
                "g4_rounds_in_packet": 1,
                "events": [
                    {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": old_sha}},
                    {"kind": "REPLAN_APPLIED", "detail": {"packet_version": "2"}},
                    {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha_valid}},
                ],
            },
            "malformed REPLAN_APPLIED detail.packet_version",
        ),
    ]
    for bad_led, label in bad_ledgers:
        shas, _, errs = codex_room_review._extract_packet_prior_g4_shas_with_errors(bad_led)
        assert shas == [], f"Expected empty shas for {label}, got {shas}"
        assert errs, f"Expected errors for {label}"

    # End-to-end CLI negative control: Round 2 with valid r1 event + malformed completed G4 event -> BLOCKED (exit 2).
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_bad_g4_sha")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")
    f_ood = _sample_finding(
        "P1-BAD-SHA",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1

    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    from harness.scripts import task_runner

    runs_dir = tmp_path / "runs" / "T-BAD-SHA"
    attempts_dir = runs_dir / "attempts"
    att1_dir = attempts_dir / f"att1-{r1_sha[:12]}"
    att1_dir.mkdir(parents=True)
    (att1_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-BAD-SHA", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 2
    ledger_obj["events"].extend(
        [
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": "short-bad-sha"}},
        ]
    )
    task_runner.save_ledger(ledger_path, ledger_obj)

    out_dir = attempts_dir / f"att2-{r2_sha[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-BAD-SHA",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_dir),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc == 2
    rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep["review_gate_status"] == "BLOCKED"
    assert rep["scope_freeze_applied"] is False
    assert rep["scope_freeze_base_sha"] is None
    assert rep["deferred_backlog_count"] == 0
    assert any("candidate_sha" in e for e in rep["errors"])
    assert not (runs_dir / "backlog-findings.json").exists()


def test_h2_discover_prior_reviews_ignores_unrelated_corrupt_attempts(tmp_path: Path) -> None:
    """P1-H2-A3-002: Corrupt/unreadable reports in older/unrelated attempts do not block current packet_version."""
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_disc_scope")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    old_sha = _git_commit_file(repo_dir, "backend/app/legacy.py", "old = 1\n", "old pv1")
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1 pv2")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2 pv2")

    runs_dir = tmp_path / "runs" / "T-DISC-SCOPE"
    attempts_dir = runs_dir / "attempts"

    # Unrelated / older packet corrupt attempt directories.
    unrelated_corrupt = attempts_dir / "a0-deadbeef1234"
    unrelated_corrupt.mkdir(parents=True)
    (unrelated_corrupt / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    old_pkt_bad_schema = attempts_dir / f"a0-{old_sha[:12]}"
    old_pkt_bad_schema.mkdir(parents=True)
    (old_pkt_bad_schema / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": old_sha}),
        encoding="utf-8",
    )

    # Valid current-packet prior review for r1_sha.
    att1_dir = attempts_dir / f"a1-{r1_sha[:12]}"
    att1_dir.mkdir(parents=True)
    att1_rev = att1_dir / "consolidated-review.json"
    att1_rev.write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    # Unit positive control: discovers r1_sha cleanly and ignores a0-deadbeef1234 / a0-<old_sha>.
    discovered, found_shas, errs = codex_room_review._discover_packet_prior_reviews(
        [attempts_dir], {r1_sha}
    )
    assert errs == []
    assert found_shas == {r1_sha}
    assert len(discovered) == 1

    # End-to-end CLI positive control: pv=2 after REPLAN_APPLIED passes with scope freeze despite corrupt a0-*.
    f_ood = _sample_finding(
        "P1-SCOPE-OK",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    from harness.scripts import task_runner

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-DISC-SCOPE", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 2
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].extend(
        [
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": old_sha}},
            {"kind": "REPLAN_APPLIED", "detail": {"packet_version": 2}},
            {"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}},
        ]
    )
    task_runner.save_ledger(ledger_path, ledger_obj)

    out_pass = attempts_dir / f"a2-{r2_sha[:12]}"
    rc_pass = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DISC-SCOPE",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_pass),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_pass == 0
    rep_pass = json.loads((out_pass / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_pass["review_gate_status"] == "PASSED"
    assert rep_pass["scope_freeze_applied"] is True
    assert rep_pass["scope_freeze_base_sha"] == r1_sha
    assert rep_pass["deferred_backlog_count"] == 1

    # Negative control: corrupting current-packet prior review a1-<r1_sha[:12]> still fails closed BLOCKED.
    att1_rev.write_text("{corrupt-current-packet", encoding="utf-8")
    out_fail = attempts_dir / f"a3-{r2_sha[:12]}"
    rc_fail = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DISC-SCOPE",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_fail),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--fail-on-blocking",
        ]
    )
    assert rc_fail == 2
    rep_fail = json.loads((out_fail / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_fail["review_gate_status"] == "BLOCKED"
    assert rep_fail["scope_freeze_applied"] is False


def test_h2_backlog_out_rejects_frozen_and_attempts_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-H2-A3-001 / P1-H2B-A2-002: --backlog-out inside frozen or attempts dirs fails closed without lock/temp creation."""
    import tempfile as _tempfile

    repo_dir, _ = _init_mini_git_repo(tmp_path / "repo_frozen_backlog")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    f_ood = _sample_finding(
        "P2-FRZ-BL",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1
    p1_path = tmp_path / "p1.json"
    p2_path = tmp_path / "p2.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    root_run_dir = tmp_path / "runs" / "T-FRZ-BL"
    prev_frozen_app = root_run_dir / "attempts" / "a1-deadbeef1234" / "frozen" / "topstep-chart-app"
    prev_frozen_app.mkdir(parents=True)
    bad_targets = [
        ("prev_frozen_snapshot", prev_frozen_app / "backlog-findings.json", root_run_dir / "attempts" / "att-2"),
        ("prev_attempt_dir", root_run_dir / "attempts" / "a1-deadbeef1234" / "backlog-findings.json", root_run_dir / "attempts" / "att-3"),
        ("frozen_dir_direct", root_run_dir / "frozen" / "backlog-findings.json", root_run_dir / "attempts" / "att-4"),
    ]
    for label, bad_target, out_dir in bad_targets:
        out_dir.mkdir(parents=True, exist_ok=True)
        # Also confirm preflight validation (frozen_tree=None) rejects before lock/write.
        preflight_err = codex_room_review._validate_backlog_target_safe(
            bad_target,
            None,
            root_run_dir=root_run_dir,
            out_dir=out_dir,
            repo_root=repo_dir,
        )
        assert preflight_err is not None, f"Expected preflight rejection for {label}"

        backlog_io_calls: list[tuple[str, str]] = []
        orig_os_open = os.open
        orig_path_open = Path.open
        orig_named_tmp = _tempfile.NamedTemporaryFile

        def _spy_os_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
            p_str = str(path)
            if bad_target.name in p_str or "frozen" in p_str and p_str.endswith(".lock"):
                backlog_io_calls.append(("os.open", p_str))
            return orig_os_open(path, flags, *args, **kwargs)

        def _spy_path_open(self: Path, *args: Any, **kwargs: Any) -> Any:
            if self == bad_target or self.name == f"{bad_target.name}.lock":
                backlog_io_calls.append(("Path.open", str(self)))
            return orig_path_open(self, *args, **kwargs)

        def _spy_named_tmp(*args: Any, **kwargs: Any) -> Any:
            if str(kwargs.get("prefix", "")).startswith(".backlog-findings-"):
                backlog_io_calls.append(("NamedTemporaryFile", str(kwargs.get("dir", ""))))
            return orig_named_tmp(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(os, "open", _spy_os_open)
            mp.setattr(Path, "open", _spy_path_open)
            mp.setattr(_tempfile, "NamedTemporaryFile", _spy_named_tmp)

            direct_err = codex_room_review._persist_backlog_findings(
                bad_target,
                [f_ood],
                scope_freeze_base_sha=r1_sha,
                revision_sha=r2_sha,
                deferred_at_utc="2026-11-28T00:00:00+00:00",
                root_run_dir=root_run_dir,
                out_dir=out_dir,
                repo_root=repo_dir,
            )
            assert direct_err is not None, f"Expected direct persist rejection for {label}"
            assert backlog_io_calls == [], f"Unexpected lock/tmp IO on direct reject for {label}: {backlog_io_calls}"

            rc = codex_room_review.main(
                [
                    "--commit",
                    r2_sha,
                    "--repo-root",
                    str(repo_dir),
                    "--out-dir",
                    str(out_dir),
                    "--consolidate-only",
                    str(p1_path),
                    str(p2_path),
                    "--scope-freeze-base-sha",
                    r1_sha,
                    "--backlog-out",
                    str(bad_target),
                ]
            )
        assert rc == 2, f"Expected exit 2 for {label}"
        assert backlog_io_calls == [], f"Unexpected lock/tmp IO on CLI reject for {label}: {backlog_io_calls}"
        rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
        assert rep["review_gate_status"] == "BLOCKED"
        assert rep["backlog_path"] is None
        assert not bad_target.exists()
        assert not (bad_target.parent / f"{bad_target.name}.lock").exists()


def test_h2b_discover_prior_reviews_reads_revision_sha_across_mismatched_dir_suffix(
    tmp_path: Path,
) -> None:
    """P1-H2B-001: _discover_packet_prior_reviews & consolidate_reviews inspect revision_sha before skipping mismatched dir suffixes."""
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_mismatched_suffix")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    _git_commit_file(repo_dir, "backend/app/prior_bug.py", "p = 1\n", "add prior target")
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-MISMATCH-SUFFIX"
    attempts_dir = runs_dir / "attempts"

    # Unrelated corrupt attempt dirs (both 12-hex and 40-hex suffixes).
    corrupt_12 = attempts_dir / "a0-cafebabe9999"
    corrupt_12.mkdir(parents=True)
    (corrupt_12 / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    corrupt_40 = attempts_dir / ("a0-" + "9" * 40)
    corrupt_40.mkdir(parents=True)
    (corrupt_40 / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    # Valid current-packet prior review stored under a custom / mismatched suffix dir.
    prior_finding = {
        **_sample_finding(
            "P1-PRIOR-1",
            "high",
            "Unfixed prior issue",
            file="backend/app/prior_bug.py",
            line=1,
            reproduction=_h2_failing_repro(),
        ),
        "line_end": 1,
        "status": "OPEN",
        "blocking": True,
    }
    mismatched_dir = attempts_dir / "a1-deadbeef1234"
    mismatched_dir.mkdir(parents=True)
    mismatched_rev = mismatched_dir / "consolidated-review.json"
    mismatched_rev.write_text(
        json.dumps(
            {
                "revision_sha": r1_sha,
                "consolidated_findings": [prior_finding],
            }
        ),
        encoding="utf-8",
    )

    # Unit positive control: discovers r1_sha from a1-deadbeef1234 despite corrupt a0-cafebabe9999.
    discovered, found_shas, errs = codex_room_review._discover_packet_prior_reviews(
        [attempts_dir], {r1_sha}
    )
    assert errs == []
    assert found_shas == {r1_sha}
    assert len(discovered) == 1
    assert discovered[0]["revision_sha"] == r1_sha

    from harness.scripts import task_runner

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-MISMATCH-SUFFIX", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    # Full consolidate_reviews Round 2: loads a1-deadbeef1234 report, keeps prior finding OPEN,
    # defers net-new out-of-diff finding, and does NOT falsely fail BLOCKED.
    f_repeat = _sample_finding(
        "P1-PRIOR-R2",
        "high",
        "Unfixed prior issue",
        file="backend/app/prior_bug.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_repeat["line_end"] = 1
    f_ood = _sample_finding(
        "P1-OOD-NEW",
        "high",
        "Net-new out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1

    rep_r2 = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_repeat, f_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[attempts_dir],
        out_dir=attempts_dir / "a2-custom-out",
        root_run_dir=runs_dir,
    )
    assert rep_r2["review_gate_status"] == "CHANGES_REQUESTED"
    assert rep_r2["scope_freeze_applied"] is True
    assert rep_r2["scope_freeze_base_sha"] == r1_sha
    assert rep_r2["deferred_backlog_count"] == 1
    statuses = {f["title"]: f["status"] for f in rep_r2["consolidated_findings"]}
    assert statuses["Unfixed prior issue"] == "OPEN"
    assert statuses["Net-new out-of-diff finding"] == "DEFERRED_BACKLOG"

    # Negative control: invalid schema in mismatched dir claiming r1_sha still fails closed BLOCKED.
    mismatched_rev.write_text(json.dumps({"revision_sha": r1_sha}), encoding="utf-8")
    _, _, bad_errs = codex_room_review._discover_packet_prior_reviews([attempts_dir], {r1_sha})
    assert bad_errs
    rep_bad = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[attempts_dir],
        out_dir=attempts_dir / "a3-custom-out",
        root_run_dir=runs_dir,
    )
    assert rep_bad["review_gate_status"] == "BLOCKED"
    assert rep_bad["scope_freeze_applied"] is False


def test_record_g4_outcome_does_not_self_block_when_findings_downgraded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_record_g4_outcome excludes current out_dir and trusts prior PASSED consolidated-review.json."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_no_self_block", qualified_routes=[])
    unverified_finding = _sample_finding(
        "P1-UNV-SELF",
        "high",
        "Unverified claim downgraded by H1",
        file="app.py",
        line=1,
        reproduction={
            "kind": "static_assert",
            "command": "grep:README.md:nonexistent_needle_xyz",
            "expected_failure_pattern": "nonexistent_needle_xyz",
        },
    )
    _install_counting_codex_stub(
        tmp_path,
        monkeypatch,
        sha1,
        pass1_verdict="CHANGES_REQUESTED",
        pass1_findings=[unverified_finding],
        emit_usage=True,
    )
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir,
        "T-SELF-DOWNGRADE",
        state="REVIEW_FROZEN_G4",
        candidate_sha=sha1,
    )
    attempts_dir = repo_dir / "harness" / "runs" / "T-SELF-DOWNGRADE" / "attempts"
    att1 = attempts_dir / f"att1-{sha1[:12]}"
    rc1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-SELF-DOWNGRADE",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(att1),
            "--repo-root",
            str(repo_dir),
            "--backend",
            "codex",
            "--fail-on-blocking",
        ]
    )
    assert rc1 == 0
    rep1 = json.loads((att1 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep1["pass1_verdict"] == "CHANGES_REQUESTED"
    assert rep1["review_gate_status"] == "PASSED"
    assert rep1["blocking_open_count"] == 0
    assert rep1["unsupported_count"] == 1
    assert not any("Prior blocking review" in e for e in rep1["errors"])
    led_after_1 = task_runner.load_ledger(ledger_path)
    assert led_after_1["state"] == "READY_FOR_ACCEPTANCE"

    # Prior PASSED attempt (even with pass1_verdict=CHANGES_REQUESTED and pass1.json CR) must not trigger blocking.
    other_dir = attempts_dir / f"att2-{sha1[:12]}"
    assert (
        codex_room_review._has_prior_blocking_review(
            [attempts_dir], sha1, exclude_dir=other_dir
        )
        is False
    )

    # Separate genuinely blocking prior attempt on same candidate_sha MUST still block _record_g4_outcome.
    prior_cr_dir = attempts_dir / f"att0-prior-cr-{sha1[:12]}"
    prior_cr_dir.mkdir(parents=True, exist_ok=True)
    (prior_cr_dir / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "review_gate_status": "CHANGES_REQUESTED",
                "blocking_open_count": 1,
                "consolidated_findings": [],
            }
        ),
        encoding="utf-8",
    )
    led_reset = task_runner.load_ledger(ledger_path)
    led_reset["state"] = "REVIEW_FROZEN_G4"
    led_reset["candidate_sha"] = sha1
    task_runner.save_ledger(ledger_path, led_reset)
    t_path = task_runner.default_g4_tracker_path("T-SELF-DOWNGRADE", repo_root=repo_dir)
    p1_state = codex_room_review.PassState(
        pass_name="pass1", lens="correctness_and_tests", backend="codex", model="gpt-6.2-sol"
    )
    p2_state = codex_room_review.PassState(
        pass_name="pass2", lens="security_and_invariants", backend="codex", model="gpt-6.2-sol"
    )
    blocked_rep: dict[str, Any] = {"review_gate_status": "PASSED", "errors": []}
    final_state = codex_room_review._record_g4_outcome(
        t_path,
        ledger_path,
        None,
        task_id="T-SELF-DOWNGRADE",
        git_top=repo_dir,
        out_dir=other_dir,
        candidate_sha=sha1,
        report=blocked_rep,
        states={"pass1": p1_state, "pass2": p2_state},
        reused_passes=[],
        active_backend="codex",
        active_model="gpt-6.2-sol",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
    )
    assert final_state == "BLOCKED"
    assert blocked_rep["review_gate_status"] == "BLOCKED"
    assert any("Prior blocking review" in e for e in blocked_rep["errors"])


def test_h2b_missing_attempt_roots_with_prior_g4_fails_closed_even_when_passes_approve(
    tmp_path: Path,
) -> None:
    """P1-H2B-A2-001: Missing attempt_roots with completed prior G4 SHA fails closed BLOCKED even on clean APPROVE."""
    from harness.scripts import task_runner

    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_missing_roots")
    r1_sha = _git_commit_file(repo_dir, "backend/app/a.py", "a = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/b.py", "b = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-NO-ATT-ROOT"
    runs_dir.mkdir(parents=True)
    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-NO-ATT-ROOT", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    p1_path = tmp_path / "p1_approve.json"
    p2_path = tmp_path / "p2_approve.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "APPROVE", [])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    # Attempt roots do NOT exist on disk; passes both APPROVE with 0 findings -> must fail closed BLOCKED.
    nonexistent_attempts = runs_dir / "attempts"
    assert not nonexistent_attempts.exists()

    rep_direct = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[nonexistent_attempts],
        out_dir=tmp_path / "direct_out",
    )
    assert rep_direct["review_gate_status"] == "BLOCKED"
    assert rep_direct["scope_freeze_applied"] is False
    assert any("Missing valid prior consolidated-review.json" in e for e in rep_direct["errors"])

    out_cli = tmp_path / "cli_out_outside_attempts"
    rc_cli = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-NO-ATT-ROOT",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
        ]
    )
    assert rc_cli == 2
    rep_cli = json.loads((out_cli / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_cli["review_gate_status"] == "BLOCKED"
    assert rep_cli["scope_freeze_applied"] is False

    # Positive control: explicit --prior-review covering r1_sha allows PASSED.
    prior_rev_path = tmp_path / "explicit_prior_r1.json"
    prior_rev_path.write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    out_ok = tmp_path / "cli_out_with_prior"
    rc_ok = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-NO-ATT-ROOT",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_ok),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--prior-review",
            str(prior_rev_path),
        ]
    )
    assert rc_ok == 0
    rep_ok = json.loads((out_ok / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_ok["review_gate_status"] == "PASSED"
    assert rep_ok["scope_freeze_applied"] is True


def test_h2b_backlog_out_allows_ancestor_dir_named_attempts(tmp_path: Path) -> None:
    """P1-H2B-A2-002: Ancestor directories named 'attempts' above root_run_dir do not block valid backlog outputs."""
    anc_base = tmp_path / "attempts" / "proj"
    repo_dir, _ = _init_mini_git_repo(anc_base / "repo")
    _git_commit_file(
        repo_dir,
        "tests/test_repro.py",
        "def test_repro() -> None:\n    assert False, 'h2_repro_fail'\n",
        "add repro",
    )
    r1_sha = _git_commit_file(repo_dir, "backend/app/untouched.py", "u = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/fixed.py", "f = 2\n", "r2")

    f_ood = _sample_finding(
        "P1-ANC-OOD",
        "high",
        "Out-of-diff finding",
        file="backend/app/untouched.py",
        line=1,
        reproduction=_h2_failing_repro(),
    )
    f_ood["line_end"] = 1
    p1_path = tmp_path / "p1_anc.json"
    p2_path = tmp_path / "p2_anc.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )

    root_run_dir = anc_base / "run"
    out_dir = root_run_dir / "attempts" / "att-2"
    out_dir.mkdir(parents=True)
    backlog_target = root_run_dir / "backlog-findings.json"

    assert (
        codex_room_review._validate_backlog_target_safe(
            backlog_target,
            None,
            root_run_dir=root_run_dir,
            out_dir=out_dir,
            repo_root=repo_dir,
        )
        is None
    )

    rc = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--scope-freeze-base-sha",
            r1_sha,
            "--backlog-out",
            str(backlog_target),
        ]
    )
    assert rc == 0
    rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep["review_gate_status"] == "PASSED"
    assert rep["deferred_backlog_count"] == 1
    assert rep["backlog_path"] == str(backlog_target)
    assert backlog_target.is_file()

    # Inside repo_dir (which itself sits under 'attempts/proj/repo'), harness/runs/<task>/backlog-findings.json also works.
    import shutil

    frozen_snap = tmp_path / "frozen_snap"
    shutil.copytree(repo_dir, frozen_snap)
    in_repo_run = repo_dir / "harness" / "runs" / "T-ANC-INREPO"
    in_repo_out = in_repo_run / "attempts" / "att-2"
    in_repo_out.mkdir(parents=True)
    rep_inrepo = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "CHANGES_REQUESTED", [f_ood]),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=frozen_snap,
        repo_root=repo_dir,
        scope_freeze_base_sha=r1_sha,
        out_dir=in_repo_out,
        root_run_dir=in_repo_run,
    )
    assert rep_inrepo["review_gate_status"] == "PASSED"
    assert (in_repo_run / "backlog-findings.json").is_file()


def test_h2c_discover_prior_reviews_tracker_hint_precedes_mismatched_suffix_in_roots(
    tmp_path: Path,
) -> None:
    """P1-H2B-A3-001: Corrupt/symlink attempt dir in attempt_roots attributed via attempt_dirs fails closed BLOCKED even if SHA is otherwise covered."""
    from harness.scripts import task_runner
    from harness.scripts.schema_utils import detach_reparse_or_symlink

    # 1. Unit negative control with prior_sha = "a"*40 and mismatched-suffix corrupt dir in both attempt_roots and attempt_dirs.
    prior_sha = "a" * 40
    unit_attempts = tmp_path / "unit_attempts"
    unit_corrupt = unit_attempts / "a1-deadbeef1234"
    unit_corrupt.mkdir(parents=True)
    (unit_corrupt / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    unit_valid = unit_attempts / f"a2-{prior_sha[:12]}"
    unit_valid.mkdir(parents=True)
    (unit_valid / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": prior_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    discovered_u, found_u, errs_u = codex_room_review._discover_packet_prior_reviews(
        [unit_attempts],
        {prior_sha},
        already_covered_shas={prior_sha},
        attempt_dirs=[(unit_corrupt, prior_sha)],
    )
    assert errs_u, "Expected targeted error for tracker-hinted corrupt attempt even when SHA is covered"
    assert any("a1-deadbeef1234" in e for e in errs_u)
    assert prior_sha in found_u
    assert len(discovered_u) == 1

    # Even if an unhinted entry for the same dir precedes the hinted entry in attempt_dirs, hint still wins.
    _, _, errs_unhinted_first = codex_room_review._discover_packet_prior_reviews(
        [unit_attempts],
        {prior_sha},
        already_covered_shas={prior_sha},
        attempt_dirs=[(unit_corrupt, None), (unit_corrupt, prior_sha)],
    )
    assert errs_unhinted_first
    assert any("a1-deadbeef1234" in e for e in errs_unhinted_first)

    # 2. Full consolidate_reviews + CLI negative control (second valid report + explicit prior_reviews both cover r1_sha).
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_hint_order_neg")
    r1_sha = _git_commit_file(repo_dir, "backend/app/a.py", "a = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/b.py", "b = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-HINT-ORDER-NEG"
    attempts_dir = runs_dir / "attempts"
    corrupt_dir = attempts_dir / "a1-deadbeef1234"
    corrupt_dir.mkdir(parents=True)
    (corrupt_dir / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    valid_dir = attempts_dir / f"a2-{r1_sha[:12]}"
    valid_dir.mkdir(parents=True)
    (valid_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-HINT-ORDER-NEG", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    explicit_prior = {"revision_sha": r1_sha, "consolidated_findings": []}
    rep_direct = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        prior_reviews=[explicit_prior],
        attempt_roots=[attempts_dir],
        attempt_dirs=[(corrupt_dir, r1_sha)],
        out_dir=attempts_dir / f"a3-{r2_sha[:12]}",
        root_run_dir=runs_dir,
    )
    assert rep_direct["review_gate_status"] == "BLOCKED"
    assert rep_direct["scope_freeze_applied"] is False
    assert any("a1-deadbeef1234" in e for e in rep_direct["errors"])

    # CLI path loading attempt_dirs from g4-tracker.json alongside explicit --prior-review also fails closed BLOCKED.
    tracker_path = runs_dir / "g4-tracker.json"
    tracker_obj = task_runner.load_g4_tracker(tracker_path, task_id="T-HINT-ORDER-NEG")
    tracker_obj["completed_attempts"][str(corrupt_dir)] = {
        "candidate_sha": r1_sha,
        "status": "CHANGES_REQUESTED",
    }
    task_runner.save_g4_tracker(tracker_path, tracker_obj)

    p1_path = tmp_path / "p1_neg.json"
    p2_path = tmp_path / "p2_neg.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "APPROVE", [])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )
    prior_file = tmp_path / "explicit_r1.json"
    prior_file.write_text(json.dumps(explicit_prior), encoding="utf-8")
    out_cli = attempts_dir / f"a4-{r2_sha[:12]}"
    rc_cli = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-HINT-ORDER-NEG",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--prior-review",
            str(prior_file),
        ]
    )
    assert rc_cli == 2
    rep_cli = json.loads((out_cli / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_cli["review_gate_status"] == "BLOCKED"
    assert rep_cli["scope_freeze_applied"] is False
    assert any("a1-deadbeef1234" in e for e in rep_cli["errors"])

    # 3. Symlink/reparse check before .resolve(): hinted symlinked dir in attempt_roots still fails closed BLOCKED.
    link_dir = attempts_dir / "a1-beef00001111"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(valid_dir.resolve()), str(link_dir))
    else:
        os.symlink(str(valid_dir.resolve()), str(link_dir), target_is_directory=True)
    try:
        _, _, errs_sym = codex_room_review._discover_packet_prior_reviews(
            [attempts_dir],
            {r1_sha},
            already_covered_shas={r1_sha},
            attempt_dirs=[(link_dir, r1_sha)],
        )
        assert errs_sym
        assert any("Refused symlink/reparse" in e for e in errs_sym)
    finally:
        detach_reparse_or_symlink(link_dir)


def test_h2c_discover_prior_reviews_custom_tracker_dir_positive_control(
    tmp_path: Path,
) -> None:
    """P2-H2B-A3-001: Valid custom-named attempt_dirs report with sha_hint succeeds alongside unrelated corrupt dir in attempt_roots."""
    from harness.scripts import task_runner

    prior_sha = "a" * 40
    unit_attempts = tmp_path / "unit_pos_attempts"
    unrelated_corrupt = unit_attempts / "a0-cafebabe9999"
    unrelated_corrupt.mkdir(parents=True)
    (unrelated_corrupt / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    # Custom-named attempt dir inside attempt_roots (exercises both discovery and seen_files deduplication).
    custom_in_root = unit_attempts / "custom-tracker-attempt"
    custom_in_root.mkdir(parents=True)
    (custom_in_root / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": prior_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    discovered, found_shas, errs = codex_room_review._discover_packet_prior_reviews(
        [unit_attempts],
        {prior_sha},
        attempt_dirs=[(custom_in_root, prior_sha)],
    )
    assert errs == []
    assert found_shas == {prior_sha}
    assert len(discovered) == 1
    assert discovered[0]["revision_sha"] == prior_sha

    # Integration positive control with consolidate_reviews + external custom-named attempt_dirs.
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_hint_order_pos")
    r1_sha = _git_commit_file(repo_dir, "backend/app/a.py", "a = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/b.py", "b = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-HINT-ORDER-POS"
    attempts_dir = runs_dir / "attempts"
    bad_unrelated = attempts_dir / "a0-cafebabe9999"
    bad_unrelated.mkdir(parents=True)
    (bad_unrelated / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    custom_ext = tmp_path / "custom_tracker_dir_r1"
    custom_ext.mkdir(parents=True)
    (custom_ext / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-HINT-ORDER-POS", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    rep = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        attempt_roots=[attempts_dir],
        attempt_dirs=[(custom_ext, r1_sha)],
        out_dir=attempts_dir / f"a2-{r2_sha[:12]}",
        root_run_dir=runs_dir,
    )
    assert rep["review_gate_status"] == "PASSED"
    assert rep["scope_freeze_applied"] is True
    assert rep["scope_freeze_base_sha"] == r1_sha
    assert rep["errors"] == []


def test_h2c_targeted_or_hinted_prior_review_missing_or_mismatched_sha_fails_closed_blocked(
    tmp_path: Path,
) -> None:
    """P2-H2C-001: Targeted or tracker-attributed JSON lacking valid matching revision_sha fails closed BLOCKED."""
    from harness.scripts import task_runner

    prior_sha = "a" * 40
    other_prior_sha = "c" * 40
    unit_attempts = tmp_path / "unit_bad_rev_attempts"
    bad_hinted = unit_attempts / "a1-deadbeef1234"
    bad_hinted.mkdir(parents=True)

    valid_other = unit_attempts / f"a2-{prior_sha[:12]}"
    valid_other.mkdir(parents=True)
    (valid_other / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": prior_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    valid_second = unit_attempts / f"a2-{other_prior_sha[:12]}"
    valid_second.mkdir(parents=True)
    (valid_second / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": other_prior_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    hinted_payloads: list[tuple[str, dict[str, Any], set[str]]] = [
        ("empty_obj", {}, {prior_sha}),
        ("invalid_sha", {"revision_sha": "invalid"}, {prior_sha}),
        (
            "unrelated_sha",
            {"revision_sha": "b" * 40, "consolidated_findings": []},
            {prior_sha},
        ),
        (
            "mismatched_other_prior_sha",
            {"revision_sha": other_prior_sha, "consolidated_findings": []},
            {prior_sha, other_prior_sha},
        ),
    ]
    for label, payload, prior_set in hinted_payloads:
        (bad_hinted / "consolidated-review.json").write_text(
            json.dumps(payload), encoding="utf-8"
        )
        discovered, found_shas, errs = codex_room_review._discover_packet_prior_reviews(
            [unit_attempts],
            prior_set,
            already_covered_shas=prior_set,
            attempt_dirs=[(bad_hinted, prior_sha)],
        )
        assert errs, f"Expected targeted error for hinted {label}"
        assert any("a1-deadbeef1234" in e for e in errs), f"Missing dir name in errs for {label}: {errs}"
        assert prior_sha in found_shas
        assert len(discovered) >= 1

    # Duplicate hinted entries for same directory with conflicting sha_hints also fail closed.
    (bad_hinted / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": prior_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    _, _, errs_conflict_hints = codex_room_review._discover_packet_prior_reviews(
        [unit_attempts],
        {prior_sha, other_prior_sha},
        already_covered_shas={prior_sha, other_prior_sha},
        attempt_dirs=[(bad_hinted, prior_sha), (bad_hinted, other_prior_sha)],
    )
    assert errs_conflict_hints
    assert any("a1-deadbeef1234" in e for e in errs_conflict_hints)

    # Dir-suffix matched target (without tracker hint) also rejects {}, invalid, or mismatched SHA.
    suffix_attempts = tmp_path / "suffix_bad_rev_attempts"
    bad_suffix_dir = suffix_attempts / f"a1-{prior_sha[:12]}"
    bad_suffix_dir.mkdir(parents=True)
    for label, payload, prior_set in hinted_payloads:
        (bad_suffix_dir / "consolidated-review.json").write_text(
            json.dumps(payload), encoding="utf-8"
        )
        _, _, errs_suffix = codex_room_review._discover_packet_prior_reviews(
            [suffix_attempts],
            prior_set,
            already_covered_shas=prior_set,
        )
        assert errs_suffix, f"Expected targeted error for suffix-matched {label}"
        assert any(f"a1-{prior_sha[:12]}" in e for e in errs_suffix)

    # Full consolidate_reviews negative control with valid report + explicit prior_reviews covering r1_sha.
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_bad_rev_neg")
    r1_sha = _git_commit_file(repo_dir, "backend/app/a.py", "a = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/b.py", "b = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-BAD-REV-NEG"
    attempts_dir = runs_dir / "attempts"
    hinted_bad = attempts_dir / "a1-deadbeef1234"
    hinted_bad.mkdir(parents=True)
    valid_r1_dir = attempts_dir / f"a2-{r1_sha[:12]}"
    valid_r1_dir.mkdir(parents=True)
    (valid_r1_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-BAD-REV-NEG", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    explicit_prior = {"revision_sha": r1_sha, "consolidated_findings": []}
    for idx, payload in enumerate(
        [
            {},
            {"revision_sha": "invalid"},
            {"revision_sha": "b" * 40, "consolidated_findings": []},
        ]
    ):
        (hinted_bad / "consolidated-review.json").write_text(
            json.dumps(payload), encoding="utf-8"
        )
        rep = consolidate_reviews(
            _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
            _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
            expected_sha=r2_sha,
            frozen_tree=repo_dir,
            repo_root=repo_dir,
            ledger_data=ledger_obj,
            prior_reviews=[explicit_prior],
            attempt_roots=[attempts_dir],
            attempt_dirs=[(hinted_bad, r1_sha)],
            out_dir=attempts_dir / f"a3-{idx}-{r2_sha[:12]}",
            root_run_dir=runs_dir,
        )
        assert rep["review_gate_status"] == "BLOCKED"
        assert rep["scope_freeze_applied"] is False
        assert any("a1-deadbeef1234" in e for e in rep["errors"])

    # Suffix-matched unhinted target dir with {} also blocks consolidate_reviews despite explicit prior_reviews.
    (hinted_bad / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )
    (valid_r1_dir / "consolidated-review.json").write_text("{}", encoding="utf-8")
    rep_suffix = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        prior_reviews=[explicit_prior],
        attempt_roots=[attempts_dir],
        out_dir=attempts_dir / f"a4-{r2_sha[:12]}",
        root_run_dir=runs_dir,
    )
    assert rep_suffix["review_gate_status"] == "BLOCKED"
    assert rep_suffix["scope_freeze_applied"] is False
    assert any(f"a2-{r1_sha[:12]}" in e for e in rep_suffix["errors"])


def test_h2c_unhinted_dotdot_alias_fails_closed_blocked(tmp_path: Path) -> None:
    """P1-H2C-001: Unhinted .. alias in attempt_dirs cannot mask corrupt targeted report or symlinked segment."""
    from harness.scripts import task_runner
    from harness.scripts.schema_utils import detach_reparse_or_symlink

    # 1. Exact unit negative control: prior_sha = "a"*40, a1-aaaaaaaaaaaa/nested/.. (corrupt JSON)
    #    alongside attempt_roots containing a1-aaaaaaaaaaaa and valid a2-aaaaaaaaaaaa.
    prior_sha = "a" * 40
    unit_attempts = tmp_path / "unit_dotdot_attempts"
    unit_corrupt = unit_attempts / "a1-aaaaaaaaaaaa"
    (unit_corrupt / "nested").mkdir(parents=True)
    (unit_corrupt / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    unit_valid = unit_attempts / "a2-aaaaaaaaaaaa"
    (unit_valid / "nested_ok").mkdir(parents=True)
    (unit_valid / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": prior_sha,
                "consolidated_findings": [
                    {
                        "id": "P1-PRIOR-1",
                        "severity": "high",
                        "blocking": True,
                        "status": "OPEN",
                        "file": "backend/app/a.py",
                        "line_start": 1,
                        "line_end": 1,
                        "title": "Prior issue",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    dotdot_alias = unit_corrupt / "nested" / ".."
    discovered_u, found_u, errs_u = codex_room_review._discover_packet_prior_reviews(
        [unit_attempts],
        {prior_sha},
        already_covered_shas={prior_sha},
        attempt_dirs=[(dotdot_alias, None)],
    )
    assert errs_u, "Expected targeted error for corrupt a1-aaaaaaaaaaaa/nested/.. alias"
    assert any("a1-aaaaaaaaaaaa" in e for e in errs_u)
    assert prior_sha in found_u
    assert len(discovered_u) == 1

    # Also fails closed when attempt_roots is omitted (os.path.normpath reveals a1-aaaaaaaaaaaa).
    _, _, errs_no_roots = codex_room_review._discover_packet_prior_reviews(
        [],
        {prior_sha},
        already_covered_shas={prior_sha},
        attempt_dirs=[(dotdot_alias, None)],
    )
    assert errs_no_roots
    assert any("a1-aaaaaaaaaaaa" in e for e in errs_no_roots)

    # Duplicate valid report across attempt_roots + normalized/hinted attempt_dirs is deduplicated cleanly.
    disc_dup, found_dup, errs_dup = codex_room_review._discover_packet_prior_reviews(
        [unit_valid.parent],
        {prior_sha},
        attempt_dirs=[
            (unit_valid / "nested_ok" / "..", None),
            (unit_valid, prior_sha),
        ],
    )
    # unit_valid.parent still has unit_corrupt, so test deduplication on an isolated valid-only root:
    assert prior_sha in found_dup
    assert len(disc_dup) == 1
    assert any("a1-aaaaaaaaaaaa" in e for e in errs_dup)

    clean_root = tmp_path / "clean_dup_root"
    clean_valid = clean_root / "a2-aaaaaaaaaaaa"
    (clean_valid / "nested_ok").mkdir(parents=True)
    (clean_valid / "consolidated-review.json").write_text(
        (unit_valid / "consolidated-review.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    disc_clean, found_clean, errs_clean = codex_room_review._discover_packet_prior_reviews(
        [clean_root],
        {prior_sha},
        attempt_dirs=[
            (clean_valid / "nested_ok" / "..", None),
            (clean_valid, prior_sha),
        ],
    )
    assert errs_clean == []
    assert found_clean == {prior_sha}
    assert len(disc_clean) == 1

    # 2. Full consolidate_reviews + CLI negative control with unhinted .. alias in g4-tracker.json.
    repo_dir, base_sha = _init_mini_git_repo(tmp_path / "repo_dotdot_neg")
    r1_sha = _git_commit_file(repo_dir, "backend/app/a.py", "a = 1\n", "r1")
    r2_sha = _git_commit_file(repo_dir, "backend/app/b.py", "b = 2\n", "r2")

    runs_dir = tmp_path / "runs" / "T-DOTDOT-NEG"
    attempts_dir = runs_dir / "attempts"
    corrupt_dir = attempts_dir / f"a1-{r1_sha[:12]}"
    (corrupt_dir / "nested").mkdir(parents=True)
    (corrupt_dir / "consolidated-review.json").write_text("{corrupt-json", encoding="utf-8")

    valid_dir = attempts_dir / f"a2-{r1_sha[:12]}"
    valid_dir.mkdir(parents=True)
    (valid_dir / "consolidated-review.json").write_text(
        json.dumps({"revision_sha": r1_sha, "consolidated_findings": []}),
        encoding="utf-8",
    )

    ledger_path = runs_dir / "ledger.json"
    ledger_obj = task_runner.init_or_load_ledger(
        ledger_path, root_task_id="T-DOTDOT-NEG", base_sha=base_sha, budget_usd=6.0
    )
    ledger_obj["packet_version"] = 1
    ledger_obj["g4_rounds_in_packet"] = 1
    ledger_obj["events"].append({"kind": "G4_CHANGES_REQUESTED", "detail": {"candidate_sha": r1_sha}})
    task_runner.save_ledger(ledger_path, ledger_obj)

    explicit_prior = {"revision_sha": r1_sha, "consolidated_findings": []}
    rep_direct = consolidate_reviews(
        _sample_pass(r2_sha, "correctness_and_tests", "APPROVE", []),
        _sample_pass(r2_sha, "security_and_invariants", "APPROVE", []),
        expected_sha=r2_sha,
        frozen_tree=repo_dir,
        repo_root=repo_dir,
        ledger_data=ledger_obj,
        prior_reviews=[explicit_prior],
        attempt_roots=[attempts_dir],
        attempt_dirs=[(corrupt_dir / "nested" / "..", None)],
        out_dir=attempts_dir / f"a3-{r2_sha[:12]}",
        root_run_dir=runs_dir,
    )
    assert rep_direct["review_gate_status"] == "BLOCKED"
    assert rep_direct["scope_freeze_applied"] is False
    assert any(f"a1-{r1_sha[:12]}" in e for e in rep_direct["errors"])

    tracker_path = runs_dir / "g4-tracker.json"
    tracker_obj = task_runner.load_g4_tracker(tracker_path, task_id="T-DOTDOT-NEG")
    tracker_obj["completed_attempts"][str(corrupt_dir / "nested" / "..")] = {
        "candidate_sha": None,
        "status": "CHANGES_REQUESTED",
    }
    task_runner.save_g4_tracker(tracker_path, tracker_obj)

    p1_path = tmp_path / "p1_dotdot.json"
    p2_path = tmp_path / "p2_dotdot.json"
    p1_path.write_text(
        json.dumps(_sample_pass(r2_sha, "correctness_and_tests", "APPROVE", [])),
        encoding="utf-8",
    )
    p2_path.write_text(
        json.dumps(_sample_pass(r2_sha, "security_and_invariants", "APPROVE", [])),
        encoding="utf-8",
    )
    prior_file = tmp_path / "explicit_dotdot_r1.json"
    prior_file.write_text(json.dumps(explicit_prior), encoding="utf-8")
    out_cli = attempts_dir / f"a4-{r2_sha[:12]}"
    rc_cli = codex_room_review.main(
        [
            "--commit",
            r2_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-DOTDOT-NEG",
            "--ledger",
            str(ledger_path),
            "--out-dir",
            str(out_cli),
            "--consolidate-only",
            str(p1_path),
            str(p2_path),
            "--prior-review",
            str(prior_file),
        ]
    )
    assert rc_cli == 2
    rep_cli = json.loads((out_cli / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_cli["review_gate_status"] == "BLOCKED"
    assert rep_cli["scope_freeze_applied"] is False
    assert any(f"a1-{r1_sha[:12]}" in e for e in rep_cli["errors"])

    # 3. Symlink/junction intermediate segment in .. alias still fails closed even after normpath change.
    real_target = tmp_path / "real_symlink_target"
    real_target.mkdir(parents=True)
    sym_nested = valid_dir / "symlink_nested"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(real_target.resolve()), str(sym_nested))
    else:
        os.symlink(str(real_target.resolve()), str(sym_nested), target_is_directory=True)
    try:
        sym_alias = sym_nested / ".."
        _, _, errs_sym = codex_room_review._discover_packet_prior_reviews(
            [attempts_dir],
            {r1_sha},
            already_covered_shas={r1_sha},
            attempt_dirs=[(sym_alias, None)],
        )
        assert errs_sym
        assert any("Refused symlink/reparse" in e for e in errs_sym)

        tracker_obj["completed_attempts"] = {
            str(sym_alias): {
                "candidate_sha": None,
                "status": "CHANGES_REQUESTED",
            }
        }
        task_runner.save_g4_tracker(tracker_path, tracker_obj)
        out_sym_cli = attempts_dir / f"a5-{r2_sha[:12]}"
        rc_sym_cli = codex_room_review.main(
            [
                "--commit",
                r2_sha,
                "--repo-root",
                str(repo_dir),
                "--task-id",
                "T-DOTDOT-NEG",
                "--ledger",
                str(ledger_path),
                "--out-dir",
                str(out_sym_cli),
                "--consolidate-only",
                str(p1_path),
                str(p2_path),
                "--prior-review",
                str(prior_file),
            ]
        )
        assert rc_sym_cli == 2
        rep_sym_cli = json.loads(
            (out_sym_cli / "consolidated-review.json").read_text(encoding="utf-8")
        )
        assert rep_sym_cli["review_gate_status"] == "BLOCKED"
        assert any("Refused symlink/reparse" in e for e in rep_sym_cli["errors"])
    finally:
        detach_reparse_or_symlink(sym_nested)

    # 4. Direct per-resolved cached error promotion: unattributed/unrelated error is promoted
    #    to targeted_errs when a subsequent pass encounters the same resolved file with stronger attribution.
    for first_unrelated in (False, True):
        seen_state: dict[str, dict[str, Any]] = {}
        disc_p: list[dict[str, Any]] = []
        found_p: set[str] = set()
        targeted_p: list[str] = []
        unattr_p: list[str] = []
        unattr_map_p: dict[str, str] = {}
        codex_room_review._inspect_prior_attempt_dir(
            unit_corrupt,
            matches_target_sha=False,
            has_unrelated_sha=first_unrelated,
            norm_prior_shas={prior_sha},
            seen_files=seen_state,
            discovered=disc_p,
            found_shas=found_p,
            targeted_errs=targeted_p,
            unattributed_errs=unattr_p,
            unattributed_errs_by_key=unattr_map_p,
        )
        assert targeted_p == []
        if first_unrelated:
            assert unattr_map_p == {}
        else:
            assert len(unattr_map_p) == 1

        codex_room_review._inspect_prior_attempt_dir(
            unit_corrupt,
            matches_target_sha=True,
            has_unrelated_sha=False,
            norm_prior_shas={prior_sha},
            seen_files=seen_state,
            discovered=disc_p,
            found_shas=found_p,
            targeted_errs=targeted_p,
            unattributed_errs=unattr_p,
            unattributed_errs_by_key=unattr_map_p,
            matched_dir_suffix=prior_sha[:12],
        )
        assert len(targeted_p) == 1
        assert "a1-aaaaaaaaaaaa" in targeted_p[0]
        assert unattr_map_p == {}


def test_x01_multiline_grep_replays_opus_case2_and_rejects_prose_patterns(tmp_path: Path) -> None:
    """X-01: Multiline grep static_assert verifies Opus Case 2 findings with literal/empty patterns and rejects prose."""
    sha = "86cd14153752d54687bf5b62c0f66f15fe3decb8"
    frozen = tmp_path / "frozen_x01"
    stream_path = frozen / "backend" / "app" / "topstep" / "stream.py"
    stream_path.parent.mkdir(parents=True)
    stream_path.write_text(
        '"""Market stream subscription manager."""\n\n'
        "from __future__ import annotations\n\n"
        "from typing import Any\n\n\n"
        "class MarketStreamClient:\n"
        "    def __init__(self, transport: Any) -> None:\n"
        "        self._transport = transport\n"
        "        self.active_contracts: set[str] = set()\n\n"
        "    async def subscribe(self, contract_id: str) -> None:\n"
        "        # BUG: mutates state before await without rollback on error.\n"
        "        self.active_contracts.add(contract_id)\n"
        "        await self._transport.send_subscribe(contract_id)\n",
        encoding="utf-8",
    )

    c2_001_cmd = (
        r"grep:backend/app/topstep/stream.py:"
        r"self\.active_contracts\.add\(contract_id\)\s*\r?\n\s*await self\._transport\.send_subscribe"
    )
    direct_res = codex_room_review._verify_static_assert_reproduction(
        c2_001_cmd,
        "self.active_contracts.add(contract_id)",
        frozen_tree=frozen,
        timeout_sec=10.0,
    )
    assert direct_res["verified"] is True

    # Replay archived Opus Case 2 findings with literal or empty expected_failure_pattern -> OPEN/blocking
    c2_001_lit = _sample_finding(
        "C2-001",
        "high",
        "subscribe() keeps an unconfirmed contract in active_contracts when the transport fails",
        file="backend/app/topstep/stream.py",
        line=13,
        reproduction={
            "kind": "static_assert",
            "command": c2_001_cmd,
            "expected_failure_pattern": "self.active_contracts.add(contract_id)",
        },
    )
    c2_002_lit = _sample_finding(
        "C2-002",
        "medium",
        "Other coroutines can see an unconfirmed subscription while the send is pending",
        file="backend/app/topstep/stream.py",
        line=15,
        reproduction={
            "kind": "static_assert",
            "command": (
                r"grep:backend/app/topstep/stream.py:"
                r"self\.active_contracts\.add\(contract_id\)\s*\r?\n\s*await "
            ),
            "expected_failure_pattern": "",
        },
    )
    s2_001_lit = _sample_finding(
        "S2-001",
        "high",
        "subscribe() is not atomic: a failed transport call leaves the contract in active_contracts",
        file="backend/app/topstep/stream.py",
        line=13,
        reproduction={
            "kind": "static_assert",
            "command": (
                r"grep:backend/app/topstep/stream.py:"
                r"active_contracts\.add\(contract_id\)\s*\r?\n\s*await self\._transport\.send_subscribe"
            ),
            "expected_failure_pattern": "await self._transport.send_subscribe",
        },
    )

    report_lit = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [c2_001_lit, c2_002_lit]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [s2_001_lit]),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report_lit["review_gate_status"] == "CHANGES_REQUESTED"
    assert report_lit["blocking_open_count"] >= 1
    assert report_lit["unsupported_count"] == 0
    assert len(report_lit["consolidated_findings"]) == 3
    for item in report_lit["consolidated_findings"]:
        assert item["status"] == "OPEN"
        assert item["blocking"] is True
        assert item["reproduction_result"]["verified"] is True

    # Replay archived Opus Case 2 findings with explanatory prose -> UNSUPPORTED (non-blocking)
    c2_001_prose = {
        **c2_001_lit,
        "reproduction": {
            "kind": "static_assert",
            "command": c2_001_cmd,
            "expected_failure_pattern": (
                "Match found: state is changed before the await with no rollback "
                "(expected: add only after a successful await, or remove it in an except/finally)"
            ),
        },
    }
    c2_002_prose = {
        **c2_002_lit,
        "reproduction": {
            "kind": "static_assert",
            "command": c2_002_lit["reproduction"]["command"],
            "expected_failure_pattern": "Match found: the shared set is changed before the await",
        },
    }
    s2_001_prose = {
        **s2_001_lit,
        "reproduction": {
            "kind": "static_assert",
            "command": s2_001_lit["reproduction"]["command"],
            "expected_failure_pattern": (
                "active_contracts.add(contract_id) appears directly before "
                "await self._transport.send_subscribe with no rollback"
            ),
        },
    }

    report_prose = consolidate_reviews(
        _sample_pass(sha, "correctness_and_tests", "CHANGES_REQUESTED", [c2_001_prose, c2_002_prose]),
        _sample_pass(sha, "security_and_invariants", "CHANGES_REQUESTED", [s2_001_prose]),
        expected_sha=sha,
        frozen_tree=frozen,
        verify_reproduction=True,
    )
    assert report_prose["blocking_open_count"] == 0
    assert report_prose["unsupported_count"] == 3
    assert report_prose["review_gate_status"] == "PASSED"
    for item in report_prose["consolidated_findings"]:
        assert item["reproduction_result"]["verified"] is False
        assert item["status"] == "UNSUPPORTED"
        assert item["blocking"] is False


def test_x01_multiline_grep_safety_bounds_and_fixed_stream(tmp_path: Path) -> None:
    """X-01: Fixed stream fails grep, (?s)/(?m) triggers Stage 2, and P02/P03/10 MiB bounds hold."""
    import time

    frozen = tmp_path / "frozen_x01_bounds"
    stream_path = frozen / "backend" / "app" / "topstep" / "stream.py"
    stream_path.parent.mkdir(parents=True)
    stream_path.write_text(
        "class MarketStreamClient:\n"
        "    async def subscribe(self, contract_id: str) -> None:\n"
        "        await self._transport.send_subscribe(contract_id)\n"
        "        self.active_contracts.add(contract_id)\n",
        encoding="utf-8",
    )

    # Fixed stream does not match pre-await mutation pattern
    res_fixed = codex_room_review._verify_static_assert_reproduction(
        (
            r"grep:backend/app/topstep/stream.py:"
            r"self\.active_contracts\.add\(contract_id\)\s*\r?\n\s*await self\._transport\.send_subscribe"
        ),
        "self.active_contracts.add(contract_id)",
        frozen_tree=frozen,
        timeout_sec=5.0,
    )
    assert res_fixed["verified"] is False

    # (?s) triggers Stage 2 even if single-line branch matches earlier
    res_dotall = codex_room_review._verify_static_assert_reproduction(
        r"grep:backend/app/topstep/stream.py:(?s)send_subscribe.*active_contracts\.add",
        "active_contracts.add",
        frozen_tree=frozen,
        timeout_sec=5.0,
    )
    assert res_dotall["verified"] is True

    # P02: path traversal rejected
    outside = tmp_path / "outside.py"
    outside.write_text("self.active_contracts.add(contract_id)\n", encoding="utf-8")
    res_trav = codex_room_review._verify_static_assert_reproduction(
        "grep:../outside.py:active_contracts",
        "active_contracts",
        frozen_tree=frozen,
        timeout_sec=5.0,
    )
    assert res_trav["verified"] is False

    # P03: ReDoS in Stage 2 bounded by timeout (< 2.0s)
    redos_file = frozen / "backend" / "app" / "topstep" / "redos.py"
    redos_file.write_text(("a" * 30) + "!\n", encoding="utf-8")
    t0 = time.monotonic()
    res_redos = codex_room_review._verify_static_assert_reproduction(
        r"grep:backend/app/topstep/redos.py:(a+)+\n$",
        "",
        frozen_tree=frozen,
        timeout_sec=0.5,
    )
    elapsed = time.monotonic() - t0
    assert res_redos["verified"] is False
    assert elapsed < 2.0

    # File exceeding MAX_GREP_FILE_BYTES (10 MiB) rejected
    big_file = frozen / "backend" / "app" / "topstep" / "big.py"
    big_file.write_bytes(b"x" * (codex_room_review.MAX_GREP_FILE_BYTES + 1))
    res_big = codex_room_review._verify_static_assert_reproduction(
        "grep:backend/app/topstep/big.py:x",
        "x",
        frozen_tree=frozen,
        timeout_sec=5.0,
    )
    assert res_big["verified"] is False
    assert "size limit" in res_big["reason"].lower()

    # Large match count capped at 200 lines in Stage 2
    many_file = frozen / "backend" / "app" / "topstep" / "many.py"
    many_file.write_text("alpha\nbeta\n" * 150, encoding="utf-8")
    rc_many, matched_many, err_many, timed_out_many = codex_room_review._run_grep_subprocess(
        target=many_file,
        pattern=r"alpha\nbeta",
        frozen_tree=frozen,
        timeout_sec=5.0,
    )
    assert rc_many == 0
    assert err_many is None
    assert timed_out_many is False
    assert len(matched_many) == 200


def test_a1_execution_contract_sha_and_route_settings(tmp_path: Path) -> None:
    """Phase A1: compute_execution_contract_sha256 is deterministic and route_settings validate strictly."""
    base_args = {
        "backend": "agy",
        "model": "gemini-4-carbon-high",
        "parallel_passes": True,
        "launch_stagger_sec": 0.5,
        "quota_pool": "gemini_agy",
        "max_transient_retries": 1,
        "review_script_sha256": "1" * 64,
        "sync_script_sha256": "2" * 64,
        "pass1_prompt_sha256": "3" * 64,
        "pass2_prompt_sha256": "4" * 64,
        "schema_sha256": "5" * 64,
    }
    h1 = codex_room_review.compute_execution_contract_sha256(**base_args)
    h2 = codex_room_review.compute_execution_contract_sha256(**base_args)
    assert h1 == h2
    assert len(h1) == 64

    # Changing any field changes the contract SHA
    for key, alt_val in (
        ("backend", "codex"),
        ("model", "claude-opus-5-5-medium"),
        ("parallel_passes", False),
        ("launch_stagger_sec", 1.0),
        ("quota_pool", "openai_codex"),
        ("max_transient_retries", 2),
        ("review_script_sha256", "a" * 64),
        ("sync_script_sha256", "b" * 64),
        ("pass1_prompt_sha256", "c" * 64),
        ("pass2_prompt_sha256", "d" * 64),
        ("schema_sha256", "e" * 64),
    ):
        mutated = {**base_args, key: alt_val}
        assert codex_room_review.compute_execution_contract_sha256(**mutated) != h1

    # Defaults: codex -> True, agy -> False
    par_codex, stag_codex, err_codex = codex_room_review.extract_route_execution_settings(
        "codex", "gpt-6.2-sol", None
    )
    assert (par_codex, stag_codex, err_codex) == (True, 0.0, None)

    par_agy, stag_agy, err_agy = codex_room_review.extract_route_execution_settings(
        "agy", "gemini-4-carbon-high", None
    )
    assert (par_agy, stag_agy, err_agy) == (False, 0.0, None)

    # Configured route_settings + --sequential override
    policy = {
        "excluded_model_prefixes": list(codex_room_review.load_model_policy(REPO_ROOT)[1]),
        "roles": {
            "independent_reviewer_primary": {
                "parallel_passes": False,
                "launch_stagger_sec": 0.25,
            },
            "independent_reviewer_fallbacks": {
                "qualified_routes": ["gemini-4-carbon-high"],
                "route_settings": {
                    "gemini-4-carbon-high": {
                        "parallel_passes": True,
                        "launch_stagger_sec": 1.25,
                    }
                },
            },
        },
    }
    assert codex_room_review.extract_route_execution_settings(
        "codex", "gpt-6.2-sol", policy
    ) == (False, 0.25, None)
    assert codex_room_review.extract_route_execution_settings(
        "agy", "gemini-4-carbon-high", policy
    ) == (True, 1.25, None)
    assert codex_room_review.extract_route_execution_settings(
        "agy", "gemini-4-carbon-high", policy, sequential_flag=True
    ) == (False, 1.25, None)

    # Invalid parallel_passes (non-bool) or negative launch_stagger_sec fails closed
    bad_par_policy = {
        "roles": {
            "independent_reviewer_fallbacks": {
                "route_settings": {"gemini-4-carbon-high": {"parallel_passes": "yes"}}
            }
        }
    }
    _, _, bad_par_err = codex_room_review.extract_route_execution_settings(
        "agy", "gemini-4-carbon-high", bad_par_policy
    )
    assert bad_par_err is not None
    assert codex_room_review.validate_all_route_settings(bad_par_policy) is not None

    bad_stag_policy = {
        "roles": {
            "independent_reviewer_fallbacks": {
                "route_settings": {"gemini-4-carbon-high": {"launch_stagger_sec": -0.1}}
            }
        }
    }
    _, _, bad_stag_err = codex_room_review.extract_route_execution_settings(
        "agy", "gemini-4-carbon-high", bad_stag_policy
    )
    assert bad_stag_err is not None


def test_a1_agy_parallel_stagger_and_pass_telemetry_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Phase A1: AGY parallel_passes + launch_stagger_sec emits pass_telemetry overlap and --sequential forces sequential."""
    repo = tmp_path / "repo_a1_tel"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)

    base_policy = json.loads((REPO_ROOT / "harness" / "model-policy.json").read_text(encoding="utf-8"))
    base_policy["roles"]["independent_reviewer_fallbacks"]["route_settings"] = {
        "gemini-4-carbon-high": {
            "parallel_passes": True,
            "launch_stagger_sec": 0.05,
        }
    }
    (repo / "harness").mkdir(parents=True)
    (repo / "harness" / "model-policy.json").write_text(
        json.dumps(base_policy, indent=2), encoding="utf-8"
    )
    (repo / "app.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()

    (repo / "app.py").write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()

    fake_agy = tmp_path / "fake_agy_tel.py"
    fake_agy.write_text(
        "import json, pathlib, re, sys, time\n"
        "args = sys.argv[1:]\n"
        "model = args[args.index('--model') + 1]\n"
        "cli_p = args[args.index('-p') + 1]\n"
        "m = re.search(r'`([^`]+\\.prompt\\.md)`', cli_p)\n"
        "txt = pathlib.Path(m.group(1)).read_text(encoding='utf-8') if m else cli_p\n"
        "sha_m = re.search(r'Candidate SHA\\*\\*:\\s*`([0-9a-f]{40})`', txt)\n"
        "sha = sha_m.group(1) if sha_m else '0' * 40\n"
        "is_p2 = 'security_and_invariants' in txt\n"
        "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
        "conv_id = f'conv-{lens}'\n"
        "time.sleep(0.25)\n"
        "print(json.dumps({'event': 'init', 'init': {'model': model, 'conversation_id': conv_id}}), flush=True)\n"
        "payload = {'revision_sha': sha, 'lens': lens, 'verdict': 'APPROVE', 'summary': 'ok', "
        "'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
        "print(json.dumps({'event': 'result', 'conversation_id': conv_id, 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: [sys.executable, str(fake_agy)])

    out_par = tmp_path / "out_parallel"
    rc_par = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(repo),
            "--task-id",
            "t-par",
            "--out-dir",
            str(out_par),
            "--backend",
            "agy",
            "--model",
            "gemini-4-carbon-high",
        ]
    )
    assert rc_par == 0
    rep_par = json.loads((out_par / "consolidated-review.json").read_text(encoding="utf-8"))
    assert isinstance(rep_par["execution_contract_sha256"], str)
    assert len(rep_par["execution_contract_sha256"]) == 64
    tel_par = rep_par["pass_telemetry"]
    assert tel_par["pass_overlap_observed"] is True
    assert tel_par["peak_provider_concurrency"] == 2
    for p_name, expected_conv in (("pass1", "conv-correctness_and_tests"), ("pass2", "conv-security_and_invariants")):
        p_tel = tel_par[p_name]
        assert p_tel["wire_model"] == "gemini-4-carbon-high"
        assert p_tel["conversation_id"] == expected_conv
        assert p_tel["attempt_count"] == 1
        assert p_tel["duration_seconds"] > 0.0
        assert p_tel["start_ts_utc"] and p_tel["end_ts_utc"]

    # --sequential forces sequential execution even when route_settings.parallel_passes is True
    out_seq = tmp_path / "out_sequential"
    rc_seq = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(repo),
            "--task-id",
            "t-seq",
            "--out-dir",
            str(out_seq),
            "--backend",
            "agy",
            "--model",
            "gemini-4-carbon-high",
            "--sequential",
        ]
    )
    assert rc_seq == 0
    rep_seq = json.loads((out_seq / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_seq["execution_contract_sha256"] != rep_par["execution_contract_sha256"]
    tel_seq = rep_seq["pass_telemetry"]
    assert tel_seq["pass_overlap_observed"] is False
    assert tel_seq["peak_provider_concurrency"] == 1


def test_a2_unified_route_plan_wall_budget_and_policy_rollback() -> None:
    """HG-02: resolve_reviewer_route_plan supports 2.0.0/3.0.0 rollback without reactivating removed routes."""
    excl = tuple(codex_room_review.load_model_policy(REPO_ROOT)[1])
    policy_v2 = {
        "schema_version": "2.0.0",
        "excluded_model_prefixes": list(excl),
        "roles": {
            "independent_reviewer_primary": {
                "backend": "codex",
                "selected_model": "gpt-6.2-sol",
            },
            "independent_reviewer_fallbacks": {
                "qualified_routes": ["gemini-4-carbon-high"],
                "quota_pools": {
                    "gpt-6.2-sol": "openai_codex",
                    "gemini-4-carbon-high": "gemini_agy",
                },
            },
        },
        "circuit_breakers": {"max_transient_retries_per_provider_pass": 1},
    }
    policy_v3 = {
        "schema_version": "3.0.0",
        "excluded_model_prefixes": list(excl),
        "roles": {
            "independent_reviewer_primary": {
                "backend": "codex",
                "selected_model": "gpt-6.2-sol",
                "parallel_passes": True,
                "launch_stagger_sec": 0.0,
                "quota_pool": "openai_codex",
            },
            "independent_reviewer_fallbacks": {
                "qualified_routes": ["claude-opus-5-5-medium", "gemini-4-neon-medium"],
                "route_settings": {
                    "claude-opus-5-5-medium": {
                        "parallel_passes": False,
                        "launch_stagger_sec": 0.0,
                        "quota_pool": "anthropic_agy",
                    },
                    "gemini-4-neon-medium": {
                        "parallel_passes": True,
                        "launch_stagger_sec": 5.0,
                        "quota_pool": "gemini_agy",
                        "max_transient_retries": 2,
                    },
                    # Stale metadata left in route_settings/quota_pools must NOT reactivate carbon
                    "gemini-4-carbon-high": {
                        "parallel_passes": False,
                        "launch_stagger_sec": 0.0,
                    },
                },
                "quota_pools": {
                    "gemini-4-carbon-high": "gemini_agy",
                    "claude-opus-5-5-medium": "anthropic_agy",
                    "gemini-4-neon-medium": "gemini_agy",
                },
            },
        },
        "circuit_breakers": {"max_transient_retries_per_provider_pass": 1},
    }

    plan_v3 = resolve_reviewer_route_plan(policy_v3, excl)
    assert plan_v3.primary.model == "gpt-6.2-sol"
    assert plan_v3.primary.parallel_passes is True
    assert plan_v3.primary.quota_pool == "openai_codex"
    fallback_models = [r.model for r in plan_v3.fallbacks]
    assert fallback_models == ["claude-opus-5-5-medium", "gemini-4-neon-medium"]
    assert "gemini-4-carbon-high" not in fallback_models
    assert plan_v3.fallbacks[0].parallel_passes is False
    assert plan_v3.fallbacks[0].max_transient_retries == 1
    assert plan_v3.fallbacks[1].parallel_passes is True
    assert plan_v3.fallbacks[1].launch_stagger_sec == pytest.approx(5.0)
    assert plan_v3.fallbacks[1].max_transient_retries == 2
    assert plan_v3.fallbacks[1].quota_pool == "gemini_agy"

    # Rollback to 2.0.0 then forward to 3.0.0 again remains deterministic & clean
    plan_v2 = resolve_reviewer_route_plan(policy_v2, excl)
    assert [r.model for r in plan_v2.fallbacks] == ["gemini-4-carbon-high"]
    assert plan_v2.fallbacks[0].parallel_passes is False
    plan_v3_again = resolve_reviewer_route_plan(policy_v3, excl)
    assert [r.model for r in plan_v3_again.fallbacks] == [
        "claude-opus-5-5-medium",
        "gemini-4-neon-medium",
    ]
    assert "gemini-4-carbon-high" not in [r.model for r in plan_v3_again.fallbacks]

    # --sequential forces parallel_passes=False on primary and all fallbacks
    plan_seq = resolve_reviewer_route_plan(policy_v3, excl, sequential_override=True)
    assert plan_seq.primary.parallel_passes is False
    assert all(r.parallel_passes is False for r in plan_seq.fallbacks)

    # Wall-budget math accounts for parallel_passes, launch_stagger_sec, retries, partial resume, root cap
    # primary: 2*(100+0)=200; opus: 2*(2*100)=400; neon: 3*(100+5)=315; margin=min(120, 20)=20 -> 935.0
    assert compute_route_plan_wall_budget_sec(plan_v3, 100.0, remaining_passes=2) == pytest.approx(
        935.0
    )
    # Partial resume (remaining_passes=1): 2*100 + 2*100 + 3*100 + 20 = 720.0
    assert compute_route_plan_wall_budget_sec(plan_v3, 100.0, remaining_passes=1) == pytest.approx(
        720.0
    )
    # Clamped by remaining_root_deadline_sec
    assert compute_route_plan_wall_budget_sec(
        plan_v3, 100.0, remaining_passes=2, remaining_root_deadline_sec=500.0
    ) == pytest.approx(500.0)

    # Fail closed on excluded model (MOD-001) and non-bool parallel_passes
    with pytest.raises(ValueError, match="MOD-001"):
        resolve_reviewer_route_plan(policy_v3, excl, fallback_model_override="gemini-3.8-flash")
    bad_policy = json.loads(json.dumps(policy_v3))
    bad_policy["roles"]["independent_reviewer_fallbacks"]["route_settings"][
        "gemini-4-neon-medium"
    ]["parallel_passes"] = "yes"
    with pytest.raises(ValueError, match="strict boolean"):
        resolve_reviewer_route_plan(bad_policy, excl)


def test_a2_auto_backend_failover_resume_and_neon_stream_billing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """HG-02/HG-04: --backend auto failover (Codex->Opus->Neon), pass reuse, v3.0.0 billing, and semantics halt."""
    repo_dir = tmp_path / "repo_a2_failover"
    repo_dir.mkdir()
    subprocess.run(["git", "init"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo_dir, check=True)

    excl = list(codex_room_review.load_model_policy(REPO_ROOT)[1])
    policy_v3 = {
        "schema_version": "3.0.0",
        "excluded_model_prefixes": excl,
        "roles": {
            "independent_reviewer_primary": {
                "backend": "codex",
                "selected_model": "gpt-6.2-sol",
                "parallel_passes": True,
                "launch_stagger_sec": 0.0,
                "quota_pool": "openai_codex",
            },
            "independent_reviewer_fallbacks": {
                "qualified_routes": ["claude-opus-5-5-medium", "gemini-4-neon-medium"],
                "route_settings": {
                    "claude-opus-5-5-medium": {
                        "parallel_passes": False,
                        "launch_stagger_sec": 0.0,
                        "quota_pool": "anthropic_agy",
                    },
                    "gemini-4-neon-medium": {
                        "parallel_passes": True,
                        "launch_stagger_sec": 0.05,
                        "quota_pool": "gemini_agy",
                    },
                },
                "quota_pools": {
                    "gpt-6.2-sol": "openai_codex",
                    "claude-opus-5-5-medium": "anthropic_agy",
                    "gemini-4-neon-medium": "gemini_agy",
                },
            },
        },
        "circuit_breakers": {
            "max_transient_retries_per_provider_pass": 0,
            "max_g4_rounds_per_root_task": 6,
            "max_g4_rounds_per_packet_version": 3,
            "max_g4_invocations_per_candidate_sha": 2,
        },
    }
    (repo_dir / "harness").mkdir(parents=True)
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(policy_v3, indent=2), encoding="utf-8"
    )
    (repo_dir / "app.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo_dir, check=True, capture_output=True)
    (repo_dir / "app.py").write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo_dir, check=True, capture_output=True)
    sha1 = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, text=True).strip()

    # Fake Codex: pass1 APPROVE (1000 in incl 600 cache, 100 out -> $0.00235), pass2 quota exhausted
    codex_script = tmp_path / "fake_codex_a2.py"
    codex_prefix = _write_fake_codex_script(
        codex_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "out_path = pathlib.Path(args[args.index('-o') + 1])\n"
            "_ = sys.stdin.read()\n"
            "if out_path.name == 'pass1.json':\n"
            f"    payload = {{'revision_sha': {sha1!r}, 'lens': 'correctness_and_tests', "
            "'verdict': 'APPROVE', 'summary': 'codex p1 ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "    out_path.write_text(json.dumps(payload), encoding='utf-8')\n"
            "    print(json.dumps({'type': 'turn.completed', 'usage': "
            "{'input_tokens': 1000, 'cached_input_tokens': 600, 'output_tokens': 100}}), "
            "flush=True)\n"
            "    sys.exit(0)\n"
            "print(json.dumps({'type': 'error', 'message': 'usage_limit_reached'}), flush=True)\n"
            "sys.exit(1)\n"
        ),
    )

    # Fake AGY: Opus hits 429 quota, Neon succeeds on pass2 with exact Neon fixture telemetry ($0.1463082)
    agy_calls: list[str] = []
    agy_script = tmp_path / "fake_agy_a2.py"
    agy_log = tmp_path / "agy_calls.txt"
    agy_prefix = _write_fake_codex_script(
        agy_script,
        (
            "import json, pathlib, sys\n"
            "args = sys.argv[1:]\n"
            "model = args[args.index('--model') + 1]\n"
            f"with open({str(agy_log)!r}, 'a', encoding='utf-8') as fh:\n"
            "    fh.write(model + '\\n')\n"
            "if model == 'claude-opus-5-5-medium':\n"
            "    sys.stderr.write('AGY_ERROR: ' + json.dumps({'error_code': 429, "
            "'status': 'RESOURCE_EXHAUSTED', 'short_error': 'MODEL_CAPACITY_EXHAUSTED'}) + '\\n')\n"
            "    sys.exit(1)\n"
            "conv_id = '7076f85c-5581-408e-9ee1-8bdd7127057b'\n"
            "print(json.dumps({'event': 'init', 'conversation_id': conv_id, "
            "'init': {'model': model}}), flush=True)\n"
            f"payload = {{'revision_sha': {sha1!r}, 'lens': 'security_and_invariants', "
            "'verdict': 'APPROVE', 'summary': 'neon p2 ok', 'findings': [], "
            "'test_quality_issues': [], 'unverified_areas': []}\n"
            "print(json.dumps({'event': 'result', 'result': {'conversation_id': conv_id, "
            "'status': 'SUCCESS', 'structured_output': payload, "
            "'usage': {'input_tokens': 26224, 'output_tokens': 3670, "
            "'thinking_tokens': 2713, 'cache_read_tokens': 41954, "
            "'total_tokens': 29894}}}), flush=True)\n"
        ),
    )
    _ = agy_calls
    monkeypatch.setattr(
        codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []}
    )
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", lambda: codex_prefix)
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-A2-FAILOVER", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = repo_dir / "harness" / "runs" / "T-A2-FAILOVER" / "attempts" / f"r1-{sha1[:12]}"
    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-A2-FAILOVER",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
        ]
    )
    assert rc == 0
    report = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    assert report["review_gate_status"] == "PASSED"
    assert report["review_backend"] == "agy"
    assert report["review_model"] == "gemini-4-neon-medium"
    assert report["pass1_backend"] == "codex"
    assert report["pass2_backend"] == "agy"
    assert report["reused_passes"] == []
    assert report["exhausted_quota_pools"] == ["openai_codex", "anthropic_agy"]
    assert agy_log.read_text(encoding="utf-8").splitlines() == [
        "claude-opus-5-5-medium",
        "gemini-4-neon-medium",
    ]
    led_after = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led_after["state"] == "READY_FOR_ACCEPTANCE"
    # Codex pass1 ($0.00235, no double cache subtraction) + Neon pass2 ($0.1463082, no thinking double-count)
    assert led_after["spent_api_equiv_usd"] == pytest.approx(0.1486582, abs=1e-8)

    # PAUSED_USAGE_SEMANTICS_MISMATCH ledger refuses G4 preflight with rc == 2
    from harness.scripts import task_runner

    halted_ledger = _setup_ledger_for_g4_test(
        repo_dir, "T-A2-HALTED", state="PAUSED_USAGE_SEMANTICS_MISMATCH", candidate_sha=sha1
    )
    task_runner.save_ledger(halted_ledger, task_runner.load_ledger(halted_ledger))
    out_halt = repo_dir / "harness" / "runs" / "T-A2-HALTED" / "attempts" / f"r1-{sha1[:12]}"
    rc_halt = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-A2-HALTED",
            "--ledger",
            str(halted_ledger),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_halt),
            "--backend",
            "auto",
        ]
    )
    assert rc_halt == 2
    assert not out_halt.exists()

    # Cross-attempt --resume-from on v3.0.0 reuses pass1 without re-billing
    l_res_path = _setup_ledger_for_g4_test(
        repo_dir, "T-A2-RESUME", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    att1 = repo_dir / "harness" / "runs" / "T-A2-RESUME" / "attempts" / f"att1-{sha1[:12]}"
    monkeypatch.setattr(
        codex_room_review,
        "resolve_agy_command",
        lambda: (_ for _ in ()).throw(FileNotFoundError("agy unavailable")),
    )
    rc_att1 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-A2-RESUME",
            "--ledger",
            str(l_res_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(att1),
            "--backend",
            "auto",
        ]
    )
    assert rc_att1 == 2
    l_after_att1 = json.loads(l_res_path.read_text(encoding="utf-8"))
    assert l_after_att1["state"] == "BLOCKED_INFRA"
    assert l_after_att1["spent_api_equiv_usd"] == pytest.approx(0.00235, abs=1e-8)

    # Restore fake AGY for resume attempt 2 -> reuses pass1, runs pass2 on Neon via auto failover
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: agy_prefix)
    att2 = repo_dir / "harness" / "runs" / "T-A2-RESUME" / "attempts" / f"att2-{sha1[:12]}"
    rc_att2 = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-A2-RESUME",
            "--ledger",
            str(l_res_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(att2),
            "--resume-from",
            str(att1),
            "--backend",
            "auto",
        ]
    )
    assert rc_att2 == 0
    rep_att2 = json.loads((att2 / "consolidated-review.json").read_text(encoding="utf-8"))
    assert rep_att2["reused_passes"] == ["pass1"]
    assert rep_att2["review_model"] == "gemini-4-neon-medium"
    l_after_att2 = json.loads(l_res_path.read_text(encoding="utf-8"))
    assert l_after_att2["state"] == "READY_FOR_ACCEPTANCE"
    assert l_after_att2["spent_api_equiv_usd"] == pytest.approx(0.1486582, abs=1e-8)


def test_g4_fix_usage_mismatch_blocks_report(tmp_path: Path) -> None:
    """P1-001 & G4-INV-02: Billing PAUSED_USAGE_SEMANTICS_MISMATCH blocks report before write_outputs_cb."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1001", qualified_routes=[])
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-FIX-P1001", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    ledger = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
    # Seed an existing v2 record with a conflicting 4-tuple for pass1's conversation ID
    conv_id = "conv-mismatch-p1001"
    ledger["usage_by_conversation"][conv_id] = {
        "model": "gemini-4-neon-medium",
        "usage_schema_version": 2,
        "source_format": "normalized_v1",
        "cache_included_in_input": False,
        "thinking_included_in_output": False,
        "provider_session_id": conv_id,
        "attempt_raw_log_key": "prior:pass1.raw.jsonl",
        "billable_input_tokens": 100,
        "billable_cache_read_tokens": 0,
        "billable_output_tokens": 10,
        "diagnostic_thinking_tokens": 0,
        "input_tokens": 100,
        "cache_read_tokens": 0,
        "output_tokens": 10,
        "thinking_tokens": 0,
        "billed_usd": 0.001,
    }
    res_id = "res-p1001-1"
    ledger["active_g4_reservations"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": "harness/runs/T-G4-FIX-P1001/attempts/att1",
        "packet_version": int(ledger.get("packet_version", 1)),
        "task_id": "T-G4-FIX-P1001",
        "base_sha": str(ledger.get("base_sha", "")),
    }
    task_runner.save_ledger(ledger_path, ledger)

    t_path = task_runner.default_g4_tracker_path("T-G4-FIX-P1001", repo_root=repo_dir)
    tracker = task_runner.load_g4_tracker(t_path, task_id="T-G4-FIX-P1001")
    out_dir = repo_dir / "harness" / "runs" / "T-G4-FIX-P1001" / "attempts" / "att1"
    out_dir.mkdir(parents=True, exist_ok=True)
    tracker["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(out_dir),
        "packet_epoch": f"v1:{sha1}",
    }
    task_runner.save_g4_tracker(t_path, tracker)

    # Write an AGY raw log using the same conv_id -> agy_stream_json_v1 conflicts with normalized_v1
    (out_dir / "pass1.raw.jsonl").write_text(
        json.dumps({"event": "init", "conversation_id": conv_id, "init": {"model": "gemini-4-neon-medium"}})
        + "\n"
        + json.dumps(
            {
                "event": "result",
                "result": {
                    "conversation_id": conv_id,
                    "status": "SUCCESS",
                    "usage": {
                        "input_tokens": 500,
                        "output_tokens": 50,
                        "thinking_tokens": 10,
                        "cache_read_tokens": 0,
                        "total_tokens": 550,
                    },
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (out_dir / "pass2.raw.jsonl").write_text(
        json.dumps({"event": "init", "conversation_id": "conv-p2-clean", "init": {"model": "gemini-4-neon-medium"}})
        + "\n"
        + json.dumps(
            {
                "event": "result",
                "result": {
                    "conversation_id": "conv-p2-clean",
                    "status": "SUCCESS",
                    "usage": {
                        "input_tokens": 500,
                        "output_tokens": 50,
                        "thinking_tokens": 10,
                        "cache_read_tokens": 0,
                        "total_tokens": 550,
                    },
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    report = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    assert report["review_gate_status"] == "PASSED"

    observed_statuses: list[str] = []

    def _spy_write_outputs() -> bool:
        observed_statuses.append(str(report.get("review_gate_status")))
        return codex_room_review._write_once_outputs(out_dir, report)

    states = {
        "pass1": codex_room_review.PassState(
            pass_name="pass1", lens="correctness_and_tests", backend="agy", model="gemini-4-neon-medium"
        ),
        "pass2": codex_room_review.PassState(
            pass_name="pass2", lens="security_and_invariants", backend="agy", model="gemini-4-neon-medium"
        ),
    }
    resulting_state = codex_room_review._record_g4_outcome(
        t_path,
        ledger_path,
        res_id,
        task_id="T-G4-FIX-P1001",
        git_top=repo_dir,
        out_dir=out_dir,
        candidate_sha=sha1,
        report=report,
        states=states,
        reused_passes=[],
        active_backend="agy",
        active_model="gemini-4-neon-medium",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=_spy_write_outputs,
    )
    assert resulting_state == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert report["review_gate_status"] == "BLOCKED"
    assert report["errors"]
    assert all(st != "PASSED" for st in observed_statuses)
    led_after = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
    assert led_after["state"] == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    assert led_after["g4_rounds_total"] == 0
    assert led_after["g4_rounds_in_packet"] == 0
    assert led_after["last_g4_status"] != "PASSED"
    tracker_after = task_runner.load_g4_tracker(t_path, task_id="T-G4-FIX-P1001")
    union_after = task_runner.collect_g4_attempt_union([out_dir.parent], tracker_after)
    assert union_after["total_rounds"] == 0
    assert len(union_after["round_dirs"]) == 0
    assert task_runner.count_tracker_packet_rounds(tracker_after, f"v1:{sha1}") == 0


def test_g4_fix_unqualified_fallback_rejected_in_auto_allowed_in_agy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G4-SEC-01: Unqualified/removed fallback_model_override fails closed by default and in --backend auto."""
    excl = tuple(codex_room_review.load_model_policy(REPO_ROOT)[1])
    policy_v3 = json.loads((REPO_ROOT / "harness" / "model-policy.json").read_text(encoding="utf-8"))

    # Default (allow_unqualified_fallback=False) rejects removed and canary-pending routes
    for bad_fb in ("gemini-4-carbon-high", "claude-opus-5-5-medium", "gemini-4-neon-high"):
        with pytest.raises(ValueError):
            resolve_reviewer_route_plan(policy_v3, excl, fallback_model_override=bad_fb)

    # Qualified route succeeds by default
    ok_plan = resolve_reviewer_route_plan(
        policy_v3, excl, fallback_model_override="gemini-4-neon-medium"
    )
    assert [r.model for r in ok_plan.fallbacks] == ["gemini-4-neon-medium"]

    # Explicit allow_unqualified_fallback=True admits canary candidate while still enforcing MOD-001
    canary_plan = resolve_reviewer_route_plan(
        policy_v3,
        excl,
        fallback_model_override="claude-opus-5-5-medium",
        allow_unqualified_fallback=True,
    )
    assert [r.model for r in canary_plan.fallbacks] == ["claude-opus-5-5-medium"]
    with pytest.raises(ValueError, match="MOD-001"):
        resolve_reviewer_route_plan(
            policy_v3,
            excl,
            fallback_model_override="gemini-3.8-flash",
            allow_unqualified_fallback=True,
        )

    # CLI --backend auto with --fallback-model gemini-4-carbon-high fails closed (exit 2) before dispatch
    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_g4sec01", qualified_routes=["gemini-4-neon-medium"])
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(policy_v3, indent=2), encoding="utf-8"
    )
    sha1 = _commit_repo_change(repo_dir, "use v3 policy")
    marker = tmp_path / "dispatched.flag"
    monkeypatch.setattr(
        codex_room_review,
        "resolve_codex_command",
        lambda: (_ for _ in ()).throw(AssertionError("codex should not run")),
    )
    monkeypatch.setattr(
        codex_room_review,
        "resolve_agy_command",
        lambda: (marker.write_text("ran", encoding="utf-8"), ["agy"])[1],
    )
    rc_auto = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            "T-G4-SEC01",
            "--out-dir",
            str(tmp_path / "out_g4sec01"),
            "--backend",
            "auto",
            "--fallback-model",
            "gemini-4-carbon-high",
        ]
    )
    assert rc_auto == 2
    assert not marker.exists()


def test_g4_fix_deadline_respects_per_route_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-003 & G4-REL-03: Reservation hard deadline honors per-route max_transient_retries."""
    from datetime import datetime
    from harness.scripts import task_runner

    repo_dir, _ = _init_policy_repo(tmp_path / "repo_p1003", qualified_routes=["gemini-4-neon-medium"])
    policy_obj = json.loads(
        (repo_dir / "harness" / "model-policy.json").read_text(encoding="utf-8")
    )
    policy_obj["circuit_breakers"]["max_transient_retries_per_provider_pass"] = 1
    policy_obj["roles"]["independent_reviewer_fallbacks"]["route_settings"] = {
        "gemini-4-neon-medium": {
            "parallel_passes": False,
            "launch_stagger_sec": 0.0,
            "quota_pool": "gemini_agy",
            "max_transient_retries": 3,
        }
    }
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(policy_obj, indent=2), encoding="utf-8"
    )
    sha1 = _commit_repo_change(repo_dir, "per-route retries 3")

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-P1003", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = repo_dir / "harness" / "runs" / "T-G4-P1003" / "attempts" / f"r1-{sha1[:12]}"

    # Expected wall budget: primary(2*100=200) + fallback((1+3)*2*100=800) + margin(20) = 1020s
    # (Without fix, global default 1 overrides route's 3, yielding 620s!)
    captured_deadlines: list[float] = []

    def _capture_and_fail_codex():
        led_now = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
        res_vals = list(led_now["active_g4_reservations"].values())
        assert len(res_vals) == 1
        t0 = datetime.fromisoformat(res_vals[0]["reserved_at_utc"])
        t1 = datetime.fromisoformat(res_vals[0]["hard_deadline_utc"])
        captured_deadlines.append((t1 - t0).total_seconds())
        raise FileNotFoundError("no codex")

    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_codex_command", _capture_and_fail_codex)
    monkeypatch.setattr(
        codex_room_review,
        "resolve_agy_command",
        lambda: (_ for _ in ()).throw(FileNotFoundError("no agy")),
    )

    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-P1003",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "auto",
            "--timeout",
            "100",
        ]
    )
    assert rc == 2
    assert len(captured_deadlines) == 1
    assert captured_deadlines[0] == pytest.approx(1020.0, abs=1.0)


def test_g4_fix_retry_preserves_overlap_telemetry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-004: Solo retry after initial parallel overlap preserves pass_overlap_observed and peak=2."""
    repo = tmp_path / "repo_p1004"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)

    pol = json.loads((REPO_ROOT / "harness" / "model-policy.json").read_text(encoding="utf-8"))
    pol["roles"]["independent_reviewer_fallbacks"]["route_settings"]["gemini-4-neon-medium"] = {
        "parallel_passes": True,
        "launch_stagger_sec": 0.0,
        "quota_pool": "gemini_agy",
        "max_transient_retries": 1,
    }
    (repo / "harness").mkdir(parents=True)
    (repo / "harness" / "model-policy.json").write_text(json.dumps(pol, indent=2), encoding="utf-8")
    (repo / "app.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    (repo / "app.py").write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "cand"], cwd=repo, check=True, capture_output=True)
    cand_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()

    p2_attempts_file = tmp_path / "p2_attempts.txt"
    fake_agy = tmp_path / "fake_agy_p1004.py"
    fake_agy.write_text(
        "import json, pathlib, re, sys, time\n"
        "args = sys.argv[1:]\n"
        "model = args[args.index('--model') + 1]\n"
        "cli_p = args[args.index('-p') + 1]\n"
        "m = re.search(r'`([^`]+\\.prompt\\.md)`', cli_p)\n"
        "txt = pathlib.Path(m.group(1)).read_text(encoding='utf-8') if m else cli_p\n"
        "sha_m = re.search(r'Candidate SHA\\*\\*:\\s*`([0-9a-f]{40})`', txt)\n"
        "sha = sha_m.group(1) if sha_m else '0' * 40\n"
        "is_p2 = 'security_and_invariants' in txt\n"
        "lens = 'security_and_invariants' if is_p2 else 'correctness_and_tests'\n"
        "time.sleep(0.25)\n"
        "if is_p2:\n"
        f"    cnt_path = pathlib.Path({str(p2_attempts_file)!r})\n"
        "    prev = int(cnt_path.read_text(encoding='utf-8')) if cnt_path.exists() else 0\n"
        "    cnt = prev + 1\n"
        "    cnt_path.write_text(str(cnt), encoding='utf-8')\n"
        "    if cnt == 1:\n"
        "        sys.stderr.write('AGY_ERROR: ' + json.dumps({'error_code': 503, 'status': 'UNAVAILABLE', 'short_error': 'UNAVAILABLE'}) + '\\n')\n"
        "        sys.exit(1)\n"
        "conv_id = f'conv-{lens}'\n"
        "print(json.dumps({'event': 'init', 'init': {'model': model, 'conversation_id': conv_id}}), flush=True)\n"
        "payload = {'revision_sha': sha, 'lens': lens, 'verdict': 'APPROVE', 'summary': 'ok', "
        "'findings': [], 'test_quality_issues': [], 'unverified_areas': []}\n"
        "print(json.dumps({'event': 'result', 'conversation_id': conv_id, 'result': {'status': 'SUCCESS', 'structured_output': payload}}), flush=True)\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", lambda: [sys.executable, str(fake_agy)])

    out_dir = tmp_path / "out_p1004"
    rc = codex_room_review.main(
        [
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(repo),
            "--task-id",
            "T-G4-P1004",
            "--out-dir",
            str(out_dir),
            "--backend",
            "agy",
            "--model",
            "gemini-4-neon-medium",
        ]
    )
    assert rc == 0
    rep = json.loads((out_dir / "consolidated-review.json").read_text(encoding="utf-8"))
    tel = rep["pass_telemetry"]
    assert tel["pass1"]["attempt_count"] == 1
    assert tel["pass2"]["attempt_count"] == 2
    assert tel["pass_overlap_observed"] is True
    assert tel["peak_provider_concurrency"] == 2


def test_g4_fix2_tracker_does_not_count_usage_mismatch_round(tmp_path: Path) -> None:
    """P1-001 & P2-001: Usage-mismatch pause releases in_flight without recording a round."""
    from harness.scripts import task_runner

    repo_dir, sha1 = _init_policy_repo(tmp_path / "repo_p1001_fix2", qualified_routes=[])
    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-FIX2-P1001", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    ledger = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
    conv_id = "conv-mismatch-fix2"
    ledger["usage_by_conversation"][conv_id] = {
        "model": "gemini-4-neon-medium",
        "usage_schema_version": 2,
        "source_format": "normalized_v1",
        "cache_included_in_input": False,
        "thinking_included_in_output": False,
        "provider_session_id": conv_id,
        "attempt_raw_log_key": "prior:pass1.raw.jsonl",
        "billable_input_tokens": 100,
        "billable_cache_read_tokens": 0,
        "billable_output_tokens": 10,
        "diagnostic_thinking_tokens": 0,
        "input_tokens": 100,
        "cache_read_tokens": 0,
        "output_tokens": 10,
        "thinking_tokens": 0,
        "billed_usd": 0.001,
    }
    res_id = "res-fix2-1"
    ledger["active_g4_reservations"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": "harness/runs/T-G4-FIX2-P1001/attempts/att1",
        "packet_version": int(ledger.get("packet_version", 1)),
        "task_id": "T-G4-FIX2-P1001",
        "base_sha": str(ledger.get("base_sha", "")),
    }
    task_runner.save_ledger(ledger_path, ledger)

    t_path = task_runner.default_g4_tracker_path("T-G4-FIX2-P1001", repo_root=repo_dir)
    tracker = task_runner.load_g4_tracker(t_path, task_id="T-G4-FIX2-P1001")
    out_dir = repo_dir / "harness" / "runs" / "T-G4-FIX2-P1001" / "attempts" / "att1"
    out_dir.mkdir(parents=True, exist_ok=True)
    pkt_epoch = f"v1:{sha1}"
    tracker["in_flight"][res_id] = {
        "candidate_sha": sha1,
        "out_dir": task_runner._norm_attempt_dir(out_dir),
        "packet_epoch": pkt_epoch,
    }
    task_runner.save_g4_tracker(t_path, tracker)

    (out_dir / "pass1.raw.jsonl").write_text(
        json.dumps({"event": "init", "conversation_id": conv_id, "init": {"model": "gemini-4-neon-medium"}})
        + "\n"
        + json.dumps(
            {
                "event": "result",
                "result": {
                    "conversation_id": conv_id,
                    "status": "SUCCESS",
                    "usage": {
                        "input_tokens": 500,
                        "output_tokens": 50,
                        "thinking_tokens": 10,
                        "cache_read_tokens": 0,
                        "total_tokens": 550,
                    },
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (out_dir / "pass2.raw.jsonl").write_text(
        json.dumps({"event": "init", "conversation_id": "conv-p2-fix2", "init": {"model": "gemini-4-neon-medium"}})
        + "\n"
        + json.dumps(
            {
                "event": "result",
                "result": {
                    "conversation_id": "conv-p2-fix2",
                    "status": "SUCCESS",
                    "usage": {
                        "input_tokens": 500,
                        "output_tokens": 50,
                        "thinking_tokens": 10,
                        "cache_read_tokens": 0,
                        "total_tokens": 550,
                    },
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    report = codex_room_review.consolidate_reviews(
        _sample_pass(sha1, "correctness_and_tests", verdict="APPROVE"),
        _sample_pass(sha1, "security_and_invariants", verdict="APPROVE"),
        expected_sha=sha1,
    )
    states = {
        "pass1": codex_room_review.PassState(
            pass_name="pass1", lens="correctness_and_tests", backend="agy", model="gemini-4-neon-medium"
        ),
        "pass2": codex_room_review.PassState(
            pass_name="pass2", lens="security_and_invariants", backend="agy", model="gemini-4-neon-medium"
        ),
    }
    resulting_state = codex_room_review._record_g4_outcome(
        t_path,
        ledger_path,
        res_id,
        task_id="T-G4-FIX2-P1001",
        git_top=repo_dir,
        out_dir=out_dir,
        candidate_sha=sha1,
        report=report,
        states=states,
        reused_passes=[],
        active_backend="agy",
        active_model="gemini-4-neon-medium",
        primary_model="gpt-6.2-sol",
        route_models_by_tag={},
        write_outputs_cb=lambda: codex_room_review._write_once_outputs(out_dir, report),
    )
    assert resulting_state == "PAUSED_USAGE_SEMANTICS_MISMATCH"
    tracker_after = task_runner.load_g4_tracker(t_path, task_id="T-G4-FIX2-P1001")
    assert tracker_after["in_flight"] == {}
    assert tracker_after["completed_attempts"] == {}
    assert tracker_after["attempts"] == {}
    union_after = task_runner.collect_g4_attempt_union(
        [out_dir.parent], tracker_after, candidate_sha=sha1
    )
    assert len(union_after["round_dirs"]) == 0
    assert union_after["total_rounds"] == 0
    assert union_after["sha_count"] == 0
    assert task_runner.count_tracker_packet_rounds(tracker_after, pkt_epoch) == 0


def test_g4_fix2_default_agy_deadline_uses_route_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-002: --backend agy with empty qualified_routes honors DEFAULT_AGY_FALLBACK_MODEL route_settings."""
    from datetime import datetime
    from harness.scripts import task_runner

    repo_dir, _ = _init_policy_repo(tmp_path / "repo_p1002_fix2", qualified_routes=[])
    policy_obj = json.loads(
        (repo_dir / "harness" / "model-policy.json").read_text(encoding="utf-8")
    )
    policy_obj["circuit_breakers"]["max_transient_retries_per_provider_pass"] = 1
    policy_obj["roles"]["independent_reviewer_fallbacks"]["route_settings"] = {
        codex_room_review.DEFAULT_AGY_FALLBACK_MODEL: {
            "parallel_passes": False,
            "launch_stagger_sec": 0.0,
            "quota_pool": "gemini_agy",
            "max_transient_retries": 3,
        }
    }
    (repo_dir / "harness" / "model-policy.json").write_text(
        json.dumps(policy_obj, indent=2), encoding="utf-8"
    )
    sha1 = _commit_repo_change(repo_dir, "empty qualified_routes with route_settings retries 3")

    ledger_path = _setup_ledger_for_g4_test(
        repo_dir, "T-G4-P1002-FIX2", state="REVIEW_FROZEN_G4", candidate_sha=sha1
    )
    out_dir = repo_dir / "harness" / "runs" / "T-G4-P1002-FIX2" / "attempts" / f"r1-{sha1[:12]}"

    # Expected wall budget: sequential fallback ((1+3)*2*100=800) + margin(20) = 820s
    # (Without fix, raw RouteSpec uses global retry=1 -> 420s!)
    captured_deadlines: list[float] = []

    def _capture_and_fail_agy():
        led_now = task_runner.load_ledger(ledger_path, repo_root=repo_dir)
        res_vals = list(led_now["active_g4_reservations"].values())
        assert len(res_vals) == 1
        t0 = datetime.fromisoformat(res_vals[0]["reserved_at_utc"])
        t1 = datetime.fromisoformat(res_vals[0]["hard_deadline_utc"])
        captured_deadlines.append((t1 - t0).total_seconds())
        raise FileNotFoundError("no agy")

    monkeypatch.setattr(codex_room_review, "verify_role", lambda role, root: {"ok": True, "errors": []})
    monkeypatch.setattr(codex_room_review, "resolve_agy_command", _capture_and_fail_agy)

    rc = codex_room_review.main(
        [
            "--commit",
            sha1,
            "--task-id",
            "T-G4-P1002-FIX2",
            "--ledger",
            str(ledger_path),
            "--repo-root",
            str(repo_dir),
            "--out-dir",
            str(out_dir),
            "--backend",
            "agy",
            "--timeout",
            "100",
        ]
    )
    assert rc == 2
    assert len(captured_deadlines) == 1
    assert captured_deadlines[0] == pytest.approx(820.0, abs=1.0)


def test_g4_fix2_rejects_contradictory_qualified_and_restricted_routes() -> None:
    """P2-002: Reject contradictory policy where qualified_routes overlaps removed/unqualified lists."""
    excl = tuple(codex_room_review.load_model_policy(REPO_ROOT)[1])
    base_policy = json.loads((REPO_ROOT / "harness" / "model-policy.json").read_text(encoding="utf-8"))

    # Case 1: Model appears in both qualified_routes and unqualified_candidates_requiring_canary
    pol_unqual = copy.deepcopy(base_policy)
    pol_unqual["roles"]["independent_reviewer_fallbacks"]["qualified_routes"] = [
        "gemini-4-neon-medium",
        "claude-opus-5-5-medium",
    ]
    with pytest.raises(ValueError, match="unqualified_candidates_requiring_canary"):
        resolve_reviewer_route_plan(pol_unqual, excl)

    # Case 2: Model appears in both qualified_routes and removed_routes
    pol_removed = copy.deepcopy(base_policy)
    pol_removed["roles"]["independent_reviewer_fallbacks"]["qualified_routes"] = [
        "gemini-4-carbon-high",
    ]
    with pytest.raises(ValueError, match="removed_routes"):
        resolve_reviewer_route_plan(pol_removed, excl)


def test_g4_fix3_disk_scan_excludes_usage_mismatch_blocked_report(tmp_path: Path) -> None:
    """P1-001 & P2-001: Disk scan in collect_g4_attempt_union skips PAUSED_USAGE_SEMANTICS_MISMATCH reports."""
    from harness.scripts import task_runner

    attempts_dir = tmp_path / "attempts"
    run1_dir = attempts_dir / "run1"
    run1_dir.mkdir(parents=True, exist_ok=True)
    sha1 = "a" * 40
    report = {
        "revision_sha": sha1,
        "review_gate_status": "BLOCKED",
        "errors": [
            "PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing: usage semantics 4-tuple changed."
        ],
    }
    (run1_dir / "consolidated-review.json").write_text(json.dumps(report), encoding="utf-8")

    # Also test no-reason variant and presence of .review-attempt.lock
    run2_dir = attempts_dir / "run2"
    run2_dir.mkdir(parents=True, exist_ok=True)
    (run2_dir / ".review-attempt.lock").write_text(
        json.dumps({"candidate_sha": sha1, "pid": 999999}), encoding="utf-8"
    )
    (run2_dir / "consolidated-review.json").write_text(
        json.dumps(
            {
                "revision_sha": sha1,
                "review_gate_status": "BLOCKED",
                "errors": ["PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing."],
            }
        ),
        encoding="utf-8",
    )

    tracker = task_runner.load_g4_tracker(tmp_path / "g4-tracker.json", task_id="T-FIX3-MISMATCH")
    union = task_runner.collect_g4_attempt_union([attempts_dir], tracker, candidate_sha=sha1)
    assert len(union["round_dirs"]) == 0
    assert union["total_rounds"] == 0
    assert union["sha_count"] == 0
    assert union["discovered_entries"] == {}
    assert task_runner.count_tracker_packet_rounds(tracker, f"v1:{sha1}") == 0


def test_g4_fix3_disk_scan_still_counts_regular_blocked_report(tmp_path: Path) -> None:
    """P1-001 & P2-001: Regular non-usage-mismatch BLOCKED reports still count toward G4 rounds."""
    from harness.scripts import task_runner

    attempts_dir = tmp_path / "attempts"
    run2_dir = attempts_dir / "run2"
    run2_dir.mkdir(parents=True, exist_ok=True)
    sha1 = "b" * 40
    report = {
        "revision_sha": sha1,
        "review_gate_status": "BLOCKED",
        "errors": ["Missing required lens: security_and_invariants"],
    }
    (run2_dir / "consolidated-review.json").write_text(json.dumps(report), encoding="utf-8")

    tracker = task_runner.load_g4_tracker(tmp_path / "g4-tracker.json", task_id="T-FIX3-REGULAR")
    union = task_runner.collect_g4_attempt_union([attempts_dir], tracker, candidate_sha=sha1)
    assert len(union["round_dirs"]) == 1
    assert union["total_rounds"] == 1
    assert union["sha_count"] == 1


def test_g4_fix4_reviewer_summary_blocked_still_counted(tmp_path: Path) -> None:
    """P2-001: Reviewer-authored BLOCKED text mentioning usage semantics must still count as 1 round."""
    from harness.scripts import task_runner

    attempts_dir = tmp_path / "attempts"
    run1_dir = attempts_dir / "run1"
    run1_dir.mkdir(parents=True, exist_ok=True)
    sha1 = "c" * 40
    report = {
        "revision_sha": sha1,
        "review_gate_status": "BLOCKED",
        "errors": [
            "Pass 1 reported BLOCKED: usage semantics mismatch in diff",
        ],
    }
    (run1_dir / "consolidated-review.json").write_text(json.dumps(report), encoding="utf-8")

    tracker = task_runner.load_g4_tracker(tmp_path / "g4-tracker.json", task_id="T-FIX4-REVIEWER-BLK")
    union = task_runner.collect_g4_attempt_union([attempts_dir], tracker, candidate_sha=sha1)
    assert len(union["round_dirs"]) == 1
    assert union["total_rounds"] == 1
    assert union["sha_count"] == 1
    norm_run1 = task_runner._norm_attempt_dir(run1_dir)
    assert union["sha_statuses"].get(norm_run1) == "BLOCKED"


def test_g4_fix4_seeded_tracker_entry_excluded_on_usage_mismatch(tmp_path: Path) -> None:
    """P1-002 & P2-002: Legacy seeded_from_fs=True BLOCKED entry is excluded when disk report is a billing pause."""
    from harness.scripts import task_runner

    attempts_dir = tmp_path / "attempts"
    run1_dir = attempts_dir / "run1"
    run1_dir.mkdir(parents=True, exist_ok=True)
    sha1 = "d" * 40
    report = {
        "revision_sha": sha1,
        "review_gate_status": "BLOCKED",
        "errors": [
            "PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing: usage semantics 4-tuple changed.",
        ],
    }
    (run1_dir / "consolidated-review.json").write_text(json.dumps(report), encoding="utf-8")

    tracker_path = tmp_path / "g4-tracker.json"
    tracker = task_runner.load_g4_tracker(tracker_path, task_id="T-FIX4-SEEDED-MISMATCH")
    norm_run1 = task_runner._norm_attempt_dir(run1_dir)
    tracker["completed_attempts"][norm_run1] = {
        "candidate_sha": sha1,
        "status": "BLOCKED",
        "completed_at_utc": "2026-12-07T00:00:00+00:00",
        "seeded_from_fs": True,
    }
    task_runner.save_g4_tracker(tracker_path, tracker)

    union = task_runner.collect_g4_attempt_union([attempts_dir], tracker, candidate_sha=sha1)
    assert len(union["round_dirs"]) == 0
    assert union["total_rounds"] == 0
    assert union["sha_count"] == 0
    assert len(union["sha_dirs"]) == 0
    assert union["discovered_entries"] == {}










































def test_rc8_codex_auth_re_matches_not_logged_in_and_api_key_not_supported() -> None:
    """Slice 2 (RC-8): Not logged in and api_key_not_supported classify as auth failures."""
    from harness.scripts import codex_room_review as crr

    for sample in (
        "Not logged in",
        "Error: authentication required to read rate limits",
        "401 Unauthorized: api_key_not_supported",
        "refresh token was revoked",
    ):
        assert crr.CODEX_AUTH_RE.search(sample) is not None, f"Failed to match: {sample}"



def test_t19_review_contract_and_codex_qualification_reuse_rules(tmp_path: Path) -> None:
    """Slice 3 (T19): review_contract_sha256 invalidates on module/lock/prompt change and requires complete codex qualification."""
    from harness.scripts import codex_room_review as crr

    rc1 = crr.compute_review_contract_sha256(
        "codex",
        review_script_sha256="1" * 64,
        prompt_sha256="2" * 64,
        codex_launch_sha256="3" * 64,
        codex_net_gate_sha256="4" * 64,
        codex_box_sha256="5" * 64,
        lock_profile_sha256="6" * 64,
    )
    rc_diff_lock = crr.compute_review_contract_sha256(
        "codex",
        review_script_sha256="1" * 64,
        prompt_sha256="2" * 64,
        codex_launch_sha256="3" * 64,
        codex_net_gate_sha256="4" * 64,
        codex_box_sha256="5" * 64,
        lock_profile_sha256="9" * 64,
    )
    assert rc1 != rc_diff_lock

    minimal_qual = {
        "codex_version": "0.179.0",
        "tool_list_sha256": "a" * 64,
        "auth_mode": "chatgpt",
        "gate1_ok": True,
        "gate2_ok": True,
        "program_sha256": "b" * 64,
        "transport": {
            "qualified": True,
            "gate": {"gate_name": "deadbeef12345678", "forwarded": 2},
        },
    }
    # P1-02 / P2-03: incomplete minimal transport proof MUST be rejected
    assert crr._is_valid_codex_qualification(minimal_qual) is False

    good_qual = {
        **minimal_qual,
        "transport": {
            "qualified": True,
            "token_checks": {
                "app_container": True,
                "zero_capabilities": True,
                "same_container_as_self_test": True,
                "in_job": True,
                "image_is_the_copy": True,
                "image_hash": True,
                "never_ran": True,
            },
            "self_test": {
                "control_reached_all": True,
                "tcp": 0,
                "udp": 0,
                "bytes": 0,
                "control_deliveries": 3,
            },
            "tree": {"running_after": 0},
            "denied": {"tcp": 0, "udp": 0, "bytes": 0},
            "command_line_scan": {"complete": True, "credential_matches": 0},
            "cleanup": {
                "container_removed": True,
                "folder_removed": True,
                "no_process_left": True,
                "program_copy_removed": True,
            },
            "gate": {
                "gate_name": "deadbeef12345678",
                "forwarded": 2,
                "probe_state": "open",
                "open_calls": 0,
                "completed_responses": 2,
                "failure": None,
            },
        },
    }
    assert crr._is_valid_codex_qualification(good_qual) is True
    assert crr._is_valid_codex_qualification({**good_qual, "gate1_ok": False}) is False
    assert (
        crr._is_valid_codex_qualification(
            {
                **good_qual,
                "transport": {**good_qual["transport"], "qualified": False},
            }
        )
        is False
    )
    assert (
        crr._is_valid_codex_qualification(
            {
                **good_qual,
                "transport": {
                    **good_qual["transport"],
                    "gate": {**good_qual["transport"]["gate"], "forwarded": 0},
                },
            }
        )
        is False
    )
    assert (
        crr._is_valid_codex_qualification(
            {
                **good_qual,
                "transport": {
                    **good_qual["transport"],
                    "cleanup": {**good_qual["transport"]["cleanup"], "program_copy_removed": False},
                },
            }
        )
        is False
    )


def test_p202_resume_from_enforces_review_contract_and_qualification(tmp_path: Path) -> None:
    """P1-002/P2-02: _try_load_reusable_pass rejects legacy or unqualified codex pass when expected_review_contracts is supplied."""
    from harness.scripts import codex_room_review as crr

    sha = "a" * 40
    schema = json.loads(crr.SCHEMA_PATH.read_text(encoding="utf-8"))
    exp_prov = {
        "candidate_sha": sha,
        "base_sha": "b" * 40,
        "packet_sha256": "1" * 64,
        "policy_sha256": "2" * 64,
        "schema_sha256": "3" * 64,
        "lens": "correctness_and_tests",
        "frozen_tree_sha256": "4" * 64,
    }
    payload = _sample_pass(sha, "correctness_and_tests", "APPROVE", [])
    (tmp_path / "pass1.json").write_text(json.dumps(payload), encoding="utf-8")
    # Legacy provenance missing review_contract_sha256 and qualification
    legacy_prov = {**exp_prov, "backend": "codex", "model": "gpt-6.2-sol"}
    (tmp_path / "pass1.provenance.json").write_text(json.dumps(legacy_prov), encoding="utf-8")

    want_contracts = {"codex": "f" * 64, "agy": "e" * 64}
    assert (
        crr._try_load_reusable_pass(
            tmp_path,
            "pass1",
            exp_prov,
            schema,
            (),
            expected_review_contracts=want_contracts,
        )
        is None
    )
    # Also ensure full provenance with matching contract but missing transport qualification is refused
    no_qual_prov = {**legacy_prov, "review_contract_sha256": "f" * 64}
    (tmp_path / "pass1.provenance.json").write_text(json.dumps(no_qual_prov), encoding="utf-8")
    assert (
        crr._try_load_reusable_pass(
            tmp_path,
            "pass1",
            exp_prov,
            schema,
            (),
            expected_review_contracts=want_contracts,
        )
        is None
    )
