"""Tests for frozen-tree RED -> GREEN bugfix re-execution verifier."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from harness.scripts import red_proof_verifier as rpv
from harness.scripts import schema_utils
from harness.scripts.receipt import evaluate_receipt


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_bugfix_repo(
    tmp_path: Path,
    *,
    buggy_impl: str = "def add(a: int, b: int) -> int:\n    return a - b\n",
    fixed_impl: str = "def add(a: int, b: int) -> int:\n    return a + b\n",
    test_rel: str = "tests/test_bug.py",
    test_body: str = (
        "from calc import add\n\n"
        "def test_add_regression() -> None:\n"
        "    assert add(2, 3) == 5\n"
    ),
    base_extra_files: dict[str, str] | None = None,
) -> tuple[Path, str, str]:
    repo = tmp_path / "repo"
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test User")

    (repo / "calc.py").write_text(buggy_impl, encoding="utf-8")
    if base_extra_files:
        for rel, content in base_extra_files.items():
            target = repo / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base buggy")
    base_sha = _git(repo, "rev-parse", "HEAD")

    (repo / "calc.py").write_text(fixed_impl, encoding="utf-8")
    test_file = repo / test_rel
    test_file.parent.mkdir(parents=True, exist_ok=True)
    test_file.write_text(test_body, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "candidate fix and regression test")
    cand_sha = _git(repo, "rev-parse", "HEAD")
    return repo, base_sha, cand_sha


def _python_pytest_cmd(target: str = "tests/test_bug.py -q") -> str:
    return f'"{sys.executable}" -m pytest {target}'


def test_is_allowed_test_path_enforces_strict_allowlist() -> None:
    """Only harness/tests, backend/tests, tests/*.py, and frontend/src/*.test|spec.{ts,tsx,js,jsx} are allowed."""
    assert rpv._is_allowed_test_path("tests/test_bug.py") is True
    assert rpv._is_allowed_test_path("backend/tests/test_x.py") is True
    assert rpv._is_allowed_test_path("harness/tests/test_x.py") is True
    assert rpv._is_allowed_test_path("harness/tests/nested/test_y.py") is True
    assert rpv._is_allowed_test_path("frontend/src/a.test.ts") is True
    assert rpv._is_allowed_test_path("frontend/src/components/B.spec.tsx") is True
    assert rpv._is_allowed_test_path("frontend/src/c.TEST.JS") is True

    for forbidden in (
        "",
        "../x.py",
        "tests/../escape.py",
        "./tests/test_x.py",
        "/tests/test_x.py",
        "C:/tests/test_x.py",
        "backend/app/foo.py",
        "calc.py",
        ".git/hooks/x.py",
        "tests/.git/test_x.py",
        "frontend/src/app.ts",
        "frontend/tests/a.test.ts",
        "frontend/src/.test.ts",
    ):
        assert rpv._is_allowed_test_path(forbidden) is False, f"expected False for {forbidden!r}"


def test_parse_test_command_accepts_allowlisted_runners_and_rejects_unsafe_forms() -> None:
    """parse_test_command normalizes valid pytest/uv/npm/pnpm/vitest commands and rejects injections."""
    uv_spec, uv_err = rpv.parse_test_command("uv run --directory backend pytest tests/test_api.py -q")
    assert uv_err is None and uv_spec is not None
    assert uv_spec["runner"] == "pytest"
    assert uv_spec["cwd_rel"] == "backend"
    assert uv_spec["args"] == ["tests/test_api.py", "-q"]

    npm_spec, npm_err = rpv.parse_test_command("npm --prefix frontend test -- src/chart.test.ts")
    assert npm_err is None and npm_spec is not None
    assert npm_spec["runner"] == "vitest"
    assert npm_spec["cwd_rel"] == "frontend"
    assert npm_spec["args"] == ["run", "src/chart.test.ts"]
    assert npm_spec["env"]["CI"] == "true"

    pnpm_spec, pnpm_err = rpv.parse_test_command("pnpm --dir frontend test -- src/chart.spec.tsx")
    assert pnpm_err is None and pnpm_spec is not None
    assert pnpm_spec["runner"] == "vitest"
    assert pnpm_spec["cwd_rel"] == "frontend"
    assert pnpm_spec["args"] == ["run", "src/chart.spec.tsx"]

    vitest_spec, vitest_err = rpv.parse_test_command("PYTHONUNBUFFERED=1 npx vitest src/chart.test.ts")
    assert vitest_err is None and vitest_spec is not None
    assert vitest_spec["runner"] == "vitest"
    assert vitest_spec["cwd_rel"] == "frontend"
    assert vitest_spec["args"] == ["run", "src/chart.test.ts"]
    assert vitest_spec["env"]["PYTHONUNBUFFERED"] == "1"
    assert vitest_spec["env"]["CI"] == "true"

    for bad_cmd in (
        "",
        "   ",
        "pytest tests/test_a.py\necho pwn",
        'pytest "unterminated',
        "pytest tests/test_a.py; echo pwn",
        "pytest tests/test_a.py && echo pwn",
        "pytest tests/test_a.py | cat",
        "pytest $(whoami)",
        "python -c \"print('pwn')\"",
        "python -m http.server",
        "bash -c pytest",
        "PYTEST_ADDOPTS=-k x pytest tests/test_a.py",
        "PYTHONPATH=/tmp pytest tests/test_a.py",
        "uv run --with evil pytest tests/test_a.py",
        "uv run --directory ../escape pytest tests/test_a.py",
        "pytest -o addopts=-s tests/test_a.py",
        "pytest --override-ini=foo=bar tests/test_a.py",
        "pytest -p no:terminal tests/test_a.py",
        "pytest --rootdir=/tmp tests/test_a.py",
        "pytest -c /tmp/pytest.ini tests/test_a.py",
        "pytest ../escape.py",
        "pytest /tmp/escape.py",
        "npx vitest -w src/a.test.ts",
        "npx vitest --config=evil.ts src/a.test.ts",
    ):
        spec, err = rpv.parse_test_command(bad_cmd)
        assert spec is None and err is not None, f"expected rejection for {bad_cmd!r}"


def test_positive_control_frozen_red_to_green_overlays_only_test_files_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Positive control: candidate test file overlays onto base_tree (product code stays buggy) -> PASSED."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)
    cmd = _python_pytest_cmd("tests/test_bug.py -q")

    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "PASSED", msg
    assert detail["executed"] is True
    assert detail["status"] == "PASSED"
    assert detail["overlaid_test_files"] == ["tests/test_bug.py"]
    assert detail["red_observed_exit_code"] == 1
    assert detail["green_observed_exit_code"] == 0
    assert len(detail["base_tree_sha256"]) == 64
    assert len(detail["candidate_tree_sha256"]) == 64
    assert len(detail["red_stdout_sha256"]) == 64
    assert len(detail["green_stdout_sha256"]) == 64
    assert list(temp_parent.glob("h6-red-proof-*")) == []


def test_negative_forged_red_passes_on_base_sha_returns_failed_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Negative control #1: test already passes on base_sha -> FAILED (forged RED caught)."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo, base_sha, cand_sha = _init_bugfix_repo(
        tmp_path,
        buggy_impl="def add(a: int, b: int) -> int:\n    return a + b\n",
        fixed_impl="def add(a: int, b: int) -> int:\n    return a + b\n",
    )
    cmd = _python_pytest_cmd("tests/test_bug.py -q")
    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: claimed failure",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "FAILED", msg
    assert detail["executed"] is True
    assert detail["red_observed_exit_code"] == 0
    assert list(temp_parent.glob("h6-red-proof-*")) == []


def test_negative_forged_green_fails_on_candidate_sha_returns_failed(tmp_path: Path) -> None:
    """Negative control #2: bug still present on candidate_sha -> FAILED."""
    repo, base_sha, cand_sha = _init_bugfix_repo(
        tmp_path,
        buggy_impl="def add(a: int, b: int) -> int:\n    return a - b\n",
        fixed_impl="def add(a: int, b: int) -> int:\n    return a - b\n",
    )
    cmd = _python_pytest_cmd("tests/test_bug.py -q")
    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "FAILED", msg
    assert detail["executed"] is True
    assert detail["red_observed_exit_code"] == 1
    assert detail["green_observed_exit_code"] == 1


@pytest.mark.parametrize(
    ("case_name", "buggy_impl", "test_body", "cmd_suffix", "claimed_red_exit"),
    [
        (
            "import_error",
            "import nonexistent_pkg_for_test\ndef add(a: int, b: int) -> int:\n    return a + b\n",
            "from calc import add\ndef test_x() -> None:\n    assert add(1, 2) == 3\n",
            "tests/test_bug.py -q",
            2,
        ),
        (
            "syntax_error",
            "def add(a: int, b: int) -> int\n    return a + b\n",
            "from calc import add\ndef test_x() -> None:\n    assert add(1, 2) == 3\n",
            "tests/test_bug.py -q",
            2,
        ),
        (
            "no_tests_collected_exit5",
            "def add(a: int, b: int) -> int:\n    return a - b\n",
            "from calc import add\ndef test_x() -> None:\n    assert add(2, 3) == 5\n",
            "tests/test_bug.py -k nonexistent_selector_xyz -q",
            5,
        ),
    ],
)
def test_negative_false_red_returns_blocked(
    tmp_path: Path,
    case_name: str,
    buggy_impl: str,
    test_body: str,
    cmd_suffix: str,
    claimed_red_exit: int,
) -> None:
    """Negative control #3: ImportError, SyntaxError, or exit=5 no-tests-ran must return BLOCKED."""
    repo, base_sha, cand_sha = _init_bugfix_repo(
        tmp_path,
        buggy_impl=buggy_impl,
        test_body=test_body,
    )
    cmd = _python_pytest_cmd(cmd_suffix)
    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": claimed_red_exit,
            "red_failure_reason": f"False RED ({case_name})",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "BLOCKED", f"{case_name}: {msg}"
    assert detail["status"] == "BLOCKED"


def test_negative_disallowed_commands_block_before_spawning_subprocess(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Negative control #4: command injection / unsafe flags/env must BLOCK before spawning any process."""
    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)
    sentinel = tmp_path / "spawn_sentinel.txt"

    def _forbidden_spawn(*args: Any, **kwargs: Any) -> Any:
        sentinel.write_text("spawned", encoding="utf-8")
        raise AssertionError("spawn_managed_process must not be called for disallowed commands")

    monkeypatch.setattr(rpv, "spawn_managed_process", _forbidden_spawn)

    bad_commands = [
        f'"{sys.executable}" -c "import pathlib; pathlib.Path(\'{sentinel.as_posix()}\').write_text(\'pwn\')"',
        "pytest tests/test_bug.py; echo pwn",
        "PYTEST_ADDOPTS=-k x pytest tests/test_bug.py",
        "PYTHONPATH=/tmp pytest tests/test_bug.py",
        "pytest -o addopts=-s tests/test_bug.py",
        "pytest ../escape.py",
    ]
    for bad_cmd in bad_commands:
        status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
            repo_root=repo,
            base_sha=base_sha,
            candidate_sha=cand_sha,
            red_proof={
                "red_sha": base_sha,
                "red_exit_code": 1,
                "red_failure_reason": "AssertionError: boom",
                "green_sha": cand_sha,
                "green_exit_code": 0,
                "red_test_command": bad_cmd,
                "green_test_command": bad_cmd,
            },
        )
        assert status == "BLOCKED", f"expected BLOCKED for {bad_cmd!r}, got {status}: {msg}"
        assert detail["executed"] is False
        assert not sentinel.exists()


def test_negative_missing_test_commands_and_exit_code_mismatch_block(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Negative controls #5 & #6: missing commands and mismatched red_exit_code both BLOCK and clean temp."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)

    # Missing test commands
    st_missing, msg_missing, det_missing = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
        },
    )
    assert st_missing == "BLOCKED", msg_missing
    assert det_missing["executed"] is False
    assert list(temp_parent.glob("h6-red-proof-*")) == []

    # Reported red_exit_code mismatch (claims 4 while observed test failure exit is 1)
    cmd = _python_pytest_cmd("tests/test_bug.py -q")
    st_mismatch, msg_mismatch, det_mismatch = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 4,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert st_mismatch == "BLOCKED", msg_mismatch
    assert det_mismatch["executed"] is True
    assert det_mismatch["red_observed_exit_code"] == 1
    assert list(temp_parent.glob("h6-red-proof-*")) == []


def test_clustered_short_flags_and_npm_default_cwd_rel(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 1 & Fix 4: clustered unsafe short flags BLOCK before spawn; benign flags & npm/pnpm defaults work."""
    for good_cmd in (
        "pytest -q tests/test_bug.py",
        "pytest -ra tests/test_bug.py",
        "pytest -rA tests/test_bug.py",
        "pytest -rx tests/test_bug.py",
        "pytest -vv -qq -s -x tests/test_bug.py",
        'pytest -k "test_a" -m "not slow" tests/test_bug.py',
        "pytest -kc tests/test_bug.py",
    ):
        spec, err = rpv.parse_test_command(good_cmd)
        assert err is None and spec is not None, f"expected acceptance for {good_cmd!r}, got {err}"
        assert spec["runner"] == "pytest"

    npm_default, npm_err = rpv.parse_test_command("npm test")
    assert npm_err is None and npm_default is not None
    assert npm_default["cwd_rel"] == "frontend"
    assert npm_default["args"] == ["run"]

    npm_file, npm_file_err = rpv.parse_test_command("npm test -- src/chart.test.ts")
    assert npm_file_err is None and npm_file is not None
    assert npm_file["cwd_rel"] == "frontend"
    assert npm_file["args"] == ["run", "src/chart.test.ts"]

    pnpm_file, pnpm_err = rpv.parse_test_command("pnpm test -- src/chart.test.ts")
    assert pnpm_err is None and pnpm_file is not None
    assert pnpm_file["cwd_rel"] == "frontend"
    assert pnpm_file["args"] == ["run", "src/chart.test.ts"]

    custom_fe, custom_err = rpv.parse_test_command("npm --prefix custom_fe test")
    assert custom_err is None and custom_fe is not None
    assert custom_fe["cwd_rel"] == "custom_fe"
    assert custom_fe["args"] == ["run"]

    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)
    sentinel = tmp_path / "cluster_spawn_sentinel.txt"

    def _forbidden_spawn(*args: Any, **kwargs: Any) -> Any:
        sentinel.write_text("spawned", encoding="utf-8")
        raise AssertionError("spawn_managed_process must not be called for clustered unsafe flags")

    monkeypatch.setattr(rpv, "spawn_managed_process", _forbidden_spawn)

    for bad_cmd in (
        "pytest -qc../outside.ini tests/test_bug.py",
        "pytest -vpoutside_plugin tests/test_bug.py",
        "pytest -xo=addopts=-s tests/test_bug.py",
        "pytest -v -p outside_plugin tests/test_bug.py",
        "pytest --basetemp=/tmp/evil tests/test_bug.py",
        "npx vitest -wc src/a.test.ts",
    ):
        parsed_spec, parse_err = rpv.parse_test_command(bad_cmd)
        assert parsed_spec is None and parse_err is not None, f"expected BLOCKED for {bad_cmd!r}"
        assert parse_err.startswith("BLOCKED"), parse_err

        status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
            repo_root=repo,
            base_sha=base_sha,
            candidate_sha=cand_sha,
            red_proof={
                "red_sha": base_sha,
                "red_exit_code": 1,
                "red_failure_reason": "AssertionError: boom",
                "green_sha": cand_sha,
                "green_exit_code": 0,
                "red_test_command": bad_cmd,
                "green_test_command": bad_cmd,
            },
        )
        assert status == "BLOCKED", f"expected BLOCKED for {bad_cmd!r}, got {status}: {msg}"
        assert detail["executed"] is False
        assert not sentinel.exists()


def test_parent_env_control_vars_stripped_and_isolated_in_frozen_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 2: PYTEST_*, NODE_OPTIONS, PYTHON*, VITEST*, NPM_CONFIG_* are stripped from parent env."""
    poison_vars = {
        "PYTEST_ADDOPTS": "-p outside_plugin --ignore=tests/test_bug.py",
        "PYTEST_PLUGINS": "nonexistent_evil_plugin",
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "NODE_OPTIONS": "--require=bad.js",
        "NODE_EXTRA_CA_CERTS": "/tmp/evil.pem",
        "NODE_PATH": "/tmp/evil_node",
        "PYTHONSTARTUP": "/tmp/evil_startup.py",
        "PYTHONEXECUTABLE": "/tmp/evil_python",
        "PYTHONUSERBASE": "/tmp/evil_userbase",
        "PYTHONNOUSERSITE": "1",
        "PYTHONINSPECT": "1",
        "PYTHONOPTIMIZE": "2",
        "PYTHONWARNINGS": "error",
        "VITEST_SEGFAULT_RETRY": "3",
        "NPM_CONFIG_REGISTRY": "https://evil.invalid/",
        "npm_config_script_shell": "/bin/sh",
        "VIRTUAL_ENV": "/tmp/evil_venv",
    }
    for key, val in poison_vars.items():
        monkeypatch.setenv(key, val)

    tree = tmp_path / "frozen_tree"
    tree_cwd = tree / "backend"
    tree_cwd.mkdir(parents=True)
    isolated = rpv._build_isolated_env(tree, tree_cwd, {"cwd_rel": "backend", "env": {"PYTHONUNBUFFERED": "1"}})

    upper_keys = {k.upper() for k in isolated}
    for key in poison_vars:
        assert key.upper() not in upper_keys, f"{key} leaked into isolated env"
    assert isolated["PYTHONIOENCODING"] == "utf-8"
    assert isolated["PYTHONDONTWRITEBYTECODE"] == "1"
    assert isolated["PYTHONUNBUFFERED"] == "1"
    assert isolated["UV_NO_SYNC"] == "1"
    assert isolated["CI"] == "true"
    assert isolated["PYTHONPATH"] == str(tree_cwd)

    # Real frozen execution: PYTEST_ADDOPTS="--ignore=tests/test_bug.py" must NOT make pytest skip the test!
    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)
    cmd = _python_pytest_cmd("tests/test_bug.py -q")
    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "PASSED", msg
    assert detail["red_observed_exit_code"] == 1
    assert detail["green_observed_exit_code"] == 0


def test_vitest_outcome_evaluation_handles_ansi_and_rejects_import_or_zero_test_errors() -> None:
    """Fix 3: Vitest RED rejects module/import/startup errors; RED/GREEN strip ANSI and require real tests."""
    for bad_red_output in (
        "Error: Cannot find module './missing'\nTest Files  1 failed (1)\nTests  no tests",
        "Error [ERR_MODULE_NOT_FOUND]: Cannot find package 'missing'",
        'Failed to resolve import "./missing"\nTest Files  1 failed (1)',
        "Unhandled Errors\nReferenceError: window is not defined\nTest Files  1 failed (1)\nTests  no tests",
        "\x1b[31mTest Files  1 failed (1)\x1b[39m\n\x1b[31m     Tests  no tests\x1b[39m",
        "No test suite found in file src/empty.test.ts",
    ):
        status, msg = rpv._evaluate_red_outcome(
            runner="vitest",
            observed_exit=1,
            combined_output=bad_red_output,
            reported_red_exit=1,
        )
        assert status == "BLOCKED", f"expected BLOCKED for {bad_red_output!r}, got {status}: {msg}"

    ok_red_status, ok_red_msg = rpv._evaluate_red_outcome(
        runner="vitest",
        observed_exit=1,
        combined_output="\x1b[31mTest Files  1 failed (1)\x1b[39m\n\x1b[31m     Tests  1 failed (1)\x1b[39m",
        reported_red_exit=1,
    )
    assert ok_red_status is None and ok_red_msg is None

    ok_green_status, ok_green_msg = rpv._evaluate_green_outcome(
        runner="vitest",
        observed_exit=0,
        combined_output="\x1b[32mTest Files  1 passed (1)\x1b[39m\n\x1b[32m     Tests  2 passed (2)\x1b[39m",
        reported_green_exit=0,
    )
    assert ok_green_status is None and ok_green_msg is None

    for bad_green_output in (
        "Test Files  1 passed (1)\nTests  no tests",
        "Test Files  0 passed (0)\nTests  0 passed (0)",
        "No test suite found",
        "No test files found, exiting with code 0",
    ):
        status, msg = rpv._evaluate_green_outcome(
            runner="vitest",
            observed_exit=0,
            combined_output=bad_green_output,
            reported_green_exit=0,
        )
        assert status == "FAILED", f"expected FAILED for {bad_green_output!r}, got {status}: {msg}"


def test_frozen_vitest_end_to_end_attaches_and_detaches_junction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 3 & junction cleanup: controlled mock vitest.mjs script verifies runner plumbing, junction lifecycle, JSON reporter arg passing, module-error BLOCKED, and cleanup."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo = tmp_path / "vitest_repo"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test User")

    fe_src = repo / "frontend" / "src"
    fe_src.mkdir(parents=True)
    (repo / "frontend" / "package.json").write_text('{"name":"fe","type":"module"}\n', encoding="utf-8")
    (fe_src / "calc.mjs").write_text("export function add(a, b) { return a - b; }\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base buggy frontend")
    base_sha = _git(repo, "rev-parse", "HEAD")

    (fe_src / "calc.mjs").write_text("export function add(a, b) { return a + b; }\n", encoding="utf-8")
    (fe_src / "calc.test.ts").write_text(
        'import { add } from "./calc.mjs";\nexport default async () => add(2, 3) === 5;\n',
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "candidate fix and vitest regression test")
    cand_sha = _git(repo, "rev-parse", "HEAD")

    # Untracked node_modules/vitest/vitest.mjs in working repo forces junction attachment into frozen trees.
    vitest_dir = repo / "frontend" / "node_modules" / "vitest"
    vitest_dir.mkdir(parents=True)
    vitest_mjs = vitest_dir / "vitest.mjs"
    vitest_mjs.write_text(
        "import fs from 'node:fs';\n"
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        "const args = process.argv.slice(2);\n"
        "let outputFile = '';\n"
        "let target = '';\n"
        "for (let i = 1; i < args.length; i++) {\n"
        "  if (args[i].startsWith('--outputFile=')) {\n"
        "    outputFile = args[i].slice('--outputFile='.length);\n"
        "  } else if (!args[i].startsWith('-') && !target) {\n"
        "    target = args[i];\n"
        "  }\n"
        "}\n"
        "try {\n"
        "  const resolvedTarget = path.resolve(target);\n"
        "  const mod = await import(pathToFileURL(resolvedTarget).href);\n"
        "  const ok = await mod.default();\n"
        "  if (outputFile) {\n"
        "    fs.writeFileSync(outputFile, JSON.stringify({\n"
        "      testResults: [{\n"
        "        name: resolvedTarget,\n"
        "        status: ok ? 'passed' : 'failed',\n"
        "        assertionResults: [{\n"
        "          fullName: 'calc > add regression',\n"
        "          title: 'add regression',\n"
        "          status: ok ? 'passed' : 'failed'\n"
        "        }]\n"
        "      }]\n"
        "    }), 'utf8');\n"
        "  }\n"
        "  if (!ok) {\n"
        "    console.error('\\x1b[31mTest Files  1 failed (1)\\x1b[39m');\n"
        "    console.error('\\x1b[31m     Tests  1 failed (1)\\x1b[39m');\n"
        "    process.exit(1);\n"
        "  }\n"
        "  console.log('\\x1b[32mTest Files  1 passed (1)\\x1b[39m');\n"
        "  console.log('\\x1b[32m     Tests  1 passed (1)\\x1b[39m');\n"
        "  process.exit(0);\n"
        "} catch (err) {\n"
        "  console.error(`Error: Cannot find module ${err.message}`);\n"
        "  console.error('Test Files  1 failed (1)');\n"
        "  console.error('     Tests  no tests');\n"
        "  process.exit(1);\n"
        "}\n",
        encoding="utf-8",
    )

    cmd = "npm test -- src/calc.test.ts"
    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "Vitest assertion failed",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status == "PASSED", msg
    assert detail["overlaid_test_files"] == ["frontend/src/calc.test.ts"]
    assert detail["red_observed_exit_code"] == 1
    assert detail["green_observed_exit_code"] == 0
    assert detail["red_failed_cases"] == ["frontend/src/calc.test.ts::calc > add regression"]
    assert vitest_mjs.is_file()
    assert list(temp_parent.glob("h6-red-proof-*")) == []

    # Negative control: missing module on base_sha must return BLOCKED, never valid RED.
    (fe_src / "calc.test.ts").write_text(
        'import { missing } from "./does_not_exist.mjs";\nexport default async () => missing();\n',
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "broken import in test")
    broken_sha = _git(repo, "rev-parse", "HEAD")

    bad_status, bad_msg, bad_detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=broken_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "Cannot find module",
            "green_sha": broken_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert bad_status == "BLOCKED", bad_msg
    assert bad_detail["executed"] is True
    assert vitest_mjs.is_file()
    assert list(temp_parent.glob("h6-red-proof-*")) == []


def test_runner_timeout_returns_blocked_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timeout during RED or GREEN re-execution must return BLOCKED and remove temp trees."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo, base_sha, cand_sha = _init_bugfix_repo(
        tmp_path,
        test_body=(
            "import time\n"
            "from calc import add\n\n"
            "def test_timeout_case() -> None:\n"
            "    if add(2, 3) == 5:\n"
            "        time.sleep(10)\n"
            "    assert add(2, 3) == 5\n"
        ),
    )
    cmd = _python_pytest_cmd("tests/test_bug.py -q")

    orig_run_managed = rpv._run_managed_test
    run_calls: list[int] = []

    def _timeout_green_only(
        cmd_list: list[str],
        *,
        cwd: Path,
        env: dict[str, str],
        timeout_sec: float | None,
    ) -> tuple[int, str, str, bool, str | None]:
        run_calls.append(1)
        effective = 0.5 if len(run_calls) == 2 else timeout_sec
        return orig_run_managed(cmd_list, cwd=cwd, env=env, timeout_sec=effective)

    monkeypatch.setattr(rpv, "_run_managed_test", _timeout_green_only)

    # GREEN times out deterministically after RED finishes with a generous budget.
    status_green_to, msg_green_to, det_green_to = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        timeout_sec=30.0,
    )
    assert len(run_calls) == 2
    assert status_green_to == "BLOCKED", msg_green_to
    assert det_green_to["executed"] is True
    assert "timed out" in msg_green_to.lower()
    assert list(temp_parent.glob("h6-red-proof-*")) == []

    # RED times out deterministically without risking git-archive timeout on slow CI.
    red_calls: list[int] = []

    def _timeout_red(
        cmd_list: list[str],
        *,
        cwd: Path,
        env: dict[str, str],
        timeout_sec: float | None,
    ) -> tuple[int, str, str, bool, str | None]:
        red_calls.append(1)
        return orig_run_managed(cmd_list, cwd=cwd, env=env, timeout_sec=0.5)

    monkeypatch.setattr(rpv, "_run_managed_test", _timeout_red)
    repo2, base_sha2, cand_sha2 = _init_bugfix_repo(
        tmp_path / "red_to",
        test_body=(
            "import time\n"
            "from calc import add\n\n"
            "def test_red_timeout() -> None:\n"
            "    time.sleep(10)\n"
            "    assert add(2, 3) == 5\n"
        ),
    )
    status_red_to, msg_red_to, det_red_to = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo2,
        base_sha=base_sha2,
        candidate_sha=cand_sha2,
        red_proof={
            "red_sha": base_sha2,
            "red_exit_code": 1,
            "red_failure_reason": "timeout",
            "green_sha": cand_sha2,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        timeout_sec=30.0,
    )
    assert len(red_calls) == 1
    assert status_red_to == "BLOCKED", msg_red_to
    assert det_red_to["executed"] is False
    assert list(temp_parent.glob("h6-red-proof-*")) == []
    assert os.path.isdir(repo2)


def test_negative_response_file_arguments_block_before_spawn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 1: @response-file arguments must BLOCK before spawning any process."""
    repo, base_sha, cand_sha = _init_bugfix_repo(tmp_path)
    outside_args = tmp_path / "args.txt"
    outside_args.write_text("-o\naddopts=-s\n", encoding="utf-8")

    def _forbidden_spawn(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("spawn_managed_process must not be called for @response-file args")

    monkeypatch.setattr(rpv, "spawn_managed_process", _forbidden_spawn)

    for bad_cmd in (
        f"pytest @{outside_args.as_posix()}",
        "pytest @C:/outside/args.txt",
        "uv run --directory backend pytest @proof.args",
        "npx vitest @vitest.args",
    ):
        spec, err = rpv.parse_test_command(bad_cmd)
        assert spec is None and err is not None, f"expected BLOCKED for {bad_cmd!r}"
        assert "response file" in err.lower(), err

        status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
            repo_root=repo,
            base_sha=base_sha,
            candidate_sha=cand_sha,
            red_proof={
                "red_sha": base_sha,
                "red_exit_code": 1,
                "red_failure_reason": "AssertionError: boom",
                "green_sha": cand_sha,
                "green_exit_code": 0,
                "red_test_command": bad_cmd,
                "green_test_command": bad_cmd,
            },
        )
        assert status == "BLOCKED", msg
        assert detail["executed"] is False

    # Caller also cannot override --junitxml or --outputFile/--reporter.
    for override_cmd in (
        "pytest --junitxml=outside.xml tests/test_bug.py",
        "pytest --junit-xml outside.xml tests/test_bug.py",
        "npx vitest --outputFile=evil.json src/a.test.ts",
        "npx vitest --reporter=verbose src/a.test.ts",
    ):
        spec, err = rpv.parse_test_command(override_cmd)
        assert spec is None and err is not None, f"expected rejection for {override_cmd!r}"


def test_negative_deleted_or_skipped_failing_test_fails_parity_and_receipt(
    tmp_path: Path,
) -> None:
    """Fix 2: Deleting or skipping a failing RED testcase on candidate_sha must FAIL parity & receipt."""
    # Case A: candidate deletes failing tests/test_bug.py while tests/test_smoke.py passes.
    repo_del = tmp_path / "repo_del"
    repo_del.mkdir()
    _git(repo_del, "init")
    _git(repo_del, "config", "user.email", "test@example.com")
    _git(repo_del, "config", "user.name", "Test User")
    (repo_del / "calc.py").write_text("def add(a: int, b: int) -> int:\n    return a - b\n", encoding="utf-8")
    (repo_del / "tests").mkdir()
    (repo_del / "tests" / "test_bug.py").write_text(
        "from calc import add\n\ndef test_regression() -> None:\n    assert add(2, 3) == 5\n",
        encoding="utf-8",
    )
    (repo_del / "tests" / "test_smoke.py").write_text(
        "def test_smoke() -> None:\n    assert 1 + 1 == 2\n",
        encoding="utf-8",
    )
    _git(repo_del, "add", ".")
    _git(repo_del, "commit", "-m", "base with failing test_bug and passing test_smoke")
    base_del = _git(repo_del, "rev-parse", "HEAD")

    (repo_del / "tests" / "test_bug.py").unlink()
    _git(repo_del, "add", "-A")
    _git(repo_del, "commit", "-m", "candidate deletes failing test_bug.py")
    cand_del = _git(repo_del, "rev-parse", "HEAD")

    cmd = _python_pytest_cmd("tests -q")
    status_del, msg_del, det_del = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo_del,
        base_sha=base_del,
        candidate_sha=cand_del,
        red_proof={
            "red_sha": base_del,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_del,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status_del == "FAILED", msg_del
    assert "did not re-run and pass" in msg_del
    assert det_del["red_failed_cases"] == ["tests.test_bug::test_regression"]

    tree_hash = "e" * 64
    v_data = {
        "status": "VERIFIED",
        "phase": 1,
        "git_sha": cand_del,
        "worktree_dirty": False,
        "source_mode": "frozen_commit_archive",
        "frozen_tree_sha256": tree_hash,
        "steps": [
            {"name": "arch_check", "command": ["python", "harness/scripts/arch_check.py"], "status": "PASSED", "exit_code": 0},
            {"name": "harness_ruff", "command": ["ruff", "check", "harness"], "status": "PASSED", "exit_code": 0},
            {"name": "harness_pytest", "command": ["pytest", "harness/tests", "-q"], "status": "PASSED", "exit_code": 0},
            {"name": "upstream_fork_clean", "command": ["git", "status"], "status": "PASSED", "exit_code": 0},
            {"name": "backend_ruff", "command": ["ruff", "check", "backend"], "status": "PASSED", "exit_code": 0},
            {"name": "backend_pytest", "command": ["pytest", "backend/tests", "-q"], "status": "PASSED", "exit_code": 0},
        ],
    }
    r_data = {
        "revision_sha": cand_del,
        "passes_completed": 2,
        "independent_contexts": True,
        "review_gate_status": "PASSED",
        "consolidated_findings": [],
        "frozen_tree_sha256": tree_hash,
    }
    receipt_del = evaluate_receipt(
        task_id="H6-PARITY-DEL",
        phase=1,
        base_sha=base_del,
        candidate_sha=cand_del,
        verifier_data=v_data,
        review_data=r_data,
        is_bugfix=True,
        red_proof={
            "red_sha": base_del,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_del,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        repo_root=repo_del,
        require_frozen=True,
    )
    assert receipt_del["conclusion"] == "FAILED", receipt_del
    assert receipt_del["gates"]["red_to_green"] == "FAILED"

    # Case B: failing test is dynamically skipped on candidate_sha while test_smoke.py passes.
    repo_skip, base_skip, cand_skip = _init_bugfix_repo(
        tmp_path / "skip_repo",
        test_body=(
            "import pytest\n"
            "from calc import add\n\n"
            "def test_add_regression() -> None:\n"
            "    if add(2, 3) == 5:\n"
            "        pytest.skip('skipped when fixed')\n"
            "    assert add(2, 3) == 5\n"
        ),
        base_extra_files={"tests/test_smoke.py": "def test_smoke() -> None:\n    assert 1 + 1 == 2\n"},
    )
    status_skip, msg_skip, det_skip = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo_skip,
        base_sha=base_skip,
        candidate_sha=cand_skip,
        red_proof={
            "red_sha": base_skip,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_skip,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert status_skip == "FAILED", msg_skip
    assert "did not re-run and pass" in msg_skip
    assert det_skip["red_failed_cases"] == ["tests.test_bug::test_add_regression"]

    v_skip = dict(v_data, git_sha=cand_skip)
    r_skip = dict(r_data, revision_sha=cand_skip)
    receipt_skip = evaluate_receipt(
        task_id="H6-PARITY-SKIP",
        phase=1,
        base_sha=base_skip,
        candidate_sha=cand_skip,
        verifier_data=v_skip,
        review_data=r_skip,
        is_bugfix=True,
        red_proof={
            "red_sha": base_skip,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError: assert -1 == 5",
            "green_sha": cand_skip,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
        repo_root=repo_skip,
        require_frozen=True,
    )
    assert receipt_skip["conclusion"] == "FAILED", receipt_skip
    assert receipt_skip["gates"]["red_to_green"] == "FAILED"


def test_dir_charset_rejects_shell_chars_and_attach_dir_link_uses_winapi_without_cmd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 3: Unsafe directory characters BLOCK; Windows junctions use _winapi.CreateJunction without cmd."""
    for bad_cmd in (
        "npm --prefix frontend&whoami&x test",
        "npm --prefix front%OS% test",
        "npm --prefix front^end test",
        "pnpm --dir front!end test",
        "uv run --directory back$end pytest tests/test_bug.py",
    ):
        spec, err = rpv.parse_test_command(bad_cmd)
        assert spec is None and err is not None, f"expected BLOCKED for {bad_cmd!r}"
        assert err.startswith("BLOCKED"), err

    def _forbidden_cmd(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("run_managed_cmd (cmd /c mklink) must not be called by _attach_dir_link")

    monkeypatch.setattr(rpv, "run_managed_cmd", _forbidden_cmd)

    target = tmp_path / "target_nm"
    target.mkdir()
    (target / "marker.txt").write_text("ok", encoding="utf-8")
    link = tmp_path / "frozen" / "node_modules"

    if os.name == "nt":
        import _winapi

        orig_create_junction = _winapi.CreateJunction
        junction_calls: list[tuple[str, str]] = []

        def _spy_junction(src: str, dst: str) -> Any:
            junction_calls.append((src, dst))
            return orig_create_junction(src, dst)

        monkeypatch.setattr(_winapi, "CreateJunction", _spy_junction)
        attached = rpv._attach_dir_link(link, target)
        assert attached is True
        assert junction_calls == [(str(target.resolve()), str(link))]
        assert (link / "marker.txt").read_text(encoding="utf-8") == "ok"
        rpv.detach_reparse_or_symlink(link)
        assert (target / "marker.txt").is_file()
    else:
        attached = rpv._attach_dir_link(link, target)
        assert attached is True
        assert link.is_symlink()
        rpv.detach_reparse_or_symlink(link)


def test_root_invoked_backend_pytest_selects_backend_venv_or_blocks_when_absent(
    tmp_path: Path,
) -> None:
    """Fix 4: Root-invoked pytest targeting backend/... uses backend/.venv when backend/pyproject.toml exists."""
    repo = tmp_path / "repo"
    frozen = tmp_path / "frozen"
    (frozen / "backend" / "tests").mkdir(parents=True)
    (frozen / "backend" / "pyproject.toml").write_text("[project]\nname='be'\n", encoding="utf-8")

    spec, err = rpv.parse_test_command("pytest backend/tests/test_foo.py -q")
    assert err is None and spec is not None
    assert spec["cwd_rel"] == "."

    # Without backend/.venv -> BLOCKED fail-closed.
    cmd_missing, _, _, prep_err_missing = rpv._prepare_runner_invocation(
        repo_root=repo,
        git_top=repo,
        tree=frozen,
        spec=spec,
        attached_links=[],
    )
    assert cmd_missing is None and prep_err_missing is not None
    assert prep_err_missing.startswith("BLOCKED") and "backend/.venv" in prep_err_missing

    # With backend/.venv present -> selects backend/.venv python.
    venv_py = (
        repo / "backend" / ".venv" / "Scripts" / "python.exe"
        if os.name == "nt"
        else repo / "backend" / ".venv" / "bin" / "python"
    )
    venv_py.parent.mkdir(parents=True)
    venv_py.write_text("", encoding="utf-8")

    cmd_ok, tree_cwd, env, prep_err_ok = rpv._prepare_runner_invocation(
        repo_root=repo,
        git_top=repo,
        tree=frozen,
        spec=spec,
        attached_links=[],
    )
    assert prep_err_ok is None and cmd_ok is not None and tree_cwd == frozen and env is not None
    assert Path(cmd_ok[0]) == venv_py
    assert str(frozen / "backend") in env["PYTHONPATH"]


def test_run_managed_test_reaps_descendants_even_on_normal_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_run_managed_test must call terminate_process_tree and reap background descendants on code 0 exit."""
    orig_terminate = rpv.terminate_process_tree
    terminate_calls: list[int] = []

    def _spy_terminate(proc: subprocess.Popen[str], job_handle: int | None = None) -> None:
        terminate_calls.append(proc.pid)
        orig_terminate(proc, job_handle=job_handle)

    monkeypatch.setattr(rpv, "terminate_process_tree", _spy_terminate)

    pid_file = tmp_path / "grandchild.pid"
    child_code = (
        "import os, subprocess, sys\n"
        "from pathlib import Path\n"
        f"pid_file = Path({str(pid_file)!r})\n"
        "kwargs = {'stdin': subprocess.DEVNULL, 'stdout': subprocess.DEVNULL, 'stderr': subprocess.DEVNULL, 'close_fds': True}\n"
        "if os.name == 'nt':\n"
        "    kwargs['creationflags'] = subprocess.CREATE_NEW_PROCESS_GROUP\n"
        "grandchild = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], **kwargs)\n"
        "pid_file.write_text(str(grandchild.pid), encoding='utf-8')\n"
        "print('ok', flush=True)\n"
    )

    grandchild_pid: int | None = None
    try:
        rc, out, _, timed_out, spawn_err = rpv._run_managed_test(
            [sys.executable, "-c", child_code],
            cwd=tmp_path,
            env=dict(os.environ),
            timeout_sec=10.0,
        )
        assert rc == 0
        assert timed_out is False
        assert spawn_err is None
        assert "ok" in out
        assert len(terminate_calls) == 1
        assert pid_file.is_file()
        grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
        assert grandchild_pid > 0
        alive, _ = schema_utils.get_process_identity(grandchild_pid)
        assert alive is False, f"expected background grandchild pid={grandchild_pid} to be reaped"
    finally:
        if grandchild_pid is not None:
            alive_cleanup, ct_cleanup = schema_utils.get_process_identity(grandchild_pid)
            if alive_cleanup:
                schema_utils.terminate_matching_process_tree(grandchild_pid, ct_cleanup)


def test_runner_prep_exception_returns_blocked_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fix 6: OSError/RuntimeError from _attach_dir_link on RED or GREEN returns BLOCKED cleanly with zero temp leaks."""
    temp_parent = tmp_path / "temp_root"
    temp_parent.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))

    repo = tmp_path / "vitest_prep_err"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test User")

    fe_src = repo / "frontend" / "src"
    fe_src.mkdir(parents=True)
    (repo / "frontend" / "package.json").write_text('{"name":"fe","type":"module"}\n', encoding="utf-8")
    (fe_src / "calc.mjs").write_text("export function add(a, b) { return a - b; }\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    base_sha = _git(repo, "rev-parse", "HEAD")

    (fe_src / "calc.mjs").write_text("export function add(a, b) { return a + b; }\n", encoding="utf-8")
    (fe_src / "calc.test.ts").write_text(
        'import { add } from "./calc.mjs";\nexport default async () => add(2, 3) === 5;\n',
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "cand")
    cand_sha = _git(repo, "rev-parse", "HEAD")

    vitest_dir = repo / "frontend" / "node_modules" / "vitest"
    vitest_dir.mkdir(parents=True)
    vitest_mjs = vitest_dir / "vitest.mjs"
    vitest_mjs.write_text(
        "import fs from 'node:fs';\n"
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        "const args = process.argv.slice(2);\n"
        "let outputFile = '';\n"
        "let target = '';\n"
        "for (let i = 1; i < args.length; i++) {\n"
        "  if (args[i].startsWith('--outputFile=')) outputFile = args[i].slice('--outputFile='.length);\n"
        "  else if (!args[i].startsWith('-') && !target) target = args[i];\n"
        "}\n"
        "const resolvedTarget = path.resolve(target);\n"
        "const mod = await import(pathToFileURL(resolvedTarget).href);\n"
        "const ok = await mod.default();\n"
        "if (outputFile) {\n"
        "  fs.writeFileSync(outputFile, JSON.stringify({ testResults: [{ name: resolvedTarget, status: ok ? 'passed' : 'failed', assertionResults: [{ fullName: 'calc > add', title: 'add', status: ok ? 'passed' : 'failed' }] }] }), 'utf8');\n"
        "}\n"
        "if (!ok) { console.error('Test Files  1 failed (1)\\nTests  1 failed (1)'); process.exit(1); }\n"
        "console.log('Test Files  1 passed (1)\\nTests  1 passed (1)');\n"
        "process.exit(0);\n",
        encoding="utf-8",
    )

    cmd = "npm test -- src/calc.test.ts"

    # RED prep failure
    def _fail_red_link(link_path: Path, target_path: Path) -> bool:
        raise OSError("simulated junction failure on RED")

    monkeypatch.setattr(rpv, "_attach_dir_link", _fail_red_link)
    st_red, msg_red, det_red = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "Vitest failure",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert st_red == "BLOCKED", msg_red
    assert det_red["executed"] is False
    assert "simulated junction failure on RED" in msg_red
    assert list(temp_parent.glob("h6-red-proof-*")) == []

    # GREEN prep failure (RED succeeds, second _attach_dir_link raises RuntimeError)
    orig_attach = rpv._attach_dir_link
    monkeypatch.undo()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_parent))
    # Re-apply a clean attach mock over the real module function
    link_calls: list[int] = []

    def _fail_green_link(link_path: Path, target_path: Path) -> bool:
        link_calls.append(1)
        if len(link_calls) >= 2:
            raise RuntimeError("simulated junction failure on GREEN")
        link_path.parent.mkdir(parents=True, exist_ok=True)
        if os.name == "nt":
            import _winapi

            _winapi.CreateJunction(str(target_path.resolve()), str(link_path))
        else:
            os.symlink(str(target_path.resolve()), str(link_path), target_is_directory=True)
        return True

    assert callable(orig_attach)
    monkeypatch.setattr(rpv, "_attach_dir_link", _fail_green_link)
    st_green, msg_green, det_green = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "Vitest failure",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": cmd,
            "green_test_command": cmd,
        },
    )
    assert st_green == "BLOCKED", msg_green
    assert det_green["executed"] is True
    assert "simulated junction failure on GREEN" in msg_green
    assert list(temp_parent.glob("h6-red-proof-*")) == []


def test_junit_error_and_vitest_json_parity_edge_cases(tmp_path: Path) -> None:
    """Fix 2 edge cases: pytest <error> returns BLOCKED; vitest suite deletion fails parity."""
    red_xml = tmp_path / "red-junit.xml"
    red_xml.write_text(
        '<testsuites><testsuite><testcase classname="tests.test_bug" name="test_x">'
        '<error message="fixture error">boom</error>'
        "</testcase></testsuite></testsuites>",
        encoding="utf-8",
    )
    cases, err = rpv._extract_red_failed_cases("pytest", red_xml, tree=tmp_path)
    assert cases is None and err is not None and err.startswith("BLOCKED")

    base_tree = tmp_path / "base"
    cand_tree = tmp_path / "cand"
    (base_tree / "frontend" / "src").mkdir(parents=True)
    (cand_tree / "frontend" / "src").mkdir(parents=True)

    red_v = tmp_path / "red-vitest.json"
    red_v.write_text(
        '{"testResults":[{"name":"'
        + (base_tree / "frontend" / "src" / "calc.test.ts").as_posix()
        + '","assertionResults":[{"fullName":"calc > add","title":"add","status":"failed"}]}]}',
        encoding="utf-8",
    )
    red_cases, red_v_err = rpv._extract_red_failed_cases("vitest", red_v, tree=base_tree)
    assert red_v_err is None and red_cases == Counter({"frontend/src/calc.test.ts::calc > add": 1})

    # Candidate runs smoke.test.ts only (calc.test.ts deleted) -> parity must FAIL.
    green_v = tmp_path / "green-vitest.json"
    green_v.write_text(
        '{"testResults":[{"name":"'
        + (cand_tree / "frontend" / "src" / "smoke.test.ts").as_posix()
        + '","assertionResults":[{"fullName":"smoke > ok","title":"ok","status":"passed"}]}]}',
        encoding="utf-8",
    )
    parity_err = rpv._verify_green_parity(
        "vitest", green_v, tree=cand_tree, red_failed_cases=red_cases
    )
    assert parity_err is not None and parity_err.startswith("FAILED")


def test_pytest_cwd_rel_collision_negative_control(tmp_path: Path) -> None:
    """Fix 1 (P2-001): uv run -C tests/buggy vs tests/healthy without __init__.py must NOT collide."""
    repo = tmp_path / "cwd_collision_repo"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test User")

    healthy_dir = repo / "tests" / "healthy"
    healthy_dir.mkdir(parents=True)
    (healthy_dir / "test_bug.py").write_text(
        "def test_regression() -> None:\n    assert True\n",
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base with healthy test")
    base_sha = _git(repo, "rev-parse", "HEAD")

    buggy_dir = repo / "tests" / "buggy"
    buggy_dir.mkdir(parents=True)
    (buggy_dir / "test_bug.py").write_text(
        "def test_regression() -> None:\n    assert False\n",
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "candidate adds failing buggy regression test")
    cand_sha = _git(repo, "rev-parse", "HEAD")

    status, msg, detail = rpv.verify_red_proof_in_frozen_trees(
        repo_root=repo,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        red_proof={
            "red_sha": base_sha,
            "red_exit_code": 1,
            "red_failure_reason": "AssertionError in tests/buggy/test_bug.py",
            "green_sha": cand_sha,
            "green_exit_code": 0,
            "red_test_command": "uv run -C tests/buggy pytest test_bug.py -q",
            "green_test_command": "uv run -C tests/healthy pytest test_bug.py -q",
        },
    )
    assert status == "FAILED", msg
    assert detail["red_failed_cases"] == ["tests.buggy.test_bug::test_regression"]
    assert "tests.buggy.test_bug::test_regression" in msg


def test_duplicate_vitest_fullname_parity_uses_multiset_counts(tmp_path: Path) -> None:
    """Fix 2 (P1-001): duplicate fullName entries require matching pass count on GREEN."""
    base_tree = tmp_path / "base"
    cand_tree = tmp_path / "cand"
    (base_tree / "frontend" / "src").mkdir(parents=True)
    (cand_tree / "frontend" / "src").mkdir(parents=True)

    suite_base = (base_tree / "frontend" / "src" / "items.test.ts").as_posix()
    suite_cand = (cand_tree / "frontend" / "src" / "items.test.ts").as_posix()

    red_v = tmp_path / "red-dup-vitest.json"
    red_v.write_text(
        '{"testResults":[{"name":"'
        + suite_base
        + '","assertionResults":['
        '{"fullName":"handles items","title":"handles items","status":"failed"},'
        '{"fullName":"handles items","title":"handles items","status":"failed"}'
        "]}]}",
        encoding="utf-8",
    )
    red_cases, red_err = rpv._extract_red_failed_cases("vitest", red_v, tree=base_tree)
    assert red_err is None
    assert red_cases == Counter({"frontend/src/items.test.ts::handles items": 2})

    green_partial = tmp_path / "green-partial-vitest.json"
    green_partial.write_text(
        '{"testResults":[{"name":"'
        + suite_cand
        + '","assertionResults":['
        '{"fullName":"handles items","title":"handles items","status":"passed"},'
        '{"fullName":"handles items","title":"handles items","status":"pending"}'
        "]}]}",
        encoding="utf-8",
    )
    fail_err = rpv._verify_green_parity(
        "vitest", green_partial, tree=cand_tree, red_failed_cases=red_cases
    )
    assert fail_err is not None and fail_err.startswith("FAILED")
    assert "needed 2, passed 1" in fail_err

    green_full = tmp_path / "green-full-vitest.json"
    green_full.write_text(
        '{"testResults":[{"name":"'
        + suite_cand
        + '","assertionResults":['
        '{"fullName":"handles items","title":"handles items","status":"passed"},'
        '{"fullName":"handles items","title":"handles items","status":"passed"}'
        "]}]}",
        encoding="utf-8",
    )
    assert (
        rpv._verify_green_parity(
            "vitest", green_full, tree=cand_tree, red_failed_cases=red_cases
        )
        is None
    )
