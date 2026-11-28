"""Tests for frozen-tree RED -> GREEN bugfix re-execution verifier."""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

from harness.scripts import red_proof_verifier as rpv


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
