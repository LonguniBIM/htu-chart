"""Tests for build_verifier.py ensuring zero-test suites and failures are never masked."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

from harness.scripts import build_verifier
from harness.scripts.build_verifier import run_verifier

REPO_ROOT = Path(__file__).resolve().parents[2]


def _setup_mini_repo(root: Path, test_code: str = "def test_ok():\n    assert 2 + 2 == 4\n") -> None:
    scripts_dir = root / "harness" / "scripts"
    tests_dir = root / "harness" / "tests"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    tests_dir.mkdir(parents=True, exist_ok=True)
    (root / "harness" / "__init__.py").write_text("", encoding="utf-8")
    (scripts_dir / "__init__.py").write_text("", encoding="utf-8")
    (tests_dir / "__init__.py").write_text("", encoding="utf-8")
    shutil.copy2(REPO_ROOT / "harness" / "scripts" / "arch_check.py", scripts_dir / "arch_check.py")
    (tests_dir / "test_sample.py").write_text(test_code, encoding="utf-8")


def test_build_verifier_passes_phase0_on_clean_fixture(tmp_path: Path) -> None:
    _setup_mini_repo(tmp_path)
    report = run_verifier(tmp_path, phase=0, strict_clean=False)
    assert report["status"] == "VERIFIED"
    assert all(s["status"] == "PASSED" for s in report["steps"])


def test_build_verifier_fails_when_zero_tests_collected(tmp_path: Path) -> None:
    _setup_mini_repo(tmp_path, test_code="VALUE = 1\n")
    report = run_verifier(tmp_path, phase=0, strict_clean=False)
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["status"] == "FAILED"


def test_build_verifier_fails_on_arch_violation(tmp_path: Path) -> None:
    _setup_mini_repo(tmp_path)
    bad = tmp_path / "backend" / "app" / "bad.py"
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_text('ENDPOINT = "/api/Order/create"\n', encoding="utf-8")
    report = run_verifier(tmp_path, phase=0, strict_clean=False)
    assert report["status"] == "FAILED"
    arch_step = next(s for s in report["steps"] if s["name"] == "arch_check")
    assert arch_step["status"] == "FAILED"


def test_build_verifier_blocks_phase1_when_backend_missing(tmp_path: Path) -> None:
    _setup_mini_repo(tmp_path)
    report = run_verifier(tmp_path, phase=1, strict_clean=False)
    assert report["status"] == "BLOCKED"
    backend_step = next(s for s in report["steps"] if s["name"] == "backend_suite")
    assert backend_step["status"] == "BLOCKED"


def test_build_verifier_commit_runs_against_frozen_snapshot_not_dirty_worktree(tmp_path: Path) -> None:
    """NC-09: build_verifier --commit <sha> must verify frozen commit archive, ignoring uncommitted edits."""
    _setup_mini_repo(tmp_path, test_code="def test_ok():\n    assert 2 + 2 == 4\n")
    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "clean base"], cwd=tmp_path, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=tmp_path, check=True, capture_output=True, text=True
    ).stdout.strip()

    # Dirty working tree after commit: break test and add SEC-001 violation
    (tmp_path / "harness" / "tests" / "test_sample.py").write_text(
        "def test_ok():\n    assert 2 + 2 == 5\n", encoding="utf-8"
    )
    bad = tmp_path / "backend" / "app" / "bad.py"
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_text('ENDPOINT = "/api/Order/create"\n', encoding="utf-8")

    out_json = tmp_path / "out" / "verifier.json"
    rc = build_verifier.main(["--root", str(tmp_path), "--phase", "0", "--commit", sha, "--out", str(out_json)])
    assert rc == 0
    report = json.loads(out_json.read_text(encoding="utf-8"))
    assert report["status"] == "VERIFIED"
    assert report["git_sha"] == sha
    assert report["source_mode"] == "frozen_commit_archive"
    assert report["worktree_dirty"] is True
    assert len(report["frozen_tree_sha256"]) == 64
    assert (tmp_path / "out" / "frozen" / "topstep-chart-app").is_dir()
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert Path(pytest_step["cwd"]).name == "topstep-chart-app"


def test_build_verifier_commit_inside_gitignored_runs_dir_succeeds(tmp_path: Path) -> None:
    """Reject-fix 2: build_verifier --commit works when --out is inside a gitignored subdirectory of repo."""
    _setup_mini_repo(tmp_path, test_code="def test_ok():\n    assert 2 + 2 == 4\n")
    (tmp_path / ".gitignore").write_text("harness/runs/\n", encoding="utf-8")
    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=tmp_path, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=tmp_path, check=True, capture_output=True, text=True
    ).stdout.strip()

    nested_out = tmp_path / "harness" / "runs" / "g3-check" / "verifier.json"
    rc = build_verifier.main(["--root", str(tmp_path), "--phase", "0", "--commit", sha, "--out", str(nested_out)])
    assert rc == 0
    report = json.loads(nested_out.read_text(encoding="utf-8"))
    assert report["status"] == "VERIFIED"
    assert (nested_out.parent / "frozen" / "topstep-chart-app").is_dir()


def test_build_verifier_terminates_timed_out_subprocess_with_exit_124(tmp_path: Path, monkeypatch) -> None:
    """Bounded subprocess execution: step exceeding step_timeout_sec must terminate and return exit_code 124."""
    _setup_mini_repo(tmp_path)
    sleeper = tmp_path / "sleep_cmd.py"
    sleeper.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")

    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: [sys.executable, str(sleeper)] if name == "pytest" else [sys.executable, "-c", "pass"],
    )
    report = run_verifier(tmp_path, phase=0, strict_clean=False, step_timeout_sec=0.4, total_timeout_sec=5.0)
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["status"] == "FAILED"
    assert pytest_step["exit_code"] == 124
    assert "TIMED_OUT" in pytest_step["summary"]


def test_build_verifier_handles_hung_git_and_kills_child_process_tree(tmp_path: Path, monkeypatch) -> None:
    """P1-05 & S2-004: Hung git command and child-spawning step must terminate cleanly with exit 124."""
    _setup_mini_repo(tmp_path)
    child_pid_file = tmp_path / "child.pid"
    spawner = tmp_path / "spawn_child.py"
    spawner.write_text(
        (
            "import subprocess, sys, time\n"
            f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"open({str(child_pid_file)!r}, 'w', encoding='utf-8').write(str(p.pid))\n"
            "time.sleep(30)\n"
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: [sys.executable, str(spawner)] if name == "pytest" else [sys.executable, "-c", "pass"],
    )
    report = run_verifier(tmp_path, phase=0, strict_clean=False, step_timeout_sec=0.8, total_timeout_sec=5.0)
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["exit_code"] == 124
    assert "TIMED_OUT" in pytest_step["summary"]

    # Hung git subprocess must time out cleanly via run_managed_cmd and kill orphan children
    from harness.scripts import schema_utils

    git_child_pid_file = tmp_path / "git_child.pid"
    fake_git_script = tmp_path / "fake_hung_git.py"
    fake_git_script.write_text(
        (
            "import subprocess, sys\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"open({str(git_child_pid_file)!r}, 'w', encoding='utf-8').write(str(child.pid))\n"
            "sys.exit(0)\n"
        ),
        encoding="utf-8",
    )

    try:
        schema_utils.run_managed_cmd([sys.executable, str(fake_git_script)], timeout_sec=0.8)
    except subprocess.TimeoutExpired:
        pass
    else:
        raise AssertionError("Expected run_managed_cmd to raise TimeoutExpired on hung child holding stdout")
    assert git_child_pid_file.is_file()
    git_child_pid = int(git_child_pid_file.read_text(encoding="utf-8").strip())
    assert not _is_pid_alive(git_child_pid)

    monkeypatch.setattr(
        build_verifier,
        "run_managed_cmd",
        lambda *_a, **_kw: schema_utils.run_managed_cmd([sys.executable, str(fake_git_script)], timeout_sec=0.3),
    )
    git_timeout_report = run_verifier(tmp_path, phase=0, strict_clean=False, total_timeout_sec=2.0)
    assert git_timeout_report["status"] == "FAILED"
    assert any(s["exit_code"] == 124 and "TIMED_OUT" in s["summary"] for s in git_timeout_report["steps"])


def test_build_verifier_backend_isolation_uses_frozen_commit_not_dirty_worktree(
    tmp_path: Path, monkeypatch
) -> None:
    """Frozen backend import isolation: PYTHONPATH prepends frozen backend so dirty worktree app edits are ignored."""
    _setup_mini_repo(tmp_path)
    backend_dir = tmp_path / "backend"
    app_pkg = backend_dir / "app"
    tests_dir = backend_dir / "tests"
    app_pkg.mkdir(parents=True)
    tests_dir.mkdir(parents=True)
    (backend_dir / "pyproject.toml").write_text('[project]\nname = "mini"\nversion = "0.1.0"\n', encoding="utf-8")
    (app_pkg / "__init__.py").write_text("", encoding="utf-8")
    (app_pkg / "val.py").write_text("VALUE = 'COMMITTED'\n", encoding="utf-8")
    (tests_dir / "test_val.py").write_text(
        "from app.val import VALUE\n\n\ndef test_committed_value():\n    assert VALUE == 'COMMITTED'\n",
        encoding="utf-8",
    )

    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "backend v1"], cwd=tmp_path, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=tmp_path, check=True, capture_output=True, text=True
    ).stdout.strip()

    # Dirty worktree edit after commit + dirty PYTHONPATH pointing to mutable worktree
    (app_pkg / "val.py").write_text("VALUE = 'DIRTY'\n", encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(backend_dir))
    monkeypatch.setattr(build_verifier, "_resolve_backend_venv_python", lambda _root: Path(sys.executable))

    out_json = tmp_path / "out_iso" / "verifier.json"
    report = run_verifier(
        tmp_path,
        phase=1,
        strict_clean=False,
        commit_sha=sha,
        frozen_dir=out_json.parent / "frozen" / "topstep-chart-app",
    )
    assert report["status"] == "VERIFIED"
    backend_step = next(s for s in report["steps"] if s["name"] == "backend_pytest")
    assert backend_step["status"] == "PASSED"


def _is_pid_alive(pid: int) -> bool:
    import ctypes
    import os

    if os.name == "nt":
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        ERROR_ACCESS_DENIED = 5
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return ctypes.get_last_error() == ERROR_ACCESS_DENIED
        try:
            exit_code = ctypes.c_ulong(0)
            if not k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == STILL_ACTIVE
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_build_verifier_commit_fails_when_sibling_lightweight_charts_is_dirty(tmp_path: Path) -> None:
    """S2-001: build_verifier --commit must enforce ARCH-006 against real root.parent / 'lightweight-charts'."""
    app_dir = tmp_path / "topstep-chart-app"
    _setup_mini_repo(app_dir)
    subprocess.run(["git", "init"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "clean app"], cwd=app_dir, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=app_dir, check=True, capture_output=True, text=True
    ).stdout.strip()

    sibling = tmp_path / "lightweight-charts"
    sibling.mkdir()
    subprocess.run(["git", "init"], cwd=sibling, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=sibling, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=sibling, check=True, capture_output=True)
    (sibling / "README.md").write_text("upstream\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=sibling, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "upstream"], cwd=sibling, check=True, capture_output=True)
    # Dirty edit in sibling lightweight-charts
    (sibling / "README.md").write_text("MODIFIED UPSTREAM\n", encoding="utf-8")

    report = run_verifier(
        app_dir,
        phase=0,
        strict_clean=False,
        commit_sha=sha,
        frozen_dir=tmp_path / "out" / "frozen" / "topstep-chart-app",
    )
    assert report["status"] == "FAILED"
    assert any("ARCH-006" in s["summary"] or "lightweight-charts" in s["summary"] for s in report["steps"] if s["status"] == "FAILED")


def test_build_verifier_kills_orphan_child_when_parent_exits_early(tmp_path: Path, monkeypatch) -> None:
    """P1-02 & S2-002: Child holding stdout alive after parent exits early must be killed on timeout."""
    _setup_mini_repo(tmp_path)
    child_pid_file = tmp_path / "orphan_child.pid"
    parent_script = tmp_path / "parent_exit_early.py"
    parent_script.write_text(
        (
            "import subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"open({str(child_pid_file)!r}, 'w', encoding='utf-8').write(str(child.pid))\n"
            "sys.exit(0)\n"
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: [sys.executable, str(parent_script)] if name == "pytest" else [sys.executable, "-c", "pass"],
    )
    report = run_verifier(tmp_path, phase=0, strict_clean=False, step_timeout_sec=0.6, total_timeout_sec=5.0)
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["exit_code"] == 124
    child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
    assert not _is_pid_alive(child_pid)


def test_spawn_managed_process_kills_rapid_grandchild_and_fails_closed_on_job_error(
    tmp_path: Path, monkeypatch
) -> None:
    """P1-001 & S2-002: Suspended-spawn Job Object prevents pre-attach race on rapid grandchildren and fails closed."""
    from harness.scripts import schema_utils

    _setup_mini_repo(tmp_path)
    grandchild_pid_file = tmp_path / "grandchild.pid"
    grandchild_script = tmp_path / "grandchild.py"
    grandchild_script.write_text(
        (
            "import pathlib, os, time\n"
            f"pathlib.Path({str(grandchild_pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
            "time.sleep(30)\n"
        ),
        encoding="utf-8",
    )
    child_script = tmp_path / "child_spawn.py"
    child_script.write_text(
        f"import subprocess, sys\nsubprocess.Popen([sys.executable, {str(grandchild_script)!r}])\nsys.exit(0)\n",
        encoding="utf-8",
    )
    parent_script = tmp_path / "parent_fast.py"
    parent_script.write_text(
        f"import subprocess, sys\nsubprocess.Popen([sys.executable, {str(child_script)!r}])\nsys.exit(0)\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: [sys.executable, str(parent_script)] if name == "pytest" else [sys.executable, "-c", "pass"],
    )
    report = run_verifier(tmp_path, phase=0, strict_clean=False, step_timeout_sec=1.2, total_timeout_sec=5.0)
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["exit_code"] == 124
    assert grandchild_pid_file.is_file()
    gc_pid = int(grandchild_pid_file.read_text(encoding="utf-8").strip())
    assert not _is_pid_alive(gc_pid)

    # Part B: Simulate Win32 Job Object attach failure -> fail closed and kill suspended process
    if sys.platform == "win32":
        orig_cfg = schema_utils._configure_kernel32

        class _FailingKernel32:
            def __init__(self, real):
                self._real = real

            def __getattr__(self, name):
                return getattr(self._real, name)

            def AssignProcessToJobObject(self, _job, _proc):
                return 0

        monkeypatch.setattr(schema_utils, "_configure_kernel32", lambda: _FailingKernel32(orig_cfg()))
        try:
            proc, _ = schema_utils.spawn_managed_process([sys.executable, "-c", "import time; time.sleep(30)"])
        except RuntimeError as exc:
            assert "Job Object" in str(exc)
        else:
            schema_utils.terminate_process_tree(proc)
            raise AssertionError("Expected RuntimeError when AssignProcessToJobObject fails")


def test_spawn_managed_process_attaches_job_before_resuming_process(monkeypatch) -> None:
    """P1-001: Verify exact call order CREATE_SUSPENDED -> AssignProcessToJobObject -> NtResumeProcess."""
    if sys.platform != "win32":
        return

    from harness.scripts import schema_utils

    events: list[str] = []

    class _FakeProc:
        def __init__(self) -> None:
            self.pid = 4321
            self._handle = 999

        def kill(self) -> None:
            events.append("kill")

        def wait(self, timeout: float = 0.0) -> int:
            return 0

    def _fake_popen(cmd, **kwargs):
        assert int(kwargs.get("creationflags", 0)) & 0x00000004
        events.append("Popen(CREATE_SUSPENDED)")
        return _FakeProc()

    class _FakeKernel32:
        def AssignProcessToJobObject(self, job, proc_handle):
            assert int(job.value) == 777
            assert int(proc_handle.value) == 999
            events.append("AssignProcessToJobObject")
            return 1

        def CloseHandle(self, _handle):
            return 1

    class _FakeNtdll:
        def NtResumeProcess(self, proc_handle):
            assert int(proc_handle.value) == 999
            events.append("NtResumeProcess")
            return 0

    monkeypatch.setattr(schema_utils.subprocess, "Popen", _fake_popen)
    monkeypatch.setattr(schema_utils, "_configure_kernel32", lambda: _FakeKernel32())
    monkeypatch.setattr(schema_utils, "_create_kill_on_close_job", lambda _k32: 777)
    monkeypatch.setattr(schema_utils, "_configure_ntdll", lambda: _FakeNtdll())

    proc, job = schema_utils.spawn_managed_process(["echo", "hi"])
    assert proc.pid == 4321
    assert job == 777
    assert events == ["Popen(CREATE_SUSPENDED)", "AssignProcessToJobObject", "NtResumeProcess"]


def test_build_verifier_commit_blocks_uncommitted_module_leak_via_caller_pythonpath(
    tmp_path: Path, monkeypatch
) -> None:
    """P1-001: Dirty PYTHONPATH / live root modules missing from commit must NOT be importable in --commit mode."""
    _setup_mini_repo(
        tmp_path,
        test_code="import uncommitted_helper\n\ndef test_uses_uncommitted():\n    assert uncommitted_helper.VAL == 1\n",
    )
    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "missing helper"], cwd=tmp_path, check=True, capture_output=True)

    # Create uncommitted_helper.py ONLY in dirty working tree + point caller PYTHONPATH to dirty root
    (tmp_path / "uncommitted_helper.py").write_text("VAL = 1\n", encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    report = run_verifier(
        tmp_path,
        phase=0,
        strict_clean=False,
        commit_sha="HEAD",
        frozen_dir=tmp_path / "out_leak" / "frozen" / "topstep-chart-app",
    )
    assert report["status"] == "FAILED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["status"] == "FAILED"


def test_isolated_python_env_sets_uv_no_sync(tmp_path: Path) -> None:
    """_isolated_python_env must set UV_NO_SYNC=1 to block uv venv auto-sync."""
    live_root = tmp_path / "live"
    target_root = tmp_path / "runs" / "frozen" / "topstep-chart-app"
    live_root.mkdir(parents=True)
    target_root.mkdir(parents=True)

    env = build_verifier._isolated_python_env(live_root, target_root)
    assert env.get("UV_NO_SYNC") == "1"


def test_build_verifier_commit_blocks_when_backend_venv_missing_without_invoking_uv(
    tmp_path: Path, monkeypatch
) -> None:
    """Frozen --commit mode must return BLOCKED (exit 2) when backend/.venv is absent and never invoke uv."""
    _setup_mini_repo(tmp_path)
    backend_dir = tmp_path / "backend"
    (backend_dir / "app").mkdir(parents=True)
    (backend_dir / "tests").mkdir(parents=True)
    (backend_dir / "pyproject.toml").write_text(
        '[project]\nname = "mini"\nversion = "0.1.0"\n', encoding="utf-8"
    )
    (backend_dir / "app" / "__init__.py").write_text("", encoding="utf-8")
    (backend_dir / "tests" / "test_b.py").write_text(
        "def test_b():\n    assert 1 + 1 == 2\n", encoding="utf-8"
    )

    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "backend no venv"], cwd=tmp_path, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=tmp_path, check=True, capture_output=True, text=True
    ).stdout.strip()

    uv_invocations: list[str] = []
    orig_resolve_tool = build_verifier._resolve_tool

    def _spy_resolve_tool(name: str, python_module: str | None = None) -> list[str]:
        if name == "uv":
            uv_invocations.append(name)
        return orig_resolve_tool(name, python_module=python_module)

    monkeypatch.setattr(build_verifier, "_resolve_tool", _spy_resolve_tool)
    monkeypatch.setattr(build_verifier, "_resolve_backend_venv_python", lambda _root: None)

    frozen_dest = tmp_path / "out_novenv" / "frozen" / "topstep-chart-app"
    report = run_verifier(
        tmp_path,
        phase=1,
        strict_clean=False,
        commit_sha=sha,
        frozen_dir=frozen_dest,
    )
    assert report["status"] == "BLOCKED"
    assert uv_invocations == []
    assert not (frozen_dest / "backend" / ".venv").exists()
    suite_step = next(s for s in report["steps"] if s["name"] == "backend_suite")
    assert suite_step["status"] == "BLOCKED"
    assert suite_step["exit_code"] == 2
    assert "frozen" in suite_step["summary"].lower()


def test_select_harness_pytest_targets_scope_aware(tmp_path: Path) -> None:
    """Scope-aware selection runs core guards for product commits and full suite for harness commits."""
    for rel in build_verifier.CORE_HARNESS_GUARD_TESTS:
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("def test_ok():\n    assert 1 == 1\n", encoding="utf-8")

    # Non-harness commit -> core guard subset only
    assert build_verifier._select_harness_pytest_targets(
        tmp_path,
        ["research/ml/cusum_s05.py", "backend/app/engine/calc.py"],
    ) == list(build_verifier.CORE_HARNESS_GUARD_TESTS)

    # Harness or .agents or AGENTS.md commit -> full harness/tests
    assert build_verifier._select_harness_pytest_targets(
        tmp_path,
        ["harness/scripts/build_verifier.py"],
    ) == ["harness/tests"]
    assert build_verifier._select_harness_pytest_targets(
        tmp_path,
        ["AGENTS.md"],
    ) == ["harness/tests"]

    # force_full overrides scope selection
    assert build_verifier._select_harness_pytest_targets(
        tmp_path,
        ["research/ml/cusum_s05.py"],
        force_full=True,
    ) == ["harness/tests"]


def test_g3_verified_auto_syncs_ledger_for_g4_and_g4_5_record_decision(
    tmp_path: Path,
) -> None:
    """VERIFIED G3 under harness/runs/ auto-syncs ledger.json -> REVIEW_FROZEN_G4 for G4 and G4.5."""
    import json

    from harness.scripts import brief_gate, semantic_gate_g4, task_runner
    from harness.tests.test_brief_gate import _init_git_repo, _render_packet

    base_sha = _init_git_repo(tmp_path)
    run_dir = tmp_path / "harness" / "runs" / "T-G3-G45-SYNC"
    run_dir.mkdir(parents=True, exist_ok=True)
    packet_path = run_dir / "packet.md"
    packet_path.write_text(
        _render_packet(
            base_sha,
            root_task_id="T-G3-G45-SYNC",
            task_id="T-G3-G45-SYNC",
            packet_version="1",
            budget_usd="5.50",
        ),
        encoding="utf-8",
    )
    readiness_path = run_dir / "readiness.json"
    assert (
        brief_gate.main(
            [
                "--packet",
                str(packet_path),
                "--repo-root",
                str(tmp_path),
                "--out",
                str(readiness_path),
            ]
        )
        == 0
    )

    cand_sha_1 = "a" * 40
    cand_sha_2 = "b" * 40
    ledger_path = run_dir / "ledger.json"

    # 1) External --out or FAILED report must NOT create ledger.json.
    assert (
        build_verifier._sync_g3_ledger_if_applicable(
            report={"status": "VERIFIED", "git_sha": cand_sha_1},
            out_path=tmp_path / "external_verifier.json",
            repo_root=tmp_path,
        )
        is None
    )
    assert (
        build_verifier._sync_g3_ledger_if_applicable(
            report={"status": "FAILED", "git_sha": cand_sha_1},
            out_path=run_dir / "verifier.json",
            repo_root=tmp_path,
        )
        is None
    )
    assert not ledger_path.exists()

    # 2) VERIFIED report under harness/runs/ auto-creates ledger.json in REVIEW_FROZEN_G4.
    synced = build_verifier._sync_g3_ledger_if_applicable(
        report={"status": "VERIFIED", "git_sha": cand_sha_1},
        out_path=run_dir / "verifier.json",
        repo_root=tmp_path,
    )
    assert synced == ledger_path.resolve()
    assert ledger_path.is_file()
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert ledger["root_task_id"] == "T-G3-G45-SYNC"
    assert ledger["state"] == "REVIEW_FROZEN_G4"
    assert ledger["candidate_sha"] == cand_sha_1
    assert ledger["budget_limit_usd"] == 5.50

    # 3) After G4 transitions ledger to ACTIVE_PEER_G1 (CHANGES_REQUESTED), G4.5 record-decision works.
    ledger["state"] = "ACTIVE_PEER_G1"
    ledger["g4_rounds_total"] = 1
    ledger["g4_rounds_in_packet"] = 1
    ledger["last_g4_candidate_sha"] = cand_sha_1
    ledger["last_g4_status"] = "CHANGES_REQUESTED"
    ledger_path.write_text(json.dumps(ledger, indent=2) + "\n", encoding="utf-8")

    attempt_dir = run_dir / "attempts" / f"20261214T000000Z-1-{cand_sha_1[:12]}"
    attempt_dir.mkdir(parents=True, exist_ok=True)
    review_path = attempt_dir / "consolidated-review.json"
    review_path.write_text(
        json.dumps(
            {
                "revision_sha": cand_sha_1,
                "passes_completed": 2,
                "independent_contexts": True,
                "pass1_verdict": "CHANGES_REQUESTED",
                "pass2_verdict": "APPROVED",
                "review_gate_status": "CHANGES_REQUESTED",
                "blocking_open_count": 1,
                "consolidated_findings": [
                    {
                        "id": "P1-01",
                        "severity": "high",
                        "blocking": True,
                        "status": "OPEN",
                        "detected_by": ["pass1"],
                        "category": "correctness",
                        "file": "backend/app/domain.py",
                        "line_start": 1,
                        "line_end": 2,
                        "title": "Sample blocking finding",
                        "behavior_affected": "calc() returns wrong value",
                        "trigger_condition": "calling calc()",
                        "evidence": "domain.py:2",
                    }
                ],
                "errors": [],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    tracker_path = run_dir / "g4-tracker.json"
    tracker_path.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "root_task_id": "T-G3-G45-SYNC",
                "task_id": "T-G3-G45-SYNC",
                "packet_version": 1,
                "completed_attempts": {
                    attempt_dir.resolve().as_posix(): {
                        "candidate_sha": cand_sha_1,
                        "status": "CHANGES_REQUESTED",
                        "packet_version": 1,
                        "packet_epoch": task_runner.extract_packet_epoch(packet_path),
                    }
                },
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    out_decision_path, rec = semantic_gate_g4.record_decision(
        review_path=review_path,
        ledger_path=ledger_path,
        tracker_path=tracker_path,
        readiness_path=readiness_path,
        coordinator_decisions={"P1-01": "FIX_IN_PEER"},
    )
    assert out_decision_path.is_file()
    assert rec["coordinator_decisions"]["P1-01"] == "FIX_IN_PEER"

    # 4) Round 2 VERIFIED G3 advances ACTIVE_PEER_G1 -> REVIEW_FROZEN_G4 for cand_sha_2.
    synced_r2 = build_verifier._sync_g3_ledger_if_applicable(
        report={"status": "VERIFIED", "git_sha": cand_sha_2},
        out_path=run_dir / "verifier_r2.json",
        repo_root=tmp_path,
    )
    assert synced_r2 == ledger_path.resolve()
    ledger_r2 = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert ledger_r2["state"] == "REVIEW_FROZEN_G4"
    assert ledger_r2["candidate_sha"] == cand_sha_2
    assert ledger_r2["g4_rounds_total"] == 1

    # 5) Halted states (e.g., PAUSED_BUDGET) must NEVER be overridden by G3 sync.
    ledger_r2["state"] = "PAUSED_BUDGET"
    ledger_path.write_text(json.dumps(ledger_r2, indent=2) + "\n", encoding="utf-8")
    assert (
        build_verifier._sync_g3_ledger_if_applicable(
            report={"status": "VERIFIED", "git_sha": "c" * 40},
            out_path=run_dir / "verifier_r3.json",
            repo_root=tmp_path,
        )
        is None
    )
    assert json.loads(ledger_path.read_text(encoding="utf-8"))["state"] == "PAUSED_BUDGET"


def _init_mini_git_repo(root: Path) -> str:
    """Initialize a git repo in ``root`` with an initial clean commit."""
    subprocess.run(["git", "init"], cwd=root, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=root, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=root, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=root, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=root, check=True, capture_output=True)
    return subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _create_core_guard_tests(root: Path) -> None:
    """Create stub files for all CORE_HARNESS_GUARD_TESTS."""
    for rel in build_verifier.CORE_HARNESS_GUARD_TESTS:
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("def test_guard_ok():\n    assert 2 + 2 == 4\n", encoding="utf-8")


def test_full_harness_suite_uses_xdist_and_cleans_basetemp(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    """Contract: Full harness commit runs -n 8 with short bv-* --basetemp and cleans up in finally.

    Defect caught: Missing -n 8 / long Windows basetemp MAX_PATH / leaked bv-* temp dir on failure.
    """
    import tempfile

    _setup_mini_repo(tmp_path)
    _create_core_guard_tests(tmp_path)
    _init_mini_git_repo(tmp_path)

    # Commit touching harness/ -> full harness suite
    helper = tmp_path / "harness" / "scripts" / "extra.py"
    helper.write_text("X = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "touch harness"], cwd=tmp_path, check=True, capture_output=True)
    sha = subprocess.run(
        ["git", "-C", str(tmp_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    seen_cmds: list[list[str]] = []
    created_basetemps: list[Path] = []
    orig_run_step = build_verifier._run_step

    def _spy_run_step(name: str, cmd: list[str], cwd: Path, **kwargs):
        if name == "harness_pytest":
            seen_cmds.append(list(cmd))
            assert "--basetemp" in cmd
            bt = Path(cmd[cmd.index("--basetemp") + 1])
            created_basetemps.append(bt)
            assert bt.is_dir()
            assert bt.name.startswith("bv-")
            assert bt.parent.resolve() == Path(tempfile.gettempdir()).resolve()
        return orig_run_step(name, cmd, cwd, **kwargs)

    monkeypatch.setattr(build_verifier, "_run_step", _spy_run_step)

    report = run_verifier(tmp_path, phase=0, strict_clean=False, commit_sha=sha)
    assert report["status"] == "VERIFIED"
    assert len(seen_cmds) == 1
    cmd = seen_cmds[0]
    assert "-n" in cmd and cmd[cmd.index("-n") + 1] == str(build_verifier.FULL_HARNESS_WORKERS)
    assert build_verifier.FULL_HARNESS_WORKERS == 8
    assert build_verifier.FULL_HARNESS_SUITE == ["harness/tests"]
    assert "harness/tests" in cmd
    assert created_basetemps and not created_basetemps[0].exists()

    # Cleanup must also run in finally when pytest fails AND warn without crashing on OSError.
    (tmp_path / "harness" / "tests" / "test_sample.py").write_text(
        "def test_fail():\n    assert 1 == 2\n", encoding="utf-8"
    )
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "failing test"], cwd=tmp_path, check=True, capture_output=True)
    fail_sha = subprocess.run(
        ["git", "-C", str(tmp_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    fail_report = run_verifier(tmp_path, phase=0, strict_clean=False, commit_sha=fail_sha)
    assert fail_report["status"] == "FAILED"
    assert len(created_basetemps) == 2
    assert not created_basetemps[1].exists()

    orig_cleanup = build_verifier.cleanup_readonly_tree

    def _failing_cleanup(path: Path) -> None:
        if path.name.startswith("bv-") and not path.name.startswith("bv-frozen-"):
            orig_cleanup(path)
            raise OSError("simulated locked basetemp")
        orig_cleanup(path)

    monkeypatch.setattr(build_verifier, "cleanup_readonly_tree", _failing_cleanup)
    warn_report = run_verifier(tmp_path, phase=0, strict_clean=False, commit_sha=fail_sha)
    assert warn_report["status"] == "FAILED"
    captured_err = capsys.readouterr().err
    assert "simulated locked basetemp" in captured_err


def test_full_harness_suite_blocks_when_xdist_missing(tmp_path: Path, monkeypatch) -> None:
    """Contract: Missing pytest-xdist on full harness commit returns BLOCKED (exit 2) without invoking pytest.

    Defect caught: Silent fallback to serial pytest or unhandled ImportError when xdist is absent.
    """
    import tempfile

    _setup_mini_repo(tmp_path)
    _create_core_guard_tests(tmp_path)
    sha = _init_mini_git_repo(tmp_path)

    pytest_invocations: list[list[str]] = []
    mkdtemp_prefixes: list[str] = []
    orig_run_step = build_verifier._run_step
    orig_mkdtemp = tempfile.mkdtemp

    def _spy_run_step(name: str, cmd: list[str], cwd: Path, **kwargs):
        if name == "harness_pytest":
            pytest_invocations.append(list(cmd))
        return orig_run_step(name, cmd, cwd, **kwargs)

    def _spy_mkdtemp(*args, **kwargs):
        mkdtemp_prefixes.append(str(kwargs.get("prefix", "")))
        return orig_mkdtemp(*args, **kwargs)

    monkeypatch.setattr(build_verifier, "_xdist_available", lambda *_a, **_kw: False)
    monkeypatch.setattr(build_verifier, "_run_step", _spy_run_step)
    monkeypatch.setattr(build_verifier.tempfile, "mkdtemp", _spy_mkdtemp)

    rc = build_verifier.main(["--root", str(tmp_path), "--phase", "0", "--commit", sha, "--out", str(tmp_path / "v.json")])
    assert rc == 2
    report = json.loads((tmp_path / "v.json").read_text(encoding="utf-8"))
    assert report["status"] == "BLOCKED"
    pytest_step = next(s for s in report["steps"] if s["name"] == "harness_pytest")
    assert pytest_step["status"] == "BLOCKED"
    assert pytest_step["exit_code"] == 2
    assert "pip install -r harness/requirements-verifier.txt" in pytest_step["summary"]
    assert pytest_invocations == []
    assert not any(p.startswith("bv-") for p in mkdtemp_prefixes)


def test_product_commit_runs_serial_guard_without_xdist(tmp_path: Path, monkeypatch) -> None:
    """Contract: Product/docs commits run serial core guard suite and never require pytest-xdist.

    Defect caught: Product commits blocked by missing xdist or running full suite unnecessarily.
    """
    _setup_mini_repo(tmp_path)
    _create_core_guard_tests(tmp_path)
    _init_mini_git_repo(tmp_path)

    seen_cmds: list[list[str]] = []
    orig_run_step = build_verifier._run_step

    def _spy_run_step(name: str, cmd: list[str], cwd: Path, **kwargs):
        if name == "harness_pytest":
            seen_cmds.append(list(cmd))
        return orig_run_step(name, cmd, cwd, **kwargs)

    monkeypatch.setattr(build_verifier, "_xdist_available", lambda *_a, **_kw: False)
    monkeypatch.setattr(build_verifier, "_run_step", _spy_run_step)

    for rel_path in ("backend/app/config.py", "docs/AGENTS.md"):
        target = tmp_path / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("# product/docs change\n", encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=tmp_path, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", f"modify {rel_path}"], cwd=tmp_path, check=True, capture_output=True)
        sha = subprocess.run(
            ["git", "-C", str(tmp_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

        seen_cmds.clear()
        report = run_verifier(tmp_path, phase=0, strict_clean=False, commit_sha=sha)
        assert report["status"] == "VERIFIED"
        assert len(seen_cmds) == 1
        cmd = seen_cmds[0]
        assert "-n" not in cmd
        assert "--basetemp" not in cmd
        for guard_file in build_verifier.CORE_HARNESS_GUARD_TESTS:
            assert guard_file in cmd


def test_xdist_available_matches_interpreter_and_probes_external(monkeypatch) -> None:
    """Contract: _xdist_available checks importlib for sys.executable and probes external pytest commands."""
    assert build_verifier._xdist_available() is True
    assert build_verifier._xdist_available([sys.executable, "-m", "pytest"]) is True

    monkeypatch.setattr(build_verifier.importlib.util, "find_spec", lambda _name: None)
    assert build_verifier._xdist_available([sys.executable, "-m", "pytest"]) is False

    # External python -m pytest probes target interpreter
    monkeypatch.setattr(
        build_verifier,
        "run_managed_cmd",
        lambda cmd, **_kw: subprocess.CompletedProcess(
            args=cmd,
            returncode=1 if "missing_py" in cmd[0] else 0,
            stdout="--numprocesses",
            stderr="",
        ),
    )
    assert build_verifier._xdist_available(["/opt/missing_py", "-m", "pytest"]) is False
    assert build_verifier._xdist_available(["/opt/good_py", "-m", "pytest"]) is True
    assert build_verifier._xdist_available(["/opt/good_pytest"]) is True


def test_build_verifier_default_timeouts_match_windows_budgets() -> None:
    """Contract: Default timeouts are total=1200.0s, step=600.0s, slow diagnostic=180.0s."""
    assert build_verifier.DEFAULT_TOTAL_TIMEOUT_SEC == 1200.0
    assert build_verifier.DEFAULT_STEP_TIMEOUT_SEC == 600.0
    assert build_verifier.BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC == 180.0

    parser = build_verifier._build_parser()
    args = parser.parse_args([])
    assert args.step_timeout == 600.0
    assert args.total_timeout == 1200.0

    help_text = parser.format_help()
    assert "Default: 600." in help_text
    assert "Default: 1200." in help_text


def test_build_verifier_slow_backend_pytest_diagnostic_preserves_schema_and_status(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    """Contract: Slow backend_pytest appends SLOW_STEP diagnostic without altering schema or exit status.

    Defect caught: Missing slow-step warning on overloaded runs or schema drift breaking receipt.py.
    """
    expected_keys = {
        "name",
        "command",
        "cwd",
        "status",
        "exit_code",
        "duration_ms",
        "stdout_sha256",
        "stderr_sha256",
        "summary",
    }
    slow_script = tmp_path / "fake_backend_pytest.py"
    slow_script.write_text(
        "import time\ntime.sleep(0.12)\nprint('12 passed in 0.12s')\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(build_verifier, "BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC", 0.05)
    slow_step = build_verifier._run_step(
        "backend_pytest",
        [sys.executable, str(slow_script)],
        cwd=tmp_path,
        check_pytest=True,
        step_timeout_sec=5.0,
    )
    assert set(slow_step.keys()) == expected_keys
    assert slow_step["status"] == "PASSED"
    assert slow_step["exit_code"] == 0
    assert "SLOW_STEP:" in slow_step["summary"]
    assert "12 passed" in slow_step["summary"]

    # Non-backend_pytest steps must not emit backend_pytest slow diagnostic tag.
    other_step = build_verifier._run_step(
        "harness_pytest",
        [sys.executable, str(slow_script)],
        cwd=tmp_path,
        check_pytest=True,
        step_timeout_sec=5.0,
    )
    assert set(other_step.keys()) == expected_keys
    assert other_step["status"] == "PASSED"
    assert "SLOW_STEP:" not in other_step["summary"]

    # Fast backend_pytest below threshold omits SLOW_STEP tag.
    monkeypatch.setattr(build_verifier, "BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC", 180.0)
    fast_step = build_verifier._run_step(
        "backend_pytest",
        [sys.executable, str(slow_script)],
        cwd=tmp_path,
        check_pytest=True,
        step_timeout_sec=5.0,
    )
    assert fast_step["status"] == "PASSED"
    assert "SLOW_STEP:" not in fast_step["summary"]

    # Non-JSON CLI output includes concise slow-step note while returning exit code 0.
    monkeypatch.setattr(
        build_verifier,
        "run_verifier",
        lambda *_a, **_kw: {
            "status": "VERIFIED",
            "phase": 6,
            "source_mode": "worktree",
            "git_sha": "0" * 40,
            "worktree_dirty": False,
            "steps": [slow_step],
        },
    )
    rc = build_verifier.main(["--root", str(tmp_path), "--phase", "6"])
    assert rc == 0
    out_text = capsys.readouterr().out
    assert "backend_pytest: PASSED" in out_text
    assert "[SLOW_STEP:" in out_text




