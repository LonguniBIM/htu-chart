"""Executable build-verifier gate (test-required.md §8).

Runs all deterministic checks on an immutable commit snapshot (or worktree when
``--commit`` is omitted), enforces bounded step/total subprocess timeouts, fails
visibly when zero tests are collected, and prevents unverified completion claims.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from harness.scripts.schema_utils import (
        changed_files_for_commit,
        cleanup_readonly_tree,
        close_job_handle,
        is_strict_bool,
        is_strict_int,
        materialize_frozen_tree,
        needs_full_harness_suite,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
    )
except ImportError:
    from schema_utils import (
        changed_files_for_commit,
        cleanup_readonly_tree,
        close_job_handle,
        is_strict_bool,
        is_strict_int,
        materialize_frozen_tree,
        needs_full_harness_suite,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]
PYTEST_PASSED_RE = re.compile(r"(\d+)\s+passed")
PYTEST_ZERO_RE = re.compile(r"(?:collected\s+0\s+items|no\s+tests\s+ran)", re.IGNORECASE)
DEFAULT_STEP_TIMEOUT_SEC = 600.0
DEFAULT_TOTAL_TIMEOUT_SEC = 1200.0
BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC = 180.0
FULL_HARNESS_SUITE: list[str] = ["harness/tests"]
FULL_HARNESS_WORKERS = 8

CORE_HARNESS_GUARD_TESTS: tuple[str, ...] = (
    "harness/tests/test_arch_check.py",
    "harness/tests/test_brief_gate.py",
    "harness/tests/test_safety_hook.py",
    "harness/tests/test_verify_app.py",
)


def _select_harness_pytest_targets(
    target_root: Path,
    changed_files: list[str] | None,
    *,
    force_full: bool = False,
) -> list[str]:
    """Run full harness/tests when harness/.agents changed, else core guard suite."""
    if force_full or needs_full_harness_suite(changed_files):
        return list(FULL_HARNESS_SUITE)
    if not all((target_root / rel).is_file() for rel in CORE_HARNESS_GUARD_TESTS):
        return list(FULL_HARNESS_SUITE)
    return list(CORE_HARNESS_GUARD_TESTS)


def _xdist_available(
    pytest_cmd: list[str] | None = None,
    *,
    env: dict[str, str] | None = None,
) -> bool:
    """Return True when ``pytest-xdist`` is available for the interpreter running ``pytest_cmd``."""
    if not pytest_cmd:
        return importlib.util.find_spec("xdist") is not None
    try:
        if pytest_cmd[0] == sys.executable or Path(pytest_cmd[0]).resolve() == Path(sys.executable).resolve():
            return importlib.util.find_spec("xdist") is not None
    except OSError:
        pass
    try:
        if len(pytest_cmd) >= 3 and pytest_cmd[1] == "-m":
            probe_cmd = [
                pytest_cmd[0],
                "-c",
                "import importlib.util, sys; sys.exit(0 if importlib.util.find_spec('xdist') is not None else 1)",
            ]
            proc = run_managed_cmd(probe_cmd, env=env, timeout_sec=15.0)
            return proc.returncode == 0
        proc = run_managed_cmd([*pytest_cmd, "--help"], env=env, timeout_sec=15.0)
        return proc.returncode == 0 and (
            "--numprocesses" in proc.stdout or "-n numprocesses" in proc.stdout
        )
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return False


def _resolve_research_venv_python(root: Path) -> Path | None:
    env_venv = os.environ.get("BT7H_RESEARCH_VENV", "").strip()
    candidates: list[Path] = []
    if env_venv:
        base = Path(env_venv)
        candidates.extend([base / "Scripts" / "python.exe", base / "bin" / "python"])
    sibling = root.parent / "bt7h-research-venv"
    candidates.extend([sibling / "Scripts" / "python.exe", sibling / "bin" / "python"])
    for cand in candidates:
        if cand.is_file():
            return cand
    return None


def _validate_vitest_report(report_path: Path) -> tuple[bool, str, dict[str, int] | None]:
    """Validate structured Vitest JSON output strictly against zero-test and bool-as-int bypasses."""
    if not report_path.is_file():
        return False, "Vitest JSON report missing after frontend_test exited 0.", None
    try:
        raw = report_path.read_text(encoding="utf-8")
        report = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, f"Malformed Vitest JSON report: {exc}", None

    if not isinstance(report, dict):
        return False, f"Vitest JSON report must be a JSON object, got {type(report).__name__}.", None

    success = report.get("success")
    if not is_strict_bool(success) or success is not True:
        return False, f"Vitest report 'success' must be boolean True, got {success!r}.", None

    failed_suites = report.get("numFailedTestSuites")
    if not is_strict_int(failed_suites) or failed_suites != 0:
        return False, f"Vitest report 'numFailedTestSuites' must be integer 0, got {failed_suites!r}.", None

    failed_tests = report.get("numFailedTests")
    if not is_strict_int(failed_tests) or failed_tests != 0:
        return False, f"Vitest report 'numFailedTests' must be integer 0, got {failed_tests!r}.", None

    total_tests = report.get("numTotalTests")
    if not is_strict_int(total_tests) or total_tests < 1:
        return False, f"Vitest report 'numTotalTests' must be >= 1 (zero tests executed), got {total_tests!r}.", None

    passed_tests = report.get("numPassedTests")
    if not is_strict_int(passed_tests) or passed_tests < 1:
        return False, f"Vitest report 'numPassedTests' must be >= 1, got {passed_tests!r}.", None

    return (
        True,
        "",
        {
            "numTotalTests": total_tests,
            "numPassedTests": passed_tests,
            "numFailedTests": failed_tests,
            "numFailedTestSuites": failed_suites,
        },
    )


def _run_frontend_test_step(
    *,
    pnpm_cmd: list[str],
    frontend_dir: Path,
    target_root: Path,
    scripts: Any,
    step_timeout_sec: float,
    deadline: float | None,
    isolated_env: dict[str, str] | None,
) -> dict[str, Any]:
    """Run mandatory Vitest suite with structured JSON report validation."""
    has_test_script = (
        isinstance(scripts, dict)
        and isinstance(scripts.get("test"), str)
        and bool(scripts["test"].strip())
    )
    if not has_test_script:
        return {
            "name": "frontend_test",
            "command": [*pnpm_cmd, "--dir", str(frontend_dir), "test"],
            "cwd": str(target_root),
            "status": "BLOCKED",
            "exit_code": 2,
            "duration_ms": 0,
            "stdout_sha256": _sha256_text(""),
            "stderr_sha256": _sha256_text(""),
            "summary": "Required frontend/package.json scripts.test missing, empty, or invalid.",
        }

    vitest_temp = tempfile.TemporaryDirectory(prefix="bv-vitest-")
    try:
        report_path = Path(vitest_temp.name) / "vitest-report.json"
        cmd = [
            *pnpm_cmd,
            "--dir",
            str(frontend_dir),
            "test",
            "--reporter=default",
            "--reporter=json",
            f"--outputFile={report_path}",
        ]
        try:
            step = _run_step(
                "frontend_test",
                cmd,
                cwd=target_root,
                check_pytest=False,
                step_timeout_sec=step_timeout_sec,
                deadline=deadline,
                env=isolated_env,
                block_on_infra_error=True,
            )
        except (OSError, RuntimeError) as exc:
            err_msg = str(exc)
            return {
                "name": "frontend_test",
                "command": cmd,
                "cwd": str(target_root),
                "status": "BLOCKED",
                "exit_code": 2,
                "duration_ms": 0,
                "stdout_sha256": _sha256_text(""),
                "stderr_sha256": _sha256_text(err_msg),
                "summary": f"SPAWN_ERROR ({type(exc).__name__}): {err_msg}",
            }
        if step["status"] == "PASSED" and step["exit_code"] == 0:
            ok, reason, metrics = _validate_vitest_report(report_path)
            if ok and metrics is not None:
                step["vitest_report"] = metrics
            else:
                step["status"] = "FAILED"
                step["exit_code"] = 1
                existing_summary = step.get("summary", "")
                step["summary"] = f"{reason} | {existing_summary}" if existing_summary else reason
        return step
    finally:
        try:
            vitest_temp.cleanup()
        except OSError:
            cleanup_readonly_tree(Path(vitest_temp.name))


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()


def _resolve_tool(name: str, python_module: str | None = None) -> list[str]:
    for candidate in (f"{name}.cmd", f"{name}.exe", name):
        found = shutil.which(candidate)
        if found:
            if found.lower().endswith(".ps1"):
                return ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", found]
            return [found]
    ps1 = shutil.which(f"{name}.ps1")
    if ps1:
        return ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ps1]
    if python_module:
        return [sys.executable, "-m", python_module]
    raise FileNotFoundError(f"Required tool '{name}' not found on PATH.")


def _resolve_backend_venv_python(root: Path) -> Path | None:
    for rel in (Path("backend/.venv/Scripts/python.exe"), Path("backend/.venv/bin/python")):
        candidate = root / rel
        if candidate.is_file():
            return candidate
    return None


def _run_cmd(
    cmd: list[str],
    cwd: Path,
    *,
    timeout_sec: float | None = None,
    env: dict[str, str] | None = None,
) -> tuple[int, str, str, bool, str | None]:
    try:
        proc, job_handle = spawn_managed_process(
            cmd,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
        )
    except (OSError, RuntimeError) as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        return 1, "", err_msg, False, err_msg
    try:
        stdout, stderr = proc.communicate(timeout=timeout_sec if timeout_sec and timeout_sec > 0 else None)
        return (proc.returncode if proc.returncode is not None else 1), stdout or "", stderr or "", False, None
    except subprocess.TimeoutExpired:
        terminate_process_tree(proc, job_handle=job_handle)
        job_handle = None
        try:
            stdout, stderr = proc.communicate(timeout=2.0)
        except subprocess.TimeoutExpired:
            stdout, stderr = "", ""
        return 124, stdout or "", stderr or "", True, None
    finally:
        close_job_handle(job_handle)


def _run_step(
    name: str,
    cmd: list[str],
    cwd: Path,
    *,
    check_pytest: bool = False,
    step_timeout_sec: float = 180.0,
    deadline: float | None = None,
    env: dict[str, str] | None = None,
    block_on_infra_error: bool = False,
) -> dict[str, Any]:
    effective_timeout: float | None = step_timeout_sec if step_timeout_sec > 0 else None
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "name": name,
                "command": cmd,
                "cwd": str(cwd),
                "status": "BLOCKED" if block_on_infra_error else "FAILED",
                "exit_code": 2 if block_on_infra_error else 124,
                "duration_ms": 0,
                "stdout_sha256": _sha256_text(""),
                "stderr_sha256": _sha256_text(""),
                "summary": "TIMED_OUT: total_timeout_sec exhausted before step started.",
            }
        effective_timeout = min(effective_timeout, remaining) if effective_timeout is not None else remaining

    start = time.monotonic()
    exit_code, stdout, stderr, timed_out, spawn_error = _run_cmd(
        cmd, cwd=cwd, timeout_sec=effective_timeout, env=env
    )
    duration_ms = int((time.monotonic() - start) * 1000)
    combined = f"{stdout}\n{stderr}".strip()
    status = "PASSED" if exit_code == 0 else "FAILED"
    note = ""

    if timed_out:
        status = "BLOCKED" if block_on_infra_error else "FAILED"
        exit_code = 2 if block_on_infra_error else 124
        timeout_str = f"{effective_timeout:.2f}s" if effective_timeout is not None else "unknown"
        note = f"TIMED_OUT after {timeout_str}"
    elif spawn_error is not None:
        status = "BLOCKED" if block_on_infra_error else "FAILED"
        exit_code = 2 if block_on_infra_error else 1
    elif check_pytest:
        if exit_code == 5 or PYTEST_ZERO_RE.search(combined) or not PYTEST_PASSED_RE.search(combined):
            status = "FAILED"
            note = "Zero tests collected/passed (test-required.md §8 forbids empty test gate)."
            if exit_code == 0:
                exit_code = 1

    if (
        name == "backend_pytest"
        and not timed_out
        and (duration_ms / 1000.0) > BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC
    ):
        slow_note = (
            f"SLOW_STEP: backend_pytest took {duration_ms / 1000.0:.1f}s "
            f"(>{BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC:.0f}s diagnostic threshold)"
        )
        note = f"{note} | {slow_note}" if note else slow_note

    if spawn_error is not None:
        summary = f"SPAWN_ERROR: {spawn_error}"
    else:
        last_lines = [ln for ln in combined.splitlines() if ln.strip()][-6:]
        summary = " | ".join(last_lines)
        if note:
            summary = f"{note} | {summary}" if summary else note

    return {
        "name": name,
        "command": cmd,
        "cwd": str(cwd),
        "status": status,
        "exit_code": exit_code,
        "duration_ms": duration_ms,
        "stdout_sha256": _sha256_text(stdout),
        "stderr_sha256": _sha256_text(stderr),
        "summary": summary,
    }


def _git_snapshot(root: Path, *, timeout_sec: float = 60.0) -> dict[str, Any]:
    rev = run_managed_cmd(["git", "-C", str(root), "rev-parse", "HEAD"], timeout_sec=timeout_sec)
    status_proc = run_managed_cmd(["git", "-C", str(root), "status", "--porcelain"], timeout_sec=timeout_sec)
    dirty_files = [ln for ln in status_proc.stdout.splitlines() if ln.strip()] if status_proc.returncode == 0 else []
    return {
        "initialized": rev.returncode == 0,
        "git_sha": rev.stdout.strip() if rev.returncode == 0 else None,
        "worktree_dirty": bool(dirty_files),
        "dirty_files": dirty_files,
    }


def _isolated_python_env(live_root: Path, target_root: Path) -> dict[str, str]:
    env = os.environ.copy()
    guard_dir = target_root.parent / "_site_guard"
    guard_dir.mkdir(parents=True, exist_ok=True)
    sitecustomize = guard_dir / "sitecustomize.py"
    sitecustomize.write_text(
        "\n".join(
            [
                "import os",
                "import sys",
                "from pathlib import Path",
                "",
                "_live = os.environ.get('TOPSTEP_LIVE_ROOT')",
                "_frozen = os.environ.get('TOPSTEP_FROZEN_ROOT')",
                "_venv = os.environ.get('TOPSTEP_VENV_ROOT')",
                "if _live and _frozen:",
                "    live_p = Path(_live).resolve()",
                "    frozen_p = Path(_frozen).resolve()",
                "    venv_p = Path(_venv).resolve() if _venv else None",
                "",
                "    def _allowed(entry: str) -> bool:",
                "        try:",
                "            p = Path(entry).resolve() if entry else Path.cwd().resolve()",
                "        except OSError:",
                "            return True",
                "        if p == frozen_p or p.is_relative_to(frozen_p):",
                "            return True",
                "        if venv_p is not None and (p == venv_p or p.is_relative_to(venv_p)):",
                "            return True",
                "        if p == live_p or p.is_relative_to(live_p):",
                "            return False",
                "        return True",
                "",
                "    sys.path[:] = [e for e in sys.path if _allowed(e)]",
                "",
            ]
        ),
        encoding="utf-8",
    )

    py_paths = [str(guard_dir)]
    backend_dir = target_root / "backend"
    if backend_dir.is_dir():
        py_paths.append(str(backend_dir))
    py_paths.append(str(target_root))
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    env["TOPSTEP_LIVE_ROOT"] = str(live_root.resolve())
    env["TOPSTEP_FROZEN_ROOT"] = str(target_root.resolve())
    env["UV_NO_SYNC"] = "1"
    venv_root = live_root / "backend" / ".venv"
    if venv_root.is_dir():
        env["TOPSTEP_VENV_ROOT"] = str(venv_root.resolve())
    else:
        env.pop("TOPSTEP_VENV_ROOT", None)
    return env


def _attach_dir_link(link_path: Path, target_path: Path) -> bool:
    """Attach a temporary directory junction (Windows) or symlink (POSIX) if absent."""
    if link_path.exists() or link_path.is_symlink() or not target_path.is_dir():
        return False
    link_path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        proc = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link_path), str(target_path.resolve())],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"Failed to create directory junction '{link_path}' -> '{target_path}': "
                f"{(proc.stderr or proc.stdout).strip()}"
            )
    else:
        os.symlink(str(target_path.resolve()), str(link_path), target_is_directory=True)
    return True


def _detach_dir_link(link_path: Path) -> None:
    """Detach only the junction/symlink itself without mutating or deleting target contents."""
    try:
        if link_path.is_symlink():
            link_path.unlink(missing_ok=True)
        elif os.name == "nt" and link_path.exists():
            os.rmdir(link_path)
        elif link_path.exists():
            link_path.unlink(missing_ok=True)
    except OSError:
        pass


def _remaining_budget(deadline: float | None, default: float = 60.0) -> float:
    if deadline is None:
        return default
    rem = deadline - time.monotonic()
    if rem <= 0:
        raise TimeoutError("TIMED_OUT: total_timeout_sec exhausted.")
    return min(default, rem)


def _check_sibling_upstream_fork(root: Path, deadline: float | None) -> dict[str, Any]:
    """Enforce ARCH-006 against the real sibling ``../lightweight-charts`` even in ``--commit`` mode."""
    sibling = root.parent / "lightweight-charts"
    cmd = ["git", "-C", str(sibling), "status", "--porcelain"]
    if not (sibling / ".git").exists():
        return {
            "name": "upstream_fork_clean",
            "command": cmd,
            "cwd": str(root),
            "status": "PASSED",
            "exit_code": 0,
            "duration_ms": 0,
            "stdout_sha256": _sha256_text(""),
            "stderr_sha256": _sha256_text(""),
            "summary": "No sibling ../lightweight-charts git worktree present.",
        }

    start = time.monotonic()
    dirty: list[str] = []
    checks = [
        (["git", "-C", str(sibling), "diff", "--name-only"], "unstaged change"),
        (["git", "-C", str(sibling), "diff", "--cached", "--name-only"], "staged change"),
        (["git", "-C", str(sibling), "ls-files", "--others", "--exclude-standard"], "untracked file"),
    ]
    try:
        for git_cmd, kind in checks:
            rem = _remaining_budget(deadline)
            proc = run_managed_cmd(git_cmd, timeout_sec=rem)
            if proc.returncode != 0:
                return {
                    "name": "upstream_fork_clean",
                    "command": git_cmd,
                    "cwd": str(sibling),
                    "status": "FAILED",
                    "exit_code": 1,
                    "duration_ms": int((time.monotonic() - start) * 1000),
                    "stdout_sha256": _sha256_text(proc.stdout or ""),
                    "stderr_sha256": _sha256_text(proc.stderr or ""),
                    "summary": f"ARCH-006: Unable to verify ../lightweight-charts cleanliness ({kind}): {proc.stderr.strip()}",
                }
            for ln in proc.stdout.splitlines():
                item = ln.strip()
                if item:
                    dirty.append(f"{kind}: {item}")
    except (TimeoutError, subprocess.TimeoutExpired) as exc:
        return {
            "name": "upstream_fork_clean",
            "command": cmd,
            "cwd": str(sibling),
            "status": "FAILED",
            "exit_code": 124,
            "duration_ms": int((time.monotonic() - start) * 1000),
            "stdout_sha256": _sha256_text(""),
            "stderr_sha256": _sha256_text(str(exc)),
            "summary": f"TIMED_OUT checking ARCH-006 ../lightweight-charts cleanliness: {exc}",
        }

    duration_ms = int((time.monotonic() - start) * 1000)
    if dirty:
        return {
            "name": "upstream_fork_clean",
            "command": cmd,
            "cwd": str(sibling),
            "status": "FAILED",
            "exit_code": 1,
            "duration_ms": duration_ms,
            "stdout_sha256": _sha256_text("\n".join(dirty)),
            "stderr_sha256": _sha256_text(""),
            "summary": f"ARCH-006: Upstream fork lightweight-charts/ has {len(dirty)} uncommitted change(s): {dirty[0]}",
        }
    return {
        "name": "upstream_fork_clean",
        "command": cmd,
        "cwd": str(sibling),
        "status": "PASSED",
        "exit_code": 0,
        "duration_ms": duration_ms,
        "stdout_sha256": _sha256_text(""),
        "stderr_sha256": _sha256_text(""),
        "summary": "Upstream fork ../lightweight-charts is clean.",
    }


def run_verifier(
    root: Path,
    phase: int = 0,
    strict_clean: bool = False,
    *,
    step_timeout_sec: float = DEFAULT_STEP_TIMEOUT_SEC,
    total_timeout_sec: float = DEFAULT_TOTAL_TIMEOUT_SEC,
    commit_sha: str | None = None,
    frozen_dir: Path | None = None,
    full_harness_tests: bool = False,
) -> dict[str, Any]:
    """Execute all deterministic verification gates on ``root`` or frozen ``commit_sha``."""
    root = root.resolve()
    deadline = (time.monotonic() + total_timeout_sec) if total_timeout_sec > 0 else None
    steps: list[dict[str, Any]] = []

    try:
        snapshot = _git_snapshot(root, timeout_sec=_remaining_budget(deadline))
    except (TimeoutError, subprocess.TimeoutExpired) as exc:
        return {
            "verified_at_utc": datetime.now(timezone.utc).isoformat(),
            "root": str(root),
            "phase": phase,
            "git_sha": None,
            "source_mode": "frozen_commit_archive" if commit_sha is not None else "worktree",
            "worktree_dirty": False,
            "dirty_files": [],
            "status": "FAILED",
            "steps": [
                {
                    "name": "git_snapshot",
                    "command": ["git", "-C", str(root), "rev-parse", "HEAD"],
                    "cwd": str(root),
                    "status": "FAILED",
                    "exit_code": 124,
                    "duration_ms": 0,
                    "stdout_sha256": _sha256_text(""),
                    "stderr_sha256": _sha256_text(str(exc)),
                    "summary": f"TIMED_OUT during git snapshot: {exc}",
                }
            ],
        }

    temp_holder: tempfile.TemporaryDirectory[str] | None = None
    target_root = root
    resolved_sha = snapshot["git_sha"]
    source_mode = "worktree"
    frozen_tree_sha256: str | None = None
    isolated_env: dict[str, str] | None = None
    attached_links: list[Path] = []

    try:
        if commit_sha is not None:
            if frozen_dir is not None:
                dest_dir = frozen_dir.resolve()
            else:
                temp_holder = tempfile.TemporaryDirectory(prefix="bv-frozen-")
                dest_dir = Path(temp_holder.name) / "topstep-chart-app"
            try:
                mat = materialize_frozen_tree(
                    root,
                    commit_sha,
                    dest_dir,
                    timeout_sec=_remaining_budget(deadline),
                )
            except (TimeoutError, subprocess.TimeoutExpired) as exc:
                steps.append(
                    {
                        "name": "git_commit_archive",
                        "command": ["git", "-C", str(root), "archive", "--format=tar", commit_sha],
                        "cwd": str(root),
                        "status": "FAILED",
                        "exit_code": 124,
                        "duration_ms": 0,
                        "stdout_sha256": _sha256_text(""),
                        "stderr_sha256": _sha256_text(str(exc)),
                        "summary": f"TIMED_OUT materializing frozen commit '{commit_sha}': {exc}",
                    }
                )
                return {
                    "verified_at_utc": datetime.now(timezone.utc).isoformat(),
                    "root": str(root),
                    "phase": phase,
                    "git_sha": None,
                    "source_mode": "frozen_commit_archive",
                    "worktree_dirty": snapshot["worktree_dirty"],
                    "dirty_files": snapshot["dirty_files"],
                    "status": "FAILED",
                    "steps": steps,
                }
            except (ValueError, RuntimeError) as exc:
                steps.append(
                    {
                        "name": "git_commit_archive",
                        "command": ["git", "-C", str(root), "archive", "--format=tar", commit_sha],
                        "cwd": str(root),
                        "status": "BLOCKED",
                        "exit_code": 2,
                        "duration_ms": 0,
                        "stdout_sha256": _sha256_text(""),
                        "stderr_sha256": _sha256_text(str(exc)),
                        "summary": f"Unable to materialize frozen commit '{commit_sha}': {exc}",
                    }
                )
                return {
                    "verified_at_utc": datetime.now(timezone.utc).isoformat(),
                    "root": str(root),
                    "phase": phase,
                    "git_sha": None,
                    "source_mode": "frozen_commit_archive",
                    "worktree_dirty": snapshot["worktree_dirty"],
                    "dirty_files": snapshot["dirty_files"],
                    "status": "BLOCKED",
                    "steps": steps,
                }
            target_root = Path(mat["dest_dir"])
            resolved_sha = mat["candidate_sha"]
            frozen_tree_sha256 = mat["frozen_tree_sha256"]
            source_mode = "frozen_commit_archive"
            isolated_env = _isolated_python_env(root, target_root)

        if strict_clean and (not snapshot["initialized"] or snapshot["worktree_dirty"]):
            steps.append(
                {
                    "name": "git_strict_clean",
                    "command": ["git", "-C", str(root), "status", "--porcelain"],
                    "cwd": str(root),
                    "status": "FAILED",
                    "exit_code": 1,
                    "duration_ms": 0,
                    "stdout_sha256": _sha256_text(""),
                    "stderr_sha256": _sha256_text(""),
                    "summary": "Strict clean check failed: repository is uninitialized or has uncommitted changes.",
                }
            )

        steps.append(
            _run_step(
                "arch_check",
                [sys.executable, str(target_root / "harness" / "scripts" / "arch_check.py"), "--root", str(target_root), "--json"],
                cwd=target_root,
                step_timeout_sec=step_timeout_sec,
                deadline=deadline,
                env=isolated_env,
            )
        )
        if target_root != root:
            steps.append(_check_sibling_upstream_fork(root, deadline))

        ruff_cmd = _resolve_tool("ruff", python_module="ruff")
        steps.append(
            _run_step(
                "harness_ruff",
                [*ruff_cmd, "check", "harness"],
                cwd=target_root,
                step_timeout_sec=step_timeout_sec,
                deadline=deadline,
                env=isolated_env,
            )
        )

        pytest_cmd = _resolve_tool("pytest", python_module="pytest")
        changed_files = changed_files_for_commit(root, resolved_sha) if commit_sha else None
        harness_pytest_targets = _select_harness_pytest_targets(
            target_root,
            changed_files,
            force_full=full_harness_tests,
        )
        full_suite = harness_pytest_targets == FULL_HARNESS_SUITE
        if full_suite:
            if not _xdist_available(pytest_cmd, env=isolated_env):
                steps.append(
                    {
                        "name": "harness_pytest",
                        "command": [
                            *pytest_cmd,
                            *harness_pytest_targets,
                            "-n",
                            str(FULL_HARNESS_WORKERS),
                            "-q",
                        ],
                        "cwd": str(target_root),
                        "status": "BLOCKED",
                        "exit_code": 2,
                        "duration_ms": 0,
                        "stdout_sha256": _sha256_text(""),
                        "stderr_sha256": _sha256_text(""),
                        "summary": (
                            "pytest-xdist is required to run the full harness/tests suite in parallel. "
                            "Install it with: python -m pip install -r harness/requirements-verifier.txt"
                        ),
                    }
                )
            else:
                basetemp = Path(tempfile.mkdtemp(prefix="bv-"))
                try:
                    steps.append(
                        _run_step(
                            "harness_pytest",
                            [
                                *pytest_cmd,
                                *harness_pytest_targets,
                                "-n",
                                str(FULL_HARNESS_WORKERS),
                                "-q",
                                "--basetemp",
                                str(basetemp),
                            ],
                            cwd=target_root,
                            check_pytest=True,
                            step_timeout_sec=step_timeout_sec,
                            deadline=deadline,
                            env=isolated_env,
                        )
                    )
                finally:
                    try:
                        cleanup_readonly_tree(basetemp)
                    except OSError as exc:
                        print(
                            f"[build_verifier] WARNING: failed to cleanup basetemp '{basetemp}': {exc}",
                            file=sys.stderr,
                        )
        else:
            steps.append(
                _run_step(
                    "harness_pytest",
                    [*pytest_cmd, *harness_pytest_targets, "-q"],
                    cwd=target_root,
                    check_pytest=True,
                    step_timeout_sec=step_timeout_sec,
                    deadline=deadline,
                    env=isolated_env,
                )
            )

        if (
            changed_files is not None
            and any(p.startswith("research/") for p in changed_files)
            and (target_root / "research" / "tests").is_dir()
        ):
            research_python = _resolve_research_venv_python(root)
            if research_python is not None:
                research_env = dict(isolated_env) if isolated_env is not None else dict(os.environ)
                research_env["POLARS_MAX_THREADS"] = "2"
                steps.append(
                    _run_step(
                        "research_pytest",
                        [str(research_python), "-m", "pytest", "research/tests", "-q"],
                        cwd=target_root,
                        check_pytest=True,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=research_env,
                    )
                )

        backend_dir = target_root / "backend"
        if (backend_dir / "pyproject.toml").is_file():
            venv_python = _resolve_backend_venv_python(root)
            if venv_python is not None:
                steps.append(
                    _run_step(
                        "backend_ruff",
                        [str(venv_python), "-m", "ruff", "check", "."],
                        cwd=backend_dir,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=isolated_env,
                    )
                )
                steps.append(
                    _run_step(
                        "backend_pytest",
                        [str(venv_python), "-m", "pytest", "-q"],
                        cwd=backend_dir,
                        check_pytest=True,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=isolated_env,
                    )
                )
            elif target_root != root:
                steps.append(
                    {
                        "name": "backend_suite",
                        "command": ["uv", "run", "--directory", str(backend_dir), "pytest", "-q"],
                        "cwd": str(target_root),
                        "status": "BLOCKED",
                        "exit_code": 2,
                        "duration_ms": 0,
                        "stdout_sha256": _sha256_text(""),
                        "stderr_sha256": _sha256_text(""),
                        "summary": (
                            "Frozen commit-archive verification requires an existing backend/.venv in the live root "
                            "and refuses to run 'uv run' inside the frozen tree."
                        ),
                    }
                )
            else:
                uv_cmd = _resolve_tool("uv")
                steps.append(
                    _run_step(
                        "backend_ruff",
                        [*uv_cmd, "run", "--directory", str(backend_dir), "ruff", "check", "."],
                        cwd=target_root,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=isolated_env,
                    )
                )
                steps.append(
                    _run_step(
                        "backend_pytest",
                        [*uv_cmd, "run", "--directory", str(backend_dir), "pytest", "-q"],
                        cwd=target_root,
                        check_pytest=True,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=isolated_env,
                    )
                )
        elif phase >= 1:
            steps.append(
                {
                    "name": "backend_suite",
                    "command": ["uv", "run", "--directory", str(backend_dir), "pytest", "-q"],
                    "cwd": str(target_root),
                    "status": "BLOCKED",
                    "exit_code": 2,
                    "duration_ms": 0,
                    "stdout_sha256": _sha256_text(""),
                    "stderr_sha256": _sha256_text(""),
                    "summary": f"Required backend/pyproject.toml missing for phase {phase}.",
                }
            )

        frontend_dir = target_root / "frontend"
        pkg_json = frontend_dir / "package.json"
        if pkg_json.is_file():
            if target_root != root:
                live_node_modules = root / "frontend" / "node_modules"
                frozen_node_modules = frontend_dir / "node_modules"
                if _attach_dir_link(frozen_node_modules, live_node_modules):
                    attached_links.append(frozen_node_modules)
                live_lwc = root.parent / "lightweight-charts"
                frozen_lwc = target_root.parent / "lightweight-charts"
                if _attach_dir_link(frozen_lwc, live_lwc):
                    attached_links.append(frozen_lwc)

            pnpm_cmd = _resolve_tool("pnpm")
            pkg_data = json.loads(pkg_json.read_text(encoding="utf-8"))
            scripts = pkg_data.get("scripts") if isinstance(pkg_data, dict) else None
            steps.append(
                _run_step(
                    "frontend_typecheck",
                    [*pnpm_cmd, "--dir", str(frontend_dir), "typecheck"],
                    cwd=target_root,
                    check_pytest=False,
                    step_timeout_sec=step_timeout_sec,
                    deadline=deadline,
                    env=isolated_env,
                )
            )
            steps.append(
                _run_step(
                    "frontend_build",
                    [*pnpm_cmd, "--dir", str(frontend_dir), "build"],
                    cwd=target_root,
                    check_pytest=False,
                    step_timeout_sec=step_timeout_sec,
                    deadline=deadline,
                    env=isolated_env,
                )
            )
            if isinstance(scripts, dict) and "lint" in scripts:
                steps.append(
                    _run_step(
                        "frontend_lint",
                        [*pnpm_cmd, "--dir", str(frontend_dir), "lint"],
                        cwd=target_root,
                        check_pytest=False,
                        step_timeout_sec=step_timeout_sec,
                        deadline=deadline,
                        env=isolated_env,
                    )
                )
            steps.append(
                _run_frontend_test_step(
                    pnpm_cmd=pnpm_cmd,
                    frontend_dir=frontend_dir,
                    target_root=target_root,
                    scripts=scripts,
                    step_timeout_sec=step_timeout_sec,
                    deadline=deadline,
                    isolated_env=isolated_env,
                )
            )
        elif phase >= 3:
            steps.append(
                {
                    "name": "frontend_suite",
                    "command": ["pnpm", "--dir", str(frontend_dir), "build"],
                    "cwd": str(target_root),
                    "status": "BLOCKED",
                    "exit_code": 2,
                    "duration_ms": 0,
                    "stdout_sha256": _sha256_text(""),
                    "stderr_sha256": _sha256_text(""),
                    "summary": f"Required frontend/package.json missing for phase {phase}.",
                }
            )
    finally:
        for link_path in reversed(attached_links):
            _detach_dir_link(link_path)
        if temp_holder is not None:
            cleanup_readonly_tree(Path(temp_holder.name))

    statuses = {s["status"] for s in steps}
    if "FAILED" in statuses:
        overall = "FAILED"
    elif "BLOCKED" in statuses:
        overall = "BLOCKED"
    else:
        overall = "VERIFIED"

    report: dict[str, Any] = {
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "root": str(root),
        "phase": phase,
        "git_sha": resolved_sha,
        "source_mode": source_mode,
        "worktree_dirty": snapshot["worktree_dirty"],
        "dirty_files": snapshot["dirty_files"],
        "status": overall,
        "steps": steps,
    }
    if frozen_tree_sha256 is not None:
        report["frozen_tree_sha256"] = frozen_tree_sha256
    return report


def _sync_g3_ledger_if_applicable(
    *,
    report: dict[str, Any],
    out_path: Path | None,
    repo_root: Path,
) -> Path | None:
    """Auto-sync harness/runs/<root_task_id>/ledger.json to REVIEW_FROZEN_G4 on VERIFIED G3."""
    if report.get("status") != "VERIFIED" or out_path is None:
        return None
    git_sha = str(report.get("git_sha") or "").strip()
    if len(git_sha) != 40:
        return None
    resolved_root = repo_root.resolve()
    runs_root = (resolved_root / "harness" / "runs").resolve()
    resolved_out = out_path.resolve()
    try:
        resolved_out.relative_to(runs_root)
    except ValueError:
        return None

    run_dir = resolved_out.parent
    if not (run_dir / "packet.md").is_file():
        return None

    # Find the newest VALID readiness*.json in run_dir.
    readiness_candidates = sorted(
        (p for p in run_dir.glob("readiness*.json") if p.is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    readiness_data: dict[str, Any] | None = None
    for cand in readiness_candidates:
        try:
            parsed = json.loads(cand.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(parsed, dict) and parsed.get("status") == "VALID":
            readiness_data = parsed
            break
    if readiness_data is None:
        return None

    root_task_id = str(readiness_data.get("root_task_id") or readiness_data.get("task_id") or "").strip()
    task_id = str(readiness_data.get("task_id") or root_task_id).strip()
    packet_version = int(readiness_data.get("packet_version") or 1)
    base_sha = str(readiness_data.get("base_sha") or "").strip()
    budget_usd = float(readiness_data.get("budget_usd") or 6.0)
    if not root_task_id:
        return None

    import importlib

    try:
        _task_runner = importlib.import_module("harness.scripts.task_runner")
    except ImportError:
        _task_runner = importlib.import_module("task_runner")

    return _task_runner.sync_ledger_for_verified_g3(
        root_task_id=root_task_id,
        task_id=task_id,
        packet_version=packet_version,
        base_sha=base_sha,
        candidate_sha=git_sha,
        budget_usd=budget_usd,
        repo_root=resolved_root,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Execute build-verifier checks for topstep-chart-app.")
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    parser.add_argument("--phase", type=int, default=0, choices=range(0, 7))
    parser.add_argument("--strict-clean", action="store_true")
    parser.add_argument("--commit", type=str, default=None, help="Verify an immutable commit archive instead of worktree.")
    parser.add_argument("--step-timeout", type=float, default=DEFAULT_STEP_TIMEOUT_SEC, help="Per-step timeout in seconds. Default: 600.")
    parser.add_argument("--total-timeout", type=float, default=DEFAULT_TOTAL_TIMEOUT_SEC, help="Total verifier timeout in seconds. Default: 1200.")
    parser.add_argument("--full-harness-tests", action="store_true", help="Force full harness/tests suite even when commit does not touch harness/.")
    parser.add_argument("--out", type=Path, default=None, help="Optional JSON output file.")
    parser.add_argument("--json", action="store_true", help="Print JSON summary to stdout.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    frozen_dir = (args.out.resolve().parent / "frozen" / "topstep-chart-app") if (args.commit and args.out) else None
    report = run_verifier(
        args.root,
        phase=args.phase,
        strict_clean=args.strict_clean,
        step_timeout_sec=args.step_timeout,
        total_timeout_sec=args.total_timeout,
        commit_sha=args.commit,
        frozen_dir=frozen_dir,
        full_harness_tests=args.full_harness_tests,
    )
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        if report["status"] == "VERIFIED":
            try:
                _sync_g3_ledger_if_applicable(
                    report=report,
                    out_path=args.out,
                    repo_root=args.root,
                )
            except Exception as exc:
                print(
                    f"[build_verifier] WARNING: failed to sync G3 ledger.json: {exc}",
                    file=sys.stderr,
                )

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(
            f"[build_verifier] status={report['status']} phase={report['phase']} "
            f"mode={report['source_mode']} git_sha={report['git_sha']} dirty={report['worktree_dirty']}"
        )
        for step in report["steps"]:
            line = f"  - {step['name']}: {step['status']} (exit={step['exit_code']}, {step['duration_ms']}ms)"
            if "SLOW_STEP:" in str(step.get("summary", "")):
                line += f" [SLOW_STEP: >{BACKEND_PYTEST_SLOW_DIAGNOSTIC_SEC:.0f}s]"
            print(line)

    if report["status"] == "VERIFIED":
        return 0
    if report["status"] == "BLOCKED":
        return 2
    return 1


if __name__ == "__main__":
    sys.exit(main())
