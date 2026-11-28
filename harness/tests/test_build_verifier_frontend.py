"""Tests for frozen-mode frontend junction/symlink attach & teardown in build_verifier.py."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from harness.scripts import build_verifier
from harness.scripts.build_verifier import run_verifier

REPO_ROOT = Path(__file__).resolve().parents[2]


def _setup_repo_with_frontend(root: Path, scripts: object | None = None) -> None:
    app_dir = root / "topstep-chart-app"
    scripts_dir = app_dir / "harness" / "scripts"
    tests_dir = app_dir / "harness" / "tests"
    frontend_dir = app_dir / "frontend"
    backend_dir = app_dir / "backend"
    backend_tests = backend_dir / "tests"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    tests_dir.mkdir(parents=True, exist_ok=True)
    frontend_dir.mkdir(parents=True, exist_ok=True)
    backend_tests.mkdir(parents=True, exist_ok=True)

    (app_dir / "harness" / "__init__.py").write_text("", encoding="utf-8")
    (scripts_dir / "__init__.py").write_text("", encoding="utf-8")
    (tests_dir / "__init__.py").write_text("", encoding="utf-8")
    shutil.copy2(REPO_ROOT / "harness" / "scripts" / "arch_check.py", scripts_dir / "arch_check.py")
    (tests_dir / "test_sample.py").write_text("def test_ok():\n    assert 2 + 2 == 4\n", encoding="utf-8")
    (backend_dir / "pyproject.toml").write_text('[project]\nname = "mini"\nversion = "0.1.0"\n', encoding="utf-8")
    (backend_tests / "test_ok.py").write_text("def test_backend_ok():\n    assert 1 + 1 == 2\n", encoding="utf-8")
    (app_dir / ".gitignore").write_text("frontend/node_modules/\n", encoding="utf-8")
    effective_scripts: object = (
        {
            "typecheck": "echo typecheck",
            "build": "echo build",
            "lint": "echo lint",
            "test": "echo vitest-ok",
        }
        if scripts is None
        else scripts
    )
    (frontend_dir / "package.json").write_text(
        json.dumps({"name": "frontend", "scripts": effective_scripts}) + "\n",
        encoding="utf-8",
    )

    subprocess.run(["git", "init"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=app_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "frontend base"], cwd=app_dir, check=True, capture_output=True)


def _patch_verifier_tools(monkeypatch, pnpm_script: Path) -> None:
    monkeypatch.setattr(build_verifier, "_resolve_backend_venv_python", lambda _root: Path(sys.executable))
    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: (
            [sys.executable, str(pnpm_script)]
            if name == "pnpm"
            else [sys.executable, "-m", python_module]
            if python_module
            else [sys.executable, "-c", "pass"]
        ),
    )


def _write_fake_pnpm_script(
    path: Path,
    *,
    report_payload: object | None = None,
    raw_report_text: str | None = None,
    skip_report: bool = False,
) -> Path:
    lines = [
        "import json",
        "import sys",
        "from pathlib import Path",
        "args = sys.argv[1:]",
        "idx = args.index('--dir')",
        "script_name = args[idx + 2]",
        "out_file = None",
        "for arg in args:",
        "    if arg.startswith('--outputFile='):",
        "        out_file = Path(arg.split('=', 1)[1])",
        "        break",
        "if script_name == 'test' and out_file is not None:",
    ]
    if skip_report:
        lines.append("    pass")
    elif raw_report_text is not None:
        lines.append(f"    out_file.write_text({raw_report_text!r}, encoding='utf-8')")
    else:
        payload = (
            {
                "success": True,
                "numTotalTests": 3,
                "numPassedTests": 3,
                "numFailedTests": 0,
                "numFailedTestSuites": 0,
            }
            if report_payload is None
            else report_payload
        )
        lines.append(f"    out_file.write_text(json.dumps({payload!r}), encoding='utf-8')")
    lines.extend(["print(f'{script_name}:ok')", "sys.exit(0)"])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_build_verifier_commit_attaches_and_detaches_frontend_junctions(
    tmp_path: Path, monkeypatch
) -> None:
    """Contract: Frozen --commit mode attaches and detaches node_modules and lightweight-charts links safely.

    Defect caught: cleanup_readonly_tree deleting live node_modules/upstream fork or missing junctions in %TEMP%.
    """
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    live_node_modules = app_dir / "frontend" / "node_modules"
    live_node_modules.mkdir(parents=True)
    (live_node_modules / "pkg.txt").write_text("live-pkg", encoding="utf-8")

    live_lwc = tmp_path / "lightweight-charts"
    live_lwc.mkdir(parents=True)
    (live_lwc / "dist.txt").write_text("live-lwc", encoding="utf-8")

    observed: list[tuple[str, bool, bool]] = []
    probe_script = tmp_path / "probe_pnpm.py"
    probe_script.write_text(
        "\n".join(
            [
                "import json",
                "import sys",
                "from pathlib import Path",
                "args = sys.argv[1:]",
                "idx = args.index('--dir')",
                "frontend_dir = Path(args[idx + 1])",
                "script_name = args[idx + 2]",
                "for arg in args:",
                "    if arg.startswith('--outputFile='):",
                "        out_path = Path(arg.split('=', 1)[1])",
                "        out_path.write_text(",
                "            json.dumps({",
                "                'success': True,",
                "                'numTotalTests': 3,",
                "                'numPassedTests': 3,",
                "                'numFailedTests': 0,",
                "                'numFailedTestSuites': 0,",
                "            }),",
                "            encoding='utf-8',",
                "        )",
                "nm_ok = (frontend_dir / 'node_modules' / 'pkg.txt').is_file()",
                "lwc_ok = (frontend_dir.parent.parent / 'lightweight-charts' / 'dist.txt').is_file()",
                "print(f'{script_name}:nm={nm_ok}:lwc={lwc_ok}')",
                "sys.exit(0 if (nm_ok and lwc_ok) else 1)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    real_run_step = build_verifier._run_step

    def _spy_run_step(name: str, cmd: list[str], cwd: Path, **kwargs):
        res = real_run_step(name, cmd, cwd, **kwargs)
        if name.startswith("frontend_"):
            frozen_frontend = cwd / "frontend"
            observed.append(
                (
                    name,
                    (frozen_frontend / "node_modules" / "pkg.txt").is_file(),
                    (cwd.parent / "lightweight-charts" / "dist.txt").is_file(),
                )
            )
        return res

    monkeypatch.setattr(build_verifier, "_run_step", _spy_run_step)
    monkeypatch.setattr(build_verifier, "_resolve_backend_venv_python", lambda _root: Path(sys.executable))
    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: (
            [sys.executable, str(probe_script)]
            if name == "pnpm"
            else [sys.executable, "-m", python_module]
            if python_module
            else [sys.executable, "-c", "pass"]
        ),
    )

    report = run_verifier(app_dir, phase=3, strict_clean=False, commit_sha="HEAD")
    assert report["status"] == "VERIFIED"
    assert [row[0] for row in observed] == [
        "frontend_typecheck",
        "frontend_build",
        "frontend_lint",
        "frontend_test",
    ]
    assert all(nm_ok and lwc_ok for _, nm_ok, lwc_ok in observed)
    assert (live_node_modules / "pkg.txt").exists()
    assert (live_lwc / "dist.txt").exists()

    # Also verify explicit frozen_dir (--out) mode detaches both links after completion
    frozen_out = tmp_path / "out" / "frozen" / "topstep-chart-app"
    report_out = run_verifier(
        app_dir,
        phase=3,
        strict_clean=False,
        commit_sha="HEAD",
        frozen_dir=frozen_out,
    )
    assert report_out["status"] == "VERIFIED"
    assert not (frozen_out / "frontend" / "node_modules").exists()
    assert not (frozen_out.parent / "lightweight-charts").exists()
    assert (live_node_modules / "pkg.txt").exists()
    assert (live_lwc / "dist.txt").exists()


def test_build_verifier_commit_detaches_frontend_junctions_on_step_failure(
    tmp_path: Path, monkeypatch
) -> None:
    """Contract: Teardown detaches both junctions before cleanup even when a frontend step fails.

    Defect caught: Exception or failure leaving live node_modules/lightweight-charts exposed to cleanup.
    """
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    live_node_modules = app_dir / "frontend" / "node_modules"
    live_node_modules.mkdir(parents=True)
    (live_node_modules / "pkg.txt").write_text("live-pkg", encoding="utf-8")

    live_lwc = tmp_path / "lightweight-charts"
    live_lwc.mkdir(parents=True)
    (live_lwc / "dist.txt").write_text("live-lwc", encoding="utf-8")

    monkeypatch.setattr(build_verifier, "_resolve_backend_venv_python", lambda _root: Path(sys.executable))
    monkeypatch.setattr(
        build_verifier,
        "_resolve_tool",
        lambda name, python_module=None: (
            [sys.executable, "-c", "import sys; sys.exit(1)"]
            if name == "pnpm"
            else [sys.executable, "-m", python_module]
            if python_module
            else [sys.executable, "-c", "pass"]
        ),
    )

    frozen_out = tmp_path / "fail_out" / "frozen" / "topstep-chart-app"
    report = run_verifier(
        app_dir,
        phase=3,
        strict_clean=False,
        commit_sha="HEAD",
        frozen_dir=frozen_out,
    )
    assert report["status"] == "FAILED"
    assert not (frozen_out / "frontend" / "node_modules").exists()
    assert not (frozen_out.parent / "lightweight-charts").exists()
    assert (live_node_modules / "pkg.txt").exists()
    assert (live_lwc / "dist.txt").exists()


def _find_step(report: dict, name: str) -> dict:
    for step in report["steps"]:
        if step["name"] == name:
            return step
    raise AssertionError(f"Expected step {name!r} in {[s['name'] for s in report['steps']]}")


def test_h7_frontend_missing_test_script_blocks_verifier(tmp_path: Path, monkeypatch) -> None:
    """H7: Missing, empty, or non-string/non-dict scripts.test in frontend/package.json must BLOCK frontend_test."""
    for idx, scripts in enumerate(
        (
            {"typecheck": "echo ok", "build": "echo ok"},
            {"typecheck": "echo ok", "build": "echo ok", "test": "   "},
            ["test"],
            {"typecheck": "echo ok", "build": "echo ok", "test": 123},
            {"typecheck": "echo ok", "build": "echo ok", "test": True},
        )
    ):
        case_dir = tmp_path / f"case_{idx}"
        _setup_repo_with_frontend(case_dir, scripts=scripts)
        app_dir = case_dir / "topstep-chart-app"
        pnpm_script = _write_fake_pnpm_script(case_dir / "pnpm_ok.py")
        _patch_verifier_tools(monkeypatch, pnpm_script)

        report = run_verifier(app_dir, phase=3, strict_clean=False)
        assert report["status"] == "BLOCKED"
        step = _find_step(report, "frontend_test")
        assert step["status"] == "BLOCKED"
        assert step["exit_code"] == 2
        assert build_verifier.main(["--root", str(app_dir), "--phase", "3"]) == 2


def test_h7_frontend_zero_tests_collected_fails_verifier(tmp_path: Path, monkeypatch) -> None:
    """H7: Vitest exiting 0 with numTotalTests=0 and numPassedTests=0 must FAIL frontend_test."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(
        tmp_path / "pnpm_zero.py",
        report_payload={
            "success": True,
            "numTotalTests": 0,
            "numPassedTests": 0,
            "numFailedTests": 0,
            "numFailedTestSuites": 0,
        },
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "FAILED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "FAILED"
    assert step["exit_code"] == 1


def test_h7_frontend_zero_passed_tests_with_nonzero_total_fails_verifier(tmp_path: Path, monkeypatch) -> None:
    """P1-002: Isolated negative control where numTotalTests > 0 but numPassedTests == 0 must FAIL."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(
        tmp_path / "pnpm_zero_passed.py",
        report_payload={
            "success": True,
            "numTotalTests": 2,
            "numPassedTests": 0,
            "numFailedTests": 0,
            "numFailedTestSuites": 0,
        },
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "FAILED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "FAILED"
    assert step["exit_code"] == 1
    assert "numPassedTests" in step["summary"]
    out_args = [arg for arg in step["command"] if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert report_path.parent.name.startswith("bv-vitest-")
    assert not report_path.parent.exists()


@pytest.mark.parametrize(
    ("case_name", "kwargs"),
    [
        ("missing_report", {"skip_report": True}),
        ("invalid_json", {"raw_report_text": "{not-valid-json"}),
        ("non_dict_json", {"raw_report_text": "[]"}),
        (
            "success_false",
            {
                "report_payload": {
                    "success": False,
                    "numTotalTests": 2,
                    "numPassedTests": 2,
                    "numFailedTests": 0,
                    "numFailedTestSuites": 0,
                }
            },
        ),
        (
            "failed_tests_nonzero",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": 2,
                    "numPassedTests": 1,
                    "numFailedTests": 1,
                    "numFailedTestSuites": 0,
                }
            },
        ),
        (
            "failed_suites_nonzero",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": 2,
                    "numPassedTests": 2,
                    "numFailedTests": 0,
                    "numFailedTestSuites": 1,
                }
            },
        ),
        (
            "bool_for_int",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": 2,
                    "numPassedTests": True,
                    "numFailedTests": 0,
                    "numFailedTestSuites": 0,
                }
            },
        ),
        (
            "success_int_one",
            {
                "report_payload": {
                    "success": 1,
                    "numTotalTests": 2,
                    "numPassedTests": 2,
                    "numFailedTests": 0,
                    "numFailedTestSuites": 0,
                }
            },
        ),
        (
            "bool_for_failed_suites",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": 2,
                    "numPassedTests": 2,
                    "numFailedTests": 0,
                    "numFailedTestSuites": False,
                }
            },
        ),
        (
            "bool_for_failed_tests",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": 2,
                    "numPassedTests": 2,
                    "numFailedTests": False,
                    "numFailedTestSuites": 0,
                }
            },
        ),
        (
            "bool_for_total_tests",
            {
                "report_payload": {
                    "success": True,
                    "numTotalTests": True,
                    "numPassedTests": 2,
                    "numFailedTests": 0,
                    "numFailedTestSuites": 0,
                }
            },
        ),
    ],
)
def test_h7_frontend_invalid_or_failing_vitest_report_fails_verifier(
    tmp_path: Path, monkeypatch, case_name: str, kwargs: dict
) -> None:
    """H7: Exit 0 from pnpm test with missing, malformed, failing, or bool-masquerading JSON report must FAIL."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(tmp_path / f"pnpm_{case_name}.py", **kwargs)
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "FAILED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "FAILED"
    assert step["exit_code"] == 1
    out_args = [arg for arg in step["command"] if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert report_path.parent.name.startswith("bv-vitest-")
    assert not report_path.parent.exists()
    assert not list(app_dir.glob("bv-vitest-*"))


def test_h7_frontend_valid_vitest_report_passes_and_cleans_temp_dir(tmp_path: Path, monkeypatch) -> None:
    """H7: Valid Vitest JSON report passes frontend_test and cleans up temporary report directory."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(
        tmp_path / "pnpm_valid.py",
        report_payload={
            "success": True,
            "numTotalTests": 4,
            "numPassedTests": 4,
            "numFailedTests": 0,
            "numFailedTestSuites": 0,
        },
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "VERIFIED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "PASSED"
    assert step["exit_code"] == 0
    cmd = step["command"]
    assert "--reporter=default" in cmd
    assert "--reporter=json" in cmd
    out_args = [arg for arg in cmd if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert report_path.parent.name.startswith("bv-vitest-")
    assert not report_path.parent.exists()
    assert not report_path.is_relative_to(app_dir)
    assert not list(app_dir.glob("bv-vitest-*"))


def test_h7_frontend_step_timeout_blocks_verifier_and_cleans_temp_dir(tmp_path: Path, monkeypatch) -> None:
    """P1-001: Step timeout or deadline exhaustion on frontend_test must BLOCK (exit 2) and clean temp dir."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = tmp_path / "pnpm_hang_test.py"
    pnpm_script.write_text(
        "\n".join(
            [
                "import sys, time",
                "args = sys.argv[1:]",
                "idx = args.index('--dir')",
                "script_name = args[idx + 2]",
                "if script_name == 'test':",
                "    time.sleep(30)",
                "print(f'{script_name}:ok')",
                "sys.exit(0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    real_run_step = build_verifier._run_step

    def _timeout_only_frontend_test(name: str, cmd: list[str], cwd: Path, **kwargs):
        if name == "frontend_test":
            kwargs["step_timeout_sec"] = 0.4
        return real_run_step(name, cmd, cwd, **kwargs)

    monkeypatch.setattr(build_verifier, "_run_step", _timeout_only_frontend_test)

    report = run_verifier(app_dir, phase=3, strict_clean=False, step_timeout_sec=15.0, total_timeout_sec=30.0)
    assert all(s["status"] == "PASSED" for s in report["steps"] if s["name"] != "frontend_test")
    assert report["status"] == "BLOCKED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "BLOCKED"
    assert step["exit_code"] == 2
    assert "TIMED_OUT" in step["summary"]
    out_args = [arg for arg in step["command"] if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert report_path.parent.name.startswith("bv-vitest-")
    assert not report_path.parent.exists()

    # Also verify pre-step total deadline exhaustion returns BLOCKED (exit 2) and cleans temp dir
    created_temps: list[Path] = []
    real_temp_dir = tempfile.TemporaryDirectory

    def _spy_temp_dir(*args, **kwargs):
        td = real_temp_dir(*args, **kwargs)
        created_temps.append(Path(td.name))
        return td

    monkeypatch.setattr(build_verifier.tempfile, "TemporaryDirectory", _spy_temp_dir)
    expired_step = build_verifier._run_frontend_test_step(
        pnpm_cmd=[sys.executable, str(pnpm_script)],
        frontend_dir=app_dir / "frontend",
        target_root=app_dir,
        scripts={"test": "echo vitest-ok"},
        step_timeout_sec=5.0,
        deadline=time.monotonic() - 1.0,
        isolated_env=None,
    )
    assert expired_step["status"] == "BLOCKED"
    assert expired_step["exit_code"] == 2
    assert "TIMED_OUT" in expired_step["summary"]
    assert len(expired_step["stdout_sha256"]) == 64
    assert len(expired_step["stderr_sha256"]) == 64
    assert len(created_temps) == 1
    assert not created_temps[0].exists()


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: FileNotFoundError("pnpm binary missing"),
        lambda: OSError("spawn permission denied"),
        lambda: RuntimeError("Job Object attach failed"),
    ],
)
def test_h7_frontend_spawn_failure_blocks_verifier_and_cleans_temp_dir(
    tmp_path: Path, monkeypatch, exc_factory
) -> None:
    """P1-001: Spawn failure (OSError/FileNotFoundError/RuntimeError) on frontend_test must BLOCK (exit 2)."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(tmp_path / "pnpm_ok.py")
    _patch_verifier_tools(monkeypatch, pnpm_script)

    created_temps: list[Path] = []
    real_temp_dir = tempfile.TemporaryDirectory

    def _spy_temp_dir(*args, **kwargs):
        td = real_temp_dir(*args, **kwargs)
        created_temps.append(Path(td.name))
        return td

    monkeypatch.setattr(build_verifier.tempfile, "TemporaryDirectory", _spy_temp_dir)

    real_spawn = build_verifier.spawn_managed_process

    def _failing_spawn(cmd, **kwargs):
        if any(isinstance(a, str) and a.startswith("--outputFile=") for a in cmd):
            raise exc_factory()
        return real_spawn(cmd, **kwargs)

    monkeypatch.setattr(build_verifier, "spawn_managed_process", _failing_spawn)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "BLOCKED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "BLOCKED"
    assert step["exit_code"] == 2
    assert len(step["stdout_sha256"]) == 64
    assert len(step["stderr_sha256"]) == 64
    assert step["summary"]
    assert len(created_temps) == 1
    assert not created_temps[0].exists()


def test_h7_frontend_mocked_run_step_spawn_error_blocks_and_cleans_temp_dir(tmp_path: Path, monkeypatch) -> None:
    """P1-001: Even if _run_step itself raises FileNotFoundError/OSError, frontend_test must BLOCK and clean temp."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = _write_fake_pnpm_script(tmp_path / "pnpm_ok.py")
    _patch_verifier_tools(monkeypatch, pnpm_script)

    created_temps: list[Path] = []
    real_temp_dir = tempfile.TemporaryDirectory

    def _spy_temp_dir(*args, **kwargs):
        td = real_temp_dir(*args, **kwargs)
        created_temps.append(Path(td.name))
        return td

    monkeypatch.setattr(build_verifier.tempfile, "TemporaryDirectory", _spy_temp_dir)

    real_run_step = build_verifier._run_step

    def _mock_run_step(name: str, cmd: list[str], cwd: Path, **kwargs):
        if name == "frontend_test":
            raise FileNotFoundError("mocked _run_step missing executable")
        return real_run_step(name, cmd, cwd, **kwargs)

    monkeypatch.setattr(build_verifier, "_run_step", _mock_run_step)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "BLOCKED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "BLOCKED"
    assert step["exit_code"] == 2
    assert len(step["stdout_sha256"]) == 64
    assert len(step["stderr_sha256"]) == 64
    assert "mocked _run_step missing executable" in step["summary"]
    assert len(created_temps) == 1
    assert not created_temps[0].exists()


def test_h7_frontend_nonzero_vitest_exit_fails_not_blocked(tmp_path: Path, monkeypatch) -> None:
    """P1-001: Normal non-zero Vitest exit code (e.g. exit 2) must remain FAILED, not BLOCKED."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = tmp_path / "pnpm_fail_exit2.py"
    pnpm_script.write_text(
        "\n".join(
            [
                "import sys",
                "args = sys.argv[1:]",
                "idx = args.index('--dir')",
                "script_name = args[idx + 2]",
                "if script_name == 'test':",
                "    print('1 test failed', file=sys.stderr)",
                "    sys.exit(2)",
                "print(f'{script_name}:ok')",
                "sys.exit(0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "FAILED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "FAILED"
    assert step["exit_code"] == 2
    out_args = [arg for arg in step["command"] if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert not report_path.parent.exists()


def test_h7_frontend_subprocess_exit_124_without_timeout_stays_failed(tmp_path: Path, monkeypatch) -> None:
    """P1-001: Subprocess exiting 124 without timing out must stay FAILED (exit_code=124), not BLOCKED."""
    _setup_repo_with_frontend(tmp_path)
    app_dir = tmp_path / "topstep-chart-app"
    pnpm_script = tmp_path / "pnpm_fail_exit124.py"
    pnpm_script.write_text(
        "\n".join(
            [
                "import sys",
                "args = sys.argv[1:]",
                "idx = args.index('--dir')",
                "script_name = args[idx + 2]",
                "if script_name == 'test':",
                "    print('vitest exited 124 without timeout', file=sys.stderr)",
                "    sys.exit(124)",
                "print(f'{script_name}:ok')",
                "sys.exit(0)",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    _patch_verifier_tools(monkeypatch, pnpm_script)

    report = run_verifier(app_dir, phase=3, strict_clean=False)
    assert report["status"] == "FAILED"
    step = _find_step(report, "frontend_test")
    assert step["status"] == "FAILED"
    assert step["exit_code"] == 124
    assert build_verifier.main(["--root", str(app_dir), "--phase", "3"]) == 1
    out_args = [arg for arg in step["command"] if isinstance(arg, str) and arg.startswith("--outputFile=")]
    assert len(out_args) == 1
    report_path = Path(out_args[0].split("=", 1)[1])
    assert not report_path.parent.exists()

