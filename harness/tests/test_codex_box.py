"""Windows AppContainer box & relay tests for harness/scripts/codex_box.py (Slice 1: T26)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from harness.scripts.codex_box import (
    Box,
    CommandLineWatcher,
    DeniedReceiver,
    SuspendedProcess,
    file_sha256,
    prepare_python_copy,
    processes_in_container,
)


def _box_env(home: Path, tmp: Path) -> dict[str, str]:
    sys_keys = {
        "SYSTEMROOT",
        "SYSTEMDRIVE",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
        "OS",
    }
    env = {k: v for k, v in os.environ.items() if k.upper() in sys_keys}
    env.update(
        PATH=r"C:\Windows\System32;C:\Windows",
        TEMP=str(tmp),
        TMP=str(tmp),
        USERPROFILE=str(home),
        HOME=str(home),
        LOCALAPPDATA=str(tmp),
        APPDATA=str(tmp),
    )
    return env


def test_t26_appcontainer_self_test_denies_all_and_control_delivers(tmp_path: Path) -> None:
    py_exe = prepare_python_copy(tmp_path / "py")
    denied = DeniedReceiver()
    box = Box(tmp_path, py_exe)
    try:
        box.grant_read(py_exe.parent)
        box.grant_read(box.dir)
        home = box.dir / "home"
        tmp = box.dir / "tmp"
        home.mkdir()
        tmp.mkdir()
        box.grant_modify(home)
        box.grant_modify(tmp)
        env = _box_env(home, tmp)

        ok, report = box.run_self_test(denied, env)
        assert ok, report
        assert report["control_reached_all"] is True
        assert report["tcp"] == 0
        assert report["udp"] == 0
    finally:
        box.end_tree()
        cleanup = box.close()
        denied.close()
        assert cleanup["container_removed"] is True
        assert cleanup["folder_removed"] is True
        assert cleanup["no_process_left"] is True


def test_t26_suspended_process_token_and_hash_checks_before_resume(tmp_path: Path) -> None:
    py_exe = prepare_python_copy(tmp_path / "py")
    py_sha = file_sha256(py_exe)
    box = Box(tmp_path, py_exe)
    try:
        box.grant_read(py_exe.parent)
        box.grant_read(box.dir)
        home = box.dir / "home"
        tmp = box.dir / "tmp"
        home.mkdir()
        tmp.mkdir()
        box.grant_modify(home)
        box.grant_modify(tmp)
        env = _box_env(home, tmp)

        # Valid AppContainer suspended process -> all 7 S1 checks pass
        p_ok = SuspendedProcess(
            [str(py_exe), "-I", "-c", "print('ran-ok')"], env, box.dir, box.job, box.sid_ptr
        )
        try:
            ok, checks, _ = p_ok.verify_before_resume(
                expected_sid=box.sid, expected_image=py_exe, expected_sha256=py_sha
            )
            assert ok, checks
            assert checks["never_ran"] is True

            # Wrong hash -> refused without resuming
            ok_bad_hash, bad_checks, _ = p_ok.verify_before_resume(
                expected_sid=box.sid, expected_image=py_exe, expected_sha256="0" * 64
            )
            assert not ok_bad_hash
            assert bad_checks["image_hash"] is False

            p_ok.resume()
            out = p_ok.stdout.read().decode("utf-8", "replace").strip()
            assert out == "ran-ok"
        finally:
            p_ok.close_handles()

        # Process without AppContainer -> refused
        p_no_ac = SuspendedProcess(
            [str(py_exe), "-I", "-c", "print('nope')"], env, box.dir, box.job, None
        )
        try:
            ok_no_ac, checks_no_ac, _ = p_no_ac.verify_before_resume(
                expected_sid=box.sid, expected_image=py_exe, expected_sha256=py_sha
            )
            assert not ok_no_ac
            assert checks_no_ac["app_container"] is False
            p_no_ac.terminate(1)
        finally:
            p_no_ac.close_handles()

        # Process with network capability SID -> refused
        p_cap = SuspendedProcess(
            [str(py_exe), "-I", "-c", "print('nope')"],
            env,
            box.dir,
            box.job,
            box.sid_ptr,
            capability_sid="S-1-15-3-1",
        )
        try:
            ok_cap, checks_cap, _ = p_cap.verify_before_resume(
                expected_sid=box.sid, expected_image=py_exe, expected_sha256=py_sha
            )
            assert not ok_cap
            assert checks_cap["zero_capabilities"] is False
            p_cap.terminate(1)
        finally:
            p_cap.close_handles()
    finally:
        box.end_tree()
        cleanup = box.close()
        assert all(cleanup.values())


def test_t26_command_line_watcher_and_container_cleanup(tmp_path: Path) -> None:
    py_exe = prepare_python_copy(tmp_path / "py")
    box = Box(tmp_path, py_exe)
    try:
        box.grant_read(py_exe.parent)
        box.grant_read(box.dir)
        home = box.dir / "home"
        tmp = box.dir / "tmp"
        home.mkdir()
        tmp.mkdir()
        box.grant_modify(home)
        box.grant_modify(tmp)
        env = _box_env(home, tmp)

        watcher = CommandLineWatcher(box)
        p = box.spawn_helper(
            [str(py_exe), "-I", "-c", "import time; time.sleep(0.2); print('done')", "MARK-TAG"],
            env,
            box.dir,
        )
        assert p.stdout.read().decode().strip() == "done"
        p.close_handles()
        before, after = box.end_tree()
        assert after == 0
        lines = watcher.stop()
        assert watcher.total_started == len(lines)
        assert any("MARK-TAG" in ln for ln in lines)
        assert processes_in_container(box.sid) == []
    finally:
        cleanup = box.close()
        assert all(cleanup.values())


def test_p202_win32_query_failures_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """P2-02: failed EnumProcesses / QueryInformationJobObject must raise instead of returning empty/0."""
    from harness.scripts import codex_box

    monkeypatch.setattr(codex_box._psapi, "EnumProcesses", lambda *a: 0)
    with pytest.raises(OSError, match="EnumProcesses"):
        codex_box.processes_in_container("S-1-15-2-1-2-3-4-5-6-7")

    fake_box = codex_box.Box.__new__(codex_box.Box)
    fake_box.job = 12345
    monkeypatch.setattr(codex_box._k32, "QueryInformationJobObject", lambda *a: 0)
    with pytest.raises(OSError, match="QueryInformationJobObject"):
        fake_box.active_processes()
    with pytest.raises(OSError, match="QueryInformationJobObject"):
        fake_box.total_processes()
