"""Unit tests for harness/scripts/codex_launch.py (Slice 1: T1-T17, T22, T23, T27)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from harness.scripts.codex_box import file_sha256
from harness.scripts.codex_launch import (
    DISABLED_FEATURES,
    LaunchError,
    build_child_env,
    build_codex_exec_command,
    check_effective_locks,
    check_first_read,
    check_managed_context,
    classify_account,
    find_forbidden_items,
    lock_profile,
    lock_profile_sha256,
    resolve_codex_route,
    verify_codex_command,
    write_first_read,
)


def _mk_exe(path: Path, content: bytes = b"fake-codex") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


class TestResolveCodexRoute:
    """T1, T2, T4, T7, T12."""

    def test_t1_ai_quota_enabled_on_user_path(self, tmp_path: Path) -> None:
        local_app = tmp_path / "LocalAppData"
        aiq_exe = _mk_exe(local_app / "AI-Quota" / "bin" / "codex.exe")
        native_dir = tmp_path / "native"
        _mk_exe(native_dir / "codex.exe")

        route = resolve_codex_route(
            "auto",
            platform_name="win32",
            local_appdata=str(local_app),
            user_path=f"{aiq_exe.parent};{native_dir}",
            path=str(native_dir),
        )
        assert route.route == "ai_quota"
        assert route.command == [str(aiq_exe)]
        assert route.strip_codex_home_for_preflight is True
        assert route.blocked_status is None

    def test_t2_ai_quota_not_installed_uses_native(self, tmp_path: Path) -> None:
        native_dir = tmp_path / "native"
        nat_exe = _mk_exe(native_dir / "codex.cmd")
        route = resolve_codex_route(
            "auto",
            platform_name="win32",
            local_appdata=str(tmp_path / "empty"),
            user_path="",
            path=str(native_dir),
        )
        assert route.route == "native"
        assert route.command == [str(nat_exe)]
        assert route.strip_codex_home_for_preflight is False

    def test_t4_shim_installed_but_off_in_user_path(self, tmp_path: Path) -> None:
        local_app = tmp_path / "LocalAppData"
        aiq_exe = _mk_exe(local_app / "AI-Quota" / "bin" / "codex.exe")
        native_dir = tmp_path / "native"
        nat_exe = _mk_exe(native_dir / "codex.exe")

        # File exists, but AI-Quota\bin is NOT in User PATH -> native, ignoring AI-Quota even if in process PATH
        route = resolve_codex_route(
            "auto",
            platform_name="win32",
            local_appdata=str(local_app),
            user_path=str(native_dir),
            path=f"{aiq_exe.parent};{native_dir}",
        )
        assert route.route == "native"
        assert route.command == [str(nat_exe)]

    def test_forced_ai_quota_unavailable_blocks_infra(self, tmp_path: Path) -> None:
        route = resolve_codex_route(
            "ai_quota",
            platform_name="win32",
            local_appdata=str(tmp_path),
            user_path="",
            path="",
        )
        assert route.blocked_status == "BLOCKED_INFRA"
        assert route.blocked_reason == "ai_quota_unavailable"

    def test_t12_non_windows_blocks_with_agy_hint(self) -> None:
        for plat in ("linux", "darwin"):
            route = resolve_codex_route("auto", platform_name=plat)
            assert route.blocked_status == "BLOCKED_INFRA"
            assert route.blocked_reason == "platform_not_supported"
            assert "--backend agy" in route.message


class TestBuildChildEnv:
    """T6, T15."""

    def test_t15_strips_login_vars_and_windowsapps_and_pins_home(self, tmp_path: Path) -> None:
        base = {
            "PATH": r"C:\Windows\System32;C:\Users\u\AppData\Local\Microsoft\WindowsApps;C:\Git\cmd",
            "CODEX_API_KEY": "sk-secret",
            "CODEX_ACCESS_TOKEN": "tok-secret",
            "CODEX_HOME": str(tmp_path / "old"),
            "KEEP": "1",
        }
        pinned = tmp_path / "pinned"
        env, removed = build_child_env(base, pinned_home=pinned)
        assert "CODEX_API_KEY" not in env
        assert "CODEX_ACCESS_TOKEN" not in env
        assert set(removed) == {"CODEX_API_KEY", "CODEX_ACCESS_TOKEN"}
        assert "WindowsApps" not in env["PATH"]
        assert r"C:\Windows\System32" in env["PATH"]
        assert env["CODEX_HOME"] == str(pinned)

    def test_t6_strip_codex_home_for_ai_quota_preflight(self, tmp_path: Path) -> None:
        env, _ = build_child_env({"CODEX_HOME": str(tmp_path), "PATH": ""}, strip_codex_home=True)
        assert "CODEX_HOME" not in env


class TestCommandBuildAndVerify:
    """T10, T13, B4, D11."""

    def test_build_refuses_unverified_box(self, tmp_path: Path) -> None:
        exe = _mk_exe(tmp_path / "codex.exe")
        with pytest.raises(LaunchError) as exc_info:
            build_codex_exec_command(
                exe,
                openai_base_url="http://127.0.0.1:9999/abc",
                cwd=tmp_path,
                box_verified=False,
            )
        assert exc_info.value.status == "BLOCKED"

    def test_build_and_verify_roundtrip(self, tmp_path: Path) -> None:
        exe = _mk_exe(tmp_path / "codex.exe", b"codex-binary-bytes")
        sha = file_sha256(exe)
        cmd = build_codex_exec_command(
            exe,
            openai_base_url="http://127.0.0.1:12345/deadbeef",
            cwd=tmp_path,
            box_verified=True,
        )
        ok, errs = verify_codex_command(
            cmd, {"PATH": ""}, box_verified=True, expected_program_sha256=sha
        )
        assert ok, errs

        # Without verified box, danger-full-access must be refused (D11)
        ok_unv, errs_unv = verify_codex_command(cmd, {"PATH": ""}, box_verified=False)
        assert not ok_unv
        assert any("danger-full-access" in e for e in errs_unv)

        # With CODEX_API_KEY in env -> refused
        ok_env, _ = verify_codex_command(cmd, {"CODEX_API_KEY": "sk-1"}, box_verified=True)
        assert not ok_env

        # Mutated binary hash -> refused
        exe.write_bytes(b"tampered")
        ok_hash, errs_hash = verify_codex_command(
            cmd, {"PATH": ""}, box_verified=True, expected_program_sha256=sha
        )
        assert not ok_hash
        assert any("program_changed" in e for e in errs_hash)

    def test_verify_refuses_forced_login_method_and_missing_locks(self, tmp_path: Path) -> None:
        exe = _mk_exe(tmp_path / "codex.exe")
        cmd = build_codex_exec_command(
            exe,
            openai_base_url="http://127.0.0.1:12345/key",
            cwd=tmp_path,
            box_verified=True,
        )
        bad_forced = [*cmd[:-2], "-c", 'forced_login_method="chatgpt"', "--json", "-"]
        ok, errs = verify_codex_command(bad_forced, {}, box_verified=True)
        assert not ok
        assert any("forced_login_method" in e for e in errs)

        bad_no_agents = [x for x in cmd if x != "agents.enabled=false"]
        ok2, _ = verify_codex_command(bad_no_agents, {}, box_verified=True)
        assert not ok2

    def test_lock_profile_hash_is_deterministic(self) -> None:
        p1 = lock_profile("win32")
        assert p1["sandbox_mode"] == "danger-full-access"
        assert len(lock_profile_sha256("win32")) == 64


class TestClassifiers:
    """T16, T17, T22, T27."""

    def test_classify_account_variants(self) -> None:
        assert classify_account(None) == ("none", {})
        assert classify_account({"account": None}) == ("none", {})
        assert classify_account({"account": {"type": "chatgpt", "planType": "plus"}}) == (
            "chatgpt",
            {"plan_type": "plus"},
        )
        assert classify_account({"account": {"type": "apiKey"}}) == ("api_key", {})
        kind, _ = classify_account({"account": {"type": "enterprise_sso"}})
        assert kind == "unknown"

    def test_t27_check_managed_context(self) -> None:
        ok, why = check_managed_context({"requirements": None}, [{"name": "user"}], "plus")
        assert ok and why is None

        ok_team, _ = check_managed_context({}, [{"name": {"type": "sessionFlags"}}], "team")
        assert ok_team

        ok_req, why_req = check_managed_context({"requirements": {"foo": 1}}, [], "plus")
        assert not ok_req and why_req

        ok_layer, why_layer = check_managed_context({}, [{"name": "mdm"}], "plus")
        assert not ok_layer and why_layer

        ok_ent, why_ent = check_managed_context({}, [], "enterprise")
        assert not ok_ent and why_ent

        ok_biz, why_biz = check_managed_context({}, [], "business")
        assert not ok_biz and why_biz

    def test_check_effective_locks(self) -> None:
        good = {
            "config": {
                "approval_policy": "never",
                "web_search": "disabled",
                "project_doc_max_bytes": 0,
                "project_root_markers": [],
                "agents": {"enabled": False},
                "model": "gpt-6.2-sol",
                "model_reasoning_effort": "medium",
                "features": {f: False for f in DISABLED_FEATURES},
            }
        }
        assert check_effective_locks(good) == (True, [])

        bad = {"config": {**good["config"], "agents": {"enabled": True}}}
        ok, errs = check_effective_locks(bad)
        assert not ok and any("agents.enabled" in e for e in errs)


class TestGate1AndGate2:
    """T9 and T14 pure gate tests."""

    def _event(self, item: dict) -> str:
        return json.dumps({"type": "item.completed", "item": item})

    def test_t9_first_read_positive_and_negative_cases(self, tmp_path: Path) -> None:
        patch = "diff --git a/x.py b/x.py\n+print('tiếng Việt')\n"
        spec = write_first_read(tmp_path, candidate_patch_text=patch)
        assert spec is not None
        assert spec.path.is_file()
        assert spec.expected_content.startswith(f"READ-PROOF {spec.secret}\n")

        # P1-01: a prior command before the designated first-read MUST fail Gate 1
        log_not_first = "\n".join(
            [
                self._event(
                    {
                        "type": "command_execution",
                        "command": "dir",
                        "exit_code": 1,
                        "aggregated_output": "err",
                    }
                ),
                self._event(
                    {
                        "type": "command_execution",
                        "command": f'"C:\\Windows\\System32\\cmd.exe" /c \'{spec.command}\'',
                        "exit_code": 0,
                        "aggregated_output": spec.expected_content.replace("\n", "\r\n"),
                    }
                ),
            ]
        )
        assert check_first_read(log_not_first, spec.command, spec.expected_content) == (
            False,
            "no_source_read",
        )

        # P2-03: another command emitted item.started before the proof command completed MUST fail Gate 1
        log_started_first = "\n".join(
            [
                json.dumps(
                    {
                        "type": "item.started",
                        "item": {"id": "cmd_0", "type": "command_execution", "command": "whoami"},
                    }
                ),
                json.dumps(
                    {
                        "type": "item.completed",
                        "item": {
                            "id": "cmd_1",
                            "type": "command_execution",
                            "command": f'"C:\\Windows\\System32\\cmd.exe" /c \'{spec.command}\'',
                            "exit_code": 0,
                            "aggregated_output": spec.expected_content,
                        },
                    }
                ),
            ]
        )
        assert check_first_read(log_started_first, spec.command, spec.expected_content) == (
            False,
            "no_source_read",
        )

        # Valid cmd.exe prefix as the very first completed command
        log_ok = self._event(
            {
                "type": "command_execution",
                "command": f'"C:\\Windows\\System32\\cmd.exe" /c \'{spec.command}\'',
                "exit_code": 0,
                "aggregated_output": spec.expected_content.replace("\n", "\r\n"),
            }
        )
        assert check_first_read(log_ok, spec.command, spec.expected_content) == (True, None)

        # Valid PowerShell prefix
        log_ps = self._event(
            {
                "type": "command_execution",
                "command": f"powershell.exe -Command 'cmd /d /c {spec.command}'",
                "exit_code": 0,
                "aggregated_output": spec.expected_content,
            }
        )
        assert check_first_read(log_ps, spec.command, spec.expected_content) == (True, None)

        # Negative: mixed command
        log_mixed = self._event(
            {
                "type": "command_execution",
                "command": f"{spec.command} && dir",
                "exit_code": 0,
                "aggregated_output": spec.expected_content,
            }
        )
        assert check_first_read(log_mixed, spec.command, spec.expected_content)[0] is False

        # Negative: unique name mentioned, lines from another file (no secret)
        log_no_secret = self._event(
            {
                "type": "command_execution",
                "command": spec.command,
                "exit_code": 0,
                "aggregated_output": patch,
            }
        )
        assert check_first_read(log_no_secret, spec.command, spec.expected_content)[0] is False

        # Negative: truncated output
        log_cut = self._event(
            {
                "type": "command_execution",
                "command": spec.command,
                "exit_code": 0,
                "aggregated_output": spec.expected_content[:-5],
            }
        )
        assert check_first_read(log_cut, spec.command, spec.expected_content)[0] is False

        # Negative: failed exit code
        log_fail = self._event(
            {
                "type": "command_execution",
                "command": spec.command,
                "exit_code": 1,
                "aggregated_output": spec.expected_content,
            }
        )
        assert check_first_read(log_fail, spec.command, spec.expected_content)[0] is False

        # Binary-only / empty -> None
        assert write_first_read(tmp_path, candidate_patch_text="") is None

        # 8 KB truncation at line boundary
        big = ("line-1234567890\n") * 1000
        spec_big = write_first_read(tmp_path, candidate_patch_text=big)
        assert spec_big is not None
        assert len(spec_big.expected_content.encode("utf-8")) <= 8192 + 64

    def test_t14_find_forbidden_and_unclassified_items(self) -> None:
        ok_log = "\n".join(
            [
                self._event({"type": "command_execution", "command": "type x"}),
                self._event({"type": "agent_message", "text": "hi"}),
                self._event({"type": "reasoning", "text": "hmm"}),
                self._event({"type": "tool_call", "tool": "exec"}),
            ]
        )
        assert find_forbidden_items(ok_log) == (True, None, None)

        for bad_type in (
            "collab_tool_call",
            "sub_agent_activity",
            "mcp_tool_call",
            "web_search",
            "file_change",
        ):
            ok, status, reason = find_forbidden_items(self._event({"type": bad_type}))
            assert not ok and status == "BLOCKED" and "forbidden_tool_used" in str(reason)

        ok_tc, status_tc, _ = find_forbidden_items(
            self._event({"type": "tool_call", "tool": "spawn_agent"})
        )
        assert not ok_tc and status_tc == "BLOCKED"

        ok_unk, status_unk, reason_unk = find_forbidden_items(
            self._event({"type": "mystery_future_tool"})
        )
        assert not ok_unk and status_unk == "BLOCKED_INFRA" and "unclassified_item" in str(reason_unk)


class TestG4Round1Fixes:
    """Regression tests for G4 Round 1 findings (P1-001, P1-004, P1-005, P2-01, P2-04, P2-05)."""

    def test_p201_and_p1001_large_prompt_and_output_isolation(self, tmp_path: Path) -> None:
        from harness.scripts.codex_box import Box, SuspendedProcess, prepare_python_copy

        py_exe = prepare_python_copy(tmp_path / "py")
        box = Box(tmp_path, py_exe)
        try:
            box.grant_read(py_exe.parent)
            box.grant_read(box.dir)
            out_stage = box.dir / "out"
            out_stage.mkdir()
            box.grant_modify(out_stage)
            home = box.dir / "home"
            tmp = box.dir / "tmp"
            home.mkdir()
            tmp.mkdir()
            box.grant_modify(home)
            box.grant_modify(tmp)

            # P1-001: 24 KB prompt (> 4 KB Windows pipe buffer) written AFTER resume must not deadlock
            payload = b"X" * 24576
            env = {
                "PATH": r"C:\Windows\System32;C:\Windows",
                "TEMP": str(tmp),
                "TMP": str(tmp),
                "USERPROFILE": str(home),
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
            }
            p = SuspendedProcess(
                [str(py_exe), "-I", "-c", "import sys; print(len(sys.stdin.buffer.read()))"],
                env,
                box.dir,
                box.job,
                box.sid_ptr,
            )
            p.resume()
            import threading

            def _writer() -> None:
                p.stdin.write(payload)
                p.stdin.close()

            wt = threading.Thread(target=_writer, daemon=True)
            wt.start()
            out = p.stdout.read().decode("utf-8", "replace").strip()
            wt.join(3.0)
            p.close_handles()
            assert out == str(len(payload))
        finally:
            box.end_tree()
            box.close()

    def test_p1004_active_box_excluded_from_cleanup_stale(self, tmp_path: Path) -> None:
        from harness.scripts import codex_box

        py_exe = codex_box.prepare_python_copy(tmp_path / "py")
        box = codex_box.Box(tmp_path, py_exe)
        try:
            assert box.name in codex_box._ACTIVE_BOX_NAMES
            # Even with 0 processes running in the box, cleanup_stale_containers MUST skip it
            res = codex_box.cleanup_stale_containers()
            assert res["skipped_active"] >= 1
            assert box.name in codex_box._ACTIVE_BOX_NAMES
        finally:
            box.close()
            assert box.name not in codex_box._ACTIVE_BOX_NAMES

    def test_p205_preflight_fails_closed_on_missing_auth_header(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from harness.scripts import codex_launch

        exe = tmp_path / "codex.exe"
        exe.write_bytes(b"fake-codex")

        class _FakeHelper:
            def __init__(self, *a, **kw) -> None:
                self.proc = type("P", (), {"pid": 123, "poll": lambda s: None})()
                self.gate = type("G", (), {"captured_auth_header": None})()

            def start(self):
                return {"codexHome": str(tmp_path)}

            def call(self, method: str, params=None):
                if method == "account/read":
                    return {"account": {"type": "chatgpt", "planType": "plus"}}
                if method == "configRequirements/read":
                    return {"requirements": None}
                if method == "config/read":
                    return {
                        "config": {
                            "approval_policy": "never",
                            "web_search": "disabled",
                            "project_doc_max_bytes": 0,
                            "project_root_markers": [],
                            "agents": {"enabled": False},
                            "model": "gpt-6.2-sol",
                            "model_reasoning_effort": "medium",
                            "features": {f: False for f in DISABLED_FEATURES},
                        },
                        "layers": [],
                    }
                return {}

            def close(self) -> None:
                return None

        monkeypatch.setattr(codex_launch, "LoginHelper", _FakeHelper)
        monkeypatch.setattr(codex_launch, "find_real_program", lambda pid: (exe, file_sha256(exe)))
        monkeypatch.setattr(codex_launch, "_parse_codex_version", lambda p, e: "0.179.0")
        pf = codex_launch.run_codex_preflight(
            route_mode="native",
            platform_name="win32",
            local_appdata=str(tmp_path),
            user_path="",
            native_resolver=lambda: [str(exe)],
            work_root=tmp_path / "work",
            frozen_dir=tmp_path,
            rehearsal_record_path=tmp_path / "reh.json",
            skip_rehearsal=False,
        )
        assert pf["status"] == "no_login_header"
        assert pf["gate_status"] == "BLOCKED_AUTH"
        assert pf["reason"] == "no_login_header"
        assert not (tmp_path / "reh.json").exists()


def test_checked_home_label_extracts_ai_quota_account_folder_with_generation_subdir() -> None:
    from harness.scripts.codex_launch import _checked_home_label

    assert (
        _checked_home_label(r"C:\Users\u\AppData\Local\AI-Quota\profiles\codex\codex-acc4\g1")
        == "codex-acc4"
    )
    assert (
        _checked_home_label(r"C:\Users\u\AppData\Local\AI-Quota\profiles\codex\codex-acc2")
        == "codex-acc2"
    )
    assert _checked_home_label(r"C:\Users\u\.codex") == "default"
    assert _checked_home_label(None) == "default"


def test_p101_login_helper_renew_handles_https_origin_and_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-01: renew_auth_header retries on HTTPS origin error via use_gate_base_url=False and returns None on other errors."""
    from harness.scripts import codex_launch

    calls: list[tuple[bool, str]] = []

    class _FakeGate:
        def __init__(self, *a, **kw) -> None:
            self.port = 12345
            self.captured_auth_header = None

        def close(self) -> None:
            return None

    orig_init = codex_launch.LoginHelper.__init__

    def _fake_init(self, command_prefix, **kw) -> None:
        self.command_prefix = list(command_prefix)
        self.env = dict(kw.get("env") or {})
        self.credentials_store = kw.get("credentials_store")
        self.extra_lock_args = list(kw.get("extra_lock_args") or [])
        self.timeout_sec = kw.get("timeout_sec", 20.0)
        self.gate = _FakeGate()
        self.proc = None
        self._call_lock = __import__("threading").RLock()
        self.renew_calls = 0
        self.pinned_home = None
        self._use_gate = True

    def _fake_start(self, *, use_gate_base_url: bool = True):
        self._use_gate = use_gate_base_url
        calls.append((use_gate_base_url, "start"))
        return {}

    mode = {"case": "https"}

    def _fake_call(self, method: str, params=None, *, timeout=None):
        calls.append((self._use_gate, method))
        if method == "account/read":
            if mode["case"] == "https" and self._use_gate:
                return {
                    "_error": {
                        "code": -32603,
                        "message": "workspace backend must use an HTTPS origin without credentials",
                    }
                }
            if mode["case"] == "other_err":
                return {"_error": {"code": -32600, "message": "refresh token was revoked"}}
            return {"account": {"type": "chatgpt"}}
        if method == "account/rateLimits/read" and self._use_gate:
            self.gate.captured_auth_header = ("Bearer NEW-TOK", "acct-1")
        return {}

    monkeypatch.setattr(codex_launch.LoginHelper, "__init__", _fake_init)
    monkeypatch.setattr(codex_launch.LoginHelper, "start", _fake_start)
    monkeypatch.setattr(codex_launch.LoginHelper, "call", _fake_call)
    monkeypatch.setattr(codex_launch.LoginHelper, "close", lambda self: None)

    h = codex_launch.LoginHelper(["codex.exe"], env={"PATH": ""})
    h.pinned_home = str(tmp_path)
    hdr = h.renew_auth_header()
    assert hdr == ("Bearer NEW-TOK", "acct-1")
    assert (False, "start") in calls
    assert (False, "account/read") in calls
    assert (True, "account/rateLimits/read") in calls

    mode["case"] = "other_err"
    calls.clear()
    assert h.renew_auth_header() is None
    assert (False, "start") not in calls
    _ = orig_init


def test_preflight_strips_account_id_from_rate_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_codex_preflight must recursively drop accountId/account_id from returned rate_limits."""
    from harness.scripts import codex_launch

    exe = tmp_path / "codex.exe"
    exe.write_bytes(b"fake-exe")

    class _FakeHelper:
        def __init__(self, *a, **kw) -> None:
            self.gate = type("G", (), {"captured_auth_header": ("Bearer TOK", "acct-secret")})()
            self.proc = type("P", (), {"pid": 1234, "poll": lambda self: None})()
            self.pinned_home = None

        def start(self, **kw):
            return {"codexHome": str(tmp_path / "home")}

        def call(self, method: str, params=None, **kw):
            if method == "account/read":
                return {"account": {"type": "chatgpt", "planType": "team"}}
            if method == "configRequirements/read":
                return {}
            if method == "config/read":
                return {
                    "layers": [],
                    "config": {
                        "model": "gpt-6.2-sol",
                        "model_reasoning_effort": "medium",
                        "approval_policy": "never",
                        "agents": {"enabled": False},
                        "web_search": "disabled",
                        "project_doc_max_bytes": 0,
                        "project_root_markers": [],
                        "features": {f: False for f in codex_launch.DISABLED_FEATURES},
                    },
                }
            if method == "account/rateLimits/read":
                return {
                    "accountId": "secret-uuid-123",
                    "rateLimits": {"primary": {"usedPercent": 18}, "account_id": "nested-secret"},
                }
            return {}

        def close(self) -> None:
            return None

    monkeypatch.setattr(codex_launch, "LoginHelper", _FakeHelper)
    monkeypatch.setattr(codex_launch, "find_real_program", lambda pid: (exe, "a" * 64))
    monkeypatch.setattr(codex_launch, "_parse_codex_version", lambda *a, **kw: "0.179.0")
    monkeypatch.setattr(
        codex_launch, "verify_companion_binaries", lambda *a, **kw: (True, {"codex.exe": "a" * 64}, None)
    )
    monkeypatch.setattr(
        codex_launch,
        "resolve_codex_route",
        lambda *a, **kw: codex_launch.CodexRoute(
            route="native", command=[str(exe)], reason="test", strip_codex_home_for_preflight=False
        ),
    )

    pf = codex_launch.run_codex_preflight(
        route_mode="native",
        work_root=tmp_path / "work",
        frozen_dir=tmp_path / "frozen",
        rehearsal_record_path=tmp_path / "rh.json",
        skip_rehearsal=True,
    )
    assert pf["status"] == "ok"
    rl = pf["rate_limits"]
    assert isinstance(rl, dict)
    assert "accountId" not in rl
    assert "account_id" not in rl["rateLimits"]
    assert rl["rateLimits"]["primary"]["usedPercent"] == 18
