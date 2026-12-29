"""Codex login routing, lock profile, preflight classifiers, gates 1-2, and boxed launcher.

Implements Spec v6 (3.1-3.7), Amendment 1 (A1-A4, B1-B6), Addendum 1 (S1-S6),
Addendum 2 (T1-T4), and Addendum 3 (U1-U2).
"""

from __future__ import annotations

import base64
import ctypes
import hashlib
import json
import os
import queue
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

try:
    from harness.scripts.codex_box import (
        Box,
        CommandLineWatcher,
        DeniedReceiver,
        SuspendedProcess,
        cleanup_stale_containers,
        file_sha256,
        prepare_python_copy,
    )
    from harness.scripts.codex_net_gate import (
        CALLABLE_TOOLS,
        DIRECT_TOOLS,
        KNOWN_TOOLS,
        GateRefused,
        NetGate,
        publish_rehearsal_record,
        validate_rehearsal_record,
    )
except ImportError:
    from codex_box import (
        Box,
        CommandLineWatcher,
        DeniedReceiver,
        SuspendedProcess,
        cleanup_stale_containers,
        file_sha256,
        prepare_python_copy,
    )
    from codex_net_gate import (
        CALLABLE_TOOLS,
        DIRECT_TOOLS,
        KNOWN_TOOLS,
        GateRefused,
        NetGate,
        publish_rehearsal_record,
        validate_rehearsal_record,
    )

TESTED_CODEX_VERSIONS: frozenset[str] = frozenset({"0.170.0", "0.179.0"})
DISQUALIFIED_VERSIONS: frozenset[str] = frozenset()

QUALIFIED_BINARY_HASHES: dict[str, dict[str, str]] = {
    "0.179.0": {
        "codex.exe": "a6820f2e507da17ca63f7d27b0ab1dae8481895f99f8f3192924c6c0fddd2213",
        "codex-code-mode-host.exe": (
            "99dda69333934211bbe36af14bd281dfd9627f82926bb383dd48d40758217cfa"
        ),
        "codex-exec-server.exe": (
            "f49f18f1784abddfa10c6c7b1948abf11dd6e1c6e777188ca91fb65af284d28f"
        ),
    },
    "0.170.0": {
        "codex.exe": "8d06dc231dba649c7d48d3eecab239c452a1ac498c41dd6492a6f301b90a22ce",
        "codex-code-mode-host.exe": (
            "4dd22666894cbad119023ed64c973105050146f59847bacb8094dfe456efbb62"
        ),
    },
}

DISABLED_FEATURES: tuple[str, ...] = (
    "multi_agent",
    "multi_agent_v2",
    "agent_message_board",
    "apps",
    "plugins",
    "image_generation",
    "enable_request_compression",
)

ALLOWED_MANAGED_PLANS: frozenset[str] = frozenset({"plus", "team"})
ALLOWED_CONFIG_LAYERS: frozenset[str] = frozenset({"sessionFlags", "user", "project", "system"})

ALLOWED_LOG_ITEM_TYPES: frozenset[str] = frozenset(
    {"command_execution", "agent_message", "reasoning", "todo_list", "error"}
)
FORBIDDEN_LOG_ITEM_TYPES: frozenset[str] = frozenset(
    {"collab_tool_call", "sub_agent_activity", "mcp_tool_call", "web_search", "file_change"}
)

FIRST_READ_MAX_BYTES = 8192
STRIPPED_LOGIN_ENV_VARS: tuple[str, ...] = ("CODEX_API_KEY", "CODEX_ACCESS_TOKEN")

_BOX_SYS_ENV_KEYS: frozenset[str] = frozenset(
    {
        "SYSTEMROOT",
        "SYSTEMDRIVE",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
        "OS",
    }
)


class LaunchError(Exception):
    """Fail-closed launch or preflight error carrying a structured status and reason."""

    def __init__(self, status: str, reason: str, detail: str = "") -> None:
        self.status = status
        self.reason = reason
        self.detail = detail or reason
        super().__init__(f"{status}: {self.detail}")


@dataclass(frozen=True)
class CodexRoute:
    route: str  # "ai_quota", "native", or "unsupported"
    command: list[str]
    reason: str
    strip_codex_home_for_preflight: bool = False
    blocked_status: str | None = None
    blocked_reason: str | None = None
    message: str = ""


@dataclass(frozen=True)
class FirstReadSpec:
    filename: str
    path: Path
    command: str
    secret: str
    expected_content: str
    sha256: str


@dataclass
class BoxedLaunchResult:
    launch_id: str
    qualified: bool = False
    status: str | None = None
    reason: str | None = None
    exit_code: int | None = None
    reviewer_created: bool = False
    reviewer_resumed: bool = False
    raw_output: str = ""
    transport: dict[str, Any] = field(default_factory=dict)
    command_line_scan: dict[str, Any] = field(default_factory=dict)
    cleanup: dict[str, Any] = field(default_factory=dict)
    denied: dict[str, Any] = field(default_factory=dict)
    record_published: bool = False
    seconds: float = 0.0


def _norm_dir(p: str) -> str:
    return os.path.normcase(os.path.normpath(p.strip().strip('"')))


def _read_windows_user_path() -> str:
    if os.name != "nt":
        return ""
    import winreg

    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Environment") as key:
            val, _ = winreg.QueryValueEx(key, "Path")
            return str(val or "")
    except OSError:
        return ""


def _find_native_codex_on_path(path_str: str, ignore_dir: str | None = None) -> list[str] | None:
    ignored = _norm_dir(ignore_dir) if ignore_dir else None
    candidates = ("codex.exe", "codex.cmd", "codex.bat", "codex")
    for entry in path_str.split(os.pathsep):
        cleaned = entry.strip().strip('"')
        if not cleaned:
            continue
        if ignored and _norm_dir(cleaned) == ignored:
            continue
        base = Path(cleaned)
        if not base.is_dir():
            continue
        for name in candidates:
            cand = base / name
            if cand.is_file():
                return [str(cand)]
    return None


def resolve_codex_route(
    mode: str = "auto",
    *,
    platform_name: str | None = None,
    local_appdata: str | None = None,
    user_path: str | None = None,
    path: str | None = None,
    native_resolver: Callable[[], list[str] | None] | None = None,
) -> CodexRoute:
    """Resolve the Codex launch route per Spec 3.1 and D9."""
    plat = platform_name if platform_name is not None else sys.platform
    if plat != "win32":
        return CodexRoute(
            route="unsupported",
            command=[],
            reason="platform_not_supported",
            blocked_status="BLOCKED_INFRA",
            blocked_reason="platform_not_supported",
            message=(
                "Codex review route is supported on Windows only until an equivalent network "
                "isolation box is verified here; rerun with --backend agy."
            ),
        )

    if mode not in ("auto", "ai_quota", "native"):
        return CodexRoute(
            route="unsupported",
            command=[],
            reason="invalid_codex_route",
            blocked_status="BLOCKED_INFRA",
            blocked_reason="invalid_codex_route",
            message=f"Unsupported --codex-route value: {mode}",
        )

    la = local_appdata if local_appdata is not None else os.environ.get("LOCALAPPDATA", "")
    aiq_bin = Path(la) / "AI-Quota" / "bin" if la else None
    aiq_exe = aiq_bin / "codex.exe" if aiq_bin is not None else None
    upath = user_path if user_path is not None else _read_windows_user_path()
    upath_entries = {_norm_dir(e) for e in upath.split(os.pathsep) if e.strip()}
    aiq_enabled = bool(
        aiq_exe is not None
        and aiq_exe.is_file()
        and aiq_bin is not None
        and _norm_dir(str(aiq_bin)) in upath_entries
    )

    if mode == "ai_quota":
        if aiq_enabled and aiq_exe is not None:
            return CodexRoute(
                route="ai_quota",
                command=[str(aiq_exe)],
                reason="ai_quota_shim_enabled",
                strip_codex_home_for_preflight=True,
            )
        return CodexRoute(
            route="ai_quota",
            command=[],
            reason="ai_quota_unavailable",
            blocked_status="BLOCKED_INFRA",
            blocked_reason="ai_quota_unavailable",
            message=(
                "Forced --codex-route ai_quota requested, but AI-Quota shim is not installed "
                "or not enabled in User PATH."
            ),
        )

    if mode == "auto" and aiq_enabled and aiq_exe is not None:
        return CodexRoute(
            route="ai_quota",
            command=[str(aiq_exe)],
            reason="ai_quota_shim_enabled",
            strip_codex_home_for_preflight=True,
        )

    # Native route
    if native_resolver is not None:
        cmd = native_resolver()
    else:
        eff_path = path if path is not None else os.environ.get("PATH", "")
        cmd = _find_native_codex_on_path(eff_path, str(aiq_bin) if aiq_bin else None)
    if not cmd:
        return CodexRoute(
            route="native",
            command=[],
            reason="codex_not_found",
            blocked_status="BLOCKED_INFRA",
            blocked_reason="codex_not_found",
            message="No native codex executable found on PATH (ignoring AI-Quota shim).",
        )
    reason = "forced_native" if mode == "native" else "ai_quota_not_enabled"
    return CodexRoute(
        route="native",
        command=list(cmd),
        reason=reason,
        strip_codex_home_for_preflight=False,
    )


def build_child_env(
    base_env: dict[str, str],
    pinned_home: str | Path | None = None,
    *,
    strip_codex_home: bool = False,
) -> tuple[dict[str, str], list[str]]:
    """Sanitize child environment: strip login env vars, strip WindowsApps from PATH, pin home."""
    out: dict[str, str] = {}
    removed: list[str] = []
    strip_upper = {k.upper() for k in STRIPPED_LOGIN_ENV_VARS}

    for k, v in base_env.items():
        ku = k.upper()
        if ku in strip_upper:
            removed.append(k)
            continue
        if strip_codex_home and ku == "CODEX_HOME":
            continue
        if ku == "PATH":
            parts = [
                p
                for p in v.split(os.pathsep)
                if p.strip() and "windowsapps" not in p.replace("/", "\\").lower()
            ]
            out[k] = os.pathsep.join(parts)
            continue
        out[k] = v

    if not strip_codex_home and pinned_home is not None:
        # Remove any case-variant of CODEX_HOME first
        for existing in [k for k in out if k.upper() == "CODEX_HOME"]:
            del out[existing]
        out["CODEX_HOME"] = str(pinned_home)

    return out, sorted(set(removed))


def lock_profile(platform_name: str = "win32") -> dict[str, Any]:
    """Single source of truth for Codex locks, tool lists, and contract inputs."""
    return {
        "schema_version": 2,
        "platform": platform_name,
        "sandbox_mode": "danger-full-access",
        "sandbox_requires_verified_box": True,
        "approval_policy": "never",
        "agents_enabled": False,
        "web_search": "disabled",
        "project_doc_max_bytes": 0,
        "project_root_markers": [],
        "disabled_features": list(DISABLED_FEATURES),
        "known_tools": list(KNOWN_TOOLS),
        "callable_tools": list(CALLABLE_TOOLS),
        "direct_tools": dict(DIRECT_TOOLS),
        "tested_versions": sorted(TESTED_CODEX_VERSIONS),
        "disqualified_versions": sorted(DISQUALIFIED_VERSIONS),
    }


def lock_profile_sha256(platform_name: str = "win32") -> str:
    canonical = json.dumps(lock_profile(platform_name), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_codex_exec_command(
    program: str | Path,
    *,
    model: str = "gpt-6.2-sol",
    reasoning_effort: str = "medium",
    openai_base_url: str,
    cwd: str | Path,
    output_schema: str | Path | None = None,
    output_file: str | Path | None = None,
    credentials_store: str | None = "file",
    box_verified: bool = True,
) -> list[str]:
    """Build the single canonical ``codex exec`` command (Spec 3.3 + Amendment 1 B4)."""
    if not box_verified:
        raise LaunchError(
            "BLOCKED",
            "box_not_verified",
            "danger-full-access is permitted only inside a verified AppContainer box (D11)",
        )
    cmd: list[str] = [
        str(program),
        "exec",
        "--ignore-user-config",
        "--ephemeral",
        "--skip-git-repo-check",
        "-s",
        "danger-full-access",
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{reasoning_effort}"',
        "-c",
        'approval_policy="never"',
        "-c",
        "agents.enabled=false",
    ]
    for feat in DISABLED_FEATURES:
        cmd.extend(["--disable", feat])
    cmd.extend(
        [
            "-c",
            'web_search="disabled"',
            "-c",
            "project_doc_max_bytes=0",
            "-c",
            "project_root_markers=[]",
        ]
    )
    if credentials_store is not None:
        cmd.extend(["-c", f'cli_auth_credentials_store="{credentials_store}"'])
    cmd.extend(["-c", f'openai_base_url="{openai_base_url}"', "-C", str(cwd)])
    if output_schema is not None:
        cmd.extend(["--output-schema", str(output_schema)])
    if output_file is not None:
        cmd.extend(["-o", str(output_file)])
    cmd.extend(["--json", "-"])
    return cmd


def verify_codex_command(
    argv: list[str],
    env: dict[str, str],
    *,
    box_verified: bool = False,
    expected_program_sha256: str | None = None,
    expected_model: str = "gpt-6.2-sol",
    expected_effort: str = "medium",
) -> tuple[bool, list[str]]:
    """Fail-closed verifier for the exact ``codex exec`` argv and child env (Spec 3.6, B4)."""
    errors: list[str] = []
    if not argv or len(argv) < 3 or argv[1] != "exec":
        return False, ["missing 'codex exec' command structure"]

    # Check stripped env vars
    for key in env:
        if key.upper() in {v.upper() for v in STRIPPED_LOGIN_ENV_VARS}:
            errors.append(f"forbidden login env var present: {key}")

    # Check program hash if expected
    if expected_program_sha256 is not None:
        prog_path = Path(argv[0])
        if not prog_path.is_file():
            errors.append(f"program file missing: {argv[0]}")
        else:
            actual_sha = file_sha256(prog_path)
            if actual_sha != expected_program_sha256:
                errors.append("program_changed: executable SHA-256 mismatch")

    # Parse flags and detect duplicates with conflicting values
    required_flags = {"--ignore-user-config", "--ephemeral", "--skip-git-repo-check", "--json"}
    present_flags: set[str] = set()
    c_values: dict[str, list[str]] = {}
    disabled: set[str] = set()
    enabled: set[str] = set()
    sandbox_vals: list[str] = []
    model_vals: list[str] = []

    i = 2
    while i < len(argv):
        tok = argv[i]
        if tok in required_flags:
            present_flags.add(tok)
            i += 1
        elif tok in ("-s", "--sandbox") and i + 1 < len(argv):
            sandbox_vals.append(argv[i + 1])
            i += 2
        elif tok in ("-m", "--model") and i + 1 < len(argv):
            model_vals.append(argv[i + 1])
            i += 2
        elif tok == "--disable" and i + 1 < len(argv):
            disabled.add(argv[i + 1])
            i += 2
        elif tok == "--enable" and i + 1 < len(argv):
            enabled.add(argv[i + 1])
            i += 2
        elif tok == "-c" and i + 1 < len(argv):
            kv = argv[i + 1]
            if "=" in kv:
                k, v = kv.split("=", 1)
                c_values.setdefault(k.strip(), []).append(v.strip())
            i += 2
        elif tok in ("-C", "--output-schema", "-o") and i + 1 < len(argv):
            i += 2
        else:
            i += 1

    for fl in sorted(required_flags - present_flags):
        errors.append(f"missing required flag: {fl}")

    if len(sandbox_vals) != 1:
        errors.append(f"sandbox flag must appear once, got {sandbox_vals}")
    elif sandbox_vals[0] == "danger-full-access":
        if not box_verified:
            errors.append("danger-full-access refused without verified AppContainer box (D11)")
    else:
        errors.append(f"unexpected sandbox mode: {sandbox_vals[0]}")

    if model_vals != [expected_model]:
        errors.append(f"model lock mismatch: expected [{expected_model}], got {model_vals}")

    required_c = {
        "model_reasoning_effort": f'"{expected_effort}"',
        "approval_policy": '"never"',
        "agents.enabled": "false",
        "web_search": '"disabled"',
        "project_doc_max_bytes": "0",
        "project_root_markers": "[]",
    }
    for k, want in required_c.items():
        vals = c_values.get(k, [])
        if vals != [want]:
            errors.append(f"config lock '{k}' mismatch: expected [{want}], got {vals}")

    # openai_base_url must be a loopback gate URL
    base_urls = c_values.get("openai_base_url", [])
    if len(base_urls) != 1 or not base_urls[0].strip('"').startswith("http://127.0.0.1:"):
        errors.append(f"openai_base_url must target loopback gate, got {base_urls}")

    # Never set forced_login_method (E25)
    if "forced_login_method" in c_values:
        errors.append("forced_login_method must never be set (E25)")

    for feat in DISABLED_FEATURES:
        if feat not in disabled:
            errors.append(f"missing --disable {feat}")
        if feat in enabled:
            errors.append(f"conflicting --enable {feat}")

    return len(errors) == 0, errors


def check_effective_locks(
    config_result: dict[str, Any] | None,
    *,
    expected_model: str = "gpt-6.2-sol",
    expected_effort: str = "medium",
) -> tuple[bool, list[str]]:
    """Verify effective configuration returned by ``codex app-server`` ``config/read``."""
    if not isinstance(config_result, dict):
        return False, ["config/read returned non-dict"]
    cfg = config_result.get("config")
    if not isinstance(cfg, dict):
        cfg = config_result

    errors: list[str] = []
    if cfg.get("approval_policy") != "never":
        errors.append(f"approval_policy={cfg.get('approval_policy')!r}, expected 'never'")
    if cfg.get("web_search") != "disabled":
        errors.append(f"web_search={cfg.get('web_search')!r}, expected 'disabled'")
    if cfg.get("project_doc_max_bytes") != 0:
        errors.append(f"project_doc_max_bytes={cfg.get('project_doc_max_bytes')!r}, expected 0")
    prm = cfg.get("project_root_markers")
    if prm is not None and prm != []:
        errors.append(f"project_root_markers={prm!r}, expected []")
    agents = cfg.get("agents")
    if isinstance(agents, dict) and agents.get("enabled") is not False:
        errors.append(f"agents.enabled={agents.get('enabled')!r}, expected False")
    if expected_model and cfg.get("model") not in (None, expected_model):
        errors.append(f"model={cfg.get('model')!r}, expected {expected_model!r}")
    if expected_effort and cfg.get("model_reasoning_effort") not in (None, expected_effort):
        errors.append(
            f"model_reasoning_effort={cfg.get('model_reasoning_effort')!r}, "
            f"expected {expected_effort!r}"
        )

    features = cfg.get("features")
    if isinstance(features, dict):
        for feat in DISABLED_FEATURES:
            if features.get(feat) is True:
                errors.append(f"feature {feat} is still enabled")

    return len(errors) == 0, errors


def classify_account(account_result: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
    """Classify ``account/read`` answer into chatgpt | api_key | none | unknown (Spec 3.2)."""
    if not isinstance(account_result, dict):
        return "none", {}
    acct = account_result.get("account")
    if acct is None:
        return "none", {}
    if not isinstance(acct, dict):
        return "unknown", {}
    kind = acct.get("type")
    if kind == "chatgpt":
        plan = acct.get("planType") or acct.get("plan_type")
        return "chatgpt", {"plan_type": str(plan).lower() if plan else None}
    if kind == "apiKey":
        return "api_key", {}
    return "unknown", {"raw_type": str(kind)}


def check_managed_context(
    requirements_result: dict[str, Any] | None,
    config_layers: list[dict[str, Any]] | None,
    plan_type: str | None,
) -> tuple[bool, str | None]:
    """Fail-closed check for company-managed settings or unsupported plans (Spec 3.2, A3)."""
    if isinstance(requirements_result, dict):
        reqs = requirements_result.get("requirements")
        if reqs:
            return False, "configRequirements/read returned managed requirements"
    if isinstance(config_layers, list):
        for layer in config_layers:
            if not isinstance(layer, dict):
                return False, "malformed config layer entry"
            name = layer.get("name")
            if isinstance(name, dict):
                layer_kind = str(name.get("type") or "")
            else:
                layer_kind = str(name or "")
            if layer_kind and layer_kind not in ALLOWED_CONFIG_LAYERS:
                return False, f"unsupported config layer: {layer_kind}"
    if plan_type is None or str(plan_type).lower() not in ALLOWED_MANAGED_PLANS:
        return False, f"unsupported plan type for unmanaged review: {plan_type!r}"
    return True, None


def verify_companion_binaries(
    codex_exe: Path, version: str | None
) -> tuple[bool, dict[str, str], str | None]:
    """Compute SHA-256 of codex.exe and companion script host, checking qualified scope (S6)."""
    hashes: dict[str, str] = {}
    if not codex_exe.is_file():
        return False, hashes, f"codex executable missing: {codex_exe}"
    hashes["codex.exe"] = file_sha256(codex_exe)
    host_exe = codex_exe.parent / "codex-code-mode-host.exe"
    if host_exe.is_file():
        hashes["codex-code-mode-host.exe"] = file_sha256(host_exe)
    exec_srv = codex_exe.parent / "codex-exec-server.exe"
    if exec_srv.is_file():
        hashes["codex-exec-server.exe"] = file_sha256(exec_srv)

    if version and version in QUALIFIED_BINARY_HASHES:
        expected = QUALIFIED_BINARY_HASHES[version]
        for name, want_sha in expected.items():
            if hashes.get(name) != want_sha:
                return False, hashes, f"unqualified hash for {version}/{name}"
        return True, hashes, None
    return False, hashes, f"untested codex version: {version}"


def find_real_program(app_server_pid: int) -> tuple[Path, str]:
    """Find the single real ``codex.exe`` in the process tree of ``app_server_pid`` (Spec 3.2)."""
    if os.name != "nt":
        raise LaunchError("BLOCKED_INFRA", "platform_not_supported")
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)

    class _ProcessEntry32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    snap = k32.CreateToolhelp32Snapshot(0x00000002, 0)
    if snap == ctypes.c_void_p(-1).value or not snap:
        raise LaunchError("BLOCKED_INFRA", "preflight_failed", "process snapshot failed")

    children: dict[int, list[int]] = {}
    try:
        entry = _ProcessEntry32W()
        entry.dwSize = ctypes.sizeof(entry)
        if k32.Process32FirstW(snap, ctypes.byref(entry)):
            while True:
                children.setdefault(int(entry.th32ParentProcessID), []).append(
                    int(entry.th32ProcessID)
                )
                if not k32.Process32NextW(snap, ctypes.byref(entry)):
                    break
    finally:
        k32.CloseHandle(snap)

    # BFS from app_server_pid
    tree_pids: list[int] = []
    q: list[int] = [int(app_server_pid)]
    visited: set[int] = set()
    while q:
        pid = q.pop(0)
        if pid in visited:
            continue
        visited.add(pid)
        tree_pids.append(pid)
        q.extend(children.get(pid, []))

    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.QueryFullProcessImageNameW.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.LPWSTR,
        ctypes.POINTER(wintypes.DWORD),
    ]
    k32.QueryFullProcessImageNameW.restype = wintypes.BOOL

    codex_paths: list[Path] = []
    for pid in tree_pids:
        h = k32.OpenProcess(0x1000, False, pid)
        if not h:
            continue
        try:
            size = wintypes.DWORD(1024)
            buf = ctypes.create_unicode_buffer(1024)
            if k32.QueryFullProcessImageNameW(h, 0, buf, ctypes.byref(size)):
                p = Path(buf.value)
                low = str(p).replace("/", "\\").lower()
                if p.name.lower() == "codex.exe" and "\\ai-quota\\" not in low:
                    if p not in codex_paths:
                        codex_paths.append(p)
        finally:
            k32.CloseHandle(h)

    if len(codex_paths) != 1:
        raise LaunchError(
            "BLOCKED_INFRA",
            "preflight_failed",
            f"expected exactly 1 real codex.exe in app-server tree, found {len(codex_paths)}",
        )
    real_exe = codex_paths[0]
    return real_exe, file_sha256(real_exe)


def _cut_utf8_at_line_end(text: str, max_bytes: int) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    cut = raw[:max_bytes].decode("utf-8", errors="ignore")
    last_nl = cut.rfind("\n")
    if last_nl > 0:
        return cut[: last_nl + 1]
    return cut


def write_first_read(
    frozen_dir: Path,
    *,
    candidate_patch_text: str | None = None,
    changed_text_files: list[tuple[str, str]] | None = None,
) -> FirstReadSpec | None:
    """Create ``first-read-<16 hex>.txt`` inside ``frozen_dir`` (Spec 3.5, B5)."""
    body = ""
    if candidate_patch_text:
        body = _cut_utf8_at_line_end(candidate_patch_text, FIRST_READ_MAX_BYTES)
    elif changed_text_files:
        parts: list[str] = []
        for rel, content in changed_text_files:
            parts.append(f"=== {rel} ===\n{content}\n")
        body = _cut_utf8_at_line_end("".join(parts), FIRST_READ_MAX_BYTES)
    if not body.strip():
        return None

    secret = secrets.token_hex(16)  # 32 hex chars
    filename = f"first-read-{secrets.token_hex(8)}.txt"  # 16 hex chars
    target = frozen_dir / filename
    content = f"READ-PROOF {secret}\n{body}"
    if not content.endswith("\n"):
        content += "\n"

    # Create strictly new regular file
    fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, content.encode("utf-8"))
    finally:
        os.close(fd)

    if target.is_symlink() or not target.is_file():
        target.unlink(missing_ok=True)
        raise LaunchError("BLOCKED_INFRA", "read_evidence_unavailable", "first-read not regular")

    return FirstReadSpec(
        filename=filename,
        path=target,
        command=f"type {filename}",
        secret=secret,
        expected_content=content,
        sha256=file_sha256(target),
    )


def _normalize_shell_command(cmd: str) -> str:
    s = cmd.strip()
    # Unwrap cmd.exe /c '...' or cmd /d /c ... or powershell.exe -Command '...'
    patterns = (
        r'^(?:"[^"]*cmd\.exe"|cmd(?:\.exe)?)\s+(?:/[a-zA-Z]\s+)*?/c\s+(.*)$',
        r'^(?:"[^"]*powershell\.exe"|powershell(?:\.exe)?|pwsh(?:\.exe)?)\s+'
        r"(?:-[a-zA-Z]+\s+)*?-Command\s+(.*)$",
    )
    for pat in patterns:
        m = re.match(pat, s, re.IGNORECASE | re.DOTALL)
        if m:
            inner = m.group(1).strip()
            if len(inner) >= 2 and inner[0] == inner[-1] and inner[0] in ("'", '"'):
                inner = inner[1:-1].strip()
            s = inner
            break
    # Also unwrap nested `cmd /d /c ...` if model ran `cmd /d /c type first-read-...`
    m2 = re.match(r"^cmd(?:\.exe)?\s+(?:/[a-zA-Z]\s+)*?/c\s+(.*)$", s, re.IGNORECASE)
    if m2:
        s = m2.group(1).strip()
    return s


def _normalize_text(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n").rstrip("\n")


def check_first_read(
    raw_log_text: str,
    expected_command: str,
    expected_content: str,
) -> tuple[bool, str | None]:
    """Gate 1: verify the very first started/completed command executed ``expected_command`` and matched output."""
    want_cmd = _normalize_shell_command(expected_command)
    want_out = _normalize_text(expected_content)
    first_started_id: str | None = None
    saw_first_started = False
    for line in raw_log_text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        ev_type = ev.get("type")
        item = ev.get("item") if ev_type in ("item.started", "item.completed") else ev
        if not isinstance(item, dict):
            continue
        if item.get("type") != "command_execution":
            continue
        item_id = str(item.get("id") or "")
        if ev_type == "item.started":
            if not saw_first_started:
                saw_first_started = True
                first_started_id = item_id
                if _normalize_shell_command(str(item.get("command") or "")) != want_cmd:
                    return False, "no_source_read"
            continue
        # P2-03: if any command started before this completed one, reject out-of-order completion.
        if saw_first_started and first_started_id and item_id and item_id != first_started_id:
            return False, "no_source_read"
        if item.get("status") not in (None, "completed"):
            return False, "no_source_read"
        if item.get("exit_code") != 0:
            return False, "no_source_read"
        actual_cmd = _normalize_shell_command(str(item.get("command") or ""))
        actual_out = _normalize_text(str(item.get("aggregated_output") or item.get("output") or ""))
        if actual_cmd == want_cmd and actual_out == want_out:
            return True, None
        return False, "no_source_read"
    return False, "no_source_read"


def find_forbidden_items(raw_log_text: str) -> tuple[bool, str | None, str | None]:
    """Gate 2: inspect raw JSONL log for forbidden or unclassified item types (Spec 3.5).

    Returns ``(ok, blocked_status, reason)``.
    """
    for line in raw_log_text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        item = ev.get("item")
        if not isinstance(item, dict):
            continue
        itype = item.get("type")
        if not isinstance(itype, str) or not itype:
            continue
        if itype in ALLOWED_LOG_ITEM_TYPES:
            continue
        if itype == "tool_call":
            tool_name = str(item.get("tool") or item.get("name") or "")
            if tool_name == "exec":
                continue
            return False, "BLOCKED", f"forbidden_tool_used: tool_call:{tool_name}"
        if itype in FORBIDDEN_LOG_ITEM_TYPES:
            return False, "BLOCKED", f"forbidden_tool_used: {itype}"
        return False, "BLOCKED_INFRA", f"unclassified_item: {itype}"
    return True, None, None


def make_box_login_token(tag: str = "BOXLOGIN", acct: str = "acct-box") -> str:
    """Create a synthetic unsigned JWT strictly for the in-box made-up auth.json."""

    def _b64(obj: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    claims = {
        "email": "box@example.invalid",
        "exp": int(time.time()) + 864000,
        "https://api.openai.com/auth": {
            "chatgpt_plan_type": "plus",
            "chatgpt_account_id": acct,
            "chatgpt_user_id": "user-" + acct,
        },
    }
    sig = base64.urlsafe_b64encode(f"{tag}-{secrets.token_hex(8)}".encode()).decode().rstrip("=")
    return ".".join((_b64({"alg": "none"}), _b64(claims), sig))


def make_box_login_file(token: str, acct: str = "acct-box") -> str:
    return json.dumps(
        {
            "auth_mode": "chatgpt",
            "OPENAI_API_KEY": None,
            "tokens": {
                "id_token": token,
                "access_token": token,
                "refresh_token": "made-up-" + acct,
                "account_id": acct,
            },
            "last_refresh": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
    )


class LoginHelper:
    """Runs ``codex app-server`` outside the box on the pinned folder (A3, D10).

    Never opens ``auth.json``. Obtains the live ChatGPT authorization header in memory
    through a ``NetGate(mode="login_check")`` proxy.
    """

    def __init__(
        self,
        command_prefix: list[str],
        *,
        env: dict[str, str],
        target_backend_base: str | None = None,
        credentials_store: str | None = None,
        extra_lock_args: list[str] | None = None,
        timeout_sec: float = 20.0,
    ) -> None:
        self.command_prefix = list(command_prefix)
        self.env = dict(env)
        self.credentials_store = credentials_store
        self.extra_lock_args = list(extra_lock_args or [])
        self.timeout_sec = timeout_sec
        self.gate = NetGate(mode="login_check", target_url=target_backend_base)
        self.proc: subprocess.Popen[str] | None = None
        self._queue: queue.Queue[str] = queue.Queue()
        self._req_id = 0
        self._call_lock = threading.RLock()
        self.renew_calls = 0
        self.pinned_home: str | None = None

    def start(self, *, use_gate_base_url: bool = True) -> dict[str, Any]:
        gate_base = f"http://127.0.0.1:{self.gate.port}/{self.gate.key}/backend-api"
        cmd = [*self.command_prefix]
        if self.credentials_store:
            cmd.extend(["-c", f'cli_auth_credentials_store="{self.credentials_store}"'])
        cmd.extend(self.extra_lock_args)
        if use_gate_base_url:
            cmd.extend(["-c", f'chatgpt_base_url="{gate_base}"'])
        cmd.append("app-server")
        self.proc = subprocess.Popen(
            cmd,
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        threading.Thread(target=self._reader, daemon=True).start()
        init_res = self.call(
            "initialize", {"clientInfo": {"name": "topstep_g4_harness", "version": "1.0"}}
        )
        if self.proc.stdin is not None:
            self.proc.stdin.write('{"jsonrpc":"2.0","method":"initialized","params":{}}\n')
            self.proc.stdin.flush()
        return init_res if isinstance(init_res, dict) else {}

    def _reader(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        for line in self.proc.stdout:
            self._queue.put(line)

    def call(
        self, method: str, params: dict[str, Any] | None = None, *, timeout: float | None = None
    ) -> dict[str, Any]:
        with self._call_lock:
            if self.proc is None or self.proc.stdin is None:
                raise LaunchError("BLOCKED_INFRA", "preflight_failed", "login helper not started")
            self._req_id += 1
            req_id = self._req_id
            payload = json.dumps(
                {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}
            )
            try:
                self.proc.stdin.write(payload + "\n")
                self.proc.stdin.flush()
            except OSError as exc:
                raise LaunchError(
                    "BLOCKED_INFRA", "preflight_failed", f"helper write failed: {exc}"
                ) from exc
            deadline = time.time() + (timeout or self.timeout_sec)
            while time.time() < deadline:
                if self.proc.poll() is not None:
                    break
                try:
                    raw = self._queue.get(timeout=0.2)
                except queue.Empty:
                    continue
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if isinstance(msg, dict) and msg.get("id") == req_id and "method" not in msg:
                    if "error" in msg:
                        return {"_error": msg["error"]}
                    res = msg.get("result")
                    return res if isinstance(res, dict) else {"value": res}
            raise LaunchError("BLOCKED_INFRA", "preflight_failed", f"timeout waiting for {method}")

    def capture_auth_header(self) -> tuple[str, str] | None:
        with self._call_lock:
            self.gate.captured_auth_header = None
            self.call("account/rateLimits/read")
            return self.gate.captured_auth_header

    def renew_auth_header(self) -> tuple[str, str] | None:
        with self._call_lock:
            self.renew_calls += 1
            acct_res = self.call("account/read", {"refreshToken": True})
            if isinstance(acct_res, dict) and "_error" in acct_res:
                err_msg = str((acct_res.get("_error") or {}).get("message", ""))
                if "HTTPS origin" in err_msg:
                    meta_env, _ = build_child_env(self.env, pinned_home=self.pinned_home)
                    meta_helper = LoginHelper(
                        self.command_prefix,
                        env=meta_env,
                        credentials_store=self.credentials_store,
                        extra_lock_args=self.extra_lock_args,
                        timeout_sec=self.timeout_sec,
                    )
                    try:
                        meta_helper.start(use_gate_base_url=False)
                        retry_res = meta_helper.call("account/read", {"refreshToken": True})
                        if isinstance(retry_res, dict) and "_error" in retry_res:
                            return None
                    finally:
                        meta_helper.close()
                else:
                    return None
            return self.capture_auth_header()

    def close(self) -> None:
        if self.proc is not None:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(self.proc.pid)],
                    capture_output=True,
                    check=False,
                )
            else:
                try:
                    self.proc.kill()
                except OSError:
                    pass
            try:
                self.proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                pass
            self.proc = None
        self.gate.close()


def _redact_command_lines(lines: list[str], secrets_to_mask: list[str]) -> list[str]:
    cleaned: list[str] = []
    for line in lines:
        cur = line
        for sec in secrets_to_mask:
            if sec:
                cur = cur.replace(sec, "<redacted>")
        cleaned.append(cur)
    return cleaned


def run_boxed_codex_launch(
    *,
    work_root: Path,
    codex_dir: Path,
    expected_program_sha256: str,
    frozen_dir: Path,
    prompt_bytes: bytes,
    mode: str = "review",
    auth_header: tuple[str, str] | None = None,
    renew_fn: Callable[[], tuple[str, str] | None] | None = None,
    rehearsal_record_path: Path | None = None,
    rehearse_to: Path | None = None,
    target_url: str | None = None,
    model: str = "gpt-6.2-sol",
    reasoning_effort: str = "medium",
    output_schema: Path | None = None,
    output_file: Path | None = None,
    allow_api_key_login: bool = False,
    auth_mode: str = "chatgpt",
    python_copy_exe: Path | None = None,
    timeout_sec: float = 300.0,
    secret_needles: list[str] | None = None,
) -> BoxedLaunchResult:
    """Execute one complete boxed Codex launch (rehearsal or review pass) per A1-A4, S1-S5, U1-U2."""
    t0 = time.time()
    launch_id = secrets.token_hex(6)
    res = BoxedLaunchResult(launch_id=launch_id)

    if auth_mode == "api_key":
        if allow_api_key_login:
            res.status = "BLOCKED_INFRA"
            res.reason = "api_key_handover_unproven"
        else:
            res.status = "BLOCKED_AUTH"
            res.reason = "api_key_login"
        res.seconds = round(time.time() - t0, 2)
        return res

    # Rehearsal deletes any older record at start (U2.1); review validates record before box (U2.3-4)
    expected_tool_hash: str | None = None
    if mode == "rehearsal":
        if rehearse_to is not None:
            rehearse_to.unlink(missing_ok=True)
    else:
        if rehearsal_record_path is None:
            res.status = "BLOCKED_INFRA"
            res.reason = "no rehearsal record"
            res.seconds = round(time.time() - t0, 2)
            return res
        try:
            rh = validate_rehearsal_record(rehearsal_record_path, expected_program_sha256)
            expected_tool_hash = rh["declared_tools"]
        except GateRefused as exc:
            res.status = "BLOCKED_INFRA"
            res.reason = str(exc).replace("BLOCKED_INFRA: ", "")
            res.seconds = round(time.time() - t0, 2)
            return res

    if mode == "review" and not auth_header:
        res.status = "BLOCKED_AUTH"
        res.reason = "no login header"
        res.seconds = round(time.time() - t0, 2)
        return res

    cleanup_stale_containers()
    try:
        work_root.mkdir(parents=True, exist_ok=True)
        py_exe = python_copy_exe or prepare_python_copy(work_root / "py")
        codex_copy_dir = work_root / f"codex-{launch_id}"
        shutil.copytree(codex_dir, codex_copy_dir)
        exe_copy = codex_copy_dir / "codex.exe"
    except OSError as exc:
        res.status = "BLOCKED_INFRA"
        res.reason = f"setup_failed: {exc}"
        res.seconds = round(time.time() - t0, 2)
        return res

    denied = DeniedReceiver()
    box: Box | None = None
    gate: NetGate | None = None
    watcher: CommandLineWatcher | None = None
    rv: SuspendedProcess | None = None
    out_chunks: list[bytes] = []
    relay_lost_flag = threading.Event()
    box_token = make_box_login_token()
    record_mem: dict[str, Any] | None = None
    provisional_ok = False
    scanned_lines: list[str] = []

    box_out_file: Path | None = None
    box_schema_file: Path | None = None
    writer_thread: threading.Thread | None = None

    try:
        try:
            box = Box(work_root, py_exe)
        except OSError as exc:
            raise LaunchError("BLOCKED_INFRA", "box_not_effective", str(exc)) from exc

        box.grant_read(py_exe.parent)
        box.grant_read(codex_copy_dir)
        box.grant_read(frozen_dir)

        home_dir = box.dir / "home"
        tmp_dir = box.dir / "tmp"
        out_stage_dir = box.dir / "out"
        schema_stage_dir = box.dir / "schema"
        home_dir.mkdir(exist_ok=True)
        tmp_dir.mkdir(exist_ok=True)
        (home_dir / "auth.json").write_text(make_box_login_file(box_token), encoding="utf-8")
        if output_schema is not None:
            schema_stage_dir.mkdir(exist_ok=True)
            box_schema_file = schema_stage_dir / output_schema.name
            shutil.copy2(output_schema, box_schema_file)
        box.grant_read(box.dir)
        box.grant_modify(home_dir)
        box.grant_modify(tmp_dir)
        # P2-01: keep reviewer -o strictly inside box.dir/out; NEVER grant Modify on out_dir or live repo
        if output_file is not None:
            out_stage_dir.mkdir(exist_ok=True)
            box_out_file = out_stage_dir / output_file.name
            box.grant_modify(out_stage_dir)

        sys_env = {k: v for k, v in os.environ.items() if k.upper() in _BOX_SYS_ENV_KEYS}
        box_env = {
            **sys_env,
            "PATH": r"C:\Windows\System32;C:\Windows;C:\Program Files\Git\cmd",
            "TEMP": str(tmp_dir),
            "TMP": str(tmp_dir),
            "CODEX_HOME": str(home_dir),
            "USERPROFILE": str(home_dir),
            "HOME": str(home_dir),
            "LOCALAPPDATA": str(tmp_dir),
            "APPDATA": str(tmp_dir),
        }

        gate = NetGate(
            mode=mode,
            target_url=target_url,
            auth_header=auth_header,
            renew_fn=renew_fn,
            expected_tool_hash=expected_tool_hash,
            expected_model=model,
            expected_effort=reasoning_effort,
        )
        watcher = CommandLineWatcher(box)
        relay_port = box.start_relay(
            ("127.0.0.1", gate.port),
            box_env,
            lambda: (relay_lost_flag.set(), gate.stop_event.set()),
        )

        st_ok, st_report = box.run_self_test(denied, box_env)
        res.transport["container_name"] = box.name
        res.transport["self_test"] = st_report
        if not st_ok:
            raise LaunchError("BLOCKED_INFRA", "box_not_effective", "self-test failed")

        relay_url = f"http://127.0.0.1:{relay_port}"
        box_env.update(
            HTTP_PROXY=relay_url,
            HTTPS_PROXY=relay_url,
            ALL_PROXY=relay_url,
            NO_PROXY="127.0.0.1",
        )
        cmd = build_codex_exec_command(
            exe_copy,
            model=model,
            reasoning_effort=reasoning_effort,
            openai_base_url=f"{relay_url}/{gate.key}",
            cwd=frozen_dir,
            output_schema=box_schema_file,
            output_file=box_out_file,
            credentials_store="file",
            box_verified=True,
        )
        ok_cmd, cmd_errs = verify_codex_command(
            cmd,
            box_env,
            box_verified=True,
            expected_program_sha256=expected_program_sha256,
            expected_model=model,
            expected_effort=reasoning_effort,
        )
        if not ok_cmd:
            raise LaunchError("BLOCKED", "locks_not_effective", "; ".join(cmd_errs))

        try:
            rv = SuspendedProcess(cmd, box_env, frozen_dir, box.job, box.sid_ptr)
        except OSError as exc:
            raise LaunchError("BLOCKED_INFRA", "box_not_effective", str(exc)) from exc
        res.reviewer_created = True

        ok_tok, checks, _facts = rv.verify_before_resume(
            expected_sid=box.sid,
            expected_image=exe_copy,
            expected_sha256=expected_program_sha256,
        )
        res.transport["token_checks"] = checks
        res.transport["program_sha256"] = expected_program_sha256
        if not ok_tok:
            box.end_tree()
            failed = [k for k, v in checks.items() if not v]
            raise LaunchError(
                "BLOCKED_INFRA", "box_not_effective", "token checks failed: " + ",".join(failed)
            )

        # P1-001: resume the exact verified handle FIRST, then stream prompt_bytes on a writer
        # thread so prompts > 4 KB (Windows anonymous pipe buffer) never deadlock before resume.
        rv.resume()
        res.reviewer_resumed = True

        def _write_prompt() -> None:
            try:
                if prompt_bytes:
                    rv.stdin.write(prompt_bytes)
            except (OSError, ValueError):
                pass
            finally:
                try:
                    rv.stdin.close()
                except (OSError, ValueError):
                    pass

        writer_thread = threading.Thread(target=_write_prompt, daemon=True)
        writer_thread.start()

        reader = threading.Thread(target=lambda: out_chunks.append(rv.stdout.read()), daemon=True)
        reader.start()
        deadline = time.time() + timeout_sec
        while (
            rv.poll() is None
            and not gate.stop_event.is_set()
            and denied.tcp == 0
            and denied.udp == 0
            and time.time() < deadline
        ):
            time.sleep(0.05)

        res.exit_code = rv.poll()
        relay_lost_before_end = relay_lost_flag.is_set()
        before_cnt, after_cnt = box.end_tree()
        time.sleep(0.2)
        scanned_lines = watcher.stop()
        reader.join(3.0)
        res.transport["tree"] = {"running_when_ended": before_cnt, "running_after": after_cnt}

        if denied.tcp > 0 or denied.udp > 0:
            raise LaunchError("BLOCKED_INFRA", "direct_traffic")
        if after_cnt != 0:
            raise LaunchError("BLOCKED_INFRA", "processes_left")
        if not gate.alive or (relay_lost_before_end and res.exit_code is None):
            raise LaunchError("BLOCKED_INFRA", "gate_lost")

        if mode == "rehearsal" and gate.failure == "rehearsal done":
            record_mem = {
                "complete": True,
                "launch": launch_id,
                "program": expected_program_sha256,
                "declared_tools": gate.first_tool_hash,
                "local_tools": sorted(gate.local_tools or []),
            }
            raise LaunchError("REHEARSAL_OK", "rehearsal done")

        if gate.failure:
            if gate.failure.startswith("BLOCKED_AUTH"):
                raise LaunchError("BLOCKED_AUTH", gate.failure)
            if gate.failure.startswith("BLOCKED:"):
                raise LaunchError("BLOCKED", gate.failure)
            if gate.failure.startswith("forbidden_tool_used") or gate.failure.startswith(
                "local tools not allowed"
            ):
                raise LaunchError("BLOCKED", gate.failure)
            raise LaunchError("BLOCKED_INFRA", gate.failure)

        if res.exit_code is None:
            raise LaunchError("BLOCKED_INFRA", "timeout")
        if res.exit_code != 0:
            raise LaunchError("BLOCKED_INFRA", f"reviewer exit {res.exit_code}")
        if gate.open_calls:
            raise LaunchError("BLOCKED_INFRA", f"unanswered_tool_call: {len(gate.open_calls)}")
        if gate.probe_state != "open" or gate.completed_responses < 1:
            raise LaunchError("BLOCKED_INFRA", "route_unverified")
        provisional_ok = True
    except LaunchError as exc:
        if exc.status != "REHEARSAL_OK":
            res.status = exc.status
            res.reason = exc.reason
        else:
            res.status = "REHEARSAL_OK"
            res.reason = "rehearsal done"
    finally:
        res.raw_output = (out_chunks[0] if out_chunks else b"").decode("utf-8", "replace")
        if rv is not None:
            rv.close_handles()
        if watcher is not None and not watcher.ended:
            scanned_lines = watcher.stop()

        # U1: command-line scan coverage & credential scan (initial + any renewed credentials)
        needles: list[str] = list(secret_needles or [])
        if gate is not None:
            for gn in gate.seen_secret_needles:
                if gn and gn not in needles:
                    needles.append(gn)
        if auth_header:
            tok = auth_header[0].removeprefix("Bearer ").strip()
            if tok and tok not in needles:
                needles.append(tok)
                parts = tok.split(".")
                if len(parts) == 3 and parts[2] and parts[2] not in needles:
                    needles.append(parts[2])
        if watcher is not None and res.reviewer_resumed:
            hits = sum(any(n in line for n in needles) for line in scanned_lines) if needles else 0
            total_started = watcher.total_started or 0
            complete_scan = len(scanned_lines) == total_started
            res.command_line_scan = {
                "processes_started": total_started,
                "command_lines_scanned": len(scanned_lines),
                "credential_matches": hits,
                "complete": complete_scan,
            }
            if hits > 0:
                provisional_ok = False
                record_mem = None
                res.status = "BLOCKED_INFRA"
                res.reason = "credential_exposed: in_command_line"
            elif not complete_scan and (provisional_ok or record_mem is not None):
                provisional_ok = False
                record_mem = None
                res.status = "BLOCKED_INFRA"
                res.reason = (
                    f"command_line_scan_incomplete: {len(scanned_lines)} of {total_started}"
                )

        if writer_thread is not None:
            writer_thread.join(2.0)

        if box is not None and box_out_file is not None and output_file is not None:
            if box_out_file.is_file() and not box_out_file.is_symlink():
                try:
                    output_file.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(box_out_file, output_file)
                except OSError as exc:
                    if provisional_ok or record_mem is not None:
                        provisional_ok = False
                        record_mem = None
                        res.status = "BLOCKED_INFRA"
                        res.reason = f"output_copy_failed: {exc}"

        if box is not None:
            res.cleanup = box.close()
            if provisional_ok and not all(res.cleanup.values()):
                provisional_ok = False
                res.status = "BLOCKED_INFRA"
                res.reason = (
                    "processes_left" if not res.cleanup.get("no_process_left") else "cleanup"
                )

        for _ in range(10):
            shutil.rmtree(codex_copy_dir, ignore_errors=True)
            if not codex_copy_dir.exists():
                break
            time.sleep(0.05)
        program_copy_removed = not codex_copy_dir.exists()
        res.cleanup["program_copy_removed"] = program_copy_removed
        if not program_copy_removed and (provisional_ok or record_mem is not None):
            provisional_ok = False
            record_mem = None
            res.status = "BLOCKED_INFRA"
            res.reason = "cleanup"

        res.denied = denied.counts()
        denied.close()

        # U2: publish rehearsal record ONLY after cleanup + complete scan + zero direct traffic
        if mode == "rehearsal" and rehearse_to is not None:
            if record_mem is not None:
                if not all(res.cleanup.values()):
                    record_mem = None
                    res.status = "BLOCKED_INFRA"
                    res.reason = "rehearsal cleanup"
                elif res.denied.get("tcp", 0) > 0 or res.denied.get("udp", 0) > 0:
                    record_mem = None
                    res.status = "BLOCKED_INFRA"
                    res.reason = "direct_traffic"
                else:
                    publish_rehearsal_record(rehearse_to, record_mem)
                    res.record_published = rehearse_to.is_file()

        # T1: final qualification decided LAST, after cleanup and denied check
        if provisional_ok and (res.denied.get("tcp", 0) > 0 or res.denied.get("udp", 0) > 0):
            provisional_ok = False
            res.status = "BLOCKED_INFRA"
            res.reason = "direct_traffic"

        res.qualified = bool(provisional_ok and mode == "review")
        res.transport["command_line_scan"] = dict(res.command_line_scan)
        res.transport["denied"] = dict(res.denied)
        res.transport["cleanup"] = dict(res.cleanup)
        if gate is not None:
            res.transport["gate"] = gate.transport_record()
            gate.close()
        res.transport["qualified"] = res.qualified
        res.seconds = round(time.time() - t0, 2)

    return res


def _parse_codex_version(codex_exe: Path, env: dict[str, str]) -> str | None:
    try:
        r = subprocess.run(
            [str(codex_exe), "--version"],
            env=env,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        tokens = (r.stdout or "").strip().split()
        return tokens[-1] if tokens else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def _checked_home_label(checked_home: str | None) -> str:
    if not checked_home:
        return "default"
    norm = str(checked_home).replace("/", "\\")
    marker = "\\ai-quota\\profiles\\codex\\"
    idx = norm.lower().find(marker)
    if idx >= 0:
        rest = norm[idx + len(marker) :].lstrip("\\")
        acct_folder = rest.split("\\", 1)[0]
        if acct_folder:
            return acct_folder
    return "default"


def run_codex_preflight(
    *,
    route_mode: str = "auto",
    allow_api_key_login: bool = False,
    base_env: dict[str, str] | None = None,
    work_root: Path,
    frozen_dir: Path,
    rehearsal_record_path: Path,
    model: str = "gpt-6.2-sol",
    reasoning_effort: str = "medium",
    platform_name: str | None = None,
    local_appdata: str | None = None,
    user_path: str | None = None,
    path: str | None = None,
    native_resolver: Callable[[], list[str] | None] | None = None,
    target_backend_base: str | None = None,
    skip_rehearsal: bool = False,
    python_copy_exe: Path | None = None,
) -> dict[str, Any]:
    """Run the full Spec 3.2 + Amendment 1 + Addendum 3 preflight sequence.

    Never writes secrets to disk or returned dicts. The live ``auth_header`` is
    returned in-memory only under ``_auth_header`` (and ``_login_helper``) so the
    caller can hand it to per-pass ``NetGate`` instances and close the helper.
    """
    eff_env = dict(os.environ if base_env is None else base_env)
    route = resolve_codex_route(
        route_mode,
        platform_name=platform_name,
        local_appdata=local_appdata,
        user_path=user_path,
        path=path,
        native_resolver=native_resolver,
    )
    if route.blocked_status:
        return {
            "status": route.blocked_reason or "preflight_failed",
            "gate_status": route.blocked_status,
            "reason": route.blocked_reason or "preflight_failed",
            "message": route.message,
            "route": route.route,
            "route_fallback_reason": None,
        }

    route_fallback_reason: str | None = None
    active_route = route

    def _run_helper_once(
        rt: CodexRoute,
    ) -> tuple[LoginHelper | None, dict[str, Any] | None, int | None, list[str]]:
        child_env, removed_vars = build_child_env(
            eff_env,
            pinned_home=None,
            strip_codex_home=rt.strip_codex_home_for_preflight,
        )
        lock_args = [
            "-c",
            f'model="{model}"',
            "-c",
            f'model_reasoning_effort="{reasoning_effort}"',
            "-c",
            'approval_policy="never"',
            "-c",
            "agents.enabled=false",
            *[x for feat in DISABLED_FEATURES for x in ("--disable", feat)],
            "-c",
            'web_search="disabled"',
            "-c",
            "project_doc_max_bytes=0",
            "-c",
            "project_root_markers=[]",
        ]
        helper = LoginHelper(
            rt.command,
            env=child_env,
            target_backend_base=target_backend_base,
            extra_lock_args=lock_args,
        )
        try:
            init_res = helper.start()
            helper.pinned_home = (
                str(init_res.get("codexHome") or init_res.get("codex_home") or "").strip() or None
            )
            acct_res = helper.call("account/read")
            if (
                isinstance(acct_res, dict)
                and "_error" in acct_res
                and "HTTPS origin" in str((acct_res.get("_error") or {}).get("message", ""))
            ):
                # codex 0.179.0 rejects http://127.0.0.1 chatgpt_base_url during account/read
                # workspace routing discovery; query account metadata via a separate app-server
                # pinned to the exact same codexHome without chatgpt_base_url override while
                # keeping LoginHelper for header capture.
                pinned_init = str(
                    init_res.get("codexHome") or init_res.get("codex_home") or ""
                ).strip() or None
                meta_env, _ = build_child_env(child_env, pinned_home=pinned_init)
                meta_helper = LoginHelper(
                    rt.command,
                    env=meta_env,
                    target_backend_base=target_backend_base,
                    extra_lock_args=lock_args,
                    timeout_sec=20.0,
                )
                try:
                    meta_helper.start(use_gate_base_url=False)
                    acct_res = meta_helper.call("account/read")
                finally:
                    meta_helper.close()
            req_res = helper.call("configRequirements/read")
            cfg_res = helper.call("config/read", {"includeLayers": True})
            rl_res = helper.call("account/rateLimits/read")
            auth_hdr = helper.gate.captured_auth_header
            real_exe, real_sha = find_real_program(helper.proc.pid) if helper.proc else (None, "")
            return (
                helper,
                {
                    "initialize": init_res,
                    "account": acct_res,
                    "requirements": req_res,
                    "config": cfg_res,
                    "rate_limits": rl_res,
                    "auth_header": auth_hdr,
                    "real_exe": real_exe,
                    "real_sha": real_sha,
                },
                None,
                removed_vars,
            )
        except (LaunchError, OSError):
            rc = helper.proc.poll() if helper.proc is not None else None
            helper.close()
            return None, None, rc, removed_vars

    helper, data, rc, removed_vars = _run_helper_once(active_route)
    if helper is None and rc == 127 and active_route.route == "ai_quota" and route_mode == "auto":
        native_rt = resolve_codex_route(
            "native",
            platform_name=platform_name,
            local_appdata=local_appdata,
            user_path=user_path,
            path=path,
            native_resolver=native_resolver,
        )
        if native_rt.blocked_status:
            return {
                "status": "preflight_failed",
                "gate_status": "BLOCKED_INFRA",
                "reason": "shim_exit_127_no_native",
                "message": native_rt.message,
                "route": "native",
                "route_fallback_reason": "shim_exit_127",
            }
        active_route = native_rt
        route_fallback_reason = "shim_exit_127"
        helper, data, rc, removed_vars = _run_helper_once(active_route)

    if helper is None:
        helper, data, rc, removed_vars = _run_helper_once(active_route)

    if helper is None or data is None:
        return {
            "status": "preflight_failed",
            "gate_status": "BLOCKED_INFRA",
            "reason": "preflight_failed",
            "message": (
                "Codex login preflight failed after one retry; you may rerun with --backend agy."
            ),
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "removed_login_variables": removed_vars,
        }

    init_res = data["initialize"]
    checked_home = str(init_res.get("codexHome") or init_res.get("codex_home") or "").strip() or None
    home_label = _checked_home_label(checked_home)
    ai_quota_passthrough = bool(
        active_route.route == "ai_quota"
        and checked_home
        and "\\ai-quota\\profiles\\codex\\" not in checked_home.replace("/", "\\").lower()
    )

    acct_kind, acct_meta = classify_account(data["account"])
    if acct_kind == "none":
        helper.close()
        hint = (
            "Open AI Quota and verify the target or sign in again."
            if active_route.route == "ai_quota"
            else "Run `codex login` and retry."
        )
        return {
            "status": "login_required",
            "gate_status": "BLOCKED_AUTH",
            "reason": "login_required",
            "message": f"Codex login required ({active_route.route}). {hint}",
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "ai_quota_passthrough": ai_quota_passthrough,
            "removed_login_variables": removed_vars,
        }

    if acct_kind == "api_key":
        helper.close()
        if allow_api_key_login:
            return {
                "status": "api_key_handover_unproven",
                "gate_status": "BLOCKED_INFRA",
                "reason": "api_key_handover_unproven",
                "message": (
                    "--allow-api-key-login is blocked with api_key_handover_unproven until "
                    "synthetic API-key handover is qualified (A3)."
                ),
                "route": active_route.route,
                "route_fallback_reason": route_fallback_reason,
                "checked_home_label": home_label,
                "auth_mode": "apiKey",
                "removed_login_variables": removed_vars,
            }
        return {
            "status": "api_key_login",
            "gate_status": "BLOCKED_AUTH",
            "reason": "api_key_login",
            "message": (
                "Codex account is an API key (billed per use). Refused by default (D4); "
                "use a ChatGPT login or pass --allow-api-key-login."
            ),
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "auth_mode": "apiKey",
            "removed_login_variables": removed_vars,
        }

    if acct_kind != "chatgpt":
        helper.close()
        return {
            "status": "auth_unknown",
            "gate_status": "BLOCKED_INFRA",
            "reason": "auth_unknown",
            "message": f"Unsupported or malformed Codex account type: {acct_meta}",
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "removed_login_variables": removed_vars,
        }

    cfg_res = data["config"]
    layers = cfg_res.get("layers") if isinstance(cfg_res, dict) else None
    ok_mgmt, mgmt_why = check_managed_context(
        data["requirements"],
        layers if isinstance(layers, list) else None,
        acct_meta.get("plan_type"),
    )
    if not ok_mgmt:
        helper.close()
        return {
            "status": "managed_context",
            "gate_status": "BLOCKED_INFRA",
            "reason": "managed_context",
            "message": f"Company-managed or unsupported Codex plan refused: {mgmt_why}",
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "auth_mode": "chatgpt",
            "removed_login_variables": removed_vars,
        }

    ok_locks, lock_errs = check_effective_locks(
        cfg_res, expected_model=model, expected_effort=reasoning_effort
    )
    if not ok_locks:
        helper.close()
        return {
            "status": "locks_not_effective",
            "gate_status": "BLOCKED",
            "reason": "locks_not_effective",
            "message": "Effective Codex locks failed: " + "; ".join(lock_errs),
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "auth_mode": "chatgpt",
            "removed_login_variables": removed_vars,
        }

    real_exe: Path | None = data.get("real_exe")
    real_sha: str = data.get("real_sha") or ""
    if real_exe is None or not real_sha:
        helper.close()
        return {
            "status": "preflight_failed",
            "gate_status": "BLOCKED_INFRA",
            "reason": "preflight_failed",
            "message": "Could not identify the single real codex.exe in app-server process tree.",
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "checked_home_label": home_label,
            "auth_mode": "chatgpt",
            "removed_login_variables": removed_vars,
        }

    ver_env, _ = build_child_env(eff_env, pinned_home=checked_home)
    codex_version = _parse_codex_version(real_exe, ver_env)
    if codex_version and codex_version in DISQUALIFIED_VERSIONS:
        helper.close()
        return {
            "status": "locks_not_effective",
            "gate_status": "BLOCKED",
            "reason": "disqualified_codex_version",
            "message": f"Codex version {codex_version} is disqualified.",
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "codex_version": codex_version,
            "tested_version": False,
        }

    qualified_bins, bin_hashes, _bin_note = verify_companion_binaries(real_exe, codex_version)
    tested_version = bool(codex_version in TESTED_CODEX_VERSIONS and qualified_bins)

    cfg_inner = cfg_res.get("config") if isinstance(cfg_res, dict) else None
    cred_store = (
        cfg_inner.get("cli_auth_credentials_store") if isinstance(cfg_inner, dict) else None
    )

    # P2-05: fail closed BEFORE rehearsal or returning "ok" if no ChatGPT auth header was captured
    if not data.get("auth_header"):
        helper.close()
        return {
            "status": "no_login_header",
            "gate_status": "BLOCKED_AUTH",
            "reason": "no_login_header",
            "message": (
                "Codex login helper reported chatgpt account but did not emit an authorization "
                "header through the local gate. Open AI Quota or run `codex login` and retry."
            ),
            "route": active_route.route,
            "route_fallback_reason": route_fallback_reason,
            "codex_version": codex_version,
            "tested_version": tested_version,
            "checked_home_label": home_label,
            "auth_mode": "chatgpt",
            "removed_login_variables": removed_vars,
        }

    tool_list_sha256: str | None = None
    rehearsal_result: dict[str, Any] | None = None
    if not skip_rehearsal:
        reh = run_boxed_codex_launch(
            work_root=work_root / "rehearsal",
            codex_dir=real_exe.parent,
            expected_program_sha256=real_sha,
            frozen_dir=frozen_dir,
            prompt_bytes=b"rehearsal",
            mode="rehearsal",
            rehearse_to=rehearsal_record_path,
            model=model,
            reasoning_effort=reasoning_effort,
            python_copy_exe=python_copy_exe,
            timeout_sec=60.0,
        )
        rehearsal_result = {
            "launch_id": reh.launch_id,
            "record_published": reh.record_published,
            "status": reh.status,
            "reason": reh.reason,
            "cleanup": reh.cleanup,
            "command_line_scan": reh.command_line_scan,
        }
        if not reh.record_published:
            helper.close()
            st = (
                reh.status
                if reh.status in ("BLOCKED", "BLOCKED_INFRA", "BLOCKED_AUTH")
                else "BLOCKED_INFRA"
            )
            return {
                "status": reh.reason or "preflight_failed",
                "gate_status": st,
                "reason": reh.reason or "rehearsal_failed",
                "message": f"Codex boxed rehearsal failed: {reh.reason}",
                "route": active_route.route,
                "route_fallback_reason": route_fallback_reason,
                "codex_version": codex_version,
                "tested_version": tested_version,
                "checked_home_label": home_label,
                "auth_mode": "chatgpt",
                "program_sha256": real_sha,
                "rehearsal": rehearsal_result,
                "removed_login_variables": removed_vars,
            }
        rec_obj = validate_rehearsal_record(rehearsal_record_path, real_sha)
        tool_list_sha256 = rec_obj["declared_tools"]

    rl_res = data.get("rate_limits")

    def _strip_account_ids(obj: Any) -> Any:
        if isinstance(obj, dict):
            return {
                k: _strip_account_ids(v)
                for k, v in obj.items()
                if str(k).lower() not in {"accountid", "account_id"}
            }
        if isinstance(obj, list):
            return [_strip_account_ids(x) for x in obj]
        return obj

    rate_limits_clean = (
        _strip_account_ids(rl_res) if isinstance(rl_res, dict) and "_error" not in rl_res else None
    )

    return {
        "status": "ok",
        "gate_status": None,
        "reason": None,
        "message": "Codex preflight passed.",
        "route": active_route.route,
        "route_fallback_reason": route_fallback_reason,
        "codex_version": codex_version,
        "tested_version": tested_version,
        "checked_home": checked_home,
        "checked_home_label": home_label,
        "ai_quota_passthrough": ai_quota_passthrough,
        "auth_mode": "chatgpt",
        "credentials_store": cred_store,
        "program_path": str(real_exe),
        "program_sha256": real_sha,
        "companion_hashes": bin_hashes,
        "tool_list_sha256": tool_list_sha256,
        "rehearsal_record_path": str(rehearsal_record_path) if not skip_rehearsal else None,
        "rehearsal": rehearsal_result,
        "rate_limits": rate_limits_clean,
        "removed_login_variables": removed_vars,
        "_auth_header": data.get("auth_header"),
        "_login_helper": helper,
    }
