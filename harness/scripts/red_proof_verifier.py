"""Frozen-tree RED -> GREEN re-execution verifier for bugfix gate receipts.

Prevents G5 from blindly trusting self-reported ``red_proof.json`` claims when
``--require-frozen`` or ``--verify-red-proof`` is active by materializing
immutable ``git archive`` snapshots of ``base_sha`` and ``candidate_sha``,
overlaying only allowlisted test files from ``candidate_sha`` onto the base
snapshot, and re-executing the validated test commands under process-tree
containment.
"""

from __future__ import annotations

import hashlib
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

try:
    from harness.scripts.schema_utils import (
        cleanup_readonly_tree,
        close_job_handle,
        compute_tree_sha256,
        detach_reparse_or_symlink,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_int,
        materialize_frozen_tree,
        resolve_git_toplevel,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
    )
except ImportError:
    from schema_utils import (
        cleanup_readonly_tree,
        close_job_handle,
        compute_tree_sha256,
        detach_reparse_or_symlink,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_int,
        materialize_frozen_tree,
        resolve_git_toplevel,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
    )

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")

ENV_OR_IMPORT_ERROR_MARKERS = (
    "modulenotfounderror",
    "importerror",
    "syntaxerror",
    "collection error",
    "no tests ran",
    "collected 0 items",
    "fixture not found",
    "missing dependency",
    "cannot find module",
    "cannot find package",
    "err_module_not_found",
    "failed to resolve import",
    "no test files found",
    "no test suite found",
    "failed to load config",
)

HARMLESS_ENV_KEYS = frozenset(
    {
        "PYTHONUNBUFFERED",
        "PYTHONDONTWRITEBYTECODE",
        "NO_COLOR",
        "FORCE_COLOR",
        "TERM",
    }
)

ISOLATED_ENV_EXACT_STRIP = frozenset(
    {
        "VIRTUAL_ENV",
        "NODE_OPTIONS",
        "NODE_EXTRA_CA_CERTS",
        "NODE_PATH",
    }
)
ISOLATED_ENV_PREFIX_STRIP = ("PYTEST_", "VITEST", "NPM_CONFIG_")
PYTHON_ENV_KEEP = frozenset({"PYTHONIOENCODING", "PYTHONUTF8"})

SHELL_META_TOKENS = (";", "&&", "||", "|", ">", "<", "`", "$(")

PYTEST_UNSAFE_FLAGS = frozenset(
    {
        "-o",
        "--override-ini",
        "-p",
        "--rootdir",
        "--confcutdir",
        "-c",
        "--config-file",
        "--basetemp",
    }
)
PYTEST_UNSAFE_PREFIXES = (
    "--override-ini=",
    "--rootdir=",
    "--confcutdir=",
    "--config-file=",
    "--basetemp=",
)
PYTEST_UNSAFE_SHORT_LETTERS = frozenset({"o", "p", "c"})
PYTEST_VALUE_SHORT_LETTERS = frozenset({"k", "m", "r", "W"})

VITEST_UNSAFE_FLAGS = frozenset({"-c", "--config", "-w", "--watch"})
VITEST_UNSAFE_PREFIXES = ("--config=", "--watch=")
VITEST_UNSAFE_SHORT_LETTERS = frozenset({"c", "w"})
VITEST_VALUE_SHORT_LETTERS = frozenset({"t"})

PYTHON_EXE_RE = re.compile(r"^(?:python(?:\d+(?:\.\d+)*)?|py)(?:\.exe)?$")
DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")
FRONTEND_TEST_FILE_RE = re.compile(r"^.+\.(?:test|spec)\.(?:ts|tsx|js|jsx)$", re.IGNORECASE)
PYTEST_FAILED_RE = re.compile(r"\b\d+\s+failed\b", re.IGNORECASE)
PYTEST_PASSED_RE = re.compile(r"\b\d+\s+passed\b", re.IGNORECASE)
PYTEST_ZERO_RE = re.compile(r"(?:collected\s+0\s+items|no\s+tests\s+ran)", re.IGNORECASE)
VITEST_TESTS_FAILED_RE = re.compile(r"\btests\s+(?:[^\n]*?\b)?[1-9]\d*\s+failed\b", re.IGNORECASE)
VITEST_TESTS_PASSED_RE = re.compile(r"\btests\s+(?:[^\n]*?\b)?[1-9]\d*\s+passed\b", re.IGNORECASE)
VITEST_NO_TESTS_RE = re.compile(r"\btests\s+no\s+tests\b", re.IGNORECASE)


def _strip_quotes(tok: str) -> str:
    if len(tok) >= 2 and ((tok[0] == '"' and tok[-1] == '"') or (tok[0] == "'" and tok[-1] == "'")):
        return tok[1:-1]
    return tok


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()


def _validate_safe_rel_dir(raw_dir: str) -> tuple[str | None, str | None]:
    """Validate and normalize a repository-relative directory path."""
    if not isinstance(raw_dir, str) or not raw_dir.strip() or "\x00" in raw_dir:
        return None, "BLOCKED — empty or invalid directory argument in test command."
    norm = raw_dir.strip().replace("\\", "/")
    if norm.startswith("/") or DRIVE_PREFIX_RE.match(norm):
        return None, f"BLOCKED — absolute directory path is forbidden in test command: {raw_dir!r}."
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.rstrip("/")
    if not norm or norm == ".":
        return ".", None
    parts = norm.split("/")
    for part in parts:
        if not part or part in {".", "..", ".git"} or ":" in part:
            return None, f"BLOCKED — unsafe directory segment in test command: {raw_dir!r}."
    return "/".join(parts), None


def _check_single_path_value(val: str, raw_arg: str) -> str | None:
    if not val:
        return None
    if val.startswith(("/", "\\")) or DRIVE_PREFIX_RE.match(val):
        return f"BLOCKED — absolute path argument is forbidden in test command: {raw_arg!r}."
    file_part = val.split("::", 1)[0]
    segments = re.split(r"[/\\]", file_part)
    if any(seg in {"..", ".git"} for seg in segments):
        return f"BLOCKED — path traversal or .git reference is forbidden in test command: {raw_arg!r}."
    return None


def _has_disallowed_short_cluster(
    arg: str,
    unsafe_letters: frozenset[str],
    value_letters: frozenset[str],
) -> bool:
    """Inspect single-dash option clusters left-to-right until a value-consuming option."""
    if not arg.startswith("-") or arg.startswith("--") or len(arg) <= 1:
        return False
    for ch in arg[1:]:
        if ch in unsafe_letters:
            return True
        if ch in value_letters:
            return False
    return False


def _validate_runner_args(runner: str, args: list[str]) -> str | None:
    """Validate runner CLI flags (including short-option clusters) and argument paths."""
    if runner == "pytest":
        unsafe_flags = PYTEST_UNSAFE_FLAGS
        unsafe_prefixes = PYTEST_UNSAFE_PREFIXES
        unsafe_short = PYTEST_UNSAFE_SHORT_LETTERS
        value_short = PYTEST_VALUE_SHORT_LETTERS
    else:
        unsafe_flags = VITEST_UNSAFE_FLAGS
        unsafe_prefixes = VITEST_UNSAFE_PREFIXES
        unsafe_short = VITEST_UNSAFE_SHORT_LETTERS
        value_short = VITEST_VALUE_SHORT_LETTERS

    for arg in args:
        if (
            arg in unsafe_flags
            or arg.startswith(unsafe_prefixes)
            or _has_disallowed_short_cluster(arg, unsafe_short, value_short)
        ):
            return f"BLOCKED — disallowed {runner} flag {arg!r}."
        path_err = _validate_arg_path_safety(arg)
        if path_err:
            return path_err
    return None


def _validate_arg_path_safety(arg: str) -> str | None:
    """Reject path traversal, .git segments, and absolute paths in runner arguments."""
    err = _check_single_path_value(arg, arg)
    if err:
        return err
    if arg.startswith("-") and "=" in arg:
        val = _strip_quotes(arg.split("=", 1)[1])
        return _check_single_path_value(val, arg)
    return None


def parse_test_command(command_text: str) -> tuple[dict[str, Any] | None, str | None]:
    """Parse and strictly validate a bugfix RED/GREEN test command against an explicit allowlist."""
    if not isinstance(command_text, str):
        return None, "BLOCKED — test command must be a string."
    if not command_text.strip():
        return None, "BLOCKED — test command must not be empty."
    if "\n" in command_text or "\r" in command_text or "\x00" in command_text:
        return None, "BLOCKED — test command contains disallowed control characters (newline or NUL)."
    for meta in SHELL_META_TOKENS:
        if meta in command_text:
            return None, f"BLOCKED — shell metacharacter {meta!r} is forbidden in test command."

    try:
        raw_tokens = shlex.split(command_text.strip(), posix=False)
    except ValueError as exc:
        return None, f"BLOCKED — unbalanced quotes in test command: {exc}"

    tokens = [stripped for tok in raw_tokens if (stripped := _strip_quotes(tok).strip())]
    if not tokens:
        return None, "BLOCKED — test command produced no tokens."

    env_overrides: dict[str, str] = {}
    idx = 0
    while idx < len(tokens):
        env_match = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]*)=(.*)", tokens[idx])
        if not env_match:
            break
        key = env_match.group(1)
        val = _strip_quotes(env_match.group(2))
        if key not in HARMLESS_ENV_KEYS:
            return None, f"BLOCKED — disallowed environment variable prefix '{key}=' in test command."
        env_overrides[key] = val
        idx += 1

    if idx >= len(tokens):
        return None, "BLOCKED — test command has environment assignments without an executable."

    if ".." in re.split(r"[/\\]", tokens[idx]):
        return None, f"BLOCKED — path traversal in executable {tokens[idx]!r}."

    exe = Path(tokens[idx].replace("\\", "/")).name.lower()
    runner: str
    cwd_rel = "."
    args: list[str]

    if exe in {"pytest", "pytest.exe"}:
        runner = "pytest"
        args = tokens[idx + 1 :]
    elif PYTHON_EXE_RE.fullmatch(exe):
        if idx + 2 >= len(tokens) or tokens[idx + 1] != "-m" or tokens[idx + 2] != "pytest":
            return None, "BLOCKED — python test command must invoke '-m pytest' only."
        runner = "pytest"
        args = tokens[idx + 3 :]
    elif exe in {"uv", "uv.exe"}:
        if idx + 1 >= len(tokens) or tokens[idx + 1] != "run":
            return None, "BLOCKED — uv test command only permits 'uv run ...'."
        j = idx + 2
        while j < len(tokens):
            tok = tokens[j]
            if tok in {"--directory", "-C"}:
                if j + 1 >= len(tokens):
                    return None, f"BLOCKED — {tok} requires a directory argument."
                norm_dir, dir_err = _validate_safe_rel_dir(tokens[j + 1])
                if dir_err or norm_dir is None:
                    return None, dir_err
                cwd_rel = norm_dir
                j += 2
                continue
            if tok.startswith(("--directory=", "-C=")):
                norm_dir, dir_err = _validate_safe_rel_dir(tok.split("=", 1)[1])
                if dir_err or norm_dir is None:
                    return None, dir_err
                cwd_rel = norm_dir
                j += 1
                continue
            if tok.startswith("-"):
                return None, f"BLOCKED — disallowed uv run flag {tok!r}."
            break
        if j >= len(tokens):
            return None, "BLOCKED — uv run missing pytest target."
        if ".." in re.split(r"[/\\]", tokens[j]):
            return None, f"BLOCKED — path traversal in uv target {tokens[j]!r}."
        target_exe = Path(tokens[j].replace("\\", "/")).name.lower()
        if target_exe in {"pytest", "pytest.exe"}:
            runner = "pytest"
            args = tokens[j + 1 :]
        elif PYTHON_EXE_RE.fullmatch(target_exe):
            if j + 2 >= len(tokens) or tokens[j + 1] != "-m" or tokens[j + 2] != "pytest":
                return None, "BLOCKED — uv run python target must invoke '-m pytest' only."
            runner = "pytest"
            args = tokens[j + 3 :]
        else:
            return None, f"BLOCKED — disallowed uv run target {tokens[j]!r}; only pytest is allowed."
    elif exe in {"npm", "npm.cmd", "npm.exe", "pnpm", "pnpm.cmd", "pnpm.exe"}:
        dir_flags = ("--prefix",) if exe.startswith("npm") else ("--dir", "-C")
        explicit_dir = False
        j = idx + 1
        while j < len(tokens):
            tok = tokens[j]
            if tok in dir_flags:
                if j + 1 >= len(tokens):
                    return None, f"BLOCKED — {tok} requires a directory argument."
                norm_dir, dir_err = _validate_safe_rel_dir(tokens[j + 1])
                if dir_err or norm_dir is None:
                    return None, dir_err
                cwd_rel = norm_dir
                explicit_dir = True
                j += 2
                continue
            if any(tok.startswith(f"{flag}=") for flag in dir_flags):
                norm_dir, dir_err = _validate_safe_rel_dir(tok.split("=", 1)[1])
                if dir_err or norm_dir is None:
                    return None, dir_err
                cwd_rel = norm_dir
                explicit_dir = True
                j += 1
                continue
            if tok.startswith("-"):
                return None, f"BLOCKED — disallowed {exe} flag {tok!r}."
            break
        if not explicit_dir:
            cwd_rel = "frontend"
        if j >= len(tokens) or tokens[j] != "test":
            return None, f"BLOCKED — {exe} only permits the 'test' subcommand."
        j += 1
        if j < len(tokens) and tokens[j] == "--":
            j += 1
        runner = "vitest"
        args = tokens[j:]
    elif exe in {"npx", "npx.cmd", "npx.exe", "vitest", "vitest.cmd", "vitest.exe"}:
        j = idx
        if exe.startswith("npx"):
            j += 1
            if j >= len(tokens):
                return None, "BLOCKED — npx missing vitest target."
            if tokens[j].startswith("-"):
                return None, f"BLOCKED — disallowed npx flag {tokens[j]!r}."
            if ".." in re.split(r"[/\\]", tokens[j]):
                return None, f"BLOCKED — path traversal in npx target {tokens[j]!r}."
            v_exe = Path(tokens[j].replace("\\", "/")).name.lower()
            if v_exe not in {"vitest", "vitest.cmd", "vitest.exe"}:
                return None, f"BLOCKED — npx only permits vitest, got {tokens[j]!r}."
        runner = "vitest"
        cwd_rel = "frontend"
        args = tokens[j + 1 :]
    else:
        return None, f"BLOCKED — disallowed test runner {tokens[idx]!r}."

    arg_err = _validate_runner_args(runner, args)
    if arg_err:
        return None, arg_err
    if runner == "vitest":
        if not args or args[0] != "run":
            args = ["run", *args]
        env_overrides["CI"] = "true"

    return (
        {
            "runner": runner,
            "cwd_rel": cwd_rel,
            "args": args,
            "env": env_overrides,
            "raw_command": command_text,
        },
        None,
    )


def _is_allowed_test_path(rel_posix: str) -> bool:
    """Return True only for allowlisted test file paths inside the repository."""
    if not isinstance(rel_posix, str) or not rel_posix or "\x00" in rel_posix:
        return False
    norm = rel_posix.replace("\\", "/")
    if norm.startswith("/") or DRIVE_PREFIX_RE.match(norm):
        return False
    parts = norm.split("/")
    if any(not part or part in {".", "..", ".git"} or ":" in part for part in parts):
        return False

    filename = parts[-1]
    if parts[0] == "tests" and len(parts) >= 2 and filename.endswith(".py"):
        return True
    if len(parts) >= 3 and parts[0] in {"harness", "backend"} and parts[1] == "tests" and filename.endswith(".py"):
        return True
    if len(parts) >= 3 and parts[0] == "frontend" and parts[1] == "src":
        return bool(FRONTEND_TEST_FILE_RE.fullmatch(filename))
    return False


def _ensure_safe_tree_destination(base_tree: Path, rel_posix: str) -> Path:
    base_resolved = base_tree.resolve()
    cur = base_tree
    for segment in rel_posix.split("/"):
        cur = cur / segment
        if is_reparse_or_symlink(cur):
            raise RuntimeError(f"Refused overlay onto symlink/reparse path: {cur}")
    dest_resolved = cur.resolve(strict=False)
    if not dest_resolved.is_relative_to(base_resolved):
        raise RuntimeError(f"Refused overlay path escaping base_tree: {rel_posix!r}")
    return cur


def _overlay_candidate_test_files(
    git_top: Path,
    base_sha: str,
    candidate_sha: str,
    base_tree: Path,
    *,
    timeout_sec: float = 60.0,
) -> list[str]:
    """Overlay changed/added allowlisted test files from ``candidate_sha`` onto ``base_tree``."""
    diff_proc = run_managed_cmd(
        ["git", "-C", str(git_top), "diff", "--name-status", "-z", base_sha, candidate_sha],
        timeout_sec=timeout_sec,
        text=False,
    )
    if diff_proc.returncode != 0:
        err_msg = diff_proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git diff --name-status failed ({base_sha[:12]}..{candidate_sha[:12]}): {err_msg}")

    tokens = diff_proc.stdout.split(b"\x00")
    candidate_paths: set[str] = set()
    idx = 0
    while idx < len(tokens):
        status_b = tokens[idx]
        if not status_b:
            idx += 1
            continue
        status_str = status_b.decode("utf-8", errors="strict")
        if status_str.startswith(("R", "C")):
            if idx + 2 >= len(tokens):
                raise RuntimeError("Malformed git diff --name-status -z rename/copy entry.")
            dest_posix = tokens[idx + 2].decode("utf-8", errors="strict")
            idx += 3
            if _is_allowed_test_path(dest_posix):
                candidate_paths.add(dest_posix)
        else:
            if idx + 1 >= len(tokens):
                raise RuntimeError("Malformed git diff --name-status -z entry.")
            path_posix = tokens[idx + 1].decode("utf-8", errors="strict")
            idx += 2
            if status_str[0] in {"A", "M", "T"} and _is_allowed_test_path(path_posix):
                candidate_paths.add(path_posix)

    overlaid: list[str] = []
    for rel_posix in sorted(candidate_paths):
        ls_proc = run_managed_cmd(
            ["git", "-C", str(git_top), "ls-tree", "-z", candidate_sha, "--", rel_posix],
            timeout_sec=timeout_sec,
            text=False,
        )
        if ls_proc.returncode != 0:
            err_msg = ls_proc.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"git ls-tree failed for {rel_posix!r}: {err_msg}")
        ls_line = ls_proc.stdout.split(b"\x00", 1)[0].decode("utf-8", errors="replace")
        if ls_line and ls_line.split(" ", 1)[0] == "120000":
            raise RuntimeError(f"Refused symlink test file overlay from candidate commit: {rel_posix!r}")

        blob_proc = run_managed_cmd(
            ["git", "-C", str(git_top), "show", f"{candidate_sha}:{rel_posix}"],
            timeout_sec=timeout_sec,
            text=False,
        )
        if blob_proc.returncode != 0:
            err_msg = blob_proc.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"git show failed for {candidate_sha[:12]}:{rel_posix}: {err_msg}")

        dest_path = _ensure_safe_tree_destination(base_tree, rel_posix)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        if dest_path.exists():
            os.chmod(dest_path, stat.S_IWRITE)
        dest_path.write_bytes(blob_proc.stdout)
        os.chmod(dest_path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)
        overlaid.append(rel_posix)

    return overlaid


def _attach_dir_link(link_path: Path, target_path: Path) -> bool:
    """Attach a temporary directory junction (Windows) or symlink (POSIX) if absent."""
    if link_path.exists() or is_reparse_or_symlink(link_path) or not target_path.is_dir():
        return False
    link_path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        proc = run_managed_cmd(
            ["cmd", "/c", "mklink", "/J", str(link_path), str(target_path.resolve())],
            timeout_sec=30.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"Failed to create directory junction '{link_path}' -> '{target_path}': "
                f"{(proc.stderr or proc.stdout).strip()}"
            )
    else:
        os.symlink(str(target_path.resolve()), str(link_path), target_is_directory=True)
    return True


def _resolve_backend_venv_python(repo_root: Path, git_top: Path) -> Path | None:
    for base in (repo_root, git_top):
        for rel in (Path("backend/.venv/Scripts/python.exe"), Path("backend/.venv/bin/python")):
            candidate = base / rel
            if candidate.is_file():
                return candidate
    return None


def _is_stripped_parent_env_key(key: str) -> bool:
    upper = key.upper()
    if upper in ISOLATED_ENV_EXACT_STRIP:
        return True
    if upper.startswith(ISOLATED_ENV_PREFIX_STRIP):
        return True
    return upper.startswith("PYTHON") and upper not in PYTHON_ENV_KEEP


def _build_isolated_env(tree: Path, tree_cwd: Path, spec: dict[str, Any]) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not _is_stripped_parent_env_key(k)}
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["UV_NO_SYNC"] = "1"
    env["CI"] = "true"
    for key, val in spec.get("env", {}).items():
        env[key] = str(val)

    py_paths = [str(tree_cwd)]
    if spec["cwd_rel"] == "." and (tree / "backend").is_dir():
        py_paths.append(str(tree / "backend"))
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    return env


def _prepare_runner_invocation(
    *,
    repo_root: Path,
    git_top: Path,
    tree: Path,
    spec: dict[str, Any],
    attached_links: list[Path],
) -> tuple[list[str] | None, Path | None, dict[str, str] | None, str | None]:
    tree_resolved = tree.resolve()
    tree_cwd = tree / spec["cwd_rel"] if spec["cwd_rel"] != "." else tree
    if is_reparse_or_symlink(tree_cwd) or not tree_cwd.is_dir():
        return None, None, None, f"BLOCKED — target directory {spec['cwd_rel']!r} missing in frozen tree."
    if not tree_cwd.resolve().is_relative_to(tree_resolved):
        return None, None, None, f"BLOCKED — target directory {spec['cwd_rel']!r} escapes frozen tree."

    env = _build_isolated_env(tree, tree_cwd, spec)

    if spec["runner"] == "pytest":
        needs_backend_venv = (
            spec["cwd_rel"] == "backend" or (tree_cwd / "pyproject.toml").is_file()
        )
        if needs_backend_venv:
            python_exe = _resolve_backend_venv_python(repo_root, git_top)
            if python_exe is None:
                return (
                    None,
                    None,
                    None,
                    "BLOCKED — backend/.venv python is missing for frozen-tree pytest execution.",
                )
        else:
            python_exe = Path(sys.executable)
        cmd = [str(python_exe), "-m", "pytest", "-p", "no:cacheprovider", *spec["args"]]
        return cmd, tree_cwd, env, None

    # Vitest runner
    target_nm: Path | None = None
    for base in (repo_root, git_top):
        cand_nm = base / spec["cwd_rel"] / "node_modules"
        if cand_nm.is_dir():
            target_nm = cand_nm
            break
    if target_nm is None:
        return (
            None,
            None,
            None,
            f"BLOCKED — {spec['cwd_rel']}/node_modules is missing for frozen-tree vitest execution.",
        )

    link_path = tree_cwd / "node_modules"
    if _attach_dir_link(link_path, target_nm):
        attached_links.append(link_path)

    vitest_mjs = tree_cwd / "node_modules" / "vitest" / "vitest.mjs"
    if not vitest_mjs.is_file():
        return None, None, None, "BLOCKED — node_modules/vitest/vitest.mjs is missing."

    node_exe = shutil.which("node.exe") or shutil.which("node")
    if not node_exe:
        return None, None, None, "BLOCKED — node executable not found on PATH."

    vitest_args = spec["args"] if spec["args"] and spec["args"][0] == "run" else ["run", *spec["args"]]
    cmd = [node_exe, str(vitest_mjs), *vitest_args]
    return cmd, tree_cwd, env, None


def _run_managed_test(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout_sec: float | None,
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
        return 2, "", "", False, f"{type(exc).__name__}: {exc}"

    try:
        effective_timeout = timeout_sec if timeout_sec and timeout_sec > 0 else None
        stdout, stderr = proc.communicate(timeout=effective_timeout)
        return (
            proc.returncode if proc.returncode is not None else 1,
            stdout or "",
            stderr or "",
            False,
            None,
        )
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


def _evaluate_red_outcome(
    *,
    runner: str,
    observed_exit: int,
    combined_output: str,
    reported_red_exit: Any,
) -> tuple[str | None, str | None]:
    if observed_exit == 0:
        return (
            "FAILED",
            "FAILED — RED re-execution unexpectedly PASSED (exit=0) on base_sha; regression not reproduced.",
        )
    if runner == "pytest" and observed_exit in {2, 3, 4, 5}:
        return (
            "BLOCKED",
            f"BLOCKED — RED pytest exited with non-test-failure code {observed_exit} on base_sha.",
        )

    clean_output = ANSI_ESCAPE_RE.sub("", combined_output)
    lowered = clean_output.lower()
    for marker in ENV_OR_IMPORT_ERROR_MARKERS:
        if marker in lowered:
            return (
                "BLOCKED",
                f"BLOCKED — RED re-execution hit environment/import/collection error ({marker!r}) on base_sha.",
            )

    if runner == "pytest" and not PYTEST_FAILED_RE.search(clean_output):
        return (
            "BLOCKED",
            "BLOCKED — RED pytest output did not report an observed test failure count on base_sha.",
        )
    if runner == "vitest":
        if VITEST_NO_TESTS_RE.search(lowered):
            return (
                "BLOCKED",
                "BLOCKED — RED vitest reported no executed tests on base_sha.",
            )
        if not VITEST_TESTS_FAILED_RE.search(lowered):
            return (
                "BLOCKED",
                "BLOCKED — RED vitest output did not report an observed failing test count on base_sha.",
            )

    if not is_strict_int(reported_red_exit) or observed_exit != reported_red_exit:
        return (
            "BLOCKED",
            f"BLOCKED — RED exit code mismatch (observed={observed_exit}, reported={reported_red_exit!r}).",
        )
    return None, None


def _evaluate_green_outcome(
    *,
    runner: str,
    observed_exit: int,
    combined_output: str,
    reported_green_exit: Any,
) -> tuple[str | None, str | None]:
    if observed_exit != 0:
        return (
            "FAILED",
            f"FAILED — GREEN re-execution failed on candidate_sha (exit={observed_exit}).",
        )

    clean_output = ANSI_ESCAPE_RE.sub("", combined_output)
    lowered = clean_output.lower()
    if runner == "pytest":
        if PYTEST_ZERO_RE.search(clean_output) or not PYTEST_PASSED_RE.search(clean_output):
            return (
                "FAILED",
                "FAILED — GREEN pytest executed zero passing tests on candidate_sha.",
            )
    elif runner == "vitest":
        if (
            "no test files found" in lowered
            or "no test suite found" in lowered
            or VITEST_NO_TESTS_RE.search(lowered)
            or re.search(r"\b0\s+passed\b", lowered)
            or not VITEST_TESTS_PASSED_RE.search(lowered)
        ):
            return (
                "FAILED",
                "FAILED — GREEN vitest executed zero passing tests on candidate_sha.",
            )

    if not is_strict_int(reported_green_exit) or observed_exit != reported_green_exit:
        return (
            "BLOCKED",
            f"BLOCKED — GREEN exit code mismatch (observed={observed_exit}, reported={reported_green_exit!r}).",
        )
    return None, None


def verify_red_proof_in_frozen_trees(
    *,
    repo_root: Path,
    base_sha: str,
    candidate_sha: str,
    red_proof: dict[str, Any],
    timeout_sec: float = 120.0,
) -> tuple[str, str, dict[str, Any]]:
    """Re-execute RED on base_sha (with overlaid test files) and GREEN on candidate_sha in frozen trees."""
    if not is_hex_sha40(base_sha) or not is_hex_sha40(candidate_sha) or base_sha == candidate_sha:
        msg = "BLOCKED — frozen RED->GREEN verification requires distinct valid 40-hex base_sha and candidate_sha."
        return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": msg}

    if not isinstance(red_proof, dict):
        msg = "BLOCKED — missing red_proof object for frozen RED->GREEN verification."
        return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": msg}

    red_cmd = red_proof.get("red_test_command")
    green_cmd = red_proof.get("green_test_command")
    if not isinstance(red_cmd, str) or not red_cmd.strip() or not isinstance(green_cmd, str) or not green_cmd.strip():
        msg = "BLOCKED — red_test_command and green_test_command are required when frozen RED->GREEN verification is active."
        return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": msg}

    red_spec, red_parse_err = parse_test_command(red_cmd)
    if red_spec is None:
        msg = red_parse_err or "BLOCKED — invalid red_test_command."
        return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": msg}

    green_spec, green_parse_err = parse_test_command(green_cmd)
    if green_spec is None:
        msg = green_parse_err or "BLOCKED — invalid green_test_command."
        return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": msg}

    deadline = (time.monotonic() + timeout_sec) if timeout_sec > 0 else None

    def _rem() -> float:
        if deadline is None:
            return 120.0
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise TimeoutError(f"verify_red_proof_in_frozen_trees timed out after {timeout_sec:.1f}s")
        return rem

    tmp_dir_obj = tempfile.TemporaryDirectory(prefix="h6-red-proof-")
    temp_root = Path(tmp_dir_obj.name)
    attached_links: list[Path] = []
    try:
        try:
            git_top = resolve_git_toplevel(repo_root, timeout_sec=_rem())
            base_tree = temp_root / "base"
            cand_tree = temp_root / "cand"
            materialize_frozen_tree(repo_root, base_sha, base_tree, timeout_sec=_rem())
            cand_info = materialize_frozen_tree(repo_root, candidate_sha, cand_tree, timeout_sec=_rem())
            overlaid_files = _overlay_candidate_test_files(
                git_top, base_sha, candidate_sha, base_tree, timeout_sec=_rem()
            )
            base_tree_sha256, _ = compute_tree_sha256(base_tree)
            cand_tree_sha256 = str(cand_info["frozen_tree_sha256"])
        except (OSError, ValueError, RuntimeError, TimeoutError, subprocess.TimeoutExpired) as exc:
            msg = f"BLOCKED — frozen tree preparation failed: {exc}"
            return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": str(exc)}

        red_cmd_list, red_cwd, red_env, red_prep_err = _prepare_runner_invocation(
            repo_root=repo_root,
            git_top=git_top,
            tree=base_tree,
            spec=red_spec,
            attached_links=attached_links,
        )
        if red_prep_err or red_cmd_list is None or red_cwd is None or red_env is None:
            msg = red_prep_err or "BLOCKED — failed to prepare RED runner."
            return "BLOCKED", msg, {
                "executed": False,
                "status": "BLOCKED",
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "error": msg,
            }

        try:
            red_rem = _rem()
        except TimeoutError as exc:
            msg = f"BLOCKED — {exc}"
            return "BLOCKED", msg, {"executed": False, "status": "BLOCKED", "error": str(exc)}

        red_exit, red_out, red_err_out, red_timed_out, red_spawn_err = _run_managed_test(
            red_cmd_list, cwd=red_cwd, env=red_env, timeout_sec=red_rem
        )
        if red_spawn_err is not None or red_timed_out:
            reason = f"timed out after {red_rem:.1f}s" if red_timed_out else f"spawn error: {red_spawn_err}"
            msg = f"BLOCKED — RED re-execution {reason}."
            return "BLOCKED", msg, {
                "executed": False,
                "status": "BLOCKED",
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "error": reason,
            }

        red_combined = f"{red_out}\n{red_err_out}"
        red_bad_status, red_bad_msg = _evaluate_red_outcome(
            runner=red_spec["runner"],
            observed_exit=red_exit,
            combined_output=red_combined,
            reported_red_exit=red_proof.get("red_exit_code"),
        )
        if red_bad_status is not None and red_bad_msg is not None:
            return red_bad_status, red_bad_msg, {
                "executed": True,
                "status": red_bad_status,
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "red_observed_exit_code": red_exit,
                "red_stdout_sha256": _sha256_text(red_out),
                "error": red_bad_msg,
            }

        green_cmd_list, green_cwd, green_env, green_prep_err = _prepare_runner_invocation(
            repo_root=repo_root,
            git_top=git_top,
            tree=cand_tree,
            spec=green_spec,
            attached_links=attached_links,
        )
        if green_prep_err or green_cmd_list is None or green_cwd is None or green_env is None:
            msg = green_prep_err or "BLOCKED — failed to prepare GREEN runner."
            return "BLOCKED", msg, {
                "executed": True,
                "status": "BLOCKED",
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "red_observed_exit_code": red_exit,
                "red_stdout_sha256": _sha256_text(red_out),
                "error": msg,
            }

        try:
            green_rem = _rem()
        except TimeoutError as exc:
            msg = f"BLOCKED — {exc}"
            return "BLOCKED", msg, {
                "executed": True,
                "status": "BLOCKED",
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "red_observed_exit_code": red_exit,
                "red_stdout_sha256": _sha256_text(red_out),
                "error": str(exc),
            }

        green_exit, green_out, green_err_out, green_timed_out, green_spawn_err = _run_managed_test(
            green_cmd_list, cwd=green_cwd, env=green_env, timeout_sec=green_rem
        )
        if green_spawn_err is not None or green_timed_out:
            reason = f"timed out after {green_rem:.1f}s" if green_timed_out else f"spawn error: {green_spawn_err}"
            msg = f"BLOCKED — GREEN re-execution {reason}."
            return "BLOCKED", msg, {
                "executed": True,
                "status": "BLOCKED",
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "red_observed_exit_code": red_exit,
                "red_stdout_sha256": _sha256_text(red_out),
                "error": reason,
            }

        green_combined = f"{green_out}\n{green_err_out}"
        green_bad_status, green_bad_msg = _evaluate_green_outcome(
            runner=green_spec["runner"],
            observed_exit=green_exit,
            combined_output=green_combined,
            reported_green_exit=red_proof.get("green_exit_code"),
        )
        if green_bad_status is not None and green_bad_msg is not None:
            return green_bad_status, green_bad_msg, {
                "executed": True,
                "status": green_bad_status,
                "base_tree_sha256": base_tree_sha256,
                "candidate_tree_sha256": cand_tree_sha256,
                "overlaid_test_files": overlaid_files,
                "red_observed_exit_code": red_exit,
                "green_observed_exit_code": green_exit,
                "red_stdout_sha256": _sha256_text(red_out),
                "green_stdout_sha256": _sha256_text(green_out),
                "error": green_bad_msg,
            }

        ok_msg = (
            f"Frozen RED->GREEN verified (RED exit={red_exit} on {base_sha[:12]} -> "
            f"GREEN exit={green_exit} on {candidate_sha[:12]}, overlaid={len(overlaid_files)})."
        )
        return "PASSED", ok_msg, {
            "executed": True,
            "status": "PASSED",
            "base_tree_sha256": base_tree_sha256,
            "candidate_tree_sha256": cand_tree_sha256,
            "overlaid_test_files": overlaid_files,
            "red_observed_exit_code": red_exit,
            "green_observed_exit_code": green_exit,
            "red_stdout_sha256": _sha256_text(red_out),
            "green_stdout_sha256": _sha256_text(green_out),
        }
    finally:
        for link_path in reversed(attached_links):
            with suppress(OSError):
                detach_reparse_or_symlink(link_path)
        cleanup_readonly_tree(temp_root)
        with suppress(OSError):
            tmp_dir_obj.cleanup()
