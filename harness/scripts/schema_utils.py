"""Shared strict JSON Schema validation and frozen git-archive helpers.

Provides strict primitive checks (rejecting string booleans and bool-as-int),
recursive JSON Schema instance validation, and deterministic read-only
materialization of immutable git commits for verification and review.
"""

from __future__ import annotations

import ctypes
import hashlib
import io
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import time
from collections import deque
from pathlib import Path
from typing import Any

HEX_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")


def is_strict_int(value: Any) -> bool:
    """Return True only for actual integers (never booleans)."""
    return isinstance(value, int) and not isinstance(value, bool)


def is_strict_bool(value: Any) -> bool:
    """Return True only for actual booleans."""
    return isinstance(value, bool)


def is_hex_sha40(value: Any) -> bool:
    """Return True only for lowercase 40-character hex commit SHAs."""
    return isinstance(value, str) and bool(HEX_SHA40_RE.fullmatch(value))


def _matches_json_type(value: Any, schema_type: str) -> bool:
    if schema_type == "object":
        return isinstance(value, dict)
    if schema_type == "array":
        return isinstance(value, list)
    if schema_type == "string":
        return isinstance(value, str)
    if schema_type == "integer":
        return is_strict_int(value)
    if schema_type == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if schema_type == "boolean":
        return is_strict_bool(value)
    if schema_type == "null":
        return value is None
    return False


def validate_instance_against_schema(
    instance: Any,
    schema: dict[str, Any],
    path: str = "$",
) -> list[str]:
    """Validate ``instance`` strictly against a JSON Schema subset."""
    errors: list[str] = []
    if not isinstance(schema, dict):
        return [f"{path}: invalid schema node"]

    schema_type = schema.get("type")
    if isinstance(schema_type, list):
        if not any(_matches_json_type(instance, str(t)) for t in schema_type):
            errors.append(f"{path}: expected one of types {schema_type!r}, got {type(instance).__name__}")
            return errors
    elif isinstance(schema_type, str):
        if not _matches_json_type(instance, schema_type):
            errors.append(f"{path}: expected type '{schema_type}', got {type(instance).__name__}")
            return errors

    if "enum" in schema:
        allowed = schema["enum"]
        if not any((isinstance(instance, bool) is isinstance(opt, bool)) and instance == opt for opt in allowed):
            errors.append(f"{path}: value {instance!r} is not in enum {allowed!r}")

    if isinstance(instance, str) and "minLength" in schema:
        min_len = schema["minLength"]
        if not is_strict_int(min_len) or min_len < 0:
            errors.append(f"{path}: invalid schema minLength {min_len!r}")
        elif len(instance) < min_len:
            errors.append(f"{path}: string length {len(instance)} is less than minLength {min_len}")

    if isinstance(instance, dict):
        props = schema.get("properties", {})
        required = schema.get("required", [])
        if isinstance(required, list):
            for req_key in required:
                if req_key not in instance:
                    errors.append(f"{path}: missing required property '{req_key}'")
        if schema.get("additionalProperties") is False and isinstance(props, dict):
            extra_keys = sorted(k for k in instance if k not in props)
            if extra_keys:
                errors.append(f"{path}: unexpected additionalProperties {extra_keys!r}")
        if isinstance(props, dict):
            for key, subschema in props.items():
                if key in instance and isinstance(subschema, dict):
                    errors.extend(validate_instance_against_schema(instance[key], subschema, f"{path}.{key}"))

    if isinstance(instance, list):
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for idx, item in enumerate(instance):
                errors.extend(validate_instance_against_schema(item, item_schema, f"{path}[{idx}]"))

    return errors


def is_reparse_or_symlink(path: Path) -> bool:
    """Return True if ``path`` is a symlink, Windows junction, or NTFS reparse point."""
    try:
        if path.is_symlink():
            return True
    except OSError:
        return False
    try:
        if hasattr(os.path, "isjunction") and os.path.isjunction(path):
            return True
    except OSError:
        return False
    try:
        st = path.lstat()
    except OSError:
        return False
    reparse_attr = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(getattr(st, "st_file_attributes", 0) & reparse_attr)


def detach_reparse_or_symlink(path: Path) -> None:
    """Detach a symlink or Windows junction without descending into or mutating its target."""
    if not is_reparse_or_symlink(path):
        return
    try:
        is_sym = path.is_symlink()
    except OSError:
        is_sym = False
    if os.name == "nt" and not is_sym:
        try:
            os.rmdir(path)
            return
        except FileNotFoundError:
            return
        except OSError:
            pass
    try:
        path.unlink(missing_ok=True)
    except PermissionError:
        if os.name == "nt":
            try:
                os.rmdir(path)
                return
            except FileNotFoundError:
                return
        raise


def cleanup_readonly_tree(path: Path) -> None:
    """Remove a directory tree, link, or file, detaching symlinks/junctions safely first."""
    if not path.exists() and not is_reparse_or_symlink(path):
        return
    if is_reparse_or_symlink(path):
        detach_reparse_or_symlink(path)
        return
    if path.is_file():
        os.chmod(path, stat.S_IWRITE)
        path.unlink(missing_ok=True)
        return

    try:
        os.chmod(path, stat.S_IRWXU)
    except OSError:
        pass

    for root_str, dirs, files in os.walk(path, topdown=True, followlinks=False):
        root_p = Path(root_str)
        kept_dirs: list[str] = []
        for dname in dirs:
            entry = root_p / dname
            if is_reparse_or_symlink(entry):
                detach_reparse_or_symlink(entry)
            else:
                try:
                    os.chmod(entry, stat.S_IRWXU)
                except OSError:
                    pass
                kept_dirs.append(dname)
        dirs[:] = kept_dirs
        for fname in files:
            entry = root_p / fname
            if is_reparse_or_symlink(entry):
                detach_reparse_or_symlink(entry)
            else:
                try:
                    os.chmod(entry, stat.S_IWRITE)
                except OSError:
                    pass

    def _clear_ro(func: Any, target: str, _exc: Any) -> None:
        target_p = Path(target)
        if is_reparse_or_symlink(target_p):
            detach_reparse_or_symlink(target_p)
            return
        os.chmod(target, stat.S_IRWXU if target_p.is_dir() else stat.S_IWRITE)
        func(target)

    if sys.version_info >= (3, 12):
        shutil.rmtree(path, onexc=_clear_ro)
    else:
        shutil.rmtree(path, onerror=_clear_ro)


def compute_tree_sha256(root_dir: Path) -> tuple[str, int]:
    """Compute a deterministic SHA-256 across sorted relative paths and file bytes."""
    tree_hasher = hashlib.sha256()
    files = sorted(
        (p for p in root_dir.rglob("*") if p.is_file() and not p.is_symlink()),
        key=lambda p: p.relative_to(root_dir).as_posix(),
    )
    for file_path in files:
        rel_posix = file_path.relative_to(root_dir).as_posix()
        file_digest = hashlib.sha256(file_path.read_bytes()).hexdigest()
        tree_hasher.update(f"{rel_posix}:{file_digest}\n".encode("utf-8"))
    return tree_hasher.hexdigest(), len(files)


def _run_git(
    cmd: list[str],
    *,
    timeout_sec: float = 60.0,
    binary: bool = False,
) -> subprocess.CompletedProcess[Any]:
    try:
        return run_managed_cmd(cmd, timeout_sec=timeout_sec, text=not binary)
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(f"Git command timed out after {timeout_sec:.1f}s: {' '.join(cmd)}") from exc


def resolve_git_toplevel(repo_root: Path, *, timeout_sec: float = 60.0) -> Path:
    """Resolve the git repository root even when ``repo_root`` is a nested/gitignored subdir."""
    resolved = repo_root.resolve()
    top = _run_git(["git", "-C", str(resolved), "rev-parse", "--show-toplevel"], timeout_sec=timeout_sec)
    if top.returncode != 0 or not top.stdout.strip():
        raise ValueError(f"Cannot resolve git repository root from '{resolved}': {top.stderr.strip()}")
    return Path(top.stdout.strip()).resolve()


def changed_files_for_commit(root: Path, commit_sha: str | None) -> list[str] | None:
    """Return normalized repo-relative paths modified by ``commit_sha``, or None if unavailable."""
    sha = commit_sha.strip() if isinstance(commit_sha, str) else ""
    if not sha or sha.startswith("-"):
        return None
    try:
        proc = run_managed_cmd(
            ["git", "-C", str(root), "diff-tree", "--no-commit-id", "--name-only", "-r", "--root", sha],
            timeout_sec=60.0,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    return [
        ln.strip().replace("\\", "/")
        for ln in proc.stdout.splitlines()
        if ln.strip()
    ]


def needs_full_harness_suite(changed_files: list[str] | None) -> bool:
    """Return True when the commit touches harness/, .agents/, AGENTS.md, or changed files are unknown."""
    if changed_files is None:
        return True
    for raw_path in changed_files:
        norm = str(raw_path).strip().replace("\\", "/")
        if norm.startswith(("harness/", ".agents/")) or norm == "AGENTS.md":
            return True
    return False


def materialize_frozen_tree(
    repo_root: Path,
    candidate_sha: str,
    dest_dir: Path,
    base_sha: str | None = None,
    *,
    timeout_sec: float = 60.0,
) -> dict[str, Any]:
    """Extract an immutable ``git archive`` snapshot into ``dest_dir`` and mark files read-only."""
    deadline = (time.monotonic() + timeout_sec) if timeout_sec > 0 else None

    def _rem() -> float:
        if deadline is None:
            return 60.0
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise TimeoutError(f"materialize_frozen_tree timed out after {timeout_sec:.1f}s")
        return rem

    git_top = resolve_git_toplevel(repo_root, timeout_sec=_rem())
    dest_dir = dest_dir.resolve()

    rev = _run_git(["git", "-C", str(git_top), "rev-parse", "--verify", f"{candidate_sha}^{{commit}}"], timeout_sec=_rem())
    if rev.returncode != 0:
        raise ValueError(f"Cannot resolve commit '{candidate_sha}': {rev.stderr.strip()}")
    resolved_sha = rev.stdout.strip()

    cleanup_readonly_tree(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    arch = _run_git(["git", "-C", str(git_top), "archive", "--format=tar", resolved_sha], timeout_sec=_rem(), binary=True)
    if arch.returncode != 0:
        err_msg = arch.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git archive failed for {resolved_sha}: {err_msg}")

    with tarfile.open(fileobj=io.BytesIO(arch.stdout), mode="r:") as tf:
        tf.extractall(dest_dir, filter="data")

    frozen_tree_sha256, file_count = compute_tree_sha256(dest_dir)
    for file_path in dest_dir.rglob("*"):
        if file_path.is_file() and not file_path.is_symlink():
            os.chmod(file_path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)

    resolved_base: str | None = None
    patch_path: Path | None = None
    if base_sha and base_sha != "ROOT_COMMIT":
        base_rev = _run_git(
            ["git", "-C", str(git_top), "rev-parse", "--verify", f"{base_sha}^{{commit}}"],
            timeout_sec=_rem(),
        )
        if base_rev.returncode != 0:
            raise ValueError(f"Cannot resolve base commit '{base_sha}': {base_rev.stderr.strip()}")
        resolved_base = base_rev.stdout.strip()
        diff_proc = _run_git(
            ["git", "-C", str(git_top), "diff", "--binary", f"{resolved_base}..{resolved_sha}"],
            timeout_sec=_rem(),
            binary=True,
        )
        if diff_proc.returncode != 0:
            err_msg = diff_proc.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"git diff failed for {resolved_base}..{resolved_sha}: {err_msg}")
        patch_path = dest_dir.parent / "candidate.patch"
        cleanup_readonly_tree(patch_path)
        patch_path.write_bytes(diff_proc.stdout)
        os.chmod(patch_path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)

    return {
        "candidate_sha": resolved_sha,
        "base_sha": resolved_base,
        "dest_dir": str(dest_dir),
        "patch_path": str(patch_path) if patch_path else None,
        "file_count": file_count,
        "frozen_tree_sha256": frozen_tree_sha256,
    }


def _configure_kernel32() -> Any:
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    k32.CreateJobObjectW.restype = wintypes.HANDLE
    k32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    k32.SetInformationJobObject.restype = wintypes.BOOL
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    k32.GetExitCodeProcess.restype = wintypes.BOOL
    k32.GetProcessTimes.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
    ]
    k32.GetProcessTimes.restype = wintypes.BOOL
    k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    k32.AssignProcessToJobObject.restype = wintypes.BOOL
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    k32.CloseHandle.restype = wintypes.BOOL
    return k32


def _configure_ntdll() -> Any:
    from ctypes import wintypes

    ntdll = ctypes.WinDLL("ntdll", use_last_error=True)
    ntdll.NtResumeProcess.argtypes = [wintypes.HANDLE]
    ntdll.NtResumeProcess.restype = ctypes.c_long
    return ntdll


def _create_kill_on_close_job(k32: Any) -> int:
    from ctypes import wintypes

    class _IoCounters(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class _BasicLimitInfo(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", wintypes.LARGE_INTEGER),
            ("PerJobUserTimeLimit", wintypes.LARGE_INTEGER),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _ExtendedLimitInfo(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _BasicLimitInfo),
            ("IoInfo", _IoCounters),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    job = k32.CreateJobObjectW(None, None)
    if not job:
        raise RuntimeError("Failed to attach Windows Job Object for process-tree containment")

    info = _ExtendedLimitInfo()
    info.BasicLimitInformation.LimitFlags = 0x00002000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if not k32.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
        k32.CloseHandle(job)
        raise RuntimeError("Failed to attach Windows Job Object for process-tree containment")
    return int(job)


def spawn_managed_process(cmd: list[str], **popen_kwargs: Any) -> tuple[subprocess.Popen[Any], int | None]:
    """Spawn a subprocess contained in a Win32 Job Object (from CREATE_SUSPENDED) or POSIX session."""
    kwargs = dict(popen_kwargs)
    if os.name != "nt":
        kwargs.setdefault("start_new_session", True)
        return subprocess.Popen(cmd, **kwargs), None

    from ctypes import wintypes

    kwargs["creationflags"] = int(kwargs.get("creationflags", 0)) | 0x00000004  # CREATE_SUSPENDED
    proc = subprocess.Popen(cmd, **kwargs)
    job: int | None = None
    try:
        k32 = _configure_kernel32()
        ntdll = _configure_ntdll()
        job = _create_kill_on_close_job(k32)
        proc_handle = wintypes.HANDLE(int(proc._handle))
        if not k32.AssignProcessToJobObject(wintypes.HANDLE(job), proc_handle):
            raise RuntimeError("Failed to attach Windows Job Object for process-tree containment")
        status = ntdll.NtResumeProcess(proc_handle)
        if status != 0:
            raise RuntimeError(f"Failed to attach Windows Job Object for process-tree containment (NtResumeProcess={status})")
        return proc, job
    except Exception:
        try:
            proc.kill()
        except OSError:
            pass
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            pass
        if job is not None:
            try:
                _configure_kernel32().CloseHandle(wintypes.HANDLE(job))
            except OSError:
                pass
        raise


def run_managed_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout_sec: float = 60.0,
    text: bool = True,
    errors: str = "replace",
) -> subprocess.CompletedProcess[Any]:
    """Run a command inside a managed process tree, killing descendants on timeout."""
    popen_kwargs: dict[str, Any] = {
        "cwd": str(cwd) if cwd is not None else None,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": text,
        "env": env,
    }
    if text:
        popen_kwargs["encoding"] = "utf-8"
        popen_kwargs["errors"] = errors

    proc, job_handle = spawn_managed_process(cmd, **popen_kwargs)
    try:
        effective_timeout = timeout_sec if timeout_sec > 0 else None
        stdout, stderr = proc.communicate(timeout=effective_timeout)
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=proc.returncode if proc.returncode is not None else 1,
            stdout=stdout,
            stderr=stderr,
        )
    except subprocess.TimeoutExpired:
        terminate_process_tree(proc, job_handle=job_handle)
        job_handle = None
        try:
            proc.communicate(timeout=2.0)
        except subprocess.TimeoutExpired:
            pass
        raise
    finally:
        close_job_handle(job_handle)


def close_job_handle(job_handle: int | None) -> None:
    """Close a Win32 Job Object handle if open."""
    if os.name != "nt" or not job_handle:
        return
    from ctypes import wintypes

    k32 = _configure_kernel32()
    k32.CloseHandle(wintypes.HANDLE(job_handle))


def terminate_process_tree(proc: subprocess.Popen[str], job_handle: int | None = None) -> None:
    """Terminate ``proc`` and all descendants, even if the immediate parent already exited."""
    try:
        if os.name == "nt":
            close_job_handle(job_handle)
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                capture_output=True,
                check=False,
                timeout=10,
            )
        else:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                return
            except OSError:
                if proc.poll() is None:
                    proc.terminate()
            if proc.poll() is None:
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    pass
            else:
                time.sleep(0.15)
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                if proc.poll() is None:
                    proc.kill()
    except OSError:
        if proc.poll() is None:
            try:
                proc.kill()
            except OSError:
                pass
    try:
        proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        pass


def get_process_identity(pid: int) -> tuple[bool, int | None]:
    """Return ``(is_alive, start_identity_int)`` for ``pid`` without racing PID reuse."""
    if not is_strict_int(pid) or pid <= 0:
        return False, None

    if os.name == "nt":
        from ctypes import wintypes

        process_query_limited_information = 0x1000
        still_active = 259
        error_access_denied = 5
        k32 = _configure_kernel32()
        handle = k32.OpenProcess(process_query_limited_information, False, int(pid))
        if not handle:
            if ctypes.get_last_error() == error_access_denied:
                return True, None
            return False, None
        try:
            exit_code = wintypes.DWORD(0)
            if not k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False, None
            if int(exit_code.value) != still_active:
                return False, None
            creation_time = wintypes.FILETIME()
            exit_time = wintypes.FILETIME()
            kernel_time = wintypes.FILETIME()
            user_time = wintypes.FILETIME()
            if not k32.GetProcessTimes(
                handle,
                ctypes.byref(creation_time),
                ctypes.byref(exit_time),
                ctypes.byref(kernel_time),
                ctypes.byref(user_time),
            ):
                return True, None
            ct_100ns = (int(creation_time.dwHighDateTime) << 32) | int(
                creation_time.dwLowDateTime
            )
            return True, ct_100ns
        finally:
            k32.CloseHandle(handle)

    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False, None
    except PermissionError:
        return True, None
    except OSError:
        return False, None

    proc_stat = Path(f"/proc/{int(pid)}/stat")
    if proc_stat.is_file():
        try:
            raw_stat = proc_stat.read_text(encoding="utf-8", errors="replace")
            rparen = raw_stat.rfind(")")
            if rparen != -1:
                fields = raw_stat[rparen + 1 :].split()
                if fields and fields[0] in {"Z", "X", "x"}:
                    return False, None
                if len(fields) >= 20:
                    return True, int(fields[19])
        except (OSError, ValueError):
            pass

    try:
        ps_proc = subprocess.run(
            ["ps", "-p", str(int(pid)), "-o", "lstart="],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        lstart = ps_proc.stdout.strip()
        if ps_proc.returncode == 0 and lstart:
            digest = hashlib.sha256(lstart.encode("utf-8")).digest()[:8]
            return True, int.from_bytes(digest, "big")
    except (OSError, subprocess.TimeoutExpired):
        pass
    return True, None


def _read_posix_children_by_ppid() -> tuple[dict[int, list[int]], bool]:
    """Return ``(ppid_to_children, used_proc)`` from ``/proc`` or ``ps -eo pid=,ppid=``."""
    children: dict[int, set[int]] = {}
    proc_dir = Path("/proc")
    if proc_dir.is_dir():
        try:
            entries = list(proc_dir.iterdir())
        except OSError:
            entries = []
        for entry in entries:
            if not entry.name.isdigit():
                continue
            cpid = int(entry.name)
            try:
                raw_stat = (entry / "stat").read_text(encoding="utf-8", errors="replace")
                rparen = raw_stat.rfind(")")
                if rparen != -1:
                    fields = raw_stat[rparen + 1 :].split()
                    if fields and fields[0] not in {"Z", "X", "x"} and len(fields) >= 2:
                        ppid = int(fields[1])
                        if ppid > 0 and cpid != ppid:
                            children.setdefault(ppid, set()).add(cpid)
            except (OSError, ValueError):
                pass
            task_dir = entry / "task"
            if task_dir.is_dir():
                try:
                    task_entries = list(task_dir.iterdir())
                except OSError:
                    task_entries = []
                for tid_dir in task_entries:
                    children_file = tid_dir / "children"
                    if children_file.is_file():
                        try:
                            for tok in children_file.read_text(
                                encoding="utf-8", errors="replace"
                            ).split():
                                gc_pid = int(tok)
                                if gc_pid > 0 and gc_pid != cpid:
                                    children.setdefault(cpid, set()).add(gc_pid)
                        except (OSError, ValueError):
                            pass
        return {k: sorted(v) for k, v in children.items()}, True

    try:
        ps_proc = subprocess.run(
            ["ps", "-eo", "pid=,ppid="],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        if ps_proc.returncode == 0 and ps_proc.stdout.strip():
            for line in ps_proc.stdout.splitlines():
                parts = line.split()
                if len(parts) >= 2:
                    try:
                        cpid = int(parts[0])
                        ppid = int(parts[1])
                    except ValueError:
                        continue
                    if cpid > 0 and ppid > 0 and cpid != ppid:
                        children.setdefault(ppid, set()).add(cpid)
            return {k: sorted(v) for k, v in children.items()}, False
    except (OSError, subprocess.TimeoutExpired):
        pass
    return {}, False


def _pgrep_children(parent_pid: int) -> list[int]:
    try:
        pg_proc = subprocess.run(
            ["pgrep", "-P", str(int(parent_pid))],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        if pg_proc.returncode == 0 and pg_proc.stdout.strip():
            out: list[int] = []
            for tok in pg_proc.stdout.split():
                try:
                    cpid = int(tok)
                except ValueError:
                    continue
                if cpid > 0 and cpid != parent_pid:
                    out.append(cpid)
            return sorted(set(out))
    except (OSError, subprocess.TimeoutExpired):
        pass
    return []


def _discover_posix_descendants(root_pid: int) -> tuple[list[tuple[int, int]], bool]:
    """Recursively discover verified ``(pid, create_time)`` descendants before killing root."""
    children_map, used_proc = _read_posix_children_by_ppid()
    use_pgrep = (not used_proc) and (not children_map)
    seen: set[int] = {int(root_pid)}
    queue: deque[int] = deque([int(root_pid)])
    descendants: list[tuple[int, int]] = []

    while queue:
        cur = queue.popleft()
        direct_children = _pgrep_children(cur) if use_pgrep else children_map.get(cur, [])
        for cpid in direct_children:
            if cpid <= 0 or cpid in seen:
                continue
            seen.add(cpid)
            c_alive, c_ct = get_process_identity(cpid)
            if not c_alive:
                continue
            if c_ct is None:
                return [], False
            descendants.append((cpid, c_ct))
            queue.append(cpid)
    return descendants, True


def _kill_verified_posix_pid(target_pid: int, expected_ct: int | None) -> bool:
    """Kill POSIX ``target_pid`` (group then fallback PID) only while identity still matches."""
    if expected_ct is None:
        return False
    try:
        os.killpg(int(target_pid), signal.SIGKILL)
        return True
    except OSError:
        alive2, actual_ct2 = get_process_identity(target_pid)
        if not alive2:
            return True
        if actual_ct2 is None:
            return False
        if actual_ct2 != expected_ct:
            return True
        try:
            os.kill(int(target_pid), signal.SIGKILL)
        except ProcessLookupError:
            return True
        except OSError:
            return True
        return True


def terminate_matching_process_tree(pid: int, expected_create_time: int | None) -> bool:
    """Terminate ``pid`` tree only if creation identity matches; confirm death within 3s."""
    alive, actual_ct = get_process_identity(pid)
    if not alive:
        return True
    if (
        expected_create_time is not None
        and actual_ct is not None
        and actual_ct != expected_create_time
    ):
        return True
    if expected_create_time is None or actual_ct is None:
        return False

    targets: list[tuple[int, int]] = [(int(pid), int(expected_create_time))]
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(int(pid))],
                capture_output=True,
                check=False,
                timeout=10,
            )
        else:
            descendants, desc_ok = _discover_posix_descendants(int(pid))
            if not desc_ok:
                return False
            targets.extend(descendants)

            alive_now, cur_ct = get_process_identity(pid)
            if alive_now:
                if cur_ct is None:
                    return False
                if cur_ct == expected_create_time:
                    if not _kill_verified_posix_pid(int(pid), int(expected_create_time)):
                        return False

            for desc_pid, desc_ct in descendants:
                d_alive, d_cur_ct = get_process_identity(desc_pid)
                if not d_alive:
                    continue
                if d_cur_ct is None:
                    return False
                if d_cur_ct != desc_ct:
                    continue
                if not _kill_verified_posix_pid(desc_pid, desc_ct):
                    return False
    except (OSError, subprocess.TimeoutExpired):
        pass

    deadline = time.monotonic() + 3.0
    while True:
        all_dead = True
        for target_pid, target_ct in targets:
            still_alive, cur_ct = get_process_identity(target_pid)
            if still_alive and (cur_ct is None or cur_ct == target_ct):
                all_dead = False
                break
        if all_dead:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)

