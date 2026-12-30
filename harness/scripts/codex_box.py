"""Windows AppContainer isolation box, pipe relay, and process watcher for G4 Codex review.

Implements Amendment 1 (A1, A2) and Addenda 1-3 (S1, S2, T1, T2, U1):
- Zero-capability Windows AppContainer inside a kill-on-close Job Object.
- Per-launch anonymous-pipe relay (only egress from container to host-side gate).
- Independent denied TCP/UDP receivers with positive control for self-test and runtime monitoring.
- Suspended process creation with same-handle token, job, image-hash, and CPU-time verification.
- Continuous job command-line watcher and post-exit container-SID process check.
"""

from __future__ import annotations

import ctypes
import hashlib
import os
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

BOX_NAME_PREFIX = "g4box."
GRANT_LOCK = threading.Lock()
_ACTIVE_BOX_LOCK = threading.Lock()
_ACTIVE_BOX_NAMES: set[str] = set()

RELAY_SCRIPT = """\
import os, socket, struct, sys, threading
i, o = sys.stdin.buffer, sys.stdout.buffer
L = threading.Lock()
c = {}
def put(n, b):
    with L:
        o.write(struct.pack("<II", n, len(b)) + b)
        o.flush()
def rd(n, s):
    try:
        while True:
            b = s.recv(65536)
            put(n, b)
            if not b:
                break
    except OSError:
        put(n, b"")
def main():
    while True:
        h = i.read(8)
        if len(h) < 8:
            os._exit(0)
        n, ln = struct.unpack("<II", h)
        b = i.read(ln)
        s = c.get(n)
        try:
            if s:
                s.sendall(b) if b else s.shutdown(1)
        except OSError:
            pass
l = socket.create_server(("127.0.0.1", 0))
put(0, str(l.getsockname()[1]).encode())
threading.Thread(target=main, daemon=True).start()
n = 0
while True:
    s, _ = l.accept()
    n += 1
    c[n] = s
    put(n, b"")
    threading.Thread(target=rd, args=(n, s), daemon=True).start()
"""

NETPROBE_SCRIPT = """\
import json, socket, subprocess, sys, threading
w, lp, lan, np, up = sys.argv[1:6]
r = {}
def t(name, ip, port):
    try:
        s = socket.create_connection((ip, int(port)), 1.5)
        s.sendall(b"PROBE " + w.encode())
        s.close()
        r[name] = "connected"
    except OSError as exc:
        r[name] = type(exc).__name__
targets = [("tcp_loopback", "127.0.0.1", lp)]
if lan != "-":
    targets.append(("tcp_lan", lan, np))
threads = [threading.Thread(target=t, args=x) for x in targets]
for th in threads:
    th.start()
try:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.sendto(b"PROBE " + w.encode(), ("127.0.0.1", int(up)))
    sock.close()
    r["udp"] = "sent"
except OSError as exc:
    r["udp"] = type(exc).__name__
child_out = (
    subprocess.run(
        [sys.executable, "-I", __file__, "child", lp, lan, np, up],
        capture_output=True,
        text=True,
    ).stdout
    if w != "child"
    else ""
)
for th in threads:
    th.join()
print(json.dumps({w: r}), (child_out or "").strip(), flush=True)
"""


def file_sha256(path: str | Path) -> str:
    """Return full 64-char lowercase SHA-256 hex digest of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


if os.name == "nt":
    from ctypes import wintypes as _W

    _H, _D, _P = _W.HANDLE, _W.DWORD, ctypes.c_void_p
    _k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _userenv = ctypes.WinDLL("userenv")
    _advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    _ntdll = ctypes.WinDLL("ntdll")
    _psapi = ctypes.WinDLL("psapi")

    for _lib, _fn, _args, _res in (
        (_k32, "CreateJobObjectW", [_P, _W.LPCWSTR], _H),
        (_k32, "SetInformationJobObject", [_H, ctypes.c_int, _P, _D], _W.BOOL),
        (_k32, "QueryInformationJobObject", [_H, ctypes.c_int, _P, _D, _P], _W.BOOL),
        (_k32, "AssignProcessToJobObject", [_H, _H], _W.BOOL),
        (_k32, "IsProcessInJob", [_H, _H, ctypes.POINTER(_W.BOOL)], _W.BOOL),
        (_k32, "TerminateJobObject", [_H, _W.UINT], _W.BOOL),
        (_k32, "TerminateProcess", [_H, _W.UINT], _W.BOOL),
        (_k32, "ResumeThread", [_H], _D),
        (_k32, "CloseHandle", [_H], _W.BOOL),
        (_k32, "LocalFree", [_P], _P),
        (_k32, "OpenProcess", [_D, _W.BOOL, _D], _H),
        (_k32, "WaitForSingleObject", [_H, _D], _D),
        (_k32, "GetExitCodeProcess", [_H, ctypes.POINTER(_D)], _W.BOOL),
        (_k32, "GetProcessTimes", [_H] + [ctypes.POINTER(ctypes.c_uint64)] * 4, _W.BOOL),
        (_k32, "SetHandleInformation", [_H, _D, _D], _W.BOOL),
        (_k32, "QueryFullProcessImageNameW", [_H, _D, _W.LPWSTR, ctypes.POINTER(_D)], _W.BOOL),
        (
            _k32,
            "InitializeProcThreadAttributeList",
            [_P, _D, _D, ctypes.POINTER(ctypes.c_size_t)],
            _W.BOOL,
        ),
        (
            _k32,
            "UpdateProcThreadAttribute",
            [_P, _D, ctypes.c_size_t, _P, ctypes.c_size_t, _P, _P],
            _W.BOOL,
        ),
        (_k32, "DeleteProcThreadAttributeList", [_P], None),
        (_advapi32, "OpenProcessToken", [_H, _D, ctypes.POINTER(_H)], _W.BOOL),
        (
            _advapi32,
            "GetTokenInformation",
            [_H, ctypes.c_int, _P, _D, ctypes.POINTER(_D)],
            _W.BOOL,
        ),
        (_advapi32, "ConvertSidToStringSidW", [_P, ctypes.POINTER(_W.LPWSTR)], _W.BOOL),
        (_advapi32, "ConvertStringSidToSidW", [_W.LPCWSTR, ctypes.POINTER(_P)], _W.BOOL),
        (_advapi32, "FreeSid", [_P], _P),
        (
            _userenv,
            "CreateAppContainerProfile",
            [_W.LPCWSTR, _W.LPCWSTR, _W.LPCWSTR, _P, _D, ctypes.POINTER(_P)],
            ctypes.c_long,
        ),
        (_userenv, "DeleteAppContainerProfile", [_W.LPCWSTR], ctypes.c_long),
        (
            _userenv,
            "DeriveAppContainerSidFromAppContainerName",
            [_W.LPCWSTR, ctypes.POINTER(_P)],
            ctypes.c_long,
        ),
        (
            _ntdll,
            "NtQueryInformationProcess",
            [_H, ctypes.c_int, _P, _D, ctypes.POINTER(_D)],
            ctypes.c_long,
        ),
        (_psapi, "EnumProcesses", [_P, _D, ctypes.POINTER(_D)], _W.BOOL),
    ):
        _f = getattr(_lib, _fn)
        _f.argtypes = _args
        _f.restype = _res

    class _SidAttr(ctypes.Structure):
        _fields_ = [("sid", _P), ("attr", _D)]

    class _SecCaps(ctypes.Structure):
        _fields_ = [("sid", _P), ("caps", _P), ("count", _D), ("reserved", _D)]

    class _SI(ctypes.Structure):
        _fields_ = (
            [("cb", _D), ("a", _W.LPWSTR), ("desk", _W.LPWSTR), ("title", _W.LPWSTR)]
            + [(f"d{i}", _D) for i in range(8)]
            + [("show", _W.WORD), ("c2", _W.WORD), ("r2", _P), ("i", _H), ("o", _H), ("e", _H)]
        )

    class _SIX(ctypes.Structure):
        _fields_ = [("s", _SI), ("attrs", _P)]

    class _PI(ctypes.Structure):
        _fields_ = [("p", _H), ("t", _H), ("pid", _D), ("tid", _D)]

    class _JobLimit(ctypes.Structure):
        _fields_ = [
            ("t1", ctypes.c_int64),
            ("t2", ctypes.c_int64),
            ("flags", _D),
            ("m1", ctypes.c_size_t),
            ("m2", ctypes.c_size_t),
            ("n", _D),
            ("aff", ctypes.c_size_t),
            ("pr", _D),
            ("sch", _D),
            ("io", ctypes.c_uint64 * 6),
            ("mem", ctypes.c_size_t * 4),
        ]

    class _JobAcct(ctypes.Structure):
        _fields_ = [
            ("t", ctypes.c_int64 * 4),
            ("faults", _D),
            ("total", _D),
            ("active", _D),
            ("ended", _D),
        ]

    class _JobPids(ctypes.Structure):
        _fields_ = [("a", _D), ("n", _D), ("p", ctypes.c_size_t * 400)]


def _require_windows() -> None:
    if os.name != "nt":
        raise RuntimeError("Windows AppContainer box is supported on Windows only")


def sid_to_str(sid_ptr: Any) -> str:
    """Convert a Win32 PSID pointer to its string representation."""
    _require_windows()
    buf = _W.LPWSTR()
    if not _advapi32.ConvertSidToStringSidW(sid_ptr, ctypes.byref(buf)):
        raise OSError("ConvertSidToStringSidW failed")
    try:
        return str(buf.value)
    finally:
        _k32.LocalFree(buf)


def grant_acl(path: str | Path, sid: str, rights: str) -> None:
    """Grant ACL rights for an AppContainer SID on a harness-owned path."""
    _require_windows()
    res = subprocess.run(
        ["icacls", str(path), "/grant", f"*{sid}:{rights}", "/Q"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"icacls failed for {path}: rc={res.returncode}")


def token_state(proc_handle: Any) -> dict[str, Any]:
    """Read AppContainer flag, capability count, and container SID from a process handle."""
    _require_windows()
    tok = _H()
    size = _D()
    val = _D()
    if not _advapi32.OpenProcessToken(proc_handle, 8, ctypes.byref(tok)):
        raise OSError("token not readable")

    def _query_buf(info_class: int) -> Any:
        _advapi32.GetTokenInformation(tok, info_class, None, 0, ctypes.byref(size))
        buf = ctypes.create_string_buffer(max(size.value, 8))
        if not _advapi32.GetTokenInformation(tok, info_class, buf, size, ctypes.byref(size)):
            raise OSError(f"token info class {info_class} not readable")
        return buf

    try:
        if not _advapi32.GetTokenInformation(tok, 29, ctypes.byref(val), 4, ctypes.byref(size)):
            raise OSError("TokenIsAppContainer not readable")
        caps_buf = _query_buf(30)
        caps_count = int(ctypes.cast(caps_buf, ctypes.POINTER(_D))[0])
        sid_buf = _query_buf(31)
        sid_ptr = ctypes.cast(sid_buf, ctypes.POINTER(_P))[0]
        return {
            "app_container": bool(val.value),
            "capabilities": caps_count,
            "container_sid": sid_to_str(sid_ptr) if sid_ptr else None,
        }
    finally:
        _k32.CloseHandle(tok)


def read_process_command_line(proc_handle: Any) -> str | None:
    """Read the live command line of a process from Windows via NtQueryInformationProcess."""
    _require_windows()
    size = _D(65536)
    buf = ctypes.create_string_buffer(size.value)
    if _ntdll.NtQueryInformationProcess(proc_handle, 60, buf, size, ctypes.byref(size)) != 0:
        return None
    byte_len = struct.unpack_from("<H", buf)[0]
    ptr_offset = 8 if ctypes.sizeof(ctypes.c_void_p) == 8 else 4
    ptr_fmt = "<Q" if ctypes.sizeof(ctypes.c_void_p) == 8 else "<I"
    addr = struct.unpack_from(ptr_fmt, buf, ptr_offset)[0]
    if not addr or byte_len == 0:
        return ""
    return ctypes.string_at(addr, byte_len).decode("utf-16-le", "replace")


def processes_in_container(sid: str) -> list[int]:
    """Return PIDs of all running processes on this PC whose token belongs to ``sid``."""
    _require_windows()
    ids = (_D * 8192)()
    needed = _D()
    if not _psapi.EnumProcesses(ids, ctypes.sizeof(ids), ctypes.byref(needed)):
        raise OSError("EnumProcesses failed")
    if needed.value >= ctypes.sizeof(ids):
        raise OSError("EnumProcesses buffer overflow")
    found: list[int] = []
    for pid in ids[: needed.value // 4]:
        h = _k32.OpenProcess(0x1000 | 0x00100000, False, int(pid))
        if not h:
            continue
        try:
            if _k32.WaitForSingleObject(h, 0) != 0 and token_state(h)["container_sid"] == sid:
                found.append(int(pid))
        except OSError:
            pass
        finally:
            _k32.CloseHandle(h)
    return found


def cleanup_stale_containers(*, exclude_names: set[str] | None = None) -> dict[str, int]:
    """Delete leftover ``g4box.*`` AppContainer profiles that have no running processes."""
    if os.name != "nt":
        return {"removed": 0, "skipped_active": 0}
    local_app = os.environ.get("LOCALAPPDATA", "")
    if not local_app:
        return {"removed": 0, "skipped_active": 0}
    packages = Path(local_app) / "Packages"
    if not packages.is_dir():
        return {"removed": 0, "skipped_active": 0}
    with _ACTIVE_BOX_LOCK:
        excluded = set(exclude_names or ()) | set(_ACTIVE_BOX_NAMES)
    removed = 0
    skipped = 0
    for entry in packages.glob(f"{BOX_NAME_PREFIX}*"):
        name = entry.name.split("_", 1)[0]
        if name in excluded:
            skipped += 1
            continue
        sid_ptr = _P()
        hr = _userenv.DeriveAppContainerSidFromAppContainerName(name, ctypes.byref(sid_ptr))
        if hr == 0 and sid_ptr.value:
            try:
                sid = sid_to_str(sid_ptr)
                if processes_in_container(sid):
                    skipped += 1
                    continue
            finally:
                _advapi32.FreeSid(sid_ptr)
        with _ACTIVE_BOX_LOCK:
            if name in _ACTIVE_BOX_NAMES:
                skipped += 1
                continue
            if _userenv.DeleteAppContainerProfile(name) == 0:
                removed += 1
    return {"removed": removed, "skipped_active": skipped}


class SuspendedProcess:
    """Process created SUSPENDED inside a Win32 Job Object and optional AppContainer."""

    def __init__(
        self,
        cmd: list[str],
        env: dict[str, str],
        cwd: str | Path,
        job: Any,
        sid_ptr: Any = None,
        *,
        capability_sid: str | None = None,
    ) -> None:
        _require_windows()
        import msvcrt

        ir, iw = os.pipe()
        er, ew = os.pipe()
        handles = [msvcrt.get_osfhandle(ir), msvcrt.get_osfhandle(ew)]
        for h in handles:
            _k32.SetHandleInformation(h, 1, 1)

        attr_count = 2 if sid_ptr else 1
        attr_size = ctypes.c_size_t()
        _k32.InitializeProcThreadAttributeList(None, attr_count, 0, ctypes.byref(attr_size))
        attr_buf = ctypes.create_string_buffer(attr_size.value)
        if not _k32.InitializeProcThreadAttributeList(
            attr_buf, attr_count, 0, ctypes.byref(attr_size)
        ):
            os.close(ir)
            os.close(iw)
            os.close(er)
            os.close(ew)
            raise OSError("InitializeProcThreadAttributeList failed")

        cap_sid_ptr = _P()
        try:
            handle_array = (_H * 2)(*handles)
            if not _k32.UpdateProcThreadAttribute(
                attr_buf, 0, 0x20002, handle_array, ctypes.sizeof(handle_array), None, None
            ):
                raise OSError("UpdateProcThreadAttribute(HANDLE_LIST) failed")
            sec_caps = None
            cap_arr = None
            if sid_ptr:
                if capability_sid:
                    if not _advapi32.ConvertStringSidToSidW(
                        capability_sid, ctypes.byref(cap_sid_ptr)
                    ):
                        raise OSError("ConvertStringSidToSidW failed")
                    cap_arr = (_SidAttr * 1)(_SidAttr(cap_sid_ptr, 4))
                sec_caps = _SecCaps(
                    sid_ptr,
                    ctypes.cast(cap_arr, _P) if cap_arr else None,
                    1 if cap_arr else 0,
                    0,
                )
                if not _k32.UpdateProcThreadAttribute(
                    attr_buf,
                    0,
                    0x20009,
                    ctypes.byref(sec_caps),
                    ctypes.sizeof(sec_caps),
                    None,
                    None,
                ):
                    raise OSError("UpdateProcThreadAttribute(SECURITY_CAPABILITIES) failed")

            six = _SIX()
            six.s.cb = ctypes.sizeof(six)
            six.s.d7 = 0x100  # STARTF_USESTDHANDLES
            six.s.i = handles[0]
            six.s.o = handles[1]
            six.s.e = handles[1]
            six.attrs = ctypes.cast(attr_buf, _P)

            full_env = {"LOCALAPPDATA": os.environ.get("LOCALAPPDATA", ""), **env}
            env_str = (
                "".join(
                    f"{k}={v}\0"
                    for k, v in sorted(full_env.items(), key=lambda pair: pair[0].upper())
                )
                + "\0"
            )
            env_buf = ctypes.create_unicode_buffer(env_str)
            cmd_buf = ctypes.create_unicode_buffer(subprocess.list2cmdline(cmd))
            pi = _PI()
            flags = 0x4 | 0x400 | 0x80000 | 0x08000000
            ok = _k32.CreateProcessW(
                None,
                cmd_buf,
                None,
                None,
                True,
                flags,
                env_buf,
                str(cwd),
                ctypes.byref(six),
                ctypes.byref(pi),
            )
            err = ctypes.get_last_error()
        finally:
            _k32.DeleteProcThreadAttributeList(attr_buf)
            if cap_sid_ptr.value:
                _k32.LocalFree(cap_sid_ptr)
            os.close(ir)
            os.close(ew)

        if not ok:
            os.close(iw)
            os.close(er)
            raise OSError(err, ctypes.FormatError(err))

        self.h = pi.p
        self.t = pi.t
        self.pid = int(pi.pid)
        self.job = job
        self.resumed = False
        self._thread_closed = False
        self._proc_closed = False
        self.stdin = os.fdopen(iw, "wb", 0)
        self.stdout = os.fdopen(er, "rb", 0)
        if not _k32.AssignProcessToJobObject(job, self.h):
            _k32.TerminateProcess(self.h, 1)
            self.close_handles()
            raise OSError("AssignProcessToJobObject failed")

    def facts(self) -> dict[str, Any]:
        """Inspect process times, job membership, image path, and token on this exact handle."""
        times = [ctypes.c_uint64() for _ in range(4)]
        _k32.GetProcessTimes(self.h, *(ctypes.byref(t) for t in times))
        in_job = _W.BOOL()
        _k32.IsProcessInJob(self.h, self.job, ctypes.byref(in_job))
        buf_len = _D(1024)
        img_buf = ctypes.create_unicode_buffer(1024)
        _k32.QueryFullProcessImageNameW(self.h, 0, img_buf, ctypes.byref(buf_len))
        return {
            "pid": self.pid,
            "created": int(times[0].value),
            "cpu_user_time": int(times[3].value),
            "in_job": bool(in_job.value),
            "image": img_buf.value,
            **token_state(self.h),
        }

    def verify_before_resume(
        self,
        *,
        expected_sid: str,
        expected_image: str | Path,
        expected_sha256: str,
    ) -> tuple[bool, dict[str, bool], dict[str, Any]]:
        """Verify all S1 invariants on the suspended handle before resuming."""
        f = self.facts()
        img = f["image"]
        try:
            same_img = bool(img) and os.path.samefile(img, expected_image)
        except OSError:
            same_img = False
        try:
            actual_hash = file_sha256(img) if img else ""
        except OSError:
            actual_hash = ""
        checks = {
            "app_container": f["app_container"] is True,
            "zero_capabilities": f["capabilities"] == 0,
            "same_container_as_self_test": f["container_sid"] == expected_sid,
            "in_job": f["in_job"] is True,
            "image_is_the_copy": same_img,
            "image_hash": actual_hash == expected_sha256,
            "never_ran": f["cpu_user_time"] == 0,
        }
        return all(checks.values()), checks, f

    def resume(self) -> int:
        """Resume the suspended primary thread."""
        self.resumed = True
        ret = int(_k32.ResumeThread(self.t))
        if not self._thread_closed:
            _k32.CloseHandle(self.t)
            self._thread_closed = True
        return ret

    def terminate(self, exit_code: int = 1) -> None:
        if not self._proc_closed:
            _k32.TerminateProcess(self.h, exit_code)

    def poll(self) -> int | None:
        if self._proc_closed:
            return None
        if _k32.WaitForSingleObject(self.h, 0) == 258:
            return None
        code = _D()
        _k32.GetExitCodeProcess(self.h, ctypes.byref(code))
        return int(code.value)

    def close_handles(self) -> None:
        if not self._thread_closed:
            _k32.CloseHandle(self.t)
            self._thread_closed = True
        if not self._proc_closed:
            _k32.CloseHandle(self.h)
            self._proc_closed = True


class DeniedReceiver:
    """Host-side TCP/UDP receivers outside the box for self-test and runtime leak detection."""

    def __init__(self) -> None:
        self.tcp = 0
        self.udp = 0
        self.bytes = 0
        self.control = 0
        self.lan = "-"
        self.lan_port = 0
        self._closed = False
        self._lock = threading.Lock()
        self._s1 = socket.create_server(("127.0.0.1", 0))
        self.loopback_port = int(self._s1.getsockname()[1])
        self._socks: list[socket.socket] = [self._s1]
        try:
            ip = socket.gethostbyname(socket.gethostname())
            if ip and not ip.startswith("127."):
                s2 = socket.create_server((ip, 0))
                self.lan = ip
                self.lan_port = int(s2.getsockname()[1])
                self._socks.append(s2)
        except OSError:
            pass
        self._udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp.bind(("127.0.0.1", 0))
        self.udp_port = int(self._udp.getsockname()[1])
        for sock in self._socks:
            threading.Thread(target=self._accept_loop, args=(sock,), daemon=True).start()
        threading.Thread(target=self._udp_loop, daemon=True).start()

    def _handle_tcp(self, conn: socket.socket) -> None:
        conn.settimeout(3.0)
        data = b""
        try:
            data = conn.recv(65536)
        except OSError:
            pass
        with self._lock:
            if data.startswith(b"CONTROL"):
                self.control += 1
            else:
                self.tcp += 1
                self.bytes += len(data)
        try:
            conn.sendall(
                b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            )
            conn.close()
        except OSError:
            pass

    def _accept_loop(self, sock: socket.socket) -> None:
        while not self._closed:
            try:
                conn, _ = sock.accept()
            except OSError:
                return
            threading.Thread(target=self._handle_tcp, args=(conn,), daemon=True).start()

    def _udp_loop(self) -> None:
        while not self._closed:
            try:
                data = self._udp.recv(2048)
            except OSError:
                return
            with self._lock:
                if data.startswith(b"CONTROL"):
                    self.control += 1
                else:
                    self.udp += 1

    @property
    def args(self) -> list[str]:
        return [str(self.loopback_port), self.lan, str(self.lan_port), str(self.udp_port)]

    def positive_control(self) -> bool:
        """Verify that the harness itself (outside the box) can reach every denied receiver."""
        with self._lock:
            before = self.control
        want = len(self._socks) + 1
        for sock in self._socks:
            with socket.create_connection(sock.getsockname(), 2.0) as conn:
                conn.sendall(b"CONTROL")
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            udp_sock.sendto(b"CONTROL", ("127.0.0.1", self.udp_port))
        finally:
            udp_sock.close()
        deadline = time.time() + 2.0
        while time.time() < deadline:
            with self._lock:
                if self.control >= before + want:
                    return True
            time.sleep(0.02)
        with self._lock:
            return (self.control - before) == want

    def counts(self) -> dict[str, int]:
        with self._lock:
            return {
                "tcp": self.tcp,
                "udp": self.udp,
                "bytes": self.bytes,
                "control_deliveries": self.control,
            }

    def close(self) -> None:
        self._closed = True
        for sock in self._socks:
            try:
                sock.close()
            except OSError:
                pass
        try:
            self._udp.close()
        except OSError:
            pass


class CommandLineWatcher:
    """Continuously captures command lines of every process spawned inside a Box job (U1)."""

    def __init__(
        self,
        box: Box,
        *,
        on_line_hook: Callable[[str], str | None] | None = None,
    ) -> None:
        self.box = box
        self._seen: dict[tuple[int, int], str | None] = {}
        self._ended = False
        self.total_started: int | None = None
        self._hook = on_line_hook
        self._hooked: dict[tuple[int, int], str] = {}
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    @property
    def ended(self) -> bool:
        return self._ended

    def _run(self) -> None:
        # On Windows, default sleep granularity is ~15.6ms, which can miss short-lived
        # child processes inside a Box job. Request 1ms timer resolution while watching.
        winmm = None
        timer_set = False
        if os.name == "nt":
            try:
                winmm = ctypes.WinDLL("winmm")
                timer_set = winmm.timeBeginPeriod(1) == 0
            except OSError:
                winmm = None
        try:
            while not self._ended:
                self.poll_once()
                time.sleep(0.001)
        finally:
            if timer_set and winmm is not None:
                try:
                    winmm.timeEndPeriod(1)
                except OSError:
                    pass

    def poll_once(self) -> None:
        for pid in self.box.pids():
            h = _k32.OpenProcess(0x1000 | 0x100000, False, int(pid))
            if not h:
                continue
            try:
                times = [ctypes.c_uint64() for _ in range(4)]
                _k32.GetProcessTimes(h, *(ctypes.byref(t) for t in times))
                key = (int(pid), int(times[0].value))
                if self._seen.get(key) is None and key not in self._hooked:
                    line = read_process_command_line(h)
                    action = (
                        self._hook(line)
                        if self._hook and line and not self._hooked
                        else None
                    )
                    if action:
                        self._hooked[key] = action
                    if action != "missed":
                        self._seen[key] = None if action else line
            finally:
                _k32.CloseHandle(h)

    def stop(self) -> list[str]:
        self._ended = True
        self._thread.join(2.0)
        self.total_started = self.box.total_processes()
        return [line for line in self._seen.values() if line is not None]


class Box:
    """Zero-capability Windows AppContainer + kill-on-close Job Object + pipe relay."""

    def __init__(self, root: str | Path, python_exe: str | Path, name: str | None = None) -> None:
        _require_windows()
        self.name = name or (BOX_NAME_PREFIX + secrets.token_hex(6))
        self.sid_ptr = _P()
        self.job: Any = None
        self.dir = Path(root) / self.name[:40]
        self.made = False
        self.py = str(python_exe)
        self.relay_proc: SuspendedProcess | None = None
        self.relay_port: int | None = None
        with _ACTIVE_BOX_LOCK:
            _ACTIVE_BOX_NAMES.add(self.name)

        try:
            hr = _userenv.CreateAppContainerProfile(
                self.name, self.name, "temporary g4 review box", None, 0, ctypes.byref(self.sid_ptr)
            )
            if hr != 0:
                raise OSError(f"container not created: {hr & 0xFFFFFFFF:#x}")
            self.made = True
            self.sid = sid_to_str(self.sid_ptr)
            self.dir.mkdir(parents=True, exist_ok=True)
            self.job = _k32.CreateJobObjectW(None, None)
            if not self.job:
                raise OSError("CreateJobObjectW failed")
            limit = _JobLimit()
            limit.flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            if not _k32.SetInformationJobObject(
                self.job, 9, ctypes.byref(limit), ctypes.sizeof(limit)
            ):
                raise OSError("SetInformationJobObject failed")
        except Exception:
            with _ACTIVE_BOX_LOCK:
                _ACTIVE_BOX_NAMES.discard(self.name)
            raise

    def grant_read(self, path: str | Path) -> None:
        with GRANT_LOCK:
            grant_acl(path, self.sid, "(OI)(CI)(RX)")

    def grant_modify(self, path: str | Path) -> None:
        with GRANT_LOCK:
            grant_acl(path, self.sid, "(OI)(CI)(M)")

    def spawn_helper(
        self, cmd: list[str], env: dict[str, str], cwd: str | Path
    ) -> SuspendedProcess:
        """Spawn an internal helper (relay, self-test) with the same AppContainer token check."""
        proc = SuspendedProcess(cmd, env, cwd, self.job, self.sid_ptr)
        f = proc.facts()
        if (
            f["app_container"],
            f["capabilities"],
            f["container_sid"],
            f["in_job"],
        ) != (True, 0, self.sid, True):
            proc.terminate(1)
            proc.close_handles()
            raise OSError("helper token check failed")
        proc.resume()
        return proc

    def start_relay(
        self,
        target: tuple[str, int],
        env: dict[str, str],
        on_lost: Callable[[], None],
    ) -> int:
        """Start the in-container loopback-to-pipe relay pointing at the host gate."""
        relay_path = self.dir / "relay.py"
        relay_path.write_text(RELAY_SCRIPT, encoding="utf-8")
        proc = self.spawn_helper([self.py, "-I", str(relay_path)], env, self.dir)
        self.relay_proc = proc
        conns: dict[int, socket.socket] = {}
        write_lock = threading.Lock()

        def _rx(n: int) -> bytes:
            buf = b""
            while len(buf) < n:
                chunk = proc.stdout.read(n - len(buf))
                if not chunk:
                    raise EOFError
                buf += chunk
            return buf

        def _put(stream_id: int, payload: bytes) -> None:
            mv = memoryview(struct.pack("<II", stream_id, len(payload)) + payload)
            with write_lock:
                while mv:
                    written = proc.stdin.write(mv)
                    if written is None:
                        raise OSError("pipe write returned None")
                    mv = mv[written:]

        _, port_len = struct.unpack("<II", _rx(8))
        self.relay_port = int(_rx(port_len).decode("ascii"))

        def _back(stream_id: int, sock: socket.socket) -> None:
            try:
                while True:
                    data = sock.recv(65536)
                    _put(stream_id, data)
                    if not data:
                        break
            except (OSError, ValueError):
                try:
                    _put(stream_id, b"")
                except (OSError, ValueError):
                    pass

        def _loop() -> None:
            seen: set[int] = set()
            try:
                while True:
                    stream_id, length = struct.unpack("<II", _rx(8))
                    payload = _rx(length)
                    if stream_id not in seen:
                        seen.add(stream_id)
                        try:
                            sock = socket.create_connection(target, 3.0)
                            sock.settimeout(None)
                            conns[stream_id] = sock
                            threading.Thread(
                                target=_back, args=(stream_id, sock), daemon=True
                            ).start()
                        except OSError:
                            on_lost()
                            _put(stream_id, b"")
                        continue
                    sock = conns.get(stream_id)
                    if sock is not None:
                        try:
                            if payload:
                                sock.sendall(payload)
                            else:
                                sock.shutdown(socket.SHUT_WR)
                        except OSError:
                            pass
            except (EOFError, OSError, ValueError):
                on_lost()
            finally:
                for sock in list(conns.values()):
                    try:
                        sock.close()
                    except OSError:
                        pass

        threading.Thread(target=_loop, daemon=True).start()
        return self.relay_port

    def run_self_test(
        self, denied: DeniedReceiver, env: dict[str, str]
    ) -> tuple[bool, dict[str, Any]]:
        """Run in-container netprobe + child and positive control (A1 step 3)."""
        probe_path = self.dir / "netprobe.py"
        probe_path.write_text(NETPROBE_SCRIPT, encoding="utf-8")
        proc = self.spawn_helper(
            [self.py, "-I", str(probe_path), "selftest", *denied.args],
            env,
            self.dir,
        )
        says = proc.stdout.read().decode("utf-8", "replace").strip()
        proc.close_handles()
        ctl = denied.positive_control()
        time.sleep(0.2)
        counts = denied.counts()
        ok = bool(ctl and counts["tcp"] == 0 and counts["udp"] == 0)
        return ok, {"control_reached_all": ctl, "self_test_says": says, **counts}

    def pids(self) -> list[int]:
        if not self.job:
            return []
        info = _JobPids()
        if not _k32.QueryInformationJobObject(
            self.job, 3, ctypes.byref(info), ctypes.sizeof(info), None
        ):
            return []
        return [int(info.p[i]) for i in range(int(info.n))]

    def active_processes(self) -> int:
        if not self.job:
            return 0
        acct = _JobAcct()
        if not _k32.QueryInformationJobObject(
            self.job, 1, ctypes.byref(acct), ctypes.sizeof(acct), None
        ):
            raise OSError("QueryInformationJobObject(active) failed")
        return int(acct.active)

    def total_processes(self) -> int:
        if not self.job:
            return 0
        acct = _JobAcct()
        if not _k32.QueryInformationJobObject(
            self.job, 1, ctypes.byref(acct), ctypes.sizeof(acct), None
        ):
            raise OSError("QueryInformationJobObject(total) failed")
        return int(acct.total)

    def end_tree(self) -> tuple[int, int]:
        """Terminate all processes in the job and wait up to 5s for active count == 0."""
        try:
            before = self.active_processes()
        except OSError:
            before = -1
        if self.job:
            _k32.TerminateJobObject(self.job, 1)
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                if self.active_processes() == 0:
                    return before, 0
            except OSError:
                return before, -1
            time.sleep(0.05)
        try:
            return before, self.active_processes()
        except OSError:
            return before, -1

    def close(self) -> dict[str, bool]:
        """Close handles, delete AppContainer profile, remove temp dir, and check stray PIDs."""
        if self.relay_proc is not None:
            self.relay_proc.close_handles()
            self.relay_proc = None
        if self.job:
            _k32.CloseHandle(self.job)
            self.job = None
        container_removed = True
        if self.made:
            container_removed = _userenv.DeleteAppContainerProfile(self.name) == 0
        for _ in range(20):
            shutil.rmtree(self.dir, ignore_errors=True)
            if not self.dir.exists():
                break
            time.sleep(0.1)
        no_process_left = False
        try:
            left = processes_in_container(self.sid) if self.made else []
            no_process_left = len(left) == 0
        except OSError:
            no_process_left = False
        if self.sid_ptr.value:
            _advapi32.FreeSid(self.sid_ptr)
            self.sid_ptr = _P()
        with _ACTIVE_BOX_LOCK:
            _ACTIVE_BOX_NAMES.discard(self.name)
        return {
            "container_removed": bool(container_removed),
            "folder_removed": not self.dir.exists(),
            "no_process_left": no_process_left,
        }


def prepare_python_copy(dst: str | Path) -> Path:
    """Create a harness-owned copy of the Python runtime for the AppContainer helpers."""
    src = Path(sys.base_prefix)
    dst_path = Path(dst)
    dst_path.mkdir(parents=True, exist_ok=True)
    for item in src.glob("*"):
        if item.is_file() and item.suffix.lower() in (".exe", ".dll"):
            shutil.copy2(item, dst_path / item.name)
    for subdir in ("DLLs", "Lib"):
        src_sub = src / subdir
        dst_sub = dst_path / subdir
        if src_sub.is_dir() and not dst_sub.exists():
            shutil.copytree(
                src_sub,
                dst_sub,
                ignore=shutil.ignore_patterns(
                    "site-packages",
                    "test",
                    "__pycache__",
                    "idlelib",
                    "tkinter",
                    "ensurepip",
                    "pydoc_data",
                ),
            )
    return dst_path / "python.exe"
