"""Fail-closed Tier-2 OS container sandbox for custom Python indicators (R01, R02, F08)."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import json
import math
import os
import shutil
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from app.config import Settings
from app.engine.instruments import InstrumentSpec
from app.engine.ohlcv import DEFAULT_MIN_BAR_TIMESTAMP, OHLCVBar
from app.security import redact_secrets

_SAFE_SANDBOX_ENV_KEYS = frozenset(
    {
        "PATH",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "TEMP",
        "TMP",
        "HOME",
        "USERPROFILE",
        "DOCKER_HOST",
        "DOCKER_CONFIG",
        "DOCKER_CERT_PATH",
        "DOCKER_TLS_VERIFY",
        "CONTAINER_HOST",
        "XDG_RUNTIME_DIR",
    }
)
_MAX_CODE_CHARS = 65536
_PROBE_TIMEOUT_SEC = 2.0
_RM_TIMEOUT_SEC = 3.0

CONTAINER_BOOTSTRAP_SCRIPT = """
import io
import json
import math
import sys

def _run():
    raw = sys.stdin.buffer.read().decode("utf-8")
    payload = json.loads(raw)
    code = payload["code"]
    bars = payload["bars"]
    params = payload.get("params")
    if params is None:
        params = {}
    ns = {"__name__": "__sandbox_indicator__"}
    real_stdout = sys.stdout
    buf = io.StringIO()
    sys.stdout = buf
    try:
        compiled = compile(code, "<custom_indicator>", "exec")
        exec(compiled, ns, ns)
        fn = ns.get("compute_indicator")
        if not callable(fn):
            raise RuntimeError("compute_indicator(bars, params=None) is missing or not callable")
        result = fn(bars, params)
    finally:
        sys.stdout = real_stdout
    if not isinstance(result, dict):
        raise TypeError("compute_indicator must return a dict with lines/markers/boxes")
    out = {
        "lines": list(result.get("lines", [])),
        "markers": list(result.get("markers", [])),
        "boxes": list(result.get("boxes", [])),
    }
    encoded = json.dumps(out, allow_nan=False, separators=(",", ":")).encode("utf-8")
    sys.stdout.buffer.write(encoded + b"\\n")
    sys.stdout.buffer.flush()

_run()
""".strip()


class AgentSandboxError(RuntimeError):
    """Base error raised by the fail-closed Tier-2 indicator sandbox."""


class SandboxDisabledError(AgentSandboxError):
    """Raised when AGENT_CUSTOM_CODE_ENABLED is False (R01 default)."""


class SandboxUnavailableError(AgentSandboxError):
    """Raised when no isolated container runtime (docker/podman) is available."""


class SandboxTimeoutError(AgentSandboxError):
    """Raised when sandbox execution exceeds the configured wall-clock timeout."""


class SandboxValidationError(AgentSandboxError):
    """Raised when custom code, inputs, or sandbox outputs violate schema/F08 bounds."""


class SandboxExecutionError(AgentSandboxError):
    """Raised when container execution fails or exceeds output byte caps."""


@dataclass(frozen=True)
class SandboxRuntimeStatus:
    """Resolved OS container runtime availability."""

    available: bool
    runtime: str | None
    executable: str | None
    detail: str


@dataclass(frozen=True)
class ContainerExecutionResult:
    """Raw output from a container execution invocation."""

    returncode: int
    stdout: bytes
    stderr: bytes


class ContainerExecutor(Protocol):
    """Protocol abstracting OS container probing and isolated container execution."""

    def probe(self, runtime_bin: str, *, env: Mapping[str, str], timeout_sec: float) -> bool:
        """Return True iff the container runtime daemon responds within timeout_sec."""

    def run(
        self,
        argv: Sequence[str],
        *,
        stdin_bytes: bytes,
        env: Mapping[str, str],
        timeout_sec: float,
        max_output_bytes: int,
        container_name: str,
        runtime_bin: str,
        cancel_event: threading.Event,
    ) -> ContainerExecutionResult:
        """Execute a container command synchronously with timeout and byte-cap enforcement."""


def build_sanitized_sandbox_env(source_env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a minimal OS/client-transport environment stripping all app/broker secrets."""
    env_map = os.environ if source_env is None else source_env
    sanitized: dict[str, str] = {}
    for key, value in env_map.items():
        if key.upper() in _SAFE_SANDBOX_ENV_KEYS and isinstance(value, str):
            sanitized[key] = value
    return sanitized


def validate_custom_code_static(code: str) -> None:
    """Validate Python syntax and compute_indicator(bars, params=None) signature (non-security)."""
    if not isinstance(code, str) or not code.strip():
        raise SandboxValidationError("Custom indicator code must be a non-empty string")
    if len(code) > _MAX_CODE_CHARS:
        raise SandboxValidationError(
            f"Custom indicator code exceeds {_MAX_CODE_CHARS} character limit"
        )
    try:
        tree = ast.parse(code, filename="<custom_indicator>")
    except SyntaxError as exc:
        raise SandboxValidationError(
            f"Syntax error in custom indicator code at line {exc.lineno}: {exc.msg}"
        ) from exc

    fn_node: ast.FunctionDef | None = None
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "compute_indicator":
            fn_node = node
            break

    if fn_node is None:
        raise SandboxValidationError(
            "Custom indicator code must define top-level "
            "`def compute_indicator(bars, params=None):`"
        )

    pos_count = len(fn_node.args.posonlyargs) + len(fn_node.args.args)
    required_pos = pos_count - len(fn_node.args.defaults)
    if required_pos > 2:
        raise SandboxValidationError(
            "compute_indicator must accept at most 2 required positional arguments "
            "(bars, params=None)"
        )
    if pos_count < 2 and fn_node.args.vararg is None:
        raise SandboxValidationError(
            "compute_indicator signature must accept (bars, params=None)"
        )
    if any(default is None for default in fn_node.args.kw_defaults):
        raise SandboxValidationError(
            "compute_indicator cannot require additional keyword-only arguments"
        )


def _terminate_popen_tree(proc: subprocess.Popen[bytes], env: Mapping[str, str]) -> None:
    pid = proc.pid
    if pid <= 0:
        return
    if os.name == "nt":
        taskkill_bin = shutil.which("taskkill") or "taskkill"
        run_fn = subprocess.run
        with contextlib.suppress(Exception):
            run_fn(
                [taskkill_bin, "/F", "/T", "/PID", str(pid)],
                env=dict(env),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=_RM_TIMEOUT_SEC,
                check=False,
            )
        with contextlib.suppress(Exception):
            proc.kill()
        return

    if hasattr(os, "killpg"):
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pid, signal.SIGKILL)
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        proc.kill()


def _force_remove_container(
    runtime_bin: str,
    container_name: str,
    env: Mapping[str, str],
) -> None:
    if not runtime_bin or not container_name:
        return
    run_fn = subprocess.run
    with contextlib.suppress(Exception):
        run_fn(
            [runtime_bin, "rm", "-f", container_name],
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=_RM_TIMEOUT_SEC,
            check=False,
        )


class SubprocessContainerExecutor:
    """Default OS container executor using subprocess.Popen in daemon threads."""

    def probe(self, runtime_bin: str, *, env: Mapping[str, str], timeout_sec: float) -> bool:
        """Probe `<runtime_bin> info` within timeout_sec."""
        run_fn = subprocess.run
        try:
            proc = run_fn(
                [runtime_bin, "info"],
                env=dict(env),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_sec,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        return proc.returncode == 0

    def run(
        self,
        argv: Sequence[str],
        *,
        stdin_bytes: bytes,
        env: Mapping[str, str],
        timeout_sec: float,
        max_output_bytes: int,
        container_name: str,
        runtime_bin: str,
        cancel_event: threading.Event,
    ) -> ContainerExecutionResult:
        """Spawn container subprocess, stream capped stdout/stderr, and enforce wall timeout."""
        clean_argv = [str(arg) for arg in argv]
        if any("\x00" in arg for arg in clean_argv):
            raise SandboxValidationError("Sandbox argv contains NUL byte")

        popen_kwargs: dict[str, Any] = {
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "env": dict(env),
            "shell": False,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        else:
            popen_kwargs["start_new_session"] = True

        popen_factory = subprocess.Popen
        try:
            proc = popen_factory(clean_argv, **popen_kwargs)
        except OSError as exc:
            raise SandboxUnavailableError(
                f"Failed to launch container runtime {runtime_bin!r}: {exc}"
            ) from exc

        stdout_chunks: list[bytes] = []
        stderr_chunks: list[bytes] = []
        byte_lock = threading.Lock()
        total_bytes = 0
        overflow_event = threading.Event()
        done_event = threading.Event()

        def _write_stdin() -> None:
            if proc.stdin is None:
                return
            try:
                proc.stdin.write(stdin_bytes)
                proc.stdin.flush()
            except OSError:
                pass
            finally:
                with contextlib.suppress(OSError):
                    proc.stdin.close()

        def _read_stream(stream: Any, sink: list[bytes]) -> None:
            nonlocal total_bytes
            if stream is None:
                return
            try:
                while True:
                    chunk = stream.read(8192)
                    if not chunk:
                        break
                    with byte_lock:
                        total_bytes += len(chunk)
                        if total_bytes > max_output_bytes:
                            overflow_event.set()
                            break
                        sink.append(chunk)
            except OSError:
                pass
            finally:
                with contextlib.suppress(OSError):
                    stream.close()

        def _wait_proc() -> None:
            with contextlib.suppress(Exception):
                proc.wait()
            done_event.set()

        stdin_thread = threading.Thread(target=_write_stdin, daemon=True)
        out_thread = threading.Thread(
            target=_read_stream,
            args=(proc.stdout, stdout_chunks),
            daemon=True,
        )
        err_thread = threading.Thread(
            target=_read_stream,
            args=(proc.stderr, stderr_chunks),
            daemon=True,
        )
        wait_thread = threading.Thread(target=_wait_proc, daemon=True)

        stdin_thread.start()
        out_thread.start()
        err_thread.start()
        wait_thread.start()

        deadline = time.monotonic() + timeout_sec
        timed_out = False
        cancelled = False
        overflowed = False

        while not done_event.is_set():
            if cancel_event.is_set():
                cancelled = True
                break
            if overflow_event.is_set():
                overflowed = True
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                timed_out = True
                break
            done_event.wait(timeout=min(0.05, remaining))

        if overflow_event.is_set():
            overflowed = True

        if cancelled or overflowed or timed_out:
            _terminate_popen_tree(proc, env)
            _force_remove_container(runtime_bin, container_name, env)
            done_event.wait(timeout=1.0)
            out_thread.join(timeout=0.5)
            err_thread.join(timeout=0.5)
            if cancelled:
                raise asyncio.CancelledError()
            if overflowed:
                raise SandboxExecutionError(
                    f"Sandbox output exceeded max_output_bytes ({max_output_bytes})"
                )
            raise SandboxTimeoutError(
                f"Sandbox execution exceeded wall-clock timeout ({timeout_sec}s)"
            )

        out_thread.join(timeout=1.0)
        err_thread.join(timeout=1.0)
        stdin_thread.join(timeout=0.5)
        if overflow_event.is_set():
            _force_remove_container(runtime_bin, container_name, env)
            raise SandboxExecutionError(
                f"Sandbox output exceeded max_output_bytes ({max_output_bytes})"
            )

        return ContainerExecutionResult(
            returncode=int(proc.returncode or 0),
            stdout=b"".join(stdout_chunks),
            stderr=b"".join(stderr_chunks),
        )


def _reject_non_finite_json(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant {token!r} is forbidden")


def _validate_finite_float(value: Any, field_name: str, *, positive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SandboxValidationError(f"{field_name} must be a finite number")
    try:
        fval = float(value)
    except OverflowError as exc:
        raise SandboxValidationError(f"{field_name} overflowed float range") from exc
    if not math.isfinite(fval):
        raise SandboxValidationError(f"{field_name} must be finite")
    if positive and fval <= 0.0:
        raise SandboxValidationError(f"{field_name} must be > 0")
    return fval


def _validate_timestamp(
    value: Any,
    field_name: str,
    *,
    max_allowed_time: int | None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise SandboxValidationError(f"{field_name} must be an integer Unix timestamp")
    if value < DEFAULT_MIN_BAR_TIMESTAMP:
        raise SandboxValidationError(
            f"{field_name} ({value}) is below minimum bar timestamp {DEFAULT_MIN_BAR_TIMESTAMP}"
        )
    if max_allowed_time is not None and value > max_allowed_time:
        raise SandboxValidationError(
            f"F08 causality violation: {field_name}={value} exceeds "
            f"max_allowed_time={max_allowed_time}"
        )
    return value


def validate_and_normalize_sandbox_output(
    raw_stdout: bytes,
    *,
    max_allowed_time: int | None,
) -> dict[str, Any]:
    """Validate and normalize Tier-2 sandbox JSON output with F08 causality and LWC point parity."""
    try:
        text = raw_stdout.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise SandboxValidationError(f"Sandbox stdout is not valid UTF-8: {exc}") from exc
    if not text:
        raise SandboxValidationError("Sandbox produced empty stdout")
    try:
        parsed = json.loads(text, parse_constant=_reject_non_finite_json)
    except ValueError as exc:
        raise SandboxValidationError(f"Sandbox stdout is not valid finite JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise SandboxValidationError("Sandbox output root must be a JSON object")

    unknown_keys = set(parsed.keys()) - {"lines", "markers", "boxes"}
    if unknown_keys:
        raise SandboxValidationError(
            f"Sandbox output contains unsupported keys: {sorted(unknown_keys)}"
        )

    raw_lines = parsed.get("lines", [])
    raw_markers = parsed.get("markers", [])
    raw_boxes = parsed.get("boxes", [])
    if not isinstance(raw_lines, list) or not isinstance(raw_markers, list) or not isinstance(
        raw_boxes, list
    ):
        raise SandboxValidationError("Sandbox lines, markers, and boxes must be arrays")

    clean_lines: list[dict[str, Any]] = []
    for idx, line in enumerate(raw_lines):
        if not isinstance(line, dict):
            raise SandboxValidationError(f"lines[{idx}] must be an object")
        pts = line.get("points", [])
        if not isinstance(pts, list):
            raise SandboxValidationError(f"lines[{idx}].points must be a list")
        clean_pts: list[dict[str, Any]] = []
        for pidx, pt in enumerate(pts):
            if not isinstance(pt, dict):
                raise SandboxValidationError(f"lines[{idx}].points[{pidx}] must be an object")
            pt_time = _validate_timestamp(
                pt.get("time"),
                f"lines[{idx}].points[{pidx}].time",
                max_allowed_time=max_allowed_time,
            )
            raw_val = pt.get("value")
            if raw_val is None:
                clean_pts.append({"time": pt_time, "value": None})
                continue

            pt_val = _validate_finite_float(
                raw_val,
                f"lines[{idx}].points[{pidx}].value",
            )
            clean_pt: dict[str, Any] = {"time": pt_time, "value": pt_val}
            if "color" in pt and pt.get("color") is not None:
                raw_color = pt.get("color")
                if not isinstance(raw_color, str):
                    raise SandboxValidationError(
                        f"lines[{idx}].points[{pidx}].color must be a string"
                    )
                cleaned_color = raw_color.strip()
                if not cleaned_color or len(cleaned_color) > 64:
                    raise SandboxValidationError(
                        f"lines[{idx}].points[{pidx}].color must be "
                        "1..64 non-whitespace characters"
                    )
                clean_pt["color"] = cleaned_color
            clean_pts.append(clean_pt)
        line_out: dict[str, Any] = {
            "id": str(line.get("id") or f"custom-line-{idx}"),
            "name": str(line.get("name") or f"Custom Line {idx + 1}"),
            "kind": str(line.get("kind") or "custom"),
            "pane": str(line.get("pane") or "main"),
            "color": str(line.get("color") or "#2962ff"),
            "points": clean_pts,
        }
        clean_lines.append(line_out)

    clean_markers: list[dict[str, Any]] = []
    for idx, marker in enumerate(raw_markers):
        if not isinstance(marker, dict):
            raise SandboxValidationError(f"markers[{idx}] must be an object")
        m_time = _validate_timestamp(
            marker.get("time"),
            f"markers[{idx}].time",
            max_allowed_time=max_allowed_time,
        )
        raw_det = marker.get("detected_at_time", m_time)
        det_time = _validate_timestamp(
            raw_det,
            f"markers[{idx}].detected_at_time",
            max_allowed_time=max_allowed_time,
        )
        marker_copy = dict(marker)
        marker_copy["time"] = m_time
        marker_copy["detected_at_time"] = det_time
        clean_markers.append(marker_copy)

    clean_boxes: list[dict[str, Any]] = []
    for idx, box in enumerate(raw_boxes):
        if not isinstance(box, dict):
            raise SandboxValidationError(f"boxes[{idx}] must be an object")
        s_time = _validate_timestamp(
            box.get("start_time"),
            f"boxes[{idx}].start_time",
            max_allowed_time=max_allowed_time,
        )
        e_time = _validate_timestamp(
            box.get("end_time"),
            f"boxes[{idx}].end_time",
            max_allowed_time=max_allowed_time,
        )
        raw_det = box.get("detected_at_time", e_time)
        det_time = _validate_timestamp(
            raw_det,
            f"boxes[{idx}].detected_at_time",
            max_allowed_time=max_allowed_time,
        )
        if "time" in box:
            _validate_timestamp(
                box["time"],
                f"boxes[{idx}].time",
                max_allowed_time=max_allowed_time,
            )
        top = _validate_finite_float(box.get("top"), f"boxes[{idx}].top", positive=True)
        bottom = _validate_finite_float(box.get("bottom"), f"boxes[{idx}].bottom", positive=True)
        box_copy = dict(box)
        box_copy["start_time"] = s_time
        box_copy["end_time"] = e_time
        box_copy["detected_at_time"] = det_time
        box_copy["top"] = top
        box_copy["bottom"] = bottom
        if "midpoint" in box_copy and box_copy["midpoint"] is not None:
            box_copy["midpoint"] = _validate_finite_float(
                box_copy["midpoint"],
                f"boxes[{idx}].midpoint",
                positive=True,
            )
        clean_boxes.append(box_copy)

    normalized = {"lines": clean_lines, "markers": clean_markers, "boxes": clean_boxes}
    try:
        json.dumps(normalized, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise SandboxValidationError(
            f"Sandbox output contains non-JSON-serializable values: {exc}"
        ) from exc
    return normalized


_validate_sandbox_output = validate_and_normalize_sandbox_output


class SandboxRunner:
    """Fail-closed Tier-2 ephemeral OS container runner with bounded concurrency."""

    def __init__(
        self,
        settings: Settings,
        *,
        container_executor: ContainerExecutor | None = None,
    ) -> None:
        self._settings = settings
        self._executor: ContainerExecutor = container_executor or SubprocessContainerExecutor()
        self._semaphore = asyncio.Semaphore(1)
        self._active_lock = threading.Lock()
        self._active_cancels: dict[str, tuple[threading.Event, str, str]] = {}
        self._active_threads: dict[str, threading.Thread] = {}
        self._stopped = False

    def _redact(self, text: str) -> str:
        secrets = (
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
            self._settings.telegram_bot_token,
            self._settings.telegram_chat_id,
        )
        return redact_secrets(text, secrets)

    def probe_runtime(self) -> SandboxRuntimeStatus:
        """Probe configured OS container runtime (docker/podman) without host fallback."""
        mode = self._settings.agent_sandbox_runtime
        if mode == "disabled":
            return SandboxRuntimeStatus(
                available=False,
                runtime=None,
                executable=None,
                detail="AGENT_SANDBOX_RUNTIME=disabled",
            )

        candidates = ("docker", "podman") if mode == "auto" else (mode,)
        sanitized_env = build_sanitized_sandbox_env()
        for candidate in candidates:
            exe = shutil.which(candidate)
            if not exe:
                continue
            if self._executor.probe(exe, env=sanitized_env, timeout_sec=_PROBE_TIMEOUT_SEC):
                return SandboxRuntimeStatus(
                    available=True,
                    runtime=candidate,
                    executable=exe,
                    detail=f"Container runtime '{candidate}' available",
                )

        return SandboxRuntimeStatus(
            available=False,
            runtime=None,
            executable=None,
            detail=f"No working container runtime found for mode={mode!r} (fail-closed)",
        )

    def build_container_argv(self, runtime_bin: str, container_name: str) -> list[str]:
        """Build hardened container invocation flags with zero host mounts and zero network."""
        mem_limit = self._settings.agent_sandbox_memory_limit
        return [
            runtime_bin,
            "run",
            "--rm",
            "-i",
            "--name",
            container_name,
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user",
            "65534:65534",
            f"--memory={mem_limit}",
            "--memory-swap",
            mem_limit,
            f"--cpus={self._settings.agent_sandbox_cpus}",
            f"--pids-limit={self._settings.agent_sandbox_pids_limit}",
            "--tmpfs",
            "/" + "tmp:rw,noexec,nosuid,size=16m",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "PYTHONUNBUFFERED=1",
            self._settings.agent_sandbox_image,
            "python3",
            "-I",
            "-S",
            "-c",
            CONTAINER_BOOTSTRAP_SCRIPT,
        ]

    async def run_custom_indicator(
        self,
        code: str,
        bars: Sequence[OHLCVBar],
        params: Mapping[str, Any] | None,
        instrument: InstrumentSpec,
        *,
        max_allowed_time: int | None = None,
    ) -> dict[str, Any]:
        """Run custom Python indicator inside an isolated ephemeral container (fail closed)."""
        if self._stopped:
            raise SandboxUnavailableError("SandboxRunner is stopped")
        if not self._settings.agent_custom_code_enabled:
            raise SandboxDisabledError(
                "Tier 2 custom Python execution is disabled (AGENT_CUSTOM_CODE_ENABLED=false)"
            )

        validate_custom_code_static(code)
        if len(bars) > self._settings.agent_sandbox_max_bars:
            raise SandboxValidationError(
                f"Bar count ({len(bars)}) exceeds agent_sandbox_max_bars "
                f"({self._settings.agent_sandbox_max_bars})"
            )

        serialized_bars = [
            {
                "time": int(b.time),
                "open": float(b.open),
                "high": float(b.high),
                "low": float(b.low),
                "close": float(b.close),
                "volume": float(b.volume),
                "is_closed": bool(b.is_closed),
            }
            for b in bars
        ]
        serialized_instrument = {
            "root_symbol": instrument.root_symbol,
            "name": instrument.name,
            "exchange": instrument.exchange,
            "tick_size": float(instrument.tick_size),
            "tick_value": float(instrument.tick_value),
            "currency": instrument.currency,
        }
        clean_params = dict(params or {})
        try:
            stdin_bytes = json.dumps(
                {
                    "code": code,
                    "bars": serialized_bars,
                    "params": clean_params,
                    "instrument": serialized_instrument,
                },
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise SandboxValidationError(
                f"Sandbox input payload must be finite JSON: {exc}"
            ) from exc

        async with self._semaphore:
            if self._stopped:
                raise SandboxUnavailableError("SandboxRunner is stopped")
            status_info = await asyncio.to_thread(self.probe_runtime)
            if not status_info.available or not status_info.executable:
                raise SandboxUnavailableError(
                    f"Tier 2 container sandbox unavailable ({status_info.detail}); failing closed"
                )

            runtime_bin = status_info.executable
            container_name = f"topstep-sbx-{uuid.uuid4().hex[:12]}"
            argv = self.build_container_argv(runtime_bin, container_name)
            sanitized_env = build_sanitized_sandbox_env()
            cancel_event = threading.Event()
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[ContainerExecutionResult] = loop.create_future()

            def _worker() -> None:
                try:
                    res = self._executor.run(
                        argv,
                        stdin_bytes=stdin_bytes,
                        env=sanitized_env,
                        timeout_sec=self._settings.agent_sandbox_timeout_sec,
                        max_output_bytes=self._settings.agent_sandbox_max_output_bytes,
                        container_name=container_name,
                        runtime_bin=runtime_bin,
                        cancel_event=cancel_event,
                    )
                except BaseException as exc:
                    if not loop.is_closed():
                        with contextlib.suppress(RuntimeError):
                            loop.call_soon_threadsafe(
                                lambda e=exc: fut.set_exception(e) if not fut.done() else None
                            )
                else:
                    if not loop.is_closed():
                        with contextlib.suppress(RuntimeError):
                            loop.call_soon_threadsafe(
                                lambda r=res: fut.set_result(r) if not fut.done() else None
                            )

            thread = threading.Thread(
                target=_worker,
                daemon=True,
                name=f"sandbox-{container_name}",
            )
            with self._active_lock:
                if self._stopped:
                    raise SandboxUnavailableError("SandboxRunner is stopped")
                self._active_cancels[container_name] = (
                    cancel_event,
                    runtime_bin,
                    container_name,
                )
                self._active_threads[container_name] = thread
                thread.start()

            try:
                exec_result = await fut
            except asyncio.CancelledError:
                cancel_event.set()
                await asyncio.to_thread(
                    _force_remove_container,
                    runtime_bin,
                    container_name,
                    sanitized_env,
                )
                await asyncio.to_thread(thread.join, 1.5)
                raise
            finally:
                with self._active_lock:
                    self._active_cancels.pop(container_name, None)
                    self._active_threads.pop(container_name, None)

        if exec_result.returncode != 0:
            err_msg = exec_result.stderr.decode("utf-8", errors="replace").strip()
            raise SandboxExecutionError(
                self._redact(
                    f"Sandbox container exited with code {exec_result.returncode}: "
                    f"{err_msg or 'execution failed'}"
                )
            )

        effective_max_time = max_allowed_time
        if effective_max_time is None and bars:
            effective_max_time = max(b.time for b in bars)

        return validate_and_normalize_sandbox_output(
            exec_result.stdout,
            max_allowed_time=effective_max_time,
        )

    async def stop(self) -> None:
        """Terminate any active sandbox container execution cleanly on shutdown."""
        with self._active_lock:
            self._stopped = True
            active = list(self._active_cancels.values())
            threads = list(self._active_threads.values())
        sanitized_env = build_sanitized_sandbox_env()
        for cancel_event, runtime_bin, container_name in active:
            cancel_event.set()
            await asyncio.to_thread(
                _force_remove_container,
                runtime_bin,
                container_name,
                sanitized_env,
            )
        for thread in threads:
            if thread.is_alive():
                await asyncio.to_thread(thread.join, 1.5)
