"""Host-side per-launch network gate for G4 Codex review (standard library only).

Implements Spec 3.3, Amendment 1 (A2, A3, B1-B3), Addendum 1 (S3-S5),
Addendum 2 (T3, T4), and Addendum 3 (U2):
- One gate per launch on 127.0.0.1 with a unique random path key.
- In-memory credential hand-over (D8, D10): real auth header never enters the box,
  is never logged, stored, hashed, or reported.
- Local tool probe in the running reviewer before forwarding the first request (B1).
- AsyncFunction-isolated script guard with cmd.exe shell pinning on every exec call (S4).
- Fragmented tool-call buffering and verification before delivery (S5).
- Unanswered tool-call disqualification (T3).
- Strict full 64-hex-digit SHA-256 declared-tool hash matching against an independent
  published rehearsal record (U2); never bootstraps from the first request.
"""

from __future__ import annotations

import copy
import hashlib
import http.client
import json
import os
import re
import secrets
import ssl
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

KNOWN_TOOLS: tuple[str, ...] = (
    "apply_patch",
    "clock__curr_time",
    "exec_command",
    "list_mcp_resource_templates",
    "list_mcp_resources",
    "message_user__request_user_input",
    "read_mcp_resource",
    "view_image",
    "write_stdin",
)
KNOWN_TOOLS_SET: frozenset[str] = frozenset(KNOWN_TOOLS)

CALLABLE_TOOLS: tuple[str, ...] = (
    "exec_command",
    "write_stdin",
    "view_image",
    "clock__curr_time",
)

DIRECT_TOOLS: dict[str, str] = {
    "exec": "custom_tool_call",
    "wait": "function_call",
    "sleep": "function_call",
}

CHATGPT_RESPONSES_TARGET = "https://chatgpt.com/backend-api/codex/responses"
CHATGPT_BACKEND_BASE = "https://chatgpt.com/backend-api"

PASS_EVENTS_RE = re.compile(
    r"response\.(created|in_progress|completed|incomplete|failed|"
    r"content_part\.\w+|output_text\.[\w.]+|reasoning\w*\.[\w.]+)$"
)
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
HEX12_RE = re.compile(r"^[0-9a-f]{12}$")


class GateRefused(Exception):
    """Raised when the gate refuses a request or response item."""


def compute_declared_tool_hash(request_body: dict[str, Any]) -> str:
    """Compute the canonical full 64-hex-digit SHA-256 hash of declared tools."""
    raw_input = request_body.get("input")
    items = (
        [i for i in raw_input if isinstance(i, dict) and i.get("type") == "additional_tools"]
        if isinstance(raw_input, list)
        else []
    )
    tools_list: list[Any] = []
    for item in items:
        for group in item.get("tools") or []:
            if isinstance(group, dict):
                tools_list.extend(group.get("tools", [group]))
    for group in request_body.get("tools") or []:
        if isinstance(group, dict):
            tools_list.extend(group.get("tools", [group]))
    canonical = json.dumps(sorted(json.dumps(t, sort_keys=True) for t in tools_list))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def format_sse(event: dict[str, Any]) -> bytes:
    return f"event: {event['type']}\ndata: {json.dumps(event, ensure_ascii=False)}\n\n".encode(
        "utf-8"
    )


def guard_script(script: str, mark: str) -> str:
    """Wrap a model exec script with the S4 AsyncFunction-isolated capability guard."""
    # Exclude all ECMA-262 LineTerminator chars (\r, \n, U+2028, U+2029) so a
    # single-line // @exec: pragma can never terminate early and run code before the guard.
    pragma_match = re.match(r"[ \t]*// @exec:[^\r\n\u2028\u2029]*\n", script)
    pragma = pragma_match.group(0) if pragma_match else ""
    body_json = json.dumps('"use strict";\n' + script[len(pragma) :])
    return (
        pragma
        + (
            "{const K=%s,C=%s,T=tools,A=ALL_TOOLS;"
            "const B=[...new Set([...Object.keys(T),...A.map(t=>t.name)])]"
            ".filter(n=>!K.includes(n));"
            "if(B.length)throw new Error('%s '+JSON.stringify(B));"
            "const S=Object.create(null);"
            "for(const n of C)if(typeof T[n]==='function'){const f=T[n];"
            "S[n]=Object.freeze(n==='exec_command'"
            "?(a={})=>{const o={shell:'cmd.exe'};"
            "for(const q of ['cmd','workdir','yield_time_ms','max_output_tokens'])"
            "if(a[q]!==undefined)o[q]=a[q];return f(o)}"
            ":(...a)=>f(...a))}"
            "const L=Object.freeze(A.filter(t=>C.includes(t.name))"
            ".map(t=>Object.freeze({name:t.name,description:t.description})));"
            "for(const [n,v] of [['tools',Object.freeze(S)],['ALL_TOOLS',L]])"
            "Object.defineProperty(globalThis,n,"
            "{value:v,writable:false,configurable:false});}\n"
            "await new (Object.getPrototypeOf(async function(){}).constructor)"
            "('tools','ALL_TOOLS',%s)(globalThis.tools,globalThis.ALL_TOOLS);"
        )
        % (json.dumps(list(KNOWN_TOOLS)), json.dumps(list(CALLABLE_TOOLS)), mark, body_json)
    )


def validate_rehearsal_record(path: str | Path, expected_program_sha256: str) -> dict[str, Any]:
    """Validate an independent rehearsal record (U2) with full 64-hex-digit hashes."""
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise GateRefused("BLOCKED_INFRA: no rehearsal record") from exc

    if not isinstance(raw, dict):
        raise GateRefused("BLOCKED_INFRA: rehearsal_record_invalid: root")

    checks: dict[str, Callable[[Any], bool]] = {
        "complete": lambda x: x is True,
        "launch": lambda x: isinstance(x, str) and bool(HEX12_RE.fullmatch(x)),
        "program": lambda x: isinstance(x, str) and bool(HEX64_RE.fullmatch(x)),
        "declared_tools": lambda x: isinstance(x, str) and bool(HEX64_RE.fullmatch(x)),
        "local_tools": lambda x: (
            isinstance(x, list)
            and len(x) > 0
            and all(isinstance(t, str) for t in x)
            and set(x) <= KNOWN_TOOLS_SET
        ),
    }
    bad = [k for k, pred in checks.items() if k not in raw or not pred(raw[k])]
    if bad:
        raise GateRefused("BLOCKED_INFRA: rehearsal_record_invalid: " + ",".join(bad))
    if raw["program"] != expected_program_sha256:
        raise GateRefused("BLOCKED_INFRA: rehearsal of another program")
    return raw


def publish_rehearsal_record(path: str | Path, record: dict[str, Any]) -> None:
    """Atomically publish a validated rehearsal record in one step."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(f"{target}.tmp.{os.getpid()}.{secrets.token_hex(4)}")
    tmp.write_text(json.dumps(record, indent=2), encoding="utf-8")
    os.replace(tmp, target)


def check_request(
    headers: dict[str, str],
    body: Any,
    expected: dict[str, Any],
) -> tuple[bool, str | None, str | None]:
    """Pure request validator before forwarding (Spec 3.3, B3, U2).

    Returns ``(ok, status_class, reason)``.
    """
    if not isinstance(body, dict):
        return False, "BLOCKED_INFRA", "request_not_readable"

    expected_model = expected.get("model")
    if expected_model and body.get("model") != expected_model:
        return False, "BLOCKED", "locks_not_effective: model mismatch"

    expected_effort = expected.get("reasoning_effort")
    if expected_effort:
        reasoning = body.get("reasoning")
        actual_effort = reasoning.get("effort") if isinstance(reasoning, dict) else None
        if actual_effort != expected_effort:
            return False, "BLOCKED", "locks_not_effective: reasoning_effort mismatch"

    if expected.get("check_auth", False):
        lower_h = {k.lower(): v for k, v in headers.items()}
        auth = lower_h.get("authorization", "")
        acct = lower_h.get("chatgpt-account-id", "")
        if not auth.startswith("Bearer ") or auth[7:].startswith("sk-") or not acct:
            return False, "BLOCKED_AUTH", "api_route_refused"

    rehearsal = bool(expected.get("rehearsal", False))
    expected_hash = expected.get("tool_hash")
    actual_hash = compute_declared_tool_hash(body)
    if not rehearsal:
        if not expected_hash or not HEX64_RE.fullmatch(str(expected_hash)):
            return False, "BLOCKED_INFRA", "no expected hash"
        if actual_hash != expected_hash:
            req_num = int(expected.get("request_index", 1))
            reason = (
                "declared tools changed"
                if req_num > 1
                else "declared tools differ from the rehearsal"
            )
            return False, "BLOCKED_INFRA", reason

    return True, None, None


def _open_upstream_connection(
    target_url: str,
    *,
    timeout: float = 120.0,
    ssl_context: ssl.SSLContext | None = None,
) -> tuple[http.client.HTTPConnection, str]:
    parsed = urllib.parse.urlsplit(target_url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname or ""
    port = parsed.port
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    if scheme == "https":
        ctx = ssl_context or ssl.create_default_context()
        conn: http.client.HTTPConnection = http.client.HTTPSConnection(
            host, port or 443, timeout=timeout, context=ctx
        )
    elif scheme == "http" and host in ("127.0.0.1", "localhost"):
        conn = http.client.HTTPConnection(host, port or 80, timeout=timeout)
    else:
        raise GateRefused("unsupported upstream target scheme")
    return conn, path


def _serve_http(handler_cls: type[BaseHTTPRequestHandler], **attrs: Any) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    srv.daemon_threads = True
    for key, val in attrs.items():
        setattr(srv, key, val)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    return srv


class _GateHTTPHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _reply(self, code: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("content-type", ctype)
        self.send_header("content-length", str(len(body)))
        self.send_header("connection", "close")
        self.end_headers()
        if body:
            self.wfile.write(body)
        self.close_connection = True

    def do_CONNECT(self) -> None:
        gate: NetGate = getattr(self.server, "gate")
        gate.record_refused_connect(self.path)
        self._reply(403, b"")

    def do_GET(self) -> None:
        gate: NetGate = getattr(self.server, "gate")
        if gate.mode == "login_check":
            gate.handle_login_proxy(self, "GET")
            return
        self._reply(404, b"")

    def do_POST(self) -> None:
        gate: NetGate = getattr(self.server, "gate")
        if not gate.alive:
            self.connection.close()
            return
        if gate.mode == "login_check":
            gate.handle_login_proxy(self, "POST")
            return
        try:
            if self.path != f"/{gate.key}/responses":
                raise GateRefused("wrong address")
            raw_len = int(self.headers.get("content-length", 0))
            raw_bytes = self.rfile.read(raw_len)
            try:
                body = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise GateRefused("BLOCKED_INFRA: request_not_readable") from exc
            gate.handle_responses_request(self, body)
        except GateRefused as exc:
            gate.fail(str(exc))
            try:
                if not getattr(self, "_streaming", False):
                    self._reply(
                        400,
                        b'{"error":{"message":"refused by gate",'
                        b'"type":"invalid_request_error","code":"gate"}}',
                    )
                else:
                    self.connection.close()
            except OSError:
                pass
        except (OSError, ssl.SSLError) as exc:
            gate.fail(f"connection: {type(exc).__name__}")
            try:
                self.connection.close()
            except OSError:
                pass


class NetGate:
    """Per-launch host-side gate supporting ``login_check``, ``rehearsal``, and ``review``."""

    def __init__(
        self,
        *,
        mode: str = "review",
        target_url: str | None = None,
        auth_header: tuple[str, str] | None = None,
        renew_fn: Callable[[], tuple[str, str] | None] | None = None,
        expected_tool_hash: str | None = None,
        expected_model: str | None = None,
        expected_effort: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout: float = 180.0,
    ) -> None:
        if mode not in ("login_check", "rehearsal", "review"):
            raise ValueError(f"Unsupported gate mode: {mode}")
        self.mode = mode
        self.target_url = target_url or (
            CHATGPT_BACKEND_BASE if mode == "login_check" else CHATGPT_RESPONSES_TARGET
        )
        self._auth_header = auth_header
        self._renew_fn = renew_fn
        self.expected_tool_hash = expected_tool_hash
        self.expected_model = expected_model
        self.expected_effort = expected_effort
        self._ssl_context = ssl_context
        self._request_timeout = request_timeout

        self.key = secrets.token_hex(8)
        self.mark = "G4-GUARD-" + secrets.token_hex(6)
        self.probe_call_id = "call_" + secrets.token_hex(6)

        self.first_tool_hash: str | None = None
        self.probe_state = "new"
        self.local_tools: list[str] | None = None
        self.requests = 0
        self.forwarded = 0
        self.renewals = 0
        self.connects_refused = 0
        self.refused_hosts: list[str] = []
        self.failure: str | None = None
        self.stop_event = threading.Event()
        self.alive = True
        self._orig_scripts: dict[str, str] = {}
        self.open_calls: set[str] = set()
        self.completed_responses = 0
        self.held_events: list[tuple[float, str]] = []
        self.delivered_tools: list[tuple[float, str]] = []
        self.captured_auth_header: tuple[str, str] | None = None
        self.captured_account_ids: list[str] = []
        # In-memory only list of credential strings seen (initial + renewed) for cmdline scan.
        self.seen_secret_needles: list[str] = []
        self._lock = threading.RLock()
        if auth_header:
            self._record_secret_needles(auth_header)

        self._srv = _serve_http(_GateHTTPHandler, gate=self)
        self.port = int(self._srv.server_port)

    def _record_secret_needles(self, hdr: tuple[str, str]) -> None:
        tok = hdr[0].removeprefix("Bearer ").strip()
        if tok and tok not in self.seen_secret_needles:
            self.seen_secret_needles.append(tok)
            parts = tok.split(".")
            if len(parts) == 3 and parts[2] and parts[2] not in self.seen_secret_needles:
                self.seen_secret_needles.append(parts[2])
        if hdr[1] and len(hdr[1]) >= 6 and hdr[1] not in self.seen_secret_needles:
            self.seen_secret_needles.append(hdr[1])

    def record_refused_connect(self, target_host: str) -> None:
        with self._lock:
            self.connects_refused += 1
            host_clean = str(target_host or "").strip()[:120]
            if host_clean and host_clean not in self.refused_hosts:
                self.refused_hosts.append(host_clean)

    def fail(self, reason: str) -> None:
        if not self.failure:
            self.failure = reason
        self.stop_event.set()

    def close(self) -> None:
        if self.alive:
            self.alive = False
            self._srv.shutdown()
            self._srv.server_close()

    def handle_login_proxy(self, handler: _GateHTTPHandler, method: str) -> None:
        """Forward login-helper requests to ChatGPT backend and capture auth header in memory."""
        raw_len = int(handler.headers.get("content-length", 0))
        body = handler.rfile.read(raw_len) if raw_len > 0 else b""
        key_prefix = f"/{self.key}/"
        if not handler.path.startswith(key_prefix):
            handler._reply(403, b'{"error":"unauthorized_login_proxy"}')
            return
        stripped_path = handler.path[len(f"/{self.key}") :]
        auth = handler.headers.get("authorization")
        acct = handler.headers.get("chatgpt-account-id")
        path_only = stripped_path.split("?", 1)[0]
        if (
            auth
            and auth.startswith("Bearer ")
            and not auth[7:].startswith("sk-")
            and acct
            and (path_only.endswith("/usage") or "/wham/" in path_only or "/codex/" in path_only)
        ):
            with self._lock:
                self.captured_auth_header = (auth, acct)
                if acct not in self.captured_account_ids:
                    self.captured_account_ids.append(acct)

        base = self.target_url.rstrip("/")
        rel_path = stripped_path
        if rel_path.startswith("/backend-api"):
            rel_path = rel_path[len("/backend-api") :]
        upstream_url = f"{base}{rel_path}"
        fwd_headers: dict[str, str] = {}
        for k, v in handler.headers.items():
            kl = k.lower()
            if kl in (
                "host",
                "connection",
                "proxy-connection",
                "content-length",
                "accept-encoding",
            ):
                continue
            fwd_headers[k] = v
        # Request uncompressed JSON because this proxy strips content-encoding on reply.
        fwd_headers["accept-encoding"] = "identity"
        try:
            conn, up_path = _open_upstream_connection(
                upstream_url, timeout=30.0, ssl_context=self._ssl_context
            )
            try:
                conn.request(method, up_path, body=body if body else None, headers=fwd_headers)
                resp = conn.getresponse()
                resp_body = resp.read()
                ctype = resp.getheader("content-type") or "application/json"
                try:
                    handler._reply(resp.status, resp_body, ctype)
                except OSError:
                    pass
            finally:
                conn.close()
        except (OSError, ssl.SSLError, GateRefused) as exc:
            try:
                handler._reply(502, json.dumps({"error": type(exc).__name__}).encode("utf-8"))
            except OSError:
                pass

    def handle_responses_request(self, handler: _GateHTTPHandler, body: Any) -> None:
        with self._lock:
            self.requests += 1
            if self.failure:
                raise GateRefused(self.failure)
            if not isinstance(body, dict):
                raise GateRefused("BLOCKED_INFRA: request_not_readable")

            actual_hash = compute_declared_tool_hash(body)
            if self.first_tool_hash is None:
                self.first_tool_hash = actual_hash

            is_rehearsal = self.mode == "rehearsal"
            if not is_rehearsal and (
                not self.expected_tool_hash or not HEX64_RE.fullmatch(self.expected_tool_hash)
            ):
                raise GateRefused("no expected hash")

            want = self.first_tool_hash if is_rehearsal else self.expected_tool_hash
            if actual_hash != want:
                raise GateRefused(
                    "declared tools changed"
                    if self.requests > 1
                    else "declared tools differ from the rehearsal"
                )

            ok_req, status_cls, why = check_request(
                {},
                body,
                {
                    "model": self.expected_model,
                    "reasoning_effort": self.expected_effort,
                    "rehearsal": is_rehearsal,
                    "tool_hash": want,
                    "request_index": self.requests,
                    "check_auth": False,
                },
            )
            if not ok_req:
                raise GateRefused(f"{status_cls}: {why}" if status_cls else str(why))

            raw_input = body.get("input")
            if not isinstance(raw_input, list):
                raise GateRefused("BLOCKED_INFRA: request_not_readable")

            outs = {
                i.get("call_id"): json.dumps(i.get("output")).replace('\\"', '"')
                for i in raw_input
                if isinstance(i, dict) and str(i.get("type", "")).endswith("_call_output")
            }

            if self.probe_state == "new":
                self.probe_state = "probe"
                probe_item = {
                    "type": "custom_tool_call",
                    "id": "ctc_probe",
                    "call_id": self.probe_call_id,
                    "name": "exec",
                    "namespace": "functions",
                    "status": "completed",
                    "input": (
                        "text('%s'+JSON.stringify([...new Set("
                        "[...Object.keys(tools),...ALL_TOOLS.map(t=>t.name)])]))" % self.mark
                    ),
                }
                payload = (
                    format_sse({"type": "response.created", "response": {"id": "rp"}})
                    + format_sse(
                        {"type": "response.output_item.done", "output_index": 0, "item": probe_item}
                    )
                    + format_sse(
                        {
                            "type": "response.completed",
                            "response": {
                                "id": "rp",
                                "usage": {
                                    "input_tokens": 1,
                                    "output_tokens": 1,
                                    "total_tokens": 2,
                                },
                            },
                        }
                    )
                )
                handler._reply(200, payload, "text/event-stream")
                return

            if self.probe_state == "probe":
                m = re.search(re.escape(self.mark) + r"(\[.*?\])", outs.get(self.probe_call_id, ""))
                if not m:
                    raise GateRefused("no answer from the running process")
                self.local_tools = json.loads(m.group(1))
                bad = sorted(set(self.local_tools) - KNOWN_TOOLS_SET)
                if bad:
                    raise GateRefused("local tools not allowed: " + ",".join(bad))
                self.probe_state = "open"
                if is_rehearsal:
                    # P1-04: record failure reason BEFORE signaling stop_event so launcher never races it.
                    self.fail("rehearsal done")
                    self.stop_event.set()
                    raise GateRefused("rehearsal done")

            for out_val in outs.values():
                m = re.search(re.escape(self.mark) + r" (\[.*?\])", out_val)
                if m:
                    raise GateRefused("guard stopped a script: " + m.group(1))

            self.open_calls -= set(outs.keys())
            cleaned_input: list[Any] = []
            for item in raw_input:
                if isinstance(item, dict) and item.get("call_id") == self.probe_call_id:
                    continue
                if (
                    isinstance(item, dict)
                    and item.get("type") == "custom_tool_call"
                    and item.get("call_id") in self._orig_scripts
                ):
                    item = dict(item, input=self._orig_scripts[item["call_id"]])
                cleaned_input.append(item)
            body = dict(body, input=cleaned_input)

            conn, resp = self._forward_upstream(body)
            try:
                if resp.status == 401:
                    err_bytes = resp.read()
                    conn.close()
                    if b"api_key_not_supported" in err_bytes:
                        raise GateRefused("BLOCKED_AUTH: api_key_not_supported")
                    if self.renewals > 0:
                        raise GateRefused("BLOCKED_AUTH: second 401")
                    self.renewals += 1
                    try:
                        new_hdr = self._renew_fn() if self._renew_fn else None
                    except Exception as exc:
                        raise GateRefused(
                            f"BLOCKED_AUTH: renewal failed ({type(exc).__name__})"
                        ) from exc
                    if not new_hdr:
                        raise GateRefused("BLOCKED_AUTH: no renewed login")
                    self._auth_header = new_hdr
                    self._record_secret_needles(new_hdr)
                    conn, resp = self._forward_upstream(body)
                    if resp.status == 401:
                        resp.read()
                        raise GateRefused("BLOCKED_AUTH: second 401")
                if resp.status != 200:
                    err_bytes = resp.read()
                    if b"api_key_not_supported" in err_bytes:
                        raise GateRefused("BLOCKED_AUTH: api_key_not_supported")
                    raise GateRefused(f"model status {resp.status}")
                self._stream_response(handler, resp)
            finally:
                conn.close()

    def _forward_upstream(
        self, body: dict[str, Any]
    ) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        if not self.alive:
            raise GateRefused("gate_lost")
        if not self._auth_header:
            raise GateRefused("BLOCKED_AUTH: api_route_refused")
        auth, acct = self._auth_header
        if not auth.startswith("Bearer ") or auth[7:].startswith("sk-") or not acct:
            raise GateRefused("BLOCKED_AUTH: api_route_refused")
        conn, up_path = _open_upstream_connection(
            self.target_url, timeout=self._request_timeout, ssl_context=self._ssl_context
        )
        self.forwarded += 1
        conn.request(
            "POST",
            up_path,
            body=json.dumps(body).encode("utf-8"),
            headers={
                "content-type": "application/json",
                "authorization": auth,
                "chatgpt-account-id": acct,
                "accept": "text/event-stream",
            },
        )
        return conn, conn.getresponse()

    def _stream_response(
        self, handler: _GateHTTPHandler, resp: http.client.HTTPResponse
    ) -> None:
        setattr(handler, "_streaming", True)
        handler.send_response(200)
        handler.send_header("content-type", "text/event-stream")
        handler.send_header("connection", "close")
        handler.end_headers()
        handler.close_connection = True

        buf = b""
        pending: dict[int, dict[str, Any]] = {}
        done = False
        saw_error = False
        while True:
            chunk = resp.read1(4096)
            if not chunk:
                break
            buf += chunk
            while b"\n\n" in buf:
                raw_event, buf = buf.split(b"\n\n", 1)
                data_lines = [
                    line[5:].strip()
                    for line in raw_event.split(b"\n")
                    if line.startswith(b"data:")
                ]
                if not data_lines:
                    continue
                event = json.loads(b"\n".join(data_lines).decode("utf-8"))
                filtered = self._filter_event(event, pending)
                if filtered is None:
                    continue
                if filtered.get("type") == "response.completed":
                    done = True
                elif filtered.get("type") == "error":
                    saw_error = True
                handler.wfile.write(format_sse(filtered))
                handler.wfile.flush()
        if not done:
            if saw_error and not pending:
                # Upstream terminated this stream with a sanitized error event and no
                # held tool fragment was open; let codex.exe run its built-in retry
                # without counting this as a completed response or poisoning the box.
                return
            raise GateRefused("model answer incomplete")
        self.completed_responses += 1

    def _filter_event(
        self, event: dict[str, Any], pending: dict[int, dict[str, Any]]
    ) -> dict[str, Any] | None:
        etype = str(event.get("type", ""))
        now = time.time()
        if etype == "response.output_item.added":
            item = event["item"]
            if item.get("type") in ("message", "reasoning"):
                return event
            pending[event["output_index"]] = {
                "name": item.get("name"),
                "type": item.get("type"),
                "text": "",
                "id": item.get("call_id"),
            }
            self.held_events.append((now, etype))
            return None
        if etype in (
            "response.custom_tool_call_input.delta",
            "response.function_call_arguments.delta",
        ):
            idx = event["output_index"]
            if idx not in pending:
                raise GateRefused("fragment without an item")
            pending[idx]["text"] += event["delta"]
            self.held_events.append((now, etype))
            return None
        if etype in (
            "response.custom_tool_call_input.done",
            "response.function_call_arguments.done",
        ):
            self.held_events.append((now, etype))
            return None
        if etype == "response.output_item.done":
            item = event["item"]
            if item.get("type") in ("message", "reasoning"):
                return event
            pend = pending.pop(event["output_index"], None)
            name = item.get("name")
            key = "input" if item.get("type") == "custom_tool_call" else "arguments"
            if DIRECT_TOOLS.get(str(name)) != item.get("type") or item.get("namespace") not in (
                None,
                "functions",
            ):
                raise GateRefused(f"forbidden_tool_used: {name or item.get('type')}")
            if pend and (
                pend["name"],
                pend["type"],
                pend["id"],
                pend["text"],
            ) != (name, item.get("type"), item.get("call_id"), item.get(key)):
                raise GateRefused("tool item differs from its fragments")
            item = copy.deepcopy(item)
            if name == "exec":
                self._orig_scripts[item["call_id"]] = item["input"]
                item["input"] = guard_script(item["input"], self.mark)
            self.open_calls.add(item["call_id"])
            self.delivered_tools.append((now, str(name)))
            return dict(event, item=item)
        if etype == "response.completed":
            if pending:
                raise GateRefused("tool item never completed")
            resp_obj = {k: v for k, v in event["response"].items() if k != "output"}
            return dict(event, response=resp_obj)
        if etype == "response.metadata":
            # OpenAI ChatGPT Codex backend emits response.metadata containing
            # openai_chatgpt_moderation_metadata (including empty tool_call dicts).
            # Drop it instead of forwarding so nothing inside can reach codex.exe.
            return None
        if etype == "error":
            # OpenAI Responses API emits transient mid-stream {"type": "error", ...}
            # events; forward only data-only, secret-redacted error fields so codex.exe
            # can perform its built-in reconnect without leaking credentials or tools.
            def _redact_err_str(val: str) -> str:
                out = val
                for needle in self.seen_secret_needles:
                    if needle and needle in out:
                        out = out.replace(needle, "<redacted>")
                out = re.sub(r"Bearer\s+\S+", "Bearer <redacted>", out, flags=re.IGNORECASE)
                out = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}", "<redacted>", out)
                return out

            err_out: dict[str, Any] = {"type": "error"}
            if isinstance(event.get("sequence_number"), int) and not isinstance(
                event.get("sequence_number"), bool
            ):
                err_out["sequence_number"] = event["sequence_number"]
            for key in ("code", "message"):
                val = event.get(key)
                if isinstance(val, str):
                    err_out[key] = _redact_err_str(val)
            raw_err = event.get("error")
            if isinstance(raw_err, dict):
                err_out["error"] = {
                    k: (_redact_err_str(raw_err[k]) if isinstance(raw_err[k], str) else None)
                    for k in ("type", "code", "message", "param")
                    if k in raw_err and (raw_err[k] is None or isinstance(raw_err[k], str))
                }
            return err_out
        if PASS_EVENTS_RE.match(etype):
            return event
        raise GateRefused("unknown event " + etype)

    def transport_record(self) -> dict[str, Any]:
        """Return secret-free transport audit record for this single launch."""
        return {
            "gate_name": self.key,
            "mode": self.mode,
            "requests": self.requests,
            "forwarded": self.forwarded,
            "renewals": self.renewals,
            "connects_refused": self.connects_refused,
            "refused_hosts": list(self.refused_hosts),
            "declared_tools_sha256": self.first_tool_hash,
            "expected_tool_hash": self.expected_tool_hash,
            "local_tools": list(self.local_tools) if self.local_tools is not None else None,
            "probe_state": self.probe_state,
            "fragments_held": len(self.held_events),
            "open_calls": len(self.open_calls),
            "completed_responses": self.completed_responses,
            "failure": self.failure,
        }
