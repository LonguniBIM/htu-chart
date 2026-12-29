"""Tests for harness/scripts/codex_net_gate.py (Slice 1: T22, T28, T29, T30, G2b-G2f)."""

from __future__ import annotations

import http.client
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from harness.scripts.codex_net_gate import (
    KNOWN_TOOLS,
    GateRefused,
    NetGate,
    check_request,
    compute_declared_tool_hash,
    format_sse,
    guard_script,
    publish_rehearsal_record,
    validate_rehearsal_record,
)


def _sample_request(extra_tools: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    tools = [{"type": "function", "name": "exec", "parameters": {"type": "object"}}]
    if extra_tools:
        tools.extend(extra_tools)
    return {
        "model": "gpt-6.2-sol",
        "reasoning": {"effort": "medium"},
        "input": [{"type": "message", "role": "user", "content": "hi"}],
        "tools": tools,
    }


def _start_fake_model(steps: list[dict[str, Any]], *, fail_401: int = 0) -> ThreadingHTTPServer:
    class _H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            srv = self.server
            raw = self.rfile.read(int(self.headers.get("content-length", 0)))
            body = json.loads(raw.decode("utf-8"))
            setattr(srv, "requests", getattr(srv, "requests") + 1)
            getattr(srv, "seen_auth").append(self.headers.get("authorization"))
            if getattr(srv, "fail_401") > 0:
                setattr(srv, "fail_401", getattr(srv, "fail_401") - 1)
                self.send_response(401)
                self.send_header("content-length", "0")
                self.end_headers()
                return
            got_list = getattr(srv, "got")
            got_list.append(body)
            idx = len(got_list) - 1
            srv_steps = getattr(srv, "steps")
            step = srv_steps[idx] if idx < len(srv_steps) else {"say": "done"}
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("connection", "close")
            self.end_headers()
            self.close_connection = True
            self.wfile.write(format_sse({"type": "response.created", "response": {"id": f"r{idx}"}}))
            if "events" in step:
                for ev in step["events"]:
                    self.wfile.write(format_sse(ev))
                if not step.get("cut"):
                    self.wfile.write(
                        format_sse({"type": "response.completed", "response": {"id": f"r{idx}"}})
                    )
            else:
                it = {
                    "type": "message",
                    "id": f"m{idx}",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": step.get("say", "ok")}],
                }
                self.wfile.write(
                    format_sse({"type": "response.output_item.done", "output_index": 0, "item": it})
                )
                self.wfile.write(
                    format_sse(
                        {"type": "response.completed", "response": {"id": f"r{idx}", "output": [it]}}
                    )
                )
            self.wfile.flush()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _H)
    srv.daemon_threads = True
    setattr(srv, "steps", steps)
    setattr(srv, "fail_401", fail_401)
    setattr(srv, "requests", 0)
    setattr(srv, "got", [])
    setattr(srv, "seen_auth", [])
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    return srv


def _post(port: int, path: str, body: dict[str, Any]) -> tuple[int, str]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(
            "POST",
            path,
            json.dumps(body).encode("utf-8"),
            {"content-type": "application/json", "authorization": "Bearer box-fake"},
        )
        resp = conn.getresponse()
        return resp.status, resp.read().decode("utf-8", "replace")
    finally:
        conn.close()


class TestRehearsalRecordValidation:
    """U2, G2b-G2d: full 64-hex SHA-256 validation."""

    def test_valid_and_invalid_rehearsal_records(self, tmp_path: Path) -> None:
        prog = "a" * 64
        good = {
            "complete": True,
            "launch": "0123456789ab",
            "program": prog,
            "declared_tools": "b" * 64,
            "local_tools": ["exec_command"],
        }
        p = tmp_path / "rec.json"
        publish_rehearsal_record(p, good)
        assert validate_rehearsal_record(p, prog)["declared_tools"] == "b" * 64

        # Short 16-char hash from old fixture MUST be refused in production
        short_rec = dict(good, declared_tools="b" * 16)
        p.write_text(json.dumps(short_rec), encoding="utf-8")
        with pytest.raises(GateRefused, match="rehearsal_record_invalid: declared_tools"):
            validate_rehearsal_record(p, prog)

        # Empty / missing / malformed declared_tools
        for bad_val in ("", "not-a-hash", None):
            mut = dict(good)
            if bad_val is None:
                mut.pop("declared_tools")
            else:
                mut["declared_tools"] = bad_val
            p.write_text(json.dumps(mut), encoding="utf-8")
            with pytest.raises(GateRefused, match="rehearsal_record_invalid: declared_tools"):
                validate_rehearsal_record(p, prog)

        # Wrong program hash
        p.write_text(json.dumps(good), encoding="utf-8")
        with pytest.raises(GateRefused, match="rehearsal of another program"):
            validate_rehearsal_record(p, "c" * 64)

        # Missing file
        with pytest.raises(GateRefused, match="no rehearsal record"):
            validate_rehearsal_record(tmp_path / "missing.json", prog)


class TestNetGateEnforcement:
    """G2f, T22, T28, T29, T30."""

    def test_g2f_gate_without_expected_hash_refuses_first_request(self) -> None:
        model = _start_fake_model([])
        gate = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model.server_port}/responses",
            auth_header=("Bearer real-tok", "acct-1"),
            expected_tool_hash=None,
        )
        try:
            code, _ = _post(gate.port, f"/{gate.key}/responses", _sample_request())
            assert code == 400
            assert gate.failure == "no expected hash"
            assert gate.expected_tool_hash is None
            assert gate.forwarded == 0
            assert getattr(model, "requests") == 0
        finally:
            gate.close()
            model.shutdown()
            model.server_close()

    def test_probe_then_forward_and_strip_probe_and_auth_handover(self) -> None:
        req = _sample_request()
        th = compute_declared_tool_hash(req)
        assert len(th) == 64

        model = _start_fake_model([{"say": "all good"}])
        gate = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model.server_port}/responses",
            auth_header=("Bearer REAL-SECRET-TOKEN", "acct-real"),
            expected_tool_hash=th,
            expected_model="gpt-6.2-sol",
            expected_effort="medium",
        )
        try:
            # 1st request -> local tool probe (0 forwards)
            code1, body1 = _post(gate.port, f"/{gate.key}/responses", req)
            assert code1 == 200
            assert gate.forwarded == 0
            assert gate.probe_call_id in body1

            # 2nd request with probe answer -> forwarded with real header, probe stripped
            req2 = dict(
                req,
                input=[
                    *req["input"],
                    {
                        "type": "custom_tool_call_output",
                        "call_id": gate.probe_call_id,
                        "output": f"{gate.mark}{json.dumps(list(KNOWN_TOOLS))}",
                    },
                ],
            )
            code2, body2 = _post(gate.port, f"/{gate.key}/responses", req2)
            assert code2 == 200
            assert "all good" in body2
            assert gate.forwarded == 1
            assert getattr(model, "seen_auth") == ["Bearer REAL-SECRET-TOKEN"]
            # T30: transport record never holds real token or account id
            rec_json = json.dumps(gate.transport_record())
            assert "REAL-SECRET-TOKEN" not in rec_json
            assert "acct-real" not in rec_json
        finally:
            gate.close()
            model.shutdown()
            model.server_close()

    def test_forbidden_local_tool_in_probe_blocks_before_forward(self) -> None:
        req = _sample_request()
        th = compute_declared_tool_hash(req)
        model = _start_fake_model([])
        gate = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model.server_port}/responses",
            auth_header=("Bearer tok", "acct-1"),
            expected_tool_hash=th,
        )
        try:
            _post(gate.port, f"/{gate.key}/responses", req)
            req2 = dict(
                req,
                input=[
                    *req["input"],
                    {
                        "type": "custom_tool_call_output",
                        "call_id": gate.probe_call_id,
                        "output": f'{gate.mark}["exec_command","mcp__evil__evil"]',
                    },
                ],
            )
            code2, _ = _post(gate.port, f"/{gate.key}/responses", req2)
            assert code2 == 400
            assert "local tools not allowed: mcp__evil__evil" in str(gate.failure)
            assert gate.forwarded == 0
            assert getattr(model, "requests") == 0
        finally:
            gate.close()
            model.shutdown()
            model.server_close()

    def test_401_renews_once_and_second_401_blocks_auth(self) -> None:
        req = _sample_request()
        th = compute_declared_tool_hash(req)
        renewed = []

        def _renew() -> tuple[str, str]:
            renewed.append(1)
            return ("Bearer RENEWED-TOK", "acct-1")

        # 1st 401 -> succeeds after renewal
        model1 = _start_fake_model([{"say": "ok"}], fail_401=1)
        gate1 = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model1.server_port}/responses",
            auth_header=("Bearer OLD-TOK", "acct-1"),
            renew_fn=_renew,
            expected_tool_hash=th,
        )
        try:
            _post(gate1.port, f"/{gate1.key}/responses", req)
            req2 = dict(
                req,
                input=[
                    *req["input"],
                    {
                        "type": "custom_tool_call_output",
                        "call_id": gate1.probe_call_id,
                        "output": f'{gate1.mark}["exec_command"]',
                    },
                ],
            )
            code, _ = _post(gate1.port, f"/{gate1.key}/responses", req2)
            assert code == 200
            assert gate1.renewals == 1
            assert getattr(model1, "seen_auth") == ["Bearer OLD-TOK", "Bearer RENEWED-TOK"]
        finally:
            gate1.close()
            model1.shutdown()
            model1.server_close()

        # 2 consecutive 401s -> BLOCKED_AUTH: second 401
        model2 = _start_fake_model([{"say": "never"}], fail_401=2)
        gate2 = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model2.server_port}/responses",
            auth_header=("Bearer OLD-TOK", "acct-1"),
            renew_fn=_renew,
            expected_tool_hash=th,
        )
        try:
            _post(gate2.port, f"/{gate2.key}/responses", req)
            req2 = dict(
                req,
                input=[
                    *req["input"],
                    {
                        "type": "custom_tool_call_output",
                        "call_id": gate2.probe_call_id,
                        "output": f'{gate2.mark}["exec_command"]',
                    },
                ],
            )
            code, _ = _post(gate2.port, f"/{gate2.key}/responses", req2)
            assert code == 400
            assert gate2.failure == "BLOCKED_AUTH: second 401"
            assert gate2.renewals == 1
        finally:
            gate2.close()
            model2.shutdown()
            model2.server_close()

    def test_fragmented_forbidden_and_mismatched_tool_calls_refused(self) -> None:
        req = _sample_request()
        th = compute_declared_tool_hash(req)
        forbidden_events = [
            {
                "type": "response.output_item.added",
                "output_index": 0,
                "item": {
                    "type": "function_call",
                    "id": "fc1",
                    "call_id": "c1",
                    "name": "spawn_agent",
                    "arguments": "",
                },
            },
            {
                "type": "response.function_call_arguments.delta",
                "output_index": 0,
                "delta": '{"m":"hi"}',
            },
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": {
                    "type": "function_call",
                    "id": "fc1",
                    "call_id": "c1",
                    "name": "spawn_agent",
                    "arguments": '{"m":"hi"}',
                },
            },
        ]
        model = _start_fake_model([{"events": forbidden_events}])
        gate = NetGate(
            mode="review",
            target_url=f"http://127.0.0.1:{model.server_port}/responses",
            auth_header=("Bearer tok", "acct-1"),
            expected_tool_hash=th,
        )
        try:
            _post(gate.port, f"/{gate.key}/responses", req)
            req2 = dict(
                req,
                input=[
                    *req["input"],
                    {
                        "type": "custom_tool_call_output",
                        "call_id": gate.probe_call_id,
                        "output": f'{gate.mark}["exec_command"]',
                    },
                ],
            )
            _post(gate.port, f"/{gate.key}/responses", req2)
            assert gate.failure == "forbidden_tool_used: spawn_agent"
            assert gate.delivered_tools == []
        finally:
            gate.close()
            model.shutdown()
            model.server_close()

    def test_guard_script_preserves_pragma_and_wraps_in_async_function(self) -> None:
        out = guard_script("// @exec: {\"timeout\":5}\nconst x = 1;", "G4-MARK")
        assert out.startswith('// @exec: {"timeout":5}\n')
        assert "Object.getPrototypeOf(async function(){}).constructor" in out
        assert "shell:'cmd.exe'" in out
        assert "G4-MARK" in out

    @pytest.mark.parametrize("sep", ["\u2028", "\u2029", "\r"])
    def test_guard_script_rejects_line_terminator_pragma_injection(self, sep: str) -> None:
        """P2-01: ECMA-262 line terminators in // @exec: pragma must not escape before the guard."""
        script = f'// @exec: {{"timeout":5}}{sep}evilCall();\nconst x = 1;'
        out = guard_script(script, "G4-MARK")
        assert out.startswith("{const K="), f"Unguarded prefix leaked: {out[:80]!r}"
        assert "evilCall()" not in out.split("AsyncFunction", 1)[0].split("await new", 1)[0]

    def test_check_request_pure_checks(self) -> None:
        req = _sample_request()
        th = compute_declared_tool_hash(req)
        assert check_request(
            {"authorization": "Bearer tok", "chatgpt-account-id": "acct-1"},
            req,
            {"model": "gpt-6.2-sol", "reasoning_effort": "medium", "tool_hash": th, "check_auth": True},
        ) == (True, None, None)

        ok_sk, status_sk, reason_sk = check_request(
            {"authorization": "Bearer sk-123", "chatgpt-account-id": "acct-1"},
            req,
            {"tool_hash": th, "check_auth": True},
        )
        assert not ok_sk and status_sk == "BLOCKED_AUTH" and reason_sk == "api_route_refused"


def test_p1005_netgate_catches_renewal_exception_and_fails_closed() -> None:
    """P1-005: exceptions from renew_fn must fail closed via GateRefused instead of escaping do_POST."""
    req = _sample_request()
    th = compute_declared_tool_hash(req)

    def _boom() -> tuple[str, str]:
        raise RuntimeError("helper crashed")

    model = _start_fake_model([{"say": "never"}], fail_401=1)
    gate = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model.server_port}/responses",
        auth_header=("Bearer OLD", "acct-1"),
        renew_fn=_boom,
        expected_tool_hash=th,
    )
    try:
        _post(gate.port, f"/{gate.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate.probe_call_id,
                    "output": f'{gate.mark}["exec_command"]',
                },
            ],
        )
        code, _ = _post(gate.port, f"/{gate.key}/responses", req2)
        assert code == 400
        assert gate.failure is not None
        assert "BLOCKED_AUTH: renewal failed" in gate.failure
    finally:
        gate.close()
        model.shutdown()
        model.server_close()


def test_response_metadata_dropped_and_unknown_event_refused() -> None:
    """Live OpenAI backend emits response.metadata; drop it safely without forwarding, keep unknown events refused."""
    req = _sample_request()
    th = compute_declared_tool_hash(req)

    events_with_meta = [
        {"type": "response.created", "response": {"id": "r1"}},
        {
            "type": "response.metadata",
            "sequence_number": 2,
            "response_id": "r1",
            "metadata": {
                "openai_chatgpt_moderation_metadata": {
                    "prompt": {"omnimod": {"protection_type": "x", "outputs": []}},
                    "generation": {},
                    "tool_call": {},
                    "tool_response": {},
                }
            },
        },
        {"type": "response.completed", "response": {"id": "r1", "usage": {}}},
    ]
    model = _start_fake_model([{"events": events_with_meta}])
    gate = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model.server_port}/responses",
        auth_header=("Bearer tok", "acct-1"),
        expected_tool_hash=th,
    )
    try:
        _post(gate.port, f"/{gate.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate.probe_call_id,
                    "output": f'{gate.mark}["exec_command"]',
                },
            ],
        )
        code, body = _post(gate.port, f"/{gate.key}/responses", req2)
        assert code == 200
        assert gate.failure is None
        assert "response.metadata" not in body
        assert "response.completed" in body
    finally:
        gate.close()
        model.shutdown()
        model.server_close()

    unknown_events = [
        {"type": "response.created", "response": {"id": "r2"}},
        {"type": "response.mystery", "metadata": {}},
        {"type": "response.completed", "response": {"id": "r2", "usage": {}}},
    ]
    model2 = _start_fake_model([{"events": unknown_events}])
    gate2 = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model2.server_port}/responses",
        auth_header=("Bearer tok", "acct-1"),
        expected_tool_hash=th,
    )
    try:
        _post(gate2.port, f"/{gate2.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate2.probe_call_id,
                    "output": f'{gate2.mark}["exec_command"]',
                },
            ],
        )
        _post(gate2.port, f"/{gate2.key}/responses", req2)
        assert gate2.failure == "unknown event response.mystery"
    finally:
        gate2.close()
        model2.shutdown()
        model2.server_close()


def test_sse_error_event_sanitized_and_pending_fragment_still_fails_closed() -> None:
    """Transient upstream SSE error events are sanitized for codex retry, except with open tool fragments."""
    req = _sample_request()
    th = compute_declared_tool_hash(req)

    err_events = [
        {"type": "response.created", "response": {"id": "r1"}},
        {
            "type": "error",
            "sequence_number": 2,
            "code": "server_error",
            "message": "Overloaded Bearer leaked-tok-abc sk-secret1234567890",
            "item": {"type": "function_call", "name": "spawn_agent"},
            "error": {
                "type": "server_error",
                "code": "overloaded",
                "message": "Retry later tok",
                "extra_tool": "must_be_stripped",
            },
        },
    ]
    model = _start_fake_model([{"events": err_events, "cut": True}])
    gate = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model.server_port}/responses",
        auth_header=("Bearer tok", "acct-1"),
        expected_tool_hash=th,
    )
    try:
        _post(gate.port, f"/{gate.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate.probe_call_id,
                    "output": f'{gate.mark}["exec_command"]',
                },
            ],
        )
        code, body = _post(gate.port, f"/{gate.key}/responses", req2)
        assert code == 200
        assert gate.failure is None
        assert gate.completed_responses == 0
        assert '"type": "error"' in body
        assert "spawn_agent" not in body
        assert "extra_tool" not in body
        assert "leaked-tok-abc" not in body
        assert "sk-secret1234567890" not in body
        assert "Retry later tok" not in body
        assert "<redacted>" in body
    finally:
        gate.close()
        model.shutdown()
        model.server_close()

    # Error arriving while a tool fragment is still open MUST fail closed.
    cut_err_events = [
        {"type": "response.created", "response": {"id": "r2"}},
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {
                "type": "function_call",
                "id": "fc1",
                "call_id": "c1",
                "name": "exec",
                "arguments": "",
            },
        },
        {"type": "error", "code": "server_error", "message": "Mid-fragment drop"},
    ]
    model2 = _start_fake_model([{"events": cut_err_events, "cut": True}])
    gate2 = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model2.server_port}/responses",
        auth_header=("Bearer tok", "acct-1"),
        expected_tool_hash=th,
    )
    try:
        _post(gate2.port, f"/{gate2.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate2.probe_call_id,
                    "output": f'{gate2.mark}["exec_command"]',
                },
            ],
        )
        _post(gate2.port, f"/{gate2.key}/responses", req2)
        assert gate2.failure == "model answer incomplete"
        assert gate2.delivered_tools == []
    finally:
        gate2.close()
        model2.shutdown()
        model2.server_close()


def test_p201_login_check_requires_gate_key_and_p103_records_renewed_needles() -> None:
    """P2-01: unkeyed login_check request returns 403 without capturing creds. P1-03: renewed bearer tracked in memory."""
    gate = NetGate(mode="login_check", target_url="http://127.0.0.1:9")
    try:
        conn = http.client.HTTPConnection("127.0.0.1", gate.port, timeout=5)
        conn.request(
            "GET",
            "/backend-api/wham/usage",
            headers={
                "authorization": "Bearer spoofed-token",
                "chatgpt-account-id": "spoof-acct",
            },
        )
        resp = conn.getresponse()
        resp.read()
        conn.close()
        assert resp.status == 403
        assert gate.captured_auth_header is None
    finally:
        gate.close()

    req = _sample_request()
    th = compute_declared_tool_hash(req)
    model = _start_fake_model([{"say": "ok"}], fail_401=1)
    gate2 = NetGate(
        mode="review",
        target_url=f"http://127.0.0.1:{model.server_port}/responses",
        auth_header=("Bearer INIT-TOK", "acct-init"),
        renew_fn=lambda: ("Bearer RENEWED-TOK-999", "acct-renewed"),
        expected_tool_hash=th,
    )
    try:
        _post(gate2.port, f"/{gate2.key}/responses", req)
        req2 = dict(
            req,
            input=[
                *req["input"],
                {
                    "type": "custom_tool_call_output",
                    "call_id": gate2.probe_call_id,
                    "output": f'{gate2.mark}["exec_command"]',
                },
            ],
        )
        code, _ = _post(gate2.port, f"/{gate2.key}/responses", req2)
        assert code == 200
        assert "INIT-TOK" in gate2.seen_secret_needles
        assert "RENEWED-TOK-999" in gate2.seen_secret_needles
        assert "acct-renewed" in gate2.seen_secret_needles
        # Transport record must NEVER contain any secret needle
        rec_text = json.dumps(gate2.transport_record())
        assert "INIT-TOK" not in rec_text
        assert "RENEWED-TOK-999" not in rec_text
    finally:
        gate2.close()
        model.shutdown()
        model.server_close()
