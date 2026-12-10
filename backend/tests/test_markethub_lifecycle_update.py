"""Value-first tests for ProjectX MarketHub Real-Time Lifecycle Compliance (Candidate-v6.1)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import websockets.datastructures
import websockets.exceptions
import websockets.http11
from argon2 import PasswordHasher
from pydantic import ValidationError
from websockets.protocol import State as WsProtocolState

from app.config import Settings
from app.main import create_app
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.errors import (
    KeyRotationRequiredError,
    TopstepAuthError,
    UpstreamHTTPError,
    UpstreamTimeoutError,
)
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import (
    SIGNALR_RECORD_SEPARATOR,
    SignalRConnectedEvent,
    SignalRDisconnectedEvent,
    SignalRErrorEvent,
    SignalREvent,
    SignalRMarketHub,
    SignalRTickEvent,
)

CID_MES = "CON.F.US.MES.Z26"
CID_MNQ = "CON.F.US.MNQ.Z26"
BASE_T = int(datetime(2026, 11, 10, 14, 0, 0, tzinfo=UTC).timestamp())
TEST_PW = "markethub-lifecycle-pass"
TEST_PW_HASH = PasswordHasher().hash(TEST_PW)


class _MockSignalRTransport:
    """In-memory SignalR WebSocket transport speaking 0x1e-delimited JSON frames."""

    def __init__(self) -> None:
        self.sent_frames: list[dict[str, Any]] = []
        self.incoming: asyncio.Queue[str | Exception] = asyncio.Queue()
        self.closed = False

    async def send(self, data: str) -> None:
        for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
            if chunk.strip():
                frame = json.loads(chunk)
                self.sent_frames.append(frame)
                if frame.get("protocol") == "json":
                    await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)
                elif (
                    frame.get("target") in {"SubscribeContractQuotes", "SubscribeContractTrades"}
                    and frame.get("invocationId") is not None
                ):
                    comp = {"type": 3, "invocationId": frame["invocationId"]}
                    await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    async def recv(self) -> str:
        item = await self.incoming.get()
        if isinstance(item, Exception):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True
        await self.incoming.put(ConnectionError("mock socket closed"))

    async def push_frame(self, payload: dict[str, Any]) -> None:
        await self.incoming.put(json.dumps(payload) + SIGNALR_RECORD_SEPARATOR)

    async def drop(self, exc: Exception | None = None) -> None:
        await self.incoming.put(exc or ConnectionError("simulated network drop"))


def _extract_ws_token(url: str, headers: dict[str, str]) -> str:
    query = parse_qs(urlparse(url).query)
    if "access_token" in query and query["access_token"]:
        return query["access_token"][0]
    auth_hdr = headers.get("Authorization", "")
    if auth_hdr.startswith("Bearer "):
        return auth_hdr.removeprefix("Bearer ")
    return ""


@pytest.mark.asyncio
async def test_red_gateway_market_data_replaced_closes_and_emits_typed_disconnect() -> None:
    """Contract: GatewayMarketDataReplaced closes active session and emits typed disconnect.

    Defect caught: Pre-fix SignalRMarketHub ignores GatewayMarketDataReplaced, leaving the
    replaced transport open and silent with zero SignalRDisconnectedEvent.
    """
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.05,
        signalr_reconnect_max_delay_sec=0.2,
        signalr_replaced_reconnect_delay_sec=0.2,
    )
    transports: list[_MockSignalRTransport] = []
    events: list[SignalREvent] = []
    connected_first = asyncio.Event()
    disconnected_first = asyncio.Event()

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        t = _MockSignalRTransport()
        transports.append(t)
        return t

    async def on_event(evt: SignalREvent) -> None:
        events.append(evt)
        if isinstance(evt, SignalRConnectedEvent):
            connected_first.set()
        elif isinstance(evt, SignalRDisconnectedEvent):
            disconnected_first.set()

    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-replaced-test"),
        ws_factory=ws_factory,
        on_event=on_event,
        contracts=[CID_MES],
    )
    hub.start()
    try:
        await asyncio.wait_for(connected_first.wait(), timeout=2.0)
        assert len(transports) >= 1
        first_ws = transports[0]

        await first_ws.push_frame(
            {
                "type": 1,
                "target": "GatewayMarketDataReplaced",
                "arguments": ["Session replaced by newer market hub connection"],
            }
        )
        try:
            await asyncio.wait_for(disconnected_first.wait(), timeout=0.35)
        except TimeoutError:
            pass

        disconnected = [e for e in events if isinstance(e, SignalRDisconnectedEvent)]
        assert len(disconnected) >= 1, (
            "Expected SignalRDisconnectedEvent after GatewayMarketDataReplaced"
        )
        assert first_ws.closed is True
        assert getattr(disconnected[0], "code", None) == "market_data_replaced"
        assert disconnected[0].will_reconnect is True
    finally:
        await hub.stop()


@pytest.mark.asyncio
async def test_red_gateway_logout_invalidates_jwt_and_reauthenticates_before_reconnect() -> None:
    """Contract: GatewayLogout invalidates cached JWT and re-authenticates via /api/Auth/loginKey.

    Defect caught: Pre-fix SignalRMarketHub ignores GatewayLogout and reconnects using the
    revoked cached JWT because TopstepAuthService.ensure_token() only refreshes on age.
    """
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.05,
        signalr_reconnect_max_delay_sec=0.2,
        signalr_replaced_reconnect_delay_sec=0.2,
    )
    login_counter = {"count": 0}
    tokens_issued = ["jwt-revoked-1", "jwt-fresh-2", "jwt-fresh-3"]

    def auth_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            idx = min(login_counter["count"], len(tokens_issued) - 1)
            login_counter["count"] += 1
            return httpx.Response(200, json={"success": True, "token": tokens_issued[idx]})
        return httpx.Response(404)

    dialed_tokens: list[str] = []
    transports: list[_MockSignalRTransport] = []
    connected_count = 0
    second_connected = asyncio.Event()
    first_connected = asyncio.Event()

    async def ws_factory(url: str, headers: dict[str, str]) -> _MockSignalRTransport:
        dialed_tokens.append(_extract_ws_token(url, headers))
        t = _MockSignalRTransport()
        transports.append(t)
        return t

    async def on_event(evt: SignalREvent) -> None:
        nonlocal connected_count
        if isinstance(evt, SignalRConnectedEvent):
            connected_count += 1
            if connected_count == 1:
                first_connected.set()
            elif connected_count >= 2:
                second_connected.set()

    async with httpx.AsyncClient(transport=httpx.MockTransport(auth_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key-123")
        hub = SignalRMarketHub(
            settings,
            auth_service=auth,
            ws_factory=ws_factory,
            on_event=on_event,
            contracts=[CID_MES],
        )
        hub.start()
        try:
            await asyncio.wait_for(first_connected.wait(), timeout=2.0)
            await transports[0].push_frame(
                {
                    "type": 1,
                    "target": "GatewayLogout",
                    "arguments": ["Session logged out by gateway"],
                }
            )
            # Also push type=7 close so pre-fix hub tears down and exercises reconnect token choice.
            await transports[0].push_frame({"type": 7, "error": "gateway logout"})
            await asyncio.wait_for(second_connected.wait(), timeout=2.0)

            assert dialed_tokens[:2] == ["jwt-revoked-1", "jwt-fresh-2"]
            assert login_counter["count"] >= 2
        finally:
            await hub.stop()


@pytest.mark.asyncio
async def test_red_http_429_retry_after_not_bypassed_by_trigger_reconnect() -> None:
    """Contract: WebSocket HTTP 429 Retry-After blocks bypass via trigger_reconnect.

    Defect caught: Pre-fix SignalRMarketHub treats HTTP 429 as a generic failure and lets
    trigger_reconnect() immediately dial a new socket, bypassing Retry-After: 45.
    """
    settings = Settings(
        signalr_reconnect_initial_delay_sec=5.0,
        signalr_reconnect_max_delay_sec=30.0,
    )
    dial_attempts: list[float] = []
    first_dial = asyncio.Event()

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        dial_attempts.append(datetime.now(UTC).timestamp())
        first_dial.set()
        resp = websockets.http11.Response(
            429,
            "Too Many Requests",
            websockets.datastructures.Headers([("Retry-After", "45")]),
        )
        raise websockets.exceptions.InvalidStatus(resp)

    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-429-test"),
        ws_factory=ws_factory,
        contracts=[CID_MES],
    )
    hub.start()
    try:
        await asyncio.wait_for(first_dial.wait(), timeout=2.0)
        await asyncio.sleep(0.05)
        await hub.trigger_reconnect()
        await asyncio.sleep(0.15)

        assert len(dial_attempts) == 1, (
            f"trigger_reconnect() bypassed HTTP 429 Retry-After: 45 ({len(dial_attempts)} dials)"
        )
    finally:
        await hub.stop()


# ---------------------------------------------------------------------------
# Config Validation & Ordering Tests (DR-002, DR-003)
# ---------------------------------------------------------------------------


def test_config_signalr_lifecycle_bounds_and_ordering() -> None:
    """Contract: Settings enforces finite positive SignalR lifecycle bounds and ordering.

    Defect caught: NaN/Inf/negative or misordered cooldown/retry thresholds passing validation.
    """
    defaults = Settings()
    assert defaults.signalr_replaced_reconnect_delay_sec == 5.0
    assert defaults.signalr_replaced_max_retries == 3
    assert defaults.signalr_healthy_reset_sec == 60.0
    assert defaults.signalr_429_cooldown_sec == 30.0
    assert defaults.signalr_429_max_cooldown_sec == 300.0
    assert defaults.signalr_429_pause_threshold_sec == 300.0
    assert defaults.signalr_teardown_close_timeout_sec == 2.0

    with pytest.raises(ValidationError):
        Settings(signalr_replaced_reconnect_delay_sec=float("nan"))
    with pytest.raises(ValidationError):
        Settings(signalr_429_cooldown_sec=float("inf"))
    with pytest.raises(ValidationError):
        Settings(
            signalr_reconnect_initial_delay_sec=10.0,
            signalr_reconnect_max_delay_sec=5.0,
        )
    with pytest.raises(ValidationError):
        Settings(
            signalr_replaced_reconnect_delay_sec=10.0,
            signalr_reconnect_max_delay_sec=5.0,
        )
    with pytest.raises(ValidationError):
        Settings(
            signalr_reconnect_initial_delay_sec=1.0,
            signalr_reconnect_max_delay_sec=2.0,
        )
    with pytest.raises(ValidationError):
        Settings(
            signalr_429_cooldown_sec=120.0,
            signalr_429_max_cooldown_sec=60.0,
        )
    with pytest.raises(ValidationError):
        Settings(
            signalr_429_max_cooldown_sec=400.0,
            signalr_429_pause_threshold_sec=300.0,
        )


# ---------------------------------------------------------------------------
# V1: 4-Phase MarketHub Lifecycle Classification & Wire-Schema Boundary
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_v1_batched_handshake_trailing_frames_order_and_terminal_halt() -> None:
    """Contract: handshake_frames[1:] processes in exact order and halts on terminal frame.

    Defect caught: Dropping batched trailing frames after {} or emitting SignalRConnectedEvent
    when GatewayMarketDataReplaced / GatewayLogout / type==7 arrives in handshake batch.
    """
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.05,
        signalr_reconnect_max_delay_sec=0.2,
        signalr_replaced_reconnect_delay_sec=0.2,
    )

    class _BatchedHandshakeTransport(_MockSignalRTransport):
        def __init__(self, frames_after_handshake: list[dict[str, Any]]) -> None:
            super().__init__()
            self._extra = frames_after_handshake

        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        batch = [{}] + self._extra
                        raw = "".join(
                            json.dumps(item) + SIGNALR_RECORD_SEPARATOR for item in batch
                        )
                        await self.incoming.put(raw)
                    elif (
                        frame.get("target")
                        in {"SubscribeContractQuotes", "SubscribeContractTrades"}
                        and frame.get("invocationId") is not None
                    ):
                        comp = {"type": 3, "invocationId": frame["invocationId"]}
                        await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    # Case A: trailing tick + GatewayMarketDataReplaced -> never connects, emits typed disconnect
    events_a: list[SignalREvent] = []
    disc_a = asyncio.Event()
    tick_frame = {
        "type": 1,
        "target": "GatewayTrade",
        "arguments": [
            CID_MES,
            {
                "price": 5950.0,
                "volume": 2.0,
                "timestamp": "2026-11-10T14:00:05Z",
            },
        ],
    }

    async def on_evt_a(evt: SignalREvent) -> None:
        events_a.append(evt)
        if isinstance(evt, SignalRDisconnectedEvent):
            disc_a.set()

    ws_a = _BatchedHandshakeTransport(
        [
            tick_frame,
            {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": ["dup"]},
        ]
    )
    hub_a = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-batch-a"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_a),
        on_event=on_evt_a,
        contracts=[CID_MES],
    )
    hub_a.start()
    try:
        await asyncio.wait_for(disc_a.wait(), timeout=2.0)
    finally:
        await hub_a.stop()

    assert not any(isinstance(e, SignalRConnectedEvent) for e in events_a)
    assert not any(isinstance(e, SignalRTickEvent) for e in events_a)
    discs = [e for e in events_a if isinstance(e, SignalRDisconnectedEvent)]
    assert len(discs) >= 1
    assert discs[0].was_connected is False
    assert discs[0].code == "market_data_replaced"

    # Case B: trailing valid tick without terminal frame -> Connected BEFORE trailing tick
    events_b: list[SignalREvent] = []
    tick_seen_b = asyncio.Event()

    async def on_evt_b(evt: SignalREvent) -> None:
        events_b.append(evt)
        if isinstance(evt, SignalRTickEvent):
            tick_seen_b.set()

    ws_b = _BatchedHandshakeTransport([tick_frame])
    hub_b = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-batch-b"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_b),
        on_event=on_evt_b,
        contracts=[CID_MES],
    )
    hub_b.start()
    try:
        await asyncio.wait_for(tick_seen_b.wait(), timeout=2.0)
    finally:
        await hub_b.stop()

    conn_idx = next(i for i, e in enumerate(events_b) if isinstance(e, SignalRConnectedEvent))
    tick_idx = next(i for i, e in enumerate(events_b) if isinstance(e, SignalRTickEvent))
    assert conn_idx < tick_idx


@pytest.mark.asyncio
async def test_v1_preconnect_ack_and_tracked_type3_completions() -> None:
    """Contract: Pre-connect ACK and tracked type==3 classify MarketDataSessionReplaced=4
    and reject unexpected non-null non-success results while ignoring untracked type==3.

    Defect caught: Missing MarketDataSessionReplaced=4 recognition, swallowing bad completion
    results, or misclassifying untracked type==3 completions.
    """
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.05,
        signalr_reconnect_max_delay_sec=0.2,
        signalr_replaced_reconnect_delay_sec=0.2,
    )

    class _CustomAckTransport(_MockSignalRTransport):
        def __init__(self, first_sub_result: Any, *, send_untracked_4: bool = False) -> None:
            super().__init__()
            self._first_sub_result = first_sub_result
            self._send_untracked_4 = send_untracked_4
            self._sub_count = 0

        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)
                    elif (
                        frame.get("target")
                        in {"SubscribeContractQuotes", "SubscribeContractTrades"}
                        and frame.get("invocationId") is not None
                    ):
                        self._sub_count += 1
                        if self._send_untracked_4 and self._sub_count == 1:
                            await self.incoming.put(
                                json.dumps({"type": 3, "invocationId": "99999", "result": 4})
                                + SIGNALR_RECORD_SEPARATOR
                            )
                        comp: dict[str, Any] = {
                            "type": 3,
                            "invocationId": frame["invocationId"],
                        }
                        if self._sub_count == 1 and self._first_sub_result is not None:
                            comp["result"] = self._first_sub_result
                        await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    for variant in (4, "MarketDataSessionReplaced", {"errorCode": 4}, {"code": 4}):
        events: list[SignalREvent] = []
        disc = asyncio.Event()

        async def on_evt(
            evt: SignalREvent,
            ev_list: list[SignalREvent] = events,
            d: asyncio.Event = disc,
        ) -> None:
            ev_list.append(evt)
            if isinstance(evt, SignalRDisconnectedEvent):
                d.set()

        ws = _CustomAckTransport(variant)
        hub = SignalRMarketHub(
            settings,
            token_provider=lambda: asyncio.sleep(0, result="jwt-v1-ack"),
            ws_factory=lambda _u, _h, w=ws: asyncio.sleep(0, result=w),
            on_event=on_evt,
            contracts=[CID_MES],
        )
        hub.start()
        try:
            await asyncio.wait_for(disc.wait(), timeout=2.0)
        finally:
            await hub.stop()

        assert not any(isinstance(e, SignalRConnectedEvent) for e in events)
        discs = [e for e in events if isinstance(e, SignalRDisconnectedEvent)]
        assert discs[0].code == "market_data_replaced"
        assert discs[0].was_connected is False

    # Untracked type==3 result=4 must NOT fail or classify as market_data_replaced;
    # normal result={"success": True} must connect cleanly.
    events_ok: list[SignalREvent] = []
    conn_ok = asyncio.Event()

    async def on_evt_ok(evt: SignalREvent) -> None:
        events_ok.append(evt)
        if isinstance(evt, SignalRConnectedEvent):
            conn_ok.set()

    ws_ok = _CustomAckTransport({"success": True}, send_untracked_4=True)
    hub_ok = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-v1-untracked"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_ok),
        on_event=on_evt_ok,
        contracts=[CID_MES],
    )
    hub_ok.start()
    try:
        await asyncio.wait_for(conn_ok.wait(), timeout=2.0)
        assert hub_ok.is_connected is True
    finally:
        await hub_ok.stop()

    # Unexpected non-null non-success result must fail cleanly with ConnectionError.
    events_err: list[SignalREvent] = []
    err_seen = asyncio.Event()

    async def on_evt_err(evt: SignalREvent) -> None:
        events_err.append(evt)
        if isinstance(evt, SignalRErrorEvent):
            err_seen.set()

    ws_err = _CustomAckTransport({"success": False, "errorCode": 99})
    hub_err = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-v1-badres"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_err),
        on_event=on_evt_err,
        contracts=[CID_MES],
    )
    hub_err.start()
    try:
        await asyncio.wait_for(err_seen.wait(), timeout=2.0)
    finally:
        await hub_err.stop()

    assert not any(isinstance(e, SignalRConnectedEvent) for e in events_err)
    assert any(
        isinstance(e, SignalRErrorEvent) and "Unexpected SignalR completion result" in e.message
        for e in events_err
    )


# ---------------------------------------------------------------------------
# V2: Replacement Option B, Healthy Reset, HTTP 429, BV-01 & POST /api/feed/resume
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_v2_replacement_option_b_healthy_reset_and_pause() -> None:
    """Contract: 3 replacement retries back off; 4th pauses; reset requires >=60s AND >=1 tick.

    Defect caught: Infinite replacement ping-pong loop, resetting counter without valid tick or
    before 60s, or automatic trigger_reconnect()/start() clearing _pause_reason.
    """
    mono_offset = [0.0]
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.02,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.02,
        signalr_replaced_max_retries=3,
        signalr_healthy_reset_sec=60.0,
    )
    transports: list[_MockSignalRTransport] = []
    events: list[SignalREvent] = []
    conn_event = asyncio.Event()

    async def ws_factory(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        t = _MockSignalRTransport()
        transports.append(t)
        return t

    async def on_evt(evt: SignalREvent) -> None:
        events.append(evt)
        if isinstance(evt, SignalRConnectedEvent):
            conn_event.set()

    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-optb"),
        ws_factory=ws_factory,
        on_event=on_evt,
        contracts=[CID_MES],
        monotonic_clock=lambda: time.monotonic() + mono_offset[0],
    )
    hub.start()
    try:
        # Session 1 gets replaced immediately -> _consecutive_replaced_count becomes 1 (> 0).
        await asyncio.wait_for(conn_event.wait(), timeout=2.0)
        conn_event.clear()
        await transports[-1].push_frame(
            {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": ["r0"]}
        )
        await asyncio.wait_for(conn_event.wait(), timeout=2.0)
        assert hub.consecutive_replaced_count == 1

        # Session 2 stays >=60s WITHOUT any tick -> replacement count MUST NOT reset (1 -> 2).
        conn_event.clear()
        mono_offset[0] += 70.0
        await transports[-1].push_frame(
            {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": ["r1"]}
        )
        await asyncio.wait_for(conn_event.wait(), timeout=2.0)
        assert hub.consecutive_replaced_count == 2

        # Session 3 gets a valid tick and stays >=60s -> next replacement resets (2 -> 0 -> 1).
        conn_event.clear()
        await transports[-1].push_frame(
            {
                "type": 1,
                "target": "GatewayTrade",
                "arguments": [
                    CID_MES,
                    {"price": 5950.0, "volume": 1.0, "timestamp": "2026-11-10T14:01:00Z"},
                ],
            }
        )
        await asyncio.sleep(0.01)
        mono_offset[0] += 65.0
        await transports[-1].push_frame(
            {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": ["r2"]}
        )
        await asyncio.wait_for(conn_event.wait(), timeout=2.0)
        assert hub.consecutive_replaced_count == 1

        # Rapid replacements 2, 3, 4 (<60s) -> 4th enters market_data_replaced_paused!
        for idx in range(2, 5):
            conn_event.clear()
            mono_offset[0] += 1.0
            await transports[-1].push_frame(
                {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": [f"r{idx}"]}
            )
            if idx < 4:
                await asyncio.wait_for(conn_event.wait(), timeout=2.0)

        for _ in range(50):
            if hub.hub_paused:
                break
            await asyncio.sleep(0.01)

        assert hub.hub_paused is True
        assert hub.pause_reason == "market_data_replaced_paused"
        assert hub.contracts == (CID_MES,)
        last_disc = [e for e in events if isinstance(e, SignalRDisconnectedEvent)][-1]
        assert last_disc.will_reconnect is False

        # Automatic paths NEVER clear pause_reason.
        count_before = len(transports)
        await hub.trigger_reconnect()
        hub.start()
        await asyncio.sleep(0.05)
        assert hub.hub_paused is True
        assert hub.pause_reason == "market_data_replaced_paused"
        assert len(transports) == count_before
    finally:
        await hub.stop()


@pytest.mark.asyncio
async def test_v2_bv01_sqlite_conservative_restart_and_uncertain_quarantine(
    tmp_path: Path,
) -> None:
    """Contract: BV-01 commits PENDING/HOLD/CLEAN under synchronous=FULL, replays full HOLD
    duration on restart monotonic clock regardless of wall-clock jumps, and fails closed on
    missing/deleted/corrupt/PENDING rows.

    Defect caught: Wall-clock bypass of 429 cooldown across restart or auto-CLEAN healing
    corrupted/missing/PENDING restriction state.
    """
    db_path = tmp_path / "bv01.db"
    store1 = SqliteStore(db_path)
    store1.initialize()
    res1 = await store1.load_hub_restriction_state()
    assert res1.uncertain is False
    assert res1.state is not None
    assert res1.state.kind == "CLEAN"
    assert res1.state.duration_sec == 0
    assert res1.state.paused is False

    # Persist HOLD(120s, paused=True), then jump wall-clock +10 hours on restart ->
    # full 120s MUST still be replayed on the new process monotonic clock!
    await store1.write_hub_restriction_state(
        kind="HOLD",
        duration_sec=120,
        paused=True,
        reason="HTTP 429 Retry-After=120",
    )
    store1.close()

    store2 = SqliteStore(db_path)
    store2.initialize()
    mono2 = [500.0]
    wall2 = [BASE_T + 36_000]  # +10 hours wall-clock jump!
    settings = Settings(data_dir=tmp_path / "data2", signalr_enabled=True)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-bv01"})
        )
    ) as client:
        auth2 = TopstepAuthService(settings, client)
        await auth2.login("alice", "api-key")
        dial_count = 0

        async def ws_factory(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
            nonlocal dial_count
            dial_count += 1
            return _MockSignalRTransport()

        hub2 = SignalRMarketHub(
            settings,
            auth_service=auth2,
            ws_factory=ws_factory,
            contracts=[CID_MES],
            monotonic_clock=lambda: mono2[0],
        )
        svc2 = LiveFeedService(
            settings,
            auth2,
            object(),
            ParquetStore(settings.data_dir, sqlite_store=store2),
            store2,
            signalr_hub=hub2,
            clock=lambda: wall2[0],
            monotonic_clock=lambda: mono2[0],
        )
        await svc2.set_active_contracts([CID_MES], live_mode=False)
        await svc2.start()
        try:
            snap = svc2.get_status_snapshot()
            assert snap["hub_paused"] is True
            assert snap["pause_reason"] == "rate_limited_paused"
            assert snap["cooldown_remaining_sec"] == 120.0
            assert dial_count == 0
        finally:
            await svc2.stop()
    store2.close()

    # Corrupt/delete/PENDING row on existing DB -> NEVER auto-CLEAN; enters uncertain!
    raw_conn = sqlite3.connect(str(db_path))
    raw_conn.execute(
        "UPDATE hub_restriction_state SET kind = 'PENDING', duration_sec = 0 WHERE id = 1"
    )
    raw_conn.commit()
    raw_conn.close()

    store3 = SqliteStore(db_path)
    store3.initialize()
    res_pending = await store3.load_hub_restriction_state()
    assert res_pending.uncertain is True
    store3.close()

    raw_conn = sqlite3.connect(str(db_path))
    raw_conn.execute("DELETE FROM hub_restriction_state WHERE id = 1")
    raw_conn.commit()
    raw_conn.close()

    store4 = SqliteStore(db_path)
    store4.initialize()
    res_deleted = await store4.load_hub_restriction_state()
    assert res_deleted.uncertain is True
    store4.close()


@pytest.mark.asyncio
async def test_v2_429_retry_after_matrix_and_non429_hold_commit(tmp_path: Path) -> None:
    """Contract: HTTP 429 Retry-After handles >300s pause, 0s floor, malformed fallback, and
    non-429 pre-handshake failure commits HOLD(0, False) (not CLEAN).

    Defect caught: Shortening server delay, committing CLEAN on failed dial, or missing fallback
    on malformed/negative Retry-After.
    """
    cases = [
        ("400", True, 400.0, "rate_limited_paused"),
        ("0", False, 1.0, None),
        ("-5", False, 30.0, None),
        ("not-a-date", False, 30.0, None),
    ]
    for idx, (hdr_val, expect_paused, min_cd, expect_reason) in enumerate(cases):
        sub = tmp_path / f"case_{idx}"
        settings = Settings(
            data_dir=sub / "data",
            signalr_429_cooldown_sec=30.0,
            signalr_429_max_cooldown_sec=300.0,
            signalr_429_pause_threshold_sec=300.0,
        )
        store = SqliteStore(sub / "meta.db")
        store.initialize()
        mono = [1000.0]
        dial_done = asyncio.Event()

        async def ws_factory(
            _u: str,
            _h: dict[str, str],
            hv: str = hdr_val,
            ev: asyncio.Event = dial_done,
        ) -> _MockSignalRTransport:
            ev.set()
            resp = websockets.http11.Response(
                429,
                "Too Many Requests",
                websockets.datastructures.Headers([("Retry-After", hv)]),
            )
            raise websockets.exceptions.InvalidStatus(resp)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-429m"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                contracts=[CID_MES],
                monotonic_clock=lambda m=mono: m[0],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
                monotonic_clock=lambda m=mono: m[0],
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                await asyncio.wait_for(dial_done.wait(), timeout=2.0)
                loaded = await store.load_hub_restriction_state()
                for _ in range(50):
                    loaded = await store.load_hub_restriction_state()
                    if (
                        hub.cooldown_remaining_sec > 0.0
                        and loaded.state is not None
                        and loaded.state.kind == "HOLD"
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert hub.hub_paused is expect_paused
                assert hub.pause_reason == expect_reason
                assert hub.cooldown_remaining_sec >= min_cd
                assert loaded.state is not None
                assert loaded.state.kind == "HOLD"
                assert loaded.state.duration_sec >= int(min_cd)
                assert loaded.state.paused is expect_paused
            finally:
                await svc.stop()
        store.close()

    # Non-429 pre-handshake failure commits HOLD(0, False), NOT CLEAN.
    sub_err = tmp_path / "non429"
    settings_err = Settings(data_dir=sub_err / "data")
    store_err = SqliteStore(sub_err / "meta.db")
    store_err.initialize()
    dial_err = asyncio.Event()

    async def ws_fail(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        dial_err.set()
        raise ConnectionError("tcp refused")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-non429"})
        )
    ) as client:
        auth = TopstepAuthService(settings_err, client)
        await auth.login("alice", "api-key")
        hub = SignalRMarketHub(
            settings_err,
            auth_service=auth,
            ws_factory=ws_fail,
            contracts=[CID_MES],
        )
        svc = LiveFeedService(
            settings_err,
            auth,
            object(),
            ParquetStore(settings_err.data_dir, sqlite_store=store_err),
            store_err,
            signalr_hub=hub,
        )
        await svc.set_active_contracts([CID_MES], live_mode=False)
        await svc.start()
        try:
            await asyncio.wait_for(dial_err.wait(), timeout=2.0)
            for _ in range(50):
                st = await store_err.load_hub_restriction_state()
                if st.state is not None and st.state.kind == "HOLD":
                    break
                await asyncio.sleep(0.01)
            st = await store_err.load_hub_restriction_state()
            assert st.state is not None
            assert st.state.kind == "HOLD"
            assert st.state.duration_sec == 0
            assert st.state.paused is False
        finally:
            await svc.stop()
    store_err.close()


@pytest.mark.asyncio
async def test_v2_post_feed_resume_production_barriers_and_serialization(tmp_path: Path) -> None:
    """Contract: POST /api/feed/resume works in production with CSRF, is idempotent when
    unpaused, enforces 409/429 barriers, commits HOLD(0, False) on rate_limited_paused,
    and serializes against disconnect without leaking credentials.

    Defect caught: Dev-only gate blocking production resume, missing barrier denials,
    resetting unpaused cooldowns, or deadlocking with disconnect.
    """
    settings = Settings(
        app_env="production",
        app_password_hash=TEST_PW_HASH,
        app_session_secret="session-secret-v2-test",
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        topstepx_api_key="super-secret-topstep-key-999",
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-resume-secret"})
        )
    )
    app = create_app(settings=settings, http_client=upstream)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                # Requires session + CSRF
                assert (await client.post("/api/feed/resume")).status_code == 401
                login_resp = await client.post("/api/auth/login", json={"password": TEST_PW})
                assert login_resp.status_code == 200
                csrf = login_resp.json()["csrf_token"]
                assert (await client.post("/api/feed/resume")).status_code == 403

                # Unpaused -> idempotent 200 resumed=False
                r_unpaused = await client.post(
                    "/api/feed/resume",
                    headers={"X-CSRF-Token": csrf},
                )
                assert r_unpaused.status_code == 200
                assert r_unpaused.json()["resumed"] is False
                assert r_unpaused.json()["reason"] == "not_paused"

                svc: LiveFeedService = app.state.live_feed_service
                auth: TopstepAuthService = app.state.topstep_auth
                await auth.login("alice", "super-secret-topstep-key-999")

                # Barrier 1: disconnect_in_progress (409)
                svc._stopping = True
                r_disc = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_disc.status_code == 409
                assert "disconnect_in_progress" in r_disc.json()["detail"]
                svc._stopping = False

                # Barrier 2: transport_teardown_unresolved (409)
                svc._transport_unverified = True
                r_unver = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_unver.status_code == 409
                assert "transport_teardown_unresolved" in r_unver.json()["detail"]
                svc._transport_unverified = False

                # Barrier 3: provider_restriction_uncertain (429)
                svc._provider_restriction_uncertain = True
                r_uncert = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_uncert.status_code == 429
                assert "provider_restriction_uncertain" in r_uncert.json()["detail"]
                svc._provider_restriction_uncertain = False

                # Barrier 4: active provider_cooldown_active (429)
                svc._persisted_hub_paused = True
                svc._persisted_pause_reason = "rate_limited_paused"
                svc._rate_limit_cooldown_until_mono = svc._mono_clock() + 120.0
                r_cd = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_cd.status_code == 429
                assert "provider_cooldown_active" in r_cd.json()["detail"]

                # Expired rate_limited_paused -> commits HOLD(0, False) and resumes!
                svc._rate_limit_cooldown_until_mono = svc._mono_clock() - 1.0
                r_ok = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_ok.status_code == 200
                assert r_ok.json()["resumed"] is True
                st_after = await app.state.sqlite_store.load_hub_restriction_state()
                assert st_after.state is not None
                assert st_after.state.kind == "HOLD"
                assert st_after.state.duration_sec == 0
                assert st_after.state.paused is False

                # Barrier 5: auth_unavailable (409) after disconnect
                svc._persisted_hub_paused = True
                svc._persisted_pause_reason = "market_data_replaced_paused"
                r_disconn, r_res = await asyncio.gather(
                    client.post("/api/disconnect", headers={"X-CSRF-Token": csrf}),
                    client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf}),
                )
                assert r_disconn.status_code == 200
                assert r_res.status_code in {200, 409}
                assert "super-secret-topstep-key-999" not in r_res.text
                assert "jwt-resume-secret" not in r_res.text

                # Calling resume now while disconnected returns 409 auth_unavailable
                svc._persisted_hub_paused = True
                svc._persisted_pause_reason = "market_data_replaced_paused"
                svc._stopping = False
                r_noauth = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_noauth.status_code == 409
                assert "auth_unavailable" in r_noauth.json()["detail"]
    finally:
        await upstream.aclose()


# ---------------------------------------------------------------------------
# V3: BV-02 Verified Teardown, FCA-01/02 Retiring Generation, F03 & Stress
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_v3_bv02_unverified_is_closing_only_and_abort_teardown(tmp_path: Path) -> None:
    """Contract: _close_transport requires State.CLOSED (is_closing() alone is insufficient),
    invokes transport.abort() on hang, and finalizes barriers BEFORE SignalRTeardownEvent.

    Defect caught: Treating is_closing() as closed or allowing reconnects after unverified close.
    """
    from app.topstep.signalr_hub import SignalRTeardownEvent

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_teardown_close_timeout_sec=0.05,
    )
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()

    class _FakeInnerTransport:
        def __init__(self, *, close_on_abort: bool) -> None:
            self.aborted = False
            self._close_on_abort = close_on_abort

        def is_closing(self) -> bool:
            return True

        def abort(self) -> None:
            self.aborted = True
            if self._close_on_abort and self_ws is not None:
                self_ws.state = WsProtocolState.CLOSED

    self_ws: Any = None

    class _StuckClosingWs(_MockSignalRTransport):
        def __init__(self, *, close_on_abort: bool) -> None:
            super().__init__()
            self.state = WsProtocolState.CLOSING
            self.transport = _FakeInnerTransport(close_on_abort=close_on_abort)

        async def close(self) -> None:
            # Close returns while state remains State.CLOSING (never State.CLOSED)
            self.closed = True
            await self.incoming.put(ConnectionError("closing"))

    events_seen: list[SignalREvent] = []
    barrier_seen_during_teardown = {"flag": False}
    teardown_evt_seen = asyncio.Event()

    def on_evt_sync(evt: SignalREvent) -> None:
        svc.handle_hub_event(evt)
        events_seen.append(evt)
        if isinstance(evt, SignalRTeardownEvent):
            barrier_seen_during_teardown["flag"] = (
                hub.transport_unverified and hub.hub_paused
            )
            teardown_evt_seen.set()

    ws_unverified = _StuckClosingWs(close_on_abort=False)
    self_ws = ws_unverified
    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-unver"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_unverified),
        on_event=on_evt_sync,
        contracts=[CID_MES],
    )
    svc = LiveFeedService(
        settings,
        TopstepAuthService(
            settings,
            httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-unver"})
                )
            ),
        ),
        object(),
        ParquetStore(settings.data_dir, sqlite_store=store),
        store,
        signalr_hub=hub,
    )
    hub._on_event = on_evt_sync
    await svc._auth.login("alice", "api-key")
    await svc.set_active_contracts([CID_MES], live_mode=False)
    await svc.start()
    try:
        for _ in range(50):
            if hub.is_connected:
                break
            await asyncio.sleep(0.01)
        assert hub.is_connected is True

        await ws_unverified.drop(ConnectionError("half-open drop"))
        await asyncio.wait_for(teardown_evt_seen.wait(), timeout=2.0)

        assert ws_unverified.transport.aborted is True
        assert barrier_seen_during_teardown["flag"] is True
        assert svc._transport_unverified is True
        assert svc.feed_state == "DISCONNECTED"
        snap = svc.get_status_snapshot()
        assert snap["hub_paused"] is True
        assert snap["pause_reason"] == "transport_teardown_unresolved"
        assert snap["disconnect_code"] == "transport_teardown_unresolved"
    finally:
        await svc.stop()
        store.close()


@pytest.mark.asyncio
async def test_v3_fca_retiring_generation_isolation_and_f03_per_contract_alerts(
    tmp_path: Path,
) -> None:
    """Contract: FCA-01/02 rejects session_id<=0 teardowns, ignores duplicate/post-stop
    disconnects, isolates synthetic session_id==0 events, and preserves per-contract LIVE alerts
    under aggregate DEGRADED.

    Defect caught: Zero-gen teardown mutating state, duplicate disconnect bumping _generation,
    or stop() dropping final teardown.
    """
    from app.topstep.signalr_hub import SignalRTeardownEvent

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-fca"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc.register_contract(CID_MES, live_mode=False)
            svc.register_contract(CID_MNQ, live_mode=False)

            # Idle stop fabricates no session
            await svc.stop()
            assert svc._hub_next_session_id == 0
            svc._stopping = False

            # Legacy synthetic compatibility works when owner is None and last_final == 0
            svc.handle_hub_event(
                SignalRConnectedEvent(
                    contracts=(CID_MES, CID_MNQ),
                    live_mode=False,
                    connected_monotonic=10.0,
                )
            )
            svc._contracts[CID_MES].state = "LIVE"
            svc._contracts[CID_MNQ].state = "DEGRADED"
            svc._recompute_aggregate_state()
            assert svc.feed_state == "DEGRADED"
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is False

            # session_id <= 0 teardown rejected with zero mutation
            svc.handle_hub_event(
                SignalRTeardownEvent(
                    session_id=0,
                    confirmed_closed=False,
                    pause_reason="transport_teardown_unresolved",
                )
            )
            assert svc._transport_unverified is False
            assert svc._hub_session_last_final == 0

            # Allocate real session owner=1; duplicate SignalRDisconnectedEvent(1) is a no-op
            s1 = svc._allocate_hub_session()
            assert s1 == 1
            svc.handle_hub_event(
                SignalRDisconnectedEvent("first drop", True, 20.0, session_id=1, code="drop")
            )
            gen_after_first = svc._generation
            svc.handle_hub_event(
                SignalRDisconnectedEvent("dup drop", True, 21.0, session_id=1, code="drop")
            )
            assert svc._generation == gen_after_first

            # Synthetic session_id=0 disconnect is rejected once real session is active
            svc.handle_hub_event(SignalRDisconnectedEvent("stale synthetic", True, 22.0))
            assert svc._last_disconnect_code == "drop"

            # Finalize teardown while _stopping=True -> accepted exactly once
            svc._stopping = True
            svc.handle_hub_event(
                SignalRTeardownEvent(session_id=1, confirmed_closed=True)
            )
            assert svc._hub_session_last_final == 1
            assert svc._hub_session_owner is None
            assert svc._hub_session_retiring is None
    finally:
        store.close()


@pytest.mark.asyncio
async def test_v3_100_transition_stress_single_open_transport(tmp_path: Path) -> None:
    """Contract: Across 100 rapid lifecycle transitions (connect, drop, GatewayMarketDataReplaced,
    GatewayLogout, stop, resume), active open transports never exceed 1.

    Defect caught: Concurrent/overlapping SignalR sessions leaking >1 open WebSocket.
    """
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.005,
        signalr_reconnect_max_delay_sec=0.01,
        signalr_replaced_reconnect_delay_sec=0.005,
        signalr_replaced_max_retries=2,
        signalr_teardown_close_timeout_sec=0.5,
    )
    store = SqliteStore(tmp_path / "stress.db")
    store.initialize()
    open_transports = {"current": 0, "max": 0, "total": 0}
    transports: list[_MockSignalRTransport] = []

    class _TrackedTransport(_MockSignalRTransport):
        def __init__(self) -> None:
            super().__init__()
            open_transports["total"] += 1
            open_transports["current"] += 1
            open_transports["max"] = max(open_transports["max"], open_transports["current"])

        async def close(self) -> None:
            if not self.closed:
                open_transports["current"] -= 1
            await super().close()

    async def ws_factory(_u: str, _h: dict[str, str]) -> _TrackedTransport:
        t = _TrackedTransport()
        transports.append(t)
        return t

    async def http_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-stress"})
        if req.url.path == "/api/History/retrieveBars":
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404)

    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(http_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
                scanner_enabled=False,
                recovery_timeframes=("1m",),
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                for step in range(100):
                    for _ in range(40):
                        if hub.is_connected or hub.hub_paused:
                            break
                        await asyncio.sleep(0.002)
                    if hub.hub_paused:
                        await svc.resume_feed()
                        continue
                    mode = step % 4
                    if mode == 0 and transports:
                        await transports[-1].push_frame(
                            {"type": 1, "target": "GatewayMarketDataReplaced", "arguments": ["r"]}
                        )
                    elif mode == 1 and transports:
                        await transports[-1].push_frame(
                            {"type": 1, "target": "GatewayLogout", "arguments": ["out"]}
                        )
                    elif mode == 2:
                        await hub.trigger_reconnect()
                    else:
                        if transports:
                            await transports[-1].incoming.put(ConnectionError("drop"))
                    await asyncio.sleep(0.003)
                assert open_transports["total"] >= 10
                assert open_transports["max"] <= 1
            finally:
                await svc.stop()
                assert open_transports["current"] == 0
    finally:
        store.close()


# ---------------------------------------------------------------------------
# V4: Single-Flight Auth Authority
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_v4_single_flight_auth_shield_epoch_and_terminal_halts() -> None:
    """Contract: Concurrent recover_session/ensure_token calls execute exactly 1 loginKey per
    epoch; cancelling 1 waiter does not abort siblings; disconnect/login preempt cleanly;
    digest/epoch-fenced invalidate_token never flips _reauth_allowed False->True.

    Defect caught: Duplicate /api/Auth/loginKey stampede, waiter cancel killing siblings, or
    stale logout invalidating newly recovered JWT.
    """
    from app.topstep.errors import AuthBackoffError

    settings = Settings(upstream_max_retries=0)
    login_calls = 0
    in_login = asyncio.Event()
    release_login = asyncio.Event()
    mode = ["ok"]

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal login_calls
        if request.url.path != "/api/Auth/loginKey":
            return httpx.Response(404)
        login_calls += 1
        if login_calls >= 2 and mode[0] == "gated":
            in_login.set()
            await asyncio.wait_for(release_login.wait(), timeout=2.0)
        if mode[0] == "401":
            return httpx.Response(401, json={"errorMessage": "revoked"})
        if mode[0] == "429":
            return httpx.Response(
                429,
                headers={"Retry-After": "15"},
                json={"errorMessage": "rate limit"},
            )
        return httpx.Response(200, json={"success": True, "token": f"jwt-epoch-{login_calls}"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key")
        d1 = auth.current_token_digest
        e1 = auth.auth_epoch

        # Mismatched digest or epoch is a no-op
        assert auth.invalidate_token(expected_digest="wrong-digest") is False
        assert auth.invalidate_token(expected_epoch=e1 + 99) is False
        assert auth.is_connected is True

        # Concurrent recovery + 1 cancelled waiter -> single loginKey call
        mode[0] = "gated"
        auth.invalidate_token(expected_digest=d1, expected_epoch=e1)
        w1 = asyncio.create_task(auth.recover_session())
        w2 = asyncio.create_task(auth.ensure_token())
        w3 = asyncio.create_task(auth.recover_session())
        await asyncio.wait_for(in_login.wait(), timeout=2.0)
        w1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await w1
        release_login.set()
        t2, t3 = await asyncio.gather(w2, w3)
        assert t2 == "jwt-epoch-2" and t3 == "jwt-epoch-2"
        assert login_calls == 2

        # disconnect() increments epoch, sets _reauth_allowed=False, and invalidation stays False
        await auth.disconnect()
        assert auth.reauth_allowed is False
        assert auth.can_retry_login is False
        assert auth.invalidate_token() is False
        assert auth.reauth_allowed is False

        # HTTP 429 on /api/Auth/loginKey enforces AuthBackoffError
        mode[0] = "ok"
        await auth.login("alice", "api-key")
        d_ok = auth.current_token_digest
        auth.invalidate_token(expected_digest=d_ok)
        mode[0] = "429"
        with pytest.raises(AuthBackoffError) as exc_info:
            await auth.recover_session()
        assert exc_info.value.retry_after_sec >= 14.0

        # Terminal 401 disables retries
        auth._auth_backoff_until_mono = None
        mode[0] = "401"
        with pytest.raises(TopstepAuthError):
            await auth.recover_session()
        assert auth.can_retry_login is False

    # KeyRotationRequiredError halts retries
    stale_date = (datetime.now(UTC) - timedelta(days=40)).date().isoformat()
    rot_settings = Settings(
        topstepx_key_updated_at=stale_date,
        key_rotation_days=30,
        key_rotation_enforce=True,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        rot_auth = TopstepAuthService(rot_settings, client)
        with pytest.raises(KeyRotationRequiredError):
            await rot_auth.login("alice", "api-key")
        assert rot_auth.can_retry_login is False


# ---------------------------------------------------------------------------
# V5: REST 401 Single-Retry Under Total Deadline
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_v5_rest_401_single_retry_and_redaction() -> None:
    """Contract: TopstepRestClient performs at most 1 bounded 401 auth recovery independent of
    upstream_max_retries (0 or 2, including last-attempt 401), never loops on repeated 401,
    enforces upstream_total_timeout_sec, and redacts secrets.

    Defect caught: Skipping 401 recovery when upstream_max_retries=0 or on last attempt,
    looping indefinitely on repeated 401, or leaking JWT in error message.
    """
    # Case 1: upstream_max_retries=0 -> 401 recovers once and succeeds with new Bearer header
    seq: list[int] = [401, 200]
    login_n = 0
    rest_n = 0
    seen_auth_headers: list[str | None] = []

    async def handler1(req: httpx.Request) -> httpx.Response:
        nonlocal login_n, rest_n
        if req.url.path == "/api/Auth/loginKey":
            login_n += 1
            return httpx.Response(200, json={"success": True, "token": f"jwt-r-{login_n}"})
        if req.url.path == "/api/Contract/search":
            seen_auth_headers.append(req.headers.get("Authorization"))
            status_code = seq[min(rest_n, len(seq) - 1)]
            rest_n += 1
            if status_code == 401:
                return httpx.Response(401, text=f"Unauthorized bearer jwt-r-{max(login_n, 1)}")
            if status_code >= 400:
                return httpx.Response(status_code, json={"errorMessage": f"HTTP {status_code}"})
            return httpx.Response(200, json={"success": True, "contracts": [{"id": CID_MES}]})
        return httpx.Response(404)

    s0 = Settings(upstream_max_retries=0, upstream_total_timeout_sec=2.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler1)) as client:
        auth = TopstepAuthService(s0, client)
        await auth.login("alice", "api-key")
        rest = TopstepRestClient(s0, auth, client)
        contracts = await rest.search_contracts("MES", live=False)
        assert contracts == [{"id": CID_MES}]
        assert login_n == 2
        assert rest_n == 2
        assert seen_auth_headers == ["Bearer jwt-r-1", "Bearer jwt-r-2"]

    # Case 2: upstream_max_retries=2 with [503, 503, 401, 200] (last-attempt 401)
    seq = [503, 503, 401, 200]
    login_n = 0
    rest_n = 0
    s2 = Settings(upstream_max_retries=2, upstream_total_timeout_sec=2.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler1)) as client:
        auth = TopstepAuthService(s2, client)
        await auth.login("alice", "api-key")
        rest = TopstepRestClient(s2, auth, client)
        contracts = await rest.search_contracts("MES", live=False)
        assert contracts == [{"id": CID_MES}]
        assert login_n == 2
        assert rest_n == 4

    # Case 3: repeated 401 -> stops after 1 recovery and redacts JWT
    seq = [401, 401, 401]
    login_n = 0
    rest_n = 0
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler1)) as client:
        auth = TopstepAuthService(s2, client)
        await auth.login("alice", "api-key")
        rest = TopstepRestClient(s2, auth, client)
        with pytest.raises(UpstreamHTTPError) as exc_info:
            await rest.search_contracts("MES", live=False)
        assert exc_info.value.status_code == 401
        assert "jwt-r-1" not in str(exc_info.value)
        assert "jwt-r-2" not in str(exc_info.value)
        assert login_n == 2
        assert rest_n == 2

    # Case 4: slow auth recovery bounded by single upstream_total_timeout_sec
    async def slow_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/Auth/loginKey":
            if login_n > 0:
                await asyncio.sleep(0.5)
            return httpx.Response(200, json={"success": True, "token": "jwt-slow"})
        return httpx.Response(401, text="expired")

    login_n = 0
    s_fast = Settings(upstream_max_retries=0, upstream_total_timeout_sec=0.1)
    async with httpx.AsyncClient(transport=httpx.MockTransport(slow_handler)) as client:
        auth = TopstepAuthService(s_fast, client)
        await auth.login("alice", "api-key")
        login_n = 1
        rest = TopstepRestClient(s_fast, auth, client)
        with pytest.raises(UpstreamTimeoutError):
            await rest.search_contracts("MES", live=False)


@pytest.mark.asyncio
async def test_v3_status_keys_collision_free_and_redacted(tmp_path: Path) -> None:
    """Contract: /api/status exposes collision-free MarketHub keys without overwriting auth
    last_error or leaking secrets.

    Defect caught: LiveFeedService last_error colliding with TopstepAuthService last_error.
    """
    settings = Settings(
        app_env="production",
        app_password_hash=TEST_PW_HASH,
        app_session_secret="session-secret-status-test",
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        topstepx_api_key="secret-key-status-xyz",
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-status-xyz"})
        )
    )
    app = create_app(settings=settings, http_client=upstream)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                login_resp = await client.post("/api/auth/login", json={"password": TEST_PW})
                assert login_resp.status_code == 200
                auth: TopstepAuthService = app.state.topstep_auth
                svc: LiveFeedService = app.state.live_feed_service
                auth._last_error = "auth error token"
                svc._last_error = "feed error secret-key-status-xyz"
                svc._last_disconnect_code = "market_data_replaced"
                svc._persisted_hub_paused = True
                svc._persisted_pause_reason = "market_data_replaced_paused"

                status_resp = await client.get("/api/status")
                assert status_resp.status_code == 200
                body = status_resp.json()
                assert body["last_error"] == "auth error token"
                assert "feed error" in body["feed_last_error"]
                assert "secret-key-status-xyz" not in body["feed_last_error"]
                assert body["disconnect_code"] == "market_data_replaced"
                assert body["hub_paused"] is True
                assert body["pause_reason"] == "market_data_replaced_paused"
                assert body["cooldown_remaining_sec"] >= 0.0
    finally:
        await upstream.aclose()


# ---------------------------------------------------------------------------
# Review P1/P2 Regression Coverage
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_p1_01_02_429_end_to_end_restart_and_resume_plus_cancelled_hold_failure(
    tmp_path: Path,
) -> None:
    """End-to-end HTTP 429 pause -> restart -> resume, and cancelled HOLD fail-closed."""
    db_path = tmp_path / "p1_01_02.db"
    store1 = SqliteStore(db_path)
    store1.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    mono1 = [100.0]
    dial_count = 0

    async def ws_429(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        headers = websockets.datastructures.Headers([("Retry-After", "600")])
        resp = websockets.http11.Response(429, "Too Many Requests", headers)
        raise websockets.exceptions.InvalidStatus(resp)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-429-e2e"})
        )
    ) as client:
        auth1 = TopstepAuthService(settings, client)
        await auth1.login("alice", "api-key")
        hub1 = SignalRMarketHub(
            settings,
            auth_service=auth1,
            ws_factory=ws_429,
            contracts=[CID_MES],
            monotonic_clock=lambda: mono1[0],
        )
        svc1 = LiveFeedService(
            settings,
            auth1,
            object(),
            ParquetStore(settings.data_dir, sqlite_store=store1),
            store1,
            signalr_hub=hub1,
            monotonic_clock=lambda: mono1[0],
        )
        await svc1.set_active_contracts([CID_MES], live_mode=False)
        await svc1.start()
        try:
            for _ in range(100):
                if svc1.get_status_snapshot()["hub_paused"]:
                    break
                await asyncio.sleep(0.01)
            snap1 = svc1.get_status_snapshot()
            assert snap1["hub_paused"] is True
            assert snap1["pause_reason"] == "rate_limited_paused"
            assert snap1["cooldown_remaining_sec"] > 0.0
            assert dial_count == 1
        finally:
            await svc1.stop()
    store1.close()

    # Restart on fresh DB reader: admission MUST stay paused without dialing, then resume() clears.
    store2 = SqliteStore(db_path)
    store2.initialize()
    mono2 = [200.0]
    dial2 = 0

    async def ws_ok(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial2
        dial2 += 1
        return _MockSignalRTransport()

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-429-e2e-2"})
        )
    ) as client:
        auth2 = TopstepAuthService(settings, client)
        await auth2.login("alice", "api-key")
        hub2 = SignalRMarketHub(
            settings,
            auth_service=auth2,
            ws_factory=ws_ok,
            contracts=[CID_MES],
            monotonic_clock=lambda: mono2[0],
        )
        svc2 = LiveFeedService(
            settings,
            auth2,
            object(),
            ParquetStore(settings.data_dir, sqlite_store=store2),
            store2,
            signalr_hub=hub2,
            monotonic_clock=lambda: mono2[0],
        )
        await svc2.set_active_contracts([CID_MES], live_mode=False)
        await svc2.start()
        try:
            await asyncio.sleep(0.03)
            assert dial2 == 0
            assert svc2.get_status_snapshot()["hub_paused"] is True
            from app.services.live_feed_service import FeedResumeDeniedError

            with pytest.raises(FeedResumeDeniedError):
                await svc2.resume_feed()
            mono2[0] += 601.0
            res = await svc2.resume_feed()
            assert res["resumed"] is True
            for _ in range(60):
                if hub2.is_connected:
                    break
                await asyncio.sleep(0.01)
            assert dial2 >= 1
            assert svc2.get_status_snapshot()["hub_paused"] is False
            persisted = await store2.load_hub_restriction_state()
            assert persisted.state is not None
            assert persisted.state.kind == "CLEAN"
        finally:
            await svc2.stop()
    store2.close()

    # Cancelled/failing HOLD persistence MUST leave _provider_restriction_uncertain=True.
    class _FailingStore:
        async def load_hub_restriction_state(self) -> Any:
            raise RuntimeError("sqlite read boom")

        async def write_hub_restriction_state(self, **_kwargs: Any) -> Any:
            await asyncio.sleep(0.2)
            raise RuntimeError("sqlite write boom")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-fail"})
        )
    ) as client:
        auth3 = TopstepAuthService(settings, client)
        await auth3.login("alice", "api-key")
        svc3 = LiveFeedService(
            settings,
            auth3,
            object(),
            ParquetStore(settings.data_dir),
            cast(Any, _FailingStore()),
        )
        task = asyncio.create_task(
            svc3._write_restriction_shielded(
                kind="HOLD",
                duration_sec=10,
                paused=True,
                reason="rate_limited_paused",
            )
        )
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.25)
        assert svc3._provider_restriction_uncertain is True
        assert svc3.get_status_snapshot()["provider_restriction_uncertain"] is True


@pytest.mark.asyncio
async def test_p1_03_05_07_and_p2_04_edge_cases(tmp_path: Path) -> None:
    """Retry-After edge cases, non-empty handshake frame HOLD, and AuthBackoffError isolation."""
    from app.topstep.errors import extract_retry_after_header, parse_retry_after_header

    dup_headers = websockets.datastructures.Headers([("Retry-After", "5"), ("Retry-After", "10")])
    assert extract_retry_after_header(dup_headers) is None
    assert parse_retry_after_header("1e500") == (False, None)
    assert parse_retry_after_header("9" * 400) == (False, None)
    assert parse_retry_after_header("Thu, 01 Jan 1970 00:00:00 GMT") == (False, None)

    # Handshake frame[0] with type != None must NOT commit CLEAN and commits HOLD(0,F).
    class _HandshakeCloseTransport(_MockSignalRTransport):
        async def send(self, raw: str) -> None:
            return None

    outcomes: list[tuple[str, float, bool]] = []

    async def on_outcome(kind: str, duration_sec: float, paused: bool, _reason: str) -> None:
        outcomes.append((kind, duration_sec, paused))

    async def ws_handshake_close(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        t = _HandshakeCloseTransport()
        await t.incoming.put(json.dumps({"type": 7}) + SIGNALR_RECORD_SEPARATOR)
        return t

    settings = Settings(
        data_dir=tmp_path / "data_hs",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    hub_hs = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-hs"),
        ws_factory=ws_handshake_close,
        contracts=[CID_MES],
        on_connect_outcome=on_outcome,
    )
    hub_hs.start()
    try:
        for _ in range(40):
            if outcomes:
                break
            await asyncio.sleep(0.01)
        assert ("CLEAN", 0.0, False) not in outcomes
        assert ("HOLD", 0.0, False) in outcomes
    finally:
        await hub_hs.stop()

    # AuthBackoffError during token fetch must NOT touch MarketHub 429 count or hub_paused.
    from app.topstep.errors import AuthBackoffError

    async def _raise_auth_backoff() -> str:
        raise AuthBackoffError("auth cooldown active", retry_after_sec=9.0)

    seen_events: list[SignalREvent] = []
    outcomes2: list[tuple[str, float, bool]] = []
    hub_auth = SignalRMarketHub(
        settings,
        token_provider=_raise_auth_backoff,
        ws_factory=ws_handshake_close,
        on_event=seen_events.append,
        contracts=[CID_MES],
        on_connect_outcome=lambda k, d, p, _r: asyncio.sleep(
            0, result=outcomes2.append((k, d, p))
        ),
    )
    hub_auth.start()
    try:
        for _ in range(40):
            if any(isinstance(e, SignalRErrorEvent) for e in seen_events):
                break
            await asyncio.sleep(0.01)
        assert hub_auth.hub_paused is False
        assert hub_auth._consecutive_429_count == 0
        assert hub_auth.last_disconnect_code == "auth_backoff"
        assert hub_auth.cooldown_remaining_sec == 0.0
        assert hub_auth._auth_backoff_until_mono is not None
        assert outcomes2 == []
    finally:
        await hub_auth.stop()


@pytest.mark.asyncio
async def test_p1_04_waiter_cancel_force_refresh_does_not_wipe_new_token_and_disconnect_preempts(
    tmp_path: Path,
) -> None:
    """Waiter cancel/timeout during recover_session keeps new token; disconnect clears."""
    login_gate = asyncio.Event()
    login_calls = 0

    async def handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_calls
        if req.url.path == "/api/Auth/loginKey":
            login_calls += 1
            if login_calls >= 2:
                await login_gate.wait()
            return httpx.Response(200, json={"success": True, "token": f"jwt-epoch-{login_calls}"})
        return httpx.Response(404)

    settings = Settings(data_dir=tmp_path / "data_auth", upstream_total_timeout_sec=5.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key")
        dig1 = auth.current_token_digest

        owner_task = asyncio.create_task(
            auth.recover_session(failed_token_digest=dig1, force_refresh=True)
        )
        await asyncio.sleep(0.02)
        waiter_task = asyncio.create_task(
            auth.recover_session(failed_token_digest=dig1, force_refresh=True)
        )
        await asyncio.sleep(0.01)
        waiter_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter_task

        login_gate.set()
        tok = await owner_task
        assert tok == "jwt-epoch-2"
        assert await auth.ensure_token() == "jwt-epoch-2"
        assert auth.reauth_allowed is True

        login_gate.clear()
        preempt_task = asyncio.create_task(auth.recover_session(force_refresh=True))
        await asyncio.sleep(0.02)
        await auth.disconnect()
        login_gate.set()
        with pytest.raises(TopstepAuthError):
            await preempt_task
        assert auth.is_connected is False
        assert auth.reauth_allowed is False


# ---------------------------------------------------------------------------
# Review Round-2 P1/P2 Regression Coverage
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_r2_p1_01_stop_mid_await_marks_retiring_and_reconciles(tmp_path: Path) -> None:
    """stop() sets _hub_session_retiring before awaiting tasks so teardown clears owner."""
    db_path = tmp_path / "r2_p1_01.db"
    store = SqliteStore(db_path)
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    transports: list[_MockSignalRTransport] = []

    async def ws_factory(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        t = _MockSignalRTransport()
        transports.append(t)
        return t

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r2-p1-01"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            for _ in range(50):
                if hub.is_connected:
                    break
                await asyncio.sleep(0.01)
            assert svc._hub_session_owner == 1

            # Inject a watchdog task that emits a transport disconnect+teardown while cancelling.
            watchdog_gate = asyncio.Event()

            async def _fake_watchdog() -> None:
                try:
                    await watchdog_gate.wait()
                except asyncio.CancelledError:
                    await transports[-1].drop(ConnectionError("drop during stop await"))
                    await asyncio.sleep(0.02)
                    raise

            if svc._watchdog_task is not None and not svc._watchdog_task.done():
                svc._watchdog_task.cancel()
                try:
                    await svc._watchdog_task
                except asyncio.CancelledError:
                    pass
            svc._watchdog_task = asyncio.create_task(_fake_watchdog())

            await svc.stop()
            assert svc._hub_session_owner is None
            assert svc._hub_session_retiring is None
            assert svc._hub_session_last_final == 1

            # Subsequent start() cleanly allocates session 2 and reconnects.
            await svc.start()
            for _ in range(50):
                if hub.is_connected and len(transports) >= 2:
                    break
                await asyncio.sleep(0.01)
            assert hub.is_connected is True
            assert svc._hub_session_owner == 2
            await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r2_p1_02_concurrent_set_active_contracts_waits_for_sqlite_hold(
    tmp_path: Path,
) -> None:
    """Concurrent set_active_contracts() during start() SQLite load sees HOLD with 0 dials."""
    from app.storage.sqlite_store import HubRestrictionLoadResult, HubRestrictionState

    load_entered = asyncio.Event()
    release_load = asyncio.Event()

    class _SlowHoldStore(SqliteStore):
        async def load_hub_restriction_state(self) -> HubRestrictionLoadResult:
            load_entered.set()
            await release_load.wait()
            return HubRestrictionLoadResult(
                state=HubRestrictionState(
                    kind="HOLD",
                    duration_sec=120,
                    paused=True,
                    reason="rate_limited_paused",
                    updated_at_utc=100,
                ),
                uncertain=False,
            )

    store = _SlowHoldStore(tmp_path / "r2_p1_02.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_count = 0

    async def ws_factory(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        return _MockSignalRTransport()

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r2-p1-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            t_start = asyncio.create_task(svc.start())
            await asyncio.wait_for(load_entered.wait(), timeout=2.0)

            t_contracts = asyncio.create_task(
                svc.set_active_contracts([CID_MES], live_mode=False)
            )
            await asyncio.sleep(0.02)
            assert dial_count == 0
            assert svc._hub_restriction_loaded is False

            release_load.set()
            await asyncio.gather(t_start, t_contracts)
            await asyncio.sleep(0.02)
            assert dial_count == 0
            assert svc._hub_restriction_loaded is True
            assert svc._persisted_hub_paused is True
            await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r2_p2_01_ensure_token_concurrent_with_explicit_login_no_dup_login(
    tmp_path: Path,
) -> None:
    """Concurrent ensure_token() scheduled refresh yields to newer login() token cleanly."""
    login_calls = 0

    async def handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_calls
        if req.url.path == "/api/Auth/loginKey":
            login_calls += 1
            return httpx.Response(
                200, json={"success": True, "token": f"jwt-p2-01-{login_calls}"}
            )
        return httpx.Response(404)

    settings = Settings(data_dir=tmp_path / "data_p2_01", jwt_refresh_hours=1.0)
    t0 = datetime(2026, 11, 10, 14, 0, 0, tzinfo=UTC)
    t_refresh = t0 + timedelta(hours=2)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key-1", now=t0)
        old_digest = auth.current_token_digest

        # Explicit login installs fresh token jwt-p2-01-2 concurrently with stale expected digest.
        await auth.login("alice", "api-key-2", now=t_refresh)
        assert login_calls == 2

        tok = await auth.recover_session(
            now=t_refresh,
            force_refresh=True,
            expected_token_digest=old_digest,
        )
        assert tok == "jwt-p2-01-2"
        assert login_calls == 2


@pytest.mark.asyncio
async def test_r2_p2_02_disconnect_cancels_background_auto_connect_task(
    tmp_path: Path,
) -> None:
    """POST /api/disconnect cancels and clears app.state.auto_connect_task."""

    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-auto"})
        )
    )
    settings = Settings(
        data_dir=tmp_path / "data",
        app_env="development",
        app_password_hash=TEST_PW_HASH,
        signalr_enabled=False,
    )
    app = create_app(settings=settings, http_client=upstream)
    try:
        async with app.router.lifespan_context(app):
            gate = asyncio.Event()
            auto_task = asyncio.create_task(gate.wait())
            app.state.auto_connect_task = auto_task
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                login_r = await client.post("/api/auth/login", json={"password": TEST_PW})
                assert login_r.status_code == 200
                csrf = login_r.json()["csrf_token"]
                dis_r = await client.post("/api/disconnect", headers={"X-CSRF-Token": csrf})
                assert dis_r.status_code == 200
                assert auto_task.cancelled() is True
                assert app.state.auto_connect_task is None
    finally:
        await upstream.aclose()


@pytest.mark.asyncio
async def test_r2_p1_05_p2_04_resume_denied_during_teardown_and_post_await_barrier(
    tmp_path: Path,
) -> None:
    """POST /api/feed/resume rejects 409 during teardown or when hub.resume() fails."""
    from app.services.live_feed_service import FeedResumeDeniedError

    class _FlipUnverifiedStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.on_write_cb: Callable[[], None] | None = None

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            res = await super().write_hub_restriction_state(**kwargs)
            if self.on_write_cb is not None:
                self.on_write_cb()
            return res

    store = _FlipUnverifiedStore(tmp_path / "r2_p1_05.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-05"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc._persisted_hub_paused = True
            svc._persisted_pause_reason = "rate_limited_paused"
            svc._hub_session_owner = 1

            with pytest.raises(FeedResumeDeniedError) as exc1:
                await svc.resume_feed()
            assert exc1.value.status_code == 409
            assert exc1.value.code == "transport_teardown_in_progress"

            # Now simulate transport becoming unverified while HOLD(0, False) is awaiting commit.
            svc._hub_session_owner = None
            svc._hub._hub_paused = True
            svc._hub._pause_reason = "rate_limited_paused"

            def _mark_unverified() -> None:
                svc._hub._transport_unverified = True

            store.on_write_cb = _mark_unverified
            with pytest.raises(FeedResumeDeniedError) as exc2:
                await svc.resume_feed()
            assert exc2.value.status_code == 409
            assert exc2.value.code == "transport_teardown_unresolved"
            assert svc._persisted_hub_paused is True
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r2_p1_03_04_p2_03_batch_malformed_json_completion_errors_and_handshake_schema(
    tmp_path: Path,
) -> None:
    """Verify P1-03 partial batch logout, P1-04 untracked/empty type=3, P2-03 bad handshake,
    and dynamic subscribe type=3 result=4.
    """
    # P2-03: handshake {"result": 1} must NOT commit CLEAN and commits HOLD(0, False).
    class _RawHandshakeTransport(_MockSignalRTransport):
        async def send(self, _data: str) -> None:
            return None

    outcomes: list[tuple[str, float, bool]] = []

    async def on_outcome(kind: str, duration: float, paused: bool, _reason: str) -> None:
        outcomes.append((kind, duration, paused))

    async def ws_bad_hs(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        t = _RawHandshakeTransport()
        await t.incoming.put(json.dumps({"result": 1}) + SIGNALR_RECORD_SEPARATOR)
        return t

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    hub_bad_hs = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-bad-hs"),
        ws_factory=ws_bad_hs,
        contracts=[CID_MES],
        on_connect_outcome=on_outcome,
    )
    hub_bad_hs.start()
    try:
        for _ in range(40):
            if outcomes:
                break
            await asyncio.sleep(0.01)
        assert ("CLEAN", 0.0, False) not in outcomes
        assert ("HOLD", 0.0, False) in outcomes
    finally:
        await hub_bad_hs.stop()

    # P1-04 + dynamic subscribe type=3 result=4:
    # 1) untracked type=3 error keeps hub connected
    # 2) dynamic update_contracts([CID_MES, CID_MNQ]) receiving result=4 disconnects with replaced
    # 3) tracked type=3 error="" rejects subscription cleanly
    transports_dyn: list[_MockSignalRTransport] = []
    events_dyn: list[SignalREvent] = []
    conn_dyn = asyncio.Event()
    disc_dyn = asyncio.Event()

    class _DynamicSubTransport(_MockSignalRTransport):
        def __init__(self, reply_on_mnq: Any) -> None:
            super().__init__()
            self._reply_on_mnq = reply_on_mnq

        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)
                    elif frame.get("target") in {
                        "SubscribeContractQuotes",
                        "SubscribeContractTrades",
                    }:
                        args = frame.get("arguments") or []
                        cid = args[0] if args else ""
                        comp: dict[str, Any] = {
                            "type": 3,
                            "invocationId": frame["invocationId"],
                        }
                        if cid == CID_MNQ:
                            if isinstance(self._reply_on_mnq, dict):
                                comp.update(self._reply_on_mnq)
                            else:
                                comp["result"] = self._reply_on_mnq
                        await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    async def on_evt_dyn(evt: SignalREvent) -> None:
        events_dyn.append(evt)
        if isinstance(evt, SignalRConnectedEvent):
            conn_dyn.set()
        if isinstance(evt, SignalRDisconnectedEvent):
            disc_dyn.set()

    hub_dyn = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-dyn"),
        ws_factory=lambda _u, _h: asyncio.sleep(
            0,
            result=transports_dyn.append(_DynamicSubTransport(4)) or transports_dyn[-1],
        ),
        on_event=on_evt_dyn,
        contracts=[CID_MES],
    )
    hub_dyn.start()
    try:
        await asyncio.wait_for(conn_dyn.wait(), timeout=2.0)
        await transports_dyn[-1].push_frame(
            {"type": 3, "invocationId": "untracked-999", "error": "stale unsub"}
        )
        await asyncio.sleep(0.03)
        assert hub_dyn.is_connected is True
        disc_dyn.clear()
        await hub_dyn.update_contracts([CID_MES, CID_MNQ])
        await asyncio.wait_for(disc_dyn.wait(), timeout=2.0)
        discs = [e for e in events_dyn if isinstance(e, SignalRDisconnectedEvent)]
        assert any(d.code == "market_data_replaced" for d in discs)
    finally:
        await hub_dyn.stop()

    # Tracked type=3 error="" rejects subscription cleanly.
    events_empty_err: list[SignalREvent] = []
    err_ev = asyncio.Event()

    async def on_evt_empty(evt: SignalREvent) -> None:
        events_empty_err.append(evt)
        if isinstance(evt, SignalRErrorEvent):
            err_ev.set()

    ws_empty = _DynamicSubTransport({"error": ""})
    hub_empty = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-empty"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=ws_empty),
        on_event=on_evt_empty,
        contracts=[CID_MNQ],
    )
    hub_empty.start()
    try:
        await asyncio.wait_for(err_ev.wait(), timeout=2.0)
        assert any(
            isinstance(e, SignalRErrorEvent) and "empty error" in e.message
            for e in events_empty_err
        )
    finally:
        await hub_empty.stop()

    # P1-03: Batch containing GatewayLogout followed by broken JSON still invalidates JWT.
    login_n = 0
    tokens = ["jwt-batch-1", "jwt-batch-2"]

    def auth_handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_n
        if req.url.path == "/api/Auth/loginKey":
            tok = tokens[min(login_n, len(tokens) - 1)]
            login_n += 1
            return httpx.Response(200, json={"success": True, "token": tok})
        return httpx.Response(404)

    batch_transports: list[_MockSignalRTransport] = []
    conn_b = asyncio.Event()

    async def on_evt_b(evt: SignalREvent) -> None:
        if isinstance(evt, SignalRConnectedEvent):
            conn_b.set()

    async with httpx.AsyncClient(transport=httpx.MockTransport(auth_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key")
        hub_b = SignalRMarketHub(
            settings,
            auth_service=auth,
            ws_factory=lambda _u, _h: asyncio.sleep(
                0,
                result=batch_transports.append(_MockSignalRTransport()) or batch_transports[-1],
            ),
            on_event=on_evt_b,
            contracts=[CID_MES],
        )
        hub_b.start()
        try:
            await asyncio.wait_for(conn_b.wait(), timeout=2.0)
            conn_b.clear()
            await batch_transports[0].incoming.put(
                json.dumps({"type": 1, "target": "GatewayLogout", "arguments": ["bye"]})
                + SIGNALR_RECORD_SEPARATOR
                + "{BROKEN_JSON"
                + SIGNALR_RECORD_SEPARATOR
            )
            await asyncio.wait_for(conn_b.wait(), timeout=2.0)
            assert login_n >= 2
        finally:
            await hub_b.stop()


# ---------------------------------------------------------------------------
# Review Round-3 Regression Coverage (MH-01..MH-05, P2-01..P2-05)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_r3_mh01_handshake_batch_logout_invalidates_jwt_despite_trigger_reconnect() -> None:
    """GatewayLogout in handshake_frames[1:] invalidates JWT even if trigger_reconnect cancels."""
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    login_n = 0
    tokens = ["jwt-mh01-1", "jwt-mh01-2", "jwt-mh01-3"]
    dialed_tokens: list[str] = []
    events_mh01: list[SignalREvent] = []
    connected_second = asyncio.Event()

    def auth_handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_n
        if req.url.path == "/api/Auth/loginKey":
            tok = tokens[min(login_n, len(tokens) - 1)]
            login_n += 1
            return httpx.Response(200, json={"success": True, "token": tok})
        return httpx.Response(404)

    class _HandshakeLogoutBatchTransport(_MockSignalRTransport):
        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        batch = (
                            json.dumps({})
                            + SIGNALR_RECORD_SEPARATOR
                            + json.dumps(
                                {
                                    "type": 1,
                                    "target": "GatewayLogout",
                                    "arguments": ["revoked-in-batch"],
                                }
                            )
                            + SIGNALR_RECORD_SEPARATOR
                        )
                        await self.incoming.put(batch)

    async def ws_factory(url: str, headers: dict[str, str]) -> _MockSignalRTransport:
        dialed_tokens.append(_extract_ws_token(url, headers))
        if len(dialed_tokens) == 1:
            return _HandshakeLogoutBatchTransport()
        return _MockSignalRTransport()

    async def on_evt(evt: SignalREvent) -> None:
        events_mh01.append(evt)
        if isinstance(evt, SignalRConnectedEvent) and len(dialed_tokens) >= 2:
            connected_second.set()

    async with httpx.AsyncClient(transport=httpx.MockTransport(auth_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key")
        hub: SignalRMarketHub

        reconn_tasks: list[asyncio.Task[None]] = []

        async def _outcome(kind: str, _dur: float, _paused: bool, _reason: str) -> bool:
            if len(dialed_tokens) == 1 and kind == "CLEAN":
                reconn_tasks.append(asyncio.create_task(hub.trigger_reconnect()))
                await asyncio.sleep(0.01)
            return True

        hub = SignalRMarketHub(
            settings,
            auth_service=auth,
            ws_factory=ws_factory,
            on_event=on_evt,
            contracts=[CID_MES],
            on_connect_outcome=_outcome,
        )
        hub.start()
        try:
            await asyncio.wait_for(connected_second.wait(), timeout=2.0)
            if reconn_tasks:
                await asyncio.gather(*reconn_tasks)
            assert dialed_tokens[:2] == ["jwt-mh01-1", "jwt-mh01-2"]
            assert login_n >= 2
            assert any(
                isinstance(e, SignalRDisconnectedEvent)
                and e.code == "session_revoked"
                and e.was_connected is False
                for e in events_mh01
            )
        finally:
            await hub.stop()


@pytest.mark.asyncio
async def test_r3_mh02_login_retiring_recovery_blocks_concurrent_ensure_token_old_key() -> None:
    """Concurrent ensure_token() waits for login() instead of reusing old credentials."""
    settings = Settings(upstream_total_timeout_sec=2.0, upstream_max_retries=0)
    old_recover_started = asyncio.Event()
    allow_old_recover_finish = asyncio.Event()
    allow_new_login_finish = asyncio.Event()
    keys_posted: list[str] = []

    async def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path != "/api/Auth/loginKey":
            return httpx.Response(404)
        body = json.loads(req.content.decode("utf-8"))
        api_key = str(body.get("apiKey", ""))
        keys_posted.append(api_key)
        if len(keys_posted) == 1:
            return httpx.Response(200, json={"success": True, "token": "jwt-old-1"})
        if api_key == "old-key":
            old_recover_started.set()
            await allow_old_recover_finish.wait()
            return httpx.Response(200, json={"success": True, "token": "jwt-old-recovered"})
        await allow_new_login_finish.wait()
        return httpx.Response(200, json={"success": True, "token": "jwt-new-2"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "old-key")
        auth.invalidate_token(expected_digest=auth.current_token_digest)

        old_rec = asyncio.create_task(auth.recover_session())
        await asyncio.wait_for(old_recover_started.wait(), timeout=2.0)

        new_login = asyncio.create_task(auth.login("alice", "new-key"))
        await asyncio.sleep(0.02)
        allow_old_recover_finish.set()

        # Concurrent ensure_token() while login() is in progress MUST wait and get jwt-new-2.
        ensure_t = asyncio.create_task(auth.ensure_token())
        await asyncio.sleep(0.02)
        allow_new_login_finish.set()

        await new_login
        tok = await ensure_t
        try:
            await old_rec
        except TopstepAuthError:
            pass

        assert tok == "jwt-new-2"
        assert keys_posted.count("old-key") == 2
        assert keys_posted[-1] == "new-key"


@pytest.mark.asyncio
async def test_r3_p2_01_key_rotation_enforced_mid_login_blocks_jwt_install() -> None:
    """Key rotation enforced while login HTTP is in-flight prevents token/reauth install."""
    stale_date = (datetime.now(UTC) - timedelta(days=45)).date().isoformat()
    settings = Settings(
        topstepx_key_updated_at=stale_date,
        key_rotation_days=30,
        key_rotation_enforce=False,
        upstream_total_timeout_sec=2.0,
    )
    in_http = asyncio.Event()
    release_http = asyncio.Event()

    async def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/Auth/loginKey":
            in_http.set()
            await release_http.wait()
            return httpx.Response(200, json={"success": True, "token": "jwt-must-not-install"})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        login_task = asyncio.create_task(auth.login("alice", "api-key"))
        await asyncio.wait_for(in_http.wait(), timeout=2.0)

        settings.key_rotation_enforce = True
        release_http.set()
        with pytest.raises(KeyRotationRequiredError):
            await login_task
        assert auth.is_connected is False
        assert auth.reauth_allowed is False
        assert auth.can_retry_login is False


@pytest.mark.asyncio
async def test_r3_mh03_p2_05_resume_on_healthy_live_session_returns_not_paused(
    tmp_path: Path,
) -> None:
    """POST /api/feed/resume returns 200 resumed=False reason=not_paused when LIVE and unpaused."""
    settings = Settings(
        app_env="production",
        app_password_hash=TEST_PW_HASH,
        app_session_secret="session-secret-r3-mh03",
        data_dir=tmp_path / "data",
        signalr_enabled=False,
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-mh03"})
        )
    )
    app = create_app(settings=settings, http_client=upstream)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                login_r = await client.post("/api/auth/login", json={"password": TEST_PW})
                assert login_r.status_code == 200
                csrf = login_r.json()["csrf_token"]
                svc: LiveFeedService = app.state.live_feed_service
                svc._hub_session_owner = 1
                svc._hub_session_retiring = None
                svc._persisted_hub_paused = False
                svc._feed_state = "LIVE"

                resp = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert resp.status_code == 200
                body = resp.json()
                assert body["resumed"] is False
                assert body["reason"] == "not_paused"
                assert body["feed_state"] == "LIVE"
    finally:
        await upstream.aclose()


@pytest.mark.asyncio
async def test_r3_mh04_resume_auth_invalidated_during_sqlite_await_returns_409(
    tmp_path: Path,
) -> None:
    """Auth invalidated while resume_feed awaits HOLD(0, False) raises 409 auth_unavailable."""
    from app.services.live_feed_service import FeedResumeDeniedError

    class _DisconnectDuringWriteStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.on_write: Callable[[], Awaitable[None]] | None = None

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            res = await super().write_hub_restriction_state(**kwargs)
            if self.on_write is not None:
                await self.on_write()
            return res

    store = _DisconnectDuringWriteStore(tmp_path / "r3_mh04.db")
    store.initialize()
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-mh04"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc._persisted_hub_paused = True
            svc._persisted_pause_reason = "rate_limited_paused"
            svc._hub._hub_paused = True
            svc._hub._pause_reason = "rate_limited_paused"

            async def _drop_auth() -> None:
                await auth.disconnect()

            store.on_write = _drop_auth
            with pytest.raises(FeedResumeDeniedError) as exc_info:
                await svc.resume_feed()
            assert exc_info.value.status_code == 409
            assert exc_info.value.code == "auth_unavailable"
            assert svc._hub.hub_paused is True
            persisted = await store.load_hub_restriction_state()
            assert persisted.state is not None
            assert persisted.state.kind == "HOLD"
            assert persisted.state.paused is True
            assert persisted.state.reason == "rate_limited_paused"
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r3_p2_04_is_closing_only_mock_transport_returns_unverified() -> None:
    """Mock transport exposing only is_closing() -> True yields confirmed_closed=False."""

    class _IsClosingOnlyWs:
        def __init__(self) -> None:
            self.incoming: asyncio.Queue[str | Exception] = asyncio.Queue()

        async def send(self, _data: str) -> None:
            await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)

        async def recv(self) -> str:
            item = await self.incoming.get()
            if isinstance(item, Exception):
                raise item
            return item

        async def close(self) -> None:
            return None

        def is_closing(self) -> bool:
            return True

    settings = Settings(signalr_teardown_close_timeout_sec=0.05)
    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-p2-04"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=_IsClosingOnlyWs()),
        contracts=[CID_MES],
    )
    outcome = await hub._close_transport(cast(Any, _IsClosingOnlyWs()))
    assert outcome.confirmed_closed is False
    assert outcome.error is not None


@pytest.mark.asyncio
async def test_r3_mh05_p2_03_ws_unknown_error_after_pending_keeps_pending_and_fails_closed(
    tmp_path: Path,
) -> None:
    """Unknown non-conclusive ws_factory error after PENDING keeps PENDING and fails closed."""
    store = SqliteStore(tmp_path / "r3_mh05.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_count = 0

    async def ws_unknown_err(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        raise RuntimeError("unknown non-conclusive dial outcome")

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-mh05"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_unknown_err,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                for _ in range(50):
                    if svc.get_status_snapshot()["provider_restriction_uncertain"]:
                        break
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.03)
                assert dial_count == 1
                assert svc._provider_restriction_uncertain is True
                assert hub.hub_paused is True
                assert hub.pause_reason == "provider_restriction_uncertain"
                persisted = await store.load_hub_restriction_state()
                assert persisted.uncertain is True
                assert persisted.state is not None
                assert persisted.state.kind == "PENDING"
            finally:
                await svc.stop()
    finally:
        store.close()


# ---------------------------------------------------------------------------
# Review Round-4 Regression Coverage (P2-02)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_r4_p2_02_rest_401_stale_epoch_does_not_retry_with_newer_login_jwt() -> None:
    """REST 401 with stale expected_epoch during concurrent login() never retries with new JWT."""
    settings = Settings(upstream_total_timeout_sec=2.0, upstream_max_retries=0)
    rest_started = asyncio.Event()
    release_rest_401 = asyncio.Event()
    auth_headers_seen: list[str | None] = []
    login_n = 0

    async def handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_n
        if req.url.path == "/api/Auth/loginKey":
            login_n += 1
            if login_n >= 2:
                await asyncio.sleep(0.02)
            return httpx.Response(200, json={"success": True, "token": f"jwt-epoch-{login_n}"})
        if req.url.path == "/api/Contract/search":
            auth_headers_seen.append(req.headers.get("Authorization"))
            rest_started.set()
            await release_rest_401.wait()
            return httpx.Response(401, text="Unauthorized")
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client)

        rest_task = asyncio.create_task(rest.search_contracts("MES", live=False))
        await asyncio.wait_for(rest_started.wait(), timeout=2.0)

        # New login advances auth_epoch and installs jwt-epoch-2 while REST awaits 401.
        login_task = asyncio.create_task(auth.login("alice", "key-2"))
        await asyncio.sleep(0.005)
        release_rest_401.set()

        await login_task
        with pytest.raises(TopstepAuthError):
            await rest_task
        assert auth_headers_seen == ["Bearer jwt-epoch-1"]
        assert await auth.ensure_token() == "jwt-epoch-2"


# ---------------------------------------------------------------------------
# Review Round-5 Regression Coverage (P1-01, P1-03, P2-01..P2-03)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_r5_p1_01_p2_01_cancel_in_flight_dial_after_pending_pauses_uncertain(
    tmp_path: Path,
) -> None:
    """trigger_reconnect() cancelling ws_factory after PENDING prevents second dial."""
    store = SqliteStore(tmp_path / "r5_p1_01.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_entered = asyncio.Event()
    dial_count = 0

    async def ws_blocking(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        dial_entered.set()
        await asyncio.Future()
        return _MockSignalRTransport()

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r5-p1-01"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_blocking,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                await asyncio.wait_for(dial_entered.wait(), timeout=2.0)
                await hub.trigger_reconnect()
                await asyncio.sleep(0.05)
                assert dial_count == 1
                assert hub.hub_paused is True
                assert hub.pause_reason == "provider_restriction_uncertain"
                assert svc._provider_restriction_uncertain is True
                persisted = await store.load_hub_restriction_state()
                assert persisted.uncertain is True
                assert persisted.state is not None
                assert persisted.state.kind == "PENDING"
            finally:
                await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r5_p1_03_p2_02_cancelled_resume_restores_paused_in_sqlite(tmp_path: Path) -> None:
    """Cancelling resume_feed() during HOLD(0, False) write restores paused=True in SQLite."""

    class _SlowResumeStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.write_started = asyncio.Event()
            self.allow_first_write = asyncio.Event()
            self._calls = 0

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            self._calls += 1
            if self._calls == 2:
                self.write_started.set()
                await self.allow_first_write.wait()
            return await super().write_hub_restriction_state(**kwargs)

    store = _SlowResumeStore(tmp_path / "r5_p1_03.db")
    store.initialize()
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    try:
        await store.write_hub_restriction_state(
            kind="HOLD",
            duration_sec=0,
            paused=True,
            reason="rate_limited_paused",
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r5-p1-03"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc._persisted_hub_paused = True
            svc._persisted_pause_reason = "rate_limited_paused"
            svc._hub._hub_paused = True
            svc._hub._pause_reason = "rate_limited_paused"

            resume_task = asyncio.create_task(svc.resume_feed())
            await asyncio.wait_for(store.write_started.wait(), timeout=2.0)
            resume_task.cancel()
            await asyncio.sleep(0.01)
            store.allow_first_write.set()
            with pytest.raises(asyncio.CancelledError):
                await resume_task

            persisted = await store.load_hub_restriction_state()
            assert persisted.state is not None
            assert persisted.state.kind == "HOLD"
            assert persisted.state.paused is True
            assert persisted.state.reason == "rate_limited_paused"
            assert svc._persisted_hub_paused is True
    finally:
        store.close()


@pytest.mark.asyncio
async def test_r5_p2_03_batched_trailing_type7_passes_canonical_server_close_reason() -> None:
    """Batched handshake trailing type=7 close passes canonical 'server_close' reason."""

    class _BatchedType7Transport(_MockSignalRTransport):
        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        batch = (
                            json.dumps({})
                            + SIGNALR_RECORD_SEPARATOR
                            + json.dumps({"type": 7, "error": "Upstream raw secret/detail xyz"})
                            + SIGNALR_RECORD_SEPARATOR
                        )
                        await self.incoming.put(batch)

    outcomes: list[tuple[str, float, bool, str]] = []
    outcome_seen = asyncio.Event()

    async def on_outcome(kind: str, dur: float, paused: bool, reason: str) -> bool:
        outcomes.append((kind, dur, paused, reason))
        outcome_seen.set()
        return True

    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    hub = SignalRMarketHub(
        settings,
        token_provider=lambda: asyncio.sleep(0, result="jwt-r5-p2-03"),
        ws_factory=lambda _u, _h: asyncio.sleep(0, result=_BatchedType7Transport()),
        contracts=[CID_MES],
        on_connect_outcome=on_outcome,
    )
    hub.start()
    try:
        await asyncio.wait_for(outcome_seen.wait(), timeout=2.0)
        assert ("CLEAN", 0.0, False, "") in outcomes
        assert all("Upstream raw secret/detail" not in r for _k, _d, _p, r in outcomes)
    finally:
        await hub.stop()


# ---------------------------------------------------------------------------
# Final Child Packet Regression Tests (MH-P1-02, PASS2-04)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_final_mh_p1_02_cancel_during_pending_commit_pauses_uncertain(
    tmp_path: Path,
) -> None:
    """Cancelling during PENDING commit in _invoke_before_connect fails closed as uncertain."""
    store = SqliteStore(tmp_path / "final_mh_p1_02.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    before_entered = asyncio.Event()
    release_before = asyncio.Event()
    dial_count = 0
    events_seen: list[SignalREvent] = []

    async def ws_factory(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        return _MockSignalRTransport()

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-final-p1-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                on_event=events_seen.append,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )

            orig_before = hub._on_before_connect

            async def _hooked_before() -> bool:
                before_entered.set()
                await release_before.wait()
                assert orig_before is not None
                return await orig_before()

            hub._on_before_connect = _hooked_before
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                await asyncio.wait_for(before_entered.wait(), timeout=2.0)
                reconn_task = asyncio.create_task(hub.trigger_reconnect())
                await asyncio.sleep(0.02)
                release_before.set()
                await reconn_task
                await asyncio.sleep(0.05)

                assert dial_count == 0
                assert hub.hub_paused is True
                assert hub.pause_reason == "provider_restriction_uncertain"
                discs = [e for e in events_seen if isinstance(e, SignalRDisconnectedEvent)]
                assert any(
                    d.code == "provider_restriction_uncertain" and d.will_reconnect is False
                    for d in discs
                )
            finally:
                await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_final_pass2_04_batched_handshake_ack_with_trailing_terminal_commits_clean() -> (
    None
):
    """Valid handshake ACK {} + trailing terminal frame commits CLEAN and invalidates JWT."""
    settings = Settings(
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    login_n = 0
    tokens = ["jwt-pass2-04-1", "jwt-pass2-04-2", "jwt-pass2-04-3"]
    dialed: list[str] = []
    outcomes: list[tuple[str, float, bool, str]] = []
    events: list[SignalREvent] = []
    connected_second = asyncio.Event()

    def auth_handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_n
        if req.url.path == "/api/Auth/loginKey":
            tok = tokens[min(login_n, len(tokens) - 1)]
            login_n += 1
            return httpx.Response(200, json={"success": True, "token": tok})
        return httpx.Response(404)

    class _BatchedLogoutTransport(_MockSignalRTransport):
        async def send(self, data: str) -> None:
            for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
                if chunk.strip():
                    frame = json.loads(chunk)
                    self.sent_frames.append(frame)
                    if frame.get("protocol") == "json":
                        batch = (
                            json.dumps({})
                            + SIGNALR_RECORD_SEPARATOR
                            + json.dumps(
                                {
                                    "type": 1,
                                    "target": "GatewayLogout",
                                    "arguments": ["revoked-batch"],
                                }
                            )
                            + SIGNALR_RECORD_SEPARATOR
                        )
                        await self.incoming.put(batch)

    async def ws_factory(url: str, headers: dict[str, str]) -> _MockSignalRTransport:
        dialed.append(_extract_ws_token(url, headers))
        if len(dialed) == 1:
            return _BatchedLogoutTransport()
        return _MockSignalRTransport()

    async def on_evt(evt: SignalREvent) -> None:
        events.append(evt)
        if isinstance(evt, SignalRConnectedEvent) and len(dialed) >= 2:
            connected_second.set()

    async def on_outcome(kind: str, dur: float, paused: bool, reason: str) -> bool:
        outcomes.append((kind, dur, paused, reason))
        return True

    async with httpx.AsyncClient(transport=httpx.MockTransport(auth_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "api-key")
        hub = SignalRMarketHub(
            settings,
            auth_service=auth,
            ws_factory=ws_factory,
            on_event=on_evt,
            contracts=[CID_MES],
            on_connect_outcome=on_outcome,
        )
        hub.start()
        try:
            await asyncio.wait_for(connected_second.wait(), timeout=2.0)
            assert dialed[:2] == ["jwt-pass2-04-1", "jwt-pass2-04-2"]
            assert outcomes[0] == ("CLEAN", 0.0, False, "")
            assert ("HOLD", 0.0, False, "session_revoked") not in outcomes
            assert any(
                isinstance(e, SignalRDisconnectedEvent)
                and e.code == "session_revoked"
                and e.was_connected is False
                for e in events
            )
        finally:
            await hub.stop()


@pytest.mark.asyncio
async def test_ws_timeout_after_pending_writes_hold_and_retries_with_backoff(
    tmp_path: Path,
) -> None:
    """Pre-handshake TimeoutError after PENDING writes HOLD(0, F, connect_timeout) and retries.

    Contract: When pre-handshake ws_factory/dial raises TimeoutError after PENDING is committed,
    SignalRMarketHub commits HOLD(0.0, False, "connect_timeout"), emits
    SignalRDisconnectedEvent(code="connect_timeout", will_reconnect=True), keeps hub_paused=False,
    and retries with exponential backoff rather than locking indefinitely.
    Defect caught: _is_conclusive_connect_failure(TimeoutError) returning False and leaving
    PENDING in SQLite while permanently setting provider_restriction_uncertain=True.
    """

    class _RecordingStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.writes: list[tuple[str, float, bool, str]] = []

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            self.writes.append(
                (
                    str(kwargs.get("kind")),
                    float(kwargs.get("duration_sec", 0.0)),
                    bool(kwargs.get("paused", False)),
                    str(kwargs.get("reason", "")),
                )
            )
            return await super().write_hub_restriction_state(**kwargs)

    store = _RecordingStore(tmp_path / "timeout_retry.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.03,
        signalr_reconnect_max_delay_sec=0.12,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_count = 0
    dial_times: list[float] = []
    third_connected = asyncio.Event()
    events: list[SignalREvent] = []

    async def ws_flaky(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        dial_times.append(time.monotonic())
        if dial_count <= 2:
            raise TimeoutError("dial timed out")
        return _MockSignalRTransport()

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-timeout-ok"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_flaky,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            orig_on_event = hub._on_event

            async def _capture_event(evt: SignalREvent) -> None:
                events.append(evt)
                if isinstance(evt, SignalRConnectedEvent):
                    third_connected.set()
                if orig_on_event is not None:
                    res = orig_on_event(evt)
                    if asyncio.iscoroutine(res):
                        await res

            hub._on_event = _capture_event
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                for _ in range(100):
                    if third_connected.is_set() or (
                        hub.hub_paused and dial_count >= 1
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert dial_count >= 3
                assert third_connected.is_set()
                assert hub.hub_paused is False
                assert svc._provider_restriction_uncertain is False
                assert store.writes.count(("HOLD", 0.0, False, "connect_timeout")) >= 2
                gap1 = dial_times[1] - dial_times[0]
                gap2 = dial_times[2] - dial_times[1]
                assert gap1 >= 0.02
                assert gap2 > gap1 * 1.3
                timeout_disconnects = [
                    e
                    for e in events
                    if isinstance(e, SignalRDisconnectedEvent) and e.code == "connect_timeout"
                ]
                assert len(timeout_disconnects) >= 2
                assert all(e.will_reconnect is True for e in timeout_disconnects)
                persisted = await store.load_hub_restriction_state()
                assert persisted.uncertain is False
                assert persisted.state is not None
                assert persisted.state.kind == "CLEAN"
            finally:
                await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_ws_timeout_with_failed_hold_write_still_fails_closed(
    tmp_path: Path,
) -> None:
    """Pre-handshake TimeoutError still fails closed when HOLD(0, F) SQLite write fails.

    Contract: If committing HOLD(0.0, False, "connect_timeout") fails or returns False,
    SignalRMarketHub must still fail closed with hub_paused=True,
    pause_reason="provider_restriction_uncertain", will_reconnect=False, and stop retrying.
    Defect caught: Failing to fail closed when SQLite persistence of connect_timeout fails.
    """

    class _FailHoldStore(SqliteStore):
        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            if kwargs.get("kind") == "HOLD":
                raise sqlite3.OperationalError("simulated HOLD write failure")
            return await super().write_hub_restriction_state(**kwargs)

    store = _FailHoldStore(tmp_path / "timeout_fail_hold.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_count = 0
    events: list[SignalREvent] = []

    async def ws_timeout(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        raise TimeoutError("dial timed out")

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-timeout-fail"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_timeout,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            orig_on_event = hub._on_event

            async def _capture_fail_event(evt: SignalREvent) -> None:
                events.append(evt)
                if orig_on_event is not None:
                    res = orig_on_event(evt)
                    if asyncio.iscoroutine(res):
                        await res

            hub._on_event = _capture_fail_event
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                for _ in range(50):
                    if svc.get_status_snapshot()["provider_restriction_uncertain"]:
                        break
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.03)
                assert dial_count == 1
                assert hub.hub_paused is True
                assert hub.pause_reason == "provider_restriction_uncertain"
                assert svc._provider_restriction_uncertain is True
                assert any(
                    isinstance(e, SignalRDisconnectedEvent)
                    and e.code == "provider_restriction_uncertain"
                    and e.will_reconnect is False
                    for e in events
                )
                persisted = await store.load_hub_restriction_state()
                assert persisted.uncertain is True
                assert persisted.state is not None
                assert persisted.state.kind == "PENDING"
            finally:
                await svc.stop()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_resume_feed_force_clear_uncertain_recovers_and_respects_barriers(
    tmp_path: Path,
) -> None:
    """POST /api/feed/resume keeps default 429 barrier and recovers when force_clear_uncertain=True.

    Contract:
    - Default POST /api/feed/resume (no body or force_clear_uncertain=false) must STILL return 429
      provider_restriction_uncertain and leave SQLite PENDING unchanged.
    - POST /api/feed/resume with force_clear_uncertain=true must STILL enforce 409
      disconnect_in_progress, 409 transport_teardown_unresolved, and 409 auth_unavailable
      (rolling back SQLite to PENDING on post-write barrier failure).
    - When barriers pass, force_clear_uncertain=true commits
      HOLD(0, False, "manual_uncertain_reset"), clears _provider_restriction_uncertain
      and hub_paused, and returns resumed=True.
    Defect caught: Unconditional 429 lockout with no manual recovery path, or bypassing
    safety barriers.
    """
    settings = Settings(
        app_env="production",
        app_password_hash=TEST_PW_HASH,
        app_session_secret="session-secret-uncertain-resume",
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        topstepx_api_key="super-secret-uncertain-key",
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-uncertain-resume"})
        )
    )
    app = create_app(settings=settings, http_client=upstream)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                login_resp = await client.post("/api/auth/login", json={"password": TEST_PW})
                assert login_resp.status_code == 200
                csrf = login_resp.json()["csrf_token"]

                svc: LiveFeedService = app.state.live_feed_service
                auth: TopstepAuthService = app.state.topstep_auth
                store: SqliteStore = app.state.sqlite_store
                await auth.login("alice", "super-secret-uncertain-key")

                await store.write_hub_restriction_state(
                    kind="PENDING",
                    duration_sec=0.0,
                    paused=False,
                    reason="connect_attempt",
                )
                svc._provider_restriction_uncertain = True
                svc._persisted_hub_paused = True
                svc._persisted_pause_reason = "provider_restriction_uncertain"
                svc._hub._hub_paused = True
                svc._hub._pause_reason = "provider_restriction_uncertain"

                # 1. Default (empty body) and explicit force_clear_uncertain=false stay 429
                r_default = await client.post("/api/feed/resume", headers={"X-CSRF-Token": csrf})
                assert r_default.status_code == 429
                assert "provider_restriction_uncertain" in r_default.json()["detail"]

                r_false = await client.post(
                    "/api/feed/resume",
                    headers={"X-CSRF-Token": csrf},
                    json={"force_clear_uncertain": False},
                )
                assert r_false.status_code == 429
                assert "provider_restriction_uncertain" in r_false.json()["detail"]

                # 2. force_clear_uncertain=true still respects 409 barriers
                svc._stopping = True
                r_stop = await client.post(
                    "/api/feed/resume",
                    headers={"X-CSRF-Token": csrf},
                    json={"force_clear_uncertain": True},
                )
                assert r_stop.status_code == 409
                assert "disconnect_in_progress" in r_stop.json()["detail"]
                svc._stopping = False

                svc._transport_unverified = True
                r_unver = await client.post(
                    "/api/feed/resume",
                    headers={"X-CSRF-Token": csrf},
                    json={"force_clear_uncertain": True},
                )
                assert r_unver.status_code == 409
                assert "transport_teardown_unresolved" in r_unver.json()["detail"]
                svc._transport_unverified = False

                # Post-write auth_unavailable rolls back to PENDING and keeps uncertain=True
                orig_write = store.write_hub_restriction_state
                drop_auth_next = True

                async def _write_and_drop_auth(**kwargs: Any) -> Any:
                    nonlocal drop_auth_next
                    res = await orig_write(**kwargs)
                    if drop_auth_next and kwargs.get("reason") == "manual_uncertain_reset":
                        drop_auth_next = False
                        await auth.disconnect()
                    return res

                store.write_hub_restriction_state = _write_and_drop_auth
                try:
                    r_noauth = await client.post(
                        "/api/feed/resume",
                        headers={"X-CSRF-Token": csrf},
                        json={"force_clear_uncertain": True},
                    )
                    assert r_noauth.status_code == 409
                    assert "auth_unavailable" in r_noauth.json()["detail"]
                    assert svc._provider_restriction_uncertain is True
                    persisted_rb = await store.load_hub_restriction_state()
                    assert persisted_rb.uncertain is True
                    assert persisted_rb.state is not None
                    assert persisted_rb.state.kind == "PENDING"
                finally:
                    store.write_hub_restriction_state = orig_write

                # 3. Re-login and force_clear_uncertain=true succeeds cleanly
                await auth.login("alice", "super-secret-uncertain-key")
                r_ok = await client.post(
                    "/api/feed/resume",
                    headers={"X-CSRF-Token": csrf},
                    json={"force_clear_uncertain": True},
                )
                assert r_ok.status_code == 200
                payload = r_ok.json()
                assert payload["resumed"] is True
                assert payload["reason"] == "resumed"
                assert payload["previous_pause_reason"] == "provider_restriction_uncertain"
                assert payload["hub_paused"] is False
                assert payload["pause_reason"] is None

                assert svc._provider_restriction_uncertain is False
                assert svc._persisted_hub_paused is False
                assert svc._persisted_pause_reason is None
                assert svc._hub.hub_paused is False
                assert svc._hub.pause_reason is None
                persisted_ok = await store.load_hub_restriction_state()
                assert persisted_ok.uncertain is False
                assert persisted_ok.state is not None
                assert persisted_ok.state.kind == "HOLD"
                assert persisted_ok.state.duration_sec == 0
                assert persisted_ok.state.paused is False
                assert persisted_ok.state.reason == "manual_uncertain_reset"
    finally:
        await upstream.aclose()


@pytest.mark.asyncio
async def test_resume_feed_force_clear_uncertain_rollback_write_failure_returns_429(
    tmp_path: Path,
) -> None:
    """Denied force_clear_uncertain with failing PENDING rollback returns 429 and stays uncertain.

    Contract: When resume_feed(force_clear_uncertain=True) fails a post-write barrier and
    rolling back SQLite to PENDING fails, _provider_restriction_uncertain remains True and
    FeedResumeDeniedError(429, "provider_restriction_uncertain", ...) is raised.
    Defect caught: Suppressing rollback failure and returning a non-429 error or clearing state.
    """
    from app.services.live_feed_service import FeedResumeDeniedError

    class _FailRollbackStore(SqliteStore):
        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            if kwargs.get("reason") == "manual_uncertain_reset_rollback":
                raise sqlite3.OperationalError("simulated rollback write failure")
            return await super().write_hub_restriction_state(**kwargs)

    store = _FailRollbackStore(tmp_path / "uncertain_rb_fail.db")
    store.initialize()
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-rb-fail"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc._provider_restriction_uncertain = True
            svc._persisted_hub_paused = True
            svc._persisted_pause_reason = "provider_restriction_uncertain"
            svc._hub._hub_paused = True
            svc._hub._pause_reason = "provider_restriction_uncertain"

            orig_write = store.write_hub_restriction_state

            async def _drop_auth_on_reset(**kwargs: Any) -> Any:
                res = await orig_write(**kwargs)
                if kwargs.get("reason") == "manual_uncertain_reset":
                    await auth.disconnect()
                return res

            store.write_hub_restriction_state = _drop_auth_on_reset
            with pytest.raises(FeedResumeDeniedError) as exc_info:
                await svc.resume_feed(force_clear_uncertain=True)
            assert exc_info.value.status_code == 429
            assert exc_info.value.code == "provider_restriction_uncertain"
            assert svc._provider_restriction_uncertain is True
    finally:
        store.close()


@pytest.mark.asyncio
async def test_resume_feed_force_clear_uncertain_cancelled_during_write_returns_429(
    tmp_path: Path,
) -> None:
    """Cancelling force_clear_uncertain during HOLD write restores PENDING and raises 429.

    Contract: When resume_feed(force_clear_uncertain=True) is cancelled while awaiting
    _write_restriction_shielded, SQLite is restored to PENDING (manual_uncertain_reset_rollback),
    _provider_restriction_uncertain stays True, and FeedResumeDeniedError(429) is raised.
    Defect caught: Leaking raw CancelledError or leaving HOLD(0, False) committed on cancel.
    """
    from app.services.live_feed_service import FeedResumeDeniedError

    class _SlowUncertainResumeStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.write_started = asyncio.Event()
            self.allow_write = asyncio.Event()

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            if kwargs.get("reason") == "manual_uncertain_reset":
                self.write_started.set()
                await self.allow_write.wait()
            return await super().write_hub_restriction_state(**kwargs)

    store = _SlowUncertainResumeStore(tmp_path / "uncertain_cancel.db")
    store.initialize()
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    try:
        await store.write_hub_restriction_state(
            kind="PENDING",
            duration_sec=0.0,
            paused=False,
            reason="connect_attempt",
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-cancel-429"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
            )
            svc._provider_restriction_uncertain = True
            svc._persisted_hub_paused = True
            svc._persisted_pause_reason = "provider_restriction_uncertain"
            svc._hub._hub_paused = True
            svc._hub._pause_reason = "provider_restriction_uncertain"

            resume_task = asyncio.create_task(svc.resume_feed(force_clear_uncertain=True))
            await asyncio.wait_for(store.write_started.wait(), timeout=2.0)
            resume_task.cancel()
            await asyncio.sleep(0.01)
            store.allow_write.set()
            with pytest.raises(FeedResumeDeniedError) as exc_info:
                await resume_task
            assert exc_info.value.status_code == 429
            assert exc_info.value.code == "provider_restriction_uncertain"
            assert svc._provider_restriction_uncertain is True
            persisted = await store.load_hub_restriction_state()
            assert persisted.uncertain is True
            assert persisted.state is not None
            assert persisted.state.kind == "PENDING"
            assert persisted.state.reason == "manual_uncertain_reset_rollback"
    finally:
        store.close()


@pytest.mark.asyncio
async def test_ws_timeout_cancel_during_hold_write_fails_closed(tmp_path: Path) -> None:
    """Cancelling session via trigger_reconnect() during connect_timeout HOLD write fails closed.

    Contract: If trigger_reconnect() cancels _run_single_session while awaiting the shielded
    HOLD(0, False, "connect_timeout") commit after TimeoutError, SignalRMarketHub must still
    fail closed with hub_paused=True, pause_reason="provider_restriction_uncertain",
    will_reconnect=False, and dial_count == 1.
    Defect caught: CancelledError inside except Exception skipping outer fail-closed handler.
    """

    class _SlowHoldOnTimeoutStore(SqliteStore):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self.hold_write_started = asyncio.Event()
            self.allow_hold_write = asyncio.Event()

        async def write_hub_restriction_state(self, **kwargs: Any) -> Any:
            if kwargs.get("reason") == "connect_timeout":
                self.hold_write_started.set()
                await self.allow_hold_write.wait()
            return await super().write_hub_restriction_state(**kwargs)

    store = _SlowHoldOnTimeoutStore(tmp_path / "timeout_cancel_hold.db")
    store.initialize()
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_reconnect_initial_delay_sec=0.01,
        signalr_reconnect_max_delay_sec=0.05,
        signalr_replaced_reconnect_delay_sec=0.05,
    )
    dial_count = 0
    events: list[SignalREvent] = []

    async def ws_timeout(_u: str, _h: dict[str, str]) -> _MockSignalRTransport:
        nonlocal dial_count
        dial_count += 1
        raise TimeoutError("dial timed out")

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-to-cancel"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_timeout,
                contracts=[CID_MES],
            )
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                ParquetStore(settings.data_dir, sqlite_store=store),
                store,
                signalr_hub=hub,
            )
            orig_on_event = hub._on_event

            async def _capture(evt: SignalREvent) -> None:
                events.append(evt)
                if orig_on_event is not None:
                    res = orig_on_event(evt)
                    if asyncio.iscoroutine(res):
                        await res

            hub._on_event = _capture
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.start()
            try:
                await asyncio.wait_for(store.hold_write_started.wait(), timeout=2.0)
                reconnect_task = asyncio.create_task(hub.trigger_reconnect())
                await asyncio.sleep(0.01)
                store.allow_hold_write.set()
                await asyncio.wait_for(reconnect_task, timeout=2.0)
                await asyncio.sleep(0.03)
                assert dial_count == 1
                assert hub.hub_paused is True
                assert hub.pause_reason == "provider_restriction_uncertain"
                assert svc._provider_restriction_uncertain is True
                assert any(
                    isinstance(e, SignalRDisconnectedEvent)
                    and e.code == "provider_restriction_uncertain"
                    and e.will_reconnect is False
                    for e in events
                )
            finally:
                store.allow_hold_write.set()
                await svc.stop()
    finally:
        store.close()
