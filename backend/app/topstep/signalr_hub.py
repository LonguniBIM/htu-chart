"""Read-only TopstepX SignalR Market Hub transport client (F03, R03, ARCH-003, SEC-001)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import logging
import math
import secrets
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import websockets
import websockets.exceptions
from websockets.protocol import State as WsProtocolState

from app.config import Settings, validate_market_hub_url
from app.security import SecretRedactionFilter, redact_secrets
from app.topstep.auth import TopstepAuthService
from app.topstep.errors import (
    AuthBackoffError,
    TopstepAuthError,
    extract_retry_after_header,
    parse_retry_after_header,
)

logger = logging.getLogger("topstep_chart.signalr")

SIGNALR_RECORD_SEPARATOR = "\x1e"
SIGNALR_HANDSHAKE_FRAME = json.dumps({"protocol": "json", "version": 1}, separators=(",", ":")) + (
    SIGNALR_RECORD_SEPARATOR
)
SIGNALR_PING_FRAME = json.dumps({"type": 6}, separators=(",", ":")) + SIGNALR_RECORD_SEPARATOR


class _NoRedirectWsConnect(websockets.connect):
    """Reject all HTTP 3xx redirects so Market Hub connections never leave /hubs/market."""

    def process_redirect(self, exc: Exception) -> Exception | str:
        return exc


class SignalRWebSocketTransport(Protocol):
    """Minimal async WebSocket transport interface for injectable SignalR testing."""

    async def send(self, data: str) -> Any:
        """Send a text frame to the SignalR server."""

    async def recv(self) -> str | bytes:
        """Receive the next frame from the SignalR server."""

    async def close(self) -> Any:
        """Close the underlying WebSocket transport."""


WsConnectFactory = Callable[[str, dict[str, str]], Awaitable[SignalRWebSocketTransport]]
TokenProvider = Callable[[], Awaitable[str]]
SecretsProvider = Callable[[], Iterable[str]]


@dataclass(frozen=True)
class SignalRConnectedEvent:
    """Lifecycle event emitted after SignalR handshake and initial subscriptions."""

    contracts: tuple[str, ...]
    live_mode: bool
    connected_monotonic: float
    pre_connect_overflow_count: int = 0
    pre_connect_overflow_buckets: tuple[tuple[str, int], ...] = ()


@dataclass(frozen=True)
class SignalRDisconnectedEvent:
    """Lifecycle event emitted when the SignalR connection drops or shuts down."""

    reason: str
    will_reconnect: bool
    disconnected_monotonic: float
    session_id: int = 0
    code: str = "transport_error"
    was_connected: bool = True


@dataclass(frozen=True)
class SignalRTeardownEvent:
    """Authoritative terminal teardown event emitted once per allocated transport owner."""

    session_id: int
    confirmed_closed: bool
    pause_reason: str | None = None
    error: str | None = None
    occurred_monotonic: float = 0.0


@dataclass(frozen=True)
class CloseOutcome:
    """Result of verifying terminal transport closure."""

    confirmed_closed: bool
    error: str | None = None


@dataclass(frozen=True)
class _LifecycleSignal:
    """Classified MarketHub terminal lifecycle signal across all 4 protocol phases."""

    code: str
    reason: str
    invalidate_jwt: bool


@dataclass(frozen=True)
class SignalRTickEvent:
    """Normalized market tick/quote event parsed from SignalR Market Hub."""

    contract_id: str
    live_mode: bool
    timestamp_utc_sec: float
    price: float
    volume: float
    source_target: str
    received_monotonic: float


@dataclass(frozen=True)
class SignalRMalformedTickEvent:
    """Malformed market tick/quote payload rejected during SignalR parsing (R04)."""

    contract_id: str | None
    live_mode: bool
    reason: str
    issue_code: str
    raw_summary: str
    bar_time: int | None
    received_monotonic: float


@dataclass(frozen=True)
class SignalRErrorEvent:
    """Redacted transport or protocol error observed by SignalRMarketHub."""

    message: str
    occurred_monotonic: float


SignalREvent = (
    SignalRConnectedEvent
    | SignalRDisconnectedEvent
    | SignalRTeardownEvent
    | SignalRTickEvent
    | SignalRMalformedTickEvent
    | SignalRErrorEvent
)
EventCallback = Callable[[SignalREvent], Awaitable[None] | None]
QueueOverflowCallback = Callable[[SignalREvent, int], Awaitable[None] | None]
AllocateSessionCallback = Callable[[], int | None]
BeforeConnectCallback = Callable[[], Awaitable[bool] | bool]
ConnectOutcomeCallback = Callable[[str, float, bool, str], Awaitable[bool] | bool]


def _extract_http_429_retry_after(exc: BaseException) -> tuple[bool, bool, float | None]:
    """Detect WebSocket HTTP 429 and parse RFC 9110 Retry-After if present."""
    if isinstance(exc, AuthBackoffError):
        return False, False, None

    headers: Any = None
    is_429 = False
    if isinstance(exc, websockets.exceptions.InvalidStatus):
        resp = getattr(exc, "response", None)
        if resp is not None and getattr(resp, "status_code", None) == 429:
            is_429 = True
            headers = getattr(resp, "headers", None)
    elif getattr(exc, "status_code", None) == 429:
        is_429 = True
        headers = getattr(exc, "headers", None)
        if headers is None:
            resp = getattr(exc, "response", None)
            headers = getattr(resp, "headers", None) if resp is not None else None

    if not is_429:
        return False, False, None

    try:
        raw_retry_after = extract_retry_after_header(headers)
        valid, delay = parse_retry_after_header(raw_retry_after)
        return True, valid, delay
    except Exception:
        return True, False, None


def _is_market_data_session_replaced_result(result: Any) -> bool:
    """Return True iff completion result encodes documented MarketDataSessionReplaced = 4."""
    if isinstance(result, int) and not isinstance(result, bool):
        return result == 4
    if isinstance(result, str):
        return result.strip().lower() == "marketdatasessionreplaced"
    if isinstance(result, Mapping):
        if result.get("success") is True:
            return False
        for key in ("errorCode", "code"):
            val = result.get(key)
            if isinstance(val, int) and not isinstance(val, bool) and val == 4:
                return True
            if isinstance(val, str) and val.strip().lower() == "marketdatasessionreplaced":
                return True
    return False


def _is_normal_completion_result(result: Any) -> bool:
    """Return True iff tracked subscription completion result indicates clean success."""
    if result is None:
        return True
    if isinstance(result, bool):
        return result is True
    if isinstance(result, int):
        return result == 0
    if isinstance(result, Mapping):
        return result.get("success") is True
    return False


def _is_terminal_ws_closed(ws: SignalRWebSocketTransport) -> bool | None:
    """Return True/False when ws exposes State/closed/is_closing, or None for mocks."""
    state = getattr(ws, "state", None)
    if state is None:
        proto = getattr(ws, "protocol", None)
        state = getattr(proto, "state", None) if proto is not None else None
    if state is not None:
        return state == WsProtocolState.CLOSED
    closed_attr = getattr(ws, "closed", None)
    if closed_attr is not None:
        return bool(closed_attr)
    is_closing = getattr(ws, "is_closing", None)
    if callable(is_closing) and is_closing():
        return False
    return None


def _is_conclusive_connect_failure(exc: Exception) -> bool:
    """Return True iff pre-handshake connect error conclusively excluded rate-limit hold."""
    if isinstance(exc, TimeoutError):
        return False
    return isinstance(
        exc,
        (
            OSError,
            websockets.exceptions.InvalidStatus,
            websockets.exceptions.InvalidHandshake,
            TopstepAuthError,
            ConnectionError,
            json.JSONDecodeError,
        ),
    )


def _validate_market_hub_url(url: str) -> str:
    return validate_market_hub_url(url)


def _build_authenticated_ws_url(base_url: str, token: str) -> str:
    parsed = urlparse(base_url)
    query_pairs = [
        (k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k != "access_token"
    ]
    query_pairs.append(("access_token", token))
    return urlunparse(parsed._replace(query=urlencode(query_pairs)))


def _parse_signalr_timestamp(raw_ts: Any) -> float | None:
    max_epoch_sec = 4_102_444_800.0  # 2100-01-01T00:00:00Z
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, (int, float)):
        try:
            fval = float(raw_ts)
        except (ValueError, TypeError, OverflowError):
            return None
        if not math.isfinite(fval):
            return None
        # Convert millisecond epochs if upstream sends JS epoch ms.
        if fval > 10_000_000_000:
            fval = fval / 1000.0
        if fval < 0.0 or fval > max_epoch_sec:
            return None
        return fval
    if isinstance(raw_ts, str):
        cleaned = raw_ts.strip()
        if not cleaned:
            return None
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(cleaned)
        except ValueError:
            return None
        if dt.tzinfo is None or dt.utcoffset() is None:
            dt = dt.replace(tzinfo=UTC)
        ts_val = dt.timestamp()
        if ts_val < 0.0 or ts_val > max_epoch_sec:
            return None
        return ts_val
    return None


def _parse_finite_number(val: Any) -> float | None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    try:
        fval = float(val)
    except OverflowError:
        return None
    if not math.isfinite(fval):
        return None
    return fval


def parse_market_hub_frames_partial(
    raw_message: str | bytes,
) -> tuple[list[dict[str, Any]], json.JSONDecodeError | None]:
    """Decode valid 0x1e-delimited SignalR JSON frames, returning any malformed trailing error."""
    if isinstance(raw_message, bytes):
        text = raw_message.decode("utf-8", errors="replace")
    else:
        text = raw_message

    frames: list[dict[str, Any]] = []
    parse_error: json.JSONDecodeError | None = None
    for chunk in text.split(SIGNALR_RECORD_SEPARATOR):
        stripped = chunk.strip()
        if not stripped:
            continue
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            parse_error = exc
            break
        if isinstance(parsed, dict):
            frames.append(parsed)
    return frames, parse_error


def parse_market_hub_frames(raw_message: str | bytes) -> list[dict[str, Any]]:
    """Decode one or more SignalR JSON frames delimited by record separator 0x1e."""
    frames, parse_error = parse_market_hub_frames_partial(raw_message)
    if parse_error is not None:
        raise parse_error
    return frames


def _extract_item_timestamp(item: Mapping[str, Any]) -> int | None:
    raw_ts: Any = None
    for ts_key in ("timestamp", "lastUpdated", "t", "ts"):
        if ts_key in item and item[ts_key] is not None:
            raw_ts = item[ts_key]
            break
    ts_val = _parse_signalr_timestamp(raw_ts)
    return int(math.floor(ts_val)) if ts_val is not None else None


def parse_market_invocation_events(
    frame: Mapping[str, Any],
    *,
    live_mode: bool,
    received_monotonic: float,
) -> list[SignalRTickEvent | SignalRMalformedTickEvent]:
    """Extract ticks and malformed-tick quarantine events from a SignalR invocation."""
    if frame.get("type") != 1:
        return []
    target = str(frame.get("target") or "")
    target_lower = target.lower()
    if target_lower not in {"gatewayquote", "gatewaytrade"}:
        return []

    args = frame.get("arguments")
    if not isinstance(args, list) or not args:
        return []

    default_contract: str | None = None
    payload_items: list[Any] = []
    if len(args) >= 2 and isinstance(args[0], str):
        default_contract = args[0].strip().upper() or None
        second = args[1]
        if isinstance(second, list):
            payload_items.extend(second)
        else:
            payload_items.append(second)
    elif isinstance(args[0], list):
        payload_items.extend(args[0])
    else:
        payload_items.append(args[0])

    events: list[SignalRTickEvent | SignalRMalformedTickEvent] = []
    for item in payload_items:
        raw_summary = json.dumps(item, default=str)[:512]
        if not isinstance(item, Mapping):
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=default_contract,
                    live_mode=live_mode,
                    reason=(
                        f"Malformed {target or 'market'} payload element type: "
                        f"{type(item).__name__}"
                    ),
                    issue_code="malformed_tick_payload",
                    raw_summary=raw_summary,
                    bar_time=None,
                    received_monotonic=received_monotonic,
                )
            )
            continue
        # Require explicit contractId or callback contract; reject conflicting values.
        raw_item_cid = item.get("contractId")
        item_cid_norm = (
            raw_item_cid.strip().upper()
            if isinstance(raw_item_cid, str) and raw_item_cid.strip()
            else None
        )
        if (
            item_cid_norm is not None
            and default_contract is not None
            and item_cid_norm != default_contract
        ):
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=default_contract,
                    live_mode=live_mode,
                    reason=(
                        f"Conflicting SignalR contractId {item_cid_norm!r} "
                        f"vs callback {default_contract!r}"
                    ),
                    issue_code="conflicting_contract_id",
                    raw_summary=raw_summary,
                    bar_time=_extract_item_timestamp(item),
                    received_monotonic=received_monotonic,
                )
            )
            continue
        raw_cid = item_cid_norm or default_contract
        if not isinstance(raw_cid, str) or not raw_cid.strip():
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=default_contract,
                    live_mode=live_mode,
                    reason="Missing or empty SignalR contractId",
                    issue_code="invalid_contract",
                    raw_summary=raw_summary,
                    bar_time=_extract_item_timestamp(item),
                    received_monotonic=received_monotonic,
                )
            )
            continue
        cid = raw_cid.strip().upper()
        best_bar_time = _extract_item_timestamp(item)

        raw_price: Any = None
        for price_key in ("lastPrice", "price", "tradePrice", "p", "c"):
            if price_key in item and item[price_key] is not None:
                raw_price = item[price_key]
                break
        if raw_price is None:
            if target_lower == "gatewayquote":
                bid_ask_values = [
                    item[k]
                    for k in ("bestBid", "bestAsk")
                    if k in item and item[k] is not None
                ]
                if bid_ask_values:
                    parsed_bid_ask = [_parse_finite_number(val) for val in bid_ask_values]
                    if all(val is not None and val > 0.0 for val in parsed_bid_ask):
                        # TopstepX GatewayQuote pushes L1 bid/ask updates without lastPrice;
                        # ignore silently since they do not represent trade ticks or corrupted bars.
                        continue
                    events.append(
                        SignalRMalformedTickEvent(
                            contract_id=cid,
                            live_mode=live_mode,
                            reason=f"Invalid bid/ask price in {target} L1 quote",
                            issue_code="invalid_price",
                            raw_summary=raw_summary,
                            bar_time=best_bar_time,
                            received_monotonic=received_monotonic,
                        )
                    )
                    continue
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=cid,
                    live_mode=live_mode,
                    reason=f"Missing price in {target} tick",
                    issue_code="missing_price",
                    raw_summary=raw_summary,
                    bar_time=best_bar_time,
                    received_monotonic=received_monotonic,
                )
            )
            continue
        price = _parse_finite_number(raw_price)
        if price is None or price <= 0.0:
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=cid,
                    live_mode=live_mode,
                    reason=f"Invalid price {raw_price!r} in {target} tick",
                    issue_code="invalid_price",
                    raw_summary=raw_summary,
                    bar_time=best_bar_time,
                    received_monotonic=received_monotonic,
                )
            )
            continue

        # GatewayQuote carries cumulative session volume; only GatewayTrade volume is incremental.
        if target_lower == "gatewayquote":
            volume = 0.0
        else:
            raw_vol: Any = None
            for vol_key in ("volume", "size", "qty", "v"):
                if vol_key in item and item[vol_key] is not None:
                    raw_vol = item[vol_key]
                    break
            if raw_vol is None:
                events.append(
                    SignalRMalformedTickEvent(
                        contract_id=cid,
                        live_mode=live_mode,
                        reason=f"Missing trade volume in {target} tick",
                        issue_code="missing_volume",
                        raw_summary=raw_summary,
                        bar_time=best_bar_time,
                        received_monotonic=received_monotonic,
                    )
                )
                continue
            parsed_vol = _parse_finite_number(raw_vol)
            if parsed_vol is None or parsed_vol < 0.0:
                events.append(
                    SignalRMalformedTickEvent(
                        contract_id=cid,
                        live_mode=live_mode,
                        reason=f"Invalid trade volume {raw_vol!r} in {target} tick",
                        issue_code="negative_volume"
                        if parsed_vol is not None and parsed_vol < 0.0
                        else "invalid_volume",
                        raw_summary=raw_summary,
                        bar_time=best_bar_time,
                        received_monotonic=received_monotonic,
                    )
                )
                continue
            volume = parsed_vol

        raw_ts: Any = None
        for ts_key in ("timestamp", "lastUpdated", "t", "ts"):
            if ts_key in item and item[ts_key] is not None:
                raw_ts = item[ts_key]
                break
        ts_sec = _parse_signalr_timestamp(raw_ts)
        if ts_sec is None:
            events.append(
                SignalRMalformedTickEvent(
                    contract_id=cid,
                    live_mode=live_mode,
                    reason=f"Invalid timestamp {raw_ts!r} in {target} tick",
                    issue_code="invalid_timestamp",
                    raw_summary=raw_summary,
                    bar_time=None,
                    received_monotonic=received_monotonic,
                )
            )
            continue

        events.append(
            SignalRTickEvent(
                contract_id=cid,
                live_mode=live_mode,
                timestamp_utc_sec=ts_sec,
                price=price,
                volume=volume,
                source_target=target,
                received_monotonic=received_monotonic,
            )
        )
    return events


def extract_ticks_from_invocation(
    frame: Mapping[str, Any],
    *,
    live_mode: bool,
    received_monotonic: float,
) -> list[SignalRTickEvent]:
    """Extract normalized market ticks from a SignalR GatewayQuote/GatewayTrade frame."""
    return [
        evt
        for evt in parse_market_invocation_events(
            frame,
            live_mode=live_mode,
            received_monotonic=received_monotonic,
        )
        if isinstance(evt, SignalRTickEvent)
    ]


class SignalRMarketHub:
    """Single read-only SignalR Market Hub connection with backoff reconnect and heartbeat."""

    def __init__(
        self,
        settings: Settings,
        *,
        auth_service: TopstepAuthService | None = None,
        token_provider: TokenProvider | None = None,
        extra_secrets_provider: SecretsProvider | None = None,
        ws_factory: WsConnectFactory | None = None,
        on_event: EventCallback | None = None,
        event_queue: asyncio.Queue[SignalREvent] | None = None,
        on_queue_overflow: QueueOverflowCallback | None = None,
        contracts: Sequence[str] = (),
        live_mode: bool | None = None,
        reconnect_initial_delay_sec: float | None = None,
        reconnect_max_delay_sec: float | None = None,
        ping_interval_sec: float | None = None,
        heartbeat_timeout_sec: float | None = None,
        connect_timeout_sec: float | None = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
        allocate_session: AllocateSessionCallback | None = None,
        on_check_admission: BeforeConnectCallback | None = None,
        on_before_connect: BeforeConnectCallback | None = None,
        on_connect_outcome: ConnectOutcomeCallback | None = None,
    ) -> None:
        self._settings = settings
        self._base_url = _validate_market_hub_url(settings.topstepx_rtc_url)
        self._auth_service = auth_service
        self._token_provider = token_provider
        self._extra_secrets_provider = extra_secrets_provider
        self._ws_factory = ws_factory or self._default_ws_connect
        self._on_event = on_event
        self._event_queue = event_queue
        self._on_queue_overflow = on_queue_overflow
        self._queue_overflow_count = 0
        self._pending_overflow_error = False
        self._mono_clock = monotonic_clock
        self._allocate_session = allocate_session
        self._on_check_admission = on_check_admission
        self._on_before_connect = on_before_connect
        self._on_connect_outcome = on_connect_outcome

        self._contracts: list[str] = self._normalize_contracts(contracts)
        if live_mode is not None:
            self._live_mode = bool(live_mode)
        elif auth_service is not None:
            self._live_mode = auth_service.live
        else:
            self._live_mode = settings.topstepx_live

        self._initial_delay = (
            reconnect_initial_delay_sec
            if reconnect_initial_delay_sec is not None
            else settings.signalr_reconnect_initial_delay_sec
        )
        self._max_delay = (
            reconnect_max_delay_sec
            if reconnect_max_delay_sec is not None
            else settings.signalr_reconnect_max_delay_sec
        )
        self._ping_interval = (
            ping_interval_sec
            if ping_interval_sec is not None
            else settings.signalr_ping_interval_sec
        )
        self._heartbeat_timeout = (
            heartbeat_timeout_sec
            if heartbeat_timeout_sec is not None
            else settings.signalr_heartbeat_timeout_sec
        )
        self._connect_timeout = (
            connect_timeout_sec
            if connect_timeout_sec is not None
            else settings.upstream_connect_timeout_sec
        )

        self._ws: SignalRWebSocketTransport | None = None
        self._connected = False
        self._session_connected_and_subscribed = False
        self._connected_token_digest: str | None = None
        self._stopping = False
        self._invocation_seq = 0
        self._last_event_monotonic: float | None = None
        self._task: asyncio.Task[None] | None = None
        self._active_session_task: asyncio.Task[None] | None = None
        self._session_generation = 0
        self._standalone_session_seq = 0
        self._consecutive_replaced_count = 0
        self._consecutive_429_count = 0
        self._replacement_cooldown_until_mono: float | None = None
        self._rate_limit_cooldown_until_mono: float | None = None
        self._auth_backoff_until_mono: float | None = None
        self._hub_paused = False
        self._pause_reason: str | None = None
        self._transport_unverified = False
        self._last_disconnect_code: str | None = None
        self._last_error: str | None = None
        self._session_connected_mono: float | None = None
        self._session_received_valid_tick = False
        self._reconnect_now_event = asyncio.Event()
        self._send_lock = asyncio.Lock()
        self._recent_tokens: deque[str] = deque(maxlen=4)
        self._pending_subscriptions: dict[str, tuple[str, str, float]] = {}
        self._pending_ack_futures: dict[str, asyncio.Future[None]] = {}
        self._subscribed_contracts: set[str] = set()
        self._sub_sync_lock = asyncio.Lock()
        self._ws_logger = logging.getLogger(f"topstep_chart.signalr.ws.{id(self)}")
        self._ws_logger.filters = [
            flt for flt in self._ws_logger.filters if not isinstance(flt, SecretRedactionFilter)
        ]
        self._ws_logger.addFilter(SecretRedactionFilter(self._collect_secrets))

    def set_lifecycle_callbacks(
        self,
        *,
        allocate_session: AllocateSessionCallback | None = None,
        on_check_admission: BeforeConnectCallback | None = None,
        on_before_connect: BeforeConnectCallback | None = None,
        on_connect_outcome: ConnectOutcomeCallback | None = None,
    ) -> None:
        """Wire BV-01/BV-02 admission and persistence callbacks without storage coupling."""
        self._allocate_session = allocate_session
        self._on_check_admission = on_check_admission
        self._on_before_connect = on_before_connect
        self._on_connect_outcome = on_connect_outcome

    @property
    def hub_paused(self) -> bool:
        """Return True when the hub is paused awaiting manual resume or clean restart."""
        return self._hub_paused

    @property
    def pause_reason(self) -> str | None:
        """Return current pause reason if hub_paused is True."""
        return self._pause_reason

    @property
    def transport_unverified(self) -> bool:
        """Return True when a transport failed verified terminal closure."""
        return self._transport_unverified

    @property
    def last_disconnect_code(self) -> str | None:
        """Return typed disconnect code of the latest disconnect event."""
        return self._last_disconnect_code

    @property
    def consecutive_replaced_count(self) -> int:
        """Return count of consecutive MarketDataReplaced events since last healthy reset."""
        return self._consecutive_replaced_count

    @property
    def cooldown_remaining_sec(self) -> float:
        """Return remaining active provider/replacement cooldown seconds (>= 0.0)."""
        now_mono = self._mono_clock()
        rem = 0.0
        for deadline in (
            self._replacement_cooldown_until_mono,
            self._rate_limit_cooldown_until_mono,
        ):
            if deadline is not None:
                rem = max(rem, deadline - now_mono)
        return rem

    def set_persisted_restriction(
        self,
        *,
        cooldown_until_mono: float | None = None,
        paused: bool = False,
        pause_reason: str | None = None,
    ) -> None:
        """Apply conservative BV-01 startup restriction without shortening active deadlines."""
        if cooldown_until_mono is not None:
            self._rate_limit_cooldown_until_mono = max(
                self._rate_limit_cooldown_until_mono or 0.0,
                cooldown_until_mono,
            )
        if paused:
            self._hub_paused = True
            self._pause_reason = pause_reason or self._pause_reason or "rate_limited_paused"

    def resume(self) -> bool:
        """Explicit operator resume from an eligible pause (never clears unverified teardown)."""
        if self._stopping or self._transport_unverified or not self._hub_paused:
            return False
        self._hub_paused = False
        self._pause_reason = None
        self._consecutive_replaced_count = 0
        self._consecutive_429_count = 0
        self._replacement_cooldown_until_mono = None
        self._rate_limit_cooldown_until_mono = None
        self._reconnect_now_event.set()
        return True

    @staticmethod
    def _normalize_contracts(contracts: Sequence[str]) -> list[str]:
        seen: set[str] = set()
        out: list[str] = []
        for raw in contracts:
            cleaned = str(raw).strip().upper()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                out.append(cleaned)
        return out

    @property
    def redacted_url(self) -> str:
        """Return Market Hub URL without query secrets."""
        return self._base_url

    @property
    def is_connected(self) -> bool:
        """Return True iff SignalR handshake succeeded and socket is active."""
        return self._connected

    @property
    def queue_overflow_count(self) -> int:
        """Return total number of SignalR hub events that hit a full event_queue."""
        return self._queue_overflow_count

    @property
    def connected_token_digest(self) -> str | None:
        """One-way SHA-256 hex digest of the JWT used for the active SignalR session."""
        return self._connected_token_digest

    @property
    def has_pending_subscriptions(self) -> bool:
        """Return True iff any subscription invocation is still awaiting type=3 completion."""
        return bool(self._pending_subscriptions)

    def has_pending_subscription(self, contract_id: str) -> bool:
        """Return True iff contract_id still has a pending subscribe type=3 completion."""
        norm = contract_id.strip().upper()
        return any(cid == norm for _tgt, cid, _ts in self._pending_subscriptions.values())

    @property
    def last_event_monotonic(self) -> float | None:
        """Return monotonic timestamp of the latest received SignalR frame."""
        return self._last_event_monotonic

    @property
    def contracts(self) -> tuple[str, ...]:
        """Currently registered contract IDs."""
        return tuple(self._contracts)

    @property
    def live_mode(self) -> bool:
        """Active live/sim feed mode."""
        return self._live_mode

    def _collect_secrets(self, *extra: str | None) -> tuple[str, ...]:
        secrets_set: set[str] = {
            s
            for s in (
                *extra,
                self._settings.topstepx_api_key,
                self._settings.app_password_hash,
                self._settings.app_session_secret,
            )
            if s
        }
        if self._auth_service is not None:
            secrets_set.update(self._auth_service.active_redaction_secrets())
        secrets_set.update(t for t in self._recent_tokens if t)
        if self._extra_secrets_provider is not None:
            secrets_set.update(s for s in self._extra_secrets_provider() if s)
        return tuple(sorted(secrets_set, key=len, reverse=True))

    def _redact(self, text: str, *extra: str | None) -> str:
        return redact_secrets(text, self._collect_secrets(*extra))

    async def _default_ws_connect(
        self,
        url: str,
        headers: dict[str, str],
    ) -> SignalRWebSocketTransport:
        return await _NoRedirectWsConnect(
            url,
            additional_headers=headers,
            open_timeout=self._connect_timeout,
            close_timeout=1.0,
            logger=self._ws_logger,
        )

    async def _get_token(self) -> str:
        if self._token_provider is not None:
            return await self._token_provider()
        if self._auth_service is not None:
            return await self._auth_service.ensure_token()
        raise RuntimeError("SignalRMarketHub requires token_provider or auth_service")

    def _make_overflow_error(self) -> SignalRErrorEvent:
        return SignalRErrorEvent(
            message=(
                "SignalR event_queue overflowed "
                f"(count={self._queue_overflow_count}); resync required"
            ),
            occurred_monotonic=time.monotonic(),
        )

    def _surface_queue_overflow(self, dropped_event: SignalREvent) -> None:
        if self._event_queue is None:
            return
        items: list[SignalREvent] = []
        while True:
            try:
                item = self._event_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._event_queue.task_done()
            items.append(item)

        overflow_err = self._make_overflow_error()
        if isinstance(
            dropped_event,
            (
                SignalRConnectedEvent,
                SignalRDisconnectedEvent,
                SignalRTeardownEvent,
                SignalRErrorEvent,
            ),
        ):
            tail_event: SignalREvent = dropped_event
        else:
            tail_event = overflow_err

        placed_overflow_err = False
        maxsize = self._event_queue.maxsize
        if maxsize > 0:
            # Evict oldest non-lifecycle item first (ticks before errors)
            # so lifecycle events stay in strict FIFO order.
            while len(items) >= maxsize:
                evict_idx = next(
                    (
                        idx
                        for idx, ev in enumerate(items)
                        if not isinstance(
                            ev,
                            (
                                SignalRConnectedEvent,
                                SignalRDisconnectedEvent,
                                SignalRTeardownEvent,
                                SignalRErrorEvent,
                            ),
                        )
                    ),
                    None,
                )
                if evict_idx is None:
                    evict_idx = next(
                        (
                            idx
                            for idx, ev in enumerate(items)
                            if isinstance(ev, SignalRErrorEvent)
                        ),
                        None,
                    )
                if evict_idx is None:
                    break
                items.pop(evict_idx)

            if len(items) >= maxsize and isinstance(
                dropped_event,
                (SignalRDisconnectedEvent, SignalRConnectedEvent),
            ):
                items.pop(0)
            if len(items) < maxsize:
                items.append(tail_event)
                if tail_event is overflow_err:
                    placed_overflow_err = True
        else:
            items.append(tail_event)
            if tail_event is overflow_err:
                placed_overflow_err = True

        if placed_overflow_err:
            self._pending_overflow_error = False
        elif tail_event is overflow_err:
            self._pending_overflow_error = True

        for ev in items:
            with contextlib.suppress(asyncio.QueueFull):
                self._event_queue.put_nowait(ev)

    async def _emit(self, event: SignalREvent) -> None:
        if self._event_queue is not None:
            if self._pending_overflow_error:
                sticky_err = self._make_overflow_error()
                try:
                    self._event_queue.put_nowait(sticky_err)
                    self._pending_overflow_error = False
                except asyncio.QueueFull:
                    pass
            try:
                self._event_queue.put_nowait(event)
            except asyncio.QueueFull:
                self._queue_overflow_count += 1
                logger.warning(
                    "SignalR event_queue overflow (count=%d, dropped=%s)",
                    self._queue_overflow_count,
                    type(event).__name__,
                )
                self._surface_queue_overflow(event)
                if self._on_queue_overflow is not None:
                    cb_res = self._on_queue_overflow(event, self._queue_overflow_count)
                    if inspect.isawaitable(cb_res):
                        await cb_res
        if self._on_event is not None:
            res = self._on_event(event)
            if inspect.isawaitable(res):
                await res

    def _next_invocation_id(self) -> str:
        self._invocation_seq += 1
        return str(self._invocation_seq)

    async def _send_raw(self, ws: SignalRWebSocketTransport, frame: str) -> None:
        send_deadline = min(self._connect_timeout, self._heartbeat_timeout)
        try:
            async with asyncio.timeout(send_deadline):
                async with self._send_lock:
                    await ws.send(frame)
        except TimeoutError as exc:
            raise TimeoutError(
                f"SignalR frame send exceeded {send_deadline}s deadline"
            ) from exc

    async def _send_invocation(
        self,
        ws: SignalRWebSocketTransport,
        target: str,
        arguments: list[Any],
        *,
        invocation_id: str | None = None,
    ) -> str:
        inv_id = invocation_id or self._next_invocation_id()
        payload = {
            "type": 1,
            "invocationId": inv_id,
            "target": target,
            "arguments": arguments,
        }
        frame = json.dumps(payload, separators=(",", ":")) + SIGNALR_RECORD_SEPARATOR
        await self._send_raw(ws, frame)
        return inv_id

    async def _subscribe_contract(
        self, ws: SignalRWebSocketTransport, contract_id: str
    ) -> list[asyncio.Future[None]]:
        loop = asyncio.get_running_loop()
        futures: list[asyncio.Future[None]] = []
        for target in ("SubscribeContractQuotes", "SubscribeContractTrades"):
            inv_id = self._next_invocation_id()
            fut: asyncio.Future[None] = loop.create_future()
            # Consume unawaited future errors when teardown occurs before gather.
            fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
            self._pending_subscriptions[inv_id] = (target, contract_id, time.monotonic())
            self._pending_ack_futures[inv_id] = fut
            try:
                await self._send_invocation(ws, target, [contract_id], invocation_id=inv_id)
            except BaseException:
                self._clear_pending_contract_subscriptions(contract_id)
                raise
            futures.append(fut)
        return futures

    async def _unsubscribe_contract(self, ws: SignalRWebSocketTransport, contract_id: str) -> None:
        await self._send_invocation(ws, "UnsubscribeContractQuotes", [contract_id])
        await self._send_invocation(ws, "UnsubscribeContractTrades", [contract_id])

    async def _sync_session_subscriptions(
        self, ws: SignalRWebSocketTransport
    ) -> list[asyncio.Future[None]]:
        ack_futures: list[asyncio.Future[None]] = []
        async with self._sub_sync_lock:
            while self._ws is ws:
                desired = set(self._contracts)
                to_unsub = sorted(self._subscribed_contracts - desired)
                to_sub = sorted(desired - self._subscribed_contracts)
                if not to_unsub and not to_sub:
                    return ack_futures
                for removed in to_unsub:
                    self._subscribed_contracts.discard(removed)
                    self._clear_pending_contract_subscriptions(removed)
                    with contextlib.suppress(Exception):
                        await self._unsubscribe_contract(ws, removed)
                for added in to_sub:
                    self._subscribed_contracts.add(added)
                    try:
                        ack_futures.extend(await self._subscribe_contract(ws, added))
                    except BaseException:
                        self._clear_pending_contract_subscriptions(added)
                        unsub_task = asyncio.create_task(
                            self._unsubscribe_contract(ws, added)
                        )
                        unsub_task.add_done_callback(
                            lambda t: t.exception() if not t.cancelled() else None
                        )
                        unsub_ok = False
                        with contextlib.suppress(Exception):
                            await asyncio.shield(unsub_task)
                            unsub_ok = True
                        if unsub_ok:
                            self._subscribed_contracts.discard(added)
                        raise
        return ack_futures

    async def update_contracts(
        self,
        contracts: Sequence[str],
        *,
        live_mode: bool | None = None,
    ) -> None:
        """Update active contract subscriptions and await dynamic subscribe ACK with timeout."""
        new_contracts = self._normalize_contracts(contracts)
        self._contracts = new_contracts

        if live_mode is not None and bool(live_mode) != self._live_mode:
            self._live_mode = bool(live_mode)
            await self.trigger_reconnect()
            return

        ws = self._ws
        if ws is not None and self._connected:
            try:
                ack_futures = await self._sync_session_subscriptions(ws)
                if ack_futures:
                    ack_timeout = min(self._connect_timeout, self._heartbeat_timeout)
                    await asyncio.wait_for(
                        asyncio.gather(*ack_futures),
                        timeout=ack_timeout,
                    )
            except Exception as exc:
                safe_err = self._redact(str(exc) or type(exc).__name__)
                logger.warning("SignalR dynamic contract sync failed: %s", safe_err)
                await self.trigger_reconnect()

    async def trigger_reconnect(self) -> None:
        """Force an immediate reconnect cycle (never clearing pause or shortening cooldown)."""
        if self._hub_paused or self._transport_unverified:
            return
        self._session_generation += 1
        if self.cooldown_remaining_sec <= 0.0:
            self._reconnect_now_event.set()
        session_task = self._active_session_task
        if session_task is not None and not session_task.done():
            session_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await session_task

    def start(self) -> asyncio.Task[None]:
        """Start the background SignalR Market Hub loop if not already running or paused."""
        if self._task is not None and not self._task.done():
            return self._task
        self._stopping = False
        if self._hub_paused or self._transport_unverified:
            return asyncio.create_task(asyncio.sleep(0), name="signalr-paused-noop")
        self._task = asyncio.create_task(self.run(), name="signalr-market-hub")
        return self._task

    async def stop(self) -> None:
        """Stop the background loop and await single-owner transport teardown."""
        self._stopping = True
        self._session_generation += 1
        self._reconnect_now_event.set()
        session_task = self._active_session_task
        if session_task is not None and not session_task.done():
            session_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await session_task
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._active_session_task = None
        self._task = None
        self._ws = None
        self._connected = False
        self._stopping = False

    async def _close_transport(self, ws: SignalRWebSocketTransport | None) -> CloseOutcome:
        """Verify terminal closure (State.CLOSED or clean mock close), aborting on timeout."""
        if ws is None:
            return CloseOutcome(confirmed_closed=True, error=None)
        close_timeout = self._settings.signalr_teardown_close_timeout_sec
        close_err: str | None = None
        try:
            await asyncio.wait_for(ws.close(), timeout=close_timeout)
        except TimeoutError:
            close_err = f"WebSocket close timed out after {close_timeout:.2f}s"
        except Exception as exc:
            close_err = self._redact(str(exc) or type(exc).__name__)

        terminal_closed = _is_terminal_ws_closed(ws)
        if close_err is None and terminal_closed is not False:
            return CloseOutcome(confirmed_closed=True, error=None)

        if close_err is None and terminal_closed is False:
            close_err = "WebSocket did not reach terminal State.CLOSED after close()"

        transport = getattr(ws, "transport", None)
        if transport is not None and callable(getattr(transport, "abort", None)):
            with contextlib.suppress(Exception):
                transport.abort()
            wait_closed = getattr(ws, "wait_closed", None)
            if callable(wait_closed):
                with contextlib.suppress(Exception, TimeoutError):
                    await asyncio.wait_for(wait_closed(), timeout=0.25)
            else:
                abort_deadline = self._mono_clock() + 0.25
                while self._mono_clock() < abort_deadline:
                    if _is_terminal_ws_closed(ws) is True:
                        break
                    await asyncio.sleep(0.01)

        if _is_terminal_ws_closed(ws) is True:
            return CloseOutcome(confirmed_closed=True, error=None)

        return CloseOutcome(
            confirmed_closed=False,
            error=close_err or "Transport failed to reach terminal State.CLOSED",
        )

    async def _heartbeat_loop(self, ws: SignalRWebSocketTransport) -> None:
        check_interval = max(0.05, min(self._ping_interval, self._heartbeat_timeout / 2.0))
        while not self._stopping:
            await asyncio.sleep(check_interval)
            now_mono = self._mono_clock()
            last_mono = self._last_event_monotonic
            if last_mono is not None and (now_mono - last_mono) > self._heartbeat_timeout:
                raise TimeoutError(
                    f"SignalR Market Hub heartbeat timeout after {self._heartbeat_timeout}s"
                )
            await self._send_raw(ws, SIGNALR_PING_FRAME)

    def _clear_pending_contract_subscriptions(self, contract_id: str) -> None:
        norm = contract_id.strip().upper()
        stale_ids = [
            inv_id
            for inv_id, (_tgt, cid, _ts) in self._pending_subscriptions.items()
            if cid.strip().upper() == norm
        ]
        for inv_id in stale_ids:
            self._pending_subscriptions.pop(inv_id, None)
            fut = self._pending_ack_futures.pop(inv_id, None)
            if fut is not None and not fut.done():
                fut.cancel()

    def _clear_pending_subscriptions(self, exc: BaseException | None = None) -> None:
        self._pending_subscriptions.clear()
        for fut in self._pending_ack_futures.values():
            if not fut.done():
                if exc is not None:
                    fut.set_exception(exc)
                else:
                    fut.cancel()
        self._pending_ack_futures.clear()

    def _handle_completion_frame(
        self, frame: Mapping[str, Any], token: str | None
    ) -> _LifecycleSignal | None:
        inv_id = frame.get("invocationId")
        inv_key = str(inv_id) if inv_id is not None else None
        sub_info = self._pending_subscriptions.pop(inv_key, None) if inv_key else None
        fut = self._pending_ack_futures.pop(inv_key, None) if inv_key else None
        err_msg = frame.get("error")
        if sub_info is None:
            if fut is not None and not fut.done():
                fut.cancel()
            if err_msg is not None:
                safe_err = self._redact(str(err_msg), token)[:200]
                logger.debug(
                    "Ignoring untracked SignalR type=3 completion error (invocation=%s): %s",
                    inv_id,
                    safe_err,
                )
            return None
        if err_msg is not None:
            err_text = str(err_msg) if str(err_msg) else "empty error"
            safe_err = self._redact(err_text, token)
            target_desc = f"{sub_info[0]}({sub_info[1]})"
            rej_exc = ConnectionError(f"SignalR invocation rejected ({target_desc}): {safe_err}")
            if fut is not None and not fut.done():
                fut.set_exception(rej_exc)
            raise rej_exc

        if sub_info is not None and sub_info[0] in {
            "SubscribeContractQuotes",
            "SubscribeContractTrades",
        }:
            result = frame.get("result")
            if _is_market_data_session_replaced_result(result):
                sig_exc = ConnectionError(
                    f"SignalR subscription replaced ({sub_info[0]}({sub_info[1]}))"
                )
                if fut is not None and not fut.done():
                    fut.set_exception(sig_exc)
                return _LifecycleSignal(
                    code="market_data_replaced",
                    reason=f"MarketDataSessionReplaced on {sub_info[0]}({sub_info[1]})",
                    invalidate_jwt=False,
                )
            if not _is_normal_completion_result(result):
                safe_res = self._redact(str(result), token)[:200]
                rej_exc = ConnectionError(
                    f"Unexpected SignalR completion result ({sub_info[0]}({sub_info[1]})): "
                    f"{safe_res}"
                )
                if fut is not None and not fut.done():
                    fut.set_exception(rej_exc)
                raise rej_exc

        if fut is not None and not fut.done():
            fut.set_result(None)
        return None

    def _build_frame_events(
        self,
        frame: Mapping[str, Any],
        *,
        recv_mono: float,
        token: str | None,
        live_mode: bool | None = None,
    ) -> list[SignalRTickEvent | SignalRMalformedTickEvent]:
        out: list[SignalRTickEvent | SignalRMalformedTickEvent] = []
        eff_live = self._live_mode if live_mode is None else live_mode
        for evt in parse_market_invocation_events(
            frame,
            live_mode=eff_live,
            received_monotonic=recv_mono,
        ):
            if isinstance(evt, SignalRMalformedTickEvent):
                evt = SignalRMalformedTickEvent(
                    contract_id=evt.contract_id,
                    live_mode=evt.live_mode,
                    reason=self._redact(evt.reason, token),
                    issue_code=evt.issue_code,
                    raw_summary=self._redact(evt.raw_summary, token),
                    bar_time=evt.bar_time,
                    received_monotonic=evt.received_monotonic,
                )
            out.append(evt)
        return out

    async def _emit_frame_events(
        self,
        frame: Mapping[str, Any],
        *,
        recv_mono: float,
        token: str | None,
        live_mode: bool | None = None,
    ) -> list[SignalRTickEvent | SignalRMalformedTickEvent]:
        events = self._build_frame_events(
            frame, recv_mono=recv_mono, token=token, live_mode=live_mode
        )
        for evt in events:
            await self._emit(evt)
        return events

    def _classify_frame(
        self,
        frame: Mapping[str, Any],
        *,
        recv_mono: float,
        token: str | None,
        live_mode: bool,
    ) -> tuple[_LifecycleSignal | None, list[SignalRTickEvent | SignalRMalformedTickEvent]]:
        """Unified 4-phase SignalR MarketHub frame classifier (DR-001)."""
        msg_type = frame.get("type")
        if msg_type == 6:
            return None, []
        if msg_type == 3:
            sig = self._handle_completion_frame(frame, token)
            return sig, []
        if msg_type == 7:
            err_detail = frame.get("error") or "Server sent SignalR close frame"
            return (
                _LifecycleSignal(
                    code="server_close",
                    reason=self._redact(str(err_detail), token),
                    invalidate_jwt=False,
                ),
                [],
            )
        if msg_type == 1:
            target = str(frame.get("target") or "").strip()
            target_lower = target.lower()
            if target_lower == "gatewaymarketdatareplaced":
                args = frame.get("arguments")
                detail = (
                    str(args[0])
                    if isinstance(args, list) and args and args[0] is not None
                    else "GatewayMarketDataReplaced"
                )
                return (
                    _LifecycleSignal(
                        code="market_data_replaced",
                        reason=self._redact(detail, token),
                        invalidate_jwt=False,
                    ),
                    [],
                )
            if target_lower == "gatewaylogout":
                args = frame.get("arguments")
                detail = (
                    str(args[0])
                    if isinstance(args, list) and args and args[0] is not None
                    else "GatewayLogout"
                )
                return (
                    _LifecycleSignal(
                        code="session_revoked",
                        reason=self._redact(detail, token),
                        invalidate_jwt=True,
                    ),
                    [],
                )
        return None, self._build_frame_events(
            frame, recv_mono=recv_mono, token=token, live_mode=live_mode
        )

    def _buffer_pre_connect_events(
        self,
        frame_events: Sequence[SignalRTickEvent | SignalRMalformedTickEvent],
        *,
        pre_connect_events: deque[SignalREvent],
        pre_connect_cap: int,
        overflow_buckets: set[tuple[str, int]],
    ) -> int:
        overflow_inc = 0
        for pre_evt in frame_events:
            if len(pre_connect_events) >= pre_connect_cap:
                overflow_inc += 1
                if isinstance(pre_evt, SignalRTickEvent):
                    overflow_buckets.add((pre_evt.contract_id, int(pre_evt.timestamp_utc_sec)))
                elif isinstance(pre_evt, SignalRMalformedTickEvent) and pre_evt.contract_id:
                    ts_val = (
                        pre_evt.bar_time if pre_evt.bar_time is not None else int(time.time())
                    )
                    overflow_buckets.add((pre_evt.contract_id, ts_val))
                continue
            pre_connect_events.append(pre_evt)
        return overflow_inc

    def _allocate_session_id(self) -> int | None:
        if self._allocate_session is not None:
            return self._allocate_session()
        if self._stopping or self._transport_unverified or self._hub_paused:
            return None
        self._standalone_session_seq += 1
        return self._standalone_session_seq

    async def _invoke_check_admission(self) -> bool:
        if self._on_check_admission is None:
            return True
        res = self._on_check_admission()
        if inspect.isawaitable(res):
            return bool(await res)
        return bool(res)

    async def _invoke_before_connect(self) -> bool:
        if self._on_before_connect is None:
            return True
        res = self._on_before_connect()
        if inspect.isawaitable(res):
            return bool(await res)
        return bool(res)

    async def _invoke_connect_outcome(
        self,
        kind: str,
        duration_sec: float,
        paused: bool,
        reason: str,
    ) -> bool:
        if self._on_connect_outcome is None:
            return True
        res = self._on_connect_outcome(kind, duration_sec, paused, reason)
        if inspect.isawaitable(res):
            return bool(await res)
        return bool(res)

    def _maybe_reset_healthy_replacement_count(self) -> None:
        if (
            self._connected
            and self._session_received_valid_tick
            and self._session_connected_mono is not None
            and (self._mono_clock() - self._session_connected_mono)
            >= self._settings.signalr_healthy_reset_sec
        ):
            self._consecutive_replaced_count = 0

    def _record_tick_activity(self, evt: SignalREvent) -> None:
        if (
            isinstance(evt, SignalRTickEvent)
            and evt.contract_id in self._contracts
            and evt.live_mode == self._live_mode
        ):
            self._session_received_valid_tick = True
            self._maybe_reset_healthy_replacement_count()

    def _apply_lifecycle_signal(
        self,
        sig: _LifecycleSignal,
        *,
        token_digest: str | None,
        token_epoch: int | None,
    ) -> None:
        self._last_disconnect_code = sig.code
        self._last_error = sig.reason
        if sig.invalidate_jwt:
            if self._auth_service is not None:
                self._auth_service.invalidate_token(
                    expected_digest=token_digest,
                    expected_epoch=token_epoch,
                    reason=sig.reason,
                )
            self._connected_token_digest = None

        if sig.code == "market_data_replaced":
            self._maybe_reset_healthy_replacement_count()
            self._consecutive_replaced_count += 1
            if self._consecutive_replaced_count > self._settings.signalr_replaced_max_retries:
                self._hub_paused = True
                self._pause_reason = "market_data_replaced_paused"
            else:
                exp = min(max(self._consecutive_replaced_count - 1, 0), 10)
                base = min(
                    self._max_delay,
                    self._settings.signalr_replaced_reconnect_delay_sec * (2**exp),
                )
                jitter_factor = 1.0 + (secrets.randbelow(201) / 1000.0)
                delay = min(self._max_delay, base * jitter_factor)
                deadline = self._mono_clock() + delay
                self._replacement_cooldown_until_mono = max(
                    self._replacement_cooldown_until_mono or 0.0,
                    deadline,
                )

    def _apply_429_policy(
        self,
        *,
        retry_after_valid: bool,
        retry_after_sec: float | None,
    ) -> tuple[float, bool]:
        self._consecutive_429_count += 1
        exp = min(max(self._consecutive_429_count - 1, 0), 10)
        local_base = min(
            self._settings.signalr_429_max_cooldown_sec,
            self._settings.signalr_429_cooldown_sec * (2**exp),
        )
        jitter_factor = 1.0 + (secrets.randbelow(201) / 1000.0)
        local_delay = min(
            self._settings.signalr_429_max_cooldown_sec,
            local_base * jitter_factor,
        )
        paused = False
        if retry_after_valid and retry_after_sec is not None:
            if retry_after_sec > self._settings.signalr_429_pause_threshold_sec:
                cooldown_sec = retry_after_sec
                paused = True
                self._hub_paused = True
                self._pause_reason = "rate_limited_paused"
            elif retry_after_sec == 0.0:
                cooldown_sec = min(
                    self._settings.signalr_429_cooldown_sec,
                    max(1.0, self._initial_delay),
                )
            else:
                cooldown_sec = retry_after_sec
        else:
            cooldown_sec = local_delay

        deadline = self._mono_clock() + cooldown_sec
        self._rate_limit_cooldown_until_mono = max(
            self._rate_limit_cooldown_until_mono or 0.0,
            deadline,
        )
        self._last_disconnect_code = "rate_limited_paused" if paused else "rate_limited"
        return cooldown_sec, paused

    async def _await_shielded(self, coro: Awaitable[Any]) -> Any:
        task = asyncio.ensure_future(coro)
        cancelled: asyncio.CancelledError | None = None
        result: Any = None
        while True:
            try:
                result = await asyncio.shield(task)
                break
            except asyncio.CancelledError as exc:
                if cancelled is None:
                    cancelled = exc
                if task.done():
                    break
        if cancelled is not None:
            if not task.cancelled():
                with contextlib.suppress(BaseException):
                    task.exception()
            raise cancelled
        return result

    async def _run_single_session(self, session_gen: int | None = None) -> None:
        if self._stopping or self._transport_unverified or self._hub_paused:
            return
        session_id = self._allocate_session_id()
        if session_id is None or session_id <= 0:
            return

        token: str | None = None
        token_digest: str | None = None
        token_epoch: int | None = None
        ws: SignalRWebSocketTransport | None = None
        heartbeat_task: asyncio.Task[None] | None = None
        disconnect_reason = "Connection closed"
        disconnect_code: str | None = None
        handshake_confirmed = False
        pending_committed = False
        will_reconnect_override: bool | None = None
        eff_gen = self._session_generation if session_gen is None else session_gen

        try:
            try:
                admitted = await self._invoke_check_admission()
            except Exception as exc:
                admitted = False
                disconnect_reason = self._redact(str(exc) or type(exc).__name__)
            if not admitted:
                self._hub_paused = True
                self._pause_reason = self._pause_reason or "provider_restriction_uncertain"
                disconnect_code = self._pause_reason
                disconnect_reason = (
                    disconnect_reason
                    if disconnect_reason != "Connection closed"
                    else "Provider restriction admission refused"
                )
                will_reconnect_override = False
                return

            session_live = (
                self._auth_service.live if self._auth_service is not None else self._live_mode
            )
            token_epoch = (
                self._auth_service.auth_epoch if self._auth_service is not None else None
            )
            token = await asyncio.wait_for(self._get_token(), timeout=self._connect_timeout)
            if self._auth_service is not None:
                token_epoch = self._auth_service.auth_epoch
                session_live = self._auth_service.live
            if eff_gen != self._session_generation or self._stopping:
                raise asyncio.CancelledError

            pending_committed = (
                self._on_before_connect is not None or self._on_connect_outcome is not None
            )
            try:
                before_ok = await self._await_shielded(self._invoke_before_connect())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                before_ok = False
                disconnect_reason = self._redact(str(exc) or type(exc).__name__)
            if not before_ok:
                pending_committed = False
                self._hub_paused = True
                self._pause_reason = self._pause_reason or "provider_restriction_uncertain"
                disconnect_code = self._pause_reason
                disconnect_reason = (
                    disconnect_reason
                    if disconnect_reason != "Connection closed"
                    else "Provider restriction admission refused"
                )
                will_reconnect_override = False
                return

            if token:
                self._recent_tokens.append(token)
                token_digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
                self._connected_token_digest = token_digest
            else:
                token_digest = None
                self._connected_token_digest = None
            if self._auth_service is not None:
                self._live_mode = session_live
            auth_url = _build_authenticated_ws_url(self._base_url, token)
            headers = {"Authorization": f"Bearer {token}"}

            ws = await asyncio.wait_for(
                self._ws_factory(auth_url, headers),
                timeout=self._connect_timeout,
            )
            if eff_gen != self._session_generation or self._stopping:
                raise asyncio.CancelledError
            self._ws = ws

            await asyncio.wait_for(ws.send(SIGNALR_HANDSHAKE_FRAME), timeout=self._connect_timeout)
            handshake_raw = await asyncio.wait_for(ws.recv(), timeout=self._connect_timeout)
            handshake_frames, handshake_parse_err = parse_market_hub_frames_partial(handshake_raw)
            if not handshake_frames:
                if handshake_parse_err is not None:
                    raise handshake_parse_err
                raise ConnectionError("SignalR handshake returned empty response")
            first_frame = handshake_frames[0]
            if "type" in first_frame:
                sig, _ = self._classify_frame(
                    first_frame,
                    recv_mono=self._mono_clock(),
                    token=token,
                    live_mode=session_live,
                )
                if sig is not None:
                    self._apply_lifecycle_signal(
                        sig,
                        token_digest=token_digest,
                        token_epoch=token_epoch,
                    )
                    disconnect_code = sig.code
                    disconnect_reason = sig.reason
                    hold_ok = await self._await_shielded(
                        self._invoke_connect_outcome("HOLD", 0.0, False, sig.code)
                    )
                    if not hold_ok:
                        self._hub_paused = True
                        self._pause_reason = "provider_restriction_uncertain"
                        disconnect_code = "provider_restriction_uncertain"
                        will_reconnect_override = False
                    return
                raise ConnectionError("SignalR handshake missing ACK frame")
            if "error" in first_frame:
                err_val = first_frame.get("error")
                err_text = str(err_val) if err_val not in (None, "") else "empty error"
                raise ConnectionError(f"SignalR handshake error: {self._redact(err_text, token)}")
            if not set(first_frame.keys()).issubset({"minorVersion"}):
                unexpected = ", ".join(sorted(str(k) for k in first_frame.keys()))
                raise ConnectionError(
                    "Unexpected SignalR handshake response keys: "
                    f"{self._redact(unexpected, token)}"
                )

            now_mono = self._mono_clock()
            self._last_event_monotonic = now_mono

            pre_connect_cap = max(1, self._settings.signalr_recovery_queue_maxsize)
            pre_connect_events: deque[SignalREvent] = deque(maxlen=pre_connect_cap)
            pre_connect_overflow = 0
            overflow_buckets: set[tuple[str, int]] = set()
            trailing_sig: _LifecycleSignal | None = None

            for trailing_frame in handshake_frames[1:]:
                sig, frame_events = self._classify_frame(
                    trailing_frame,
                    recv_mono=now_mono,
                    token=token,
                    live_mode=session_live,
                )
                if sig is not None:
                    trailing_sig = sig
                    break
                pre_connect_overflow += self._buffer_pre_connect_events(
                    frame_events,
                    pre_connect_events=pre_connect_events,
                    pre_connect_cap=pre_connect_cap,
                    overflow_buckets=overflow_buckets,
                )

            if trailing_sig is not None:
                self._apply_lifecycle_signal(
                    trailing_sig,
                    token_digest=token_digest,
                    token_epoch=token_epoch,
                )
                disconnect_code = trailing_sig.code
                disconnect_reason = trailing_sig.reason
            elif handshake_parse_err is not None:
                raise handshake_parse_err

            handshake_confirmed = True
            self._consecutive_429_count = 0
            clean_ok = await self._await_shielded(
                self._invoke_connect_outcome("CLEAN", 0.0, False, "")
            )
            if not clean_ok:
                self._hub_paused = True
                self._pause_reason = "provider_restriction_uncertain"
                disconnect_code = "provider_restriction_uncertain"
                disconnect_reason = "Failed to commit CLEAN hub restriction state"
                will_reconnect_override = False
                return
            if trailing_sig is not None:
                return

            self._clear_pending_subscriptions()
            self._subscribed_contracts.clear()

            await self._sync_session_subscriptions(ws)

            ack_timeout = min(self._connect_timeout, self._heartbeat_timeout)
            deadline_mono = self._mono_clock() + ack_timeout
            while self._pending_subscriptions or set(self._contracts) != self._subscribed_contracts:
                if set(self._contracts) != self._subscribed_contracts:
                    await self._sync_session_subscriptions(ws)
                    continue
                remaining = deadline_mono - self._mono_clock()
                if remaining <= 0:
                    pending_desc = ", ".join(
                        f"{tgt}({cid})" for tgt, cid, _ts in self._pending_subscriptions.values()
                    )
                    raise TimeoutError(
                        f"SignalR subscribe completion timed out after {ack_timeout}s "
                        f"waiting for: {pending_desc}"
                    )
                raw_msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                recv_mono = self._mono_clock()
                self._last_event_monotonic = recv_mono
                ack_frames, ack_parse_err = parse_market_hub_frames_partial(raw_msg)
                for frame in ack_frames:
                    sig, frame_events = self._classify_frame(
                        frame,
                        recv_mono=recv_mono,
                        token=token,
                        live_mode=session_live,
                    )
                    if sig is not None:
                        self._apply_lifecycle_signal(
                            sig,
                            token_digest=token_digest,
                            token_epoch=token_epoch,
                        )
                        disconnect_code = sig.code
                        disconnect_reason = sig.reason
                        return
                    pre_connect_overflow += self._buffer_pre_connect_events(
                        frame_events,
                        pre_connect_events=pre_connect_events,
                        pre_connect_cap=pre_connect_cap,
                        overflow_buckets=overflow_buckets,
                    )
                if ack_parse_err is not None:
                    raise ack_parse_err

            if self._stopping or eff_gen != self._session_generation:
                raise asyncio.CancelledError

            self._connected = True
            self._session_connected_and_subscribed = True
            self._session_connected_mono = self._mono_clock()
            self._session_received_valid_tick = False
            await self._emit(
                SignalRConnectedEvent(
                    contracts=tuple(self._contracts),
                    live_mode=session_live,
                    connected_monotonic=self._session_connected_mono,
                    pre_connect_overflow_count=pre_connect_overflow,
                    pre_connect_overflow_buckets=tuple(sorted(overflow_buckets)),
                )
            )
            for pre_evt in pre_connect_events:
                self._record_tick_activity(pre_evt)
                await self._emit(pre_evt)

            heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))
            while not self._stopping:
                ack_wait_timeout: float | None = None
                if self._pending_subscriptions:
                    oldest_sent = min(
                        sent_ts for _t, _c, sent_ts in self._pending_subscriptions.values()
                    )
                    ack_wait_timeout = max(0.0, ack_timeout - (self._mono_clock() - oldest_sent))
                    if ack_wait_timeout <= 0.0:
                        pending_desc = ", ".join(
                            f"{tgt}({cid})"
                            for tgt, cid, _ts in self._pending_subscriptions.values()
                        )
                        raise TimeoutError(
                            f"SignalR dynamic subscribe completion timed out after {ack_timeout}s "
                            f"waiting for: {pending_desc}"
                        )

                recv_task = asyncio.create_task(ws.recv())
                try:
                    done, _ = await asyncio.wait(
                        {recv_task, heartbeat_task},
                        timeout=ack_wait_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                except BaseException:
                    if not recv_task.done():
                        recv_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await recv_task
                    raise

                if not done:
                    if not recv_task.done():
                        recv_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await recv_task
                    now_mono = self._mono_clock()
                    last_mono = self._last_event_monotonic
                    if (
                        last_mono is not None
                        and (now_mono - last_mono) > self._heartbeat_timeout
                    ):
                        raise TimeoutError(
                            "SignalR Market Hub heartbeat timeout "
                            f"after {self._heartbeat_timeout}s"
                        )
                    overdue = [
                        f"{tgt}({cid})"
                        for tgt, cid, sent_ts in self._pending_subscriptions.values()
                        if (now_mono - sent_ts) >= ack_timeout
                    ]
                    if overdue:
                        pending_desc = ", ".join(overdue)
                        raise TimeoutError(
                            "SignalR dynamic subscribe completion timed out "
                            f"after {ack_timeout}s waiting for: {pending_desc}"
                        )
                    continue

                if heartbeat_task in done:
                    if not recv_task.done():
                        recv_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await recv_task
                    exc = heartbeat_task.exception()
                    if exc is not None:
                        raise exc
                    break

                raw_msg = recv_task.result()
                recv_mono = self._mono_clock()
                self._last_event_monotonic = recv_mono
                frames, msg_parse_err = parse_market_hub_frames_partial(raw_msg)
                for frame in frames:
                    sig, frame_events = self._classify_frame(
                        frame,
                        recv_mono=recv_mono,
                        token=token,
                        live_mode=session_live,
                    )
                    if sig is not None:
                        self._apply_lifecycle_signal(
                            sig,
                            token_digest=token_digest,
                            token_epoch=token_epoch,
                        )
                        disconnect_code = sig.code
                        disconnect_reason = sig.reason
                        return
                    for evt in frame_events:
                        self._record_tick_activity(evt)
                        await self._emit(evt)
                if msg_parse_err is not None:
                    raise msg_parse_err

        except asyncio.CancelledError:
            if disconnect_code is None:
                if pending_committed and not handshake_confirmed:
                    self._hub_paused = True
                    self._pause_reason = "provider_restriction_uncertain"
                    disconnect_code = "provider_restriction_uncertain"
                    disconnect_reason = "SignalR session cancelled during pending connect"
                    will_reconnect_override = False
                else:
                    disconnect_code = "cancelled"
                    disconnect_reason = "SignalR session cancelled"
            raise
        except AuthBackoffError as exc:
            disconnect_reason = self._redact(str(exc) or type(exc).__name__, token)
            disconnect_code = "auth_backoff"
            if exc.retry_after_sec > 0.0:
                deadline = self._mono_clock() + exc.retry_after_sec
                self._auth_backoff_until_mono = max(
                    self._auth_backoff_until_mono or 0.0,
                    deadline,
                )
            self._last_disconnect_code = disconnect_code
            self._last_error = disconnect_reason
            await self._emit(
                SignalRErrorEvent(
                    message=disconnect_reason,
                    occurred_monotonic=self._mono_clock(),
                )
            )
            raise
        except Exception as exc:
            disconnect_reason = self._redact(str(exc) or type(exc).__name__, token)
            is_429, retry_valid, retry_sec = _extract_http_429_retry_after(exc)
            if is_429:
                cooldown_sec, paused_429 = self._apply_429_policy(
                    retry_after_valid=retry_valid,
                    retry_after_sec=retry_sec,
                )
                disconnect_code = "rate_limited_paused" if paused_429 else "rate_limited"
                hold_reason = "rate_limited_paused" if paused_429 else "http_429_rate_limit"
                hold_ok = await self._await_shielded(
                    self._invoke_connect_outcome(
                        "HOLD",
                        float(math.ceil(cooldown_sec)),
                        paused_429,
                        hold_reason,
                    )
                )
                if not hold_ok:
                    self._hub_paused = True
                    self._pause_reason = "provider_restriction_uncertain"
                    disconnect_code = "provider_restriction_uncertain"
                    will_reconnect_override = False
            elif not handshake_confirmed and pending_committed:
                if isinstance(exc, TimeoutError) and not self._stopping:
                    disconnect_code = "connect_timeout"
                    try:
                        hold_ok = await self._await_shielded(
                            self._invoke_connect_outcome(
                                "HOLD",
                                0.0,
                                False,
                                "connect_timeout",
                            )
                        )
                    except asyncio.CancelledError:
                        if not self._stopping:
                            self._hub_paused = True
                            self._pause_reason = "provider_restriction_uncertain"
                            disconnect_code = "provider_restriction_uncertain"
                            disconnect_reason = (
                                "SignalR session cancelled during connect_timeout HOLD commit"
                            )
                            will_reconnect_override = False
                        raise
                    if not hold_ok:
                        self._hub_paused = True
                        self._pause_reason = "provider_restriction_uncertain"
                        disconnect_code = "provider_restriction_uncertain"
                        will_reconnect_override = False
                elif _is_conclusive_connect_failure(exc):
                    disconnect_code = "connect_error"
                    hold_ok = await self._await_shielded(
                        self._invoke_connect_outcome(
                            "HOLD",
                            0.0,
                            False,
                            disconnect_reason,
                        )
                    )
                    if not hold_ok:
                        self._hub_paused = True
                        self._pause_reason = "provider_restriction_uncertain"
                        disconnect_code = "provider_restriction_uncertain"
                        will_reconnect_override = False
                else:
                    # Unknown provider outcome: keep PENDING in SQLite and fail closed
                    # rather than overwriting with HOLD(0, F).
                    self._hub_paused = True
                    self._pause_reason = "provider_restriction_uncertain"
                    disconnect_code = "provider_restriction_uncertain"
                    will_reconnect_override = False
            elif not handshake_confirmed:
                disconnect_code = "connect_error"
            else:
                disconnect_code = "transport_error"

            self._last_disconnect_code = disconnect_code
            self._last_error = disconnect_reason
            await self._emit(
                SignalRErrorEvent(
                    message=disconnect_reason,
                    occurred_monotonic=self._mono_clock(),
                )
            )
            raise
        finally:
            if disconnect_code is None:
                disconnect_code = "transport_error"
            if heartbeat_task is not None and not heartbeat_task.done():
                heartbeat_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await heartbeat_task
            if disconnect_code != "market_data_replaced":
                self._maybe_reset_healthy_replacement_count()
            was_connected = self._connected
            self._connected = False
            self._connected_token_digest = None
            self._session_connected_mono = None
            self._session_received_valid_tick = False
            self._ws = None
            self._clear_pending_subscriptions(ConnectionError(disconnect_reason))
            self._subscribed_contracts.clear()
            self._last_disconnect_code = disconnect_code
            if disconnect_code != "cancelled" or not self._last_error:
                self._last_error = disconnect_reason

            will_reconnect = (
                not self._stopping
                and not self._hub_paused
                and not self._transport_unverified
            )
            if will_reconnect_override is not None:
                will_reconnect = will_reconnect and will_reconnect_override

            async def _finish_teardown() -> None:
                if not self._stopping:
                    await self._emit(
                        SignalRDisconnectedEvent(
                            reason=disconnect_reason,
                            will_reconnect=will_reconnect,
                            disconnected_monotonic=self._mono_clock(),
                            session_id=session_id,
                            code=disconnect_code,
                            was_connected=was_connected,
                        )
                    )
                close_outcome = await self._close_transport(ws)
                if not close_outcome.confirmed_closed:
                    self._transport_unverified = True
                    self._pause_reason = "transport_teardown_unresolved"
                    self._hub_paused = True
                    self._last_disconnect_code = "transport_teardown_unresolved"
                    self._last_error = (
                        close_outcome.error or "Transport teardown unresolved"
                    )
                await self._emit(
                    SignalRTeardownEvent(
                        session_id=session_id,
                        confirmed_closed=close_outcome.confirmed_closed,
                        pause_reason=self._pause_reason,
                        error=close_outcome.error,
                        occurred_monotonic=self._mono_clock(),
                    )
                )

            await self._await_shielded(_finish_teardown())

    async def run(self) -> None:
        """Connect and maintain the SignalR Market Hub session with exponential backoff."""
        delay = self._initial_delay
        try:
            while not self._stopping and not self._hub_paused and not self._transport_unverified:
                if self.cooldown_remaining_sec > 0.0:
                    while (
                        not self._stopping
                        and not self._hub_paused
                        and not self._transport_unverified
                    ):
                        rem = self.cooldown_remaining_sec
                        if rem <= 0.0:
                            break
                        self._reconnect_now_event.clear()
                        try:
                            await asyncio.wait_for(
                                self._reconnect_now_event.wait(),
                                timeout=rem,
                            )
                        except TimeoutError:
                            pass
                    if self._stopping or self._hub_paused or self._transport_unverified:
                        break

                self._reconnect_now_event.clear()
                self._session_connected_and_subscribed = False
                self._session_generation += 1
                session_gen = self._session_generation
                session_task = asyncio.create_task(
                    self._run_single_session(session_gen),
                    name="signalr-single-session",
                )
                self._active_session_task = session_task
                try:
                    await session_task
                except asyncio.CancelledError:
                    cur_task = asyncio.current_task()
                    if self._stopping or (cur_task is not None and cur_task.cancelling() > 0):
                        raise
                except Exception as exc:
                    safe_err = self._redact(str(exc) or type(exc).__name__)
                    logger.warning("SignalR Market Hub disconnected: %s", safe_err)
                finally:
                    if self._active_session_task is session_task:
                        self._active_session_task = None

                if self._stopping or self._hub_paused or self._transport_unverified:
                    break

                cooldown_rem = self.cooldown_remaining_sec
                auth_rem = (
                    max(0.0, self._auth_backoff_until_mono - self._mono_clock())
                    if self._auth_backoff_until_mono is not None
                    else 0.0
                )
                if auth_rem <= 0.0:
                    self._auth_backoff_until_mono = None
                effective_cd = max(cooldown_rem, auth_rem)
                if effective_cd > 0.0:
                    wait_delay = effective_cd
                    if self._session_connected_and_subscribed:
                        delay = self._initial_delay
                elif self._reconnect_now_event.is_set():
                    delay = self._initial_delay
                    wait_delay = 0.0
                elif self._session_connected_and_subscribed:
                    delay = self._initial_delay
                    wait_delay = delay
                    delay = min(self._max_delay, delay * 2.0)
                else:
                    wait_delay = delay
                    delay = min(self._max_delay, delay * 2.0)

                if wait_delay > 0:
                    try:
                        await asyncio.wait_for(
                            self._reconnect_now_event.wait(),
                            timeout=wait_delay,
                        )
                    except TimeoutError:
                        pass
        except asyncio.CancelledError:
            self._connected = False
            raise
