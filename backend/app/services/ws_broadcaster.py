"""Local WebSocket market broadcaster with R06 slow-consumer containment and open-bar coalescing."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Protocol

from app.engine.bar_aggregator import DEFAULT_AGGREGATION_TIMEFRAMES, AggregatedBarEvent
from app.engine.instruments import (
    INSTRUMENTS,
    ROOT_SYMBOL_ALIASES,
    StorageDatasetKey,
    infer_root_symbol,
)
from app.engine.session_calendar import (
    bucket_bounds,
    get_session_schedule,
    is_market_open,
    normalize_timeframe,
    session_trading_date,
)

logger = logging.getLogger("topstep_chart.ws")

WS_CLOSE_SLOW_CONSUMER = 4008
WS_CLOSE_TRY_AGAIN_LATER = 1013


def _utc_now_ms() -> int:
    return time.time_ns() // 1_000_000


def _find_next_session_open_utc(
    trading_date: date,
    *,
    root_symbol: str | None = None,
) -> int | None:
    cursor = trading_date + timedelta(days=1)
    for _ in range(14):
        sched = get_session_schedule(cursor, root_symbol=root_symbol)
        if sched.close_utc is not None:
            return sched.open_utc
        cursor += timedelta(days=1)
    return None


def build_market_clock(
    timeframe: str,
    *,
    root_symbol: str | None = None,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Build session-calendar-authoritative countdown clock metadata for HTTP/WS responses."""
    eff_now_ms = _utc_now_ms() if now_ms is None else int(now_ms)
    server_now_utc = eff_now_ms // 1000
    norm_root = (
        ROOT_SYMBOL_ALIASES.get(root_symbol.strip().upper(), root_symbol.strip().upper())
        if root_symbol is not None and root_symbol.strip()
        else None
    )
    td = session_trading_date(server_now_utc)
    sched = get_session_schedule(td, root_symbol=norm_root)
    market_open = is_market_open(server_now_utc, root_symbol=norm_root)
    next_session_open_utc = _find_next_session_open_utc(td, root_symbol=norm_root)
    if market_open:
        active_open, active_close = bucket_bounds(
            server_now_utc,
            timeframe,
            root_symbol=norm_root,
        )
        return {
            "server_now_utc": server_now_utc,
            "server_now_ms": eff_now_ms,
            "market_open": True,
            "active_bar_open_utc": active_open,
            "active_bar_close_utc": active_close,
            "session_close_utc": sched.close_utc,
            "next_session_open_utc": next_session_open_utc,
        }
    return {
        "server_now_utc": server_now_utc,
        "server_now_ms": eff_now_ms,
        "market_open": False,
        "active_bar_open_utc": None,
        "active_bar_close_utc": None,
        "session_close_utc": sched.close_utc,
        "next_session_open_utc": next_session_open_utc,
    }


class WsCapacityExceededError(ValueError):
    """Raised when concurrent WebSocket clients exceed configured max_clients."""


class WsClientTransport(Protocol):
    """Minimal WebSocket interface satisfied by FastAPI WebSocket and test doubles."""

    async def send_json(self, data: Any) -> Any:
        """Serialize and send a JSON payload."""

    async def close(self, code: int = 1000, reason: str | None = None) -> Any:
        """Close the WebSocket connection."""


@dataclass
class _QueueSlot:
    payload: dict[str, Any]
    open_key: tuple[str, str] | None = None


class _CoalescingClientQueue:
    """Bounded per-client outbound queue with in-place provisional open-bar coalescing."""

    def __init__(self, maxsize: int) -> None:
        if maxsize < 1:
            raise ValueError("ws_client_queue_maxsize must be >= 1")
        self._maxsize = maxsize
        self._items: deque[_QueueSlot] = deque()
        self._pending_open: dict[tuple[str, str], _QueueSlot] = {}
        self._has_items = asyncio.Event()
        self._closed = False

    def __len__(self) -> int:
        return len(self._items)

    @property
    def is_closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True
        self._items.clear()
        self._pending_open.clear()
        self._has_items.set()

    def purge_bar_updates(self, contract_id: str, timeframe: str) -> None:
        """Drop queued bar_update frames matching (contract_id, timeframe) on unsubscribe."""
        target_cid = contract_id.strip().upper()
        target_tf = normalize_timeframe(timeframe)
        target_key = (target_cid, target_tf)
        self._pending_open.pop(target_key, None)
        if not self._items:
            return
        kept: deque[_QueueSlot] = deque()
        for slot in self._items:
            if slot.payload.get("type") == "bar_update":
                slot_cid = str(slot.payload.get("contract_id", "")).strip().upper()
                slot_tf = str(slot.payload.get("timeframe", "")).strip().lower()
                if slot_cid == target_cid and slot_tf == target_tf:
                    continue
            kept.append(slot)
        self._items = kept
        if not self._items and not self._closed:
            self._has_items.clear()

    def enqueue(self, payload: dict[str, Any]) -> bool:
        """Enqueue a payload, coalescing provisional open bars in place; False on overflow."""
        if self._closed:
            return False

        msg_type = payload.get("type")
        bar_data = payload.get("bar")
        if msg_type == "bar_update" and isinstance(bar_data, dict):
            contract_id = str(payload.get("contract_id", "")).strip().upper()
            timeframe = str(payload.get("timeframe", "")).strip().lower()
            key = (contract_id, timeframe)
            if bar_data.get("is_closed") is False:
                existing_slot = self._pending_open.get(key)
                if existing_slot is not None:
                    existing_slot.payload = payload
                    return True
                if len(self._items) >= self._maxsize:
                    return False
                slot = _QueueSlot(payload=payload, open_key=key)
                self._items.append(slot)
                self._pending_open[key] = slot
                self._has_items.set()
                return True

            # Closed bar: prevent any earlier provisional open bar from coalescing across it.
            self._pending_open.pop(key, None)

        if len(self._items) >= self._maxsize:
            return False
        self._items.append(_QueueSlot(payload=payload, open_key=None))
        self._has_items.set()
        return True

    async def get(self) -> dict[str, Any] | None:
        """Pop the next payload to send, or None once closed."""
        while True:
            if self._closed:
                return None
            if self._items:
                slot = self._items.popleft()
                if slot.open_key is not None and self._pending_open.get(slot.open_key) is slot:
                    self._pending_open.pop(slot.open_key, None)
                if not self._items and not self._closed:
                    self._has_items.clear()
                return slot.payload
            self._has_items.clear()
            await self._has_items.wait()


@dataclass
class WsClientSession:
    """Isolated per-client state, bounded queue, subscriptions, and sender task."""

    client_id: str
    transport: WsClientTransport
    queue: _CoalescingClientQueue
    subscriptions: set[tuple[str, str]] = field(default_factory=set)
    sender_task: asyncio.Task[None] | None = None
    closed_event: asyncio.Event = field(default_factory=asyncio.Event)
    disconnect_reason: str | None = None
    session_validator: Callable[[], bool] | None = None


async def _safe_close_ws(
    transport: WsClientTransport,
    *,
    code: int = WS_CLOSE_SLOW_CONSUMER,
    reason: str = "resync_required",
) -> None:
    try:
        await asyncio.wait_for(transport.close(code=code, reason=reason), timeout=0.5)
    except TypeError:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(transport.close(code), timeout=0.5)
    except Exception as exc:
        logger.debug("WebSocket close ignored error: %s", exc)


class WsBroadcaster:
    """Fan-out market broadcaster enforcing independent sender tasks and slow-client isolation."""

    def __init__(
        self,
        *,
        client_queue_maxsize: int = 64,
        send_timeout_sec: float = 5.0,
        supported_timeframes: Sequence[str] = DEFAULT_AGGREGATION_TIMEFRAMES,
        max_subscriptions_per_client: int = 16,
        max_clients: int = 32,
    ) -> None:
        if client_queue_maxsize < 1:
            raise ValueError("client_queue_maxsize must be >= 1")
        if send_timeout_sec <= 0:
            raise ValueError("send_timeout_sec must be > 0")
        if max_subscriptions_per_client < 1:
            raise ValueError("max_subscriptions_per_client must be >= 1")
        if max_clients < 1:
            raise ValueError("max_clients must be >= 1")
        canon_tfs = tuple(dict.fromkeys(normalize_timeframe(tf) for tf in supported_timeframes))
        if not canon_tfs:
            raise ValueError("supported_timeframes must contain at least one timeframe")
        self._queue_maxsize = client_queue_maxsize
        self._send_timeout_sec = send_timeout_sec
        self._supported_timeframes: tuple[str, ...] = canon_tfs
        self._max_subscriptions_per_client = int(max_subscriptions_per_client)
        self._max_clients = int(max_clients)
        self._clients: dict[str, WsClientSession] = {}
        self._teardown_tasks: set[asyncio.Task[None]] = set()
        self._slow_disconnect_count = 0

    @property
    def supported_timeframes(self) -> tuple[str, ...]:
        """Timeframes produced by the active live aggregator and accepted for WS subscribe."""
        return self._supported_timeframes

    @property
    def max_clients(self) -> int:
        """Maximum number of concurrent WebSocket clients allowed."""
        return self._max_clients

    @property
    def client_count(self) -> int:
        """Number of currently registered WebSocket clients."""
        return len(self._clients)

    @property
    def slow_disconnect_count(self) -> int:
        """Total clients disconnected due to queue overflow or send timeout."""
        return self._slow_disconnect_count

    def is_registered(self, client_id: str) -> bool:
        """Return True iff client_id is currently registered."""
        return client_id in self._clients

    def active_contract_ids(self) -> set[str]:
        """Return set of contract_ids currently subscribed by at least one client."""
        active: set[str] = set()
        for session in list(self._clients.values()):
            for cid, _tf in session.subscriptions:
                active.add(cid)
        return active

    def register(
        self,
        transport: WsClientTransport,
        *,
        client_id: str | None = None,
        session_validator: Callable[[], bool] | None = None,
        defer_sender_start: bool = False,
    ) -> WsClientSession:
        """Register a WebSocket client atomically and optionally defer starting its sender task."""
        cid = client_id or uuid.uuid4().hex
        if cid in self._clients:
            raise ValueError(f"WebSocket client {cid!r} is already registered")
        if len(self._clients) >= self._max_clients:
            raise WsCapacityExceededError(
                f"WebSocket client limit reached (maximum {self._max_clients} concurrent clients)"
            )
        session = WsClientSession(
            client_id=cid,
            transport=transport,
            queue=_CoalescingClientQueue(self._queue_maxsize),
            session_validator=session_validator,
        )
        if not defer_sender_start:
            session.sender_task = asyncio.create_task(
                self._sender_loop(session),
                name=f"ws-sender-{cid[:8]}",
            )
        self._clients[cid] = session
        return session

    def start_sender(self, client_id: str) -> None:
        """Start the independent sender task for a client registered with defer_sender_start."""
        session = self._clients.get(client_id)
        if session is None or session.closed_event.is_set() or session.queue.is_closed:
            return
        if session.sender_task is None:
            session.sender_task = asyncio.create_task(
                self._sender_loop(session),
                name=f"ws-sender-{session.client_id[:8]}",
            )

    def check_can_subscribe(
        self,
        client_id: str,
        contract_id: str,
        timeframe: str,
        *,
        require_registered: bool = False,
    ) -> tuple[str, str]:
        """Validate contract_id, timeframe, and per-client subscription cap without mutating."""
        cid = contract_id.strip().upper()
        StorageDatasetKey("topstepx", False, cid, "1m")
        root = infer_root_symbol(cid)
        if root is None or root not in INSTRUMENTS:
            supported_roots = ", ".join(sorted(INSTRUMENTS))
            raise ValueError(
                f"Unsupported contract_id {cid!r}; supported instruments: {supported_roots}"
            )
        tf = normalize_timeframe(timeframe)
        if tf not in self._supported_timeframes:
            supported_str = ", ".join(self._supported_timeframes)
            raise ValueError(
                f"Timeframe {tf!r} is not supported by live aggregation "
                f"(supported: {supported_str})"
            )
        session = self._clients.get(client_id)
        if session is None:
            if require_registered:
                raise ValueError("WebSocket client session is closed")
        elif (
            (cid, tf) not in session.subscriptions
            and len(session.subscriptions) >= self._max_subscriptions_per_client
        ):
            raise ValueError(
                f"Subscription limit exceeded (maximum {self._max_subscriptions_per_client} "
                "per client)"
            )
        return cid, tf

    def subscribe(self, client_id: str, contract_id: str, timeframe: str) -> tuple[str, str]:
        """Subscribe a registered client to (contract_id, timeframe)."""
        cid, tf = self.check_can_subscribe(
            client_id,
            contract_id,
            timeframe,
            require_registered=False,
        )
        session = self._clients.get(client_id)
        if session is not None:
            session.subscriptions.add((cid, tf))
        return cid, tf

    def unsubscribe(self, client_id: str, contract_id: str, timeframe: str) -> None:
        """Unsubscribe a registered client from (contract_id, timeframe)."""
        cid = contract_id.strip().upper()
        tf = normalize_timeframe(timeframe)
        session = self._clients.get(client_id)
        if session is not None:
            session.subscriptions.discard((cid, tf))
            session.queue.purge_bar_updates(cid, tf)

    async def unregister(
        self,
        client_id: str,
        *,
        close_transport: bool = False,
        code: int = 1000,
        reason: str = "disconnected",
    ) -> None:
        """Unregister a client, close its queue, and stop its sender task."""
        session = self._clients.pop(client_id, None)
        if session is None:
            return
        session.queue.close()
        session.closed_event.set()
        task = session.sender_task
        current = asyncio.current_task()
        if task is not None and not task.done() and task is not current:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if close_transport:
            await _safe_close_ws(session.transport, code=code, reason=reason)

    def _schedule_slow_disconnect(
        self,
        session: WsClientSession,
        reason: str,
        *,
        code: int = WS_CLOSE_SLOW_CONSUMER,
        count_as_slow: bool = True,
    ) -> None:
        if session.client_id not in self._clients:
            return
        self._clients.pop(session.client_id, None)
        if count_as_slow:
            self._slow_disconnect_count += 1
        session.disconnect_reason = reason
        session.queue.close()
        session.closed_event.set()

        async def _cleanup() -> None:
            task = session.sender_task
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await _safe_close_ws(
                session.transport,
                code=code,
                reason=reason,
            )

        cleanup_task = asyncio.create_task(_cleanup(), name=f"ws-drop-{session.client_id[:8]}")
        self._teardown_tasks.add(cleanup_task)
        cleanup_task.add_done_callback(self._teardown_tasks.discard)

    def _is_session_valid(self, session: WsClientSession) -> bool:
        if session.session_validator is None:
            return True
        try:
            return bool(session.session_validator())
        except Exception:
            return False

    async def _sender_loop(self, session: WsClientSession) -> None:
        try:
            while True:
                payload = await session.queue.get()
                if payload is None:
                    break
                if not self._is_session_valid(session):
                    session.disconnect_reason = "Session expired or revoked"
                    self._clients.pop(session.client_id, None)
                    session.queue.close()
                    session.closed_event.set()
                    await _safe_close_ws(
                        session.transport,
                        code=1008,
                        reason=session.disconnect_reason,
                    )
                    break
                try:
                    await asyncio.wait_for(
                        session.transport.send_json(payload),
                        timeout=self._send_timeout_sec,
                    )
                except TimeoutError:
                    self._slow_disconnect_count += 1
                    session.disconnect_reason = "resync_required: send timeout"
                    self._clients.pop(session.client_id, None)
                    session.queue.close()
                    session.closed_event.set()
                    await _safe_close_ws(
                        session.transport,
                        code=WS_CLOSE_SLOW_CONSUMER,
                        reason=session.disconnect_reason,
                    )
                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._clients.pop(session.client_id, None)
                    session.queue.close()
                    session.closed_event.set()
                    break
        except asyncio.CancelledError:
            session.queue.close()
            session.closed_event.set()
            raise

    def send_to_client(self, client_id: str, payload: dict[str, Any]) -> bool:
        """Enqueue a payload to a specific client without awaiting socket I/O."""
        session = self._clients.get(client_id)
        if session is None:
            return False
        if not self._is_session_valid(session):
            self._schedule_slow_disconnect(
                session,
                "Session expired or revoked",
                code=1008,
                count_as_slow=False,
            )
            return False
        if not session.queue.enqueue(payload):
            self._schedule_slow_disconnect(session, "resync_required: queue overflow")
            return False
        return True

    def publish_bar(self, event: AggregatedBarEvent) -> None:
        """Broadcast a bar update non-blockingly to subscribed clients."""
        sub_key = (event.contract_id.upper(), event.timeframe.lower())
        clock_payload: dict[str, Any] | None = None
        if not event.is_recovered_historical and not event.bar.is_closed:
            resolved_root = event.root_symbol or infer_root_symbol(event.contract_id)
            clock_payload = build_market_clock(
                event.timeframe,
                root_symbol=resolved_root,
            )
        payload: dict[str, Any] = {
            "type": "bar_update",
            "contract_id": event.contract_id,
            "live_mode": event.live_mode,
            "timeframe": event.timeframe,
            "is_recovered_historical": event.is_recovered_historical,
            "recovery_tag": "RECOVERED_HISTORICAL" if event.is_recovered_historical else None,
            "clock": clock_payload,
            "bar": {
                "time": event.bar.time,
                "open": event.bar.open,
                "high": event.bar.high,
                "low": event.bar.low,
                "close": event.bar.close,
                "volume": event.bar.volume,
                "is_closed": event.bar.is_closed,
            },
        }
        for session in list(self._clients.values()):
            if sub_key not in session.subscriptions:
                continue
            if not self._is_session_valid(session):
                self._schedule_slow_disconnect(
                    session,
                    "Session expired or revoked",
                    code=1008,
                    count_as_slow=False,
                )
                continue
            if not session.queue.enqueue(payload):
                self._schedule_slow_disconnect(session, "resync_required: queue overflow")

    def _broadcast_all(self, payload: dict[str, Any]) -> None:
        for session in list(self._clients.values()):
            if not self._is_session_valid(session):
                self._schedule_slow_disconnect(
                    session,
                    "Session expired or revoked",
                    code=1008,
                    count_as_slow=False,
                )
                continue
            if not session.queue.enqueue(payload):
                self._schedule_slow_disconnect(session, "resync_required: queue overflow")

    def publish_feed_status(self, status_payload: dict[str, Any]) -> None:
        """Broadcast feed telemetry status non-blockingly to all connected clients."""
        self._broadcast_all({"type": "feed_status", **status_payload})

    def publish_resync_required(
        self,
        reason: str,
        *,
        contract_id: str | None = None,
    ) -> None:
        """Notify connected clients that a resync/backfill refresh is required."""
        self._broadcast_all(
            {
                "type": "resync_required",
                "reason": reason,
                "contract_id": contract_id,
            }
        )

    def publish_drawings_update(self, payload: dict[str, Any]) -> None:
        """Broadcast a drawings_update snapshot non-blockingly to all connected clients."""
        clean_payload = {k: v for k, v in payload.items() if k != "type"}
        self._broadcast_all({"type": "drawings_update", **clean_payload})

    def publish_agent_context_update(self, payload: dict[str, Any]) -> None:
        """Broadcast an agent_context_update snapshot non-blockingly to all connected clients."""
        clean_payload = {k: v for k, v in payload.items() if k != "type"}
        self._broadcast_all({"type": "agent_context_update", **clean_payload})

    def publish_agent_indicators_update(self, payload: dict[str, Any]) -> None:
        """Broadcast an agent_indicators_update snapshot non-blockingly to all connected clients."""
        clean_payload = {k: v for k, v in payload.items() if k != "type"}
        self._broadcast_all({"type": "agent_indicators_update", **clean_payload})

    async def close_all(self) -> None:
        """Cleanly disconnect all clients and await background teardown tasks."""
        for cid in list(self._clients):
            await self.unregister(cid, close_transport=True, code=1001, reason="server_shutdown")
        if self._teardown_tasks:
            await asyncio.gather(*tuple(self._teardown_tasks), return_exceptions=True)
