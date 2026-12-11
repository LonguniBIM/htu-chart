"""Bounded shared-executor priority arbiter with slot caps, inheritance, and honest drain."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Executor
from contextvars import ContextVar
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

logger = logging.getLogger("topstep_chart.executor_arbiter")

AGENT_INTERACTIVE_WAIT_TIMEOUT_SEC = 5.0
DEFAULT_DRAIN_TIMEOUT_SEC = 5.0


class PriorityClass(IntEnum):
    """Strict 4-tier offload priority classes (P0 highest, P3 lowest)."""

    P0 = 0
    P1 = 1
    P2 = 2
    P3 = 3


_QUEUE_LIMITS: dict[PriorityClass, int | None] = {
    PriorityClass.P0: None,
    PriorityClass.P1: 8,
    PriorityClass.P2: 16,
    PriorityClass.P3: 4,
}

_CURRENT_OFFLOAD_CLASS: ContextVar[PriorityClass | None] = ContextVar(
    "topstep_current_offload_class",
    default=None,
)


class ExecutorOverloadError(RuntimeError):
    """Raised on bounded arbiter queue overflow, wait deadline, or drain rejection (HTTP 503)."""


@dataclass(frozen=True)
class DrainResult:
    """Honest wall-time shutdown drain outcome."""

    status: str
    remaining_workers: tuple[str, ...]
    elapsed_sec: float


def compute_default_executor_size(cpu_count: int | None = None) -> int:
    """Compute default ThreadPoolExecutor size W >= 8 bounded in [8, 32]."""
    cpus = cpu_count if cpu_count is not None else (os.cpu_count() or 2)
    return max(8, min(32, int(cpus) + 4))


def compute_slot_caps(pool_size: int) -> dict[PriorityClass, int]:
    """Compute universal per-class concurrency caps preserving P1+P2+P3 == W-2 and P0 == W-1."""
    if pool_size < 8:
        raise ValueError(f"pool_size must be >= 8, got {pool_size}")
    if pool_size == 8:
        p3_max, p1_max, p2_max = 1, 2, 3
    elif pool_size == 9:
        p3_max, p1_max, p2_max = 1, 2, 4
    else:
        p3_max, p1_max, p2_max = 2, 3, pool_size - 7
    return {
        PriorityClass.P0: pool_size - 1,
        PriorityClass.P1: p1_max,
        PriorityClass.P2: p2_max,
        PriorityClass.P3: p3_max,
    }


@contextlib.contextmanager
def with_offload_class(priority_class: PriorityClass) -> Iterator[PriorityClass]:
    """Bind originating offload priority class in ContextVar (never escalating caller class)."""
    caller = _CURRENT_OFFLOAD_CLASS.get()
    effective = (
        PriorityClass(max(int(caller), int(priority_class)))
        if caller is not None
        else priority_class
    )
    token = _CURRENT_OFFLOAD_CLASS.set(effective)
    try:
        yield effective
    finally:
        _CURRENT_OFFLOAD_CLASS.reset(token)


def resolve_effective_class(op_default_class: PriorityClass) -> PriorityClass:
    """Compute effective priority class via max_numeric_priority(caller_class, op_default_class)."""
    caller = _CURRENT_OFFLOAD_CLASS.get()
    if caller is None:
        return op_default_class
    return PriorityClass(max(int(caller), int(op_default_class)))


@dataclass
class _QueuedWorkItem:
    worker_id: str
    priority_class: PriorityClass
    func: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    ctx: contextvars.Context
    loop: asyncio.AbstractEventLoop
    waiter: asyncio.Future[Any]
    dispatched: bool = False
    cancelled: bool = False


class _SharedExecutorArbiter:
    """In-process priority arbiter for ThreadPoolExecutor offloads with tracked worker shutdown."""

    def __init__(
        self,
        *,
        pool_size: int | None = None,
        executor: Executor | None = None,
        interactive_wait_timeout_sec: float = AGENT_INTERACTIVE_WAIT_TIMEOUT_SEC,
        queue_limits: dict[PriorityClass, int | None] | None = None,
    ) -> None:
        self._pool_size = compute_default_executor_size() if pool_size is None else int(pool_size)
        self._caps = compute_slot_caps(self._pool_size)
        self._executor = executor
        self._interactive_wait_timeout_sec = float(interactive_wait_timeout_sec)
        self._queue_limits = dict(_QUEUE_LIMITS)
        if queue_limits is not None:
            self._queue_limits.update(queue_limits)

        self._queues: dict[PriorityClass, deque[_QueuedWorkItem]] = {
            cls: deque() for cls in PriorityClass
        }
        self._active_counts: dict[PriorityClass, int] = {cls: 0 for cls in PriorityClass}
        self._running_workers: dict[str, tuple[PriorityClass, asyncio.Future[Any]]] = {}
        self._worker_seq = 0
        self._consecutive_p0_dispatches = 0
        self._draining = False
        self._state_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def pool_size(self) -> int:
        """Configured shared executor thread count W."""
        return self._pool_size

    @property
    def slot_caps(self) -> dict[PriorityClass, int]:
        """Per-priority-class maximum concurrent worker slots."""
        return dict(self._caps)

    @property
    def active_worker_count(self) -> int:
        """Number of currently executing worker threads tracked by the arbiter."""
        with self._state_lock:
            return len(self._running_workers)

    def active_count(self, priority_class: PriorityClass) -> int:
        """Return active worker count for a single priority class."""
        with self._state_lock:
            return self._active_counts[priority_class]

    def queued_count(self, priority_class: PriorityClass) -> int:
        """Return queued waiter count for a single priority class."""
        with self._state_lock:
            return sum(1 for item in self._queues[priority_class] if not item.cancelled)

    def _prune_cancelled_locked(self, cls: PriorityClass) -> None:
        q = self._queues[cls]
        while q and (q[0].cancelled or q[0].waiter.done()):
            q.popleft()

    def _pick_next_class_locked(self) -> PriorityClass | None:
        total_active = sum(self._active_counts.values())
        if total_active >= self._pool_size:
            return None

        for cls in PriorityClass:
            self._prune_cancelled_locked(cls)

        p0_ready = (
            bool(self._queues[PriorityClass.P0])
            and self._active_counts[PriorityClass.P0] < self._caps[PriorityClass.P0]
        )
        p1_ready = (
            bool(self._queues[PriorityClass.P1])
            and self._active_counts[PriorityClass.P1] < self._caps[PriorityClass.P1]
        )

        # 3:1 anti-starvation release rule: yield 1 slot to waiting P1 when P1_active == 0.
        if (
            p1_ready
            and self._active_counts[PriorityClass.P1] == 0
            and self._consecutive_p0_dispatches >= 3
        ):
            self._consecutive_p0_dispatches = 0
            return PriorityClass.P1

        if p0_ready:
            if p1_ready or self._active_counts[PriorityClass.P1] == 0:
                self._consecutive_p0_dispatches += 1
            return PriorityClass.P0

        if p1_ready:
            self._consecutive_p0_dispatches = 0
            return PriorityClass.P1

        for cls in (PriorityClass.P2, PriorityClass.P3):
            if (
                bool(self._queues[cls])
                and self._active_counts[cls] < self._caps[cls]
            ):
                return cls
        return None

    def _dispatch_ready(self) -> None:
        to_wire: list[tuple[_QueuedWorkItem, asyncio.Future[Any]]] = []
        with self._state_lock:
            if self._draining:
                return
            while True:
                next_cls = self._pick_next_class_locked()
                if next_cls is None:
                    break
                item = self._queues[next_cls].popleft()
                if item.cancelled or item.waiter.done() or item.loop.is_closed():
                    continue
                item.dispatched = True
                self._active_counts[next_cls] += 1

                def _invoke(bound_item: _QueuedWorkItem = item) -> Any:
                    return bound_item.ctx.run(
                        bound_item.func,
                        *bound_item.args,
                        **bound_item.kwargs,
                    )

                thread_fut = item.loop.run_in_executor(self._executor, _invoke)
                self._running_workers[item.worker_id] = (next_cls, thread_fut)
                to_wire.append((item, thread_fut))

        for item, thread_fut in to_wire:
            self._attach_completion(item, thread_fut)

    def _attach_completion(
        self,
        item: _QueuedWorkItem,
        thread_fut: asyncio.Future[Any],
    ) -> None:
        def _on_thread_done(done_fut: asyncio.Future[Any]) -> None:
            with self._state_lock:
                self._running_workers.pop(item.worker_id, None)
                self._active_counts[item.priority_class] = max(
                    0,
                    self._active_counts[item.priority_class] - 1,
                )
            if not item.waiter.done():
                if done_fut.cancelled():
                    item.waiter.cancel()
                else:
                    exc = done_fut.exception()
                    if exc is not None:
                        item.waiter.set_exception(exc)
                    else:
                        item.waiter.set_result(done_fut.result())
            self._dispatch_ready()

        thread_fut.add_done_callback(_on_thread_done)

    async def run[T](
        self,
        func: Callable[..., T],
        *args: Any,
        priority_class: PriorityClass = PriorityClass.P2,
        **kwargs: Any,
    ) -> T:
        """Schedule func onto the shared executor under inherited priority_class."""
        loop = asyncio.get_running_loop()
        effective_class = resolve_effective_class(priority_class)
        token = _CURRENT_OFFLOAD_CLASS.set(effective_class)
        try:
            ctx = contextvars.copy_context()
        finally:
            _CURRENT_OFFLOAD_CLASS.reset(token)

        waiter: asyncio.Future[T] = loop.create_future()
        with self._state_lock:
            if self._loop is None or self._loop.is_closed():
                self._loop = loop
            if self._draining:
                raise ExecutorOverloadError("Shared executor arbiter is draining")
            q = self._queues[effective_class]
            live_queued = sum(1 for entry in q if not entry.cancelled and not entry.waiter.done())
            q_limit = self._queue_limits.get(effective_class)
            if q_limit is not None and live_queued >= q_limit:
                raise ExecutorOverloadError(
                    f"Executor queue full for {effective_class.name} (limit={q_limit})"
                )
            self._worker_seq += 1
            item = _QueuedWorkItem(
                worker_id=f"w-{self._worker_seq}",
                priority_class=effective_class,
                func=func,
                args=args,
                kwargs=kwargs,
                ctx=ctx,
                loop=loop,
                waiter=waiter,
            )
            q.append(item)

        self._dispatch_ready()

        wait_timeout = (
            self._interactive_wait_timeout_sec
            if effective_class == PriorityClass.P1
            else None
        )
        try:
            if wait_timeout is not None:
                # Wait up to interactive deadline ONLY while still queued.
                done, _ = await asyncio.wait({waiter}, timeout=wait_timeout)
                if not done:
                    removed_from_queue = False
                    with self._state_lock:
                        if not item.dispatched:
                            item.cancelled = True
                            try:
                                self._queues[effective_class].remove(item)
                            except ValueError:
                                pass
                            removed_from_queue = True
                    if removed_from_queue:
                        if not waiter.done():
                            waiter.cancel()
                        raise ExecutorOverloadError(
                            f"P1 interactive admission wait exceeded {wait_timeout:.2f}s"
                        )
                    return await asyncio.shield(waiter)
                return waiter.result()
            return await asyncio.shield(waiter)
        except asyncio.CancelledError:
            with self._state_lock:
                if not item.dispatched:
                    item.cancelled = True
                    try:
                        self._queues[effective_class].remove(item)
                    except ValueError:
                        pass
            # If already dispatched, worker retains its slot in _running_workers until thread exit.
            raise

    def begin_drain(self) -> None:
        """Stop new admissions and cancel queued waiters immediately on shutdown."""
        queued_waiters: list[asyncio.Future[Any]] = []
        with self._state_lock:
            self._draining = True
            for q in self._queues.values():
                while q:
                    item = q.popleft()
                    item.cancelled = True
                    if not item.waiter.done():
                        queued_waiters.append(item.waiter)
        for waiter in queued_waiters:
            waiter.cancel()

    async def shutdown(self, *, timeout_sec: float = DEFAULT_DRAIN_TIMEOUT_SEC) -> DrainResult:
        """Stop admissions, cancel queued waiters, and wait honestly up to timeout_sec."""
        started = time.monotonic()
        queued_waiters: list[asyncio.Future[Any]] = []
        active_futures: list[asyncio.Future[Any]] = []
        with self._state_lock:
            self._draining = True
            for q in self._queues.values():
                while q:
                    item = q.popleft()
                    item.cancelled = True
                    if not item.waiter.done():
                        queued_waiters.append(item.waiter)
            active_futures = [fut for _, fut in self._running_workers.values() if not fut.done()]

        for waiter in queued_waiters:
            waiter.cancel()

        if active_futures:
            await asyncio.wait(active_futures, timeout=max(0.0, float(timeout_sec)))

        elapsed = time.monotonic() - started
        with self._state_lock:
            remaining = tuple(
                f"{wid}:{cls.name}"
                for wid, (cls, fut) in self._running_workers.items()
                if not fut.done()
            )
        if not remaining:
            return DrainResult(
                status="QUIESCED_CLEAN",
                remaining_workers=(),
                elapsed_sec=elapsed,
            )
        logger.warning(
            "DRAIN_TIMEOUT_ACTIVE_WORKERS after %.3fs: remaining=%s",
            elapsed,
            list(remaining),
        )
        return DrainResult(
            status="DRAIN_TIMEOUT_ACTIVE_WORKERS",
            remaining_workers=remaining,
            elapsed_sec=elapsed,
        )


async def run_in_arbiter[T](
    func: Callable[..., T],
    *args: Any,
    arbiter: _SharedExecutorArbiter | None = None,
    op_default_class: PriorityClass = PriorityClass.P2,
    **kwargs: Any,
) -> T:
    """Run func via _SharedExecutorArbiter when wired, else via asyncio.to_thread."""
    if arbiter is not None:
        return await arbiter.run(func, *args, priority_class=op_default_class, **kwargs)
    effective = resolve_effective_class(op_default_class)
    with with_offload_class(effective):
        return await asyncio.to_thread(func, *args, **kwargs)
