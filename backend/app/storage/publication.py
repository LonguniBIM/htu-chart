"""Storage publication coordinator, cutoff-aware version tracking, and quality fencing."""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import contextvars
import threading
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence

from app.engine.instruments import StorageDatasetKey

ScopedStamp = tuple[tuple[StorageDatasetKey, int], ...]
_HELD_QUALITY_LOCKS: contextvars.ContextVar[frozenset[StorageDatasetKey]] = (
    contextvars.ContextVar("_held_quality_locks", default=frozenset())
)
_ACTIVE_FENCE_GUARD: contextvars.ContextVar[Callable[[], bool] | None] = (
    contextvars.ContextVar("_active_fence_guard", default=None)
)


class PairedRepairAbortedError(RuntimeError):
    """Raised when a superseded paired repair aborts before touching Parquet."""


class _DatasetVersionTracker:
    """Tracks committed dataset mutations with exact O(log N) cutoff-aware version queries."""

    def __init__(self) -> None:
        self.version: int = 0
        self.unbounded_count: int = 0
        self._sorted_min_ts: list[int] = []
        self.unbounded_quality_count: int = 0
        self._sorted_quality_min_ts: list[int] = []

    def record_commit(
        self,
        min_ts: int | None,
        *,
        is_quality_mutation: bool = False,
    ) -> int:
        """Record a committed write touching timestamps >= min_ts (or unbounded if None)."""
        self.version += 1
        if min_ts is None:
            self.unbounded_count += 1
            if is_quality_mutation:
                self.unbounded_quality_count += 1
        else:
            norm_ts = int(min_ts)
            bisect.insort(self._sorted_min_ts, norm_ts)
            if is_quality_mutation:
                bisect.insort(self._sorted_quality_min_ts, norm_ts)
        return self.version

    def version_before(self, cutoff: int) -> int:
        """Return count of committed mutations that could affect timestamps < cutoff."""
        return self.unbounded_count + bisect.bisect_left(self._sorted_min_ts, int(cutoff))

    def quality_version_before(self, cutoff: int) -> int:
        """Return count of committed CORRUPTED/heal mutations affecting timestamps < cutoff."""
        return self.unbounded_quality_count + bisect.bisect_left(
            self._sorted_quality_min_ts, int(cutoff)
        )


def _resolve_key_version(tracker: _DatasetVersionTracker, cutoff: int | None) -> int:
    """Resolve version for a key; preserves 0 when version_before(cutoff) == 0."""
    if cutoff is not None:
        return tracker.version_before(cutoff)
    return tracker.version


class _StoragePublicationCoordinator:
    """In-process publication fence, range-aware write tracker, and linearization oracle."""

    def __init__(self, *, boot_id: str | None = None) -> None:
        self._boot_id = boot_id or str(uuid.uuid4())
        self._lock = threading.Lock()
        self._linearization_seq: int = 0
        self._quality_fence_seq: int = 0
        self._in_flight: dict[StorageDatasetKey, list[int | None]] = {}
        self._trackers: dict[StorageDatasetKey, _DatasetVersionTracker] = {}
        self._quality_locks_guard = threading.Lock()
        self._dataset_quality_locks: dict[StorageDatasetKey, asyncio.Lock] = {}
        self._dataset_quality_thread_locks: dict[StorageDatasetKey, threading.RLock] = {}

    @property
    def boot_id(self) -> str:
        """Unique UUID4 identifier for the current server boot."""
        return self._boot_id

    @property
    def in_flight_writes(self) -> dict[StorageDatasetKey, list[int | None]]:
        """Return a shallow copy of current range-aware in-flight write marks."""
        with self._lock:
            return {k: list(v) for k, v in self._in_flight.items()}

    def get_quality_lock(self, key: StorageDatasetKey) -> asyncio.Lock:
        """Return outer per-dataset logical quality/repair asyncio lock (Lock Level 1)."""
        with self._quality_locks_guard:
            lock = self._dataset_quality_locks.get(key)
            if lock is None:
                lock = asyncio.Lock()
                self._dataset_quality_locks[key] = lock
            return lock

    @contextlib.asynccontextmanager
    async def dataset_quality_lock(self, key: StorageDatasetKey) -> AsyncIterator[None]:
        """Acquire outer per-dataset quality/repair lock reentrantly per async context."""
        held = _HELD_QUALITY_LOCKS.get()
        if key in held:
            yield
            return
        lock = self.get_quality_lock(key)
        async with lock:
            token = _HELD_QUALITY_LOCKS.set(held | {key})
            try:
                yield
            finally:
                _HELD_QUALITY_LOCKS.reset(token)

    def get_quality_thread_lock(self, key: StorageDatasetKey) -> threading.RLock:
        """Return outer per-dataset logical quality/repair threading lock (Lock Level 1)."""
        with self._quality_locks_guard:
            lock = self._dataset_quality_thread_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._dataset_quality_thread_locks[key] = lock
            return lock

    @contextlib.contextmanager
    def active_fence_guard(self, guard: Callable[[], bool]) -> Iterator[None]:
        """Bind a synchronous fence_guard callback across async parquet_write dispatch."""
        token = _ACTIVE_FENCE_GUARD.set(guard)
        try:
            yield
        finally:
            _ACTIVE_FENCE_GUARD.reset(token)

    def get_active_fence_guard(self) -> Callable[[], bool] | None:
        """Return active per-async-context fence_guard callback, if any."""
        return _ACTIVE_FENCE_GUARD.get()

    def _get_tracker_locked(self, key: StorageDatasetKey) -> _DatasetVersionTracker:
        tracker = self._trackers.get(key)
        if tracker is None:
            tracker = _DatasetVersionTracker()
            self._trackers[key] = tracker
        return tracker

    def get_tracker(self, key: StorageDatasetKey) -> _DatasetVersionTracker:
        """Return the _DatasetVersionTracker for key (creating lazily if absent)."""
        with self._lock:
            return self._get_tracker_locked(key)

    def next_linearization_seq(self) -> int:
        """Assign and return the next strictly monotonic linearization sequence ID."""
        with self._lock:
            self._linearization_seq += 1
            return self._linearization_seq

    def next_quality_fence_seq(self) -> int:
        """Assign and return the next monotonic quality/repair fence sequence ID."""
        with self._lock:
            self._quality_fence_seq += 1
            return self._quality_fence_seq

    def seed_quality_fence_seq(self, min_seq: int) -> None:
        """Advance quality_fence_seq to at least min_seq (e.g. from persisted SQLite on startup)."""
        with self._lock:
            if min_seq > self._quality_fence_seq:
                self._quality_fence_seq = int(min_seq)

    def begin_write(self, key: StorageDatasetKey, *, min_ts: int | None = None) -> None:
        """Register an in-flight write touching timestamps >= min_ts (None = unbounded)."""
        norm_ts = int(min_ts) if min_ts is not None else None
        with self._lock:
            self._in_flight.setdefault(key, []).append(norm_ts)

    def end_write(
        self,
        key: StorageDatasetKey,
        *,
        committed: bool,
        min_ts: int | None = None,
        is_quality_mutation: bool = False,
    ) -> None:
        """Clear one in-flight write mark and advance version tracker iff committed."""
        norm_ts = int(min_ts) if min_ts is not None else None
        with self._lock:
            active = self._in_flight.get(key)
            if active:
                try:
                    active.remove(norm_ts)
                except ValueError:
                    active.pop()
                if not active:
                    self._in_flight.pop(key, None)
            if committed:
                self._get_tracker_locked(key).record_commit(
                    norm_ts,
                    is_quality_mutation=is_quality_mutation,
                )

    def end_write_and_capture_stamp(
        self,
        key: StorageDatasetKey,
        *,
        committed: bool,
        min_ts: int | None = None,
        is_quality_mutation: bool = False,
        stamp_cutoffs: Sequence[tuple[StorageDatasetKey, int | None]] = (),
    ) -> ScopedStamp | None:
        """Atomically end write, bump tracker iff committed, and capture scoped stamp."""
        norm_ts = int(min_ts) if min_ts is not None else None
        with self._lock:
            active = self._in_flight.get(key)
            if active:
                try:
                    active.remove(norm_ts)
                except ValueError:
                    active.pop()
                if not active:
                    self._in_flight.pop(key, None)
            if committed:
                self._get_tracker_locked(key).record_commit(
                    norm_ts,
                    is_quality_mutation=is_quality_mutation,
                )
            if not committed or not stamp_cutoffs:
                return None
            return self._capture_scoped_stamp_locked(stamp_cutoffs)

    def _has_conflicting_in_flight_locked(
        self,
        key: StorageDatasetKey,
        cutoff: int | None,
        *,
        exclude_one_mark: tuple[bool, int | None] = (False, None),
    ) -> bool:
        active = self._in_flight.get(key)
        if not active:
            return False
        has_excl, excl_ts = exclude_one_mark
        excluded = False
        for ts in active:
            if has_excl and not excluded and ts == excl_ts:
                excluded = True
                continue
            if cutoff is None or ts is None or ts < cutoff:
                return True
        return False

    @contextlib.contextmanager
    def hold_scoped_stamp_lock(
        self,
        relevant_keys_with_cutoffs: Sequence[tuple[StorageDatasetKey, int | None]],
        expected_stamp: ScopedStamp,
        *,
        extra_guard: Callable[[], bool] | None = None,
        exclude_self_in_flight: Mapping[StorageDatasetKey, int | None] | None = None,
    ) -> Iterator[bool]:
        """Acquire self._lock once and hold it across stamp check, extra_guard, and commit."""
        excl_map = exclude_self_in_flight or {}
        with self._lock:
            valid = True
            actual: list[tuple[StorageDatasetKey, int]] = []
            for k, cutoff in relevant_keys_with_cutoffs:
                excl = (k in excl_map, excl_map.get(k))
                if self._has_conflicting_in_flight_locked(k, cutoff, exclude_one_mark=excl):
                    valid = False
                    break
                actual.append((k, _resolve_key_version(self._get_tracker_locked(k), cutoff)))
            ok = bool(valid and tuple(actual) == expected_stamp)
            if ok and extra_guard is not None and not extra_guard():
                ok = False
            yield ok

    def has_conflicting_in_flight(
        self,
        key: StorageDatasetKey,
        cutoff: int | None,
    ) -> bool:
        """Return True iff an active write on key overlaps timestamps < cutoff."""
        with self._lock:
            return self._has_conflicting_in_flight_locked(key, cutoff)

    def _capture_scoped_stamp_locked(
        self,
        relevant_keys_with_cutoffs: Sequence[tuple[StorageDatasetKey, int | None]],
    ) -> ScopedStamp | None:
        for key, cutoff in relevant_keys_with_cutoffs:
            if self._has_conflicting_in_flight_locked(key, cutoff):
                return None
        return tuple(
            (key, _resolve_key_version(self._get_tracker_locked(key), cutoff))
            for key, cutoff in relevant_keys_with_cutoffs
        )

    def capture_scoped_stamp(
        self,
        relevant_keys_with_cutoffs: Sequence[tuple[StorageDatasetKey, int | None]],
    ) -> ScopedStamp | None:
        """Capture an atomic scoped version stamp, or None if a conflicting write is in flight."""
        with self._lock:
            return self._capture_scoped_stamp_locked(relevant_keys_with_cutoffs)

    def capture_quality_stamp(
        self,
        keys_with_cutoffs: Sequence[tuple[StorageDatasetKey, int]],
    ) -> ScopedStamp:
        """Capture cutoff-aware quality mutation versions (CORRUPTED/heal) up to horizon."""
        with self._lock:
            return tuple(
                (key, self._get_tracker_locked(key).quality_version_before(cutoff))
                for key, cutoff in keys_with_cutoffs
            )

    def verify_and_assign_snapshot_order(
        self,
        relevant_keys_with_cutoffs: Sequence[tuple[StorageDatasetKey, int | None]],
        expected_stamp: ScopedStamp,
        *,
        forming_rev_check: Callable[[], bool] | None = None,
    ) -> int | None:
        """Verify post-compute coherence and atomically assign snapshot_order_id."""
        with self._lock:
            post_stamp = self._capture_scoped_stamp_locked(relevant_keys_with_cutoffs)
            if post_stamp is None or post_stamp != expected_stamp:
                return None
            if forming_rev_check is not None and not forming_rev_check():
                return None
            self._linearization_seq += 1
            return self._linearization_seq
