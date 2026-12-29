"""Live SignalR market feed coordinator, reconnect recovery, and telemetry (F03, R03, R04, R05)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import math
import os
import tempfile
import threading
import time
import uuid
from bisect import bisect_left, bisect_right
from collections import deque
from collections.abc import Awaitable, Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, cast

from app.config import Settings
from app.engine.bar_aggregator import (
    AggregatedBarEvent,
    BarAggregator,
    NormalizedTick,
)
from app.engine.bt7h_signals import (
    DEFECTIVE_COVERAGE_STATUSES,
    bar_intersects_ranges,
    expected_open_sub_buckets,
    filter_clean_closed_bars,
    resample_complete_buckets,
)
from app.engine.instruments import (
    ALL_ROOT_SYMBOLS,
    INSTRUMENTS,
    StorageDatasetKey,
    _canonical_root_symbol,
    contract_terminal_horizon_utc,
    infer_root_symbol,
    is_contract_definitely_expired,
    parse_canonical_topstepx_contract,
)
from app.engine.ohlcv import (
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    DEFAULT_MIN_BAR_TIMESTAMP,
    OHLCVBar,
    extract_raw_bar_timestamp,
    parse_topstep_bar,
    validate_ohlcv_bar,
)
from app.engine.session_calendar import (
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    get_session_schedule,
    has_open_session_in_range,
    is_bar_closed,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
    pad_open_1d_rest_end_ts,
    resolve_resample_source,
    session_trading_date,
    timeframe_seconds,
)
from app.security import redact_secrets
from app.services.history_service import (
    HistoryBackfillService,
    _is_utc_midnight_1d_normalization_eligible,
)
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.executor_arbiter import (
    PriorityClass,
    _SharedExecutorArbiter,
    run_in_arbiter,
    with_offload_class,
)
from app.storage.parquet_store import ParquetStore
from app.storage.publication import (
    PairedRepairAbortedError,
    ScopedStamp,
    _StoragePublicationCoordinator,
)
from app.storage.sqlite_store import (
    CoverageInterval,
    CoverageStatus,
    QualityIssueInput,
    SqliteStore,
)
from app.topstep.auth import TopstepAuthService
from app.topstep.errors import (
    AuthBackoffError,
    ContractNotFoundError,
    KeyRotationRequiredError,
    TopstepAuthError,
    UpstreamHTTPError,
    UpstreamTimeoutError,
)
from app.topstep.signalr_hub import (
    SignalRConnectedEvent,
    SignalRDisconnectedEvent,
    SignalRErrorEvent,
    SignalREvent,
    SignalRMalformedTickEvent,
    SignalRMarketHub,
    SignalRTeardownEvent,
    SignalRTickEvent,
)

logger = logging.getLogger("topstep_chart.live_feed")

FeedState = Literal["DISCONNECTED", "RECOVERING", "LIVE", "DEGRADED"]
WriteOwnerMode = Literal["LIVE", "DRAINING_OLD", "RECOVERY_OWNED"]
SignalCallback = Callable[[AggregatedBarEvent, str | None], Awaitable[None] | None]

_MAX_RESTORED_GAP_BUCKETS = 10_080
_MAX_SYNC_FIND_MISSING_BUCKETS = 500
_GLOBAL_RECOVERY_DRAIN_BUDGET_SEC = 2.0
_GLOBAL_RECOVERY_DRAIN_MAX_PASSES = 3
_GLOBAL_RECOVERY_READINESS_TIMEOUT_SEC = 5.0
_MAX_OVERFLOW_BUCKET_STATES = 512
_OVERFLOW_RETRY_BACKOFF_SEC: tuple[float, ...] = (1.0, 2.0, 5.0)
_MAX_ABANDONED_REPAIRS_PER_PASS = 2
_QUOTE_ROLLOVER_GRACE_SEC = 5
_ACTIVE_TRADE_WINDOW_SEC = 120
_RECENT_1M_GAP_BLOCK_WINDOW_SEC = 15 * 60
_MAX_RECENT_INTERIOR_1M_GAP_SEC = 300
_MAX_AGGREGATE_RECENT_INTERIOR_1M_GAP_SEC = 420
_INTERIOR_1M_GAP_RECHECK_DELAY_SEC = 15.0
_MAX_TRACKED_INTERIOR_OMISSIONS = 64
_HTF_15M_ALIGNED_TFS: frozenset[str] = frozenset(
    {"15m", "45m", "1h", "135m", "4h", "405m", "1d"}
)
_SCANNER_15M_DERIVED_HTFS: tuple[str, ...] = ("45m", "1h", "135m", "4h", "405m", "1d")
_INTRADAY_15M_DERIVED_HTFS: tuple[str, ...] = ("45m", "1h", "135m", "4h", "405m")
_MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS = 8
_MAX_1D_BARRIER_REPAIRS_PER_PASS = 2
_MAX_15M_DERIVED_DISCOVERY_BUCKETS_PER_PASS = 64
_MAX_15M_DERIVED_SOURCE_PARQUET_BYTES = 16 * 1024 * 1024
_ACTIVE_REPAIR_REASONS: tuple[str, ...] = ("repair_in_progress", "derived_15m_barrier_repair")
_STRICT_LANE_REPAIR_REASONS: tuple[str, ...] = (
    "derived_15m_barrier_repair",
    "abandoned_derived_15m_barrier_repair",
)


@dataclass(frozen=True)
class TargetRepairReceipt:
    """Immutable receipt minted atomically at qualifying target repair commit."""

    key: StorageDatasetKey
    committed_spans: tuple[tuple[int, int], ...]
    cutoff_ts: int
    target_scoped_stamp: ScopedStamp
    coverage_snapshot: tuple[int, int]
    fence_seq: int
    applicable_journal_seqs: tuple[tuple[str, int], ...] = ()
    applicable_fence_ids: tuple[int, ...] = ()


@dataclass(frozen=True)
class _Derived15mHealResult:
    has_remaining_barriers: bool
    healed_buckets: int
    deferred_intents: int


def _subtract_closed_session_breaks(
    spans: Sequence[tuple[int, int]],
    *,
    root_symbol: str | None,
) -> list[tuple[int, int]]:
    """Remove only exact CME Globex closed-session break intervals from spans."""
    open_only: list[tuple[int, int]] = []
    for s, e in _coalesce_spans([(int(a), int(b)) for a, b in spans if int(a) < int(b)]):
        closed_breaks = _collect_closed_session_spans(s, e, root_symbol=root_symbol)
        open_only.extend(_subtract_spans_fast([(s, e)], closed_breaks))
    return _coalesce_spans(open_only)


def _receipt_union_covers_spans(
    key: StorageDatasetKey,
    receipts: Sequence[TargetRepairReceipt],
    target_spans: Sequence[tuple[int, int]],
) -> bool:
    """Return True iff receipts for key cover 100% of normalized target_spans."""
    norm_target = _coalesce_spans([(int(s), int(e)) for s, e in target_spans if int(s) < int(e)])
    if not norm_target or not receipts:
        return False
    covered: list[tuple[int, int]] = []
    for r in receipts:
        if r.key != key or not r.committed_spans:
            return False
        if max(e for _, e in r.committed_spans) > r.cutoff_ts:
            return False
        covered.extend((int(s), int(e)) for s, e in r.committed_spans if int(s) < int(e))
    return not _subtract_spans_fast(norm_target, covered)


def _split_span_to_cme_buckets(
    span_s: int,
    span_e: int,
    tf: str,
    *,
    root_symbol: str | None,
) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
    """Return (open_cme_buckets, closed_session_spans) overlapping [span_s, span_e)."""
    if span_s >= span_e:
        return [], []
    open_buckets: list[tuple[int, int]] = []
    cur_open, _ = bucket_bounds(span_s, tf, root_symbol=root_symbol)
    step = timeframe_seconds(tf)
    seen: set[int] = set()
    cursor = cur_open
    while cursor < span_e:
        b_open, b_end = bucket_bounds(cursor, tf, root_symbol=root_symbol)
        if b_open in seen or b_end <= b_open:
            cursor += step
            continue
        seen.add(b_open)
        if b_end > span_s and b_open < span_e and has_open_session_in_range(
            b_open, b_end, root_symbol=root_symbol
        ):
            open_buckets.append((b_open, b_end))
        nxt = first_bucket_open_at_or_after(b_end, tf)
        cursor = nxt if nxt > cursor else b_end
    # P1-001: Exact complement captures pure [17:00, 18:00) ET daily/early-close breaks even
    # when bucket_bounds clamps span_s onto the preceding close boundary.
    closed_spans = _subtract_spans_fast([(span_s, span_e)], open_buckets)
    return open_buckets, closed_spans


def _collect_closed_session_spans(
    start_ts: int,
    end_ts: int,
    *,
    root_symbol: str | None,
) -> list[tuple[int, int]]:
    """Collect closed CME Globex break intervals inside [start_ts, end_ts)."""
    if start_ts >= end_ts:
        return []
    open_sessions: list[tuple[int, int]] = []
    first_td = session_trading_date(start_ts)
    last_td = session_trading_date(end_ts - 1)
    cursor = first_td
    while cursor <= last_td:
        schedule = get_session_schedule(cursor, root_symbol=root_symbol)
        if (
            schedule.close_utc is not None
            and schedule.open_utc < end_ts
            and schedule.close_utc > start_ts
        ):
            open_sessions.append(
                (max(start_ts, schedule.open_utc), min(end_ts, schedule.close_utc))
            )
        cursor += timedelta(days=1)
    return _subtract_spans_fast([(start_ts, end_ts)], open_sessions)


def _subtract_spans(
    base_spans: Sequence[tuple[int, int]],
    excluded_spans: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract excluded [s, e) spans from base [s, e) spans."""
    result = [(s, e) for s, e in base_spans if s < e]
    for ex_s, ex_e in excluded_spans:
        if ex_s >= ex_e:
            continue
        next_spans: list[tuple[int, int]] = []
        for cur_s, cur_e in result:
            if ex_e <= cur_s or ex_s >= cur_e:
                next_spans.append((cur_s, cur_e))
            else:
                if cur_s < ex_s:
                    next_spans.append((cur_s, ex_s))
                if ex_e < cur_e:
                    next_spans.append((ex_e, cur_e))
        result = next_spans
        if not result:
            break
    return result


def _coalesce_spans(spans: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sort and merge overlapping or adjacent [start, end) spans."""
    ordered = sorted((s, e) for s, e in spans if s < e)
    merged: list[tuple[int, int]] = []
    for s, e in ordered:
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    return merged


def _split_1d_atomic_spans(
    span_s: int,
    span_e: int,
    *,
    root_symbol: str | None,
) -> list[tuple[int, int]]:
    """Split a 1d [span_s, span_e) interval at every 1d session open and close boundary."""
    if span_s >= span_e:
        return []
    boundaries: set[int] = {span_s, span_e}
    b_s, _ = bucket_bounds(span_s, "1d", root_symbol=root_symbol)
    cursor = b_s
    step_sec = timeframe_seconds("1d")
    while cursor < span_e:
        s_open, s_close = bucket_bounds(cursor, "1d", root_symbol=root_symbol)
        if span_s < s_open < span_e:
            boundaries.add(s_open)
        if span_s < s_close < span_e:
            boundaries.add(s_close)
        next_cursor = (
            first_bucket_open_at_or_after(s_close, "1d")
            if s_close > cursor
            else cursor + step_sec
        )
        if next_cursor <= cursor:
            next_cursor = cursor + step_sec
        cursor = next_cursor
    pts = sorted(boundaries)
    return [(pts[i], pts[i + 1]) for i in range(len(pts) - 1) if pts[i] < pts[i + 1]]


def _spans_cover(spans: Sequence[tuple[int, int]], start_ts: int, end_ts: int) -> bool:
    """Return True iff coalesced [s, e) spans fully cover [start_ts, end_ts)."""
    if start_ts >= end_ts:
        return False
    return any(s <= start_ts and end_ts <= e for s, e in spans)


def _spans_cover_sorted(
    coalesced_spans: Sequence[tuple[int, int]],
    span_starts: Sequence[int],
    start_ts: int,
    end_ts: int,
) -> bool:
    """O(log N) variant of _spans_cover for coalesced [s, e) spans."""
    if start_ts >= end_ts or not coalesced_spans:
        return False
    idx = bisect_right(span_starts, start_ts) - 1
    return idx >= 0 and coalesced_spans[idx][1] >= end_ts


def _any_span_overlaps_sorted(
    coalesced_spans: Sequence[tuple[int, int]],
    span_ends: Sequence[int],
    start_ts: int,
    end_ts: int,
) -> bool:
    """Return True iff any span in coalesced_spans overlaps [start_ts, end_ts) in O(log N)."""
    if start_ts >= end_ts or not coalesced_spans:
        return False
    idx = bisect_right(span_ends, start_ts)
    return idx < len(coalesced_spans) and coalesced_spans[idx][0] < end_ts


def _subtract_spans_fast(
    base_spans: Sequence[tuple[int, int]],
    excluded_spans: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract excluded [s, e) spans from base_spans in O((N + M) log(N + M))."""
    norm_base = _coalesce_spans(base_spans)
    if not norm_base:
        return []
    norm_excl = _coalesce_spans(excluded_spans)
    if not norm_excl:
        return norm_base
    result: list[tuple[int, int]] = []
    j = 0
    n_excl = len(norm_excl)
    for b_s, b_e in norm_base:
        cur_s = b_s
        while j < n_excl and norm_excl[j][1] <= cur_s:
            j += 1
        k = j
        while k < n_excl and norm_excl[k][0] < b_e:
            ex_s, ex_e = norm_excl[k]
            if cur_s < ex_s:
                result.append((cur_s, ex_s))
            if ex_e > cur_s:
                cur_s = ex_e
            if ex_e <= b_e:
                j = k + 1
            if cur_s >= b_e:
                break
            k += 1
        if cur_s < b_e:
            result.append((cur_s, b_e))
    return result


def _subtract_single_span_sorted(
    start_ts: int,
    end_ts: int,
    coalesced_excl: Sequence[tuple[int, int]],
    excl_ends: Sequence[int],
) -> list[tuple[int, int]]:
    """Subtract coalesced_excl from [start_ts, end_ts) in O(log M + K)."""
    if start_ts >= end_ts:
        return []
    if not coalesced_excl:
        return [(start_ts, end_ts)]
    idx = bisect_right(excl_ends, start_ts)
    if idx >= len(coalesced_excl) or coalesced_excl[idx][0] >= end_ts:
        return [(start_ts, end_ts)]
    out: list[tuple[int, int]] = []
    cur_s = start_ts
    n_excl = len(coalesced_excl)
    while idx < n_excl and coalesced_excl[idx][0] < end_ts:
        ex_s, ex_e = coalesced_excl[idx]
        if cur_s < ex_s:
            out.append((cur_s, ex_s))
        if ex_e > cur_s:
            cur_s = ex_e
        if cur_s >= end_ts:
            break
        idx += 1
    if cur_s < end_ts:
        out.append((cur_s, end_ts))
    return out


def _filter_bars_in_spans(
    bars: Sequence[OHLCVBar],
    coalesced_spans: Sequence[tuple[int, int]],
) -> list[OHLCVBar]:
    """Return bars whose time falls inside any span in coalesced_spans in O(N log M)."""
    if not bars or not coalesced_spans:
        return []
    starts = [s for s, _ in coalesced_spans]
    n_spans = len(coalesced_spans)
    out: list[OHLCVBar] = []
    for bar in bars:
        idx = bisect_right(starts, bar.time) - 1
        if 0 <= idx < n_spans and coalesced_spans[idx][1] > bar.time:
            out.append(bar)
    return out


def _persisted_non_blocking_1m_spans(
    cov_intervals: Sequence[Any],
    *,
    closed_1m_end: int,
    window_start: int | None = None,
    confirmed_recent_interior: Sequence[tuple[int, int]] = (),
) -> list[tuple[int, int]]:
    """Return persisted ancient (>15m) and confirmed Tier 2 non-truncated 1m PROVIDER_GAP spans."""
    recent_cutoff = closed_1m_end - _RECENT_1M_GAP_BLOCK_WINDOW_SEC
    confirmed_set = set(confirmed_recent_interior)
    spans: list[tuple[int, int]] = []
    for iv in cov_intervals:
        if iv.status != "PROVIDER_GAP" or iv.truncated:
            continue
        if not (iv.end_ts <= recent_cutoff or (iv.start_ts, iv.end_ts) in confirmed_set):
            continue
        start_ts = (
            max(iv.start_ts, window_start) if window_start is not None else iv.start_ts
        )
        end_ts = min(iv.end_ts, closed_1m_end)
        if start_ts < end_ts:
            spans.append((start_ts, end_ts))
    return spans


def _group_contiguous_bucket_spans(
    buckets: Sequence[int],
    tf: str,
    *,
    root_symbol: str | None,
) -> list[tuple[int, int]]:
    """Group sorted bucket-open timestamps into contiguous [start, end) spans."""
    spans: list[tuple[int, int]] = []
    for b in sorted(buckets):
        b_start, b_end = bucket_bounds(b, tf, root_symbol=root_symbol)
        if spans and spans[-1][1] == b_start:
            spans[-1] = (spans[-1][0], b_end)
        else:
            spans.append((b_start, b_end))
    return spans


def _overlapping_htf_bucket_spans(
    gap_spans: Sequence[tuple[int, int]],
    htf: str,
    *,
    horizon_end: int,
    root_symbol: str | None,
) -> tuple[set[int], list[tuple[int, int]]]:
    """Return overlapping HTF bucket opens and coalesced [start, end) spans up to horizon_end."""
    bucket_starts: set[int] = set()
    for g_s, g_e in gap_spans:
        eff_end = min(g_e, horizon_end)
        if g_s >= eff_end:
            continue
        cursor = bucket_open_utc(g_s, htf)
        while cursor < eff_end:
            b_start, b_end = bucket_bounds(cursor, htf, root_symbol=root_symbol)
            if b_end > horizon_end:
                break
            bucket_starts.add(b_start)
            cursor = b_end
    if not bucket_starts:
        return set(), []
    return bucket_starts, _group_contiguous_bucket_spans(
        sorted(bucket_starts), htf, root_symbol=root_symbol
    )


class _StaleGenerationAbort(Exception):
    """Internal control-flow signal when a newer disconnect/recovery supersedes work."""


class _RestAuthoritativeBarMissingError(RuntimeError):
    """Raised when SQLite COMPLETE claims a bar that is missing in Parquet/REST."""


class _Step0JournalFailedError(RuntimeError):
    """Raised when Step 0 pre-mutation write-ahead journal persistence fails."""


class FeedResumeDeniedError(Exception):
    """Typed barrier denial raised when manual feed resume is blocked."""

    def __init__(self, status_code: int, code: str, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.code = code
        self.detail = detail


@dataclass
class _LivePersistItem:
    """Queued live persistence/broadcast item with optional in-place open-bar coalescing."""

    gen: int
    now_utc: int
    broadcast: bool
    bar_evt: AggregatedBarEvent
    contract_gen: int = 0


class _AggregatePersistQueueView:
    """Read/clear view across per-contract persist queues and global fallback queue."""

    def __init__(self, service: LiveFeedService) -> None:
        self._service = service

    def _queues(self) -> list[deque[_LivePersistItem]]:
        queues = [self._service._global_live_persist_queue]
        queues.extend(c.persist_queue for c in self._service._contracts.values())
        return queues

    def __len__(self) -> int:
        return sum(len(q) for q in self._queues())

    def __bool__(self) -> bool:
        return any(bool(q) for q in self._queues())

    def __iter__(self) -> Iterator[_LivePersistItem]:
        for q in self._queues():
            yield from q

    def clear(self) -> None:
        for q in self._queues():
            q.clear()


@dataclass
class OverflowBucketState:
    """Per-bucket overflow persistence tracking within a contract episode."""

    tf: str
    b_start: int
    b_end: int
    journal_ok: bool = False
    sqlite_ok: bool = False
    retry_attempt: int = 0
    in_flight: bool = False
    retry_task: asyncio.Task[None] | None = None
    episode_id: int = 0


@dataclass(frozen=True)
class _OpenBucketSnapshot:
    """Immutable pre-verification snapshot for versioned open-bucket retirement."""

    target_spans: tuple[tuple[int, int], ...]
    corrupted_targets: dict[tuple[int, int], tuple[int, int]]
    journal_seqs: dict[str, int]
    startup_fence_ids: frozenset[int]
    closed_end_ts: int
    now_utc: int


@dataclass(frozen=True)
class _UnknownFloorSnapshot:
    """Immutable pre-verification snapshot for proof-based unknown_floor clearing."""

    journal_seqs: dict[str, int]
    sqlite_fence_ids: frozenset[int]
    sqlite_fence_bounds: dict[int, tuple[int, int, str]] = field(default_factory=dict)


@dataclass
class ContractFeedRuntime:
    """Mutable per-contract feed status, scoped persist/recovery queues, and writer ownership."""

    contract_id: str
    live_mode: bool
    root_symbol: str | None
    state: FeedState = "DISCONNECTED"
    unresolved_gaps: int = 0
    recovery_duration_ms: int | None = None
    last_event_monotonic: float | None = None
    last_error: str | None = None
    watermarks: dict[str, int] = field(default_factory=dict)
    unhealed_gap_starts: dict[str, int] = field(default_factory=dict)
    unhealed_gap_buckets: dict[str, set[int]] = field(default_factory=dict)
    subscribed_at_utc: int | None = None
    coverage_heal_seq: int = 0
    interior_lineage_lock: threading.Lock = field(default_factory=threading.Lock)
    interior_lineage_epoch: int = 0
    recent_interior_omission_first_seen: dict[
        tuple[int, int], tuple[float, int, int, int, int]
    ] = field(default_factory=dict)
    recent_interior_omission_confirmed: dict[
        tuple[int, int], tuple[float, int, int, int, int]
    ] = field(default_factory=dict)
    interior_fetch_seq: int = 0
    last_135m_close_utc: int | None = None
    scanner_bootstrapped: bool = False
    last_trade_utc: int | None = None
    generation: int = 0
    persist_queue: deque[_LivePersistItem] = field(default_factory=deque)
    persist_pending_open: dict[tuple[str, bool, str], _LivePersistItem] = field(
        default_factory=dict
    )
    persist_worker_task: asyncio.Task[None] | None = None
    persist_busy: bool = False
    in_flight_persist_batch: tuple[AggregatedBarEvent, ...] = ()
    recovery_queue: asyncio.Queue[SignalRTickEvent] | None = None
    local_overflowed: bool = False
    recovery_task: asyncio.Task[None] | None = None
    pending_recovery_ticks: list[SignalRTickEvent] = field(default_factory=list)
    replayed_tick_tfs: dict[int, set[str]] = field(default_factory=dict)
    write_owner_mode: WriteOwnerMode = "LIVE"
    active_owner_gen: tuple[int, int] = (0, 0)
    active_writers: dict[tuple[int, int], set[str]] = field(default_factory=dict)
    affected_intervals: dict[str, set[tuple[int, int]]] = field(default_factory=dict)
    corrupt_commit_pending: bool = False
    live_tick_tasks: set[asyncio.Task[None]] = field(default_factory=set)
    writers_changed_event: asyncio.Event | None = None
    last_degraded_at_mono: float | None = None
    overflow_bucket_states: dict[tuple[int, int, int, str, int], OverflowBucketState] = field(
        default_factory=dict
    )
    overflow_episode_seq: int = 1
    next_bucket_episode_seq: int = 0
    abandoned_repair_cursor: int = 0
    abandoned_repair_cooldowns: dict[tuple[str, int, int], float] = field(
        default_factory=dict
    )
    derived_15m_barrier_cursor: int = 0
    derived_15m_barrier_cooldowns: dict[tuple[str, int, int], float] = field(
        default_factory=dict
    )
    barrier_1d_window_cursors: dict[tuple[int, int, int], int] = field(default_factory=dict)
    barrier_1d_rr_cursor: int = 0


@dataclass(frozen=True, slots=True)
class ShutdownAuthorityReceipt:
    """Immutable proof that LiveFeedService.stop() teardown completed cleanly."""

    boot_id: str
    stop_seq: int
    stop_completed: bool
    fronts: Mapping[tuple[str, bool, str], str]


class LiveFeedService:
    """Coordinates SignalR Market Hub, bounded recovery queue, REST reconciliation, and status."""

    def __init__(
        self,
        settings: Settings,
        auth_service: TopstepAuthService,
        rest_client: Any,
        parquet_store: ParquetStore,
        sqlite_store: SqliteStore,
        aggregator: BarAggregator | None = None,
        broadcaster: WsBroadcaster | None = None,
        signalr_hub: SignalRMarketHub | None = None,
        *,
        recovery_timeframes: Sequence[str] | None = None,
        initial_backfill_bars: int = 10,
        degraded_retry_interval_sec: float = 15.0,
        on_bar_signal: SignalCallback | None = None,
        clock: Callable[[], int] | None = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
        max_ws_contracts: int = 16,
        scanner_symbols: Sequence[str] = ALL_ROOT_SYMBOLS,
        scanner_enabled: bool | None = None,
        history_service: HistoryBackfillService | None = None,
        scanner_bootstrap_days: int = 90,
        scanner_retry_interval_sec: float = 30.0,
        scanner_rollover_interval_sec: float = 3600.0,
        rate_limit_cooldown_sec: float = 60.0,
        bar_close_flush_grace_sec: int = 2,
        late_tick_grace_sec: int | None = None,
        arbiter: _SharedExecutorArbiter | None = None,
        coordinator: _StoragePublicationCoordinator | None = None,
        boot_id: str | None = None,
        persist_drain_timeout_sec: float = 5.0,
    ) -> None:
        self._settings = settings
        self._auth = auth_service
        self._rest = rest_client
        self._parquet = parquet_store
        self._sqlite = sqlite_store
        self._arbiter = arbiter
        resolved_coord = (
            coordinator
            or getattr(parquet_store, "_coordinator", None)
            or getattr(sqlite_store, "_coordinator", None)
        )
        self._coordinator = resolved_coord
        self._boot_id: str = boot_id or (
            resolved_coord.boot_id if resolved_coord is not None else str(uuid.uuid4())
        )
        self._status_seq: int = 1
        self._persist_drain_timeout_sec = max(0.01, float(persist_drain_timeout_sec))
        self._data_dir = Path(settings.data_dir)
        self._journal_path = self._data_dir / "close_intent_journal.json"
        self._clean_marker_path = self._data_dir / "clean_shutdown.marker"
        self._journal_lock = asyncio.Lock()
        self._journal_io_lock = threading.RLock()
        self._journal_entries: dict[str, dict[str, Any]] = {}
        self._journal_unreadable = False
        self._journal_next_seq: int = 1
        self._journal_mutation_epoch: int = 0
        self._overflow_latched_unhealthy: bool = False
        self._overflow_latch_epoch: int = 0
        self._non_overflow_storage_unhealthy: bool = False
        self._active_unknown_floor_mirror_tasks: dict[StorageDatasetKey, asyncio.Task[None]] = {}
        self._active_repair_lock = (
            getattr(self._sqlite, "_active_repair_lock", None) or threading.RLock()
        )
        raw_repair_keys = getattr(self._sqlite, "_active_repair_keys", None)
        self._active_repair_keys: dict[StorageDatasetKey, int] = (
            raw_repair_keys if isinstance(raw_repair_keys, dict) else {}
        )
        raw_repair_fences = getattr(self._sqlite, "_active_repair_fences", None)
        self._active_repair_fences: set[int] = (
            raw_repair_fences if isinstance(raw_repair_fences, set) else set()
        )
        self._parquet_mutations_blocked = False
        self._dirty_startup_active = False
        self._dirty_refresh_seq = 0
        self._global_recovery_active = False
        self._global_recovery_exec = False
        self._forming_lock = threading.Lock()
        self._forming_revs: dict[tuple[str, bool], int] = {}
        if aggregator is None:
            eff_late_grace = (
                int(settings.late_tick_grace_sec)
                if late_tick_grace_sec is None
                else max(0, int(late_tick_grace_sec))
            )
            self._aggregator = BarAggregator(late_tick_grace_sec=eff_late_grace)
            self._late_tick_grace_sec = self._aggregator.late_tick_grace_sec
        else:
            self._aggregator = aggregator
            if late_tick_grace_sec is not None:
                req_grace = max(0, int(late_tick_grace_sec))
                if req_grace != aggregator.late_tick_grace_sec:
                    raise ValueError(
                        "late_tick_grace_sec must match injected aggregator.late_tick_grace_sec "
                        f"({req_grace} != {aggregator.late_tick_grace_sec})"
                    )
            self._late_tick_grace_sec = self._aggregator.late_tick_grace_sec
        self._broadcaster = broadcaster
        raw_tfs = (
            self._aggregator.timeframes
            if recovery_timeframes is None
            else recovery_timeframes
        )
        self._recovery_timeframes = tuple(
            dict.fromkeys(normalize_timeframe(tf) for tf in raw_tfs)
        )
        if not self._recovery_timeframes:
            raise ValueError("LiveFeedService requires at least one recovery timeframe")
        if max_ws_contracts < 1:
            raise ValueError("max_ws_contracts must be >= 1")
        self._initial_backfill_bars = max(2, int(initial_backfill_bars))
        self._degraded_retry_interval_sec = max(0.1, float(degraded_retry_interval_sec))
        self._max_ws_contracts = int(max_ws_contracts)
        self._on_bar_signal = on_bar_signal
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._mono_clock = monotonic_clock

        self._hub: SignalRMarketHub = signalr_hub or SignalRMarketHub(
            settings,
            auth_service=auth_service,
            on_event=self.handle_hub_event,
            monotonic_clock=monotonic_clock,
        )
        # Ensure callback is attached if caller injected an external hub without on_event.
        if self._hub._on_event is None:
            self._hub._on_event = self.handle_hub_event

        self._contracts: dict[str, ContractFeedRuntime] = {}
        self._explicit_contracts: set[str] = set()
        self._ws_contracts: set[str] = set()
        self._scanner_symbols: tuple[str, ...] = tuple(
            dict.fromkeys(
                s.strip().upper() for s in scanner_symbols if isinstance(s, str) and s.strip()
            )
        )
        self._scanner_enabled: bool = (
            bool(settings.alert_scanner_enabled)
            if scanner_enabled is None
            else bool(scanner_enabled)
        )
        self._scanner_contracts: dict[str, str] = {}
        self._authoritative_front_contracts: dict[tuple[str, bool, str], str] = {}
        self._stop_seq: int = 0
        self._shutdown_authority_receipt: ShutdownAuthorityReceipt | None = None
        self._scanner_symbol_errors: dict[str, str] = {}
        self._history_service = history_service
        self._scanner_bootstrap_days = max(1, min(int(scanner_bootstrap_days), 180))
        self._scanner_retry_interval_sec = max(0.05, float(scanner_retry_interval_sec))
        self._scanner_rollover_interval_sec = max(0.1, float(scanner_rollover_interval_sec))
        self._rate_limit_cooldown_sec = max(0.05, float(rate_limit_cooldown_sec))
        self._bar_close_flush_grace_sec = max(0, int(bar_close_flush_grace_sec))
        self._rate_limit_cooldown_until_mono: float | None = None
        self._scanner_lock = asyncio.Lock()
        self._scanner_generation = 0
        self._last_scanner_refresh_mono: float | None = None
        self._scanner_refresh_task: asyncio.Task[None] | None = None
        self._feed_state: FeedState = "DISCONNECTED"
        self._last_event_monotonic: float | None = None
        self._recovery_duration_ms: int | None = None
        self._queue_overflow_count = 0
        self._global_unresolved_gaps = 0
        self._recovered_historical_count = 0
        self._last_error: str | None = None

        self._recovery_queue: asyncio.Queue[SignalRTickEvent] = asyncio.Queue(
            maxsize=settings.signalr_recovery_queue_maxsize
        )
        self._quarantine_queue: asyncio.Queue[
            tuple[StorageDatasetKey, int | None, int, str, str, str, int, int]
        ] = asyncio.Queue(maxsize=settings.signalr_recovery_queue_maxsize)
        self._quarantine_worker_task: asyncio.Task[None] | None = None
        self._recovery_overflowed = False
        self._pending_by_contract: dict[str, list[SignalRTickEvent]] = {}
        self._replayed_tick_tfs: dict[int, set[str]] = {}
        self._pending_recovery_ticks_count = 0
        self._recovery_task: asyncio.Task[None] | None = None
        self._live_tick_tasks: set[asyncio.Task[None]] = set()
        self._corrupt_commit_tasks: set[asyncio.Task[None]] = set()
        self._global_live_persist_queue: deque[_LivePersistItem] = deque()
        self._live_pending_open: dict[tuple[str, bool, str], _LivePersistItem] = {}
        self._pending_close_ack: dict[tuple[str, bool, str], set[int]] = {}
        self._held_successor_open: dict[tuple[str, bool, str], AggregatedBarEvent] = {}
        self._global_in_flight_persist_batch: tuple[AggregatedBarEvent, ...] = ()
        self._global_corrupt_commit_pending: bool = False
        self._storage_unhealthy: bool = False
        self._unflushed_closes_discarded_on_stop: bool = False
        self._global_live_persist_busy = False
        self._global_live_persist_worker_task: asyncio.Task[None] | None = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._running = False
        self._stopping = False
        self._generation = 0
        self._last_connected_utc: int | None = None
        self._last_degraded_at_mono: float | None = None
        self._auth_retry_pending = False
        self._last_auth_retry_mono: float | None = None
        self._auth_retry_delay_sec = max(0.01, settings.signalr_reconnect_initial_delay_sec)
        self._lifecycle_tx_lock = asyncio.Lock()
        self._hub_lifecycle_lock = asyncio.Lock()
        self._coverage_write_lock = asyncio.Lock()
        self._provider_restriction_uncertain = False
        self._persisted_hub_paused = False
        self._persisted_pause_reason: str | None = None
        self._hub_restriction_loaded = False
        self._restriction_load_lock = asyncio.Lock()
        self._hub_session_owner: int | None = None
        self._hub_session_retiring: int | None = None
        self._hub_session_last_final = 0
        self._hub_next_session_id = 0
        self._transport_unverified = False
        self._last_disconnect_code: str | None = None
        self._hub_was_connected = bool(self._hub.is_connected)
        self._pending_overflow_corrupt_keys: set[
            tuple[str, bool, tuple[tuple[str, int, int], ...]]
        ] = set()
        if callable(getattr(self._hub, "set_lifecycle_callbacks", None)):
            self._hub.set_lifecycle_callbacks(
                allocate_session=self._allocate_hub_session,
                on_check_admission=self._on_hub_check_admission,
                on_before_connect=self._on_hub_before_connect,
                on_connect_outcome=self._on_hub_connect_outcome,
            )

    @property
    def lifecycle_tx_lock(self) -> asyncio.Lock:
        """Outer lifecycle transaction lock (_lifecycle_tx_lock -> _hub_lifecycle_lock -> auth)."""
        return self._lifecycle_tx_lock

    def _is_hub_blocked(self) -> bool:
        return bool(
            self._stopping
            or self._transport_unverified
            or getattr(self._hub, "transport_unverified", False)
            or self._provider_restriction_uncertain
            or self._persisted_hub_paused
            or getattr(self._hub, "hub_paused", False)
        )

    async def _stop_hub_locked(self) -> None:
        """Mark retiring owner before cancelling hub session so SignalRTeardownEvent reconciles."""
        if self._hub_session_owner is not None and self._hub_session_retiring is None:
            self._hub_session_retiring = self._hub_session_owner
        await self._hub.stop()

    def _allocate_hub_session(self) -> int | None:
        if (
            self._is_hub_blocked()
            or self._hub_session_owner is not None
            or self._hub_session_retiring is not None
        ):
            return None
        self._hub_next_session_id += 1
        self._hub_session_owner = self._hub_next_session_id
        return self._hub_session_owner

    async def _ensure_hub_restriction_loaded(self) -> None:
        if self._hub_restriction_loaded:
            return
        async with self._restriction_load_lock:
            if self._hub_restriction_loaded:
                return
            if not hasattr(self._sqlite, "load_hub_restriction_state"):
                self._hub_restriction_loaded = True
                return
            res = await self._sqlite.load_hub_restriction_state()
            if res.uncertain:
                self._provider_restriction_uncertain = True
                self._last_error = self._redact(
                    res.error or "Provider restriction state uncertain"
                )
            elif res.state is not None and res.state.kind == "HOLD":
                now_mono = self._mono_clock()
                deadline: float | None = None
                if res.state.duration_sec > 0:
                    deadline = now_mono + float(res.state.duration_sec)
                    self._rate_limit_cooldown_until_mono = max(
                        self._rate_limit_cooldown_until_mono or 0.0,
                        deadline,
                    )
                if res.state.paused:
                    self._persisted_hub_paused = True
                    self._persisted_pause_reason = "rate_limited_paused"
                    if res.state.reason and res.state.reason not in {
                        "rate_limited_paused",
                        "http_429_rate_limit",
                    }:
                        self._last_error = self._redact(res.state.reason)
                if callable(getattr(self._hub, "set_persisted_restriction", None)):
                    self._hub.set_persisted_restriction(
                        cooldown_until_mono=deadline,
                        paused=res.state.paused,
                        pause_reason=self._persisted_pause_reason,
                    )
            self._hub_restriction_loaded = True

    async def _write_restriction_shielded(
        self,
        *,
        kind: str,
        duration_sec: float,
        paused: bool,
        reason: str,
    ) -> bool:
        if not hasattr(self._sqlite, "write_hub_restriction_state"):
            return True
        task = asyncio.ensure_future(
            self._sqlite.write_hub_restriction_state(
                kind=cast(Any, kind),
                duration_sec=duration_sec,
                paused=paused,
                reason=self._redact(reason)[:256],
            )
        )
        cancelled: asyncio.CancelledError | None = None
        while True:
            try:
                await asyncio.shield(task)
                break
            except asyncio.CancelledError as exc:
                if cancelled is None:
                    cancelled = exc
                if task.done():
                    break
            except Exception:
                break
        if task.cancelled():
            self._provider_restriction_uncertain = True
            self._last_error = self._redact(
                f"Cancelled {kind} hub restriction state write"
            )
            self._broadcast_status()
            if cancelled is not None:
                raise cancelled
            return False
        exc_obj = task.exception()
        if exc_obj is not None:
            self._provider_restriction_uncertain = True
            self._last_error = self._redact(
                f"Failed to commit {kind} hub restriction state: {exc_obj}"
            )
            self._broadcast_status()
            if cancelled is not None:
                raise cancelled
            return False
        if cancelled is not None:
            raise cancelled
        return True

    async def _on_hub_check_admission(self) -> bool:
        await self._ensure_hub_restriction_loaded()
        return not self._is_hub_blocked()

    async def _on_hub_before_connect(self) -> bool:
        await self._ensure_hub_restriction_loaded()
        if self._is_hub_blocked():
            return False
        return await self._write_restriction_shielded(
            kind="PENDING",
            duration_sec=0.0,
            paused=False,
            reason="connect_attempt",
        )

    async def _on_hub_connect_outcome(
        self,
        kind: str,
        duration_sec: float,
        paused: bool,
        reason: str,
    ) -> bool:
        now_mono = self._mono_clock()
        if duration_sec > 0.0:
            deadline = now_mono + float(duration_sec)
            self._rate_limit_cooldown_until_mono = max(
                self._rate_limit_cooldown_until_mono or 0.0,
                deadline,
            )
        if paused:
            self._persisted_hub_paused = True
            self._persisted_pause_reason = "rate_limited_paused"
        return await self._write_restriction_shielded(
            kind=kind,
            duration_sec=duration_sec,
            paused=paused,
            reason=reason,
        )

    @property
    def hub(self) -> SignalRMarketHub:
        """Underlying SignalRMarketHub transport instance."""
        return self._hub

    @property
    def feed_state(self) -> FeedState:
        """Current aggregate live feed state."""
        return self._feed_state

    @property
    def live_alerts_enabled(self) -> bool:
        """True iff aggregate feed is LIVE (suppressed during DISCONNECTED/RECOVERING/DEGRADED)."""
        return self._feed_state == "LIVE"

    @property
    def queue_overflow_count(self) -> int:
        """Number of recovery ticks rejected due to bounded queue overflow."""
        return self._queue_overflow_count

    @property
    def recovered_historical_count(self) -> int:
        """Number of bars tagged RECOVERED_HISTORICAL during recovery reconciliation."""
        return self._recovered_historical_count

    @property
    def active_contracts(self) -> tuple[str, ...]:
        """Ordered list of currently tracked contract IDs."""
        return tuple(self._contracts.keys())

    @property
    def boot_id(self) -> str:
        """Unique UUID4 identifier for the current server boot."""
        return self._boot_id

    @property
    def status_seq(self) -> int:
        """Monotonic status sequence number within the current server boot."""
        return self._status_seq

    @property
    def global_recovery_active(self) -> bool:
        """Return True iff global hub-wide recovery is active."""
        return self._global_recovery_active

    @property
    def is_storage_unhealthy(self) -> bool:
        """Return True iff a durable SQLite CORRUPTED fallback write failed."""
        return self._storage_unhealthy

    @property
    def is_parquet_mutations_blocked(self) -> bool:
        """Return True iff Parquet writes must fail closed (unhealthy or sentinel fail)."""
        return self._storage_unhealthy or self._parquet_mutations_blocked

    @property
    def _live_persist_queue(self) -> deque[_LivePersistItem] | _AggregatePersistQueueView:
        if not self._settings.per_contract_recovery_enabled:
            return self._global_live_persist_queue
        return _AggregatePersistQueueView(self)

    @property
    def _live_persist_worker_task(self) -> asyncio.Task[None] | None:
        if self._global_live_persist_worker_task is not None:
            return self._global_live_persist_worker_task
        for c_state in self._contracts.values():
            if c_state.persist_worker_task is not None and not c_state.persist_worker_task.done():
                return c_state.persist_worker_task
        return None

    @_live_persist_worker_task.setter
    def _live_persist_worker_task(self, value: asyncio.Task[None] | None) -> None:
        self._global_live_persist_worker_task = value

    @property
    def _live_persist_busy(self) -> bool:
        return self._global_live_persist_busy or any(
            c.persist_busy for c in self._contracts.values()
        )

    @_live_persist_busy.setter
    def _live_persist_busy(self, value: bool) -> None:
        self._global_live_persist_busy = bool(value)

    @property
    def _in_flight_persist_batch(self) -> tuple[AggregatedBarEvent, ...]:
        items = list(self._global_in_flight_persist_batch)
        for c_state in self._contracts.values():
            if c_state.in_flight_persist_batch:
                items.extend(c_state.in_flight_persist_batch)
        return tuple(items)

    @_in_flight_persist_batch.setter
    def _in_flight_persist_batch(self, value: tuple[AggregatedBarEvent, ...]) -> None:
        self._global_in_flight_persist_batch = tuple(value)

    @property
    def _corrupt_commit_pending(self) -> bool:
        return self._global_corrupt_commit_pending or any(
            c.corrupt_commit_pending for c in self._contracts.values()
        )

    @_corrupt_commit_pending.setter
    def _corrupt_commit_pending(self, value: bool) -> None:
        self._global_corrupt_commit_pending = bool(value)

    def _advance_status_seq(self) -> int:
        self._status_seq += 1
        return self._status_seq

    def is_contract_live_alerts_enabled(self, contract_id: str) -> bool:
        """Return True iff contract is LIVE, unfenced, and free of pending startup fences."""
        if self._hub.is_connected:
            self._hub_was_connected = True
        hub_gate_active = self._settings.signalr_enabled and (
            self._hub_was_connected
            or self._transport_unverified
            or bool(getattr(self._hub, "transport_unverified", False))
            or self._persisted_hub_paused
            or bool(getattr(self._hub, "hub_paused", False))
            or self._last_disconnect_code is not None
            or type(self._hub).__name__ != "SignalRMarketHub"
        )
        if (
            self._storage_unhealthy
            or self._parquet_mutations_blocked
            or self._recovery_overflowed
            or self._global_recovery_active
            or (hub_gate_active and not self._hub.is_connected)
            or (
                not self._settings.per_contract_recovery_enabled
                and self._feed_state in ("DISCONNECTED", "RECOVERING")
            )
        ):
            return False
        cid = contract_id.strip().upper()
        c_state = self._contracts.get(cid)
        if (
            c_state is None
            or c_state.state != "LIVE"
            or c_state.write_owner_mode != "LIVE"
            or c_state.local_overflowed
            or c_state.corrupt_commit_pending
            or self._hub.has_pending_subscription(c_state.contract_id)
        ):
            return False
        managed_tfs = tuple(
            self._live_managed_timeframes() | set(c_state.affected_intervals.keys())
        )
        if self._sqlite.has_startup_pending_fences_sync(
            live_mode=c_state.live_mode,
            contract_id=c_state.contract_id,
            timeframes=managed_tfs,
        ):
            return False
        if self._sqlite.has_corrupted_coverage_sync(
            live_mode=c_state.live_mode,
            contract_id=c_state.contract_id,
            timeframes=managed_tfs,
        ):
            return False
        if self._has_journal_entries_for_contract(c_state.contract_id, c_state.live_mode):
            return False
        return True

    def _redact(self, text: str) -> str:
        secrets = tuple(
            s
            for s in (
                *self._auth.active_redaction_secrets(),
                self._settings.topstepx_api_key,
                self._settings.app_password_hash,
                self._settings.app_session_secret,
                getattr(self._settings, "telegram_bot_token", None),
                getattr(self._settings, "telegram_chat_id", None),
            )
            if s
        )
        return redact_secrets(text, secrets)

    def _recompute_aggregate_state(self) -> FeedState:
        if not self._contracts:
            return self._feed_state
        prev_state = self._feed_state
        states = {c.state for c in self._contracts.values()}
        if "RECOVERING" not in states and not self._global_recovery_exec:
            self._global_recovery_active = False
        if self._global_recovery_active or "RECOVERING" in states:
            self._feed_state = "RECOVERING"
        elif "DISCONNECTED" in states and not self._hub.is_connected:
            self._feed_state = "DISCONNECTED"
        elif "DEGRADED" in states:
            self._feed_state = "DEGRADED"
        elif "DISCONNECTED" in states:
            self._feed_state = "DISCONNECTED"
        else:
            self._feed_state = "LIVE"
        if self._feed_state != prev_state:
            self._advance_status_seq()
        return self._feed_state

    def _broadcast_status(self) -> None:
        self._advance_status_seq()
        if self._broadcaster is not None:
            self._broadcaster.publish_feed_status(self.get_status_snapshot())

    def emit_status_snapshot(self) -> None:
        """Broadcast current live-feed telemetry snapshot to connected WS clients."""
        self._broadcast_status()

    def bump_forming_rev(self, contract_id: str, live_mode: bool | None = None) -> int:
        """Increment and return monotonic forming revision for (contract_id, live_mode)."""
        cid = contract_id.strip().upper()
        with self._forming_lock:
            if live_mode is None:
                latest = 0
                for mode in (False, True):
                    k = (cid, mode)
                    nxt = self._forming_revs.get(k, 0) + 1
                    self._forming_revs[k] = nxt
                    latest = max(latest, nxt)
                return latest
            k = (cid, bool(live_mode))
            nxt = self._forming_revs.get(k, 0) + 1
            self._forming_revs[k] = nxt
            return nxt

    def get_forming_rev(self, contract_id: str, live_mode: bool) -> int:
        """Return monotonic forming revision for (contract_id, live_mode)."""
        cid = contract_id.strip().upper()
        with self._forming_lock:
            return self._forming_revs.get((cid, bool(live_mode)), 0)

    def capture_forming_snapshot(
        self,
        contract_id: str,
        live_mode: bool,
    ) -> tuple[dict[str, OHLCVBar], int]:
        """Atomically capture immutable open-bar copies across timeframes and forming_rev."""
        cid = contract_id.strip().upper()
        mode = bool(live_mode)
        with self._forming_lock:
            rev = self._forming_revs.get((cid, mode), 0)
            bars: dict[str, OHLCVBar] = {}
            for tf in self._aggregator.timeframes:
                bar = self._aggregator.get_open_bar(cid, mode, tf)
                if bar is not None:
                    bars[tf] = OHLCVBar(
                        time=bar.time,
                        open=bar.open,
                        high=bar.high,
                        low=bar.low,
                        close=bar.close,
                        volume=bar.volume,
                        is_closed=bar.is_closed,
                    )
            return bars, rev

    def _mark_degraded_timestamp(
        self,
        prev_feed_state: FeedState | None = None,
        *,
        force: bool = False,
    ) -> None:
        if self._feed_state != "DEGRADED":
            return
        if force or prev_feed_state != "DEGRADED" or self._last_degraded_at_mono is None:
            self._last_degraded_at_mono = self._mono_clock()

    def _transition_all_contracts(
        self,
        new_state: FeedState,
        *,
        broadcast: bool = True,
    ) -> None:
        prev_feed_state = self._feed_state
        for c in self._contracts.values():
            c.state = new_state
            self.bump_forming_rev(c.contract_id, c.live_mode)
        self._feed_state = new_state
        self._global_recovery_active = new_state == "RECOVERING"
        if new_state == "DEGRADED":
            self._mark_degraded_timestamp(prev_feed_state)
        if broadcast:
            self._broadcast_status()
        else:
            self._advance_status_seq()

    @staticmethod
    def _subtract_spans(
        base: Sequence[tuple[int, int]],
        to_remove: Sequence[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        spans = [(int(s), int(e)) for s, e in base if int(e) > int(s)]
        for rs, re in to_remove:
            if int(re) <= int(rs):
                continue
            next_spans: list[tuple[int, int]] = []
            for s, e in spans:
                if int(re) <= s or int(rs) >= e:
                    next_spans.append((s, e))
                else:
                    if s < int(rs):
                        next_spans.append((s, int(rs)))
                    if int(re) < e:
                        next_spans.append((int(re), e))
            spans = next_spans
        if not spans:
            return []
        spans.sort()
        merged: list[tuple[int, int]] = [spans[0]]
        for s, e in spans[1:]:
            ps, pe = merged[-1]
            if s <= pe:
                merged[-1] = (ps, max(pe, e))
            else:
                merged.append((s, e))
        return merged

    @staticmethod
    def _merge_spans(spans: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
        valid = sorted((int(s), int(e)) for s, e in spans if int(e) > int(s))
        if not valid:
            return []
        merged: list[tuple[int, int]] = [valid[0]]
        for s, e in valid[1:]:
            ps, pe = merged[-1]
            if s <= pe:
                merged[-1] = (ps, max(pe, e))
            else:
                merged.append((s, e))
        return merged

    @staticmethod
    def _spans_overlap(a: tuple[int, int], b: tuple[int, int]) -> bool:
        return a[0] < b[1] and b[0] < a[1]

    @staticmethod
    def _journal_entry_id(
        key: StorageDatasetKey,
        interval_start: int,
        interval_end: int,
        *,
        global_gen: int = 0,
        contract_gen: int = 0,
    ) -> str:
        return (
            f"{key.provider}|{int(bool(key.live_mode))}|{key.contract_id}|{key.timeframe}"
            f"|{int(interval_start)}|{int(interval_end)}|{int(global_gen)}:{int(contract_gen)}"
        )

    def _sync_storage_unhealthy_flags(self) -> None:
        unhealthy = self._non_overflow_storage_unhealthy or self._overflow_latched_unhealthy
        self._storage_unhealthy = unhealthy
        self._parquet_mutations_blocked = unhealthy

    def _latch_non_overflow_storage_unhealthy(self) -> None:
        self._non_overflow_storage_unhealthy = True
        self._sync_storage_unhealthy_flags()

    def _latch_overflow_storage_unhealthy(self) -> None:
        self._overflow_latch_epoch += 1
        self._overflow_latched_unhealthy = True
        self._sync_storage_unhealthy_flags()

    async def _clear_overflow_latched_health_if_clean(self) -> bool:
        if not self._overflow_latched_unhealthy:
            return True
        if self._non_overflow_storage_unhealthy or self._journal_unreadable:
            return False
        latch_epoch = self._overflow_latch_epoch
        for c_state in self._contracts.values():
            if any(
                not (st.journal_ok and st.sqlite_ok)
                for st in c_state.overflow_bucket_states.values()
            ):
                return False
        with self._journal_io_lock:
            if self._journal_unreadable or any(
                str(entry.get("kind") or "close_intent") == "unknown_floor"
                for entry in self._journal_entries.values()
            ):
                return False
        fences = await self._sqlite.get_startup_pending_fences()
        if any(f.reason in {"unknown_floor", "unreadable_journal"} for f in fences):
            return False
        if not await self._sqlite.probe_healthy():
            return False
        if self._overflow_latch_epoch != latch_epoch:
            return False
        if self._non_overflow_storage_unhealthy or self._journal_unreadable:
            return False
        for c_state in self._contracts.values():
            if any(
                not (st.journal_ok and st.sqlite_ok)
                for st in c_state.overflow_bucket_states.values()
            ):
                return False
        with self._journal_io_lock:
            if self._journal_unreadable or any(
                str(entry.get("kind") or "close_intent") == "unknown_floor"
                for entry in self._journal_entries.values()
            ):
                return False
        self._overflow_latched_unhealthy = False
        self._sync_storage_unhealthy_flags()
        return True

    def _has_journal_entries_for_contract_locked(
        self, contract_id: str, live_mode: bool
    ) -> bool:
        cid = contract_id.strip().upper()
        if self._journal_unreadable:
            return True
        for entry in self._journal_entries.values():
            if (
                str(entry.get("contract_id", "")).upper() == cid
                and bool(entry.get("live_mode")) is bool(live_mode)
            ):
                return True
        return False

    def _has_journal_entries_for_contract(self, contract_id: str, live_mode: bool) -> bool:
        with self._journal_io_lock:
            return self._has_journal_entries_for_contract_locked(contract_id, live_mode)

    def get_journal_fence_state(self, contract_id: str, live_mode: bool) -> tuple[int, bool]:
        """Return (journal_mutation_epoch, has_intent_or_unreadable) under _journal_io_lock."""
        with self._journal_io_lock:
            return (
                self._journal_mutation_epoch,
                self._has_journal_entries_for_contract_locked(contract_id, live_mode),
            )

    def _has_unknown_floor_in_journal_for_stream(self, key: StorageDatasetKey) -> bool:
        with self._journal_io_lock:
            if self._journal_unreadable:
                return True
            for entry in self._journal_entries.values():
                if (
                    str(entry.get("kind", "close_intent")) == "unknown_floor"
                    and str(entry.get("provider", "topstepx")) == key.provider
                    and bool(entry.get("live_mode")) is bool(key.live_mode)
                    and str(entry.get("contract_id", "")).upper() == key.contract_id
                    and str(entry.get("timeframe", "")) == key.timeframe
                ):
                    return True
            return False

    def _journal_entries_for_stream(self, key: StorageDatasetKey) -> list[dict[str, Any]]:
        with self._journal_io_lock:
            return [
                dict(entry)
                for entry in self._journal_entries.values()
                if str(entry.get("provider", "topstepx")) == key.provider
                and bool(entry.get("live_mode")) is bool(key.live_mode)
                and str(entry.get("contract_id", "")).upper() == key.contract_id
                and str(entry.get("timeframe", "")) == key.timeframe
            ]

    def _journal_read_from_disk_locked(self) -> tuple[dict[str, dict[str, Any]], bool]:
        if not self._journal_path.exists():
            return {}, False
        try:
            raw_text = self._journal_path.read_text(encoding="utf-8")
            payload = json.loads(raw_text)
        except (OSError, ValueError, TypeError):
            return {}, True
        if not isinstance(payload, dict) or not isinstance(payload.get("entries"), dict):
            return {}, True
        version = payload.get("version")
        if isinstance(version, bool) or not isinstance(version, int) or version not in (1, 2):
            return {}, True
        parsed: dict[str, dict[str, Any]] = {}
        seen_v2_seqs: set[int] = set()
        for eid, entry in payload["entries"].items():
            if not isinstance(eid, str) or not isinstance(entry, dict):
                return {}, True
            try:
                raw_cid = entry["contract_id"]
                raw_tf = entry["timeframe"]
                raw_live = entry["live_mode"]
                raw_start = entry["interval_start"]
                raw_end = entry["interval_end"]
                raw_created = entry.get("created_at_utc", 0)
                raw_provider = entry.get("provider", "topstepx")
                raw_root = entry.get("root_symbol")
                raw_global_gen = entry.get("global_gen", 0)
                raw_contract_gen = entry.get("contract_gen", 0)
                raw_kind = entry.get("kind")
                raw_seq = entry.get("entry_seq")
                if (
                    not isinstance(raw_cid, str)
                    or not isinstance(raw_tf, str)
                    or not isinstance(raw_live, bool)
                    or isinstance(raw_start, bool)
                    or isinstance(raw_end, bool)
                    or isinstance(raw_created, bool)
                    or isinstance(raw_global_gen, bool)
                    or isinstance(raw_contract_gen, bool)
                    or not isinstance(raw_provider, str)
                    or (raw_root is not None and not isinstance(raw_root, str))
                ):
                    return {}, True
                if version == 2:
                    if (
                        isinstance(raw_seq, bool)
                        or not isinstance(raw_seq, int)
                        or raw_seq < 1
                        or raw_seq in seen_v2_seqs
                        or raw_kind not in {"close_intent", "unknown_floor"}
                    ):
                        return {}, True
                    seen_v2_seqs.add(raw_seq)
                    eff_seq = int(raw_seq)
                    eff_kind = str(raw_kind)
                else:
                    if raw_seq is None:
                        eff_seq = 0
                    elif isinstance(raw_seq, bool) or not isinstance(raw_seq, int) or raw_seq < 0:
                        return {}, True
                    else:
                        eff_seq = int(raw_seq)
                    if raw_kind is None:
                        eff_kind = "close_intent"
                    elif raw_kind in {"close_intent", "unknown_floor"}:
                        eff_kind = str(raw_kind)
                    else:
                        return {}, True
                cid = raw_cid.strip().upper()
                tf = raw_tf.strip()
                s_ts = int(raw_start)
                e_ts = int(raw_end)
                created_utc = int(raw_created)
                global_gen = int(raw_global_gen)
                contract_gen = int(raw_contract_gen)
                provider = raw_provider.strip() or "topstepx"
                if (
                    not cid
                    or not tf
                    or s_ts < 0
                    or e_ts <= s_ts
                    or (eff_kind == "unknown_floor" and (s_ts != 0 or e_ts != 1))
                ):
                    return {}, True
            except (KeyError, TypeError, ValueError):
                return {}, True
            parsed[eid] = {
                "provider": provider,
                "contract_id": cid,
                "live_mode": raw_live,
                "timeframe": tf,
                "interval_start": s_ts,
                "interval_end": e_ts,
                "root_symbol": raw_root,
                "global_gen": global_gen,
                "contract_gen": contract_gen,
                "created_at_utc": created_utc,
                "kind": eff_kind,
                "entry_seq": eff_seq,
            }
        max_seq = max((int(item["entry_seq"]) for item in parsed.values()), default=0)
        self._journal_next_seq = max(self._journal_next_seq, max_seq + 1)
        return parsed, False

    def _journal_write_atomic_locked(self, entries: Mapping[str, dict[str, Any]]) -> None:
        self._journal_path.parent.mkdir(parents=True, exist_ok=True)
        normalized: dict[str, dict[str, Any]] = {}
        used_seqs: set[int] = set()
        next_seq = max(1, int(self._journal_next_seq))
        for k, v in sorted(entries.items()):
            item = dict(v)
            raw_seq = item.get("entry_seq")
            if (
                not isinstance(raw_seq, bool)
                and isinstance(raw_seq, int)
                and raw_seq >= 1
                and raw_seq not in used_seqs
            ):
                seq = int(raw_seq)
            else:
                while next_seq in used_seqs:
                    next_seq += 1
                seq = next_seq
                next_seq += 1
            used_seqs.add(seq)
            next_seq = max(next_seq, seq + 1)
            raw_kind = item.get("kind")
            eff_kind = (
                raw_kind if raw_kind in {"close_intent", "unknown_floor"} else "close_intent"
            )
            if eff_kind == "unknown_floor" and (
                int(item.get("interval_start", -1)) != 0
                or int(item.get("interval_end", -1)) != 1
            ):
                raise ValueError(
                    "unknown_floor journal entry requires [0, 1) bounds, got "
                    f"[{item.get('interval_start')}, {item.get('interval_end')})"
                )
            item["kind"] = eff_kind
            item["entry_seq"] = seq
            normalized[k] = item
        self._journal_next_seq = max(self._journal_next_seq, next_seq)
        payload = {"version": 2, "entries": normalized}
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._journal_path.parent,
                prefix=f".{self._journal_path.stem}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                json.dump(payload, tmp_file, sort_keys=True)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, self._journal_path)
            tmp_path = None
        finally:
            if tmp_path is not None and tmp_path.exists():
                with contextlib.suppress(OSError):
                    tmp_path.unlink()
        self._journal_entries = {k: dict(v) for k, v in normalized.items()}
        self._journal_unreadable = False
        self._journal_mutation_epoch += 1

    def _journal_delete_if_empty_or_write_locked(
        self, remaining: Mapping[str, dict[str, Any]]
    ) -> None:
        if not remaining:
            try:
                if self._journal_path.exists():
                    self._journal_path.unlink()
            except OSError:
                self._latch_non_overflow_storage_unhealthy()
                raise
            self._journal_entries = {}
            self._journal_unreadable = False
            self._journal_mutation_epoch += 1
            return
        try:
            self._journal_write_atomic_locked(remaining)
        except OSError:
            self._latch_non_overflow_storage_unhealthy()
            raise

    def _journal_merge_batch_entries_sync(
        self,
        batch_items: Sequence[tuple[StorageDatasetKey, int, int, str | None, int, int]],
        *,
        kind: str = "close_intent",
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> list[str]:
        valid_items = [
            (key, int(s), int(e), root_symbol, int(gg), int(cg))
            for key, s, e, root_symbol, gg, cg in batch_items
            if int(e) > int(s)
        ]
        if not valid_items:
            return []
        eff_kind = kind if kind in {"close_intent", "unknown_floor"} else "close_intent"
        with self._journal_io_lock:
            if commit_fence_guard is not None and not commit_fence_guard():
                raise PairedRepairAbortedError("Journal merge aborted by fence guard")
            if (
                self._journal_path.exists()
                and not self._journal_entries
                and not self._journal_unreadable
            ):
                disk_entries, disk_err = self._journal_read_from_disk_locked()
                if disk_err:
                    self._journal_unreadable = True
                    raise _Step0JournalFailedError("close_intent_journal.json is unreadable")
                self._journal_entries = disk_entries
            elif self._journal_unreadable:
                raise _Step0JournalFailedError("close_intent_journal.json is unreadable")
            merged = {k: dict(v) for k, v in self._journal_entries.items()}
            now_ts = self._clock()
            added_ids: list[str] = []
            journal_exists = self._journal_path.exists()
            disk_needed = not journal_exists
            in_memory_bumped = False
            for key, s_ts, e_ts, root_symbol, eff_global_gen, eff_contract_gen in valid_items:
                if eff_kind == "unknown_floor":
                    if s_ts != 0 or e_ts != 1:
                        raise ValueError(
                            f"unknown_floor journal interval must be [0, 1), got [{s_ts}, {e_ts})"
                        )
                    eid = (
                        f"unknown_floor|{key.provider}|{int(bool(key.live_mode))}"
                        f"|{key.contract_id}|{key.timeframe}"
                    )
                    existing = self._journal_entries.get(eid)
                    if (
                        journal_exists
                        and existing is not None
                        and str(existing.get("kind", "close_intent")) == "unknown_floor"
                        and int(existing.get("interval_start", -1)) == 0
                        and int(existing.get("interval_end", -1)) == 1
                    ):
                        entry_seq = max(1, int(self._journal_next_seq))
                        self._journal_next_seq = entry_seq + 1
                        existing["entry_seq"] = entry_seq
                        merged[eid] = dict(existing)
                        in_memory_bumped = True
                        added_ids.append(eid)
                        continue
                    eff_end = 1
                else:
                    eid = self._journal_entry_id(
                        key,
                        s_ts,
                        e_ts,
                        global_gen=eff_global_gen,
                        contract_gen=eff_contract_gen,
                    )
                    eff_end = e_ts
                disk_needed = True
                entry_seq = max(1, int(self._journal_next_seq))
                self._journal_next_seq = entry_seq + 1
                merged[eid] = {
                    "provider": key.provider,
                    "contract_id": key.contract_id,
                    "live_mode": bool(key.live_mode),
                    "timeframe": key.timeframe,
                    "interval_start": 0 if eff_kind == "unknown_floor" else s_ts,
                    "interval_end": eff_end,
                    "root_symbol": root_symbol,
                    "global_gen": eff_global_gen,
                    "contract_gen": eff_contract_gen,
                    "created_at_utc": now_ts,
                    "kind": eff_kind,
                    "entry_seq": entry_seq,
                }
                added_ids.append(eid)
            if not disk_needed:
                if in_memory_bumped:
                    self._journal_mutation_epoch += 1
                return added_ids
            try:
                self._journal_write_atomic_locked(merged)
            except OSError as exc:
                raise _Step0JournalFailedError(
                    f"Failed to write close_intent_journal.json: {exc}"
                ) from exc
            return added_ids

    async def _journal_merge_batch_entries(
        self,
        batch_items: Sequence[tuple[StorageDatasetKey, int, int, str | None, int, int]],
        *,
        kind: str = "close_intent",
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> list[str]:
        if not any(int(e) > int(s) for _, s, e, _, _, _ in batch_items):
            return []
        async with self._journal_lock:
            return self._journal_merge_batch_entries_sync(
                batch_items,
                kind=kind,
                commit_fence_guard=commit_fence_guard,
            )

    async def _journal_merge_entries(
        self,
        key: StorageDatasetKey,
        intervals: Sequence[tuple[int, int]],
        *,
        root_symbol: str | None = None,
        global_gen: int | None = None,
        contract_gen: int | None = None,
        kind: str = "close_intent",
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> list[str]:
        eff_global_gen = self._generation if global_gen is None else int(global_gen)
        eff_contract_gen = 0 if contract_gen is None else int(contract_gen)
        batch_items = [
            (key, int(s), int(e), root_symbol, eff_global_gen, eff_contract_gen)
            for s, e in intervals
            if int(e) > int(s)
        ]
        return await self._journal_merge_batch_entries(
            batch_items,
            kind=kind,
            commit_fence_guard=commit_fence_guard,
        )

    async def _journal_retire_entries(self, entry_ids: Collection[str]) -> None:
        ids = {str(eid) for eid in entry_ids if eid}
        if not ids:
            return
        async with self._journal_lock:
            with self._journal_io_lock:
                if self._journal_unreadable:
                    return
                if not self._journal_entries and self._journal_path.exists():
                    disk_entries, disk_err = self._journal_read_from_disk_locked()
                    if disk_err:
                        self._journal_unreadable = True
                        return
                    self._journal_entries = disk_entries
                remaining = {k: dict(v) for k, v in self._journal_entries.items() if k not in ids}
                if len(remaining) == len(self._journal_entries):
                    return
                self._journal_delete_if_empty_or_write_locked(remaining)

    def _snapshot_journal_entry_ids_for_stream(self, key: StorageDatasetKey) -> frozenset[str]:
        with self._journal_io_lock:
            return frozenset(
                eid
                for eid, entry in self._journal_entries.items()
                if str(entry.get("provider", "topstepx")) == key.provider
                and bool(entry.get("live_mode")) is bool(key.live_mode)
                and str(entry.get("contract_id", "")).upper() == key.contract_id
                and str(entry.get("timeframe", "")) == key.timeframe
            )

    def _snapshot_journal_entry_seqs_for_stream(self, key: StorageDatasetKey) -> dict[str, int]:
        with self._journal_io_lock:
            return {
                eid: int(entry.get("entry_seq", 0))
                for eid, entry in self._journal_entries.items()
                if str(entry.get("provider", "topstepx")) == key.provider
                and bool(entry.get("live_mode")) is bool(key.live_mode)
                and str(entry.get("contract_id", "")).upper() == key.contract_id
                and str(entry.get("timeframe", "")) == key.timeframe
            }

    async def _journal_retire_resolved_for_stream(
        self,
        key: StorageDatasetKey,
        resolved_spans: Sequence[tuple[int, int]],
        *,
        allowed_entry_ids: Collection[str] | None = None,
        expected_entry_seqs: Mapping[str, int] | None = None,
    ) -> int:
        merged_resolved = self._merge_spans(resolved_spans)
        if not merged_resolved:
            return 0
        allowed_set = set(allowed_entry_ids) if allowed_entry_ids is not None else None
        async with self._journal_lock:
            with self._journal_io_lock:
                if self._journal_unreadable:
                    return 0
                if not self._journal_entries and self._journal_path.exists():
                    disk_entries, disk_err = self._journal_read_from_disk_locked()
                    if disk_err:
                        self._journal_unreadable = True
                        return 0
                    self._journal_entries = disk_entries
                to_retire: list[str] = []
                for eid, entry in self._journal_entries.items():
                    if allowed_set is not None and eid not in allowed_set:
                        continue
                    if str(entry.get("kind") or "close_intent") == "unknown_floor":
                        continue
                    if (
                        str(entry.get("provider", "topstepx")) != key.provider
                        or bool(entry.get("live_mode")) is not bool(key.live_mode)
                        or str(entry.get("contract_id", "")).upper() != key.contract_id
                        or str(entry.get("timeframe", "")) != key.timeframe
                    ):
                        continue
                    if expected_entry_seqs is not None:
                        exp_seq = expected_entry_seqs.get(eid)
                        if exp_seq is None or int(entry.get("entry_seq", 0)) != int(exp_seq):
                            continue
                    es = int(entry["interval_start"])
                    ee = int(entry["interval_end"])
                    if any(rs <= es and re >= ee for rs, re in merged_resolved):
                        to_retire.append(eid)
                if not to_retire:
                    return 0
                remaining = {
                    k: dict(v) for k, v in self._journal_entries.items() if k not in set(to_retire)
                }
                self._journal_delete_if_empty_or_write_locked(remaining)
                return len(to_retire)

    def _retire_finite_journal_with_receipts_sync(
        self,
        *,
        key: StorageDatasetKey,
        entry_ids_to_seqs: Mapping[str, int],
        required_spans: Sequence[tuple[int, int]],
        receipts: Sequence[TargetRepairReceipt],
        base_guard: Callable[[], bool] | None = None,
    ) -> bool:
        """Step 1 retirement boundary (L1 -> L2 -> L3 -> L4, zero await)."""
        if not _receipt_union_covers_spans(key, receipts, required_spans):
            return False
        req_pairs = {(str(eid), int(seq)) for eid, seq in entry_ids_to_seqs.items()}
        if not req_pairs:
            return False
        for r in receipts:
            if not req_pairs.issubset(set(r.applicable_journal_seqs)):
                return False
        coord = self._coordinator
        if coord is None:
            return False
        norm_req = _coalesce_spans([(int(s), int(e)) for s, e in required_spans if int(s) < int(e)])
        if not norm_req:
            return False
        stamp_reqs = [(r.key, r.cutoff_ts) for r in receipts]
        exp_stamp = tuple(r.target_scoped_stamp[0] for r in receipts)
        with coord.get_quality_thread_lock(key):  # L1
            with self._sqlite._lock:  # L2
                conn = self._sqlite._ensure_conn_locked()
                hard_rows = conn.execute(
                    """
                    SELECT start_ts, end_ts FROM coverage_intervals
                    WHERE provider = ? AND live_mode = ?
                      AND contract_id = ? AND timeframe = ?
                      AND status IN ('CORRUPTED', 'TRUNCATED') AND start_ts < end_ts
                    """,
                    self._sqlite._key_params(key),
                ).fetchall()
                # P1-002: Only block on CORRUPTED/TRUNCATED overlapping norm_req so disjoint
                # older defects cannot starve newer viable direct intents.
                if any(
                    int(row["start_ts"]) < req_e and int(row["end_ts"]) > req_s
                    for row in hard_rows
                    for req_s, req_e in norm_req
                ):
                    return False
                verified = self._sqlite._get_verified_complete_spans_locked(conn, key)
                if _subtract_spans_fast(norm_req, verified):
                    return False
                union_s = norm_req[0][0]
                union_e = norm_req[-1][1]
                max_rc_seq = max(r.coverage_snapshot[0] for r in receipts)
                max_rc_upd = max(r.coverage_snapshot[1] for r in receipts)
                cur_seq, cur_upd = self._sqlite._capture_coverage_snapshot_locked(
                    conn, key, union_s, union_e
                )
                if cur_seq != max_rc_seq or cur_upd != max_rc_upd:
                    return False
                with coord.hold_scoped_stamp_lock(stamp_reqs, exp_stamp) as stamp_ok:  # L3
                    if not stamp_ok:
                        return False
                    with self._journal_io_lock:  # L4
                        if self._journal_unreadable or (
                            base_guard is not None and not base_guard()
                        ):
                            return False
                        for eid, exp_seq in req_pairs:
                            cur = self._journal_entries.get(eid)
                            if cur is None or int(cur.get("entry_seq", 0)) != exp_seq:
                                return False
                        # Reject unsnapshotted overlapping direct journal entries on key
                        ret_ids = {eid for eid, _ in req_pairs}
                        for eid, entry in self._journal_entries.items():
                            if eid in ret_ids:
                                continue
                            if (
                                str(entry.get("provider", "topstepx")) == key.provider
                                and bool(entry.get("live_mode")) is bool(key.live_mode)
                                and str(entry.get("contract_id", "")).upper() == key.contract_id
                                and str(entry.get("timeframe", "")) == key.timeframe
                            ):
                                kind = str(entry.get("kind") or "close_intent")
                                if kind == "unknown_floor":
                                    continue
                                if (
                                    int(entry["interval_start"]) < union_e
                                    and int(entry["interval_end"]) > union_s
                                ):
                                    return False
                        remaining = {
                            k: dict(v)
                            for k, v in self._journal_entries.items()
                            if k not in ret_ids
                        }
                        self._journal_delete_if_empty_or_write_locked(remaining)
                        return True

    def _make_finite_fence_commit_guard_cm(
        self,
        *,
        key: StorageDatasetKey,
        receipts: Sequence[TargetRepairReceipt],
        allowed_fence_ids: Collection[int],
        expected_subtracted_spans: Sequence[tuple[int, int]] | None = None,
        root_symbol: str | None = None,
        ignore_closed_session_breaks: bool = False,
        base_guard: Callable[[], bool] | None = None,
    ) -> Callable[
        [int | None, tuple[tuple[int, int], ...]], contextlib.AbstractContextManager[bool]
    ]:
        """Step 2 retirement guard (L3 -> L4) bound to exact SQLite valid_spans (R7-G1)."""
        coord = self._coordinator
        stamp_reqs = [(r.key, r.cutoff_ts) for r in receipts]
        exp_stamp = tuple(r.target_scoped_stamp[0] for r in receipts)
        allowed_set = {int(fid) for fid in allowed_fence_ids}
        norm_expected = (
            _coalesce_spans(
                [(int(s), int(e)) for s, e in expected_subtracted_spans if int(s) < int(e)]
            )
            if expected_subtracted_spans is not None
            else None
        )

        @contextlib.contextmanager
        def _cm(
            self_min_s: int | None,
            actual_valid_spans: tuple[tuple[int, int], ...],
        ) -> Iterator[bool]:
            norm_actual = _coalesce_spans(
                [(int(s), int(e)) for s, e in actual_valid_spans if int(s) < int(e)]
            )
            if norm_expected is not None and norm_actual != norm_expected:
                yield False
                return
            # R7-G1: Receipt union MUST cover 100% of every open CME subrange subtracted in SQLite.
            required_for_receipts = (
                _subtract_closed_session_breaks(norm_actual, root_symbol=root_symbol)
                if ignore_closed_session_breaks
                else norm_actual
            )
            if not _receipt_union_covers_spans(key, receipts, required_for_receipts):
                yield False
                return
            if not allowed_set:
                yield False
                return
            for r in receipts:
                if not allowed_set.issubset(set(r.applicable_fence_ids)):
                    yield False
                    return
            if coord is None:
                yield False
                return
            union_s = norm_actual[0][0]
            union_e = norm_actual[-1][1]
            with coord.hold_scoped_stamp_lock(
                stamp_reqs,
                exp_stamp,
                exclude_self_in_flight={key: self_min_s},
            ) as stamp_ok:  # L3
                if not stamp_ok:
                    yield False
                    return
                with self._journal_io_lock:  # L4
                    if self._journal_unreadable or (base_guard is not None and not base_guard()):
                        yield False
                        return
                    for entry in self._journal_entries.values():
                        if (
                            str(entry.get("provider", "topstepx")) == key.provider
                            and bool(entry.get("live_mode")) is bool(key.live_mode)
                            and str(entry.get("contract_id", "")).upper() == key.contract_id
                            and str(entry.get("timeframe", "")) == key.timeframe
                        ):
                            kind = str(entry.get("kind") or "close_intent")
                            # P1-001/P2-001: unknown_floor stays active until Step G proves
                            # the full closed horizon; it must not block finite fence retirement.
                            if kind == "unknown_floor":
                                continue
                            if (
                                int(entry["interval_start"]) < union_e
                                and int(entry["interval_end"]) > union_s
                            ):
                                yield False
                                return
                    yield True

        return _cm

    @staticmethod
    def _current_open_bucket_span(
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
    ) -> tuple[int, int] | None:
        eff_root = infer_root_symbol(key.contract_id)
        cur_open, cur_end = bucket_bounds(now_utc, key.timeframe, root_symbol=eff_root)
        if cur_end <= now_utc or cur_open < closed_end_ts or cur_open > now_utc:
            return None
        return (cur_open, cur_end)

    def _snapshot_unclosed_journal_seqs_for_stream(
        self,
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
    ) -> dict[str, int]:
        open_span = self._current_open_bucket_span(
            key, closed_end_ts=closed_end_ts, now_utc=now_utc
        )
        if open_span is None:
            return {}
        open_s, open_e = open_span
        with self._journal_io_lock:
            return {
                eid: int(entry.get("entry_seq", 0))
                for eid, entry in self._journal_entries.items()
                if str(entry.get("kind") or "close_intent") != "unknown_floor"
                and str(entry.get("provider", "topstepx")) == key.provider
                and bool(entry.get("live_mode")) is bool(key.live_mode)
                and str(entry.get("contract_id", "")).upper() == key.contract_id
                and str(entry.get("timeframe", "")) == key.timeframe
                and int(entry["interval_end"]) > int(entry["interval_start"])
                and open_s <= int(entry["interval_start"]) <= now_utc
                and now_utc < int(entry["interval_end"]) <= open_e
            }

    def _snapshot_unknown_floor_journal_seqs_for_stream(
        self,
        key: StorageDatasetKey,
    ) -> dict[str, int]:
        with self._journal_io_lock:
            return {
                eid: int(entry.get("entry_seq", 0))
                for eid, entry in self._journal_entries.items()
                if str(entry.get("kind") or "close_intent") == "unknown_floor"
                and str(entry.get("provider", "topstepx")) == key.provider
                and bool(entry.get("live_mode")) is bool(key.live_mode)
                and str(entry.get("contract_id", "")).upper() == key.contract_id
                and str(entry.get("timeframe", "")) == key.timeframe
            }

    def _build_open_bucket_snapshot(
        self,
        key: StorageDatasetKey,
        *,
        journal_seqs: Mapping[str, int],
        cov_rows: Sequence[CoverageInterval],
        pending_fences: Sequence[Any],
        closed_end_ts: int,
        now_utc: int,
    ) -> _OpenBucketSnapshot:
        open_span = self._current_open_bucket_span(
            key, closed_end_ts=closed_end_ts, now_utc=now_utc
        )
        corrupted_targets: dict[tuple[int, int], tuple[int, int]] = {}
        startup_fence_ids: frozenset[int] = frozenset()
        unclosed_fences: list[tuple[int, int]] = []
        if open_span is not None:
            open_s, open_e = open_span
            for r in cov_rows:
                if (
                    r.status == "CORRUPTED"
                    and r.start_ts < r.end_ts
                    and open_s <= r.start_ts <= now_utc
                    and now_utc < r.end_ts <= open_e
                ):
                    tspan = (r.start_ts, r.end_ts)
                    prev_id, prev_seq = corrupted_targets.get(tspan, (0, 0))
                    corrupted_targets[tspan] = (
                        max(prev_id, int(getattr(r, "id", 0))),
                        max(prev_seq, int(getattr(r, "fence_seq", 0))),
                    )
            startup_fence_ids = frozenset(
                int(getattr(f, "id", 0))
                for f in pending_fences
                if int(getattr(f, "id", 0)) > 0
                and f.reason != "unknown_floor"
                and f.end_ts > f.start_ts
                and open_s <= f.start_ts <= now_utc
                and now_utc < f.end_ts <= open_e
            )
            unclosed_fences = [
                (f.start_ts, f.end_ts)
                for f in pending_fences
                if f.reason != "unknown_floor"
                and f.end_ts > f.start_ts
                and open_s <= f.start_ts <= now_utc
                and now_utc < f.end_ts <= open_e
            ]
        with self._journal_io_lock:
            unclosed_journal = [
                (int(entry["interval_start"]), int(entry["interval_end"]))
                for eid, entry in self._journal_entries.items()
                if eid in journal_seqs
            ]
        target_spans = tuple(
            _coalesce_spans([*corrupted_targets.keys(), *unclosed_fences, *unclosed_journal])
        )
        return _OpenBucketSnapshot(
            target_spans=target_spans,
            corrupted_targets=corrupted_targets,
            journal_seqs=dict(journal_seqs),
            startup_fence_ids=startup_fence_ids,
            closed_end_ts=closed_end_ts,
            now_utc=now_utc,
        )

    async def _retire_open_bucket_versioned(
        self,
        key: StorageDatasetKey,
        *,
        snapshot: _OpenBucketSnapshot,
        c_state: ContractFeedRuntime,
        expected_gen: int,
        expected_contract_gen: int | None,
        cov_rows: Sequence[CoverageInterval],
        pending_fences: Sequence[Any],
        closed_end_ts: int,
        now_utc: int,
    ) -> list[tuple[int, int]]:
        """Retire unclosed open-bucket barriers in strict journal -> CORRUPTED -> fence order."""
        open_span = self._current_open_bucket_span(
            key, closed_end_ts=closed_end_ts, now_utc=now_utc
        )
        if open_span is None:
            return []
        open_s, open_e = open_span
        unclosed_corrupted, all_unclosed = self._collect_unclosed_future_spans(
            key,
            cov_rows=cov_rows,
            pending_fences=pending_fences,
            closed_end_ts=closed_end_ts,
            now_utc=now_utc,
        )
        targets = _coalesce_spans([*snapshot.target_spans, *all_unclosed])
        if (
            not targets
            and not snapshot.journal_seqs
            and not snapshot.corrupted_targets
            and not snapshot.startup_fence_ids
        ):
            return []
        for tspan in unclosed_corrupted:
            if tspan not in snapshot.corrupted_targets:
                return []
        cur_fence_ids = {
            int(getattr(f, "id", 0))
            for f in pending_fences
            if f.reason != "unknown_floor"
            and f.end_ts > f.start_ts
            and open_s <= f.start_ts <= now_utc
            and now_utc < f.end_ts <= open_e
        }
        if not cur_fence_ids.issubset(snapshot.startup_fence_ids):
            return []

        base_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )

        # Step 1: Verify journal snapshot & no new overlapping intents, then retire journal first.
        async with self._journal_lock:
            with self._journal_io_lock:
                if not base_guard():
                    raise _StaleGenerationAbort
                if self._journal_unreadable:
                    return []
                if not self._journal_entries and self._journal_path.exists():
                    disk_entries, disk_err = self._journal_read_from_disk_locked()
                    if disk_err:
                        self._journal_unreadable = True
                        return []
                    self._journal_entries = disk_entries
                for eid, exp_seq in snapshot.journal_seqs.items():
                    cur_entry = self._journal_entries.get(eid)
                    if cur_entry is None:
                        return []
                    if int(cur_entry.get("entry_seq", 0)) != exp_seq:
                        return []
                for eid, entry in self._journal_entries.items():
                    if eid in snapshot.journal_seqs:
                        continue
                    if str(entry.get("kind") or "close_intent") == "unknown_floor":
                        continue
                    if (
                        str(entry.get("provider", "topstepx")) != key.provider
                        or bool(entry.get("live_mode")) is not bool(key.live_mode)
                        or str(entry.get("contract_id", "")).upper() != key.contract_id
                        or str(entry.get("timeframe", "")) != key.timeframe
                    ):
                        continue
                    es = int(entry["interval_start"])
                    ee = int(entry["interval_end"])
                    if any(self._spans_overlap((es, ee), t) for t in targets) or (
                        ee > es and open_s <= es <= now_utc and now_utc < ee <= open_e
                    ):
                        return []
                if snapshot.journal_seqs:
                    remaining = {
                        k: dict(v)
                        for k, v in self._journal_entries.items()
                        if k not in snapshot.journal_seqs
                    }
                    self._journal_delete_if_empty_or_write_locked(remaining)

        def _post_step1_guard() -> bool:
            if not base_guard():
                return False
            with self._journal_io_lock:
                if self._journal_unreadable:
                    return False
                for entry in self._journal_entries.values():
                    if str(entry.get("kind") or "close_intent") == "unknown_floor":
                        continue
                    if (
                        str(entry.get("provider", "topstepx")) != key.provider
                        or bool(entry.get("live_mode")) is not bool(key.live_mode)
                        or str(entry.get("contract_id", "")).upper() != key.contract_id
                        or str(entry.get("timeframe", "")) != key.timeframe
                    ):
                        continue
                    es = int(entry["interval_start"])
                    ee = int(entry["interval_end"])
                    if any(self._spans_overlap((es, ee), t) for t in targets) or (
                        ee > es and open_s <= es <= now_utc and now_utc < ee <= open_e
                    ):
                        return False
            return True

        # Step 2: Retire exact SQLite CORRUPTED open-bucket rows under version & fence checks.
        step2_retired: list[tuple[int, int]] = []
        for t_s, t_e in unclosed_corrupted:
            exp_id, exp_seq = snapshot.corrupted_targets[(t_s, t_e)]
            try:
                retired = await self._await_shielded(
                    self._sqlite.clear_unclosed_corrupted_coverage(
                        key,
                        closed_end_ts=closed_end_ts,
                        now_utc=now_utc,
                        target_start_ts=t_s,
                        target_end_ts=t_e,
                        expected_max_id=exp_id,
                        expected_max_fence_seq=exp_seq,
                        commit_fence_guard=_post_step1_guard,
                    )
                )
            except PairedRepairAbortedError as exc:
                if not base_guard():
                    raise _StaleGenerationAbort from exc
                return []
            step2_retired.extend(retired)

        unretired_corrupted = _subtract_spans(unclosed_corrupted, step2_retired)
        if unretired_corrupted:
            return step2_retired

        # Step 3: Retire snapshotted SQLite startup_pending_fences LAST under CORRUPTED guard.
        blocking_fence_spans: list[tuple[int, int]] = []
        if snapshot.startup_fence_ids and targets:
            try:
                removed_fences = await self._await_shielded(
                    self._sqlite.remove_startup_pending_fence_intervals(
                        key,
                        targets,
                        clear_unknown_floor=False,
                        allowed_fence_ids=snapshot.startup_fence_ids,
                        forbid_corrupted_overlap=True,
                        commit_fence_guard=_post_step1_guard,
                    )
                )
            except PairedRepairAbortedError as exc:
                if not base_guard():
                    raise _StaleGenerationAbort from exc
                return step2_retired
            if removed_fences < len(cur_fence_ids):
                remaining_fences = await self._sqlite.get_startup_pending_fences(key=key)
                blocking_fence_spans = [
                    (f.start_ts, f.end_ts)
                    for f in remaining_fences
                    if f.reason != "unknown_floor"
                    and f.end_ts > f.start_ts
                    and open_s <= f.start_ts <= now_utc
                    and now_utc < f.end_ts <= open_e
                ]

        retired_targets = _subtract_spans(targets, blocking_fence_spans)
        return _coalesce_spans([*step2_retired, *retired_targets])

    async def _retire_unknown_floor_proof_based(
        self,
        key: StorageDatasetKey,
        *,
        snapshot: _UnknownFloorSnapshot,
        c_state: ContractFeedRuntime,
        expected_gen: int,
        expected_contract_gen: int | None,
        require_unknown_floor_horizon_proof: tuple[int, int, int, Sequence[tuple[int, int]]]
        | None = None,
        forbid_finite_journal_entries: bool = False,
    ) -> bool:
        """Proof-based unknown_floor clearing: retire journal first, then exact SQLite fence IDs."""
        if not snapshot.journal_seqs and not snapshot.sqlite_fence_ids:
            return False
        if any(
            not (st.journal_ok and st.sqlite_ok)
            for st in c_state.overflow_bucket_states.values()
        ):
            return False
        base_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )

        def _floor_base_guard() -> bool:
            if not base_guard():
                return False
            if any(
                not (st.journal_ok and st.sqlite_ok)
                for st in c_state.overflow_bucket_states.values()
            ):
                return False
            return True

        # Step 1: Verify SQLite horizon/defect proof (when applicable) and snapshot journal
        # entry_seq atomically under L1 -> L2 -> L4 BEFORE deleting snapshot.journal_seqs
        # (prevents P2-UF-001 journal-only unknown_floor bypass).
        if snapshot.journal_seqs:
            coord = self._coordinator

            def _step1_uf_sync() -> bool:
                q_lock = (
                    coord.get_quality_thread_lock(key)
                    if coord is not None
                    else contextlib.nullcontext()
                )
                with q_lock, self._sqlite._lock:  # L1 -> L2
                    if require_unknown_floor_horizon_proof is not None:
                        conn = self._sqlite._ensure_conn_locked()
                        k_params = self._sqlite._key_params(key)
                        bad_pf = conn.execute(
                            """
                            SELECT 1 FROM startup_pending_fences
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND reason != 'unknown_floor'
                            LIMIT 1
                            """,
                            k_params,
                        ).fetchone()
                        if bad_pf is not None:
                            return False
                        any_def = conn.execute(
                            """
                            SELECT 1 FROM coverage_intervals
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND status IN ('CORRUPTED', 'TRUNCATED')
                              AND start_ts < end_ts
                            LIMIT 1
                            """,
                            k_params,
                        ).fetchone()
                        if any_def is not None:
                            return False
                        (
                            hf_s,
                            hf_e,
                            hf_recent_cutoff,
                            hf_closed_sessions,
                        ) = require_unknown_floor_horizon_proof
                        cov_ok_rows = conn.execute(
                            """
                            SELECT start_ts, end_ts, status, truncated
                            FROM coverage_intervals
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND status IN ('COMPLETE', 'PROVIDER_GAP')
                              AND start_ts < end_ts
                            """,
                            k_params,
                        ).fetchall()
                        adm_spans = [
                            (int(cr["start_ts"]), int(cr["end_ts"]))
                            for cr in cov_ok_rows
                            if (str(cr["status"]) == "COMPLETE" and not bool(cr["truncated"]))
                            or (
                                str(cr["status"]) == "PROVIDER_GAP"
                                and not bool(cr["truncated"])
                                and int(cr["end_ts"]) <= int(hf_recent_cutoff)
                            )
                        ]
                        adm_spans.extend(
                            (int(cs), int(ce))
                            for cs, ce in hf_closed_sessions
                            if int(cs) < int(ce)
                        )
                        if int(hf_s) < int(hf_e) and _subtract_spans_fast(
                            [(int(hf_s), int(hf_e))], _coalesce_spans(adm_spans)
                        ):
                            return False
                    with self._journal_io_lock:  # L4
                        if not _floor_base_guard():
                            raise _StaleGenerationAbort
                        if self._journal_unreadable:
                            return False
                        for eid, entry in self._journal_entries.items():
                            if (
                                str(entry.get("provider", "topstepx")) == key.provider
                                and bool(entry.get("live_mode")) is bool(key.live_mode)
                                and str(entry.get("contract_id", "")).upper() == key.contract_id
                                and str(entry.get("timeframe", "")) == key.timeframe
                            ):
                                entry_kind = str(entry.get("kind") or "close_intent")
                                if entry_kind == "unknown_floor":
                                    if eid not in snapshot.journal_seqs:
                                        return False
                                    if (
                                        int(entry.get("entry_seq", 0))
                                        != snapshot.journal_seqs[eid]
                                    ):
                                        return False
                                elif forbid_finite_journal_entries:
                                    return False
                        for eid, exp_seq in snapshot.journal_seqs.items():
                            cur_entry = self._journal_entries.get(eid)
                            if (
                                cur_entry is None
                                or int(cur_entry.get("entry_seq", 0)) != exp_seq
                            ):
                                return False
                        remaining = {
                            k: dict(v)
                            for k, v in self._journal_entries.items()
                            if k not in snapshot.journal_seqs
                        }
                        self._journal_delete_if_empty_or_write_locked(remaining)
                        return True

            async with self._journal_lock:
                step1_ok = await run_in_arbiter(
                    _step1_uf_sync,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
            if not step1_ok:
                return False
        else:
            async with self._journal_lock:
                with self._journal_io_lock:
                    if not _floor_base_guard():
                        raise _StaleGenerationAbort
                    if self._journal_unreadable:
                        return False
                    for entry in self._journal_entries.values():
                        if (
                            str(entry.get("provider", "topstepx")) == key.provider
                            and bool(entry.get("live_mode")) is bool(key.live_mode)
                            and str(entry.get("contract_id", "")).upper() == key.contract_id
                            and str(entry.get("timeframe", "")) == key.timeframe
                        ):
                            entry_kind = str(entry.get("kind") or "close_intent")
                            if entry_kind == "unknown_floor":
                                return False
                            if forbid_finite_journal_entries:
                                return False

        # DR-004 / W9: Hold _journal_io_lock (L4) continuously through SQLite conn.commit().
        @contextlib.contextmanager
        def _floor_commit_guard_cm(
            _self_min_s: int | None,
            _actual_valid_spans: tuple[tuple[int, int], ...],
        ) -> Iterator[bool]:
            if not _floor_base_guard():
                yield False
                return
            with self._journal_io_lock:
                if self._journal_unreadable:
                    yield False
                    return
                for entry in self._journal_entries.values():
                    if (
                        str(entry.get("provider", "topstepx")) == key.provider
                        and bool(entry.get("live_mode")) is bool(key.live_mode)
                        and str(entry.get("contract_id", "")).upper() == key.contract_id
                        and str(entry.get("timeframe", "")) == key.timeframe
                    ):
                        entry_kind = str(entry.get("kind") or "close_intent")
                        if entry_kind == "unknown_floor" or forbid_finite_journal_entries:
                            yield False
                            return
                yield True

        # Step 2: Delete SQLite unknown_floor fences by exact snapshotted IDs & bounds.
        if snapshot.sqlite_fence_ids:
            try:
                await self._await_shielded(
                    self._sqlite.remove_startup_pending_fence_intervals(
                        key,
                        (),
                        clear_unknown_floor=True,
                        allowed_unknown_floor_ids=snapshot.sqlite_fence_ids,
                        allowed_unknown_floor_bounds=(
                            snapshot.sqlite_fence_bounds or None
                        ),
                        require_unknown_floor_horizon_proof=require_unknown_floor_horizon_proof,
                        forbid_corrupted_overlap=True,
                        commit_guard_cm=_floor_commit_guard_cm,
                    )
                )
            except PairedRepairAbortedError as exc:
                if not base_guard():
                    raise _StaleGenerationAbort from exc
                return False
        await self._clear_overflow_latched_health_if_clean()
        return True

    def _collect_unclosed_future_spans(
        self,
        key: StorageDatasetKey,
        *,
        cov_rows: Sequence[CoverageInterval],
        pending_fences: Sequence[Any],
        closed_end_ts: int,
        now_utc: int,
    ) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
        """Return (unclosed_corrupted_spans, all_unclosed_spans) for the current open bucket."""
        open_span = self._current_open_bucket_span(
            key, closed_end_ts=closed_end_ts, now_utc=now_utc
        )
        if open_span is None:
            return [], []
        open_s, open_e = open_span
        unclosed_corrupted = [
            (r.start_ts, r.end_ts)
            for r in cov_rows
            if r.status == "CORRUPTED"
            and r.start_ts < r.end_ts
            and open_s <= r.start_ts <= now_utc
            and now_utc < r.end_ts <= open_e
        ]
        unclosed_fences = [
            (f.start_ts, f.end_ts)
            for f in pending_fences
            if f.reason != "unknown_floor"
            and f.end_ts > f.start_ts
            and open_s <= f.start_ts <= now_utc
            and now_utc < f.end_ts <= open_e
        ]
        unclosed_journal = [
            (int(entry["interval_start"]), int(entry["interval_end"]))
            for entry in self._journal_entries_for_stream(key)
            if str(entry.get("kind") or "close_intent") != "unknown_floor"
            and int(entry["interval_end"]) > int(entry["interval_start"])
            and open_s <= int(entry["interval_start"]) <= now_utc
            and now_utc < int(entry["interval_end"]) <= open_e
        ]
        all_unclosed = _coalesce_spans([*unclosed_corrupted, *unclosed_fences, *unclosed_journal])
        return unclosed_corrupted, all_unclosed

    @staticmethod
    def _prune_open_bucket_gaps(
        c_state: ContractFeedRuntime,
        tf: str,
        *,
        closed_end_ts: int,
        now_utc: int,
    ) -> None:
        """Clear open-bucket gap/affected markers once the stream is cleanly reseeded."""
        buckets = c_state.unhealed_gap_buckets.get(tf)
        if buckets:
            kept = {
                b
                for b in buckets
                if not (
                    b >= closed_end_ts
                    and bucket_bounds(b, tf, root_symbol=c_state.root_symbol)[1] > now_utc
                )
            }
            if kept:
                c_state.unhealed_gap_buckets[tf] = kept
                c_state.unhealed_gap_starts[tf] = min(kept)
            else:
                c_state.unhealed_gap_buckets.pop(tf, None)
                c_state.unhealed_gap_starts.pop(tf, None)
        elif (
            (start_ts := c_state.unhealed_gap_starts.get(tf)) is not None
            and start_ts >= closed_end_ts
            and bucket_bounds(start_ts, tf, root_symbol=c_state.root_symbol)[1] > now_utc
        ):
            c_state.unhealed_gap_starts.pop(tf, None)

        affected = c_state.affected_intervals.get(tf)
        if affected:
            kept_affected = {
                (a_s, a_e)
                for a_s, a_e in affected
                if not (a_s >= closed_end_ts and a_e > now_utc)
            }
            if kept_affected:
                c_state.affected_intervals[tf] = kept_affected
            else:
                c_state.affected_intervals.pop(tf, None)

    async def _refresh_dirty_startup_active(self) -> bool:
        self._dirty_refresh_seq += 1
        refresh_seq = self._dirty_refresh_seq
        fences = await self._sqlite.get_startup_pending_fences()
        if refresh_seq != self._dirty_refresh_seq:
            return self._dirty_startup_active
        tracked_pairs: set[tuple[str, bool]] = {
            (c.contract_id.strip().upper(), bool(c.live_mode))
            for c in self._contracts.values()
        }
        with self._journal_io_lock:
            journal_unreadable = self._journal_unreadable
            has_tracked_journal = any(
                (
                    str(entry.get("contract_id", "")).strip().upper(),
                    bool(entry.get("live_mode")),
                )
                in tracked_pairs
                for entry in self._journal_entries.values()
            )
        if journal_unreadable or has_tracked_journal:
            self._dirty_startup_active = True
            return True
        if not tracked_pairs:
            self._dirty_startup_active = False
            return False
        self._dirty_startup_active = any(
            (f.contract_id.strip().upper(), bool(f.live_mode)) in tracked_pairs
            for f in fences
        )
        return self._dirty_startup_active

    async def _clear_unclosed_corrupted_fenced(
        self,
        key: StorageDatasetKey,
        *,
        cov_rows: Sequence[CoverageInterval],
        closed_end_ts: int,
        now_utc: int,
        expected_gen: int,
        c_state: ContractFeedRuntime,
        expected_contract_gen: int | None,
    ) -> list[tuple[int, int]]:
        """Clear unclosed CORRUPTED rows inside a generation-fenced SQLite tx."""
        fence_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        try:
            await self._await_shielded(
                self._sqlite.clear_unclosed_corrupted_coverage(
                    key,
                    closed_end_ts=closed_end_ts,
                    now_utc=now_utc,
                    commit_fence_guard=fence_guard,
                )
            )
        except PairedRepairAbortedError as exc:
            raise _StaleGenerationAbort from exc
        self._ensure_generation(
            expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        return [
            (r.start_ts, r.end_ts)
            for r in cov_rows
            if r.status in ("CORRUPTED", "TRUNCATED")
            and not (
                r.status == "CORRUPTED"
                and r.start_ts < r.end_ts
                and r.start_ts >= closed_end_ts
                and r.end_ts > now_utc
            )
        ]

    def _ensure_contract_recovery_queue(
        self,
        c_state: ContractFeedRuntime,
    ) -> asyncio.Queue[SignalRTickEvent]:
        if c_state.recovery_queue is None:
            c_state.recovery_queue = asyncio.Queue(
                maxsize=self._settings.signalr_recovery_queue_maxsize
            )
        return c_state.recovery_queue

    def _register_active_writer(
        self,
        c_state: ContractFeedRuntime,
        gen_pair: tuple[int, int],
        writer_id: str,
    ) -> None:
        writers = c_state.active_writers.setdefault(gen_pair, set())
        writers.add(writer_id)

    def _unregister_active_writer(
        self,
        c_state: ContractFeedRuntime,
        gen_pair: tuple[int, int],
        writer_id: str,
    ) -> None:
        writers = c_state.active_writers.get(gen_pair)
        if writers is not None:
            writers.discard(writer_id)
            if not writers:
                c_state.active_writers.pop(gen_pair, None)
        if c_state.writers_changed_event is not None:
            c_state.writers_changed_event.set()

    @staticmethod
    def _has_prior_writers(
        c_state: ContractFeedRuntime,
        target_gen_pair: tuple[int, int],
    ) -> bool:
        for gen_pair, writers in c_state.active_writers.items():
            if writers and gen_pair < target_gen_pair:
                return True
        return False

    def _record_interval_affected(
        self,
        c_state: ContractFeedRuntime,
        tf: str,
        start_ts: int,
        end_ts: int,
    ) -> None:
        if end_ts <= start_ts:
            return
        c_state.affected_intervals.setdefault(tf, set()).add((int(start_ts), int(end_ts)))

    def _record_pending_closes_to_affected(
        self,
        c_state: ContractFeedRuntime,
        items: Sequence[_LivePersistItem | AggregatedBarEvent],
    ) -> None:
        for item in items:
            bar_evt = item if isinstance(item, AggregatedBarEvent) else item.bar_evt
            if not bar_evt.bar.is_closed:
                continue
            if bar_evt.contract_id != c_state.contract_id or bar_evt.live_mode != c_state.live_mode:
                continue
            _, bar_end = bucket_bounds(
                bar_evt.bar.time, bar_evt.timeframe, root_symbol=c_state.root_symbol
            )
            self._record_interval_affected(c_state, bar_evt.timeframe, bar_evt.bar.time, bar_end)
            self._record_gap_bucket(c_state, bar_evt.timeframe, bar_evt.bar.time)

    async def _drain_contract_writers_before_takeover(
        self,
        c_state: ContractFeedRuntime,
        target_gen_pair: tuple[int, int],
        *,
        timeout_sec: float | None = None,
    ) -> bool:
        eff_timeout = (
            self._persist_drain_timeout_sec if timeout_sec is None else max(0.0, float(timeout_sec))
        )
        if not self._has_prior_writers(c_state, target_gen_pair):
            c_state.write_owner_mode = "RECOVERY_OWNED"
            c_state.active_owner_gen = target_gen_pair
            return True
        c_state.write_owner_mode = "DRAINING_OLD"
        if c_state.writers_changed_event is None:
            c_state.writers_changed_event = asyncio.Event()
        deadline = self._mono_clock() + eff_timeout
        while self._has_prior_writers(c_state, target_gen_pair):
            remaining = deadline - self._mono_clock()
            if remaining <= 0:
                c_state.write_owner_mode = "DRAINING_OLD"
                return False
            c_state.writers_changed_event.clear()
            if not self._has_prior_writers(c_state, target_gen_pair):
                break
            try:
                await asyncio.wait_for(
                    c_state.writers_changed_event.wait(),
                    timeout=remaining,
                )
            except TimeoutError:
                if self._has_prior_writers(c_state, target_gen_pair):
                    c_state.write_owner_mode = "DRAINING_OLD"
                    return False
        c_state.write_owner_mode = "RECOVERY_OWNED"
        c_state.active_owner_gen = target_gen_pair
        return True

    def _marker_is_clean(self) -> tuple[bool, bool]:
        if not self._clean_marker_path.exists():
            return False, False
        try:
            payload = json.loads(self._clean_marker_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return True, False
        valid = (
            isinstance(payload, dict)
            and payload.get("clean") is True
            and isinstance(payload.get("boot_id"), str)
            and bool(str(payload.get("boot_id")).strip())
        )
        return True, valid

    def _discover_parquet_streams(self) -> list[StorageDatasetKey]:
        parquet_root = getattr(self._parquet, "_parquet_root", None)
        if parquet_root is None:
            return []
        root_path = Path(parquet_root)
        if not root_path.exists():
            return []
        discovered: list[StorageDatasetKey] = []
        for p_file in root_path.rglob("*.parquet"):
            try:
                rel = p_file.relative_to(root_path)
            except ValueError:
                continue
            parts = rel.parts
            if len(parts) < 4:
                continue
            provider, mode_dir, cid, tf_file = parts[0], parts[1], parts[2], parts[3]
            if mode_dir not in ("live", "sim"):
                continue
            tf = tf_file[:-8] if tf_file.endswith(".parquet") else tf_file
            with contextlib.suppress(ValueError):
                discovered.append(
                    StorageDatasetKey(provider, mode_dir == "live", cid, tf)
                )
        return discovered

    async def run_startup_integrity_barrier(self, *, now_utc: int | None = None) -> bool:
        """Verify clean sentinel & close journal; fence U = U_direct | U_omitted on dirty boot."""
        marker_existed, marker_valid = self._marker_is_clean()
        async with self._journal_lock:
            with self._journal_io_lock:
                entries, journal_unreadable = self._journal_read_from_disk_locked()
                self._journal_entries = dict(entries)
                self._journal_unreadable = journal_unreadable

        if marker_existed:
            try:
                self._clean_marker_path.unlink()
            except OSError as exc:
                self._latch_non_overflow_storage_unhealthy()
                self._dirty_refresh_seq += 1
                self._dirty_startup_active = True
                self._last_error = (
                    f"Failed to invalidate clean_shutdown.marker: {self._redact(str(exc))}"
                )
                return True

        meta_rows = await self._sqlite.list_dataset_metadata()
        cov_keys = await self._sqlite.list_coverage_stream_keys()
        watermarks = await self._sqlite.list_watermarks()
        existing_fences = await self._sqlite.get_startup_pending_fences()
        parquet_keys = self._discover_parquet_streams()

        if journal_unreadable:
            self._latch_non_overflow_storage_unhealthy()
            self._dirty_refresh_seq += 1
            self._dirty_startup_active = True
            self._last_error = "close_intent_journal.json is unreadable or corrupt"

        dirty_state = (not marker_valid) or journal_unreadable or bool(entries)
        has_any_prior_data = (
            bool(entries)
            or journal_unreadable
            or bool(meta_rows)
            or bool(cov_keys)
            or bool(watermarks)
            or bool(existing_fences)
            or bool(parquet_keys)
            or marker_existed
        )
        if not dirty_state or not has_any_prior_data:
            if self._contracts:
                return await self._refresh_dirty_startup_active()
            self._dirty_refresh_seq += 1
            self._dirty_startup_active = bool(existing_fences)
            return bool(existing_fences)

        self._dirty_refresh_seq += 1
        self._dirty_startup_active = True
        startup_now = int(now_utc) if now_utc is not None else self._clock()

        managed_tfs = self._live_managed_timeframes()
        meta_map: dict[StorageDatasetKey, dict[str, Any]] = {}
        streams: dict[StorageDatasetKey, str | None] = {}
        for row in meta_rows:
            with contextlib.suppress(ValueError):
                mkey = StorageDatasetKey(
                    str(row["provider"]),
                    bool(row["live_mode"]),
                    str(row["contract_id"]),
                    str(row["timeframe"]),
                )
                meta_map[mkey] = row
                if mkey.timeframe in managed_tfs:
                    streams[mkey] = row.get("root_symbol")
        for ckey in cov_keys:
            if ckey.timeframe in managed_tfs:
                streams.setdefault(ckey, infer_root_symbol(ckey.contract_id))
        wm_map: dict[StorageDatasetKey, int] = {}
        for wm in watermarks:
            with contextlib.suppress(ValueError):
                wkey = StorageDatasetKey(
                    wm.provider,
                    bool(wm.live_mode),
                    wm.contract_id,
                    wm.timeframe,
                )
                wm_map[wkey] = int(wm.last_closed_bar_time)
                if wkey.timeframe in managed_tfs:
                    streams.setdefault(wkey, infer_root_symbol(wkey.contract_id))
        parquet_set = set(parquet_keys)
        for pkey in parquet_keys:
            if pkey.timeframe in managed_tfs:
                streams.setdefault(pkey, infer_root_symbol(pkey.contract_id))
        journal_keys: set[StorageDatasetKey] = set()
        for entry in entries.values():
            with contextlib.suppress(ValueError):
                jkey = StorageDatasetKey(
                    str(entry.get("provider", "topstepx")),
                    bool(entry["live_mode"]),
                    str(entry["contract_id"]),
                    str(entry["timeframe"]),
                )
                journal_keys.add(jkey)
                streams.setdefault(
                    jkey,
                    entry.get("root_symbol") or infer_root_symbol(jkey.contract_id),
                )
        for c_state in self._contracts.values():
            if journal_unreadable:
                contract_tfs: Collection[str] = self._gap_target_timeframes()
            elif self._scanner_enabled and c_state.contract_id in self._scanner_contracts:
                contract_tfs = set(self._recovery_timeframes) | {"15m"}
            else:
                contract_tfs = self._recovery_timeframes
            for tf in contract_tfs:
                with contextlib.suppress(ValueError):
                    rkey = StorageDatasetKey(
                        "topstepx",
                        c_state.live_mode,
                        c_state.contract_id,
                        tf,
                    )
                    streams.setdefault(rkey, c_state.root_symbol)
        partial_by_key: dict[StorageDatasetKey, list[tuple[int, int, str]]] = {}
        if not journal_unreadable:
            for k, v in streams.items():
                eff_root = v or infer_root_symbol(k.contract_id)
                k_horizon = latest_closed_bucket_end_utc(
                    startup_now, k.timeframe, root_symbol=eff_root
                )
                if k_horizon is None:
                    k_horizon = bucket_open_utc(startup_now, k.timeframe)
                wm_ts = wm_map.get(k)
                k_partial_rows: list[tuple[int, int, str]] = []
                if wm_ts is not None and k in parquet_set:
                    partial_bars = await self._parquet.read_bars(
                        k,
                        start_ts=wm_ts + 1,
                        include_provisional=True,
                    )
                    for pbar in partial_bars:
                        _, p_end = bucket_bounds(
                            pbar.time,
                            k.timeframe,
                            root_symbol=eff_root,
                        )
                        if p_end <= k_horizon:
                            k_partial_rows.append((pbar.time, p_end, "partial_parquet"))
                if k_partial_rows:
                    partial_by_key[k] = k_partial_rows

        existing_by_key: dict[StorageDatasetKey, set[tuple[int, int, str]]] = {}
        for fence in existing_fences:
            with contextlib.suppress(ValueError):
                fkey = StorageDatasetKey(
                    fence.provider,
                    fence.live_mode,
                    fence.contract_id,
                    fence.timeframe,
                )
                existing_by_key.setdefault(fkey, set()).add(
                    (fence.start_ts, fence.end_ts, fence.reason)
                )

        cov_key_set = set(cov_keys)
        tracked_pairs = {
            (c.contract_id.strip().upper(), bool(c.live_mode))
            for c in self._contracts.values()
        }
        journal_stream_scopes = {
            (
                str(entry.get("provider") or "topstepx").strip().lower(),
                bool(entry.get("live_mode")),
                str(entry.get("contract_id") or "").strip().upper(),
            )
            for entry in entries.values()
        }
        for key, root_sym in streams.items():
            eff_root = root_sym or infer_root_symbol(key.contract_id)
            expected_horizon = latest_closed_bucket_end_utc(
                startup_now,
                key.timeframe,
                root_symbol=eff_root,
            )
            if expected_horizon is None:
                expected_horizon = bucket_open_utc(
                    startup_now,
                    key.timeframe,
                )
            if journal_unreadable:
                pending_rows = [(0, max(1, expected_horizon), "unknown_floor")]
            else:
                direct_rows: list[tuple[int, int, str]] = []
                for entry in entries.values():
                    if (
                        str(entry.get("provider", "topstepx")) == key.provider
                        and bool(entry["live_mode"]) is bool(key.live_mode)
                        and str(entry["contract_id"]).upper() == key.contract_id
                        and str(entry["timeframe"]) == key.timeframe
                    ):
                        entry_kind = str(entry.get("kind") or "close_intent")
                        if entry_kind == "unknown_floor":
                            direct_rows.append(
                                (
                                    0,
                                    max(1, expected_horizon, int(entry["interval_end"])),
                                    "unknown_floor",
                                )
                            )
                        else:
                            direct_rows.append(
                                (
                                    int(entry["interval_start"]),
                                    int(entry["interval_end"]),
                                    "journal_close_intent",
                                )
                            )
                wm_ts = wm_map.get(key)
                if key in partial_by_key:
                    direct_rows.extend(partial_by_key[key])
                if wm_ts is None:
                    is_configured_contract = any(
                        c.contract_id == key.contract_id and c.live_mode == key.live_mode
                        for c in self._contracts.values()
                    )
                    has_inventory = (
                        key in meta_map
                        or key in parquet_set
                        or key in cov_key_set
                        or bool(direct_rows)
                        or is_configured_contract
                    )
                    pending_rows = (
                        [(0, max(1, expected_horizon), "unknown_floor")]
                        if has_inventory
                        else []
                    )
                else:
                    _, wm_end = bucket_bounds(wm_ts, key.timeframe, root_symbol=eff_root)
                    omitted_horizon = expected_horizon
                    if (
                        key.provider == "topstepx"
                        and not journal_unreadable
                        and (key.contract_id, key.live_mode) not in tracked_pairs
                        and (key.provider, key.live_mode, key.contract_id)
                        not in journal_stream_scopes
                        and is_contract_definitely_expired(key.contract_id, startup_now)
                    ):
                        terminal_utc = contract_terminal_horizon_utc(key.contract_id)
                        if terminal_utc is not None:
                            omitted_horizon = min(expected_horizon, terminal_utc)
                    omitted_spans = (
                        [(wm_end, omitted_horizon)]
                        if wm_end < omitted_horizon
                        and has_open_session_in_range(
                            wm_end, omitted_horizon, root_symbol=eff_root
                        )
                        else []
                    )
                    cov_rows = await self._sqlite.get_coverage_intervals(key)
                    corrupted_spans = [
                        (r.start_ts, r.end_ts) for r in cov_rows if r.status == "CORRUPTED"
                    ]
                    recent_cutoff = expected_horizon - 900
                    complete_clean_spans: list[tuple[int, int]] = []
                    prior_clean_spans: list[tuple[int, int]] = []
                    for r in cov_rows:
                        if r.status == "COMPLETE":
                            if not any(
                                self._spans_overlap((r.start_ts, r.end_ts), cs)
                                for cs in corrupted_spans
                            ):
                                complete_clean_spans.append((r.start_ts, r.end_ts))
                                prior_clean_spans.append((r.start_ts, r.end_ts))
                        elif (
                            r.status == "PROVIDER_GAP"
                            and not r.truncated
                            and r.end_ts <= recent_cutoff
                            and not any(
                                self._spans_overlap((r.start_ts, r.end_ts), cs)
                                for cs in corrupted_spans
                            )
                        ):
                            prior_clean_spans.append((r.start_ts, r.end_ts))
                    direct_spans = [
                        (s, e) for s, e, r_name in direct_rows if r_name != "unknown_floor"
                    ]
                    uncontradicted_clean = self._subtract_spans(prior_clean_spans, direct_spans)
                    omitted_only = self._subtract_spans(omitted_spans, uncontradicted_clean)
                    omitted_only = self._subtract_spans(omitted_only, direct_spans)
                    unproven_horizon_rows: list[tuple[int, int, str]] = []
                    if not marker_valid and wm_end >= expected_horizon and expected_horizon > 0:
                        last_closed_open = bucket_open_utc(
                            max(0, expected_horizon - 1),
                            key.timeframe,
                        )
                        uncontradicted_complete = self._subtract_spans(
                            complete_clean_spans, direct_spans
                        )
                        if (
                            last_closed_open < expected_horizon
                            and has_open_session_in_range(
                                last_closed_open, expected_horizon, root_symbol=eff_root
                            )
                            and not _spans_cover(
                                uncontradicted_complete, last_closed_open, expected_horizon
                            )
                        ):
                            unproven_horizon_rows.append(
                                (last_closed_open, expected_horizon, "dirty_startup_horizon_verify")
                            )
                    pending_rows = (
                        list(direct_rows)
                        + [(s, e, "omitted_tail") for s, e in omitted_only]
                        + unproven_horizon_rows
                    )

            already = existing_by_key.get(key, set())
            new_rows = [row for row in pending_rows if row not in already]
            if new_rows:
                await self._sqlite.add_startup_pending_fences(key, new_rows)
        if self._contracts:
            return await self._refresh_dirty_startup_active()
        remaining_fences = await self._sqlite.get_startup_pending_fences()
        self._dirty_refresh_seq += 1
        self._dirty_startup_active = bool(journal_unreadable or entries or remaining_fences)
        return self._dirty_startup_active

    async def _ensure_dirty_startup_fence_for_contract(
        self,
        c_state: ContractFeedRuntime,
    ) -> None:
        if not self._dirty_startup_active:
            return
        now_ts = self._clock()
        for tf in self._recovery_timeframes:
            try:
                key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
            except ValueError:
                continue
            wm = await self._sqlite.get_watermark(key)
            if wm is not None:
                continue
            if await self._sqlite.get_startup_pending_fences(key=key):
                continue
            expected_horizon = latest_closed_bucket_end_utc(
                now_ts, tf, root_symbol=c_state.root_symbol
            )
            if expected_horizon is None:
                expected_horizon = bucket_open_utc(
                    now_ts, tf
                )
            await self._sqlite.add_startup_pending_fences(
                key, [(0, max(1, expected_horizon), "unknown_floor")]
            )

    def discard_shutdown_authority_receipt(self) -> None:
        """Invalidate any staged shutdown authority receipt (fail-closed)."""
        self._shutdown_authority_receipt = None

    @staticmethod
    async def _await_cancelled_child(task: asyncio.Task[Any]) -> None:
        """Await a cancelled child task without swallowing cancellation of the caller task."""
        try:
            await task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling() > 0:
                raise

    @staticmethod
    def _is_stream_provably_retired(
        provider: str,
        live_mode: bool,
        contract_id: str,
        now_utc: int,
        *,
        auth_fronts: Mapping[tuple[str, bool, str], str],
        tracked_pairs: set[tuple[str, bool]],
        journal_stream_scopes: set[tuple[str, bool, str]],
    ) -> bool:
        """Return True only when a TopstepX fence stream is superseded by an active front."""
        norm_provider = str(provider or "").strip().lower()
        norm_cid = str(contract_id or "").strip().upper()
        norm_live = bool(live_mode)
        if norm_provider != "topstepx":
            return False
        parsed = parse_canonical_topstepx_contract(norm_cid)
        if parsed is None:
            return False
        root, year, month = parsed
        if (norm_cid, norm_live) in tracked_pairs:
            return False
        if (norm_provider, norm_live, norm_cid) in journal_stream_scopes:
            return False
        auth_front = auth_fronts.get(("topstepx", norm_live, root))
        if not auth_front or auth_front == norm_cid:
            return False
        auth_parsed = parse_canonical_topstepx_contract(auth_front)
        if auth_parsed is None or auth_parsed[0] != root:
            return False
        return (auth_parsed[1], auth_parsed[2]) > (year, month)

    async def finalize_clean_shutdown_marker(self) -> bool:
        """Write clean_shutdown.marker when writers, queues, journals, and fences are clean."""
        try:
            if (
                self._storage_unhealthy
                or self._parquet_mutations_blocked
                or self._unflushed_closes_discarded_on_stop
            ):
                return False
            if self._journal_unreadable or self._journal_entries or self._pending_close_ack:
                return False
            if any(not t.done() for t in self._corrupt_commit_tasks):
                return False
            if (
                self._global_live_persist_queue
                or self._global_live_persist_busy
                or self._global_in_flight_persist_batch
            ):
                return False
            if any(
                bool(c.active_writers)
                or bool(c.affected_intervals)
                or bool(c.unhealed_gap_starts)
                or bool(c.persist_queue)
                or c.persist_busy
                or bool(c.in_flight_persist_batch)
                or bool(c.overflow_bucket_states)
                for c in self._contracts.values()
            ):
                return False
            if self._stopping:
                receipt = self._shutdown_authority_receipt
                if (
                    receipt is not None
                    and receipt.stop_completed is True
                    and receipt.boot_id == self._boot_id
                    and receipt.stop_seq == self._stop_seq
                ):
                    auth_fronts: Mapping[tuple[str, bool, str], str] = receipt.fronts
                else:
                    auth_fronts = {}
            else:
                auth_fronts = self._authoritative_front_contracts
            managed_tfs = self._live_managed_timeframes()
            now_utc = self._clock()
            tracked_pairs = {
                (c.contract_id.strip().upper(), bool(c.live_mode))
                for c in self._contracts.values()
            }
            journal_stream_scopes = {
                (
                    str(e.get("provider") or "topstepx").strip().lower(),
                    bool(e.get("live_mode")),
                    str(e.get("contract_id") or "").strip().upper(),
                )
                for e in self._journal_entries.values()
            }
            if any(
                f.timeframe in managed_tfs
                and not self._is_stream_provably_retired(
                    f.provider,
                    bool(f.live_mode),
                    f.contract_id,
                    now_utc,
                    auth_fronts=auth_fronts,
                    tracked_pairs=tracked_pairs,
                    journal_stream_scopes=journal_stream_scopes,
                )
                for f in self._sqlite._get_startup_pending_fences_sync()
            ):
                return False
            self._clean_marker_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "version": 1,
                "clean": True,
                "boot_id": self._boot_id,
                "closed_at_utc": now_utc,
            }
            tmp_path: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=self._clean_marker_path.parent,
                    prefix=f".{self._clean_marker_path.stem}.",
                    suffix=".tmp",
                    delete=False,
                ) as tmp_file:
                    tmp_path = Path(tmp_file.name)
                    json.dump(payload, tmp_file, sort_keys=True)
                    tmp_file.flush()
                    os.fsync(tmp_file.fileno())
                os.replace(tmp_path, self._clean_marker_path)
                tmp_path = None
            except OSError:
                if tmp_path is not None and tmp_path.exists():
                    with contextlib.suppress(OSError):
                        tmp_path.unlink()
                return False
            self._dirty_refresh_seq += 1
            self._dirty_startup_active = False
            return True
        finally:
            self._shutdown_authority_receipt = None

    def _live_managed_timeframes(self) -> frozenset[str]:
        """Authoritative timeframes managed by live feed, recovery, or scanner."""
        return frozenset(
            set(self._aggregator.timeframes) | set(self._recovery_timeframes) | {"15m"}
        )

    async def _has_dirty_startup_fence_for_contract(
        self,
        c_state: ContractFeedRuntime,
    ) -> bool:
        if self._storage_unhealthy or self._parquet_mutations_blocked:
            return True
        if self._has_journal_entries_for_contract(c_state.contract_id, c_state.live_mode):
            return True
        managed_tfs = self._live_managed_timeframes() | set(c_state.affected_intervals.keys())
        fences = [
            f
            for f in await self._sqlite.get_startup_pending_fences(
                contract_id=c_state.contract_id,
                live_mode=c_state.live_mode,
            )
            if f.timeframe in managed_tfs
        ]
        return bool(fences)

    async def _can_release_contract_to_live(
        self,
        c_state: ContractFeedRuntime,
        *,
        eff_now: int | None = None,
    ) -> bool:
        if self._storage_unhealthy or self._parquet_mutations_blocked:
            return False
        if self._has_prior_writers(c_state, c_state.active_owner_gen):
            return False
        if self._has_journal_entries_for_contract(c_state.contract_id, c_state.live_mode):
            return False
        managed_tfs = self._live_managed_timeframes() | set(c_state.affected_intervals.keys())
        fences = [
            f
            for f in await self._sqlite.get_startup_pending_fences(
                contract_id=c_state.contract_id,
                live_mode=c_state.live_mode,
            )
            if f.timeframe in managed_tfs
        ]
        if fences:
            return False
        if self._sqlite.has_corrupted_coverage_sync(
            live_mode=c_state.live_mode,
            contract_id=c_state.contract_id,
            timeframes=tuple(managed_tfs),
        ):
            return False
        now_ts = self._clock() if eff_now is None else int(eff_now)
        closed_1m_end = latest_closed_bucket_end_utc(
            now_ts, "1m", root_symbol=c_state.root_symbol
        )
        cov_by_tf: dict[str, list[CoverageInterval]] = {}
        tfs_to_check = tuple(
            dict.fromkeys([*self._recovery_timeframes, *c_state.affected_intervals.keys()])
        )
        for tf in tfs_to_check:
            try:
                key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
            except ValueError:
                continue
            cov_rows = await self._sqlite.get_coverage_intervals(key)
            cov_by_tf[tf] = cov_rows
            if any(
                row.status == "CORRUPTED" or int(getattr(row, "quarantined_count", 0) or 0) > 0
                for row in cov_rows
            ):
                return False
        for tf, spans in c_state.affected_intervals.items():
            if not spans:
                continue
            cov_rows = cov_by_tf.get(tf)
            if cov_rows is None:
                continue
            allowed_spans: list[tuple[int, int]] = []
            for row in cov_rows:
                if row.start_ts >= row.end_ts:
                    continue
                if row.status == "COMPLETE":
                    allowed_spans.append((row.start_ts, row.end_ts))
                elif (
                    row.status == "PROVIDER_GAP"
                    and not row.truncated
                    and row.end_ts <= closed_1m_end - 900
                ):
                    allowed_spans.append((row.start_ts, row.end_ts))
            coalesced_allowed = _coalesce_spans(allowed_spans)
            for a_start, a_end in spans:
                if _subtract_spans([(a_start, a_end)], coalesced_allowed):
                    return False
        return True

    def _apply_explicit_contracts_locked(
        self,
        contracts: Sequence[str | tuple[str, str | None]],
        *,
        eff_live: bool,
    ) -> tuple[bool, set[str], list[str]]:
        normalized: dict[str, str | None] = {}
        for item in contracts:
            if isinstance(item, tuple):
                cid = item[0].strip().upper()
                root = item[1].strip().upper() if item[1] else infer_root_symbol(cid)
            else:
                cid = str(item).strip().upper()
                root = infer_root_symbol(cid)
            if cid:
                normalized[cid] = root

        removed = (set(self._contracts) - set(normalized)) - self._ws_contracts
        self._explicit_contracts = set(normalized)
        self._scanner_contracts = {
            cid: sym for cid, sym in self._scanner_contracts.items() if cid in normalized
        }
        for old_cid in removed:
            self._contracts.pop(old_cid, None)
            self._consume_pending_contract_ticks(old_cid)
            self._clear_stream_hold_state(old_cid)
            self._aggregator.reset_contract(old_cid)
            self.bump_forming_rev(old_cid)

        added_or_mode_changed = False
        added_cids: list[str] = []
        sub_utc = (
            self._clock()
            if (self._hub.is_connected or self._last_connected_utc is not None)
            else None
        )
        for cid, root in normalized.items():
            existing = self._contracts.get(cid)
            if existing is None or existing.live_mode != eff_live:
                if existing is not None:
                    self._clear_stream_hold_state(cid)
                    self._aggregator.reset_contract(cid)
                    self.bump_forming_rev(cid)
                self._contracts[cid] = ContractFeedRuntime(
                    contract_id=cid,
                    live_mode=eff_live,
                    root_symbol=root,
                    state="DISCONNECTED",
                    subscribed_at_utc=sub_utc,
                    recovery_queue=asyncio.Queue(
                        maxsize=self._settings.signalr_recovery_queue_maxsize
                    ),
                )
                added_or_mode_changed = True
                added_cids.append(cid)
            elif root is not None:
                existing.root_symbol = root

        if added_or_mode_changed or removed:
            if not self._contracts:
                self._feed_state = "DISCONNECTED"
            else:
                self._recompute_aggregate_state()
            self._broadcast_status()
        return added_or_mode_changed, removed, added_cids

    async def set_active_contracts(
        self,
        contracts: Sequence[str | tuple[str, str | None]],
        *,
        live_mode: bool | None = None,
    ) -> None:
        """Register active contracts, reset removed contracts on rollover, and sync SignalR."""
        async with self._hub_lifecycle_lock:
            eff_live = self._auth.live if live_mode is None else bool(live_mode)
            added_or_mode_changed, removed, added_cids = self._apply_explicit_contracts_locked(
                contracts,
                eff_live=eff_live,
            )
            await self._refresh_dirty_startup_active()

            await self._hub.update_contracts(list(self._contracts.keys()), live_mode=eff_live)
            if added_cids and (self._hub.is_connected or self._last_connected_utc is not None):
                ack_ts = self._clock()
                for cid in added_cids:
                    if cid in self._contracts:
                        self._contracts[cid].subscribed_at_utc = ack_ts
            if added_or_mode_changed:
                for cid in added_cids:
                    if cid in self._contracts:
                        await self._ensure_dirty_startup_fence_for_contract(self._contracts[cid])

            if (
                self._running
                and self._settings.signalr_enabled
                and self._auth.is_connected
                and self._contracts
            ):
                if not self._hub.is_connected:
                    if not self._is_hub_blocked():
                        self._hub.start()
                elif (added_or_mode_changed or removed) and not self._hub.has_pending_subscriptions:
                    await self.trigger_recovery()
            self._recompute_aggregate_state()
            self._broadcast_status()

    def _apply_staged_auth_fronts_locked(
        self,
        *,
        eff_live: bool,
        staged_auth_fronts: Mapping[str, str],
    ) -> None:
        """Commit or fail-closed pop authoritative active fronts under _hub_lifecycle_lock."""
        for sym in self._scanner_symbols:
            canonical_root = _canonical_root_symbol(sym)
            key = ("topstepx", eff_live, canonical_root)
            cid = staged_auth_fronts.get(canonical_root)
            if cid is not None:
                self._authoritative_front_contracts[key] = cid
            else:
                self._authoritative_front_contracts.pop(key, None)

    async def _resolve_scanner_contracts_map(
        self,
        eff_live: bool,
        *,
        _out_auth_fronts: dict[str, str] | None = None,
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Resolve front contracts for configured scanner_symbols without mutating self."""
        resolved: dict[str, str] = {}
        errors: dict[str, str] = {}
        failed_roots: set[str] = set()
        staged_auth: dict[str, str] = {}
        for sym in self._scanner_symbols:
            expected_root = _canonical_root_symbol(sym)
            try:
                matched = await self._rest.resolve_symbol(sym, live=eff_live)
                cid = str(matched.get("id") or "").strip().upper()
                if not cid:
                    raise ContractNotFoundError(f"Resolved contract for {sym} missing 'id'")
                resolved[cid] = sym
                if matched.get("activeContract") is True:
                    parsed = parse_canonical_topstepx_contract(cid)
                    if parsed is not None and parsed[0] == expected_root:
                        staged_auth[expected_root] = cid
                    else:
                        failed_roots.add(expected_root)
                else:
                    failed_roots.add(expected_root)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failed_roots.add(expected_root)
                safe_err = self._redact(str(exc) or type(exc).__name__)
                errors[sym] = safe_err
                logger.warning("Scanner contract resolution failed for %s: %s", sym, safe_err)

        if _out_auth_fronts is not None:
            for root, cid in staged_auth.items():
                if root not in failed_roots:
                    _out_auth_fronts[root] = cid

        for old_cid, old_sym in self._scanner_contracts.items():
            if old_sym in errors and old_cid not in resolved:
                old_rt = self._contracts.get(old_cid)
                if old_rt is not None and old_rt.live_mode == eff_live:
                    resolved[old_cid] = old_sym
        return resolved, errors

    async def resolve_and_register_scanner_contracts(
        self,
        *,
        live_mode: bool | None = None,
    ) -> dict[str, str]:
        """Resolve front scanner contracts via REST and register them atomically."""
        async with self._scanner_lock:
            if (
                not self._scanner_enabled
                or not self._auth.is_connected
                or not self._scanner_symbols
            ):
                return {}
            eff_live = self._auth.live if live_mode is None else bool(live_mode)
            if self._auth.live != eff_live:
                return {}
            expected_scanner_gen = self._scanner_generation
            expected_feed_gen = self._generation

            staged_auth_fronts: dict[str, str] = {}
            resolved, errors = await self._resolve_scanner_contracts_map(
                eff_live,
                _out_auth_fronts=staged_auth_fronts,
            )
            if (
                self._scanner_generation != expected_scanner_gen
                or self._generation != expected_feed_gen
                or not self._running
                or not self._scanner_enabled
                or not self._auth.is_connected
                or self._auth.live != eff_live
            ):
                return {}

            async with self._hub_lifecycle_lock:
                if (
                    self._scanner_generation != expected_scanner_gen
                    or self._generation != expected_feed_gen
                    or not self._running
                    or not self._scanner_enabled
                    or not self._auth.is_connected
                    or self._auth.live != eff_live
                ):
                    return {}
                self._scanner_symbol_errors = errors
                self._last_scanner_refresh_mono = self._mono_clock()
                self._apply_staged_auth_fronts_locked(
                    eff_live=eff_live,
                    staged_auth_fronts=staged_auth_fronts,
                )
                prev_scanner_ids = set(self._scanner_contracts.keys())
                if not resolved and not prev_scanner_ids:
                    return {}

                manual_ids = self._explicit_contracts - prev_scanner_ids
                merged: list[tuple[str, str | None]] = [
                    (cid, None) for cid in sorted(manual_ids) if cid not in resolved
                ]
                merged.extend((cid, sym) for cid, sym in resolved.items())
                mode_changed = any(
                    c.live_mode != eff_live for c in self._contracts.values()
                )
                self._scanner_contracts = dict(resolved)
                added_or_mode_changed, removed, added_cids = (
                    self._apply_explicit_contracts_locked(
                        merged,
                        eff_live=eff_live,
                    )
                )
                await self._refresh_dirty_startup_active()

                await self._hub.update_contracts(
                    list(self._contracts.keys()), live_mode=eff_live
                )
                if added_cids and (
                    self._hub.is_connected or self._last_connected_utc is not None
                ):
                    ack_ts = self._clock()
                    for cid in added_cids:
                        if cid in self._contracts:
                            self._contracts[cid].subscribed_at_utc = ack_ts

                bootstrap_cids = [
                    cid
                    for cid in resolved
                    if cid in self._contracts and not self._contracts[cid].scanner_bootstrapped
                ]
                needs_bootstrap = bool(bootstrap_cids)
                if (
                    self._running
                    and self._settings.signalr_enabled
                    and self._auth.is_connected
                    and self._contracts
                ):
                    if not self._hub.is_connected:
                        if not self._is_hub_blocked():
                            self._hub.start()
                    elif (
                        added_or_mode_changed or removed or needs_bootstrap
                    ) and not self._hub.has_pending_subscriptions:
                        if self._settings.per_contract_recovery_enabled and not mode_changed:
                            target_cids = list(dict.fromkeys([*added_cids, *bootstrap_cids]))
                            targets = [
                                self._contracts[cid]
                                for cid in target_cids
                                if cid in self._contracts
                            ]
                            if targets:
                                if self._is_rate_limit_cooldown_active():
                                    prev_feed_state = self._feed_state
                                    for c_state in targets:
                                        if c_state.state != "RECOVERING":
                                            c_state.state = "DEGRADED"
                                    self._recompute_aggregate_state()
                                    self._mark_degraded_timestamp(prev_feed_state)
                                else:
                                    self._launch_degraded_batch_recovery(targets)
                        elif self._is_rate_limit_cooldown_active():
                            prev_feed_state = self._feed_state
                            for c_state in self._contracts.values():
                                if c_state.state != "RECOVERING":
                                    c_state.state = "DEGRADED"
                            self._recompute_aggregate_state()
                            self._mark_degraded_timestamp(prev_feed_state)
                        else:
                            # Kick recovery non-blockingly so cancelling _scanner_refresh_task
                            # never aborts shared recovery for remaining browser/manual contracts.
                            self._bump_generation_and_cancel_live_tasks()
                            self._recovery_overflowed = False
                            self._transition_all_contracts("RECOVERING")
                            self._start_recovery_task()
                self._recompute_aggregate_state()
                self._broadcast_status()
                return dict(resolved)

    async def _cancel_scanner_refresh_task(self) -> None:
        task = self._scanner_refresh_task
        self._scanner_refresh_task = None
        if task is not None and not task.done():
            task.cancel()
            await self._await_cancelled_child(task)

    def _start_scanner_refresh_task(
        self,
        *,
        live_mode: bool,
        now_mono: float,
    ) -> asyncio.Task[None]:
        if self._scanner_refresh_task is not None and not self._scanner_refresh_task.done():
            return self._scanner_refresh_task
        self._last_scanner_refresh_mono = now_mono

        async def _runner() -> None:
            try:
                await self.resolve_and_register_scanner_contracts(live_mode=live_mode)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                safe_err = self._redact(str(exc) or type(exc).__name__)
                logger.warning("Background scanner refresh failed: %s", safe_err)

        self._scanner_refresh_task = asyncio.create_task(
            _runner(),
            name="live-feed-scanner-refresh",
        )
        return self._scanner_refresh_task

    async def set_scanner_enabled(self, enabled: bool) -> dict[str, str]:
        """Toggle background scanner enabled state, subscribing or cleaning up scanner contracts."""
        eff_enabled = bool(enabled)
        self._scanner_generation += 1
        self._scanner_enabled = eff_enabled
        if eff_enabled:
            if self._auth.is_connected:
                return await self.resolve_and_register_scanner_contracts(live_mode=self._auth.live)
            self._broadcast_status()
            return {}

        await self._cancel_scanner_refresh_task()
        async with self._scanner_lock:
            if self._scanner_enabled:
                return {}
            async with self._hub_lifecycle_lock:
                prev_scanner_ids = set(self._scanner_contracts.keys())
                self._scanner_contracts.clear()
                self._authoritative_front_contracts.clear()
                self._scanner_symbol_errors.clear()
                self._last_scanner_refresh_mono = None
                if prev_scanner_ids:
                    manual_ids = self._explicit_contracts - prev_scanner_ids
                    self._apply_explicit_contracts_locked(
                        [(cid, None) for cid in sorted(manual_ids)],
                        eff_live=self._auth.live,
                    )
                    await self._refresh_dirty_startup_active()
                    await self._hub.update_contracts(
                        list(self._contracts.keys()),
                        live_mode=self._auth.live,
                    )
                    hub_task = getattr(self._hub, "_task", None)
                    hub_active = self._hub.is_connected or (
                        hub_task is not None and not hub_task.done()
                    )
                    if not self._contracts and hub_active:
                        await self._stop_hub_locked()
                        self._feed_state = "DISCONNECTED"
                    else:
                        if (
                            self._contracts
                            and self._running
                            and self._settings.signalr_enabled
                            and self._auth.is_connected
                            and self._hub.is_connected
                            and (self._recovery_task is None or self._recovery_task.done())
                            and not self._is_rate_limit_cooldown_active()
                            and any(c.state == "RECOVERING" for c in self._contracts.values())
                        ):
                            self._start_recovery_task()
                        self._recompute_aggregate_state()
                self._broadcast_status()
                return {}

    @staticmethod
    def _validate_ws_contract_id(contract_id: str) -> str:
        cid = contract_id.strip().upper()
        StorageDatasetKey("topstepx", False, cid, "1m")
        root = infer_root_symbol(cid)
        if root is None or root not in INSTRUMENTS:
            supported_roots = ", ".join(sorted(INSTRUMENTS))
            raise ValueError(
                f"Unsupported contract_id {cid!r}; supported instruments: {supported_roots}"
            )
        return cid

    def check_ws_subscription_allowed(self, contract_id: str) -> str:
        """Validate WS contract_id and verify the total WS contract cap is not exceeded."""
        cid = self._validate_ws_contract_id(contract_id)
        if cid not in self._ws_contracts and len(self._ws_contracts) >= self._max_ws_contracts:
            raise ValueError(
                f"Maximum concurrent WS contract subscriptions ({self._max_ws_contracts}) "
                "exceeded"
            )
        return cid

    async def subscribe_ws_contract(
        self,
        contract_id: str,
        *,
        live_mode: bool | None = None,
        broadcast_status: bool = True,
        commit_callback: Callable[[], None] | None = None,
    ) -> None:
        """Register a contract subscribed via /ws/market and start/update upstream SignalR."""
        cid = self._validate_ws_contract_id(contract_id)
        async with self._hub_lifecycle_lock:
            if (
                cid not in self._ws_contracts
                and len(self._ws_contracts) >= self._max_ws_contracts
            ):
                raise ValueError(
                    f"Maximum concurrent WS contract subscriptions ({self._max_ws_contracts}) "
                    "exceeded"
                )
            eff_live = self._auth.live if live_mode is None else bool(live_mode)
            was_in_ws = cid in self._ws_contracts
            prev_runtime = self._contracts.get(cid)
            had_same_runtime = prev_runtime is not None and prev_runtime.live_mode == eff_live
            prev_feed_state = self._feed_state
            prev_degraded_mono = self._last_degraded_at_mono

            try:
                self._ws_contracts.add(cid)
                newly_added = not had_same_runtime
                c_state = self.register_contract(cid, live_mode=eff_live)
                await self._refresh_dirty_startup_active()
                if newly_added:
                    self._recompute_aggregate_state()
                await self._hub.update_contracts(list(self._contracts.keys()), live_mode=eff_live)
                if newly_added and (
                    self._hub.is_connected or self._last_connected_utc is not None
                ):
                    c_state.subscribed_at_utc = self._clock()
                if newly_added:
                    await self._ensure_dirty_startup_fence_for_contract(c_state)
                if commit_callback is not None:
                    commit_callback()

                if self._running and self._settings.signalr_enabled and self._auth.is_connected:
                    if not self._hub.is_connected:
                        if not self._is_hub_blocked():
                            self._hub.start()
                    elif newly_added and not self._hub.has_pending_subscription(cid):
                        if self._is_rate_limit_cooldown_active():
                            prev_feed_state = self._feed_state
                            c_state.state = "DEGRADED"
                            self._recompute_aggregate_state()
                            self._mark_degraded_timestamp(prev_feed_state)
                        elif (
                            self._settings.per_contract_recovery_enabled
                            and not self._global_recovery_active
                            and "_start_recovery_task" not in self.__dict__
                        ):
                            self._launch_contract_recovery(c_state, reason="ws_subscribe")
                        else:
                            self._bump_generation_and_cancel_live_tasks()
                            self._transition_all_contracts("RECOVERING", broadcast=False)
                            self._start_recovery_task()
            except BaseException:
                if not was_in_ws:
                    self._ws_contracts.discard(cid)
                still_retained = (cid in self._explicit_contracts) or was_in_ws
                if not still_retained and prev_runtime is None:
                    self._contracts.pop(cid, None)
                    self._consume_pending_contract_ticks(cid)
                    self._clear_stream_hold_state(cid)
                    self._aggregator.reset_contract(cid)
                    self.bump_forming_rev(cid)
                elif not had_same_runtime and prev_runtime is not None:
                    self._contracts[cid] = prev_runtime
                self._last_degraded_at_mono = prev_degraded_mono
                if not self._contracts:
                    self._feed_state = prev_feed_state
                else:
                    self._recompute_aggregate_state()
                if set(self._hub.contracts) != set(self._contracts.keys()):
                    remaining_cids = list(self._contracts.keys())
                    restore_live = (
                        next(iter(self._contracts.values())).live_mode
                        if self._contracts
                        else eff_live
                    )
                    with contextlib.suppress(Exception):
                        await asyncio.shield(
                            self._hub.update_contracts(
                                remaining_cids,
                                live_mode=restore_live,
                            )
                        )
                raise

            self._recompute_aggregate_state()
            if broadcast_status:
                self._broadcast_status()

    async def sync_ws_contracts(self, active_ws_contracts: set[str] | None = None) -> None:
        """Prune WS-only contracts when all WebSocket subscribers leave."""
        async with self._hub_lifecycle_lock:
            if active_ws_contracts is None:
                if self._broadcaster is not None:
                    active_ws_contracts = self._broadcaster.active_contract_ids()
                else:
                    active_ws_contracts = set()
            norm_ws = {cid.strip().upper() for cid in active_ws_contracts if cid.strip()}
            self._ws_contracts = norm_ws
            keep = self._explicit_contracts | self._ws_contracts
            removed = [cid for cid in list(self._contracts) if cid not in keep]
            if (
                not removed
                and self._contracts
                and set(self._hub.contracts) == set(self._contracts.keys())
            ):
                return
            for old_cid in removed:
                self._contracts.pop(old_cid, None)
                self._consume_pending_contract_ticks(old_cid)
                self._clear_stream_hold_state(old_cid)
                self._aggregator.reset_contract(old_cid)
                self.bump_forming_rev(old_cid)
            if removed:
                await self._refresh_dirty_startup_active()
            if not self._contracts:
                self._feed_state = "DISCONNECTED"
            else:
                self._recompute_aggregate_state()
            self._broadcast_status()
            await self._hub.update_contracts(
                list(self._contracts.keys()), live_mode=self._auth.live
            )
            hub_task = getattr(self._hub, "_task", None)
            hub_active = self._hub.is_connected or (hub_task is not None and not hub_task.done())
            if not self._contracts and hub_active:
                await self._stop_hub_locked()
                self._feed_state = "DISCONNECTED"
            else:
                self._recompute_aggregate_state()
            self._broadcast_status()

    def register_contract(
        self,
        contract_id: str,
        *,
        live_mode: bool | None = None,
        root_symbol: str | None = None,
    ) -> ContractFeedRuntime:
        """Synchronously ensure a contract is tracked (e.g. from /ws/market subscribe)."""
        cid = contract_id.strip().upper()
        if not cid:
            raise ValueError("contract_id cannot be empty")
        eff_live = self._auth.live if live_mode is None else bool(live_mode)
        existing = self._contracts.get(cid)
        if existing is None or existing.live_mode != eff_live:
            if existing is not None:
                self._clear_stream_hold_state(cid)
                self._aggregator.reset_contract(cid)
                self.bump_forming_rev(cid)
            eff_root = root_symbol.strip().upper() if root_symbol else infer_root_symbol(cid)
            sub_utc = (
                self._clock()
                if (self._hub.is_connected or self._last_connected_utc is not None)
                else None
            )
            existing = ContractFeedRuntime(
                contract_id=cid,
                live_mode=eff_live,
                root_symbol=eff_root,
                state="DISCONNECTED",
                subscribed_at_utc=sub_utc,
                recovery_queue=asyncio.Queue(
                    maxsize=self._settings.signalr_recovery_queue_maxsize
                ),
            )
            self._contracts[cid] = existing
        else:
            self._ensure_contract_recovery_queue(existing)
        return existing

    async def start(self, *, _preserve_authoritative_fronts: bool = False) -> None:
        """Start background watchdog and SignalR connection (if enabled & auth+contracts ready)."""
        if self._running:
            return
        self._stopping = False
        self._unflushed_closes_discarded_on_stop = False
        self._shutdown_authority_receipt = None
        if not _preserve_authoritative_fronts:
            self._authoritative_front_contracts.clear()
        await self._ensure_hub_restriction_loaded()
        if self._stopping or self._running:
            return
        await self.run_startup_integrity_barrier()
        if self._stopping or self._running:
            return
        self._running = True
        if self._watchdog_task is None or self._watchdog_task.done():
            self._watchdog_task = asyncio.create_task(
                self._watchdog_loop(),
                name="live-feed-watchdog",
            )
        if (
            self._settings.signalr_enabled
            and self._auth.is_connected
            and self._contracts
            and not self._is_hub_blocked()
        ):
            self._hub.start()
        elif self._provider_restriction_uncertain or self._persisted_hub_paused:
            self._broadcast_status()

    def _reset_contracts_live_mode_locked(self, eff_live: bool) -> None:
        for auth_key in [k for k in self._authoritative_front_contracts if k[1] != eff_live]:
            del self._authoritative_front_contracts[auth_key]
        for cid, c_state in list(self._contracts.items()):
            if c_state.live_mode != eff_live:
                self._clear_stream_hold_state(cid)
                self._aggregator.reset_contract(cid)
                self.bump_forming_rev(cid)
                self._contracts[cid] = ContractFeedRuntime(
                    contract_id=cid,
                    live_mode=eff_live,
                    root_symbol=c_state.root_symbol,
                    state="DISCONNECTED",
                    recovery_queue=asyncio.Queue(
                        maxsize=self._settings.signalr_recovery_queue_maxsize
                    ),
                )

    async def on_auth_connected(self) -> None:
        """Sync live_mode, resolve scanner contracts, and start/reconnect SignalR on auth."""
        if not self._auth.is_connected:
            return

        self._scanner_generation += 1
        await self._cancel_scanner_refresh_task()
        async with self._scanner_lock:
            if not self._auth.is_connected:
                return
            self._stopping = False
            self._scanner_generation += 1
            expected_scanner_gen = self._scanner_generation
            new_live = self._auth.live
            mode_changed = any(c.live_mode != new_live for c in self._contracts.values()) or (
                self._hub.live_mode != new_live
            )
            prev_scanner_ids = set(self._scanner_contracts.keys())

            if mode_changed:
                async with self._hub_lifecycle_lock:
                    self._bump_generation_and_cancel_live_tasks()
                    if self._recovery_task is not None and not self._recovery_task.done():
                        self._recovery_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await self._recovery_task
                    self._recovery_task = None
                    self._reset_recovery_queue()
                    for task in list(self._live_tick_tasks):
                        if not task.done():
                            with contextlib.suppress(asyncio.CancelledError):
                                await task
                    self._live_tick_tasks.clear()
                    self._live_persist_worker_task = None
                    self._live_persist_busy = False
                    await self._stop_hub_locked()
                    self._last_connected_utc = None
                    self._transition_all_contracts("DISCONNECTED")
                    if prev_scanner_ids:
                        manual_only = self._explicit_contracts - prev_scanner_ids
                        self._apply_explicit_contracts_locked(
                            [(cid, None) for cid in sorted(manual_only)],
                            eff_live=new_live,
                        )
                    self._scanner_contracts.clear()
                    self._scanner_symbol_errors.clear()
                    self._last_scanner_refresh_mono = None
                    self._reset_contracts_live_mode_locked(new_live)

            resolved_scanner: dict[str, str] = {}
            scanner_errors: dict[str, str] = {}
            staged_auth_fronts: dict[str, str] = {}
            did_resolve_scanner = False
            if self._scanner_enabled and self._auth.is_connected and self._scanner_symbols:
                resolved_scanner, scanner_errors = await self._resolve_scanner_contracts_map(
                    new_live,
                    _out_auth_fronts=staged_auth_fronts,
                )
                if (
                    self._scanner_generation != expected_scanner_gen
                    or self._stopping
                    or not self._auth.is_connected
                    or self._auth.live != new_live
                ):
                    return
                did_resolve_scanner = True

            async with self._hub_lifecycle_lock:
                if (
                    self._scanner_generation != expected_scanner_gen
                    or self._stopping
                    or not self._auth.is_connected
                    or self._auth.live != new_live
                ):
                    return

                scanner_changed = False
                if did_resolve_scanner:
                    self._scanner_symbol_errors = scanner_errors
                    self._last_scanner_refresh_mono = self._mono_clock()
                    if self._scanner_enabled:
                        self._apply_staged_auth_fronts_locked(
                            eff_live=new_live,
                            staged_auth_fronts=staged_auth_fronts,
                        )
                    else:
                        self._authoritative_front_contracts.clear()
                    if self._scanner_enabled and (resolved_scanner or prev_scanner_ids):
                        manual_ids = self._explicit_contracts - prev_scanner_ids
                        merged: list[tuple[str, str | None]] = [
                            (cid, None)
                            for cid in sorted(manual_ids)
                            if cid not in resolved_scanner
                        ]
                        merged.extend((cid, sym) for cid, sym in resolved_scanner.items())
                        self._scanner_contracts = dict(resolved_scanner)
                        added_or_mode_changed, removed, _ = (
                            self._apply_explicit_contracts_locked(
                                merged,
                                eff_live=new_live,
                            )
                        )
                        scanner_changed = added_or_mode_changed or bool(removed)

                if mode_changed:
                    self._reset_contracts_live_mode_locked(new_live)
                await self._refresh_dirty_startup_active()

                if not self._contracts:
                    hub_task = getattr(self._hub, "_task", None)
                    if self._hub.is_connected or (
                        hub_task is not None and not hub_task.done()
                    ):
                        await self._stop_hub_locked()
                    self._feed_state = "DISCONNECTED"
                    self._broadcast_status()
                    if not self._running:
                        await self.start()
                    return

                if not self._running:
                    await self._hub.update_contracts(
                        list(self._contracts.keys()), live_mode=new_live
                    )
                    await self.start(_preserve_authoritative_fronts=did_resolve_scanner)
                    self._broadcast_status()
                    return

                if not self._settings.signalr_enabled:
                    if mode_changed or scanner_changed:
                        await self._hub.update_contracts(
                            list(self._contracts.keys()), live_mode=new_live
                        )
                        self._broadcast_status()
                    return

                if not self._hub.is_connected:
                    await self._hub.update_contracts(
                        list(self._contracts.keys()), live_mode=new_live
                    )
                    if not self._is_hub_blocked():
                        self._hub.start()
                    self._broadcast_status()
                    return

                token_changed = (
                    self._auth.current_token_digest is not None
                    and self._hub.connected_token_digest != self._auth.current_token_digest
                )
                if scanner_changed:
                    await self._hub.update_contracts(
                        list(self._contracts.keys()), live_mode=new_live
                    )

                if self._is_hub_blocked():
                    self._broadcast_status()
                    return

                if (
                    token_changed
                    or not scanner_changed
                    or not self._hub.is_connected
                    or self._hub.has_pending_subscriptions
                ):
                    self._bump_generation_and_cancel_live_tasks()
                    self._transition_all_contracts("RECOVERING")
                    await self._hub.trigger_reconnect()
                else:
                    await self.trigger_recovery()

    async def on_auth_disconnected(self) -> None:
        """Stop active SignalR and recovery tasks when TopstepX auth disconnects."""
        async with self._hub_lifecycle_lock:
            self._authoritative_front_contracts.clear()
            self._shutdown_authority_receipt = None
        await self.stop()

    async def disconnect_with_auth(self) -> None:
        """Disconnect TopstepX auth first, then stop SignalR/tasks under _lifecycle_tx_lock."""
        async with self._lifecycle_tx_lock:
            await self._auth.disconnect()
            await self.on_auth_disconnected()

    async def resume_feed(self, *, force_clear_uncertain: bool = False) -> dict[str, Any]:
        """Serialize manual MarketHub resume under _lifecycle_tx_lock -> _hub_lifecycle_lock."""
        async with self._lifecycle_tx_lock:
            async with self._hub_lifecycle_lock:
                if self._stopping:
                    raise FeedResumeDeniedError(
                        409,
                        "disconnect_in_progress",
                        "Cannot resume MarketHub while disconnect is in progress",
                    )
                if self._transport_unverified or getattr(
                    self._hub, "transport_unverified", False
                ):
                    raise FeedResumeDeniedError(
                        409,
                        "transport_teardown_unresolved",
                        "Previous WebSocket teardown was unresolved; clean restart required",
                    )
                if self._provider_restriction_uncertain and not force_clear_uncertain:
                    raise FeedResumeDeniedError(
                        429,
                        "provider_restriction_uncertain",
                        "Provider restriction state is uncertain; manual inspection required",
                    )

                hub_paused = bool(
                    self._provider_restriction_uncertain
                    or self._persisted_hub_paused
                    or getattr(self._hub, "hub_paused", False)
                )
                pause_reason = (
                    "provider_restriction_uncertain"
                    if self._provider_restriction_uncertain
                    else (
                        getattr(self._hub, "pause_reason", None)
                        or self._persisted_pause_reason
                    )
                )
                if not hub_paused:
                    return {
                        "resumed": False,
                        "reason": "not_paused",
                        "feed_state": self._feed_state,
                        "hub_paused": False,
                        "pause_reason": None,
                    }

                clearing_uncertain = bool(
                    force_clear_uncertain
                    and pause_reason == "provider_restriction_uncertain"
                )

                if self._hub_session_retiring is not None or (
                    hub_paused and self._hub_session_owner is not None
                ):
                    raise FeedResumeDeniedError(
                        409,
                        "transport_teardown_in_progress",
                        "WebSocket teardown is still in progress; retry after teardown completes",
                    )

                now_mono = self._mono_clock()
                cooldown_rem = 0.0
                if self._rate_limit_cooldown_until_mono is not None:
                    cooldown_rem = max(
                        cooldown_rem, self._rate_limit_cooldown_until_mono - now_mono
                    )
                hub_cd = getattr(self._hub, "cooldown_remaining_sec", 0.0)
                if isinstance(hub_cd, (int, float)):
                    cooldown_rem = max(cooldown_rem, float(hub_cd))
                if cooldown_rem > 0.0:
                    raise FeedResumeDeniedError(
                        429,
                        "provider_cooldown_active",
                        f"Provider cooldown active ({math.ceil(cooldown_rem)}s remaining)",
                    )

                if not self._auth.is_connected:
                    raise FeedResumeDeniedError(
                        409,
                        "auth_unavailable",
                        "TopstepX authentication is unavailable; connect before resuming feed",
                    )
                compute_rot = getattr(self._auth, "compute_key_rotation", None)
                if callable(compute_rot):
                    rot = compute_rot()
                    if getattr(rot, "key_rotation_enforced", False) and (
                        getattr(rot, "key_age_days", None) is None
                        or getattr(rot, "key_rotation_due", False)
                    ):
                        raise FeedResumeDeniedError(
                            409,
                            "auth_unavailable",
                            "TopstepX API key rotation is required before resuming feed",
                        )

                allowed_reasons = {"market_data_replaced_paused", "rate_limited_paused"}
                if force_clear_uncertain:
                    allowed_reasons.add("provider_restriction_uncertain")
                if pause_reason not in allowed_reasons:
                    raise FeedResumeDeniedError(
                        409,
                        pause_reason or "pause_ineligible",
                        f"Pause reason {pause_reason!r} cannot be resumed manually",
                    )

                wrote_resume_hold = False
                if pause_reason in {"rate_limited_paused", "provider_restriction_uncertain"}:
                    hold_reason = (
                        "manual_uncertain_reset"
                        if pause_reason == "provider_restriction_uncertain"
                        else "manual_resume"
                    )
                    try:
                        ok = await self._write_restriction_shielded(
                            kind="HOLD",
                            duration_sec=0.0,
                            paused=False,
                            reason=hold_reason,
                        )
                    except asyncio.CancelledError:
                        if pause_reason == "provider_restriction_uncertain":
                            self._provider_restriction_uncertain = True
                            with contextlib.suppress(BaseException):
                                await self._write_restriction_shielded(
                                    kind="PENDING",
                                    duration_sec=0.0,
                                    paused=False,
                                    reason="manual_uncertain_reset_rollback",
                                )
                            raise FeedResumeDeniedError(
                                429,
                                "provider_restriction_uncertain",
                                "Manual uncertain reset was cancelled; "
                                "provider restriction state remains uncertain",
                            ) from None
                        elif self._persisted_hub_paused:
                            with contextlib.suppress(BaseException):
                                await self._write_restriction_shielded(
                                    kind="HOLD",
                                    duration_sec=0.0,
                                    paused=True,
                                    reason="rate_limited_paused",
                                )
                        raise
                    if not ok:
                        if pause_reason == "provider_restriction_uncertain":
                            self._provider_restriction_uncertain = True
                        raise FeedResumeDeniedError(
                            429,
                            "provider_restriction_uncertain",
                            "Failed to persist resume state cleanly",
                        )
                    wrote_resume_hold = True

                async def _deny_after_resume_write(
                    status_code: int, code: str, detail: str
                ) -> FeedResumeDeniedError:
                    if wrote_resume_hold:
                        if pause_reason == "provider_restriction_uncertain":
                            self._provider_restriction_uncertain = True
                            rollback_ok = False
                            try:
                                rollback_ok = await self._write_restriction_shielded(
                                    kind="PENDING",
                                    duration_sec=0.0,
                                    paused=False,
                                    reason="manual_uncertain_reset_rollback",
                                )
                            except asyncio.CancelledError:
                                self._provider_restriction_uncertain = True
                                return FeedResumeDeniedError(
                                    429,
                                    "provider_restriction_uncertain",
                                    "Failed to roll back uncertain restriction state cleanly",
                                )
                            except Exception as rb_exc:
                                logger.warning(
                                    "Failed to roll back uncertain restriction state: %s",
                                    self._redact(str(rb_exc) or type(rb_exc).__name__),
                                )
                            if not rollback_ok:
                                return FeedResumeDeniedError(
                                    429,
                                    "provider_restriction_uncertain",
                                    "Failed to roll back uncertain restriction state cleanly",
                                )
                        else:
                            with contextlib.suppress(Exception):
                                await self._write_restriction_shielded(
                                    kind="HOLD",
                                    duration_sec=0.0,
                                    paused=True,
                                    reason="rate_limited_paused",
                                )
                    return FeedResumeDeniedError(status_code, code, detail)

                if self._stopping:
                    raise await _deny_after_resume_write(
                        409,
                        "disconnect_in_progress",
                        "Cannot resume MarketHub while disconnect is in progress",
                    )
                if self._transport_unverified or getattr(
                    self._hub, "transport_unverified", False
                ):
                    raise await _deny_after_resume_write(
                        409,
                        "transport_teardown_unresolved",
                        "Previous WebSocket teardown was unresolved; clean restart required",
                    )
                if self._hub_session_owner is not None or self._hub_session_retiring is not None:
                    raise await _deny_after_resume_write(
                        409,
                        "transport_teardown_in_progress",
                        "WebSocket teardown is still in progress; retry after teardown completes",
                    )
                if self._provider_restriction_uncertain and not clearing_uncertain:
                    raise await _deny_after_resume_write(
                        429,
                        "provider_restriction_uncertain",
                        "Provider restriction state is uncertain; manual inspection required",
                    )

                auth_connected = bool(self._auth.is_connected)
                reauth_eligible = bool(
                    getattr(self._auth, "can_retry_login", False)
                    or getattr(self._auth, "reauth_allowed", False)
                )
                if not auth_connected and not reauth_eligible:
                    raise await _deny_after_resume_write(
                        409,
                        "auth_unavailable",
                        "TopstepX authentication is unavailable; connect before resuming feed",
                    )
                if callable(compute_rot):
                    rot = compute_rot()
                    if getattr(rot, "key_rotation_enforced", False) and (
                        getattr(rot, "key_age_days", None) is None
                        or getattr(rot, "key_rotation_due", False)
                    ):
                        raise await _deny_after_resume_write(
                            409,
                            "auth_unavailable",
                            "TopstepX API key rotation is required before resuming feed",
                        )

                hub_was_paused = bool(getattr(self._hub, "hub_paused", False))
                if callable(getattr(self._hub, "resume", None)) and hub_was_paused:
                    resumed_ok = self._hub.resume()
                    if not resumed_ok:
                        barrier_reason = (
                            "transport_teardown_unresolved"
                            if getattr(self._hub, "transport_unverified", False)
                            else "disconnect_in_progress"
                            if self._stopping
                            else "hub_resume_rejected"
                        )
                        raise await _deny_after_resume_write(
                            409,
                            barrier_reason,
                            f"MarketHub resume denied ({barrier_reason})",
                        )

                if clearing_uncertain:
                    self._provider_restriction_uncertain = False
                self._persisted_hub_paused = False
                self._persisted_pause_reason = None
                self._rate_limit_cooldown_until_mono = None
                self._last_disconnect_code = None
                if (
                    self._running
                    and self._settings.signalr_enabled
                    and self._contracts
                    and not self._hub.is_connected
                    and not self._is_hub_blocked()
                ):
                    self._hub.start()
                self._broadcast_status()
                return {
                    "resumed": True,
                    "reason": "resumed",
                    "previous_pause_reason": pause_reason,
                    "feed_state": self._feed_state,
                    "hub_paused": False,
                    "pause_reason": None,
                }

    async def stop(self, *, write_clean_marker: bool = True) -> None:
        """Stop SignalR, recovery tasks, and watchdog cleanly on shutdown or disconnect."""
        self._shutdown_authority_receipt = None
        self._stopping = True
        self._running = False
        if self._hub_session_owner is not None and self._hub_session_retiring is None:
            self._hub_session_retiring = self._hub_session_owner
        self._scanner_generation += 1
        self._auth_retry_pending = False
        if self._pending_close_ack:
            self._unflushed_closes_discarded_on_stop = True

        staged_fronts: dict[tuple[str, bool, str], str] | None = None
        async with self._hub_lifecycle_lock:
            if not self._storage_unhealthy and not self._journal_unreadable:
                staged_fronts = dict(self._authoritative_front_contracts)
            self._authoritative_front_contracts.clear()

        try:
            self._bump_generation_and_cancel_live_tasks()
            await self._cancel_scanner_refresh_task()
            if self._watchdog_task is not None and not self._watchdog_task.done():
                self._watchdog_task.cancel()
                await self._await_cancelled_child(self._watchdog_task)
            self._watchdog_task = None

            if self._recovery_task is not None and not self._recovery_task.done():
                self._recovery_task.cancel()
                await self._await_cancelled_child(self._recovery_task)
            self._recovery_task = None

            for c_state in self._contracts.values():
                if c_state.recovery_task is not None and not c_state.recovery_task.done():
                    c_state.recovery_task.cancel()
                    await self._await_cancelled_child(c_state.recovery_task)
                c_state.recovery_task = None
                if (
                    c_state.persist_worker_task is not None
                    and not c_state.persist_worker_task.done()
                ):
                    c_state.persist_worker_task.cancel()
                    await self._await_cancelled_child(c_state.persist_worker_task)
                c_state.persist_worker_task = None
                c_state.persist_busy = False
                c_state.in_flight_persist_batch = ()
                c_state.corrupt_commit_pending = False
                for t in list(c_state.live_tick_tasks):
                    if not t.done():
                        t.cancel()
                        await self._await_cancelled_child(t)
                c_state.live_tick_tasks.clear()

            async with self._hub_lifecycle_lock:
                self._last_connected_utc = None
                for c_state in self._contracts.values():
                    c_state.subscribed_at_utc = None
                self._transition_all_contracts("DISCONNECTED")
                await self._stop_hub_locked()

            for task in list(self._live_tick_tasks):
                if not task.done():
                    task.cancel()
                    await self._await_cancelled_child(task)
            self._live_tick_tasks.clear()
            pending_corrupt = [t for t in self._corrupt_commit_tasks if not t.done()]
            if pending_corrupt:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*pending_corrupt, return_exceptions=True),
                        timeout=2.0,
                    )
                except TimeoutError:
                    pass
                except asyncio.CancelledError:
                    current = asyncio.current_task()
                    if current is not None and current.cancelling() > 0:
                        raise
                for task in pending_corrupt:
                    if not task.done():
                        task.cancel()
                        await self._await_cancelled_child(task)
            self._corrupt_commit_tasks.clear()
            self._global_live_persist_worker_task = None
            self._global_live_persist_busy = False
            self._global_in_flight_persist_batch = ()
            self._global_corrupt_commit_pending = False
            self._clear_stream_hold_state()

            if (
                self._quarantine_worker_task is not None
                and not self._quarantine_worker_task.done()
            ):
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._quarantine_queue.join(), timeout=0.5)
                if not self._quarantine_worker_task.done():
                    self._quarantine_worker_task.cancel()
                    await self._await_cancelled_child(self._quarantine_worker_task)
            self._quarantine_worker_task = None
            while not self._quarantine_queue.empty():
                with contextlib.suppress(asyncio.QueueEmpty):
                    self._quarantine_queue.get_nowait()
                    self._quarantine_queue.task_done()
        except BaseException:
            self._shutdown_authority_receipt = None
            raise

        current = asyncio.current_task()
        if current is not None and current.cancelling() > 0:
            self._shutdown_authority_receipt = None
            raise asyncio.CancelledError()
        self._stop_seq += 1
        if (
            staged_fronts is not None
            and not self._storage_unhealthy
            and not self._journal_unreadable
        ):
            self._shutdown_authority_receipt = ShutdownAuthorityReceipt(
                boot_id=self._boot_id,
                stop_seq=self._stop_seq,
                stop_completed=True,
                fronts=MappingProxyType(staged_fronts),
            )
        if write_clean_marker:
            await self.finalize_clean_shutdown_marker()

    def handle_hub_event(self, event: SignalREvent) -> None:
        """Handle lifecycle and tick events from SignalRMarketHub without blocking recv."""
        if isinstance(event, SignalRTeardownEvent):
            if event.session_id <= 0:
                return
            if (
                event.session_id != self._hub_session_owner
                or event.session_id != self._hub_session_retiring
                or event.session_id <= self._hub_session_last_final
            ):
                return
            self._hub_session_last_final = event.session_id
            self._hub_session_owner = None
            self._hub_session_retiring = None
            if not event.confirmed_closed:
                self._transport_unverified = True
                self._persisted_hub_paused = True
                self._persisted_pause_reason = (
                    event.pause_reason or "transport_teardown_unresolved"
                )
                self._last_disconnect_code = "transport_teardown_unresolved"
                if event.error:
                    self._last_error = self._redact(event.error)
            else:
                if event.pause_reason:
                    self._persisted_hub_paused = True
                    self._persisted_pause_reason = event.pause_reason
                    if event.pause_reason == "provider_restriction_uncertain":
                        self._provider_restriction_uncertain = True
                if event.error and not self._last_error:
                    self._last_error = self._redact(event.error)
            self._broadcast_status()
            return

        if self._stopping:
            return

        if self._transport_unverified:
            return

        is_legacy_synthetic = (
            self._hub_session_owner is None
            and self._hub_session_last_final == 0
            and not self._transport_unverified
        )
        if not is_legacy_synthetic and self._hub_session_owner is None:
            return

        if isinstance(event, SignalRConnectedEvent):
            if not is_legacy_synthetic and self._hub_session_retiring is not None:
                return
            self._hub_was_connected = True
            self._last_event_monotonic = event.connected_monotonic
            self._last_connected_utc = self._clock()
            for c_state in self._contracts.values():
                c_state.subscribed_at_utc = None
            self._last_error = None
            self._last_disconnect_code = None
            for cid in event.contracts:
                self.register_contract(cid, live_mode=event.live_mode)
            self._bump_generation_and_cancel_live_tasks()
            self._reset_recovery_queue()
            if event.pre_connect_overflow_count > 0:
                self._queue_overflow_count += event.pre_connect_overflow_count
                self._recovery_overflowed = True
                self._global_unresolved_gaps += event.pre_connect_overflow_count
                overflow_targets = list(event.pre_connect_overflow_buckets)
                if not overflow_targets:
                    fallback_ts = self._clock()
                    overflow_targets = [(cid, fallback_ts) for cid in event.contracts]
                for ovf_cid, ovf_ts in overflow_targets:
                    self._mark_overflow_bucket_gap(
                        self._contracts.get(ovf_cid),
                        contract_id=ovf_cid,
                        live_mode=event.live_mode,
                        ts_hint=ovf_ts,
                        eff_now=self._clock(),
                    )
            if self._is_rate_limit_cooldown_active():
                self._transition_all_contracts("DEGRADED")
            else:
                self._transition_all_contracts("RECOVERING")
                self._start_recovery_task()
            return

        if isinstance(event, SignalRDisconnectedEvent):
            if event.session_id > 0:
                if (
                    event.session_id != self._hub_session_owner
                    or self._hub_session_retiring is not None
                ):
                    return
                self._hub_session_retiring = self._hub_session_owner
            elif not is_legacy_synthetic:
                return

            self._last_event_monotonic = event.disconnected_monotonic
            self._last_connected_utc = None
            for c_state in self._contracts.values():
                c_state.subscribed_at_utc = None
            self._last_error = self._redact(event.reason)
            self._last_disconnect_code = event.code
            if getattr(self._hub, "hub_paused", False):
                self._persisted_hub_paused = True
                self._persisted_pause_reason = (
                    getattr(self._hub, "pause_reason", None) or self._persisted_pause_reason
                )
            self._bump_generation_and_cancel_live_tasks()
            if self._recovery_task is not None and not self._recovery_task.done():
                self._recovery_task.cancel()
            self._transition_all_contracts("DISCONNECTED")
            return

        if isinstance(event, SignalRErrorEvent):
            self._last_error = self._redact(event.message)
            return

        if isinstance(event, SignalRMalformedTickEvent):
            self._handle_malformed_signalr_tick(event)
            return

        if isinstance(event, SignalRTickEvent):
            self._last_event_monotonic = event.received_monotonic
            c_state = self._validate_tracked_tick_identity(event)
            if c_state is None:
                return
            c_state.last_event_monotonic = event.received_monotonic

            if (
                self._global_recovery_active
                or self._global_corrupt_commit_pending
                or (
                    not self._settings.per_contract_recovery_enabled
                    and (
                        self._feed_state == "RECOVERING"
                        or c_state.state == "RECOVERING"
                        or (self._hub.is_connected and c_state.state == "DISCONNECTED")
                    )
                )
            ):
                total_buffered = (
                    self._recovery_queue.qsize() + self._pending_recovery_ticks_count
                )
                if total_buffered >= self._settings.signalr_recovery_queue_maxsize:
                    self._record_recovery_overflow(c_state, tick=event)
                    return
                try:
                    self._recovery_queue.put_nowait(event)
                except asyncio.QueueFull:
                    self._record_recovery_overflow(c_state, tick=event)
                return

            if (
                c_state.corrupt_commit_pending
                or c_state.write_owner_mode != "LIVE"
                or c_state.state == "RECOVERING"
                or (self._hub.is_connected and c_state.state == "DISCONNECTED")
            ):
                c_queue = self._ensure_contract_recovery_queue(c_state)
                total_buffered = c_queue.qsize() + len(c_state.pending_recovery_ticks)
                if total_buffered >= self._settings.signalr_recovery_queue_maxsize:
                    self._record_contract_recovery_overflow(c_state, tick=event)
                    return
                try:
                    c_queue.put_nowait(event)
                except asyncio.QueueFull:
                    self._record_contract_recovery_overflow(c_state, tick=event)
                return

            if c_state.state in {"LIVE", "DEGRADED"}:
                self._ingest_live_tick_sync(event)

    def _gap_target_timeframes(self) -> tuple[str, ...]:
        if "1m" in self._recovery_timeframes:
            return ("1m",)
        return self._recovery_timeframes

    def _mark_overflow_bucket_gap(
        self,
        c_state: ContractFeedRuntime | None,
        *,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        ts_hint: float | int | None = None,
        eff_now: int | None = None,
    ) -> None:
        ref_now = eff_now if eff_now is not None else self._clock()
        eff_ts = ref_now
        if ts_hint is not None:
            raw_ts = float(ts_hint)
            if math.isfinite(raw_ts):
                floor_ts = math.floor(raw_ts)
                if DEFAULT_MIN_BAR_TIMESTAMP <= floor_ts <= ref_now + DEFAULT_MAX_FUTURE_SKEW_SEC:
                    eff_ts = floor_ts
        if c_state is not None:
            for gap_tf in self._gap_target_timeframes():
                self._record_gap_bucket(c_state, gap_tf, bucket_open_utc(eff_ts, gap_tf))
            c_state.last_error = "SignalR recovery queue overflowed"
            self._aggregator.mark_open_bucket_incomplete(
                c_state.contract_id, c_state.live_mode, eff_ts
            )
        elif contract_id:
            self._aggregator.mark_open_bucket_incomplete(
                contract_id,
                self._auth.live if live_mode is None else bool(live_mode),
                eff_ts,
            )

    @staticmethod
    def _is_rate_limit_error(exc: BaseException) -> bool:
        return isinstance(exc, UpstreamHTTPError) and exc.status_code == 429

    def _is_rate_limit_cooldown_active(self, now_mono: float | None = None) -> bool:
        until = self._rate_limit_cooldown_until_mono
        if until is None:
            return False
        eff_mono = self._mono_clock() if now_mono is None else now_mono
        if eff_mono < until:
            return True
        self._rate_limit_cooldown_until_mono = None
        return False

    @staticmethod
    def _record_gap_bucket(c_state: ContractFeedRuntime, tf: str, bucket_ts: int) -> None:
        buckets = c_state.unhealed_gap_buckets.setdefault(tf, set())
        buckets.add(bucket_ts)
        cur_min = c_state.unhealed_gap_starts.get(tf)
        c_state.unhealed_gap_starts[tf] = (
            bucket_ts if cur_min is None else min(cur_min, bucket_ts)
        )

    @staticmethod
    def _clear_healed_gap_buckets(
        c_state: ContractFeedRuntime,
        tf: str,
        healed_start_ts: int,
        healed_end_ts: int,
    ) -> bool:
        """Prune gaps in [healed_start_ts, healed_end_ts); return True if unhealed gaps remain."""
        if healed_end_ts > healed_start_ts and c_state.overflow_bucket_states:
            cur_task: asyncio.Task[Any] | None = None
            with contextlib.suppress(RuntimeError):
                cur_task = asyncio.current_task()
            for skey in list(c_state.overflow_bucket_states):
                if skey[3] == tf and healed_start_ts <= skey[4] < healed_end_ts:
                    st = c_state.overflow_bucket_states.pop(skey, None)
                    if (
                        st is not None
                        and st.retry_task is not None
                        and not st.retry_task.done()
                        and st.retry_task is not cur_task
                        and not any(
                            other_st.retry_task is st.retry_task
                            for other_st in c_state.overflow_bucket_states.values()
                        )
                    ):
                        st.retry_task.cancel()
        buckets = c_state.unhealed_gap_buckets.get(tf)
        if healed_end_ts <= healed_start_ts:
            if buckets is not None:
                return bool(buckets)
            return tf in c_state.unhealed_gap_starts
        if buckets is not None:
            remaining = {b for b in buckets if b < healed_start_ts or b >= healed_end_ts}
            if remaining:
                c_state.unhealed_gap_buckets[tf] = remaining
                c_state.unhealed_gap_starts[tf] = min(remaining)
                return True
            c_state.unhealed_gap_buckets.pop(tf, None)
            c_state.unhealed_gap_starts.pop(tf, None)
            return False
        existing = c_state.unhealed_gap_starts.get(tf)
        if existing is not None and (existing < healed_start_ts or existing >= healed_end_ts):
            return True
        c_state.unhealed_gap_starts.pop(tf, None)
        return False

    def _overflow_saturation_target_tfs(
        self, intervals: Sequence[tuple[str, int, int]]
    ) -> list[str]:
        seen: set[str] = set()
        tfs: list[str] = []
        for tf, _, _ in intervals:
            if tf not in seen:
                seen.add(tf)
                tfs.append(tf)
        for tf in sorted(self._live_managed_timeframes()):
            if tf not in seen:
                seen.add(tf)
                tfs.append(tf)
        if not tfs:
            for tf in self._gap_target_timeframes():
                if tf not in seen:
                    seen.add(tf)
                    tfs.append(tf)
        return tfs

    def _trigger_overflow_saturation_unknown_floor_sync(
        self,
        c_state: ContractFeedRuntime,
        *,
        intervals: Sequence[tuple[str, int, int]],
        ref_now: int,
        global_gen: int,
        contract_gen: int,
        episode_seq: int,
        task_name_prefix: str,
    ) -> None:
        self._latch_overflow_storage_unhealthy()
        with c_state.interior_lineage_lock:
            c_state.local_overflowed = True
            c_state.interior_lineage_epoch += 1
            c_state.recent_interior_omission_first_seen.clear()
            c_state.recent_interior_omission_confirmed.clear()
        target_tfs = self._overflow_saturation_target_tfs(intervals)
        batch_items: list[tuple[StorageDatasetKey, int, int, str | None, int, int]] = []
        target_keys: list[StorageDatasetKey] = []
        for tf in target_tfs:
            with contextlib.suppress(ValueError):
                key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
                target_keys.append(key)
                batch_items.append(
                    (key, 0, 1, c_state.root_symbol, global_gen, contract_gen)
                )
        if batch_items:
            try:
                self._journal_merge_batch_entries_sync(batch_items, kind="unknown_floor")
            except Exception as j_exc:
                logger.warning(
                    "Sync unknown_floor journal merge failed for %s: %s",
                    c_state.contract_id,
                    self._redact(str(j_exc) or type(j_exc).__name__),
                )
        if target_keys:
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop()
                for key in target_keys:
                    existing_task = self._active_unknown_floor_mirror_tasks.get(key)
                    if existing_task is not None and not existing_task.done():
                        continue
                    task = asyncio.create_task(
                        self._mirror_unknown_floor_to_sqlite(
                            c_state,
                            key,
                            global_gen=global_gen,
                            contract_gen=contract_gen,
                            episode_seq=episode_seq,
                        ),
                        name=f"{task_name_prefix}_unknown_floor_{key.contract_id}_{key.timeframe}",
                    )
                    self._active_unknown_floor_mirror_tasks[key] = task
                    self._corrupt_commit_tasks.add(task)
                    task.add_done_callback(self._on_corrupt_commit_task_done)

    async def _mirror_unknown_floor_to_sqlite(
        self,
        c_state: ContractFeedRuntime,
        key: StorageDatasetKey,
        *,
        global_gen: int,
        contract_gen: int,
        episode_seq: int,
    ) -> None:
        def _is_current() -> bool:
            return (
                not self._stopping
                and self._generation == global_gen
                and c_state.generation == contract_gen
                and c_state.overflow_episode_seq == episode_seq
            )

        try:
            with with_offload_class(PriorityClass.P0):
                for attempt_idx in range(len(_OVERFLOW_RETRY_BACKOFF_SEC) + 1):
                    if not _is_current():
                        return
                    try:
                        written = await self._await_shielded(
                            self._sqlite.add_startup_pending_fences(
                                key,
                                [(0, 1, "unknown_floor")],
                                commit_fence_guard=_is_current,
                            )
                        )
                        if written == 0 and not _is_current():
                            return
                        return
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self._latch_overflow_storage_unhealthy()
                        logger.warning(
                            "Failed to mirror unknown_floor to SQLite for %s (%s): %s",
                            key.contract_id,
                            key.timeframe,
                            self._redact(str(exc) or type(exc).__name__),
                        )
                        if attempt_idx >= len(_OVERFLOW_RETRY_BACKOFF_SEC):
                            return
                        await asyncio.sleep(_OVERFLOW_RETRY_BACKOFF_SEC[attempt_idx])
        finally:
            cur_task = asyncio.current_task()
            if self._active_unknown_floor_mirror_tasks.get(key) is cur_task:
                self._active_unknown_floor_mirror_tasks.pop(key, None)

    async def _persist_contract_overflow_corrupted_and_journal(
        self,
        c_state: ContractFeedRuntime,
        state_keys: Sequence[tuple[int, int, int, str, int]],
        *,
        global_gen: int,
        contract_gen: int,
        episode_seq: int,
        expected_bucket_episodes: Mapping[tuple[int, int, int, str, int], int] | None = None,
    ) -> None:
        exp_ep_map = dict(expected_bucket_episodes or {})

        def _is_episode_current() -> bool:
            return (
                self._generation == global_gen
                and c_state.generation == contract_gen
                and c_state.overflow_episode_seq == episode_seq
            )

        def _is_bucket_current(k: tuple[int, int, int, str, int]) -> bool:
            if not _is_episode_current():
                return False
            st_cur = c_state.overflow_bucket_states.get(k)
            if st_cur is None:
                return False
            exp_ep = exp_ep_map.get(k)
            if exp_ep is not None and st_cur.episode_id != exp_ep:
                return False
            return True

        async def _attempt_once() -> bool:
            all_resolved = True
            for skey in state_keys:
                if not _is_episode_current():
                    return True
                st = c_state.overflow_bucket_states.get(skey)
                if st is None or not _is_bucket_current(skey):
                    continue
                if st.journal_ok and st.sqlite_ok:
                    continue
                key = StorageDatasetKey(
                    "topstepx", c_state.live_mode, c_state.contract_id, st.tf
                )

                def _bucket_fence_guard(k: tuple[int, int, int, str, int] = skey) -> bool:
                    return _is_bucket_current(k)

                if not st.journal_ok:
                    try:
                        await self._journal_merge_entries(
                            key,
                            [(st.b_start, st.b_end)],
                            root_symbol=c_state.root_symbol,
                            global_gen=global_gen,
                            contract_gen=contract_gen,
                            commit_fence_guard=_bucket_fence_guard,
                        )
                        st.journal_ok = True
                    except PairedRepairAbortedError:
                        return True
                    except Exception as j_exc:
                        all_resolved = False
                        logger.warning(
                            "Overflow journal merge failed for %s (%s): %s",
                            c_state.contract_id,
                            st.tf,
                            self._redact(str(j_exc) or type(j_exc).__name__),
                        )
                if not st.sqlite_ok and _bucket_fence_guard():
                    try:
                        await self._record_coverage_locked(
                            key,
                            st.b_start,
                            st.b_end,
                            status="CORRUPTED",
                            quarantined_count=1,
                            commit_fence_guard=_bucket_fence_guard,
                        )
                        st.sqlite_ok = True
                    except PairedRepairAbortedError:
                        return True
                    except Exception as sql_exc:
                        all_resolved = False
                        logger.error(
                            "Overflow SQLite CORRUPTED write failed for %s (%s): %s",
                            c_state.contract_id,
                            st.tf,
                            self._redact(str(sql_exc) or type(sql_exc).__name__),
                        )
                if not (st.journal_ok and st.sqlite_ok):
                    all_resolved = False
            if all_resolved:
                await self._clear_overflow_latched_health_if_clean()
                return True
            self._latch_overflow_storage_unhealthy()
            self._last_error = "Overflow durable SQLite CORRUPTED write failed"
            c_state.last_error = self._last_error
            c_state.state = "DEGRADED"
            self._recompute_aggregate_state()
            self._broadcast_status()
            return False

        for skey in state_keys:
            if _is_bucket_current(skey):
                c_state.overflow_bucket_states[skey].in_flight = True
        try:
            if await _attempt_once():
                return
            for delay in _OVERFLOW_RETRY_BACKOFF_SEC:
                if not _is_episode_current():
                    return
                if not any(
                    _is_bucket_current(k)
                    and not (
                        (st := c_state.overflow_bucket_states[k]).journal_ok and st.sqlite_ok
                    )
                    for k in state_keys
                ):
                    return
                await asyncio.sleep(delay)
                if await _attempt_once():
                    return
        finally:
            cur_task: asyncio.Task[Any] | None = None
            with contextlib.suppress(RuntimeError):
                cur_task = asyncio.current_task()
            for skey in state_keys:
                st = c_state.overflow_bucket_states.get(skey)
                if st is None:
                    continue
                exp_ep = exp_ep_map.get(skey)
                if (exp_ep is None or st.episode_id == exp_ep) and (
                    cur_task is None or st.retry_task is cur_task
                ):
                    st.in_flight = False
                    st.retry_task = None

    @staticmethod
    def _resolve_overflow_timestamps(
        tick: SignalRTickEvent | None,
        eff_now: int | None,
        clock: Callable[[], int],
    ) -> tuple[int, int, float | int | None]:
        ref_now = eff_now if eff_now is not None else clock()
        eff_ts = ref_now
        ts_hint = tick.timestamp_utc_sec if tick is not None else None
        if ts_hint is not None:
            raw_ts = float(ts_hint)
            if math.isfinite(raw_ts):
                floor_ts = math.floor(raw_ts)
                if DEFAULT_MIN_BAR_TIMESTAMP <= floor_ts <= ref_now + DEFAULT_MAX_FUTURE_SKEW_SEC:
                    eff_ts = floor_ts
        return ref_now, eff_ts, ts_hint

    def _record_overflow_affected_and_persist(
        self,
        c_state: ContractFeedRuntime,
        *,
        eff_ts: int,
        ref_now: int,
        task_name_prefix: str,
        journal_log_label: str,
    ) -> None:
        overflow_intervals: list[tuple[str, int, int]] = []
        for gap_tf in self._recovery_timeframes:
            b_start, b_end = bucket_bounds(eff_ts, gap_tf, root_symbol=c_state.root_symbol)
            self._record_interval_affected(c_state, gap_tf, b_start, b_end)
            # Only closed buckets (b_end <= ref_now) or native 1m (sync crash-safety
            # journal, closes within <=60s) need durable CORRUPTED + journal fences;
            # still-open HTF buckets reseed cleanly from 1m bars on recovery.
            if b_end <= ref_now or gap_tf == "1m":
                overflow_intervals.append((gap_tf, b_start, b_end))
        if not overflow_intervals:
            return
        g_gen = self._generation
        c_gen = c_state.generation
        ep_seq = c_state.overflow_episode_seq
        new_state_keys: list[tuple[int, int, int, str, int]] = []
        rearm_state_keys: list[tuple[int, int, int, str, int]] = []
        saturated = False
        for tf, b_start, b_end in overflow_intervals:
            skey = (g_gen, c_gen, ep_seq, tf, b_start)
            if (existing_st := c_state.overflow_bucket_states.get(skey)) is not None:
                if (
                    not (existing_st.journal_ok and existing_st.sqlite_ok)
                    and not existing_st.in_flight
                    and (existing_st.retry_task is None or existing_st.retry_task.done())
                ):
                    rearm_state_keys.append(skey)
                continue
            if len(c_state.overflow_bucket_states) >= _MAX_OVERFLOW_BUCKET_STATES:
                resolved_keys = [
                    (k, st)
                    for k, st in c_state.overflow_bucket_states.items()
                    if st.journal_ok and st.sqlite_ok and not st.in_flight
                ]
                if resolved_keys:
                    evict_k, _ = min(resolved_keys, key=lambda item: item[1].b_end)
                    c_state.overflow_bucket_states.pop(evict_k, None)
                else:
                    saturated = True
                    break
            c_state.next_bucket_episode_seq += 1
            c_state.overflow_bucket_states[skey] = OverflowBucketState(
                tf=tf,
                b_start=b_start,
                b_end=b_end,
                episode_id=c_state.next_bucket_episode_seq,
            )
            new_state_keys.append(skey)
        if new_state_keys or rearm_state_keys:
            self._overflow_latch_epoch += 1

        unresolved_count = sum(
            1
            for st in c_state.overflow_bucket_states.values()
            if not (st.journal_ok and st.sqlite_ok)
        )
        needs_initial_floor_arm = False
        if not saturated and unresolved_count >= _MAX_OVERFLOW_BUCKET_STATES:
            target_tfs = self._overflow_saturation_target_tfs(overflow_intervals)
            for tf in target_tfs:
                with contextlib.suppress(ValueError):
                    s_key = StorageDatasetKey(
                        "topstepx", c_state.live_mode, c_state.contract_id, tf
                    )
                    if not self._has_unknown_floor_in_journal_for_stream(s_key):
                        needs_initial_floor_arm = True
                        break
        if new_state_keys or rearm_state_keys or saturated or needs_initial_floor_arm:
            if not (new_state_keys or rearm_state_keys):
                self._overflow_latch_epoch += 1
        if saturated or needs_initial_floor_arm:
            self._trigger_overflow_saturation_unknown_floor_sync(
                c_state,
                intervals=overflow_intervals,
                ref_now=ref_now,
                global_gen=g_gen,
                contract_gen=c_gen,
                episode_seq=ep_seq,
                task_name_prefix=task_name_prefix,
            )

        dispatch_keys = [*new_state_keys, *rearm_state_keys]
        if not dispatch_keys:
            return

        journal_needed_keys = [
            k for k in dispatch_keys if not c_state.overflow_bucket_states[k].journal_ok
        ]
        if journal_needed_keys:
            try:
                self._journal_merge_batch_entries_sync(
                    [
                        (
                            StorageDatasetKey(
                                "topstepx",
                                c_state.live_mode,
                                c_state.contract_id,
                                c_state.overflow_bucket_states[k].tf,
                            ),
                            c_state.overflow_bucket_states[k].b_start,
                            c_state.overflow_bucket_states[k].b_end,
                            c_state.root_symbol,
                            g_gen,
                            c_gen,
                        )
                        for k in journal_needed_keys
                    ]
                )
                for k in journal_needed_keys:
                    c_state.overflow_bucket_states[k].journal_ok = True
            except Exception as j_exc:
                self._latch_overflow_storage_unhealthy()
                logger.warning(
                    "%s for %s: %s",
                    journal_log_label,
                    c_state.contract_id,
                    self._redact(str(j_exc) or type(j_exc).__name__),
                )

        task_keys = [
            k
            for k in dispatch_keys
            if not (st := c_state.overflow_bucket_states[k]).in_flight
            and (st.retry_task is None or st.retry_task.done())
        ]
        if task_keys:
            bucket_episodes = {
                k: c_state.overflow_bucket_states[k].episode_id for k in task_keys
            }
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop()
                task = asyncio.create_task(
                    self._persist_contract_overflow_corrupted_and_journal(
                        c_state,
                        tuple(task_keys),
                        global_gen=g_gen,
                        contract_gen=c_gen,
                        episode_seq=ep_seq,
                        expected_bucket_episodes=bucket_episodes,
                    ),
                    name=f"{task_name_prefix}_{c_state.contract_id}",
                )
                for k in task_keys:
                    c_state.overflow_bucket_states[k].retry_task = task
                self._corrupt_commit_tasks.add(task)
                task.add_done_callback(self._on_corrupt_commit_task_done)

    def _record_contract_recovery_overflow(
        self,
        c_state: ContractFeedRuntime,
        *,
        tick: SignalRTickEvent | None = None,
        eff_now: int | None = None,
    ) -> None:
        self._queue_overflow_count += 1
        with c_state.interior_lineage_lock:
            c_state.local_overflowed = True
            c_state.interior_lineage_epoch += 1
            c_state.recent_interior_omission_first_seen.clear()
            c_state.recent_interior_omission_confirmed.clear()
        c_state.unresolved_gaps += 1
        ref_now, eff_ts, ts_hint = self._resolve_overflow_timestamps(tick, eff_now, self._clock)
        self._mark_overflow_bucket_gap(
            c_state,
            contract_id=tick.contract_id if tick is not None else None,
            live_mode=tick.live_mode if tick is not None else None,
            ts_hint=ts_hint,
            eff_now=eff_now,
        )
        self._record_overflow_affected_and_persist(
            c_state,
            eff_ts=eff_ts,
            ref_now=ref_now,
            task_name_prefix="live_recovery_overflow_corrupt",
            journal_log_label="Sync overflow journal merge failed",
        )
        self._broadcast_status()

    def _record_recovery_overflow(
        self,
        c_state: ContractFeedRuntime | None,
        *,
        tick: SignalRTickEvent | None = None,
        eff_now: int | None = None,
    ) -> None:
        self._queue_overflow_count += 1
        if (
            self._global_recovery_active
            or not self._settings.per_contract_recovery_enabled
            or c_state is None
        ):
            self._recovery_overflowed = True
        if c_state is not None:
            with c_state.interior_lineage_lock:
                c_state.local_overflowed = True
                c_state.interior_lineage_epoch += 1
                c_state.recent_interior_omission_first_seen.clear()
                c_state.recent_interior_omission_confirmed.clear()
            c_state.unresolved_gaps += 1
            ref_now, eff_ts, _ = self._resolve_overflow_timestamps(tick, eff_now, self._clock)
            self._record_overflow_affected_and_persist(
                c_state,
                eff_ts=eff_ts,
                ref_now=ref_now,
                task_name_prefix="live_global_overflow_corrupt",
                journal_log_label="Sync recovery overflow journal merge failed",
            )
        else:
            self._global_unresolved_gaps += 1
        self._mark_overflow_bucket_gap(
            c_state,
            contract_id=tick.contract_id if tick is not None else None,
            live_mode=tick.live_mode if tick is not None else None,
            ts_hint=tick.timestamp_utc_sec if tick is not None else None,
            eff_now=eff_now,
        )
        self._broadcast_status()

    def _validate_tracked_tick_identity(
        self,
        event: SignalRTickEvent,
    ) -> ContractFeedRuntime | None:
        cid = event.contract_id.strip().upper() if isinstance(event.contract_id, str) else ""
        c_state = self._contracts.get(cid) if cid else None
        if c_state is not None and event.live_mode == c_state.live_mode:
            return c_state
        self._quarantine_untracked_or_mismatched_tick(event, cid=cid, c_state=c_state)
        return None

    def _quarantine_untracked_or_mismatched_tick(
        self,
        event: SignalRTickEvent,
        *,
        cid: str,
        c_state: ContractFeedRuntime | None,
    ) -> None:
        clock_now = self._clock()
        raw_ts = event.timestamp_utc_sec
        if (
            not isinstance(raw_ts, bool)
            and isinstance(raw_ts, (int, float))
            and math.isfinite(float(raw_ts))
        ):
            ts_floor = math.floor(float(raw_ts))
            if DEFAULT_MIN_BAR_TIMESTAMP <= ts_floor <= clock_now + DEFAULT_MAX_FUTURE_SKEW_SEC:
                eff_ts = ts_floor
                safe_bar_time: int | None = eff_ts
            else:
                eff_ts = clock_now
                safe_bar_time = None
        else:
            eff_ts = clock_now
            safe_bar_time = None

        primary_tf = self._gap_target_timeframes()[0]
        primary_open = bucket_open_utc(eff_ts, primary_tf)
        issue_code = "mismatched_live_mode" if c_state is not None else "untracked_contract"
        if c_state is not None:
            reason = (
                f"Mismatched live_mode {event.live_mode!r} for active contract {cid} "
                f"(expected {c_state.live_mode!r})"
            )
        else:
            reason = f"Untracked SignalR contract_id {cid or event.contract_id!r}"

        try:
            key = StorageDatasetKey("topstepx", bool(event.live_mode), cid, primary_tf)
        except ValueError:
            fallback_cid = next(iter(self._contracts), "UNKNOWN")
            key = StorageDatasetKey("topstepx", bool(event.live_mode), fallback_cid, primary_tf)

        raw_summary = (
            f"{{'contract_id': {event.contract_id!r}, 'live_mode': {event.live_mode!r}, "
            f"'target': {event.source_target!r}, 'ts': {event.timestamp_utc_sec!r}, "
            f"'price': {event.price!r}, 'volume': {event.volume!r}}}"
        )
        item = (
            key,
            safe_bar_time,
            primary_open,
            issue_code,
            self._redact(reason),
            self._redact(raw_summary),
            self._generation,
            0,
        )
        try:
            self._quarantine_queue.put_nowait(item)
        except asyncio.QueueFull:
            self._queue_overflow_count += 1
            self._global_unresolved_gaps += 1
        self._ensure_quarantine_worker()

    def _handle_rejected_live_tick(
        self,
        event: SignalRTickEvent,
        *,
        reason: str,
    ) -> None:
        is_ts_issue = "timestamp" in reason.lower()
        bar_time: int | None = None if is_ts_issue else int(event.timestamp_utc_sec)
        raw_summary = (
            f"{{'target': {event.source_target!r}, 'ts': {event.timestamp_utc_sec!r}, "
            f"'price': {event.price!r}, 'volume': {event.volume!r}}}"
        )
        self._handle_malformed_signalr_tick(
            SignalRMalformedTickEvent(
                contract_id=event.contract_id,
                live_mode=event.live_mode,
                reason=reason,
                issue_code="invalid_timestamp" if is_ts_issue else "invalid_tick",
                raw_summary=raw_summary,
                bar_time=bar_time,
                received_monotonic=event.received_monotonic,
            )
        )

    def _handle_malformed_signalr_tick(self, event: SignalRMalformedTickEvent) -> None:
        if self._stopping:
            return
        raw_cid = (
            event.contract_id.strip().upper()
            if isinstance(event.contract_id, str) and event.contract_id.strip()
            else None
        )
        cid = raw_cid or next(iter(self._contracts), None)
        c_state = self._contracts.get(cid) if cid else None

        clock_now = self._clock()
        raw_bt = event.bar_time
        if (
            raw_bt is not None
            and not isinstance(raw_bt, bool)
            and DEFAULT_MIN_BAR_TIMESTAMP <= raw_bt <= clock_now + DEFAULT_MAX_FUTURE_SKEW_SEC
        ):
            eff_ts = int(raw_bt)
            safe_bar_time: int | None = eff_ts
        else:
            eff_ts = clock_now
            safe_bar_time = None
        gap_tfs = self._gap_target_timeframes()
        primary_tf = gap_tfs[0]
        primary_open = bucket_open_utc(eff_ts, primary_tf)
        redacted_reason = self._redact(event.reason)

        if c_state is not None and cid is not None and event.live_mode != c_state.live_mode:
            item = (
                StorageDatasetKey("topstepx", bool(event.live_mode), cid, primary_tf),
                safe_bar_time,
                primary_open,
                event.issue_code,
                redacted_reason,
                self._redact(event.raw_summary),
                self._generation,
                0,
            )
            try:
                self._quarantine_queue.put_nowait(item)
            except asyncio.QueueFull:
                self._queue_overflow_count += 1
                self._global_unresolved_gaps += 1
            self._ensure_quarantine_worker()
            return

        prev_feed_state = self._feed_state
        self._last_event_monotonic = event.received_monotonic
        self._last_error = redacted_reason
        live_mode = c_state.live_mode if c_state is not None else event.live_mode
        if c_state is not None:
            c_state.unresolved_gaps += 1
            c_state.last_error = redacted_reason
            for gap_tf in gap_tfs:
                self._record_gap_bucket(c_state, gap_tf, bucket_open_utc(eff_ts, gap_tf))
            if c_state.state != "RECOVERING":
                c_state.state = "DEGRADED"
        else:
            self._global_unresolved_gaps += 1

        if cid:
            if c_state is not None:
                self._aggregator.mark_open_bucket_incomplete(cid, live_mode, eff_ts)
            try:
                key = StorageDatasetKey("topstepx", live_mode, cid, primary_tf)
            except ValueError:
                fallback_cid = next(iter(self._contracts), "UNKNOWN")
                key = StorageDatasetKey("topstepx", live_mode, fallback_cid, primary_tf)
            queued_heal_seq = c_state.coverage_heal_seq if c_state is not None else 0
            item = (
                key,
                safe_bar_time,
                primary_open,
                event.issue_code,
                redacted_reason,
                self._redact(event.raw_summary),
                self._generation,
                queued_heal_seq,
            )
            try:
                self._quarantine_queue.put_nowait(item)
            except asyncio.QueueFull:
                self._queue_overflow_count += 1
                if c_state is not None:
                    c_state.unresolved_gaps += 1
                else:
                    self._global_unresolved_gaps += 1
            self._ensure_quarantine_worker()

        self._recompute_aggregate_state()
        self._mark_degraded_timestamp(prev_feed_state)
        self._broadcast_status()

    def _ensure_quarantine_worker(self) -> None:
        if self._quarantine_worker_task is None or self._quarantine_worker_task.done():
            self._quarantine_worker_task = asyncio.create_task(
                self._quarantine_worker_loop(),
                name="live_feed_quarantine_worker",
            )

    async def _quarantine_worker_loop(self) -> None:
        with with_offload_class(PriorityClass.P0):
            while True:
                item = await self._quarantine_queue.get()
                try:
                    (
                        key,
                        bar_time,
                        bar_open_1m,
                        issue_code,
                        detail,
                        raw_summary,
                        queued_gen,
                        queued_heal_seq,
                    ) = item
                    await self._quarantine_malformed_tick(
                        key=key,
                        bar_time=bar_time,
                        bar_open_1m=bar_open_1m,
                        issue_code=issue_code,
                        detail=detail,
                        raw_summary=raw_summary,
                        queued_gen=queued_gen,
                        queued_heal_seq=queued_heal_seq,
                    )
                finally:
                    self._quarantine_queue.task_done()

    async def _quarantine_malformed_tick(
        self,
        *,
        key: StorageDatasetKey,
        bar_time: int | None,
        bar_open_1m: int,
        issue_code: str,
        detail: str,
        raw_summary: str,
        queued_gen: int,
        queued_heal_seq: int,
    ) -> None:
        try:
            c_state = self._contracts.get(key.contract_id)
            matched_state = (
                c_state
                if c_state is not None and c_state.live_mode == key.live_mode
                else None
            )
            root_sym = (
                matched_state.root_symbol
                if matched_state is not None
                else infer_root_symbol(key.contract_id)
            )
            _, bar_end = bucket_bounds(bar_open_1m, key.timeframe, root_symbol=root_sym)
            await self._sqlite.record_quality_issues(
                key,
                [
                    QualityIssueInput(
                        bar_time=bar_time,
                        interval_start=bar_open_1m,
                        interval_end=bar_end,
                        issue_code=issue_code,
                        detail=detail,
                        raw_payload=raw_summary[:2048],
                    )
                ],
            )
            async with self._coverage_write_lock:
                c_state = self._contracts.get(key.contract_id)
                matched_state = (
                    c_state
                    if c_state is not None and c_state.live_mode == key.live_mode
                    else None
                )
                is_stale_gen = queued_gen != self._generation
                healed_since_queue = (
                    is_stale_gen
                    or matched_state is None
                    or matched_state.coverage_heal_seq != queued_heal_seq
                )
                skip_corrupted_coverage = matched_state is None
                if not skip_corrupted_coverage and healed_since_queue:
                    tf_buckets = (
                        matched_state.unhealed_gap_buckets.get(key.timeframe, set())
                        if matched_state is not None
                        else set()
                    )
                    gap_tf = (
                        matched_state.unhealed_gap_starts.get(key.timeframe)
                        if matched_state is not None
                        else None
                    )
                    still_unhealed = matched_state is not None and (
                        bar_open_1m in tf_buckets or (gap_tf is not None and gap_tf <= bar_open_1m)
                    )
                    contract_healed = matched_state is not None and (
                        matched_state.state == "LIVE" or not still_unhealed
                    )
                    if contract_healed or await self._await_shielded(
                        self._sqlite.is_interval_complete(key, bar_open_1m, bar_end)
                    ):
                        skip_corrupted_coverage = True
                if not skip_corrupted_coverage:
                    await self._await_shielded(
                        self._sqlite.commit_quarantine_rule_a(
                            key,
                            bar_open_1m,
                            bar_end,
                            quarantined_count=1,
                            skip_if_complete=healed_since_queue,
                        )
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Failed to persist SignalR tick quarantine: %s", self._redact(str(exc)))

    def _clear_stream_hold_state(
        self,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> None:
        if contract_id is None:
            self._pending_close_ack.clear()
            self._held_successor_open.clear()
            return
        cid = contract_id.strip().upper()
        for skey in list(self._pending_close_ack):
            if skey[0] == cid and (live_mode is None or skey[1] == bool(live_mode)):
                self._pending_close_ack.pop(skey, None)
        for skey in list(self._held_successor_open):
            if skey[0] == cid and (live_mode is None or skey[1] == bool(live_mode)):
                self._held_successor_open.pop(skey, None)

    def _is_stream_held(self, skey: tuple[str, bool, str]) -> bool:
        cid, live_mode, tf = skey
        return bool(
            self._pending_close_ack.get(skey)
            or self._aggregator.has_grace_open_bar(cid, live_mode, tf)
        )

    def _hold_successor_open(self, bar_evt: AggregatedBarEvent) -> None:
        skey = (bar_evt.contract_id, bar_evt.live_mode, bar_evt.timeframe)
        active_open = self._aggregator.get_open_bar(*skey)
        if active_open is None:
            self._held_successor_open.pop(skey, None)
            return
        last_closed = self._aggregator.get_last_closed_time(*skey)
        if last_closed is not None and active_open.time <= last_closed:
            self._held_successor_open.pop(skey, None)
            return
        if bar_evt.bar.time != active_open.time:
            bar_evt = AggregatedBarEvent(
                contract_id=bar_evt.contract_id,
                live_mode=bar_evt.live_mode,
                timeframe=bar_evt.timeframe,
                bar=active_open,
                is_recovered_historical=False,
                root_symbol=bar_evt.root_symbol,
            )
        self._held_successor_open[skey] = bar_evt

    def _release_ready_held_opens(
        self,
        *,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        expected_gen: int | None = None,
        closed_times_by_stream: dict[tuple[str, bool, str], int] | None = None,
    ) -> None:
        ready_keys = [
            skey
            for skey in list(self._held_successor_open)
            if (contract_id is None or skey[0] == contract_id)
            and (live_mode is None or skey[1] == bool(live_mode))
            and not self._is_stream_held(skey)
        ]
        if not ready_keys:
            return
        ready_keys.sort(key=lambda k: -timeframe_seconds(k[2]))
        for skey in ready_keys:
            self._ensure_generation(expected_gen)
            held_evt = self._held_successor_open.pop(skey, None)
            if held_evt is None:
                continue
            active_open = self._aggregator.get_open_bar(skey[0], skey[1], skey[2])
            if active_open is None:
                continue
            last_closed = self._aggregator.get_last_closed_time(skey[0], skey[1], skey[2])
            batch_closed = (
                closed_times_by_stream.get(skey)
                if closed_times_by_stream is not None
                else None
            )
            cutoff = max(
                (t for t in (last_closed, batch_closed) if t is not None),
                default=None,
            )
            if cutoff is not None and active_open.time <= cutoff:
                continue
            release_evt = AggregatedBarEvent(
                contract_id=held_evt.contract_id,
                live_mode=held_evt.live_mode,
                timeframe=held_evt.timeframe,
                bar=active_open,
                is_recovered_historical=False,
                root_symbol=held_evt.root_symbol,
            )
            if self._broadcaster is not None:
                self._broadcaster.publish_bar(release_evt)

    def _bump_contract_generation_and_cancel_live_tasks(
        self,
        c_state: ContractFeedRuntime,
        *,
        cancel_recovery: bool = True,
    ) -> tuple[int, int]:
        queued_closes = [
            item for item in c_state.persist_queue if item.bar_evt.bar.is_closed
        ]
        if self._stopping and (queued_closes or c_state.in_flight_persist_batch):
            self._unflushed_closes_discarded_on_stop = True
        self._record_pending_closes_to_affected(c_state, queued_closes)
        self._record_pending_closes_to_affected(
            c_state,
            [
                _LivePersistItem(
                    gen=self._generation,
                    contract_gen=c_state.generation,
                    now_utc=0,
                    broadcast=False,
                    bar_evt=evt,
                )
                for evt in c_state.in_flight_persist_batch
            ],
        )
        c_state.persist_queue.clear()
        c_state.persist_pending_open.clear()
        c_state.in_flight_persist_batch = ()
        for skey in list(self._live_pending_open):
            if skey[0] == c_state.contract_id and skey[1] == c_state.live_mode:
                self._live_pending_open.pop(skey, None)
        self._clear_stream_hold_state(c_state.contract_id, c_state.live_mode)
        c_state.generation += 1
        c_state.overflow_episode_seq += 1
        for st in c_state.overflow_bucket_states.values():
            if st.retry_task is not None and not st.retry_task.done():
                st.retry_task.cancel()
        c_state.overflow_bucket_states.clear()
        c_state.active_owner_gen = (self._generation, c_state.generation)
        if self._has_prior_writers(c_state, (self._generation, c_state.generation)):
            c_state.write_owner_mode = "DRAINING_OLD"
        if (
            c_state.persist_worker_task is not None
            and not c_state.persist_worker_task.done()
        ):
            c_state.persist_worker_task.cancel()
        for task in list(c_state.live_tick_tasks):
            if not task.done():
                task.cancel()
        cur_task: asyncio.Task[Any] | None = None
        with contextlib.suppress(RuntimeError):
            cur_task = asyncio.current_task()
        if (
            cancel_recovery
            and c_state.recovery_task is not None
            and not c_state.recovery_task.done()
            and c_state.recovery_task is not cur_task
        ):
            c_state.recovery_task.cancel()
        return self._generation, c_state.generation

    def _bump_generation_and_cancel_live_tasks(self) -> int:
        self._generation += 1
        for c_state in self._contracts.values():
            with c_state.interior_lineage_lock:
                c_state.recent_interior_omission_first_seen.clear()
                c_state.recent_interior_omission_confirmed.clear()
        pending_closed: dict[
            str, tuple[ContractFeedRuntime, list[_LivePersistItem | AggregatedBarEvent]]
        ] = {}
        for item in self._global_live_persist_queue:
            if not item.bar_evt.bar.is_closed:
                continue
            ev_c = self._contracts.get(item.bar_evt.contract_id)
            if ev_c is not None and ev_c.live_mode == item.bar_evt.live_mode:
                entry = pending_closed.setdefault(ev_c.contract_id, (ev_c, []))
                entry[1].append(item)
        for bar_evt in self._global_in_flight_persist_batch:
            if not bar_evt.bar.is_closed:
                continue
            ev_c = self._contracts.get(bar_evt.contract_id)
            if ev_c is not None and ev_c.live_mode == bar_evt.live_mode:
                entry = pending_closed.setdefault(ev_c.contract_id, (ev_c, []))
                entry[1].append(bar_evt)
        for ev_c, evts in pending_closed.values():
            self._record_pending_closes_to_affected(ev_c, evts)
        if self._stopping and (
            any(item.bar_evt.bar.is_closed for item in self._global_live_persist_queue)
            or self._global_in_flight_persist_batch
        ):
            self._unflushed_closes_discarded_on_stop = True
        self._global_live_persist_queue.clear()
        self._live_pending_open.clear()
        self._global_in_flight_persist_batch = ()
        self._clear_stream_hold_state()
        if (
            self._global_live_persist_worker_task is not None
            and not self._global_live_persist_worker_task.done()
        ):
            self._global_live_persist_worker_task.cancel()
        for task in list(self._live_tick_tasks):
            if not task.done():
                task.cancel()
        for c_state in self._contracts.values():
            self._bump_contract_generation_and_cancel_live_tasks(
                c_state, cancel_recovery=False
            )
        return self._generation

    def _recalc_pending_recovery_count(self) -> int:
        self._pending_recovery_ticks_count = sum(
            len(ticks) for ticks in self._pending_by_contract.values()
        )
        return self._pending_recovery_ticks_count

    def _consume_pending_contract_ticks(
        self,
        cid: str,
        count: int | None = None,
    ) -> list[SignalRTickEvent]:
        bucket = self._pending_by_contract.get(cid)
        if not bucket:
            self._pending_by_contract.pop(cid, None)
            self._recalc_pending_recovery_count()
            return []
        if count is None:
            consumed = self._pending_by_contract.pop(cid, [])
        else:
            consumed = list(bucket[:count])
            del bucket[:count]
            if not bucket:
                self._pending_by_contract.pop(cid, None)
        for tick_evt in consumed:
            self._replayed_tick_tfs.pop(id(tick_evt), None)
        self._recalc_pending_recovery_count()
        return consumed

    def _reset_recovery_queue(self) -> None:
        self._recovery_queue = asyncio.Queue(
            maxsize=self._settings.signalr_recovery_queue_maxsize
        )
        self._recovery_overflowed = False
        self._pending_by_contract.clear()
        self._replayed_tick_tfs.clear()
        self._pending_recovery_ticks_count = 0

    def _start_recovery_task(
        self,
        *,
        now_utc: int | None = None,
        respect_cooldown: bool = True,
    ) -> asyncio.Task[None] | None:
        if respect_cooldown and self._is_rate_limit_cooldown_active():
            return None
        if self._recovery_task is not None and not self._recovery_task.done():
            self._recovery_task.cancel()
        self._recovery_task = asyncio.create_task(
            self._run_recovery(now_utc=now_utc),
            name="live-feed-recovery",
        )
        return self._recovery_task

    async def trigger_recovery(self, *, now_utc: int | None = None) -> None:
        """Manually trigger RECOVERING reconciliation and await completion."""
        self._bump_generation_and_cancel_live_tasks()
        self._recovery_overflowed = False
        self._transition_all_contracts("RECOVERING")
        task = self._start_recovery_task(now_utc=now_utc, respect_cooldown=False)
        if task is not None:
            await task

    def _transfer_global_tick_to_contract_queue(
        self,
        tick_evt: SignalRTickEvent,
    ) -> bool:
        """Route one global-recovery tick to its contract-scoped queue, moving replay masks."""
        mask = self._replayed_tick_tfs.pop(id(tick_evt), None)
        t_state = self._validate_tracked_tick_identity(tick_evt)
        if t_state is None:
            return False
        c_q = self._ensure_contract_recovery_queue(t_state)
        total_buffered = c_q.qsize() + len(t_state.pending_recovery_ticks)
        if total_buffered >= self._settings.signalr_recovery_queue_maxsize:
            t_state.replayed_tick_tfs.pop(id(tick_evt), None)
            self._record_contract_recovery_overflow(t_state, tick=tick_evt)
            if self._global_recovery_active:
                self._recovery_overflowed = True
            return False
        try:
            c_q.put_nowait(tick_evt)
        except asyncio.QueueFull:
            t_state.replayed_tick_tfs.pop(id(tick_evt), None)
            self._record_contract_recovery_overflow(t_state, tick=tick_evt)
            if self._global_recovery_active:
                self._recovery_overflowed = True
            return False
        if mask:
            t_state.replayed_tick_tfs.setdefault(id(tick_evt), set()).update(mask)
        return True

    def _drain_into_contract_buckets(
        self,
        pending_by_contract: dict[str, list[SignalRTickEvent]],
        *,
        skip_contract_ids: Collection[str] | None = None,
    ) -> None:
        skip_cids = {str(cid).strip().upper() for cid in skip_contract_ids or ()}
        while True:
            try:
                evt = self._recovery_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            c_state = self._validate_tracked_tick_identity(evt)
            if c_state is None:
                self._replayed_tick_tfs.pop(id(evt), None)
                continue
            if c_state.write_owner_mode == "DRAINING_OLD" or c_state.contract_id in skip_cids:
                self._transfer_global_tick_to_contract_queue(evt)
                continue
            if (
                self._pending_recovery_ticks_count
                >= self._settings.signalr_recovery_queue_maxsize
            ):
                self._record_recovery_overflow(c_state, tick=evt)
                continue
            pending_by_contract.setdefault(c_state.contract_id, []).append(evt)
            self._pending_recovery_ticks_count += 1
        for c_state in self._contracts.values():
            if c_state.write_owner_mode == "DRAINING_OLD" or c_state.contract_id in skip_cids:
                continue
            c_queue = c_state.recovery_queue
            if c_queue is None:
                continue
            while True:
                try:
                    evt = c_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                c_mask = c_state.replayed_tick_tfs.pop(id(evt), None)
                validated = self._validate_tracked_tick_identity(evt)
                if validated is None:
                    continue
                if (
                    self._pending_recovery_ticks_count
                    >= self._settings.signalr_recovery_queue_maxsize
                ):
                    self._record_recovery_overflow(validated, tick=evt)
                    continue
                if c_mask:
                    self._replayed_tick_tfs.setdefault(id(evt), set()).update(c_mask)
                pending_by_contract.setdefault(validated.contract_id, []).append(evt)
                self._pending_recovery_ticks_count += 1

    def _effective_last_activity_monotonic(self) -> float | None:
        candidates = [
            t
            for t in (self._last_event_monotonic, self._hub.last_event_monotonic)
            if t is not None
        ]
        return max(candidates) if candidates else None

    async def _emit_signal(
        self,
        event: AggregatedBarEvent,
        tag: str | None,
    ) -> None:
        if self._on_bar_signal is not None:
            res = self._on_bar_signal(event, tag)
            if inspect.isawaitable(res):
                await res

    def _validate_rest_bars(
        self,
        raw_bars: Sequence[Any],
        *,
        key: StorageDatasetKey,
        tf: str,
        eff_now: int,
        eff_root: str | None,
        interval_start: int,
        interval_end: int,
        normalize_historical_1d_midnight: bool = False,
    ) -> tuple[list[OHLCVBar], list[QualityIssueInput]]:
        valid_bars: list[OHLCVBar] = []
        issues: list[QualityIssueInput] = []
        max_ts = eff_now + DEFAULT_MAX_FUTURE_SKEW_SEC
        open_1d_start: int | None = None
        open_1d_end: int | None = None
        raw_root = eff_root or infer_root_symbol(key.contract_id) or ""
        eff_root_norm = raw_root.strip().upper() or None
        is_1d_midnight_norm_eligible = (
            tf == "1d"
            and _is_utc_midnight_1d_normalization_eligible(
                provider=key.provider,
                live_mode=key.live_mode,
                eff_root=eff_root_norm,
            )
        )
        seen_1d_by_open: dict[int, OHLCVBar] = {}
        conflicted_1d_opens: set[int] = set()
        if tf == "1d":
            cand_start, cand_end = bucket_bounds(eff_now, "1d", root_symbol=eff_root_norm)
            if not is_bar_closed(cand_start, "1d", eff_now, root_symbol=eff_root_norm):
                open_1d_start = cand_start
                open_1d_end = cand_end

        for raw in raw_bars:
            if not isinstance(raw, dict):
                val = validate_ohlcv_bar(raw, is_closed=False, now_utc=eff_now)
                issues.append(
                    QualityIssueInput(
                        bar_time=None,
                        interval_start=interval_start,
                        interval_end=interval_end,
                        issue_code=val.issue_code or "invalid_record",
                        detail=self._redact(val.issue_detail or "Invalid recovery bar record"),
                        raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                    )
                )
                continue

            parsed = parse_topstep_bar(raw)
            bar_ts = extract_raw_bar_timestamp(parsed)
            if (
                open_1d_start is not None
                and open_1d_end is not None
                and isinstance(bar_ts, int)
                and not isinstance(bar_ts, bool)
                and DEFAULT_MIN_BAR_TIMESTAMP <= bar_ts
                and open_1d_start <= bar_ts < open_1d_end
                and (
                    (bar_ts == open_1d_start and bar_ts <= max_ts)
                    or (
                        is_1d_midnight_norm_eligible
                        and bar_ts % 86400 == 0
                        and bucket_open_utc(bar_ts, "1d") == open_1d_start
                        and open_1d_start <= max_ts
                    )
                )
            ):
                if (
                    get_session_schedule(
                        session_trading_date(open_1d_start), root_symbol=eff_root_norm
                    ).close_utc
                    is None
                ):
                    issues.append(
                        QualityIssueInput(
                            bar_time=bar_ts,
                            interval_start=interval_start,
                            interval_end=interval_end,
                            issue_code="unaligned_bar_timestamp",
                            detail=self._redact(
                                f"Forming daily bar {bar_ts} maps to closed session {open_1d_start}"
                            ),
                            raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                        )
                    )
                    continue
                parsed_for_val = dict(parsed)
                parsed_for_val["time"] = open_1d_start
                bar_closed = False
            elif (
                normalize_historical_1d_midnight
                and is_1d_midnight_norm_eligible
                and isinstance(bar_ts, int)
                and not isinstance(bar_ts, bool)
                and DEFAULT_MIN_BAR_TIMESTAMP <= bar_ts <= max_ts
                and bar_ts % 86400 == 0
            ):
                norm_open = bucket_open_utc(bar_ts, "1d")
                if (
                    get_session_schedule(
                        session_trading_date(norm_open), root_symbol=eff_root_norm
                    ).close_utc
                    is None
                ):
                    issues.append(
                        QualityIssueInput(
                            bar_time=bar_ts,
                            interval_start=interval_start,
                            interval_end=interval_end,
                            issue_code="unaligned_bar_timestamp",
                            detail=self._redact(
                                f"Daily bar {bar_ts} maps to closed session {norm_open}"
                            ),
                            raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                        )
                    )
                    continue
                parsed_for_val = dict(parsed)
                parsed_for_val["time"] = norm_open
                bar_closed = is_bar_closed(
                    norm_open, "1d", eff_now, root_symbol=eff_root_norm
                )
            else:
                parsed_for_val = parsed
                if (
                    bar_ts is not None
                    and not isinstance(bar_ts, bool)
                    and DEFAULT_MIN_BAR_TIMESTAMP <= bar_ts <= max_ts
                ):
                    if (
                        tf == "1d"
                        and bar_ts == bucket_open_utc(bar_ts, "1d")
                        and get_session_schedule(
                            session_trading_date(bar_ts), root_symbol=eff_root_norm
                        ).close_utc
                        is None
                    ):
                        issues.append(
                            QualityIssueInput(
                                bar_time=bar_ts,
                                interval_start=interval_start,
                                interval_end=interval_end,
                                issue_code="unaligned_bar_timestamp",
                                detail=self._redact(
                                    f"Daily bar {bar_ts} falls on closed Globex holiday/weekend"
                                ),
                                raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                            )
                        )
                        continue
                    bar_closed = is_bar_closed(bar_ts, tf, eff_now, root_symbol=eff_root_norm)
                else:
                    bar_closed = False
            val = validate_ohlcv_bar(parsed_for_val, is_closed=bar_closed, now_utc=eff_now)
            if val.is_valid and val.bar is not None:
                valid_window_start = bucket_open_utc(interval_start, tf)
                if val.bar.time != bucket_open_utc(val.bar.time, tf):
                    safe_bar_time = (
                        val.bar.time
                        if -(2**63) <= val.bar.time <= (2**63 - 1)
                        else None
                    )
                    issues.append(
                        QualityIssueInput(
                            bar_time=safe_bar_time,
                            interval_start=interval_start,
                            interval_end=interval_end,
                            issue_code="unaligned_bar_timestamp",
                            detail=self._redact(
                                f"Recovery bar timestamp {val.bar.time} not aligned to {tf}"
                            ),
                            raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                        )
                    )
                elif val.bar.time < valid_window_start or val.bar.time > interval_end:
                    safe_bar_time = (
                        val.bar.time
                        if -(2**63) <= val.bar.time <= (2**63 - 1)
                        else None
                    )
                    issues.append(
                        QualityIssueInput(
                            bar_time=safe_bar_time,
                            interval_start=interval_start,
                            interval_end=interval_end,
                            issue_code="out_of_window_timestamp",
                            detail=self._redact(
                                f"Recovery bar timestamp {val.bar.time} outside "
                                f"[{valid_window_start}, {interval_end}]"
                            ),
                            raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                        )
                    )
                elif tf == "1d":
                    bar_open = val.bar.time
                    if bar_open in conflicted_1d_opens:
                        issues.append(
                            QualityIssueInput(
                                bar_time=bar_open,
                                interval_start=interval_start,
                                interval_end=interval_end,
                                issue_code="unaligned_bar_timestamp",
                                detail=self._redact(
                                    f"Persistent conflicting 1d bar for session {bar_open}"
                                ),
                                raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                            )
                        )
                    elif bar_open in seen_1d_by_open:
                        prev_bar = seen_1d_by_open[bar_open]
                        if prev_bar != val.bar:
                            conflicted_1d_opens.add(bar_open)
                            seen_1d_by_open.pop(bar_open, None)
                            valid_bars = [b for b in valid_bars if b.time != bar_open]
                            for conflict_tag in ("prior", "incoming"):
                                issues.append(
                                    QualityIssueInput(
                                        bar_time=bar_open,
                                        interval_start=interval_start,
                                        interval_end=interval_end,
                                        issue_code="unaligned_bar_timestamp",
                                        detail=self._redact(
                                            f"Conflicting 1d payload ({conflict_tag}) "
                                            f"for session {bar_open}"
                                        ),
                                        raw_payload=self._redact(
                                            json.dumps(raw, default=str)
                                        )[:2048],
                                    )
                                )
                    else:
                        seen_1d_by_open[bar_open] = val.bar
                        valid_bars.append(val.bar)
                else:
                    valid_bars.append(val.bar)
            else:
                issues.append(
                    QualityIssueInput(
                        bar_time=bar_ts,
                        interval_start=interval_start,
                        interval_end=interval_end,
                        issue_code=val.issue_code or "invalid_ohlcv",
                        detail=self._redact(val.issue_detail or "Recovery OHLCV validation failed"),
                        raw_payload=self._redact(json.dumps(raw, default=str))[:2048],
                    )
                )
        return valid_bars, issues

    @staticmethod
    def _find_missing_open_buckets(
        *,
        timeframe: str,
        backfill_start: int,
        closed_end: int,
        present_closed_times: set[int],
        root_symbol: str | None,
    ) -> list[int]:
        if closed_end <= backfill_start:
            return []
        missing: list[int] = []
        cursor = first_bucket_open_at_or_after(backfill_start, timeframe)
        while cursor < closed_end:
            b_start, b_end = bucket_bounds(cursor, timeframe, root_symbol=root_symbol)
            if b_end > closed_end:
                break
            if (
                has_open_session_in_range(b_start, b_end, root_symbol=root_symbol)
                and b_start not in present_closed_times
            ):
                missing.append(b_start)
            cursor = b_end
        return missing

    def _ensure_generation(
        self,
        expected_gen: int | None,
        *,
        c_state: ContractFeedRuntime | None = None,
        expected_contract_gen: int | None = None,
    ) -> None:
        if expected_gen is not None and self._generation != expected_gen:
            raise _StaleGenerationAbort
        if (
            c_state is not None
            and expected_contract_gen is not None
            and c_state.generation != expected_contract_gen
        ):
            raise _StaleGenerationAbort

    def _make_write_fence_guard(
        self,
        *,
        expected_gen: int | None,
        c_state: ContractFeedRuntime | None = None,
        expected_contract_gen: int | None = None,
        owner_gen_pair: tuple[int, int] | None = None,
        allow_overflow_recovery: bool = False,
    ) -> Callable[[], bool]:
        target_gen_pair = (
            owner_gen_pair
            if owner_gen_pair is not None
            else (
                (expected_gen, expected_contract_gen)
                if c_state is not None
                and expected_gen is not None
                and expected_contract_gen is not None
                else None
            )
        )

        def _guard() -> bool:
            if allow_overflow_recovery:
                if self._non_overflow_storage_unhealthy:
                    return False
                if self._parquet_mutations_blocked and not self._overflow_latched_unhealthy:
                    return False
            elif self._parquet_mutations_blocked:
                return False
            if expected_gen is not None and self._generation != expected_gen:
                return False
            if c_state is not None:
                if c_state.write_owner_mode == "DRAINING_OLD":
                    return False
                if (
                    expected_contract_gen is not None
                    and c_state.generation != expected_contract_gen
                ):
                    return False
                if target_gen_pair is not None and (
                    (self._generation, c_state.generation) != target_gen_pair
                    or c_state.active_owner_gen != target_gen_pair
                ):
                    return False
            return True

        return _guard

    def _make_generation_fence_guard(
        self,
        *,
        expected_gen: int | None,
        c_state: ContractFeedRuntime | None = None,
        expected_contract_gen: int | None = None,
    ) -> Callable[[], bool]:
        def _guard() -> bool:
            if expected_gen is not None and self._generation != expected_gen:
                return False
            if c_state is not None:
                if c_state.write_owner_mode == "DRAINING_OLD":
                    return False
                if (
                    expected_contract_gen is not None
                    and c_state.generation != expected_contract_gen
                ):
                    return False
            return True

        return _guard

    async def _restore_persisted_gap_buckets(
        self,
        c_state: ContractFeedRuntime,
        tf: str,
        *,
        closed_end: int,
        expected_gen: int,
    ) -> None:
        """Hydrate bounded recent unhealed gap buckets from non-COMPLETE SQLite coverage."""
        key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
        intervals = await self._sqlite.get_coverage_intervals(key)
        self._ensure_generation(expected_gen)
        tf_sec = timeframe_seconds(tf)
        max_restore_window_sec = max(
            7 * 86400,
            self._initial_backfill_bars * tf_sec,
        )
        restore_cutoff = closed_end - max_restore_window_sec
        max_span_sec = _MAX_RESTORED_GAP_BUCKETS * tf_sec
        restored_buckets: list[int] = []
        for iv in intervals:
            if iv.status == "COMPLETE":
                continue
            if iv.status == "CORRUPTED" and iv.start_ts >= closed_end:
                continue
            eff_end = min(iv.end_ts, closed_end) if iv.start_ts < closed_end else iv.end_ts
            if eff_end <= restore_cutoff:
                continue
            eff_start = max(iv.start_ts, restore_cutoff, eff_end - max_span_sec)
            if eff_start >= eff_end:
                continue
            cursor = bucket_open_utc(eff_start, tf)
            restored_buckets.append(cursor)
            _, next_bucket = bucket_bounds(cursor, tf, root_symbol=c_state.root_symbol)
            while next_bucket < eff_end:
                cursor = next_bucket
                restored_buckets.append(cursor)
                _, next_bucket = bucket_bounds(cursor, tf, root_symbol=c_state.root_symbol)
        if restored_buckets:
            merged = sorted(c_state.unhealed_gap_buckets.get(tf, set()).union(restored_buckets))
            if len(merged) > _MAX_RESTORED_GAP_BUCKETS:
                merged = merged[-_MAX_RESTORED_GAP_BUCKETS:]
            c_state.unhealed_gap_buckets[tf] = set(merged)
            c_state.unhealed_gap_starts[tf] = merged[0]

    async def _await_shielded(self, coro: Awaitable[Any]) -> Any:
        """Await a coroutine/task to completion even if the caller is cancelled."""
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
                task.exception()
            raise cancelled
        return result

    async def _record_coverage_locked(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        status: CoverageStatus,
        expected_gen: int | None = None,
        c_state: ContractFeedRuntime | None = None,
        expected_contract_gen: int | None = None,
        increment_heal_seq: bool = False,
        quarantined_count: int = 0,
        truncated: bool = False,
        provider_gap: bool = False,
        heal_existing: bool = False,
        skip_if_complete: bool = False,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> None:
        async with self._coverage_write_lock:
            self._ensure_generation(
                expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            await self._await_shielded(
                self._sqlite.record_coverage(
                    key,
                    start_ts,
                    end_ts,
                    status=status,
                    quarantined_count=quarantined_count,
                    truncated=truncated,
                    provider_gap=provider_gap,
                    heal_existing=heal_existing,
                    skip_if_complete=skip_if_complete,
                    skip_if_source_complete_key=skip_if_source_complete_key,
                    commit_fence_guard=commit_fence_guard,
                )
            )
            if increment_heal_seq and c_state is not None:
                c_state.coverage_heal_seq += 1

    async def _record_provider_gaps_batch_locked(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        *,
        expected_gen: int | None = None,
        c_state: ContractFeedRuntime | None = None,
        expected_contract_gen: int | None = None,
        skip_if_complete: bool = True,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
    ) -> list[tuple[int, int]]:
        if not spans:
            return []
        fence_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )
        async with self._coverage_write_lock:
            self._ensure_generation(
                expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            try:
                if len(spans) == 1:
                    g_s, g_e = spans[0]
                    mutated_out: list[tuple[int, int]] = []
                    await self._await_shielded(
                        self._sqlite.record_coverage(
                            key,
                            g_s,
                            g_e,
                            status="PROVIDER_GAP",
                            provider_gap=True,
                            skip_if_complete=skip_if_complete,
                            skip_if_source_complete_key=skip_if_source_complete_key,
                            commit_fence_guard=fence_guard,
                            out_mutated_spans=mutated_out,
                        )
                    )
                    return mutated_out
                return await self._await_shielded(
                    self._sqlite.record_provider_gaps_batch(
                        key,
                        spans,
                        skip_if_complete=skip_if_complete,
                        skip_if_source_complete_key=skip_if_source_complete_key,
                        commit_fence_guard=fence_guard,
                    )
                )
            except PairedRepairAbortedError as exc:
                if not fence_guard():
                    raise _StaleGenerationAbort from exc
                raise

    async def _clear_provider_gap_intervals_locked(
        self,
        key: StorageDatasetKey,
        complete_ranges: Sequence[tuple[int, int]],
        *,
        expected_gen: int | None = None,
        require_complete_key: StorageDatasetKey | None = None,
    ) -> int:
        async with self._coverage_write_lock:
            self._ensure_generation(expected_gen)
            return int(
                await self._await_shielded(
                    self._sqlite.clear_provider_gap_intervals(
                        key,
                        complete_ranges,
                        require_complete_key=require_complete_key,
                    )
                )
            )

    async def _load_authoritative_cached_bars(
        self,
        *,
        key: StorageDatasetKey,
        c_state: ContractFeedRuntime,
        tf: str,
        backfill_start: int,
        closed_end: int,
        expected_gen: int,
    ) -> list[OHLCVBar]:
        cached_closed: Sequence[OHLCVBar] = ()
        if closed_end > backfill_start:
            cached_closed = await self._parquet.read_bars(
                key,
                start_ts=backfill_start,
                end_ts=closed_end - 1,
                include_provisional=False,
            )
            self._ensure_generation(expected_gen)

        if self._journal_unreadable:
            return []
        coverage_rows = await self._sqlite.get_coverage_intervals(key)
        self._ensure_generation(expected_gen)
        pending_fences = await self._sqlite.get_startup_pending_fences(key=key)
        self._ensure_generation(expected_gen)
        contested_ranges = _coalesce_spans(
            [(f.start_ts, f.end_ts) for f in pending_fences if f.end_ts > f.start_ts]
            + [
                (int(entry["interval_start"]), int(entry["interval_end"]))
                for entry in self._journal_entries_for_stream(key)
                if int(entry["interval_end"]) > int(entry["interval_start"])
            ]
        )
        complete_ranges = [
            (cov.start_ts, cov.end_ts)
            for cov in coverage_rows
            if cov.status == "COMPLETE"
        ]
        non_complete_ranges = [
            (cov.start_ts, cov.end_ts)
            for cov in coverage_rows
            if cov.status != "COMPLETE"
        ]
        unhealed_tf_buckets = c_state.unhealed_gap_buckets.get(tf, set())
        sorted_unhealed_1m = (
            sorted(c_state.unhealed_gap_buckets.get("1m", ())) if tf != "1m" else []
        )
        auth_bars: list[OHLCVBar] = []
        for b in cached_closed:
            if not b.is_closed or b.time in unhealed_tf_buckets:
                continue
            _, b_end = bucket_bounds(b.time, tf, root_symbol=c_state.root_symbol)
            if contested_ranges and any(
                c_s < b_end and c_e > b.time for c_s, c_e in contested_ranges
            ):
                continue
            if sorted_unhealed_1m:
                idx = bisect_left(sorted_unhealed_1m, b.time)
                if idx < len(sorted_unhealed_1m) and sorted_unhealed_1m[idx] < b_end:
                    continue
            if not any(c_start <= b.time < c_end for c_start, c_end in complete_ranges):
                continue
            if any(c_start <= b.time < c_end for c_start, c_end in non_complete_ranges):
                continue
            auth_bars.append(b)
        return auth_bars

    def _valid_confirmed_tier2_keys(
        self,
        c_state: ContractFeedRuntime,
        *,
        cur_global_gen: int,
        cur_contract_gen: int | None = None,
        now_mono: float | None = None,
    ) -> set[tuple[int, int]]:
        """Return currently valid confirmed Tier 2 keys, evicting stale/invalid entries."""
        eff_contract_gen = (
            cur_contract_gen if cur_contract_gen is not None else c_state.generation
        )
        eff_mono = now_mono if now_mono is not None else self._mono_clock()
        with c_state.interior_lineage_lock:
            cur_epoch = c_state.interior_lineage_epoch
            if c_state.local_overflowed:
                c_state.recent_interior_omission_first_seen.clear()
                c_state.recent_interior_omission_confirmed.clear()
                return set()
            valid: set[tuple[int, int]] = set()
            for _store_idx, _store in enumerate(
                (
                    c_state.recent_interior_omission_first_seen,
                    c_state.recent_interior_omission_confirmed,
                )
            ):
                for _k in list(_store.keys()):
                    _fs_mono, _fseq, _ggen, _cgen, _lepoch = _store[_k]
                    if (
                        (eff_mono - _fs_mono) > _RECENT_1M_GAP_BLOCK_WINDOW_SEC
                        or _ggen != cur_global_gen
                        or eff_contract_gen < _cgen
                        or _lepoch != cur_epoch
                    ):
                        _store.pop(_k, None)
                    elif _store_idx == 1:
                        valid.add(_k)
            return valid

    async def _prune_ancient_provider_gaps_upfront(
        self,
        *,
        cid: str,
        c_state: ContractFeedRuntime,
        key_1m: StorageDatasetKey,
        closed_end_1m: int,
        align_for_higher_tfs: Sequence[str],
        expected_gen: int,
    ) -> None:
        """Prune >15m non-blocking 1m PROVIDER_GAP buckets (and derived HTF gaps) upfront."""
        has_1m_gaps = bool(c_state.unhealed_gap_buckets.get("1m"))
        htfs_with_gaps = [
            htf for htf in align_for_higher_tfs if c_state.unhealed_gap_buckets.get(htf)
        ]
        if not has_1m_gaps and not htfs_with_gaps:
            return

        recent_cutoff = closed_end_1m - _RECENT_1M_GAP_BLOCK_WINDOW_SEC
        cov_1m = await self._sqlite.get_coverage_intervals(key_1m)
        self._ensure_generation(expected_gen)
        defective_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status in ("CORRUPTED", "TRUNCATED")
        ]
        confirmed_t2_set = self._valid_confirmed_tier2_keys(
            c_state,
            cur_global_gen=expected_gen,
        )
        old_pg_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status == "PROVIDER_GAP"
            and not iv.truncated
            and (iv.end_ts <= recent_cutoff or (iv.start_ts, iv.end_ts) in confirmed_t2_set)
        ]
        recent_pg_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status == "PROVIDER_GAP"
            and (
                iv.truncated
                or (
                    iv.end_ts > recent_cutoff
                    and (iv.start_ts, iv.end_ts) not in confirmed_t2_set
                )
            )
        ]

        restored_1m = c_state.unhealed_gap_buckets.get("1m")
        if restored_1m:
            kept_1m: set[int] = set()
            affected_1m = c_state.affected_intervals.get("1m", ())
            for b in restored_1m:
                _, b_end = bucket_bounds(b, "1m", root_symbol=c_state.root_symbol)
                overlaps_def = any(s < b_end and e > b for s, e in defective_1m)
                overlaps_aff = any(s < b_end and e > b for s, e in affected_1m)
                if overlaps_aff and b_end > recent_cutoff:
                    kept_1m.add(b)
                    continue
                covered_old_pg = not overlaps_def and any(
                    s <= b and b_end <= e for s, e in old_pg_1m
                )
                if not covered_old_pg:
                    kept_1m.add(b)
            if kept_1m:
                c_state.unhealed_gap_buckets["1m"] = kept_1m
                c_state.unhealed_gap_starts["1m"] = min(kept_1m)
            else:
                c_state.unhealed_gap_buckets.pop("1m", None)
                c_state.unhealed_gap_starts.pop("1m", None)

        for htf in htfs_with_gaps:
            restored_htf = c_state.unhealed_gap_buckets.get(htf)
            if not restored_htf:
                continue
            key_htf = StorageDatasetKey("topstepx", c_state.live_mode, cid, htf)
            cov_htf = await self._sqlite.get_coverage_intervals(key_htf)
            self._ensure_generation(expected_gen)
            defective_htf = [
                (iv.start_ts, iv.end_ts)
                for iv in cov_htf
                if iv.status in ("CORRUPTED", "TRUNCATED")
            ]
            pg_htf = [
                (iv.start_ts, iv.end_ts)
                for iv in cov_htf
                if iv.status == "PROVIDER_GAP" and not iv.truncated
            ]
            kept_htf: set[int] = set()
            for b_htf in restored_htf:
                _, b_htf_end = bucket_bounds(b_htf, htf, root_symbol=c_state.root_symbol)
                is_derived_old_pg = (
                    not any(s < b_htf_end and e > b_htf for s, e in defective_htf)
                    and not any(s < b_htf_end and e > b_htf for s, e in defective_1m)
                    and not any(s < b_htf_end and e > b_htf for s, e in recent_pg_1m)
                    and any(s <= b_htf and b_htf_end <= e for s, e in pg_htf)
                    and any(s < b_htf_end and e > b_htf for s, e in old_pg_1m)
                )
                if not is_derived_old_pg:
                    kept_htf.add(b_htf)
            if kept_htf:
                c_state.unhealed_gap_buckets[htf] = kept_htf
                c_state.unhealed_gap_starts[htf] = min(kept_htf)
            else:
                c_state.unhealed_gap_buckets.pop(htf, None)
                c_state.unhealed_gap_starts.pop(htf, None)

    def _snapshot_contract_open_bars(
        self,
        contract_id: str,
        live_mode: bool,
    ) -> dict[str, tuple[int, float, float, float, float, float]]:
        return {
            tf_name: (bar.time, bar.open, bar.high, bar.low, bar.close, bar.volume)
            for tf_name in self._aggregator.timeframes
            if (bar := self._aggregator.get_open_bar(contract_id, live_mode, tf_name))
            is not None
        }

    @staticmethod
    def _resolve_effective_open_bar(
        *,
        recon_open_bar: AggregatedBarEvent | None,
        live_open_bar: OHLCVBar | None,
        cid: str,
        live_mode: bool,
        timeframe: str,
        root_symbol: str | None,
    ) -> AggregatedBarEvent | None:
        if live_open_bar is None:
            return None
        if recon_open_bar is not None and recon_open_bar.bar == live_open_bar:
            return recon_open_bar
        return AggregatedBarEvent(
            contract_id=cid,
            live_mode=live_mode,
            timeframe=timeframe,
            bar=live_open_bar,
            is_recovered_historical=False,
            root_symbol=root_symbol,
        )

    def _publish_or_hold_recovery_open(
        self,
        open_evt: AggregatedBarEvent | None,
        *,
        expected_gen: int,
        deferred_grace_flushes: Sequence[AggregatedBarEvent] | None = None,
    ) -> None:
        if open_evt is None:
            return
        skey_open = (open_evt.contract_id, open_evt.live_mode, open_evt.timeframe)
        deferred_held = deferred_grace_flushes is not None and any(
            e.contract_id == open_evt.contract_id
            and e.live_mode == open_evt.live_mode
            and e.timeframe == open_evt.timeframe
            for e in deferred_grace_flushes
        )
        if deferred_held or self._is_stream_held(skey_open):
            self._hold_successor_open(open_evt)
        elif self._broadcaster is not None:
            self._ensure_generation(expected_gen)
            self._broadcaster.publish_bar(open_evt)

    async def _recover_single_timeframe_rest(
        self,
        *,
        cid: str,
        c_state: ContractFeedRuntime,
        tf: str,
        eff_now: int,
        expected_gen: int,
        pending_by_contract: dict[str, list[SignalRTickEvent]],
        align_for_higher_tfs: Sequence[str] = (),
        buffered_ticks_override: Sequence[SignalRTickEvent] | None = None,
        consume_pending: bool = True,
        deferred_grace_flushes: list[AggregatedBarEvent] | None = None,
        expected_contract_gen: int | None = None,
        c_queue: asyncio.Queue[SignalRTickEvent] | None = None,
        contract_pending_list: list[SignalRTickEvent] | None = None,
    ) -> tuple[bool, int, Any, bool, tuple[tuple[int, int], ...]]:
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        with c_state.interior_lineage_lock:
            start_lineage_epoch = c_state.interior_lineage_epoch
        key = StorageDatasetKey("topstepx", c_state.live_mode, cid, tf)
        wm = await self._sqlite.get_watermark(key)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        if wm is not None:
            _, wm_end = bucket_bounds(
                wm.last_closed_bar_time, tf, root_symbol=c_state.root_symbol
            )
            wm_authoritative = await self._sqlite.is_interval_complete(
                key, wm.last_closed_bar_time, wm_end
            )
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            self._aggregator.set_last_closed_time(
                cid,
                c_state.live_mode,
                tf,
                wm.last_closed_bar_time,
                authoritative=wm_authoritative,
            )
            c_state.watermarks[tf] = wm.last_closed_bar_time
            backfill_start = max(
                DEFAULT_MIN_BAR_TIMESTAMP,
                wm.last_closed_bar_time - (2 * timeframe_seconds(tf)),
            )
        else:
            backfill_start = max(
                DEFAULT_MIN_BAR_TIMESTAMP,
                eff_now - (self._initial_backfill_bars * timeframe_seconds(tf)),
            )

        closed_end = latest_closed_bucket_end_utc(eff_now, tf, root_symbol=c_state.root_symbol)
        pre_verify_open_journal_seqs = self._snapshot_unclosed_journal_seqs_for_stream(
            key, closed_end_ts=closed_end, now_utc=eff_now
        )
        pre_verify_sat_journal_seqs = self._snapshot_unknown_floor_journal_seqs_for_stream(key)
        pending_fences_tf = await self._sqlite.get_startup_pending_fences(key=key)
        cov_rows_pre = await self._sqlite.get_coverage_intervals(key)
        unknown_floor_snapshot = _UnknownFloorSnapshot(
            journal_seqs=pre_verify_sat_journal_seqs,
            sqlite_fence_ids=frozenset(
                int(getattr(f, "id", 0))
                for f in pending_fences_tf
                if int(getattr(f, "id", 0)) > 0 and f.reason == "unknown_floor"
            ),
        )
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        lookback_floor = max(
            DEFAULT_MIN_BAR_TIMESTAMP,
            eff_now - (self._initial_backfill_bars * timeframe_seconds(tf)),
        )
        stream_floor = min(
            [
                lookback_floor,
                *(
                    r.start_ts
                    for r in cov_rows_pre
                    if r.start_ts >= DEFAULT_MIN_BAR_TIMESTAMP
                ),
            ]
        )
        has_unknown_floor = bool(
            unknown_floor_snapshot.journal_seqs or unknown_floor_snapshot.sqlite_fence_ids
        )
        if has_unknown_floor:
            backfill_start = min(backfill_start, stream_floor)
        positive_fence_starts = [
            f.start_ts
            for f in pending_fences_tf
            if f.start_ts > 0 and f.start_ts >= DEFAULT_MIN_BAR_TIMESTAMP
        ]
        journal_starts = [
            int(j["interval_start"])
            for j in self._journal_entries_for_stream(key)
            if int(j["interval_start"]) >= DEFAULT_MIN_BAR_TIMESTAMP
        ]
        if positive_fence_starts:
            backfill_start = min(backfill_start, min(positive_fence_starts))
        if journal_starts:
            backfill_start = min(backfill_start, min(journal_starts))
        for a_start, a_end in c_state.affected_intervals.get(tf, ()):
            if a_end > a_start and a_start >= DEFAULT_MIN_BAR_TIMESTAMP:
                backfill_start = min(backfill_start, a_start)

        await self._restore_persisted_gap_buckets(
            c_state,
            tf,
            closed_end=closed_end,
            expected_gen=expected_gen,
        )

        if tf == "1m" and align_for_higher_tfs:
            for htf in align_for_higher_tfs:
                htf_closed_end = latest_closed_bucket_end_utc(
                    eff_now, htf, root_symbol=c_state.root_symbol
                )
                await self._restore_persisted_gap_buckets(
                    c_state,
                    htf,
                    closed_end=htf_closed_end,
                    expected_gen=expected_gen,
                )

        if tf == "1m":
            await self._prune_ancient_provider_gaps_upfront(
                cid=cid,
                c_state=c_state,
                key_1m=key,
                closed_end_1m=closed_end,
                align_for_higher_tfs=align_for_higher_tfs,
                expected_gen=expected_gen,
            )

        unhealed_htf_starts: list[int] = []
        if tf == "1m" and align_for_higher_tfs:
            for htf in align_for_higher_tfs:
                htf_sec = timeframe_seconds(htf)
                if htf_sec > 14_400:
                    continue
                htf_key = StorageDatasetKey("topstepx", c_state.live_mode, cid, htf)
                wm_htf = await self._sqlite.get_watermark(htf_key)
                self._ensure_generation(expected_gen)
                if wm_htf is not None:
                    htf_closed_end = latest_closed_bucket_end_utc(
                        eff_now, htf, root_symbol=c_state.root_symbol
                    )
                    if wm_htf.last_closed_bar_time >= htf_closed_end - (3 * htf_sec):
                        htf_overlap = max(
                            DEFAULT_MIN_BAR_TIMESTAMP,
                            wm_htf.last_closed_bar_time - (2 * htf_sec),
                        )
                        backfill_start = min(backfill_start, htf_overlap)

            unhealed_htf_starts = [
                bucket_open_utc(c_state.unhealed_gap_starts[htf], htf)
                for htf in align_for_higher_tfs
                if htf in c_state.unhealed_gap_starts
            ]
            if unhealed_htf_starts:
                backfill_start = min(
                    backfill_start,
                    max(DEFAULT_MIN_BAR_TIMESTAMP, min(unhealed_htf_starts)),
                )
            htf_candidates = [bucket_open_utc(backfill_start, htf) for htf in align_for_higher_tfs]
            htf_candidates.extend(unhealed_htf_starts)
            aligned_htf_start = max(DEFAULT_MIN_BAR_TIMESTAMP, min(htf_candidates))
            if aligned_htf_start < backfill_start:
                missing_ranges = await self._sqlite.compute_missing_ranges(
                    key, aligned_htf_start, backfill_start
                )
                self._ensure_generation(expected_gen)
                if missing_ranges:
                    cov_1m = await self._sqlite.get_coverage_intervals(key)
                    self._ensure_generation(expected_gen)
                    non_blocking_cov_spans = _persisted_non_blocking_1m_spans(
                        cov_1m,
                        closed_1m_end=closed_end,
                    )
                    unexcused_missing = _subtract_spans(
                        missing_ranges, non_blocking_cov_spans
                    )
                    if unexcused_missing:
                        backfill_start = min(backfill_start, unexcused_missing[0][0])

        unhealed_start = c_state.unhealed_gap_starts.get(tf)
        open_bucket_unhealed = unhealed_start is not None and unhealed_start >= closed_end
        if unhealed_start is not None and not open_bucket_unhealed:
            backfill_start = min(backfill_start, unhealed_start)
        left_pad_floor = max(
            DEFAULT_MIN_BAR_TIMESTAMP,
            eff_now - (self._initial_backfill_bars * timeframe_seconds(tf)),
        )
        if (
            tf == "1m"
            and (
                bool(unhealed_htf_starts)
                or (unhealed_start is not None and not open_bucket_unhealed)
            )
            and backfill_start - 60 >= left_pad_floor
            and has_open_session_in_range(
                backfill_start - 60, backfill_start, root_symbol=c_state.root_symbol
            )
        ):
            backfill_start = max(left_pad_floor, backfill_start - 60)

        backfill_end = max(eff_now, backfill_start + timeframe_seconds(tf))
        open_bucket_utc_ts = bucket_open_utc(eff_now, tf)
        open_bucket_snapshot = _OpenBucketSnapshot(
            target_spans=(),
            corrupted_targets={},
            journal_seqs=dict(pre_verify_open_journal_seqs),
            startup_fence_ids=frozenset(),
            closed_end_ts=closed_end,
            now_utc=eff_now,
        )
        repair_fence_seq: int | None = None
        active_repair_claimed = False

        def _release_single_tf_active_repair() -> None:
            nonlocal active_repair_claimed
            if active_repair_claimed:
                self._sqlite.release_active_repair(key, repair_fence_seq)
                active_repair_claimed = False

        # Preserve any open-bucket gap start without pre-polluting unhealed_gap_starts before REST.
        try:
            verified_journal_ids = self._snapshot_journal_entry_ids_for_stream(key)
            # Snapshot pre-repair coverage and authoritative cached bars BEFORE Step 0 marks
            # [backfill_start, closed_end) CORRUPTED(repair_in_progress).
            pre_repair_cov = await self._sqlite.get_coverage_intervals(key)
            self._ensure_generation(expected_gen)
            open_bucket_snapshot = self._build_open_bucket_snapshot(
                key,
                journal_seqs=pre_verify_open_journal_seqs,
                cov_rows=pre_repair_cov,
                pending_fences=pending_fences_tf,
                closed_end_ts=closed_end,
                now_utc=eff_now,
            )
            pre_repair_defective_spans = [
                (iv.start_ts, iv.end_ts)
                for iv in pre_repair_cov
                if iv.status in ("CORRUPTED", "TRUNCATED")
                and getattr(iv, "repair_reason", "")
                not in ("repair_in_progress", "abandoned_repair_reclaimed")
            ]
            auth_cached_bars = await self._load_authoritative_cached_bars(
                key=key,
                c_state=c_state,
                tf=tf,
                backfill_start=backfill_start,
                closed_end=closed_end,
                expected_gen=expected_gen,
            )
            if closed_end > backfill_start:
                self._sqlite.claim_active_repair(key)
                active_repair_claimed = True
                repair_fence_seq = await self._await_shielded(
                    self._sqlite.begin_paired_repair(key, backfill_start, closed_end)
                )
                self._sqlite.register_active_repair_fence(repair_fence_seq)
            failed_sub_spans: list[tuple[int, int]] = []
            req_end = pad_open_1d_rest_end_ts(
                tf,
                backfill_start,
                backfill_end,
                eff_now,
                root_symbol=c_state.root_symbol,
            )
            sub_valid_bars: list[OHLCVBar] | None = None
            sub_issues_all: list[QualityIssueInput] | None = None
            try:
                page_res = await asyncio.wait_for(
                    self._rest.retrieve_bars_paginated(
                        contract_id=cid,
                        live=c_state.live_mode,
                        timeframe=tf,
                        start_ts=backfill_start,
                        end_ts=req_end,
                        include_partial_bar=False,
                        root_symbol=c_state.root_symbol,
                    ),
                    timeout=self._settings.signalr_recovery_timeout_sec,
                )
            except Exception as rest_exc:
                if (
                    isinstance(rest_exc, (asyncio.CancelledError, _StaleGenerationAbort))
                    or self._is_rate_limit_error(rest_exc)
                    or closed_end <= backfill_start
                ):
                    raise
                cut_points: set[int] = {backfill_start, closed_end}
                for f_row in pending_fences_tf:
                    if backfill_start < f_row.start_ts < closed_end:
                        cut_points.add(f_row.start_ts)
                    if backfill_start < f_row.end_ts < closed_end:
                        cut_points.add(f_row.end_ts)
                for j_row in self._journal_entries_for_stream(key):
                    js = int(j_row["interval_start"])
                    je = int(j_row["interval_end"])
                    if backfill_start < js < closed_end:
                        cut_points.add(js)
                    if backfill_start < je < closed_end:
                        cut_points.add(je)
                sorted_cuts = sorted(cut_points)
                if len(sorted_cuts) < 3:
                    raise
                sub_valid_bars = []
                sub_issues_all = []
                sub_ok = False
                sub_truncated = False
                sub_provider_gap = False
                for idx_c in range(len(sorted_cuts) - 1):
                    sub_s, sub_e = sorted_cuts[idx_c], sorted_cuts[idx_c + 1]
                    if sub_e <= sub_s:
                        continue
                    sub_base_end = (
                        backfill_end if sub_e == closed_end and backfill_end > sub_e else sub_e
                    )
                    sub_req_end = pad_open_1d_rest_end_ts(
                        tf,
                        sub_s,
                        sub_base_end,
                        eff_now,
                        root_symbol=c_state.root_symbol,
                    )
                    try:
                        sub_res = await asyncio.wait_for(
                            self._rest.retrieve_bars_paginated(
                                contract_id=cid,
                                live=c_state.live_mode,
                                timeframe=tf,
                                start_ts=sub_s,
                                end_ts=sub_req_end,
                                include_partial_bar=False,
                                root_symbol=c_state.root_symbol,
                            ),
                            timeout=self._settings.signalr_recovery_timeout_sec,
                        )
                    except Exception as sub_exc:
                        if tf == "1m":
                            with c_state.interior_lineage_lock:
                                c_state.recent_interior_omission_first_seen.clear()
                                c_state.recent_interior_omission_confirmed.clear()
                        if (
                            isinstance(sub_exc, (asyncio.CancelledError, _StaleGenerationAbort))
                            or self._is_rate_limit_error(sub_exc)
                        ):
                            raise
                        failed_sub_spans.append((sub_s, sub_e))
                        continue
                    sub_ok = True
                    sub_valid, sub_issues = self._validate_rest_bars(
                        sub_res.raw_bars,
                        key=key,
                        tf=tf,
                        eff_now=eff_now,
                        eff_root=c_state.root_symbol,
                        interval_start=sub_s,
                        interval_end=sub_req_end,
                        normalize_historical_1d_midnight=(tf == "1d"),
                    )
                    sub_valid_bars.extend(
                        b
                        for b in sub_valid
                        if (
                            sub_s <= b.time < sub_e
                            if b.is_closed
                            else sub_s <= b.time < sub_base_end
                        )
                    )
                    sub_issues_all.extend(sub_issues)
                    if sub_res.truncated:
                        sub_truncated = True
                    if sub_res.provider_gap:
                        sub_provider_gap = True
                if not sub_ok:
                    raise
                page_res = type(
                    "_MergedRestPage",
                    (),
                    {
                        "raw_bars": [],
                        "truncated": sub_truncated,
                        "provider_gap": sub_provider_gap,
                    },
                )()
            self._ensure_generation(expected_gen)

            if sub_valid_bars is not None and sub_issues_all is not None:
                valid_bars, issues = sub_valid_bars, sub_issues_all
            else:
                valid_bars, issues = self._validate_rest_bars(
                    page_res.raw_bars,
                    key=key,
                    tf=tf,
                    eff_now=eff_now,
                    eff_root=c_state.root_symbol,
                    interval_start=backfill_start,
                    interval_end=req_end,
                    normalize_historical_1d_midnight=(tf == "1d"),
                )
                valid_bars = [
                    b for b in valid_bars if backfill_start <= b.time < backfill_end
                ]
            had_gap = False
            gap_from_rest_issues = False
            superseded_by_newer_fence = False
            corrupted_end = backfill_end
            if issues:
                corrupted_end = (
                    closed_end
                    if closed_end > backfill_start
                    and not any(
                        iss.bar_time is not None and iss.bar_time >= closed_end for iss in issues
                    )
                    else backfill_end
                )
                had_gap = True
                gap_from_rest_issues = True
                c_state.unresolved_gaps += 1
            elif page_res.truncated or page_res.provider_gap:
                had_gap = True
                gap_from_rest_issues = True
                c_state.unresolved_gaps += 1
            if failed_sub_spans:
                had_gap = True
                c_state.unresolved_gaps += len(failed_sub_spans)
                if tf == "1m":
                    with c_state.interior_lineage_lock:
                        c_state.recent_interior_omission_first_seen.clear()
                        c_state.recent_interior_omission_confirmed.clear()
                for fs_s, _fs_e in failed_sub_spans:
                    self._record_gap_bucket(c_state, tf, fs_s)

            if gap_from_rest_issues:
                if tf == "1m":
                    with c_state.interior_lineage_lock:
                        c_state.recent_interior_omission_first_seen.clear()
                        c_state.recent_interior_omission_confirmed.clear()
                self._record_gap_bucket(c_state, tf, backfill_start)

            # Consume pending ticks only after all awaits so superseding never drops buffered ticks.
            replayed_map = (
                c_state.replayed_tick_tfs
                if c_queue is not None
                else self._replayed_tick_tfs
            )
            if buffered_ticks_override is not None:
                contract_ticks = list(buffered_ticks_override)
                unapplied_ticks = [
                    t for t in contract_ticks if tf not in replayed_map.get(id(t), ())
                ]
            elif c_queue is not None and contract_pending_list is not None:
                self._drain_contract_queue_into_pending(c_state)
                if consume_pending:
                    contract_ticks = list(contract_pending_list)
                    unapplied_ticks = [
                        t for t in contract_ticks if tf not in replayed_map.get(id(t), ())
                    ]
                    contract_pending_list.clear()
                    for t_evt in contract_ticks:
                        c_state.replayed_tick_tfs.pop(id(t_evt), None)
                else:
                    contract_ticks = list(contract_pending_list)
                    unapplied_ticks = [
                        t for t in contract_ticks if tf not in replayed_map.get(id(t), ())
                    ]
            else:
                self._drain_into_contract_buckets(pending_by_contract)
                if consume_pending:
                    contract_ticks = list(pending_by_contract.get(cid, ()))
                    unapplied_ticks = [
                        t for t in contract_ticks if tf not in replayed_map.get(id(t), ())
                    ]
                    contract_ticks = self._consume_pending_contract_ticks(cid)
                else:
                    contract_ticks = list(pending_by_contract.get(cid, ()))
                    unapplied_ticks = [
                        t for t in contract_ticks if tf not in replayed_map.get(id(t), ())
                    ]
            normalized_ticks = [
                NormalizedTick(
                    contract_id=t.contract_id,
                    live_mode=t.live_mode,
                    timestamp_utc_sec=t.timestamp_utc_sec,
                    price=t.price,
                    volume=t.volume,
                )
                for t in unapplied_ticks
            ]

            has_open_unhealed_gap = (
                open_bucket_unhealed
                or any(
                    any(g >= open_bucket_utc_ts for g in bset)
                    for bset in c_state.unhealed_gap_buckets.values()
                )
                or any(
                    gap_ts >= open_bucket_utc_ts
                    for gap_ts in c_state.unhealed_gap_starts.values()
                )
            )
            eff_connected_utc = max(
                (t for t in (self._last_connected_utc, c_state.subscribed_at_utc) if t is not None),
                default=None,
            )
            mark_open_inc = (
                eff_connected_utc is None
                or eff_connected_utc >= open_bucket_utc_ts
                or has_open_unhealed_gap
            )
            merged_hist: dict[int, OHLCVBar] = {b.time: b for b in auth_cached_bars}
            for b in valid_bars:
                merged_hist[b.time] = b
            historical_bars_for_recon = sorted(merged_hist.values(), key=lambda b: b.time)
            flushed_grace: Sequence[AggregatedBarEvent] = ()
            grace_flush_now = eff_now
            with self._forming_lock:
                recon = self._aggregator.reconcile_recovery(
                    contract_id=cid,
                    live_mode=c_state.live_mode,
                    timeframe=tf,
                    historical_bars=historical_bars_for_recon,
                    buffered_ticks=normalized_ticks,
                    now_utc=eff_now,
                    root_symbol=c_state.root_symbol,
                    mark_open_incomplete=mark_open_inc,
                )
                if (
                    self._late_tick_grace_sec > 0
                    and self._aggregator.has_grace_open_bar(cid, c_state.live_mode, tf)
                ):
                    grace_flush_now = max(eff_now, self._clock())
                    if grace_flush_now > eff_now:
                        flushed_grace = self._aggregator.flush_closed_bars(
                            now_utc=grace_flush_now,
                            contract_id=cid,
                            live_mode=c_state.live_mode,
                            timeframe=tf,
                        )
                live_open_bar = self._aggregator.get_open_bar(cid, c_state.live_mode, tf)
                k_rev = (cid.strip().upper(), bool(c_state.live_mode))
                self._forming_revs[k_rev] = self._forming_revs.get(k_rev, 0) + 1
            if not consume_pending:
                for t in unapplied_ticks:
                    replayed_map.setdefault(id(t), set()).add(tf)
        except (asyncio.CancelledError, _StaleGenerationAbort):
            _release_single_tf_active_repair()
            raise
        except Exception:
            _release_single_tf_active_repair()
            if tf == "1m":
                with c_state.interior_lineage_lock:
                    c_state.recent_interior_omission_first_seen.clear()
                    c_state.recent_interior_omission_confirmed.clear()
            if not open_bucket_unhealed:
                self._record_gap_bucket(c_state, tf, backfill_start)
            self._aggregator.mark_active_open_bars_incomplete(cid, c_state.live_mode)
            self._aggregator.mark_open_bucket_incomplete(cid, c_state.live_mode, eff_now)
            raise
        for rej_tick, rej_reason in recon.rejected_ticks:
            had_gap = True
            matched_target = next(
                (
                    t.source_target
                    for t in contract_ticks
                    if t.timestamp_utc_sec == rej_tick.timestamp_utc_sec
                    and t.price == rej_tick.price
                    and t.volume == rej_tick.volume
                ),
                "GatewayTrade",
            )
            self._handle_rejected_live_tick(
                SignalRTickEvent(
                    contract_id=rej_tick.contract_id,
                    live_mode=rej_tick.live_mode,
                    timestamp_utc_sec=rej_tick.timestamp_utc_sec,
                    price=rej_tick.price,
                    volume=rej_tick.volume,
                    source_target=matched_target,
                    received_monotonic=self._mono_clock(),
                ),
                reason=rej_reason,
            )
        # Preserve any unconfirmed tick-closed buckets at or after closed_end (P1-NEW-002),
        # and prevent local-only cached bars from self-healing buffered unconfirmed buckets.
        discarded_in_recon = self._aggregator.pop_discarded_incomplete_bars(
            contract_id=cid, live_mode=c_state.live_mode, timeframe=tf
        )
        discarded_tf_times = {
            d_time
            for _d_cid, _d_live, d_tf, d_time in discarded_in_recon
            if d_tf == tf
        }
        post_window_discarded = [d_time for d_time in discarded_tf_times if d_time >= closed_end]
        in_window_discarded = [
            d_time
            for d_time in discarded_tf_times
            if backfill_start <= d_time < closed_end
        ]
        # Only REST-confirmed (COMPLETE coverage) cached bars or fresh valid REST bars heal gaps.
        valid_cached_times = {
            b.time
            for b in auth_cached_bars
            if b.time not in discarded_tf_times
        }
        present_closed_times = valid_cached_times | {
            b.time for b in valid_bars if b.is_closed
        }
        span_buckets = (
            (closed_end - backfill_start) // timeframe_seconds(tf)
            if closed_end > backfill_start
            else 0
        )
        try:
            if span_buckets > _MAX_SYNC_FIND_MISSING_BUCKETS:
                missing_buckets = await run_in_arbiter(
                    self._find_missing_open_buckets,
                    timeframe=tf,
                    backfill_start=backfill_start,
                    closed_end=closed_end,
                    present_closed_times=present_closed_times,
                    root_symbol=c_state.root_symbol,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
                self._ensure_generation(expected_gen)
            else:
                missing_buckets = self._find_missing_open_buckets(
                    timeframe=tf,
                    backfill_start=backfill_start,
                    closed_end=closed_end,
                    present_closed_times=present_closed_times,
                    root_symbol=c_state.root_symbol,
                )
            self._ensure_generation(expected_gen)
        except BaseException:
            _release_single_tf_active_repair()
            raise
        if failed_sub_spans:
            missing_buckets = [
                b for b in missing_buckets if not any(fs <= b < fe for fs, fe in failed_sub_spans)
            ]
        rest_bar_times = {b.time for b in valid_bars}
        closed_to_persist = [
            evt.bar for evt in recon.closed_bars if evt.bar.time in rest_bar_times
        ]

        async def _write_closed_to_persist() -> None:
            if closed_to_persist:
                fence_guard = self._make_write_fence_guard(
                    expected_gen=expected_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                    allow_overflow_recovery=True,
                )
                write_fenced = False

                def _write_fence_guard() -> bool:
                    nonlocal write_fenced
                    if not fence_guard():
                        write_fenced = True
                        return False
                    return True

                guard_ctx = (
                    self._coordinator.active_fence_guard(_write_fence_guard)
                    if self._coordinator is not None
                    else contextlib.nullcontext()
                )
                with guard_ctx:
                    await self._parquet.upsert_bars(
                        key,
                        closed_to_persist,
                        root_symbol=c_state.root_symbol,
                        now_utc=eff_now,
                        fence_guard=_write_fence_guard,
                    )
                if write_fenced or not fence_guard():
                    raise _StaleGenerationAbort
                self._ensure_generation(
                    expected_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                )

        non_blocking_gap_spans: tuple[tuple[int, int], ...] = ()
        ancient_non_blocking_gap_spans: tuple[tuple[int, int], ...] = ()
        recent_interior_non_blocking_spans: tuple[tuple[int, int], ...] = ()
        clean_spans: list[tuple[int, int]] = []
        blocking_missing: list[int] = []
        if not superseded_by_newer_fence and not gap_from_rest_issues:
            gap_spans = (
                _group_contiguous_bucket_spans(
                    missing_buckets, tf, root_symbol=c_state.root_symbol
                )
                if missing_buckets
                else []
            )
            eligible_gap_spans = _subtract_spans(
                gap_spans, [*pre_repair_defective_spans, *failed_sub_spans]
            )
            discarded_spans = [
                bucket_bounds(d_t, tf, root_symbol=c_state.root_symbol)
                for d_t in in_window_discarded
            ]
            clean_spans = _subtract_spans(
                [(backfill_start, closed_end)] if closed_end > backfill_start else [],
                gap_spans + discarded_spans + failed_sub_spans,
            )
            if repair_fence_seq is not None:
                try:
                    committed = await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key,
                            backfill_start,
                            closed_end,
                            fence_seq=repair_fence_seq,
                            parquet_write=_write_closed_to_persist,
                            extra_complete_spans=clean_spans,
                            extra_gap_spans=eligible_gap_spans,
                        )
                    )
                finally:
                    _release_single_tf_active_repair()
                if committed:
                    if clean_spans:
                        c_state.coverage_heal_seq += 1
                    for c_s, c_e in clean_spans:
                        self._clear_healed_gap_buckets(c_state, tf, c_s, c_e)
                else:
                    had_gap = True
                    if tf == "1m":
                        with c_state.interior_lineage_lock:
                            c_state.recent_interior_omission_first_seen.clear()
                            c_state.recent_interior_omission_confirmed.clear()
            else:
                _release_single_tf_active_repair()
                await _write_closed_to_persist()

            post_cov_rows_early = (
                await self._sqlite.get_coverage_intervals(key) if tf == "1m" else []
            )
            defective_after_early = (
                [
                    (r.start_ts, r.end_ts)
                    for r in post_cov_rows_early
                    if r.status in ("CORRUPTED", "TRUNCATED")
                ]
                if tf == "1m"
                else []
            )
            if tf == "1m":
                c_state.interior_fetch_seq += 1
                cur_fetch_seq = c_state.interior_fetch_seq
                now_mono_t2 = self._mono_clock()
                cur_global_gen = expected_gen
                cur_contract_gen = (
                    expected_contract_gen
                    if expected_contract_gen is not None
                    else c_state.generation
                )
                with c_state.interior_lineage_lock:
                    inflight_overflowed = (
                        c_state.local_overflowed
                        or c_state.interior_lineage_epoch != start_lineage_epoch
                    )
                    if (
                        inflight_overflowed
                        or had_gap
                        or in_window_discarded
                        or post_window_discarded
                    ):
                        c_state.recent_interior_omission_first_seen.clear()
                        c_state.recent_interior_omission_confirmed.clear()
                    for _store in (
                        c_state.recent_interior_omission_first_seen,
                        c_state.recent_interior_omission_confirmed,
                    ):
                        for _k in list(_store.keys()):
                            _fs_mono, _fseq, _ggen, _cgen, _lepoch = _store[_k]
                            if (
                                (now_mono_t2 - _fs_mono) > _RECENT_1M_GAP_BLOCK_WINDOW_SEC
                                or _ggen != cur_global_gen
                                or cur_contract_gen < _cgen
                                or _lepoch != start_lineage_epoch
                            ):
                                _store.pop(_k, None)
                        if len(_store) > _MAX_TRACKED_INTERIOR_OMISSIONS:
                            for _k in sorted(_store, key=lambda k: _store[k][0])[
                                : len(_store) - _MAX_TRACKED_INTERIOR_OMISSIONS
                            ]:
                                _store.pop(_k, None)
                    for _cs, _ce in clean_spans:
                        for _store in (
                            c_state.recent_interior_omission_first_seen,
                            c_state.recent_interior_omission_confirmed,
                        ):
                            for _k in list(_store.keys()):
                                if _cs < _k[1] and _ce > _k[0]:
                                    _store.pop(_k, None)

            if missing_buckets and not had_gap:
                if tf == "1m" and not in_window_discarded and not post_window_discarded:
                    recent_cutoff = closed_end - _RECENT_1M_GAP_BLOCK_WINDOW_SEC
                    all_defective_1m = [*pre_repair_defective_spans, *defective_after_early]
                    complete_1m_starts = {
                        evt.bar.time
                        for evt in recon.closed_bars
                        if backfill_start <= evt.bar.time <= closed_end - 60
                        and any(
                            cs <= evt.bar.time and evt.bar.time + 60 <= ce
                            for cs, ce in clean_spans
                        )
                    }
                    persisted_complete_1m = [
                        (r.start_ts, r.end_ts)
                        for r in post_cov_rows_early
                        if r.status == "COMPLETE" and r.start_ts < r.end_ts
                    ]
                    max_complete_start = (
                        max(complete_1m_starts) if complete_1m_starts else None
                    )
                    missing_runs = _group_contiguous_bucket_spans(
                        missing_buckets, "1m", root_symbol=c_state.root_symbol
                    )
                    ancient_runs: list[tuple[int, int]] = []
                    candidate_t2_runs: list[
                        tuple[tuple[int, int], tuple[float, int, int, int, int]]
                    ] = []
                    blocked_runs: list[tuple[int, int]] = []
                    with c_state.interior_lineage_lock:
                        inflight_overflowed = (
                            c_state.local_overflowed
                            or c_state.interior_lineage_epoch != start_lineage_epoch
                        )
                        for r_s, r_e in missing_runs:
                            if page_res.truncated or page_res.provider_gap or any(
                                ds < r_e and de > r_s for ds, de in all_defective_1m
                            ):
                                c_state.recent_interior_omission_first_seen.pop(
                                    (r_s, r_e), None
                                )
                                c_state.recent_interior_omission_confirmed.pop(
                                    (r_s, r_e), None
                                )
                                blocked_runs.append((r_s, r_e))
                                continue
                            if r_e <= recent_cutoff:
                                ancient_runs.append((r_s, r_e))
                                continue
                            if inflight_overflowed:
                                blocked_runs.append((r_s, r_e))
                                continue
                            left_in_window = (r_s - 60) in complete_1m_starts
                            left_in_persisted = not any(
                                ds < r_s and de > (r_s - 60)
                                for ds, de in all_defective_1m
                            ) and any(
                                cs <= (r_s - 60) and r_s <= ce
                                for cs, ce in persisted_complete_1m
                            )
                            left_session_break = not has_open_session_in_range(
                                r_s - 60, r_s, root_symbol=c_state.root_symbol
                            )
                            left_proven = (
                                left_in_window or left_in_persisted or left_session_break
                            )
                            right_proven = (
                                max_complete_start is not None and r_e <= max_complete_start
                            )
                            run_ok = 0 < (r_e - r_s) <= _MAX_RECENT_INTERIOR_1M_GAP_SEC
                            full_covered = backfill_start <= r_s and r_e <= closed_end
                            if not (full_covered and left_proven and right_proven and run_ok):
                                c_state.recent_interior_omission_first_seen.pop(
                                    (r_s, r_e), None
                                )
                                c_state.recent_interior_omission_confirmed.pop(
                                    (r_s, r_e), None
                                )
                                blocked_runs.append((r_s, r_e))
                                continue
                            prev_rec = c_state.recent_interior_omission_first_seen.get(
                                (r_s, r_e)
                            )
                            if (
                                prev_rec is not None
                                and prev_rec[1] < cur_fetch_seq
                                and prev_rec[4] == start_lineage_epoch
                                and (now_mono_t2 - prev_rec[0])
                                >= _INTERIOR_1M_GAP_RECHECK_DELAY_SEC
                            ):
                                candidate_t2_runs.append(
                                    (
                                        (r_s, r_e),
                                        (
                                            prev_rec[0],
                                            cur_fetch_seq,
                                            cur_global_gen,
                                            cur_contract_gen,
                                            start_lineage_epoch,
                                        ),
                                    )
                                )
                            else:
                                if prev_rec is None:
                                    c_state.recent_interior_omission_first_seen[
                                        (r_s, r_e)
                                    ] = (
                                        now_mono_t2,
                                        cur_fetch_seq,
                                        cur_global_gen,
                                        cur_contract_gen,
                                        start_lineage_epoch,
                                    )
                                blocked_runs.append((r_s, r_e))

                        persisted_recent_pgap = [
                            (max(r.start_ts, recent_cutoff), min(r.end_ts, closed_end))
                            for r in post_cov_rows_early
                            if r.status == "PROVIDER_GAP"
                            and r.end_ts > recent_cutoff
                            and r.start_ts < closed_end
                        ]
                        confirmed_recent = [
                            (max(s, recent_cutoff), min(e, closed_end))
                            for (s, e) in c_state.recent_interior_omission_confirmed
                            if e > recent_cutoff and s < closed_end
                        ]
                        cand_recent = [
                            (max(s, recent_cutoff), min(e, closed_end))
                            for (s, e), _ in candidate_t2_runs
                            if e > recent_cutoff and s < closed_end
                        ]
                        union_recent = _coalesce_spans(
                            [*persisted_recent_pgap, *confirmed_recent, *cand_recent]
                        )
                        total_recent_sec = sum(e - s for s, e in union_recent)
                        confirmed_t2_runs: list[tuple[int, int]] = []
                        if (
                            inflight_overflowed
                            or total_recent_sec > _MAX_AGGREGATE_RECENT_INTERIOR_1M_GAP_SEC
                        ):
                            for _store in (
                                c_state.recent_interior_omission_first_seen,
                                c_state.recent_interior_omission_confirmed,
                            ):
                                for _k in [k for k in _store if k[1] > recent_cutoff]:
                                    _store.pop(_k, None)
                            for (r_s, r_e), _ in candidate_t2_runs:
                                blocked_runs.append((r_s, r_e))
                        else:
                            for (r_s, r_e), _rec in candidate_t2_runs:
                                c_state.recent_interior_omission_confirmed[(r_s, r_e)] = _rec
                                c_state.recent_interior_omission_first_seen[(r_s, r_e)] = _rec
                                confirmed_t2_runs.append((r_s, r_e))
                        for _store in (
                            c_state.recent_interior_omission_first_seen,
                            c_state.recent_interior_omission_confirmed,
                        ):
                            if len(_store) > _MAX_TRACKED_INTERIOR_OMISSIONS:
                                for _k in sorted(_store, key=lambda k: _store[k][0])[
                                    : len(_store) - _MAX_TRACKED_INTERIOR_OMISSIONS
                                ]:
                                    _store.pop(_k, None)

                    ancient_non_blocking_gap_spans = tuple(ancient_runs)
                    recent_interior_non_blocking_spans = tuple(confirmed_t2_runs)
                    non_blocking_gap_spans = tuple(
                        _coalesce_spans([*ancient_runs, *confirmed_t2_runs])
                    )
                    for nb_s, nb_e in non_blocking_gap_spans:
                        self._clear_healed_gap_buckets(c_state, "1m", nb_s, nb_e)
                    for b in missing_buckets:
                        _, b_end = bucket_bounds(b, "1m", root_symbol=c_state.root_symbol)
                        if any(rs <= b and b_end <= re for rs, re in blocked_runs):
                            blocking_missing.append(b)
                    if blocking_missing:
                        if not had_gap:
                            had_gap = True
                            c_state.unresolved_gaps += 1
                        self._record_gap_bucket(c_state, "1m", blocking_missing[0])
                else:
                    if not had_gap:
                        had_gap = True
                        c_state.unresolved_gaps += 1
                    self._record_gap_bucket(c_state, tf, missing_buckets[0])

            if in_window_discarded and not had_gap:
                earliest_in_win = min(in_window_discarded)
                had_gap = True
                c_state.unresolved_gaps += 1
                self._record_gap_bucket(c_state, tf, earliest_in_win)

            if post_window_discarded:
                earliest_post = min(post_window_discarded)
                if not had_gap:
                    had_gap = True
                    c_state.unresolved_gaps += 1
                self._record_gap_bucket(c_state, tf, earliest_post)

            if not had_gap and (
                c_state.unhealed_gap_buckets.get(tf) or tf in c_state.unhealed_gap_starts
            ):
                had_gap = True
                if c_state.unresolved_gaps == 0:
                    c_state.unresolved_gaps += 1

            if (
                not had_gap
                and not post_window_discarded
                and recon.last_closed_bar_time is not None
            ):
                _, wm_bucket_end = bucket_bounds(
                    recon.last_closed_bar_time, tf, root_symbol=c_state.root_symbol
                )
                if any(
                    c_s <= recon.last_closed_bar_time and wm_bucket_end <= c_e
                    for c_s, c_e in clean_spans
                ):
                    if tf == "1m":
                        with c_state.interior_lineage_lock:
                            needs_t2_guard = (
                                bool(recent_interior_non_blocking_spans)
                                or bool(c_state.recent_interior_omission_confirmed)
                                or c_state.local_overflowed
                                or c_state.interior_lineage_epoch != start_lineage_epoch
                            )
                        if needs_t2_guard:
                            @contextlib.contextmanager
                            def _wm_commit_guard_cm() -> Iterator[bool]:
                                with c_state.interior_lineage_lock:
                                    yield (
                                        not c_state.local_overflowed
                                        and c_state.interior_lineage_epoch == start_lineage_epoch
                                    )

                            try:
                                updated_wm = await self._sqlite.upsert_watermark(
                                    key,
                                    recon.last_closed_bar_time,
                                    commit_guard_cm=_wm_commit_guard_cm,
                                )
                            except Exception:
                                with c_state.interior_lineage_lock:
                                    c_state.recent_interior_omission_first_seen.clear()
                                    c_state.recent_interior_omission_confirmed.clear()
                                raise
                        else:
                            updated_wm = await self._sqlite.upsert_watermark(
                                key, recon.last_closed_bar_time
                            )
                        if updated_wm is None:
                            had_gap = True
                            with c_state.interior_lineage_lock:
                                c_state.recent_interior_omission_first_seen.clear()
                                c_state.recent_interior_omission_confirmed.clear()
                            if recent_interior_non_blocking_spans:
                                self._record_gap_bucket(
                                    c_state, "1m", recent_interior_non_blocking_spans[0][0]
                                )
                        else:
                            c_state.watermarks[tf] = updated_wm.last_closed_bar_time
                    else:
                        updated_wm = await self._sqlite.upsert_watermark(
                            key, recon.last_closed_bar_time
                        )
                        if updated_wm is not None:
                            c_state.watermarks[tf] = updated_wm.last_closed_bar_time

            post_cov_rows = await self._sqlite.get_coverage_intervals(key)
            defective_after = [
                (r.start_ts, r.end_ts)
                for r in post_cov_rows
                if r.status in ("CORRUPTED", "TRUNCATED")
            ]
            qualified_non_blocking = _subtract_spans(
                ancient_non_blocking_gap_spans, defective_after
            )
            if qualified_non_blocking:
                fence_guard = self._make_write_fence_guard(
                    expected_gen=expected_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                    allow_overflow_recovery=True,
                )
                delete_fenced = False

                def _delete_fence_guard() -> bool:
                    nonlocal delete_fenced
                    if not fence_guard():
                        delete_fenced = True
                        return False
                    return True

                await self._parquet.delete_bars_in_ranges(
                    key,
                    qualified_non_blocking,
                    root_symbol=c_state.root_symbol,
                    fence_guard=_delete_fence_guard,
                )
                if delete_fenced or not fence_guard():
                    raise _StaleGenerationAbort
            self._ensure_generation(
                expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            unclosed_spans_tf: list[tuple[int, int]] = []
            retired_open_spans: list[tuple[int, int]] = []
            if (
                not had_gap
                and not blocking_missing
                and not in_window_discarded
                and not post_window_discarded
                and not failed_sub_spans
                and not superseded_by_newer_fence
                and not c_state.local_overflowed
            ):
                pending_fences_post = await self._sqlite.get_startup_pending_fences(key=key)
                self._ensure_generation(
                    expected_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                )
                unclosed_corrupted_tf, unclosed_spans_tf = self._collect_unclosed_future_spans(
                    key,
                    cov_rows=post_cov_rows,
                    pending_fences=pending_fences_post,
                    closed_end_ts=closed_end,
                    now_utc=grace_flush_now,
                )
                if (
                    unclosed_corrupted_tf
                    or unclosed_spans_tf
                    or open_bucket_snapshot.target_spans
                    or open_bucket_snapshot.journal_seqs
                    or open_bucket_snapshot.startup_fence_ids
                ):
                    retired_open_spans = await self._retire_open_bucket_versioned(
                        key,
                        snapshot=open_bucket_snapshot,
                        c_state=c_state,
                        expected_gen=expected_gen,
                        expected_contract_gen=expected_contract_gen,
                        cov_rows=post_cov_rows,
                        pending_fences=pending_fences_post,
                        closed_end_ts=closed_end,
                        now_utc=grace_flush_now,
                    )
                    if retired_open_spans:
                        defective_after = [
                            (r.start_ts, r.end_ts)
                            for r in post_cov_rows
                            if r.status in ("CORRUPTED", "TRUNCATED")
                            and not (
                                r.status == "CORRUPTED"
                                and r.start_ts < r.end_ts
                                and r.start_ts >= closed_end
                                and r.end_ts > grace_flush_now
                                and any(
                                    rs <= r.start_ts and r.end_ts <= re
                                    for rs, re in retired_open_spans
                                )
                            )
                        ]
                if (
                    not c_state.local_overflowed
                    and not defective_after
                    and (not unclosed_spans_tf or bool(retired_open_spans))
                ):
                    self._prune_open_bucket_gaps(
                        c_state,
                        tf,
                        closed_end_ts=closed_end,
                        now_utc=grace_flush_now,
                    )
            resolved_spans = _subtract_spans(
                _coalesce_spans([*clean_spans, *qualified_non_blocking]),
                [*defective_after, *failed_sub_spans],
            )
            clear_floor_tf = (
                not had_gap
                and not defective_after
                and not blocking_missing
                and not in_window_discarded
                and not failed_sub_spans
                and (tf != "1m" or not recent_interior_non_blocking_spans)
                and (not has_unknown_floor or backfill_start <= stream_floor)
            )
            did_retire = False
            if resolved_spans:
                await self._journal_retire_resolved_for_stream(
                    key,
                    resolved_spans,
                    allowed_entry_ids=verified_journal_ids,
                )
                await self._sqlite.remove_startup_pending_fence_intervals(
                    key,
                    resolved_spans,
                    clear_unknown_floor=False,
                )
                did_retire = True
            if clear_floor_tf and (
                unknown_floor_snapshot.journal_seqs or unknown_floor_snapshot.sqlite_fence_ids
            ):
                if await self._retire_unknown_floor_proof_based(
                    key,
                    snapshot=unknown_floor_snapshot,
                    c_state=c_state,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                ):
                    did_retire = True
            if did_retire or retired_open_spans:
                await self._refresh_dirty_startup_active()
        elif superseded_by_newer_fence:
            _release_single_tf_active_repair()
            had_gap = True
            if tf == "1m":
                with c_state.interior_lineage_lock:
                    c_state.recent_interior_omission_first_seen.clear()
                    c_state.recent_interior_omission_confirmed.clear()
        else:
            if issues:
                try:
                    q_fence_seq = await self._await_shielded(
                        self._sqlite.commit_quarantine_rule_a(
                            key,
                            backfill_start,
                            corrupted_end,
                            quarantined_count=len(issues),
                            truncated=page_res.truncated,
                            provider_gap=page_res.provider_gap,
                            if_not_superseded_since=repair_fence_seq,
                            parquet_write=_write_closed_to_persist,
                        )
                    )
                finally:
                    _release_single_tf_active_repair()
                if q_fence_seq > 0:
                    await self._sqlite.record_quality_issues(
                        key,
                        issues,
                        commit_fence_guard=self._make_generation_fence_guard(
                            expected_gen=expected_gen,
                            c_state=c_state,
                            expected_contract_gen=expected_contract_gen,
                        ),
                    )
                else:
                    superseded_by_newer_fence = True
            elif repair_fence_seq is not None:
                try:
                    committed = await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key,
                            backfill_start,
                            closed_end,
                            fence_seq=repair_fence_seq,
                            parquet_write=_write_closed_to_persist,
                            terminal_status=(
                                "TRUNCATED" if page_res.truncated else "PROVIDER_GAP"
                            ),
                            truncated=page_res.truncated,
                            provider_gap=page_res.provider_gap,
                        )
                    )
                finally:
                    _release_single_tf_active_repair()
                if not committed:
                    had_gap = True
            else:
                _release_single_tf_active_repair()
                await _write_closed_to_persist()
            if missing_buckets and not had_gap:
                had_gap = True
                c_state.unresolved_gaps += 1
            if in_window_discarded and not had_gap:
                earliest_in_win = min(in_window_discarded)
                had_gap = True
                c_state.unresolved_gaps += 1
                self._record_gap_bucket(c_state, tf, earliest_in_win)
            if post_window_discarded:
                earliest_post = min(post_window_discarded)
                if not had_gap:
                    had_gap = True
                    c_state.unresolved_gaps += 1
                self._record_gap_bucket(c_state, tf, earliest_post)

        for closed_evt in recon.closed_bars:
            self._ensure_generation(expected_gen)
            self._recovered_historical_count += 1
            await self._emit_signal(closed_evt, "RECOVERED_HISTORICAL")

        if flushed_grace:
            self._ensure_generation(expected_gen)
            if deferred_grace_flushes is not None:
                deferred_grace_flushes.extend(flushed_grace)
            else:
                self._enqueue_live_persist_events(
                    flushed_grace,
                    now_utc=grace_flush_now,
                    broadcast=True,
                    expected_gen=expected_gen,
                )

        effective_open_bar = self._resolve_effective_open_bar(
            recon_open_bar=recon.open_bar,
            live_open_bar=live_open_bar,
            cid=cid,
            live_mode=c_state.live_mode,
            timeframe=tf,
            root_symbol=c_state.root_symbol,
        )
        self._publish_or_hold_recovery_open(
            effective_open_bar,
            expected_gen=expected_gen,
            deferred_grace_flushes=deferred_grace_flushes,
        )

        effective_recon = (
            recon
            if effective_open_bar is recon.open_bar
            else replace(recon, open_bar=effective_open_bar)
        )
        if tf == "1m":
            with c_state.interior_lineage_lock:
                handoff_nb_spans = (
                    ancient_non_blocking_gap_spans
                    if (
                        c_state.local_overflowed
                        or c_state.interior_lineage_epoch != start_lineage_epoch
                    )
                    else non_blocking_gap_spans
                )
        else:
            handoff_nb_spans = non_blocking_gap_spans
        return (
            had_gap,
            backfill_start,
            effective_recon,
            bool(recon.closed_bars),
            handoff_nb_spans,
        )

    async def _recover_higher_timeframes_from_1m(
        self,
        *,
        cid: str,
        c_state: ContractFeedRuntime,
        higher_tfs: Sequence[str],
        backfill_start_1m: int,
        recon_1m: Any,
        eff_now: int,
        had_1m_gap: bool,
        expected_gen: int,
        expected_contract_gen: int | None = None,
        non_blocking_1m_gap_spans: Sequence[tuple[int, int]] = (),
        deferred_grace_flushes: list[AggregatedBarEvent] | None = None,
    ) -> bool:
        def _ensure_htf_gen() -> None:
            self._ensure_generation(
                expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )

        _ensure_htf_gen()
        key_1m = StorageDatasetKey("topstepx", c_state.live_mode, cid, "1m")
        htf_open_snapshots: dict[str, _OpenBucketSnapshot] = {}
        htf_sat_snapshots: dict[str, _UnknownFloorSnapshot] = {}
        for htf in higher_tfs:
            key_htf_snap = StorageDatasetKey("topstepx", c_state.live_mode, cid, htf)
            htf_closed_snap = latest_closed_bucket_end_utc(
                eff_now, htf, root_symbol=c_state.root_symbol
            )
            htf_open_jseqs = self._snapshot_unclosed_journal_seqs_for_stream(
                key_htf_snap, closed_end_ts=htf_closed_snap, now_utc=eff_now
            )
            htf_sat_jseqs = self._snapshot_unknown_floor_journal_seqs_for_stream(key_htf_snap)
            htf_cov_snap = await self._sqlite.get_coverage_intervals(key_htf_snap)
            htf_fences_snap = await self._sqlite.get_startup_pending_fences(key=key_htf_snap)
            _ensure_htf_gen()
            htf_open_snapshots[htf] = self._build_open_bucket_snapshot(
                key_htf_snap,
                journal_seqs=htf_open_jseqs,
                cov_rows=htf_cov_snap,
                pending_fences=htf_fences_snap,
                closed_end_ts=htf_closed_snap,
                now_utc=eff_now,
            )
            htf_sat_snapshots[htf] = _UnknownFloorSnapshot(
                journal_seqs=htf_sat_jseqs,
                sqlite_fence_ids=frozenset(
                    int(getattr(f, "id", 0))
                    for f in htf_fences_snap
                    if int(getattr(f, "id", 0)) > 0 and f.reason == "unknown_floor"
                ),
                sqlite_fence_bounds={
                    int(getattr(f, "id", 0)): (int(f.start_ts), int(f.end_ts), str(f.reason))
                    for f in htf_fences_snap
                    if int(getattr(f, "id", 0)) > 0 and f.reason == "unknown_floor"
                },
            )
        htf_candidates = [bucket_open_utc(backfill_start_1m, htf) for htf in higher_tfs]
        htf_candidates.extend(
            bucket_open_utc(c_state.unhealed_gap_starts[htf], htf)
            for htf in higher_tfs
            if htf in c_state.unhealed_gap_starts
        )
        min_htf_start = min(htf_candidates)
        closed_1m_end = latest_closed_bucket_end_utc(
            eff_now, "1m", root_symbol=c_state.root_symbol
        )
        cov_1m = await self._sqlite.get_coverage_intervals(key_1m)
        _ensure_htf_gen()
        confirmed_t2_1m = tuple(
            self._valid_confirmed_tier2_keys(
                c_state,
                cur_global_gen=expected_gen,
                cur_contract_gen=expected_contract_gen,
            )
        )
        cached_1m_raw = await self._parquet.read_bars(
            key_1m,
            start_ts=min_htf_start,
            end_ts=eff_now,
            include_provisional=False,
        )
        _ensure_htf_gen()
        excluded_cached_1m_spans = _coalesce_spans(
            [
                (iv.start_ts, iv.end_ts)
                for iv in cov_1m
                if iv.status in ("CORRUPTED", "TRUNCATED", "PROVIDER_GAP")
                and iv.start_ts < iv.end_ts
            ]
        )
        cached_1m = [
            b
            for b in cached_1m_raw
            if not any(s <= b.time < e for s, e in excluded_cached_1m_spans)
        ]
        merged_1m: dict[int, OHLCVBar] = {b.time: b for b in cached_1m}
        for evt in recon_1m.closed_bars:
            merged_1m[evt.bar.time] = evt.bar
        all_closed_1m = [merged_1m[t] for t in sorted(merged_1m)]
        open_1m_bar = recon_1m.open_bar.bar if recon_1m.open_bar is not None else None

        persisted_non_blocking_1m_spans = _persisted_non_blocking_1m_spans(
            cov_1m,
            closed_1m_end=closed_1m_end,
            window_start=min_htf_start,
            confirmed_recent_interior=confirmed_t2_1m,
        )
        effective_non_blocking_1m_spans = _coalesce_spans(
            [*non_blocking_1m_gap_spans, *persisted_non_blocking_1m_spans]
        )

        recent_cutoff_1m = closed_1m_end - _RECENT_1M_GAP_BLOCK_WINDOW_SEC
        defective_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status in ("CORRUPTED", "TRUNCATED") and iv.start_ts < iv.end_ts
        ]
        verified_recent_interior_pgap_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status == "PROVIDER_GAP"
            and iv.start_ts < iv.end_ts
            and not iv.truncated
            and iv.end_ts > recent_cutoff_1m
            and (iv.start_ts, iv.end_ts) in confirmed_t2_1m
        ]
        blocking_pgap_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status == "PROVIDER_GAP"
            and iv.start_ts < iv.end_ts
            and (
                iv.truncated
                or (
                    iv.end_ts > recent_cutoff_1m
                    and (iv.start_ts, iv.end_ts) not in confirmed_t2_1m
                )
            )
        ]
        verified_ancient_pgap_1m = [
            (iv.start_ts, iv.end_ts)
            for iv in cov_1m
            if iv.status == "PROVIDER_GAP"
            and iv.start_ts < iv.end_ts
            and not iv.truncated
            and iv.end_ts <= recent_cutoff_1m
        ]

        unexcused_missing: list[tuple[int, int]] = []
        if had_1m_gap:
            covered_start_utc = eff_now + 1
        else:
            missing_full = await self._sqlite.compute_missing_ranges(
                key_1m,
                min_htf_start,
                max(min_htf_start, closed_1m_end),
            )
            _ensure_htf_gen()
            unexcused_missing = _subtract_spans(
                missing_full, effective_non_blocking_1m_spans
            )
            if not unexcused_missing:
                covered_start_utc = min_htf_start
            else:
                missing_backfill = await self._sqlite.compute_missing_ranges(
                    key_1m,
                    backfill_start_1m,
                    max(backfill_start_1m, closed_1m_end),
                )
                _ensure_htf_gen()
                backfill_missing = _subtract_spans(
                    missing_backfill, effective_non_blocking_1m_spans
                )
                if not backfill_missing:
                    covered_start_utc = max(
                        (r_end for _, r_end in unexcused_missing if r_end <= backfill_start_1m),
                        default=backfill_start_1m,
                    )
                else:
                    covered_start_utc = eff_now + 1

        recovered_any_closed = False
        for htf in higher_tfs:
            _ensure_htf_gen()
            key_htf = StorageDatasetKey("topstepx", c_state.live_mode, cid, htf)
            verified_htf_journal_seqs = self._snapshot_journal_entry_seqs_for_stream(key_htf)
            verified_htf_journal_ids = frozenset(verified_htf_journal_seqs.keys())
            wm_htf = await self._sqlite.get_watermark(key_htf)
            _ensure_htf_gen()
            if wm_htf is not None:
                _, wm_htf_end = bucket_bounds(
                    wm_htf.last_closed_bar_time, htf, root_symbol=c_state.root_symbol
                )
                wm_htf_auth = await self._sqlite.is_interval_complete(
                    key_htf, wm_htf.last_closed_bar_time, wm_htf_end
                )
                self._ensure_generation(expected_gen)
                self._aggregator.set_last_closed_time(
                    cid,
                    c_state.live_mode,
                    htf,
                    wm_htf.last_closed_bar_time,
                    authoritative=wm_htf_auth,
                )
                c_state.watermarks[htf] = wm_htf.last_closed_bar_time

            htf_flushed_grace: Sequence[AggregatedBarEvent] = ()
            htf_flush_now = eff_now
            with self._forming_lock:
                recon_htf = self._aggregator.reconcile_from_1m_bars(
                    contract_id=cid,
                    live_mode=c_state.live_mode,
                    timeframe=htf,
                    closed_1m_bars=all_closed_1m,
                    open_1m_bar=open_1m_bar,
                    now_utc=eff_now,
                    root_symbol=c_state.root_symbol,
                    covered_start_utc=covered_start_utc,
                    excused_1m_gap_spans=verified_ancient_pgap_1m,
                )
                if (
                    self._late_tick_grace_sec > 0
                    and self._aggregator.has_grace_open_bar(cid, c_state.live_mode, htf)
                ):
                    htf_flush_now = max(eff_now, self._clock())
                    if htf_flush_now > eff_now:
                        htf_flushed_grace = self._aggregator.flush_closed_bars(
                            now_utc=htf_flush_now,
                            contract_id=cid,
                            live_mode=c_state.live_mode,
                            timeframe=htf,
                        )
                        htf_discarded = self._aggregator.pop_discarded_incomplete_bars(
                            contract_id=cid, live_mode=c_state.live_mode, timeframe=htf
                        )
                        for _dc, _dl, _dtf, d_time in htf_discarded:
                            c_state.unresolved_gaps += 1
                            self._record_gap_bucket(c_state, htf, d_time)
                htf_live_open_bar = self._aggregator.get_open_bar(cid, c_state.live_mode, htf)
                forming_k = (cid.strip().upper(), bool(c_state.live_mode))
                self._forming_revs[forming_k] = self._forming_revs.get(forming_k, 0) + 1
            htf_closed_end = latest_closed_bucket_end_utc(
                eff_now, htf, root_symbol=c_state.root_symbol
            )
            overlapping_htf_buckets, overlapping_htf_spans = (
                _overlapping_htf_bucket_spans(
                    effective_non_blocking_1m_spans,
                    htf,
                    horizon_end=htf_closed_end,
                    root_symbol=c_state.root_symbol,
                )
                if effective_non_blocking_1m_spans
                else (set(), [])
            )
            real_rejected_bars = [
                item
                for item in recon_htf.rejected_bars
                if not (
                    item[0] in overlapping_htf_buckets
                    and item[1] == "incomplete_htf_source_bars"
                )
            ]
            if real_rejected_bars:
                htf_issues: list[QualityIssueInput] = []
                for rej_time, rej_code, rej_detail in real_rejected_bars:
                    _, rej_end = bucket_bounds(rej_time, htf, root_symbol=c_state.root_symbol)
                    safe_detail = self._redact(rej_detail)
                    htf_issues.append(
                        QualityIssueInput(
                            bar_time=rej_time,
                            interval_start=rej_time,
                            interval_end=rej_end,
                            issue_code=rej_code,
                            detail=safe_detail,
                            raw_payload=safe_detail[:2048],
                        )
                    )
                    await self._await_shielded(
                        self._sqlite.commit_quarantine_rule_a(
                            key_htf,
                            rej_time,
                            rej_end,
                            quarantined_count=1,
                        )
                    )
                    self._record_gap_bucket(c_state, htf, rej_time)
                    c_state.unresolved_gaps += 1
                    c_state.last_error = safe_detail
                    self._last_error = safe_detail
                _ensure_htf_gen()
                await self._sqlite.record_quality_issues(
                    key_htf,
                    htf_issues,
                    commit_fence_guard=self._make_generation_fence_guard(
                        expected_gen=expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    ),
                )
                _ensure_htf_gen()

            closed_htf = [evt.bar for evt in recon_htf.closed_bars]

            async def _write_htf_closed(
                _key_htf: StorageDatasetKey = key_htf,
                _closed_htf: list[OHLCVBar] = closed_htf,
            ) -> None:
                if _closed_htf:
                    _ensure_htf_gen()
                    fence_guard = self._make_write_fence_guard(
                        expected_gen=expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                        allow_overflow_recovery=True,
                    )
                    outer_guard = (
                        self._coordinator.get_active_fence_guard()
                        if self._coordinator is not None
                        else None
                    )
                    htf_fenced = False
                    outer_fenced = False

                    def _htf_fence_guard() -> bool:
                        nonlocal htf_fenced, outer_fenced
                        if outer_guard is not None and not outer_guard():
                            outer_fenced = True
                            return False
                        if not fence_guard():
                            htf_fenced = True
                            return False
                        return True

                    guard_ctx = (
                        self._coordinator.active_fence_guard(_htf_fence_guard)
                        if self._coordinator is not None
                        else contextlib.nullcontext()
                    )
                    with guard_ctx:
                        await self._parquet.upsert_bars(
                            _key_htf,
                            _closed_htf,
                            root_symbol=c_state.root_symbol,
                            now_utc=eff_now,
                            fence_guard=_htf_fence_guard,
                        )
                    if htf_fenced or not fence_guard():
                        raise _StaleGenerationAbort
                    if outer_fenced or (outer_guard is not None and not outer_guard()):
                        return
                    _ensure_htf_gen()

            async def _delete_htf_ranges(
                ranges_to_del: Sequence[tuple[int, int]],
                *,
                _key_htf: StorageDatasetKey = key_htf,
                extra_guard: Callable[[], bool] | None = None,
            ) -> bool:
                if not ranges_to_del:
                    return True
                _ensure_htf_gen()
                htf_del_guard = self._make_write_fence_guard(
                    expected_gen=expected_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                    allow_overflow_recovery=True,
                )
                outer_guard = (
                    self._coordinator.get_active_fence_guard()
                    if self._coordinator is not None
                    else None
                )
                htf_del_fenced = False
                outer_fenced = False
                extra_fenced = False

                def _htf_del_fence_guard() -> bool:
                    nonlocal htf_del_fenced, outer_fenced, extra_fenced
                    if outer_guard is not None and not outer_guard():
                        outer_fenced = True
                        return False
                    if not htf_del_guard():
                        htf_del_fenced = True
                        return False
                    if extra_guard is not None and not extra_guard():
                        extra_fenced = True
                        return False
                    return True

                del_ctx = (
                    self._coordinator.active_fence_guard(_htf_del_fence_guard)
                    if self._coordinator is not None
                    else contextlib.nullcontext()
                )
                with del_ctx:
                    await self._parquet.delete_bars_in_ranges(
                        _key_htf,
                        ranges_to_del,
                        root_symbol=c_state.root_symbol,
                        fence_guard=_htf_del_fence_guard,
                    )
                if htf_del_fenced or not htf_del_guard():
                    raise _StaleGenerationAbort
                if outer_fenced or (outer_guard is not None and not outer_guard()):
                    return False
                if extra_fenced or (extra_guard is not None and not extra_guard()):
                    return False
                _ensure_htf_gen()
                return True

            clean_committed_spans: list[tuple[int, int]] = []
            healed_case_a_spans: list[tuple[int, int]] = []
            healed_case_b_spans: list[tuple[int, int]] = []
            mutated_gap_spans: list[tuple[int, int]] = []
            skipped_or_unproven_pgap_spans: list[tuple[int, int]] = []
            signal_blocked_spans: list[tuple[int, int]] = []
            htf_gap_start = c_state.unhealed_gap_starts.get(htf)
            htf_clean = (
                not had_1m_gap
                and not real_rejected_bars
                and "1m" not in c_state.unhealed_gap_starts
                and (
                    htf_gap_start is None
                    or covered_start_utc <= bucket_open_utc(htf_gap_start, htf)
                )
            )
            if htf_clean:
                if overlapping_htf_spans:
                    is_15m_aligned = htf in _HTF_15M_ALIGNED_TFS
                    key_15m = StorageDatasetKey("topstepx", c_state.live_mode, cid, "15m")
                    keys_to_read = [key_htf, key_15m] if is_15m_aligned else [key_htf]
                    cov_batch = await self._sqlite.get_coverage_intervals_batch(keys_to_read)
                    _ensure_htf_gen()
                    cov_htf = cov_batch[key_htf]
                    corrupted_htf = [
                        (iv.start_ts, iv.end_ts)
                        for iv in cov_htf
                        if iv.status == "CORRUPTED" and iv.start_ts < iv.end_ts
                    ]
                    truncated_htf = [
                        (iv.start_ts, iv.end_ts)
                        for iv in cov_htf
                        if iv.status == "TRUNCATED" and iv.start_ts < iv.end_ts
                    ]
                    strict_lane_htf = [
                        (iv.start_ts, iv.end_ts)
                        for iv in cov_htf
                        if iv.status == "CORRUPTED"
                        and getattr(iv, "repair_reason", "") in _STRICT_LANE_REPAIR_REASONS
                        and iv.start_ts < iv.end_ts
                    ]
                    strict_lane_htf_c = _coalesce_spans(strict_lane_htf)
                    strict_lane_htf_ends = [e for _, e in strict_lane_htf_c]
                    defective_htf = [
                        (iv.start_ts, iv.end_ts)
                        for iv in cov_htf
                        if iv.status in ("CORRUPTED", "TRUNCATED")
                    ]
                    complete_htf = _coalesce_spans(
                        [
                            (iv.start_ts, iv.end_ts)
                            for iv in cov_htf
                            if iv.status == "COMPLETE" and iv.start_ts < iv.end_ts
                        ]
                    )
                    corrupted_htf_c = _coalesce_spans(corrupted_htf)
                    corrupted_htf_ends = [e for _, e in corrupted_htf_c]
                    truncated_htf_c = _coalesce_spans(truncated_htf)
                    truncated_htf_ends = [e for _, e in truncated_htf_c]
                    defective_1m_c = _coalesce_spans(defective_1m)
                    defective_1m_ends = [e for _, e in defective_1m_c]
                    blocking_pgap_1m_c = _coalesce_spans(blocking_pgap_1m)
                    blocking_pgap_1m_ends = [e for _, e in blocking_pgap_1m_c]
                    verified_ancient_pgap_1m_c = _coalesce_spans(verified_ancient_pgap_1m)
                    verified_ancient_pgap_1m_ends = [e for _, e in verified_ancient_pgap_1m_c]
                    unexcused_missing_c = _coalesce_spans(unexcused_missing)
                    unexcused_missing_ends = [e for _, e in unexcused_missing_c]
                    protected_htf_c = _coalesce_spans([*defective_htf, *complete_htf])
                    protected_htf_ends = [e for _, e in protected_htf_c]
                    defective_15m = (
                        [
                            (iv.start_ts, iv.end_ts)
                            for iv in cov_batch[key_15m]
                            if iv.status in DEFECTIVE_COVERAGE_STATUSES
                        ]
                        if is_15m_aligned
                        else []
                    )
                    complete_15m_spans_fresh = (
                        _coalesce_spans(
                            [
                                (iv.start_ts, iv.end_ts)
                                for iv in cov_batch[key_15m]
                                if iv.status == "COMPLETE" and iv.start_ts < iv.end_ts
                            ]
                        )
                        if is_15m_aligned
                        else []
                    )
                    complete_15m_starts = [s for s, _ in complete_15m_spans_fresh]
                    healed_case_a_bars: list[OHLCVBar] = []
                    pending_pgap_spans_to_record: list[tuple[int, int]] = []
                    for b_ts in sorted(overlapping_htf_buckets):
                        b_s, b_e = bucket_bounds(
                            b_ts, htf, root_symbol=c_state.root_symbol
                        )
                        if strict_lane_htf_c and _any_span_overlaps_sorted(
                            strict_lane_htf_c, strict_lane_htf_ends, b_s, b_e
                        ):
                            continue
                        overlaps_corrupted = _any_span_overlaps_sorted(
                            corrupted_htf_c, corrupted_htf_ends, b_s, b_e
                        )
                        overlaps_truncated = _any_span_overlaps_sorted(
                            truncated_htf_c, truncated_htf_ends, b_s, b_e
                        )
                        if overlaps_corrupted and not overlaps_truncated:
                            if (
                                _any_span_overlaps_sorted(
                                    defective_1m_c, defective_1m_ends, b_s, b_e
                                )
                                or _any_span_overlaps_sorted(
                                    blocking_pgap_1m_c, blocking_pgap_1m_ends, b_s, b_e
                                )
                                or not _any_span_overlaps_sorted(
                                    verified_ancient_pgap_1m_c,
                                    verified_ancient_pgap_1m_ends,
                                    b_s,
                                    b_e,
                                )
                            ):
                                continue
                            if (
                                is_15m_aligned
                                and complete_15m_spans_fresh
                                and _spans_cover_sorted(
                                    complete_15m_spans_fresh, complete_15m_starts, b_s, b_e
                                )
                            ):
                                source_15m_seq, source_15m_upd = (
                                    await self._sqlite.capture_coverage_snapshot(
                                        key_15m, b_s, b_e
                                    )
                                )
                                _ensure_htf_gen()
                                raw_15m_bucket = await self._parquet.read_bars(
                                    key_15m,
                                    start_ts=b_s,
                                    end_ts=b_e,
                                    include_provisional=False,
                                )
                                _ensure_htf_gen()
                                clean_15m_bucket = filter_clean_closed_bars(
                                    raw_15m_bucket,
                                    timeframe="15m",
                                    root_symbol=c_state.root_symbol,
                                    horizon_close_utc=b_e,
                                    defective_ranges=defective_15m,
                                )
                                source_15m_valid = True
                                for src_bar in clean_15m_bucket:
                                    src_open, src_end = bucket_bounds(
                                        src_bar.time,
                                        "15m",
                                        root_symbol=c_state.root_symbol,
                                    )
                                    if src_end <= b_s or src_bar.time >= b_e:
                                        continue
                                    issue_code: str | None = None
                                    issue_detail: str | None = None
                                    if bucket_open_utc(src_bar.time, "15m") != src_bar.time:
                                        issue_code = "unaligned_bar_timestamp"
                                        issue_detail = (
                                            f"Off-boundary 15m source bar {src_bar.time} "
                                            f"in [{src_open}, {src_end})"
                                        )
                                    else:
                                        val_15m = validate_ohlcv_bar(
                                            {
                                                "time": src_bar.time,
                                                "open": src_bar.open,
                                                "high": src_bar.high,
                                                "low": src_bar.low,
                                                "close": src_bar.close,
                                                "volume": src_bar.volume,
                                                "is_closed": src_bar.is_closed,
                                            },
                                            is_closed=True,
                                            now_utc=eff_now,
                                        )
                                        if not val_15m.is_valid or val_15m.bar is None:
                                            issue_code = val_15m.issue_code or "invalid_record"
                                            issue_detail = (
                                                val_15m.issue_detail
                                                or f"Invalid 15m source bar at {src_bar.time}"
                                            )
                                    if issue_code is not None and issue_detail is not None:
                                        src_s, src_e = (
                                            (src_open, src_end)
                                            if src_end > src_open
                                            else (src_bar.time, src_bar.time + 900)
                                        )
                                        safe_detail = self._redact(issue_detail)
                                        safe_bar_time = (
                                            src_bar.time
                                            if -(2**63) <= src_bar.time <= (2**63 - 1)
                                            else None
                                        )
                                        await self._sqlite.record_quality_issues(
                                            key_15m,
                                            [
                                                QualityIssueInput(
                                                    bar_time=safe_bar_time,
                                                    interval_start=src_s,
                                                    interval_end=src_e,
                                                    issue_code=issue_code,
                                                    detail=safe_detail,
                                                    raw_payload=safe_detail[:2048],
                                                )
                                            ],
                                            commit_fence_guard=self._make_generation_fence_guard(
                                                expected_gen=expected_gen,
                                                c_state=c_state,
                                                expected_contract_gen=expected_contract_gen,
                                            ),
                                        )
                                        _ensure_htf_gen()
                                        await self._record_coverage_locked(
                                            key_15m,
                                            src_s,
                                            src_e,
                                            status="CORRUPTED",
                                            quarantined_count=1,
                                            expected_gen=expected_gen,
                                            c_state=c_state,
                                            expected_contract_gen=expected_contract_gen,
                                        )
                                        _ensure_htf_gen()
                                        defective_15m.append((src_s, src_e))
                                        complete_15m_spans_fresh = _subtract_spans(
                                            complete_15m_spans_fresh, [(src_s, src_e)]
                                        )
                                        source_15m_valid = False
                                        break
                                if not source_15m_valid:
                                    continue
                                resampled_bucket = resample_complete_buckets(
                                    clean_15m_bucket,
                                    source_tf="15m",
                                    target_tf=htf,
                                    root_symbol=c_state.root_symbol,
                                    horizon_close_utc=b_e,
                                    defective_target_ranges=truncated_htf,
                                )
                                healed_bars = [
                                    bar for bar in resampled_bucket if bar.time == b_s
                                ]
                                if healed_bars:
                                    _ensure_htf_gen()
                                    commit_guard = self._make_write_fence_guard(
                                        expected_gen=expected_gen,
                                        c_state=c_state,
                                        expected_contract_gen=expected_contract_gen,
                                        allow_overflow_recovery=True,
                                    )
                                    self._sqlite.claim_active_repair(key_htf)
                                    htf_fence: int | None = None
                                    try:
                                        htf_fence = await self._await_shielded(
                                            self._sqlite.begin_paired_repair(
                                                key_htf,
                                                b_s,
                                                b_e,
                                                require_existing_corrupted=True,
                                                require_1m_verified_ancient=(
                                                    key_1m,
                                                    recent_cutoff_1m,
                                                ),
                                                require_1m_full_cover=False,
                                                preserve_complete_subspans=True,
                                            )
                                        )
                                        self._sqlite.register_active_repair_fence(htf_fence)
                                        _ensure_htf_gen()
                                        if htf_fence is None:
                                            continue
                                        committed = await self._await_shielded(
                                            self._sqlite.commit_paired_repair(
                                                key_htf,
                                                b_s,
                                                b_e,
                                                fence_seq=htf_fence,
                                                parquet_write=(
                                                    lambda hb=healed_bars: _write_htf_closed(
                                                        _closed_htf=hb
                                                    )
                                                ),
                                                commit_fence_guard=commit_guard,
                                                require_source_complete_key=key_15m,
                                                require_source_snapshot=(
                                                    key_15m,
                                                    source_15m_seq,
                                                    source_15m_upd,
                                                ),
                                                require_1m_verified_ancient=(
                                                    key_1m,
                                                    recent_cutoff_1m,
                                                ),
                                                require_1m_full_cover=False,
                                            )
                                        )
                                    finally:
                                        self._sqlite.release_active_repair(key_htf, htf_fence)
                                    _ensure_htf_gen()
                                    if not commit_guard():
                                        raise _StaleGenerationAbort
                                    if committed:
                                        c_state.coverage_heal_seq += 1
                                        self._clear_healed_gap_buckets(
                                            c_state, htf, b_s, b_e
                                        )
                                        healed_case_a_spans.append((b_s, b_e))
                                        healed_case_a_bars.extend(healed_bars)
                                        recovered_any_closed = True
                            else:
                                has_pre_missing_1m = False
                                if b_s < min_htf_start and closed_1m_end > b_s:
                                    pre_missing = await self._sqlite.compute_missing_ranges(
                                        key_1m,
                                        b_s,
                                        min(b_e, min_htf_start, closed_1m_end),
                                    )
                                    _ensure_htf_gen()
                                    has_pre_missing_1m = bool(
                                        _subtract_spans(
                                            pre_missing, effective_non_blocking_1m_spans
                                        )
                                    )
                                if (
                                    has_pre_missing_1m
                                    or _any_span_overlaps_sorted(
                                        unexcused_missing_c, unexcused_missing_ends, b_s, b_e
                                    )
                                ):
                                    continue
                                _ensure_htf_gen()
                                commit_guard = self._make_write_fence_guard(
                                    expected_gen=expected_gen,
                                    c_state=c_state,
                                    expected_contract_gen=expected_contract_gen,
                                    allow_overflow_recovery=True,
                                )
                                self._sqlite.claim_active_repair(key_htf)
                                htf_fence_b: int | None = None
                                try:
                                    htf_fence_b = await self._await_shielded(
                                        self._sqlite.begin_paired_repair(
                                            key_htf,
                                            b_s,
                                            b_e,
                                            require_existing_corrupted=True,
                                            require_1m_verified_ancient=(
                                                key_1m,
                                                recent_cutoff_1m,
                                            ),
                                            forbid_source_complete_key=(
                                                key_15m if is_15m_aligned else None
                                            ),
                                            preserve_complete_subspans=True,
                                        )
                                    )
                                    self._sqlite.register_active_repair_fence(htf_fence_b)
                                    _ensure_htf_gen()
                                    if htf_fence_b is None:
                                        continue
                                    fence_spans_b = await self._sqlite.get_repair_fence_spans(
                                        key_htf, htf_fence_b
                                    )
                                    _ensure_htf_gen()
                                    if not fence_spans_b:
                                        await self._await_shielded(
                                            self._sqlite.abort_abandoned_paired_repair(
                                                key_htf,
                                                htf_fence_b,
                                                commit_fence_guard=commit_guard,
                                            )
                                        )
                                        continue
                                    committed = await self._await_shielded(
                                        self._sqlite.commit_paired_repair(
                                            key_htf,
                                            b_s,
                                            b_e,
                                            fence_seq=htf_fence_b,
                                            parquet_write=lambda fs=fence_spans_b: (
                                                _delete_htf_ranges(fs)
                                            ),
                                            terminal_status="PROVIDER_GAP",
                                            provider_gap=True,
                                            commit_fence_guard=commit_guard,
                                            require_1m_verified_ancient=(
                                                key_1m,
                                                recent_cutoff_1m,
                                            ),
                                            forbid_source_complete_key=(
                                                key_15m if is_15m_aligned else None
                                            ),
                                        )
                                    )
                                finally:
                                    self._sqlite.release_active_repair(key_htf, htf_fence_b)
                                _ensure_htf_gen()
                                if not commit_guard():
                                    raise _StaleGenerationAbort
                                if committed:
                                    c_state.coverage_heal_seq += 1
                                    self._clear_healed_gap_buckets(
                                        c_state, htf, b_s, b_e
                                    )
                                    existing_affected = c_state.affected_intervals.get(htf)
                                    if existing_affected:
                                        remaining_affected = set(
                                            _subtract_spans(
                                                sorted(existing_affected), [(b_s, b_e)]
                                            )
                                        )
                                        if remaining_affected:
                                            c_state.affected_intervals[htf] = (
                                                remaining_affected
                                            )
                                        else:
                                            c_state.affected_intervals.pop(htf, None)
                                    healed_case_b_spans.append((b_s, b_e))
                            continue
                        if (
                            is_15m_aligned
                            and complete_15m_spans_fresh
                            and _spans_cover_sorted(
                                complete_15m_spans_fresh, complete_15m_starts, b_s, b_e
                            )
                        ):
                            continue
                        pending_pgap_spans_to_record.extend(
                            _subtract_single_span_sorted(
                                b_s, b_e, protected_htf_c, protected_htf_ends
                            )
                        )
                    if pending_pgap_spans_to_record:
                        mutated_gap_spans = await self._record_provider_gaps_batch_locked(
                            key_htf,
                            pending_pgap_spans_to_record,
                            expected_gen=expected_gen,
                            c_state=c_state,
                            expected_contract_gen=expected_contract_gen,
                            skip_if_complete=True,
                            skip_if_source_complete_key=(
                                key_15m if is_15m_aligned else None
                            ),
                        )
                    skipped_or_unproven_pgap_spans = _subtract_spans_fast(
                        overlapping_htf_spans,
                        [*healed_case_b_spans, *mutated_gap_spans],
                    )
                    healed_or_nondefective_gaps = _subtract_spans_fast(
                        overlapping_htf_spans,
                        _subtract_spans_fast(
                            defective_htf,
                            _coalesce_spans([*healed_case_a_spans, *healed_case_b_spans]),
                        ),
                    )
                    for g_s, g_e in healed_or_nondefective_gaps:
                        self._clear_healed_gap_buckets(c_state, htf, g_s, g_e)
                    clean_htf_spans = _subtract_spans_fast(
                        [(covered_start_utc, htf_closed_end)]
                        if htf_closed_end > covered_start_utc
                        else [],
                        overlapping_htf_spans,
                    )
                    if clean_htf_spans:
                        clean_span_bars = _filter_bars_in_spans(closed_htf, clean_htf_spans)
                        clean_closed_htf: list[int] = []
                        clean_starts = [c_s for c_s, _ in clean_htf_spans]
                        n_clean_spans = len(clean_htf_spans)
                        for b in closed_htf:
                            c_idx = bisect_right(clean_starts, b.time) - 1
                            if (
                                0 <= c_idx < n_clean_spans
                                and clean_htf_spans[c_idx][1] > b.time
                            ):
                                _, b_end_ts = bucket_bounds(
                                    b.time, htf, root_symbol=c_state.root_symbol
                                )
                                if b_end_ts <= clean_htf_spans[c_idx][1]:
                                    clean_closed_htf.append(b.time)
                        clean_closed_htf.extend(b.time for b in healed_case_a_bars)
                        target_wm_time = (
                            max(clean_closed_htf)
                            if clean_closed_htf
                            else recon_htf.last_closed_bar_time
                        )
                        wm_eligible_spans = _coalesce_spans(
                            [*clean_htf_spans, *healed_case_a_spans]
                        )
                        wm_to_commit: int | None = None
                        if target_wm_time is not None:
                            _, wm_htf_end = bucket_bounds(
                                target_wm_time,
                                htf,
                                root_symbol=c_state.root_symbol,
                            )
                            if any(
                                c_s <= target_wm_time and wm_htf_end <= c_e
                                for c_s, c_e in wm_eligible_spans
                            ):
                                wm_to_commit = target_wm_time
                        clean_commit_guard = self._make_write_fence_guard(
                            expected_gen=expected_gen,
                            c_state=c_state,
                            expected_contract_gen=expected_contract_gen,
                            allow_overflow_recovery=True,
                        )
                        self._sqlite.claim_active_repair(key_htf)
                        htf_fence: int | None = None
                        try:
                            htf_fence = await self._await_shielded(
                                self._sqlite.begin_paired_repair_spans(
                                    key_htf,
                                    clean_htf_spans,
                                    commit_fence_guard=clean_commit_guard,
                                )
                            )
                            self._sqlite.register_active_repair_fence(htf_fence)
                            _ensure_htf_gen()
                            if htf_fence > 0:
                                committed = await self._await_shielded(
                                    self._sqlite.commit_paired_repair(
                                        key_htf,
                                        clean_htf_spans[0][0],
                                        clean_htf_spans[0][0],
                                        fence_seq=htf_fence,
                                        parquet_write=(
                                            (
                                                lambda cb=clean_span_bars: _write_htf_closed(
                                                    _closed_htf=cb
                                                )
                                            )
                                            if clean_span_bars
                                            else None
                                        ),
                                        extra_complete_spans=clean_htf_spans,
                                        commit_fence_guard=clean_commit_guard,
                                        watermark_bar_time=wm_to_commit,
                                    )
                                )
                                if committed:
                                    c_state.coverage_heal_seq += 1
                                    for c_s, c_e in clean_htf_spans:
                                        self._clear_healed_gap_buckets(c_state, htf, c_s, c_e)
                                    clean_committed_spans = list(clean_htf_spans)
                                    if clean_span_bars:
                                        recovered_any_closed = True
                        except PairedRepairAbortedError as exc:
                            if not clean_commit_guard():
                                raise _StaleGenerationAbort from exc
                        finally:
                            self._sqlite.release_active_repair(key_htf, htf_fence)
                        _ensure_htf_gen()
                        if not clean_commit_guard():
                            raise _StaleGenerationAbort
                        if clean_committed_spans:
                            if wm_to_commit is not None:
                                wm_after = await self._sqlite.get_watermark(key_htf)
                                _ensure_htf_gen()
                                eff_wm_time = (
                                    wm_after.last_closed_bar_time
                                    if wm_after is not None
                                    else wm_to_commit
                                )
                                c_state.watermarks[htf] = eff_wm_time
                                self._aggregator.set_last_closed_time(
                                    cid,
                                    c_state.live_mode,
                                    htf,
                                    eff_wm_time,
                                    authoritative=True,
                                )
                        else:
                            if htf_fence is not None and htf_fence > 0:
                                await self._await_shielded(
                                    self._sqlite.abort_abandoned_paired_repair(
                                        key_htf, htf_fence, commit_fence_guard=clean_commit_guard
                                    )
                                )
                            htf_clean = False
                            c_state.unresolved_gaps += 1
                            signal_blocked_spans.extend(clean_htf_spans)
                    else:
                        overlapping_c = _coalesce_spans(overlapping_htf_spans)
                        overlapping_ends = [e for _, e in overlapping_c]
                        non_overlapping_htf = [
                            b
                            for b in closed_htf
                            if not _any_span_overlaps_sorted(
                                overlapping_c, overlapping_ends, b.time, b.time + 1
                            )
                        ]
                        if non_overlapping_htf:
                            await _write_htf_closed(_closed_htf=non_overlapping_htf)
                            recovered_any_closed = True
                        _ensure_htf_gen()
                        fallback_wm_times = [b.time for b in healed_case_a_bars]
                        target_wm_time = (
                            max(fallback_wm_times)
                            if fallback_wm_times
                            else recon_htf.last_closed_bar_time
                        )
                        if target_wm_time is not None and healed_case_a_spans:
                            _, wm_htf_end = bucket_bounds(
                                target_wm_time,
                                htf,
                                root_symbol=c_state.root_symbol,
                            )
                            if any(
                                c_s <= target_wm_time and wm_htf_end <= c_e
                                for c_s, c_e in _coalesce_spans(healed_case_a_spans)
                            ):
                                updated_wm = await self._sqlite.upsert_watermark(
                                    key_htf, target_wm_time
                                )
                                _ensure_htf_gen()
                                c_state.watermarks[htf] = updated_wm.last_closed_bar_time
                                self._aggregator.set_last_closed_time(
                                    cid,
                                    c_state.live_mode,
                                    htf,
                                    updated_wm.last_closed_bar_time,
                                    authoritative=True,
                                )
                    _ensure_htf_gen()
                else:
                    if htf_closed_end > covered_start_utc:
                        plain_commit_guard = self._make_write_fence_guard(
                            expected_gen=expected_gen,
                            c_state=c_state,
                            expected_contract_gen=expected_contract_gen,
                            allow_overflow_recovery=True,
                        )
                        self._sqlite.claim_active_repair(key_htf)
                        htf_fence_c: int | None = None
                        committed_plain = False
                        try:
                            htf_fence_c = await self._await_shielded(
                                self._sqlite.begin_paired_repair(
                                    key_htf, covered_start_utc, htf_closed_end
                                )
                            )
                            self._sqlite.register_active_repair_fence(htf_fence_c)
                            committed_plain = await self._await_shielded(
                                self._sqlite.commit_paired_repair(
                                    key_htf,
                                    covered_start_utc,
                                    htf_closed_end,
                                    fence_seq=htf_fence_c,
                                    parquet_write=_write_htf_closed,
                                )
                            )
                        except PairedRepairAbortedError as exc:
                            # P1-004: Strict-lane markers on intraday HTFs reject ordinary begin.
                            if not plain_commit_guard():
                                raise _StaleGenerationAbort from exc
                        finally:
                            self._sqlite.release_active_repair(key_htf, htf_fence_c)
                        _ensure_htf_gen()
                        if committed_plain:
                            clean_committed_spans.append((covered_start_utc, htf_closed_end))
                            c_state.coverage_heal_seq += 1
                            if closed_htf:
                                recovered_any_closed = True
                            self._clear_healed_gap_buckets(
                                c_state, htf, covered_start_utc, htf_closed_end
                            )
                            if recon_htf.last_closed_bar_time is not None:
                                _ensure_htf_gen()
                                updated_wm = await self._sqlite.upsert_watermark(
                                    key_htf, recon_htf.last_closed_bar_time
                                )
                                _ensure_htf_gen()
                                c_state.watermarks[htf] = updated_wm.last_closed_bar_time
                        else:
                            htf_clean = False
                            c_state.unresolved_gaps += 1
                            signal_blocked_spans.append((covered_start_utc, htf_closed_end))
                    else:
                        await _write_htf_closed()
                        _ensure_htf_gen()
                        if closed_htf:
                            recovered_any_closed = True
                        self._clear_healed_gap_buckets(
                            c_state, htf, covered_start_utc, htf_closed_end
                        )
                        if recon_htf.last_closed_bar_time is not None:
                            _ensure_htf_gen()
                            updated_wm = await self._sqlite.upsert_watermark(
                                key_htf, recon_htf.last_closed_bar_time
                            )
                            _ensure_htf_gen()
                            c_state.watermarks[htf] = updated_wm.last_closed_bar_time
            else:
                await _write_htf_closed()
                if closed_htf:
                    recovered_any_closed = True

            _ensure_htf_gen()
            post_cov_rows_htf = await self._sqlite.get_coverage_intervals(key_htf)
            _ensure_htf_gen()
            defective_htf = [
                (r.start_ts, r.end_ts)
                for r in post_cov_rows_htf
                if r.status in ("CORRUPTED", "TRUNCATED")
            ]
            closed_1m_horizon = latest_closed_bucket_end_utc(
                eff_now, "1m", root_symbol=c_state.root_symbol
            )
            recent_cutoff_htf = closed_1m_horizon - 900
            complete_htf_post = _coalesce_spans(
                [
                    (r.start_ts, r.end_ts)
                    for r in post_cov_rows_htf
                    if r.status == "COMPLETE" and r.start_ts < r.end_ts
                ]
            )
            pending_fences_htf = await self._sqlite.get_startup_pending_fences(key=key_htf)
            _ensure_htf_gen()

            defective_1m_post_c = _coalesce_spans(defective_1m)
            defective_1m_post_ends = [e for _, e in defective_1m_post_c]
            blocking_pgap_1m_post_c = _coalesce_spans(blocking_pgap_1m)
            blocking_pgap_1m_post_ends = [e for _, e in blocking_pgap_1m_post_c]
            unexcused_missing_post_c = _coalesce_spans(unexcused_missing)
            unexcused_missing_post_ends = [e for _, e in unexcused_missing_post_c]
            verified_ancient_1m_post_c = _coalesce_spans(verified_ancient_pgap_1m)
            verified_ancient_1m_post_ends = [e for _, e in verified_ancient_1m_post_c]

            async def _is_htf_pgap_verified_ancient(
                r_start: int,
                r_end: int,
                _recent_cutoff: int = recent_cutoff_htf,
                _htf_clean: bool = htf_clean,
                _htf_closed_end: int = htf_closed_end,
                _def_1m_c: Sequence[tuple[int, int]] = defective_1m_post_c,
                _def_1m_e: Sequence[int] = defective_1m_post_ends,
                _blk_1m_c: Sequence[tuple[int, int]] = blocking_pgap_1m_post_c,
                _blk_1m_e: Sequence[int] = blocking_pgap_1m_post_ends,
                _unex_c: Sequence[tuple[int, int]] = unexcused_missing_post_c,
                _unex_e: Sequence[int] = unexcused_missing_post_ends,
                _ver_1m_c: Sequence[tuple[int, int]] = verified_ancient_1m_post_c,
                _ver_1m_e: Sequence[int] = verified_ancient_1m_post_ends,
            ) -> bool:
                if r_end <= _recent_cutoff:
                    return True
                if not _htf_clean or r_start >= _htf_closed_end:
                    return False
                if (
                    _any_span_overlaps_sorted(_def_1m_c, _def_1m_e, r_start, r_end)
                    or _any_span_overlaps_sorted(_blk_1m_c, _blk_1m_e, r_start, r_end)
                    or _any_span_overlaps_sorted(_unex_c, _unex_e, r_start, r_end)
                    or not _any_span_overlaps_sorted(_ver_1m_c, _ver_1m_e, r_start, r_end)
                ):
                    return False
                if r_start < min_htf_start:
                    pre_end = min(r_end, min_htf_start, closed_1m_end)
                    if pre_end > r_start:
                        pre_missing = await self._sqlite.compute_missing_ranges(
                            key_1m, r_start, pre_end
                        )
                        _ensure_htf_gen()
                        if _subtract_spans_fast(pre_missing, verified_ancient_pgap_1m):
                            return False
                return True

            blocking_pgap_htf: list[tuple[int, int]] = []
            raw_qualified_pgap_htf: list[tuple[int, int]] = []
            for r in post_cov_rows_htf:
                if (
                    r.status != "PROVIDER_GAP"
                    or r.start_ts >= r.end_ts
                    or r.start_ts >= htf_closed_end
                ):
                    continue
                if (
                    r.end_ts <= covered_start_utc
                    and r.end_ts <= recent_cutoff_htf
                    and not pending_fences_htf
                ):
                    continue
                if r.truncated or not await _is_htf_pgap_verified_ancient(r.start_ts, r.end_ts):
                    blocking_pgap_htf.append((r.start_ts, r.end_ts))
                else:
                    raw_qualified_pgap_htf.append((r.start_ts, r.end_ts))
            qualified_pgap_htf = _subtract_spans_fast(
                raw_qualified_pgap_htf,
                [*defective_htf, *complete_htf_post],
            )
            remaining_pgap_htf = _subtract_spans_fast(
                qualified_pgap_htf,
                [*healed_case_b_spans, *skipped_or_unproven_pgap_spans],
            )
            deleted_remaining_pgap_htf: list[tuple[int, int]] = []
            if remaining_pgap_htf:
                for _attempt in range(2):
                    verified_pgap_spans = await self._sqlite.filter_provider_gap_only_spans(
                        key_htf, remaining_pgap_htf
                    )
                    _ensure_htf_gen()
                    if not verified_pgap_spans:
                        break
                    if await _delete_htf_ranges(
                        verified_pgap_spans,
                        extra_guard=lambda vs=verified_pgap_spans, k=key_htf: (
                            len(self._sqlite.filter_provider_gap_only_spans_sync(k, vs))
                            == len(vs)
                        ),
                    ):
                        deleted_remaining_pgap_htf = list(verified_pgap_spans)
                        break
            verified_pgap_for_journal = _coalesce_spans(
                [*healed_case_b_spans, *deleted_remaining_pgap_htf]
            )
            in_window_complete_htf = (
                [
                    (max(covered_start_utc, s), min(htf_closed_end, e))
                    for s, e in complete_htf_post
                    if e > covered_start_utc and s < htf_closed_end
                ]
                if htf_clean and htf_closed_end > covered_start_utc
                else []
            )
            unclosed_htf_spans: list[tuple[int, int]] = []
            retired_htf_open_spans: list[tuple[int, int]] = []
            htf_rem_gap_start = c_state.unhealed_gap_starts.get(htf)
            htf_has_closed_unhealed_gap = (
                htf_rem_gap_start is not None and htf_rem_gap_start < htf_closed_end
            ) or any(
                b < htf_closed_end for b in c_state.unhealed_gap_buckets.get(htf, ())
            )
            htf_open_snap = htf_open_snapshots[htf]
            htf_open_1m_verified_strict = True
            htf_open_1m_ordinary_eligible = True
            cur_open_span = self._current_open_bucket_span(
                key_htf, closed_end_ts=htf_closed_end, now_utc=htf_flush_now
            )
            if cur_open_span is not None:
                cur_open, _cur_end = cur_open_span
                base_open_1m_ok = (
                    covered_start_utc is not None
                    and covered_start_utc <= cur_open
                    and not any(s < closed_1m_end and e > cur_open for s, e in defective_1m)
                    and not any(s < closed_1m_end and e > cur_open for s, e in blocking_pgap_1m)
                    and not any(
                        s < closed_1m_end and e > cur_open for s, e in unexcused_missing
                    )
                )
                has_open_tier2_1m = any(
                    s < closed_1m_end and e > cur_open
                    for s, e in verified_recent_interior_pgap_1m
                )
                htf_open_1m_ordinary_eligible = base_open_1m_ok
                htf_open_1m_verified_strict = base_open_1m_ok and not has_open_tier2_1m
                if base_open_1m_ok and closed_1m_end > cur_open:
                    cur_missing_1m = await self._sqlite.compute_missing_ranges(
                        key_1m, cur_open, closed_1m_end
                    )
                    _ensure_htf_gen()
                    if _subtract_spans(cur_missing_1m, effective_non_blocking_1m_spans):
                        htf_open_1m_ordinary_eligible = False
                        htf_open_1m_verified_strict = False
                    elif _subtract_spans(cur_missing_1m, verified_ancient_pgap_1m):
                        htf_open_1m_verified_strict = False
            if (
                htf_clean
                and htf_open_1m_ordinary_eligible
                and not htf_has_closed_unhealed_gap
                and not c_state.local_overflowed
            ):
                _ensure_htf_gen()
                unclosed_corrupted_htf, unclosed_htf_spans = (
                    self._collect_unclosed_future_spans(
                        key_htf,
                        cov_rows=post_cov_rows_htf,
                        pending_fences=pending_fences_htf,
                        closed_end_ts=htf_closed_end,
                        now_utc=htf_flush_now,
                    )
                )
                htf_open_snap_empty = not (
                    htf_open_snap.target_spans
                    or htf_open_snap.journal_seqs
                    or htf_open_snap.startup_fence_ids
                )
                if htf_open_1m_verified_strict and (
                    unclosed_corrupted_htf
                    or unclosed_htf_spans
                    or not htf_open_snap_empty
                ):
                    _ensure_htf_gen()
                    retired_htf_open_spans = await self._retire_open_bucket_versioned(
                        key_htf,
                        snapshot=htf_open_snap,
                        c_state=c_state,
                        expected_gen=expected_gen,
                        expected_contract_gen=expected_contract_gen,
                        cov_rows=post_cov_rows_htf,
                        pending_fences=pending_fences_htf,
                        closed_end_ts=htf_closed_end,
                        now_utc=htf_flush_now,
                    )
                    if retired_htf_open_spans:
                        defective_htf = [
                            (r.start_ts, r.end_ts)
                            for r in post_cov_rows_htf
                            if r.status in ("CORRUPTED", "TRUNCATED")
                            and not (
                                r.status == "CORRUPTED"
                                and r.start_ts < r.end_ts
                                and r.start_ts >= htf_closed_end
                                and r.end_ts > htf_flush_now
                                and any(
                                    rs <= r.start_ts and r.end_ts <= re
                                    for rs, re in retired_htf_open_spans
                                )
                            )
                        ]
                if (
                    not c_state.local_overflowed
                    and not defective_htf
                    and not blocking_pgap_htf
                    and (
                        (not unclosed_htf_spans and htf_open_snap_empty)
                        or bool(retired_htf_open_spans)
                    )
                    and (
                        htf_open_1m_verified_strict
                        or (
                            htf_open_snap_empty
                            and not unclosed_corrupted_htf
                            and not unclosed_htf_spans
                            and not pending_fences_htf
                            and not c_state.affected_intervals.get(htf)
                        )
                    )
                ):
                    self._prune_open_bucket_gaps(
                        c_state,
                        htf,
                        closed_end_ts=htf_closed_end,
                        now_utc=htf_flush_now,
                    )
            closed_break_omitted_htf = (
                [
                    (f.start_ts, f.end_ts)
                    for f in pending_fences_htf
                    if f.reason == "omitted_tail"
                    and f.start_ts < f.end_ts
                    and f.end_ts <= htf_closed_end
                    and not has_open_session_in_range(
                        f.start_ts, f.end_ts, root_symbol=c_state.root_symbol
                    )
                ]
                if htf_clean and not defective_htf and not blocking_pgap_htf
                else []
            )
            # DR-004: Direct journal close_intent / mirrored SQLite journal_close_intent spans
            # that were NOT freshly rewritten in this pass must NOT be retired via stale COMPLETE.
            rewritten_htf_spans = _coalesce_spans(
                [*clean_committed_spans, *healed_case_a_spans, *healed_case_b_spans]
            )
            direct_journal_htf_spans: list[tuple[int, int]] = []
            for j_entry in self._journal_entries_for_stream(key_htf):
                if str(j_entry.get("kind") or "close_intent") == "unknown_floor":
                    continue
                j_s = int(j_entry["interval_start"])
                j_e = int(j_entry["interval_end"])
                if j_s < j_e and j_s < htf_closed_end:
                    direct_journal_htf_spans.append((j_s, min(j_e, htf_closed_end)))
            for f_row in pending_fences_htf:
                if (
                    f_row.reason == "journal_close_intent"
                    and f_row.start_ts < f_row.end_ts
                    and int(f_row.start_ts) < htf_closed_end
                ):
                    direct_journal_htf_spans.append(
                        (int(f_row.start_ts), min(int(f_row.end_ts), htf_closed_end))
                    )
            contested_direct_htf = _subtract_spans_fast(
                direct_journal_htf_spans, rewritten_htf_spans
            )
            resolved_htf_spans = _subtract_spans_fast(
                _coalesce_spans(
                    [*in_window_complete_htf, *verified_pgap_for_journal, *closed_break_omitted_htf]
                ),
                [*defective_htf, *blocking_pgap_htf, *contested_direct_htf],
            )
            clear_floor_htf = (
                htf_clean
                and not defective_htf
                and not blocking_pgap_htf
                and not contested_direct_htf
                and not verified_recent_interior_pgap_1m
                and not c_state.unhealed_gap_starts.get(htf)
            )
            did_retire_htf = False
            if resolved_htf_spans:
                _ensure_htf_gen()
                await self._journal_retire_resolved_for_stream(
                    key_htf,
                    resolved_htf_spans,
                    allowed_entry_ids=verified_htf_journal_ids,
                    expected_entry_seqs=verified_htf_journal_seqs,
                )
                finite_fence_ids_htf = {
                    int(f.id)
                    for f in pending_fences_htf
                    if int(getattr(f, "id", 0)) > 0
                    and f.reason not in ("unknown_floor", "unreadable_journal")
                }
                if finite_fence_ids_htf:
                    _norm_res_htf = _coalesce_spans(resolved_htf_spans)
                    _res_htf_s, _res_htf_e = _norm_res_htf[0][0], _norm_res_htf[-1][1]
                    _legacy_base_guard = self._make_write_fence_guard(
                        expected_gen=expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                        allow_overflow_recovery=True,
                    )

                    def _post_step1_guard(
                        _rs: int = _res_htf_s,
                        _re: int = _res_htf_e,
                        _k: StorageDatasetKey = key_htf,
                        _bg: Callable[[], bool] = _legacy_base_guard,
                    ) -> bool:
                        if not _bg():
                            return False
                        with self._journal_io_lock:
                            if self._journal_unreadable:
                                return False
                            for entry in self._journal_entries.values():
                                if (
                                    str(entry.get("provider", "topstepx")) == _k.provider
                                    and bool(entry.get("live_mode")) is bool(_k.live_mode)
                                    and str(entry.get("contract_id", "")).upper() == _k.contract_id
                                    and str(entry.get("timeframe", "")) == _k.timeframe
                                ):
                                    e_kind = str(entry.get("kind") or "close_intent")
                                    if e_kind == "unknown_floor":
                                        continue
                                    if (
                                        int(entry["interval_start"]) < _re
                                        and int(entry["interval_end"]) > _rs
                                    ):
                                        return False
                        return True

                    try:
                        await self._sqlite.remove_startup_pending_fence_intervals(
                            key_htf,
                            resolved_htf_spans,
                            clear_unknown_floor=False,
                            allowed_fence_ids=finite_fence_ids_htf,
                            forbid_corrupted_overlap=True,
                            commit_fence_guard=_post_step1_guard,
                        )
                    except PairedRepairAbortedError as exc:
                        if not _legacy_base_guard():
                            raise _StaleGenerationAbort from exc
                did_retire_htf = True
            htf_sat_snap = htf_sat_snapshots[htf]
            if clear_floor_htf and (htf_sat_snap.journal_seqs or htf_sat_snap.sqlite_fence_ids):
                htf_closed_sessions = _collect_closed_session_spans(
                    covered_start_utc, htf_closed_end, root_symbol=c_state.root_symbol
                )
                horizon_proof = (
                    (
                        covered_start_utc,
                        htf_closed_end,
                        recent_cutoff_htf,
                        [*htf_closed_sessions, *verified_pgap_for_journal],
                    )
                    if htf_closed_end > covered_start_utc
                    else None
                )
                if await self._retire_unknown_floor_proof_based(
                    key_htf,
                    snapshot=htf_sat_snap,
                    c_state=c_state,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                    require_unknown_floor_horizon_proof=horizon_proof,
                ):
                    did_retire_htf = True
            if did_retire_htf or retired_htf_open_spans:
                await self._refresh_dirty_startup_active()

            blocked_sig_c = (
                _coalesce_spans(signal_blocked_spans) if signal_blocked_spans else []
            )
            blocked_sig_ends = [e for _, e in blocked_sig_c]
            for closed_evt in recon_htf.closed_bars:
                if blocked_sig_c:
                    _, evt_end = bucket_bounds(
                        closed_evt.bar.time, htf, root_symbol=c_state.root_symbol
                    )
                    if _any_span_overlaps_sorted(
                        blocked_sig_c, blocked_sig_ends, closed_evt.bar.time, evt_end
                    ):
                        continue
                _ensure_htf_gen()
                self._recovered_historical_count += 1
                await self._emit_signal(closed_evt, "RECOVERED_HISTORICAL")
                recovered_any_closed = True

            if htf_flushed_grace:
                self._ensure_generation(expected_gen)
                if deferred_grace_flushes is not None:
                    deferred_grace_flushes.extend(htf_flushed_grace)
                else:
                    self._enqueue_live_persist_events(
                        htf_flushed_grace,
                        now_utc=htf_flush_now,
                        broadcast=True,
                        expected_gen=expected_gen,
                    )

            effective_htf_open = self._resolve_effective_open_bar(
                recon_open_bar=recon_htf.open_bar,
                live_open_bar=htf_live_open_bar,
                cid=cid,
                live_mode=c_state.live_mode,
                timeframe=htf,
                root_symbol=c_state.root_symbol,
            )
            self._publish_or_hold_recovery_open(
                effective_htf_open,
                expected_gen=expected_gen,
                deferred_grace_flushes=deferred_grace_flushes,
            )
        return recovered_any_closed

    async def _fetch_and_commit_scanner_15m_ranges(
        self,
        *,
        cid: str,
        key_15m: StorageDatasetKey,
        c_state: ContractFeedRuntime,
        ranges: Sequence[tuple[int, int]],
        eff_now: int,
        expected_gen: int,
        expected_scanner_gen: int,
        expected_contract_gen: int | None = None,
    ) -> bool:
        eff_contract_gen = (
            c_state.generation if expected_contract_gen is None else expected_contract_gen
        )
        gen_pair = (expected_gen, eff_contract_gen)
        fence_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=eff_contract_gen,
            allow_overflow_recovery=True,
        )
        scanner_writer_id = f"scanner-15m:{uuid.uuid4().hex}"
        self._register_active_writer(c_state, gen_pair, scanner_writer_id)
        scan_claimed = False
        scan_fence_seq: int | None = None

        def _release_scan_repair() -> None:
            nonlocal scan_claimed, scan_fence_seq
            if scan_claimed or scan_fence_seq is not None:
                self._sqlite.release_active_repair(key_15m, scan_fence_seq)
                scan_claimed = False
                scan_fence_seq = None

        try:
            for r_start, r_end in ranges:
                _release_scan_repair()
                if (
                    self._scanner_generation != expected_scanner_gen
                    or not self._running
                    or not self._scanner_enabled
                    or not self._auth.is_connected
                    or self._auth.live != c_state.live_mode
                ):
                    return False
                if not fence_guard():
                    raise _StaleGenerationAbort
                self._sqlite.claim_active_repair(key_15m)
                scan_claimed = True
                fence_seq = await self._await_shielded(
                    self._sqlite.begin_paired_repair(key_15m, r_start, r_end)
                )
                scan_fence_seq = fence_seq
                self._sqlite.register_active_repair_fence(fence_seq)
                page_res = await asyncio.wait_for(
                    self._rest.retrieve_bars_paginated(
                        contract_id=cid,
                        live=c_state.live_mode,
                        timeframe="15m",
                        start_ts=r_start,
                        end_ts=r_end,
                        include_partial_bar=False,
                        root_symbol=c_state.root_symbol,
                    ),
                    timeout=self._settings.history_backfill_timeout_sec,
                )
                self._ensure_generation(
                    expected_gen,
                    c_state=c_state,
                    expected_contract_gen=eff_contract_gen,
                )
                if not fence_guard():
                    raise _StaleGenerationAbort
                valid_bars, issues = self._validate_rest_bars(
                    page_res.raw_bars,
                    key=key_15m,
                    tf="15m",
                    eff_now=eff_now,
                    eff_root=c_state.root_symbol,
                    interval_start=r_start,
                    interval_end=r_end,
                )

                async def _guarded_scanner_upsert(
                    vb: list[OHLCVBar] = valid_bars,
                ) -> None:
                    if not fence_guard():
                        raise _StaleGenerationAbort
                    if vb:
                        write_fenced = False

                        def _scan_fence_guard() -> bool:
                            nonlocal write_fenced
                            if not fence_guard():
                                write_fenced = True
                                return False
                            return True

                        guard_ctx = (
                            self._coordinator.active_fence_guard(_scan_fence_guard)
                            if self._coordinator is not None
                            else contextlib.nullcontext()
                        )
                        with guard_ctx:
                            await self._parquet.upsert_bars(
                                key_15m,
                                vb,
                                root_symbol=c_state.root_symbol,
                                now_utc=eff_now,
                                fence_guard=_scan_fence_guard,
                            )
                        if write_fenced or not fence_guard():
                            raise _StaleGenerationAbort
                    self._ensure_generation(
                        expected_gen,
                        c_state=c_state,
                        expected_contract_gen=eff_contract_gen,
                    )

                def _verify_scan_fence() -> None:
                    if not fence_guard():
                        raise _StaleGenerationAbort

                if issues:
                    try:
                        q_seq = await self._await_shielded(
                            self._sqlite.commit_quarantine_rule_a(
                                key_15m,
                                r_start,
                                r_end,
                                quarantined_count=len(issues),
                                truncated=page_res.truncated,
                                provider_gap=page_res.provider_gap,
                                if_not_superseded_since=fence_seq,
                                parquet_write=_guarded_scanner_upsert,
                            )
                        )
                    finally:
                        _release_scan_repair()
                    if not fence_guard():
                        raise _StaleGenerationAbort
                    if q_seq > 0:
                        await self._sqlite.record_quality_issues(
                            key_15m, issues, commit_fence_guard=fence_guard
                        )
                    continue

                present_15m_times = {b.time for b in valid_bars if b.is_closed}
                span_buckets = (r_end - r_start) // 900 if r_end > r_start else 0
                if span_buckets > _MAX_SYNC_FIND_MISSING_BUCKETS:
                    missing_buckets = await run_in_arbiter(
                        self._find_missing_open_buckets,
                        timeframe="15m",
                        backfill_start=r_start,
                        closed_end=r_end,
                        present_closed_times=present_15m_times,
                        root_symbol=c_state.root_symbol,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                else:
                    missing_buckets = self._find_missing_open_buckets(
                        timeframe="15m",
                        backfill_start=r_start,
                        closed_end=r_end,
                        present_closed_times=present_15m_times,
                        root_symbol=c_state.root_symbol,
                    )
                self._ensure_generation(
                    expected_gen,
                    c_state=c_state,
                    expected_contract_gen=eff_contract_gen,
                )
                if not fence_guard():
                    raise _StaleGenerationAbort
                missing_spans = (
                    _group_contiguous_bucket_spans(
                        missing_buckets, "15m", root_symbol=c_state.root_symbol
                    )
                    if missing_buckets
                    else []
                )
                bar_complete_spans = (
                    _subtract_spans([(r_start, r_end)], missing_spans)
                    if r_end > r_start and valid_bars
                    else []
                )
                if page_res.truncated:
                    if bar_complete_spans and missing_spans:
                        committed = await self._await_shielded(
                            self._sqlite.commit_paired_repair(
                                key_15m,
                                r_start,
                                r_end,
                                fence_seq=fence_seq,
                                parquet_write=_guarded_scanner_upsert,
                                post_parquet_hook=_verify_scan_fence,
                                extra_complete_spans=bar_complete_spans,
                                extra_gap_spans=(),
                            )
                        )
                        if committed:
                            for m_s, m_e in missing_spans:
                                await self._await_shielded(
                                    self._sqlite.record_coverage(
                                        key_15m,
                                        m_s,
                                        m_e,
                                        status="TRUNCATED",
                                        truncated=True,
                                        provider_gap=page_res.provider_gap,
                                        fence_seq=fence_seq,
                                        repair_reason="paired_repair_truncated",
                                        repair_fence_seq=fence_seq,
                                    )
                                )
                            c_state.coverage_heal_seq += 1
                    else:
                        await self._await_shielded(
                            self._sqlite.commit_paired_repair(
                                key_15m,
                                r_start,
                                r_end,
                                fence_seq=fence_seq,
                                parquet_write=_guarded_scanner_upsert,
                                post_parquet_hook=_verify_scan_fence,
                                terminal_status="TRUNCATED",
                                truncated=True,
                                provider_gap=page_res.provider_gap,
                            )
                        )
                elif missing_spans:
                    committed = await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key_15m,
                            r_start,
                            r_end,
                            fence_seq=fence_seq,
                            parquet_write=_guarded_scanner_upsert,
                            post_parquet_hook=_verify_scan_fence,
                            extra_complete_spans=bar_complete_spans,
                            extra_gap_spans=missing_spans,
                        )
                    )
                    if committed and bar_complete_spans:
                        c_state.coverage_heal_seq += 1
                elif page_res.provider_gap:
                    await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key_15m,
                            r_start,
                            r_end,
                            fence_seq=fence_seq,
                            parquet_write=_guarded_scanner_upsert,
                            post_parquet_hook=_verify_scan_fence,
                            terminal_status="PROVIDER_GAP",
                            provider_gap=True,
                        )
                    )
                else:
                    committed = await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key_15m,
                            r_start,
                            r_end,
                            fence_seq=fence_seq,
                            parquet_write=_guarded_scanner_upsert,
                            post_parquet_hook=_verify_scan_fence,
                        )
                    )
                    if committed:
                        c_state.coverage_heal_seq += 1
                _release_scan_repair()
                self._ensure_generation(
                    expected_gen,
                    c_state=c_state,
                    expected_contract_gen=eff_contract_gen,
                )
            return True
        finally:
            _release_scan_repair()
            self._unregister_active_writer(c_state, gen_pair, scanner_writer_id)

    async def _bootstrap_scanner_15m_history(
        self,
        *,
        cid: str,
        c_state: ContractFeedRuntime,
        eff_now: int,
        expected_gen: int,
        expected_scanner_gen: int,
    ) -> bool:
        """Backfill causal 15m history for scanner contracts before marking ready."""
        expected_contract_gen = c_state.generation
        self._ensure_generation(
            expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        if (
            self._scanner_generation != expected_scanner_gen
            or not self._running
            or not self._scanner_enabled
            or not self._auth.is_connected
            or self._auth.live != c_state.live_mode
        ):
            return False

        bootstrap_start = max(
            DEFAULT_MIN_BAR_TIMESTAMP,
            bucket_open_utc(eff_now - self._scanner_bootstrap_days * 86400, "405m"),
        )
        closed_15m_end = latest_closed_bucket_end_utc(
            eff_now, "15m", root_symbol=c_state.root_symbol
        )
        closed_405m_end = latest_closed_bucket_end_utc(
            eff_now, "405m", root_symbol=c_state.root_symbol
        )
        if closed_15m_end <= bootstrap_start or closed_405m_end <= bootstrap_start:
            c_state.scanner_bootstrapped = False
            return False

        key_15m = StorageDatasetKey("topstepx", c_state.live_mode, cid, "15m")
        verified_15m_journal_ids = self._snapshot_journal_entry_ids_for_stream(key_15m)
        sat_15m_journal_seqs = self._snapshot_unknown_floor_journal_seqs_for_stream(key_15m)
        fences_15m = await self._sqlite.get_startup_pending_fences(key=key_15m)
        sat_15m_snapshot = _UnknownFloorSnapshot(
            journal_seqs=sat_15m_journal_seqs,
            sqlite_fence_ids=frozenset(
                int(getattr(f, "id", 0))
                for f in fences_15m
                if int(getattr(f, "id", 0)) > 0 and f.reason == "unknown_floor"
            ),
        )
        journal_15m = self._journal_entries_for_stream(key_15m)
        contested_raw: list[tuple[int, int]] = []
        for fence_row in fences_15m:
            if fence_row.reason != "unknown_floor":
                cs = max(bootstrap_start, fence_row.start_ts)
                ce = min(closed_15m_end, fence_row.end_ts)
                if ce > cs:
                    contested_raw.append((cs, ce))
        if self._journal_unreadable:
            contested_raw.append((bootstrap_start, closed_15m_end))
        for j_entry in journal_15m:
            cs = max(bootstrap_start, int(j_entry["interval_start"]))
            ce = min(closed_15m_end, int(j_entry["interval_end"]))
            if ce > cs:
                contested_raw.append((cs, ce))
        contested_15m = _coalesce_spans(contested_raw)
        rest_checked_15m_spans: list[tuple[int, int]] = []
        if self._history_service is not None:
            missing_before_hist = await self._sqlite.compute_missing_ranges(
                key_15m, bootstrap_start, closed_15m_end
            )
            hist_res = await self._history_service.sync_and_read_bars(
                contract_id=cid,
                live=c_state.live_mode,
                timeframe="15m",
                start_ts=bootstrap_start,
                end_ts=closed_15m_end,
                include_partial=False,
                root_symbol=c_state.root_symbol,
                now_utc=eff_now,
                allow_upstream=True,
            )
            self._ensure_generation(expected_gen)
            skipped_contested = _subtract_spans(contested_15m, missing_before_hist)
            rest_checked_15m_spans = _coalesce_spans(
                [
                    (max(bootstrap_start, rs), min(closed_15m_end, re))
                    for rs, re in (*missing_before_hist, *skipped_contested)
                    if min(closed_15m_end, re) > max(bootstrap_start, rs)
                ]
            )
            if skipped_contested:
                ok_contested = await self._fetch_and_commit_scanner_15m_ranges(
                    cid=cid,
                    key_15m=key_15m,
                    c_state=c_state,
                    ranges=skipped_contested,
                    eff_now=eff_now,
                    expected_gen=expected_gen,
                    expected_scanner_gen=expected_scanner_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                if not ok_contested:
                    return False
                bars_15m = await self._parquet.read_bars(
                    key_15m,
                    start_ts=bootstrap_start,
                    end_ts=closed_15m_end,
                    include_provisional=False,
                )
            else:
                bars_15m = hist_res.bars
        else:
            missing_ranges = await self._sqlite.compute_missing_ranges(
                key_15m, bootstrap_start, closed_15m_end
            )
            self._ensure_generation(expected_gen)
            fetch_ranges = _coalesce_spans([*missing_ranges, *contested_15m])
            rest_checked_15m_spans = _coalesce_spans(
                [
                    (max(bootstrap_start, rs), min(closed_15m_end, re))
                    for rs, re in fetch_ranges
                    if min(closed_15m_end, re) > max(bootstrap_start, rs)
                ]
            )
            ok_fetch = await self._fetch_and_commit_scanner_15m_ranges(
                cid=cid,
                key_15m=key_15m,
                c_state=c_state,
                ranges=fetch_ranges,
                eff_now=eff_now,
                expected_gen=expected_gen,
                expected_scanner_gen=expected_scanner_gen,
                expected_contract_gen=expected_contract_gen,
            )
            if not ok_fetch:
                return False
            bars_15m = await self._parquet.read_bars(
                key_15m,
                start_ts=bootstrap_start,
                end_ts=closed_15m_end,
                include_provisional=False,
            )

        self._ensure_generation(expected_gen)
        if (
            self._scanner_generation != expected_scanner_gen
            or not self._running
            or not self._scanner_enabled
            or not self._auth.is_connected
            or self._auth.live != c_state.live_mode
        ):
            return False

        cov_15m = await self._sqlite.get_coverage_intervals(key_15m)
        self._ensure_generation(expected_gen)
        complete_15m_spans = _coalesce_spans(
            [
                (cov.start_ts, cov.end_ts)
                for cov in cov_15m
                if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
            ]
        )
        defective_15m_ranges = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_15m
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        clean_15m = filter_clean_closed_bars(
            bars_15m,
            timeframe="15m",
            root_symbol=c_state.root_symbol,
            horizon_close_utc=closed_15m_end,
            defective_ranges=defective_15m_ranges,
        )
        if complete_15m_spans:
            cov_by_htf: dict[str, list[CoverageInterval]] = {}
            all_derived_cov: dict[str, list[CoverageInterval]] = {}
            for derived_htf in _SCANNER_15M_DERIVED_HTFS:
                key_derived = StorageDatasetKey(
                    "topstepx", c_state.live_mode, cid, derived_htf
                )
                cov_derived = await self._sqlite.get_coverage_intervals(key_derived)
                self._ensure_generation(expected_gen)
                all_derived_cov[derived_htf] = cov_derived
                if any(
                    cov.status == "PROVIDER_GAP" and cov.start_ts < cov.end_ts
                    for cov in cov_derived
                ):
                    cov_by_htf[derived_htf] = cov_derived
            all_pending_fences = await self._sqlite.get_startup_pending_fences()
            fenced_derived_tfs: set[str] = {
                f_row.timeframe
                for f_row in all_pending_fences
                if f_row.live_mode == c_state.live_mode
                and f_row.contract_id == cid
                and f_row.timeframe in _SCANNER_15M_DERIVED_HTFS
            }
            target_derived_tfs = [
                tf
                for tf in _SCANNER_15M_DERIVED_HTFS
                if tf in cov_by_htf or tf in fenced_derived_tfs
            ]
            if target_derived_tfs:
                earliest_pgap_start = min(
                    (
                        bucket_open_utc(cov.start_ts, htf)
                        for htf, rows in cov_by_htf.items()
                        for cov in rows
                        if cov.status == "PROVIDER_GAP" and cov.start_ts < cov.end_ts
                    ),
                    default=bootstrap_start,
                )
                if earliest_pgap_start < bootstrap_start:
                    bars_15m_for_heal = await self._parquet.read_bars(
                        key_15m,
                        start_ts=earliest_pgap_start,
                        end_ts=closed_15m_end,
                        include_provisional=False,
                    )
                    self._ensure_generation(expected_gen)
                    clean_15m_for_heal = filter_clean_closed_bars(
                        bars_15m_for_heal,
                        timeframe="15m",
                        root_symbol=c_state.root_symbol,
                        horizon_close_utc=closed_15m_end,
                        defective_ranges=defective_15m_ranges,
                    )
                else:
                    clean_15m_for_heal = clean_15m
                if clean_15m_for_heal:
                    for derived_htf in target_derived_tfs:
                        cov_derived = all_derived_cov[derived_htf]
                        key_derived = StorageDatasetKey(
                            "topstepx", c_state.live_mode, cid, derived_htf
                        )
                        hard_defective_derived = [
                            (cov.start_ts, cov.end_ts)
                            for cov in cov_derived
                            if cov.status in ("CORRUPTED", "TRUNCATED")
                        ]
                        derived_closed_end = latest_closed_bucket_end_utc(
                            eff_now, derived_htf, root_symbol=c_state.root_symbol
                        )
                        resampled_derived = await run_in_arbiter(
                            resample_complete_buckets,
                            clean_15m_for_heal,
                            source_tf="15m",
                            target_tf=derived_htf,
                            root_symbol=c_state.root_symbol,
                            horizon_close_utc=derived_closed_end,
                            defective_target_ranges=hard_defective_derived,
                            arbiter=self._arbiter,
                            op_default_class=PriorityClass.P0,
                        )
                        self._ensure_generation(expected_gen)
                        verified_spans: list[tuple[int, int]] = []
                        for bar in resampled_derived:
                            _, b_end = bucket_bounds(
                                bar.time, derived_htf, root_symbol=c_state.root_symbol
                            )
                            if _spans_cover(complete_15m_spans, bar.time, b_end):
                                verified_spans.append((bar.time, b_end))
                        if derived_htf in cov_by_htf and verified_spans:
                            await self._clear_provider_gap_intervals_locked(
                                key_derived,
                                verified_spans,
                                expected_gen=expected_gen,
                                require_complete_key=key_15m,
                            )
                        # Finite fences (journal_close_intent / partial_parquet) are retired
                        # exclusively by _heal_fenced_15m_aligned_htfs_for_contract with
                        # TargetRepairReceipt proof. Only an uncontested unknown_floor sentinel
                        # (zero finite fences, zero unreadable_journal, zero direct close_intent,
                        # zero in-window defects/gaps, full 15m bootstrap cover) is cleared here
                        # using the hardened continuous _journal_io_lock proof helper (DR-004/W9).
                        if (
                            derived_htf in fenced_derived_tfs
                            and verified_spans
                            and _spans_cover(complete_15m_spans, bootstrap_start, closed_15m_end)
                        ):
                            post_fences_derived = await self._sqlite.get_startup_pending_fences(
                                key=key_derived
                            )
                            has_finite_or_unreadable = any(
                                f_row.reason != "unknown_floor" for f_row in post_fences_derived
                            )
                            has_direct_j = any(
                                str(e.get("kind") or "close_intent") != "unknown_floor"
                                for e in self._journal_entries_for_stream(key_derived)
                            )
                            if not has_finite_or_unreadable and not has_direct_j:
                                post_cov_derived = await self._sqlite.get_coverage_intervals(
                                    key_derived
                                )
                                self._ensure_generation(expected_gen)
                                in_win_def = any(
                                    cov.status in DEFECTIVE_COVERAGE_STATUSES
                                    and cov.start_ts < derived_closed_end
                                    and cov.end_ts > bootstrap_start
                                    for cov in post_cov_derived
                                )
                                in_win_pgap = any(
                                    cov.status == "PROVIDER_GAP"
                                    and cov.start_ts < derived_closed_end
                                    and cov.end_ts > bootstrap_start
                                    for cov in post_cov_derived
                                )
                                uf_rows_d = [
                                    f_row
                                    for f_row in post_fences_derived
                                    if int(getattr(f_row, "id", 0)) > 0
                                    and f_row.reason == "unknown_floor"
                                ]
                                uf_jseqs_d = self._snapshot_unknown_floor_journal_seqs_for_stream(
                                    key_derived
                                )
                                if (
                                    not in_win_def
                                    and not in_win_pgap
                                    and (uf_rows_d or uf_jseqs_d)
                                ):
                                    uf_snap_d = _UnknownFloorSnapshot(
                                        journal_seqs=uf_jseqs_d,
                                        sqlite_fence_ids=frozenset(
                                            int(f_row.id) for f_row in uf_rows_d
                                        ),
                                        sqlite_fence_bounds={
                                            int(f_row.id): (
                                                int(f_row.start_ts),
                                                int(f_row.end_ts),
                                                str(f_row.reason),
                                            )
                                            for f_row in uf_rows_d
                                        },
                                    )
                                    # P2-003: Pass exact closed horizon proof backed by
                                    # verified 15m spans + CME closed breaks.
                                    hf_s_d = first_bucket_open_at_or_after(
                                        bootstrap_start, derived_htf
                                    )
                                    hf_e_d = derived_closed_end
                                    recent_cutoff_d = (
                                        latest_closed_bucket_end_utc(
                                            eff_now, "1m", root_symbol=c_state.root_symbol
                                        )
                                        - 900
                                    )
                                    closed_sess_d = _collect_closed_session_spans(
                                        hf_s_d, hf_e_d, root_symbol=c_state.root_symbol
                                    )
                                    horizon_proof_d = (
                                        (
                                            hf_s_d,
                                            hf_e_d,
                                            recent_cutoff_d,
                                            [*closed_sess_d, *verified_spans],
                                        )
                                        if hf_e_d > hf_s_d
                                        else None
                                    )
                                    await self._retire_unknown_floor_proof_based(
                                        key_derived,
                                        snapshot=uf_snap_d,
                                        c_state=c_state,
                                        expected_gen=expected_gen,
                                        expected_contract_gen=expected_contract_gen,
                                        require_unknown_floor_horizon_proof=horizon_proof_d,
                                        forbid_finite_journal_entries=True,
                                    )

        key_405m = StorageDatasetKey("topstepx", c_state.live_mode, cid, "405m")
        raw_direct_405 = await self._parquet.read_bars(
            key_405m,
            end_ts=closed_405m_end,
            include_provisional=False,
        )
        cov_405m = await self._sqlite.get_coverage_intervals(key_405m)
        cov_15m_fresh = await self._sqlite.get_coverage_intervals(key_15m)
        self._ensure_generation(expected_gen)
        defective_405m_ranges = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_405m
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        defective_15m_fresh = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_15m_fresh
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        clean_15m_fresh = filter_clean_closed_bars(
            bars_15m,
            timeframe="15m",
            root_symbol=c_state.root_symbol,
            horizon_close_utc=closed_15m_end,
            defective_ranges=defective_15m_fresh,
        )
        resampled_405 = await run_in_arbiter(
            resample_complete_buckets,
            clean_15m_fresh,
            source_tf="15m",
            target_tf="405m",
            root_symbol=c_state.root_symbol,
            horizon_close_utc=closed_405m_end,
            defective_target_ranges=defective_405m_ranges,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )
        self._ensure_generation(expected_gen)

        cov_15m_post = await self._sqlite.get_coverage_intervals(key_15m)
        cov_405m_post = await self._sqlite.get_coverage_intervals(key_405m)
        self._ensure_generation(expected_gen)
        defective_15m_post = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_15m_post
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        complete_15m_post = _coalesce_spans(
            [
                (cov.start_ts, cov.end_ts)
                for cov in cov_15m_post
                if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
            ]
        )
        defective_405m_post = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_405m_post
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        complete_405m_post = _coalesce_spans(
            [
                (cov.start_ts, cov.end_ts)
                for cov in cov_405m_post
                if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
            ]
        )
        if resampled_405:
            resampled_405 = filter_clean_closed_bars(
                resampled_405,
                timeframe="405m",
                root_symbol=c_state.root_symbol,
                horizon_close_utc=closed_405m_end,
                defective_ranges=defective_15m_post + defective_405m_post,
            )
        clean_direct_405 = filter_clean_closed_bars(
            raw_direct_405,
            timeframe="405m",
            root_symbol=c_state.root_symbol,
            horizon_close_utc=closed_405m_end,
            defective_ranges=defective_405m_post,
        )

        clean_complete_405m: dict[int, OHLCVBar] = {}
        protected_15m_times: set[int] = set()
        for bar in resampled_405:
            clean_complete_405m[bar.time] = bar
            if complete_15m_post:
                _, b_end = bucket_bounds(
                    bar.time, "405m", root_symbol=c_state.root_symbol
                )
                if _spans_cover(complete_15m_post, bar.time, b_end):
                    protected_15m_times.add(bar.time)
        for bar in clean_direct_405:
            _, b_end = bucket_bounds(
                bar.time, "405m", root_symbol=c_state.root_symbol
            )
            target_complete = _spans_cover(complete_405m_post, bar.time, b_end)
            if not target_complete:
                if bar.time in clean_complete_405m and bar.time in protected_15m_times:
                    continue
                if defective_15m_post and bar_intersects_ranges(
                    bar.time, b_end, defective_15m_post
                ):
                    continue
            clean_complete_405m[bar.time] = bar

        missing_after_15m = await self._sqlite.compute_missing_ranges(
            key_15m, bootstrap_start, closed_15m_end
        )
        hard_defective_15m = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_15m_post
            if cov.status in ("CORRUPTED", "TRUNCATED")
        ]
        recent_cutoff_15m = closed_15m_end - 900
        qualified_pgap_15m: list[tuple[int, int]] = []
        blocking_pgap_15m = False
        unverified_pgap_15m = False
        for cov in cov_15m_post:
            if cov.status == "PROVIDER_GAP" and cov.start_ts < cov.end_ts:
                if cov.truncated or cov.end_ts > recent_cutoff_15m:
                    blocking_pgap_15m = True
                elif not any(
                    self._spans_overlap((cov.start_ts, cov.end_ts), ds)
                    for ds in hard_defective_15m
                ):
                    checked_clips = [
                        (max(cov.start_ts, rs), min(cov.end_ts, re))
                        for rs, re in rest_checked_15m_spans
                        if min(cov.end_ts, re) > max(cov.start_ts, rs)
                    ]
                    if checked_clips:
                        qualified_pgap_15m.extend(checked_clips)
                    if not checked_clips or _subtract_spans(
                        [(cov.start_ts, cov.end_ts)], checked_clips
                    ):
                        unverified_pgap_15m = True
        qualified_pgap_15m = _coalesce_spans(qualified_pgap_15m)
        if qualified_pgap_15m:
            pgap_guard = self._make_write_fence_guard(
                expected_gen=expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
                allow_overflow_recovery=True,
            )
            pgap_fenced = False

            def _pgap_del_fence_guard() -> bool:
                nonlocal pgap_fenced
                if not pgap_guard():
                    pgap_fenced = True
                    return False
                return True

            del_ctx_15m = (
                self._coordinator.active_fence_guard(_pgap_del_fence_guard)
                if self._coordinator is not None
                else contextlib.nullcontext()
            )
            with del_ctx_15m:
                await self._parquet.delete_bars_in_ranges(
                    key_15m,
                    qualified_pgap_15m,
                    root_symbol=c_state.root_symbol,
                    fence_guard=_pgap_del_fence_guard,
                )
            if pgap_fenced or not pgap_guard():
                raise _StaleGenerationAbort
            self._ensure_generation(
                expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
        resolved_15m_spans = _subtract_spans(
            _coalesce_spans([*complete_15m_post, *qualified_pgap_15m]),
            hard_defective_15m,
        )
        clear_floor_15m = (
            not hard_defective_15m
            and not missing_after_15m
            and not blocking_pgap_15m
            and not unverified_pgap_15m
        )
        if resolved_15m_spans or clear_floor_15m:
            if resolved_15m_spans:
                await self._journal_retire_resolved_for_stream(
                    key_15m,
                    resolved_15m_spans,
                    allowed_entry_ids=verified_15m_journal_ids,
                )
            await self._sqlite.remove_startup_pending_fence_intervals(
                key_15m,
                resolved_15m_spans,
                clear_unknown_floor=False,
            )
            if clear_floor_15m and not self._journal_entries_for_stream(key_15m):
                await self._retire_unknown_floor_proof_based(
                    key_15m,
                    snapshot=sat_15m_snapshot,
                    c_state=c_state,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                )
            await self._refresh_dirty_startup_active()

        ready = len(clean_complete_405m) >= 2
        c_state.scanner_bootstrapped = ready
        return ready

    def _drain_contract_queue_into_pending(self, c_state: ContractFeedRuntime) -> None:
        c_queue = self._ensure_contract_recovery_queue(c_state)
        while True:
            try:
                evt = c_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            validated = self._validate_tracked_tick_identity(evt)
            if validated is None or validated.contract_id != c_state.contract_id:
                c_state.replayed_tick_tfs.pop(id(evt), None)
                continue
            if len(c_state.pending_recovery_ticks) >= self._settings.signalr_recovery_queue_maxsize:
                c_state.replayed_tick_tfs.pop(id(evt), None)
                self._record_contract_recovery_overflow(c_state, tick=evt)
                continue
            c_state.pending_recovery_ticks.append(evt)

    async def _reclaim_abandoned_repairs_for_contract(
        self,
        c_state: ContractFeedRuntime,
        *,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> int:
        reclaimed = 0
        fence_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        tfs = tuple(
            dict.fromkeys(
                (
                    *self._recovery_timeframes,
                    *_INTRADAY_15M_DERIVED_HTFS,
                    *c_state.affected_intervals.keys(),
                )
            )
        )
        for tf in tfs:
            try:
                key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
            except ValueError:
                continue
            cov_rows = await self._sqlite.get_coverage_intervals(key)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            for iv in cov_rows:
                if (
                    iv.status != "CORRUPTED"
                    or getattr(iv, "repair_reason", "") not in _ACTIVE_REPAIR_REASONS
                    or int(getattr(iv, "fence_seq", 0)) <= 0
                ):
                    continue
                fence_seq = int(iv.fence_seq)
                with self._sqlite._active_repair_lock:
                    is_active = (key in self._sqlite._active_repair_keys) or (
                        fence_seq in self._sqlite._active_repair_fences
                    )
                if is_active:
                    continue
                if await self._await_shielded(
                    self._sqlite.abort_abandoned_paired_repair(
                        key, fence_seq, commit_fence_guard=fence_guard
                    )
                ):
                    reclaimed += 1
        return reclaimed

    async def _probe_empty_historical_1d_gap_liveness(
        self,
        *,
        c_state: ContractFeedRuntime,
        key: StorageDatasetKey,
        span_s: int,
        span_e: int,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None,
    ) -> bool:
        """Probe +-7d surrounding 1d bars to confirm REST liveness for empty historical 1d gaps."""
        probe_start = span_s - 7 * 86400
        probe_end = min(eff_now, span_e + 7 * 86400)
        probe_res = await asyncio.wait_for(
            self._rest.retrieve_bars_paginated(
                contract_id=key.contract_id,
                live=c_state.live_mode,
                timeframe="1d",
                start_ts=probe_start,
                end_ts=probe_end,
                include_partial_bar=False,
                root_symbol=c_state.root_symbol,
            ),
            timeout=self._settings.signalr_recovery_timeout_sec,
        )
        self._ensure_generation(
            expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        probe_valid_bars, probe_issues = self._validate_rest_bars(
            probe_res.raw_bars,
            key=key,
            tf="1d",
            eff_now=eff_now,
            eff_root=c_state.root_symbol,
            interval_start=probe_start,
            interval_end=probe_end,
            normalize_historical_1d_midnight=True,
        )
        probe_closed = [b for b in probe_valid_bars if b.is_closed]
        has_outside = False
        has_inside = False
        for b in probe_closed:
            b_s, b_e = bucket_bounds(b.time, "1d", root_symbol=c_state.root_symbol)
            if b_s < span_e and b_e > span_s:
                has_inside = True
            else:
                has_outside = True
        return (
            not probe_res.truncated
            and not probe_res.provider_gap
            and not probe_issues
            and has_outside
            and not has_inside
        )

    async def _repair_abandoned_span_via_rest(
        self,
        *,
        c_state: ContractFeedRuntime,
        key: StorageDatasetKey,
        tf: str,
        span_s: int,
        span_e: int,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> bool:
        self._sqlite.claim_active_repair(key)
        repair_fence: int | None = None
        claimed = True

        def _release_once() -> None:
            nonlocal claimed, repair_fence
            if claimed or repair_fence is not None:
                self._sqlite.release_active_repair(key, repair_fence)
                claimed = False
                repair_fence = None

        try:
            repair_fence = await self._await_shielded(
                self._sqlite.begin_paired_repair(
                    key,
                    span_s,
                    span_e,
                    require_existing_corrupted=True,
                    preserve_complete_subspans=True,
                )
            )
            self._sqlite.register_active_repair_fence(repair_fence)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            if repair_fence is None:
                _release_once()
                return False
            fence_spans = await self._sqlite.get_repair_fence_spans(key, repair_fence)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            if not fence_spans:
                _release_once()
                return False
            fetch_end = pad_open_1d_rest_end_ts(
                tf,
                span_s,
                span_e,
                eff_now,
                root_symbol=c_state.root_symbol,
            )
            page_res = await asyncio.wait_for(
                self._rest.retrieve_bars_paginated(
                    contract_id=key.contract_id,
                    live=c_state.live_mode,
                    timeframe=tf,
                    start_ts=span_s,
                    end_ts=fetch_end,
                    include_partial_bar=False,
                    root_symbol=c_state.root_symbol,
                ),
                timeout=self._settings.signalr_recovery_timeout_sec,
            )
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            valid_bars, issues = self._validate_rest_bars(
                page_res.raw_bars,
                key=key,
                tf=tf,
                eff_now=eff_now,
                eff_root=c_state.root_symbol,
                interval_start=span_s,
                interval_end=fetch_end,
                normalize_historical_1d_midnight=(tf == "1d"),
            )
            span_closed_bars = [
                b for b in valid_bars if b.is_closed and span_s <= b.time < span_e
            ]
            closed_bars = [
                b
                for b in span_closed_bars
                if any(fs <= b.time < fe for fs, fe in fence_spans)
            ]
            fence_guard = self._make_write_fence_guard(
                expected_gen=expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
                allow_overflow_recovery=True,
            )

            async def _run_fenced_parquet_ops(
                op: Callable[[Callable[[], bool]], Awaitable[None]],
            ) -> None:
                write_fenced = False

                def _wguard() -> bool:
                    nonlocal write_fenced
                    if not fence_guard():
                        write_fenced = True
                        return False
                    return True

                guard_ctx = (
                    self._coordinator.active_fence_guard(_wguard)
                    if self._coordinator is not None
                    else contextlib.nullcontext()
                )
                with guard_ctx:
                    await op(_wguard)
                if write_fenced or not fence_guard():
                    raise _StaleGenerationAbort

            async def _write_span() -> None:
                if not closed_bars:
                    return

                async def _op(_wguard: Callable[[], bool]) -> None:
                    await self._parquet.upsert_bars(
                        key,
                        closed_bars,
                        root_symbol=c_state.root_symbol,
                        now_utc=eff_now,
                        fence_guard=_wguard,
                    )

                await _run_fenced_parquet_ops(_op)

            if page_res.truncated and tf == "1d":
                failed_fence = repair_fence
                _release_once()
                if failed_fence is not None:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(
                            key, failed_fence, commit_fence_guard=fence_guard
                        )
                    )
                self._ensure_generation(
                    expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
                )
                return False

            if issues:
                q_seq = await self._await_shielded(
                    self._sqlite.commit_quarantine_rule_a(
                        key,
                        span_s,
                        span_e,
                        quarantined_count=len(issues),
                        truncated=page_res.truncated,
                        provider_gap=page_res.provider_gap,
                        skip_if_complete=True,
                        if_not_superseded_since=repair_fence,
                        parquet_write=_write_span,
                    )
                )
                _release_once()
                if q_seq > 0:
                    await self._sqlite.record_quality_issues(
                        key, issues, commit_fence_guard=fence_guard
                    )
                return False

            if page_res.truncated:
                await self._await_shielded(
                    self._sqlite.commit_paired_repair(
                        key,
                        span_s,
                        span_e,
                        fence_seq=repair_fence,
                        parquet_write=_write_span,
                        terminal_status="TRUNCATED",
                        truncated=True,
                        provider_gap=page_res.provider_gap,
                        commit_fence_guard=fence_guard,
                    )
                )
                _release_once()
                return False

            present_closed_times = {b.time for b in span_closed_bars}
            all_missing_buckets = self._find_missing_open_buckets(
                timeframe=tf,
                backfill_start=span_s,
                closed_end=span_e,
                present_closed_times=present_closed_times,
                root_symbol=c_state.root_symbol,
            )
            missing_buckets = [
                b_ts
                for b_ts in all_missing_buckets
                if any(
                    b_ts < fe
                    and bucket_bounds(b_ts, tf, root_symbol=c_state.root_symbol)[1] > fs
                    for fs, fe in fence_spans
                )
            ]
            raw_missing_spans = (
                _group_contiguous_bucket_spans(
                    missing_buckets, tf, root_symbol=c_state.root_symbol
                )
                if missing_buckets
                else []
            )
            missing_spans = _coalesce_spans(
                [
                    (max(ms, fs), min(me, fe))
                    for ms, me in raw_missing_spans
                    for fs, fe in fence_spans
                    if min(me, fe) > max(ms, fs)
                ]
            )
            clean_spans = _subtract_spans(fence_spans, missing_spans)
            clean_closed_bars = [
                b for b in closed_bars if any(cs <= b.time < ce for cs, ce in clean_spans)
            ]
            verified_clean_bars = [
                b
                for b in span_closed_bars
                if any(
                    b.time < ce
                    and bucket_bounds(b.time, tf, root_symbol=c_state.root_symbol)[1] > cs
                    for cs, ce in clean_spans
                )
            ]
            no_verified_1d_bars_in_open_span = (
                tf == "1d"
                and not verified_clean_bars
                and any(
                    has_open_session_in_range(fs, fe, root_symbol=c_state.root_symbol)
                    for fs, fe in fence_spans
                )
            )
            recent_cutoff = eff_now - _RECENT_1M_GAP_BLOCK_WINDOW_SEC
            if not clean_spans or no_verified_1d_bars_in_open_span:
                eligible_neighbor_probe = (
                    tf == "1d"
                    and not page_res.truncated
                    and not page_res.raw_bars
                    and not issues
                    and 1 <= len(missing_buckets) <= 7
                    and all(
                        not has_open_session_in_range(cs, ce, root_symbol=c_state.root_symbol)
                        for cs, ce in clean_spans
                    )
                    and all(
                        bucket_bounds(b, tf, root_symbol=c_state.root_symbol)[1] <= recent_cutoff
                        for b in missing_buckets
                    )
                )
                if eligible_neighbor_probe and await self._probe_empty_historical_1d_gap_liveness(
                    c_state=c_state,
                    key=key,
                    span_s=span_s,
                    span_e=span_e,
                    eff_now=eff_now,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                ):
                    async def _write_gap_span() -> None:
                        async def _op(_wguard: Callable[[], bool]) -> None:
                            await self._parquet.delete_bars_in_ranges(
                                key,
                                fence_spans,
                                root_symbol=c_state.root_symbol,
                                _quality_lock_held=True,
                                fence_guard=_wguard,
                            )

                        await _run_fenced_parquet_ops(_op)

                    committed = await self._await_shielded(
                        self._sqlite.commit_paired_repair(
                            key,
                            span_s,
                            span_e,
                            fence_seq=repair_fence,
                            parquet_write=_write_gap_span,
                            terminal_status="PROVIDER_GAP",
                            provider_gap=True,
                            commit_fence_guard=fence_guard,
                        )
                    )
                    active_fence = repair_fence
                    _release_once()
                    if committed:
                        c_state.coverage_heal_seq += 1
                        for fs, fe in fence_spans:
                            self._clear_healed_gap_buckets(c_state, tf, fs, fe)
                        return True
                    if active_fence is not None:
                        await self._await_shielded(
                            self._sqlite.abort_abandoned_paired_repair(key, active_fence)
                        )
                    return False

                failed_fence = repair_fence
                _release_once()
                if failed_fence is not None:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(
                            key, failed_fence, commit_fence_guard=fence_guard
                        )
                    )
                return False

            authoritative_zero_trade_ok = (
                tf in {"1m", "1d"}
                and not page_res.truncated
                and not page_res.provider_gap
                and not issues
                and len(verified_clean_bars) > 0
            )
            historical_gap_buckets: list[int] = []
            blocking_missing_buckets: list[int] = []
            for b in missing_buckets:
                _, b_end = bucket_bounds(b, tf, root_symbol=c_state.root_symbol)
                if authoritative_zero_trade_ok and b_end <= recent_cutoff:
                    historical_gap_buckets.append(b)
                else:
                    blocking_missing_buckets.append(b)
            historical_gap_spans = (
                _group_contiguous_bucket_spans(
                    historical_gap_buckets, tf, root_symbol=c_state.root_symbol
                )
                if historical_gap_buckets
                else []
            )
            if historical_gap_spans:
                historical_gap_spans = _coalesce_spans(
                    [
                        (max(gs, fs), min(ge, fe))
                        for gs, ge in historical_gap_spans
                        for fs, fe in fence_spans
                        if min(ge, fe) > max(gs, fs)
                    ]
                )
            blocking_missing_spans = (
                _group_contiguous_bucket_spans(
                    blocking_missing_buckets, tf, root_symbol=c_state.root_symbol
                )
                if blocking_missing_buckets
                else []
            )

            async def _write_clean_span() -> None:
                if not clean_closed_bars and not historical_gap_spans:
                    return

                async def _op(_wguard: Callable[[], bool]) -> None:
                    if clean_closed_bars:
                        await self._parquet.upsert_bars(
                            key,
                            clean_closed_bars,
                            root_symbol=c_state.root_symbol,
                            now_utc=eff_now,
                            fence_guard=_wguard,
                        )
                    if historical_gap_spans:
                        await self._parquet.delete_bars_in_ranges(
                            key,
                            historical_gap_spans,
                            root_symbol=c_state.root_symbol,
                            _quality_lock_held=True,
                            fence_guard=_wguard,
                        )

                await _run_fenced_parquet_ops(_op)

            committed = await self._await_shielded(
                self._sqlite.commit_paired_repair(
                    key,
                    span_s,
                    span_e,
                    fence_seq=repair_fence,
                    parquet_write=_write_clean_span,
                    terminal_status="COMPLETE",
                    provider_gap=False,
                    extra_complete_spans=clean_spans if missing_spans else None,
                    extra_gap_spans=historical_gap_spans if missing_spans else None,
                    commit_fence_guard=fence_guard,
                )
            )
            active_fence = repair_fence
            _release_once()
            if committed:
                if blocking_missing_spans and active_fence is not None:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(
                            key, active_fence, commit_fence_guard=fence_guard
                        )
                    )
                c_state.coverage_heal_seq += 1
                for cs, ce in clean_spans:
                    self._clear_healed_gap_buckets(c_state, tf, cs, ce)
                for gs, ge in historical_gap_spans:
                    self._clear_healed_gap_buckets(c_state, tf, gs, ge)
                return bool(not blocking_missing_spans and not page_res.provider_gap)
            if active_fence is not None:
                await self._await_shielded(
                    self._sqlite.abort_abandoned_paired_repair(key, active_fence)
                )
            return False
        except (asyncio.CancelledError, _StaleGenerationAbort):
            _release_once()
            raise
        except Exception as exc:
            failed_fence = repair_fence
            _release_once()
            logger.warning(
                "Abandoned REST repair failed for %s (%s) [%s, %s): %s",
                key.contract_id,
                tf,
                span_s,
                span_e,
                self._redact(str(exc) or type(exc).__name__),
            )
            if failed_fence is not None:
                with contextlib.suppress(Exception):
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(key, failed_fence)
                    )
            return False

    async def _repair_abandoned_span_from_source(
        self,
        *,
        c_state: ContractFeedRuntime,
        key: StorageDatasetKey,
        tf: str,
        src_tf: str,
        span_s: int,
        span_e: int,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> bool:
        src_key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, src_tf)
        src_cov = await self._sqlite.get_coverage_intervals(src_key)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        complete_src = _coalesce_spans(
            [
                (r.start_ts, r.end_ts)
                for r in src_cov
                if r.status == "COMPLETE" and r.start_ts < r.end_ts
            ]
        )
        if not _spans_cover(complete_src, span_s, span_e):
            return False
        src_bars = await self._parquet.read_bars(
            src_key, start_ts=span_s, end_ts=span_e, include_provisional=False
        )
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        closed_end_tf = latest_closed_bucket_end_utc(
            eff_now, tf, root_symbol=c_state.root_symbol
        )
        eff_end_tf = min(span_e, closed_end_tf)
        expected_spans: list[tuple[int, int]] = []
        expected_by_start: dict[int, tuple[int, int]] = {}
        step_sec = timeframe_seconds(tf)
        cursor = first_bucket_open_at_or_after(span_s, tf)
        while cursor < eff_end_tf:
            b_s, b_e = bucket_bounds(cursor, tf, root_symbol=c_state.root_symbol)
            if (
                b_s >= span_s
                and b_e <= eff_end_tf
                and has_open_session_in_range(b_s, b_e, root_symbol=c_state.root_symbol)
            ):
                expected_spans.append((b_s, b_e))
                expected_by_start[b_s] = (b_s, b_e)
            cursor = (
                first_bucket_open_at_or_after(b_e, tf)
                if b_e > cursor
                else cursor + step_sec
            )
        if not expected_spans:
            return False

        resampled = resample_complete_buckets(
            src_bars,
            source_tf=src_tf,
            target_tf=tf,
            root_symbol=c_state.root_symbol,
            horizon_close_utc=eff_end_tf,
        )
        healed = [b for b in resampled if b.is_closed and b.time in expected_by_start]
        clean_bucket_spans = _coalesce_spans(
            [expected_by_start[b.time] for b in healed]
        )
        missing_bucket_spans = _subtract_spans(expected_spans, clean_bucket_spans)
        if not clean_bucket_spans:
            return False
        self._sqlite.claim_active_repair(key)
        repair_fence: int | None = None
        claimed = True

        def _release_once() -> None:
            nonlocal claimed, repair_fence
            if claimed or repair_fence is not None:
                self._sqlite.release_active_repair(key, repair_fence)
                claimed = False
                repair_fence = None

        try:
            repair_fence = await self._await_shielded(
                self._sqlite.begin_paired_repair(
                    key,
                    span_s,
                    span_e,
                    require_existing_corrupted=True,
                    preserve_complete_subspans=True,
                )
            )
            self._sqlite.register_active_repair_fence(repair_fence)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            if repair_fence is None:
                _release_once()
                return False
            fence_spans = await self._sqlite.get_repair_fence_spans(key, repair_fence)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            if not fence_spans:
                _release_once()
                return False
            healed = [
                b for b in healed if any(fs <= b.time < fe for fs, fe in fence_spans)
            ]
            clean_bucket_spans = _coalesce_spans(
                [
                    (max(cs, fs), min(ce, fe))
                    for cs, ce in clean_bucket_spans
                    for fs, fe in fence_spans
                    if min(ce, fe) > max(cs, fs)
                ]
            )
            missing_bucket_spans = _coalesce_spans(
                [
                    (max(ms, fs), min(me, fe))
                    for ms, me in missing_bucket_spans
                    for fs, fe in fence_spans
                    if min(me, fe) > max(ms, fs)
                ]
            )
            if not healed or not clean_bucket_spans:
                failed_fence = repair_fence
                _release_once()
                if failed_fence is not None:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(key, failed_fence)
                    )
                return False
            fence_guard = self._make_write_fence_guard(
                expected_gen=expected_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
                allow_overflow_recovery=True,
            )

            async def _write_resampled() -> None:
                write_fenced = False

                def _wguard() -> bool:
                    nonlocal write_fenced
                    if not fence_guard():
                        write_fenced = True
                        return False
                    return True

                guard_ctx = (
                    self._coordinator.active_fence_guard(_wguard)
                    if self._coordinator is not None
                    else contextlib.nullcontext()
                )
                with guard_ctx:
                    await self._parquet.upsert_bars(
                        key,
                        healed,
                        root_symbol=c_state.root_symbol,
                        now_utc=eff_now,
                        fence_guard=_wguard,
                    )
                if write_fenced or not fence_guard():
                    raise _StaleGenerationAbort

            committed = await self._await_shielded(
                self._sqlite.commit_paired_repair(
                    key,
                    span_s,
                    span_e,
                    fence_seq=repair_fence,
                    parquet_write=_write_resampled,
                    extra_complete_spans=clean_bucket_spans if missing_bucket_spans else None,
                    extra_gap_spans=() if missing_bucket_spans else None,
                    commit_fence_guard=fence_guard,
                    require_source_complete_key=src_key,
                )
            )
            active_fence = repair_fence
            _release_once()
            if committed:
                if missing_bucket_spans and active_fence is not None:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(
                            key, active_fence, commit_fence_guard=fence_guard
                        )
                    )
                c_state.coverage_heal_seq += 1
                for cs, ce in clean_bucket_spans:
                    self._clear_healed_gap_buckets(c_state, tf, cs, ce)
                return not missing_bucket_spans
            if active_fence is not None:
                await self._await_shielded(
                    self._sqlite.abort_abandoned_paired_repair(key, active_fence)
                )
            return False
        except (asyncio.CancelledError, _StaleGenerationAbort):
            _release_once()
            raise
        except Exception as exc:
            failed_fence = repair_fence
            _release_once()
            logger.warning(
                "Abandoned REST repair failed for %s (%s) [%s, %s): %s",
                key.contract_id,
                tf,
                span_s,
                span_e,
                self._redact(str(exc) or type(exc).__name__),
            )
            if failed_fence is not None:
                with contextlib.suppress(Exception):
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(key, failed_fence)
                    )
            return False

    def _build_derived_15m_target_bar(
        self,
        *,
        tf: str,
        b_s: int,
        b_e: int,
        bars_by_time: Mapping[int, list[OHLCVBar]],
        complete_15m_spans: Sequence[tuple[int, int]],
        defective_15m_spans: Sequence[tuple[int, int]],
        closed_horizon_end: int,
        root_symbol: str | None,
        eff_now: int,
    ) -> OHLCVBar | None:
        """Validate all CME open-session 15m components and return exact resampled target bar."""
        if b_e > closed_horizon_end:
            return None
        if defective_15m_spans and bar_intersects_ranges(b_s, b_e, defective_15m_spans):
            return None
        if not _spans_cover(complete_15m_spans, b_s, b_e):
            return None
        expected_opens = expected_open_sub_buckets(
            b_s, b_e, "15m", root_symbol=root_symbol
        )
        if not expected_opens:
            return None
        expected_set = set(expected_opens)
        bucket_bars: list[OHLCVBar] = []
        seen_times: set[int] = set()
        for ts in expected_opens:
            matches = bars_by_time.get(ts)
            if not matches or len(matches) != 1:
                return None
            bar = matches[0]
            if not bar.is_closed or bucket_open_utc(bar.time, "15m") != bar.time:
                return None
            val = validate_ohlcv_bar(
                {
                    "time": bar.time,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": bar.volume,
                    "is_closed": True,
                },
                is_closed=True,
                now_utc=eff_now,
            )
            if not val.is_valid or val.bar is None:
                return None
            seen_times.add(bar.time)
            bucket_bars.append(val.bar)
        # Check for any stray off-grid or duplicate 15m bars inside [b_s, b_e)
        for ts, matches in bars_by_time.items():
            if b_s <= ts < b_e:
                if len(matches) != 1 or ts not in expected_set:
                    return None
        if seen_times != expected_set or len(bucket_bars) != len(expected_opens):
            return None
        bucket_bars.sort(key=lambda item: item.time)
        candidate = {
            "time": b_s,
            "open": float(bucket_bars[0].open),
            "high": max(float(item.high) for item in bucket_bars),
            "low": min(float(item.low) for item in bucket_bars),
            "close": float(bucket_bars[-1].close),
            "volume": sum(float(item.volume) for item in bucket_bars),
            "is_closed": True,
        }
        val_target = validate_ohlcv_bar(
            candidate,
            is_closed=True,
            max_timestamp=max(closed_horizon_end, b_s) + DEFAULT_MAX_FUTURE_SKEW_SEC,
        )
        if not val_target.is_valid or val_target.bar is None:
            return None
        return val_target.bar

    async def _run_certified_derived_15m_unit(
        self,
        *,
        c_state: ContractFeedRuntime,
        key_15m: StorageDatasetKey,
        key_tf: StorageDatasetKey,
        unit_buckets: Sequence[tuple[int, int]],
        target_bars: Sequence[OHLCVBar],
        applicable_journal_seqs: Sequence[tuple[str, int]],
        applicable_fence_ids: Sequence[int],
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None,
    ) -> TargetRepairReceipt | None:
        """Execute one composed Rule B strict-lane repair from COMPLETE 15m and mint receipt."""
        coord = self._coordinator
        if coord is None or not unit_buckets or len(target_bars) != len(unit_buckets):
            return None
        sorted_buckets = sorted((int(s), int(e)) for s, e in unit_buckets if int(s) < int(e))
        if not sorted_buckets:
            return None
        unit_min_s = sorted_buckets[0][0]
        unit_cutoff_ts = max(e for _, e in sorted_buckets)

        # Pre-check uncontested 15m source (zero journal / zero startup_pending_fences)
        if self._journal_unreadable:
            return None
        with self._journal_io_lock:
            for entry in self._journal_entries.values():
                if (
                    str(entry.get("provider", "topstepx")) == key_15m.provider
                    and bool(entry.get("live_mode")) is bool(key_15m.live_mode)
                    and str(entry.get("contract_id", "")).upper() == key_15m.contract_id
                    and str(entry.get("timeframe", "")) == key_15m.timeframe
                ):
                    if str(entry.get("kind") or "close_intent") == "unknown_floor":
                        return None
                    if (
                        int(entry["interval_start"]) < unit_cutoff_ts
                        and int(entry["interval_end"]) > unit_min_s
                    ):
                        return None
        src_fences = await self._sqlite.get_startup_pending_fences(key=key_15m)
        if any(
            f.reason in ("unknown_floor", "unreadable_journal")
            or (f.start_ts < unit_cutoff_ts and f.end_ts > unit_min_s)
            for f in src_fences
        ):
            return None

        src_stamp = coord.capture_scoped_stamp([(key_15m, unit_cutoff_ts)])
        if src_stamp is None:
            return None
        src_cov_snap = await self._sqlite.capture_coverage_snapshot(
            key_15m, unit_min_s, unit_cutoff_ts
        )

        base_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )

        pq_stamp_out: list[ScopedStamp | None] = []
        receipt_out: list[dict[str, Any]] = []
        wm_bar_time = max(b.time for b in target_bars)

        def _composed_commit_guard_cm_factory(
            expected_pq_stamp: ScopedStamp | None,
        ) -> Callable[[int | None], contextlib.AbstractContextManager[bool]]:
            @contextlib.contextmanager
            def _cm(self_min_s: int | None) -> Iterator[bool]:
                if expected_pq_stamp is None or not base_guard():
                    yield False
                    return
                # ONE single coord._lock acquisition for source 15m (never excluded)
                # and target HTF (only target's own in-flight mark excluded).
                with coord.hold_scoped_stamp_lock(
                    [(key_15m, unit_cutoff_ts), (key_tf, unit_cutoff_ts)],
                    (src_stamp[0], expected_pq_stamp[0]),
                    exclude_self_in_flight={key_tf: self_min_s},
                ) as stamp_ok:  # L3
                    if not stamp_ok:
                        yield False
                        return
                    with self._journal_io_lock:  # L4
                        if self._journal_unreadable:
                            yield False
                            return
                        for entry in self._journal_entries.values():
                            if (
                                str(entry.get("provider", "topstepx")) == key_15m.provider
                                and bool(entry.get("live_mode")) is bool(key_15m.live_mode)
                                and str(entry.get("contract_id", "")).upper()
                                == key_15m.contract_id
                                and str(entry.get("timeframe", "")) == key_15m.timeframe
                            ):
                                if str(entry.get("kind") or "close_intent") == "unknown_floor":
                                    yield False
                                    return
                                if (
                                    int(entry["interval_start"]) < unit_cutoff_ts
                                    and int(entry["interval_end"]) > unit_min_s
                                ):
                                    yield False
                                    return
                        yield True

            return _cm

        async def _verified_parquet_write() -> None:
            outer_repair_guard = coord.get_active_fence_guard()

            def _composed_upsert_guard() -> bool:
                if outer_repair_guard is not None and not outer_repair_guard():
                    return False
                return base_guard()

            with coord.active_fence_guard(_composed_upsert_guard):
                res = await self._parquet.upsert_bars(
                    key_tf,
                    list(target_bars),
                    root_symbol=c_state.root_symbol,
                    now_utc=eff_now,
                    _quality_lock_held=True,
                    fence_guard=_composed_upsert_guard,
                    post_commit_stamp_cutoff=unit_cutoff_ts,
                    out_post_commit_stamp=pq_stamp_out,
                )
            if res.accepted_count != len(target_bars) or res.rejected or res.written_rows < 1:
                raise PairedRepairAbortedError(
                    f"Verified Parquet upsert failed for {key_tf}: "
                    f"accepted={res.accepted_count}/{len(target_bars)}, "
                    f"rejected={len(res.rejected)}, written={res.written_rows}"
                )

        self._sqlite.claim_active_repair(key_tf)
        fence_seq: int | None = None
        committed = False
        try:
            fence_seq = await self._await_shielded(
                self._sqlite.begin_paired_repair_spans(
                    key_tf,
                    sorted_buckets,
                    repair_reason="derived_15m_barrier_repair",
                    commit_fence_guard=base_guard,
                    forbid_hard_defects=True,
                    allow_reclaim_reasons=("abandoned_derived_15m_barrier_repair",),
                )
            )
            self._sqlite.register_active_repair_fence(fence_seq)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            if fence_seq <= 0:
                return None
            committed = await self._await_shielded(
                self._sqlite.commit_paired_repair(
                    key_tf,
                    unit_min_s,
                    unit_min_s,
                    fence_seq=fence_seq,
                    parquet_write=_verified_parquet_write,
                    extra_complete_spans=sorted_buckets,
                    commit_fence_guard=base_guard,
                    require_source_complete_key=key_15m,
                    require_source_snapshot=(key_15m, src_cov_snap[0], src_cov_snap[1]),
                    require_source_no_pending_fences=(key_15m, unit_min_s, unit_cutoff_ts),
                    commit_guard_cm_factory=_composed_commit_guard_cm_factory,
                    expected_target_parquet_stamp_ref=pq_stamp_out,
                    receipt_cutoff_ts=unit_cutoff_ts,
                    out_receipt=receipt_out,
                    watermark_bar_time=wm_bar_time,
                )
            )
        except PairedRepairAbortedError as exc:
            if not base_guard():
                raise _StaleGenerationAbort from exc
            committed = False
        finally:
            self._sqlite.release_active_repair(key_tf, fence_seq)

        if not committed or len(receipt_out) != 1:
            if fence_seq is not None and fence_seq > 0 and base_guard():
                try:
                    await self._await_shielded(
                        self._sqlite.abort_abandoned_paired_repair(
                            key_tf, fence_seq, commit_fence_guard=base_guard
                        )
                    )
                except PairedRepairAbortedError:
                    pass
            return None

        rc = receipt_out[0]
        c_state.coverage_heal_seq += 1
        for b_s, b_e in sorted_buckets:
            self._clear_healed_gap_buckets(c_state, key_tf.timeframe, b_s, b_e)
        wm_after = await self._sqlite.get_watermark(key_tf)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        if wm_after is not None:
            c_state.watermarks[key_tf.timeframe] = wm_after.last_closed_bar_time
            self._aggregator.set_last_closed_time(
                key_tf.contract_id,
                key_tf.live_mode,
                key_tf.timeframe,
                wm_after.last_closed_bar_time,
                authoritative=True,
            )
        return TargetRepairReceipt(
            key=key_tf,
            committed_spans=rc["committed_spans"],
            cutoff_ts=rc["cutoff_ts"],
            target_scoped_stamp=rc["target_scoped_stamp"],
            coverage_snapshot=rc["coverage_snapshot"],
            fence_seq=rc["fence_seq"],
            applicable_journal_seqs=tuple(sorted(applicable_journal_seqs)),
            applicable_fence_ids=tuple(sorted(int(fid) for fid in applicable_fence_ids)),
        )

    async def _heal_fenced_15m_aligned_htfs_for_contract(
        self,
        c_state: ContractFeedRuntime,
        *,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> _Derived15mHealResult:
        """Scanner-independent cache-only recovery for fenced intraday 15m-derived HTFs."""
        cid = c_state.contract_id
        managed = self._live_managed_timeframes()
        target_tfs = tuple(
            tf
            for tf in _INTRADAY_15M_DERIVED_HTFS
            if tf in managed or tf in self._recovery_timeframes
        )
        if not target_tfs:
            return _Derived15mHealResult(False, 0, 0)

        # Fast zero-overhead barrier discovery (0 Parquet reads on healthy contracts!)
        tf_journal_entries: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        tf_unknown_floor_jseqs: dict[str, dict[str, int]] = {}
        tf_fences: dict[str, list[Any]] = {}
        tf_strict_abandoned: dict[str, list[tuple[int, int]]] = {}
        any_barrier = False
        for tf in target_tfs:
            try:
                key_tf = StorageDatasetKey("topstepx", c_state.live_mode, cid, tf)
            except ValueError:
                continue
            direct_j: list[tuple[str, dict[str, Any]]] = []
            uf_jseqs: dict[str, int] = {}
            with self._journal_io_lock:
                for eid, entry in self._journal_entries.items():
                    if (
                        str(entry.get("provider", "topstepx")) == key_tf.provider
                        and bool(entry.get("live_mode")) is bool(key_tf.live_mode)
                        and str(entry.get("contract_id", "")).upper() == key_tf.contract_id
                        and str(entry.get("timeframe", "")) == key_tf.timeframe
                    ):
                        if str(entry.get("kind") or "close_intent") == "unknown_floor":
                            uf_jseqs[eid] = int(entry.get("entry_seq", 0))
                        else:
                            direct_j.append((eid, dict(entry)))
            fences = await self._sqlite.get_startup_pending_fences(key=key_tf)
            cov_rows = await self._sqlite.get_coverage_intervals(key_tf)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            abandoned_strict = [
                (int(iv.start_ts), int(iv.end_ts))
                for iv in cov_rows
                if iv.status == "CORRUPTED"
                and getattr(iv, "repair_reason", "") == "abandoned_derived_15m_barrier_repair"
                and iv.start_ts < iv.end_ts
            ]
            if direct_j or uf_jseqs or fences or abandoned_strict:
                any_barrier = True
                tf_journal_entries[tf] = direct_j
                tf_unknown_floor_jseqs[tf] = uf_jseqs
                tf_fences[tf] = fences
                tf_strict_abandoned[tf] = abandoned_strict

        if not any_barrier:
            return _Derived15mHealResult(False, 0, 0)

        if self._journal_unreadable:
            return _Derived15mHealResult(True, 0, 0)

        now_mono = self._mono_clock()
        cooldown_sec = max(60.0, float(self._degraded_retry_interval_sec))

        # =====================================================================
        # MANDATORY GATE R7-G2: Classify ALL durable direct journal intents and
        # exclude overlapping SQLite subranges from the fence-only worklist
        # BEFORE ANY Parquet read or repair write begins!
        # =====================================================================
        deferred_intents = 0
        excluded_direct_spans_by_tf: dict[str, list[tuple[int, int]]] = {}
        eligible_direct_units: list[
            tuple[
                str,
                StorageDatasetKey,
                tuple[tuple[str, int], ...],
                list[tuple[int, int]],
                list[int],
            ]
        ] = []
        fence_only_candidates: list[tuple[str, StorageDatasetKey, int, int, int]] = []
        closed_break_only_fences: list[tuple[str, StorageDatasetKey, int, int, int]] = []
        discovered_buckets = 0
        any_remaining_barriers = False

        for tf in target_tfs:
            if tf not in tf_fences:
                continue
            key_tf = StorageDatasetKey("topstepx", c_state.live_mode, cid, tf)
            closed_horizon = latest_closed_bucket_end_utc(
                eff_now, tf, root_symbol=c_state.root_symbol
            )
            direct_j = sorted(
                tf_journal_entries[tf],
                key=lambda item: (int(item[1]["interval_start"]), item[0]),
            )
            fences = tf_fences[tf]
            finite_fences = [
                f for f in fences if f.reason not in ("unknown_floor", "unreadable_journal")
            ]
            excl_spans: list[tuple[int, int]] = []
            # Build map of all direct intent spans (for competing-overlap check)
            all_direct_meta: list[tuple[str, int, int, int, list[tuple[int, int]]]] = []
            for eid, entry in direct_j:
                s_ts = int(entry["interval_start"])
                e_ts = int(entry["interval_end"])
                seq = int(entry.get("entry_seq", 0))
                unit_buckets, _closed_br = _split_span_to_cme_buckets(
                    s_ts, e_ts, tf, root_symbol=c_state.root_symbol
                )
                all_direct_meta.append((eid, seq, s_ts, e_ts, unit_buckets))
                excl_spans.append((s_ts, e_ts))
                excl_spans.extend(unit_buckets)
            excluded_direct_spans_by_tf[tf] = _coalesce_spans(excl_spans)

            # P1-OVERLAP-DEADLOCK-001: Group overlapping direct close_intent entries (by raw
            # interval or expanded CME bucket convex hull) into connected-component units so
            # overlapping crash generations retire atomically instead of deadlocking each other.
            if all_direct_meta:
                all_direct_meta.sort(
                    key=lambda m: (
                        min(m[2], m[4][0][0] if m[4] else m[2]),
                        max(m[3], m[4][-1][1] if m[4] else m[3]),
                        m[0],
                    )
                )
                components: list[list[tuple[str, int, int, int, list[tuple[int, int]]]]] = []
                cur_comp: list[tuple[str, int, int, int, list[tuple[int, int]]]] = []
                cur_hi = -1
                for meta in all_direct_meta:
                    m_lo = min(meta[2], meta[4][0][0] if meta[4] else meta[2])
                    m_hi = max(meta[3], meta[4][-1][1] if meta[4] else meta[3])
                    if not cur_comp or m_lo < cur_hi:
                        cur_comp.append(meta)
                        cur_hi = max(cur_hi, m_hi) if len(cur_comp) > 1 else m_hi
                    else:
                        components.append(cur_comp)
                        cur_comp = [meta]
                        cur_hi = m_hi
                if cur_comp:
                    components.append(cur_comp)

                for comp in components:
                    comp_buckets = sorted(
                        {b for _, _, _, _, u_b in comp for b in u_b},
                        key=lambda x: x[0],
                    )
                    if not comp_buckets:
                        # Closed-break-only intent component: mark remaining (never blindly drop).
                        any_remaining_barriers = True
                        continue
                    comp_journal_seqs = tuple(
                        sorted((eid, seq) for eid, seq, _, _, _ in comp)
                    )
                    if (
                        any(e_ts > closed_horizon for _, _, _, e_ts, _ in comp)
                        or any(b_e > closed_horizon for _, b_e in comp_buckets)
                        or len(comp_buckets) > _MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS
                    ):
                        deferred_intents += len(comp)
                        any_remaining_barriers = True
                        continue
                    unit_min_s = comp_buckets[0][0]
                    unit_max_e = comp_buckets[-1][1]
                    if any(
                        (cd := c_state.derived_15m_barrier_cooldowns.get((tf, bs, be))) is not None
                        and now_mono < cd
                        for bs, be in comp_buckets
                    ):
                        any_remaining_barriers = True
                        continue
                    # All overlapping direct intents are inside this component, so bind every
                    # overlapping finite SQLite fence ID cleanly.
                    bound_fids = [
                        int(f.id)
                        for f in finite_fences
                        if int(getattr(f, "id", 0)) > 0
                        and f.start_ts < unit_max_e
                        and f.end_ts > unit_min_s
                    ]
                    eligible_direct_units.append(
                        (tf, key_tf, comp_journal_seqs, comp_buckets, bound_fids)
                    )

            # Build fence-only worklist EXCLUDING ALL hard-deferred & unresolved direct spans!
            excl_c = excluded_direct_spans_by_tf[tf]
            excl_ends = [e for _, e in excl_c]
            sorted_finite = sorted(finite_fences, key=lambda f: (int(f.start_ts), int(f.id)))
            for f in sorted_finite:
                fid = int(getattr(f, "id", 0))
                if fid <= 0:
                    continue
                clipped_e = min(int(f.end_ts), closed_horizon)
                if clipped_e <= int(f.start_ts):
                    any_remaining_barriers = True
                    continue
                if int(f.end_ts) > closed_horizon:
                    any_remaining_barriers = True
                remaining_parts = _subtract_spans_fast(
                    [(int(f.start_ts), clipped_e)], excl_c
                )
                for p_s, p_e in remaining_parts:
                    open_b, closed_b = _split_span_to_cme_buckets(
                        p_s, p_e, tf, root_symbol=c_state.root_symbol
                    )
                    if not open_b and closed_b:
                        # P1-002: Pure closed-session break remainder with zero open CME buckets.
                        if not (excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, p_s, p_e)):
                            closed_break_only_fences.append((tf, key_tf, fid, p_s, p_e))
                        continue
                    for b_s, b_e in open_b:
                        if discovered_buckets >= _MAX_15M_DERIVED_DISCOVERY_BUCKETS_PER_PASS:
                            any_remaining_barriers = True
                            break
                        if b_e > closed_horizon:
                            any_remaining_barriers = True
                            continue
                        if excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, b_s, b_e):
                            any_remaining_barriers = True
                            continue
                        cd = c_state.derived_15m_barrier_cooldowns.get((tf, b_s, b_e))
                        if cd is not None and now_mono < cd:
                            any_remaining_barriers = True
                            continue
                        discovered_buckets += 1
                        fence_only_candidates.append((tf, key_tf, fid, b_s, b_e))

            # Also include standalone abandoned strict-lane rows not overlapping direct intents
            for a_s, a_e in tf_strict_abandoned[tf]:
                clipped_e = min(a_e, closed_horizon)
                if clipped_e <= a_s:
                    any_remaining_barriers = True
                    continue
                remaining_parts = _subtract_spans_fast([(a_s, clipped_e)], excl_c)
                for p_s, p_e in remaining_parts:
                    open_b, _ = _split_span_to_cme_buckets(
                        p_s, p_e, tf, root_symbol=c_state.root_symbol
                    )
                    for b_s, b_e in open_b:
                        if discovered_buckets >= _MAX_15M_DERIVED_DISCOVERY_BUCKETS_PER_PASS:
                            any_remaining_barriers = True
                            break
                        if b_e > closed_horizon:
                            any_remaining_barriers = True
                            continue
                        if excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, b_s, b_e):
                            any_remaining_barriers = True
                            continue
                        cd = c_state.derived_15m_barrier_cooldowns.get((tf, b_s, b_e))
                        if cd is not None and now_mono < cd:
                            any_remaining_barriers = True
                            continue
                        discovered_buckets += 1
                        fence_only_candidates.append((tf, key_tf, 0, b_s, b_e))

        # Apply round-robin cursor on fence-only candidates for starvation avoidance
        if fence_only_candidates:
            # Sort deterministically by (start_ts, tf, fid) first so ascending progress is natural
            fence_only_candidates.sort(key=lambda item: (item[3], item[0], item[2]))
            start_idx = c_state.derived_15m_barrier_cursor % len(fence_only_candidates)
            if start_idx:
                fence_only_candidates = (
                    fence_only_candidates[start_idx:] + fence_only_candidates[:start_idx]
                )

        # Determine if there is any eligible unit within the 8-bucket pass budget
        has_runnable_work = any(
            len(u_b) <= _MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS
            for _, _, _, u_b, _ in eligible_direct_units
        ) or bool(fence_only_candidates)

        healed_buckets = 0
        if has_runnable_work:
            key_15m = StorageDatasetKey("topstepx", c_state.live_mode, cid, "15m")
            pq_15m_path = self._parquet.resolve_path(key_15m)
            # Check 15m source file size gate BEFORE reading Parquet!
            src_15m_size_ok = (
                pq_15m_path.exists()
                and pq_15m_path.stat().st_size <= _MAX_15M_DERIVED_SOURCE_PARQUET_BYTES
            )
            cov_15m = await self._sqlite.get_coverage_intervals(key_15m)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            complete_15m_spans = _coalesce_spans(
                [
                    (int(iv.start_ts), int(iv.end_ts))
                    for iv in cov_15m
                    if iv.status == "COMPLETE" and not iv.truncated and iv.start_ts < iv.end_ts
                ]
            )
            defective_15m_spans = _coalesce_spans(
                [
                    (int(iv.start_ts), int(iv.end_ts))
                    for iv in cov_15m
                    if iv.status in DEFECTIVE_COVERAGE_STATUSES and iv.start_ts < iv.end_ts
                ]
            )

            # Check if 15m has any active journal / unknown_floor barriers (fail closed, 0 reads)
            src_15m_fences = await self._sqlite.get_startup_pending_fences(key=key_15m)
            src_15m_j = self._journal_entries_for_stream(key_15m)
            src_15m_clean = (
                src_15m_size_ok
                and bool(complete_15m_spans)
                and not any(
                    f.reason in ("unknown_floor", "unreadable_journal") for f in src_15m_fences
                )
                and not any(
                    str(e.get("kind") or "close_intent") == "unknown_floor" for e in src_15m_j
                )
            )

            if not src_15m_clean:
                any_remaining_barriers = True
            else:
                # Compute union read range across runnable units (<= 1 Parquet read per pass!)
                all_spans_to_read: list[tuple[int, int]] = []
                for _, _, _, u_b, _ in eligible_direct_units:
                    if len(u_b) <= _MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS:
                        all_spans_to_read.extend(u_b)
                for _, _, _, b_s, b_e in fence_only_candidates[
                    :_MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS
                ]:
                    all_spans_to_read.append((b_s, b_e))

                if all_spans_to_read:
                    read_min_s = min(s for s, _ in all_spans_to_read)
                    read_max_e = max(e for _, e in all_spans_to_read)
                    raw_15m_bars = await self._parquet.read_bars(
                        key_15m,
                        start_ts=read_min_s,
                        end_ts=read_max_e,
                        include_provisional=False,
                    )
                    self._ensure_generation(
                        expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    bars_by_time: dict[int, list[OHLCVBar]] = {}
                    for b in raw_15m_bars:
                        bars_by_time.setdefault(int(b.time), []).append(b)

                    budget_left = _MAX_15M_DERIVED_BARRIER_REPAIRS_PER_PASS

                    # Step E: Eligible direct journal intents (strictly ascending within 1 attempt)
                    for tf, key_tf, comp_journal_seqs, unit_buckets, bound_fids in (
                        eligible_direct_units
                    ):
                        if len(unit_buckets) > budget_left:
                            any_remaining_barriers = True
                            continue
                        closed_horizon = latest_closed_bucket_end_utc(
                            eff_now, tf, root_symbol=c_state.root_symbol
                        )
                        target_bars: list[OHLCVBar] = []
                        valid_unit = True
                        for b_s, b_e in sorted(unit_buckets, key=lambda x: x[0]):
                            tb = self._build_derived_15m_target_bar(
                                tf=tf,
                                b_s=b_s,
                                b_e=b_e,
                                bars_by_time=bars_by_time,
                                complete_15m_spans=complete_15m_spans,
                                defective_15m_spans=defective_15m_spans,
                                closed_horizon_end=closed_horizon,
                                root_symbol=c_state.root_symbol,
                                eff_now=eff_now,
                            )
                            if tb is None:
                                valid_unit = False
                                break
                            target_bars.append(tb)
                        if not valid_unit:
                            for b_s, b_e in unit_buckets:
                                c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                    now_mono + cooldown_sec
                                )
                            any_remaining_barriers = True
                            continue

                        rc = await self._run_certified_derived_15m_unit(
                            c_state=c_state,
                            key_15m=key_15m,
                            key_tf=key_tf,
                            unit_buckets=unit_buckets,
                            target_bars=target_bars,
                            applicable_journal_seqs=comp_journal_seqs,
                            applicable_fence_ids=tuple(bound_fids),
                            eff_now=eff_now,
                            expected_gen=expected_gen,
                            expected_contract_gen=expected_contract_gen,
                        )
                        if rc is None:
                            for b_s, b_e in unit_buckets:
                                c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                    now_mono + cooldown_sec
                                )
                            any_remaining_barriers = True
                            continue

                        # Step 1: Retire component journal entries under _journal_lock.
                        async with self._journal_lock:
                            j_ok = await run_in_arbiter(
                                self._retire_finite_journal_with_receipts_sync,
                                key=key_tf,
                                entry_ids_to_seqs=dict(comp_journal_seqs),
                                required_spans=unit_buckets,
                                receipts=[rc],
                                arbiter=self._arbiter,
                                op_default_class=PriorityClass.P0,
                            )
                        if not j_ok:
                            for b_s, b_e in unit_buckets:
                                c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                    now_mono + cooldown_sec
                                )
                            any_remaining_barriers = True
                            continue

                        # Step 2: Retire bound SQLite finite fences via R7-G1 valid_spans guard
                        # including any CME closed-session breaks enclosed by certified buckets.
                        if bound_fids:
                            try:
                                enclosed_breaks_e = _collect_closed_session_spans(
                                    unit_buckets[0][0],
                                    unit_buckets[-1][1],
                                    root_symbol=c_state.root_symbol,
                                )
                                sub_spans_e = _coalesce_spans([*unit_buckets, *enclosed_breaks_e])
                                guard_cm = self._make_finite_fence_commit_guard_cm(
                                    key=key_tf,
                                    receipts=[rc],
                                    allowed_fence_ids=bound_fids,
                                    root_symbol=c_state.root_symbol,
                                    ignore_closed_session_breaks=bool(enclosed_breaks_e),
                                )
                                await self._await_shielded(
                                    self._sqlite.remove_startup_pending_fence_intervals(
                                        key_tf,
                                        sub_spans_e,
                                        allowed_fence_ids=set(bound_fids),
                                        forbid_corrupted_overlap=True,
                                        require_target_complete_spans=unit_buckets,
                                        require_target_coverage_snapshot=(
                                            unit_buckets[0][0],
                                            unit_buckets[-1][1],
                                            rc.coverage_snapshot[0],
                                            rc.coverage_snapshot[1],
                                        ),
                                        commit_guard_cm=guard_cm,
                                    )
                                )
                            except PairedRepairAbortedError:
                                for b_s, b_e in unit_buckets:
                                    c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                        now_mono + cooldown_sec
                                    )
                                any_remaining_barriers = True
                                continue

                        for b_s, b_e in unit_buckets:
                            c_state.derived_15m_barrier_cooldowns.pop((tf, b_s, b_e), None)
                        healed_buckets += len(unit_buckets)
                        budget_left -= len(unit_buckets)

                    # Step F: Fence-only SQLite batches (<= budget_left, grouped by (tf, fid))
                    processed_f_count = 0
                    grouped_f: dict[tuple[str, StorageDatasetKey, int], list[tuple[int, int]]] = {}
                    for tf, key_tf, fid, b_s, b_e in fence_only_candidates:
                        if budget_left <= 0:
                            any_remaining_barriers = True
                            break
                        if processed_f_count >= budget_left:
                            any_remaining_barriers = True
                            break
                        grouped_f.setdefault((tf, key_tf, fid), []).append((b_s, b_e))
                        processed_f_count += 1
                    c_state.derived_15m_barrier_cursor = (
                        (c_state.derived_15m_barrier_cursor + processed_f_count)
                        if fence_only_candidates
                        else 0
                    )

                    for (tf, key_tf, fid), raw_buckets in grouped_f.items():
                        # Deduplicate and keep strictly ascending
                        unit_buckets = sorted(set(raw_buckets), key=lambda x: x[0])
                        closed_horizon = latest_closed_bucket_end_utc(
                            eff_now, tf, root_symbol=c_state.root_symbol
                        )
                        valid_pairs: list[tuple[tuple[int, int], OHLCVBar]] = []
                        for b_s, b_e in unit_buckets:
                            tb = self._build_derived_15m_target_bar(
                                tf=tf,
                                b_s=b_s,
                                b_e=b_e,
                                bars_by_time=bars_by_time,
                                complete_15m_spans=complete_15m_spans,
                                defective_15m_spans=defective_15m_spans,
                                closed_horizon_end=closed_horizon,
                                root_symbol=c_state.root_symbol,
                                eff_now=eff_now,
                            )
                            if tb is None:
                                c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                    now_mono + cooldown_sec
                                )
                                any_remaining_barriers = True
                                continue
                            valid_pairs.append(((b_s, b_e), tb))
                        if not valid_pairs:
                            continue
                        v_buckets = [p[0] for p in valid_pairs]
                        v_bars = [p[1] for p in valid_pairs]
                        rc = await self._run_certified_derived_15m_unit(
                            c_state=c_state,
                            key_15m=key_15m,
                            key_tf=key_tf,
                            unit_buckets=v_buckets,
                            target_bars=v_bars,
                            applicable_journal_seqs=(),
                            applicable_fence_ids=((fid,) if fid > 0 else ()),
                            eff_now=eff_now,
                            expected_gen=expected_gen,
                            expected_contract_gen=expected_contract_gen,
                        )
                        if rc is None:
                            for b_s, b_e in v_buckets:
                                c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                    now_mono + cooldown_sec
                                )
                            any_remaining_barriers = True
                            continue
                        if fid > 0:
                            try:
                                enclosed_breaks_f = _collect_closed_session_spans(
                                    v_buckets[0][0],
                                    v_buckets[-1][1],
                                    root_symbol=c_state.root_symbol,
                                )
                                sub_spans_f = _coalesce_spans([*v_buckets, *enclosed_breaks_f])
                                guard_cm = self._make_finite_fence_commit_guard_cm(
                                    key=key_tf,
                                    receipts=[rc],
                                    allowed_fence_ids={fid},
                                    root_symbol=c_state.root_symbol,
                                    ignore_closed_session_breaks=bool(enclosed_breaks_f),
                                )
                                await self._await_shielded(
                                    self._sqlite.remove_startup_pending_fence_intervals(
                                        key_tf,
                                        sub_spans_f,
                                        allowed_fence_ids={fid},
                                        forbid_corrupted_overlap=True,
                                        require_target_complete_spans=v_buckets,
                                        require_target_coverage_snapshot=(
                                            v_buckets[0][0],
                                            v_buckets[-1][1],
                                            rc.coverage_snapshot[0],
                                            rc.coverage_snapshot[1],
                                        ),
                                        commit_guard_cm=guard_cm,
                                    )
                                )
                            except PairedRepairAbortedError:
                                for b_s, b_e in v_buckets:
                                    c_state.derived_15m_barrier_cooldowns[(tf, b_s, b_e)] = (
                                        now_mono + cooldown_sec
                                    )
                                any_remaining_barriers = True
                                continue
                        for b_s, b_e in v_buckets:
                            c_state.derived_15m_barrier_cooldowns.pop((tf, b_s, b_e), None)
                        healed_buckets += len(v_buckets)
                        budget_left -= len(v_buckets)

        # P1-002: Retire pure CME closed-session break remainders with zero open buckets
        # (never overlapping any direct journal intent or CORRUPTED/TRUNCATED coverage).
        for _tf, key_tf, fid, cb_s, cb_e in closed_break_only_fences:
            if has_open_session_in_range(cb_s, cb_e, root_symbol=c_state.root_symbol):
                continue

            @contextlib.contextmanager
            def _closed_break_guard_cm(
                _self_min_s: int | None,
                actual_valid_spans: tuple[tuple[int, int], ...],
                _k: StorageDatasetKey = key_tf,
                _root: str | None = c_state.root_symbol,
            ) -> Iterator[bool]:
                if not actual_valid_spans or any(
                    has_open_session_in_range(int(s), int(e), root_symbol=_root)
                    for s, e in actual_valid_spans
                ):
                    yield False
                    return
                u_s = min(int(s) for s, _ in actual_valid_spans)
                u_e = max(int(e) for _, e in actual_valid_spans)
                with self._journal_io_lock:
                    if self._journal_unreadable:
                        yield False
                        return
                    for entry in self._journal_entries.values():
                        if (
                            str(entry.get("provider", "topstepx")) == _k.provider
                            and bool(entry.get("live_mode")) is bool(_k.live_mode)
                            and str(entry.get("contract_id", "")).upper() == _k.contract_id
                            and str(entry.get("timeframe", "")) == _k.timeframe
                        ):
                            if str(entry.get("kind") or "close_intent") == "unknown_floor":
                                continue
                            if (
                                int(entry["interval_start"]) < u_e
                                and int(entry["interval_end"]) > u_s
                            ):
                                yield False
                                return
                    yield True

            try:
                removed_cb = await self._await_shielded(
                    self._sqlite.remove_startup_pending_fence_intervals(
                        key_tf,
                        [(cb_s, cb_e)],
                        allowed_fence_ids={fid},
                        forbid_corrupted_overlap=True,
                        commit_guard_cm=_closed_break_guard_cm,
                    )
                )
                if removed_cb > 0:
                    healed_buckets += 1
            except PairedRepairAbortedError:
                any_remaining_barriers = True

        # Step G: Check exact-horizon unknown_floor sentinel clearing for clean intraday HTFs
        key_15m_g = StorageDatasetKey("topstepx", c_state.live_mode, cid, "15m")
        key_1m_g = StorageDatasetKey("topstepx", c_state.live_mode, cid, "1m")
        cov_15m_g = await self._sqlite.get_coverage_intervals(key_15m_g)
        cov_1m_g = await self._sqlite.get_coverage_intervals(key_1m_g)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        src_15m_starts = [
            int(iv.start_ts)
            for iv in cov_15m_g
            if iv.status == "COMPLETE" and not iv.truncated and iv.start_ts < iv.end_ts
        ]
        src_1m_starts = [
            int(iv.start_ts)
            for iv in cov_1m_g
            if iv.status == "COMPLETE" and not iv.truncated and iv.start_ts < iv.end_ts
        ]
        for tf in target_tfs:
            if tf not in tf_fences:
                continue
            key_tf = StorageDatasetKey("topstepx", c_state.live_mode, cid, tf)
            post_fences = await self._sqlite.get_startup_pending_fences(key=key_tf)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            has_finite_f = any(
                f.reason not in ("unknown_floor", "unreadable_journal") for f in post_fences
            )
            has_unreadable_f = any(f.reason == "unreadable_journal" for f in post_fences)
            uf_rows = [f for f in post_fences if f.reason == "unknown_floor"]
            uf_jseqs = self._snapshot_unknown_floor_journal_seqs_for_stream(key_tf)
            has_direct_j = any(
                str(e.get("kind") or "close_intent") != "unknown_floor"
                for e in self._journal_entries_for_stream(key_tf)
            )
            if has_finite_f or has_unreadable_f or has_direct_j:
                any_remaining_barriers = True
                continue
            if uf_rows or uf_jseqs:
                closed_horizon = latest_closed_bucket_end_utc(
                    eff_now, tf, root_symbol=c_state.root_symbol
                )
                closed_1m_horizon = latest_closed_bucket_end_utc(
                    eff_now, "1m", root_symbol=c_state.root_symbol
                )
                recent_cutoff = closed_1m_horizon - 900
                cov_rows = await self._sqlite.get_coverage_intervals(key_tf)
                self._ensure_generation(
                    expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
                )
                comp_starts = [
                    int(iv.start_ts)
                    for iv in cov_rows
                    if iv.status == "COMPLETE" and not iv.truncated and iv.start_ts < iv.end_ts
                ]
                # P2-002: Never self-confirm hf_s from only key_tf's own COMPLETE rows;
                # anchor against all coverage rows, 15m/1m source floors, and backfill floor.
                authoritative_floors: list[int] = [
                    int(iv.start_ts) for iv in cov_rows if iv.start_ts < iv.end_ts
                ]
                if src_15m_starts:
                    authoritative_floors.append(
                        first_bucket_open_at_or_after(min(src_15m_starts), tf)
                    )
                if src_1m_starts:
                    authoritative_floors.append(
                        first_bucket_open_at_or_after(min(src_1m_starts), tf)
                    )
                backfill_floor_raw = eff_now - max(1, int(self._initial_backfill_bars)) * 60
                authoritative_floors.append(
                    first_bucket_open_at_or_after(backfill_floor_raw, tf)
                )
                if not comp_starts or not authoritative_floors:
                    any_remaining_barriers = True
                    continue
                hf_s = min(authoritative_floors)
                hf_e = closed_horizon
                if hf_s >= hf_e:
                    any_remaining_barriers = True
                    continue
                closed_sessions = _collect_closed_session_spans(
                    hf_s, hf_e, root_symbol=c_state.root_symbol
                )
                uf_snap = _UnknownFloorSnapshot(
                    journal_seqs=uf_jseqs,
                    sqlite_fence_ids=frozenset(
                        int(f.id) for f in uf_rows if int(getattr(f, "id", 0)) > 0
                    ),
                    sqlite_fence_bounds={
                        int(f.id): (int(f.start_ts), int(f.end_ts), str(f.reason))
                        for f in uf_rows
                        if int(getattr(f, "id", 0)) > 0
                    },
                )
                cleared = await self._retire_unknown_floor_proof_based(
                    key_tf,
                    snapshot=uf_snap,
                    c_state=c_state,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                    require_unknown_floor_horizon_proof=(
                        hf_s,
                        hf_e,
                        recent_cutoff,
                        closed_sessions,
                    ),
                    forbid_finite_journal_entries=True,
                )
                if not cleared:
                    any_remaining_barriers = True
                else:
                    healed_buckets += 1

        if healed_buckets > 0:
            await self._refresh_dirty_startup_active()

        return _Derived15mHealResult(
            has_remaining_barriers=any_remaining_barriers,
            healed_buckets=healed_buckets,
            deferred_intents=deferred_intents,
        )

    async def _run_certified_1d_rest_unit(
        self,
        *,
        c_state: ContractFeedRuntime,
        key_1d: StorageDatasetKey,
        unit_buckets: Sequence[tuple[int, int]],
        target_bars: Sequence[OHLCVBar],
        applicable_journal_seqs: Sequence[tuple[str, int]],
        applicable_fence_ids: Sequence[int],
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None,
        allow_reclaim_reasons: Collection[str] = (),
    ) -> TargetRepairReceipt | None:
        """Execute one authoritative 1d REST Rule B paired repair and mint receipt."""
        coord = self._coordinator
        if coord is None or not unit_buckets or len(target_bars) != len(unit_buckets):
            return None
        sorted_buckets = sorted((int(s), int(e)) for s, e in unit_buckets if int(s) < int(e))
        if not sorted_buckets:
            return None
        unit_min_s = sorted_buckets[0][0]
        unit_cutoff_ts = max(e for _, e in sorted_buckets)

        base_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )

        cancel_flag = [False]

        def _unit_guard() -> bool:
            return (not cancel_flag[0]) and base_guard()

        pq_stamp_out: list[ScopedStamp | None] = []
        receipt_out: list[dict[str, Any]] = []
        wm_bar_time = max(b.time for b in target_bars)

        def _composed_commit_guard_cm_factory(
            expected_pq_stamp: ScopedStamp | None,
        ) -> Callable[[int | None], contextlib.AbstractContextManager[bool]]:
            @contextlib.contextmanager
            def _cm(self_min_s: int | None) -> Iterator[bool]:
                if expected_pq_stamp is None or not _unit_guard():
                    yield False
                    return
                with coord.hold_scoped_stamp_lock(
                    [(key_1d, unit_cutoff_ts)],
                    (expected_pq_stamp[0],),
                    exclude_self_in_flight={key_1d: self_min_s},
                ) as stamp_ok:  # L3
                    if not stamp_ok:
                        yield False
                        return
                    with self._journal_io_lock:  # L4
                        if self._journal_unreadable or not _unit_guard():
                            yield False
                            return
                        exp_j_map = {str(eid): int(seq) for eid, seq in applicable_journal_seqs}
                        for eid, exp_seq in exp_j_map.items():
                            cur_entry = self._journal_entries.get(eid)
                            if cur_entry is None or int(cur_entry.get("entry_seq", 0)) != exp_seq:
                                yield False
                                return
                        for eid, entry in self._journal_entries.items():
                            if eid in exp_j_map:
                                continue
                            if (
                                str(entry.get("provider", "topstepx")) == key_1d.provider
                                and bool(entry.get("live_mode")) is bool(key_1d.live_mode)
                                and str(entry.get("contract_id", "")).upper() == key_1d.contract_id
                                and str(entry.get("timeframe", "")) == "1d"
                            ):
                                if str(entry.get("kind") or "close_intent") == "unknown_floor":
                                    continue
                                j_s = int(entry["interval_start"])
                                j_e = int(entry["interval_end"])
                                if any(j_s < be and j_e > bs for bs, be in sorted_buckets):
                                    yield False
                                    return
                        yield True

            return _cm

        async def _write_1d_bars() -> None:
            outer_repair_guard = coord.get_active_fence_guard()

            def _composed_upsert_guard() -> bool:
                if outer_repair_guard is not None and not outer_repair_guard():
                    return False
                return _unit_guard()

            with coord.active_fence_guard(_composed_upsert_guard):
                res = await self._parquet.upsert_bars(
                    key_1d,
                    list(target_bars),
                    root_symbol=c_state.root_symbol,
                    now_utc=eff_now,
                    _quality_lock_held=True,
                    fence_guard=_composed_upsert_guard,
                    post_commit_stamp_cutoff=unit_cutoff_ts,
                    out_post_commit_stamp=pq_stamp_out,
                )
            if res.accepted_count != len(target_bars) or res.rejected or res.written_rows < 1:
                raise PairedRepairAbortedError(
                    f"Verified 1d Parquet upsert failed for {key_1d}: "
                    f"accepted={res.accepted_count}/{len(target_bars)}, "
                    f"rejected={len(res.rejected)}, written={res.written_rows}"
                )

        self._sqlite.claim_active_repair(key_1d)
        fence_seq: int | None = None
        committed = False
        cancelled_exc: asyncio.CancelledError | None = None
        async def _drain_shielded(
            task: asyncio.Future[Any],
        ) -> asyncio.CancelledError | None:
            drain_cancel: asyncio.CancelledError | None = None
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError as exc:
                    if drain_cancel is None:
                        drain_cancel = exc
                except Exception:
                    break
            return drain_cancel

        try:
            begin_task = asyncio.ensure_future(
                self._sqlite.begin_paired_repair_spans(
                    key_1d,
                    sorted_buckets,
                    repair_reason="repair_in_progress",
                    commit_fence_guard=_unit_guard,
                    forbid_hard_defects=True,
                    allow_reclaim_reasons=allow_reclaim_reasons,
                )
            )
            try:
                fence_seq = await asyncio.shield(begin_task)
            except asyncio.CancelledError as exc:
                cancel_flag[0] = True
                cancelled_exc = exc
                await _drain_shielded(begin_task)
                if not begin_task.cancelled() and begin_task.exception() is None:
                    res_val = begin_task.result()
                    if isinstance(res_val, int):
                        fence_seq = res_val
                        self._sqlite.register_active_repair_fence(fence_seq)
            if cancelled_exc is not None:
                committed = False
            else:
                self._sqlite.register_active_repair_fence(fence_seq)
                self._ensure_generation(
                    expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
                )
                if fence_seq <= 0:
                    return None
                commit_task = asyncio.ensure_future(
                    self._sqlite.commit_paired_repair(
                        key_1d,
                        unit_min_s,
                        unit_min_s,
                        fence_seq=fence_seq,
                        parquet_write=_write_1d_bars,
                        extra_complete_spans=sorted_buckets,
                        commit_fence_guard=_unit_guard,
                        commit_guard_cm_factory=_composed_commit_guard_cm_factory,
                        expected_target_parquet_stamp_ref=pq_stamp_out,
                        receipt_cutoff_ts=unit_cutoff_ts,
                        out_receipt=receipt_out,
                        watermark_bar_time=wm_bar_time,
                    )
                )
                try:
                    committed = await asyncio.shield(commit_task)
                except asyncio.CancelledError as exc:
                    cancel_flag[0] = True
                    cancelled_exc = exc
                    await _drain_shielded(commit_task)
                    committed = False
        except PairedRepairAbortedError as exc:
            if not base_guard():
                raise _StaleGenerationAbort from exc
            committed = False
        finally:
            self._sqlite.release_active_repair(key_1d, fence_seq)

        if not committed or len(receipt_out) != 1:
            if fence_seq is not None and fence_seq > 0 and base_guard():
                abort_task = asyncio.ensure_future(
                    self._sqlite.abort_abandoned_paired_repair(
                        key_1d, fence_seq, commit_fence_guard=base_guard
                    )
                )
                abort_cancel = await _drain_shielded(abort_task)
                if cancelled_exc is None and abort_cancel is not None:
                    cancelled_exc = abort_cancel
            if cancelled_exc is not None:
                raise cancelled_exc
            return None

        if cancelled_exc is not None:
            raise cancelled_exc

        rc = receipt_out[0]
        return TargetRepairReceipt(
            key=key_1d,
            committed_spans=rc["committed_spans"],
            cutoff_ts=rc["cutoff_ts"],
            target_scoped_stamp=rc["target_scoped_stamp"],
            coverage_snapshot=rc["coverage_snapshot"],
            fence_seq=rc["fence_seq"],
            applicable_journal_seqs=tuple(sorted(applicable_journal_seqs)),
            applicable_fence_ids=tuple(sorted(int(fid) for fid in applicable_fence_ids)),
        )

    async def _finalize_healed_1d_unit(
        self,
        *,
        c_state: ContractFeedRuntime,
        key_1d: StorageDatasetKey,
        unit_buckets: Sequence[tuple[int, int]],
        expected_gen: int,
        expected_contract_gen: int | None,
    ) -> None:
        """Advance in-memory watermark and clear healed gap/affected state for 1d."""
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        c_state.coverage_heal_seq += 1
        for b_s, b_e in unit_buckets:
            c_state.derived_15m_barrier_cooldowns.pop(("1d", b_s, b_e), None)
            self._clear_healed_gap_buckets(c_state, "1d", b_s, b_e)
            existing_affected = c_state.affected_intervals.get("1d")
            if existing_affected:
                remaining_affected = set(
                    _subtract_spans(sorted(existing_affected), [(b_s, b_e)])
                )
                if remaining_affected:
                    c_state.affected_intervals["1d"] = remaining_affected
                else:
                    c_state.affected_intervals.pop("1d", None)
        wm_after = await self._sqlite.get_watermark(key_1d)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        if wm_after is not None:
            c_state.watermarks["1d"] = wm_after.last_closed_bar_time
            self._aggregator.set_last_closed_time(
                key_1d.contract_id,
                key_1d.live_mode,
                "1d",
                wm_after.last_closed_bar_time,
                authoritative=True,
            )

    async def _heal_fenced_1d_via_rest_for_contract(
        self,
        c_state: ContractFeedRuntime,
        *,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> _Derived15mHealResult:
        """Scanner-independent authoritative 1d REST barrier recovery for fenced 1d days."""
        managed = self._live_managed_timeframes()
        if "1d" not in managed and "1d" not in self._recovery_timeframes:
            return _Derived15mHealResult(False, 0, 0)
        if self._journal_unreadable:
            return _Derived15mHealResult(True, 0, 0)

        cid = c_state.contract_id
        try:
            key_1d = StorageDatasetKey("topstepx", c_state.live_mode, cid, "1d")
        except ValueError:
            return _Derived15mHealResult(False, 0, 0)

        direct_j: list[tuple[str, dict[str, Any]]] = []
        has_uf_journal = False
        with self._journal_io_lock:
            for eid, entry in self._journal_entries.items():
                if (
                    str(entry.get("provider", "topstepx")) == key_1d.provider
                    and bool(entry.get("live_mode")) is bool(key_1d.live_mode)
                    and str(entry.get("contract_id", "")).upper() == key_1d.contract_id
                    and str(entry.get("timeframe", "")) == "1d"
                ):
                    if str(entry.get("kind") or "close_intent") == "unknown_floor":
                        has_uf_journal = True
                    else:
                        direct_j.append((eid, dict(entry)))
        fences = await self._sqlite.get_startup_pending_fences(key=key_1d)
        self._ensure_generation(
            expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
        )
        finite_fences = [
            f for f in fences if f.reason not in ("unknown_floor", "unreadable_journal")
        ]
        has_non_finite = has_uf_journal or any(
            f.reason in ("unknown_floor", "unreadable_journal") for f in fences
        )
        if not finite_fences and not direct_j:
            return _Derived15mHealResult(has_non_finite, 0, 0)
        if self._is_rate_limit_cooldown_active():
            return _Derived15mHealResult(True, 0, 0)

        now_mono = self._mono_clock()
        cooldown_sec = max(60.0, float(self._degraded_retry_interval_sec))
        closed_1d_end = latest_closed_bucket_end_utc(
            eff_now, "1d", root_symbol=c_state.root_symbol
        )

        # R7-G2: Classify ALL direct 1d journal intents and exclude overlapping SQLite subranges
        # from the fence-only worklist BEFORE any REST, Parquet, or SQLite write.
        deferred_intents = 0
        any_remaining_barriers = has_non_finite
        excl_spans: list[tuple[int, int]] = []
        all_direct_meta: list[tuple[str, int, int, int, list[tuple[int, int]], bool]] = []
        for eid, entry in sorted(
            direct_j, key=lambda item: (int(item[1]["interval_start"]), item[0])
        ):
            s_ts = int(entry["interval_start"])
            e_ts = int(entry["interval_end"])
            seq = int(entry.get("entry_seq", 0))
            excl_spans.append((s_ts, e_ts))
            # P1-004/P2-003 + P1-001/P2-001: Keep pre-deferred intents in the connected-component
            # sweep using raw (s_ts, e_ts) so overlapping eligible intents are deferred together,
            # while skipping session_calendar on extreme timestamps in O(1).
            pre_deferred = (
                e_ts > closed_1d_end
                or s_ts >= closed_1d_end
                or s_ts < DEFAULT_MIN_BAR_TIMESTAMP
                or (e_ts - s_ts) > 14 * 86400
            )
            if pre_deferred:
                unit_buckets = []
            else:
                unit_buckets, _closed_br = _split_span_to_cme_buckets(
                    s_ts, e_ts, "1d", root_symbol=c_state.root_symbol
                )
                excl_spans.extend(unit_buckets)
            all_direct_meta.append((eid, seq, s_ts, e_ts, unit_buckets, pre_deferred))
        excl_c = _coalesce_spans(excl_spans)
        excl_ends = [e for _, e in excl_c]

        eligible_direct_units: list[
            tuple[tuple[tuple[str, int], ...], list[tuple[int, int]], list[int]]
        ] = []

        if all_direct_meta:
            all_direct_meta.sort(
                key=lambda m: (
                    min(m[2], m[4][0][0] if m[4] else m[2]),
                    max(m[3], m[4][-1][1] if m[4] else m[3]),
                    m[0],
                )
            )
            components: list[list[tuple[str, int, int, int, list[tuple[int, int]], bool]]] = []
            cur_comp: list[tuple[str, int, int, int, list[tuple[int, int]], bool]] = []
            cur_hi = -1
            for meta in all_direct_meta:
                m_lo = min(meta[2], meta[4][0][0] if meta[4] else meta[2])
                m_hi = max(meta[3], meta[4][-1][1] if meta[4] else meta[3])
                if not cur_comp or m_lo < cur_hi:
                    cur_comp.append(meta)
                    cur_hi = max(cur_hi, m_hi) if len(cur_comp) > 1 else m_hi
                else:
                    components.append(cur_comp)
                    cur_comp = [meta]
                    cur_hi = m_hi
            if cur_comp:
                components.append(cur_comp)

            for comp in components:
                comp_buckets = sorted(
                    {b for _, _, _, _, u_b, _ in comp for b in u_b},
                    key=lambda x: x[0],
                )
                if (
                    any(pre_def for _, _, _, _, _, pre_def in comp)
                    or any(e_ts > closed_1d_end for _, _, _, e_ts, _, _ in comp)
                    or any(b_e > closed_1d_end for _, b_e in comp_buckets)
                    or len(comp_buckets) > _MAX_1D_BARRIER_REPAIRS_PER_PASS
                ):
                    deferred_intents += len(comp)
                    any_remaining_barriers = True
                    continue
                if not comp_buckets:
                    any_remaining_barriers = True
                    continue
                if any(
                    (cd := c_state.derived_15m_barrier_cooldowns.get(("1d", bs, be))) is not None
                    and now_mono < cd
                    for bs, be in comp_buckets
                ):
                    any_remaining_barriers = True
                    continue
                comp_journal_seqs = tuple(sorted((eid, seq) for eid, seq, _, _, _, _ in comp))
                unit_min_s = comp_buckets[0][0]
                unit_max_e = comp_buckets[-1][1]
                bound_fids = [
                    int(f.id)
                    for f in finite_fences
                    if int(getattr(f, "id", 0)) > 0
                    and f.start_ts < unit_max_e
                    and f.end_ts > unit_min_s
                ]
                eligible_direct_units.append((comp_journal_seqs, comp_buckets, bound_fids))

        # Fence-only worklist (excluding ALL direct journal intent spans per R7-G2)
        fence_bucket_fids: dict[tuple[int, int], set[int]] = {}
        closed_break_only_fences: list[tuple[int, int, int]] = []
        active_piece_keys: set[tuple[int, int, int]] = set()
        for f in sorted(finite_fences, key=lambda row: (int(row.start_ts), int(row.id))):
            fid = int(getattr(f, "id", 0))
            if fid <= 0:
                continue
            clipped_e = min(int(f.end_ts), closed_1d_end)
            if clipped_e <= int(f.start_ts):
                any_remaining_barriers = True
                continue
            if int(f.end_ts) > closed_1d_end:
                any_remaining_barriers = True
            remaining_parts = _subtract_spans_fast([(int(f.start_ts), clipped_e)], excl_c)
            for p_s, p_e in remaining_parts:
                # P1-003/P2-003 + P1-001/P2-001: Bound extreme int64 discovery and advance
                # a per-(fid, p_s, p_e) 64-day sliding cursor so split long pieces progress.
                if p_s < DEFAULT_MIN_BAR_TIMESTAMP:
                    any_remaining_barriers = True
                    p_s = DEFAULT_MIN_BAR_TIMESTAMP
                if p_e <= p_s:
                    continue
                if (p_e - p_s) > 64 * 86400:
                    any_remaining_barriers = True
                    piece_key = (fid, p_s, p_e)
                    active_piece_keys.add(piece_key)
                    cur_ts = c_state.barrier_1d_window_cursors.get(piece_key, p_s)
                    win_s = cur_ts if p_s <= cur_ts < p_e else p_s
                    win_e = min(p_e, win_s + 64 * 86400)
                    c_state.barrier_1d_window_cursors[piece_key] = (
                        win_e if win_e < p_e else p_s
                    )
                    p_s, p_e = win_s, win_e
                open_b, closed_b = _split_span_to_cme_buckets(
                    p_s, p_e, "1d", root_symbol=c_state.root_symbol
                )
                if not open_b and closed_b:
                    if not (excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, p_s, p_e)):
                        closed_break_only_fences.append((fid, p_s, p_e))
                    continue
                for b_s, b_e in open_b:
                    if b_e > closed_1d_end:
                        any_remaining_barriers = True
                        continue
                    if excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, b_s, b_e):
                        any_remaining_barriers = True
                        continue
                    cd = c_state.derived_15m_barrier_cooldowns.get(("1d", b_s, b_e))
                    if cd is not None and now_mono < cd:
                        any_remaining_barriers = True
                        continue
                    fence_bucket_fids.setdefault((b_s, b_e), set()).add(fid)
        for stale_key in list(c_state.barrier_1d_window_cursors):
            if stale_key not in active_piece_keys:
                c_state.barrier_1d_window_cursors.pop(stale_key, None)

        hard_defect_spans: list[tuple[int, int]] = []
        direct_hard_defect_spans: list[tuple[int, int]] = []
        if eligible_direct_units or fence_bucket_fids:
            cov_1d = await self._sqlite.get_coverage_intervals(key_1d)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            hard_defect_spans = _coalesce_spans(
                [
                    (int(iv.start_ts), int(iv.end_ts))
                    for iv in cov_1d
                    if iv.status in ("CORRUPTED", "TRUNCATED") and iv.start_ts < iv.end_ts
                ]
            )
            # P1-001/P2-001: Eligible direct 1d journal components may reclaim their own
            # abandoned_repair_reclaimed rows while keeping TRUNCATED and all other defects blocked.
            direct_hard_defect_spans = _coalesce_spans(
                [
                    (int(iv.start_ts), int(iv.end_ts))
                    for iv in cov_1d
                    if iv.status in ("CORRUPTED", "TRUNCATED")
                    and iv.start_ts < iv.end_ts
                    and not (
                        iv.status == "CORRUPTED"
                        and getattr(iv, "repair_reason", "") == "abandoned_repair_reclaimed"
                    )
                ]
            )
        hard_defect_ends = [e for _, e in hard_defect_spans]
        direct_hard_defect_ends = [e for _, e in direct_hard_defect_spans]

        async def _fetch_1d_bucket(b_s: int, b_e: int) -> OHLCVBar | None:
            fetch_end = pad_open_1d_rest_end_ts(
                "1d", b_s, b_e, eff_now, root_symbol=c_state.root_symbol
            )
            try:
                page_res = await asyncio.wait_for(
                    self._rest.retrieve_bars_paginated(
                        contract_id=cid,
                        live=c_state.live_mode,
                        timeframe="1d",
                        start_ts=b_s,
                        end_ts=fetch_end,
                        include_partial_bar=False,
                        root_symbol=c_state.root_symbol,
                    ),
                    timeout=self._settings.signalr_recovery_timeout_sec,
                )
            except (asyncio.CancelledError, _StaleGenerationAbort):
                raise
            except Exception as exc:
                if self._is_rate_limit_error(exc):
                    raise
                return None
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            valid_bars, issues = self._validate_rest_bars(
                page_res.raw_bars,
                key=key_1d,
                tf="1d",
                eff_now=eff_now,
                eff_root=c_state.root_symbol,
                interval_start=b_s,
                interval_end=fetch_end,
                normalize_historical_1d_midnight=True,
            )
            if page_res.truncated or page_res.provider_gap or issues:
                return None
            matching = [b for b in valid_bars if b.is_closed and b_s <= b.time < b_e]
            if len(matching) != 1:
                return None
            return matching[0]

        async def _refresh_overlapping_finite_fids(
            spans: Sequence[tuple[int, int]],
        ) -> list[int]:
            if not spans:
                return []
            cur_fences = await self._sqlite.get_startup_pending_fences(key=key_1d)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            return sorted(
                {
                    int(f.id)
                    for f in cur_fences
                    if int(getattr(f, "id", 0)) > 0
                    and f.reason not in ("unknown_floor", "unreadable_journal")
                    and any(int(f.start_ts) < se and int(f.end_ts) > ss for ss, se in spans)
                }
            )

        def _enclosed_breaks_between_buckets(
            buckets: Sequence[tuple[int, int]],
            *,
            check_excl: bool = True,
        ) -> list[tuple[int, int]]:
            if len(buckets) < 2:
                return []
            ordered = sorted(buckets, key=lambda x: x[0])
            breaks: list[tuple[int, int]] = []
            for idx in range(len(ordered) - 1):
                prev_e = ordered[idx][1]
                next_s = ordered[idx + 1][0]
                if prev_e >= next_s:
                    continue
                if has_open_session_in_range(prev_e, next_s, root_symbol=c_state.root_symbol):
                    continue
                for cb_s, cb_e in _collect_closed_session_spans(
                    prev_e, next_s, root_symbol=c_state.root_symbol
                ):
                    if not check_excl or not (
                        excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, cb_s, cb_e)
                    ):
                        breaks.append((cb_s, cb_e))
            return _coalesce_spans(breaks)

        def _set_cooldown(buckets: Sequence[tuple[int, int]]) -> None:
            exp = self._mono_clock() + cooldown_sec
            for bs, be in buckets:
                c_state.derived_15m_barrier_cooldowns[("1d", bs, be)] = exp

        retire_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )
        healed_buckets = 0
        budget_left = _MAX_1D_BARRIER_REPAIRS_PER_PASS

        # Eligible direct 1d journal intent components
        for comp_journal_seqs, comp_buckets, _stale_bound_fids in eligible_direct_units:
            if len(comp_buckets) > budget_left:
                any_remaining_barriers = True
                continue
            if direct_hard_defect_spans and any(
                _any_span_overlaps_sorted(
                    direct_hard_defect_spans, direct_hard_defect_ends, bs, be
                )
                for bs, be in comp_buckets
            ):
                any_remaining_barriers = True
                continue
            target_bars: list[OHLCVBar] = []
            fetch_ok = True
            for b_s, b_e in comp_buckets:
                budget_left = max(0, budget_left - 1)
                bar = await _fetch_1d_bucket(b_s, b_e)
                if bar is None:
                    fetch_ok = False
                    break
                target_bars.append(bar)
            if not fetch_ok:
                _set_cooldown(comp_buckets)
                any_remaining_barriers = True
                continue
            bound_fids = await _refresh_overlapping_finite_fids(comp_buckets)
            rc = await self._run_certified_1d_rest_unit(
                c_state=c_state,
                key_1d=key_1d,
                unit_buckets=comp_buckets,
                target_bars=target_bars,
                applicable_journal_seqs=comp_journal_seqs,
                applicable_fence_ids=tuple(bound_fids),
                eff_now=eff_now,
                expected_gen=expected_gen,
                expected_contract_gen=expected_contract_gen,
                allow_reclaim_reasons=("abandoned_repair_reclaimed",),
            )
            if rc is None:
                _set_cooldown(comp_buckets)
                any_remaining_barriers = True
                continue

            # DR-001 Step 1: Retire direct 1d journal entries before bound SQLite fences.
            async with self._journal_lock:
                j_ok = await run_in_arbiter(
                    self._retire_finite_journal_with_receipts_sync,
                    key=key_1d,
                    entry_ids_to_seqs=dict(comp_journal_seqs),
                    required_spans=comp_buckets,
                    receipts=[rc],
                    base_guard=retire_guard,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
            if not j_ok:
                _set_cooldown(comp_buckets)
                any_remaining_barriers = True
                continue

            # DR-001 Step 2: Retire bound SQLite finite fences via R7-G1 valid_spans guard.
            if bound_fids:
                try:
                    enclosed_breaks = _enclosed_breaks_between_buckets(
                        comp_buckets, check_excl=False
                    )
                    sub_spans = _coalesce_spans([*comp_buckets, *enclosed_breaks])
                    guard_cm = self._make_finite_fence_commit_guard_cm(
                        key=key_1d,
                        receipts=[rc],
                        allowed_fence_ids=bound_fids,
                        root_symbol=c_state.root_symbol,
                        ignore_closed_session_breaks=bool(enclosed_breaks),
                        base_guard=retire_guard,
                    )
                    await self._await_shielded(
                        self._sqlite.remove_startup_pending_fence_intervals(
                            key_1d,
                            sub_spans,
                            clear_unknown_floor=False,
                            allowed_fence_ids=set(bound_fids),
                            forbid_corrupted_overlap=True,
                            require_target_complete_spans=comp_buckets,
                            require_target_coverage_snapshot=(
                                comp_buckets[0][0],
                                comp_buckets[-1][1],
                                rc.coverage_snapshot[0],
                                rc.coverage_snapshot[1],
                            ),
                            commit_fence_guard=retire_guard,
                            commit_guard_cm=guard_cm,
                        )
                    )
                except PairedRepairAbortedError:
                    _set_cooldown(comp_buckets)
                    any_remaining_barriers = True
                    continue

            await self._finalize_healed_1d_unit(
                c_state=c_state,
                key_1d=key_1d,
                unit_buckets=comp_buckets,
                expected_gen=expected_gen,
                expected_contract_gen=expected_contract_gen,
            )
            healed_buckets += len(comp_buckets)

        # Fence-only closed 1d buckets: exclude hard-defect days BEFORE budget slicing (P2-002),
        # consume budget on every REST fetch attempt (P1-003/P2-001), and batch only contiguous
        # runs with no intervening open session or excluded direct journal intent (P1-004/P2-004).
        sorted_fence_buckets = sorted(fence_bucket_fids.keys(), key=lambda item: item[0])
        eligible_f_buckets: list[tuple[int, int]] = []
        for b_s, b_e in sorted_fence_buckets:
            if hard_defect_spans and _any_span_overlaps_sorted(
                hard_defect_spans, hard_defect_ends, b_s, b_e
            ):
                any_remaining_barriers = True
                continue
            eligible_f_buckets.append((b_s, b_e))

        if eligible_f_buckets and budget_left <= 0:
            any_remaining_barriers = True
        elif eligible_f_buckets:
            # P1-002: Round-robin selection across eligible_f_buckets prevents older failing
            # days from starving viable newer days across cooldown cycles.
            start_idx = next(
                (
                    idx
                    for idx, (b_s, _b_e) in enumerate(eligible_f_buckets)
                    if b_s >= c_state.barrier_1d_rr_cursor
                ),
                0,
            )
            rotated_f_buckets = (
                eligible_f_buckets[start_idx:] + eligible_f_buckets[:start_idx]
            )
            selected_f_buckets = rotated_f_buckets[:budget_left]
            if len(eligible_f_buckets) > len(selected_f_buckets):
                any_remaining_barriers = True
            c_state.barrier_1d_rr_cursor = (
                0
                if start_idx + len(selected_f_buckets) >= len(eligible_f_buckets)
                else selected_f_buckets[-1][1]
            )
            valid_f_pairs: list[tuple[tuple[int, int], OHLCVBar]] = []
            rate_limit_exc: UpstreamHTTPError | None = None
            for b_s, b_e in selected_f_buckets:
                budget_left = max(0, budget_left - 1)
                try:
                    bar = await _fetch_1d_bucket(b_s, b_e)
                except UpstreamHTTPError as exc:
                    if exc.status_code == 429:
                        any_remaining_barriers = True
                        rate_limit_exc = exc
                        break
                    raise
                if bar is None:
                    _set_cooldown([(b_s, b_e)])
                    any_remaining_barriers = True
                    continue
                valid_f_pairs.append(((b_s, b_e), bar))
            valid_f_pairs.sort(key=lambda item: item[0][0])

            f_runs: list[list[tuple[tuple[int, int], OHLCVBar]]] = []
            for pair in valid_f_pairs:
                b_s, b_e = pair[0]
                if not f_runs:
                    f_runs.append([pair])
                    continue
                prev_e = f_runs[-1][-1][0][1]
                has_open_gap = prev_e < b_s and bool(
                    _subtract_closed_session_breaks(
                        [(prev_e, b_s)], root_symbol=c_state.root_symbol
                    )
                )
                has_excl_gap = (
                    prev_e < b_s
                    and bool(excl_c)
                    and _any_span_overlaps_sorted(excl_c, excl_ends, prev_e, b_s)
                )
                has_defect_gap = (
                    prev_e < b_s
                    and bool(hard_defect_spans)
                    and _any_span_overlaps_sorted(hard_defect_spans, hard_defect_ends, prev_e, b_s)
                )
                if has_open_gap or has_excl_gap or has_defect_gap:
                    f_runs.append([pair])
                else:
                    f_runs[-1].append(pair)

            for run_pairs in f_runs:
                v_buckets = [p[0] for p in run_pairs]
                v_bars = [p[1] for p in run_pairs]
                sorted_fids = tuple(await _refresh_overlapping_finite_fids(v_buckets))
                rc = await self._run_certified_1d_rest_unit(
                    c_state=c_state,
                    key_1d=key_1d,
                    unit_buckets=v_buckets,
                    target_bars=v_bars,
                    applicable_journal_seqs=(),
                    applicable_fence_ids=sorted_fids,
                    eff_now=eff_now,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                if rc is None:
                    _set_cooldown(v_buckets)
                    any_remaining_barriers = True
                    continue
                retire_ok = True
                if sorted_fids:
                    try:
                        enclosed_breaks_f = _enclosed_breaks_between_buckets(v_buckets)
                        sub_spans_f = _coalesce_spans([*v_buckets, *enclosed_breaks_f])
                        guard_cm = self._make_finite_fence_commit_guard_cm(
                            key=key_1d,
                            receipts=[rc],
                            allowed_fence_ids=sorted_fids,
                            root_symbol=c_state.root_symbol,
                            ignore_closed_session_breaks=bool(enclosed_breaks_f),
                            base_guard=retire_guard,
                        )
                        await self._await_shielded(
                            self._sqlite.remove_startup_pending_fence_intervals(
                                key_1d,
                                sub_spans_f,
                                clear_unknown_floor=False,
                                allowed_fence_ids=set(sorted_fids),
                                forbid_corrupted_overlap=True,
                                require_target_complete_spans=v_buckets,
                                require_target_coverage_snapshot=(
                                    v_buckets[0][0],
                                    v_buckets[-1][1],
                                    rc.coverage_snapshot[0],
                                    rc.coverage_snapshot[1],
                                ),
                                commit_fence_guard=retire_guard,
                                commit_guard_cm=guard_cm,
                            )
                        )
                    except PairedRepairAbortedError:
                        _set_cooldown(v_buckets)
                        any_remaining_barriers = True
                        retire_ok = False
                if retire_ok:
                    await self._finalize_healed_1d_unit(
                        c_state=c_state,
                        key_1d=key_1d,
                        unit_buckets=v_buckets,
                        expected_gen=expected_gen,
                        expected_contract_gen=expected_contract_gen,
                    )
                    healed_buckets += len(v_buckets)
            if rate_limit_exc is not None:
                if healed_buckets > 0:
                    await self._refresh_dirty_startup_active()
                raise rate_limit_exc

        # If this pass healed open 1d buckets, also pick up any newly isolated pure CME
        # closed-session break remainders (e.g., leading 17:00-18:00 ET break after day 3).
        if healed_buckets > 0:
            post_fences = await self._sqlite.get_startup_pending_fences(key=key_1d)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            seen_cb = {(s, e) for _, s, e in closed_break_only_fences}
            for pf in post_fences:
                pf_id = int(getattr(pf, "id", 0))
                if pf_id <= 0 or pf.reason in ("unknown_floor", "unreadable_journal"):
                    continue
                pf_s = int(pf.start_ts)
                if pf_s < DEFAULT_MIN_BAR_TIMESTAMP:
                    continue
                pf_e = min(int(pf.end_ts), closed_1d_end)
                if pf_e <= pf_s or (pf_s, pf_e) in seen_cb:
                    continue
                if excl_c and _any_span_overlaps_sorted(excl_c, excl_ends, pf_s, pf_e):
                    continue
                if not has_open_session_in_range(pf_s, pf_e, root_symbol=c_state.root_symbol):
                    closed_break_only_fences.append((pf_id, pf_s, pf_e))
                    seen_cb.add((pf_s, pf_e))

        # Retire pure CME closed-session break remainders with zero open buckets (0 REST calls).
        base_cb_guard = self._make_write_fence_guard(
            expected_gen=expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
            allow_overflow_recovery=True,
        )
        for _stale_fid, cb_s, cb_e in closed_break_only_fences:
            if has_open_session_in_range(cb_s, cb_e, root_symbol=c_state.root_symbol):
                continue
            cb_fids = await _refresh_overlapping_finite_fids([(cb_s, cb_e)])
            if not cb_fids:
                continue

            @contextlib.contextmanager
            def _closed_break_1d_guard_cm(
                _self_min_s: int | None,
                actual_valid_spans: tuple[tuple[int, int], ...],
                _k: StorageDatasetKey = key_1d,
                _root: str | None = c_state.root_symbol,
            ) -> Iterator[bool]:
                if not actual_valid_spans or any(
                    has_open_session_in_range(int(s), int(e), root_symbol=_root)
                    for s, e in actual_valid_spans
                ):
                    yield False
                    return
                u_s = min(int(s) for s, _ in actual_valid_spans)
                u_e = max(int(e) for _, e in actual_valid_spans)
                with self._journal_io_lock:
                    if self._journal_unreadable or not base_cb_guard():
                        yield False
                        return
                    for entry in self._journal_entries.values():
                        if (
                            str(entry.get("provider", "topstepx")) == _k.provider
                            and bool(entry.get("live_mode")) is bool(_k.live_mode)
                            and str(entry.get("contract_id", "")).upper() == _k.contract_id
                            and str(entry.get("timeframe", "")) == "1d"
                        ):
                            if str(entry.get("kind") or "close_intent") == "unknown_floor":
                                continue
                            if (
                                int(entry["interval_start"]) < u_e
                                and int(entry["interval_end"]) > u_s
                            ):
                                yield False
                                return
                    yield True

            try:
                removed_cb = await self._await_shielded(
                    self._sqlite.remove_startup_pending_fence_intervals(
                        key_1d,
                        [(cb_s, cb_e)],
                        clear_unknown_floor=False,
                        allowed_fence_ids=set(cb_fids),
                        forbid_corrupted_overlap=True,
                        commit_fence_guard=base_cb_guard,
                        commit_guard_cm=_closed_break_1d_guard_cm,
                    )
                )
                if removed_cb > 0:
                    healed_buckets += 1
            except PairedRepairAbortedError:
                any_remaining_barriers = True

        if healed_buckets > 0:
            await self._refresh_dirty_startup_active()

        return _Derived15mHealResult(
            has_remaining_barriers=any_remaining_barriers,
            healed_buckets=healed_buckets,
            deferred_intents=deferred_intents,
        )

    async def _run_bounded_abandoned_repairs_for_contract(
        self,
        c_state: ContractFeedRuntime,
        *,
        eff_now: int,
        expected_gen: int,
        expected_contract_gen: int | None = None,
    ) -> bool:
        max_lookback_days = max(1, int(getattr(self._settings, "history_max_lookback_days", 180)))
        min_allowed_ts = max(DEFAULT_MIN_BAR_TIMESTAMP, eff_now - (max_lookback_days * 86_400))
        covered_start_1m = eff_now + 1
        if "1m" in self._recovery_timeframes:
            try:
                key_1m = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, "1m")
                cov_1m = await self._sqlite.get_coverage_intervals(key_1m)
                self._ensure_generation(
                    expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
                )
                comp_starts = [
                    iv.start_ts
                    for iv in cov_1m
                    if iv.status == "COMPLETE" and iv.start_ts < iv.end_ts
                ]
                if comp_starts:
                    covered_start_1m = min(comp_starts)
            except ValueError:
                pass

        now_mono = self._mono_clock()
        candidates: list[tuple[str, StorageDatasetKey, int, int]] = []
        any_corrupted = False
        for tf in self._recovery_timeframes:
            try:
                key = StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, tf)
            except ValueError:
                continue
            closed_end_tf = latest_closed_bucket_end_utc(
                eff_now, tf, root_symbol=c_state.root_symbol
            )
            cov_rows = await self._sqlite.get_coverage_intervals(key)
            self._ensure_generation(
                expected_gen, c_state=c_state, expected_contract_gen=expected_contract_gen
            )
            for iv in cov_rows:
                if iv.status != "CORRUPTED" or iv.start_ts >= iv.end_ts:
                    continue
                any_corrupted = True
                repair_reason = getattr(iv, "repair_reason", "")
                if repair_reason in _STRICT_LANE_REPAIR_REASONS:
                    continue
                if not (
                    repair_reason == "abandoned_repair_reclaimed"
                    or (tf == "1d" and repair_reason == "quarantine")
                ):
                    continue
                span_s = max(iv.start_ts, min_allowed_ts)
                span_e = min(iv.end_ts, closed_end_tf)
                if span_e <= span_s:
                    continue
                if tf == "1d":
                    # P1-003: Exclude R7-G2 direct 1d journal intents from abandoned repairs.
                    if any(
                        str(e.get("kind") or "close_intent") != "unknown_floor"
                        and int(e["interval_start"]) < span_e
                        and int(e["interval_end"]) > span_s
                        for e in self._journal_entries_for_stream(key)
                    ):
                        continue
                cooldown_until = c_state.abandoned_repair_cooldowns.get((tf, span_s, span_e))
                if cooldown_until is not None and now_mono < cooldown_until:
                    continue
                candidates.append((tf, key, span_s, span_e))

        attempts = 0
        candidates_processed = 0
        if candidates:
            start_idx = c_state.abandoned_repair_cursor % len(candidates)
            rotated_candidates = candidates[start_idx:] + candidates[:start_idx]
        else:
            start_idx = 0
            rotated_candidates = []
        cooldown_sec = max(120.0, 2.0 * float(self._degraded_retry_interval_sec))
        for tf, key, span_s, span_e in rotated_candidates:
            if attempts >= _MAX_ABANDONED_REPAIRS_PER_PASS:
                break
            attempts += 1
            candidates_processed += 1
            repaired = False
            budget_exhausted = False
            skip_parent_cooldown = False
            src_tf = "1m" if tf == "1d" else resolve_resample_source(tf)
            if tf == "1m" or src_tf is None or span_s < covered_start_1m:
                if tf in {"1m", "5m", "15m", "1h", "4h", "1d"}:
                    repaired = await self._repair_abandoned_span_via_rest(
                        c_state=c_state,
                        key=key,
                        tf=tf,
                        span_s=span_s,
                        span_e=span_e,
                        eff_now=eff_now,
                        expected_gen=expected_gen,
                        expected_contract_gen=expected_contract_gen,
                    )
                elif src_tf is not None:
                    repaired = await self._repair_abandoned_span_from_source(
                        c_state=c_state,
                        key=key,
                        tf=tf,
                        src_tf=src_tf,
                        span_s=span_s,
                        span_e=span_e,
                        eff_now=eff_now,
                        expected_gen=expected_gen,
                        expected_contract_gen=expected_contract_gen,
                    )
            else:
                repaired = await self._repair_abandoned_span_from_source(
                    c_state=c_state,
                    key=key,
                    tf=tf,
                    src_tf=src_tf,
                    span_s=span_s,
                    span_e=span_e,
                    eff_now=eff_now,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                if not repaired and tf == "1d":
                    self._ensure_generation(
                        expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    remaining_cov = await self._sqlite.get_coverage_intervals(key)
                    self._ensure_generation(
                        expected_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    remaining_corrupted = _coalesce_spans(
                        [
                            (max(r.start_ts, span_s), min(r.end_ts, span_e))
                            for r in remaining_cov
                            if r.status == "CORRUPTED"
                            and getattr(r, "repair_reason", "")
                            in {"abandoned_repair_reclaimed", "quarantine"}
                            and min(r.end_ts, span_e) > max(r.start_ts, span_s)
                        ]
                    )
                    atomic_sub_spans = [
                        sub
                        for rem_s, rem_e in remaining_corrupted
                        for sub in _split_1d_atomic_spans(
                            rem_s, rem_e, root_symbol=c_state.root_symbol
                        )
                    ]
                    if atomic_sub_spans:
                        all_repaired = True
                        attempted_sub_spans = 0
                        skipped_by_cooldown = False
                        for sub_s, sub_e in atomic_sub_spans:
                            sub_cd = c_state.abandoned_repair_cooldowns.get((tf, sub_s, sub_e))
                            if sub_cd is not None and now_mono < sub_cd:
                                all_repaired = False
                                skipped_by_cooldown = True
                                continue
                            if attempted_sub_spans > 0:
                                if attempts >= _MAX_ABANDONED_REPAIRS_PER_PASS:
                                    all_repaired = False
                                    budget_exhausted = True
                                    break
                                attempts += 1
                            attempted_sub_spans += 1
                            self._ensure_generation(
                                expected_gen,
                                c_state=c_state,
                                expected_contract_gen=expected_contract_gen,
                            )
                            part_ok = await self._repair_abandoned_span_via_rest(
                                c_state=c_state,
                                key=key,
                                tf=tf,
                                span_s=sub_s,
                                span_e=sub_e,
                                eff_now=eff_now,
                                expected_gen=expected_gen,
                                expected_contract_gen=expected_contract_gen,
                            )
                            if part_ok:
                                c_state.abandoned_repair_cooldowns.pop((tf, sub_s, sub_e), None)
                            else:
                                c_state.abandoned_repair_cooldowns[(tf, sub_s, sub_e)] = (
                                    self._mono_clock() + cooldown_sec
                                )
                                all_repaired = False
                        if attempted_sub_spans == 0:
                            attempts = max(0, attempts - 1)
                            skip_parent_cooldown = True
                        elif budget_exhausted or skipped_by_cooldown:
                            skip_parent_cooldown = True
                        repaired = all_repaired
                    else:
                        repaired = True
                        attempts = max(0, attempts - 1)
            if repaired:
                c_state.abandoned_repair_cooldowns.pop((tf, span_s, span_e), None)
            else:
                if not (tf == "1d" and (budget_exhausted or skip_parent_cooldown)):
                    c_state.abandoned_repair_cooldowns[(tf, span_s, span_e)] = (
                        self._mono_clock() + cooldown_sec
                    )
                c_state.unresolved_gaps += 1
        if rotated_candidates:
            c_state.abandoned_repair_cursor = (
                start_idx + candidates_processed
            ) % len(rotated_candidates)

        if not any_corrupted:
            return False
        return self._sqlite.has_corrupted_coverage_sync(
            live_mode=c_state.live_mode,
            contract_id=c_state.contract_id,
            timeframes=tuple(self._recovery_timeframes),
        )

    def _can_start_contract_recovery_now(self, c_state: ContractFeedRuntime) -> bool:
        return (
            self._running
            and self._settings.signalr_enabled
            and self._auth.is_connected
            and self._hub.is_connected
            and not self._is_rate_limit_cooldown_active()
            and not self._global_recovery_active
            and (c_state.recovery_task is None or c_state.recovery_task.done())
        )

    def _launch_contract_recovery(
        self,
        c_state: ContractFeedRuntime,
        *,
        reason: str = "targeted",
        now_utc: int | None = None,
        respect_cooldown: bool = True,
    ) -> asyncio.Task[None] | None:
        del reason
        if respect_cooldown and self._is_rate_limit_cooldown_active():
            return None
        if not self._settings.per_contract_recovery_enabled:
            self._bump_generation_and_cancel_live_tasks()
            self._transition_all_contracts("RECOVERING")
            return self._start_recovery_task(now_utc=now_utc, respect_cooldown=respect_cooldown)
        if "_start_recovery_task" in self.__dict__:
            self._bump_generation_and_cancel_live_tasks()
            self._transition_all_contracts("RECOVERING")
            return self._start_recovery_task()
        if c_state.recovery_task is not None and not c_state.recovery_task.done():
            c_state.recovery_task.cancel()
        expected_global_gen, expected_contract_gen = (
            self._bump_contract_generation_and_cancel_live_tasks(c_state)
        )
        with c_state.interior_lineage_lock:
            if c_state.local_overflowed:
                c_state.interior_lineage_epoch += 1
                c_state.recent_interior_omission_first_seen.clear()
                c_state.recent_interior_omission_confirmed.clear()
            c_state.local_overflowed = False
        c_state.state = "RECOVERING"
        self.bump_forming_rev(c_state.contract_id, c_state.live_mode)
        self._recompute_aggregate_state()
        self._broadcast_status()
        c_state.recovery_task = asyncio.create_task(
            self._run_contract_recovery(
                c_state.contract_id,
                expected_global_gen=expected_global_gen,
                expected_contract_gen=expected_contract_gen,
                now_utc=now_utc,
            ),
            name=f"live-feed-recovery-{c_state.contract_id}",
        )
        if self._recovery_task is None or self._recovery_task.done():
            self._recovery_task = c_state.recovery_task
        return c_state.recovery_task

    def _launch_degraded_batch_recovery(
        self,
        contracts: Sequence[ContractFeedRuntime],
    ) -> asyncio.Task[None] | None:
        targets = [c for c in contracts if c.contract_id in self._contracts]
        if not targets:
            return None
        if len(targets) == 1:
            return self._launch_contract_recovery(targets[0], reason="watchdog_degraded_retry")
        for c_state in targets:
            with c_state.interior_lineage_lock:
                if c_state.local_overflowed:
                    c_state.interior_lineage_epoch += 1
                    c_state.recent_interior_omission_first_seen.clear()
                    c_state.recent_interior_omission_confirmed.clear()
                c_state.local_overflowed = False
            c_state.state = "RECOVERING"
            self.bump_forming_rev(c_state.contract_id, c_state.live_mode)
        self._recompute_aggregate_state()
        self._broadcast_status()
        batch_task = asyncio.create_task(
            self._run_degraded_batch_recovery(targets),
            name="live-feed-degraded-batch-recovery",
        )
        self._recovery_task = batch_task
        for c_state in targets:
            c_state.recovery_task = batch_task
        batch_task.add_done_callback(
            lambda task: self._cleanup_stranded_batch_recovery_targets(targets, task)
        )
        return batch_task

    def _cleanup_stranded_batch_recovery_targets(
        self,
        targets: Sequence[ContractFeedRuntime],
        batch_task: asyncio.Task[None] | None,
        *,
        start_idx: int = 0,
    ) -> None:
        if batch_task is None:
            return
        changed = False
        for rem_state in targets[start_idx:]:
            if self._contracts.get(rem_state.contract_id) is not rem_state:
                continue
            if rem_state.recovery_task is not batch_task:
                continue
            if rem_state.state != "RECOVERING":
                continue
            if self._hub.has_pending_subscription(rem_state.contract_id):
                rem_state.state = "DISCONNECTED"
                changed = True
                continue
            rem_state.state = "DEGRADED"
            rem_state.last_error = self._last_error
            rem_state.last_degraded_at_mono = self._mono_clock()
            changed = True
        if changed:
            self._recompute_aggregate_state()
            self._broadcast_status()

    async def _run_degraded_batch_recovery(
        self,
        targets: Sequence[ContractFeedRuntime],
    ) -> None:
        current_task = asyncio.current_task()
        start_idx = 0
        try:
            for idx, c_state in enumerate(targets):
                start_idx = idx
                if self._is_rate_limit_cooldown_active():
                    break
                expected_global_gen, expected_contract_gen = (
                    self._bump_contract_generation_and_cancel_live_tasks(
                        c_state, cancel_recovery=False
                    )
                )
                await self._run_contract_recovery(
                    c_state.contract_id,
                    expected_global_gen=expected_global_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                start_idx = idx + 1
        finally:
            self._cleanup_stranded_batch_recovery_targets(
                targets, current_task, start_idx=start_idx
            )

    async def trigger_contract_recovery(
        self,
        contract_id: str,
        *,
        now_utc: int | None = None,
    ) -> None:
        """Manually trigger scoped RECOVERING reconciliation for a single contract."""
        cid = contract_id.strip().upper()
        c_state = self._contracts.get(cid)
        if c_state is None:
            raise ValueError(f"Unknown contract_id {contract_id!r}")
        task = self._launch_contract_recovery(
            c_state,
            reason="manual_contract_recovery",
            now_utc=now_utc,
            respect_cooldown=False,
        )
        if task is not None:
            await task

    async def _run_contract_recovery(
        self,
        cid: str,
        *,
        expected_global_gen: int,
        expected_contract_gen: int,
        now_utc: int | None = None,
    ) -> None:
        with with_offload_class(PriorityClass.P0):
            await self._run_contract_recovery_impl(
                cid,
                expected_global_gen=expected_global_gen,
                expected_contract_gen=expected_contract_gen,
                now_utc=now_utc,
            )

    async def _run_contract_recovery_impl(
        self,
        cid: str,
        *,
        expected_global_gen: int,
        expected_contract_gen: int,
        now_utc: int | None = None,
    ) -> None:
        started_mono = self._mono_clock()
        eff_now = now_utc if now_utc is not None else self._clock()
        if self._last_connected_utc is None:
            self._last_connected_utc = eff_now
        c_state = self._contracts.get(cid)
        if c_state is None:
            return
        recovery_scanner_gen = self._scanner_generation
        drain_deadline_mono = started_mono + self._persist_drain_timeout_sec
        drain_tasks: set[asyncio.Task[Any]] = set()
        for t in list(c_state.live_tick_tasks):
            if not t.done():
                t.cancel()
                drain_tasks.add(t)
        for t in list(self._corrupt_commit_tasks):
            if not t.done():
                drain_tasks.add(t)
        drain_ok = True
        if drain_tasks:
            rem_drain = max(0.0, drain_deadline_mono - self._mono_clock())
            _done_dt, pending_dt = await asyncio.wait(drain_tasks, timeout=rem_drain)
            if pending_dt:
                drain_ok = False

        gen_pair = (expected_global_gen, expected_contract_gen)
        if drain_ok:
            rem_writer_drain = max(0.0, drain_deadline_mono - self._mono_clock())
            drain_ok = await self._drain_contract_writers_before_takeover(
                c_state, gen_pair, timeout_sec=rem_writer_drain
            )
        if not drain_ok:
            prev_state = self._feed_state
            c_state.state = "DEGRADED"
            c_state.write_owner_mode = "DRAINING_OLD"
            c_state.unresolved_gaps += 1
            c_state.last_error = "persist_drain_timeout"
            c_state.last_degraded_at_mono = self._mono_clock()
            self._last_error = "persist_drain_timeout"
            self._recompute_aggregate_state()
            self._mark_degraded_timestamp(prev_state)
            self._broadcast_status()
            return

        rec_writer_id = f"recovery:{uuid.uuid4().hex}"
        self._register_active_writer(c_state, gen_pair, rec_writer_id)
        try:
            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            c_state.corrupt_commit_pending = False
            c_state.persist_queue.clear()
            c_state.persist_pending_open.clear()
            c_state.in_flight_persist_batch = ()
            c_state.persist_busy = False
            self._clear_stream_hold_state(cid, c_state.live_mode)

            if self._hub.has_pending_subscription(cid):
                c_state.state = "DISCONNECTED"
                c_state.write_owner_mode = "LIVE"
                self._recompute_aggregate_state()
                self._broadcast_status()
                return

            c_state.state = "RECOVERING"
            contract_had_gap = False
            recovered_closed = False
            deferred_grace_flushes: list[AggregatedBarEvent] = []
            c_queue = self._ensure_contract_recovery_queue(c_state)
            contract_pending = c_state.pending_recovery_ticks
            pending_proxy = {cid: contract_pending}

            try:
                await self._reclaim_abandoned_repairs_for_contract(
                    c_state,
                    expected_gen=expected_global_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                if "1m" in self._recovery_timeframes:
                    higher_tfs = [tf for tf in self._recovery_timeframes if tf != "1m"]
                    (
                        had_gap,
                        backfill_start_1m,
                        recon_1m,
                        had_1m_closed,
                        non_blocking_1m_gap_spans,
                    ) = await self._recover_single_timeframe_rest(
                        cid=cid,
                        c_state=c_state,
                        tf="1m",
                        eff_now=eff_now,
                        expected_gen=expected_global_gen,
                        expected_contract_gen=expected_contract_gen,
                        pending_by_contract=pending_proxy,
                        align_for_higher_tfs=higher_tfs,
                        deferred_grace_flushes=deferred_grace_flushes,
                        c_queue=c_queue,
                        contract_pending_list=contract_pending,
                    )
                    if had_gap:
                        contract_had_gap = True
                    if had_1m_closed:
                        recovered_closed = True
                    if higher_tfs:
                        if await self._recover_higher_timeframes_from_1m(
                            cid=cid,
                            c_state=c_state,
                            higher_tfs=higher_tfs,
                            backfill_start_1m=backfill_start_1m,
                            recon_1m=recon_1m,
                            eff_now=eff_now,
                            had_1m_gap=had_gap,
                            expected_gen=expected_global_gen,
                            expected_contract_gen=expected_contract_gen,
                            non_blocking_1m_gap_spans=non_blocking_1m_gap_spans,
                            deferred_grace_flushes=deferred_grace_flushes,
                        ):
                            recovered_closed = True
                else:
                    replayed_ticks: list[SignalRTickEvent] | None = None
                    try:
                        for tf_idx, tf in enumerate(self._recovery_timeframes):
                            had_gap, _, _, had_tf_closed, _ = (
                                await self._recover_single_timeframe_rest(
                                    cid=cid,
                                    c_state=c_state,
                                    tf=tf,
                                    eff_now=eff_now,
                                    expected_gen=expected_global_gen,
                                    expected_contract_gen=expected_contract_gen,
                                    pending_by_contract=pending_proxy,
                                    buffered_ticks_override=replayed_ticks,
                                    consume_pending=False,
                                    deferred_grace_flushes=deferred_grace_flushes,
                                    c_queue=c_queue,
                                    contract_pending_list=contract_pending,
                                )
                            )
                            if tf_idx == 0:
                                replayed_ticks = list(contract_pending)
                            if had_gap:
                                contract_had_gap = True
                            if had_tf_closed:
                                recovered_closed = True
                    except (asyncio.CancelledError, _StaleGenerationAbort):
                        raise
                    except Exception:
                        if replayed_ticks:
                            del contract_pending[: len(replayed_ticks)]
                            for t_evt in replayed_ticks:
                                c_state.replayed_tick_tfs.pop(id(t_evt), None)
                        raise
                    if replayed_ticks:
                        del contract_pending[: len(replayed_ticks)]
                        for t_evt in replayed_ticks:
                            c_state.replayed_tick_tfs.pop(id(t_evt), None)

                if deferred_grace_flushes:
                    self._ensure_generation(
                        expected_global_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    self._enqueue_live_persist_events(
                        deferred_grace_flushes,
                        now_utc=max(eff_now, self._clock()),
                        broadcast=True,
                        expected_gen=expected_global_gen,
                        expected_contract_gen=expected_contract_gen,
                        allow_recovery_owner=True,
                    )
            except (asyncio.CancelledError, _StaleGenerationAbort):
                raise
            except Exception as exc:
                contract_had_gap = True
                c_state.unresolved_gaps += 1
                c_state.last_error = self._redact(str(exc) or type(exc).__name__)
                self._last_error = c_state.last_error
                if self._is_rate_limit_error(exc):
                    self._rate_limit_cooldown_until_mono = (
                        self._mono_clock() + self._rate_limit_cooldown_sec
                    )

            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if (
                not self._is_rate_limit_cooldown_active()
                and cid in self._scanner_contracts
                and self._scanner_enabled
            ):
                try:
                    await self._bootstrap_scanner_15m_history(
                        cid=cid,
                        c_state=c_state,
                        eff_now=eff_now,
                        expected_gen=expected_global_gen,
                        expected_scanner_gen=recovery_scanner_gen,
                    )
                except (asyncio.CancelledError, _StaleGenerationAbort):
                    raise
                except Exception as exc:
                    c_state.scanner_bootstrapped = False
                    if self._is_rate_limit_error(exc):
                        contract_had_gap = True
                        c_state.unresolved_gaps += 1
                        c_state.last_error = self._redact(str(exc) or type(exc).__name__)
                        self._last_error = c_state.last_error
                        self._rate_limit_cooldown_until_mono = (
                            self._mono_clock() + self._rate_limit_cooldown_sec
                        )

            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            derived_res = await self._heal_fenced_15m_aligned_htfs_for_contract(
                c_state,
                eff_now=eff_now,
                expected_gen=expected_global_gen,
                expected_contract_gen=expected_contract_gen,
            )
            if derived_res.has_remaining_barriers:
                contract_had_gap = True
            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            try:
                one_d_res = await self._heal_fenced_1d_via_rest_for_contract(
                    c_state,
                    eff_now=eff_now,
                    expected_gen=expected_global_gen,
                    expected_contract_gen=expected_contract_gen,
                )
                if one_d_res.has_remaining_barriers:
                    contract_had_gap = True
            except (asyncio.CancelledError, _StaleGenerationAbort):
                raise
            except Exception as exc:
                if self._is_rate_limit_error(exc):
                    contract_had_gap = True
                    c_state.unresolved_gaps += 1
                    c_state.last_error = self._redact(str(exc) or type(exc).__name__)
                    self._last_error = c_state.last_error
                    self._rate_limit_cooldown_until_mono = (
                        self._mono_clock() + self._rate_limit_cooldown_sec
                    )
                else:
                    raise
            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if not self._is_rate_limit_cooldown_active():
                if await self._run_bounded_abandoned_repairs_for_contract(
                    c_state,
                    eff_now=eff_now,
                    expected_gen=expected_global_gen,
                    expected_contract_gen=expected_contract_gen,
                ):
                    contract_had_gap = True
            self._ensure_generation(
                expected_global_gen,
                c_state=c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if c_state.local_overflowed or c_state.unhealed_gap_starts:
                contract_had_gap = True

            if (
                recovered_closed
                and not contract_had_gap
                and not c_state.unhealed_gap_starts
                and self._broadcaster is not None
            ):
                self._broadcaster.publish_resync_required(
                    "recovery_complete",
                    contract_id=cid,
                )

            can_release = False
            drain_deadline_mono = self._mono_clock() + _GLOBAL_RECOVERY_DRAIN_BUDGET_SEC
            drain_passes = 0
            drain_budget_exceeded = False
            readiness_failed = False
            while True:
                self._ensure_generation(
                    expected_global_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                )
                self._drain_contract_queue_into_pending(c_state)
                if contract_pending and (
                    drain_passes >= _GLOBAL_RECOVERY_DRAIN_MAX_PASSES
                    or self._mono_clock() >= drain_deadline_mono
                ):
                    drain_budget_exceeded = True
                    break
                if not contract_pending:
                    await self._refresh_dirty_startup_active()
                    self._ensure_generation(
                        expected_global_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    try:
                        can_release = await asyncio.wait_for(
                            self._can_release_contract_to_live(c_state, eff_now=eff_now),
                            timeout=_GLOBAL_RECOVERY_READINESS_TIMEOUT_SEC,
                        )
                    except TimeoutError:
                        readiness_failed = True
                        can_release = False
                        c_state.last_error = c_state.last_error or "contract_readiness_timeout"
                        self._ensure_generation(
                            expected_global_gen,
                            c_state=c_state,
                            expected_contract_gen=expected_contract_gen,
                        )
                        break
                    self._ensure_generation(
                        expected_global_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    self._drain_contract_queue_into_pending(c_state)
                    if contract_pending:
                        if (
                            drain_passes >= _GLOBAL_RECOVERY_DRAIN_MAX_PASSES
                            or self._mono_clock() >= drain_deadline_mono
                        ):
                            drain_budget_exceeded = True
                            break
                        continue
                    break
                remaining_tagged: list[tuple[float, int, SignalRTickEvent]] = []
                for seq, tick_evt in enumerate(contract_pending):
                    raw_ts = tick_evt.timestamp_utc_sec
                    sort_ts = (
                        float(raw_ts)
                        if (
                            not isinstance(raw_ts, bool)
                            and isinstance(raw_ts, (int, float))
                            and math.isfinite(float(raw_ts))
                        )
                        else float("inf")
                    )
                    remaining_tagged.append((sort_ts, seq, tick_evt))
                remaining_tagged.sort(key=lambda item: (item[0], item[1]))
                for _ts, _seq, tick_evt in remaining_tagged:
                    self._ensure_generation(
                        expected_global_gen,
                        c_state=c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    removed_idx = next(
                        (i for i, item in enumerate(contract_pending) if item is tick_evt),
                        None,
                    )
                    if removed_idx is None:
                        continue
                    del contract_pending[removed_idx]
                    skip_tfs = set(c_state.replayed_tick_tfs.pop(id(tick_evt), ()))
                    self._guard_unconfirmed_historical_tick(
                        tick_evt,
                        eff_now=eff_now,
                        skip_timeframes=skip_tfs,
                        contract_degraded={cid: contract_had_gap},
                    )
                    await self._process_live_tick(
                        tick_evt,
                        now_utc=max(eff_now, self._clock()),
                        expected_gen=expected_global_gen,
                        expected_contract_gen=expected_contract_gen,
                        skip_timeframes=skip_tfs,
                    )
                    if self._mono_clock() >= drain_deadline_mono:
                        drain_budget_exceeded = True
                        break
                drain_passes += 1
                if drain_budget_exceeded:
                    break

            if drain_budget_exceeded or readiness_failed:
                await self._refresh_dirty_startup_active()
                self._ensure_generation(
                    expected_global_gen,
                    c_state=c_state,
                    expected_contract_gen=expected_contract_gen,
                )

            c_state.recovery_duration_ms = int((self._mono_clock() - started_mono) * 1000)
            global_ok = (
                not self._storage_unhealthy
                and not self._parquet_mutations_blocked
                and not self._global_corrupt_commit_pending
            )
            can_release_live_owner = (
                global_ok
                and not drain_budget_exceeded
                and not readiness_failed
                and (can_release is True)
                and not c_state.corrupt_commit_pending
                and not c_state.local_overflowed
                and not self._has_prior_writers(c_state, c_state.active_owner_gen)
                and not self._has_journal_entries_for_contract(cid, c_state.live_mode)
                and not contract_pending
                and (c_state.recovery_queue is None or c_state.recovery_queue.empty())
                and not self._pending_by_contract.get(cid)
                and self._recovery_queue.empty()
            )
            if self._hub.has_pending_subscription(cid):
                c_state.state = "DISCONNECTED"
                c_state.write_owner_mode = "LIVE"
            elif (
                contract_had_gap
                or c_state.unhealed_gap_starts
                or not can_release_live_owner
            ):
                c_state.state = "DEGRADED"
                c_state.last_degraded_at_mono = self._mono_clock()
                self._last_degraded_at_mono = c_state.last_degraded_at_mono
                c_state.write_owner_mode = (
                    "LIVE" if can_release_live_owner else "RECOVERY_OWNED"
                )
            else:
                c_state.state = "LIVE"
                c_state.write_owner_mode = "LIVE"
                c_state.unresolved_gaps = 0
                c_state.last_error = None
                c_state.affected_intervals.clear()
                if not contract_had_gap and not self._is_rate_limit_cooldown_active():
                    self._rate_limit_cooldown_until_mono = None
            if (
                not self._global_recovery_active
                and not any(cs.local_overflowed for cs in self._contracts.values())
            ):
                self._recovery_overflowed = False
            self._recompute_aggregate_state()
            self._broadcast_status()
        except _StaleGenerationAbort:
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if (
                self._generation != expected_global_gen
                or c_state.generation != expected_contract_gen
            ):
                return
            c_state.unresolved_gaps += 1
            c_state.last_error = self._redact(str(exc) or type(exc).__name__)
            c_state.state = "DEGRADED"
            c_state.last_degraded_at_mono = self._mono_clock()
            c_state.write_owner_mode = "RECOVERY_OWNED"
            self._last_error = c_state.last_error
            self._recompute_aggregate_state()
            self._broadcast_status()
        finally:
            self._unregister_active_writer(c_state, gen_pair, rec_writer_id)

    async def _run_recovery(self, *, now_utc: int | None = None) -> None:
        with with_offload_class(PriorityClass.P0):
            await self._run_recovery_impl(now_utc=now_utc)

    async def _run_recovery_impl(self, *, now_utc: int | None = None) -> None:
        started_mono = self._mono_clock()
        takeover_deadline_mono = started_mono + self._persist_drain_timeout_sec
        eff_now = now_utc if now_utc is not None else self._clock()
        if self._last_connected_utc is None:
            self._last_connected_utc = eff_now
        self._global_recovery_active = True
        self._global_recovery_exec = True
        recovery_gen = self._generation
        recovery_scanner_gen = self._scanner_generation
        cur_task: asyncio.Task[Any] | None = None
        with contextlib.suppress(RuntimeError):
            cur_task = asyncio.current_task()
        takeover_tasks: dict[asyncio.Task[Any], str | None] = {}
        global_persist_task = self._global_live_persist_worker_task
        if (
            global_persist_task is not None
            and not global_persist_task.done()
            and global_persist_task is not cur_task
        ):
            global_persist_task.cancel()
            takeover_tasks[global_persist_task] = "__GLOBAL_PERSIST__"
        for t in list(self._live_tick_tasks):
            if not t.done() and t is not cur_task and t is not global_persist_task:
                t.cancel()
                takeover_tasks[t] = None
        for cid_k, c_state in self._contracts.items():
            if (
                c_state.recovery_task is not None
                and not c_state.recovery_task.done()
                and c_state.recovery_task is not cur_task
            ):
                c_state.recovery_task.cancel()
                takeover_tasks[c_state.recovery_task] = cid_k
            c_state.recovery_task = None
            for t in list(c_state.live_tick_tasks):
                if not t.done() and t is not cur_task:
                    t.cancel()
                    takeover_tasks[t] = cid_k
            if (
                c_state.persist_worker_task is not None
                and not c_state.persist_worker_task.done()
                and c_state.persist_worker_task is not cur_task
            ):
                c_state.persist_worker_task.cancel()
                takeover_tasks[c_state.persist_worker_task] = cid_k
        for t in list(self._corrupt_commit_tasks):
            if not t.done() and t is not cur_task:
                takeover_tasks[t] = None
        pending_by_contract = self._pending_by_contract
        contract_degraded: dict[str, bool] = {}
        registered_writers: list[tuple[ContractFeedRuntime, tuple[int, int], str]] = []
        drain_timed_out_cids: set[str] = set()

        def _defer_draining_ticks() -> None:
            moved = False
            for cid_key in list(pending_by_contract.keys()):
                t_state = self._contracts.get(cid_key)
                if (
                    t_state is not None
                    and t_state.write_owner_mode != "DRAINING_OLD"
                    and cid_key not in drain_timed_out_cids
                ):
                    continue
                deferred = pending_by_contract.pop(cid_key, [])
                if not deferred:
                    continue
                moved = True
                for tick_evt in deferred:
                    self._transfer_global_tick_to_contract_queue(tick_evt)
            if moved:
                self._recalc_pending_recovery_count()

        def _transfer_pending_and_queued_ticks_fifo() -> None:
            # Step B: Transfer remaining detached ticks from _pending_by_contract first.
            moved_pending = False
            for cid_key in list(pending_by_contract.keys()):
                detached = pending_by_contract.pop(cid_key, [])
                if not detached:
                    continue
                moved_pending = True
                for tick_evt in detached:
                    self._transfer_global_tick_to_contract_queue(tick_evt)
            if moved_pending or pending_by_contract:
                self._recalc_pending_recovery_count()
            # Step C: Flush remaining global _recovery_queue ticks in FIFO order.
            while True:
                try:
                    rem_evt = self._recovery_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                self._transfer_global_tick_to_contract_queue(rem_evt)

        try:
            pre_drain_timed_out_cids: set[str] = set()
            if takeover_tasks:
                rem_wait = max(0.0, takeover_deadline_mono - self._mono_clock())
                _done_t, pending_t = await asyncio.wait(takeover_tasks.keys(), timeout=rem_wait)
                for p_task in pending_t:
                    owner_cid = takeover_tasks.get(p_task)
                    if owner_cid == "__GLOBAL_PERSIST__":
                        for cid_all in self._contracts:
                            pre_drain_timed_out_cids.add(cid_all)
                    elif owner_cid is not None:
                        pre_drain_timed_out_cids.add(owner_cid)
            drain_timed_out_cids.update(pre_drain_timed_out_cids)
            self._live_persist_queue.clear()
            self._live_pending_open.clear()
            self._in_flight_persist_batch = ()
            self._corrupt_commit_pending = False
            for c_state in self._contracts.values():
                c_state.corrupt_commit_pending = False
                c_state.persist_busy = False
                c_state.in_flight_persist_batch = ()
                with c_state.interior_lineage_lock:
                    if c_state.local_overflowed:
                        c_state.interior_lineage_epoch += 1
                    c_state.recent_interior_omission_first_seen.clear()
                    c_state.recent_interior_omission_confirmed.clear()
                    c_state.local_overflowed = False
            self._clear_stream_hold_state()
            self._live_persist_busy = False

            self._ensure_generation(recovery_gen)
            rate_limited = False
            contract_items = list(self._contracts.items())
            for idx, (cid, c_state) in enumerate(contract_items):
                self._ensure_generation(recovery_gen)
                if self._hub.has_pending_subscription(cid):
                    c_state.state = "DISCONNECTED"
                    continue
                gen_pair = (recovery_gen, c_state.generation)
                if cid in pre_drain_timed_out_cids:
                    drain_ok = False
                    c_state.write_owner_mode = "DRAINING_OLD"
                else:
                    rem_drain = max(0.0, takeover_deadline_mono - self._mono_clock())
                    drain_ok = await self._drain_contract_writers_before_takeover(
                        c_state, gen_pair, timeout_sec=rem_drain
                    )
                if not drain_ok:
                    drain_timed_out_cids.add(cid)
                    contract_degraded[cid] = True
                    c_state.state = "DEGRADED"
                    c_state.write_owner_mode = "DRAINING_OLD"
                    c_state.unresolved_gaps += 1
                    c_state.last_error = "persist_drain_timeout"
                    c_state.last_degraded_at_mono = self._mono_clock()
                    self._last_error = "persist_drain_timeout"
                    continue
                rec_writer_id = f"global-recovery:{uuid.uuid4().hex}"
                self._register_active_writer(c_state, gen_pair, rec_writer_id)
                registered_writers.append((c_state, gen_pair, rec_writer_id))

                c_state.state = "RECOVERING"
                contract_had_gap = False
                recovered_closed = False
                deferred_grace_flushes: list[AggregatedBarEvent] = []
                try:
                    await self._reclaim_abandoned_repairs_for_contract(
                        c_state,
                        expected_gen=recovery_gen,
                        expected_contract_gen=c_state.generation,
                    )
                    if "1m" in self._recovery_timeframes:
                        higher_tfs = [tf for tf in self._recovery_timeframes if tf != "1m"]
                        (
                            had_gap,
                            backfill_start_1m,
                            recon_1m,
                            had_1m_closed,
                            non_blocking_1m_gap_spans,
                        ) = await self._recover_single_timeframe_rest(
                            cid=cid,
                            c_state=c_state,
                            tf="1m",
                            eff_now=eff_now,
                            expected_gen=recovery_gen,
                            expected_contract_gen=c_state.generation,
                            pending_by_contract=pending_by_contract,
                            align_for_higher_tfs=higher_tfs,
                            deferred_grace_flushes=deferred_grace_flushes,
                        )
                        if had_gap:
                            contract_had_gap = True
                        if had_1m_closed:
                            recovered_closed = True
                        if higher_tfs:
                            if await self._recover_higher_timeframes_from_1m(
                                cid=cid,
                                c_state=c_state,
                                higher_tfs=higher_tfs,
                                backfill_start_1m=backfill_start_1m,
                                recon_1m=recon_1m,
                                eff_now=eff_now,
                                had_1m_gap=had_gap,
                                expected_gen=recovery_gen,
                                expected_contract_gen=c_state.generation,
                                non_blocking_1m_gap_spans=non_blocking_1m_gap_spans,
                                deferred_grace_flushes=deferred_grace_flushes,
                            ):
                                recovered_closed = True
                    else:
                        replayed_ticks: list[SignalRTickEvent] | None = None
                        try:
                            for tf_idx, tf in enumerate(self._recovery_timeframes):
                                had_gap, _, _, had_tf_closed, _ = (
                                    await self._recover_single_timeframe_rest(
                                        cid=cid,
                                        c_state=c_state,
                                        tf=tf,
                                        eff_now=eff_now,
                                        expected_gen=recovery_gen,
                                        expected_contract_gen=c_state.generation,
                                        pending_by_contract=pending_by_contract,
                                        buffered_ticks_override=replayed_ticks,
                                        consume_pending=False,
                                        deferred_grace_flushes=deferred_grace_flushes,
                                    )
                                )
                                if tf_idx == 0:
                                    replayed_ticks = list(pending_by_contract.get(cid, ()))
                                if had_gap:
                                    contract_had_gap = True
                                if had_tf_closed:
                                    recovered_closed = True
                        except (asyncio.CancelledError, _StaleGenerationAbort):
                            raise
                        except Exception:
                            if replayed_ticks:
                                self._consume_pending_contract_ticks(cid, len(replayed_ticks))
                            raise
                        if replayed_ticks:
                            self._consume_pending_contract_ticks(cid, len(replayed_ticks))
                    if deferred_grace_flushes:
                        self._ensure_generation(recovery_gen)
                        self._enqueue_live_persist_events(
                            deferred_grace_flushes,
                            now_utc=max(eff_now, self._clock()),
                            broadcast=True,
                            expected_gen=recovery_gen,
                        )
                except (asyncio.CancelledError, _StaleGenerationAbort):
                    raise
                except Exception as exc:
                    contract_had_gap = True
                    c_state.unresolved_gaps += 1
                    c_state.last_error = self._redact(str(exc) or type(exc).__name__)
                    self._last_error = c_state.last_error
                    logger.warning(
                        "Recovery failed for %s: %s",
                        cid,
                        c_state.last_error,
                    )
                    if self._is_rate_limit_error(exc):
                        rate_limited = True
                        self._rate_limit_cooldown_until_mono = (
                            self._mono_clock() + self._rate_limit_cooldown_sec
                        )

                self._ensure_generation(recovery_gen)
                if not rate_limited and cid in self._scanner_contracts and self._scanner_enabled:
                    try:
                        await self._bootstrap_scanner_15m_history(
                            cid=cid,
                            c_state=c_state,
                            eff_now=eff_now,
                            expected_gen=recovery_gen,
                            expected_scanner_gen=recovery_scanner_gen,
                        )
                    except (asyncio.CancelledError, _StaleGenerationAbort):
                        raise
                    except Exception as exc:
                        c_state.scanner_bootstrapped = False
                        safe_boot_err = self._redact(str(exc) or type(exc).__name__)
                        logger.warning(
                            "Scanner 15m bootstrap failed for %s: %s",
                            cid,
                            safe_boot_err,
                        )
                        if self._is_rate_limit_error(exc):
                            rate_limited = True
                            contract_had_gap = True
                            c_state.unresolved_gaps += 1
                            c_state.last_error = safe_boot_err
                            self._last_error = safe_boot_err
                            self._rate_limit_cooldown_until_mono = (
                                self._mono_clock() + self._rate_limit_cooldown_sec
                            )

                self._ensure_generation(recovery_gen)
                derived_res = await self._heal_fenced_15m_aligned_htfs_for_contract(
                    c_state,
                    eff_now=eff_now,
                    expected_gen=recovery_gen,
                    expected_contract_gen=c_state.generation,
                )
                if derived_res.has_remaining_barriers:
                    contract_had_gap = True
                self._ensure_generation(recovery_gen)
                try:
                    one_d_res = await self._heal_fenced_1d_via_rest_for_contract(
                        c_state,
                        eff_now=eff_now,
                        expected_gen=recovery_gen,
                        expected_contract_gen=c_state.generation,
                    )
                    if one_d_res.has_remaining_barriers:
                        contract_had_gap = True
                except (asyncio.CancelledError, _StaleGenerationAbort):
                    raise
                except Exception as exc:
                    if self._is_rate_limit_error(exc):
                        rate_limited = True
                        contract_had_gap = True
                        c_state.unresolved_gaps += 1
                        c_state.last_error = self._redact(str(exc) or type(exc).__name__)
                        self._last_error = c_state.last_error
                        self._rate_limit_cooldown_until_mono = (
                            self._mono_clock() + self._rate_limit_cooldown_sec
                        )
                    else:
                        raise
                self._ensure_generation(recovery_gen)
                if not rate_limited and not self._is_rate_limit_cooldown_active():
                    if await self._run_bounded_abandoned_repairs_for_contract(
                        c_state,
                        eff_now=eff_now,
                        expected_gen=recovery_gen,
                        expected_contract_gen=c_state.generation,
                    ):
                        contract_had_gap = True
                self._ensure_generation(recovery_gen)
                if self._recovery_overflowed or c_state.unhealed_gap_starts:
                    contract_had_gap = True

                if (
                    recovered_closed
                    and not contract_had_gap
                    and not c_state.unhealed_gap_starts
                    and self._broadcaster is not None
                ):
                    self._broadcaster.publish_resync_required(
                        "recovery_complete",
                        contract_id=cid,
                    )

                contract_degraded[cid] = contract_had_gap
                if contract_had_gap:
                    c_state.state = "DEGRADED"
                    self._last_degraded_at_mono = self._mono_clock()
                else:
                    c_state.last_error = None
                c_state.recovery_duration_ms = int((self._mono_clock() - started_mono) * 1000)

                if rate_limited:
                    for rem_cid, rem_state in contract_items[idx + 1 :]:
                        if self._hub.has_pending_subscription(rem_cid):
                            rem_state.state = "DISCONNECTED"
                            continue
                        contract_degraded[rem_cid] = True
                        rem_state.state = "DEGRADED"
                        rem_state.last_error = self._last_error
                    break
            else:
                self._rate_limit_cooldown_until_mono = None

            drain_deadline_mono = self._mono_clock() + _GLOBAL_RECOVERY_DRAIN_BUDGET_SEC
            drain_passes = 0
            drain_budget_exceeded = False
            readiness_failed = False
            readiness_timed_out_cids: set[str] = set()
            can_release_map: dict[str, bool] = {}

            while True:
                self._ensure_generation(recovery_gen)
                has_buffered_ticks = (
                    any(pending_by_contract.values()) or not self._recovery_queue.empty()
                )
                if has_buffered_ticks and (
                    drain_passes >= _GLOBAL_RECOVERY_DRAIN_MAX_PASSES
                    or self._mono_clock() >= drain_deadline_mono
                ):
                    drain_budget_exceeded = True
                    break
                _defer_draining_ticks()
                self._drain_into_contract_buckets(
                    pending_by_contract, skip_contract_ids=drain_timed_out_cids
                )
                _defer_draining_ticks()
                remaining_tagged: list[tuple[float, int, str, SignalRTickEvent]] = []
                seq = 0
                for cid_key, tick_list in pending_by_contract.items():
                    for tick_evt in tick_list:
                        raw_ts = tick_evt.timestamp_utc_sec
                        sort_ts = (
                            float(raw_ts)
                            if (
                                not isinstance(raw_ts, bool)
                                and isinstance(raw_ts, (int, float))
                                and math.isfinite(float(raw_ts))
                            )
                            else float("inf")
                        )
                        remaining_tagged.append((sort_ts, seq, cid_key, tick_evt))
                        seq += 1

                if not remaining_tagged:
                    self._recovery_duration_ms = int((self._mono_clock() - started_mono) * 1000)
                    can_release_map.clear()
                    await self._refresh_dirty_startup_active()
                    self._ensure_generation(recovery_gen)

                    for cid, c_state in self._contracts.items():
                        if (
                            cid in drain_timed_out_cids
                            or self._hub.has_pending_subscription(cid)
                        ):
                            continue
                        if cid in readiness_timed_out_cids:
                            can_release_map[cid] = False
                            continue
                        try:
                            can_release_map[cid] = await asyncio.wait_for(
                                self._can_release_contract_to_live(
                                    c_state, eff_now=eff_now
                                ),
                                timeout=_GLOBAL_RECOVERY_READINESS_TIMEOUT_SEC,
                            )
                        except TimeoutError:
                            readiness_timed_out_cids.add(cid)
                            can_release_map[cid] = False
                            contract_degraded[cid] = True
                            c_state.unresolved_gaps += 1
                            c_state.last_error = (
                                c_state.last_error or "contract_readiness_timeout"
                            )
                            self._last_error = (
                                self._last_error or "recovery_readiness_timeout"
                            )
                        self._ensure_generation(recovery_gen)

                    _defer_draining_ticks()
                    self._drain_into_contract_buckets(
                        pending_by_contract, skip_contract_ids=drain_timed_out_cids
                    )
                    _defer_draining_ticks()
                    if any(pending_by_contract.values()):
                        if (
                            drain_passes >= _GLOBAL_RECOVERY_DRAIN_MAX_PASSES
                            or self._mono_clock() >= drain_deadline_mono
                        ):
                            drain_budget_exceeded = True
                            break
                        continue
                    break

                remaining_tagged.sort(key=lambda item: (item[0], item[1]))
                for _ts, _seq, cid_key, tick_evt in remaining_tagged:
                    self._ensure_generation(recovery_gen)
                    t_state = self._contracts.get(cid_key)
                    if t_state is not None and (
                        t_state.write_owner_mode == "DRAINING_OLD"
                        or cid_key in drain_timed_out_cids
                    ):
                        _defer_draining_ticks()
                        continue
                    bucket = pending_by_contract.get(cid_key)
                    if not bucket:
                        continue
                    removed_idx = next(
                        (i for i, item in enumerate(bucket) if item is tick_evt),
                        None,
                    )
                    if removed_idx is None:
                        continue
                    del bucket[removed_idx]
                    if not bucket:
                        pending_by_contract.pop(cid_key, None)
                    skip_tfs = set(self._replayed_tick_tfs.pop(id(tick_evt), ()))
                    self._recalc_pending_recovery_count()
                    self._guard_unconfirmed_historical_tick(
                        tick_evt,
                        eff_now=eff_now,
                        skip_timeframes=skip_tfs,
                        contract_degraded=contract_degraded,
                    )
                    await self._process_live_tick(
                        tick_evt,
                        now_utc=max(eff_now, self._clock()),
                        expected_gen=recovery_gen,
                        expected_contract_gen=(
                            t_state.generation if t_state is not None else None
                        ),
                        skip_timeframes=skip_tfs,
                    )
                    if self._mono_clock() >= drain_deadline_mono:
                        drain_budget_exceeded = True
                        break

                drain_passes += 1
                if drain_budget_exceeded:
                    break

            if drain_budget_exceeded or readiness_failed:
                await self._refresh_dirty_startup_active()
                self._ensure_generation(recovery_gen)

            # Collective zero-await cutover / handoff block (Steps A -> B -> C -> D).
            # Step A: Classify contracts before transferring pending/queued overflow ticks.
            global_ok = (
                not self._recovery_overflowed
                and not self._storage_unhealthy
                and not self._parquet_mutations_blocked
                and not self._global_corrupt_commit_pending
            )
            global_queue_empty = self._recovery_queue.empty()
            for cid, c_state in self._contracts.items():
                if cid in drain_timed_out_cids or c_state.write_owner_mode == "DRAINING_OLD":
                    c_state.state = "DEGRADED"
                    c_state.write_owner_mode = "DRAINING_OLD"
                    continue
                if self._hub.has_pending_subscription(cid):
                    c_state.state = "DISCONNECTED"
                    c_state.write_owner_mode = "LIVE"
                    continue
                can_release_live_owner = (
                    global_ok
                    and not drain_budget_exceeded
                    and not readiness_failed
                    and cid not in readiness_timed_out_cids
                    and (can_release_map.get(cid) is True)
                    and not c_state.corrupt_commit_pending
                    and not c_state.local_overflowed
                    and not self._has_prior_writers(c_state, c_state.active_owner_gen)
                    and not self._has_journal_entries_for_contract(cid, c_state.live_mode)
                    and not pending_by_contract.get(cid)
                    and (c_state.recovery_queue is None or c_state.recovery_queue.empty())
                    and global_queue_empty
                )
                if (
                    not can_release_live_owner
                    or contract_degraded.get(cid, False)
                    or c_state.unhealed_gap_starts
                ):
                    c_state.state = "DEGRADED"
                    c_state.last_degraded_at_mono = self._mono_clock()
                    self._last_degraded_at_mono = c_state.last_degraded_at_mono
                    c_state.write_owner_mode = (
                        "LIVE" if can_release_live_owner else "RECOVERY_OWNED"
                    )
                else:
                    c_state.state = "LIVE"
                    c_state.write_owner_mode = "LIVE"
                    c_state.unresolved_gaps = 0
                    c_state.last_error = None
                    c_state.affected_intervals.clear()
            # Steps B & C: Transfer pending_by_contract then global _recovery_queue FIFO.
            _transfer_pending_and_queued_ticks_fifo()
            # Defensive demotion if Steps B/C overflowed any contract or global recovery.
            for cid, c_state in self._contracts.items():
                if (
                    cid in drain_timed_out_cids
                    or c_state.write_owner_mode == "DRAINING_OLD"
                    or self._hub.has_pending_subscription(cid)
                ):
                    continue
                if c_state.local_overflowed or self._recovery_overflowed:
                    c_state.state = "DEGRADED"
                    c_state.last_degraded_at_mono = self._mono_clock()
                    self._last_degraded_at_mono = c_state.last_degraded_at_mono
                    c_state.write_owner_mode = "RECOVERY_OWNED"
            # Step D: Recalc counters, clear active flag, recompute aggregate & broadcast.
            self._recalc_pending_recovery_count()
            self._global_recovery_active = False
            if self._recovery_overflowed:
                self._feed_state = "DEGRADED"
                self._last_degraded_at_mono = self._mono_clock()
            else:
                self._recompute_aggregate_state()
                if not self._contracts:
                    self._feed_state = "LIVE"
                if self._feed_state == "LIVE":
                    self._global_unresolved_gaps = 0
                    self._last_error = None
            self._broadcast_status()
        except _StaleGenerationAbort:
            if self._generation == recovery_gen:
                _transfer_pending_and_queued_ticks_fifo()
                for cid, c_state in self._contracts.items():
                    if cid in drain_timed_out_cids or c_state.write_owner_mode == "DRAINING_OLD":
                        c_state.state = "DEGRADED"
                        c_state.write_owner_mode = "DRAINING_OLD"
                    elif self._hub.has_pending_subscription(cid):
                        c_state.state = "DISCONNECTED"
                        c_state.write_owner_mode = "LIVE"
                    else:
                        c_state.state = "DEGRADED"
                        c_state.write_owner_mode = "RECOVERY_OWNED"
                self._global_recovery_active = False
                self._recompute_aggregate_state()
                self._broadcast_status()
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._generation != recovery_gen:
                return
            self._global_unresolved_gaps += 1
            self._last_error = self._redact(str(exc) or type(exc).__name__)
            self._recovery_duration_ms = int((self._mono_clock() - started_mono) * 1000)
            _transfer_pending_and_queued_ticks_fifo()
            for cid, c_state in self._contracts.items():
                if cid in drain_timed_out_cids or c_state.write_owner_mode == "DRAINING_OLD":
                    c_state.state = "DEGRADED"
                    c_state.write_owner_mode = "DRAINING_OLD"
                elif self._hub.has_pending_subscription(cid):
                    c_state.state = "DISCONNECTED"
                    c_state.write_owner_mode = "LIVE"
                else:
                    c_state.state = "DEGRADED"
                    c_state.last_degraded_at_mono = self._mono_clock()
                    c_state.write_owner_mode = "RECOVERY_OWNED"
            self._global_recovery_active = False
            self._recompute_aggregate_state()
            self._broadcast_status()
            logger.warning("Recovery coordinator error: %s", self._last_error)
        finally:
            if self._generation == recovery_gen:
                self._global_recovery_exec = False
                if self._feed_state != "RECOVERING":
                    self._global_recovery_active = False
            for r_state, r_gen_pair, r_writer_id in registered_writers:
                self._unregister_active_writer(r_state, r_gen_pair, r_writer_id)
            self._recalc_pending_recovery_count()

    def _on_live_task_done(self, task: asyncio.Task[None]) -> None:
        self._live_tick_tasks.discard(task)
        if task is self._global_live_persist_worker_task:
            self._global_live_persist_worker_task = None
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.warning("Unexpected live task error: %s", self._redact(str(exc)))

    def _on_contract_persist_task_done(self, cid: str, task: asyncio.Task[None]) -> None:
        self._live_tick_tasks.discard(task)
        c_state = self._contracts.get(cid)
        if c_state is not None:
            c_state.live_tick_tasks.discard(task)
            if task is c_state.persist_worker_task:
                c_state.persist_worker_task = None
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.warning(
                    "Unexpected contract persist task error (%s): %s",
                    cid,
                    self._redact(str(exc)),
                )

    def _on_corrupt_commit_task_done(self, task: asyncio.Task[None]) -> None:
        self._corrupt_commit_tasks.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.warning(
                    "Unexpected corrupt-commit task error: %s",
                    self._redact(str(exc)),
                )

    def _can_start_recovery_now(self) -> bool:
        return (
            self._running
            and self._settings.signalr_enabled
            and self._auth.is_connected
            and self._hub.is_connected
            and not self._is_rate_limit_cooldown_active()
            and (self._recovery_task is None or self._recovery_task.done())
        )

    def _collect_unacked_closed_bars(
        self,
        closed_events: Sequence[AggregatedBarEvent],
        *,
        contract_id: str | None = None,
    ) -> list[AggregatedBarEvent]:
        if contract_id is not None:
            c_state = self._contracts.get(contract_id)
            in_flight_source = (
                c_state.in_flight_persist_batch
                if c_state is not None
                else self._global_in_flight_persist_batch
            )
            queue_source: Sequence[_LivePersistItem] = (
                list(c_state.persist_queue)
                if c_state is not None
                else list(self._global_live_persist_queue)
            )
        else:
            in_flight_source = self._in_flight_persist_batch
            queue_source = list(self._live_persist_queue)
        in_flight_unacked = [
            evt
            for evt in in_flight_source
            if evt.bar.is_closed
            and (contract_id is None or evt.contract_id == contract_id)
            and evt.bar.time
            in self._pending_close_ack.get(
                (evt.contract_id, evt.live_mode, evt.timeframe),
                (),
            )
        ]
        queued_unacked = [
            item.bar_evt
            for item in queue_source
            if item.bar_evt.bar.is_closed
            and (contract_id is None or item.bar_evt.contract_id == contract_id)
            and item.bar_evt.bar.time
            in self._pending_close_ack.get(
                (item.bar_evt.contract_id, item.bar_evt.live_mode, item.bar_evt.timeframe),
                (),
            )
        ]
        return (
            in_flight_unacked
            + queued_unacked
            + [evt for evt in closed_events if evt.bar.is_closed]
        )

    def _spawn_corrupt_commit_task(
        self,
        unacked_closed: Sequence[AggregatedBarEvent],
        *,
        err_msg: str,
        name: str,
        trigger_recovery: bool,
    ) -> bool:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return False
        task = asyncio.create_task(
            self._handle_closed_batch_failure_or_overflow(
                unacked_closed,
                err_msg=err_msg,
                expected_gen=None,
                reraise_abort=False,
                trigger_recovery=trigger_recovery,
                already_fenced=True,
            ),
            name=name,
        )
        self._corrupt_commit_tasks.add(task)
        task.add_done_callback(self._on_corrupt_commit_task_done)
        return True

    def _handle_discarded_incomplete_bars(
        self,
        *,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> bool:
        discarded = self._aggregator.pop_discarded_incomplete_bars(
            contract_id=contract_id,
            live_mode=live_mode,
        )
        if not discarded:
            return False
        prev_feed_state = self._feed_state
        for cid, _lmode, tf, bar_time in discarded:
            self._held_successor_open.pop((cid, _lmode, tf), None)
            ack_set = self._pending_close_ack.get((cid, _lmode, tf))
            if ack_set is not None:
                ack_set.discard(bar_time)
                if not ack_set:
                    self._pending_close_ack.pop((cid, _lmode, tf), None)
            c_state = self._contracts.get(cid)
            if c_state is not None:
                c_state.unresolved_gaps += 1
                self._record_gap_bucket(c_state, tf, bar_time)
                c_state.last_error = f"Unconfirmed interrupted {tf} bar at {bar_time}"
                c_state.state = "DEGRADED"
        self._recompute_aggregate_state()
        self._mark_degraded_timestamp(prev_feed_state)
        self._broadcast_status()
        return True

    def _handle_stale_local_buckets(
        self,
        contract_id: str,
        stale_buckets: Sequence[tuple[str, int]],
        *,
        trigger_reconcile: bool,
    ) -> None:
        c_state = self._contracts.get(contract_id)
        if c_state is None:
            return
        prev_feed_state = self._feed_state
        stale_tfs_and_ts: list[tuple[str, int]] = []
        for gap_tf, gap_ts in stale_buckets:
            if gap_tf in self._recovery_timeframes:
                self._record_gap_bucket(c_state, gap_tf, gap_ts)
                stale_tfs_and_ts.append((gap_tf, gap_ts))
        c_state.unresolved_gaps += 1
        c_state.last_error = "Late trade arrived after local bar close; reconciliation required"
        self._last_error = c_state.last_error
        if trigger_reconcile and self._can_start_recovery_now():
            if (
                self._settings.per_contract_recovery_enabled
                and not self._global_recovery_active
                and "_start_recovery_task" not in self.__dict__
                and self._can_start_contract_recovery_now(c_state)
            ):
                self._launch_contract_recovery(c_state, reason="stale_local_bucket")
            else:
                self._bump_generation_and_cancel_live_tasks()
                self._transition_all_contracts("RECOVERING")
                self._start_recovery_task()
        else:
            if c_state.state != "RECOVERING":
                c_state.state = "DEGRADED"
            c_state.last_degraded_at_mono = self._mono_clock()
            self._recompute_aggregate_state()
            self._mark_degraded_timestamp(prev_feed_state)
            self._broadcast_status()

        queued_gen = self._generation
        queued_heal_seq = c_state.coverage_heal_seq
        for gap_tf, gap_ts in stale_tfs_and_ts:
            raw_summary = self._redact(
                f"{{'contract_id': {c_state.contract_id!r}, 'tf': {gap_tf!r}, "
                f"'bar_time': {gap_ts}}}"
            )
            item = (
                StorageDatasetKey("topstepx", c_state.live_mode, c_state.contract_id, gap_tf),
                gap_ts,
                gap_ts,
                "stale_local_bucket",
                c_state.last_error,
                raw_summary,
                queued_gen,
                queued_heal_seq,
            )
            try:
                self._quarantine_queue.put_nowait(item)
            except asyncio.QueueFull:
                self._queue_overflow_count += 1
                c_state.unresolved_gaps += 1
            self._ensure_quarantine_worker()

    def _guard_unconfirmed_historical_tick(
        self,
        event: SignalRTickEvent,
        *,
        eff_now: int,
        skip_timeframes: Collection[str] = (),
        contract_degraded: dict[str, bool] | None = None,
        require_empty_open: bool = False,
    ) -> None:
        """Mark unconfirmed historical buckets incomplete so buffered ticks cannot close them."""
        raw_ts = event.timestamp_utc_sec
        if isinstance(raw_ts, bool) or not isinstance(raw_ts, (int, float)):
            return
        try:
            ts_float = float(raw_ts)
        except (ValueError, TypeError, OverflowError):
            return
        if not math.isfinite(ts_float):
            return
        ts_sec = math.floor(ts_float)
        if ts_sec < DEFAULT_MIN_BAR_TIMESTAMP or ts_sec > eff_now + DEFAULT_MAX_FUTURE_SKEW_SEC:
            return

        cid = event.contract_id.strip().upper()
        if not cid:
            return
        live_mode = bool(event.live_mode)
        c_state = self._contracts.get(cid)
        m1_in_agg = "1m" in self._aggregator.timeframes
        m1_rest_closed = (
            self._aggregator.get_rest_authoritative_closed_time(cid, live_mode, "1m")
            if m1_in_agg
            else None
        )
        m1_tick_bucket = bucket_open_utc(ts_sec, "1m")
        m1_now_bucket = bucket_open_utc(eff_now, "1m")
        m1_unconfirmed_hist = (
            m1_in_agg
            and m1_tick_bucket < m1_now_bucket
            and (m1_rest_closed is None or m1_tick_bucket > m1_rest_closed)
        )

        for tf in self._aggregator.timeframes:
            if tf in skip_timeframes:
                continue
            tick_bucket = bucket_open_utc(ts_sec, tf)
            if require_empty_open and self._aggregator.get_open_bar(cid, live_mode, tf) is not None:
                continue
            now_bucket = bucket_open_utc(eff_now, tf)
            rest_closed = self._aggregator.get_rest_authoritative_closed_time(cid, live_mode, tf)
            is_unconfirmed_hist = tick_bucket < now_bucket and (
                rest_closed is None or tick_bucket > rest_closed
            )
            if is_unconfirmed_hist or (tf != "1m" and m1_unconfirmed_hist):
                self._aggregator.mark_open_bucket_incomplete(
                    cid,
                    live_mode,
                    ts_sec,
                    timeframes=(tf,),
                )
                if is_unconfirmed_hist and c_state is not None:
                    self._record_gap_bucket(c_state, tf, tick_bucket)
                    if c_state.unresolved_gaps == 0:
                        c_state.unresolved_gaps += 1
                    if contract_degraded is not None:
                        contract_degraded[cid] = True

    def _should_suppress_quote_rollover(
        self,
        event: SignalRTickEvent,
        c_state: ContractFeedRuntime,
        eff_now: int,
    ) -> bool:
        """Suppress skewed GatewayQuote ticks in [open_1m+60, open_1m+65) when trades are active."""
        if event.source_target != "GatewayQuote":
            return False
        if "1m" not in self._aggregator.timeframes or c_state.last_trade_utc is None:
            return False
        if abs(eff_now - c_state.last_trade_utc) > _ACTIVE_TRADE_WINDOW_SEC:
            return False
        open_1m = self._aggregator.get_open_bar(c_state.contract_id, c_state.live_mode, "1m")
        if open_1m is None:
            return False
        raw_ts = event.timestamp_utc_sec
        if isinstance(raw_ts, bool) or not isinstance(raw_ts, (int, float)):
            return False
        try:
            ts_float = float(raw_ts)
        except (ValueError, TypeError, OverflowError):
            return False
        if not math.isfinite(ts_float):
            return False
        ts_floor = math.floor(ts_float)
        return (
            bucket_open_utc(ts_floor, "1m") > open_1m.time
            and ts_floor < open_1m.time + 60 + _QUOTE_ROLLOVER_GRACE_SEC
        )

    def _ingest_live_tick_sync(
        self,
        event: SignalRTickEvent,
        *,
        now_utc: int | None = None,
    ) -> list[AggregatedBarEvent]:
        if (
            self._stopping
            or self._global_corrupt_commit_pending
            or self._parquet_mutations_blocked
        ):
            return []
        c_state = self._validate_tracked_tick_identity(event)
        if c_state is None:
            return []
        if c_state.corrupt_commit_pending or c_state.write_owner_mode != "LIVE":
            return []
        root_sym = c_state.root_symbol or infer_root_symbol(c_state.contract_id)
        tick = NormalizedTick(
            contract_id=c_state.contract_id,
            live_mode=c_state.live_mode,
            timestamp_utc_sec=event.timestamp_utc_sec,
            price=event.price,
            volume=event.volume,
        )
        eff_now = now_utc if now_utc is not None else self._clock()
        if self._should_suppress_quote_rollover(event, c_state, eff_now):
            return []
        if c_state is not None and c_state.state == "DEGRADED":
            self._guard_unconfirmed_historical_tick(
                event,
                eff_now=eff_now,
                require_empty_open=True,
            )
        gen = self._generation
        c_gen = c_state.generation
        with self._forming_lock:
            open_before = self._snapshot_contract_open_bars(
                c_state.contract_id, c_state.live_mode
            )
            discarded_before = len(self._aggregator._discarded_incomplete_bars)
            res = self._aggregator.process_tick(tick, now_utc=eff_now, root_symbol=root_sym)
            open_after = self._snapshot_contract_open_bars(
                c_state.contract_id, c_state.live_mode
            )
            if res.accepted and (
                res.events
                or open_after != open_before
                or len(self._aggregator._discarded_incomplete_bars) != discarded_before
            ):
                k_rev = (c_state.contract_id.strip().upper(), bool(c_state.live_mode))
                self._forming_revs[k_rev] = self._forming_revs.get(k_rev, 0) + 1
        self._handle_discarded_incomplete_bars(
            contract_id=event.contract_id,
            live_mode=event.live_mode,
        )
        if not res.accepted:
            self._handle_rejected_live_tick(
                event,
                reason=res.reason or "Rejected live tick",
            )
            return []
        if event.source_target == "GatewayTrade":
            c_state.last_trade_utc = eff_now
        closed_events = [evt for evt in res.events if evt.bar.is_closed]
        open_events = [evt for evt in res.events if not evt.bar.is_closed]
        if res.stale_local_buckets and event.source_target != "GatewayQuote":
            unacked_pending = self._collect_unacked_closed_bars(
                closed_events, contract_id=c_state.contract_id
            )
            if unacked_pending and self._can_start_recovery_now():
                self._handle_stale_local_buckets(
                    event.contract_id,
                    res.stale_local_buckets,
                    trigger_reconcile=False,
                )
                if (
                    self._settings.per_contract_recovery_enabled
                    and not self._global_recovery_active
                    and "_start_recovery_task" not in self.__dict__
                ):
                    c_state.corrupt_commit_pending = True
                    self._bump_contract_generation_and_cancel_live_tasks(c_state)
                    if not self._spawn_corrupt_commit_task(
                        unacked_pending,
                        err_msg="Stale local bucket reconcile interrupted live close commit",
                        name="live_stale_reconcile_corrupt",
                        trigger_recovery=True,
                    ):
                        c_state.corrupt_commit_pending = False
                else:
                    self._corrupt_commit_pending = True
                    self._bump_generation_and_cancel_live_tasks()
                    if not self._spawn_corrupt_commit_task(
                        unacked_pending,
                        err_msg="Stale local bucket reconcile interrupted live close commit",
                        name="live_stale_reconcile_corrupt",
                        trigger_recovery=True,
                    ):
                        self._corrupt_commit_pending = False
                return list(res.events)
            self._handle_stale_local_buckets(
                event.contract_id,
                res.stale_local_buckets,
                trigger_reconcile=True,
            )
        if not res.events:
            return []
        if closed_events:
            overflowed = self._enqueue_live_persist_events(
                closed_events,
                now_utc=eff_now,
                broadcast=True,
                expected_gen=gen,
                expected_contract_gen=c_gen,
            )
            if not overflowed:
                for open_evt in open_events:
                    skey = (open_evt.contract_id, open_evt.live_mode, open_evt.timeframe)
                    if self._is_stream_held(skey):
                        self._hold_successor_open(open_evt)
                    else:
                        self._enqueue_live_persist_events(
                            (open_evt,),
                            now_utc=eff_now,
                            broadcast=True,
                            expected_gen=gen,
                            expected_contract_gen=c_gen,
                        )
        else:
            use_per_contract = (
                self._settings.per_contract_recovery_enabled and not self._global_recovery_active
            )
            queue_idle = (
                (not c_state.persist_queue and not c_state.persist_busy)
                if use_per_contract
                else (not self._live_persist_queue and not self._live_persist_busy)
            )
            for open_evt in open_events:
                skey = (open_evt.contract_id, open_evt.live_mode, open_evt.timeframe)
                if self._is_stream_held(skey):
                    self._hold_successor_open(open_evt)
                elif queue_idle:
                    if self._broadcaster is not None:
                        self._broadcaster.publish_bar(open_evt)
                    if self._on_bar_signal is not None:
                        self._enqueue_live_persist_events(
                            (open_evt,),
                            now_utc=eff_now,
                            broadcast=False,
                            expected_gen=gen,
                            expected_contract_gen=c_gen,
                        )
                else:
                    self._enqueue_live_persist_events(
                        (open_evt,),
                        now_utc=eff_now,
                        broadcast=True,
                        expected_gen=gen,
                        expected_contract_gen=c_gen,
                    )
        return list(res.events)

    async def _flush_live_persist_worker(self) -> None:
        while True:
            pending_contract_workers: list[asyncio.Task[None]] = []
            for cid, c_state in list(self._contracts.items()):
                if c_state.persist_queue and (
                    c_state.persist_worker_task is None
                    or c_state.persist_worker_task.done()
                ):
                    self._ensure_contract_persist_worker(cid)
                if (
                    c_state.persist_worker_task is not None
                    and not c_state.persist_worker_task.done()
                ):
                    pending_contract_workers.append(c_state.persist_worker_task)
            if self._global_live_persist_queue and (
                self._global_live_persist_worker_task is None
                or self._global_live_persist_worker_task.done()
            ):
                self._ensure_live_persist_worker()
            pending_global_worker = (
                self._global_live_persist_worker_task
                if (
                    self._global_live_persist_worker_task is not None
                    and not self._global_live_persist_worker_task.done()
                )
                else None
            )
            pending_contract_tasks = [
                t
                for c_state in self._contracts.values()
                for t in c_state.live_tick_tasks
                if not t.done()
            ]
            pending_live_tasks = [t for t in self._live_tick_tasks if not t.done()]
            pending_corrupt_tasks = [t for t in self._corrupt_commit_tasks if not t.done()]
            any_busy = (
                bool(self._global_live_persist_queue)
                or self._global_live_persist_busy
                or any(
                    bool(c.persist_queue) or c.persist_busy
                    for c in self._contracts.values()
                )
            )
            if pending_contract_workers or pending_global_worker is not None:
                tasks_to_wait: list[asyncio.Task[None]] = list(pending_contract_workers)
                if pending_global_worker is not None:
                    tasks_to_wait.append(pending_global_worker)
                await asyncio.gather(*tasks_to_wait, return_exceptions=True)
            elif pending_contract_tasks:
                await asyncio.gather(*pending_contract_tasks, return_exceptions=True)
            elif pending_live_tasks:
                await asyncio.gather(*pending_live_tasks, return_exceptions=True)
            elif pending_corrupt_tasks:
                await asyncio.gather(*pending_corrupt_tasks, return_exceptions=True)
            elif any_busy:
                await asyncio.sleep(0)
            else:
                break

    async def flush_pending_tasks(self) -> None:
        """Await any in-flight recovery, closed-bar persistence, or quarantine tasks."""
        if self._recovery_task is not None and not self._recovery_task.done():
            await self._recovery_task
        for c_state in list(self._contracts.values()):
            if c_state.recovery_task is not None and not c_state.recovery_task.done():
                await c_state.recovery_task
        await self._flush_live_persist_worker()
        if self._recovery_task is not None and not self._recovery_task.done():
            await self._recovery_task
        for c_state in list(self._contracts.values()):
            if c_state.recovery_task is not None and not c_state.recovery_task.done():
                await c_state.recovery_task
        if not self._quarantine_queue.empty():
            self._ensure_quarantine_worker()
        if (
            self._quarantine_worker_task is not None
            and not self._quarantine_worker_task.done()
        ):
            await self._quarantine_queue.join()

    async def _process_live_tick(
        self,
        event: SignalRTickEvent,
        *,
        now_utc: int | None = None,
        expected_gen: int | None = None,
        expected_contract_gen: int | None = None,
        skip_timeframes: Collection[str] = (),
    ) -> None:
        c_state = self._validate_tracked_tick_identity(event)
        self._ensure_generation(
            expected_gen,
            c_state=c_state,
            expected_contract_gen=expected_contract_gen,
        )
        if c_state is None:
            return
        root_sym = c_state.root_symbol or infer_root_symbol(c_state.contract_id)
        tick = NormalizedTick(
            contract_id=c_state.contract_id,
            live_mode=c_state.live_mode,
            timestamp_utc_sec=event.timestamp_utc_sec,
            price=event.price,
            volume=event.volume,
        )
        eff_now = now_utc if now_utc is not None else self._clock()
        if self._should_suppress_quote_rollover(event, c_state, eff_now):
            return
        with self._forming_lock:
            open_before = self._snapshot_contract_open_bars(
                c_state.contract_id, c_state.live_mode
            )
            discarded_before = len(self._aggregator._discarded_incomplete_bars)
            res = self._aggregator.process_tick(
                tick,
                now_utc=eff_now,
                root_symbol=root_sym,
                skip_timeframes=skip_timeframes,
            )
            open_after = self._snapshot_contract_open_bars(
                c_state.contract_id, c_state.live_mode
            )
            if res.accepted and (
                res.events
                or open_after != open_before
                or len(self._aggregator._discarded_incomplete_bars) != discarded_before
            ):
                k_rev = (c_state.contract_id.strip().upper(), bool(c_state.live_mode))
                self._forming_revs[k_rev] = self._forming_revs.get(k_rev, 0) + 1
        self._handle_discarded_incomplete_bars(
            contract_id=event.contract_id,
            live_mode=event.live_mode,
        )
        if not res.accepted:
            self._handle_rejected_live_tick(
                event,
                reason=res.reason or "Rejected live tick",
            )
            return
        if event.source_target == "GatewayTrade":
            c_state.last_trade_utc = eff_now
        if res.stale_local_buckets and event.source_target != "GatewayQuote":
            self._handle_stale_local_buckets(
                event.contract_id,
                res.stale_local_buckets,
                trigger_reconcile=False,
            )
        await self._safe_persist_and_signal_events(
            res.events,
            now_utc=eff_now,
            broadcast=True,
            expected_gen=expected_gen,
            expected_contract_gen=expected_contract_gen,
            c_state=c_state,
            reraise_abort=True,
        )

    async def _handle_closed_batch_failure_or_overflow(
        self,
        unacked_closed: Sequence[AggregatedBarEvent],
        *,
        err_msg: str,
        expected_gen: int | None,
        reraise_abort: bool = False,
        trigger_recovery: bool = True,
        already_fenced: bool = False,
    ) -> None:
        if not already_fenced and expected_gen is not None and self._generation != expected_gen:
            return
        if self._stopping and not already_fenced:
            return
        prev_feed_state = self._feed_state
        self._last_error = err_msg

        seen: set[tuple[str, bool, str, int]] = set()
        unique_closed: list[AggregatedBarEvent] = []
        affected_cids: set[str] = set()
        for bar_evt in unacked_closed:
            if not bar_evt.bar.is_closed:
                continue
            dedup_key = (
                bar_evt.contract_id,
                bar_evt.live_mode,
                bar_evt.timeframe,
                bar_evt.bar.time,
            )
            if dedup_key not in seen:
                seen.add(dedup_key)
                unique_closed.append(bar_evt)
                affected_cids.add(bar_evt.contract_id)
            skey = (bar_evt.contract_id, bar_evt.live_mode, bar_evt.timeframe)
            self._held_successor_open.pop(skey, None)
            self._pending_close_ack.pop(skey, None)

        for cid in affected_cids:
            for skey in list(self._held_successor_open):
                if skey[0] == cid:
                    self._held_successor_open.pop(skey, None)
            for skey in list(self._pending_close_ack):
                if skey[0] == cid:
                    self._pending_close_ack.pop(skey, None)

        marked_any = False
        for bar_evt in unique_closed:
            c_state = self._contracts.get(bar_evt.contract_id)
            if c_state is not None:
                marked_any = True
                c_state.unresolved_gaps += 1
                c_state.last_error = err_msg
                c_state.state = "DEGRADED"
                c_state.last_degraded_at_mono = self._mono_clock()
                self._record_gap_bucket(c_state, bar_evt.timeframe, bar_evt.bar.time)
        if not marked_any and unique_closed:
            self._global_unresolved_gaps += 1

        async def _commit_all_corrupted() -> None:
            for bar_evt in unique_closed:
                key = StorageDatasetKey(
                    "topstepx",
                    bar_evt.live_mode,
                    bar_evt.contract_id,
                    bar_evt.timeframe,
                )
                _, bar_end = bucket_bounds(
                    bar_evt.bar.time,
                    bar_evt.timeframe,
                    root_symbol=bar_evt.root_symbol,
                )
                try:
                    await self._record_coverage_locked(
                        key,
                        bar_evt.bar.time,
                        bar_end,
                        status="CORRUPTED",
                        expected_gen=None,
                        quarantined_count=1,
                    )
                except Exception as sql_exc:
                    self._non_overflow_storage_unhealthy = True
                    self._storage_unhealthy = True
                    sql_err = self._redact(str(sql_exc) or type(sql_exc).__name__)
                    self._last_error = sql_err
                    c_state = self._contracts.get(bar_evt.contract_id)
                    if c_state is not None:
                        c_state.last_error = sql_err
                    logger.error(
                        "Durable SQLite CORRUPTED fallback failed; storage_unhealthy=True: %s",
                        sql_err,
                    )

        use_scoped = (
            self._settings.per_contract_recovery_enabled
            and not self._global_recovery_active
            and len(affected_cids) == 1
            and "_start_recovery_task" not in self.__dict__
            and next(iter(affected_cids)) in self._contracts
        )
        scoped_c_state = (
            self._contracts[next(iter(affected_cids))] if use_scoped else None
        )
        if scoped_c_state is not None:
            scoped_c_state.corrupt_commit_pending = True
        else:
            self._corrupt_commit_pending = True
        cancelled_exc: asyncio.CancelledError | None = None
        try:
            corrupt_task = asyncio.ensure_future(_commit_all_corrupted())
            while not corrupt_task.done():
                try:
                    await asyncio.shield(corrupt_task)
                except asyncio.CancelledError as exc:
                    if cancelled_exc is None:
                        cancelled_exc = exc
        finally:
            if scoped_c_state is not None:
                scoped_c_state.corrupt_commit_pending = False
            else:
                self._corrupt_commit_pending = False

        self._recompute_aggregate_state()
        self._mark_degraded_timestamp(prev_feed_state)
        self._broadcast_status()
        if cancelled_exc is not None:
            raise cancelled_exc
        if trigger_recovery and not reraise_abort and not self._stopping:
            if scoped_c_state is not None:
                if self._can_start_contract_recovery_now(scoped_c_state):
                    self._launch_contract_recovery(
                        scoped_c_state, reason="closed_batch_failure"
                    )
                elif not already_fenced:
                    self._bump_contract_generation_and_cancel_live_tasks(scoped_c_state)
            elif self._can_start_recovery_now():
                if not already_fenced:
                    self._bump_generation_and_cancel_live_tasks()
                self._transition_all_contracts("RECOVERING")
                self._start_recovery_task()
            elif not already_fenced:
                self._bump_generation_and_cancel_live_tasks()

    def _enqueue_live_persist_events(
        self,
        events: Sequence[AggregatedBarEvent],
        *,
        now_utc: int,
        broadcast: bool,
        expected_gen: int,
        expected_contract_gen: int | None = None,
        allow_recovery_owner: bool = False,
    ) -> bool:
        if not events:
            return False
        if self._settings.per_contract_recovery_enabled and not self._global_recovery_active:
            by_contract: dict[str, list[AggregatedBarEvent]] = {}
            for evt in events:
                by_contract.setdefault(evt.contract_id, []).append(evt)
            any_overflowed = False
            for cid, c_events in by_contract.items():
                c_state = self._contracts.get(cid)
                if c_state is None:
                    if self._enqueue_global_live_persist_events(
                        c_events,
                        now_utc=now_utc,
                        broadcast=broadcast,
                        expected_gen=expected_gen,
                    ):
                        any_overflowed = True
                    continue
                if not allow_recovery_owner and c_state.write_owner_mode != "LIVE":
                    continue
                if self._enqueue_contract_persist_events(
                    c_state,
                    c_events,
                    now_utc=now_utc,
                    broadcast=broadcast,
                    expected_gen=expected_gen,
                    expected_contract_gen=(
                        c_state.generation
                        if expected_contract_gen is None
                        else expected_contract_gen
                    ),
                ):
                    any_overflowed = True
            return any_overflowed
        return self._enqueue_global_live_persist_events(
            events,
            now_utc=now_utc,
            broadcast=broadcast,
            expected_gen=expected_gen,
        )

    def _enqueue_contract_persist_events(
        self,
        c_state: ContractFeedRuntime,
        events: Sequence[AggregatedBarEvent],
        *,
        now_utc: int,
        broadcast: bool,
        expected_gen: int,
        expected_contract_gen: int,
    ) -> bool:
        maxsize = max(1, self._settings.signalr_recovery_queue_maxsize)
        closed_events = [evt for evt in events if evt.bar.is_closed]
        open_events = [evt for evt in events if not evt.bar.is_closed]
        if closed_events and len(c_state.persist_queue) + len(closed_events) > maxsize:
            unacked_closed = self._collect_unacked_closed_bars(
                closed_events, contract_id=c_state.contract_id
            )
            prev_feed_state = self._feed_state
            self._queue_overflow_count += 1
            c_state.corrupt_commit_pending = True
            self._bump_contract_generation_and_cancel_live_tasks(c_state)
            c_state.unresolved_gaps += len(unacked_closed) or 1
            c_state.state = "DEGRADED"
            c_state.last_degraded_at_mono = self._mono_clock()
            for bar_evt in unacked_closed:
                self._record_gap_bucket(c_state, bar_evt.timeframe, bar_evt.bar.time)
                self._mark_overflow_bucket_gap(
                    c_state,
                    contract_id=bar_evt.contract_id,
                    live_mode=bar_evt.live_mode,
                    ts_hint=bar_evt.bar.time,
                    eff_now=now_utc,
                )
            self._clear_stream_hold_state(c_state.contract_id, c_state.live_mode)
            self._recompute_aggregate_state()
            self._mark_degraded_timestamp(prev_feed_state)
            self._broadcast_status()
            if not self._spawn_corrupt_commit_task(
                unacked_closed,
                err_msg="Contract persist queue overflowed on closed bar batch",
                name=f"live_persist_overflow_corrupt_{c_state.contract_id}",
                trigger_recovery=True,
            ):
                c_state.corrupt_commit_pending = False
                return True
            return True

        ordered_events = closed_events + open_events
        for bar_evt in ordered_events:
            skey = (bar_evt.contract_id, bar_evt.live_mode, bar_evt.timeframe)
            if not bar_evt.bar.is_closed:
                if self._is_stream_held(skey):
                    if broadcast:
                        self._hold_successor_open(bar_evt)
                    continue
                existing_open = c_state.persist_pending_open.get(skey)
                if existing_open is not None:
                    existing_open.gen = expected_gen
                    existing_open.contract_gen = expected_contract_gen
                    existing_open.now_utc = now_utc
                    existing_open.broadcast = existing_open.broadcast or broadcast
                    existing_open.bar_evt = bar_evt
                    continue
            if len(c_state.persist_queue) >= maxsize:
                prev_feed_state = self._feed_state
                self._queue_overflow_count += 1
                c_state.unresolved_gaps += 1
                c_state.state = "DEGRADED"
                c_state.last_degraded_at_mono = self._mono_clock()
                self._mark_overflow_bucket_gap(
                    c_state,
                    contract_id=bar_evt.contract_id,
                    live_mode=bar_evt.live_mode,
                    ts_hint=bar_evt.bar.time,
                    eff_now=now_utc,
                )
                self._recompute_aggregate_state()
                self._mark_degraded_timestamp(prev_feed_state)
                self._broadcast_status()
                if self._broadcaster is not None:
                    self._broadcaster.publish_resync_required(
                        "live_queue_overflow",
                        contract_id=bar_evt.contract_id,
                    )
                continue
            item = _LivePersistItem(
                gen=expected_gen,
                contract_gen=expected_contract_gen,
                now_utc=now_utc,
                broadcast=broadcast,
                bar_evt=bar_evt,
            )
            c_state.persist_queue.append(item)
            if bar_evt.bar.is_closed:
                self._pending_close_ack.setdefault(skey, set()).add(bar_evt.bar.time)
                c_state.persist_pending_open.pop(skey, None)
                self._live_pending_open.pop(skey, None)
            else:
                c_state.persist_pending_open[skey] = item
                self._live_pending_open[skey] = item
        self._ensure_contract_persist_worker(c_state.contract_id)
        return False

    def _enqueue_global_live_persist_events(
        self,
        events: Sequence[AggregatedBarEvent],
        *,
        now_utc: int,
        broadcast: bool,
        expected_gen: int,
    ) -> bool:
        maxsize = max(1, self._settings.signalr_recovery_queue_maxsize)
        # Keep closed bars contiguous ahead of provisional open bars so shared close-time batches
        # persist together (F-02: e.g. 405m before 135m evaluation).
        closed_events = [evt for evt in events if evt.bar.is_closed]
        open_events = [evt for evt in events if not evt.bar.is_closed]
        if closed_events and len(self._global_live_persist_queue) + len(closed_events) > maxsize:
            unacked_closed = self._collect_unacked_closed_bars(closed_events)
            prev_feed_state = self._feed_state
            self._queue_overflow_count += 1
            self._corrupt_commit_pending = True
            self._bump_generation_and_cancel_live_tasks()
            affected_cids: set[str] = set()
            for bar_evt in unacked_closed:
                affected_cids.add(bar_evt.contract_id)
                c_state = self._contracts.get(bar_evt.contract_id)
                if c_state is not None:
                    c_state.unresolved_gaps += 1
                    c_state.state = "DEGRADED"
                    self._record_gap_bucket(c_state, bar_evt.timeframe, bar_evt.bar.time)
                else:
                    self._global_unresolved_gaps += 1
                self._mark_overflow_bucket_gap(
                    c_state,
                    contract_id=bar_evt.contract_id,
                    live_mode=bar_evt.live_mode,
                    ts_hint=bar_evt.bar.time,
                    eff_now=now_utc,
                )
            for cid in affected_cids:
                self._clear_stream_hold_state(cid)
            self._recompute_aggregate_state()
            self._mark_degraded_timestamp(prev_feed_state)
            self._broadcast_status()
            if not self._spawn_corrupt_commit_task(
                unacked_closed,
                err_msg="Live persist queue overflowed on closed bar batch",
                name="live_persist_overflow_corrupt",
                trigger_recovery=True,
            ):
                self._corrupt_commit_pending = False
                return True
            return True

        ordered_events = closed_events + open_events
        for bar_evt in ordered_events:
            skey = (bar_evt.contract_id, bar_evt.live_mode, bar_evt.timeframe)
            if not bar_evt.bar.is_closed:
                if self._is_stream_held(skey):
                    if broadcast:
                        self._hold_successor_open(bar_evt)
                    continue
                existing_open = self._live_pending_open.get(skey)
                if existing_open is not None:
                    existing_open.gen = expected_gen
                    existing_open.now_utc = now_utc
                    existing_open.broadcast = existing_open.broadcast or broadcast
                    existing_open.bar_evt = bar_evt
                    continue
            if len(self._global_live_persist_queue) >= maxsize:
                prev_feed_state = self._feed_state
                self._queue_overflow_count += 1
                c_state = self._contracts.get(bar_evt.contract_id)
                if c_state is not None:
                    c_state.unresolved_gaps += 1
                    c_state.state = "DEGRADED"
                else:
                    self._global_unresolved_gaps += 1
                self._mark_overflow_bucket_gap(
                    c_state,
                    contract_id=bar_evt.contract_id,
                    live_mode=bar_evt.live_mode,
                    ts_hint=bar_evt.bar.time,
                    eff_now=now_utc,
                )
                self._recompute_aggregate_state()
                self._mark_degraded_timestamp(prev_feed_state)
                self._broadcast_status()
                if self._broadcaster is not None:
                    self._broadcaster.publish_resync_required(
                        "live_queue_overflow",
                        contract_id=bar_evt.contract_id,
                    )
                continue
            item = _LivePersistItem(
                gen=expected_gen,
                now_utc=now_utc,
                broadcast=broadcast,
                bar_evt=bar_evt,
            )
            self._global_live_persist_queue.append(item)
            if bar_evt.bar.is_closed:
                self._pending_close_ack.setdefault(skey, set()).add(bar_evt.bar.time)
                self._live_pending_open.pop(skey, None)
            else:
                self._live_pending_open[skey] = item
        self._ensure_live_persist_worker()
        return False

    def _ensure_contract_persist_worker(self, cid: str) -> None:
        c_state = self._contracts.get(cid)
        if c_state is None or not c_state.persist_queue:
            return
        if c_state.persist_worker_task is None or c_state.persist_worker_task.done():
            task = asyncio.create_task(
                self._contract_persist_worker_loop(cid),
                name=f"live_feed_persist_worker_{cid}",
            )
            c_state.persist_worker_task = task
            c_state.live_tick_tasks.add(task)
            self._live_tick_tasks.add(task)
            task.add_done_callback(lambda t, c=cid: self._on_contract_persist_task_done(c, t))

    async def _contract_persist_worker_loop(self, cid: str) -> None:
        with with_offload_class(PriorityClass.P0):
            await self._contract_persist_worker_loop_impl(cid)

    async def _contract_persist_worker_loop_impl(self, cid: str) -> None:
        c_state = self._contracts.get(cid)
        if c_state is None:
            return
        try:
            while c_state.persist_queue:
                item = c_state.persist_queue.popleft()
                skey = (
                    item.bar_evt.contract_id,
                    item.bar_evt.live_mode,
                    item.bar_evt.timeframe,
                )
                if c_state.persist_pending_open.get(skey) is item:
                    c_state.persist_pending_open.pop(skey, None)
                if self._live_pending_open.get(skey) is item:
                    self._live_pending_open.pop(skey, None)
                if (
                    item.gen != self._generation
                    or item.contract_gen != c_state.generation
                    or c_state.active_owner_gen != (item.gen, item.contract_gen)
                ):
                    continue
                batch: list[AggregatedBarEvent] = [item.bar_evt]
                if item.bar_evt.bar.is_closed:
                    while c_state.persist_queue:
                        nxt = c_state.persist_queue[0]
                        if (
                            nxt.bar_evt.bar.is_closed
                            and nxt.gen == item.gen
                            and nxt.contract_gen == item.contract_gen
                            and nxt.now_utc == item.now_utc
                            and nxt.broadcast == item.broadcast
                        ):
                            c_state.persist_queue.popleft()
                            batch.append(nxt.bar_evt)
                        else:
                            break
                gen_pair = (item.gen, item.contract_gen)
                writer_id = f"persist:{cid}:{uuid.uuid4().hex}"
                self._register_active_writer(c_state, gen_pair, writer_id)
                c_state.persist_busy = True
                c_state.in_flight_persist_batch = tuple(
                    evt for evt in batch if evt.bar.is_closed
                )
                try:
                    await self._safe_persist_and_signal_events(
                        tuple(batch),
                        now_utc=item.now_utc,
                        broadcast=item.broadcast,
                        expected_gen=item.gen,
                        expected_contract_gen=item.contract_gen,
                        c_state=c_state,
                    )
                finally:
                    c_state.in_flight_persist_batch = ()
                    c_state.persist_busy = False
                    self._unregister_active_writer(c_state, gen_pair, writer_id)
        except asyncio.CancelledError:
            raise

    def _ensure_live_persist_worker(self) -> None:
        if not self._global_live_persist_queue:
            return
        if (
            self._global_live_persist_worker_task is None
            or self._global_live_persist_worker_task.done()
        ):
            task = asyncio.create_task(
                self._live_persist_worker_loop(),
                name="live_feed_persist_worker",
            )
            self._global_live_persist_worker_task = task
            self._live_tick_tasks.add(task)
            task.add_done_callback(self._on_live_task_done)

    async def _live_persist_worker_loop(self) -> None:
        with with_offload_class(PriorityClass.P0):
            await self._live_persist_worker_loop_impl()

    async def _live_persist_worker_loop_impl(self) -> None:
        try:
            while self._global_live_persist_queue:
                item = self._global_live_persist_queue.popleft()
                skey = (
                    item.bar_evt.contract_id,
                    item.bar_evt.live_mode,
                    item.bar_evt.timeframe,
                )
                if self._live_pending_open.get(skey) is item:
                    self._live_pending_open.pop(skey, None)
                if item.gen != self._generation:
                    continue
                batch: list[AggregatedBarEvent] = [item.bar_evt]
                if item.bar_evt.bar.is_closed:
                    while self._global_live_persist_queue:
                        nxt = self._global_live_persist_queue[0]
                        if (
                            nxt.bar_evt.bar.is_closed
                            and nxt.gen == item.gen
                            and nxt.now_utc == item.now_utc
                            and nxt.broadcast == item.broadcast
                        ):
                            self._global_live_persist_queue.popleft()
                            batch.append(nxt.bar_evt)
                        else:
                            break
                self._global_live_persist_busy = True
                self._global_in_flight_persist_batch = tuple(
                    evt for evt in batch if evt.bar.is_closed
                )
                global_writers: list[tuple[ContractFeedRuntime, tuple[int, int], str]] = []
                seen_writer_cids: set[str] = set()
                for evt in batch:
                    ev_c = self._contracts.get(evt.contract_id)
                    if (
                        ev_c is not None
                        and ev_c.live_mode == evt.live_mode
                        and ev_c.contract_id not in seen_writer_cids
                    ):
                        seen_writer_cids.add(ev_c.contract_id)
                        w_pair = (item.gen, ev_c.generation)
                        w_id = f"global-live-persist:{uuid.uuid4().hex}"
                        self._register_active_writer(ev_c, w_pair, w_id)
                        global_writers.append((ev_c, w_pair, w_id))
                try:
                    await self._safe_persist_and_signal_events(
                        tuple(batch),
                        now_utc=item.now_utc,
                        broadcast=item.broadcast,
                        expected_gen=item.gen,
                    )
                finally:
                    for ev_c, w_pair, w_id in global_writers:
                        self._unregister_active_writer(ev_c, w_pair, w_id)
                    self._global_in_flight_persist_batch = ()
                    self._global_live_persist_busy = False
        except asyncio.CancelledError:
            raise

    async def _safe_persist_and_signal_events(
        self,
        events: Sequence[AggregatedBarEvent],
        *,
        now_utc: int,
        broadcast: bool = True,
        expected_gen: int | None = None,
        expected_contract_gen: int | None = None,
        c_state: ContractFeedRuntime | None = None,
        reraise_abort: bool = False,
    ) -> None:
        acked_closed: set[tuple[str, bool, str, int]] = set()
        try:
            await self._persist_and_signal_events(
                events,
                now_utc=now_utc,
                broadcast=broadcast,
                expected_gen=expected_gen,
                expected_contract_gen=expected_contract_gen,
                c_state=c_state,
                acked_closed_out=acked_closed,
            )
        except (asyncio.CancelledError, _StaleGenerationAbort):
            if reraise_abort:
                raise
            return
        except Exception as exc:
            if expected_gen is not None and self._generation != expected_gen:
                return
            if (
                c_state is not None
                and expected_contract_gen is not None
                and c_state.generation != expected_contract_gen
            ):
                return
            redacted_err = self._redact(str(exc) or type(exc).__name__)
            source_queue = (
                c_state.persist_queue
                if c_state is not None
                else self._global_live_persist_queue
            )
            queued_closed = [
                item.bar_evt
                for item in source_queue
                if item.bar_evt.bar.is_closed
            ]
            unacked_closed = [
                bar_evt
                for bar_evt in events
                if bar_evt.bar.is_closed
                and (
                    bar_evt.contract_id,
                    bar_evt.live_mode,
                    bar_evt.timeframe,
                    bar_evt.bar.time,
                )
                not in acked_closed
            ] + queued_closed
            if unacked_closed:
                source_queue.clear()
                if c_state is not None:
                    c_state.persist_pending_open.clear()
                else:
                    self._live_pending_open.clear()
                try:
                    await self._handle_closed_batch_failure_or_overflow(
                        unacked_closed,
                        err_msg=redacted_err,
                        expected_gen=expected_gen,
                        reraise_abort=reraise_abort,
                        trigger_recovery=True,
                    )
                except (asyncio.CancelledError, _StaleGenerationAbort):
                    if reraise_abort:
                        raise
                    return
            else:
                prev_feed_state = self._feed_state
                self._last_error = redacted_err
                marked_any = False
                for bar_evt in events:
                    ev_c_state = self._contracts.get(bar_evt.contract_id)
                    if ev_c_state is not None:
                        marked_any = True
                        ev_c_state.unresolved_gaps += 1
                        ev_c_state.last_error = redacted_err
                        ev_c_state.state = "DEGRADED"
                        ev_c_state.last_degraded_at_mono = self._mono_clock()
                if not marked_any:
                    self._global_unresolved_gaps += 1
                self._recompute_aggregate_state()
                self._mark_degraded_timestamp(prev_feed_state)
                self._broadcast_status()
            logger.warning("Live persistence/signal failure: %s", redacted_err)

    async def _resolve_rest_authoritative_event(
        self,
        *,
        key: StorageDatasetKey,
        bar_evt: AggregatedBarEvent,
        bar_end: int,
        broadcast: bool,
        expected_gen: int | None,
    ) -> AggregatedBarEvent | None:
        rest_bars = await self._parquet.read_bars(
            key,
            start_ts=bar_evt.bar.time,
            end_ts=bar_end,
            include_provisional=False,
        )
        self._ensure_generation(expected_gen)
        rest_bar = next(
            (b for b in rest_bars if b.time == bar_evt.bar.time and b.is_closed),
            None,
        )
        if rest_bar is None:
            await self._record_coverage_locked(
                key,
                bar_evt.bar.time,
                bar_end,
                status="CORRUPTED",
                expected_gen=expected_gen,
                quarantined_count=1,
            )
            prev_feed_state = self._feed_state
            err_msg = (
                f"Missing closed {bar_evt.timeframe} bar at {bar_evt.bar.time} "
                "in Parquet despite COMPLETE SQLite coverage"
            )
            self._last_error = err_msg
            c_state = self._contracts.get(bar_evt.contract_id)
            if c_state is not None:
                self._record_gap_bucket(c_state, bar_evt.timeframe, bar_evt.bar.time)
                c_state.unresolved_gaps += 1
                c_state.last_error = err_msg
                if c_state.state != "DISCONNECTED":
                    c_state.state = "DEGRADED"
            else:
                self._global_unresolved_gaps += 1
            self._recompute_aggregate_state()
            self._mark_degraded_timestamp(prev_feed_state)
            self._broadcast_status()
            return None
        return AggregatedBarEvent(
            contract_id=bar_evt.contract_id,
            live_mode=bar_evt.live_mode,
            timeframe=bar_evt.timeframe,
            bar=rest_bar,
            is_recovered_historical=False,
            root_symbol=bar_evt.root_symbol,
        )

    async def _persist_single_closed_bar_event(
        self,
        bar_evt: AggregatedBarEvent,
        *,
        now_utc: int,
        broadcast: bool,
        expected_gen: int | None,
        expected_contract_gen: int | None = None,
        c_state: ContractFeedRuntime | None = None,
        pre_merged_journal_id: str | None = None,
    ) -> AggregatedBarEvent | None:
        ev_c_state = (
            c_state if c_state is not None else self._contracts.get(bar_evt.contract_id)
        )
        self._ensure_generation(
            expected_gen,
            c_state=ev_c_state,
            expected_contract_gen=expected_contract_gen,
        )
        if self._parquet_mutations_blocked:
            raise RuntimeError("Parquet mutations are blocked by startup integrity barrier")
        effective_evt = bar_evt
        key = StorageDatasetKey(
            "topstepx",
            bar_evt.live_mode,
            bar_evt.contract_id,
            bar_evt.timeframe,
        )
        _, bar_end = bucket_bounds(
            bar_evt.bar.time,
            bar_evt.timeframe,
            root_symbol=bar_evt.root_symbol,
        )
        # Step 0 pre-mutation durable write-ahead journal (aborts before Parquet on failure).
        if pre_merged_journal_id is not None:
            journal_ids = [pre_merged_journal_id]
        else:
            journal_ids = await self._journal_merge_entries(
                key,
                [(bar_evt.bar.time, bar_end)],
                root_symbol=bar_evt.root_symbol,
                global_gen=expected_gen if expected_gen is not None else self._generation,
                contract_gen=(
                    expected_contract_gen
                    if expected_contract_gen is not None
                    else (ev_c_state.generation if ev_c_state is not None else 0)
                ),
            )
        self._ensure_generation(
            expected_gen,
            c_state=ev_c_state,
            expected_contract_gen=expected_contract_gen,
        )
        already_rest_confirmed = await self._sqlite.is_interval_complete(
            key, bar_evt.bar.time, bar_end
        )
        self._ensure_generation(
            expected_gen,
            c_state=ev_c_state,
            expected_contract_gen=expected_contract_gen,
        )
        superseded_by_rest = already_rest_confirmed
        if not superseded_by_rest:
            fence_guard = self._make_write_fence_guard(
                expected_gen=expected_gen,
                c_state=ev_c_state,
                expected_contract_gen=expected_contract_gen,
            )
            persist_fenced = False

            def _persist_fence_guard() -> bool:
                nonlocal persist_fenced
                if not fence_guard():
                    persist_fenced = True
                    return False
                return True

            guard_ctx = (
                self._coordinator.active_fence_guard(_persist_fence_guard)
                if self._coordinator is not None
                else contextlib.nullcontext()
            )
            with guard_ctx:
                upsert_res = await self._parquet.upsert_bars(
                    key,
                    [bar_evt.bar],
                    root_symbol=bar_evt.root_symbol,
                    now_utc=now_utc,
                    preserve_existing_closed=True,
                    fence_guard=_persist_fence_guard,
                )
            if persist_fenced or not fence_guard():
                raise _StaleGenerationAbort
            self._ensure_generation(
                expected_gen,
                c_state=ev_c_state,
                expected_contract_gen=expected_contract_gen,
            )
            preserved = getattr(upsert_res, "preserved_existing_closed_times", ())
            if bar_evt.bar.time in preserved:
                superseded_by_rest = True
        if superseded_by_rest:
            resolved_evt = await self._resolve_rest_authoritative_event(
                key=key,
                bar_evt=bar_evt,
                bar_end=bar_end,
                broadcast=broadcast,
                expected_gen=expected_gen,
            )
            if resolved_evt is None:
                return None
            effective_evt = resolved_evt
        blocked_by_gap = False
        if ev_c_state is not None:
            gap_floor = ev_c_state.unhealed_gap_starts.get(effective_evt.timeframe)
            gap_1m = ev_c_state.unhealed_gap_starts.get("1m")
            if gap_floor is not None and effective_evt.bar.time >= gap_floor:
                blocked_by_gap = True
            elif (
                gap_1m is not None
                and effective_evt.timeframe != "1m"
                and bucket_bounds(
                    effective_evt.bar.time,
                    effective_evt.timeframe,
                    root_symbol=effective_evt.root_symbol,
                )[1]
                > gap_1m
            ):
                blocked_by_gap = True
        if not blocked_by_gap:
            wm = await self._sqlite.upsert_watermark(key, effective_evt.bar.time)
            self._ensure_generation(
                expected_gen,
                c_state=ev_c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if ev_c_state is not None:
                ev_c_state.watermarks[effective_evt.timeframe] = wm.last_closed_bar_time
        if not superseded_by_rest:
            post_wm_complete = await self._sqlite.is_interval_complete(
                key, bar_evt.bar.time, bar_end
            )
            self._ensure_generation(
                expected_gen,
                c_state=ev_c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if post_wm_complete:
                resolved_evt = await self._resolve_rest_authoritative_event(
                    key=key,
                    bar_evt=bar_evt,
                    bar_end=bar_end,
                    broadcast=broadcast,
                    expected_gen=expected_gen,
                )
                if resolved_evt is None:
                    return None
                effective_evt = resolved_evt
            else:
                # Catch REST overwrites in Parquet before SQLite records COMPLETE.
                stored_bars = await self._parquet.read_bars(
                    key,
                    start_ts=bar_evt.bar.time,
                    end_ts=bar_end,
                    include_provisional=False,
                )
                self._ensure_generation(
                    expected_gen,
                    c_state=ev_c_state,
                    expected_contract_gen=expected_contract_gen,
                )
                stored_bar = next(
                    (
                        b
                        for b in stored_bars
                        if b.time == bar_evt.bar.time and b.is_closed
                    ),
                    None,
                )
                if stored_bar is not None and stored_bar != effective_evt.bar:
                    effective_evt = AggregatedBarEvent(
                        contract_id=effective_evt.contract_id,
                        live_mode=effective_evt.live_mode,
                        timeframe=effective_evt.timeframe,
                        bar=stored_bar,
                        is_recovered_historical=False,
                        root_symbol=effective_evt.root_symbol,
                    )
        await self._journal_retire_entries(journal_ids)
        return effective_evt

    async def _persist_and_signal_events(
        self,
        events: Sequence[AggregatedBarEvent],
        *,
        now_utc: int,
        broadcast: bool = True,
        expected_gen: int | None = None,
        expected_contract_gen: int | None = None,
        c_state: ContractFeedRuntime | None = None,
        acked_closed_out: set[tuple[str, bool, str, int]] | None = None,
    ) -> None:
        closed_by_close_time: dict[int, list[AggregatedBarEvent]] = {}
        open_events: list[AggregatedBarEvent] = []
        for bar_evt in events:
            if bar_evt.bar.is_closed:
                skey = (bar_evt.contract_id, bar_evt.live_mode, bar_evt.timeframe)
                self._pending_close_ack.setdefault(skey, set()).add(bar_evt.bar.time)
                _, close_end_utc = bucket_bounds(
                    bar_evt.bar.time,
                    bar_evt.timeframe,
                    root_symbol=bar_evt.root_symbol,
                )
                closed_by_close_time.setdefault(close_end_utc, []).append(bar_evt)
            else:
                open_events.append(bar_evt)

        held_event_ids: set[int] = set()
        if broadcast:
            for open_evt in open_events:
                skey = (open_evt.contract_id, open_evt.live_mode, open_evt.timeframe)
                if self._is_stream_held(skey):
                    self._hold_successor_open(open_evt)
                    held_event_ids.add(id(open_evt))

        # F-02: At each shared close timestamp T, persist & watermark all timeframes first
        # (LTF->HTF) before signaling in HTF-first order (405m -> 135m -> 45m -> 15m -> ...).
        published_closed_by_stream: dict[tuple[str, bool, str], int] = {}
        for close_end_utc in sorted(closed_by_close_time):
            persist_order = sorted(
                closed_by_close_time[close_end_utc],
                key=lambda evt: timeframe_seconds(evt.timeframe),
            )
            eff_global_gen = expected_gen if expected_gen is not None else self._generation
            batch_specs: list[tuple[StorageDatasetKey, int, int, str | None, int, int]] = []
            for bar_evt in persist_order:
                ev_c = (
                    c_state if c_state is not None else self._contracts.get(bar_evt.contract_id)
                )
                self._ensure_generation(
                    expected_gen,
                    c_state=ev_c,
                    expected_contract_gen=expected_contract_gen,
                )
                b_key = StorageDatasetKey(
                    "topstepx",
                    bar_evt.live_mode,
                    bar_evt.contract_id,
                    bar_evt.timeframe,
                )
                _, b_end = bucket_bounds(
                    bar_evt.bar.time,
                    bar_evt.timeframe,
                    root_symbol=bar_evt.root_symbol,
                )
                eff_contract_gen = (
                    expected_contract_gen
                    if expected_contract_gen is not None
                    else (ev_c.generation if ev_c is not None else 0)
                )
                batch_specs.append(
                    (
                        b_key,
                        bar_evt.bar.time,
                        b_end,
                        bar_evt.root_symbol,
                        eff_global_gen,
                        eff_contract_gen,
                    )
                )
            batch_journal_ids = await self._journal_merge_batch_entries(batch_specs)
            persisted_group: list[AggregatedBarEvent] = []
            for bar_evt, j_eid in zip(persist_order, batch_journal_ids, strict=True):
                effective_evt = await self._persist_single_closed_bar_event(
                    bar_evt,
                    now_utc=now_utc,
                    broadcast=broadcast,
                    expected_gen=expected_gen,
                    expected_contract_gen=expected_contract_gen,
                    c_state=c_state,
                    pre_merged_journal_id=j_eid,
                )
                if effective_evt is None:
                    raise _RestAuthoritativeBarMissingError(
                        f"Missing authoritative REST/Parquet bar for {bar_evt.timeframe} "
                        f"at {bar_evt.bar.time}"
                    )
                persisted_group.append(effective_evt)

            signal_order = sorted(
                persisted_group,
                key=lambda evt: -timeframe_seconds(evt.timeframe),
            )
            group_contracts: set[tuple[str, bool]] = set()
            for effective_evt in signal_order:
                sig_c_state = (
                    c_state
                    if c_state is not None
                    else self._contracts.get(effective_evt.contract_id)
                )
                self._ensure_generation(
                    expected_gen,
                    c_state=sig_c_state,
                    expected_contract_gen=expected_contract_gen,
                )
                skey = (
                    effective_evt.contract_id,
                    effective_evt.live_mode,
                    effective_evt.timeframe,
                )
                group_contracts.add((effective_evt.contract_id, effective_evt.live_mode))
                tag = (
                    None
                    if self.is_contract_live_alerts_enabled(effective_evt.contract_id)
                    else "SUPPRESSED"
                )
                await self._emit_signal(effective_evt, tag)
                if effective_evt.timeframe == "135m" and tag is None:
                    if sig_c_state is not None and (
                        sig_c_state.last_135m_close_utc is None
                        or close_end_utc > sig_c_state.last_135m_close_utc
                    ):
                        sig_c_state.last_135m_close_utc = close_end_utc
                if broadcast and self._broadcaster is not None:
                    self._ensure_generation(
                        expected_gen,
                        c_state=sig_c_state,
                        expected_contract_gen=expected_contract_gen,
                    )
                    self._broadcaster.publish_bar(effective_evt)
                prev_pub = published_closed_by_stream.get(skey)
                if prev_pub is None or effective_evt.bar.time > prev_pub:
                    published_closed_by_stream[skey] = effective_evt.bar.time
                ack_set = self._pending_close_ack.get(skey)
                if ack_set is not None:
                    ack_set.discard(effective_evt.bar.time)
                    if not ack_set:
                        self._pending_close_ack.pop(skey, None)
                if acked_closed_out is not None:
                    acked_closed_out.add(
                        (
                            effective_evt.contract_id,
                            effective_evt.live_mode,
                            effective_evt.timeframe,
                            effective_evt.bar.time,
                        )
                    )
            for cid, lmode in sorted(group_contracts):
                self._release_ready_held_opens(
                    contract_id=cid,
                    live_mode=lmode,
                    expected_gen=expected_gen,
                    closed_times_by_stream=published_closed_by_stream,
                )

        # F03 invariant: provisional bars broadcast to WS only, never _emit_signal.
        for open_evt in open_events:
            open_c_state = (
                c_state if c_state is not None else self._contracts.get(open_evt.contract_id)
            )
            self._ensure_generation(
                expected_gen,
                c_state=open_c_state,
                expected_contract_gen=expected_contract_gen,
            )
            if broadcast and id(open_evt) not in held_event_ids:
                skey = (open_evt.contract_id, open_evt.live_mode, open_evt.timeframe)
                if self._is_stream_held(skey):
                    self._hold_successor_open(open_evt)
                elif self._broadcaster is not None:
                    last_closed = self._aggregator.get_last_closed_time(*skey)
                    if last_closed is None or open_evt.bar.time > last_closed:
                        self._ensure_generation(
                            expected_gen,
                            c_state=open_c_state,
                            expected_contract_gen=expected_contract_gen,
                        )
                        self._broadcaster.publish_bar(open_evt)
        if broadcast:
            self._release_ready_held_opens(
                expected_gen=expected_gen,
                closed_times_by_stream=published_closed_by_stream,
            )

    async def run_watchdog_tick(self) -> None:
        """Execute one watchdog pass: bar-close flush, auth/rotation check, heartbeat, retry."""
        now_mono = self._mono_clock()
        now_ts = self._clock()

        rotation = self._auth.compute_key_rotation()
        rotation_blocked = rotation.key_rotation_enforced and (
            rotation.key_rotation_due or rotation.key_age_days is None
        )
        if rotation_blocked:
            self._auth_retry_pending = False
            if self._auth.is_connected:
                with contextlib.suppress(Exception):
                    await self._auth.ensure_token()
            if self._hub.is_connected or self._feed_state != "DISCONNECTED":
                auth_err = self._auth.get_status().get("last_error")
                self._last_error = (
                    self._redact(str(auth_err))
                    if auth_err
                    else "TopstepX authentication invalidated"
                )
                self._bump_generation_and_cancel_live_tasks()
                await self._stop_hub_locked()
                self._transition_all_contracts("DISCONNECTED")
            return

        if not self._auth.is_connected:
            if self._auth.can_retry_login:
                due_retry = (
                    self._last_auth_retry_mono is None
                    or (now_mono - self._last_auth_retry_mono) >= self._auth_retry_delay_sec
                )
                if due_retry:
                    try:
                        if hasattr(self._auth, "recover_session"):
                            await self._auth.recover_session()
                        else:
                            await self._auth.retry_login()
                        self._auth_retry_pending = False
                        self._last_auth_retry_mono = None
                        self._auth_retry_delay_sec = max(
                            0.01, self._settings.signalr_reconnect_initial_delay_sec
                        )
                        self._last_error = None
                        self._last_scanner_refresh_mono = None
                        await self.on_auth_connected()
                        if not self._contracts:
                            self._recompute_aggregate_state()
                            self._broadcast_status()
                        return
                    except AuthBackoffError as exc:
                        self._last_error = self._redact(str(exc) or type(exc).__name__)
                        self._last_auth_retry_mono = now_mono
                        self._auth_retry_delay_sec = max(
                            self._auth_retry_delay_sec,
                            exc.retry_after_sec,
                        )
                        self._auth_retry_pending = self._auth.can_retry_login
                    except (UpstreamTimeoutError, UpstreamHTTPError) as exc:
                        self._last_error = self._redact(str(exc) or type(exc).__name__)
                        self._last_auth_retry_mono = now_mono
                        self._auth_retry_delay_sec = min(
                            self._settings.signalr_reconnect_max_delay_sec,
                            self._auth_retry_delay_sec * 2.0,
                        )
                        self._auth_retry_pending = self._auth.can_retry_login
                    except (TopstepAuthError, KeyRotationRequiredError, Exception) as exc:
                        self._auth_retry_pending = False
                        self._last_error = self._redact(str(exc) or type(exc).__name__)
            if self._hub.is_connected or self._feed_state != "DISCONNECTED":
                auth_err = self._auth.get_status().get("last_error")
                self._last_error = (
                    self._redact(str(auth_err))
                    if auth_err
                    else (self._last_error or "TopstepX authentication invalidated")
                )
                self._bump_generation_and_cancel_live_tasks()
                await self._stop_hub_locked()
                self._transition_all_contracts("DISCONNECTED")
            return

        effective_last = self._effective_last_activity_monotonic()
        if (
            self._feed_state in {"LIVE", "DEGRADED"}
            and effective_last is not None
            and (now_mono - effective_last) > self._settings.signalr_heartbeat_timeout_sec
        ):
            self._last_error = "SignalR heartbeat watchdog timeout"
            self._bump_generation_and_cancel_live_tasks()
            for cid, c_state in self._contracts.items():
                self._aggregator.mark_active_open_bars_incomplete(cid, c_state.live_mode)
                self._aggregator.mark_open_bucket_incomplete(cid, c_state.live_mode, now_ts)
            self._transition_all_contracts("DISCONNECTED")
            await self._hub.trigger_reconnect()
            return

        # Only flush elapsed open bars for LIVE contracts; RECOVERING uses REST + buffered ticks.
        if not self._global_corrupt_commit_pending and not self._global_recovery_active:
            for cid, c_state in list(self._contracts.items()):
                if (
                    c_state.state != "LIVE"
                    or c_state.write_owner_mode != "LIVE"
                    or c_state.corrupt_commit_pending
                ):
                    continue
                live_gen = self._generation
                live_c_gen = c_state.generation
                with self._forming_lock:
                    open_before = {
                        tf_name: (bar.time, bar.open, bar.high, bar.low, bar.close, bar.volume)
                        for tf_name in self._aggregator.timeframes
                        if (bar := self._aggregator.get_open_bar(cid, c_state.live_mode, tf_name))
                        is not None
                    }
                    flush_now = (
                        now_ts
                        if self._late_tick_grace_sec > 0
                        else max(0, now_ts - self._bar_close_flush_grace_sec)
                    )
                    flushed = self._aggregator.flush_closed_bars(
                        now_utc=flush_now,
                        contract_id=cid,
                        live_mode=c_state.live_mode,
                    )
                    open_after_bars = {
                        tf_name: bar
                        for tf_name in self._aggregator.timeframes
                        if (bar := self._aggregator.get_open_bar(cid, c_state.live_mode, tf_name))
                        is not None
                    }
                    open_after = {
                        tf_name: (bar.time, bar.open, bar.high, bar.low, bar.close, bar.volume)
                        for tf_name, bar in open_after_bars.items()
                    }
                    if flushed or open_after != open_before:
                        k_rev = (cid.strip().upper(), bool(c_state.live_mode))
                        self._forming_revs[k_rev] = self._forming_revs.get(k_rev, 0) + 1
                discarded_any = self._handle_discarded_incomplete_bars(
                    contract_id=cid,
                    live_mode=c_state.live_mode,
                )
                if flushed:
                    overflowed = self._enqueue_live_persist_events(
                        flushed,
                        now_utc=now_ts,
                        broadcast=True,
                        expected_gen=live_gen,
                        expected_contract_gen=live_c_gen,
                    )
                    if not overflowed and not discarded_any:
                        for tf_name, promoted_bar in open_after_bars.items():
                            prev_meta = open_before.get(tf_name)
                            if prev_meta is None or prev_meta[0] != promoted_bar.time:
                                self._hold_successor_open(
                                    AggregatedBarEvent(
                                        contract_id=cid,
                                        live_mode=c_state.live_mode,
                                        timeframe=tf_name,
                                        bar=promoted_bar,
                                        is_recovered_historical=False,
                                        root_symbol=c_state.root_symbol,
                                    )
                                )
                    await self._flush_live_persist_worker()

        hub_token_stale = (
            self._feed_state in {"LIVE", "DEGRADED"}
            and self._hub.is_connected
            and self._auth.is_connected
            and self._hub.connected_token_digest is not None
            and self._auth.current_token_digest is not None
            and self._hub.connected_token_digest != self._auth.current_token_digest
        )
        if (
            not self._is_hub_blocked()
            and (
                (
                    self._feed_state == "LIVE"
                    and self._auth.is_connected
                    and self._auth.needs_refresh()
                )
                or hub_token_stale
            )
        ):
            try:
                if self._auth.needs_refresh():
                    await self._auth.ensure_token()
                self._auth_retry_pending = False
                self._auth_retry_delay_sec = max(
                    0.01, self._settings.signalr_reconnect_initial_delay_sec
                )
                self._bump_generation_and_cancel_live_tasks()
                self._transition_all_contracts("RECOVERING")
                self._last_scanner_refresh_mono = None
                await self._hub.trigger_reconnect()
            except AuthBackoffError as exc:
                self._last_error = self._redact(str(exc) or type(exc).__name__)
                self._auth_retry_pending = self._auth.can_retry_login
                self._last_auth_retry_mono = now_mono
                self._auth_retry_delay_sec = max(
                    self._settings.signalr_reconnect_initial_delay_sec,
                    exc.retry_after_sec,
                )
                self._bump_generation_and_cancel_live_tasks()
                await self._stop_hub_locked()
                self._transition_all_contracts("DISCONNECTED")
            except (UpstreamTimeoutError, UpstreamHTTPError) as exc:
                self._last_error = self._redact(str(exc) or type(exc).__name__)
                self._auth_retry_pending = self._auth.can_retry_login
                self._last_auth_retry_mono = now_mono
                self._auth_retry_delay_sec = max(
                    0.01, self._settings.signalr_reconnect_initial_delay_sec
                )
                self._bump_generation_and_cancel_live_tasks()
                await self._stop_hub_locked()
                self._transition_all_contracts("DISCONNECTED")
            except Exception as exc:
                self._auth_retry_pending = False
                self._last_error = self._redact(str(exc) or type(exc).__name__)
                self._bump_generation_and_cancel_live_tasks()
                await self._stop_hub_locked()
                self._transition_all_contracts("DISCONNECTED")
            return

        cooldown_active = self._is_rate_limit_cooldown_active(now_mono)

        if (
            self._settings.per_contract_recovery_enabled
            and not self._global_recovery_active
            and "_start_recovery_task" not in self.__dict__
        ):
            if self._hub.is_connected and not cooldown_active:
                due_degraded: list[ContractFeedRuntime] = []
                for c_state in list(self._contracts.values()):
                    last_deg = (
                        c_state.last_degraded_at_mono
                        if c_state.last_degraded_at_mono is not None
                        else self._last_degraded_at_mono
                    )
                    if (
                        c_state.state == "DEGRADED"
                        and (c_state.recovery_task is None or c_state.recovery_task.done())
                        and last_deg is not None
                        and (now_mono - last_deg) >= self._degraded_retry_interval_sec
                    ):
                        due_degraded.append(c_state)
                if len(due_degraded) == 1:
                    self._launch_contract_recovery(
                        due_degraded[0], reason="watchdog_degraded_retry"
                    )
                elif len(due_degraded) >= 2:
                    self._launch_degraded_batch_recovery(due_degraded)
        elif (
            self._feed_state == "DEGRADED"
            and self._hub.is_connected
            and (self._recovery_task is None or self._recovery_task.done())
            and not cooldown_active
            and self._last_degraded_at_mono is not None
            and (now_mono - self._last_degraded_at_mono) >= self._degraded_retry_interval_sec
        ):
            self._bump_generation_and_cancel_live_tasks()
            self._reset_recovery_queue()
            self._transition_all_contracts("RECOVERING")
            self._start_recovery_task()

        if (
            self._auth.is_connected
            and self._scanner_enabled
            and self._scanner_symbols
            and not self._global_recovery_active
            and (self._settings.per_contract_recovery_enabled or self._feed_state != "RECOVERING")
            and not cooldown_active
        ):
            has_unready_scanner = (
                bool(self._scanner_symbol_errors)
                or not self._scanner_contracts
                or any(
                    not self._contracts[cid].scanner_bootstrapped
                    for cid in self._scanner_contracts
                    if cid in self._contracts
                )
            )
            refresh_interval = (
                self._scanner_retry_interval_sec
                if has_unready_scanner
                else self._scanner_rollover_interval_sec
            )
            if (
                self._last_scanner_refresh_mono is None
                or (now_mono - self._last_scanner_refresh_mono) >= refresh_interval
            ):
                self._start_scanner_refresh_task(
                    live_mode=self._auth.live,
                    now_mono=now_mono,
                )

    async def _watchdog_loop(self) -> None:
        while self._running:
            await asyncio.sleep(0.5)
            try:
                await self.run_watchdog_tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                prev_feed_state = self._feed_state
                self._global_unresolved_gaps += 1
                self._last_error = self._redact(str(exc) or type(exc).__name__)
                for c_state in self._contracts.values():
                    if c_state.state != "DISCONNECTED":
                        c_state.state = "DEGRADED"
                self._recompute_aggregate_state()
                self._mark_degraded_timestamp(prev_feed_state)
                self._broadcast_status()
                logger.warning("Watchdog tick failed: %s", self._last_error)

    def get_status_snapshot(self) -> dict[str, Any]:
        """Return strictly redacted live-feed telemetry snapshot for /api/status and WS."""
        last_age: float | None = None
        effective_last = self._effective_last_activity_monotonic()
        if effective_last is not None:
            last_age = round(max(0.0, self._mono_clock() - effective_last), 3)

        unresolved_gaps = self._global_unresolved_gaps + sum(
            c.unresolved_gaps for c in self._contracts.values()
        )
        contracts_summary: dict[str, dict[str, Any]] = {}
        scanner_contracts_summary: dict[str, dict[str, Any]] = {}
        for cid, c in sorted(self._contracts.items()):
            is_scanner = self._scanner_enabled and cid in self._scanner_contracts
            scanner_ready = (
                is_scanner
                and c.state == "LIVE"
                and c.scanner_bootstrapped
                and self.is_contract_live_alerts_enabled(cid)
            )
            contracts_summary[cid] = {
                "contract_id": c.contract_id,
                "live_mode": c.live_mode,
                "root_symbol": c.root_symbol,
                "state": c.state,
                "generation": c.generation,
                "local_overflowed": c.local_overflowed,
                "write_owner_mode": c.write_owner_mode,
                "watermarks": dict(c.watermarks),
                "unresolved_gaps": c.unresolved_gaps,
                "recovery_duration_ms": c.recovery_duration_ms,
                "last_error": self._redact(c.last_error) if c.last_error else None,
                "is_scanner": is_scanner,
                "scanner_ready": scanner_ready,
                "last_135m_close_utc": c.last_135m_close_utc,
            }
            if is_scanner:
                scanner_contracts_summary[cid] = {
                    "contract_id": c.contract_id,
                    "root_symbol": c.root_symbol,
                    "live_mode": c.live_mode,
                    "state": c.state,
                    "ready": scanner_ready,
                    "last_135m_close_utc": c.last_135m_close_utc,
                }

        cooldown_rem = 0.0
        now_mono = self._mono_clock()
        if self._rate_limit_cooldown_until_mono is not None:
            cooldown_rem = max(cooldown_rem, self._rate_limit_cooldown_until_mono - now_mono)
        hub_cd = getattr(self._hub, "cooldown_remaining_sec", 0.0)
        if isinstance(hub_cd, (int, float)):
            cooldown_rem = max(cooldown_rem, float(hub_cd))

        transport_unverified = bool(
            self._transport_unverified or getattr(self._hub, "transport_unverified", False)
        )
        hub_paused = bool(
            transport_unverified
            or self._provider_restriction_uncertain
            or self._persisted_hub_paused
            or getattr(self._hub, "hub_paused", False)
        )
        if transport_unverified:
            pause_reason: str | None = "transport_teardown_unresolved"
        elif self._provider_restriction_uncertain:
            pause_reason = "provider_restriction_uncertain"
        else:
            pause_reason = (
                getattr(self._hub, "pause_reason", None) or self._persisted_pause_reason
            )
        disconnect_code = self._last_disconnect_code or getattr(
            self._hub, "last_disconnect_code", None
        )

        return {
            "boot_id": self._boot_id,
            "status_seq": self._status_seq,
            "hub_connected": bool(self._hub.is_connected),
            "global_recovery_active": bool(self._global_recovery_active),
            "feed_state": self._feed_state,
            "last_event_age_sec": last_age,
            "recovery_duration_ms": self._recovery_duration_ms,
            "unresolved_gaps": unresolved_gaps,
            "queue_overflow_count": self._queue_overflow_count,
            "live_alerts_enabled": self.live_alerts_enabled,
            "recovered_historical_count": self._recovered_historical_count,
            "feed_last_error": self._redact(self._last_error) if self._last_error else None,
            "disconnect_code": disconnect_code,
            "cooldown_remaining_sec": round(cooldown_rem, 3),
            "hub_paused": hub_paused,
            "pause_reason": pause_reason,
            "provider_restriction_uncertain": self._provider_restriction_uncertain,
            "transport_unverified": transport_unverified,
            "storage_unhealthy": self._storage_unhealthy,
            "contracts": contracts_summary,
            "scanner": {
                "enabled": self._scanner_enabled,
                "symbols": list(self._scanner_symbols),
                "contracts": scanner_contracts_summary,
                "symbol_errors": dict(self._scanner_symbol_errors),
            },
        }
