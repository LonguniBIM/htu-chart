"""SQLite metadata, interval coverage, and OHLCV quarantine store (F04, F05, R04, ARCH-002)."""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import json
import logging
import math
import re
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, cast, overload

from app.engine.bt7h import BT7HZone
from app.engine.bt7h_signals import (
    BT7H_BREAK_CASES,
    BT7H_MTF_TIMEFRAMES,
    BT7HCaseType,
    BT7HClaimGroup,
    BT7HMtfSnapshot,
    BT7HSessionBucket,
    bt7h_claim_group_for_case,
)
from app.engine.instruments import StorageDatasetKey, infer_root_symbol
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds
from app.storage.executor_arbiter import PriorityClass, _SharedExecutorArbiter, run_in_arbiter
from app.storage.publication import (
    PairedRepairAbortedError,
    ScopedStamp,
    _StoragePublicationCoordinator,
)

_ACTIVE_REPAIR_REASONS = ("repair_in_progress", "derived_15m_barrier_repair")
_STRICT_LANE_REPAIR_REASONS = (
    "derived_15m_barrier_repair",
    "abandoned_derived_15m_barrier_repair",
)

CoverageStatus = Literal["COMPLETE", "CORRUPTED", "TRUNCATED", "PROVIDER_GAP"]
_VALID_COVERAGE_STATUSES = frozenset({"COMPLETE", "CORRUPTED", "TRUNCATED", "PROVIDER_GAP"})
AlertStatus = Literal["PENDING", "DELIVERED", "EXPIRED", "FAILED"]
_VALID_ALERT_STATUSES = frozenset({"PENDING", "DELIVERED", "EXPIRED", "FAILED"})
HubRestrictionKind = Literal["CLEAN", "PENDING", "HOLD"]
_VALID_HUB_RESTRICTION_KINDS = frozenset({"CLEAN", "PENDING", "HOLD"})
HUB_RESTRICTION_MIGRATION_KEY = "migration.hub_restriction_state.v1"
_VALID_BT7H_CASE_TYPES = frozenset(
    {
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_4_WEAK_REVERSE",
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
        "CASE_6_CLOSE_BREAK",
    }
)
_VALID_BT7H_CLAIM_GROUPS = frozenset({"REVERSE", "BREAK", "UNIFIED"})
_BT7H_CLAIMS_6COL_SET = frozenset(
    {"provider", "live_mode", "contract_id", "calculation_version", "zone_id", "claim_group"}
)
_BT7H_CLAIMS_5COL_SET = frozenset(
    {"provider", "live_mode", "contract_id", "calculation_version", "zone_id"}
)
_VALID_BT7H_ZONE_KINDS = frozenset({"HIGH", "LOW"})
_VALID_BT7H_SESSION_BUCKETS = frozenset({"ASIA", "LONDON", "NY_RTH", "NY_PM"})
_BT7H_RECOVERABLE_MTF_FLAGS = frozenset(
    flag
    for tf in ("15m", "45m", "135m", "405m")
    for flag in (
        f"missing_{tf}_bars",
        f"stale_{tf}_bar",
        f"warmup_{tf}_tm",
        f"warmup_{tf}_vol_sma20",
    )
)
BT7H_EXPORT_MAX_LIMIT = 10_000
_MAX_RAW_PAYLOAD_CHARS = 2048
_MAX_ALERT_ERROR_CHARS = 512
_SQLITE_INT64_MIN = -(2**63)
_SQLITE_INT64_MAX = 2**63 - 1
_LAYOUT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_DRAWING_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_PANE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_VALID_DRAWING_ACTORS = frozenset({"user", "agent"})
MAX_DRAWINGS_PER_SCOPE = 500
MAX_DRAWING_TEMPLATES = 200
MAX_CHART_SETTING_TEMPLATES = 200
MAX_UNDO_HISTORY = 100
MAX_IDEMPOTENCY_ENTRIES_PER_SCOPE = 500
DEFAULT_LAYOUT_ID = "layout-4-future"
DEFAULT_LAYOUT_NAME = "4 Future"
DEFAULT_LAYOUT_TEMPLATE_ID = "4-grid-2x2"
DEFAULT_TF_135M_MIGRATION_KEY = "migration.default_tf_135m.v1"
_BASELINE_PANE_IDS = ("pane-1", "pane-2", "pane-3", "pane-4")
logger = logging.getLogger("topstep_chart.sqlite")
DEFAULT_LAYOUT_PANES: tuple[dict[str, Any], ...] = (
    {
        "pane_id": "pane-1",
        "root_symbol": "MES",
        "timeframe": "135m",
        "live_mode": False,
        "playback_mode": "live",
    },
    {
        "pane_id": "pane-2",
        "root_symbol": "MNQ",
        "timeframe": "135m",
        "live_mode": False,
        "playback_mode": "live",
    },
    {
        "pane_id": "pane-3",
        "root_symbol": "MYM",
        "timeframe": "135m",
        "live_mode": False,
        "playback_mode": "live",
    },
    {
        "pane_id": "pane-4",
        "root_symbol": "MGC",
        "timeframe": "135m",
        "live_mode": False,
        "playback_mode": "live",
    },
)
DEFAULT_LAYOUT_SYNC_CONFIG: dict[str, bool] = {
    "symbol": False,
    "interval": True,
    "crosshair": True,
    "time": False,
    "dateRange": False,
}


def _clamp_sqlite_int64(value: int | None) -> int | None:
    if value is None:
        return None
    if _SQLITE_INT64_MIN <= value <= _SQLITE_INT64_MAX:
        return value
    return None


def _validate_sqlite_int64(value: int, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer, got {type(value).__name__}")
    if not (_SQLITE_INT64_MIN <= value <= _SQLITE_INT64_MAX):
        raise ValueError(f"{field_name} out of SQLite int64 range: {value}")
    return value


def _validate_non_empty_str(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()


@dataclass(frozen=True)
class CoverageInterval:
    """Persisted interval coverage record for a single dataset key."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    start_ts: int
    end_ts: int
    status: CoverageStatus
    quarantined_count: int
    truncated: bool
    provider_gap: bool
    updated_at_utc: int
    repair_reason: str = ""
    id: int = 0
    fence_seq: int = 0


@dataclass(frozen=True)
class QualityIssueInput:
    """Quarantined OHLCV bar/interval issue payload to persist in SQLite."""

    bar_time: int | None
    interval_start: int | None
    interval_end: int | None
    issue_code: str
    detail: str
    raw_payload: str


@dataclass(frozen=True)
class FeedWatermark:
    """Persistent closed-bar watermark for SignalR reconnect reconciliation (F03)."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    last_closed_bar_time: int
    updated_at_utc: int


@dataclass(frozen=True)
class StartupPendingFence:
    """Persistent dirty-startup pending verification fence orthogonal to coverage_intervals."""

    id: int
    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    start_ts: int
    end_ts: int
    reason: str
    created_at_utc: int


@dataclass(frozen=True)
class AlertOutboxRecord:
    """Persisted transactional alert outbox row (F07)."""

    id: int
    strategy_id: str
    strategy_version: str
    live_mode: bool
    contract_id: str
    timeframe: str
    bar_time: int
    direction: str
    alert_kind: str
    payload_text: str
    status: AlertStatus
    attempt_count: int
    max_attempts: int
    created_at_utc: int
    expires_at_utc: int
    next_attempt_at_utc: int
    delivered_at_utc: int | None
    updated_at_utc: int
    last_error: str | None


@dataclass(frozen=True)
class EnqueueAlertResult:
    """Result of transactional outbox enqueue (inserted=False on duplicate key)."""

    inserted: bool
    record: AlertOutboxRecord


@dataclass(frozen=True)
class HubRestrictionState:
    """Durable single-row MarketHub 429/admission restriction state (BV-01)."""

    kind: HubRestrictionKind
    duration_sec: int
    paused: bool
    reason: str
    updated_at_utc: int


@dataclass(frozen=True)
class HubRestrictionLoadResult:
    """Startup read result for hub_restriction_state with fail-closed uncertainty flag."""

    state: HubRestrictionState | None
    uncertain: bool
    error: str | None = None


@dataclass(frozen=True)
class Bt7hZoneClaimRecord:
    """Durable 1st-per-zone-and-claim-group Telegram alert reservation record (F-04, D-01)."""

    id: int
    provider: str
    live_mode: bool
    contract_id: str
    calculation_version: str
    zone_id: str
    zone_kind: Literal["HIGH", "LOW"]
    first_event_id: str
    first_bar_135m_time_utc: int
    outbox_id: int | None
    claimed_at_utc: int
    claim_group: BT7HClaimGroup = "REVERSE"


@dataclass(frozen=True)
class Bt7hSignalEventRecord:
    """Persisted BT_7H 135m Case 1-4 event with derived alert_outbox delivery status."""

    id: int
    event_id: str
    provider: str
    live_mode: bool
    symbol: str
    contract_id: str
    calculation_version: str
    zone_id: str
    zone_kind: Literal["HIGH", "LOW"]
    zone_start_time_utc: int
    zone_activated_at_close_utc: int
    zone_bot: float
    zone_mid: float
    zone_top: float
    zone_width_ticks: float
    bar_135m_time_utc: int
    bar_135m_close_utc: int
    session_bucket_version: str
    ny_session_bucket: BT7HSessionBucket
    case_type: BT7HCaseType
    is_first_in_zone: bool
    observed_live: bool
    observed_historical: bool
    outbox_id: int | None
    telegram_status: AlertStatus | None
    telegram_sent: bool
    quality_flags_json: str
    bar_open: float
    bar_high: float
    bar_low: float
    bar_close: float
    bar_volume: float
    sweep_depth_ticks: float
    wick_ratio: float
    body_ratio: float
    tm_15m_value: float | None
    tm_15m_dir: str | None
    tm_15m_dist_ticks: float | None
    tm_15m_bars_since_flip: int | None
    cci_15m: float | None
    atr_15m: float | None
    vol_15m: float | None
    vol_sma20_15m: float | None
    vol_ratio_15m: float | None
    bar_15m_dir: str | None
    source_15m_bar_close_utc: int | None
    tm_45m_value: float | None
    tm_45m_dir: str | None
    tm_45m_dist_ticks: float | None
    tm_45m_bars_since_flip: int | None
    cci_45m: float | None
    atr_45m: float | None
    vol_45m: float | None
    vol_sma20_45m: float | None
    vol_ratio_45m: float | None
    bar_45m_dir: str | None
    source_45m_bar_close_utc: int | None
    tm_135m_value: float | None
    tm_135m_dir: str | None
    tm_135m_dist_ticks: float | None
    tm_135m_bars_since_flip: int | None
    cci_135m: float | None
    atr_135m: float | None
    vol_135m: float | None
    vol_sma20_135m: float | None
    vol_ratio_135m: float | None
    bar_135m_dir: str | None
    source_135m_bar_close_utc: int | None
    tm_405m_value: float | None
    tm_405m_dir: str | None
    tm_405m_dist_ticks: float | None
    tm_405m_bars_since_flip: int | None
    cci_405m: float | None
    atr_405m: float | None
    vol_405m: float | None
    vol_sma20_405m: float | None
    vol_ratio_405m: float | None
    bar_405m_dir: str | None
    source_405m_bar_close_utc: int | None
    mfe_1bar_ticks: float | None
    mae_1bar_ticks: float | None
    horizon_1bar_complete: bool | None
    mfe_3bar_ticks: float | None
    mae_3bar_ticks: float | None
    horizon_3bar_complete: bool | None
    mfe_6bar_ticks: float | None
    mae_6bar_ticks: float | None
    horizon_6bar_complete: bool | None
    created_at_utc: int
    updated_at_utc: int


@dataclass(frozen=True)
class Bt7hLiveEventClaimResult:
    """Atomic outcome of recording a live BT_7H event and claiming 1st-per-zone outbox."""

    event: Bt7hSignalEventRecord
    claim: Bt7hZoneClaimRecord
    claimed_first_in_zone: bool
    outbox_result: EnqueueAlertResult | None


@dataclass(frozen=True)
class Bt7hHistoricalEventInput:
    """Evaluated historical BT_7H 135m event payload for non-destructive batch upsert."""

    event_id: str
    provider: str
    live_mode: bool
    symbol: str
    contract_id: str
    zone: BT7HZone
    case_type: BT7HCaseType
    curr_135m: OHLCVBar
    bar_135m_close_utc: int
    snapshot: BT7HMtfSnapshot
    updated_at_utc: int
    calculation_version: str | None = None
    mfe_1bar_ticks: float | None = None
    mae_1bar_ticks: float | None = None
    horizon_1bar_complete: bool | None = None
    mfe_3bar_ticks: float | None = None
    mae_3bar_ticks: float | None = None
    horizon_3bar_complete: bool | None = None
    mfe_6bar_ticks: float | None = None
    mae_6bar_ticks: float | None = None
    horizon_6bar_complete: bool | None = None


@dataclass(frozen=True)
class Bt7hHistoricalBatchResult:
    """Summary counts from a transactional historical BT_7H batch upsert."""

    inserted: int
    updated: int
    total: int


class Bt7hWriteAbortedError(RuntimeError):
    """Raised when a historical BT_7H batch write is aborted via stop_event before commit."""


@dataclass(frozen=True)
class Bt7hSignalEventPage:
    """Paginated query result for bt7h_signal_events with total match count."""

    items: list[Bt7hSignalEventRecord]
    total_count: int
    limit: int
    offset: int
    has_more: bool


@dataclass(frozen=True)
class LayoutRecord:
    """Persisted named multi-pane layout configuration."""

    id: str
    name: str
    template_id: str
    panes: list[dict[str, Any]]
    sync_config: dict[str, bool]
    is_default: bool
    created_at_utc: int
    updated_at_utc: int


class DrawingStoreError(Exception):
    """Base domain error raised by SQLite drawing command persistence."""


class RevisionConflictError(DrawingStoreError):
    """Raised when expected_revision does not match persisted scope_revision."""

    def __init__(self, current_revision: int, expected_revision: int) -> None:
        self.current_revision = current_revision
        self.expected_revision = expected_revision
        super().__init__(
            f"Drawing scope revision conflict: expected {expected_revision}, "
            f"current is {current_revision}"
        )


class IdempotencyConflictError(DrawingStoreError):
    """Raised when an idempotency_key is reused with a different request fingerprint."""

    def __init__(self, idempotency_key: str) -> None:
        self.idempotency_key = idempotency_key
        super().__init__(
            f"Idempotency key {idempotency_key!r} already exists with a different payload"
        )


class NothingToUndoError(DrawingStoreError):
    """Raised when undo is requested with no available undo history entry."""


class NothingToRedoError(DrawingStoreError):
    """Raised when redo is requested with no available redo history entry."""


class DrawingConflictError(DrawingStoreError):
    """Raised when creating a drawing with an ID that already exists in scope."""

    def __init__(self, drawing_id: str) -> None:
        self.drawing_id = drawing_id
        super().__init__(f"Drawing {drawing_id!r} already exists in scope")


class DrawingNotFoundError(DrawingStoreError):
    """Raised when updating or deleting a drawing ID absent from scope."""

    def __init__(self, drawing_id: str) -> None:
        self.drawing_id = drawing_id
        super().__init__(f"Drawing {drawing_id!r} not found in scope")


class ScopeLimitError(DrawingStoreError):
    """Raised when a scope would exceed MAX_DRAWINGS_PER_SCOPE."""

    def __init__(self, limit: int, resulting_count: int) -> None:
        self.limit = limit
        self.resulting_count = resulting_count
        super().__init__(
            f"Drawing scope limit exceeded ({resulting_count} > {limit})"
        )


@dataclass(frozen=True)
class DrawingTemplateRecord:
    """Persisted named drawing style/metadata template record."""

    id: str
    name: str
    drawing_type: str
    style: dict[str, Any]
    metadata: dict[str, Any]
    created_at_utc: int
    updated_at_utc: int
    is_default: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize template record to API dictionary shape."""
        return {
            "id": self.id,
            "name": self.name,
            "drawing_type": self.drawing_type,
            "style": dict(self.style),
            "metadata": dict(self.metadata),
            "is_default": self.is_default,
            "created_at_utc": self.created_at_utc,
            "updated_at_utc": self.updated_at_utc,
        }


@dataclass(frozen=True)
class DrawingRecord:
    """Persisted domain-coordinate drawing object."""

    id: str
    revision: int
    type: str
    symbol: str
    contract_id: str | None
    pane_id: str | None
    created_by: Literal["user", "agent"]
    source_bar_refs: list[int]
    coordinates: dict[str, Any]
    style: dict[str, Any]
    metadata: dict[str, Any]
    created_at_utc: int
    updated_at_utc: int


@dataclass(frozen=True)
class DrawingScopeSnapshot:
    """Current persisted drawing state and undo/redo availability for a scope."""

    symbol: str
    contract_id: str | None
    pane_id: str | None
    scope_revision: int
    can_undo: bool
    can_redo: bool
    drawings: list[DrawingRecord]


@dataclass(frozen=True)
class DrawingCommandExecutionResult:
    """Outcome of executing a drawing command, undo, or redo in SQLite."""

    symbol: str
    contract_id: str | None
    pane_id: str | None
    scope_revision: int
    command_type: str
    can_undo: bool
    can_redo: bool
    deduplicated: bool
    changed: bool
    affected_ids: list[str]
    drawings: list[DrawingRecord]


def _subtract_interval(
    pieces: list[tuple[int, int]],
    cut_start: int,
    cut_end: int,
) -> list[tuple[int, int]]:
    if cut_start >= cut_end:
        return pieces
    result: list[tuple[int, int]] = []
    for p_start, p_end in pieces:
        if p_end <= cut_start or p_start >= cut_end:
            result.append((p_start, p_end))
        else:
            if p_start < cut_start:
                result.append((p_start, cut_start))
            if cut_end < p_end:
                result.append((cut_end, p_end))
    return result


def _coalesce_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    valid = sorted((s, e) for s, e in intervals if s < e)
    if not valid:
        return []
    merged: list[tuple[int, int]] = [valid[0]]
    for s, e in valid[1:]:
        prev_s, prev_e = merged[-1]
        if s <= prev_e:
            merged[-1] = (prev_s, max(prev_e, e))
        else:
            merged.append((s, e))
    return merged


def _subtract_intervals_many(
    base: list[tuple[int, int]],
    cutouts: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    remaining = [(s, e) for s, e in base if s < e]
    for c_s, c_e in cutouts:
        if not remaining:
            break
        remaining = _subtract_interval(remaining, c_s, c_e)
    return _coalesce_intervals(remaining)


def _subtract_intervals_fast(
    base: Sequence[tuple[int, int]],
    cutouts: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract cutouts from base in O((N + M) log(N + M)) via coalesced sweep-line."""
    norm_base = _coalesce_intervals([(s, e) for s, e in base if s < e])
    if not norm_base:
        return []
    norm_cuts = _coalesce_intervals([(s, e) for s, e in cutouts if s < e])
    if not norm_cuts:
        return norm_base
    result: list[tuple[int, int]] = []
    j = 0
    n_cuts = len(norm_cuts)
    for b_s, b_e in norm_base:
        cur_s = b_s
        while j < n_cuts and norm_cuts[j][1] <= cur_s:
            j += 1
        k = j
        while k < n_cuts and norm_cuts[k][0] < b_e:
            c_s, c_e = norm_cuts[k]
            if cur_s < c_s:
                result.append((cur_s, c_s))
            if c_e > cur_s:
                cur_s = c_e
            if c_e <= b_e:
                j = k + 1
            if cur_s >= b_e:
                break
            k += 1
        if cur_s < b_e:
            result.append((cur_s, b_e))
    return result


class _IntervalCoverDSU:
    """Coordinate-compressed next-uncovered Union-Find for interval coverage queries."""

    def __init__(self, endpoints: Sequence[int]) -> None:
        self._coords = sorted(set(endpoints))
        self._idx_of = {ts: idx for idx, ts in enumerate(self._coords)}
        m = max(0, len(self._coords) - 1)
        self._parent = list(range(m + 1))

    def _find(self, x: int) -> int:
        parent = self._parent
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:
            nxt = parent[x]
            parent[x] = root
            x = nxt
        return root

    def mark_covered(self, start_ts: int, end_ts: int) -> None:
        if start_ts >= end_ts or not self._coords:
            return
        left = self._idx_of[start_ts]
        right = self._idx_of[end_ts]
        i = self._find(left)
        while i < right:
            nxt = self._find(i + 1)
            self._parent[i] = nxt
            i = nxt

    def is_covered(self, start_ts: int, end_ts: int) -> bool:
        if start_ts >= end_ts or not self._coords:
            return False
        left = self._idx_of[start_ts]
        right = self._idx_of[end_ts]
        return left >= right or self._find(left) >= right


def _spans_cover_bisect(
    spans: list[tuple[int, int]],
    starts: list[int],
    start_ts: int,
    end_ts: int,
) -> bool:
    if start_ts >= end_ts or not spans:
        return False
    idx = bisect.bisect_right(starts, start_ts) - 1
    return idx >= 0 and spans[idx][1] >= end_ts


class SqliteStore:
    """Thread-safe SQLite metadata, coverage, and quarantine store using WAL mode."""

    def __init__(
        self,
        db_path: Path,
        *,
        coordinator: _StoragePublicationCoordinator | None = None,
        arbiter: _SharedExecutorArbiter | None = None,
    ) -> None:
        self._db_path = Path(db_path)
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._coordinator = coordinator or _StoragePublicationCoordinator()
        self._arbiter = arbiter
        self._local_fence_seq = 0
        self._active_repair_lock = threading.RLock()
        self._active_repair_keys: dict[StorageDatasetKey, int] = {}
        self._active_repair_fences: set[int] = set()
        self._in_flight_outbox_ids: set[int] = set()

    def mark_outbox_in_flight(self, outbox_id: int) -> None:
        """Mark an outbox row as actively dispatching under self._lock."""
        with self._lock:
            self._in_flight_outbox_ids.add(int(outbox_id))

    def clear_outbox_in_flight(self, outbox_id: int) -> None:
        """Clear an outbox row from in-flight dispatch tracking under self._lock."""
        with self._lock:
            self._in_flight_outbox_ids.discard(int(outbox_id))

    def _acquire_pending_outbox_for_dispatch_sync(
        self,
        outbox_id: int,
        cancel_flag: threading.Event | None = None,
        claimed_flag: threading.Event | None = None,
    ) -> AlertOutboxRecord | None:
        safe_id = _validate_sqlite_int64(outbox_id, "outbox_id")
        with self._lock:
            if (cancel_flag is not None and cancel_flag.is_set()) or (
                safe_id in self._in_flight_outbox_ids
            ):
                return None
            conn = self._ensure_conn_locked()
            row = conn.execute(
                f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                (safe_id,),
            ).fetchone()
            if row is None or str(row["status"]) != "PENDING":
                return None
            if cancel_flag is not None and cancel_flag.is_set():
                return None
            self._in_flight_outbox_ids.add(safe_id)
            if claimed_flag is not None:
                claimed_flag.set()
            return self._row_to_alert_outbox_record(row)

    async def acquire_pending_outbox_for_dispatch(
        self,
        outbox_id: int,
    ) -> AlertOutboxRecord | None:
        """Atomically verify PENDING status and mark an outbox row in-flight under self._lock."""
        cancel_flag = threading.Event()
        claimed_flag = threading.Event()
        try:
            return await self._run_arbiter(
                self._acquire_pending_outbox_for_dispatch_sync,
                outbox_id,
                cancel_flag,
                claimed_flag,
                op_default_class=PriorityClass.P0,
            )
        except BaseException:
            with self._lock:
                cancel_flag.set()
                if claimed_flag.is_set():
                    self._in_flight_outbox_ids.discard(int(outbox_id))
            raise

    def claim_active_repair(self, key: StorageDatasetKey) -> None:
        """Increment active-repair reference count for key under _active_repair_lock."""
        with self._active_repair_lock:
            self._active_repair_keys[key] = self._active_repair_keys.get(key, 0) + 1

    def register_active_repair_fence(self, fence_seq: int | None) -> None:
        """Register an active repair fence_seq under _active_repair_lock."""
        if fence_seq is None or fence_seq <= 0:
            return
        with self._active_repair_lock:
            self._active_repair_fences.add(int(fence_seq))

    def release_active_repair(
        self,
        key: StorageDatasetKey,
        fence_seq: int | None = None,
    ) -> None:
        """Release active-repair key count and optional fence_seq under _active_repair_lock."""
        with self._active_repair_lock:
            if fence_seq is not None:
                self._active_repair_fences.discard(int(fence_seq))
            cur = self._active_repair_keys.get(key, 0)
            if cur <= 1:
                self._active_repair_keys.pop(key, None)
            else:
                self._active_repair_keys[key] = cur - 1

    def _probe_healthy_sync(self) -> bool:
        try:
            with self._lock:
                conn = self._ensure_conn_locked()
                row = conn.execute("SELECT 1").fetchone()
                return row is not None
        except sqlite3.Error:
            return False

    async def probe_healthy(self) -> bool:
        """Return True iff SQLite responds cleanly to a lightweight SELECT 1 probe."""
        return await run_in_arbiter(
            self._probe_healthy_sync,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def initialize(self) -> None:
        """Open SQLite connection with WAL mode and create required schema tables."""
        with self._lock:
            conn = self._ensure_conn_locked()
            self._backfill_legacy_complete_fence_seq_locked(conn)
            self.prune_coverage_fence_log_sync(cold_startup=False)

    @staticmethod
    def _delete_fence_log_ids_locked(conn: sqlite3.Connection, row_ids: Sequence[int]) -> int:
        if not row_ids:
            return 0
        cur = conn.executemany(
            "DELETE FROM coverage_fence_log WHERE id = ?",
            [(int(rid),) for rid in row_ids],
        )
        return max(0, int(cur.rowcount))

    @staticmethod
    def _backfill_legacy_complete_fence_seq_locked(conn: sqlite3.Connection) -> None:
        """Backfill fence_seq on legacy COMPLETE coverage_intervals rows from coverage_fence_log."""
        has_legacy = conn.execute(
            """
            SELECT 1
            FROM coverage_intervals
            WHERE status = 'COMPLETE' AND fence_seq = 0
            LIMIT 1
            """
        ).fetchone()
        if has_legacy is None:
            return
        started_tx = False
        try:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
                started_tx = True
            conn.execute(
                """
                UPDATE coverage_intervals
                SET fence_seq = COALESCE(
                    (
                        SELECT MAX(fl.fence_seq)
                        FROM coverage_fence_log AS fl
                        WHERE fl.provider = coverage_intervals.provider
                          AND fl.live_mode = coverage_intervals.live_mode
                          AND fl.contract_id = coverage_intervals.contract_id
                          AND fl.timeframe = coverage_intervals.timeframe
                          AND fl.start_ts < coverage_intervals.end_ts
                          AND fl.end_ts > coverage_intervals.start_ts
                    ),
                    0
                )
                WHERE status = 'COMPLETE'
                  AND fence_seq = 0
                  AND EXISTS (
                      SELECT 1
                      FROM coverage_fence_log AS fl
                      WHERE fl.provider = coverage_intervals.provider
                        AND fl.live_mode = coverage_intervals.live_mode
                        AND fl.contract_id = coverage_intervals.contract_id
                        AND fl.timeframe = coverage_intervals.timeframe
                        AND fl.start_ts < coverage_intervals.end_ts
                        AND fl.end_ts > coverage_intervals.start_ts
                  )
                """
            )
            if started_tx:
                conn.commit()
        except BaseException:
            if started_tx and conn.in_transaction:
                conn.rollback()
            raise

    def prune_coverage_fence_log_sync(
        self,
        *,
        retention_sec: int = 86_400,
        max_rows: int = 5_000,
        now_utc: int | None = None,
        cold_startup: bool = False,
    ) -> int:
        """Prune old superseded coverage_fence_log rows in one transaction.

        Strictly preserves active (un-terminated, un-superseded by a full-span
        newer fence) REPAIR_IN_PROGRESS rows, the highest (fence_seq, id) row
        per stream (and thus global MAX(fence_seq)), and when cold_startup=False
        any row not covered by either a full-span newer log entry on the stream
        or the coalesced union of coverage_intervals rows with fence_seq >= row.fence_seq.
        """
        eff_now = self._now_utc() if now_utc is None else int(now_utc)
        eff_retention = max(0, int(retention_sec))
        eff_max_rows = max(1, int(max_rows))
        cutoff_ts = eff_now - eff_retention
        with self._lock:
            conn = self._ensure_conn_locked()
            started_tx = False
            use_savepoint = False
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
                    started_tx = True
                else:
                    conn.execute("SAVEPOINT prune_coverage_fence_log")
                    use_savepoint = True
                all_log_rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, fence_seq, status, created_at_utc
                    FROM coverage_fence_log
                    ORDER BY fence_seq DESC, id DESC
                    """
                ).fetchall()
                if not all_log_rows:
                    if started_tx and conn.in_transaction:
                        conn.rollback()
                    elif use_savepoint and conn.in_transaction:
                        conn.execute("RELEASE SAVEPOINT prune_coverage_fence_log")
                    return 0

                by_stream: dict[tuple[str, int, str, str], list[sqlite3.Row]] = {}
                stream_top_ids: set[int] = set()
                max_row_id = int(all_log_rows[0]["id"])
                for row in all_log_rows:
                    skey = (
                        str(row["provider"]),
                        int(row["live_mode"]),
                        str(row["contract_id"]),
                        str(row["timeframe"]),
                    )
                    if skey not in by_stream:
                        by_stream[skey] = []
                        stream_top_ids.add(int(row["id"]))
                    by_stream[skey].append(row)

                ci_by_stream: dict[tuple[str, int, str, str], list[tuple[int, int, int]]] = {}
                if not cold_startup:
                    ci_rows = conn.execute(
                        """
                        SELECT provider, live_mode, contract_id, timeframe,
                               start_ts, end_ts, fence_seq
                        FROM coverage_intervals
                        WHERE fence_seq > 0 AND start_ts < end_ts
                        """
                    ).fetchall()
                    for ci in ci_rows:
                        c_skey = (
                            str(ci["provider"]),
                            int(ci["live_mode"]),
                            str(ci["contract_id"]),
                            str(ci["timeframe"]),
                        )
                        ci_by_stream.setdefault(c_skey, []).append(
                            (int(ci["start_ts"]), int(ci["end_ts"]), int(ci["fence_seq"]))
                        )

                protected_ids: set[int] = {max_row_id, *stream_top_ids}
                for skey, s_rows in by_stream.items():
                    term_raw_by_seq: dict[int, list[tuple[int, int]]] = {}
                    for r in s_rows:
                        if str(r["status"]) != "REPAIR_IN_PROGRESS":
                            rs = int(r["start_ts"])
                            re_ts = int(r["end_ts"])
                            if rs < re_ts:
                                term_raw_by_seq.setdefault(int(r["fence_seq"]), []).append(
                                    (rs, re_ts)
                                )
                    term_by_seq: dict[int, tuple[list[tuple[int, int]], list[int]]] = {}
                    for seq, raw_spans in term_raw_by_seq.items():
                        coalesced = _coalesce_intervals(raw_spans)
                        term_by_seq[seq] = (coalesced, [s for s, _ in coalesced])

                    s_ci = sorted(
                        ci_by_stream.get(skey, ()), key=lambda item: item[2], reverse=True
                    )
                    endpoints: list[int] = []
                    for r in s_rows:
                        rs = int(r["start_ts"])
                        re_ts = int(r["end_ts"])
                        if rs < re_ts:
                            endpoints.append(rs)
                            endpoints.append(re_ts)
                    for cs, ce, _ in s_ci:
                        if cs < ce:
                            endpoints.append(cs)
                            endpoints.append(ce)
                    higher_log_cover = _IntervalCoverDSU(endpoints)
                    higher_ci_cover = _IntervalCoverDSU(endpoints)
                    ci_ptr = 0

                    # s_rows is already ordered by fence_seq DESC from SQL ORDER BY.
                    idx = 0
                    n_rows = len(s_rows)
                    while idx < n_rows:
                        current_seq = int(s_rows[idx]["fence_seq"])
                        while ci_ptr < len(s_ci) and s_ci[ci_ptr][2] >= current_seq:
                            higher_ci_cover.mark_covered(s_ci[ci_ptr][0], s_ci[ci_ptr][1])
                            ci_ptr += 1

                        group_end = idx + 1
                        while (
                            group_end < n_rows
                            and int(s_rows[group_end]["fence_seq"]) == current_seq
                        ):
                            group_end += 1

                        for g_idx in range(idx, group_end):
                            r = s_rows[g_idx]
                            r_id = int(r["id"])
                            if r_id in protected_ids:
                                continue
                            r_start = int(r["start_ts"])
                            r_end = int(r["end_ts"])
                            has_covering_newer = higher_log_cover.is_covered(r_start, r_end)
                            if str(r["status"]) == "REPAIR_IN_PROGRESS":
                                term_pair = term_by_seq.get(current_seq)
                                has_covering_terminal = (
                                    term_pair is not None
                                    and _spans_cover_bisect(
                                        term_pair[0], term_pair[1], r_start, r_end
                                    )
                                )
                                if not has_covering_terminal and not has_covering_newer:
                                    protected_ids.add(r_id)
                                    continue
                            if not cold_startup and not has_covering_newer and r_start < r_end:
                                if not higher_ci_cover.is_covered(r_start, r_end):
                                    protected_ids.add(r_id)

                        for g_idx in range(idx, group_end):
                            r = s_rows[g_idx]
                            higher_log_cover.mark_covered(
                                int(r["start_ts"]),
                                int(r["end_ts"]),
                            )
                        idx = group_end

                age_delete_ids: list[int] = []
                age_delete_set: set[int] = set()
                for r in all_log_rows:
                    r_id = int(r["id"])
                    if r_id not in protected_ids and int(r["created_at_utc"]) < cutoff_ts:
                        age_delete_ids.append(r_id)
                        age_delete_set.add(r_id)

                cap_delete_ids: list[int] = []
                surviving_after_age = [
                    r for r in all_log_rows if int(r["id"]) not in age_delete_set
                ]
                for r in surviving_after_age[eff_max_rows:]:
                    r_id = int(r["id"])
                    if r_id not in protected_ids:
                        cap_delete_ids.append(r_id)

                total_deleted = 0
                total_deleted += self._delete_fence_log_ids_locked(conn, age_delete_ids)
                total_deleted += self._delete_fence_log_ids_locked(conn, cap_delete_ids)
                if started_tx:
                    conn.commit()
                elif use_savepoint:
                    conn.execute("RELEASE SAVEPOINT prune_coverage_fence_log")
                return total_deleted
            except BaseException:
                if started_tx and conn.in_transaction:
                    conn.rollback()
                elif use_savepoint and conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK TO SAVEPOINT prune_coverage_fence_log")
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("RELEASE SAVEPOINT prune_coverage_fence_log")
                raise

    async def prune_coverage_fence_log(
        self,
        *,
        retention_sec: int = 86_400,
        max_rows: int = 5_000,
        now_utc: int | None = None,
        cold_startup: bool = False,
    ) -> int:
        """Async wrapper around prune_coverage_fence_log_sync via P2 arbiter."""
        return await run_in_arbiter(
            self.prune_coverage_fence_log_sync,
            retention_sec=retention_sec,
            max_rows=max_rows,
            now_utc=now_utc,
            cold_startup=cold_startup,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P2,
        )

    def close(self) -> None:
        """Close the SQLite connection cleanly."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def _run_arbiter[T](
        self,
        func: Callable[..., T],
        *args: Any,
        op_default_class: PriorityClass = PriorityClass.P2,
        **kwargs: Any,
    ) -> T:
        return await run_in_arbiter(
            func,
            *args,
            arbiter=self._arbiter,
            op_default_class=op_default_class,
            **kwargs,
        )

    _BT7H_CLAIMS_SELECT_BY_KEY_SQL = """
        SELECT id, provider, live_mode, contract_id, calculation_version,
               zone_id, claim_group, zone_kind, first_event_id,
               first_bar_135m_time_utc, outbox_id, claimed_at_utc
        FROM bt7h_zone_alert_claims
        WHERE provider = ? AND live_mode = ? AND contract_id = ?
          AND calculation_version = ? AND zone_id = ? AND claim_group = ?
    """
    _BT7H_CLAIMS_SELECT_BY_ID_SQL = """
        SELECT id, provider, live_mode, contract_id, calculation_version,
               zone_id, claim_group, zone_kind, first_event_id,
               first_bar_135m_time_utc, outbox_id, claimed_at_utc
        FROM bt7h_zone_alert_claims
        WHERE id = ?
    """
    _BT7H_EVENTS_MIGRATION_COPY_SQL = """
        INSERT INTO bt7h_signal_events__new (
            id, event_id, provider, live_mode, symbol, contract_id, calculation_version,
            zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
            zone_bot, zone_mid, zone_top, zone_width_ticks,
            bar_135m_time_utc, bar_135m_close_utc,
            session_bucket_version, ny_session_bucket, case_type,
            is_first_in_zone, observed_live, observed_historical,
            outbox_id, quality_flags_json,
            bar_open, bar_high, bar_low, bar_close, bar_volume,
            sweep_depth_ticks, wick_ratio, body_ratio,
            tm_15m_value, tm_15m_dir, tm_15m_dist_ticks, tm_15m_bars_since_flip,
            cci_15m, atr_15m, vol_15m, vol_sma20_15m, vol_ratio_15m,
            bar_15m_dir, source_15m_bar_close_utc,
            tm_45m_value, tm_45m_dir, tm_45m_dist_ticks, tm_45m_bars_since_flip,
            cci_45m, atr_45m, vol_45m, vol_sma20_45m, vol_ratio_45m,
            bar_45m_dir, source_45m_bar_close_utc,
            tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
            cci_135m, atr_135m, vol_135m, vol_sma20_135m, vol_ratio_135m,
            bar_135m_dir, source_135m_bar_close_utc,
            tm_405m_value, tm_405m_dir, tm_405m_dist_ticks, tm_405m_bars_since_flip,
            cci_405m, atr_405m, vol_405m, vol_sma20_405m, vol_ratio_405m,
            bar_405m_dir, source_405m_bar_close_utc,
            mfe_1bar_ticks, mae_1bar_ticks, horizon_1bar_complete,
            mfe_3bar_ticks, mae_3bar_ticks, horizon_3bar_complete,
            mfe_6bar_ticks, mae_6bar_ticks, horizon_6bar_complete,
            created_at_utc, updated_at_utc
        )
        SELECT
            id, event_id, provider, live_mode, symbol, contract_id, calculation_version,
            zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
            zone_bot, zone_mid, zone_top, zone_width_ticks,
            bar_135m_time_utc, bar_135m_close_utc,
            session_bucket_version, ny_session_bucket, case_type,
            is_first_in_zone, observed_live, observed_historical,
            outbox_id, quality_flags_json,
            bar_open, bar_high, bar_low, bar_close, bar_volume,
            sweep_depth_ticks, wick_ratio, body_ratio,
            tm_15m_value, tm_15m_dir, tm_15m_dist_ticks, tm_15m_bars_since_flip,
            cci_15m, atr_15m, vol_15m, vol_sma20_15m, vol_ratio_15m,
            bar_15m_dir, source_15m_bar_close_utc,
            tm_45m_value, tm_45m_dir, tm_45m_dist_ticks, tm_45m_bars_since_flip,
            cci_45m, atr_45m, vol_45m, vol_sma20_45m, vol_ratio_45m,
            bar_45m_dir, source_45m_bar_close_utc,
            tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
            cci_135m, atr_135m, vol_135m, vol_sma20_135m, vol_ratio_135m,
            bar_135m_dir, source_135m_bar_close_utc,
            tm_405m_value, tm_405m_dir, tm_405m_dist_ticks, tm_405m_bars_since_flip,
            cci_405m, atr_405m, vol_405m, vol_sma20_405m, vol_ratio_405m,
            bar_405m_dir, source_405m_bar_close_utc,
            mfe_1bar_ticks, mae_1bar_ticks, horizon_1bar_complete,
            mfe_3bar_ticks, mae_3bar_ticks, horizon_3bar_complete,
            mfe_6bar_ticks, mae_6bar_ticks, horizon_6bar_complete,
            created_at_utc, updated_at_utc
        FROM bt7h_signal_events
    """

    _BT7H_EVENTS_INDEX_SQLS = (
        """
        CREATE INDEX IF NOT EXISTS idx_bt7h_signal_events_lookup
            ON bt7h_signal_events (symbol, contract_id, bar_135m_time_utc DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_bt7h_signal_events_zone
            ON bt7h_signal_events (
                provider, live_mode, contract_id, calculation_version, zone_id
            )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_bt7h_signal_events_outbox_id
            ON bt7h_signal_events (outbox_id)
            WHERE outbox_id IS NOT NULL
        """,
    )

    @staticmethod
    def _bt7h_claims_ddl(table_name: str, *, if_not_exists: bool = False) -> str:
        clause = "IF NOT EXISTS " if if_not_exists else ""
        return f"""
            CREATE TABLE {clause}{table_name} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                claim_group TEXT NOT NULL DEFAULT 'REVERSE' CHECK (
                    claim_group IN ('REVERSE', 'BREAK', 'UNIFIED')
                ),
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                first_event_id TEXT NOT NULL,
                first_bar_135m_time_utc INTEGER NOT NULL,
                outbox_id INTEGER,
                claimed_at_utc INTEGER NOT NULL,
                UNIQUE (provider, live_mode, contract_id, calculation_version, zone_id, claim_group)
            )
        """

    @staticmethod
    def _bt7h_events_ddl(table_name: str, *, if_not_exists: bool = False) -> str:
        clause = "IF NOT EXISTS " if if_not_exists else ""
        return f"""
            CREATE TABLE {clause}{table_name} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                zone_start_time_utc INTEGER NOT NULL,
                zone_activated_at_close_utc INTEGER NOT NULL,
                zone_bot REAL NOT NULL,
                zone_mid REAL NOT NULL,
                zone_top REAL NOT NULL,
                zone_width_ticks REAL NOT NULL,
                bar_135m_time_utc INTEGER NOT NULL,
                bar_135m_close_utc INTEGER NOT NULL,
                session_bucket_version TEXT NOT NULL,
                ny_session_bucket TEXT NOT NULL CHECK (
                    ny_session_bucket IN ('ASIA', 'LONDON', 'NY_RTH', 'NY_PM')
                ),
                case_type TEXT NOT NULL CHECK (
                    case_type IN (
                        'CASE_1_SUPER_REVERSE',
                        'CASE_2_STRONG_REVERSE',
                        'CASE_3_MEDIUM_REVERSE',
                        'CASE_4_WEAK_REVERSE',
                        'CASE_5_POST_BREAK',
                        'CASE_6A_CLOSE_BREAK_INSIDE',
                        'CASE_6B_CLOSE_BREAK_OUTSIDE',
                        'CASE_6_CLOSE_BREAK'
                    )
                ),
                is_first_in_zone INTEGER NOT NULL,
                observed_live INTEGER NOT NULL DEFAULT 0,
                observed_historical INTEGER NOT NULL DEFAULT 0,
                outbox_id INTEGER,
                quality_flags_json TEXT NOT NULL DEFAULT '{{}}',
                bar_open REAL NOT NULL,
                bar_high REAL NOT NULL,
                bar_low REAL NOT NULL,
                bar_close REAL NOT NULL,
                bar_volume REAL NOT NULL,
                sweep_depth_ticks REAL NOT NULL,
                wick_ratio REAL NOT NULL,
                body_ratio REAL NOT NULL,
                tm_15m_value REAL,
                tm_15m_dir TEXT,
                tm_15m_dist_ticks REAL,
                tm_15m_bars_since_flip INTEGER,
                cci_15m REAL,
                atr_15m REAL,
                vol_15m REAL,
                vol_sma20_15m REAL,
                vol_ratio_15m REAL,
                bar_15m_dir TEXT,
                source_15m_bar_close_utc INTEGER,
                tm_45m_value REAL,
                tm_45m_dir TEXT,
                tm_45m_dist_ticks REAL,
                tm_45m_bars_since_flip INTEGER,
                cci_45m REAL,
                atr_45m REAL,
                vol_45m REAL,
                vol_sma20_45m REAL,
                vol_ratio_45m REAL,
                bar_45m_dir TEXT,
                source_45m_bar_close_utc INTEGER,
                tm_135m_value REAL,
                tm_135m_dir TEXT,
                tm_135m_dist_ticks REAL,
                tm_135m_bars_since_flip INTEGER,
                cci_135m REAL,
                atr_135m REAL,
                vol_135m REAL,
                vol_sma20_135m REAL,
                vol_ratio_135m REAL,
                bar_135m_dir TEXT,
                source_135m_bar_close_utc INTEGER,
                tm_405m_value REAL,
                tm_405m_dir TEXT,
                tm_405m_dist_ticks REAL,
                tm_405m_bars_since_flip INTEGER,
                cci_405m REAL,
                atr_405m REAL,
                vol_405m REAL,
                vol_sma20_405m REAL,
                vol_ratio_405m REAL,
                bar_405m_dir TEXT,
                source_405m_bar_close_utc INTEGER,
                mfe_1bar_ticks REAL,
                mae_1bar_ticks REAL,
                horizon_1bar_complete INTEGER,
                mfe_3bar_ticks REAL,
                mae_3bar_ticks REAL,
                horizon_3bar_complete INTEGER,
                mfe_6bar_ticks REAL,
                mae_6bar_ticks REAL,
                horizon_6bar_complete INTEGER,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE (
                    provider,
                    live_mode,
                    contract_id,
                    calculation_version,
                    zone_id,
                    bar_135m_time_utc
                )
            )
        """

    @staticmethod
    def _inspect_bt7h_schema_locked(conn: sqlite3.Connection) -> tuple[bool, bool]:
        """Return (needs_claims_migration, needs_events_migration) for BT_7H tables."""
        claims_cols = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(bt7h_zone_alert_claims)").fetchall()
        }
        claims_unique_has_group = False
        has_blocking_legacy_unique = False
        for idx_row in conn.execute("PRAGMA index_list(bt7h_zone_alert_claims)").fetchall():
            if int(idx_row["unique"]) == 1:
                is_partial = int(idx_row["partial"]) != 0
                escaped_idx = str(idx_row["name"]).replace('"', '""')
                idx_cols = [
                    str(col_row["name"])
                    for col_row in conn.execute(f'PRAGMA index_info("{escaped_idx}")').fetchall()
                    if col_row["name"] is not None
                ]
                idx_col_set = frozenset(idx_cols)
                if (
                    not is_partial
                    and len(idx_cols) == 6
                    and idx_col_set == _BT7H_CLAIMS_6COL_SET
                ):
                    claims_unique_has_group = True
                elif idx_col_set and idx_col_set.issubset(_BT7H_CLAIMS_5COL_SET):
                    has_blocking_legacy_unique = True
        claims_ddl_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'bt7h_zone_alert_claims'"
        ).fetchone()
        claims_ddl = (
            str(claims_ddl_row["sql"])
            if claims_ddl_row is not None and claims_ddl_row["sql"] is not None
            else ""
        )
        claims_ddl_has_unified = "'UNIFIED'" in claims_ddl
        needs_claims_migration = (
            ("claim_group" not in claims_cols)
            or (not claims_unique_has_group)
            or has_blocking_legacy_unique
            or (not claims_ddl_has_unified)
        )

        events_ddl_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'bt7h_signal_events'"
        ).fetchone()
        events_ddl = (
            str(events_ddl_row["sql"])
            if events_ddl_row is not None and events_ddl_row["sql"] is not None
            else ""
        )
        needs_events_migration = (
            "'CASE_5_POST_BREAK'" not in events_ddl
            or "'CASE_6_CLOSE_BREAK'" not in events_ddl
            or "'CASE_6A_CLOSE_BREAK_INSIDE'" not in events_ddl
            or "'CASE_6B_CLOSE_BREAK_OUTSIDE'" not in events_ddl
        )
        return needs_claims_migration, needs_events_migration

    def _migrate_bt7h_tables_locked(self, conn: sqlite3.Connection) -> None:
        """Atomically migrate legacy BT_7H claims & events schemas in-place if needed."""
        needs_claims, needs_events = self._inspect_bt7h_schema_locked(conn)
        if not needs_claims and not needs_events:
            return

        try:
            conn.execute("BEGIN IMMEDIATE")
            needs_claims, needs_events = self._inspect_bt7h_schema_locked(conn)
            if not needs_claims and not needs_events:
                conn.commit()
                return

            if needs_claims:
                existing_claims_cols = {
                    str(row["name"])
                    for row in conn.execute("PRAGMA table_info(bt7h_zone_alert_claims)").fetchall()
                }
                conn.execute("DROP TABLE IF EXISTS bt7h_zone_alert_claims__new")
                conn.execute(self._bt7h_claims_ddl("bt7h_zone_alert_claims__new"))
                if "claim_group" in existing_claims_cols:
                    conn.execute(
                        """
                        INSERT INTO bt7h_zone_alert_claims__new (
                            id, provider, live_mode, contract_id, calculation_version,
                            zone_id, claim_group, zone_kind, first_event_id,
                            first_bar_135m_time_utc, outbox_id, claimed_at_utc
                        )
                        SELECT
                            id, provider, live_mode, contract_id, calculation_version,
                            zone_id, claim_group, zone_kind, first_event_id,
                            first_bar_135m_time_utc, outbox_id, claimed_at_utc
                        FROM bt7h_zone_alert_claims
                        """
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO bt7h_zone_alert_claims__new (
                            id, provider, live_mode, contract_id, calculation_version,
                            zone_id, claim_group, zone_kind, first_event_id,
                            first_bar_135m_time_utc, outbox_id, claimed_at_utc
                        )
                        SELECT
                            id, provider, live_mode, contract_id, calculation_version,
                            zone_id, 'REVERSE', zone_kind, first_event_id,
                            first_bar_135m_time_utc, outbox_id, claimed_at_utc
                        FROM bt7h_zone_alert_claims
                        """
                    )
                conn.execute("DROP TABLE bt7h_zone_alert_claims")
                conn.execute(
                    "ALTER TABLE bt7h_zone_alert_claims__new RENAME TO bt7h_zone_alert_claims"
                )

            if needs_events:
                conn.execute("DROP TABLE IF EXISTS bt7h_signal_events__new")
                conn.execute(self._bt7h_events_ddl("bt7h_signal_events__new"))
                conn.execute(self._BT7H_EVENTS_MIGRATION_COPY_SQL)
                conn.execute("DROP TABLE bt7h_signal_events")
                conn.execute("ALTER TABLE bt7h_signal_events__new RENAME TO bt7h_signal_events")
                for idx_sql in self._BT7H_EVENTS_INDEX_SQLS:
                    conn.execute(idx_sql)

            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise

    @staticmethod
    def _migrate_drawing_templates_locked(conn: sqlite3.Connection) -> None:
        """Idempotently add is_default column and partial unique index on drawing_templates."""
        try:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            cols = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(drawing_templates)").fetchall()
            }
            if "is_default" not in cols:
                conn.execute(
                    "ALTER TABLE drawing_templates ADD COLUMN is_default INTEGER NOT NULL DEFAULT 0"
                )
            conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_drawing_templates_single_default
                    ON drawing_templates (drawing_type) WHERE is_default = 1
                """
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise

    @staticmethod
    def _ensure_hub_restriction_state_locked(conn: sqlite3.Connection) -> None:
        """Seed CLEAN(0, 0) once on fresh DB or pre-v6.1 migration; never auto-heal deleted rows."""
        table_exists = (
            conn.execute(
                "SELECT 1 FROM sqlite_master "
                "WHERE type = 'table' AND name = 'hub_restriction_state'"
            ).fetchone()
            is not None
        )
        migrated_row = conn.execute(
            "SELECT 1 FROM user_preferences WHERE key = ?",
            (HUB_RESTRICTION_MIGRATION_KEY,),
        ).fetchone()
        if table_exists or migrated_row is not None:
            return

        now_ts = int(datetime.now(UTC).timestamp())
        conn.execute("PRAGMA synchronous = FULL")
        try:
            conn.execute("BEGIN IMMEDIATE")
            table_exists = (
                conn.execute(
                    "SELECT 1 FROM sqlite_master "
                    "WHERE type = 'table' AND name = 'hub_restriction_state'"
                ).fetchone()
                is not None
            )
            migrated_row = conn.execute(
                "SELECT 1 FROM user_preferences WHERE key = ?",
                (HUB_RESTRICTION_MIGRATION_KEY,),
            ).fetchone()
            if table_exists or migrated_row is not None:
                conn.commit()
                return
            conn.execute(
                """
                CREATE TABLE hub_restriction_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    kind TEXT NOT NULL CHECK (kind IN ('CLEAN', 'PENDING', 'HOLD')),
                    duration_sec INTEGER NOT NULL CHECK (duration_sec >= 0),
                    paused INTEGER NOT NULL CHECK (paused IN (0, 1)),
                    reason TEXT NOT NULL DEFAULT '',
                    updated_at_utc INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                INSERT INTO hub_restriction_state (
                    id, kind, duration_sec, paused, reason, updated_at_utc
                ) VALUES (1, 'CLEAN', 0, 0, '', ?)
                """,
                (now_ts,),
            )
            conn.execute(
                """
                INSERT INTO user_preferences (key, value_json, updated_at_utc)
                VALUES (?, ?, ?)
                """,
                (HUB_RESTRICTION_MIGRATION_KEY, '{"seeded": true}', now_ts),
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("PRAGMA synchronous = NORMAL")

    @staticmethod
    def _migrate_coverage_fence_columns_locked(conn: sqlite3.Connection) -> None:
        cols = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(coverage_intervals)").fetchall()
        }
        if "fence_seq" not in cols:
            conn.execute(
                "ALTER TABLE coverage_intervals ADD COLUMN fence_seq INTEGER NOT NULL DEFAULT 0"
            )
        if "repair_reason" not in cols:
            conn.execute(
                "ALTER TABLE coverage_intervals ADD COLUMN repair_reason TEXT NOT NULL DEFAULT ''"
            )
        conn.commit()
        SqliteStore._backfill_legacy_complete_fence_seq_locked(conn)

    def _seed_fence_seq_locked(self, conn: sqlite3.Connection) -> None:
        row_ci = conn.execute(
            "SELECT COALESCE(MAX(fence_seq), 0) AS max_seq FROM coverage_intervals"
        ).fetchone()
        row_fl = conn.execute(
            "SELECT COALESCE(MAX(fence_seq), 0) AS max_seq FROM coverage_fence_log"
        ).fetchone()
        max_seq = max(
            int(row_ci["max_seq"]) if row_ci is not None else 0,
            int(row_fl["max_seq"]) if row_fl is not None else 0,
        )
        self._local_fence_seq = max(self._local_fence_seq, max_seq)
        if self._coordinator is not None:
            self._coordinator.seed_quality_fence_seq(max_seq)

    def _ensure_conn_locked(self) -> sqlite3.Connection:
        if self._conn is not None:
            return self._conn
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self._db_path), timeout=5.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            wal_deadline = time.monotonic() + 5.0
            while True:
                try:
                    mode_row = conn.execute("PRAGMA journal_mode").fetchone()
                    cur_mode = str(mode_row[0]).strip().lower() if mode_row else ""
                    if cur_mode != "wal":
                        conn.execute("PRAGMA journal_mode=WAL")
                    break
                except sqlite3.OperationalError as exc:
                    msg = str(exc).lower()
                    if ("locked" in msg or "busy" in msg) and time.monotonic() < wal_deadline:
                        time.sleep(0.02)
                        continue
                    raise
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS datasets (
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    root_symbol TEXT,
                    parquet_rel_path TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    min_bar_time INTEGER,
                    max_bar_time INTEGER,
                    last_closed_bar_time INTEGER,
                    updated_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (provider, live_mode, contract_id, timeframe)
                );

                CREATE TABLE IF NOT EXISTS coverage_intervals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    start_ts INTEGER NOT NULL,
                    end_ts INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    quarantined_count INTEGER NOT NULL DEFAULT 0,
                    truncated INTEGER NOT NULL DEFAULT 0,
                    provider_gap INTEGER NOT NULL DEFAULT 0,
                    updated_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_coverage_key
                    ON coverage_intervals (provider, live_mode, contract_id, timeframe, start_ts);

                CREATE TABLE IF NOT EXISTS coverage_fence_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    start_ts INTEGER NOT NULL,
                    end_ts INTEGER NOT NULL,
                    fence_seq INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_coverage_fence_key
                    ON coverage_fence_log (provider, live_mode, contract_id, timeframe, fence_seq);

                CREATE TABLE IF NOT EXISTS data_quality_issues (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    bar_time INTEGER,
                    interval_start INTEGER,
                    interval_end INTEGER,
                    issue_code TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_quality_key
                    ON data_quality_issues (
                        provider, live_mode, contract_id, timeframe, created_at_utc
                    );

                CREATE TABLE IF NOT EXISTS feed_watermarks (
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    last_closed_bar_time INTEGER NOT NULL,
                    updated_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (provider, live_mode, contract_id, timeframe)
                );

                CREATE TABLE IF NOT EXISTS startup_pending_fences (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    start_ts INTEGER NOT NULL,
                    end_ts INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_startup_pending_fences_key
                    ON startup_pending_fences (
                        provider, live_mode, contract_id, timeframe, start_ts
                    );

                CREATE TABLE IF NOT EXISTS alert_outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    strategy_id TEXT NOT NULL,
                    strategy_version TEXT NOT NULL,
                    live_mode INTEGER NOT NULL,
                    contract_id TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    bar_time INTEGER NOT NULL,
                    direction TEXT NOT NULL,
                    alert_kind TEXT NOT NULL DEFAULT 'ENTRY',
                    payload_text TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (
                        status IN ('PENDING', 'DELIVERED', 'EXPIRED', 'FAILED')
                    ),
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 4,
                    created_at_utc INTEGER NOT NULL,
                    expires_at_utc INTEGER NOT NULL,
                    next_attempt_at_utc INTEGER NOT NULL,
                    delivered_at_utc INTEGER,
                    updated_at_utc INTEGER NOT NULL,
                    last_error TEXT,
                    UNIQUE (
                        strategy_id,
                        strategy_version,
                        live_mode,
                        contract_id,
                        timeframe,
                        bar_time,
                        direction
                    )
                );

                CREATE INDEX IF NOT EXISTS idx_alert_outbox_status_next
                    ON alert_outbox (status, next_attempt_at_utc, id);

                CREATE TABLE IF NOT EXISTS layouts (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    template_id TEXT NOT NULL,
                    panes_json TEXT NOT NULL,
                    sync_config_json TEXT NOT NULL,
                    is_default INTEGER NOT NULL DEFAULT 0,
                    created_at_utc INTEGER NOT NULL,
                    updated_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_layouts_default_created
                    ON layouts (is_default DESC, created_at_utc ASC, id ASC);

                CREATE TABLE IF NOT EXISTS drawing_scopes (
                    symbol TEXT NOT NULL,
                    contract_id TEXT NOT NULL,
                    pane_id TEXT NOT NULL,
                    scope_revision INTEGER NOT NULL DEFAULT 0,
                    undo_cursor INTEGER NOT NULL DEFAULT 0,
                    max_seq INTEGER NOT NULL DEFAULT 0,
                    updated_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (symbol, contract_id, pane_id)
                );

                CREATE TABLE IF NOT EXISTS drawings (
                    symbol TEXT NOT NULL,
                    contract_id TEXT NOT NULL,
                    pane_id TEXT NOT NULL,
                    id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    drawing_type TEXT NOT NULL,
                    created_by TEXT NOT NULL CHECK (created_by IN ('user', 'agent')),
                    source_bar_refs_json TEXT NOT NULL,
                    coordinates_json TEXT NOT NULL,
                    style_json TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL,
                    updated_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (symbol, contract_id, pane_id, id)
                );

                CREATE INDEX IF NOT EXISTS idx_drawings_scope_created
                    ON drawings (symbol, contract_id, pane_id, created_at_utc ASC, id ASC);

                CREATE TABLE IF NOT EXISTS drawing_history (
                    symbol TEXT NOT NULL,
                    contract_id TEXT NOT NULL,
                    pane_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    command_type TEXT NOT NULL,
                    actor TEXT NOT NULL CHECK (actor IN ('user', 'agent')),
                    before_json TEXT NOT NULL,
                    after_json TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (symbol, contract_id, pane_id, seq)
                );

                CREATE TABLE IF NOT EXISTS drawing_idempotency (
                    symbol TEXT NOT NULL,
                    contract_id TEXT NOT NULL,
                    pane_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    request_fingerprint TEXT NOT NULL,
                    applied_revision INTEGER NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (symbol, contract_id, pane_id, idempotency_key)
                );

                CREATE TABLE IF NOT EXISTS drawing_templates (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    drawing_type TEXT NOT NULL,
                    style_json TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    is_default INTEGER NOT NULL DEFAULT 0,
                    created_at_utc INTEGER NOT NULL,
                    updated_at_utc INTEGER NOT NULL,
                    UNIQUE(drawing_type, name)
                );

                CREATE INDEX IF NOT EXISTS idx_drawing_templates_type_name
                    ON drawing_templates (drawing_type ASC, name ASC);

                CREATE TABLE IF NOT EXISTS user_preferences (
                    key TEXT PRIMARY KEY,
                    value_json TEXT NOT NULL,
                    updated_at_utc INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS chart_setting_templates (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL UNIQUE,
                    settings_json TEXT NOT NULL,
                    created_at_utc INTEGER NOT NULL,
                    updated_at_utc INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_chart_setting_templates_name
                    ON chart_setting_templates (name ASC);

                CREATE TABLE IF NOT EXISTS agent_indicators (
                    workspace_id TEXT NOT NULL,
                    pane_id TEXT NOT NULL,
                    indicator_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    tier TEXT NOT NULL,
                    spec_digest TEXT NOT NULL,
                    confirmation_timing TEXT NOT NULL,
                    repaint_allowed INTEGER NOT NULL,
                    rule_spec_json TEXT,
                    code TEXT,
                    params_json TEXT NOT NULL,
                    cached_outputs_json TEXT NOT NULL,
                    scope_json TEXT NOT NULL,
                    resolved_contract_id TEXT,
                    applied_at_utc INTEGER NOT NULL,
                    PRIMARY KEY (workspace_id, pane_id, indicator_id)
                );

                CREATE INDEX IF NOT EXISTS idx_agent_indicators_ws
                    ON agent_indicators (workspace_id ASC, pane_id ASC, applied_at_utc ASC);

                {self._bt7h_claims_ddl("bt7h_zone_alert_claims", if_not_exists=True)};

                {self._bt7h_events_ddl("bt7h_signal_events", if_not_exists=True)};

                {"; ".join(self._BT7H_EVENTS_INDEX_SQLS)};
                """
            )
            conn.commit()
            self._migrate_bt7h_tables_locked(conn)
            self._migrate_drawing_templates_locked(conn)
            self._migrate_coverage_fence_columns_locked(conn)
            self._ensure_hub_restriction_state_locked(conn)
            self._seed_fence_seq_locked(conn)
        except BaseException:
            conn.close()
            raise
        self._conn = conn
        return conn

    @staticmethod
    def _now_utc() -> int:
        return int(datetime.now(UTC).timestamp())

    @staticmethod
    def _key_params(key: StorageDatasetKey) -> tuple[str, int, str, str]:
        return (key.provider, int(key.live_mode), key.contract_id, key.timeframe)

    def _upsert_dataset_metadata_sync(
        self,
        key: StorageDatasetKey,
        *,
        root_symbol: str | None,
        parquet_rel_path: str,
        row_count: int,
        min_bar_time: int | None,
        max_bar_time: int | None,
        last_closed_bar_time: int | None,
    ) -> None:
        now_ts = self._now_utc()
        with self._lock:
            conn = self._ensure_conn_locked()
            conn.execute(
                """
                INSERT INTO datasets (
                    provider, live_mode, contract_id, timeframe,
                    root_symbol, parquet_rel_path, row_count,
                    min_bar_time, max_bar_time, last_closed_bar_time, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (provider, live_mode, contract_id, timeframe) DO UPDATE SET
                    root_symbol = COALESCE(excluded.root_symbol, datasets.root_symbol),
                    parquet_rel_path = excluded.parquet_rel_path,
                    row_count = excluded.row_count,
                    min_bar_time = excluded.min_bar_time,
                    max_bar_time = excluded.max_bar_time,
                    last_closed_bar_time = excluded.last_closed_bar_time,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    *self._key_params(key),
                    root_symbol,
                    parquet_rel_path,
                    row_count,
                    min_bar_time,
                    max_bar_time,
                    last_closed_bar_time,
                    now_ts,
                ),
            )
            conn.commit()

    async def upsert_dataset_metadata(
        self,
        key: StorageDatasetKey,
        *,
        root_symbol: str | None,
        parquet_rel_path: str,
        row_count: int,
        min_bar_time: int | None,
        max_bar_time: int | None,
        last_closed_bar_time: int | None,
    ) -> None:
        """Insert or update Parquet dataset summary metadata."""
        await run_in_arbiter(
            self._upsert_dataset_metadata_sync,
            key,
            root_symbol=root_symbol,
            parquet_rel_path=parquet_rel_path,
            row_count=row_count,
            min_bar_time=min_bar_time,
            max_bar_time=max_bar_time,
            last_closed_bar_time=last_closed_bar_time,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _get_dataset_metadata_sync(self, key: StorageDatasetKey) -> dict[str, Any] | None:
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe,
                       root_symbol, parquet_rel_path, row_count,
                       min_bar_time, max_bar_time, last_closed_bar_time, updated_at_utc
                FROM datasets
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                """,
                self._key_params(key),
            ).fetchone()
            if row is None:
                return None
            return {
                "provider": row["provider"],
                "live_mode": bool(row["live_mode"]),
                "contract_id": row["contract_id"],
                "timeframe": row["timeframe"],
                "root_symbol": row["root_symbol"],
                "parquet_rel_path": row["parquet_rel_path"],
                "row_count": int(row["row_count"]),
                "min_bar_time": row["min_bar_time"],
                "max_bar_time": row["max_bar_time"],
                "last_closed_bar_time": row["last_closed_bar_time"],
                "updated_at_utc": int(row["updated_at_utc"]),
            }

    async def get_dataset_metadata(self, key: StorageDatasetKey) -> dict[str, Any] | None:
        """Fetch dataset summary metadata for a StorageDatasetKey, or None if absent."""
        return await run_in_arbiter(
            self._get_dataset_metadata_sync,
            key,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _list_dataset_metadata_sync(self) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe, root_symbol,
                       parquet_rel_path, row_count, min_bar_time, max_bar_time,
                       last_closed_bar_time, updated_at_utc
                FROM datasets
                ORDER BY provider ASC, live_mode ASC, contract_id ASC, timeframe ASC
                """
            ).fetchall()
            return [
                {
                    "provider": str(row["provider"]),
                    "live_mode": bool(row["live_mode"]),
                    "contract_id": str(row["contract_id"]),
                    "timeframe": str(row["timeframe"]),
                    "root_symbol": row["root_symbol"],
                    "parquet_rel_path": str(row["parquet_rel_path"]),
                    "row_count": int(row["row_count"]),
                    "min_bar_time": row["min_bar_time"],
                    "max_bar_time": row["max_bar_time"],
                    "last_closed_bar_time": row["last_closed_bar_time"],
                    "updated_at_utc": int(row["updated_at_utc"]),
                }
                for row in rows
            ]

    async def list_dataset_metadata(self) -> list[dict[str, Any]]:
        """List all persisted dataset metadata rows."""
        return await run_in_arbiter(
            self._list_dataset_metadata_sync,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _list_coverage_stream_keys_sync(self) -> list[StorageDatasetKey]:
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT DISTINCT provider, live_mode, contract_id, timeframe
                FROM coverage_intervals
                ORDER BY provider ASC, live_mode ASC, contract_id ASC, timeframe ASC
                """
            ).fetchall()
            return [
                StorageDatasetKey(
                    str(row["provider"]),
                    bool(row["live_mode"]),
                    str(row["contract_id"]),
                    str(row["timeframe"]),
                )
                for row in rows
            ]

    async def list_coverage_stream_keys(self) -> list[StorageDatasetKey]:
        """List distinct StorageDatasetKeys present in coverage_intervals."""
        return await run_in_arbiter(
            self._list_coverage_stream_keys_sync,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    @staticmethod
    def _trim_non_complete_rows_locked(
        conn: sqlite3.Connection,
        key_params: tuple[str, int, str, str],
        non_complete_rows: list[sqlite3.Row],
        cutouts: Sequence[tuple[int, int]],
        now_ts: int,
    ) -> None:
        valid_cutouts = _coalesce_intervals([(c_s, c_e) for c_s, c_e in cutouts if c_s < c_e])
        if not valid_cutouts or not non_complete_rows:
            return
        cutout_ends = [c_e for _, c_e in valid_cutouts]
        n_cuts = len(valid_cutouts)
        for row in non_complete_rows:
            orig_s = int(row["start_ts"])
            orig_e = int(row["end_ts"])
            idx = bisect.bisect_right(cutout_ends, orig_s)
            if idx >= n_cuts or valid_cutouts[idx][0] >= orig_e:
                continue
            rem: list[tuple[int, int]] = []
            cur_s = orig_s
            while idx < n_cuts and valid_cutouts[idx][0] < orig_e:
                c_s, c_e = valid_cutouts[idx]
                if cur_s < c_s:
                    rem.append((cur_s, c_s))
                if c_e > cur_s:
                    cur_s = c_e
                if cur_s >= orig_e:
                    break
                idx += 1
            if cur_s < orig_e:
                rem.append((cur_s, orig_e))
            if not rem:
                conn.execute("DELETE FROM coverage_intervals WHERE id = ?", (row["id"],))
            elif len(rem) == 1:
                if rem[0] != (orig_s, orig_e):
                    conn.execute(
                        """
                        UPDATE coverage_intervals
                        SET start_ts = ?, end_ts = ?, updated_at_utc = ?
                        WHERE id = ?
                        """,
                        (rem[0][0], rem[0][1], now_ts, row["id"]),
                    )
            else:
                conn.execute("DELETE FROM coverage_intervals WHERE id = ?", (row["id"],))
                row_keys = set(row.keys())
                row_fence_seq = int(row["fence_seq"]) if "fence_seq" in row_keys else 0
                row_reason = str(row["repair_reason"]) if "repair_reason" in row_keys else ""
                for r_s, r_e in rem:
                    conn.execute(
                        """
                        INSERT INTO coverage_intervals (
                            provider, live_mode, contract_id, timeframe,
                            start_ts, end_ts, status, quarantined_count,
                            truncated, provider_gap, updated_at_utc,
                            fence_seq, repair_reason
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            *key_params,
                            r_s,
                            r_e,
                            row["status"],
                            int(row["quarantined_count"]),
                            int(row["truncated"]),
                            int(row["provider_gap"]),
                            now_ts,
                            row_fence_seq,
                            row_reason,
                        ),
                    )

    def _record_coverage_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        status: CoverageStatus,
        quarantined_count: int = 0,
        truncated: bool = False,
        provider_gap: bool = False,
        heal_existing: bool = False,
        skip_if_complete: bool = False,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        fence_seq: int = 0,
        repair_reason: str = "",
        repair_fence_seq: int | None = None,
        clear_provider_gaps: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
        require_source_complete_key: StorageDatasetKey | None = None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None = None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        out_mutated_spans: list[tuple[int, int]] | None = None,
    ) -> None:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock:
            self._record_coverage_sync_body(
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
                fence_seq=fence_seq,
                repair_reason=repair_reason,
                repair_fence_seq=repair_fence_seq,
                clear_provider_gaps=clear_provider_gaps,
                commit_fence_guard=commit_fence_guard,
                require_source_complete_key=require_source_complete_key,
                require_source_snapshot=require_source_snapshot,
                require_1m_verified_ancient=require_1m_verified_ancient,
                require_1m_full_cover=require_1m_full_cover,
                forbid_source_complete_key=forbid_source_complete_key,
                out_mutated_spans=out_mutated_spans,
            )

    def _capture_coverage_snapshot_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> tuple[int, int]:
        max_seq = self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)
        row_upd = conn.execute(
            """
            SELECT COALESCE(MAX(updated_at_utc), 0) AS max_upd
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND start_ts < ? AND end_ts > ?
            """,
            (*self._key_params(key), end_ts, start_ts),
        ).fetchone()
        max_upd = int(row_upd["max_upd"]) if row_upd is not None else 0
        return (max_seq, max_upd)

    def capture_coverage_snapshot_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> tuple[int, int]:
        """Return (max_fence_seq, max_updated_at_utc) overlapping [start_ts, end_ts)."""
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._capture_coverage_snapshot_locked(conn, key, start_ts, end_ts)

    async def capture_coverage_snapshot(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> tuple[int, int]:
        """Async wrapper for capture_coverage_snapshot_sync."""
        return await run_in_arbiter(
            self.capture_coverage_snapshot_sync,
            key,
            start_ts,
            end_ts,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _verify_1m_ancient_for_span_locked(
        self,
        conn: sqlite3.Connection,
        key_1m: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        recent_cutoff: int,
        require_pgap: bool,
        require_full_cover: bool = True,
    ) -> bool:
        rows = conn.execute(
            """
            SELECT start_ts, end_ts, status, truncated
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND start_ts < ? AND end_ts > ?
            """,
            (*self._key_params(key_1m), end_ts, start_ts),
        ).fetchall()
        has_verified_ancient_pgap = False
        covered_spans: list[tuple[int, int]] = []
        for row in rows:
            st = str(row["status"])
            r_s = int(row["start_ts"])
            r_e = int(row["end_ts"])
            if st in ("CORRUPTED", "TRUNCATED"):
                return False
            if st == "PROVIDER_GAP":
                if int(row["truncated"]) != 0 or r_e > recent_cutoff:
                    return False
                has_verified_ancient_pgap = True
                if r_s < r_e:
                    covered_spans.append((r_s, r_e))
            elif st == "COMPLETE" and r_s < r_e:
                covered_spans.append((r_s, r_e))
        if require_pgap and not has_verified_ancient_pgap:
            return False
        if (
            require_full_cover
            and start_ts < end_ts
            and _subtract_intervals_many(
                [(start_ts, end_ts)], _coalesce_intervals(covered_spans)
            )
        ):
            return False
        return True

    def is_span_provider_gap_only_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> bool:
        """Return True iff key has PROVIDER_GAP covering [start_ts, end_ts) and no other status."""
        if start_ts >= end_ts:
            return False
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT start_ts, end_ts, status
                FROM coverage_intervals
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                  AND start_ts < ? AND end_ts > ?
                """,
                (*self._key_params(key), end_ts, start_ts),
            ).fetchall()
            pgap_spans: list[tuple[int, int]] = []
            for row in rows:
                if str(row["status"]) != "PROVIDER_GAP":
                    return False
                r_s = int(row["start_ts"])
                r_e = int(row["end_ts"])
                if r_s < r_e:
                    pgap_spans.append((r_s, r_e))
            return bool(pgap_spans) and not _subtract_intervals_many(
                [(start_ts, end_ts)], _coalesce_intervals(pgap_spans)
            )

    def filter_provider_gap_only_spans_sync(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        """Return the subset of spans strictly covered by PROVIDER_GAP with no other status."""
        clean_spans = [(int(s), int(e)) for s, e in spans if int(s) < int(e)]
        if not clean_spans:
            return []
        min_s = min(s for s, _ in clean_spans)
        max_e = max(e for _, e in clean_spans)
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT start_ts, end_ts, status
                FROM coverage_intervals
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                  AND start_ts < ? AND end_ts > ?
                """,
                (*self._key_params(key), max_e, min_s),
            ).fetchall()
        pgap_raw: list[tuple[int, int]] = []
        non_pgap_raw: list[tuple[int, int]] = []
        for row in rows:
            r_s = int(row["start_ts"])
            r_e = int(row["end_ts"])
            if r_s >= r_e:
                continue
            if str(row["status"]) == "PROVIDER_GAP":
                pgap_raw.append((r_s, r_e))
            else:
                non_pgap_raw.append((r_s, r_e))
        coalesced_pgap = _coalesce_intervals(pgap_raw)
        if not coalesced_pgap:
            return []
        coalesced_non_pgap = _coalesce_intervals(non_pgap_raw)
        pgap_starts = [s for s, _ in coalesced_pgap]
        non_pgap_ends = [e for _, e in coalesced_non_pgap]
        n_non_pgap = len(coalesced_non_pgap)

        verified: list[tuple[int, int]] = []
        for s, e in clean_spans:
            if n_non_pgap:
                non_idx = bisect.bisect_right(non_pgap_ends, s)
                if non_idx < n_non_pgap and coalesced_non_pgap[non_idx][0] < e:
                    continue
            pgap_idx = bisect.bisect_right(pgap_starts, s) - 1
            if pgap_idx >= 0 and coalesced_pgap[pgap_idx][1] >= e:
                verified.append((s, e))
        return verified

    async def filter_provider_gap_only_spans(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        """Async wrapper returning strictly PROVIDER_GAP-only spans for key."""
        return await run_in_arbiter(
            self.filter_provider_gap_only_spans_sync,
            key,
            list(spans),
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _verify_repair_guards_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        status: CoverageStatus,
        repair_fence_seq: int | None,
        commit_fence_guard: Callable[[], bool] | None,
        require_source_complete_key: StorageDatasetKey | None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
    ) -> None:
        if repair_fence_seq is not None:
            max_seq = self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)
            if max_seq > repair_fence_seq:
                raise PairedRepairAbortedError(
                    f"Repair fence {repair_fence_seq} superseded by {max_seq} for {key}"
                )
        if commit_fence_guard is not None and not commit_fence_guard():
            raise PairedRepairAbortedError(
                f"Commit fence guard rejected coverage write for {key}"
            )
        if require_source_complete_key is not None and start_ts < end_ts:
            src_verified = self._get_verified_complete_spans_locked(
                conn, require_source_complete_key
            )
            if _subtract_intervals_many([(start_ts, end_ts)], src_verified):
                raise PairedRepairAbortedError(
                    f"Source coverage {require_source_complete_key} is not "
                    f"verified COMPLETE over [{start_ts}, {end_ts})"
                )
        if forbid_source_complete_key is not None and start_ts < end_ts:
            forbid_verified = self._get_verified_complete_spans_locked(
                conn, forbid_source_complete_key
            )
            if not _subtract_intervals_many([(start_ts, end_ts)], forbid_verified):
                raise PairedRepairAbortedError(
                    f"Forbidden source {forbid_source_complete_key} became verified "
                    f"COMPLETE over [{start_ts}, {end_ts})"
                )
        if require_source_snapshot is not None and start_ts < end_ts:
            src_key, exp_seq, exp_upd = require_source_snapshot
            src_verified = self._get_verified_complete_spans_locked(conn, src_key)
            if _subtract_intervals_many([(start_ts, end_ts)], src_verified):
                raise PairedRepairAbortedError(
                    f"Source snapshot {src_key} lost verified COMPLETE over [{start_ts}, {end_ts})"
                )
            cur_seq, cur_upd = self._capture_coverage_snapshot_locked(
                conn, src_key, start_ts, end_ts
            )
            if (cur_seq, cur_upd) != (exp_seq, exp_upd):
                raise PairedRepairAbortedError(
                    f"Source snapshot {src_key} changed from {(exp_seq, exp_upd)} "
                    f"to {(cur_seq, cur_upd)}"
                )
        if require_1m_verified_ancient is not None and start_ts < end_ts:
            key_1m, recent_cutoff = require_1m_verified_ancient
            if not self._verify_1m_ancient_for_span_locked(
                conn,
                key_1m,
                start_ts,
                end_ts,
                recent_cutoff=recent_cutoff,
                require_pgap=(status == "PROVIDER_GAP"),
                require_full_cover=require_1m_full_cover,
            ):
                raise PairedRepairAbortedError(
                    f"1m coverage {key_1m} failed ancient gap verification "
                    f"over [{start_ts}, {end_ts})"
                )

    def _record_coverage_sync_body(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        status: CoverageStatus,
        quarantined_count: int = 0,
        truncated: bool = False,
        provider_gap: bool = False,
        heal_existing: bool = False,
        skip_if_complete: bool = False,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        fence_seq: int = 0,
        repair_reason: str = "",
        repair_fence_seq: int | None = None,
        clear_provider_gaps: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
        require_source_complete_key: StorageDatasetKey | None = None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None = None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        out_mutated_spans: list[tuple[int, int]] | None = None,
    ) -> None:
        if start_ts > end_ts:
            raise ValueError(f"start_ts ({start_ts}) must be <= end_ts ({end_ts})")
        if status not in _VALID_COVERAGE_STATUSES:
            raise ValueError(f"Invalid coverage status: {status!r}")
        if status == "COMPLETE" and (quarantined_count > 0 or truncated or provider_gap):
            raise ValueError(
                "COMPLETE coverage cannot have quarantined_count > 0, truncated, or provider_gap"
            )

        if status == "CORRUPTED" and fence_seq <= 0:
            fence_seq = self._allocate_fence_seq()

        now_ts = self._now_utc()
        key_params = self._key_params(key)
        use_immediate = (
            repair_fence_seq is not None
            or commit_fence_guard is not None
            or require_source_complete_key is not None
            or require_source_snapshot is not None
            or require_1m_verified_ancient is not None
            or forbid_source_complete_key is not None
            or (
                status != "COMPLETE"
                and start_ts < end_ts
                and (skip_if_complete or skip_if_source_complete_key is not None)
            )
        )
        coord = self._coordinator
        commit_ok = False
        written_spans: list[tuple[int, int]] = []
        if coord is not None:
            coord.begin_write(key, min_ts=start_ts)
        try:
            with self._lock:
                conn = self._ensure_conn_locked()
                started_tx = False
                try:
                    if use_immediate and not conn.in_transaction:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True

                    self._verify_repair_guards_locked(
                        conn,
                        key,
                        start_ts,
                        end_ts,
                        status=status,
                        repair_fence_seq=repair_fence_seq,
                        commit_fence_guard=commit_fence_guard,
                        require_source_complete_key=require_source_complete_key,
                        require_source_snapshot=require_source_snapshot,
                        require_1m_verified_ancient=require_1m_verified_ancient,
                        require_1m_full_cover=require_1m_full_cover,
                        forbid_source_complete_key=forbid_source_complete_key,
                    )

                    rows = conn.execute(
                        """
                        SELECT id, start_ts, end_ts, status, quarantined_count, truncated,
                               provider_gap, fence_seq, repair_reason
                        FROM coverage_intervals
                        WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                        ORDER BY start_ts ASC, id ASC
                        """,
                        key_params,
                    ).fetchall()

                    complete_ranges: list[tuple[int, int]] = []
                    complete_rows_with_id: list[tuple[int, int, int, int, str]] = []
                    non_complete_rows: list[sqlite3.Row] = []
                    for row in rows:
                        if row["status"] == "COMPLETE":
                            c_s = int(row["start_ts"])
                            c_e = int(row["end_ts"])
                            complete_ranges.append((c_s, c_e))
                            complete_rows_with_id.append(
                                (
                                    int(row["id"]),
                                    c_s,
                                    c_e,
                                    int(row["fence_seq"]),
                                    str(row["repair_reason"] or ""),
                                )
                            )
                        else:
                            non_complete_rows.append(row)

                    if repair_fence_seq is not None:
                        clearable_rows = [
                            row
                            for row in non_complete_rows
                            if int(row["fence_seq"]) == repair_fence_seq
                            or (clear_provider_gaps and row["status"] == "PROVIDER_GAP")
                        ]
                        blocking_other_rows = [
                            row
                            for row in non_complete_rows
                            if row not in clearable_rows
                        ]
                    elif status == "CORRUPTED":
                        clearable_rows = non_complete_rows
                        blocking_other_rows = []
                    else:
                        # Direct heal/coverage writes without a paired repair fence MUST NOT
                        # clear active CORRUPTED rows owned by a paired repair or Rule A
                        # quarantine (fence_seq > 0 with explicit repair_reason).
                        clearable_rows = [
                            row
                            for row in non_complete_rows
                            if not (
                                row["status"] == "CORRUPTED"
                                and int(row["fence_seq"]) > 0
                                and str(row["repair_reason"] or "") != ""
                            )
                        ]
                        blocking_other_rows = [
                            row
                            for row in non_complete_rows
                            if row not in clearable_rows
                        ]

                    if status == "COMPLETE":
                        if heal_existing or repair_fence_seq is not None:
                            self._trim_non_complete_rows_locked(
                                conn,
                                key_params,
                                clearable_rows,
                                [(start_ts, end_ts)] if start_ts < end_ts else [],
                                now_ts,
                            )
                            candidate_pieces = [(start_ts, end_ts)] if start_ts < end_ts else []
                            for row in blocking_other_rows:
                                candidate_pieces = _subtract_interval(
                                    candidate_pieces,
                                    int(row["start_ts"]),
                                    int(row["end_ts"]),
                                )
                        else:
                            candidate_pieces = [(start_ts, end_ts)] if start_ts < end_ts else []
                            for row in non_complete_rows:
                                candidate_pieces = _subtract_interval(
                                    candidate_pieces,
                                    int(row["start_ts"]),
                                    int(row["end_ts"]),
                                )

                        eff_written_seq = (
                            int(repair_fence_seq)
                            if repair_fence_seq is not None
                            else int(fence_seq)
                        )
                        if complete_rows_with_id or candidate_pieces:
                            self._apply_complete_mutations_locked(
                                conn,
                                key_params,
                                complete_rows_with_id,
                                now_ts,
                                new_complete_pieces=candidate_pieces,
                                new_fence_seq=eff_written_seq,
                                new_reason=repair_reason,
                            )
                        written_spans = list(candidate_pieces)
                        if fence_seq > 0 and start_ts < end_ts:
                            conn.execute(
                                """
                                INSERT INTO coverage_fence_log (
                                    provider, live_mode, contract_id, timeframe,
                                    start_ts, end_ts, fence_seq, status, created_at_utc
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                                """,
                                (*key_params, start_ts, end_ts, int(fence_seq), now_ts),
                            )
                    else:
                        pending_pieces: list[tuple[int, int]] = (
                            [(start_ts, end_ts)] if start_ts < end_ts else []
                        )
                        preserve_complete = skip_if_complete or (
                            repair_fence_seq is not None and status != "COMPLETE"
                        )
                        if use_immediate:
                            if preserve_complete:
                                pending_pieces = _subtract_intervals_many(
                                    pending_pieces, complete_ranges
                                )
                            if repair_fence_seq is not None or blocking_other_rows:
                                protected_other = [
                                    (int(row["start_ts"]), int(row["end_ts"]))
                                    for row in blocking_other_rows
                                ]
                                pending_pieces = _subtract_intervals_many(
                                    pending_pieces, protected_other
                                )
                            if status == "PROVIDER_GAP" and pending_pieces:
                                protected_non_complete = [
                                    (int(row["start_ts"]), int(row["end_ts"]))
                                    for row in clearable_rows
                                    if row["status"] in ("CORRUPTED", "TRUNCATED")
                                    and int(row["fence_seq"]) != repair_fence_seq
                                ]
                                pending_pieces = _subtract_intervals_many(
                                    pending_pieces, protected_non_complete
                                )
                            pending_pieces = _coalesce_intervals(pending_pieces)
                            if not pending_pieces:
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return
                            if skip_if_source_complete_key is not None:
                                src_verified_complete = self._get_verified_complete_spans_locked(
                                    conn, skip_if_source_complete_key
                                )
                                if not _subtract_intervals_many(
                                    [(start_ts, end_ts)], src_verified_complete
                                ):
                                    if started_tx and conn.in_transaction:
                                        conn.rollback()
                                    return
                        if not pending_pieces:
                            return
                        trim_targets = (
                            clearable_rows
                            if (repair_fence_seq is not None or blocking_other_rows)
                            else non_complete_rows
                        )
                        self._trim_non_complete_rows_locked(
                            conn, key_params, trim_targets, pending_pieces, now_ts
                        )
                        if complete_ranges and not (use_immediate and preserve_complete):
                            self._apply_complete_mutations_locked(
                                conn,
                                key_params,
                                complete_rows_with_id,
                                now_ts,
                                cut_spans=pending_pieces,
                            )
                        eff_piece_seq = (
                            int(repair_fence_seq)
                            if repair_fence_seq is not None
                            else int(fence_seq)
                        )
                        for p_s, p_e in pending_pieces:
                            conn.execute(
                                """
                                INSERT INTO coverage_intervals (
                                    provider, live_mode, contract_id, timeframe,
                                    start_ts, end_ts, status, quarantined_count,
                                    truncated, provider_gap, updated_at_utc,
                                    fence_seq, repair_reason
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    *key_params,
                                    p_s,
                                    p_e,
                                    status,
                                    int(quarantined_count),
                                    int(truncated),
                                    int(provider_gap),
                                    now_ts,
                                    eff_piece_seq,
                                    repair_reason,
                                ),
                            )
                        written_spans = list(pending_pieces)
                        if fence_seq > 0 and start_ts < end_ts and (
                            status == "CORRUPTED" or repair_fence_seq is not None
                        ):
                            log_status = (
                                "REPAIR_IN_PROGRESS"
                                if repair_reason in _ACTIVE_REPAIR_REASONS
                                else status
                            )
                            conn.execute(
                                """
                                INSERT INTO coverage_fence_log (
                                    provider, live_mode, contract_id, timeframe,
                                    start_ts, end_ts, fence_seq, status, created_at_utc
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    *key_params,
                                    start_ts,
                                    end_ts,
                                    int(fence_seq),
                                    log_status,
                                    now_ts,
                                ),
                            )

                    self._verify_repair_guards_locked(
                        conn,
                        key,
                        start_ts,
                        end_ts,
                        status=status,
                        repair_fence_seq=None,
                        commit_fence_guard=commit_fence_guard,
                        require_source_complete_key=require_source_complete_key,
                        require_source_snapshot=require_source_snapshot,
                        require_1m_verified_ancient=require_1m_verified_ancient,
                        require_1m_full_cover=require_1m_full_cover,
                        forbid_source_complete_key=forbid_source_complete_key,
                    )

                    conn.commit()
                    commit_ok = True
                    if out_mutated_spans is not None and written_spans:
                        out_mutated_spans.extend(written_spans)
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
        finally:
            if coord is not None:
                if status == "CORRUPTED" or heal_existing or quarantined_count > 0:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=start_ts,
                        is_quality_mutation=True,
                    )
                else:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=start_ts,
                    )

    async def record_coverage(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        status: CoverageStatus,
        quarantined_count: int = 0,
        truncated: bool = False,
        provider_gap: bool = False,
        heal_existing: bool = False,
        skip_if_complete: bool = False,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        fence_seq: int = 0,
        repair_reason: str = "",
        repair_fence_seq: int | None = None,
        clear_provider_gaps: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
        require_source_complete_key: StorageDatasetKey | None = None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None = None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        out_mutated_spans: list[tuple[int, int]] | None = None,
        _quality_lock_held: bool = False,
    ) -> None:
        """Record a coverage interval while preserving non-COMPLETE integrity boundaries."""
        if (
            not _quality_lock_held
            and self._coordinator is not None
            and self._coordinator.get_quality_lock(key).locked()
        ):
            async with self._coordinator.dataset_quality_lock(key):
                pass
        await run_in_arbiter(
            self._record_coverage_sync,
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
            fence_seq=fence_seq,
            repair_reason=repair_reason,
            repair_fence_seq=repair_fence_seq,
            clear_provider_gaps=clear_provider_gaps,
            commit_fence_guard=commit_fence_guard,
            require_source_complete_key=require_source_complete_key,
            require_source_snapshot=require_source_snapshot,
            require_1m_verified_ancient=require_1m_verified_ancient,
            require_1m_full_cover=require_1m_full_cover,
            forbid_source_complete_key=forbid_source_complete_key,
            out_mutated_spans=out_mutated_spans,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    @staticmethod
    def _apply_complete_mutations_locked(
        conn: sqlite3.Connection,
        key_params: tuple[str, int, str, str],
        complete_rows_with_id: Sequence[tuple[int, int, int, int, str]],
        now_ts: int,
        *,
        cut_spans: Sequence[tuple[int, int]] = (),
        new_complete_pieces: Sequence[tuple[int, int]] = (),
        new_fence_seq: int = 0,
        new_reason: str = "",
    ) -> None:
        """Mutate only COMPLETE rows overlapping cut_spans or touching new_complete_pieces."""
        cut_c = _coalesce_intervals([(s, e) for s, e in cut_spans if s < e])
        cut_ends = [e for _, e in cut_c]
        new_c = _coalesce_intervals([(s, e) for s, e in new_complete_pieces if s < e])
        new_ends = [e for _, e in new_c]

        affected_rows: list[tuple[int, int, int, int, str]] = []
        for row_id, r_s, r_e, r_seq, r_reason in complete_rows_with_id:
            overlaps_cut = False
            if cut_c:
                idx = bisect.bisect_right(cut_ends, r_s)
                if idx < len(cut_c) and cut_c[idx][0] < r_e:
                    overlaps_cut = True
            touches_or_overlaps_new = False
            if not overlaps_cut and new_c:
                # bisect_left locates first interval with new_e >= r_s (includes touching).
                idx = bisect.bisect_left(new_ends, r_s)
                if idx < len(new_c) and new_c[idx][0] <= r_e:
                    touches_or_overlaps_new = True
            if overlaps_cut or touches_or_overlaps_new:
                affected_rows.append((row_id, r_s, r_e, r_seq, r_reason))

        if not affected_rows and not new_c:
            return

        if affected_rows:
            conn.executemany(
                "DELETE FROM coverage_intervals WHERE id = ?",
                [(r[0],) for r in affected_rows],
            )

        affected_ranges = [(r_s, r_e) for _, r_s, r_e, _, _ in affected_rows]
        surviving = (
            _subtract_intervals_fast(affected_ranges, cut_c) if cut_c else affected_ranges
        )
        coalesced_out = _coalesce_intervals(list(surviving) + list(new_c))
        if not coalesced_out:
            return

        sorted_affected = sorted(affected_rows, key=lambda item: (item[1], item[2]))
        n_crows = len(sorted_affected)
        n_new = len(new_c)
        ci = 0
        pi = 0
        insert_rows: list[tuple[Any, ...]] = []
        for c_s, c_e in coalesced_out:
            while ci < n_crows and sorted_affected[ci][2] <= c_s:
                ci += 1
            c_fence_seq = 0
            c_existing_reason = ""
            ck = ci
            while ck < n_crows and sorted_affected[ck][1] < c_e:
                if sorted_affected[ck][2] > c_s:
                    r_seq = sorted_affected[ck][3]
                    if r_seq > c_fence_seq:
                        c_fence_seq = r_seq
                        c_existing_reason = sorted_affected[ck][4]
                    elif r_seq == c_fence_seq and not c_existing_reason:
                        c_existing_reason = sorted_affected[ck][4]
                ck += 1
            while pi < n_new and new_c[pi][1] <= c_s:
                pi += 1
            overlaps_new = pi < n_new and new_c[pi][0] < c_e
            if overlaps_new and new_fence_seq > c_fence_seq:
                c_fence_seq = new_fence_seq
            if overlaps_new and new_fence_seq > 0 and c_fence_seq == new_fence_seq and new_reason:
                c_reason = new_reason
            else:
                c_reason = c_existing_reason
            insert_rows.append((*key_params, c_s, c_e, now_ts, c_fence_seq, c_reason))

        if insert_rows:
            conn.executemany(
                """
                INSERT INTO coverage_intervals (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, status, quarantined_count,
                    truncated, provider_gap, updated_at_utc,
                    fence_seq, repair_reason
                ) VALUES (?, ?, ?, ?, ?, ?, 'COMPLETE', 0, 0, 0, ?, ?, ?)
                """,
                insert_rows,
            )

    def _record_provider_gaps_batch_sync(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        *,
        skip_if_complete: bool = True,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> list[tuple[int, int]]:
        valid_spans: list[tuple[int, int]] = []
        for raw_s, raw_e in spans:
            s_ts = int(raw_s)
            e_ts = int(raw_e)
            if s_ts > e_ts:
                raise ValueError(f"start_ts ({s_ts}) must be <= end_ts ({e_ts})")
            if s_ts < e_ts:
                valid_spans.append((s_ts, e_ts))
        if not valid_spans:
            if commit_fence_guard is not None and not commit_fence_guard():
                raise PairedRepairAbortedError(
                    f"Commit fence guard rejected coverage write for {key}"
                )
            return []

        now_ts = self._now_utc()
        key_params = self._key_params(key)
        eff_min_ts = min(s for s, _ in valid_spans)
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock:
            coord = self._coordinator
            commit_ok = False
            if coord is not None:
                coord.begin_write(key, min_ts=eff_min_ts)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    started_tx = False
                    try:
                        if not conn.in_transaction:
                            conn.execute("BEGIN IMMEDIATE")
                            started_tx = True
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                f"Commit fence guard rejected coverage write for {key}"
                            )

                        surviving_spans = valid_spans
                        if skip_if_source_complete_key is not None:
                            src_verified = self._get_verified_complete_spans_locked(
                                conn, skip_if_source_complete_key
                            )
                            if src_verified:
                                src_starts = [s for s, _ in src_verified]
                                filtered_spans: list[tuple[int, int]] = []
                                for g_s, g_e in valid_spans:
                                    idx = bisect.bisect_right(src_starts, g_s) - 1
                                    if idx >= 0 and src_verified[idx][1] >= g_e:
                                        continue
                                    filtered_spans.append((g_s, g_e))
                                surviving_spans = filtered_spans
                        if not surviving_spans:
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return []

                        rows = conn.execute(
                            """
                            SELECT id, start_ts, end_ts, status, quarantined_count, truncated,
                                   provider_gap, fence_seq, repair_reason
                            FROM coverage_intervals
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                            ORDER BY start_ts ASC, id ASC
                            """,
                            key_params,
                        ).fetchall()

                        complete_rows_with_id: list[tuple[int, int, int, int, str]] = []
                        protected_spans: list[tuple[int, int]] = []
                        clearable_rows: list[sqlite3.Row] = []
                        for row in rows:
                            r_id = int(row["id"])
                            r_s = int(row["start_ts"])
                            r_e = int(row["end_ts"])
                            st = str(row["status"])
                            if st == "COMPLETE":
                                complete_rows_with_id.append(
                                    (
                                        r_id,
                                        r_s,
                                        r_e,
                                        int(row["fence_seq"]),
                                        str(row["repair_reason"] or ""),
                                    )
                                )
                                if skip_if_complete and r_s < r_e:
                                    protected_spans.append((r_s, r_e))
                            else:
                                if st in ("CORRUPTED", "TRUNCATED") and r_s < r_e:
                                    protected_spans.append((r_s, r_e))
                                if not (
                                    st == "CORRUPTED"
                                    and int(row["fence_seq"]) > 0
                                    and str(row["repair_reason"] or "") != ""
                                ):
                                    clearable_rows.append(row)

                        # Preserve exact per-span boundaries (never coalesce adjacent input spans).
                        protected_c = _coalesce_intervals(protected_spans)
                        protected_ends = [e for _, e in protected_c]
                        n_prot = len(protected_c)
                        raw_pieces: list[tuple[int, int]] = []
                        for g_s, g_e in surviving_spans:
                            if not protected_c:
                                raw_pieces.append((g_s, g_e))
                                continue
                            p_idx = bisect.bisect_right(protected_ends, g_s)
                            if p_idx >= n_prot or protected_c[p_idx][0] >= g_e:
                                raw_pieces.append((g_s, g_e))
                                continue
                            cur_s = g_s
                            while p_idx < n_prot and protected_c[p_idx][0] < g_e:
                                pr_s, pr_e = protected_c[p_idx]
                                if cur_s < pr_s:
                                    raw_pieces.append((cur_s, pr_s))
                                if pr_e > cur_s:
                                    cur_s = pr_e
                                if cur_s >= g_e:
                                    break
                                p_idx += 1
                            if cur_s < g_e:
                                raw_pieces.append((cur_s, g_e))

                        if not raw_pieces:
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return []

                        # Trim earlier pieces only on strict overlap; preserve touching boundaries.
                        pending_pieces: list[tuple[int, int]] = []
                        if len(raw_pieces) <= 1:
                            pending_pieces = raw_pieces
                        else:
                            # Fast check: strictly increasing non-overlapping avoids O(N^2) scan.
                            is_non_overlapping = all(
                                raw_pieces[i][1] <= raw_pieces[i + 1][0]
                                for i in range(len(raw_pieces) - 1)
                            )
                            if is_non_overlapping:
                                pending_pieces = raw_pieces
                            else:
                                for p_s, p_e in raw_pieces:
                                    next_pending: list[tuple[int, int]] = []
                                    for ep_s, ep_e in pending_pieces:
                                        if p_e <= ep_s or p_s >= ep_e:
                                            next_pending.append((ep_s, ep_e))
                                        else:
                                            if ep_s < p_s:
                                                next_pending.append((ep_s, p_s))
                                            if p_e < ep_e:
                                                next_pending.append((p_e, ep_e))
                                    next_pending.append((p_s, p_e))
                                    pending_pieces = next_pending

                        self._trim_non_complete_rows_locked(
                            conn,
                            key_params,
                            clearable_rows,
                            _coalesce_intervals(pending_pieces),
                            now_ts,
                        )
                        if not skip_if_complete and complete_rows_with_id:
                            self._apply_complete_mutations_locked(
                                conn,
                                key_params,
                                complete_rows_with_id,
                                now_ts,
                                cut_spans=pending_pieces,
                            )

                        conn.executemany(
                            """
                            INSERT INTO coverage_intervals (
                                provider, live_mode, contract_id, timeframe,
                                start_ts, end_ts, status, quarantined_count,
                                truncated, provider_gap, updated_at_utc,
                                fence_seq, repair_reason
                            ) VALUES (?, ?, ?, ?, ?, ?, 'PROVIDER_GAP', 0, 0, 1, ?, 0, '')
                            """,
                            [(*key_params, p_s, p_e, now_ts) for p_s, p_e in pending_pieces],
                        )

                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                f"Commit fence guard rejected coverage write for {key}"
                            )
                        conn.commit()
                        commit_ok = True
                        return pending_pieces
                    except BaseException:
                        if conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=eff_min_ts,
                    )

    async def record_provider_gaps_batch(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        *,
        skip_if_complete: bool = True,
        skip_if_source_complete_key: StorageDatasetKey | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
        _quality_lock_held: bool = False,
    ) -> list[tuple[int, int]]:
        """Record disjoint PROVIDER_GAP spans in one BEGIN IMMEDIATE tx, returning written spans."""
        if (
            not _quality_lock_held
            and self._coordinator is not None
            and self._coordinator.get_quality_lock(key).locked()
        ):
            async with self._coordinator.dataset_quality_lock(key):
                pass
        return await run_in_arbiter(
            self._record_provider_gaps_batch_sync,
            key,
            list(spans),
            skip_if_complete=skip_if_complete,
            skip_if_source_complete_key=skip_if_source_complete_key,
            commit_fence_guard=commit_fence_guard,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _get_verified_complete_spans_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
    ) -> list[tuple[int, int]]:
        src_rows = conn.execute(
            """
            SELECT start_ts, end_ts, status
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
            """,
            self._key_params(key),
        ).fetchall()
        complete_spans = [
            (int(r["start_ts"]), int(r["end_ts"]))
            for r in src_rows
            if r["status"] == "COMPLETE" and int(r["start_ts"]) < int(r["end_ts"])
        ]
        if not complete_spans:
            return []
        non_complete_spans = [
            (int(r["start_ts"]), int(r["end_ts"]))
            for r in src_rows
            if r["status"] != "COMPLETE" and int(r["start_ts"]) < int(r["end_ts"])
        ]
        return _subtract_intervals_many(complete_spans, non_complete_spans)

    def _filter_spans_covered_by_complete_source_locked(
        self,
        conn: sqlite3.Connection,
        source_key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        """Return only spans fully covered by source_key COMPLETE with zero non-COMPLETE overlap."""
        verified_complete = self._get_verified_complete_spans_locked(conn, source_key)
        if not verified_complete:
            return []
        return [
            (s, e)
            for s, e in spans
            if any(vs <= s and e <= ve for vs, ve in verified_complete)
        ]

    def _plan_provider_gap_ops_locked(
        self,
        conn: sqlite3.Connection,
        key_params: tuple[str, int, str, str],
        raw_spans: list[tuple[int, int]],
        require_complete_key: StorageDatasetKey | None,
    ) -> list[tuple[str, Any]]:
        spans = list(raw_spans)
        if require_complete_key is not None:
            spans = self._filter_spans_covered_by_complete_source_locked(
                conn, require_complete_key, spans
            )
        normalized = _coalesce_intervals(spans)
        if not normalized:
            return []
        rows = conn.execute(
            """
            SELECT id, start_ts, end_ts, quarantined_count, truncated, provider_gap
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND status = 'PROVIDER_GAP'
            ORDER BY start_ts ASC, id ASC
            """,
            key_params,
        ).fetchall()
        planned_ops: list[tuple[str, Any]] = []
        for row in rows:
            orig_s = int(row["start_ts"])
            orig_e = int(row["end_ts"])
            rem: list[tuple[int, int]] = [(orig_s, orig_e)]
            for c_s, c_e in normalized:
                rem = _subtract_interval(rem, c_s, c_e)
                if not rem:
                    break
            if not rem:
                planned_ops.append(("delete", int(row["id"])))
            elif len(rem) == 1:
                if rem[0] != (orig_s, orig_e):
                    planned_ops.append(("update", (rem[0][0], rem[0][1], int(row["id"]))))
            else:
                planned_ops.append(
                    (
                        "split",
                        (
                            int(row["id"]),
                            rem,
                            int(row["quarantined_count"]),
                            int(row["truncated"]),
                            int(row["provider_gap"]),
                        ),
                    )
                )
        return planned_ops

    def _clear_provider_gap_intervals_sync(
        self,
        key: StorageDatasetKey,
        complete_ranges: Sequence[tuple[int, int]],
        *,
        require_complete_key: StorageDatasetKey | None = None,
    ) -> int:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock:
            return self._clear_provider_gap_intervals_sync_body(
                key,
                complete_ranges,
                require_complete_key=require_complete_key,
            )

    def _clear_provider_gap_intervals_sync_body(
        self,
        key: StorageDatasetKey,
        complete_ranges: Sequence[tuple[int, int]],
        *,
        require_complete_key: StorageDatasetKey | None = None,
    ) -> int:
        raw_spans = [(int(s), int(e)) for s, e in complete_ranges if int(s) < int(e)]
        if not raw_spans:
            return 0
        now_ts = self._now_utc()
        key_params = self._key_params(key)
        modified = 0
        earliest_touched_ts = min(s for s, _ in raw_spans)
        coord = self._coordinator
        commit_ok = False
        if coord is not None:
            coord.begin_write(key, min_ts=earliest_touched_ts)
        try:
            with self._lock:
                conn = self._ensure_conn_locked()
                # Phase 1: Lock-free read pre-check so no-op calls skip SQLite write lock.
                planned_ops = self._plan_provider_gap_ops_locked(
                    conn, key_params, raw_spans, require_complete_key
                )
                if not planned_ops:
                    return 0
                # Phase 2: Acquire write lock and re-validate against live SQLite state.
                started_tx = False
                try:
                    if not conn.in_transaction:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True
                    planned_ops = self._plan_provider_gap_ops_locked(
                        conn, key_params, raw_spans, require_complete_key
                    )
                    if not planned_ops:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        return 0
                    for op, payload in planned_ops:
                        if op == "delete":
                            conn.execute("DELETE FROM coverage_intervals WHERE id = ?", (payload,))
                            modified += 1
                        elif op == "update":
                            new_s, new_e, row_id = payload
                            conn.execute(
                                """
                                UPDATE coverage_intervals
                                SET start_ts = ?, end_ts = ?, updated_at_utc = ?
                                WHERE id = ?
                                """,
                                (new_s, new_e, now_ts, row_id),
                            )
                            modified += 1
                        else:
                            row_id, rem_spans, q_count, trunc, pgap = payload
                            conn.execute("DELETE FROM coverage_intervals WHERE id = ?", (row_id,))
                            for r_s, r_e in rem_spans:
                                conn.execute(
                                    """
                                    INSERT INTO coverage_intervals (
                                        provider, live_mode, contract_id, timeframe,
                                        start_ts, end_ts, status, quarantined_count,
                                        truncated, provider_gap, updated_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, ?, 'PROVIDER_GAP', ?, ?, ?, ?)
                                    """,
                                    (
                                        *key_params,
                                        r_s,
                                        r_e,
                                        q_count,
                                        trunc,
                                        pgap,
                                        now_ts,
                                    ),
                                )
                            modified += 1
                    conn.commit()
                    commit_ok = modified > 0
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
        finally:
            if coord is not None:
                coord.end_write(
                    key,
                    committed=commit_ok,
                    min_ts=earliest_touched_ts,
                )
        return modified

    async def clear_provider_gap_intervals(
        self,
        key: StorageDatasetKey,
        complete_ranges: Sequence[tuple[int, int]],
        *,
        require_complete_key: StorageDatasetKey | None = None,
    ) -> int:
        """Subtract complete_ranges from PROVIDER_GAP rows for key without altering other rows."""
        return await run_in_arbiter(
            self._clear_provider_gap_intervals_sync,
            key,
            complete_ranges,
            require_complete_key=require_complete_key,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _clear_unclosed_corrupted_coverage_sync(
        self,
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
        target_start_ts: int | None = None,
        target_end_ts: int | None = None,
        expected_max_id: int | None = None,
        expected_max_fence_seq: int | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int | list[tuple[int, int]]:
        """Delete unclosed future-ending CORRUPTED rows atomically under coordinator locks."""
        eff_closed_end = _validate_sqlite_int64(closed_end_ts, "closed_end_ts")
        eff_now_utc = _validate_sqlite_int64(now_utc, "now_utc")
        if eff_closed_end < 0:
            raise ValueError(f"closed_end_ts must be >= 0, got {eff_closed_end}")
        if eff_now_utc < 0:
            raise ValueError(f"now_utc must be >= 0, got {eff_now_utc}")

        exact_args = (
            target_start_ts,
            target_end_ts,
            expected_max_id,
            expected_max_fence_seq,
        )
        exact_mode = any(arg is not None for arg in exact_args)
        if exact_mode and any(arg is None for arg in exact_args):
            raise ValueError(
                "target_start_ts, target_end_ts, expected_max_id, and expected_max_fence_seq "
                "must all be provided together"
            )
        eff_target_start = (
            _validate_sqlite_int64(int(target_start_ts), "target_start_ts")
            if target_start_ts is not None
            else 0
        )
        eff_target_end = (
            _validate_sqlite_int64(int(target_end_ts), "target_end_ts")
            if target_end_ts is not None
            else 0
        )
        eff_max_id = int(expected_max_id) if expected_max_id is not None else 0
        eff_max_fence = int(expected_max_fence_seq) if expected_max_fence_seq is not None else 0
        eff_root = infer_root_symbol(key.contract_id)
        cur_open, cur_end = bucket_bounds(eff_now_utc, key.timeframe, root_symbol=eff_root)
        if cur_end <= eff_now_utc or cur_open < eff_closed_end or cur_open > eff_now_utc:
            return [] if exact_mode else 0

        coord = self._coordinator
        quality_thread_lock = (
            coord.get_quality_thread_lock(key)
            if coord is not None
            else contextlib.nullcontext()
        )
        key_params = self._key_params(key)
        deleted = 0
        retired_spans: list[tuple[int, int]] = []
        commit_ok = False
        min_write_ts = min(eff_closed_end, eff_target_start) if exact_mode else eff_closed_end
        with quality_thread_lock:
            if coord is not None:
                coord.begin_write(key, min_ts=min_write_ts)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    if conn.in_transaction:
                        raise sqlite3.OperationalError(
                            "clear_unclosed_corrupted_coverage requires no active "
                            "transaction on shared connection"
                        )
                    started_tx = False
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                "clear_unclosed_corrupted_coverage aborted by stale "
                                "generation/fence guard"
                            )
                        if exact_mode:
                            newer_row = conn.execute(
                                """
                                SELECT id, fence_seq
                                FROM coverage_intervals
                                WHERE provider = ?
                                  AND live_mode = ?
                                  AND contract_id = ?
                                  AND timeframe = ?
                                  AND status = 'CORRUPTED'
                                  AND start_ts = ?
                                  AND end_ts = ?
                                  AND (id > ? OR fence_seq > ?)
                                LIMIT 1
                                """,
                                (
                                    *key_params,
                                    eff_target_start,
                                    eff_target_end,
                                    eff_max_id,
                                    eff_max_fence,
                                ),
                            ).fetchone()
                            if newer_row is not None:
                                raise PairedRepairAbortedError(
                                    "clear_unclosed_corrupted_coverage aborted by newer "
                                    f"CORRUPTED row id={newer_row['id']} "
                                    f"fence_seq={newer_row['fence_seq']}"
                                )
                            cur = conn.execute(
                                """
                                DELETE FROM coverage_intervals
                                WHERE provider = ?
                                  AND live_mode = ?
                                  AND contract_id = ?
                                  AND timeframe = ?
                                  AND status = 'CORRUPTED'
                                  AND start_ts = ?
                                  AND end_ts = ?
                                  AND start_ts >= ?
                                  AND start_ts >= ?
                                  AND end_ts > ?
                                  AND end_ts <= ?
                                  AND id <= ?
                                  AND fence_seq <= ?
                                """,
                                (
                                    *key_params,
                                    eff_target_start,
                                    eff_target_end,
                                    eff_closed_end,
                                    cur_open,
                                    eff_now_utc,
                                    cur_end,
                                    eff_max_id,
                                    eff_max_fence,
                                ),
                            )
                            deleted = max(0, int(cur.rowcount or 0))
                            if deleted > 0:
                                retired_spans = [(eff_target_start, eff_target_end)]
                        else:
                            cur = conn.execute(
                                """
                                DELETE FROM coverage_intervals
                                WHERE provider = ?
                                  AND live_mode = ?
                                  AND contract_id = ?
                                  AND timeframe = ?
                                  AND status = 'CORRUPTED'
                                  AND start_ts >= ?
                                  AND start_ts >= ?
                                  AND end_ts > ?
                                  AND end_ts <= ?
                                """,
                                (
                                    *key_params,
                                    eff_closed_end,
                                    cur_open,
                                    eff_now_utc,
                                    cur_end,
                                ),
                            )
                            deleted = max(0, int(cur.rowcount or 0))
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                "clear_unclosed_corrupted_coverage aborted by stale "
                                "generation/fence guard"
                            )
                        conn.commit()
                        commit_ok = True
                    except BaseException:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=min_write_ts,
                        is_quality_mutation=True,
                    )
        return retired_spans if exact_mode else deleted

    @overload
    async def clear_unclosed_corrupted_coverage(
        self,
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int: ...

    @overload
    async def clear_unclosed_corrupted_coverage(
        self,
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
        target_start_ts: int,
        target_end_ts: int,
        expected_max_id: int,
        expected_max_fence_seq: int,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> list[tuple[int, int]]: ...

    async def clear_unclosed_corrupted_coverage(
        self,
        key: StorageDatasetKey,
        *,
        closed_end_ts: int,
        now_utc: int,
        target_start_ts: int | None = None,
        target_end_ts: int | None = None,
        expected_max_id: int | None = None,
        expected_max_fence_seq: int | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int | list[tuple[int, int]]:
        """Delete unclosed future-ending CORRUPTED coverage intervals for key."""
        return await run_in_arbiter(
            self._clear_unclosed_corrupted_coverage_sync,
            key,
            closed_end_ts=closed_end_ts,
            now_utc=now_utc,
            target_start_ts=target_start_ts,
            target_end_ts=target_end_ts,
            expected_max_id=expected_max_id,
            expected_max_fence_seq=expected_max_fence_seq,
            commit_fence_guard=commit_fence_guard,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _abort_abandoned_paired_repair_sync(
        self,
        key: StorageDatasetKey,
        fence_seq: int,
        *,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> bool:
        eff_seq = int(fence_seq)
        coord = self._coordinator
        quality_thread_lock = (
            coord.get_quality_thread_lock(key)
            if coord is not None
            else contextlib.nullcontext()
        )
        key_params = self._key_params(key)
        updated = False
        commit_ok = False
        with quality_thread_lock:
            if coord is not None:
                coord.begin_write(key, min_ts=0)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    if conn.in_transaction:
                        raise sqlite3.OperationalError(
                            "abort_abandoned_paired_repair requires no active transaction"
                        )
                    started_tx = False
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True
                        with self._active_repair_lock:
                            is_active = (
                                self._active_repair_keys.get(key, 0) > 0
                                or eff_seq in self._active_repair_fences
                            )
                        if is_active:
                            conn.rollback()
                            return False
                        if commit_fence_guard is not None and not commit_fence_guard():
                            conn.rollback()
                            return False
                        cur = conn.execute(
                            """
                            UPDATE coverage_intervals
                            SET repair_reason = CASE
                                WHEN repair_reason = 'derived_15m_barrier_repair'
                                THEN 'abandoned_derived_15m_barrier_repair'
                                ELSE 'abandoned_repair_reclaimed'
                            END
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND status = 'CORRUPTED'
                              AND repair_reason IN (
                                  'repair_in_progress', 'derived_15m_barrier_repair'
                              )
                              AND fence_seq = ?
                            """,
                            (*key_params, eff_seq),
                        )
                        updated = max(0, int(cur.rowcount or 0)) > 0
                        if commit_fence_guard is not None and not commit_fence_guard():
                            conn.rollback()
                            return False
                        conn.commit()
                        commit_ok = True
                    except BaseException:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=0,
                        is_quality_mutation=True,
                    )
        return updated

    async def abort_abandoned_paired_repair(
        self,
        key: StorageDatasetKey,
        fence_seq: int,
        *,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> bool:
        """Reclaim an inactive repair_in_progress row, keeping status='CORRUPTED' intact."""
        return await run_in_arbiter(
            self._abort_abandoned_paired_repair_sync,
            key,
            fence_seq,
            commit_fence_guard=commit_fence_guard,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _allocate_fence_seq(self) -> int:
        if self._coordinator is not None:
            return self._coordinator.next_quality_fence_seq()
        with self._lock:
            self._local_fence_seq += 1
            return self._local_fence_seq

    def _max_overlapping_fence_seq_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> int:
        key_params = self._key_params(key)
        row_fl = conn.execute(
            """
            SELECT COALESCE(MAX(fence_seq), 0) AS max_seq
            FROM coverage_fence_log
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND start_ts < ? AND end_ts > ?
            """,
            (*key_params, end_ts, start_ts),
        ).fetchone()
        row_ci = conn.execute(
            """
            SELECT COALESCE(MAX(fence_seq), 0) AS max_seq
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND start_ts < ? AND end_ts > ?
            """,
            (*key_params, end_ts, start_ts),
        ).fetchone()
        return max(
            int(row_fl["max_seq"]) if row_fl is not None else 0,
            int(row_ci["max_seq"]) if row_ci is not None else 0,
        )

    def _max_overlapping_fence_seq_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> int:
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)

    def _complete_paired_repair_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        fence_seq: int,
        *,
        clear_provider_gaps: bool = True,
    ) -> bool:
        now_ts = self._now_utc()
        key_params = self._key_params(key)
        coord = self._coordinator
        commit_ok = False
        if coord is not None:
            coord.begin_write(key, min_ts=start_ts)
        try:
            with self._lock:
                conn = self._ensure_conn_locked()
                started_tx = False
                try:
                    if not conn.in_transaction:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True
                    max_seq = self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)
                    if max_seq > fence_seq:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        return False

                    rows = conn.execute(
                        """
                        SELECT id, start_ts, end_ts, status, quarantined_count, truncated,
                               provider_gap, fence_seq, repair_reason
                        FROM coverage_intervals
                        WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                        ORDER BY start_ts ASC, id ASC
                        """,
                        key_params,
                    ).fetchall()
                    complete_ranges: list[tuple[int, int]] = []
                    clearable_rows: list[sqlite3.Row] = []
                    blocking_other_rows: list[sqlite3.Row] = []
                    for row in rows:
                        if row["status"] == "COMPLETE":
                            complete_ranges.append((int(row["start_ts"]), int(row["end_ts"])))
                        elif (
                            int(row["fence_seq"]) == fence_seq
                            or (clear_provider_gaps and row["status"] == "PROVIDER_GAP")
                        ):
                            clearable_rows.append(row)
                        else:
                            blocking_other_rows.append(row)

                    if clearable_rows:
                        self._trim_non_complete_rows_locked(
                            conn,
                            key_params,
                            clearable_rows,
                            [(start_ts, end_ts)] if start_ts < end_ts else [],
                            now_ts,
                        )
                    candidate_pieces = [(start_ts, end_ts)] if start_ts < end_ts else []
                    for row in blocking_other_rows:
                        candidate_pieces = _subtract_interval(
                            candidate_pieces,
                            int(row["start_ts"]),
                            int(row["end_ts"]),
                        )
                    coalesced = _coalesce_intervals(complete_ranges + candidate_pieces)
                    conn.execute(
                        """
                        DELETE FROM coverage_intervals
                        WHERE provider = ? AND live_mode = ?
                          AND contract_id = ? AND timeframe = ?
                          AND status = 'COMPLETE'
                        """,
                        key_params,
                    )
                    for c_s, c_e in coalesced:
                        conn.execute(
                            """
                            INSERT INTO coverage_intervals (
                                provider, live_mode, contract_id, timeframe,
                                start_ts, end_ts, status, quarantined_count,
                                truncated, provider_gap, updated_at_utc,
                                fence_seq, repair_reason
                            ) VALUES (?, ?, ?, ?, ?, ?, 'COMPLETE', 0, 0, 0, ?, ?, '')
                            """,
                            (*key_params, c_s, c_e, now_ts, int(fence_seq)),
                        )
                    if start_ts < end_ts:
                        conn.execute(
                            """
                            INSERT INTO coverage_fence_log (
                                provider, live_mode, contract_id, timeframe,
                                start_ts, end_ts, fence_seq, status, created_at_utc
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                            """,
                            (*key_params, start_ts, end_ts, int(fence_seq), now_ts),
                        )
                    conn.commit()
                    commit_ok = True
                    return True
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
        finally:
            if coord is not None:
                coord.end_write(
                    key,
                    committed=commit_ok,
                    min_ts=start_ts,
                    is_quality_mutation=True,
                )

    def _commit_quarantine_rule_a_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        quarantined_count: int = 1,
        truncated: bool = False,
        provider_gap: bool = False,
        repair_reason: str = "quarantine",
        skip_if_complete: bool = False,
        if_not_superseded_since: int | None = None,
    ) -> int:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock, self._lock:
            conn = self._ensure_conn_locked()
            if if_not_superseded_since is not None:
                max_seq = self._max_overlapping_fence_seq_locked(
                    conn, key, start_ts, end_ts
                )
                if max_seq > if_not_superseded_since:
                    return 0
            fence_seq = self._allocate_fence_seq()
            self._record_coverage_sync(
                key,
                start_ts,
                end_ts,
                status="CORRUPTED",
                quarantined_count=quarantined_count,
                truncated=truncated,
                provider_gap=provider_gap,
                skip_if_complete=skip_if_complete,
                fence_seq=fence_seq,
                repair_reason=repair_reason,
            )
            return fence_seq

    async def commit_quarantine_rule_a(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        quarantined_count: int = 1,
        truncated: bool = False,
        provider_gap: bool = False,
        repair_reason: str = "quarantine",
        skip_if_complete: bool = False,
        if_not_superseded_since: int | None = None,
        parquet_write: Callable[[], Any] | None = None,
    ) -> int:
        """Rule A: Under worker quality lock, durably commit fenced SQLite CORRUPTED first."""
        fence_seq = await run_in_arbiter(
            self._commit_quarantine_rule_a_sync,
            key,
            start_ts,
            end_ts,
            quarantined_count=quarantined_count,
            truncated=truncated,
            provider_gap=provider_gap,
            repair_reason=repair_reason,
            skip_if_complete=skip_if_complete,
            if_not_superseded_since=if_not_superseded_since,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )
        if fence_seq > 0 and parquet_write is not None:
            def _quarantine_fence_guard() -> bool:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    return (
                        self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)
                        <= fence_seq
                    )

            guard_ctx = (
                self._coordinator.active_fence_guard(_quarantine_fence_guard)
                if self._coordinator is not None
                else contextlib.nullcontext()
            )
            with guard_ctx:
                res = parquet_write()
                if asyncio.iscoroutine(res) or isinstance(res, asyncio.Future):
                    await res
        return fence_seq

    def _write_paired_repair_spans_locked(
        self,
        conn: sqlite3.Connection,
        key_params: tuple[str, int, str, str],
        valid_spans: Sequence[tuple[int, int]],
        *,
        fence_seq: int,
        repair_reason: str,
        now_ts: int,
    ) -> None:
        if not valid_spans:
            return
        rows = conn.execute(
            """
            SELECT id, start_ts, end_ts, status, quarantined_count, truncated,
                   provider_gap, fence_seq, repair_reason
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ?
              AND contract_id = ? AND timeframe = ?
            ORDER BY start_ts ASC, id ASC
            """,
            key_params,
        ).fetchall()

        complete_rows_with_id: list[tuple[int, int, int, int, str]] = []
        non_complete_rows: list[sqlite3.Row] = []
        for row in rows:
            r_s = int(row["start_ts"])
            r_e = int(row["end_ts"])
            if row["status"] == "COMPLETE":
                complete_rows_with_id.append(
                    (
                        int(row["id"]),
                        r_s,
                        r_e,
                        int(row["fence_seq"]),
                        str(row["repair_reason"] or ""),
                    )
                )
            else:
                non_complete_rows.append(row)

        self._trim_non_complete_rows_locked(
            conn, key_params, non_complete_rows, valid_spans, now_ts
        )
        if complete_rows_with_id:
            self._apply_complete_mutations_locked(
                conn,
                key_params,
                complete_rows_with_id,
                now_ts,
                cut_spans=valid_spans,
            )

        conn.executemany(
            """
            INSERT INTO coverage_intervals (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, status, quarantined_count,
                truncated, provider_gap, updated_at_utc,
                fence_seq, repair_reason
            ) VALUES (?, ?, ?, ?, ?, ?, 'CORRUPTED', 0, 0, 0, ?, ?, ?)
            """,
            [
                (*key_params, p_s, p_e, now_ts, int(fence_seq), repair_reason)
                for p_s, p_e in valid_spans
            ],
        )
        log_status = (
            "REPAIR_IN_PROGRESS"
            if repair_reason in _ACTIVE_REPAIR_REASONS
            else "CORRUPTED"
        )
        conn.executemany(
            """
            INSERT INTO coverage_fence_log (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, fence_seq, status, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (*key_params, p_s, p_e, int(fence_seq), log_status, now_ts)
                for p_s, p_e in valid_spans
            ],
        )

    def _begin_paired_repair_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        require_existing_corrupted: bool = False,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        preserve_complete_subspans: bool = False,
    ) -> int | None:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        has_guard = (
            require_existing_corrupted
            or require_1m_verified_ancient is not None
            or forbid_source_complete_key is not None
            or preserve_complete_subspans
        )
        if not has_guard:
            with quality_thread_lock, self._lock:
                conn_chk = self._ensure_conn_locked()
                strict_ov_u = conn_chk.execute(
                    """
                    SELECT repair_reason FROM coverage_intervals
                    WHERE provider = ? AND live_mode = ?
                      AND contract_id = ? AND timeframe = ?
                      AND status IN ('CORRUPTED', 'TRUNCATED')
                      AND repair_reason IN (
                          'derived_15m_barrier_repair',
                          'abandoned_derived_15m_barrier_repair'
                      )
                      AND start_ts < ? AND end_ts > ?
                    LIMIT 1
                    """,
                    (*self._key_params(key), end_ts, start_ts),
                ).fetchone()
                if strict_ov_u is not None:
                    raise PairedRepairAbortedError(
                        f"Strict-lane marker ({strict_ov_u['repair_reason']}) "
                        "blocks competing single-span begin"
                    )
                fence_seq = self._allocate_fence_seq()
                self._record_coverage_sync(
                    key,
                    start_ts,
                    end_ts,
                    status="CORRUPTED",
                    quarantined_count=0,
                    fence_seq=fence_seq,
                    repair_reason="repair_in_progress",
                )
                return fence_seq

        if not require_existing_corrupted and start_ts > end_ts:
            raise ValueError(f"start_ts ({start_ts}) must be <= end_ts ({end_ts})")
        now_ts = self._now_utc()
        key_params = self._key_params(key)
        with quality_thread_lock:
            coord = self._coordinator
            commit_ok = False
            if coord is not None:
                coord.begin_write(key, min_ts=start_ts)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    started_tx = False
                    try:
                        if not conn.in_transaction:
                            conn.execute("BEGIN IMMEDIATE")
                            started_tx = True
                        verified_complete: list[tuple[int, int]] | None = None
                        strict_ov = conn.execute(
                            """
                            SELECT repair_reason FROM coverage_intervals
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND status IN ('CORRUPTED', 'TRUNCATED')
                              AND repair_reason IN (
                                  'derived_15m_barrier_repair',
                                  'abandoned_derived_15m_barrier_repair'
                              )
                              AND start_ts < ? AND end_ts > ?
                            LIMIT 1
                            """,
                            (*key_params, end_ts, start_ts),
                        ).fetchone()
                        if strict_ov is not None:
                            raise PairedRepairAbortedError(
                                f"Strict-lane marker ({strict_ov['repair_reason']}) "
                                "blocks competing single-span begin"
                            )
                        if require_existing_corrupted:
                            if start_ts >= end_ts:
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return None
                            overlap_rows = conn.execute(
                                """
                                SELECT status
                                FROM coverage_intervals
                                WHERE provider = ? AND live_mode = ?
                                  AND contract_id = ? AND timeframe = ?
                                  AND start_ts < ? AND end_ts > ?
                                """,
                                (*key_params, end_ts, start_ts),
                            ).fetchall()
                            has_corrupted = any(
                                str(r["status"]) == "CORRUPTED" for r in overlap_rows
                            )
                            has_truncated = any(
                                str(r["status"]) == "TRUNCATED" for r in overlap_rows
                            )
                            verified_complete = self._get_verified_complete_spans_locked(
                                conn, key
                            )
                            already_complete = not _subtract_intervals_many(
                                [(start_ts, end_ts)], verified_complete
                            )
                            if not has_corrupted or has_truncated or already_complete:
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return None
                        if forbid_source_complete_key is not None and start_ts < end_ts:
                            forbid_verified = self._get_verified_complete_spans_locked(
                                conn, forbid_source_complete_key
                            )
                            if not _subtract_intervals_many(
                                [(start_ts, end_ts)], forbid_verified
                            ):
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return None
                        if require_1m_verified_ancient is not None and start_ts < end_ts:
                            key_1m, recent_cutoff = require_1m_verified_ancient
                            if not self._verify_1m_ancient_for_span_locked(
                                conn,
                                key_1m,
                                start_ts,
                                end_ts,
                                recent_cutoff=recent_cutoff,
                                require_pgap=True,
                                require_full_cover=require_1m_full_cover,
                            ):
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return None

                        if preserve_complete_subspans and start_ts < end_ts:
                            eff_verified = (
                                verified_complete
                                if verified_complete is not None
                                else self._get_verified_complete_spans_locked(conn, key)
                            )
                            repair_spans = _coalesce_intervals(
                                _subtract_intervals_many([(start_ts, end_ts)], eff_verified)
                            )
                            if not repair_spans:
                                if started_tx and conn.in_transaction:
                                    conn.rollback()
                                return None
                        else:
                            repair_spans = [(start_ts, end_ts)] if start_ts < end_ts else []

                        fence_seq = self._allocate_fence_seq()
                        if repair_spans:
                            self._write_paired_repair_spans_locked(
                                conn,
                                key_params,
                                repair_spans,
                                fence_seq=fence_seq,
                                repair_reason="repair_in_progress",
                                now_ts=now_ts,
                            )
                        if started_tx and conn.in_transaction:
                            conn.commit()
                        commit_ok = True
                        return fence_seq
                    except BaseException:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=start_ts,
                        is_quality_mutation=True,
                    )

    @overload
    async def begin_paired_repair(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> int: ...

    @overload
    async def begin_paired_repair(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        require_existing_corrupted: bool = ...,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = ...,
        require_1m_full_cover: bool = ...,
        forbid_source_complete_key: StorageDatasetKey | None = ...,
        preserve_complete_subspans: bool = ...,
    ) -> int | None: ...

    async def begin_paired_repair(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        require_existing_corrupted: bool = False,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        preserve_complete_subspans: bool = False,
    ) -> int | None:
        """Rule B Step 0: Record durable CORRUPTED(repair_in_progress) under quality thread lock."""
        return await run_in_arbiter(
            self._begin_paired_repair_sync,
            key,
            start_ts,
            end_ts,
            require_existing_corrupted=require_existing_corrupted,
            require_1m_verified_ancient=require_1m_verified_ancient,
            require_1m_full_cover=require_1m_full_cover,
            forbid_source_complete_key=forbid_source_complete_key,
            preserve_complete_subspans=preserve_complete_subspans,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _begin_paired_repair_spans_sync(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        *,
        repair_reason: str = "repair_in_progress",
        commit_fence_guard: Callable[[], bool] | None = None,
        forbid_hard_defects: bool = False,
        allow_reclaim_reasons: Collection[str] = (),
    ) -> int:
        raw_valid: list[tuple[int, int]] = []
        for raw_s, raw_e in spans:
            s_ts = int(raw_s)
            e_ts = int(raw_e)
            if s_ts > e_ts:
                raise ValueError(f"start_ts ({s_ts}) must be <= end_ts ({e_ts})")
            if s_ts < e_ts:
                raw_valid.append((s_ts, e_ts))
        valid_spans = _coalesce_intervals(raw_valid)
        if not valid_spans:
            if commit_fence_guard is not None and not commit_fence_guard():
                raise PairedRepairAbortedError(
                    f"Commit fence guard rejected paired repair begin for {key}"
                )
            return 0

        now_ts = self._now_utc()
        key_params = self._key_params(key)
        eff_min_ts = valid_spans[0][0]
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock:
            coord = self._coordinator
            commit_ok = False
            if coord is not None:
                coord.begin_write(key, min_ts=eff_min_ts)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    try:
                        if not conn.in_transaction:
                            conn.execute("BEGIN IMMEDIATE")
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                f"Commit fence guard rejected paired repair begin for {key}"
                            )
                        allowed_r = set(allow_reclaim_reasons)
                        for vs, ve in valid_spans:
                            rows_h = conn.execute(
                                """
                                SELECT status, repair_reason
                                FROM coverage_intervals
                                WHERE provider = ? AND live_mode = ?
                                  AND contract_id = ? AND timeframe = ?
                                  AND status IN ('CORRUPTED', 'TRUNCATED')
                                  AND start_ts < ? AND end_ts > ?
                                """,
                                (*key_params, ve, vs),
                            ).fetchall()
                            for row_h in rows_h:
                                r_st = str(row_h["status"])
                                r_rsn = str(row_h["repair_reason"] or "")
                                if r_rsn in _STRICT_LANE_REPAIR_REASONS:
                                    if r_rsn not in allowed_r or r_st == "TRUNCATED":
                                        raise PairedRepairAbortedError(
                                            f"Strict-lane marker ({r_st}/{r_rsn}) "
                                            "blocks competing begin"
                                        )
                                elif forbid_hard_defects and (
                                    r_st == "TRUNCATED" or r_rsn not in allowed_r
                                ):
                                    raise PairedRepairAbortedError(
                                        f"Hard defect ({r_st}/{r_rsn}) blocks begin"
                                    )
                        fence_seq = self._allocate_fence_seq()
                        self._write_paired_repair_spans_locked(
                            conn,
                            key_params,
                            valid_spans,
                            fence_seq=fence_seq,
                            repair_reason=repair_reason,
                            now_ts=now_ts,
                        )

                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                f"Commit fence guard rejected paired repair begin for {key}"
                            )
                        conn.commit()
                        commit_ok = True
                        return fence_seq
                    except BaseException:
                        if conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=commit_ok,
                        min_ts=eff_min_ts,
                        is_quality_mutation=True,
                    )

    async def begin_paired_repair_spans(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        *,
        repair_reason: str = "repair_in_progress",
        commit_fence_guard: Callable[[], bool] | None = None,
        forbid_hard_defects: bool = False,
        allow_reclaim_reasons: Collection[str] = (),
    ) -> int:
        """Rule B Step 0 (disjoint batch): fence exact spans in one BEGIN IMMEDIATE tx."""
        return await run_in_arbiter(
            self._begin_paired_repair_spans_sync,
            key,
            list(spans),
            repair_reason=repair_reason,
            commit_fence_guard=commit_fence_guard,
            forbid_hard_defects=forbid_hard_defects,
            allow_reclaim_reasons=tuple(allow_reclaim_reasons),
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _highest_overlapping_fence_for_spans_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        fence_seq: int,
    ) -> int | None:
        """Return highest overlapping fence_seq > fence_seq across spans, or None."""
        coalesced = _coalesce_intervals([(int(s), int(e)) for s, e in spans if s < e])
        if not coalesced:
            return None
        key_params = self._key_params(key)
        span_ends = [e for _, e in coalesced]
        n_spans = len(coalesced)
        max_superseded: int | None = None
        fl_rows = conn.execute(
            """
            SELECT start_ts, end_ts, fence_seq
            FROM coverage_fence_log
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND fence_seq > ?
            """,
            (*key_params, int(fence_seq)),
        ).fetchall()
        ci_rows = conn.execute(
            """
            SELECT start_ts, end_ts, fence_seq
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND fence_seq > ?
            """,
            (*key_params, int(fence_seq)),
        ).fetchall()
        for row in (*fl_rows, *ci_rows):
            r_s = int(row["start_ts"])
            r_e = int(row["end_ts"])
            if r_s >= r_e:
                continue
            idx = bisect.bisect_right(span_ends, r_s)
            if idx < n_spans and coalesced[idx][0] < r_e:
                r_seq = int(row["fence_seq"])
                if max_superseded is None or r_seq > max_superseded:
                    max_superseded = r_seq
        return max_superseded

    def _get_repair_fence_spans_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        fence_seq: int,
    ) -> list[tuple[int, int]]:
        """Return coalesced active repair_in_progress spans owned by fence_seq."""
        if fence_seq <= 0:
            return []
        rows = conn.execute(
            """
            SELECT start_ts, end_ts
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND status = 'CORRUPTED'
              AND repair_reason IN ('repair_in_progress', 'derived_15m_barrier_repair')
              AND fence_seq = ?
            """,
            (*self._key_params(key), int(fence_seq)),
        ).fetchall()
        return _coalesce_intervals(
            [
                (int(r["start_ts"]), int(r["end_ts"]))
                for r in rows
                if int(r["start_ts"]) < int(r["end_ts"])
            ]
        )

    def _get_repair_fence_spans_sync(
        self,
        key: StorageDatasetKey,
        fence_seq: int,
    ) -> list[tuple[int, int]]:
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._get_repair_fence_spans_locked(conn, key, fence_seq)

    async def get_repair_fence_spans(
        self,
        key: StorageDatasetKey,
        fence_seq: int,
    ) -> list[tuple[int, int]]:
        """Return coalesced active repair_in_progress spans currently owned by fence_seq."""
        return await run_in_arbiter(
            self._get_repair_fence_spans_sync,
            key,
            fence_seq,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _spans_owned_by_repair_fence_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        fence_seq: int,
    ) -> bool:
        """Return True iff every span is covered by active repair_in_progress rows of fence_seq."""
        target_spans = _coalesce_intervals([(int(s), int(e)) for s, e in spans if s < e])
        if not target_spans:
            return True
        owned = self._get_repair_fence_spans_locked(conn, key, fence_seq)
        return bool(owned) and not _subtract_intervals_fast(target_spans, owned)

    def _spans_owned_by_repair_fence_sync(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        fence_seq: int,
    ) -> bool:
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._spans_owned_by_repair_fence_locked(conn, key, spans, fence_seq)

    def _highest_overlapping_fence_for_spans_sync(
        self,
        key: StorageDatasetKey,
        spans: Sequence[tuple[int, int]],
        fence_seq: int,
    ) -> int | None:
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._highest_overlapping_fence_for_spans_locked(
                conn, key, spans, fence_seq
            )

    def _verify_batch_repair_guards_locked(
        self,
        conn: sqlite3.Connection,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        all_input_spans: Sequence[tuple[int, int]],
        valid_complete_spans: Sequence[tuple[int, int]],
        fence_seq: int,
        eff_status: CoverageStatus,
        check_fence: bool = True,
        commit_fence_guard: Callable[[], bool] | None,
        require_source_complete_key: StorageDatasetKey | None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None,
        require_1m_full_cover: bool,
        forbid_source_complete_key: StorageDatasetKey | None,
    ) -> None:
        if check_fence:
            superseded = self._highest_overlapping_fence_for_spans_locked(
                conn, key, all_input_spans, fence_seq
            )
            if superseded is not None:
                raise PairedRepairAbortedError(
                    f"Repair fence {fence_seq} superseded by {superseded} for {key}"
                )
        if commit_fence_guard is not None and not commit_fence_guard():
            raise PairedRepairAbortedError(
                f"Commit fence guard rejected coverage write for {key}"
            )
        if require_source_complete_key is not None and valid_complete_spans:
            src_verified = self._get_verified_complete_spans_locked(
                conn, require_source_complete_key
            )
            uncovered = _subtract_intervals_fast(valid_complete_spans, src_verified)
            if uncovered:
                u_s, u_e = uncovered[0]
                raise PairedRepairAbortedError(
                    f"Source coverage {require_source_complete_key} is not "
                    f"verified COMPLETE over [{u_s}, {u_e})"
                )
        eff_req_src = (
            require_source_complete_key if valid_complete_spans else None
        )
        eff_req_snap = (
            require_source_snapshot if valid_complete_spans else None
        )
        extra_guard_spans = _subtract_intervals_fast(
            all_input_spans, [(start_ts, end_ts)] if start_ts < end_ts else []
        )
        guard_windows = (
            [(start_ts, end_ts)] if start_ts < end_ts else []
        ) + extra_guard_spans
        for g_s, g_e in guard_windows:
            self._verify_repair_guards_locked(
                conn,
                key,
                g_s,
                g_e,
                status=eff_status,
                repair_fence_seq=None,
                commit_fence_guard=None,
                require_source_complete_key=eff_req_src,
                require_source_snapshot=eff_req_snap,
                require_1m_verified_ancient=require_1m_verified_ancient,
                require_1m_full_cover=require_1m_full_cover,
                forbid_source_complete_key=forbid_source_complete_key,
            )

    def _commit_paired_repair_spans_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        fence_seq: int,
        extra_gap_spans: Sequence[tuple[int, int]] = (),
        extra_complete_spans: Sequence[tuple[int, int]] = (),
        clear_provider_gaps: bool = True,
        commit_fence_guard: Callable[[], bool] | None = None,
        require_source_complete_key: StorageDatasetKey | None = None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None = None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        watermark_bar_time: int | None = None,
        require_source_no_pending_fences: tuple[StorageDatasetKey, int, int] | None = None,
        commit_guard_cm: Callable[[int | None], AbstractContextManager[bool]] | None = None,
        expected_target_parquet_stamp: ScopedStamp | None = None,
        receipt_cutoff_ts: int | None = None,
        out_receipt: list[dict[str, Any]] | None = None,
    ) -> None:
        """Atomically commit extra_gap_spans and extra_complete_spans in one transaction."""
        if start_ts > end_ts:
            raise ValueError(f"start_ts ({start_ts}) must be <= end_ts ({end_ts})")
        if watermark_bar_time is not None:
            watermark_bar_time = _validate_sqlite_int64(
                watermark_bar_time, "watermark_bar_time"
            )
        valid_gap_spans: list[tuple[int, int]] = []
        for g_s, g_e in extra_gap_spans:
            if g_s > g_e:
                raise ValueError(f"gap span start_ts ({g_s}) must be <= end_ts ({g_e})")
            if g_s < g_e:
                valid_gap_spans.append((int(g_s), int(g_e)))
        valid_complete_spans: list[tuple[int, int]] = []
        for c_s, c_e in extra_complete_spans:
            if c_s > c_e:
                raise ValueError(f"complete span start_ts ({c_s}) must be <= end_ts ({c_e})")
            if c_s < c_e:
                valid_complete_spans.append((int(c_s), int(c_e)))

        now_ts = self._now_utc()
        key_params = self._key_params(key)
        eff_min_ts = min(
            [
                *([start_ts] if start_ts < end_ts else []),
                *(s for s, _ in valid_gap_spans),
                *(s for s, _ in valid_complete_spans),
            ]
            or [start_ts]
        )
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock:
            coord = self._coordinator
            commit_ok = False
            if coord is not None:
                coord.begin_write(key, min_ts=eff_min_ts)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    started_tx = False
                    try:
                        if not conn.in_transaction:
                            conn.execute("BEGIN IMMEDIATE")
                            started_tx = True

                        eff_status: CoverageStatus = (
                            "COMPLETE" if valid_complete_spans else "PROVIDER_GAP"
                        )
                        all_input_spans = _coalesce_intervals(
                            ([(start_ts, end_ts)] if start_ts < end_ts else [])
                            + valid_gap_spans
                            + valid_complete_spans
                        )
                        self._verify_batch_repair_guards_locked(
                            conn,
                            key,
                            start_ts,
                            end_ts,
                            all_input_spans=all_input_spans,
                            valid_complete_spans=valid_complete_spans,
                            fence_seq=fence_seq,
                            eff_status=eff_status,
                            check_fence=True,
                            commit_fence_guard=commit_fence_guard,
                            require_source_complete_key=require_source_complete_key,
                            require_source_snapshot=require_source_snapshot,
                            require_1m_verified_ancient=require_1m_verified_ancient,
                            require_1m_full_cover=require_1m_full_cover,
                            forbid_source_complete_key=forbid_source_complete_key,
                        )
                        if valid_complete_spans and not self._spans_owned_by_repair_fence_locked(
                            conn, key, valid_complete_spans, fence_seq
                        ):
                            raise PairedRepairAbortedError(
                                f"Repair fence {fence_seq} does not own all "
                                f"extra_complete_spans for {key}"
                            )

                        if not valid_gap_spans and not valid_complete_spans:
                            if started_tx and conn.in_transaction:
                                conn.commit()
                            commit_ok = True
                            return

                        rows = conn.execute(
                            """
                            SELECT id, start_ts, end_ts, status, quarantined_count, truncated,
                                   provider_gap, fence_seq, repair_reason
                            FROM coverage_intervals
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                            ORDER BY start_ts ASC, id ASC
                            """,
                            key_params,
                        ).fetchall()

                        complete_rows_with_id: list[tuple[int, int, int, int, str]] = []
                        non_complete_rows: list[sqlite3.Row] = []
                        for row in rows:
                            if row["status"] == "COMPLETE":
                                complete_rows_with_id.append(
                                    (
                                        int(row["id"]),
                                        int(row["start_ts"]),
                                        int(row["end_ts"]),
                                        int(row["fence_seq"]),
                                        str(row["repair_reason"] or ""),
                                    )
                                )
                            else:
                                non_complete_rows.append(row)

                        clearable_rows = [
                            row
                            for row in non_complete_rows
                            if int(row["fence_seq"]) == fence_seq
                            or (clear_provider_gaps and row["status"] == "PROVIDER_GAP")
                        ]
                        clearable_ids = {int(row["id"]) for row in clearable_rows}
                        blocking_other_rows = [
                            row
                            for row in non_complete_rows
                            if int(row["id"]) not in clearable_ids
                        ]
                        protected_other = [
                            (int(row["start_ts"]), int(row["end_ts"]))
                            for row in blocking_other_rows
                        ]

                        complete_ranges = [
                            (c_s, c_e) for _, c_s, c_e, _, _ in complete_rows_with_id
                        ]
                        pending_gap_pieces = _subtract_intervals_many(
                            _subtract_intervals_fast(valid_gap_spans, protected_other),
                            complete_ranges,
                        )
                        pending_complete_pieces = _subtract_intervals_fast(
                            valid_complete_spans, protected_other
                        )
                        final_gap_pieces = _subtract_intervals_fast(
                            pending_gap_pieces, pending_complete_pieces
                        )

                        if not final_gap_pieces and not pending_complete_pieces:
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return

                        all_written_pieces = _coalesce_intervals(
                            final_gap_pieces + pending_complete_pieces
                        )
                        self._trim_non_complete_rows_locked(
                            conn,
                            key_params,
                            clearable_rows,
                            all_written_pieces,
                            now_ts,
                        )

                        if complete_rows_with_id or pending_complete_pieces:
                            self._apply_complete_mutations_locked(
                                conn,
                                key_params,
                                complete_rows_with_id,
                                now_ts,
                                cut_spans=pending_gap_pieces,
                                new_complete_pieces=pending_complete_pieces,
                                new_fence_seq=int(fence_seq),
                                new_reason="paired_repair_complete",
                            )

                        if final_gap_pieces:
                            eff_gap_seq = int(fence_seq)
                            conn.executemany(
                                """
                                INSERT INTO coverage_intervals (
                                    provider, live_mode, contract_id, timeframe,
                                    start_ts, end_ts, status, quarantined_count,
                                    truncated, provider_gap, updated_at_utc,
                                    fence_seq, repair_reason
                                ) VALUES (
                                    ?, ?, ?, ?, ?, ?, 'PROVIDER_GAP', 0, 0, 1,
                                    ?, ?, 'paired_repair_gap'
                                )
                                """,
                                [
                                    (*key_params, g_s, g_e, now_ts, eff_gap_seq)
                                    for g_s, g_e in final_gap_pieces
                                ],
                            )

                        if fence_seq > 0:
                            fence_log_rows: list[tuple[Any, ...]] = [
                                (
                                    *key_params,
                                    g_s,
                                    g_e,
                                    int(fence_seq),
                                    "PROVIDER_GAP",
                                    now_ts,
                                )
                                for g_s, g_e in final_gap_pieces
                            ]
                            fence_log_rows.extend(
                                (
                                    *key_params,
                                    c_s,
                                    c_e,
                                    int(fence_seq),
                                    "COMPLETE",
                                    now_ts,
                                )
                                for c_s, c_e in pending_complete_pieces
                            )
                            if fence_log_rows:
                                conn.executemany(
                                    """
                                    INSERT INTO coverage_fence_log (
                                        provider, live_mode, contract_id, timeframe,
                                        start_ts, end_ts, fence_seq, status, created_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    fence_log_rows,
                                )

                        self._verify_batch_repair_guards_locked(
                            conn,
                            key,
                            start_ts,
                            end_ts,
                            all_input_spans=all_input_spans,
                            valid_complete_spans=valid_complete_spans,
                            fence_seq=fence_seq,
                            eff_status=eff_status,
                            check_fence=False,
                            commit_fence_guard=commit_fence_guard,
                            require_source_complete_key=require_source_complete_key,
                            require_source_snapshot=require_source_snapshot,
                            require_1m_verified_ancient=require_1m_verified_ancient,
                            require_1m_full_cover=require_1m_full_cover,
                            forbid_source_complete_key=forbid_source_complete_key,
                        )
                        if watermark_bar_time is not None:
                            conn.execute(
                                """
                                INSERT INTO feed_watermarks (
                                    provider, live_mode, contract_id, timeframe,
                                    last_closed_bar_time, updated_at_utc
                                ) VALUES (?, ?, ?, ?, ?, ?)
                                ON CONFLICT (provider, live_mode, contract_id, timeframe)
                                DO UPDATE SET
                                    last_closed_bar_time = MAX(
                                        feed_watermarks.last_closed_bar_time,
                                        excluded.last_closed_bar_time
                                    ),
                                    updated_at_utc = excluded.updated_at_utc
                                """,
                                (*key_params, watermark_bar_time, now_ts),
                            )

                        if require_source_no_pending_fences is not None:
                            src_k, src_s, src_e = require_source_no_pending_fences
                            src_pf = conn.execute(
                                """
                                SELECT 1 FROM startup_pending_fences
                                WHERE provider = ? AND live_mode = ?
                                  AND contract_id = ? AND timeframe = ?
                                  AND (reason IN ('unknown_floor', 'unreadable_journal')
                                       OR (start_ts < ? AND end_ts > ?))
                                LIMIT 1
                                """,
                                (*self._key_params(src_k), int(src_e), int(src_s)),
                            ).fetchone()
                            if src_pf is not None:
                                raise PairedRepairAbortedError(
                                    f"Source {src_k} has overlapping startup_pending_fences"
                                )
                        _cov_snap: tuple[int, int] | None = None
                        _rc_cut = 0
                        if out_receipt is not None and valid_complete_spans:
                            _rc_min_s = min(s for s, _ in valid_complete_spans)
                            _rc_cut = (
                                int(receipt_cutoff_ts)
                                if receipt_cutoff_ts is not None
                                else max(e for _, e in valid_complete_spans)
                            )
                            _cov_snap = self._capture_coverage_snapshot_locked(
                                conn, key, _rc_min_s, _rc_cut
                            )
                        if commit_guard_cm is not None:
                            with commit_guard_cm(eff_min_ts) as _guard_ok:
                                if not _guard_ok:
                                    raise PairedRepairAbortedError(
                                        "Unified source+target commit_guard_cm rejected "
                                        f"commit for {key}"
                                    )
                                conn.commit()
                                commit_ok = True
                        else:
                            conn.commit()
                            commit_ok = True
                    except BaseException:
                        if conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    if valid_complete_spans:
                        if out_receipt is not None and commit_ok:
                            _rc_cut = (
                                int(receipt_cutoff_ts)
                                if receipt_cutoff_ts is not None
                                else max(e for _, e in valid_complete_spans)
                            )
                            _post_stamp = coord.end_write_and_capture_stamp(
                                key,
                                committed=True,
                                min_ts=eff_min_ts,
                                is_quality_mutation=True,
                                stamp_cutoffs=[(key, _rc_cut)],
                            )
                            if (
                                _post_stamp is not None
                                and _cov_snap is not None
                                and (
                                    expected_target_parquet_stamp is None
                                    or _post_stamp
                                    == ((key, expected_target_parquet_stamp[0][1] + 1),)
                                )
                            ):
                                out_receipt.append(
                                    {
                                        "target_scoped_stamp": _post_stamp,
                                        "coverage_snapshot": _cov_snap,
                                        "committed_spans": tuple(valid_complete_spans),
                                        "cutoff_ts": _rc_cut,
                                        "fence_seq": int(fence_seq),
                                    }
                                )
                        else:
                            coord.end_write(
                                key,
                                committed=commit_ok,
                                min_ts=eff_min_ts,
                                is_quality_mutation=True,
                            )
                    else:
                        coord.end_write(
                            key,
                            committed=commit_ok,
                            min_ts=eff_min_ts,
                        )

    async def commit_paired_repair(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
        *,
        fence_seq: int,
        parquet_write: Callable[[], Any] | None,
        post_parquet_hook: Callable[[], Any] | None = None,
        clear_provider_gaps: bool = True,
        terminal_status: CoverageStatus = "COMPLETE",
        truncated: bool = False,
        provider_gap: bool = False,
        partial_complete_start: int | None = None,
        extra_complete_spans: Sequence[tuple[int, int]] | None = None,
        extra_gap_spans: Sequence[tuple[int, int]] | None = None,
        commit_fence_guard: Callable[[], bool] | None = None,
        require_source_complete_key: StorageDatasetKey | None = None,
        require_source_snapshot: tuple[StorageDatasetKey, int, int] | None = None,
        require_1m_verified_ancient: tuple[StorageDatasetKey, int] | None = None,
        require_1m_full_cover: bool = True,
        forbid_source_complete_key: StorageDatasetKey | None = None,
        watermark_bar_time: int | None = None,
        require_source_no_pending_fences: tuple[StorageDatasetKey, int, int] | None = None,
        commit_guard_cm: Callable[[int | None], AbstractContextManager[bool]] | None = None,
        commit_guard_cm_factory: Callable[
            [ScopedStamp | None], Callable[[int | None], AbstractContextManager[bool]]
        ]
        | None = None,
        expected_target_parquet_stamp_ref: list[ScopedStamp | None] | None = None,
        receipt_cutoff_ts: int | None = None,
        out_receipt: list[dict[str, Any]] | None = None,
    ) -> bool:
        """Rule B Step 1+2: Hold quality lock across ownership check, Parquet, and SQLite commit."""
        has_extra_spans = extra_complete_spans is not None or extra_gap_spans is not None
        extra_complete_list = [
            (int(s), int(e)) for s, e in (extra_complete_spans or ()) if s < e
        ]
        guard_spans: list[tuple[int, int]] = (
            [(start_ts, end_ts)] if start_ts < end_ts else []
        )
        if has_extra_spans:
            guard_spans.extend(
                (int(s), int(e)) for s, e in (extra_gap_spans or ()) if s < e
            )
            guard_spans.extend(extra_complete_list)

        quality_lock = (
            self._coordinator.dataset_quality_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        async with quality_lock:
            if has_extra_spans:
                superseded = await run_in_arbiter(
                    self._highest_overlapping_fence_for_spans_sync,
                    key,
                    guard_spans,
                    fence_seq,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
                if superseded is not None:
                    return False
                if extra_complete_list:
                    owned = await run_in_arbiter(
                        self._spans_owned_by_repair_fence_sync,
                        key,
                        extra_complete_list,
                        fence_seq,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                    if not owned:
                        return False
            else:
                max_seq = await run_in_arbiter(
                    self._max_overlapping_fence_seq_sync,
                    key,
                    start_ts,
                    end_ts,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
                if max_seq > fence_seq:
                    return False
            if commit_fence_guard is not None and not commit_fence_guard():
                return False
            if parquet_write is not None:
                def _repair_fence_guard() -> bool:
                    with self._lock:
                        conn = self._ensure_conn_locked()
                        if has_extra_spans:
                            if (
                                self._highest_overlapping_fence_for_spans_locked(
                                    conn, key, guard_spans, fence_seq
                                )
                                is not None
                            ):
                                return False
                            if extra_complete_list and not self._spans_owned_by_repair_fence_locked(
                                conn, key, extra_complete_list, fence_seq
                            ):
                                return False
                            return True
                        return (
                            self._max_overlapping_fence_seq_locked(conn, key, start_ts, end_ts)
                            <= fence_seq
                        )

                guard_ctx = (
                    self._coordinator.active_fence_guard(_repair_fence_guard)
                    if self._coordinator is not None
                    else contextlib.nullcontext()
                )
                with guard_ctx:
                    res = parquet_write()
                    if asyncio.iscoroutine(res) or isinstance(res, asyncio.Future):
                        await res
            if post_parquet_hook is not None:
                hook_res = post_parquet_hook()
                if asyncio.iscoroutine(hook_res) or isinstance(hook_res, asyncio.Future):
                    await hook_res
            if commit_fence_guard is not None and not commit_fence_guard():
                return False
            try:
                if extra_complete_spans is not None or extra_gap_spans is not None:
                    await run_in_arbiter(
                        self._commit_paired_repair_spans_sync,
                        key,
                        start_ts,
                        end_ts,
                        fence_seq=fence_seq,
                        extra_gap_spans=extra_gap_spans or (),
                        extra_complete_spans=extra_complete_spans or (),
                        clear_provider_gaps=clear_provider_gaps,
                        commit_fence_guard=commit_fence_guard,
                        require_source_complete_key=require_source_complete_key,
                        require_source_snapshot=require_source_snapshot,
                        require_1m_verified_ancient=require_1m_verified_ancient,
                        require_1m_full_cover=require_1m_full_cover,
                        forbid_source_complete_key=forbid_source_complete_key,
                        watermark_bar_time=watermark_bar_time,
                        require_source_no_pending_fences=require_source_no_pending_fences,
                        commit_guard_cm=(
                            commit_guard_cm_factory(
                                expected_target_parquet_stamp_ref[0]
                                if expected_target_parquet_stamp_ref
                                else None
                            )
                            if commit_guard_cm_factory is not None
                            else commit_guard_cm
                        ),
                        expected_target_parquet_stamp=(
                            expected_target_parquet_stamp_ref[0]
                            if expected_target_parquet_stamp_ref
                            else None
                        ),
                        receipt_cutoff_ts=receipt_cutoff_ts,
                        out_receipt=out_receipt,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                    return True
                if partial_complete_start is not None:
                    await self.record_coverage(
                        key,
                        start_ts,
                        partial_complete_start,
                        status="TRUNCATED",
                        truncated=True,
                        fence_seq=fence_seq,
                        repair_reason="paired_repair_truncated",
                        repair_fence_seq=fence_seq,
                        clear_provider_gaps=clear_provider_gaps,
                        commit_fence_guard=commit_fence_guard,
                        _quality_lock_held=True,
                    )
                    await self.record_coverage(
                        key,
                        partial_complete_start,
                        end_ts,
                        status="COMPLETE",
                        heal_existing=True,
                        fence_seq=fence_seq,
                        repair_reason="paired_repair_complete",
                        repair_fence_seq=fence_seq,
                        clear_provider_gaps=clear_provider_gaps,
                        commit_fence_guard=commit_fence_guard,
                        require_source_complete_key=require_source_complete_key,
                        _quality_lock_held=True,
                    )
                    return True
                await self.record_coverage(
                    key,
                    start_ts,
                    end_ts,
                    status=terminal_status,
                    truncated=truncated,
                    provider_gap=provider_gap,
                    heal_existing=(terminal_status == "COMPLETE"),
                    fence_seq=fence_seq,
                    repair_reason=(
                        "paired_repair_complete"
                        if terminal_status == "COMPLETE"
                        else f"paired_repair_{terminal_status.lower()}"
                    ),
                    repair_fence_seq=fence_seq,
                    clear_provider_gaps=clear_provider_gaps,
                    commit_fence_guard=commit_fence_guard,
                    require_source_complete_key=(
                        require_source_complete_key if terminal_status == "COMPLETE" else None
                    ),
                    require_source_snapshot=(
                        require_source_snapshot if terminal_status == "COMPLETE" else None
                    ),
                    require_1m_verified_ancient=require_1m_verified_ancient,
                    require_1m_full_cover=require_1m_full_cover,
                    forbid_source_complete_key=forbid_source_complete_key,
                    _quality_lock_held=True,
                )
            except PairedRepairAbortedError:
                return False
            except sqlite3.Error as exc:
                logger.warning(
                    "commit_paired_repair rolled back after SQLite error for %s [%s, %s): %s",
                    key,
                    start_ts,
                    end_ts,
                    exc,
                )
                return False
            return True

    def _fetch_coverage_intervals_locked(
        self, conn: sqlite3.Connection, key: StorageDatasetKey
    ) -> list[CoverageInterval]:
        rows = conn.execute(
            """
            SELECT id, provider, live_mode, contract_id, timeframe,
                   start_ts, end_ts, status, quarantined_count,
                   truncated, provider_gap, updated_at_utc, repair_reason, fence_seq
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
            ORDER BY start_ts ASC, end_ts ASC, id ASC
            """,
            self._key_params(key),
        ).fetchall()
        return [
            CoverageInterval(
                provider=row["provider"],
                live_mode=bool(row["live_mode"]),
                contract_id=row["contract_id"],
                timeframe=row["timeframe"],
                start_ts=int(row["start_ts"]),
                end_ts=int(row["end_ts"]),
                status=row["status"],
                quarantined_count=int(row["quarantined_count"]),
                truncated=bool(row["truncated"]),
                provider_gap=bool(row["provider_gap"]),
                updated_at_utc=int(row["updated_at_utc"]),
                repair_reason=str(row["repair_reason"] or ""),
                id=int(row["id"]),
                fence_seq=int(row["fence_seq"]),
            )
            for row in rows
        ]

    def _get_coverage_intervals_sync(self, key: StorageDatasetKey) -> list[CoverageInterval]:
        with self._lock:
            conn = self._ensure_conn_locked()
            return self._fetch_coverage_intervals_locked(conn, key)

    async def get_coverage_intervals(self, key: StorageDatasetKey) -> list[CoverageInterval]:
        """Return sorted coverage intervals for the dataset key."""
        return await run_in_arbiter(
            self._get_coverage_intervals_sync,
            key,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _get_coverage_intervals_batch_sync(
        self, keys: Sequence[StorageDatasetKey]
    ) -> dict[StorageDatasetKey, list[CoverageInterval]]:
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        if len(unique_keys) == 1:
            key = unique_keys[0]
            return {key: self._get_coverage_intervals_sync(key)}
        result: dict[StorageDatasetKey, list[CoverageInterval]] = {k: [] for k in unique_keys}
        with self._lock:
            conn = self._ensure_conn_locked()
            started_tx = False
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN DEFERRED")
                    started_tx = True
                for key in unique_keys:
                    # Route via _get_coverage_intervals_sync (re-entering RLock onto the same
                    # BEGIN DEFERRED conn and calling _fetch_coverage_intervals_locked) so
                    # existing stall hooks on _get_coverage_intervals_sync remain compatible.
                    result[key] = self._get_coverage_intervals_sync(key)
            finally:
                if started_tx and conn.in_transaction:
                    conn.rollback()
        return result

    async def get_coverage_intervals_batch(
        self, keys: Sequence[StorageDatasetKey]
    ) -> dict[StorageDatasetKey, list[CoverageInterval]]:
        """Return sorted coverage intervals for all keys from one atomic read snapshot."""
        return await run_in_arbiter(
            self._get_coverage_intervals_batch_sync,
            keys,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _compute_missing_ranges_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> list[tuple[int, int]]:
        if start_ts >= end_ts:
            return []
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT start_ts, end_ts
                FROM coverage_intervals
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                  AND status = 'COMPLETE'
                ORDER BY start_ts ASC, end_ts ASC
                """,
                self._key_params(key),
            ).fetchall()

        missing = [(start_ts, end_ts)]
        for row in rows:
            missing = _subtract_interval(missing, int(row["start_ts"]), int(row["end_ts"]))
            if not missing:
                break
        return missing

    async def compute_missing_ranges(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> list[tuple[int, int]]:
        """Return sorted sub-ranges of [start_ts, end_ts] not covered by COMPLETE intervals."""
        return await run_in_arbiter(
            self._compute_missing_ranges_sync,
            key,
            start_ts,
            end_ts,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _is_interval_complete_sync(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> bool:
        if start_ts > end_ts:
            return False
        if start_ts < end_ts and self._compute_missing_ranges_sync(key, start_ts, end_ts):
            return False
        with self._lock:
            conn = self._ensure_conn_locked()
            if start_ts < end_ts:
                row = conn.execute(
                    """
                    SELECT 1 FROM coverage_intervals
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                      AND status != 'COMPLETE'
                      AND start_ts < ? AND end_ts > ?
                    LIMIT 1
                    """,
                    (*self._key_params(key), end_ts, start_ts),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT 1 FROM coverage_intervals
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                      AND status != 'COMPLETE'
                      AND start_ts < ? AND end_ts > ?
                    LIMIT 1
                    """,
                    (*self._key_params(key), start_ts, start_ts),
                ).fetchone()
        return row is None

    async def is_interval_complete(
        self,
        key: StorageDatasetKey,
        start_ts: int,
        end_ts: int,
    ) -> bool:
        """Return True iff [start_ts, end_ts] is fully COMPLETE with zero non-COMPLETE overlap."""
        return await run_in_arbiter(
            self._is_interval_complete_sync,
            key,
            start_ts,
            end_ts,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _record_quality_issues_sync(
        self,
        key: StorageDatasetKey,
        issues: Sequence[QualityIssueInput],
        *,
        deduplicate: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int:
        if not issues:
            return 0
        now_ts = self._now_utc()
        key_params = self._key_params(key)
        inserted = 0
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                if commit_fence_guard is not None and not commit_fence_guard():
                    if conn.in_transaction:
                        conn.rollback()
                    return 0
                rows_to_insert: list[tuple[Any, ...]] = []
                for issue in issues:
                    safe_bar_time = _clamp_sqlite_int64(issue.bar_time)
                    if deduplicate:
                        existing = conn.execute(
                            """
                            SELECT 1 FROM data_quality_issues
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                              AND bar_time IS ? AND issue_code = ?
                            LIMIT 1
                            """,
                            (*key_params, safe_bar_time, issue.issue_code),
                        ).fetchone()
                        if existing is not None:
                            continue
                    rows_to_insert.append(
                        (
                            *key_params,
                            safe_bar_time,
                            _clamp_sqlite_int64(issue.interval_start),
                            _clamp_sqlite_int64(issue.interval_end),
                            issue.issue_code,
                            issue.detail,
                            issue.raw_payload[:_MAX_RAW_PAYLOAD_CHARS],
                            now_ts,
                        )
                    )
                if rows_to_insert:
                    if commit_fence_guard is not None and not commit_fence_guard():
                        if conn.in_transaction:
                            conn.rollback()
                        return 0
                    conn.executemany(
                        """
                        INSERT INTO data_quality_issues (
                            provider, live_mode, contract_id, timeframe,
                            bar_time, interval_start, interval_end,
                            issue_code, detail, raw_payload, created_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        rows_to_insert,
                    )
                    if commit_fence_guard is not None and not commit_fence_guard():
                        if conn.in_transaction:
                            conn.rollback()
                        return 0
                    conn.commit()
                    inserted = len(rows_to_insert)
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
        return inserted

    async def record_quality_issues(
        self,
        key: StorageDatasetKey,
        issues: Sequence[QualityIssueInput],
        *,
        deduplicate: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int:
        """Persist quarantined OHLCV validation issues for auditability."""
        return await run_in_arbiter(
            self._record_quality_issues_sync,
            key,
            issues,
            deduplicate=deduplicate,
            commit_fence_guard=commit_fence_guard,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _list_quality_issues_sync(
        self,
        key: StorageDatasetKey | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        safe_limit = max(1, int(limit))
        with self._lock:
            conn = self._ensure_conn_locked()
            if key is not None:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           bar_time, interval_start, interval_end,
                           issue_code, detail, raw_payload, created_at_utc
                    FROM data_quality_issues
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (*self._key_params(key), safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           bar_time, interval_start, interval_end,
                           issue_code, detail, raw_payload, created_at_utc
                    FROM data_quality_issues
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (safe_limit,),
                ).fetchall()
            return [
                {
                    "id": int(row["id"]),
                    "provider": row["provider"],
                    "live_mode": bool(row["live_mode"]),
                    "contract_id": row["contract_id"],
                    "timeframe": row["timeframe"],
                    "bar_time": row["bar_time"],
                    "interval_start": row["interval_start"],
                    "interval_end": row["interval_end"],
                    "issue_code": row["issue_code"],
                    "detail": row["detail"],
                    "raw_payload": row["raw_payload"],
                    "created_at_utc": int(row["created_at_utc"]),
                }
                for row in rows
            ]

    async def list_quality_issues(
        self,
        key: StorageDatasetKey | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List recent quarantined OHLCV quality issues."""
        return await run_in_arbiter(
            self._list_quality_issues_sync,
            key,
            limit,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    def _get_quality_summary_sync(self) -> dict[str, Any]:
        with self._lock:
            conn = self._ensure_conn_locked()
            quarantined_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM data_quality_issues"
            ).fetchone()
            cov_rows = conn.execute(
                """
                SELECT status, COUNT(*) AS cnt
                FROM coverage_intervals
                WHERE status IN ('CORRUPTED', 'TRUNCATED', 'PROVIDER_GAP')
                GROUP BY status
                """
            ).fetchall()
            code_rows = conn.execute(
                """
                SELECT issue_code, COUNT(*) AS cnt
                FROM data_quality_issues
                GROUP BY issue_code
                ORDER BY issue_code ASC
                """
            ).fetchall()

        status_counts = {str(row["status"]): int(row["cnt"]) for row in cov_rows}
        by_issue_code = {str(row["issue_code"]): int(row["cnt"]) for row in code_rows}
        return {
            "quarantined_bars": int(quarantined_row["cnt"]) if quarantined_row else 0,
            "corrupted_intervals": status_counts.get("CORRUPTED", 0),
            "truncated_intervals": status_counts.get("TRUNCATED", 0),
            "provider_gap_intervals": status_counts.get("PROVIDER_GAP", 0),
            "by_issue_code": by_issue_code,
        }

    async def get_quality_summary(self) -> dict[str, Any]:
        """Return aggregated data quality counters for /api/status."""
        return await run_in_arbiter(
            self._get_quality_summary_sync,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    def _get_watermark_sync(self, key: StorageDatasetKey) -> FeedWatermark | None:
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe,
                       last_closed_bar_time, updated_at_utc
                FROM feed_watermarks
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                """,
                self._key_params(key),
            ).fetchone()
            if row is None:
                return None
            return FeedWatermark(
                provider=str(row["provider"]),
                live_mode=bool(row["live_mode"]),
                contract_id=str(row["contract_id"]),
                timeframe=str(row["timeframe"]),
                last_closed_bar_time=int(row["last_closed_bar_time"]),
                updated_at_utc=int(row["updated_at_utc"]),
            )

    async def get_watermark(self, key: StorageDatasetKey) -> FeedWatermark | None:
        """Return the persistent closed-bar watermark for a dataset key, or None."""
        return await run_in_arbiter(
            self._get_watermark_sync,
            key,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    def _upsert_watermark_sync(
        self,
        key: StorageDatasetKey,
        last_closed_bar_time: int,
        *,
        force: bool = False,
        commit_guard_cm: Callable[[], contextlib.AbstractContextManager[bool]] | None = None,
    ) -> FeedWatermark | None:
        if isinstance(last_closed_bar_time, bool) or not isinstance(last_closed_bar_time, int):
            raise ValueError("last_closed_bar_time must be an integer Unix timestamp")
        if not (_SQLITE_INT64_MIN <= last_closed_bar_time <= _SQLITE_INT64_MAX):
            raise ValueError("last_closed_bar_time out of SQLite int64 range")

        now_ts = self._now_utc()
        key_params = self._key_params(key)
        if force:
            upsert_sql = """
                INSERT INTO feed_watermarks (
                    provider, live_mode, contract_id, timeframe,
                    last_closed_bar_time, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (provider, live_mode, contract_id, timeframe) DO UPDATE SET
                    last_closed_bar_time = excluded.last_closed_bar_time,
                    updated_at_utc = excluded.updated_at_utc
                """
        else:
            upsert_sql = """
                INSERT INTO feed_watermarks (
                    provider, live_mode, contract_id, timeframe,
                    last_closed_bar_time, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (provider, live_mode, contract_id, timeframe) DO UPDATE SET
                    last_closed_bar_time = MAX(
                        feed_watermarks.last_closed_bar_time,
                        excluded.last_closed_bar_time
                    ),
                    updated_at_utc = excluded.updated_at_utc
                """
        with self._lock:
            conn = self._ensure_conn_locked()
            if commit_guard_cm is not None:
                with commit_guard_cm() as allowed:
                    if not allowed:
                        return None
                    try:
                        conn.execute(upsert_sql, (*key_params, last_closed_bar_time, now_ts))
                        conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
            else:
                conn.execute(upsert_sql, (*key_params, last_closed_bar_time, now_ts))
                conn.commit()
            row = conn.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe,
                       last_closed_bar_time, updated_at_utc
                FROM feed_watermarks
                WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                """,
                key_params,
            ).fetchone()
            if row is None:
                raise RuntimeError("Failed to read persisted feed watermark after upsert")
            return FeedWatermark(
                provider=str(row["provider"]),
                live_mode=bool(row["live_mode"]),
                contract_id=str(row["contract_id"]),
                timeframe=str(row["timeframe"]),
                last_closed_bar_time=int(row["last_closed_bar_time"]),
                updated_at_utc=int(row["updated_at_utc"]),
            )

    async def upsert_watermark(
        self,
        key: StorageDatasetKey,
        last_closed_bar_time: int,
        *,
        force: bool = False,
        commit_guard_cm: Callable[[], contextlib.AbstractContextManager[bool]] | None = None,
    ) -> FeedWatermark | None:
        """Persist a closed-bar watermark (advancing monotonically unless force=True)."""
        return await self._run_arbiter(
            self._upsert_watermark_sync,
            key,
            last_closed_bar_time,
            force=force,
            commit_guard_cm=commit_guard_cm,
            op_default_class=PriorityClass.P0,
        )

    def _list_watermarks_sync(
        self,
        *,
        provider: str | None = None,
        live_mode: bool | None = None,
        contract_id: str | None = None,
    ) -> list[FeedWatermark]:
        norm_provider = provider.strip().lower() if provider is not None else None
        norm_live = int(bool(live_mode)) if live_mode is not None else None
        norm_contract = contract_id.strip().upper() if contract_id is not None else None

        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe,
                       last_closed_bar_time, updated_at_utc
                FROM feed_watermarks
                WHERE (? IS NULL OR provider = ?)
                  AND (? IS NULL OR live_mode = ?)
                  AND (? IS NULL OR contract_id = ?)
                ORDER BY provider ASC, live_mode ASC, contract_id ASC, timeframe ASC
                """,
                (
                    norm_provider,
                    norm_provider,
                    norm_live,
                    norm_live,
                    norm_contract,
                    norm_contract,
                ),
            ).fetchall()
            return [
                FeedWatermark(
                    provider=str(row["provider"]),
                    live_mode=bool(row["live_mode"]),
                    contract_id=str(row["contract_id"]),
                    timeframe=str(row["timeframe"]),
                    last_closed_bar_time=int(row["last_closed_bar_time"]),
                    updated_at_utc=int(row["updated_at_utc"]),
                )
                for row in rows
            ]

    async def list_watermarks(
        self,
        *,
        provider: str | None = None,
        live_mode: bool | None = None,
        contract_id: str | None = None,
    ) -> list[FeedWatermark]:
        """List persisted closed-bar watermarks with optional filters."""
        return await self._run_arbiter(
            self._list_watermarks_sync,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            op_default_class=PriorityClass.P1,
        )

    @staticmethod
    def _row_to_startup_pending_fence(row: sqlite3.Row) -> StartupPendingFence:
        return StartupPendingFence(
            id=int(row["id"]),
            provider=str(row["provider"]),
            live_mode=bool(row["live_mode"]),
            contract_id=str(row["contract_id"]),
            timeframe=str(row["timeframe"]),
            start_ts=int(row["start_ts"]),
            end_ts=int(row["end_ts"]),
            reason=str(row["reason"]),
            created_at_utc=int(row["created_at_utc"]),
        )

    def _add_startup_pending_fences_sync(
        self,
        key: StorageDatasetKey,
        intervals: Sequence[tuple[int, int, str]],
        *,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int:
        clean_items: list[tuple[int, int, str]] = []
        for s_ts, e_ts, reason in intervals:
            s_val = _validate_sqlite_int64(int(s_ts), "start_ts")
            e_val = _validate_sqlite_int64(int(e_ts), "end_ts")
            if e_val <= s_val:
                continue
            clean_items.append((s_val, e_val, _validate_non_empty_str(reason, "reason")))
        if not clean_items:
            return 0
        min_s = min(s_val for s_val, _, _ in clean_items)
        coord = self._coordinator
        quality_thread_lock = (
            coord.get_quality_thread_lock(key) if coord is not None else contextlib.nullcontext()
        )
        inserted = 0
        committed = False
        with quality_thread_lock:
            if coord is not None:
                coord.begin_write(key, min_ts=min_s)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    started_tx = False
                    if not conn.in_transaction:
                        conn.execute("BEGIN IMMEDIATE")
                        started_tx = True
                    try:
                        if commit_fence_guard is not None and not commit_fence_guard():
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return 0
                        now_ts = self._now_utc()
                        provider, live_int, cid, tf = self._key_params(key)
                        existing_rows = conn.execute(
                            """
                            SELECT id, start_ts, end_ts, reason
                            FROM startup_pending_fences
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                            ORDER BY id ASC
                            """,
                            (provider, live_int, cid, tf),
                        ).fetchall()
                        existing_set = {
                            (int(r["start_ts"]), int(r["end_ts"]), str(r["reason"]))
                            for r in existing_rows
                        }
                        floor_rows_by_reason: dict[str, list[tuple[int, int, int]]] = {}
                        for r in existing_rows:
                            r_reason = str(r["reason"])
                            if r_reason in ("unknown_floor", "unreadable_journal"):
                                floor_rows_by_reason.setdefault(r_reason, []).append(
                                    (int(r["id"]), int(r["start_ts"]), int(r["end_ts"]))
                                )
                        for s_val, e_val, reason in clean_items:
                            if reason in ("unknown_floor", "unreadable_journal"):
                                cur_floors = floor_rows_by_reason.get(reason, [])
                                if cur_floors:
                                    merged_s = min(s_val, *(fr[1] for fr in cur_floors))
                                    merged_e = max(e_val, *(fr[2] for fr in cur_floors))
                                    keep_id, keep_s, keep_e = cur_floors[0]
                                    if (
                                        len(cur_floors) == 1
                                        and keep_s == merged_s
                                        and keep_e == merged_e
                                    ):
                                        continue
                                    for extra_id, _, _ in cur_floors[1:]:
                                        conn.execute(
                                            "DELETE FROM startup_pending_fences WHERE id = ?",
                                            (extra_id,),
                                        )
                                    conn.execute(
                                        """
                                        UPDATE startup_pending_fences
                                        SET start_ts = ?, end_ts = ?, created_at_utc = ?
                                        WHERE id = ?
                                        """,
                                        (merged_s, merged_e, now_ts, keep_id),
                                    )
                                    floor_rows_by_reason[reason] = [(keep_id, merged_s, merged_e)]
                                    inserted += 1
                                    continue
                            if (s_val, e_val, reason) in existing_set:
                                continue
                            cur_ins = conn.execute(
                                """
                                INSERT INTO startup_pending_fences (
                                    provider, live_mode, contract_id, timeframe,
                                    start_ts, end_ts, reason, created_at_utc
                                )
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (provider, live_int, cid, tf, s_val, e_val, reason, now_ts),
                            )
                            existing_set.add((s_val, e_val, reason))
                            if reason in ("unknown_floor", "unreadable_journal"):
                                floor_rows_by_reason.setdefault(reason, []).append(
                                    (int(cur_ins.lastrowid or 0), s_val, e_val)
                                )
                            inserted += 1
                        if commit_fence_guard is not None and not commit_fence_guard():
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return 0
                        if started_tx and conn.in_transaction:
                            conn.commit()
                        committed = True
                        return inserted
                    except Exception:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=committed,
                        min_ts=min_s,
                        is_quality_mutation=True,
                    )

    async def add_startup_pending_fences(
        self,
        key: StorageDatasetKey,
        intervals: Sequence[tuple[int, int, str]],
        *,
        commit_fence_guard: Callable[[], bool] | None = None,
    ) -> int:
        """Persist dirty-startup pending verification intervals orthogonal to coverage."""
        return await run_in_arbiter(
            self._add_startup_pending_fences_sync,
            key,
            list(intervals),
            commit_fence_guard=commit_fence_guard,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _get_startup_pending_fences_sync(
        self,
        *,
        key: StorageDatasetKey | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> list[StartupPendingFence]:
        with self._lock:
            conn = self._ensure_conn_locked()
            if key is not None:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, reason, created_at_utc
                    FROM startup_pending_fences
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                    ORDER BY start_ts ASC, id ASC
                    """,
                    self._key_params(key),
                ).fetchall()
            elif contract_id is not None and live_mode is not None:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, reason, created_at_utc
                    FROM startup_pending_fences
                    WHERE contract_id = ? AND live_mode = ?
                    ORDER BY start_ts ASC, id ASC
                    """,
                    (contract_id.strip().upper(), int(bool(live_mode))),
                ).fetchall()
            elif contract_id is not None:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, reason, created_at_utc
                    FROM startup_pending_fences
                    WHERE contract_id = ?
                    ORDER BY start_ts ASC, id ASC
                    """,
                    (contract_id.strip().upper(),),
                ).fetchall()
            elif live_mode is not None:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, reason, created_at_utc
                    FROM startup_pending_fences
                    WHERE live_mode = ?
                    ORDER BY start_ts ASC, id ASC
                    """,
                    (int(bool(live_mode)),),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, provider, live_mode, contract_id, timeframe,
                           start_ts, end_ts, reason, created_at_utc
                    FROM startup_pending_fences
                    ORDER BY start_ts ASC, id ASC
                    """,
                ).fetchall()
            return [self._row_to_startup_pending_fence(r) for r in rows]

    async def get_startup_pending_fences(
        self,
        *,
        key: StorageDatasetKey | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> list[StartupPendingFence]:
        """Return active startup_pending_fences matching optional key or contract/mode."""
        return await run_in_arbiter(
            self._get_startup_pending_fences_sync,
            key=key,
            contract_id=contract_id,
            live_mode=live_mode,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def has_startup_pending_fences_sync(
        self,
        *,
        provider: str = "topstepx",
        live_mode: bool,
        contract_id: str,
        timeframe: str | None = None,
        timeframes: Sequence[str] | None = None,
    ) -> bool:
        """Synchronously return True iff any startup_pending_fences row exists for stream."""
        with self._lock:
            conn = self._ensure_conn_locked()
            cid = contract_id.strip().upper()
            if timeframe is not None:
                row = conn.execute(
                    """
                    SELECT 1 FROM startup_pending_fences
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                    LIMIT 1
                    """,
                    (
                        provider,
                        int(bool(live_mode)),
                        cid,
                        timeframe.strip().lower(),
                    ),
                ).fetchone()
                return row is not None
            if timeframes is not None:
                tf_filter = {tf.strip().lower() for tf in timeframes if tf and tf.strip()}
                if not tf_filter:
                    return False
                rows = conn.execute(
                    """
                    SELECT timeframe FROM startup_pending_fences
                    WHERE provider = ? AND live_mode = ? AND contract_id = ?
                    """,
                    (provider, int(bool(live_mode)), cid),
                ).fetchall()
                return any(str(r[0]).strip().lower() in tf_filter for r in rows)
            row = conn.execute(
                """
                SELECT 1 FROM startup_pending_fences
                WHERE provider = ? AND live_mode = ? AND contract_id = ?
                LIMIT 1
                """,
                (provider, int(bool(live_mode)), cid),
            ).fetchone()
            return row is not None

    def has_corrupted_coverage_sync(
        self,
        *,
        provider: str = "topstepx",
        live_mode: bool,
        contract_id: str,
        timeframes: Sequence[str] | None = None,
    ) -> bool:
        """Return True iff unresolved CORRUPTED or quarantined coverage exists for contract."""
        with self._lock:
            conn = self._ensure_conn_locked()
            cid = contract_id.strip().upper()
            tf_filter = (
                {tf.strip().lower() for tf in timeframes if tf and tf.strip()}
                if timeframes is not None
                else None
            )
            if tf_filter is not None and not tf_filter:
                return False
            rows = conn.execute(
                """
                SELECT timeframe FROM coverage_intervals
                WHERE provider = ? AND live_mode = ? AND contract_id = ?
                  AND (
                    (status = 'CORRUPTED'
                     AND COALESCE(repair_reason, '') NOT IN (
                         'repair_in_progress', 'derived_15m_barrier_repair'
                     ))
                    OR quarantined_count > 0
                  )
                """,
                (provider, int(bool(live_mode)), cid),
            ).fetchall()
            if tf_filter is None:
                return bool(rows)
            return any(str(row[0]).strip().lower() in tf_filter for row in rows)

    async def has_startup_pending_fences(
        self,
        *,
        provider: str = "topstepx",
        live_mode: bool,
        contract_id: str,
        timeframe: str | None = None,
        timeframes: Sequence[str] | None = None,
    ) -> bool:
        """Return True iff any startup_pending_fences row is active for stream."""
        return await run_in_arbiter(
            self.has_startup_pending_fences_sync,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            timeframe=timeframe,
            timeframes=timeframes,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _remove_startup_pending_fence_intervals_sync(
        self,
        key: StorageDatasetKey,
        resolved_spans: Sequence[tuple[int, int]],
        *,
        clear_unknown_floor: bool = False,
        allowed_fence_ids: Collection[int] | None = None,
        allowed_unknown_floor_ids: Collection[int] | None = None,
        allowed_unknown_floor_bounds: Mapping[int, tuple[int, int, str]] | None = None,
        require_target_complete_spans: Sequence[tuple[int, int]] | None = None,
        require_target_coverage_snapshot: tuple[int, int, int, int] | None = None,
        require_unknown_floor_horizon_proof: tuple[int, int, int, Sequence[tuple[int, int]]]
        | None = None,
        forbid_corrupted_overlap: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
        commit_guard_cm: Callable[
            [int | None, tuple[tuple[int, int], ...]], AbstractContextManager[bool]
        ]
        | None = None,
    ) -> int:
        valid_spans = _coalesce_intervals(
            [(int(s), int(e)) for s, e in resolved_spans if int(e) > int(s)]
        )
        if not valid_spans and not clear_unknown_floor:
            return 0
        allowed_id_set = (
            {int(fid) for fid in allowed_fence_ids} if allowed_fence_ids is not None else None
        )
        allowed_floor_set = (
            {int(fid) for fid in allowed_unknown_floor_ids}
            if allowed_unknown_floor_ids is not None
            else None
        )
        min_s = 0 if clear_unknown_floor else min(s for s, _ in valid_spans)
        coord = self._coordinator
        quality_thread_lock = (
            coord.get_quality_thread_lock(key) if coord is not None else contextlib.nullcontext()
        )
        removed = 0
        committed = False
        with quality_thread_lock:
            if coord is not None:
                coord.begin_write(key, min_ts=min_s)
            try:
                with self._lock:
                    conn = self._ensure_conn_locked()
                    use_immediate = (
                        commit_fence_guard is not None
                        or commit_guard_cm is not None
                        or forbid_corrupted_overlap
                        or allowed_id_set is not None
                        or allowed_floor_set is not None
                        or allowed_unknown_floor_bounds is not None
                        or require_target_complete_spans is not None
                        or require_target_coverage_snapshot is not None
                        or require_unknown_floor_horizon_proof is not None
                    )
                    started_tx = False
                    try:
                        if use_immediate and not conn.in_transaction:
                            conn.execute("BEGIN IMMEDIATE")
                            started_tx = True
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                "remove_startup_pending_fence_intervals aborted by stale guard"
                            )
                        provider, live_int, cid, tf = self._key_params(key)
                        rows = conn.execute(
                            """
                            SELECT id, start_ts, end_ts, reason, created_at_utc
                            FROM startup_pending_fences
                            WHERE provider = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = ?
                            ORDER BY id ASC
                            """,
                            (provider, live_int, cid, tf),
                        ).fetchall()
                        if not rows:
                            if commit_fence_guard is not None and not commit_fence_guard():
                                raise PairedRepairAbortedError(
                                    "remove_startup_pending_fence_intervals aborted by stale guard"
                                )
                            if started_tx and conn.in_transaction:
                                conn.rollback()
                            return 0
                        corrupted_spans: list[tuple[int, int]] = []
                        if forbid_corrupted_overlap:
                            cov_c = conn.execute(
                                """
                                SELECT start_ts, end_ts
                                FROM coverage_intervals
                                WHERE provider = ? AND live_mode = ?
                                  AND contract_id = ? AND timeframe = ?
                                  AND status IN ('CORRUPTED', 'TRUNCATED') AND start_ts < end_ts
                                """,
                                (provider, live_int, cid, tf),
                            ).fetchall()
                            corrupted_spans = [
                                (int(c["start_ts"]), int(c["end_ts"])) for c in cov_c
                            ]
                        if require_target_complete_spans:
                            req_c = _coalesce_intervals(
                                [
                                    (int(s), int(e))
                                    for s, e in require_target_complete_spans
                                    if int(s) < int(e)
                                ]
                            )
                            verified_c = self._get_verified_complete_spans_locked(conn, key)
                            if req_c and _subtract_intervals_many(req_c, verified_c):
                                raise PairedRepairAbortedError(
                                    "Target COMPLETE proof missing for fence removal"
                                )
                        if require_target_coverage_snapshot is not None:
                            snap_s, snap_e, exp_seq, exp_upd = require_target_coverage_snapshot
                            cur_seq, cur_upd = self._capture_coverage_snapshot_locked(
                                conn, key, int(snap_s), int(snap_e)
                            )
                            if cur_seq != int(exp_seq) or cur_upd != int(exp_upd):
                                raise PairedRepairAbortedError(
                                    "Target coverage snapshot drifted before fence removal"
                                )
                        finite_rows_present = any(
                            str(r["reason"]) not in ("unknown_floor", "unreadable_journal")
                            for r in rows
                        )
                        for row in rows:
                            row_id = int(row["id"])
                            r_s = int(row["start_ts"])
                            r_e = int(row["end_ts"])
                            reason = str(row["reason"])
                            created_at = int(row["created_at_utc"])
                            if reason in ("unknown_floor", "unreadable_journal"):
                                if (
                                    clear_unknown_floor
                                    and (allowed_floor_set is None or row_id in allowed_floor_set)
                                    and (
                                        allowed_unknown_floor_bounds is None
                                        or allowed_unknown_floor_bounds.get(row_id)
                                        == (r_s, r_e, reason)
                                    )
                                ):
                                    if require_unknown_floor_horizon_proof is not None:
                                        if finite_rows_present:
                                            raise PairedRepairAbortedError(
                                                "Finite fences remain; cannot clear unknown_floor"
                                            )
                                        (
                                            hf_s,
                                            hf_e,
                                            hf_recent_cutoff,
                                            hf_closed_sessions,
                                        ) = require_unknown_floor_horizon_proof
                                        any_def = conn.execute(
                                            """
                                            SELECT 1 FROM coverage_intervals
                                            WHERE provider = ? AND live_mode = ?
                                              AND contract_id = ? AND timeframe = ?
                                              AND status IN ('CORRUPTED', 'TRUNCATED')
                                              AND start_ts < end_ts
                                            LIMIT 1
                                            """,
                                            (provider, live_int, cid, tf),
                                        ).fetchone()
                                        if any_def is not None:
                                            raise PairedRepairAbortedError(
                                                "Defective coverage blocks unknown_floor clear"
                                            )
                                        cov_ok_rows = conn.execute(
                                            """
                                            SELECT start_ts, end_ts, status, truncated
                                            FROM coverage_intervals
                                            WHERE provider = ? AND live_mode = ?
                                              AND contract_id = ? AND timeframe = ?
                                              AND status IN ('COMPLETE', 'PROVIDER_GAP')
                                              AND start_ts < end_ts
                                            """,
                                            (provider, live_int, cid, tf),
                                        ).fetchall()
                                        adm_spans = [
                                            (int(cr["start_ts"]), int(cr["end_ts"]))
                                            for cr in cov_ok_rows
                                            if (
                                                str(cr["status"]) == "COMPLETE"
                                                and not bool(cr["truncated"])
                                            )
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
                                        if int(hf_s) < int(hf_e) and _subtract_intervals_many(
                                            [(int(hf_s), int(hf_e))],
                                            _coalesce_intervals(adm_spans),
                                        ):
                                            raise PairedRepairAbortedError(
                                                "Horizon proof incomplete at unknown_floor removal"
                                            )
                                    if forbid_corrupted_overlap and any(
                                        c_s < r_e and c_e > r_s for c_s, c_e in corrupted_spans
                                    ):
                                        raise PairedRepairAbortedError(
                                            "Cannot clear unknown_floor while overlapping "
                                            "CORRUPTED exists"
                                        )
                                    conn.execute(
                                        "DELETE FROM startup_pending_fences WHERE id = ?",
                                        (row_id,),
                                    )
                                    removed += 1
                                continue
                            if allowed_id_set is not None and row_id not in allowed_id_set:
                                continue
                            if not valid_spans or not any(
                                v_s < r_e and v_e > r_s for v_s, v_e in valid_spans
                            ):
                                continue
                            sub_hits = [
                                (max(r_s, v_s), min(r_e, v_e))
                                for v_s, v_e in valid_spans
                                if v_s < r_e and v_e > r_s
                            ]
                            if forbid_corrupted_overlap and any(
                                c_s < h_e and c_e > h_s
                                for c_s, c_e in corrupted_spans
                                for h_s, h_e in sub_hits
                            ):
                                raise PairedRepairAbortedError(
                                    "Cannot clear startup_pending_fences while overlapping "
                                    "CORRUPTED exists"
                                )
                            remainders = _subtract_intervals_many([(r_s, r_e)], valid_spans)
                            conn.execute(
                                "DELETE FROM startup_pending_fences WHERE id = ?",
                                (row_id,),
                            )
                            removed += 1
                            for rem_s, rem_e in remainders:
                                conn.execute(
                                    """
                                    INSERT INTO startup_pending_fences (
                                        provider, live_mode, contract_id, timeframe,
                                        start_ts, end_ts, reason, created_at_utc
                                    )
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    (
                                        provider,
                                        live_int,
                                        cid,
                                        tf,
                                        rem_s,
                                        rem_e,
                                        reason,
                                        created_at,
                                    ),
                                )
                        if commit_fence_guard is not None and not commit_fence_guard():
                            raise PairedRepairAbortedError(
                                "remove_startup_pending_fence_intervals aborted by stale guard"
                            )
                        if commit_guard_cm is not None:
                            # R7-G1: Bind guard directly to exact normalized valid_spans
                            # subtracted inside this transaction.
                            with commit_guard_cm(min_s, tuple(valid_spans)) as guard_ok:
                                if not guard_ok:
                                    raise PairedRepairAbortedError(
                                        "remove_startup_pending_fence_intervals aborted by "
                                        "commit_guard_cm"
                                    )
                                conn.commit()
                                committed = True
                                return removed
                        conn.commit()
                        committed = True
                        return removed
                    except BaseException:
                        if started_tx and conn.in_transaction:
                            conn.rollback()
                        raise
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=committed,
                        min_ts=min_s,
                        is_quality_mutation=True,
                    )

    async def remove_startup_pending_fence_intervals(
        self,
        key: StorageDatasetKey,
        resolved_spans: Sequence[tuple[int, int]],
        *,
        clear_unknown_floor: bool = False,
        allowed_fence_ids: Collection[int] | None = None,
        allowed_unknown_floor_ids: Collection[int] | None = None,
        allowed_unknown_floor_bounds: Mapping[int, tuple[int, int, str]] | None = None,
        require_target_complete_spans: Sequence[tuple[int, int]] | None = None,
        require_target_coverage_snapshot: tuple[int, int, int, int] | None = None,
        require_unknown_floor_horizon_proof: tuple[int, int, int, Sequence[tuple[int, int]]]
        | None = None,
        forbid_corrupted_overlap: bool = False,
        commit_fence_guard: Callable[[], bool] | None = None,
        commit_guard_cm: Callable[
            [int | None, tuple[tuple[int, int], ...]], AbstractContextManager[bool]
        ]
        | None = None,
    ) -> int:
        """Retire resolved subranges from startup_pending_fences, keeping unresolved rows."""
        return await run_in_arbiter(
            self._remove_startup_pending_fence_intervals_sync,
            key,
            list(resolved_spans),
            clear_unknown_floor=clear_unknown_floor,
            allowed_fence_ids=allowed_fence_ids,
            allowed_unknown_floor_ids=allowed_unknown_floor_ids,
            allowed_unknown_floor_bounds=allowed_unknown_floor_bounds,
            require_target_complete_spans=require_target_complete_spans,
            require_target_coverage_snapshot=require_target_coverage_snapshot,
            require_unknown_floor_horizon_proof=require_unknown_floor_horizon_proof,
            forbid_corrupted_overlap=forbid_corrupted_overlap,
            commit_fence_guard=commit_fence_guard,
            commit_guard_cm=commit_guard_cm,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _clear_startup_pending_fences_sync(
        self,
        *,
        key: StorageDatasetKey | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> int:
        with self._lock:
            conn = self._ensure_conn_locked()
            if key is not None:
                cur = conn.execute(
                    """
                    DELETE FROM startup_pending_fences
                    WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                    """,
                    self._key_params(key),
                )
            elif contract_id is not None and live_mode is not None:
                cur = conn.execute(
                    """
                    DELETE FROM startup_pending_fences
                    WHERE contract_id = ? AND live_mode = ?
                    """,
                    (contract_id.strip().upper(), int(bool(live_mode))),
                )
            elif contract_id is not None:
                cur = conn.execute(
                    "DELETE FROM startup_pending_fences WHERE contract_id = ?",
                    (contract_id.strip().upper(),),
                )
            elif live_mode is not None:
                cur = conn.execute(
                    "DELETE FROM startup_pending_fences WHERE live_mode = ?",
                    (int(bool(live_mode)),),
                )
            else:
                cur = conn.execute("DELETE FROM startup_pending_fences")
            conn.commit()
            return int(cur.rowcount)

    async def clear_startup_pending_fences(
        self,
        *,
        key: StorageDatasetKey | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
    ) -> int:
        """Clear startup_pending_fences rows matching optional key or contract/mode."""
        return await run_in_arbiter(
            self._clear_startup_pending_fences_sync,
            key=key,
            contract_id=contract_id,
            live_mode=live_mode,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    @staticmethod
    def _row_to_alert_outbox_record(row: sqlite3.Row) -> AlertOutboxRecord:
        delivered_raw = row["delivered_at_utc"]
        return AlertOutboxRecord(
            id=int(row["id"]),
            strategy_id=str(row["strategy_id"]),
            strategy_version=str(row["strategy_version"]),
            live_mode=bool(row["live_mode"]),
            contract_id=str(row["contract_id"]),
            timeframe=str(row["timeframe"]),
            bar_time=int(row["bar_time"]),
            direction=str(row["direction"]),
            alert_kind=str(row["alert_kind"]),
            payload_text=str(row["payload_text"]),
            status=row["status"],
            attempt_count=int(row["attempt_count"]),
            max_attempts=int(row["max_attempts"]),
            created_at_utc=int(row["created_at_utc"]),
            expires_at_utc=int(row["expires_at_utc"]),
            next_attempt_at_utc=int(row["next_attempt_at_utc"]),
            delivered_at_utc=int(delivered_raw) if delivered_raw is not None else None,
            updated_at_utc=int(row["updated_at_utc"]),
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    _ALERT_OUTBOX_SELECT = """
        SELECT id, strategy_id, strategy_version, live_mode, contract_id, timeframe,
               bar_time, direction, alert_kind, payload_text, status, attempt_count,
               max_attempts, created_at_utc, expires_at_utc, next_attempt_at_utc,
               delivered_at_utc, updated_at_utc, last_error
        FROM alert_outbox
    """

    def _enqueue_alert_outbox_sync(
        self,
        *,
        strategy_id: str,
        strategy_version: str,
        live_mode: bool,
        contract_id: str,
        timeframe: str,
        bar_time: int,
        direction: str,
        payload_text: str,
        created_at_utc: int,
        expires_at_utc: int,
        alert_kind: str = "ENTRY",
        max_attempts: int = 4,
        next_attempt_at_utc: int | None = None,
    ) -> EnqueueAlertResult:
        if not isinstance(live_mode, bool):
            raise ValueError(f"live_mode must be a bool, got {type(live_mode).__name__}")
        clean_strategy = _validate_non_empty_str(strategy_id, "strategy_id")
        clean_version = _validate_non_empty_str(strategy_version, "strategy_version")
        clean_contract = _validate_non_empty_str(contract_id, "contract_id").upper()
        clean_tf = _validate_non_empty_str(timeframe, "timeframe").lower()
        clean_dir = _validate_non_empty_str(direction, "direction").upper()
        clean_kind = _validate_non_empty_str(alert_kind, "alert_kind").upper()
        if not isinstance(payload_text, str) or not payload_text.strip():
            raise ValueError("payload_text must be a non-empty string")

        safe_bar_time = _validate_sqlite_int64(bar_time, "bar_time")
        safe_created = _validate_sqlite_int64(created_at_utc, "created_at_utc")
        safe_expires = _validate_sqlite_int64(expires_at_utc, "expires_at_utc")
        if safe_expires <= safe_created:
            raise ValueError("expires_at_utc must be strictly greater than created_at_utc")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValueError("max_attempts must be an integer >= 1")
        raw_next = safe_created if next_attempt_at_utc is None else next_attempt_at_utc
        safe_next = _validate_sqlite_int64(raw_next, "next_attempt_at_utc")

        with self._lock:
            conn = self._ensure_conn_locked()
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO alert_outbox (
                    strategy_id, strategy_version, live_mode, contract_id, timeframe,
                    bar_time, direction, alert_kind, payload_text, status,
                    attempt_count, max_attempts, created_at_utc, expires_at_utc,
                    next_attempt_at_utc, delivered_at_utc, updated_at_utc, last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?, ?, NULL, ?, NULL)
                """,
                (
                    clean_strategy,
                    clean_version,
                    int(live_mode),
                    clean_contract,
                    clean_tf,
                    safe_bar_time,
                    clean_dir,
                    clean_kind,
                    payload_text,
                    max_attempts,
                    safe_created,
                    safe_expires,
                    safe_next,
                    safe_created,
                ),
            )
            inserted = cursor.rowcount == 1
            if inserted and cursor.lastrowid is not None:
                row = conn.execute(
                    f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                    (cursor.lastrowid,),
                ).fetchone()
            else:
                row = conn.execute(
                    f"""
                    {self._ALERT_OUTBOX_SELECT}
                    WHERE strategy_id = ? AND strategy_version = ? AND live_mode = ?
                      AND contract_id = ? AND timeframe = ? AND bar_time = ? AND direction = ?
                    """,
                    (
                        clean_strategy,
                        clean_version,
                        int(live_mode),
                        clean_contract,
                        clean_tf,
                        safe_bar_time,
                        clean_dir,
                    ),
                ).fetchone()
            conn.commit()
            if row is None:
                raise RuntimeError("Failed to read alert_outbox row after enqueue")
            return EnqueueAlertResult(
                inserted=inserted,
                record=self._row_to_alert_outbox_record(row),
            )

    async def enqueue_alert_outbox(
        self,
        strategy_id: str,
        strategy_version: str,
        live_mode: bool,
        contract_id: str,
        timeframe: str,
        bar_time: int,
        direction: str,
        payload_text: str,
        created_at_utc: int,
        expires_at_utc: int,
        *,
        alert_kind: str = "ENTRY",
        max_attempts: int = 4,
        next_attempt_at_utc: int | None = None,
    ) -> EnqueueAlertResult:
        """Transactionally enqueue an alert into alert_outbox with UNIQUE dedup."""
        return await self._run_arbiter(
            self._enqueue_alert_outbox_sync,
            strategy_id=strategy_id,
            strategy_version=strategy_version,
            live_mode=live_mode,
            contract_id=contract_id,
            timeframe=timeframe,
            bar_time=bar_time,
            direction=direction,
            payload_text=payload_text,
            created_at_utc=created_at_utc,
            expires_at_utc=expires_at_utc,
            alert_kind=alert_kind,
            max_attempts=max_attempts,
            next_attempt_at_utc=next_attempt_at_utc,
            op_default_class=PriorityClass.P0,
        )

    _EXPIRE_LEGACY_BT7H_FORMATION_OUTBOX_SQL = """
        UPDATE alert_outbox
        SET status = 'EXPIRED',
            updated_at_utc = ?,
            last_error = 'Suppressed pre-activation BT_7H formation alert'
        WHERE status = 'PENDING'
          AND strategy_id = 'bt7h_135m_revert'
          AND EXISTS (
              SELECT 1
              FROM bt7h_signal_events e
              WHERE e.outbox_id = alert_outbox.id
                AND e.outbox_id IS NOT NULL
                AND e.bar_135m_time_utc < e.zone_activated_at_close_utc
          )
    """

    def _expire_legacy_bt7h_formation_outbox_locked(
        self, conn: sqlite3.Connection, now_utc: int
    ) -> int:
        cursor = conn.execute(self._EXPIRE_LEGACY_BT7H_FORMATION_OUTBOX_SQL, (now_utc,))
        return int(cursor.rowcount)

    def _expire_stale_outbox_alerts_sync(self, now_utc: int) -> int:
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN")
                if self._in_flight_outbox_ids:
                    in_flight_json = json.dumps(sorted(self._in_flight_outbox_ids))
                    cursor = conn.execute(
                        """
                        UPDATE alert_outbox
                        SET status = 'EXPIRED', updated_at_utc = ?
                        WHERE status = 'PENDING'
                          AND expires_at_utc <= ?
                          AND id NOT IN (SELECT value FROM json_each(?))
                        """,
                        (safe_now, safe_now, in_flight_json),
                    )
                else:
                    cursor = conn.execute(
                        """
                        UPDATE alert_outbox
                        SET status = 'EXPIRED', updated_at_utc = ?
                        WHERE status = 'PENDING' AND expires_at_utc <= ?
                        """,
                        (safe_now, safe_now),
                    )
                legacy_expired = self._expire_legacy_bt7h_formation_outbox_locked(conn, safe_now)
                conn.commit()
                return int(cursor.rowcount) + legacy_expired
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def expire_stale_outbox_alerts(self, now_utc: int) -> int:
        """Atomically expire all PENDING outbox alerts whose TTL has elapsed."""
        return await self._run_arbiter(
            self._expire_stale_outbox_alerts_sync,
            now_utc,
            op_default_class=PriorityClass.P2,
        )

    def _claim_due_outbox_alerts_sync(
        self,
        now_utc: int,
        limit: int = 20,
        *,
        exclude_ids: Collection[int] = (),
    ) -> list[AlertOutboxRecord]:
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        safe_limit = max(1, min(int(limit), 500))
        clean_excludes = sorted(
            {_validate_sqlite_int64(eid, "exclude_id") for eid in exclude_ids}
        )
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN")
                if self._in_flight_outbox_ids:
                    in_flight_json = json.dumps(sorted(self._in_flight_outbox_ids))
                    conn.execute(
                        """
                        UPDATE alert_outbox
                        SET status = 'EXPIRED', updated_at_utc = ?
                        WHERE status = 'PENDING'
                          AND expires_at_utc <= ?
                          AND id NOT IN (SELECT value FROM json_each(?))
                        """,
                        (safe_now, safe_now, in_flight_json),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE alert_outbox
                        SET status = 'EXPIRED', updated_at_utc = ?
                        WHERE status = 'PENDING' AND expires_at_utc <= ?
                        """,
                        (safe_now, safe_now),
                    )
                self._expire_legacy_bt7h_formation_outbox_locked(conn, safe_now)
                if clean_excludes:
                    excludes_json = json.dumps(clean_excludes)
                    rows = conn.execute(
                        """
                        SELECT id, strategy_id, strategy_version, live_mode, contract_id, timeframe,
                               bar_time, direction, alert_kind, payload_text, status, attempt_count,
                               max_attempts, created_at_utc, expires_at_utc, next_attempt_at_utc,
                               delivered_at_utc, updated_at_utc, last_error
                        FROM alert_outbox
                        WHERE status = 'PENDING'
                          AND expires_at_utc > ?
                          AND next_attempt_at_utc <= ?
                          AND id NOT IN (SELECT value FROM json_each(?))
                        ORDER BY next_attempt_at_utc ASC, id ASC
                        LIMIT ?
                        """,
                        (safe_now, safe_now, excludes_json, safe_limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        f"""
                        {self._ALERT_OUTBOX_SELECT}
                        WHERE status = 'PENDING'
                          AND expires_at_utc > ?
                          AND next_attempt_at_utc <= ?
                        ORDER BY next_attempt_at_utc ASC, id ASC
                        LIMIT ?
                        """,
                        (safe_now, safe_now, safe_limit),
                    ).fetchall()
                conn.commit()
                return [self._row_to_alert_outbox_record(row) for row in rows]
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def claim_due_outbox_alerts(
        self,
        now_utc: int,
        limit: int = 20,
        *,
        exclude_ids: Collection[int] = (),
    ) -> list[AlertOutboxRecord]:
        """Expire stale rows and return non-expired PENDING alerts due for delivery."""
        return await self._run_arbiter(
            self._claim_due_outbox_alerts_sync,
            now_utc,
            limit,
            exclude_ids=exclude_ids,
            op_default_class=PriorityClass.P0,
        )

    def _mark_outbox_delivered_sync(
        self,
        alert_id: int,
        now_utc: int,
        *,
        delivered_direction: str | None = None,
        delivered_payload_text: str | None = None,
    ) -> bool:
        safe_id = _validate_sqlite_int64(alert_id, "alert_id")
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        if (delivered_direction is None) != (delivered_payload_text is None):
            raise ValueError(
                "delivered_direction and delivered_payload_text must both be provided or both None"
            )
        with self._lock:
            conn = self._ensure_conn_locked()
            if delivered_direction is not None and delivered_payload_text is not None:
                clean_dir = delivered_direction.strip().upper()
                row = conn.execute(
                    """
                    SELECT direction, strategy_version
                    FROM alert_outbox
                    WHERE id = ? AND status = 'PENDING'
                    """,
                    (safe_id,),
                ).fetchone()
                if row is None:
                    self._in_flight_outbox_ids.discard(safe_id)
                    return False
                new_ver = (
                    str(row["strategy_version"])
                    if str(row["direction"]) == clean_dir
                    else f"{row['strategy_version']}:deliv:{uuid.uuid4().hex[:8]}"
                )
                cursor = conn.execute(
                    """
                    UPDATE alert_outbox
                    SET status = 'DELIVERED',
                        attempt_count = attempt_count + 1,
                        delivered_at_utc = ?,
                        updated_at_utc = ?,
                        last_error = NULL,
                        direction = ?,
                        payload_text = ?,
                        strategy_version = ?
                    WHERE id = ? AND status = 'PENDING'
                    """,
                    (
                        safe_now,
                        safe_now,
                        clean_dir,
                        delivered_payload_text,
                        new_ver,
                        safe_id,
                    ),
                )
            else:
                cursor = conn.execute(
                    """
                    UPDATE alert_outbox
                    SET status = 'DELIVERED',
                        attempt_count = attempt_count + 1,
                        delivered_at_utc = ?,
                        updated_at_utc = ?,
                        last_error = NULL
                    WHERE id = ? AND status = 'PENDING'
                    """,
                    (safe_now, safe_now, safe_id),
                )
            conn.commit()
            self._in_flight_outbox_ids.discard(safe_id)
            return cursor.rowcount == 1

    async def mark_outbox_delivered(
        self,
        alert_id: int,
        now_utc: int,
        *,
        delivered_direction: str | None = None,
        delivered_payload_text: str | None = None,
    ) -> bool:
        """Transition a PENDING outbox alert to terminal DELIVERED state."""
        return await self._run_arbiter(
            self._mark_outbox_delivered_sync,
            alert_id,
            now_utc,
            delivered_direction=delivered_direction,
            delivered_payload_text=delivered_payload_text,
            op_default_class=PriorityClass.P0,
        )

    def _mark_outbox_retry_sync(
        self,
        alert_id: int,
        now_utc: int,
        next_attempt_at_utc: int,
        error: str,
    ) -> AlertStatus | None:
        safe_id = _validate_sqlite_int64(alert_id, "alert_id")
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        safe_next = _validate_sqlite_int64(next_attempt_at_utc, "next_attempt_at_utc")
        bounded_error = str(error)[:_MAX_ALERT_ERROR_CHARS]
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                """
                SELECT status, attempt_count, max_attempts, expires_at_utc
                FROM alert_outbox
                WHERE id = ?
                """,
                (safe_id,),
            ).fetchone()
            if row is None or row["status"] != "PENDING":
                return None
            next_attempt_count = int(row["attempt_count"]) + 1
            expires_at_utc = int(row["expires_at_utc"])
            max_attempts = int(row["max_attempts"])
            if safe_now >= expires_at_utc:
                new_status: AlertStatus = "EXPIRED"
                effective_next = expires_at_utc
            elif next_attempt_count >= max_attempts:
                new_status = "FAILED"
                effective_next = safe_now
            else:
                new_status = "PENDING"
                effective_next = min(max(safe_next, safe_now), expires_at_utc)

            cursor = conn.execute(
                """
                UPDATE alert_outbox
                SET status = ?,
                    attempt_count = ?,
                    next_attempt_at_utc = ?,
                    updated_at_utc = ?,
                    last_error = ?
                WHERE id = ? AND status = 'PENDING'
                """,
                (
                    new_status,
                    next_attempt_count,
                    effective_next,
                    safe_now,
                    bounded_error,
                    safe_id,
                ),
            )
            conn.commit()
            self._in_flight_outbox_ids.discard(safe_id)
            return new_status if cursor.rowcount == 1 else None

    async def mark_outbox_retry(
        self,
        alert_id: int,
        now_utc: int,
        next_attempt_at_utc: int,
        error: str,
    ) -> AlertStatus | None:
        """Record a transient failure, respecting TTL expiry and max_attempts bounds."""
        return await self._run_arbiter(
            self._mark_outbox_retry_sync,
            alert_id,
            now_utc,
            next_attempt_at_utc,
            error,
            op_default_class=PriorityClass.P0,
        )

    def _mark_outbox_failed_sync(
        self,
        alert_id: int,
        now_utc: int,
        error: str,
        *,
        increment_attempt: bool = True,
        expected_payload_text: str | None = None,
    ) -> bool:
        safe_id = _validate_sqlite_int64(alert_id, "alert_id")
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        bounded_error = str(error)[:_MAX_ALERT_ERROR_CHARS]
        attempt_delta = 1 if increment_attempt else 0
        with self._lock:
            conn = self._ensure_conn_locked()
            if expected_payload_text is not None:
                row = conn.execute(
                    """
                    SELECT status, payload_text, attempt_count, max_attempts
                    FROM alert_outbox
                    WHERE id = ?
                    """,
                    (safe_id,),
                ).fetchone()
                if row is None or str(row["status"]) != "PENDING":
                    self._in_flight_outbox_ids.discard(safe_id)
                    return False
                if str(row["payload_text"]) != expected_payload_text:
                    if increment_attempt:
                        next_attempt = int(row["attempt_count"]) + 1
                        exhausted = next_attempt >= int(row["max_attempts"])
                        if exhausted:
                            upd = conn.execute(
                                """
                                UPDATE alert_outbox
                                SET status = 'FAILED',
                                    attempt_count = ?,
                                    updated_at_utc = ?,
                                    last_error = ?
                                WHERE id = ? AND status = 'PENDING'
                                """,
                                (next_attempt, safe_now, bounded_error, safe_id),
                            )
                            conn.commit()
                            self._in_flight_outbox_ids.discard(safe_id)
                            return upd.rowcount == 1
                        conn.execute(
                            """
                            UPDATE alert_outbox
                            SET attempt_count = ?,
                                updated_at_utc = ?,
                                last_error = ?
                            WHERE id = ? AND status = 'PENDING'
                            """,
                            (next_attempt, safe_now, bounded_error, safe_id),
                        )
                        conn.commit()
                    self._in_flight_outbox_ids.discard(safe_id)
                    return False
            cursor = conn.execute(
                """
                UPDATE alert_outbox
                SET status = 'FAILED',
                    attempt_count = attempt_count + ?,
                    updated_at_utc = ?,
                    last_error = ?
                WHERE id = ? AND status = 'PENDING'
                """,
                (attempt_delta, safe_now, bounded_error, safe_id),
            )
            conn.commit()
            self._in_flight_outbox_ids.discard(safe_id)
            return cursor.rowcount == 1

    async def mark_outbox_failed(
        self,
        alert_id: int,
        now_utc: int,
        error: str,
        *,
        increment_attempt: bool = True,
        expected_payload_text: str | None = None,
    ) -> bool:
        """Transition a PENDING outbox alert to terminal FAILED state."""
        return await self._run_arbiter(
            self._mark_outbox_failed_sync,
            alert_id,
            now_utc,
            error,
            increment_attempt=increment_attempt,
            expected_payload_text=expected_payload_text,
            op_default_class=PriorityClass.P0,
        )

    def _expire_pending_bt7h_outbox_for_event_sync(
        self,
        *,
        event_id: str,
        now_utc: int,
        reason: str,
    ) -> bool:
        clean_event_id = event_id.strip()
        if not clean_event_id:
            return False
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        bounded_reason = str(reason)[:_MAX_ALERT_ERROR_CHARS]
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                "SELECT outbox_id FROM bt7h_signal_events WHERE event_id = ?",
                (clean_event_id,),
            ).fetchone()
            if row is None or row["outbox_id"] is None:
                return False
            outbox_id = int(row["outbox_id"])
            if outbox_id in self._in_flight_outbox_ids:
                cursor = conn.execute(
                    """
                    UPDATE alert_outbox
                    SET expires_at_utc = CASE
                            WHEN expires_at_utc > ? THEN ?
                            ELSE expires_at_utc
                        END,
                        updated_at_utc = ?,
                        last_error = ?
                    WHERE id = ? AND status = 'PENDING'
                    """,
                    (safe_now, safe_now, safe_now, bounded_reason, outbox_id),
                )
                conn.commit()
                return cursor.rowcount == 1
            cursor = conn.execute(
                """
                UPDATE alert_outbox
                SET status = 'EXPIRED',
                    updated_at_utc = ?,
                    last_error = ?
                WHERE id = ? AND status = 'PENDING'
                """,
                (safe_now, bounded_reason, outbox_id),
            )
            conn.commit()
            return cursor.rowcount == 1

    async def expire_pending_bt7h_outbox_for_event(
        self,
        *,
        event_id: str,
        now_utc: int,
        reason: str,
    ) -> bool:
        """Expire a non-in-flight PENDING outbox row linked to event_id."""
        return await self._run_arbiter(
            self._expire_pending_bt7h_outbox_for_event_sync,
            event_id=event_id,
            now_utc=now_utc,
            reason=reason,
            op_default_class=PriorityClass.P1,
        )

    def _mark_outbox_expired_sync(
        self,
        alert_id: int,
        now_utc: int,
        error: str | None = None,
    ) -> bool:
        safe_id = _validate_sqlite_int64(alert_id, "alert_id")
        safe_now = _validate_sqlite_int64(now_utc, "now_utc")
        bounded_error = str(error)[:_MAX_ALERT_ERROR_CHARS] if error is not None else None
        with self._lock:
            conn = self._ensure_conn_locked()
            cursor = conn.execute(
                """
                UPDATE alert_outbox
                SET status = 'EXPIRED',
                    updated_at_utc = ?,
                    last_error = COALESCE(?, last_error)
                WHERE id = ? AND status = 'PENDING'
                """,
                (safe_now, bounded_error, safe_id),
            )
            conn.commit()
            self._in_flight_outbox_ids.discard(safe_id)
            return cursor.rowcount == 1

    async def mark_outbox_expired(
        self,
        alert_id: int,
        now_utc: int,
        error: str | None = None,
    ) -> bool:
        """Transition a PENDING outbox alert to terminal EXPIRED state."""
        return await self._run_arbiter(
            self._mark_outbox_expired_sync,
            alert_id,
            now_utc,
            error,
            op_default_class=PriorityClass.P2,
        )

    def _get_outbox_alert_sync(self, alert_id: int) -> AlertOutboxRecord | None:
        safe_id = _validate_sqlite_int64(alert_id, "alert_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                (safe_id,),
            ).fetchone()
            return self._row_to_alert_outbox_record(row) if row is not None else None

    async def get_outbox_alert(self, alert_id: int) -> AlertOutboxRecord | None:
        """Fetch a single outbox alert record by ID, or None if absent."""
        return await self._run_arbiter(
            self._get_outbox_alert_sync,
            alert_id,
            op_default_class=PriorityClass.P1,
        )

    def _list_outbox_alerts_sync(
        self,
        status: AlertStatus | None = None,
        limit: int = 50,
    ) -> list[AlertOutboxRecord]:
        if status is not None and status not in _VALID_ALERT_STATUSES:
            raise ValueError(f"Invalid alert status: {status!r}")
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            conn = self._ensure_conn_locked()
            if status is not None:
                rows = conn.execute(
                    f"""
                    {self._ALERT_OUTBOX_SELECT}
                    WHERE status = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (status, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    f"""
                    {self._ALERT_OUTBOX_SELECT}
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (safe_limit,),
                ).fetchall()
            return [self._row_to_alert_outbox_record(row) for row in rows]

    async def list_outbox_alerts(
        self,
        status: AlertStatus | None = None,
        limit: int = 50,
    ) -> list[AlertOutboxRecord]:
        """List alert outbox records ordered newest-first, optionally filtered by status."""
        return await self._run_arbiter(
            self._list_outbox_alerts_sync,
            status,
            limit,
            op_default_class=PriorityClass.P1,
        )

    def _get_outbox_summary_sync(self) -> dict[str, int]:
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT status, COUNT(*) AS cnt
                FROM alert_outbox
                GROUP BY status
                """
            ).fetchall()
        counts = {str(row["status"]): int(row["cnt"]) for row in rows}
        pending = counts.get("PENDING", 0)
        delivered = counts.get("DELIVERED", 0)
        expired = counts.get("EXPIRED", 0)
        failed = counts.get("FAILED", 0)
        return {
            "pending": pending,
            "delivered": delivered,
            "expired": expired,
            "failed": failed,
            "total": pending + delivered + expired + failed,
        }

    async def get_outbox_summary(self) -> dict[str, int]:
        """Return aggregate alert_outbox row counts by status."""
        return await self._run_arbiter(
            self._get_outbox_summary_sync,
            op_default_class=PriorityClass.P1,
        )

    _LAYOUT_SELECT = """
        SELECT id, name, template_id, panes_json, sync_config_json,
               is_default, created_at_utc, updated_at_utc
        FROM layouts
    """

    @staticmethod
    def _validate_layout_id(layout_id: str) -> str:
        if not isinstance(layout_id, str):
            raise ValueError("layout_id must be a string")
        cleaned = layout_id.strip()
        if not cleaned or cleaned in {".", ".."} or ".." in cleaned:
            raise ValueError(f"Invalid layout_id: {layout_id!r}")
        if not _LAYOUT_ID_RE.fullmatch(cleaned):
            raise ValueError(f"Invalid layout_id characters/length: {layout_id!r}")
        return cleaned

    @staticmethod
    def _row_to_layout_record(row: sqlite3.Row) -> LayoutRecord:
        raw_panes = json.loads(str(row["panes_json"]))
        if (
            not isinstance(raw_panes, list)
            or len(raw_panes) == 0
            or not all(isinstance(p, dict) for p in raw_panes)
        ):
            raise ValueError("panes_json must be a non-empty list of pane objects")
        raw_sync = json.loads(str(row["sync_config_json"]))
        if not isinstance(raw_sync, dict):
            raise ValueError("sync_config_json must be a JSON object")
        return LayoutRecord(
            id=str(row["id"]),
            name=str(row["name"]),
            template_id=str(row["template_id"]),
            panes=[dict(p) for p in raw_panes],
            sync_config={str(k): bool(v) for k, v in raw_sync.items()},
            is_default=bool(row["is_default"]),
            created_at_utc=int(row["created_at_utc"]),
            updated_at_utc=int(row["updated_at_utc"]),
        )

    @staticmethod
    def _begin_tx(conn: sqlite3.Connection) -> None:
        if not conn.in_transaction:
            conn.execute("BEGIN")

    @staticmethod
    def _begin_immediate_tx(conn: sqlite3.Connection) -> None:
        if not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")

    @staticmethod
    def _write_migration_marker_locked(
        conn: sqlite3.Connection,
        payload: Mapping[str, Any],
        now_ts: int,
    ) -> None:
        value_json = json.dumps(dict(payload), allow_nan=False, separators=(",", ":"))
        conn.execute(
            """
            INSERT INTO user_preferences (key, value_json, updated_at_utc)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value_json = excluded.value_json,
                updated_at_utc = excluded.updated_at_utc
            """,
            (DEFAULT_TF_135M_MIGRATION_KEY, value_json, now_ts),
        )

    @staticmethod
    def _insert_default_layout_locked(
        conn: sqlite3.Connection,
        now_ts: int,
        *,
        layout_id: str = DEFAULT_LAYOUT_ID,
    ) -> None:
        panes_json = json.dumps([dict(p) for p in DEFAULT_LAYOUT_PANES])
        sync_json = json.dumps(dict(DEFAULT_LAYOUT_SYNC_CONFIG))
        conn.execute(
            """
            INSERT INTO layouts (
                id, name, template_id, panes_json, sync_config_json,
                is_default, created_at_utc, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (
                layout_id,
                DEFAULT_LAYOUT_NAME,
                DEFAULT_LAYOUT_TEMPLATE_ID,
                panes_json,
                sync_json,
                now_ts,
                now_ts,
            ),
        )

    def _run_default_tf_135m_migration_step_locked(
        self,
        conn: sqlite3.Connection,
        now_ts: int,
    ) -> None:
        marker_row = conn.execute(
            "SELECT value_json FROM user_preferences WHERE key = ?",
            (DEFAULT_TF_135M_MIGRATION_KEY,),
        ).fetchone()
        if marker_row is not None:
            return

        has_any_layout = conn.execute("SELECT 1 FROM layouts LIMIT 1").fetchone()
        if has_any_layout is None:
            self._insert_default_layout_locked(conn, now_ts)
            self._write_migration_marker_locked(
                conn,
                {"status": "fresh_seed_135m", "at_utc": now_ts},
                now_ts,
            )
            return

        target_row = conn.execute(
            "SELECT id, template_id, panes_json FROM layouts WHERE id = ?",
            (DEFAULT_LAYOUT_ID,),
        ).fetchone()
        if target_row is None:
            self._write_migration_marker_locked(
                conn,
                {"status": "skipped_missing", "at_utc": now_ts},
                now_ts,
            )
            return

        try:
            parsed_panes = json.loads(str(target_row["panes_json"]))
        except (ValueError, TypeError) as exc:
            logger.warning(
                "Malformed panes_json for %s during 135m migration: %s",
                DEFAULT_LAYOUT_ID,
                exc,
            )
            self._write_migration_marker_locked(
                conn,
                {"status": "skipped_invalid", "at_utc": now_ts},
                now_ts,
            )
            return

        if not isinstance(parsed_panes, list) or not all(isinstance(p, dict) for p in parsed_panes):
            logger.warning(
                "Invalid panes_json structure for %s during 135m migration",
                DEFAULT_LAYOUT_ID,
            )
            self._write_migration_marker_locked(
                conn,
                {"status": "skipped_invalid", "at_utc": now_ts},
                now_ts,
            )
            return

        pane_ids = tuple(p.get("pane_id") for p in parsed_panes)
        is_baseline_shape = (
            str(target_row["template_id"]) == DEFAULT_LAYOUT_TEMPLATE_ID
            and len(parsed_panes) == 4
            and pane_ids == _BASELINE_PANE_IDS
            and all(isinstance(p.get("timeframe"), str) for p in parsed_panes)
        )
        all_five_min = is_baseline_shape and all(p.get("timeframe") == "5m" for p in parsed_panes)
        if not all_five_min:
            self._write_migration_marker_locked(
                conn,
                {"status": "skipped_customized", "at_utc": now_ts},
                now_ts,
            )
            return

        original_timeframes = {str(p["pane_id"]): str(p["timeframe"]) for p in parsed_panes}
        new_panes = [{**p, "timeframe": "135m"} for p in parsed_panes]
        new_panes_json = json.dumps(new_panes)
        conn.execute(
            "UPDATE layouts SET panes_json = ?, updated_at_utc = ? WHERE id = ?",
            (new_panes_json, now_ts, DEFAULT_LAYOUT_ID),
        )
        self._write_migration_marker_locked(
            conn,
            {
                "status": "migrated",
                "at_utc": now_ts,
                "original_timeframes": original_timeframes,
                "migrated_panes_json": new_panes_json,
            },
            now_ts,
        )

    def _ensure_default_layout_sync(self) -> LayoutRecord:
        now_ts = self._now_utc()
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_immediate_tx(conn)
                # Step A: Guarded one-time 5m -> 135m migration for legacy layout-4-future.
                self._run_default_tf_135m_migration_step_locked(conn, now_ts)

                # Step B: Unconditional ensure-default path (never bypassed when marker exists).
                candidate_rows = conn.execute(
                    f"""
                    {self._LAYOUT_SELECT}
                    ORDER BY is_default DESC, created_at_utc ASC, id ASC
                    """
                ).fetchall()
                chosen_row: sqlite3.Row | None = None
                chosen_record: LayoutRecord | None = None
                for cand in candidate_rows:
                    try:
                        parsed_rec = self._row_to_layout_record(cand)
                    except (ValueError, TypeError, AttributeError) as exc:
                        logger.warning(
                            "Skipping corrupt layout row %s in ensure_default_layout: %s",
                            cand["id"],
                            exc,
                        )
                        continue
                    chosen_row = cand
                    chosen_record = parsed_rec
                    break

                if chosen_row is None or chosen_record is None:
                    has_default_id = (
                        conn.execute(
                            "SELECT 1 FROM layouts WHERE id = ?",
                            (DEFAULT_LAYOUT_ID,),
                        ).fetchone()
                        is not None
                    )
                    if candidate_rows:
                        conn.execute(
                            "UPDATE layouts SET is_default = 0, updated_at_utc = ? "
                            "WHERE is_default != 0",
                            (now_ts,),
                        )
                    seed_id = (
                        f"{DEFAULT_LAYOUT_ID}-recovered-{uuid.uuid4().hex[:8]}"
                        if has_default_id
                        else DEFAULT_LAYOUT_ID
                    )
                    self._insert_default_layout_locked(conn, now_ts, layout_id=seed_id)
                    row = conn.execute(
                        f"{self._LAYOUT_SELECT} WHERE id = ?",
                        (seed_id,),
                    ).fetchone()
                    if row is None:
                        raise RuntimeError("Failed to read default layout after seeding")
                    chosen_record = self._row_to_layout_record(row)
                elif not bool(chosen_row["is_default"]):
                    conn.execute(
                        "UPDATE layouts SET is_default = 0, updated_at_utc = ? "
                        "WHERE is_default != 0 AND id != ?",
                        (now_ts, str(chosen_row["id"])),
                    )
                    conn.execute(
                        "UPDATE layouts SET is_default = 1, updated_at_utc = ? WHERE id = ?",
                        (now_ts, str(chosen_row["id"])),
                    )
                    row = conn.execute(
                        f"{self._LAYOUT_SELECT} WHERE id = ?",
                        (str(chosen_row["id"]),),
                    ).fetchone()
                    if row is None:
                        raise RuntimeError("Failed to read promoted default layout")
                    chosen_record = self._row_to_layout_record(row)
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            return chosen_record

    def _revert_default_tf_135m_migration_sync(self) -> bool:
        """Atomically restore original timeframes on unedited migrated layout-4-future."""
        now_ts = self._now_utc()
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_immediate_tx(conn)
                marker_row = conn.execute(
                    "SELECT value_json FROM user_preferences WHERE key = ?",
                    (DEFAULT_TF_135M_MIGRATION_KEY,),
                ).fetchone()
                if marker_row is None:
                    conn.commit()
                    return False
                try:
                    marker = json.loads(str(marker_row["value_json"]))
                except (ValueError, TypeError):
                    conn.commit()
                    return False
                if not isinstance(marker, dict) or marker.get("status") != "migrated":
                    conn.commit()
                    return False
                orig_tfs = marker.get("original_timeframes")
                migrated_panes_raw = marker.get("migrated_panes_json")
                if not isinstance(orig_tfs, dict) or not isinstance(migrated_panes_raw, str):
                    conn.commit()
                    return False

                layout_row = conn.execute(
                    "SELECT panes_json FROM layouts WHERE id = ?",
                    (DEFAULT_LAYOUT_ID,),
                ).fetchone()
                if layout_row is None:
                    conn.commit()
                    return False
                try:
                    current_panes = json.loads(str(layout_row["panes_json"]))
                    migrated_panes = json.loads(migrated_panes_raw)
                except (ValueError, TypeError):
                    conn.commit()
                    return False
                if (
                    not isinstance(current_panes, list)
                    or not isinstance(migrated_panes, list)
                    or json.dumps(current_panes, sort_keys=True, separators=(",", ":"))
                    != json.dumps(migrated_panes, sort_keys=True, separators=(",", ":"))
                ):
                    conn.commit()
                    return False

                restored_panes: list[dict[str, Any]] = []
                for pane in current_panes:
                    if not isinstance(pane, dict):
                        conn.commit()
                        return False
                    pid = pane.get("pane_id")
                    if not isinstance(pid, str) or not isinstance(orig_tfs.get(pid), str):
                        conn.commit()
                        return False
                    restored_panes.append({**pane, "timeframe": str(orig_tfs[pid])})

                conn.execute(
                    "UPDATE layouts SET panes_json = ?, updated_at_utc = ? WHERE id = ?",
                    (json.dumps(restored_panes), now_ts, DEFAULT_LAYOUT_ID),
                )
                self._write_migration_marker_locked(
                    conn,
                    {"status": "reverted", "at_utc": now_ts},
                    now_ts,
                )
                conn.commit()
                return True
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def revert_default_tf_135m_migration(self) -> bool:
        """Atomically revert the 135m migration if layout-4-future is unchanged post-migration."""
        return await self._run_arbiter(
            self._revert_default_tf_135m_migration_sync,
            op_default_class=PriorityClass.P1,
        )

    async def ensure_default_layout(self) -> LayoutRecord:
        """Idempotently seed the default '4 Future' layout when layouts table is empty."""
        return await self._run_arbiter(
            self._ensure_default_layout_sync,
            op_default_class=PriorityClass.P1,
        )

    def _list_layouts_sync(self) -> list[LayoutRecord]:
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                f"""
                {self._LAYOUT_SELECT}
                ORDER BY is_default DESC, created_at_utc ASC, id ASC
                """
            ).fetchall()
            records: list[LayoutRecord] = []
            for row in rows:
                try:
                    records.append(self._row_to_layout_record(row))
                except (ValueError, TypeError, AttributeError) as exc:
                    logger.warning(
                        "Skipping corrupt layout row %s in list_layouts: %s",
                        row["id"],
                        exc,
                    )
            return records

    async def list_layouts(self) -> list[LayoutRecord]:
        """Return all layouts ordered by is_default DESC, created_at_utc ASC, id ASC."""
        return await self._run_arbiter(
            self._list_layouts_sync,
            op_default_class=PriorityClass.P1,
        )

    def _get_layout_sync(self, layout_id: str) -> LayoutRecord | None:
        if not isinstance(layout_id, str) or not layout_id.strip():
            return None
        clean_id = layout_id.strip()
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                f"{self._LAYOUT_SELECT} WHERE id = ?",
                (clean_id,),
            ).fetchone()
            return self._row_to_layout_record(row) if row is not None else None

    async def get_layout(self, layout_id: str) -> LayoutRecord | None:
        """Fetch a single layout by ID, or None if absent."""
        return await self._run_arbiter(
            self._get_layout_sync,
            layout_id,
            op_default_class=PriorityClass.P1,
        )

    def _create_layout_sync(
        self,
        *,
        name: str,
        template_id: str,
        panes: Sequence[Mapping[str, Any]],
        sync_config: Mapping[str, bool],
        is_default: bool = False,
        layout_id: str | None = None,
    ) -> LayoutRecord:
        clean_name = _validate_non_empty_str(name, "name")
        clean_template = _validate_non_empty_str(template_id, "template_id")
        clean_id = (
            self._validate_layout_id(layout_id)
            if layout_id is not None
            else uuid.uuid4().hex
        )
        panes_json = json.dumps([dict(p) for p in panes])
        sync_json = json.dumps({str(k): bool(v) for k, v in sync_config.items()})
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                existing = conn.execute(
                    "SELECT 1 FROM layouts WHERE id = ?",
                    (clean_id,),
                ).fetchone()
                if existing is not None:
                    raise ValueError(f"Layout id {clean_id!r} already exists")
                has_default = conn.execute(
                    "SELECT 1 FROM layouts WHERE is_default = 1 LIMIT 1"
                ).fetchone()
                effective_default = bool(is_default) or (has_default is None)
                if effective_default:
                    conn.execute("UPDATE layouts SET is_default = 0 WHERE is_default != 0")
                conn.execute(
                    """
                    INSERT INTO layouts (
                        id, name, template_id, panes_json, sync_config_json,
                        is_default, created_at_utc, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        clean_id,
                        clean_name,
                        clean_template,
                        panes_json,
                        sync_json,
                        int(effective_default),
                        now_ts,
                        now_ts,
                    ),
                )
                row = conn.execute(
                    f"{self._LAYOUT_SELECT} WHERE id = ?",
                    (clean_id,),
                ).fetchone()
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            if row is None:
                raise RuntimeError("Failed to read created layout")
            return self._row_to_layout_record(row)

    async def create_layout(
        self,
        *,
        name: str,
        template_id: str,
        panes: Sequence[Mapping[str, Any]],
        sync_config: Mapping[str, bool],
        is_default: bool = False,
        layout_id: str | None = None,
    ) -> LayoutRecord:
        """Create and persist a named layout atomically inside a SQLite transaction."""
        return await self._run_arbiter(
            self._create_layout_sync,
            name=name,
            template_id=template_id,
            panes=panes,
            sync_config=sync_config,
            is_default=is_default,
            layout_id=layout_id,
            op_default_class=PriorityClass.P1,
        )

    def _update_layout_sync(
        self,
        layout_id: str,
        *,
        name: str,
        template_id: str,
        panes: Sequence[Mapping[str, Any]],
        sync_config: Mapping[str, bool],
        is_default: bool | None = None,
    ) -> LayoutRecord | None:
        if not isinstance(layout_id, str) or not layout_id.strip():
            return None
        clean_id = layout_id.strip()
        clean_name = _validate_non_empty_str(name, "name")
        clean_template = _validate_non_empty_str(template_id, "template_id")
        panes_json = json.dumps([dict(p) for p in panes])
        sync_json = json.dumps({str(k): bool(v) for k, v in sync_config.items()})
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                existing = conn.execute(
                    "SELECT is_default FROM layouts WHERE id = ?",
                    (clean_id,),
                ).fetchone()
                if existing is None:
                    conn.rollback()
                    return None
                target_default = (
                    bool(existing["is_default"]) if is_default is None else bool(is_default)
                )
                if target_default:
                    conn.execute(
                        "UPDATE layouts SET is_default = 0 WHERE id != ? AND is_default != 0",
                        (clean_id,),
                    )
                conn.execute(
                    """
                    UPDATE layouts
                    SET name = ?,
                        template_id = ?,
                        panes_json = ?,
                        sync_config_json = ?,
                        is_default = ?,
                        updated_at_utc = ?
                    WHERE id = ?
                    """,
                    (
                        clean_name,
                        clean_template,
                        panes_json,
                        sync_json,
                        int(target_default),
                        now_ts,
                        clean_id,
                    ),
                )
                if not target_default and bool(existing["is_default"]):
                    oldest_other = conn.execute(
                        """
                        SELECT id FROM layouts
                        WHERE id != ?
                        ORDER BY created_at_utc ASC, id ASC
                        LIMIT 1
                        """,
                        (clean_id,),
                    ).fetchone()
                    promote_id = (
                        str(oldest_other["id"]) if oldest_other is not None else clean_id
                    )
                    conn.execute(
                        "UPDATE layouts SET is_default = 1, updated_at_utc = ? WHERE id = ?",
                        (now_ts, promote_id),
                    )
                row = conn.execute(
                    f"{self._LAYOUT_SELECT} WHERE id = ?",
                    (clean_id,),
                ).fetchone()
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            return self._row_to_layout_record(row) if row is not None else None

    async def update_layout(
        self,
        layout_id: str,
        *,
        name: str,
        template_id: str,
        panes: Sequence[Mapping[str, Any]],
        sync_config: Mapping[str, bool],
        is_default: bool | None = None,
    ) -> LayoutRecord | None:
        """Update an existing named layout atomically, or return None if absent."""
        return await self._run_arbiter(
            self._update_layout_sync,
            layout_id,
            name=name,
            template_id=template_id,
            panes=panes,
            sync_config=sync_config,
            is_default=is_default,
            op_default_class=PriorityClass.P1,
        )

    def _delete_layout_sync(self, layout_id: str) -> bool:
        if not isinstance(layout_id, str) or not layout_id.strip():
            return False
        clean_id = layout_id.strip()
        now_ts = self._now_utc()
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                existing = conn.execute(
                    "SELECT id, is_default FROM layouts WHERE id = ?",
                    (clean_id,),
                ).fetchone()
                if existing is None:
                    conn.rollback()
                    return False
                count_row = conn.execute("SELECT COUNT(*) AS cnt FROM layouts").fetchone()
                total_count = int(count_row["cnt"]) if count_row is not None else 0
                if total_count <= 1:
                    raise ValueError("Cannot delete the last remaining layout")
                was_default = bool(existing["is_default"])
                conn.execute("DELETE FROM layouts WHERE id = ?", (clean_id,))
                if was_default:
                    oldest_row = conn.execute(
                        """
                        SELECT id FROM layouts
                        ORDER BY created_at_utc ASC, id ASC
                        LIMIT 1
                        """
                    ).fetchone()
                    if oldest_row is not None:
                        conn.execute(
                            "UPDATE layouts SET is_default = 1, updated_at_utc = ? WHERE id = ?",
                            (now_ts, str(oldest_row["id"])),
                        )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            return True

    async def delete_layout(self, layout_id: str) -> bool:
        """Delete a layout, promoting oldest remaining if default; guard last layout."""
        return await self._run_arbiter(
            self._delete_layout_sync,
            layout_id,
            op_default_class=PriorityClass.P1,
        )

    @staticmethod
    def _normalize_drawing_scope_params(
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
    ) -> tuple[str, str, str]:
        clean_symbol = _validate_non_empty_str(symbol, "symbol").upper()

        contract_scope = ""
        if contract_id is not None:
            if not isinstance(contract_id, str):
                raise ValueError("contract_id must be a string when provided")
            stripped_cid = contract_id.strip()
            if stripped_cid:
                contract_scope = stripped_cid.upper()
                StorageDatasetKey("topstepx", False, contract_scope, "1m")

        pane_scope = ""
        if pane_id is not None:
            if not isinstance(pane_id, str):
                raise ValueError("pane_id must be a string when provided")
            stripped_pid = pane_id.strip()
            if stripped_pid:
                if stripped_pid in {".", ".."} or not _PANE_ID_RE.fullmatch(stripped_pid):
                    raise ValueError(
                        f"pane_id {pane_id!r} must match ^[A-Za-z0-9._-]{{1,64}}$"
                    )
                pane_scope = stripped_pid

        return clean_symbol, contract_scope, pane_scope

    @staticmethod
    def _validate_drawing_id_value(drawing_id: str) -> str:
        if not isinstance(drawing_id, str):
            raise ValueError("drawing_id must be a string")
        cleaned = drawing_id.strip()
        if not cleaned or cleaned in {".", ".."} or not _DRAWING_ID_RE.fullmatch(cleaned):
            raise ValueError(f"Invalid drawing_id: {drawing_id!r}")
        return cleaned

    @staticmethod
    def _validate_idempotency_key_value(idempotency_key: str | None) -> str | None:
        if idempotency_key is None:
            return None
        if not isinstance(idempotency_key, str) or not _IDEMPOTENCY_KEY_RE.fullmatch(
            idempotency_key
        ):
            raise ValueError(f"Invalid idempotency_key: {idempotency_key!r}")
        return idempotency_key

    @staticmethod
    def _row_to_drawing_record(row: sqlite3.Row) -> DrawingRecord:
        contract_raw = str(row["contract_id"])
        pane_raw = str(row["pane_id"])
        actor_raw = str(row["created_by"])
        actor: Literal["user", "agent"] = "agent" if actor_raw == "agent" else "user"
        return DrawingRecord(
            id=str(row["id"]),
            revision=int(row["revision"]),
            type=str(row["drawing_type"]),
            symbol=str(row["symbol"]),
            contract_id=contract_raw if contract_raw else None,
            pane_id=pane_raw if pane_raw else None,
            created_by=actor,
            source_bar_refs=[int(x) for x in json.loads(str(row["source_bar_refs_json"]))],
            coordinates=dict(json.loads(str(row["coordinates_json"]))),
            style=dict(json.loads(str(row["style_json"]))),
            metadata=dict(json.loads(str(row["metadata_json"]))),
            created_at_utc=int(row["created_at_utc"]),
            updated_at_utc=int(row["updated_at_utc"]),
        )

    @staticmethod
    def _drawing_record_to_dict(record: DrawingRecord) -> dict[str, Any]:
        return {
            "id": record.id,
            "revision": record.revision,
            "type": record.type,
            "symbol": record.symbol,
            "contract_id": record.contract_id,
            "pane_id": record.pane_id,
            "created_by": record.created_by,
            "source_bar_refs": list(record.source_bar_refs),
            "coordinates": dict(record.coordinates),
            "style": dict(record.style),
            "metadata": dict(record.metadata),
            "created_at_utc": record.created_at_utc,
            "updated_at_utc": record.updated_at_utc,
        }

    @staticmethod
    def _dict_to_drawing_record(data: Mapping[str, Any]) -> DrawingRecord:
        actor_raw = str(data["created_by"])
        actor: Literal["user", "agent"] = "agent" if actor_raw == "agent" else "user"
        return DrawingRecord(
            id=str(data["id"]),
            revision=int(data["revision"]),
            type=str(data["type"]),
            symbol=str(data["symbol"]),
            contract_id=str(data["contract_id"]) if data.get("contract_id") else None,
            pane_id=str(data["pane_id"]) if data.get("pane_id") else None,
            created_by=actor,
            source_bar_refs=[int(x) for x in data["source_bar_refs"]],
            coordinates=dict(data["coordinates"]),
            style=dict(data["style"]),
            metadata=dict(data["metadata"]),
            created_at_utc=int(data["created_at_utc"]),
            updated_at_utc=int(data["updated_at_utc"]),
        )

    @staticmethod
    def _read_scope_meta_locked(
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
    ) -> tuple[int, int, int]:
        row = conn.execute(
            """
            SELECT scope_revision, undo_cursor, max_seq
            FROM drawing_scopes
            WHERE symbol = ? AND contract_id = ? AND pane_id = ?
            """,
            scope_params,
        ).fetchone()
        if row is None:
            return 0, 0, 0
        return int(row["scope_revision"]), int(row["undo_cursor"]), int(row["max_seq"])

    @staticmethod
    def _has_undo_row_locked(
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        undo_cursor: int,
    ) -> bool:
        if undo_cursor <= 0:
            return False
        row = conn.execute(
            """
            SELECT 1 FROM drawing_history
            WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq = ?
            LIMIT 1
            """,
            (*scope_params, undo_cursor),
        ).fetchone()
        return row is not None

    @staticmethod
    def _has_redo_row_locked(
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        undo_cursor: int,
        max_seq: int,
    ) -> bool:
        if undo_cursor >= max_seq:
            return False
        row = conn.execute(
            """
            SELECT 1 FROM drawing_history
            WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq > ?
            LIMIT 1
            """,
            (*scope_params, undo_cursor),
        ).fetchone()
        return row is not None

    def _list_scope_drawings_locked(
        self,
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
    ) -> list[DrawingRecord]:
        rows = conn.execute(
            """
            SELECT symbol, contract_id, pane_id, id, revision, drawing_type,
                   created_by, source_bar_refs_json, coordinates_json,
                   style_json, metadata_json, created_at_utc, updated_at_utc
            FROM drawings
            WHERE symbol = ? AND contract_id = ? AND pane_id = ?
            ORDER BY created_at_utc ASC, id ASC
            """,
            scope_params,
        ).fetchall()
        return [self._row_to_drawing_record(row) for row in rows]

    def _check_idempotency_locked(
        self,
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        idempotency_key: str | None,
        request_fingerprint: str,
    ) -> DrawingCommandExecutionResult | None:
        if idempotency_key is None:
            return None
        row = conn.execute(
            """
            SELECT request_fingerprint, response_json
            FROM drawing_idempotency
            WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND idempotency_key = ?
            """,
            (*scope_params, idempotency_key),
        ).fetchone()
        if row is None:
            return None
        if str(row["request_fingerprint"]) != request_fingerprint:
            raise IdempotencyConflictError(idempotency_key)
        stored = json.loads(str(row["response_json"]))
        return DrawingCommandExecutionResult(
            symbol=str(stored["symbol"]),
            contract_id=str(stored["contract_id"]) if stored.get("contract_id") else None,
            pane_id=str(stored["pane_id"]) if stored.get("pane_id") else None,
            scope_revision=int(stored["scope_revision"]),
            command_type=str(stored["command_type"]),
            can_undo=bool(stored["can_undo"]),
            can_redo=bool(stored["can_redo"]),
            deduplicated=True,
            changed=False,
            affected_ids=[str(x) for x in stored["affected_ids"]],
            drawings=[self._dict_to_drawing_record(d) for d in stored["drawings"]],
        )

    def _store_idempotency_locked(
        self,
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        idempotency_key: str | None,
        request_fingerprint: str,
        result: DrawingCommandExecutionResult,
        now_ts: int,
    ) -> None:
        if idempotency_key is None:
            return
        payload = {
            "symbol": result.symbol,
            "contract_id": result.contract_id,
            "pane_id": result.pane_id,
            "scope_revision": result.scope_revision,
            "command_type": result.command_type,
            "can_undo": result.can_undo,
            "can_redo": result.can_redo,
            "affected_ids": list(result.affected_ids),
            "drawings": [self._drawing_record_to_dict(d) for d in result.drawings],
        }
        conn.execute(
            """
            INSERT INTO drawing_idempotency (
                symbol, contract_id, pane_id, idempotency_key,
                request_fingerprint, applied_revision, response_json, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                *scope_params,
                idempotency_key,
                request_fingerprint,
                result.scope_revision,
                json.dumps(payload, allow_nan=False, separators=(",", ":")),
                now_ts,
            ),
        )
        conn.execute(
            """
            DELETE FROM drawing_idempotency
            WHERE symbol = ? AND contract_id = ? AND pane_id = ?
              AND rowid NOT IN (
                  SELECT rowid FROM drawing_idempotency
                  WHERE symbol = ? AND contract_id = ? AND pane_id = ?
                  ORDER BY rowid DESC
                  LIMIT ?
              )
            """,
            (*scope_params, *scope_params, MAX_IDEMPOTENCY_ENTRIES_PER_SCOPE),
        )

    @staticmethod
    def _upsert_drawing_locked(
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        obj: Mapping[str, Any],
    ) -> None:
        conn.execute(
            """
            INSERT INTO drawings (
                symbol, contract_id, pane_id, id, revision, drawing_type,
                created_by, source_bar_refs_json, coordinates_json,
                style_json, metadata_json, created_at_utc, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (symbol, contract_id, pane_id, id) DO UPDATE SET
                revision = excluded.revision,
                drawing_type = excluded.drawing_type,
                created_by = excluded.created_by,
                source_bar_refs_json = excluded.source_bar_refs_json,
                coordinates_json = excluded.coordinates_json,
                style_json = excluded.style_json,
                metadata_json = excluded.metadata_json,
                created_at_utc = excluded.created_at_utc,
                updated_at_utc = excluded.updated_at_utc
            """,
            (
                *scope_params,
                str(obj["id"]),
                int(obj["revision"]),
                str(obj["type"]),
                str(obj["created_by"]),
                json.dumps(obj["source_bar_refs"], allow_nan=False, separators=(",", ":")),
                json.dumps(obj["coordinates"], allow_nan=False, separators=(",", ":")),
                json.dumps(obj["style"], allow_nan=False, separators=(",", ":")),
                json.dumps(obj["metadata"], allow_nan=False, separators=(",", ":")),
                int(obj["created_at_utc"]),
                int(obj["updated_at_utc"]),
            ),
        )

    @staticmethod
    def _upsert_scope_meta_locked(
        conn: sqlite3.Connection,
        scope_params: tuple[str, str, str],
        scope_revision: int,
        undo_cursor: int,
        max_seq: int,
        now_ts: int,
    ) -> None:
        conn.execute(
            """
            INSERT INTO drawing_scopes (
                symbol, contract_id, pane_id, scope_revision,
                undo_cursor, max_seq, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (symbol, contract_id, pane_id) DO UPDATE SET
                scope_revision = excluded.scope_revision,
                undo_cursor = excluded.undo_cursor,
                max_seq = excluded.max_seq,
                updated_at_utc = excluded.updated_at_utc
            """,
            (*scope_params, scope_revision, undo_cursor, max_seq, now_ts),
        )

    def _list_drawings_scope_sync(
        self,
        symbol: str,
        *,
        contract_id: str | None = None,
        pane_id: str | None = None,
    ) -> DrawingScopeSnapshot:
        scope_params = self._normalize_drawing_scope_params(symbol, contract_id, pane_id)
        clean_symbol, contract_scope, pane_scope = scope_params
        with self._lock:
            conn = self._ensure_conn_locked()
            scope_rev, undo_cursor, max_seq = self._read_scope_meta_locked(conn, scope_params)
            can_undo = self._has_undo_row_locked(conn, scope_params, undo_cursor)
            can_redo = self._has_redo_row_locked(conn, scope_params, undo_cursor, max_seq)
            drawings = self._list_scope_drawings_locked(conn, scope_params)
        return DrawingScopeSnapshot(
            symbol=clean_symbol,
            contract_id=contract_scope or None,
            pane_id=pane_scope or None,
            scope_revision=scope_rev,
            can_undo=can_undo,
            can_redo=can_redo,
            drawings=drawings,
        )

    async def list_drawings_scope(
        self,
        symbol: str,
        *,
        contract_id: str | None = None,
        pane_id: str | None = None,
    ) -> DrawingScopeSnapshot:
        """Return persisted drawings and scope revision metadata for a target scope."""
        return await self._run_arbiter(
            self._list_drawings_scope_sync,
            symbol,
            contract_id=contract_id,
            pane_id=pane_id,
            op_default_class=PriorityClass.P1,
        )

    def _execute_drawing_command_sync(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        command_type: str,
        actor: Literal["user", "agent"],
        operations: Sequence[Mapping[str, Any]],
        request_fingerprint: str,
        idempotency_key: str | None = None,
        merge_validator: Callable[[str, Mapping[str, Any], Mapping[str, Any]], dict[str, Any]]
        | None = None,
    ) -> DrawingCommandExecutionResult:
        scope_params = self._normalize_drawing_scope_params(symbol, contract_id, pane_id)
        clean_symbol, contract_scope, pane_scope = scope_params
        safe_expected = _validate_sqlite_int64(expected_revision, "expected_revision")
        if safe_expected < 0:
            raise ValueError("expected_revision must be >= 0")
        if actor not in _VALID_DRAWING_ACTORS:
            raise ValueError(f"Invalid actor: {actor!r}")
        clean_idem = self._validate_idempotency_key_value(idempotency_key)
        clean_fp = _validate_non_empty_str(request_fingerprint, "request_fingerprint")
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                cached = self._check_idempotency_locked(conn, scope_params, clean_idem, clean_fp)
                if cached is not None:
                    conn.rollback()
                    return cached

                current_rev, undo_cursor, max_seq = self._read_scope_meta_locked(
                    conn, scope_params
                )
                if safe_expected != current_rev:
                    raise RevisionConflictError(current_rev, safe_expected)

                existing_records = self._list_scope_drawings_locked(conn, scope_params)
                current_map: dict[str, dict[str, Any]] = {
                    rec.id: self._drawing_record_to_dict(rec) for rec in existing_records
                }

                if command_type == "clear":
                    if not current_map:
                        result = DrawingCommandExecutionResult(
                            symbol=clean_symbol,
                            contract_id=contract_scope or None,
                            pane_id=pane_scope or None,
                            scope_revision=current_rev,
                            command_type="clear",
                            can_undo=self._has_undo_row_locked(conn, scope_params, undo_cursor),
                            can_redo=self._has_redo_row_locked(
                                conn, scope_params, undo_cursor, max_seq
                            ),
                            deduplicated=False,
                            changed=False,
                            affected_ids=[],
                            drawings=[],
                        )
                        self._store_idempotency_locked(
                            conn, scope_params, clean_idem, clean_fp, result, now_ts
                        )
                        conn.commit()
                        return result

                    before_snapshots = [current_map[did] for did in current_map]
                    after_snapshots: list[dict[str, Any]] = []
                    affected_ids = list(current_map.keys())
                    new_rev = current_rev + 1
                    new_seq = undo_cursor + 1
                    conn.execute(
                        """
                        DELETE FROM drawings
                        WHERE symbol = ? AND contract_id = ? AND pane_id = ?
                        """,
                        scope_params,
                    )
                else:
                    if not operations:
                        raise ValueError("Drawing command requires at least one operation")
                    new_rev = current_rev + 1
                    new_seq = undo_cursor + 1
                    working_map: dict[str, dict[str, Any]] = dict(current_map)
                    touched_ids: list[str] = []
                    seen_touched: set[str] = set()

                    def _mark_touched(target_id: str) -> None:
                        if target_id in seen_touched:
                            raise ValueError(
                                f"Duplicate or conflicting batch operation targeting {target_id!r}"
                            )
                        seen_touched.add(target_id)
                        touched_ids.append(target_id)

                    for op in operations:
                        action = str(op["action"])
                        if action == "create":
                            spec = op["drawing"]
                            did = self._validate_drawing_id_value(str(spec["id"]))
                            if did in working_map:
                                raise DrawingConflictError(did)
                            obj_actor = spec.get("created_by") or actor
                            if obj_actor not in _VALID_DRAWING_ACTORS:
                                raise ValueError(f"Invalid created_by: {obj_actor!r}")
                            working_map[did] = {
                                "id": did,
                                "revision": new_rev,
                                "type": str(spec["type"]),
                                "symbol": clean_symbol,
                                "contract_id": contract_scope or None,
                                "pane_id": pane_scope or None,
                                "created_by": obj_actor,
                                "source_bar_refs": [int(x) for x in spec["source_bar_refs"]],
                                "coordinates": dict(spec["coordinates"]),
                                "style": dict(spec["style"]),
                                "metadata": dict(spec["metadata"]),
                                "created_at_utc": now_ts,
                                "updated_at_utc": now_ts,
                            }
                            _mark_touched(did)
                        elif action == "update":
                            did = self._validate_drawing_id_value(str(op["drawing_id"]))
                            if did not in working_map:
                                raise DrawingNotFoundError(did)
                            prev_obj = working_map[did]
                            patch = op["drawing"]
                            if merge_validator is not None:
                                merged_spec = merge_validator(did, prev_obj, patch)
                            else:
                                merged_spec = {
                                    "type": patch.get("type", prev_obj["type"]),
                                    "coordinates": patch.get(
                                        "coordinates", prev_obj["coordinates"]
                                    ),
                                    "source_bar_refs": patch.get(
                                        "source_bar_refs", prev_obj["source_bar_refs"]
                                    ),
                                    "style": patch.get("style", prev_obj["style"]),
                                    "metadata": patch.get("metadata", prev_obj["metadata"]),
                                }
                            working_map[did] = {
                                "id": did,
                                "revision": new_rev,
                                "type": str(merged_spec["type"]),
                                "symbol": clean_symbol,
                                "contract_id": contract_scope or None,
                                "pane_id": pane_scope or None,
                                "created_by": prev_obj["created_by"],
                                "source_bar_refs": [int(x) for x in merged_spec["source_bar_refs"]],
                                "coordinates": dict(merged_spec["coordinates"]),
                                "style": dict(merged_spec["style"]),
                                "metadata": dict(merged_spec["metadata"]),
                                "created_at_utc": int(prev_obj["created_at_utc"]),
                                "updated_at_utc": now_ts,
                            }
                            _mark_touched(did)
                        elif action == "delete":
                            did = self._validate_drawing_id_value(str(op["drawing_id"]))
                            if did not in working_map:
                                raise DrawingNotFoundError(did)
                            del working_map[did]
                            _mark_touched(did)
                        else:
                            raise ValueError(f"Unsupported drawing operation action: {action!r}")

                    if len(working_map) > MAX_DRAWINGS_PER_SCOPE:
                        raise ScopeLimitError(MAX_DRAWINGS_PER_SCOPE, len(working_map))

                    before_snapshots = [
                        current_map[did] for did in touched_ids if did in current_map
                    ]
                    after_snapshots = [
                        working_map[did] for did in touched_ids if did in working_map
                    ]
                    affected_ids = touched_ids

                    for did in touched_ids:
                        if did in current_map and did not in working_map:
                            conn.execute(
                                """
                                DELETE FROM drawings
                                WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND id = ?
                                """,
                                (*scope_params, did),
                            )
                        elif did in working_map:
                            self._upsert_drawing_locked(conn, scope_params, working_map[did])

                conn.execute(
                    """
                    DELETE FROM drawing_history
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq > ?
                    """,
                    (*scope_params, undo_cursor),
                )
                conn.execute(
                    """
                    INSERT INTO drawing_history (
                        symbol, contract_id, pane_id, seq, command_type,
                        actor, before_json, after_json, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        *scope_params,
                        new_seq,
                        command_type,
                        actor,
                        json.dumps(before_snapshots, allow_nan=False, separators=(",", ":")),
                        json.dumps(after_snapshots, allow_nan=False, separators=(",", ":")),
                        now_ts,
                    ),
                )
                if new_seq > MAX_UNDO_HISTORY:
                    min_keep_seq = new_seq - MAX_UNDO_HISTORY + 1
                    conn.execute(
                        """
                        DELETE FROM drawing_history
                        WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq < ?
                        """,
                        (*scope_params, min_keep_seq),
                    )
                self._upsert_scope_meta_locked(
                    conn, scope_params, new_rev, new_seq, new_seq, now_ts
                )
                final_drawings = self._list_scope_drawings_locked(conn, scope_params)
                result = DrawingCommandExecutionResult(
                    symbol=clean_symbol,
                    contract_id=contract_scope or None,
                    pane_id=pane_scope or None,
                    scope_revision=new_rev,
                    command_type=command_type,
                    can_undo=True,
                    can_redo=False,
                    deduplicated=False,
                    changed=True,
                    affected_ids=affected_ids,
                    drawings=final_drawings,
                )
                self._store_idempotency_locked(
                    conn, scope_params, clean_idem, clean_fp, result, now_ts
                )
                conn.commit()
                return result
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def execute_drawing_command(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        command_type: str,
        actor: Literal["user", "agent"],
        operations: Sequence[Mapping[str, Any]],
        request_fingerprint: str,
        idempotency_key: str | None = None,
        merge_validator: Callable[[str, Mapping[str, Any], Mapping[str, Any]], dict[str, Any]]
        | None = None,
    ) -> DrawingCommandExecutionResult:
        """Atomically execute a drawing command with idempotency, OCC, and Undo history."""
        return await self._run_arbiter(
            self._execute_drawing_command_sync,
            symbol=symbol,
            contract_id=contract_id,
            pane_id=pane_id,
            expected_revision=expected_revision,
            command_type=command_type,
            actor=actor,
            operations=operations,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            merge_validator=merge_validator,
            op_default_class=PriorityClass.P1,
        )

    def _undo_drawing_command_sync(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        actor: Literal["user", "agent"],
        request_fingerprint: str,
        idempotency_key: str | None = None,
    ) -> DrawingCommandExecutionResult:
        scope_params = self._normalize_drawing_scope_params(symbol, contract_id, pane_id)
        clean_symbol, contract_scope, pane_scope = scope_params
        safe_expected = _validate_sqlite_int64(expected_revision, "expected_revision")
        if safe_expected < 0:
            raise ValueError("expected_revision must be >= 0")
        if actor not in _VALID_DRAWING_ACTORS:
            raise ValueError(f"Invalid actor: {actor!r}")
        clean_idem = self._validate_idempotency_key_value(idempotency_key)
        clean_fp = _validate_non_empty_str(request_fingerprint, "request_fingerprint")
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                cached = self._check_idempotency_locked(conn, scope_params, clean_idem, clean_fp)
                if cached is not None:
                    conn.rollback()
                    return cached

                current_rev, undo_cursor, max_seq = self._read_scope_meta_locked(
                    conn, scope_params
                )
                if safe_expected != current_rev:
                    raise RevisionConflictError(current_rev, safe_expected)

                if undo_cursor <= 0:
                    raise NothingToUndoError("Nothing to undo in this drawing scope")
                history_row = conn.execute(
                    """
                    SELECT before_json, after_json
                    FROM drawing_history
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq = ?
                    """,
                    (*scope_params, undo_cursor),
                ).fetchone()
                if history_row is None:
                    raise NothingToUndoError("Nothing to undo in this drawing scope")

                before_objs: list[dict[str, Any]] = json.loads(str(history_row["before_json"]))
                after_objs: list[dict[str, Any]] = json.loads(str(history_row["after_json"]))
                before_by_id = {str(obj["id"]): obj for obj in before_objs}
                after_by_id = {str(obj["id"]): obj for obj in after_objs}

                existing_count_row = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM drawings
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ?
                    """,
                    scope_params,
                ).fetchone()
                existing_count = int(existing_count_row["cnt"]) if existing_count_row else 0
                deletes_count = sum(1 for oid in after_by_id if oid not in before_by_id)
                inserts_count = sum(1 for oid in before_by_id if oid not in after_by_id)
                projected_count = existing_count - deletes_count + inserts_count
                if projected_count > MAX_DRAWINGS_PER_SCOPE:
                    raise ScopeLimitError(MAX_DRAWINGS_PER_SCOPE, projected_count)

                new_rev = current_rev + 1
                for oid in after_by_id:
                    if oid not in before_by_id:
                        conn.execute(
                            """
                            DELETE FROM drawings
                            WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND id = ?
                            """,
                            (*scope_params, oid),
                        )
                for obj in before_objs:
                    restored = dict(obj)
                    restored["revision"] = new_rev
                    restored["updated_at_utc"] = now_ts
                    self._upsert_drawing_locked(conn, scope_params, restored)

                prev_row = conn.execute(
                    """
                    SELECT MAX(seq) AS prev_seq
                    FROM drawing_history
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq < ?
                    """,
                    (*scope_params, undo_cursor),
                ).fetchone()
                new_cursor = (
                    int(prev_row["prev_seq"])
                    if prev_row is not None and prev_row["prev_seq"] is not None
                    else 0
                )
                self._upsert_scope_meta_locked(
                    conn, scope_params, new_rev, new_cursor, max_seq, now_ts
                )
                affected_ids = list(
                    dict.fromkeys(
                        [
                            *(str(o["id"]) for o in before_objs),
                            *(str(o["id"]) for o in after_objs),
                        ]
                    )
                )
                final_drawings = self._list_scope_drawings_locked(conn, scope_params)
                result = DrawingCommandExecutionResult(
                    symbol=clean_symbol,
                    contract_id=contract_scope or None,
                    pane_id=pane_scope or None,
                    scope_revision=new_rev,
                    command_type="undo",
                    can_undo=self._has_undo_row_locked(conn, scope_params, new_cursor),
                    can_redo=self._has_redo_row_locked(conn, scope_params, new_cursor, max_seq),
                    deduplicated=False,
                    changed=True,
                    affected_ids=affected_ids,
                    drawings=final_drawings,
                )
                self._store_idempotency_locked(
                    conn, scope_params, clean_idem, clean_fp, result, now_ts
                )
                conn.commit()
                return result
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def undo_drawing_command(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        actor: Literal["user", "agent"],
        request_fingerprint: str,
        idempotency_key: str | None = None,
    ) -> DrawingCommandExecutionResult:
        """Atomically undo the latest drawing command in scope with OCC and idempotency."""
        return await self._run_arbiter(
            self._undo_drawing_command_sync,
            symbol=symbol,
            contract_id=contract_id,
            pane_id=pane_id,
            expected_revision=expected_revision,
            actor=actor,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            op_default_class=PriorityClass.P1,
        )

    def _redo_drawing_command_sync(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        actor: Literal["user", "agent"],
        request_fingerprint: str,
        idempotency_key: str | None = None,
    ) -> DrawingCommandExecutionResult:
        scope_params = self._normalize_drawing_scope_params(symbol, contract_id, pane_id)
        clean_symbol, contract_scope, pane_scope = scope_params
        safe_expected = _validate_sqlite_int64(expected_revision, "expected_revision")
        if safe_expected < 0:
            raise ValueError("expected_revision must be >= 0")
        if actor not in _VALID_DRAWING_ACTORS:
            raise ValueError(f"Invalid actor: {actor!r}")
        clean_idem = self._validate_idempotency_key_value(idempotency_key)
        clean_fp = _validate_non_empty_str(request_fingerprint, "request_fingerprint")
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                self._begin_tx(conn)
                cached = self._check_idempotency_locked(conn, scope_params, clean_idem, clean_fp)
                if cached is not None:
                    conn.rollback()
                    return cached

                current_rev, undo_cursor, max_seq = self._read_scope_meta_locked(
                    conn, scope_params
                )
                if safe_expected != current_rev:
                    raise RevisionConflictError(current_rev, safe_expected)

                if undo_cursor >= max_seq:
                    raise NothingToRedoError("Nothing to redo in this drawing scope")
                history_row = conn.execute(
                    """
                    SELECT seq, before_json, after_json
                    FROM drawing_history
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND seq > ?
                    ORDER BY seq ASC
                    LIMIT 1
                    """,
                    (*scope_params, undo_cursor),
                ).fetchone()
                if history_row is None:
                    raise NothingToRedoError("Nothing to redo in this drawing scope")

                target_seq = int(history_row["seq"])
                before_objs: list[dict[str, Any]] = json.loads(str(history_row["before_json"]))
                after_objs: list[dict[str, Any]] = json.loads(str(history_row["after_json"]))
                before_by_id = {str(obj["id"]): obj for obj in before_objs}
                after_by_id = {str(obj["id"]): obj for obj in after_objs}

                existing_count_row = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM drawings
                    WHERE symbol = ? AND contract_id = ? AND pane_id = ?
                    """,
                    scope_params,
                ).fetchone()
                existing_count = int(existing_count_row["cnt"]) if existing_count_row else 0
                deletes_count = sum(1 for oid in before_by_id if oid not in after_by_id)
                inserts_count = sum(1 for oid in after_by_id if oid not in before_by_id)
                projected_count = existing_count - deletes_count + inserts_count
                if projected_count > MAX_DRAWINGS_PER_SCOPE:
                    raise ScopeLimitError(MAX_DRAWINGS_PER_SCOPE, projected_count)

                new_rev = current_rev + 1
                for oid in before_by_id:
                    if oid not in after_by_id:
                        conn.execute(
                            """
                            DELETE FROM drawings
                            WHERE symbol = ? AND contract_id = ? AND pane_id = ? AND id = ?
                            """,
                            (*scope_params, oid),
                        )
                for obj in after_objs:
                    reapplied = dict(obj)
                    reapplied["revision"] = new_rev
                    reapplied["updated_at_utc"] = now_ts
                    self._upsert_drawing_locked(conn, scope_params, reapplied)

                self._upsert_scope_meta_locked(
                    conn, scope_params, new_rev, target_seq, max_seq, now_ts
                )
                affected_ids = list(
                    dict.fromkeys(
                        [
                            *(str(o["id"]) for o in before_objs),
                            *(str(o["id"]) for o in after_objs),
                        ]
                    )
                )
                final_drawings = self._list_scope_drawings_locked(conn, scope_params)
                result = DrawingCommandExecutionResult(
                    symbol=clean_symbol,
                    contract_id=contract_scope or None,
                    pane_id=pane_scope or None,
                    scope_revision=new_rev,
                    command_type="redo",
                    can_undo=True,
                    can_redo=self._has_redo_row_locked(conn, scope_params, target_seq, max_seq),
                    deduplicated=False,
                    changed=True,
                    affected_ids=affected_ids,
                    drawings=final_drawings,
                )
                self._store_idempotency_locked(
                    conn, scope_params, clean_idem, clean_fp, result, now_ts
                )
                conn.commit()
                return result
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def redo_drawing_command(
        self,
        *,
        symbol: str,
        contract_id: str | None,
        pane_id: str | None,
        expected_revision: int,
        actor: Literal["user", "agent"],
        request_fingerprint: str,
        idempotency_key: str | None = None,
    ) -> DrawingCommandExecutionResult:
        """Atomically redo the next undone drawing command in scope with OCC and idempotency."""
        return await self._run_arbiter(
            self._redo_drawing_command_sync,
            symbol=symbol,
            contract_id=contract_id,
            pane_id=pane_id,
            expected_revision=expected_revision,
            actor=actor,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            op_default_class=PriorityClass.P1,
        )

    @staticmethod
    def _row_to_drawing_template(row: sqlite3.Row) -> DrawingTemplateRecord:
        return DrawingTemplateRecord(
            id=str(row["id"]),
            name=str(row["name"]),
            drawing_type=str(row["drawing_type"]),
            style=json.loads(str(row["style_json"])),
            metadata=json.loads(str(row["metadata_json"])),
            is_default=bool(int(row["is_default"])),
            created_at_utc=int(row["created_at_utc"]),
            updated_at_utc=int(row["updated_at_utc"]),
        )

    def _list_drawing_templates_sync(
        self, drawing_type: str | None = None
    ) -> list[DrawingTemplateRecord]:
        with self._lock:
            conn = self._ensure_conn_locked()
            if drawing_type is not None:
                rows = conn.execute(
                    """
                    SELECT
                        id, name, drawing_type, style_json, metadata_json,
                        is_default, created_at_utc, updated_at_utc
                    FROM drawing_templates
                    WHERE drawing_type = ?
                    ORDER BY name ASC, id ASC
                    """,
                    (drawing_type,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT
                        id, name, drawing_type, style_json, metadata_json,
                        is_default, created_at_utc, updated_at_utc
                    FROM drawing_templates
                    ORDER BY drawing_type ASC, name ASC, id ASC
                    """
                ).fetchall()
            return [self._row_to_drawing_template(row) for row in rows]

    async def list_drawing_templates(
        self, drawing_type: str | None = None
    ) -> list[DrawingTemplateRecord]:
        """List saved drawing style/metadata templates, optionally filtered by drawing_type."""
        return await self._run_arbiter(
            self._list_drawing_templates_sync,
            drawing_type,
            op_default_class=PriorityClass.P1,
        )

    def _upsert_drawing_template_sync(
        self,
        *,
        name: str,
        drawing_type: str,
        style: dict[str, Any],
        metadata: dict[str, Any],
    ) -> DrawingTemplateRecord:
        clean_name = _validate_non_empty_str(name, "template.name")
        clean_type = _validate_non_empty_str(drawing_type, "template.drawing_type")
        style_json = json.dumps(style, allow_nan=False, separators=(",", ":"))
        metadata_json = json.dumps(metadata, allow_nan=False, separators=(",", ":"))
        now_ts = int(datetime.now(UTC).timestamp())

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                existing = conn.execute(
                    """
                    SELECT id, created_at_utc, is_default
                    FROM drawing_templates
                    WHERE drawing_type = ? AND name = ?
                    """,
                    (clean_type, clean_name),
                ).fetchone()
                if existing is not None:
                    template_id = str(existing["id"])
                    created_at_utc = int(existing["created_at_utc"])
                    is_default = bool(int(existing["is_default"]))
                    conn.execute(
                        """
                        UPDATE drawing_templates
                        SET style_json = ?, metadata_json = ?, updated_at_utc = ?
                        WHERE id = ?
                        """,
                        (style_json, metadata_json, now_ts, template_id),
                    )
                else:
                    count_row = conn.execute(
                        "SELECT COUNT(*) AS cnt FROM drawing_templates"
                    ).fetchone()
                    current_count = int(count_row["cnt"]) if count_row else 0
                    if current_count >= MAX_DRAWING_TEMPLATES:
                        raise ScopeLimitError(MAX_DRAWING_TEMPLATES, current_count + 1)
                    template_id = f"tpl-{uuid.uuid4().hex[:16]}"
                    created_at_utc = now_ts
                    is_default = False
                    conn.execute(
                        """
                        INSERT INTO drawing_templates (
                            id, name, drawing_type, style_json, metadata_json,
                            is_default, created_at_utc, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            template_id,
                            clean_name,
                            clean_type,
                            style_json,
                            metadata_json,
                            0,
                            created_at_utc,
                            now_ts,
                        ),
                    )
                conn.commit()
                return DrawingTemplateRecord(
                    id=template_id,
                    name=clean_name,
                    drawing_type=clean_type,
                    style=dict(style),
                    metadata=dict(metadata),
                    is_default=is_default,
                    created_at_utc=created_at_utc,
                    updated_at_utc=now_ts,
                )
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def upsert_drawing_template(
        self,
        *,
        name: str,
        drawing_type: str,
        style: dict[str, Any],
        metadata: dict[str, Any],
    ) -> DrawingTemplateRecord:
        """Create or update a named drawing template keyed by (drawing_type, name)."""
        return await self._run_arbiter(
            self._upsert_drawing_template_sync,
            name=name,
            drawing_type=drawing_type,
            style=style,
            metadata=metadata,
            op_default_class=PriorityClass.P1,
        )

    def _set_default_drawing_template_sync(
        self, template_id: str, is_default: bool = True
    ) -> DrawingTemplateRecord | None:
        clean_id = _validate_non_empty_str(template_id, "template_id")
        now_ts = int(datetime.now(UTC).timestamp())
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT id, drawing_type
                    FROM drawing_templates
                    WHERE id = ?
                    """,
                    (clean_id,),
                ).fetchone()
                if existing is None:
                    if conn.in_transaction:
                        conn.rollback()
                    return None
                drawing_type = str(existing["drawing_type"])
                if is_default:
                    conn.execute(
                        """
                        UPDATE drawing_templates
                        SET is_default = 0
                        WHERE drawing_type = ? AND is_default = 1 AND id != ?
                        """,
                        (drawing_type, clean_id),
                    )
                cur = conn.execute(
                    """
                    UPDATE drawing_templates
                    SET is_default = ?, updated_at_utc = ?
                    WHERE id = ?
                    """,
                    (1 if is_default else 0, now_ts, clean_id),
                )
                if cur.rowcount == 0:
                    if conn.in_transaction:
                        conn.rollback()
                    return None
                updated_row = conn.execute(
                    """
                    SELECT
                        id, name, drawing_type, style_json, metadata_json,
                        is_default, created_at_utc, updated_at_utc
                    FROM drawing_templates
                    WHERE id = ?
                    """,
                    (clean_id,),
                ).fetchone()
                if updated_row is None:
                    if conn.in_transaction:
                        conn.rollback()
                    return None
                record = self._row_to_drawing_template(updated_row)
                conn.commit()
                return record
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def set_default_drawing_template(
        self, template_id: str, is_default: bool = True
    ) -> DrawingTemplateRecord | None:
        """Atomically set or unset a saved drawing template as the default for its drawing_type."""
        return await self._run_arbiter(
            self._set_default_drawing_template_sync,
            template_id,
            is_default,
            op_default_class=PriorityClass.P1,
        )

    def _delete_drawing_template_sync(self, template_id: str) -> bool:
        clean_id = _validate_non_empty_str(template_id, "template_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            cur = conn.execute(
                "DELETE FROM drawing_templates WHERE id = ?",
                (clean_id,),
            )
            conn.commit()
            return cur.rowcount > 0

    async def delete_drawing_template(self, template_id: str) -> bool:
        """Delete a saved drawing template by ID."""
        return await self._run_arbiter(
            self._delete_drawing_template_sync,
            template_id,
            op_default_class=PriorityClass.P1,
        )

    def _get_user_preference_sync(self, key: str) -> dict[str, Any] | None:
        clean_key = _validate_non_empty_str(key, "key")
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                "SELECT value_json FROM user_preferences WHERE key = ?",
                (clean_key,),
            ).fetchone()
        if row is None:
            return None
        parsed = json.loads(str(row["value_json"]))
        return dict(parsed) if isinstance(parsed, dict) else None

    async def get_user_preference(self, key: str) -> dict[str, Any] | None:
        """Read a JSON preference object by key."""
        return await self._run_arbiter(
            self._get_user_preference_sync,
            key,
            op_default_class=PriorityClass.P1,
        )

    def _upsert_user_preference_sync(
        self, key: str, value: Mapping[str, Any]
    ) -> dict[str, Any]:
        clean_key = _validate_non_empty_str(key, "key")
        clean_val = dict(value)
        value_json = json.dumps(clean_val, allow_nan=False, separators=(",", ":"))
        now_ts = self._now_utc()
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                conn.execute(
                    """
                    INSERT INTO user_preferences (key, value_json, updated_at_utc)
                    VALUES (?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value_json = excluded.value_json,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (clean_key, value_json, now_ts),
                )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
        return clean_val

    async def upsert_user_preference(
        self, key: str, value: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Persist a JSON preference object keyed by name."""
        return await self._run_arbiter(
            self._upsert_user_preference_sync,
            key,
            value,
            op_default_class=PriorityClass.P1,
        )

    @staticmethod
    def _row_to_chart_setting_template(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": str(row["id"]),
            "name": str(row["name"]),
            "settings": json.loads(str(row["settings_json"])),
            "created_at_utc": int(row["created_at_utc"]),
            "updated_at_utc": int(row["updated_at_utc"]),
        }

    def _list_chart_setting_templates_sync(self) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT id, name, settings_json, created_at_utc, updated_at_utc
                FROM chart_setting_templates
                ORDER BY LOWER(name) ASC, created_at_utc ASC
                """
            ).fetchall()
        return [self._row_to_chart_setting_template(r) for r in rows]

    async def list_chart_setting_templates(self) -> list[dict[str, Any]]:
        """List saved Chart Settings templates ordered by name."""
        return await self._run_arbiter(
            self._list_chart_setting_templates_sync,
            op_default_class=PriorityClass.P1,
        )

    def _upsert_chart_setting_template_sync(
        self, name: str, settings: Mapping[str, Any]
    ) -> dict[str, Any]:
        clean_name = _validate_non_empty_str(name, "name")
        if len(clean_name) > 64:
            raise ValueError("Template name must be at most 64 characters")
        clean_settings = dict(settings)
        settings_json = json.dumps(clean_settings, allow_nan=False, separators=(",", ":"))
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                existing = conn.execute(
                    """
                    SELECT id, created_at_utc
                    FROM chart_setting_templates
                    WHERE LOWER(name) = LOWER(?)
                    """,
                    (clean_name,),
                ).fetchone()
                if existing is not None:
                    template_id = str(existing["id"])
                    created_at_utc = int(existing["created_at_utc"])
                    conn.execute(
                        """
                        UPDATE chart_setting_templates
                        SET name = ?, settings_json = ?, updated_at_utc = ?
                        WHERE id = ?
                        """,
                        (clean_name, settings_json, now_ts, template_id),
                    )
                else:
                    count_row = conn.execute(
                        "SELECT COUNT(*) AS cnt FROM chart_setting_templates"
                    ).fetchone()
                    current_count = int(count_row["cnt"]) if count_row else 0
                    if current_count >= MAX_CHART_SETTING_TEMPLATES:
                        raise ScopeLimitError(MAX_CHART_SETTING_TEMPLATES, current_count + 1)
                    template_id = f"chart-tpl-{uuid.uuid4().hex[:16]}"
                    created_at_utc = now_ts
                    conn.execute(
                        """
                        INSERT INTO chart_setting_templates (
                            id, name, settings_json, created_at_utc, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (template_id, clean_name, settings_json, created_at_utc, now_ts),
                    )
                conn.commit()
                return {
                    "id": template_id,
                    "name": clean_name,
                    "settings": clean_settings,
                    "created_at_utc": created_at_utc,
                    "updated_at_utc": now_ts,
                }
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def upsert_chart_setting_template(
        self, name: str, settings: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Create or update a named Chart Settings template (case-insensitive name match)."""
        return await self._run_arbiter(
            self._upsert_chart_setting_template_sync,
            name,
            settings,
            op_default_class=PriorityClass.P1,
        )

    def _delete_chart_setting_template_sync(self, template_id: str) -> bool:
        clean_id = _validate_non_empty_str(template_id, "template_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            cur = conn.execute(
                "DELETE FROM chart_setting_templates WHERE id = ?",
                (clean_id,),
            )
            conn.commit()
            return cur.rowcount > 0

    async def delete_chart_setting_template(self, template_id: str) -> bool:
        """Delete a saved Chart Settings template by ID."""
        return await self._run_arbiter(
            self._delete_chart_setting_template_sync,
            template_id,
            op_default_class=PriorityClass.P1,
        )

    def _list_agent_indicators_sync(self, workspace_id: str) -> list[dict[str, Any]]:
        clean_ws = _validate_non_empty_str(workspace_id, "workspace_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                """
                SELECT workspace_id, pane_id, indicator_id, name, tier, spec_digest,
                       confirmation_timing, repaint_allowed, rule_spec_json, code,
                       params_json, cached_outputs_json, scope_json,
                       resolved_contract_id, applied_at_utc
                FROM agent_indicators
                WHERE workspace_id = ?
                ORDER BY applied_at_utc ASC, indicator_id ASC
                """,
                (clean_ws,),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            rule_raw = row["rule_spec_json"]
            out.append(
                {
                    "workspace_id": str(row["workspace_id"]),
                    "pane_id": str(row["pane_id"]),
                    "indicator_id": str(row["indicator_id"]),
                    "name": str(row["name"]),
                    "tier": str(row["tier"]),
                    "spec_digest": str(row["spec_digest"]),
                    "confirmation_timing": str(row["confirmation_timing"]),
                    "repaint_allowed": bool(int(row["repaint_allowed"])),
                    "rule_spec": json.loads(str(rule_raw)) if rule_raw is not None else None,
                    "code": str(row["code"]) if row["code"] is not None else None,
                    "params": json.loads(str(row["params_json"])),
                    "cached_outputs": json.loads(str(row["cached_outputs_json"])),
                    "scope": json.loads(str(row["scope_json"])),
                    "resolved_contract_id": (
                        str(row["resolved_contract_id"])
                        if row["resolved_contract_id"] is not None
                        else None
                    ),
                    "applied_at_utc": int(row["applied_at_utc"]),
                }
            )
        return out

    async def list_agent_indicators(self, workspace_id: str) -> list[dict[str, Any]]:
        """List persisted active Agent indicators for a workspace."""
        return await run_in_arbiter(
            self._list_agent_indicators_sync,
            workspace_id,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    def _upsert_agent_indicator_sync(
        self, workspace_id: str, pane_id: str, record: Mapping[str, Any]
    ) -> None:
        clean_ws = _validate_non_empty_str(workspace_id, "workspace_id")
        clean_pane = _validate_non_empty_str(pane_id, "pane_id")
        clean_id = _validate_non_empty_str(str(record["indicator_id"]), "indicator_id")
        rule_spec = record.get("rule_spec")
        rule_spec_json = (
            json.dumps(rule_spec, allow_nan=False, separators=(",", ":"))
            if rule_spec is not None
            else None
        )
        params_json = json.dumps(
            dict(record.get("params") or {}), allow_nan=False, separators=(",", ":")
        )
        cached_outputs_json = json.dumps(
            dict(record.get("cached_outputs") or {"lines": [], "markers": [], "boxes": []}),
            allow_nan=False,
            separators=(",", ":"),
        )
        scope_json = json.dumps(
            list(record.get("scope") or []), allow_nan=False, separators=(",", ":")
        )
        resolved_cid = record.get("resolved_contract_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                conn.execute(
                    """
                    INSERT INTO agent_indicators (
                        workspace_id, pane_id, indicator_id, name, tier, spec_digest,
                        confirmation_timing, repaint_allowed, rule_spec_json, code,
                        params_json, cached_outputs_json, scope_json,
                        resolved_contract_id, applied_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(workspace_id, pane_id, indicator_id) DO UPDATE SET
                        name = excluded.name,
                        tier = excluded.tier,
                        spec_digest = excluded.spec_digest,
                        confirmation_timing = excluded.confirmation_timing,
                        repaint_allowed = excluded.repaint_allowed,
                        rule_spec_json = excluded.rule_spec_json,
                        code = excluded.code,
                        params_json = excluded.params_json,
                        cached_outputs_json = excluded.cached_outputs_json,
                        scope_json = excluded.scope_json,
                        resolved_contract_id = excluded.resolved_contract_id,
                        applied_at_utc = excluded.applied_at_utc
                    """,
                    (
                        clean_ws,
                        clean_pane,
                        clean_id,
                        str(record["name"]),
                        str(record["tier"]),
                        str(record["spec_digest"]),
                        str(record["confirmation_timing"]),
                        int(bool(record.get("repaint_allowed", False))),
                        rule_spec_json,
                        str(record["code"]) if record.get("code") is not None else None,
                        params_json,
                        cached_outputs_json,
                        scope_json,
                        str(resolved_cid) if resolved_cid is not None else None,
                        int(record["applied_at_utc"]),
                    ),
                )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def upsert_agent_indicator(
        self, workspace_id: str, pane_id: str, record: Mapping[str, Any]
    ) -> None:
        """Persist or update an active Agent indicator for a workspace pane."""
        await run_in_arbiter(
            self._upsert_agent_indicator_sync,
            workspace_id,
            pane_id,
            record,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    def _delete_agent_indicator_sync(
        self, workspace_id: str, pane_id: str, indicator_id: str
    ) -> bool:
        clean_ws = _validate_non_empty_str(workspace_id, "workspace_id")
        clean_pane = _validate_non_empty_str(pane_id, "pane_id")
        clean_id = _validate_non_empty_str(indicator_id, "indicator_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            cur = conn.execute(
                """
                DELETE FROM agent_indicators
                WHERE workspace_id = ? AND pane_id = ? AND indicator_id = ?
                """,
                (clean_ws, clean_pane, clean_id),
            )
            conn.commit()
            return cur.rowcount > 0

    async def delete_agent_indicator(
        self, workspace_id: str, pane_id: str, indicator_id: str
    ) -> bool:
        """Remove a persisted Agent indicator for a workspace pane."""
        return await run_in_arbiter(
            self._delete_agent_indicator_sync,
            workspace_id,
            pane_id,
            indicator_id,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )

    _BT7H_EVENT_SELECT = """
        SELECT e.*, ao.status AS outbox_status
        FROM bt7h_signal_events e
        LEFT JOIN alert_outbox ao ON ao.id = e.outbox_id
    """

    _BT7H_LIVE_INSERT_SQL = """
        INSERT INTO bt7h_signal_events (
            event_id, provider, live_mode, symbol, contract_id, calculation_version,
            zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
            zone_bot, zone_mid, zone_top, zone_width_ticks,
            bar_135m_time_utc, bar_135m_close_utc,
            session_bucket_version, ny_session_bucket, case_type,
            is_first_in_zone, observed_live, observed_historical,
            outbox_id, quality_flags_json,
            bar_open, bar_high, bar_low, bar_close, bar_volume,
            sweep_depth_ticks, wick_ratio, body_ratio,
            tm_15m_value, tm_15m_dir, tm_15m_dist_ticks, tm_15m_bars_since_flip,
            cci_15m, atr_15m, vol_15m, vol_sma20_15m, vol_ratio_15m,
            bar_15m_dir, source_15m_bar_close_utc,
            tm_45m_value, tm_45m_dir, tm_45m_dist_ticks, tm_45m_bars_since_flip,
            cci_45m, atr_45m, vol_45m, vol_sma20_45m, vol_ratio_45m,
            bar_45m_dir, source_45m_bar_close_utc,
            tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
            cci_135m, atr_135m, vol_135m, vol_sma20_135m, vol_ratio_135m,
            bar_135m_dir, source_135m_bar_close_utc,
            tm_405m_value, tm_405m_dir, tm_405m_dist_ticks, tm_405m_bars_since_flip,
            cci_405m, atr_405m, vol_405m, vol_sma20_405m, vol_ratio_405m,
            bar_405m_dir, source_405m_bar_close_utc,
            mfe_1bar_ticks, mae_1bar_ticks, horizon_1bar_complete,
            mfe_3bar_ticks, mae_3bar_ticks, horizon_3bar_complete,
            mfe_6bar_ticks, mae_6bar_ticks, horizon_6bar_complete,
            created_at_utc, updated_at_utc
        ) VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?
        )
        ON CONFLICT (
            provider, live_mode, contract_id, calculation_version,
            zone_id, bar_135m_time_utc
        ) DO UPDATE SET
            case_type = excluded.case_type,
            zone_bot = excluded.zone_bot,
            zone_mid = excluded.zone_mid,
            zone_top = excluded.zone_top,
            zone_width_ticks = excluded.zone_width_ticks,
            observed_live = 1,
            observed_historical = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN 0
                ELSE bt7h_signal_events.observed_historical
            END,
            outbox_id = CASE
                WHEN bt7h_signal_events.case_type != excluded.case_type
                    THEN excluded.outbox_id
                ELSE COALESCE(excluded.outbox_id, bt7h_signal_events.outbox_id)
            END,
            is_first_in_zone = CASE
                WHEN bt7h_signal_events.case_type != excluded.case_type
                    THEN excluded.is_first_in_zone
                WHEN excluded.outbox_id IS NOT NULL
                    THEN excluded.is_first_in_zone
                WHEN bt7h_signal_events.outbox_id IS NOT NULL
                    THEN bt7h_signal_events.is_first_in_zone
                ELSE excluded.is_first_in_zone
            END,
            bar_open = excluded.bar_open,
            bar_high = excluded.bar_high,
            bar_low = excluded.bar_low,
            bar_close = excluded.bar_close,
            bar_volume = excluded.bar_volume,
            sweep_depth_ticks = excluded.sweep_depth_ticks,
            wick_ratio = excluded.wick_ratio,
            body_ratio = excluded.body_ratio,
            tm_15m_value = COALESCE(excluded.tm_15m_value, bt7h_signal_events.tm_15m_value),
            tm_15m_dir = COALESCE(excluded.tm_15m_dir, bt7h_signal_events.tm_15m_dir),
            tm_15m_dist_ticks = COALESCE(
                excluded.tm_15m_dist_ticks, bt7h_signal_events.tm_15m_dist_ticks
            ),
            tm_15m_bars_since_flip = COALESCE(
                excluded.tm_15m_bars_since_flip, bt7h_signal_events.tm_15m_bars_since_flip
            ),
            cci_15m = COALESCE(excluded.cci_15m, bt7h_signal_events.cci_15m),
            atr_15m = COALESCE(excluded.atr_15m, bt7h_signal_events.atr_15m),
            vol_15m = COALESCE(excluded.vol_15m, bt7h_signal_events.vol_15m),
            vol_sma20_15m = COALESCE(excluded.vol_sma20_15m, bt7h_signal_events.vol_sma20_15m),
            vol_ratio_15m = COALESCE(excluded.vol_ratio_15m, bt7h_signal_events.vol_ratio_15m),
            bar_15m_dir = COALESCE(excluded.bar_15m_dir, bt7h_signal_events.bar_15m_dir),
            source_15m_bar_close_utc = COALESCE(
                excluded.source_15m_bar_close_utc, bt7h_signal_events.source_15m_bar_close_utc
            ),
            tm_45m_value = COALESCE(excluded.tm_45m_value, bt7h_signal_events.tm_45m_value),
            tm_45m_dir = COALESCE(excluded.tm_45m_dir, bt7h_signal_events.tm_45m_dir),
            tm_45m_dist_ticks = COALESCE(
                excluded.tm_45m_dist_ticks, bt7h_signal_events.tm_45m_dist_ticks
            ),
            tm_45m_bars_since_flip = COALESCE(
                excluded.tm_45m_bars_since_flip, bt7h_signal_events.tm_45m_bars_since_flip
            ),
            cci_45m = COALESCE(excluded.cci_45m, bt7h_signal_events.cci_45m),
            atr_45m = COALESCE(excluded.atr_45m, bt7h_signal_events.atr_45m),
            vol_45m = COALESCE(excluded.vol_45m, bt7h_signal_events.vol_45m),
            vol_sma20_45m = COALESCE(excluded.vol_sma20_45m, bt7h_signal_events.vol_sma20_45m),
            vol_ratio_45m = COALESCE(excluded.vol_ratio_45m, bt7h_signal_events.vol_ratio_45m),
            bar_45m_dir = COALESCE(excluded.bar_45m_dir, bt7h_signal_events.bar_45m_dir),
            source_45m_bar_close_utc = COALESCE(
                excluded.source_45m_bar_close_utc, bt7h_signal_events.source_45m_bar_close_utc
            ),
            tm_135m_value = COALESCE(excluded.tm_135m_value, bt7h_signal_events.tm_135m_value),
            tm_135m_dir = COALESCE(excluded.tm_135m_dir, bt7h_signal_events.tm_135m_dir),
            tm_135m_dist_ticks = COALESCE(
                excluded.tm_135m_dist_ticks, bt7h_signal_events.tm_135m_dist_ticks
            ),
            tm_135m_bars_since_flip = COALESCE(
                excluded.tm_135m_bars_since_flip, bt7h_signal_events.tm_135m_bars_since_flip
            ),
            cci_135m = COALESCE(excluded.cci_135m, bt7h_signal_events.cci_135m),
            atr_135m = COALESCE(excluded.atr_135m, bt7h_signal_events.atr_135m),
            vol_135m = COALESCE(excluded.vol_135m, bt7h_signal_events.vol_135m),
            vol_sma20_135m = COALESCE(excluded.vol_sma20_135m, bt7h_signal_events.vol_sma20_135m),
            vol_ratio_135m = COALESCE(excluded.vol_ratio_135m, bt7h_signal_events.vol_ratio_135m),
            bar_135m_dir = COALESCE(excluded.bar_135m_dir, bt7h_signal_events.bar_135m_dir),
            source_135m_bar_close_utc = COALESCE(
                excluded.source_135m_bar_close_utc, bt7h_signal_events.source_135m_bar_close_utc
            ),
            tm_405m_value = COALESCE(excluded.tm_405m_value, bt7h_signal_events.tm_405m_value),
            tm_405m_dir = COALESCE(excluded.tm_405m_dir, bt7h_signal_events.tm_405m_dir),
            tm_405m_dist_ticks = COALESCE(
                excluded.tm_405m_dist_ticks, bt7h_signal_events.tm_405m_dist_ticks
            ),
            tm_405m_bars_since_flip = COALESCE(
                excluded.tm_405m_bars_since_flip, bt7h_signal_events.tm_405m_bars_since_flip
            ),
            cci_405m = COALESCE(excluded.cci_405m, bt7h_signal_events.cci_405m),
            atr_405m = COALESCE(excluded.atr_405m, bt7h_signal_events.atr_405m),
            vol_405m = COALESCE(excluded.vol_405m, bt7h_signal_events.vol_405m),
            vol_sma20_405m = COALESCE(excluded.vol_sma20_405m, bt7h_signal_events.vol_sma20_405m),
            vol_ratio_405m = COALESCE(excluded.vol_ratio_405m, bt7h_signal_events.vol_ratio_405m),
            bar_405m_dir = COALESCE(excluded.bar_405m_dir, bt7h_signal_events.bar_405m_dir),
            source_405m_bar_close_utc = COALESCE(
                excluded.source_405m_bar_close_utc, bt7h_signal_events.source_405m_bar_close_utc
            ),
            mfe_1bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mfe_1bar_ticks
            END,
            mae_1bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mae_1bar_ticks
            END,
            horizon_1bar_complete = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.horizon_1bar_complete
            END,
            mfe_3bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mfe_3bar_ticks
            END,
            mae_3bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mae_3bar_ticks
            END,
            horizon_3bar_complete = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.horizon_3bar_complete
            END,
            mfe_6bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mfe_6bar_ticks
            END,
            mae_6bar_ticks = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.mae_6bar_ticks
            END,
            horizon_6bar_complete = CASE
                WHEN (
                    bt7h_signal_events.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                ) != (
                    excluded.case_type IN (
                        'CASE_5_POST_BREAK', 'CASE_6B_CLOSE_BREAK_OUTSIDE', 'CASE_6_CLOSE_BREAK'
                    )
                )
                    OR bt7h_signal_events.bar_close != excluded.bar_close
                    THEN NULL
                ELSE bt7h_signal_events.horizon_6bar_complete
            END,
            quality_flags_json = excluded.quality_flags_json,
            updated_at_utc = excluded.updated_at_utc
    """
    _BT7H_HISTORICAL_INSERT_SQL = """
        INSERT INTO bt7h_signal_events (
            event_id, provider, live_mode, symbol, contract_id, calculation_version,
            zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
            zone_bot, zone_mid, zone_top, zone_width_ticks,
            bar_135m_time_utc, bar_135m_close_utc,
            session_bucket_version, ny_session_bucket, case_type,
            is_first_in_zone, observed_live, observed_historical,
            outbox_id, quality_flags_json,
            bar_open, bar_high, bar_low, bar_close, bar_volume,
            sweep_depth_ticks, wick_ratio, body_ratio,
            tm_15m_value, tm_15m_dir, tm_15m_dist_ticks, tm_15m_bars_since_flip,
            cci_15m, atr_15m, vol_15m, vol_sma20_15m, vol_ratio_15m,
            bar_15m_dir, source_15m_bar_close_utc,
            tm_45m_value, tm_45m_dir, tm_45m_dist_ticks, tm_45m_bars_since_flip,
            cci_45m, atr_45m, vol_45m, vol_sma20_45m, vol_ratio_45m,
            bar_45m_dir, source_45m_bar_close_utc,
            tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
            cci_135m, atr_135m, vol_135m, vol_sma20_135m, vol_ratio_135m,
            bar_135m_dir, source_135m_bar_close_utc,
            tm_405m_value, tm_405m_dir, tm_405m_dist_ticks, tm_405m_bars_since_flip,
            cci_405m, atr_405m, vol_405m, vol_sma20_405m, vol_ratio_405m,
            bar_405m_dir, source_405m_bar_close_utc,
            mfe_1bar_ticks, mae_1bar_ticks, horizon_1bar_complete,
            mfe_3bar_ticks, mae_3bar_ticks, horizon_3bar_complete,
            mfe_6bar_ticks, mae_6bar_ticks, horizon_6bar_complete,
            created_at_utc, updated_at_utc
        ) VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?
        )
    """
    _BT7H_FILTER_COUNT_SQL = """
        SELECT COUNT(*) AS cnt
        FROM bt7h_signal_events e
        WHERE (? IS NULL OR e.symbol = ?)
          AND (? IS NULL OR e.contract_id = ?)
          AND (? IS NULL OR e.live_mode = ?)
          AND (? IS NULL OR e.case_type = ?)
          AND (? IS NULL OR e.zone_kind = ?)
          AND (? IS NULL OR e.zone_id = ?)
          AND (? IS NULL OR e.bar_135m_time_utc >= ?)
          AND (? IS NULL OR e.bar_135m_time_utc <= ?)
          AND (? IS NULL OR e.observed_live = ?)
          AND (? IS NULL OR e.observed_historical = ?)
          AND e.bar_135m_time_utc >= e.zone_activated_at_close_utc
    """
    _BT7H_FILTER_QUERY_ASC_SQL = """
        SELECT e.*, ao.status AS outbox_status
        FROM bt7h_signal_events e
        LEFT JOIN alert_outbox ao ON ao.id = e.outbox_id
        WHERE (? IS NULL OR e.symbol = ?)
          AND (? IS NULL OR e.contract_id = ?)
          AND (? IS NULL OR e.live_mode = ?)
          AND (? IS NULL OR e.case_type = ?)
          AND (? IS NULL OR e.zone_kind = ?)
          AND (? IS NULL OR e.zone_id = ?)
          AND (? IS NULL OR e.bar_135m_time_utc >= ?)
          AND (? IS NULL OR e.bar_135m_time_utc <= ?)
          AND (? IS NULL OR e.observed_live = ?)
          AND (? IS NULL OR e.observed_historical = ?)
          AND e.bar_135m_time_utc >= e.zone_activated_at_close_utc
        ORDER BY e.bar_135m_time_utc ASC, e.id ASC
        LIMIT ? OFFSET ?
    """
    _BT7H_FILTER_QUERY_DESC_SQL = """
        SELECT e.*, ao.status AS outbox_status
        FROM bt7h_signal_events e
        LEFT JOIN alert_outbox ao ON ao.id = e.outbox_id
        WHERE (? IS NULL OR e.symbol = ?)
          AND (? IS NULL OR e.contract_id = ?)
          AND (? IS NULL OR e.live_mode = ?)
          AND (? IS NULL OR e.case_type = ?)
          AND (? IS NULL OR e.zone_kind = ?)
          AND (? IS NULL OR e.zone_id = ?)
          AND (? IS NULL OR e.bar_135m_time_utc >= ?)
          AND (? IS NULL OR e.bar_135m_time_utc <= ?)
          AND (? IS NULL OR e.observed_live = ?)
          AND (? IS NULL OR e.observed_historical = ?)
          AND e.bar_135m_time_utc >= e.zone_activated_at_close_utc
        ORDER BY e.bar_135m_time_utc DESC, e.id DESC
        LIMIT ? OFFSET ?
    """

    @staticmethod
    def _validate_finite_float(value: float, field_name: str) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{field_name} must be numeric, got {type(value).__name__}")
        fval = float(value)
        if not math.isfinite(fval):
            raise ValueError(f"{field_name} must be finite, got {value!r}")
        return fval

    @classmethod
    def _validate_optional_float(cls, value: float | None, field_name: str) -> float | None:
        if value is None:
            return None
        return cls._validate_finite_float(value, field_name)

    @classmethod
    def _validate_optional_non_negative_float(
        cls, value: float | None, field_name: str
    ) -> float | None:
        fval = cls._validate_optional_float(value, field_name)
        if fval is not None and fval < 0.0:
            raise ValueError(f"{field_name} must be >= 0, got {fval!r}")
        return fval

    @staticmethod
    def _validate_optional_bool_int(value: bool | None, field_name: str) -> int | None:
        if value is None:
            return None
        if not isinstance(value, bool):
            raise ValueError(f"{field_name} must be a bool or None, got {type(value).__name__}")
        return int(value)

    @staticmethod
    def _parse_quality_flags_dict(raw_json: str | None) -> dict[str, Any]:
        if not raw_json or not isinstance(raw_json, str):
            return {}
        try:
            parsed = json.loads(raw_json)
        except json.JSONDecodeError:
            return {}
        return dict(parsed) if isinstance(parsed, dict) else {}

    @classmethod
    def _merge_bt7h_quality_flags_json(
        cls,
        existing_json: str | None,
        historical_json: str,
        *,
        horizon_complete: tuple[bool | None, bool | None, bool | None],
        replace_group_flags: bool = False,
    ) -> str:
        """Merge historical quality flags into existing flags without dropping prior context."""
        merged = cls._parse_quality_flags_dict(existing_json)
        historical = cls._parse_quality_flags_dict(historical_json)

        if replace_group_flags:
            merged.pop("break_invalidation_timing", None)
            merged.pop("signal_direction", None)

        for rec_key in _BT7H_RECOVERABLE_MTF_FLAGS:
            if rec_key not in historical:
                merged.pop(rec_key, None)

        for key, val in historical.items():
            if (
                key in {"break_invalidation_timing", "signal_direction"}
                or key in _BT7H_RECOVERABLE_MTF_FLAGS
            ):
                merged[key] = val
            elif key not in merged:
                merged[key] = val
            elif key.startswith("horizon_"):
                merged[key] = val
            elif isinstance(merged[key], bool) and isinstance(val, bool):
                merged[key] = merged[key] or val
            elif merged[key] is None:
                merged[key] = val

        for horizon, is_complete in zip((1, 3, 6), horizon_complete, strict=True):
            if is_complete is True:
                merged.pop(f"horizon_{horizon}bar_incomplete", None)
                merged.pop(f"horizon_{horizon}bar_incomplete_reason", None)

        return json.dumps(merged, sort_keys=True, separators=(",", ":"), allow_nan=False)

    @classmethod
    def _extract_bt7h_event_payload(
        cls,
        *,
        event_id: str,
        provider: str,
        live_mode: bool,
        symbol: str,
        contract_id: str,
        zone: BT7HZone,
        case_type: BT7HCaseType,
        curr_135m: OHLCVBar,
        bar_135m_close_utc: int,
        snapshot: BT7HMtfSnapshot,
        calculation_version: str | None = None,
    ) -> dict[str, Any]:
        """Validate and extract common BT_7H signal event fields for live/historical writes."""
        if not isinstance(live_mode, bool):
            raise ValueError(f"live_mode must be a bool, got {type(live_mode).__name__}")
        clean_event_id = _validate_non_empty_str(event_id, "event_id")
        clean_provider = _validate_non_empty_str(provider, "provider").lower()
        clean_symbol = _validate_non_empty_str(symbol, "symbol").upper()
        clean_contract = _validate_non_empty_str(contract_id, "contract_id").upper()
        eff_version = (
            calculation_version if calculation_version is not None else zone.calculation_version
        )
        clean_version = _validate_non_empty_str(eff_version, "calculation_version")
        clean_zone_id = _validate_non_empty_str(zone.zone_id, "zone_id")
        if zone.kind not in _VALID_BT7H_ZONE_KINDS:
            raise ValueError(f"Invalid zone.kind: {zone.kind!r}")
        if case_type not in _VALID_BT7H_CASE_TYPES:
            raise ValueError(f"Invalid case_type: {case_type!r}")
        if clean_version == "bt7h_v3" and case_type == "CASE_6_CLOSE_BREAK":
            raise ValueError(
                "CASE_6_CLOSE_BREAK is legacy bt7h_v2 only and invalid for bt7h_v3"
            )
        if snapshot.ny_session_bucket not in _VALID_BT7H_SESSION_BUCKETS:
            raise ValueError(f"Invalid ny_session_bucket: {snapshot.ny_session_bucket!r}")
        clean_bucket_ver = _validate_non_empty_str(
            snapshot.session_bucket_version, "session_bucket_version"
        )
        clean_flags_json = json.dumps(
            cls._parse_quality_flags_dict(snapshot.quality_flags_json),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )

        safe_bar_time = _validate_sqlite_int64(curr_135m.time, "bar_135m_time_utc")
        safe_bar_close = _validate_sqlite_int64(bar_135m_close_utc, "bar_135m_close_utc")
        safe_zone_start = _validate_sqlite_int64(zone.bar2_time_utc, "zone_start_time_utc")
        safe_zone_act = _validate_sqlite_int64(
            zone.activated_at_close_utc, "zone_activated_at_close_utc"
        )

        zone_bot = cls._validate_finite_float(zone.bot, "zone.bot")
        zone_mid = cls._validate_finite_float(zone.mid, "zone.mid")
        zone_top = cls._validate_finite_float(zone.top, "zone.top")
        zone_width_ticks = cls._validate_finite_float(
            snapshot.zone_width_ticks, "zone_width_ticks"
        )
        bar_open = cls._validate_finite_float(curr_135m.open, "curr_135m.open")
        bar_high = cls._validate_finite_float(curr_135m.high, "curr_135m.high")
        bar_low = cls._validate_finite_float(curr_135m.low, "curr_135m.low")
        bar_close = cls._validate_finite_float(curr_135m.close, "curr_135m.close")
        bar_volume = cls._validate_finite_float(curr_135m.volume, "curr_135m.volume")
        sweep_depth_ticks = cls._validate_finite_float(
            snapshot.sweep_depth_ticks, "sweep_depth_ticks"
        )
        wick_ratio = cls._validate_finite_float(snapshot.wick_ratio, "wick_ratio")
        body_ratio = cls._validate_finite_float(snapshot.body_ratio, "body_ratio")

        tf_values: list[Any] = []
        for tf in BT7H_MTF_TIMEFRAMES:
            tf_snap = snapshot.by_timeframe[tf]
            tf_values.extend(
                [
                    cls._validate_optional_float(tf_snap.tm_value, f"tm_{tf}_value"),
                    tf_snap.tm_dir,
                    cls._validate_optional_float(tf_snap.tm_dist_ticks, f"tm_{tf}_dist_ticks"),
                    (
                        _validate_sqlite_int64(
                            tf_snap.tm_bars_since_flip, f"tm_{tf}_bars_since_flip"
                        )
                        if tf_snap.tm_bars_since_flip is not None
                        else None
                    ),
                    cls._validate_optional_float(tf_snap.cci_20, f"cci_{tf}"),
                    cls._validate_optional_float(tf_snap.atr_5, f"atr_{tf}"),
                    cls._validate_optional_float(tf_snap.volume, f"vol_{tf}"),
                    cls._validate_optional_float(tf_snap.vol_sma20, f"vol_sma20_{tf}"),
                    cls._validate_optional_float(tf_snap.vol_ratio, f"vol_ratio_{tf}"),
                    tf_snap.bar_dir,
                    (
                        _validate_sqlite_int64(
                            tf_snap.source_bar_close_utc, f"source_{tf}_bar_close_utc"
                        )
                        if tf_snap.source_bar_close_utc is not None
                        else None
                    ),
                ]
            )

        return {
            "event_id": clean_event_id,
            "provider": clean_provider,
            "live_mode": int(live_mode),
            "symbol": clean_symbol,
            "contract_id": clean_contract,
            "calculation_version": clean_version,
            "zone_id": clean_zone_id,
            "zone_kind": zone.kind,
            "zone_start_time_utc": safe_zone_start,
            "zone_activated_at_close_utc": safe_zone_act,
            "zone_bot": zone_bot,
            "zone_mid": zone_mid,
            "zone_top": zone_top,
            "zone_width_ticks": zone_width_ticks,
            "bar_135m_time_utc": safe_bar_time,
            "bar_135m_close_utc": safe_bar_close,
            "session_bucket_version": clean_bucket_ver,
            "ny_session_bucket": snapshot.ny_session_bucket,
            "case_type": case_type,
            "quality_flags_json": clean_flags_json,
            "bar_open": bar_open,
            "bar_high": bar_high,
            "bar_low": bar_low,
            "bar_close": bar_close,
            "bar_volume": bar_volume,
            "sweep_depth_ticks": sweep_depth_ticks,
            "wick_ratio": wick_ratio,
            "body_ratio": body_ratio,
            "tf_values": tf_values,
        }

    @staticmethod
    def _row_to_bt7h_zone_claim(row: sqlite3.Row) -> Bt7hZoneClaimRecord:
        outbox_raw = row["outbox_id"]
        claim_group_raw = str(row["claim_group"])
        if claim_group_raw not in _VALID_BT7H_CLAIM_GROUPS:
            raise ValueError(f"Invalid bt7h_zone_alert_claims.claim_group: {claim_group_raw!r}")
        claim_group = cast(BT7HClaimGroup, claim_group_raw)
        return Bt7hZoneClaimRecord(
            id=int(row["id"]),
            provider=str(row["provider"]),
            live_mode=bool(row["live_mode"]),
            contract_id=str(row["contract_id"]),
            calculation_version=str(row["calculation_version"]),
            zone_id=str(row["zone_id"]),
            zone_kind="HIGH" if row["zone_kind"] == "HIGH" else "LOW",
            first_event_id=str(row["first_event_id"]),
            first_bar_135m_time_utc=int(row["first_bar_135m_time_utc"]),
            outbox_id=int(outbox_raw) if outbox_raw is not None else None,
            claimed_at_utc=int(row["claimed_at_utc"]),
            claim_group=claim_group,
        )

    @staticmethod
    def _opt_float(row: sqlite3.Row, key: str) -> float | None:
        val = row[key]
        return float(val) if val is not None else None

    @staticmethod
    def _opt_int(row: sqlite3.Row, key: str) -> int | None:
        val = row[key]
        return int(val) if val is not None else None

    @staticmethod
    def _opt_str(row: sqlite3.Row, key: str) -> str | None:
        val = row[key]
        return str(val) if val is not None else None

    @staticmethod
    def _opt_bool(row: sqlite3.Row, key: str) -> bool | None:
        val = row[key]
        return bool(val) if val is not None else None

    @classmethod
    def _row_to_bt7h_signal_event(cls, row: sqlite3.Row) -> Bt7hSignalEventRecord:
        outbox_status_raw = row["outbox_status"]
        telegram_status: AlertStatus | None = (
            outbox_status_raw if outbox_status_raw in _VALID_ALERT_STATUSES else None
        )
        telegram_sent = telegram_status == "DELIVERED"
        outbox_raw = row["outbox_id"]
        return Bt7hSignalEventRecord(
            id=int(row["id"]),
            event_id=str(row["event_id"]),
            provider=str(row["provider"]),
            live_mode=bool(row["live_mode"]),
            symbol=str(row["symbol"]),
            contract_id=str(row["contract_id"]),
            calculation_version=str(row["calculation_version"]),
            zone_id=str(row["zone_id"]),
            zone_kind="HIGH" if row["zone_kind"] == "HIGH" else "LOW",
            zone_start_time_utc=int(row["zone_start_time_utc"]),
            zone_activated_at_close_utc=int(row["zone_activated_at_close_utc"]),
            zone_bot=float(row["zone_bot"]),
            zone_mid=float(row["zone_mid"]),
            zone_top=float(row["zone_top"]),
            zone_width_ticks=float(row["zone_width_ticks"]),
            bar_135m_time_utc=int(row["bar_135m_time_utc"]),
            bar_135m_close_utc=int(row["bar_135m_close_utc"]),
            session_bucket_version=str(row["session_bucket_version"]),
            ny_session_bucket=row["ny_session_bucket"],
            case_type=row["case_type"],
            is_first_in_zone=bool(row["is_first_in_zone"]),
            observed_live=bool(row["observed_live"]),
            observed_historical=bool(row["observed_historical"]),
            outbox_id=int(outbox_raw) if outbox_raw is not None else None,
            telegram_status=telegram_status,
            telegram_sent=telegram_sent,
            quality_flags_json=str(row["quality_flags_json"]),
            bar_open=float(row["bar_open"]),
            bar_high=float(row["bar_high"]),
            bar_low=float(row["bar_low"]),
            bar_close=float(row["bar_close"]),
            bar_volume=float(row["bar_volume"]),
            sweep_depth_ticks=float(row["sweep_depth_ticks"]),
            wick_ratio=float(row["wick_ratio"]),
            body_ratio=float(row["body_ratio"]),
            tm_15m_value=cls._opt_float(row, "tm_15m_value"),
            tm_15m_dir=cls._opt_str(row, "tm_15m_dir"),
            tm_15m_dist_ticks=cls._opt_float(row, "tm_15m_dist_ticks"),
            tm_15m_bars_since_flip=cls._opt_int(row, "tm_15m_bars_since_flip"),
            cci_15m=cls._opt_float(row, "cci_15m"),
            atr_15m=cls._opt_float(row, "atr_15m"),
            vol_15m=cls._opt_float(row, "vol_15m"),
            vol_sma20_15m=cls._opt_float(row, "vol_sma20_15m"),
            vol_ratio_15m=cls._opt_float(row, "vol_ratio_15m"),
            bar_15m_dir=cls._opt_str(row, "bar_15m_dir"),
            source_15m_bar_close_utc=cls._opt_int(row, "source_15m_bar_close_utc"),
            tm_45m_value=cls._opt_float(row, "tm_45m_value"),
            tm_45m_dir=cls._opt_str(row, "tm_45m_dir"),
            tm_45m_dist_ticks=cls._opt_float(row, "tm_45m_dist_ticks"),
            tm_45m_bars_since_flip=cls._opt_int(row, "tm_45m_bars_since_flip"),
            cci_45m=cls._opt_float(row, "cci_45m"),
            atr_45m=cls._opt_float(row, "atr_45m"),
            vol_45m=cls._opt_float(row, "vol_45m"),
            vol_sma20_45m=cls._opt_float(row, "vol_sma20_45m"),
            vol_ratio_45m=cls._opt_float(row, "vol_ratio_45m"),
            bar_45m_dir=cls._opt_str(row, "bar_45m_dir"),
            source_45m_bar_close_utc=cls._opt_int(row, "source_45m_bar_close_utc"),
            tm_135m_value=cls._opt_float(row, "tm_135m_value"),
            tm_135m_dir=cls._opt_str(row, "tm_135m_dir"),
            tm_135m_dist_ticks=cls._opt_float(row, "tm_135m_dist_ticks"),
            tm_135m_bars_since_flip=cls._opt_int(row, "tm_135m_bars_since_flip"),
            cci_135m=cls._opt_float(row, "cci_135m"),
            atr_135m=cls._opt_float(row, "atr_135m"),
            vol_135m=cls._opt_float(row, "vol_135m"),
            vol_sma20_135m=cls._opt_float(row, "vol_sma20_135m"),
            vol_ratio_135m=cls._opt_float(row, "vol_ratio_135m"),
            bar_135m_dir=cls._opt_str(row, "bar_135m_dir"),
            source_135m_bar_close_utc=cls._opt_int(row, "source_135m_bar_close_utc"),
            tm_405m_value=cls._opt_float(row, "tm_405m_value"),
            tm_405m_dir=cls._opt_str(row, "tm_405m_dir"),
            tm_405m_dist_ticks=cls._opt_float(row, "tm_405m_dist_ticks"),
            tm_405m_bars_since_flip=cls._opt_int(row, "tm_405m_bars_since_flip"),
            cci_405m=cls._opt_float(row, "cci_405m"),
            atr_405m=cls._opt_float(row, "atr_405m"),
            vol_405m=cls._opt_float(row, "vol_405m"),
            vol_sma20_405m=cls._opt_float(row, "vol_sma20_405m"),
            vol_ratio_405m=cls._opt_float(row, "vol_ratio_405m"),
            bar_405m_dir=cls._opt_str(row, "bar_405m_dir"),
            source_405m_bar_close_utc=cls._opt_int(row, "source_405m_bar_close_utc"),
            mfe_1bar_ticks=cls._opt_float(row, "mfe_1bar_ticks"),
            mae_1bar_ticks=cls._opt_float(row, "mae_1bar_ticks"),
            horizon_1bar_complete=cls._opt_bool(row, "horizon_1bar_complete"),
            mfe_3bar_ticks=cls._opt_float(row, "mfe_3bar_ticks"),
            mae_3bar_ticks=cls._opt_float(row, "mae_3bar_ticks"),
            horizon_3bar_complete=cls._opt_bool(row, "horizon_3bar_complete"),
            mfe_6bar_ticks=cls._opt_float(row, "mfe_6bar_ticks"),
            mae_6bar_ticks=cls._opt_float(row, "mae_6bar_ticks"),
            horizon_6bar_complete=cls._opt_bool(row, "horizon_6bar_complete"),
            created_at_utc=int(row["created_at_utc"]),
            updated_at_utc=int(row["updated_at_utc"]),
        )

    def _record_bt7h_live_event_and_claim_outbox_sync(
        self,
        *,
        event_id: str,
        provider: str,
        live_mode: bool,
        symbol: str,
        contract_id: str,
        zone: BT7HZone,
        case_type: BT7HCaseType,
        curr_135m: OHLCVBar,
        bar_135m_close_utc: int,
        snapshot: BT7HMtfSnapshot,
        strategy_id: str,
        strategy_version: str,
        direction: str,
        payload_text: str,
        created_at_utc: int,
        expires_at_utc: int,
        max_attempts: int = 4,
    ) -> Bt7hLiveEventClaimResult:
        prepared = self._extract_bt7h_event_payload(
            event_id=event_id,
            provider=provider,
            live_mode=live_mode,
            symbol=symbol,
            contract_id=contract_id,
            zone=zone,
            case_type=case_type,
            curr_135m=curr_135m,
            bar_135m_close_utc=bar_135m_close_utc,
            snapshot=snapshot,
        )
        clean_event_id = prepared["event_id"]
        clean_provider = prepared["provider"]
        clean_contract = prepared["contract_id"]
        clean_version = prepared["calculation_version"]
        clean_zone_id = prepared["zone_id"]
        safe_bar_time = prepared["bar_135m_time_utc"]

        clean_strategy = _validate_non_empty_str(strategy_id, "strategy_id")
        clean_strategy_ver = _validate_non_empty_str(strategy_version, "strategy_version")
        claim_group = bt7h_claim_group_for_case(
            case_type,
            calculation_version=clean_version,
        )
        outbox_strategy_version = (
            f"{clean_strategy_ver}:{clean_zone_id}"
            if claim_group in {"REVERSE", "UNIFIED"}
            else f"{clean_strategy_ver}:{clean_zone_id}:break"
        )
        clean_dir = _validate_non_empty_str(direction, "direction").upper()
        if not isinstance(payload_text, str) or not payload_text.strip():
            raise ValueError("payload_text must be a non-empty string")
        safe_created = _validate_sqlite_int64(created_at_utc, "created_at_utc")
        safe_expires = _validate_sqlite_int64(expires_at_utc, "expires_at_utc")
        if safe_expires <= safe_created:
            raise ValueError("expires_at_utc must be strictly greater than created_at_utc")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValueError("max_attempts must be an integer >= 1")

        with self._lock:
            conn = self._ensure_conn_locked()
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN")

                existing_row = conn.execute(
                    """
                    SELECT case_type, outbox_id
                    FROM bt7h_signal_events
                    WHERE provider = ?
                      AND live_mode = ?
                      AND contract_id = ?
                      AND calculation_version = ?
                      AND zone_id = ?
                      AND bar_135m_time_utc = ?
                    """,
                    (
                        clean_provider,
                        int(live_mode),
                        clean_contract,
                        clean_version,
                        clean_zone_id,
                        safe_bar_time,
                    ),
                ).fetchone()
                superseded_outbox_ids: set[int] = set()
                if claim_group != "UNIFIED":
                    if existing_row is not None:
                        existing_case = str(existing_row["case_type"])
                        if (
                            existing_case in _VALID_BT7H_CASE_TYPES
                            and bt7h_claim_group_for_case(
                                cast(BT7HCaseType, existing_case),
                                calculation_version=clean_version,
                            )
                            != claim_group
                            and existing_row["outbox_id"] is not None
                        ):
                            superseded_outbox_ids.add(int(existing_row["outbox_id"]))

                    opposite_group: BT7HClaimGroup = (
                        "BREAK" if claim_group == "REVERSE" else "REVERSE"
                    )
                    opposite_claim_rows = conn.execute(
                        """
                        SELECT outbox_id
                        FROM bt7h_zone_alert_claims
                        WHERE provider = ?
                          AND live_mode = ?
                          AND contract_id = ?
                          AND calculation_version = ?
                          AND zone_id = ?
                          AND claim_group = ?
                          AND first_event_id = ?
                          AND outbox_id IS NOT NULL
                        """,
                        (
                            clean_provider,
                            int(live_mode),
                            clean_contract,
                            clean_version,
                            clean_zone_id,
                            opposite_group,
                            clean_event_id,
                        ),
                    ).fetchall()
                    for opp_row in opposite_claim_rows:
                        superseded_outbox_ids.add(int(opp_row["outbox_id"]))

                    for stale_outbox_id in sorted(superseded_outbox_ids):
                        if stale_outbox_id in self._in_flight_outbox_ids:
                            continue
                        conn.execute(
                            """
                            UPDATE alert_outbox
                            SET status = 'EXPIRED',
                                updated_at_utc = ?,
                                last_error = 'Superseded by cross-group BT_7H reclassification'
                            WHERE id = ? AND status = 'PENDING'
                            """,
                            (safe_created, stale_outbox_id),
                        )

                claim_cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO bt7h_zone_alert_claims (
                        provider, live_mode, contract_id, calculation_version, zone_id,
                        claim_group, zone_kind, first_event_id, first_bar_135m_time_utc,
                        outbox_id, claimed_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
                    """,
                    (
                        clean_provider,
                        int(live_mode),
                        clean_contract,
                        clean_version,
                        clean_zone_id,
                        claim_group,
                        zone.kind,
                        clean_event_id,
                        safe_bar_time,
                        safe_created,
                    ),
                )
                claimed_now = claim_cursor.rowcount == 1
                claim_row = conn.execute(
                    self._BT7H_CLAIMS_SELECT_BY_KEY_SQL,
                    (
                        clean_provider,
                        int(live_mode),
                        clean_contract,
                        clean_version,
                        clean_zone_id,
                        claim_group,
                    ),
                ).fetchone()
                if claim_row is None:
                    raise RuntimeError("Failed to read bt7h_zone_alert_claims after insert")

                if (
                    claim_group in {"REVERSE", "UNIFIED"}
                    and not claimed_now
                    and safe_bar_time >= zone.activated_at_close_utc
                    and int(claim_row["first_bar_135m_time_utc"]) < zone.activated_at_close_utc
                    and (
                        claim_row["outbox_id"] is None
                        or int(claim_row["outbox_id"]) not in self._in_flight_outbox_ids
                    )
                ):
                    legacy_first_event_id = str(claim_row["first_event_id"])
                    legacy_outbox_id = claim_row["outbox_id"]
                    reclaim_cursor = conn.execute(
                        """
                        UPDATE bt7h_zone_alert_claims
                        SET first_event_id = ?,
                            first_bar_135m_time_utc = ?,
                            outbox_id = NULL,
                            claimed_at_utc = ?
                        WHERE id = ? AND first_bar_135m_time_utc < ?
                        """,
                        (
                            clean_event_id,
                            safe_bar_time,
                            safe_created,
                            int(claim_row["id"]),
                            zone.activated_at_close_utc,
                        ),
                    )
                    if reclaim_cursor.rowcount == 1:
                        claimed_now = True
                        conn.execute(
                            """
                            UPDATE bt7h_signal_events
                            SET is_first_in_zone = 0,
                                updated_at_utc = ?
                            WHERE event_id = ?
                              AND bar_135m_time_utc < ?
                            """,
                            (
                                safe_created,
                                legacy_first_event_id,
                                zone.activated_at_close_utc,
                            ),
                        )
                        if legacy_outbox_id is not None:
                            conn.execute(
                                """
                                UPDATE alert_outbox
                                SET status = 'EXPIRED',
                                    updated_at_utc = ?,
                                    last_error = 'Superseded by post-zone BT_7H claim reclaim'
                                WHERE id = ? AND status = 'PENDING'
                                """,
                                (safe_created, int(legacy_outbox_id)),
                            )
                        claim_row = conn.execute(
                            self._BT7H_CLAIMS_SELECT_BY_ID_SQL,
                            (int(claim_row["id"]),),
                        ).fetchone()
                        if claim_row is None:
                            raise RuntimeError(
                                "Failed to re-read bt7h_zone_alert_claims after reclaim"
                            )

                is_first_in_zone = str(claim_row["first_event_id"]) == clean_event_id
                outbox_id: int | None = None
                outbox_result: EnqueueAlertResult | None = None

                if claimed_now:
                    outbox_cursor = conn.execute(
                        """
                        INSERT OR IGNORE INTO alert_outbox (
                            strategy_id, strategy_version, live_mode, contract_id, timeframe,
                            bar_time, direction, alert_kind, payload_text, status,
                            attempt_count, max_attempts, created_at_utc, expires_at_utc,
                            next_attempt_at_utc, delivered_at_utc, updated_at_utc, last_error
                        ) VALUES (
                            ?, ?, ?, ?, '135m', ?, ?, 'ENTRY', ?, 'PENDING',
                            0, ?, ?, ?, ?, NULL, ?, NULL
                        )
                        """,
                        (
                            clean_strategy,
                            outbox_strategy_version,
                            int(live_mode),
                            clean_contract,
                            safe_bar_time,
                            clean_dir,
                            payload_text,
                            max_attempts,
                            safe_created,
                            safe_expires,
                            safe_created,
                            safe_created,
                        ),
                    )
                    outbox_inserted = outbox_cursor.rowcount == 1
                    if outbox_inserted and outbox_cursor.lastrowid is not None:
                        outbox_row = conn.execute(
                            f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                            (outbox_cursor.lastrowid,),
                        ).fetchone()
                    else:
                        outbox_row = conn.execute(
                            f"""
                            {self._ALERT_OUTBOX_SELECT}
                            WHERE strategy_id = ? AND strategy_version = ? AND live_mode = ?
                              AND contract_id = ? AND timeframe = '135m'
                              AND bar_time = ? AND direction = ?
                            """,
                            (
                                clean_strategy,
                                outbox_strategy_version,
                                int(live_mode),
                                clean_contract,
                                safe_bar_time,
                                clean_dir,
                            ),
                        ).fetchone()
                    if outbox_row is None:
                        raise RuntimeError("Failed to read alert_outbox row after BT_7H claim")
                    outbox_id = int(outbox_row["id"])
                    conn.execute(
                        "UPDATE bt7h_zone_alert_claims SET outbox_id = ? WHERE id = ?",
                        (outbox_id, int(claim_row["id"])),
                    )
                    claim_row = conn.execute(
                        self._BT7H_CLAIMS_SELECT_BY_ID_SQL,
                        (int(claim_row["id"]),),
                    ).fetchone()
                    if claim_row is None:
                        raise RuntimeError("Failed to re-read bt7h_zone_alert_claims after linkage")
                    outbox_result = EnqueueAlertResult(
                        inserted=outbox_inserted,
                        record=self._row_to_alert_outbox_record(outbox_row),
                    )
                elif is_first_in_zone and claim_row["outbox_id"] is not None:
                    outbox_id = int(claim_row["outbox_id"])
                    existing_outbox = conn.execute(
                        f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                        (outbox_id,),
                    ).fetchone()
                    existing_case_changed = (
                        existing_row is not None and str(existing_row["case_type"]) != case_type
                    )
                    existing_dir_changed = (
                        existing_outbox is not None
                        and str(existing_outbox["direction"]).upper() != clean_dir
                    )
                    existing_payload_changed = (
                        existing_outbox is not None
                        and str(existing_outbox["payload_text"]) != payload_text
                    )
                    if (
                        existing_outbox is not None
                        and str(existing_outbox["status"]) == "PENDING"
                        and outbox_id not in self._in_flight_outbox_ids
                        and (
                            existing_case_changed
                            or existing_dir_changed
                            or existing_payload_changed
                        )
                    ):
                        orig_expires = int(existing_outbox["expires_at_utc"])
                        orig_attempts = int(existing_outbox["attempt_count"])
                        orig_max_attempts = int(existing_outbox["max_attempts"])
                        orig_next_attempt = int(existing_outbox["next_attempt_at_utc"])
                        if safe_created >= orig_expires:
                            conn.execute(
                                """
                                UPDATE alert_outbox
                                SET status = 'EXPIRED',
                                    updated_at_utc = ?,
                                    last_error = 'Expired before BT_7H live reclassification'
                                WHERE id = ? AND status = 'PENDING'
                                """,
                                (safe_created, outbox_id),
                            )
                            expired_row = conn.execute(
                                f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                                (outbox_id,),
                            ).fetchone()
                            if expired_row is not None:
                                outbox_result = EnqueueAlertResult(
                                    inserted=False,
                                    record=self._row_to_alert_outbox_record(expired_row),
                                )
                        else:
                            conn.execute(
                                """
                                UPDATE alert_outbox
                                SET status = 'EXPIRED',
                                    updated_at_utc = ?,
                                    last_error = 'Superseded by BT_7H live reclassification'
                                WHERE id = ? AND status = 'PENDING'
                                """,
                                (safe_created, outbox_id),
                            )
                            replacement_ver = f"{outbox_strategy_version}:reclass:{outbox_id}"
                            new_cursor = conn.execute(
                                """
                                INSERT OR IGNORE INTO alert_outbox (
                                    strategy_id, strategy_version, live_mode, contract_id,
                                    timeframe, bar_time, direction, alert_kind, payload_text,
                                    status, attempt_count, max_attempts, created_at_utc,
                                    expires_at_utc, next_attempt_at_utc, delivered_at_utc,
                                    updated_at_utc, last_error
                                ) VALUES (
                                    ?, ?, ?, ?, '135m', ?, ?, 'ENTRY', ?, 'PENDING',
                                    ?, ?, ?, ?, ?, NULL, ?, NULL
                                )
                                """,
                                (
                                    clean_strategy,
                                    replacement_ver,
                                    int(live_mode),
                                    clean_contract,
                                    safe_bar_time,
                                    clean_dir,
                                    payload_text,
                                    orig_attempts,
                                    orig_max_attempts,
                                    safe_created,
                                    orig_expires,
                                    orig_next_attempt,
                                    safe_created,
                                ),
                            )
                            new_inserted = new_cursor.rowcount == 1
                            if new_inserted and new_cursor.lastrowid is not None:
                                new_outbox_row = conn.execute(
                                    f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                                    (new_cursor.lastrowid,),
                                ).fetchone()
                            else:
                                new_outbox_row = conn.execute(
                                    f"""
                                    {self._ALERT_OUTBOX_SELECT}
                                    WHERE strategy_id = ? AND strategy_version = ? AND live_mode = ?
                                      AND contract_id = ? AND timeframe = '135m'
                                      AND bar_time = ? AND direction = ?
                                    """,
                                    (
                                        clean_strategy,
                                        replacement_ver,
                                        int(live_mode),
                                        clean_contract,
                                        safe_bar_time,
                                        clean_dir,
                                    ),
                                ).fetchone()
                            if new_outbox_row is None:
                                raise RuntimeError(
                                    "Failed to read alert_outbox row after BT_7H reclassification"
                                )
                            outbox_id = int(new_outbox_row["id"])
                            conn.execute(
                                "UPDATE bt7h_zone_alert_claims SET outbox_id = ? WHERE id = ?",
                                (outbox_id, int(claim_row["id"])),
                            )
                            claim_row = conn.execute(
                                self._BT7H_CLAIMS_SELECT_BY_ID_SQL,
                                (int(claim_row["id"]),),
                            ).fetchone()
                            if claim_row is None:
                                raise RuntimeError(
                                    "Failed to re-read bt7h_zone_alert_claims "
                                    "after reclassification"
                                )
                            outbox_result = EnqueueAlertResult(
                                inserted=new_inserted,
                                record=self._row_to_alert_outbox_record(new_outbox_row),
                            )
                    elif existing_outbox is not None:
                        if (
                            str(existing_outbox["status"]) == "PENDING"
                            and outbox_id in self._in_flight_outbox_ids
                            and (
                                existing_case_changed
                                or existing_dir_changed
                                or existing_payload_changed
                            )
                            and safe_created < int(existing_outbox["expires_at_utc"])
                        ):
                            in_flight_ver = (
                                f"{outbox_strategy_version}:reclass:{outbox_id}:"
                                f"{uuid.uuid4().hex[:8]}"
                            )
                            conn.execute(
                                """
                                UPDATE alert_outbox
                                SET direction = ?,
                                    payload_text = ?,
                                    strategy_version = ?,
                                    updated_at_utc = ?
                                WHERE id = ? AND status = 'PENDING'
                                """,
                                (clean_dir, payload_text, in_flight_ver, safe_created, outbox_id),
                            )
                            updated_outbox_row = conn.execute(
                                f"{self._ALERT_OUTBOX_SELECT} WHERE id = ?",
                                (outbox_id,),
                            ).fetchone()
                            if updated_outbox_row is not None:
                                existing_outbox = updated_outbox_row
                        outbox_result = EnqueueAlertResult(
                            inserted=False,
                            record=self._row_to_alert_outbox_record(existing_outbox),
                        )

                conn.execute(
                    self._BT7H_LIVE_INSERT_SQL,
                    self._build_bt7h_insert_tuple(
                        prepared,
                        is_first_in_zone=int(is_first_in_zone),
                        observed_live=1,
                        observed_historical=0,
                        outbox_id=outbox_id,
                        quality_flags_json=prepared["quality_flags_json"],
                        outcomes=(None, None, None, None, None, None, None, None, None),
                        created_at_utc=safe_created,
                        updated_at_utc=safe_created,
                    ),
                )
                event_row = conn.execute(
                    f"{self._BT7H_EVENT_SELECT} WHERE e.event_id = ?",
                    (clean_event_id,),
                ).fetchone()
                if event_row is None:
                    raise RuntimeError("Failed to read bt7h_signal_events after upsert")

                conn.commit()
                return Bt7hLiveEventClaimResult(
                    event=self._row_to_bt7h_signal_event(event_row),
                    claim=self._row_to_bt7h_zone_claim(claim_row),
                    claimed_first_in_zone=claimed_now,
                    outbox_result=outbox_result,
                )
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def record_bt7h_live_event_and_claim_outbox(
        self,
        *,
        event_id: str,
        provider: str,
        live_mode: bool,
        symbol: str,
        contract_id: str,
        zone: BT7HZone,
        case_type: BT7HCaseType,
        curr_135m: OHLCVBar,
        bar_135m_close_utc: int,
        snapshot: BT7HMtfSnapshot,
        strategy_id: str,
        strategy_version: str,
        direction: str,
        payload_text: str,
        created_at_utc: int,
        expires_at_utc: int,
        max_attempts: int = 4,
    ) -> Bt7hLiveEventClaimResult:
        """Atomically persist BT_7H event, claim 1st-per-zone reservation, and enqueue outbox."""
        return await self._run_arbiter(
            self._record_bt7h_live_event_and_claim_outbox_sync,
            event_id=event_id,
            provider=provider,
            live_mode=live_mode,
            symbol=symbol,
            contract_id=contract_id,
            zone=zone,
            case_type=case_type,
            curr_135m=curr_135m,
            bar_135m_close_utc=bar_135m_close_utc,
            snapshot=snapshot,
            strategy_id=strategy_id,
            strategy_version=strategy_version,
            direction=direction,
            payload_text=payload_text,
            created_at_utc=created_at_utc,
            expires_at_utc=expires_at_utc,
            max_attempts=max_attempts,
            op_default_class=PriorityClass.P0,
        )

    def _get_bt7h_signal_event_sync(self, event_id: str) -> Bt7hSignalEventRecord | None:
        clean_id = _validate_non_empty_str(event_id, "event_id")
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                f"{self._BT7H_EVENT_SELECT} WHERE e.event_id = ?",
                (clean_id,),
            ).fetchone()
            return self._row_to_bt7h_signal_event(row) if row is not None else None

    async def get_bt7h_signal_event(self, event_id: str) -> Bt7hSignalEventRecord | None:
        """Fetch a single BT_7H signal event by event_id with derived outbox delivery status."""
        return await self._run_arbiter(
            self._get_bt7h_signal_event_sync,
            event_id,
            op_default_class=PriorityClass.P1,
        )

    def _list_bt7h_signal_events_sync(
        self,
        *,
        symbol: str | None = None,
        contract_id: str | None = None,
        zone_id: str | None = None,
        limit: int = 200,
    ) -> list[Bt7hSignalEventRecord]:
        clean_sym = symbol.strip().upper() if symbol is not None and symbol.strip() else None
        clean_cid = (
            contract_id.strip().upper()
            if contract_id is not None and contract_id.strip()
            else None
        )
        clean_zone = zone_id.strip() if zone_id is not None and zone_id.strip() else None
        safe_limit = max(1, min(int(limit), 1000))
        with self._lock:
            conn = self._ensure_conn_locked()
            rows = conn.execute(
                f"""
                {self._BT7H_EVENT_SELECT}
                WHERE (? IS NULL OR e.symbol = ?)
                  AND (? IS NULL OR e.contract_id = ?)
                  AND (? IS NULL OR e.zone_id = ?)
                  AND e.bar_135m_time_utc >= e.zone_activated_at_close_utc
                ORDER BY e.bar_135m_time_utc ASC, e.id ASC
                LIMIT ?
                """,
                (clean_sym, clean_sym, clean_cid, clean_cid, clean_zone, clean_zone, safe_limit),
            ).fetchall()
            return [self._row_to_bt7h_signal_event(row) for row in rows]

    async def list_bt7h_signal_events(
        self,
        *,
        symbol: str | None = None,
        contract_id: str | None = None,
        zone_id: str | None = None,
        limit: int = 200,
    ) -> list[Bt7hSignalEventRecord]:
        """List persisted BT_7H signal events with derived alert_outbox delivery status."""
        return await self._run_arbiter(
            self._list_bt7h_signal_events_sync,
            symbol=symbol,
            contract_id=contract_id,
            zone_id=zone_id,
            limit=limit,
            op_default_class=PriorityClass.P1,
        )

    def _get_bt7h_zone_claim_sync(
        self,
        *,
        provider: str,
        live_mode: bool,
        contract_id: str,
        calculation_version: str,
        zone_id: str,
        claim_group: BT7HClaimGroup = "REVERSE",
    ) -> Bt7hZoneClaimRecord | None:
        clean_provider = _validate_non_empty_str(provider, "provider").lower()
        clean_contract = _validate_non_empty_str(contract_id, "contract_id").upper()
        clean_version = _validate_non_empty_str(calculation_version, "calculation_version")
        clean_zone = _validate_non_empty_str(zone_id, "zone_id")
        if claim_group not in _VALID_BT7H_CLAIM_GROUPS:
            raise ValueError(f"Invalid claim_group: {claim_group!r}")
        with self._lock:
            conn = self._ensure_conn_locked()
            row = conn.execute(
                self._BT7H_CLAIMS_SELECT_BY_KEY_SQL,
                (
                    clean_provider,
                    int(bool(live_mode)),
                    clean_contract,
                    clean_version,
                    clean_zone,
                    claim_group,
                ),
            ).fetchone()
            return self._row_to_bt7h_zone_claim(row) if row is not None else None

    async def get_bt7h_zone_claim(
        self,
        *,
        provider: str,
        live_mode: bool,
        contract_id: str,
        calculation_version: str,
        zone_id: str,
        claim_group: BT7HClaimGroup = "REVERSE",
    ) -> Bt7hZoneClaimRecord | None:
        """Fetch a durable 1st-per-zone-and-claim-group Telegram alert claim, or None."""
        return await self._run_arbiter(
            self._get_bt7h_zone_claim_sync,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            calculation_version=calculation_version,
            zone_id=zone_id,
            claim_group=claim_group,
            op_default_class=PriorityClass.P1,
        )

    @staticmethod
    def _build_bt7h_insert_tuple(
        prepared: dict[str, Any],
        *,
        is_first_in_zone: int,
        observed_live: int,
        observed_historical: int,
        outbox_id: int | None,
        quality_flags_json: str,
        outcomes: tuple[Any, ...],
        created_at_utc: int,
        updated_at_utc: int,
    ) -> tuple[Any, ...]:
        return (
            prepared["event_id"],
            prepared["provider"],
            prepared["live_mode"],
            prepared["symbol"],
            prepared["contract_id"],
            prepared["calculation_version"],
            prepared["zone_id"],
            prepared["zone_kind"],
            prepared["zone_start_time_utc"],
            prepared["zone_activated_at_close_utc"],
            prepared["zone_bot"],
            prepared["zone_mid"],
            prepared["zone_top"],
            prepared["zone_width_ticks"],
            prepared["bar_135m_time_utc"],
            prepared["bar_135m_close_utc"],
            prepared["session_bucket_version"],
            prepared["ny_session_bucket"],
            prepared["case_type"],
            is_first_in_zone,
            observed_live,
            observed_historical,
            outbox_id,
            quality_flags_json,
            prepared["bar_open"],
            prepared["bar_high"],
            prepared["bar_low"],
            prepared["bar_close"],
            prepared["bar_volume"],
            prepared["sweep_depth_ticks"],
            prepared["wick_ratio"],
            prepared["body_ratio"],
            *prepared["tf_values"],
            *outcomes,
            created_at_utc,
            updated_at_utc,
        )

    @classmethod
    def _validate_historical_bt7h_item(
        cls,
        raw_item: Bt7hHistoricalEventInput | Mapping[str, Any],
        *,
        default_updated_at_utc: int,
    ) -> tuple[dict[str, Any], tuple[Any, ...], tuple[bool | None, bool | None, bool | None], int]:
        if isinstance(raw_item, Bt7hHistoricalEventInput):
            item = raw_item
        elif isinstance(raw_item, Mapping):
            item = Bt7hHistoricalEventInput(
                event_id=raw_item["event_id"],
                provider=raw_item["provider"],
                live_mode=raw_item["live_mode"],
                symbol=raw_item["symbol"],
                contract_id=raw_item["contract_id"],
                calculation_version=raw_item.get("calculation_version"),
                zone=raw_item["zone"],
                case_type=raw_item["case_type"],
                curr_135m=raw_item["curr_135m"],
                bar_135m_close_utc=raw_item["bar_135m_close_utc"],
                snapshot=raw_item["snapshot"],
                updated_at_utc=raw_item.get("updated_at_utc", default_updated_at_utc),
                mfe_1bar_ticks=raw_item.get("mfe_1bar_ticks"),
                mae_1bar_ticks=raw_item.get("mae_1bar_ticks"),
                horizon_1bar_complete=raw_item.get("horizon_1bar_complete"),
                mfe_3bar_ticks=raw_item.get("mfe_3bar_ticks"),
                mae_3bar_ticks=raw_item.get("mae_3bar_ticks"),
                horizon_3bar_complete=raw_item.get("horizon_3bar_complete"),
                mfe_6bar_ticks=raw_item.get("mfe_6bar_ticks"),
                mae_6bar_ticks=raw_item.get("mae_6bar_ticks"),
                horizon_6bar_complete=raw_item.get("horizon_6bar_complete"),
            )
        else:
            raise ValueError(
                "Historical BT_7H item must be Bt7hHistoricalEventInput or Mapping"
            )

        prepared = cls._extract_bt7h_event_payload(
            event_id=item.event_id,
            provider=item.provider,
            live_mode=item.live_mode,
            symbol=item.symbol,
            contract_id=item.contract_id,
            calculation_version=item.calculation_version,
            zone=item.zone,
            case_type=item.case_type,
            curr_135m=item.curr_135m,
            bar_135m_close_utc=item.bar_135m_close_utc,
            snapshot=item.snapshot,
        )
        safe_updated = _validate_sqlite_int64(item.updated_at_utc, "updated_at_utc")
        mfe_1 = cls._validate_optional_non_negative_float(item.mfe_1bar_ticks, "mfe_1bar_ticks")
        mae_1 = cls._validate_optional_non_negative_float(item.mae_1bar_ticks, "mae_1bar_ticks")
        h1_int = cls._validate_optional_bool_int(
            item.horizon_1bar_complete, "horizon_1bar_complete"
        )
        mfe_3 = cls._validate_optional_non_negative_float(item.mfe_3bar_ticks, "mfe_3bar_ticks")
        mae_3 = cls._validate_optional_non_negative_float(item.mae_3bar_ticks, "mae_3bar_ticks")
        h3_int = cls._validate_optional_bool_int(
            item.horizon_3bar_complete, "horizon_3bar_complete"
        )
        mfe_6 = cls._validate_optional_non_negative_float(item.mfe_6bar_ticks, "mfe_6bar_ticks")
        mae_6 = cls._validate_optional_non_negative_float(item.mae_6bar_ticks, "mae_6bar_ticks")
        h6_int = cls._validate_optional_bool_int(
            item.horizon_6bar_complete, "horizon_6bar_complete"
        )
        outcomes = (mfe_1, mae_1, h1_int, mfe_3, mae_3, h3_int, mfe_6, mae_6, h6_int)
        horizon_flags = (
            item.horizon_1bar_complete,
            item.horizon_3bar_complete,
            item.horizon_6bar_complete,
        )
        return prepared, outcomes, horizon_flags, safe_updated

    def _upsert_bt7h_historical_events_batch_sync(
        self,
        items: Sequence[Bt7hHistoricalEventInput | Mapping[str, Any]],
        *,
        stop_event: threading.Event | None = None,
    ) -> Bt7hHistoricalBatchResult:
        if stop_event is not None and stop_event.is_set():
            raise Bt7hWriteAbortedError("Historical BT_7H batch write aborted before start")
        if not items:
            return Bt7hHistoricalBatchResult(inserted=0, updated=0, total=0)

        default_now = self._now_utc()
        inserted = 0
        updated = 0

        with self._lock:
            if stop_event is not None and stop_event.is_set():
                raise Bt7hWriteAbortedError("Historical BT_7H batch write aborted before start")
            conn = self._ensure_conn_locked()
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN")

                for raw_item in items:
                    if stop_event is not None and stop_event.is_set():
                        raise Bt7hWriteAbortedError(
                            "Historical BT_7H batch write aborted mid-batch"
                        )
                    prepared, outcomes, horizon_flags, safe_updated = (
                        self._validate_historical_bt7h_item(
                            raw_item,
                            default_updated_at_utc=default_now,
                        )
                    )
                    existing = conn.execute(
                        """
                        SELECT id, event_id, case_type, outbox_id, is_first_in_zone,
                               quality_flags_json
                        FROM bt7h_signal_events
                        WHERE provider = ?
                          AND live_mode = ?
                          AND contract_id = ?
                          AND calculation_version = ?
                          AND zone_id = ?
                          AND bar_135m_time_utc = ?
                        """,
                        (
                            prepared["provider"],
                            prepared["live_mode"],
                            prepared["contract_id"],
                            prepared["calculation_version"],
                            prepared["zone_id"],
                            prepared["bar_135m_time_utc"],
                        ),
                    ).fetchone()

                    if existing is None:
                        conflict_by_id = conn.execute(
                            "SELECT id FROM bt7h_signal_events WHERE event_id = ?",
                            (prepared["event_id"],),
                        ).fetchone()
                        if conflict_by_id is not None:
                            raise ValueError(
                                f"Conflicting event_id {prepared['event_id']!r} "
                                "for different BT_7H key tuple"
                            )
                        conn.execute(
                            self._BT7H_HISTORICAL_INSERT_SQL,
                            self._build_bt7h_insert_tuple(
                                prepared,
                                is_first_in_zone=0,
                                observed_live=0,
                                observed_historical=1,
                                outbox_id=None,
                                quality_flags_json=prepared["quality_flags_json"],
                                outcomes=outcomes,
                                created_at_utc=safe_updated,
                                updated_at_utc=safe_updated,
                            ),
                        )
                        inserted += 1
                    else:
                        old_case_type = str(existing["case_type"])
                        if old_case_type not in _VALID_BT7H_CASE_TYPES:
                            raise ValueError(f"Unsupported existing case_type: {old_case_type!r}")
                        old_group = bt7h_claim_group_for_case(
                            cast(BT7HCaseType, old_case_type),
                            calculation_version=prepared["calculation_version"],
                        )
                        new_group = bt7h_claim_group_for_case(
                            prepared["case_type"],
                            calculation_version=prepared["calculation_version"],
                        )
                        group_changed = old_group != new_group
                        break_membership_changed = (old_case_type in BT7H_BREAK_CASES) != (
                            prepared["case_type"] in BT7H_BREAK_CASES
                        )
                        merged_flags_json = self._merge_bt7h_quality_flags_json(
                            str(existing["quality_flags_json"]),
                            prepared["quality_flags_json"],
                            horizon_complete=horizon_flags,
                            replace_group_flags=group_changed or break_membership_changed,
                        )
                        feature_values = (
                            prepared["bar_open"],
                            prepared["bar_high"],
                            prepared["bar_low"],
                            prepared["bar_close"],
                            prepared["bar_volume"],
                            prepared["sweep_depth_ticks"],
                            prepared["wick_ratio"],
                            prepared["body_ratio"],
                            *prepared["tf_values"],
                        )
                        if group_changed:
                            # Cross-group reclassification must relink outbox_id/is_first_in_zone
                            # strictly from existing claims for new_group without creating claims.
                            claim_row = conn.execute(
                                self._BT7H_CLAIMS_SELECT_BY_KEY_SQL,
                                (
                                    prepared["provider"],
                                    prepared["live_mode"],
                                    prepared["contract_id"],
                                    prepared["calculation_version"],
                                    prepared["zone_id"],
                                    new_group,
                                ),
                            ).fetchone()
                            if claim_row is not None and str(claim_row["first_event_id"]) == str(
                                existing["event_id"]
                            ):
                                next_outbox_id = (
                                    int(claim_row["outbox_id"])
                                    if claim_row["outbox_id"] is not None
                                    else None
                                )
                                next_is_first_in_zone = 1
                            else:
                                next_outbox_id = None
                                next_is_first_in_zone = 0
                        else:
                            # Non-destructive F-05 enrichment: never overwrite observed_live,
                            # is_first_in_zone, outbox_id, or alert_outbox audit columns.
                            next_is_first_in_zone = int(existing["is_first_in_zone"])
                            next_outbox_id = (
                                int(existing["outbox_id"])
                                if existing["outbox_id"] is not None
                                else None
                            )
                        conn.execute(
                            """
                            UPDATE bt7h_signal_events
                            SET observed_historical = 1,
                                case_type = ?,
                                zone_bot = ?,
                                zone_mid = ?,
                                zone_top = ?,
                                zone_width_ticks = ?,
                                is_first_in_zone = ?,
                                outbox_id = ?,
                                quality_flags_json = ?,
                                bar_open = ?,
                                bar_high = ?,
                                bar_low = ?,
                                bar_close = ?,
                                bar_volume = ?,
                                sweep_depth_ticks = ?,
                                wick_ratio = ?,
                                body_ratio = ?,
                                tm_15m_value = ?,
                                tm_15m_dir = ?,
                                tm_15m_dist_ticks = ?,
                                tm_15m_bars_since_flip = ?,
                                cci_15m = ?,
                                atr_15m = ?,
                                vol_15m = ?,
                                vol_sma20_15m = ?,
                                vol_ratio_15m = ?,
                                bar_15m_dir = ?,
                                source_15m_bar_close_utc = ?,
                                tm_45m_value = ?,
                                tm_45m_dir = ?,
                                tm_45m_dist_ticks = ?,
                                tm_45m_bars_since_flip = ?,
                                cci_45m = ?,
                                atr_45m = ?,
                                vol_45m = ?,
                                vol_sma20_45m = ?,
                                vol_ratio_45m = ?,
                                bar_45m_dir = ?,
                                source_45m_bar_close_utc = ?,
                                tm_135m_value = ?,
                                tm_135m_dir = ?,
                                tm_135m_dist_ticks = ?,
                                tm_135m_bars_since_flip = ?,
                                cci_135m = ?,
                                atr_135m = ?,
                                vol_135m = ?,
                                vol_sma20_135m = ?,
                                vol_ratio_135m = ?,
                                bar_135m_dir = ?,
                                source_135m_bar_close_utc = ?,
                                tm_405m_value = ?,
                                tm_405m_dir = ?,
                                tm_405m_dist_ticks = ?,
                                tm_405m_bars_since_flip = ?,
                                cci_405m = ?,
                                atr_405m = ?,
                                vol_405m = ?,
                                vol_sma20_405m = ?,
                                vol_ratio_405m = ?,
                                bar_405m_dir = ?,
                                source_405m_bar_close_utc = ?,
                                mfe_1bar_ticks = ?,
                                mae_1bar_ticks = ?,
                                horizon_1bar_complete = ?,
                                mfe_3bar_ticks = ?,
                                mae_3bar_ticks = ?,
                                horizon_3bar_complete = ?,
                                mfe_6bar_ticks = ?,
                                mae_6bar_ticks = ?,
                                horizon_6bar_complete = ?,
                                updated_at_utc = ?
                            WHERE id = ?
                            """,
                            (
                                prepared["case_type"],
                                prepared["zone_bot"],
                                prepared["zone_mid"],
                                prepared["zone_top"],
                                prepared["zone_width_ticks"],
                                next_is_first_in_zone,
                                next_outbox_id,
                                merged_flags_json,
                                *feature_values,
                                *outcomes,
                                safe_updated,
                                int(existing["id"]),
                            ),
                        )
                        updated += 1

                if stop_event is not None and stop_event.is_set():
                    raise Bt7hWriteAbortedError(
                        "Historical BT_7H batch write aborted before commit"
                    )
                conn.commit()
                return Bt7hHistoricalBatchResult(
                    inserted=inserted,
                    updated=updated,
                    total=inserted + updated,
                )
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    async def upsert_bt7h_historical_events_batch(
        self,
        items: Sequence[Bt7hHistoricalEventInput | Mapping[str, Any]],
        *,
        stop_event: threading.Event | None = None,
    ) -> Bt7hHistoricalBatchResult:
        """Atomically upsert historical BT_7H events without overwriting live provenance."""
        return await self._run_arbiter(
            self._upsert_bt7h_historical_events_batch_sync,
            items,
            stop_event=stop_event,
            op_default_class=PriorityClass.P2,
        )

    def _query_bt7h_signal_events_sync(
        self,
        *,
        symbol: str | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        case_type: str | None = None,
        zone_kind: str | None = None,
        zone_id: str | None = None,
        start_ts: int | None = None,
        end_ts: int | None = None,
        observed_live: bool | None = None,
        observed_historical: bool | None = None,
        limit: int = 200,
        offset: int = 0,
        order: Literal["asc", "desc"] = "asc",
    ) -> Bt7hSignalEventPage:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError("limit must be an integer")
        if limit < 1 or limit > BT7H_EXPORT_MAX_LIMIT:
            raise ValueError(f"limit must be within [1, {BT7H_EXPORT_MAX_LIMIT}], got {limit}")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError(f"offset must be an integer >= 0, got {offset!r}")
        if order not in {"asc", "desc"}:
            raise ValueError(f"order must be 'asc' or 'desc', got {order!r}")

        clean_symbol = symbol.strip().upper() if symbol is not None and symbol.strip() else None
        clean_contract = (
            contract_id.strip().upper()
            if contract_id is not None and contract_id.strip()
            else None
        )
        clean_live: int | None = None
        if live_mode is not None:
            if not isinstance(live_mode, bool):
                raise ValueError("live_mode filter must be a boolean")
            clean_live = int(live_mode)
        clean_case: str | None = None
        if case_type is not None and case_type.strip():
            clean_case = case_type.strip().upper()
            if clean_case not in _VALID_BT7H_CASE_TYPES:
                raise ValueError(f"Unsupported case_type: {case_type!r}")
        clean_kind: str | None = None
        if zone_kind is not None and zone_kind.strip():
            clean_kind = zone_kind.strip().upper()
            if clean_kind not in _VALID_BT7H_ZONE_KINDS:
                raise ValueError(f"Unsupported zone_kind: {zone_kind!r}")
        clean_zone = zone_id.strip() if zone_id is not None and zone_id.strip() else None

        safe_start = _validate_sqlite_int64(start_ts, "start_ts") if start_ts is not None else None
        safe_end = _validate_sqlite_int64(end_ts, "end_ts") if end_ts is not None else None
        if safe_start is not None and safe_end is not None and safe_start > safe_end:
            raise ValueError(f"start_ts ({safe_start}) must be <= end_ts ({safe_end})")

        clean_obs_live: int | None = None
        if observed_live is not None:
            if not isinstance(observed_live, bool):
                raise ValueError("observed_live filter must be a boolean")
            clean_obs_live = int(observed_live)
        clean_obs_hist: int | None = None
        if observed_historical is not None:
            if not isinstance(observed_historical, bool):
                raise ValueError("observed_historical filter must be a boolean")
            clean_obs_hist = int(observed_historical)

        filter_params = (
            clean_symbol,
            clean_symbol,
            clean_contract,
            clean_contract,
            clean_live,
            clean_live,
            clean_case,
            clean_case,
            clean_kind,
            clean_kind,
            clean_zone,
            clean_zone,
            safe_start,
            safe_start,
            safe_end,
            safe_end,
            clean_obs_live,
            clean_obs_live,
            clean_obs_hist,
            clean_obs_hist,
        )
        query_sql = (
            self._BT7H_FILTER_QUERY_ASC_SQL
            if order == "asc"
            else self._BT7H_FILTER_QUERY_DESC_SQL
        )

        with self._lock:
            conn = self._ensure_conn_locked()
            count_row = conn.execute(
                self._BT7H_FILTER_COUNT_SQL,
                filter_params,
            ).fetchone()
            total_count = int(count_row["cnt"]) if count_row is not None else 0
            rows = conn.execute(
                query_sql,
                (*filter_params, limit, offset),
            ).fetchall()
            items = [self._row_to_bt7h_signal_event(row) for row in rows]
            has_more = (offset + len(items)) < total_count
            return Bt7hSignalEventPage(
                items=items,
                total_count=total_count,
                limit=limit,
                offset=offset,
                has_more=has_more,
            )

    async def query_bt7h_signal_events(
        self,
        *,
        symbol: str | None = None,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        case_type: str | None = None,
        zone_kind: str | None = None,
        zone_id: str | None = None,
        start_ts: int | None = None,
        end_ts: int | None = None,
        observed_live: bool | None = None,
        observed_historical: bool | None = None,
        limit: int = 200,
        offset: int = 0,
        order: Literal["asc", "desc"] = "asc",
    ) -> Bt7hSignalEventPage:
        """Query bt7h_signal_events with filters, pagination, and derived outbox delivery."""
        return await self._run_arbiter(
            self._query_bt7h_signal_events_sync,
            symbol=symbol,
            contract_id=contract_id,
            live_mode=live_mode,
            case_type=case_type,
            zone_kind=zone_kind,
            zone_id=zone_id,
            start_ts=start_ts,
            end_ts=end_ts,
            observed_live=observed_live,
            observed_historical=observed_historical,
            limit=limit,
            offset=offset,
            order=order,
            op_default_class=PriorityClass.P1,
        )

    def _load_hub_restriction_state_sync(self) -> HubRestrictionLoadResult:
        with self._lock:
            try:
                conn = self._ensure_conn_locked()
                rows = conn.execute(
                    """
                    SELECT id, kind, duration_sec, paused, reason, updated_at_utc
                    FROM hub_restriction_state
                    """
                ).fetchall()
                if len(rows) != 1:
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error="Missing or duplicate hub_restriction_state row",
                    )
                row = rows[0]
                row_id = row["id"]
                if isinstance(row_id, bool) or row_id != 1:
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error=f"Invalid hub_restriction_state id: {row_id!r}",
                    )
                raw_kind = row["kind"]
                if not isinstance(raw_kind, str) or raw_kind not in _VALID_HUB_RESTRICTION_KINDS:
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error=f"Invalid hub_restriction_state kind: {raw_kind!r}",
                    )
                raw_dur = row["duration_sec"]
                if (
                    isinstance(raw_dur, bool)
                    or not isinstance(raw_dur, (int, float))
                    or not math.isfinite(float(raw_dur))
                    or float(raw_dur) < 0.0
                ):
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error=f"Invalid hub_restriction_state duration_sec: {raw_dur!r}",
                    )
                raw_paused = row["paused"]
                if isinstance(raw_paused, bool) or raw_paused not in (0, 1):
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error=f"Invalid hub_restriction_state paused flag: {raw_paused!r}",
                    )
                raw_reason = row["reason"]
                if not isinstance(raw_reason, str):
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error="Invalid hub_restriction_state reason type",
                    )
                raw_updated = row["updated_at_utc"]
                if isinstance(raw_updated, bool) or not isinstance(raw_updated, int):
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error="Invalid hub_restriction_state updated_at_utc",
                    )

                eff_dur = int(math.ceil(float(raw_dur)))
                state = HubRestrictionState(
                    kind=cast(HubRestrictionKind, raw_kind),
                    duration_sec=eff_dur,
                    paused=bool(raw_paused),
                    reason=raw_reason,
                    updated_at_utc=raw_updated,
                )
                if raw_kind == "PENDING":
                    return HubRestrictionLoadResult(
                        state=state,
                        uncertain=True,
                        error="Unfinished PENDING hub restriction state on startup",
                    )
                if raw_kind == "CLEAN" and (eff_dur != 0 or state.paused):
                    return HubRestrictionLoadResult(
                        state=None,
                        uncertain=True,
                        error="Corrupt CLEAN hub_restriction_state values",
                    )
                return HubRestrictionLoadResult(state=state, uncertain=False, error=None)
            except (sqlite3.Error, ValueError, TypeError, OverflowError) as exc:
                return HubRestrictionLoadResult(
                    state=None,
                    uncertain=True,
                    error=f"Unreadable hub_restriction_state: {exc}",
                )

    async def load_hub_restriction_state(self) -> HubRestrictionLoadResult:
        """Load persisted hub_restriction_state safely, failing closed on corruption/PENDING."""
        return await self._run_arbiter(
            self._load_hub_restriction_state_sync,
            op_default_class=PriorityClass.P0,
        )

    def _write_hub_restriction_state_sync(
        self,
        *,
        kind: HubRestrictionKind,
        duration_sec: float | int = 0,
        paused: bool = False,
        reason: str = "",
    ) -> HubRestrictionState:
        if kind not in _VALID_HUB_RESTRICTION_KINDS:
            raise ValueError(f"Unsupported hub_restriction_state kind: {kind!r}")
        if (
            isinstance(duration_sec, bool)
            or not isinstance(duration_sec, (int, float))
            or not math.isfinite(float(duration_sec))
            or float(duration_sec) < 0.0
        ):
            raise ValueError(f"duration_sec must be a finite non-negative number: {duration_sec!r}")
        eff_dur = int(math.ceil(float(duration_sec)))
        _validate_sqlite_int64(eff_dur, "duration_sec")
        eff_paused = bool(paused)
        eff_reason = str(reason or "")[:256]
        now_ts = self._now_utc()

        with self._lock:
            conn = self._ensure_conn_locked()
            conn.execute("PRAGMA synchronous = FULL")
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO hub_restriction_state (
                        id, kind, duration_sec, paused, reason, updated_at_utc
                    ) VALUES (1, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        kind = excluded.kind,
                        duration_sec = excluded.duration_sec,
                        paused = excluded.paused,
                        reason = excluded.reason,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (kind, eff_dur, int(eff_paused), eff_reason, now_ts),
                )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("PRAGMA synchronous = NORMAL")

        return HubRestrictionState(
            kind=kind,
            duration_sec=eff_dur,
            paused=eff_paused,
            reason=eff_reason,
            updated_at_utc=now_ts,
        )

    async def write_hub_restriction_state(
        self,
        *,
        kind: HubRestrictionKind,
        duration_sec: float | int = 0,
        paused: bool = False,
        reason: str = "",
    ) -> HubRestrictionState:
        """Persist hub_restriction_state durably with PRAGMA synchronous=FULL + BEGIN IMMEDIATE."""
        return await self._run_arbiter(
            self._write_hub_restriction_state_sync,
            kind=kind,
            duration_sec=duration_sec,
            paused=paused,
            reason=reason,
            op_default_class=PriorityClass.P0,
        )
