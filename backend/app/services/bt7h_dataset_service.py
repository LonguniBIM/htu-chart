"""Bounded async BT_7H historical scanner, forward MFE/MAE evaluator, and export service."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import inspect
import io
import json
import logging
import math
import threading
import uuid
from bisect import bisect_right
from collections import deque
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal

from app.config import Settings
from app.engine.bt7h import (
    BT7H_CALCULATION_VERSION,
    BT7HState,
    BT7HZone,
    eligible_bt7h_break_zones_for_ltf_bar,
    eligible_bt7h_zones_for_ltf_bar,
    step_bt7h_state,
)
from app.engine.bt7h_signals import (
    BT7H_MTF_TIMEFRAMES,
    BT7H_SESSION_BUCKET_VERSION,
    DEFECTIVE_COVERAGE_STATUSES,
    BT7HBreakTiming,
    BT7HCaseType,
    BT7HMtfSnapshot,
    BT7HTfSnapshot,
    bar_intersects_ranges,
    bt7h_direction_for_case,
    classify_bt7h_135m_break_case,
    classify_bt7h_135m_case,
    classify_ny_research_session_bucket,
    compute_bt7h_event_id,
    filter_clean_closed_bars,
    resample_complete_buckets,
)
from app.engine.indicators import TrendMagicPoint, TrendMagicState, step_trend_magic
from app.engine.instruments import (
    INSTRUMENTS,
    StorageDatasetKey,
    get_instrument_spec,
    infer_asset_class,
    validate_root_symbol,
)
from app.engine.ohlcv import (
    DEFAULT_MIN_BAR_TIMESTAMP,
    OHLCVBar,
    validate_query_timestamp,
)
from app.engine.session_calendar import (
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
)
from app.security import redact_secrets
from app.services.alert_service import (
    _coalesce_spans,
    _filter_unresolved_pgap_spans,
    _spans_cover,
)
from app.services.history_service import HistoryBackfillService
from app.storage.executor_arbiter import (
    PriorityClass,
    _SharedExecutorArbiter,
    run_in_arbiter,
    with_offload_class,
)
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import (
    BT7H_EXPORT_MAX_LIMIT,
    Bt7hHistoricalBatchResult,
    Bt7hHistoricalEventInput,
    Bt7hSignalEventPage,
    Bt7hSignalEventRecord,
    SqliteStore,
)

logger = logging.getLogger("topstep_chart.bt7h_dataset")

Bt7hScanJobStatus = Literal["QUEUED", "RUNNING", "COMPLETED", "FAILED"]
_TERMINAL_SCAN_STATUSES: frozenset[str] = frozenset({"COMPLETED", "FAILED"})
_CSV_FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r")
_DEFAULT_HORIZON_LOOKAHEAD_SEC = 7 * 86400
_MIN_CANONICAL_PREFIX_405M_BARS = 20
_FILTER_CHUNK_SIZE = 512
_DEFAULT_MAX_CANONICAL_HTF_BARS = 20_000
_DEFAULT_MAX_QUEUED_JOBS = 8
_DEFAULT_MAX_JOBS_RETAINED = 64
_DEFAULT_MAX_SPAN_DAYS = 365
_DEFAULT_MAX_15M_BARS = 200_000
_DEFAULT_JOB_TIMEOUT_SEC = 120.0
_DEFAULT_ZONES_TIMEOUT_SEC = 15.0
_DEFAULT_ZONES_MAX_CONCURRENCY = 4
_DEFAULT_WRITE_BATCH_SIZE = 200

BT7H_CSV_COLUMNS: tuple[str, ...] = (
    "id",
    "event_id",
    "provider",
    "live_mode",
    "symbol",
    "contract_id",
    "calculation_version",
    "zone_id",
    "zone_kind",
    "zone_start_time_utc",
    "zone_activated_at_close_utc",
    "zone_bot",
    "zone_mid",
    "zone_top",
    "zone_width_ticks",
    "bar_135m_time_utc",
    "bar_135m_close_utc",
    "session_bucket_version",
    "ny_session_bucket",
    "case_type",
    "is_first_in_zone",
    "observed_live",
    "observed_historical",
    "outbox_id",
    "telegram_status",
    "telegram_sent",
    "quality_flags_json",
    "bar_open",
    "bar_high",
    "bar_low",
    "bar_close",
    "bar_volume",
    "sweep_depth_ticks",
    "wick_ratio",
    "body_ratio",
    "tm_15m_value",
    "tm_15m_dir",
    "tm_15m_dist_ticks",
    "tm_15m_bars_since_flip",
    "cci_15m",
    "atr_15m",
    "vol_15m",
    "vol_sma20_15m",
    "vol_ratio_15m",
    "bar_15m_dir",
    "source_15m_bar_close_utc",
    "tm_45m_value",
    "tm_45m_dir",
    "tm_45m_dist_ticks",
    "tm_45m_bars_since_flip",
    "cci_45m",
    "atr_45m",
    "vol_45m",
    "vol_sma20_45m",
    "vol_ratio_45m",
    "bar_45m_dir",
    "source_45m_bar_close_utc",
    "tm_135m_value",
    "tm_135m_dir",
    "tm_135m_dist_ticks",
    "tm_135m_bars_since_flip",
    "cci_135m",
    "atr_135m",
    "vol_135m",
    "vol_sma20_135m",
    "vol_ratio_135m",
    "bar_135m_dir",
    "source_135m_bar_close_utc",
    "tm_405m_value",
    "tm_405m_dir",
    "tm_405m_dist_ticks",
    "tm_405m_bars_since_flip",
    "cci_405m",
    "atr_405m",
    "vol_405m",
    "vol_sma20_405m",
    "vol_ratio_405m",
    "bar_405m_dir",
    "source_405m_bar_close_utc",
    "mfe_1bar_ticks",
    "mae_1bar_ticks",
    "horizon_1bar_complete",
    "mfe_3bar_ticks",
    "mae_3bar_ticks",
    "horizon_3bar_complete",
    "mfe_6bar_ticks",
    "mae_6bar_ticks",
    "horizon_6bar_complete",
    "created_at_utc",
    "updated_at_utc",
)


class Bt7hDatasetServiceError(RuntimeError):
    """Base error for BT_7H dataset service operations."""


class Bt7hScanQueueFullError(Bt7hDatasetServiceError):
    """Raised when the bounded historical scan queue is at capacity."""


class Bt7hScanJobNotFoundError(Bt7hDatasetServiceError):
    """Raised when a requested BT_7H historical scan job_id does not exist."""


class _ScanAbortedError(RuntimeError):
    """Internal signal that a worker thread aborted cleanly due to stop_event."""


def _check_stop(stop_event: threading.Event | None) -> None:
    if stop_event is not None and stop_event.is_set():
        raise _ScanAbortedError("BT_7H scan worker aborted")


async def _join_thread_coro[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    *,
    stop_event: threading.Event,
    deadline_monotonic: float | None = None,
) -> T:
    """Run a to_thread-backed storage coroutine and always join the thread on timeout/cancel."""
    loop = asyncio.get_running_loop()
    remaining: float | None = None
    if deadline_monotonic is not None:
        remaining = deadline_monotonic - loop.time()
        if remaining <= 0.0:
            stop_event.set()
            raise TimeoutError("BT_7H operation timed out before dispatch")

    task = asyncio.create_task(coro_factory())
    try:
        if remaining is not None:
            return await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        return await asyncio.shield(task)
    except (TimeoutError, asyncio.CancelledError) as exc:
        stop_event.set()
        while not task.done():
            with contextlib.suppress(BaseException):
                await asyncio.shield(task)
        if isinstance(exc, TimeoutError):
            raise TimeoutError("BT_7H worker operation exceeded deadline") from exc
        raise


async def _run_cancellable_coro[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    *,
    stop_event: threading.Event,
    deadline_monotonic: float | None = None,
) -> T:
    """Run a multi-step async coroutine, cancelling and unwinding it on timeout or stop."""
    loop = asyncio.get_running_loop()
    remaining: float | None = None
    if deadline_monotonic is not None:
        remaining = deadline_monotonic - loop.time()
        if remaining <= 0.0:
            stop_event.set()
            raise TimeoutError("BT_7H async operation timed out before dispatch")

    task = asyncio.create_task(coro_factory())
    try:
        if remaining is not None:
            return await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        return await asyncio.shield(task)
    except (TimeoutError, asyncio.CancelledError) as exc:
        stop_event.set()
        if not task.done():
            task.cancel()
        while not task.done():
            with contextlib.suppress(BaseException):
                await asyncio.shield(task)
        if isinstance(exc, TimeoutError):
            raise TimeoutError("BT_7H async operation exceeded deadline") from exc
        raise


async def _run_cancellable_thread[T](
    fn: Callable[[], T],
    *,
    stop_event: threading.Event,
    deadline_monotonic: float | None = None,
    arbiter: _SharedExecutorArbiter | None = None,
) -> T:
    """Run CPU-bound work in a thread and always join it on timeout or cancellation."""
    return await _join_thread_coro(
        lambda: run_in_arbiter(
            fn,
            arbiter=arbiter,
            op_default_class=PriorityClass.P2,
        ),
        stop_event=stop_event,
        deadline_monotonic=deadline_monotonic,
    )


@dataclass(frozen=True)
class ForwardExcursionOutcome:
    """Deterministic +1/+3/+6 forward MFE/MAE outcome in ticks (D-02, F-08)."""

    mfe_1bar_ticks: float | None
    mae_1bar_ticks: float | None
    horizon_1bar_complete: bool
    mfe_3bar_ticks: float | None
    mae_3bar_ticks: float | None
    horizon_3bar_complete: bool
    mfe_6bar_ticks: float | None
    mae_6bar_ticks: float | None
    horizon_6bar_complete: bool
    quality_flags: dict[str, Any]


@dataclass
class Bt7hScanJob:
    """Mutable status/telemetry record for a queued or completed BT_7H historical scan."""

    job_id: str
    seq: int
    status: Bt7hScanJobStatus
    contract_id: str
    symbol: str
    live_mode: bool
    start_ts: int
    end_ts: int
    backfill: bool
    created_at_utc: int
    started_at_utc: int | None = None
    finished_at_utc: int | None = None
    events_detected: int = 0
    events_inserted: int = 0
    events_updated: int = 0
    bars_135m_scanned: int = 0
    coalesced_count: int = 0
    error: str | None = None
    pending_backfill_upgrade: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize job status and counters cleanly."""
        return {
            "job_id": self.job_id,
            "seq": self.seq,
            "status": self.status,
            "contract_id": self.contract_id,
            "symbol": self.symbol,
            "live_mode": self.live_mode,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "backfill": self.backfill,
            "created_at_utc": self.created_at_utc,
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": self.finished_at_utc,
            "events_detected": self.events_detected,
            "events_inserted": self.events_inserted,
            "events_updated": self.events_updated,
            "bars_135m_scanned": self.bars_135m_scanned,
            "coalesced_count": self.coalesced_count,
            "error": self.error,
        }


def sanitize_csv_cell(value: Any) -> str:
    """Format a scalar field for CSV and neutralize formula injection on string cells."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return ""
        return str(value)
    text = str(value)
    if text and (
        text.startswith(_CSV_FORMULA_PREFIXES)
        or text.lstrip(" ").startswith(_CSV_FORMULA_PREFIXES)
    ):
        return "'" + text
    return text


def serialize_bt7h_event_record(record: Bt7hSignalEventRecord) -> dict[str, Any]:
    """Convert Bt7hSignalEventRecord into a JSON-serializable dictionary."""
    return {col: getattr(record, col) for col in BT7H_CSV_COLUMNS}


def format_bt7h_events_csv(records: Sequence[Bt7hSignalEventRecord]) -> str:
    """Serialize BT_7H signal event records into formula-safe CSV text."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(BT7H_CSV_COLUMNS)
    for rec in records:
        writer.writerow([sanitize_csv_cell(getattr(rec, col)) for col in BT7H_CSV_COLUMNS])
    return buf.getvalue()


def serialize_bt7h_zone(zone: BT7HZone) -> dict[str, Any]:
    """Serialize a canonical 405m BT7HZone into an API response dictionary."""
    return {
        "zone_id": zone.zone_id,
        "kind": zone.kind,
        "provider": zone.provider,
        "live_mode": zone.live_mode,
        "contract_id": zone.contract_id,
        "calculation_version": zone.calculation_version,
        "start_time_utc": zone.bar1_time_utc,
        "bar1_time_utc": zone.bar1_time_utc,
        "bar2_time_utc": zone.bar2_time_utc,
        "activated_at_close_utc": zone.activated_at_close_utc,
        "invalidated_at_close_utc": zone.invalidated_at_close_utc,
        "closed_by_bar_time_utc": zone.closed_by_bar_time_utc,
        "bot": zone.bot,
        "mid": zone.mid,
        "top": zone.top,
        "status": zone.status,
    }


def compute_forward_excursions(
    *,
    zone_kind: Literal["HIGH", "LOW"],
    curr_135m: OHLCVBar,
    subsequent_bars_135m: Sequence[OHLCVBar],
    tick_size: float,
    root_symbol: str | None,
    defective_ranges: Sequence[tuple[int, int]] = (),
    direction: Literal["LONG", "SHORT"] | None = None,
) -> ForwardExcursionOutcome:
    """Compute +1/+3/+6 contiguous open-session forward MFE/MAE in ticks (D-02, F-08)."""
    if zone_kind not in {"HIGH", "LOW"}:
        raise ValueError(f"zone_kind must be 'HIGH' or 'LOW', got {zone_kind!r}")
    if direction is None:
        eff_dir: Literal["LONG", "SHORT"] = "LONG" if zone_kind == "LOW" else "SHORT"
    elif direction in {"LONG", "SHORT"}:
        eff_dir = direction
    else:
        raise ValueError(f"direction must be 'LONG', 'SHORT', or None, got {direction!r}")
    if not isinstance(curr_135m, OHLCVBar) or not curr_135m.is_closed:
        raise ValueError("curr_135m must be a closed OHLCVBar")
    if isinstance(tick_size, bool) or not isinstance(tick_size, (int, float)):
        raise ValueError(f"tick_size must be numeric, got {tick_size!r}")
    safe_tick = float(tick_size)
    if not math.isfinite(safe_tick) or safe_tick <= 0.0:
        raise ValueError(f"tick_size must be finite and > 0, got {tick_size!r}")
    ref_price = float(curr_135m.close)
    if not math.isfinite(ref_price) or ref_price <= 0.0:
        raise ValueError("curr_135m.close must be finite and > 0")

    _, prev_close_utc = bucket_bounds(curr_135m.time, "135m", root_symbol=root_symbol)

    dedup_future: dict[int, OHLCVBar] = {}
    for bar in subsequent_bars_135m:
        if isinstance(bar, OHLCVBar) and bar.is_closed and bar.time > curr_135m.time:
            dedup_future[bar.time] = bar
    future_bars = [dedup_future[ts] for ts in sorted(dedup_future)]

    contiguous_bars: list[OHLCVBar] = []
    failure_reason: str | None = None
    for slot in range(6):
        if slot >= len(future_bars):
            failure_reason = "insufficient_bars"
            break
        cand = future_bars[slot]
        _, cand_end = bucket_bounds(cand.time, "135m", root_symbol=root_symbol)
        if cand.time < prev_close_utc:
            failure_reason = "overlapping_bucket"
            break
        if has_open_session_in_range(prev_close_utc, cand.time, root_symbol=root_symbol):
            failure_reason = "open_session_gap"
            break
        if defective_ranges and (
            bar_intersects_ranges(cand.time, cand_end, defective_ranges)
            or bar_intersects_ranges(prev_close_utc, cand.time, defective_ranges)
        ):
            failure_reason = "defective_coverage"
            break
        contiguous_bars.append(cand)
        prev_close_utc = cand_end

    quality_flags: dict[str, Any] = {}
    outcomes: dict[int, tuple[float | None, float | None, bool]] = {}
    for horizon in (1, 3, 6):
        if len(contiguous_bars) >= horizon:
            window = contiguous_bars[:horizon]
            max_high = max(float(b.high) for b in window)
            min_low = min(float(b.low) for b in window)
            if eff_dir == "LONG":
                mfe = max(0.0, (max_high - ref_price) / safe_tick)
                mae = max(0.0, (ref_price - min_low) / safe_tick)
            else:
                mfe = max(0.0, (ref_price - min_low) / safe_tick)
                mae = max(0.0, (max_high - ref_price) / safe_tick)
            outcomes[horizon] = (mfe, mae, True)
        else:
            outcomes[horizon] = (None, None, False)
            quality_flags[f"horizon_{horizon}bar_incomplete"] = True
            quality_flags[f"horizon_{horizon}bar_incomplete_reason"] = (
                failure_reason or "insufficient_bars"
            )

    return ForwardExcursionOutcome(
        mfe_1bar_ticks=outcomes[1][0],
        mae_1bar_ticks=outcomes[1][1],
        horizon_1bar_complete=outcomes[1][2],
        mfe_3bar_ticks=outcomes[3][0],
        mae_3bar_ticks=outcomes[3][1],
        horizon_3bar_complete=outcomes[3][2],
        mfe_6bar_ticks=outcomes[6][0],
        mae_6bar_ticks=outcomes[6][1],
        horizon_6bar_complete=outcomes[6][2],
        quality_flags=quality_flags,
    )


def _empty_tf_snapshot(norm_tf: str) -> BT7HTfSnapshot:
    return BT7HTfSnapshot(
        timeframe=norm_tf,
        tm_value=None,
        tm_dir=None,
        tm_dist_ticks=None,
        tm_bars_since_flip=None,
        cci_20=None,
        atr_5=None,
        volume=None,
        vol_sma20=None,
        vol_ratio=None,
        bar_dir=None,
        source_bar_close_utc=None,
    )


class _CausalTfSnapshotIndex:
    """O(N) precomputed causal Trend Magic (20,5,1.0) & Volume index for one timeframe."""

    def __init__(
        self,
        *,
        tf: str,
        bars: Sequence[OHLCVBar],
        tick_size: float,
        root_symbol: str | None,
        stop_event: threading.Event | None = None,
    ) -> None:
        self._norm_tf = normalize_timeframe(tf)
        self._root_symbol = root_symbol
        dedup: dict[int, OHLCVBar] = {}
        for bar in bars:
            _check_stop(stop_event)
            if isinstance(bar, OHLCVBar) and bar.is_closed:
                dedup[bar.time] = bar
        ordered = [dedup[ts] for ts in sorted(dedup)]

        self._close_times: list[int] = []
        self._snapshots: list[BT7HTfSnapshot] = []
        self._has_tm: list[bool] = []
        self._has_vol_sma20: list[bool] = []

        state: TrendMagicState | None = None
        last_point: TrendMagicPoint | None = None
        last_flip_idx: int | None = None
        tr_window: deque[float] = deque(maxlen=5)
        vol_window: deque[float] = deque(maxlen=20)
        vol_sum = 0.0
        prev_close: float | None = None

        for idx, bar in enumerate(ordered):
            if idx & 63 == 0:
                _check_stop(stop_event)
            _, source_close_utc = bucket_bounds(
                bar.time, self._norm_tf, root_symbol=root_symbol
            )
            high = float(bar.high)
            low = float(bar.low)
            close = float(bar.close)
            tr_val = (
                (high - low)
                if prev_close is None
                else max(high - low, abs(high - prev_close), abs(low - prev_close))
            )
            prev_close = close
            tr_window.append(tr_val)

            state, point = step_trend_magic(
                state,
                bar,
                cci_period=20,
                atr_period=5,
                atr_multiplier=1.0,
                use_typical_price=True,
                atr_smoothing="sma",
                reset_on_flip=False,
            )
            if point is not None:
                last_point = point
                if point.flipped:
                    last_flip_idx = idx

            atr_5: float | None = None
            if last_point is not None:
                atr_5 = float(last_point.atr)
            elif len(tr_window) == 5:
                atr_5 = sum(tr_window) / 5.0

            if last_point is not None:
                tm_value: float | None = float(last_point.value)
                tm_dir: Literal["BULL", "BEAR"] | None = (
                    "BULL" if last_point.is_bull else "BEAR"
                )
                tm_dist_ticks: float | None = (close - tm_value) / tick_size
                cci_20: float | None = float(last_point.cci)
                tm_bars_since_flip: int | None = (
                    idx - last_flip_idx if last_flip_idx is not None else None
                )
                has_tm = True
            else:
                tm_value = None
                tm_dir = None
                tm_dist_ticks = None
                cci_20 = None
                tm_bars_since_flip = None
                has_tm = False

            volume = float(bar.volume)
            if len(vol_window) == 20:
                vol_sum -= vol_window[0]
            vol_window.append(volume)
            vol_sum += volume
            if len(vol_window) == 20:
                vol_sma20: float | None = vol_sum / 20.0
                vol_ratio: float | None = (volume / vol_sma20) if vol_sma20 > 0.0 else None
                has_vol = True
            else:
                vol_sma20 = None
                vol_ratio = None
                has_vol = False

            bar_dir: Literal["BULL", "BEAR"] = (
                "BULL" if close >= float(bar.open) else "BEAR"
            )
            self._close_times.append(source_close_utc)
            self._snapshots.append(
                BT7HTfSnapshot(
                    timeframe=self._norm_tf,
                    tm_value=tm_value,
                    tm_dir=tm_dir,
                    tm_dist_ticks=tm_dist_ticks,
                    tm_bars_since_flip=tm_bars_since_flip,
                    cci_20=cci_20,
                    atr_5=atr_5,
                    volume=volume,
                    vol_sma20=vol_sma20,
                    vol_ratio=vol_ratio,
                    bar_dir=bar_dir,
                    source_bar_close_utc=source_close_utc,
                )
            )
            self._has_tm.append(has_tm)
            self._has_vol_sma20.append(has_vol)

    def snapshot_at(self, trigger_close_utc: int) -> tuple[BT7HTfSnapshot, dict[str, Any]]:
        idx = bisect_right(self._close_times, trigger_close_utc) - 1
        flags: dict[str, Any] = {}
        if idx < 0:
            flags[f"missing_{self._norm_tf}_bars"] = True
            return _empty_tf_snapshot(self._norm_tf), flags

        source_close_utc = self._close_times[idx]
        if self._norm_tf in {"15m", "45m", "135m"} and source_close_utc < trigger_close_utc:
            flags[f"stale_{self._norm_tf}_bar"] = True
            return _empty_tf_snapshot(self._norm_tf), flags

        if self._norm_tf == "405m":
            expected_405_close = latest_closed_bucket_end_utc(
                trigger_close_utc, "405m", root_symbol=self._root_symbol
            )
            if source_close_utc < expected_405_close and has_open_session_in_range(
                source_close_utc, expected_405_close, root_symbol=self._root_symbol
            ):
                flags["stale_405m_bar"] = True
                return _empty_tf_snapshot(self._norm_tf), flags

        if not self._has_tm[idx]:
            flags[f"warmup_{self._norm_tf}_tm"] = True
        if not self._has_vol_sma20[idx]:
            flags[f"warmup_{self._norm_tf}_vol_sma20"] = True
        return self._snapshots[idx], flags


def _first_missing_405m_close_utc(
    prev_close_utc: int,
    end_utc: int,
    *,
    root_symbol: str | None,
    defective_405_ranges: Sequence[tuple[int, int]],
) -> int:
    cur = first_bucket_open_at_or_after(prev_close_utc, "405m")
    while cur < end_utc:
        b_start, b_end = bucket_bounds(cur, "405m", root_symbol=root_symbol)
        if b_end > end_utc:
            break
        if has_open_session_in_range(b_start, b_end, root_symbol=root_symbol) or (
            defective_405_ranges
            and bar_intersects_ranges(b_start, b_end, defective_405_ranges)
        ):
            return b_end
        cur = b_end
    return end_utc


def compute_bt7h_zones_with_gaps(
    bars_405m: Sequence[OHLCVBar],
    *,
    live_mode: bool,
    contract_id: str,
    root_symbol: str | None,
    defective_405_ranges: Sequence[tuple[int, int]] = (),
    horizon_405_end_utc: int | None = None,
    prefix_truncated: bool = False,
    stop_event: threading.Event | None = None,
) -> tuple[list[BT7HZone], bool]:
    """Compute canonical 405m BT_7H zones, expiring unverified active zones at gap close."""
    zones: list[BT7HZone] = []
    state: BT7HState | None = None
    prev_close_utc: int | None = None
    gap_detected = False

    def _expire_active_at(gap_close_utc: int) -> None:
        nonlocal state
        if state is None:
            return
        for active in (*state.active_highs, *state.active_lows):
            zones.append(
                replace(
                    active,
                    status="CLOSED",
                    invalidated_at_close_utc=gap_close_utc,
                )
            )
        state = None

    for bar in bars_405m:
        _check_stop(stop_event)
        if not bar.is_closed:
            continue
        _, b_end = bucket_bounds(bar.time, "405m", root_symbol=root_symbol)
        if prev_close_utc is not None:
            has_open_gap = has_open_session_in_range(
                prev_close_utc, bar.time, root_symbol=root_symbol
            )
            has_defective_gap = bool(
                defective_405_ranges
                and bar_intersects_ranges(prev_close_utc, bar.time, defective_405_ranges)
            )
            if has_open_gap or has_defective_gap:
                gap_detected = True
                gap_close = _first_missing_405m_close_utc(
                    prev_close_utc,
                    bar.time,
                    root_symbol=root_symbol,
                    defective_405_ranges=defective_405_ranges,
                )
                _expire_active_at(gap_close)

        state, closed_now = step_bt7h_state(
            state,
            bar,
            provider="topstepx",
            live_mode=live_mode,
            contract_id=contract_id,
            root_symbol=root_symbol,
            calculation_version=BT7H_CALCULATION_VERSION,
            history_truncated=gap_detected or prefix_truncated,
        )
        zones.extend(closed_now)
        prev_close_utc = b_end

    if (
        horizon_405_end_utc is not None
        and prev_close_utc is not None
        and prev_close_utc < horizon_405_end_utc
    ):
        has_trailing_open = has_open_session_in_range(
            prev_close_utc, horizon_405_end_utc, root_symbol=root_symbol
        )
        has_trailing_defective = bool(
            defective_405_ranges
            and bar_intersects_ranges(
                prev_close_utc, horizon_405_end_utc, defective_405_ranges
            )
        )
        if has_trailing_open or has_trailing_defective:
            gap_detected = True
            gap_close = _first_missing_405m_close_utc(
                prev_close_utc,
                horizon_405_end_utc,
                root_symbol=root_symbol,
                defective_405_ranges=defective_405_ranges,
            )
            _expire_active_at(gap_close)

    if state is not None:
        zones.extend(state.active_highs)
        zones.extend(state.active_lows)

    zones.sort(key=lambda z: (z.activated_at_close_utc, 0 if z.kind == "HIGH" else 1, z.zone_id))
    return zones, gap_detected


def _evaluate_historical_scan_sync(
    *,
    contract_id: str,
    root_symbol: str,
    live_mode: bool,
    start_ts: int,
    end_ts: int,
    bars_by_tf: Mapping[str, Sequence[OHLCVBar]],
    defective_405_ranges: Sequence[tuple[int, int]],
    defective_135_all_ranges: Sequence[tuple[int, int]],
    extra_flags: Mapping[str, Any],
    tick_size: float,
    updated_at_utc: int,
    prefix_truncated: bool,
    stop_event: threading.Event | None = None,
) -> tuple[list[Bt7hHistoricalEventInput], int]:
    """Pure/CPU-bound historical scan evaluation executed off the asyncio event loop."""
    bars_405m = list(bars_by_tf.get("405m", ()))
    bars_135m = list(bars_by_tf.get("135m", ()))
    bars_45m = list(bars_by_tf.get("45m", ()))
    bars_15m = list(bars_by_tf.get("15m", ()))

    if len(bars_405m) < 2 or len(bars_135m) < 2:
        return [], 0

    in_range_135m_indices = [
        idx for idx, b in enumerate(bars_135m) if start_ts <= b.time <= end_ts
    ]
    if not in_range_135m_indices:
        return [], 0

    last_target_bar = bars_135m[in_range_135m_indices[-1]]
    _, max_trigger_close_utc = bucket_bounds(
        last_target_bar.time, "135m", root_symbol=root_symbol
    )
    horizon_405_end = latest_closed_bucket_end_utc(
        max_trigger_close_utc, "405m", root_symbol=root_symbol
    )
    zones, gap_in_405m = compute_bt7h_zones_with_gaps(
        bars_405m,
        live_mode=live_mode,
        contract_id=contract_id,
        root_symbol=root_symbol,
        defective_405_ranges=defective_405_ranges,
        horizon_405_end_utc=horizon_405_end,
        prefix_truncated=prefix_truncated,
        stop_event=stop_event,
    )
    if not zones:
        return [], len(in_range_135m_indices)

    tf_indices: dict[str, _CausalTfSnapshotIndex] = {
        "15m": _CausalTfSnapshotIndex(
            tf="15m",
            bars=bars_15m,
            tick_size=tick_size,
            root_symbol=root_symbol,
            stop_event=stop_event,
        ),
        "45m": _CausalTfSnapshotIndex(
            tf="45m",
            bars=bars_45m,
            tick_size=tick_size,
            root_symbol=root_symbol,
            stop_event=stop_event,
        ),
        "135m": _CausalTfSnapshotIndex(
            tf="135m",
            bars=bars_135m,
            tick_size=tick_size,
            root_symbol=root_symbol,
            stop_event=stop_event,
        ),
        "405m": _CausalTfSnapshotIndex(
            tf="405m",
            bars=bars_405m,
            tick_size=tick_size,
            root_symbol=root_symbol,
            stop_event=stop_event,
        ),
    }

    base_flags = dict(extra_flags)
    if gap_in_405m:
        base_flags["gap_in_405m_history"] = True

    evaluated: list[Bt7hHistoricalEventInput] = []
    bars_scanned = 0

    for idx in in_range_135m_indices:
        _check_stop(stop_event)
        bars_scanned += 1
        if idx < 1:
            continue

        prev_135m = bars_135m[idx - 1]
        curr_135m = bars_135m[idx]
        if not prev_135m.is_closed or not curr_135m.is_closed:
            continue

        _, prev_close_utc = bucket_bounds(prev_135m.time, "135m", root_symbol=root_symbol)
        _, trigger_close_utc = bucket_bounds(curr_135m.time, "135m", root_symbol=root_symbol)

        if has_open_session_in_range(prev_close_utc, curr_135m.time, root_symbol=root_symbol):
            continue
        if defective_135_all_ranges and (
            bar_intersects_ranges(prev_135m.time, prev_close_utc, defective_135_all_ranges)
            or bar_intersects_ranges(curr_135m.time, trigger_close_utc, defective_135_all_ranges)
        ):
            continue

        active_highs, active_lows = eligible_bt7h_zones_for_ltf_bar(
            zones,
            bar_open_utc=curr_135m.time,
            bar_close_utc=trigger_close_utc,
        )
        break_highs, break_lows = eligible_bt7h_break_zones_for_ltf_bar(
            zones,
            prev_bar_close_utc=prev_close_utc,
            bar_open_utc=curr_135m.time,
            bar_close_utc=trigger_close_utc,
        )
        candidates: list[tuple[BT7HZone, BT7HBreakTiming | None]] = [
            *((z, None) for z in active_lows),
            *((z, None) for z in active_highs),
            *break_lows,
            *break_highs,
        ]
        if not candidates:
            continue

        curr_open = float(curr_135m.open)
        curr_high = float(curr_135m.high)
        curr_low = float(curr_135m.low)
        curr_close = float(curr_135m.close)
        candle_range = curr_high - curr_low
        body_ratio = (abs(curr_close - curr_open) / candle_range) if candle_range > 0.0 else 0.0

        tf_snap_map: dict[str, BT7HTfSnapshot] = {}
        tf_flags_merged = dict(base_flags)
        for tf in BT7H_MTF_TIMEFRAMES:
            tf_snap, tf_flags = tf_indices[tf].snapshot_at(trigger_close_utc)
            tf_snap_map[tf] = tf_snap
            tf_flags_merged.update(tf_flags)

        ny_session_bucket = classify_ny_research_session_bucket(trigger_close_utc)

        for zone, break_timing in candidates:
            case_type: BT7HCaseType | None
            if break_timing is None:
                case_type = classify_bt7h_135m_case(
                    zone,
                    prev_135m,
                    curr_135m,
                    asset_class=infer_asset_class(root_symbol, contract_id),
                )
            else:
                case_type = classify_bt7h_135m_break_case(
                    zone, prev_135m, curr_135m, break_timing=break_timing
                )
            if case_type is None:
                continue

            direction = bt7h_direction_for_case(zone.kind, case_type)
            excursions = compute_forward_excursions(
                zone_kind=zone.kind,
                curr_135m=curr_135m,
                subsequent_bars_135m=bars_135m[idx + 1 : idx + 7],
                tick_size=tick_size,
                root_symbol=root_symbol,
                defective_ranges=defective_135_all_ranges,
                direction=direction,
            )

            if zone.kind == "LOW":
                sweep_depth_ticks = max(0.0, (float(zone.mid) - curr_low) / tick_size)
                rejection_wick = max(0.0, min(curr_open, curr_close) - curr_low)
            else:
                sweep_depth_ticks = max(0.0, (curr_high - float(zone.mid)) / tick_size)
                rejection_wick = max(0.0, curr_high - max(curr_open, curr_close))
            wick_ratio = (rejection_wick / candle_range) if candle_range > 0.0 else 0.0
            zone_width_ticks = (float(zone.top) - float(zone.bot)) / tick_size

            event_flags = dict(tf_flags_merged)
            event_flags.update(excursions.quality_flags)
            if break_timing is not None:
                event_flags["break_invalidation_timing"] = (
                    "prev_405m_close"
                    if case_type == "CASE_5_POST_BREAK"
                    else "same_405m_close"
                )
                event_flags["signal_direction"] = direction
            quality_flags_json = json.dumps(
                event_flags,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )

            snapshot = BT7HMtfSnapshot(
                by_timeframe=tf_snap_map,
                zone_width_ticks=zone_width_ticks,
                sweep_depth_ticks=sweep_depth_ticks,
                wick_ratio=wick_ratio,
                body_ratio=body_ratio,
                ny_session_bucket=ny_session_bucket,
                session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
                quality_flags=event_flags,
                quality_flags_json=quality_flags_json,
            )

            event_id = compute_bt7h_event_id(
                provider="topstepx",
                live_mode=live_mode,
                contract_id=contract_id,
                calculation_version=zone.calculation_version,
                zone_id=zone.zone_id,
                bar_135m_time_utc=curr_135m.time,
            )
            evaluated.append(
                Bt7hHistoricalEventInput(
                    event_id=event_id,
                    provider="topstepx",
                    live_mode=live_mode,
                    symbol=root_symbol,
                    contract_id=contract_id,
                    calculation_version=zone.calculation_version,
                    zone=zone,
                    case_type=case_type,
                    curr_135m=curr_135m,
                    bar_135m_close_utc=trigger_close_utc,
                    snapshot=snapshot,
                    updated_at_utc=updated_at_utc,
                    mfe_1bar_ticks=excursions.mfe_1bar_ticks,
                    mae_1bar_ticks=excursions.mae_1bar_ticks,
                    horizon_1bar_complete=excursions.horizon_1bar_complete,
                    mfe_3bar_ticks=excursions.mfe_3bar_ticks,
                    mae_3bar_ticks=excursions.mae_3bar_ticks,
                    horizon_3bar_complete=excursions.horizon_3bar_complete,
                    mfe_6bar_ticks=excursions.mfe_6bar_ticks,
                    mae_6bar_ticks=excursions.mae_6bar_ticks,
                    horizon_6bar_complete=excursions.horizon_6bar_complete,
                )
            )

    return evaluated, bars_scanned


class Bt7hDatasetService:
    """Bounded async historical BT_7H scanner, zone inspector, and JSON/CSV export service."""

    def __init__(
        self,
        settings: Settings,
        *,
        parquet_store: ParquetStore,
        sqlite_store: SqliteStore,
        history_service: HistoryBackfillService | None = None,
        clock: Callable[[], int] | None = None,
        max_queued_jobs: int = _DEFAULT_MAX_QUEUED_JOBS,
        max_jobs_retained: int = _DEFAULT_MAX_JOBS_RETAINED,
        max_span_days: int = _DEFAULT_MAX_SPAN_DAYS,
        max_15m_bars: int = _DEFAULT_MAX_15M_BARS,
        max_canonical_htf_bars: int = _DEFAULT_MAX_CANONICAL_HTF_BARS,
        job_timeout_sec: float = _DEFAULT_JOB_TIMEOUT_SEC,
        zones_timeout_sec: float = _DEFAULT_ZONES_TIMEOUT_SEC,
        write_batch_size: int = _DEFAULT_WRITE_BATCH_SIZE,
        arbiter: _SharedExecutorArbiter | None = None,
    ) -> None:
        self._settings = settings
        self._parquet = parquet_store
        self._sqlite = sqlite_store
        self._history_service = history_service
        self._arbiter = arbiter
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._max_queued_jobs = max(1, int(max_queued_jobs))
        self._max_jobs_retained = max(1, int(max_jobs_retained))
        self._max_span_days = max(1, int(max_span_days))
        self._max_15m_bars = max(10, int(max_15m_bars))
        self._max_canonical_htf_bars = max(100, int(max_canonical_htf_bars))
        self._job_timeout_sec = max(0.05, float(job_timeout_sec))
        self._zones_timeout_sec = max(0.05, float(zones_timeout_sec))
        self._write_batch_size = max(1, min(int(write_batch_size), 200))

        self._jobs: dict[str, Bt7hScanJob] = {}
        self._queue: deque[str] = deque()
        self._seq = 0
        self._running = False
        self._stopping = False
        self._wakeup = asyncio.Event()
        self._dispatcher_task: asyncio.Task[None] | None = None
        self._active_exec_task: asyncio.Task[None] | None = None
        self._active_stop_event: threading.Event | None = None
        self._running_job_id: str | None = None
        self._scan_exec_lock = asyncio.Lock()
        self._zones_semaphore = asyncio.Semaphore(_DEFAULT_ZONES_MAX_CONCURRENCY)

    def _redaction_secrets(self) -> tuple[str, ...]:
        return (
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
            self._settings.telegram_bot_token,
            self._settings.telegram_chat_id,
        )

    def _redact(self, text: str) -> str:
        return redact_secrets(text, self._redaction_secrets())

    def _queued_count(self) -> int:
        return sum(
            1
            for jid in self._queue
            if (job := self._jobs.get(jid)) is not None and job.status == "QUEUED"
        )

    def _prune_terminal_jobs(self) -> None:
        if len(self._jobs) <= self._max_jobs_retained:
            return
        terminal = sorted(
            (job for job in self._jobs.values() if job.status in _TERMINAL_SCAN_STATUSES),
            key=lambda j: j.seq,
        )
        excess = len(self._jobs) - self._max_jobs_retained
        for job in terminal[:excess]:
            self._jobs.pop(job.job_id, None)

    async def start(self) -> None:
        """Start the single-worker historical scan dispatcher."""
        if self._running:
            return
        self._stopping = False
        self._running = True
        self._wakeup.clear()
        if self._dispatcher_task is None or self._dispatcher_task.done():
            self._dispatcher_task = asyncio.create_task(
                self._dispatcher_loop(),
                name="bt7h-dataset-dispatcher",
            )

    async def stop(self) -> None:
        """Stop dispatcher, interrupt and join any active scan cleanly, and clear queue."""
        self._stopping = True
        self._running = False
        if self._active_stop_event is not None:
            self._active_stop_event.set()
        self._wakeup.set()

        for jid in list(self._queue):
            queued_job = self._jobs.get(jid)
            if queued_job is not None and queued_job.status == "QUEUED":
                queued_job.status = "FAILED"
                queued_job.finished_at_utc = self._clock()
                queued_job.error = "Cancelled on service shutdown"
        self._queue.clear()

        running_job_id = self._running_job_id
        active_task = self._active_exec_task
        if active_task is not None and not active_task.done():
            active_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
                await active_task

        if running_job_id and running_job_id in self._jobs:
            job = self._jobs[running_job_id]
            if job.status == "RUNNING":
                job.status = "FAILED"
                job.finished_at_utc = self._clock()
                job.error = "Cancelled on service shutdown"

        dispatcher_task = self._dispatcher_task
        if dispatcher_task is not None and not dispatcher_task.done():
            dispatcher_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
                await dispatcher_task

        self._dispatcher_task = None
        self._active_exec_task = None
        self._active_stop_event = None
        self._running_job_id = None

    def _validate_scan_params(
        self,
        *,
        contract_id: str,
        live_mode: bool,
        start_ts: int,
        end_ts: int,
        symbol: str | None = None,
        backfill: bool = False,
    ) -> tuple[str, str, bool, int, int, bool]:
        if not isinstance(contract_id, str) or not contract_id.strip():
            raise ValueError("contract_id is required")
        clean_contract = contract_id.strip().upper()
        if not isinstance(live_mode, bool):
            raise ValueError("live_mode must be a boolean")
        if not isinstance(backfill, bool):
            raise ValueError("backfill must be a boolean")

        resolved_root = validate_root_symbol(clean_contract, symbol)
        if resolved_root is None or resolved_root not in INSTRUMENTS:
            raise ValueError(
                f"Cannot resolve supported CME instrument for contract_id {clean_contract!r}"
            )
        get_instrument_spec(resolved_root)

        safe_start = validate_query_timestamp(start_ts, "start_ts")
        safe_end = validate_query_timestamp(end_ts, "end_ts")
        if safe_start >= safe_end:
            raise ValueError(f"start_ts ({safe_start}) must be < end_ts ({safe_end})")
        max_span_sec = self._max_span_days * 86400
        if (safe_end - safe_start) > max_span_sec:
            raise ValueError(
                f"Requested scan range exceeds max allowed {self._max_span_days} days"
            )

        StorageDatasetKey("topstepx", live_mode, clean_contract, "135m")
        return clean_contract, resolved_root, live_mode, safe_start, safe_end, backfill

    def submit_scan_job(
        self,
        *,
        contract_id: str,
        live_mode: bool = False,
        start_ts: int,
        end_ts: int,
        symbol: str | None = None,
        backfill: bool = False,
    ) -> Bt7hScanJob:
        """Validate bounds, coalesce matching active jobs, and enqueue historical scan."""
        clean_contract, resolved_root, clean_live, safe_start, safe_end, clean_backfill = (
            self._validate_scan_params(
                contract_id=contract_id,
                live_mode=live_mode,
                start_ts=start_ts,
                end_ts=end_ts,
                symbol=symbol,
                backfill=backfill,
            )
        )

        # Coalesce duplicate active (QUEUED/RUNNING) jobs on the 4-field key.
        for existing in self._jobs.values():
            if existing.status not in {"QUEUED", "RUNNING"}:
                continue
            if (
                existing.contract_id == clean_contract
                and existing.live_mode == clean_live
                and existing.start_ts == safe_start
                and existing.end_ts == safe_end
            ):
                if clean_backfill and not existing.backfill:
                    existing.backfill = True
                    if existing.status == "RUNNING":
                        existing.pending_backfill_upgrade = True
                existing.coalesced_count += 1
                return existing

        if self._queued_count() >= self._max_queued_jobs:
            raise Bt7hScanQueueFullError(
                f"BT_7H historical scan queue is full (max_queued_jobs={self._max_queued_jobs})"
            )

        self._seq += 1
        job = Bt7hScanJob(
            job_id=uuid.uuid4().hex,
            seq=self._seq,
            status="QUEUED",
            contract_id=clean_contract,
            symbol=resolved_root,
            live_mode=clean_live,
            start_ts=safe_start,
            end_ts=safe_end,
            backfill=clean_backfill,
            created_at_utc=self._clock(),
        )
        self._jobs[job.job_id] = job
        self._queue.append(job.job_id)
        self._prune_terminal_jobs()
        self._wakeup.set()
        return job

    def get_scan_job(self, job_id: str) -> Bt7hScanJob:
        """Return scan job by job_id or raise Bt7hScanJobNotFoundError."""
        clean_id = job_id.strip() if isinstance(job_id, str) else ""
        job = self._jobs.get(clean_id)
        if job is None:
            raise Bt7hScanJobNotFoundError(f"BT_7H scan job {job_id!r} not found")
        return job

    def _tf_read_limit(self, tf: str) -> int:
        if tf == "15m":
            return self._max_15m_bars + 1
        if tf == "1m":
            return self._max_15m_bars * 15 + 1
        if tf == "5m":
            return self._max_15m_bars * 3 + 1
        if tf == "45m":
            return max(self._max_canonical_htf_bars * 3, self._max_15m_bars // 3 + 64) + 1
        if tf == "135m":
            return max(self._max_canonical_htf_bars, self._max_15m_bars // 9 + 64) + 1
        return self._max_canonical_htf_bars + 1

    async def _read_bounded_slice(
        self,
        key: StorageDatasetKey,
        *,
        start_ts: int,
        end_ts: int,
        limit: int,
        stop_event: threading.Event | None = None,
        deadline_monotonic: float | None = None,
    ) -> list[OHLCVBar]:
        if start_ts > end_ts:
            return []
        eff_stop = stop_event or threading.Event()
        return await _join_thread_coro(
            lambda: self._parquet.read_bars(
                key,
                start_ts=start_ts,
                end_ts=end_ts,
                include_provisional=False,
                limit=limit,
            ),
            stop_event=eff_stop,
            deadline_monotonic=deadline_monotonic,
        )

    async def _read_coverage_summary(
        self,
        key: StorageDatasetKey,
        *,
        stop_event: threading.Event | None = None,
        deadline_monotonic: float | None = None,
    ) -> tuple[list[tuple[int, int]], list[tuple[int, int]], bool]:
        eff_stop = stop_event or threading.Event()
        cov_rows = await _join_thread_coro(
            lambda: self._sqlite.get_coverage_intervals(key),
            stop_event=eff_stop,
            deadline_monotonic=deadline_monotonic,
        )
        defective = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_rows
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        complete = _coalesce_spans(
            [
                (cov.start_ts, cov.end_ts)
                for cov in cov_rows
                if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
            ]
        )
        has_truncated = any(cov.status == "TRUNCATED" for cov in cov_rows)
        return defective, complete, has_truncated

    async def _read_defective_ranges(
        self,
        key: StorageDatasetKey,
        *,
        stop_event: threading.Event | None = None,
        deadline_monotonic: float | None = None,
    ) -> tuple[list[tuple[int, int]], bool]:
        defective, _, has_truncated = await self._read_coverage_summary(
            key,
            stop_event=stop_event,
            deadline_monotonic=deadline_monotonic,
        )
        return defective, has_truncated

    @staticmethod
    def _merge_tf_bars_with_verified_sync(
        *,
        direct_bars: Sequence[OHLCVBar],
        target_tf: str,
        target_defective_ranges: Sequence[tuple[int, int]],
        target_15m_defective_ranges: Sequence[tuple[int, int]] | None = None,
        hard_target_defective_ranges: Sequence[tuple[int, int]] = (),
        pgap_target_ranges: Sequence[tuple[int, int]] = (),
        source_bars_by_tf: Mapping[str, Sequence[OHLCVBar]],
        fallback_sources: Sequence[str],
        root_symbol: str,
        horizon_close_utc: int,
        stop_event: threading.Event | None = None,
        complete_target_ranges: Sequence[tuple[int, int]] = (),
        complete_15m_ranges: Sequence[tuple[int, int]] = (),
        defective_15m_ranges: Sequence[tuple[int, int]] = (),
    ) -> tuple[list[OHLCVBar], list[tuple[int, int]], list[tuple[int, int]]]:
        coalesced_15m = _coalesce_spans(complete_15m_ranges) if complete_15m_ranges else []
        coalesced_target = (
            _coalesce_spans(complete_target_ranges) if complete_target_ranges else []
        )
        merged: dict[int, OHLCVBar] = {}
        protected_15m_times: set[int] = set()
        verified_15m_spans: list[tuple[int, int]] = []
        for src_tf in fallback_sources:
            _check_stop(stop_event)
            src_bars = source_bars_by_tf.get(src_tf)
            if not src_bars:
                continue
            eff_target_defective = (
                target_15m_defective_ranges
                if src_tf == "15m" and target_15m_defective_ranges is not None
                else target_defective_ranges
            )
            resampled = resample_complete_buckets(
                src_bars,
                source_tf=src_tf,
                target_tf=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=horizon_close_utc,
                defective_target_ranges=eff_target_defective,
            )
            _check_stop(stop_event)
            for idx, bar in enumerate(resampled):
                if idx % _FILTER_CHUNK_SIZE == 0:
                    _check_stop(stop_event)
                merged[bar.time] = bar
                if src_tf == "15m" and coalesced_15m:
                    _, b_end = bucket_bounds(bar.time, target_tf, root_symbol=root_symbol)
                    if _spans_cover(coalesced_15m, bar.time, b_end) and not (
                        defective_15m_ranges
                        and bar_intersects_ranges(bar.time, b_end, defective_15m_ranges)
                    ):
                        protected_15m_times.add(bar.time)
                        verified_15m_spans.append((bar.time, b_end))
        coalesced_verified_15m = _coalesce_spans(verified_15m_spans)
        effective_defective = (
            list(hard_target_defective_ranges)
            + _filter_unresolved_pgap_spans(
                pgap_target_ranges,
                coalesced_verified_15m,
                target_tf=target_tf,
                root_symbol=root_symbol,
            )
        )
        fallback_defective = effective_defective + (
            list(defective_15m_ranges) if "15m" in fallback_sources else []
        )
        if merged and fallback_defective:
            filtered_fallback = Bt7hDatasetService._filter_clean_closed_bars_chunked(
                list(merged.values()),
                timeframe=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=horizon_close_utc,
                defective_ranges=fallback_defective,
                stop_event=stop_event,
            )
            merged = {b.time: b for b in filtered_fallback}
        is_htf = target_tf in ("45m", "135m", "405m")
        for idx, bar in enumerate(direct_bars):
            if idx % _FILTER_CHUNK_SIZE == 0:
                _check_stop(stop_event)
            if is_htf:
                _, b_end = bucket_bounds(bar.time, target_tf, root_symbol=root_symbol)
                target_complete = _spans_cover(coalesced_target, bar.time, b_end)
                if not target_complete:
                    if bar.time in merged and bar.time in protected_15m_times:
                        continue
                    if defective_15m_ranges and bar_intersects_ranges(
                        bar.time, b_end, defective_15m_ranges
                    ):
                        continue
            merged[bar.time] = bar
        return (
            [merged[ts] for ts in sorted(merged)],
            coalesced_verified_15m,
            effective_defective,
        )

    @staticmethod
    def _merge_tf_bars_sync(
        *,
        direct_bars: Sequence[OHLCVBar],
        target_tf: str,
        target_defective_ranges: Sequence[tuple[int, int]],
        source_bars_by_tf: Mapping[str, Sequence[OHLCVBar]],
        fallback_sources: Sequence[str],
        root_symbol: str,
        horizon_close_utc: int,
        stop_event: threading.Event | None = None,
        complete_target_ranges: Sequence[tuple[int, int]] = (),
        complete_15m_ranges: Sequence[tuple[int, int]] = (),
        defective_15m_ranges: Sequence[tuple[int, int]] = (),
    ) -> list[OHLCVBar]:
        bars, _, _ = Bt7hDatasetService._merge_tf_bars_with_verified_sync(
            direct_bars=direct_bars,
            target_tf=target_tf,
            target_defective_ranges=target_defective_ranges,
            source_bars_by_tf=source_bars_by_tf,
            fallback_sources=fallback_sources,
            root_symbol=root_symbol,
            horizon_close_utc=horizon_close_utc,
            stop_event=stop_event,
            complete_target_ranges=complete_target_ranges,
            complete_15m_ranges=complete_15m_ranges,
            defective_15m_ranges=defective_15m_ranges,
        )
        return bars

    @staticmethod
    def _filter_clean_closed_bars_chunked(
        raw_bars: Sequence[OHLCVBar],
        *,
        timeframe: str,
        root_symbol: str | None,
        horizon_close_utc: int,
        defective_ranges: Sequence[tuple[int, int]] = (),
        stop_event: threading.Event | None = None,
    ) -> list[OHLCVBar]:
        clean: list[OHLCVBar] = []
        for offset in range(0, len(raw_bars), _FILTER_CHUNK_SIZE):
            _check_stop(stop_event)
            clean.extend(
                filter_clean_closed_bars(
                    raw_bars[offset : offset + _FILTER_CHUNK_SIZE],
                    timeframe=timeframe,
                    root_symbol=root_symbol,
                    horizon_close_utc=horizon_close_utc,
                    defective_ranges=defective_ranges,
                )
            )
        return clean

    async def _load_all_causal_bars(
        self,
        *,
        contract_id: str,
        live_mode: bool,
        root_symbol: str,
        horizon_close_utc: int,
        target_start_ts: int | None = None,
        target_end_ts: int | None = None,
        stop_event: threading.Event | None = None,
        deadline_monotonic: float | None = None,
    ) -> tuple[
        dict[str, list[OHLCVBar]],
        list[tuple[int, int]],
        list[tuple[int, int]],
        dict[str, Any],
        bool,
    ]:
        eff_stop = stop_event or threading.Event()
        tfs_to_read = ("1m", "5m", "15m", "45m", "135m", "405m")
        raw_by_tf: dict[str, list[OHLCVBar]] = {}
        defective_by_tf: dict[str, list[tuple[int, int]]] = {}
        complete_by_tf: dict[str, list[tuple[int, int]]] = {}
        prefix_truncated = False

        # 1. Validate target window bar limits BEFORE reading prefix/horizon or resampling (P1-003).
        pre_read_target: dict[str, list[OHLCVBar]] = {}
        if target_start_ts is not None and target_end_ts is not None:
            for check_tf, max_allowed in (
                ("15m", self._max_15m_bars),
                ("1m", self._max_15m_bars * 15),
            ):
                _check_stop(eff_stop)
                key = StorageDatasetKey("topstepx", live_mode, contract_id, check_tf)
                target_bars = await self._read_bounded_slice(
                    key,
                    start_ts=target_start_ts,
                    end_ts=target_end_ts,
                    limit=max_allowed + 1,
                    stop_event=eff_stop,
                    deadline_monotonic=deadline_monotonic,
                )
                if len(target_bars) > max_allowed:
                    raise ValueError(
                        f"Scan window contains >{max_allowed} {check_tf} bars, "
                        f"exceeding max_{check_tf}_bars={max_allowed}"
                    )
                pre_read_target[check_tf] = target_bars

        # 2 & 3. Load canonical HTF (405m/135m/45m) and LTF (15m/5m/1m) Parquet slices
        # concurrently across timeframes so bounded-timeout scans reach Step 4 promptly.
        async def _load_htf_raw(tf: str) -> tuple[str, list[OHLCVBar], bool]:
            _check_stop(eff_stop)
            key = StorageDatasetKey("topstepx", live_mode, contract_id, tf)
            read_limit = self._tf_read_limit(tf)
            cap = read_limit - 1
            bars = await self._read_bounded_slice(
                key,
                start_ts=DEFAULT_MIN_BAR_TIMESTAMP,
                end_ts=horizon_close_utc,
                limit=read_limit,
                stop_event=eff_stop,
                deadline_monotonic=deadline_monotonic,
            )
            truncated = False
            if len(bars) > cap:
                bars = bars[-cap:]
                truncated = True
            return tf, bars, truncated

        async def _load_ltf_raw(tf: str) -> tuple[str, list[OHLCVBar], bool]:
            _check_stop(eff_stop)
            key = StorageDatasetKey("topstepx", live_mode, contract_id, tf)
            read_limit = self._tf_read_limit(tf)
            cap = read_limit - 1
            bars = await self._read_bounded_slice(
                key,
                start_ts=DEFAULT_MIN_BAR_TIMESTAMP,
                end_ts=horizon_close_utc,
                limit=read_limit,
                stop_event=eff_stop,
                deadline_monotonic=deadline_monotonic,
            )
            if len(bars) <= cap:
                return tf, bars, False
            if target_start_ts is not None and target_end_ts is not None:
                target_bars = (
                    pre_read_target[tf]
                    if tf in pre_read_target
                    else await self._read_bounded_slice(
                        key,
                        start_ts=target_start_ts,
                        end_ts=target_end_ts,
                        limit=read_limit,
                        stop_event=eff_stop,
                        deadline_monotonic=deadline_monotonic,
                    )
                )
                horizon_bars, prefix_bars = await asyncio.gather(
                    self._read_bounded_slice(
                        key,
                        start_ts=target_end_ts + 1,
                        end_ts=horizon_close_utc,
                        limit=read_limit,
                        stop_event=eff_stop,
                        deadline_monotonic=deadline_monotonic,
                    )
                    if horizon_close_utc > target_end_ts
                    else asyncio.sleep(0, result=[]),
                    self._read_bounded_slice(
                        key,
                        start_ts=DEFAULT_MIN_BAR_TIMESTAMP,
                        end_ts=target_start_ts - 1,
                        limit=read_limit,
                        stop_event=eff_stop,
                        deadline_monotonic=deadline_monotonic,
                    )
                    if target_start_ts > DEFAULT_MIN_BAR_TIMESTAMP
                    else asyncio.sleep(0, result=[]),
                )
                rem_after_target = max(0, cap - len(target_bars))
                if len(horizon_bars) > rem_after_target:
                    horizon_bars = horizon_bars[:rem_after_target]
                rem_prefix = max(0, cap - len(target_bars) - len(horizon_bars))
                if len(prefix_bars) > rem_prefix:
                    prefix_bars = prefix_bars[-rem_prefix:] if rem_prefix > 0 else []
                return tf, [*prefix_bars, *target_bars, *horizon_bars], True
            return tf, bars[-cap:], True

        async def _load_all_parquet_raw() -> list[tuple[str, list[OHLCVBar], bool]]:
            return list(
                await asyncio.gather(
                    *(_load_htf_raw(tf) for tf in ("405m", "135m", "45m")),
                    *(_load_ltf_raw(tf) for tf in ("15m", "5m", "1m")),
                )
            )

        loaded_raw = await _run_cancellable_coro(
            _load_all_parquet_raw,
            stop_event=eff_stop,
            deadline_monotonic=deadline_monotonic,
        )
        for tf, bars, truncated in loaded_raw:
            raw_by_tf[tf] = bars
            if truncated:
                prefix_truncated = True

        # 4. Read all 6 coverage keys in ONE atomic SQLite WAL snapshot AFTER Parquet reads.
        all_keys = [
            StorageDatasetKey("topstepx", live_mode, contract_id, tf)
            for tf in tfs_to_read
        ]
        cov_batch = await _join_thread_coro(
            lambda: self._sqlite.get_coverage_intervals_batch(all_keys),
            stop_event=eff_stop,
            deadline_monotonic=deadline_monotonic,
        )
        hard_defective_by_tf: dict[str, list[tuple[int, int]]] = {}
        pgap_by_tf: dict[str, list[tuple[int, int]]] = {}
        for tf in tfs_to_read:
            key = StorageDatasetKey("topstepx", live_mode, contract_id, tf)
            cov_rows = cov_batch[key]
            hard = [
                (cov.start_ts, cov.end_ts)
                for cov in cov_rows
                if cov.status in ("CORRUPTED", "TRUNCATED")
            ]
            pgap = [
                (cov.start_ts, cov.end_ts)
                for cov in cov_rows
                if cov.status == "PROVIDER_GAP"
            ]
            hard_defective_by_tf[tf] = hard
            pgap_by_tf[tf] = pgap
            defective_by_tf[tf] = hard + pgap
            complete_by_tf[tf] = _coalesce_spans(
                [
                    (cov.start_ts, cov.end_ts)
                    for cov in cov_rows
                    if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
                ]
            )
            if tf == "405m" and any(cov.status == "TRUNCATED" for cov in cov_rows):
                prefix_truncated = True

        def _filter_and_merge_sync() -> tuple[
            dict[str, list[OHLCVBar]],
            dict[str, list[tuple[int, int]]],
            dict[str, list[tuple[int, int]]],
        ]:
            clean_by_tf: dict[str, list[OHLCVBar]] = {}
            for tf in tfs_to_read:
                clean_by_tf[tf] = self._filter_clean_closed_bars_chunked(
                    raw_by_tf[tf],
                    timeframe=tf,
                    root_symbol=root_symbol,
                    horizon_close_utc=horizon_close_utc,
                    defective_ranges=defective_by_tf[tf],
                    stop_event=eff_stop,
                )

            merged_out: dict[str, list[OHLCVBar]] = {
                "15m": self._merge_tf_bars_sync(
                    direct_bars=clean_by_tf["15m"],
                    target_tf="15m",
                    target_defective_ranges=defective_by_tf["15m"],
                    source_bars_by_tf=clean_by_tf,
                    fallback_sources=("1m", "5m"),
                    root_symbol=root_symbol,
                    horizon_close_utc=horizon_close_utc,
                    stop_event=eff_stop,
                )
            }
            verified_15m_spans: dict[str, list[tuple[int, int]]] = {}
            effective_defective_by_tf: dict[str, list[tuple[int, int]]] = {}
            for tf in ("45m", "135m", "405m"):
                effective_15m_target_defective = (
                    hard_defective_by_tf[tf]
                    + _filter_unresolved_pgap_spans(
                        pgap_by_tf[tf],
                        complete_by_tf["15m"],
                        target_tf=tf,
                        root_symbol=root_symbol,
                    )
                )
                merged_bars, verified_spans, effective_defective = (
                    self._merge_tf_bars_with_verified_sync(
                        direct_bars=clean_by_tf[tf],
                        target_tf=tf,
                        target_defective_ranges=defective_by_tf[tf],
                        target_15m_defective_ranges=effective_15m_target_defective,
                        hard_target_defective_ranges=hard_defective_by_tf[tf],
                        pgap_target_ranges=pgap_by_tf[tf],
                        source_bars_by_tf=clean_by_tf,
                        fallback_sources=("1m", "5m", "15m"),
                        root_symbol=root_symbol,
                        horizon_close_utc=horizon_close_utc,
                        stop_event=eff_stop,
                        complete_target_ranges=complete_by_tf[tf],
                        complete_15m_ranges=complete_by_tf["15m"],
                        defective_15m_ranges=defective_by_tf["15m"],
                    )
                )
                merged_out[tf] = merged_bars
                verified_15m_spans[tf] = verified_spans
                effective_defective_by_tf[tf] = effective_defective

            return merged_out, verified_15m_spans, effective_defective_by_tf

        with with_offload_class(PriorityClass.P2):
            merged_by_tf, verified_15m_spans, effective_defective_by_tf = (
                await _run_cancellable_thread(
                    _filter_and_merge_sync,
                    stop_event=eff_stop,
                    deadline_monotonic=deadline_monotonic,
                    arbiter=self._arbiter,
                )
            )

        flags: dict[str, Any] = {}
        for tf in ("405m", "135m", "45m"):
            if effective_defective_by_tf[tf]:
                flags[f"defective_{tf}_coverage"] = True
        if defective_by_tf["15m"]:
            flags["defective_15m_coverage"] = True

        defective_135_all: list[tuple[int, int]] = []
        for tf in ("135m", "15m", "5m", "1m"):
            defective_135_all.extend(hard_defective_by_tf[tf])
        defective_135_all.extend(pgap_by_tf["15m"])
        for tf in ("135m", "5m", "1m"):
            defective_135_all.extend(
                _filter_unresolved_pgap_spans(
                    pgap_by_tf[tf],
                    verified_15m_spans["135m"],
                    target_tf="135m",
                    root_symbol=root_symbol,
                )
            )
        for src_tf in ("1m", "5m"):
            src_effective = hard_defective_by_tf[src_tf] + _filter_unresolved_pgap_spans(
                pgap_by_tf[src_tf],
                verified_15m_spans["135m"],
                target_tf="135m",
                root_symbol=root_symbol,
            )
            if src_effective:
                flags[f"defective_{src_tf}_source_coverage"] = True

        return (
            merged_by_tf,
            effective_defective_by_tf["405m"],
            defective_135_all,
            flags,
            prefix_truncated,
        )

    async def _run_scan_pipeline(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        start_ts: int,
        end_ts: int,
        backfill: bool,
        stop_event: threading.Event | None = None,
        deadline_monotonic: float | None = None,
    ) -> tuple[int, Bt7hHistoricalBatchResult, int]:
        eff_stop = stop_event or threading.Event()
        loop = asyncio.get_running_loop()
        eff_deadline = (
            deadline_monotonic
            if deadline_monotonic is not None
            else loop.time() + self._job_timeout_sec
        )

        now_utc = self._clock()
        closed_135_horizon = latest_closed_bucket_end_utc(
            now_utc, "135m", root_symbol=root_symbol
        )
        max_horizon_end = min(
            closed_135_horizon,
            end_ts + _DEFAULT_HORIZON_LOOKAHEAD_SEC,
        )
        if max_horizon_end < start_ts:
            max_horizon_end = min(now_utc, end_ts + _DEFAULT_HORIZON_LOOKAHEAD_SEC)

        backfill_truncated = False
        if backfill:
            history_svc = self._history_service
            if history_svc is None:
                raise RuntimeError("HistoryBackfillService is not configured for backfill=True")
            backfill_end = max(end_ts, max_horizon_end)
            sync_fn = history_svc.sync_and_read_bars
            sync_params = inspect.signature(sync_fn).parameters
            accepts_stop = "stop_event" in sync_params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sync_params.values()
            )
            sync_kwargs: dict[str, Any] = {
                "contract_id": contract_id,
                "live": live_mode,
                "timeframe": "15m",
                "start_ts": DEFAULT_MIN_BAR_TIMESTAMP,
                "end_ts": backfill_end,
                "include_partial": False,
                "root_symbol": root_symbol,
                "now_utc": now_utc,
                "allow_upstream": True,
            }
            if accepts_stop:
                sync_kwargs["stop_event"] = eff_stop
            backfill_res = await _run_cancellable_coro(
                lambda: sync_fn(**sync_kwargs),
                stop_event=eff_stop,
                deadline_monotonic=eff_deadline,
            )
            if bool(getattr(backfill_res, "truncated", False)):
                backfill_truncated = True

        merged_by_tf, defective_405, defective_135_all, flags, prefix_truncated = (
            await self._load_all_causal_bars(
                contract_id=contract_id,
                live_mode=live_mode,
                root_symbol=root_symbol,
                horizon_close_utc=max_horizon_end,
                target_start_ts=start_ts,
                target_end_ts=end_ts,
                stop_event=eff_stop,
                deadline_monotonic=eff_deadline,
            )
        )
        if backfill_truncated:
            prefix_truncated = True

        bars_405m = merged_by_tf["405m"]
        start_405_bucket = bucket_open_utc(start_ts, "405m")
        prior_405_count = sum(1 for b in bars_405m if b.time < start_ts)
        if (
            not bars_405m
            or bars_405m[0].time >= start_405_bucket
            or prior_405_count < _MIN_CANONICAL_PREFIX_405M_BARS
        ):
            prefix_truncated = True

        if prefix_truncated:
            flags["prefix_truncated"] = True

        tick_size = get_instrument_spec(root_symbol).tick_size
        with with_offload_class(PriorityClass.P2):
            evaluated, bars_scanned = await _run_cancellable_thread(
                lambda: _evaluate_historical_scan_sync(
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    bars_by_tf=merged_by_tf,
                    defective_405_ranges=defective_405,
                    defective_135_all_ranges=defective_135_all,
                    extra_flags=flags,
                    tick_size=tick_size,
                    updated_at_utc=now_utc,
                    prefix_truncated=prefix_truncated,
                    stop_event=eff_stop,
                ),
                stop_event=eff_stop,
                deadline_monotonic=eff_deadline,
                arbiter=self._arbiter,
            )

        total_inserted = 0
        total_updated = 0
        for offset in range(0, len(evaluated), self._write_batch_size):
            if self._stopping or eff_stop.is_set():
                break
            chunk = evaluated[offset : offset + self._write_batch_size]
            res = await _join_thread_coro(
                lambda chunk=chunk: self._sqlite.upsert_bt7h_historical_events_batch(
                    chunk,
                    stop_event=eff_stop,
                ),
                stop_event=eff_stop,
                deadline_monotonic=eff_deadline,
            )
            total_inserted += res.inserted
            total_updated += res.updated

        batch_summary = Bt7hHistoricalBatchResult(
            inserted=total_inserted,
            updated=total_updated,
            total=total_inserted + total_updated,
        )
        return len(evaluated), batch_summary, bars_scanned

    async def scan_historical(
        self,
        *,
        contract_id: str,
        live_mode: bool = False,
        start_ts: int,
        end_ts: int,
        symbol: str | None = None,
        backfill: bool = False,
    ) -> dict[str, Any]:
        """Run a bounded historical scan directly and return summary counters."""
        clean_contract, resolved_root, clean_live, safe_start, safe_end, clean_backfill = (
            self._validate_scan_params(
                contract_id=contract_id,
                live_mode=live_mode,
                start_ts=start_ts,
                end_ts=end_ts,
                symbol=symbol,
                backfill=backfill,
            )
        )
        stop_event = threading.Event()
        async with self._scan_exec_lock:
            deadline = asyncio.get_running_loop().time() + self._job_timeout_sec
            detected, batch_res, bars_scanned = await self._run_scan_pipeline(
                contract_id=clean_contract,
                root_symbol=resolved_root,
                live_mode=clean_live,
                start_ts=safe_start,
                end_ts=safe_end,
                backfill=clean_backfill,
                stop_event=stop_event,
                deadline_monotonic=deadline,
            )
        return {
            "contract_id": clean_contract,
            "symbol": resolved_root,
            "live_mode": clean_live,
            "start_ts": safe_start,
            "end_ts": safe_end,
            "backfill": clean_backfill,
            "bars_135m_scanned": bars_scanned,
            "events_detected": detected,
            "events_inserted": batch_res.inserted,
            "events_updated": batch_res.updated,
        }

    async def _execute_job(self, job: Bt7hScanJob) -> None:
        stop_event = threading.Event()
        self._active_stop_event = stop_event
        try:
            async with self._scan_exec_lock:
                deadline = asyncio.get_running_loop().time() + self._job_timeout_sec
                total_inserted = 0
                total_updated = 0
                while True:
                    run_backfill = bool(job.backfill)
                    job.pending_backfill_upgrade = False
                    detected, batch_res, bars_scanned = await self._run_scan_pipeline(
                        contract_id=job.contract_id,
                        root_symbol=job.symbol,
                        live_mode=job.live_mode,
                        start_ts=job.start_ts,
                        end_ts=job.end_ts,
                        backfill=run_backfill,
                        stop_event=stop_event,
                        deadline_monotonic=deadline,
                    )
                    total_inserted += batch_res.inserted
                    total_updated += batch_res.updated
                    if (
                        not job.pending_backfill_upgrade
                        or self._stopping
                        or stop_event.is_set()
                        or job.status != "RUNNING"
                    ):
                        break
                    job.backfill = True
            if job.status != "RUNNING":
                return
            job.events_detected = detected
            job.events_inserted = total_inserted
            job.events_updated = total_updated
            job.bars_135m_scanned = bars_scanned
            job.status = "COMPLETED"
            job.finished_at_utc = self._clock()
        except TimeoutError:
            stop_event.set()
            if job.status == "RUNNING":
                job.status = "FAILED"
                job.finished_at_utc = self._clock()
                job.error = f"Historical scan timed out after {self._job_timeout_sec:g}s"
                logger.warning("BT_7H scan job %s timed out", job.job_id)
        except asyncio.CancelledError:
            stop_event.set()
            raise
        except Exception as exc:
            stop_event.set()
            if job.status == "RUNNING":
                job.status = "FAILED"
                job.finished_at_utc = self._clock()
                job.error = self._redact(str(exc) or type(exc).__name__)
                logger.warning("BT_7H scan job %s failed: %s", job.job_id, job.error)
        finally:
            if self._active_stop_event is stop_event:
                self._active_stop_event = None

    async def _dispatcher_loop(self) -> None:
        while self._running:
            next_job: Bt7hScanJob | None = None
            while self._queue:
                cand_id = self._queue.popleft()
                cand = self._jobs.get(cand_id)
                if cand is not None and cand.status == "QUEUED":
                    next_job = cand
                    break

            if next_job is None:
                self._wakeup.clear()
                if not self._running:
                    break
                if self._queue:
                    continue
                await self._wakeup.wait()
                continue

            next_job.status = "RUNNING"
            next_job.started_at_utc = self._clock()
            self._running_job_id = next_job.job_id
            exec_task = asyncio.create_task(
                self._execute_job(next_job),
                name=f"bt7h-scan-{next_job.job_id[:8]}",
            )
            self._active_exec_task = exec_task
            try:
                await exec_task
            except asyncio.CancelledError:
                if not self._running:
                    raise
            finally:
                if self._active_exec_task is exec_task:
                    self._active_exec_task = None
                if self._running_job_id == next_job.job_id:
                    self._running_job_id = None
                self._prune_terminal_jobs()

    async def get_zones(
        self,
        *,
        contract_id: str,
        live_mode: bool = False,
        symbol: str | None = None,
        as_of_ts: int | None = None,
        status_filter: str | None = None,
    ) -> dict[str, Any]:
        """Compute canonical 405m BT_7H zones from clean closed prefix up to as_of_ts."""
        if not isinstance(contract_id, str) or not contract_id.strip():
            raise ValueError("contract_id is required")
        clean_contract = contract_id.strip().upper()
        if not isinstance(live_mode, bool):
            raise ValueError("live_mode must be a boolean")
        StorageDatasetKey("topstepx", live_mode, clean_contract, "405m")

        resolved_root = validate_root_symbol(clean_contract, symbol)
        if resolved_root is None or resolved_root not in INSTRUMENTS:
            raise ValueError(
                f"Cannot resolve supported CME instrument for contract_id {clean_contract!r}"
            )
        get_instrument_spec(resolved_root)

        eff_as_of = (
            validate_query_timestamp(as_of_ts, "as_of_ts")
            if as_of_ts is not None
            else self._clock()
        )
        eff_status: str | None = None
        if status_filter is not None and str(status_filter).strip():
            eff_status = str(status_filter).strip().upper()
            if eff_status not in {"ACTIVE", "CLOSED"}:
                raise ValueError(f"Unsupported zone status filter: {status_filter!r}")

        horizon_405_end = latest_closed_bucket_end_utc(
            eff_as_of, "405m", root_symbol=resolved_root
        )
        deadline = asyncio.get_running_loop().time() + self._zones_timeout_sec
        stop_event = threading.Event()
        async with self._zones_semaphore:
            merged_by_tf, defective_405, _, flags, prefix_truncated = (
                await self._load_all_causal_bars(
                    contract_id=clean_contract,
                    live_mode=live_mode,
                    root_symbol=resolved_root,
                    horizon_close_utc=horizon_405_end,
                    stop_event=stop_event,
                    deadline_monotonic=deadline,
                )
            )
            if prefix_truncated:
                flags["prefix_truncated"] = True

            with with_offload_class(PriorityClass.P2):
                zones, gap_detected = await _run_cancellable_thread(
                    lambda: compute_bt7h_zones_with_gaps(
                        merged_by_tf["405m"],
                        live_mode=live_mode,
                        contract_id=clean_contract,
                        root_symbol=resolved_root,
                        defective_405_ranges=defective_405,
                        horizon_405_end_utc=horizon_405_end,
                        prefix_truncated=prefix_truncated,
                        stop_event=stop_event,
                    ),
                    stop_event=stop_event,
                    deadline_monotonic=deadline,
                    arbiter=self._arbiter,
                )
        if eff_status is not None:
            zones = [z for z in zones if z.status == eff_status]

        serialized = [serialize_bt7h_zone(z) for z in zones]
        return {
            "contract_id": clean_contract,
            "symbol": resolved_root,
            "live_mode": live_mode,
            "as_of_ts": eff_as_of,
            "calculation_version": BT7H_CALCULATION_VERSION,
            "gap_detected": gap_detected,
            "quality_flags": flags,
            "zones": serialized,
            "count": len(serialized),
        }

    async def query_events(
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
        """Query bt7h_signal_events with filters and pagination."""
        return await self._sqlite.query_bt7h_signal_events(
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
        )

    async def export_events(
        self,
        *,
        export_format: str = "json",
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
        limit: int = BT7H_EXPORT_MAX_LIMIT,
        offset: int = 0,
    ) -> tuple[str | dict[str, Any], Bt7hSignalEventPage]:
        """Export bounded BT_7H signal events as formula-safe CSV or JSON payload."""
        norm_fmt = export_format.strip().lower()
        if norm_fmt not in {"json", "csv"}:
            raise ValueError(f"Unsupported export format: {export_format!r}")
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError("limit must be an integer")
        if limit < 1 or limit > BT7H_EXPORT_MAX_LIMIT:
            raise ValueError(f"limit must be within [1, {BT7H_EXPORT_MAX_LIMIT}]")

        page = await self.query_events(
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
        )
        if norm_fmt == "csv":
            return format_bt7h_events_csv(page.items), page
        return {
            "items": [serialize_bt7h_event_record(item) for item in page.items],
            "count": len(page.items),
            "total_count": page.total_count,
            "limit": page.limit,
            "offset": page.offset,
            "has_more": page.has_more,
        }, page

    async def export_events_csv(self, **kwargs: Any) -> tuple[str, Bt7hSignalEventPage]:
        """Convenience wrapper returning (csv_text, page)."""
        payload, page = await self.export_events(export_format="csv", **kwargs)
        if not isinstance(payload, str):
            raise TypeError("Expected CSV string payload")
        return payload, page

    async def export_events_json(self, **kwargs: Any) -> tuple[dict[str, Any], Bt7hSignalEventPage]:
        """Convenience wrapper returning (json_dict, page)."""
        payload, page = await self.export_events(export_format="json", **kwargs)
        if not isinstance(payload, dict):
            raise TypeError("Expected JSON dict payload")
        return payload, page
