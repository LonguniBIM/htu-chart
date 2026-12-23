"""Windows-safe locked atomic ParquetStore and CME-aligned resampling (F02, F04, F05, R05)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from app.engine.instruments import StorageDatasetKey, validate_root_symbol
from app.engine.ohlcv import (
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    OHLCVBar,
    ValidationResult,
    validate_ohlcv_bar,
)
from app.engine.session_calendar import (
    HolidaySpec,
    assign_bucket_open_utc,
    bucket_bounds,
    bucket_open_utc,
    is_bar_closed,
    normalize_timeframe,
    timeframe_seconds,
)
from app.storage.executor_arbiter import PriorityClass, _SharedExecutorArbiter, run_in_arbiter
from app.storage.publication import ScopedStamp, _StoragePublicationCoordinator

if TYPE_CHECKING:
    from app.storage.sqlite_store import SqliteStore

_T = TypeVar("_T")

PARQUET_ARROW_SCHEMA = pa.schema(
    [
        pa.field("time", pa.int64()),
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.float64()),
        pa.field("is_closed", pa.bool_()),
    ]
)

_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "time": pl.Int64(),
    "open": pl.Float64(),
    "high": pl.Float64(),
    "low": pl.Float64(),
    "close": pl.Float64(),
    "volume": pl.Float64(),
    "is_closed": pl.Boolean(),
}


@dataclass(frozen=True)
class UpsertResult:
    """Result summary from ParquetStore.upsert_bars()."""

    key: StorageDatasetKey
    written_rows: int
    accepted_count: int
    rejected: list[ValidationResult]
    min_bar_time: int | None
    max_bar_time: int | None
    last_closed_bar_time: int | None
    preserved_existing_closed_times: tuple[int, ...] = ()


@dataclass(frozen=True)
class ResampleIssue:
    """Post-resample OHLCV validation issue (for example Float64 volume overflow)."""

    bar_time: int
    interval_start: int
    interval_end: int
    issue_code: str
    detail: str
    raw_payload: str


@dataclass(frozen=True)
class ResampleResult:
    """Resampled OHLCV bars paired with any quarantined post-resample issues."""

    bars: list[OHLCVBar]
    issues: list[ResampleIssue]


def _json_safe_value(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value


def validate_resample_path(source_tf: str, target_tf: str) -> tuple[str, str]:
    """Validate and return normalized (source_tf, target_tf) for coarsening."""
    src = normalize_timeframe(source_tf)
    dst = normalize_timeframe(target_tf)
    if dst == src or dst == "1d":
        return src, dst
    if src == "1d":
        raise ValueError(f"Cannot resample from {src!r} to finer timeframe {dst!r}")
    src_sec = timeframe_seconds(src)
    dst_sec = timeframe_seconds(dst)
    if dst_sec < src_sec or dst_sec % src_sec != 0:
        raise ValueError(f"Cannot resample from {src!r} ({src_sec}s) to {dst!r} ({dst_sec}s)")
    return src, dst


def _strip_win_extended_prefix(path: Path) -> Path:
    if os.name == "nt":
        raw = str(path)
        if raw.startswith("\\\\?\\UNC\\"):
            return Path("\\\\" + raw[8:])
        if raw.startswith("\\\\?\\"):
            return Path(raw[4:])
    return path


def _atomic_replace_with_retry(src: Path, dst: Path) -> None:
    attempts = 5 if os.name == "nt" else 1
    for attempt in range(attempts):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt + 1 >= attempts:
                raise
            time.sleep(0.02 * (attempt + 1))


def _verify_arrow_metadata(table: pa.Table, key: StorageDatasetKey) -> str | None:
    meta = table.schema.metadata or {}
    expected = {
        b"topstep_provider": key.provider.encode("utf-8"),
        b"topstep_live_mode": key.mode_label.encode("utf-8"),
        b"topstep_contract_id": key.contract_id.encode("utf-8"),
        b"topstep_timeframe": key.timeframe.encode("utf-8"),
    }
    for meta_key, expected_val in expected.items():
        if meta_key in meta and meta[meta_key] != expected_val:
            raise ValueError(
                f"Parquet metadata mismatch for {meta_key.decode('utf-8')}: "
                f"expected {expected_val.decode('utf-8')!r}, got {meta[meta_key]!r}"
            )
    raw_root = meta.get(b"topstep_root_symbol")
    if raw_root:
        decoded = raw_root.decode("utf-8").strip()
        return decoded or None
    return None


def _df_to_bars(df: pl.DataFrame) -> list[OHLCVBar]:
    if df.is_empty():
        return []
    return [
        OHLCVBar(
            time=int(row["time"]),
            open=float(row["open"]),
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            volume=float(row["volume"]),
            is_closed=bool(row["is_closed"]),
        )
        for row in df.iter_rows(named=True)
    ]


def _subtract_time_spans(
    spans: Sequence[tuple[int, int]],
    exclusions: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract half-open [start, end) exclusion intervals from span list."""
    result: list[tuple[int, int]] = [(int(s), int(e)) for s, e in spans if int(e) > int(s)]
    for ex_s, ex_e in exclusions:
        if ex_e <= ex_s:
            continue
        next_res: list[tuple[int, int]] = []
        for s, e in result:
            if ex_e <= s or ex_s >= e:
                next_res.append((s, e))
                continue
            if s < ex_s:
                next_res.append((s, ex_s))
            if ex_e < e:
                next_res.append((ex_e, e))
        result = next_res
    return result


class ParquetStore:
    """Per-dataset locked, Windows-safe atomic Parquet cache and CME resampler."""

    def __init__(
        self,
        data_dir: Path,
        *,
        sqlite_store: SqliteStore | None = None,
        coordinator: _StoragePublicationCoordinator | None = None,
        arbiter: _SharedExecutorArbiter | None = None,
        mutation_blocked_provider: Callable[[], bool] | None = None,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._parquet_root = (self._data_dir / "parquet").resolve()
        self._sqlite_store = sqlite_store
        self._coordinator = (
            coordinator
            or (sqlite_store._coordinator if sqlite_store is not None else None)
            or _StoragePublicationCoordinator()
        )
        self._arbiter = arbiter
        self._mutation_blocked_provider = mutation_blocked_provider
        self._locks: dict[str, asyncio.Lock] = {}
        self._thread_locks: dict[str, threading.RLock] = {}
        self._active_replaced_flag_by_key: dict[str, list[bool]] = {}
        self._locks_guard = threading.Lock()

    def set_mutation_blocked_provider(self, provider: Callable[[], bool] | None) -> None:
        """Configure a predicate blocking Parquet mutations when storage fence is unsafe."""
        self._mutation_blocked_provider = provider

    def _require_mutations_allowed(self) -> None:
        if self._mutation_blocked_provider is not None and self._mutation_blocked_provider():
            raise RuntimeError(
                "Parquet mutations blocked: storage is unhealthy or clean-shutdown marker "
                "invalidation failed"
            )

    def _path_lock_key(self, key: StorageDatasetKey) -> str:
        return os.path.normcase(str(self.resolve_path(key)))

    def _get_lock(self, key: StorageDatasetKey) -> asyncio.Lock:
        lock_key = self._path_lock_key(key)
        with self._locks_guard:
            lock = self._locks.get(lock_key)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[lock_key] = lock
            return lock

    def _get_thread_lock(self, key: StorageDatasetKey) -> threading.RLock:
        lock_key = self._path_lock_key(key)
        with self._locks_guard:
            lock = self._thread_locks.get(lock_key)
            if lock is None:
                lock = threading.RLock()
                self._thread_locks[lock_key] = lock
            return lock

    async def _run_locked(
        self,
        key: StorageDatasetKey,
        work: Callable[[], Awaitable[_T]],
        *,
        shield_cancellation: bool = True,
    ) -> _T:
        async with self._get_lock(key):
            if not shield_cancellation:
                return await work()
            task = asyncio.create_task(work())
            cancelled_exc: asyncio.CancelledError | None = None
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError as exc:
                    if cancelled_exc is None:
                        cancelled_exc = exc
                except BaseException:
                    if cancelled_exc is not None:
                        break
                    raise
            if cancelled_exc is not None:
                if not task.cancelled():
                    _ = task.exception()
                raise cancelled_exc
            return task.result()

    def resolve_path(self, key: StorageDatasetKey) -> Path:
        """Resolve and path-traversal-verify the target Parquet file path."""
        root = _strip_win_extended_prefix(self._parquet_root.resolve())
        target = _strip_win_extended_prefix((root / key.relative_parquet_path()).resolve())
        if not target.is_relative_to(root):
            raise ValueError(f"Resolved Parquet path escapes root: {target}")
        return target

    def _read_table_sync(
        self, target: Path, key: StorageDatasetKey
    ) -> tuple[pl.DataFrame, str | None]:
        table = pq.read_table(target)
        existing_root = _verify_arrow_metadata(table, key)
        if table.num_rows == 0:
            return pl.DataFrame(schema=_POLARS_SCHEMA), existing_root
        df = pl.from_arrow(table)
        if not isinstance(df, pl.DataFrame):
            raise TypeError(f"Expected Polars DataFrame from Arrow table, got {type(df).__name__}")
        return df.cast(_POLARS_SCHEMA), existing_root

    def _upsert_locked_sync(
        self,
        target: Path,
        key: StorageDatasetKey,
        valid_bars: list[OHLCVBar],
        root_symbol: str | None,
        *,
        preserve_existing_closed: bool,
        replaced_flag: list[bool] | None = None,
        fence_guard: Callable[[], bool] | None = None,
        aborted_flag: list[bool] | None = None,
    ) -> tuple[int, int | None, int | None, int | None, str | None, tuple[int, ...]]:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock, self._get_thread_lock(key):
            existing_df = pl.DataFrame(schema=_POLARS_SCHEMA)
            existing_root: str | None = None
            if target.exists():
                existing_df, existing_root = self._read_table_sync(target, key)

            eff_root = validate_root_symbol(
                key.contract_id,
                root_symbol,
                stored_root_symbol=existing_root,
            )

            preserved: tuple[int, ...] = ()
            eff_bars = valid_bars
            if preserve_existing_closed and not existing_df.is_empty() and valid_bars:
                existing_closed_times = set(
                    existing_df.filter(pl.col("is_closed"))["time"].to_list()
                )
                if existing_closed_times:
                    preserved = tuple(
                        sorted({b.time for b in valid_bars if b.time in existing_closed_times})
                    )
                    if preserved:
                        preserved_set = set(preserved)
                        eff_bars = [b for b in valid_bars if b.time not in preserved_set]

            if not eff_bars:
                if existing_df.is_empty():
                    return 0, None, None, None, eff_root, preserved
                min_t = int(existing_df["time"].min())
                max_t = int(existing_df["time"].max())
                closed_df = existing_df.filter(pl.col("is_closed"))
                last_closed = int(closed_df["time"].max()) if not closed_df.is_empty() else None
                return existing_df.height, min_t, max_t, last_closed, eff_root, preserved

            incoming_df = pl.DataFrame(
                {
                    "time": [b.time for b in eff_bars],
                    "open": [b.open for b in eff_bars],
                    "high": [b.high for b in eff_bars],
                    "low": [b.low for b in eff_bars],
                    "close": [b.close for b in eff_bars],
                    "volume": [b.volume for b in eff_bars],
                    "is_closed": [b.is_closed for b in eff_bars],
                },
                schema=_POLARS_SCHEMA,
            ).with_columns(
                pl.col("is_closed").cast(pl.Int8).alias("_closed_rank"),
                pl.arange(1, len(eff_bars) + 1, dtype=pl.Int64).alias("_source_order"),
            )

            if existing_df.is_empty():
                combined = incoming_df
            else:
                existing_tagged = existing_df.with_columns(
                    pl.col("is_closed").cast(pl.Int8).alias("_closed_rank"),
                    pl.lit(0, dtype=pl.Int64).alias("_source_order"),
                )
                combined = pl.concat([existing_tagged, incoming_df], how="vertical")

            merged = (
                combined.sort(["time", "_closed_rank", "_source_order"])
                .unique(subset=["time"], keep="last")
                .drop(["_closed_rank", "_source_order"])
                .sort("time")
            )

            arrow_table = merged.to_arrow().cast(PARQUET_ARROW_SCHEMA)
            metadata = {
                b"topstep_provider": key.provider.encode("utf-8"),
                b"topstep_live_mode": key.mode_label.encode("utf-8"),
                b"topstep_contract_id": key.contract_id.encode("utf-8"),
                b"topstep_timeframe": key.timeframe.encode("utf-8"),
                b"topstep_root_symbol": (eff_root or "").encode("utf-8"),
            }
            arrow_table = arrow_table.replace_schema_metadata(metadata)

            target.parent.mkdir(parents=True, exist_ok=True)
            tmp_file = tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.stem}.",
                suffix=".tmp",
                delete=False,
            )
            tmp_path = Path(tmp_file.name)
            tmp_file.close()

            try:
                if fence_guard is not None and not fence_guard():
                    if aborted_flag is not None:
                        aborted_flag.append(True)
                    return 0, None, None, None, eff_root, preserved
                pq.write_table(arrow_table, tmp_path, compression="zstd")
                _atomic_replace_with_retry(tmp_path, target)
                if replaced_flag is not None:
                    replaced_flag.append(True)
                active_flag = self._active_replaced_flag_by_key.get(self._path_lock_key(key))
                if active_flag is not None and active_flag is not replaced_flag:
                    active_flag.append(True)
            finally:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)

            min_t = int(merged["time"].min()) if not merged.is_empty() else None
            max_t = int(merged["time"].max()) if not merged.is_empty() else None
            closed_df = merged.filter(pl.col("is_closed"))
            last_closed = int(closed_df["time"].max()) if not closed_df.is_empty() else None
            return merged.height, min_t, max_t, last_closed, eff_root, preserved

    def _upsert_sync(
        self,
        target: Path,
        key: StorageDatasetKey,
        valid_bars: list[OHLCVBar],
        root_symbol: str | None,
    ) -> tuple[int, int | None, int | None, int | None, str | None]:
        written_rows, min_t, max_t, last_closed, eff_root, _ = self._upsert_locked_sync(
            target,
            key,
            valid_bars,
            root_symbol,
            preserve_existing_closed=False,
        )
        return written_rows, min_t, max_t, last_closed, eff_root

    def _upsert_sync_with_thread_lock(
        self,
        target: Path,
        key: StorageDatasetKey,
        valid_bars: list[OHLCVBar],
        root_symbol: str | None,
        *,
        fence_guard: Callable[[], bool] | None = None,
        aborted_flag: list[bool] | None = None,
    ) -> tuple[int, int | None, int | None, int | None, str | None]:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock, self._get_thread_lock(key):
            if fence_guard is None and aborted_flag is None:
                return self._upsert_sync(target, key, valid_bars, root_symbol)
            written_rows, min_t, max_t, last_closed, eff_root, _ = self._upsert_locked_sync(
                target,
                key,
                valid_bars,
                root_symbol,
                preserve_existing_closed=False,
                fence_guard=fence_guard,
                aborted_flag=aborted_flag,
            )
            return written_rows, min_t, max_t, last_closed, eff_root

    async def upsert_bars(
        self,
        key: StorageDatasetKey,
        bars: Sequence[OHLCVBar | Mapping[str, Any]],
        *,
        root_symbol: str | None = None,
        now_utc: int | None = None,
        preserve_existing_closed: bool = False,
        _quality_lock_held: bool = False,
        fence_guard: Callable[[], bool] | None = None,
        post_commit_stamp_cutoff: int | None = None,
        out_post_commit_stamp: list[ScopedStamp | None] | None = None,
    ) -> UpsertResult:
        """Validate, merge with provisional-bar precedence, and atomically persist bars."""
        self._require_mutations_allowed()
        normalize_timeframe(key.timeframe)
        validate_root_symbol(key.contract_id, root_symbol)
        target = self.resolve_path(key)

        valid_bars: list[OHLCVBar] = []
        rejected: list[ValidationResult] = []
        for item in bars:
            if isinstance(item, OHLCVBar):
                candidate: Any = {
                    "time": item.time,
                    "open": item.open,
                    "high": item.high,
                    "low": item.low,
                    "close": item.close,
                    "volume": item.volume,
                    "is_closed": item.is_closed,
                }
                res = validate_ohlcv_bar(
                    candidate,
                    is_closed=item.is_closed,
                    now_utc=now_utc,
                )
            else:
                res = validate_ohlcv_bar(item, now_utc=now_utc)
            if res.is_valid and res.bar is not None:
                valid_bars.append(res.bar)
            else:
                rejected.append(res)

        min_touched_ts = min((b.time for b in valid_bars), default=None)
        eff_fence_guard = (
            fence_guard
            if fence_guard is not None
            else (
                self._coordinator.get_active_fence_guard()
                if self._coordinator is not None
                else None
            )
        )

        async def _work() -> tuple[int, int | None, int | None, int | None, tuple[int, ...]]:
            coord = self._coordinator
            replaced_flag: list[bool] = []
            aborted_flag: list[bool] = []
            path_lock_key = self._path_lock_key(key)
            self._active_replaced_flag_by_key[path_lock_key] = replaced_flag
            if coord is not None:
                coord.begin_write(key, min_ts=min_touched_ts)
            try:
                if preserve_existing_closed:
                    (
                        written_rows,
                        min_t,
                        max_t,
                        last_closed,
                        eff_root,
                        preserved,
                    ) = await run_in_arbiter(
                        self._upsert_locked_sync,
                        target,
                        key,
                        valid_bars,
                        root_symbol,
                        preserve_existing_closed=True,
                        replaced_flag=replaced_flag,
                        fence_guard=eff_fence_guard,
                        aborted_flag=aborted_flag,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                elif eff_fence_guard is not None:
                    written_rows, min_t, max_t, last_closed, eff_root = await run_in_arbiter(
                        self._upsert_sync_with_thread_lock,
                        target,
                        key,
                        valid_bars,
                        root_symbol,
                        fence_guard=eff_fence_guard,
                        aborted_flag=aborted_flag,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                    preserved = ()
                else:
                    written_rows, min_t, max_t, last_closed, eff_root = await run_in_arbiter(
                        self._upsert_sync_with_thread_lock,
                        target,
                        key,
                        valid_bars,
                        root_symbol,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P0,
                    )
                    preserved = ()
            finally:
                self._active_replaced_flag_by_key.pop(path_lock_key, None)
                if coord is not None:
                    if post_commit_stamp_cutoff is not None:
                        st = coord.end_write_and_capture_stamp(
                            key,
                            committed=bool(replaced_flag),
                            min_ts=min_touched_ts,
                            stamp_cutoffs=[(key, post_commit_stamp_cutoff)],
                        )
                        if out_post_commit_stamp is not None:
                            out_post_commit_stamp.append(st)
                    else:
                        coord.end_write(
                            key,
                            committed=bool(replaced_flag),
                            min_ts=min_touched_ts,
                        )
            if aborted_flag:
                return 0, None, None, None, ()
            if self._sqlite_store is not None and (valid_bars or target.exists()):
                await self._sqlite_store.upsert_dataset_metadata(
                    key,
                    root_symbol=eff_root,
                    parquet_rel_path=key.relative_parquet_path().as_posix(),
                    row_count=written_rows,
                    min_bar_time=min_t,
                    max_bar_time=max_t,
                    last_closed_bar_time=last_closed,
                )
            return written_rows, min_t, max_t, last_closed, preserved

        if (
            not _quality_lock_held
            and self._coordinator is not None
            and self._coordinator.get_quality_lock(key).locked()
        ):
            async with self._coordinator.dataset_quality_lock(key):
                pass
        written_rows, min_t, max_t, last_closed, preserved = await self._run_locked(
            key, _work
        )

        return UpsertResult(
            key=key,
            written_rows=written_rows,
            accepted_count=len(valid_bars),
            rejected=rejected,
            min_bar_time=min_t,
            max_bar_time=max_t,
            last_closed_bar_time=last_closed,
            preserved_existing_closed_times=preserved,
        )

    def _delete_bars_in_ranges_sync(
        self,
        target: Path,
        key: StorageDatasetKey,
        ranges: Sequence[tuple[int, int]],
        root_symbol: str | None,
        *,
        replaced_flag: list[bool] | None = None,
        fence_guard: Callable[[], bool] | None = None,
        aborted_flag: list[bool] | None = None,
    ) -> tuple[int, int, int | None, int | None, int | None, str | None]:
        quality_thread_lock = (
            self._coordinator.get_quality_thread_lock(key)
            if self._coordinator is not None
            else contextlib.nullcontext()
        )
        with quality_thread_lock, self._get_thread_lock(key):
            if not target.exists():
                eff_root = validate_root_symbol(key.contract_id, root_symbol)
                return 0, 0, None, None, None, eff_root
            existing_df, existing_root = self._read_table_sync(target, key)
            eff_root = validate_root_symbol(
                key.contract_id,
                root_symbol,
                stored_root_symbol=existing_root,
            )
            if existing_df.is_empty():
                return 0, 0, None, None, None, eff_root
            keep_expr = pl.lit(True)
            for s_ts, e_ts in ranges:
                if e_ts > s_ts:
                    keep_expr = keep_expr & ~((pl.col("time") >= s_ts) & (pl.col("time") < e_ts))
            filtered = existing_df.filter(keep_expr).sort("time")
            deleted_count = existing_df.height - filtered.height
            if deleted_count <= 0:
                min_t = int(existing_df["time"].min())
                max_t = int(existing_df["time"].max())
                closed_df = existing_df.filter(pl.col("is_closed"))
                last_closed = int(closed_df["time"].max()) if not closed_df.is_empty() else None
                return 0, existing_df.height, min_t, max_t, last_closed, eff_root

            arrow_table = filtered.to_arrow().cast(PARQUET_ARROW_SCHEMA)
            metadata = {
                b"topstep_provider": key.provider.encode("utf-8"),
                b"topstep_live_mode": key.mode_label.encode("utf-8"),
                b"topstep_contract_id": key.contract_id.encode("utf-8"),
                b"topstep_timeframe": key.timeframe.encode("utf-8"),
                b"topstep_root_symbol": (eff_root or "").encode("utf-8"),
            }
            arrow_table = arrow_table.replace_schema_metadata(metadata)
            tmp_file = tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.stem}.",
                suffix=".tmp",
                delete=False,
            )
            tmp_path = Path(tmp_file.name)
            tmp_file.close()
            try:
                if fence_guard is not None and not fence_guard():
                    if aborted_flag is not None:
                        aborted_flag.append(True)
                    return 0, existing_df.height, None, None, None, eff_root
                pq.write_table(arrow_table, tmp_path, compression="zstd")
                if fence_guard is not None and not fence_guard():
                    if aborted_flag is not None:
                        aborted_flag.append(True)
                    return 0, existing_df.height, None, None, None, eff_root
                _atomic_replace_with_retry(tmp_path, target)
                if replaced_flag is not None:
                    replaced_flag.append(True)
            finally:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
            min_t = int(filtered["time"].min()) if not filtered.is_empty() else None
            max_t = int(filtered["time"].max()) if not filtered.is_empty() else None
            closed_df = filtered.filter(pl.col("is_closed"))
            last_closed = int(closed_df["time"].max()) if not closed_df.is_empty() else None
            return deleted_count, filtered.height, min_t, max_t, last_closed, eff_root

    async def delete_bars_in_ranges(
        self,
        key: StorageDatasetKey,
        ranges: Sequence[tuple[int, int]],
        *,
        root_symbol: str | None = None,
        _quality_lock_held: bool = False,
        fence_guard: Callable[[], bool] | None = None,
    ) -> int:
        """Remove unconfirmed local Parquet rows whose timestamps fall in [start, end)."""
        self._require_mutations_allowed()
        clean_ranges = [(int(s), int(e)) for s, e in ranges if int(e) > int(s)]
        if not clean_ranges:
            return 0
        normalize_timeframe(key.timeframe)
        validate_root_symbol(key.contract_id, root_symbol)
        target = self.resolve_path(key)
        eff_fence_guard = (
            fence_guard
            if fence_guard is not None
            else (
                self._coordinator.get_active_fence_guard()
                if self._coordinator is not None
                else None
            )
        )

        async def _work() -> int:
            effective_ranges = list(clean_ranges)
            if self._sqlite_store is not None:
                cov_rows = await self._sqlite_store.get_coverage_intervals(key)
                complete_spans = [
                    (r.start_ts, r.end_ts)
                    for r in cov_rows
                    if r.status == "COMPLETE" and r.start_ts < r.end_ts
                ]
                if complete_spans:
                    effective_ranges = _subtract_time_spans(effective_ranges, complete_spans)
            if not effective_ranges:
                return 0
            min_touched_ts = min(s for s, _ in effective_ranges)
            coord = self._coordinator
            replaced_flag: list[bool] = []
            aborted_flag: list[bool] = []
            if coord is not None:
                coord.begin_write(key, min_ts=min_touched_ts)
            try:
                (
                    deleted_count,
                    remaining_rows,
                    min_t,
                    max_t,
                    last_closed,
                    eff_root,
                ) = await run_in_arbiter(
                    self._delete_bars_in_ranges_sync,
                    target,
                    key,
                    effective_ranges,
                    root_symbol,
                    replaced_flag=replaced_flag,
                    fence_guard=eff_fence_guard,
                    aborted_flag=aborted_flag,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P0,
                )
            finally:
                if coord is not None:
                    coord.end_write(
                        key,
                        committed=bool(replaced_flag),
                        min_ts=min_touched_ts,
                    )
            if aborted_flag:
                return 0
            if deleted_count > 0 and self._sqlite_store is not None and target.exists():
                await self._sqlite_store.upsert_dataset_metadata(
                    key,
                    root_symbol=eff_root,
                    parquet_rel_path=key.relative_parquet_path().as_posix(),
                    row_count=remaining_rows,
                    min_bar_time=min_t,
                    max_bar_time=max_t,
                    last_closed_bar_time=last_closed,
                )
            return deleted_count

        if not _quality_lock_held and self._coordinator is not None:
            async with self._coordinator.dataset_quality_lock(key):
                return await self._run_locked(key, _work)
        return await self._run_locked(key, _work)

    def _read_bars_sync(
        self,
        target: Path,
        key: StorageDatasetKey,
        *,
        start_ts: int | None,
        end_ts: int | None,
        include_provisional: bool,
        limit: int | None,
    ) -> list[OHLCVBar]:
        with self._get_thread_lock(key):
            if not target.exists():
                return []
            df, _ = self._read_table_sync(target, key)
            if df.is_empty():
                return []
            if not include_provisional:
                df = df.filter(pl.col("is_closed"))
            if start_ts is not None:
                df = df.filter(pl.col("time") >= start_ts)
            if end_ts is not None:
                df = df.filter(pl.col("time") <= end_ts)
            df = df.sort("time")
            if limit is not None:
                if limit <= 0:
                    return []
                df = df.tail(limit)
            return _df_to_bars(df)

    async def read_bars(
        self,
        key: StorageDatasetKey,
        *,
        start_ts: int | None = None,
        end_ts: int | None = None,
        include_provisional: bool = False,
        limit: int | None = None,
    ) -> list[OHLCVBar]:
        """Read cached bars under worker thread lock without holding async lock while queued."""
        target = self.resolve_path(key)
        if (
            self._coordinator is not None
            and self._coordinator.get_quality_lock(key).locked()
        ):
            async with self._coordinator.dataset_quality_lock(key):
                pass
        lock = self._get_lock(key)
        if lock.locked():
            async with lock:
                pass
        return await run_in_arbiter(
            self._read_bars_sync,
            target,
            key,
            start_ts=start_ts,
            end_ts=end_ts,
            include_provisional=include_provisional,
            limit=limit,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    def _resample_sync(
        self,
        target: Path,
        source_key: StorageDatasetKey,
        target_tf: str,
        *,
        start_ts: int | None,
        end_ts: int | None,
        include_provisional: bool,
        now_utc: int,
        root_symbol: str | None,
        holiday_overrides: Mapping[date, HolidaySpec] | None,
        limit: int | None,
    ) -> ResampleResult:
        with self._get_thread_lock(source_key):
            if not target.exists():
                return ResampleResult(bars=[], issues=[])
            df, existing_root = self._read_table_sync(target, source_key)
            eff_root = validate_root_symbol(
                source_key.contract_id,
                root_symbol,
                stored_root_symbol=existing_root,
            )

            if df.is_empty():
                return ResampleResult(bars=[], issues=[])
            if start_ts is not None:
                aligned_start = bucket_open_utc(start_ts, target_tf)
                df = df.filter(pl.col("time") >= aligned_start)
            if end_ts is not None:
                _, aligned_end = bucket_bounds(
                    end_ts,
                    target_tf,
                    root_symbol=eff_root,
                    holiday_overrides=holiday_overrides,
                )
                df = df.filter(pl.col("time") < aligned_end)
            if df.is_empty():
                return ResampleResult(bars=[], issues=[])

            df = df.sort("time")
            times = [int(t) for t in df["time"].to_list()]
            bucket_opens = assign_bucket_open_utc(times, target_tf)

            grouped = (
                df.with_columns(pl.Series("bucket_open", bucket_opens, dtype=pl.Int64))
                .group_by("bucket_open", maintain_order=True)
                .agg(
                    pl.col("open").first().alias("open"),
                    pl.col("high").max().alias("high"),
                    pl.col("low").min().alias("low"),
                    pl.col("close").last().alias("close"),
                    pl.col("volume").sum().alias("volume"),
                    pl.col("is_closed").all().alias("all_inputs_closed"),
                )
                .sort("bucket_open")
            )

            out: list[OHLCVBar] = []
            issues: list[ResampleIssue] = []
            for row in grouped.iter_rows(named=True):
                b_open = int(row["bucket_open"])
                _, b_end = bucket_bounds(
                    b_open,
                    target_tf,
                    root_symbol=eff_root,
                    holiday_overrides=holiday_overrides,
                )
                if start_ts is not None and b_end <= start_ts:
                    continue
                if end_ts is not None and b_open > end_ts:
                    continue
                bar_closed = bool(row["all_inputs_closed"]) and is_bar_closed(
                    b_open,
                    target_tf,
                    now_utc,
                    root_symbol=eff_root,
                    holiday_overrides=holiday_overrides,
                )
                if not include_provisional and not bar_closed:
                    continue
                candidate = {
                    "time": b_open,
                    "open": float(row["open"]),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                    "volume": float(row["volume"]),
                    "is_closed": bar_closed,
                }
                val = validate_ohlcv_bar(
                    candidate,
                    is_closed=bar_closed,
                    max_timestamp=max(now_utc, b_open) + DEFAULT_MAX_FUTURE_SKEW_SEC,
                )
                if val.is_valid and val.bar is not None:
                    out.append(val.bar)
                else:
                    safe_payload = json.dumps(
                        {k: _json_safe_value(v) for k, v in candidate.items()},
                        allow_nan=False,
                    )
                    issues.append(
                        ResampleIssue(
                            bar_time=b_open,
                            interval_start=b_open,
                            interval_end=b_end,
                            issue_code=val.issue_code or "invalid_ohlcv",
                            detail=val.issue_detail or "Post-resample OHLCV validation failed",
                            raw_payload=safe_payload[:2048],
                        )
                    )
            if limit is not None:
                if limit <= 0:
                    return ResampleResult(bars=[], issues=issues)
                out = out[-limit:]
            return ResampleResult(bars=out, issues=issues)

    async def resample_with_issues(
        self,
        source_key: StorageDatasetKey,
        target_timeframe: str,
        *,
        start_ts: int | None = None,
        end_ts: int | None = None,
        include_provisional: bool = False,
        now_utc: int | None = None,
        root_symbol: str | None = None,
        holiday_overrides: Mapping[date, HolidaySpec] | None = None,
        limit: int | None = None,
    ) -> ResampleResult:
        """Resample cached source bars onto CME Globex 18:00 ET buckets and quarantine anomalies."""
        _, target_tf = validate_resample_path(source_key.timeframe, target_timeframe)
        validate_root_symbol(source_key.contract_id, root_symbol)
        target = self.resolve_path(source_key)
        eff_now = now_utc if now_utc is not None else int(datetime.now(UTC).timestamp())
        if (
            self._coordinator is not None
            and self._coordinator.get_quality_lock(source_key).locked()
        ):
            async with self._coordinator.dataset_quality_lock(source_key):
                pass
        lock = self._get_lock(source_key)
        if lock.locked():
            async with lock:
                pass
        return await run_in_arbiter(
            self._resample_sync,
            target,
            source_key,
            target_tf,
            start_ts=start_ts,
            end_ts=end_ts,
            include_provisional=include_provisional,
            now_utc=eff_now,
            root_symbol=root_symbol,
            holiday_overrides=holiday_overrides,
            limit=limit,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P0,
        )

    async def resample(
        self,
        source_key: StorageDatasetKey,
        target_timeframe: str,
        *,
        start_ts: int | None = None,
        end_ts: int | None = None,
        include_provisional: bool = False,
        now_utc: int | None = None,
        root_symbol: str | None = None,
        holiday_overrides: Mapping[date, HolidaySpec] | None = None,
        limit: int | None = None,
    ) -> list[OHLCVBar]:
        """Resample cached source bars onto CME Globex 18:00 ET buckets in Polars."""
        res = await self.resample_with_issues(
            source_key,
            target_timeframe,
            start_ts=start_ts,
            end_ts=end_ts,
            include_provisional=include_provisional,
            now_utc=now_utc,
            root_symbol=root_symbol,
            holiday_overrides=holiday_overrides,
            limit=limit,
        )
        return res.bars
