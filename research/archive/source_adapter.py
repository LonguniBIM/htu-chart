"""Read-only WAL-safe SQLite and Parquet capture adapter (F02, WP1A).

Strictly read-only against ``data/``: never imports or instantiates the backend
SQLite store class and releases all live file/DB handles before returning captured payloads.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from research.archive.config import ensure_backend_engine_on_path

ensure_backend_engine_on_path()

from app.engine.instruments import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    StorageDatasetKey,
    validate_root_symbol,
)
from app.engine.ohlcv import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    OHLCVBar,
    validate_ohlcv_bar,
)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    bucket_bounds,
    normalize_timeframe,
)


@dataclass(frozen=True)
class SqliteDatasetMeta:
    """Read-only snapshot of a row in ``datasets`` from ``data/metadata.db``."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    root_symbol: str | None
    parquet_rel_path: str
    row_count: int
    min_bar_time: int | None
    max_bar_time: int | None
    last_closed_bar_time: int | None
    updated_at_utc: int


@dataclass(frozen=True)
class SqliteCoverageRow:
    """Read-only snapshot of a row in ``coverage_intervals`` from ``data/metadata.db``."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    start_ts: int
    end_ts: int
    status: str
    quarantined_count: int
    truncated: bool
    provider_gap: bool
    updated_at_utc: int


@dataclass(frozen=True)
class SqliteSnapshot:
    """In-memory metadata snapshot copied via bounded read-only ``sqlite3.backup()``."""

    source_db_path: Path
    captured_at_utc: int
    datasets: dict[tuple[str, bool, str, str], SqliteDatasetMeta]
    coverage_intervals: dict[tuple[str, bool, str, str], tuple[SqliteCoverageRow, ...]]
    feed_watermarks: dict[tuple[str, bool, str, str], int]


@dataclass(frozen=True)
class BarIntegrityFailure:
    """OHLCV validation failure detected during source capture or import."""

    bar_time: int | None
    issue_code: str
    issue_detail: str
    raw_payload: str


@dataclass(frozen=True)
class CapturedDataset:
    """Coherent, closed-horizon, validated snapshot of one Parquet dataset."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    source_kind: str
    root_symbol: str | None
    source_path: Path
    coherence_status: str
    coherence_detail: str
    capture_horizon_utc: int
    source_file_sha256: str | None
    source_file_size: int | None
    source_mtime_ns: int | None
    bars: tuple[OHLCVBar, ...]
    integrity_failures: tuple[BarIntegrityFailure, ...]
    excluded_provisional_count: int
    excluded_beyond_horizon_count: int
    attempts_used: int


def _json_safe(val: Any) -> Any:
    if isinstance(val, float):
        if val != val or val in (float("inf"), float("-inf")):
            return str(val)
    return val


def snapshot_sqlite_metadata(db_path: Path, *, timeout_sec: float = 5.0) -> SqliteSnapshot:
    """Copy ``metadata.db`` using read-only SQLite URI + ``Connection.backup()`` honoring WAL.

    Never opens the live file read-write and closes the live handle before parsing rows.
    """
    resolved = Path(db_path).resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"Source SQLite metadata database not found: {resolved}")

    uri = f"file:{resolved.as_posix()}?mode=ro"
    captured_at = int(datetime.now(UTC).timestamp())
    mem_conn = sqlite3.connect(":memory:")
    src_conn: sqlite3.Connection | None = None
    try:
        src_conn = sqlite3.connect(uri, uri=True, timeout=timeout_sec)
        src_conn.execute("PRAGMA query_only = ON;")
        src_conn.backup(mem_conn, pages=256, sleep=0.01)
    finally:
        if src_conn is not None:
            src_conn.close()

    try:
        cur = mem_conn.cursor()
        tables = {
            row[0]
            for row in cur.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }

        datasets: dict[tuple[str, bool, str, str], SqliteDatasetMeta] = {}
        if "datasets" in tables:
            for row in cur.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe, root_symbol,
                       parquet_rel_path, row_count, min_bar_time, max_bar_time,
                       last_closed_bar_time, updated_at_utc
                FROM datasets
                """
            ).fetchall():
                key = (str(row[0]).lower(), bool(row[1]), str(row[2]).upper(), str(row[3]).lower())
                datasets[key] = SqliteDatasetMeta(
                    provider=key[0],
                    live_mode=key[1],
                    contract_id=key[2],
                    timeframe=key[3],
                    root_symbol=str(row[4]) if row[4] is not None else None,
                    parquet_rel_path=str(row[5]),
                    row_count=int(row[6]),
                    min_bar_time=int(row[7]) if row[7] is not None else None,
                    max_bar_time=int(row[8]) if row[8] is not None else None,
                    last_closed_bar_time=int(row[9]) if row[9] is not None else None,
                    updated_at_utc=int(row[10]),
                )

        cov_map: dict[tuple[str, bool, str, str], list[SqliteCoverageRow]] = {}
        if "coverage_intervals" in tables:
            for row in cur.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe, start_ts, end_ts,
                       status, quarantined_count, truncated, provider_gap, updated_at_utc
                FROM coverage_intervals
                ORDER BY provider, live_mode, contract_id, timeframe, start_ts
                """
            ).fetchall():
                key = (str(row[0]).lower(), bool(row[1]), str(row[2]).upper(), str(row[3]).lower())
                cov_map.setdefault(key, []).append(
                    SqliteCoverageRow(
                        provider=key[0],
                        live_mode=key[1],
                        contract_id=key[2],
                        timeframe=key[3],
                        start_ts=int(row[4]),
                        end_ts=int(row[5]),
                        status=str(row[6]),
                        quarantined_count=int(row[7]),
                        truncated=bool(row[8]),
                        provider_gap=bool(row[9]),
                        updated_at_utc=int(row[10]),
                    )
                )

        watermarks: dict[tuple[str, bool, str, str], int] = {}
        if "feed_watermarks" in tables:
            for row in cur.execute(
                """
                SELECT provider, live_mode, contract_id, timeframe, last_closed_bar_time
                FROM feed_watermarks
                """
            ).fetchall():
                key = (str(row[0]).lower(), bool(row[1]), str(row[2]).upper(), str(row[3]).lower())
                watermarks[key] = int(row[4])

        return SqliteSnapshot(
            source_db_path=resolved,
            captured_at_utc=captured_at,
            datasets=datasets,
            coverage_intervals={k: tuple(v) for k, v in cov_map.items()},
            feed_watermarks=watermarks,
        )
    finally:
        mem_conn.close()


def _verify_table_metadata(
    table: pa.Table,
    key: StorageDatasetKey,
) -> tuple[bool, str | None, str]:
    meta = table.schema.metadata or {}
    expected = {
        b"topstep_provider": key.provider.encode("utf-8"),
        b"topstep_live_mode": key.mode_label.encode("utf-8"),
        b"topstep_contract_id": key.contract_id.encode("utf-8"),
        b"topstep_timeframe": key.timeframe.encode("utf-8"),
    }
    for meta_key, expected_val in expected.items():
        if meta_key in meta and meta[meta_key] != expected_val:
            return (
                False,
                None,
                f"Parquet schema metadata mismatch on {meta_key.decode('utf-8')}: "
                f"expected {expected_val!r}, got {meta[meta_key]!r}",
            )
    raw_root = meta.get(b"topstep_root_symbol")
    decoded_root = raw_root.decode("utf-8").strip() if raw_root else None
    return True, (decoded_root or None), "OK"


def validate_arrow_bars(
    table: pa.Table,
    *,
    timeframe: str,
    root_symbol: str | None,
    capture_horizon_utc: int,
    default_is_closed: bool | None = None,
) -> tuple[list[OHLCVBar], list[BarIntegrityFailure], int, int]:
    """Validate Arrow OHLCV rows against ``app.engine.ohlcv`` and closed horizon."""
    tf = normalize_timeframe(timeframe)
    now_anchor = max(capture_horizon_utc, int(datetime.now(UTC).timestamp()))
    max_ts_bound = now_anchor + DEFAULT_MAX_FUTURE_SKEW_SEC

    col_names = set(table.column_names)
    required_cols = {"time", "open", "high", "low", "close", "volume"}
    missing = sorted(required_cols - col_names)
    if missing:
        raise ValueError(f"Parquet table missing required OHLCV columns: {missing}")

    has_is_closed = "is_closed" in col_names
    if not has_is_closed and default_is_closed is None:
        raise ValueError("Parquet table missing 'is_closed' column without default_is_closed")

    deduped: dict[int, OHLCVBar] = {}
    failures: list[BarIntegrityFailure] = []
    excluded_provisional = 0
    excluded_beyond_horizon = 0

    rows_dict = table.to_pydict()
    total_rows = table.num_rows
    for idx in range(total_rows):
        raw_row: dict[str, Any] = {
            "time": rows_dict["time"][idx],
            "open": rows_dict["open"][idx],
            "high": rows_dict["high"][idx],
            "low": rows_dict["low"][idx],
            "close": rows_dict["close"][idx],
            "volume": rows_dict["volume"][idx],
            "is_closed": (
                rows_dict["is_closed"][idx] if has_is_closed else bool(default_is_closed)
            ),
        }
        val = validate_ohlcv_bar(
            raw_row,
            is_closed=None if has_is_closed else bool(default_is_closed),
            max_timestamp=max_ts_bound,
            now_utc=now_anchor,
        )
        if not val.is_valid or val.bar is None:
            raw_ts = raw_row.get("time")
            bar_t = int(raw_ts) if isinstance(raw_ts, int) and not isinstance(raw_ts, bool) else None
            payload = json.dumps({k: _json_safe(v) for k, v in raw_row.items()}, allow_nan=False)
            failures.append(
                BarIntegrityFailure(
                    bar_time=bar_t,
                    issue_code=val.issue_code or "invalid_ohlcv",
                    issue_detail=val.issue_detail or "Invalid OHLCV row",
                    raw_payload=payload[:2048],
                )
            )
            continue

        bar = val.bar
        if not bar.is_closed:
            excluded_provisional += 1
            continue

        _, bar_close_utc = bucket_bounds(bar.time, tf, root_symbol=root_symbol)
        if bar_close_utc > capture_horizon_utc:
            excluded_beyond_horizon += 1
            continue

        deduped[bar.time] = bar

    sorted_bars = [deduped[t] for t in sorted(deduped)]
    return sorted_bars, failures, excluded_provisional, excluded_beyond_horizon


def capture_parquet_dataset(
    source_data_dir: Path,
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    timeframe: str,
    capture_horizon_utc: int,
    sqlite_snapshot: SqliteSnapshot | None = None,
    max_attempts: int = 5,
    retry_delay_sec: float = 0.15,
    post_read_hook: Callable[[int], None] | None = None,
) -> CapturedDataset:
    """Read-only capture of one Parquet dataset with bounded drift/coherence checks."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")

    tf = normalize_timeframe(timeframe)
    key = StorageDatasetKey(
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe=tf,
    )
    target = (Path(source_data_dir) / "parquet" / key.relative_parquet_path()).resolve()
    if not target.is_file():
        raise FileNotFoundError(f"Source Parquet file not found: {target}")

    sql_meta = (
        sqlite_snapshot.datasets.get((key.provider, key.live_mode, key.contract_id, key.timeframe))
        if sqlite_snapshot is not None
        else None
    )

    last_drift_reason = "Source drift detected during capture"
    for attempt in range(1, max_attempts + 1):
        pre_stat = target.stat()
        with target.open("rb") as fh:
            raw_bytes = fh.read()
        if post_read_hook is not None:
            post_read_hook(attempt)
        post_stat = target.stat()

        if (pre_stat.st_size, pre_stat.st_mtime_ns) != (post_stat.st_size, post_stat.st_mtime_ns):
            last_drift_reason = (
                f"File stat mutated during read (attempt {attempt}/{max_attempts}): "
                f"pre=({pre_stat.st_size}, {pre_stat.st_mtime_ns}) "
                f"post=({post_stat.st_size}, {post_stat.st_mtime_ns})"
            )
            if attempt < max_attempts:
                time.sleep(retry_delay_sec)
                continue
            return CapturedDataset(
                provider=key.provider,
                live_mode=key.live_mode,
                contract_id=key.contract_id,
                timeframe=key.timeframe,
                source_kind="native",
                root_symbol=validate_root_symbol(
                    key.contract_id, sql_meta.root_symbol if sql_meta else None
                ),
                source_path=target,
                coherence_status="INCONSISTENT_SOURCE_DRIFT",
                coherence_detail=last_drift_reason,
                capture_horizon_utc=capture_horizon_utc,
                source_file_sha256=None,
                source_file_size=post_stat.st_size,
                source_mtime_ns=post_stat.st_mtime_ns,
                bars=(),
                integrity_failures=(),
                excluded_provisional_count=0,
                excluded_beyond_horizon_count=0,
                attempts_used=attempt,
            )

        try:
            table = pq.read_table(pa.BufferReader(raw_bytes))
        except (OSError, pa.ArrowInvalid) as exc:
            last_drift_reason = f"Corrupt/torn Parquet read (attempt {attempt}): {exc}"
            if attempt < max_attempts:
                time.sleep(retry_delay_sec)
                continue
            return CapturedDataset(
                provider=key.provider,
                live_mode=key.live_mode,
                contract_id=key.contract_id,
                timeframe=key.timeframe,
                source_kind="native",
                root_symbol=validate_root_symbol(
                    key.contract_id, sql_meta.root_symbol if sql_meta else None
                ),
                source_path=target,
                coherence_status="INCONSISTENT_SOURCE_DRIFT",
                coherence_detail=last_drift_reason,
                capture_horizon_utc=capture_horizon_utc,
                source_file_sha256=None,
                source_file_size=post_stat.st_size,
                source_mtime_ns=post_stat.st_mtime_ns,
                bars=(),
                integrity_failures=(),
                excluded_provisional_count=0,
                excluded_beyond_horizon_count=0,
                attempts_used=attempt,
            )

        meta_ok, parquet_root, meta_msg = _verify_table_metadata(table, key)
        if not meta_ok:
            return CapturedDataset(
                provider=key.provider,
                live_mode=key.live_mode,
                contract_id=key.contract_id,
                timeframe=key.timeframe,
                source_kind="native",
                root_symbol=validate_root_symbol(
                    key.contract_id, sql_meta.root_symbol if sql_meta else None
                ),
                source_path=target,
                coherence_status="INCONSISTENT_SOURCE_DRIFT",
                coherence_detail=meta_msg,
                capture_horizon_utc=capture_horizon_utc,
                source_file_sha256=None,
                source_file_size=post_stat.st_size,
                source_mtime_ns=post_stat.st_mtime_ns,
                bars=(),
                integrity_failures=(),
                excluded_provisional_count=0,
                excluded_beyond_horizon_count=0,
                attempts_used=attempt,
            )

        eff_root = validate_root_symbol(
            key.contract_id,
            sql_meta.root_symbol if sql_meta else None,
            stored_root_symbol=parquet_root,
        )

        bars, failures, excluded_prov, excluded_horizon = validate_arrow_bars(
            table,
            timeframe=key.timeframe,
            root_symbol=eff_root,
            capture_horizon_utc=capture_horizon_utc,
            default_is_closed=None,
        )

        if sql_meta is not None and sql_meta.last_closed_bar_time is not None:
            _, sql_last_close = bucket_bounds(
                sql_meta.last_closed_bar_time, key.timeframe, root_symbol=eff_root
            )
            if sql_last_close <= capture_horizon_utc:
                parquet_max_closed = bars[-1].time if bars else None
                if (
                    parquet_max_closed is None
                    or parquet_max_closed < sql_meta.last_closed_bar_time
                ):
                    last_drift_reason = (
                        f"Parquet max_closed ({parquet_max_closed}) behind SQLite "
                        f"last_closed_bar_time ({sql_meta.last_closed_bar_time})"
                    )
                    if attempt < max_attempts:
                        time.sleep(retry_delay_sec)
                        continue
                    return CapturedDataset(
                        provider=key.provider,
                        live_mode=key.live_mode,
                        contract_id=key.contract_id,
                        timeframe=key.timeframe,
                        source_kind="native",
                        root_symbol=eff_root,
                        source_path=target,
                        coherence_status="INCONSISTENT_SOURCE_DRIFT",
                        coherence_detail=last_drift_reason,
                        capture_horizon_utc=capture_horizon_utc,
                        source_file_sha256=None,
                        source_file_size=post_stat.st_size,
                        source_mtime_ns=post_stat.st_mtime_ns,
                        bars=(),
                        integrity_failures=tuple(failures),
                        excluded_provisional_count=excluded_prov,
                        excluded_beyond_horizon_count=excluded_horizon,
                        attempts_used=attempt,
                    )

        src_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        return CapturedDataset(
            provider=key.provider,
            live_mode=key.live_mode,
            contract_id=key.contract_id,
            timeframe=key.timeframe,
            source_kind="native",
            root_symbol=eff_root,
            source_path=target,
            coherence_status="COHERENT",
            coherence_detail="OK",
            capture_horizon_utc=capture_horizon_utc,
            source_file_sha256=src_sha256,
            source_file_size=post_stat.st_size,
            source_mtime_ns=post_stat.st_mtime_ns,
            bars=tuple(bars),
            integrity_failures=tuple(failures),
            excluded_provisional_count=excluded_prov,
            excluded_beyond_horizon_count=excluded_horizon,
            attempts_used=attempt,
        )

    raise AssertionError("Unreachable capture loop exit")
