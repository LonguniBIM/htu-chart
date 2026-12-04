"""V02: Zero SqliteStore imports, zero live DB/Parquet writes, WAL concurrency, and drift failure."""

from __future__ import annotations

import ast
import hashlib
import sqlite3
import threading
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from research.archive.source_adapter import capture_parquet_dataset, snapshot_sqlite_metadata


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_test_parquet(
    path: Path,
    *,
    contract_id: str,
    timeframe: str,
    rows: list[tuple[int, float, float, float, float, float, bool]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema(
        [
            pa.field("time", pa.int64()),
            pa.field("open", pa.float64()),
            pa.field("high", pa.float64()),
            pa.field("low", pa.float64()),
            pa.field("close", pa.float64()),
            pa.field("volume", pa.float64()),
            pa.field("is_closed", pa.bool_()),
        ],
        metadata={
            b"topstep_provider": b"topstepx",
            b"topstep_live_mode": b"sim",
            b"topstep_contract_id": contract_id.encode("utf-8"),
            b"topstep_timeframe": timeframe.encode("utf-8"),
            b"topstep_root_symbol": b"MES",
        },
    )
    table = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in rows], type=pa.int64()),
            pa.array([r[1] for r in rows], type=pa.float64()),
            pa.array([r[2] for r in rows], type=pa.float64()),
            pa.array([r[3] for r in rows], type=pa.float64()),
            pa.array([r[4] for r in rows], type=pa.float64()),
            pa.array([r[5] for r in rows], type=pa.float64()),
            pa.array([r[6] for r in rows], type=pa.bool_()),
        ],
        schema=schema,
    )
    pq.write_table(table, path, compression="zstd")


def _create_wal_sqlite(db_path: Path, contract_id: str, last_closed: int, row_count: int) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute(
        """
        CREATE TABLE datasets (
            provider TEXT,
            live_mode INTEGER,
            contract_id TEXT,
            timeframe TEXT,
            root_symbol TEXT,
            parquet_rel_path TEXT,
            row_count INTEGER,
            min_bar_time INTEGER,
            max_bar_time INTEGER,
            last_closed_bar_time INTEGER,
            updated_at_utc INTEGER,
            PRIMARY KEY (provider, live_mode, contract_id, timeframe)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE coverage_intervals (
            provider TEXT,
            live_mode INTEGER,
            contract_id TEXT,
            timeframe TEXT,
            start_ts INTEGER,
            end_ts INTEGER,
            status TEXT,
            quarantined_count INTEGER,
            truncated INTEGER,
            provider_gap INTEGER,
            updated_at_utc INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE feed_watermarks (
            provider TEXT,
            live_mode INTEGER,
            contract_id TEXT,
            timeframe TEXT,
            last_closed_bar_time INTEGER,
            updated_at_utc INTEGER
        )
        """
    )
    conn.execute(
        "INSERT INTO datasets VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "topstepx",
            0,
            contract_id,
            "1m",
            "MES",
            f"topstepx/sim/{contract_id}/1m.parquet",
            row_count,
            1796166000,
            last_closed,
            last_closed,
            last_closed + 60,
        ),
    )
    conn.commit()
    return conn


def test_v02_zero_sqlitestore_import_in_research_archive() -> None:
    archive_dir = Path(__file__).resolve().parents[1] / "archive"
    for py_file in sorted(archive_dir.glob("*.py")):
        source = py_file.read_text(encoding="utf-8")
        assert "SqliteStore" not in source, f"Forbidden SqliteStore reference in {py_file.name}"
        assert "sqlite_store" not in source, f"Forbidden sqlite_store reference in {py_file.name}"
        tree = ast.parse(source, filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert "sqlite_store" not in alias.name
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert "sqlite_store" not in node.module


def test_v02_concurrent_wal_sqlite_and_zero_source_writes(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    db_path = data_dir / "metadata.db"
    contract = "CON.F.US.MES.Z26"
    t0 = 1796166000
    rows = [
        (t0, 6000.0, 6001.0, 5999.0, 6000.5, 10.0, True),
        (t0 + 60, 6000.5, 6001.5, 6000.0, 6001.0, 12.0, True),
        (t0 + 120, 6001.0, 6002.0, 6000.5, 6001.5, 5.0, False),  # provisional bar excluded
    ]
    pq_path = data_dir / "parquet" / "topstepx" / "sim" / contract / "1m.parquet"
    _write_test_parquet(pq_path, contract_id=contract, timeframe="1m", rows=rows)
    pq_sha_before = _sha256_file(pq_path)

    writer_conn = _create_wal_sqlite(db_path, contract, t0 + 60, 2)
    stop_event = threading.Event()
    writer_errors: list[Exception] = []

    def _concurrent_wal_writer() -> None:
        seq = 0
        while not stop_event.is_set() and seq < 20:
            try:
                writer_conn.execute(
                    "INSERT INTO coverage_intervals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "topstepx",
                        0,
                        contract,
                        "1m",
                        t0 + seq * 60,
                        t0 + (seq + 1) * 60,
                        "COMPLETE",
                        0,
                        0,
                        0,
                        t0 + seq * 60,
                    ),
                )
                writer_conn.commit()
                seq += 1
                time.sleep(0.01)
            except Exception as exc:
                writer_errors.append(exc)
                break

    thread = threading.Thread(target=_concurrent_wal_writer, daemon=True)
    thread.start()
    try:
        snap = snapshot_sqlite_metadata(db_path)
    finally:
        stop_event.set()
        thread.join(timeout=5.0)
        writer_conn.close()

    assert not writer_errors
    assert ("topstepx", False, contract, "1m") in snap.datasets
    assert _sha256_file(pq_path) == pq_sha_before

    # Verify capture excludes provisional bar and bars beyond capture_horizon_utc
    captured = capture_parquet_dataset(
        data_dir,
        provider="topstepx",
        live_mode=False,
        contract_id=contract,
        timeframe="1m",
        capture_horizon_utc=t0 + 120,
        sqlite_snapshot=snap,
    )
    assert captured.coherence_status == "COHERENT"
    assert len(captured.bars) == 2
    assert captured.excluded_provisional_count == 1
    assert _sha256_file(pq_path) == pq_sha_before


def test_v02_parquet_concurrent_mutation_triggers_fail_closed_drift(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    contract = "CON.F.US.MES.Z26"
    t0 = 1796166000
    rows = [
        (t0, 6000.0, 6001.0, 5999.0, 6000.5, 10.0, True),
    ]
    pq_path = data_dir / "parquet" / "topstepx" / "sim" / contract / "1m.parquet"
    _write_test_parquet(pq_path, contract_id=contract, timeframe="1m", rows=rows)

    def _mutate_during_read(attempt: int) -> None:
        # Mutate the file between pre_stat/read and post_stat on every attempt
        _write_test_parquet(
            pq_path,
            contract_id=contract,
            timeframe="1m",
            rows=rows + [(t0 + 60 * attempt, 6001.0, 6002.0, 6000.0, 6001.5, 9.0, True)],
        )

    captured = capture_parquet_dataset(
        data_dir,
        provider="topstepx",
        live_mode=False,
        contract_id=contract,
        timeframe="1m",
        capture_horizon_utc=t0 + 600,
        max_attempts=3,
        retry_delay_sec=0.01,
        post_read_hook=_mutate_during_read,
    )
    assert captured.coherence_status == "INCONSISTENT_SOURCE_DRIFT"
    assert captured.attempts_used == 3
