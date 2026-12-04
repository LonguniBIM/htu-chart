"""V01-WP1A: Atomic manifest commit, crash boundaries, composite PKs, OS lock, and rollback."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research.archive.catalog import ARCHIVE_TABLES, list_catalog_tables, open_catalog
from research.archive.config import ConfigError, ensure_backend_engine_on_path, load_archive_config
from research.archive.coverage import audit_coverage
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import (
    PublishDatasetInput,
    SimulatedCrashError,
    publish_generation,
    recover_wp1a_state,
    set_explicit_rollback,
    verify_warehouse,
)
from research.archive.cli import main as cli_main

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _make_sample_bars(start_ts: int, count: int, step_sec: int, base_price: float = 6000.0) -> tuple[OHLCVBar, ...]:
    return tuple(
        OHLCVBar(
            time=start_ts + i * step_sec,
            open=base_price + i,
            high=base_price + i + 1.0,
            low=base_price + i - 0.5,
            close=base_price + i + 0.5,
            volume=10.0 + i,
            is_closed=True,
        )
        for i in range(count)
    )


def _build_publish_input(
    *,
    contract_id: str,
    timeframe: str,
    live_mode: bool,
    source_kind: str,
    start_ts: int,
    count: int,
    base_price: float = 6000.0,
) -> PublishDatasetInput:
    step_map = {"1m": 60, "5m": 300, "15m": 900}
    step_sec = step_map[timeframe]
    bars = _make_sample_bars(start_ts, count, step_sec, base_price=base_price)
    horizon = start_ts + count * step_sec
    cov = audit_coverage(
        provider="topstepx",
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe=timeframe,
        source_kind=source_kind,
        bars=bars,
        requested_start_utc=start_ts,
        capture_horizon_utc=horizon,
        root_symbol="MES" if "MES" in contract_id else "MNQ",
    )
    return PublishDatasetInput(
        provider="topstepx",
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe=timeframe,
        source_kind=source_kind,
        root_symbol="MES" if "MES" in contract_id else "MNQ",
        coherence_status="COHERENT",
        capture_horizon_utc=horizon,
        bars=bars,
        coverage=cov,
    )


def _make_isolated_config(tmp_path: Path):
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)
    warehouse = tmp_path / "warehouse"
    mirror = tmp_path / "mirror"
    return load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=warehouse,
        mirror_dir=mirror,
    )


def test_v01_wp1a_three_crash_boundaries_and_recovery(tmp_path: Path) -> None:
    cfg = _make_isolated_config(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    # Baseline committed generation gen_1
    ds1 = _build_publish_input(
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        live_mode=False,
        source_kind="native",
        start_ts=1796166000,  # 2026-12-01T23:00:00Z (18:00 ET)
        count=10,
    )
    pub1 = publish_generation(cfg, datasets=[ds1], capture_horizon_utc=1796166600, run_id="run_1")
    assert verify_warehouse(cfg).ok

    # Crash boundary 1: pre_manifest (must not commit new manifest or alter CURRENT.json)
    ds2 = _build_publish_input(
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        live_mode=False,
        source_kind="native",
        start_ts=1796166000,
        count=15,
    )
    with pytest.raises(SimulatedCrashError, match="pre_manifest"):
        publish_generation(
            cfg,
            datasets=[ds2],
            capture_horizon_utc=1796166900,
            run_id="run_crash_1",
            crash_after="pre_manifest",
        )
    rec1 = recover_wp1a_state(cfg)
    assert rec1.committed_generations == (pub1.generation_id,)
    assert rec1.active_generation_id == pub1.generation_id
    assert len(rec1.orphans_removed) >= 1
    assert verify_warehouse(cfg).ok

    # Crash boundary 2: post_manifest_pre_current (new manifest IS committed, CURRENT still points to gen_1)
    with pytest.raises(SimulatedCrashError, match="post_manifest_pre_current"):
        publish_generation(
            cfg,
            datasets=[ds2],
            capture_horizon_utc=1796166900,
            run_id="run_crash_2",
            crash_after="post_manifest_pre_current",
        )
    current_before = json.loads(cfg.current_pointer_path.read_text(encoding="utf-8"))
    assert current_before["generation_id"] == pub1.generation_id
    rec2 = recover_wp1a_state(cfg)
    assert len(rec2.committed_generations) == 2
    assert rec2.active_generation_id == rec2.committed_generations[-1]
    assert rec2.current_pointer_action == "REPAIRED_TO_LATEST_COMMITTED"
    assert verify_warehouse(cfg).ok

    # Crash boundary 3: post_current_pre_catalog (manifest + CURRENT committed, DuckDB stale -> rebuilt cleanly)
    ds3 = _build_publish_input(
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        live_mode=False,
        source_kind="native",
        start_ts=1796166000,
        count=20,
    )
    with pytest.raises(SimulatedCrashError, match="post_current_pre_catalog"):
        publish_generation(
            cfg,
            datasets=[ds3],
            capture_horizon_utc=1796167200,
            run_id="run_crash_3",
            crash_after="post_current_pre_catalog",
        )
    rec3 = recover_wp1a_state(cfg)
    assert len(rec3.committed_generations) == 3
    assert rec3.active_generation_id == rec3.committed_generations[-1]
    assert rec3.current_pointer_action == "CURRENT_ALREADY_ALIGNED"
    v_report = verify_warehouse(cfg)
    assert v_report.ok, v_report.errors


def test_v01_wp1a_explicit_rollback_preserved_and_composite_pks(tmp_path: Path) -> None:
    cfg = _make_isolated_config(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    start = 1796166000
    # Publish gen_1 with sim + live + 1m/5m/15m distinct datasets
    gen1_inputs = [
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="1m", live_mode=False, source_kind="native", start_ts=start, count=15, base_price=6000.0),
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="5m", live_mode=False, source_kind="native", start_ts=start, count=3, base_price=6000.0),
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="15m", live_mode=False, source_kind="native", start_ts=start, count=1, base_price=6000.0),
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="1m", live_mode=True, source_kind="native", start_ts=start, count=15, base_price=6100.0),
    ]
    pub1 = publish_generation(cfg, datasets=gen1_inputs, capture_horizon_utc=start + 900, run_id="run_g1")

    # Publish gen_2
    gen2_inputs = [
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="1m", live_mode=False, source_kind="native", start_ts=start, count=20, base_price=6000.0),
    ]
    pub2 = publish_generation(cfg, datasets=gen2_inputs, capture_horizon_utc=start + 1200, run_id="run_g2")
    assert verify_warehouse(cfg).active_generation_id == pub2.generation_id

    # Rollback explicitly to gen_1
    set_explicit_rollback(cfg, generation_id=pub1.generation_id, reason="Owner explicit rollback test")
    v_rb = verify_warehouse(cfg)
    assert v_rb.ok
    assert v_rb.active_generation_id == pub1.generation_id
    assert v_rb.selection_mode == "EXPLICIT_ROLLBACK"

    # Subsequent sync MUST NOT silently overwrite EXPLICIT_ROLLBACK in CURRENT.json
    gen3_inputs = [
        _build_publish_input(contract_id="CON.F.US.MES.Z26", timeframe="1m", live_mode=False, source_kind="native", start_ts=start, count=25, base_price=6000.0),
    ]
    pub3 = publish_generation(cfg, datasets=gen3_inputs, capture_horizon_utc=start + 1500, run_id="run_g3")
    assert pub3.current_pointer_action == "PRESERVED_EXPLICIT_ROLLBACK"
    assert pub3.active_generation_id == pub1.generation_id

    # Verify recovery also preserves EXPLICIT_ROLLBACK
    rec = recover_wp1a_state(cfg)
    assert rec.current_pointer_action == "PRESERVED_EXPLICIT_ROLLBACK"
    assert rec.active_generation_id == pub1.generation_id
    assert verify_warehouse(cfg).ok

    # Verify DuckDB schema has ONLY the 9 archive tables, composite sim/live PKs, and distinct SHA-256s
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        assert list_catalog_tables(conn) == sorted(ARCHIVE_TABLES)
        file_rows = conn.execute(
            """
            SELECT live_mode, timeframe, file_sha256
            FROM archive_files
            WHERE generation_id = ?
            ORDER BY live_mode, timeframe
            """,
            [pub1.generation_id],
        ).fetchall()
        assert len(file_rows) == 4
        hashes = [r[2] for r in file_rows]
        assert len(set(hashes)) == 4
        ds_count = conn.execute("SELECT COUNT(*) FROM archive_datasets").fetchone()[0]
        assert ds_count == 4
    finally:
        conn.close()


def test_v01_wp1a_cross_process_os_writer_lock_busy(tmp_path: Path) -> None:
    cfg = _make_isolated_config(tmp_path)
    cfg.locks_dir.mkdir(parents=True, exist_ok=True)
    ready_file = tmp_path / "lock_held.flag"

    holder_code = (
        "import time, pathlib; "
        "from research.archive.lock import WarehouseWriterLock; "
        f"lock = WarehouseWriterLock(pathlib.Path({str(cfg.lock_path)!r}), timeout_sec=1.0); "
        "lock.acquire(); "
        f"pathlib.Path({str(ready_file)!r}).write_text('held', encoding='utf-8'); "
        "time.sleep(15.0); "
        "lock.release()"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", holder_code],
        cwd=str(Path(__file__).resolve().parents[2]),
        env={**os.environ, "POLARS_MAX_THREADS": "2"},
    )
    try:
        deadline = time.monotonic() + 5.0
        while not ready_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready_file.exists(), "Subprocess lock holder did not acquire lock in time"

        contender = WarehouseWriterLock(cfg.lock_path, timeout_sec=0.3, poll_interval_sec=0.05)
        with pytest.raises(WarehouseLockBusyError, match="BUSY"):
            contender.acquire()

        # Verify CLI exits with code 3 (BUSY) when lock is held
        cli_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "research.archive.cli",
                "--warehouse-dir",
                str(cfg.warehouse_dir),
                "--source-data-dir",
                str(cfg.source_data_dir),
                "init",
            ],
            cwd=str(Path(__file__).resolve().parents[2]),
            env={**os.environ, "POLARS_MAX_THREADS": "2", "BT7H_LOCK_TIMEOUT_SEC": "0.3"},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert cli_proc.returncode == 3
        assert "BUSY" in cli_proc.stderr
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def test_v01_wp1a_config_guards_and_no_force_reverify(tmp_path: Path) -> None:
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)

    # Alias drift rejected
    with pytest.raises(ConfigError, match="Alias drift"):
        load_archive_config(
            env={
                "POLARS_MAX_THREADS": "2",
                "RESEARCH_WAREHOUSE_DIR": str(tmp_path / "other_warehouse"),
            },
            repo_root=repo_root,
            source_data_dir=source_data,
            warehouse_dir=tmp_path / "warehouse",
            mirror_dir=tmp_path / "mirror",
        )

    # UNC / SMB path rejected for DuckDB warehouse
    with pytest.raises(ConfigError, match="UNC/SMB"):
        load_archive_config(
            env={"POLARS_MAX_THREADS": "2"},
            repo_root=repo_root,
            source_data_dir=source_data,
            warehouse_dir=r"\\fileserver\share\bt7h-warehouse",
            mirror_dir=tmp_path / "mirror",
        )

    # Cloud-sync folder rejected for DuckDB warehouse
    with pytest.raises(ConfigError, match="cloud-sync"):
        load_archive_config(
            env={"POLARS_MAX_THREADS": "2"},
            repo_root=repo_root,
            source_data_dir=source_data,
            warehouse_dir=tmp_path / "Google Drive" / "bt7h-warehouse",
            mirror_dir=tmp_path / "mirror",
        )

    # Overlap with data/ rejected
    with pytest.raises(ConfigError, match="overlap"):
        load_archive_config(
            env={"POLARS_MAX_THREADS": "2"},
            repo_root=repo_root,
            source_data_dir=source_data,
            warehouse_dir=source_data / "warehouse",
            mirror_dir=tmp_path / "mirror",
        )

    # --force-reverify permanently removed from CLI
    with pytest.raises(SystemExit) as exc_info:
        cli_main(["verify", "--force-reverify"])
    assert exc_info.value.code == 2
