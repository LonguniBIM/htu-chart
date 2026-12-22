"""WP2A B04 / IG-09: Daily 21:00 VN runner, telemetry receipts, coexistence gate, and scheduler dry-run."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import threading
import time
from dataclasses import replace
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path, load_archive_config
from research.archive.lock import WarehouseWriterLock
from research.ops.coexistence_b04 import run_b04_coexistence_benchmark
from research.ops.daily_sync import run_daily_sync

ensure_backend_engine_on_path()

from app.engine.session_calendar import NY_TZ  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _create_source_fixture(source_data_dir: Path, start_ts: int, count: int = 30) -> int:
    """Create a minimal read-only SQLite + Parquet source dataset in tmp_path."""
    source_data_dir.mkdir(parents=True, exist_ok=True)
    db_path = source_data_dir / "metadata.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS coverage_intervals (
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
            "INSERT INTO coverage_intervals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("topstepx", 0, "CON.F.US.MES.Z26", "1m", start_ts, start_ts + count * 60, "COMPLETE", 0, 0, 0, start_ts + count * 60),
        )
        conn.commit()
    finally:
        conn.close()

    pq_dir = source_data_dir / "parquet" / "topstepx" / "sim" / "CON.F.US.MES.Z26"
    pq_dir.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "time": pa.array([start_ts + i * 60 for i in range(count)], type=pa.int64()),
            "open": pa.array([6000.0 + i * 0.25 for i in range(count)], type=pa.float64()),
            "high": pa.array([6000.5 + i * 0.25 for i in range(count)], type=pa.float64()),
            "low": pa.array([5999.5 + i * 0.25 for i in range(count)], type=pa.float64()),
            "close": pa.array([6000.25 + i * 0.25 for i in range(count)], type=pa.float64()),
            "volume": pa.array([10.0 + i for i in range(count)], type=pa.float64()),
            "is_closed": pa.array([True for _ in range(count)], type=pa.bool_()),
        }
    )
    pq.write_table(table, pq_dir / "1m.parquet", compression="zstd")
    return start_ts + count * 60


def _make_cfg(tmp_path: Path, *, with_gdrive: bool = True) -> ArchiveConfig:
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)
    gdrive_dir = (tmp_path / "gdrive_export") if with_gdrive else None
    cfg = load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=tmp_path / "d_warehouse",
        mirror_dir=tmp_path / "e_mirror",
        gdrive_backup_dir=gdrive_dir,
    )
    return replace(cfg, min_free_ram_bytes=0, lock_timeout_sec=0.2)


def test_wp2a_daily_sync_separate_timing_chained_mirror_gdrive_and_heal_deferral(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, with_gdrive=True)
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    horizon = _create_source_fixture(cfg.source_data_dir, t0, count=20)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    receipt = run_daily_sync(
        cfg,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon,
        heal_gaps_requested=True,
        non_concurrent_verified=False,
        chain_mirror=True,
        chain_gdrive_export=True,
        live_app_detected_override=True,
    )
    assert receipt.status == "COMPLETED"
    assert receipt.polars_max_threads == 2
    assert receipt.duckdb_memory_limit == "2GiB"
    assert receipt.rss_breached is False
    assert receipt.local_sync.status == "COMMITTED"
    assert receipt.local_sync.metadata["datasets_committed"] == 1
    assert receipt.heal.status == "HEAL_DEFERRED_NO_SHARED_BUDGET"
    assert receipt.mirror.status == "MIRRORED"
    assert receipt.mirror.metadata["verified_files"] == 1
    assert receipt.gdrive_export.status == "LOCAL_EXPORT_READY"
    assert receipt.gdrive_export.metadata["contains_duckdb"] is False
    assert receipt.receipt_path.is_file()

    persisted = json.loads(receipt.receipt_path.read_text(encoding="utf-8"))
    assert persisted["run_id"] == receipt.run_id
    assert persisted["local_sync"]["status"] == "COMMITTED"
    assert persisted["heal"]["status"] == "HEAL_DEFERRED_NO_SHARED_BUDGET"


def test_wp2a_daily_sync_graceful_stop_on_rss_guard_and_busy_lock(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, with_gdrive=False)
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    horizon = _create_source_fixture(cfg.source_data_dir, t0, count=10)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    # 4 GiB RSS stop threshold breach -> clean STOPPED_RESOURCE_GUARD receipt
    rss_receipt = run_daily_sync(
        cfg,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon,
        rss_bytes_override=cfg.rss_stop_bytes,
    )
    assert rss_receipt.status == "STOPPED_RESOURCE_GUARD"
    assert rss_receipt.rss_breached is True
    assert rss_receipt.receipt_path.is_file()

    # Exclusive lock held -> clean BUSY_LOCK_CONTENTION receipt
    with WarehouseWriterLock(cfg.lock_path, timeout_sec=1.0):
        busy_receipt = run_daily_sync(
            cfg,
            contracts=("CON.F.US.MES.Z26",),
            timeframes=("1m",),
            capture_horizon_utc=horizon,
        )
    assert busy_receipt.status == "BUSY_LOCK_CONTENTION"
    assert busy_receipt.receipt_path.is_file()


def test_wp2a_b04_coexistence_gate_pass_and_fail_detection() -> None:
    state = {"extra_delay_sec": 0.0, "fail_requests": False}

    class _MockChartHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if state["extra_delay_sec"] > 0:
                time.sleep(state["extra_delay_sec"])
            if state["fail_requests"]:
                self.send_response(503)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')

        def log_message(self, format: str, *args: object) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), _MockChartHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    url = f"http://127.0.0.1:{port}/api/status"

    try:
        # Case 1: Clean coexistence (0 added drops, bounded latency)
        state["extra_delay_sec"] = 0.015
        state["fail_requests"] = False
        pass_report = run_b04_coexistence_benchmark(
            url,
            batch_fn=lambda: time.sleep(0.05),
            baseline_samples=10,
            concurrent_max_samples=12,
            min_concurrent_samples=8,
            probe_interval_sec=0.005,
            max_p95_increase_pct=25.0,
        )
        assert pass_report.gate_status == "PASSED", pass_report.failure_reasons
        assert pass_report.added_disconnects_or_drops == 0
        assert pass_report.polars_max_threads == 2

        # Case 2: Latency degradation (> 10% p95 increase) -> FAILED
        def _slow_during_batch() -> None:
            state["extra_delay_sec"] = 0.045
            time.sleep(0.25)

        state["extra_delay_sec"] = 0.010
        state["fail_requests"] = False
        slow_report = run_b04_coexistence_benchmark(
            url,
            batch_fn=_slow_during_batch,
            baseline_samples=8,
            concurrent_max_samples=10,
            min_concurrent_samples=6,
            probe_interval_sec=0.005,
            max_p95_increase_pct=10.0,
        )
        assert slow_report.gate_status == "FAILED"
        assert any("p95 latency increase" in r for r in slow_report.failure_reasons)

        # Case 3: Dropped connection / 503 during batch -> FAILED
        def _drop_during_batch() -> None:
            state["fail_requests"] = True
            time.sleep(0.15)

        state["extra_delay_sec"] = 0.005
        state["fail_requests"] = False
        drop_report = run_b04_coexistence_benchmark(
            url,
            batch_fn=_drop_during_batch,
            baseline_samples=8,
            concurrent_max_samples=10,
            min_concurrent_samples=6,
            probe_interval_sec=0.005,
        )
        assert drop_report.gate_status == "FAILED"
        assert drop_report.added_disconnects_or_drops > 0
    finally:
        server.shutdown()
        server.server_close()


def test_wp2a_install_scheduler_ps1_dryrun_spec() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    script = repo_root / "research" / "ops" / "install_scheduler.ps1"
    assert script.is_file()
    proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(script),
            "-Mode",
            "DryRun",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    spec = json.loads(proc.stdout)
    assert spec["trigger_daily_time"] == "21:00"
    assert spec["timezone"] == "Asia/Ho_Chi_Minh"
    assert spec["start_when_available"] is True
    assert spec["polars_max_threads"] == 2
    assert spec["duckdb_memory_limit"] == "2GiB"
    assert spec["rss_stop_threshold"] == "4GiB"
    assert "bt7h-research-venv" in spec["python_exe"]


def test_b04_unbounded_concurrent_samples_and_min_available_ram() -> None:
    """Contract: max_concurrent_samples=None probes past legacy cap 60 until stop_event is set and records min_available_ram_bytes.
    Defect caught: Truncating long B04 coexistence runs at 60 samples or omitting minimum OS RAM telemetry.
    """

    class _FastHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')

        def log_message(self, format: str, *args: object) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), _FastHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    url = f"http://127.0.0.1:{port}/api/status"

    try:
        report = run_b04_coexistence_benchmark(
            url,
            batch_fn=lambda: {"min_available_ram_bytes": 123_456_789},
            baseline_samples=3,
            max_concurrent_samples=None,
            min_concurrent_samples=65,
            probe_interval_sec=0.0,
            max_p95_increase_pct=500.0,
        )
        assert report.concurrent.samples >= 65
        assert report.min_available_ram_bytes is not None
        assert report.min_available_ram_bytes <= 123_456_789
    finally:
        server.shutdown()
        server.server_close()
