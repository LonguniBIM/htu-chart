"""WP2A bounded daily 21:00 VN archive sync runner with separate timing & resource receipts."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psutil

from research.archive.backup import BackupError, export_to_gdrive, mirror_warehouse_to_local
from research.archive.cli import DEFAULT_CONTRACTS, DEFAULT_TIMEFRAMES, run_sync
from research.archive.config import (
    ArchiveConfig,
    ConfigError,
    ResourceGuardError,
    check_resource_guards,
    load_archive_config,
    verify_polars_thread_pool,
)
from research.archive.healer import detect_live_app_running, heal_gaps
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import PublishError, _atomic_write_json
from research.ops.milestone_alerts import (
    TelegramSender,
    ToastSender,
    evaluate_and_dispatch_milestone_alerts,
)

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_LOCK_BUSY = 3
EXIT_RESOURCE_GUARD = 4


@dataclass(frozen=True)
class StageTiming:
    """Isolated timing and outcome for one stage of the daily sync pipeline."""

    status: str
    started_at_utc: int
    finished_at_utc: int
    duration_sec: float
    detail: str
    metadata: dict[str, Any]


@dataclass(frozen=True)
class DailySyncReceipt:
    """Immutable JSON telemetry receipt emitted by every WP2A daily sync invocation."""

    schema_version: str
    run_id: str
    status: str
    started_at_utc: int
    finished_at_utc: int
    total_duration_sec: float
    polars_max_threads: int
    duckdb_memory_limit: str
    duckdb_threads: int
    peak_rss_bytes: int
    rss_stop_bytes: int
    rss_breached: bool
    available_ram_bytes: int | None
    free_disk_bytes: int | None
    live_app_detected: bool
    local_sync: StageTiming
    heal: StageTiming
    mirror: StageTiming
    gdrive_export: StageTiming
    milestone_alerts: StageTiming
    receipt_path: Path

    def to_payload(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["receipt_path"] = str(self.receipt_path)
        return payload


def _current_rss_bytes() -> int:
    return int(psutil.Process(os.getpid()).memory_info().rss)


def _skipped_stage(status: str, detail: str, *, now_utc: int | None = None) -> StageTiming:
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    return StageTiming(
        status=status,
        started_at_utc=ts,
        finished_at_utc=ts,
        duration_sec=0.0,
        detail=detail,
        metadata={},
    )


def _write_receipt(config: ArchiveConfig, receipt: DailySyncReceipt) -> None:
    receipt.receipt_path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(receipt.receipt_path, receipt.to_payload())


def run_daily_sync(
    config: ArchiveConfig,
    *,
    contracts: Sequence[str] = DEFAULT_CONTRACTS,
    timeframes: Sequence[str] = DEFAULT_TIMEFRAMES,
    capture_horizon_utc: int | None = None,
    heal_gaps_requested: bool = False,
    non_concurrent_verified: bool = False,
    chain_mirror: bool = True,
    chain_gdrive_export: bool = True,
    retain_mirror_generations: int = 3,
    rss_bytes_override: int | None = None,
    available_ram_bytes_override: int | None = None,
    free_disk_bytes_override: int | None = None,
    live_app_detected_override: bool | None = None,
    milestone_telegram_sender: TelegramSender | None = None,
    milestone_toast_sender: ToastSender | None = None,
) -> DailySyncReceipt:
    """Execute bounded daily 21:00 VN sync with separate local/heal timing and chained backups."""
    run_id = f"daily_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    started_utc = int(datetime.now(UTC).timestamp())
    t0_mono = time.perf_counter()
    receipt_path = config.ops_dir / "daily_receipts" / f"{run_id}.json"

    polars_threads = verify_polars_thread_pool()
    peak_rss = _current_rss_bytes() if rss_bytes_override is None else int(rss_bytes_override)
    live_app = (
        detect_live_app_running()
        if live_app_detected_override is None
        else bool(live_app_detected_override)
    )

    local_stage = _skipped_stage("NOT_STARTED", "Not started", now_utc=started_utc)
    heal_stage = _skipped_stage("SKIPPED_NOT_REQUESTED", "Gap healing not requested", now_utc=started_utc)
    mirror_stage = _skipped_stage("SKIPPED", "Mirror not run", now_utc=started_utc)
    gdrive_stage = _skipped_stage("SKIPPED", "Google Drive export not run", now_utc=started_utc)
    milestone_stage = _skipped_stage("SKIPPED", "Milestone alert check not run", now_utc=started_utc)

    avail_ram: int | None = None
    free_disk: int | None = None
    rss_breached = False
    final_status = "COMPLETED"

    def _sample_guards() -> None:
        nonlocal peak_rss, avail_ram, free_disk, rss_breached
        curr_rss = _current_rss_bytes() if rss_bytes_override is None else int(rss_bytes_override)
        peak_rss = max(peak_rss, curr_rss)
        try:
            snap = check_resource_guards(
                config,
                rss_bytes=curr_rss,
                available_ram_bytes=available_ram_bytes_override,
                free_disk_bytes=free_disk_bytes_override,
            )
            avail_ram = snap.available_ram_bytes
            free_disk = snap.free_disk_bytes
        except ResourceGuardError:
            if curr_rss >= config.rss_stop_bytes:
                rss_breached = True
            raise

    try:
        # Preflight resource check before acquiring warehouse lock
        _sample_guards()

        # Verify exclusive lock availability up front so contention exits BUSY cleanly
        with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
            pass

        # Stage 1: Local read-only capture & atomic commit (strictly separated from network heal timing)
        ls_start = int(datetime.now(UTC).timestamp())
        ls_mono = time.perf_counter()
        sync_res = run_sync(
            config,
            contracts=contracts,
            timeframes=timeframes,
            capture_horizon_utc=capture_horizon_utc,
            heal_gaps_requested=False,
        )
        ls_dur = round(time.perf_counter() - ls_mono, 6)
        ls_end = int(datetime.now(UTC).timestamp())
        local_stage = StageTiming(
            status=str(sync_res["status"]),
            started_at_utc=ls_start,
            finished_at_utc=ls_end,
            duration_sec=ls_dur,
            detail=f"Committed {sync_res['datasets_committed']} datasets ({sync_res['total_bars_committed']} bars)",
            metadata={
                "generation_id": sync_res["generation_id"],
                "active_generation_id": sync_res["active_generation_id"],
                "manifest_sha256": sync_res["manifest_sha256"],
                "datasets_committed": sync_res["datasets_committed"],
                "total_bars_committed": sync_res["total_bars_committed"],
            },
        )
        _sample_guards()

        # Stage 2: Separate opt-in gap healing probe (never conflated with local sync timing)
        if heal_gaps_requested:
            h_start = int(datetime.now(UTC).timestamp())
            h_mono = time.perf_counter()
            eff_horizon = int(sync_res["capture_horizon_utc"])
            heal_res = heal_gaps(
                base_url="https://api.topstepx.com",
                token=None,
                contract_id=contracts[0],
                live_mode=False,
                timeframe=timeframes[0],
                start_ts=eff_horizon - 3600,
                end_ts=eff_horizon,
                capture_horizon_utc=eff_horizon,
                non_concurrent_verified=non_concurrent_verified,
                live_app_detector=lambda: live_app,
            )
            h_dur = round(time.perf_counter() - h_mono, 6)
            h_end = int(datetime.now(UTC).timestamp())
            heal_stage = StageTiming(
                status=heal_res.status,
                started_at_utc=h_start,
                finished_at_utc=h_end,
                duration_sec=h_dur,
                detail=heal_res.detail,
                metadata={
                    "requests_made": heal_res.requests_made,
                    "retry_429_count": heal_res.retry_429_count,
                },
            )
            _sample_guards()

        committed_gen_id = str(sync_res["generation_id"])

        # Stage 3: Chained D: -> E: logical local mirror
        if chain_mirror:
            m_start = int(datetime.now(UTC).timestamp())
            m_mono = time.perf_counter()
            m_res = mirror_warehouse_to_local(
                config,
                generation_id=committed_gen_id,
                retain_generations=retain_mirror_generations,
            )
            m_dur = round(time.perf_counter() - m_mono, 6)
            m_end = int(datetime.now(UTC).timestamp())
            mirror_stage = StageTiming(
                status="MIRRORED",
                started_at_utc=m_start,
                finished_at_utc=m_end,
                duration_sec=m_dur,
                detail=f"Mirrored {m_res.mirrored_generation_id} ({m_res.verified_files} files verified)",
                metadata={
                    "topology_class": m_res.topology_class,
                    "mirrored_generation_id": m_res.mirrored_generation_id,
                    "verified_files": m_res.verified_files,
                    "retained_generations": list(m_res.retained_generations),
                },
            )
            _sample_guards()

        # Stage 4: Chained Tier-3 Google Drive sync-folder export (LOCAL_EXPORT_READY)
        if chain_gdrive_export:
            if config.gdrive_backup_dir is None:
                gdrive_stage = _skipped_stage(
                    "SKIPPED_UNCONFIGURED",
                    "BT7H_GDRIVE_BACKUP_DIR not configured",
                )
            else:
                g_start = int(datetime.now(UTC).timestamp())
                g_mono = time.perf_counter()
                g_res = export_to_gdrive(config, generation_id=committed_gen_id)
                g_dur = round(time.perf_counter() - g_mono, 6)
                g_end = int(datetime.now(UTC).timestamp())
                gdrive_stage = StageTiming(
                    status=g_res.state,
                    started_at_utc=g_start,
                    finished_at_utc=g_end,
                    duration_sec=g_dur,
                    detail=f"Exported {g_res.generation_id} (contains_duckdb={g_res.contains_duckdb})",
                    metadata={
                        "off_device_protected": g_res.off_device_protected,
                        "bundle_path": str(g_res.bundle_path),
                        "bundle_sha256": g_res.bundle_sha256,
                        "contains_duckdb": g_res.contains_duckdb,
                    },
                )
                _sample_guards()

    except ResourceGuardError as exc:
        final_status = "STOPPED_RESOURCE_GUARD"
        if local_stage.status == "NOT_STARTED":
            local_stage = _skipped_stage("STOPPED_RESOURCE_GUARD", str(exc))
        else:
            mirror_stage = StageTiming(
                status=mirror_stage.status,
                started_at_utc=mirror_stage.started_at_utc,
                finished_at_utc=mirror_stage.finished_at_utc,
                duration_sec=mirror_stage.duration_sec,
                detail=f"{mirror_stage.detail} | ResourceGuardError: {exc}",
                metadata=mirror_stage.metadata,
            )
    except WarehouseLockBusyError as exc:
        final_status = "BUSY_LOCK_CONTENTION"
        local_stage = _skipped_stage("BUSY_LOCK_CONTENTION", str(exc))
    except (PublishError, BackupError, ConfigError, FileNotFoundError, ValueError) as exc:
        final_status = "FAILED"
        if local_stage.status == "NOT_STARTED":
            local_stage = _skipped_stage("FAILED", str(exc))
        else:
            mirror_stage = StageTiming(
                status="FAILED",
                started_at_utc=mirror_stage.started_at_utc,
                finished_at_utc=int(datetime.now(UTC).timestamp()),
                duration_sec=mirror_stage.duration_sec,
                detail=str(exc),
                metadata=mirror_stage.metadata,
            )

    # Stage 5: Non-fatal clean OOS milestone alert check & dispatch (< 1s when no new alert)
    if final_status == "COMPLETED":
        ma_start = int(datetime.now(UTC).timestamp())
        ma_mono = time.perf_counter()
        try:
            ma_res = evaluate_and_dispatch_milestone_alerts(
                config,
                telegram_sender=milestone_telegram_sender,
                toast_sender=milestone_toast_sender,
            )
            ma_dur = round(time.perf_counter() - ma_mono, 6)
            ma_end = int(datetime.now(UTC).timestamp())
            detail_parts = [f"status={ma_res.status}"]
            if ma_res.campaign_id:
                detail_parts.append(f"campaign={ma_res.campaign_id}")
            if ma_res.triggered_milestones:
                detail_parts.append(f"triggered={','.join(ma_res.triggered_milestones)}")
            if ma_res.errors:
                detail_parts.append(f"errors={'; '.join(ma_res.errors)}")
            milestone_stage = StageTiming(
                status=ma_res.status,
                started_at_utc=ma_start,
                finished_at_utc=ma_end,
                duration_sec=ma_dur,
                detail=" | ".join(detail_parts),
                metadata={
                    "campaign_id": ma_res.campaign_id,
                    "ready_milestones": list(ma_res.ready_milestones),
                    "already_sent_milestones": list(ma_res.already_sent_milestones),
                    "triggered_milestones": list(ma_res.triggered_milestones),
                    "metrics": ma_res.progress.to_metrics_dict() if ma_res.progress else None,
                    "dispatches": list(ma_res.dispatches),
                    "errors": list(ma_res.errors),
                    "ledger_path": str(ma_res.ledger_path),
                },
            )
        except Exception as exc:
            ma_dur = round(time.perf_counter() - ma_mono, 6)
            ma_end = int(datetime.now(UTC).timestamp())
            milestone_stage = StageTiming(
                status="DISPATCH_ERROR",
                started_at_utc=ma_start,
                finished_at_utc=ma_end,
                duration_sec=ma_dur,
                detail=f"Milestone alert stage error (non-fatal): {exc}",
                metadata={"errors": [str(exc)]},
            )

    finished_utc = int(datetime.now(UTC).timestamp())
    total_dur = round(time.perf_counter() - t0_mono, 6)

    receipt = DailySyncReceipt(
        schema_version="bt7h.ops.daily_sync_receipt.v1",
        run_id=run_id,
        status=final_status,
        started_at_utc=started_utc,
        finished_at_utc=finished_utc,
        total_duration_sec=total_dur,
        polars_max_threads=polars_threads,
        duckdb_memory_limit=config.duckdb_memory_limit,
        duckdb_threads=config.duckdb_threads,
        peak_rss_bytes=peak_rss,
        rss_stop_bytes=config.rss_stop_bytes,
        rss_breached=rss_breached,
        available_ram_bytes=avail_ram,
        free_disk_bytes=free_disk,
        live_app_detected=live_app,
        local_sync=local_stage,
        heal=heal_stage,
        mirror=mirror_stage,
        gdrive_export=gdrive_stage,
        milestone_alerts=milestone_stage,
        receipt_path=receipt_path,
    )
    _write_receipt(config, receipt)
    return receipt


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m research.ops.daily_sync",
        description="WP2A bounded daily 21:00 VN archive sync, mirror, and Tier-3 export runner.",
    )
    parser.add_argument("--warehouse-dir", default=None)
    parser.add_argument("--mirror-dir", default=None)
    parser.add_argument("--gdrive-dir", default=None)
    parser.add_argument("--source-data-dir", default=None)
    parser.add_argument("--contracts", default=",".join(DEFAULT_CONTRACTS))
    parser.add_argument("--timeframes", default=",".join(DEFAULT_TIMEFRAMES))
    parser.add_argument("--capture-horizon-utc", type=int, default=None)
    parser.add_argument("--heal-gaps", action="store_true")
    parser.add_argument("--non-concurrent-verified", action="store_true")
    parser.add_argument("--skip-mirror", action="store_true")
    parser.add_argument("--skip-gdrive-export", action="store_true")
    parser.add_argument("--retain-mirror-generations", type=int, default=3)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        config = load_archive_config(
            warehouse_dir=args.warehouse_dir,
            mirror_dir=args.mirror_dir,
            gdrive_backup_dir=args.gdrive_dir,
            source_data_dir=args.source_data_dir,
        )
    except ConfigError as exc:
        print(json.dumps({"error": "ConfigError", "detail": str(exc)}), file=sys.stderr)
        return EXIT_ERROR

    contracts = [c.strip() for c in args.contracts.split(",") if c.strip()]
    timeframes = [t.strip() for t in args.timeframes.split(",") if t.strip()]
    receipt = run_daily_sync(
        config,
        contracts=contracts,
        timeframes=timeframes,
        capture_horizon_utc=args.capture_horizon_utc,
        heal_gaps_requested=bool(args.heal_gaps),
        non_concurrent_verified=bool(args.non_concurrent_verified),
        chain_mirror=not bool(args.skip_mirror),
        chain_gdrive_export=not bool(args.skip_gdrive_export),
        retain_mirror_generations=args.retain_mirror_generations,
    )
    print(json.dumps(receipt.to_payload(), indent=2, sort_keys=True))
    if receipt.status == "COMPLETED":
        return EXIT_OK
    if receipt.status == "BUSY_LOCK_CONTENTION":
        return EXIT_LOCK_BUSY
    if receipt.status == "STOPPED_RESOURCE_GUARD":
        return EXIT_RESOURCE_GUARD
    return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
