"""WP2A & R1B bounded daily 21:00 VN archive sync runner with shadow_capture & Stage/Exit Matrix."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psutil

from research.archive.backup import BackupError, export_to_gdrive, mirror_warehouse_to_local
from research.archive.cli import (
    DEFAULT_CONTRACTS,
    DEFAULT_TIMEFRAMES,
    discover_archive_contracts,
    run_sync,
)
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
    has_active_v3_campaigns,
)
from research.ops.shadow_capture import (
    CampaignCaptureSpec,
    DEFAULT_V3_CAMPAIGN_SPECS,
    ShadowCaptureReport,
    load_shadow_capture_state,
    run_shadow_capture,
    shadow_state_path,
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
    """Immutable JSON telemetry receipt emitted by every daily sync invocation."""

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
    shadow_capture: StageTiming | None = None

    def to_payload(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["receipt_path"] = str(self.receipt_path)
        return payload


def _current_rss_bytes() -> int:
    return int(psutil.Process(os.getpid()).memory_info().rss)


def _skipped_stage(
    status: str,
    detail: str,
    *,
    now_utc: int | None = None,
    metadata: dict[str, Any] | None = None,
) -> StageTiming:
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    return StageTiming(
        status=status,
        started_at_utc=ts,
        finished_at_utc=ts,
        duration_sec=0.0,
        detail=detail,
        metadata={} if metadata is None else dict(metadata),
    )


def _write_receipt(receipt: DailySyncReceipt) -> None:
    receipt.receipt_path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(receipt.receipt_path, receipt.to_payload())


def _record_shadow_attempt_failure(config: ArchiveConfig, *, now_utc: int, status: str) -> None:
    """Update ``last_attempt_*`` while preserving ``last_successful_capture_utc`` for UI display."""
    try:
        state = load_shadow_capture_state(config)
        state["last_attempt_utc"] = int(now_utc)
        state["last_attempt_status"] = status
        _atomic_write_json(shadow_state_path(config), state)
    except Exception:
        return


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
    enable_shadow_capture: bool = False,
    max_resource_guard_retries: int = 1,
    resource_guard_retry_delay_sec: float = 300.0,
    shadow_capture_fn: Callable[..., ShadowCaptureReport] | None = None,
    campaign_specs: Sequence[CampaignCaptureSpec] = DEFAULT_V3_CAMPAIGN_SPECS,
    sleep_fn: Callable[[float], None] = time.sleep,
    rss_bytes_override: int | None = None,
    available_ram_bytes_override: int | None = None,
    free_disk_bytes_override: int | None = None,
    live_app_detected_override: bool | None = None,
    milestone_telegram_sender: TelegramSender | None = None,
    milestone_toast_sender: ToastSender | None = None,
) -> DailySyncReceipt:
    """Execute bounded daily 21:00 VN sync enforcing DR-007b & DR-008 Stage/Exit Matrix."""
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
    shadow_stage = _skipped_stage(
        "SKIPPED_DISABLED" if not enable_shadow_capture else "SKIPPED",
        "Shadow capture disabled by flag" if not enable_shadow_capture else "Shadow capture not run",
        now_utc=started_utc,
    )
    mirror_stage = _skipped_stage("SKIPPED", "Mirror not run", now_utc=started_utc)
    gdrive_stage = _skipped_stage("SKIPPED", "Google Drive export not run", now_utc=started_utc)
    milestone_stage = _skipped_stage("SKIPPED", "Milestone alert check not run", now_utc=started_utc)

    avail_ram: int | None = None
    free_disk: int | None = None
    rss_breached = False
    final_status = "COMPLETED"
    shadow_report: ShadowCaptureReport | None = None
    shadow_failed_ordinary = False
    committed_gen_id: str | None = None
    committed_horizon_utc: int | None = None

    preflight_attempts = 0
    preflight_retried_after_sec = 0.0
    preflight_guard_reason: str | None = None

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
        # Preflight-only 1x RAM_LOW retry strictly BEFORE acquiring WarehouseWriterLock (DR-007b)
        eff_max_retries = max(0, int(max_resource_guard_retries))
        while True:
            preflight_attempts += 1
            try:
                _sample_guards()
                break
            except ResourceGuardError as exc:
                preflight_guard_reason = exc.reason
                if exc.reason == "RAM_LOW" and preflight_attempts <= eff_max_retries:
                    delay = max(0.0, float(resource_guard_retry_delay_sec))
                    preflight_retried_after_sec += delay
                    if delay > 0.0:
                        sleep_fn(delay)
                    continue
                raise

        # Verify exclusive lock availability up front so contention exits BUSY cleanly
        with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
            pass

        # Stage 1: Local read-only capture & atomic commit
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
        committed_gen_id = str(sync_res["generation_id"])
        committed_horizon_utc = int(sync_res["capture_horizon_utc"])
        local_stage = StageTiming(
            status=str(sync_res["status"]),
            started_at_utc=ls_start,
            finished_at_utc=ls_end,
            duration_sec=ls_dur,
            detail=f"Committed {sync_res['datasets_committed']} datasets ({sync_res['total_bars_committed']} bars)",
            metadata={
                "generation_id": committed_gen_id,
                "active_generation_id": sync_res["active_generation_id"],
                "manifest_sha256": sync_res["manifest_sha256"],
                "datasets_committed": sync_res["datasets_committed"],
                "total_bars_committed": sync_res["total_bars_committed"],
                "attempts": preflight_attempts,
                "retried_after_sec": preflight_retried_after_sec,
                "guard_reason": preflight_guard_reason,
            },
        )
        _sample_guards()

        # Stage 2: Separate opt-in gap healing probe
        if heal_gaps_requested:
            h_start = int(datetime.now(UTC).timestamp())
            h_mono = time.perf_counter()
            heal_res = heal_gaps(
                base_url="https://api.topstepx.com",
                token=None,
                contract_id=contracts[0],
                live_mode=False,
                timeframe=timeframes[0],
                start_ts=committed_horizon_utc - 3600,
                end_ts=committed_horizon_utc,
                capture_horizon_utc=committed_horizon_utc,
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

        # Stage 2b: Gated bt7h_v3 shadow capture (DR-008)
        if enable_shadow_capture:
            sc_start = int(datetime.now(UTC).timestamp())
            sc_mono = time.perf_counter()
            runner = run_shadow_capture if shadow_capture_fn is None else shadow_capture_fn
            try:
                shadow_report = runner(
                    config,
                    campaign_specs=campaign_specs,
                    capture_horizon_utc=committed_horizon_utc,
                )
            except ResourceGuardError as exc:
                sc_dur = round(time.perf_counter() - sc_mono, 6)
                sc_end = int(datetime.now(UTC).timestamp())
                shadow_stage = StageTiming(
                    status="STOPPED_RESOURCE_GUARD",
                    started_at_utc=sc_start,
                    finished_at_utc=sc_end,
                    duration_sec=sc_dur,
                    detail=str(exc),
                    metadata={"guard_reason": exc.reason},
                )
                _record_shadow_attempt_failure(config, now_utc=sc_end, status="STOPPED_RESOURCE_GUARD")
                raise
            except Exception as exc:
                sc_dur = round(time.perf_counter() - sc_mono, 6)
                sc_end = int(datetime.now(UTC).timestamp())
                shadow_stage = StageTiming(
                    status="FAILED",
                    started_at_utc=sc_start,
                    finished_at_utc=sc_end,
                    duration_sec=sc_dur,
                    detail=str(exc),
                    metadata={"error_type": type(exc).__name__},
                )
                shadow_failed_ordinary = True
                _record_shadow_attempt_failure(config, now_utc=sc_end, status="FAILED")
            else:
                sc_dur = round(time.perf_counter() - sc_mono, 6)
                sc_end = int(datetime.now(UTC).timestamp())
                camp_meta = {
                    cid: {
                        "verified": bool(s.verified),
                        "status": s.status,
                        "commit_id": s.commit_id,
                        "revision_seq": s.revision_seq,
                        "offered_count": s.offered_count,
                        "outcome_row_count": s.outcome_row_count,
                        "gate_na_fail_open_count": s.gate_na_fail_open_count,
                        "degraded_roots": dict(s.degraded_roots),
                    }
                    for cid, s in shadow_report.campaigns.items()
                }
                if shadow_report.status in {"FAILED", "BUSY_LOCK_CONTENTION"}:
                    shadow_failed_ordinary = True
                    shadow_stage = StageTiming(
                        status="FAILED" if shadow_report.status == "FAILED" else shadow_report.status,
                        started_at_utc=sc_start,
                        finished_at_utc=sc_end,
                        duration_sec=sc_dur,
                        detail=f"shadow_capture status={shadow_report.status}",
                        metadata={"campaigns": camp_meta, "errors": list(shadow_report.errors)},
                    )
                    _record_shadow_attempt_failure(config, now_utc=sc_end, status=shadow_stage.status)
                else:
                    shadow_stage = StageTiming(
                        status=shadow_report.status,
                        started_at_utc=sc_start,
                        finished_at_utc=sc_end,
                        duration_sec=sc_dur,
                        detail=f"shadow_capture status={shadow_report.status} gen={shadow_report.generation_id}",
                        metadata={"campaigns": camp_meta, "errors": list(shadow_report.errors)},
                    )
            _sample_guards()

        # Stage 3: Chained D: -> E: logical local mirror (runs even on ordinary shadow failure)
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
                    "snapshot_id": m_res.snapshot_id,
                    "snapshot_manifest_sha256": m_res.snapshot_manifest_sha256,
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
                        "snapshot_id": g_res.snapshot_id,
                        "snapshot_manifest_sha256": g_res.snapshot_manifest_sha256,
                    },
                )
                _sample_guards()

        if shadow_failed_ordinary:
            final_status = "PARTIAL_SHADOW_FAILED"
        elif shadow_report is not None and shadow_report.status == "PARTIAL_DEGRADED":
            final_status = "PARTIAL_SHADOW_DEGRADED"

    except ResourceGuardError as exc:
        final_status = "STOPPED_RESOURCE_GUARD"
        if local_stage.status == "NOT_STARTED":
            local_stage = _skipped_stage(
                "STOPPED_RESOURCE_GUARD",
                str(exc),
                metadata={
                    "attempts": preflight_attempts,
                    "retried_after_sec": preflight_retried_after_sec,
                    "guard_reason": exc.reason,
                },
            )
            shadow_stage = _skipped_stage("SKIPPED", "Skipped due to preflight resource guard stop")
        else:
            if shadow_stage.status != "STOPPED_RESOURCE_GUARD" and enable_shadow_capture and shadow_report is None:
                shadow_stage = _skipped_stage("STOPPED_RESOURCE_GUARD", str(exc))
            if mirror_stage.status in {"NOT_STARTED", "SKIPPED"}:
                mirror_stage = _skipped_stage(
                    "SKIPPED",
                    f"Skipped heavy backup after post-start ResourceGuardError: {exc}",
                )
            if gdrive_stage.status in {"NOT_STARTED", "SKIPPED"}:
                gdrive_stage = _skipped_stage(
                    "SKIPPED",
                    "Skipped heavy backup after post-start ResourceGuardError",
                )
            milestone_stage = _skipped_stage(
                "SKIPPED",
                "Suppressed after post-start ResourceGuardError",
            )
    except WarehouseLockBusyError as exc:
        final_status = "BUSY_LOCK_CONTENTION"
        local_stage = _skipped_stage(
            "BUSY_LOCK_CONTENTION",
            str(exc),
            metadata={
                "attempts": preflight_attempts,
                "retried_after_sec": preflight_retried_after_sec,
                "guard_reason": preflight_guard_reason,
            },
        )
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

    # Stage 5: Non-fatal clean OOS milestone alert check & dispatch (DR-008 matrix)
    if final_status == "PARTIAL_SHADOW_FAILED":
        milestone_stage = _skipped_stage(
            "SKIPPED",
            "Suppressed: shadow_capture failed on current attempt",
        )
    elif final_status in {"COMPLETED", "PARTIAL_SHADOW_DEGRADED"}:
        v3_present = False
        try:
            v3_present = has_active_v3_campaigns(config.duckdb_path)
        except Exception:
            v3_present = False

        if not enable_shadow_capture and v3_present:
            milestone_stage = _skipped_stage(
                "SKIPPED_DISABLED",
                "v3 milestone alerts skipped because enable_shadow_capture=False",
            )
        else:
            ma_start = int(datetime.now(UTC).timestamp())
            ma_mono = time.perf_counter()
            current_camp_map: dict[str, dict[str, Any]] | None = None
            if shadow_report is not None:
                current_camp_map = {
                    cid: {
                        "verified": bool(s.verified),
                        "status": s.status,
                        "commit_id": s.commit_id,
                    }
                    for cid, s in shadow_report.campaigns.items()
                }
            try:
                ma_res = evaluate_and_dispatch_milestone_alerts(
                    config,
                    telegram_sender=milestone_telegram_sender,
                    toast_sender=milestone_toast_sender,
                    enable_shadow_capture=enable_shadow_capture if v3_present else None,
                    current_shadow_status=shadow_report.status if shadow_report is not None else None,
                    current_campaign_results=current_camp_map,
                    active_generation_id=committed_gen_id,
                    capture_horizon_utc=committed_horizon_utc,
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
                        "per_campaign_results": ma_res.per_campaign_results,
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
        shadow_capture=shadow_stage,
    )
    _write_receipt(receipt)
    return receipt


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m research.ops.daily_sync",
        description="Bounded daily 21:00 VN archive sync, shadow capture, mirror, and Tier-3 export runner.",
    )
    parser.add_argument("--warehouse-dir", default=None)
    parser.add_argument("--mirror-dir", default=None)
    parser.add_argument("--gdrive-dir", default=None)
    parser.add_argument("--source-data-dir", default=None)
    parser.add_argument("--external-alert-dir", default=None)
    parser.add_argument(
        "--contracts",
        default=None,
        help=(
            "Comma-separated contract IDs; defaults to dynamic 7-root discovery "
            "(fallback DEFAULT_CONTRACTS)"
        ),
    )
    parser.add_argument("--timeframes", default=",".join(DEFAULT_TIMEFRAMES))
    parser.add_argument("--capture-horizon-utc", type=int, default=None)
    parser.add_argument("--heal-gaps", action="store_true")
    parser.add_argument("--non-concurrent-verified", action="store_true")
    parser.add_argument("--skip-mirror", action="store_true")
    parser.add_argument("--skip-gdrive-export", action="store_true")
    parser.add_argument("--retain-mirror-generations", type=int, default=3)
    parser.add_argument("--enable-shadow-capture", action="store_true")
    parser.add_argument("--max-resource-guard-retries", type=int, default=1)
    parser.add_argument("--resource-guard-retry-delay-sec", type=float, default=300.0)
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
            external_alert_dir=args.external_alert_dir,
        )
    except ConfigError as exc:
        print(json.dumps({"error": "ConfigError", "detail": str(exc)}), file=sys.stderr)
        return EXIT_ERROR

    parsed_contracts = (
        [c.strip() for c in args.contracts.split(",") if c.strip()]
        if args.contracts is not None
        else []
    )
    if parsed_contracts:
        contracts = parsed_contracts
    else:
        discovered = discover_archive_contracts(
            config.source_data_dir,
            provider="topstepx",
            live_mode=False,
        )
        contracts = list(discovered) if discovered else list(DEFAULT_CONTRACTS)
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
        enable_shadow_capture=bool(args.enable_shadow_capture),
        max_resource_guard_retries=args.max_resource_guard_retries,
        resource_guard_retry_delay_sec=args.resource_guard_retry_delay_sec,
    )
    print(json.dumps(receipt.to_payload(), indent=2, sort_keys=True))
    if receipt.status in {"COMPLETED", "PARTIAL_SHADOW_DEGRADED"}:
        return EXIT_OK
    if receipt.status == "BUSY_LOCK_CONTENTION":
        return EXIT_LOCK_BUSY
    if receipt.status == "STOPPED_RESOURCE_GUARD":
        return EXIT_RESOURCE_GUARD
    return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
