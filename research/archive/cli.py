"""CLI entrypoint for WP1A/WP1B local research archive, recovery, finalization, and backups."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.backup import (
    BackupError,
    confirm_remote_gdrive,
    export_to_gdrive,
    mirror_warehouse_to_local,
    restore_from_mirror,
)
from research.archive.catalog import (
    init_catalog,
    list_calendar_events,
    list_catalog_tables,
    list_causal_signal_features,
    list_finalization_records,
    list_policy_definitions,
    list_rollover_ledger,
    open_catalog,
)
from research.archive.config import (
    ArchiveConfig,
    ConfigError,
    ResourceGuardError,
    ensure_backend_engine_on_path,
    load_archive_config,
)
from research.archive.coverage import audit_coverage, check_timeframe_parity
from research.archive.healer import heal_gaps, load_and_merge_staging_import
from research.archive.lifecycle import (
    LifecycleError,
    finalize_contract,
    supersede_generation,
)
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import (
    PublishDatasetInput,
    PublishError,
    publish_generation,
    set_explicit_rollback,
    verify_warehouse,
)
from research.archive.recover import (
    RecoveryError,
    rebuild_catalog_only,
    recover_warehouse,
)
from research.archive.source_adapter import capture_parquet_dataset, snapshot_sqlite_metadata
from research.features.policies import seed_policy_definitions
from research.roll.calendar_seed import seed_calendar_events
from research.roll.rollover import RolloverError

ensure_backend_engine_on_path()

from app.engine.instruments import ALL_ROOT_SYMBOLS, infer_root_symbol, validate_root_symbol  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    bucket_bounds,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
)

DEFAULT_CONTRACTS = (
    "CON.F.US.MES.Z26",
    "CON.F.US.MNQ.Z26",
    "CON.F.US.MYM.Z26",
    "CON.F.US.MGC.G27",
)
DEFAULT_TIMEFRAMES = ("1m", "5m", "15m")


def discover_archive_contracts(
    source_data_dir: Path,
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
) -> tuple[str, ...]:
    """Discover all contract directories under ``data/parquet/<provider>/<mode>/`` across all 7 roots.

    Resolves TopstepX FX aliases (``EU6/BP6/DA6`` -> ``6E/6B/6A``) via ``infer_root_symbol``
    and returns sorted contract IDs. Only directories containing at least one ``*.parquet`` file
    are included.
    """
    mode_label = "live" if live_mode else "sim"
    root_dir = Path(source_data_dir) / "parquet" / provider.strip().lower() / mode_label
    if not root_dir.is_dir():
        return ()

    allowed_roots = set(ALL_ROOT_SYMBOLS)
    discovered: set[str] = set()
    for entry in root_dir.iterdir():
        if not entry.is_dir():
            continue
        contract_id = entry.name.strip().upper()
        if not contract_id:
            continue
        canonical_root = infer_root_symbol(contract_id)
        if canonical_root not in allowed_roots:
            continue
        if any(p.is_file() for p in entry.glob("*.parquet")):
            discovered.add(contract_id)
    return tuple(sorted(discovered))


def _parse_staging_import_arg(spec: str) -> tuple[str, str, Path]:
    parts = spec.split(":", 2)
    if len(parts) != 3 or not parts[0].strip() or not parts[1].strip() or not parts[2].strip():
        raise ValueError(
            f"Invalid --staging-import {spec!r}; expected CONTRACT_ID:TIMEFRAME:PATH"
        )
    return parts[0].strip().upper(), normalize_timeframe(parts[1].strip()), Path(parts[2].strip())


def _default_capture_horizon(timeframes: Sequence[str], *, now_utc: int | None = None) -> int:
    anchor = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    return min(latest_closed_bucket_end_utc(anchor, tf) for tf in timeframes)


def _init_warehouse_dirs(config: ArchiveConfig) -> None:
    for d in (
        config.warehouse_dir,
        config.locks_dir,
        config.staging_dir,
        config.generations_dir,
        config.manifests_dir,
        config.catalog_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)


def run_init(config: ArchiveConfig) -> dict[str, Any]:
    """Initialize warehouse directory tree and minimal archive-only DuckDB catalog."""
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        _init_warehouse_dirs(config)
        init_catalog(config)
    return {
        "status": "INITIALIZED",
        "warehouse_dir": str(config.warehouse_dir),
        "duckdb_path": str(config.duckdb_path),
        "polars_max_threads": config.polars_max_threads,
    }


def _prepare_sync_inputs(
    config: ArchiveConfig,
    *,
    provider: str,
    live_mode: bool,
    contracts: Sequence[str],
    timeframes: Sequence[str],
    eff_horizon: int,
    staging_imports: Sequence[tuple[str, str, Path]],
    probe_report_path: Path | None,
) -> tuple[list[PublishDatasetInput], dict[str, Any]]:
    sqlite_snap = snapshot_sqlite_metadata(config.source_metadata_db)
    staging_map = {(c.upper(), normalize_timeframe(tf)): p for c, tf, p in staging_imports}
    norm_tfs = tuple(normalize_timeframe(tf) for tf in timeframes)

    publish_inputs: list[PublishDatasetInput] = []
    parity_summaries: dict[str, Any] = {}

    for raw_contract in contracts:
        contract_id = raw_contract.strip().upper()
        root_symbol = validate_root_symbol(contract_id, None)
        bars_by_tf_for_parity: dict[str, Sequence[OHLCVBar]] = {}

        for tf in norm_tfs:
            captured = capture_parquet_dataset(
                config.source_data_dir,
                provider=provider,
                live_mode=live_mode,
                contract_id=contract_id,
                timeframe=tf,
                capture_horizon_utc=eff_horizon,
                sqlite_snapshot=sqlite_snap,
            )
            if captured.coherence_status != "COHERENT":
                raise PublishError(
                    f"Source drift/coherence failure for {contract_id} {tf}: "
                    f"{captured.coherence_detail}"
                )

            bars_by_tf_for_parity[tf] = captured.bars
            req_start = captured.bars[0].time if captured.bars else eff_horizon
            sql_cov = sqlite_snap.coverage_intervals.get(
                (captured.provider, captured.live_mode, captured.contract_id, captured.timeframe),
                (),
            )
            if sql_cov:
                req_start = min(req_start, min(row.start_ts for row in sql_cov))

            native_cov = audit_coverage(
                provider=captured.provider,
                live_mode=captured.live_mode,
                contract_id=captured.contract_id,
                timeframe=captured.timeframe,
                source_kind="native",
                bars=captured.bars,
                requested_start_utc=req_start,
                capture_horizon_utc=eff_horizon,
                root_symbol=captured.root_symbol,
                integrity_failure_count=len(captured.integrity_failures),
            )

            publish_inputs.append(
                PublishDatasetInput(
                    provider=captured.provider,
                    live_mode=captured.live_mode,
                    contract_id=captured.contract_id,
                    timeframe=captured.timeframe,
                    source_kind="native",
                    root_symbol=captured.root_symbol,
                    coherence_status=captured.coherence_status,
                    capture_horizon_utc=eff_horizon,
                    bars=captured.bars,
                    coverage=native_cov,
                    integrity_failures=captured.integrity_failures,
                    source_file_sha256=captured.source_file_sha256,
                    provenance={
                        "source_path": str(captured.source_path),
                        "excluded_provisional_count": captured.excluded_provisional_count,
                        "excluded_beyond_horizon_count": captured.excluded_beyond_horizon_count,
                    },
                )
            )

            staging_path = staging_map.get((contract_id, tf))
            if staging_path is not None:
                merged = load_and_merge_staging_import(
                    staging_path,
                    native_bars=captured.bars,
                    contract_id=contract_id,
                    timeframe=tf,
                    capture_horizon_utc=eff_horizon,
                    provider=captured.provider,
                    live_mode=captured.live_mode,
                    probe_report_path=probe_report_path,
                )
                merged_start = merged.merged_bars[0].time if merged.merged_bars else req_start
                merged_req_start = min(req_start, merged_start)
                merged_cov = audit_coverage(
                    provider=captured.provider,
                    live_mode=captured.live_mode,
                    contract_id=captured.contract_id,
                    timeframe=captured.timeframe,
                    source_kind="healed_merged",
                    bars=merged.merged_bars,
                    requested_start_utc=merged_req_start,
                    capture_horizon_utc=eff_horizon,
                    root_symbol=captured.root_symbol,
                    healed_bar_times=set(merged.healed_bar_times),
                    integrity_failure_count=len(captured.integrity_failures)
                    + len(merged.integrity_failures),
                )
                publish_inputs.append(
                    PublishDatasetInput(
                        provider=captured.provider,
                        live_mode=captured.live_mode,
                        contract_id=captured.contract_id,
                        timeframe=captured.timeframe,
                        source_kind="healed_merged",
                        root_symbol=captured.root_symbol,
                        coherence_status="COHERENT",
                        capture_horizon_utc=eff_horizon,
                        bars=merged.merged_bars,
                        coverage=merged_cov,
                        integrity_failures=tuple(
                            list(captured.integrity_failures) + list(merged.integrity_failures)
                        ),
                        source_file_sha256=captured.source_file_sha256,
                        provenance={
                            "staging_path": str(merged.staging_path),
                            "staging_sha256": merged.staging_sha256,
                            "probe_report_sha256": merged.probe_report_sha256,
                            "native_bar_count": merged.native_bar_count,
                            "staging_valid_bar_count": merged.staging_valid_bar_count,
                            "healed_bar_count": len(merged.healed_bar_times),
                            "overlap_count": merged.overlap_count,
                            "overlap_mismatch_count": merged.overlap_mismatch_count,
                        },
                    )
                )
                if tf == "1m":
                    bars_by_tf_for_parity["1m"] = merged.merged_bars

        if "1m" in bars_by_tf_for_parity and ("5m" in bars_by_tf_for_parity or "15m" in bars_by_tf_for_parity):
            p_report = check_timeframe_parity(bars_by_tf_for_parity, root_symbol=root_symbol)
            parity_summaries[contract_id] = {
                "status": p_report.status,
                "pairs": [
                    {
                        "timeframe": p.target_timeframe,
                        "complete_1m_buckets": p.complete_1m_buckets,
                        "matched_buckets": p.matched_buckets,
                        "mismatch_count": p.mismatch_count,
                    }
                    for p in p_report.pairs
                ],
            }

    return publish_inputs, parity_summaries


def run_sync(
    config: ArchiveConfig,
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
    contracts: Sequence[str] = DEFAULT_CONTRACTS,
    timeframes: Sequence[str] = DEFAULT_TIMEFRAMES,
    capture_horizon_utc: int | None = None,
    staging_imports: Sequence[tuple[str, str, Path]] = (),
    probe_report_path: Path | None = None,
    scratch_dir: Path | None = None,
    heal_gaps_requested: bool = False,
    non_concurrent_verified: bool = False,
    supersedes_generation_id: str | None = None,
    supersede_reason: str | None = None,
) -> dict[str, Any]:
    """Capture coherent read-only snapshots, optional staging merges, and commit atomically."""
    _init_warehouse_dirs(config)
    norm_tfs = tuple(normalize_timeframe(tf) for tf in timeframes)
    eff_horizon = (
        int(capture_horizon_utc)
        if capture_horizon_utc is not None
        else _default_capture_horizon(norm_tfs)
    )

    heal_status = "SKIPPED_NOT_REQUESTED"
    heal_detail = "Gap healing not requested"
    if heal_gaps_requested:
        heal_probe = heal_gaps(
            base_url="https://api.topstepx.com",
            token=None,
            contract_id=contracts[0],
            live_mode=live_mode,
            timeframe=norm_tfs[0],
            start_ts=eff_horizon - 3600,
            end_ts=eff_horizon,
            capture_horizon_utc=eff_horizon,
            non_concurrent_verified=non_concurrent_verified,
        )
        heal_status = heal_probe.status
        heal_detail = heal_probe.detail

    publish_inputs, parity_summaries = _prepare_sync_inputs(
        config,
        provider=provider,
        live_mode=live_mode,
        contracts=contracts,
        timeframes=norm_tfs,
        eff_horizon=eff_horizon,
        staging_imports=staging_imports,
        probe_report_path=probe_report_path,
    )

    run_id = f"run_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    if supersedes_generation_id is not None:
        pub = supersede_generation(
            config,
            supersedes_generation_id=supersedes_generation_id,
            reason=supersede_reason or "",
            datasets=publish_inputs,
            capture_horizon_utc=eff_horizon,
            run_id=run_id,
            heal_status=heal_status,
            scratch_dir=scratch_dir,
        )
    else:
        pub = publish_generation(
            config,
            datasets=publish_inputs,
            capture_horizon_utc=eff_horizon,
            run_id=run_id,
            heal_status=heal_status,
            scratch_dir=scratch_dir,
        )
    return {
        "status": "COMMITTED",
        "run_id": run_id,
        "generation_id": pub.generation_id,
        "active_generation_id": pub.active_generation_id,
        "current_pointer_action": pub.current_pointer_action,
        "manifest_path": str(pub.manifest_path),
        "manifest_sha256": pub.manifest_sha256,
        "supersedes_generation_id": supersedes_generation_id,
        "capture_horizon_utc": eff_horizon,
        "heal_status": heal_status,
        "heal_detail": heal_detail,
        "datasets_committed": pub.datasets_committed,
        "total_bars_committed": pub.total_bars_committed,
        "integrity_failure_count": pub.integrity_failure_count,
        "parity_by_contract": parity_summaries,
    }


def run_status(config: ArchiveConfig) -> dict[str, Any]:
    """Read-only status summary of active generation, DuckDB tables, and datasets."""
    verify = verify_warehouse(config)
    datasets_out: list[dict[str, Any]] = []
    lifecycle_out: list[dict[str, Any]] = []
    finalizations_out: list[dict[str, Any]] = []
    tables: list[str] = []

    if config.duckdb_path.is_file():
        conn = open_catalog(
            config.duckdb_path,
            read_only=True,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            tables = list_catalog_tables(conn)
            if "contract_finalizations" in tables:
                finalizations_out = list_finalization_records(conn)
            if "archive_datasets" in tables:
                rows = conn.execute(
                    """
                    SELECT provider, live_mode, contract_id, timeframe, source_kind,
                           row_count, min_time_utc, max_time_utc, capture_horizon_utc,
                           coverage_status, coverage_pct, file_sha256, latest_generation_id,
                           active_generation_id
                    FROM archive_datasets
                    ORDER BY provider, live_mode, contract_id, timeframe, source_kind
                    """
                ).fetchall()
                for r in rows:
                    datasets_out.append(
                        {
                            "provider": r[0],
                            "live_mode": bool(r[1]),
                            "contract_id": r[2],
                            "timeframe": r[3],
                            "source_kind": r[4],
                            "row_count": int(r[5]),
                            "min_time_utc": r[6],
                            "max_time_utc": r[7],
                            "capture_horizon_utc": int(r[8]),
                            "coverage_status": r[9],
                            "coverage_pct": r[10],
                            "file_sha256": r[11],
                            "latest_generation_id": r[12],
                            "active_generation_id": r[13],
                        }
                    )
            if "contract_lifecycle" in tables:
                lrows = conn.execute(
                    """
                    SELECT contract_id, root_symbol, freeze_target_utc, exchange_roll_date,
                           expiration_date, first_notice_date, terminal_target_utc,
                           terminal_policy, provider_retirement_utc
                    FROM contract_lifecycle
                    ORDER BY contract_id
                    """
                ).fetchall()
                for r in lrows:
                    lifecycle_out.append(
                        {
                            "contract_id": r[0],
                            "root_symbol": r[1],
                            "freeze_target_utc": int(r[2]),
                            "exchange_roll_date": r[3],
                            "expiration_date": r[4],
                            "first_notice_date": r[5],
                            "terminal_target_utc": int(r[6]),
                            "terminal_policy": r[7],
                            "provider_retirement_utc": r[8],
                        }
                    )
        finally:
            conn.close()

    return {
        "verify_ok": verify.ok,
        "verify_errors": list(verify.errors),
        "warehouse_dir": str(config.warehouse_dir),
        "committed_generations": list(verify.committed_generations),
        "active_generation_id": verify.active_generation_id,
        "selection_mode": verify.selection_mode,
        "duckdb_tables": tables,
        "datasets": datasets_out,
        "contract_lifecycle": lifecycle_out,
        "contract_finalizations": finalizations_out,
    }


def _add_sync_capture_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--provider", default="topstepx")
    p.add_argument("--live-mode", choices=("sim", "live"), default="sim")
    p.add_argument(
        "--contracts",
        default=None,
        help="Comma-separated contract IDs; defaults to dynamic 7-root discovery (fallback DEFAULT_CONTRACTS)",
    )
    p.add_argument("--timeframes", default=",".join(DEFAULT_TIMEFRAMES))
    p.add_argument("--capture-horizon-utc", type=int, default=None)
    p.add_argument(
        "--staging-import",
        action="append",
        default=[],
        help="CONTRACT_ID:TIMEFRAME:PATH for validated recovery merge",
    )
    p.add_argument("--probe-report", default=None, help="Optional probe_report.json path")
    p.add_argument("--scratch-dir", default=None, help="Optional scratch dir for provenance")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="research.archive.cli",
        description="BT7H WP1A/WP1B immutable research archive CLI (read-only against live data/).",
    )
    parser.add_argument("--warehouse-dir", default=None, help="Override BT7H_WAREHOUSE_DIR")
    parser.add_argument("--mirror-dir", default=None, help="Override BT7H_MIRROR_DIR")
    parser.add_argument("--gdrive-dir", default=None, help="Override BT7H_GDRIVE_BACKUP_DIR")
    parser.add_argument("--source-data-dir", default=None, help="Override BT7H_SOURCE_DATA_DIR")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Initialize warehouse directory layout and DuckDB schema")

    sync_p = sub.add_parser("sync", help="Capture coherent read-only snapshot and commit generation")
    _add_sync_capture_args(sync_p)
    sync_p.add_argument("--heal-gaps", action="store_true", help="Opt-in gap healing check")
    sync_p.add_argument(
        "--non-concurrent-verified",
        action="store_true",
        help="Operator assertion that live chart app is not running concurrently",
    )

    sup_p = sub.add_parser("supersede", help="Commit an additive generation superseding a prior ID")
    sup_p.add_argument("--supersedes", required=True, help="Prior committed generation_id")
    sup_p.add_argument("--reason", required=True, help="Non-empty reason for superseding")
    _add_sync_capture_args(sup_p)

    sub.add_parser("verify", help="Read-only SHA-256, Parquet, pointer, and DuckDB verification")
    sub.add_parser("status", help="Show active generation, dataset rows, and contract lifecycle")

    rb_p = sub.add_parser("rollback", help="Explicitly repoint CURRENT.json to a prior generation")
    rb_p.add_argument("--generation-id", required=True)
    rb_p.add_argument("--reason", required=True)

    rec_p = sub.add_parser("recover", help="Run 5-boundary crash recovery and manifest rebuild")
    rec_p.add_argument("--reason", default="Explicit WP1B 5-boundary recovery")

    reb_p = sub.add_parser("rebuild-catalog", help="Rebuild DuckDB and ledger purely from manifests")
    reb_p.add_argument("--reason", default="Manifest-only catalog rebuild")

    fin_p = sub.add_parser("finalize", help="Record terminal contract finalization (R3, F04)")
    fin_p.add_argument("--provider", default="topstepx")
    fin_p.add_argument("--live-mode", choices=("sim", "live"), default="sim")
    fin_p.add_argument("--contract", required=True)
    fin_p.add_argument("--generation-id", default=None)
    fin_p.add_argument("--terminal-policy", default=None)
    fin_p.add_argument("--terminal-target-utc", type=int, default=None)
    fin_p.add_argument("--reason", required=True)
    fin_p.add_argument("--allow-unavailable-tail", action="store_true")
    fin_p.add_argument("--as-of-utc", type=int, default=None)
    fin_p.add_argument("--unresolved-conflicts", type=int, default=0)

    mir_p = sub.add_parser("mirror", help="Mirror pinned committed generation from D: to E:")
    mir_p.add_argument("--generation-id", default=None)
    mir_p.add_argument("--retain-generations", type=int, default=2)

    res_p = sub.add_parser("restore", help="Clean-directory restore from E: mirror")
    res_p.add_argument("--target-dir", required=True)
    res_p.add_argument("--generation-id", default=None)

    gd_exp = sub.add_parser("export-gdrive", help="Stage LOCAL_EXPORT_READY bundle to Google Drive folder")
    gd_exp.add_argument("--generation-id", default=None)

    gd_conf = sub.add_parser(
        "confirm-remote",
        help="Verify remote Drive IDs + SHA-256 and restore independently into a clean dir",
    )
    gd_conf.add_argument("--generation-id", required=True)
    gd_conf.add_argument("--remote-object-id", required=True)
    gd_conf.add_argument("--remote-version-id", required=True)
    gd_conf.add_argument("--verified-remote-sha256", required=True)
    gd_conf.add_argument("--downloaded-bundle", required=True)
    gd_conf.add_argument("--clean-restore-dir", required=True)

    cal_p = sub.add_parser(
        "seed-calendar",
        help="Seed WP2B calendar_events (CME holidays, lifecycle milestones, dated provider observations)",
    )
    cal_p.add_argument("--years", default="2026,2027")

    roll_p = sub.add_parser(
        "rollover-status",
        help="Read-only inspection of WP2B calendar_events and contract_rollover_ledger",
    )
    roll_p.add_argument("--root", default=None)
    roll_p.add_argument("--timeframe", default=None)
    roll_p.add_argument("--as-of-utc", type=int, default=None)

    sub.add_parser(
        "seed-policies",
        help="Seed WP3A policy_definitions (3 complete/enabled + 1 INCOMPLETE_POLICY_SPEC)",
    )

    pol_p = sub.add_parser(
        "policy-status",
        help="Read-only inspection of WP3A policy_definitions and causal_signal_features",
    )
    pol_p.add_argument("--executable-only", action="store_true")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        if args.command == "restore":
            eff_mirror = (
                Path(args.mirror_dir)
                if args.mirror_dir
                else load_archive_config(source_data_dir=args.source_data_dir).mirror_dir
            )
            r_res = restore_from_mirror(
                eff_mirror,
                Path(args.target_dir),
                source_data_dir=Path(args.source_data_dir) if args.source_data_dir else None,
                generation_id=args.generation_id,
            )
            result: dict[str, Any] = {
                "status": "RESTORED",
                "restored_generation_id": r_res.restored_generation_id,
                "manifest_sha256": r_res.manifest_sha256,
                "target_warehouse_dir": str(r_res.target_warehouse_dir),
                "verified_files": r_res.verified_files,
                "verify_ok": r_res.verify_ok,
            }
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0

        config = load_archive_config(
            warehouse_dir=args.warehouse_dir,
            mirror_dir=args.mirror_dir,
            gdrive_backup_dir=args.gdrive_dir,
            source_data_dir=args.source_data_dir,
        )
        if args.command == "init":
            result = run_init(config)
            code = 0
        elif args.command in ("sync", "supersede"):
            is_live = args.live_mode == "live"
            if args.contracts:
                contracts = [c.strip() for c in args.contracts.split(",") if c.strip()]
            else:
                discovered = discover_archive_contracts(
                    config.source_data_dir,
                    provider=args.provider,
                    live_mode=is_live,
                )
                contracts = list(discovered) if discovered else list(DEFAULT_CONTRACTS)
            timeframes = [t.strip() for t in args.timeframes.split(",") if t.strip()]
            staging = [_parse_staging_import_arg(s) for s in args.staging_import]
            probe_path = Path(args.probe_report) if args.probe_report else None
            scratch_path = Path(args.scratch_dir) if args.scratch_dir else None
            result = run_sync(
                config,
                provider=args.provider,
                live_mode=is_live,
                contracts=contracts,
                timeframes=timeframes,
                capture_horizon_utc=args.capture_horizon_utc,
                staging_imports=staging,
                probe_report_path=probe_path,
                scratch_dir=scratch_path,
                heal_gaps_requested=bool(getattr(args, "heal_gaps", False)),
                non_concurrent_verified=bool(getattr(args, "non_concurrent_verified", False)),
                supersedes_generation_id=getattr(args, "supersedes", None),
                supersede_reason=getattr(args, "reason", None),
            )
            code = 0
        elif args.command == "verify":
            report = verify_warehouse(config)
            result = {
                "ok": report.ok,
                "committed_generations": list(report.committed_generations),
                "active_generation_id": report.active_generation_id,
                "selection_mode": report.selection_mode,
                "verified_files": report.verified_files,
                "errors": list(report.errors),
            }
            code = 0 if report.ok else 1
        elif args.command == "status":
            result = run_status(config)
            code = 0 if result["verify_ok"] else 1
        elif args.command == "rollback":
            ptr = set_explicit_rollback(
                config,
                generation_id=args.generation_id,
                reason=args.reason,
            )
            result = {"status": "ROLLED_BACK", "current_pointer": ptr}
            code = 0
        elif args.command == "recover":
            rec = recover_warehouse(config, reason=args.reason)
            result = {
                "status": "RECOVERED",
                "orphans_removed": list(rec.orphans_removed),
                "corrupt_tmp_removed": list(rec.corrupt_tmp_removed),
                "committed_generations": list(rec.committed_generations),
                "finalizations_loaded": rec.finalizations_loaded,
                "active_generation_id": rec.active_generation_id,
                "selection_mode": rec.selection_mode,
                "current_pointer_action": rec.current_pointer_action,
                "catalog_rebuilt": rec.catalog_rebuilt,
                "ledger_rebuilt": rec.ledger_rebuilt,
                "recovery_log_path": str(rec.recovery_log_path),
            }
            code = 0
        elif args.command == "rebuild-catalog":
            rec = rebuild_catalog_only(config, reason=args.reason)
            result = {
                "status": "REBUILT",
                "committed_generations": list(rec.committed_generations),
                "finalizations_loaded": rec.finalizations_loaded,
                "active_generation_id": rec.active_generation_id,
                "current_pointer_action": rec.current_pointer_action,
                "recovery_log_path": str(rec.recovery_log_path),
            }
            code = 0
        elif args.command == "finalize":
            fin = finalize_contract(
                config,
                provider=args.provider,
                live_mode=(args.live_mode == "live"),
                contract_id=args.contract,
                generation_id=args.generation_id,
                terminal_policy=args.terminal_policy,
                terminal_target_utc=args.terminal_target_utc,
                reason=args.reason,
                allow_unavailable_tail=bool(args.allow_unavailable_tail),
                unresolved_provenance_conflicts=args.unresolved_conflicts,
                as_of_utc=args.as_of_utc,
            )
            result = {
                "status": "FINALIZED",
                "contract_id": fin.contract_id,
                "finalization_seq": fin.finalization_seq,
                "generation_id": fin.generation_id,
                "finalization_status": fin.finalization_status,
                "terminal_target_utc": fin.terminal_target_utc,
                "terminal_policy": fin.terminal_policy,
                "coverage_pct_1m": fin.coverage_pct_1m,
                "coverage_pct_15m": fin.coverage_pct_15m,
                "record_path": str(fin.record_path),
            }
            code = 0
        elif args.command == "mirror":
            m_res = mirror_warehouse_to_local(
                config,
                generation_id=args.generation_id,
                retain_generations=args.retain_generations,
            )
            result = {
                "status": "MIRRORED",
                "topology_class": m_res.topology_class,
                "mirrored_generation_id": m_res.mirrored_generation_id,
                "manifest_sha256": m_res.manifest_sha256,
                "mirror_dir": str(m_res.mirror_dir),
                "mirror_pointer_path": str(m_res.mirror_pointer_path),
                "verified_files": m_res.verified_files,
                "retained_generations": list(m_res.retained_generations),
                "pruned_generations": list(m_res.pruned_generations),
            }
            code = 0
        elif args.command == "export-gdrive":
            g_res = export_to_gdrive(config, generation_id=args.generation_id)
            result = {
                "status": g_res.state,
                "off_device_protected": g_res.off_device_protected,
                "generation_id": g_res.generation_id,
                "manifest_sha256": g_res.manifest_sha256,
                "bundle_path": str(g_res.bundle_path),
                "bundle_sha256": g_res.bundle_sha256,
                "export_manifest_path": str(g_res.export_manifest_path),
                "contains_duckdb": g_res.contains_duckdb,
            }
            code = 0
        elif args.command == "confirm-remote":
            c_res = confirm_remote_gdrive(
                config,
                generation_id=args.generation_id,
                remote_object_id=args.remote_object_id,
                remote_version_id=args.remote_version_id,
                verified_remote_sha256=args.verified_remote_sha256,
                downloaded_bundle_path=Path(args.downloaded_bundle),
                clean_restore_dir=Path(args.clean_restore_dir),
            )
            result = {
                "status": c_res.state,
                "off_device_protected": c_res.off_device_protected,
                "generation_id": c_res.generation_id,
                "remote_object_id": c_res.remote_object_id,
                "remote_version_id": c_res.remote_version_id,
                "bundle_sha256": c_res.bundle_sha256,
                "manifest_sha256": c_res.manifest_sha256,
                "clean_restore_dir": str(c_res.clean_restore_dir),
                "verified_files": c_res.verified_files,
            }
            code = 0
        elif args.command == "seed-calendar":
            years = [int(y.strip()) for y in args.years.split(",") if y.strip()]
            c_seed = seed_calendar_events(config, years=years)
            result = {
                "status": "CALENDAR_SEEDED",
                "events_seeded": c_seed.events_seeded,
                "years": list(c_seed.years),
                "seed_path": str(c_seed.seed_path),
                "updated_at_utc": c_seed.updated_at_utc,
            }
            code = 0
        elif args.command == "rollover-status":
            if not config.duckdb_path.is_file():
                raise FileNotFoundError(f"DuckDB catalog not found: {config.duckdb_path}")
            conn = open_catalog(
                config.duckdb_path,
                read_only=True,
                memory_limit=config.duckdb_memory_limit,
                threads=config.duckdb_threads,
            )
            try:
                cal_rows = list_calendar_events(conn, root_symbol=args.root)
                roll_rows = list_rollover_ledger(
                    conn,
                    root_symbol=args.root,
                    timeframe=args.timeframe,
                    as_of_utc=args.as_of_utc,
                )
            finally:
                conn.close()
            result = {
                "status": "OK",
                "calendar_event_count": len(cal_rows),
                "rollover_ledger_count": len(roll_rows),
                "rollover_ledger": roll_rows,
            }
            code = 0
        elif args.command == "seed-policies":
            p_seed = seed_policy_definitions(config)
            result = {
                "status": "POLICIES_SEEDED",
                "policies_seeded": p_seed.policies_seeded,
                "executable_policy_ids": list(p_seed.executable_policy_ids),
                "barred_policy_ids": list(p_seed.barred_policy_ids),
                "seed_path": str(p_seed.seed_path),
                "updated_at_utc": p_seed.updated_at_utc,
            }
            code = 0
        elif args.command == "policy-status":
            if not config.duckdb_path.is_file():
                raise FileNotFoundError(f"DuckDB catalog not found: {config.duckdb_path}")
            conn = open_catalog(
                config.duckdb_path,
                read_only=True,
                memory_limit=config.duckdb_memory_limit,
                threads=config.duckdb_threads,
            )
            try:
                policies = list_policy_definitions(
                    conn,
                    executable_only=bool(args.executable_only),
                )
                features = list_causal_signal_features(conn)
            finally:
                conn.close()
            result = {
                "status": "OK",
                "policy_count": len(policies),
                "policies": policies,
                "causal_feature_count": len(features),
            }
            code = 0
        else:
            parser.error(f"Unknown command: {args.command}")
            return 2

        if args.json:
            print(json.dumps(result, indent=2, sort_keys=True))
        else:
            print(json.dumps(result, indent=2))
        return code
    except WarehouseLockBusyError as exc:
        print(json.dumps({"error": "BUSY", "detail": str(exc)}), file=sys.stderr)
        return 3
    except (
        ConfigError,
        ResourceGuardError,
        PublishError,
        RecoveryError,
        LifecycleError,
        BackupError,
        RolloverError,
        FileNotFoundError,
        ValueError,
    ) as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
