"""Full 5-boundary crash recovery and manifest-only DuckDB/ledger rebuild (WP1B, R1, IG-01)."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import rebuild_catalog_from_manifests
from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import (
    _atomic_write_json,
    _cleanup_pre_manifest_orphans,
    _is_valid_committed_pointer,
    _read_calendar_event_records,
    _read_causal_feature_records,
    _read_committed_manifests,
    _read_current_pointer,
    _read_eval_records,
    _read_finalization_records,
    _read_policy_records,
    _read_rollover_records,
    _read_sim_records,
    _rebuild_ledger_jsonl,
    _sha256_file,
)


class RecoveryError(RuntimeError):
    """Raised when committed generation artifacts fail integrity verification during recovery."""


@dataclass(frozen=True)
class FullRecoveryReport:
    """Outcome of WP1B 5-boundary crash recovery or manifest-only catalog rebuild."""

    orphans_removed: tuple[str, ...]
    corrupt_tmp_removed: tuple[str, ...]
    committed_generations: tuple[str, ...]
    finalizations_loaded: int
    active_generation_id: str | None
    selection_mode: str | None
    current_pointer_action: str
    catalog_rebuilt: bool
    ledger_rebuilt: bool
    recovery_log_path: Path


def _cleanup_stray_tmp_files(config: ArchiveConfig) -> list[str]:
    removed: list[str] = []
    scan_roots = (
        config.warehouse_dir,
        config.generations_dir,
        config.manifests_dir,
        config.catalog_dir,
        config.finalizations_dir,
    )
    for root in scan_roots:
        if not root.is_dir():
            continue
        if root == config.warehouse_dir:
            candidates = [p for p in root.iterdir() if p.is_file() and p.name.endswith(".tmp")]
        else:
            candidates = [
                p
                for p in root.rglob("*")
                if p.is_file() and (p.name.endswith(".tmp") or ".tmp." in p.name)
            ]
        for item in sorted(candidates):
            item.unlink(missing_ok=True)
            try:
                removed.append(item.relative_to(config.warehouse_dir).as_posix())
            except ValueError:
                removed.append(str(item))
    return removed


def _verify_committed_manifest_files(
    config: ArchiveConfig,
    manifest_entries: list[tuple[dict[str, Any], str, str]],
) -> None:
    for manifest, _, _ in manifest_entries:
        gen_id = str(manifest["generation_id"])
        gen_dir = config.generations_dir / gen_id
        prov_info = manifest.get("scratch_provenance")
        if isinstance(prov_info, dict):
            prov_path = gen_dir / str(prov_info["rel_path"])
            if not prov_path.is_file():
                raise RecoveryError(f"{gen_id}: missing scratch provenance file {prov_path}")
            if _sha256_file(prov_path) != str(prov_info["sha256"]):
                raise RecoveryError(f"{gen_id}: scratch provenance SHA-256 mismatch")

        for ds in manifest.get("datasets", []):
            pq_path = gen_dir / str(ds["rel_path"])
            if not pq_path.is_file():
                raise RecoveryError(f"{gen_id}: missing committed Parquet file {pq_path}")
            actual_size = int(pq_path.stat().st_size)
            if actual_size != int(ds["file_size_bytes"]):
                raise RecoveryError(
                    f"{gen_id} {ds['rel_path']}: file size mismatch "
                    f"({actual_size} != {ds['file_size_bytes']})"
                )
            actual_sha = _sha256_file(pq_path)
            if actual_sha != str(ds["file_sha256"]):
                raise RecoveryError(f"{gen_id} {ds['rel_path']}: file SHA-256 mismatch")


def read_all_catalog_inputs(
    config: ArchiveConfig,
) -> dict[str, Any]:
    """Read all 7 non-generation catalog input domains matching ``recover_warehouse()`` 1-to-1."""
    try:
        return {
            "finalizations": _read_finalization_records(config),
            "calendar_events": _read_calendar_event_records(config),
            "rollovers": _read_rollover_records(config),
            "policies": _read_policy_records(config),
            "causal_features": _read_causal_feature_records(config),
            "sim_records": _read_sim_records(config),
            "eval_records": _read_eval_records(config),
        }
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError) as exc:
        raise RecoveryError(f"Corrupt catalog domain input encountered: {exc}") from exc


def _append_recovery_log(
    config: ArchiveConfig,
    *,
    mode: str,
    reason: str,
    orphans_removed: list[str],
    tmp_removed: list[str],
    committed_ids: tuple[str, ...],
    active_gen_id: str | None,
    pointer_action: str,
) -> Path:
    config.manifests_dir.mkdir(parents=True, exist_ok=True)
    entry = {
        "recovered_at_utc": int(datetime.now(UTC).timestamp()),
        "mode": mode,
        "reason": reason,
        "orphans_removed": orphans_removed,
        "corrupt_tmp_removed": tmp_removed,
        "committed_generations": list(committed_ids),
        "active_generation_id": active_gen_id,
        "current_pointer_action": pointer_action,
    }
    with config.recovery_log_path.open("a", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(entry, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    return config.recovery_log_path


def recover_warehouse(
    config: ArchiveConfig,
    *,
    reason: str = "Explicit WP1B 5-boundary crash recovery",
    preserve_any_valid_pointer: bool = False,
) -> FullRecoveryReport:
    """Recover all 5 publication crash boundaries and rebuild DuckDB/ledger from manifests."""
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        orphans = _cleanup_pre_manifest_orphans(config)
        tmp_removed = _cleanup_stray_tmp_files(config)

        try:
            entries = _read_committed_manifests(config)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError) as exc:
            raise RecoveryError(f"Corrupt committed manifest.json encountered: {exc}") from exc

        _verify_committed_manifest_files(config, entries)
        catalog_inputs = read_all_catalog_inputs(config)
        finalizations = catalog_inputs["finalizations"]
        calendar_events = catalog_inputs["calendar_events"]
        rollovers = catalog_inputs["rollovers"]
        policies = catalog_inputs["policies"]
        causal_features = catalog_inputs["causal_features"]
        sim_records = catalog_inputs["sim_records"]
        eval_records = catalog_inputs["eval_records"]
        committed_ids = tuple(str(m["generation_id"]) for m, _, _ in entries)

        existing_ptr = _read_current_pointer(config)
        ptr_valid = _is_valid_committed_pointer(config, existing_ptr)

        active_gen_id: str | None = None
        selection_mode: str | None = None
        pointer_action = "NONE_COMMITTED"

        if entries:
            latest_manifest, latest_sha, latest_rel = entries[-1]
            latest_id = str(latest_manifest["generation_id"])
            if (
                ptr_valid
                and existing_ptr is not None
                and existing_ptr.get("selection_mode") == "EXPLICIT_ROLLBACK"
            ):
                active_gen_id = str(existing_ptr["generation_id"])
                selection_mode = "EXPLICIT_ROLLBACK"
                pointer_action = "PRESERVED_EXPLICIT_ROLLBACK"
            elif preserve_any_valid_pointer and ptr_valid and existing_ptr is not None:
                active_gen_id = str(existing_ptr["generation_id"])
                selection_mode = str(existing_ptr.get("selection_mode") or "AUTO_LATEST")
                pointer_action = "PRESERVED_VALID_POINTER"
            elif (
                ptr_valid
                and existing_ptr is not None
                and existing_ptr.get("generation_id") == latest_id
            ):
                active_gen_id = latest_id
                selection_mode = "AUTO_LATEST"
                pointer_action = "CURRENT_ALREADY_ALIGNED"
            else:
                pointer_payload = {
                    "schema_version": "bt7h.archive.current.v1",
                    "generation_id": latest_id,
                    "manifest_rel_path": latest_rel,
                    "manifest_sha256": latest_sha,
                    "selection_mode": "AUTO_LATEST",
                    "reason": f"Recovered active pointer ({reason.strip()})",
                    "updated_at_utc": int(datetime.now(UTC).timestamp()),
                }
                _atomic_write_json(config.current_pointer_path, pointer_payload)
                active_gen_id = latest_id
                selection_mode = "AUTO_LATEST"
                pointer_action = "REPAIRED_TO_LATEST_COMMITTED"

        run_records: list[dict[str, Any]] = []
        for m, _, _ in entries:
            rs = m.get("run_summary")
            if isinstance(rs, dict):
                run_records.append({**rs, "current_pointer_action": pointer_action})

        rebuild_catalog_from_manifests(
            config,
            entries,
            active_generation_id=active_gen_id,
            run_records=run_records,
            finalization_records=finalizations,
            calendar_events=calendar_events,
            rollover_records=rollovers,
            policy_definitions=policies,
            causal_features=causal_features,
            account_cost_profiles=sim_records["account_cost_profiles"],
            campaign_manifests=sim_records["campaign_manifests"],
            action_outcomes=sim_records["action_outcomes"],
            portfolio_runs=sim_records["portfolio_runs"],
            equity_ledger_rows=sim_records["equity_ledger_rows"],
            journal_entries=sim_records["journal_entries"],
            evaluation_campaigns=eval_records["evaluation_campaigns"],
            trial_ledger_entries=eval_records["trial_ledger_entries"],
            strategy_registry_entries=eval_records["strategy_registry_entries"],
            evaluation_runs=eval_records["evaluation_runs"],
        )
        _rebuild_ledger_jsonl(config, entries)

        log_path = _append_recovery_log(
            config,
            mode="REBUILD_ONLY" if preserve_any_valid_pointer else "FULL_RECOVERY",
            reason=reason.strip(),
            orphans_removed=orphans,
            tmp_removed=tmp_removed,
            committed_ids=committed_ids,
            active_gen_id=active_gen_id,
            pointer_action=pointer_action,
        )

        return FullRecoveryReport(
            orphans_removed=tuple(orphans),
            corrupt_tmp_removed=tuple(tmp_removed),
            committed_generations=committed_ids,
            finalizations_loaded=len(finalizations),
            active_generation_id=active_gen_id,
            selection_mode=selection_mode,
            current_pointer_action=pointer_action,
            catalog_rebuilt=True,
            ledger_rebuilt=True,
            recovery_log_path=log_path,
        )


def rebuild_catalog_only(
    config: ArchiveConfig,
    *,
    reason: str = "Manifest-only catalog & ledger rebuild",
) -> FullRecoveryReport:
    """Rebuild DuckDB catalog and snapshot ledger purely from committed manifests."""
    return recover_warehouse(config, reason=reason, preserve_any_valid_pointer=True)
