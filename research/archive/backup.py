"""Logical E: mirror, clean-directory restore (V04), coherent 8+2 snapshots (R1B), and GDrive backup."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tarfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import ARCHIVE_TABLES, list_catalog_tables, open_catalog, rebuild_catalog_from_manifests
from research.archive.config import (
    ArchiveConfig,
    ConfigError,
    _paths_overlap,
    _validate_duckdb_safe_location,
    load_archive_config,
)
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import (
    _atomic_write_json,
    _is_valid_committed_pointer,
    _read_committed_manifests,
    _read_current_pointer,
    _rebuild_ledger_jsonl,
    _sha256_file,
    verify_warehouse,
)
from research.archive.recover import read_all_catalog_inputs
from research.ops.milestone_alerts import (
    LEDGER_FILENAME,
    SHADOW_STATE_FILENAME,
    SNAPSHOT_MANIFEST_FILENAME,
    dispatch_fence_lock_path,
    reconcile_fence_with_journal,
    sample_baseline_tuple,
)

SNAPSHOT_MANIFEST_SCHEMA_VERSION = "bt7h.archive.research_snapshot_manifest.v1"
CATALOG_DOMAINS: tuple[str, ...] = (
    "generations",
    "finalizations",
    "calendar",
    "rollovers",
    "policies",
    "features",
    "sim",
    "eval",
)


class BackupError(RuntimeError):
    """Raised when mirror, clean restore, or off-device confirmation fails verification."""


@dataclass(frozen=True)
class MirrorResult:
    """Outcome of a verified local D: -> E: logical mirror run."""

    topology_class: str
    mirrored_generation_id: str
    manifest_sha256: str
    mirror_dir: Path
    mirror_pointer_path: Path
    verified_files: int
    retained_generations: tuple[str, ...]
    pruned_generations: tuple[str, ...]
    snapshot_id: str | None = None
    snapshot_manifest_sha256: str | None = None


@dataclass(frozen=True)
class RestoreResult:
    """Outcome of a clean-directory restore from mirror or off-device bundle."""

    restored_generation_id: str
    manifest_sha256: str
    target_warehouse_dir: Path
    verified_files: int
    verify_ok: bool
    snapshot_id: str | None = None
    snapshot_manifest_sha256: str | None = None


@dataclass(frozen=True)
class GDriveExportResult:
    """Outcome of staging a non-destructive Tier-3 Google Drive sync-folder export."""

    state: str
    off_device_protected: bool
    generation_id: str
    manifest_sha256: str
    bundle_path: Path
    bundle_sha256: str
    export_manifest_path: Path
    contains_duckdb: bool
    snapshot_id: str | None = None
    snapshot_manifest_sha256: str | None = None


@dataclass(frozen=True)
class RemoteConfirmResult:
    """Outcome of independent download-and-restore confirmation for Tier-3 Google Drive."""

    state: str
    off_device_protected: bool
    generation_id: str
    remote_object_id: str
    remote_version_id: str
    bundle_sha256: str
    manifest_sha256: str
    clean_restore_dir: Path
    verified_files: int
    snapshot_id: str | None = None
    snapshot_manifest_sha256: str | None = None


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _resolve_pinned_generation(
    config: ArchiveConfig,
    generation_id: str | None,
) -> tuple[str, dict[str, Any], str]:
    if generation_id is None:
        ptr = _read_current_pointer(config)
        if not _is_valid_committed_pointer(config, ptr) or ptr is None:
            raise BackupError(
                "Cannot resolve active committed generation from CURRENT.json; supply --generation-id."
            )
        gen_id = str(ptr["generation_id"])
    else:
        gen_id = generation_id.strip()

    manifest_path = config.generations_dir / gen_id / "manifest.json"
    if not manifest_path.is_file():
        raise BackupError(f"Pinned committed manifest not found: {manifest_path}")
    manifest_sha = _sha256_file(manifest_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return gen_id, manifest, manifest_sha


def _verify_generation_files_on_disk(gen_dir: Path, manifest: dict[str, Any]) -> int:
    verified = 0
    prov_info = manifest.get("scratch_provenance")
    if isinstance(prov_info, dict):
        prov_path = gen_dir / str(prov_info["rel_path"])
        if not prov_path.is_file() or _sha256_file(prov_path) != str(prov_info["sha256"]):
            raise BackupError(f"Scratch provenance verification failed in {gen_dir}")

    for ds in manifest.get("datasets", []):
        pq_path = gen_dir / str(ds["rel_path"])
        if not pq_path.is_file():
            raise BackupError(f"Missing Parquet file in {gen_dir}: {ds['rel_path']}")
        if int(pq_path.stat().st_size) != int(ds["file_size_bytes"]):
            raise BackupError(f"Size mismatch in {pq_path}")
        if _sha256_file(pq_path) != str(ds["file_sha256"]):
            raise BackupError(f"SHA-256 mismatch in {pq_path}")
        verified += 1
    return verified


def _is_tmp_file(path: Path) -> bool:
    return path.name.endswith(".tmp") or ".tmp." in path.name


def _count_domain_records(domain: str, files: list[tuple[Path, str]], gen_manifest: dict[str, Any]) -> int:
    if domain == "generations":
        return len(gen_manifest.get("datasets", []))
    total = 0
    for abs_path, rel_path in files:
        if abs_path.suffix.lower() != ".json":
            continue
        data = json.loads(abs_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            continue
        if domain == "finalizations":
            total += 1
        elif domain == "calendar":
            events = data.get("events", [])
            if isinstance(events, list):
                total += len(events)
        elif domain == "rollovers":
            total += 1
        elif domain == "policies":
            policies = data.get("policies", [])
            if isinstance(policies, list):
                total += len(policies)
        elif domain == "features":
            rows = data.get("rows", [])
            if isinstance(rows, list):
                total += len(rows)
            elif "event_id" in data:
                total += 1
        elif domain == "sim":
            if "shadow_commits/" in rel_path:
                ao = data.get("action_outcomes", [])
                if isinstance(ao, list):
                    total += len(ao)
            else:
                for key in (
                    "account_cost_profiles",
                    "campaign_manifests",
                    "action_outcomes",
                    "portfolio_runs",
                    "equity_ledger_rows",
                    "journal_entries",
                ):
                    items = data.get(key)
                    if isinstance(items, list):
                        total += len(items)
        elif domain == "eval":
            for key in (
                "evaluation_campaigns",
                "trial_ledger_entries",
                "strategy_registry_entries",
                "evaluation_runs",
            ):
                items = data.get(key)
                if isinstance(items, list):
                    total += len(items)
    return total


def _collect_domain_files(
    config: ArchiveConfig,
    domain: str,
    gen_id: str,
) -> tuple[bool, list[tuple[Path, str]]]:
    """Return ``(dir_exists, [(abs_path, rel_posix_path), ...])`` for one catalog domain."""
    if domain == "generations":
        root = config.generations_dir / gen_id
        if not root.is_dir():
            return False, []
        items = [
            (p, f"generations/{gen_id}/{p.relative_to(root).as_posix()}")
            for p in sorted(root.rglob("*"))
            if p.is_file() and not _is_tmp_file(p)
        ]
        for p, _ in items:
            if ".duckdb" in p.name.lower():
                raise BackupError(f"Forbidden DuckDB artifact inside generation domain: {p}")
        return True, items

    domain_root = getattr(config, f"{domain}_dir")
    if not domain_root.is_dir():
        return False, []

    items = []
    for p in sorted(domain_root.rglob("*")):
        if not p.is_file() or _is_tmp_file(p):
            continue
        if ".duckdb" in p.name.lower():
            raise BackupError(f"Forbidden DuckDB artifact inside {domain} domain: {p}")
        if domain == "finalizations" and p.name.startswith("finalization_") and p.suffix == ".json":
            data = json.loads(p.read_text(encoding="utf-8"))
            if str(data.get("generation_id")) != gen_id:
                continue
        rel = f"{domain}/{p.relative_to(domain_root).as_posix()}"
        items.append((p, rel))
    return True, items


def _capture_coherent_ops_cut(
    config: ArchiveConfig,
) -> tuple[dict[str, bytes | None], tuple[str | None, int, str]]:
    """Briefly acquire ``dispatch_fence.lock`` (ALWAYS AFTER ``WarehouseWriterLock``) for coherent cut."""
    with WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=config.lock_timeout_sec):
        reconcile_fence_with_journal(config, _lock_held=True)
        staged_ops: dict[str, bytes | None] = {}
        for filename in (SHADOW_STATE_FILENAME, LEDGER_FILENAME):
            src = config.ops_dir / filename
            staged_ops[f"ops/{filename}"] = src.read_bytes() if src.is_file() else None
        baseline = sample_baseline_tuple(config)
    return staged_ops, baseline


def _write_bytes_fsync(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _stage_snapshot_tree(
    config: ArchiveConfig,
    gen_id: str,
    gen_manifest: dict[str, Any],
    gen_manifest_sha: str,
    dest_root: Path,
    *,
    staged_ops: dict[str, bytes | None],
    baseline: tuple[str | None, int, str],
) -> tuple[str, str, dict[str, Any]]:
    """Stage all 8 catalog domains + 2 ops files + ``research_snapshot_manifest.json`` atomically."""
    domains_meta: dict[str, dict[str, Any]] = {}
    for domain in CATALOG_DOMAINS:
        dir_exists, files = _collect_domain_files(config, domain, gen_id)
        file_entries: list[dict[str, Any]] = []
        for abs_path, rel_path in files:
            dst = dest_root / rel_path
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(abs_path, dst)
            raw_size = int(dst.stat().st_size)
            raw_sha = _sha256_file(dst)
            file_entries.append(
                {
                    "rel_path": rel_path,
                    "sha256": raw_sha,
                    "size_bytes": raw_size,
                }
            )
        try:
            record_count = _count_domain_records(domain, files, gen_manifest) if files else 0
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BackupError(f"Corrupt JSON encountered while snapshotting {domain}: {exc}") from exc

        if not dir_exists:
            presence = "ABSENT"
        elif record_count == 0:
            presence = "EMPTY"
        else:
            presence = "POPULATED"

        domains_meta[domain] = {
            "presence": presence,
            "file_count": len(file_entries),
            "record_count": record_count,
            "files": file_entries,
        }

    ops_files_meta: dict[str, dict[str, Any]] = {}
    for rel_path, raw_bytes in sorted(staged_ops.items()):
        if raw_bytes is None:
            ops_files_meta[rel_path] = {
                "presence": "ABSENT",
                "sha256": None,
                "size_bytes": 0,
            }
        else:
            _write_bytes_fsync(dest_root / rel_path, raw_bytes)
            ops_files_meta[rel_path] = {
                "presence": "POPULATED" if len(raw_bytes) > 0 else "EMPTY",
                "sha256": _sha256_bytes(raw_bytes),
                "size_bytes": len(raw_bytes),
            }

    b_inst, b_seq, b_sha = baseline
    manifest_body: dict[str, Any] = {
        "schema_version": SNAPSHOT_MANIFEST_SCHEMA_VERSION,
        "generation_id": gen_id,
        "generation_manifest_sha256": gen_manifest_sha,
        "baseline_dispatch_instance_id": b_inst,
        "baseline_global_claim_seq": int(b_seq),
        "baseline_entry_sha256": str(b_sha),
        "domains": domains_meta,
        "ops_files": ops_files_meta,
    }
    snap_sha = _sha256_bytes(_canonical_json(manifest_body).encode("utf-8"))
    snap_id = f"{gen_id}__{snap_sha[:12]}"
    full_manifest = {
        **manifest_body,
        "snapshot_manifest_sha256": snap_sha,
        "snapshot_id": snap_id,
    }
    _atomic_write_json(dest_root / SNAPSHOT_MANIFEST_FILENAME, full_manifest)
    return snap_id, snap_sha, full_manifest


def verify_snapshot_directory(
    root_dir: Path,
    *,
    expected_snapshot_manifest_sha256: str | None = None,
    allowed_extra_generation_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Verify manifest hash, every declared file digest (incl. valid EMPTY), and reject undeclared files."""
    manifest_path = root_dir / SNAPSHOT_MANIFEST_FILENAME
    if not manifest_path.is_file():
        raise BackupError(f"Missing {SNAPSHOT_MANIFEST_FILENAME} in {root_dir}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackupError(f"Corrupt {SNAPSHOT_MANIFEST_FILENAME} in {root_dir}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise BackupError(f"{SNAPSHOT_MANIFEST_FILENAME} root must be an object")

    body = {
        k: v
        for k, v in manifest.items()
        if k not in {"snapshot_manifest_sha256", "snapshot_id"}
    }
    computed_sha = _sha256_bytes(_canonical_json(body).encode("utf-8"))
    recorded_sha = str(manifest.get("snapshot_manifest_sha256") or "")
    if recorded_sha != computed_sha:
        raise BackupError(
            f"snapshot_manifest_sha256 mismatch: expected {computed_sha}, got {recorded_sha}"
        )
    if (
        expected_snapshot_manifest_sha256 is not None
        and recorded_sha != expected_snapshot_manifest_sha256
    ):
        raise BackupError(
            f"Unexpected snapshot_manifest_sha256: expected {expected_snapshot_manifest_sha256}, "
            f"got {recorded_sha}"
        )

    declared_paths: set[str] = set()
    domains = manifest.get("domains")
    if not isinstance(domains, dict):
        raise BackupError("snapshot manifest missing 'domains' object")
    for domain in CATALOG_DOMAINS:
        d_info = domains.get(domain)
        if not isinstance(d_info, dict):
            raise BackupError(f"snapshot manifest missing domain {domain!r}")
        presence = d_info.get("presence")
        if presence not in {"ABSENT", "EMPTY", "POPULATED"}:
            raise BackupError(f"Invalid presence {presence!r} for domain {domain!r}")
        files = d_info.get("files")
        if not isinstance(files, list):
            raise BackupError(f"Invalid files list for domain {domain!r}")
        if int(d_info.get("file_count", -1)) != len(files):
            raise BackupError(f"file_count mismatch for domain {domain!r}")
        if presence == "ABSENT" and files:
            raise BackupError(f"ABSENT domain {domain!r} must declare 0 files")
        for f_entry in files:
            rel_path = str(f_entry["rel_path"])
            rel_obj = Path(rel_path)
            if rel_obj.is_absolute() or ".." in rel_obj.parts:
                raise BackupError(f"Unsafe relative path in snapshot manifest: {rel_path!r}")
            abs_path = root_dir / rel_path
            if not abs_path.is_file():
                raise BackupError(f"Missing declared snapshot file: {rel_path}")
            actual_size = int(abs_path.stat().st_size)
            if actual_size != int(f_entry["size_bytes"]):
                raise BackupError(
                    f"Size mismatch for snapshot file {rel_path}: "
                    f"{actual_size} != {f_entry['size_bytes']}"
                )
            actual_sha = _sha256_file(abs_path)
            if actual_sha != str(f_entry["sha256"]):
                raise BackupError(f"SHA-256 mismatch for snapshot file {rel_path}")
            declared_paths.add(rel_path)

    ops_files = manifest.get("ops_files")
    if not isinstance(ops_files, dict):
        raise BackupError("snapshot manifest missing 'ops_files' object")
    for rel_path, o_info in ops_files.items():
        if not isinstance(o_info, dict):
            raise BackupError(f"Invalid ops_files entry for {rel_path!r}")
        rel_obj = Path(str(rel_path))
        if rel_obj.is_absolute() or ".." in rel_obj.parts:
            raise BackupError(f"Unsafe relative path in snapshot ops_files: {rel_path!r}")
        if o_info.get("presence") == "ABSENT":
            continue
        abs_path = root_dir / rel_path
        if not abs_path.is_file():
            raise BackupError(f"Missing declared staged ops file: {rel_path}")
        actual_size = int(abs_path.stat().st_size)
        if actual_size != int(o_info["size_bytes"]):
            raise BackupError(f"Size mismatch for staged ops file {rel_path}")
        if _sha256_file(abs_path) != str(o_info["sha256"]):
            raise BackupError(f"SHA-256 mismatch for staged ops file {rel_path}")
        declared_paths.add(rel_path)

    # Reject any undeclared file inside the 8 catalog domains or ops/
    for domain in CATALOG_DOMAINS:
        d_root = root_dir / domain
        if not d_root.is_dir():
            continue
        for p in sorted(d_root.rglob("*")):
            if not p.is_file():
                continue
            rel_posix = p.relative_to(root_dir).as_posix()
            if (
                domain == "generations"
                and allowed_extra_generation_ids
                and len(p.relative_to(d_root).parts) >= 2
                and p.relative_to(d_root).parts[0] in allowed_extra_generation_ids
            ):
                continue
            if rel_posix not in declared_paths:
                raise BackupError(
                    f"Undeclared file rejected in snapshot {domain}: {rel_posix}"
                )

    ops_root = root_dir / "ops"
    if ops_root.is_dir():
        for p in sorted(ops_root.rglob("*")):
            if not p.is_file():
                continue
            rel_posix = p.relative_to(root_dir).as_posix()
            if rel_posix not in declared_paths:
                raise BackupError(f"Undeclared file rejected in snapshot ops: {rel_posix}")

    return manifest


def _rebuild_catalog_with_all_inputs(
    target_cfg: ArchiveConfig,
    *,
    entries: list[tuple[dict[str, Any], str, str]],
    active_generation_id: str,
    run_records: list[dict[str, Any]],
    inputs_cfg: ArchiveConfig,
) -> None:
    try:
        cat_inputs = read_all_catalog_inputs(inputs_cfg)
    except Exception as exc:
        raise BackupError(f"Failed loading snapshot catalog inputs: {exc}") from exc

    rebuild_catalog_from_manifests(
        target_cfg,
        entries,
        active_generation_id=active_generation_id,
        run_records=run_records,
        finalization_records=cat_inputs["finalizations"],
        calendar_events=cat_inputs["calendar_events"],
        rollover_records=cat_inputs["rollovers"],
        policy_definitions=cat_inputs["policies"],
        causal_features=cat_inputs["causal_features"],
        account_cost_profiles=cat_inputs["sim_records"]["account_cost_profiles"],
        campaign_manifests=cat_inputs["sim_records"]["campaign_manifests"],
        action_outcomes=cat_inputs["sim_records"]["action_outcomes"],
        portfolio_runs=cat_inputs["sim_records"]["portfolio_runs"],
        equity_ledger_rows=cat_inputs["sim_records"]["equity_ledger_rows"],
        journal_entries=cat_inputs["sim_records"]["journal_entries"],
        evaluation_campaigns=cat_inputs["eval_records"]["evaluation_campaigns"],
        trial_ledger_entries=cat_inputs["eval_records"]["trial_ledger_entries"],
        strategy_registry_entries=cat_inputs["eval_records"]["strategy_registry_entries"],
        evaluation_runs=cat_inputs["eval_records"]["evaluation_runs"],
    )


def _write_restored_disarmed_state(
    warehouse_dir: Path,
    *,
    snapshot_id: str | None = None,
) -> None:
    state_path = warehouse_dir / "ops" / SHADOW_STATE_FILENAME
    state_path.parent.mkdir(parents=True, exist_ok=True)
    existing: dict[str, Any] = {}
    if state_path.is_file():
        try:
            loaded = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            existing = {}
    disarmed = {
        **existing,
        "schema_version": str(existing.get("schema_version") or "bt7h.ops.shadow_capture_state.v1"),
        "campaigns": dict(existing.get("campaigns") or {}) if isinstance(existing.get("campaigns"), dict) else {},
        "lifecycle_mode": "RESTORED_DISARMED",
        "post_restore_dispatch_armed": False,
        "rearm_reconciliation_receipt": None,
        "rearm_receipt_sha256": None,
    }
    if snapshot_id is not None:
        disarmed["restored_snapshot_id"] = snapshot_id
    _atomic_write_json(state_path, disarmed)


def _copy_finalizations_for_generations(
    source_fin_dir: Path,
    target_fin_dir: Path,
    allowed_generations: set[str],
) -> list[dict[str, Any]]:
    copied: list[dict[str, Any]] = []
    if not source_fin_dir.is_dir():
        return copied
    for path in sorted(source_fin_dir.rglob("finalization_*.json")):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if str(data.get("generation_id")) not in allowed_generations:
            continue
        rel = path.relative_to(source_fin_dir)
        dst = target_fin_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        if not dst.is_file() or _sha256_file(dst) != _sha256_file(path):
            _atomic_write_json(dst, data)
        copied.append(data)
    return copied


def _validate_target_dir_isolation(
    target: Path,
    label: str,
    forbidden: list[tuple[str, Path]],
    *,
    require_duckdb_safe: bool,
) -> Path:
    resolved = target.resolve(strict=False)
    if require_duckdb_safe:
        try:
            _validate_duckdb_safe_location(target, resolved, label)
        except ConfigError as exc:
            raise BackupError(str(exc)) from exc
    for other_label, other_path in forbidden:
        if _paths_overlap(resolved, other_path):
            raise BackupError(
                f"Path isolation violation: {label} ({resolved}) overlaps {other_label} ({other_path})"
            )
    return resolved


def _snapshot_cfg_for_dir(base_cfg: ArchiveConfig, snap_dir: Path) -> ArchiveConfig:
    return ArchiveConfig(
        repo_root=base_cfg.repo_root,
        source_data_dir=base_cfg.source_data_dir,
        warehouse_dir=snap_dir,
        mirror_dir=base_cfg.mirror_dir,
        gdrive_backup_dir=base_cfg.gdrive_backup_dir,
        polars_max_threads=base_cfg.polars_max_threads,
        duckdb_memory_limit=base_cfg.duckdb_memory_limit,
        duckdb_threads=base_cfg.duckdb_threads,
        lock_timeout_sec=base_cfg.lock_timeout_sec,
        external_alert_dir=base_cfg.external_alert_dir,
    )


def mirror_warehouse_to_local(
    config: ArchiveConfig,
    *,
    generation_id: str | None = None,
    mirror_dir: Path | None = None,
    retain_generations: int = 2,
) -> MirrorResult:
    """Create a verified logical local mirror (D: -> E:) retaining >= 1 prior good generation."""
    if retain_generations < 2:
        raise BackupError("retain_generations must be >= 2 to retain >= 1 prior good generation")

    raw_mirror = Path(mirror_dir) if mirror_dir is not None else config.mirror_dir
    forbidden = [
        ("BT7H_WAREHOUSE_DIR", config.warehouse_dir),
        ("repo_root", config.repo_root),
        ("source_data_dir", config.source_data_dir),
    ]
    if config.gdrive_backup_dir is not None:
        forbidden.append(("BT7H_GDRIVE_BACKUP_DIR", config.gdrive_backup_dir))
    eff_mirror_dir = _validate_target_dir_isolation(
        raw_mirror, "BT7H_MIRROR_DIR", forbidden, require_duckdb_safe=True
    )

    # Strict global lock order: WarehouseWriterLock FIRST -> dispatch_fence.lock SECOND
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        gen_id, src_manifest, src_manifest_sha = _resolve_pinned_generation(config, generation_id)
        src_gen_dir = config.generations_dir / gen_id
        _verify_generation_files_on_disk(src_gen_dir, src_manifest)

        # Coherent alert-state + baseline cut while briefly holding dispatch_fence.lock
        staged_ops, baseline = _capture_coherent_ops_cut(config)

        mirror_cfg = ArchiveConfig(
            repo_root=config.repo_root,
            source_data_dir=config.source_data_dir,
            warehouse_dir=eff_mirror_dir,
            mirror_dir=config.warehouse_dir,
            gdrive_backup_dir=config.gdrive_backup_dir,
            polars_max_threads=config.polars_max_threads,
            duckdb_memory_limit=config.duckdb_memory_limit,
            duckdb_threads=config.duckdb_threads,
            lock_timeout_sec=config.lock_timeout_sec,
            external_alert_dir=config.external_alert_dir,
        )
        snapshots_root = eff_mirror_dir / "snapshots"
        for d in (
            mirror_cfg.warehouse_dir,
            mirror_cfg.staging_dir,
            mirror_cfg.generations_dir,
            mirror_cfg.manifests_dir,
            mirror_cfg.catalog_dir,
            snapshots_root,
        ):
            d.mkdir(parents=True, exist_ok=True)

        # Clean stale mirror staging
        for stale in mirror_cfg.staging_dir.iterdir():
            if stale.is_dir():
                shutil.rmtree(stale)
            else:
                stale.unlink(missing_ok=True)

        # Stage complete 8+2 snapshot tree and verify before committing
        snap_stage = mirror_cfg.staging_dir / f"snap_{gen_id}_{os.getpid()}"
        snap_stage.mkdir(parents=True, exist_ok=True)
        snap_id, snap_sha, _ = _stage_snapshot_tree(
            config,
            gen_id,
            src_manifest,
            src_manifest_sha,
            snap_stage,
            staged_ops=staged_ops,
            baseline=baseline,
        )
        verify_snapshot_directory(snap_stage, expected_snapshot_manifest_sha256=snap_sha)

        dst_snap_dir = snapshots_root / snap_id
        if dst_snap_dir.exists():
            verify_snapshot_directory(dst_snap_dir, expected_snapshot_manifest_sha256=snap_sha)
            shutil.rmtree(snap_stage)
        else:
            shutil.move(str(snap_stage), str(dst_snap_dir))
            verify_snapshot_directory(dst_snap_dir, expected_snapshot_manifest_sha256=snap_sha)

        # Also maintain legacy generations/<gen_id> layout in mirror root
        dst_gen_dir = mirror_cfg.generations_dir / gen_id
        if dst_gen_dir.exists():
            dst_manifest_path = dst_gen_dir / "manifest.json"
            if not dst_manifest_path.is_file() or _sha256_file(dst_manifest_path) != src_manifest_sha:
                raise BackupError(
                    f"Existing mirrored generation {gen_id} conflicts with source manifest SHA-256"
                )
            verified_files = _verify_generation_files_on_disk(dst_gen_dir, src_manifest)
        else:
            stage_dir = mirror_cfg.staging_dir / gen_id
            shutil.copytree(src_gen_dir, stage_dir)
            tmp_m = stage_dir / "manifest.json.tmp"
            if tmp_m.exists():
                tmp_m.unlink()
            verified_files = _verify_generation_files_on_disk(stage_dir, src_manifest)
            shutil.move(str(stage_dir), str(dst_gen_dir))
            verified_files = _verify_generation_files_on_disk(dst_gen_dir, src_manifest)

        committed_entries = _read_committed_manifests(mirror_cfg)
        committed_set = {str(m["generation_id"]) for m, _, _ in committed_entries}
        _copy_finalizations_for_generations(
            config.finalizations_dir,
            mirror_cfg.finalizations_dir,
            committed_set,
        )

        run_records = []
        for m, _, _ in committed_entries:
            rs = m.get("run_summary")
            if isinstance(rs, dict):
                run_records.append({**rs, "current_pointer_action": "MIRROR_REBUILD"})

        # Verify & rebuild mirrored DuckDB with ALL 8 catalog inputs from verified snapshot
        snap_cfg = _snapshot_cfg_for_dir(mirror_cfg, dst_snap_dir)
        _rebuild_catalog_with_all_inputs(
            mirror_cfg,
            entries=committed_entries,
            active_generation_id=gen_id,
            run_records=run_records,
            inputs_cfg=snap_cfg,
        )
        _rebuild_ledger_jsonl(mirror_cfg, committed_entries)

        # Verify mirrored DuckDB read-only BEFORE updating recovery pointer
        conn = open_catalog(
            mirror_cfg.duckdb_path,
            read_only=True,
            memory_limit=mirror_cfg.duckdb_memory_limit,
            threads=mirror_cfg.duckdb_threads,
        )
        try:
            tables = list_catalog_tables(conn)
            if tables != sorted(ARCHIVE_TABLES):
                raise BackupError(f"Mirrored DuckDB table mismatch: {tables}")
            db_gens = {
                str(r[0]): str(r[1])
                for r in conn.execute("SELECT generation_id, manifest_sha256 FROM archive_generations").fetchall()
            }
            if db_gens.get(gen_id) != src_manifest_sha:
                raise BackupError(f"Mirrored DuckDB manifest hash mismatch for {gen_id}")
            db_files = int(
                conn.execute(
                    "SELECT COUNT(*) FROM archive_files WHERE generation_id = ?", [gen_id]
                ).fetchone()[0]
            )
            if db_files != len(src_manifest.get("datasets", [])):
                raise BackupError(
                    f"Mirrored DuckDB file count mismatch for {gen_id}: {db_files}"
                )
        finally:
            conn.close()

        # Update pointers only after all Parquet, snapshot & DuckDB integrity checks pass
        pointer_payload = {
            "schema_version": "bt7h.archive.current.v1",
            "generation_id": gen_id,
            "manifest_rel_path": f"generations/{gen_id}/manifest.json",
            "manifest_sha256": src_manifest_sha,
            "selection_mode": "MIRROR_PINNED",
            "reason": f"Verified local mirror from {config.warehouse_dir}",
            "updated_at_utc": int(datetime.now(UTC).timestamp()),
        }
        _atomic_write_json(mirror_cfg.current_pointer_path, pointer_payload)
        mirror_pointer_path = eff_mirror_dir / "MIRROR_CURRENT.json"
        _atomic_write_json(
            mirror_pointer_path,
            {
                **pointer_payload,
                "topology_class": "LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN",
                "source_warehouse_dir": str(config.warehouse_dir),
                "verified_files": verified_files,
                "snapshot_id": snap_id,
                "snapshot_manifest_sha256": snap_sha,
                "snapshot_rel_path": f"snapshots/{snap_id}/{SNAPSHOT_MANIFEST_FILENAME}",
            },
        )

        # Retain newest `retain_generations` (never pruning active `gen_id` or active `snap_id`)
        pruned: list[str] = []
        sorted_ids = [str(m["generation_id"]) for m, _, _ in committed_entries]
        keep_set = set(sorted_ids[-retain_generations:]) | {gen_id}
        for old_id in sorted_ids:
            if old_id not in keep_set:
                shutil.rmtree(mirror_cfg.generations_dir / old_id)
                pruned.append(old_id)
                for old_snap in list(snapshots_root.glob(f"{old_id}__*")):
                    if old_snap.is_dir() and old_snap.name != snap_id:
                        shutil.rmtree(old_snap)
        if pruned:
            remaining_entries = _read_committed_manifests(mirror_cfg)
            remaining_set = {str(m["generation_id"]) for m, _, _ in remaining_entries}
            rem_runs = [
                {**m["run_summary"], "current_pointer_action": "MIRROR_PRUNE_REBUILD"}
                for m, _, _ in remaining_entries
                if isinstance(m.get("run_summary"), dict)
            ]
            # Re-verify active snapshot and rebuild with ALL 8 catalog inputs
            verify_snapshot_directory(dst_snap_dir, expected_snapshot_manifest_sha256=snap_sha)
            _rebuild_catalog_with_all_inputs(
                mirror_cfg,
                entries=remaining_entries,
                active_generation_id=gen_id,
                run_records=rem_runs,
                inputs_cfg=snap_cfg,
            )
            _rebuild_ledger_jsonl(mirror_cfg, remaining_entries)
        else:
            remaining_set = set(sorted_ids)

        return MirrorResult(
            topology_class="LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN",
            mirrored_generation_id=gen_id,
            manifest_sha256=src_manifest_sha,
            mirror_dir=eff_mirror_dir,
            mirror_pointer_path=mirror_pointer_path,
            verified_files=verified_files,
            retained_generations=tuple(sorted(remaining_set)),
            pruned_generations=tuple(pruned),
            snapshot_id=snap_id,
            snapshot_manifest_sha256=snap_sha,
        )


def restore_from_mirror(
    mirror_dir: Path,
    target_warehouse_dir: Path,
    *,
    repo_root: Path | None = None,
    source_data_dir: Path | None = None,
    generation_id: str | None = None,
    snapshot_id: str | None = None,
    external_alert_dir: Path | None = None,
) -> RestoreResult:
    """Restore a pinned mirrored snapshot into a clean empty dir, ALWAYS disarmed (V04 + R1B)."""
    eff_mirror = Path(mirror_dir).resolve()
    if not eff_mirror.is_dir():
        raise BackupError(f"Mirror directory not found: {eff_mirror}")

    raw_target = Path(target_warehouse_dir)
    if raw_target.exists() and (not raw_target.is_dir() or any(raw_target.iterdir())):
        raise BackupError(
            f"Clean-directory restore requires a non-existent or empty target: {raw_target}"
        )

    try:
        restored_cfg = load_archive_config(
            repo_root=repo_root,
            source_data_dir=source_data_dir,
            warehouse_dir=raw_target,
            mirror_dir=eff_mirror,
            external_alert_dir=external_alert_dir,
        )
    except ConfigError as exc:
        raise BackupError(str(exc)) from exc

    mirror_ptr_path = eff_mirror / "MIRROR_CURRENT.json"
    ptr: dict[str, Any] = {}
    if mirror_ptr_path.is_file():
        ptr = json.loads(mirror_ptr_path.read_text(encoding="utf-8"))
    elif (eff_mirror / "CURRENT.json").is_file():
        ptr = json.loads((eff_mirror / "CURRENT.json").read_text(encoding="utf-8"))

    eff_snap_id: str | None = snapshot_id.strip() if snapshot_id else None
    if eff_snap_id is None and generation_id is None and ptr.get("snapshot_id"):
        eff_snap_id = str(ptr["snapshot_id"])

    if eff_snap_id is not None:
        snap_dir = eff_mirror / "snapshots" / eff_snap_id
        if not snap_dir.is_dir():
            raise BackupError(f"Mirrored snapshot directory not found: {snap_dir}")
        expected_snap_sha = (
            str(ptr["snapshot_manifest_sha256"])
            if ptr.get("snapshot_id") == eff_snap_id and ptr.get("snapshot_manifest_sha256")
            else None
        )
        snap_manifest = verify_snapshot_directory(
            snap_dir, expected_snapshot_manifest_sha256=expected_snap_sha
        )
        eff_gen_id = str(snap_manifest["generation_id"])
        snap_sha = str(snap_manifest["snapshot_manifest_sha256"])
        src_gen_dir = snap_dir / "generations" / eff_gen_id
        src_manifest_path = src_gen_dir / "manifest.json"
        if not src_manifest_path.is_file():
            raise BackupError(f"Mirrored snapshot missing manifest: {src_manifest_path}")
        src_manifest_sha = _sha256_file(src_manifest_path)
        src_manifest = json.loads(src_manifest_path.read_text(encoding="utf-8"))
        _verify_generation_files_on_disk(src_gen_dir, src_manifest)

        for d in (
            restored_cfg.warehouse_dir,
            restored_cfg.locks_dir,
            restored_cfg.staging_dir,
            restored_cfg.generations_dir,
            restored_cfg.manifests_dir,
            restored_cfg.catalog_dir,
            restored_cfg.ops_dir,
        ):
            d.mkdir(parents=True, exist_ok=True)

        try:
            # Copy all 8 declared catalog domains + staged ops + snapshot manifest
            for domain in CATALOG_DOMAINS:
                src_d = snap_dir / domain
                if src_d.is_dir():
                    shutil.copytree(src_d, restored_cfg.warehouse_dir / domain, dirs_exist_ok=True)
            if (snap_dir / "ops").is_dir():
                shutil.copytree(snap_dir / "ops", restored_cfg.ops_dir, dirs_exist_ok=True)
            shutil.copy2(
                snap_dir / SNAPSHOT_MANIFEST_FILENAME,
                restored_cfg.warehouse_dir / SNAPSHOT_MANIFEST_FILENAME,
            )

            # Re-verify restored tree (rejects undeclared files, checks EMPTY digests)
            verify_snapshot_directory(
                restored_cfg.warehouse_dir, expected_snapshot_manifest_sha256=snap_sha
            )

            # ALWAYS disarm restored warehouse
            _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=eff_snap_id)

            _atomic_write_json(
                restored_cfg.current_pointer_path,
                {
                    "schema_version": "bt7h.archive.current.v1",
                    "generation_id": eff_gen_id,
                    "manifest_rel_path": f"generations/{eff_gen_id}/manifest.json",
                    "manifest_sha256": src_manifest_sha,
                    "selection_mode": "AUTO_LATEST",
                    "reason": f"Restored clean directory from mirror snapshot {eff_snap_id}",
                    "updated_at_utc": int(datetime.now(UTC).timestamp()),
                },
            )

            entries = _read_committed_manifests(restored_cfg)
            run_records = [
                {**m["run_summary"], "current_pointer_action": "RESTORED_FROM_MIRROR"}
                for m, _, _ in entries
                if isinstance(m.get("run_summary"), dict)
            ]
            _rebuild_catalog_with_all_inputs(
                restored_cfg,
                entries=entries,
                active_generation_id=eff_gen_id,
                run_records=run_records,
                inputs_cfg=restored_cfg,
            )
            _rebuild_ledger_jsonl(restored_cfg, entries)

            v_report = verify_warehouse(restored_cfg)
            if not v_report.ok:
                raise BackupError(f"Restored warehouse failed verification: {v_report.errors}")
        except BaseException as exc:
            if restored_cfg.warehouse_dir.is_dir():
                _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=eff_snap_id)
            if isinstance(exc, BackupError):
                raise
            raise BackupError(f"Restore oracle failed: {exc}") from exc

        return RestoreResult(
            restored_generation_id=eff_gen_id,
            manifest_sha256=src_manifest_sha,
            target_warehouse_dir=restored_cfg.warehouse_dir,
            verified_files=v_report.verified_files,
            verify_ok=True,
            snapshot_id=eff_snap_id,
            snapshot_manifest_sha256=snap_sha,
        )

    # Legacy generation-only fallback (when caller pins a generation_id without snapshot_id)
    if generation_id is None:
        if not ptr:
            raise BackupError(f"No MIRROR_CURRENT.json or CURRENT.json found in {eff_mirror}")
        eff_gen_id = str(ptr["generation_id"])
    else:
        eff_gen_id = generation_id.strip()

    src_gen_dir = eff_mirror / "generations" / eff_gen_id
    src_manifest_path = src_gen_dir / "manifest.json"
    if not src_manifest_path.is_file():
        raise BackupError(f"Mirrored manifest not found: {src_manifest_path}")
    src_manifest_sha = _sha256_file(src_manifest_path)
    src_manifest = json.loads(src_manifest_path.read_text(encoding="utf-8"))
    _verify_generation_files_on_disk(src_gen_dir, src_manifest)

    for d in (
        restored_cfg.warehouse_dir,
        restored_cfg.locks_dir,
        restored_cfg.staging_dir,
        restored_cfg.generations_dir,
        restored_cfg.manifests_dir,
        restored_cfg.catalog_dir,
        restored_cfg.ops_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)

    try:
        shutil.copytree(src_gen_dir, restored_cfg.generations_dir / eff_gen_id)
        _copy_finalizations_for_generations(
            eff_mirror / "finalizations",
            restored_cfg.finalizations_dir,
            {eff_gen_id},
        )
        _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=None)

        _atomic_write_json(
            restored_cfg.current_pointer_path,
            {
                "schema_version": "bt7h.archive.current.v1",
                "generation_id": eff_gen_id,
                "manifest_rel_path": f"generations/{eff_gen_id}/manifest.json",
                "manifest_sha256": src_manifest_sha,
                "selection_mode": "AUTO_LATEST",
                "reason": f"Restored clean directory from mirror {eff_mirror}",
                "updated_at_utc": int(datetime.now(UTC).timestamp()),
            },
        )

        entries = _read_committed_manifests(restored_cfg)
        run_records = [
            {**m["run_summary"], "current_pointer_action": "RESTORED_FROM_MIRROR"}
            for m, _, _ in entries
            if isinstance(m.get("run_summary"), dict)
        ]
        _rebuild_catalog_with_all_inputs(
            restored_cfg,
            entries=entries,
            active_generation_id=eff_gen_id,
            run_records=run_records,
            inputs_cfg=restored_cfg,
        )
        _rebuild_ledger_jsonl(restored_cfg, entries)

        v_report = verify_warehouse(restored_cfg)
        if not v_report.ok:
            raise BackupError(f"Restored warehouse failed verification: {v_report.errors}")
    except BaseException as exc:
        if restored_cfg.warehouse_dir.is_dir():
            _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=None)
        if isinstance(exc, BackupError):
            raise
        raise BackupError(f"Restore oracle failed: {exc}") from exc

    return RestoreResult(
        restored_generation_id=eff_gen_id,
        manifest_sha256=src_manifest_sha,
        target_warehouse_dir=restored_cfg.warehouse_dir,
        verified_files=v_report.verified_files,
        verify_ok=True,
    )


def _create_tar_from_staged_dir(staged_dir: Path, bundle_path: Path) -> None:
    files_to_pack: list[tuple[Path, str]] = []
    for item in sorted(staged_dir.rglob("*")):
        if not item.is_file():
            continue
        if _is_tmp_file(item):
            continue
        if ".duckdb" in item.name.lower():
            raise BackupError(f"Forbidden DuckDB artifact inside generation export: {item}")
        files_to_pack.append((item, item.relative_to(staged_dir).as_posix()))

    bundle_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_bundle = bundle_path.with_name(f".{bundle_path.name}.{os.getpid()}.tmp")
    try:
        with tarfile.open(tmp_bundle, mode="w") as tf:
            for abs_path, arcname in files_to_pack:
                info = tf.gettarinfo(str(abs_path), arcname=arcname)
                info.mtime = 0
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                with abs_path.open("rb") as fh:
                    tf.addfile(info, fh)
        with tmp_bundle.open("r+b") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_bundle, bundle_path)
    finally:
        if tmp_bundle.exists():
            tmp_bundle.unlink(missing_ok=True)


def _safe_extract_tar_bundle(bundle_path: Path, dest_dir: Path) -> None:
    with tarfile.open(bundle_path, mode="r:*") as tf:
        for member in tf.getmembers():
            rel = Path(member.name)
            if rel.is_absolute() or ".." in rel.parts:
                raise BackupError(f"Unsafe tar member path rejected: {member.name!r}")
            if member.issym() or member.islnk():
                raise BackupError(f"Symlink/hardlink tar member rejected: {member.name!r}")
            if ".duckdb" in rel.name.lower():
                raise BackupError(f"Forbidden DuckDB artifact in bundle rejected: {member.name!r}")
        tf.extractall(dest_dir, filter="data")


def _load_offdevice_state(config: ArchiveConfig) -> dict[str, Any]:
    if not config.offdevice_backup_state_path.is_file():
        return {"exports": {}, "last_remote_confirmed": None}
    data = json.loads(config.offdevice_backup_state_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {"exports": {}, "last_remote_confirmed": None}
    data.setdefault("exports", {})
    data.setdefault("last_remote_confirmed", None)
    return data


def export_to_gdrive(
    config: ArchiveConfig,
    *,
    gdrive_dir: Path | None = None,
    generation_id: str | None = None,
) -> GDriveExportResult:
    """Write a non-destructive ``LOCAL_EXPORT_READY`` 8+2 snapshot bundle to Drive Sync Folder (R4 + R1B)."""
    raw_gdrive = Path(gdrive_dir) if gdrive_dir is not None else config.gdrive_backup_dir
    if raw_gdrive is None:
        raise BackupError(
            "BT7H_GDRIVE_BACKUP_DIR is not configured; supply --gdrive-dir or set env."
        )
    eff_gdrive = _validate_target_dir_isolation(
        raw_gdrive,
        "BT7H_GDRIVE_BACKUP_DIR",
        [
            ("BT7H_WAREHOUSE_DIR", config.warehouse_dir),
            ("BT7H_MIRROR_DIR", config.mirror_dir),
            ("repo_root", config.repo_root),
            ("source_data_dir", config.source_data_dir),
        ],
        require_duckdb_safe=False,
    )

    # Strict global lock order: WarehouseWriterLock FIRST -> dispatch_fence.lock SECOND
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        gen_id, manifest, manifest_sha = _resolve_pinned_generation(config, generation_id)
        _verify_generation_files_on_disk(config.generations_dir / gen_id, manifest)
        staged_ops, baseline = _capture_coherent_ops_cut(config)

        config.staging_dir.mkdir(parents=True, exist_ok=True)
        snap_stage = config.staging_dir / f"gdrive_snap_{gen_id}_{os.getpid()}"
        if snap_stage.exists():
            shutil.rmtree(snap_stage)
        snap_stage.mkdir(parents=True, exist_ok=True)
        staged_bundle = config.staging_dir / f"bundle_{gen_id}.tar"
        try:
            snap_id, snap_sha, _ = _stage_snapshot_tree(
                config,
                gen_id,
                manifest,
                manifest_sha,
                snap_stage,
                staged_ops=staged_ops,
                baseline=baseline,
            )
            verify_snapshot_directory(snap_stage, expected_snapshot_manifest_sha256=snap_sha)
            _create_tar_from_staged_dir(snap_stage, staged_bundle)
            bundle_sha = _sha256_file(staged_bundle)

            # Assert zero DuckDB files inside tar bundle
            with tarfile.open(staged_bundle, mode="r") as tf:
                names = [m.name for m in tf.getmembers()]
                if any(".duckdb" in n.lower() for n in names):
                    raise BackupError("DuckDB artifact detected inside staged Drive bundle")

            export_gen_dir = eff_gdrive / "bt7h_exports" / gen_id
            export_gen_dir.mkdir(parents=True, exist_ok=True)
            dst_bundle = export_gen_dir / f"bundle_{gen_id}.tar"
            tmp_dst = export_gen_dir / f".bundle_{gen_id}.tar.{os.getpid()}.tmp"
            try:
                shutil.copyfile(staged_bundle, tmp_dst)
                with tmp_dst.open("r+b") as fh:
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_dst, dst_bundle)
            finally:
                if tmp_dst.exists():
                    tmp_dst.unlink(missing_ok=True)
        finally:
            if snap_stage.exists():
                shutil.rmtree(snap_stage)
            if staged_bundle.exists():
                staged_bundle.unlink(missing_ok=True)

        if _sha256_file(dst_bundle) != bundle_sha:
            raise BackupError("Exported Google Drive bundle SHA-256 verification failed")

        exported_at = int(datetime.now(UTC).timestamp())
        export_manifest_path = export_gen_dir / "export_manifest.json"
        export_payload = {
            "schema_version": "bt7h.archive.gdrive_export.v1",
            "state": "LOCAL_EXPORT_READY",
            "off_device_protected": False,
            "generation_id": gen_id,
            "manifest_sha256": manifest_sha,
            "snapshot_id": snap_id,
            "snapshot_manifest_sha256": snap_sha,
            "bundle_rel_path": dst_bundle.name,
            "bundle_sha256": bundle_sha,
            "bundle_size_bytes": int(dst_bundle.stat().st_size),
            "contains_duckdb": False,
            "exported_at_utc": exported_at,
        }
        _atomic_write_json(export_manifest_path, export_payload)

        state_data = _load_offdevice_state(config)
        state_data["exports"][gen_id] = {
            "state": "LOCAL_EXPORT_READY",
            "off_device_protected": False,
            "generation_id": gen_id,
            "manifest_sha256": manifest_sha,
            "snapshot_id": snap_id,
            "snapshot_manifest_sha256": snap_sha,
            "bundle_sha256": bundle_sha,
            "export_dir": str(export_gen_dir),
            "exported_at_utc": exported_at,
        }
        _atomic_write_json(config.offdevice_backup_state_path, state_data)

        return GDriveExportResult(
            state="LOCAL_EXPORT_READY",
            off_device_protected=False,
            generation_id=gen_id,
            manifest_sha256=manifest_sha,
            bundle_path=dst_bundle,
            bundle_sha256=bundle_sha,
            export_manifest_path=export_manifest_path,
            contains_duckdb=False,
            snapshot_id=snap_id,
            snapshot_manifest_sha256=snap_sha,
        )


def confirm_remote_gdrive(
    config: ArchiveConfig,
    *,
    generation_id: str,
    remote_object_id: str,
    remote_version_id: str,
    verified_remote_sha256: str,
    downloaded_bundle_path: Path,
    clean_restore_dir: Path,
    gdrive_dir: Path | None = None,
) -> RemoteConfirmResult:
    """Confirm ``REMOTE_CONFIRMED`` via remote IDs, hash check, and independent disarmed restore."""
    if not remote_object_id.strip() or not remote_version_id.strip():
        raise BackupError("remote_object_id and remote_version_id are mandatory for REMOTE_CONFIRMED")

    gen_id = generation_id.strip()
    dl_bundle = Path(downloaded_bundle_path).resolve()
    if not dl_bundle.is_file():
        raise BackupError(f"Independently downloaded bundle not found: {dl_bundle}")

    eff_gdrive = (
        Path(gdrive_dir).resolve(strict=False)
        if gdrive_dir is not None
        else config.gdrive_backup_dir
    )
    forbidden = [
        ("BT7H_WAREHOUSE_DIR", config.warehouse_dir),
        ("BT7H_MIRROR_DIR", config.mirror_dir),
    ]
    if eff_gdrive is not None:
        forbidden.append(("BT7H_GDRIVE_BACKUP_DIR", eff_gdrive))

    for label, path_val in forbidden:
        if _paths_overlap(dl_bundle, path_val):
            raise BackupError(
                f"Independent remote restore violation: downloaded_bundle_path ({dl_bundle}) "
                f"must not reside inside {label} ({path_val})"
            )

    raw_restore = Path(clean_restore_dir)
    if raw_restore.exists() and (not raw_restore.is_dir() or any(raw_restore.iterdir())):
        raise BackupError(
            f"Clean-directory restore requires an empty/non-existent dir: {raw_restore}"
        )
    for label, path_val in forbidden:
        if _paths_overlap(raw_restore.resolve(strict=False), path_val):
            raise BackupError(
                f"clean_restore_dir ({raw_restore}) must be independent of {label} ({path_val})"
            )

    state_data = _load_offdevice_state(config)
    export_rec = state_data.get("exports", {}).get(gen_id)
    if not isinstance(export_rec, dict):
        raise BackupError(
            f"Generation {gen_id} has no recorded LOCAL_EXPORT_READY entry in {config.offdevice_backup_state_path}"
        )

    expected_bundle_sha = str(export_rec["bundle_sha256"]).lower()
    expected_manifest_sha = str(export_rec["manifest_sha256"]).lower()
    expected_snap_sha = (
        str(export_rec["snapshot_manifest_sha256"])
        if export_rec.get("snapshot_manifest_sha256")
        else None
    )
    actual_dl_sha = _sha256_file(dl_bundle).lower()

    if actual_dl_sha != verified_remote_sha256.strip().lower() or actual_dl_sha != expected_bundle_sha:
        raise BackupError(
            "Remote bundle SHA-256 verification failed; retaining previous confirmed recovery point "
            f"(actual={actual_dl_sha}, remote={verified_remote_sha256}, expected={expected_bundle_sha})"
        )

    restored_cfg = load_archive_config(
        repo_root=config.repo_root,
        source_data_dir=config.source_data_dir,
        warehouse_dir=raw_restore,
        mirror_dir=config.mirror_dir,
        gdrive_backup_dir=eff_gdrive,
        external_alert_dir=config.external_alert_dir,
    )
    for d in (
        restored_cfg.warehouse_dir,
        restored_cfg.locks_dir,
        restored_cfg.staging_dir,
        restored_cfg.generations_dir,
        restored_cfg.manifests_dir,
        restored_cfg.catalog_dir,
        restored_cfg.ops_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)

    snap_id: str | None = export_rec.get("snapshot_id")
    snap_sha: str | None = expected_snap_sha
    try:
        _safe_extract_tar_bundle(dl_bundle, restored_cfg.warehouse_dir)

        if (restored_cfg.warehouse_dir / SNAPSHOT_MANIFEST_FILENAME).is_file() or expected_snap_sha is not None:
            snap_manifest = verify_snapshot_directory(
                restored_cfg.warehouse_dir,
                expected_snapshot_manifest_sha256=expected_snap_sha,
            )
            snap_id = str(snap_manifest["snapshot_id"])
            snap_sha = str(snap_manifest["snapshot_manifest_sha256"])

        extracted_manifest_path = restored_cfg.generations_dir / gen_id / "manifest.json"
        if not extracted_manifest_path.is_file():
            raise BackupError(f"Downloaded bundle missing generations/{gen_id}/manifest.json")
        extracted_manifest_sha = _sha256_file(extracted_manifest_path).lower()
        if extracted_manifest_sha != expected_manifest_sha:
            raise BackupError(
                f"Extracted manifest SHA-256 mismatch ({extracted_manifest_sha} != {expected_manifest_sha})"
            )

        # ALWAYS disarm restored warehouse
        _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=snap_id)

        _atomic_write_json(
            restored_cfg.current_pointer_path,
            {
                "schema_version": "bt7h.archive.current.v1",
                "generation_id": gen_id,
                "manifest_rel_path": f"generations/{gen_id}/manifest.json",
                "manifest_sha256": extracted_manifest_sha,
                "selection_mode": "AUTO_LATEST",
                "reason": f"Independent REMOTE_CONFIRMED restore (object={remote_object_id})",
                "updated_at_utc": int(datetime.now(UTC).timestamp()),
            },
        )

        entries = _read_committed_manifests(restored_cfg)
        runs = [
            {**m["run_summary"], "current_pointer_action": "REMOTE_CONFIRMED_RESTORE"}
            for m, _, _ in entries
            if isinstance(m.get("run_summary"), dict)
        ]
        _rebuild_catalog_with_all_inputs(
            restored_cfg,
            entries=entries,
            active_generation_id=gen_id,
            run_records=runs,
            inputs_cfg=restored_cfg,
        )
        _rebuild_ledger_jsonl(restored_cfg, entries)

        v_report = verify_warehouse(restored_cfg)
        if not v_report.ok:
            raise BackupError(f"Independent remote restore failed verification: {v_report.errors}")
    except BaseException as exc:
        if restored_cfg.warehouse_dir.is_dir():
            _write_restored_disarmed_state(restored_cfg.warehouse_dir, snapshot_id=snap_id)
        if isinstance(exc, BackupError):
            raise
        raise BackupError(f"Independent remote restore oracle failed: {exc}") from exc

    confirmed_at = int(datetime.now(UTC).timestamp())
    confirmed_record = {
        "state": "REMOTE_CONFIRMED",
        "off_device_protected": True,
        "generation_id": gen_id,
        "manifest_sha256": extracted_manifest_sha,
        "snapshot_id": snap_id,
        "snapshot_manifest_sha256": snap_sha,
        "bundle_sha256": actual_dl_sha,
        "remote_object_id": remote_object_id.strip(),
        "remote_version_id": remote_version_id.strip(),
        "verified_files": v_report.verified_files,
        "confirmed_at_utc": confirmed_at,
    }
    state_data["exports"][gen_id] = {
        **export_rec,
        **confirmed_record,
    }
    state_data["last_remote_confirmed"] = confirmed_record
    _atomic_write_json(config.offdevice_backup_state_path, state_data)

    return RemoteConfirmResult(
        state="REMOTE_CONFIRMED",
        off_device_protected=True,
        generation_id=gen_id,
        remote_object_id=remote_object_id.strip(),
        remote_version_id=remote_version_id.strip(),
        bundle_sha256=actual_dl_sha,
        manifest_sha256=extracted_manifest_sha,
        clean_restore_dir=restored_cfg.warehouse_dir,
        verified_files=v_report.verified_files,
        snapshot_id=snap_id,
        snapshot_manifest_sha256=snap_sha,
    )
