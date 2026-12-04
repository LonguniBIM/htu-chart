"""Logical E: mirror, clean-directory restore (V04), and two-state Google Drive backup (IG-03)."""

from __future__ import annotations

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
    _read_finalization_records,
    _rebuild_ledger_jsonl,
    _sha256_file,
    verify_warehouse,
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


@dataclass(frozen=True)
class RestoreResult:
    """Outcome of a clean-directory restore from mirror or off-device bundle."""

    restored_generation_id: str
    manifest_sha256: str
    target_warehouse_dir: Path
    verified_files: int
    verify_ok: bool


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

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        gen_id, src_manifest, src_manifest_sha = _resolve_pinned_generation(config, generation_id)
        src_gen_dir = config.generations_dir / gen_id
        _verify_generation_files_on_disk(src_gen_dir, src_manifest)

        mirror_cfg = ArchiveConfig(
            repo_root=config.repo_root,
            source_data_dir=config.source_data_dir,
            warehouse_dir=eff_mirror_dir,
            mirror_dir=config.warehouse_dir,  # unused placeholder for isolation symmetry
            gdrive_backup_dir=config.gdrive_backup_dir,
            polars_max_threads=config.polars_max_threads,
            duckdb_memory_limit=config.duckdb_memory_limit,
            duckdb_threads=config.duckdb_threads,
            lock_timeout_sec=config.lock_timeout_sec,
        )
        for d in (
            mirror_cfg.warehouse_dir,
            mirror_cfg.staging_dir,
            mirror_cfg.generations_dir,
            mirror_cfg.manifests_dir,
            mirror_cfg.catalog_dir,
        ):
            d.mkdir(parents=True, exist_ok=True)

        # Clean stale mirror staging
        for stale in mirror_cfg.staging_dir.iterdir():
            if stale.is_dir():
                shutil.rmtree(stale)
            else:
                stale.unlink(missing_ok=True)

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
        mirror_finalizations = _read_finalization_records(mirror_cfg)

        run_records = []
        for m, _, _ in committed_entries:
            rs = m.get("run_summary")
            if isinstance(rs, dict):
                run_records.append({**rs, "current_pointer_action": "MIRROR_REBUILD"})

        rebuild_catalog_from_manifests(
            mirror_cfg,
            committed_entries,
            active_generation_id=gen_id,
            run_records=run_records,
            finalization_records=mirror_finalizations,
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

        # Update pointers only after all Parquet & DuckDB integrity checks pass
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
            },
        )

        # Retain newest `retain_generations` (never pruning active `gen_id`)
        pruned: list[str] = []
        sorted_ids = [str(m["generation_id"]) for m, _, _ in committed_entries]
        keep_set = set(sorted_ids[-retain_generations:]) | {gen_id}
        for old_id in sorted_ids:
            if old_id not in keep_set:
                shutil.rmtree(mirror_cfg.generations_dir / old_id)
                pruned.append(old_id)
        if pruned:
            remaining_entries = _read_committed_manifests(mirror_cfg)
            remaining_set = {str(m["generation_id"]) for m, _, _ in remaining_entries}
            rem_runs = [
                {**m["run_summary"], "current_pointer_action": "MIRROR_PRUNE_REBUILD"}
                for m, _, _ in remaining_entries
                if isinstance(m.get("run_summary"), dict)
            ]
            rem_fins = [
                f for f in _read_finalization_records(mirror_cfg)
                if str(f.get("generation_id")) in remaining_set
            ]
            rebuild_catalog_from_manifests(
                mirror_cfg,
                remaining_entries,
                active_generation_id=gen_id,
                run_records=rem_runs,
                finalization_records=rem_fins,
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
        )


def restore_from_mirror(
    mirror_dir: Path,
    target_warehouse_dir: Path,
    *,
    repo_root: Path | None = None,
    source_data_dir: Path | None = None,
    generation_id: str | None = None,
) -> RestoreResult:
    """Restore a pinned mirrored generation into a strictly clean empty directory (V04)."""
    eff_mirror = Path(mirror_dir).resolve()
    if not eff_mirror.is_dir():
        raise BackupError(f"Mirror directory not found: {eff_mirror}")

    raw_target = Path(target_warehouse_dir)
    if raw_target.exists():
        if not raw_target.is_dir() or any(raw_target.iterdir()):
            raise BackupError(
                f"Clean-directory restore requires a non-existent or empty target: {raw_target}"
            )

    try:
        restored_cfg = load_archive_config(
            repo_root=repo_root,
            source_data_dir=source_data_dir,
            warehouse_dir=raw_target,
            mirror_dir=eff_mirror,
        )
    except ConfigError as exc:
        raise BackupError(str(exc)) from exc

    mirror_ptr_path = eff_mirror / "MIRROR_CURRENT.json"
    if generation_id is None:
        if mirror_ptr_path.is_file():
            ptr = json.loads(mirror_ptr_path.read_text(encoding="utf-8"))
        elif (eff_mirror / "CURRENT.json").is_file():
            ptr = json.loads((eff_mirror / "CURRENT.json").read_text(encoding="utf-8"))
        else:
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
    ):
        d.mkdir(parents=True, exist_ok=True)

    shutil.copytree(src_gen_dir, restored_cfg.generations_dir / eff_gen_id)
    restored_fins = _copy_finalizations_for_generations(
        eff_mirror / "finalizations",
        restored_cfg.finalizations_dir,
        {eff_gen_id},
    )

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
    rebuild_catalog_from_manifests(
        restored_cfg,
        entries,
        active_generation_id=eff_gen_id,
        run_records=run_records,
        finalization_records=restored_fins,
    )
    _rebuild_ledger_jsonl(restored_cfg, entries)

    v_report = verify_warehouse(restored_cfg)
    if not v_report.ok:
        raise BackupError(f"Restored warehouse failed verification: {v_report.errors}")

    return RestoreResult(
        restored_generation_id=eff_gen_id,
        manifest_sha256=src_manifest_sha,
        target_warehouse_dir=restored_cfg.warehouse_dir,
        verified_files=v_report.verified_files,
        verify_ok=True,
    )


def _create_immutable_tar_bundle(
    config: ArchiveConfig,
    gen_id: str,
    bundle_path: Path,
) -> None:
    src_gen_dir = config.generations_dir / gen_id
    files_to_pack: list[tuple[Path, str]] = []

    for item in sorted(src_gen_dir.rglob("*")):
        if not item.is_file():
            continue
        if item.name.endswith(".tmp") or ".tmp." in item.name:
            continue
        if ".duckdb" in item.name.lower():
            raise BackupError(f"Forbidden DuckDB artifact inside generation export: {item}")
        files_to_pack.append((item, f"generations/{gen_id}/{item.relative_to(src_gen_dir).as_posix()}"))

    if config.finalizations_dir.is_dir():
        for fin_item in sorted(config.finalizations_dir.rglob("finalization_*.json")):
            if not fin_item.is_file():
                continue
            data = json.loads(fin_item.read_text(encoding="utf-8"))
            if str(data.get("generation_id")) == gen_id:
                files_to_pack.append(
                    (fin_item, f"finalizations/{fin_item.relative_to(config.finalizations_dir).as_posix()}")
                )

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
    """Write a non-destructive ``LOCAL_EXPORT_READY`` bundle to Google Drive Sync Folder (R4)."""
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

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        gen_id, manifest, manifest_sha = _resolve_pinned_generation(config, generation_id)
        _verify_generation_files_on_disk(config.generations_dir / gen_id, manifest)

        config.staging_dir.mkdir(parents=True, exist_ok=True)
        staged_bundle = config.staging_dir / f"bundle_{gen_id}.tar"
        _create_immutable_tar_bundle(config, gen_id, staged_bundle)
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
    """Confirm ``REMOTE_CONFIRMED`` via remote IDs, hash check, and independent clean restore (IG-03)."""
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
    actual_dl_sha = _sha256_file(dl_bundle).lower()

    if actual_dl_sha != verified_remote_sha256.strip().lower() or actual_dl_sha != expected_bundle_sha:
        raise BackupError(
            "Remote bundle SHA-256 verification failed; retaining previous confirmed recovery point "
            f"(actual={actual_dl_sha}, remote={verified_remote_sha256}, expected={expected_bundle_sha})"
        )

    # Restore independently from the downloaded bundle alone (zero reliance on D: or E:)
    restored_cfg = load_archive_config(
        repo_root=config.repo_root,
        source_data_dir=config.source_data_dir,
        warehouse_dir=raw_restore,
        mirror_dir=config.mirror_dir,
        gdrive_backup_dir=eff_gdrive,
    )
    for d in (
        restored_cfg.warehouse_dir,
        restored_cfg.locks_dir,
        restored_cfg.staging_dir,
        restored_cfg.generations_dir,
        restored_cfg.manifests_dir,
        restored_cfg.catalog_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)

    _safe_extract_tar_bundle(dl_bundle, restored_cfg.warehouse_dir)

    extracted_manifest_path = restored_cfg.generations_dir / gen_id / "manifest.json"
    if not extracted_manifest_path.is_file():
        raise BackupError(f"Downloaded bundle missing generations/{gen_id}/manifest.json")
    extracted_manifest_sha = _sha256_file(extracted_manifest_path).lower()
    if extracted_manifest_sha != expected_manifest_sha:
        raise BackupError(
            f"Extracted manifest SHA-256 mismatch ({extracted_manifest_sha} != {expected_manifest_sha})"
        )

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
    fins = _read_finalization_records(restored_cfg)
    runs = [
        {**m["run_summary"], "current_pointer_action": "REMOTE_CONFIRMED_RESTORE"}
        for m, _, _ in entries
        if isinstance(m.get("run_summary"), dict)
    ]
    rebuild_catalog_from_manifests(
        restored_cfg,
        entries,
        active_generation_id=gen_id,
        run_records=runs,
        finalization_records=fins,
    )
    _rebuild_ledger_jsonl(restored_cfg, entries)

    v_report = verify_warehouse(restored_cfg)
    if not v_report.ok:
        raise BackupError(f"Independent remote restore failed verification: {v_report.errors}")

    confirmed_at = int(datetime.now(UTC).timestamp())
    confirmed_record = {
        "state": "REMOTE_CONFIRMED",
        "off_device_protected": True,
        "generation_id": gen_id,
        "manifest_sha256": extracted_manifest_sha,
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
    )
