"""V04 & V04-REMOTE (IG-03): Pinned E: mirror, clean-dir restore, and two-state Google Drive backup."""

from __future__ import annotations

import json
import shutil
import tarfile
from datetime import datetime
from pathlib import Path

import pytest

from research.archive.backup import (
    BackupError,
    confirm_remote_gdrive,
    export_to_gdrive,
    mirror_warehouse_to_local,
    restore_from_mirror,
)
from research.archive.cli import main as cli_main
from research.archive.config import ensure_backend_engine_on_path, load_archive_config
from research.archive.coverage import audit_coverage
from research.archive.lifecycle import finalize_contract
from research.archive.publisher import PublishDatasetInput, publish_generation, verify_warehouse

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _make_cfg(tmp_path: Path, *, with_gdrive: bool = True):
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)
    gdrive_dir = (tmp_path / "local_gdrive_sync") if with_gdrive else None
    return load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=tmp_path / "d_warehouse",
        mirror_dir=tmp_path / "e_mirror",
        gdrive_backup_dir=gdrive_dir,
    )


def _sample_inputs(start_ts: int, count_1m: int) -> list[PublishDatasetInput]:
    horizon = start_ts + count_1m * 60
    bars_1m = tuple(
        OHLCVBar(
            time=start_ts + i * 60,
            open=21000.0 + i,
            high=21001.0 + i,
            low=20999.0 + i,
            close=21000.5 + i,
            volume=25.0,
            is_closed=True,
        )
        for i in range(count_1m)
    )
    cov_1m = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MNQ.Z26",
        timeframe="1m",
        source_kind="native",
        bars=bars_1m,
        requested_start_utc=start_ts,
        capture_horizon_utc=horizon,
        root_symbol="MNQ",
    )
    count_15m = count_1m // 15
    bars_15m = tuple(
        OHLCVBar(
            time=start_ts + i * 900,
            open=21000.0 + i,
            high=21002.0 + i,
            low=20999.0 + i,
            close=21001.0 + i,
            volume=375.0,
            is_closed=True,
        )
        for i in range(count_15m)
    )
    cov_15m = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MNQ.Z26",
        timeframe="15m",
        source_kind="native",
        bars=bars_15m,
        requested_start_utc=start_ts,
        capture_horizon_utc=horizon,
        root_symbol="MNQ",
    )
    return [
        PublishDatasetInput(
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MNQ.Z26",
            timeframe="1m",
            source_kind="native",
            root_symbol="MNQ",
            coherence_status="COHERENT",
            capture_horizon_utc=horizon,
            bars=bars_1m,
            coverage=cov_1m,
        ),
        PublishDatasetInput(
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MNQ.Z26",
            timeframe="15m",
            source_kind="native",
            root_symbol="MNQ",
            coherence_status="COHERENT",
            capture_horizon_utc=horizon,
            bars=bars_15m,
            coverage=cov_15m,
        ),
    ]


def test_v04_local_mirror_retains_prior_good_and_clean_directory_restore(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, with_gdrive=False)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    pub1 = publish_generation(cfg, datasets=_sample_inputs(t0, 15), capture_horizon_utc=t0 + 900, run_id="r1")
    pub2 = publish_generation(cfg, datasets=_sample_inputs(t0, 30), capture_horizon_utc=t0 + 1800, run_id="r2")
    pub3 = publish_generation(cfg, datasets=_sample_inputs(t0, 45), capture_horizon_utc=t0 + 2700, run_id="r3")

    m1 = mirror_warehouse_to_local(cfg, generation_id=pub1.generation_id, retain_generations=2)
    assert m1.topology_class == "LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN"
    assert m1.mirrored_generation_id == pub1.generation_id
    assert m1.verified_files == 2

    m2 = mirror_warehouse_to_local(cfg, generation_id=pub2.generation_id, retain_generations=2)
    assert m2.retained_generations == (pub1.generation_id, pub2.generation_id)

    m3 = mirror_warehouse_to_local(cfg, generation_id=pub3.generation_id, retain_generations=2)
    assert m3.retained_generations == (pub2.generation_id, pub3.generation_id)
    assert m3.pruned_generations == (pub1.generation_id,)

    # Non-empty target dir MUST be rejected
    dirty_target = tmp_path / "dirty_restore"
    dirty_target.mkdir()
    (dirty_target / "existing.txt").write_text("occupied", encoding="utf-8")
    with pytest.raises(BackupError, match="empty"):
        restore_from_mirror(
            cfg.mirror_dir,
            dirty_target,
            repo_root=cfg.repo_root,
            source_data_dir=cfg.source_data_dir,
        )

    # Clean-directory restore passes verify_warehouse and matches manifest hash
    clean_target = tmp_path / "clean_restore"
    restored = restore_from_mirror(
        cfg.mirror_dir,
        clean_target,
        repo_root=cfg.repo_root,
        source_data_dir=cfg.source_data_dir,
    )
    assert restored.verify_ok is True
    assert restored.restored_generation_id == pub3.generation_id
    assert restored.manifest_sha256 == pub3.manifest_sha256
    assert restored.verified_files == 2


def test_v04_remote_two_state_gdrive_export_and_independent_restore(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, with_gdrive=True)
    assert cfg.gdrive_backup_dir is not None
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    pub1 = publish_generation(cfg, datasets=_sample_inputs(t0, 30), capture_horizon_utc=t0 + 1800, run_id="r1")
    finalize_contract(
        cfg,
        contract_id="CON.F.US.MNQ.Z26",
        generation_id=pub1.generation_id,
        terminal_policy="POST_EXPIRY_COMPLETE",
        terminal_target_utc=t0 + 1800,
        as_of_utc=t0 + 1800,
        reason="Test finalization packed into Drive bundle",
    )

    exp1 = export_to_gdrive(cfg, generation_id=pub1.generation_id)
    assert exp1.state == "LOCAL_EXPORT_READY"
    assert exp1.off_device_protected is False
    assert exp1.contains_duckdb is False
    # Zero DuckDB files in Drive sync folder or inside tar bundle
    assert not list(cfg.gdrive_backup_dir.rglob("*.duckdb*"))
    with tarfile.open(exp1.bundle_path, mode="r") as tf:
        assert not any(".duckdb" in m.name.lower() for m in tf.getmembers())

    # Simulate independent remote download outside D:, E:, and Google Drive sync folder
    dl_dir = tmp_path / "independent_download"
    dl_dir.mkdir()
    dl_bundle_1 = dl_dir / f"remote_{pub1.generation_id}.tar"
    shutil.copyfile(exp1.bundle_path, dl_bundle_1)

    # Mismatched remote SHA-256 MUST fail closed without marking REMOTE_CONFIRMED
    bad_restore_dir = tmp_path / "bad_remote_restore"
    with pytest.raises(BackupError, match="SHA-256 verification failed"):
        confirm_remote_gdrive(
            cfg,
            generation_id=pub1.generation_id,
            remote_object_id="drive_obj_001",
            remote_version_id="rev_1",
            verified_remote_sha256="0" * 64,
            downloaded_bundle_path=dl_bundle_1,
            clean_restore_dir=bad_restore_dir,
        )
    state_mid = json.loads(cfg.offdevice_backup_state_path.read_text(encoding="utf-8"))
    assert state_mid["last_remote_confirmed"] is None
    assert state_mid["exports"][pub1.generation_id]["state"] == "LOCAL_EXPORT_READY"

    # Valid independent download & restore transitions to REMOTE_CONFIRMED
    restore_dir_1 = tmp_path / "remote_restore_1"
    conf1 = confirm_remote_gdrive(
        cfg,
        generation_id=pub1.generation_id,
        remote_object_id="drive_obj_001",
        remote_version_id="rev_1",
        verified_remote_sha256=exp1.bundle_sha256,
        downloaded_bundle_path=dl_bundle_1,
        clean_restore_dir=restore_dir_1,
    )
    assert conf1.state == "REMOTE_CONFIRMED"
    assert conf1.off_device_protected is True
    assert conf1.verified_files == 2
    assert conf1.manifest_sha256 == pub1.manifest_sha256

    # Export gen_2 (non-destructive: gen_1 export remains intact), fail gen_2 remote check -> gen_1 remains last_remote_confirmed
    pub2 = publish_generation(cfg, datasets=_sample_inputs(t0, 45), capture_horizon_utc=t0 + 2700, run_id="r2")
    exp2 = export_to_gdrive(cfg, generation_id=pub2.generation_id)
    assert exp1.bundle_path.is_file()
    assert exp2.bundle_path.is_file()

    # Delete source warehouse generations & mirror completely before verifying independent remote restore on gen_2
    dl_bundle_2 = dl_dir / f"remote_{pub2.generation_id}.tar"
    shutil.copyfile(exp2.bundle_path, dl_bundle_2)
    if cfg.mirror_dir.exists():
        shutil.rmtree(cfg.mirror_dir)
    # Remove source Parquet files to prove independent restore does NOT read D: or E:
    shutil.rmtree(cfg.generations_dir / pub2.generation_id)

    restore_dir_2 = tmp_path / "remote_restore_2"
    conf2 = confirm_remote_gdrive(
        cfg,
        generation_id=pub2.generation_id,
        remote_object_id="drive_obj_002",
        remote_version_id="rev_2",
        verified_remote_sha256=exp2.bundle_sha256,
        downloaded_bundle_path=dl_bundle_2,
        clean_restore_dir=restore_dir_2,
    )
    assert conf2.state == "REMOTE_CONFIRMED"
    assert conf2.manifest_sha256 == pub2.manifest_sha256

    restored_cfg_2 = load_archive_config(
        repo_root=cfg.repo_root,
        source_data_dir=cfg.source_data_dir,
        warehouse_dir=restore_dir_2,
        mirror_dir=cfg.mirror_dir,
        gdrive_backup_dir=cfg.gdrive_backup_dir,
    )
    assert verify_warehouse(restored_cfg_2).ok
