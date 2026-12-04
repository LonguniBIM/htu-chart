"""WP1B V01 & V03 Horizon: 5-boundary crash recovery, manifest rebuild, finalize, and supersede."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

import pytest

from research.archive.catalog import list_finalization_records, open_catalog
from research.archive.cli import main as cli_main
from research.archive.config import ensure_backend_engine_on_path, load_archive_config
from research.archive.coverage import audit_coverage
from research.archive.lifecycle import (
    MGC_G27_EXPIRY_UTC,
    MGC_G27_FND_UTC,
    LifecycleError,
    finalize_contract,
    supersede_generation,
)
from research.archive.publisher import (
    PublishDatasetInput,
    SimulatedCrashError,
    publish_generation,
    set_explicit_rollback,
    verify_warehouse,
)
from research.archive.recover import rebuild_catalog_only, recover_warehouse

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ, get_session_schedule  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _make_cfg(tmp_path: Path):
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)
    return load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=tmp_path / "warehouse",
        mirror_dir=tmp_path / "mirror",
    )


def _build_full_session_inputs(
    *,
    contract_id: str,
    root_symbol: str,
    session_start: int,
    bar_count_1m: int,
    horizon_utc: int,
    include_15m: bool = True,
) -> list[PublishDatasetInput]:
    bars_1m = tuple(
        OHLCVBar(
            time=session_start + i * 60,
            open=6000.0 + i * 0.25,
            high=6000.5 + i * 0.25,
            low=5999.5 + i * 0.25,
            close=6000.25 + i * 0.25,
            volume=10.0,
            is_closed=True,
        )
        for i in range(bar_count_1m)
    )
    cov_1m = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id=contract_id,
        timeframe="1m",
        source_kind="native",
        bars=bars_1m,
        requested_start_utc=session_start,
        capture_horizon_utc=horizon_utc,
        root_symbol=root_symbol,
    )
    inputs = [
        PublishDatasetInput(
            provider="topstepx",
            live_mode=False,
            contract_id=contract_id,
            timeframe="1m",
            source_kind="native",
            root_symbol=root_symbol,
            coherence_status="COHERENT",
            capture_horizon_utc=horizon_utc,
            bars=bars_1m,
            coverage=cov_1m,
        )
    ]
    if include_15m:
        count_15m = bar_count_1m // 15
        bars_15m = tuple(
            OHLCVBar(
                time=session_start + i * 900,
                open=6000.0 + i,
                high=6002.0 + i,
                low=5999.0 + i,
                close=6001.0 + i,
                volume=150.0,
                is_closed=True,
            )
            for i in range(count_15m)
        )
        cov_15m = audit_coverage(
            provider="topstepx",
            live_mode=False,
            contract_id=contract_id,
            timeframe="15m",
            source_kind="native",
            bars=bars_15m,
            requested_start_utc=session_start,
            capture_horizon_utc=horizon_utc,
            root_symbol=root_symbol,
        )
        inputs.append(
            PublishDatasetInput(
                provider="topstepx",
                live_mode=False,
                contract_id=contract_id,
                timeframe="15m",
                source_kind="native",
                root_symbol=root_symbol,
                coherence_status="COHERENT",
                capture_horizon_utc=horizon_utc,
                bars=bars_15m,
                coverage=cov_15m,
            )
        )
    return inputs


def test_v01_wp1b_five_crash_boundaries_and_manifest_only_rebuild(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    base_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=15,
        horizon_utc=t0 + 900,
    )
    pub1 = publish_generation(cfg, datasets=base_inputs, capture_horizon_utc=t0 + 900, run_id="run_base")
    assert verify_warehouse(cfg).ok

    next_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=30,
        horizon_utc=t0 + 1800,
    )

    # Boundary 1: pre_stage_complete (leaves staging/<gen_id> partial orphan)
    with pytest.raises(SimulatedCrashError, match="pre_stage_complete"):
        publish_generation(cfg, datasets=next_inputs, capture_horizon_utc=t0 + 1800, run_id="run_b1", crash_after="pre_stage_complete")
    assert any(cfg.staging_dir.iterdir())
    rec1 = recover_warehouse(cfg, reason="Recover boundary 1")
    assert rec1.committed_generations == (pub1.generation_id,)
    assert len(rec1.orphans_removed) >= 1
    assert not list(cfg.staging_dir.iterdir())

    # Boundary 2: pre_manifest (leaves generations/<gen_id> without manifest.json + manifest.json.tmp)
    with pytest.raises(SimulatedCrashError, match="pre_manifest"):
        publish_generation(cfg, datasets=next_inputs, capture_horizon_utc=t0 + 1800, run_id="run_b2", crash_after="pre_manifest")
    rec2 = recover_warehouse(cfg, reason="Recover boundary 2")
    assert rec2.committed_generations == (pub1.generation_id,)
    assert len(rec2.orphans_removed) >= 1

    # Boundary 3: post_manifest_pre_current (manifest committed, CURRENT still points to gen_1)
    with pytest.raises(SimulatedCrashError, match="post_manifest_pre_current"):
        publish_generation(cfg, datasets=next_inputs, capture_horizon_utc=t0 + 1800, run_id="run_b3", crash_after="post_manifest_pre_current")
    rec3 = recover_warehouse(cfg, reason="Recover boundary 3")
    assert len(rec3.committed_generations) == 2
    assert rec3.current_pointer_action == "REPAIRED_TO_LATEST_COMMITTED"
    assert rec3.active_generation_id == rec3.committed_generations[-1]

    # Boundary 4: post_current_pre_catalog (CURRENT updated, DuckDB stale)
    b4_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=45,
        horizon_utc=t0 + 2700,
    )
    with pytest.raises(SimulatedCrashError, match="post_current_pre_catalog"):
        publish_generation(cfg, datasets=b4_inputs, capture_horizon_utc=t0 + 2700, run_id="run_b4", crash_after="post_current_pre_catalog")
    rec4 = recover_warehouse(cfg, reason="Recover boundary 4")
    assert len(rec4.committed_generations) == 3
    assert verify_warehouse(cfg).ok

    # Boundary 5: post_catalog_pre_ledger (DuckDB updated, snapshot_ledger.jsonl missing last line)
    b5_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=60,
        horizon_utc=t0 + 3600,
    )
    with pytest.raises(SimulatedCrashError, match="post_catalog_pre_ledger"):
        publish_generation(cfg, datasets=b5_inputs, capture_horizon_utc=t0 + 3600, run_id="run_b5", crash_after="post_catalog_pre_ledger")
    ledger_lines_before = cfg.ledger_path.read_text(encoding="utf-8").splitlines()
    assert len(ledger_lines_before) == 3
    rec5 = recover_warehouse(cfg, reason="Recover boundary 5")
    assert len(rec5.committed_generations) == 4
    ledger_lines_after = cfg.ledger_path.read_text(encoding="utf-8").splitlines()
    assert len(ledger_lines_after) == 4
    assert rec5.recovery_log_path.is_file()

    # Rollback to pub1, delete DuckDB & ledger completely, and rebuild from manifests only
    set_explicit_rollback(cfg, generation_id=pub1.generation_id, reason="Test rollback preservation across rebuild")
    cfg.duckdb_path.unlink()
    cfg.ledger_path.unlink()
    rebuilt = rebuild_catalog_only(cfg)
    assert rebuilt.current_pointer_action == "PRESERVED_EXPLICIT_ROLLBACK"
    assert rebuilt.active_generation_id == pub1.generation_id
    assert len(rebuilt.committed_generations) == 4
    v_rep = verify_warehouse(cfg)
    assert v_rep.ok, v_rep.errors
    assert v_rep.selection_mode == "EXPLICIT_ROLLBACK"


def test_v01_v03_horizon_finalization_mgc_fnd_guard_and_supersede(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    # Complete 60-minute window for MES.Z26 and MGC.G27
    mes_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=60,
        horizon_utc=t0 + 3600,
    )
    mgc_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MGC.G27",
        root_symbol="MGC",
        session_start=t0,
        bar_count_1m=60,
        horizon_utc=t0 + 3600,
    )
    pub1 = publish_generation(
        cfg,
        datasets=mes_inputs + mgc_inputs,
        capture_horizon_utc=t0 + 3600,
        run_id="run_fin_1",
    )
    manifest_sha_before = hashlib.sha256(pub1.manifest_path.read_bytes()).hexdigest()

    # R3: MGC.G27 FND (2027-01-29) MUST NOT be hardcoded as POST_EXPIRY_COMPLETE
    with pytest.raises(LifecycleError, match="FND"):
        finalize_contract(
            cfg,
            contract_id="CON.F.US.MGC.G27",
            generation_id=pub1.generation_id,
            terminal_policy="POST_EXPIRY_COMPLETE",
            terminal_target_utc=MGC_G27_FND_UTC,
            as_of_utc=MGC_G27_FND_UTC + 3600,
            reason="Invalid FND post-expiry claim",
        )

    # Unavailable terminal tail on MES.Z26 -> FINALIZED_INCOMPLETE_PROVIDER_GAP without breaking gen_1
    fin_gap = finalize_contract(
        cfg,
        contract_id="CON.F.US.MES.Z26",
        generation_id=pub1.generation_id,
        terminal_policy="POST_EXPIRY_COMPLETE",
        terminal_target_utc=1797604200,
        as_of_utc=1797604200 + 60,
        allow_unavailable_tail=True,
        reason="Provider retired Z26 tail early",
    )
    assert fin_gap.finalization_status == "FINALIZED_INCOMPLETE_PROVIDER_GAP"
    assert fin_gap.record_path.is_file()
    assert hashlib.sha256(pub1.manifest_path.read_bytes()).hexdigest() == manifest_sha_before

    # MGC.G27 under FND_LIMITED_RESEARCH_HORIZON with terminal_target_utc == horizon succeeds as COMPLETE
    fin_fnd_ok = finalize_contract(
        cfg,
        contract_id="CON.F.US.MGC.G27",
        generation_id=pub1.generation_id,
        terminal_policy="FND_LIMITED_RESEARCH_HORIZON",
        terminal_target_utc=t0 + 3600,
        as_of_utc=t0 + 3600,
        reason="Research horizon up to FND policy boundary",
    )
    assert fin_fnd_ok.finalization_status == "FINALIZED_COMPLETE"

    # MGC.G27 post-expiry (2027-02-24) with horizon < 2027-02-24 and allow_unavailable_tail=False -> INCOMPLETE_PROVIDER_GAP
    fin_mgc_exp_gap = finalize_contract(
        cfg,
        contract_id="CON.F.US.MGC.G27",
        generation_id=pub1.generation_id,
        terminal_policy="POST_EXPIRY_COMPLETE",
        terminal_target_utc=MGC_G27_EXPIRY_UTC,
        as_of_utc=MGC_G27_EXPIRY_UTC + 60,
        reason="Post-expiry check with missing tail",
    )
    assert fin_mgc_exp_gap.finalization_status == "FINALIZED_INCOMPLETE_PROVIDER_GAP"
    assert fin_mgc_exp_gap.finalization_seq == 2

    # Additive supersede leaves prior manifest untouched
    mes_sup_inputs = _build_full_session_inputs(
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
        session_start=t0,
        bar_count_1m=75,
        horizon_utc=t0 + 4500,
    )
    pub2 = supersede_generation(
        cfg,
        supersedes_generation_id=pub1.generation_id,
        reason="Corrected tail extension",
        datasets=mes_sup_inputs,
        capture_horizon_utc=t0 + 4500,
        run_id="run_sup_2",
    )
    assert pub2.generation_id != pub1.generation_id
    assert hashlib.sha256(pub1.manifest_path.read_bytes()).hexdigest() == manifest_sha_before
    m2 = json.loads(pub2.manifest_path.read_text(encoding="utf-8"))
    assert m2["supersedes_generation_id"] == pub1.generation_id

    # Rebuild catalog from disk and confirm contract_finalizations survives 100%
    cfg.duckdb_path.unlink()
    rebuilt = rebuild_catalog_only(cfg)
    assert rebuilt.finalizations_loaded == 3
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        rows = list_finalization_records(conn)
        assert len(rows) == 3
    finally:
        conn.close()
    assert verify_warehouse(cfg).ok
