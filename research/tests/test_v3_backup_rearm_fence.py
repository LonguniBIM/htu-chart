"""R1B verification tests: 8+2 snapshot parity, external dispatch fence, tail recovery, and daily_sync matrix."""

from __future__ import annotations

import json
import sqlite3
import tarfile
import threading
import time
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research.archive.backup import (
    BackupError,
    confirm_remote_gdrive,
    export_to_gdrive,
    mirror_warehouse_to_local,
    restore_from_mirror,
    verify_snapshot_directory,
)
from research.archive.catalog import ensure_archive_schema, open_catalog
from research.archive.cli import main as cli_main
from research.archive.config import (
    ArchiveConfig,
    ResourceGuardError,
    ensure_backend_engine_on_path,
    load_archive_config,
)
from research.archive.coverage import audit_coverage
from research.archive.lifecycle import finalize_contract
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json, publish_generation
from research.archive.recover import recover_warehouse
from research.eval.campaign import (
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
    build_v3_fut_campaign,
    build_v3_fx_campaign,
)
from research.features.policies import (
    POLICY_ID_CHAMPION_V3_FUT,
    POLICY_ID_CHAMPION_V3_FX,
    build_v3_policy_records,
)
from research.ops import daily_sync as ds_mod
from research.ops import milestone_alerts as ma
from research.ops.milestone_alerts import (
    ChannelDispatchOutcome,
    FenceReconciliationError,
    RearmError,
    claims_journal_path,
    dispatch_fence_lock_path,
    dispatch_fence_state_path,
    evaluate_and_dispatch_milestone_alerts,
    initialize_first_activation_dispatch,
    quiesce_dispatch_for_rollback,
    rearm_receipt_path,
    rearm_post_restore_dispatch,
    reconcile_fence_with_journal,
)
from research.ops.shadow_capture import (
    CampaignCaptureSummary,
    ShadowCaptureReport,
    build_shadow_commit_envelope,
    shadow_state_path,
)

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _make_cfg(tmp_path: Path, *, with_gdrive: bool = True, ext_dir: Path | None = None) -> ArchiveConfig:
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True, exist_ok=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True, exist_ok=True)
    gdrive_dir = (tmp_path / "gdrive_sync") if with_gdrive else None
    cfg = load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=tmp_path / "d_warehouse",
        mirror_dir=tmp_path / "e_mirror",
        gdrive_backup_dir=gdrive_dir,
        external_alert_dir=ext_dir if ext_dir is not None else (tmp_path / "ext_alerts"),
    )
    return replace(cfg, min_free_ram_bytes=0, lock_timeout_sec=1.0)


def _sample_inputs(start_ts: int, count_1m: int = 30):
    horizon = start_ts + count_1m * 60
    bars_1m = tuple(
        OHLCVBar(
            time=start_ts + i * 60,
            open=6000.0 + i * 0.25,
            high=6000.5 + i * 0.25,
            low=5999.5 + i * 0.25,
            close=6000.25 + i * 0.25,
            volume=10.0,
            is_closed=True,
        )
        for i in range(count_1m)
    )
    cov = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        source_kind="native",
        bars=bars_1m,
        requested_start_utc=start_ts,
        capture_horizon_utc=horizon,
        root_symbol="MES",
    )
    from research.archive.publisher import PublishDatasetInput

    return [
        PublishDatasetInput(
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            timeframe="1m",
            source_kind="native",
            root_symbol="MES",
            coherence_status="COHERENT",
            capture_horizon_utc=horizon,
            bars=bars_1m,
            coverage=cov,
        )
    ]


def _seed_all_8_domains(cfg: ArchiveConfig, gen_id: str, manifest_sha: str, t0: int) -> None:
    """Seed calendar, rollovers, policies, features, sim (incl. shadow_commits), and eval."""
    finalize_contract(
        cfg,
        contract_id="CON.F.US.MES.Z26",
        generation_id=gen_id,
        terminal_policy="POST_EXPIRY_COMPLETE",
        terminal_target_utc=t0 + 1800,
        as_of_utc=t0 + 1800,
        reason="r1b parity seed",
    )
    _atomic_write_json(
        cfg.calendar_dir / "calendar_events.json",
        {
            "schema_version": "bt7h.calendar.v1",
            "events": [
                {
                    "event_id": "cal_holiday_2027_01",
                    "root_symbol": "MES",
                    "contract_id": "CON.F.US.MES.H27",
                    "event_type": "EARLY_CLOSE",
                    "event_date": "2027-01-18",
                    "event_utc": int(datetime(2027, 1, 18, 18, 0, tzinfo=UTC).timestamp()),
                    "early_close_et": "13:00",
                    "is_full_close": False,
                    "observation_date": "2027-01-01",
                    "is_universal_guarantee": False,
                    "source_tag": "seed",
                    "notes": "MLK early close",
                    "updated_at_utc": int(datetime(2027, 1, 1, 0, 0, tzinfo=UTC).timestamp()),
                }
            ],
        },
    )
    _atomic_write_json(
        cfg.rollovers_dir / "roll_mes_001.json",
        {
            "provider": "topstepx",
            "live_mode": False,
            "root_symbol": "MES",
            "timeframe": "15m",
            "source_kind": "native",
            "roll_seq": 1,
            "revision_seq": 1,
            "old_contract_id": "CON.F.US.MES.H27",
            "new_contract_id": "CON.F.US.MES.M27",
            "roll_decision_utc": int(datetime(2027, 3, 12, 14, 0, tzinfo=UTC).timestamp()),
            "ledger_available_at_utc": int(datetime(2027, 3, 12, 14, 15, tzinfo=UTC).timestamp()),
            "roll_status": "COMMITTED",
            "missing_overlap_policy": "INELIGIBLE",
            "policy_version": "v1",
            "pre_roll_buffer_sec": 86400,
            "reason": "quarterly roll",
        },
    )
    policies = build_v3_policy_records(now_utc=1798761600)
    _atomic_write_json(
        cfg.policies_dir / "policy_definitions.json",
        {
            "schema_version": "bt7h.policies.v1",
            "policies": [p.to_catalog_dict() for p in policies],
        },
    )
    _atomic_write_json(
        cfg.features_dir / "features_mes_001.json",
        {
            "schema_version": "bt7h.features.v1",
            "rows": [
                {
                    "event_id": "feat_evt_001",
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": "CON.F.US.MES.H27",
                    "timeframe": "135m",
                    "source_kind": "native",
                    "feature_version": "bt7h_v3",
                    "root_symbol": "MES",
                    "bar_135m_time_utc": int(datetime(2027, 1, 5, 13, 45, tzinfo=UTC).timestamp()),
                    "bar_135m_close_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "decision_time_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "source_available_at_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "processing_delay_sec": 60,
                    "order_eligible_utc": int(datetime(2027, 1, 5, 16, 1, tzinfo=UTC).timestamp()),
                    "eligibility_status": "ELIGIBLE",
                    "eligibility_reason": "OK",
                    "required_support_buckets": 9,
                    "observed_valid_support_buckets": 9,
                    "support_complete": True,
                    "mgc_join_status": "NOT_APPLICABLE",
                    "zone_id": "z1",
                    "zone_kind": "HIGH",
                    "zone_activated_at_close_utc": int(datetime(2027, 1, 5, 12, 0, tzinfo=UTC).timestamp()),
                    "zone_bot": 5995.0,
                    "zone_mid": 5997.5,
                    "zone_top": 6000.0,
                    "zone_width_ticks": 20.0,
                    "case_type": "CASE_1_BREAK",
                    "trade_direction": "LONG",
                    "ny_session_bucket": "NY_AM",
                    "session_bucket_version": "v1",
                    "bar_open": 5998.0,
                    "bar_high": 6002.0,
                    "bar_low": 5997.0,
                    "bar_close": 6001.0,
                    "bar_volume": 1000.0,
                    "sweep_depth_ticks": 4.0,
                    "wick_ratio": 0.25,
                    "body_ratio": 0.6,
                    "features_json": "{}",
                    "feature_row_sha256": "a" * 64,
                    "created_at_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                }
            ],
        },
    )
    # Shadow commit inside sim/shadow_commits/<campaign_id>/
    champ_fut = next(p for p in policies if p.policy_id == POLICY_ID_CHAMPION_V3_FUT)
    ts_clean = int(datetime(2027, 1, 5, 15, 0, tzinfo=UTC).timestamp())
    outcome = {
        "campaign_id": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        "run_id": "shadow_v3_live",
        "opportunity_id": "opp_snap_1",
        "event_id": "evt_snap_1",
        "policy_id": champ_fut.policy_id,
        "policy_spec_sha256": champ_fut.policy_spec_sha256,
        "profile_id": "topstep_50k_combine_dll1000_v2_fx",
        "provider": "topstepx",
        "live_mode": False,
        "contract_id": "CON.F.US.MES.H27",
        "timeframe": "135m",
        "source_kind": "native",
        "root_symbol": "MES",
        "entry_timeframe": "135m",
        "rr_target": 2.0,
        "trade_direction": "LONG",
        "anchor_policy": "TRANSLATED_ATR_BRACKET",
        "decision_time_utc": ts_clean,
        "order_eligible_utc": ts_clean + 60,
        "processing_delay_sec": 60,
        "effective_flatten_utc": ts_clean + 7200,
        "sizing_ref_price": 6000.0,
        "modeled_entry_fill": 6000.25,
        "modeled_sl_price": 5995.25,
        "sl_ticks": 20,
        "modeled_fill_to_stop_ticks": 20,
        "one_c_modeled_risk_dollars": 25.0,
        "qty": 1,
        "initial_modeled_risk_dollars": 25.0,
        "net_pnl_dollars": 50.0,
        "net_r_deployed": 2.0,
        "outcome_status": "FILLED_CLOSED",
        "exit_reason": "TARGET",
        "ambiguous_1m_bar": False,
        "created_at_utc": ts_clean,
        "source_generation_id": gen_id,
        "resolved_generation_id": gen_id,
        "window_tag": "CLEAN_OOS_2027",
        "outcome_available_at_utc": ts_clean + 3660,
    }
    env = build_shadow_commit_envelope(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        revision_seq=1,
        prev_commit_id=None,
        generation_id=gen_id,
        action_outcomes=[outcome],
    )
    cdir = cfg.sim_dir / "shadow_commits" / CAMPAIGN_ID_BT7H_V3_FUT_2027Q1
    cdir.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(cdir / f"commit_000001_{gen_id}_{env['commit_id'][:12]}.json", env)

    fut_camp = build_v3_fut_campaign(
        data_manifest_sha256=manifest_sha,
        champion_policy_sha256=champ_fut.policy_spec_sha256,
        activated_at_utc=1798761600,
        now_utc=1798761600,
    )
    _atomic_write_json(
        cfg.eval_dir / f"campaign_{fut_camp.campaign_id}.json",
        {"evaluation_campaigns": [fut_camp.to_catalog_dict()]},
    )


def _table_counts(duckdb_path: Path) -> dict[str, int]:
    conn = open_catalog(duckdb_path, read_only=True)
    try:
        tables = (
            "archive_generations",
            "contract_finalizations",
            "calendar_events",
            "contract_rollover_ledger",
            "policy_definitions",
            "causal_signal_features",
            "action_outcomes",
            "evaluation_campaigns",
        )
        return {t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]) for t in tables}
    finally:
        conn.close()


def _seed_v3_campaigns_for_alerts(
    cfg: ArchiveConfig,
    *,
    fut_outcomes: int = 30,
    fx_outcomes: int = 30,
    fut_rolls: list[tuple[str, str, int, int, str, str, str, str]] | None = None,
    fx_rolls: list[tuple[str, str, int, int, str, str, str, str]] | None = None,
    armed: bool = True,
    commit_id: str = "commit_abc123",
    gen_id: str = "gen_001",
    receipt_sha: str | None = None,
) -> dict[str, str]:
    policies = {p.policy_id: p for p in build_v3_policy_records(now_utc=1798761600)}
    fut_camp = build_v3_fut_campaign(
        data_manifest_sha256="manifest_sha",
        champion_policy_sha256=policies[POLICY_ID_CHAMPION_V3_FUT].policy_spec_sha256,
        activated_at_utc=1798761600,
        now_utc=1798761600,
    )
    fx_camp = build_v3_fx_campaign(
        data_manifest_sha256="manifest_sha",
        champion_policy_sha256=policies[POLICY_ID_CHAMPION_V3_FX].policy_spec_sha256,
        activated_at_utc=1798761600,
        now_utc=1798761600,
    )

    cfg.catalog_dir.mkdir(parents=True, exist_ok=True)
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ensure_archive_schema(conn)
        for camp in (fut_camp, fx_camp):
            d = camp.to_catalog_dict()
            conn.execute(
                """
                INSERT OR REPLACE INTO evaluation_campaigns (
                    campaign_id, campaign_name, status, profile_id, data_manifest_sha256,
                    schema_version, champion_policy_id, champion_policy_sha256,
                    challenger_policy_ids_json, excluded_windows_json,
                    eligibility_policy_json, eligibility_policy_sha256,
                    wr_representation, retention_denominator_selector, paired_block_unit_selector,
                    mandatory_completeness_check, policy_complete, frozen_at_utc, created_at_utc,
                    provider, live_mode, source_kind, archive_timeframe, root_symbols_json,
                    activated_at_utc, campaign_end_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    d["campaign_id"],
                    d["campaign_name"],
                    d["status"],
                    d["profile_id"],
                    d["data_manifest_sha256"],
                    d["schema_version"],
                    d["champion_policy_id"],
                    d["champion_policy_sha256"],
                    d["challenger_policy_ids_json"],
                    d["excluded_windows_json"],
                    d["eligibility_policy_json"],
                    d["eligibility_policy_sha256"],
                    d["wr_representation"],
                    d["retention_denominator_selector"],
                    d["paired_block_unit_selector"],
                    d["mandatory_completeness_check"],
                    d["policy_complete"],
                    d["frozen_at_utc"],
                    d["created_at_utc"],
                    d["provider"],
                    d["live_mode"],
                    d["source_kind"],
                    d["archive_timeframe"],
                    d["root_symbols_json"],
                    d["activated_at_utc"],
                    d["campaign_end_utc"],
                ],
            )

        for camp, pol_id, root, count in (
            (fut_camp, POLICY_ID_CHAMPION_V3_FUT, "MES", fut_outcomes),
            (fx_camp, POLICY_ID_CHAMPION_V3_FX, "6E", fx_outcomes),
        ):
            pol_sha = policies[pol_id].policy_spec_sha256
            for i in range(count):
                day = date(2027, 1, 5) + timedelta(days=i * 2)
                ts = int(datetime(day.year, day.month, day.day, 10, 0, tzinfo=NY_TZ).timestamp())
                pnl = 200.0 if i < count // 2 else -100.0
                conn.execute(
                    """
                    INSERT OR REPLACE INTO action_outcomes (
                        campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                        profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                        root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                        decision_time_utc, order_eligible_utc, processing_delay_sec,
                        effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                        sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                        initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                        outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc,
                        source_generation_id, resolved_generation_id, window_tag, outcome_available_at_utc
                    )
                    VALUES (?, 'shadow_v3_live', ?, ?, ?, ?, 'topstep_50k_combine_dll1000_v2_fx',
                            'topstepx', FALSE, ?, '135m', 'native', ?, '135m', 2.0, 'LONG',
                            'TRANSLATED_ATR_BRACKET', ?, ?, 60, ?, 100.0, 100.0, 99.0, 10, 10,
                            250.0, 1, 250.0, ?, ?, 'FILLED_CLOSED', 'TARGET', FALSE, ?, ?, ?, 'CLEAN_OOS_2027', ?)
                    """,
                    [
                        camp.campaign_id,
                        f"{camp.campaign_id}_opp_{i:04d}",
                        f"{camp.campaign_id}_evt_{i:04d}",
                        pol_id,
                        pol_sha,
                        f"CON.F.US.{root}.H27",
                        root,
                        ts,
                        ts + 60,
                        ts + 3600,
                        pnl,
                        1.0 if pnl > 0 else -1.0,
                        ts,
                        gen_id,
                        gen_id,
                        ts + 3600,
                    ],
                )

        for rows in (fut_rolls or [], fx_rolls or []):
            for root_sym, tf, r_seq, rev_seq, old_c, new_c, r_status, avail_dt in rows:
                r_ts = int(datetime.fromisoformat(avail_dt).timestamp())
                conn.execute(
                    """
                    INSERT OR REPLACE INTO contract_rollover_ledger (
                        provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                        old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                        roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
                    )
                    VALUES ('topstepx', FALSE, ?, ?, 'native', ?, ?, ?, ?, ?, ?, ?, 'INELIGIBLE', 'v1', 86400, 'test')
                    """,
                    [root_sym, tf, r_seq, rev_seq, old_c, new_c, r_ts, r_ts, r_status],
                )
    finally:
        conn.close()

    _atomic_write_json(
        shadow_state_path(cfg),
        {
            "schema_version": "bt7h.ops.shadow_capture_state.v1",
            "lifecycle_mode": "FRESH_ACTIVE" if armed else "RESTORED_DISARMED",
            "post_restore_dispatch_armed": armed,
            "rearm_receipt_sha256": receipt_sha,
            "rearm_reconciliation_receipt": None,
            "campaigns": {
                CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: {
                    "acknowledged_revision_seq": 1,
                    "acknowledged_commit_id": commit_id,
                    "acknowledged_generation_id": gen_id,
                    "verified": True,
                },
                CAMPAIGN_ID_BT7H_V3_FX_2027Q1: {
                    "acknowledged_revision_seq": 1,
                    "acknowledged_commit_id": commit_id,
                    "acknowledged_generation_id": gen_id,
                    "verified": True,
                },
            },
        },
    )
    return {
        "fut": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        "fx": CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
    }


def _make_shadow_report(
    gen_id: str,
    *,
    commit_id: str = "commit_abc123",
    fut_verified: bool = True,
    fx_verified: bool = True,
    status: str = "COMPLETED",
) -> ShadowCaptureReport:
    return ShadowCaptureReport(
        status=status,  # type: ignore[arg-type]
        generation_id=gen_id,
        capture_horizon_utc=1805000000,
        campaigns={
            CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: CampaignCaptureSummary(
                campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
                verified=fut_verified,
                status="COMPLETED" if fut_verified else "PARTIAL_DEGRADED",
                commit_id=commit_id,
                revision_seq=1,
                commit_path=None,
                offered_count=30,
                outcome_row_count=60,
                gate_na_fail_open_count=0,
                degraded_roots={} if fut_verified else {"MES": "DEGRADED_MISSING_INPUT"},
            ),
            CAMPAIGN_ID_BT7H_V3_FX_2027Q1: CampaignCaptureSummary(
                campaign_id=CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
                verified=fx_verified,
                status="COMPLETED" if fx_verified else "PARTIAL_DEGRADED",
                commit_id=commit_id,
                revision_seq=1,
                commit_path=None,
                offered_count=30,
                outcome_row_count=60,
                gate_na_fail_open_count=0,
                degraded_roots={} if fx_verified else {"6E": "DEGRADED_MISSING_INPUT"},
            ),
        },
    )


def _create_source_fixture(source_data_dir: Path, start_ts: int, count: int = 20) -> int:
    source_data_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(source_data_dir / "metadata.db"))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS coverage_intervals (
                provider TEXT, live_mode INTEGER, contract_id TEXT, timeframe TEXT,
                start_ts INTEGER, end_ts INTEGER, status TEXT, quarantined_count INTEGER,
                truncated INTEGER, provider_gap INTEGER, updated_at_utc INTEGER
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


# ---------------------------------------------------------------------------
# Test 1: 8+2 Snapshot Parity, EMPTY Digest Verification, Undeclared Rejection
# ---------------------------------------------------------------------------


def test_snapshot_calendar_features_parity_and_rejection(tmp_path: Path) -> None:
    """Contract: All 4 backup/prune/restore paths match recover_warehouse() table-for-table across all 8 domains,
    verify valid EMPTY file digests, reject undeclared files, preserve distinct snapshot_ids on same gen_id, and disarm on restore.
    Defect caught: Omitting calendar/features, admitting undeclared files, or leaving restored warehouses armed.
    """
    cfg = _make_cfg(tmp_path, with_gdrive=True)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    pub1 = publish_generation(cfg, datasets=_sample_inputs(t0, 30), capture_horizon_utc=t0 + 1800, run_id="r1")
    _seed_all_8_domains(cfg, pub1.generation_id, pub1.manifest_sha256, t0)

    # Mark warehouse armed before backup so we prove restore ALWAYS disarms
    _atomic_write_json(
        shadow_state_path(cfg),
        {
            "schema_version": "bt7h.ops.shadow_capture_state.v1",
            "lifecycle_mode": "FRESH_ACTIVE",
            "post_restore_dispatch_armed": True,
            "rearm_reconciliation_receipt": {"dummy": True},
            "campaigns": {},
        },
    )
    recover_warehouse(cfg)
    src_counts = _table_counts(cfg.duckdb_path)
    assert src_counts["calendar_events"] == 1
    assert src_counts["causal_signal_features"] == 1
    assert src_counts["action_outcomes"] == 1
    assert src_counts["evaluation_campaigns"] == 1

    # Mirror 1 (POPULATED calendar & features)
    m1 = mirror_warehouse_to_local(cfg, generation_id=pub1.generation_id, retain_generations=2)
    assert m1.snapshot_id is not None
    assert m1.snapshot_id.startswith(f"{pub1.generation_id}__")
    assert _table_counts(cfg.mirror_dir / "catalog" / "warehouse.duckdb") == src_counts

    # Same gen_id + modified alert ledger => DISTINCT snapshot_id, older preserved!
    _atomic_write_json(
        cfg.ops_dir / "milestone_alerts_sent.json",
        {"schema_version": "bt7h.ops.milestone_alerts_sent.v1", "campaigns": {"c1": {"S01_READY": {"claimed_for_dispatch": True}}}},
    )
    m1_b = mirror_warehouse_to_local(cfg, generation_id=pub1.generation_id, retain_generations=2)
    assert m1_b.snapshot_id is not None
    assert m1_b.snapshot_id != m1.snapshot_id
    assert (cfg.mirror_dir / "snapshots" / m1.snapshot_id).is_dir()
    assert (cfg.mirror_dir / "snapshots" / m1_b.snapshot_id).is_dir()

    # Valid EMPTY calendar/features file digests recorded & verified
    _atomic_write_json(cfg.calendar_dir / "calendar_events.json", {"events": []})
    _atomic_write_json(cfg.features_dir / "features_mes_001.json", {"rows": []})
    m_empty = mirror_warehouse_to_local(cfg, generation_id=pub1.generation_id, retain_generations=2)
    empty_snap_manifest = json.loads(
        (cfg.mirror_dir / "snapshots" / m_empty.snapshot_id / "research_snapshot_manifest.json").read_text(encoding="utf-8")
    )
    assert empty_snap_manifest["domains"]["calendar"]["presence"] == "EMPTY"
    assert empty_snap_manifest["domains"]["calendar"]["file_count"] == 1
    assert empty_snap_manifest["domains"]["features"]["presence"] == "EMPTY"

    # Corrupt valid EMPTY file digest MUST be rejected (before pub3 prunes pub1 snapshots)
    empty_cal = cfg.mirror_dir / "snapshots" / m_empty.snapshot_id / "calendar" / "calendar_events.json"
    assert empty_cal.is_file()
    orig_empty_bytes = empty_cal.read_bytes()
    empty_cal.write_text('{"events": []} ', encoding="utf-8")
    with pytest.raises(BackupError, match="Size mismatch|SHA-256 mismatch"):
        verify_snapshot_directory(cfg.mirror_dir / "snapshots" / m_empty.snapshot_id)
    empty_cal.write_bytes(orig_empty_bytes)
    verify_snapshot_directory(cfg.mirror_dir / "snapshots" / m_empty.snapshot_id)

    # Mirror prune rebuild preserves all 8 domains on active snapshot
    pub2 = publish_generation(cfg, datasets=_sample_inputs(t0, 45), capture_horizon_utc=t0 + 2700, run_id="r2")
    pub3 = publish_generation(cfg, datasets=_sample_inputs(t0, 60), capture_horizon_utc=t0 + 3600, run_id="r3")
    _atomic_write_json(
        cfg.calendar_dir / "calendar_events.json",
        {
            "schema_version": "bt7h.calendar.v1",
            "events": [
                {
                    "event_id": "cal_holiday_2027_01",
                    "root_symbol": "MES",
                    "contract_id": "CON.F.US.MES.H27",
                    "event_type": "EARLY_CLOSE",
                    "event_date": "2027-01-18",
                    "event_utc": int(datetime(2027, 1, 18, 18, 0, tzinfo=UTC).timestamp()),
                    "early_close_et": "13:00",
                    "is_full_close": False,
                    "observation_date": "2027-01-01",
                    "is_universal_guarantee": False,
                    "source_tag": "seed",
                    "notes": "MLK early close",
                    "updated_at_utc": int(datetime(2027, 1, 1, 0, 0, tzinfo=UTC).timestamp()),
                }
            ],
        },
    )
    _atomic_write_json(
        cfg.features_dir / "features_mes_001.json",
        {
            "schema_version": "bt7h.features.v1",
            "rows": [
                {
                    "event_id": "feat_evt_001",
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": "CON.F.US.MES.H27",
                    "timeframe": "135m",
                    "source_kind": "native",
                    "feature_version": "bt7h_v3",
                    "root_symbol": "MES",
                    "bar_135m_time_utc": int(datetime(2027, 1, 5, 13, 45, tzinfo=UTC).timestamp()),
                    "bar_135m_close_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "decision_time_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "source_available_at_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                    "processing_delay_sec": 60,
                    "order_eligible_utc": int(datetime(2027, 1, 5, 16, 1, tzinfo=UTC).timestamp()),
                    "eligibility_status": "ELIGIBLE",
                    "eligibility_reason": "OK",
                    "required_support_buckets": 9,
                    "observed_valid_support_buckets": 9,
                    "support_complete": True,
                    "mgc_join_status": "NOT_APPLICABLE",
                    "zone_id": "z1",
                    "zone_kind": "HIGH",
                    "zone_activated_at_close_utc": int(datetime(2027, 1, 5, 12, 0, tzinfo=UTC).timestamp()),
                    "zone_bot": 5995.0,
                    "zone_mid": 5997.5,
                    "zone_top": 6000.0,
                    "zone_width_ticks": 20.0,
                    "case_type": "CASE_1_BREAK",
                    "trade_direction": "LONG",
                    "ny_session_bucket": "NY_AM",
                    "session_bucket_version": "v1",
                    "bar_open": 5998.0,
                    "bar_high": 6002.0,
                    "bar_low": 5997.0,
                    "bar_close": 6001.0,
                    "bar_volume": 1000.0,
                    "sweep_depth_ticks": 4.0,
                    "wick_ratio": 0.25,
                    "body_ratio": 0.6,
                    "features_json": "{}",
                    "feature_row_sha256": "a" * 64,
                    "created_at_utc": int(datetime(2027, 1, 5, 16, 0, tzinfo=UTC).timestamp()),
                }
            ],
        },
    )
    mirror_warehouse_to_local(cfg, generation_id=pub2.generation_id, retain_generations=2)
    m3 = mirror_warehouse_to_local(cfg, generation_id=pub3.generation_id, retain_generations=2)
    assert m3.pruned_generations == (pub1.generation_id,)
    assert _table_counts(cfg.mirror_dir / "catalog" / "warehouse.duckdb")["calendar_events"] == 1
    assert _table_counts(cfg.mirror_dir / "catalog" / "warehouse.duckdb")["causal_signal_features"] == 1
    assert _table_counts(cfg.mirror_dir / "catalog" / "warehouse.duckdb")["action_outcomes"] == 1

    # Restore from mirror => exact table parity + ALWAYS disarmed!
    restored_dir = tmp_path / "restored_wh"
    res = restore_from_mirror(
        cfg.mirror_dir,
        restored_dir,
        repo_root=cfg.repo_root,
        source_data_dir=cfg.source_data_dir,
        snapshot_id=m3.snapshot_id,
    )
    assert res.verify_ok is True
    restored_counts = _table_counts(restored_dir / "catalog" / "warehouse.duckdb")
    mirror_counts = _table_counts(cfg.mirror_dir / "catalog" / "warehouse.duckdb")
    assert restored_counts["archive_generations"] == 1
    assert mirror_counts["archive_generations"] == 2
    for tbl in (
        "calendar_events",
        "contract_rollover_ledger",
        "policy_definitions",
        "causal_signal_features",
        "action_outcomes",
        "evaluation_campaigns",
    ):
        assert restored_counts[tbl] == mirror_counts[tbl], tbl
    # Direct 1-to-1 parity check against recover_warehouse() on the restored warehouse itself
    restored_cfg = load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=cfg.repo_root,
        source_data_dir=cfg.source_data_dir,
        warehouse_dir=restored_dir,
        mirror_dir=cfg.mirror_dir,
    )
    recover_warehouse(restored_cfg)
    assert _table_counts(restored_dir / "catalog" / "warehouse.duckdb") == restored_counts
    r_state = json.loads((restored_dir / "ops" / "shadow_capture_state.json").read_text(encoding="utf-8"))
    assert r_state["lifecycle_mode"] == "RESTORED_DISARMED"
    assert r_state["post_restore_dispatch_armed"] is False
    assert r_state["rearm_reconciliation_receipt"] is None

    # Undeclared file injection inside snapshot dir MUST be rejected
    rogue_file = cfg.mirror_dir / "snapshots" / m3.snapshot_id / "features" / "undeclared.json"
    rogue_file.write_text('{"rows": []}', encoding="utf-8")
    with pytest.raises(BackupError, match="Undeclared file"):
        restore_from_mirror(
            cfg.mirror_dir,
            tmp_path / "restored_bad_undeclared",
            repo_root=cfg.repo_root,
            source_data_dir=cfg.source_data_dir,
            snapshot_id=m3.snapshot_id,
        )
    rogue_file.unlink()

    # GDrive export + independent confirm_remote_gdrive => full 8-domain parity + disarmed!
    exp = export_to_gdrive(cfg, generation_id=pub3.generation_id)
    dl_dir = tmp_path / "dl"
    dl_dir.mkdir()
    dl_bundle = dl_dir / "remote.tar"
    dl_bundle.write_bytes(exp.bundle_path.read_bytes())
    with tarfile.open(dl_bundle, "r") as tf:
        names = tf.getnames()
        assert "calendar/calendar_events.json" in names
        assert "features/features_mes_001.json" in names
        assert "research_snapshot_manifest.json" in names
        assert not any(".duckdb" in n.lower() for n in names)

    remote_restore = tmp_path / "remote_restored"
    conf = confirm_remote_gdrive(
        cfg,
        generation_id=pub3.generation_id,
        remote_object_id="obj_r1b",
        remote_version_id="ver_r1b",
        verified_remote_sha256=exp.bundle_sha256,
        downloaded_bundle_path=dl_bundle,
        clean_restore_dir=remote_restore,
    )
    assert conf.state == "REMOTE_CONFIRMED"
    assert _table_counts(remote_restore / "catalog" / "warehouse.duckdb")["calendar_events"] == 1
    assert _table_counts(remote_restore / "catalog" / "warehouse.duckdb")["causal_signal_features"] == 1
    remote_state = json.loads((remote_restore / "ops" / "shadow_capture_state.json").read_text(encoding="utf-8"))
    assert remote_state["lifecycle_mode"] == "RESTORED_DISARMED"
    assert remote_state["post_restore_dispatch_armed"] is False


# ---------------------------------------------------------------------------
# Test 2: Same-Cut Interleaving & 3 Zero-Claim Baseline Cases
# ---------------------------------------------------------------------------


def test_same_cut_interleaving_and_three_zero_claim_cases(tmp_path: Path) -> None:
    """Contract: Lock order WarehouseWriterLock -> dispatch_fence.lock prevents interleaving claims;
    valid baselines (None,0,GENESIS) and (inst_1,1,init_sha) pass while wrong-instance baselines fail closed.
    Defect caught: Ledger/baseline cut skew or accepting unverified instance IDs as journal genesis.
    """
    cfg = _make_cfg(tmp_path, with_gdrive=False)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    pub = publish_generation(cfg, datasets=_sample_inputs(t0, 30), capture_horizon_utc=t0 + 1800, run_id="r1")

    # Case A: Pre-activation zero-claim baseline -> (None, 0, "GENESIS")
    m_pre = mirror_warehouse_to_local(cfg, generation_id=pub.generation_id, retain_generations=2)
    pre_manifest = json.loads(
        (cfg.mirror_dir / "snapshots" / m_pre.snapshot_id / "research_snapshot_manifest.json").read_text(encoding="utf-8")
    )
    assert (
        pre_manifest["baseline_dispatch_instance_id"],
        pre_manifest["baseline_global_claim_seq"],
        pre_manifest["baseline_entry_sha256"],
    ) == (None, 0, "GENESIS")

    # Gate 3 First Activation -> durable INSTANCE_INIT at seq=1
    fence_init = initialize_first_activation_dispatch(cfg, warehouse_id="wh_primary", activated_at_utc=1798761600)
    inst_1 = fence_init["active_dispatch_instance_id"]
    init_sha = fence_init["terminal_entry_sha256"]
    assert fence_init["terminal_global_claim_seq"] == 1

    # Post-activation zero-claim snapshot records (inst_1, 1, init_sha)
    m_post0 = mirror_warehouse_to_local(cfg, generation_id=pub.generation_id, retain_generations=2)
    post0_manifest = json.loads(
        (cfg.mirror_dir / "snapshots" / m_post0.snapshot_id / "research_snapshot_manifest.json").read_text(encoding="utf-8")
    )
    assert (
        post0_manifest["baseline_dispatch_instance_id"],
        post0_manifest["baseline_global_claim_seq"],
        post0_manifest["baseline_entry_sha256"],
    ) == (inst_1, 1, init_sha)

    # Verify lock ordering blocks an interleaving claim while snapshot holds dispatch_fence.lock
    cut_started = threading.Event()
    claim_attempted = threading.Event()
    claim_finished = threading.Event()
    orig_sample = ma.sample_baseline_tuple

    def delayed_sample(c: ArchiveConfig):
        cut_started.set()
        claim_attempted.wait(timeout=1.0)
        time.sleep(0.08)
        return orig_sample(c)

    # Monkeypatch backup's imported sample_baseline_tuple
    from research.archive import backup as backup_mod

    backup_mod.sample_baseline_tuple = delayed_sample
    try:
        def _interleave() -> None:
            cut_started.wait(timeout=2.0)
            claim_attempted.set()
            with WarehouseWriterLock(dispatch_fence_lock_path(cfg), timeout_sec=2.0):
                claim_finished.set()

        t = threading.Thread(target=_interleave)
        t.start()
        mirror_warehouse_to_local(cfg, generation_id=pub.generation_id, retain_generations=2)
        t.join(timeout=2.0)
        assert claim_finished.is_set()
    finally:
        backup_mod.sample_baseline_tuple = orig_sample

    # Now re-arm against (None, 0, "GENESIS") after quiesce -> VALID
    quiesce_dispatch_for_rollback(cfg)
    _atomic_write_json(
        shadow_state_path(cfg),
        {"campaigns": {}, "post_restore_dispatch_armed": False, "lifecycle_mode": "RESTORED_DISARMED"},
    )
    r_pre = rearm_post_restore_dispatch(
        cfg,
        restored_snapshot_id="snap_pre",
        restored_warehouse_id="wh_restored",
        baseline_tuple=(None, 0, "GENESIS"),
    )
    assert r_pre["baseline_global_claim_seq"] == 0

    # Re-arm against (inst_1, 1, init_sha) AFTER a subsequent INSTANCE_HANDOFF (seq=2) -> VALID
    quiesce_dispatch_for_rollback(cfg)
    _atomic_write_json(
        shadow_state_path(cfg),
        {"campaigns": {}, "post_restore_dispatch_armed": False, "lifecycle_mode": "RESTORED_DISARMED"},
    )
    r_post0 = rearm_post_restore_dispatch(
        cfg,
        restored_snapshot_id="snap_post0",
        restored_warehouse_id="wh_restored",
        baseline_tuple=(inst_1, 1, init_sha),
    )
    assert r_post0["baseline_global_claim_seq"] == 1
    assert r_post0["baseline_dispatch_instance_id"] == inst_1

    # Case C: Wrong-instance baselines -> REJECTED fail-closed disarmed!
    quiesce_dispatch_for_rollback(cfg)
    _atomic_write_json(
        shadow_state_path(cfg),
        {"campaigns": {}, "post_restore_dispatch_armed": False, "lifecycle_mode": "RESTORED_DISARMED"},
    )
    with pytest.raises(RearmError, match="baseline tuple failed"):
        rearm_post_restore_dispatch(
            cfg,
            restored_snapshot_id="snap_bad1",
            restored_warehouse_id="wh_restored",
            baseline_tuple=("wrong_inst", 0, "GENESIS"),
        )
    with pytest.raises(RearmError, match="baseline tuple failed"):
        rearm_post_restore_dispatch(
            cfg,
            restored_snapshot_id="snap_bad2",
            restored_warehouse_id="wh_restored",
            baseline_tuple=("wrong_inst", 1, "bad_sha"),
        )
    assert json.loads(shadow_state_path(cfg).read_text(encoding="utf-8"))["post_restore_dispatch_armed"] is False


# ---------------------------------------------------------------------------
# Test 3: Interrupted INSTANCE_INIT, CLAIM, INSTANCE_HANDOFF & Local Arming
# ---------------------------------------------------------------------------


def test_interrupted_init_claim_handoff_and_local_arming_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Restart tail reconciliation recovers durable INSTANCE_INIT (even with fence file absent),
    CLAIM, and INSTANCE_HANDOFF without reusing global_claim_seq; local arming resumes idempotently.
    Defect caught: Reusing sequence 1, duplicate INSTANCE_HANDOFF, or re-sending ambiguous pending claim.
    """
    cfg = _make_cfg(tmp_path)
    orig_write = ma._atomic_write_json

    # 1. Crash after durable INSTANCE_INIT append BEFORE dispatch_fence_state.json exists
    def fail_fence_write(path: Path, payload: Any) -> None:
        if path == dispatch_fence_state_path(cfg):
            raise OSError("simulated crash before fence publish")
        orig_write(path, payload)

    monkeypatch.setattr(ma, "_atomic_write_json", fail_fence_write)
    with pytest.raises(OSError, match="simulated crash"):
        initialize_first_activation_dispatch(cfg, warehouse_id="wh_1", activated_at_utc=1798761600)
    assert claims_journal_path(cfg).is_file()
    assert not dispatch_fence_state_path(cfg).exists()

    monkeypatch.setattr(ma, "_atomic_write_json", orig_write)
    rec1 = reconcile_fence_with_journal(cfg)
    assert rec1["terminal_global_claim_seq"] == 1
    assert rec1["fence_epoch"] == 1
    assert rec1["quiesced"] is False
    inst_1 = rec1["active_dispatch_instance_id"]
    init_sha = rec1["terminal_entry_sha256"]

    # 2. Trailing durable CLAIM at seq=2 without fence update -> reconciles & marks local ledger claimed!
    ma._append_journal_entry(
        claims_journal_path(cfg),
        {
            "record_type": "CLAIM",
            "global_claim_seq": 2,
            "prev_entry_sha256": init_sha,
            "dispatch_instance_id": inst_1,
            "campaign_id": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            "milestone_id": "S01_READY",
            "claimed_at_utc": 1805000000,
        },
    )
    rec2 = reconcile_fence_with_journal(cfg)
    assert rec2["terminal_global_claim_seq"] == 2
    local_ledger = json.loads((cfg.ops_dir / "milestone_alerts_sent.json").read_text(encoding="utf-8"))
    assert local_ledger["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["S01_READY"]["claimed_for_dispatch"] is True

    # 3. Crash after INSTANCE_HANDOFF append before fence publish, then resume local arming idempotently!
    quiesce_dispatch_for_rollback(cfg)
    _atomic_write_json(
        shadow_state_path(cfg),
        {"campaigns": {}, "post_restore_dispatch_armed": False, "lifecycle_mode": "RESTORED_DISARMED"},
    )
    monkeypatch.setattr(ma, "_atomic_write_json", fail_fence_write)
    with pytest.raises(OSError, match="simulated crash"):
        rearm_post_restore_dispatch(
            cfg,
            restored_snapshot_id="snap_r1",
            restored_warehouse_id="wh_2",
            baseline_tuple=(inst_1, 1, init_sha),
        )
    monkeypatch.setattr(ma, "_atomic_write_json", orig_write)

    # Reconcile publishes handoff at seq=3 without duplicating it
    rec3 = reconcile_fence_with_journal(cfg)
    assert rec3["terminal_global_claim_seq"] == 3
    assert rec3["quiesced"] is False
    assert rec3["active_warehouse_id"] == "wh_2"
    journal_lines_before = claims_journal_path(cfg).read_text(encoding="utf-8").splitlines()
    assert len(journal_lines_before) == 3

    # Retry rearm_post_restore_dispatch => resumes local arming idempotently, 0 duplicate handoff!
    resumed = rearm_post_restore_dispatch(
        cfg,
        restored_snapshot_id="snap_r1",
        restored_warehouse_id="wh_2",
        baseline_tuple=(inst_1, 1, init_sha),
    )
    assert resumed["resumed_local_arming"] is True
    assert json.loads(shadow_state_path(cfg).read_text(encoding="utf-8"))["post_restore_dispatch_armed"] is True
    journal_lines_after = claims_journal_path(cfg).read_text(encoding="utf-8").splitlines()
    assert len(journal_lines_after) == 3
    assert rearm_receipt_path(cfg).is_file()


# ---------------------------------------------------------------------------
# Test 4: Fenced Quiesce Blocks Queued & In-Flight Workers
# ---------------------------------------------------------------------------


def test_fenced_quiesce_blocks_queued_and_inflight_workers(tmp_path: Path) -> None:
    """Contract: Queued stale worker aborts STALE_FENCE_ABORT (0 claims, 0 sends); quiesce waits for in-flight
    worker holding dispatch_fence.lock through BOTH senders before persisting cutoff.
    Defect caught: Old worker writing claims or invoking a 2nd channel after quiesce cutoff.
    """
    cfg = _make_cfg(tmp_path)
    _seed_v3_campaigns_for_alerts(cfg, fut_outcomes=30, fx_outcomes=0, armed=True, gen_id="gen_1", commit_id="c1")
    fence = initialize_first_activation_dispatch(cfg, warehouse_id="wh_1", activated_at_utc=1798761600)

    # Part A: In-flight worker paused between Telegram and Toast; quiesce MUST wait until Toast finishes!
    events: list[str] = []
    in_tg = threading.Event()
    allow_toast = threading.Event()

    def slow_tg(*_a: Any) -> ChannelDispatchOutcome:
        events.append("tg_start")
        in_tg.set()
        allow_toast.wait(timeout=2.0)
        return ChannelDispatchOutcome("telegram", "SENT", "ok")

    def slow_toast(*_a: Any) -> ChannelDispatchOutcome:
        events.append("toast_start")
        return ChannelDispatchOutcome("windows_toast", "SENT", "ok")

    worker_res: list[ma.MilestoneAlertRunResult] = []

    def _run_inflight() -> None:
        r = evaluate_and_dispatch_milestone_alerts(
            cfg,
            env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
            telegram_sender=slow_tg,
            toast_sender=slow_toast,
            enable_shadow_capture=True,
            current_shadow_status="COMPLETED",
            current_campaign_results={
                CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: {"verified": True, "commit_id": "c1"},
                CAMPAIGN_ID_BT7H_V3_FX_2027Q1: {"verified": True, "commit_id": "c1"},
            },
            active_generation_id="gen_1",
            stage_budget_sec=2.0,
            lock_timeout_sec=2.0,
        )
        worker_res.append(r)

    t_w = threading.Thread(target=_run_inflight)
    t_w.start()
    assert in_tg.wait(timeout=2.0)

    def _quiesce_after_wait() -> None:
        q = quiesce_dispatch_for_rollback(cfg, lock_timeout_sec=3.0)
        assert q["quiesced"] is True
        events.append("quiesce_done")

    t_q = threading.Thread(target=_quiesce_after_wait)
    t_q.start()
    time.sleep(0.1)
    # Quiesce MUST still be blocked waiting on dispatch_fence.lock
    assert "quiesce_done" not in events
    allow_toast.set()
    t_w.join(timeout=3.0)
    t_q.join(timeout=3.0)
    assert events == ["tg_start", "toast_start", "quiesce_done"]
    assert worker_res[0].status == "ALERTED"

    # Part B: Queued stale worker using pre-quiesce epoch MUST abort STALE_FENCE_ABORT (0 claims, 0 sends)
    stale_sends: list[str] = []
    seq_before = json.loads(dispatch_fence_state_path(cfg).read_text(encoding="utf-8"))["terminal_global_claim_seq"]
    stale_res = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=lambda *_a: stale_sends.append("tg") or ChannelDispatchOutcome("telegram", "SENT"),
        toast_sender=lambda *_a: stale_sends.append("toast") or ChannelDispatchOutcome("windows_toast", "SENT"),
        enable_shadow_capture=True,
        current_shadow_status="COMPLETED",
        current_campaign_results={
            CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: {"verified": True, "commit_id": "c1"},
        },
        active_generation_id="gen_1",
        expected_dispatch_instance_id=fence["active_dispatch_instance_id"],
        expected_fence_epoch=fence["fence_epoch"],
        expected_warehouse_id="wh_1",
    )
    assert stale_res.status == "STALE_FENCE_ABORT"
    assert stale_sends == []
    seq_after = json.loads(dispatch_fence_state_path(cfg).read_text(encoding="utf-8"))["terminal_global_claim_seq"]
    assert seq_after == seq_before


# ---------------------------------------------------------------------------
# Test 5: Fail-Closed Re-Arm Rejections & Complete Owner Override
# ---------------------------------------------------------------------------


def test_fail_closed_rearm_rejections_and_complete_override(tmp_path: Path) -> None:
    """Contract: Tip-matched alternate ledger missing prior claim is ignored (journal wins);
    truncated tail, sequence gap, unlinked instance jump, and incomplete Owner override all fail closed disarmed.
    Defect caught: Trusting local ledger over external journal or allowing partial milestone overrides.
    """
    cfg = _make_cfg(tmp_path)
    fence = initialize_first_activation_dispatch(cfg, warehouse_id="wh_1", activated_at_utc=1798761600)
    inst_1 = fence["active_dispatch_instance_id"]
    init_sha = fence["terminal_entry_sha256"]

    # Append durable CLAIM at seq=2 for S01_READY
    claim2 = ma._append_journal_entry(
        claims_journal_path(cfg),
        {
            "record_type": "CLAIM",
            "global_claim_seq": 2,
            "prev_entry_sha256": init_sha,
            "dispatch_instance_id": inst_1,
            "campaign_id": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            "milestone_id": "S01_READY",
            "claimed_at_utc": 1805000000,
        },
    )
    reconcile_fence_with_journal(cfg)
    quiesce_dispatch_for_rollback(cfg)

    # Plant a tip-matched alternate local ledger that omits S01_READY
    _atomic_write_json(
        cfg.ops_dir / "milestone_alerts_sent.json",
        {"schema_version": "bt7h.ops.milestone_alerts_sent.v1", "campaigns": {}},
    )
    _atomic_write_json(
        shadow_state_path(cfg),
        {"campaigns": {}, "post_restore_dispatch_armed": False, "lifecycle_mode": "RESTORED_DISARMED"},
    )

    # Incomplete Owner --suppress-milestones MUST be rejected!
    with pytest.raises(RearmError, match="Incomplete Owner"):
        rearm_post_restore_dispatch(
            cfg,
            restored_snapshot_id="snap_1",
            restored_warehouse_id="wh_r",
            baseline_tuple=(inst_1, 1, init_sha),
            suppress_milestones=["S01_READY"],
        )
    assert json.loads(shadow_state_path(cfg).read_text(encoding="utf-8"))["post_restore_dispatch_armed"] is False

    # Valid re-arm unions journal CLAIM S01_READY even though alternate local ledger omitted it!
    receipt = rearm_post_restore_dispatch(
        cfg,
        restored_snapshot_id="snap_1",
        restored_warehouse_id="wh_r",
        baseline_tuple=(inst_1, 1, init_sha),
        suppress_milestones=["S01_READY", "WP5B_READY", "WP5C_READY"],
    )
    merged = json.loads((cfg.ops_dir / "milestone_alerts_sent.json").read_text(encoding="utf-8"))
    assert merged["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["S01_READY"]["claimed_for_dispatch"] is True
    assert merged["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["S01_READY"]["reconciled_from_journal"] is True
    assert receipt["new_dispatch_instance_id"] != inst_1

    # Corrupt/truncated journal tail line => FenceReconciliationError
    cfg_trunc = _make_cfg(tmp_path / "trunc")
    initialize_first_activation_dispatch(cfg_trunc, warehouse_id="wh_t", activated_at_utc=1798761600)
    with claims_journal_path(cfg_trunc).open("a", encoding="utf-8") as fh:
        fh.write('{"record_type":"CLAIM"')  # truncated line without newline
    with pytest.raises(FenceReconciliationError, match="truncated"):
        reconcile_fence_with_journal(cfg_trunc)

    # Sequence gap (> +1) => FenceReconciliationError
    cfg_gap = _make_cfg(tmp_path / "gap")
    fg = initialize_first_activation_dispatch(cfg_gap, warehouse_id="wh_g", activated_at_utc=1798761600)
    ma._append_journal_entry(
        claims_journal_path(cfg_gap),
        {
            "record_type": "CLAIM",
            "global_claim_seq": 4,  # gap from 1 -> 4
            "prev_entry_sha256": fg["terminal_entry_sha256"],
            "dispatch_instance_id": fg["active_dispatch_instance_id"],
            "campaign_id": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            "milestone_id": "S01_READY",
            "claimed_at_utc": 1805000000,
        },
    )
    with pytest.raises(FenceReconciliationError, match="sequence gap"):
        reconcile_fence_with_journal(cfg_gap)

    # Unlinked instance jump without INSTANCE_HANDOFF => FenceReconciliationError
    cfg_jump = _make_cfg(tmp_path / "jump")
    fj = initialize_first_activation_dispatch(cfg_jump, warehouse_id="wh_j", activated_at_utc=1798761600)
    ma._append_journal_entry(
        claims_journal_path(cfg_jump),
        {
            "record_type": "CLAIM",
            "global_claim_seq": 2,
            "prev_entry_sha256": fj["terminal_entry_sha256"],
            "dispatch_instance_id": "unlinked_rogue_inst",
            "campaign_id": CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            "milestone_id": "S01_READY",
            "claimed_at_utc": 1805000000,
        },
    )
    with pytest.raises(FenceReconciliationError, match="dispatch_instance_id"):
        reconcile_fence_with_journal(cfg_jump)
    assert claim2["global_claim_seq"] == 2


# ---------------------------------------------------------------------------
# Test 6: Pre-Send Durability Fault Injection Suppresses BOTH Senders
# ---------------------------------------------------------------------------


def test_pre_send_durability_fault_injection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Any fault in local ledger write, external journal append, or fence state update aborts with
    CLAIM_DURABILITY_ERROR and invokes ZERO senders.
    Defect caught: Calling Telegram or Toast when pre-send claim durability is uncertain.
    """
    for fault_target in ("local_ledger", "journal_append", "fence_state"):
        cfg = _make_cfg(tmp_path / fault_target)
        _seed_v3_campaigns_for_alerts(cfg, fut_outcomes=30, fx_outcomes=0, armed=True, gen_id="gen_f", commit_id="cf")
        initialize_first_activation_dispatch(cfg, warehouse_id="wh_f", activated_at_utc=1798761600)

        orig_write = ma._atomic_write_json
        orig_append = ma._append_journal_entry

        def _faulty_write(path: Path, payload: Any, _target=fault_target, _orig=orig_write, _cfg=cfg) -> None:
            if _target == "local_ledger" and path == _cfg.ops_dir / "milestone_alerts_sent.json":
                raise OSError("local ledger fault")
            if _target == "fence_state" and path == dispatch_fence_state_path(_cfg):
                raise OSError("fence state fault")
            _orig(path, payload)

        def _faulty_append(path: Path, body: Any, _target=fault_target, _orig=orig_append) -> dict[str, Any]:
            if _target == "journal_append":
                raise OSError("journal append fault")
            return _orig(path, body)

        monkeypatch.setattr(ma, "_atomic_write_json", _faulty_write)
        monkeypatch.setattr(ma, "_append_journal_entry", _faulty_append)

        sent: list[str] = []
        res = evaluate_and_dispatch_milestone_alerts(
            cfg,
            env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
            telegram_sender=lambda *_a, _s=sent: _s.append("tg") or ChannelDispatchOutcome("telegram", "SENT"),
            toast_sender=lambda *_a, _s=sent: _s.append("toast") or ChannelDispatchOutcome("windows_toast", "SENT"),
            enable_shadow_capture=True,
            current_shadow_status="COMPLETED",
            current_campaign_results={
                CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: {"verified": True, "commit_id": "cf"},
            },
            active_generation_id="gen_f",
        )
        assert res.status == "CLAIM_DURABILITY_ERROR", fault_target
        assert sent == [], fault_target
        monkeypatch.undo()


# ---------------------------------------------------------------------------
# Test 7: daily_sync Stage/Exit Matrix & Preflight-Only RAM_LOW Retry
# ---------------------------------------------------------------------------


def test_daily_sync_stage_exit_matrix_and_ram_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Enforces exact DR-007b preflight-only 1x RAM_LOW retry and DR-008 Stage/Exit Matrix
    across healthy, disabled, post-start guard stop, ordinary shadow failure, and partial scope.
    Defect caught: Retrying DISK_LOW/RSS_LIMIT/post-start guards, running heavy backup under guard stop,
    or reusing prior verified state when enable_shadow_capture=False.
    """
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())

    # 1. Preflight RAM_LOW retries once and succeeds!
    cfg1 = _make_cfg(tmp_path / "ram_retry", with_gdrive=True)
    h1 = _create_source_fixture(cfg1.source_data_dir, t0)
    assert cli_main(["--warehouse-dir", str(cfg1.warehouse_dir), "--source-data-dir", str(cfg1.source_data_dir), "init"]) == 0
    _seed_v3_campaigns_for_alerts(cfg1, fut_outcomes=30, fx_outcomes=0, armed=True, gen_id="g1", commit_id="c1")
    initialize_first_activation_dispatch(cfg1, warehouse_id="wh1", activated_at_utc=1798761600)

    calls = {"n": 0}
    orig_guard = ds_mod.check_resource_guards

    def ram_flaky_guard(*args: Any, **kwargs: Any):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ResourceGuardError("transient ram low", reason="RAM_LOW")
        return orig_guard(*args, **kwargs)

    monkeypatch.setattr(ds_mod, "check_resource_guards", ram_flaky_guard)
    r_retry = ds_mod.run_daily_sync(
        cfg1,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=h1,
        enable_shadow_capture=False,
        max_resource_guard_retries=1,
        resource_guard_retry_delay_sec=0.0,
        live_app_detected_override=False,
    )
    assert r_retry.status == "COMPLETED"
    assert r_retry.local_sync.metadata["attempts"] == 2
    assert r_retry.local_sync.metadata["guard_reason"] == "RAM_LOW"
    assert r_retry.shadow_capture is not None
    assert r_retry.shadow_capture.status == "SKIPPED_DISABLED"
    assert r_retry.milestone_alerts.status == "SKIPPED_DISABLED"
    monkeypatch.undo()

    # 2. Preflight DISK_LOW / RSS_LIMIT stops immediately with ZERO retries
    for reason in ("DISK_LOW", "RSS_LIMIT"):
        cfg_g = _make_cfg(tmp_path / f"no_retry_{reason.lower()}", with_gdrive=False)
        h_g = _create_source_fixture(cfg_g.source_data_dir, t0)
        assert cli_main(["--warehouse-dir", str(cfg_g.warehouse_dir), "--source-data-dir", str(cfg_g.source_data_dir), "init"]) == 0
        attempts = {"n": 0}

        def fail_guard(*_a: Any, _r=reason, _att=attempts, **_k: Any):
            _att["n"] += 1
            raise ResourceGuardError(f"fail {_r}", reason=_r)

        monkeypatch.setattr(ds_mod, "check_resource_guards", fail_guard)
        rec = ds_mod.run_daily_sync(
            cfg_g,
            contracts=("CON.F.US.MES.Z26",),
            timeframes=("1m",),
            capture_horizon_utc=h_g,
            max_resource_guard_retries=1,
            resource_guard_retry_delay_sec=0.0,
            live_app_detected_override=False,
        )
        assert rec.status == "STOPPED_RESOURCE_GUARD"
        assert attempts["n"] == 1
        assert rec.local_sync.metadata["attempts"] == 1
        assert rec.local_sync.metadata["guard_reason"] == reason
        monkeypatch.undo()

    # 3. Post-start ResourceGuardError inside shadow_capture -> local_sync COMMITTED, mirror/gdrive/alerts SKIPPED!
    cfg_ps = _make_cfg(tmp_path / "post_start_guard", with_gdrive=True)
    h_ps = _create_source_fixture(cfg_ps.source_data_dir, t0)
    assert cli_main(["--warehouse-dir", str(cfg_ps.warehouse_dir), "--source-data-dir", str(cfg_ps.source_data_dir), "init"]) == 0

    def raise_post_guard(*_a: Any, **_k: Any):
        raise ResourceGuardError("ram dropped mid-shadow", reason="RAM_LOW")

    r_ps = ds_mod.run_daily_sync(
        cfg_ps,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=h_ps,
        enable_shadow_capture=True,
        shadow_capture_fn=raise_post_guard,
        live_app_detected_override=False,
    )
    assert r_ps.status == "STOPPED_RESOURCE_GUARD"
    assert r_ps.local_sync.status == "COMMITTED"
    assert r_ps.shadow_capture is not None and r_ps.shadow_capture.status == "STOPPED_RESOURCE_GUARD"
    assert r_ps.mirror.status == "SKIPPED"
    assert r_ps.gdrive_export.status == "SKIPPED"
    assert r_ps.milestone_alerts.status == "SKIPPED"

    # 4. Ordinary non-resource shadow failure -> archive-only backup proceeds, alerts suppressed, PARTIAL_SHADOW_FAILED!
    cfg_ord = _make_cfg(tmp_path / "ord_shadow_fail", with_gdrive=True)
    h_ord = _create_source_fixture(cfg_ord.source_data_dir, t0)
    assert cli_main(["--warehouse-dir", str(cfg_ord.warehouse_dir), "--source-data-dir", str(cfg_ord.source_data_dir), "init"]) == 0

    def raise_ord(*_a: Any, **_k: Any):
        raise RuntimeError("boom shadow")

    r_ord = ds_mod.run_daily_sync(
        cfg_ord,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=h_ord,
        enable_shadow_capture=True,
        shadow_capture_fn=raise_ord,
        live_app_detected_override=False,
    )
    assert r_ord.status == "PARTIAL_SHADOW_FAILED"
    assert r_ord.local_sync.status == "COMMITTED"
    assert r_ord.mirror.status == "MIRRORED"
    assert r_ord.gdrive_export.status == "LOCAL_EXPORT_READY"
    assert r_ord.milestone_alerts.status == "SKIPPED"

    # 5. Partial scope capture (FUT verified, FX degraded) -> PARTIAL_SHADOW_DEGRADED, FUT alerted, FX suppressed!
    cfg_part = _make_cfg(tmp_path / "partial_scope", with_gdrive=False)
    t_2027 = int(datetime(2027, 4, 15, 18, 0, tzinfo=NY_TZ).timestamp())
    h_part = _create_source_fixture(cfg_part.source_data_dir, t_2027)
    assert cli_main(["--warehouse-dir", str(cfg_part.warehouse_dir), "--source-data-dir", str(cfg_part.source_data_dir), "init"]) == 0
    _seed_v3_campaigns_for_alerts(cfg_part, fut_outcomes=30, fx_outcomes=30, armed=True, gen_id="gp", commit_id="cp")
    initialize_first_activation_dispatch(cfg_part, warehouse_id="whp", activated_at_utc=1798761600)

    def partial_shadow_fn(c: ArchiveConfig, **_k: Any) -> ShadowCaptureReport:
        gen_id = json.loads(c.current_pointer_path.read_text(encoding="utf-8"))["generation_id"]
        st = json.loads(shadow_state_path(c).read_text(encoding="utf-8"))
        st["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["acknowledged_generation_id"] = gen_id
        st["campaigns"][CAMPAIGN_ID_BT7H_V3_FX_2027Q1]["acknowledged_generation_id"] = gen_id
        _atomic_write_json(shadow_state_path(c), st)
        return _make_shadow_report(gen_id, commit_id="cp", fut_verified=True, fx_verified=False, status="PARTIAL_DEGRADED")

    sent_msgs: list[str] = []
    r_part = ds_mod.run_daily_sync(
        cfg_part,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=h_part,
        enable_shadow_capture=True,
        shadow_capture_fn=partial_shadow_fn,
        live_app_detected_override=False,
        milestone_telegram_sender=lambda _t, _c, txt, _u: sent_msgs.append(txt) or ChannelDispatchOutcome("telegram", "SENT"),
        milestone_toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT"),
    )
    assert r_part.status == "PARTIAL_SHADOW_DEGRADED"
    assert r_part.milestone_alerts.status == "ALERTED"
    assert len(sent_msgs) == 1
    assert CAMPAIGN_ID_BT7H_V3_FUT_2027Q1 in sent_msgs[0]
    assert CAMPAIGN_ID_BT7H_V3_FX_2027Q1 not in sent_msgs[0]
    assert r_part.milestone_alerts.metadata["per_campaign_results"][CAMPAIGN_ID_BT7H_V3_FX_2027Q1]["status"] == "SUPPRESSED_CAMPAIGN_UNVERIFIED"


def test_first_activation_arms_fresh_state_and_dispatches_once(tmp_path: Path) -> None:
    """Contract: initialize_first_activation_dispatch() atomically sets lifecycle_mode='FRESH_ACTIVE',
    post_restore_dispatch_armed=True, and rearm_receipt_sha256=None in ops/shadow_capture_state.json
    so a fresh Gate 3 warehouse dispatches a ready v3 milestone once without manual JSON editing.
    Defect caught: R1B-P1-001 (fresh warehouse left disarmed after first activation).
    """
    cfg = _make_cfg(tmp_path)
    _seed_v3_campaigns_for_alerts(
        cfg,
        fut_outcomes=30,
        fx_outcomes=0,
        armed=False,
        gen_id="gen_fresh",
        commit_id="c_fresh",
        receipt_sha="stale_old_sha",
    )
    # Remove any prior manual arming flags; verify initialize_first_activation_dispatch sets them
    state_before = json.loads(shadow_state_path(cfg).read_text(encoding="utf-8"))
    state_before.pop("lifecycle_mode", None)
    state_before.pop("post_restore_dispatch_armed", None)
    state_before.pop("rearm_receipt_sha256", None)
    _atomic_write_json(shadow_state_path(cfg), state_before)

    initialize_first_activation_dispatch(cfg, warehouse_id="wh_fresh", activated_at_utc=1798761600)
    state_after = json.loads(shadow_state_path(cfg).read_text(encoding="utf-8"))
    assert state_after["lifecycle_mode"] == "FRESH_ACTIVE"
    assert state_after["post_restore_dispatch_armed"] is True
    assert state_after["rearm_receipt_sha256"] is None
    assert state_after["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["acknowledged_commit_id"] == "c_fresh"

    sent: list[str] = []
    r1 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=lambda _t, _c, txt, _u: sent.append(txt) or ChannelDispatchOutcome("telegram", "SENT"),
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT"),
        enable_shadow_capture=True,
        current_shadow_status="COMPLETED",
        current_campaign_results={
            CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: {"verified": True, "commit_id": "c_fresh"},
        },
        active_generation_id="gen_fresh",
    )
    assert r1.status == "ALERTED"
    assert r1.triggered_milestones == ("S01_READY",)
    assert len(sent) == 1


def test_quiesce_at_seq_zero_rearm_writes_instance_init_at_seq_one(tmp_path: Path) -> None:
    """Contract: Quiescing a pre-activation fence (term_seq==0) and re-arming with baseline (None, 0, 'GENESIS')
    appends record_type='INSTANCE_INIT' at seq=1 and passes subsequent reconcile_fence_with_journal().
    Defect caught: R1B-P1-002 (writing INSTANCE_HANDOFF at seq=1 caused permanent journal validation failure).
    """
    cfg = _make_cfg(tmp_path)
    q = quiesce_dispatch_for_rollback(cfg)
    assert q["quiesced"] is True
    assert q["terminal_global_claim_seq"] == 0

    receipt = rearm_post_restore_dispatch(
        cfg,
        restored_snapshot_id="snap_zero",
        restored_warehouse_id="wh_zero_restored",
        baseline_tuple=(None, 0, "GENESIS"),
    )
    assert receipt["baseline_global_claim_seq"] == 0
    assert receipt["terminal_global_claim_seq"] == 0

    journal_lines = [
        json.loads(line)
        for line in claims_journal_path(cfg).read_text(encoding="utf-8").splitlines()
    ]
    assert len(journal_lines) == 1
    assert journal_lines[0]["global_claim_seq"] == 1
    assert journal_lines[0]["record_type"] == "INSTANCE_INIT"
    assert journal_lines[0]["prev_entry_sha256"] == "GENESIS"
    assert journal_lines[0]["rearm_receipt_sha256"] == receipt["rearm_receipt_sha256"]

    reconciled = reconcile_fence_with_journal(cfg)
    assert reconciled["terminal_global_claim_seq"] == 1
    assert reconciled["quiesced"] is False
    assert reconciled["active_dispatch_instance_id"] == receipt["new_dispatch_instance_id"]
    assert reconciled["active_warehouse_id"] == "wh_zero_restored"
    assert reconciled["active_rearm_receipt_sha256"] == receipt["rearm_receipt_sha256"]

    # Also verify SEC-OPS-PATH-001 traversal rejection on ops_files keys
    bad_snap = tmp_path / "bad_ops_snap"
    bad_snap.mkdir()
    body = {
        "schema_version": "bt7h.archive.research_snapshot_manifest.v1",
        "generation_id": "g1",
        "generation_manifest_sha256": "0" * 64,
        "baseline_dispatch_instance_id": None,
        "baseline_global_claim_seq": 0,
        "baseline_entry_sha256": "GENESIS",
        "domains": {
            d: {"presence": "ABSENT", "file_count": 0, "record_count": 0, "files": []}
            for d in ("generations", "finalizations", "calendar", "rollovers", "policies", "features", "sim", "eval")
        },
        "ops_files": {
            "../escape.json": {"presence": "POPULATED", "sha256": "0" * 64, "size_bytes": 1},
        },
    }
    import hashlib

    sha = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    (bad_snap / "research_snapshot_manifest.json").write_text(
        json.dumps({**body, "snapshot_manifest_sha256": sha, "snapshot_id": f"g1__{sha[:12]}"}),
        encoding="utf-8",
    )
    with pytest.raises(BackupError, match="Unsafe relative path"):
        verify_snapshot_directory(bad_snap)
