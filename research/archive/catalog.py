"""Archive-only DuckDB catalog projection and manifest-driven rebuild (WP1A, F25)."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from research.archive.config import ArchiveConfig

WP1_ARCHIVE_TABLES: tuple[str, ...] = (
    "archive_datasets",
    "archive_generations",
    "archive_files",
    "ingestion_runs",
    "coverage_audits",
    "coverage_holes",
    "bar_integrity_failures",
    "contract_lifecycle",
    "contract_finalizations",
)

WP2B_TABLES: tuple[str, ...] = (
    "calendar_events",
    "contract_rollover_ledger",
)

WP3A_TABLES: tuple[str, ...] = (
    "policy_definitions",
    "causal_signal_features",
)

WP3B_TABLES: tuple[str, ...] = (
    "account_cost_profiles",
    "campaign_manifests",
    "action_outcomes",
    "portfolio_runs",
    "account_equity_ledger",
    "live_execution_journal",
)

WP5A_HARNESS_TABLES: tuple[str, ...] = (
    "evaluation_campaigns",
    "trial_ledger",
    "strategy_registry",
    "evaluation_runs",
)

ARCHIVE_TABLES: tuple[str, ...] = (
    WP1_ARCHIVE_TABLES
    + WP2B_TABLES
    + WP3A_TABLES
    + WP3B_TABLES
    + WP5A_HARNESS_TABLES
)

ALLOWED_SCHEMA_TABLE_SETS: tuple[tuple[str, ...], ...] = (
    tuple(sorted(WP1_ARCHIVE_TABLES)),
    tuple(sorted(WP1_ARCHIVE_TABLES + WP2B_TABLES)),
    tuple(sorted(WP1_ARCHIVE_TABLES + WP2B_TABLES + WP3A_TABLES)),
    tuple(sorted(WP1_ARCHIVE_TABLES + WP2B_TABLES + WP3A_TABLES + WP3B_TABLES)),
    tuple(sorted(ARCHIVE_TABLES)),
)

_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS archive_datasets (
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        root_symbol VARCHAR,
        latest_generation_id VARCHAR NOT NULL,
        active_generation_id VARCHAR,
        row_count BIGINT NOT NULL,
        min_time_utc BIGINT,
        max_time_utc BIGINT,
        capture_horizon_utc BIGINT NOT NULL,
        file_sha256 VARCHAR NOT NULL,
        file_size_bytes BIGINT NOT NULL,
        coverage_status VARCHAR NOT NULL,
        coverage_pct DOUBLE,
        coherence_status VARCHAR NOT NULL,
        updated_at_utc BIGINT NOT NULL,
        PRIMARY KEY (provider, live_mode, contract_id, timeframe, source_kind)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS archive_generations (
        generation_id VARCHAR PRIMARY KEY,
        created_at_utc BIGINT NOT NULL,
        capture_horizon_utc BIGINT NOT NULL,
        git_sha VARCHAR NOT NULL,
        python_version VARCHAR NOT NULL,
        lock_hash VARCHAR NOT NULL,
        polars_max_threads INTEGER NOT NULL,
        supersedes_generation_id VARCHAR,
        supersede_reason VARCHAR,
        manifest_sha256 VARCHAR NOT NULL,
        manifest_rel_path VARCHAR NOT NULL,
        is_active BOOLEAN NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS archive_files (
        generation_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        root_symbol VARCHAR,
        rel_path VARCHAR NOT NULL,
        file_sha256 VARCHAR NOT NULL,
        file_size_bytes BIGINT NOT NULL,
        row_count BIGINT NOT NULL,
        min_time_utc BIGINT,
        max_time_utc BIGINT,
        capture_horizon_utc BIGINT NOT NULL,
        coherence_status VARCHAR NOT NULL,
        source_file_sha256 VARCHAR,
        provenance_json VARCHAR,
        PRIMARY KEY (generation_id, provider, live_mode, contract_id, timeframe, source_kind)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_runs (
        run_id VARCHAR PRIMARY KEY,
        generation_id VARCHAR,
        started_at_utc BIGINT NOT NULL,
        finished_at_utc BIGINT NOT NULL,
        status VARCHAR NOT NULL,
        heal_status VARCHAR NOT NULL,
        current_pointer_action VARCHAR NOT NULL,
        datasets_committed INTEGER NOT NULL,
        integrity_failure_count BIGINT NOT NULL,
        notes_json VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS coverage_audits (
        generation_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        requested_start_utc BIGINT NOT NULL,
        capture_horizon_utc BIGINT NOT NULL,
        expected_open_buckets BIGINT NOT NULL,
        valid_observed_expected_buckets BIGINT NOT NULL,
        coverage_pct DOUBLE,
        coverage_status VARCHAR NOT NULL,
        integrity_failure_count BIGINT NOT NULL,
        PRIMARY KEY (generation_id, provider, live_mode, contract_id, timeframe, source_kind)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS coverage_holes (
        generation_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        hole_start_utc BIGINT NOT NULL,
        hole_end_utc BIGINT NOT NULL,
        expected_bars BIGINT NOT NULL,
        classification VARCHAR NOT NULL,
        evidence_detail VARCHAR NOT NULL,
        PRIMARY KEY (
            generation_id,
            provider,
            live_mode,
            contract_id,
            timeframe,
            source_kind,
            hole_start_utc,
            hole_end_utc,
            classification
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bar_integrity_failures (
        generation_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        failure_seq INTEGER NOT NULL,
        bar_time_utc BIGINT,
        issue_code VARCHAR NOT NULL,
        issue_detail VARCHAR NOT NULL,
        raw_payload VARCHAR NOT NULL,
        PRIMARY KEY (
            generation_id,
            provider,
            live_mode,
            contract_id,
            timeframe,
            source_kind,
            failure_seq
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contract_lifecycle (
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        root_symbol VARCHAR NOT NULL,
        freeze_target_utc BIGINT NOT NULL,
        exchange_roll_date VARCHAR NOT NULL,
        expiration_date VARCHAR NOT NULL,
        first_notice_date VARCHAR,
        terminal_target_utc BIGINT NOT NULL,
        terminal_policy VARCHAR NOT NULL,
        provider_retirement_utc VARCHAR NOT NULL,
        provider_observation_note VARCHAR NOT NULL,
        updated_at_utc BIGINT NOT NULL,
        PRIMARY KEY (provider, live_mode, contract_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contract_finalizations (
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        finalization_seq INTEGER NOT NULL,
        generation_id VARCHAR NOT NULL,
        finalization_status VARCHAR NOT NULL,
        terminal_target_utc BIGINT NOT NULL,
        terminal_policy VARCHAR NOT NULL,
        coverage_pct_1m DOUBLE,
        coverage_pct_15m DOUBLE,
        reason VARCHAR NOT NULL,
        finalized_at_utc BIGINT NOT NULL,
        PRIMARY KEY (provider, live_mode, contract_id, finalization_seq)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS calendar_events (
        event_id VARCHAR PRIMARY KEY,
        root_symbol VARCHAR NOT NULL,
        contract_id VARCHAR,
        event_type VARCHAR NOT NULL,
        event_date VARCHAR NOT NULL,
        event_utc BIGINT,
        early_close_et VARCHAR,
        is_full_close BOOLEAN NOT NULL,
        observation_date VARCHAR,
        is_universal_guarantee BOOLEAN NOT NULL,
        source_tag VARCHAR NOT NULL,
        notes VARCHAR NOT NULL,
        updated_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contract_rollover_ledger (
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        root_symbol VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        roll_seq INTEGER NOT NULL,
        revision_seq INTEGER NOT NULL,
        old_contract_id VARCHAR NOT NULL,
        new_contract_id VARCHAR NOT NULL,
        roll_decision_utc BIGINT NOT NULL,
        ledger_available_at_utc BIGINT NOT NULL,
        overlap_bar_time_utc BIGINT,
        overlap_bar_close_utc BIGINT,
        old_source_available_at_utc BIGINT,
        new_source_available_at_utc BIGINT,
        close_old DOUBLE,
        close_new DOUBLE,
        basis DOUBLE,
        roll_status VARCHAR NOT NULL,
        missing_overlap_policy VARCHAR NOT NULL,
        policy_version VARCHAR NOT NULL,
        pre_roll_buffer_sec BIGINT NOT NULL,
        reason VARCHAR NOT NULL,
        PRIMARY KEY (
            provider,
            live_mode,
            root_symbol,
            timeframe,
            source_kind,
            roll_seq,
            revision_seq
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS policy_definitions (
        policy_id VARCHAR PRIMARY KEY,
        policy_version VARCHAR NOT NULL,
        policy_status VARCHAR NOT NULL,
        is_executable BOOLEAN NOT NULL,
        spec_completeness_status VARCHAR NOT NULL,
        mgc_role VARCHAR NOT NULL,
        incompleteness_reason VARCHAR,
        spec_json VARCHAR NOT NULL,
        policy_spec_sha256 VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL,
        updated_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS causal_signal_features (
        event_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        feature_version VARCHAR NOT NULL,
        root_symbol VARCHAR NOT NULL,
        bar_135m_time_utc BIGINT NOT NULL,
        bar_135m_close_utc BIGINT NOT NULL,
        decision_time_utc BIGINT NOT NULL,
        source_available_at_utc BIGINT NOT NULL,
        mgc_source_available_at_utc BIGINT,
        processing_delay_sec BIGINT NOT NULL,
        order_eligible_utc BIGINT,
        eligibility_status VARCHAR NOT NULL,
        eligibility_reason VARCHAR NOT NULL,
        required_support_buckets BIGINT NOT NULL,
        observed_valid_support_buckets BIGINT NOT NULL,
        support_complete BOOLEAN NOT NULL,
        mgc_join_status VARCHAR NOT NULL,
        mgc_source_bar_close_utc BIGINT,
        zone_id VARCHAR NOT NULL,
        zone_kind VARCHAR NOT NULL,
        zone_activated_at_close_utc BIGINT NOT NULL,
        zone_invalidated_at_close_utc BIGINT,
        zone_bot DOUBLE NOT NULL,
        zone_mid DOUBLE NOT NULL,
        zone_top DOUBLE NOT NULL,
        zone_width_ticks DOUBLE NOT NULL,
        case_type VARCHAR NOT NULL,
        trade_direction VARCHAR NOT NULL,
        ny_session_bucket VARCHAR NOT NULL,
        session_bucket_version VARCHAR NOT NULL,
        bar_open DOUBLE NOT NULL,
        bar_high DOUBLE NOT NULL,
        bar_low DOUBLE NOT NULL,
        bar_close DOUBLE NOT NULL,
        bar_volume DOUBLE NOT NULL,
        sweep_depth_ticks DOUBLE NOT NULL,
        wick_ratio DOUBLE NOT NULL,
        body_ratio DOUBLE NOT NULL,
        tm_135m_value DOUBLE,
        tm_135m_dir VARCHAR,
        tm_135m_dist_ticks DOUBLE,
        tm_135m_bars_since_flip INTEGER,
        cci_135m DOUBLE,
        atr_135m DOUBLE,
        vol_ratio_135m DOUBLE,
        bar_135m_dir VARCHAR,
        tm_45m_dir VARCHAR,
        atr_45m DOUBLE,
        bar_45m_dir VARCHAR,
        source_45m_bar_close_utc BIGINT,
        tm_15m_dir VARCHAR,
        atr_15m DOUBLE,
        bar_15m_dir VARCHAR,
        source_15m_bar_close_utc BIGINT,
        tm_405m_dir VARCHAR,
        atr_405m DOUBLE,
        bar_405m_dir VARCHAR,
        source_405m_bar_close_utc BIGINT,
        mgc_tm_135m_dir VARCHAR,
        mgc_bar_45m_dir VARCHAR,
        mgc_tm_aligned BOOLEAN,
        bar45_aligned BOOLEAN,
        features_json VARCHAR NOT NULL,
        feature_row_sha256 VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL,
        PRIMARY KEY (
            provider,
            live_mode,
            contract_id,
            timeframe,
            source_kind,
            event_id,
            feature_version
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS account_cost_profiles (
        profile_id VARCHAR PRIMARY KEY,
        program_name VARCHAR NOT NULL,
        starting_balance DOUBLE NOT NULL,
        dll_enabled BOOLEAN NOT NULL,
        dll_dollars DOUBLE NOT NULL,
        mll_dollars DOUBLE NOT NULL,
        account_max_contracts INTEGER NOT NULL,
        account_official_close_et VARCHAR NOT NULL,
        account_liquidation_start_et VARCHAR NOT NULL,
        operational_buffer_sec INTEGER NOT NULL,
        risk_budget_dollars DOUBLE NOT NULL,
        entry_slip_ticks INTEGER NOT NULL,
        stop_slip_ticks INTEGER NOT NULL,
        liquidation_slip_ticks INTEGER NOT NULL,
        fees_json VARCHAR NOT NULL,
        profile_sha256 VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS campaign_manifests (
        campaign_id VARCHAR PRIMARY KEY,
        profile_id VARCHAR NOT NULL,
        policy_ids_json VARCHAR NOT NULL,
        data_generation_id VARCHAR NOT NULL,
        manifest_sha256 VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL,
        notes VARCHAR NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS action_outcomes (
        campaign_id VARCHAR NOT NULL,
        run_id VARCHAR NOT NULL,
        opportunity_id VARCHAR NOT NULL,
        event_id VARCHAR NOT NULL,
        policy_id VARCHAR NOT NULL,
        policy_spec_sha256 VARCHAR NOT NULL,
        profile_id VARCHAR NOT NULL,
        provider VARCHAR NOT NULL,
        live_mode BOOLEAN NOT NULL,
        contract_id VARCHAR NOT NULL,
        timeframe VARCHAR NOT NULL,
        source_kind VARCHAR NOT NULL,
        root_symbol VARCHAR NOT NULL,
        entry_timeframe VARCHAR NOT NULL,
        rr_target DOUBLE NOT NULL,
        trade_direction VARCHAR NOT NULL,
        anchor_policy VARCHAR NOT NULL,
        decision_time_utc BIGINT NOT NULL,
        order_eligible_utc BIGINT NOT NULL,
        processing_delay_sec BIGINT NOT NULL,
        effective_flatten_utc BIGINT NOT NULL,
        entry_bar_utc BIGINT,
        exit_bar_utc BIGINT,
        sizing_ref_price DOUBLE NOT NULL,
        modeled_entry_fill DOUBLE NOT NULL,
        modeled_sl_price DOUBLE NOT NULL,
        sl_ticks INTEGER NOT NULL,
        modeled_fill_to_stop_ticks INTEGER NOT NULL,
        one_c_modeled_risk_dollars DOUBLE NOT NULL,
        qty INTEGER NOT NULL,
        initial_modeled_risk_dollars DOUBLE NOT NULL,
        actual_open DOUBLE,
        actual_entry_fill DOUBLE,
        actual_sl_price DOUBLE,
        actual_fill_to_stop_ticks INTEGER,
        tp_ticks INTEGER,
        tp_price DOUBLE,
        exit_fill DOUBLE,
        actual_entry_to_stop_risk_dollars DOUBLE,
        entry_gap_risk_delta_dollars DOUBLE,
        stop_gap_overrun_dollars DOUBLE,
        gross_pnl_dollars DOUBLE,
        commission_dollars DOUBLE,
        net_pnl_dollars DOUBLE,
        net_r_deployed DOUBLE,
        opportunity_budget_return DOUBLE,
        outcome_status VARCHAR NOT NULL,
        exit_reason VARCHAR NOT NULL,
        ambiguous_1m_bar BOOLEAN NOT NULL,
        created_at_utc BIGINT NOT NULL,
        source_generation_id VARCHAR,
        resolved_generation_id VARCHAR,
        window_tag VARCHAR,
        outcome_available_at_utc BIGINT,
        PRIMARY KEY (
            campaign_id,
            run_id,
            event_id,
            policy_id,
            entry_timeframe,
            rr_target
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS portfolio_runs (
        run_id VARCHAR PRIMARY KEY,
        campaign_id VARCHAR NOT NULL,
        policy_id VARCHAR NOT NULL,
        policy_spec_sha256 VARCHAR NOT NULL,
        profile_id VARCHAR NOT NULL,
        processing_delay_sec BIGINT NOT NULL,
        offered_count INTEGER NOT NULL,
        pre_filtered_count INTEGER NOT NULL,
        arbitration_rejected_count INTEGER NOT NULL,
        filled_count INTEGER NOT NULL,
        dll_breach_count INTEGER NOT NULL,
        mll_blown BOOLEAN NOT NULL,
        starting_balance DOUBLE NOT NULL,
        ending_balance DOUBLE NOT NULL,
        total_net_pnl_dollars DOUBLE NOT NULL,
        funnel_json VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS account_equity_ledger (
        run_id VARCHAR NOT NULL,
        campaign_id VARCHAR NOT NULL,
        bar_time_utc BIGINT NOT NULL,
        session_date VARCHAR NOT NULL,
        closed_balance DOUBLE NOT NULL,
        closed_session_realized_pnl DOUBLE NOT NULL,
        open_trade_worst_adverse_pnl_net DOUBLE NOT NULL,
        intraday_session_equity_pnl DOUBLE NOT NULL,
        intraday_equity_balance DOUBLE NOT NULL,
        eod_hwm_balance DOUBLE NOT NULL,
        mll_floor_balance DOUBLE NOT NULL,
        dll_breached BOOLEAN NOT NULL,
        mll_blown BOOLEAN NOT NULL,
        ambiguous_account_limit_bar BOOLEAN NOT NULL,
        event_note VARCHAR NOT NULL,
        PRIMARY KEY (run_id, bar_time_utc)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS live_execution_journal (
        journal_id VARCHAR PRIMARY KEY,
        campaign_id VARCHAR NOT NULL,
        opportunity_id VARCHAR NOT NULL,
        strategy_id VARCHAR NOT NULL,
        symbol VARCHAR NOT NULL,
        entry_bar_utc BIGINT NOT NULL,
        actual_fill_price DOUBLE,
        actual_qty INTEGER,
        match_status VARCHAR NOT NULL,
        matched_event_id VARCHAR,
        candidate_count INTEGER NOT NULL,
        notes VARCHAR NOT NULL,
        recorded_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS evaluation_campaigns (
        campaign_id VARCHAR PRIMARY KEY,
        campaign_name VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        profile_id VARCHAR NOT NULL,
        data_manifest_sha256 VARCHAR NOT NULL,
        schema_version VARCHAR NOT NULL,
        champion_policy_id VARCHAR NOT NULL,
        champion_policy_sha256 VARCHAR NOT NULL,
        challenger_policy_ids_json VARCHAR NOT NULL,
        excluded_windows_json VARCHAR NOT NULL,
        eligibility_policy_json VARCHAR NOT NULL,
        eligibility_policy_sha256 VARCHAR NOT NULL,
        wr_representation VARCHAR,
        retention_denominator_selector VARCHAR,
        paired_block_unit_selector VARCHAR,
        mandatory_completeness_check BOOLEAN NOT NULL,
        policy_complete BOOLEAN NOT NULL,
        frozen_at_utc BIGINT,
        created_at_utc BIGINT NOT NULL,
        root_symbols_json VARCHAR,
        activated_at_utc BIGINT,
        campaign_end_utc BIGINT,
        provider VARCHAR,
        live_mode BOOLEAN,
        source_kind VARCHAR,
        archive_timeframe VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS trial_ledger (
        trial_id VARCHAR PRIMARY KEY,
        campaign_id VARCHAR NOT NULL,
        trial_seq INTEGER NOT NULL,
        policy_id VARCHAR NOT NULL,
        policy_spec_sha256 VARCHAR NOT NULL,
        look_type VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        n_groups INTEGER NOT NULL,
        metrics_json VARCHAR NOT NULL,
        recorded_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS strategy_registry (
        registry_entry_id VARCHAR PRIMARY KEY,
        campaign_id VARCHAR NOT NULL,
        policy_id VARCHAR NOT NULL,
        policy_spec_sha256 VARCHAR NOT NULL,
        schema_version VARCHAR NOT NULL,
        profile_id VARCHAR NOT NULL,
        profile_sha256 VARCHAR NOT NULL,
        data_manifest_sha256 VARCHAR NOT NULL,
        campaign_policy_sha256 VARCHAR NOT NULL,
        state VARCHAR NOT NULL,
        approval_bundle_sha256 VARCHAR,
        approved_by VARCHAR,
        transition_reason VARCHAR NOT NULL,
        transition_history_json VARCHAR NOT NULL,
        updated_at_utc BIGINT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS evaluation_runs (
        eval_run_id VARCHAR PRIMARY KEY,
        campaign_id VARCHAR NOT NULL,
        run_kind VARCHAR NOT NULL,
        champion_policy_id VARCHAR NOT NULL,
        challenger_policy_id VARCHAR,
        outcome_status VARCHAR NOT NULL,
        n_groups INTEGER NOT NULL,
        pbo_value DOUBLE,
        pbo_status VARCHAR NOT NULL,
        psi_value DOUBLE,
        psi_status VARCHAR NOT NULL,
        summary_json VARCHAR NOT NULL,
        created_at_utc BIGINT NOT NULL
    )
    """,
)

_DEFAULT_LIFECYCLE_SEEDS: tuple[tuple[Any, ...], ...] = (
    (
        "topstepx",
        False,
        "CON.F.US.MES.Z26",
        "MES",
        1796860800,  # 2026-12-10T00:00:00Z
        "2026-12-14",
        "2026-12-18",
        None,
        1797604200,  # 2026-12-18T14:30:00Z (09:30 ET index expiry)
        "POST_EXPIRY_COMPLETE",
        "UNKNOWN",
        "2026-12-04 dated provider observation: ~60-day retrieval horizon and search retirement; not a universal guarantee.",
    ),
    (
        "topstepx",
        False,
        "CON.F.US.MNQ.Z26",
        "MNQ",
        1796860800,  # 2026-12-10T00:00:00Z
        "2026-12-14",
        "2026-12-18",
        None,
        1797604200,  # 2026-12-18T14:30:00Z
        "POST_EXPIRY_COMPLETE",
        "UNKNOWN",
        "2026-12-04 dated provider observation: ~60-day retrieval horizon and search retirement; not a universal guarantee.",
    ),
    (
        "topstepx",
        False,
        "CON.F.US.MYM.Z26",
        "MYM",
        1796860800,  # 2026-12-10T00:00:00Z
        "2026-12-14",
        "2026-12-18",
        None,
        1797604200,  # 2026-12-18T14:30:00Z
        "POST_EXPIRY_COMPLETE",
        "UNKNOWN",
        "2026-12-04 dated provider observation: ~60-day retrieval horizon and search retirement; not a universal guarantee.",
    ),
    (
        "topstepx",
        False,
        "CON.F.US.MGC.G27",
        "MGC",
        1796860800,  # 2026-12-10T00:00:00Z pre-roll preservation target
        "UNKNOWN",
        "2027-02-24",  # COMEX third-last business day of Feb 2027
        "2027-01-29",
        1803506400,  # 2027-02-24T22:00:00Z (17:00 ET); FND 2027-01-29 is NOT terminal expiry
        "POST_EXPIRY_COMPLETE",
        "UNKNOWN",
        "2026-12-04 dated provider observation: FND 2027-01-29 tracked separately from post-expiry terminal target.",
    ),
)


def open_catalog(
    db_path: Path,
    *,
    read_only: bool = False,
    memory_limit: str = "2GiB",
    threads: int = 2,
) -> duckdb.DuckDBPyConnection:
    """Open an embedded DuckDB connection with bounded memory and threads."""
    resolved = Path(db_path)
    if not read_only:
        resolved.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(
        str(resolved),
        read_only=read_only,
        config={
            "memory_limit": memory_limit,
            "threads": str(threads),
        },
    )


_MIGRATION_STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE action_outcomes ADD COLUMN IF NOT EXISTS source_generation_id VARCHAR",
    "ALTER TABLE action_outcomes ADD COLUMN IF NOT EXISTS resolved_generation_id VARCHAR",
    "ALTER TABLE action_outcomes ADD COLUMN IF NOT EXISTS window_tag VARCHAR",
    "ALTER TABLE action_outcomes ADD COLUMN IF NOT EXISTS outcome_available_at_utc BIGINT",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS root_symbols_json VARCHAR",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS activated_at_utc BIGINT",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS campaign_end_utc BIGINT",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS provider VARCHAR",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS live_mode BOOLEAN",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS source_kind VARCHAR",
    "ALTER TABLE evaluation_campaigns ADD COLUMN IF NOT EXISTS archive_timeframe VARCHAR",
)


def ensure_archive_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create archive DuckDB tables if absent and apply idempotent additive R1 migrations."""
    for ddl in _DDL_STATEMENTS:
        conn.execute(ddl)
    for alter_sql in _MIGRATION_STATEMENTS:
        conn.execute(alter_sql)


def seed_contract_lifecycle(conn: duckdb.DuckDBPyConnection, *, now_utc: int | None = None) -> None:
    """Seed initial Z26/G27 contract lifecycle horizon rows idempotently."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    for row in _DEFAULT_LIFECYCLE_SEEDS:
        conn.execute(
            """
            INSERT INTO contract_lifecycle (
                provider, live_mode, contract_id, root_symbol,
                freeze_target_utc, exchange_roll_date, expiration_date,
                first_notice_date, terminal_target_utc, terminal_policy,
                provider_retirement_utc, provider_observation_note, updated_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (provider, live_mode, contract_id) DO NOTHING
            """,
            [*row, ts],
        )


def list_catalog_tables(conn: duckdb.DuckDBPyConnection) -> list[str]:
    """Return sorted table names present in the DuckDB main schema."""
    rows = conn.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'main'
        ORDER BY table_name
        """
    ).fetchall()
    return [str(r[0]) for r in rows]


def init_catalog(config: ArchiveConfig) -> None:
    """Initialize the warehouse DuckDB catalog with the 9 archive-only tables."""
    conn = open_catalog(
        config.duckdb_path,
        read_only=False,
        memory_limit=config.duckdb_memory_limit,
        threads=config.duckdb_threads,
    )
    try:
        conn.execute("BEGIN TRANSACTION")
        ensure_archive_schema(conn)
        seed_contract_lifecycle(conn)
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except duckdb.Error:
            pass
        raise
    finally:
        conn.close()


def project_manifest_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    manifest: dict[str, Any],
    *,
    manifest_sha256: str,
    manifest_rel_path: str,
    active_generation_id: str | None,
    run_record: dict[str, Any] | None = None,
) -> None:
    """Idempotently project one committed manifest into the open DuckDB catalog."""
    gen_id = str(manifest["generation_id"])
    created_at_utc = int(manifest["created_at_utc"])
    capture_horizon_utc = int(manifest["capture_horizon_utc"])
    env_info = manifest.get("environment", {})
    is_active = active_generation_id == gen_id

    if is_active:
        conn.execute("UPDATE archive_generations SET is_active = FALSE WHERE is_active = TRUE")

    conn.execute(
        """
        INSERT INTO archive_generations (
            generation_id, created_at_utc, capture_horizon_utc,
            git_sha, python_version, lock_hash, polars_max_threads,
            supersedes_generation_id, supersede_reason,
            manifest_sha256, manifest_rel_path, is_active
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (generation_id) DO UPDATE SET
            is_active = excluded.is_active,
            manifest_sha256 = excluded.manifest_sha256,
            manifest_rel_path = excluded.manifest_rel_path
        """,
        [
            gen_id,
            created_at_utc,
            capture_horizon_utc,
            str(env_info.get("git_sha", "UNKNOWN")),
            str(env_info.get("python_version", "UNKNOWN")),
            str(env_info.get("lock_hash", "UNKNOWN")),
            int(env_info.get("polars_max_threads", 2)),
            manifest.get("supersedes_generation_id"),
            manifest.get("supersede_reason"),
            manifest_sha256,
            manifest_rel_path,
            is_active,
        ],
    )

    for ds in manifest.get("datasets", []):
        provider = str(ds["provider"])
        live_mode = bool(ds["live_mode"])
        contract_id = str(ds["contract_id"])
        timeframe = str(ds["timeframe"])
        source_kind = str(ds["source_kind"])
        root_symbol = ds.get("root_symbol")
        cov = ds.get("coverage", {})
        failures = ds.get("integrity_failures", [])
        prov_json = json.dumps(ds.get("provenance", {}), sort_keys=True)

        conn.execute(
            """
            INSERT INTO archive_files (
                generation_id, provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, rel_path, file_sha256, file_size_bytes, row_count,
                min_time_utc, max_time_utc, capture_horizon_utc,
                coherence_status, source_file_sha256, provenance_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (generation_id, provider, live_mode, contract_id, timeframe, source_kind)
            DO UPDATE SET
                file_sha256 = excluded.file_sha256,
                file_size_bytes = excluded.file_size_bytes,
                row_count = excluded.row_count,
                min_time_utc = excluded.min_time_utc,
                max_time_utc = excluded.max_time_utc,
                coherence_status = excluded.coherence_status
            """,
            [
                gen_id,
                provider,
                live_mode,
                contract_id,
                timeframe,
                source_kind,
                root_symbol,
                str(ds["rel_path"]),
                str(ds["file_sha256"]),
                int(ds["file_size_bytes"]),
                int(ds["row_count"]),
                ds.get("min_time_utc"),
                ds.get("max_time_utc"),
                capture_horizon_utc,
                str(ds["coherence_status"]),
                ds.get("source_file_sha256"),
                prov_json,
            ],
        )

        conn.execute(
            """
            INSERT INTO coverage_audits (
                generation_id, provider, live_mode, contract_id, timeframe, source_kind,
                requested_start_utc, capture_horizon_utc,
                expected_open_buckets, valid_observed_expected_buckets,
                coverage_pct, coverage_status, integrity_failure_count
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (generation_id, provider, live_mode, contract_id, timeframe, source_kind)
            DO UPDATE SET
                coverage_pct = excluded.coverage_pct,
                coverage_status = excluded.coverage_status,
                integrity_failure_count = excluded.integrity_failure_count
            """,
            [
                gen_id,
                provider,
                live_mode,
                contract_id,
                timeframe,
                source_kind,
                int(cov["requested_start_utc"]),
                int(cov["capture_horizon_utc"]),
                int(cov["expected_open_buckets"]),
                int(cov["valid_observed_expected_buckets"]),
                cov.get("coverage_pct"),
                str(cov["coverage_status"]),
                len(failures),
            ],
        )

        for hole in cov.get("holes", []):
            conn.execute(
                """
                INSERT INTO coverage_holes (
                    generation_id, provider, live_mode, contract_id, timeframe, source_kind,
                    hole_start_utc, hole_end_utc, expected_bars, classification, evidence_detail
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (
                    generation_id, provider, live_mode, contract_id, timeframe,
                    source_kind, hole_start_utc, hole_end_utc, classification
                )
                DO NOTHING
                """,
                [
                    gen_id,
                    provider,
                    live_mode,
                    contract_id,
                    timeframe,
                    source_kind,
                    int(hole["hole_start_utc"]),
                    int(hole["hole_end_utc"]),
                    int(hole["expected_bars"]),
                    str(hole["classification"]),
                    str(hole["evidence_detail"]),
                ],
            )

        for seq, fail in enumerate(failures):
            conn.execute(
                """
                INSERT INTO bar_integrity_failures (
                    generation_id, provider, live_mode, contract_id, timeframe, source_kind,
                    failure_seq, bar_time_utc, issue_code, issue_detail, raw_payload
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (
                    generation_id, provider, live_mode, contract_id, timeframe,
                    source_kind, failure_seq
                )
                DO NOTHING
                """,
                [
                    gen_id,
                    provider,
                    live_mode,
                    contract_id,
                    timeframe,
                    source_kind,
                    seq,
                    fail.get("bar_time"),
                    str(fail["issue_code"]),
                    str(fail["issue_detail"]),
                    str(fail["raw_payload"]),
                ],
            )

        conn.execute(
            """
            INSERT INTO archive_datasets (
                provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, latest_generation_id, active_generation_id,
                row_count, min_time_utc, max_time_utc, capture_horizon_utc,
                file_sha256, file_size_bytes, coverage_status, coverage_pct,
                coherence_status, updated_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (provider, live_mode, contract_id, timeframe, source_kind)
            DO UPDATE SET
                root_symbol = excluded.root_symbol,
                latest_generation_id = excluded.latest_generation_id,
                active_generation_id = COALESCE(excluded.active_generation_id, archive_datasets.active_generation_id),
                row_count = excluded.row_count,
                min_time_utc = excluded.min_time_utc,
                max_time_utc = excluded.max_time_utc,
                capture_horizon_utc = excluded.capture_horizon_utc,
                file_sha256 = excluded.file_sha256,
                file_size_bytes = excluded.file_size_bytes,
                coverage_status = excluded.coverage_status,
                coverage_pct = excluded.coverage_pct,
                coherence_status = excluded.coherence_status,
                updated_at_utc = excluded.updated_at_utc
            """,
            [
                provider,
                live_mode,
                contract_id,
                timeframe,
                source_kind,
                root_symbol,
                gen_id,
                active_generation_id,
                int(ds["row_count"]),
                ds.get("min_time_utc"),
                ds.get("max_time_utc"),
                capture_horizon_utc,
                str(ds["file_sha256"]),
                int(ds["file_size_bytes"]),
                str(cov["coverage_status"]),
                cov.get("coverage_pct"),
                str(ds["coherence_status"]),
                created_at_utc,
            ],
        )

    if run_record is not None:
        conn.execute(
            """
            INSERT INTO ingestion_runs (
                run_id, generation_id, started_at_utc, finished_at_utc,
                status, heal_status, current_pointer_action,
                datasets_committed, integrity_failure_count, notes_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (run_id) DO UPDATE SET
                status = excluded.status,
                finished_at_utc = excluded.finished_at_utc,
                current_pointer_action = excluded.current_pointer_action
            """,
            [
                str(run_record["run_id"]),
                gen_id,
                int(run_record["started_at_utc"]),
                int(run_record["finished_at_utc"]),
                str(run_record["status"]),
                str(run_record["heal_status"]),
                str(run_record["current_pointer_action"]),
                int(run_record["datasets_committed"]),
                int(run_record["integrity_failure_count"]),
                json.dumps(run_record.get("notes", {}), sort_keys=True),
            ],
        )


def project_finalization_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one immutable finalization record into ``contract_finalizations``."""
    conn.execute(
        """
        INSERT INTO contract_finalizations (
            provider, live_mode, contract_id, finalization_seq,
            generation_id, finalization_status, terminal_target_utc,
            terminal_policy, coverage_pct_1m, coverage_pct_15m,
            reason, finalized_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (provider, live_mode, contract_id, finalization_seq)
        DO UPDATE SET
            generation_id = excluded.generation_id,
            finalization_status = excluded.finalization_status,
            terminal_target_utc = excluded.terminal_target_utc,
            terminal_policy = excluded.terminal_policy,
            coverage_pct_1m = excluded.coverage_pct_1m,
            coverage_pct_15m = excluded.coverage_pct_15m,
            reason = excluded.reason,
            finalized_at_utc = excluded.finalized_at_utc
        """,
        [
            str(record["provider"]),
            bool(record["live_mode"]),
            str(record["contract_id"]),
            int(record["finalization_seq"]),
            str(record["generation_id"]),
            str(record["finalization_status"]),
            int(record["terminal_target_utc"]),
            str(record["terminal_policy"]),
            record.get("coverage_pct_1m"),
            record.get("coverage_pct_15m"),
            str(record["reason"]),
            int(record["finalized_at_utc"]),
        ],
    )


def list_finalization_records(conn: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Return ordered rows from ``contract_finalizations``."""
    rows = conn.execute(
        """
        SELECT provider, live_mode, contract_id, finalization_seq,
               generation_id, finalization_status, terminal_target_utc,
               terminal_policy, coverage_pct_1m, coverage_pct_15m,
               reason, finalized_at_utc
        FROM contract_finalizations
        ORDER BY provider, live_mode, contract_id, finalization_seq
        """
    ).fetchall()
    return [
        {
            "provider": str(r[0]),
            "live_mode": bool(r[1]),
            "contract_id": str(r[2]),
            "finalization_seq": int(r[3]),
            "generation_id": str(r[4]),
            "finalization_status": str(r[5]),
            "terminal_target_utc": int(r[6]),
            "terminal_policy": str(r[7]),
            "coverage_pct_1m": r[8],
            "coverage_pct_15m": r[9],
            "reason": str(r[10]),
            "finalized_at_utc": int(r[11]),
        }
        for r in rows
    ]


def project_calendar_event_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one WP2B calendar event into ``calendar_events``."""
    conn.execute(
        """
        INSERT INTO calendar_events (
            event_id, root_symbol, contract_id, event_type, event_date,
            event_utc, early_close_et, is_full_close, observation_date,
            is_universal_guarantee, source_tag, notes, updated_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (event_id) DO UPDATE SET
            root_symbol = excluded.root_symbol,
            contract_id = excluded.contract_id,
            event_type = excluded.event_type,
            event_date = excluded.event_date,
            event_utc = excluded.event_utc,
            early_close_et = excluded.early_close_et,
            is_full_close = excluded.is_full_close,
            observation_date = excluded.observation_date,
            is_universal_guarantee = excluded.is_universal_guarantee,
            source_tag = excluded.source_tag,
            notes = excluded.notes,
            updated_at_utc = excluded.updated_at_utc
        """,
        [
            str(record["event_id"]),
            str(record["root_symbol"]),
            record.get("contract_id"),
            str(record["event_type"]),
            str(record["event_date"]),
            record.get("event_utc"),
            record.get("early_close_et"),
            bool(record["is_full_close"]),
            record.get("observation_date"),
            bool(record["is_universal_guarantee"]),
            str(record["source_tag"]),
            str(record["notes"]),
            int(record["updated_at_utc"]),
        ],
    )


def list_calendar_events(
    conn: duckdb.DuckDBPyConnection,
    *,
    root_symbol: str | None = None,
    event_type: str | None = None,
) -> list[dict[str, Any]]:
    """Return ordered rows from ``calendar_events`` with optional root/type filters."""
    clauses: list[str] = []
    params: list[Any] = []
    if root_symbol is not None:
        clauses.append("root_symbol = ?")
        params.append(root_symbol.strip().upper())
    if event_type is not None:
        clauses.append("event_type = ?")
        params.append(event_type.strip().upper())
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = conn.execute(
        f"""
        SELECT event_id, root_symbol, contract_id, event_type, event_date,
               event_utc, early_close_et, is_full_close, observation_date,
               is_universal_guarantee, source_tag, notes, updated_at_utc
        FROM calendar_events
        {where_sql}
        ORDER BY event_date, root_symbol, event_type, event_id
        """,
        params,
    ).fetchall()
    return [
        {
            "event_id": str(r[0]),
            "root_symbol": str(r[1]),
            "contract_id": r[2],
            "event_type": str(r[3]),
            "event_date": str(r[4]),
            "event_utc": r[5],
            "early_close_et": r[6],
            "is_full_close": bool(r[7]),
            "observation_date": r[8],
            "is_universal_guarantee": bool(r[9]),
            "source_tag": str(r[10]),
            "notes": str(r[11]),
            "updated_at_utc": int(r[12]),
        }
        for r in rows
    ]


def project_rollover_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one immutable WP2B rollover row into ``contract_rollover_ledger``."""
    conn.execute(
        """
        INSERT INTO contract_rollover_ledger (
            provider, live_mode, root_symbol, timeframe, source_kind,
            roll_seq, revision_seq, old_contract_id, new_contract_id,
            roll_decision_utc, ledger_available_at_utc,
            overlap_bar_time_utc, overlap_bar_close_utc,
            old_source_available_at_utc, new_source_available_at_utc,
            close_old, close_new, basis, roll_status,
            missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (
            provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq
        )
        DO UPDATE SET
            old_contract_id = excluded.old_contract_id,
            new_contract_id = excluded.new_contract_id,
            roll_decision_utc = excluded.roll_decision_utc,
            ledger_available_at_utc = excluded.ledger_available_at_utc,
            overlap_bar_time_utc = excluded.overlap_bar_time_utc,
            overlap_bar_close_utc = excluded.overlap_bar_close_utc,
            old_source_available_at_utc = excluded.old_source_available_at_utc,
            new_source_available_at_utc = excluded.new_source_available_at_utc,
            close_old = excluded.close_old,
            close_new = excluded.close_new,
            basis = excluded.basis,
            roll_status = excluded.roll_status,
            missing_overlap_policy = excluded.missing_overlap_policy,
            policy_version = excluded.policy_version,
            pre_roll_buffer_sec = excluded.pre_roll_buffer_sec,
            reason = excluded.reason
        """,
        [
            str(record["provider"]),
            bool(record["live_mode"]),
            str(record["root_symbol"]),
            str(record["timeframe"]),
            str(record["source_kind"]),
            int(record["roll_seq"]),
            int(record["revision_seq"]),
            str(record["old_contract_id"]),
            str(record["new_contract_id"]),
            int(record["roll_decision_utc"]),
            int(record["ledger_available_at_utc"]),
            record.get("overlap_bar_time_utc"),
            record.get("overlap_bar_close_utc"),
            record.get("old_source_available_at_utc"),
            record.get("new_source_available_at_utc"),
            record.get("close_old"),
            record.get("close_new"),
            record.get("basis"),
            str(record["roll_status"]),
            str(record["missing_overlap_policy"]),
            str(record["policy_version"]),
            int(record["pre_roll_buffer_sec"]),
            str(record["reason"]),
        ],
    )


def list_rollover_ledger(
    conn: duckdb.DuckDBPyConnection,
    *,
    root_symbol: str | None = None,
    timeframe: str | None = None,
    as_of_utc: int | None = None,
) -> list[dict[str, Any]]:
    """Return ordered rows from ``contract_rollover_ledger`` with optional causal ``as_of_utc`` filter."""
    clauses: list[str] = []
    params: list[Any] = []
    if root_symbol is not None:
        clauses.append("root_symbol = ?")
        params.append(root_symbol.strip().upper())
    if timeframe is not None:
        clauses.append("timeframe = ?")
        params.append(timeframe.strip().lower())
    if as_of_utc is not None:
        clauses.append("roll_decision_utc <= ? AND ledger_available_at_utc <= ?")
        params.extend([int(as_of_utc), int(as_of_utc)])
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = conn.execute(
        f"""
        SELECT provider, live_mode, root_symbol, timeframe, source_kind,
               roll_seq, revision_seq, old_contract_id, new_contract_id,
               roll_decision_utc, ledger_available_at_utc,
               overlap_bar_time_utc, overlap_bar_close_utc,
               old_source_available_at_utc, new_source_available_at_utc,
               close_old, close_new, basis, roll_status,
               missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
        FROM contract_rollover_ledger
        {where_sql}
        ORDER BY provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq
        """,
        params,
    ).fetchall()
    return [
        {
            "provider": str(r[0]),
            "live_mode": bool(r[1]),
            "root_symbol": str(r[2]),
            "timeframe": str(r[3]),
            "source_kind": str(r[4]),
            "roll_seq": int(r[5]),
            "revision_seq": int(r[6]),
            "old_contract_id": str(r[7]),
            "new_contract_id": str(r[8]),
            "roll_decision_utc": int(r[9]),
            "ledger_available_at_utc": int(r[10]),
            "overlap_bar_time_utc": r[11],
            "overlap_bar_close_utc": r[12],
            "old_source_available_at_utc": r[13],
            "new_source_available_at_utc": r[14],
            "close_old": r[15],
            "close_new": r[16],
            "basis": r[17],
            "roll_status": str(r[18]),
            "missing_overlap_policy": str(r[19]),
            "policy_version": str(r[20]),
            "pre_roll_buffer_sec": int(r[21]),
            "reason": str(r[22]),
        }
        for r in rows
    ]


def project_policy_definition_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one WP3A policy definition into ``policy_definitions``."""
    conn.execute(
        """
        INSERT INTO policy_definitions (
            policy_id, policy_version, policy_status, is_executable,
            spec_completeness_status, mgc_role, incompleteness_reason,
            spec_json, policy_spec_sha256, created_at_utc, updated_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (policy_id) DO UPDATE SET
            policy_version = excluded.policy_version,
            policy_status = excluded.policy_status,
            is_executable = excluded.is_executable,
            spec_completeness_status = excluded.spec_completeness_status,
            mgc_role = excluded.mgc_role,
            incompleteness_reason = excluded.incompleteness_reason,
            spec_json = excluded.spec_json,
            policy_spec_sha256 = excluded.policy_spec_sha256,
            updated_at_utc = excluded.updated_at_utc
        """,
        [
            str(record["policy_id"]),
            str(record["policy_version"]),
            str(record["policy_status"]),
            bool(record["is_executable"]),
            str(record["spec_completeness_status"]),
            str(record["mgc_role"]),
            record.get("incompleteness_reason"),
            str(record["spec_json"]),
            str(record["policy_spec_sha256"]),
            int(record["created_at_utc"]),
            int(record["updated_at_utc"]),
        ],
    )


def list_policy_definitions(
    conn: duckdb.DuckDBPyConnection,
    *,
    executable_only: bool = False,
) -> list[dict[str, Any]]:
    """Return ordered rows from ``policy_definitions``."""
    where_sql = "WHERE is_executable = TRUE" if executable_only else ""
    rows = conn.execute(
        f"""
        SELECT policy_id, policy_version, policy_status, is_executable,
               spec_completeness_status, mgc_role, incompleteness_reason,
               spec_json, policy_spec_sha256, created_at_utc, updated_at_utc
        FROM policy_definitions
        {where_sql}
        ORDER BY policy_id
        """
    ).fetchall()
    return [
        {
            "policy_id": str(r[0]),
            "policy_version": str(r[1]),
            "policy_status": str(r[2]),
            "is_executable": bool(r[3]),
            "spec_completeness_status": str(r[4]),
            "mgc_role": str(r[5]),
            "incompleteness_reason": r[6],
            "spec_json": str(r[7]),
            "policy_spec_sha256": str(r[8]),
            "created_at_utc": int(r[9]),
            "updated_at_utc": int(r[10]),
        }
        for r in rows
    ]


def project_causal_feature_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one WP3A causal feature row into ``causal_signal_features``."""
    conn.execute(
        """
        INSERT INTO causal_signal_features (
            event_id, provider, live_mode, contract_id, timeframe, source_kind,
            feature_version, root_symbol,
            bar_135m_time_utc, bar_135m_close_utc, decision_time_utc,
            source_available_at_utc, mgc_source_available_at_utc,
            processing_delay_sec, order_eligible_utc,
            eligibility_status, eligibility_reason,
            required_support_buckets, observed_valid_support_buckets, support_complete,
            mgc_join_status, mgc_source_bar_close_utc,
            zone_id, zone_kind, zone_activated_at_close_utc, zone_invalidated_at_close_utc,
            zone_bot, zone_mid, zone_top, zone_width_ticks,
            case_type, trade_direction, ny_session_bucket, session_bucket_version,
            bar_open, bar_high, bar_low, bar_close, bar_volume,
            sweep_depth_ticks, wick_ratio, body_ratio,
            tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
            cci_135m, atr_135m, vol_ratio_135m, bar_135m_dir,
            tm_45m_dir, atr_45m, bar_45m_dir, source_45m_bar_close_utc,
            tm_15m_dir, atr_15m, bar_15m_dir, source_15m_bar_close_utc,
            tm_405m_dir, atr_405m, bar_405m_dir, source_405m_bar_close_utc,
            mgc_tm_135m_dir, mgc_bar_45m_dir, mgc_tm_aligned, bar45_aligned,
            features_json, feature_row_sha256, created_at_utc
        )
        VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?, ?,
            ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?
        )
        ON CONFLICT (
            provider, live_mode, contract_id, timeframe, source_kind, event_id, feature_version
        )
        DO UPDATE SET
            decision_time_utc = excluded.decision_time_utc,
            source_available_at_utc = excluded.source_available_at_utc,
            mgc_source_available_at_utc = excluded.mgc_source_available_at_utc,
            processing_delay_sec = excluded.processing_delay_sec,
            order_eligible_utc = excluded.order_eligible_utc,
            eligibility_status = excluded.eligibility_status,
            eligibility_reason = excluded.eligibility_reason,
            required_support_buckets = excluded.required_support_buckets,
            observed_valid_support_buckets = excluded.observed_valid_support_buckets,
            support_complete = excluded.support_complete,
            mgc_join_status = excluded.mgc_join_status,
            mgc_source_bar_close_utc = excluded.mgc_source_bar_close_utc,
            zone_invalidated_at_close_utc = excluded.zone_invalidated_at_close_utc,
            mgc_tm_135m_dir = excluded.mgc_tm_135m_dir,
            mgc_bar_45m_dir = excluded.mgc_bar_45m_dir,
            mgc_tm_aligned = excluded.mgc_tm_aligned,
            bar45_aligned = excluded.bar45_aligned,
            features_json = excluded.features_json,
            feature_row_sha256 = excluded.feature_row_sha256
        """,
        [
            str(record["event_id"]),
            str(record["provider"]),
            bool(record["live_mode"]),
            str(record["contract_id"]),
            str(record["timeframe"]),
            str(record["source_kind"]),
            str(record["feature_version"]),
            str(record["root_symbol"]),
            int(record["bar_135m_time_utc"]),
            int(record["bar_135m_close_utc"]),
            int(record["decision_time_utc"]),
            int(record["source_available_at_utc"]),
            record.get("mgc_source_available_at_utc"),
            int(record["processing_delay_sec"]),
            record.get("order_eligible_utc"),
            str(record["eligibility_status"]),
            str(record["eligibility_reason"]),
            int(record["required_support_buckets"]),
            int(record["observed_valid_support_buckets"]),
            bool(record["support_complete"]),
            str(record["mgc_join_status"]),
            record.get("mgc_source_bar_close_utc"),
            str(record["zone_id"]),
            str(record["zone_kind"]),
            int(record["zone_activated_at_close_utc"]),
            record.get("zone_invalidated_at_close_utc"),
            float(record["zone_bot"]),
            float(record["zone_mid"]),
            float(record["zone_top"]),
            float(record["zone_width_ticks"]),
            str(record["case_type"]),
            str(record["trade_direction"]),
            str(record["ny_session_bucket"]),
            str(record["session_bucket_version"]),
            float(record["bar_open"]),
            float(record["bar_high"]),
            float(record["bar_low"]),
            float(record["bar_close"]),
            float(record["bar_volume"]),
            float(record["sweep_depth_ticks"]),
            float(record["wick_ratio"]),
            float(record["body_ratio"]),
            record.get("tm_135m_value"),
            record.get("tm_135m_dir"),
            record.get("tm_135m_dist_ticks"),
            record.get("tm_135m_bars_since_flip"),
            record.get("cci_135m"),
            record.get("atr_135m"),
            record.get("vol_ratio_135m"),
            record.get("bar_135m_dir"),
            record.get("tm_45m_dir"),
            record.get("atr_45m"),
            record.get("bar_45m_dir"),
            record.get("source_45m_bar_close_utc"),
            record.get("tm_15m_dir"),
            record.get("atr_15m"),
            record.get("bar_15m_dir"),
            record.get("source_15m_bar_close_utc"),
            record.get("tm_405m_dir"),
            record.get("atr_405m"),
            record.get("bar_405m_dir"),
            record.get("source_405m_bar_close_utc"),
            record.get("mgc_tm_135m_dir"),
            record.get("mgc_bar_45m_dir"),
            record.get("mgc_tm_aligned"),
            record.get("bar45_aligned"),
            str(record["features_json"]),
            str(record["feature_row_sha256"]),
            int(record["created_at_utc"]),
        ],
    )


def list_causal_signal_features(
    conn: duckdb.DuckDBPyConnection,
    *,
    root_symbol: str | None = None,
    eligibility_status: str | None = None,
) -> list[dict[str, Any]]:
    """Return ordered rows from ``causal_signal_features`` with optional filters."""
    clauses: list[str] = []
    params: list[Any] = []
    if root_symbol is not None:
        clauses.append("root_symbol = ?")
        params.append(root_symbol.strip().upper())
    if eligibility_status is not None:
        clauses.append("eligibility_status = ?")
        params.append(eligibility_status.strip().upper())
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = conn.execute(
        f"""
        SELECT event_id, provider, live_mode, contract_id, timeframe, source_kind,
               feature_version, root_symbol,
               bar_135m_time_utc, bar_135m_close_utc, decision_time_utc,
               source_available_at_utc, mgc_source_available_at_utc,
               processing_delay_sec, order_eligible_utc,
               eligibility_status, eligibility_reason,
               required_support_buckets, observed_valid_support_buckets, support_complete,
               mgc_join_status, mgc_source_bar_close_utc,
               zone_id, zone_kind, zone_activated_at_close_utc, zone_invalidated_at_close_utc,
               zone_bot, zone_mid, zone_top, zone_width_ticks,
               case_type, trade_direction, ny_session_bucket, session_bucket_version,
               bar_open, bar_high, bar_low, bar_close, bar_volume,
               sweep_depth_ticks, wick_ratio, body_ratio,
               tm_135m_value, tm_135m_dir, tm_135m_dist_ticks, tm_135m_bars_since_flip,
               cci_135m, atr_135m, vol_ratio_135m, bar_135m_dir,
               tm_45m_dir, atr_45m, bar_45m_dir, source_45m_bar_close_utc,
               tm_15m_dir, atr_15m, bar_15m_dir, source_15m_bar_close_utc,
               tm_405m_dir, atr_405m, bar_405m_dir, source_405m_bar_close_utc,
               mgc_tm_135m_dir, mgc_bar_45m_dir, mgc_tm_aligned, bar45_aligned,
               features_json, feature_row_sha256, created_at_utc
        FROM causal_signal_features
        {where_sql}
        ORDER BY bar_135m_close_utc, root_symbol, event_id
        """,
        params,
    ).fetchall()
    columns = (
        "event_id",
        "provider",
        "live_mode",
        "contract_id",
        "timeframe",
        "source_kind",
        "feature_version",
        "root_symbol",
        "bar_135m_time_utc",
        "bar_135m_close_utc",
        "decision_time_utc",
        "source_available_at_utc",
        "mgc_source_available_at_utc",
        "processing_delay_sec",
        "order_eligible_utc",
        "eligibility_status",
        "eligibility_reason",
        "required_support_buckets",
        "observed_valid_support_buckets",
        "support_complete",
        "mgc_join_status",
        "mgc_source_bar_close_utc",
        "zone_id",
        "zone_kind",
        "zone_activated_at_close_utc",
        "zone_invalidated_at_close_utc",
        "zone_bot",
        "zone_mid",
        "zone_top",
        "zone_width_ticks",
        "case_type",
        "trade_direction",
        "ny_session_bucket",
        "session_bucket_version",
        "bar_open",
        "bar_high",
        "bar_low",
        "bar_close",
        "bar_volume",
        "sweep_depth_ticks",
        "wick_ratio",
        "body_ratio",
        "tm_135m_value",
        "tm_135m_dir",
        "tm_135m_dist_ticks",
        "tm_135m_bars_since_flip",
        "cci_135m",
        "atr_135m",
        "vol_ratio_135m",
        "bar_135m_dir",
        "tm_45m_dir",
        "atr_45m",
        "bar_45m_dir",
        "source_45m_bar_close_utc",
        "tm_15m_dir",
        "atr_15m",
        "bar_15m_dir",
        "source_15m_bar_close_utc",
        "tm_405m_dir",
        "atr_405m",
        "bar_405m_dir",
        "source_405m_bar_close_utc",
        "mgc_tm_135m_dir",
        "mgc_bar_45m_dir",
        "mgc_tm_aligned",
        "bar45_aligned",
        "features_json",
        "feature_row_sha256",
        "created_at_utc",
    )
    return [dict(zip(columns, r, strict=True)) for r in rows]


def project_account_cost_profile_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    """Idempotently project one WP3B account cost profile into ``account_cost_profiles``."""
    conn.execute(
        """
        INSERT INTO account_cost_profiles (
            profile_id, program_name, starting_balance, dll_enabled, dll_dollars,
            mll_dollars, account_max_contracts, account_official_close_et,
            account_liquidation_start_et, operational_buffer_sec, risk_budget_dollars,
            entry_slip_ticks, stop_slip_ticks, liquidation_slip_ticks,
            fees_json, profile_sha256, created_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (profile_id) DO UPDATE SET
            program_name = excluded.program_name,
            starting_balance = excluded.starting_balance,
            dll_enabled = excluded.dll_enabled,
            dll_dollars = excluded.dll_dollars,
            mll_dollars = excluded.mll_dollars,
            account_max_contracts = excluded.account_max_contracts,
            account_official_close_et = excluded.account_official_close_et,
            account_liquidation_start_et = excluded.account_liquidation_start_et,
            operational_buffer_sec = excluded.operational_buffer_sec,
            risk_budget_dollars = excluded.risk_budget_dollars,
            entry_slip_ticks = excluded.entry_slip_ticks,
            stop_slip_ticks = excluded.stop_slip_ticks,
            liquidation_slip_ticks = excluded.liquidation_slip_ticks,
            fees_json = excluded.fees_json,
            profile_sha256 = excluded.profile_sha256
        """,
        [
            str(record["profile_id"]),
            str(record["program_name"]),
            float(record["starting_balance"]),
            bool(record["dll_enabled"]),
            float(record["dll_dollars"]),
            float(record["mll_dollars"]),
            int(record["account_max_contracts"]),
            str(record["account_official_close_et"]),
            str(record["account_liquidation_start_et"]),
            int(record["operational_buffer_sec"]),
            float(record["risk_budget_dollars"]),
            int(record["entry_slip_ticks"]),
            int(record["stop_slip_ticks"]),
            int(record["liquidation_slip_ticks"]),
            str(record["fees_json"]),
            str(record["profile_sha256"]),
            int(record["created_at_utc"]),
        ],
    )


def list_account_cost_profiles(conn: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT profile_id, program_name, starting_balance, dll_enabled, dll_dollars,
               mll_dollars, account_max_contracts, account_official_close_et,
               account_liquidation_start_et, operational_buffer_sec, risk_budget_dollars,
               entry_slip_ticks, stop_slip_ticks, liquidation_slip_ticks,
               fees_json, profile_sha256, created_at_utc
        FROM account_cost_profiles
        ORDER BY profile_id
        """
    ).fetchall()
    cols = (
        "profile_id",
        "program_name",
        "starting_balance",
        "dll_enabled",
        "dll_dollars",
        "mll_dollars",
        "account_max_contracts",
        "account_official_close_et",
        "account_liquidation_start_et",
        "operational_buffer_sec",
        "risk_budget_dollars",
        "entry_slip_ticks",
        "stop_slip_ticks",
        "liquidation_slip_ticks",
        "fees_json",
        "profile_sha256",
        "created_at_utc",
    )
    return [dict(zip(cols, r, strict=True)) for r in rows]


def project_campaign_manifest_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO campaign_manifests (
            campaign_id, profile_id, policy_ids_json, data_generation_id,
            manifest_sha256, status, created_at_utc, notes
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (campaign_id) DO UPDATE SET
            status = excluded.status,
            notes = excluded.notes
        """,
        [
            str(record["campaign_id"]),
            str(record["profile_id"]),
            str(record["policy_ids_json"]),
            str(record["data_generation_id"]),
            str(record["manifest_sha256"]),
            str(record["status"]),
            int(record["created_at_utc"]),
            str(record["notes"]),
        ],
    )


def project_action_outcome_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO action_outcomes (
            campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
            profile_id, provider, live_mode, contract_id, timeframe, source_kind,
            root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
            decision_time_utc, order_eligible_utc, processing_delay_sec, effective_flatten_utc,
            entry_bar_utc, exit_bar_utc,
            sizing_ref_price, modeled_entry_fill, modeled_sl_price, sl_ticks,
            modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
            initial_modeled_risk_dollars, actual_open, actual_entry_fill, actual_sl_price,
            actual_fill_to_stop_ticks, tp_ticks, tp_price, exit_fill,
            actual_entry_to_stop_risk_dollars, entry_gap_risk_delta_dollars,
            stop_gap_overrun_dollars, gross_pnl_dollars, commission_dollars,
            net_pnl_dollars, net_r_deployed, opportunity_budget_return,
            outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc,
            source_generation_id, resolved_generation_id, window_tag, outcome_available_at_utc
        )
        VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?
        )
        ON CONFLICT (campaign_id, run_id, event_id, policy_id, entry_timeframe, rr_target)
        DO UPDATE SET
            entry_bar_utc = excluded.entry_bar_utc,
            exit_bar_utc = excluded.exit_bar_utc,
            actual_open = excluded.actual_open,
            actual_entry_fill = excluded.actual_entry_fill,
            actual_sl_price = excluded.actual_sl_price,
            actual_fill_to_stop_ticks = excluded.actual_fill_to_stop_ticks,
            tp_ticks = excluded.tp_ticks,
            tp_price = excluded.tp_price,
            exit_fill = excluded.exit_fill,
            actual_entry_to_stop_risk_dollars = excluded.actual_entry_to_stop_risk_dollars,
            entry_gap_risk_delta_dollars = excluded.entry_gap_risk_delta_dollars,
            stop_gap_overrun_dollars = excluded.stop_gap_overrun_dollars,
            gross_pnl_dollars = excluded.gross_pnl_dollars,
            commission_dollars = excluded.commission_dollars,
            net_pnl_dollars = excluded.net_pnl_dollars,
            net_r_deployed = excluded.net_r_deployed,
            opportunity_budget_return = excluded.opportunity_budget_return,
            outcome_status = excluded.outcome_status,
            exit_reason = excluded.exit_reason,
            ambiguous_1m_bar = excluded.ambiguous_1m_bar,
            outcome_available_at_utc = excluded.outcome_available_at_utc,
            resolved_generation_id = excluded.resolved_generation_id
        WHERE action_outcomes.outcome_status = 'DATA_UNRESOLVED'
          AND action_outcomes.exit_reason = 'PENDING_HORIZON_INCOMPLETE'
          AND action_outcomes.resolved_generation_id IS NULL
        """,
        [
            str(record["campaign_id"]),
            str(record["run_id"]),
            str(record["opportunity_id"]),
            str(record["event_id"]),
            str(record["policy_id"]),
            str(record["policy_spec_sha256"]),
            str(record["profile_id"]),
            str(record["provider"]),
            bool(record["live_mode"]),
            str(record["contract_id"]),
            str(record["timeframe"]),
            str(record["source_kind"]),
            str(record["root_symbol"]),
            str(record["entry_timeframe"]),
            float(record["rr_target"]),
            str(record["trade_direction"]),
            str(record["anchor_policy"]),
            int(record["decision_time_utc"]),
            int(record["order_eligible_utc"]),
            int(record["processing_delay_sec"]),
            int(record["effective_flatten_utc"]),
            record.get("entry_bar_utc"),
            record.get("exit_bar_utc"),
            float(record["sizing_ref_price"]),
            float(record["modeled_entry_fill"]),
            float(record["modeled_sl_price"]),
            int(record["sl_ticks"]),
            int(record["modeled_fill_to_stop_ticks"]),
            float(record["one_c_modeled_risk_dollars"]),
            int(record["qty"]),
            float(record["initial_modeled_risk_dollars"]),
            record.get("actual_open"),
            record.get("actual_entry_fill"),
            record.get("actual_sl_price"),
            record.get("actual_fill_to_stop_ticks"),
            record.get("tp_ticks"),
            record.get("tp_price"),
            record.get("exit_fill"),
            record.get("actual_entry_to_stop_risk_dollars"),
            record.get("entry_gap_risk_delta_dollars"),
            record.get("stop_gap_overrun_dollars"),
            record.get("gross_pnl_dollars"),
            record.get("commission_dollars"),
            record.get("net_pnl_dollars"),
            record.get("net_r_deployed"),
            record.get("opportunity_budget_return"),
            str(record["outcome_status"]),
            str(record["exit_reason"]),
            bool(record["ambiguous_1m_bar"]),
            int(record["created_at_utc"]),
            record.get("source_generation_id"),
            record.get("resolved_generation_id"),
            record.get("window_tag"),
            record.get("outcome_available_at_utc"),
        ],
    )


def project_portfolio_run_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO portfolio_runs (
            run_id, campaign_id, policy_id, policy_spec_sha256, profile_id,
            processing_delay_sec, offered_count, pre_filtered_count,
            arbitration_rejected_count, filled_count, dll_breach_count,
            mll_blown, starting_balance, ending_balance, total_net_pnl_dollars,
            funnel_json, created_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id) DO UPDATE SET
            ending_balance = excluded.ending_balance,
            total_net_pnl_dollars = excluded.total_net_pnl_dollars,
            funnel_json = excluded.funnel_json
        """,
        [
            str(record["run_id"]),
            str(record["campaign_id"]),
            str(record["policy_id"]),
            str(record["policy_spec_sha256"]),
            str(record["profile_id"]),
            int(record["processing_delay_sec"]),
            int(record["offered_count"]),
            int(record["pre_filtered_count"]),
            int(record["arbitration_rejected_count"]),
            int(record["filled_count"]),
            int(record["dll_breach_count"]),
            bool(record["mll_blown"]),
            float(record["starting_balance"]),
            float(record["ending_balance"]),
            float(record["total_net_pnl_dollars"]),
            str(record["funnel_json"]),
            int(record["created_at_utc"]),
        ],
    )


def project_equity_ledger_row_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO account_equity_ledger (
            run_id, campaign_id, bar_time_utc, session_date, closed_balance,
            closed_session_realized_pnl, open_trade_worst_adverse_pnl_net,
            intraday_session_equity_pnl, intraday_equity_balance,
            eod_hwm_balance, mll_floor_balance, dll_breached, mll_blown,
            ambiguous_account_limit_bar, event_note
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, bar_time_utc) DO UPDATE SET
            intraday_equity_balance = excluded.intraday_equity_balance,
            dll_breached = excluded.dll_breached,
            mll_blown = excluded.mll_blown,
            event_note = excluded.event_note
        """,
        [
            str(record["run_id"]),
            str(record["campaign_id"]),
            int(record["bar_time_utc"]),
            str(record["session_date"]),
            float(record["closed_balance"]),
            float(record["closed_session_realized_pnl"]),
            float(record["open_trade_worst_adverse_pnl_net"]),
            float(record["intraday_session_equity_pnl"]),
            float(record["intraday_equity_balance"]),
            float(record["eod_hwm_balance"]),
            float(record["mll_floor_balance"]),
            bool(record["dll_breached"]),
            bool(record["mll_blown"]),
            bool(record["ambiguous_account_limit_bar"]),
            str(record["event_note"]),
        ],
    )


def project_journal_entry_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO live_execution_journal (
            journal_id, campaign_id, opportunity_id, strategy_id, symbol,
            entry_bar_utc, actual_fill_price, actual_qty, match_status,
            matched_event_id, candidate_count, notes, recorded_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (journal_id) DO UPDATE SET
            match_status = excluded.match_status,
            matched_event_id = excluded.matched_event_id,
            candidate_count = excluded.candidate_count,
            notes = excluded.notes
        """,
        [
            str(record["journal_id"]),
            str(record["campaign_id"]),
            str(record["opportunity_id"]),
            str(record["strategy_id"]),
            str(record["symbol"]),
            int(record["entry_bar_utc"]),
            record.get("actual_fill_price"),
            record.get("actual_qty"),
            str(record["match_status"]),
            record.get("matched_event_id"),
            int(record["candidate_count"]),
            str(record["notes"]),
            int(record["recorded_at_utc"]),
        ],
    )


def project_evaluation_campaign_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO evaluation_campaigns (
            campaign_id, campaign_name, status, profile_id, data_manifest_sha256,
            schema_version, champion_policy_id, champion_policy_sha256,
            challenger_policy_ids_json, excluded_windows_json,
            eligibility_policy_json, eligibility_policy_sha256,
            wr_representation, retention_denominator_selector,
            paired_block_unit_selector, mandatory_completeness_check,
            policy_complete, frozen_at_utc, created_at_utc,
            root_symbols_json, activated_at_utc, campaign_end_utc,
            provider, live_mode, source_kind, archive_timeframe
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (campaign_id) DO UPDATE SET
            status = excluded.status,
            policy_complete = excluded.policy_complete,
            frozen_at_utc = excluded.frozen_at_utc,
            root_symbols_json = COALESCE(excluded.root_symbols_json, evaluation_campaigns.root_symbols_json),
            activated_at_utc = COALESCE(excluded.activated_at_utc, evaluation_campaigns.activated_at_utc),
            campaign_end_utc = excluded.campaign_end_utc,
            provider = COALESCE(excluded.provider, evaluation_campaigns.provider),
            live_mode = COALESCE(excluded.live_mode, evaluation_campaigns.live_mode),
            source_kind = COALESCE(excluded.source_kind, evaluation_campaigns.source_kind),
            archive_timeframe = COALESCE(excluded.archive_timeframe, evaluation_campaigns.archive_timeframe)
        """,
        [
            str(record["campaign_id"]),
            str(record["campaign_name"]),
            str(record["status"]),
            str(record["profile_id"]),
            str(record["data_manifest_sha256"]),
            str(record["schema_version"]),
            str(record["champion_policy_id"]),
            str(record["champion_policy_sha256"]),
            str(record["challenger_policy_ids_json"]),
            str(record["excluded_windows_json"]),
            str(record["eligibility_policy_json"]),
            str(record["eligibility_policy_sha256"]),
            record.get("wr_representation"),
            record.get("retention_denominator_selector"),
            record.get("paired_block_unit_selector"),
            bool(record["mandatory_completeness_check"]),
            bool(record["policy_complete"]),
            record.get("frozen_at_utc"),
            int(record["created_at_utc"]),
            record.get("root_symbols_json"),
            record.get("activated_at_utc"),
            record.get("campaign_end_utc"),
            record.get("provider"),
            record.get("live_mode"),
            record.get("source_kind"),
            record.get("archive_timeframe"),
        ],
    )


def project_trial_ledger_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO trial_ledger (
            trial_id, campaign_id, trial_seq, policy_id, policy_spec_sha256,
            look_type, status, n_groups, metrics_json, recorded_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (trial_id) DO NOTHING
        """,
        [
            str(record["trial_id"]),
            str(record["campaign_id"]),
            int(record["trial_seq"]),
            str(record["policy_id"]),
            str(record["policy_spec_sha256"]),
            str(record["look_type"]),
            str(record["status"]),
            int(record["n_groups"]),
            str(record["metrics_json"]),
            int(record["recorded_at_utc"]),
        ],
    )


def project_strategy_registry_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO strategy_registry (
            registry_entry_id, campaign_id, policy_id, policy_spec_sha256,
            schema_version, profile_id, profile_sha256, data_manifest_sha256,
            campaign_policy_sha256, state, approval_bundle_sha256, approved_by,
            transition_reason, transition_history_json, updated_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (registry_entry_id) DO UPDATE SET
            state = excluded.state,
            approval_bundle_sha256 = excluded.approval_bundle_sha256,
            approved_by = excluded.approved_by,
            transition_reason = excluded.transition_reason,
            transition_history_json = excluded.transition_history_json,
            updated_at_utc = excluded.updated_at_utc
        """,
        [
            str(record["registry_entry_id"]),
            str(record["campaign_id"]),
            str(record["policy_id"]),
            str(record["policy_spec_sha256"]),
            str(record["schema_version"]),
            str(record["profile_id"]),
            str(record["profile_sha256"]),
            str(record["data_manifest_sha256"]),
            str(record["campaign_policy_sha256"]),
            str(record["state"]),
            record.get("approval_bundle_sha256"),
            record.get("approved_by"),
            str(record["transition_reason"]),
            str(record["transition_history_json"]),
            int(record["updated_at_utc"]),
        ],
    )


def project_evaluation_run_to_catalog(
    conn: duckdb.DuckDBPyConnection,
    record: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO evaluation_runs (
            eval_run_id, campaign_id, run_kind, champion_policy_id,
            challenger_policy_id, outcome_status, n_groups, pbo_value,
            pbo_status, psi_value, psi_status, summary_json, created_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (eval_run_id) DO UPDATE SET
            outcome_status = excluded.outcome_status,
            summary_json = excluded.summary_json
        """,
        [
            str(record["eval_run_id"]),
            str(record["campaign_id"]),
            str(record["run_kind"]),
            str(record["champion_policy_id"]),
            record.get("challenger_policy_id"),
            str(record["outcome_status"]),
            int(record["n_groups"]),
            record.get("pbo_value"),
            str(record["pbo_status"]),
            record.get("psi_value"),
            str(record["psi_status"]),
            str(record["summary_json"]),
            int(record["created_at_utc"]),
        ],
    )


def rebuild_catalog_from_manifests(
    config: ArchiveConfig,
    manifest_entries: Iterable[tuple[dict[str, Any], str, str]],
    *,
    active_generation_id: str | None,
    run_records: Iterable[dict[str, Any]] = (),
    finalization_records: Iterable[dict[str, Any]] = (),
    calendar_events: Iterable[dict[str, Any]] = (),
    rollover_records: Iterable[dict[str, Any]] = (),
    policy_definitions: Iterable[dict[str, Any]] = (),
    causal_features: Iterable[dict[str, Any]] = (),
    account_cost_profiles: Iterable[dict[str, Any]] = (),
    campaign_manifests: Iterable[dict[str, Any]] = (),
    action_outcomes: Iterable[dict[str, Any]] = (),
    portfolio_runs: Iterable[dict[str, Any]] = (),
    equity_ledger_rows: Iterable[dict[str, Any]] = (),
    journal_entries: Iterable[dict[str, Any]] = (),
    evaluation_campaigns: Iterable[dict[str, Any]] = (),
    trial_ledger_entries: Iterable[dict[str, Any]] = (),
    strategy_registry_entries: Iterable[dict[str, Any]] = (),
    evaluation_runs: Iterable[dict[str, Any]] = (),
) -> None:
    """Rebuild ``warehouse.duckdb`` purely from committed manifests, finalizations, WP2B/WP3A/WP3B/WP5A records, and ``CURRENT.json``."""
    config.catalog_dir.mkdir(parents=True, exist_ok=True)
    tmp_db = config.catalog_dir / f"warehouse.duckdb.rebuild.{os.getpid()}.tmp"
    tmp_wal = tmp_db.with_suffix(".tmp.wal")
    for p in (tmp_db, tmp_wal):
        if p.exists():
            p.unlink()

    conn = open_catalog(
        tmp_db,
        read_only=False,
        memory_limit=config.duckdb_memory_limit,
        threads=config.duckdb_threads,
    )
    try:
        conn.execute("BEGIN TRANSACTION")
        ensure_archive_schema(conn)
        seed_contract_lifecycle(conn)
        runs_by_gen: dict[str, dict[str, Any]] = {}
        for rec in run_records:
            gid = rec.get("generation_id")
            if isinstance(gid, str):
                runs_by_gen[gid] = rec
        for manifest, manifest_sha, rel_path in manifest_entries:
            gid = str(manifest["generation_id"])
            project_manifest_to_catalog(
                conn,
                manifest,
                manifest_sha256=manifest_sha,
                manifest_rel_path=rel_path,
                active_generation_id=active_generation_id,
                run_record=runs_by_gen.get(gid),
            )
        for fin in finalization_records:
            project_finalization_to_catalog(conn, fin)
        for ev in calendar_events:
            project_calendar_event_to_catalog(conn, ev)
        for roll in rollover_records:
            project_rollover_to_catalog(conn, roll)
        for policy in policy_definitions:
            project_policy_definition_to_catalog(conn, policy)
        for feat in causal_features:
            project_causal_feature_to_catalog(conn, feat)
        for prof in account_cost_profiles:
            project_account_cost_profile_to_catalog(conn, prof)
        for camp in campaign_manifests:
            project_campaign_manifest_to_catalog(conn, camp)
        for outcome in action_outcomes:
            project_action_outcome_to_catalog(conn, outcome)
        for prun in portfolio_runs:
            project_portfolio_run_to_catalog(conn, prun)
        for lrow in equity_ledger_rows:
            project_equity_ledger_row_to_catalog(conn, lrow)
        for jrow in journal_entries:
            project_journal_entry_to_catalog(conn, jrow)
        for ec in evaluation_campaigns:
            project_evaluation_campaign_to_catalog(conn, ec)
        for tl in trial_ledger_entries:
            project_trial_ledger_to_catalog(conn, tl)
        for sr in strategy_registry_entries:
            project_strategy_registry_to_catalog(conn, sr)
        for er in evaluation_runs:
            project_evaluation_run_to_catalog(conn, er)
        if active_generation_id is not None:
            conn.execute(
                "UPDATE archive_datasets SET active_generation_id = ?",
                [active_generation_id],
            )
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except duckdb.Error:
            pass
        conn.close()
        if tmp_db.exists():
            tmp_db.unlink()
        raise
    conn.close()

    wal_path = config.duckdb_path.with_name(f"{config.duckdb_path.name}.wal")
    if wal_path.exists():
        wal_path.unlink()
    os.replace(tmp_db, config.duckdb_path)
