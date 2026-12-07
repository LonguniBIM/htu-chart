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

ARCHIVE_TABLES: tuple[str, ...] = WP1_ARCHIVE_TABLES + WP2B_TABLES

ALLOWED_SCHEMA_TABLE_SETS: tuple[tuple[str, ...], ...] = (
    tuple(sorted(WP1_ARCHIVE_TABLES)),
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


def ensure_archive_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the 9 archive-only DuckDB tables if absent."""
    for ddl in _DDL_STATEMENTS:
        conn.execute(ddl)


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


def rebuild_catalog_from_manifests(
    config: ArchiveConfig,
    manifest_entries: Iterable[tuple[dict[str, Any], str, str]],
    *,
    active_generation_id: str | None,
    run_records: Iterable[dict[str, Any]] = (),
    finalization_records: Iterable[dict[str, Any]] = (),
    calendar_events: Iterable[dict[str, Any]] = (),
    rollover_records: Iterable[dict[str, Any]] = (),
) -> None:
    """Rebuild ``warehouse.duckdb`` purely from committed manifests, finalizations, WP2B records, and ``CURRENT.json``."""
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
