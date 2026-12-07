"""WP3B Unambiguous Live Execution Journal Matching (F15, SPEC §6.4)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_journal_entry_to_catalog,
)
from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json
from research.sim.engine import ActionOutcomeRecord


@dataclass(frozen=True)
class ManualJournalInput:
    """Manual live execution journal record to reconcile against simulated shadow outcomes."""

    journal_id: str
    campaign_id: str
    opportunity_id: str
    strategy_id: str
    symbol: str
    entry_bar_utc: int
    actual_fill_price: float | None = None
    actual_qty: int | None = None
    notes: str = ""


@dataclass(frozen=True)
class JournalMatchRecord:
    """Reconciled journal row with explicit UNRESOLVED_MATCH on ambiguous identity."""

    journal_id: str
    campaign_id: str
    opportunity_id: str
    strategy_id: str
    symbol: str
    entry_bar_utc: int
    actual_fill_price: float | None
    actual_qty: int | None
    match_status: str
    matched_event_id: str | None
    candidate_count: int
    notes: str
    recorded_at_utc: int

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "journal_id": self.journal_id,
            "campaign_id": self.campaign_id,
            "opportunity_id": self.opportunity_id,
            "strategy_id": self.strategy_id,
            "symbol": self.symbol,
            "entry_bar_utc": self.entry_bar_utc,
            "actual_fill_price": self.actual_fill_price,
            "actual_qty": self.actual_qty,
            "match_status": self.match_status,
            "matched_event_id": self.matched_event_id,
            "candidate_count": self.candidate_count,
            "notes": self.notes,
            "recorded_at_utc": self.recorded_at_utc,
        }


def match_manual_journal_entry(
    entry: ManualJournalInput,
    outcomes: Sequence[ActionOutcomeRecord],
    *,
    now_utc: int | None = None,
) -> JournalMatchRecord:
    """Match manual journal entry strictly by (campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc).

    Emits ``UNRESOLVED_MATCH`` whenever > 1 outcome shares the key (never guesses).
    """
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    sym_up = entry.symbol.strip().upper()
    matches = [
        o
        for o in outcomes
        if o.campaign_id == entry.campaign_id
        and o.opportunity_id == entry.opportunity_id
        and o.policy_id == entry.strategy_id
        and o.root_symbol.strip().upper() == sym_up
        and o.entry_bar_utc == entry.entry_bar_utc
    ]

    if len(matches) == 1:
        status = "MATCHED"
        matched_event_id: str | None = matches[0].event_id
        notes = entry.notes or "Exact unambiguous 5-tuple match"
    elif len(matches) == 0:
        status = "UNMATCHED"
        matched_event_id = None
        notes = entry.notes or "No outcome matched 5-tuple identity"
    else:
        status = "UNRESOLVED_MATCH"
        matched_event_id = None
        notes = (
            f"UNRESOLVED_MATCH: {len(matches)} outcomes share "
            f"({entry.campaign_id}, {entry.opportunity_id}, {entry.strategy_id}, {sym_up}, {entry.entry_bar_utc})"
        )

    return JournalMatchRecord(
        journal_id=entry.journal_id,
        campaign_id=entry.campaign_id,
        opportunity_id=entry.opportunity_id,
        strategy_id=entry.strategy_id,
        symbol=sym_up,
        entry_bar_utc=int(entry.entry_bar_utc),
        actual_fill_price=entry.actual_fill_price,
        actual_qty=entry.actual_qty,
        match_status=status,
        matched_event_id=matched_event_id,
        candidate_count=len(matches),
        notes=notes,
        recorded_at_utc=ts,
    )


def persist_journal_entries(
    config: ArchiveConfig,
    entries: Sequence[JournalMatchRecord],
    *,
    batch_id: str,
) -> Path:
    """Persist reconciled live_execution_journal rows atomically to disk and DuckDB."""
    safe_batch = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in batch_id.strip())
    dicts = [e.to_catalog_dict() for e in entries]
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.sim_dir.mkdir(parents=True, exist_ok=True)
        out_path = config.sim_dir / f"journal_{safe_batch}.json"
        _atomic_write_json(
            out_path,
            {
                "schema_version": "bt7h.sim.journal.v1",
                "journal_entries": dicts,
            },
        )
        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            for row in dicts:
                project_journal_entry_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()
    return out_path
