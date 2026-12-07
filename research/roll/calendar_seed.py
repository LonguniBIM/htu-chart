"""Deterministic CME Globex calendar, contract lifecycle milestones, and dated provider observations (WP2B, R3, F07)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_calendar_event_to_catalog,
    seed_contract_lifecycle,
)
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json

ensure_backend_engine_on_path()

from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    NY_TZ,
    get_session_schedule,
)

DATED_PROVIDER_OBSERVATION_DATE = "2026-12-04"
DATED_PROVIDER_SOURCE_TAG = "topstepx_dated_observation_2026_12_04"

SUPPORTED_ROOTS: tuple[str, ...] = ("MES", "MNQ", "MYM", "MGC")


@dataclass(frozen=True)
class CalendarEvent:
    """Single immutable row in the WP2B ``calendar_events`` DuckDB table."""

    event_id: str
    root_symbol: str
    contract_id: str | None
    event_type: str
    event_date: str
    event_utc: int | None
    early_close_et: str | None
    is_full_close: bool
    observation_date: str | None
    is_universal_guarantee: bool
    source_tag: str
    notes: str
    updated_at_utc: int

    def to_record(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class CalendarSeedResult:
    """Outcome of seeding ``calendar_events`` to warehouse JSON and DuckDB catalog."""

    events_seeded: int
    years: tuple[int, ...]
    seed_path: Path
    updated_at_utc: int


def _third_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    offset = (4 - first.weekday()) % 7  # 4 = Friday
    return first + timedelta(days=offset + 14)


def _et_to_utc_seconds(d: date, t: time) -> int:
    return int(datetime(d.year, d.month, d.day, t.hour, t.minute, t.second, tzinfo=NY_TZ).timestamp())


def _build_exchange_holiday_events(
    years: Sequence[int],
    *,
    roots: Sequence[str],
    updated_at_utc: int,
) -> list[CalendarEvent]:
    events: list[CalendarEvent] = []
    for year in sorted({int(y) for y in years}):
        cursor = date(year, 1, 1)
        end_date = date(year, 12, 31)
        while cursor <= end_date:
            if cursor.weekday() < 5:
                for root in roots:
                    sched = get_session_schedule(cursor, root_symbol=root)
                    if not sched.is_holiday and not sched.is_early_close:
                        continue
                    is_full = sched.close_utc is None
                    event_type = (
                        "EXCHANGE_HOLIDAY_FULL_CLOSE" if is_full else "EXCHANGE_EARLY_CLOSE"
                    )
                    early_str: str | None = None
                    if not is_full and sched.close_utc is not None:
                        close_et = datetime.fromtimestamp(sched.close_utc, tz=NY_TZ)
                        early_str = close_et.strftime("%H:%M")
                    ev_id = f"cme:{root}:{cursor.isoformat()}:{event_type.lower()}"
                    events.append(
                        CalendarEvent(
                            event_id=ev_id,
                            root_symbol=root,
                            contract_id=None,
                            event_type=event_type,
                            event_date=cursor.isoformat(),
                            event_utc=sched.close_utc,
                            early_close_et=early_str,
                            is_full_close=is_full,
                            observation_date=None,
                            is_universal_guarantee=True,
                            source_tag="cme_globex_calendar",
                            notes=sched.holiday_name or event_type,
                            updated_at_utc=updated_at_utc,
                        )
                    )
            cursor += timedelta(days=1)
    return events


def _build_contract_milestone_events(*, updated_at_utc: int) -> list[CalendarEvent]:
    """Build sourced Z26/H27 equity index and G27/J27 COMEX MGC lifecycle milestones."""
    events: list[CalendarEvent] = []

    # Quarterly equity index contracts: Z26 (Dec 2026) and H27 (Mar 2027)
    equity_contracts: tuple[tuple[str, str, date, date, date], ...] = (
        ("Z26", "2026-12", date(2026, 12, 10), date(2026, 12, 14), _third_friday(2026, 12)),
        ("H27", "2027-03", date(2027, 3, 11), date(2027, 3, 15), _third_friday(2027, 3)),
    )
    for root in ("MES", "MNQ", "MYM"):
        for code, _, freeze_d, roll_d, exp_d in equity_contracts:
            cid = f"CON.F.US.{root}.{code}"
            events.extend(
                [
                    CalendarEvent(
                        event_id=f"lifecycle:{cid}:freeze_target",
                        root_symbol=root,
                        contract_id=cid,
                        event_type="FREEZE_TARGET",
                        event_date=freeze_d.isoformat(),
                        event_utc=int(datetime(freeze_d.year, freeze_d.month, freeze_d.day, tzinfo=UTC).timestamp()),
                        early_close_et=None,
                        is_full_close=False,
                        observation_date=None,
                        is_universal_guarantee=False,
                        source_tag="bt7h_preservation_policy",
                        notes=f"Conservative pre-roll preservation target for {cid}",
                        updated_at_utc=updated_at_utc,
                    ),
                    CalendarEvent(
                        event_id=f"lifecycle:{cid}:exchange_roll_date",
                        root_symbol=root,
                        contract_id=cid,
                        event_type="EXCHANGE_ROLL_DATE",
                        event_date=roll_d.isoformat(),
                        event_utc=_et_to_utc_seconds(roll_d, time(9, 30)),
                        early_close_et=None,
                        is_full_close=False,
                        observation_date=None,
                        is_universal_guarantee=True,
                        source_tag="cme_equity_quarterly_rule",
                        notes=f"CME customary equity index roll Monday prior to {exp_d.isoformat()} expiry",
                        updated_at_utc=updated_at_utc,
                    ),
                    CalendarEvent(
                        event_id=f"lifecycle:{cid}:contract_expiration",
                        root_symbol=root,
                        contract_id=cid,
                        event_type="CONTRACT_EXPIRATION",
                        event_date=exp_d.isoformat(),
                        event_utc=_et_to_utc_seconds(exp_d, time(9, 30)),
                        early_close_et="09:30",
                        is_full_close=False,
                        observation_date=None,
                        is_universal_guarantee=True,
                        source_tag="cme_equity_quarterly_rule",
                        notes=f"CME equity index 09:30 ET third-Friday expiration for {cid}",
                        updated_at_utc=updated_at_utc,
                    ),
                ]
            )

    # COMEX Micro Gold: MGC.G27 (Feb 2027) and MGC.J27 (Apr 2027)
    # R3: FND is tracked separately and NEVER hardcoded as post-expiry completion.
    mgc_milestones: tuple[tuple[str, date, date, date], ...] = (
        ("CON.F.US.MGC.G27", date(2026, 12, 10), date(2027, 1, 29), date(2027, 2, 24)),
        ("CON.F.US.MGC.J27", date(2027, 3, 25), date(2027, 3, 31), date(2027, 4, 28)),
    )
    for cid, freeze_d, fnd_d, exp_d in mgc_milestones:
        events.extend(
            [
                CalendarEvent(
                    event_id=f"lifecycle:{cid}:freeze_target",
                    root_symbol="MGC",
                    contract_id=cid,
                    event_type="FREEZE_TARGET",
                    event_date=freeze_d.isoformat(),
                    event_utc=int(datetime(freeze_d.year, freeze_d.month, freeze_d.day, tzinfo=UTC).timestamp()),
                    early_close_et=None,
                    is_full_close=False,
                    observation_date=None,
                    is_universal_guarantee=False,
                    source_tag="bt7h_preservation_policy",
                    notes=f"Pre-roll preservation target for {cid}",
                    updated_at_utc=updated_at_utc,
                ),
                CalendarEvent(
                    event_id=f"lifecycle:{cid}:first_notice_date",
                    root_symbol="MGC",
                    contract_id=cid,
                    event_type="FIRST_NOTICE_DATE",
                    event_date=fnd_d.isoformat(),
                    event_utc=int(datetime(fnd_d.year, fnd_d.month, fnd_d.day, tzinfo=UTC).timestamp()),
                    early_close_et=None,
                    is_full_close=False,
                    observation_date=None,
                    is_universal_guarantee=True,
                    source_tag="comex_mgc_rule",
                    notes=f"COMEX First Notice Date for {cid}; distinct from terminal post-expiry completion (R3)",
                    updated_at_utc=updated_at_utc,
                ),
                CalendarEvent(
                    event_id=f"lifecycle:{cid}:contract_expiration",
                    root_symbol="MGC",
                    contract_id=cid,
                    event_type="CONTRACT_EXPIRATION",
                    event_date=exp_d.isoformat(),
                    event_utc=_et_to_utc_seconds(exp_d, time(17, 0)),
                    early_close_et=None,
                    is_full_close=False,
                    observation_date=None,
                    is_universal_guarantee=True,
                    source_tag="comex_mgc_rule",
                    notes=f"COMEX third-last business day expiration for {cid}",
                    updated_at_utc=updated_at_utc,
                ),
            ]
        )

    return events


def _build_dated_provider_observation_events(*, updated_at_utc: int) -> list[CalendarEvent]:
    """Tag TopstepX ~60-day retrieval horizon and search retirement as dated observations (R3)."""
    observed_contracts: tuple[tuple[str, str], ...] = (
        ("MES", "CON.F.US.MES.Z26"),
        ("MNQ", "CON.F.US.MNQ.Z26"),
        ("MYM", "CON.F.US.MYM.Z26"),
        ("MGC", "CON.F.US.MGC.G27"),
    )
    events: list[CalendarEvent] = []
    obs_utc = int(datetime(2026, 12, 4, tzinfo=UTC).timestamp())
    for root, cid in observed_contracts:
        events.append(
            CalendarEvent(
                event_id=f"provider_obs:{cid}:{DATED_PROVIDER_OBSERVATION_DATE}:60d_horizon",
                root_symbol=root,
                contract_id=cid,
                event_type="PROVIDER_OBSERVATION",
                event_date=DATED_PROVIDER_OBSERVATION_DATE,
                event_utc=obs_utc,
                early_close_et=None,
                is_full_close=False,
                observation_date=DATED_PROVIDER_OBSERVATION_DATE,
                is_universal_guarantee=False,
                source_tag=DATED_PROVIDER_SOURCE_TAG,
                notes=(
                    "Dated provider/account observation (2026-12-04): TopstepX rolling ~60-day "
                    "retrieval horizon and contract search retirement; NOT a universal provider guarantee."
                ),
                updated_at_utc=updated_at_utc,
            )
        )
    return events


def build_calendar_events(
    *,
    years: Sequence[int] = (2026, 2027),
    roots: Sequence[str] = SUPPORTED_ROOTS,
    now_utc: int | None = None,
) -> tuple[CalendarEvent, ...]:
    """Deterministically construct exchange holidays, lifecycle milestones, and dated provider observations."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    norm_roots = tuple(r.strip().upper() for r in roots)
    events: list[CalendarEvent] = []
    events.extend(_build_exchange_holiday_events(years, roots=norm_roots, updated_at_utc=ts))
    events.extend(_build_contract_milestone_events(updated_at_utc=ts))
    events.extend(_build_dated_provider_observation_events(updated_at_utc=ts))
    events.sort(key=lambda e: (e.event_date, e.root_symbol, e.event_type, e.event_id))
    return tuple(events)


def seed_calendar_events(
    config: ArchiveConfig,
    *,
    years: Sequence[int] = (2026, 2027),
    now_utc: int | None = None,
) -> CalendarSeedResult:
    """Atomically persist WP2B ``calendar_events`` snapshot and project into DuckDB catalog."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    norm_years = tuple(sorted({int(y) for y in years}))
    events = build_calendar_events(years=norm_years, now_utc=ts)
    records = [ev.to_record() for ev in events]

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.calendar_dir.mkdir(parents=True, exist_ok=True)
        seed_path = config.calendar_dir / "calendar_events.json"
        payload = {
            "schema_version": "bt7h.calendar_events.v1",
            "years": list(norm_years),
            "observation_date": DATED_PROVIDER_OBSERVATION_DATE,
            "updated_at_utc": ts,
            "events": records,
        }
        _atomic_write_json(seed_path, payload)

        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            seed_contract_lifecycle(conn, now_utc=ts)
            for rec in records:
                project_calendar_event_to_catalog(conn, rec)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    return CalendarSeedResult(
        events_seeded=len(records),
        years=norm_years,
        seed_path=seed_path,
        updated_at_utc=ts,
    )
