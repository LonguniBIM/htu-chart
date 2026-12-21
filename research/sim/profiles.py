"""WP3B confirmed Topstep account cost profiles, campaign manifests, and cutoff algebra (REOPEN-2, F10, SPEC §6.1)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_account_cost_profile_to_catalog,
    project_campaign_manifest_to_catalog,
)
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json

ensure_backend_engine_on_path()

from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    NY_TZ,
    HolidaySpec,
    get_session_schedule,
    session_trading_date,
)

PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1 = "topstep_50k_combine_dll1000_v1"
PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX = "topstep_50k_combine_dll1000_v2_fx"


@dataclass(frozen=True)
class AccountCostProfile:
    """Immutable Topstep account risk, cutoff, commission, and slippage profile."""

    profile_id: str
    program_name: str
    starting_balance: float
    dll_enabled: bool
    dll_dollars: float
    mll_dollars: float
    account_max_contracts: int
    account_official_close_et: str
    account_liquidation_start_et: str
    operational_buffer_sec: int
    risk_budget_dollars: float
    entry_slip_ticks: int
    stop_slip_ticks: int
    liquidation_slip_ticks: int
    round_turn_fees: Mapping[str, float]
    created_at_utc: int = 0

    def round_turn_fee(self, root_symbol: str) -> float:
        key = root_symbol.strip().upper()
        if key not in self.round_turn_fees:
            raise ValueError(f"Unsupported root_symbol {key!r} for profile {self.profile_id!r}")
        return float(self.round_turn_fees[key])

    @property
    def fees_json(self) -> str:
        clean = {k.strip().upper(): float(v) for k, v in sorted(self.round_turn_fees.items())}
        return json.dumps(clean, sort_keys=True, separators=(",", ":"), allow_nan=False)

    @property
    def profile_sha256(self) -> str:
        payload = json.dumps(
            {
                "profile_id": self.profile_id,
                "program_name": self.program_name,
                "starting_balance": self.starting_balance,
                "dll_enabled": self.dll_enabled,
                "dll_dollars": self.dll_dollars,
                "mll_dollars": self.mll_dollars,
                "account_max_contracts": self.account_max_contracts,
                "account_official_close_et": self.account_official_close_et,
                "account_liquidation_start_et": self.account_liquidation_start_et,
                "operational_buffer_sec": self.operational_buffer_sec,
                "risk_budget_dollars": self.risk_budget_dollars,
                "entry_slip_ticks": self.entry_slip_ticks,
                "stop_slip_ticks": self.stop_slip_ticks,
                "liquidation_slip_ticks": self.liquidation_slip_ticks,
                "round_turn_fees": {
                    k.strip().upper(): float(v) for k, v in sorted(self.round_turn_fees.items())
                },
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def to_catalog_dict(self, *, now_utc: int | None = None) -> dict[str, Any]:
        ts = self.created_at_utc or (
            int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
        )
        return {
            "profile_id": self.profile_id,
            "program_name": self.program_name,
            "starting_balance": float(self.starting_balance),
            "dll_enabled": bool(self.dll_enabled),
            "dll_dollars": float(self.dll_dollars),
            "mll_dollars": float(self.mll_dollars),
            "account_max_contracts": int(self.account_max_contracts),
            "account_official_close_et": self.account_official_close_et,
            "account_liquidation_start_et": self.account_liquidation_start_et,
            "operational_buffer_sec": int(self.operational_buffer_sec),
            "risk_budget_dollars": float(self.risk_budget_dollars),
            "entry_slip_ticks": int(self.entry_slip_ticks),
            "stop_slip_ticks": int(self.stop_slip_ticks),
            "liquidation_slip_ticks": int(self.liquidation_slip_ticks),
            "fees_json": self.fees_json,
            "profile_sha256": self.profile_sha256,
            "created_at_utc": ts,
        }


def build_topstep_50k_combine_profile(*, created_at_utc: int = 0) -> AccountCostProfile:
    """Return the confirmed REOPEN-2 profile ``topstep_50k_combine_dll1000_v1`` (SPEC §6.1)."""
    return AccountCostProfile(
        profile_id=PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1,
        program_name="Topstep $50K Trading Combine ($1,000 DLL Enabled)",
        starting_balance=50_000.0,
        dll_enabled=True,
        dll_dollars=1_000.0,
        mll_dollars=2_000.0,
        account_max_contracts=50,
        account_official_close_et="16:10",
        account_liquidation_start_et="16:08",
        operational_buffer_sec=180,
        risk_budget_dollars=250.0,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        round_turn_fees={
            "MES": 1.22,
            "MNQ": 1.22,
            "MYM": 1.22,
            "MGC": 1.92,
        },
        created_at_utc=created_at_utc,
    )


def build_topstep_50k_combine_v2_fx_profile(*, created_at_utc: int = 0) -> AccountCostProfile:
    """Return the Owner-locked OD-2 profile ``topstep_50k_combine_dll1000_v2_fx`` (Candidate v9)."""
    return AccountCostProfile(
        profile_id=PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX,
        program_name="Topstep $50K Trading Combine ($1,000 DLL Enabled, v2 FX)",
        starting_balance=50_000.0,
        dll_enabled=True,
        dll_dollars=1_000.0,
        mll_dollars=2_000.0,
        account_max_contracts=50,
        account_official_close_et="16:10",
        account_liquidation_start_et="16:08",
        operational_buffer_sec=180,
        risk_budget_dollars=250.0,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        round_turn_fees={
            "MES": 1.22,
            "MNQ": 1.22,
            "MYM": 1.22,
            "MGC": 1.92,
            "6E": 4.22,
            "6B": 4.22,
            "6A": 4.22,
        },
        created_at_utc=created_at_utc,
    )


def _et_hhmm_to_utc(trading_day: date, hhmm: str) -> int:
    parts = hhmm.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"Expected HH:MM time string, got {hhmm!r}")
    hour = int(parts[0])
    minute = int(parts[1])
    dt_ny = datetime(trading_day.year, trading_day.month, trading_day.day, hour, minute, 0, tzinfo=NY_TZ)
    return int(dt_ny.astimezone(UTC).timestamp())


def compute_effective_flatten_utc(
    *,
    ts_utc: int,
    profile: AccountCostProfile,
    root_symbol: str | None = None,
    exchange_early_close_utc: int | None = None,
    strategy_cutoff_utc: int | None = None,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
) -> int:
    """Compute unambiguous single-buffer effective_flatten_utc (SPEC §6.1, zero double-buffering).

    Formula:
      min(
        account_liquidation_start_utc - operational_buffer_sec,
        exchange_early_close_utc - operational_buffer_sec,
        strategy_cutoff_utc,
      )
    """
    td = session_trading_date(ts_utc)
    acct_liq_utc = _et_hhmm_to_utc(td, profile.account_liquidation_start_et)
    candidates: list[int] = [acct_liq_utc - int(profile.operational_buffer_sec)]

    eff_early_close = exchange_early_close_utc
    if eff_early_close is None:
        sched = get_session_schedule(td, root_symbol=root_symbol, holiday_overrides=holiday_overrides)
        if sched.close_utc is not None:
            normal_close_utc = _et_hhmm_to_utc(td, "17:00")
            if sched.close_utc < normal_close_utc:
                eff_early_close = int(sched.close_utc)

    if eff_early_close is not None:
        candidates.append(int(eff_early_close) - int(profile.operational_buffer_sec))

    if strategy_cutoff_utc is not None:
        candidates.append(int(strategy_cutoff_utc))

    return min(candidates)


def compute_session_eod_settlement_utc(ts_utc: int, profile: AccountCostProfile) -> int:
    """Return official EOD settlement timestamp (16:10 ET) for the Globex session of ``ts_utc``."""
    td = session_trading_date(ts_utc)
    return _et_hhmm_to_utc(td, profile.account_official_close_et)


def select_target_rr(
    *,
    order_eligible_utc: int,
    effective_flatten_utc: int,
    default_rr: float = 2.0,
    reduced_rr: float = 1.5,
    mins_to_flatten_threshold: float = 150.0,
) -> float:
    """SPEC §6.0 target RR branch: 2.0R if mins_to_effective_flatten >= 150, else 1.5R."""
    mins_left = (effective_flatten_utc - order_eligible_utc) / 60.0
    return float(default_rr if mins_left >= mins_to_flatten_threshold else reduced_rr)


@dataclass(frozen=True)
class CampaignManifestRecord:
    """WP3B immutable campaign_manifests record supplying campaign_id to outcomes & journal."""

    campaign_id: str
    profile_id: str
    policy_ids: tuple[str, ...]
    data_generation_id: str
    manifest_sha256: str
    status: str
    created_at_utc: int
    notes: str

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "profile_id": self.profile_id,
            "policy_ids_json": json.dumps(list(self.policy_ids), separators=(",", ":")),
            "data_generation_id": self.data_generation_id,
            "manifest_sha256": self.manifest_sha256,
            "status": self.status,
            "created_at_utc": self.created_at_utc,
            "notes": self.notes,
        }


def build_campaign_manifest(
    *,
    campaign_id: str,
    profile: AccountCostProfile,
    policy_ids: Sequence[str],
    data_generation_id: str,
    status: str = "FROZEN",
    notes: str = "",
    now_utc: int | None = None,
) -> CampaignManifestRecord:
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    clean_policies = tuple(sorted(str(p).strip() for p in policy_ids if str(p).strip()))
    if not campaign_id.strip():
        raise ValueError("campaign_id must be non-empty")
    if not clean_policies:
        raise ValueError("policy_ids must be non-empty")
    payload = json.dumps(
        {
            "campaign_id": campaign_id.strip(),
            "profile_id": profile.profile_id,
            "profile_sha256": profile.profile_sha256,
            "policy_ids": list(clean_policies),
            "data_generation_id": data_generation_id.strip(),
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return CampaignManifestRecord(
        campaign_id=campaign_id.strip(),
        profile_id=profile.profile_id,
        policy_ids=clean_policies,
        data_generation_id=data_generation_id.strip(),
        manifest_sha256=hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        status=status.strip().upper(),
        created_at_utc=ts,
        notes=notes,
    )


def persist_profile_and_campaign(
    config: ArchiveConfig,
    *,
    profile: AccountCostProfile,
    campaign: CampaignManifestRecord | None = None,
    now_utc: int | None = None,
) -> Path:
    """Persist WP3B account cost profile and optional campaign manifest to disk and DuckDB."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    prof_dict = profile.to_catalog_dict(now_utc=ts)
    camp_list = [campaign.to_catalog_dict()] if campaign is not None else []

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.sim_dir.mkdir(parents=True, exist_ok=True)
        out_path = config.sim_dir / f"profile_{profile.profile_id}.json"
        _atomic_write_json(
            out_path,
            {
                "schema_version": "bt7h.sim.profile_campaign.v1",
                "account_cost_profiles": [prof_dict],
                "campaign_manifests": camp_list,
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
            project_account_cost_profile_to_catalog(conn, prof_dict)
            for c_row in camp_list:
                project_campaign_manifest_to_catalog(conn, c_row)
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
