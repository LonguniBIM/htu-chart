"""WP3A bounded strategy policy definitions, JSON serialization, and SHA-256 hashing (R5-B, SPEC §6.0)."""

from __future__ import annotations

import contextlib
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_policy_definition_to_catalog,
)
from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json

POLICY_SCHEMA_VERSION = "bt7h.policy_spec.v1"

EQUITY_INDEX_ROOTS: tuple[str, ...] = ("MES", "MYM", "MNQ")
MGC_ROLE_DESCRIPTIVE = "DESCRIPTIVE_NON_EXECUTABLE"
MGC_ROLE_EXECUTABLE_UNSPECIFIED = "EXECUTABLE_UNSPECIFIED"

STATUS_COMPLETE = "COMPLETE"
STATUS_INCOMPLETE_POLICY_SPEC = "INCOMPLETE_POLICY_SPEC"

POLICY_ID_CHAMPION_PURE_135M = "CHAMPION_PURE_135M"
POLICY_ID_CHAMPION_ADAPT_TF = "CHAMPION_ADAPT_TF"
POLICY_ID_CHALLENGER_C3_BAR45_IDX = "CHALLENGER_C3_BAR45_IDX"
POLICY_ID_CHALLENGER_C3_BAR45_4ROOT = "CHALLENGER_C3_BAR45_4ROOT"

FUT_ROOTS: tuple[str, ...] = ("MES", "MNQ", "MYM", "MGC")
FX_ROOTS: tuple[str, ...] = ("6E", "6B", "6A")
MGC_ROLE_EXECUTABLE_BOUNDED = "EXECUTABLE_BOUNDED"

POLICY_ID_CHAMPION_V3_FUT = "CHAMPION_V3_FUT"
POLICY_ID_CHAL_V3_FUT_GATE_STRICT = "CHAL_V3_FUT_GATE_STRICT"
POLICY_ID_CHAMPION_V3_FX = "CHAMPION_V3_FX"
POLICY_ID_CHAL_V3_FX_TM405_ALIGN = "CHAL_V3_FX_TM405_ALIGN"


class PolicySpecError(ValueError):
    """Raised when a policy specification is malformed or cannot be serialized deterministically."""


class PolicyExecutionBarredError(RuntimeError):
    """Raised when an INCOMPLETE_POLICY_SPEC or disabled policy is submitted for execution."""


@dataclass(frozen=True)
class PolicyValidationResult:
    """Validation outcome for a candidate strategy policy specification."""

    is_complete: bool
    spec_completeness_status: str
    is_executable: bool
    policy_status: str
    missing_fields: tuple[str, ...]
    incompleteness_reason: str | None


@dataclass(frozen=True)
class PolicyDefinitionRecord:
    """Immutable hashed policy definition ready for DuckDB projection and execution gating."""

    policy_id: str
    policy_version: str
    policy_status: str
    is_executable: bool
    spec_completeness_status: str
    mgc_role: str
    incompleteness_reason: str | None
    spec_json: str
    policy_spec_sha256: str
    created_at_utc: int
    updated_at_utc: int

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "policy_id": self.policy_id,
            "policy_version": self.policy_version,
            "policy_status": self.policy_status,
            "is_executable": self.is_executable,
            "spec_completeness_status": self.spec_completeness_status,
            "mgc_role": self.mgc_role,
            "incompleteness_reason": self.incompleteness_reason,
            "spec_json": self.spec_json,
            "policy_spec_sha256": self.policy_spec_sha256,
            "created_at_utc": self.created_at_utc,
            "updated_at_utc": self.updated_at_utc,
        }


@dataclass(frozen=True)
class PolicySeedReport:
    """Outcome of seeding WP3A policy definitions into warehouse files and DuckDB."""

    policies_seeded: int
    executable_policy_ids: tuple[str, ...]
    barred_policy_ids: tuple[str, ...]
    seed_path: Path
    updated_at_utc: int


def serialize_policy_spec(spec: Mapping[str, Any]) -> str:
    """Serialize a policy spec deterministically to compact sorted JSON (forbids NaN/Inf)."""
    if not isinstance(spec, Mapping):
        raise PolicySpecError("Policy spec must be a mapping")
    try:
        return json.dumps(spec, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise PolicySpecError(f"Policy spec is not deterministically JSON-serializable: {exc}") from exc


def compute_policy_spec_sha256(spec: Mapping[str, Any]) -> str:
    """Compute canonical SHA-256 hex digest over deterministic serialized policy JSON."""
    serialized = serialize_policy_spec(spec)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _is_non_empty_list(value: Any) -> bool:
    return isinstance(value, (list, tuple)) and len(value) > 0


def _is_positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _is_positive_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0


def validate_policy_spec(spec: Mapping[str, Any]) -> PolicyValidationResult:
    """Validate required R5-A/R5-B strategy contract fields; fail closed as INCOMPLETE_POLICY_SPEC."""
    missing: list[str] = []

    for top_key in ("schema_version", "policy_id", "policy_version"):
        val = spec.get(top_key)
        if not isinstance(val, str) or not val.strip():
            missing.append(top_key)

    instruments = spec.get("instruments")
    if not isinstance(instruments, Mapping):
        missing.append("instruments")
        tradeable_roots: list[str] = []
        mgc_role = ""
    else:
        raw_tradeable = instruments.get("tradeable_roots")
        if not _is_non_empty_list(raw_tradeable):
            missing.append("instruments.tradeable_roots")
            tradeable_roots = []
        else:
            tradeable_roots = [str(r).strip().upper() for r in raw_tradeable]
        if not isinstance(instruments.get("informational_only_roots"), (list, tuple)):
            missing.append("instruments.informational_only_roots")
        mgc_role = str(instruments.get("mgc_role") or "").strip()
        if not mgc_role:
            missing.append("instruments.mgc_role")

    sessions = spec.get("sessions")
    if not isinstance(sessions, Mapping):
        missing.append("sessions")
    else:
        if sessions.get("timezone") != "America/New_York":
            missing.append("sessions.timezone")
        if not _is_non_empty_list(sessions.get("allowed_buckets")):
            missing.append("sessions.allowed_buckets")
        if not isinstance(sessions.get("excluded_buckets"), (list, tuple)):
            missing.append("sessions.excluded_buckets")
        if not isinstance(sessions.get("respect_exchange_calendar"), bool):
            missing.append("sessions.respect_exchange_calendar")

    signal_rules = spec.get("signal_rules")
    if not isinstance(signal_rules, Mapping):
        missing.append("signal_rules")
    else:
        for key in ("zone_timeframe", "zone_calculation_version", "trigger_timeframe"):
            if not isinstance(signal_rules.get(key), str) or not str(signal_rules.get(key)).strip():
                missing.append(f"signal_rules.{key}")
        if not _is_non_empty_list(signal_rules.get("allowed_cases")):
            missing.append("signal_rules.allowed_cases")
        if not isinstance(signal_rules.get("excluded_cases"), (list, tuple)):
            missing.append("signal_rules.excluded_cases")
        if not isinstance(signal_rules.get("require_own_tm_alignment"), bool):
            missing.append("signal_rules.require_own_tm_alignment")
        if not isinstance(signal_rules.get("require_mgc_tm_alignment"), bool):
            missing.append("signal_rules.require_mgc_tm_alignment")
        if not isinstance(signal_rules.get("tm_params"), Mapping):
            missing.append("signal_rules.tm_params")

    entry_rules = spec.get("entry_stop_rules")
    if not isinstance(entry_rules, Mapping):
        missing.append("entry_stop_rules")
    else:
        for key in ("sizing_ref_price_source", "anchor_policy_mode", "entry_order_type"):
            if not isinstance(entry_rules.get(key), str) or not str(entry_rules.get(key)).strip():
                missing.append(f"entry_stop_rules.{key}")
        if not _is_positive_int(entry_rules.get("min_sl_ticks")):
            missing.append("entry_stop_rules.min_sl_ticks")
        fb_enabled = entry_rules.get("fallback_45m_enabled")
        if not isinstance(fb_enabled, bool):
            missing.append("entry_stop_rules.fallback_45m_enabled")
        elif fb_enabled:
            if not _is_positive_int(entry_rules.get("fallback_45m_max_bars")):
                missing.append("entry_stop_rules.fallback_45m_max_bars")
            if not isinstance(entry_rules.get("fallback_45m_struct_stop_rule"), Mapping):
                missing.append("entry_stop_rules.fallback_45m_struct_stop_rule")

    portfolio = spec.get("portfolio_rules")
    if not isinstance(portfolio, Mapping):
        missing.append("portfolio_rules")
    else:
        if not _is_positive_number(portfolio.get("risk_budget_dollars")):
            missing.append("portfolio_rules.risk_budget_dollars")
        if not isinstance(portfolio.get("fit_before_reservation"), bool):
            missing.append("portfolio_rules.fit_before_reservation")
        if not _is_positive_int(portfolio.get("max_concurrent_equity_index_trades")):
            missing.append("portfolio_rules.max_concurrent_equity_index_trades")
        if not _is_positive_int(portfolio.get("max_filled_trades_per_zone")):
            missing.append("portfolio_rules.max_filled_trades_per_zone")
        if not _is_non_empty_list(portfolio.get("symbol_rank_order")):
            missing.append("portfolio_rules.symbol_rank_order")
        if not _is_non_empty_list(portfolio.get("tie_break_order")):
            missing.append("portfolio_rules.tie_break_order")
        rr_rules = portfolio.get("target_rr_rules")
        if not isinstance(rr_rules, Mapping):
            missing.append("portfolio_rules.target_rr_rules")
        else:
            for k in ("default_rr", "reduced_rr", "mins_to_flatten_threshold"):
                if not _is_positive_number(rr_rules.get(k)):
                    missing.append(f"portfolio_rules.target_rr_rules.{k}")
        if not isinstance(portfolio.get("hard_flatten_at_effective_flatten_utc"), bool):
            missing.append("portfolio_rules.hard_flatten_at_effective_flatten_utc")

        # R5-B mandatory executable MGC completeness gate
        if "MGC" in tradeable_roots or mgc_role != MGC_ROLE_DESCRIPTIVE:
            if not _is_positive_int(portfolio.get("mgc_slot_concurrency")):
                missing.append("portfolio_rules.mgc_slot_concurrency")
            if not _is_positive_int(portfolio.get("mgc_daily_trade_cap")):
                missing.append("portfolio_rules.mgc_daily_trade_cap")
            mgc_rank = portfolio.get("mgc_vs_index_rank_order")
            if not _is_non_empty_list(mgc_rank) or "MGC" not in [str(x).upper() for x in mgc_rank]:
                missing.append("portfolio_rules.mgc_vs_index_rank_order")

    if missing:
        reason = (
            "INCOMPLETE_POLICY_SPEC: missing or unspecified required fields: "
            + ", ".join(missing)
        )
        return PolicyValidationResult(
            is_complete=False,
            spec_completeness_status=STATUS_INCOMPLETE_POLICY_SPEC,
            is_executable=False,
            policy_status="DISABLED",
            missing_fields=tuple(missing),
            incompleteness_reason=reason,
        )

    return PolicyValidationResult(
        is_complete=True,
        spec_completeness_status=STATUS_COMPLETE,
        is_executable=True,
        policy_status="ENABLED",
        missing_fields=(),
        incompleteness_reason=None,
    )


def build_policy_definition_record(
    spec: Mapping[str, Any],
    *,
    now_utc: int | None = None,
) -> PolicyDefinitionRecord:
    """Validate, deterministically serialize, and SHA-256 hash a policy spec."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    policy_id = str(spec.get("policy_id") or "").strip()
    policy_version = str(spec.get("policy_version") or "").strip()
    if not policy_id:
        raise PolicySpecError("policy_id must be a non-empty string")
    if not policy_version:
        raise PolicySpecError("policy_version must be a non-empty string")

    instruments = spec.get("instruments")
    mgc_role = (
        str(instruments.get("mgc_role") or MGC_ROLE_EXECUTABLE_UNSPECIFIED).strip()
        if isinstance(instruments, Mapping)
        else MGC_ROLE_EXECUTABLE_UNSPECIFIED
    )

    validation = validate_policy_spec(spec)
    spec_json = serialize_policy_spec(spec)
    sha256_hex = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()

    return PolicyDefinitionRecord(
        policy_id=policy_id,
        policy_version=policy_version,
        policy_status=validation.policy_status,
        is_executable=validation.is_executable,
        spec_completeness_status=validation.spec_completeness_status,
        mgc_role=mgc_role,
        incompleteness_reason=validation.incompleteness_reason,
        spec_json=spec_json,
        policy_spec_sha256=sha256_hex,
        created_at_utc=ts,
        updated_at_utc=ts,
    )


def assert_policy_executable(policy: PolicyDefinitionRecord | Mapping[str, Any]) -> None:
    """Fail-closed guard preventing execution of INCOMPLETE_POLICY_SPEC or disabled policies."""
    if isinstance(policy, PolicyDefinitionRecord):
        policy_id = policy.policy_id
        is_exec = policy.is_executable
        comp = policy.spec_completeness_status
        status = policy.policy_status
        reason = policy.incompleteness_reason
    else:
        policy_id = str(policy.get("policy_id", "UNKNOWN"))
        is_exec = bool(policy.get("is_executable", False))
        comp = str(policy.get("spec_completeness_status", STATUS_INCOMPLETE_POLICY_SPEC))
        status = str(policy.get("policy_status", "DISABLED"))
        reason = policy.get("incompleteness_reason")

    if not is_exec or comp != STATUS_COMPLETE or status != "ENABLED":
        raise PolicyExecutionBarredError(
            f"Policy {policy_id!r} is barred from execution "
            f"(status={status}, completeness={comp}, is_executable={is_exec}): "
            f"{reason or 'policy not enabled/complete'}"
        )


def _common_sessions_spec() -> dict[str, Any]:
    return {
        "timezone": "America/New_York",
        "allowed_buckets": ["LONDON", "NY_RTH"],
        "excluded_buckets": ["ASIA", "NY_PM"],
        "respect_exchange_calendar": True,
    }


def _common_equity_portfolio_spec() -> dict[str, Any]:
    return {
        "risk_budget_dollars": 250.0,
        "fit_before_reservation": True,
        "max_concurrent_equity_index_trades": 1,
        "max_filled_trades_per_zone": 1,
        "symbol_rank_order": ["MES", "MYM", "MNQ"],
        "tie_break_order": [
            "symbol_rank_order",
            "lowest_touch_num",
            "zone_activated_at_close_utc",
            "zone_id",
            "event_id",
        ],
        "target_rr_rules": {
            "default_rr": 2.0,
            "reduced_rr": 1.5,
            "mins_to_flatten_threshold": 150,
        },
        "hard_flatten_at_effective_flatten_utc": True,
    }


def _common_fallback_45m_struct_rule() -> dict[str, Any]:
    return {
        "long_stop_formula": "bar45.low - tick_size",
        "short_stop_formula": "bar45.high + tick_size",
        "sl_ticks_formula": "max(ceil(abs(sizing_ref_price - struct_stop_price) / tick_size), ceil(ATR(5)_45m / tick_size), 4)",
        "anchor_selection_rule": "FIXED_OBSERVED_LEVEL if struct_dist_ticks >= max(atr45_dist_ticks, 4) else TRANSLATED_ATR_BRACKET",
        "pending_locks_index_slot_prior_to_fill": False,
        "trigger_condition": "first closed 45m bar strictly after t135_close closing past zone_mid in trade direction before effective_flatten_utc",
        "cancel_on_zone_invalidation_or_deadline": True,
    }


def build_default_policy_specs() -> tuple[dict[str, Any], ...]:
    """Return the 4 canonical SPEC §6.0 policies (3 complete/enabled + 1 INCOMPLETE_POLICY_SPEC)."""
    champion_pure = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAMPION_PURE_135M,
        "policy_version": "bt7h_champ_v1.0",
        "policy_role": "FROZEN_BASELINE_CHAMPION",
        "instruments": {
            "tradeable_roots": list(EQUITY_INDEX_ROOTS),
            "informational_only_roots": ["MGC"],
            "mgc_role": MGC_ROLE_DESCRIPTIVE,
        },
        "sessions": _common_sessions_spec(),
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v2",
            "trigger_timeframe": "135m",
            "allowed_cases": [
                "CASE_1_SUPER_REVERSE",
                "CASE_2_STRONG_REVERSE",
                "CASE_3_MEDIUM_REVERSE",
                "CASE_4_WEAK_REVERSE",
            ],
            "excluded_cases": ["CASE_5_POST_BREAK", "CASE_6_CLOSE_BREAK"],
            "require_own_tm_alignment": True,
            "require_mgc_tm_alignment": True,
            "require_bar45_4root_alignment": False,
            "tm_params": {"cci_period": 20, "atr_period": 5, "atr_multiplier": 1.0},
        },
        "entry_stop_rules": {
            "sizing_ref_price_source": "bar135.close",
            "sl_ticks_formula": "max(4, ceil(ATR(5)_135m / tick_size))",
            "anchor_policy_mode": "TRANSLATED_ATR_BRACKET",
            "min_sl_ticks": 4,
            "entry_order_type": "MARKET_NEXT_ELIGIBLE_1M_OPEN",
            "fallback_45m_enabled": False,
            "fallback_45m_max_bars": 0,
            "fallback_45m_struct_stop_rule": None,
        },
        "portfolio_rules": _common_equity_portfolio_spec(),
    }

    champion_adapt = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAMPION_ADAPT_TF,
        "policy_version": "bt7h_adapt_tf_v1.0",
        "policy_role": "SHADOW_VARIANT",
        "instruments": {
            "tradeable_roots": list(EQUITY_INDEX_ROOTS),
            "informational_only_roots": ["MGC"],
            "mgc_role": MGC_ROLE_DESCRIPTIVE,
        },
        "sessions": _common_sessions_spec(),
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v2",
            "trigger_timeframe": "135m",
            "allowed_cases": [
                "CASE_1_SUPER_REVERSE",
                "CASE_2_STRONG_REVERSE",
                "CASE_3_MEDIUM_REVERSE",
                "CASE_4_WEAK_REVERSE",
            ],
            "excluded_cases": ["CASE_5_POST_BREAK", "CASE_6_CLOSE_BREAK"],
            "require_own_tm_alignment": True,
            "require_mgc_tm_alignment": True,
            "require_bar45_4root_alignment": False,
            "tm_params": {"cci_period": 20, "atr_period": 5, "atr_multiplier": 1.0},
            "activation_condition": "135m one_c_modeled_risk_dollars > 250.0 (qty == 0 on 135m)",
        },
        "entry_stop_rules": {
            "sizing_ref_price_source": "bar45.close",
            "anchor_policy_mode": "ADAPTIVE_FIXED_OR_TRANSLATED",
            "min_sl_ticks": 4,
            "entry_order_type": "MARKET_NEXT_ELIGIBLE_1M_OPEN",
            "fallback_45m_enabled": True,
            "fallback_45m_max_bars": 3,
            "fallback_45m_struct_stop_rule": _common_fallback_45m_struct_rule(),
        },
        "portfolio_rules": _common_equity_portfolio_spec(),
    }

    challenger_c3_idx = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHALLENGER_C3_BAR45_IDX,
        "policy_version": "bt7h_c3_bar45_idx_v1.0",
        "policy_role": "SHADOW_CHALLENGER_EQUITY_INDEX_ONLY",
        "instruments": {
            "tradeable_roots": list(EQUITY_INDEX_ROOTS),
            "informational_only_roots": ["MGC"],
            "mgc_role": MGC_ROLE_DESCRIPTIVE,
        },
        "sessions": _common_sessions_spec(),
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v2",
            "trigger_timeframe": "135m",
            "allowed_cases": ["CASE_3_MEDIUM_REVERSE"],
            "excluded_cases": [
                "CASE_1_SUPER_REVERSE",
                "CASE_2_STRONG_REVERSE",
                "CASE_4_WEAK_REVERSE",
                "CASE_5_POST_BREAK",
                "CASE_6_CLOSE_BREAK",
            ],
            "require_own_tm_alignment": True,
            "require_mgc_tm_alignment": True,
            "require_bar45_4root_alignment": True,
            "tm_params": {"cci_period": 20, "atr_period": 5, "atr_multiplier": 1.0},
        },
        "entry_stop_rules": {
            "sizing_ref_price_source": "bar135.close if 135m fits else bar45.close",
            "anchor_policy_mode": "TRANSLATED_ATR_BRACKET_OR_ADAPTIVE_45M",
            "min_sl_ticks": 4,
            "entry_order_type": "MARKET_NEXT_ELIGIBLE_1M_OPEN",
            "fallback_45m_enabled": True,
            "fallback_45m_max_bars": 3,
            "fallback_45m_struct_stop_rule": _common_fallback_45m_struct_rule(),
        },
        "portfolio_rules": _common_equity_portfolio_spec(),
    }

    challenger_c3_4root_portfolio = {
        **_common_equity_portfolio_spec(),
        "mgc_slot_concurrency": None,
        "mgc_daily_trade_cap": None,
        "mgc_vs_index_rank_order": None,
    }
    challenger_c3_4root = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHALLENGER_C3_BAR45_4ROOT,
        "policy_version": "bt7h_c3_bar45_4root_v1.0",
        "policy_role": "INCOMPLETE_4ROOT_PROPOSAL_BARRED",
        "instruments": {
            "tradeable_roots": ["MES", "MYM", "MNQ", "MGC"],
            "informational_only_roots": [],
            "mgc_role": MGC_ROLE_EXECUTABLE_UNSPECIFIED,
        },
        "sessions": _common_sessions_spec(),
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v2",
            "trigger_timeframe": "135m",
            "allowed_cases": ["CASE_3_MEDIUM_REVERSE"],
            "excluded_cases": [
                "CASE_1_SUPER_REVERSE",
                "CASE_2_STRONG_REVERSE",
                "CASE_4_WEAK_REVERSE",
                "CASE_5_POST_BREAK",
                "CASE_6_CLOSE_BREAK",
            ],
            "require_own_tm_alignment": True,
            "require_mgc_tm_alignment": True,
            "require_bar45_4root_alignment": True,
            "tm_params": {"cci_period": 20, "atr_period": 5, "atr_multiplier": 1.0},
        },
        "entry_stop_rules": {
            "sizing_ref_price_source": "bar135.close if 135m fits else bar45.close",
            "anchor_policy_mode": "TRANSLATED_ATR_BRACKET_OR_ADAPTIVE_45M",
            "min_sl_ticks": 4,
            "entry_order_type": "MARKET_NEXT_ELIGIBLE_1M_OPEN",
            "fallback_45m_enabled": True,
            "fallback_45m_max_bars": 3,
            "fallback_45m_struct_stop_rule": _common_fallback_45m_struct_rule(),
        },
        "portfolio_rules": challenger_c3_4root_portfolio,
    }

    return (
        champion_pure,
        champion_adapt,
        challenger_c3_idx,
        challenger_c3_4root,
    )


def build_default_policy_records(
    *,
    now_utc: int | None = None,
) -> tuple[PolicyDefinitionRecord, ...]:
    """Build hashed PolicyDefinitionRecord objects for all 4 SPEC §6.0 policies."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    return tuple(
        build_policy_definition_record(spec, now_utc=ts)
        for spec in build_default_policy_specs()
    )


def build_v3_policy_specs() -> tuple[dict[str, Any], ...]:
    """Return the 4 executable ``bt7h_v3`` policy specs (Candidate v9 §3.1)."""
    v3_sessions = {
        "timezone": "America/New_York",
        "allowed_buckets": ["ASIA", "LONDON", "NY_RTH", "NY_PM"],
        "excluded_buckets": [],
        "respect_exchange_calendar": True,
    }
    v3_entry_stop_rules = {
        "sizing_ref_price_source": "bar135.close",
        "sl_ticks_formula": "max(4, ceil(ATR(5)_135m / tick_size))",
        "anchor_policy_mode": "TRANSLATED_ATR_BRACKET",
        "min_sl_ticks": 4,
        "entry_order_type": "MARKET_NEXT_ELIGIBLE_1M_OPEN",
        "fallback_45m_enabled": False,
        "fallback_45m_max_bars": 0,
        "fallback_45m_struct_stop_rule": None,
    }
    v3_fut_portfolio = {
        "risk_budget_dollars": 250.0,
        "fit_before_reservation": True,
        "max_concurrent_equity_index_trades": 1,
        "max_filled_trades_per_zone": 1,
        "symbol_rank_order": ["MES", "MYM", "MNQ", "MGC"],
        "mgc_slot_concurrency": 1,
        "mgc_daily_trade_cap": 10,
        "mgc_vs_index_rank_order": ["MES", "MYM", "MNQ", "MGC"],
        "tie_break_order": [
            "symbol_rank_order",
            "lowest_touch_num",
            "zone_activated_at_close_utc",
            "zone_id",
            "event_id",
        ],
        "target_rr_rules": {
            "default_rr": 2.0,
            "reduced_rr": 1.5,
            "mins_to_flatten_threshold": 150,
        },
        "hard_flatten_at_effective_flatten_utc": True,
    }
    v3_fx_portfolio = {
        "risk_budget_dollars": 250.0,
        "fit_before_reservation": True,
        "max_concurrent_equity_index_trades": 1,
        "max_filled_trades_per_zone": 1,
        "symbol_rank_order": ["6E", "6B", "6A"],
        "tie_break_order": [
            "symbol_rank_order",
            "lowest_touch_num",
            "zone_activated_at_close_utc",
            "zone_id",
            "event_id",
        ],
        "target_rr_rules": {
            "default_rr": 2.0,
            "reduced_rr": 1.5,
            "mins_to_flatten_threshold": 150,
        },
        "hard_flatten_at_effective_flatten_utc": True,
    }
    fut_allowed_cases = [
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_4_WEAK_REVERSE",
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
    ]
    fx_allowed_cases = [
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
    ]
    tm_params = {"cci_period": 20, "atr_period": 5, "atr_multiplier": 1.0}

    champ_v3_fut = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAMPION_V3_FUT,
        "policy_version": "bt7h_v3_fut_champ_v1.0",
        "policy_role": "FROZEN_BASELINE_CHAMPION",
        "instruments": {
            "asset_class": "FUT",
            "tradeable_roots": list(FUT_ROOTS),
            "informational_only_roots": [],
            "mgc_role": MGC_ROLE_EXECUTABLE_BOUNDED,
        },
        "sessions": v3_sessions,
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v3",
            "claim_group": "UNIFIED",
            "trigger_timeframe": "135m",
            "allowed_cases": fut_allowed_cases,
            "excluded_cases": ["POST_BREAK_FAKEOUT", "CASE_6_CLOSE_BREAK"],
            "require_own_tm_alignment": False,
            "require_mgc_tm_alignment": False,
            "tm_params": tm_params,
            "gate_405m_rule": {
                "mode": "ADVISORY_ONLY",
                "fail_open_on_unavailable": True,
            },
        },
        "entry_stop_rules": v3_entry_stop_rules,
        "portfolio_rules": v3_fut_portfolio,
    }

    chal_v3_fut = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
        "policy_version": "bt7h_v3_fut_gate_strict_v1.0",
        "policy_role": "ACTIVE_CHALLENGER",
        "instruments": {
            "asset_class": "FUT",
            "tradeable_roots": list(FUT_ROOTS),
            "informational_only_roots": [],
            "mgc_role": MGC_ROLE_EXECUTABLE_BOUNDED,
        },
        "sessions": v3_sessions,
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v3",
            "claim_group": "UNIFIED",
            "trigger_timeframe": "135m",
            "allowed_cases": fut_allowed_cases,
            "excluded_cases": ["POST_BREAK_FAKEOUT", "CASE_6_CLOSE_BREAK"],
            "require_own_tm_alignment": False,
            "require_mgc_tm_alignment": False,
            "tm_params": tm_params,
            "gate_405m_rule": {
                "mode": "STRICT_DIRECTIONAL_REJECT",
                "reject_on_block_reason": "GATE_REJECTED_CCI_SPIKE",
                "reject_on_caution_reason": "GATE_REJECTED_LATE_TREND",
                "cci_spike_threshold": 130.0,
                "late_trend_min_tm_age": 8,
                "fail_open_on_unavailable": True,
            },
        },
        "entry_stop_rules": v3_entry_stop_rules,
        "portfolio_rules": v3_fut_portfolio,
    }

    champ_v3_fx = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAMPION_V3_FX,
        "policy_version": "bt7h_v3_fx_champ_v1.0",
        "policy_role": "FROZEN_BASELINE_CHAMPION",
        "instruments": {
            "asset_class": "FX",
            "tradeable_roots": list(FX_ROOTS),
            "informational_only_roots": [],
            "mgc_role": MGC_ROLE_DESCRIPTIVE,
        },
        "sessions": v3_sessions,
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v3",
            "claim_group": "UNIFIED",
            "trigger_timeframe": "135m",
            "allowed_cases": fx_allowed_cases,
            "excluded_cases": [
                "CASE_4_WEAK_REVERSE",
                "POST_BREAK_FAKEOUT",
                "CASE_6_CLOSE_BREAK",
            ],
            "exclude_case_4_before_claim": True,
            "require_own_tm_alignment": False,
            "require_mgc_tm_alignment": False,
            "tm_params": tm_params,
            "gate_405m_rule": {
                "mode": "ADVISORY_ONLY",
                "fail_open_on_unavailable": True,
            },
        },
        "entry_stop_rules": v3_entry_stop_rules,
        "portfolio_rules": v3_fx_portfolio,
    }

    chal_v3_fx = {
        "schema_version": POLICY_SCHEMA_VERSION,
        "policy_id": POLICY_ID_CHAL_V3_FX_TM405_ALIGN,
        "policy_version": "bt7h_v3_fx_tm405_align_v1.0",
        "policy_role": "ACTIVE_CHALLENGER",
        "instruments": {
            "asset_class": "FX",
            "tradeable_roots": list(FX_ROOTS),
            "informational_only_roots": [],
            "mgc_role": MGC_ROLE_DESCRIPTIVE,
        },
        "sessions": v3_sessions,
        "signal_rules": {
            "zone_timeframe": "405m",
            "zone_calculation_version": "bt7h_v3",
            "claim_group": "UNIFIED",
            "trigger_timeframe": "135m",
            "allowed_cases": fx_allowed_cases,
            "excluded_cases": [
                "CASE_4_WEAK_REVERSE",
                "POST_BREAK_FAKEOUT",
                "CASE_6_CLOSE_BREAK",
            ],
            "exclude_case_4_before_claim": True,
            "require_own_tm_alignment": False,
            "require_mgc_tm_alignment": False,
            "tm_params": tm_params,
            "gate_405m_rule": {
                "mode": "FX_TM405_ALIGN",
                "reject_on_counter_tm405_reason": "GATE_REJECTED_COUNTER_TM405",
                "fail_open_on_unavailable": True,
            },
        },
        "entry_stop_rules": v3_entry_stop_rules,
        "portfolio_rules": v3_fx_portfolio,
    }

    return (champ_v3_fut, chal_v3_fut, champ_v3_fx, chal_v3_fx)


def build_v3_policy_records(
    *,
    now_utc: int | None = None,
) -> tuple[PolicyDefinitionRecord, ...]:
    """Build hashed PolicyDefinitionRecord objects for all 4 executable ``bt7h_v3`` policies."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    return tuple(
        build_policy_definition_record(spec, now_utc=ts)
        for spec in build_v3_policy_specs()
    )


def seed_v3_policy_definitions(
    config: ArchiveConfig,
    *,
    now_utc: int | None = None,
) -> PolicySeedReport:
    """Seed the 4 ``bt7h_v3`` policies while preserving existing ``bt7h_v2`` definitions."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    v3_records = build_v3_policy_records(now_utc=ts)
    payload_rows: list[dict[str, Any]]
    seed_path = config.policies_dir / "policy_definitions.json"
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        merged_by_id: dict[str, dict[str, Any]] = {}
        if seed_path.is_file():
            existing_data = json.loads(seed_path.read_text(encoding="utf-8"))
            for row in existing_data.get("policies", []):
                if isinstance(row, dict) and isinstance(row.get("policy_id"), str):
                    merged_by_id[row["policy_id"]] = row
        else:
            for v2_rec in build_default_policy_records(now_utc=ts):
                merged_by_id[v2_rec.policy_id] = v2_rec.to_catalog_dict()
        for rec in v3_records:
            merged_by_id[rec.policy_id] = rec.to_catalog_dict()
        payload_rows = [merged_by_id[k] for k in sorted(merged_by_id)]

        config.policies_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_json(
            seed_path,
            {
                "schema_version": POLICY_SCHEMA_VERSION,
                "updated_at_utc": ts,
                "policies": payload_rows,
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
            for row in payload_rows:
                project_policy_definition_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    executable = tuple(r.policy_id for r in v3_records if r.is_executable)
    barred = tuple(r.policy_id for r in v3_records if not r.is_executable)
    return PolicySeedReport(
        policies_seeded=len(v3_records),
        executable_policy_ids=executable,
        barred_policy_ids=barred,
        seed_path=seed_path,
        updated_at_utc=ts,
    )


def seed_policy_definitions(
    config: ArchiveConfig,
    *,
    policies: Sequence[PolicyDefinitionRecord] | None = None,
    now_utc: int | None = None,
) -> PolicySeedReport:
    """Persist WP3A policy definitions atomically to disk and project into DuckDB."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    records = (
        tuple(policies)
        if policies is not None
        else build_default_policy_records(now_utc=ts)
    )
    payload_rows = [rec.to_catalog_dict() for rec in records]

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.policies_dir.mkdir(parents=True, exist_ok=True)
        seed_path = config.policies_dir / "policy_definitions.json"
        _atomic_write_json(
            seed_path,
            {
                "schema_version": POLICY_SCHEMA_VERSION,
                "updated_at_utc": ts,
                "policies": payload_rows,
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
            for row in payload_rows:
                project_policy_definition_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    executable = tuple(r.policy_id for r in records if r.is_executable)
    barred = tuple(r.policy_id for r in records if not r.is_executable)
    return PolicySeedReport(
        policies_seeded=len(records),
        executable_policy_ids=executable,
        barred_policy_ids=barred,
        seed_path=seed_path,
        updated_at_utc=ts,
    )
