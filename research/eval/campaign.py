"""WP5A-Harness: Operational Option A campaign eligibility policy, IG-07 selectors, missingness guard, and single promotion state machine (SPEC §7.1-§7.5)."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_evaluation_campaign_to_catalog,
    project_evaluation_run_to_catalog,
    project_strategy_registry_to_catalog,
    project_trial_ledger_to_catalog,
)
from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json

# Permanently excluded historical inspection window (SPEC §7.1, F18)
INSPECTED_OCT_DEC_2026_LABEL = "INSPECTED_OCT_DEC_2026"
INSPECTED_OCT_DEC_2026_START_UTC = int(datetime(2026, 10, 1, 0, 0, 0, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_UTC = int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC = int(datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC).timestamp())
CLEAN_OOS_2027_START_UTC = INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC

OWNER_FROZEN_IG07_POLICY_SHA256 = (
    "207092665568128a9abc5abef2c60f61182265e60caa1d059214a19b09210f57"
)
CAMPAIGN_ID_BT7H_V3_FUT_2027Q1 = "camp_bt7h_v3_fut_2027q1"
CAMPAIGN_ID_BT7H_V3_FX_2027Q1 = "camp_bt7h_v3_fx_2027q1"

CampaignWindowClass = Literal[
    "PRE_WINDOW",
    "INSPECTED_OCT_DEC_2026",
    "INSPECTED_AD_HOC",
    "PRE_ACTIVATION",
    "CLEAN_OOS_2027",
    "POST_WINDOW",
]

# Mandatory IG-07 configuration selector enums (SPEC §7.4)
VALID_WR_REPRESENTATIONS: tuple[str, ...] = ("FRACTION_0_TO_1", "PERCENT_0_TO_100")
VALID_RETENTION_DENOMINATORS: tuple[str, ...] = (
    "BASELINE_DEPLOYED_FILLS",
    "COMMON_OFFERED_OPPORTUNITIES",
)
VALID_PAIRED_BLOCK_UNITS: tuple[str, ...] = (
    "GLOBEX_TRADING_DAY",
    "TRADING_WEEK",
    "EXPLICIT_CLUSTER_BLOCK",
)
VALID_ZERO_FILL_POLICIES: tuple[str, ...] = (
    "INSUFFICIENT_EVIDENCE",
    "ZERO_VALUE_FAIL_CLOSED",
)

# Promotion state machine states & allowed edges (SPEC §7.5, S03b)
PromotionState = Literal[
    "EVALUATING",
    "INSUFFICIENT_EVIDENCE",
    "REJECTED",
    "STATISTICALLY_ELIGIBLE",
    "PROPOSED",
    "APPROVED",
    "ACTIVE",
]

ALLOWED_STATE_TRANSITIONS: Mapping[str, frozenset[str]] = {
    "EVALUATING": frozenset({"INSUFFICIENT_EVIDENCE", "REJECTED", "STATISTICALLY_ELIGIBLE"}),
    "INSUFFICIENT_EVIDENCE": frozenset(),
    "REJECTED": frozenset(),
    "STATISTICALLY_ELIGIBLE": frozenset({"PROPOSED"}),
    "PROPOSED": frozenset({"APPROVED"}),
    "APPROVED": frozenset({"ACTIVE"}),
    "ACTIVE": frozenset(),
}

RISK_BUDGET_DOLLARS_PER_OPPORTUNITY = 250.0


class CampaignGovernanceError(ValueError):
    """Raised when campaign freeze, IG-07 completeness, or promotion governance fails closed."""


class InvalidStateTransitionError(CampaignGovernanceError):
    """Raised when an illegal strategy promotion state transition is attempted."""


class ApprovalHashMismatchError(CampaignGovernanceError):
    """Raised when SHA-256 approval binding does not match the live strategy/campaign/data bundle."""


class PolicySpecificDeletionError(CampaignGovernanceError):
    """Raised when a policy attempts to omit/delete adverse unresolved rows from the common universe."""


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _is_finite_non_negative(val: float | None) -> bool:
    return val is not None and isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)) and float(val) >= 0.0


@dataclass(frozen=True)
class PolicyCompletenessResult:
    """Validation result for IG-07 mandatory selectors and Option A owner margins."""

    is_complete: bool
    status: Literal["COMPLETE", "INSUFFICIENT_EVIDENCE"]
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class CampaignEligibilityPolicy:
    """Immutable Option A campaign_eligibility_policy with all 4 mandatory IG-07 selectors (SPEC §7.4).

    Defaults are intentionally None/fail-closed so no live campaign can activate without explicit
    Owner-frozen numeric business margins and IG-07 selectors.
    """

    wr_representation: str | None = None
    retention_denominator_selector: str | None = None
    paired_block_unit_selector: str | None = None
    mandatory_completeness_check: bool | None = True
    zero_fill_policy: str | None = None
    min_wr_delta: float | None = None
    min_e_margin: float | None = None
    min_direct_e_delta: float | None = None
    max_wr_giveback: float | None = None
    max_opp_val_drop_usd: float | None = None
    min_retention_pct: float | None = None
    max_unresolved_pct: float | None = None
    max_asymmetric_unresolved_pct: float = 2.0
    min_paired_blocks: int = 10
    paired_test_name: str = "PAIRED_BLOCK_SIGN_FLIP_PERMUTATION"
    holm_alpha: float = 0.10
    risk_budget_dollars: float = RISK_BUDGET_DOLLARS_PER_OPPORTUNITY

    def validate_completeness(self) -> PolicyCompletenessResult:
        """Fail closed as INSUFFICIENT_EVIDENCE if any IG-07 selector or threshold is null/inconsistent."""
        reasons: list[str] = []

        if self.mandatory_completeness_check is not True:
            reasons.append("mandatory_completeness_check must be explicitly True")

        if self.wr_representation not in VALID_WR_REPRESENTATIONS:
            reasons.append(
                f"wr_representation must be in {VALID_WR_REPRESENTATIONS}, got {self.wr_representation!r}"
            )
        if self.retention_denominator_selector not in VALID_RETENTION_DENOMINATORS:
            reasons.append(
                f"retention_denominator_selector must be in {VALID_RETENTION_DENOMINATORS}, "
                f"got {self.retention_denominator_selector!r}"
            )
        if self.paired_block_unit_selector not in VALID_PAIRED_BLOCK_UNITS:
            reasons.append(
                f"paired_block_unit_selector must be in {VALID_PAIRED_BLOCK_UNITS}, "
                f"got {self.paired_block_unit_selector!r}"
            )
        if self.zero_fill_policy not in VALID_ZERO_FILL_POLICIES:
            reasons.append(
                f"zero_fill_policy must be in {VALID_ZERO_FILL_POLICIES}, got {self.zero_fill_policy!r}"
            )

        numeric_fields = (
            ("min_wr_delta", self.min_wr_delta),
            ("min_e_margin", self.min_e_margin),
            ("min_direct_e_delta", self.min_direct_e_delta),
            ("max_wr_giveback", self.max_wr_giveback),
            ("max_opp_val_drop_usd", self.max_opp_val_drop_usd),
            ("min_retention_pct", self.min_retention_pct),
            ("max_unresolved_pct", self.max_unresolved_pct),
        )
        for name, val in numeric_fields:
            if not _is_finite_non_negative(val):
                reasons.append(f"{name} must be a finite non-negative number, got {val!r}")

        if self.min_retention_pct is not None and _is_finite_non_negative(self.min_retention_pct):
            if float(self.min_retention_pct) > 100.0:
                reasons.append(f"min_retention_pct must be <= 100.0, got {self.min_retention_pct!r}")

        if self.max_unresolved_pct is not None and _is_finite_non_negative(self.max_unresolved_pct):
            if float(self.max_unresolved_pct) > 100.0:
                reasons.append(f"max_unresolved_pct must be <= 100.0, got {self.max_unresolved_pct!r}")

        # Unit consistency between wr_representation and WR delta/giveback margins
        if self.wr_representation == "FRACTION_0_TO_1":
            if self.min_wr_delta is not None and _is_finite_non_negative(self.min_wr_delta) and float(self.min_wr_delta) > 1.0:
                reasons.append(
                    f"min_wr_delta={self.min_wr_delta} exceeds 1.0 under wr_representation=FRACTION_0_TO_1"
                )
            if self.max_wr_giveback is not None and _is_finite_non_negative(self.max_wr_giveback) and float(self.max_wr_giveback) > 1.0:
                reasons.append(
                    f"max_wr_giveback={self.max_wr_giveback} exceeds 1.0 under wr_representation=FRACTION_0_TO_1"
                )
        elif self.wr_representation == "PERCENT_0_TO_100":
            if self.min_wr_delta is not None and _is_finite_non_negative(self.min_wr_delta) and float(self.min_wr_delta) > 100.0:
                reasons.append(
                    f"min_wr_delta={self.min_wr_delta} exceeds 100.0 under wr_representation=PERCENT_0_TO_100"
                )
            if self.max_wr_giveback is not None and _is_finite_non_negative(self.max_wr_giveback) and float(self.max_wr_giveback) > 100.0:
                reasons.append(
                    f"max_wr_giveback={self.max_wr_giveback} exceeds 100.0 under wr_representation=PERCENT_0_TO_100"
                )

        if self.min_paired_blocks < 10:
            reasons.append(f"min_paired_blocks must be >= 10, got {self.min_paired_blocks}")
        if not (0.0 < float(self.holm_alpha) <= 0.25):
            reasons.append(f"holm_alpha out of valid range (0, 0.25], got {self.holm_alpha}")
        if not _is_finite_non_negative(self.risk_budget_dollars) or float(self.risk_budget_dollars) <= 0.0:
            reasons.append(f"risk_budget_dollars must be > 0, got {self.risk_budget_dollars}")

        if reasons:
            return PolicyCompletenessResult(
                is_complete=False,
                status="INSUFFICIENT_EVIDENCE",
                reasons=tuple(reasons),
            )
        return PolicyCompletenessResult(is_complete=True, status="COMPLETE", reasons=())

    def to_dict(self) -> dict[str, Any]:
        return {
            "wr_representation": self.wr_representation,
            "retention_denominator_selector": self.retention_denominator_selector,
            "paired_block_unit_selector": self.paired_block_unit_selector,
            "mandatory_completeness_check": self.mandatory_completeness_check,
            "zero_fill_policy": self.zero_fill_policy,
            "min_wr_delta": self.min_wr_delta,
            "min_e_margin": self.min_e_margin,
            "min_direct_e_delta": self.min_direct_e_delta,
            "max_wr_giveback": self.max_wr_giveback,
            "max_opp_val_drop_usd": self.max_opp_val_drop_usd,
            "min_retention_pct": self.min_retention_pct,
            "max_unresolved_pct": self.max_unresolved_pct,
            "max_asymmetric_unresolved_pct": self.max_asymmetric_unresolved_pct,
            "min_paired_blocks": self.min_paired_blocks,
            "paired_test_name": self.paired_test_name,
            "holm_alpha": self.holm_alpha,
            "risk_budget_dollars": self.risk_budget_dollars,
        }

    @property
    def policy_json(self) -> str:
        return _canonical_json(self.to_dict())

    @property
    def policy_sha256(self) -> str:
        return _sha256_text(self.policy_json)


def build_owner_frozen_ig07_policy() -> CampaignEligibilityPolicy:
    """Return the exact 17-field Owner-frozen IG-07 policy verified for v3 campaigns."""
    return CampaignEligibilityPolicy(
        wr_representation="FRACTION_0_TO_1",
        retention_denominator_selector="BASELINE_DEPLOYED_FILLS",
        paired_block_unit_selector="GLOBEX_TRADING_DAY",
        mandatory_completeness_check=True,
        zero_fill_policy="INSUFFICIENT_EVIDENCE",
        min_wr_delta=0.04,
        min_e_margin=0.05,
        min_direct_e_delta=0.15,
        max_wr_giveback=0.02,
        max_opp_val_drop_usd=5.0,
        min_retention_pct=60.0,
        max_unresolved_pct=5.0,
        max_asymmetric_unresolved_pct=2.0,
        min_paired_blocks=10,
        paired_test_name="PAIRED_BLOCK_SIGN_FLIP_PERMUTATION",
        holm_alpha=0.1,
        risk_budget_dollars=250.0,
    )


def classify_campaign_window(
    decision_time_utc: int,
    *,
    frozen_at_utc: int,
    activated_at_utc: int,
    observation_cutoff_utc: int,
    campaign_end_utc: int | None = None,
    excluded_windows: Sequence[Any] = (),
    existing_window_tag: str | None = None,
) -> CampaignWindowClass:
    """Unified 6-state UTC eligibility classifier with sticky inspection precedence (Candidate v9 §3.2)."""
    ts = int(decision_time_utc)

    # 1. Sticky inspection check (highest precedence)
    if existing_window_tag == INSPECTED_OCT_DEC_2026_LABEL:
        return "INSPECTED_OCT_DEC_2026"
    if existing_window_tag == "INSPECTED_AD_HOC":
        return "INSPECTED_AD_HOC"
    if INSPECTED_OCT_DEC_2026_START_UTC <= ts < INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC:
        return "INSPECTED_OCT_DEC_2026"
    for entry in excluded_windows:
        if isinstance(entry, (list, tuple)):
            if len(entry) == 3:
                label, start_ts, end_ts = str(entry[0]), int(entry[1]), int(entry[2])
            elif len(entry) == 2:
                label, start_ts, end_ts = "INSPECTED_AD_HOC", int(entry[0]), int(entry[1])
            else:
                continue
            if start_ts <= ts < end_ts:
                return (
                    "INSPECTED_OCT_DEC_2026"
                    if label == INSPECTED_OCT_DEC_2026_LABEL
                    else "INSPECTED_AD_HOC"
                )

    # 2. Pre-window
    if ts < INSPECTED_OCT_DEC_2026_START_UTC:
        return "PRE_WINDOW"

    # 3. Pre-activation
    if ts < max(CLEAN_OOS_2027_START_UTC, int(frozen_at_utc), int(activated_at_utc)):
        return "PRE_ACTIVATION"

    # 4. Post-window
    if ts > int(observation_cutoff_utc) or (
        campaign_end_utc is not None and ts >= int(campaign_end_utc)
    ):
        return "POST_WINDOW"

    # 5. Clean OOS 2027+
    return "CLEAN_OOS_2027"


@dataclass(frozen=True)
class EvaluationCampaignRecord:
    """Frozen evaluation_campaigns record (SPEC §7.1, §8)."""

    campaign_id: str
    campaign_name: str
    status: Literal["DRAFT", "FROZEN", "EVALUATING", "COMPLETED", "ARCHIVED"]
    profile_id: str
    data_manifest_sha256: str
    schema_version: str
    champion_policy_id: str
    champion_policy_sha256: str
    challenger_policy_ids: tuple[str, ...]
    excluded_windows: tuple[Any, ...]
    eligibility_policy: CampaignEligibilityPolicy
    frozen_at_utc: int | None
    created_at_utc: int
    root_symbols: tuple[str, ...] = ()
    activated_at_utc: int | None = None
    campaign_end_utc: int | None = None
    provider: str = "topstepx"
    live_mode: bool = False
    source_kind: str = "native"
    archive_timeframe: str = "15m"

    def to_catalog_dict(self) -> dict[str, Any]:
        comp = self.eligibility_policy.validate_completeness()
        return {
            "campaign_id": self.campaign_id,
            "campaign_name": self.campaign_name,
            "status": self.status,
            "profile_id": self.profile_id,
            "data_manifest_sha256": self.data_manifest_sha256,
            "schema_version": self.schema_version,
            "champion_policy_id": self.champion_policy_id,
            "champion_policy_sha256": self.champion_policy_sha256,
            "challenger_policy_ids_json": json.dumps(list(self.challenger_policy_ids)),
            "excluded_windows_json": json.dumps(
                [list(w) if isinstance(w, tuple) else w for w in self.excluded_windows]
            ),
            "eligibility_policy_json": self.eligibility_policy.policy_json,
            "eligibility_policy_sha256": self.eligibility_policy.policy_sha256,
            "wr_representation": self.eligibility_policy.wr_representation,
            "retention_denominator_selector": self.eligibility_policy.retention_denominator_selector,
            "paired_block_unit_selector": self.eligibility_policy.paired_block_unit_selector,
            "mandatory_completeness_check": bool(self.eligibility_policy.mandatory_completeness_check),
            "policy_complete": comp.is_complete,
            "frozen_at_utc": self.frozen_at_utc,
            "created_at_utc": self.created_at_utc,
            "root_symbols_json": json.dumps(list(self.root_symbols)) if self.root_symbols else None,
            "activated_at_utc": self.activated_at_utc,
            "campaign_end_utc": self.campaign_end_utc,
            "provider": self.provider,
            "live_mode": self.live_mode,
            "source_kind": self.source_kind,
            "archive_timeframe": self.archive_timeframe,
        }


def freeze_evaluation_campaign(
    *,
    campaign_id: str,
    campaign_name: str,
    profile_id: str,
    data_manifest_sha256: str,
    schema_version: str,
    champion_policy_id: str,
    champion_policy_sha256: str,
    challenger_policy_ids: Sequence[str],
    eligibility_policy: CampaignEligibilityPolicy,
    extra_excluded_windows: Sequence[Any] = (),
    root_symbols: Sequence[str] = (),
    activated_at_utc: int | None = None,
    campaign_end_utc: int | None = None,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
    archive_timeframe: str = "15m",
    now_utc: int | None = None,
) -> EvaluationCampaignRecord:
    """Freeze an immutable evaluation campaign; fails closed if IG-07 policy is incomplete."""
    comp = eligibility_policy.validate_completeness()
    if not comp.is_complete:
        raise CampaignGovernanceError(
            "Cannot freeze campaign with incomplete IG-07 eligibility policy "
            f"(INSUFFICIENT_EVIDENCE): {'; '.join(comp.reasons)}"
        )
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    if any(isinstance(w, (list, tuple)) for w in extra_excluded_windows):
        excluded: tuple[Any, ...] = tuple(
            [
                (
                    INSPECTED_OCT_DEC_2026_LABEL,
                    INSPECTED_OCT_DEC_2026_START_UTC,
                    INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
                ),
                *[
                    tuple(w) if isinstance(w, list) else w
                    for w in extra_excluded_windows
                    if not (
                        isinstance(w, (list, tuple))
                        and len(w) == 3
                        and str(w[0]) == INSPECTED_OCT_DEC_2026_LABEL
                    )
                ],
            ]
        )
    else:
        excluded = tuple(dict.fromkeys([INSPECTED_OCT_DEC_2026_LABEL, *extra_excluded_windows]))
    return EvaluationCampaignRecord(
        campaign_id=campaign_id.strip(),
        campaign_name=campaign_name.strip(),
        status="FROZEN",
        profile_id=profile_id.strip(),
        data_manifest_sha256=data_manifest_sha256.strip(),
        schema_version=schema_version.strip(),
        champion_policy_id=champion_policy_id.strip(),
        champion_policy_sha256=champion_policy_sha256.strip(),
        challenger_policy_ids=tuple(p.strip() for p in challenger_policy_ids),
        excluded_windows=excluded,
        eligibility_policy=eligibility_policy,
        frozen_at_utc=ts,
        created_at_utc=ts,
        root_symbols=tuple(r.strip().upper() for r in root_symbols if r.strip()),
        activated_at_utc=int(activated_at_utc) if activated_at_utc is not None else None,
        campaign_end_utc=int(campaign_end_utc) if campaign_end_utc is not None else None,
        provider=provider.strip().lower(),
        live_mode=bool(live_mode),
        source_kind=source_kind.strip(),
        archive_timeframe=archive_timeframe.strip().lower(),
    )


def build_v3_fut_campaign(
    *,
    data_manifest_sha256: str,
    champion_policy_sha256: str,
    activated_at_utc: int | None = None,
    now_utc: int | None = None,
    extra_excluded_windows: Sequence[tuple[str, int, int]] = (),
) -> EvaluationCampaignRecord:
    """Build frozen ``camp_bt7h_v3_fut_2027q1`` campaign with open-ended 2027+ horizon (OD-1)."""
    from research.features.policies import (
        FUT_ROOTS,
        POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
        POLICY_ID_CHAMPION_V3_FUT,
    )
    from research.sim.profiles import PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX

    return freeze_evaluation_campaign(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        campaign_name="BT_7H v3 FUT Clean OOS 2027+",
        profile_id=PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX,
        data_manifest_sha256=data_manifest_sha256,
        schema_version="bt7h_v3",
        champion_policy_id=POLICY_ID_CHAMPION_V3_FUT,
        champion_policy_sha256=champion_policy_sha256,
        challenger_policy_ids=(POLICY_ID_CHAL_V3_FUT_GATE_STRICT,),
        eligibility_policy=build_owner_frozen_ig07_policy(),
        extra_excluded_windows=[
            (
                INSPECTED_OCT_DEC_2026_LABEL,
                INSPECTED_OCT_DEC_2026_START_UTC,
                INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
            ),
            *extra_excluded_windows,
        ],
        root_symbols=FUT_ROOTS,
        activated_at_utc=activated_at_utc,
        campaign_end_utc=None,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        archive_timeframe="15m",
        now_utc=now_utc,
    )


def build_v3_fx_campaign(
    *,
    data_manifest_sha256: str,
    champion_policy_sha256: str,
    activated_at_utc: int | None = None,
    now_utc: int | None = None,
    extra_excluded_windows: Sequence[tuple[str, int, int]] = (),
) -> EvaluationCampaignRecord:
    """Build frozen ``camp_bt7h_v3_fx_2027q1`` campaign with open-ended 2027+ horizon (OD-1)."""
    from research.features.policies import (
        FX_ROOTS,
        POLICY_ID_CHAL_V3_FX_TM405_ALIGN,
        POLICY_ID_CHAMPION_V3_FX,
    )
    from research.sim.profiles import PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX

    return freeze_evaluation_campaign(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
        campaign_name="BT_7H v3 FX Clean OOS 2027+",
        profile_id=PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX,
        data_manifest_sha256=data_manifest_sha256,
        schema_version="bt7h_v3",
        champion_policy_id=POLICY_ID_CHAMPION_V3_FX,
        champion_policy_sha256=champion_policy_sha256,
        challenger_policy_ids=(POLICY_ID_CHAL_V3_FX_TM405_ALIGN,),
        eligibility_policy=build_owner_frozen_ig07_policy(),
        extra_excluded_windows=[
            (
                INSPECTED_OCT_DEC_2026_LABEL,
                INSPECTED_OCT_DEC_2026_START_UTC,
                INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
            ),
            *extra_excluded_windows,
        ],
        root_symbols=FX_ROOTS,
        activated_at_utc=activated_at_utc,
        campaign_end_utc=None,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        archive_timeframe="15m",
        now_utc=now_utc,
    )


@dataclass(frozen=True)
class OpportunityOutcomeRow:
    """Single opportunity-level evaluation record for Option A metrics and missingness checks."""

    opportunity_id: str
    event_id: str
    group_id: str
    policy_id: str
    decision_time_utc: int
    block_key: str
    week_key: str
    status: Literal["FILLED", "NO_FILL", "DATA_UNRESOLVED"]
    net_pnl_dollars: float | None = None
    net_r_deployed: float | None = None
    unresolved_reason: str | None = None
    window_tag: str | None = None


@dataclass(frozen=True)
class CleanOOSFilterResult:
    """Result of permanently excluding INSPECTED_OCT_DEC_2026 from clean OOS counts."""

    clean_rows: tuple[OpportunityOutcomeRow, ...]
    excluded_rows: tuple[OpportunityOutcomeRow, ...]
    excluded_window_label: str = INSPECTED_OCT_DEC_2026_LABEL


def is_in_inspected_oct_dec_2026(row: OpportunityOutcomeRow) -> bool:
    """Return True if row falls inside the permanently excluded Oct-Dec 2026 inspection window."""
    if row.window_tag == INSPECTED_OCT_DEC_2026_LABEL:
        return True
    return INSPECTED_OCT_DEC_2026_START_UTC <= int(row.decision_time_utc) <= INSPECTED_OCT_DEC_2026_END_UTC


def filter_clean_oos_records(rows: Sequence[OpportunityOutcomeRow]) -> CleanOOSFilterResult:
    """Permanently exclude INSPECTED_OCT_DEC_2026 observations from clean OOS evaluation."""
    clean: list[OpportunityOutcomeRow] = []
    excluded: list[OpportunityOutcomeRow] = []
    for row in rows:
        if is_in_inspected_oct_dec_2026(row):
            excluded.append(row)
        else:
            clean.append(row)
    return CleanOOSFilterResult(clean_rows=tuple(clean), excluded_rows=tuple(excluded))


@dataclass(frozen=True)
class CommonUniverseAudit:
    """Common-universe missingness and anti-deletion audit (SPEC §7.4 rule 5)."""

    status: Literal["OK", "INSUFFICIENT_EVIDENCE"]
    common_offered_ids: tuple[str, ...]
    adequately_observed_ids: tuple[str, ...]
    champion_unresolved_ids: tuple[str, ...]
    challenger_unresolved_ids: tuple[str, ...]
    champion_unresolved_pct: float
    challenger_unresolved_pct: float
    combined_unresolved_pct: float
    asymmetric_unresolved_gap_pct: float
    reasons: tuple[str, ...]


def _index_unique_opportunity_rows(
    rows: Sequence[OpportunityOutcomeRow],
    arm_label: str,
) -> dict[str, OpportunityOutcomeRow]:
    indexed: dict[str, OpportunityOutcomeRow] = {}
    for row in rows:
        if row.opportunity_id in indexed:
            raise CampaignGovernanceError(
                f"Duplicate opportunity_id {row.opportunity_id!r} in {arm_label}_rows"
            )
        indexed[row.opportunity_id] = row
    return indexed


def evaluate_common_universe_missingness(
    *,
    common_universe_opportunity_ids: Sequence[str],
    champion_rows: Sequence[OpportunityOutcomeRow],
    challenger_rows: Sequence[OpportunityOutcomeRow],
    policy: CampaignEligibilityPolicy,
) -> CommonUniverseAudit:
    """Enforce common-universe anti-deletion and unresolved missingness caps (SPEC §7.4).

    Rules:
    - DATA_UNRESOLVED must remain NULL (net_pnl_dollars is None); zeroing unresolved rows is forbidden.
    - Policy-specific omission/deletion of opportunities present in the pre-frozen common universe
      raises PolicySpecificDeletionError.
    - Missingness > max_unresolved_pct or asymmetric gap > max_asymmetric_unresolved_pct yields
      INSUFFICIENT_EVIDENCE.
    """
    champ_map = _index_unique_opportunity_rows(champion_rows, "champion")
    chal_map = _index_unique_opportunity_rows(challenger_rows, "challenger")

    comp = policy.validate_completeness()
    if not comp.is_complete:
        return CommonUniverseAudit(
            status="INSUFFICIENT_EVIDENCE",
            common_offered_ids=tuple(common_universe_opportunity_ids),
            adequately_observed_ids=(),
            champion_unresolved_ids=(),
            challenger_unresolved_ids=(),
            champion_unresolved_pct=0.0,
            challenger_unresolved_pct=0.0,
            combined_unresolved_pct=0.0,
            asymmetric_unresolved_gap_pct=0.0,
            reasons=comp.reasons,
        )

    universe = tuple(dict.fromkeys(common_universe_opportunity_ids))
    if not universe:
        return CommonUniverseAudit(
            status="INSUFFICIENT_EVIDENCE",
            common_offered_ids=(),
            adequately_observed_ids=(),
            champion_unresolved_ids=(),
            challenger_unresolved_ids=(),
            champion_unresolved_pct=0.0,
            challenger_unresolved_pct=0.0,
            combined_unresolved_pct=0.0,
            asymmetric_unresolved_gap_pct=0.0,
            reasons=("Empty common offered universe",),
        )

    missing_champ = [oid for oid in universe if oid not in champ_map]
    missing_chal = [oid for oid in universe if oid not in chal_map]
    if missing_champ or missing_chal:
        raise PolicySpecificDeletionError(
            "Policy-specific deletion from pre-frozen common universe is strictly prohibited: "
            f"missing_champion={missing_champ[:5]}, missing_challenger={missing_chal[:5]}"
        )

    for label, row_map in (("champion", champ_map), ("challenger", chal_map)):
        for oid in universe:
            row = row_map[oid]
            if row.status == "DATA_UNRESOLVED" and row.net_pnl_dollars is not None:
                raise CampaignGovernanceError(
                    f"DATA_UNRESOLVED row {oid} ({label}) must persist as NULL, never zeroed/filled "
                    f"(got net_pnl_dollars={row.net_pnl_dollars!r})"
                )

    champ_unres = tuple(oid for oid in universe if champ_map[oid].status == "DATA_UNRESOLVED")
    chal_unres = tuple(oid for oid in universe if chal_map[oid].status == "DATA_UNRESOLVED")
    unres_union = set(champ_unres) | set(chal_unres)
    adequately_observed = tuple(oid for oid in universe if oid not in unres_union)

    n_total = len(universe)
    champ_pct = 100.0 * len(champ_unres) / n_total
    chal_pct = 100.0 * len(chal_unres) / n_total
    combined_pct = 100.0 * len(unres_union) / n_total
    asym_gap = abs(champ_pct - chal_pct)

    reasons: list[str] = []
    max_unres = float(policy.max_unresolved_pct)  # type: ignore[arg-type]
    if combined_pct > max_unres:
        reasons.append(
            f"combined_unresolved_pct={combined_pct:.2f}% exceeds max_unresolved_pct={max_unres:.2f}%"
        )
    if asym_gap > float(policy.max_asymmetric_unresolved_pct):
        reasons.append(
            f"asymmetric_unresolved_gap_pct={asym_gap:.2f}% exceeds "
            f"max_asymmetric_unresolved_pct={policy.max_asymmetric_unresolved_pct:.2f}%"
        )

    return CommonUniverseAudit(
        status="INSUFFICIENT_EVIDENCE" if reasons else "OK",
        common_offered_ids=universe,
        adequately_observed_ids=adequately_observed,
        champion_unresolved_ids=champ_unres,
        challenger_unresolved_ids=chal_unres,
        champion_unresolved_pct=round(champ_pct, 6),
        challenger_unresolved_pct=round(chal_pct, 6),
        combined_unresolved_pct=round(combined_pct, 6),
        asymmetric_unresolved_gap_pct=round(asym_gap, 6),
        reasons=tuple(reasons),
    )


@dataclass(frozen=True)
class OptionAMetrics:
    """Disentangled Option A primary & guardrail metrics (SPEC §7.4 rule 2)."""

    policy_id: str
    n_common_offered: int
    deployed_fills: int
    net_wins: int
    wr_representation: str
    deployed_wr: float | None
    deployed_net_e_r: float | None
    deployed_net_e_dollars: float | None
    offered_opp_net_dollars: float
    opportunity_budget_return: float
    retention_denominator_selector: str
    opportunity_retention_pct: float | None
    zero_fill_triggered: bool


def compute_option_a_metrics(
    *,
    policy_id: str,
    rows: Sequence[OpportunityOutcomeRow],
    n_common_offered: int,
    baseline_deployed_fills: int | None,
    eligibility_policy: CampaignEligibilityPolicy,
) -> OptionAMetrics:
    """Compute disentangled Option A metrics over adequately observed common-universe rows."""
    comp = eligibility_policy.validate_completeness()
    if not comp.is_complete:
        raise CampaignGovernanceError(
            f"Cannot compute Option A metrics with incomplete IG-07 policy: {'; '.join(comp.reasons)}"
        )
    if n_common_offered <= 0:
        raise ValueError("n_common_offered must be > 0")

    filled = [r for r in rows if r.status == "FILLED"]
    for r in filled:
        if r.net_pnl_dollars is None or r.net_r_deployed is None:
            raise ValueError(f"FILLED row {r.opportunity_id} missing net_pnl_dollars or net_r_deployed")

    deployed_fills = len(filled)
    net_wins = sum(1 for r in filled if float(r.net_pnl_dollars) > 0.0)  # type: ignore[arg-type]
    total_net_dollars = sum(float(r.net_pnl_dollars) for r in filled)  # type: ignore[arg-type]

    wr_rep = str(eligibility_policy.wr_representation)
    ret_sel = str(eligibility_policy.retention_denominator_selector)
    risk_budget = float(eligibility_policy.risk_budget_dollars)

    offered_opp_net_dollars = total_net_dollars / float(n_common_offered)
    opportunity_budget_return = offered_opp_net_dollars / risk_budget

    if deployed_fills == 0:
        deployed_wr = None
        deployed_net_e_r = None
        deployed_net_e_dollars = None
        zero_fill_triggered = True
    else:
        raw_wr = net_wins / float(deployed_fills)
        deployed_wr = raw_wr * 100.0 if wr_rep == "PERCENT_0_TO_100" else raw_wr
        deployed_net_e_r = sum(float(r.net_r_deployed) for r in filled) / float(deployed_fills)  # type: ignore[arg-type]
        deployed_net_e_dollars = total_net_dollars / float(deployed_fills)
        zero_fill_triggered = False

    if ret_sel == "BASELINE_DEPLOYED_FILLS":
        if baseline_deployed_fills is None or baseline_deployed_fills <= 0:
            retention_pct = None
        else:
            retention_pct = 100.0 * float(deployed_fills) / float(baseline_deployed_fills)
    else:
        retention_pct = 100.0 * float(deployed_fills) / float(n_common_offered)

    return OptionAMetrics(
        policy_id=policy_id,
        n_common_offered=n_common_offered,
        deployed_fills=deployed_fills,
        net_wins=net_wins,
        wr_representation=wr_rep,
        deployed_wr=deployed_wr,
        deployed_net_e_r=deployed_net_e_r,
        deployed_net_e_dollars=deployed_net_e_dollars,
        offered_opp_net_dollars=offered_opp_net_dollars,
        opportunity_budget_return=opportunity_budget_return,
        retention_denominator_selector=ret_sel,
        opportunity_retention_pct=retention_pct,
        zero_fill_triggered=zero_fill_triggered,
    )


def compute_approval_bundle_sha256(
    *,
    policy_spec_sha256: str,
    schema_version: str,
    campaign_policy_sha256: str,
    profile_sha256: str,
    data_manifest_sha256: str,
) -> str:
    """Compute SHA-256 hash binding approval to policy, schema, campaign, profile, and data manifest (SPEC §7.5)."""
    payload = _canonical_json(
        {
            "policy_spec_sha256": policy_spec_sha256.strip(),
            "schema_version": schema_version.strip(),
            "campaign_policy_sha256": campaign_policy_sha256.strip(),
            "profile_sha256": profile_sha256.strip(),
            "data_manifest_sha256": data_manifest_sha256.strip(),
        }
    )
    return _sha256_text(payload)


@dataclass(frozen=True)
class StrategyRegistryRecord:
    """Single promotion state-machine record (SPEC §7.5, S03b)."""

    registry_entry_id: str
    campaign_id: str
    policy_id: str
    policy_spec_sha256: str
    schema_version: str
    profile_id: str
    profile_sha256: str
    data_manifest_sha256: str
    campaign_policy_sha256: str
    state: PromotionState = "EVALUATING"
    approval_bundle_sha256: str | None = None
    approved_by: str | None = None
    transition_reason: str = "Initialized in EVALUATING"
    transition_history: tuple[dict[str, Any], ...] = ()
    updated_at_utc: int = 0

    def expected_bundle_sha256(self) -> str:
        return compute_approval_bundle_sha256(
            policy_spec_sha256=self.policy_spec_sha256,
            schema_version=self.schema_version,
            campaign_policy_sha256=self.campaign_policy_sha256,
            profile_sha256=self.profile_sha256,
            data_manifest_sha256=self.data_manifest_sha256,
        )

    def transition(
        self,
        next_state: PromotionState,
        *,
        reason: str,
        approved_by: str | None = None,
        expected_bundle_sha256: str | None = None,
        now_utc: int | None = None,
    ) -> StrategyRegistryRecord:
        """Advance strictly along the single allowed state-machine path."""
        allowed = ALLOWED_STATE_TRANSITIONS.get(self.state, frozenset())
        if next_state not in allowed:
            raise InvalidStateTransitionError(
                f"Illegal promotion transition {self.state} -> {next_state} "
                f"(allowed from {self.state}: {sorted(allowed)})"
            )
        if not reason.strip():
            raise CampaignGovernanceError("Transition reason must be non-empty")

        ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
        computed_bundle = self.expected_bundle_sha256()
        new_bundle_sha = self.approval_bundle_sha256
        new_approver = self.approved_by

        if next_state == "APPROVED":
            if not approved_by or not approved_by.strip():
                raise CampaignGovernanceError("APPROVED transition requires non-empty human approved_by")
            if expected_bundle_sha256 is not None and expected_bundle_sha256.strip() != computed_bundle:
                raise ApprovalHashMismatchError(
                    f"Approval bundle SHA-256 mismatch: expected={expected_bundle_sha256}, "
                    f"computed={computed_bundle}"
                )
            new_bundle_sha = computed_bundle
            new_approver = approved_by.strip()

        if next_state == "ACTIVE":
            if not self.approval_bundle_sha256 or not self.approved_by:
                raise ApprovalHashMismatchError(
                    "ACTIVE transition requires prior SHA-256 bound human APPROVED state"
                )
            live_sha = (
                computed_bundle
                if expected_bundle_sha256 is None
                else expected_bundle_sha256.strip()
            )
            if live_sha != self.approval_bundle_sha256 or computed_bundle != self.approval_bundle_sha256:
                raise ApprovalHashMismatchError(
                    f"Cannot activate: live bundle SHA-256 ({live_sha}) does not match "
                    f"approved SHA-256 ({self.approval_bundle_sha256})"
                )

        hist_entry = {
            "from_state": self.state,
            "to_state": next_state,
            "reason": reason.strip(),
            "approved_by": new_approver if next_state == "APPROVED" else None,
            "approval_bundle_sha256": new_bundle_sha if next_state in {"APPROVED", "ACTIVE"} else None,
            "timestamp_utc": ts,
        }
        return replace(
            self,
            state=next_state,
            approval_bundle_sha256=new_bundle_sha,
            approved_by=new_approver,
            transition_reason=reason.strip(),
            transition_history=(*self.transition_history, hist_entry),
            updated_at_utc=ts,
        )

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "registry_entry_id": self.registry_entry_id,
            "campaign_id": self.campaign_id,
            "policy_id": self.policy_id,
            "policy_spec_sha256": self.policy_spec_sha256,
            "schema_version": self.schema_version,
            "profile_id": self.profile_id,
            "profile_sha256": self.profile_sha256,
            "data_manifest_sha256": self.data_manifest_sha256,
            "campaign_policy_sha256": self.campaign_policy_sha256,
            "state": self.state,
            "approval_bundle_sha256": self.approval_bundle_sha256,
            "approved_by": self.approved_by,
            "transition_reason": self.transition_reason,
            "transition_history_json": json.dumps(list(self.transition_history), sort_keys=True),
            "updated_at_utc": self.updated_at_utc,
        }


def evaluate_option_a_truth_case(
    *,
    policy: CampaignEligibilityPolicy,
    champion_metrics: OptionAMetrics,
    challenger_metrics: OptionAMetrics,
    cost_stress_2x_survived: bool,
    ambiguity_100pct_survived: bool,
    dll_breach_count: int,
    mll_blown: bool,
    readiness_floor_met: bool,
    missingness_audit_ok: bool,
) -> tuple[Literal["STATISTICALLY_ELIGIBLE", "REJECTED", "INSUFFICIENT_EVIDENCE"], tuple[str, ...]]:
    """Evaluate Option A primary conjunction + both guardrails + safety invariants (SPEC §7.4, S03b).

    Returns one of the three canonical post-EVALUATING outcomes and diagnostic reasons.
    """
    comp = policy.validate_completeness()
    if not comp.is_complete:
        return "INSUFFICIENT_EVIDENCE", comp.reasons

    if not readiness_floor_met:
        return "INSUFFICIENT_EVIDENCE", ("Readiness floor not met",)
    if not missingness_audit_ok:
        return "INSUFFICIENT_EVIDENCE", ("Common-universe missingness audit failed",)

    if champion_metrics.zero_fill_triggered or challenger_metrics.zero_fill_triggered:
        return "INSUFFICIENT_EVIDENCE", (
            f"Zero deployed fills encountered (zero_fill_policy={policy.zero_fill_policy})",
        )

    if (
        champion_metrics.deployed_wr is None
        or challenger_metrics.deployed_wr is None
        or champion_metrics.deployed_net_e_r is None
        or challenger_metrics.deployed_net_e_r is None
        or challenger_metrics.opportunity_retention_pct is None
    ):
        return "INSUFFICIENT_EVIDENCE", ("Required Option A metric is NULL/not estimable",)

    reasons: list[str] = []

    if dll_breach_count > 0:
        reasons.append(f"Topstep $1,000 DLL breached ({dll_breach_count} times)")
    if mll_blown:
        reasons.append("Topstep $2,000 MLL blown")
    if not cost_stress_2x_survived:
        reasons.append("Failed 2.0x cost-stress survival check")
    if not ambiguity_100pct_survived:
        reasons.append("Failed 100% pessimistic 1m ambiguity survival check")

    # Option A primary conjunction (two paths)
    wr_delta = challenger_metrics.deployed_wr - champion_metrics.deployed_wr
    e_r_delta = challenger_metrics.deployed_net_e_r - champion_metrics.deployed_net_e_r

    min_wr_delta = float(policy.min_wr_delta)  # type: ignore[arg-type]
    min_e_margin = float(policy.min_e_margin)  # type: ignore[arg-type]
    min_direct_e_delta = float(policy.min_direct_e_delta)  # type: ignore[arg-type]
    max_wr_giveback = float(policy.max_wr_giveback)  # type: ignore[arg-type]

    path_wr_led = (wr_delta >= min_wr_delta) and (e_r_delta >= min_e_margin)
    path_ev_led = (e_r_delta >= min_direct_e_delta) and (wr_delta >= -max_wr_giveback)
    if not (path_wr_led or path_ev_led):
        reasons.append(
            f"Option A primary conjunction failed (wr_delta={wr_delta:.4f}, e_r_delta={e_r_delta:.4f})"
        )

    # Both non-bypassable guardrails
    opp_val_delta = (
        challenger_metrics.offered_opp_net_dollars - champion_metrics.offered_opp_net_dollars
    )
    max_opp_drop = float(policy.max_opp_val_drop_usd)  # type: ignore[arg-type]
    min_ret = float(policy.min_retention_pct)  # type: ignore[arg-type]

    if opp_val_delta < -max_opp_drop:
        reasons.append(
            f"Guardrail 1 failed: offered_opp_net_dollars_delta={opp_val_delta:.4f} < -{max_opp_drop:.4f}"
        )
    if challenger_metrics.opportunity_retention_pct < min_ret:
        reasons.append(
            f"Guardrail 2 failed: opportunity_retention_pct={challenger_metrics.opportunity_retention_pct:.2f}% < {min_ret:.2f}%"
        )

    if reasons:
        return "REJECTED", tuple(reasons)
    return "STATISTICALLY_ELIGIBLE", ()


def persist_wp5a_records(
    config: ArchiveConfig,
    *,
    filename: str,
    evaluation_campaigns: Sequence[dict[str, Any]] = (),
    trial_ledger_entries: Sequence[dict[str, Any]] = (),
    strategy_registry_entries: Sequence[dict[str, Any]] = (),
    evaluation_runs: Sequence[dict[str, Any]] = (),
) -> None:
    """Persist WP5A-Harness records as JSON under warehouse/eval/ and project to DuckDB."""
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        payload = {
            "evaluation_campaigns": list(evaluation_campaigns),
            "trial_ledger_entries": list(trial_ledger_entries),
            "strategy_registry_entries": list(strategy_registry_entries),
            "evaluation_runs": list(evaluation_runs),
        }
        _atomic_write_json(config.eval_dir / filename, payload)

        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            for row in evaluation_campaigns:
                project_evaluation_campaign_to_catalog(conn, row)
            for row in trial_ledger_entries:
                project_trial_ledger_to_catalog(conn, row)
            for row in strategy_registry_entries:
                project_strategy_registry_to_catalog(conn, row)
            for row in evaluation_runs:
                project_evaluation_run_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()
