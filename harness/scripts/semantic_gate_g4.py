"""G4.5 Finding Triage & Disposition Advisor — Phase 1 (Advisory-Only, V7).

Standalone advisory profile reusing low-level helpers from `semantic_gate.py` without
altering G0.5b policy, CLI, cooldown leases, or telemetry-loss semantics.

Key invariants (CANDIDATE_REVISION_V7):
  - Advisory-only: zero authority over G4 2-pass review verdicts or G5 receipts.
  - Frozen 4-question rubric (`FROZEN_G4_RUBRIC_V1_SHA256`), exact 10-key threshold
    policy, 5-row first-match router, and 100% wire parity with `semantic_gate.py:687-835`
    (including the finite `[0.0, 1.0]` range guard on `triage_route.confidence` ahead of
    `+/-0.02` tolerance).
  - Single 10-point locked final-admission predicate (`authorize_and_consume_send_permit`)
    operating on one locked snapshot of `paid-deployment-binding.json` under
    `paid-deployment-binding.lock` (`trusted_local_operator_v1`).
  - Supervisor-owned `atomic_link_publish` under reservation lock with immutable terminal
    states (`COMMITTED_IN_BUDGET`, `EXPIRED_LATE_PUBLISH`, `AMBIGUOUS_SEND_CRASHED`,
    `REVOKED_BEFORE_SEND`) and zero resurrection of crash-between-link-and-marker files.
  - One absolute `time.monotonic()` cutoff (`--call-cutoff-mono`) shared across parent and
    child processes (`QueryPerformanceCounter`/`QueryPerformanceFrequency` on Windows,
    `CLOCK_MONOTONIC` on POSIX), recomputed post-`Popen()` wait, bounded teardown, and
    immutable admission-day (`charged_utc_day`) debit accounting keyed by
    `sha256(f"{gcp_project_number}|{binding_id}")[:12]` (stable across API key rotation).
  - Phase 1 real-shadow observations unconditionally record
    `exposure_cohort = "visibility_unverified"` (`DR-003` deferral of `shadow_unseen`).
"""

from __future__ import annotations

import argparse
import contextlib
import fnmatch
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:
    from harness.scripts import semantic_gate as sg
    from harness.scripts import task_runner
except ImportError:
    import semantic_gate as sg
    import task_runner

SCHEMA_VERSION = "1.0.0"
OBSERVATION_SCHEMA_VERSION = "1.0.0"
G4_CRITERIA_VERSION = "1.0.0"
PROJECTION_VERSION = "1.0.0-structured-only"
APPROVED_DATA_CLASSES: tuple[str, ...] = ("g4_finding_structured_metadata_v1",)
APPROVED_RECIPIENT = "generativelanguage.googleapis.com/v1beta"
PROVIDER_NAME = "google_genai"

FROZEN_G4_RUBRIC_V1_SHA256 = "bae907be5b5fc5f2ee28d737994a7d04fc8e3afa24e93d4fe8c4d8da5a769793"

BINDING_FILENAME = "paid-deployment-binding.json"
BINDING_LOCK_FILENAME = "paid-deployment-binding.lock"
TELEMETRY_LOSS_G4_FILENAME = "telemetry-loss-g4.jsonl"
MAX_PROJECTION_BYTES = 1024

EXPECTED_G4_QUESTION_KEYS = frozenset(
    {
        "defect_impact_tier",
        "in_packet_scope",
        "is_actionable_defect",
        "triage_route",
    }
)
NOUL_G4_QUESTION_KEYS = frozenset({"in_packet_scope", "is_actionable_defect"})
EXPECTED_G4_CHOICE_KEYS = frozenset(
    {"escalate_human", "fix_in_peer", "refute_with_evidence", "replan_packet"}
)
EXPECTED_G4_SCORE_KEYS = frozenset({"0", "1", "2", "3"})

LOCAL_CONSERVATIVE_PRECEDENCE: tuple[str, ...] = (
    "escalate_human",
    "replan_packet",
    "fix_in_peer",
    "refute_with_evidence",
)
FINDING_LAYER_PRECEDENCE: tuple[str, ...] = (
    "layer:harness",
    "layer:config",
    "layer:ws",
    "layer:storage",
    "layer:services",
    "layer:api",
    "layer:engine",
    "layer:models",
    "layer:frontend",
    "layer:research",
    "layer:backend",
    "layer:tests",
    "layer:other",
)

ALLOWED_SEVERITIES = frozenset({"critical", "high", "medium", "low", "info"})
ALLOWED_CATEGORIES = frozenset(
    {
        "correctness",
        "concurrency",
        "security",
        "persistence",
        "readiness",
        "outbound_data_policy",
        "artifact_integrity",
        "error_handling",
        "test_quality",
        "spec_adherence",
        "other",
    }
)
VALID_G4_MODES = frozenset({"disabled", "advisory_with_fallback"})
VALID_G4_OUTBOUND_POLICIES = frozenset({"synthetic_only", "redacted_g4_allowed"})
ELIGIBLE_LEDGER_STATES = frozenset({"ACTIVE_PEER_G1", "NEEDS_REPLAN"})
INELIGIBLE_LEDGER_STATES = frozenset(
    {
        "PAUSED_USAGE_SEMANTICS_MISMATCH",
        "PAUSED_BUDGET",
        "STALE_RESERVATION",
        "ESCALATE_TO_HUMAN",
        "VERIFIED",
        "READY_FOR_ACCEPTANCE",
        "BLOCKED",
        "BLOCKED_AUTH",
        "BLOCKED_BRIEF",
        "BLOCKED_INFRA",
    }
)
TERMINAL_RESERVATION_STATES = frozenset(
    {
        "COMMITTED_IN_BUDGET",
        "EXPIRED_LATE_PUBLISH",
        "AMBIGUOUS_SEND_CRASHED",
        "REVOKED_BEFORE_SEND",
    }
)

REQUIRED_G4_POLICY_KEYS = frozenset(
    {
        "schema_version",
        "mode",
        "outbound_data_policy",
        "model",
        "g4_criteria_version",
        "projection_version",
        "thresholds_version",
        "deployment_binding_id",
        "synthetic_manifest_path",
        "synthetic_manifest_sha256",
        "provider_wall_deadline_sec",
        "teardown_margin_sec",
        "publish_reserve_sec",
        "min_provider_call_sec",
        "half_open_lease_sec",
        "reservation_lease_sec",
        "observer_total_wall_deadline_sec",
        "cooldown_sec_402",
        "cooldown_sec_429",
        "cooldown_sec_5xx",
        "max_findings_per_run",
        "max_calls_per_attempt",
        "max_calls_per_root_task",
        "max_calls_per_utc_day",
        "max_input_bytes_per_utc_day",
        "max_estimated_spend_usd_per_utc_day",
        "estimated_call_cost_usd",
        "thresholds",
    }
)
REQUIRED_G4_THRESHOLD_KEYS = frozenset(
    {
        "min_escalate_choice_confidence",
        "escalate_impact_floor",
        "escalate_scope_floor",
        "replan_choice_confidence",
        "replan_impact_floor",
        "actionable_fix_floor",
        "in_scope_fix_floor",
        "min_refute_choice_confidence",
        "max_refute_scope_or_actionable",
        "max_refute_impact",
    }
)

SYNTHETIC_LIMIT_KEYS: tuple[str, ...] = (
    "max_calls_per_utc_day",
    "max_input_bytes_per_utc_day",
    "max_estimated_spend_usd_per_utc_day",
)
TRIAGE_LIMIT_KEYS: tuple[str, ...] = (
    "max_calls_per_attempt",
    "max_calls_per_root_task",
    "max_calls_per_utc_day",
    "max_input_bytes_per_utc_day",
    "max_estimated_spend_usd_per_utc_day",
)

HEX64_RE = sg.HEX64_RE
SAFE_ID_RE = sg.SAFE_ID_RE
WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:")


class G4PolicyError(sg.SemanticPolicyError):
    """Raised when harness/semantic-gate-g4-policy.json fails strict validation."""


class G4ProvenanceError(ValueError):
    """Raised when real G4 attempt provenance/readiness/tracker verification fails."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class G4ScopeError(ValueError):
    """Raised when real G4 finding scope/projection fails closed."""


class G4LockTimeoutError(TimeoutError):
    """Raised when a bounded monotonic lock acquisition times out."""


@dataclass(frozen=True)
class G4Thresholds:
    min_escalate_choice_confidence: float
    escalate_impact_floor: float
    escalate_scope_floor: float
    replan_choice_confidence: float
    replan_impact_floor: float
    actionable_fix_floor: float
    in_scope_fix_floor: float
    min_refute_choice_confidence: float
    max_refute_scope_or_actionable: float
    max_refute_impact: float

    def to_dict(self) -> dict[str, float]:
        return {
            "min_escalate_choice_confidence": self.min_escalate_choice_confidence,
            "escalate_impact_floor": self.escalate_impact_floor,
            "escalate_scope_floor": self.escalate_scope_floor,
            "replan_choice_confidence": self.replan_choice_confidence,
            "replan_impact_floor": self.replan_impact_floor,
            "actionable_fix_floor": self.actionable_fix_floor,
            "in_scope_fix_floor": self.in_scope_fix_floor,
            "min_refute_choice_confidence": self.min_refute_choice_confidence,
            "max_refute_scope_or_actionable": self.max_refute_scope_or_actionable,
            "max_refute_impact": self.max_refute_impact,
        }


@dataclass(frozen=True)
class G4Policy:
    """Standalone G4.5 policy implementing the adapter protocol for semantic_gate helpers.

    Exposes `.model`, `.provider_wall_deadline_sec`, `.cooldown_sec_402`,
    `.cooldown_sec_429`, `.cooldown_sec_5xx`, and `.half_open_lease_sec` for direct
    compatibility with `semantic_gate.call_gemini_decision_provider` and
    `semantic_gate.classify_http_status`.
    """

    schema_version: str
    mode: str
    outbound_data_policy: str
    model: str
    g4_criteria_version: str
    projection_version: str
    thresholds_version: str
    deployment_binding_id: str
    synthetic_manifest_path: str
    synthetic_manifest_sha256: str
    provider_wall_deadline_sec: float
    teardown_margin_sec: float
    publish_reserve_sec: float
    min_provider_call_sec: float
    half_open_lease_sec: float
    reservation_lease_sec: float
    observer_total_wall_deadline_sec: float
    cooldown_sec_402: float
    cooldown_sec_429: float
    cooldown_sec_5xx: float
    max_findings_per_run: int
    max_calls_per_attempt: int
    max_calls_per_root_task: int
    max_calls_per_utc_day: int
    max_input_bytes_per_utc_day: int
    max_estimated_spend_usd_per_utc_day: float
    estimated_call_cost_usd: float
    thresholds: G4Thresholds


@dataclass(frozen=True)
class G4CanonicalDecisions:
    in_packet_scope_prob: float
    is_actionable_defect_prob: float
    impact_expected_score: float
    wire_choice: str
    local_choice: str
    c_route: float
    triage_route_probabilities: dict[str, float]
    impact_probabilities: dict[str, float]
    usage: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "in_packet_scope_prob": self.in_packet_scope_prob,
            "is_actionable_defect_prob": self.is_actionable_defect_prob,
            "impact_expected_score": self.impact_expected_score,
            "wire_choice": self.wire_choice,
            "local_choice": self.local_choice,
            "c_route": self.c_route,
            "triage_route_probabilities": dict(self.triage_route_probabilities),
            "impact_probabilities": dict(self.impact_probabilities),
            "usage": dict(self.usage),
        }


@dataclass(frozen=True)
class CanonicalAttemptContext:
    canonical_out_dir: Path
    canonical_attempt_key: str
    root_task_id: str
    task_id: str
    packet_version: int
    actual_packet_sha256: str
    exact_packet_epoch: str
    revision_sha: str
    consolidated_review_sha256: str
    ledger_sha256: str
    tracker_sha256: str
    readiness_sha256: str
    ledger_counters_snapshot: dict[str, Any]
    review_data: dict[str, Any]
    readiness_data: dict[str, Any]
    eligible_findings: list[dict[str, Any]]
    eligible_finding_roster: list[dict[str, str]]


@dataclass(frozen=True)
class AdmissionResult:
    allowed: bool
    status_code: str
    reason: str | None = None
    binding_snapshot: dict[str, Any] | None = None
    billing_account_scope: str | None = None
    verified_policy: G4Policy | None = None
    verified_rubric: dict[str, Any] | None = None


@dataclass(frozen=True)
class CommitResult:
    reservation_state: str
    is_live_evaluated: bool
    replayed: bool
    status_code: str
    embargo_artifact_sha256: str | None = None


# ---------------------------------------------------------------------------
# Policy & Frozen Rubric Validation (V5 §2.1, V6 §2.1, V7 §2)
# ---------------------------------------------------------------------------


def _require_non_empty_str(mapping: dict[str, Any], key: str) -> str:
    val = mapping.get(key)
    if not isinstance(val, str) or not val.strip():
        raise G4PolicyError(f"G4 policy field '{key}' must be a non-empty string.")
    return val.strip()


def _require_number_in_range(
    mapping: dict[str, Any],
    key: str,
    *,
    min_val: float,
    max_val: float,
    min_exclusive: bool = False,
) -> float:
    val = mapping.get(key)
    if not sg._is_finite_number(val):
        raise G4PolicyError(f"G4 policy field '{key}' must be a finite non-bool number.")
    fval = float(val)
    if (min_exclusive and fval <= min_val) or (not min_exclusive and fval < min_val) or fval > max_val:
        op = ">" if min_exclusive else ">="
        raise G4PolicyError(
            f"G4 policy field '{key}'={fval} out of range ({op} {min_val}, <= {max_val})."
        )
    return fval


def _require_int_in_range(
    mapping: dict[str, Any],
    key: str,
    *,
    min_val: int,
    max_val: int,
) -> int:
    val = mapping.get(key)
    if type(val) is not int:
        raise G4PolicyError(f"G4 policy field '{key}' must be a strict int (bool rejected).")
    if val < min_val or val > max_val:
        raise G4PolicyError(f"G4 policy field '{key}'={val} out of range [{min_val}, {max_val}].")
    return val


def validate_g4_policy(raw_policy: Any) -> G4Policy:
    """Strictly validate standalone G4.5 policy (exact keys, 10 threshold keys, bounds)."""
    if not isinstance(raw_policy, dict):
        raise G4PolicyError("G4 policy root must be a JSON object.")

    keys = set(raw_policy.keys())
    unknown = sorted(keys - REQUIRED_G4_POLICY_KEYS)
    missing = sorted(REQUIRED_G4_POLICY_KEYS - keys)
    if unknown:
        raise G4PolicyError(f"Unknown keys in G4 policy: {unknown}")
    if missing:
        raise G4PolicyError(f"Missing required keys in G4 policy: {missing}")

    schema_version = _require_non_empty_str(raw_policy, "schema_version")
    if schema_version != SCHEMA_VERSION:
        raise G4PolicyError(f"Unsupported G4 policy schema_version '{schema_version}'.")

    mode = _require_non_empty_str(raw_policy, "mode")
    if mode not in VALID_G4_MODES:
        raise G4PolicyError(f"Invalid G4 mode '{mode}'; allowed: {sorted(VALID_G4_MODES)}.")

    outbound = _require_non_empty_str(raw_policy, "outbound_data_policy")
    if outbound not in VALID_G4_OUTBOUND_POLICIES:
        raise G4PolicyError(
            f"Invalid outbound_data_policy '{outbound}'; allowed: {sorted(VALID_G4_OUTBOUND_POLICIES)}."
        )

    model = _require_non_empty_str(raw_policy, "model")
    g4_criteria_version = _require_non_empty_str(raw_policy, "g4_criteria_version")
    if g4_criteria_version != G4_CRITERIA_VERSION:
        raise G4PolicyError(
            f"Unsupported g4_criteria_version '{g4_criteria_version}'; expected '{G4_CRITERIA_VERSION}'."
        )
    projection_version = _require_non_empty_str(raw_policy, "projection_version")
    if projection_version != PROJECTION_VERSION:
        raise G4PolicyError(
            f"Unsupported projection_version '{projection_version}'; expected '{PROJECTION_VERSION}'."
        )
    thresholds_version = _require_non_empty_str(raw_policy, "thresholds_version")
    deployment_binding_id = _require_non_empty_str(raw_policy, "deployment_binding_id")
    manifest_path = _require_non_empty_str(raw_policy, "synthetic_manifest_path")
    manifest_sha = _require_non_empty_str(raw_policy, "synthetic_manifest_sha256")
    if not HEX64_RE.match(manifest_sha):
        raise G4PolicyError("synthetic_manifest_sha256 must be a 64-char lowercase hex SHA-256.")

    wall_deadline = _require_number_in_range(
        raw_policy, "provider_wall_deadline_sec", min_val=0.0, max_val=30.0, min_exclusive=True
    )
    teardown_margin = _require_number_in_range(
        raw_policy, "teardown_margin_sec", min_val=1.0, max_val=5.0
    )
    publish_reserve = _require_number_in_range(
        raw_policy, "publish_reserve_sec", min_val=0.5, max_val=5.0
    )
    min_provider_call = _require_number_in_range(
        raw_policy, "min_provider_call_sec", min_val=0.5, max_val=wall_deadline
    )
    min_half_open = wall_deadline + teardown_margin + 5.0
    half_open_lease = _require_number_in_range(
        raw_policy, "half_open_lease_sec", min_val=min_half_open, max_val=120.0
    )
    min_observer_total = wall_deadline + teardown_margin + publish_reserve
    observer_total = _require_number_in_range(
        raw_policy, "observer_total_wall_deadline_sec", min_val=min_observer_total, max_val=120.0
    )
    reservation_lease = _require_number_in_range(
        raw_policy, "reservation_lease_sec", min_val=observer_total, max_val=300.0
    )

    cd_402 = _require_number_in_range(raw_policy, "cooldown_sec_402", min_val=0.0, max_val=3600.0)
    cd_429 = _require_number_in_range(raw_policy, "cooldown_sec_429", min_val=0.0, max_val=3600.0)
    cd_5xx = _require_number_in_range(raw_policy, "cooldown_sec_5xx", min_val=0.0, max_val=600.0)

    max_findings = _require_int_in_range(raw_policy, "max_findings_per_run", min_val=1, max_val=20)
    max_per_attempt = _require_int_in_range(
        raw_policy, "max_calls_per_attempt", min_val=max_findings, max_val=100
    )
    max_per_root = _require_int_in_range(
        raw_policy, "max_calls_per_root_task", min_val=max_per_attempt, max_val=500
    )
    max_per_day = _require_int_in_range(
        raw_policy, "max_calls_per_utc_day", min_val=max_per_attempt, max_val=10000
    )
    max_bytes_day = _require_int_in_range(
        raw_policy, "max_input_bytes_per_utc_day", min_val=1024, max_val=50_000_000
    )
    est_call_cost = _require_number_in_range(
        raw_policy, "estimated_call_cost_usd", min_val=0.0, max_val=1.0, min_exclusive=True
    )
    max_spend_day = _require_number_in_range(
        raw_policy,
        "max_estimated_spend_usd_per_utc_day",
        min_val=est_call_cost,
        max_val=100.0,
    )

    raw_th = raw_policy.get("thresholds")
    if not isinstance(raw_th, dict):
        raise G4PolicyError("G4 policy 'thresholds' must be a JSON object.")
    th_keys = set(raw_th.keys())
    unknown_th = sorted(th_keys - REQUIRED_G4_THRESHOLD_KEYS)
    missing_th = sorted(REQUIRED_G4_THRESHOLD_KEYS - th_keys)
    if unknown_th:
        raise G4PolicyError(f"Unknown keys in G4 thresholds: {unknown_th}")
    if missing_th:
        raise G4PolicyError(f"Missing required keys in G4 thresholds: {missing_th}")

    min_esc_conf = _require_number_in_range(
        raw_th, "min_escalate_choice_confidence", min_val=0.0, max_val=1.0
    )
    esc_impact = _require_number_in_range(
        raw_th, "escalate_impact_floor", min_val=0.0, max_val=3.0
    )
    esc_scope = _require_number_in_range(
        raw_th, "escalate_scope_floor", min_val=0.0, max_val=1.0
    )
    replan_conf = _require_number_in_range(
        raw_th, "replan_choice_confidence", min_val=0.0, max_val=1.0
    )
    replan_impact = _require_number_in_range(
        raw_th, "replan_impact_floor", min_val=0.0, max_val=3.0
    )
    act_fix = _require_number_in_range(
        raw_th, "actionable_fix_floor", min_val=0.0, max_val=1.0
    )
    in_scope_fix = _require_number_in_range(
        raw_th, "in_scope_fix_floor", min_val=0.0, max_val=1.0
    )
    min_refute_conf = _require_number_in_range(
        raw_th, "min_refute_choice_confidence", min_val=0.0, max_val=1.0
    )
    max_refute_sa = _require_number_in_range(
        raw_th, "max_refute_scope_or_actionable", min_val=0.0, max_val=1.0
    )
    max_refute_impact = _require_number_in_range(
        raw_th, "max_refute_impact", min_val=0.0, max_val=3.0
    )

    if not (0.0 <= max_refute_sa < min(in_scope_fix, act_fix) <= 1.0):
        raise G4PolicyError(
            "Threshold ordering violated: 0.0 <= max_refute_scope_or_actionable < "
            "min(in_scope_fix_floor, actionable_fix_floor) <= 1.0."
        )
    if not (0.0 <= max_refute_impact < replan_impact <= esc_impact <= 3.0):
        raise G4PolicyError(
            "Threshold ordering violated: 0.0 <= max_refute_impact < "
            "replan_impact_floor <= escalate_impact_floor <= 3.0."
        )
    if not (0.0 <= replan_conf <= min_refute_conf <= 1.0):
        raise G4PolicyError(
            "Threshold ordering violated: 0.0 <= replan_choice_confidence <= "
            "min_refute_choice_confidence <= 1.0."
        )

    return G4Policy(
        schema_version=schema_version,
        mode=mode,
        outbound_data_policy=outbound,
        model=model,
        g4_criteria_version=g4_criteria_version,
        projection_version=projection_version,
        thresholds_version=thresholds_version,
        deployment_binding_id=deployment_binding_id,
        synthetic_manifest_path=manifest_path,
        synthetic_manifest_sha256=manifest_sha,
        provider_wall_deadline_sec=wall_deadline,
        teardown_margin_sec=teardown_margin,
        publish_reserve_sec=publish_reserve,
        min_provider_call_sec=min_provider_call,
        half_open_lease_sec=half_open_lease,
        reservation_lease_sec=reservation_lease,
        observer_total_wall_deadline_sec=observer_total,
        cooldown_sec_402=cd_402,
        cooldown_sec_429=cd_429,
        cooldown_sec_5xx=cd_5xx,
        max_findings_per_run=max_findings,
        max_calls_per_attempt=max_per_attempt,
        max_calls_per_root_task=max_per_root,
        max_calls_per_utc_day=max_per_day,
        max_input_bytes_per_utc_day=max_bytes_day,
        max_estimated_spend_usd_per_utc_day=max_spend_day,
        estimated_call_cost_usd=est_call_cost,
        thresholds=G4Thresholds(
            min_escalate_choice_confidence=min_esc_conf,
            escalate_impact_floor=esc_impact,
            escalate_scope_floor=esc_scope,
            replan_choice_confidence=replan_conf,
            replan_impact_floor=replan_impact,
            actionable_fix_floor=act_fix,
            in_scope_fix_floor=in_scope_fix,
            min_refute_choice_confidence=min_refute_conf,
            max_refute_scope_or_actionable=max_refute_sa,
            max_refute_impact=max_refute_impact,
        ),
    )


def load_g4_policy(policy_path: Path) -> tuple[G4Policy, str]:
    """Load and validate standalone G4 policy JSON and return (G4Policy, raw_policy_sha256)."""
    try:
        raw_bytes = policy_path.read_bytes()
        policy_sha256 = sg.sha256_bytes(raw_bytes)
        parsed = json.loads(raw_bytes.decode("utf-8"), object_pairs_hook=sg._reject_duplicate_keys)
    except Exception as exc:
        raise G4PolicyError(f"Failed to load G4 policy '{policy_path}': {exc}") from exc
    return validate_g4_policy(parsed), policy_sha256


def load_g4_rubric(rubric_path: Path) -> tuple[dict[str, Any], str]:
    """Load frozen G4 rubric v1 and verify exact FROZEN_G4_RUBRIC_V1_SHA256."""
    try:
        raw_text = rubric_path.read_text(encoding="utf-8")
        data = json.loads(raw_text, object_pairs_hook=sg._reject_duplicate_keys)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, sg.ProviderResponseValidationError) as exc:
        raise G4PolicyError(f"Failed to load frozen G4 rubric: {exc}") from exc
    if not isinstance(data, dict) or set(data.keys()) != EXPECTED_G4_QUESTION_KEYS:
        raise G4PolicyError("Frozen G4 rubric must contain the exact 4 G4 question keys.")
    digest = sg.sha256_bytes(sg.canonical_json_bytes(data))
    if digest != FROZEN_G4_RUBRIC_V1_SHA256:
        raise G4PolicyError(
            f"Frozen G4 rubric SHA-256 mismatch: expected {FROZEN_G4_RUBRIC_V1_SHA256}, got {digest}."
        )
    return data, digest


def load_verified_g4_synthetic_case(
    repo_root: Path,
    policy: G4Policy,
    case_id: str,
) -> tuple[str, str, str]:
    """Verify g4_triage_smoke_manifest.json SHA-256 against policy and return (payload, manifest_sha, payload_sha)."""
    if not SAFE_ID_RE.match(case_id):
        raise sg.SyntheticManifestError(f"Invalid synthetic_case_id '{case_id}'.")
    manifest_path = Path(policy.synthetic_manifest_path)
    if not manifest_path.is_absolute():
        manifest_path = repo_root / manifest_path
    if not manifest_path.is_file():
        raise sg.SyntheticManifestError(f"G4 synthetic manifest not found: {manifest_path}")

    raw_bytes = manifest_path.read_bytes().replace(b"\r\n", b"\n")
    actual_sha = sg.sha256_bytes(raw_bytes)
    if actual_sha != policy.synthetic_manifest_sha256:
        raise sg.SyntheticManifestError(
            f"G4 synthetic manifest SHA-256 mismatch: policy={policy.synthetic_manifest_sha256}, got {actual_sha}."
        )
    try:
        manifest = json.loads(raw_bytes.decode("utf-8"), object_pairs_hook=sg._reject_duplicate_keys)
    except Exception as exc:
        raise sg.SyntheticManifestError(f"Corrupt G4 synthetic manifest JSON: {exc}") from exc

    cases = manifest.get("cases") if isinstance(manifest, dict) else None
    if not isinstance(cases, dict) or case_id not in cases:
        raise sg.SyntheticManifestError(f"synthetic_case_id '{case_id}' not found in verified G4 manifest.")

    entry = cases[case_id]
    if not isinstance(entry, dict) or not isinstance(entry.get("input"), str) or not entry["input"].strip():
        raise sg.SyntheticManifestError(f"Manifest entry '{case_id}' missing non-empty 'input' string.")

    payload = entry["input"]
    payload_sha = sg.sha256_bytes(payload.encode("utf-8"))
    return payload, actual_sha, payload_sha


# ---------------------------------------------------------------------------
# Wire Parser & 5-Row First-Match Router (V5 §2.3, V6 §2.1, V7 §2)
# ---------------------------------------------------------------------------


def parse_and_validate_g4_provider_response(raw_text: str) -> G4CanonicalDecisions:
    """Parse raw HTTP 200 UTF-8 JSON with 100% parity to semantic_gate.py:687-835 + V7 §2."""
    try:
        data = json.loads(raw_text, object_pairs_hook=sg._reject_duplicate_keys)
    except sg.ProviderResponseValidationError:
        raise
    except Exception as exc:
        raise sg.ProviderResponseValidationError(f"Malformed provider JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise sg.ProviderResponseValidationError("Provider response root must be a JSON object.")

    usage = data.get("usage")
    if not isinstance(usage, dict):
        raise sg.ProviderResponseValidationError("Provider response missing 'usage' object.")
    in_tok = usage.get("total_input_tokens")
    out_tok = usage.get("total_output_tokens")
    if type(in_tok) is not int or in_tok < 1:
        raise sg.ProviderResponseValidationError(
            "usage.total_input_tokens must be a strict int >= 1 (bool rejected)."
        )
    if type(out_tok) is not int or out_tok != 0:
        raise sg.ProviderResponseValidationError(
            "usage.total_output_tokens must be a strict int == 0 (bool rejected)."
        )

    answers = data.get("answers")
    if not isinstance(answers, dict):
        raise sg.ProviderResponseValidationError("Provider response missing 'answers' object.")
    if set(answers.keys()) != EXPECTED_G4_QUESTION_KEYS:
        raise sg.ProviderResponseValidationError(
            f"answers keys mismatch: got {sorted(answers.keys())}"
        )

    noul_probs: dict[str, float] = {}
    for qkey in NOUL_G4_QUESTION_KEYS:
        ans = answers[qkey]
        if not isinstance(ans, dict):
            raise sg.ProviderResponseValidationError(f"Answer '{qkey}' must be an object.")
        ans_type = ans.get("type")
        if ans_type is not None and ans_type != "noul":
            raise sg.ProviderResponseValidationError(f"Answer '{qkey}' has unexpected type {ans_type!r}.")
        noul_val = ans.get("noul")
        conf_val = ans.get("confidence")
        if not sg._is_finite_number(noul_val) or not (0.0 <= float(noul_val) <= 1.0):
            raise sg.ProviderResponseValidationError(f"Answer '{qkey}'.noul out of [0, 1].")
        if not sg._is_finite_number(conf_val) or not (0.0 <= float(conf_val) <= 1.0):
            raise sg.ProviderResponseValidationError(f"Answer '{qkey}'.confidence out of [0, 1].")
        p_yes = float(noul_val)
        expected_conf = max(p_yes, 1.0 - p_yes)
        if abs(float(conf_val) - expected_conf) > 0.02:
            raise sg.ProviderResponseValidationError(
                f"Answer '{qkey}'.confidence={conf_val} inconsistent with noul={p_yes}."
            )
        noul_probs[qkey] = p_yes

    # Validate 'triage_route' (choice)
    route_ans = answers["triage_route"]
    if not isinstance(route_ans, dict):
        raise sg.ProviderResponseValidationError("Answer 'triage_route' must be an object.")
    if route_ans.get("type") is not None and route_ans.get("type") != "choice":
        raise sg.ProviderResponseValidationError("Answer 'triage_route' must have type 'choice'.")
    raw_choice_probs = route_ans.get("probabilities")
    if not isinstance(raw_choice_probs, dict) or set(raw_choice_probs.keys()) != EXPECTED_G4_CHOICE_KEYS:
        raise sg.ProviderResponseValidationError("triage_route.probabilities must have exact 4 choice keys.")
    parsed_choice_raw: dict[str, float] = {}
    for ck, cv in raw_choice_probs.items():
        if not sg._is_finite_number(cv) or not (0.0 <= float(cv) <= 1.0):
            raise sg.ProviderResponseValidationError(f"triage_route.probabilities[{ck!r}] invalid.")
        parsed_choice_raw[ck] = float(cv)
    choice_total = sum(parsed_choice_raw.values())
    if not (0.98 <= choice_total <= 1.02) or choice_total <= 0.0:
        raise sg.ProviderResponseValidationError(
            f"triage_route.probabilities sum={choice_total} outside [0.98, 1.02]."
        )

    wire_choice = route_ans.get("choice")
    if not isinstance(wire_choice, str) or wire_choice not in EXPECTED_G4_CHOICE_KEYS:
        raise sg.ProviderResponseValidationError(f"triage_route.choice invalid: {wire_choice!r}")

    # Google alphabetical exact-tie check on raw wire probabilities
    max_raw = max(parsed_choice_raw.values())
    exact_winners = [k for k, v in parsed_choice_raw.items() if v == max_raw]
    expected_wire_choice = min(exact_winners)
    if wire_choice != expected_wire_choice:
        raise sg.ProviderResponseValidationError(
            f"triage_route.choice={wire_choice!r} violates Google alphabetical exact-tie rule "
            f"(expected {expected_wire_choice!r})."
        )

    norm_choice_probs = {k: v / choice_total for k, v in parsed_choice_raw.items()}
    wire_route_conf = route_ans.get("confidence")
    # V7 §2 DR-001: explicit finite [0.0, 1.0] range guard BEFORE +/-0.02 tolerance
    if not sg._is_finite_number(wire_route_conf) or not (0.0 <= float(wire_route_conf) <= 1.0):
        raise sg.ProviderResponseValidationError("triage_route.confidence invalid (must be finite in [0.0, 1.0]).")
    if abs(float(wire_route_conf) - norm_choice_probs[wire_choice]) > 0.02:
        raise sg.ProviderResponseValidationError(
            f"triage_route.confidence={wire_route_conf} inconsistent with normalized probability."
        )

    # Separate post-acceptance local conservative near-tie resolution (<= 1e-4)
    p_top = max(norm_choice_probs.values())
    near_ties = {k for k, v in norm_choice_probs.items() if p_top - v <= 1e-4}
    local_choice = next(k for k in LOCAL_CONSERVATIVE_PRECEDENCE if k in near_ties)
    c_route = norm_choice_probs[local_choice]

    # Validate 'defect_impact_tier' (score)
    score_ans = answers["defect_impact_tier"]
    if not isinstance(score_ans, dict):
        raise sg.ProviderResponseValidationError("Answer 'defect_impact_tier' must be an object.")
    if score_ans.get("type") is not None and score_ans.get("type") != "score":
        raise sg.ProviderResponseValidationError("Answer 'defect_impact_tier' must have type 'score'.")
    raw_score_probs = score_ans.get("probabilities")
    if not isinstance(raw_score_probs, dict) or set(raw_score_probs.keys()) != EXPECTED_G4_SCORE_KEYS:
        raise sg.ProviderResponseValidationError(
            "defect_impact_tier.probabilities must have keys {'0','1','2','3'}."
        )
    parsed_score_raw: dict[str, float] = {}
    for sk, sv in raw_score_probs.items():
        if not sg._is_finite_number(sv) or not (0.0 <= float(sv) <= 1.0):
            raise sg.ProviderResponseValidationError(f"defect_impact_tier.probabilities[{sk!r}] invalid.")
        parsed_score_raw[sk] = float(sv)
    score_total = sum(parsed_score_raw.values())
    if not (0.98 <= score_total <= 1.02) or score_total <= 0.0:
        raise sg.ProviderResponseValidationError(
            f"defect_impact_tier.probabilities sum={score_total} outside [0.98, 1.02]."
        )

    legend = score_ans.get("legend")
    if not isinstance(legend, dict) or set(legend.keys()) != EXPECTED_G4_SCORE_KEYS:
        raise sg.ProviderResponseValidationError("defect_impact_tier.legend must have keys {'0','1','2','3'}.")
    for lk, lv in legend.items():
        if not isinstance(lv, str) or not lv.strip():
            raise sg.ProviderResponseValidationError(
                f"defect_impact_tier.legend[{lk!r}] must be non-empty str."
            )

    norm_score_probs = {k: v / score_total for k, v in parsed_score_raw.items()}
    expected_score = sum(int(k) * norm_score_probs[k] for k in ("0", "1", "2", "3"))

    wire_score = score_ans.get("score")
    wire_score_conf = score_ans.get("confidence")
    if not sg._is_finite_number(wire_score) or not (0.0 <= float(wire_score) <= 3.0):
        raise sg.ProviderResponseValidationError("defect_impact_tier.score invalid.")
    if abs(float(wire_score) - expected_score) > 0.05:
        raise sg.ProviderResponseValidationError(
            f"defect_impact_tier.score={wire_score} inconsistent with expected_score={expected_score:.4f}."
        )
    if not sg._is_finite_number(wire_score_conf) or not (0.0 <= float(wire_score_conf) <= 1.0):
        raise sg.ProviderResponseValidationError("defect_impact_tier.confidence invalid.")
    if abs(float(wire_score_conf) - max(norm_score_probs.values())) > 0.02:
        raise sg.ProviderResponseValidationError("defect_impact_tier.confidence inconsistent with max prob.")

    return G4CanonicalDecisions(
        in_packet_scope_prob=noul_probs["in_packet_scope"],
        is_actionable_defect_prob=noul_probs["is_actionable_defect"],
        impact_expected_score=expected_score,
        wire_choice=wire_choice,
        local_choice=local_choice,
        c_route=c_route,
        triage_route_probabilities=norm_choice_probs,
        impact_probabilities=norm_score_probs,
        usage={"total_input_tokens": in_tok, "total_output_tokens": out_tok},
    )


def route_g4_decisions(
    decisions: G4CanonicalDecisions,
    g4_rounds_in_packet: int,
    thresholds: G4Thresholds,
) -> tuple[str, int]:
    """Ordered first-match 5-row advisory router (Rows 0-4, V5 §2.3)."""
    p_scope = decisions.in_packet_scope_prob
    p_act = decisions.is_actionable_defect_prob
    impact = decisions.impact_expected_score
    local_choice = decisions.local_choice
    c_route = decisions.c_route

    # Row 0: Escalate Human
    if (
        local_choice == "escalate_human"
        and c_route >= thresholds.min_escalate_choice_confidence
    ) or (
        impact >= thresholds.escalate_impact_floor
        and p_scope >= thresholds.escalate_scope_floor
        and g4_rounds_in_packet >= 3
    ):
        return ("ESCALATE_HUMAN", 0)

    # Row 1: Replan Packet
    if (
        local_choice == "replan_packet"
        and c_route >= thresholds.replan_choice_confidence
    ) or (
        g4_rounds_in_packet >= 2
        and impact >= thresholds.replan_impact_floor
        and p_scope >= thresholds.escalate_scope_floor
    ):
        return ("REPLAN_PACKET", 1)

    # Row 2: Actionable in-scope defect -> Fix in Peer
    if p_act >= thresholds.actionable_fix_floor and p_scope >= thresholds.in_scope_fix_floor:
        return ("FIX_IN_PEER", 2)

    # Row 3: Advisory candidate for Coordinator evidence review (zero G4/G5 authority)
    if (
        local_choice == "refute_with_evidence"
        and c_route >= thresholds.min_refute_choice_confidence
        and (
            p_scope < thresholds.max_refute_scope_or_actionable
            or p_act < thresholds.max_refute_scope_or_actionable
        )
        and impact < thresholds.max_refute_impact
    ):
        return ("CANDIDATE_REFUTE_REVIEW", 3)

    # Row 4: Conservative fallback
    return ("FIX_IN_PEER", 4)


# ---------------------------------------------------------------------------
# Structured-Only Real Projection (1.0.0-structured-only, V4 §3.2)
# ---------------------------------------------------------------------------


def normalize_repo_rel_path(raw_path: Any) -> str:
    """Normalize a repo-relative path and fail closed on traversal or absolute external paths."""
    if not isinstance(raw_path, str):
        raise G4ScopeError("Path must be a string.")
    s = raw_path.strip().replace("\\", "/")
    while s.startswith("./"):
        s = s[2:]
    if not s:
        raise G4ScopeError("Empty path.")
    if s.startswith("/") or WIN_DRIVE_RE.match(s):
        raise G4ScopeError(f"Absolute or drive-prefixed path rejected: {raw_path!r}")
    parts = [p for p in s.split("/") if p]
    if any(p == ".." for p in parts):
        raise G4ScopeError(f"Path traversal rejected: {raw_path!r}")
    return "/".join(parts)


def extract_owned_paths(readiness_data: dict[str, Any]) -> list[str]:
    """Extract normalized owned_paths matching brief_gate.py:933-975 / task_runner.py:2161-2166."""
    raw_owned = readiness_data.get("owned_paths")
    if not isinstance(raw_owned, list) or not raw_owned:
        raise G4ScopeError("readiness.json missing non-empty owned_paths.")
    out: list[str] = []
    for item in raw_owned:
        if isinstance(item, dict):
            path_val = item.get("path")
            if not isinstance(path_val, str) or not path_val.strip():
                raise G4ScopeError("owned_paths dict entry missing non-empty 'path'.")
            out.append(normalize_repo_rel_path(path_val))
        elif isinstance(item, str):
            out.append(normalize_repo_rel_path(item))
        else:
            raise G4ScopeError("owned_paths entries must be dicts with 'path' or strings.")
    return out


def extract_denied_paths(readiness_data: dict[str, Any]) -> list[str]:
    """Extract optional normalized denied_paths from readiness.json.

    Preserves the explicit upstream-fork guard (`../lightweight-charts/**`, ARCH-006)
    emitted by `brief_gate.py` while rejecting arbitrary traversal patterns.
    """
    raw_denied = readiness_data.get("denied_paths")
    if raw_denied is None:
        return []
    if not isinstance(raw_denied, list):
        raise G4ScopeError("readiness.json denied_paths must be a list when present.")
    out: list[str] = []
    for item in raw_denied:
        if isinstance(item, dict) and isinstance(item.get("path"), str):
            raw_p = item["path"]
        elif isinstance(item, str):
            raw_p = item
        else:
            raise G4ScopeError("denied_paths entries must be strings or dicts with 'path'.")
        norm_check = raw_p.strip().replace("\\", "/")
        if norm_check == "../lightweight-charts" or norm_check.startswith("../lightweight-charts/"):
            out.append(norm_check)
        else:
            out.append(normalize_repo_rel_path(raw_p))
    return out


def _path_matches_patterns(norm_file: str, patterns: list[str]) -> bool:
    """Case-insensitive prefix/glob matcher aligned with brief_gate.py (`**/` zero-dir) & task_runner.py."""
    nf_low = norm_file.lower()
    for pat in patterns:
        clean_pat = pat.rstrip("/").lower()
        if not clean_pat:
            continue
        if any(ch in clean_pat for ch in ("*", "?", "[")):
            if fnmatch.fnmatch(nf_low, clean_pat):
                return True
            if "**/" in clean_pat and fnmatch.fnmatch(nf_low, clean_pat.replace("**/", "")):
                return True
        else:
            if nf_low == clean_pat or nf_low.startswith(clean_pat + "/"):
                return True
    return False


def select_finding_layer_tag(norm_file: str) -> str:
    """Deterministically select singular finding_layer_tag using FINDING_LAYER_PRECEDENCE."""
    tags = set(sg.map_paths_to_layer_tags([norm_file]))
    for tag in FINDING_LAYER_PRECEDENCE:
        if tag in tags:
            return tag
    return "layer:other"


def project_g4_finding(
    *,
    finding: dict[str, Any],
    readiness_data: dict[str, Any],
    ledger_counters: dict[str, Any],
    review_scope_freeze_applied: bool | None = None,
) -> tuple[str, str, dict[str, Any]]:
    """Build closed 11-field `1.0.0-structured-only` projection (<= 1,024 UTF-8 bytes)."""
    owned_paths = extract_owned_paths(readiness_data)
    denied_paths = extract_denied_paths(readiness_data)

    raw_file = finding.get("file")
    norm_file = normalize_repo_rel_path(raw_file)

    finding_layer_tag = select_finding_layer_tag(norm_file)
    tag_inputs = [p if "." in p.rsplit("/", 1)[-1] else f"{p}/" for p in owned_paths]
    packet_tags = sg.map_paths_to_layer_tags(tag_inputs)
    if not packet_tags:
        packet_tags = ["layer:other"]

    severity = str(finding.get("severity", "")).strip().lower()
    if severity not in ALLOWED_SEVERITIES:
        raise G4ScopeError(f"Unsupported finding severity: {severity!r}")

    raw_cat = str(finding.get("category", "other")).strip().lower()
    category = raw_cat if raw_cat in ALLOWED_CATEGORIES else "other"

    # Codex Room schema writes reproduction_result.verified; fallback to legacy reproduction_verified
    repro_block = finding.get("reproduction_result")
    if isinstance(repro_block, dict) and "verified" in repro_block:
        repro = repro_block["verified"]
    else:
        repro = finding.get("reproduction_verified", False)
    if not isinstance(repro, bool):
        raise G4ScopeError("reproduction_verified must be bool.")

    # Codex Room schema writes detected_by (list of passes); fallback to detected_by_passes
    if "detected_by" in finding:
        detected_raw = finding["detected_by"]
    else:
        detected_raw = finding.get("detected_by_passes", 1)
    if isinstance(detected_raw, list):
        detected_by_passes = len(detected_raw)
    elif type(detected_raw) is int:
        detected_by_passes = detected_raw
    else:
        raise G4ScopeError("detected_by_passes must be int (1 or 2) or pass list.")
    if detected_by_passes not in (1, 2):
        raise G4ScopeError(f"detected_by_passes must be 1 or 2, got {detected_by_passes!r}.")

    if review_scope_freeze_applied is not None:
        scope_freeze = review_scope_freeze_applied
    else:
        scope_freeze = finding.get("scope_freeze_applied", readiness_data.get("scope_freeze_applied", False))
    if not isinstance(scope_freeze, bool):
        raise G4ScopeError("scope_freeze_applied must be bool.")

    g4_rounds = ledger_counters.get("g4_rounds_in_packet")
    failed_cands = ledger_counters.get("failed_candidates_in_packet")
    if type(g4_rounds) is not int or g4_rounds < 0:
        raise G4ScopeError("Invalid g4_rounds_in_packet counter.")
    if type(failed_cands) is not int or failed_cands < 0:
        raise G4ScopeError("Invalid failed_candidates_in_packet counter.")

    structured: dict[str, Any] = {
        "finding_layer_tag": finding_layer_tag,
        "packet_layer_tags": packet_tags,
        "file_in_owned_paths": _path_matches_patterns(norm_file, owned_paths),
        "file_in_denied_paths": _path_matches_patterns(norm_file, denied_paths),
        "severity": severity,
        "category": category,
        "reproduction_verified": repro,
        "detected_by_passes": detected_by_passes,
        "scope_freeze_applied": scope_freeze,
        "g4_rounds_in_packet": g4_rounds,
        "failed_candidates_in_packet": failed_cands,
    }
    body_json = json.dumps(structured, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    projected = f"<g4_finding_data>\n{body_json}\n</g4_finding_data>"
    encoded = projected.encode("utf-8")
    if len(encoded) > MAX_PROJECTION_BYTES:
        raise G4ScopeError(
            f"Projected payload size {len(encoded)} exceeds MAX_PROJECTION_BYTES ({MAX_PROJECTION_BYTES})."
        )
    matched_rule = sg._check_forbidden_egress_patterns(projected)
    if matched_rule is not None:
        raise G4ScopeError(f"forbidden_egress_pattern:{matched_rule}")
    return projected, sg.sha256_bytes(encoded), structured


# ---------------------------------------------------------------------------
# Canonical Attempt Provenance & Write-Once record-decision (V4 §4, V6 §5.1)
# ---------------------------------------------------------------------------


def is_usage_mismatch_blocked_report(review: dict[str, Any]) -> bool:
    """Detect usage-semantics mismatch or partial accounting errors in consolidated-review.json."""
    if review.get("usage_semantics_mismatch") is True:
        return True
    if str(review.get("blocked_reason", "")).strip() == "USAGE_SEMANTICS_MISMATCH":
        return True
    errors = review.get("errors")
    if isinstance(errors, list) and any(
        "usage_semantics_mismatch" in str(err).lower()
        or "partial_accounting" in str(err).lower()
        for err in errors
    ):
        return True
    return False


def compute_canonical_finding_key(finding: dict[str, Any]) -> str:
    """Collision-free canonical JSON array string of sorted finding ID + source_ids."""
    fid = str(finding.get("id", "")).strip()
    if not fid:
        raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", "Finding missing non-empty 'id'.")
    aliases = {fid}
    raw_sources = finding.get("source_ids")
    if isinstance(raw_sources, list):
        for sid in raw_sources:
            if isinstance(sid, str) and sid.strip():
                aliases.add(sid.strip())
    return json.dumps(sorted(aliases), separators=(",", ":"), ensure_ascii=False)


def compute_canonical_attempt_key(
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    packet_epoch: str,
    revision_sha: str,
    canonical_out_dir: Path,
    consolidated_review_sha256: str,
) -> str:
    """Full 64-hex SHA-256 identity for a canonical G4 attempt."""
    obj = {
        "root_task_id": root_task_id,
        "task_id": task_id,
        "packet_version": int(packet_version),
        "packet_epoch": packet_epoch,
        "revision_sha": revision_sha,
        "canonical_out_dir": canonical_out_dir.resolve().as_posix(),
        "consolidated_review_sha256": consolidated_review_sha256,
    }
    return sg.sha256_bytes(sg.canonical_json_bytes(obj))


def compute_eval_key_sha256(
    *,
    canonical_attempt_key: str,
    canonical_finding_key: str,
    outbound_payload_sha256: str,
    policy_sha256: str,
    g4_criteria_sha256: str,
    projection_version: str,
    provider: str,
    model: str,
    schema_version: str = SCHEMA_VERSION,
) -> str:
    """Full 64-hex SHA-256 identity for one per-finding evaluation unit."""
    obj = {
        "canonical_attempt_key": canonical_attempt_key,
        "canonical_finding_key": canonical_finding_key,
        "outbound_payload_sha256": outbound_payload_sha256,
        "policy_sha256": policy_sha256,
        "g4_criteria_sha256": g4_criteria_sha256,
        "projection_version": projection_version,
        "provider": provider,
        "model": model,
        "schema_version": schema_version,
    }
    return sg.sha256_bytes(sg.canonical_json_bytes(obj))


def _is_blocking_open_finding(finding: dict[str, Any]) -> bool:
    if not isinstance(finding, dict):
        return False
    status = str(finding.get("status", "OPEN")).strip().upper()
    if status in {"RESOLVED", "REFUTED_WITH_EVIDENCE", "DISMISSED", "CLOSED"}:
        return False
    if "blocking" in finding:
        return bool(finding["blocking"])
    sev = str(finding.get("severity", "")).strip().lower()
    return sev in {"critical", "high", "medium"}


def _lookup_tracker_attempt(tracker_data: dict[str, Any], canonical_out_dir: Path) -> dict[str, Any] | None:
    completed = tracker_data.get("completed_attempts")
    if not isinstance(completed, dict):
        return None
    norm_target = canonical_out_dir.resolve().as_posix()
    if norm_target in completed and isinstance(completed[norm_target], dict):
        return completed[norm_target]
    for raw_k, entry in completed.items():
        if not isinstance(entry, dict):
            continue
        try:
            if Path(str(raw_k)).resolve().as_posix() == norm_target:
                return entry
        except OSError:
            continue
    return None


def validate_real_attempt_provenance(
    *,
    review_path: Path,
    ledger_path: Path,
    tracker_path: Path,
    readiness_path: Path,
) -> CanonicalAttemptContext:
    """Validate finalized G4 review, ledger, tracker, readiness, and on-disk packet.md."""
    if not review_path.is_file():
        raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", f"Review JSON not found: {review_path}")
    if not ledger_path.is_file():
        raise G4ProvenanceError("SKIPPED_INVALID_LEDGER", f"Ledger JSON not found: {ledger_path}")
    if not tracker_path.is_file():
        raise G4ProvenanceError("SKIPPED_UNTRACKED_ATTEMPT", f"Tracker JSON not found: {tracker_path}")
    if not readiness_path.is_file():
        raise G4ProvenanceError("SKIPPED_INCOMPLETE_SCOPE", f"Readiness JSON not found: {readiness_path}")

    try:
        review_bytes = review_path.read_bytes()
        review_data = json.loads(review_bytes.decode("utf-8"))
    except Exception as exc:
        raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", f"Corrupt review JSON: {exc}") from exc
    if not isinstance(review_data, dict):
        raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", "Review JSON must be an object.")

    try:
        ledger_bytes = ledger_path.read_bytes()
        ledger_data = json.loads(ledger_bytes.decode("utf-8"))
    except Exception as exc:
        raise G4ProvenanceError("SKIPPED_INVALID_LEDGER", f"Corrupt ledger JSON: {exc}") from exc
    if not isinstance(ledger_data, dict):
        raise G4ProvenanceError("SKIPPED_INVALID_LEDGER", "Ledger JSON must be an object.")

    try:
        tracker_bytes = tracker_path.read_bytes()
        tracker_data = json.loads(tracker_bytes.decode("utf-8"))
    except Exception as exc:
        raise G4ProvenanceError("SKIPPED_UNTRACKED_ATTEMPT", f"Corrupt tracker JSON: {exc}") from exc
    if not isinstance(tracker_data, dict):
        raise G4ProvenanceError("SKIPPED_UNTRACKED_ATTEMPT", "Tracker JSON must be an object.")

    try:
        readiness_bytes = readiness_path.read_bytes()
        readiness_data = json.loads(readiness_bytes.decode("utf-8"))
    except Exception as exc:
        raise G4ProvenanceError("SKIPPED_INCOMPLETE_SCOPE", f"Corrupt readiness JSON: {exc}") from exc
    if not isinstance(readiness_data, dict):
        raise G4ProvenanceError("SKIPPED_INCOMPLETE_SCOPE", "Readiness JSON must be an object.")

    # 1. Review finalization checks
    if is_usage_mismatch_blocked_report(review_data):
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "Review report blocked by usage semantics mismatch.")
    if str(review_data.get("review_gate_status", "")).strip() != "CHANGES_REQUESTED":
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "review_gate_status is not CHANGES_REQUESTED.")
    blocking_count = review_data.get("blocking_open_count")
    if type(blocking_count) is not int or blocking_count <= 0:
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "blocking_open_count must be int > 0.")
    revision_sha = str(review_data.get("revision_sha") or review_data.get("candidate_sha") or "").strip()
    if not revision_sha:
        raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", "Review missing revision_sha/candidate_sha.")

    # 2. Ledger positive allowlist + explicit halt deny-list
    ledger_state = str(ledger_data.get("state", "")).strip()
    if ledger_state in INELIGIBLE_LEDGER_STATES or ledger_state not in ELIGIBLE_LEDGER_STATES:
        raise G4ProvenanceError(
            "SKIPPED_INELIGIBLE_STATE",
            f"Ledger state '{ledger_state}' is not in eligible allowlist {sorted(ELIGIBLE_LEDGER_STATES)}.",
        )
    if str(ledger_data.get("last_g4_candidate_sha", "")).strip() != revision_sha:
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "ledger.last_g4_candidate_sha != revision_sha.")
    if str(ledger_data.get("last_g4_status", "")).strip() != "CHANGES_REQUESTED":
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "ledger.last_g4_status != CHANGES_REQUESTED.")

    g4_rounds = ledger_data.get("g4_rounds_in_packet")
    # task_runner.py writes `consecutive_failed_candidates`; also accept `failed_candidates_in_packet`
    failed_cands = ledger_data.get(
        "failed_candidates_in_packet", ledger_data.get("consecutive_failed_candidates")
    )
    if type(g4_rounds) is not int or g4_rounds < 0 or type(failed_cands) is not int or failed_cands < 0:
        raise G4ProvenanceError("SKIPPED_INVALID_LEDGER", "Ledger missing integer g4_rounds/failed_candidates.")

    # 3. Readiness + mandatory on-disk packet.md full 64-hex SHA + task_runner.extract_packet_epoch
    root_task_id = str(readiness_data.get("root_task_id", "")).strip()
    task_id = str(readiness_data.get("task_id", "")).strip()
    pver = readiness_data.get("packet_version")
    declared_packet_sha = str(readiness_data.get("packet_sha256", "")).strip().lower()
    raw_packet_path = readiness_data.get("packet_path")
    if not root_task_id or not task_id or type(pver) is not int or not HEX64_RE.match(declared_packet_sha):
        raise G4ProvenanceError(
            "SKIPPED_UNPROVEN_PROVENANCE",
            "readiness.json missing valid root_task_id, task_id, packet_version, or 64-hex packet_sha256.",
        )
    if (
        str(ledger_data.get("root_task_id", "")).strip() != root_task_id
        or str(ledger_data.get("task_id", "")).strip() != task_id
        or ledger_data.get("packet_version") != pver
    ):
        raise G4ProvenanceError(
            "SKIPPED_UNPROVEN_PROVENANCE",
            "readiness.json identity (root_task_id/task_id/packet_version) mismatches ledger.json.",
        )

    try:
        extract_owned_paths(readiness_data)
    except G4ScopeError as exc:
        raise G4ProvenanceError("SKIPPED_INCOMPLETE_SCOPE", str(exc)) from exc

    if not isinstance(raw_packet_path, str) or not raw_packet_path.strip():
        raise G4ProvenanceError("SKIPPED_UNPROVEN_PROVENANCE", "readiness.json missing packet_path.")
    packet_path = Path(raw_packet_path)
    if not packet_path.is_file():
        raise G4ProvenanceError(
            "SKIPPED_UNPROVEN_PROVENANCE",
            f"Referenced packet.md not found on disk: {packet_path}",
        )
    actual_packet_sha = sg.sha256_bytes(packet_path.read_bytes())
    if actual_packet_sha != declared_packet_sha:
        raise G4ProvenanceError(
            "SKIPPED_UNPROVEN_PROVENANCE",
            f"packet.md SHA-256 mismatch: readiness={declared_packet_sha}, disk={actual_packet_sha}.",
        )
    exact_packet_epoch = task_runner.extract_packet_epoch(packet_path)
    if not exact_packet_epoch:
        raise G4ProvenanceError("SKIPPED_UNPROVEN_PROVENANCE", "Failed to extract packet epoch from packet.md.")

    # 4. Mandatory g4-tracker.json match
    canonical_out_dir = review_path.parent.resolve()
    tracker_entry = _lookup_tracker_attempt(tracker_data, canonical_out_dir)
    if tracker_entry is None:
        raise G4ProvenanceError(
            "SKIPPED_UNTRACKED_ATTEMPT",
            f"g4-tracker.json missing completed_attempts entry for {canonical_out_dir.as_posix()}.",
        )
    if (
        str(tracker_entry.get("candidate_sha", "")).strip() != revision_sha
        or str(tracker_entry.get("status", "")).strip() != "CHANGES_REQUESTED"
    ):
        raise G4ProvenanceError(
            "SKIPPED_UNTRACKED_ATTEMPT",
            "Tracker entry candidate_sha or status mismatches consolidated review.",
        )
    if str(tracker_entry.get("packet_epoch", "")).strip() != exact_packet_epoch:
        raise G4ProvenanceError(
            "SKIPPED_STALE_PACKET_EPOCH",
            f"Tracker packet_epoch '{tracker_entry.get('packet_epoch')}' != exact '{exact_packet_epoch}'.",
        )

    review_sha = sg.sha256_bytes(review_bytes)
    ledger_sha = sg.sha256_bytes(ledger_bytes)
    tracker_sha = sg.sha256_bytes(tracker_bytes)
    readiness_sha = sg.sha256_bytes(readiness_bytes)

    canonical_attempt_key = compute_canonical_attempt_key(
        root_task_id=root_task_id,
        task_id=task_id,
        packet_version=pver,
        packet_epoch=exact_packet_epoch,
        revision_sha=revision_sha,
        canonical_out_dir=canonical_out_dir,
        consolidated_review_sha256=review_sha,
    )

    # Codex Room consolidated-review.json emits `consolidated_findings` (fallback `findings` for legacy fixtures)
    if "consolidated_findings" in review_data:
        raw_findings = review_data.get("consolidated_findings")
    else:
        raw_findings = review_data.get("findings")
    if not isinstance(raw_findings, list):
        raise G4ProvenanceError(
            "SKIPPED_INVALID_REVIEW",
            "Review JSON missing 'consolidated_findings' list.",
        )
    eligible_findings = [f for f in raw_findings if _is_blocking_open_finding(f)]
    if not eligible_findings:
        raise G4ProvenanceError("SKIPPED_INELIGIBLE_STATE", "No open blocking findings in review.")

    # Disambiguate duplicate local finding IDs across pass1/pass2 deterministically
    fid_counts: dict[str, int] = {}
    for f in eligible_findings:
        raw_fid = str(f.get("id", "")).strip()
        if not raw_fid:
            raise G4ProvenanceError("SKIPPED_INVALID_REVIEW", "Finding missing non-empty 'id'.")
        fid_counts[raw_fid] = fid_counts.get(raw_fid, 0) + 1

    fid_seen_idx: dict[str, int] = {}
    normalized_findings: list[dict[str, Any]] = []
    roster: list[dict[str, str]] = []
    for f in eligible_findings:
        raw_fid = str(f.get("id", "")).strip()
        if fid_counts[raw_fid] > 1:
            occ = fid_seen_idx.get(raw_fid, 0) + 1
            fid_seen_idx[raw_fid] = occ
            unique_fid = f"{raw_fid}#{occ}"
            f_copy = dict(f)
            f_copy["id"] = unique_fid
            fkey = json.dumps(
                sorted(
                    {
                        unique_fid,
                        f"file:{f.get('file', '')}",
                        f"line:{f.get('line_start', '')}",
                        *[str(s).strip() for s in (f.get("source_ids") or []) if str(s).strip()],
                    }
                ),
                separators=(",", ":"),
                ensure_ascii=False,
            )
            normalized_findings.append(f_copy)
            roster.append({"finding_id": unique_fid, "canonical_finding_key": fkey})
        else:
            normalized_findings.append(f)
            roster.append({"finding_id": raw_fid, "canonical_finding_key": compute_canonical_finding_key(f)})
    eligible_findings = normalized_findings
    roster.sort(key=lambda item: (item["finding_id"], item["canonical_finding_key"]))

    return CanonicalAttemptContext(
        canonical_out_dir=canonical_out_dir,
        canonical_attempt_key=canonical_attempt_key,
        root_task_id=root_task_id,
        task_id=task_id,
        packet_version=pver,
        actual_packet_sha256=actual_packet_sha,
        exact_packet_epoch=exact_packet_epoch,
        revision_sha=revision_sha,
        consolidated_review_sha256=review_sha,
        ledger_sha256=ledger_sha,
        tracker_sha256=tracker_sha,
        readiness_sha256=readiness_sha,
        ledger_counters_snapshot={
            "g4_rounds_in_packet": g4_rounds,
            "failed_candidates_in_packet": failed_cands,
            "ledger_state": ledger_state,
        },
        review_data=review_data,
        readiness_data=readiness_data,
        eligible_findings=eligible_findings,
        eligible_finding_roster=roster,
    )


def _is_valid_coordinator_decision_value(val: Any) -> bool:
    if isinstance(val, str):
        return bool(val.strip())
    if isinstance(val, dict):
        primary = val.get("decision") if "decision" in val else val.get("status")
        return isinstance(primary, str) and bool(primary.strip())
    return False


def validate_real_projected_payload_schema(payload_text: str) -> tuple[bool, str | None]:
    """Verify real outbound payload strictly matches the closed 11-field 1.0.0-structured-only schema."""
    prefix = "<g4_finding_data>\n"
    suffix = "\n</g4_finding_data>"
    if not (payload_text.startswith(prefix) and payload_text.endswith(suffix)):
        return (False, "payload_envelope_invalid")
    body = payload_text[len(prefix) : -len(suffix)]
    try:
        parsed = json.loads(body, object_pairs_hook=sg._reject_duplicate_keys)
    except Exception:
        return (False, "payload_json_invalid")
    if not isinstance(parsed, dict):
        return (False, "payload_not_object")
    expected_keys = {
        "finding_layer_tag",
        "packet_layer_tags",
        "file_in_owned_paths",
        "file_in_denied_paths",
        "severity",
        "category",
        "reproduction_verified",
        "detected_by_passes",
        "scope_freeze_applied",
        "g4_rounds_in_packet",
        "failed_candidates_in_packet",
    }
    if set(parsed.keys()) != expected_keys:
        return (False, "payload_keys_mismatch")
    allowed_layers = set(FINDING_LAYER_PRECEDENCE)
    if parsed["finding_layer_tag"] not in allowed_layers:
        return (False, "payload_invalid_finding_layer_tag")
    pkt_tags = parsed["packet_layer_tags"]
    if not isinstance(pkt_tags, list) or not pkt_tags or any(t not in allowed_layers for t in pkt_tags):
        return (False, "payload_invalid_packet_layer_tags")
    for bkey in ("file_in_owned_paths", "file_in_denied_paths", "reproduction_verified", "scope_freeze_applied"):
        if not isinstance(parsed[bkey], bool):
            return (False, f"payload_invalid_bool:{bkey}")
    if parsed["severity"] not in ALLOWED_SEVERITIES:
        return (False, "payload_invalid_severity")
    if parsed["category"] not in ALLOWED_CATEGORIES:
        return (False, "payload_invalid_category")
    if type(parsed["detected_by_passes"]) is not int or parsed["detected_by_passes"] not in (1, 2):
        return (False, "payload_invalid_detected_by_passes")
    for ikey in ("g4_rounds_in_packet", "failed_candidates_in_packet"):
        if type(parsed[ikey]) is not int or parsed[ikey] < 0:
            return (False, f"payload_invalid_int:{ikey}")
    return (True, None)


def _infer_repo_root_from_ledger_path(ledger_path: Path) -> Path:
    resolved = ledger_path.resolve(strict=False)
    for parent in resolved.parents:
        if parent.name == "runs" and parent.parent.name == "harness":
            return parent.parent.parent
    return Path(__file__).resolve().parents[2]


def _read_json_dict_safe(path: Path) -> dict[str, Any] | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def bootstrap_missing_g4_ledger_if_applicable(
    *,
    review_path: Path,
    ledger_path: Path,
    tracker_path: Path,
    readiness_path: Path,
    repo_root: Path,
) -> bool:
    """Atomically bootstrap a missing G4 ledger for a finalized CHANGES_REQUESTED retry attempt."""
    if ledger_path.exists() or ledger_path.is_symlink():
        return False

    resolved_root = repo_root.resolve()
    runs_root = (resolved_root / "harness" / "runs").resolve(strict=False)
    resolved_ledger = ledger_path.resolve(strict=False)
    if (
        resolved_ledger.name != "ledger.json"
        or resolved_ledger == runs_root
        or not resolved_ledger.is_relative_to(runs_root)
    ):
        return False

    review_data = _read_json_dict_safe(review_path)
    tracker_data = _read_json_dict_safe(tracker_path)
    readiness_data = _read_json_dict_safe(readiness_path)
    if review_data is None or tracker_data is None or readiness_data is None:
        return False

    if is_usage_mismatch_blocked_report(review_data):
        return False
    if str(review_data.get("review_gate_status", "")).strip() != "CHANGES_REQUESTED":
        return False
    blocking_count = review_data.get("blocking_open_count")
    if type(blocking_count) is not int or blocking_count <= 0:
        return False
    revision_sha = str(review_data.get("revision_sha") or review_data.get("candidate_sha") or "").strip()
    if not re.fullmatch(r"[0-9a-fA-F]{7,40}", revision_sha):
        return False

    if str(readiness_data.get("status", "")).strip() != "VALID":
        return False
    root_task_id = str(readiness_data.get("root_task_id") or "").strip()
    task_id = str(readiness_data.get("task_id") or "").strip()
    pver = readiness_data.get("packet_version")
    base_sha = str(readiness_data.get("base_sha") or "").strip()
    budget_usd = readiness_data.get("budget_usd")
    if (
        not root_task_id
        or not task_id
        or type(pver) is not int
        or pver < 1
        or not re.fullmatch(r"[0-9a-fA-F]{7,40}", base_sha)
        or not sg._is_finite_number(budget_usd)
        or float(budget_usd) <= 0.0
    ):
        return False
    try:
        safe_root_id = task_runner._validate_safe_task_id(root_task_id, "root_task_id")
        safe_task_id = task_runner._validate_safe_task_id(task_id, "task_id")
    except ValueError:
        return False

    canonical_out_dir = review_path.parent.resolve()
    tracker_entry = _lookup_tracker_attempt(tracker_data, canonical_out_dir)
    tracked_match = False
    if tracker_entry is not None:
        tracked_match = str(tracker_entry.get("candidate_sha", "")).strip() == revision_sha
    else:
        for bucket_key in ("completed_attempts", "attempts"):
            bucket = tracker_data.get(bucket_key)
            if isinstance(bucket, dict):
                for ent in bucket.values():
                    if isinstance(ent, dict) and str(ent.get("candidate_sha", "")).strip() == revision_sha:
                        tracked_match = True
                        break
            if tracked_match:
                break
    if not tracked_match:
        return False

    rounds_candidates: list[int] = []
    for k in ("g4_rounds_total", "total_rounds"):
        val = tracker_data.get(k)
        if type(val) is int and val >= 0:
            rounds_candidates.append(val)
    comp_map = tracker_data.get("completed_attempts")
    if isinstance(comp_map, dict):
        rounds_candidates.append(len(comp_map))
    att_map = tracker_data.get("attempts")
    if isinstance(att_map, dict):
        rounds_candidates.append(len(att_map))
    rounds_from_tracker = max(rounds_candidates) if rounds_candidates else 0
    seeded_rounds = max(1, rounds_from_tracker)

    with task_runner._ledger_lock(resolved_ledger):
        if resolved_ledger.exists() or resolved_ledger.is_symlink():
            return False
        now_iso = task_runner._now_utc().isoformat()
        merged_deadlines = task_runner.load_deadlines_sec(repo_root=resolved_root)
        merged_breakers = task_runner.load_circuit_breakers(repo_root=resolved_root)
        ledger: dict[str, Any] = {
            "schema_version": 2,
            "root_task_id": safe_root_id,
            "task_id": safe_task_id,
            "packet_version": int(pver),
            "base_sha": base_sha,
            "candidate_sha": revision_sha,
            "state": "ACTIVE_PEER_G1",
            "created_at_utc": now_iso,
            "updated_at_utc": now_iso,
            "deadlines_sec": merged_deadlines,
            "circuit_breakers": merged_breakers,
            "total_candidates": 0,
            "candidates_in_packet": 0,
            "failed_candidates_in_packet": 0,
            "consecutive_failed_candidates": 0,
            "g4_rounds_total": seeded_rounds,
            "g4_rounds_in_packet": seeded_rounds,
            "g4_invocations_by_sha": {},
            "active_g4_reservations": {},
            "last_g4_candidate_sha": revision_sha,
            "last_g4_status": "CHANGES_REQUESTED",
            "auto_replans_used": 0,
            "human_cap_increases_used": 0,
            "split_replan_history": [],
            "transient_retries_in_stage": 0,
            "budget_limit_usd": float(budget_usd),
            "spent_api_equiv_usd": 0.0,
            "active_reservations": {},
            "budget_warning": False,
            "usage_by_conversation": {},
            "events": [],
        }
        task_runner._ensure_ledger_defaults(
            ledger,
            policy_breakers=merged_breakers,
            policy_deadlines=merged_deadlines,
        )
        task_runner._append_event(
            ledger,
            "G4_CHANGES_REQUESTED_BOOTSTRAP",
            {
                "revision_sha": revision_sha,
                "task_id": safe_task_id,
                "packet_version": int(pver),
                "review_path": review_path.resolve().as_posix(),
            },
        )
        task_runner.save_ledger(resolved_ledger, ledger)
    return True


def record_decision(
    *,
    review_path: Path,
    ledger_path: Path,
    tracker_path: Path,
    readiness_path: Path,
    coordinator_decisions: dict[str, Any],
    clock: Callable[[], float] | None = None,
    auto_bootstrap_ledger: bool = False,
    repo_root: Path | None = None,
) -> tuple[Path, dict[str, Any]]:
    """Atomically write-once publish `<canonical_out_dir>/g4_triage_decision.json` via `os.link`."""
    if auto_bootstrap_ledger:
        eff_repo_root = (
            repo_root.resolve()
            if repo_root is not None
            else _infer_repo_root_from_ledger_path(ledger_path)
        )
        bootstrap_missing_g4_ledger_if_applicable(
            review_path=review_path,
            ledger_path=ledger_path,
            tracker_path=tracker_path,
            readiness_path=readiness_path,
            repo_root=eff_repo_root,
        )
    ctx = validate_real_attempt_provenance(
        review_path=review_path,
        ledger_path=ledger_path,
        tracker_path=tracker_path,
        readiness_path=readiness_path,
    )
    if not isinstance(coordinator_decisions, dict):
        raise ValueError("coordinator_decisions must be a JSON object mapping finding_id -> decision.")

    roster_ids = [item["finding_id"] for item in ctx.eligible_finding_roster]
    if len(roster_ids) != len(set(roster_ids)):
        raise ValueError("Duplicate finding_id detected in eligible_finding_roster.")
    roster_id_set = set(roster_ids)
    decision_ids = set(coordinator_decisions.keys())
    if decision_ids != roster_id_set:
        raise ValueError(
            f"coordinator_decisions keys must match eligible_finding_roster 1-to-1: "
            f"missing={sorted(roster_id_set - decision_ids)}, extra={sorted(decision_ids - roster_id_set)}"
        )
    for fid, dval in coordinator_decisions.items():
        if not _is_valid_coordinator_decision_value(dval):
            raise ValueError(f"coordinator_decisions[{fid!r}] must be a non-empty decision (null/empty rejected).")

    now_ts = (clock or time.time)()
    record: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "decision_event_id": str(uuid.uuid4()),
        "committed_at_utc": sg.utc_now_iso(now_ts),
        "canonical_attempt_key": ctx.canonical_attempt_key,
        "root_task_id": ctx.root_task_id,
        "task_id": ctx.task_id,
        "packet_version": ctx.packet_version,
        "actual_packet_sha256": ctx.actual_packet_sha256,
        "exact_packet_epoch": ctx.exact_packet_epoch,
        "revision_sha": ctx.revision_sha,
        "consolidated_review_sha256": ctx.consolidated_review_sha256,
        "ledger_sha256_at_commit": ctx.ledger_sha256,
        "tracker_sha256_at_commit": ctx.tracker_sha256,
        "readiness_sha256": ctx.readiness_sha256,
        "ledger_counters_snapshot": dict(ctx.ledger_counters_snapshot),
        "eligible_finding_roster": list(ctx.eligible_finding_roster),
        "coordinator_decisions": dict(coordinator_decisions),
    }

    decision_path = ctx.canonical_out_dir / "g4_triage_decision.json"
    won, _tmp = sg.atomic_link_publish(decision_path, record)
    if not won:
        raise FileExistsError(f"g4_triage_decision.json already exists (write-once): {decision_path}")
    return decision_path, record


record_g4_triage_decision = record_decision


# ---------------------------------------------------------------------------
# Base Binding & Path-Specific Grants (V5 §3.1, V6 §3.1, V7 §3)
# ---------------------------------------------------------------------------


def compute_billing_account_scope(gcp_project_number: str, binding_id: str) -> str:
    """Stable billing-account scope key surviving API key rotation (V6 §6)."""
    raw = f"{gcp_project_number.strip()}|{binding_id.strip()}".encode()
    return sg.sha256_bytes(raw)[:12]


def verify_base_binding_snapshot(
    binding: dict[str, Any],
    *,
    api_key: str,
    expected_binding_id: str,
) -> tuple[bool, str | None]:
    """Verify base paid-deployment-binding invariants on a single locked JSON snapshot."""
    if not isinstance(binding, dict):
        return (False, "binding_not_dict")
    if str(binding.get("binding_id", "")).strip() != expected_binding_id.strip():
        return (False, "binding_id_mismatch")
    if str(binding.get("billing_tier", "")).strip() != "paid_prepay_no_training":
        return (False, "billing_tier_mismatch")
    proj = binding.get("gcp_project_number")
    # Explicit G4 strictness: gcp_project_number must be numeric digits string
    if not isinstance(proj, str) or not proj.strip().isdigit():
        return (False, "gcp_project_number_non_numeric")
    if not isinstance(binding.get("owner_authorized_by"), str) or not binding["owner_authorized_by"].strip():
        return (False, "owner_authorized_by_missing")
    if not isinstance(binding.get("paid_verified_at_utc"), str) or not binding["paid_verified_at_utc"].strip():
        return (False, "paid_verified_at_utc_missing")
    expected_fp = sg.salted_key_fingerprint(api_key.strip())
    if str(binding.get("key_fingerprint_sha256", "")).strip() != expected_fp:
        return (False, "key_fingerprint_mismatch")
    return (True, None)


def _check_cap_dominance(
    policy: G4Policy,
    approved_limits: Any,
    limit_keys: tuple[str, ...],
) -> tuple[bool, str | None]:
    if not isinstance(approved_limits, dict):
        return (False, "approved_limits_missing")
    for key in limit_keys:
        grant_val = approved_limits.get(key)
        if not sg._is_finite_number(grant_val) or float(grant_val) <= 0.0:
            return (False, f"invalid_grant_limit:{key}")
        policy_val = getattr(policy, key)
        if float(policy_val) > float(grant_val):
            return (False, f"cap_dominance_violated:{key}")
    return (True, None)


def verify_g4_synthetic_grant(
    binding: dict[str, Any],
    *,
    api_key: str,
    policy: G4Policy,
    policy_sha256: str,
    manifest_sha256: str,
) -> tuple[bool, str | None]:
    """Positive predicate verifying `g4_synthetic_grant` on a locked binding snapshot."""
    base_ok, base_reason = verify_base_binding_snapshot(
        binding, api_key=api_key, expected_binding_id=policy.deployment_binding_id
    )
    if not base_ok:
        return (False, base_reason)

    grant = binding.get("g4_synthetic_grant")
    if not isinstance(grant, dict):
        return (False, "missing_g4_synthetic_grant")
    if grant.get("schema_version") != SCHEMA_VERSION:
        return (False, "synthetic_grant_schema_mismatch")
    if grant.get("revoked") is not False:
        return (False, "synthetic_grant_revoked")
    if not isinstance(grant.get("approved_by"), str) or not grant["approved_by"].strip():
        return (False, "synthetic_grant_approved_by_missing")
    if not isinstance(grant.get("approved_at_utc"), str) or not grant["approved_at_utc"].strip():
        return (False, "synthetic_grant_approved_at_missing")
    if grant.get("approved_manifest_sha256") != manifest_sha256:
        return (False, "synthetic_grant_manifest_mismatch")
    if grant.get("approved_policy_sha256") != policy_sha256:
        return (False, "synthetic_grant_policy_mismatch")
    if grant.get("approved_rubric_sha256") != FROZEN_G4_RUBRIC_V1_SHA256:
        return (False, "synthetic_grant_rubric_mismatch")
    if grant.get("approved_provider_model") != policy.model:
        return (False, "synthetic_grant_model_mismatch")
    if grant.get("approved_recipient") != APPROVED_RECIPIENT:
        return (False, "synthetic_grant_recipient_mismatch")
    return _check_cap_dominance(policy, grant.get("approved_limits"), SYNTHETIC_LIMIT_KEYS)


def verify_g4_triage_grant(
    binding: dict[str, Any],
    *,
    api_key: str,
    policy: G4Policy,
    policy_sha256: str,
) -> tuple[bool, str | None]:
    """Positive predicate verifying `g4_triage_grant` on a locked binding snapshot."""
    base_ok, base_reason = verify_base_binding_snapshot(
        binding, api_key=api_key, expected_binding_id=policy.deployment_binding_id
    )
    if not base_ok:
        return (False, base_reason)

    grant = binding.get("g4_triage_grant")
    if not isinstance(grant, dict):
        return (False, "missing_g4_triage_grant")
    if grant.get("schema_version") != SCHEMA_VERSION:
        return (False, "triage_grant_schema_mismatch")
    if grant.get("revoked") is not False:
        return (False, "triage_grant_revoked")
    if not isinstance(grant.get("approved_by"), str) or not grant["approved_by"].strip():
        return (False, "triage_grant_approved_by_missing")
    if not isinstance(grant.get("approved_at_utc"), str) or not grant["approved_at_utc"].strip():
        return (False, "triage_grant_approved_at_missing")
    if (
        grant.get("approved_projection_version") != PROJECTION_VERSION
        or policy.projection_version != PROJECTION_VERSION
    ):
        return (False, "triage_grant_projection_mismatch")
    if grant.get("approved_data_classes") != list(APPROVED_DATA_CLASSES):
        return (False, "triage_grant_data_classes_mismatch")
    if grant.get("approved_policy_sha256") != policy_sha256:
        return (False, "triage_grant_policy_mismatch")
    if grant.get("approved_rubric_sha256") != FROZEN_G4_RUBRIC_V1_SHA256:
        return (False, "triage_grant_rubric_mismatch")
    if grant.get("approved_provider_model") != policy.model:
        return (False, "triage_grant_model_mismatch")
    if grant.get("approved_recipient") != APPROVED_RECIPIENT:
        return (False, "triage_grant_recipient_mismatch")
    embargo_pk = grant.get("embargo_public_key_sha256")
    if embargo_pk is not None and (not isinstance(embargo_pk, str) or not HEX64_RE.match(embargo_pk)):
        return (False, "triage_grant_invalid_embargo_pk")
    return _check_cap_dominance(policy, grant.get("approved_limits"), TRIAGE_LIMIT_KEYS)


# ---------------------------------------------------------------------------
# Bounded Monotonic File Locking, Budget Ledger, Cooldown & Loss Stream
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def _bounded_file_lock(
    lock_path: Path,
    *,
    timeout_sec: float = 2.0,
    mono_clock: Callable[[], float] | None = None,
) -> Iterator[None]:
    """Cross-platform advisory file lock bounded by time.monotonic()."""
    mclock = mono_clock or time.monotonic
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = lock_path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            fh.seek(0)
            if fh.tell() == 0 and lock_path.stat().st_size == 0:
                fh.write(b"0")
                fh.flush()
            fh.seek(0)
            deadline = mclock() + max(0.0, timeout_sec)
            while True:
                try:
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if mclock() >= deadline:
                        raise G4LockTimeoutError(f"Lock timeout on {lock_path}") from exc
                    time.sleep(0.01)
            try:
                yield
            finally:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            deadline = mclock() + max(0.0, timeout_sec)
            while True:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if mclock() >= deadline:
                        raise G4LockTimeoutError(f"Lock timeout on {lock_path}") from exc
                    time.sleep(0.01)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    finally:
        fh.close()


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.tmp.{uuid.uuid4().hex}"
    encoded = json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False).encode("utf-8")
    with tmp_path.open("wb") as fh:
        fh.write(encoded)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)


def _utc_day_str(now_ts: float | None = None) -> str:
    dt = datetime.now(UTC) if now_ts is None else datetime.fromtimestamp(now_ts, tz=UTC)
    return dt.strftime("%Y-%m-%d")


class G4BudgetLedger:
    """Atomic multi-limit pre-call budget ledger keyed by stable billing_account_scope."""

    def __init__(
        self,
        *,
        state_dir: Path,
        billing_account_scope: str,
        utc_clock: Callable[[], float] | None = None,
        mono_clock: Callable[[], float] | None = None,
    ) -> None:
        self._state_dir = state_dir
        self.billing_account_scope = billing_account_scope
        self._utc_clock = utc_clock or time.time
        self._mono_clock = mono_clock or time.monotonic
        self.ledger_path = state_dir / f"g4-budget-{billing_account_scope}.json"
        self.lock_path = state_dir / f"g4-budget-{billing_account_scope}.lock"

    def _read_unlocked(self) -> dict[str, Any]:
        """Read existing budget ledger; fail closed on missing/null/corrupt fields in existing file."""
        if not self.ledger_path.exists():
            return {"schema_version": SCHEMA_VERSION, "days": {}, "attempts": {}, "roots": {}, "debits": {}}
        if not self.ledger_path.is_file():
            raise OSError(f"Budget ledger path is not a regular file: {self.ledger_path}")
        raw_text = self.ledger_path.read_text(encoding="utf-8")
        data = json.loads(raw_text)
        if not isinstance(data, dict):
            raise ValueError("Budget ledger root must be a JSON object.")
        if data.get("schema_version") != SCHEMA_VERSION:
            raise ValueError("Budget ledger missing or invalid schema_version.")
        for dict_key in ("days", "attempts", "roots", "debits"):
            if dict_key not in data or not isinstance(data[dict_key], dict):
                raise ValueError(f"Budget ledger field '{dict_key}' must be a present JSON object.")
        return data

    def try_atomic_debit(
        self,
        *,
        policy: G4Policy,
        attempt_key: str,
        root_key: str,
        eval_key_sha256: str,
        outbound_payload_sha256: str,
        policy_sha256: str,
        projected_bytes: int,
        lock_timeout_sec: float = 2.0,
    ) -> tuple[bool, dict[str, Any] | None, str | None]:
        """Atomically verify all caps and record immutable pre-call debit."""
        try:
            with _bounded_file_lock(self.lock_path, timeout_sec=lock_timeout_sec, mono_clock=self._mono_clock):
                data = self._read_unlocked()
                day_key = _utc_day_str(self._utc_clock())
                if day_key in data["days"]:
                    day_bucket = data["days"][day_key]
                    if not isinstance(day_bucket, dict):
                        raise ValueError(f"Budget ledger days[{day_key!r}] must be a JSON object.")
                    for req_k in ("calls", "projected_bytes", "estimated_spend_usd"):
                        if req_k not in day_bucket:
                            raise ValueError(f"Budget ledger days[{day_key!r}] missing '{req_k}'.")
                    raw_d_calls = day_bucket["calls"]
                    raw_d_bytes = day_bucket["projected_bytes"]
                    raw_d_spend = day_bucket["estimated_spend_usd"]
                else:
                    day_bucket = {"calls": 0, "projected_bytes": 0, "estimated_spend_usd": 0.0}
                    data["days"][day_key] = day_bucket
                    raw_d_calls = 0
                    raw_d_bytes = 0
                    raw_d_spend = 0.0

                raw_att = data["attempts"].get(attempt_key, 0)
                raw_root = data["roots"].get(root_key, 0)
                if (
                    type(raw_att) is not int
                    or raw_att < 0
                    or type(raw_root) is not int
                    or raw_root < 0
                    or type(raw_d_calls) is not int
                    or raw_d_calls < 0
                    or type(raw_d_bytes) is not int
                    or raw_d_bytes < 0
                    or not sg._is_finite_number(raw_d_spend)
                    or float(raw_d_spend) < 0.0
                ):
                    raise ValueError("Budget ledger counter has invalid type or negative value.")
                attempt_calls = raw_att
                root_calls = raw_root
                day_calls = raw_d_calls
                day_bytes = raw_d_bytes
                day_spend = float(raw_d_spend)

                if attempt_calls >= policy.max_calls_per_attempt:
                    return (False, None, "attempt_calls_cap")
                if root_calls >= policy.max_calls_per_root_task:
                    return (False, None, "root_task_calls_cap")
                if day_calls >= policy.max_calls_per_utc_day:
                    return (False, None, "utc_day_calls_cap")
                if day_bytes + projected_bytes > policy.max_input_bytes_per_utc_day:
                    return (False, None, "utc_day_bytes_cap")
                if round(day_spend + policy.estimated_call_cost_usd, 8) > round(
                    policy.max_estimated_spend_usd_per_utc_day, 8
                ):
                    return (False, None, "utc_day_estimated_spend_cap")

                debit_tx_id = str(uuid.uuid4())
                debit_record: dict[str, Any] = {
                    "debit_tx_id": debit_tx_id,
                    "charged_utc_day": day_key,
                    "eval_key_sha256": eval_key_sha256,
                    "outbound_payload_sha256": outbound_payload_sha256,
                    "policy_sha256": policy_sha256,
                    "recipient": APPROVED_RECIPIENT,
                    "charged_projected_bytes": int(projected_bytes),
                    "charged_estimated_spend_usd": float(policy.estimated_call_cost_usd),
                }
                day_bucket["calls"] = day_calls + 1
                day_bucket["projected_bytes"] = day_bytes + int(projected_bytes)
                day_bucket["estimated_spend_usd"] = round(
                    day_spend + float(policy.estimated_call_cost_usd), 8
                )
                data["attempts"][attempt_key] = attempt_calls + 1
                data["roots"][root_key] = root_calls + 1
                data["debits"][debit_tx_id] = debit_record
                _atomic_write_json(self.ledger_path, data)
                return (True, debit_record, None)
        except (G4LockTimeoutError, OSError, json.JSONDecodeError, ValueError, TypeError, AttributeError):
            return (False, None, "budget_ledger_unavailable_or_corrupt")

    def get_debit_record(self, debit_tx_id: str) -> dict[str, Any] | None:
        try:
            data = self._read_unlocked()
        except (OSError, json.JSONDecodeError, ValueError, TypeError):
            return None
        rec = data.get("debits", {}).get(debit_tx_id)
        return rec if isinstance(rec, dict) else None


class G4CooldownManager:
    """Isolated G4 cooldown lease plus read-only one-way G0.5b 402/429 backoff check."""

    def __init__(
        self,
        *,
        state_dir: Path,
        billing_account_scope: str,
        repo_root: Path,
        provider: str,
        model: str,
        key_fingerprint: str,
        utc_clock: Callable[[], float] | None = None,
        mono_clock: Callable[[], float] | None = None,
    ) -> None:
        self._state_dir = state_dir
        self._utc_clock = utc_clock or time.time
        self._mono_clock = mono_clock or time.monotonic
        self.state_path = state_dir / f"cooldown-g4-{billing_account_scope}.json"
        self.lock_path = state_dir / f"cooldown-g4-{billing_account_scope}.lock"
        g05b_scope = f"{repo_root.resolve()}|{provider}|{model}|{key_fingerprint[:12]}"
        g05b_hash = sg.sha256_bytes(g05b_scope.encode("utf-8"))[:16]
        self.g05b_state_path = state_dir / f"cooldown-{g05b_hash}.json"

    def is_g05b_cooldown_active(self) -> bool:
        """Read-only check of G0.5b cooldown file for one-way 402/429 backoff."""
        if not self.g05b_state_path.is_file():
            return False
        try:
            data = json.loads(self.g05b_state_path.read_text(encoding="utf-8"))
        except Exception:
            return False
        if not isinstance(data, dict):
            return False
        now = self._utc_clock()
        cd_until = data.get("cooldown_until_ts", 0.0)
        reason = str(data.get("cooldown_reason") or "")
        if (
            sg._is_finite_number(cd_until)
            and float(cd_until) > now
            and float(cd_until) <= now + 3600.0
            and ("402" in reason or "429" in reason)
        ):
            return True
        return False

    def try_acquire_call_slot(
        self,
        policy: G4Policy,
        *,
        lock_timeout_sec: float = 2.0,
    ) -> tuple[bool, str | None, str | None]:
        """Acquire isolated G4 half-open lease; backs off one-way if G0.5b is in 402/429 cooldown."""
        if self.is_g05b_cooldown_active():
            return (False, None, "g05b_one_way_cooldown")
        try:
            with _bounded_file_lock(self.lock_path, timeout_sec=lock_timeout_sec, mono_clock=self._mono_clock):
                now = self._utc_clock()
                state: dict[str, Any] = {}
                if self.state_path.is_file():
                    try:
                        loaded = json.loads(self.state_path.read_text(encoding="utf-8"))
                        if isinstance(loaded, dict):
                            state = loaded
                    except Exception:
                        state = {}
                cd_until = state.get("cooldown_until_ts", 0.0)
                lease_until = state.get("half_open_lease_until_ts", 0.0)
                if sg._is_finite_number(cd_until) and now < float(cd_until) <= now + 3600.0:
                    return (False, None, "g4_cooldown_active")
                if sg._is_finite_number(lease_until) and now < float(lease_until) <= now + 120.0:
                    return (False, None, "g4_lease_active")

                token = str(uuid.uuid4())
                new_state = {
                    "cooldown_until_ts": 0.0,
                    "cooldown_reason": state.get("cooldown_reason"),
                    "half_open_lease_until_ts": now + policy.half_open_lease_sec,
                    "half_open_lease_until_utc": sg.utc_now_iso(now + policy.half_open_lease_sec),
                    "lease_owner_token": token,
                    "updated_at_utc": sg.utc_now_iso(now),
                }
                _atomic_write_json(self.state_path, new_state)
                return (True, token, None)
        except (G4LockTimeoutError, OSError):
            return (False, None, "g4_cooldown_lock_unavailable")

    def release_call_slot(
        self,
        *,
        lease_owner_token: str,
        cooldown_sec: float,
        reason: str | None,
        lock_timeout_sec: float = 2.0,
    ) -> bool:
        try:
            with _bounded_file_lock(self.lock_path, timeout_sec=lock_timeout_sec, mono_clock=self._mono_clock):
                now = self._utc_clock()
                if not self.state_path.is_file():
                    return False
                state = json.loads(self.state_path.read_text(encoding="utf-8"))
                if state.get("lease_owner_token") != lease_owner_token:
                    return False
                cd_until = now + cooldown_sec if cooldown_sec > 0.0 else 0.0
                new_state = {
                    "cooldown_until_ts": cd_until,
                    "cooldown_until_utc": sg.utc_now_iso(cd_until) if cd_until > 0.0 else None,
                    "cooldown_reason": reason if cd_until > 0.0 else None,
                    "half_open_lease_until_ts": 0.0,
                    "half_open_lease_until_utc": None,
                    "lease_owner_token": None,
                    "updated_at_utc": sg.utc_now_iso(now),
                }
                _atomic_write_json(self.state_path, new_state)
                return True
        except (G4LockTimeoutError, OSError, json.JSONDecodeError):
            return False


def append_g4_telemetry_loss(
    *,
    state_dir: Path,
    canonical_attempt_key: str,
    finding_id: str,
    eval_key_sha256: str | None,
    policy_sha256: str | None,
    loss_reason: str,
    clock: Callable[[], float] | None = None,
) -> tuple[bool, str | None]:
    """Append one G4.5 loss entry to isolated telemetry-loss-g4.jsonl (never touches G0.5b loss log)."""
    now_ts = (clock or time.time)()
    entry = {
        "schema_version": SCHEMA_VERSION,
        "timestamp_utc": sg.utc_now_iso(now_ts),
        "canonical_attempt_key": canonical_attempt_key,
        "finding_id": finding_id,
        "eval_key_sha256": eval_key_sha256,
        "policy_sha256": policy_sha256,
        "loss_reason": loss_reason,
    }
    loss_path = state_dir / TELEMETRY_LOSS_G4_FILENAME
    try:
        state_dir.mkdir(parents=True, exist_ok=True)
        with loss_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, sort_keys=True, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        return (True, None)
    except OSError:
        return (False, sg.LOSS_SINK_UNAVAILABLE_CODE)


# ---------------------------------------------------------------------------
# 10-Point Locked Final Admission Predicate (V6 §3.1, V7 §§3 & 5)
# ---------------------------------------------------------------------------


def authorize_and_consume_send_permit(
    *,
    state_dir: Path,
    policy_path: Path,
    rubric_path: Path,
    expected_policy_sha256: str,
    expected_payload_sha256: str,
    payload_text: str,
    permit_path: Path,
    reservation_path: Path,
    api_key: str,
    t_call_cutoff_mono: float,
    synthetic_case_id: str | None = None,
    manifest_sha256: str | None = None,
    decision_path: Path | None = None,
    expected_canonical_attempt_key: str | None = None,
    expected_review_sha256: str | None = None,
    expected_readiness_sha256: str | None = None,
    expected_packet_sha256: str | None = None,
    expected_packet_epoch: str | None = None,
    finding_id: str | None = None,
    mono_clock: Callable[[], float] | None = None,
    env: dict[str, str] | None = None,
    lock_timeout_sec: float = 2.0,
) -> AdmissionResult:
    """Single normative 10-point final-admission predicate under paid-deployment-binding.lock.

    Reads ONE locked snapshot of `paid-deployment-binding.json`. Any failure aborts
    with 0 HTTP sends. On success, atomically transitions `permit.state` from
    `RESERVED` -> `CONSUMED` while still holding `paid-deployment-binding.lock`.
    """
    mclock = mono_clock or time.monotonic
    env_map = env if env is not None else os.environ

    # Step 1: Emergency kill switch
    if env_map.get(sg.DISABLE_ENV_VAR, "").strip() == "1":
        return AdmissionResult(False, "SKIPPED_DISABLED", "kill_switch_env")

    # Step 2: Re-read policy, verify SHA-256 and active mode
    try:
        policy, actual_policy_sha = load_g4_policy(policy_path)
    except G4PolicyError as exc:
        return AdmissionResult(False, "SKIPPED_POLICY_DRIFT", str(exc))
    if actual_policy_sha != expected_policy_sha256:
        return AdmissionResult(False, "SKIPPED_POLICY_DRIFT", "policy_sha256_drift")
    if policy.mode != "advisory_with_fallback":
        return AdmissionResult(False, "SKIPPED_DISABLED", f"policy_mode:{policy.mode}")

    # Step 3: Frozen rubric verification
    try:
        verified_rubric, rubric_sha = load_g4_rubric(rubric_path)
    except G4PolicyError as exc:
        return AdmissionResult(False, "SKIPPED_POLICY_DRIFT", str(exc))
    if rubric_sha != FROZEN_G4_RUBRIC_V1_SHA256:
        return AdmissionResult(False, "SKIPPED_POLICY_DRIFT", "rubric_sha256_mismatch")

    # V7 §5: Reject forged future cutoffs
    if t_call_cutoff_mono > mclock() + policy.provider_wall_deadline_sec + 0.1:
        return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "forged_future_call_cutoff_mono")

    # Step 4: Provenance & payload integrity
    payload_bytes = payload_text.encode("utf-8")
    actual_payload_sha = sg.sha256_bytes(payload_bytes)
    if actual_payload_sha != expected_payload_sha256:
        return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "payload_sha256_mismatch")

    is_synthetic = synthetic_case_id is not None
    if is_synthetic:
        if policy.outbound_data_policy != "synthetic_only":
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "synthetic_requires_synthetic_only")
        if not manifest_sha256 or manifest_sha256 != policy.synthetic_manifest_sha256:
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "synthetic_manifest_sha_mismatch")
    else:
        if policy.outbound_data_policy != "redacted_g4_allowed":
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "real_requires_redacted_g4_allowed")
        if len(payload_bytes) > MAX_PROJECTION_BYTES:
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "real_payload_exceeds_1024_bytes")
        schema_ok, schema_reason = validate_real_projected_payload_schema(payload_text)
        if not schema_ok:
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", schema_reason)
        if sg._check_forbidden_egress_patterns(payload_text) is not None:
            return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "forbidden_egress_pattern")

    # Step 5: Real source & frozen decision check (real path only)
    if not is_synthetic:
        if decision_path is None or not decision_path.is_file():
            return AdmissionResult(False, "SKIPPED_NO_COMMITTED_DECISION", "decision_missing")
        try:
            decision = json.loads(decision_path.read_text(encoding="utf-8"))
        except Exception:
            return AdmissionResult(False, "SKIPPED_NO_COMMITTED_DECISION", "decision_corrupt")
        if not isinstance(decision, dict):
            return AdmissionResult(False, "SKIPPED_NO_COMMITTED_DECISION", "decision_not_dict")
        if (
            decision.get("canonical_attempt_key") != expected_canonical_attempt_key
            or decision.get("consolidated_review_sha256") != expected_review_sha256
            or decision.get("readiness_sha256") != expected_readiness_sha256
            or decision.get("actual_packet_sha256") != expected_packet_sha256
            or decision.get("exact_packet_epoch") != expected_packet_epoch
        ):
            return AdmissionResult(False, "SKIPPED_LATE_OR_STALE_DECISION", "decision_digest_mismatch")
        roster = decision.get("eligible_finding_roster")
        coord_decisions = decision.get("coordinator_decisions")
        if (
            not isinstance(roster, list)
            or not isinstance(coord_decisions, dict)
            or not any(isinstance(item, dict) and item.get("finding_id") == finding_id for item in roster)
            or not _is_valid_coordinator_decision_value(coord_decisions.get(finding_id))
        ):
            return AdmissionResult(False, "SKIPPED_LATE_OR_STALE_DECISION", "finding_not_in_decision_roster")

    # Steps 6-10: Linearized under paid-deployment-binding.lock
    binding_lock = state_dir / BINDING_LOCK_FILENAME
    binding_path = state_dir / BINDING_FILENAME
    try:
        with _bounded_file_lock(binding_lock, timeout_sec=lock_timeout_sec, mono_clock=mclock):
            # Re-check kill switch inside lock
            if env_map.get(sg.DISABLE_ENV_VAR, "").strip() == "1":
                return AdmissionResult(False, "SKIPPED_DISABLED", "kill_switch_env")

            if not binding_path.is_file():
                return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "binding_file_missing")
            try:
                binding_snapshot = json.loads(binding_path.read_text(encoding="utf-8"))
            except Exception:
                return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", "binding_file_corrupt")

            # Step 6 & 7: Base binding + path-specific grant on ONE locked snapshot
            if is_synthetic:
                grant_ok, grant_reason = verify_g4_synthetic_grant(
                    binding_snapshot,
                    api_key=api_key,
                    policy=policy,
                    policy_sha256=actual_policy_sha,
                    manifest_sha256=str(manifest_sha256),
                )
            else:
                grant_ok, grant_reason = verify_g4_triage_grant(
                    binding_snapshot,
                    api_key=api_key,
                    policy=policy,
                    policy_sha256=actual_policy_sha,
                )
            if not grant_ok:
                return AdmissionResult(False, "SKIPPED_EGRESS_POLICY", grant_reason)

            billing_scope = compute_billing_account_scope(
                str(binding_snapshot["gcp_project_number"]),
                str(binding_snapshot["binding_id"]),
            )

            # Read permit & reservation
            if not permit_path.is_file() or not reservation_path.is_file():
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "permit_or_reservation_missing")
            try:
                permit = json.loads(permit_path.read_text(encoding="utf-8"))
                reservation = json.loads(reservation_path.read_text(encoding="utf-8"))
            except Exception:
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "permit_or_reservation_corrupt")
            if not isinstance(permit, dict) or not isinstance(reservation, dict):
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "permit_or_reservation_not_dict")

            # Step 9a: Permit state & owner/eval identity match
            if permit.get("state") == "CONSUMED":
                return AdmissionResult(False, "SKIPPED_PERMIT_ALREADY_CONSUMED", "permit_already_consumed")
            if permit.get("state") != "RESERVED":
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", f"permit_state:{permit.get('state')}")
            if (
                permit.get("owner_token") != reservation.get("owner_token")
                or permit.get("eval_key_sha256") != reservation.get("eval_key_sha256")
            ):
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "permit_reservation_identity_mismatch")

            # Step 8: Exact durable debit match (immutable charged_utc_day — never compared to send day)
            debit_tx_id = str(permit.get("debit_tx_id") or "").strip()
            if not debit_tx_id:
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "missing_debit_tx_id")
            budget = G4BudgetLedger(
                state_dir=state_dir,
                billing_account_scope=billing_scope,
                mono_clock=mclock,
            )
            debit_rec = budget.get_debit_record(debit_tx_id)
            if debit_rec is None:
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "debit_record_missing")
            if (
                debit_rec.get("debit_tx_id") != debit_tx_id
                or debit_rec.get("eval_key_sha256") != permit.get("eval_key_sha256")
                or debit_rec.get("outbound_payload_sha256") != actual_payload_sha
                or debit_rec.get("policy_sha256") != actual_policy_sha
                or debit_rec.get("recipient") != APPROVED_RECIPIENT
                or debit_rec.get("charged_projected_bytes") != permit.get("charged_projected_bytes")
                or debit_rec.get("charged_projected_bytes") != len(payload_bytes)
                or float(debit_rec.get("charged_estimated_spend_usd", -1.0))
                != float(permit.get("charged_estimated_spend_usd", -2.0))
                or not isinstance(debit_rec.get("charged_utc_day"), str)
                or debit_rec.get("charged_utc_day") != permit.get("charged_utc_day")
            ):
                return AdmissionResult(False, "SKIPPED_INVALID_PERMIT", "debit_identity_mismatch")

            # Step 9b: Monotonic budget check right before consumption
            if (t_call_cutoff_mono - mclock()) < policy.min_provider_call_sec:
                return AdmissionResult(False, "SKIPPED_OBSERVER_BUDGET", "remaining_below_min_provider_call_sec")

            # Step 10: Atomically consume permit while holding paid-deployment-binding.lock
            updated_permit = dict(permit)
            updated_permit["state"] = "CONSUMED"
            updated_permit["consumed_at_mono"] = mclock()
            _atomic_write_json(permit_path, updated_permit)

            return AdmissionResult(
                True,
                "ADMITTED",
                None,
                binding_snapshot=binding_snapshot,
                billing_account_scope=billing_scope,
                verified_policy=policy,
                verified_rubric=verified_rubric,
            )
    except (G4LockTimeoutError, OSError):
        return AdmissionResult(False, "SKIPPED_OBSERVER_BUDGET", "binding_lock_timeout")


# ---------------------------------------------------------------------------
# Locked Supervisor Publication Truth Table (V7 §4, DR-004)
# ---------------------------------------------------------------------------


def _reservation_paths(canonical_out_dir: Path, eval_key_sha256: str) -> tuple[Path, Path, Path]:
    res_dir = canonical_out_dir / ".g4_reservations"
    prefix = eval_key_sha256[:16]
    return (
        res_dir / f"{prefix}.json",
        res_dir / f"{prefix}.lock",
        res_dir / f"permit.{prefix}.json",
    )


def _embargo_artifact_path(
    *,
    state_dir: Path,
    canonical_attempt_key: str,
    finding_id: str,
    payload_sha256: str,
    policy_sha256: str,
    g4_criteria_sha256: str,
) -> Path:
    safe_fid = re.sub(r"[^A-Za-z0-9._-]", "_", finding_id)[:64]
    filename = (
        f"semantic_gate_g4.{safe_fid}."
        f"{payload_sha256[:12]}.{policy_sha256[:12]}.{g4_criteria_sha256[:12]}.json"
    )
    return state_dir / "g4-embargo" / canonical_attempt_key[:24] / filename


def _matches_existing_committed_bytes(
    *,
    embargo_path: Path,
    reservation: dict[str, Any],
    expected_eval_key_sha256: str,
) -> bool:
    if reservation.get("state") != "COMMITTED_IN_BUDGET":
        return False
    if reservation.get("eval_key_sha256") != expected_eval_key_sha256:
        return False
    recorded_sha = reservation.get("embargo_artifact_sha256")
    if not isinstance(recorded_sha, str) or not HEX64_RE.match(recorded_sha):
        return False
    if not embargo_path.is_file():
        return False
    return sg.sha256_bytes(embargo_path.read_bytes()) == recorded_sha


def supervisor_commit_embargo_result(
    *,
    reservation_path: Path,
    reservation_lock_path: Path,
    embargo_path: Path,
    payload: dict[str, Any],
    owner_token: str,
    eval_key_sha256: str,
    t_observer_start_mono: float,
    t_observer_mono_deadline: float,
    mono_clock: Callable[[], float] | None = None,
    lock_timeout_sec: float = 2.0,
    post_link_hook: Callable[[Path, Path], None] | None = None,
) -> CommitResult:
    """Execute the V7 §4 Locked Supervisor Publication Truth Table.

    Terminal states (`COMMITTED_IN_BUDGET`, `EXPIRED_LATE_PUBLISH`,
    `AMBIGUOUS_SEND_CRASHED`, `REVOKED_BEFORE_SEND`) are strictly immutable and
    NEVER overwritten.
    """
    mclock = mono_clock or time.monotonic
    with _bounded_file_lock(reservation_lock_path, timeout_sec=lock_timeout_sec, mono_clock=mclock):
        if not reservation_path.is_file():
            return CommitResult("AMBIGUOUS_SEND_CRASHED", False, False, "AMBIGUOUS_SEND_CRASHED")
        res = json.loads(reservation_path.read_text(encoding="utf-8"))
        state = str(res.get("state", ""))

        # Row 1: Already COMMITTED_IN_BUDGET -> strictly preserved, duplicate exits as replay
        if state == "COMMITTED_IN_BUDGET":
            matched = _matches_existing_committed_bytes(
                embargo_path=embargo_path,
                reservation=res,
                expected_eval_key_sha256=eval_key_sha256,
            )
            return CommitResult(
                "COMMITTED_IN_BUDGET",
                matched,
                True,
                "LIVE_EVALUATED" if matched else "AMBIGUOUS_SEND_CRASHED",
                res.get("embargo_artifact_sha256") if matched else None,
            )

        # Row 2: Already other terminal state -> strictly preserved, never overwritten
        if state in TERMINAL_RESERVATION_STATES:
            return CommitResult(state, False, False, state)

        # Row 3: IN_FLIGHT owned by different owner_token or eval_key_sha256
        if state == "IN_FLIGHT" and (
            res.get("owner_token") != owner_token
            or res.get("eval_key_sha256") != eval_key_sha256
        ):
            return CommitResult("IN_FLIGHT", False, False, "SKIPPED_IN_FLIGHT_ACTIVE")

        if state != "IN_FLIGHT":
            return CommitResult("AMBIGUOUS_SEND_CRASHED", False, False, "AMBIGUOUS_SEND_CRASHED")

        # Row 4: Pre-link monotonic check exceeded -> do NOT call os.link
        if mclock() > t_observer_mono_deadline:
            updated = dict(res)
            updated["state"] = "EXPIRED_LATE_PUBLISH"
            updated["expired_elapsed_sec"] = round(mclock() - t_observer_start_mono, 6)
            _atomic_write_json(reservation_path, updated)
            return CommitResult("EXPIRED_LATE_PUBLISH", False, False, "EXPIRED_LATE_PUBLISH")

        # Rows 5-7: Call atomic_link_publish under reservation lock
        won, _tmp = sg.atomic_link_publish(embargo_path, payload, post_commit_hook=post_link_hook)
        commit_done_mono = mclock()

        if won:
            actual_bytes_sha = sg.sha256_bytes(embargo_path.read_bytes())
            # Row 5: won is True AND commit_done_mono <= t_observer_mono_deadline
            if commit_done_mono <= t_observer_mono_deadline:
                updated = dict(res)
                updated["state"] = "COMMITTED_IN_BUDGET"
                updated["embargo_artifact_sha256"] = actual_bytes_sha
                updated["committed_elapsed_sec"] = round(
                    commit_done_mono - t_observer_start_mono, 6
                )
                _atomic_write_json(reservation_path, updated)
                return CommitResult(
                    "COMMITTED_IN_BUDGET",
                    True,
                    False,
                    "LIVE_EVALUATED",
                    actual_bytes_sha,
                )
            # Row 6: won is True AND commit_done_mono > t_observer_mono_deadline
            updated = dict(res)
            updated["state"] = "EXPIRED_LATE_PUBLISH"
            updated["embargo_artifact_sha256"] = actual_bytes_sha
            updated["expired_elapsed_sec"] = round(commit_done_mono - t_observer_start_mono, 6)
            _atomic_write_json(reservation_path, updated)
            return CommitResult("EXPIRED_LATE_PUBLISH", False, False, "EXPIRED_LATE_PUBLISH")

        # Row 7: won is False (FileExistsError, lost link) -> NEVER award new COMMITTED_IN_BUDGET
        updated = dict(res)
        updated["state"] = "AMBIGUOUS_SEND_CRASHED"
        _atomic_write_json(reservation_path, updated)
        return CommitResult("AMBIGUOUS_SEND_CRASHED", False, False, "AMBIGUOUS_SEND_CRASHED")


def reconcile_reservation(
    *,
    reservation_path: Path,
    reservation_lock_path: Path,
    embargo_path: Path,
    expected_eval_key_sha256: str,
    mono_clock: Callable[[], float] | None = None,
    utc_clock: Callable[[], float] | None = None,
    lock_timeout_sec: float = 2.0,
) -> CommitResult:
    """Reconcile reservation state (Row 8: crash between os.link and marker stays AMBIGUOUS_SEND_CRASHED)."""
    mclock = mono_clock or time.monotonic
    uclock = utc_clock or time.time
    with _bounded_file_lock(reservation_lock_path, timeout_sec=lock_timeout_sec, mono_clock=mclock):
        if not reservation_path.is_file():
            return CommitResult("NONE", False, False, "NONE")
        res = json.loads(reservation_path.read_text(encoding="utf-8"))
        state = str(res.get("state", ""))
        if state == "COMMITTED_IN_BUDGET":
            matched = _matches_existing_committed_bytes(
                embargo_path=embargo_path,
                reservation=res,
                expected_eval_key_sha256=expected_eval_key_sha256,
            )
            return CommitResult(
                "COMMITTED_IN_BUDGET",
                matched,
                True,
                "LIVE_EVALUATED" if matched else "AMBIGUOUS_SEND_CRASHED",
                res.get("embargo_artifact_sha256") if matched else None,
            )
        if state in TERMINAL_RESERVATION_STATES:
            return CommitResult(state, False, False, state)
        if state == "IN_FLIGHT":
            lease_mono = res.get("lease_expires_at_mono")
            lease_ts = res.get("lease_expires_at_ts")
            if sg._is_finite_number(lease_mono):
                now_m = mclock()
                # Detect pre-reboot monotonic timestamp (impossible > 300s future delta on same boot)
                if (float(lease_mono) - now_m) > 300.0:
                    expired = True
                else:
                    # Same boot: monotonic clock is sole authority (immune to forward UTC jumps)
                    expired = now_m >= float(lease_mono)
            elif sg._is_finite_number(lease_ts):
                expired = uclock() >= float(lease_ts)
            else:
                expired = True
            if not expired:
                return CommitResult("IN_FLIGHT", False, False, "SKIPPED_IN_FLIGHT_ACTIVE")
            # Row 8: Expired IN_FLIGHT (even if embargo file exists on disk) -> AMBIGUOUS_SEND_CRASHED
            updated = dict(res)
            updated["state"] = "AMBIGUOUS_SEND_CRASHED"
            _atomic_write_json(reservation_path, updated)
            return CommitResult("AMBIGUOUS_SEND_CRASHED", False, False, "AMBIGUOUS_SEND_CRASHED")
        return CommitResult("AMBIGUOUS_SEND_CRASHED", False, False, "AMBIGUOUS_SEND_CRASHED")


def mark_reservation_terminal(
    *,
    reservation_path: Path,
    reservation_lock_path: Path,
    terminal_state: str,
    owner_token: str,
    mono_clock: Callable[[], float] | None = None,
    lock_timeout_sec: float = 2.0,
) -> str:
    """Transition IN_FLIGHT reservation to a terminal state without ever overwriting an existing terminal state."""
    if terminal_state not in TERMINAL_RESERVATION_STATES:
        raise ValueError(f"Invalid terminal_state: {terminal_state!r}")
    mclock = mono_clock or time.monotonic
    with _bounded_file_lock(reservation_lock_path, timeout_sec=lock_timeout_sec, mono_clock=mclock):
        if not reservation_path.is_file():
            return terminal_state
        res = json.loads(reservation_path.read_text(encoding="utf-8"))
        cur = str(res.get("state", ""))
        if cur in TERMINAL_RESERVATION_STATES:
            return cur
        if cur == "IN_FLIGHT" and res.get("owner_token") == owner_token:
            updated = dict(res)
            updated["state"] = terminal_state
            _atomic_write_json(reservation_path, updated)
            return terminal_state
        return cur


# ---------------------------------------------------------------------------
# Single Absolute Monotonic Cutoff Supervisor & Child Worker (V7 §5, DR-005)
# ---------------------------------------------------------------------------


def compute_call_cutoff_mono(
    *,
    now_mono: float,
    t_observer_mono_deadline: float,
    policy: G4Policy,
) -> float | None:
    """Compute one absolute system-wide monotonic cutoff shared across parent and child.

    On Windows (`QueryPerformanceCounter`/`QueryPerformanceFrequency`) and POSIX
    (`CLOCK_MONOTONIC`), `time.monotonic()` shares one OS-wide monotonic epoch across
    parent and child processes. Returns None if remaining budget < min_provider_call_sec.
    """
    t_call_cutoff_mono = min(
        now_mono + policy.provider_wall_deadline_sec,
        t_observer_mono_deadline - policy.teardown_margin_sec - policy.publish_reserve_sec,
    )
    if (t_call_cutoff_mono - now_mono) < policy.min_provider_call_sec:
        return None
    return t_call_cutoff_mono


def _run_g4_subprocess_worker(
    *,
    policy: G4Policy,
    policy_path: Path,
    rubric_path: Path,
    repo_root: Path,
    state_dir: Path,
    permit_path: Path,
    reservation_path: Path,
    expected_policy_sha256: str,
    expected_payload_sha256: str,
    t_call_cutoff_mono: float,
    t_observer_mono_deadline: float,
    synthetic_case_id: str | None = None,
    payload_file: Path | None = None,
    decision_path: Path | None = None,
    canonical_attempt_key: str | None = None,
    review_sha256: str | None = None,
    readiness_sha256: str | None = None,
    packet_sha256: str | None = None,
    packet_epoch: str | None = None,
    finding_id: str | None = None,
    mono_clock: Callable[[], float] | None = None,
    popen_factory: Callable[..., Any] | None = None,
    env: dict[str, str] | None = None,
) -> sg.ProviderCallOutcome:
    """Spawn `--_internal-g4-worker` with one absolute `--call-cutoff-mono` and bounded teardown."""
    mclock = mono_clock or time.monotonic
    popen = popen_factory or subprocess.Popen
    stage_dir: Path | None = None
    try:
        stage_dir = Path(tempfile.mkdtemp(prefix="sg-g4-"))
        stage_out = stage_dir / "worker_out.json"
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--_internal-g4-worker",
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(rubric_path),
            "--repo-root",
            str(repo_root),
            "--state-dir",
            str(state_dir),
            "--permit-json",
            str(permit_path),
            "--reservation-json",
            str(reservation_path),
            "--expected-policy-sha256",
            expected_policy_sha256,
            "--expected-payload-sha256",
            expected_payload_sha256,
            "--call-cutoff-mono",
            f"{t_call_cutoff_mono:.6f}",
            "--worker-stage-out",
            str(stage_out),
        ]
        if synthetic_case_id is not None:
            cmd.extend(["--synthetic-case-id", synthetic_case_id])
        if payload_file is not None:
            cmd.extend(["--payload-file", str(payload_file)])
        if decision_path is not None:
            cmd.extend(["--decision-json", str(decision_path)])
        if canonical_attempt_key is not None:
            cmd.extend(["--canonical-attempt-key", canonical_attempt_key])
        if review_sha256 is not None:
            cmd.extend(["--review-sha256", review_sha256])
        if readiness_sha256 is not None:
            cmd.extend(["--readiness-sha256", readiness_sha256])
        if packet_sha256 is not None:
            cmd.extend(["--packet-sha256", packet_sha256])
        if packet_epoch is not None:
            cmd.extend(["--packet-epoch", packet_epoch])
        if finding_id is not None:
            cmd.extend(["--finding-id", finding_id])

        proc = popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        # V7 §5: Recompute wait_budget strictly AFTER Popen() returns (zero launch-gap extension)
        wait_budget = t_call_cutoff_mono - mclock()
        try:
            if wait_budget <= 0.0:
                raise subprocess.TimeoutExpired(cmd, 0.0)
            rc = proc.wait(timeout=wait_budget)
        except subprocess.TimeoutExpired:
            now_after_to = mclock()
            teardown_cap = min(
                t_observer_mono_deadline - policy.publish_reserve_sec,
                now_after_to + policy.teardown_margin_sec,
            )
            term_budget = max(0.05, (teardown_cap - now_after_to) * 0.7)
            proc.terminate()
            try:
                proc.wait(timeout=term_budget)
            except subprocess.TimeoutExpired:
                proc.kill()
                kill_rem = max(0.05, teardown_cap - mclock())
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=kill_rem)
            return sg.ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="timeout_or_network",
            )

        if not stage_out.is_file():
            return sg.ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="worker_crash_no_output",
            )
        staged = json.loads(stage_out.read_text(encoding="utf-8"))
        if not isinstance(staged, dict):
            return sg.ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="worker_corrupt_output",
            )
        if rc != 0 and staged.get("status") not in {
            "DEGRADED_FALLBACK",
            "INVALID_PROVIDER_RESPONSE",
            "SKIPPED_DISABLED",
            "SKIPPED_EGRESS_POLICY",
            "SKIPPED_POLICY_DRIFT",
            "SKIPPED_INVALID_PERMIT",
            "SKIPPED_PERMIT_ALREADY_CONSUMED",
            "SKIPPED_OBSERVER_BUDGET",
            "SKIPPED_NO_COMMITTED_DECISION",
            "SKIPPED_LATE_OR_STALE_DECISION",
        }:
            return sg.ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason=str(staged.get("fallback_reason") or "worker_nonzero_exit"),
                http_status=staged.get("http_status"),
                cooldown_sec=float(staged.get("cooldown_sec", 0.0) or 0.0),
                error_detail=staged.get("error_detail"),
            )
        return sg.ProviderCallOutcome(
            status=str(staged.get("status", "DEGRADED_FALLBACK")),
            raw_text=staged.get("raw_text"),
            fallback_reason=staged.get("fallback_reason"),
            http_status=staged.get("http_status"),
            cooldown_sec=float(staged.get("cooldown_sec", 0.0) or 0.0),
            error_detail=staged.get("error_detail"),
        )
    except (OSError, json.JSONDecodeError, ValueError, TypeError):
        return sg.ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="timeout_or_network",
        )
    finally:
        if stage_dir is not None:
            for item in stage_dir.glob("*"):
                with contextlib.suppress(OSError):
                    item.unlink()
            with contextlib.suppress(OSError):
                stage_dir.rmdir()


def execute_g4_worker(
    *,
    policy_path: Path,
    rubric_path: Path,
    repo_root: Path,
    state_dir: Path,
    permit_path: Path,
    reservation_path: Path,
    expected_policy_sha256: str,
    expected_payload_sha256: str,
    t_call_cutoff_mono: float,
    worker_stage_out: Path,
    synthetic_case_id: str | None = None,
    payload_file: Path | None = None,
    decision_path: Path | None = None,
    canonical_attempt_key: str | None = None,
    review_sha256: str | None = None,
    readiness_sha256: str | None = None,
    packet_sha256: str | None = None,
    packet_epoch: str | None = None,
    finding_id: str | None = None,
    mono_clock: Callable[[], float] | None = None,
    env: dict[str, str] | None = None,
    provider_call_fn: Callable[..., sg.ProviderCallOutcome] | None = None,
) -> sg.ProviderCallOutcome:
    """In-process implementation of `--_internal-g4-worker` (never calls os.link on embargo)."""
    mclock = mono_clock or time.monotonic
    env_map = env if env is not None else os.environ
    api_key = env_map.get("GEMINI_API_KEY", "").strip()

    try:
        policy, _policy_sha = load_g4_policy(policy_path)
        questions, _rubric_sha = load_g4_rubric(rubric_path)
    except G4PolicyError as exc:
        outcome = sg.ProviderCallOutcome(status="SKIPPED_POLICY_DRIFT", fallback_reason=str(exc))
        _atomic_write_json(worker_stage_out, outcome.__dict__)
        return outcome

    manifest_sha: str | None = None
    if synthetic_case_id is not None:
        try:
            payload_text, manifest_sha, _p_sha = load_verified_g4_synthetic_case(
                repo_root, policy, synthetic_case_id
            )
        except sg.SyntheticManifestError as exc:
            outcome = sg.ProviderCallOutcome(status="SKIPPED_EGRESS_POLICY", fallback_reason=str(exc))
            _atomic_write_json(worker_stage_out, outcome.__dict__)
            return outcome
    else:
        if payload_file is None or not payload_file.is_file():
            outcome = sg.ProviderCallOutcome(status="SKIPPED_EGRESS_POLICY", fallback_reason="payload_file_missing")
            _atomic_write_json(worker_stage_out, outcome.__dict__)
            return outcome
        payload_text = payload_file.read_text(encoding="utf-8")

    admission = authorize_and_consume_send_permit(
        state_dir=state_dir,
        policy_path=policy_path,
        rubric_path=rubric_path,
        expected_policy_sha256=expected_policy_sha256,
        expected_payload_sha256=expected_payload_sha256,
        payload_text=payload_text,
        permit_path=permit_path,
        reservation_path=reservation_path,
        api_key=api_key,
        t_call_cutoff_mono=t_call_cutoff_mono,
        synthetic_case_id=synthetic_case_id,
        manifest_sha256=manifest_sha,
        decision_path=decision_path,
        expected_canonical_attempt_key=canonical_attempt_key,
        expected_review_sha256=review_sha256,
        expected_readiness_sha256=readiness_sha256,
        expected_packet_sha256=packet_sha256,
        expected_packet_epoch=packet_epoch,
        finding_id=finding_id,
        mono_clock=mclock,
        env=env_map,
    )
    if not admission.allowed or admission.verified_policy is None or admission.verified_rubric is None:
        outcome = sg.ProviderCallOutcome(
            status=admission.status_code,
            fallback_reason=admission.reason,
        )
        _atomic_write_json(worker_stage_out, outcome.__dict__)
        return outcome

    verified_policy = admission.verified_policy
    verified_rubric = admission.verified_rubric

    # Final monotonic guard right before transport
    if (t_call_cutoff_mono - mclock()) < verified_policy.min_provider_call_sec:
        outcome = sg.ProviderCallOutcome(
            status="SKIPPED_OBSERVER_BUDGET",
            fallback_reason="budget_exhausted_before_transport",
        )
        _atomic_write_json(worker_stage_out, outcome.__dict__)
        return outcome

    caller = provider_call_fn or sg.call_gemini_decision_provider
    outcome = caller(
        api_key=api_key,
        policy=verified_policy,
        questions=verified_rubric,
        payload=payload_text,
        t_deadline=t_call_cutoff_mono,
        mono_clock=mclock,
    )
    _atomic_write_json(worker_stage_out, outcome.__dict__)
    return outcome


# ---------------------------------------------------------------------------
# Detached Supervisor Observer (Synthetic & Real Shadow, Phase 1 visibility_unverified)
# ---------------------------------------------------------------------------


def _write_non_advisory_observation(
    *,
    canonical_out_dir: Path,
    state_dir: Path,
    finding_id: str,
    canonical_attempt_key: str,
    decision_event_id: str | None,
    status: str,
    replayed: bool,
    embargo_artifact_sha256: str | None,
    provenance: str,
    policy_sha256: str,
    g4_criteria_sha256: str,
    eval_key_sha256: str | None,
    projection_version: str = PROJECTION_VERSION,
    root_task_id: str | None = None,
    utc_clock: Callable[[], float] | None = None,
) -> Path | None:
    """Write non-advisory repo observation; record isolated telemetry-loss-g4.jsonl on OSError."""
    safe_fid = re.sub(r"[^A-Za-z0-9._-]", "_", finding_id)[:48]
    obs_suffix = sg.sha256_bytes(
        f"{finding_id}|{policy_sha256}|{eval_key_sha256 or ''}".encode()
    )[:12]
    obs_path = canonical_out_dir / "observations" / f"semantic_gate_g4_obs.{safe_fid}.{obs_suffix}.json"
    obs_record: dict[str, Any] = {
        "schema_version": OBSERVATION_SCHEMA_VERSION,
        "observed_at_utc": sg.utc_now_iso((utc_clock or time.time)()),
        "canonical_attempt_key": canonical_attempt_key,
        "root_task_id": root_task_id,
        "finding_id": finding_id,
        "decision_event_id": decision_event_id,
        "status": status,
        "replayed": bool(replayed),
        "embargo_artifact_sha256": embargo_artifact_sha256,
        "exposure_cohort": "visibility_unverified",
        "provenance": provenance,
        "policy_sha256": policy_sha256,
        "g4_criteria_sha256": g4_criteria_sha256,
        "projection_version": projection_version,
        "eval_key_sha256": eval_key_sha256,
        "advice_sealed": True,
    }
    obs_lock = obs_path.with_suffix(".lock")
    try:
        with _bounded_file_lock(obs_lock, timeout_sec=2.0):
            won, _tmp = sg.atomic_link_publish(obs_path, obs_record)
            if not won and status != "SKIPPED_OBSERVER_BUDGET" and obs_path.is_file():
                # Upgrade transient pre-admission SKIPPED_OBSERVER_BUDGET observation to terminal/LIVE result
                # under obs_lock without ever overwriting an existing LIVE_EVALUATED or terminal observation.
                try:
                    existing_obs = json.loads(obs_path.read_text(encoding="utf-8"))
                except Exception:
                    existing_obs = None
                if (
                    isinstance(existing_obs, dict)
                    and existing_obs.get("status") == "SKIPPED_OBSERVER_BUDGET"
                ):
                    _atomic_write_json(obs_path, obs_record)
        return obs_path
    except (OSError, G4LockTimeoutError):
        append_g4_telemetry_loss(
            state_dir=state_dir,
            canonical_attempt_key=canonical_attempt_key,
            finding_id=finding_id,
            eval_key_sha256=eval_key_sha256,
            policy_sha256=policy_sha256,
            loss_reason="observation_write_failed",
            clock=utc_clock,
        )
        return None


def run_g4_observer(
    *,
    repo_root: Path,
    policy_path: Path,
    rubric_path: Path,
    state_dir: Path | None = None,
    synthetic_case_id: str | None = None,
    synthetic_out_dir: Path | None = None,
    review_path: Path | None = None,
    ledger_path: Path | None = None,
    tracker_path: Path | None = None,
    readiness_path: Path | None = None,
    mono_clock: Callable[[], float] | None = None,
    utc_clock: Callable[[], float] | None = None,
    env: dict[str, str] | None = None,
    worker_runner: Callable[..., sg.ProviderCallOutcome] | None = None,
) -> dict[str, Any]:
    """Run detached Phase 1 G4.5 observer (returns non-advisory status summary only)."""
    mclock = mono_clock or time.monotonic
    uclock = utc_clock or time.time
    env_map = env if env is not None else os.environ
    resolved_state_dir = sg.resolve_state_dir(state_dir)

    t_observer_start_mono = mclock()
    observer_started_ts = uclock()
    observer_started_iso = sg.utc_now_iso(observer_started_ts)

    # Causal decision barrier: snapshot g4_triage_decision.json at observer entry BEFORE provenance work
    entry_decision_bytes: bytes | None = None
    if synthetic_case_id is None and review_path is not None:
        entry_dec_path = review_path.parent.resolve() / "g4_triage_decision.json"
        if entry_dec_path.is_file():
            with contextlib.suppress(OSError):
                entry_decision_bytes = entry_dec_path.read_bytes()

    policy, policy_sha256 = load_g4_policy(policy_path)
    _rubric, rubric_sha256 = load_g4_rubric(rubric_path)
    t_observer_mono_deadline = t_observer_start_mono + policy.observer_total_wall_deadline_sec

    status_counts: dict[str, int] = {}

    def _bump(st: str) -> None:
        status_counts[st] = status_counts.get(st, 0) + 1

    # Emergency kill switch or disabled policy -> 0 calls
    if env_map.get(sg.DISABLE_ENV_VAR, "").strip() == "1" or policy.mode != "advisory_with_fallback":
        _bump("SKIPPED_DISABLED")
        return {"canonical_attempt_key": None, "status_counts": status_counts}

    api_key = env_map.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        _bump("SKIPPED_EGRESS_POLICY")
        return {"canonical_attempt_key": None, "status_counts": status_counts}

    is_synthetic = synthetic_case_id is not None
    if is_synthetic:
        if policy.outbound_data_policy != "synthetic_only":
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}
        try:
            payload_text, manifest_sha256, payload_sha256 = load_verified_g4_synthetic_case(
                repo_root, policy, synthetic_case_id
            )
        except sg.SyntheticManifestError:
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}

        binding_path = resolved_state_dir / BINDING_FILENAME
        if not binding_path.is_file():
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}
        try:
            binding_snap = json.loads(binding_path.read_text(encoding="utf-8"))
        except Exception:
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}
        ok_grant, _reason = verify_g4_synthetic_grant(
            binding_snap,
            api_key=api_key,
            policy=policy,
            policy_sha256=policy_sha256,
            manifest_sha256=manifest_sha256,
        )
        if not ok_grant:
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}

        billing_scope = compute_billing_account_scope(
            str(binding_snap["gcp_project_number"]),
            str(binding_snap["binding_id"]),
        )
        out_dir = (synthetic_out_dir or (repo_root / "harness" / "runs" / "_g4_synthetic")).resolve()
        out_dir.mkdir(parents=True, exist_ok=True)
        attempt_key = sg.sha256_bytes(
            sg.canonical_json_bytes({"synthetic_case_id": synthetic_case_id, "manifest_sha256": manifest_sha256})
        )
        finding_key = json.dumps([synthetic_case_id], separators=(",", ":"))
        eval_key = compute_eval_key_sha256(
            canonical_attempt_key=attempt_key,
            canonical_finding_key=finding_key,
            outbound_payload_sha256=payload_sha256,
            policy_sha256=policy_sha256,
            g4_criteria_sha256=rubric_sha256,
            projection_version=policy.projection_version,
            provider=PROVIDER_NAME,
            model=policy.model,
        )
        work_items: list[dict[str, Any]] = [
            {
                "finding_id": synthetic_case_id,
                "canonical_finding_key": finding_key,
                "payload_text": payload_text,
                "payload_sha256": payload_sha256,
                "eval_key_sha256": eval_key,
                "g4_rounds_in_packet": 1,
                "root_key": manifest_sha256,
                "attempt_key": attempt_key,
                "provenance": "synthetic_smoke",
                "decision_event_id": None,
                "decision_path": None,
                "ctx": None,
            }
        ]
        canonical_attempt_key = attempt_key
    else:
        if policy.outbound_data_policy != "redacted_g4_allowed":
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": None, "status_counts": status_counts}
        if not (review_path and ledger_path and tracker_path and readiness_path):
            _bump("SKIPPED_UNPROVEN_PROVENANCE")
            return {"canonical_attempt_key": None, "status_counts": status_counts}
        try:
            ctx = validate_real_attempt_provenance(
                review_path=review_path,
                ledger_path=ledger_path,
                tracker_path=tracker_path,
                readiness_path=readiness_path,
            )
        except G4ProvenanceError as exc:
            _bump(exc.code)
            return {"canonical_attempt_key": None, "status_counts": status_counts}

        canonical_attempt_key = ctx.canonical_attempt_key
        out_dir = ctx.canonical_out_dir
        decision_path = out_dir / "g4_triage_decision.json"
        if entry_decision_bytes is None or not decision_path.is_file():
            _bump("SKIPPED_NO_COMMITTED_DECISION")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}
        try:
            decision_data = json.loads(entry_decision_bytes.decode("utf-8"))
        except Exception:
            _bump("SKIPPED_NO_COMMITTED_DECISION")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}
        if not isinstance(decision_data, dict):
            _bump("SKIPPED_LATE_OR_STALE_DECISION")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}
        coord_decisions = decision_data.get("coordinator_decisions")
        committed_iso = decision_data.get("committed_at_utc")
        if (
            not isinstance(committed_iso, str)
            or not committed_iso.strip()
            or committed_iso > observer_started_iso
            or decision_data.get("canonical_attempt_key") != canonical_attempt_key
            or decision_data.get("consolidated_review_sha256") != ctx.consolidated_review_sha256
            or decision_data.get("readiness_sha256") != ctx.readiness_sha256
            or decision_data.get("actual_packet_sha256") != ctx.actual_packet_sha256
            or decision_data.get("exact_packet_epoch") != ctx.exact_packet_epoch
            or not isinstance(coord_decisions, dict)
            or any(
                not _is_valid_coordinator_decision_value(coord_decisions.get(item["finding_id"]))
                for item in ctx.eligible_finding_roster
            )
        ):
            _bump("SKIPPED_LATE_OR_STALE_DECISION")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}

        binding_path = resolved_state_dir / BINDING_FILENAME
        if not binding_path.is_file():
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}
        try:
            binding_snap = json.loads(binding_path.read_text(encoding="utf-8"))
        except Exception:
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}
        ok_grant, _reason = verify_g4_triage_grant(
            binding_snap,
            api_key=api_key,
            policy=policy,
            policy_sha256=policy_sha256,
        )
        if not ok_grant:
            _bump("SKIPPED_EGRESS_POLICY")
            return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}

        billing_scope = compute_billing_account_scope(
            str(binding_snap["gcp_project_number"]),
            str(binding_snap["binding_id"]),
        )
        work_items = []
        for idx, finding in enumerate(ctx.eligible_findings):
            fid = str(finding["id"]).strip()
            if idx >= policy.max_findings_per_run:
                _bump("SKIPPED_BUDGET_CAP")
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=str(decision_data.get("decision_event_id")),
                    status="SKIPPED_BUDGET_CAP",
                    replayed=False,
                    embargo_artifact_sha256=None,
                    provenance="real_g4_structured_only",
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=ctx.root_task_id,
                    eval_key_sha256=None,
                    utc_clock=uclock,
                )
                continue
            try:
                proj_text, proj_sha, _struct = project_g4_finding(
                    finding=finding,
                    readiness_data=ctx.readiness_data,
                    ledger_counters=ctx.ledger_counters_snapshot,
                    review_scope_freeze_applied=bool(ctx.review_data.get("scope_freeze_applied", False)),
                )
            except G4ScopeError:
                _bump("SKIPPED_INCOMPLETE_SCOPE")
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=str(decision_data.get("decision_event_id")),
                    status="SKIPPED_INCOMPLETE_SCOPE",
                    replayed=False,
                    embargo_artifact_sha256=None,
                    provenance="real_g4_structured_only",
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=ctx.root_task_id,
                    eval_key_sha256=None,
                    utc_clock=uclock,
                )
                continue

            fkey = compute_canonical_finding_key(finding)
            eval_key = compute_eval_key_sha256(
                canonical_attempt_key=canonical_attempt_key,
                canonical_finding_key=fkey,
                outbound_payload_sha256=proj_sha,
                policy_sha256=policy_sha256,
                g4_criteria_sha256=rubric_sha256,
                projection_version=policy.projection_version,
                provider=PROVIDER_NAME,
                model=policy.model,
            )
            work_items.append(
                {
                    "finding_id": fid,
                    "canonical_finding_key": fkey,
                    "payload_text": proj_text,
                    "payload_sha256": proj_sha,
                    "eval_key_sha256": eval_key,
                    "g4_rounds_in_packet": int(ctx.ledger_counters_snapshot["g4_rounds_in_packet"]),
                    "root_key": ctx.root_task_id,
                    "attempt_key": canonical_attempt_key,
                    "provenance": "real_g4_structured_only",
                    "decision_event_id": str(decision_data.get("decision_event_id")),
                    "decision_path": decision_path,
                    "ctx": ctx,
                }
            )

    budget = G4BudgetLedger(
        state_dir=resolved_state_dir,
        billing_account_scope=billing_scope,
        utc_clock=uclock,
        mono_clock=mclock,
    )
    cooldown = G4CooldownManager(
        state_dir=resolved_state_dir,
        billing_account_scope=billing_scope,
        repo_root=repo_root,
        provider=PROVIDER_NAME,
        model=policy.model,
        key_fingerprint=sg.salted_key_fingerprint(api_key),
        utc_clock=uclock,
        mono_clock=mclock,
    )

    for item in work_items:
        fid = item["finding_id"]
        eval_key = item["eval_key_sha256"]
        payload_text = item["payload_text"]
        payload_sha = item["payload_sha256"]
        res_path, res_lock, permit_path = _reservation_paths(out_dir, eval_key)
        embargo_path = _embargo_artifact_path(
            state_dir=resolved_state_dir,
            canonical_attempt_key=canonical_attempt_key,
            finding_id=fid,
            payload_sha256=payload_sha,
            policy_sha256=policy_sha256,
            g4_criteria_sha256=rubric_sha256,
        )

        # Reconcile existing reservation / replay
        lock_to = min(2.0, max(0.0, (t_observer_mono_deadline - mclock()) - 5.0))
        try:
            existing = reconcile_reservation(
                reservation_path=res_path,
                reservation_lock_path=res_lock,
                embargo_path=embargo_path,
                expected_eval_key_sha256=eval_key,
                mono_clock=mclock,
                utc_clock=uclock,
                lock_timeout_sec=lock_to,
            )
        except G4LockTimeoutError:
            _bump("SKIPPED_OBSERVER_BUDGET")
            continue
        if existing.reservation_state != "NONE":
            _bump(existing.status_code)
            # Active sibling owner is still running: never write a duplicate observation
            # that could shadow the owner's eventual LIVE_EVALUATED write-once observation.
            if existing.status_code != "SKIPPED_IN_FLIGHT_ACTIVE":
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=item["decision_event_id"],
                    status=existing.status_code,
                    replayed=existing.replayed,
                    embargo_artifact_sha256=existing.embargo_artifact_sha256,
                    provenance=item["provenance"],
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=item["root_key"],
                    eval_key_sha256=eval_key,
                    utc_clock=uclock,
                )
            continue

        # Check monotonic observer budget before admission
        t_call_cutoff_mono = compute_call_cutoff_mono(
            now_mono=mclock(),
            t_observer_mono_deadline=t_observer_mono_deadline,
            policy=policy,
        )
        if t_call_cutoff_mono is None:
            _bump("SKIPPED_OBSERVER_BUDGET")
            _write_non_advisory_observation(
                canonical_out_dir=out_dir,
                state_dir=resolved_state_dir,
                finding_id=fid,
                canonical_attempt_key=canonical_attempt_key,
                decision_event_id=item["decision_event_id"],
                status="SKIPPED_OBSERVER_BUDGET",
                replayed=False,
                embargo_artifact_sha256=None,
                provenance=item["provenance"],
                policy_sha256=policy_sha256,
                g4_criteria_sha256=rubric_sha256,
                projection_version=policy.projection_version,
                root_task_id=item["root_key"],
                eval_key_sha256=eval_key,
                utc_clock=uclock,
            )
            continue

        # Step 1: Isolated G4 lease & read-only G0.5b cooldown check
        slot_ok, lease_token, _cd_reason = cooldown.try_acquire_call_slot(
            policy, lock_timeout_sec=lock_to
        )
        if not slot_ok or lease_token is None:
            _bump("DEGRADED_FALLBACK")
            continue

        owner_token = str(uuid.uuid4())
        release_cd_sec = 0.0
        release_cd_reason: str | None = None
        try:
            # Step 2: Create IN_FLIGHT reservation atomically
            res_record = {
                "schema_version": SCHEMA_VERSION,
                "state": "IN_FLIGHT",
                "owner_token": owner_token,
                "eval_key_sha256": eval_key,
                "canonical_attempt_key": canonical_attempt_key,
                "finding_id": fid,
                "lease_expires_at_mono": t_observer_mono_deadline,
                "lease_expires_at_ts": uclock() + policy.reservation_lease_sec,
                "budget_debited": False,
            }
            with _bounded_file_lock(res_lock, timeout_sec=lock_to, mono_clock=mclock):
                if res_path.is_file():
                    _bump("SKIPPED_IN_FLIGHT_ACTIVE")
                    continue
                _atomic_write_json(res_path, res_record)

            # Step 3: Atomic multi-limit pre-call budget debit
            debited, debit_rec, _cap_reason = budget.try_atomic_debit(
                policy=policy,
                attempt_key=item["attempt_key"],
                root_key=item["root_key"],
                eval_key_sha256=eval_key,
                outbound_payload_sha256=payload_sha,
                policy_sha256=policy_sha256,
                projected_bytes=len(payload_text.encode("utf-8")),
                lock_timeout_sec=lock_to,
            )
            if not debited or debit_rec is None:
                mark_reservation_terminal(
                    reservation_path=res_path,
                    reservation_lock_path=res_lock,
                    terminal_state="REVOKED_BEFORE_SEND",
                    owner_token=owner_token,
                    mono_clock=mclock,
                )
                _bump("SKIPPED_BUDGET_CAP")
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=item["decision_event_id"],
                    status="SKIPPED_BUDGET_CAP",
                    replayed=False,
                    embargo_artifact_sha256=None,
                    provenance=item["provenance"],
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=item["root_key"],
                    eval_key_sha256=eval_key,
                    utc_clock=uclock,
                )
                continue

            # Step 4: Write single-use worker permit (state = RESERVED)
            permit_record = {
                "schema_version": SCHEMA_VERSION,
                "state": "RESERVED",
                "owner_token": owner_token,
                "eval_key_sha256": eval_key,
                "debit_tx_id": debit_rec["debit_tx_id"],
                "charged_utc_day": debit_rec["charged_utc_day"],
                "charged_projected_bytes": debit_rec["charged_projected_bytes"],
                "charged_estimated_spend_usd": debit_rec["charged_estimated_spend_usd"],
                "outbound_payload_sha256": payload_sha,
                "policy_sha256": policy_sha256,
                "recipient": APPROVED_RECIPIENT,
                "t_call_cutoff_mono": t_call_cutoff_mono,
            }
            _atomic_write_json(permit_path, permit_record)

            # Stage payload file for real path
            payload_stage_dir: Path | None = None
            payload_file_path: Path | None = None
            try:
                if not is_synthetic:
                    payload_stage_dir = Path(tempfile.mkdtemp(prefix="sg-g4-payload-"))
                    payload_file_path = payload_stage_dir / "payload.txt"
                    payload_file_path.write_text(payload_text, encoding="utf-8")

                runner = worker_runner or _run_g4_subprocess_worker
                ctx_obj: CanonicalAttemptContext | None = item["ctx"]
                outcome = runner(
                    policy=policy,
                    policy_path=policy_path,
                    rubric_path=rubric_path,
                    repo_root=repo_root,
                    state_dir=resolved_state_dir,
                    permit_path=permit_path,
                    reservation_path=res_path,
                    expected_policy_sha256=policy_sha256,
                    expected_payload_sha256=payload_sha,
                    t_call_cutoff_mono=t_call_cutoff_mono,
                    t_observer_mono_deadline=t_observer_mono_deadline,
                    synthetic_case_id=synthetic_case_id,
                    payload_file=payload_file_path,
                    decision_path=item["decision_path"],
                    canonical_attempt_key=canonical_attempt_key,
                    review_sha256=ctx_obj.consolidated_review_sha256 if ctx_obj else None,
                    readiness_sha256=ctx_obj.readiness_sha256 if ctx_obj else None,
                    packet_sha256=ctx_obj.actual_packet_sha256 if ctx_obj else None,
                    packet_epoch=ctx_obj.exact_packet_epoch if ctx_obj else None,
                    finding_id=fid,
                    mono_clock=mclock,
                    env=env_map,
                )
            finally:
                if payload_stage_dir is not None:
                    for fp in payload_stage_dir.glob("*"):
                        with contextlib.suppress(OSError):
                            fp.unlink()
                    with contextlib.suppress(OSError):
                        payload_stage_dir.rmdir()

            # Reconcile worker outcome
            if outcome.status == "HTTP_200" and isinstance(outcome.raw_text, str):
                try:
                    decisions = parse_and_validate_g4_provider_response(outcome.raw_text)
                    rec_triage, matched_row = route_g4_decisions(
                        decisions,
                        item["g4_rounds_in_packet"],
                        policy.thresholds,
                    )
                    embargo_payload = {
                        "schema_version": SCHEMA_VERSION,
                        "status": "LIVE_EVALUATED",
                        "evaluated_at_utc": sg.utc_now_iso(uclock()),
                        "canonical_attempt_key": canonical_attempt_key,
                        "finding_id": fid,
                        "canonical_finding_key": item["canonical_finding_key"],
                        "eval_key_sha256": eval_key,
                        "policy_sha256": policy_sha256,
                        "g4_criteria_sha256": rubric_sha256,
                        "projection_version": policy.projection_version,
                        "provenance": item["provenance"],
                        "exposure_cohort": "visibility_unverified",
                        "model": policy.model,
                        "recommended_triage": rec_triage,
                        "matched_routing_row": matched_row,
                        "decisions": decisions.to_dict(),
                    }
                    commit_res = supervisor_commit_embargo_result(
                        reservation_path=res_path,
                        reservation_lock_path=res_lock,
                        embargo_path=embargo_path,
                        payload=embargo_payload,
                        owner_token=owner_token,
                        eval_key_sha256=eval_key,
                        t_observer_start_mono=t_observer_start_mono,
                        t_observer_mono_deadline=t_observer_mono_deadline,
                        mono_clock=mclock,
                    )
                    _bump(commit_res.status_code)
                    _write_non_advisory_observation(
                        canonical_out_dir=out_dir,
                        state_dir=resolved_state_dir,
                        finding_id=fid,
                        canonical_attempt_key=canonical_attempt_key,
                        decision_event_id=item["decision_event_id"],
                        status=commit_res.status_code,
                        replayed=commit_res.replayed,
                        embargo_artifact_sha256=commit_res.embargo_artifact_sha256,
                        provenance=item["provenance"],
                        policy_sha256=policy_sha256,
                        g4_criteria_sha256=rubric_sha256,
                        projection_version=policy.projection_version,
                        root_task_id=item["root_key"],
                        eval_key_sha256=eval_key,
                        utc_clock=uclock,
                    )
                except sg.ProviderResponseValidationError:
                    mark_reservation_terminal(
                        reservation_path=res_path,
                        reservation_lock_path=res_lock,
                        terminal_state="AMBIGUOUS_SEND_CRASHED",
                        owner_token=owner_token,
                        mono_clock=mclock,
                    )
                    _bump("INVALID_PROVIDER_RESPONSE")
                    _write_non_advisory_observation(
                        canonical_out_dir=out_dir,
                        state_dir=resolved_state_dir,
                        finding_id=fid,
                        canonical_attempt_key=canonical_attempt_key,
                        decision_event_id=item["decision_event_id"],
                        status="INVALID_PROVIDER_RESPONSE",
                        replayed=False,
                        embargo_artifact_sha256=None,
                        provenance=item["provenance"],
                        policy_sha256=policy_sha256,
                        g4_criteria_sha256=rubric_sha256,
                        projection_version=policy.projection_version,
                        root_task_id=item["root_key"],
                        eval_key_sha256=eval_key,
                        utc_clock=uclock,
                    )
            elif outcome.status in {
                "SKIPPED_DISABLED",
                "SKIPPED_EGRESS_POLICY",
                "SKIPPED_POLICY_DRIFT",
                "SKIPPED_INVALID_PERMIT",
                "SKIPPED_PERMIT_ALREADY_CONSUMED",
                "SKIPPED_OBSERVER_BUDGET",
                "SKIPPED_NO_COMMITTED_DECISION",
                "SKIPPED_LATE_OR_STALE_DECISION",
            }:
                mark_reservation_terminal(
                    reservation_path=res_path,
                    reservation_lock_path=res_lock,
                    terminal_state="REVOKED_BEFORE_SEND",
                    owner_token=owner_token,
                    mono_clock=mclock,
                )
                _bump(outcome.status)
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=item["decision_event_id"],
                    status=outcome.status,
                    replayed=False,
                    embargo_artifact_sha256=None,
                    provenance=item["provenance"],
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=item["root_key"],
                    eval_key_sha256=eval_key,
                    utc_clock=uclock,
                )
            else:
                mark_reservation_terminal(
                    reservation_path=res_path,
                    reservation_lock_path=res_lock,
                    terminal_state="AMBIGUOUS_SEND_CRASHED",
                    owner_token=owner_token,
                    mono_clock=mclock,
                )
                release_cd_sec = float(outcome.cooldown_sec or 0.0)
                release_cd_reason = outcome.fallback_reason
                _bump(outcome.status)
                _write_non_advisory_observation(
                    canonical_out_dir=out_dir,
                    state_dir=resolved_state_dir,
                    finding_id=fid,
                    canonical_attempt_key=canonical_attempt_key,
                    decision_event_id=item["decision_event_id"],
                    status=outcome.status,
                    replayed=False,
                    embargo_artifact_sha256=None,
                    provenance=item["provenance"],
                    policy_sha256=policy_sha256,
                    g4_criteria_sha256=rubric_sha256,
                    projection_version=policy.projection_version,
                    root_task_id=item["root_key"],
                    eval_key_sha256=eval_key,
                    utc_clock=uclock,
                )
        finally:
            cooldown.release_call_slot(
                lease_owner_token=lease_token,
                cooldown_sec=release_cd_sec,
                reason=release_cd_reason,
            )

    return {"canonical_attempt_key": canonical_attempt_key, "status_counts": status_counts}


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def _extract_record_decision_flags(cmd_line: str) -> dict[str, str] | None:
    """Extract CLI path flags from a shell command running `semantic_gate_g4.py record-decision`."""
    import shlex

    # Normalize PowerShell backtick line continuations
    normalized = re.sub(r"`\r?\n", " ", cmd_line)
    segments = [seg.strip() for seg in re.split(r"[;&\r\n]+", normalized) if seg.strip()]
    target_seg: str | None = None
    for seg in segments:
        if "semantic_gate_g4.py" in seg and "record-decision" in seg:
            target_seg = seg
            break
    if not target_seg:
        return None
    try:
        tokens = shlex.split(target_seg, posix=False)
    except ValueError:
        return None

    cleaned_tokens = [
        tok[1:-1] if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in {'"', "'"} else tok
        for tok in tokens
    ]
    wanted = {
        "--review-json",
        "--ledger-json",
        "--tracker-json",
        "--readiness-json",
        "--policy-path",
        "--rubric-path",
        "--state-dir",
    }
    found: dict[str, str] = {}
    i = 0
    while i < len(cleaned_tokens):
        tok = cleaned_tokens[i]
        if tok in wanted and i + 1 < len(cleaned_tokens):
            found[tok] = cleaned_tokens[i + 1]
            i += 2
            continue
        if "=" in tok:
            flag, val = tok.split("=", 1)
            if flag in wanted and val:
                found[flag] = val.strip("\"'")
        i += 1
    return found


def _resolve_g4_hook_file(raw: str, repo_root: Path, cwd: Path | None) -> Path | None:
    cleaned = raw.strip().strip("\"'")
    if not cleaned:
        return None
    p = Path(cleaned)
    candidates: list[Path] = []
    if p.is_absolute():
        candidates.append(p)
    else:
        if cwd is not None:
            candidates.append(cwd / p)
        candidates.append(repo_root / p)
        repo_prefix = f"{repo_root.name}/"
        norm = cleaned.replace("\\", "/")
        if norm.lower().startswith(repo_prefix.lower()):
            candidates.append(repo_root / norm[len(repo_prefix) :])
    for cand in candidates:
        try:
            resolved = cand.resolve(strict=True)
        except OSError:
            continue
        if resolved.is_file():
            return resolved
    return None


def handle_g4_post_tool_use_hook(
    payload: Any,
    *,
    repo_root: Path,
    spawn_fn: Callable[[list[str], Path], None] | None = None,
) -> list[str] | None:
    """Auto-spawn detached G4.5 `observe` after `record-decision` succeeds via run_command.

    Preserves the Causal Decision Barrier: only fires after `record-decision` completes without
    error AND `g4_triage_decision.json` exists alongside `consolidated-review.json`.
    Returns the spawned command argv when triggered, or None when skipped.
    """
    if os.environ.get(sg.DISABLE_ENV_VAR, "").strip().lower() in {"1", "true", "yes", "on"}:
        return None
    if not isinstance(payload, dict) or payload.get("error"):
        return None

    tool_call = payload.get("toolCall")
    if not isinstance(tool_call, dict):
        return None
    if str(tool_call.get("name", "")).strip().lower() != "run_command":
        return None

    args = tool_call.get("args")
    if not isinstance(args, dict):
        return None
    cmd_line = str(args.get("CommandLine") or args.get("command") or "")
    if "semantic_gate_g4.py" not in cmd_line or "record-decision" not in cmd_line:
        return None
    # Avoid double-launching if caller already chained `semantic_gate_g4.py observe`
    if re.search(r"semantic_gate_g4\.py[^\r\n;&]*\bobserve\b", cmd_line):
        return None

    flags = _extract_record_decision_flags(cmd_line)
    if not flags:
        return None

    raw_cwd = payload.get("cwd")
    cwd_path = Path(raw_cwd).resolve() if isinstance(raw_cwd, str) and raw_cwd.strip() else None
    resolved_root = repo_root.resolve()

    review_path = _resolve_g4_hook_file(flags.get("--review-json", ""), resolved_root, cwd_path)
    ledger_path = _resolve_g4_hook_file(flags.get("--ledger-json", ""), resolved_root, cwd_path)
    tracker_path = _resolve_g4_hook_file(flags.get("--tracker-json", ""), resolved_root, cwd_path)
    readiness_path = _resolve_g4_hook_file(
        flags.get("--readiness-json", ""), resolved_root, cwd_path
    )
    if not (review_path and ledger_path and tracker_path and readiness_path):
        return None

    # Enforce Causal Decision Barrier on disk: record-decision must have materialized its artifact
    decision_artifact = review_path.parent / "g4_triage_decision.json"
    if not decision_artifact.is_file():
        return None

    policy_arg = flags.get("--policy-path") or "harness/semantic-gate-g4-policy.json"
    pol_resolved = _resolve_g4_hook_file(policy_arg, resolved_root, cwd_path)
    policy_str = str(pol_resolved) if pol_resolved else str(resolved_root / policy_arg)

    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "observe",
        "--repo-root",
        str(resolved_root),
        "--policy-path",
        policy_str,
        "--review-json",
        str(review_path),
        "--ledger-json",
        str(ledger_path),
        "--tracker-json",
        str(tracker_path),
        "--readiness-json",
        str(readiness_path),
    ]
    if flags.get("--rubric-path"):
        rub_resolved = _resolve_g4_hook_file(flags["--rubric-path"], resolved_root, cwd_path)
        if rub_resolved:
            cmd.extend(["--rubric-path", str(rub_resolved)])
    if flags.get("--state-dir"):
        cmd.extend(["--state-dir", flags["--state-dir"]])

    launcher = spawn_fn or sg._spawn_detached_observer
    try:
        launcher(cmd, resolved_root)
    except OSError:
        return None
    return cmd


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="G4.5 Finding Triage & Disposition Advisor (Phase 1, Advisory-Only)."
    )
    parser.add_argument("--_internal-g4-worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--post-tool-use-hook",
        action="store_true",
        help=(
            "Antigravity PostToolUse hook adapter: when run_command completes "
            "`semantic_gate_g4.py record-decision`, auto-spawn detached `observe` "
            "and always output '{}' with exit code 0."
        ),
    )
    parser.add_argument("--policy-path", default="harness/semantic-gate-g4-policy.json")
    parser.add_argument("--rubric-path", default="harness/semantic_gate_g4_rubric_v1.json")
    parser.add_argument("--repo-root", default=".")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--permit-json", default=None)
    parser.add_argument("--reservation-json", default=None)
    parser.add_argument("--expected-policy-sha256", default=None)
    parser.add_argument("--expected-payload-sha256", default=None)
    parser.add_argument("--call-cutoff-mono", type=float, default=None)
    parser.add_argument("--worker-stage-out", default=None)
    parser.add_argument("--synthetic-case-id", default=None)
    parser.add_argument("--synthetic-out-dir", default=None)
    parser.add_argument("--payload-file", default=None)
    parser.add_argument("--decision-json", default=None)
    parser.add_argument("--canonical-attempt-key", default=None)
    parser.add_argument("--review-sha256", default=None)
    parser.add_argument("--readiness-sha256", default=None)
    parser.add_argument("--packet-sha256", default=None)
    parser.add_argument("--packet-epoch", default=None)
    parser.add_argument("--finding-id", default=None)

    sub = parser.add_subparsers(dest="command")

    p_rec = sub.add_parser("record-decision", help="Write-once commit g4_triage_decision.json.")
    p_rec.add_argument("--repo-root", dest="rec_repo_root", default=None)
    p_rec.add_argument("--review-json", required=True)
    p_rec.add_argument("--ledger-json", required=True)
    p_rec.add_argument("--tracker-json", required=True)
    p_rec.add_argument("--readiness-json", required=True)
    p_rec.add_argument("--decisions-json", required=True)
    p_rec.add_argument(
        "--no-auto-bootstrap-ledger",
        action="store_true",
        help="Disable automatic bootstrap of missing ledger.json on finalized CHANGES_REQUESTED attempts.",
    )

    p_obs = sub.add_parser("observe", help="Run detached Phase 1 G4.5 shadow observer.")
    p_obs.add_argument("--repo-root", default=".")
    p_obs.add_argument("--policy-path", default="harness/semantic-gate-g4-policy.json")
    p_obs.add_argument("--rubric-path", default="harness/semantic_gate_g4_rubric_v1.json")
    p_obs.add_argument("--state-dir", default=None)
    p_obs.add_argument("--synthetic-case-id", default=None)
    p_obs.add_argument("--synthetic-out-dir", default=None)
    p_obs.add_argument("--review-json", default=None)
    p_obs.add_argument("--ledger-json", default=None)
    p_obs.add_argument("--tracker-json", default=None)
    p_obs.add_argument("--readiness-json", default=None)

    args = parser.parse_args(argv)

    if args.post_tool_use_hook:
        repo_root = Path(args.repo_root).resolve()
        try:
            raw_stdin = sys.stdin.read()
            payload = json.loads(raw_stdin) if raw_stdin.strip() else {}
        except Exception:
            payload = {}
        try:
            handle_g4_post_tool_use_hook(payload, repo_root=repo_root)
        except Exception:
            pass
        print("{}")
        return 0

    if args._internal_g4_worker:
        if (
            not args.permit_json
            or not args.reservation_json
            or not args.expected_policy_sha256
            or not args.expected_payload_sha256
            or args.call_cutoff_mono is None
            or not args.worker_stage_out
        ):
            return 2
        outcome = execute_g4_worker(
            policy_path=Path(args.policy_path),
            rubric_path=Path(args.rubric_path),
            repo_root=Path(args.repo_root).resolve(),
            state_dir=sg.resolve_state_dir(Path(args.state_dir) if args.state_dir else None),
            permit_path=Path(args.permit_json),
            reservation_path=Path(args.reservation_json),
            expected_policy_sha256=args.expected_policy_sha256,
            expected_payload_sha256=args.expected_payload_sha256,
            t_call_cutoff_mono=float(args.call_cutoff_mono),
            worker_stage_out=Path(args.worker_stage_out),
            synthetic_case_id=args.synthetic_case_id,
            payload_file=Path(args.payload_file) if args.payload_file else None,
            decision_path=Path(args.decision_json) if args.decision_json else None,
            canonical_attempt_key=args.canonical_attempt_key,
            review_sha256=args.review_sha256,
            readiness_sha256=args.readiness_sha256,
            packet_sha256=args.packet_sha256,
            packet_epoch=args.packet_epoch,
            finding_id=args.finding_id,
        )
        return 0 if outcome.status == "HTTP_200" else 1

    if args.command == "record-decision":
        decisions_raw = json.loads(Path(args.decisions_json).read_text(encoding="utf-8"))
        rec_repo_root = Path(args.rec_repo_root or args.repo_root).resolve()
        out_path, rec = record_decision(
            review_path=Path(args.review_json),
            ledger_path=Path(args.ledger_json),
            tracker_path=Path(args.tracker_json),
            readiness_path=Path(args.readiness_json),
            coordinator_decisions=decisions_raw,
            auto_bootstrap_ledger=not args.no_auto_bootstrap_ledger,
            repo_root=rec_repo_root,
        )
        print(
            json.dumps(
                {
                    "ok": True,
                    "decision_path": str(out_path),
                    "decision_event_id": rec["decision_event_id"],
                    "canonical_attempt_key": rec["canonical_attempt_key"],
                },
                sort_keys=True,
            )
        )
        return 0

    if args.command == "observe":
        repo_root = Path(args.repo_root).resolve()
        pol_path = Path(args.policy_path)
        if not pol_path.is_absolute() and not pol_path.is_file():
            pol_path = repo_root / pol_path
        rub_path = Path(args.rubric_path)
        if not rub_path.is_absolute() and not rub_path.is_file():
            rub_path = repo_root / rub_path
        summary = run_g4_observer(
            repo_root=repo_root,
            policy_path=pol_path,
            rubric_path=rub_path,
            state_dir=Path(args.state_dir) if args.state_dir else None,
            synthetic_case_id=args.synthetic_case_id,
            synthetic_out_dir=Path(args.synthetic_out_dir) if args.synthetic_out_dir else None,
            review_path=Path(args.review_json) if args.review_json else None,
            ledger_path=Path(args.ledger_json) if args.ledger_json else None,
            tracker_path=Path(args.tracker_json) if args.tracker_json else None,
            readiness_path=Path(args.readiness_json) if args.readiness_json else None,
        )
        # Non-advisory stdout summary only (zero recommendations or probabilities)
        print(json.dumps(summary, sort_keys=True))
        return 0

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
