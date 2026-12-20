"""Phase 1 (Synthetic-Only Shadow) Typed Probabilistic Semantic Gate (gemini-decision-1).

Non-gating post-launch shadow observer implementing:
  - Strict model-policy.json validation (no CLI overrides in authoritative mode)
  - Trusted synthetic-only egress provenance (SHA-256 verified manifest)
  - Lazy-imported google-genai==3.9.0 raw-response adapter (attempts=1, zero secret logging)
  - Raw JSON duplicate-key rejection, strict non-bool usage validation, exact wire tie check,
    and post-acceptance local conservative near-tie resolution
  - Ordered 6-row first-match routing table bound to policy thresholds
  - Scoped cooldown state with half-open lease & UUID4 owner token
  - Unified outer wall-clock supervisor with sole atomic os.link publication authority
  - 11-field artifact identity, collision-free paths, validated replay, and publish-race resolution
  - Separate immutable per-attempt launch observations (shadow_unseen post-launch only)
  - Deduplicated telemetry loss sink with SEMANTIC_GATE_LOSS_SINK_UNAVAILABLE honesty
"""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "1.0.0"
OBSERVATION_SCHEMA_VERSION = "1.0.0"
CRITERIA_VERSION = "1.0.0"
FROZEN_RUBRIC_V1_SHA256 = "ce788a8636497a80f540b11af6308f097c53b3074deb6a6c757c3687fc89ea60"
APPROVED_SYNTHETIC_MANIFEST_SHA256 = (
    "bee69c8e82fc88f33bef35bfb5ac4501c5a372599b48988b778e1f248db76812"
)
DEFAULT_MODEL = "gemini-decision-1"
PROVIDER_NAME = "google_genai"

HIGH_MODEL = "gemini-helium-high"
LOW_MODEL = "gemini-helium-low"
LEGACY_HIGH_MODEL = "gemini-4-hydrogen-high"
LEGACY_LOW_MODEL = "gemini-4-hydrogen-low"
HIGH_TIER_MODELS: tuple[str, ...] = (HIGH_MODEL, LEGACY_HIGH_MODEL)
LOW_TIER_MODELS: tuple[str, ...] = (LOW_MODEL, LEGACY_LOW_MODEL)
ELIGIBLE_SUPPORTED_MODELS = frozenset((*HIGH_TIER_MODELS, *LOW_TIER_MODELS))

DISABLE_ENV_VAR = "TOPSTEP_SEMANTIC_GATE_DISABLE"
STATE_DIR_ENV_VAR = "TOPSTEP_HARNESS_STATE_DIR"
KEY_FINGERPRINT_SALT = "topstep-semantic-gate-v1:"
LOSS_SINK_UNAVAILABLE_CODE = "SEMANTIC_GATE_LOSS_SINK_UNAVAILABLE"

LOCAL_CONSERVATIVE_PRECEDENCE: tuple[str, ...] = (
    "escalate_human",
    "replan",
    "hydrogen_high",
    "hydrogen_low",
)

EXPECTED_QUESTION_KEYS = frozenset(
    {
        "complexity_tier",
        "expert_route",
        "prop_firm_risk",
        "semantic_risk_calendar",
        "semantic_risk_concurrency",
        "semantic_risk_persistence",
    }
)
NOUL_QUESTION_KEYS = frozenset(
    {
        "prop_firm_risk",
        "semantic_risk_calendar",
        "semantic_risk_concurrency",
        "semantic_risk_persistence",
    }
)
EXPECTED_CHOICE_KEYS = frozenset(
    {"escalate_human", "hydrogen_high", "hydrogen_low", "replan"}
)
EXPECTED_SCORE_KEYS = frozenset({"0", "1", "2", "3"})

VALID_MODES = frozenset({"disabled", "advisory_with_fallback"})
VALID_OUTBOUND_POLICIES = frozenset({"synthetic_only", "redacted_packet_allowed"})
VALID_STATUSES = frozenset(
    {
        "LIVE_EVALUATED",
        "DEGRADED_FALLBACK",
        "INVALID_PROVIDER_RESPONSE",
        "SKIPPED_DISABLED",
        "SKIPPED_EGRESS_POLICY",
    }
)
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

REQUIRED_POLICY_KEYS = frozenset(
    {
        "mode",
        "outbound_data_policy",
        "model",
        "criteria_version",
        "thresholds_version",
        "deployment_binding_id",
        "synthetic_manifest_path",
        "synthetic_manifest_sha256",
        "provider_wall_deadline_sec",
        "teardown_margin_sec",
        "half_open_lease_sec",
        "cooldown_sec_402",
        "cooldown_sec_429",
        "cooldown_sec_5xx",
        "thresholds",
    }
)
REQUIRED_THRESHOLD_KEYS = frozenset(
    {
        "max_prop_firm_risk_prob",
        "min_escalate_choice_confidence",
        "replan_complexity_threshold",
        "ambiguous_confidence_floor",
        "min_confidence_for_low_peer",
        "max_complexity_for_low_peer",
        "max_semantic_risk_for_low_peer",
    }
)
IDENTITY_FIELD_NAMES: tuple[str, ...] = (
    "root_task_id",
    "task_id",
    "packet_version",
    "base_sha",
    "packet_sha256",
    "readiness_sha256",
    "policy_sha256",
    "criteria_sha256",
    "input_source_kind",
    "synthetic_manifest_sha256",
    "synthetic_case_id",
    "outbound_payload_sha256",
)


class SemanticPolicyError(ValueError):
    """Raised when roles.semantic_gate policy validation fails."""


class ProviderResponseValidationError(ValueError):
    """Raised when raw provider JSON fails strict wire or schema validation."""


class SyntheticManifestError(ValueError):
    """Raised when synthetic_smoke_manifest.json fails SHA-256 or case lookup."""


class PacketProjectionError(ValueError):
    """Raised when real-packet allowlist projection fails closed (empty or forbidden pattern)."""


FORBIDDEN_EGRESS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("google_api_key", re.compile(r"AIza[0-9A-Za-z_-]{20,}")),
    ("openai_or_sk_key", re.compile(r"\bsk-[A-Za-z0-9_-]{16,}")),
    ("github_pat", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}")),
    ("bearer_token", re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{12,}")),
    ("jwt_token", re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}")),
    (
        "inline_secret_assignment",
        re.compile(r"(?i)\b(api[_-]?key|secret|password|(?:access[_-]?)?token)\s*[:=]\s*['\"]?[^\s'\"]{6,}"),
    ),
    ("email_address", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
    ("windows_host_path", re.compile(r"\b[A-Za-z]:\\[^\s]+")),
    ("unc_host_path", re.compile(r"\\\\[A-Za-z0-9._-]+\\[^\s]+")),
    ("posix_home_path", re.compile(r"(?:/Users/|/home/)[^\s]+")),
)
FENCED_CODE_BLOCK_RE = re.compile(r"```[\s\S]*?```")
MARKDOWN_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
OBJECTIVE_HEADING_PREFIXES: tuple[str, ...] = (
    "objective",
    "task objective",
    "goal",
    "summary",
    "outcome & behavioral contract",
    "outcome and behavioral contract",
)
ACCEPTANCE_HEADING_PREFIXES: tuple[str, ...] = (
    "acceptance criteria",
    "verification / acceptance criteria",
    "verification criteria",
    "acceptance & test contract",
    "acceptance and test contract",
    "test sensitivity statement",
)
MAX_OBJECTIVE_CHARS = 1500
MAX_ACCEPTANCE_CHARS = 2000


def map_paths_to_layer_tags(paths: list[str]) -> list[str]:
    """Deterministically map repo-relative owned_paths to abstract allowlist layer tags."""
    tags: set[str] = set()
    for raw in paths:
        norm = str(raw).replace("\\", "/").strip().lower()
        if not norm:
            continue
        path_tags: set[str] = set()
        if "engine/" in norm or norm.startswith("backend/app/engine") or norm.startswith("backend/engine"):
            path_tags.add("layer:engine")
        if "storage/" in norm or "parquet" in norm or "duckdb" in norm or "sqlite" in norm:
            path_tags.add("layer:storage")
        if "/ws/" in norm or "ws_" in norm or "websocket" in norm or "signalr" in norm or "topstep/" in norm:
            path_tags.add("layer:ws")
        if norm.startswith("frontend/") or "/frontend/" in norm:
            path_tags.add("layer:frontend")
        if norm.startswith("research/") or "/research/" in norm:
            path_tags.add("layer:research")
        if norm.startswith("harness/") or norm.startswith(".agents/"):
            path_tags.add("layer:harness")
        if norm in {"backend/app/config.py", "backend/app/main.py"} or "/config.py" in norm:
            path_tags.add("layer:config")
        if norm.startswith("backend/app/api/") or norm == "backend/app/api" or "routes_" in norm:
            path_tags.add("layer:api")
        if norm.startswith("backend/app/services/") or norm == "backend/app/services":
            path_tags.add("layer:services")
        if norm.startswith("backend/app/models/") or norm == "backend/app/models":
            path_tags.add("layer:models")
        if norm.startswith("backend/tests/") or norm == "backend/tests" or "/tests/" in norm:
            path_tags.add("layer:tests")
        if not path_tags and (norm.startswith("backend/") or "/backend/" in norm):
            path_tags.add("layer:backend")
        tags.update(path_tags)
    return sorted(tags)


def _extract_markdown_sections(markdown_text: str) -> dict[str, str]:
    """Extract top-level/sub-level markdown sections normalized by lowercase heading title."""
    cleaned = FENCED_CODE_BLOCK_RE.sub("", markdown_text)
    sections: dict[str, list[str]] = {}
    current_key: str | None = None
    for line in cleaned.splitlines():
        m = MARKDOWN_HEADING_RE.match(line)
        if m:
            title = re.sub(r"^\d+[\.)]\s*", "", m.group(2).strip().lower())
            current_key = title
            sections.setdefault(current_key, [])
        elif current_key is not None:
            sections[current_key].append(line)
    return {k: "\n".join(v).strip() for k, v in sections.items()}


def _check_forbidden_egress_patterns(text: str) -> str | None:
    for label, pattern in FORBIDDEN_EGRESS_PATTERNS:
        if pattern.search(text):
            return label
    return None


def project_packet_for_gate(
    packet_text: str,
    readiness_data: dict[str, Any],
) -> tuple[str, str]:
    """Allowlist-only 3-field projection for redacted_packet_allowed mode (V3/V4 §2.3).

    Drops all unknown sections, code snippets, logs, and raw file paths.
    Fails closed (raises PacketProjectionError) on empty fields or any forbidden secret/PII/host-path match.
    Returns (projected_payload, outbound_payload_sha256).
    """
    raw_owned = readiness_data.get("owned_paths")
    if not isinstance(raw_owned, list):
        raw_owned = []
    extracted_paths: list[str] = []
    for item in raw_owned:
        if isinstance(item, dict) and isinstance(item.get("path"), str):
            extracted_paths.append(item["path"])
        elif isinstance(item, str):
            extracted_paths.append(item)
    layer_tags = map_paths_to_layer_tags(extracted_paths)
    if not layer_tags:
        raise PacketProjectionError("projection_empty_layer_tags")

    sections = _extract_markdown_sections(packet_text)
    objective_parts = [
        sections[k]
        for k in sections
        if any(k.startswith(pref) for pref in OBJECTIVE_HEADING_PREFIXES) and sections[k].strip()
    ]
    acceptance_parts = [
        sections[k]
        for k in sections
        if any(k.startswith(pref) for pref in ACCEPTANCE_HEADING_PREFIXES) and sections[k].strip()
    ]

    objective = re.sub(r"\s+", " ", " ".join(objective_parts)).strip()
    acceptance = re.sub(r"\s+", " ", " ".join(acceptance_parts)).strip()
    if not objective or not acceptance:
        raise PacketProjectionError("projection_missing_required_sections")

    objective = objective[:MAX_OBJECTIVE_CHARS]
    acceptance = acceptance[:MAX_ACCEPTANCE_CHARS]

    for field_name, value in (("objective", objective), ("acceptance", acceptance)):
        matched_rule = _check_forbidden_egress_patterns(value)
        if matched_rule is not None:
            raise PacketProjectionError(f"forbidden_egress_pattern:{field_name}:{matched_rule}")

    projected = (
        "<packet_data>\n"
        f"abstract_layer_tags: [{', '.join(layer_tags)}]\n"
        f"redacted_task_objective: {objective}\n"
        f"redacted_acceptance_criteria: {acceptance}\n"
        "</packet_data>"
    )
    return (projected, sha256_bytes(projected.encode("utf-8")))


@dataclass(frozen=True)
class SemanticGateThresholds:
    max_prop_firm_risk_prob: float
    min_escalate_choice_confidence: float
    replan_complexity_threshold: float
    ambiguous_confidence_floor: float
    min_confidence_for_low_peer: float
    max_complexity_for_low_peer: float
    max_semantic_risk_for_low_peer: float

    def to_dict(self) -> dict[str, float]:
        return {
            "max_prop_firm_risk_prob": self.max_prop_firm_risk_prob,
            "min_escalate_choice_confidence": self.min_escalate_choice_confidence,
            "replan_complexity_threshold": self.replan_complexity_threshold,
            "ambiguous_confidence_floor": self.ambiguous_confidence_floor,
            "min_confidence_for_low_peer": self.min_confidence_for_low_peer,
            "max_complexity_for_low_peer": self.max_complexity_for_low_peer,
            "max_semantic_risk_for_low_peer": self.max_semantic_risk_for_low_peer,
        }


@dataclass(frozen=True)
class SemanticGatePolicy:
    mode: str
    outbound_data_policy: str
    model: str
    criteria_version: str
    thresholds_version: str
    deployment_binding_id: str
    synthetic_manifest_path: str
    synthetic_manifest_sha256: str
    provider_wall_deadline_sec: float
    teardown_margin_sec: float
    half_open_lease_sec: float
    cooldown_sec_402: float
    cooldown_sec_429: float
    cooldown_sec_5xx: float
    thresholds: SemanticGateThresholds

    @property
    def effective_supervision_window_sec(self) -> float:
        return self.provider_wall_deadline_sec + self.teardown_margin_sec


@dataclass(frozen=True)
class CanonicalDecisions:
    prop_firm_risk_prob: float
    semantic_risk_persistence_prob: float
    semantic_risk_concurrency_prob: float
    semantic_risk_calendar_prob: float
    complexity_expected_score: float
    wire_choice: str
    local_choice: str
    c_route: float
    expert_route_probabilities: dict[str, float]
    complexity_probabilities: dict[str, float]
    usage: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "prop_firm_risk_prob": self.prop_firm_risk_prob,
            "semantic_risk_persistence_prob": self.semantic_risk_persistence_prob,
            "semantic_risk_concurrency_prob": self.semantic_risk_concurrency_prob,
            "semantic_risk_calendar_prob": self.semantic_risk_calendar_prob,
            "complexity_expected_score": self.complexity_expected_score,
            "wire_choice": self.wire_choice,
            "local_choice": self.local_choice,
            "c_route": self.c_route,
            "expert_route_probabilities": dict(self.expert_route_probabilities),
            "complexity_probabilities": dict(self.complexity_probabilities),
            "usage": dict(self.usage),
        }


@dataclass(frozen=True)
class ProviderCallOutcome:
    status: str
    raw_text: str | None = None
    fallback_reason: str | None = None
    http_status: int | None = None
    cooldown_sec: float = 0.0
    error_detail: str | None = None


@dataclass(frozen=True)
class GateExecutionResult:
    artifact: dict[str, Any]
    artifact_path: Path | None
    replayed: bool = False
    lost_publish_race: bool = False
    observation: dict[str, Any] | None = None
    observation_path: Path | None = None
    loss_sink_unverified: bool = False
    telemetry_loss_recorded: bool = False
    stderr_warnings: tuple[str, ...] = ()


def utc_now_iso(now_ts: float | None = None) -> str:
    if now_ts is None:
        return datetime.now(UTC).isoformat()
    return datetime.fromtimestamp(now_ts, tz=UTC).isoformat()


def canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def salted_key_fingerprint(api_key: str) -> str:
    return sha256_bytes(f"{KEY_FINGERPRINT_SALT}{api_key}".encode())[:16]


def resolve_state_dir(override: Path | None = None) -> Path:
    if override is not None:
        return override
    env_dir = os.environ.get(STATE_DIR_ENV_VAR, "").strip()
    if env_dir:
        return Path(env_dir)
    local_app_data = os.environ.get("LOCALAPPDATA", "").strip()
    if local_app_data:
        return Path(local_app_data) / "topstep-harness"
    return Path.home() / ".local" / "share" / "topstep-harness"


def _is_finite_number(val: Any) -> bool:
    if not isinstance(val, (int, float)) or isinstance(val, bool):
        return False
    try:
        return math.isfinite(val)
    except OverflowError:
        return False


def _require_non_empty_str(mapping: dict[str, Any], key: str) -> str:
    val = mapping.get(key)
    if not isinstance(val, str) or not val.strip():
        raise SemanticPolicyError(f"Policy field '{key}' must be a non-empty string.")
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
    if not _is_finite_number(val):
        raise SemanticPolicyError(f"Policy field '{key}' must be a finite non-bool number.")
    fval = float(val)
    if (min_exclusive and fval <= min_val) or (not min_exclusive and fval < min_val) or fval > max_val:
        op = ">" if min_exclusive else ">="
        raise SemanticPolicyError(
            f"Policy field '{key}'={fval} out of range ({op} {min_val}, <= {max_val})."
        )
    return fval


def validate_semantic_gate_policy(raw_policy: Any) -> SemanticGatePolicy:
    """Strictly validate roles.semantic_gate from harness/model-policy.json."""
    if not isinstance(raw_policy, dict):
        raise SemanticPolicyError("roles.semantic_gate must be a JSON object.")

    keys = set(raw_policy.keys())
    unknown = sorted(keys - REQUIRED_POLICY_KEYS)
    missing = sorted(REQUIRED_POLICY_KEYS - keys)
    if unknown:
        raise SemanticPolicyError(f"Unknown keys in roles.semantic_gate: {unknown}")
    if missing:
        raise SemanticPolicyError(f"Missing required keys in roles.semantic_gate: {missing}")

    mode = _require_non_empty_str(raw_policy, "mode")
    if mode not in VALID_MODES:
        raise SemanticPolicyError(
            f"Invalid Phase 1 mode '{mode}'; allowed modes: {sorted(VALID_MODES)}."
        )

    outbound = _require_non_empty_str(raw_policy, "outbound_data_policy")
    if outbound not in VALID_OUTBOUND_POLICIES:
        raise SemanticPolicyError(
            f"Invalid outbound_data_policy '{outbound}'; allowed: {sorted(VALID_OUTBOUND_POLICIES)}."
        )

    model = _require_non_empty_str(raw_policy, "model")
    criteria_version = _require_non_empty_str(raw_policy, "criteria_version")
    if criteria_version != CRITERIA_VERSION:
        raise SemanticPolicyError(
            f"Unsupported Phase 1 criteria_version '{criteria_version}'; expected '{CRITERIA_VERSION}'."
        )
    thresholds_version = _require_non_empty_str(raw_policy, "thresholds_version")
    deployment_binding_id = _require_non_empty_str(raw_policy, "deployment_binding_id")
    manifest_path = _require_non_empty_str(raw_policy, "synthetic_manifest_path")
    manifest_sha = _require_non_empty_str(raw_policy, "synthetic_manifest_sha256")
    if not HEX64_RE.match(manifest_sha):
        raise SemanticPolicyError("synthetic_manifest_sha256 must be a 64-char lowercase hex SHA-256.")

    wall_deadline = _require_number_in_range(
        raw_policy, "provider_wall_deadline_sec", min_val=0.0, max_val=30.0, min_exclusive=True
    )
    teardown_margin = _require_number_in_range(
        raw_policy, "teardown_margin_sec", min_val=1.0, max_val=5.0
    )
    min_lease = wall_deadline + teardown_margin + 5.0
    half_open_lease = _require_number_in_range(
        raw_policy, "half_open_lease_sec", min_val=min_lease, max_val=120.0
    )
    cooldown_402 = _require_number_in_range(
        raw_policy, "cooldown_sec_402", min_val=0.0, max_val=3600.0
    )
    cooldown_429 = _require_number_in_range(
        raw_policy, "cooldown_sec_429", min_val=0.0, max_val=3600.0
    )
    cooldown_5xx = _require_number_in_range(
        raw_policy, "cooldown_sec_5xx", min_val=0.0, max_val=600.0
    )

    raw_thresholds = raw_policy.get("thresholds")
    if not isinstance(raw_thresholds, dict):
        raise SemanticPolicyError("roles.semantic_gate.thresholds must be a JSON object.")
    t_keys = set(raw_thresholds.keys())
    t_unknown = sorted(t_keys - REQUIRED_THRESHOLD_KEYS)
    t_missing = sorted(REQUIRED_THRESHOLD_KEYS - t_keys)
    if t_unknown:
        raise SemanticPolicyError(f"Unknown keys in thresholds: {t_unknown}")
    if t_missing:
        raise SemanticPolicyError(f"Missing keys in thresholds: {t_missing}")

    max_pf = _require_number_in_range(
        raw_thresholds, "max_prop_firm_risk_prob", min_val=0.0, max_val=1.0
    )
    min_esc = _require_number_in_range(
        raw_thresholds, "min_escalate_choice_confidence", min_val=0.0, max_val=1.0
    )
    replan_cx = _require_number_in_range(
        raw_thresholds, "replan_complexity_threshold", min_val=0.0, max_val=3.0, min_exclusive=True
    )
    amb_floor = _require_number_in_range(
        raw_thresholds, "ambiguous_confidence_floor", min_val=0.0, max_val=1.0
    )
    min_low_conf = _require_number_in_range(
        raw_thresholds, "min_confidence_for_low_peer", min_val=0.0, max_val=1.0
    )
    max_low_cx = _require_number_in_range(
        raw_thresholds, "max_complexity_for_low_peer", min_val=0.0, max_val=3.0
    )
    max_low_risk = _require_number_in_range(
        raw_thresholds, "max_semantic_risk_for_low_peer", min_val=0.0, max_val=1.0
    )

    if amb_floor > min_low_conf:
        raise SemanticPolicyError(
            "ambiguous_confidence_floor must be <= min_confidence_for_low_peer."
        )
    if max_low_cx >= replan_cx:
        raise SemanticPolicyError(
            "max_complexity_for_low_peer must be < replan_complexity_threshold."
        )

    return SemanticGatePolicy(
        mode=mode,
        outbound_data_policy=outbound,
        model=model,
        criteria_version=criteria_version,
        thresholds_version=thresholds_version,
        deployment_binding_id=deployment_binding_id,
        synthetic_manifest_path=manifest_path,
        synthetic_manifest_sha256=manifest_sha,
        provider_wall_deadline_sec=wall_deadline,
        teardown_margin_sec=teardown_margin,
        half_open_lease_sec=half_open_lease,
        cooldown_sec_402=cooldown_402,
        cooldown_sec_429=cooldown_429,
        cooldown_sec_5xx=cooldown_5xx,
        thresholds=SemanticGateThresholds(
            max_prop_firm_risk_prob=max_pf,
            min_escalate_choice_confidence=min_esc,
            replan_complexity_threshold=replan_cx,
            ambiguous_confidence_floor=amb_floor,
            min_confidence_for_low_peer=min_low_conf,
            max_complexity_for_low_peer=max_low_cx,
            max_semantic_risk_for_low_peer=max_low_risk,
        ),
    )


def load_rubric(rubric_path: Path) -> tuple[dict[str, Any], str]:
    """Load frozen QUESTIONS_V1 rubric and return (questions_dict, canonical_criteria_sha256)."""
    try:
        raw_text = rubric_path.read_text(encoding="utf-8")
        data = json.loads(raw_text, object_pairs_hook=_reject_duplicate_keys)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ProviderResponseValidationError) as exc:
        raise SemanticPolicyError(f"Failed to load frozen rubric: {exc}") from exc
    if not isinstance(data, dict) or set(data.keys()) != EXPECTED_QUESTION_KEYS:
        raise SemanticPolicyError("Frozen rubric must contain the exact 6 QUESTIONS_V1 keys.")
    return data, sha256_bytes(canonical_json_bytes(data))


def load_model_policy(policy_path: Path) -> tuple[SemanticGatePolicy, str]:
    """Load and validate roles.semantic_gate from harness/model-policy.json and return policy_sha256."""
    try:
        raw_bytes = policy_path.read_bytes()
        policy_sha256 = sha256_bytes(raw_bytes)
        full_policy = json.loads(raw_bytes.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except Exception as exc:
        raise SemanticPolicyError(f"Failed to parse model-policy.json: {exc}") from exc
    if not isinstance(full_policy, dict):
        raise SemanticPolicyError("model-policy.json root must be a JSON object.")
    roles = full_policy.get("roles")
    if not isinstance(roles, dict) or "semantic_gate" not in roles:
        raise SemanticPolicyError("model-policy.json missing roles.semantic_gate block.")
    return validate_semantic_gate_policy(roles["semantic_gate"]), policy_sha256


def load_verified_synthetic_case(
    repo_root: Path,
    policy: SemanticGatePolicy,
    case_id: str,
) -> tuple[str, str, str]:
    """Verify synthetic_smoke_manifest.json SHA-256 and return (payload, manifest_sha256, payload_sha256)."""
    if not SAFE_ID_RE.match(case_id):
        raise SyntheticManifestError(f"Invalid synthetic_case_id '{case_id}'.")
    manifest_path = Path(policy.synthetic_manifest_path)
    if not manifest_path.is_absolute():
        manifest_path = repo_root / manifest_path
    if not manifest_path.is_file():
        raise SyntheticManifestError(f"Synthetic manifest not found: {manifest_path}")

    raw_bytes = manifest_path.read_bytes().replace(b"\r\n", b"\n")
    actual_sha = sha256_bytes(raw_bytes)
    if actual_sha != policy.synthetic_manifest_sha256 or actual_sha != APPROVED_SYNTHETIC_MANIFEST_SHA256:
        raise SyntheticManifestError(
            f"Synthetic manifest SHA-256 mismatch: expected approved {APPROVED_SYNTHETIC_MANIFEST_SHA256}, "
            f"policy={policy.synthetic_manifest_sha256}, got {actual_sha}."
        )
    try:
        manifest = json.loads(raw_bytes.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except Exception as exc:
        raise SyntheticManifestError(f"Corrupt synthetic manifest JSON: {exc}") from exc

    cases = manifest.get("cases") if isinstance(manifest, dict) else None
    if not isinstance(cases, dict) or case_id not in cases:
        raise SyntheticManifestError(f"synthetic_case_id '{case_id}' not found in verified manifest.")

    entry = cases[case_id]
    if not isinstance(entry, dict) or not isinstance(entry.get("input"), str) or not entry["input"].strip():
        raise SyntheticManifestError(f"Manifest entry '{case_id}' missing non-empty 'input' string.")

    payload = entry["input"]
    payload_sha = sha256_bytes(payload.encode("utf-8"))
    return payload, actual_sha, payload_sha


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise ProviderResponseValidationError(f"Duplicate JSON key detected: {k!r}")
        out[k] = v
    return out


def parse_and_validate_provider_response(raw_text: str) -> CanonicalDecisions:
    """Parse raw HTTP 200 UTF-8 JSON with duplicate-key rejection and strict wire checks."""
    try:
        data = json.loads(raw_text, object_pairs_hook=_reject_duplicate_keys)
    except ProviderResponseValidationError:
        raise
    except Exception as exc:
        raise ProviderResponseValidationError(f"Malformed provider JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise ProviderResponseValidationError("Provider response root must be a JSON object.")

    usage = data.get("usage")
    if not isinstance(usage, dict):
        raise ProviderResponseValidationError("Provider response missing 'usage' object.")
    in_tok = usage.get("total_input_tokens")
    out_tok = usage.get("total_output_tokens")
    if type(in_tok) is not int or in_tok < 1:
        raise ProviderResponseValidationError(
            "usage.total_input_tokens must be a strict int >= 1 (bool rejected)."
        )
    if type(out_tok) is not int or out_tok != 0:
        raise ProviderResponseValidationError(
            "usage.total_output_tokens must be a strict int == 0 (bool rejected)."
        )

    answers = data.get("answers")
    if not isinstance(answers, dict):
        raise ProviderResponseValidationError("Provider response missing 'answers' object.")
    if set(answers.keys()) != EXPECTED_QUESTION_KEYS:
        raise ProviderResponseValidationError(
            f"answers keys mismatch: got {sorted(answers.keys())}"
        )

    noul_probs: dict[str, float] = {}
    for qkey in NOUL_QUESTION_KEYS:
        ans = answers[qkey]
        if not isinstance(ans, dict):
            raise ProviderResponseValidationError(f"Answer '{qkey}' must be an object.")
        ans_type = ans.get("type")
        if ans_type is not None and ans_type != "noul":
            raise ProviderResponseValidationError(f"Answer '{qkey}' has unexpected type {ans_type!r}.")
        noul_val = ans.get("noul")
        conf_val = ans.get("confidence")
        if not _is_finite_number(noul_val) or not (0.0 <= float(noul_val) <= 1.0):
            raise ProviderResponseValidationError(f"Answer '{qkey}'.noul out of [0, 1].")
        if not _is_finite_number(conf_val) or not (0.0 <= float(conf_val) <= 1.0):
            raise ProviderResponseValidationError(f"Answer '{qkey}'.confidence out of [0, 1].")
        p_yes = float(noul_val)
        expected_conf = max(p_yes, 1.0 - p_yes)
        if abs(float(conf_val) - expected_conf) > 0.02:
            raise ProviderResponseValidationError(
                f"Answer '{qkey}'.confidence={conf_val} inconsistent with noul={p_yes}."
            )
        noul_probs[qkey] = p_yes

    # Validate 'expert_route' (choice)
    route_ans = answers["expert_route"]
    if not isinstance(route_ans, dict):
        raise ProviderResponseValidationError("Answer 'expert_route' must be an object.")
    if route_ans.get("type") is not None and route_ans.get("type") != "choice":
        raise ProviderResponseValidationError("Answer 'expert_route' must have type 'choice'.")
    raw_choice_probs = route_ans.get("probabilities")
    if not isinstance(raw_choice_probs, dict) or set(raw_choice_probs.keys()) != EXPECTED_CHOICE_KEYS:
        raise ProviderResponseValidationError("expert_route.probabilities must have exact 4 choice keys.")
    parsed_choice_raw: dict[str, float] = {}
    for ck, cv in raw_choice_probs.items():
        if not _is_finite_number(cv) or not (0.0 <= float(cv) <= 1.0):
            raise ProviderResponseValidationError(f"expert_route.probabilities[{ck!r}] invalid.")
        parsed_choice_raw[ck] = float(cv)
    choice_total = sum(parsed_choice_raw.values())
    if not (0.98 <= choice_total <= 1.02) or choice_total <= 0.0:
        raise ProviderResponseValidationError(
            f"expert_route.probabilities sum={choice_total} outside [0.98, 1.02]."
        )

    wire_choice = route_ans.get("choice")
    if not isinstance(wire_choice, str) or wire_choice not in EXPECTED_CHOICE_KEYS:
        raise ProviderResponseValidationError(f"expert_route.choice invalid: {wire_choice!r}")

    # Patch 3 §4: Provider wire check uses exact float equality + alphabetical tie-break
    max_raw = max(parsed_choice_raw.values())
    exact_winners = [k for k, v in parsed_choice_raw.items() if v == max_raw]
    expected_wire_choice = min(exact_winners)
    if wire_choice != expected_wire_choice:
        raise ProviderResponseValidationError(
            f"expert_route.choice={wire_choice!r} violates Google alphabetical exact-tie rule "
            f"(expected {expected_wire_choice!r})."
        )

    norm_choice_probs = {k: v / choice_total for k, v in parsed_choice_raw.items()}
    wire_route_conf = route_ans.get("confidence")
    if not _is_finite_number(wire_route_conf) or not (0.0 <= float(wire_route_conf) <= 1.0):
        raise ProviderResponseValidationError("expert_route.confidence invalid.")
    if abs(float(wire_route_conf) - norm_choice_probs[wire_choice]) > 0.02:
        raise ProviderResponseValidationError(
            f"expert_route.confidence={wire_route_conf} inconsistent with normalized probability."
        )

    # Post-acceptance local conservative near-tie resolution (separate from wire exact-tie)
    p_top = max(norm_choice_probs.values())
    near_ties = {k for k, v in norm_choice_probs.items() if p_top - v <= 1e-4}
    local_choice = next(k for k in LOCAL_CONSERVATIVE_PRECEDENCE if k in near_ties)
    c_route = norm_choice_probs[local_choice]

    # Validate 'complexity_tier' (score)
    score_ans = answers["complexity_tier"]
    if not isinstance(score_ans, dict):
        raise ProviderResponseValidationError("Answer 'complexity_tier' must be an object.")
    if score_ans.get("type") is not None and score_ans.get("type") != "score":
        raise ProviderResponseValidationError("Answer 'complexity_tier' must have type 'score'.")
    raw_score_probs = score_ans.get("probabilities")
    if not isinstance(raw_score_probs, dict) or set(raw_score_probs.keys()) != EXPECTED_SCORE_KEYS:
        raise ProviderResponseValidationError("complexity_tier.probabilities must have keys {'0','1','2','3'}.")
    parsed_score_raw: dict[str, float] = {}
    for sk, sv in raw_score_probs.items():
        if not _is_finite_number(sv) or not (0.0 <= float(sv) <= 1.0):
            raise ProviderResponseValidationError(f"complexity_tier.probabilities[{sk!r}] invalid.")
        parsed_score_raw[sk] = float(sv)
    score_total = sum(parsed_score_raw.values())
    if not (0.98 <= score_total <= 1.02) or score_total <= 0.0:
        raise ProviderResponseValidationError(
            f"complexity_tier.probabilities sum={score_total} outside [0.98, 1.02]."
        )

    legend = score_ans.get("legend")
    if not isinstance(legend, dict) or set(legend.keys()) != EXPECTED_SCORE_KEYS:
        raise ProviderResponseValidationError("complexity_tier.legend must have keys {'0','1','2','3'}.")
    for lk, lv in legend.items():
        if not isinstance(lv, str) or not lv.strip():
            raise ProviderResponseValidationError(f"complexity_tier.legend[{lk!r}] must be non-empty str.")

    norm_score_probs = {k: v / score_total for k, v in parsed_score_raw.items()}
    expected_score = sum(int(k) * norm_score_probs[k] for k in ("0", "1", "2", "3"))

    wire_score = score_ans.get("score")
    wire_score_conf = score_ans.get("confidence")
    if not _is_finite_number(wire_score) or not (0.0 <= float(wire_score) <= 3.0):
        raise ProviderResponseValidationError("complexity_tier.score invalid.")
    if abs(float(wire_score) - expected_score) > 0.05:
        raise ProviderResponseValidationError(
            f"complexity_tier.score={wire_score} inconsistent with expected_score={expected_score:.4f}."
        )
    if not _is_finite_number(wire_score_conf) or not (0.0 <= float(wire_score_conf) <= 1.0):
        raise ProviderResponseValidationError("complexity_tier.confidence invalid.")
    if abs(float(wire_score_conf) - max(norm_score_probs.values())) > 0.02:
        raise ProviderResponseValidationError("complexity_tier.confidence inconsistent with max prob.")

    return CanonicalDecisions(
        prop_firm_risk_prob=noul_probs["prop_firm_risk"],
        semantic_risk_persistence_prob=noul_probs["semantic_risk_persistence"],
        semantic_risk_concurrency_prob=noul_probs["semantic_risk_concurrency"],
        semantic_risk_calendar_prob=noul_probs["semantic_risk_calendar"],
        complexity_expected_score=expected_score,
        wire_choice=wire_choice,
        local_choice=local_choice,
        c_route=c_route,
        expert_route_probabilities=norm_choice_probs,
        complexity_probabilities=norm_score_probs,
        usage={"total_input_tokens": in_tok, "total_output_tokens": out_tok},
    )


def route_semantic_decisions(
    decisions: CanonicalDecisions,
    eligible_models: set[str] | frozenset[str] | list[str],
    thresholds: SemanticGateThresholds,
) -> tuple[str, str | None, int]:
    """Ordered first-match 6-row routing table (Rows 0-5, V3 §2.5 / V4 §2.4-2.5)."""
    eligible = set(eligible_models) & ELIGIBLE_SUPPORTED_MODELS

    # Row 0: empty or unsupported eligibility set
    if not eligible:
        return ("BLOCKED_NO_ELIGIBLE_PEER", None, 0)

    # Row 1: Prop Firm / human escalation boundary
    if decisions.prop_firm_risk_prob > thresholds.max_prop_firm_risk_prob or (
        decisions.local_choice == "escalate_human"
        and decisions.c_route >= thresholds.min_escalate_choice_confidence
    ):
        return ("BLOCKED_ESCALATE_HUMAN", None, 1)

    # Row 2: Replan boundary
    if decisions.complexity_expected_score >= thresholds.replan_complexity_threshold or (
        decisions.local_choice == "replan"
        and decisions.c_route >= thresholds.ambiguous_confidence_floor
    ):
        return ("NEEDS_REPLAN", None, 2)

    selected_low = next((m for m in LOW_TIER_MODELS if m in eligible), None)
    selected_high = next((m for m in HIGH_TIER_MODELS if m in eligible), None)

    # Row 3: High-confidence pure-domain low-risk Peer
    if (
        selected_low is not None
        and decisions.local_choice == "hydrogen_low"
        and decisions.c_route >= thresholds.min_confidence_for_low_peer
        and decisions.complexity_expected_score < thresholds.max_complexity_for_low_peer
        and decisions.semantic_risk_persistence_prob < thresholds.max_semantic_risk_for_low_peer
        and decisions.semantic_risk_concurrency_prob < thresholds.max_semantic_risk_for_low_peer
        and decisions.semantic_risk_calendar_prob < thresholds.max_semantic_risk_for_low_peer
    ):
        return ("DISPATCH_PEER_HYDROGEN_LOW", selected_low, 3)

    # Row 4: Standard / fail-safe High Peer
    if selected_high is not None:
        return ("DISPATCH_PEER_HYDROGEN_HIGH", selected_high, 4)

    # Row 5: Low-only packet that failed Row 3's criteria (never recommends ineligible HIGH)
    return ("NEEDS_REPLAN", None, 5)


def classify_http_status(status_code: int, policy: SemanticGatePolicy) -> tuple[str, float]:
    """Classify HTTP status in strict precedence order: 402 -> 429 -> 401/403 -> 4xx -> 5xx -> other."""
    if status_code == 402:
        return ("credits_depleted_402", policy.cooldown_sec_402)
    if status_code == 429:
        return ("quota_exhausted_429", policy.cooldown_sec_429)
    if status_code in (401, 403):
        return ("auth_or_permission_4xx", 600.0)
    if 400 <= status_code <= 499:
        return ("client_error_4xx", 0.0)
    if 500 <= status_code <= 599:
        return ("upstream_5xx", policy.cooldown_sec_5xx)
    return ("unexpected_http_status", 0.0)


@contextlib.contextmanager
def _file_lock(lock_path: Path) -> Iterator[None]:
    """Cross-platform advisory file lock (msvcrt on Windows, fcntl on POSIX)."""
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
            deadline = time.monotonic() + 5.0
            while True:
                try:
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
            try:
                yield
            finally:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            deadline = time.monotonic() + 5.0
            while True:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    finally:
        fh.close()


class CooldownManager:
    """Scoped cooldown state with half-open lease & UUID4 lease_owner_token."""

    def __init__(
        self,
        *,
        state_dir: Path,
        repo_root: Path,
        provider: str,
        model: str,
        key_fingerprint: str,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._state_dir = state_dir
        self._clock = clock or time.time
        scope_key = f"{repo_root.resolve()}|{provider}|{model}|{key_fingerprint[:12]}"
        scope_hash = sha256_bytes(scope_key.encode("utf-8"))[:16]
        self.state_path = self._state_dir / f"cooldown-{scope_hash}.json"
        self.lock_path = self._state_dir / f"cooldown-{scope_hash}.lock"

    def _read_state_unlocked(self, now: float) -> dict[str, Any]:
        if not self.state_path.is_file():
            return {}
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        if not isinstance(data, dict):
            return {}
        cd_until = data.get("cooldown_until_ts", 0.0)
        lease_until = data.get("half_open_lease_until_ts", 0.0)
        if not _is_finite_number(cd_until) or float(cd_until) < 0.0 or float(cd_until) > now + 3600.0:
            # Clock-skew or corrupt future timestamp -> reset cleanly
            return {}
        if (
            not _is_finite_number(lease_until)
            or float(lease_until) < 0.0
            or float(lease_until) > now + 120.0
        ):
            # Clock-skew or corrupt half-open lease timestamp -> reset cleanly
            return {}
        return data

    def _write_state_unlocked(self, data: dict[str, Any]) -> None:
        self._state_dir.mkdir(parents=True, exist_ok=True)
        tmp_path = self.state_path.with_suffix(f".tmp.{uuid.uuid4().hex}")
        encoded = json.dumps(data, sort_keys=True, indent=2).encode("utf-8")
        with tmp_path.open("wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self.state_path)

    def try_acquire_call_slot(self, policy: SemanticGatePolicy) -> tuple[bool, str | None]:
        """Return (allowed, lease_owner_token). If blocked by cooldown/active lease, returns (False, None)."""
        try:
            with _file_lock(self.lock_path):
                now = self._clock()
                state = self._read_state_unlocked(now)
                cd_until = float(state.get("cooldown_until_ts", 0.0) or 0.0)
                lease_until = float(state.get("half_open_lease_until_ts", 0.0) or 0.0)

                if cd_until > now:
                    return (False, None)
                if lease_until > now:
                    return (False, None)

                token = str(uuid.uuid4())
                new_state = {
                    "cooldown_until_ts": 0.0,
                    "cooldown_reason": state.get("cooldown_reason"),
                    "half_open_lease_until_ts": now + policy.half_open_lease_sec,
                    "half_open_lease_until_utc": utc_now_iso(now + policy.half_open_lease_sec),
                    "lease_owner_token": token,
                    "updated_at_utc": utc_now_iso(now),
                }
                self._write_state_unlocked(new_state)
                return (True, token)
        except OSError:
            # Fail closed when cooldown/lease state cannot be locked or persisted
            return (False, None)

    def release_call_slot(
        self,
        *,
        lease_owner_token: str,
        cooldown_sec: float,
        reason: str | None,
    ) -> bool:
        """Commit outcome ONLY if lease_owner_token still matches and lease has not expired."""
        try:
            with _file_lock(self.lock_path):
                now = self._clock()
                state = self._read_state_unlocked(now)
                stored_token = state.get("lease_owner_token")
                lease_until = float(state.get("half_open_lease_until_ts", 0.0) or 0.0)
                if stored_token != lease_owner_token or now > lease_until:
                    return False

                cd_until = now + cooldown_sec if cooldown_sec > 0.0 else 0.0
                new_state = {
                    "cooldown_until_ts": cd_until,
                    "cooldown_until_utc": utc_now_iso(cd_until) if cd_until > 0.0 else None,
                    "cooldown_reason": reason if cd_until > 0.0 else None,
                    "half_open_lease_until_ts": 0.0,
                    "half_open_lease_until_utc": None,
                    "lease_owner_token": None,
                    "updated_at_utc": utc_now_iso(now),
                }
                self._write_state_unlocked(new_state)
                return True
        except OSError:
            return False


def append_telemetry_loss(
    *,
    state_dir: Path,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    readiness_sha256: str | None,
    policy_sha256: str | None,
    loss_reason: str,
    clock: Callable[[], float] | None = None,
) -> tuple[bool, str | None]:
    """Append one loss record to telemetry-loss.jsonl. Returns (ok, stderr_warning)."""
    now_ts = (clock or time.time)()
    entry = {
        "timestamp_utc": utc_now_iso(now_ts),
        "root_task_id": root_task_id,
        "task_id": task_id,
        "packet_version": packet_version,
        "readiness_sha256": readiness_sha256,
        "policy_sha256": policy_sha256,
        "loss_reason": loss_reason,
    }
    loss_path = state_dir / "telemetry-loss.jsonl"
    loss_lock = state_dir / "telemetry-loss.jsonl.lock"
    try:
        state_dir.mkdir(parents=True, exist_ok=True)
        with _file_lock(loss_lock):
            with loss_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, sort_keys=True, ensure_ascii=False) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        return (True, None)
    except OSError as exc:
        warning = json.dumps(
            {
                "code": LOSS_SINK_UNAVAILABLE_CODE,
                "loss_reason": loss_reason,
                "root_task_id": root_task_id,
                "task_id": task_id,
                "packet_version": packet_version,
                "error_type": type(exc).__name__,
            },
            sort_keys=True,
        )
        print(warning, file=sys.stderr)
        return (False, warning)


def build_identity(
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    base_sha: str | None,
    packet_sha256: str | None,
    readiness_sha256: str | None,
    policy_sha256: str,
    criteria_sha256: str,
    input_source_kind: str,
    synthetic_manifest_sha256: str | None,
    synthetic_case_id: str | None,
    outbound_payload_sha256: str | None,
) -> dict[str, Any]:
    return {
        "root_task_id": root_task_id,
        "task_id": task_id,
        "packet_version": packet_version,
        "base_sha": base_sha,
        "packet_sha256": packet_sha256,
        "readiness_sha256": readiness_sha256,
        "policy_sha256": policy_sha256,
        "criteria_sha256": criteria_sha256,
        "input_source_kind": input_source_kind,
        "synthetic_manifest_sha256": synthetic_manifest_sha256,
        "synthetic_case_id": synthetic_case_id,
        "outbound_payload_sha256": outbound_payload_sha256,
    }


def canonical_artifact_path(
    repo_root: Path,
    identity: dict[str, Any],
) -> Path:
    """Compute collision-free canonical path per Patch 2 §2."""
    policy_sha12 = str(identity["policy_sha256"])[:12]
    criteria_sha12 = str(identity["criteria_sha256"])[:12]
    payload_sha12 = str(identity.get("outbound_payload_sha256") or "000000000000")[:12]
    case_id = str(identity.get("synthetic_case_id") or "none")

    if identity["readiness_sha256"] is None and identity["task_id"] == "synthetic":
        manifest_sha12 = str(identity.get("synthetic_manifest_sha256") or "000000000000")[:12]
        return (
            repo_root
            / "harness"
            / "runs"
            / "_synthetic"
            / manifest_sha12
            / case_id
            / f"semantic_gate.{payload_sha12}.{policy_sha12}.{criteria_sha12}.json"
        )

    readiness_sha12 = str(identity.get("readiness_sha256") or "000000000000")[:12]
    task_id = str(identity["task_id"])
    if not SAFE_ID_RE.match(task_id):
        raise ValueError(f"Invalid task_id for artifact path: {task_id!r}")
    packet_version = int(identity["packet_version"])
    runs_root = (repo_root / "harness" / "runs").resolve()
    target = (
        runs_root
        / task_id
        / f"v{packet_version}"
        / (
            f"semantic_gate.{readiness_sha12}.{policy_sha12}.{criteria_sha12}"
            f".{case_id}.{payload_sha12}.json"
        )
    )
    if not target.resolve().is_relative_to(runs_root):
        raise ValueError(f"Artifact path escapes harness/runs: {target}")
    return target


def validate_stored_semantic_artifact(
    record: Any,
    expected_identity: dict[str, Any],
) -> tuple[bool, str | None]:
    """Validate stored provider artifact schema, status-dependent nullability, and all 11 identity fields."""
    if not isinstance(record, dict):
        return (False, "Artifact root must be a JSON object.")
    if record.get("schema_version") != SCHEMA_VERSION:
        return (False, f"Unexpected schema_version: {record.get('schema_version')!r}")

    status = record.get("status")
    if not isinstance(status, str) or status not in VALID_STATUSES:
        return (False, f"Invalid status: {status!r}")

    stored_identity = record.get("identity")
    if not isinstance(stored_identity, dict):
        return (False, "Missing 'identity' object.")

    for field in IDENTITY_FIELD_NAMES:
        if field not in stored_identity:
            return (False, f"Missing identity field: {field}")
        if stored_identity[field] != expected_identity.get(field):
            return (
                False,
                f"Identity mismatch on '{field}': stored={stored_identity[field]!r}, "
                f"expected={expected_identity.get(field)!r}",
            )

    if stored_identity.get("input_source_kind") == "synthetic_manifest":
        if not stored_identity.get("synthetic_manifest_sha256") or not stored_identity.get(
            "synthetic_case_id"
        ):
            return (False, "synthetic_manifest identity requires manifest sha256 and case_id.")

    # Shared provider result MUST NOT contain per-attempt fields (Patch 1 §2)
    if "dispatch_attempt_id" in record or "worker_handle" in record:
        return (False, "Shared provider result must not contain per-attempt fields.")

    decisions = record.get("decisions")
    rec_action = record.get("recommended_action")
    rec_model = record.get("recommended_peer_model")
    if status == "LIVE_EVALUATED":
        if not isinstance(decisions, dict):
            return (False, "LIVE_EVALUATED requires dict decisions.")
        prob_fields = (
            "prop_firm_risk_prob",
            "semantic_risk_persistence_prob",
            "semantic_risk_concurrency_prob",
            "semantic_risk_calendar_prob",
            "c_route",
        )
        for pf in prob_fields:
            pv = decisions.get(pf)
            if not _is_finite_number(pv) or not (0.0 <= float(pv) <= 1.0):
                return (False, f"Invalid LIVE_EVALUATED decision field '{pf}'.")
        cx_val = decisions.get("complexity_expected_score")
        if not _is_finite_number(cx_val) or not (0.0 <= float(cx_val) <= 3.0):
            return (False, "Invalid LIVE_EVALUATED complexity_expected_score.")
        w_choice_val = decisions.get("wire_choice")
        l_choice_val = decisions.get("local_choice")
        if (
            not isinstance(w_choice_val, str)
            or w_choice_val not in EXPECTED_CHOICE_KEYS
            or not isinstance(l_choice_val, str)
            or l_choice_val not in EXPECTED_CHOICE_KEYS
        ):
            return (False, "Invalid LIVE_EVALUATED choice field.")
        usage_val = decisions.get("usage")
        if (
            not isinstance(usage_val, dict)
            or type(usage_val.get("total_input_tokens")) is not int
            or usage_val["total_input_tokens"] < 1
            or type(usage_val.get("total_output_tokens")) is not int
            or usage_val["total_output_tokens"] != 0
        ):
            return (False, "Invalid LIVE_EVALUATED usage field.")
        if (
            not isinstance(rec_action, str)
            or not rec_action.strip()
            or not (rec_model is None or (isinstance(rec_model, str) and bool(rec_model.strip())))
        ):
            return (False, "LIVE_EVALUATED requires non-empty recommended_action and valid recommended_peer_model.")
    else:
        if decisions is not None or rec_action is not None or rec_model is not None:
            return (
                False,
                f"Non-LIVE status '{status}' requires decisions, recommended_action, "
                "and recommended_peer_model to be null.",
            )

    for required_field in ("evaluated_at_utc", "model", "criteria_version", "thresholds_version"):
        if not isinstance(record.get(required_field), str) or not record[required_field]:
            return (False, f"Missing required string field '{required_field}'.")

    return (True, None)


def atomic_link_publish(
    final_path: Path,
    payload: dict[str, Any],
    *,
    post_commit_hook: Callable[[Path, Path], None] | None = None,
) -> tuple[bool, Path]:
    """Atomically publish JSON via same-dir temp + fsync + os.link (no overwrite on NTFS).

    Returns (won_publish, tmp_path). If os.link raises FileExistsError, cleans up tmp_path and returns (False, tmp_path).
    Once os.link succeeds, the canonical file is committed even if post-commit cleanup fails.
    """
    final_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = final_path.parent / f".{final_path.name}.tmp.{uuid.uuid4().hex}"
    encoded = json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False).encode("utf-8")
    try:
        with tmp_path.open("wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.link(tmp_path, final_path)
        except FileExistsError:
            with contextlib.suppress(OSError):
                tmp_path.unlink()
            return (False, tmp_path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise

    # Atomic commit point has succeeded; post-commit cleanup failure must never undo or replace final_path.
    if post_commit_hook is not None:
        with contextlib.suppress(OSError):
            post_commit_hook(tmp_path, final_path)
    with contextlib.suppress(OSError):
        tmp_path.unlink()
    return (True, tmp_path)


def call_gemini_decision_provider(
    *,
    api_key: str,
    policy: SemanticGatePolicy,
    questions: dict[str, Any],
    payload: str,
    t_deadline: float,
    mono_clock: Callable[[], float] | None = None,
    httpx_client: Any = None,
    sdk_importer: Callable[[], tuple[Any, Any, Any]] | None = None,
) -> ProviderCallOutcome:
    """Lazy-imported google-genai==3.9.0 adapter with zero-budget guard and strict error classification."""
    clock = mono_clock or time.monotonic
    remaining = t_deadline - clock()
    if remaining <= 0.0:
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="deadline_exhausted_before_call",
        )

    try:
        if sdk_importer is not None:
            genai_mod, types_mod, compat_errors = sdk_importer()
        else:
            from google import genai as genai_mod
            from google.genai import types as types_mod
            from google.genai._gaos.lib import compat_errors
    except ImportError:
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="sdk_not_installed",
        )

    remaining = t_deadline - clock()
    if remaining <= 0.0:
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="deadline_exhausted_before_call",
        )

    http_opt_kwargs: dict[str, Any] = {
        "api_version": "v1beta",
        "timeout": int(policy.provider_wall_deadline_sec * 1000),
        "retry_options": types_mod.HttpRetryOptions(attempts=1),
    }
    if httpx_client is not None:
        http_opt_kwargs["httpx_client"] = httpx_client

    try:
        client = genai_mod.Client(
            api_key=api_key,
            http_options=types_mod.HttpOptions(**http_opt_kwargs),
        )
        raw_resp = client.decisions.with_raw_response.create(
            model=policy.model,
            input=payload,
            questions=questions,
            timeout=remaining,
        )
    except compat_errors.APIStatusError as exc:
        resp_obj = getattr(exc, "response", None)
        status_code_raw = getattr(resp_obj, "status_code", None)
        if status_code_raw is None:
            status_code_raw = getattr(exc, "status_code", 0)
        status_code = int(status_code_raw) if isinstance(status_code_raw, int) else 0
        reason, cd_sec = classify_http_status(status_code, policy)
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason=reason,
            http_status=status_code,
            cooldown_sec=cd_sec,
        )
    except (compat_errors.APITimeoutError, compat_errors.APIConnectionError, TimeoutError):
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="timeout_or_network",
        )
    except Exception as exc:
        return ProviderCallOutcome(
            status="INVALID_PROVIDER_RESPONSE",
            error_detail=type(exc).__name__,
        )

    status_code_val = getattr(raw_resp, "status_code", None)
    if status_code_val != 200:
        if isinstance(status_code_val, int):
            reason, cd_sec = classify_http_status(status_code_val, policy)
        else:
            reason, cd_sec = ("unexpected_http_status", 0.0)
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason=reason,
            http_status=status_code_val if isinstance(status_code_val, int) else None,
            cooldown_sec=cd_sec,
        )

    try:
        raw_text_fn = getattr(raw_resp, "text", None)
        raw_text = raw_text_fn() if callable(raw_text_fn) else str(raw_text_fn)
    except Exception as exc:
        return ProviderCallOutcome(
            status="INVALID_PROVIDER_RESPONSE",
            error_detail=type(exc).__name__,
        )

    if not isinstance(raw_text, str):
        return ProviderCallOutcome(
            status="INVALID_PROVIDER_RESPONSE",
            error_detail="non_string_raw_body",
        )

    return ProviderCallOutcome(status="HTTP_200", raw_text=raw_text, http_status=200)


def _run_subprocess_worker(
    *,
    policy_path: Path,
    rubric_path: Path,
    repo_root: Path,
    synthetic_case_id: str | None = None,
    packet_path: Path | None = None,
    readiness_path: Path | None = None,
    t_deadline: float,
    teardown_margin_sec: float,
    expected_policy_sha256: str,
    expected_criteria_sha256: str,
    expected_payload_sha256: str,
    mono_clock: Callable[[], float] | None = None,
    env: dict[str, str] | None = None,
) -> ProviderCallOutcome:
    """Execute the provider call in a killable child process bounded by t_deadline + teardown_margin_sec."""
    mclock = mono_clock or time.monotonic
    stage_dir_path: Path | None = None
    try:
        stage_dir_path = Path(tempfile.mkdtemp(prefix="sg-worker-stage-"))
        stage_file = stage_dir_path / f"stage-{uuid.uuid4().hex}.json"
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--_internal-worker",
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(rubric_path),
            "--repo-root",
            str(repo_root),
            "--expected-policy-sha256",
            expected_policy_sha256,
            "--expected-criteria-sha256",
            expected_criteria_sha256,
            "--expected-payload-sha256",
            expected_payload_sha256,
            "--worker-stage-out",
            str(stage_file),
        ]
        if synthetic_case_id:
            cmd.extend(["--synthetic-case-id", synthetic_case_id])
        if packet_path is not None:
            cmd.extend(["--packet", str(packet_path)])
        if readiness_path is not None:
            cmd.extend(["--readiness", str(readiness_path)])
        remaining_for_child = t_deadline - mclock()
        if remaining_for_child <= 0.0:
            return ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="deadline_exhausted_before_call",
            )
        cmd.extend(["--remaining-budget-sec", f"{remaining_for_child:.6f}"])
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        wait_budget = t_deadline - mclock()
        try:
            if wait_budget <= 0.0:
                raise subprocess.TimeoutExpired(cmd, 0.0)
            rc = proc.wait(timeout=wait_budget)
        except subprocess.TimeoutExpired:
            teardown_deadline = mclock() + teardown_margin_sec
            term_budget = max(0.05, teardown_margin_sec * 0.7)
            proc.terminate()
            try:
                proc.wait(timeout=term_budget)
            except subprocess.TimeoutExpired:
                proc.kill()
                kill_rem = max(0.05, teardown_deadline - mclock())
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=kill_rem)
            return ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="timeout_or_network",
            )

        if rc != 0 or not stage_file.is_file():
            return ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="timeout_or_network",
            )
        staged = json.loads(stage_file.read_text(encoding="utf-8"))
        if not isinstance(staged, dict):
            return ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="timeout_or_network",
            )
        return ProviderCallOutcome(
            status=str(staged.get("status", "DEGRADED_FALLBACK")),
            raw_text=staged.get("raw_text"),
            fallback_reason=staged.get("fallback_reason"),
            http_status=staged.get("http_status"),
            cooldown_sec=float(staged.get("cooldown_sec", 0.0) or 0.0),
            error_detail=staged.get("error_detail"),
        )
    except (OSError, json.JSONDecodeError, ValueError, TypeError):
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="timeout_or_network",
        )
    finally:
        if stage_dir_path is not None:
            for item in stage_dir_path.glob("*"):
                with contextlib.suppress(OSError):
                    item.unlink()
            with contextlib.suppress(OSError):
                stage_dir_path.rmdir()


def _run_callable_with_wall_deadline(
    fn: Callable[[threading.Event], ProviderCallOutcome],
    *,
    wall_deadline_sec: float,
    teardown_margin_sec: float,
) -> ProviderCallOutcome:
    """Supervise an in-process worker callable with a hard wall-clock deadline and cancel signal."""
    cancel_event = threading.Event()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(fn, cancel_event)
    try:
        return future.result(timeout=wall_deadline_sec)
    except concurrent.futures.TimeoutError:
        cancel_event.set()
        with contextlib.suppress(concurrent.futures.TimeoutError, Exception):
            future.result(timeout=teardown_margin_sec)
        return ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="timeout_or_network",
        )
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def _build_artifact_record(
    *,
    identity: dict[str, Any],
    policy: SemanticGatePolicy,
    status: str,
    decisions: CanonicalDecisions | None,
    recommended_action: str | None,
    recommended_peer_model: str | None,
    matched_row: int | None,
    fallback_reason: str | None,
    http_status: int | None,
    error_detail: str | None,
    evaluated_at_utc: str,
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "evaluated_at_utc": evaluated_at_utc,
        "provider": PROVIDER_NAME,
        "model": policy.model,
        "criteria_version": policy.criteria_version,
        "thresholds_version": policy.thresholds_version,
        "outbound_data_policy": policy.outbound_data_policy,
        "identity": identity,
        "decisions": decisions.to_dict() if decisions is not None else None,
        "recommended_action": recommended_action,
        "recommended_peer_model": recommended_peer_model,
        "matched_routing_row": matched_row,
        "fallback_reason": fallback_reason,
        "http_status": http_status,
        "error_detail": error_detail,
    }


def _check_paid_binding(
    *,
    state_dir: Path,
    api_key: str,
    expected_binding_id: str,
) -> bool:
    """Fail-closed check for redacted_packet_allowed (V3/V4 §2.3)."""
    binding_path = state_dir / "paid-deployment-binding.json"
    if not binding_path.is_file():
        return False
    try:
        data = json.loads(binding_path.read_text(encoding="utf-8"))
    except Exception:
        return False
    if not isinstance(data, dict):
        return False
    return (
        data.get("binding_id") == expected_binding_id
        and data.get("key_fingerprint_sha256") == salted_key_fingerprint(api_key)
        and data.get("billing_tier") == "paid_prepay_no_training"
        and isinstance(data.get("gcp_project_number"), str)
        and bool(data["gcp_project_number"].strip())
        and isinstance(data.get("owner_authorized_by"), str)
        and bool(data["owner_authorized_by"].strip())
        and isinstance(data.get("paid_verified_at_utc"), str)
        and bool(data["paid_verified_at_utc"].strip())
    )


def publish_launch_observation(
    *,
    repo_root: Path,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    dispatch_attempt_id: str,
    worker_handle: str,
    selected_peer_model: str,
    exposure_cohort: str,
    provenance: str,
    replayed: bool,
    lost_publish_race: bool,
    result_path: Path,
    result_sha256: str,
    clock: Callable[[], float] | None = None,
) -> tuple[dict[str, Any], Path]:
    """Write immutable per-attempt launch observation under observations/ via atomic os.link."""
    if not SAFE_ID_RE.match(dispatch_attempt_id):
        raise ValueError(f"Invalid dispatch_attempt_id: {dispatch_attempt_id!r}")
    if not SAFE_ID_RE.match(task_id):
        raise ValueError(f"Invalid task_id: {task_id!r}")
    runs_root = (repo_root / "harness" / "runs").resolve()
    obs_path = (
        runs_root
        / task_id
        / f"v{packet_version}"
        / "observations"
        / f"semantic_gate_obs.{dispatch_attempt_id}.json"
    )
    if not obs_path.resolve().is_relative_to(runs_root):
        raise ValueError(f"Observation path escapes harness/runs: {obs_path}")
    rel_result = (
        result_path.resolve().relative_to(repo_root.resolve()).as_posix()
        if result_path.resolve().is_relative_to(repo_root.resolve())
        else str(result_path)
    )
    observation = {
        "schema_version": OBSERVATION_SCHEMA_VERSION,
        "root_task_id": root_task_id,
        "task_id": task_id,
        "packet_version": packet_version,
        "dispatch_attempt_id": dispatch_attempt_id,
        "worker_handle": worker_handle,
        "launched_at_utc": utc_now_iso((clock or time.time)()),
        "selected_peer_model": selected_peer_model,
        "exposure_cohort": exposure_cohort,
        "provenance": provenance,
        "replayed": replayed,
        "lost_publish_race": lost_publish_race,
        "result_path": rel_result,
        "result_sha256": result_sha256,
    }
    won_publish, _tmp = atomic_link_publish(obs_path, observation)
    if won_publish:
        return (observation, obs_path)
    # Existing immutable observation won the atomic os.link: return on-disk truth, never unpersisted dict
    try:
        existing_obs = json.loads(obs_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise OSError("observation_collision_or_corrupt") from exc
    if not isinstance(existing_obs, dict) or existing_obs.get("dispatch_attempt_id") != dispatch_attempt_id:
        raise OSError("observation_collision_or_corrupt")
    return (existing_obs, obs_path)


def run_semantic_gate(
    *,
    repo_root: Path,
    policy_path: Path | None = None,
    rubric_path: Path | None = None,
    state_dir: Path | None = None,
    synthetic_case_id: str | None = None,
    packet_path: Path | None = None,
    readiness_path: Path | None = None,
    input_class: str = "real",
    post_launch: bool = False,
    observation_stage: str = "post_launch",
    dispatch_attempt_id: str | None = None,
    worker_handle: str | None = None,
    selected_peer_model: str | None = None,
    eligible_models_override: set[str] | None = None,
    env: dict[str, str] | None = None,
    wall_clock: Callable[[], float] | None = None,
    mono_clock: Callable[[], float] | None = None,
    httpx_client: Any = None,
    sdk_importer: Callable[[], tuple[Any, Any, Any]] | None = None,
    worker_override: Callable[[threading.Event], ProviderCallOutcome] | None = None,
    use_subprocess_worker: bool = False,
    post_commit_hook: Callable[[Path, Path], None] | None = None,
    publish_writer: Callable[[Path, dict[str, Any]], tuple[bool, Path]] | None = None,
) -> GateExecutionResult:
    """Unified supervised entry point for semantic_gate.py."""
    active_env = env if env is not None else dict(os.environ)
    clock = wall_clock or time.time
    mclock = mono_clock or time.monotonic
    resolved_state_dir = resolve_state_dir(state_dir)
    resolved_policy_path = policy_path or (repo_root / "harness" / "model-policy.json")
    resolved_rubric_path = rubric_path or (repo_root / "harness" / "semantic_gate_rubric_v1.json")

    warnings: list[str] = []
    loss_sink_unverified = False
    telemetry_loss_recorded = False

    def _record_loss(
        *,
        loss_reason: str,
        r_root: str = "synthetic",
        r_task: str = "synthetic",
        r_ver: int = 0,
        r_ready_sha: str | None = None,
        r_pol_sha: str | None = None,
    ) -> None:
        nonlocal loss_sink_unverified, telemetry_loss_recorded
        ok, warn = append_telemetry_loss(
            state_dir=resolved_state_dir,
            root_task_id=r_root,
            task_id=r_task,
            packet_version=r_ver,
            readiness_sha256=r_ready_sha,
            policy_sha256=r_pol_sha,
            loss_reason=loss_reason,
            clock=clock,
        )
        if ok:
            telemetry_loss_recorded = True
        else:
            loss_sink_unverified = True
            if warn:
                warnings.append(warn)

    # Load rubric and policy first (needed for policy_sha256 & strict validation)
    try:
        questions, criteria_sha256 = load_rubric(resolved_rubric_path)
        policy, policy_sha256 = load_model_policy(resolved_policy_path)
        if criteria_sha256 != FROZEN_RUBRIC_V1_SHA256:
            raise SemanticPolicyError("Frozen rubric SHA-256 mismatch against approved QUESTIONS_V1.")
    except SemanticPolicyError as exc:
        _record_loss(loss_reason="semantic_policy_invalid")
        fallback_art = {
            "schema_version": SCHEMA_VERSION,
            "status": "DEGRADED_FALLBACK",
            "evaluated_at_utc": utc_now_iso(clock()),
            "fallback_reason": "semantic_policy_invalid",
            "error_detail": str(exc),
            "decisions": None,
            "recommended_action": None,
            "recommended_peer_model": None,
        }
        return GateExecutionResult(
            artifact=fallback_art,
            artifact_path=None,
            loss_sink_unverified=loss_sink_unverified,
            telemetry_loss_recorded=telemetry_loss_recorded,
            stderr_warnings=tuple(warnings),
        )

    # Zero-policy-write operational kill-switch (DR-NEW-001) or mode == "disabled"
    if active_env.get(DISABLE_ENV_VAR, "").strip() == "1" or policy.mode == "disabled":
        identity = build_identity(
            root_task_id="synthetic",
            task_id="synthetic",
            packet_version=0,
            base_sha=None,
            packet_sha256=None,
            readiness_sha256=None,
            policy_sha256=policy_sha256,
            criteria_sha256=criteria_sha256,
            input_source_kind="synthetic_manifest" if synthetic_case_id else "disabled",
            synthetic_manifest_sha256=policy.synthetic_manifest_sha256 if synthetic_case_id else None,
            synthetic_case_id=synthetic_case_id,
            outbound_payload_sha256=None,
        )
        art = _build_artifact_record(
            identity=identity,
            policy=policy,
            status="SKIPPED_DISABLED",
            decisions=None,
            recommended_action=None,
            recommended_peer_model=None,
            matched_row=None,
            fallback_reason="disabled",
            http_status=None,
            error_detail=None,
            evaluated_at_utc=utc_now_iso(clock()),
        )
        return GateExecutionResult(artifact=art, artifact_path=None)

    # Extract optional task-epoch metadata from readiness.json (NEVER used to construct synthetic payload!)
    root_task_id = "synthetic"
    task_id = "synthetic"
    packet_version = 0
    base_sha: str | None = None
    packet_sha256: str | None = None
    readiness_sha256: str | None = None
    eligible_models: set[str] = (
        set(eligible_models_override)
        if eligible_models_override is not None
        else {HIGH_MODEL, LOW_MODEL}
    )

    if readiness_path is not None:
        if not readiness_path.is_file():
            _record_loss(loss_reason="cli_error", r_pol_sha=policy_sha256)
            return GateExecutionResult(
                artifact=_build_artifact_record(
                    identity=build_identity(
                        root_task_id=root_task_id,
                        task_id=task_id,
                        packet_version=packet_version,
                        base_sha=None,
                        packet_sha256=None,
                        readiness_sha256=None,
                        policy_sha256=policy_sha256,
                        criteria_sha256=criteria_sha256,
                        input_source_kind="synthetic_manifest" if synthetic_case_id else "real_packet",
                        synthetic_manifest_sha256=None,
                        synthetic_case_id=synthetic_case_id,
                        outbound_payload_sha256=None,
                    ),
                    policy=policy,
                    status="DEGRADED_FALLBACK",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="readiness_missing",
                    http_status=None,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                ),
                artifact_path=None,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )
        try:
            readiness_bytes = readiness_path.read_bytes()
            readiness_sha256 = sha256_bytes(readiness_bytes)
            readiness_data = json.loads(readiness_bytes.decode("utf-8"))
            if not isinstance(readiness_data, dict):
                raise ValueError("readiness.json root must be a JSON object.")
            root_task_id = str(
                readiness_data.get("root_task_id") or readiness_data.get("task_id") or "synthetic"
            )
            task_id = str(readiness_data.get("task_id") or "synthetic")
            if not SAFE_ID_RE.match(task_id):
                raise ValueError(f"Invalid task_id in readiness.json: {task_id!r}")
            raw_pver = readiness_data.get("packet_version", 1)
            if isinstance(raw_pver, bool) or not isinstance(raw_pver, int) or raw_pver < 0:
                raise ValueError(f"Invalid packet_version in readiness.json: {raw_pver!r}")
            packet_version = raw_pver
            base_sha = readiness_data.get("base_sha")
            packet_sha256 = readiness_data.get("packet_sha256")
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
            _record_loss(loss_reason="cli_error", r_pol_sha=policy_sha256)
            return GateExecutionResult(
                artifact=_build_artifact_record(
                    identity=build_identity(
                        root_task_id="synthetic",
                        task_id="synthetic",
                        packet_version=0,
                        base_sha=None,
                        packet_sha256=None,
                        readiness_sha256=readiness_sha256,
                        policy_sha256=policy_sha256,
                        criteria_sha256=criteria_sha256,
                        input_source_kind="synthetic_manifest" if synthetic_case_id else "real_packet",
                        synthetic_manifest_sha256=None,
                        synthetic_case_id=synthetic_case_id,
                        outbound_payload_sha256=None,
                    ),
                    policy=policy,
                    status="DEGRADED_FALLBACK",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="readiness_invalid",
                    http_status=None,
                    error_detail=str(exc),
                    evaluated_at_utc=utc_now_iso(clock()),
                ),
                artifact_path=None,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )
        # Baseline invariant (F2) & policy-hash parity (task_runner.py:1958-1966)
        if readiness_data.get("status") != "VALID" or readiness_data.get("policy_sha256") != policy_sha256:
            mismatch_reason = (
                "readiness_not_valid"
                if readiness_data.get("status") != "VALID"
                else "readiness_policy_sha_mismatch"
            )
            art = _build_artifact_record(
                identity=build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=packet_sha256,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="synthetic_manifest" if synthetic_case_id else "real_packet",
                    synthetic_manifest_sha256=policy.synthetic_manifest_sha256 if synthetic_case_id else None,
                    synthetic_case_id=synthetic_case_id,
                    outbound_payload_sha256=None,
                ),
                policy=policy,
                status="SKIPPED_EGRESS_POLICY",
                decisions=None,
                recommended_action=None,
                recommended_peer_model=None,
                matched_row=None,
                fallback_reason=mismatch_reason,
                http_status=None,
                error_detail=None,
                evaluated_at_utc=utc_now_iso(clock()),
            )
            return GateExecutionResult(artifact=art, artifact_path=None)

        if eligible_models_override is None:
            raw_elig = readiness_data.get("eligible_peer_models")
            if isinstance(raw_elig, list):
                eligible_models = {str(m) for m in raw_elig}

    # Trusted synthetic-only egress boundary (Change C / DR-003 / F10)
    if policy.outbound_data_policy == "synthetic_only":
        # Real packet path or missing synthetic_case_id -> ALWAYS SKIPPED_EGRESS_POLICY with 0 network calls
        if packet_path is not None or not synthetic_case_id:
            identity = build_identity(
                root_task_id=root_task_id,
                task_id=task_id,
                packet_version=packet_version,
                base_sha=base_sha,
                packet_sha256=packet_sha256,
                readiness_sha256=readiness_sha256,
                policy_sha256=policy_sha256,
                criteria_sha256=criteria_sha256,
                input_source_kind="real_packet",
                synthetic_manifest_sha256=None,
                synthetic_case_id=None,
                outbound_payload_sha256=None,
            )
            art = _build_artifact_record(
                identity=identity,
                policy=policy,
                status="SKIPPED_EGRESS_POLICY",
                decisions=None,
                recommended_action=None,
                recommended_peer_model=None,
                matched_row=None,
                fallback_reason="synthetic_only_egress_policy",
                http_status=None,
                error_detail=f"input_class={input_class}",
                evaluated_at_utc=utc_now_iso(clock()),
            )
            return GateExecutionResult(artifact=art, artifact_path=None)

        try:
            outbound_payload, manifest_sha256, payload_sha256 = load_verified_synthetic_case(
                repo_root, policy, synthetic_case_id
            )
        except SyntheticManifestError as exc:
            _record_loss(
                loss_reason="semantic_policy_invalid",
                r_root=root_task_id,
                r_task=task_id,
                r_ver=packet_version,
                r_ready_sha=readiness_sha256,
                r_pol_sha=policy_sha256,
            )
            identity = build_identity(
                root_task_id=root_task_id,
                task_id=task_id,
                packet_version=packet_version,
                base_sha=base_sha,
                packet_sha256=packet_sha256,
                readiness_sha256=readiness_sha256,
                policy_sha256=policy_sha256,
                criteria_sha256=criteria_sha256,
                input_source_kind="synthetic_manifest",
                synthetic_manifest_sha256=policy.synthetic_manifest_sha256,
                synthetic_case_id=synthetic_case_id,
                outbound_payload_sha256=None,
            )
            art = _build_artifact_record(
                identity=identity,
                policy=policy,
                status="SKIPPED_EGRESS_POLICY",
                decisions=None,
                recommended_action=None,
                recommended_peer_model=None,
                matched_row=None,
                fallback_reason="synthetic_manifest_verification_failed",
                http_status=None,
                error_detail=str(exc),
                evaluated_at_utc=utc_now_iso(clock()),
            )
            return GateExecutionResult(
                artifact=art,
                artifact_path=None,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )
        input_source_kind = "synthetic_manifest"
        provenance = "synthetic_smoke"
    else:
        # redacted_packet_allowed: fail-closed unless paid-deployment-binding.json + packet/readiness + 3-field projection ALL pass
        if synthetic_case_id and packet_path is None:
            try:
                outbound_payload, manifest_sha256, payload_sha256 = load_verified_synthetic_case(
                    repo_root, policy, synthetic_case_id
                )
            except SyntheticManifestError as exc:
                _record_loss(
                    loss_reason="semantic_policy_invalid",
                    r_root=root_task_id,
                    r_task=task_id,
                    r_ver=packet_version,
                    r_ready_sha=readiness_sha256,
                    r_pol_sha=policy_sha256,
                )
                identity = build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=packet_sha256,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="synthetic_manifest",
                    synthetic_manifest_sha256=policy.synthetic_manifest_sha256,
                    synthetic_case_id=synthetic_case_id,
                    outbound_payload_sha256=None,
                )
                art = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="SKIPPED_EGRESS_POLICY",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="synthetic_manifest_verification_failed",
                    http_status=None,
                    error_detail=str(exc),
                    evaluated_at_utc=utc_now_iso(clock()),
                )
                return GateExecutionResult(
                    artifact=art,
                    artifact_path=None,
                    loss_sink_unverified=loss_sink_unverified,
                    telemetry_loss_recorded=telemetry_loss_recorded,
                    stderr_warnings=tuple(warnings),
                )
            input_source_kind = "synthetic_manifest"
            provenance = "synthetic_smoke"
        else:
            api_key_check = active_env.get("GEMINI_API_KEY", "").strip()
            if not api_key_check or not _check_paid_binding(
                state_dir=resolved_state_dir,
                api_key=api_key_check,
                expected_binding_id=policy.deployment_binding_id,
            ):
                identity = build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=packet_sha256,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="redacted_packet",
                    synthetic_manifest_sha256=None,
                    synthetic_case_id=None,
                    outbound_payload_sha256=None,
                )
                art = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="SKIPPED_EGRESS_POLICY",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="missing_or_mismatched_paid_binding",
                    http_status=None,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                )
                return GateExecutionResult(artifact=art, artifact_path=None)

            if packet_path is None or not packet_path.is_file() or readiness_path is None:
                identity = build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=packet_sha256,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="redacted_packet",
                    synthetic_manifest_sha256=None,
                    synthetic_case_id=None,
                    outbound_payload_sha256=None,
                )
                art = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="SKIPPED_EGRESS_POLICY",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="missing_packet_or_readiness",
                    http_status=None,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                )
                return GateExecutionResult(artifact=art, artifact_path=None)

            disk_packet_bytes = packet_path.read_bytes()
            disk_packet_sha = sha256_bytes(disk_packet_bytes)
            if packet_sha256 and disk_packet_sha != packet_sha256:
                identity = build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=packet_sha256,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="redacted_packet",
                    synthetic_manifest_sha256=None,
                    synthetic_case_id=None,
                    outbound_payload_sha256=None,
                )
                art = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="SKIPPED_EGRESS_POLICY",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="packet_sha256_mismatch",
                    http_status=None,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                )
                return GateExecutionResult(artifact=art, artifact_path=None)

            try:
                outbound_payload, payload_sha256 = project_packet_for_gate(
                    disk_packet_bytes.decode("utf-8"), readiness_data
                )
            except (UnicodeDecodeError, PacketProjectionError):
                _record_loss(
                    loss_reason="packet_projection_rejected",
                    r_root=root_task_id,
                    r_task=task_id,
                    r_ver=packet_version,
                    r_ready_sha=readiness_sha256,
                    r_pol_sha=policy_sha256,
                )
                identity = build_identity(
                    root_task_id=root_task_id,
                    task_id=task_id,
                    packet_version=packet_version,
                    base_sha=base_sha,
                    packet_sha256=disk_packet_sha,
                    readiness_sha256=readiness_sha256,
                    policy_sha256=policy_sha256,
                    criteria_sha256=criteria_sha256,
                    input_source_kind="redacted_packet",
                    synthetic_manifest_sha256=None,
                    synthetic_case_id=None,
                    outbound_payload_sha256=None,
                )
                art = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="SKIPPED_EGRESS_POLICY",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="packet_projection_rejected",
                    http_status=None,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                )
                return GateExecutionResult(
                    artifact=art,
                    artifact_path=None,
                    loss_sink_unverified=loss_sink_unverified,
                    telemetry_loss_recorded=telemetry_loss_recorded,
                    stderr_warnings=tuple(warnings),
                )

            manifest_sha256 = None
            synthetic_case_id = None
            packet_sha256 = disk_packet_sha
            input_source_kind = "redacted_packet"
            provenance = "real_packet_redacted"

    identity = build_identity(
        root_task_id=root_task_id,
        task_id=task_id,
        packet_version=packet_version,
        base_sha=base_sha,
        packet_sha256=packet_sha256,
        readiness_sha256=readiness_sha256,
        policy_sha256=policy_sha256,
        criteria_sha256=criteria_sha256,
        input_source_kind=input_source_kind,
        synthetic_manifest_sha256=manifest_sha256,
        synthetic_case_id=synthetic_case_id,
        outbound_payload_sha256=payload_sha256,
    )
    final_path = canonical_artifact_path(repo_root, identity)

    def _maybe_emit_observation(
        *,
        res_path: Path | None,
        replayed_flag: bool,
        lost_race_flag: bool,
    ) -> tuple[dict[str, Any] | None, Path | None]:
        # Patch 1 §1: preflight_approval_only emits ZERO shadow_unseen post-launch observations
        if observation_stage != "post_launch":
            return (None, None)
        if not dispatch_attempt_id or not worker_handle or not selected_peer_model:
            return (None, None)
        if res_path is None or not res_path.is_file():
            return (None, None)
        cohort = "shadow_unseen" if post_launch else "human_visible"
        res_sha = sha256_file(res_path)
        try:
            return publish_launch_observation(
                repo_root=repo_root,
                root_task_id=root_task_id,
                task_id=task_id,
                packet_version=packet_version,
                dispatch_attempt_id=dispatch_attempt_id,
                worker_handle=worker_handle,
                selected_peer_model=selected_peer_model,
                exposure_cohort=cohort,
                provenance=provenance,
                replayed=replayed_flag,
                lost_publish_race=lost_race_flag,
                result_path=res_path,
                result_sha256=res_sha,
                clock=clock,
            )
        except (OSError, ValueError) as exc:
            reason_code = "cli_error" if isinstance(exc, ValueError) else "local_write_failed"
            _record_loss(
                loss_reason=reason_code,
                r_root=root_task_id,
                r_task=task_id,
                r_ver=packet_version,
                r_ready_sha=readiness_sha256,
                r_pol_sha=policy_sha256,
            )
            return (None, None)

    # Check for existing immutable canonical artifact (validated replay vs. corrupt/collision)
    if final_path.is_file():
        try:
            existing = json.loads(final_path.read_text(encoding="utf-8"))
        except Exception:
            existing = None
        valid_existing, _reason = validate_stored_semantic_artifact(existing, identity)
        if valid_existing and isinstance(existing, dict):
            obs, obs_path = _maybe_emit_observation(
                res_path=final_path, replayed_flag=True, lost_race_flag=False
            )
            return GateExecutionResult(
                artifact=existing,
                artifact_path=final_path,
                replayed=True,
                lost_publish_race=False,
                observation=obs,
                observation_path=obs_path,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )
        # Corrupt or identity-mismatched occupant -> zero overwrite + telemetry loss
        _record_loss(
            loss_reason="artifact_collision_or_corrupt",
            r_root=root_task_id,
            r_task=task_id,
            r_ver=packet_version,
            r_ready_sha=readiness_sha256,
            r_pol_sha=policy_sha256,
        )
        corrupt_art = _build_artifact_record(
            identity=identity,
            policy=policy,
            status="DEGRADED_FALLBACK",
            decisions=None,
            recommended_action=None,
            recommended_peer_model=None,
            matched_row=None,
            fallback_reason="artifact_collision_or_corrupt",
            http_status=None,
            error_detail=_reason,
            evaluated_at_utc=utc_now_iso(clock()),
        )
        return GateExecutionResult(
            artifact=corrupt_art,
            artifact_path=None,
            loss_sink_unverified=loss_sink_unverified,
            telemetry_loss_recorded=telemetry_loss_recorded,
            stderr_warnings=tuple(warnings),
        )

    # Acquire cooldown / half-open lease slot
    api_key = active_env.get("GEMINI_API_KEY", "").strip()
    key_fp = salted_key_fingerprint(api_key) if api_key else "missing-key-0000"
    cooldown_mgr = CooldownManager(
        state_dir=resolved_state_dir,
        repo_root=repo_root,
        provider=PROVIDER_NAME,
        model=policy.model,
        key_fingerprint=key_fp,
        clock=clock,
    )

    outcome: ProviderCallOutcome = ProviderCallOutcome(
        status="DEGRADED_FALLBACK",
        fallback_reason="timeout_or_network",
    )
    held_lease_token: str | None = None
    try:
        if not api_key and worker_override is None and httpx_client is None:
            outcome = ProviderCallOutcome(
                status="DEGRADED_FALLBACK",
                fallback_reason="missing_api_key",
            )
        else:
            allowed, lease_token = cooldown_mgr.try_acquire_call_slot(policy)
            if not allowed or lease_token is None:
                outcome = ProviderCallOutcome(
                    status="DEGRADED_FALLBACK",
                    fallback_reason="cooldown_active",
                )
            else:
                held_lease_token = lease_token
                # Re-check canonical artifact after acquiring lease to prevent duplicate paid calls
                if final_path.is_file():
                    try:
                        existing_post = json.loads(final_path.read_text(encoding="utf-8"))
                    except Exception:
                        existing_post = None
                    valid_post, _reason_post = validate_stored_semantic_artifact(existing_post, identity)
                    if valid_post and isinstance(existing_post, dict):
                        obs, obs_path = _maybe_emit_observation(
                            res_path=final_path, replayed_flag=True, lost_race_flag=False
                        )
                        return GateExecutionResult(
                            artifact=existing_post,
                            artifact_path=final_path,
                            replayed=True,
                            lost_publish_race=False,
                            observation=obs,
                            observation_path=obs_path,
                            loss_sink_unverified=loss_sink_unverified,
                            telemetry_loss_recorded=telemetry_loss_recorded,
                            stderr_warnings=tuple(warnings),
                        )

                try:
                    t_deadline = mclock() + policy.provider_wall_deadline_sec
                    if worker_override is not None:
                        remaining_pre = t_deadline - mclock()
                        if remaining_pre <= 0.0:
                            outcome = ProviderCallOutcome(
                                status="DEGRADED_FALLBACK",
                                fallback_reason="deadline_exhausted_before_call",
                            )
                        else:
                            outcome = _run_callable_with_wall_deadline(
                                worker_override,
                                wall_deadline_sec=remaining_pre,
                                teardown_margin_sec=policy.teardown_margin_sec,
                            )
                    elif use_subprocess_worker:
                        remaining_pre = t_deadline - mclock()
                        if remaining_pre <= 0.0:
                            outcome = ProviderCallOutcome(
                                status="DEGRADED_FALLBACK",
                                fallback_reason="deadline_exhausted_before_call",
                            )
                        else:
                            outcome = _run_subprocess_worker(
                                policy_path=resolved_policy_path,
                                rubric_path=resolved_rubric_path,
                                repo_root=repo_root,
                                synthetic_case_id=synthetic_case_id,
                                packet_path=packet_path,
                                readiness_path=readiness_path,
                                t_deadline=t_deadline,
                                teardown_margin_sec=policy.teardown_margin_sec,
                                expected_policy_sha256=policy_sha256,
                                expected_criteria_sha256=criteria_sha256,
                                expected_payload_sha256=payload_sha256,
                                mono_clock=mclock,
                                env=active_env,
                            )
                    else:
                        outcome = call_gemini_decision_provider(
                            api_key=api_key or "offline-test-key",
                            policy=policy,
                            questions=questions,
                            payload=outbound_payload,
                            t_deadline=t_deadline,
                            mono_clock=mclock,
                            httpx_client=httpx_client,
                            sdk_importer=sdk_importer,
                        )
                except Exception as exc:
                    outcome = ProviderCallOutcome(
                        status="DEGRADED_FALLBACK",
                        fallback_reason="timeout_or_network",
                        error_detail=type(exc).__name__,
                    )

        # Convert ProviderCallOutcome into canonical artifact record
        if outcome.status == "HTTP_200" and outcome.raw_text is not None:
            try:
                canonical_decisions = parse_and_validate_provider_response(outcome.raw_text)
                rec_action, rec_model, matched_row = route_semantic_decisions(
                    canonical_decisions, eligible_models, policy.thresholds
                )
                artifact = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="LIVE_EVALUATED",
                    decisions=canonical_decisions,
                    recommended_action=rec_action,
                    recommended_peer_model=rec_model,
                    matched_row=matched_row,
                    fallback_reason=None,
                    http_status=200,
                    error_detail=None,
                    evaluated_at_utc=utc_now_iso(clock()),
                )
            except ProviderResponseValidationError:
                artifact = _build_artifact_record(
                    identity=identity,
                    policy=policy,
                    status="INVALID_PROVIDER_RESPONSE",
                    decisions=None,
                    recommended_action=None,
                    recommended_peer_model=None,
                    matched_row=None,
                    fallback_reason="invalid_provider_response",
                    http_status=200,
                    error_detail="provider_response_validation_failed",
                    evaluated_at_utc=utc_now_iso(clock()),
                )
        else:
            final_status = (
                "INVALID_PROVIDER_RESPONSE"
                if outcome.status == "INVALID_PROVIDER_RESPONSE"
                else "DEGRADED_FALLBACK"
            )
            artifact = _build_artifact_record(
                identity=identity,
                policy=policy,
                status=final_status,
                decisions=None,
                recommended_action=None,
                recommended_peer_model=None,
                matched_row=None,
                fallback_reason=outcome.fallback_reason,
                http_status=outcome.http_status,
                error_detail="provider_call_degraded" if outcome.error_detail else None,
                evaluated_at_utc=utc_now_iso(clock()),
            )

        # Transient non-authoritative local states must NEVER permanently occupy the immutable canonical path,
        # but MUST record telemetry loss so the attempt is counted in the denominator.
        if outcome.fallback_reason in ("cooldown_active", "missing_api_key", "sdk_not_installed"):
            _record_loss(
                loss_reason=str(outcome.fallback_reason),
                r_root=root_task_id,
                r_task=task_id,
                r_ver=packet_version,
                r_ready_sha=readiness_sha256,
                r_pol_sha=policy_sha256,
            )
            return GateExecutionResult(
                artifact=artifact,
                artifact_path=None,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )

        # Sole supervisor atomic os.link publication (held under lease until published)
        try:
            if publish_writer is not None:
                won_publish, _tmp = publish_writer(final_path, artifact)
            else:
                won_publish, _tmp = atomic_link_publish(
                    final_path, artifact, post_commit_hook=post_commit_hook
                )
        except OSError:
            _record_loss(
                loss_reason="local_write_failed",
                r_root=root_task_id,
                r_task=task_id,
                r_ver=packet_version,
                r_ready_sha=readiness_sha256,
                r_pol_sha=policy_sha256,
            )
            return GateExecutionResult(
                artifact=artifact,
                artifact_path=None,
                loss_sink_unverified=loss_sink_unverified,
                telemetry_loss_recorded=telemetry_loss_recorded,
                stderr_warnings=tuple(warnings),
            )
    finally:
        if held_lease_token is not None:
            cooldown_mgr.release_call_slot(
                lease_owner_token=held_lease_token,
                cooldown_sec=outcome.cooldown_sec,
                reason=outcome.fallback_reason,
            )

    if won_publish:
        obs, obs_path = _maybe_emit_observation(
            res_path=final_path, replayed_flag=False, lost_race_flag=False
        )
        return GateExecutionResult(
            artifact=artifact,
            artifact_path=final_path,
            replayed=False,
            lost_publish_race=False,
            observation=obs,
            observation_path=obs_path,
            loss_sink_unverified=loss_sink_unverified,
            telemetry_loss_recorded=telemetry_loss_recorded,
            stderr_warnings=tuple(warnings),
        )

    # Concurrent initial-attempt race loser: validate winner without overwriting
    try:
        winner = json.loads(final_path.read_text(encoding="utf-8"))
    except Exception:
        winner = None
    valid_winner, win_err = validate_stored_semantic_artifact(winner, identity)
    if valid_winner and isinstance(winner, dict):
        obs, obs_path = _maybe_emit_observation(
            res_path=final_path, replayed_flag=True, lost_race_flag=True
        )
        return GateExecutionResult(
            artifact=winner,
            artifact_path=final_path,
            replayed=True,
            lost_publish_race=True,
            observation=obs,
            observation_path=obs_path,
            loss_sink_unverified=loss_sink_unverified,
            telemetry_loss_recorded=telemetry_loss_recorded,
            stderr_warnings=tuple(warnings),
        )

    _record_loss(
        loss_reason="artifact_collision_or_corrupt",
        r_root=root_task_id,
        r_task=task_id,
        r_ver=packet_version,
        r_ready_sha=readiness_sha256,
        r_pol_sha=policy_sha256,
    )
    corrupt_race_art = _build_artifact_record(
        identity=identity,
        policy=policy,
        status="DEGRADED_FALLBACK",
        decisions=None,
        recommended_action=None,
        recommended_peer_model=None,
        matched_row=None,
        fallback_reason="artifact_collision_or_corrupt",
        http_status=None,
        error_detail=win_err,
        evaluated_at_utc=utc_now_iso(clock()),
    )
    return GateExecutionResult(
        artifact=corrupt_race_art,
        artifact_path=None,
        loss_sink_unverified=loss_sink_unverified,
        telemetry_loss_recorded=telemetry_loss_recorded,
        stderr_warnings=tuple(warnings),
    )


def _execute_internal_worker(args: argparse.Namespace) -> int:
    """Internal subprocess worker entry point (never performs canonical publication)."""
    stage_out = Path(args.worker_stage_out)
    if os.environ.get(DISABLE_ENV_VAR, "").strip() == "1":
        stage_out.write_text(
            json.dumps({"status": "SKIPPED_DISABLED", "fallback_reason": "disabled"}),
            encoding="utf-8",
        )
        return 0
    repo_root = Path(args.repo_root).resolve()
    policy, pol_sha = load_model_policy(Path(args.policy_path))
    if policy.mode == "disabled":
        stage_out.write_text(
            json.dumps({"status": "SKIPPED_DISABLED", "fallback_reason": "disabled"}),
            encoding="utf-8",
        )
        return 0
    questions, crit_sha = load_rubric(Path(args.rubric_path))
    if crit_sha != FROZEN_RUBRIC_V1_SHA256:
        stage_out.write_text(
            json.dumps({"status": "DEGRADED_FALLBACK", "fallback_reason": "semantic_policy_invalid"}),
            encoding="utf-8",
        )
        return 0
    if args.synthetic_case_id:
        payload, _msha, payload_sha = load_verified_synthetic_case(
            repo_root, policy, str(args.synthetic_case_id)
        )
    elif policy.outbound_data_policy == "redacted_packet_allowed" and args.packet and args.readiness:
        api_key_worker = os.environ.get("GEMINI_API_KEY", "").strip()
        if not api_key_worker or not _check_paid_binding(
            state_dir=resolve_state_dir(),
            api_key=api_key_worker,
            expected_binding_id=policy.deployment_binding_id,
        ):
            stage_out.write_text(
                json.dumps({"status": "SKIPPED_EGRESS_POLICY", "fallback_reason": "missing_or_mismatched_paid_binding"}),
                encoding="utf-8",
            )
            return 0
        readiness_obj = json.loads(Path(args.readiness).read_text(encoding="utf-8"))
        packet_str = Path(args.packet).read_text(encoding="utf-8")
        payload, payload_sha = project_packet_for_gate(packet_str, readiness_obj)
    else:
        stage_out.write_text(
            json.dumps({"status": "SKIPPED_EGRESS_POLICY", "fallback_reason": "synthetic_only_egress_policy"}),
            encoding="utf-8",
        )
        return 0
    if (
        (args.expected_policy_sha256 and pol_sha != args.expected_policy_sha256)
        or (args.expected_criteria_sha256 and crit_sha != args.expected_criteria_sha256)
        or (args.expected_payload_sha256 and payload_sha != args.expected_payload_sha256)
    ):
        stage_out.write_text(
            json.dumps({"status": "DEGRADED_FALLBACK", "fallback_reason": "worker_identity_drift"}),
            encoding="utf-8",
        )
        return 0
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    child_budget = policy.provider_wall_deadline_sec
    if args.remaining_budget_sec is not None:
        child_budget = min(child_budget, float(args.remaining_budget_sec))
    t_deadline = time.monotonic() + child_budget
    outcome = call_gemini_decision_provider(
        api_key=api_key,
        policy=policy,
        questions=questions,
        payload=payload,
        t_deadline=t_deadline,
    )
    stage_out.write_text(
        json.dumps(
            {
                "status": outcome.status,
                "raw_text": outcome.raw_text,
                "fallback_reason": outcome.fallback_reason,
                "http_status": outcome.http_status,
                "cooldown_sec": outcome.cooldown_sec,
                "error_detail": outcome.error_detail,
            }
        ),
        encoding="utf-8",
    )
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Phase 1 (Synthetic-Only Shadow) Typed Probabilistic Semantic Gate."
    )
    parser.add_argument("--repo-root", default=".", help="Repository root directory.")
    parser.add_argument("--policy-path", default=None, help="Path to harness/model-policy.json.")
    parser.add_argument(
        "--rubric-path", default=None, help="Path to harness/semantic_gate_rubric_v1.json."
    )
    parser.add_argument(
        "--synthetic-case-id",
        default=None,
        help="Case ID from SHA-256 verified synthetic_smoke_manifest.json.",
    )
    parser.add_argument(
        "--packet",
        default=None,
        help="Real packet path (always returns SKIPPED_EGRESS_POLICY in synthetic_only mode).",
    )
    parser.add_argument(
        "--readiness",
        default=None,
        help="Optional readiness.json path for epoch identity/eligibility verification.",
    )
    parser.add_argument(
        "--input-class",
        choices=("real", "synthetic"),
        default="real",
        help="Advisory input class label (cannot bypass synthetic_only manifest provenance).",
    )
    parser.add_argument(
        "--post-launch",
        action="store_true",
        help="Mark invocation as post-launch observer (required for shadow_unseen cohort).",
    )
    parser.add_argument(
        "--observation-stage",
        choices=("post_launch", "preflight_approval_only"),
        default="post_launch",
        help="Observation stage; preflight_approval_only never emits shadow_unseen records.",
    )
    parser.add_argument("--dispatch-attempt-id", default=None, help="Unique attempt ID.")
    parser.add_argument("--worker-handle", default=None, help="Accepted swarm worker handle.")
    parser.add_argument("--selected-peer-model", default=None, help="Coordinator selected model.")
    parser.add_argument(
        "--post-tool-use-hook",
        action="store_true",
        help=(
            "Antigravity PostToolUse hook adapter: read JSON payload on stdin, spawn "
            "detached --post-launch observer for accepted swarm(action='add') SLP dispatches, "
            "and always output '{}' with exit code 0."
        ),
    )
    parser.add_argument("--_internal-worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker-stage-out", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--expected-policy-sha256", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--expected-criteria-sha256", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--expected-payload-sha256", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--remaining-budget-sec", type=float, default=None, help=argparse.SUPPRESS)
    return parser


_HOOK_PATH_TOKEN_RE = re.compile(
    r"""(?:[A-Za-z]:[\\/]|/)?[^\s"'`<>()\[\]{},;]+?(?:\.md|\.json)""",
    re.IGNORECASE,
)


def _sanitize_hook_id(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip("._-")
    if not cleaned:
        cleaned = uuid.uuid4().hex[:16]
    candidate = f"posthook-{cleaned}"[:128]
    if not SAFE_ID_RE.match(candidate):
        candidate = f"posthook-{uuid.uuid4().hex[:16]}"
    return candidate


def _resolve_hook_path(token: str, repo_root: Path) -> Path | None:
    cleaned = token.strip().strip("\"'`()[]{}.,;:")
    if not cleaned:
        return None
    norm = cleaned.replace("\\", "/")
    candidates: list[Path] = []
    raw_path = Path(cleaned)
    if raw_path.is_absolute():
        candidates.append(raw_path)
    else:
        candidates.append(repo_root / norm)
        repo_name_prefix = f"{repo_root.name}/"
        if norm.lower().startswith(repo_name_prefix.lower()):
            candidates.append(repo_root / norm[len(repo_name_prefix) :])
    resolved_root = repo_root.resolve()
    for cand in candidates:
        try:
            resolved = cand.resolve(strict=True)
            resolved.relative_to(resolved_root)
        except (OSError, ValueError):
            continue
        if resolved.is_file():
            return resolved
    return None


def _is_under_harness_runs(path: Path, repo_root: Path) -> bool:
    try:
        rel = path.resolve().relative_to(repo_root.resolve()).as_posix().lower()
    except ValueError:
        return False
    return rel.startswith("harness/runs/")


def _extract_packet_and_readiness_from_brief(
    brief: str,
    repo_root: Path,
) -> tuple[Path | None, Path | None]:
    tokens = _HOOK_PATH_TOKEN_RE.findall(brief)
    packet_candidates: list[Path] = []
    readiness_candidates: list[Path] = []
    seen: set[Path] = set()
    for tok in tokens:
        resolved = _resolve_hook_path(tok, repo_root)
        if resolved is None or resolved in seen or not _is_under_harness_runs(resolved, repo_root):
            continue
        seen.add(resolved)
        lower_name = resolved.name.lower()
        if lower_name.endswith(".md") and "packet" in lower_name:
            packet_candidates.append(resolved)
        elif lower_name.endswith(".json") and "readiness" in lower_name:
            readiness_candidates.append(resolved)

    packet_path = packet_candidates[0] if packet_candidates else None
    if packet_path is None:
        return (None, None)

    try:
        packet_sha = sha256_file(packet_path)
    except OSError:
        return (None, None)

    search_pool: list[Path] = list(readiness_candidates)
    try:
        sibling_readiness = sorted(
            packet_path.parent.glob("readiness*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
    except OSError:
        sibling_readiness = []
    for p in sibling_readiness:
        if p.is_file() and p not in search_pool:
            search_pool.append(p)

    best_ready_match: Path | None = None
    best_sha_match: Path | None = None
    for cand in search_pool:
        try:
            data = json.loads(cand.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict):
            continue
        if data.get("packet_sha256") == packet_sha:
            if data.get("status") in {"VALID", "READY"} and best_ready_match is None:
                best_ready_match = cand
                break
            if best_sha_match is None:
                best_sha_match = cand

    chosen_readiness = best_ready_match or best_sha_match or (search_pool[0] if search_pool else None)
    return (packet_path, chosen_readiness)


def _spawn_detached_observer(cmd: list[str], cwd: Path) -> None:
    kwargs: dict[str, Any] = {
        "cwd": str(cwd),
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
    }
    if os.name == "nt":
        detached = getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
        new_group = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
        no_window = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        kwargs["creationflags"] = detached | new_group | no_window
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen(cmd, **kwargs)


def handle_post_tool_use_hook(
    payload: Any,
    *,
    repo_root: Path,
    spawn_fn: Callable[[list[str], Path], None] | None = None,
) -> list[str] | None:
    """Parse an Antigravity PostToolUse payload and spawn detached G0.5b observer if applicable.

    Returns the spawned command argv when triggered, or None when skipped.
    Never raises on malformed payloads or spawn failures (non-gating fail-open).
    """
    if os.environ.get(DISABLE_ENV_VAR, "").strip().lower() in {"1", "true", "yes", "on"}:
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("error"):
        return None

    tool_call = payload.get("toolCall")
    if not isinstance(tool_call, dict):
        return None
    if str(tool_call.get("name", "")).strip().lower() != "swarm":
        return None

    args = tool_call.get("args")
    if not isinstance(args, dict):
        return None
    if str(args.get("action", "")).strip().lower() != "add":
        return None

    worker_handle = str(args.get("name") or "").strip()
    brief = str(args.get("brief") or "").strip()
    if not worker_handle or not brief:
        return None

    packet_path, readiness_path = _extract_packet_and_readiness_from_brief(brief, repo_root)
    if packet_path is None or readiness_path is None:
        return None

    selected_peer_model = str(args.get("model") or "").strip()
    if not selected_peer_model:
        try:
            readiness_obj = json.loads(readiness_path.read_text(encoding="utf-8"))
            eligible = readiness_obj.get("eligible_peer_models")
            if isinstance(eligible, list) and len(eligible) == 1 and isinstance(eligible[0], str):
                selected_peer_model = eligible[0].strip()
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            selected_peer_model = ""
    if not selected_peer_model:
        return None

    raw_call_id = str(tool_call.get("id") or "").strip()
    if raw_call_id:
        attempt_id = _sanitize_hook_id(raw_call_id)
    else:
        conv_id = str(payload.get("conversationId") or "conv")[:8]
        step_idx = payload.get("stepIdx", 0)
        attempt_id = _sanitize_hook_id(f"{conv_id}-s{step_idx}-{worker_handle}")

    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--repo-root",
        str(repo_root.resolve()),
        "--packet",
        str(packet_path),
        "--readiness",
        str(readiness_path),
        "--post-launch",
        "--dispatch-attempt-id",
        attempt_id,
        "--worker-handle",
        worker_handle,
        "--selected-peer-model",
        selected_peer_model,
    ]
    launcher = spawn_fn or _spawn_detached_observer
    try:
        launcher(cmd, repo_root.resolve())
    except OSError:
        return None
    return cmd


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args._internal_worker:
        return _execute_internal_worker(args)
    if args.post_tool_use_hook:
        repo_root = Path(args.repo_root).resolve()
        try:
            raw_stdin = sys.stdin.read()
            payload = json.loads(raw_stdin) if raw_stdin.strip() else {}
        except Exception:
            payload = {}
        try:
            handle_post_tool_use_hook(payload, repo_root=repo_root)
        except Exception:
            pass
        print("{}")
        return 0

    repo_root = Path(args.repo_root).resolve()
    result = run_semantic_gate(
        repo_root=repo_root,
        policy_path=Path(args.policy_path) if args.policy_path else None,
        rubric_path=Path(args.rubric_path) if args.rubric_path else None,
        synthetic_case_id=args.synthetic_case_id,
        packet_path=Path(args.packet) if args.packet else None,
        readiness_path=Path(args.readiness) if args.readiness else None,
        input_class=args.input_class,
        post_launch=bool(args.post_launch),
        observation_stage=args.observation_stage,
        dispatch_attempt_id=args.dispatch_attempt_id,
        worker_handle=args.worker_handle,
        selected_peer_model=args.selected_peer_model,
        use_subprocess_worker=True,
    )
    summary = {
        "status": result.artifact.get("status"),
        "artifact_path": str(result.artifact_path) if result.artifact_path else None,
        "observation_path": str(result.observation_path) if result.observation_path else None,
        "replayed": result.replayed,
        "lost_publish_race": result.lost_publish_race,
        "loss_sink_unverified": result.loss_sink_unverified,
    }
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
