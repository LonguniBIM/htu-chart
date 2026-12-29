"""Independent 2-pass Codex Room Lead Review and finding consolidator.

Runs two isolated read-only review passes on an immutable commit SHA:
  Pass 1: Correctness, spec adherence, concurrency, and test strength.
  Pass 2: Security, Prop Firm Read-Only, F01-F08 & R01-R06 reliability.

Prioritizes Codex CLI (`codex exec -s read-only`), with optional fallback to
Antigravity CLI (`agy --mode plan --sandbox --model claude-opus-5-5-medium`)
when Codex CLI quota is exhausted or unavailable (`--backend auto`).

Enforces test-required.md §7: no stale-SHA approval, no majority-vote
dismissal (any blocking finding from either pass keeps status OPEN).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import inspect
import json
import math
import os
import queue
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

try:
    from harness.scripts import red_proof_verifier, task_runner
    from harness.scripts.codex_room_sync import (
        EXPECTED_REVIEW_MODEL,
        ReviewerRoutePlan,
        RouteSpec,
        compute_route_plan_wall_budget_sec,
        extract_route_execution_settings as extract_route_execution_settings,
        is_excluded_model,
        load_model_policy,
        resolve_quota_pool as resolve_quota_pool,
        resolve_reviewer_route_plan,
        validate_all_route_settings as validate_all_route_settings,
        verify_role,
    )
    from harness.scripts.schema_utils import (
        cleanup_readonly_tree,
        close_job_handle,
        compute_tree_sha256,
        get_process_identity,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_int,
        materialize_frozen_tree,
        resolve_git_toplevel,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
        validate_instance_against_schema,
    )
except ImportError:
    import red_proof_verifier
    import task_runner
    from codex_room_sync import (
        EXPECTED_REVIEW_MODEL,
        ReviewerRoutePlan,
        RouteSpec,
        compute_route_plan_wall_budget_sec,
        extract_route_execution_settings as extract_route_execution_settings,
        is_excluded_model,
        load_model_policy,
        resolve_quota_pool as resolve_quota_pool,
        resolve_reviewer_route_plan,
        validate_all_route_settings as validate_all_route_settings,
        verify_role,
    )
    from schema_utils import (
        cleanup_readonly_tree,
        close_job_handle,
        compute_tree_sha256,
        get_process_identity,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_int,
        materialize_frozen_tree,
        resolve_git_toplevel,
        run_managed_cmd,
        spawn_managed_process,
        terminate_process_tree,
        validate_instance_against_schema,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]
CODEX_ROOM_DIR = REPO_ROOT / "harness" / "codex-room"
SCHEMA_PATH = CODEX_ROOM_DIR / "schemas" / "review-output.schema.json"
PROMPTS_DIR = CODEX_ROOM_DIR / "prompts"

DEFAULT_AGY_FALLBACK_MODEL = "claude-opus-5-5-medium"
AGY_INLINE_PROMPT_CHAR_LIMIT = 16000
DEFAULT_PASS_TIMEOUT_SEC = 1800.0
DEFAULT_CODEX_IDLE_TIMEOUT_SEC = 270.0
DEFAULT_AGY_IDLE_TIMEOUT_SEC = 630.0

OUTCOME_AUTH_ERROR = "AUTH_ERROR"
OUTCOME_CONFIRMED_QUOTA = "CONFIRMED_QUOTA_EXHAUSTED"
OUTCOME_TRANSIENT = "TRANSIENT_RATE_OR_TRANSPORT"
OUTCOME_SCHEMA_OR_POLICY = "SCHEMA_OR_SHA_OR_POLICY_ERROR"

PASS_LENS_MAP: dict[str, str] = {
    "pass1": "correctness_and_tests",
    "pass2": "security_and_invariants",
}
PROVENANCE_TUPLE_KEYS: tuple[str, ...] = (
    "candidate_sha",
    "base_sha",
    "packet_sha256",
    "policy_sha256",
    "schema_sha256",
    "lens",
    "frozen_tree_sha256",
)

CODEX_AUTH_RE = re.compile(
    r"(?:\b401\b|\bunauthorized\b|token_revoked|invalidated oauth token"
    r"|refresh token was revoked|invalid_api_key|authentication failed"
    r"|not logged in|authentication required|api_key_not_supported)",
    re.IGNORECASE,
)
CODEX_QUOTA_MARKERS: tuple[str, ...] = (
    "usage_limit_reached",
    "insufficient_quota",
    "hit your usage limit",
    "exceeded your current quota",
    "credit balance",
    "billing_hard_limit_reached",
)
CODEX_TRANSIENT_RE = re.compile(
    r"(?:rate_limit_exceeded|request timed out|connection reset"
    r"|\b502\b|\b503\b|\b504\b|\b429\b)",
    re.IGNORECASE,
)
AGY_AUTH_TEXT_MARKERS: tuple[str, ...] = (
    "unauthenticated",
    "not logged in",
    "sign in",
)
AGY_QUOTA_TEXT_MARKERS: tuple[str, ...] = (
    "individual quota reached",
    "quota exhausted",
    "quota reached",
    "resource_exhausted",
)
AGY_TRANSIENT_RE = re.compile(
    r"(?:\b502\b|\b503\b|\b504\b|deadline_exceeded|\bunavailable\b"
    r"|connection reset|request timed out)",
    re.IGNORECASE,
)
RETRY_AFTER_RE = re.compile(
    r"retry[-_\s]?after(?:\s*[:=]\s*|\s+)(\d+(?:\.\d+)?)\s*s?",
    re.IGNORECASE,
)

_PASS_EXEC_META_LOCK = threading.Lock()
_PASS_EXEC_META: dict[tuple[str, str], tuple[int, str | None]] = {}


@dataclass(frozen=True)
class PassFailure:
    """Typed classification for a failed review pass."""

    category: str
    reason: str
    retry_after_sec: float | None = None


@dataclass
class PassState:
    """Mutable per-pass state tracked across retries, fallbacks, and resume."""

    pass_name: str
    lens: str
    payload: dict[str, Any] | None = None
    backend: str | None = None
    model: str | None = None
    reused: bool = False
    is_complete: bool = False


SEVERITY_RANK = {
    "critical": 4,
    "high": 3,
    "medium": 2,
    "low": 1,
    "info": 0,
}
BLOCKING_SEVERITIES = frozenset({"critical", "high", "medium"})

HEX_SHA40_RE = re.compile(r"^[0-9a-f]{40}$", re.IGNORECASE)
ATTEMPT_DIR_SHA_SUFFIX_RE = re.compile(r"(?:^|-)([0-9a-f]{12}|[0-9a-f]{40})$", re.IGNORECASE)
DIFF_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
PRIOR_G4_ROUND_EVENTS = frozenset(
    {
        "G4_PASSED",
        "G4_CHANGES_REQUESTED",
        "G4_BUDGET_PAUSED",
        "G4_RESERVATION_RECLAIMED",
    }
)
NON_COMPLETED_G4_EVENTS = frozenset({"G4_INVOCATION_RESERVED"})
NEARBY_LINE_TOLERANCE = 3
SEC001_PROP_FIRM_RE = re.compile(
    r"(?:\bsec-?001\b|/api/order\b|/api/position\b|/hubs/user\b|"
    r"\b(?:place|modify|cancel)_?order\b|\bclose_?position\b|"
    r"\border[\s_-]*(?:placement|execution|mutation|submission)\b)",
    re.IGNORECASE,
)
SEC002_CODE_RE = re.compile(
    r"(?:\bsec-?002\b|\bzero[-_\s]?secret[-_\s]?in[-_\s]?browser\b|"
    r"\b(?:topstepx_api_key|telegram_bot_token|topstepx_username)\b)",
    re.IGNORECASE,
)
SEC002_SECRET_NOUN_RE = re.compile(
    r"(?:\bsecrets?\b|\bcredentials?\b|\bapi[-_\s]?keys?\b|\bbot[-_\s]?tokens?\b|"
    r"\bauth[-_\s]?tokens?\b|\baccess[-_\s]?tokens?\b|\bbearer[-_\s]?tokens?\b|"
    r"\brefresh[-_\s]?tokens?\b|\bsession[-_\s]?tokens?\b|\bjwts?\b|"
    r"\bpasswords?\b|\btokens?\b)",
    re.IGNORECASE,
)
SEC002_CSRF_TOKEN_RE = re.compile(
    r"\b(?:x[-_])?(?:anti[-_])?csrf[-_\s]?tokens?\b",
    re.IGNORECASE,
)
SEC002_EXPOSURE_CONTEXT_RE = re.compile(
    r"(?:\bbrowser\b|\bfrontend\b|\bclient\b|\blocalstorage\b|\bsessionstorage\b|"
    r"\bhtml\b|\bbundle\b|\blogs?\b|\bunredacted\b|\bresponses?\b|/api/status\b|"
    r"\bexpos(?:e|ed|ing|ure)\b|\bleak(?:s|ed|ing)?\b|\bplaintext\b)",
    re.IGNORECASE,
)


def validate_strict_json_schema(schema: Any, path: str = "$") -> list[str]:
    """Verify JSON Schema satisfies OpenAI Structured Outputs strict constraints."""
    errors: list[str] = []
    if not isinstance(schema, dict):
        return [f"{path}: schema must be an object"]
    schema_type = schema.get("type")
    is_obj = schema_type == "object" or (isinstance(schema_type, list) and "object" in schema_type)
    is_arr = schema_type == "array" or (isinstance(schema_type, list) and "array" in schema_type)
    if is_obj:
        if schema.get("additionalProperties") is not False:
            errors.append(f"{path}: additionalProperties must be false")
        props = schema.get("properties", {})
        req = schema.get("required", [])
        if not isinstance(props, dict) or not isinstance(req, list):
            errors.append(f"{path}: properties must be object and required must be array")
        else:
            missing_req = [k for k in props if k not in req]
            if missing_req:
                errors.append(f"{path}: missing required keys {missing_req}")
            for k, sub in props.items():
                errors.extend(validate_strict_json_schema(sub, f"{path}.properties.{k}"))
    if is_arr:
        if "items" not in schema:
            errors.append(f"{path}: array schema missing items")
        else:
            errors.extend(validate_strict_json_schema(schema["items"], f"{path}.items"))
    return errors


def resolve_codex_command() -> list[str]:
    """Resolve Codex CLI executable safely across Windows (.cmd/.exe/.ps1) and POSIX."""
    for candidate in ("codex.cmd", "codex.exe", "codex"):
        found = shutil.which(candidate)
        if found:
            if found.lower().endswith(".ps1"):
                return ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", found]
            return [found]
    ps1 = shutil.which("codex.ps1")
    if ps1:
        return ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ps1]
    raise FileNotFoundError("Codex CLI (`codex`) not found on PATH.")


def resolve_agy_command() -> list[str]:
    """Resolve Antigravity CLI (`agy`) executable safely across Windows and POSIX."""
    for candidate in ("agy.exe", "agy.cmd", "agy"):
        found = shutil.which(candidate)
        if found:
            return [found]
    raise FileNotFoundError("Antigravity CLI (`agy`) not found on PATH.")


def _norm_provider_text(text: str) -> str:
    return text.replace("\u2019", "'").replace("\u2018", "'").lower()


def _parse_retry_after_value(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if val >= 0 else None
    if isinstance(val, str):
        try:
            parsed = float(val.strip())
            return parsed if parsed >= 0 else None
        except ValueError:
            return None
    return None


def _extract_retry_after_from_text(text: str) -> float | None:
    match = RETRY_AFTER_RE.search(text)
    if not match:
        return None
    return _parse_retry_after_value(match.group(1))


def _non_watchdog_stderr(stderr_text: str) -> str:
    lines = [
        ln
        for ln in stderr_text.splitlines()
        if not ln.lstrip().startswith("[codex_room_review]")
    ]
    return "\n".join(lines)


def _extract_codex_error_events(raw_jsonl_text: str) -> list[tuple[str, float | None]]:
    """Extract only `error` and `turn.failed` Codex JSONL events (never tool outputs)."""
    events: list[tuple[str, float | None]] = []
    for line in raw_jsonl_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict) or ev.get("type") not in {"error", "turn.failed"}:
            continue
        parts: list[str] = []
        retry_after: float | None = None
        for key in ("message", "code", "type"):
            val = ev.get(key)
            if isinstance(val, str) and val.strip():
                parts.append(val.strip())
        err_obj = ev.get("error")
        if isinstance(err_obj, dict):
            for key in ("message", "code", "type"):
                val = err_obj.get(key)
                if isinstance(val, str) and val.strip():
                    parts.append(val.strip())
            retry_after = _parse_retry_after_value(
                err_obj.get("retry_after_sec")
                or err_obj.get("retry_after")
                or err_obj.get("retryAfterSec")
            )
        elif isinstance(err_obj, str) and err_obj.strip():
            parts.append(err_obj.strip())
        if retry_after is None:
            retry_after = _parse_retry_after_value(
                ev.get("retry_after_sec") or ev.get("retry_after")
            )
        joined = " ".join(parts).strip()
        if joined:
            events.append((joined, retry_after))
    return events


def classify_codex_failure(
    out_dir: Path,
    pass_name: str,
    *,
    returncode: int = 1,
    termination_reason: str | None = None,
    pass_payload: dict[str, Any] | None = None,
    validation_errors: list[str] | None = None,
) -> PassFailure:
    """Classify a failed Codex pass into AUTH, QUOTA, TRANSIENT, or SCHEMA/POLICY."""
    if pass_payload is not None and validation_errors:
        return PassFailure(
            OUTCOME_SCHEMA_OR_POLICY,
            f"{pass_name}: validation error ({'; '.join(validation_errors)})",
        )

    raw_path = out_dir / f"{pass_name}.raw.jsonl"
    stderr_path = out_dir / f"{pass_name}.stderr.log"
    raw_text = raw_path.read_text(encoding="utf-8", errors="replace") if raw_path.is_file() else ""
    stderr_text = (
        stderr_path.read_text(encoding="utf-8", errors="replace") if stderr_path.is_file() else ""
    )

    if "raw_log_write_failed" in (termination_reason or "") or (
        "[codex_room_review]" in stderr_text and "raw_log_write_failed" in stderr_text
    ):
        return PassFailure(
            OUTCOME_SCHEMA_OR_POLICY,
            f"{pass_name}: raw_log_write_failed",
        )

    sources: list[tuple[str, str, float | None]] = []
    for ev_text, ev_retry in _extract_codex_error_events(raw_text):
        sources.append((f"{pass_name}.raw.jsonl", ev_text, ev_retry))
    stderr_provider = _non_watchdog_stderr(stderr_text)
    if stderr_provider.strip():
        sources.append(
            (
                f"{pass_name}.stderr.log",
                stderr_provider,
                _extract_retry_after_from_text(stderr_provider),
            )
        )

    for src_name, text, _ in sources:
        norm = _norm_provider_text(text)
        m_auth = CODEX_AUTH_RE.search(norm)
        if m_auth:
            return PassFailure(
                OUTCOME_AUTH_ERROR,
                f"codex_auth_error ({src_name}: matched '{m_auth.group(0)}')",
            )

    for src_name, text, _ in sources:
        norm = _norm_provider_text(text)
        for marker in CODEX_QUOTA_MARKERS:
            if marker in norm:
                return PassFailure(
                    OUTCOME_CONFIRMED_QUOTA,
                    f"codex_quota_exhausted ({src_name}: matched '{marker}')",
                )

    has_watchdog = termination_reason is not None or (
        "[codex_room_review]" in stderr_text and "terminated:" in stderr_text
    )
    if has_watchdog:
        return PassFailure(
            OUTCOME_SCHEMA_OR_POLICY,
            f"{pass_name}: watchdog timeout",
        )

    for src_name, text, ev_retry in sources:
        norm = _norm_provider_text(text)
        m_tr = CODEX_TRANSIENT_RE.search(norm)
        if m_tr:
            retry_sec = ev_retry if ev_retry is not None else _extract_retry_after_from_text(norm)
            return PassFailure(
                OUTCOME_TRANSIENT,
                f"codex_transient_error ({src_name}: matched '{m_tr.group(0)}')",
                retry_after_sec=retry_sec,
            )

    return PassFailure(
        OUTCOME_SCHEMA_OR_POLICY,
        f"{pass_name}: non-quota codex failure (rc={returncode})",
    )


def _extract_agy_error_objects(stderr_text: str) -> list[dict[str, Any]]:
    objs: list[dict[str, Any]] = []
    decoder = json.JSONDecoder()
    idx = 0
    marker = "AGY_ERROR:"
    while True:
        pos = stderr_text.find(marker, idx)
        if pos == -1:
            break
        brace = stderr_text.find("{", pos + len(marker))
        if brace == -1:
            idx = pos + len(marker)
            continue
        try:
            obj, end_idx = decoder.raw_decode(stderr_text, brace)
            if isinstance(obj, dict):
                objs.append(obj)
            idx = end_idx
        except json.JSONDecodeError:
            idx = brace + 1
    return objs


def _extract_agy_result_errors(raw_jsonl_text: str) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for line in raw_jsonl_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        if ev.get("event") == "result" and isinstance(ev.get("result"), dict):
            res = ev["result"]
            if str(res.get("status", "")).upper() == "ERROR":
                results.append(res)
    return results


def _scan_raw_usage_anomalies(raw_text: str, *, reject_positive: bool) -> bool:
    """Detect malformed token values (and optionally >0 counts) across JSONL usage dicts."""
    return task_runner.scan_raw_usage_anomalies(raw_text, reject_positive=reject_positive)


def _agy_raw_has_nonzero_or_bad_usage(raw_text: str) -> bool:
    """Return True if raw AGY JSONL records any >0 token count or malformed token value."""
    return task_runner.scan_raw_usage_anomalies(raw_text, reject_positive=True)


def _raw_log_has_malformed_usage(raw_path: Path) -> bool:
    """Return True if raw JSONL contains non-None non-int or negative token values."""
    return task_runner.raw_log_has_malformed_usage(raw_path)


def classify_agy_failure(
    out_dir: Path,
    pass_name: str,
    *,
    returncode: int = 1,
    termination_reason: str | None = None,
    pass_payload: dict[str, Any] | None = None,
    validation_errors: list[str] | None = None,
) -> PassFailure:
    """Classify a failed AGY pass into AUTH, QUOTA, TRANSIENT, or SCHEMA/POLICY."""
    if pass_payload is not None and validation_errors:
        return PassFailure(
            OUTCOME_SCHEMA_OR_POLICY,
            f"{pass_name}: validation error ({'; '.join(validation_errors)})",
        )

    raw_path = out_dir / f"{pass_name}.raw.jsonl"
    stderr_path = out_dir / f"{pass_name}.stderr.log"
    raw_text = raw_path.read_text(encoding="utf-8", errors="replace") if raw_path.is_file() else ""
    stderr_text = (
        stderr_path.read_text(encoding="utf-8", errors="replace") if stderr_path.is_file() else ""
    )
    if "raw_log_write_failed" in (termination_reason or "") or (
        "[codex_room_review]" in stderr_text and "raw_log_write_failed" in stderr_text
    ):
        return PassFailure(
            OUTCOME_SCHEMA_OR_POLICY,
            f"{pass_name}: raw_log_write_failed",
        )
    stderr_provider = _non_watchdog_stderr(stderr_text)
    agy_errors = _extract_agy_error_objects(stderr_provider)
    result_errors = _extract_agy_result_errors(raw_text)

    for obj in agy_errors:
        code = obj.get("error_code")
        status = str(obj.get("status", "")).upper()
        if code in {401, 403} or status == "UNAUTHENTICATED":
            return PassFailure(
                OUTCOME_AUTH_ERROR,
                f"agy_auth_error ({pass_name}.stderr.log: code={code} status={status})",
            )

    for res in result_errors:
        code = res.get("error_code")
        err_blob = _norm_provider_text(
            " ".join(str(res.get(k, "")) for k in ("error", "message", "short_error", "detail"))
        )
        if code in {401, 403} or any(m in err_blob for m in AGY_AUTH_TEXT_MARKERS):
            return PassFailure(
                OUTCOME_AUTH_ERROR,
                f"agy_auth_error ({pass_name}.raw.jsonl: {err_blob[:120]})",
            )

    for obj in agy_errors:
        code = obj.get("error_code")
        status = str(obj.get("status", "")).upper()
        short_err = _norm_provider_text(
            str(obj.get("short_error") or obj.get("message") or obj.get("error") or "")
        )
        if status == "RESOURCE_EXHAUSTED" or (
            code == 429 and ("quota" in short_err or "limit" in short_err)
        ):
            return PassFailure(
                OUTCOME_CONFIRMED_QUOTA,
                f"agy_quota_exhausted ({pass_name}.stderr.log: status={status} code={code})",
            )

    for res in result_errors:
        err_blob = _norm_provider_text(
            " ".join(str(res.get(k, "")) for k in ("error", "message", "short_error"))
        )
        for marker in AGY_QUOTA_TEXT_MARKERS:
            if marker in err_blob:
                return PassFailure(
                    OUTCOME_CONFIRMED_QUOTA,
                    f"agy_quota_exhausted ({pass_name}.raw.jsonl: matched '{marker}')",
                )

    has_watchdog = termination_reason is not None or (
        "[codex_room_review]" in stderr_text and "terminated:" in stderr_text
    )
    if has_watchdog:
        return PassFailure(OUTCOME_SCHEMA_OR_POLICY, f"{pass_name}: watchdog timeout")

    bad_or_nonzero = _agy_raw_has_nonzero_or_bad_usage(raw_text)
    _, _, r_in, r_cache, r_out, r_think, _ = task_runner.extract_agy_cumulative_usage_v2(
        raw_path
    )
    zero_raw_tokens = (r_in + r_cache + r_out + r_think) == 0 and not bad_or_nonzero
    stderr_norm = _norm_provider_text(stderr_provider)

    for res in result_errors:
        usage = res.get("usage") if isinstance(res.get("usage"), dict) else {}
        total_tokens = usage.get("total_tokens")
        err_blob = _norm_provider_text(
            " ".join(str(res.get(k, "")) for k in ("error", "message", "short_error"))
        )
        retry_sec = _parse_retry_after_value(
            res.get("retry_after_sec") or res.get("retry_after")
        ) or _extract_retry_after_from_text(err_blob)
        if (
            is_strict_int(total_tokens)
            and total_tokens == 0
            and zero_raw_tokens
            and (
                "failed to start conversation" in err_blob
                or "empty conversation id" in err_blob
            )
        ):
            return PassFailure(
                OUTCOME_TRANSIENT,
                f"agy_transient_startup ({pass_name}.raw.jsonl: 0-token startup race)",
                retry_after_sec=retry_sec,
            )
        if AGY_TRANSIENT_RE.search(err_blob):
            return PassFailure(
                OUTCOME_TRANSIENT,
                f"agy_transient_error ({pass_name}.raw.jsonl: {err_blob[:120]})",
                retry_after_sec=retry_sec,
            )

    for obj in agy_errors:
        code = obj.get("error_code")
        status = str(obj.get("status", "")).upper()
        short_err = _norm_provider_text(
            str(obj.get("short_error") or obj.get("message") or obj.get("error") or "")
        )
        retry_sec = _parse_retry_after_value(
            obj.get("retry_after_sec") or obj.get("retry_after") or obj.get("retryAfterSec")
        ) or _extract_retry_after_from_text(short_err)
        if (
            not result_errors
            and zero_raw_tokens
            and (
                "failed to start conversation" in short_err
                or "empty conversation id" in short_err
            )
        ):
            return PassFailure(
                OUTCOME_TRANSIENT,
                f"agy_transient_startup ({pass_name}.stderr.log: 0-token startup race)",
                retry_after_sec=retry_sec,
            )
        if (
            code in {429, 502, 503, 504}
            or status in {"UNAVAILABLE", "DEADLINE_EXCEEDED"}
            or AGY_TRANSIENT_RE.search(short_err)
        ):
            return PassFailure(
                OUTCOME_TRANSIENT,
                f"agy_transient_error ({pass_name}.stderr.log: status={status} code={code})",
                retry_after_sec=retry_sec,
            )

    if (
        not result_errors
        and zero_raw_tokens
        and (
            "failed to start conversation" in stderr_norm
            or "empty conversation id" in stderr_norm
        )
    ):
        return PassFailure(
            OUTCOME_TRANSIENT,
            f"agy_transient_startup ({pass_name}.stderr.log: 0-token startup race)",
            retry_after_sec=_extract_retry_after_from_text(stderr_provider),
        )

    if AGY_TRANSIENT_RE.search(stderr_provider):
        return PassFailure(
            OUTCOME_TRANSIENT,
            f"agy_transient_error ({pass_name}.stderr.log)",
            retry_after_sec=_extract_retry_after_from_text(stderr_provider),
        )

    return PassFailure(
        OUTCOME_SCHEMA_OR_POLICY,
        f"{pass_name}: non-quota agy failure (rc={returncode})",
    )


def _detect_codex_quota_error(
    out_dir: Path, pass_names: tuple[str, ...] = ("pass1", "pass2")
) -> str | None:
    """Return confirmed quota exhaustion reason from Codex pass logs, if any."""
    for pass_name in pass_names:
        classification = classify_codex_failure(out_dir, pass_name)
        if classification.category == OUTCOME_CONFIRMED_QUOTA:
            return classification.reason
    return None


def extract_qualified_routes(
    policy: dict[str, Any] | None,
    excluded_prefixes: tuple[str, ...],
) -> tuple[list[str], str | None]:
    """Read and validate `roles.independent_reviewer_fallbacks.qualified_routes`."""
    if not isinstance(policy, dict):
        return [], None
    roles = policy.get("roles")
    if not isinstance(roles, dict):
        return [], None
    fb = roles.get("independent_reviewer_fallbacks")
    if not isinstance(fb, dict):
        return [], None
    raw_routes = fb.get("qualified_routes", [])
    if not isinstance(raw_routes, list):
        return [], "model-policy.json qualified_routes must be a list."
    routes: list[str] = []
    for item in raw_routes:
        model_val = item.get("model") if isinstance(item, dict) else item
        if not isinstance(model_val, str) or not model_val.strip():
            return [], f"Invalid entry in qualified_routes: {item!r}"
        clean = model_val.strip()
        if is_excluded_model(clean, excluded_prefixes):
            return [], f"Excluded model {clean!r} in qualified_routes (MOD-001)."
        routes.append(clean)
    return routes, None


def extract_max_transient_retries(policy: dict[str, Any] | None) -> int:
    """Read `circuit_breakers.max_transient_retries_per_provider_pass` (default 1)."""
    if not isinstance(policy, dict):
        return 1
    breakers = policy.get("circuit_breakers")
    if not isinstance(breakers, dict):
        return 1
    val = breakers.get("max_transient_retries_per_provider_pass", 1)
    if is_strict_int(val) and val >= 0:
        return int(val)
    return 1


def compute_review_contract_sha256(
    backend: str,
    *,
    review_script_sha256: str,
    prompt_sha256: str,
    codex_launch_sha256: str | None = None,
    codex_net_gate_sha256: str | None = None,
    codex_box_sha256: str | None = None,
    lock_profile_sha256: str | None = None,
) -> str:
    """Return per-pass review_contract_sha256 for reuse qualification (Spec 3.7)."""
    doc: dict[str, Any] = {
        "backend": backend,
        "review_script_sha256": review_script_sha256,
        "prompt_sha256": prompt_sha256,
    }
    if backend == "codex":
        doc["codex_launch_sha256"] = codex_launch_sha256 or ""
        doc["codex_net_gate_sha256"] = codex_net_gate_sha256 or ""
        doc["codex_box_sha256"] = codex_box_sha256 or ""
        doc["lock_profile_sha256"] = lock_profile_sha256 or ""
    canonical = json.dumps(doc, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_execution_contract_sha256(
    backend: str,
    model: str | None,
    parallel_passes: bool,
    launch_stagger_sec: float,
    quota_pool: str,
    max_transient_retries: int,
    review_script_sha256: str,
    sync_script_sha256: str,
    pass1_prompt_sha256: str,
    pass2_prompt_sha256: str,
    schema_sha256: str,
    *,
    codex_launch_sha256: str | None = None,
    codex_net_gate_sha256: str | None = None,
    codex_box_sha256: str | None = None,
    lock_profile_sha256: str | None = None,
) -> str:
    """Return SHA-256 hex digest of canonical JSON describing the review execution contract."""
    contract: dict[str, Any] = {
        "backend": backend,
        "model": model,
        "parallel_passes": bool(parallel_passes),
        "launch_stagger_sec": float(launch_stagger_sec),
        "quota_pool": quota_pool,
        "max_transient_retries": int(max_transient_retries),
        "review_script_sha256": review_script_sha256,
        "sync_script_sha256": sync_script_sha256,
        "pass1_prompt_sha256": pass1_prompt_sha256,
        "pass2_prompt_sha256": pass2_prompt_sha256,
        "schema_sha256": schema_sha256,
    }
    if codex_launch_sha256 is not None:
        contract["codex_launch_sha256"] = codex_launch_sha256
    if codex_net_gate_sha256 is not None:
        contract["codex_net_gate_sha256"] = codex_net_gate_sha256
    if codex_box_sha256 is not None:
        contract["codex_box_sha256"] = codex_box_sha256
    if lock_profile_sha256 is not None:
        contract["lock_profile_sha256"] = lock_profile_sha256
    canonical = json.dumps(contract, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _extract_pass_raw_metadata(raw_path: Path) -> tuple[str | None, str | None]:
    """Extract (wire_model, conversation_id) observed in a pass raw JSONL file."""
    if not raw_path.is_file():
        return None, None
    wire_model: str | None = None
    conv_id: str | None = None
    for line in raw_path.read_text(encoding="utf-8", errors="replace").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        init_obj = ev.get("init") if isinstance(ev.get("init"), dict) else None
        res_obj = ev.get("result") if isinstance(ev.get("result"), dict) else None
        if wire_model is None:
            for cand in (
                init_obj.get("model") if init_obj else None,
                ev.get("model"),
                res_obj.get("model") if res_obj else None,
            ):
                if isinstance(cand, str) and cand.strip():
                    wire_model = cand.strip()
                    break
        for cand in (
            ev.get("conversation_id"),
            init_obj.get("conversation_id") if init_obj else None,
            res_obj.get("conversation_id") if res_obj else None,
            ev.get("thread_id"),
            ev.get("session_id"),
        ):
            if isinstance(cand, str) and cand.strip():
                conv_id = cand.strip()
                break
    return wire_model, conv_id


def extract_codex_window_guard_config(
    policy: dict[str, Any] | None,
) -> tuple[bool, float, str | None]:
    """Validate 5h window preflight fallback settings under independent_reviewer_primary."""
    if not isinstance(policy, dict):
        return True, 90.0, None
    roles = policy.get("roles")
    if roles is None:
        return True, 90.0, None
    if not isinstance(roles, dict):
        return False, 90.0, "model-policy.json roles must be an object."
    primary = roles.get("independent_reviewer_primary")
    if primary is None:
        return True, 90.0, None
    if not isinstance(primary, dict):
        return (
            False,
            90.0,
            "model-policy.json roles.independent_reviewer_primary must be an object.",
        )

    enabled = True
    if "fallback_on_5h_window_exhausted" in primary:
        raw_enabled = primary["fallback_on_5h_window_exhausted"]
        if not isinstance(raw_enabled, bool):
            return (
                False,
                90.0,
                "fallback_on_5h_window_exhausted must be a strict boolean.",
            )
        enabled = raw_enabled

    threshold = 90.0
    if "primary_window_exhausted_percent" in primary:
        raw_pct = primary["primary_window_exhausted_percent"]
        if (
            isinstance(raw_pct, bool)
            or not isinstance(raw_pct, (int, float))
            or not math.isfinite(float(raw_pct))
            or float(raw_pct) <= 0.0
            or float(raw_pct) > 100.0
        ):
            return (
                False,
                90.0,
                "primary_window_exhausted_percent must be finite in (0, 100].",
            )
        threshold = float(raw_pct)

    return enabled, threshold, None


def probe_codex_rate_limits(
    codex_prefix: list[str],
    runtime_dir: Path,
    *,
    init_timeout_sec: float = 3.0,
    read_timeout_sec: float = 6.0,
) -> dict[str, Any] | None:
    """Query ``codex app-server`` ``account/rateLimits/read`` via JSON-RPC over stdio."""
    env = dict(os.environ)
    env["CODEX_HOME"] = str(runtime_dir)
    proc: subprocess.Popen[str] | None = None
    job_handle: int | None = None
    out_queue: queue.Queue[str | None] = queue.Queue()
    reader: threading.Thread | None = None
    try:
        proc, job_handle = spawn_managed_process(
            [*codex_prefix, "app-server"],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )
    except (OSError, RuntimeError):
        return None

    def _pump_stdout() -> None:
        assert proc is not None and proc.stdout is not None
        try:
            for line in proc.stdout:
                out_queue.put(line)
        except OSError:
            pass
        finally:
            out_queue.put(None)

    def _read_response(target_id: int, timeout_sec: float) -> dict[str, Any] | None:
        deadline = time.monotonic() + max(0.05, timeout_sec)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                line = out_queue.get(timeout=remaining)
            except queue.Empty:
                return None
            if line is None:
                return None
            stripped = line.strip()
            if not stripped:
                continue
            try:
                msg = json.loads(stripped)
            except json.JSONDecodeError:
                return None
            if not isinstance(msg, dict):
                return None
            if msg.get("id") != target_id:
                continue
            if "error" in msg:
                return None
            return msg

    try:
        if proc.stdin is None or proc.stdout is None:
            return None
        reader = threading.Thread(target=_pump_stdout, daemon=True)
        reader.start()
        init_req = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "clientInfo": {"name": "codex_room_review", "version": "1.0"}
                },
            }
        )
        proc.stdin.write(init_req + "\n")
        proc.stdin.flush()
        init_msg = _read_response(1, init_timeout_sec)
        if not init_msg or not isinstance(init_msg.get("result"), dict):
            return None

        notif = json.dumps({"jsonrpc": "2.0", "method": "initialized", "params": {}})
        read_req = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "account/rateLimits/read",
                "params": {},
            }
        )
        proc.stdin.write(notif + "\n" + read_req + "\n")
        proc.stdin.flush()
        read_msg = _read_response(2, read_timeout_sec)
        if not read_msg or not isinstance(read_msg.get("result"), dict):
            return None
        return read_msg["result"]
    except (OSError, RuntimeError):
        return None
    finally:
        if proc is not None:
            try:
                terminate_process_tree(proc, job_handle=job_handle)
                job_handle = None
            except OSError:
                pass
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        if job_handle is not None:
            try:
                close_job_handle(job_handle)
            except OSError:
                pass
        if reader is not None:
            reader.join(timeout=0.2)


def _rl_field(obj: Any, camel: str, snake: str) -> Any:
    if not isinstance(obj, dict):
        return None
    if camel in obj:
        return obj[camel]
    return obj.get(snake)


def _parse_rl_pct(val: Any) -> float | None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    f_val = float(val)
    return f_val if math.isfinite(f_val) else None


def _parse_rl_int(val: Any) -> int | None:
    return int(val) if is_strict_int(val) else None


def _build_rl_window_snapshot(win: Any) -> dict[str, Any] | None:
    if not isinstance(win, dict):
        return None
    raw_mins = (
        win["windowDurationMins"]
        if "windowDurationMins" in win
        else win.get("window_minutes", win.get("window_duration_mins"))
    )
    return {
        "usedPercent": _parse_rl_pct(_rl_field(win, "usedPercent", "used_percent")),
        "windowDurationMins": _parse_rl_int(raw_mins),
        "resetsAt": _parse_rl_int(_rl_field(win, "resetsAt", "resets_at")),
    }


def evaluate_codex_window_exhaustion(
    rate_limits_result: dict[str, Any] | None,
    *,
    threshold_pct: float = 90.0,
) -> tuple[bool, str | None, dict[str, Any] | None]:
    """Evaluate Codex 5h/secondary window limits and build allowlisted preflight snapshot."""
    if not isinstance(rate_limits_result, dict):
        return False, None, None
    by_id = _rl_field(rate_limits_result, "rateLimitsByLimitId", "rate_limits_by_limit_id")
    bucket: Any = None
    if isinstance(by_id, dict) and isinstance(by_id.get("codex"), dict):
        bucket = by_id["codex"]
    if not isinstance(bucket, dict):
        bucket = _rl_field(rate_limits_result, "rateLimits", "rate_limits")
    if not isinstance(bucket, dict) and "primary" in rate_limits_result:
        bucket = rate_limits_result
    if not isinstance(bucket, dict):
        return False, None, None

    primary = bucket.get("primary")
    secondary = bucket.get("secondary")
    primary_used = _parse_rl_pct(_rl_field(primary, "usedPercent", "used_percent"))
    primary_resets = _parse_rl_int(_rl_field(primary, "resetsAt", "resets_at"))
    secondary_used = _parse_rl_pct(_rl_field(secondary, "usedPercent", "used_percent"))
    secondary_resets = _parse_rl_int(_rl_field(secondary, "resetsAt", "resets_at"))
    rate_limit_type = _rl_field(bucket, "rateLimitReachedType", "rate_limit_reached_type")
    if rate_limit_type is None:
        rate_limit_type = _rl_field(
            rate_limits_result, "rateLimitReachedType", "rate_limit_reached_type"
        )
    spend_reached = _rl_field(bucket, "spendControlReached", "spend_control_reached")
    if spend_reached is None:
        spend_reached = _rl_field(
            rate_limits_result, "spendControlReached", "spend_control_reached"
        )
    ordinary_allowed = _rl_field(bucket, "ordinaryUsageAllowed", "ordinary_usage_allowed")
    if ordinary_allowed is None:
        ordinary_allowed = _rl_field(
            rate_limits_result, "ordinaryUsageAllowed", "ordinary_usage_allowed"
        )

    raw_limit_id = _rl_field(bucket, "limitId", "limit_id")
    raw_plan_type = _rl_field(bucket, "planType", "plan_type")
    raw_credits = bucket.get("credits")
    credits_snap: dict[str, Any] | None = None
    if isinstance(raw_credits, dict):
        raw_has = _rl_field(raw_credits, "hasCredits", "has_credits")
        raw_unlim = _rl_field(raw_credits, "unlimited", "unlimited")
        credits_snap = {
            "hasCredits": raw_has if isinstance(raw_has, bool) else None,
            "unlimited": raw_unlim if isinstance(raw_unlim, bool) else None,
        }
    clean_rlt = (
        rate_limit_type.strip()
        if isinstance(rate_limit_type, str) and rate_limit_type.strip()
        else None
    )
    sanitized: dict[str, Any] = {
        "limitId": raw_limit_id if isinstance(raw_limit_id, str) and raw_limit_id else "codex",
        "planType": raw_plan_type if isinstance(raw_plan_type, str) else None,
        "ordinaryUsageAllowed": (
            ordinary_allowed if isinstance(ordinary_allowed, bool) else None
        ),
        "spendControlReached": spend_reached if isinstance(spend_reached, bool) else None,
        "rateLimitReachedType": clean_rlt,
        "primary": _build_rl_window_snapshot(primary),
        "secondary": _build_rl_window_snapshot(secondary),
        "credits": credits_snap,
    }

    if primary_used is not None and primary_used >= threshold_pct:
        reason = (
            f"codex_5h_window_exhausted "
            f"(usedPercent={primary_used}, resetsAt={primary_resets})"
        )
        return True, reason, sanitized
    if secondary_used is not None and secondary_used >= 100.0:
        reason = (
            f"codex_secondary_window_exhausted "
            f"(usedPercent={secondary_used}, resetsAt={secondary_resets})"
        )
        return True, reason, sanitized
    if isinstance(rate_limit_type, str) and rate_limit_type.strip():
        return True, f"codex_rate_limit_reached ({rate_limit_type.strip()})", sanitized
    if spend_reached is True or ordinary_allowed is False:
        reason = (
            f"codex_usage_disallowed "
            f"(spendControlReached={spend_reached}, ordinaryUsageAllowed={ordinary_allowed})"
        )
        return True, reason, sanitized
    return False, None, sanitized


def _validate_finding_semantics(
    findings: Any,
    *,
    pass_label: str | None = None,
) -> list[str]:
    """Enforce non-empty evidence and reproduction.command strings beyond strict JSON Schema."""
    if not isinstance(findings, list):
        return []
    prefix = f"{pass_label} " if pass_label else ""
    errs: list[str] = []
    for idx, raw_finding in enumerate(findings):
        if not isinstance(raw_finding, dict):
            continue
        fid = raw_finding.get("id", f"index[{idx}]")
        raw_ev = raw_finding.get("evidence")
        if not isinstance(raw_ev, str) or not raw_ev.strip():
            errs.append(f"{prefix}finding {fid!r} has empty or whitespace-only 'evidence'.")
        repro = raw_finding.get("reproduction")
        if isinstance(repro, dict):
            raw_cmd = repro.get("command")
            if not isinstance(raw_cmd, str) or not raw_cmd.strip():
                errs.append(
                    f"{prefix}finding {fid!r} has empty or whitespace-only 'reproduction.command'."
                )
    return errs


def _validate_pass_payload(
    payload: Any,
    schema: dict[str, Any],
    *,
    expected_sha: str,
    expected_lens: str,
) -> list[str]:
    if not isinstance(payload, dict):
        return ["pass output is missing or not a JSON object"]
    errs = validate_instance_against_schema(payload, schema)
    errs.extend(_validate_finding_semantics(payload.get("findings")))
    rev_sha = payload.get("revision_sha")
    if rev_sha != expected_sha:
        errs.append(f"revision_sha mismatch ({rev_sha!r} != {expected_sha!r})")
    lens = payload.get("lens")
    if lens != expected_lens:
        errs.append(f"lens mismatch ({lens!r} != {expected_lens!r})")
    return errs


def _build_expected_provenance(
    *,
    candidate_sha: str,
    base_sha: str,
    packet_sha256: str,
    policy_sha256: str,
    schema_sha256: str,
    lens: str,
    frozen_tree_sha256: str,
) -> dict[str, str]:
    return {
        "candidate_sha": candidate_sha,
        "base_sha": base_sha,
        "packet_sha256": packet_sha256,
        "policy_sha256": policy_sha256,
        "schema_sha256": schema_sha256,
        "lens": lens,
        "frozen_tree_sha256": frozen_tree_sha256,
    }


def _write_pass_provenance(
    out_dir: Path,
    pass_name: str,
    expected_prov: dict[str, str],
    *,
    backend: str,
    model: str,
    review_contract_sha256: str | None = None,
    qualification: dict[str, Any] | None = None,
) -> Path:
    prov_doc: dict[str, Any] = {
        **expected_prov,
        "backend": backend,
        "model": model,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    if review_contract_sha256 is not None:
        prov_doc["review_contract_sha256"] = review_contract_sha256
    if qualification is not None:
        prov_doc["qualification"] = qualification
    prov_path = out_dir / f"{pass_name}.provenance.json"
    prov_path.write_text(json.dumps(prov_doc, indent=2) + "\n", encoding="utf-8")
    return prov_path


def _is_valid_codex_qualification(qual: Any) -> bool:
    """Validate codex pass qualification and complete per-pass transport proof (Spec 3.7, A4)."""
    if not isinstance(qual, dict):
        return False
    if qual.get("gate1_ok") is not True or qual.get("gate2_ok") is not True:
        return False
    if qual.get("auth_mode") not in {"chatgpt", "apiKey"}:
        return False
    for sha_key in ("program_sha256", "tool_list_sha256"):
        val = qual.get(sha_key)
        if not isinstance(val, str) or len(val) != 64:
            return False
    transport = qual.get("transport")
    if not isinstance(transport, dict) or transport.get("qualified") is not True:
        return False
    token_checks = transport.get("token_checks")
    required_token_keys = (
        "app_container",
        "zero_capabilities",
        "same_container_as_self_test",
        "in_job",
        "image_is_the_copy",
        "image_hash",
        "never_ran",
    )
    if not isinstance(token_checks, dict) or any(
        token_checks.get(k) is not True for k in required_token_keys
    ):
        return False
    self_test = transport.get("self_test")
    if (
        not isinstance(self_test, dict)
        or self_test.get("control_reached_all") is not True
        or self_test.get("tcp") != 0
        or self_test.get("udp") != 0
        or self_test.get("bytes") != 0
        or not is_strict_int(self_test.get("control_deliveries"))
        or int(self_test["control_deliveries"]) < 1
    ):
        return False
    tree = transport.get("tree")
    if not isinstance(tree, dict) or tree.get("running_after") != 0:
        return False
    denied = transport.get("denied")
    if (
        not isinstance(denied, dict)
        or denied.get("tcp") != 0
        or denied.get("udp") != 0
        or denied.get("bytes") != 0
    ):
        return False
    cmdline_scan = transport.get("command_line_scan")
    if (
        not isinstance(cmdline_scan, dict)
        or cmdline_scan.get("complete") is not True
        or cmdline_scan.get("credential_matches") != 0
    ):
        return False
    cleanup = transport.get("cleanup")
    if (
        not isinstance(cleanup, dict)
        or cleanup.get("container_removed") is not True
        or cleanup.get("folder_removed") is not True
        or cleanup.get("no_process_left") is not True
        or cleanup.get("program_copy_removed") is not True
    ):
        return False
    gate = transport.get("gate")
    if not isinstance(gate, dict):
        return False
    if not isinstance(gate.get("gate_name"), str) or not gate["gate_name"]:
        return False
    if not is_strict_int(gate.get("forwarded")) or int(gate["forwarded"]) < 1:
        return False
    if (
        gate.get("probe_state") != "open"
        or gate.get("open_calls") != 0
        or not is_strict_int(gate.get("completed_responses"))
        or int(gate["completed_responses"]) < 1
        or gate.get("failure") is not None
    ):
        return False
    return True


def _try_load_reusable_pass(
    source_dir: Path,
    pass_name: str,
    expected_prov: dict[str, str],
    schema: dict[str, Any],
    excluded_prefixes: tuple[str, ...],
    *,
    expected_review_contracts: dict[str, str] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    pass_path = source_dir / f"{pass_name}.json"
    prov_path = source_dir / f"{pass_name}.provenance.json"
    if not pass_path.is_file() or not prov_path.is_file():
        return None
    try:
        payload = json.loads(pass_path.read_text(encoding="utf-8"))
        prov = json.loads(prov_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict) or not isinstance(prov, dict):
        return None
    val_errs = _validate_pass_payload(
        payload,
        schema,
        expected_sha=expected_prov["candidate_sha"],
        expected_lens=expected_prov["lens"],
    )
    if val_errs:
        return None
    if payload.get("verdict") == "BLOCKED":
        return None
    for key in PROVENANCE_TUPLE_KEYS:
        if prov.get(key) != expected_prov[key]:
            return None
    backend = prov.get("backend")
    model = prov.get("model")
    if backend not in {"codex", "agy"} or not isinstance(model, str) or not model.strip():
        return None
    if is_excluded_model(model, excluded_prefixes):
        return None
    if expected_review_contracts is not None:
        want_rc = expected_review_contracts.get(backend)
        if not want_rc or prov.get("review_contract_sha256") != want_rc:
            return None
        if backend == "codex" and not _is_valid_codex_qualification(prov.get("qualification")):
            return None
    return payload, prov


def _strip_json_fences(raw_text: str) -> str:
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return cleaned.strip()


def _extract_agy_structured_output(stdout_lines: list[str]) -> dict[str, Any] | None:
    """Parse structured review output from `agy --output-format stream-json` or `json`."""
    result_events: list[dict[str, Any]] = []
    for line in stdout_lines:
        stripped = line.strip()
        if not stripped:
            continue
        try:
            event = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict) and event.get("event") == "result":
            result_events.append(event)

    if result_events:
        last_result = result_events[-1].get("result")
        if not isinstance(last_result, dict):
            return None
        status = str(last_result.get("status", "")).upper()
        if status and status != "SUCCESS":
            return None
        structured = last_result.get("structured_output")
        if isinstance(structured, dict):
            return structured
        response_text = last_result.get("response")
        if isinstance(response_text, str) and response_text.strip():
            try:
                parsed = json.loads(_strip_json_fences(response_text))
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                return None
        return None

    full_text = "".join(stdout_lines).strip()
    if not full_text:
        return None
    try:
        parsed_full = json.loads(_strip_json_fences(full_text))
    except json.JSONDecodeError:
        return None
    if isinstance(parsed_full, dict):
        if isinstance(parsed_full.get("structured_output"), dict):
            return parsed_full["structured_output"]
        if "revision_sha" in parsed_full and "lens" in parsed_full:
            return parsed_full
    return None


def _sanitize_archive_token(value: str) -> str:
    """Sanitize backend or model identifiers for safe pass-archive filenames."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._-")
    return cleaned or "default"


def _archive_pass_logs(out_dir: Path, pass_name: str, tag: str) -> str:
    """Move pass artifacts aside under `<pass_name>.<tag>.<suffix>` without overwriting."""
    suffixes = (".json", ".raw.jsonl", ".stderr.log")
    existing_srcs = [s for s in suffixes if (out_dir / f"{pass_name}{s}").is_file()]
    if not existing_srcs:
        return tag
    actual_tag = tag
    seq = 1
    while any((out_dir / f"{pass_name}.{actual_tag}{s}").exists() for s in existing_srcs):
        actual_tag = f"{tag}-seq{seq}"
        seq += 1
    for suffix in existing_srcs:
        src = out_dir / f"{pass_name}{suffix}"
        dst = out_dir / f"{pass_name}.{actual_tag}{suffix}"
        src.replace(dst)
    return actual_tag


def _archive_failed_codex_logs(
    out_dir: Path, pass_names: tuple[str, ...] = ("pass1", "pass2")
) -> list[str]:
    """Preserve failed Codex pass logs before running fallback backend."""
    tags: list[str] = []
    for pass_name in pass_names:
        tags.append(_archive_pass_logs(out_dir, pass_name, "codex-failed"))
    return tags


def _git_output(repo_root: Path, args: list[str], *, timeout_sec: float = 60.0) -> subprocess.CompletedProcess[str]:
    try:
        return run_managed_cmd(["git", "-C", str(repo_root), *args], timeout_sec=timeout_sec)
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(f"Git command timed out after {timeout_sec:.1f}s: git {' '.join(args)}") from exc


def resolve_commit_info(repo_root: Path, commit_ref: str, base_ref: str | None) -> dict[str, Any]:
    """Resolve immutable candidate SHA, base SHA, diff stat, and dirty status."""
    git_top = resolve_git_toplevel(repo_root)
    rev = _git_output(git_top, ["rev-parse", "--verify", f"{commit_ref}^{{commit}}"])
    if rev.returncode != 0:
        raise ValueError(f"Cannot resolve commit '{commit_ref}': {rev.stderr.strip()}")
    candidate_sha = rev.stdout.strip()

    if base_ref:
        base_rev = _git_output(git_top, ["rev-parse", "--verify", f"{base_ref}^{{commit}}"])
        if base_rev.returncode != 0:
            raise ValueError(f"Cannot resolve base commit '{base_ref}': {base_rev.stderr.strip()}")
        base_sha = base_rev.stdout.strip()
        diff_range = f"{base_sha}..{candidate_sha}"
    else:
        parent_rev = _git_output(git_top, ["rev-parse", "--verify", f"{candidate_sha}^"])
        if parent_rev.returncode == 0:
            base_sha = parent_rev.stdout.strip()
            diff_range = f"{base_sha}..{candidate_sha}"
        else:
            base_sha = "ROOT_COMMIT"
            diff_range = candidate_sha

    stat_proc = _git_output(git_top, ["show", "--stat", "--format=", candidate_sha])
    if base_sha != "ROOT_COMMIT":
        stat_proc = _git_output(git_top, ["diff", "--stat", diff_range])
        files_proc = _git_output(git_top, ["diff", "--name-status", diff_range])
    else:
        files_proc = _git_output(git_top, ["show", "--name-status", "--format=", candidate_sha])

    status_proc = _git_output(git_top, ["status", "--porcelain"])
    dirty_lines = [ln for ln in status_proc.stdout.splitlines() if ln.strip()]

    return {
        "git_top": str(git_top),
        "candidate_sha": candidate_sha,
        "base_sha": base_sha,
        "diff_stat": stat_proc.stdout.strip() or "(no diff stat)",
        "changed_files": files_proc.stdout.strip() or "(no changed files)",
        "worktree_dirty": bool(dirty_lines),
        "dirty_files": dirty_lines,
    }


def render_prompt(template_path: Path, info: dict[str, Any], task_packet_text: str) -> str:
    """Populate a Codex Room pass prompt template with immutable commit context."""
    template = template_path.read_text(encoding="utf-8")
    replacements = {
        "{{CANDIDATE_SHA}}": info["candidate_sha"],
        "{{BASE_SHA}}": info["base_sha"],
        "{{DIFF_STAT}}": info["diff_stat"],
        "{{CHANGED_FILES}}": info["changed_files"],
        "{{FROZEN_SRC_DIR}}": str(info.get("frozen_src_dir", "")),
        "{{PATCH_PATH}}": str(info.get("patch_path") or "(none — ROOT_COMMIT)"),
        "{{TASK_PACKET}}": task_packet_text,
    }
    rendered = template
    for key, val in replacements.items():
        rendered = rendered.replace(key, val)
    return rendered


def _normalize_title(title: str) -> str:
    return re.sub(r"\s+", " ", title.strip().lower())


def _normalize_finding_path(raw: Any) -> str:
    norm = str(raw or "").replace("\\", "/").strip()
    while norm.startswith("./"):
        norm = norm[2:]
    return norm


def _is_critical_prop_firm_or_secret_finding(finding: dict[str, Any]) -> bool:
    """Return True iff finding is critical and matches SEC-001 (Prop Firm) or SEC-002 (Secret exposure)."""
    if not isinstance(finding, dict):
        return False
    if str(finding.get("severity", "")).strip().lower() != "critical":
        return False
    raw_src = finding.get("source_ids")
    src_text = " ".join(str(s) for s in raw_src) if isinstance(raw_src, list) else ""
    parts = [
        str(finding.get("id", "")),
        src_text,
        str(finding.get("category", "")),
        str(finding.get("plan_ref", "")),
        str(finding.get("title", "")),
        str(finding.get("behavior_affected", "")),
        str(finding.get("trigger_condition", "")),
        str(finding.get("evidence", "")),
        str(finding.get("verification_method", "")),
    ]
    combined = " ".join(p for p in parts if p)
    if SEC001_PROP_FIRM_RE.search(combined):
        return True
    if SEC002_CODE_RE.search(combined):
        return True
    # Strip pure anti-CSRF token names ("CSRF token", "X-CSRF-Token") before matching
    # secret/auth token nouns so genuine token leaks remain flagged even when CSRF is mentioned.
    non_csrf_combined = SEC002_CSRF_TOKEN_RE.sub(" ", combined)
    if SEC002_SECRET_NOUN_RE.search(non_csrf_combined) and SEC002_EXPOSURE_CONTEXT_RE.search(combined):
        return True
    return False


def _extract_packet_prior_g4_shas_with_errors(
    ledger_data: dict[str, Any] | None,
    *,
    extra_event_kinds: Sequence[str] | frozenset[str] = (),
) -> tuple[list[str], bool, list[str]]:
    """Return (chronological 40-hex G4 candidate SHAs for current packet_version, saw_replan, errors)."""
    if ledger_data is None:
        return [], False, []
    if not isinstance(ledger_data, dict):
        return [], False, ["Invalid ledger_data: expected JSON object."]
    events = ledger_data.get("events")
    if not isinstance(events, list):
        return [], False, ["Invalid ledger_data.events: expected list."]
    raw_pv = ledger_data.get("packet_version", 1)
    if not is_strict_int(raw_pv) or raw_pv < 1:
        return [], False, [f"Invalid ledger packet_version: {raw_pv!r}."]

    errs: list[str] = []
    start_idx = 0
    saw_replan = False
    matched_pv_replan = False
    for idx, ev in enumerate(events):
        if not isinstance(ev, dict):
            errs.append(f"Malformed ledger event at index {idx}: expected JSON object.")
            continue
        if str(ev.get("kind", "")) == "REPLAN_APPLIED":
            start_idx = idx + 1
            saw_replan = True
            ev_detail = ev.get("detail")
            ev_pv = ev_detail.get("packet_version") if isinstance(ev_detail, dict) else None
            if not isinstance(ev_detail, dict) or not is_strict_int(ev_pv) or ev_pv < 1:
                errs.append(
                    f"Malformed REPLAN_APPLIED event at ledger index {idx}: "
                    "missing or invalid integer detail.packet_version."
                )
            elif ev_pv == raw_pv:
                matched_pv_replan = True
    if raw_pv > 1 and not matched_pv_replan:
        raw_g4_pkt = ledger_data.get("g4_rounds_in_packet", 0)
        if is_strict_int(raw_g4_pkt) and raw_g4_pkt >= 1:
            errs.append(
                f"Ledger packet_version={raw_pv} with g4_rounds_in_packet={raw_g4_pkt} "
                "is missing a matching REPLAN_APPLIED boundary event."
            )
        return [], True, errs

    allowed_kinds = (PRIOR_G4_ROUND_EVENTS | frozenset(extra_event_kinds)) - NON_COMPLETED_G4_EVENTS
    # Validate candidate_sha on G4_BLOCKED in current packet_version even when
    # consolidate_reviews does not use G4_BLOCKED as a scope-freeze base.
    validated_kinds = allowed_kinds | frozenset({"G4_BLOCKED"})
    shas: list[str] = []
    for rel_idx, ev in enumerate(events[start_idx:]):
        abs_idx = start_idx + rel_idx
        if not isinstance(ev, dict):
            continue
        kind = str(ev.get("kind", ""))
        if kind in NON_COMPLETED_G4_EVENTS or kind not in validated_kinds:
            continue
        detail = ev.get("detail")
        if kind == "G4_RESERVATION_RECLAIMED":
            if not isinstance(detail, dict):
                errs.append(
                    f"Malformed G4_RESERVATION_RECLAIMED event at ledger index {abs_idx}: "
                    "missing detail object."
                )
                continue
            if detail.get("stage") != "CONSOLIDATED":
                continue
        raw_sha = detail.get("candidate_sha") if isinstance(detail, dict) else None
        if not isinstance(raw_sha, str) or not HEX_SHA40_RE.fullmatch(raw_sha.strip()):
            errs.append(
                f"Malformed or missing candidate_sha in completed {kind} event "
                f"at ledger index {abs_idx}: {raw_sha!r}."
            )
            continue
        if kind in allowed_kinds:
            shas.append(raw_sha.strip().lower())
    if errs:
        return [], saw_replan, errs
    return shas, saw_replan, []


def _extract_packet_prior_g4_shas(
    ledger_data: dict[str, Any] | None,
    *,
    extra_event_kinds: Sequence[str] | frozenset[str] = (),
) -> tuple[list[str], bool]:
    """Return (chronological 40-hex G4 candidate SHAs for current packet_version, saw_replan)."""
    shas, saw_replan, _ = _extract_packet_prior_g4_shas_with_errors(
        ledger_data,
        extra_event_kinds=extra_event_kinds,
    )
    return shas, saw_replan


def _parse_git_diff_intervals(diff_text: str) -> dict[str, list[tuple[int, int]]]:
    """Parse ``git diff -U0`` output into new-file line intervals per repo-relative POSIX path."""
    intervals: dict[str, list[tuple[int, int]]] = {}
    current_old_path: str | None = None
    active_path: str | None = None
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            current_old_path = None
            active_path = None
            continue
        if line.startswith("--- "):
            raw_old = line[4:].rstrip("\r\n")
            if raw_old.startswith("a/"):
                current_old_path = _normalize_finding_path(raw_old[2:])
            elif raw_old != "/dev/null":
                current_old_path = _normalize_finding_path(raw_old)
            else:
                current_old_path = None
            continue
        if line.startswith("+++ "):
            raw_new = line[4:].rstrip("\r\n")
            if raw_new.startswith("b/"):
                active_path = _normalize_finding_path(raw_new[2:])
            elif raw_new == "/dev/null":
                active_path = current_old_path
            else:
                active_path = _normalize_finding_path(raw_new)
            continue
        if line.startswith("@@ ") and active_path:
            match = DIFF_HUNK_RE.match(line)
            if not match:
                continue
            new_start = int(match.group(1))
            new_count = int(match.group(2)) if match.group(2) is not None else 1
            if new_count > 0:
                iv = (new_start, new_start + new_count - 1)
            else:
                iv = (max(1, new_start), new_start + 1)
            intervals.setdefault(active_path, []).append(iv)
    return intervals


def _compute_scope_freeze_diff_intervals(
    repo_root: Path,
    prev_sha: str,
    candidate_sha: str,
) -> tuple[dict[str, list[tuple[int, int]]], str | None, str | None]:
    """Validate ``prev_sha`` and compute changed line intervals for ``prev_sha..candidate_sha``."""
    if not isinstance(prev_sha, str) or not HEX_SHA40_RE.fullmatch(prev_sha.strip()):
        return {}, None, f"Invalid scope_freeze_base_sha: expected 40-char hex, got {prev_sha!r}."
    norm_prev = prev_sha.strip().lower()
    norm_cand = str(candidate_sha).strip().lower()
    if norm_prev == norm_cand:
        return (
            {},
            None,
            f"scope_freeze_base_sha ({norm_prev}) must differ from candidate_sha ({norm_cand}).",
        )
    try:
        git_top = resolve_git_toplevel(repo_root)
    except (ValueError, TimeoutError) as exc:
        return {}, None, f"Scope freeze requires a valid git repository: {exc}"
    try:
        cat_prev = _git_output(git_top, ["cat-file", "-e", f"{norm_prev}^{{commit}}"])
        if cat_prev.returncode != 0:
            return (
                {},
                None,
                f"Unreachable scope_freeze_base_sha {norm_prev}: {cat_prev.stderr.strip() or 'not a commit'}",
            )
        cat_cand = _git_output(git_top, ["cat-file", "-e", f"{norm_cand}^{{commit}}"])
        if cat_cand.returncode != 0:
            return (
                {},
                None,
                f"Unreachable candidate_sha {norm_cand} for scope freeze: {cat_cand.stderr.strip() or 'not a commit'}",
            )
        diff_proc = _git_output(
            git_top,
            [
                "-c",
                "core.quotePath=false",
                "diff",
                "-U0",
                "--no-color",
                "--no-ext-diff",
                f"{norm_prev}..{norm_cand}",
            ],
        )
    except TimeoutError as exc:
        return {}, None, f"Scope freeze git diff timed out: {exc}"
    if diff_proc.returncode != 0:
        return (
            {},
            None,
            f"Scope freeze git diff failed ({diff_proc.returncode}): {diff_proc.stderr.strip()}",
        )
    return _parse_git_diff_intervals(diff_proc.stdout), norm_prev, None


def _load_explicit_prior_reviews(
    paths: Sequence[Path] | None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Load and strictly validate explicit ``--prior-review`` JSON files (fail-closed)."""
    loaded: list[dict[str, Any]] = []
    errs: list[str] = []
    for raw_path in paths or ():
        if is_reparse_or_symlink(raw_path):
            errs.append(f"Refused symlink/reparse --prior-review path: {raw_path}")
            continue
        if not raw_path.is_file():
            errs.append(f"Prior review file not found: {raw_path}")
            continue
        try:
            obj = json.loads(raw_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            errs.append(f"Failed to parse prior review JSON {raw_path}: {exc}")
            continue
        if not isinstance(obj, dict) or not isinstance(obj.get("consolidated_findings"), list):
            errs.append(f"Invalid prior review JSON structure in {raw_path}: expected object with consolidated_findings list.")
            continue
        loaded.append(obj)
    return loaded, errs


def _find_reparse_or_symlink_component(path: Path) -> Path | None:
    """Return the first symlink/reparse component along ``path`` without collapsing ``..``."""
    parts = path.parts
    if not parts:
        return path if is_reparse_or_symlink(path) else None
    if path.is_absolute():
        cur = Path(parts[0])
        rest = parts[1:]
    else:
        cur = Path()
        rest = parts
    if is_reparse_or_symlink(cur):
        return cur
    for part in rest:
        if part in ("", "."):
            continue
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return cur
    return None


def _normalize_attempt_dir_path(raw_path: Path) -> tuple[Path, Path | None]:
    """Normalize ``raw_path`` with ``os.path.normpath`` only when no segment is a symlink/reparse point."""
    reparse_comp = _find_reparse_or_symlink_component(raw_path)
    if reparse_comp is not None:
        return raw_path, reparse_comp
    norm_path = Path(os.path.normpath(raw_path))
    if is_reparse_or_symlink(norm_path):
        return raw_path, norm_path
    return norm_path, None


def _record_hinted_attempt_keys(child: Path, hinted_keys: set[str]) -> None:
    """Record normalized path keys for a tracker-hinted attempt dir without resolving symlinks."""
    hinted_keys.add(os.path.normcase(os.path.abspath(child)))
    rev_path = child / "consolidated-review.json"
    hinted_keys.add(os.path.normcase(os.path.abspath(rev_path)))
    if _find_reparse_or_symlink_component(child) is not None or is_reparse_or_symlink(child):
        return
    try:
        resolved_child = child.resolve(strict=False)
    except OSError:
        resolved_child = None
    if resolved_child is not None:
        hinted_keys.add(os.path.normcase(str(resolved_child)))
    if not is_reparse_or_symlink(rev_path) and rev_path.exists():
        try:
            resolved_rev = rev_path.resolve()
        except OSError:
            resolved_rev = None
        if resolved_rev is not None:
            hinted_keys.add(os.path.normcase(str(resolved_rev)))


def _classify_prior_attempt_dir(
    child: Path,
    *,
    hinted_keys: set[str],
    norm_prior_shas: set[str],
    target_sha12s: set[str],
) -> tuple[bool, bool, str | None]:
    """Return ``(matches_target_sha, has_unrelated_sha, matched_dir_suffix)`` honoring tracker hints first."""
    if (
        os.path.normcase(os.path.abspath(child)) in hinted_keys
        or os.path.normcase(os.path.abspath(child / "consolidated-review.json")) in hinted_keys
    ):
        return True, False, None
    if _find_reparse_or_symlink_component(child) is None and not is_reparse_or_symlink(child):
        try:
            resolved_child = child.resolve(strict=False)
        except OSError:
            resolved_child = None
        if resolved_child is not None and os.path.normcase(str(resolved_child)) in hinted_keys:
            return True, False, None
        rev_path = child / "consolidated-review.json"
        if not is_reparse_or_symlink(rev_path) and rev_path.exists():
            try:
                resolved_rev = rev_path.resolve()
            except OSError:
                resolved_rev = None
            if resolved_rev is not None and os.path.normcase(str(resolved_rev)) in hinted_keys:
                return True, False, None
    dir_match = ATTEMPT_DIR_SHA_SUFFIX_RE.search(child.name)
    dir_suffix = dir_match.group(1).lower() if dir_match else None
    if dir_suffix is None:
        return False, False, None
    matches_target_sha = (
        dir_suffix in norm_prior_shas if len(dir_suffix) == 40 else dir_suffix in target_sha12s
    )
    return matches_target_sha, not matches_target_sha, dir_suffix if matches_target_sha else None


def _parse_prior_review_file_state(rev_path: Path) -> dict[str, Any]:
    """Read and parse a prior ``consolidated-review.json`` once per resolved path."""
    try:
        obj = json.loads(rev_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return {
            "parse_error_kind": "read_json",
            "parse_error_detail": str(exc),
            "targeted_error_recorded": False,
            "emitted_discovered": False,
            "checked_hints": set(),
        }
    if not isinstance(obj, dict):
        return {
            "parse_error_kind": "not_dict",
            "parse_error_detail": "",
            "targeted_error_recorded": False,
            "emitted_discovered": False,
            "checked_hints": set(),
        }
    rev_sha = obj.get("revision_sha")
    norm_rev_sha = rev_sha.strip().lower() if isinstance(rev_sha, str) else ""
    valid_rev_sha = bool(HEX_SHA40_RE.fullmatch(norm_rev_sha))
    has_findings_list = isinstance(obj.get("consolidated_findings"), list)
    return {
        "obj": obj,
        "norm_rev_sha": norm_rev_sha,
        "valid_rev_sha": valid_rev_sha,
        "has_findings_list": has_findings_list,
        "targeted_error_recorded": False,
        "emitted_discovered": False,
        "checked_hints": set(),
    }


def _inspect_prior_attempt_dir(
    child: Path,
    *,
    matches_target_sha: bool,
    has_unrelated_sha: bool,
    norm_prior_shas: set[str],
    seen_files: dict[str, dict[str, Any]],
    discovered: list[dict[str, Any]],
    found_shas: set[str],
    targeted_errs: list[str],
    unattributed_errs: list[str],
    unattributed_errs_by_key: dict[str, str],
    expected_sha_hint: str | None = None,
    matched_dir_suffix: str | None = None,
    reparse_comp: Path | None = None,
    from_attempt_dirs: bool = False,
) -> None:
    """Validate and collect ``consolidated-review.json`` from a single candidate attempt directory."""
    is_targeted = bool(matches_target_sha or expected_sha_hint is not None)
    dest_errs = (
        targeted_errs
        if is_targeted
        else (None if has_unrelated_sha else unattributed_errs)
    )
    bad_comp = reparse_comp or _find_reparse_or_symlink_component(child)
    if bad_comp is None and is_reparse_or_symlink(child):
        bad_comp = child
    if bad_comp is not None:
        msg = f"Refused symlink/reparse prior attempt dir: {bad_comp}"
        if is_targeted or from_attempt_dirs:
            targeted_errs.append(msg)
        elif dest_errs is not None:
            dest_errs.append(msg)
        return
    if not child.is_dir():
        return
    rev_path = child / "consolidated-review.json"
    if is_reparse_or_symlink(rev_path):
        msg = f"Refused symlink/reparse prior review file: {rev_path}"
        if is_targeted or from_attempt_dirs:
            targeted_errs.append(msg)
        elif dest_errs is not None:
            dest_errs.append(msg)
        return
    if not rev_path.exists():
        return
    if not rev_path.is_file():
        if dest_errs is not None:
            dest_errs.append(
                f"Prior consolidated-review.json path is not a regular file: {rev_path}"
            )
        return

    resolved_key = os.path.normcase(str(rev_path.resolve()))
    state = seen_files.get(resolved_key)
    if state is None:
        state = _parse_prior_review_file_state(rev_path)
        seen_files[resolved_key] = state

    if "parse_error_kind" in state:
        if state["parse_error_kind"] == "read_json":
            err_msg = (
                f"Failed reading/parsing prior consolidated-review.json at {rev_path}: "
                f"{state['parse_error_detail']}"
            )
        else:
            err_msg = (
                f"Invalid prior consolidated-review.json at {rev_path}: expected JSON object."
            )
        if is_targeted:
            if not state["targeted_error_recorded"]:
                targeted_errs.append(err_msg)
                state["targeted_error_recorded"] = True
                unattributed_errs_by_key.pop(resolved_key, None)
        elif not has_unrelated_sha and not state["targeted_error_recorded"]:
            unattributed_errs_by_key.setdefault(resolved_key, err_msg)
        return

    norm_rev_sha = state["norm_rev_sha"]
    valid_rev_sha = state["valid_rev_sha"]
    has_findings_list = state["has_findings_list"]

    if expected_sha_hint is not None:
        checked_hints: set[str] = state["checked_hints"]
        if not valid_rev_sha:
            if expected_sha_hint not in checked_hints:
                checked_hints.add(expected_sha_hint)
                targeted_errs.append(
                    f"Invalid prior consolidated-review.json at {rev_path}: "
                    f"missing or invalid 'revision_sha' (expected {expected_sha_hint})."
                )
            state["targeted_error_recorded"] = True
            unattributed_errs_by_key.pop(resolved_key, None)
            return
        if norm_rev_sha != expected_sha_hint:
            if expected_sha_hint not in checked_hints:
                checked_hints.add(expected_sha_hint)
                targeted_errs.append(
                    f"Mismatched revision_sha in prior consolidated-review.json at {rev_path}: "
                    f"expected {expected_sha_hint}, got {norm_rev_sha}."
                )
            state["targeted_error_recorded"] = True
            unattributed_errs_by_key.pop(resolved_key, None)
            return
    elif matches_target_sha:
        if not valid_rev_sha or norm_rev_sha not in norm_prior_shas:
            if not state["targeted_error_recorded"]:
                targeted_errs.append(
                    f"Invalid prior consolidated-review.json at {rev_path}: "
                    f"missing, invalid, or non-matching 'revision_sha' ({norm_rev_sha!r})."
                )
                state["targeted_error_recorded"] = True
                unattributed_errs_by_key.pop(resolved_key, None)
            return
        if matched_dir_suffix is not None:
            suffix_matches = (
                norm_rev_sha == matched_dir_suffix
                if len(matched_dir_suffix) == 40
                else norm_rev_sha.startswith(matched_dir_suffix)
            )
            if not suffix_matches:
                if not state["targeted_error_recorded"]:
                    targeted_errs.append(
                        f"Mismatched revision_sha in prior consolidated-review.json at {rev_path}: "
                        f"directory suffix {matched_dir_suffix} disagrees with {norm_rev_sha}."
                    )
                    state["targeted_error_recorded"] = True
                    unattributed_errs_by_key.pop(resolved_key, None)
                return

    if norm_rev_sha in norm_prior_shas:
        if not has_findings_list:
            if not state["targeted_error_recorded"]:
                targeted_errs.append(
                    f"Invalid prior consolidated-review.json at {rev_path}: "
                    f"missing 'consolidated_findings' list for {norm_rev_sha}."
                )
                state["targeted_error_recorded"] = True
                unattributed_errs_by_key.pop(resolved_key, None)
            return
        if not state["emitted_discovered"] and not state["targeted_error_recorded"]:
            state["emitted_discovered"] = True
            discovered.append(state["obj"])
            found_shas.add(norm_rev_sha)
    elif not has_unrelated_sha and not valid_rev_sha and not state["targeted_error_recorded"]:
        unattributed_errs_by_key.setdefault(
            resolved_key,
            f"Invalid prior consolidated-review.json at {rev_path}: "
            f"missing or invalid 'revision_sha'.",
        )


def _discover_packet_prior_reviews(
    attempt_roots: Sequence[Path] | None,
    prior_shas: set[str] | frozenset[str],
    *,
    already_covered_shas: set[str] | frozenset[str] = (),
    attempt_dirs: Sequence[Path | tuple[Path, str | None]] = (),
) -> tuple[list[dict[str, Any]], set[str], list[str]]:
    """Discover and validate prior ``consolidated-review.json`` files matching ``prior_shas``."""
    norm_prior_shas = {
        str(s).strip().lower()
        for s in prior_shas
        if isinstance(s, str) and HEX_SHA40_RE.fullmatch(str(s).strip())
    }
    if (not attempt_roots and not attempt_dirs) or not norm_prior_shas:
        return [], set(), []
    target_sha12s = {s[:12] for s in norm_prior_shas}
    norm_covered = {
        str(s).strip().lower()
        for s in already_covered_shas
        if isinstance(s, str) and HEX_SHA40_RE.fullmatch(str(s).strip())
    }

    hinted_attempt_dirs: list[tuple[Path, str, Path | None]] = []
    unhinted_attempt_dirs: list[tuple[Path, Path | None]] = []
    hinted_keys: set[str] = set()
    for item in attempt_dirs:
        if isinstance(item, tuple):
            child, sha_hint = item
        elif isinstance(item, Path):
            child, sha_hint = item, None
        else:
            continue
        if not isinstance(child, Path):
            continue
        norm_child, reparse_comp = _normalize_attempt_dir_path(child)
        if isinstance(sha_hint, str) and HEX_SHA40_RE.fullmatch(sha_hint.strip()):
            norm_hint = sha_hint.strip().lower()
            if norm_hint not in norm_prior_shas:
                continue
            _record_hinted_attempt_keys(norm_child, hinted_keys)
            hinted_attempt_dirs.append((norm_child, norm_hint, reparse_comp))
        else:
            unhinted_attempt_dirs.append((norm_child, reparse_comp))

    discovered: list[dict[str, Any]] = []
    found_shas: set[str] = set()
    targeted_errs: list[str] = []
    unattributed_errs: list[str] = []
    unattributed_errs_by_key: dict[str, str] = {}
    seen_files: dict[str, dict[str, Any]] = {}

    # Scan in strict attribution-strength order:
    # 1. Hinted attempt_dirs (sha_hint is not None)
    # 2. attempt_roots directories
    # 3. Unhinted attempt_dirs (sha_hint is None)
    for child, sha_hint_norm, reparse_comp in hinted_attempt_dirs:
        _inspect_prior_attempt_dir(
            child,
            matches_target_sha=True,
            has_unrelated_sha=False,
            norm_prior_shas=norm_prior_shas,
            seen_files=seen_files,
            discovered=discovered,
            found_shas=found_shas,
            targeted_errs=targeted_errs,
            unattributed_errs=unattributed_errs,
            unattributed_errs_by_key=unattributed_errs_by_key,
            expected_sha_hint=sha_hint_norm,
            reparse_comp=reparse_comp,
            from_attempt_dirs=True,
        )

    for root_dir in attempt_roots or ():
        if not isinstance(root_dir, Path):
            continue
        if is_reparse_or_symlink(root_dir):
            targeted_errs.append(f"Refused symlink/reparse prior attempt root: {root_dir}")
            continue
        if not root_dir.exists():
            continue
        if not root_dir.is_dir():
            targeted_errs.append(f"Invalid prior attempt root (not a directory): {root_dir}")
            continue
        try:
            children = sorted(root_dir.iterdir())
        except OSError as exc:
            targeted_errs.append(f"Failed listing prior attempt root {root_dir}: {exc}")
            continue
        for child in children:
            matches_target_sha, has_unrelated_sha, matched_dir_suffix = _classify_prior_attempt_dir(
                child,
                hinted_keys=hinted_keys,
                norm_prior_shas=norm_prior_shas,
                target_sha12s=target_sha12s,
            )
            _inspect_prior_attempt_dir(
                child,
                matches_target_sha=matches_target_sha,
                has_unrelated_sha=has_unrelated_sha,
                norm_prior_shas=norm_prior_shas,
                seen_files=seen_files,
                discovered=discovered,
                found_shas=found_shas,
                targeted_errs=targeted_errs,
                unattributed_errs=unattributed_errs,
                unattributed_errs_by_key=unattributed_errs_by_key,
                matched_dir_suffix=matched_dir_suffix,
            )

    for child, reparse_comp in unhinted_attempt_dirs:
        matches_target_sha, has_unrelated_sha, matched_dir_suffix = _classify_prior_attempt_dir(
            child,
            hinted_keys=hinted_keys,
            norm_prior_shas=norm_prior_shas,
            target_sha12s=target_sha12s,
        )
        _inspect_prior_attempt_dir(
            child,
            matches_target_sha=matches_target_sha,
            has_unrelated_sha=has_unrelated_sha,
            norm_prior_shas=norm_prior_shas,
            seen_files=seen_files,
            discovered=discovered,
            found_shas=found_shas,
            targeted_errs=targeted_errs,
            unattributed_errs=unattributed_errs,
            unattributed_errs_by_key=unattributed_errs_by_key,
            matched_dir_suffix=matched_dir_suffix,
            reparse_comp=reparse_comp,
            from_attempt_dirs=True,
        )

    errs = list(targeted_errs)
    if not norm_prior_shas.issubset(found_shas | norm_covered):
        errs.extend(unattributed_errs)
        errs.extend(unattributed_errs_by_key.values())
    return discovered, found_shas, errs


def _collect_prior_findings(prior_reviews: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collect active/historical findings from prior G4 reviews in the same packet_version."""
    collected: list[dict[str, Any]] = []
    for rev in prior_reviews:
        if not isinstance(rev, dict):
            continue
        raw_findings = rev.get("consolidated_findings")
        if not isinstance(raw_findings, list):
            continue
        for pf in raw_findings:
            if not isinstance(pf, dict):
                continue
            p_status = str(pf.get("status", "OPEN")).strip().upper()
            if p_status in {"DEFERRED_BACKLOG", "UNSUPPORTED"}:
                continue
            p_sev = str(pf.get("severity", "")).strip().lower()
            if pf.get("blocking") is True or p_sev in BLOCKING_SEVERITIES or p_status == "OPEN":
                collected.append(pf)
    return collected


def _matches_prior_finding(
    finding: dict[str, Any],
    prior_findings: Sequence[dict[str, Any]],
) -> bool:
    """Return True if ``finding`` matches a prior finding on the same file in the same packet_version."""
    cur_file = _normalize_finding_path(finding.get("file", ""))
    if not cur_file:
        return False
    cur_cat = str(finding.get("category", "")).strip().lower()
    cur_title = _normalize_title(str(finding.get("title", "")))
    cur_rule = str(finding.get("rule_id") or finding.get("plan_ref") or "").strip().lower()
    cur_start = finding.get("line_start") if is_strict_int(finding.get("line_start")) else 0
    cur_end = finding.get("line_end") if is_strict_int(finding.get("line_end")) else cur_start
    if cur_end < cur_start:
        cur_end = cur_start

    for pf in prior_findings:
        pf_file = _normalize_finding_path(pf.get("file", ""))
        if pf_file != cur_file:
            continue
        pf_cat = str(pf.get("category", "")).strip().lower()
        pf_title = _normalize_title(str(pf.get("title", "")))
        if cur_title and pf_title and cur_title == pf_title and cur_cat == pf_cat:
            return True
        pf_rule = str(pf.get("rule_id") or pf.get("plan_ref") or "").strip().lower()
        pf_start = pf.get("line_start") if is_strict_int(pf.get("line_start")) else 0
        pf_end = pf.get("line_end") if is_strict_int(pf.get("line_end")) else pf_start
        if pf_end < pf_start:
            pf_end = pf_start
        if cur_start > 0 and pf_start > 0:
            nearby = (
                cur_start <= pf_end + NEARBY_LINE_TOLERANCE
                and pf_start <= cur_end + NEARBY_LINE_TOLERANCE
            )
            if nearby and ((cur_cat and cur_cat == pf_cat) or (cur_rule and cur_rule == pf_rule)):
                return True
    return False


def _intersects_diff_intervals(
    finding: dict[str, Any],
    diff_intervals: dict[str, list[tuple[int, int]]],
) -> bool:
    """Return True if finding's ``(file, line_start..line_end)`` overlaps any changed diff interval."""
    norm_file = _normalize_finding_path(finding.get("file", ""))
    file_ivs = diff_intervals.get(norm_file)
    if not file_ivs:
        return False
    f_start = finding.get("line_start") if is_strict_int(finding.get("line_start")) else 0
    f_end = finding.get("line_end") if is_strict_int(finding.get("line_end")) else f_start
    if f_end < f_start:
        f_end = f_start
    return any(f_start <= iv_end and iv_start <= f_end for iv_start, iv_end in file_ivs)


def _resolve_backlog_out_path(
    *,
    backlog_out: Path | None,
    root_run_dir: Path | None,
    out_dir: Path | None,
) -> Path | None:
    if backlog_out is not None:
        if backlog_out.exists() and backlog_out.is_dir():
            return backlog_out / "backlog-findings.json"
        return backlog_out
    if root_run_dir is not None:
        return root_run_dir / "backlog-findings.json"
    if out_dir is not None:
        if out_dir.parent.name == "attempts":
            return out_dir.parent.parent / "backlog-findings.json"
        return out_dir / "backlog-findings.json"
    return None


_BACKLOG_LOCKS_GUARD = threading.Lock()
_BACKLOG_LOCKS: dict[str, threading.Lock] = {}


def _get_backlog_thread_lock(resolved_path: Path) -> threading.Lock:
    key = str(resolved_path)
    with _BACKLOG_LOCKS_GUARD:
        lock = _BACKLOG_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _BACKLOG_LOCKS[key] = lock
        return lock


def _acquire_backlog_file_lock(fh: Any, timeout_sec: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_sec
    if os.name == "nt":
        import msvcrt

        while True:
            try:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                return
            except OSError as exc:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Timed out acquiring Windows backlog file lock.") from exc
                time.sleep(0.01)
    else:
        import fcntl

        while True:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except OSError as exc:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Timed out acquiring POSIX backlog file lock.") from exc
                time.sleep(0.01)


def _release_backlog_file_lock(fh: Any) -> None:
    if os.name == "nt":
        import msvcrt

        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _check_no_reparse_until(target_abs: Path, stop_abs: Path) -> str | None:
    cur = target_abs
    while True:
        if is_reparse_or_symlink(cur):
            return f"Refused symlink/reparse backlog output path: {cur}"
        if cur == stop_abs:
            break
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return None


def _derive_backlog_confinement_root(
    *,
    root_run_dir: Path | None = None,
    out_dir: Path | None = None,
) -> Path | None:
    if root_run_dir is not None:
        return root_run_dir
    if out_dir is not None:
        if out_dir.parent.name == "attempts":
            return out_dir.parent.parent
        if out_dir.parent.name == "runs":
            return out_dir
        if out_dir.parent != out_dir and out_dir.parent != Path(out_dir.anchor):
            return out_dir.parent
        return out_dir
    return None


def _check_relative_forbidden_dirs(
    target_abs: Path,
    target_res: Path,
    base_abs: Path,
    base_res: Path,
    target_raw: Path,
) -> str | None:
    """Reject ``frozen`` or ``attempts`` path components below ``base_abs``/``base_res``."""
    for t_path, b_path in ((target_abs, base_abs), (target_res, base_res)):
        if t_path == b_path or t_path.is_relative_to(b_path):
            rel_parts = [p.lower() for p in t_path.relative_to(b_path).parts]
            if "frozen" in rel_parts:
                return f"Refused backlog output path inside frozen snapshot directory: {target_raw}"
            if "attempts" in rel_parts:
                return f"Refused backlog output path inside attempts directory: {target_raw}"
    return None


def _validate_backlog_target_safe(
    target: Path,
    frozen_tree: Path | None,
    *,
    root_run_dir: Path | None = None,
    out_dir: Path | None = None,
    repo_root: Path | None = None,
) -> str | None:
    if is_reparse_or_symlink(target) or is_reparse_or_symlink(target.parent):
        return f"Refused symlink/reparse backlog output path: {target}"
    try:
        target_abs = Path(os.path.abspath(target))
        target_res = target_abs.resolve(strict=False)
    except OSError as exc:
        return f"Failed validating backlog output path {target}: {exc}"

    if frozen_tree is not None:
        frozen_abs = Path(os.path.abspath(frozen_tree))
        if target_abs == frozen_abs or target_abs.is_relative_to(frozen_abs):
            return f"Refused backlog output path inside frozen_tree: {target}"
        try:
            frozen_res = frozen_abs.resolve(strict=False)
            if target_res == frozen_res or target_res.is_relative_to(frozen_res):
                return f"Refused backlog output path resolving inside frozen_tree: {target}"
        except OSError as exc:
            return f"Failed validating backlog output path {target}: {exc}"

    seen_roots: set[str] = set()
    for raw_repo in (repo_root, REPO_ROOT):
        if raw_repo is None:
            continue
        r_abs = Path(os.path.abspath(raw_repo))
        try:
            r_res = r_abs.resolve(strict=False)
        except OSError as exc:
            return f"Failed validating repo root {raw_repo}: {exc}"
        r_key = str(r_res)
        if r_key in seen_roots:
            continue
        seen_roots.add(r_key)

        runs_abs = r_abs / "harness" / "runs"
        runs_res = (r_res / "harness" / "runs").resolve(strict=False)
        if target_abs == r_abs or target_abs.is_relative_to(r_abs):
            err = _check_no_reparse_until(target_abs, r_abs)
            if err:
                return err
            if not (target_abs.is_relative_to(runs_abs) and target_abs != runs_abs and target_abs.parent != runs_abs):
                return f"Refused backlog output path inside repository outside harness/runs/<task>: {target}"
        if target_res == r_res or target_res.is_relative_to(r_res):
            if not (target_res.is_relative_to(runs_res) and target_res != runs_res and target_res.parent != runs_res):
                return f"Refused backlog output path resolving inside repository outside harness/runs/<task>: {target}"
        rel_err = _check_relative_forbidden_dirs(target_abs, target_res, r_abs, r_res, target)
        if rel_err:
            return rel_err

        upstream_abs = r_abs.parent / "lightweight-charts"
        upstream_res = (r_res.parent / "lightweight-charts").resolve(strict=False)
        if (
            target_abs == upstream_abs
            or target_abs.is_relative_to(upstream_abs)
            or target_res == upstream_res
            or target_res.is_relative_to(upstream_res)
        ):
            return f"Refused backlog output path inside upstream lightweight-charts fork: {target}"

    confinement_root = _derive_backlog_confinement_root(
        root_run_dir=root_run_dir,
        out_dir=out_dir,
    )
    if confinement_root is not None:
        conf_abs = Path(os.path.abspath(confinement_root))
        try:
            conf_res = conf_abs.resolve(strict=False)
        except OSError as exc:
            return f"Failed validating backlog confinement root {confinement_root}: {exc}"
        if not (target_abs.is_relative_to(conf_abs) and target_abs != conf_abs):
            return f"Refused backlog output path outside allowed root run directory {confinement_root}: {target}"
        if not (target_res.is_relative_to(conf_res) and target_res != conf_res):
            return f"Refused backlog output path resolving outside allowed root run directory {confinement_root}: {target}"
        err = _check_no_reparse_until(target_abs, conf_abs)
        if err:
            return err
        rel_err = _check_relative_forbidden_dirs(target_abs, target_res, conf_abs, conf_res, target)
        if rel_err:
            return rel_err

    if out_dir is not None:
        out_abs = Path(os.path.abspath(out_dir))
        try:
            out_res = out_abs.resolve(strict=False)
        except OSError as exc:
            return f"Failed validating backlog output dir {out_dir}: {exc}"
        rel_err = _check_relative_forbidden_dirs(target_abs, target_res, out_abs, out_res, target)
        if rel_err:
            return rel_err

    if confinement_root is None:
        for label_path in (target_abs, target_res):
            anchor_len = 1 if label_path.anchor else 0
            non_anchor_parts = [p.lower() for p in label_path.parts[anchor_len:]]
            if "runs" in non_anchor_parts:
                last_runs_idx = len(non_anchor_parts) - 1 - non_anchor_parts[::-1].index("runs")
                tail_parts = non_anchor_parts[last_runs_idx + 1 :]
                if "frozen" in tail_parts:
                    return f"Refused backlog output path inside frozen snapshot directory: {target}"
                if "attempts" in tail_parts:
                    return f"Refused backlog output path inside attempts directory: {target}"
            else:
                parent_name = label_path.parent.name.lower()
                if parent_name == "frozen":
                    return f"Refused backlog output path inside frozen snapshot directory: {target}"
                if parent_name == "attempts":
                    return f"Refused backlog output path inside attempts directory: {target}"

    return None


def _backlog_entry_dedup_key(item: dict[str, Any]) -> tuple[str, str, str, int]:
    line_raw = item.get("line_start", 0)
    line_num = line_raw if is_strict_int(line_raw) else 0
    return (
        _normalize_finding_path(item.get("file", "")),
        str(item.get("category", "")).strip().lower(),
        _normalize_title(str(item.get("title", ""))),
        line_num,
    )


def _persist_backlog_findings(
    target: Path,
    deferred_findings: list[dict[str, Any]],
    *,
    scope_freeze_base_sha: str,
    revision_sha: str,
    deferred_at_utc: str,
    frozen_tree: Path | None = None,
    root_run_dir: Path | None = None,
    out_dir: Path | None = None,
    repo_root: Path | None = None,
) -> str | None:
    """Atomically append and deduplicate deferred findings in ``backlog-findings.json`` under lock."""
    safe_err = _validate_backlog_target_safe(
        target,
        frozen_tree,
        root_run_dir=root_run_dir,
        out_dir=out_dir,
        repo_root=repo_root,
    )
    if safe_err:
        return safe_err

    resolved_target = Path(os.path.abspath(target)).resolve(strict=False)
    lock_path = resolved_target.parent / f"{resolved_target.name}.lock"
    if is_reparse_or_symlink(lock_path):
        return f"Refused symlink/reparse backlog lock path: {lock_path}"

    tlock = _get_backlog_thread_lock(resolved_target)
    with tlock:
        try:
            resolved_target.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            return f"Failed preparing backlog directory for {target}: {exc}"
        if is_reparse_or_symlink(resolved_target) or is_reparse_or_symlink(lock_path):
            return f"Refused symlink/reparse backlog path or lock file: {resolved_target}"

        try:
            lock_fh = lock_path.open("a+b")
        except OSError as exc:
            return f"Failed opening backlog lock file at {target}: {exc}"
        try:
            lock_fh.seek(0, os.SEEK_END)
            if lock_fh.tell() == 0:
                lock_fh.write(b"\0")
                lock_fh.flush()
            _acquire_backlog_file_lock(lock_fh)
            try:
                dedup_map: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                if resolved_target.exists():
                    if not resolved_target.is_file():
                        return f"Backlog path exists and is not a regular file: {target}"
                    try:
                        existing_raw = json.loads(resolved_target.read_text(encoding="utf-8"))
                    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                        return f"Corrupt existing backlog-findings.json at {target}: {exc}"
                    if not isinstance(existing_raw, dict) or not isinstance(
                        existing_raw.get("findings"), list
                    ):
                        return (
                            f"Invalid backlog-findings.json structure at {target}: "
                            "expected object with 'findings' list."
                        )
                    for item in existing_raw["findings"]:
                        if not isinstance(item, dict):
                            return f"Invalid non-dict entry in backlog-findings.json at {target}."
                        dedup_map[_backlog_entry_dedup_key(item)] = item

                for finding in deferred_findings:
                    entry = dict(finding)
                    entry["scope_freeze_base_sha"] = scope_freeze_base_sha
                    entry["revision_sha"] = revision_sha
                    entry["deferred_at_utc"] = deferred_at_utc
                    key = _backlog_entry_dedup_key(entry)
                    if key not in dedup_map:
                        dedup_map[key] = entry

                payload = {
                    "schema_version": 1,
                    "updated_at_utc": deferred_at_utc,
                    "deferred_at_utc": deferred_at_utc,
                    "revision_sha": revision_sha,
                    "scope_freeze_base_sha": scope_freeze_base_sha,
                    "findings": list(dedup_map.values()),
                }
                tmp_path: Path | None = None
                try:
                    with tempfile.NamedTemporaryFile(
                        mode="w",
                        encoding="utf-8",
                        dir=str(resolved_target.parent),
                        prefix=".backlog-findings-",
                        suffix=".tmp",
                        delete=False,
                    ) as fh:
                        tmp_path = Path(fh.name)
                        fh.write(json.dumps(payload, indent=2) + "\n")
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp_path, resolved_target)
                    tmp_path = None
                except OSError as exc:
                    if tmp_path is not None:
                        try:
                            tmp_path.unlink(missing_ok=True)
                        except OSError:
                            pass
                    return f"Failed writing backlog-findings.json at {target}: {exc}"
            finally:
                try:
                    _release_backlog_file_lock(lock_fh)
                except OSError:
                    pass
        except (OSError, TimeoutError) as exc:
            return f"Failed locking backlog-findings.json at {target}: {exc}"
        finally:
            lock_fh.close()
    return None


def _finding_dedup_key(f: dict[str, Any]) -> tuple[str, int, str, str]:
    line_raw = f.get("line_start", 0)
    line_num = line_raw if is_strict_int(line_raw) else 0
    return (
        str(f.get("file", "")).replace("\\", "/").strip(),
        line_num,
        str(f.get("category", "")).strip().lower(),
        _normalize_title(str(f.get("title", ""))),
    )


def _repro_result(
    *,
    verified: bool,
    kind: str | None,
    command: str | None,
    exit_code: int | None,
    reason: str,
    output_sha256: str | None,
) -> dict[str, Any]:
    return {
        "verified": verified,
        "kind": kind,
        "command": command,
        "exit_code": exit_code,
        "reason": reason,
        "output_sha256": output_sha256,
    }


def _verify_test_reproduction(
    kind: str,
    cmd_text: str,
    expected_pat: str,
    *,
    frozen_tree: Path,
    repo_root: Path | None,
    timeout_sec: float,
) -> dict[str, Any]:
    spec, parse_err = red_proof_verifier.parse_test_command(cmd_text)
    if spec is None or spec["runner"] != kind:
        reason = parse_err or (
            f"reproduction runner {spec['runner']!r} does not match kind {kind!r}"
            if spec is not None
            else "invalid test command"
        )
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=None,
            reason=reason,
            output_sha256=None,
        )

    eff_repo_root = repo_root or REPO_ROOT
    attached_links: list[Path] = []
    try:
        try:
            cmd, tree_cwd, env, prep_err = red_proof_verifier._prepare_runner_invocation(
                repo_root=eff_repo_root,
                git_top=frozen_tree,
                tree=frozen_tree,
                spec=spec,
                attached_links=attached_links,
                report_path=None,
            )
        except (OSError, RuntimeError, ValueError) as exc:
            return _repro_result(
                verified=False,
                kind=kind,
                command=cmd_text,
                exit_code=None,
                reason=f"runner preparation error: {exc}",
                output_sha256=None,
            )
        if prep_err or cmd is None or tree_cwd is None or env is None:
            return _repro_result(
                verified=False,
                kind=kind,
                command=cmd_text,
                exit_code=None,
                reason=prep_err or "failed to prepare runner invocation",
                output_sha256=None,
            )
        rc, stdout, stderr, timed_out, spawn_err = red_proof_verifier._run_managed_test(
            cmd, cwd=tree_cwd, env=env, timeout_sec=timeout_sec
        )
    finally:
        for link_path in attached_links:
            cleanup_readonly_tree(link_path)

    combined = (stdout + "\n" + stderr).strip()
    output_sha256 = hashlib.sha256(combined.encode("utf-8", errors="replace")).hexdigest()
    clean_output = red_proof_verifier.ANSI_ESCAPE_RE.sub("", combined)
    lowered = clean_output.lower()

    if spawn_err:
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=rc,
            reason=f"spawn error: {spawn_err}",
            output_sha256=output_sha256,
        )
    if timed_out:
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=rc,
            reason=f"reproduction timed out after {timeout_sec:.1f}s",
            output_sha256=output_sha256,
        )
    if rc == 0:
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=0,
            reason="reproduction command passed (exit 0); expected failure",
            output_sha256=output_sha256,
        )
    if kind == "pytest" and rc in {2, 3, 4, 5}:
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=rc,
            reason=f"pytest exited with non-test-failure code {rc}",
            output_sha256=output_sha256,
        )
    for marker in red_proof_verifier.ENV_OR_IMPORT_ERROR_MARKERS:
        if marker in lowered:
            return _repro_result(
                verified=False,
                kind=kind,
                command=cmd_text,
                exit_code=rc,
                reason=f"reproduction hit environment/import/collection error ({marker!r})",
                output_sha256=output_sha256,
            )
    if kind == "pytest" and not red_proof_verifier.PYTEST_FAILED_RE.search(clean_output):
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=rc,
            reason="pytest output did not report an observed test failure count",
            output_sha256=output_sha256,
        )
    if kind == "vitest":
        if red_proof_verifier.VITEST_NO_TESTS_RE.search(lowered):
            return _repro_result(
                verified=False,
                kind=kind,
                command=cmd_text,
                exit_code=rc,
                reason="vitest reported no executed tests",
                output_sha256=output_sha256,
            )
        if not red_proof_verifier.VITEST_TESTS_FAILED_RE.search(lowered):
            return _repro_result(
                verified=False,
                kind=kind,
                command=cmd_text,
                exit_code=rc,
                reason="vitest output did not report an observed failing test count",
                output_sha256=output_sha256,
            )
    if expected_pat and expected_pat.lower() not in lowered:
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=rc,
            reason=f"expected_failure_pattern {expected_pat!r} not found in output",
            output_sha256=output_sha256,
        )
    return _repro_result(
        verified=True,
        kind=kind,
        command=cmd_text,
        exit_code=rc,
        reason="failing reproduction verified in frozen tree",
        output_sha256=output_sha256,
    )


MAX_GREP_FILE_BYTES = 10 * 1024 * 1024
MAX_GREP_MATCH_LINES = 200

_GREP_CHILD_SCRIPT = r"""import bisect, json, pathlib, re, sys
payload = json.loads(sys.stdin.read())
pattern = payload.get('pattern')
max_lines = int(payload.get('max_match_lines') or 200)
if not isinstance(pattern, str) or not pattern:
    sys.stdout.write(json.dumps({'error_kind': 'regex', 'error': 'invalid regex: empty pattern'}))
    sys.exit(2)
try:
    compiled = re.compile(pattern)
except (re.error, RecursionError) as exc:
    sys.stdout.write(json.dumps({'error_kind': 'regex', 'error': f'invalid regex: {exc}'}))
    sys.exit(2)
try:
    text = pathlib.Path(payload['path']).read_text(encoding='utf-8', errors='replace')
except OSError as exc:
    sys.stdout.write(json.dumps({'error_kind': 'io', 'error': str(exc)}))
    sys.exit(3)
lines = text.splitlines()
has_multiline = (
    any(tok in pattern for tok in ('\\n', '\\r', chr(10), chr(13), '(?s)', '(?m)'))
    or bool(re.search(r'\(\?[aiLmsux]*[ms]', pattern))
)
matches = []
if not has_multiline:
    try:
        for i, line in enumerate(lines, 1):
            if compiled.search(line):
                matches.append(f'{i}:{line}')
                if len(matches) >= max_lines:
                    break
    except RecursionError as exc:
        sys.stdout.write(json.dumps({'error_kind': 'regex', 'error': f'invalid regex: {exc}'}))
        sys.exit(2)
if not matches or has_multiline:
    try:
        ml_compiled = re.compile(pattern, re.MULTILINE)
    except (re.error, RecursionError) as exc:
        sys.stdout.write(json.dumps({'error_kind': 'regex', 'error': f'invalid regex: {exc}'}))
        sys.exit(2)
    lines_keep = text.splitlines(keepends=True)
    starts = []
    ends = []
    pos = 0
    for raw_ln in lines_keep:
        starts.append(pos)
        pos += len(raw_ln)
        ends.append(pos)
    matched_nums = set()
    try:
        if starts:
            for m in ml_compiled.finditer(text):
                ms, me = m.start(), m.end()
                if ms == me:
                    idx = bisect.bisect_right(starts, ms) - 1
                    if idx < 0:
                        idx = 0
                    if ms < ends[idx] or (idx == len(starts) - 1 and ms == ends[idx] and len(lines_keep[idx]) == len(lines[idx])):
                        matched_nums.add(idx + 1)
                else:
                    idx = bisect.bisect_right(ends, ms)
                    while idx < len(starts) and starts[idx] < me:
                        matched_nums.add(idx + 1)
                        if len(matched_nums) >= max_lines:
                            break
                        idx += 1
                if len(matched_nums) >= max_lines:
                    break
    except RecursionError as exc:
        sys.stdout.write(json.dumps({'error_kind': 'regex', 'error': f'invalid regex: {exc}'}))
        sys.exit(2)
    if matched_nums:
        matches = [f'{ln}:{lines[ln - 1]}' for ln in sorted(matched_nums)[:max_lines]]
sys.stdout.write(json.dumps({'matches': matches}))
"""


def _run_grep_subprocess(
    *,
    target: Path,
    pattern: str,
    frozen_tree: Path,
    timeout_sec: float,
) -> tuple[int | None, list[str], str | None, bool]:
    """Execute grep regex matching in an isolated child Python process bounded by timeout_sec."""
    if not isinstance(pattern, str) or not pattern:
        return None, [], "invalid regex: empty pattern", False
    env = red_proof_verifier._build_isolated_env(
        frozen_tree, frozen_tree, {"cwd_rel": ".", "env": {}}
    )
    stdin_payload = json.dumps(
        {
            "path": str(target),
            "pattern": pattern,
            "max_match_lines": MAX_GREP_MATCH_LINES,
        }
    )
    try:
        proc, job_handle = spawn_managed_process(
            [sys.executable, "-I", "-c", _GREP_CHILD_SCRIPT],
            cwd=str(frozen_tree),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
        )
    except (OSError, RuntimeError) as exc:
        return None, [], f"grep spawn error: {exc}", False

    terminated = False
    try:
        effective_timeout = timeout_sec if timeout_sec and timeout_sec > 0 else None
        stdout, stderr = proc.communicate(input=stdin_payload, timeout=effective_timeout)
        rc = proc.returncode if proc.returncode is not None else 1
    except subprocess.TimeoutExpired:
        terminated = True
        terminate_process_tree(proc, job_handle=job_handle)
        job_handle = None
        try:
            proc.communicate(timeout=1.0)
        except (subprocess.TimeoutExpired, OSError, ValueError):
            pass
        return 124, [], "grep reproduction timed out", True
    finally:
        if not terminated:
            terminate_process_tree(proc, job_handle=job_handle)
            job_handle = None
        close_job_handle(job_handle)

    try:
        parsed = json.loads(stdout) if stdout.strip() else {}
    except json.JSONDecodeError as exc:
        return rc, [], f"grep subprocess returned invalid JSON ({rc}): {exc}", False
    if not isinstance(parsed, dict):
        return rc, [], f"grep subprocess returned unexpected payload ({rc})", False
    if parsed.get("error"):
        return rc, [], str(parsed["error"]), False
    if rc != 0:
        err_detail = stderr.strip() or f"exit code {rc}"
        return rc, [], f"grep subprocess failed: {err_detail}", False
    raw_matches = parsed.get("matches")
    if not isinstance(raw_matches, list):
        return rc, [], "grep subprocess omitted matches list", False
    return 0, [str(m) for m in raw_matches], None, False


def _verify_static_assert_reproduction(
    cmd_text: str,
    expected_pat: str,
    *,
    frozen_tree: Path,
    timeout_sec: float,
) -> dict[str, Any]:
    if cmd_text == "arch_check":
        arch_script = frozen_tree / "harness" / "scripts" / "arch_check.py"
        if is_reparse_or_symlink(arch_script) or not arch_script.is_file():
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason="arch_check.py not found in frozen tree",
                output_sha256=None,
            )
        env = red_proof_verifier._build_isolated_env(
            frozen_tree, frozen_tree, {"cwd_rel": ".", "env": {}}
        )
        rc, stdout, stderr, timed_out, spawn_err = red_proof_verifier._run_managed_test(
            [sys.executable, str(arch_script), "--root", str(frozen_tree), "--json"],
            cwd=frozen_tree,
            env=env,
            timeout_sec=timeout_sec,
        )
        combined = (stdout + "\n" + stderr).strip()
        output_sha256 = hashlib.sha256(combined.encode("utf-8", errors="replace")).hexdigest()
        clean_output = red_proof_verifier.ANSI_ESCAPE_RE.sub("", combined)
        lowered = clean_output.lower()
        if spawn_err:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=rc,
                reason=f"arch_check spawn error: {spawn_err}",
                output_sha256=output_sha256,
            )
        if timed_out:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=rc,
                reason=f"arch_check timed out after {timeout_sec:.1f}s",
                output_sha256=output_sha256,
            )
        if rc == 0:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=0,
                reason="arch_check passed (exit 0); violation not reproduced",
                output_sha256=output_sha256,
            )
        if expected_pat and expected_pat.lower() not in lowered:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=rc,
                reason=f"expected_failure_pattern {expected_pat!r} not found in arch_check output",
                output_sha256=output_sha256,
            )
        return _repro_result(
            verified=True,
            kind="static_assert",
            command=cmd_text,
            exit_code=rc,
            reason="arch_check violation verified in frozen tree",
            output_sha256=output_sha256,
        )

    if cmd_text.startswith("grep:"):
        rest = cmd_text[len("grep:") :]
        if ":" not in rest:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason="malformed grep static_assert (expected 'grep:<rel_path>:<regex>')",
                output_sha256=None,
            )
        rel_raw, pattern = rest.split(":", 1)
        rel_posix = rel_raw.strip()
        if not rel_posix or not pattern:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason="grep static_assert requires non-empty path and regex pattern",
                output_sha256=None,
            )
        if (
            "\x00" in rel_posix
            or "\x00" in pattern
            or rel_posix.startswith(("/", "\\"))
            or red_proof_verifier.DRIVE_PREFIX_RE.match(rel_posix)
        ):
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=f"unsafe path in grep static_assert: {rel_posix!r}",
                output_sha256=None,
            )
        segments = re.split(r"[/\\]", rel_posix)
        if any(not seg or seg in {".", "..", ".git"} or ":" in seg for seg in segments):
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=f"unsafe path segment in grep static_assert: {rel_posix!r}",
                output_sha256=None,
            )
        frozen_resolved = frozen_tree.resolve()
        target = frozen_tree
        for seg in segments:
            target = target / seg
            if is_reparse_or_symlink(target):
                return _repro_result(
                    verified=False,
                    kind="static_assert",
                    command=cmd_text,
                    exit_code=None,
                    reason=f"refused symlink/reparse target in grep static_assert: {rel_posix!r}",
                    output_sha256=None,
                )
        if not target.resolve(strict=False).is_relative_to(frozen_resolved):
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=f"path escapes frozen tree in grep static_assert: {rel_posix!r}",
                output_sha256=None,
            )
        if not target.is_file():
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=f"target file not found in frozen tree: {rel_posix!r}",
                output_sha256=None,
            )
        try:
            target_size = target.stat().st_size
        except OSError as exc:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=f"failed reading target file {rel_posix!r}: {exc}",
                output_sha256=None,
            )
        if target_size > MAX_GREP_FILE_BYTES:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=None,
                reason=(
                    f"target file {rel_posix!r} exceeds grep size limit "
                    f"({target_size} > {MAX_GREP_FILE_BYTES} bytes)"
                ),
                output_sha256=None,
            )
        rc, matched_lines, grep_err, timed_out = _run_grep_subprocess(
            target=target,
            pattern=pattern,
            frozen_tree=frozen_tree,
            timeout_sec=timeout_sec,
        )
        if timed_out:
            res = _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=rc,
                reason="grep reproduction timed out",
                output_sha256=None,
            )
            res["error"] = "grep reproduction timed out"
            return res
        if grep_err:
            res = _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=rc,
                reason=f"failed running grep on {rel_posix!r}: {grep_err}",
                output_sha256=None,
            )
            res["error"] = grep_err
            return res
        if not matched_lines:
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=0,
                reason=f"grep pattern did not match in {rel_posix!r}",
                output_sha256=None,
            )
        match_blob = "\n".join(matched_lines)
        code_blob = "\n".join(
            ml.split(":", 1)[1] if ":" in ml else ml for ml in matched_lines
        )
        output_sha256 = hashlib.sha256(match_blob.encode("utf-8", errors="replace")).hexdigest()
        norm_expected_pat = expected_pat.replace("\r\n", "\n").replace("\r", "\n").lower()
        if norm_expected_pat and (
            norm_expected_pat not in match_blob.lower()
            and norm_expected_pat not in code_blob.lower()
        ):
            return _repro_result(
                verified=False,
                kind="static_assert",
                command=cmd_text,
                exit_code=0,
                reason=f"expected_failure_pattern {expected_pat!r} not found in grep matches",
                output_sha256=output_sha256,
            )
        return _repro_result(
            verified=True,
            kind="static_assert",
            command=cmd_text,
            exit_code=1,
            reason=f"grep matched {len(matched_lines)} line(s) in {rel_posix}",
            output_sha256=output_sha256,
        )

    return _repro_result(
        verified=False,
        kind="static_assert",
        command=cmd_text,
        exit_code=None,
        reason=f"disallowed static_assert command {cmd_text!r}",
        output_sha256=None,
    )


def _verify_finding_reproduction(
    repro: dict[str, Any] | None,
    *,
    frozen_tree: Path | None,
    repo_root: Path | None,
    timeout_sec: float = 60.0,
) -> dict[str, Any]:
    """Execute a finding's bounded reproduction inside ``frozen_tree``."""
    if repro is None or not isinstance(repro, dict):
        return _repro_result(
            verified=False,
            kind=None,
            command=None,
            exit_code=None,
            reason="missing reproduction",
            output_sha256=None,
        )
    raw_kind = repro.get("kind")
    kind = raw_kind if isinstance(raw_kind, str) else None
    raw_cmd = repro.get("command")
    cmd_text = raw_cmd.strip() if isinstance(raw_cmd, str) else ""
    raw_pat = repro.get("expected_failure_pattern")
    expected_pat = raw_pat.strip() if isinstance(raw_pat, str) else ""

    if not cmd_text:
        return _repro_result(
            verified=False,
            kind=kind,
            command=None,
            exit_code=None,
            reason="empty reproduction command",
            output_sha256=None,
        )
    if frozen_tree is None or not frozen_tree.is_dir():
        return _repro_result(
            verified=False,
            kind=kind,
            command=cmd_text,
            exit_code=None,
            reason="no frozen tree available for reproduction execution",
            output_sha256=None,
        )
    if kind in {"pytest", "vitest"}:
        return _verify_test_reproduction(
            kind,
            cmd_text,
            expected_pat,
            frozen_tree=frozen_tree,
            repo_root=repo_root,
            timeout_sec=timeout_sec,
        )
    if kind == "static_assert":
        return _verify_static_assert_reproduction(
            cmd_text,
            expected_pat,
            frozen_tree=frozen_tree,
            timeout_sec=timeout_sec,
        )
    return _repro_result(
        verified=False,
        kind=kind,
        command=cmd_text,
        exit_code=None,
        reason=f"unsupported reproduction kind {kind!r}",
        output_sha256=None,
    )


def consolidate_reviews(
    pass1_data: dict[str, Any] | None,
    pass2_data: dict[str, Any] | None,
    expected_sha: str,
    *,
    frozen_tree: Path | None = None,
    repo_root: Path | None = None,
    verify_reproduction: bool = True,
    repro_timeout_sec: float = 60.0,
    scope_freeze_base_sha: str | None = None,
    prior_reviews: Sequence[dict[str, Any]] | None = None,
    ledger_data: dict[str, Any] | None = None,
    backlog_out: Path | None = None,
    out_dir: Path | None = None,
    root_run_dir: Path | None = None,
    attempt_roots: Sequence[Path] | None = None,
    attempt_dirs: Sequence[Path | tuple[Path, str | None]] | None = None,
    write_backlog: bool = True,
) -> dict[str, Any]:
    """Consolidate two independent review passes on ``expected_sha``."""
    errors: list[str] = []
    if not is_hex_sha40(expected_sha):
        errors.append(f"Invalid expected_sha: must be 40-char lowercase hex, got {expected_sha!r}")
    if not isinstance(pass1_data, dict):
        errors.append("Pass 1 (correctness_and_tests) output is missing or invalid JSON.")
    if not isinstance(pass2_data, dict):
        errors.append("Pass 2 (security_and_invariants) output is missing or invalid JSON.")

    if not isinstance(pass1_data, dict) or not isinstance(pass2_data, dict):
        return {
            "revision_sha": expected_sha,
            "passes_completed": int(isinstance(pass1_data, dict)) + int(isinstance(pass2_data, dict)),
            "independent_contexts": False,
            "review_gate_status": "BLOCKED",
            "blocking_open_count": 0,
            "deferred_backlog_count": 0,
            "unsupported_count": 0,
            "advisory_count": 0,
            "scope_freeze_applied": False,
            "scope_freeze_base_sha": None,
            "backlog_path": None,
            "consolidated_findings": [],
            "test_quality_issues": [],
            "unverified_areas": [],
            "errors": errors,
        }

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    p1_schema_errors = validate_instance_against_schema(pass1_data, schema, path="$.pass1")
    p2_schema_errors = validate_instance_against_schema(pass2_data, schema, path="$.pass2")
    p1_semantic_errors = _validate_finding_semantics(pass1_data.get("findings"), pass_label="pass1")
    p2_semantic_errors = _validate_finding_semantics(pass2_data.get("findings"), pass_label="pass2")
    errors.extend(p1_schema_errors)
    errors.extend(p2_schema_errors)
    errors.extend(p1_semantic_errors)
    errors.extend(p2_semantic_errors)

    p1_sha = pass1_data.get("revision_sha")
    p2_sha = pass2_data.get("revision_sha")
    if not is_hex_sha40(p1_sha):
        errors.append(f"Pass 1 revision_sha is not a valid 40-char lowercase hex SHA: {p1_sha!r}")
    elif p1_sha != expected_sha:
        errors.append(f"Pass 1 revision_sha mismatch: expected {expected_sha}, got {p1_sha!r}")

    if not is_hex_sha40(p2_sha):
        errors.append(f"Pass 2 revision_sha is not a valid 40-char lowercase hex SHA: {p2_sha!r}")
    elif p2_sha != expected_sha:
        errors.append(f"Pass 2 revision_sha mismatch: expected {expected_sha}, got {p2_sha!r}")

    if pass1_data.get("verdict") == "BLOCKED":
        errors.append(f"Pass 1 reported BLOCKED: {pass1_data.get('summary', '')}")
    if pass2_data.get("verdict") == "BLOCKED":
        errors.append(f"Pass 2 reported BLOCKED: {pass2_data.get('summary', '')}")

    lens1 = pass1_data.get("lens")
    lens2 = pass2_data.get("lens")
    if lens1 != "correctness_and_tests":
        errors.append(f"Pass 1 lens must be 'correctness_and_tests', got {lens1!r}")
    if lens2 != "security_and_invariants":
        errors.append(f"Pass 2 lens must be 'security_and_invariants', got {lens2!r}")

    independent_contexts = bool(
        lens1 == "correctness_and_tests"
        and lens2 == "security_and_invariants"
        and not p1_schema_errors
        and not p2_schema_errors
    )

    if p1_schema_errors or p2_schema_errors or p1_semantic_errors or p2_semantic_errors:
        return {
            "revision_sha": expected_sha,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "passes_completed": 2,
            "independent_contexts": False,
            "pass1_verdict": pass1_data.get("verdict"),
            "pass2_verdict": pass2_data.get("verdict"),
            "review_gate_status": "BLOCKED",
            "blocking_open_count": 0,
            "deferred_backlog_count": 0,
            "unsupported_count": 0,
            "advisory_count": 0,
            "scope_freeze_applied": False,
            "scope_freeze_base_sha": None,
            "backlog_path": None,
            "consolidated_findings": [],
            "test_quality_issues": [],
            "unverified_areas": [],
            "errors": errors,
        }

    merged_by_key: dict[tuple[str, int, str, str], dict[str, Any]] = {}
    for pass_label, payload in (("pass1", pass1_data), ("pass2", pass2_data)):
        raw_findings = payload.get("findings")
        if not isinstance(raw_findings, list):
            continue
        for raw_finding in raw_findings:
            if not isinstance(raw_finding, dict):
                continue
            sev = str(raw_finding.get("severity", "")).lower()
            if sev not in SEVERITY_RANK:
                errors.append(f"{pass_label} finding {raw_finding.get('id', '?')!r} has invalid severity {sev!r}")
                continue
            key = _finding_dedup_key(raw_finding)
            is_blocking = sev in BLOCKING_SEVERITIES
            line_start = raw_finding.get("line_start") if is_strict_int(raw_finding.get("line_start")) else 0
            line_end = raw_finding.get("line_end") if is_strict_int(raw_finding.get("line_end")) else 0
            raw_repro = raw_finding.get("reproduction")
            if key not in merged_by_key:
                repro_candidates = [raw_repro] if raw_repro is not None else []
                merged_by_key[key] = {
                    "id": raw_finding.get("id", ""),
                    "severity": sev,
                    "blocking": is_blocking,
                    "status": "OPEN",
                    "detected_by": [pass_label],
                    "source_ids": [raw_finding.get("id", "")],
                    "category": raw_finding.get("category", ""),
                    "file": str(raw_finding.get("file", "")).replace("\\", "/"),
                    "line_start": line_start,
                    "line_end": line_end,
                    "title": raw_finding.get("title", ""),
                    "behavior_affected": raw_finding.get("behavior_affected", ""),
                    "trigger_condition": raw_finding.get("trigger_condition", ""),
                    "evidence": raw_finding.get("evidence", ""),
                    "verification_method": raw_finding.get("verification_method", ""),
                    "reproduction": raw_repro,
                    "_repro_candidates": repro_candidates,
                    "plan_ref": raw_finding.get("plan_ref", ""),
                }
            else:
                existing = merged_by_key[key]
                if pass_label not in existing["detected_by"]:
                    existing["detected_by"].append(pass_label)
                fid = raw_finding.get("id", "")
                if fid and fid not in existing["source_ids"]:
                    existing["source_ids"].append(fid)
                if SEVERITY_RANK.get(sev, 0) > SEVERITY_RANK.get(existing["severity"], 0):
                    existing["severity"] = sev
                    existing["blocking"] = sev in BLOCKING_SEVERITIES
                existing["line_end"] = max(existing["line_end"], line_end)
                ev = str(raw_finding.get("evidence", "")).strip()
                if ev and ev not in existing["evidence"]:
                    existing["evidence"] = f"{existing['evidence']}\n[{pass_label}] {ev}".strip()
                if raw_repro is not None:
                    if raw_repro not in existing["_repro_candidates"]:
                        existing["_repro_candidates"].append(raw_repro)
                    if existing.get("reproduction") is None:
                        existing["reproduction"] = raw_repro

    findings_list = sorted(
        merged_by_key.values(),
        key=lambda f: (-SEVERITY_RANK.get(f["severity"], 0), f["file"], f["line_start"]),
    )

    for f in findings_list:
        repro_candidates = f.pop("_repro_candidates", [])
        if f["severity"] in BLOCKING_SEVERITIES and verify_reproduction:
            candidates_to_try = repro_candidates or [f.get("reproduction")]
            repro_res: dict[str, Any] | None = None
            for cand_repro in candidates_to_try:
                cand_res = _verify_finding_reproduction(
                    cand_repro,
                    frozen_tree=frozen_tree,
                    repo_root=repo_root,
                    timeout_sec=repro_timeout_sec,
                )
                if repro_res is None:
                    repro_res = cand_res
                if cand_res["verified"] is True:
                    f["reproduction"] = cand_repro
                    repro_res = cand_res
                    break
            if repro_res is not None:
                f["reproduction_result"] = repro_res
                if repro_res["verified"] is True:
                    f["blocking"] = True
                    f["status"] = "OPEN"
                else:
                    f["blocking"] = False
                    f["status"] = "UNSUPPORTED"

    for label, payload in (("Pass 1", pass1_data), ("Pass 2", pass2_data)):
        if payload.get("verdict") == "CHANGES_REQUESTED":
            p_findings = payload.get("findings", [])
            has_blocking = any(
                isinstance(f, dict) and str(f.get("severity", "")).lower() in BLOCKING_SEVERITIES
                for f in p_findings
            )
            if not has_blocking:
                errors.append(
                    f"{label} reported CHANGES_REQUESTED without any blocking finding (critical/high/medium)."
                )

    prior_pkt_shas, _, prior_pkt_errs = _extract_packet_prior_g4_shas_with_errors(ledger_data)
    if prior_pkt_errs:
        errors.extend(prior_pkt_errs)
    norm_expected_sha = str(expected_sha).strip().lower()
    distinct_prior_shas = [s for s in prior_pkt_shas if s != norm_expected_sha]
    raw_g4_pkt = ledger_data.get("g4_rounds_in_packet", 0) if isinstance(ledger_data, dict) else 0
    g4_pkt = int(raw_g4_pkt) if is_strict_int(raw_g4_pkt) else 0

    candidate_prev_sha: str | None = None
    if not prior_pkt_errs:
        if scope_freeze_base_sha is not None:
            candidate_prev_sha = scope_freeze_base_sha
        elif isinstance(ledger_data, dict) and g4_pkt >= 1 and distinct_prior_shas:
            candidate_prev_sha = distinct_prior_shas[-1]

    scope_freeze_applied = False
    effective_sf_base_sha: str | None = None
    backlog_path_str: str | None = None
    generated_at_utc = datetime.now(timezone.utc).isoformat()

    if backlog_out is not None:
        explicit_target = _resolve_backlog_out_path(
            backlog_out=backlog_out,
            root_run_dir=root_run_dir,
            out_dir=out_dir,
        )
        if explicit_target is not None:
            safe_err = _validate_backlog_target_safe(
                explicit_target,
                frozen_tree,
                root_run_dir=root_run_dir,
                out_dir=out_dir,
                repo_root=repo_root,
            )
            if safe_err:
                errors.append(safe_err)

    if candidate_prev_sha is not None:
        backlog_target = _resolve_backlog_out_path(
            backlog_out=backlog_out,
            root_run_dir=root_run_dir,
            out_dir=out_dir,
        )
        if backlog_target is not None and backlog_out is None:
            safe_err = _validate_backlog_target_safe(
                backlog_target,
                frozen_tree,
                root_run_dir=root_run_dir,
                out_dir=out_dir,
                repo_root=repo_root,
            )
            if safe_err:
                errors.append(safe_err)
        diff_intervals, norm_prev, diff_err = _compute_scope_freeze_diff_intervals(
            repo_root or REPO_ROOT,
            candidate_prev_sha,
            expected_sha,
        )
        if diff_err:
            errors.append(diff_err)
        elif not errors and norm_prev is not None:
            all_prior_reviews: list[dict[str, Any]] = list(prior_reviews or ())
            explicit_prior_shas: set[str] = set()
            for rev in all_prior_reviews:
                if isinstance(rev, dict):
                    r_sha = rev.get("revision_sha")
                    if isinstance(r_sha, str) and HEX_SHA40_RE.fullmatch(r_sha.strip()):
                        explicit_prior_shas.add(r_sha.strip().lower())

            effective_attempt_roots: list[Path] = list(attempt_roots or ())
            if not effective_attempt_roots:
                if root_run_dir is not None:
                    effective_attempt_roots.append(root_run_dir / "attempts")
                elif out_dir is not None and out_dir.parent.name == "attempts":
                    effective_attempt_roots.append(out_dir.parent)

            found_prior_shas: set[str] = set()
            if (effective_attempt_roots or attempt_dirs) and distinct_prior_shas:
                discovered_reviews, found_prior_shas, disc_errs = _discover_packet_prior_reviews(
                    effective_attempt_roots,
                    set(distinct_prior_shas),
                    already_covered_shas=explicit_prior_shas,
                    attempt_dirs=attempt_dirs or (),
                )
                if disc_errs:
                    errors.extend(disc_errs)
                all_prior_reviews.extend(discovered_reviews)

            missing_prior_shas: list[str] = []
            if isinstance(ledger_data, dict) and distinct_prior_shas:
                covered_shas = explicit_prior_shas | found_prior_shas
                missing_prior_shas = list(
                    dict.fromkeys(sha for sha in distinct_prior_shas if sha not in covered_shas)
                )
                if missing_prior_shas:
                    errors.append(
                        "Missing valid prior consolidated-review.json for completed G4 round(s) "
                        f"in current packet_version: {', '.join(missing_prior_shas)}"
                    )

            if not errors:
                prior_findings = _collect_prior_findings(all_prior_reviews)
                deferred_candidates: list[dict[str, Any]] = []
                for f in findings_list:
                    if f.get("status") != "OPEN" or f.get("blocking") is not True:
                        continue
                    if _is_critical_prop_firm_or_secret_finding(f):
                        continue
                    if _matches_prior_finding(f, prior_findings):
                        continue
                    if _intersects_diff_intervals(f, diff_intervals):
                        continue
                    deferred_candidates.append(f)

                scope_freeze_applied = True
                effective_sf_base_sha = norm_prev
                for f in deferred_candidates:
                    f["status"] = "DEFERRED_BACKLOG"
                    f["blocking"] = False
                    f["deferred_reason"] = "outside_round2_fix_diff"

    blocking_open_count = sum(1 for f in findings_list if f["blocking"] and f["status"] == "OPEN")
    deferred_backlog_items = [f for f in findings_list if f["status"] == "DEFERRED_BACKLOG"]
    deferred_backlog_count = len(deferred_backlog_items)
    unsupported_count = sum(1 for f in findings_list if f["status"] == "UNSUPPORTED")
    advisory_count = sum(1 for f in findings_list if not f["blocking"])

    if deferred_backlog_items and not errors and effective_sf_base_sha is not None:
        backlog_target = _resolve_backlog_out_path(
            backlog_out=backlog_out,
            root_run_dir=root_run_dir,
            out_dir=out_dir,
        )
        if backlog_target is not None:
            if write_backlog:
                b_err = _persist_backlog_findings(
                    backlog_target,
                    deferred_backlog_items,
                    scope_freeze_base_sha=effective_sf_base_sha,
                    revision_sha=expected_sha,
                    deferred_at_utc=generated_at_utc,
                    frozen_tree=frozen_tree,
                    root_run_dir=root_run_dir,
                    out_dir=out_dir,
                    repo_root=repo_root,
                )
                if b_err:
                    errors.append(b_err)
                else:
                    backlog_path_str = str(backlog_target)
            else:
                backlog_path_str = str(backlog_target)

    p1_tqi = pass1_data.get("test_quality_issues") if isinstance(pass1_data.get("test_quality_issues"), list) else []
    p2_tqi = pass2_data.get("test_quality_issues") if isinstance(pass2_data.get("test_quality_issues"), list) else []
    p1_unv = pass1_data.get("unverified_areas") if isinstance(pass1_data.get("unverified_areas"), list) else []
    p2_unv = pass2_data.get("unverified_areas") if isinstance(pass2_data.get("unverified_areas"), list) else []

    test_issues = _dedup_ordered([*p1_tqi, *p2_tqi])
    unverified = _dedup_ordered([*p1_unv, *p2_unv])

    if errors:
        gate_status = "BLOCKED"
        scope_freeze_applied = False
        effective_sf_base_sha = None
        backlog_path_str = None
    elif blocking_open_count == 0:
        gate_status = "PASSED"
    else:
        gate_status = "CHANGES_REQUESTED"

    return {
        "revision_sha": expected_sha,
        "generated_at_utc": generated_at_utc,
        "passes_completed": 2,
        "independent_contexts": independent_contexts,
        "pass1_verdict": pass1_data.get("verdict"),
        "pass2_verdict": pass2_data.get("verdict"),
        "review_gate_status": gate_status,
        "blocking_open_count": blocking_open_count,
        "deferred_backlog_count": deferred_backlog_count,
        "unsupported_count": unsupported_count,
        "advisory_count": advisory_count,
        "scope_freeze_applied": scope_freeze_applied,
        "scope_freeze_base_sha": effective_sf_base_sha,
        "backlog_path": backlog_path_str,
        "consolidated_findings": findings_list,
        "test_quality_issues": test_issues,
        "unverified_areas": unverified,
        "errors": errors,
    }


def _dedup_ordered(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        clean = str(item).strip()
        if clean and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out


def render_consolidated_markdown(report: dict[str, Any]) -> str:
    """Format consolidated Codex Room review as readable markdown."""
    backend = report.get("review_backend", "codex")
    model = report.get("review_model")
    backend_label = f"`{backend}`" + (f" (`{model}`)" if model else "")
    if report.get("fallback_used"):
        reason = report.get("fallback_reason") or "codex_unavailable"
        backend_label += f" — fallback ({reason})"

    lines = [
        f"# Consolidated Codex Room Review — `{report['revision_sha'][:12]}`",
        "",
        f"- **Gate Status**: `{report['review_gate_status']}`",
        f"- **Revision SHA**: `{report['revision_sha']}`",
        f"- **Review Backend**: {backend_label}",
        (
            f"- **Passes Completed**: `{report['passes_completed']}` "
            f"(independent contexts: `{report['independent_contexts']}`)"
        ),
        f"- **Blocking Open Findings**: `{report['blocking_open_count']}`",
        f"- **Deferred Backlog Findings**: `{report.get('deferred_backlog_count', 0)}`",
        f"- **Unsupported (Non-Blocking) Findings**: `{report.get('unsupported_count', 0)}`",
        f"- **Advisory Findings**: `{report['advisory_count']}`",
        f"- **Scope Freeze Applied**: `{bool(report.get('scope_freeze_applied', False))}`",
    ]
    if report.get("scope_freeze_base_sha"):
        lines.append(f"- **Scope Freeze Base SHA**: `{report['scope_freeze_base_sha']}`")
    if report.get("backlog_path"):
        lines.append(f"- **Backlog Path**: `{report['backlog_path']}`")
    if report.get("pass1_backend") or report.get("pass2_backend"):
        p1_b = report.get("pass1_backend") or "none"
        p1_m = report.get("pass1_model") or "none"
        p2_b = report.get("pass2_backend") or "none"
        p2_m = report.get("pass2_model") or "none"
        lines.append(f"- **Pass Attribution**: pass1=`{p1_b}:{p1_m}`, pass2=`{p2_b}:{p2_m}`")
    if report.get("reused_passes"):
        lines.append(f"- **Reused Passes**: `{', '.join(report['reused_passes'])}`")
    if report.get("exhausted_quota_pools"):
        pools = ", ".join(report["exhausted_quota_pools"])
        lines.append(f"- **Exhausted Quota Pools**: `{pools}`")
    lines.append("")
    if report["errors"]:
        lines.append("## Errors / Blockers")
        for err in report["errors"]:
            lines.append(f"- {err}")
        lines.append("")

    if report["consolidated_findings"]:
        lines.extend(
            [
                "## Consolidated Findings",
                "",
                "| ID | Severity | Blocking | Location | Detected By | Title | Status |",
                "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
            ]
        )
        for f in report["consolidated_findings"]:
            loc = f"`{f['file']}:{f['line_start']}-{f['line_end']}`"
            det = ", ".join(f["detected_by"])
            lines.append(
                f"| {f['id']} | `{f['severity']}` | {f['blocking']} | {loc} | {det} | {f['title']} | `{f['status']}` |"
            )
        unsupported_items = [
            f for f in report["consolidated_findings"] if f.get("status") == "UNSUPPORTED"
        ]
        if unsupported_items:
            lines.extend(["", "### Unsupported Findings (Non-Blocking Advisory)", ""])
            for uf in unsupported_items:
                repro_res = uf.get("reproduction_result") or {}
                reason = repro_res.get("reason") or "unverified reproduction"
                lines.append(f"- `{uf['id']}` (`{uf['severity']}`): {reason}")
        deferred_items = [
            f for f in report["consolidated_findings"] if f.get("status") == "DEFERRED_BACKLOG"
        ]
        if deferred_items:
            lines.extend(["", "### Deferred Backlog Findings (Scope Freeze)", ""])
            for df in deferred_items:
                reason = df.get("deferred_reason") or "outside_round2_fix_diff"
                lines.append(
                    f"- `{df['id']}` (`{df['severity']}`, `{df['file']}:{df['line_start']}`): {reason}"
                )
        lines.append("")

    if report["test_quality_issues"]:
        lines.append("## Test Quality Issues")
        for item in report["test_quality_issues"]:
            lines.append(f"- {item}")
        lines.append("")

    if report["unverified_areas"]:
        lines.append("## Unverified Areas")
        for item in report["unverified_areas"]:
            lines.append(f"- {item}")
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def _run_subprocess_with_watchdog(
    cmd: list[str],
    *,
    pass_name: str,
    timeout_sec: float,
    idle_timeout_sec: float,
    stdin_text: str | None = None,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    active_pid_path: Path | None = None,
    raw_log_path: Path | None = None,
    stderr_log_path: Path | None = None,
) -> tuple[int, list[str], list[str], str | None]:
    """Run a review subprocess with activity-based idle timeout and hard ceiling."""
    try:
        proc, job_handle = spawn_managed_process(
            cmd,
            stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            env=env,
            cwd=str(cwd) if cwd else None,
        )
    except RuntimeError as exc:
        return 1, [], [f"{exc}\n"], str(exc)

    stdout_lines: list[str] = []
    stderr_lines: list[str] = []
    activity_lock = threading.Lock()
    started_at = time.monotonic()
    last_activity = started_at
    raw_fh: Any = None
    stderr_fh: Any = None
    termination_reason: str | None = None
    terminated = False
    raw_write_error: list[str] = []
    stderr_write_error: list[str] = []

    def _touch_activity() -> None:
        nonlocal last_activity
        with activity_lock:
            last_activity = time.monotonic()

    def _write_stdin() -> None:
        if proc.stdin is None or stdin_text is None:
            return
        try:
            proc.stdin.write(stdin_text)
            proc.stdin.flush()
        except OSError:
            pass
        finally:
            try:
                proc.stdin.close()
            except OSError:
                pass

    def _pump_stream(
        stream: Any,
        bucket: list[str],
        log_fh: Any = None,
        *,
        is_raw_log: bool = False,
    ) -> None:
        if stream is None:
            return
        try:
            for line in iter(stream.readline, ""):
                bucket.append(line)
                if log_fh is not None:
                    try:
                        log_fh.write(line)
                        log_fh.flush()
                    except (OSError, ValueError) as exc:
                        if is_raw_log:
                            with activity_lock:
                                if not raw_write_error:
                                    raw_write_error.append(str(exc))
                            break
                        with activity_lock:
                            if not stderr_write_error:
                                stderr_write_error.append(str(exc))
                _touch_activity()
        except OSError:
            pass
        finally:
            try:
                stream.close()
            except OSError:
                pass

    try:
        if active_pid_path is not None:
            _, child_ct = get_process_identity(proc.pid)
            task_runner._atomic_write_json(
                active_pid_path,
                {
                    "pid": proc.pid,
                    "process_create_time": child_ct,
                    "pass_name": pass_name,
                },
            )
        if raw_log_path is not None:
            raw_log_path.parent.mkdir(parents=True, exist_ok=True)
            raw_fh = raw_log_path.open("w", encoding="utf-8")
        if stderr_log_path is not None:
            stderr_log_path.parent.mkdir(parents=True, exist_ok=True)
            stderr_fh = stderr_log_path.open("w", encoding="utf-8")

        writer_thread = (
            threading.Thread(target=_write_stdin, daemon=True)
            if stdin_text is not None
            else None
        )
        stdout_thread = threading.Thread(
            target=_pump_stream,
            args=(proc.stdout, stdout_lines, raw_fh),
            kwargs={"is_raw_log": True},
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=_pump_stream,
            args=(proc.stderr, stderr_lines, stderr_fh),
            kwargs={"is_raw_log": False},
            daemon=True,
        )
        if writer_thread is not None:
            writer_thread.start()
        stdout_thread.start()
        stderr_thread.start()

        while proc.poll() is None or stdout_thread.is_alive() or stderr_thread.is_alive():
            now = time.monotonic()
            with activity_lock:
                idle_elapsed = now - last_activity
                raw_err_msg = raw_write_error[0] if raw_write_error else None
            total_elapsed = now - started_at

            if raw_err_msg is not None:
                termination_reason = (
                    f"[codex_room_review] pass={pass_name} terminated: "
                    f"raw_log_write_failed: {raw_err_msg}\n"
                )
                terminate_process_tree(proc, job_handle=job_handle)
                job_handle = None
                terminated = True
                break
            if idle_timeout_sec > 0 and idle_elapsed >= idle_timeout_sec:
                termination_reason = (
                    f"[codex_room_review] pass={pass_name} terminated: "
                    f"idle_timeout={idle_timeout_sec:.1f}s (total={total_elapsed:.1f}s)\n"
                )
                terminate_process_tree(proc, job_handle=job_handle)
                job_handle = None
                terminated = True
                break
            if timeout_sec > 0 and total_elapsed >= timeout_sec:
                termination_reason = (
                    f"[codex_room_review] pass={pass_name} terminated: "
                    f"total_timeout={timeout_sec:.1f}s (idle={idle_elapsed:.1f}s)\n"
                )
                terminate_process_tree(proc, job_handle=job_handle)
                job_handle = None
                terminated = True
                break
            time.sleep(0.05)

        if writer_thread is not None:
            writer_thread.join(timeout=2.0)
        stdout_thread.join(timeout=2.0)
        stderr_thread.join(timeout=2.0)

        with activity_lock:
            if raw_write_error:
                termination_reason = (
                    f"[codex_room_review] pass={pass_name} terminated: "
                    f"raw_log_write_failed: {raw_write_error[0]}\n"
                )

        if termination_reason:
            stderr_lines.append(termination_reason)
            if stderr_fh is not None:
                try:
                    stderr_fh.write(termination_reason)
                    stderr_fh.flush()
                except (OSError, ValueError):
                    pass
    finally:
        for log_fh in (raw_fh, stderr_fh):
            if log_fh is not None:
                try:
                    log_fh.close()
                except OSError:
                    pass
        if not terminated and proc.poll() is None:
            terminate_process_tree(proc, job_handle=job_handle)
            job_handle = None
        if proc.poll() is None:
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass
        close_job_handle(job_handle)
        if active_pid_path is not None and proc.poll() is not None:
            try:
                active_pid_path.unlink(missing_ok=True)
            except OSError:
                pass

    return proc.returncode if proc.returncode is not None else 1, stdout_lines, stderr_lines, termination_reason


def _record_pass_exec_meta(
    out_dir: Path, pass_name: str, rc: int, termination_reason: str | None
) -> None:
    with _PASS_EXEC_META_LOCK:
        _PASS_EXEC_META[(str(out_dir.resolve()), pass_name)] = (rc, termination_reason)


def _pop_pass_exec_meta(out_dir: Path, pass_name: str) -> tuple[int, str | None]:
    with _PASS_EXEC_META_LOCK:
        return _PASS_EXEC_META.pop((str(out_dir.resolve()), pass_name), (1, None))


def _run_codex_pass(
    codex_prefix: list[str],
    role: str,
    runtime_dir: Path,
    repo_root: Path,
    schema_path: Path,
    prompt_text: str,
    out_dir: Path,
    pass_name: str,
    model: str | None,
    timeout_sec: float,
    idle_timeout_sec: float = DEFAULT_CODEX_IDLE_TIMEOUT_SEC,
) -> dict[str, Any] | None:
    pass_json = out_dir / f"{pass_name}.json"
    raw_jsonl = out_dir / f"{pass_name}.raw.jsonl"
    stderr_log = out_dir / f"{pass_name}.stderr.log"

    cmd = [
        *codex_prefix,
        "exec",
        "-s",
        "read-only",
        "--skip-git-repo-check",
        "--ephemeral",
        "-C",
        str(repo_root),
        "--output-schema",
        str(schema_path),
        "-o",
        str(pass_json),
        "--json",
    ]
    if model:
        cmd.extend(["-m", model])
    cmd.append("-")

    env = dict(os.environ)
    env["CODEX_HOME"] = str(runtime_dir)

    rc, stdout_lines, stderr_lines, termination_reason = _run_subprocess_with_watchdog(
        cmd,
        pass_name=pass_name,
        timeout_sec=timeout_sec,
        idle_timeout_sec=idle_timeout_sec,
        stdin_text=prompt_text,
        env=env,
        active_pid_path=out_dir / f".active-pass-{pass_name}.pid.json",
        raw_log_path=raw_jsonl,
        stderr_log_path=stderr_log,
    )

    if not raw_jsonl.is_file():
        raw_jsonl.write_text("".join(stdout_lines), encoding="utf-8")
    if not stderr_log.is_file():
        stderr_log.write_text("".join(stderr_lines), encoding="utf-8")
    _record_pass_exec_meta(out_dir, pass_name, rc, termination_reason)

    if termination_reason is not None or rc != 0 or not pass_json.is_file():
        return None
    try:
        return json.loads(pass_json.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None


def _build_agy_cli_prompt(prompt_text: str, prompt_file: Path) -> str:
    """Build a strictly read-only CLI prompt for `agy -p`, avoiding Windows argv limits."""
    readonly_prefix = (
        "STRICT READ-ONLY INDEPENDENT REVIEW PASS (HEADLESS MODE). "
        "Do NOT create, edit, delete, or modify any files, do NOT spawn subagents, "
        "and NEVER invoke any shell, terminal, or command execution tool (headless mode auto-denies all shell commands). "
        "Use ONLY built-in read-only file/search tools (read_file, grep/search, find/list); "
        "all commit SHA, diff stat, and changed-file metadata are already provided in the prompt. "
        "Return ONLY valid JSON matching the provided schema.\n\n"
    )
    if len(prompt_text) <= AGY_INLINE_PROMPT_CHAR_LIMIT:
        return readonly_prefix + prompt_text
    return (
        readonly_prefix
        + f"Read and execute the complete review instructions from `{prompt_file}` using ONLY read-only file/search tools "
        + "(never call shell/command tools), then return ONLY the final JSON object matching the provided schema."
    )


def _run_agy_pass(
    agy_prefix: list[str],
    role: str,
    repo_root: Path,
    schema_path: Path,
    prompt_text: str,
    prompt_file: Path,
    out_dir: Path,
    pass_name: str,
    model: str,
    timeout_sec: float,
    idle_timeout_sec: float = DEFAULT_AGY_IDLE_TIMEOUT_SEC,
) -> dict[str, Any] | None:
    """Run one isolated read-only review pass via Antigravity CLI (`agy`)."""
    pass_json = out_dir / f"{pass_name}.json"
    raw_jsonl = out_dir / f"{pass_name}.raw.jsonl"
    stderr_log = out_dir / f"{pass_name}.stderr.log"

    cli_prompt = _build_agy_cli_prompt(prompt_text, prompt_file)
    cmd = [
        *agy_prefix,
        "--sandbox",
        "--mode",
        "plan",
        "--model",
        model,
        "--output-format",
        "stream-json",
        "--json-schema",
        str(schema_path),
        "-p",
        cli_prompt,
    ]

    rc, stdout_lines, stderr_lines, termination_reason = _run_subprocess_with_watchdog(
        cmd,
        pass_name=f"{pass_name}:agy",
        timeout_sec=timeout_sec,
        idle_timeout_sec=idle_timeout_sec,
        stdin_text=None,
        cwd=repo_root,
        active_pid_path=out_dir / f".active-pass-{pass_name}.pid.json",
        raw_log_path=raw_jsonl,
        stderr_log_path=stderr_log,
    )

    if not raw_jsonl.is_file():
        raw_jsonl.write_text("".join(stdout_lines), encoding="utf-8")
    if not stderr_log.is_file():
        stderr_log.write_text("".join(stderr_lines), encoding="utf-8")
    _record_pass_exec_meta(out_dir, pass_name, rc, termination_reason)

    if termination_reason is not None or rc != 0:
        return None
    parsed = _extract_agy_structured_output(stdout_lines)
    if not isinstance(parsed, dict):
        return None
    pass_json.write_text(json.dumps(parsed, indent=2) + "\n", encoding="utf-8")
    return parsed


def _execute_two_passes(
    runner: Any,
    pass1_kwargs: dict[str, Any],
    pass2_kwargs: dict[str, Any],
    *,
    sequential: bool,
    stagger_sec: float = 0.0,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    if sequential:
        return runner(**pass1_kwargs), runner(**pass2_kwargs)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        fut1 = pool.submit(runner, **pass1_kwargs)
        if stagger_sec > 0:
            time.sleep(stagger_sec)
        fut2 = pool.submit(runner, **pass2_kwargs)
        return fut1.result(), fut2.result()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run 2-pass Codex Room independent code review.")
    parser.add_argument("--commit", default="HEAD", help="Immutable commit SHA or ref to review.")
    parser.add_argument("--base", default=None, help="Optional base commit SHA for diff context.")
    parser.add_argument("--task-id", default="adhoc", help="Task identifier for run folder naming.")
    parser.add_argument(
        "--attempt-id",
        default=None,
        help="Optional unique attempt ID for write-once run dir.",
    )
    parser.add_argument("--task-packet", type=Path, default=None, help="Path to Task Packet md.")
    parser.add_argument(
        "--ledger",
        type=Path,
        default=None,
        help="Optional task ledger.json path for G4 cap & budget enforcement.",
    )
    parser.add_argument(
        "--require-ledger",
        action="store_true",
        help="Fail closed (BLOCKED, exit 2) if ledger.json cannot be resolved.",
    )
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument(
        "--resume-from",
        type=Path,
        default=None,
        help="Prior review output directory to reuse provenance-verified passes from.",
    )
    parser.add_argument("--runtime-root", type=Path, default=Path.home() / ".codex-runtime")
    parser.add_argument(
        "--model",
        type=str,
        default=None,
        help="Optional explicit model override for active backend.",
    )
    parser.add_argument(
        "--backend",
        choices=("auto", "codex", "agy"),
        default="auto",
        help=(
            "Review backend: 'auto' (prioritize Codex CLI, fallback to qualified_routes "
            "on confirmed quota exhaustion), 'codex' (Codex CLI only), or 'agy' (AGY CLI)."
        ),
    )
    parser.add_argument(
        "--codex-route",
        choices=("auto", "ai_quota", "native"),
        default="auto",
        help="Codex login route selection (auto, ai_quota, or native).",
    )
    parser.add_argument(
        "--allow-api-key-login",
        action="store_true",
        help="Explicitly allow an API-key login for this run (blocked until handover is proven).",
    )
    parser.add_argument(
        "--fallback-model",
        type=str,
        default=None,
        help=(
            "Explicit Antigravity CLI fallback model override (bypasses "
            "qualified_routes when set on --backend auto)."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_PASS_TIMEOUT_SEC,
        help="Hard wall-clock safety ceiling per pass in seconds (0 disables). Default: 1800.",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=DEFAULT_CODEX_IDLE_TIMEOUT_SEC,
        help=(
            "Default: 270 for codex; agy enforces >=630 floor when >=180 "
            "unless --agy-idle-timeout is set."
        ),
    )
    parser.add_argument(
        "--agy-idle-timeout",
        type=float,
        default=None,
        help="Optional AGY pass idle watchdog timeout override in seconds (>= 0; 0 disables).",
    )
    parser.add_argument(
        "--max-transient-retries",
        type=int,
        default=None,
        help="Optional override for max transient retries per provider pass (>= 0).",
    )
    parser.add_argument(
        "--sequential",
        action="store_true",
        help="Run pass1 and pass2 sequentially instead of in parallel.",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--consolidate-only",
        nargs=2,
        metavar=("PASS1_JSON", "PASS2_JSON"),
        type=Path,
        default=None,
    )
    parser.add_argument(
        "--frozen-tree",
        type=Path,
        default=None,
        help="Optional frozen snapshot directory for reproduction verification in --consolidate-only.",
    )
    parser.add_argument(
        "--scope-freeze-base-sha",
        type=str,
        default=None,
        help="Optional prior G4 candidate SHA for Round 2+ scope freeze diff.",
    )
    parser.add_argument(
        "--prior-review",
        action="append",
        type=Path,
        default=None,
        help="Repeatable path to prior consolidated-review.json in the same packet_version.",
    )
    parser.add_argument(
        "--backlog-out",
        type=Path,
        default=None,
        help="Optional output path for deferred backlog-findings.json (never inside frozen_tree).",
    )
    parser.add_argument("--fail-on-blocking", action="store_true")
    return parser


def _merge_prior_pass_findings(
    fallback_payload: dict[str, Any] | None,
    prior_payload: dict[str, Any] | None,
    expected_sha: str,
) -> dict[str, Any] | None:
    """Preserve findings/issues from a completed Codex pass when falling back to agy."""
    if not isinstance(prior_payload, dict):
        return fallback_payload
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    if validate_instance_against_schema(prior_payload, schema):
        return prior_payload
    if str(prior_payload.get("revision_sha", "")).strip() != expected_sha:
        return prior_payload
    if prior_payload.get("verdict") == "BLOCKED":
        return prior_payload

    prior_findings = list(prior_payload.get("findings", []))
    prior_has_blocking = any(
        str(f.get("severity", "")).lower() in BLOCKING_SEVERITIES
        for f in prior_findings
        if isinstance(f, dict)
    )
    if prior_payload.get("verdict") == "CHANGES_REQUESTED" and not prior_has_blocking:
        return prior_payload
    if not isinstance(fallback_payload, dict):
        return prior_payload

    merged = dict(fallback_payload)
    fb_findings = list(fallback_payload.get("findings", []))
    merged["findings"] = [*prior_findings, *fb_findings]
    merged["test_quality_issues"] = _dedup_ordered(
        [*prior_payload.get("test_quality_issues", []), *fallback_payload.get("test_quality_issues", [])]
    )
    merged["unverified_areas"] = _dedup_ordered(
        [*prior_payload.get("unverified_areas", []), *fallback_payload.get("unverified_areas", [])]
    )
    has_blocking = any(
        str(f.get("severity", "medium")).lower() in BLOCKING_SEVERITIES
        for f in merged["findings"]
    )
    if merged.get("verdict") == "APPROVE" and has_blocking:
        merged["verdict"] = "CHANGES_REQUESTED"
    return merged


def _write_once_outputs(out_dir: Path, report: dict[str, Any]) -> bool:
    """Write consolidated-review.json and .md exclusively, cleaning up partial files."""
    json_path = out_dir / "consolidated-review.json"
    md_path = out_dir / "consolidated-review.md"
    created_files: list[Path] = []
    try:
        with json_path.open("x", encoding="utf-8") as fh:
            created_files.append(json_path)
            fh.write(json.dumps(report, indent=2) + "\n")
        with md_path.open("x", encoding="utf-8") as fh:
            created_files.append(md_path)
            fh.write(render_consolidated_markdown(report))
        return True
    except FileExistsError as exc:
        for partial in created_files:
            partial.unlink(missing_ok=True)
        existing = exc.filename or json_path
        print(
            f"[codex_room_review] Write-once refusal: {existing} already exists.",
            file=sys.stderr,
        )
        return False
    except OSError as exc:
        for partial in created_files:
            partial.unlink(missing_ok=True)
        err_msg = f"Failed to write consolidated review outputs in {out_dir}: {exc}"
        report["review_gate_status"] = "BLOCKED"
        if err_msg not in report.setdefault("errors", []):
            report["errors"].append(err_msg)
        print(f"[codex_room_review] BLOCKED: {err_msg}", file=sys.stderr)
        return False


def _call_verify_role(role: str, runtime_root: Path, repo_root: Path) -> dict[str, Any]:
    sig = inspect.signature(verify_role)
    has_kw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD or p.name == "repo_root"
        for p in sig.parameters.values()
    )
    if has_kw:
        return verify_role(role, runtime_root, repo_root=repo_root)
    return verify_role(role, runtime_root)


_ORIG_RESOLVE_CODEX_COMMAND = resolve_codex_command
_ORIG_RUN_CODEX_PASS = _run_codex_pass
_ORIG_CALL_VERIFY_ROLE = _call_verify_role
_ORIG_VERIFY_ROLE = verify_role


def _should_enforce_g4_caps(
    args: argparse.Namespace,
    out_dir: Path,
    git_top: Path,
) -> bool:
    if args.dry_run or args.consolidate_only is not None:
        return False
    packet_candidate = args.task_packet or (
        git_top / "harness" / "runs" / args.task_id / "packet.md"
    )
    is_exempt_id = args.task_id == "adhoc" or str(args.task_id).startswith("canary-")
    if (
        args.ledger is None
        and not args.require_ledger
        and is_exempt_id
        and out_dir.parent.name != "attempts"
        and task_runner.extract_root_task_id(task_packet=packet_candidate) is None
        and task_runner.find_ledger_path_for_task(
            args.task_id, repo_root=git_top, task_packet=packet_candidate
        )
        is None
    ):
        return False
    return True


def _resolve_scope_freeze_context(
    args: argparse.Namespace,
    *,
    git_top: Path,
    out_dir: Path,
    ledger_path: Path | None = None,
    tracker_path: Path | None = None,
) -> tuple[
    dict[str, Any] | None,
    Path | None,
    list[Path],
    list[tuple[Path, str | None]],
    str | None,
]:
    """Load optional ledger and derive root_run_dir, attempt_roots, and tracker attempt_dirs for H2."""
    eff_ledger_path = ledger_path or _resolve_g4_ledger_path(args, git_top)
    if args.ledger is not None and (eff_ledger_path is None or not eff_ledger_path.is_file()):
        return None, None, [], [], f"Ledger not found at {args.ledger}."

    ledger_data: dict[str, Any] | None = None
    if eff_ledger_path is not None and eff_ledger_path.is_file():
        try:
            ledger_data = task_runner.load_ledger(eff_ledger_path, repo_root=git_top)
        except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            return None, None, [], [], f"Invalid ledger.json at {eff_ledger_path}: {exc}"

    root_id: str | None = None
    if isinstance(ledger_data, dict) and isinstance(ledger_data.get("root_task_id"), str):
        root_id = str(ledger_data["root_task_id"]).strip() or None
    if root_id is None:
        packet_cand = args.task_packet or (git_top / "harness" / "runs" / args.task_id / "packet.md")
        root_id = task_runner.extract_root_task_id(task_packet=packet_cand)

    if eff_ledger_path is not None:
        root_run_dir: Path | None = eff_ledger_path.parent
    elif tracker_path is not None:
        root_run_dir = tracker_path.parent
    elif out_dir.parent.name == "attempts":
        root_run_dir = out_dir.parent.parent
    else:
        runs_root = (git_top / "harness" / "runs").resolve(strict=False)
        out_res = out_dir.resolve(strict=False)
        if out_res.is_relative_to(runs_root) and out_res != runs_root:
            rel_parts = out_res.relative_to(runs_root).parts
            root_run_dir = git_top / "harness" / "runs" / rel_parts[0]
        else:
            root_run_dir = None

    raw_roots: list[Path] = [git_top / "harness" / "runs" / args.task_id / "attempts"]
    tracker_candidates: list[Path] = [git_top / "harness" / "runs" / args.task_id / "g4-tracker.json"]
    if eff_ledger_path is not None:
        raw_roots.append(eff_ledger_path.parent / "attempts")
        tracker_candidates.append(eff_ledger_path.parent / "g4-tracker.json")
    if tracker_path is not None:
        raw_roots.append(tracker_path.parent / "attempts")
        tracker_candidates.append(tracker_path)
    if out_dir.parent.name == "attempts":
        raw_roots.append(out_dir.parent)
    if root_id:
        raw_roots.append(git_top / "harness" / "runs" / root_id / "attempts")
        tracker_candidates.append(git_top / "harness" / "runs" / root_id / "g4-tracker.json")
        for sib_dir in task_runner.discover_child_runs_for_root(root_id, repo_root=git_top):
            raw_roots.append(sib_dir / "attempts")
            tracker_candidates.append(sib_dir / "g4-tracker.json")

    attempt_roots: list[Path] = []
    seen: set[str] = set()
    for p in raw_roots:
        key = os.path.abspath(p)
        if key not in seen:
            seen.add(key)
            attempt_roots.append(Path(key))

    attempt_dirs: list[tuple[Path, str | None]] = []
    seen_trk: set[str] = set()
    seen_att_dirs: set[tuple[str, str | None]] = set()
    for trk_p in tracker_candidates:
        trk_key = os.path.abspath(trk_p)
        if trk_key in seen_trk:
            continue
        seen_trk.add(trk_key)
        if is_reparse_or_symlink(trk_p) or not trk_p.is_file():
            continue
        trk_obj = task_runner._read_optional_json_dict(trk_p)
        if not isinstance(trk_obj, dict):
            continue
        tracker_entries: list[tuple[str, dict[str, Any]]] = []
        comp_map = trk_obj.get("completed_attempts")
        if isinstance(comp_map, dict):
            for raw_out, ent in comp_map.items():
                if (
                    isinstance(raw_out, str)
                    and isinstance(ent, dict)
                    and not raw_out.startswith(("attempt:", "in-flight:"))
                ):
                    tracker_entries.append((raw_out, ent))
        att_map = trk_obj.get("attempts")
        if isinstance(att_map, dict):
            for ent in att_map.values():
                if isinstance(ent, dict) and isinstance(ent.get("out_dir"), str):
                    tracker_entries.append((ent["out_dir"], ent))
        for raw_out, ent in tracker_entries:
            cand = ent.get("candidate_sha")
            norm_c = (
                cand.strip().lower()
                if isinstance(cand, str) and HEX_SHA40_RE.fullmatch(cand.strip())
                else None
            )
            norm_out_path, reparse_comp = _normalize_attempt_dir_path(Path(raw_out))
            d_key = (
                os.path.normcase(os.path.abspath(norm_out_path))
                if reparse_comp is None
                else str(norm_out_path),
                norm_c,
            )
            if d_key not in seen_att_dirs:
                seen_att_dirs.add(d_key)
                attempt_dirs.append((norm_out_path, norm_c))

    return ledger_data, root_run_dir, attempt_roots, attempt_dirs, None


def _resolve_g4_ledger_path(args: argparse.Namespace, git_top: Path) -> Path | None:
    if args.ledger is not None:
        return args.ledger.resolve()
    packet_candidate = args.task_packet or (
        git_top / "harness" / "runs" / args.task_id / "packet.md"
    )
    return task_runner.find_ledger_path_for_task(
        args.task_id, repo_root=git_top, task_packet=packet_candidate
    )


def _seed_tracker_from_union(
    tracker: dict[str, Any], union: dict[str, Any], now_iso: str
) -> bool:
    """Snapshot legacy residuals, seed discovered attempt dirs, and recompute counts."""
    changed = False
    imp_rounds = task_runner._extract_legacy_rounds_by_source(tracker)
    imp_sha = task_runner._extract_legacy_nested_by_source(
        tracker,
        imported_key="imported_legacy_sha",
        counts_key="sha_invocations",
        keyed_fn=task_runner._keyed_tracker_sha_dirs,
    )
    if imp_rounds and tracker.get("imported_legacy_rounds") != imp_rounds:
        tracker["imported_legacy_rounds"] = imp_rounds
        changed = True
    if imp_sha and tracker.get("imported_legacy_sha") != imp_sha:
        tracker["imported_legacy_sha"] = imp_sha
        changed = True

    completed_map = tracker.setdefault("completed_attempts", {})
    for norm_dir, meta in union.get("discovered_entries", {}).items():
        existing = completed_map.get(norm_dir)
        existing_st = existing.get("status") if isinstance(existing, dict) else None
        if existing is None or (
            existing_st == "IN_PROGRESS" and meta.get("status") != "IN_PROGRESS"
        ):
            completed_map[norm_dir] = {
                "candidate_sha": meta.get("candidate_sha"),
                "status": meta.get("status"),
                "completed_at_utc": now_iso,
                "seeded_from_fs": True,
            }
            changed = True

    inv_map = tracker.setdefault("sha_invocations", {})
    all_shas: set[str] = {str(k) for k in inv_map}
    for sec in ("completed_attempts", "attempts", "in_flight"):
        sec_map = tracker.get(sec)
        if isinstance(sec_map, dict):
            for ent in sec_map.values():
                if isinstance(ent, dict) and isinstance(ent.get("candidate_sha"), str):
                    all_shas.add(ent["candidate_sha"])
    for sub in imp_sha.values():
        all_shas.update(sub.keys())
    for sha_key in sorted(all_shas):
        target_cnt = len(task_runner._keyed_tracker_sha_dirs(tracker, sha_key)) + sum(
            sub.get(sha_key, 0) for sub in imp_sha.values()
        )
        if int(inv_map.get(sha_key, 0)) < target_cnt:
            inv_map[sha_key] = target_cnt
            changed = True

    target_rounds = len(task_runner._native_tracker_round_dirs(tracker)) + sum(
        imp_rounds.values()
    )
    if int(tracker.get("completed_rounds", 0)) < target_rounds:
        tracker["completed_rounds"] = target_rounds
        changed = True
    return changed


def _preflight_g4_caps(
    args: argparse.Namespace,
    out_dir: Path,
    git_top: Path,
    candidate_sha: str,
    ledger_path: Path | None,
    *,
    route_plan: ReviewerRoutePlan | None = None,
    policy_data: dict[str, Any] | None = None,
    excluded_prefixes: tuple[str, ...] = (),
    qualified_routes: list[str] | None = None,
    max_transient_retries: int = 1,
    commit_base_sha: str = "",
    reservation_meta_out: dict[str, Any] | None = None,
) -> tuple[int | None, Path | None, str | None]:
    """Enforce tracker, attempts/, and ledger.json G4 ceilings + atomic reservation."""
    if args.require_ledger and (ledger_path is None or not ledger_path.is_file()):
        print(
            f"[codex_room_review] BLOCKED: Missing required ledger.json for {args.task_id!r}.",
            file=sys.stderr,
        )
        return 2, None, None
    if args.ledger is not None and (ledger_path is None or not ledger_path.is_file()):
        print(
            f"[codex_room_review] BLOCKED: Ledger not found at {args.ledger}.",
            file=sys.stderr,
        )
        return 2, None, None

    packet_candidate = args.task_packet or (
        git_top / "harness" / "runs" / args.task_id / "packet.md"
    )
    expected_root = task_runner.extract_root_task_id(task_packet=packet_candidate)
    tracker_id = expected_root or args.task_id
    if ledger_path is not None and ledger_path.is_file():
        raw_ledger = task_runner._read_optional_json_dict(ledger_path)
        if raw_ledger is None:
            print(
                f"[codex_room_review] BLOCKED: Invalid JSON in ledger.json at {ledger_path}.",
                file=sys.stderr,
            )
            return 2, None, None
        if raw_ledger.get("root_task_id"):
            bind_err = task_runner.validate_ledger_task_binding(
                raw_ledger,
                task_id=args.task_id,
                expected_root_task_id=expected_root,
            )
            if bind_err:
                print(f"[codex_room_review] BLOCKED: {bind_err}", file=sys.stderr)
                return 2, None, None
            tracker_id = str(raw_ledger["root_task_id"])

    try:
        task_runner._validate_safe_task_id(tracker_id, "root_task_id")
        tracker_path = task_runner.default_g4_tracker_path(tracker_id, repo_root=git_top)
    except ValueError as exc:
        print(f"[codex_room_review] BLOCKED: {exc}", file=sys.stderr)
        return 2, None, None

    policy_cb = task_runner.load_circuit_breakers(repo_root=git_top)
    max_g4_root = int(policy_cb["max_g4_rounds_per_root_task"])
    max_g4_pkt = int(policy_cb["max_g4_rounds_per_packet_version"])
    max_g4_sha = int(policy_cb["max_g4_invocations_per_candidate_sha"])
    packet_epoch = task_runner.extract_packet_epoch(packet_candidate)

    attempt_roots = [git_top / "harness" / "runs" / args.task_id / "attempts"]
    if tracker_id != args.task_id:
        attempt_roots.append(git_top / "harness" / "runs" / tracker_id / "attempts")
    if out_dir.parent.name == "attempts":
        attempt_roots.append(out_dir.parent)

    halted_states = {
        "PAUSED_BUDGET",
        "PAUSED_USAGE_SEMANTICS_MISMATCH",
        "ESCALATE_TO_HUMAN",
        "NEEDS_REPLAN",
        "BLOCKED",
        "BLOCKED_BRIEF",
        "BLOCKED_AUTH",
        "BLOCKED_INFRA",
        "VERIFIED",
    }
    reservation_id = f"{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat()
    _, cur_create_time = get_process_identity(os.getpid())

    def _compute_hard_deadline(retries_override: int | None) -> tuple[float | None, str | None]:
        if args.timeout <= 0:
            return None, None
        eff_retry_override: int | None = (
            max(0, int(retries_override)) if retries_override is not None else None
        )
        fallback_retries = (
            eff_retry_override if eff_retry_override is not None else max_transient_retries
        )
        if route_plan is not None:
            scoped_plan = resolve_reviewer_route_plan(
                policy_data,
                excluded_prefixes,
                sequential_override=bool(args.sequential),
                model_override=(args.model if args.backend != "agy" else None),
                fallback_model_override=(
                    (args.model or args.fallback_model)
                    if args.backend == "agy"
                    else args.fallback_model
                ),
                allow_unqualified_fallback=(args.backend == "agy"),
                max_transient_retries_override=eff_retry_override,
            )
        else:
            scoped_plan = ReviewerRoutePlan(
                primary=RouteSpec(
                    backend="codex",
                    model=EXPECTED_REVIEW_MODEL,
                    parallel_passes=not bool(args.sequential),
                    launch_stagger_sec=0.0,
                    quota_pool="openai_codex",
                    max_transient_retries=fallback_retries,
                    is_primary=True,
                ),
                fallbacks=tuple(
                    RouteSpec(
                        backend="agy",
                        model=m,
                        parallel_passes=False,
                        launch_stagger_sec=0.0,
                        quota_pool=resolve_quota_pool(m, policy_data, backend="agy"),
                        max_transient_retries=fallback_retries,
                        is_primary=False,
                    )
                    for m in (qualified_routes or [])
                ),
            )
        if args.backend == "codex":
            scoped_plan = ReviewerRoutePlan(primary=scoped_plan.primary, fallbacks=())
        elif args.backend == "agy":
            agy_route = (
                scoped_plan.fallbacks[0]
                if scoped_plan.fallbacks
                else resolve_reviewer_route_plan(
                    policy_data,
                    excluded_prefixes,
                    sequential_override=bool(args.sequential),
                    fallback_model_override=DEFAULT_AGY_FALLBACK_MODEL,
                    allow_unqualified_fallback=True,
                    max_transient_retries_override=eff_retry_override,
                ).fallbacks[0]
            )
            scoped_plan = ReviewerRoutePlan(primary=agy_route, fallbacks=())
        deadline_sec = compute_route_plan_wall_budget_sec(
            scoped_plan,
            float(args.timeout),
            remaining_passes=2,
        )
        return deadline_sec, (now_dt + timedelta(seconds=deadline_sec)).isoformat()

    discovered_extra_tracker_paths: list[Path] = []
    if tracker_id != args.task_id:
        child_t_path = task_runner.default_g4_tracker_path(
            args.task_id, repo_root=git_top
        ).resolve()
        if child_t_path.is_file() and child_t_path != tracker_path.resolve():
            discovered_extra_tracker_paths.append(child_t_path)

    run_attempt_roots = list(attempt_roots)
    for sib_dir in task_runner.discover_child_runs_for_root(
        tracker_id, repo_root=git_top, exclude_ids={tracker_id, args.task_id}
    ):
        sib_attempts = sib_dir / "attempts"
        if sib_attempts not in run_attempt_roots:
            run_attempt_roots.append(sib_attempts)
        sib_t_path = (sib_dir / "g4-tracker.json").resolve()
        if (
            sib_t_path.is_file()
            and sib_t_path != tracker_path.resolve()
            and sib_t_path not in discovered_extra_tracker_paths
        ):
            discovered_extra_tracker_paths.append(sib_t_path)

    def _check_and_reserve_locked() -> tuple[int | None, Path | None, str | None]:
        try:
            tracker = task_runner.load_g4_tracker(tracker_path, task_id=tracker_id)
        except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            print(
                f"[codex_room_review] BLOCKED: Invalid root g4-tracker.json "
                f"at {tracker_path}: {exc}",
                file=sys.stderr,
            )
            return 2, None, None

        extra_tracker_paths: list[Path] = []
        extra_trackers: list[dict[str, Any]] = []
        for et_p in discovered_extra_tracker_paths:
            if et_p.is_file():
                try:
                    extra_trackers.append(
                        task_runner.load_g4_tracker(et_p, task_id=et_p.parent.name)
                    )
                    extra_tracker_paths.append(et_p)
                except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                    label = "child" if et_p.parent.name == args.task_id else "sibling"
                    print(
                        f"[codex_room_review] BLOCKED: Invalid {label} g4-tracker.json "
                        f"at {et_p}: {exc}",
                        file=sys.stderr,
                    )
                    return 2, None, None

        pre_ledger: dict[str, Any] | None = None
        if ledger_path is not None:
            try:
                pre_ledger = task_runner.load_ledger(ledger_path, repo_root=git_top)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                print(
                    f"[codex_room_review] BLOCKED: Invalid ledger.json at {ledger_path}: {exc}",
                    file=sys.stderr,
                )
                return 2, None, None

        reclaim_res = task_runner.reclaim_stale_g4_reservations(
            tracker_path=tracker_path,
            ledger_path=ledger_path if (ledger_path is not None and ledger_path.is_file()) else None,
            attempt_roots=run_attempt_roots,
            extra_tracker_paths=extra_tracker_paths,
            repo_root=git_top,
            now_utc=now_dt,
            _already_locked=True,
        )
        if reclaim_res["mutated_tracker"]:
            if tracker_path.is_file():
                tracker = task_runner.load_g4_tracker(tracker_path, task_id=tracker_id)
            reloaded_extra: list[dict[str, Any]] = []
            for et_p in extra_tracker_paths:
                reloaded_extra.append(
                    task_runner.load_g4_tracker(et_p, task_id=et_p.parent.name)
                )
            extra_trackers = reloaded_extra

        any_extra_in_flight = any(
            isinstance(et, dict) and bool(et.get("in_flight")) for et in extra_trackers
        )
        merged = tracker
        for extra_t in extra_trackers:
            merged_next = task_runner.merge_g4_trackers(
                merged, extra_t, include_in_flight=False
            )
            if merged_next is not None:
                merged = merged_next
        merged["task_id"] = tracker_id
        tracker = merged

        union = task_runner.collect_g4_attempt_union(
            run_attempt_roots, tracker, candidate_sha=candidate_sha
        )
        prior_sha_statuses = {st for st in union["sha_statuses"].values() if st}
        if (
            tracker.get("in_flight")
            or any_extra_in_flight
            or "IN_PROGRESS" in prior_sha_statuses
            or task_runner.has_unresolved_orphan_attempt_locks(run_attempt_roots)
        ):
            print(
                "[codex_room_review] BLOCKED: Active G4 review already in flight "
                f"for task {args.task_id!r}.",
                file=sys.stderr,
            )
            return 2, None, None

        seeded = _seed_tracker_from_union(tracker, union, now_iso)
        if (
            tracker_path.is_file()
            or bool(extra_trackers)
            or seeded
            or bool(union.get("discovered_entries"))
        ):
            task_runner.save_g4_tracker(tracker_path, tracker)
        effective_rounds = int(union["total_rounds"])
        t_sha = int(tracker.get("sha_invocations", {}).get(candidate_sha, 0))
        effective_sha = max(int(union["sha_count"]), t_sha)
        non_infra_statuses = {st for st in prior_sha_statuses if st != "BLOCKED_INFRA"}
        norm_out = task_runner._norm_attempt_dir(out_dir)

        if args.resume_from is None:
            reclaimed_c_dirs = reclaim_res["stage_c_dirs_by_sha"].get(candidate_sha, [])
            if reclaimed_c_dirs:
                eff_max_sha_auto = max_g4_sha
                eff_sha_auto = effective_sha
                if pre_ledger is not None:
                    l_post = task_runner.load_ledger(ledger_path, repo_root=git_top)
                    l_cb_auto = l_post.get("circuit_breakers", {})
                    eff_max_sha_auto = int(
                        l_cb_auto.get("max_g4_invocations_per_candidate_sha", max_g4_sha)
                    )
                    eff_sha_auto = max(
                        int((l_post.get("g4_invocations_by_sha") or {}).get(candidate_sha, 0)),
                        effective_sha,
                    )
                if eff_sha_auto < eff_max_sha_auto:
                    args.resume_from = reclaimed_c_dirs[-1]

        resume_artifact_err: str | None = None
        resume_sha_mismatch: str | None = None
        if args.resume_from is not None:
            resume_rev_path = Path(args.resume_from).resolve() / "consolidated-review.json"
            resume_rev = task_runner._read_optional_json_dict(resume_rev_path)
            if not resume_rev:
                resume_artifact_err = "missing or invalid consolidated-review.json"
            else:
                rev_sha = resume_rev.get("revision_sha")
                rev_status = str(resume_rev.get("review_gate_status") or "")
                if rev_status != "BLOCKED_INFRA":
                    resume_artifact_err = (
                        f"review_gate_status={rev_status!r} != 'BLOCKED_INFRA'"
                    )
                if rev_sha != candidate_sha:
                    resume_sha_mismatch = (
                        f"revision_sha {rev_sha!r} != {candidate_sha[:12]}"
                    )
        resume_err = resume_artifact_err or resume_sha_mismatch
        if args.resume_from is not None and resume_artifact_err is not None:
            print(
                f"[codex_room_review] BLOCKED: Invalid --resume-from "
                f"({resume_artifact_err}); only valid BLOCKED_INFRA attempts may resume.",
                file=sys.stderr,
            )
            return 2, None, None

        if ledger_path is None:
            if tracker.get("in_flight") or "IN_PROGRESS" in prior_sha_statuses:
                print(
                    "[codex_room_review] BLOCKED: Active G4 review already in flight "
                    f"for task {args.task_id!r}.",
                    file=sys.stderr,
                )
                return 2, None, None
            if effective_rounds >= max_g4_root:
                print(
                    f"[codex_room_review] PAUSED_BUDGET: G4 round cap reached "
                    f"({effective_rounds} >= {max_g4_root}).",
                    file=sys.stderr,
                )
                return 2, None, None
            pkt_rounds = task_runner.count_tracker_packet_rounds(tracker, packet_epoch)
            if packet_epoch is not None and pkt_rounds >= max_g4_pkt:
                print(
                    f"[codex_room_review] NEEDS_REPLAN: G4 packet cap reached "
                    f"(packet_rounds={pkt_rounds} >= {max_g4_pkt}).",
                    file=sys.stderr,
                )
                return 2, None, None
            if effective_sha >= max_g4_sha or (effective_sha >= 1 and args.resume_from is None):
                print(
                    f"[codex_room_review] BLOCKED: Duplicate G4 invocation for candidate_sha "
                    f"{candidate_sha[:12]} (invocations={effective_sha}).",
                    file=sys.stderr,
                )
                return 2, None, None
            if args.resume_from is not None and effective_sha >= 1 and (
                non_infra_statuses or resume_err is not None
            ):
                print(
                    f"[codex_room_review] BLOCKED: Cannot resume G4 for candidate_sha "
                    f"{candidate_sha[:12]}; only BLOCKED_INFRA attempts may resume.",
                    file=sys.stderr,
                )
                return 2, None, None
            eff_retries_override = (
                int(args.max_transient_retries)
                if args.max_transient_retries is not None
                else None
            )
            _, hard_deadline_utc = _compute_hard_deadline(eff_retries_override)
            slot_meta: dict[str, Any] = {
                "candidate_sha": candidate_sha,
                "base_sha": commit_base_sha,
                "out_dir": norm_out,
                "pid": os.getpid(),
                "process_create_time": cur_create_time,
                "reserved_at_utc": now_iso,
                "hard_deadline_utc": hard_deadline_utc,
            }
            if packet_epoch is not None:
                slot_meta["packet_epoch"] = packet_epoch
            tracker["in_flight"][reservation_id] = slot_meta
            tracker["sha_invocations"][candidate_sha] = effective_sha + 1
            task_runner.save_g4_tracker(tracker_path, tracker)
            if reservation_meta_out is not None:
                reservation_meta_out.update(
                    {
                        "reservation_id": reservation_id,
                        "pid": os.getpid(),
                        "process_create_time": cur_create_time,
                        "hard_deadline_utc": hard_deadline_utc,
                        "packet_epoch": packet_epoch,
                    }
                )
            return None, tracker_path, reservation_id

        try:
            ledger = task_runner.load_ledger(ledger_path, repo_root=git_top)
        except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            print(
                f"[codex_room_review] BLOCKED: Invalid ledger.json at {ledger_path}: {exc}",
                file=sys.stderr,
            )
            return 2, None, None
        locked_bind_err = task_runner.validate_ledger_task_binding(
            ledger, task_id=args.task_id, expected_root_task_id=expected_root
        )
        if locked_bind_err:
            print(f"[codex_room_review] BLOCKED: {locked_bind_err}", file=sys.stderr)
            return 2, None, None
        cb = ledger.get("circuit_breakers", {})
        l_max_root = int(cb.get("max_g4_rounds_per_root_task", max_g4_root))
        l_max_pkt = int(
            cb.get(
                "max_g4_rounds_per_packet_version",
                max_g4_pkt,
            )
        )
        l_max_sha = int(cb.get("max_g4_invocations_per_candidate_sha", max_g4_sha))

        ledger_active = ledger.get("active_g4_reservations", {})
        if (
            tracker.get("in_flight")
            or any_extra_in_flight
            or ledger_active
            or "IN_PROGRESS" in prior_sha_statuses
        ):
            print(
                "[codex_room_review] BLOCKED: Active G4 review already in flight "
                f"for task {args.task_id!r}.",
                file=sys.stderr,
            )
            return 2, None, None

        if ledger["state"] == "ESCALATE_TO_HUMAN":
            print(
                "[codex_room_review] ESCALATE_TO_HUMAN: Ledger state is "
                "'ESCALATE_TO_HUMAN'; G4 refused.",
                file=sys.stderr,
            )
            return 2, None, None

        ledger_in_flight = len(ledger_active)
        g4_total = int(ledger.get("g4_rounds_total", 0))
        if g4_total >= l_max_root or effective_rounds >= l_max_root:
            if ledger_in_flight == 0 and ledger["state"] != "VERIFIED":
                ledger["state"] = "PAUSED_BUDGET"
                task_runner._append_event(
                    ledger,
                    "G4_ROUND_CAP_PAUSED",
                    {
                        "g4_rounds_total": g4_total,
                        "effective_rounds": effective_rounds,
                        "cap": l_max_root,
                    },
                )
                task_runner.save_ledger(ledger_path, ledger)
            print(
                f"[codex_room_review] PAUSED_BUDGET: G4 round cap reached "
                f"(ledger={g4_total}, effective={effective_rounds}, cap={l_max_root}).",
                file=sys.stderr,
            )
            return 2, None, None

        g4_pkt = int(ledger.get("g4_rounds_in_packet", 0))
        tracker_pkt = (
            task_runner.count_tracker_packet_rounds(tracker, packet_epoch)
            if packet_epoch is not None
            else 0
        )
        effective_pkt = max(g4_pkt, tracker_pkt)
        if effective_pkt >= l_max_pkt:
            if ledger_in_flight == 0 and ledger["state"] not in {
                "PAUSED_BUDGET",
                "PAUSED_USAGE_SEMANTICS_MISMATCH",
                "VERIFIED",
            }:
                ledger["state"] = "NEEDS_REPLAN"
                task_runner._append_event(
                    ledger,
                    "G4_PACKET_CAP_REPLAN",
                    {
                        "g4_rounds_in_packet": g4_pkt,
                        "tracker_packet_rounds": tracker_pkt,
                        "cap": l_max_pkt,
                    },
                )
                task_runner.save_ledger(ledger_path, ledger)
            print(
                f"[codex_room_review] NEEDS_REPLAN: G4 packet cap reached "
                f"(ledger={g4_pkt}, tracker={tracker_pkt}, cap={l_max_pkt}).",
                file=sys.stderr,
            )
            return 2, None, None

        inv_map = ledger.setdefault("g4_invocations_by_sha", {})
        sha_count = max(int(inv_map.get(candidate_sha, 0)), effective_sha)
        last_status = ledger.get("last_g4_status")
        allow_resume = (
            ledger["state"] == "BLOCKED_INFRA"
            and last_status == "BLOCKED_INFRA"
            and args.resume_from is not None
            and ledger.get("last_g4_candidate_sha") == candidate_sha
            and sha_count < l_max_sha
            and not non_infra_statuses
            and resume_err is None
        )
        if ledger["state"] in (halted_states - {"BLOCKED_INFRA"}):
            print(
                f"[codex_room_review] BLOCKED: Ledger state is {ledger['state']!r}; G4 refused.",
                file=sys.stderr,
            )
            return 2, None, None
        if sha_count >= l_max_sha or (sha_count >= 1 and args.resume_from is None):
            print(
                f"[codex_room_review] BLOCKED: Duplicate G4 invocation for candidate_sha "
                f"{candidate_sha[:12]} (count={sha_count}).",
                file=sys.stderr,
            )
            return 2, None, None
        if ledger["state"] == "BLOCKED_INFRA" and not allow_resume:
            print(
                f"[codex_room_review] BLOCKED: Ledger state is {ledger['state']!r}; G4 refused.",
                file=sys.stderr,
            )
            return 2, None, None
        if not allow_resume and (
            ledger["state"] != "REVIEW_FROZEN_G4" or ledger.get("candidate_sha") != candidate_sha
        ):
            print(
                f"[codex_room_review] BLOCKED: Ledger state/SHA mismatch "
                f"(state={ledger['state']!r}, expected={ledger.get('candidate_sha')!r}).",
                file=sys.stderr,
            )
            return 2, None, None

        if args.resume_from is not None and sha_count >= 1 and not allow_resume:
            print(
                f"[codex_room_review] BLOCKED: Cannot resume G4 for candidate_sha "
                f"{candidate_sha[:12]}; only BLOCKED_INFRA attempts may resume.",
                file=sys.stderr,
            )
            return 2, None, None

        spent = float(ledger.get("spent_api_equiv_usd", 0.0))
        reserved = task_runner._active_reserved_usd(ledger)
        committed = round(spent + reserved, 8)
        limit = float(ledger.get("budget_limit_usd", 0.0))
        if limit > 0 and committed > round(limit, 8):
            ledger["state"] = "PAUSED_BUDGET"
            task_runner._append_event(
                ledger,
                "BUDGET_EXCEEDED_G4_PREFLIGHT",
                {
                    "spent_usd": spent,
                    "reserved_usd": reserved,
                    "committed_usd": committed,
                    "limit_usd": limit,
                },
            )
            task_runner.save_ledger(ledger_path, ledger)
            print(
                f"[codex_room_review] PAUSED_BUDGET: Budget exceeded "
                f"(${committed:.4f} committed = ${spent:.4f} spent + "
                f"${reserved:.4f} reserved > ${limit:.4f}).",
                file=sys.stderr,
            )
            return 2, None, None

        raw_l_retries = cb.get("max_transient_retries_per_provider_pass")
        eff_retries_override: int | None = None
        if args.max_transient_retries is not None:
            eff_retries_override = int(args.max_transient_retries)
        elif is_strict_int(raw_l_retries):
            ledger_retries = max(0, int(raw_l_retries))
            if ledger_retries != max_transient_retries:
                eff_retries_override = ledger_retries
        _, hard_deadline_utc = _compute_hard_deadline(eff_retries_override)

        orig_ledger_bytes = ledger_path.read_bytes()
        active_g4 = ledger.setdefault("active_g4_reservations", {})
        active_g4[reservation_id] = {
            "candidate_sha": candidate_sha,
            "out_dir": norm_out,
            "packet_version": int(ledger.get("packet_version", 1)),
            "task_id": str(ledger.get("task_id", args.task_id)),
            "base_sha": str(ledger.get("base_sha", "")),
            "commit_base_sha": commit_base_sha,
            "packet_epoch": packet_epoch,
            "pid": os.getpid(),
            "process_create_time": cur_create_time,
            "reserved_at_utc": now_iso,
            "hard_deadline_utc": hard_deadline_utc,
        }
        inv_map[candidate_sha] = sha_count + 1
        task_runner._append_event(
            ledger,
            "G4_INVOCATION_RESERVED",
            {"candidate_sha": candidate_sha, "invocation": sha_count + 1},
        )
        try:
            task_runner.save_ledger(ledger_path, ledger)
        except OSError as exc:
            print(
                f"[codex_room_review] BLOCKED: Failed to save ledger G4 reservation: {exc}",
                file=sys.stderr,
            )
            return 2, None, None

        slot_meta = {
            "candidate_sha": candidate_sha,
            "base_sha": commit_base_sha,
            "out_dir": norm_out,
            "pid": os.getpid(),
            "process_create_time": cur_create_time,
            "reserved_at_utc": now_iso,
            "hard_deadline_utc": hard_deadline_utc,
        }
        if packet_epoch is not None:
            slot_meta["packet_epoch"] = packet_epoch
        tracker["in_flight"][reservation_id] = slot_meta
        tracker["sha_invocations"][candidate_sha] = sha_count + 1
        try:
            task_runner.save_g4_tracker(tracker_path, tracker)
        except OSError as exc:
            try:
                task_runner._atomic_write_bytes(ledger_path, orig_ledger_bytes)
            except OSError:
                pass
            print(
                f"[codex_room_review] BLOCKED: Failed to save tracker G4 reservation: {exc}",
                file=sys.stderr,
            )
            return 2, None, None
        if reservation_meta_out is not None:
            reservation_meta_out.update(
                {
                    "reservation_id": reservation_id,
                    "pid": os.getpid(),
                    "process_create_time": cur_create_time,
                    "hard_deadline_utc": hard_deadline_utc,
                    "packet_epoch": packet_epoch,
                }
            )
        return None, tracker_path, reservation_id

    lock_paths = task_runner.collect_sorted_g4_lock_paths(
        [tracker_path, *discovered_extra_tracker_paths],
        ledger_path,
        require_existing_ledger=False,
    )
    with ExitStack() as stack:
        for lp in lock_paths:
            stack.enter_context(task_runner._ledger_lock(lp))
        return _check_and_reserve_locked()


def _safe_nonneg_int(val: Any) -> int:
    return int(val) if is_strict_int(val) and val > 0 else 0


def _extract_codex_usage_deltas(raw_path: Path) -> list[tuple[int, int, int]]:
    """Extract per-turn (uncached_in, cache_read, output_tokens) deltas from Codex JSONL."""
    return task_runner.extract_codex_usage_deltas(raw_path)


def _extract_agy_cumulative_usage(
    raw_path: Path,
) -> tuple[str | None, str | None, int, int, int]:
    """Extract (conversation_id, model, input_tokens, cache_read, output_tokens) from AGY."""
    return task_runner.extract_agy_cumulative_usage(raw_path)


def _extract_agy_cumulative_usage_v2(
    raw_path: Path,
) -> tuple[str | None, str | None, int, int, int, int, int | None]:
    """Extract (conv_id, model, in, cache, out, think, total) from AGY."""
    return task_runner.extract_agy_cumulative_usage_v2(raw_path)


def _extract_raw_log_tag(raw_path: Path, pass_name: str) -> str:
    """Extract archive tag from `<pass_name>[.<tag>].raw.jsonl` without dot splitting."""
    return task_runner._extract_raw_log_tag(raw_path, pass_name)


def _resolve_raw_log_model(
    raw_path: Path,
    *,
    pass_name: str,
    is_codex: bool,
    pass_state: PassState,
    active_backend: str,
    active_model: str | None,
    primary_model: str | None,
    route_models_by_tag: dict[str, str],
) -> str | None:
    tag = _extract_raw_log_tag(raw_path, pass_name)
    if tag and tag in route_models_by_tag:
        return route_models_by_tag[tag]
    if is_codex:
        if pass_state.backend == "codex" and pass_state.model:
            return pass_state.model
        if active_backend == "codex" and active_model:
            return active_model
        return primary_model or EXPECTED_REVIEW_MODEL
    if pass_state.backend == "agy" and pass_state.model:
        return pass_state.model
    return active_model if active_backend == "agy" else None


def _first_priceable_model(candidates: list[str | None]) -> str | None:
    seen: set[str] = set()
    for cand in candidates:
        if not isinstance(cand, str) or not cand or cand in seen:
            continue
        seen.add(cand)
        try:
            task_runner._resolve_pricing(cand)
            return cand
        except ValueError:
            continue
    return None


def _plan_raw_log_billing(
    *,
    out_dir: Path,
    states: dict[str, PassState],
    reused_passes: list[str],
    active_backend: str,
    active_model: str | None,
    primary_model: str | None,
    route_models_by_tag: dict[str, str],
) -> tuple[list[dict[str, Any]], list[str]]:
    bill_entries: list[dict[str, Any]] = []
    unbillable_errors: list[str] = []
    norm_out = task_runner._norm_attempt_dir(out_dir)
    for pass_name in ("pass1", "pass2"):
        if pass_name in reused_passes:
            continue
        p_state = states[pass_name]
        for raw_path in sorted(out_dir.glob(f"{pass_name}*.raw.jsonl")):
            raw_log_key = f"{norm_out}:{raw_path.name}"
            if p_state.is_complete and _raw_log_has_malformed_usage(raw_path):
                unbillable_errors.append(
                    f"Unbillable malformed token usage in {raw_path.name}."
                )
            codex_deltas = _extract_codex_usage_deltas(raw_path)
            if codex_deltas:
                c_model = _resolve_raw_log_model(
                    raw_path,
                    pass_name=pass_name,
                    is_codex=True,
                    pass_state=p_state,
                    active_backend=active_backend,
                    active_model=active_model,
                    primary_model=primary_model,
                    route_models_by_tag=route_models_by_tag,
                )
                priced = _first_priceable_model([c_model])
                if priced is None:
                    unbillable_errors.append(
                        f"Unbillable Codex token usage in {raw_path.name}: "
                        f"no pricing for model {c_model!r}."
                    )
                    continue
                bill_entries.append(
                    {
                        "kind": "codex",
                        "model": priced,
                        "a_in": sum(d[0] for d in codex_deltas),
                        "a_cache": sum(d[1] for d in codex_deltas),
                        "a_out": sum(d[2] for d in codex_deltas),
                        "a_think": 0,
                        "a_total": None,
                        "source_format": "normalized_v1",
                        "provider_session_id": None,
                        "attempt_raw_log_key": raw_log_key,
                        "conv_id": f"codex_raw:{raw_log_key}",
                    }
                )
                continue

            conv_id, ev_model, a_in, a_cache, a_out, a_think, a_total = (
                _extract_agy_cumulative_usage_v2(raw_path)
            )
            if not (a_in or a_cache or a_out or a_think):
                continue
            try:
                task_runner.normalize_usage_counters(
                    input_tokens=a_in,
                    output_tokens=a_out,
                    thinking_tokens=a_think,
                    cache_read_tokens=a_cache,
                    source_format="agy_stream_json_v1",
                    total_tokens=a_total,
                )
            except ValueError as exc:
                unbillable_errors.append(
                    f"Unbillable malformed token usage in {raw_path.name}: {exc}"
                )
                continue
            route_model = _resolve_raw_log_model(
                raw_path,
                pass_name=pass_name,
                is_codex=False,
                pass_state=p_state,
                active_backend=active_backend,
                active_model=active_model,
                primary_model=primary_model,
                route_models_by_tag=route_models_by_tag,
            )
            priced_agy = _first_priceable_model([ev_model, route_model])
            if priced_agy is None:
                unbillable_errors.append(
                    f"Unbillable AGY token usage in {raw_path.name}: "
                    f"no pricing for event={ev_model!r} or route={route_model!r}."
                )
                continue
            bill_entries.append(
                {
                    "kind": "agy",
                    "model": priced_agy,
                    "a_in": a_in,
                    "a_cache": a_cache,
                    "a_out": a_out,
                    "a_think": a_think,
                    "a_total": a_total,
                    "source_format": "agy_stream_json_v1",
                    "provider_session_id": conv_id,
                    "attempt_raw_log_key": raw_log_key,
                    "conv_id": conv_id or f"agy_raw:{raw_log_key}",
                }
            )
    return bill_entries, unbillable_errors


def _apply_bill_entries_in_memory(
    ledger: dict[str, Any],
    bill_entries: list[dict[str, Any]],
) -> None:
    """Apply planned raw-log billing entries in memory using cumulative idempotent keys."""
    for item in bill_entries:
        task_runner.apply_usage_to_ledger_dict(
            ledger,
            model=item["model"],
            input_tokens=item["a_in"],
            output_tokens=item["a_out"],
            thinking_tokens=item.get("a_think", 0),
            cache_read_tokens=item["a_cache"],
            conversation_id=item["conv_id"],
            counter_mode="cumulative",
            source_format=item.get("source_format", "normalized_v1"),
            total_tokens=item.get("a_total"),
            provider_session_id=item.get("provider_session_id"),
            attempt_raw_log_key=item.get("attempt_raw_log_key"),
        )


def _has_unbilled_entries(
    ledger: dict[str, Any],
    bill_entries: list[dict[str, Any]],
) -> bool:
    """Return True if any planned cumulative entry exceeds recorded ledger usage."""
    usage_map = ledger.get("usage_by_conversation", {})
    for item in bill_entries:
        prev = usage_map.get(item["conv_id"])
        if not isinstance(prev, dict):
            return True
        b_in, b_cache, b_out, _, _ = task_runner.normalize_usage_counters(
            input_tokens=item["a_in"],
            output_tokens=item["a_out"],
            thinking_tokens=item.get("a_think", 0),
            cache_read_tokens=item["a_cache"],
            source_format=item.get("source_format", "normalized_v1"),
            total_tokens=item.get("a_total"),
        )
        prev_in = int(prev.get("billable_input_tokens", prev.get("input_tokens", 0)))
        prev_cache = int(
            prev.get("billable_cache_read_tokens", prev.get("cache_read_tokens", 0))
        )
        if "billable_output_tokens" in prev:
            prev_out = int(prev["billable_output_tokens"])
        else:
            prev_out = int(prev.get("output_tokens", 0)) + int(prev.get("thinking_tokens", 0))
        if b_in > prev_in or b_out > prev_out or b_cache > prev_cache:
            return True
    return False


def _bill_pass_raw_logs(
    ledger_path: Path,
    *,
    out_dir: Path,
    states: dict[str, PassState],
    reused_passes: list[str],
    active_backend: str,
    active_model: str | None,
    primary_model: str | None,
    route_models_by_tag: dict[str, str],
) -> list[str]:
    bill_entries, unbillable_errors = _plan_raw_log_billing(
        out_dir=out_dir,
        states=states,
        reused_passes=reused_passes,
        active_backend=active_backend,
        active_model=active_model,
        primary_model=primary_model,
        route_models_by_tag=route_models_by_tag,
    )
    if bill_entries:
        with task_runner._ledger_lock(ledger_path):
            ledger = task_runner.load_ledger(ledger_path)
            _apply_bill_entries_in_memory(ledger, bill_entries)
            task_runner.save_ledger(ledger_path, ledger)
    return unbillable_errors


def _has_prior_blocking_review(
    attempt_roots: list[Path],
    candidate_sha: str,
    *,
    resume_dir: Path | None = None,
    exclude_dir: Path | None = None,
) -> bool:
    """Inspect historical consolidated and standalone pass JSONs for prior blocking findings."""
    excluded_resolved = (
        Path(os.path.abspath(exclude_dir)).resolve(strict=False)
        if exclude_dir is not None
        else None
    )
    candidate_dirs: list[Path] = []
    seen_dirs: set[Path] = set()
    for root_dir in attempt_roots:
        if root_dir.is_dir():
            for p in sorted(p for p in root_dir.iterdir() if p.is_dir()):
                rp = Path(os.path.abspath(p)).resolve(strict=False)
                if excluded_resolved is not None and rp == excluded_resolved:
                    continue
                if rp not in seen_dirs:
                    seen_dirs.add(rp)
                    candidate_dirs.append(rp)
    if resume_dir is not None and resume_dir.is_dir():
        rp = Path(os.path.abspath(resume_dir)).resolve(strict=False)
        if (excluded_resolved is None or rp != excluded_resolved) and rp not in seen_dirs:
            seen_dirs.add(rp)
            candidate_dirs.append(rp)
    for d_path in candidate_dirs:
        rev = task_runner._read_optional_json_dict(d_path / "consolidated-review.json")
        if isinstance(rev, dict) and str(rev.get("revision_sha", "")).strip() == candidate_sha:
            gate_status = rev.get("review_gate_status")
            try:
                blocking_cnt = int(rev.get("blocking_open_count") or 0)
            except (TypeError, ValueError):
                blocking_cnt = 1
            if gate_status == "CHANGES_REQUESTED" or blocking_cnt > 0:
                return True
            if gate_status == "PASSED" and blocking_cnt == 0:
                continue
            if rev.get("pass1_verdict") == "CHANGES_REQUESTED":
                return True
            if rev.get("pass2_verdict") == "CHANGES_REQUESTED":
                return True
        for pattern in ("pass1*.json", "pass2*.json"):
            for pass_file in sorted(d_path.glob(pattern)):
                if pass_file.name.endswith((".provenance.json", ".corrupt.json")):
                    continue
                p_obj = task_runner._read_optional_json_dict(pass_file)
                if not isinstance(p_obj, dict) or not p_obj:
                    continue
                if str(p_obj.get("revision_sha", "")).strip() != candidate_sha:
                    continue
                if p_obj.get("verdict") == "CHANGES_REQUESTED":
                    return True
                raw_findings = p_obj.get("findings")
                if isinstance(raw_findings, list) and any(
                    isinstance(f, dict)
                    and (
                        str(f.get("severity", "")).lower() in BLOCKING_SEVERITIES
                        or f.get("blocking") is True
                    )
                    for f in raw_findings
                ):
                    return True
    return False


def _is_matching_ledger_reservation(
    ledger: dict[str, Any], res_meta: Any, candidate_sha: str
) -> bool:
    """Return True if ``res_meta`` matches the ledger's active epoch, SHA, and G4 state."""
    if not isinstance(res_meta, dict):
        return False
    raw_l_pv = ledger.get("packet_version", 1)
    raw_r_pv = res_meta.get("packet_version", -1)
    if not is_strict_int(raw_l_pv) or not is_strict_int(raw_r_pv):
        return False
    return (
        res_meta.get("candidate_sha") == candidate_sha
        and int(raw_l_pv) == int(raw_r_pv)
        and str(ledger.get("task_id", "")) == str(res_meta.get("task_id", ""))
        and str(ledger.get("base_sha", "")) == str(res_meta.get("base_sha", ""))
        and ledger.get("state")
        in {
            "REVIEW_FROZEN_G4",
            "BLOCKED_INFRA",
            "PAUSED_BUDGET",
            "PAUSED_USAGE_SEMANTICS_MISMATCH",
        }
    )


def _record_g4_outcome(
    tracker_path: Path | None,
    ledger_path: Path | None,
    reservation_id: str | None,
    *,
    task_id: str,
    git_top: Path,
    out_dir: Path,
    candidate_sha: str,
    report: dict[str, Any],
    states: dict[str, PassState],
    reused_passes: list[str],
    active_backend: str,
    active_model: str | None,
    primary_model: str | None,
    route_models_by_tag: dict[str, str],
    resume_dir: Path | None = None,
    write_outputs_cb: Any = None,
) -> str | None:
    """Verify reservation fencing, write outputs once, record spend, and transition ledger/tracker."""
    gate_status = str(report.get("review_gate_status", "BLOCKED"))
    attempt_roots = [git_top / "harness" / "runs" / task_id / "attempts"]
    if tracker_path is not None and tracker_path.parent.name != task_id:
        attempt_roots.append(tracker_path.parent / "attempts")
    if out_dir.parent.name == "attempts":
        attempt_roots.append(out_dir.parent)
    norm_out = task_runner._norm_attempt_dir(out_dir)

    def _update_locked() -> str | None:
        prior_sha_statuses: set[str] = set()
        tracker: dict[str, Any] | None = None
        pkt_epoch: str | None = None
        completed_at = datetime.now(timezone.utc).isoformat()
        bill_entries, bill_errors = _plan_raw_log_billing(
            out_dir=out_dir,
            states=states,
            reused_passes=reused_passes,
            active_backend=active_backend,
            active_model=active_model,
            primary_model=primary_model,
            route_models_by_tag=route_models_by_tag,
        )

        has_tracker_res = False
        inflight_ent: Any = None
        if tracker_path is not None:
            try:
                tracker = task_runner.load_g4_tracker(tracker_path)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                err_msg = f"Corrupt g4-tracker.json at {tracker_path}: {exc}"
                ledger_corr: dict[str, Any] | None = None
                if ledger_path is not None and ledger_path.is_file():
                    ledger_corr = task_runner.load_ledger(ledger_path, repo_root=git_top)
                    _apply_bill_entries_in_memory(ledger_corr, bill_entries)
                    res_meta_corr: Any = None
                    was_reclaimed_corr = False
                    stale_corr = False
                    if reservation_id is not None:
                        res_meta_corr = ledger_corr.setdefault(
                            "active_g4_reservations", {}
                        ).pop(reservation_id, None)
                        if res_meta_corr is None:
                            was_reclaimed_corr = True
                            stale_corr = True
                        elif not _is_matching_ledger_reservation(
                            ledger_corr, res_meta_corr, candidate_sha
                        ):
                            stale_corr = True
                    if stale_corr:
                        spent = float(ledger_corr.get("spent_api_equiv_usd", 0.0))
                        limit = float(ledger_corr.get("budget_limit_usd", 0.0))
                        reserved = task_runner._active_reserved_usd(ledger_corr)
                        committed = round(spent + reserved, 8)
                        if ledger_corr.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                            if ledger_corr.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                                ledger_corr["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                            elif ledger_corr.get("state") == "PAUSED_BUDGET" or (
                                limit > 0 and committed > round(limit, 8)
                            ):
                                ledger_corr["state"] = "PAUSED_BUDGET"
                        task_runner._append_event(
                            ledger_corr,
                            "G4_STALE_RESERVATION_IGNORED",
                            {
                                "candidate_sha": candidate_sha,
                                "reservation_id": reservation_id,
                                "reclaimed": was_reclaimed_corr,
                                "tracker_corrupt": True,
                                "tracker_error": err_msg,
                                "ledger_packet_version": ledger_corr.get("packet_version"),
                                "ledger_state": ledger_corr.get("state"),
                                "reservation": res_meta_corr,
                            },
                        )
                        task_runner.save_ledger(ledger_path, ledger_corr)
                        return "STALE_RESERVATION"
                elif reservation_id is not None:
                    return "STALE_RESERVATION"

                report["review_gate_status"] = "BLOCKED"
                if err_msg not in report.setdefault("errors", []):
                    report["errors"].append(err_msg)
                if ledger_path is not None and not ledger_path.is_file():
                    missing_err = f"Missing required ledger.json at {ledger_path}"
                    if missing_err not in report["errors"]:
                        report["errors"].append(missing_err)
                if write_outputs_cb is not None:
                    write_outputs_cb()
                if ledger_corr is not None and ledger_path is not None:
                    spent = float(ledger_corr.get("spent_api_equiv_usd", 0.0))
                    limit = float(ledger_corr.get("budget_limit_usd", 0.0))
                    reserved = task_runner._active_reserved_usd(ledger_corr)
                    committed = round(spent + reserved, 8)
                    if ledger_corr.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                        if ledger_corr.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                            ledger_corr["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                        elif (
                            ledger_corr.get("state") == "PAUSED_BUDGET"
                            or (limit > 0 and committed > round(limit, 8))
                        ):
                            ledger_corr["state"] = "PAUSED_BUDGET"
                        else:
                            ledger_corr["state"] = "BLOCKED"
                        ledger_corr["last_g4_candidate_sha"] = candidate_sha
                        ledger_corr["last_g4_status"] = "BLOCKED"
                    task_runner._append_event(
                        ledger_corr, "G4_TRACKER_CORRUPT_BLOCKED", {"error": err_msg}
                    )
                    task_runner.save_ledger(ledger_path, ledger_corr)
                    return str(ledger_corr["state"])
                return None

            prior_union = task_runner.collect_g4_attempt_union(
                attempt_roots, tracker, candidate_sha=candidate_sha
            )
            prior_sha_statuses = {
                st for st in prior_union["sha_statuses"].values() if st and st != "IN_PROGRESS"
            }
            if reservation_id:
                has_tracker_res = reservation_id in tracker.get("in_flight", {})
                inflight_ent = tracker["in_flight"].pop(reservation_id, None)
                if isinstance(inflight_ent, dict) and isinstance(
                    inflight_ent.get("packet_epoch"), str
                ):
                    pkt_epoch = inflight_ent["packet_epoch"]

        effective_gate_status = gate_status
        if bill_errors:
            effective_gate_status = "BLOCKED"
            report["review_gate_status"] = "BLOCKED"
            for b_err in bill_errors:
                if b_err not in report.setdefault("errors", []):
                    report["errors"].append(b_err)

        ledger_missing = ledger_path is not None and not ledger_path.is_file()
        ledger: dict[str, Any] | None = None
        res_meta: Any = None
        if ledger_path is not None and ledger_path.is_file():
            ledger = task_runner.load_ledger(ledger_path, repo_root=git_top)
            _apply_bill_entries_in_memory(ledger, bill_entries)
            if reservation_id is not None:
                res_meta = ledger.setdefault("active_g4_reservations", {}).pop(
                    reservation_id, None
                )

        was_reclaimed = False
        stale_reservation = False
        if reservation_id is not None:
            if tracker_path is not None and not has_tracker_res:
                was_reclaimed = True
                stale_reservation = True
            elif (
                tracker_path is not None
                and isinstance(inflight_ent, dict)
                and inflight_ent.get("candidate_sha") != candidate_sha
            ):
                stale_reservation = True
            if ledger_missing:
                was_reclaimed = True
                stale_reservation = True
            elif ledger is not None:
                if res_meta is None:
                    was_reclaimed = True
                    stale_reservation = True
                elif not _is_matching_ledger_reservation(ledger, res_meta, candidate_sha):
                    stale_reservation = True
        elif ledger_missing:
            effective_gate_status = "BLOCKED"
            report["review_gate_status"] = "BLOCKED"
            missing_err = f"Missing required ledger.json at {ledger_path}"
            if missing_err not in report.setdefault("errors", []):
                report["errors"].append(missing_err)

        if stale_reservation:
            if ledger is not None:
                spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                limit = float(ledger.get("budget_limit_usd", 0.0))
                reserved = task_runner._active_reserved_usd(ledger)
                committed = round(spent + reserved, 8)
                budget_exceeded = ledger.get("state") == "PAUSED_BUDGET" or (
                    limit > 0 and committed > round(limit, 8)
                )
                if ledger.get("state") not in {
                    "VERIFIED",
                    "ESCALATE_TO_HUMAN",
                }:
                    if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                        ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                    elif budget_exceeded:
                        ledger["state"] = "PAUSED_BUDGET"
                task_runner._append_event(
                    ledger,
                    "G4_STALE_RESERVATION_IGNORED",
                    {
                        "candidate_sha": candidate_sha,
                        "reservation_id": reservation_id,
                        "reclaimed": was_reclaimed,
                        "ledger_packet_version": ledger.get("packet_version"),
                        "ledger_state": ledger.get("state"),
                        "reservation": res_meta,
                    },
                )
                task_runner.save_ledger(ledger_path, ledger)
            if tracker_path is not None and tracker is not None and has_tracker_res:
                task_runner.save_g4_tracker(tracker_path, tracker)
            return "STALE_RESERVATION"

        if ledger is not None and ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
            effective_gate_status = "BLOCKED"
            report["review_gate_status"] = "BLOCKED"
            mismatch_reason: str | None = None
            for ev in reversed(ledger.get("events", [])):
                if isinstance(ev, dict) and ev.get("kind") == "USAGE_SEMANTICS_MISMATCH":
                    ev_data = ev.get("data")
                    if isinstance(ev_data, dict) and isinstance(ev_data.get("reason"), str):
                        mismatch_reason = ev_data["reason"]
                        break
            mismatch_err = (
                f"PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing: {mismatch_reason}"
                if mismatch_reason
                else "PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing."
            )
            if mismatch_err not in report.setdefault("errors", []):
                report["errors"].append(mismatch_err)
            if write_outputs_cb is not None:
                write_outputs_cb()
            if ledger_path is not None:
                if ledger.get("last_g4_status") == "PASSED":
                    ledger["last_g4_status"] = "BLOCKED"
                task_runner._append_event(
                    ledger,
                    "G4_USAGE_SEMANTICS_MISMATCH_PAUSED",
                    {"candidate_sha": candidate_sha, "reason": mismatch_reason},
                )
                task_runner.save_ledger(ledger_path, ledger)
            if tracker_path is not None and tracker is not None:
                # P1-001 & P2-001: Usage-semantics mismatch pause must not consume a G4
                # round in tracker["attempts"] or tracker["completed_attempts"]; only the
                # in_flight reservation popped above is released and persisted.
                task_runner.save_g4_tracker(tracker_path, tracker)
            return "PAUSED_USAGE_SEMANTICS_MISMATCH"

        prior_changes_requested = (
            "CHANGES_REQUESTED" in prior_sha_statuses
            or _has_prior_blocking_review(
                attempt_roots,
                candidate_sha,
                resume_dir=resume_dir,
                exclude_dir=out_dir,
            )
            or (
                ledger is not None
                and ledger.get("last_g4_candidate_sha") == candidate_sha
                and ledger.get("last_g4_status") == "CHANGES_REQUESTED"
            )
        )
        blocked_by_prior_cr = False
        if effective_gate_status == "PASSED" and prior_changes_requested:
            blocked_by_prior_cr = True
            effective_gate_status = "BLOCKED"
            report["review_gate_status"] = "BLOCKED"
            prior_err = (
                f"Prior blocking review or CHANGES_REQUESTED exists for candidate "
                f"{candidate_sha[:12]}; refusing PASSED."
            )
            if prior_err not in report.setdefault("errors", []):
                report["errors"].append(prior_err)

        if write_outputs_cb is not None and not write_outputs_cb():
            effective_gate_status = "BLOCKED"
            report["review_gate_status"] = "BLOCKED"

        resulting_state: str | None = None
        if ledger is not None and ledger_path is not None:
            if ledger.get("state") in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                task_runner._append_event(
                    ledger,
                    "G4_TERMINAL_STATE_PRESERVED",
                    {
                        "candidate_sha": candidate_sha,
                        "gate_status": effective_gate_status,
                    },
                )
                task_runner.save_ledger(ledger_path, ledger)
                resulting_state = str(ledger["state"])
            else:
                if effective_gate_status in {"PASSED", "CHANGES_REQUESTED"}:
                    ledger["g4_rounds_total"] = int(ledger.get("g4_rounds_total", 0)) + 1
                spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                limit = float(ledger.get("budget_limit_usd", 0.0))
                reserved = task_runner._active_reserved_usd(ledger)
                committed = round(spent + reserved, 8)
                budget_exceeded = ledger.get("state") == "PAUSED_BUDGET" or (
                    limit > 0 and committed > round(limit, 8)
                )
                if effective_gate_status in {"PASSED", "CHANGES_REQUESTED"}:
                    ledger["g4_rounds_in_packet"] = (
                        int(ledger.get("g4_rounds_in_packet", 0)) + 1
                    )
                ledger["last_g4_candidate_sha"] = candidate_sha
                ledger["last_g4_status"] = effective_gate_status
                ledger["transient_retries_in_stage"] = 0

                if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                    ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                    task_runner._append_event(
                        ledger,
                        "G4_USAGE_SEMANTICS_MISMATCH_PAUSED",
                        {"candidate_sha": candidate_sha},
                    )
                elif budget_exceeded:
                    ledger["state"] = "PAUSED_BUDGET"
                    task_runner._append_event(
                        ledger,
                        "G4_BUDGET_PAUSED",
                        {
                            "candidate_sha": candidate_sha,
                            "spent_usd": spent,
                            "reserved_usd": reserved,
                            "committed_usd": committed,
                            "limit_usd": limit,
                        },
                    )
                elif effective_gate_status == "PASSED":
                    ledger["candidate_sha"] = candidate_sha
                    ledger["state"] = "READY_FOR_ACCEPTANCE"
                    task_runner._append_event(
                        ledger, "G4_PASSED", {"candidate_sha": candidate_sha}
                    )
                elif blocked_by_prior_cr:
                    ledger["candidate_sha"] = None
                    ledger["state"] = "BLOCKED"
                    ledger["last_g4_status"] = "BLOCKED"
                    task_runner._append_event(
                        ledger,
                        "G4_BLOCKED_PRIOR_CHANGES_REQUESTED",
                        {"candidate_sha": candidate_sha},
                    )
                elif effective_gate_status == "CHANGES_REQUESTED":
                    ledger["candidate_sha"] = None
                    ledger["consecutive_failed_candidates"] = (
                        int(ledger.get("consecutive_failed_candidates", 0)) + 1
                    )
                    task_runner._apply_candidate_failure_breakers(ledger)
                    task_runner._append_event(
                        ledger,
                        "G4_CHANGES_REQUESTED",
                        {"candidate_sha": candidate_sha},
                    )
                else:
                    ledger["state"] = effective_gate_status
                    task_runner._append_event(
                        ledger,
                        f"G4_{effective_gate_status}",
                        {"candidate_sha": candidate_sha, "errors": report.get("errors", [])},
                    )
                task_runner.save_ledger(ledger_path, ledger)
                resulting_state = str(ledger["state"])

        if tracker_path is not None and tracker is not None:
            if reservation_id:
                att_entry: dict[str, Any] = {
                    "candidate_sha": candidate_sha,
                    "status": effective_gate_status,
                    "out_dir": norm_out,
                    "completed_at_utc": completed_at,
                }
                if pkt_epoch is not None:
                    att_entry["packet_epoch"] = pkt_epoch
                tracker["attempts"][reservation_id] = att_entry
            comp_entry: dict[str, Any] = {
                "candidate_sha": candidate_sha,
                "status": effective_gate_status,
                "completed_at_utc": completed_at,
            }
            if pkt_epoch is not None:
                comp_entry["packet_epoch"] = pkt_epoch
            tracker.setdefault("completed_attempts", {})[norm_out] = comp_entry
            if effective_gate_status in {"PASSED", "CHANGES_REQUESTED", "BLOCKED"}:
                tracker["completed_rounds"] = int(tracker.get("completed_rounds", 0)) + 1
                if pkt_epoch is not None:
                    pkt_map = tracker.setdefault("packet_rounds", {})
                    pkt_map[pkt_epoch] = int(pkt_map.get(pkt_epoch, 0)) + 1
            try:
                task_runner.save_g4_tracker(tracker_path, tracker)
            except OSError as exc:
                t_err = f"Failed to save g4-tracker.json at {tracker_path}: {exc}"
                report["review_gate_status"] = "BLOCKED"
                if t_err not in report.setdefault("errors", []):
                    report["errors"].append(t_err)
                if ledger is not None and ledger_path is not None:
                    if ledger.get("state") not in {
                        "PAUSED_BUDGET",
                        "PAUSED_USAGE_SEMANTICS_MISMATCH",
                        "VERIFIED",
                        "ESCALATE_TO_HUMAN",
                    }:
                        ledger["state"] = "BLOCKED"
                    if ledger.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                        ledger["last_g4_status"] = "BLOCKED"
                    task_runner._append_event(
                        ledger,
                        "G4_TRACKER_SAVE_FAILED_BLOCKED",
                        {"error": t_err, "candidate_sha": candidate_sha},
                    )
                    task_runner.save_ledger(ledger_path, ledger)
                    resulting_state = str(ledger["state"])

        return resulting_state

    if tracker_path is not None:
        with task_runner._ledger_lock(tracker_path):
            if ledger_path is not None and ledger_path.is_file():
                with task_runner._ledger_lock(ledger_path):
                    return _update_locked()
            return _update_locked()
    if ledger_path is not None:
        if ledger_path.is_file():
            with task_runner._ledger_lock(ledger_path):
                return _update_locked()
        return _update_locked()
    return None


def _release_g4_reservation_on_abort(
    tracker_path: Path | None,
    ledger_path: Path | None,
    reservation_id: str | None,
    *,
    git_top: Path,
    candidate_sha: str,
    out_dir: Path | None = None,
    states: dict[str, PassState] | None = None,
    reused_passes: list[str] | None = None,
    active_backend: str = "codex",
    active_model: str | None = None,
    primary_model: str | None = None,
    route_models_by_tag: dict[str, str] | None = None,
    owns_lock: bool = True,
) -> None:
    """Reconcile unbilled raw spend and release G4 reservation on abnormal exit."""
    if not reservation_id:
        return

    def _release_locked() -> None:
        tracker: dict[str, Any] | None = None
        if tracker_path is not None and tracker_path.is_file():
            try:
                tracker = task_runner.load_g4_tracker(tracker_path)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError):
                tracker = None

        has_tracker_res = tracker is not None and reservation_id in tracker.get("in_flight", {})
        eff_out_dir = out_dir
        if eff_out_dir is None and has_tracker_res and tracker is not None:
            inflight_ent = tracker["in_flight"].get(reservation_id)
            raw_out = inflight_ent.get("out_dir") if isinstance(inflight_ent, dict) else None
            if raw_out:
                eff_out_dir = Path(raw_out)

        if ledger_path is not None and ledger_path.is_file():
            ledger = task_runner.load_ledger(ledger_path, repo_root=git_top)
            active = ledger.get("active_g4_reservations", {})
            has_ledger_res = reservation_id in active
            if (
                eff_out_dir is None
                and has_ledger_res
                and isinstance(active.get(reservation_id), dict)
            ):
                raw_led_out = active[reservation_id].get("out_dir")
                if raw_led_out:
                    eff_out_dir = Path(raw_led_out)

            eff_states = states or {
                p: PassState(pass_name=p, lens=lens) for p, lens in PASS_LENS_MAP.items()
            }
            bill_entries: list[dict[str, Any]] = []
            if owns_lock and eff_out_dir is not None and eff_out_dir.is_dir():
                bill_entries, _ = _plan_raw_log_billing(
                    out_dir=eff_out_dir,
                    states=eff_states,
                    reused_passes=list(reused_passes or ()),
                    active_backend=active_backend,
                    active_model=active_model,
                    primary_model=primary_model,
                    route_models_by_tag=dict(route_models_by_tag or {}),
                )

            if has_ledger_res or (owns_lock and _has_unbilled_entries(ledger, bill_entries)):
                if owns_lock and bill_entries:
                    _apply_bill_entries_in_memory(ledger, bill_entries)
                res_meta = active.pop(reservation_id, None) if has_ledger_res else None
                spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                limit = float(ledger.get("budget_limit_usd", 0.0))
                reserved = task_runner._active_reserved_usd(ledger)
                committed = round(spent + reserved, 8)
                over_budget = ledger.get("state") == "PAUSED_BUDGET" or (
                    limit > 0 and committed > round(limit, 8)
                )
                if has_ledger_res:
                    epoch_ok = (
                        isinstance(res_meta, dict)
                        and int(ledger.get("packet_version", 1))
                        == int(res_meta.get("packet_version", -1))
                        and str(ledger.get("task_id", ""))
                        == str(res_meta.get("task_id", ""))
                    )
                    if ledger.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                        if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                            ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                        elif over_budget:
                            ledger["state"] = "PAUSED_BUDGET"
                        elif epoch_ok:
                            ledger["state"] = "BLOCKED"
                        if epoch_ok:
                            ledger["last_g4_candidate_sha"] = candidate_sha
                            ledger["last_g4_status"] = "ABORTED"
                    task_runner._append_event(
                        ledger,
                        "G4_ABORTED_RELEASE" if epoch_ok else "G4_STALE_RESERVATION_ABORTED",
                        {"candidate_sha": candidate_sha, "reservation_id": reservation_id},
                    )
                elif (
                    over_budget
                    or ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH"
                ) and ledger.get("state") not in {
                    "VERIFIED",
                    "ESCALATE_TO_HUMAN",
                }:
                    if ledger.get("state") != "PAUSED_USAGE_SEMANTICS_MISMATCH":
                        ledger["state"] = "PAUSED_BUDGET"
                task_runner.save_ledger(ledger_path, ledger)

        if has_tracker_res and tracker is not None and tracker_path is not None:
            entry = tracker["in_flight"].pop(reservation_id, None)
            raw_out = entry.get("out_dir") if isinstance(entry, dict) else None
            target_out = raw_out or (str(eff_out_dir) if eff_out_dir is not None else None)
            if target_out:
                norm_out = task_runner._norm_attempt_dir(target_out)
                completed_at = datetime.now(timezone.utc).isoformat()
                tracker["attempts"][reservation_id] = {
                    "candidate_sha": candidate_sha,
                    "status": "ABORTED",
                    "out_dir": norm_out,
                    "completed_at_utc": completed_at,
                }
                if owns_lock:
                    tracker.setdefault("completed_attempts", {})[norm_out] = {
                        "candidate_sha": candidate_sha,
                        "status": "ABORTED",
                        "completed_at_utc": completed_at,
                    }
            task_runner.save_g4_tracker(tracker_path, tracker)

    if tracker_path is not None:
        with task_runner._ledger_lock(tracker_path):
            if ledger_path is not None and ledger_path.is_file():
                with task_runner._ledger_lock(ledger_path):
                    _release_locked()
            else:
                _release_locked()
    elif ledger_path is not None and ledger_path.is_file():
        with task_runner._ledger_lock(ledger_path):
            _release_locked()


def _extract_nonneg_finite_float(raw: Any) -> float | None:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    val = float(raw)
    return val if math.isfinite(val) and val >= 0.0 else None


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    explicit_idle_cli = any(
        a == "--idle-timeout" or a.startswith("--idle-timeout=") for a in raw_argv
    )
    args = _build_parser().parse_args(argv)
    if args.max_transient_retries is not None and args.max_transient_retries < 0:
        print(
            f"[codex_room_review] BLOCKED: --max-transient-retries must be >= 0, "
            f"got {args.max_transient_retries}.",
            file=sys.stderr,
        )
        return 2
    if not math.isfinite(args.timeout) or args.timeout < 0:
        print(
            f"[codex_room_review] BLOCKED: --timeout must be >= 0, got {args.timeout}.",
            file=sys.stderr,
        )
        return 2
    if not math.isfinite(args.idle_timeout) or args.idle_timeout < 0:
        print(
            f"[codex_room_review] BLOCKED: --idle-timeout must be >= 0, got {args.idle_timeout}.",
            file=sys.stderr,
        )
        return 2
    if args.agy_idle_timeout is not None and (
        not math.isfinite(args.agy_idle_timeout) or args.agy_idle_timeout < 0
    ):
        print(
            f"[codex_room_review] BLOCKED: --agy-idle-timeout must be >= 0, "
            f"got {args.agy_idle_timeout}.",
            file=sys.stderr,
        )
        return 2
    repo_root = args.repo_root.resolve()
    policy_data, excluded_prefixes, policy_err = load_model_policy(
        repo_root, require_exists=False
    )
    if policy_err:
        print(f"[codex_room_review] BLOCKED: {policy_err}", file=sys.stderr)
        return 2
    if args.model and is_excluded_model(args.model, excluded_prefixes):
        print(
            f"[codex_room_review] BLOCKED: --model {args.model!r} "
            "is excluded by model-policy.json.",
            file=sys.stderr,
        )
        return 2
    if args.fallback_model and is_excluded_model(args.fallback_model, excluded_prefixes):
        print(
            f"[codex_room_review] BLOCKED: --fallback-model {args.fallback_model!r} "
            "is excluded by model-policy.json.",
            file=sys.stderr,
        )
        return 2

    schema_bytes = SCHEMA_PATH.read_bytes()
    schema_sha256 = hashlib.sha256(schema_bytes).hexdigest()
    schema = json.loads(schema_bytes.decode("utf-8"))
    schema_errors = validate_strict_json_schema(schema)
    if schema_errors:
        print(
            f"[codex_room_review] Invalid review-output.schema.json: {schema_errors}",
            file=sys.stderr,
        )
        return 2

    try:
        info = resolve_commit_info(repo_root, args.commit, args.base)
    except (ValueError, TimeoutError) as exc:
        print(f"[codex_room_review] {exc}", file=sys.stderr)
        return 2
    git_top = Path(info["git_top"])
    effective_prefixes = excluded_prefixes
    if git_top != repo_root:
        git_policy, git_prefixes, git_policy_err = load_model_policy(
            git_top, require_exists=False
        )
        if git_policy_err:
            print(f"[codex_room_review] BLOCKED: {git_policy_err}", file=sys.stderr)
            return 2
        policy_data = git_policy
        effective_prefixes = git_prefixes
        if args.model and is_excluded_model(args.model, effective_prefixes):
            print(
                f"[codex_room_review] BLOCKED: --model {args.model!r} is excluded.",
                file=sys.stderr,
            )
            return 2
        if args.fallback_model and is_excluded_model(args.fallback_model, effective_prefixes):
            print(
                f"[codex_room_review] BLOCKED: --fallback-model {args.fallback_model!r} "
                "is excluded.",
                file=sys.stderr,
            )
            return 2

    window_guard_enabled, window_exhausted_pct, guard_err = extract_codex_window_guard_config(
        policy_data
    )
    if guard_err:
        print(f"[codex_room_review] BLOCKED: {guard_err}", file=sys.stderr)
        return 2
    try:
        route_plan = resolve_reviewer_route_plan(
            policy_data,
            effective_prefixes,
            sequential_override=bool(args.sequential),
            model_override=(args.model if args.backend != "agy" else None),
            fallback_model_override=(
                (args.model or args.fallback_model)
                if args.backend == "agy"
                else args.fallback_model
            ),
            allow_unqualified_fallback=(args.backend == "agy"),
            max_transient_retries_override=args.max_transient_retries,
        )
    except ValueError as exc:
        print(f"[codex_room_review] BLOCKED: {exc}", file=sys.stderr)
        return 2
    qualified_routes = [r.model for r in route_plan.fallbacks]
    max_transient_retries = extract_max_transient_retries(policy_data)
    policy_file = git_top / "harness" / "model-policy.json"
    policy_sha256 = (
        hashlib.sha256(policy_file.read_bytes()).hexdigest()
        if policy_file.is_file()
        else hashlib.sha256(b"").hexdigest()
    )

    resume_dir: Path | None = None
    if args.resume_from is not None:
        resume_dir = args.resume_from.resolve()
        if not resume_dir.is_dir():
            print(
                f"[codex_room_review] BLOCKED: --resume-from dir not found: {resume_dir}",
                file=sys.stderr,
            )
            return 2

    candidate_sha = info["candidate_sha"]
    explicit_prior_reviews, explicit_prior_errs = _load_explicit_prior_reviews(args.prior_review)
    if args.consolidate_only is None:
        if explicit_prior_errs:
            print(
                f"[codex_room_review] BLOCKED: {'; '.join(explicit_prior_errs)}",
                file=sys.stderr,
            )
            return 2
        if args.scope_freeze_base_sha is not None:
            _, _, sf_pre_err = _compute_scope_freeze_diff_intervals(
                git_top, args.scope_freeze_base_sha, candidate_sha
            )
            if sf_pre_err:
                print(f"[codex_room_review] BLOCKED: {sf_pre_err}", file=sys.stderr)
                return 2
        if args.backlog_out is not None:
            pre_out_dir = (
                args.out_dir.resolve()
                if args.out_dir is not None
                else (git_top / "harness" / "runs" / args.task_id / "attempts" / "preflight")
            )
            pre_ledger_path = _resolve_g4_ledger_path(args, git_top)
            pre_root_run_dir = (
                pre_ledger_path.parent
                if pre_ledger_path is not None and pre_ledger_path.is_file()
                else (pre_out_dir.parent.parent if pre_out_dir.parent.name == "attempts" else None)
            )
            b_safe_err = _validate_backlog_target_safe(
                args.backlog_out,
                None,
                root_run_dir=pre_root_run_dir,
                out_dir=pre_out_dir,
                repo_root=git_top,
            )
            if b_safe_err:
                print(f"[codex_room_review] BLOCKED: {b_safe_err}", file=sys.stderr)
                return 2
    if args.out_dir is not None:
        out_dir = args.out_dir.resolve()
    else:
        ts_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
        attempt_id = args.attempt_id or f"{ts_id}-{os.getpid()}"
        out_dir = (
            git_top
            / "harness"
            / "runs"
            / args.task_id
            / "attempts"
            / f"{attempt_id}-{candidate_sha[:12]}"
        ).resolve()

    lock_markers = (
        ".review-attempt.lock",
        ".dispatch-started.json",
        ".reclaimed.json",
        "consolidated-review.json",
        "pass1.prompt.md",
        "pass2.prompt.md",
        "frozen",
    )
    if any((out_dir / marker).exists() for marker in lock_markers):
        print(
            f"[codex_room_review] Write-once refusal: {out_dir} already contains "
            "review artifacts or attempt lock.",
            file=sys.stderr,
        )
        return 2

    active_ledger_path: Path | None = None
    active_tracker_path: Path | None = None
    active_reservation_id: str | None = None
    reservation_meta: dict[str, Any] = {}
    if _should_enforce_g4_caps(args, out_dir, git_top):
        active_ledger_path = _resolve_g4_ledger_path(args, git_top)
        preflight_rc, active_tracker_path, active_reservation_id = _preflight_g4_caps(
            args,
            out_dir,
            git_top,
            candidate_sha,
            active_ledger_path,
            route_plan=route_plan,
            policy_data=policy_data,
            excluded_prefixes=effective_prefixes,
            qualified_routes=qualified_routes,
            max_transient_retries=max_transient_retries,
            commit_base_sha=info["base_sha"],
            reservation_meta_out=reservation_meta,
        )
        if preflight_rc is not None:
            return preflight_rc
        if resume_dir is None and args.resume_from is not None:
            resume_dir = Path(args.resume_from).resolve()

    abort_ctx: dict[str, Any] = {
        "out_dir": out_dir,
        "states": None,
        "reused_passes": [],
        "active_backend": "codex",
        "active_model": args.model,
        "primary_model": args.model,
        "route_models_by_tag": {},
        "owns_lock": False,
    }

    agy_idle_timeout_sec = DEFAULT_AGY_IDLE_TIMEOUT_SEC

    def _run_after_preflight() -> int:
        return _execute_after_preflight(
            args=args,
            git_top=git_top,
            out_dir=out_dir,
            info=info,
            candidate_sha=candidate_sha,
            policy_data=policy_data,
            effective_prefixes=effective_prefixes,
            route_plan=route_plan,
            qualified_routes=qualified_routes,
            max_transient_retries=max_transient_retries,
            agy_idle_timeout_sec=agy_idle_timeout_sec,
            window_guard_enabled=window_guard_enabled,
            window_exhausted_pct=window_exhausted_pct,
            policy_sha256=policy_sha256,
            schema=schema,
            schema_sha256=schema_sha256,
            resume_dir=resume_dir,
            active_ledger_path=active_ledger_path,
            active_tracker_path=active_tracker_path,
            active_reservation_id=active_reservation_id,
            reservation_meta=reservation_meta,
            abort_ctx=abort_ctx,
            explicit_prior_reviews=explicit_prior_reviews,
            explicit_prior_errs=explicit_prior_errs,
        )

    try:
        ledger_for_cfg = active_ledger_path or _resolve_g4_ledger_path(args, git_top)
        loaded_cfg_ledger: dict[str, Any] | None = None
        if ledger_for_cfg is not None and ledger_for_cfg.is_file():
            try:
                loaded_cfg_ledger = task_runner.load_ledger(ledger_for_cfg, repo_root=git_top)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                print(
                    f"[codex_room_review] BLOCKED: Invalid ledger.json at "
                    f"{ledger_for_cfg}: {exc}",
                    file=sys.stderr,
                )
                return 2
        if args.max_transient_retries is not None:
            max_transient_retries = int(args.max_transient_retries)
        elif loaded_cfg_ledger is not None:
            cb_cfg = loaded_cfg_ledger.get("circuit_breakers")
            raw_r = (
                cb_cfg.get("max_transient_retries_per_provider_pass")
                if isinstance(cb_cfg, dict)
                else None
            )
            if is_strict_int(raw_r):
                ledger_retries = max(0, int(raw_r))
                if ledger_retries != max_transient_retries:
                    max_transient_retries = ledger_retries
                    route_plan = resolve_reviewer_route_plan(
                        policy_data,
                        effective_prefixes,
                        sequential_override=bool(args.sequential),
                        model_override=(args.model if args.backend != "agy" else None),
                        fallback_model_override=(
                            (args.model or args.fallback_model)
                            if args.backend == "agy"
                            else args.fallback_model
                        ),
                        allow_unqualified_fallback=(args.backend == "agy"),
                        max_transient_retries_override=ledger_retries,
                    )

        l_deadlines = (
            loaded_cfg_ledger.get("deadlines_sec")
            if isinstance(loaded_cfg_ledger, dict)
            else None
        )
        l_agy_idle = (
            _extract_nonneg_finite_float(l_deadlines.get("reviewer_agy_pass_idle"))
            if isinstance(l_deadlines, dict)
            else None
        )
        p_cb = policy_data.get("circuit_breakers") if isinstance(policy_data, dict) else None
        p_deadlines = p_cb.get("deadlines_sec") if isinstance(p_cb, dict) else None
        p_agy_idle = (
            _extract_nonneg_finite_float(p_deadlines.get("reviewer_agy_pass_idle"))
            if isinstance(p_deadlines, dict)
            else None
        )
        if l_agy_idle is not None:
            configured_agy_idle = l_agy_idle
        elif p_agy_idle is not None:
            configured_agy_idle = p_agy_idle
        else:
            configured_agy_idle = DEFAULT_AGY_IDLE_TIMEOUT_SEC

        if args.agy_idle_timeout is not None:
            agy_idle_timeout_sec = float(args.agy_idle_timeout)
        elif explicit_idle_cli:
            if args.idle_timeout <= 0:
                agy_idle_timeout_sec = 0.0
            elif args.idle_timeout >= 180.0:
                agy_idle_timeout_sec = max(float(args.idle_timeout), configured_agy_idle)
            else:
                agy_idle_timeout_sec = float(args.idle_timeout)
        else:
            agy_idle_timeout_sec = configured_agy_idle

        return _run_after_preflight()
    finally:
        _release_g4_reservation_on_abort(
            active_tracker_path,
            active_ledger_path,
            active_reservation_id,
            git_top=git_top,
            candidate_sha=candidate_sha,
            out_dir=abort_ctx["out_dir"],
            states=abort_ctx["states"],
            reused_passes=abort_ctx["reused_passes"],
            active_backend=abort_ctx["active_backend"],
            active_model=abort_ctx["active_model"],
            primary_model=abort_ctx["primary_model"],
            route_models_by_tag=abort_ctx["route_models_by_tag"],
            owns_lock=bool(abort_ctx["owns_lock"]),
        )


def _verify_frozen_tree_integrity(
    tree_path: Path,
    *,
    expected_hash: str,
    label: str = "--frozen-tree",
    raw_path: Path | None = None,
) -> tuple[str | None, str | None]:
    """Validate symlink/reparse safety and SHA-256 hash of a frozen tree."""
    if raw_path is not None:
        if is_reparse_or_symlink(raw_path):
            return None, f"Refused symlink/reparse {label} path: {raw_path}"
        if not raw_path.exists() or not raw_path.is_dir():
            return None, f"{label} directory not found or invalid: {raw_path}"
    if is_reparse_or_symlink(tree_path):
        return None, f"Refused symlink/reparse {label} path: {tree_path}"
    if not tree_path.exists() or not tree_path.is_dir():
        return None, f"{label} directory not found or invalid: {tree_path}"
    try:
        for entry in tree_path.rglob("*"):
            if is_reparse_or_symlink(entry):
                return None, f"Refused symlink/reparse entry inside {label}: {entry}"
        actual_hash, _ = compute_tree_sha256(tree_path)
    except OSError as exc:
        return None, f"Failed hashing {label} ({tree_path}): {exc}"
    if actual_hash != expected_hash:
        return actual_hash, (
            f"{label} SHA-256 mismatch: expected {expected_hash}, got {actual_hash}"
        )
    return actual_hash, None


def _execute_after_preflight(
    *,
    args: argparse.Namespace,
    git_top: Path,
    out_dir: Path,
    info: dict[str, Any],
    candidate_sha: str,
    policy_data: dict[str, Any] | None,
    effective_prefixes: tuple[str, ...],
    route_plan: ReviewerRoutePlan,
    qualified_routes: list[str],
    max_transient_retries: int,
    agy_idle_timeout_sec: float = DEFAULT_AGY_IDLE_TIMEOUT_SEC,
    window_guard_enabled: bool = True,
    window_exhausted_pct: float = 90.0,
    policy_sha256: str,
    schema: dict[str, Any],
    schema_sha256: str,
    resume_dir: Path | None,
    active_ledger_path: Path | None,
    active_tracker_path: Path | None,
    active_reservation_id: str | None,
    reservation_meta: dict[str, Any] | None = None,
    abort_ctx: dict[str, Any] | None = None,
    explicit_prior_reviews: list[dict[str, Any]] | None = None,
    explicit_prior_errs: list[str] | None = None,
) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    lock_path = out_dir / ".review-attempt.lock"
    _, lock_create_time = get_process_identity(os.getpid())
    lock_payload: dict[str, Any] = {
        "reservation_id": active_reservation_id,
        "pid": os.getpid(),
        "process_create_time": (
            reservation_meta.get("process_create_time")
            if isinstance(reservation_meta, dict)
            and reservation_meta.get("process_create_time") is not None
            else lock_create_time
        ),
        "hard_deadline_utc": (
            reservation_meta.get("hard_deadline_utc")
            if isinstance(reservation_meta, dict)
            else None
        ),
        "candidate_sha": candidate_sha,
        "task_id": args.task_id,
        "dry_run": bool(args.dry_run),
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    try:
        with lock_path.open("x", encoding="utf-8") as lock_fh:
            lock_fh.write(json.dumps(lock_payload, indent=2) + "\n")
    except FileExistsError:
        print(
            f"[codex_room_review] Write-once refusal: concurrent or duplicate attempt "
            f"lock exists at {lock_path}.",
            file=sys.stderr,
        )
        return 2
    if abort_ctx is not None:
        abort_ctx["owns_lock"] = True

    if args.consolidate_only:
        p1_path, p2_path = args.consolidate_only
        p1_data = json.loads(p1_path.read_text(encoding="utf-8")) if p1_path.is_file() else None
        p2_data = json.loads(p2_path.read_text(encoding="utf-8")) if p2_path.is_file() else None
        tmp_dir = tempfile.mkdtemp(prefix="crr-consolidate-")
        try:
            frozen_meta = materialize_frozen_tree(
                git_top,
                candidate_sha,
                Path(tmp_dir) / "topstep-chart-app",
                base_sha=info["base_sha"],
            )
            expected_tree_hash = frozen_meta["frozen_tree_sha256"]
            if args.frozen_tree is not None:
                raw_frozen_tree = args.frozen_tree
                if is_reparse_or_symlink(raw_frozen_tree):
                    raise ValueError(
                        f"Refused symlink/reparse --frozen-tree path: {raw_frozen_tree}"
                    )
                if not raw_frozen_tree.exists() or not raw_frozen_tree.is_dir():
                    raise ValueError(
                        f"--frozen-tree directory not found or invalid: {raw_frozen_tree}"
                    )
                eff_frozen_tree = raw_frozen_tree.resolve()
                _, pre_err = _verify_frozen_tree_integrity(
                    eff_frozen_tree,
                    expected_hash=expected_tree_hash,
                    label="--frozen-tree",
                    raw_path=raw_frozen_tree,
                )
                if pre_err:
                    raise ValueError(pre_err)
            else:
                eff_frozen_tree = Path(frozen_meta["dest_dir"])

            if explicit_prior_errs:
                raise ValueError("; ".join(explicit_prior_errs))
            sf_ledger, sf_root_dir, sf_attempt_roots, sf_attempt_dirs, sf_ctx_err = _resolve_scope_freeze_context(
                args, git_top=git_top, out_dir=out_dir
            )
            if sf_ctx_err:
                raise ValueError(sf_ctx_err)

            report = consolidate_reviews(
                p1_data,
                p2_data,
                expected_sha=candidate_sha,
                frozen_tree=eff_frozen_tree,
                repo_root=git_top,
                verify_reproduction=True,
                scope_freeze_base_sha=args.scope_freeze_base_sha,
                prior_reviews=explicit_prior_reviews,
                ledger_data=sf_ledger,
                backlog_out=args.backlog_out,
                out_dir=out_dir,
                root_run_dir=sf_root_dir,
                attempt_roots=sf_attempt_roots,
                attempt_dirs=sf_attempt_dirs,
            )
            post_label = "--frozen-tree" if args.frozen_tree is not None else "frozen-src snapshot"
            _, post_err = _verify_frozen_tree_integrity(
                eff_frozen_tree,
                expected_hash=expected_tree_hash,
                label=post_label,
                raw_path=args.frozen_tree,
            )
            if post_err:
                raise ValueError(
                    f"Read-only violation during reproduction in {post_label}: {post_err}"
                )
            report["frozen_tree_sha256"] = expected_tree_hash
            report["qualified"] = False
        except (ValueError, RuntimeError, TimeoutError, OSError) as exc:
            err_msg = f"Invalid or unverified frozen tree in --consolidate-only: {exc}"
            print(f"[codex_room_review] BLOCKED: {err_msg}", file=sys.stderr)
            report = {
                "revision_sha": candidate_sha,
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "passes_completed": 0,
                "independent_contexts": False,
                "review_gate_status": "BLOCKED",
                "blocking_open_count": 0,
                "deferred_backlog_count": 0,
                "unsupported_count": 0,
                "advisory_count": 0,
                "scope_freeze_applied": False,
                "scope_freeze_base_sha": None,
                "backlog_path": None,
                "consolidated_findings": [],
                "test_quality_issues": [],
                "unverified_areas": [],
                "errors": [err_msg],
                "qualified": False,
            }
        finally:
            cleanup_readonly_tree(Path(tmp_dir))
        if not _write_once_outputs(out_dir, report):
            return 2
        print(f"[codex_room_review] status={report['review_gate_status']} out={out_dir}")
        if report["review_gate_status"] == "BLOCKED":
            return 2
        if args.fail_on_blocking and report["blocking_open_count"] > 0:
            return 1
        return 0

    frozen_dir = out_dir / "frozen"
    frozen_src_dir = frozen_dir / "topstep-chart-app"
    try:
        frozen_meta = materialize_frozen_tree(
            git_top, candidate_sha, frozen_src_dir, base_sha=info["base_sha"]
        )
    except (ValueError, RuntimeError, TimeoutError) as exc:
        print(f"[codex_room_review] {exc}", file=sys.stderr)
        return 2
    info["frozen_src_dir"] = frozen_meta["dest_dir"]
    info["patch_path"] = frozen_meta["patch_path"]
    patch_file_path = Path(frozen_meta["patch_path"]) if frozen_meta["patch_path"] else None
    patch_sha_before = (
        hashlib.sha256(patch_file_path.read_bytes()).hexdigest()
        if patch_file_path and patch_file_path.is_file()
        else None
    )

    def _patch_modified() -> bool:
        if patch_file_path is None:
            return False
        if not patch_file_path.is_file():
            return True
        return hashlib.sha256(patch_file_path.read_bytes()).hexdigest() != patch_sha_before

    default_task_text = (
        "No Task Packet file supplied; review candidate commit against AGENTS.md, "
        "implementation_plan.md, and docs/WORKSPACE_PROTOCOL.md."
    )
    task_text = (
        args.task_packet.read_text(encoding="utf-8")
        if args.task_packet and args.task_packet.is_file()
        else default_task_text
    )
    packet_sha256 = hashlib.sha256(task_text.encode("utf-8")).hexdigest()
    prompt1 = render_prompt(PROMPTS_DIR / "pass1-correctness.md", info, task_text)
    prompt2 = render_prompt(PROMPTS_DIR / "pass2-security.md", info, task_text)
    prompt1_path = out_dir / "pass1.prompt.md"
    prompt2_path = out_dir / "pass2.prompt.md"
    prompt1_path.write_text(prompt1, encoding="utf-8")
    prompt2_path.write_text(prompt2, encoding="utf-8")

    frozen_prompts_dir = frozen_dir / "prompts"
    frozen_prompts_dir.mkdir(parents=True, exist_ok=True)
    frozen_prompt1_path = frozen_prompts_dir / "pass1.prompt.md"
    frozen_prompt2_path = frozen_prompts_dir / "pass2.prompt.md"
    frozen_prompt1_path.write_text(prompt1, encoding="utf-8")
    frozen_prompt2_path.write_text(prompt2, encoding="utf-8")
    os.chmod(frozen_prompt1_path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)
    os.chmod(frozen_prompt2_path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)

    if args.dry_run:
        try:
            resolve_agy_command()
            agy_available = True
        except FileNotFoundError:
            agy_available = False
        meta = {
            "dry_run": True,
            "candidate_sha": candidate_sha,
            "base_sha": info["base_sha"],
            "frozen_src_dir": str(frozen_src_dir),
            "patch_path": frozen_meta["patch_path"],
            "frozen_tree_sha256": frozen_meta["frozen_tree_sha256"],
            "worktree_dirty": info["worktree_dirty"],
            "schema_valid": True,
            "backend": args.backend,
            "fallback_model": args.fallback_model,
            "qualified_routes": qualified_routes,
            "agy_available": agy_available,
            "out_dir": str(out_dir),
            "runtime_pass1": str(args.runtime_root / "topstep-review-pass1"),
            "runtime_pass2": str(args.runtime_root / "topstep-review-pass2"),
        }
        print(json.dumps(meta, indent=2))
        return 0

    expected_prov_by_pass = {
        pass_name: _build_expected_provenance(
            candidate_sha=candidate_sha,
            base_sha=info["base_sha"],
            packet_sha256=packet_sha256,
            policy_sha256=policy_sha256,
            schema_sha256=schema_sha256,
            lens=lens,
            frozen_tree_sha256=frozen_meta["frozen_tree_sha256"],
        )
        for pass_name, lens in PASS_LENS_MAP.items()
    }
    states: dict[str, PassState] = {
        pass_name: PassState(pass_name=pass_name, lens=lens)
        for pass_name, lens in PASS_LENS_MAP.items()
    }
    reused_passes: list[str] = []
    exhausted_quota_pools: list[str] = []

    def _resolve_active_route(backend_name: str, model_name: str | None) -> RouteSpec:
        if backend_name == "codex":
            if model_name is None or model_name == route_plan.primary.model:
                return route_plan.primary
            return resolve_reviewer_route_plan(
                policy_data,
                effective_prefixes,
                sequential_override=bool(args.sequential),
                model_override=model_name,
                max_transient_retries_override=args.max_transient_retries,
            ).primary
        for fb in route_plan.fallbacks:
            if model_name == fb.model:
                return fb
        eff_agy_model = model_name or DEFAULT_AGY_FALLBACK_MODEL
        return resolve_reviewer_route_plan(
            policy_data,
            effective_prefixes,
            sequential_override=bool(args.sequential),
            fallback_model_override=eff_agy_model,
            allow_unqualified_fallback=(args.backend == "agy"),
            max_transient_retries_override=args.max_transient_retries,
        ).fallbacks[0]

    def _mark_pool_exhausted(model_name: str | None, *, backend_name: str | None = None) -> str:
        pool = resolve_quota_pool(model_name, policy_data, backend=backend_name)
        if pool not in exhausted_quota_pools:
            exhausted_quota_pools.append(pool)
        return pool

    prior_unreused_findings: dict[str, dict[str, Any]] = {}
    resume_block_errors: list[str] = []
    pending_reused_writes: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}

    # Production always uses the boxed Codex path; legacy monkeypatched unit tests replace old seams.
    _use_boxed_codex = (
        _run_codex_pass is _ORIG_RUN_CODEX_PASS
        and _call_verify_role is _ORIG_CALL_VERIFY_ROLE
        and verify_role is _ORIG_VERIFY_ROLE
        and resolve_codex_command is _ORIG_RESOLVE_CODEX_COMMAND
    )

    # Compute contract hashes BEFORE the --resume-from loop (P1-002, P2-02)
    review_script_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    sync_script_path = Path(__file__).resolve().with_name("codex_room_sync.py")
    sync_script_sha256 = (
        hashlib.sha256(sync_script_path.read_bytes()).hexdigest()
        if sync_script_path.is_file()
        else hashlib.sha256(b"").hexdigest()
    )
    script_dir = Path(__file__).resolve().parent
    codex_launch_path = script_dir / "codex_launch.py"
    codex_net_gate_path = script_dir / "codex_net_gate.py"
    codex_box_path = script_dir / "codex_box.py"
    codex_launch_sha256 = (
        hashlib.sha256(codex_launch_path.read_bytes()).hexdigest()
        if codex_launch_path.is_file()
        else hashlib.sha256(b"").hexdigest()
    )
    codex_net_gate_sha256 = (
        hashlib.sha256(codex_net_gate_path.read_bytes()).hexdigest()
        if codex_net_gate_path.is_file()
        else hashlib.sha256(b"").hexdigest()
    )
    codex_box_sha256 = (
        hashlib.sha256(codex_box_path.read_bytes()).hexdigest()
        if codex_box_path.is_file()
        else hashlib.sha256(b"").hexdigest()
    )
    lock_prof_sha256 = hashlib.sha256(
        f"{codex_launch_sha256}:{codex_net_gate_sha256}:{sys.platform}".encode("utf-8")
    ).hexdigest()
    pass1_prompt_sha256 = hashlib.sha256((PROMPTS_DIR / "pass1-correctness.md").read_bytes()).hexdigest()
    pass2_prompt_sha256 = hashlib.sha256((PROMPTS_DIR / "pass2-security.md").read_bytes()).hexdigest()
    prompt_sha_by_pass = {"pass1": pass1_prompt_sha256, "pass2": pass2_prompt_sha256}
    review_contract_by_pass_backend = {
        p_name: {
            "codex": compute_review_contract_sha256(
                "codex",
                review_script_sha256=review_script_sha256,
                prompt_sha256=prompt_sha_by_pass[p_name],
                codex_launch_sha256=codex_launch_sha256,
                codex_net_gate_sha256=codex_net_gate_sha256,
                codex_box_sha256=codex_box_sha256,
                lock_profile_sha256=lock_prof_sha256,
            ),
            "agy": compute_review_contract_sha256(
                "agy",
                review_script_sha256=review_script_sha256,
                prompt_sha256=prompt_sha_by_pass[p_name],
            ),
        }
        for p_name in ("pass1", "pass2")
    }

    if resume_dir is not None:
        resume_consolidated = task_runner._read_optional_json_dict(
            resume_dir / "consolidated-review.json"
        )
        consol_same_sha = (
            isinstance(resume_consolidated, dict)
            and str(resume_consolidated.get("revision_sha", "")).strip() == candidate_sha
        )
        for pass_name, state in states.items():
            loaded = _try_load_reusable_pass(
                resume_dir,
                pass_name,
                expected_prov_by_pass[pass_name],
                schema,
                effective_prefixes,
                expected_review_contracts=(
                    review_contract_by_pass_backend[pass_name] if _use_boxed_codex else None
                ),
            )
            if loaded is not None:
                loaded_payload, loaded_prov = loaded
                # Spec 3.8: hold reused passes in memory until after preflight and .dispatch-started.json
                pending_reused_writes[pass_name] = (loaded_payload, loaded_prov)
                state.payload = loaded_payload
                state.backend = loaded_prov["backend"]
                state.model = loaded_prov["model"]
                state.reused = True
                state.is_complete = True
                reused_passes.append(pass_name)
                continue

            consol_pass_cr = consol_same_sha and isinstance(resume_consolidated, dict) and (
                resume_consolidated.get(f"{pass_name}_verdict") == "CHANGES_REQUESTED"
                or any(
                    isinstance(f, dict)
                    and f.get("blocking") is True
                    and pass_name in (f.get("detected_by") or [])
                    for f in (resume_consolidated.get("consolidated_findings") or [])
                )
            )
            resume_pass_path = resume_dir / f"{pass_name}.json"
            if not resume_pass_path.is_file():
                if consol_pass_cr:
                    resume_block_errors.append(
                        f"Missing {pass_name}.json in --resume-from {resume_dir} "
                        f"despite prior CHANGES_REQUESTED/blocking findings."
                    )
                continue
            try:
                raw_pass_obj = json.loads(resume_pass_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                resume_block_errors.append(
                    f"Malformed {pass_name}.json in --resume-from {resume_dir}: {exc}"
                )
                continue
            if not isinstance(raw_pass_obj, dict):
                resume_block_errors.append(
                    f"Invalid {pass_name}.json in --resume-from {resume_dir}: not an object."
                )
                continue
            raw_sha = str(raw_pass_obj.get("revision_sha", "")).strip()
            if raw_sha != candidate_sha:
                if consol_pass_cr:
                    resume_block_errors.append(
                        f"Stale revision_sha in {pass_name}.json under --resume-from "
                        f"{resume_dir} despite prior CHANGES_REQUESTED for {candidate_sha[:12]}."
                    )
                continue
            pass_val_errs = _validate_pass_payload(
                raw_pass_obj,
                schema,
                expected_sha=candidate_sha,
                expected_lens=state.lens,
            )
            if pass_val_errs:
                resume_block_errors.append(
                    f"Invalid {pass_name}.json in --resume-from {resume_dir}: "
                    f"{'; '.join(pass_val_errs)}"
                )
                continue
            if raw_pass_obj.get("verdict") == "BLOCKED":
                resume_block_errors.append(
                    f"Prior {pass_name}.json in --resume-from {resume_dir} has verdict='BLOCKED'."
                )
                continue
            has_blocking = raw_pass_obj.get("verdict") == "CHANGES_REQUESTED" or any(
                isinstance(f, dict)
                and (
                    str(f.get("severity", "")).lower() in BLOCKING_SEVERITIES
                    or f.get("blocking") is True
                )
                for f in (raw_pass_obj.get("findings") or [])
            )
            if has_blocking:
                prior_unreused_findings[pass_name] = raw_pass_obj

    prompts_by_pass = {
        "pass1": (prompt1, frozen_prompt1_path),
        "pass2": (prompt2, frozen_prompt2_path),
    }

    active_backend = "codex"
    active_model: str | None = args.model
    primary_model: str | None = args.model
    fallback_used = False
    fallback_reason: str | None = None
    forced_gate_status: str | None = None
    stage_extra_errors: list[str] = []
    route_models_by_tag: dict[str, str] = {}

    codex_audit_meta: dict[str, Any] = {}
    codex_pass_transport: dict[str, Any] = {}
    codex_pass_gates: dict[str, Any] = {}
    codex_first_read_files: list[Any] = []

    telemetry_lock = threading.Lock()
    pass_exec_telemetry: dict[str, dict[str, Any]] = {
        p_name: {
            "start_ts_utc": None,
            "end_ts_utc": None,
            "duration_seconds": 0.0,
            "wire_model": None,
            "conversation_id": None,
            "attempt_count": 0,
            "_intervals": [],
        }
        for p_name in ("pass1", "pass2")
    }

    def _sync_abort_ctx() -> None:
        if abort_ctx is None:
            return
        abort_ctx["out_dir"] = out_dir
        abort_ctx["states"] = states
        abort_ctx["reused_passes"] = reused_passes
        abort_ctx["active_backend"] = active_backend
        abort_ctx["active_model"] = active_model
        abort_ctx["primary_model"] = primary_model
        abort_ctx["route_models_by_tag"] = route_models_by_tag

    _sync_abort_ctx()

    def _flush_pending_reused_writes() -> None:
        for p_name, (p_payload, p_prov) in list(pending_reused_writes.items()):
            p_json = out_dir / f"{p_name}.json"
            p_prov_path = out_dir / f"{p_name}.provenance.json"
            if not p_json.is_file():
                p_json.write_text(json.dumps(p_payload, indent=2) + "\n", encoding="utf-8")
            if not p_prov_path.is_file():
                p_prov_path.write_text(json.dumps(p_prov, indent=2) + "\n", encoding="utf-8")
        pending_reused_writes.clear()

    def _release_pre_dispatch_and_exit(
        gate_status: str,
        reason: str,
        detail: str = "",
    ) -> int:
        released = False
        if active_reservation_id:
            rel = task_runner.release_pre_dispatch_reservation(
                active_reservation_id,
                tracker_path=active_tracker_path,
                ledger_path=active_ledger_path,
                out_dir=out_dir,
                candidate_sha=candidate_sha,
                reason=f"{gate_status}:{reason}",
                owner_pid=os.getpid(),
                repo_root=git_top,
            )
            released = bool(rel.get("released") or rel.get("already_released"))
        if detail:
            print(f"[codex_room_review] {detail}", file=sys.stderr)
        print(
            f"status={gate_status} reason={reason} run_released={'true' if released else 'false'}"
        )
        return 2

    def _finalize_and_exit() -> int:
        _flush_pending_reused_writes()
        _sync_abort_ctx()
        sf_ledger, sf_root_dir, sf_attempt_roots, sf_attempt_dirs, sf_ctx_err = _resolve_scope_freeze_context(
            args,
            git_top=git_top,
            out_dir=out_dir,
            ledger_path=active_ledger_path,
            tracker_path=active_tracker_path,
        )
        if explicit_prior_errs:
            for p_err in explicit_prior_errs:
                if p_err not in stage_extra_errors:
                    stage_extra_errors.append(p_err)
        if sf_ctx_err and sf_ctx_err not in stage_extra_errors:
            stage_extra_errors.append(sf_ctx_err)
        report = consolidate_reviews(
            states["pass1"].payload,
            states["pass2"].payload,
            expected_sha=candidate_sha,
            frozen_tree=frozen_src_dir,
            repo_root=git_top,
            verify_reproduction=True,
            scope_freeze_base_sha=args.scope_freeze_base_sha,
            prior_reviews=explicit_prior_reviews,
            ledger_data=sf_ledger,
            backlog_out=args.backlog_out,
            out_dir=out_dir,
            root_run_dir=sf_root_dir,
            attempt_roots=sf_attempt_roots,
            attempt_dirs=sf_attempt_dirs,
            write_backlog=False,
        )
        if forced_gate_status:
            report["review_gate_status"] = forced_gate_status
        for err in stage_extra_errors:
            if err and err not in report["errors"]:
                report["errors"].append(err)
        # Verify and remove harness-created first-read proof files before frozen-tree hash check
        for fr_spec in list(codex_first_read_files):
            if (
                not fr_spec.path.is_file()
                or hashlib.sha256(fr_spec.path.read_bytes()).hexdigest() != fr_spec.sha256
            ):
                report["errors"].append(
                    f"Read-only violation: first-read proof file {fr_spec.filename} was modified."
                )
                report["review_gate_status"] = "BLOCKED"
            else:
                try:
                    fr_spec.path.unlink()
                except OSError:
                    pass
        codex_first_read_files.clear()

        _, post_frozen_err = _verify_frozen_tree_integrity(
            frozen_src_dir,
            expected_hash=frozen_meta["frozen_tree_sha256"],
            label="frozen-src snapshot",
        )
        if post_frozen_err:
            report["errors"].append(
                f"Read-only violation: frozen-src snapshot changed during review ({post_frozen_err})."
            )
            report["review_gate_status"] = "BLOCKED"
        if _patch_modified():
            report["errors"].append(
                "Read-only violation: candidate.patch changed during review."
            )
            report["review_gate_status"] = "BLOCKED"
        if report.get("review_gate_status") in {"BLOCKED", "BLOCKED_AUTH", "BLOCKED_INFRA"}:
            report["backlog_path"] = None
            report["scope_freeze_applied"] = False
            report["scope_freeze_base_sha"] = None
        report["frozen_tree_sha256"] = frozen_meta["frozen_tree_sha256"]
        report["candidate_patch_path"] = frozen_meta["patch_path"]
        report["worktree_dirty_at_review"] = info["worktree_dirty"]
        report["review_backend"] = active_backend
        report["review_model"] = active_model
        report["fallback_used"] = fallback_used
        report["fallback_reason"] = fallback_reason
        report["pass1_backend"] = states["pass1"].backend
        report["pass1_model"] = states["pass1"].model
        report["pass2_backend"] = states["pass2"].backend
        report["pass2_model"] = states["pass2"].model
        report["reused_passes"] = list(reused_passes)
        report["exhausted_quota_pools"] = list(exhausted_quota_pools)
        active_route = _resolve_active_route(active_backend, active_model)
        report["execution_contract_sha256"] = compute_execution_contract_sha256(
            backend=active_backend,
            model=active_model,
            parallel_passes=active_route.parallel_passes,
            launch_stagger_sec=active_route.launch_stagger_sec,
            quota_pool=active_route.quota_pool,
            max_transient_retries=active_route.max_transient_retries,
            review_script_sha256=review_script_sha256,
            sync_script_sha256=sync_script_sha256,
            pass1_prompt_sha256=pass1_prompt_sha256,
            pass2_prompt_sha256=pass2_prompt_sha256,
            schema_sha256=schema_sha256,
            codex_launch_sha256=codex_launch_sha256,
            codex_net_gate_sha256=codex_net_gate_sha256,
            codex_box_sha256=codex_box_sha256,
            lock_profile_sha256=lock_prof_sha256,
        )
        if codex_audit_meta:
            for k, v in codex_audit_meta.items():
                report[k] = v
        if codex_pass_transport:
            report["transport"] = dict(codex_pass_transport)
        if codex_pass_gates:
            report["pass_gates"] = dict(codex_pass_gates)
        if active_backend == "codex" and codex_audit_meta:
            both_passes_qualified = all(
                bool((codex_pass_transport.get(pn) or {}).get("qualified"))
                and bool((codex_pass_gates.get(pn) or {}).get("gate1_ok"))
                and bool((codex_pass_gates.get(pn) or {}).get("gate2_ok"))
                for pn in ("pass1", "pass2")
                if pn not in reused_passes
            )
            report["qualified"] = bool(
                both_passes_qualified
                and report.get("review_gate_status") in {"PASSED", "CHANGES_REQUESTED"}
            )
        with telemetry_lock:
            p1_meta = dict(pass_exec_telemetry["pass1"])
            p2_meta = dict(pass_exec_telemetry["pass2"])
            p1_intervals = list(p1_meta.pop("_intervals", []))
            p2_intervals = list(p2_meta.pop("_intervals", []))
        ran_any = bool(p1_intervals or p2_intervals) or (
            p1_meta["attempt_count"] > 0 or p2_meta["attempt_count"] > 0
        )
        pass_overlap_observed = any(
            max(s1, s2) < min(e1, e2)
            for s1, e1 in p1_intervals
            for s2, e2 in p2_intervals
        )
        if not ran_any:
            peak_provider_concurrency = 0
        else:
            conc_events: list[tuple[float, int]] = []
            for s_iv, e_iv in (*p1_intervals, *p2_intervals):
                if e_iv > s_iv:
                    conc_events.append((s_iv, 1))
                    conc_events.append((e_iv, -1))
            conc_events.sort(key=lambda item: (item[0], item[1]))
            cur_conc = 0
            peak_provider_concurrency = 1
            for _, delta in conc_events:
                cur_conc += delta
                if cur_conc > peak_provider_concurrency:
                    peak_provider_concurrency = cur_conc
        report["pass_telemetry"] = {
            "pass1": p1_meta,
            "pass2": p2_meta,
            "pass_overlap_observed": pass_overlap_observed,
            "peak_provider_concurrency": peak_provider_concurrency,
        }
        if active_tracker_path is not None and active_tracker_path.is_file():
            try:
                task_runner.load_g4_tracker(active_tracker_path)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                err_msg = f"Corrupt g4-tracker.json at {active_tracker_path}: {exc}"
                report["review_gate_status"] = "BLOCKED"
                if err_msg not in report["errors"]:
                    report["errors"].append(err_msg)
        if active_ledger_path is not None and active_ledger_path.is_file():
            _, unbillable_errs = _plan_raw_log_billing(
                out_dir=out_dir,
                states=states,
                reused_passes=reused_passes,
                active_backend=active_backend,
                active_model=active_model,
                primary_model=primary_model,
                route_models_by_tag=route_models_by_tag,
            )
            if unbillable_errs:
                report["review_gate_status"] = "BLOCKED"
                for u_err in unbillable_errs:
                    if u_err not in report["errors"]:
                        report["errors"].append(u_err)

        wrote_box = [False]

        def _do_write_outputs() -> bool:
            if report.get("review_gate_status") not in {"BLOCKED", "BLOCKED_AUTH", "BLOCKED_INFRA"}:
                deferred_items = [
                    f
                    for f in report.get("consolidated_findings", [])
                    if isinstance(f, dict) and f.get("status") == "DEFERRED_BACKLOG"
                ]
                b_path_str = report.get("backlog_path")
                b_base_sha = report.get("scope_freeze_base_sha")
                if deferred_items and isinstance(b_path_str, str) and b_path_str and isinstance(b_base_sha, str) and b_base_sha:
                    b_err = _persist_backlog_findings(
                        Path(b_path_str),
                        deferred_items,
                        scope_freeze_base_sha=b_base_sha,
                        revision_sha=candidate_sha,
                        deferred_at_utc=str(report.get("generated_at_utc") or datetime.now(timezone.utc).isoformat()),
                        frozen_tree=frozen_src_dir,
                        root_run_dir=sf_root_dir,
                        out_dir=out_dir,
                        repo_root=git_top,
                    )
                    if b_err:
                        report["review_gate_status"] = "BLOCKED"
                        report["backlog_path"] = None
                        if b_err not in report.setdefault("errors", []):
                            report["errors"].append(b_err)
                        wrote_box[0] = False
                        return False
            else:
                report["backlog_path"] = None
            ok = _write_once_outputs(out_dir, report)
            wrote_box[0] = ok
            if not ok:
                report["review_gate_status"] = "BLOCKED"
            return ok

        if active_tracker_path is not None or (
            active_ledger_path is not None and active_ledger_path.is_file()
        ):
            resulting_ledger_state = _record_g4_outcome(
                active_tracker_path,
                active_ledger_path,
                active_reservation_id,
                task_id=args.task_id,
                git_top=git_top,
                out_dir=out_dir,
                candidate_sha=candidate_sha,
                report=report,
                states=states,
                reused_passes=reused_passes,
                active_backend=active_backend,
                active_model=active_model,
                primary_model=primary_model,
                route_models_by_tag=route_models_by_tag,
                resume_dir=resume_dir,
                write_outputs_cb=_do_write_outputs,
            )
            wrote_outputs = wrote_box[0]
            if resulting_ledger_state == "STALE_RESERVATION":
                print(
                    f"[codex_room_review] STALE_RESERVATION: G4 review halted "
                    f"before output write (sha={candidate_sha[:12]}).",
                    file=sys.stderr,
                )
                return 2
        else:
            wrote_outputs = _do_write_outputs()
            resulting_ledger_state = None

        print(
            f"[codex_room_review] sha={candidate_sha[:12]} backend={active_backend} "
            f"model={active_model or 'default'} fallback={fallback_used} "
            f"status={report['review_gate_status']} "
            f"blocking_open={report['blocking_open_count']} out={out_dir}"
        )
        if not wrote_outputs:
            return 2
        if report["review_gate_status"] in {"BLOCKED", "BLOCKED_AUTH", "BLOCKED_INFRA"}:
            return 2
        if resulting_ledger_state in {
            "PAUSED_BUDGET",
            "PAUSED_USAGE_SEMANTICS_MISMATCH",
            "STALE_RESERVATION",
            "ESCALATE_TO_HUMAN",
        } or (
            report["review_gate_status"] == "PASSED"
            and resulting_ledger_state
            in {"BLOCKED", "BLOCKED_AUTH", "BLOCKED_INFRA", "NEEDS_REPLAN"}
        ):
            print(
                f"[codex_room_review] {resulting_ledger_state}: G4 review halted "
                f"after ledger accounting (review_status={report['review_gate_status']}).",
                file=sys.stderr,
            )
            return 2
        if args.fail_on_blocking and report["blocking_open_count"] > 0:
            return 1
        return 0

    if resume_block_errors:
        forced_gate_status = "BLOCKED"
        stage_extra_errors.extend(resume_block_errors)
        return _finalize_and_exit()

    def _mark_dispatch_started() -> None:
        marker_path = out_dir / ".dispatch-started.json"
        if not marker_path.is_file():
            pkt_ep = (
                reservation_meta.get("packet_epoch")
                if isinstance(reservation_meta, dict)
                else None
            )
            if pkt_ep is None:
                pkt_cand = args.task_packet or (
                    git_top / "harness" / "runs" / args.task_id / "packet.md"
                )
                pkt_ep = task_runner.extract_packet_epoch(pkt_cand)
            task_runner._atomic_write_json(
                marker_path,
                {
                    "reservation_id": active_reservation_id,
                    "dispatched_at_utc": datetime.now(timezone.utc).isoformat(),
                    "candidate_sha": candidate_sha,
                    "base_sha": info["base_sha"],
                    "packet_epoch": pkt_ep,
                },
            )
        _flush_pending_reused_writes()

    def _verify_agy_readonly(before_status: str) -> str | None:
        try:
            after_status = _git_output(git_top, ["status", "--porcelain"]).stdout
        except TimeoutError as exc:
            return f"Read-only check failed after agy pass: {exc}"
        _, agy_frozen_err = _verify_frozen_tree_integrity(
            frozen_src_dir,
            expected_hash=frozen_meta["frozen_tree_sha256"],
            label="frozen-src snapshot",
        )
        if after_status != before_status:
            return "Read-only violation: git worktree changed during agy review pass."
        if agy_frozen_err:
            return f"Read-only violation: frozen-src snapshot modified during agy review pass ({agy_frozen_err})."
        if _patch_modified():
            return "Read-only violation: candidate.patch modified during agy review pass."
        return None

    def _invoke_passes(
        backend_name: str,
        cli_prefix: list[str],
        model_name: str,
        target_passes: list[str],
    ) -> tuple[dict[str, dict[str, Any] | None], str | None]:
        before_status = ""
        if backend_name == "agy":
            try:
                before_status = _git_output(git_top, ["status", "--porcelain"]).stdout
            except TimeoutError as exc:
                return {p: None for p in target_passes}, f"Read-only check failed: {exc}"
            if agy_idle_timeout_sec <= 0:
                eff_agy_idle = 0.0
            elif args.timeout > 0:
                eff_agy_idle = min(float(agy_idle_timeout_sec), float(args.timeout))
            else:
                eff_agy_idle = float(agy_idle_timeout_sec)
        else:
            eff_agy_idle = float(args.idle_timeout)

        _mark_dispatch_started()

        kwargs_by_pass: dict[str, dict[str, Any]] = {}
        for pass_name in target_passes:
            prompt_text, frozen_prompt_path = prompts_by_pass[pass_name]
            if backend_name == "codex":
                rt_name = f"topstep-review-{pass_name}"
                kwargs_by_pass[pass_name] = {
                    "codex_prefix": cli_prefix,
                    "role": pass_name,
                    "runtime_dir": args.runtime_root / rt_name,
                    "repo_root": frozen_dir,
                    "schema_path": SCHEMA_PATH,
                    "prompt_text": prompt_text,
                    "out_dir": out_dir,
                    "pass_name": pass_name,
                    "model": model_name,
                    "timeout_sec": args.timeout,
                    "idle_timeout_sec": args.idle_timeout,
                }
            else:
                kwargs_by_pass[pass_name] = {
                    "agy_prefix": cli_prefix,
                    "role": pass_name,
                    "repo_root": frozen_dir,
                    "schema_path": SCHEMA_PATH,
                    "prompt_text": prompt_text,
                    "prompt_file": frozen_prompt_path,
                    "out_dir": out_dir,
                    "pass_name": pass_name,
                    "model": model_name,
                    "timeout_sec": args.timeout,
                    "idle_timeout_sec": eff_agy_idle,
                }

        runner = _run_codex_pass if backend_name == "codex" else _run_agy_pass

        def _run_pass_with_early_prov(**kw: Any) -> dict[str, Any] | None:
            p_name = str(kw["pass_name"])
            start_ts_utc = datetime.now(timezone.utc).isoformat()
            start_mono = time.monotonic()
            res = runner(**kw)
            end_mono = time.monotonic()
            end_ts_utc = datetime.now(timezone.utc).isoformat()
            wire_model, conv_id = _extract_pass_raw_metadata(out_dir / f"{p_name}.raw.jsonl")
            with telemetry_lock:
                entry = pass_exec_telemetry[p_name]
                entry["attempt_count"] += 1
                entry["start_ts_utc"] = start_ts_utc
                entry["end_ts_utc"] = end_ts_utc
                entry["duration_seconds"] = round(max(0.0, end_mono - start_mono), 6)
                entry["wire_model"] = wire_model
                entry["conversation_id"] = conv_id
                entry["_intervals"].append((start_mono, end_mono))
            if (
                res is not None
                and p_name not in prior_unreused_findings
                and res.get("verdict") != "BLOCKED"
            ):
                val_errs = _validate_pass_payload(
                    res,
                    schema,
                    expected_sha=candidate_sha,
                    expected_lens=states[p_name].lens,
                )
                if not val_errs:
                    if backend_name != "agy" or _verify_agy_readonly(before_status) is None:
                        _write_pass_provenance(
                            out_dir,
                            p_name,
                            expected_prov_by_pass[p_name],
                            backend=backend_name,
                            model=model_name,
                            review_contract_sha256=review_contract_by_pass_backend[p_name][
                                backend_name
                            ],
                        )
            return res

        active_route = _resolve_active_route(backend_name, model_name)
        results: dict[str, dict[str, Any] | None] = {}
        if len(target_passes) == 2:
            exec_kwargs: dict[str, Any] = {"sequential": not active_route.parallel_passes}
            if (
                active_route.launch_stagger_sec > 0
                and "stagger_sec" in inspect.signature(_execute_two_passes).parameters
            ):
                exec_kwargs["stagger_sec"] = active_route.launch_stagger_sec
            r1, r2 = _execute_two_passes(
                _run_pass_with_early_prov,
                kwargs_by_pass[target_passes[0]],
                kwargs_by_pass[target_passes[1]],
                **exec_kwargs,
            )
            results[target_passes[0]] = r1
            results[target_passes[1]] = r2
        else:
            only_p = target_passes[0]
            results[only_p] = _run_pass_with_early_prov(**kwargs_by_pass[only_p])

        if backend_name == "agy":
            ro_err = _verify_agy_readonly(before_status)
            if ro_err:
                return results, ro_err
        return results, None

    def _run_provider_stage(
        backend_name: str,
        cli_prefix: list[str],
        model_name: str,
        route_spec: RouteSpec | None = None,
    ) -> tuple[str, list[str], list[str]]:
        needed = [p for p in ("pass1", "pass2") if not states[p].is_complete]
        if not needed:
            return "OK", [], []

        stage_route = route_spec or _resolve_active_route(backend_name, model_name)
        eff_stage_retries = stage_route.max_transient_retries
        retries_used = {p: 0 for p in needed}
        failures: dict[str, PassFailure] = {}
        classifier = classify_codex_failure if backend_name == "codex" else classify_agy_failure

        def _record_and_classify(
            batch_results: dict[str, dict[str, Any] | None],
        ) -> None:
            for pass_name, payload in batch_results.items():
                rc, term_reason = _pop_pass_exec_meta(out_dir, pass_name)
                state = states[pass_name]
                if payload is not None:
                    val_errs = _validate_pass_payload(
                        payload,
                        schema,
                        expected_sha=candidate_sha,
                        expected_lens=state.lens,
                    )
                    if not val_errs:
                        if pass_name in prior_unreused_findings:
                            merged_payload = _merge_prior_pass_findings(
                                payload, prior_unreused_findings[pass_name], candidate_sha
                            )
                            if merged_payload is not None:
                                payload = merged_payload
                                (out_dir / f"{pass_name}.json").write_text(
                                    json.dumps(payload, indent=2) + "\n",
                                    encoding="utf-8",
                                )
                        state.payload = payload
                        state.backend = backend_name
                        state.model = model_name
                        state.is_complete = True
                        failures.pop(pass_name, None)
                        if (
                            payload.get("verdict") != "BLOCKED"
                            and pass_name not in prior_unreused_findings
                        ):
                            _write_pass_provenance(
                                out_dir,
                                pass_name,
                                expected_prov_by_pass[pass_name],
                                backend=backend_name,
                                model=model_name,
                                review_contract_sha256=review_contract_by_pass_backend[pass_name][
                                    backend_name
                                ],
                            )
                        continue
                else:
                    val_errs = None
                failures[pass_name] = classifier(
                    out_dir,
                    pass_name,
                    returncode=rc,
                    termination_reason=term_reason,
                    pass_payload=payload,
                    validation_errors=val_errs,
                )

        batch, ro_err = _invoke_passes(backend_name, cli_prefix, model_name, needed)
        if ro_err:
            return "BLOCKED", [ro_err], list(needed)
        _record_and_classify(batch)

        while failures:
            if any(f.category == OUTCOME_AUTH_ERROR for f in failures.values()):
                reasons = [
                    f.reason for f in failures.values() if f.category == OUTCOME_AUTH_ERROR
                ]
                return "BLOCKED_AUTH", reasons, list(failures.keys())
            if any(f.category == OUTCOME_SCHEMA_OR_POLICY for f in failures.values()):
                reasons = [
                    f.reason
                    for f in failures.values()
                    if f.category == OUTCOME_SCHEMA_OR_POLICY
                ]
                return "BLOCKED", reasons, list(failures.keys())
            if any(f.category == OUTCOME_CONFIRMED_QUOTA for f in failures.values()):
                reasons = [
                    f.reason
                    for f in failures.values()
                    if f.category == OUTCOME_CONFIRMED_QUOTA
                ]
                return "QUOTA_EXHAUSTED", reasons, list(failures.keys())

            retry_targets = [
                p
                for p, f in failures.items()
                if f.category == OUTCOME_TRANSIENT and retries_used[p] < eff_stage_retries
            ]
            if not retry_targets:
                reasons = [f.reason for f in failures.values()]
                return "BLOCKED_INFRA", reasons, list(failures.keys())

            max_sleep = max(
                (min(failures[p].retry_after_sec or 0.0, 5.0) for p in retry_targets),
                default=0.0,
            )
            if max_sleep > 0:
                time.sleep(max_sleep)
            safe_model = _sanitize_archive_token(model_name or "default")
            for p in retry_targets:
                retry_tag = f"{backend_name}-{safe_model}-retry{retries_used[p]}"
                actual_tag = _archive_pass_logs(out_dir, p, retry_tag)
                route_models_by_tag[actual_tag] = model_name
                retries_used[p] += 1

            retry_batch, ro_err = _invoke_passes(
                backend_name, cli_prefix, model_name, retry_targets
            )
            if ro_err:
                return "BLOCKED", [ro_err], list(retry_targets)
            _record_and_classify(retry_batch)

        return "OK", [], []

    if all(s.is_complete for s in states.values()):
        active_backend = states["pass1"].backend or "codex"
        active_model = states["pass1"].model
        _sync_abort_ctx()
        return _finalize_and_exit()

    if args.backend == "agy":
        agy_route = (
            route_plan.fallbacks[0]
            if route_plan.fallbacks
            else _resolve_active_route("agy", DEFAULT_AGY_FALLBACK_MODEL)
        )
        active_backend = "agy"
        active_model = agy_route.model
        _sync_abort_ctx()
        if is_excluded_model(active_model, effective_prefixes):
            forced_gate_status = "BLOCKED"
            stage_extra_errors.append(f"Excluded model {active_model!r} (MOD-001).")
            return _finalize_and_exit()
        try:
            agy_prefix = resolve_agy_command()
        except FileNotFoundError as exc:
            print(f"[codex_room_review] {exc}", file=sys.stderr)
            forced_gate_status = "BLOCKED_INFRA"
            stage_extra_errors.append(str(exc))
            return _finalize_and_exit()
        outcome, st_errs, _ = _run_provider_stage(
            "agy", agy_prefix, active_model, route_spec=agy_route
        )
        if outcome == "QUOTA_EXHAUSTED":
            _mark_pool_exhausted(active_model, backend_name="agy")
            forced_gate_status = "BLOCKED_INFRA"
            stage_extra_errors.extend(st_errs)
        elif outcome in {"BLOCKED", "BLOCKED_AUTH", "BLOCKED_INFRA"}:
            forced_gate_status = outcome
            stage_extra_errors.extend(st_errs)
        return _finalize_and_exit()

    if args.model is not None and args.model != EXPECTED_REVIEW_MODEL:
        model_err = (
            f"Primary codex reviewer model is locked to {EXPECTED_REVIEW_MODEL!r}, "
            f"got {args.model!r}"
        )
        print(f"[codex_room_review] {model_err}", file=sys.stderr)
        active_backend = "codex"
        active_model = args.model
        _sync_abort_ctx()
        forced_gate_status = "BLOCKED"
        stage_extra_errors.append(model_err)
        return _finalize_and_exit()

    primary_route = route_plan.primary
    active_model = primary_route.model
    primary_model = primary_route.model
    _sync_abort_ctx()

    if _use_boxed_codex and any(not s.is_complete for s in states.values()):
        try:
            from harness.scripts import codex_box, codex_launch
        except ImportError:
            import codex_box
            import codex_launch
        rehearsal_rec_path = out_dir / "codex-rehearsal.json"
        box_work_root = out_dir / "codex-box-work"
        try:
            pf = codex_launch.run_codex_preflight(
                route_mode=args.codex_route,
                allow_api_key_login=bool(args.allow_api_key_login),
                work_root=box_work_root,
                frozen_dir=frozen_src_dir,
                rehearsal_record_path=rehearsal_rec_path,
                model=primary_route.model,
                reasoning_effort="medium",
            )
        except Exception as exc:
            return _release_pre_dispatch_and_exit(
                "BLOCKED_INFRA",
                "preflight_exception",
                f"Codex preflight raised {type(exc).__name__}: {exc}",
            )
        if pf.get("status") != "ok":
            # Spec v6 §3.2: on --backend auto, fall back to qualified agy route when Codex is missing.
            if (
                args.backend == "auto"
                and pf.get("reason") in ("codex_not_found", "shim_exit_127_no_native")
            ):
                fallback_reason = str(pf.get("reason"))
                codex_prefix = None
                _boxed_done = False
            else:
                return _release_pre_dispatch_and_exit(
                    str(pf.get("gate_status") or "BLOCKED_INFRA"),
                    str(pf.get("reason") or "preflight_failed"),
                    str(pf.get("message") or ""),
                )
        else:
            _boxed_done = True

        login_helper = None
        auth_header = None
        initial_acct_id = None
        if _boxed_done:
            login_helper = pf.pop("_login_helper", None)
            auth_header = pf.pop("_auth_header", None)
            initial_acct_id = auth_header[1] if isinstance(auth_header, tuple) and len(auth_header) == 2 else None
            codex_audit_meta.update(
                {
                    "codex_route": pf.get("route"),
                    "route_fallback_reason": pf.get("route_fallback_reason"),
                    "codex_version": pf.get("codex_version"),
                    "tested_version": bool(pf.get("tested_version")),
                    "checked_home_label": pf.get("checked_home_label", "default"),
                    "ai_quota_passthrough": bool(pf.get("ai_quota_passthrough")),
                    "login_check": "ok",
                    "auth_mode": pf.get("auth_mode", "chatgpt"),
                    "program_sha256": pf.get("program_sha256"),
                    "tool_list_sha256": pf.get("tool_list_sha256"),
                    "removed_login_variables": list(pf.get("removed_login_variables") or []),
                }
            )
        if _boxed_done and pf.get("ai_quota_passthrough"):
            print(
                "[codex_room_review] WARNING: AI-Quota shim passed through to non-profile home.",
                file=sys.stderr,
            )
        if _boxed_done and not pf.get("tested_version"):
            print(
                f"[codex_room_review] WARNING: codex version {pf.get('codex_version')!r} "
                "is outside tested_versions (D5).",
                file=sys.stderr,
            )

        try:
            if _boxed_done and window_guard_enabled:
                rl_exhausted, rl_reason, rl_snapshot = evaluate_codex_window_exhaustion(
                    pf.get("rate_limits"), threshold_pct=window_exhausted_pct
                )
                if rl_snapshot is not None:
                    (out_dir / "codex-ratelimits-preflight.json").write_text(
                        json.dumps(rl_snapshot, indent=2) + "\n", encoding="utf-8"
                    )
                if rl_exhausted and rl_reason:
                    _mark_pool_exhausted(primary_route.model, backend_name="codex")
                    if args.backend == "codex":
                        return _release_pre_dispatch_and_exit("BLOCKED_INFRA", "quota_exhausted", rl_reason)
                    _flush_pending_reused_writes()
                    fallback_reason = rl_reason
                    codex_prefix = None
                    if login_helper is not None:
                        login_helper.close()
                        login_helper = None
                    # Fall through to agy fallback below
                    _boxed_done = False
            elif not _boxed_done:
                _flush_pending_reused_writes()

            if _boxed_done:
                patch_text = (
                    patch_file_path.read_text(encoding="utf-8", errors="replace")
                    if patch_file_path and patch_file_path.is_file()
                    else ""
                )
                target_passes = [p for p in ("pass1", "pass2") if not states[p].is_complete]
                first_read_by_pass: dict[str, codex_launch.FirstReadSpec] = {}
                for pn in target_passes:
                    fr = codex_launch.write_first_read(
                        frozen_src_dir, candidate_patch_text=patch_text
                    )
                    if fr is None:
                        return _release_pre_dispatch_and_exit(
                            "BLOCKED_INFRA",
                            "read_evidence_unavailable",
                            "No textual patch content available for Gate 1 first-read proof.",
                        )
                    first_read_by_pass[pn] = fr
                    codex_first_read_files.append(fr)

                _mark_dispatch_started()
                shared_py = codex_box.prepare_python_copy(box_work_root / "py")
                real_exe_path = Path(str(pf["program_path"]))
                prog_sha = str(pf["program_sha256"])

                def _run_one_boxed(pn: str) -> tuple[str, dict[str, Any] | None, str | None, str | None]:
                    fr = first_read_by_pass[pn]
                    base_p, _ = prompts_by_pass[pn]
                    codex_prompt = (
                        "MANDATORY FIRST STEP (Gate 1): Before any other command, run this exact "
                        f"command alone in the frozen repository directory: `{fr.command}` "
                        "(do not combine or chain it with any other command).\n\n"
                        + base_p
                    )
                    pass_json = out_dir / f"{pn}.json"
                    raw_jsonl = out_dir / f"{pn}.raw.jsonl"
                    stderr_log = out_dir / f"{pn}.stderr.log"

                    # Re-verify program hash right before start (Spec 3.2 step 3)
                    if not real_exe_path.is_file() or codex_box.file_sha256(real_exe_path) != prog_sha:
                        return pn, None, "BLOCKED_INFRA", "program_changed"

                    t_start_utc = datetime.now(timezone.utc).isoformat()
                    t_start_mono = time.monotonic()
                    launch_res = codex_launch.run_boxed_codex_launch(
                        work_root=box_work_root / pn,
                        codex_dir=real_exe_path.parent,
                        expected_program_sha256=prog_sha,
                        frozen_dir=frozen_src_dir,
                        prompt_bytes=codex_prompt.encode("utf-8"),
                        mode="review",
                        auth_header=auth_header,
                        renew_fn=login_helper.renew_auth_header if login_helper is not None else None,
                        rehearsal_record_path=rehearsal_rec_path,
                        model=primary_route.model,
                        reasoning_effort="medium",
                        output_schema=SCHEMA_PATH,
                        output_file=pass_json,
                        allow_api_key_login=bool(args.allow_api_key_login),
                        auth_mode=str(pf.get("auth_mode", "chatgpt")),
                        python_copy_exe=shared_py,
                        timeout_sec=float(args.timeout or DEFAULT_PASS_TIMEOUT_SEC),
                    )
                    t_end_mono = time.monotonic()
                    t_end_utc = datetime.now(timezone.utc).isoformat()
                    with telemetry_lock:
                        t_entry = pass_exec_telemetry[pn]
                        t_entry["attempt_count"] += 1
                        t_entry["start_ts_utc"] = t_start_utc
                        t_entry["end_ts_utc"] = t_end_utc
                        t_entry["duration_seconds"] = round(max(0.0, t_end_mono - t_start_mono), 6)
                        t_entry["wire_model"] = primary_route.model
                        t_entry["_intervals"].append((t_start_mono, t_end_mono))
                    raw_jsonl.write_text(launch_res.raw_output, encoding="utf-8")
                    stderr_log.write_text("", encoding="utf-8")
                    codex_pass_transport[pn] = launch_res.transport

                    g1_ok, g1_why = codex_launch.check_first_read(
                        launch_res.raw_output, fr.command, fr.expected_content
                    )
                    g2_ok, g2_status, g2_why = codex_launch.find_forbidden_items(
                        launch_res.raw_output
                    )
                    codex_pass_gates[pn] = {
                        "gate1_ok": g1_ok,
                        "gate1_reason": g1_why,
                        "gate2_ok": g2_ok,
                        "gate2_reason": g2_why,
                    }

                    if not launch_res.qualified:
                        return pn, None, launch_res.status or "BLOCKED_INFRA", launch_res.reason
                    if not g2_ok:
                        return pn, None, g2_status or "BLOCKED", g2_why
                    if not g1_ok:
                        return pn, None, "BLOCKED_INFRA", g1_why or "no_source_read"
                    if not pass_json.is_file():
                        return pn, None, "BLOCKED_INFRA", "missing_pass_output"
                    try:
                        payload = json.loads(pass_json.read_text(encoding="utf-8"))
                    except (OSError, json.JSONDecodeError):
                        return pn, None, "BLOCKED_INFRA", "malformed_pass_output"
                    val_errs = _validate_pass_payload(
                        payload,
                        schema,
                        expected_sha=candidate_sha,
                        expected_lens=states[pn].lens,
                    )
                    if val_errs:
                        return pn, None, "BLOCKED_INFRA", "; ".join(val_errs)
                    qual_rec = {
                        "codex_version": pf.get("codex_version"),
                        "tool_list_sha256": pf.get("tool_list_sha256"),
                        "auth_mode": pf.get("auth_mode", "chatgpt"),
                        "gate1_ok": True,
                        "gate2_ok": True,
                        "program_sha256": prog_sha,
                        "transport": launch_res.transport,
                    }
                    _write_pass_provenance(
                        out_dir,
                        pn,
                        expected_prov_by_pass[pn],
                        backend="codex",
                        model=primary_route.model,
                        review_contract_sha256=review_contract_by_pass_backend[pn]["codex"],
                        qualification=qual_rec,
                    )
                    return pn, payload, None, None

                if len(target_passes) == 2 and primary_route.parallel_passes:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
                        pass_outcomes = list(ex.map(_run_one_boxed, target_passes))
                else:
                    pass_outcomes = [_run_one_boxed(pn) for pn in target_passes]

                # Post-pass program hash check (Spec 3.2 step 3) & account comparison (D7)
                if not real_exe_path.is_file() or codex_box.file_sha256(real_exe_path) != prog_sha:
                    forced_gate_status = "BLOCKED_INFRA"
                    stage_extra_errors.append("program_changed: codex binary changed during run")

                if login_helper is not None:
                    try:
                        post_hdr = login_helper.capture_auth_header()
                        if not post_hdr:
                            codex_audit_meta["account_changed"] = "unknown"
                        elif initial_acct_id and post_hdr[1] != initial_acct_id:
                            codex_audit_meta["account_changed"] = True
                        else:
                            codex_audit_meta["account_changed"] = False
                    except codex_launch.LaunchError:
                        codex_audit_meta["account_changed"] = "unknown"

                for pn, payload, err_st, err_why in pass_outcomes:
                    if payload is not None and err_st is None:
                        states[pn].payload = payload
                        states[pn].backend = "codex"
                        states[pn].model = primary_route.model
                        states[pn].is_complete = True
                    else:
                        if forced_gate_status is None or err_st == "BLOCKED":
                            forced_gate_status = err_st or "BLOCKED_INFRA"
                        if err_why:
                            stage_extra_errors.append(f"{pn}: {err_why}")
                return _finalize_and_exit()
        finally:
            if login_helper is not None:
                login_helper.close()

    if not _use_boxed_codex:
        v1 = _call_verify_role("pass1", args.runtime_root, git_top)
        v2 = _call_verify_role("pass2", args.runtime_root, git_top)
        if not (v1["ok"] and v2["ok"]):
            preflight_err = (
                "Codex Room runtime failed safety/model preflight: "
                f"pass1={v1.get('errors', [])}; pass2={v2.get('errors', [])}"
            )
            print(f"[codex_room_review] {preflight_err}", file=sys.stderr)
            active_backend = "codex"
            forced_gate_status = "BLOCKED"
            stage_extra_errors.append(preflight_err)
            return _finalize_and_exit()

        codex_prefix: list[str] | None = None
        try:
            codex_prefix = resolve_codex_command()
        except FileNotFoundError:
            if args.backend == "codex":
                msg = "[codex_room_review] Codex CLI (`codex`) not found on PATH."
                print(msg, file=sys.stderr)
                forced_gate_status = "BLOCKED_INFRA"
                stage_extra_errors.append(msg)
                return _finalize_and_exit()
            fallback_reason = "codex_cli_not_found"
            _mark_pool_exhausted(primary_route.model, backend_name="codex")

        if codex_prefix is not None and window_guard_enabled and any(
            not s.is_complete for s in states.values()
        ):
            probe_role = "pass1" if not states["pass1"].is_complete else "pass2"
            probe_rt = args.runtime_root / f"topstep-review-{probe_role}"
            if not probe_rt.is_dir():
                probe_rt = args.runtime_root
            rl_result = probe_codex_rate_limits(codex_prefix, probe_rt)
            rl_exhausted, rl_reason, rl_snapshot = evaluate_codex_window_exhaustion(
                rl_result, threshold_pct=window_exhausted_pct
            )
            if rl_snapshot is not None:
                (out_dir / "codex-ratelimits-preflight.json").write_text(
                    json.dumps(rl_snapshot, indent=2) + "\n",
                    encoding="utf-8",
                )
            if rl_exhausted and rl_reason:
                _mark_pool_exhausted(primary_route.model, backend_name="codex")
                if args.backend == "codex":
                    forced_gate_status = "BLOCKED_INFRA"
                    stage_extra_errors.append(rl_reason)
                    return _finalize_and_exit()
                fallback_reason = rl_reason
                codex_prefix = None

        if codex_prefix is not None:
            outcome, st_errs, failed_passes = _run_provider_stage(
                "codex", codex_prefix, primary_route.model, route_spec=primary_route
            )
            if outcome == "OK":
                if states["pass1"].backend and states["pass1"].backend != "codex":
                    active_backend = states["pass1"].backend
                    active_model = states["pass1"].model
                return _finalize_and_exit()
            if outcome == "QUOTA_EXHAUSTED":
                _mark_pool_exhausted(primary_route.model, backend_name="codex")
                if args.backend == "codex":
                    forced_gate_status = "BLOCKED_INFRA"
                    stage_extra_errors.extend(st_errs)
                    return _finalize_and_exit()
                fallback_reason = "; ".join(st_errs)
                for tag in _archive_failed_codex_logs(out_dir, tuple(failed_passes)):
                    route_models_by_tag[tag] = primary_model or EXPECTED_REVIEW_MODEL
            else:
                forced_gate_status = outcome
                stage_extra_errors.extend(st_errs)
                return _finalize_and_exit()

    if fallback_reason is not None and args.backend == "auto":
        for p_name, p_state in states.items():
            if p_state.is_complete:
                loaded = _try_load_reusable_pass(
                    out_dir,
                    p_name,
                    expected_prov_by_pass[p_name],
                    schema,
                    effective_prefixes,
                    expected_review_contracts=(
                        review_contract_by_pass_backend[p_name] if _use_boxed_codex else None
                    ),
                )
                if (
                    loaded is None
                    and p_state.payload
                    and p_state.payload.get("verdict") != "BLOCKED"
                ):
                    actual_tag = _archive_pass_logs(out_dir, p_name, "codex-completed")
                    route_models_by_tag[actual_tag] = (
                        p_state.model or primary_model or EXPECTED_REVIEW_MODEL
                    )
                    prior_unreused_findings[p_name] = dict(p_state.payload)
                    p_state.is_complete = False

        candidate_routes = list(route_plan.fallbacks)
        if not candidate_routes:
            forced_gate_status = "BLOCKED_INFRA"
            stage_extra_errors.append(
                f"Codex unavailable ({fallback_reason}) and no qualified_routes configured."
            )
            return _finalize_and_exit()

        for route_idx, route_spec in enumerate(candidate_routes):
            route_model = route_spec.model
            if route_spec.quota_pool in exhausted_quota_pools:
                continue
            try:
                agy_prefix = resolve_agy_command()
            except FileNotFoundError as exc:
                print(f"[codex_room_review] Fallback failed: {exc}", file=sys.stderr)
                forced_gate_status = "BLOCKED_INFRA"
                stage_extra_errors.append(str(exc))
                return _finalize_and_exit()

            print(
                f"[codex_room_review] Codex CLI unavailable ({fallback_reason}); "
                f"falling back to agy ({route_model}).",
                file=sys.stderr,
            )
            active_backend = "agy"
            active_model = route_model
            fallback_used = True
            route_models_by_tag[f"agy-failed-{route_idx}"] = route_model
            _sync_abort_ctx()

            outcome, st_errs, failed_passes = _run_provider_stage(
                "agy", agy_prefix, route_model, route_spec=route_spec
            )
            if outcome == "OK":
                return _finalize_and_exit()
            if outcome == "QUOTA_EXHAUSTED":
                _mark_pool_exhausted(route_model, backend_name="agy")
                for fp in failed_passes:
                    actual_tag = _archive_pass_logs(out_dir, fp, f"agy-failed-{route_idx}")
                    route_models_by_tag[actual_tag] = route_model
                stage_extra_errors.extend(st_errs)
                continue
            forced_gate_status = outcome
            stage_extra_errors.extend(st_errs)
            return _finalize_and_exit()

        forced_gate_status = "BLOCKED_INFRA"
        stage_extra_errors.append(
            f"All fallback routes exhausted quota pools: {exhausted_quota_pools}"
        )

    return _finalize_and_exit()


if __name__ == "__main__":
    sys.exit(main())
