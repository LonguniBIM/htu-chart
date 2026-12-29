"""Durable Circuit-Breaker & Budget State Runner for S-L-P orchestration.

Persists per-root-task state atomically in ``ledger.json``, enforces G0.5
readiness hash & model policy checks before Peer dispatch, classifies Peer
escalations vs 0-token infrastructure startup errors, enforces circuit breakers,
and deduplicates cumulative conversation token usage for USD budgeting.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

try:
    from harness.scripts.brief_gate import (
        DEFAULT_EXCLUDED_MODEL_PREFIXES,
        _normalize_rel_path,
        _paths_overlap,
        _validate_rel_path,
        is_escalation_only_peer_model,
        load_escalation_only_peer_models,
        normalize_model_slug,
    )
    from harness.scripts.codex_room_sync import (
        EXPECTED_REVIEW_MODEL,
        ReviewerRoutePlan,
        RouteSpec,
        compute_route_plan_wall_budget_sec,
        load_model_policy,
        resolve_reviewer_route_plan,
    )
    from harness.scripts.schema_utils import (
        changed_files_for_commit,
        get_process_identity,
        is_hex_sha40,
        is_strict_int,
        needs_full_harness_suite,
        resolve_git_toplevel,
        run_managed_cmd,
        terminate_matching_process_tree,
        validate_instance_against_schema,
    )
except ImportError:
    from brief_gate import (
        DEFAULT_EXCLUDED_MODEL_PREFIXES,
        _normalize_rel_path,
        _paths_overlap,
        _validate_rel_path,
        is_escalation_only_peer_model,
        load_escalation_only_peer_models,
        normalize_model_slug,
    )
    from codex_room_sync import (
        EXPECTED_REVIEW_MODEL,
        ReviewerRoutePlan,
        RouteSpec,
        compute_route_plan_wall_budget_sec,
        load_model_policy,
        resolve_reviewer_route_plan,
    )
    from schema_utils import (
        changed_files_for_commit,
        get_process_identity,
        is_hex_sha40,
        is_strict_int,
        needs_full_harness_suite,
        resolve_git_toplevel,
        run_managed_cmd,
        terminate_matching_process_tree,
        validate_instance_against_schema,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_DEADLINES_SEC: dict[str, int | float] = {
    "brief_generation": 300,
    "peer_round": 600,
    "verifier_step": 360,
    "verifier_total": 600,
    "reviewer_pass_total": 900,
    "reviewer_pass_idle": 270,
    "reviewer_agy_pass_idle": 630,
    "root_task_wall_clock": 5400,
}

FULL_HARNESS_VERIFIER_STEP_TIMEOUT_SEC = 600
FULL_HARNESS_VERIFIER_TOTAL_TIMEOUT_SEC = 900

ZERO_OK_DEADLINES_SEC: frozenset[str] = frozenset(
    {
        "reviewer_pass_idle",
        "reviewer_agy_pass_idle",
    }
)

DEFAULT_CIRCUIT_BREAKERS: dict[str, int] = {
    "reassess_after_failed_candidates": 2,
    "max_candidates_per_packet_version": 3,
    "max_auto_replans_per_root_task": 1,
    "max_total_candidates_per_root_task": 6,
    "max_g4_rounds_per_root_task": 6,
    "max_g4_rounds_per_packet_version": 3,
    "max_g4_invocations_per_candidate_sha": 2,
    "max_transient_retries_per_provider_pass": 1,
}

ZERO_OK_CIRCUIT_BREAKERS: frozenset[str] = frozenset(
    {
        "max_transient_retries_per_provider_pass",
        "max_auto_replans_per_root_task",
    }
)


def _read_policy_section_dict(
    section_getter: Any,
    *,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, Any] | None:
    policy_file = (
        policy_path.resolve()
        if policy_path is not None
        else ((repo_root or REPO_ROOT).resolve() / "harness" / "model-policy.json")
    )
    if not policy_file.is_file():
        return None
    try:
        data = json.loads(policy_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    raw_sec = section_getter(data) if isinstance(data, dict) else None
    return raw_sec if isinstance(raw_sec, dict) else None


def _load_policy_int_map(
    defaults: dict[str, int],
    *,
    section_getter: Any,
    zero_ok_keys: frozenset[str] = frozenset(),
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, int]:
    merged = dict(defaults)
    raw_sec = _read_policy_section_dict(
        section_getter,
        repo_root=repo_root,
        policy_path=policy_path,
    )
    if raw_sec is None:
        return merged
    for key in defaults:
        val = raw_sec.get(key)
        min_val = 0 if key in zero_ok_keys else 1
        if is_strict_int(val) and val >= min_val:
            merged[key] = int(val)
    return merged


def load_circuit_breakers(
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, int]:
    """Load integer circuit-breaker caps from model-policy.json with safe defaults."""
    return _load_policy_int_map(
        DEFAULT_CIRCUIT_BREAKERS,
        section_getter=lambda d: d.get("circuit_breakers"),
        zero_ok_keys=ZERO_OK_CIRCUIT_BREAKERS,
        repo_root=repo_root,
        policy_path=policy_path,
    )


def load_deadlines_sec(
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, int | float]:
    """Load finite deadline settings from model-policy.json with safe defaults."""
    merged: dict[str, int | float] = dict(DEFAULT_DEADLINES_SEC)
    raw_sec = _read_policy_section_dict(
        lambda d: (
            d["circuit_breakers"].get("deadlines_sec")
            if isinstance(d.get("circuit_breakers"), dict)
            else None
        ),
        repo_root=repo_root,
        policy_path=policy_path,
    )
    if raw_sec is None:
        return merged
    for key in DEFAULT_DEADLINES_SEC:
        val = raw_sec.get(key)
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            continue
        fval = float(val)
        if not math.isfinite(fval):
            continue
        if (fval >= 0.0) if key in ZERO_OK_DEADLINES_SEC else (fval > 0.0):
            merged[key] = int(val) if is_strict_int(val) else fval
    return merged


def _read_optional_json_dict(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}


def _norm_attempt_dir(path_val: Path | str) -> str:
    return Path(path_val).resolve().as_posix()


def _is_usage_mismatch_blocked_report(rev_data: dict[str, Any] | None) -> bool:
    """Return True if a consolidated review report represents a usage-semantics-mismatch pause."""
    if not isinstance(rev_data, dict):
        return False
    if str(rev_data.get("review_gate_status") or "").strip().upper() != "BLOCKED":
        return False
    raw_errors = rev_data.get("errors")
    if not isinstance(raw_errors, list):
        return False
    for err in raw_errors:
        if not isinstance(err, str):
            continue
        if err.strip().startswith("PAUSED_USAGE_SEMANTICS_MISMATCH during G4 billing"):
            return True
    return False


def collect_g4_attempt_union(
    attempts_dirs: list[Path],
    tracker: dict[str, Any] | None = None,
    *,
    candidate_sha: str | None = None,
) -> dict[str, Any]:
    """Compute exact union of canonical attempt dirs across filesystem and ``g4-tracker.json``."""
    seen_roots: set[Path] = set()
    round_dirs: set[str] = set()
    sha_dirs: set[str] = set()
    sha_statuses: dict[str, str] = {}
    discovered_entries: dict[str, dict[str, Any]] = {}
    excluded_usage_mismatch_dirs: set[str] = set()
    completed_statuses = {"PASSED", "CHANGES_REQUESTED", "BLOCKED"}

    for raw_dir in attempts_dirs:
        resolved_dir = raw_dir.resolve()
        if resolved_dir in seen_roots or not resolved_dir.is_dir():
            continue
        seen_roots.add(resolved_dir)

        for child in sorted(resolved_dir.iterdir()):
            if not child.is_dir():
                continue
            lock_data = _read_optional_json_dict(child / ".review-attempt.lock")
            rev_data = _read_optional_json_dict(child / "consolidated-review.json")
            reclaimed_data = _read_optional_json_dict(child / ".reclaimed.json")
            if lock_data is None and rev_data is None:
                continue
            if rev_data is None and lock_data is not None and lock_data.get("dry_run") is True:
                continue
            if (
                rev_data is None
                and isinstance(reclaimed_data, dict)
                and reclaimed_data.get("stage") == "PRE_DISPATCH"
            ):
                continue
            norm_dir = _norm_attempt_dir(child)
            if _is_usage_mismatch_blocked_report(rev_data):
                excluded_usage_mismatch_dirs.add(norm_dir)
                continue

            status_str = ""
            lock_sha = lock_data.get("candidate_sha") if lock_data is not None else None
            rev_sha = rev_data.get("revision_sha") if rev_data is not None else None
            if rev_data is not None:
                raw_status = rev_data.get("review_gate_status")
                status_str = str(raw_status) if raw_status is not None else ""
                if status_str in completed_statuses or not rev_data:
                    round_dirs.add(norm_dir)
                discovered_entries[norm_dir] = {
                    "candidate_sha": rev_sha or lock_sha,
                    "status": status_str or "BLOCKED",
                }
            elif lock_data is not None:
                status_str = "IN_PROGRESS"
                round_dirs.add(norm_dir)
                discovered_entries[norm_dir] = {
                    "candidate_sha": lock_sha,
                    "status": status_str,
                }

            if candidate_sha:
                matched_sha = (
                    lock_sha == candidate_sha
                    or rev_sha == candidate_sha
                    or (
                        lock_sha is None
                        and rev_sha is None
                        and child.name.endswith(f"-{candidate_sha[:12]}")
                    )
                )
                if matched_sha:
                    sha_dirs.add(norm_dir)
                    if status_str:
                        sha_statuses[norm_dir] = status_str

    native_tracker_round_dirs: set[str] = set()
    if isinstance(tracker, dict):
        comp_map = tracker.get("completed_attempts", {})
        if isinstance(comp_map, dict):
            for raw_out, entry in comp_map.items():
                if not isinstance(entry, dict):
                    continue
                norm_dir = _norm_attempt_dir(raw_out)
                if norm_dir in excluded_usage_mismatch_dirs:
                    continue
                st = str(entry.get("status") or "")
                if st in completed_statuses or st == "IN_PROGRESS":
                    round_dirs.add(norm_dir)
                    if not entry.get("seeded_from_fs"):
                        native_tracker_round_dirs.add(norm_dir)
                if (
                    candidate_sha
                    and entry.get("candidate_sha") == candidate_sha
                    and st != "RECLAIMED_PRE_DISPATCH"
                ):
                    sha_dirs.add(norm_dir)
                    if st:
                        sha_statuses[norm_dir] = st

        att_map = tracker.get("attempts", {})
        if isinstance(att_map, dict):
            for res_id, entry in att_map.items():
                if not isinstance(entry, dict):
                    continue
                raw_out = entry.get("out_dir")
                norm_dir = _norm_attempt_dir(raw_out) if raw_out else f"attempt:{res_id}"
                if raw_out and norm_dir in excluded_usage_mismatch_dirs:
                    continue
                st = str(entry.get("status") or "")
                if st in completed_statuses:
                    round_dirs.add(norm_dir)
                    native_tracker_round_dirs.add(norm_dir)
                if (
                    candidate_sha
                    and entry.get("candidate_sha") == candidate_sha
                    and st != "RECLAIMED_PRE_DISPATCH"
                ):
                    sha_dirs.add(norm_dir)
                    if norm_dir not in sha_statuses and st:
                        sha_statuses[norm_dir] = st

        in_flight_map = tracker.get("in_flight", {})
        if isinstance(in_flight_map, dict):
            for res_id, entry in in_flight_map.items():
                if not isinstance(entry, dict):
                    continue
                raw_out = entry.get("out_dir")
                norm_dir = _norm_attempt_dir(raw_out) if raw_out else f"in-flight:{res_id}"
                round_dirs.add(norm_dir)
                if candidate_sha and entry.get("candidate_sha") == candidate_sha:
                    sha_dirs.add(norm_dir)
                    sha_statuses[norm_dir] = "IN_PROGRESS"

    seeded_legacy = 0
    seeded_sha = 0
    if isinstance(tracker, dict):
        imp_rounds = _extract_legacy_rounds_by_source(tracker)
        seeded_legacy = sum(imp_rounds.values())
        if candidate_sha:
            imp_sha = _extract_legacy_nested_by_source(
                tracker,
                imported_key="imported_legacy_sha",
                counts_key="sha_invocations",
                keyed_fn=_keyed_tracker_sha_dirs,
            )
            seeded_sha = sum(sub.get(candidate_sha, 0) for sub in imp_sha.values())

    return {
        "round_dirs": round_dirs,
        "total_rounds": len(round_dirs) + seeded_legacy,
        "sha_dirs": sha_dirs,
        "sha_count": len(sha_dirs) + seeded_sha,
        "sha_statuses": sha_statuses,
        "discovered_entries": discovered_entries,
    }


def count_review_attempts(
    attempts_dirs: list[Path],
    *,
    candidate_sha: str | None = None,
) -> tuple[int, int]:
    """Count completed/locked G4 attempts and prior invocations for ``candidate_sha``."""
    summary = collect_g4_attempt_union(attempts_dirs, None, candidate_sha=candidate_sha)
    return int(summary["total_rounds"]), int(summary["sha_count"])


def _ensure_ledger_defaults(
    data: dict[str, Any],
    *,
    policy_breakers: dict[str, int] | None = None,
    policy_deadlines: dict[str, int | float] | None = None,
) -> dict[str, Any]:
    defaults = policy_breakers if policy_breakers is not None else DEFAULT_CIRCUIT_BREAKERS
    if "circuit_breakers" not in data:
        data["circuit_breakers"] = {}
    elif not isinstance(data["circuit_breakers"], dict):
        raise ValueError("Invalid 'circuit_breakers' in ledger.json: expected dict.")
    breakers = data["circuit_breakers"]
    for key, val in defaults.items():
        breakers.setdefault(key, val)
    for br_k, br_v in breakers.items():
        min_val = 0 if br_k in ZERO_OK_CIRCUIT_BREAKERS else 1
        if not isinstance(br_k, str) or not br_k or not is_strict_int(br_v) or br_v < min_val:
            raise ValueError(
                f"Invalid circuit_breakers[{br_k!r}]={br_v!r} in ledger.json "
                f"(expected int >= {min_val})."
            )

    dl_defaults = policy_deadlines if policy_deadlines is not None else DEFAULT_DEADLINES_SEC
    if "deadlines_sec" not in data:
        data["deadlines_sec"] = {}
    elif not isinstance(data["deadlines_sec"], dict):
        raise ValueError("Invalid 'deadlines_sec' in ledger.json: expected dict.")
    deadlines = data["deadlines_sec"]
    for dl_key, dl_val in dl_defaults.items():
        deadlines.setdefault(dl_key, dl_val)
    for dl_k, dl_v in deadlines.items():
        if not isinstance(dl_k, str) or not dl_k:
            raise ValueError(f"Invalid deadlines_sec key {dl_k!r} in ledger.json.")
        _require_finite_number(
            dl_v,
            f"deadlines_sec[{dl_k!r}]",
            allow_zero=(dl_k in ZERO_OK_DEADLINES_SEC),
        )

    if "packet_version" in data and (
        not is_strict_int(data["packet_version"]) or data["packet_version"] < 1
    ):
        raise ValueError("Invalid 'packet_version' in ledger.json: expected int >= 1.")
    for opt_cnt_key in ("auto_replans_used", "transient_retries_in_stage"):
        if opt_cnt_key in data and (
            not is_strict_int(data[opt_cnt_key]) or data[opt_cnt_key] < 0
        ):
            raise ValueError(
                f"Invalid {opt_cnt_key!r} in ledger.json: expected non-negative int."
            )

    for cnt_key in (
        "g4_rounds_total",
        "g4_rounds_in_packet",
        "total_candidates",
        "candidates_in_packet",
        "failed_candidates_in_packet",
        "consecutive_failed_candidates",
        "human_cap_increases_used",
    ):
        if cnt_key not in data:
            data[cnt_key] = 0
        elif not is_strict_int(data[cnt_key]) or data[cnt_key] < 0:
            raise ValueError(
                f"Invalid {cnt_key!r} in ledger.json: expected non-negative int."
            )

    if "split_replan_history" not in data:
        data["split_replan_history"] = []
    elif not isinstance(data["split_replan_history"], list) or any(
        not isinstance(item, dict) for item in data["split_replan_history"]
    ):
        raise ValueError(
            "Invalid 'split_replan_history' in ledger.json: expected list of dicts."
        )

    for map_key in (
        "g4_invocations_by_sha",
        "active_g4_reservations",
        "active_reservations",
        "usage_by_conversation",
    ):
        if map_key not in data:
            data[map_key] = {}
        elif not isinstance(data[map_key], dict):
            raise ValueError(f"Invalid {map_key!r} in ledger.json: expected dict.")

    for sha_k, cnt in data["g4_invocations_by_sha"].items():
        if not isinstance(sha_k, str) or not sha_k or not is_strict_int(cnt) or cnt < 0:
            raise ValueError("Invalid entry in ledger.json 'g4_invocations_by_sha'.")
    for res_id, ent in data["active_g4_reservations"].items():
        if not isinstance(res_id, str) or not res_id or not isinstance(ent, dict):
            raise ValueError("Invalid entry in ledger.json 'active_g4_reservations'.")
    for res_id, res_amt in data["active_reservations"].items():
        if not isinstance(res_id, str) or not res_id:
            raise ValueError("Invalid key in ledger.json 'active_reservations'.")
        _require_finite_number(res_amt, f"active_reservations[{res_id!r}]")

    data.setdefault("last_g4_candidate_sha", None)
    data.setdefault("last_g4_status", None)
    return data

DEFAULT_PRICING_PER_1M: dict[str, dict[str, float]] = {
    "gemini-4-neon-": {"input": 3.00, "output": 15.00, "cache_read": 0.30},
    "gemini-4-carbon-": {"input": 2.50, "output": 15.00, "cache_read": 0.25},
    # Provisional API-equivalent estimate matching Hydrogen tier until official Helium list pricing is published.
    "gemini-helium-": {"input": 0.50, "output": 3.00, "cache_read": 0.05},
    "gemini-4-hydrogen-": {"input": 0.50, "output": 3.00, "cache_read": 0.05},
    "claude-opus-5-5-": {"input": 5.00, "output": 25.00, "cache_read": 0.50},
    "gpt-6.1-sol": {"input": 2.50, "output": 12.00, "cache_read": 0.25},
    "gpt-6.2-sol": {"input": 2.50, "output": 12.00, "cache_read": 0.25},
}

OPAQUE_MODEL_ALIASES = frozenset({"flash", "flash_lite", "pro", "inherit"})
DISPATCH_ALLOWED_STATES = frozenset({"INTAKE_G0", "BRIEF_GATE_G05", "ACTIVE_PEER_G1"})
ESCALATION_MINT_ALLOWED_STATES = DISPATCH_ALLOWED_STATES | {"NEEDS_REPLAN"}
PEER_ESCALATION_SIGNALS = frozenset({"REOPEN_REQUEST", "DEPENDENCY_REQUEST", "BLOCKED"})
SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
WORKER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,23}$")
SIGNAL_HEADER_RE = re.compile(
    r"^(?:@\S+[ \t]+)?(?:\[(?i:done|blocked|reopen|dependency|peer)\][ \t]+)?"
    r"[#*` \t]*\b(CANDIDATE_READY|REOPEN_REQUEST|DEPENDENCY_REQUEST|BLOCKED)\b"
)


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[Path, threading.RLock] = {}
_LOCK_STATE = threading.local()


def _require_finite_number(
    value: Any,
    name: str,
    *,
    allow_zero: bool = True,
    positive: bool = False,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number, got {value!r}.")
    num = float(value)
    if not math.isfinite(num):
        raise ValueError(f"{name} must be finite (not NaN/Inf), got {value!r}.")
    if positive and num <= 0.0:
        raise ValueError(f"{name} must be > 0, got {value!r}.")
    if not allow_zero and num <= 0.0:
        raise ValueError(f"{name} must be > 0, got {value!r}.")
    if num < 0.0:
        raise ValueError(f"{name} must be non-negative, got {value!r}.")
    return num


def _get_thread_lock(resolved: Path) -> threading.RLock:
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(resolved)
        if lock is None:
            lock = threading.RLock()
            _THREAD_LOCKS[resolved] = lock
        return lock


def _acquire_os_lock(fh: Any, timeout_sec: float = 10.0) -> None:
    if os.name == "nt":
        import msvcrt

        deadline = time.monotonic() + timeout_sec
        while True:
            try:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                return
            except OSError as exc:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Timed out acquiring Windows ledger file lock.") from exc
                time.sleep(0.01)
    else:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)


def _release_os_lock(fh: Any) -> None:
    if os.name == "nt":
        import msvcrt

        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


@contextmanager
def _ledger_lock(ledger_path: Path) -> Iterator[None]:
    resolved = ledger_path.resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    tlock = _get_thread_lock(resolved)
    depths: dict[Path, int] = getattr(_LOCK_STATE, "depths", {})
    if not hasattr(_LOCK_STATE, "depths"):
        _LOCK_STATE.depths = depths

    with tlock:
        depth = depths.get(resolved, 0)
        if depth > 0:
            depths[resolved] = depth + 1
            try:
                yield
            finally:
                depths[resolved] = depth
            return

        lock_path = resolved.parent / f"{resolved.name}.lock"
        fh = lock_path.open("a+b")
        try:
            fh.seek(0, os.SEEK_END)
            if fh.tell() == 0:
                fh.write(b"\0")
                fh.flush()
            _acquire_os_lock(fh)
            depths[resolved] = 1
            try:
                yield
            finally:
                depths.pop(resolved, None)
                try:
                    _release_os_lock(fh)
                except OSError:
                    pass
        finally:
            fh.close()


def _validate_safe_task_id(task_id: str, label: str = "root_task_id") -> str:
    cleaned = task_id.strip() if isinstance(task_id, str) else ""
    if not cleaned or not SAFE_TASK_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid {label} {task_id!r} (must match {SAFE_TASK_ID_RE.pattern})."
        )
    return cleaned


def extract_root_task_id(
    *,
    task_packet: Path | None = None,
    task_manifest: Path | None = None,
) -> str | None:
    """Extract declared ``root_task_id`` from ``readiness.json`` or ``packet.md``."""
    if task_manifest is not None and task_manifest.is_file():
        m_data = _read_optional_json_dict(task_manifest)
        if isinstance(m_data, dict):
            rt = m_data.get("root_task_id")
            if isinstance(rt, str) and rt.strip():
                return rt.strip()
    if task_packet is not None and task_packet.is_file():
        try:
            text = task_packet.read_text(encoding="utf-8", errors="replace")
        except OSError:
            text = ""
        m = re.search(
            r"^\s*[-*]\s+\*\*Root Task ID\*\*:\s*`([^`\r\n]+)`",
            text,
            flags=re.MULTILINE,
        )
        if m and m.group(1).strip():
            return m.group(1).strip()
    return None


def extract_packet_epoch(task_packet: Path | None = None) -> str | None:
    """Return stable packet epoch token (``v<N>:<sha16>`` or ``sha:<sha16>``)."""
    if task_packet is None or not task_packet.is_file():
        return None
    try:
        raw = task_packet.read_bytes()
    except OSError:
        return None
    sha16 = hashlib.sha256(raw).hexdigest()[:16]
    text = raw.decode("utf-8", errors="replace")
    m = re.search(
        r"^\s*[-*]\s+\*\*Packet Version\*\*:\s*`?(\d+)`?\b",
        text,
        flags=re.MULTILINE,
    )
    if m:
        return f"v{m.group(1)}:{sha16}"
    return f"sha:{sha16}"


def collect_sorted_g4_lock_paths(
    tracker_paths: list[Path],
    ledger_path: Path | None = None,
    *,
    require_existing_ledger: bool = True,
) -> list[Path]:
    """Return deduplicated G4 lock paths in global DAG order: sorted trackers then ledger."""
    unique_trackers: dict[Path, Path] = {}
    for tp in tracker_paths:
        res = tp.resolve()
        unique_trackers[res] = res
    ordered = sorted(unique_trackers.values(), key=lambda p: p.as_posix())
    if ledger_path is not None and (not require_existing_ledger or ledger_path.is_file()):
        rl = ledger_path.resolve()
        if rl not in unique_trackers:
            ordered.append(rl)
    return ordered


def discover_child_runs_for_root(
    root_task_id: str,
    *,
    repo_root: Path,
    exclude_ids: set[str] | None = None,
) -> list[Path]:
    """Discover child run directories under ``harness/runs/`` bound to ``root_task_id``."""
    runs_dir = repo_root.resolve() / "harness" / "runs"
    if not runs_dir.is_dir() or not root_task_id:
        return []
    excluded = set(exclude_ids or set()) | {root_task_id}
    matched_dirs: list[Path] = []
    for run_dir in sorted(runs_dir.iterdir()):
        if not run_dir.is_dir() or run_dir.name in excluded:
            continue
        readiness = run_dir / "readiness.json"
        if extract_root_task_id(task_manifest=readiness) == root_task_id:
            matched_dirs.append(run_dir)
            continue
        for pkt in sorted(run_dir.glob("packet*.md")):
            if extract_root_task_id(task_packet=pkt) == root_task_id:
                matched_dirs.append(run_dir)
                break
    return matched_dirs


def find_ledger_path_for_task(
    task_id: str,
    *,
    repo_root: Path,
    task_packet: Path | None = None,
    task_manifest: Path | None = None,
) -> Path | None:
    """Locate ``ledger.json`` by task_id, packet/manifest root_task_id, or runs/ scan."""
    root = repo_root.resolve()
    runs_dir = root / "harness" / "runs"
    try:
        direct = default_ledger_path(task_id, repo_root=root)
        if direct.is_file():
            return direct.resolve()
    except ValueError:
        pass

    hinted_root = extract_root_task_id(task_packet=task_packet, task_manifest=task_manifest)
    if hinted_root:
        try:
            hinted = default_ledger_path(hinted_root, repo_root=root)
            if hinted.is_file():
                return hinted.resolve()
        except ValueError:
            pass

    if runs_dir.is_dir():
        for cand in sorted(runs_dir.glob("*/ledger.json")):
            data = _read_optional_json_dict(cand)
            if not isinstance(data, dict) or not data.get("root_task_id"):
                continue
            if data.get("task_id") == task_id or data.get("root_task_id") == task_id:
                return cand.resolve()
    return None


def validate_ledger_task_binding(
    ledger: dict[str, Any],
    *,
    task_id: str,
    expected_root_task_id: str | None = None,
) -> str | None:
    """Verify ``ledger.json`` belongs to ``task_id`` / ``expected_root_task_id``."""
    actual_root = ledger.get("root_task_id")
    if expected_root_task_id and actual_root != expected_root_task_id:
        return (
            f"Ledger root_task_id mismatch: expected {expected_root_task_id!r}, "
            f"got {actual_root!r}."
        )
    if task_id == "adhoc" and expected_root_task_id is None:
        return None
    allowed_ids = {ledger.get("task_id"), actual_root}
    if task_id not in allowed_ids:
        return (
            f"Ledger task mismatch: ledger belongs to root={actual_root!r} "
            f"task={ledger.get('task_id')!r}, cannot bind task_id={task_id!r}."
        )
    return None


def default_ledger_path(root_task_id: str, repo_root: Path | None = None) -> Path:
    safe_id = _validate_safe_task_id(root_task_id, "root_task_id")
    root = (repo_root or REPO_ROOT).resolve()
    return root / "harness" / "runs" / safe_id / "ledger.json"


def default_g4_tracker_path(task_id: str, repo_root: Path | None = None) -> Path:
    """Return canonical ``harness/runs/<task_id>/g4-tracker.json`` path."""
    safe_id = _validate_safe_task_id(task_id, "task_id")
    root = (repo_root or REPO_ROOT).resolve()
    return root / "harness" / "runs" / safe_id / "g4-tracker.json"


def _atomic_write_bytes(target_path: Path, raw_bytes: bytes) -> None:
    resolved = target_path.resolve()
    with _ledger_lock(resolved):
        resolved.parent.mkdir(parents=True, exist_ok=True)
        tmp_name = f".{resolved.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        tmp_path = resolved.parent / tmp_name
        try:
            with tmp_path.open("wb") as fh:
                fh.write(raw_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            for attempt in range(10):
                try:
                    os.replace(tmp_path, resolved)
                    break
                except PermissionError:
                    if attempt == 9:
                        raise
                    time.sleep(0.01 * (attempt + 1))
        except Exception:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise


def _atomic_write_json(target_path: Path, data: dict[str, Any]) -> None:
    payload = (json.dumps(data, indent=2, allow_nan=False) + "\n").encode("utf-8")
    _atomic_write_bytes(target_path, payload)


def load_g4_tracker(tracker_path: Path, *, task_id: str = "") -> dict[str, Any]:
    """Load canonical ``g4-tracker.json`` or initialize an empty tracker payload."""
    resolved = tracker_path.resolve()
    data: dict[str, Any] = {}
    if resolved.is_file():
        loaded = json.loads(resolved.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError(f"Invalid g4-tracker payload at {resolved}")
        data = loaded

    if "schema_version" not in data:
        data["schema_version"] = 1
    elif not is_strict_int(data["schema_version"]) or data["schema_version"] < 1:
        raise ValueError(f"Invalid 'schema_version' in g4-tracker at {resolved}.")

    if "task_id" not in data:
        if task_id:
            data["task_id"] = _validate_safe_task_id(task_id, "task_id")
    else:
        raw_tid = data["task_id"]
        if not isinstance(raw_tid, str) or not raw_tid.strip():
            raise ValueError(f"Invalid 'task_id' in g4-tracker at {resolved}.")
        _validate_safe_task_id(raw_tid, "task_id")

    if "completed_rounds" not in data:
        data["completed_rounds"] = 0
    elif not is_strict_int(data["completed_rounds"]) or data["completed_rounds"] < 0:
        raise ValueError(f"Invalid 'completed_rounds' in g4-tracker at {resolved}.")

    entry_map_keys = ("in_flight", "completed_attempts", "attempts")
    count_map_keys = ("sha_invocations", "packet_rounds", "imported_legacy_rounds")
    nested_map_keys = ("imported_legacy_packets", "imported_legacy_sha")
    for key in (*entry_map_keys, *count_map_keys, *nested_map_keys):
        if key not in data:
            data[key] = {}
        elif not isinstance(data[key], dict):
            raise ValueError(f"Invalid {key!r} in g4-tracker at {resolved}: expected dict.")

    for key in entry_map_keys:
        for k, v in data[key].items():
            if not isinstance(k, str) or not isinstance(v, dict):
                raise ValueError(f"Invalid entry under {key!r} in g4-tracker at {resolved}.")

    for key in count_map_keys:
        for k, v in data[key].items():
            if not isinstance(k, str) or not k or not is_strict_int(v) or v < 0:
                raise ValueError(f"Invalid counter under {key!r} in g4-tracker at {resolved}.")

    for key in nested_map_keys:
        for src_k, sub in data[key].items():
            if not isinstance(src_k, str) or not src_k or not isinstance(sub, dict):
                raise ValueError(f"Invalid source map under {key!r} at {resolved}.")
            for sub_k, sub_v in sub.items():
                if (
                    not isinstance(sub_k, str)
                    or not sub_k
                    or not is_strict_int(sub_v)
                    or sub_v < 0
                ):
                    raise ValueError(f"Invalid counter under {key!r}[{src_k!r}] at {resolved}.")
    return data


def save_g4_tracker(tracker_path: Path, tracker: dict[str, Any]) -> None:
    """Atomically persist ``g4-tracker.json`` under its OS lock."""
    tracker["updated_at_utc"] = _now_utc().isoformat()
    _atomic_write_json(tracker_path, tracker)


def _native_tracker_round_dirs(tracker: dict[str, Any]) -> set[str]:
    round_statuses = {"PASSED", "CHANGES_REQUESTED", "BLOCKED", "IN_PROGRESS"}
    native: set[str] = set()
    for raw_out, ent in (tracker.get("completed_attempts") or {}).items():
        if isinstance(ent, dict) and str(ent.get("status") or "") in round_statuses:
            if not ent.get("seeded_from_fs"):
                native.add(_norm_attempt_dir(raw_out))
    for res_id, ent in (tracker.get("attempts") or {}).items():
        if isinstance(ent, dict) and str(ent.get("status") or "") in round_statuses:
            raw_out = ent.get("out_dir")
            native.add(_norm_attempt_dir(raw_out) if raw_out else f"attempt:{res_id}")
    return native


def _native_tracker_packet_round_dirs(
    tracker: dict[str, Any], packet_epoch: str
) -> set[str]:
    round_statuses = {"PASSED", "CHANGES_REQUESTED", "BLOCKED", "IN_PROGRESS"}
    native: set[str] = set()
    for raw_out, ent in (tracker.get("completed_attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and str(ent.get("status") or "") in round_statuses
            and ent.get("packet_epoch") == packet_epoch
            and not ent.get("seeded_from_fs")
        ):
            native.add(_norm_attempt_dir(raw_out))
    for res_id, ent in (tracker.get("attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and str(ent.get("status") or "") in round_statuses
            and ent.get("packet_epoch") == packet_epoch
        ):
            raw_out = ent.get("out_dir")
            native.add(_norm_attempt_dir(raw_out) if raw_out else f"attempt:{res_id}")
    return native


def _packet_version_bucket(epoch: str | None) -> str | None:
    """Normalize a packet epoch (``v<N>:<sha>`` or ``sha:<sha>``) to its version bucket."""
    if not isinstance(epoch, str) or not epoch:
        return None
    if epoch.startswith("v"):
        head = epoch.split(":", 1)[0]
        if len(head) > 1 and head[1:].isdigit():
            return head
    if epoch.startswith("sha:"):
        return "unversioned"
    return epoch


def count_tracker_packet_rounds(
    tracker: dict[str, Any] | None, packet_epoch: str | None
) -> int:
    """Count distinct G4 rounds recorded in ``tracker`` for ``packet_epoch``'s version bucket."""
    target_bucket = _packet_version_bucket(packet_epoch)
    if not isinstance(tracker, dict) or not target_bucket:
        return 0
    round_statuses = {"PASSED", "CHANGES_REQUESTED", "BLOCKED", "IN_PROGRESS"}
    round_dirs: set[str] = set()
    for raw_out, ent in (tracker.get("completed_attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and str(ent.get("status") or "") in round_statuses
            and _packet_version_bucket(ent.get("packet_epoch")) == target_bucket
        ):
            round_dirs.add(_norm_attempt_dir(raw_out))
    for res_id, ent in (tracker.get("attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and str(ent.get("status") or "") in round_statuses
            and _packet_version_bucket(ent.get("packet_epoch")) == target_bucket
        ):
            raw_out = ent.get("out_dir")
            round_dirs.add(_norm_attempt_dir(raw_out) if raw_out else f"attempt:{res_id}")
    for res_id, ent in (tracker.get("in_flight") or {}).items():
        if (
            isinstance(ent, dict)
            and _packet_version_bucket(ent.get("packet_epoch")) == target_bucket
        ):
            raw_out = ent.get("out_dir")
            round_dirs.add(_norm_attempt_dir(raw_out) if raw_out else f"inflight:{res_id}")
    pkt_map = tracker.get("packet_rounds") or {}
    legacy_residual = 0
    if isinstance(pkt_map, dict):
        for ep_key, cnt in pkt_map.items():
            if _packet_version_bucket(ep_key) == target_bucket:
                native_for_key = len(_native_tracker_packet_round_dirs(tracker, ep_key))
                legacy_residual += max(0, int(cnt) - native_for_key)
    return len(round_dirs) + legacy_residual


def _tracker_source_id(tracker: dict[str, Any]) -> str:
    tid = tracker.get("task_id")
    return tid.strip() if isinstance(tid, str) and tid.strip() else "_anon"


def _keyed_tracker_sha_dirs(tracker: dict[str, Any], candidate_sha: str) -> set[str]:
    keyed: set[str] = set()
    for raw_out, ent in (tracker.get("completed_attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and ent.get("candidate_sha") == candidate_sha
            and str(ent.get("status") or "") != "RECLAIMED_PRE_DISPATCH"
        ):
            keyed.add(_norm_attempt_dir(raw_out))
    for res_id, ent in (tracker.get("attempts") or {}).items():
        if (
            isinstance(ent, dict)
            and ent.get("candidate_sha") == candidate_sha
            and str(ent.get("status") or "") != "RECLAIMED_PRE_DISPATCH"
        ):
            raw_out = ent.get("out_dir")
            keyed.add(_norm_attempt_dir(raw_out) if raw_out else f"attempt:{res_id}")
    for res_id, ent in (tracker.get("in_flight") or {}).items():
        if isinstance(ent, dict) and ent.get("candidate_sha") == candidate_sha:
            raw_out = ent.get("out_dir")
            keyed.add(_norm_attempt_dir(raw_out) if raw_out else f"in-flight:{res_id}")
    return keyed


def _extract_legacy_rounds_by_source(tracker: dict[str, Any]) -> dict[str, int]:
    src = _tracker_source_id(tracker)
    imp: dict[str, int] = {}
    raw_imp = tracker.get("imported_legacy_rounds") or {}
    if isinstance(raw_imp, dict):
        for k, v in raw_imp.items():
            if is_strict_int(v) and v >= 0:
                imp[str(k)] = int(v)
    other_sum = sum(v for k, v in imp.items() if k != src)
    raw_comp = tracker.get("completed_rounds", 0)
    comp_val = int(raw_comp) if is_strict_int(raw_comp) and raw_comp >= 0 else 0
    own_legacy = max(0, comp_val - len(_native_tracker_round_dirs(tracker)) - other_sum)
    if own_legacy > 0 or src in imp:
        imp[src] = max(imp.get(src, 0), own_legacy)
    return imp


def _extract_legacy_nested_by_source(
    tracker: dict[str, Any],
    *,
    imported_key: str,
    counts_key: str,
    keyed_fn: Any,
) -> dict[str, dict[str, int]]:
    src = _tracker_source_id(tracker)
    imp: dict[str, dict[str, int]] = {}
    raw_imp = tracker.get(imported_key) or {}
    if isinstance(raw_imp, dict):
        for s_id, sub in raw_imp.items():
            if isinstance(sub, dict):
                imp[str(s_id)] = {
                    str(k): int(v)
                    for k, v in sub.items()
                    if is_strict_int(v) and v >= 0
                }
    counts_map = tracker.get(counts_key) or {}
    if isinstance(counts_map, dict):
        for item_key, total_val in counts_map.items():
            if not is_strict_int(total_val) or total_val < 0:
                continue
            k_str = str(item_key)
            other_sum = sum(
                sub.get(k_str, 0) for s_id, sub in imp.items() if s_id != src
            )
            own_legacy = max(0, int(total_val) - len(keyed_fn(tracker, k_str)) - other_sum)
            if own_legacy > 0 or (src in imp and k_str in imp[src]):
                src_map = imp.setdefault(src, {})
                src_map[k_str] = max(src_map.get(k_str, 0), own_legacy)
    return imp


def merge_g4_trackers(
    base_tracker: dict[str, Any] | None,
    extra_tracker: dict[str, Any] | None,
    *,
    include_in_flight: bool = True,
) -> dict[str, Any] | None:
    """Merge ``extra_tracker`` into ``base_tracker`` idempotently (CRDT GCounter + set union)."""
    if extra_tracker is None:
        return base_tracker
    if base_tracker is None:
        if include_in_flight:
            return extra_tracker
        cloned = json.loads(json.dumps(extra_tracker))
        cloned["in_flight"] = {}
        return cloned
    merged = json.loads(json.dumps(base_tracker))
    copy_keys = (
        ("completed_attempts", "attempts", "in_flight")
        if include_in_flight
        else ("completed_attempts", "attempts")
    )
    for key in copy_keys:
        dst = merged.setdefault(key, {})
        src = extra_tracker.get(key, {})
        if isinstance(dst, dict) and isinstance(src, dict):
            for k, v in src.items():
                dst.setdefault(k, v)

    b_imp_rounds = _extract_legacy_rounds_by_source(base_tracker)
    e_imp_rounds = _extract_legacy_rounds_by_source(extra_tracker)
    merged_imp_rounds: dict[str, int] = {}
    for s_id in sorted(set(b_imp_rounds) | set(e_imp_rounds)):
        val = max(b_imp_rounds.get(s_id, 0), e_imp_rounds.get(s_id, 0))
        if val > 0:
            merged_imp_rounds[s_id] = val
    merged["imported_legacy_rounds"] = merged_imp_rounds
    merged["completed_rounds"] = (
        len(_native_tracker_round_dirs(merged)) + sum(merged_imp_rounds.values())
    )

    def _merge_nested_legacy(
        imported_key: str, counts_key: str, keyed_fn: Any
    ) -> dict[str, dict[str, int]]:
        b_nested = _extract_legacy_nested_by_source(
            base_tracker,
            imported_key=imported_key,
            counts_key=counts_key,
            keyed_fn=keyed_fn,
        )
        e_nested = _extract_legacy_nested_by_source(
            extra_tracker,
            imported_key=imported_key,
            counts_key=counts_key,
            keyed_fn=keyed_fn,
        )
        merged_nested: dict[str, dict[str, int]] = {}
        for s_id in sorted(set(b_nested) | set(e_nested)):
            b_sub = b_nested.get(s_id, {})
            e_sub = e_nested.get(s_id, {})
            sub_out: dict[str, int] = {}
            for k_str in sorted(set(b_sub) | set(e_sub)):
                val = max(b_sub.get(k_str, 0), e_sub.get(k_str, 0))
                if val > 0:
                    sub_out[k_str] = val
            if sub_out:
                merged_nested[s_id] = sub_out
        return merged_nested

    merged_imp_packets = _merge_nested_legacy(
        "imported_legacy_packets", "packet_rounds", _native_tracker_packet_round_dirs
    )
    merged["imported_legacy_packets"] = merged_imp_packets
    all_epochs: set[str] = set()
    for trk in (base_tracker, extra_tracker, merged):
        pkt_map = trk.get("packet_rounds")
        if isinstance(pkt_map, dict):
            all_epochs.update(str(k) for k in pkt_map)
        for sec in ("completed_attempts", "attempts"):
            sec_map = trk.get(sec)
            if isinstance(sec_map, dict):
                for ent in sec_map.values():
                    if isinstance(ent, dict) and isinstance(ent.get("packet_epoch"), str):
                        all_epochs.add(ent["packet_epoch"])
    for sub in merged_imp_packets.values():
        all_epochs.update(sub.keys())
    merged["packet_rounds"] = {
        ep: len(_native_tracker_packet_round_dirs(merged, ep))
        + sum(sub.get(ep, 0) for sub in merged_imp_packets.values())
        for ep in sorted(all_epochs)
    }

    merged_imp_sha = _merge_nested_legacy(
        "imported_legacy_sha", "sha_invocations", _keyed_tracker_sha_dirs
    )
    merged["imported_legacy_sha"] = merged_imp_sha
    all_shas: set[str] = set()
    for trk in (base_tracker, extra_tracker, merged):
        sha_map = trk.get("sha_invocations")
        if isinstance(sha_map, dict):
            all_shas.update(str(k) for k in sha_map)
        for sec in ("completed_attempts", "attempts", "in_flight"):
            sec_map = trk.get(sec)
            if isinstance(sec_map, dict):
                for ent in sec_map.values():
                    if isinstance(ent, dict) and isinstance(ent.get("candidate_sha"), str):
                        all_shas.add(ent["candidate_sha"])
    for sub in merged_imp_sha.values():
        all_shas.update(sub.keys())
    merged["sha_invocations"] = {
        sha: len(_keyed_tracker_sha_dirs(merged, sha))
        + sum(sub.get(sha, 0) for sub in merged_imp_sha.values())
        for sha in sorted(all_shas)
    }
    return merged


def save_ledger(ledger_path: Path, ledger: dict[str, Any]) -> None:
    """Atomically write ``ledger`` to ``ledger_path`` via fsync + os.replace."""
    _require_finite_number(ledger.get("budget_limit_usd"), "budget_limit_usd", positive=True)
    _require_finite_number(ledger.get("spent_api_equiv_usd", 0.0), "spent_api_equiv_usd")
    for res_id, res_amt in ledger.get("active_reservations", {}).items():
        _require_finite_number(res_amt, f"active_reservations[{res_id!r}]")

    ledger["updated_at_utc"] = _now_utc().isoformat()
    _atomic_write_json(ledger_path, ledger)


def load_ledger(
    ledger_path: Path,
    *,
    expected_root_task_id: str | None = None,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, Any]:
    """Load, backfill schema defaults, and validate an existing ``ledger.json``."""
    resolved = ledger_path.resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"Ledger not found: {resolved}")
    data = json.loads(resolved.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not data.get("root_task_id"):
        raise ValueError(f"Invalid ledger payload at {resolved}")
    _require_finite_number(data.get("budget_limit_usd"), "budget_limit_usd", positive=True)
    if "spent_api_equiv_usd" not in data:
        raise ValueError(f"Missing required 'spent_api_equiv_usd' in ledger at {resolved}.")
    _require_finite_number(data["spent_api_equiv_usd"], "spent_api_equiv_usd")
    if expected_root_task_id is not None and data["root_task_id"] != expected_root_task_id:
        raise ValueError(
            f"Root task mismatch: ledger belongs to {data['root_task_id']!r}, "
            f"cannot bind {expected_root_task_id!r}."
        )
    policy_breakers = load_circuit_breakers(repo_root=repo_root, policy_path=policy_path)
    policy_deadlines = load_deadlines_sec(repo_root=repo_root, policy_path=policy_path)
    return _ensure_ledger_defaults(
        data,
        policy_breakers=policy_breakers,
        policy_deadlines=policy_deadlines,
    )


def init_or_load_ledger(
    ledger_path: Path,
    *,
    root_task_id: str,
    task_id: str | None = None,
    packet_version: int = 1,
    base_sha: str = "",
    budget_usd: float = 6.0,
    deadlines_sec: dict[str, int | float] | None = None,
    circuit_breakers: dict[str, int] | None = None,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, Any]:
    """Create a new ledger keyed by ``root_task_id`` or load the existing one intact."""
    safe_root_id = _validate_safe_task_id(root_task_id, "root_task_id")
    if task_id is not None:
        _validate_safe_task_id(task_id, "task_id")
    valid_budget = _require_finite_number(budget_usd, "budget_usd", positive=True)
    if not is_strict_int(packet_version) or packet_version < 1:
        raise ValueError(f"packet_version must be integer >= 1, got {packet_version!r}.")

    resolved = ledger_path.resolve()
    with _ledger_lock(resolved):
        if resolved.is_file():
            return load_ledger(
                resolved,
                expected_root_task_id=safe_root_id,
                repo_root=repo_root,
                policy_path=policy_path,
            )

        now_iso = _now_utc().isoformat()
        merged_deadlines = load_deadlines_sec(repo_root=repo_root, policy_path=policy_path)
        if deadlines_sec is not None:
            if not isinstance(deadlines_sec, dict):
                raise ValueError("deadlines_sec must be a dict.")
            merged_deadlines.update(deadlines_sec)
        merged_breakers = load_circuit_breakers(repo_root=repo_root, policy_path=policy_path)
        if circuit_breakers is not None:
            if not isinstance(circuit_breakers, dict):
                raise ValueError("circuit_breakers must be a dict.")
            merged_breakers.update(circuit_breakers)

        ledger: dict[str, Any] = {
            "schema_version": 2,
            "root_task_id": safe_root_id,
            "task_id": task_id or safe_root_id,
            "packet_version": int(packet_version),
            "base_sha": base_sha,
            "candidate_sha": None,
            "state": "INTAKE_G0",
            "created_at_utc": now_iso,
            "updated_at_utc": now_iso,
            "deadlines_sec": merged_deadlines,
            "circuit_breakers": merged_breakers,
            "total_candidates": 0,
            "candidates_in_packet": 0,
            "failed_candidates_in_packet": 0,
            "consecutive_failed_candidates": 0,
            "g4_rounds_total": 0,
            "g4_rounds_in_packet": 0,
            "g4_invocations_by_sha": {},
            "active_g4_reservations": {},
            "last_g4_candidate_sha": None,
            "last_g4_status": None,
            "auto_replans_used": 0,
            "human_cap_increases_used": 0,
            "split_replan_history": [],
            "transient_retries_in_stage": 0,
            "budget_limit_usd": valid_budget,
            "spent_api_equiv_usd": 0.0,
            "active_reservations": {},
            "budget_warning": False,
            "usage_by_conversation": {},
            "events": [],
        }
        _ensure_ledger_defaults(
            ledger,
            policy_breakers=merged_breakers,
            policy_deadlines=merged_deadlines,
        )
        save_ledger(resolved, ledger)
        return ledger


def sync_ledger_for_verified_g3(
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    base_sha: str,
    candidate_sha: str,
    budget_usd: float = 6.0,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> Path | None:
    """Idempotently create or advance ledger.json to REVIEW_FROZEN_G4 after G3 VERIFIED.

    Never overrides halted, paused, replan-blocked, or terminal ledger states, and
    never silently bumps packet_version.
    """
    safe_root_id = _validate_safe_task_id(root_task_id, "root_task_id")
    safe_task_id = _validate_safe_task_id(task_id or safe_root_id, "task_id")
    resolved_root = (repo_root or REPO_ROOT).resolve()
    ledger_path = default_ledger_path(safe_root_id, repo_root=resolved_root)

    init_or_load_ledger(
        ledger_path,
        root_task_id=safe_root_id,
        task_id=safe_task_id,
        packet_version=int(packet_version),
        base_sha=base_sha,
        budget_usd=float(budget_usd),
        repo_root=resolved_root,
        policy_path=policy_path,
    )

    advanceable_states = {"INTAKE_G0", "ACTIVE_PEER_G1", "VERIFY_FROZEN_G3", "REVIEW_FROZEN_G4"}
    with _ledger_lock(ledger_path):
        ledger = load_ledger(
            ledger_path,
            expected_root_task_id=safe_root_id,
            repo_root=resolved_root,
            policy_path=policy_path,
        )
        if str(ledger.get("state") or "") not in advanceable_states:
            return None
        if int(ledger.get("packet_version") or 1) != int(packet_version):
            return None
        prev_state = str(ledger.get("state") or "")
        prev_sha = ledger.get("candidate_sha")
        if prev_state == "REVIEW_FROZEN_G4" and prev_sha == candidate_sha:
            return ledger_path
        ledger["task_id"] = safe_task_id
        ledger["candidate_sha"] = candidate_sha
        ledger["state"] = "REVIEW_FROZEN_G4"
        _append_event(
            ledger,
            "G3_VERIFIED_LEDGER_SYNC",
            {
                "from_state": prev_state,
                "to_state": "REVIEW_FROZEN_G4",
                "candidate_sha": candidate_sha,
                "packet_version": int(packet_version),
            },
        )
        save_ledger(ledger_path, ledger)
    return ledger_path


def _append_event(
    ledger: dict[str, Any],
    kind: str,
    detail: dict[str, Any] | None = None,
) -> None:
    event: dict[str, Any] = {
        "ts_utc": _now_utc().isoformat(),
        "kind": kind,
        "state": ledger.get("state"),
    }
    if detail:
        event["detail"] = detail
    ledger.setdefault("events", []).append(event)


def _resolve_effective_deadlines(
    ledger: dict[str, Any] | None,
    *,
    repo_root: Path | None = None,
) -> dict[str, int | float]:
    """Merge policy defaults with validated non-negative/positive ledger deadlines."""
    effective = load_deadlines_sec(repo_root=repo_root)
    if isinstance(ledger, dict) and isinstance(ledger.get("deadlines_sec"), dict):
        for k, v in ledger["deadlines_sec"].items():
            if not isinstance(k, str) or not k:
                raise ValueError(f"Invalid deadlines_sec key {k!r} in ledger.json.")
            fval = _require_finite_number(
                v,
                f"deadlines_sec[{k!r}]",
                allow_zero=(k in ZERO_OK_DEADLINES_SEC),
            )
            effective[k] = int(v) if is_strict_int(v) else fval
    return effective


def run_managed_stage_cmd(
    stage: str,
    cmd: list[str],
    *,
    ledger: dict[str, Any] | None = None,
    cwd: Path | None = None,
    timeout_override: float | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a harness/git command under process-tree containment with stage timeout."""
    if timeout_override is not None:
        timeout_sec = float(timeout_override)
    else:
        policy_root = (
            cwd
            if cwd is not None and (cwd / "harness" / "model-policy.json").is_file()
            else None
        )
        deadlines = _resolve_effective_deadlines(ledger, repo_root=policy_root)
        timeout_sec = float(deadlines.get(stage, DEFAULT_DEADLINES_SEC.get(stage, 180)))
    return run_managed_cmd(cmd, cwd=cwd, timeout_sec=timeout_sec, text=True)


def run_brief_gate_step(
    packet_path: Path,
    readiness_out: Path,
    *,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
    ledger: dict[str, Any] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute ``brief_gate.py`` via managed subprocess with ``brief_generation`` deadline."""
    root = (repo_root or REPO_ROOT).resolve()
    script = Path(__file__).resolve().parent / "brief_gate.py"
    cmd = [
        sys.executable,
        str(script),
        "--packet",
        str(packet_path),
        "--repo-root",
        str(root),
        "--out",
        str(readiness_out),
        "--json",
    ]
    if policy_path is not None:
        cmd.extend(["--policy", str(policy_path)])
    return run_managed_stage_cmd("brief_generation", cmd, ledger=ledger, cwd=root)


def run_verifier_gate_step(
    *,
    phase: int,
    commit_sha: str,
    out_json: Path,
    repo_root: Path | None = None,
    ledger: dict[str, Any] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute ``build_verifier.py`` via managed subprocess with ``verifier_total`` deadline."""
    root = (repo_root or REPO_ROOT).resolve()
    script = Path(__file__).resolve().parent / "build_verifier.py"
    deadlines = _resolve_effective_deadlines(ledger, repo_root=root)
    step_timeout = deadlines.get("verifier_step", DEFAULT_DEADLINES_SEC["verifier_step"])
    total_timeout = deadlines.get("verifier_total", DEFAULT_DEADLINES_SEC["verifier_total"])
    full_harness = needs_full_harness_suite(changed_files_for_commit(root, commit_sha))
    if full_harness:
        step_timeout = max(step_timeout, FULL_HARNESS_VERIFIER_STEP_TIMEOUT_SEC)
        total_timeout = max(total_timeout, FULL_HARNESS_VERIFIER_TOTAL_TIMEOUT_SEC)
    cmd = [
        sys.executable,
        str(script),
        "--root",
        str(root),
        "--phase",
        str(phase),
        "--strict-clean",
        "--commit",
        commit_sha,
        "--step-timeout",
        str(step_timeout),
        "--total-timeout",
        str(total_timeout),
        "--out",
        str(out_json),
        "--json",
    ]
    return run_managed_stage_cmd(
        "verifier_total",
        cmd,
        ledger=ledger,
        cwd=root,
        timeout_override=total_timeout,
    )


def _count_qualified_reviewer_routes(repo_root: Path) -> int:
    """Count configured AGY reviewer fallback routes in model-policy.json (min 1)."""
    data = _read_optional_json_dict(repo_root / "harness" / "model-policy.json")
    if not isinstance(data, dict):
        return 1
    roles = data.get("roles")
    if not isinstance(roles, dict):
        return 1
    fallbacks = roles.get("independent_reviewer_fallbacks")
    if not isinstance(fallbacks, dict):
        return 1
    routes = fallbacks.get("qualified_routes")
    if not isinstance(routes, list):
        return 1
    return max(1, len(routes))


def run_review_gate_step(
    *,
    commit_sha: str,
    task_id: str,
    packet_path: Path,
    out_dir: Path,
    base_sha: str | None = None,
    repo_root: Path | None = None,
    ledger: dict[str, Any] | None = None,
    ledger_path: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute ``codex_room_review.py`` via managed subprocess with reviewer deadlines."""
    root = (repo_root or REPO_ROOT).resolve()
    script = Path(__file__).resolve().parent / "codex_room_review.py"
    effective_ledger = ledger_path
    if effective_ledger is None and isinstance(ledger, dict) and ledger.get("root_task_id"):
        cand = default_ledger_path(str(ledger["root_task_id"]), repo_root=root)
        if cand.is_file():
            effective_ledger = cand
    if effective_ledger is None:
        effective_ledger = find_ledger_path_for_task(
            task_id, repo_root=root, task_packet=packet_path
        )
    disk_ledger: dict[str, Any] | None = None
    if ledger is None and effective_ledger is not None and effective_ledger.is_file():
        try:
            disk_ledger = load_ledger(effective_ledger, repo_root=root)
        except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError):
            disk_ledger = None
    cfg_ledger = ledger if isinstance(ledger, dict) else disk_ledger
    deadlines = _resolve_effective_deadlines(cfg_ledger, repo_root=root)
    pass_total = deadlines.get("reviewer_pass_total", 900)
    pass_idle = deadlines.get("reviewer_pass_idle", 270)
    pass_agy_idle = deadlines.get("reviewer_agy_pass_idle", 630)
    effective_base = base_sha or (str(cfg_ledger.get("base_sha", "")) if cfg_ledger else "")
    cb_cfg = cfg_ledger.get("circuit_breakers") if isinstance(cfg_ledger, dict) else None
    raw_retries = (
        cb_cfg.get("max_transient_retries_per_provider_pass")
        if isinstance(cb_cfg, dict)
        else None
    )
    if is_strict_int(raw_retries):
        max_retries = max(0, int(raw_retries))
    else:
        max_retries = max(
            0,
            int(
                load_circuit_breakers(repo_root=root).get(
                    "max_transient_retries_per_provider_pass", 1
                )
            ),
        )
    cmd = [
        sys.executable,
        str(script),
        "--commit",
        commit_sha,
        "--task-id",
        task_id,
        "--task-packet",
        str(packet_path),
        "--repo-root",
        str(root),
        "--out-dir",
        str(out_dir),
        "--timeout",
        str(pass_total),
        "--idle-timeout",
        str(pass_idle),
        "--agy-idle-timeout",
        str(pass_agy_idle),
        "--max-transient-retries",
        str(max_retries),
        "--fail-on-blocking",
    ]
    if effective_base:
        cmd.extend(["--base", effective_base])
    if effective_ledger is not None:
        cmd.extend(["--ledger", str(effective_ledger)])
    policy_data, excluded_prefixes, policy_err = load_model_policy(root, require_exists=False)
    if policy_data is None:
        raw_policy = _read_optional_json_dict(root / "harness" / "model-policy.json")
        if isinstance(raw_policy, dict) and raw_policy:
            policy_data = raw_policy
            policy_err = None
    route_plan: ReviewerRoutePlan | None = None
    if policy_data is not None and policy_err is None:
        try:
            route_plan = resolve_reviewer_route_plan(
                policy_data,
                excluded_prefixes,
                max_transient_retries_override=max_retries,
            )
        except ValueError:
            route_plan = None
    if route_plan is None:
        route_plan = ReviewerRoutePlan(
            primary=RouteSpec(
                backend="codex",
                model=EXPECTED_REVIEW_MODEL,
                parallel_passes=True,
                launch_stagger_sec=0.0,
                quota_pool="openai_codex",
                max_transient_retries=max_retries,
                is_primary=True,
            ),
            fallbacks=(
                RouteSpec(
                    backend="agy",
                    model="claude-opus-5-5-medium",
                    parallel_passes=False,
                    launch_stagger_sec=0.0,
                    quota_pool="anthropic_agy",
                    max_transient_retries=max_retries,
                    is_primary=False,
                ),
            ),
        )
    outer_timeout = compute_route_plan_wall_budget_sec(
        route_plan,
        float(pass_total),
        remaining_passes=2,
    )
    return run_managed_stage_cmd(
        "reviewer_pass_total",
        cmd,
        ledger=cfg_ledger,
        cwd=root,
        timeout_override=outer_timeout,
    )


def run_receipt_gate_step(
    *,
    task_id: str,
    phase: int,
    base_sha: str,
    candidate_sha: str,
    verifier_json: Path,
    review_json: Path,
    readiness_json: Path,
    out_dir: Path,
    is_bugfix: bool = False,
    red_proof_json: Path | None = None,
    task_packet: Path | None = None,
    repo_root: Path | None = None,
    ledger: dict[str, Any] | None = None,
    ledger_path: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute ``receipt.py`` via managed subprocess with ``verifier_step`` deadline."""
    root = (repo_root or REPO_ROOT).resolve()
    script = Path(__file__).resolve().parent / "receipt.py"
    cmd = [
        sys.executable,
        str(script),
        "--task-id",
        task_id,
        "--phase",
        str(phase),
        "--base-sha",
        base_sha,
        "--candidate-sha",
        candidate_sha,
        "--verifier-json",
        str(verifier_json),
        "--review-json",
        str(review_json),
        "--task-manifest",
        str(readiness_json),
        "--repo-root",
        str(root),
        "--out-dir",
        str(out_dir),
    ]
    if is_bugfix:
        cmd.append("--bugfix")
    if red_proof_json is not None:
        cmd.extend(["--red-proof-json", str(red_proof_json)])
    if task_packet is not None:
        cmd.extend(["--task-packet", str(task_packet)])
    effective_ledger = ledger_path
    if effective_ledger is None and isinstance(ledger, dict) and ledger.get("root_task_id"):
        cand = default_ledger_path(str(ledger["root_task_id"]), repo_root=root)
        if cand.is_file():
            effective_ledger = cand
    if effective_ledger is None:
        effective_ledger = find_ledger_path_for_task(
            task_id, repo_root=root, task_manifest=readiness_json
        )
    if effective_ledger is not None:
        cmd.extend(["--ledger", str(effective_ledger)])
    return run_managed_stage_cmd("verifier_step", cmd, ledger=ledger, cwd=root)


def _active_reserved_usd(ledger: dict[str, Any]) -> float:
    reservations = ledger.get("active_reservations", {})
    if not isinstance(reservations, dict):
        return 0.0
    return sum(float(v) for v in reservations.values())


def _refresh_budget_warning(ledger: dict[str, Any]) -> float:
    spent = float(ledger.get("spent_api_equiv_usd", 0.0))
    reserved = _active_reserved_usd(ledger)
    limit = float(ledger.get("budget_limit_usd", 0.0))
    committed = round(spent + reserved, 8)
    if limit > 0 and committed >= round(0.8 * limit, 8):
        ledger["budget_warning"] = True
    return committed


def _is_model_excluded(
    model_name: str,
    excluded_prefixes: tuple[str, ...] = DEFAULT_EXCLUDED_MODEL_PREFIXES,
) -> bool:
    norm = model_name.strip().lower()
    if not norm or norm in OPAQUE_MODEL_ALIASES:
        return True
    return any(norm.startswith(p.lower()) for p in excluded_prefixes)


def _load_policy_state(
    repo_root: Path,
    policy_path: Path | None = None,
) -> tuple[tuple[str, ...], str | None, str | None]:
    policy_file = (
        policy_path.resolve()
        if policy_path is not None
        else (repo_root / "harness" / "model-policy.json").resolve()
    )
    if policy_path is not None and not policy_file.is_file():
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, f"Policy file not found: {policy_file}"
    if not policy_file.is_file():
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, None
    try:
        raw_bytes = policy_file.read_bytes()
        data = json.loads(raw_bytes.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (
            DEFAULT_EXCLUDED_MODEL_PREFIXES,
            None,
            f"Malformed model-policy.json ({policy_file}): {exc}",
        )
    if not isinstance(data, dict):
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, "model-policy.json must be a JSON object."

    prefixes = data.get("excluded_model_prefixes", [])
    if not isinstance(prefixes, list) or not all(
        isinstance(p, str) and p.strip() for p in prefixes
    ):
        return (
            DEFAULT_EXCLUDED_MODEL_PREFIXES,
            None,
            "model-policy.json 'excluded_model_prefixes' must be a list of non-empty strings.",
        )

    merged: list[str] = list(DEFAULT_EXCLUDED_MODEL_PREFIXES)
    seen = {p.lower() for p in merged}
    for raw_p in prefixes:
        cleaned = raw_p.strip()
        if cleaned.lower() not in seen:
            merged.append(cleaned)
            seen.add(cleaned.lower())
    return tuple(merged), _sha256_bytes(raw_bytes), None


def check_dispatch(
    ledger_path: Path,
    readiness_path: Path,
    packet_path: Path,
    peer_model: str,
    *,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
    reserve_usd: float = 0.0,
    reservation_id: str | None = None,
    now_utc: datetime | None = None,
) -> tuple[bool, dict[str, Any], int, str]:
    """Validate state, readiness hash, model policy, breakers, and budget before Peer launch."""
    root = (repo_root or REPO_ROOT).resolve()
    valid_reserve = _require_finite_number(reserve_usd, "reserve_usd")
    if valid_reserve > 0 and (not reservation_id or not reservation_id.strip()):
        raise ValueError("reservation_id must be non-empty when reserve_usd > 0.")

    with _ledger_lock(ledger_path):
        return _check_dispatch_locked(
            ledger_path,
            readiness_path,
            packet_path,
            peer_model,
            root=root,
            policy_path=policy_path,
            reserve_usd=valid_reserve,
            reservation_id=reservation_id,
            now_utc=now_utc,
        )


def _reject_escalation_only_peer_dispatch(
    ledger_path: Path,
    ledger: dict[str, Any],
    peer_model: str,
) -> tuple[bool, dict[str, Any], int, str]:
    msg = (
        f"Model policy violation: {peer_model!r} is an escalation-only Peer model "
        "and is hard-disabled in this release."
    )
    _append_event(ledger, "DISPATCH_REJECTED", {"peer_model": peer_model, "reason": msg})
    save_ledger(ledger_path, ledger)
    return False, ledger, 2, msg


def _check_dispatch_locked(
    ledger_path: Path,
    readiness_path: Path,
    packet_path: Path,
    peer_model: str,
    *,
    root: Path,
    policy_path: Path | None,
    reserve_usd: float,
    reservation_id: str | None,
    now_utc: datetime | None,
) -> tuple[bool, dict[str, Any], int, str]:
    ledger = load_ledger(ledger_path)

    escalation_models, _ = load_escalation_only_peer_models(root, policy_path)
    if is_escalation_only_peer_model(peer_model, escalation_models):
        return _reject_escalation_only_peer_dispatch(ledger_path, ledger, peer_model)

    if ledger["state"] not in DISPATCH_ALLOWED_STATES:
        msg = f"Dispatch forbidden in state {ledger['state']!r}."
        _append_event(ledger, "DISPATCH_REJECTED", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if not readiness_path.is_file():
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Missing readiness.json at {readiness_path}."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    try:
        readiness = json.loads(readiness_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Invalid readiness.json: {exc}"
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if not isinstance(readiness, dict):
        ledger["state"] = "BLOCKED_BRIEF"
        msg = "readiness.json must be a JSON object."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if readiness.get("root_task_id") != ledger["root_task_id"]:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = (
            f"readiness root_task_id ({readiness.get('root_task_id')!r}) != "
            f"ledger root_task_id ({ledger['root_task_id']!r})."
        )
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if (
        readiness.get("task_id")
        and ledger.get("task_id")
        and readiness.get("task_id") != ledger.get("task_id")
    ):
        ledger["state"] = "BLOCKED_BRIEF"
        msg = (
            f"readiness task_id ({readiness.get('task_id')!r}) != "
            f"ledger task_id ({ledger['task_id']!r})."
        )
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if readiness.get("packet_version") != ledger["packet_version"]:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = (
            f"readiness packet_version ({readiness.get('packet_version')!r}) != "
            f"ledger packet_version ({ledger['packet_version']!r})."
        )
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    r_status = readiness.get("status")
    if r_status != "VALID":
        new_state = r_status if r_status in {"BLOCKED_BRIEF", "NEEDS_REPLAN"} else "BLOCKED_BRIEF"
        ledger["state"] = new_state
        msg = f"readiness status is {r_status!r}, expected 'VALID'."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if not packet_path.is_file():
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Task packet missing at {packet_path}."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    raw_packet = packet_path.read_bytes()
    if len(raw_packet) == 0 or not raw_packet.decode("utf-8", errors="replace").strip():
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Task packet at {packet_path} is empty."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    current_packet_sha = _sha256_bytes(raw_packet)
    if current_packet_sha != readiness.get("packet_sha256"):
        ledger["state"] = "BLOCKED_BRIEF"
        msg = (
            f"Stale readiness.json: packet SHA-256 mismatch "
            f"({current_packet_sha[:12]} != {str(readiness.get('packet_sha256'))[:12]})."
        )
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    base_sha = readiness.get("base_sha", "")
    if not is_hex_sha40(base_sha):
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Invalid readiness base_sha {base_sha!r}."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    ledger_base = str(ledger.get("base_sha", ""))
    if ledger_base and ledger_base != base_sha:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"readiness base_sha ({base_sha}) != ledger base_sha ({ledger_base})."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg
    if not ledger_base:
        ledger["base_sha"] = base_sha

    try:
        git_top = resolve_git_toplevel(root, timeout_sec=30.0)
        rev = run_managed_stage_cmd(
            "brief_generation",
            ["git", "-C", str(git_top), "rev-parse", "--verify", f"{base_sha}^{{commit}}"],
            ledger=ledger,
            timeout_override=30.0,
        )
    except (ValueError, TimeoutError, subprocess.TimeoutExpired) as exc:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Unable to verify base_sha {base_sha} in git: {exc}"
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if rev.returncode != 0:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = f"Base SHA {base_sha} does not resolve in git."
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    effective_policy = policy_path or (
        Path(str(readiness["policy_path"])) if readiness.get("policy_path") else None
    )
    excluded_prefixes, current_policy_sha, policy_err = _load_policy_state(
        root, effective_policy
    )
    if policy_err:
        ledger["state"] = "BLOCKED"
        _append_event(ledger, "MODEL_POLICY_BLOCKED", {"reason": policy_err})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, policy_err

    if readiness.get("policy_sha256") != current_policy_sha:
        ledger["state"] = "BLOCKED_BRIEF"
        msg = (
            f"Stale readiness.json: policy_sha256 mismatch "
            f"({readiness.get('policy_sha256')!r} != {current_policy_sha!r})."
        )
        _append_event(ledger, "DISPATCH_BLOCKED_BRIEF", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    eff_esc_models, eff_esc_err = load_escalation_only_peer_models(root, effective_policy)
    if eff_esc_err:
        ledger["state"] = "BLOCKED"
        _append_event(ledger, "MODEL_POLICY_BLOCKED", {"reason": eff_esc_err})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, eff_esc_err
    if is_escalation_only_peer_model(peer_model, eff_esc_models):
        return _reject_escalation_only_peer_dispatch(ledger_path, ledger, peer_model)

    eligible = readiness.get("eligible_peer_models", [])
    if (
        _is_model_excluded(peer_model, excluded_prefixes)
        or not isinstance(eligible, list)
        or peer_model not in eligible
    ):
        ledger["state"] = "BLOCKED"
        msg = (
            f"Model policy violation: {peer_model!r} is excluded or not in "
            f"eligible_peer_models={eligible!r}."
        )
        _append_event(ledger, "MODEL_POLICY_BLOCKED", {"peer_model": peer_model, "reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    breakers = ledger["circuit_breakers"]
    if int(ledger["total_candidates"]) >= int(breakers["max_total_candidates_per_root_task"]):
        ledger["state"] = "PAUSED_BUDGET"
        msg = "Circuit breaker: max_total_candidates_per_root_task reached."
        _append_event(ledger, "CIRCUIT_BREAKER_PAUSED", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    g4_in_flight = len(ledger.get("active_g4_reservations", {}))
    max_g4_root = int(breakers.get("max_g4_rounds_per_root_task", 6))
    if int(ledger.get("g4_rounds_total", 0)) + g4_in_flight >= max_g4_root:
        if g4_in_flight == 0:
            ledger["state"] = "PAUSED_BUDGET"
            msg = "Circuit breaker: max_g4_rounds_per_root_task reached."
            _append_event(ledger, "CIRCUIT_BREAKER_PAUSED", {"reason": msg})
            save_ledger(ledger_path, ledger)
        else:
            msg = "Circuit breaker: max_g4_rounds_per_root_task reached by in-flight G4."
        return False, ledger, 2, msg

    if int(ledger["candidates_in_packet"]) >= int(breakers["max_candidates_per_packet_version"]):
        ledger["state"] = "NEEDS_REPLAN"
        msg = "Circuit breaker: max_candidates_per_packet_version reached."
        _append_event(ledger, "CIRCUIT_BREAKER_REPLAN", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    max_g4_pkt = int(breakers.get("max_g4_rounds_per_packet_version", 3))
    if int(ledger.get("g4_rounds_in_packet", 0)) + g4_in_flight >= max_g4_pkt:
        if g4_in_flight == 0:
            ledger["state"] = "NEEDS_REPLAN"
            msg = "Circuit breaker: max_g4_rounds_per_packet_version reached."
            _append_event(ledger, "CIRCUIT_BREAKER_REPLAN", {"reason": msg})
            save_ledger(ledger_path, ledger)
        else:
            msg = "Circuit breaker: max_g4_rounds_per_packet_version reached by in-flight G4."
        return False, ledger, 2, msg

    if int(ledger["consecutive_failed_candidates"]) >= int(
        breakers["reassess_after_failed_candidates"]
    ):
        ledger["state"] = "NEEDS_REPLAN"
        msg = "Circuit breaker: reassess_after_failed_candidates reached."
        _append_event(ledger, "CIRCUIT_BREAKER_REPLAN", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    current_time = now_utc or _now_utc()
    created_at = datetime.fromisoformat(str(ledger["created_at_utc"]))
    elapsed_sec = (current_time - created_at).total_seconds()
    wall_limit = float(ledger["deadlines_sec"].get("root_task_wall_clock", 5400))
    if elapsed_sec > wall_limit:
        ledger["state"] = "PAUSED_BUDGET"
        msg = f"Root task wall-clock deadline exceeded ({elapsed_sec:.1f}s > {wall_limit:.1f}s)."
        _append_event(ledger, "WALL_CLOCK_EXCEEDED", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    _refresh_budget_warning(ledger)
    spent = float(ledger.get("spent_api_equiv_usd", 0.0))
    reservations = ledger.get("active_reservations", {})
    other_reserved = sum(
        float(v) for k, v in reservations.items() if k != reservation_id
    )
    projected_committed = round(spent + other_reserved + reserve_usd, 8)
    limit = float(ledger["budget_limit_usd"])
    if projected_committed > round(limit, 8):
        ledger["state"] = "PAUSED_BUDGET"
        msg = (
            f"Budget exceeded: committed ${spent + other_reserved:.4f} + "
            f"reserve ${reserve_usd:.4f} > limit ${limit:.4f}."
        )
        _append_event(ledger, "BUDGET_EXCEEDED", {"reason": msg})
        save_ledger(ledger_path, ledger)
        return False, ledger, 2, msg

    if reservation_id and reserve_usd > 0:
        ledger["active_reservations"][reservation_id] = float(reserve_usd)
        _refresh_budget_warning(ledger)

    ledger["state"] = "ACTIVE_PEER_G1"
    _append_event(ledger, "DISPATCH_APPROVED", {"peer_model": peer_model})
    save_ledger(ledger_path, ledger)
    return True, ledger, 0, "Dispatch approved."


def _apply_candidate_failure_breakers(ledger: dict[str, Any]) -> str:
    if ledger.get("state") == "ESCALATE_TO_HUMAN":
        return "ESCALATE_TO_HUMAN"
    breakers = ledger["circuit_breakers"]
    max_g4_root = int(breakers.get("max_g4_rounds_per_root_task", 6))
    max_g4_pkt = int(breakers.get("max_g4_rounds_per_packet_version", 3))
    if (
        int(ledger["total_candidates"]) >= int(breakers["max_total_candidates_per_root_task"])
        or int(ledger.get("g4_rounds_total", 0)) >= max_g4_root
    ):
        ledger["state"] = "PAUSED_BUDGET"
    elif (
        int(ledger["consecutive_failed_candidates"])
        >= int(breakers["reassess_after_failed_candidates"])
        or int(ledger["candidates_in_packet"]) >= int(breakers["max_candidates_per_packet_version"])
        or int(ledger.get("g4_rounds_in_packet", 0)) >= max_g4_pkt
    ):
        ledger["state"] = "NEEDS_REPLAN"
    else:
        ledger["state"] = "ACTIVE_PEER_G1"
    return str(ledger["state"])


def _extract_peer_signals(raw_output: str | None) -> list[str]:
    if not raw_output:
        return []
    stripped = raw_output.strip()
    if stripped.startswith("{"):
        try:
            payload = json.loads(stripped)
            if isinstance(payload, dict) and isinstance(payload.get("signal"), str):
                sig_val = payload["signal"].strip().upper()
                allowed_sigs = PEER_ESCALATION_SIGNALS | {
                    "CANDIDATE_READY",
                    "INFRA_STARTUP_ERROR",
                }
                if sig_val in allowed_sigs:
                    return [sig_val]
        except json.JSONDecodeError:
            pass

    found: list[str] = []
    for line in raw_output.splitlines():
        l_strip = line.strip()
        if l_strip.startswith("{"):
            try:
                payload = json.loads(l_strip)
                if isinstance(payload, dict) and isinstance(payload.get("signal"), str):
                    sig_val = payload["signal"].strip().upper()
                    if sig_val in (
                        PEER_ESCALATION_SIGNALS | {"CANDIDATE_READY", "INFRA_STARTUP_ERROR"}
                    ):
                        found.append(sig_val)
                        continue
            except json.JSONDecodeError:
                pass
        match = SIGNAL_HEADER_RE.match(line.lstrip())
        if match:
            found.append(match.group(1).upper())
    return found


def _extract_peer_signal(raw_output: str | None, *, has_candidate_sha: bool = False) -> str | None:
    signals = _extract_peer_signals(raw_output)
    if not signals:
        return None
    if has_candidate_sha:
        if "CANDIDATE_READY" in signals:
            return "CANDIDATE_READY"
        for sig in signals:
            if sig in PEER_ESCALATION_SIGNALS:
                return sig
    return signals[0]


def _normalize_owned_and_denied(
    readiness: dict[str, Any] | None,
    owned_paths: list[str] | None,
    denied_paths: list[str] | None,
) -> tuple[list[str], list[str]]:
    owned: list[str] = []
    if owned_paths is not None:
        owned = [_normalize_rel_path(p) for p in owned_paths]
    elif readiness and isinstance(readiness.get("owned_paths"), list):
        for item in readiness["owned_paths"]:
            if isinstance(item, dict) and item.get("path"):
                owned.append(_normalize_rel_path(str(item["path"])))
            elif isinstance(item, str):
                owned.append(_normalize_rel_path(item))

    denied: list[str] = []
    if denied_paths is not None:
        denied = [_normalize_rel_path(p) for p in denied_paths]
    elif readiness and isinstance(readiness.get("denied_paths"), list):
        denied = [_normalize_rel_path(str(p)) for p in readiness["denied_paths"]]
    return owned, denied


def _check_write_scope(
    changed_files: list[str],
    owned_paths: list[str],
    denied_paths: list[str],
) -> list[str]:
    violations: list[str] = []
    if not changed_files:
        violations.append("Candidate diff is empty (no files changed vs base_sha).")
        return violations
    owned_lower = {_normalize_rel_path(o).lower() for o in owned_paths}
    for rel in changed_files:
        norm = _normalize_rel_path(rel)
        path_err = _validate_rel_path(norm, is_owned=True)
        if path_err:
            violations.append(path_err)
            continue
        if any(_paths_overlap(norm, d) for d in denied_paths):
            violations.append(f"Changed file {norm!r} matches Denied Paths.")
            continue
        if norm.lower() not in owned_lower:
            violations.append(f"Changed file {norm!r} is outside Owned Paths.")
    return violations


def record_peer_outcome(
    ledger_path: Path,
    *,
    signal: str | None = None,
    raw_output: str | None = None,
    status: str | None = None,
    exit_code: int = 0,
    total_tokens: int | None = None,
    error_message: str = "",
    candidate_sha: str | None = None,
    readiness_path: Path | None = None,
    packet_path: Path | None = None,
    base_sha: str | None = None,
    owned_paths: list[str] | None = None,
    denied_paths: list[str] | None = None,
    repo_root: Path | None = None,
    signal_payload: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any], int]:
    """Classify and record Peer outcome, escalation, infra startup error, or candidate SHA."""
    root = (repo_root or REPO_ROOT).resolve()
    with _ledger_lock(ledger_path):
        return _record_peer_outcome_locked(
            ledger_path,
            signal=signal,
            raw_output=raw_output,
            status=status,
            exit_code=exit_code,
            total_tokens=total_tokens,
            error_message=error_message,
            candidate_sha=candidate_sha,
            readiness_path=readiness_path,
            packet_path=packet_path,
            base_sha=base_sha,
            owned_paths=owned_paths,
            denied_paths=denied_paths,
            root=root,
            signal_payload=signal_payload,
        )


def _record_peer_outcome_locked(
    ledger_path: Path,
    *,
    signal: str | None,
    raw_output: str | None,
    status: str | None,
    exit_code: int,
    total_tokens: int | None,
    error_message: str,
    candidate_sha: str | None,
    readiness_path: Path | None,
    packet_path: Path | None,
    base_sha: str | None,
    owned_paths: list[str] | None,
    denied_paths: list[str] | None,
    root: Path,
    signal_payload: dict[str, Any] | None,
) -> tuple[str, dict[str, Any], int]:
    ledger = load_ledger(ledger_path)
    if ledger["state"] == "ESCALATE_TO_HUMAN":
        return "ESCALATE_TO_HUMAN", ledger, 2
    if ledger["state"] != "ACTIVE_PEER_G1":
        raise ValueError(
            f"Cannot record Peer outcome while ledger is in state {ledger['state']!r} "
            f"(expected 'ACTIVE_PEER_G1')."
        )

    norm_status = str(status or "").strip().upper()
    explicit_sig = signal.strip().upper() if signal is not None else ""
    is_error_exit = norm_status == "ERROR" or (exit_code is not None and exit_code != 0)

    def _record_peer_failure(
        extra_detail: dict[str, Any] | None = None,
    ) -> tuple[str, dict[str, Any], int]:
        ledger["transient_retries_in_stage"] = 0
        ledger["candidate_sha"] = None
        ledger["total_candidates"] = int(ledger["total_candidates"]) + 1
        ledger["candidates_in_packet"] = int(ledger["candidates_in_packet"]) + 1
        ledger["failed_candidates_in_packet"] = (
            int(ledger.get("failed_candidates_in_packet", 0)) + 1
        )
        ledger["consecutive_failed_candidates"] = (
            int(ledger["consecutive_failed_candidates"]) + 1
        )
        new_state = _apply_candidate_failure_breakers(ledger)
        payload = {
            "candidate_sha": candidate_sha,
            "exit_code": exit_code,
            "total_tokens": total_tokens,
            "error_message": error_message or (raw_output or ""),
        }
        if extra_detail:
            payload.update(extra_detail)
        _append_event(ledger, "PEER_ROUND_FAILED", payload)
        save_ledger(ledger_path, ledger)
        return "PEER_ROUND_FAILED", ledger, (2 if new_state == "PAUSED_BUDGET" else 1)

    # Evaluate 0-token startup failure BEFORE scanning raw_output prose/stderr
    is_infra_zero_tok = (
        explicit_sig in {"", "INFRA_STARTUP_ERROR"}
        and is_error_exit
        and total_tokens == 0
    )
    if explicit_sig == "INFRA_STARTUP_ERROR" or is_infra_zero_tok:
        max_retries = int(
            ledger["circuit_breakers"]["max_transient_retries_per_provider_pass"]
        )
        retries = int(ledger.get("transient_retries_in_stage", 0))
        detail = {
            "classification": "INFRA_STARTUP_ERROR",
            "exit_code": exit_code,
            "total_tokens": total_tokens,
            "error_message": error_message or (raw_output or ""),
        }
        if retries < max_retries:
            ledger["transient_retries_in_stage"] = retries + 1
            ledger["state"] = "ACTIVE_PEER_G1"
            detail["retry_allowed"] = True
            _append_event(ledger, "INFRA_STARTUP_ERROR", detail)
            save_ledger(ledger_path, ledger)
            return "INFRA_STARTUP_ERROR", ledger, 0

        ledger["state"] = "BLOCKED_INFRA"
        detail["retry_allowed"] = False
        _append_event(ledger, "BLOCKED_INFRA", detail)
        save_ledger(ledger_path, ledger)
        return "INFRA_STARTUP_ERROR", ledger, 2

    # Non-zero-token or unknown-token CLI crashes without explicit signal fail immediately
    if signal is None and is_error_exit:
        return _record_peer_failure()

    has_cand = candidate_sha is not None
    detected_signal = explicit_sig or (
        _extract_peer_signal(raw_output, has_candidate_sha=has_cand) or ""
    )
    if not detected_signal and has_cand:
        detected_signal = "CANDIDATE_READY"

    if detected_signal in PEER_ESCALATION_SIGNALS:
        ledger["transient_retries_in_stage"] = 0
        ledger["state"] = "NEEDS_REPLAN"
        _append_event(
            ledger,
            detected_signal,
            {"payload": signal_payload or {"raw": raw_output or error_message}},
        )
        save_ledger(ledger_path, ledger)
        return detected_signal, ledger, 0

    if detected_signal == "CANDIDATE_READY" or candidate_sha is not None:
        if candidate_sha is None or not is_hex_sha40(candidate_sha) or is_error_exit:
            return _record_peer_failure({"reason": "Missing or invalid candidate_sha."})

        if readiness_path is None or not readiness_path.is_file():
            raise ValueError("CANDIDATE_READY requires a valid readiness.json path.")
        readiness = json.loads(readiness_path.read_text(encoding="utf-8"))
        if not isinstance(readiness, dict):
            raise ValueError("readiness.json must be a JSON object.")
        if readiness.get("status") != "VALID":
            raise ValueError(f"readiness status is {readiness.get('status')!r}, expected 'VALID'.")
        if readiness.get("root_task_id") != ledger["root_task_id"]:
            raise ValueError(
                f"readiness root_task_id ({readiness.get('root_task_id')!r}) != "
                f"ledger root_task_id ({ledger['root_task_id']!r})."
            )
        if (
            readiness.get("task_id")
            and ledger.get("task_id")
            and readiness.get("task_id") != ledger.get("task_id")
        ):
            raise ValueError(
                f"readiness task_id ({readiness.get('task_id')!r}) != "
                f"ledger task_id ({ledger['task_id']!r})."
            )
        if readiness.get("packet_version") != ledger["packet_version"]:
            raise ValueError(
                f"readiness packet_version ({readiness.get('packet_version')!r}) != "
                f"ledger packet_version ({ledger['packet_version']!r})."
            )

        r_base = str(readiness.get("base_sha", ""))
        if not is_hex_sha40(r_base):
            raise ValueError(f"Invalid base_sha in readiness.json: {r_base!r}.")
        if base_sha is not None and base_sha != r_base:
            raise ValueError(
                f"base_sha ({base_sha!r}) diverges from readiness base_sha ({r_base!r})."
            )
        if ledger.get("base_sha") and ledger["base_sha"] != r_base:
            raise ValueError(
                f"ledger base_sha ({ledger['base_sha']!r}) != readiness base_sha ({r_base!r})."
            )

        effective_pkt = packet_path or (
            Path(str(readiness["packet_path"])) if readiness.get("packet_path") else None
        )
        if effective_pkt is None or not effective_pkt.is_file():
            raise ValueError(f"Packet file missing for readiness verification: {effective_pkt}.")
        if _sha256_bytes(effective_pkt.read_bytes()) != readiness.get("packet_sha256"):
            ledger["state"] = "BLOCKED_BRIEF"
            _append_event(
                ledger,
                "CANDIDATE_BLOCKED_STALE_PACKET",
                {"packet_path": str(effective_pkt)},
            )
            save_ledger(ledger_path, ledger)
            return "BLOCKED_BRIEF", ledger, 2

        git_top = resolve_git_toplevel(root, timeout_sec=30.0)
        cand_valid = candidate_sha != r_base
        if cand_valid:
            cat = run_managed_stage_cmd(
                "peer_round",
                ["git", "-C", str(git_top), "cat-file", "-t", candidate_sha],
                ledger=ledger,
                timeout_override=30.0,
            )
            cand_valid = cat.returncode == 0 and cat.stdout.strip() == "commit"

        if not cand_valid:
            return _record_peer_failure({"reason": "Unreachable or non-distinct candidate_sha."})

        already_recorded = any(
            isinstance(ev, dict)
            and ev.get("kind") == "CANDIDATE_READY"
            and isinstance(ev.get("detail"), dict)
            and ev["detail"].get("candidate_sha") == candidate_sha
            for ev in ledger.get("events", [])
        )
        ledger["transient_retries_in_stage"] = 0
        if not already_recorded:
            ledger["total_candidates"] = int(ledger["total_candidates"]) + 1
            ledger["candidates_in_packet"] = int(ledger["candidates_in_packet"]) + 1

        diff_cmd = [
            "git",
            "-C",
            str(git_top),
            "-c",
            "core.quotepath=false",
            "diff",
            "--no-renames",
            "--name-only",
            f"{r_base}..{candidate_sha}",
        ]
        diff_proc = run_managed_stage_cmd(
            "peer_round",
            diff_cmd,
            ledger=ledger,
            timeout_override=30.0,
        )
        if diff_proc.returncode != 0:
            raise RuntimeError(f"git diff failed: {diff_proc.stderr.strip()}")
        changed_files = [ln.strip() for ln in diff_proc.stdout.splitlines() if ln.strip()]

        owned_list, denied_list = _normalize_owned_and_denied(readiness, owned_paths, denied_paths)
        scope_errors = _check_write_scope(changed_files, owned_list, denied_list)
        if scope_errors:
            ledger["candidate_sha"] = None
            ledger["failed_candidates_in_packet"] = (
                int(ledger.get("failed_candidates_in_packet", 0)) + 1
            )
            ledger["consecutive_failed_candidates"] = (
                int(ledger["consecutive_failed_candidates"]) + 1
            )
            new_state = _apply_candidate_failure_breakers(ledger)
            _append_event(
                ledger,
                "SCOPE_VIOLATION",
                {
                    "rejected_candidate_sha": candidate_sha,
                    "changed_files": changed_files,
                    "violations": scope_errors,
                },
            )
            save_ledger(ledger_path, ledger)
            return "SCOPE_VIOLATION", ledger, (2 if new_state == "PAUSED_BUDGET" else 1)

        ledger["candidate_sha"] = candidate_sha
        ledger["state"] = "VERIFY_FROZEN_G3"
        _append_event(
            ledger,
            "CANDIDATE_READY",
            {"candidate_sha": candidate_sha, "changed_files": changed_files},
        )
        save_ledger(ledger_path, ledger)
        return "CANDIDATE_READY", ledger, 0

    if is_error_exit:
        return _record_peer_failure()

    raise ValueError(
        f"Unable to classify Peer outcome (signal={signal!r}, status={status!r}, "
        f"exit_code={exit_code}, total_tokens={total_tokens})."
    )


def record_gate_outcome(
    ledger_path: Path,
    *,
    gate: str,
    outcome: str,
    candidate_sha: str | None = None,
    details: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], int]:
    """Record G3/G4/G5 gate verdict strictly from its matching active state."""
    norm_gate = gate.strip().upper()
    norm_outcome = outcome.strip().upper()
    expected_state = {
        "G3": "VERIFY_FROZEN_G3",
        "G4": "REVIEW_FROZEN_G4",
        "G5": "READY_FOR_ACCEPTANCE",
    }.get(norm_gate)
    if expected_state is None:
        raise ValueError(f"Unsupported gate {gate!r}; expected G3, G4, or G5.")

    with _ledger_lock(ledger_path):
        ledger = load_ledger(ledger_path)
        if ledger["state"] in {"ESCALATE_TO_HUMAN", "PAUSED_USAGE_SEMANTICS_MISMATCH"}:
            return ledger, 2
        if (
            norm_gate == "G4"
            and norm_outcome == "PASSED"
            and ledger["state"] == "READY_FOR_ACCEPTANCE"
            and is_hex_sha40(candidate_sha)
            and ledger.get("candidate_sha") == candidate_sha
        ):
            return ledger, 0
        if (
            norm_gate == "G5"
            and norm_outcome == "VERIFIED"
            and ledger["state"] == "VERIFIED"
            and is_hex_sha40(candidate_sha)
            and ledger.get("candidate_sha") == candidate_sha
        ):
            return ledger, 0
        if ledger["state"] != expected_state:
            return ledger, 2

        expected_sha = ledger.get("candidate_sha")
        if (
            not is_hex_sha40(candidate_sha)
            or not is_hex_sha40(expected_sha)
            or candidate_sha != expected_sha
        ):
            return ledger, 2

        ledger["transient_retries_in_stage"] = 0

        if norm_gate in {"G3", "G4"} and norm_outcome in {"FAILED", "CHANGES_REQUESTED"}:
            if norm_gate == "G4":
                ledger["g4_rounds_total"] = int(ledger.get("g4_rounds_total", 0)) + 1
                ledger["g4_rounds_in_packet"] = int(ledger.get("g4_rounds_in_packet", 0)) + 1
                ledger["last_g4_candidate_sha"] = candidate_sha
                ledger["last_g4_status"] = norm_outcome
            ledger["candidate_sha"] = None
            ledger["failed_candidates_in_packet"] = (
                int(ledger.get("failed_candidates_in_packet", 0)) + 1
            )
            ledger["consecutive_failed_candidates"] = (
                int(ledger["consecutive_failed_candidates"]) + 1
            )
            new_state = _apply_candidate_failure_breakers(ledger)
            _append_event(
                ledger,
                f"{norm_gate}_{norm_outcome}",
                {"candidate_sha": candidate_sha, "details": details or {}},
            )
            save_ledger(ledger_path, ledger)
            return ledger, (2 if new_state == "PAUSED_BUDGET" else 1)

        if norm_gate == "G3":
            if norm_outcome in {"PASSED", "VERIFIED"}:
                ledger["state"] = "REVIEW_FROZEN_G4"
                _append_event(ledger, "G3_PASSED", {"candidate_sha": candidate_sha})
                save_ledger(ledger_path, ledger)
                return ledger, 0
            if norm_outcome == "BLOCKED":
                ledger["state"] = "BLOCKED"
                _append_event(ledger, "G3_BLOCKED", {"details": details or {}})
                save_ledger(ledger_path, ledger)
                return ledger, 2

        if norm_gate == "G4":
            if norm_outcome in {"BLOCKED_AUTH", "BLOCKED_INFRA", "BLOCKED"}:
                ledger["last_g4_candidate_sha"] = candidate_sha
                ledger["last_g4_status"] = norm_outcome
                ledger["state"] = norm_outcome
                _append_event(ledger, f"G4_{norm_outcome}", {"details": details or {}})
                save_ledger(ledger_path, ledger)
                return ledger, 2
            if norm_outcome == "PASSED":
                ledger["g4_rounds_total"] = int(ledger.get("g4_rounds_total", 0)) + 1
                ledger["g4_rounds_in_packet"] = int(ledger.get("g4_rounds_in_packet", 0)) + 1
                ledger["last_g4_candidate_sha"] = candidate_sha
                ledger["last_g4_status"] = "PASSED"
                ledger["state"] = "READY_FOR_ACCEPTANCE"
                _append_event(ledger, "G4_PASSED", {"candidate_sha": candidate_sha})
                save_ledger(ledger_path, ledger)
                return ledger, 0

        if norm_gate == "G5":
            if norm_outcome == "VERIFIED":
                ledger["consecutive_failed_candidates"] = 0
                ledger["state"] = "VERIFIED"
                _append_event(ledger, "G5_VERIFIED", {"candidate_sha": candidate_sha})
                save_ledger(ledger_path, ledger)
                return ledger, 0
            if norm_outcome == "FAILED":
                ledger["candidate_sha"] = None
                ledger["failed_candidates_in_packet"] = (
                    int(ledger.get("failed_candidates_in_packet", 0)) + 1
                )
                ledger["consecutive_failed_candidates"] = (
                    int(ledger["consecutive_failed_candidates"]) + 1
                )
                new_state = _apply_candidate_failure_breakers(ledger)
                _append_event(ledger, "G5_FAILED", {"details": details or {}})
                save_ledger(ledger_path, ledger)
                return ledger, (2 if new_state == "PAUSED_BUDGET" else 1)
            if norm_outcome == "BLOCKED":
                ledger["state"] = "BLOCKED"
                _append_event(ledger, "G5_BLOCKED", {"details": details or {}})
                save_ledger(ledger_path, ledger)
                return ledger, 2

    raise ValueError(f"Unsupported gate/outcome combination: gate={gate!r}, outcome={outcome!r}")


def _peek_ledger_root_task_id(ledger_path: Path) -> str | None:
    raw = _read_optional_json_dict(ledger_path)
    if isinstance(raw, dict):
        rt = raw.get("root_task_id")
        if isinstance(rt, str) and rt.strip():
            return rt.strip()
    return None


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip())
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _safe_nonneg_int(val: Any) -> int:
    return int(val) if is_strict_int(val) and val > 0 else 0


def scan_raw_usage_anomalies(raw_text: str, *, reject_positive: bool) -> bool:
    """Detect malformed token values (and optionally >0 counts) across JSONL usage dicts."""
    usage_keys = (
        "input_tokens",
        "cache_read_tokens",
        "cached_input_tokens",
        "output_tokens",
        "thinking_tokens",
        "total_tokens",
    )
    for line in raw_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        res = ev.get("result") if isinstance(ev.get("result"), dict) else None
        usage = (
            res.get("usage")
            if (res and isinstance(res.get("usage"), dict))
            else ev.get("usage")
        )
        if not isinstance(usage, dict):
            continue
        for key in usage_keys:
            if key not in usage:
                continue
            val = usage[key]
            if reject_positive:
                if not is_strict_int(val) or val != 0:
                    return True
            elif val is not None and (not is_strict_int(val) or val < 0):
                return True
    return False


def raw_log_has_malformed_usage(raw_path: Path) -> bool:
    """Return True if raw JSONL contains non-None non-int or negative token values."""
    if not raw_path.is_file():
        return False
    return scan_raw_usage_anomalies(
        raw_path.read_text(encoding="utf-8", errors="replace"),
        reject_positive=False,
    )


def extract_codex_usage_deltas(raw_path: Path) -> list[tuple[int, int, int]]:
    """Extract per-turn (uncached_in, cache_read, output_tokens) deltas from Codex JSONL."""
    if not raw_path.is_file():
        return []
    deltas: list[tuple[int, int, int]] = []
    for line in raw_path.read_text(encoding="utf-8", errors="replace").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict) or ev.get("type") != "turn.completed":
            continue
        usage = ev.get("usage")
        if not isinstance(usage, dict):
            continue
        raw_in = _safe_nonneg_int(usage.get("input_tokens"))
        cache_in = max(
            _safe_nonneg_int(usage.get("cached_input_tokens")),
            _safe_nonneg_int(usage.get("cache_read_tokens")),
        )
        uncached_in = max(0, raw_in - cache_in)
        out_tok = _safe_nonneg_int(usage.get("output_tokens"))
        if uncached_in or cache_in or out_tok:
            deltas.append((uncached_in, cache_in, out_tok))
    return deltas


def extract_agy_cumulative_usage_v2(
    raw_path: Path,
) -> tuple[str | None, str | None, int, int, int, int, int | None]:
    """Extract (conversation_id, model, input_tokens, cache_read, output_tokens, thinking_tokens, total_tokens) from AGY."""
    if not raw_path.is_file():
        return None, None, 0, 0, 0, 0, None
    conv_id: str | None = None
    model_name: str | None = None
    max_in = 0
    max_cache = 0
    max_out = 0
    max_think = 0
    res_total: int | None = None
    same_max_event_total: int | None = None
    mismatched_event_total: int | None = None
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
        if isinstance(ev.get("conversation_id"), str) and ev["conversation_id"].strip():
            conv_id = ev["conversation_id"].strip()
        if isinstance(ev.get("model"), str) and ev["model"].strip():
            model_name = ev["model"].strip()
        init_obj = ev.get("init") if isinstance(ev.get("init"), dict) else None
        if init_obj:
            if isinstance(init_obj.get("conversation_id"), str) and init_obj["conversation_id"].strip():
                conv_id = init_obj["conversation_id"].strip()
            if isinstance(init_obj.get("model"), str) and init_obj["model"].strip():
                model_name = init_obj["model"].strip()
        res = ev.get("result") if isinstance(ev.get("result"), dict) else None
        if res:
            if isinstance(res.get("conversation_id"), str) and res["conversation_id"].strip():
                conv_id = res["conversation_id"].strip()
            if isinstance(res.get("model"), str) and res["model"].strip():
                model_name = res["model"].strip()
        usage = (
            res.get("usage")
            if (res and isinstance(res.get("usage"), dict))
            else ev.get("usage")
        )
        if not isinstance(usage, dict):
            continue
        ev_in = _safe_nonneg_int(usage.get("input_tokens"))
        ev_cache = max(
            _safe_nonneg_int(usage.get("cache_read_tokens")),
            _safe_nonneg_int(usage.get("cached_input_tokens")),
        )
        ev_out = _safe_nonneg_int(usage.get("output_tokens"))
        ev_think = _safe_nonneg_int(usage.get("thinking_tokens"))
        ev_total = (
            _safe_nonneg_int(usage.get("total_tokens"))
            if "total_tokens" in usage and is_strict_int(usage.get("total_tokens"))
            else None
        )
        if ev_total is not None and (ev_in > 0 or ev_out > 0) and ev_in + ev_out != ev_total:
            mismatched_event_total = ev_total
        max_in = max(max_in, ev_in)
        max_cache = max(max_cache, ev_cache)
        max_out = max(max_out, ev_out)
        max_think = max(max_think, ev_think)
        if ev_in == max_in and ev_out == max_out and ev_total is not None:
            same_max_event_total = ev_total
        if res and isinstance(res.get("usage"), dict) and ev_total is not None:
            res_total = ev_total
    eff_total = (
        res_total
        if res_total is not None
        else (
            mismatched_event_total
            if mismatched_event_total is not None
            else same_max_event_total
        )
    )
    return conv_id, model_name, max_in, max_cache, max_out, max_think, eff_total


def extract_agy_cumulative_usage(
    raw_path: Path,
) -> tuple[str | None, str | None, int, int, int]:
    """Extract (conversation_id, model, input_tokens, cache_read, output_tokens) from AGY."""
    conv_id, model_name, max_in, max_cache, max_out, _, _ = extract_agy_cumulative_usage_v2(
        raw_path
    )
    return conv_id, model_name, max_in, max_cache, max_out


def _extract_raw_log_tag(raw_path: Path, pass_name: str) -> str:
    prefix = f"{pass_name}."
    suffix = ".raw.jsonl"
    name = raw_path.name
    if name.startswith(prefix) and name.endswith(suffix) and len(name) > len(prefix) + len(suffix):
        return name[len(prefix) : -len(suffix)]
    return ""


def _first_priceable_model_name(candidates: list[str | None]) -> str | None:
    seen: set[str] = set()
    for cand in candidates:
        if not isinstance(cand, str) or not cand or cand in seen:
            continue
        seen.add(cand)
        try:
            _resolve_pricing(cand)
            return cand
        except ValueError:
            continue
    return None


def _stderr_raw_write_errors(attempt_dir: Path) -> list[str]:
    """Detect watchdog raw_log_write_failed markers or unreadable pass stderr logs."""
    if not attempt_dir.is_dir():
        return []
    errors: list[str] = []
    for stderr_path in sorted(attempt_dir.glob("pass*.stderr.log")):
        try:
            text = stderr_path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            errors.append(
                f"Unbillable raw_log_write_failed check failed reading {stderr_path.name}: {exc}"
            )
            continue
        for line in text.splitlines():
            if "[codex_room_review]" in line and "raw_log_write_failed" in line:
                errors.append(
                    f"Unbillable raw_log_write_failed marker in {stderr_path.name}."
                )
                break
    return errors


def _attempt_unbillable_raw_errors(attempt_dir: Path) -> list[str]:
    """Return unbillable raw usage or stderr raw_log_write_failed errors for an attempt."""
    if not attempt_dir.is_dir():
        return []
    errors: list[str] = []
    for raw_path in sorted(attempt_dir.glob("pass*.raw.jsonl")):
        if raw_log_has_malformed_usage(raw_path):
            errors.append(f"Unbillable malformed token usage in {raw_path.name}.")
    errors.extend(_stderr_raw_write_errors(attempt_dir))
    return errors


def _reconcile_raw_logs_for_reclaim(
    attempt_dir: Path,
    ledger: dict[str, Any] | None,
    *,
    repo_root: Path | None = None,
    malformed_errors_out: list[str] | None = None,
) -> bool:
    """Idempotently bill unbilled ``pass{1,2}*.raw.jsonl`` files into ``ledger``."""
    if not attempt_dir.is_dir():
        return False
    if malformed_errors_out is not None:
        malformed_errors_out.extend(_attempt_unbillable_raw_errors(attempt_dir))
    if ledger is None:
        return False
    norm_out = _norm_attempt_dir(attempt_dir)
    policy_fallbacks = _read_policy_section_dict(
        lambda d: (d.get("roles") or {}).get("independent_reviewer_fallbacks")
        if isinstance(d.get("roles"), dict)
        else None,
        repo_root=repo_root,
    )
    qualified_routes = (
        [str(r) for r in (policy_fallbacks.get("qualified_routes") or []) if isinstance(r, str)]
        if isinstance(policy_fallbacks, dict)
        else []
    )
    fallback_default = qualified_routes[0] if qualified_routes else "claude-opus-5-5-medium"
    usage_before = json.dumps(ledger.get("usage_by_conversation", {}), sort_keys=True)
    for pass_name in ("pass1", "pass2"):
        prov = _read_optional_json_dict(attempt_dir / f"{pass_name}.provenance.json")
        prov_model = (
            str(prov.get("model"))
            if isinstance(prov, dict) and isinstance(prov.get("model"), str)
            else None
        )
        prov_backend = (
            str(prov.get("backend")).strip().lower()
            if isinstance(prov, dict) and isinstance(prov.get("backend"), str)
            else None
        )
        codex_prov_model = (
            prov_model
            if prov_model
            and (
                prov_backend == "codex"
                or prov_model == "gpt-6.2-sol"
                or prov_model.lower().startswith("gpt-")
            )
            else None
        )
        for raw_path in sorted(attempt_dir.glob(f"{pass_name}*.raw.jsonl")):
            raw_log_key = f"{norm_out}:{raw_path.name}"
            codex_deltas = extract_codex_usage_deltas(raw_path)
            if codex_deltas:
                priced = _first_priceable_model_name([codex_prov_model, "gpt-6.2-sol"])
                if priced is None:
                    continue
                apply_usage_to_ledger_dict(
                    ledger,
                    model=priced,
                    input_tokens=sum(d[0] for d in codex_deltas),
                    output_tokens=sum(d[2] for d in codex_deltas),
                    thinking_tokens=0,
                    cache_read_tokens=sum(d[1] for d in codex_deltas),
                    conversation_id=f"codex_raw:{raw_log_key}",
                    counter_mode="cumulative",
                    source_format="normalized_v1",
                    attempt_raw_log_key=raw_log_key,
                )
                continue
            conv_id, ev_model, a_in, a_cache, a_out, a_think, a_total = (
                extract_agy_cumulative_usage_v2(raw_path)
            )
            if not (a_in or a_cache or a_out or a_think):
                continue
            try:
                normalize_usage_counters(
                    input_tokens=a_in,
                    output_tokens=a_out,
                    thinking_tokens=a_think,
                    cache_read_tokens=a_cache,
                    source_format="agy_stream_json_v1",
                    total_tokens=a_total,
                )
            except ValueError as exc:
                if malformed_errors_out is not None:
                    malformed_errors_out.append(
                        f"Unbillable malformed token usage in {raw_path.name}: {exc}"
                    )
                continue
            tag = _extract_raw_log_tag(raw_path, pass_name)
            tag_model: str | None = None
            if tag.startswith("agy-"):
                for prefix in DEFAULT_PRICING_PER_1M:
                    if prefix in tag:
                        tag_model = prefix + "medium"
                        break
            priced_agy = _first_priceable_model_name(
                [ev_model, prov_model, tag_model, fallback_default]
            )
            if priced_agy is None:
                continue
            apply_usage_to_ledger_dict(
                ledger,
                model=priced_agy,
                input_tokens=a_in,
                output_tokens=a_out,
                thinking_tokens=a_think,
                cache_read_tokens=a_cache,
                conversation_id=conv_id or f"agy_raw:{raw_log_key}",
                counter_mode="cumulative",
                source_format="agy_stream_json_v1",
                total_tokens=a_total,
                provider_session_id=conv_id,
                attempt_raw_log_key=raw_log_key,
            )
    usage_after = json.dumps(ledger.get("usage_by_conversation", {}), sort_keys=True)
    return usage_after != usage_before


def _load_review_schema(repo_root: Path | None = None) -> dict[str, Any] | None:
    for root_cand in (repo_root, REPO_ROOT):
        if root_cand is None:
            continue
        schema_file = (
            root_cand / "harness" / "codex-room" / "schemas" / "review-output.schema.json"
        )
        if schema_file.is_file():
            try:
                loaded = json.loads(schema_file.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    return loaded
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                pass
    return None


def _consolidate_partial_passes_for_reclaim(
    attempt_dir: Path,
    expected_sha: str | None,
    *,
    repo_root: Path | None = None,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], list[str], list[str], str | None]:
    """Inspect pass1/pass2 JSONs in an interrupted attempt, quarantine corrupt files, merge findings."""
    schema = _load_review_schema(repo_root)
    pass_lenses = {
        "pass1": "correctness_and_tests",
        "pass2": "security_and_invariants",
    }
    severity_rank = {"critical": 4, "high": 3, "medium": 2, "low": 1, "info": 0}
    blocking_sevs = {"critical", "high", "medium"}
    valid_passes: dict[str, dict[str, Any]] = {}
    merge_sources: list[tuple[str, dict[str, Any]]] = []
    sha_mismatch_err: str | None = None

    for pass_name, expected_lens in pass_lenses.items():
        candidate_files: list[tuple[Path, bool]] = []
        primary_path = attempt_dir / f"{pass_name}.json"
        if primary_path.is_file():
            candidate_files.append((primary_path, True))
        for arc_path in sorted(attempt_dir.glob(f"{pass_name}.*.json")):
            if arc_path.name.endswith((".provenance.json", ".corrupt.json")):
                continue
            if arc_path.is_file():
                candidate_files.append((arc_path, False))

        for p_path, is_primary in candidate_files:
            corrupt_name = (
                f"{pass_name}.corrupt.json" if is_primary else f"{p_path.stem}.corrupt.json"
            )
            try:
                obj = json.loads(p_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                p_path.replace(attempt_dir / corrupt_name)
                continue
            if not isinstance(obj, dict):
                p_path.replace(attempt_dir / corrupt_name)
                continue

            rev_sha = str(obj.get("revision_sha", "")).strip()
            if expected_sha and rev_sha and rev_sha != expected_sha:
                sha_mismatch_err = (
                    f"{p_path.name} revision_sha mismatch ({rev_sha!r} != {expected_sha!r})"
                )
                continue

            invalid_payload = False
            if expected_sha and rev_sha != expected_sha:
                invalid_payload = True
            if obj.get("lens") != expected_lens:
                invalid_payload = True
            if schema is not None and validate_instance_against_schema(obj, schema):
                invalid_payload = True
            if invalid_payload:
                p_path.replace(attempt_dir / corrupt_name)
                continue
            if is_primary:
                valid_passes[pass_name] = obj
            merge_sources.append((pass_name, obj))

    merged_by_key: dict[tuple[str, int, str, str], dict[str, Any]] = {}
    test_issues: list[str] = []
    unverified: list[str] = []
    seen_tqi: set[str] = set()
    seen_unv: set[str] = set()
    for pass_label, payload in merge_sources:
        for tqi in payload.get("test_quality_issues") or []:
            clean = str(tqi).strip()
            if clean and clean not in seen_tqi:
                seen_tqi.add(clean)
                test_issues.append(clean)
        for unv in payload.get("unverified_areas") or []:
            clean = str(unv).strip()
            if clean and clean not in seen_unv:
                seen_unv.add(clean)
                unverified.append(clean)
        raw_findings = payload.get("findings")
        if not isinstance(raw_findings, list):
            continue
        for raw_f in raw_findings:
            if not isinstance(raw_f, dict):
                continue
            sev = str(raw_f.get("severity", "")).lower()
            if sev not in severity_rank:
                continue
            line_raw = raw_f.get("line_start", 0)
            line_start = int(line_raw) if is_strict_int(line_raw) else 0
            line_end = int(raw_f.get("line_end")) if is_strict_int(raw_f.get("line_end")) else 0
            norm_title = re.sub(r"\s+", " ", str(raw_f.get("title", "")).strip().lower())
            key = (
                str(raw_f.get("file", "")).replace("\\", "/").strip(),
                line_start,
                str(raw_f.get("category", "")).strip().lower(),
                norm_title,
            )
            is_blocking = sev in blocking_sevs
            if key not in merged_by_key:
                merged_by_key[key] = {
                    "id": raw_f.get("id", ""),
                    "severity": sev,
                    "blocking": is_blocking,
                    "status": "OPEN",
                    "detected_by": [pass_label],
                    "source_ids": [raw_f.get("id", "")],
                    "category": raw_f.get("category", ""),
                    "file": str(raw_f.get("file", "")).replace("\\", "/"),
                    "line_start": line_start,
                    "line_end": line_end,
                    "title": raw_f.get("title", ""),
                    "behavior_affected": raw_f.get("behavior_affected", ""),
                    "trigger_condition": raw_f.get("trigger_condition", ""),
                    "evidence": raw_f.get("evidence", ""),
                    "verification_method": raw_f.get("verification_method", ""),
                    "plan_ref": raw_f.get("plan_ref", ""),
                }
            else:
                existing = merged_by_key[key]
                if pass_label not in existing["detected_by"]:
                    existing["detected_by"].append(pass_label)
                fid = raw_f.get("id", "")
                if fid and fid not in existing["source_ids"]:
                    existing["source_ids"].append(fid)
                if severity_rank.get(sev, 0) > severity_rank.get(existing["severity"], 0):
                    existing["severity"] = sev
                    existing["blocking"] = sev in blocking_sevs
                existing["line_end"] = max(existing["line_end"], line_end)
                ev = str(raw_f.get("evidence", "")).strip()
                if ev and ev not in existing["evidence"]:
                    existing["evidence"] = f"{existing['evidence']}\n[{pass_label}] {ev}".strip()

    findings_list = sorted(
        merged_by_key.values(),
        key=lambda f: (-severity_rank.get(f["severity"], 0), f["file"], f["line_start"]),
    )
    return valid_passes, findings_list, test_issues, unverified, sha_mismatch_err


def _materialize_tracker_legacy_counts(tracker: dict[str, Any]) -> None:
    """Snapshot unmaterialized legacy round and packet counts before native mutations."""
    imp_rounds = _extract_legacy_rounds_by_source(tracker)
    if imp_rounds:
        tracker["imported_legacy_rounds"] = imp_rounds
    imp_packets = _extract_legacy_nested_by_source(
        tracker,
        imported_key="imported_legacy_packets",
        counts_key="packet_rounds",
        keyed_fn=_native_tracker_packet_round_dirs,
    )
    if imp_packets:
        tracker["imported_legacy_packets"] = imp_packets


def _cleanup_active_reviewer_children(out_dir: Path | None) -> bool:
    """Verify/terminate active reviewer subprocesses recorded in `.active-pass-*.pid.json`."""
    if out_dir is None or not out_dir.is_dir():
        return True
    for pid_file in sorted(out_dir.glob(".active-pass-*.pid.json")):
        pid_data = _read_optional_json_dict(pid_file)
        if not isinstance(pid_data, dict):
            return False
        raw_c_pid = pid_data.get("pid")
        child_pid = int(raw_c_pid) if is_strict_int(raw_c_pid) and raw_c_pid > 0 else None
        if child_pid is None:
            return False
        raw_c_ct = pid_data.get("process_create_time")
        child_ct = int(raw_c_ct) if is_strict_int(raw_c_ct) else None
        c_alive, c_actual_ct = get_process_identity(child_pid)
        c_dead_or_reused = (not c_alive) or (
            child_ct is not None and c_actual_ct is not None and c_actual_ct != child_ct
        )
        if not c_dead_or_reused and not terminate_matching_process_tree(child_pid, child_ct):
            return False
        pid_file.unlink(missing_ok=True)
    return True


def _recompute_tracker_rounds(tracker: dict[str, Any]) -> None:
    imp_rounds = _extract_legacy_rounds_by_source(tracker)
    tracker["completed_rounds"] = len(_native_tracker_round_dirs(tracker)) + sum(
        imp_rounds.values()
    )
    imp_packets = _extract_legacy_nested_by_source(
        tracker,
        imported_key="imported_legacy_packets",
        counts_key="packet_rounds",
        keyed_fn=_native_tracker_packet_round_dirs,
    )
    all_epochs: set[str] = set()
    for ep_k in (tracker.get("packet_rounds") or {}):
        all_epochs.add(str(ep_k))
    for sec in ("completed_attempts", "attempts"):
        for ent in (tracker.get(sec) or {}).values():
            if isinstance(ent, dict) and isinstance(ent.get("packet_epoch"), str):
                all_epochs.add(ent["packet_epoch"])
    for sub in imp_packets.values():
        all_epochs.update(sub.keys())
    tracker["packet_rounds"] = {
        ep: len(_native_tracker_packet_round_dirs(tracker, ep))
        + sum(sub.get(ep, 0) for sub in imp_packets.values())
        for ep in sorted(all_epochs)
    }


def _append_unique_stage_c_dir(
    stage_c_dirs_by_sha: dict[str, list[Path]],
    sha: str,
    out_dir: Path,
) -> None:
    """Append ``out_dir`` to ``stage_c_dirs_by_sha[sha]`` once per canonical path."""
    bucket = stage_c_dirs_by_sha.setdefault(sha, [])
    norm_out = _norm_attempt_dir(out_dir)
    if all(_norm_attempt_dir(p) != norm_out for p in bucket):
        bucket.append(out_dir)


def _is_sha_superseded_or_active(
    sha: str,
    *,
    attempt_roots: list[Path],
    trackers_by_path: dict[Path, dict[str, Any]],
    ledger: dict[str, Any] | None,
) -> bool:
    """Return True if ``sha`` has a terminal non-BLOCKED_INFRA outcome or active reservation."""
    terminal_statuses = {"PASSED", "CHANGES_REQUESTED", "BLOCKED"}
    if ledger is not None:
        for meta in (ledger.get("active_g4_reservations") or {}).values():
            if isinstance(meta, dict) and str(meta.get("candidate_sha") or "").strip() == sha:
                return True
        if (
            str(ledger.get("last_g4_candidate_sha") or "").strip() == sha
            and str(ledger.get("last_g4_status") or "").strip() in terminal_statuses
        ):
            return True
        if (
            str(ledger.get("candidate_sha") or "").strip() == sha
            and str(ledger.get("state") or "").strip()
            in {"READY_FOR_ACCEPTANCE", "VERIFIED", "BLOCKED"}
        ):
            return True

    for t_d in trackers_by_path.values():
        for meta in (t_d.get("in_flight") or {}).values():
            if isinstance(meta, dict) and str(meta.get("candidate_sha") or "").strip() == sha:
                return True
        for sec in ("completed_attempts", "attempts"):
            for entry in (t_d.get(sec) or {}).values():
                if not isinstance(entry, dict):
                    continue
                if str(entry.get("candidate_sha") or "").strip() != sha:
                    continue
                st = str(entry.get("status") or "").strip()
                if st in terminal_statuses or st == "IN_PROGRESS":
                    return True

    union = collect_g4_attempt_union(attempt_roots, None, candidate_sha=sha)
    for st in union.get("sha_statuses", {}).values():
        if st in terminal_statuses or st == "IN_PROGRESS":
            return True
    return False


def _apply_stage_a_pre_dispatch_mutation(
    *,
    res_id: str | None,
    r_sha: str,
    reclaim_reason: str,
    pid: int | None,
    pkt_epoch: Any,
    norm_r_out: str,
    out_dir: Path | None,
    now_iso: str,
    owner_t: dict[str, Any] | None,
    owner_t_path: Path | None,
    ledger: dict[str, Any] | None,
    mutated_trackers: set[Path],
    pending_reclaimed_markers: list[tuple[Path, dict[str, Any]]],
    mutated_ledger_box: list[bool],
    include_reason_in_marker: bool = False,
) -> dict[str, Any]:
    """Shared Stage A pre-dispatch reservation refund and marker staging (Spec 3.8)."""
    t_already_reclaimed = (
        owner_t is not None
        and res_id is not None
        and (owner_t.get("attempts") or {}).get(res_id, {}).get("status")
        == "RECLAIMED_PRE_DISPATCH"
    )
    popped_t = None
    if owner_t is not None and res_id:
        popped_t = (owner_t.get("in_flight") or {}).pop(res_id, None)
        if popped_t is not None and owner_t_path is not None:
            mutated_trackers.add(owner_t_path)
    popped_l = None
    if ledger is not None and res_id:
        popped_l = (ledger.get("active_g4_reservations") or {}).pop(res_id, None)
        if popped_l is not None:
            mutated_ledger_box[0] = True

    if out_dir is not None and out_dir.exists() and not (out_dir / ".reclaimed.json").is_file():
        marker_payload: dict[str, Any] = {
            "stage": "PRE_DISPATCH",
            "reclaimed_at_utc": now_iso,
            "reservation_id": res_id,
        }
        if include_reason_in_marker:
            marker_payload["reason"] = reclaim_reason
        pending_reclaimed_markers.append((out_dir / ".reclaimed.json", marker_payload))

    refund_t = (popped_t is not None) and not t_already_reclaimed
    if owner_t is not None and owner_t_path is not None:
        _materialize_tracker_legacy_counts(owner_t)
        if res_id and not t_already_reclaimed:
            att_ent: dict[str, Any] = {
                "candidate_sha": r_sha,
                "status": "RECLAIMED_PRE_DISPATCH",
                "out_dir": norm_r_out,
                "completed_at_utc": now_iso,
            }
            if pkt_epoch is not None:
                att_ent["packet_epoch"] = pkt_epoch
            owner_t.setdefault("attempts", {})[res_id] = att_ent
            mutated_trackers.add(owner_t_path)
        if norm_r_out:
            prev_comp = (owner_t.get("completed_attempts") or {}).get(norm_r_out)
            if isinstance(prev_comp, dict) and prev_comp.get("status") == "IN_PROGRESS":
                owner_t["completed_attempts"].pop(norm_r_out, None)
                mutated_trackers.add(owner_t_path)
        if refund_t and r_sha:
            sha_map = owner_t.setdefault("sha_invocations", {})
            sha_map[r_sha] = max(0, int(sha_map.get(r_sha, 0)) - 1)
            mutated_trackers.add(owner_t_path)

    if ledger is not None and popped_l is not None:
        if r_sha:
            l_sha_map = ledger.setdefault("g4_invocations_by_sha", {})
            l_sha_map[r_sha] = max(0, int(l_sha_map.get(r_sha, 0)) - 1)
        _append_event(
            ledger,
            "G4_RESERVATION_RECLAIMED",
            {
                "stage": "PRE_DISPATCH",
                "reason": reclaim_reason,
                "pid": pid,
                "reservation_id": res_id,
                "candidate_sha": r_sha,
            },
        )
        mutated_ledger_box[0] = True

    return {
        "reservation_id": res_id,
        "stage": "PRE_DISPATCH",
        "reason": reclaim_reason,
        "candidate_sha": r_sha,
        "out_dir": str(out_dir) if out_dir is not None else None,
        "gate_status": "RECLAIMED_PRE_DISPATCH",
    }


def release_pre_dispatch_reservation(
    reservation_id: str,
    *,
    tracker_path: Path | None,
    ledger_path: Path | None,
    out_dir: Path | None,
    candidate_sha: str,
    reason: str,
    owner_pid: int | None = None,
    repo_root: Path | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Release this process's own pre-dispatch G4 reservation without touching ledger state.

    Follows Spec 3.8 exact lock order and write order: ledger -> tracker -> ``.reclaimed.json``.
    Idempotent on duplicate calls; refuses release if owned by another PID.
    """
    now_dt = now_utc or _now_utc()
    now_iso = now_dt.isoformat()
    root_dir = (repo_root or REPO_ROOT).resolve()
    eff_pid = owner_pid if owner_pid is not None else os.getpid()

    tracker_list = [tracker_path.resolve()] if tracker_path is not None else []
    lock_paths = collect_sorted_g4_lock_paths(
        tracker_list,
        ledger_path,
        require_existing_ledger=True,
    )

    mutated_trackers: set[Path] = set()
    mutated_ledger_box: list[bool] = [False]
    pending_reclaimed_markers: list[tuple[Path, dict[str, Any]]] = []

    with ExitStack() as stack:
        for lp in lock_paths:
            stack.enter_context(_ledger_lock(lp))

        owner_t: dict[str, Any] | None = None
        owner_t_path: Path | None = None
        if tracker_path is not None and tracker_path.is_file():
            owner_t_path = tracker_path.resolve()
            owner_t = load_g4_tracker(owner_t_path)

        ledger: dict[str, Any] | None = None
        if ledger_path is not None and ledger_path.is_file():
            ledger = load_ledger(ledger_path, repo_root=root_dir)

        t_ent = (
            (owner_t.get("in_flight") or {}).get(reservation_id)
            if isinstance(owner_t, dict)
            else None
        )
        l_ent = (
            (ledger.get("active_g4_reservations") or {}).get(reservation_id)
            if isinstance(ledger, dict)
            else None
        )
        if t_ent is None and l_ent is None:
            # Repair missing .reclaimed.json if a prior call crashed after ledger+tracker saves.
            if out_dir is not None:
                marker_path = out_dir.resolve() / ".reclaimed.json"
                if not marker_path.is_file():
                    _atomic_write_json(
                        marker_path,
                        {
                            "reservation_id": reservation_id,
                            "candidate_sha": candidate_sha,
                            "pid": eff_pid,
                            "reclaimed_at_utc": now_iso,
                            "reason": reason,
                        },
                    )
            return {
                "released": False,
                "already_released": True,
                "reservation_id": reservation_id,
                "reason": reason,
            }

        # Owner check: only the owning process may release its reservation
        for ent in (l_ent, t_ent):
            if isinstance(ent, dict) and ent.get("pid") is not None:
                if int(ent["pid"]) != int(eff_pid):
                    return {
                        "released": False,
                        "already_released": False,
                        "owner_mismatch": True,
                        "reservation_id": reservation_id,
                        "reason": "owner_pid_mismatch",
                    }

        pkt_epoch = None
        for ent in (l_ent, t_ent):
            if isinstance(ent, dict) and ent.get("packet_epoch") is not None:
                pkt_epoch = ent.get("packet_epoch")
                break
        norm_r_out = str(out_dir.resolve()) if out_dir is not None else ""

        _apply_stage_a_pre_dispatch_mutation(
            res_id=reservation_id,
            r_sha=candidate_sha,
            reclaim_reason=reason,
            pid=eff_pid,
            pkt_epoch=pkt_epoch,
            norm_r_out=norm_r_out,
            out_dir=out_dir,
            now_iso=now_iso,
            owner_t=owner_t,
            owner_t_path=owner_t_path,
            ledger=ledger,
            mutated_trackers=mutated_trackers,
            pending_reclaimed_markers=pending_reclaimed_markers,
            mutated_ledger_box=mutated_ledger_box,
            include_reason_in_marker=True,
        )

        # Exact write order: ledger -> tracker -> .reclaimed.json
        if mutated_ledger_box[0] and ledger is not None and ledger_path is not None:
            save_ledger(ledger_path, ledger)
        if owner_t_path is not None and owner_t_path in mutated_trackers and owner_t is not None:
            save_g4_tracker(owner_t_path, owner_t)
        for marker_path, marker_payload in pending_reclaimed_markers:
            if not marker_path.is_file():
                _atomic_write_json(marker_path, marker_payload)

    return {
        "released": True,
        "already_released": False,
        "reservation_id": reservation_id,
        "reason": reason,
    }


def reclaim_stale_g4_reservations(
    *,
    tracker_path: Path | None,
    ledger_path: Path | None,
    attempt_roots: list[Path],
    extra_tracker_paths: list[Path] | None = None,
    repo_root: Path | None = None,
    now_utc: datetime | None = None,
    _already_locked: bool = False,
) -> dict[str, Any]:
    """Lifecycle-aware reclaim of dead-PID or deadline-expired G4 reservations (H4/SR-01/SR-02)."""
    now_dt = now_utc or _now_utc()
    now_iso = now_dt.isoformat()
    root_dir = (repo_root or REPO_ROOT).resolve()

    tracker_lock_candidates: list[Path] = []
    seen_trackers: set[Path] = set()
    if tracker_path is not None:
        rt = tracker_path.resolve()
        tracker_lock_candidates.append(rt)
        seen_trackers.add(rt)
    extra_resolved: list[Path] = []
    for ep in sorted((extra_tracker_paths or []), key=lambda p: p.resolve().as_posix()):
        rep = ep.resolve()
        if rep not in seen_trackers and rep.is_file():
            tracker_lock_candidates.append(rep)
            seen_trackers.add(rep)
            extra_resolved.append(rep)
    lock_paths = (
        []
        if _already_locked
        else collect_sorted_g4_lock_paths(
            tracker_lock_candidates,
            ledger_path,
            require_existing_ledger=True,
        )
    )

    reclaimed_events: list[dict[str, Any]] = []
    stage_c_dirs_by_sha: dict[str, list[Path]] = {}
    deferred_settled_stage_c: list[tuple[str, Path]] = []
    mutated_trackers: set[Path] = set()
    mutated_ledger = False
    mutated_ledger_box: list[bool] = [False]
    pending_reclaimed_markers: list[tuple[Path, dict[str, Any]]] = []

    with ExitStack() as stack:
        for lp in lock_paths:
            stack.enter_context(_ledger_lock(lp))

        trackers_by_path: dict[Path, dict[str, Any]] = {}
        if tracker_path is not None and tracker_path.is_file():
            trackers_by_path[tracker_path.resolve()] = load_g4_tracker(tracker_path)
        for rep in extra_resolved:
            trackers_by_path[rep] = load_g4_tracker(rep)

        ledger: dict[str, Any] | None = None
        if ledger_path is not None and ledger_path.is_file():
            ledger = load_ledger(ledger_path, repo_root=root_dir)

        candidates: dict[str, dict[str, Any]] = {}
        out_to_cand_key: dict[str, str] = {}

        def _register_entry(
            cand_key: str,
            *,
            res_id: str | None,
            owner_tracker: Path | None,
            in_flight_meta: dict[str, Any] | None = None,
            ledger_meta: dict[str, Any] | None = None,
            lock_meta: dict[str, Any] | None = None,
            out_dir: Path | None = None,
        ) -> None:
            ent = candidates.setdefault(
                cand_key,
                {
                    "res_id": res_id,
                    "owner_tracker": owner_tracker,
                    "in_flight_meta": None,
                    "ledger_meta": None,
                    "lock_meta": None,
                    "out_dir": None,
                },
            )
            if res_id and not ent["res_id"]:
                ent["res_id"] = res_id
            if owner_tracker is not None and ent["owner_tracker"] is None:
                ent["owner_tracker"] = owner_tracker
            if in_flight_meta is not None:
                ent["in_flight_meta"] = in_flight_meta
            if ledger_meta is not None:
                ent["ledger_meta"] = ledger_meta
            if lock_meta is not None:
                ent["lock_meta"] = lock_meta
            if out_dir is not None and ent["out_dir"] is None:
                ent["out_dir"] = out_dir
            if ent["out_dir"] is not None:
                out_to_cand_key[_norm_attempt_dir(ent["out_dir"])] = cand_key

        for t_p, t_d in trackers_by_path.items():
            for res_id, meta in (t_d.get("in_flight") or {}).items():
                if not isinstance(meta, dict):
                    continue
                raw_out = meta.get("out_dir")
                out_p = Path(str(raw_out)) if raw_out else None
                _register_entry(
                    res_id,
                    res_id=res_id,
                    owner_tracker=t_p,
                    in_flight_meta=meta,
                    out_dir=out_p,
                )

        if ledger is not None:
            for res_id, meta in (ledger.get("active_g4_reservations") or {}).items():
                if not isinstance(meta, dict):
                    continue
                raw_out = meta.get("out_dir")
                out_p = Path(str(raw_out)) if raw_out else None
                _register_entry(
                    res_id,
                    res_id=res_id,
                    owner_tracker=tracker_path.resolve() if tracker_path is not None else None,
                    ledger_meta=meta,
                    out_dir=out_p,
                )

        seen_roots: set[Path] = set()
        for raw_root in attempt_roots:
            resolved_root = raw_root.resolve()
            if resolved_root in seen_roots or not resolved_root.is_dir():
                continue
            seen_roots.add(resolved_root)
            for child in sorted(resolved_root.iterdir()):
                if not child.is_dir():
                    continue
                if (child / ".reclaimed.json").is_file():
                    continue
                lock_file = child / ".review-attempt.lock"
                if not lock_file.is_file():
                    continue
                lock_data = _read_optional_json_dict(lock_file)
                if isinstance(lock_data, dict) and lock_data.get("dry_run") is True:
                    continue
                norm_child = _norm_attempt_dir(child)
                lock_res_id = (
                    str(lock_data.get("reservation_id"))
                    if isinstance(lock_data, dict)
                    and isinstance(lock_data.get("reservation_id"), str)
                    and lock_data.get("reservation_id")
                    else None
                )
                matched_key: str | None = None
                if lock_res_id and lock_res_id in candidates:
                    matched_key = lock_res_id
                elif norm_child in out_to_cand_key:
                    matched_key = out_to_cand_key[norm_child]
                if (child / "consolidated-review.json").is_file():
                    consol_meta = _read_optional_json_dict(child / "consolidated-review.json")
                    consol_status = (
                        str(consol_meta.get("review_gate_status") or "").strip()
                        if isinstance(consol_meta, dict)
                        else ""
                    )
                    is_interrupted_reclaimed = (
                        isinstance(consol_meta, dict)
                        and consol_meta.get("interrupted_reclaimed") is True
                        and consol_status in {"BLOCKED_INFRA", "BLOCKED"}
                    )
                    if not is_interrupted_reclaimed or matched_key is not None:
                        continue
                    consol_sha = str(consol_meta.get("revision_sha") or "").strip()
                    lock_sha = (
                        str(lock_data.get("candidate_sha") or "").strip()
                        if isinstance(lock_data, dict)
                        else ""
                    )
                    eff_consol_sha = consol_sha or lock_sha
                    settled_statuses = (
                        {"BLOCKED", "PASSED", "CHANGES_REQUESTED"}
                        if consol_status == "BLOCKED"
                        else {"BLOCKED_INFRA", "BLOCKED", "PASSED", "CHANGES_REQUESTED"}
                    )
                    tracker_settled = any(
                        isinstance((t_d.get("completed_attempts") or {}).get(norm_child), dict)
                        and str(
                            (t_d.get("completed_attempts") or {})[norm_child].get("status") or ""
                        )
                        in settled_statuses
                        for t_d in trackers_by_path.values()
                    )
                    ledger_cand = (
                        str(ledger.get("candidate_sha") or "").strip()
                        if ledger is not None
                        else ""
                    )
                    ledger_last_cand = (
                        str(ledger.get("last_g4_candidate_sha") or "").strip()
                        if ledger is not None
                        else ""
                    )
                    ledger_sha_matches = (
                        not eff_consol_sha
                        or ledger_cand == eff_consol_sha
                        or (not ledger_cand and ledger_last_cand == eff_consol_sha)
                    )
                    ledger_still_frozen = (
                        ledger is not None
                        and not ledger.get("active_g4_reservations")
                        and (
                            ledger.get("state") == "REVIEW_FROZEN_G4"
                            or (
                                consol_status == "BLOCKED"
                                and ledger.get("state") == "BLOCKED_INFRA"
                            )
                        )
                        and ledger_sha_matches
                    )
                    if tracker_settled and not ledger_still_frozen:
                        if consol_status == "BLOCKED_INFRA" and eff_consol_sha:
                            deferred_settled_stage_c.append((eff_consol_sha, child))
                        continue
                if matched_key is not None:
                    _register_entry(
                        matched_key,
                        res_id=lock_res_id,
                        owner_tracker=None,
                        lock_meta=lock_data if isinstance(lock_data, dict) else None,
                        out_dir=child,
                    )
                else:
                    _register_entry(
                        f"orphan:{norm_child}",
                        res_id=lock_res_id,
                        owner_tracker=(
                            tracker_path.resolve() if tracker_path is not None else None
                        ),
                        lock_meta=lock_data if isinstance(lock_data, dict) else None,
                        out_dir=child,
                    )

        for cand in candidates.values():
            res_id = cand["res_id"]
            out_dir: Path | None = cand["out_dir"]
            meta_sources = [
                m
                for m in (cand["in_flight_meta"], cand["ledger_meta"], cand["lock_meta"])
                if isinstance(m, dict)
            ]
            if (
                cand["lock_meta"] is None
                and out_dir is not None
                and (out_dir / ".review-attempt.lock").is_file()
            ):
                lk = _read_optional_json_dict(out_dir / ".review-attempt.lock")
                if isinstance(lk, dict):
                    meta_sources.append(lk)

            def _pick(key: str) -> Any:
                for src in meta_sources:
                    if key in src and src[key] is not None:
                        return src[key]
                return None

            raw_pid = _pick("pid")
            pid = int(raw_pid) if is_strict_int(raw_pid) and raw_pid > 0 else None
            raw_ct = _pick("process_create_time")
            expected_ct = int(raw_ct) if is_strict_int(raw_ct) else None
            reserved_dt = _parse_iso_utc(_pick("reserved_at_utc") or _pick("created_at_utc"))
            deadline_dt = _parse_iso_utc(_pick("hard_deadline_utc"))
            if deadline_dt is None and reserved_dt is not None:
                raw_sec = _pick("hard_deadline_sec")
                if isinstance(raw_sec, (int, float)) and not isinstance(raw_sec, bool) and float(raw_sec) > 0:
                    deadline_dt = reserved_dt + timedelta(seconds=float(raw_sec))

            # Fail closed when pid is missing/invalid, even if hard_deadline_utc expired.
            if pid is None:
                continue

            alive, actual_ct = get_process_identity(pid)
            pid_dead = (not alive) or (
                expected_ct is not None
                and actual_ct is not None
                and actual_ct != expected_ct
            )
            if pid_dead:
                reclaim_reason = "dead_pid"
            else:
                if deadline_dt is None or now_dt <= deadline_dt:
                    continue
                if not terminate_matching_process_tree(pid, expected_ct):
                    continue
                reclaim_reason = "hard_timeout"

            if not _cleanup_active_reviewer_children(out_dir):
                continue

            r_sha_raw = _pick("candidate_sha")
            r_sha = str(r_sha_raw).strip() if isinstance(r_sha_raw, str) and r_sha_raw.strip() else None
            pkt_epoch_raw = _pick("packet_epoch")
            pkt_epoch = str(pkt_epoch_raw) if isinstance(pkt_epoch_raw, str) and pkt_epoch_raw else None
            norm_r_out = _norm_attempt_dir(out_dir) if out_dir is not None else None

            owner_t_path: Path | None = cand["owner_tracker"]
            owner_t = trackers_by_path.get(owner_t_path) if owner_t_path is not None else None
            if owner_t is None and tracker_path is not None and tracker_path.resolve() in trackers_by_path:
                owner_t_path = tracker_path.resolve()
                owner_t = trackers_by_path[owner_t_path]

            # Classify Stage B / Stage A / Stage C idempotently.
            consol_obj: dict[str, Any] | None = None
            if out_dir is not None and (out_dir / "consolidated-review.json").is_file():
                try:
                    loaded_consol = json.loads(
                        (out_dir / "consolidated-review.json").read_text(encoding="utf-8")
                    )
                    if isinstance(loaded_consol, dict) and "review_gate_status" in loaded_consol:
                        consol_obj = loaded_consol
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    consol_obj = None

            if consol_obj is not None:
                # Stage B — Consolidated
                stage_b_malformed: list[str] = []
                if out_dir is not None and _reconcile_raw_logs_for_reclaim(
                    out_dir,
                    ledger,
                    repo_root=root_dir,
                    malformed_errors_out=stage_b_malformed,
                ):
                    mutated_ledger = True
                popped_t = None
                if owner_t is not None and res_id:
                    popped_t = (owner_t.get("in_flight") or {}).pop(res_id, None)
                    if popped_t is not None and owner_t_path is not None:
                        mutated_trackers.add(owner_t_path)
                popped_l = None
                if ledger is not None and res_id:
                    popped_l = (ledger.get("active_g4_reservations") or {}).pop(res_id, None)
                    if popped_l is not None:
                        mutated_ledger = True

                gate_status = str(consol_obj.get("review_gate_status") or "BLOCKED")
                if stage_b_malformed:
                    gate_status = "BLOCKED"
                eff_sha = str(consol_obj.get("revision_sha") or r_sha or "").strip() or r_sha
                if owner_t is not None and owner_t_path is not None:
                    _materialize_tracker_legacy_counts(owner_t)
                    if res_id:
                        att_ent: dict[str, Any] = {
                            "candidate_sha": eff_sha,
                            "status": gate_status,
                            "out_dir": norm_r_out,
                            "completed_at_utc": now_iso,
                        }
                        if pkt_epoch is not None:
                            att_ent["packet_epoch"] = pkt_epoch
                        owner_t.setdefault("attempts", {})[res_id] = att_ent
                    if norm_r_out:
                        comp_ent: dict[str, Any] = {
                            "candidate_sha": eff_sha,
                            "status": gate_status,
                            "completed_at_utc": now_iso,
                        }
                        if pkt_epoch is not None:
                            comp_ent["packet_epoch"] = pkt_epoch
                        owner_t.setdefault("completed_attempts", {})[norm_r_out] = comp_ent
                    _recompute_tracker_rounds(owner_t)
                    mutated_trackers.add(owner_t_path)

                if ledger is not None:
                    if isinstance(popped_l, dict):
                        if gate_status in {"PASSED", "CHANGES_REQUESTED"}:
                            ledger["g4_rounds_total"] = int(ledger.get("g4_rounds_total", 0)) + 1
                        epoch_match = (
                            popped_l.get("candidate_sha") == eff_sha
                            and int(ledger.get("packet_version", 1))
                            == int(popped_l.get("packet_version", -1))
                            and str(ledger.get("task_id", "")) == str(popped_l.get("task_id", ""))
                            and str(ledger.get("base_sha", "")) == str(popped_l.get("base_sha", ""))
                            and ledger.get("state")
                            in {
                                "REVIEW_FROZEN_G4",
                                "BLOCKED_INFRA",
                                "PAUSED_BUDGET",
                                "PAUSED_USAGE_SEMANTICS_MISMATCH",
                            }
                        )
                        if epoch_match:
                            if gate_status in {"PASSED", "CHANGES_REQUESTED"}:
                                ledger["g4_rounds_in_packet"] = (
                                    int(ledger.get("g4_rounds_in_packet", 0)) + 1
                                )
                            ledger["last_g4_candidate_sha"] = eff_sha
                            ledger["last_g4_status"] = gate_status
                            ledger["transient_retries_in_stage"] = 0
                            spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                            limit = float(ledger.get("budget_limit_usd", 0.0))
                            reserved = _active_reserved_usd(ledger)
                            committed = round(spent + reserved, 8)
                            if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                                ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                            elif ledger.get("state") == "PAUSED_BUDGET" or (
                                limit > 0 and committed > round(limit, 8)
                            ):
                                ledger["state"] = "PAUSED_BUDGET"
                            elif gate_status == "PASSED":
                                ledger["candidate_sha"] = eff_sha
                                ledger["state"] = "READY_FOR_ACCEPTANCE"
                            elif gate_status == "CHANGES_REQUESTED":
                                ledger["candidate_sha"] = None
                                ledger["failed_candidates_in_packet"] = (
                                    int(ledger.get("failed_candidates_in_packet", 0)) + 1
                                )
                                ledger["consecutive_failed_candidates"] = (
                                    int(ledger.get("consecutive_failed_candidates", 0)) + 1
                                )
                                _apply_candidate_failure_breakers(ledger)
                            else:
                                ledger["state"] = gate_status
                    elif (
                        consol_obj.get("interrupted_reclaimed") is True
                        and not ledger.get("active_g4_reservations")
                        and ledger.get("state")
                        in {
                            "REVIEW_FROZEN_G4",
                            "BLOCKED_INFRA",
                            "PAUSED_BUDGET",
                            "PAUSED_USAGE_SEMANTICS_MISMATCH",
                        }
                        and (
                            not eff_sha
                            or ledger.get("candidate_sha") == eff_sha
                            or (
                                not ledger.get("candidate_sha")
                                and ledger.get("last_g4_candidate_sha") == eff_sha
                            )
                        )
                    ):
                        ledger["last_g4_candidate_sha"] = eff_sha
                        ledger["last_g4_status"] = gate_status
                        spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                        limit = float(ledger.get("budget_limit_usd", 0.0))
                        reserved = _active_reserved_usd(ledger)
                        committed = round(spent + reserved, 8)
                        if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                            ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                        elif ledger.get("state") == "PAUSED_BUDGET" or (
                            limit > 0 and committed > round(limit, 8)
                        ):
                            ledger["state"] = "PAUSED_BUDGET"
                        elif stage_b_malformed or gate_status == "BLOCKED":
                            ledger["state"] = "BLOCKED"
                        else:
                            ledger["state"] = gate_status
                    reclaim_event_detail: dict[str, Any] = {
                        "stage": "CONSOLIDATED",
                        "reason": reclaim_reason,
                        "pid": pid,
                        "reservation_id": res_id,
                        "candidate_sha": eff_sha,
                    }
                    if stage_b_malformed:
                        reclaim_event_detail["malformed_usage_errors"] = list(stage_b_malformed)
                    _append_event(
                        ledger,
                        "G4_RESERVATION_RECLAIMED",
                        reclaim_event_detail,
                    )
                    mutated_ledger = True

                if (
                    not stage_b_malformed
                    and gate_status == "BLOCKED_INFRA"
                    and consol_obj.get("interrupted_reclaimed") is True
                    and eff_sha
                    and out_dir is not None
                ):
                    _append_unique_stage_c_dir(stage_c_dirs_by_sha, eff_sha, out_dir)

                reclaim_entry: dict[str, Any] = {
                    "reservation_id": res_id,
                    "stage": "CONSOLIDATED",
                    "reason": reclaim_reason,
                    "candidate_sha": eff_sha,
                    "out_dir": str(out_dir) if out_dir is not None else None,
                    "gate_status": gate_status,
                }
                if stage_b_malformed:
                    reclaim_entry["malformed_usage_errors"] = list(stage_b_malformed)
                reclaimed_events.append(reclaim_entry)
                continue

            has_dispatch_artifacts = out_dir is not None and out_dir.exists() and (
                (out_dir / ".dispatch-started.json").is_file()
                or any(out_dir.glob("pass*.json"))
                or any(out_dir.glob("pass*.raw.jsonl"))
                or any(out_dir.glob("pass*.stderr.log"))
            )
            if not has_dispatch_artifacts:
                # Stage A — Pre-dispatch (shared helper)
                reclaimed_events.append(
                    _apply_stage_a_pre_dispatch_mutation(
                        res_id=res_id,
                        r_sha=r_sha,
                        reclaim_reason=reclaim_reason,
                        pid=pid,
                        pkt_epoch=pkt_epoch,
                        norm_r_out=norm_r_out,
                        out_dir=out_dir,
                        now_iso=now_iso,
                        owner_t=owner_t,
                        owner_t_path=owner_t_path,
                        ledger=ledger,
                        mutated_trackers=mutated_trackers,
                        pending_reclaimed_markers=pending_reclaimed_markers,
                        mutated_ledger_box=mutated_ledger_box,
                    )
                )
                mutated_ledger = mutated_ledger or mutated_ledger_box[0]
                continue

            # Stage C — Dispatched, unconsolidated
            assert out_dir is not None
            malformed_errors: list[str] = []
            if _reconcile_raw_logs_for_reclaim(
                out_dir,
                ledger,
                repo_root=root_dir,
                malformed_errors_out=malformed_errors,
            ):
                mutated_ledger = True
            (
                valid_passes,
                findings_list,
                test_issues,
                unverified,
                sha_mismatch_err,
            ) = _consolidate_partial_passes_for_reclaim(out_dir, r_sha, repo_root=root_dir)
            stage_c_gate = "BLOCKED" if (sha_mismatch_err or malformed_errors) else "BLOCKED_INFRA"
            stage_c_errors: list[str] = []
            if sha_mismatch_err:
                stage_c_errors.append(sha_mismatch_err)
            stage_c_errors.extend(malformed_errors)
            if not stage_c_errors:
                stage_c_errors = [f"Interrupted G4 attempt reclaimed ({reclaim_reason})."]
            blocking_open = sum(
                1 for f in findings_list if f.get("blocking") and f.get("status") == "OPEN"
            )
            advisory_cnt = sum(1 for f in findings_list if not f.get("blocking"))
            synthesized = {
                "revision_sha": r_sha or "",
                "generated_at_utc": now_iso,
                "passes_completed": len(valid_passes),
                "independent_contexts": len(valid_passes) == 2,
                "pass1_verdict": valid_passes["pass1"].get("verdict") if "pass1" in valid_passes else None,
                "pass2_verdict": valid_passes["pass2"].get("verdict") if "pass2" in valid_passes else None,
                "review_gate_status": stage_c_gate,
                "interrupted_reclaimed": True,
                "blocking_open_count": blocking_open,
                "advisory_count": advisory_cnt,
                "consolidated_findings": findings_list,
                "test_quality_issues": test_issues,
                "unverified_areas": unverified,
                "errors": stage_c_errors,
            }
            _atomic_write_json(out_dir / "consolidated-review.json", synthesized)

            popped_t = None
            if owner_t is not None and res_id:
                popped_t = (owner_t.get("in_flight") or {}).pop(res_id, None)
                if popped_t is not None and owner_t_path is not None:
                    mutated_trackers.add(owner_t_path)
            popped_l = None
            if ledger is not None and res_id:
                popped_l = (ledger.get("active_g4_reservations") or {}).pop(res_id, None)
                if popped_l is not None:
                    mutated_ledger = True

            if owner_t is not None and owner_t_path is not None:
                _materialize_tracker_legacy_counts(owner_t)
                if res_id:
                    att_ent = {
                        "candidate_sha": r_sha,
                        "status": stage_c_gate,
                        "out_dir": norm_r_out,
                        "completed_at_utc": now_iso,
                    }
                    if pkt_epoch is not None:
                        att_ent["packet_epoch"] = pkt_epoch
                    owner_t.setdefault("attempts", {})[res_id] = att_ent
                if norm_r_out:
                    comp_ent = {
                        "candidate_sha": r_sha,
                        "status": stage_c_gate,
                        "completed_at_utc": now_iso,
                    }
                    if pkt_epoch is not None:
                        comp_ent["packet_epoch"] = pkt_epoch
                    owner_t.setdefault("completed_attempts", {})[norm_r_out] = comp_ent
                _recompute_tracker_rounds(owner_t)
                mutated_trackers.add(owner_t_path)

            event_stage = (
                "PARTIAL_PASS_INTERRUPTED" if valid_passes else "DISPATCHED_INTERRUPTED"
            )
            if ledger is not None:
                spent = float(ledger.get("spent_api_equiv_usd", 0.0))
                limit = float(ledger.get("budget_limit_usd", 0.0))
                reserved = _active_reserved_usd(ledger)
                committed = round(spent + reserved, 8)
                over_budget = ledger.get("state") == "PAUSED_BUDGET" or (
                    limit > 0 and committed > round(limit, 8)
                )
                if ledger.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
                    ledger["last_g4_candidate_sha"] = r_sha
                    ledger["last_g4_status"] = stage_c_gate
                    if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
                        ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
                    elif over_budget:
                        ledger["state"] = "PAUSED_BUDGET"
                    elif stage_c_gate == "BLOCKED":
                        ledger["state"] = "BLOCKED"
                    elif (
                        ledger.get("state") == "REVIEW_FROZEN_G4"
                        and (ledger.get("candidate_sha") == r_sha or popped_l is not None)
                    ):
                        ledger["state"] = "BLOCKED_INFRA"
                stage_c_event_detail: dict[str, Any] = {
                    "stage": event_stage,
                    "reason": reclaim_reason,
                    "pid": pid,
                    "reservation_id": res_id,
                    "candidate_sha": r_sha,
                    "passes_completed": len(valid_passes),
                }
                if malformed_errors:
                    stage_c_event_detail["malformed_usage_errors"] = list(malformed_errors)
                if sha_mismatch_err:
                    stage_c_event_detail["sha_mismatch_error"] = sha_mismatch_err
                _append_event(
                    ledger,
                    "G4_RESERVATION_RECLAIMED",
                    stage_c_event_detail,
                )
                mutated_ledger = True

            if stage_c_gate == "BLOCKED_INFRA" and r_sha:
                _append_unique_stage_c_dir(stage_c_dirs_by_sha, r_sha, out_dir)

            stage_c_entry: dict[str, Any] = {
                "reservation_id": res_id,
                "stage": event_stage,
                "reason": reclaim_reason,
                "candidate_sha": r_sha,
                "out_dir": str(out_dir),
                "gate_status": stage_c_gate,
            }
            if malformed_errors:
                stage_c_entry["malformed_usage_errors"] = list(malformed_errors)
            reclaimed_events.append(stage_c_entry)

        for eff_sha, settled_dir in deferred_settled_stage_c:
            if _attempt_unbillable_raw_errors(settled_dir):
                continue
            if not _is_sha_superseded_or_active(
                eff_sha,
                attempt_roots=attempt_roots,
                trackers_by_path=trackers_by_path,
                ledger=ledger,
            ):
                _append_unique_stage_c_dir(stage_c_dirs_by_sha, eff_sha, settled_dir)

        for sha in list(stage_c_dirs_by_sha):
            if _is_sha_superseded_or_active(
                sha,
                attempt_roots=attempt_roots,
                trackers_by_path=trackers_by_path,
                ledger=ledger,
            ):
                stage_c_dirs_by_sha.pop(sha, None)

        if mutated_ledger and ledger is not None and ledger_path is not None:
            save_ledger(ledger_path, ledger)
        for t_p in sorted(mutated_trackers, key=lambda p: p.as_posix()):
            save_g4_tracker(t_p, trackers_by_path[t_p])
        for marker_path, marker_payload in pending_reclaimed_markers:
            if not marker_path.is_file():
                _atomic_write_json(marker_path, marker_payload)

    return {
        "reclaimed": reclaimed_events,
        "stage_c_dirs_by_sha": stage_c_dirs_by_sha,
        "mutated_tracker": bool(mutated_trackers),
        "mutated_ledger": mutated_ledger,
    }


def has_unresolved_orphan_attempt_locks(
    attempt_roots: list[Path],
) -> bool:
    """Return True if any attempt dir has an unresolved non-dry-run .review-attempt.lock."""
    seen_att_roots: set[Path] = set()
    for raw_att_root in attempt_roots:
        resolved_att_root = raw_att_root.resolve()
        if resolved_att_root in seen_att_roots or not resolved_att_root.is_dir():
            continue
        seen_att_roots.add(resolved_att_root)
        for child in sorted(resolved_att_root.iterdir()):
            if not child.is_dir():
                continue
            lock_path = child / ".review-attempt.lock"
            if not lock_path.is_file():
                continue
            if (child / "consolidated-review.json").is_file():
                continue
            reclaimed_data = _read_optional_json_dict(child / ".reclaimed.json")
            if isinstance(reclaimed_data, dict) and reclaimed_data.get("stage") == "PRE_DISPATCH":
                continue
            lock_data = _read_optional_json_dict(lock_path)
            if isinstance(lock_data, dict) and lock_data.get("dry_run") is True:
                continue
            return True
    return False


def _validate_split_children(
    split_children: Any,
    *,
    current_task_id: str,
    new_task_id: str,
    ancestor_task_ids: set[str] | None = None,
) -> tuple[list[str] | None, str | None]:
    """Validate structured split child IDs: non-empty, unique, safe, includes new_task_id, excludes ancestors."""
    if not isinstance(split_children, list) or not split_children:
        return None, "split_children must be a non-empty list of child task IDs."
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw_child in split_children:
        if not isinstance(raw_child, str):
            return None, f"Invalid split_children entry {raw_child!r}: expected non-empty string."
        candidate = raw_child.strip()
        try:
            safe_child = _validate_safe_task_id(candidate, "split_children")
        except ValueError as exc:
            return None, str(exc)
        if safe_child in seen:
            return None, f"Duplicate entry {safe_child!r} in split_children."
        seen.add(safe_child)
        cleaned.append(safe_child)
    if current_task_id and current_task_id in seen:
        return (
            None,
            f"split_children must not include current task_id {current_task_id!r}.",
        )
    if ancestor_task_ids:
        for anc_id in sorted(ancestor_task_ids):
            if anc_id in seen:
                return (
                    None,
                    f"split_children must not include ancestor task_id {anc_id!r}.",
                )
    if new_task_id not in seen:
        return (
            None,
            f"split_children must include the new split task_id {new_task_id!r}.",
        )
    return cleaned, None


def record_replan(
    ledger_path: Path,
    readiness_path: Path,
    *,
    packet_path: Path | None = None,
    human_approved: bool = False,
    max_total_candidates: int | None = None,
    max_g4_rounds: int | None = None,
    split_children: list[str] | None = None,
    split_reason: str | None = None,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> tuple[dict[str, Any], int, str]:
    """Advance ledger to a bumped ``packet_version`` after validated ``readiness.json``."""
    active_root = (repo_root or REPO_ROOT).resolve()
    peek_root_id = _peek_ledger_root_task_id(ledger_path)
    canonical_tracker = (
        default_g4_tracker_path(peek_root_id, repo_root=active_root).resolve()
        if peek_root_id
        else (ledger_path.resolve().parent / "g4-tracker.json").resolve()
    )
    tracker_candidates_set: set[Path] = {canonical_tracker}
    local_tracker = (ledger_path.resolve().parent / "g4-tracker.json").resolve()
    if local_tracker.is_file():
        tracker_candidates_set.add(local_tracker)
    if peek_root_id:
        for sib_dir in discover_child_runs_for_root(
            peek_root_id, repo_root=active_root, exclude_ids={peek_root_id}
        ):
            sib_t = (sib_dir / "g4-tracker.json").resolve()
            if sib_t.is_file():
                tracker_candidates_set.add(sib_t)

    tracker_candidates = sorted(tracker_candidates_set, key=lambda p: p.as_posix())
    primary_tracker = canonical_tracker
    extra_trackers = [p for p in tracker_candidates if p != primary_tracker]
    attempt_roots: list[Path] = [ledger_path.resolve().parent / "attempts"]
    if peek_root_id:
        attempt_roots.append(active_root / "harness" / "runs" / peek_root_id / "attempts")
        for sib_dir in discover_child_runs_for_root(
            peek_root_id, repo_root=active_root, exclude_ids={peek_root_id}
        ):
            attempt_roots.append(sib_dir / "attempts")

    lock_paths = collect_sorted_g4_lock_paths(
        tracker_candidates,
        ledger_path,
        require_existing_ledger=False,
    )
    with ExitStack() as stack:
        for lp in lock_paths:
            stack.enter_context(_ledger_lock(lp))

        ledger = load_ledger(ledger_path)
        current_state = ledger["state"]
        if current_state == "VERIFIED":
            return ledger, 2, "Refusing replan: ledger is already VERIFIED."
        if current_state in {"ESCALATE_TO_HUMAN", "PAUSED_USAGE_SEMANTICS_MISMATCH"}:
            return ledger, 2, f"Refusing replan: ledger is halted in {current_state}."

        for cand_t in tracker_candidates:
            if cand_t.is_file():
                try:
                    load_g4_tracker(cand_t)
                except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                    return (
                        ledger,
                        2,
                        f"Refusing replan: corrupt g4-tracker.json at {cand_t}: {exc}",
                    )

        reclaim_res = reclaim_stale_g4_reservations(
            tracker_path=primary_tracker,
            ledger_path=ledger_path,
            attempt_roots=attempt_roots,
            extra_tracker_paths=extra_trackers,
            repo_root=active_root,
            _already_locked=True,
        )
        if reclaim_res["mutated_ledger"]:
            ledger = load_ledger(ledger_path)
            current_state = ledger["state"]

        in_flight_g4 = bool(ledger.get("active_g4_reservations"))
        if not in_flight_g4:
            for cand_t in tracker_candidates:
                if cand_t.is_file():
                    t_data = load_g4_tracker(cand_t)
                    if t_data.get("in_flight"):
                        in_flight_g4 = True
                        break
        if in_flight_g4:
            return (
                ledger,
                2,
                "Refusing replan while G4 review reservation is active in flight.",
            )

        if has_unresolved_orphan_attempt_locks(attempt_roots):
            return (
                ledger,
                2,
                "Refusing replan while G4 review reservation or orphan attempt lock is active in flight.",
            )
        if (max_total_candidates is not None or max_g4_rounds is not None) and (
            not human_approved
        ):
            return ledger, 2, "Ceiling overrides require --human-approved."
        if max_total_candidates is not None and (
            not is_strict_int(max_total_candidates) or max_total_candidates < 1
        ):
            return (
                ledger,
                2,
                f"Invalid max_total_candidates={max_total_candidates!r}; must be >= 1.",
            )
        if max_g4_rounds is not None and (
            not is_strict_int(max_g4_rounds) or max_g4_rounds < 1
        ):
            return ledger, 2, f"Invalid max_g4_rounds={max_g4_rounds!r}; must be >= 1."
        if not human_approved and current_state != "NEEDS_REPLAN":
            return (
                ledger,
                2,
                f"Auto-replan requires state 'NEEDS_REPLAN', got {current_state!r}.",
            )

        if not readiness_path.is_file():
            return ledger, 2, f"Missing readiness.json at {readiness_path}."

        readiness = json.loads(readiness_path.read_text(encoding="utf-8"))
        if not isinstance(readiness, dict):
            return ledger, 2, "readiness.json must be a JSON object."
        if readiness.get("root_task_id") != ledger["root_task_id"]:
            raise ValueError(
                f"Root task mismatch in readiness.json: {readiness.get('root_task_id')!r} != "
                f"{ledger['root_task_id']!r}."
            )
        if readiness.get("status") != "VALID":
            return (
                ledger,
                2,
                f"Cannot replan from non-VALID readiness ({readiness.get('status')!r}).",
            )

        new_version = readiness.get("packet_version")
        if not is_strict_int(new_version) or new_version <= int(ledger["packet_version"]):
            return (
                ledger,
                2,
                f"Replan requires bumped packet_version > {ledger['packet_version']} "
                f"(got {new_version!r}).",
            )

        effective_pkt = packet_path or (
            Path(str(readiness["packet_path"])) if readiness.get("packet_path") else None
        )
        if effective_pkt is None or not effective_pkt.is_file():
            return ledger, 2, f"Packet missing at {effective_pkt}."
        if _sha256_bytes(effective_pkt.read_bytes()) != readiness.get("packet_sha256"):
            return ledger, 2, "Packet SHA-256 does not match readiness.json."

        new_base_sha = str(readiness.get("base_sha", ""))
        if not is_hex_sha40(new_base_sha):
            return ledger, 2, f"Invalid base_sha in readiness.json: {new_base_sha!r}."

        active_root = (repo_root or REPO_ROOT).resolve()
        if repo_root is None:
            try:
                active_root = resolve_git_toplevel(effective_pkt.parent, timeout_sec=10.0)
            except (ValueError, TimeoutError):
                active_root = REPO_ROOT.resolve()

        effective_policy = policy_path or (
            Path(str(readiness["policy_path"])) if readiness.get("policy_path") else None
        )
        _, current_policy_sha, policy_err = _load_policy_state(active_root, effective_policy)
        if policy_err:
            return ledger, 2, policy_err
        if readiness.get("policy_sha256") != current_policy_sha:
            return (
                ledger,
                2,
                f"Stale readiness.json: policy_sha256 mismatch "
                f"({readiness.get('policy_sha256')!r} != {current_policy_sha!r}).",
            )

        try:
            git_top = resolve_git_toplevel(active_root, timeout_sec=30.0)
            rev = run_managed_stage_cmd(
                "brief_generation",
                ["git", "-C", str(git_top), "rev-parse", "--verify", f"{new_base_sha}^{{commit}}"],
                ledger=ledger,
                timeout_override=30.0,
            )
            if rev.returncode != 0:
                return ledger, 2, f"Base SHA {new_base_sha} does not resolve in git."
        except (ValueError, TimeoutError, subprocess.TimeoutExpired) as exc:
            return ledger, 2, f"Unable to verify base_sha {new_base_sha} in git: {exc}"

        new_budget = _require_finite_number(
            readiness.get("budget_usd"),
            "budget_usd",
            positive=True,
        )

        max_auto = int(ledger["circuit_breakers"]["max_auto_replans_per_root_task"])
        if int(ledger["auto_replans_used"]) >= max_auto and not human_approved:
            ledger["state"] = "PAUSED_BUDGET"
            msg = "Auto-replan limit reached; human approval required."
            _append_event(ledger, "AUTO_REPLAN_LIMIT_PAUSED", {"reason": msg})
            save_ledger(ledger_path, ledger)
            return ledger, 2, msg

        cb = ledger.get("circuit_breakers", {})
        old_max_cand = int(cb.get("max_total_candidates_per_root_task", 6))
        old_max_g4 = int(cb.get("max_g4_rounds_per_root_task", 6))
        old_budget = float(ledger.get("budget_limit_usd", 0.0))
        spent = float(ledger.get("spent_api_equiv_usd", 0.0))
        reserved = _active_reserved_usd(ledger)
        committed_usd = round(spent + reserved, 8)
        total_candidates = int(ledger.get("total_candidates", 0))

        merged_tracker: dict[str, Any] | None = None
        for cand_t in tracker_candidates:
            if cand_t.is_file():
                loaded_t = load_g4_tracker(cand_t)
                merged_tracker = merge_g4_trackers(
                    merged_tracker, loaded_t, include_in_flight=False
                )
        attempt_union = collect_g4_attempt_union(attempt_roots, merged_tracker)
        effective_g4_rounds = max(
            int(ledger.get("g4_rounds_total", 0)),
            int(attempt_union["total_rounds"]),
        )

        candidate_cap_reached = total_candidates >= old_max_cand
        g4_cap_reached = effective_g4_rounds >= old_max_g4

        pause_event_kinds = {
            "AUTO_REPLAN_LIMIT_PAUSED",
            "BUDGET_EXCEEDED",
            "BUDGET_EXCEEDED_USAGE",
            "BUDGET_RESERVATION_REJECTED",
            "G4_BUDGET_PAUSED",
            "G4_ROUND_CAP_PAUSED",
            "CIRCUIT_BREAKER_PAUSED",
            "WALL_CLOCK_EXCEEDED",
        }
        latest_pause_kind: str | None = None
        if current_state == "PAUSED_BUDGET":
            for ev in reversed(ledger.get("events", [])):
                if not isinstance(ev, dict):
                    continue
                ev_kind = str(ev.get("kind") or "")
                if ev_kind in {"DISPATCH_APPROVED", "REPLAN_APPLIED"}:
                    break
                if ev_kind in pause_event_kinds:
                    latest_pause_kind = ev_kind
                    break

        recent_budget_pause = latest_pause_kind in {
            "BUDGET_EXCEEDED",
            "BUDGET_EXCEEDED_USAGE",
            "BUDGET_RESERVATION_REJECTED",
            "G4_BUDGET_PAUSED",
        }
        paused_on_cap_event = latest_pause_kind in {
            "BUDGET_EXCEEDED",
            "BUDGET_EXCEEDED_USAGE",
            "BUDGET_RESERVATION_REJECTED",
            "G4_BUDGET_PAUSED",
            "G4_ROUND_CAP_PAUSED",
            "CIRCUIT_BREAKER_PAUSED",
            "WALL_CLOCK_EXCEEDED",
        }
        budget_cap_reached = (old_budget > 0 and committed_usd > round(old_budget, 8)) or (
            recent_budget_pause
        )
        created_at = datetime.fromisoformat(str(ledger["created_at_utc"]))
        elapsed_sec = (_now_utc() - created_at).total_seconds()
        wall_limit = float(ledger.get("deadlines_sec", {}).get("root_task_wall_clock", 5400))
        wall_cap_reached = current_state == "PAUSED_BUDGET" and (elapsed_sec > wall_limit)

        if max_total_candidates is not None:
            if max_total_candidates < old_max_cand:
                return (
                    ledger,
                    2,
                    f"Refusing replan: max_total_candidates={max_total_candidates} cannot lower "
                    f"existing cap {old_max_cand}.",
                )
            if candidate_cap_reached and max_total_candidates <= total_candidates:
                return (
                    ledger,
                    2,
                    f"Refusing replan: max_total_candidates={max_total_candidates} must exceed "
                    f"reached total_candidates ({total_candidates}).",
                )
        if max_g4_rounds is not None:
            if max_g4_rounds < old_max_g4:
                return (
                    ledger,
                    2,
                    f"Refusing replan: max_g4_rounds={max_g4_rounds} cannot lower "
                    f"existing cap {old_max_g4}.",
                )
            if g4_cap_reached and max_g4_rounds <= effective_g4_rounds:
                return (
                    ledger,
                    2,
                    f"Refusing replan: max_g4_rounds={max_g4_rounds} must exceed "
                    f"reached effective G4 rounds ({effective_g4_rounds}).",
                )

        if human_approved:
            proposed_max_cand = (
                int(max_total_candidates)
                if max_total_candidates is not None
                else (
                    max(old_max_cand, total_candidates + 1)
                    if candidate_cap_reached
                    else old_max_cand
                )
            )
            proposed_max_g4 = (
                int(max_g4_rounds)
                if max_g4_rounds is not None
                else (
                    max(old_max_g4, effective_g4_rounds + 1)
                    if g4_cap_reached
                    else old_max_g4
                )
            )
            explicit_cap_increase = (proposed_max_cand > old_max_cand) or (
                proposed_max_g4 > old_max_g4
            )
            budget_increase = round(new_budget, 8) > round(old_budget, 8)
        else:
            proposed_max_cand = old_max_cand
            proposed_max_g4 = old_max_g4
            explicit_cap_increase = False
            budget_increase = False

        requires_split = (
            candidate_cap_reached
            or g4_cap_reached
            or budget_cap_reached
            or wall_cap_reached
            or paused_on_cap_event
            or explicit_cap_increase
        )
        is_cap_increase = human_approved and (
            explicit_cap_increase or budget_increase or wall_cap_reached
        )

        if is_cap_increase and int(ledger.get("human_cap_increases_used", 0)) >= 1:
            ledger["state"] = "ESCALATE_TO_HUMAN"
            msg = (
                "ESCALATE_TO_HUMAN: maximum of 1 human-approved cap increase per root task "
                "already used."
            )
            _append_event(
                ledger,
                "ESCALATE_TO_HUMAN",
                {
                    "reason": msg,
                    "human_cap_increases_used": int(ledger.get("human_cap_increases_used", 0)),
                    "requested_max_total_candidates": proposed_max_cand,
                    "requested_max_g4_rounds": proposed_max_g4,
                    "requested_budget_usd": new_budget,
                },
            )
            save_ledger(ledger_path, ledger)
            return ledger, 2, msg

        current_task_id = str(ledger.get("task_id", ""))
        new_task_id = str(readiness.get("task_id", current_task_id))
        ancestor_task_ids: set[str] = {
            tid
            for tid in (str(ledger.get("root_task_id", "")), current_task_id)
            if tid
        }
        for hist_entry in ledger.get("split_replan_history", []):
            if isinstance(hist_entry, dict):
                from_tid = str(hist_entry.get("from_task_id") or "").strip()
                if from_tid:
                    ancestor_task_ids.add(from_tid)

        if requires_split and (not new_task_id or new_task_id in ancestor_task_ids):
            return (
                ledger,
                2,
                f"Reached cap requires a structured replan that splits the packet into a "
                f"narrower non-ancestor child task_id (got task_id {new_task_id!r}, "
                f"ancestors={sorted(ancestor_task_ids)!r}).",
            )

        validated_children: list[str] | None = None
        if split_children is not None:
            validated_children, split_err = _validate_split_children(
                split_children,
                current_task_id=current_task_id,
                new_task_id=new_task_id,
                ancestor_task_ids=ancestor_task_ids,
            )
            if split_err:
                return ledger, 2, split_err

        effective_children: list[str] | None = validated_children
        if requires_split and effective_children is None:
            effective_children = [new_task_id]

        if committed_usd > round(new_budget, 8):
            return (
                ledger,
                2,
                f"Committed spend (${committed_usd:.4f}) exceeds new budget (${new_budget:.4f}); "
                f"raise budget_usd in packet before replanning.",
            )

        extended_wall_clock_sec: int | None = None
        if not human_approved:
            ledger["auto_replans_used"] = int(ledger["auto_replans_used"]) + 1
        else:
            ledger["budget_limit_usd"] = new_budget
            cb = ledger.setdefault("circuit_breakers", {})
            cb["max_total_candidates_per_root_task"] = proposed_max_cand
            cb["max_g4_rounds_per_root_task"] = proposed_max_g4
            if is_cap_increase:
                ledger["human_cap_increases_used"] = (
                    int(ledger.get("human_cap_increases_used", 0)) + 1
                )
                if wall_cap_reached:
                    extended_wall_clock_sec = math.ceil(elapsed_sec + wall_limit)
                    ledger.setdefault("deadlines_sec", {})["root_task_wall_clock"] = (
                        extended_wall_clock_sec
                    )

        if requires_split or effective_children is not None:
            ledger.setdefault("split_replan_history", []).append(
                {
                    "ts_utc": _now_utc().isoformat(),
                    "packet_version": int(new_version),
                    "from_task_id": current_task_id,
                    "to_task_id": new_task_id,
                    "split_children": list(effective_children or [new_task_id]),
                    "split_reason": (split_reason or "").strip() or "Packet split on reached cap",
                    "cap_increased": bool(is_cap_increase),
                }
            )

        ledger["packet_version"] = new_version
        ledger["task_id"] = new_task_id
        ledger["base_sha"] = new_base_sha
        ledger["candidate_sha"] = None
        ledger["candidates_in_packet"] = 0
        ledger["g4_rounds_in_packet"] = 0
        ledger["failed_candidates_in_packet"] = 0
        ledger["consecutive_failed_candidates"] = 0
        ledger["transient_retries_in_stage"] = 0
        ledger["state"] = "ACTIVE_PEER_G1"
        replan_detail: dict[str, Any] = {
            "packet_version": new_version,
            "human_approved": human_approved,
            "cap_increased": bool(is_cap_increase),
            "human_cap_increases_used": int(ledger.get("human_cap_increases_used", 0)),
        }
        if extended_wall_clock_sec is not None:
            replan_detail["extended_wall_clock_sec"] = extended_wall_clock_sec
        if requires_split or effective_children is not None:
            replan_detail["split_to_task_id"] = new_task_id
            replan_detail["split_children"] = list(effective_children or [new_task_id])
        _append_event(ledger, "REPLAN_APPLIED", replan_detail)
        save_ledger(ledger_path, ledger)
        return ledger, 0, f"Replan applied (packet_version={new_version})."


def _resolve_pricing(
    model: str,
    pricing: dict[str, dict[str, float]] | None = None,
) -> dict[str, float]:
    table = pricing or DEFAULT_PRICING_PER_1M
    norm = model.strip().lower()
    if norm in table:
        return table[norm]
    for prefix, rates in table.items():
        if norm == prefix.lower() or norm.startswith(prefix.lower()):
            return rates
    raise ValueError(f"Unknown model pricing for {model!r}.")


@dataclass(frozen=True)
class UsageSemantics:
    """Canonical 4-tuple semantic identity for persisted token usage counters."""

    usage_schema_version: int = 2
    source_format: str = "normalized_v1"
    cache_included_in_input: bool = False
    thinking_included_in_output: bool = False

    def as_tuple(self) -> tuple[int, str, bool, bool]:
        return (
            self.usage_schema_version,
            self.source_format,
            self.cache_included_in_input,
            self.thinking_included_in_output,
        )


USAGE_SOURCE_FORMATS: dict[str, tuple[bool, bool] | None] = {
    "normalized_v1": (False, False),
    "codex_jsonl_v1": (True, False),
    "agy_stream_json_v1": (False, True),
    "provider_explicit_v1": None,
}


def _resolve_usage_semantics(
    *,
    source_format: str,
    cache_included_in_input: bool | None = None,
    thinking_included_in_output: bool | None = None,
) -> UsageSemantics:
    if not isinstance(source_format, str) or source_format not in USAGE_SOURCE_FORMATS:
        raise ValueError(
            f"Unknown usage source_format {source_format!r}. "
            f"Expected one of: {sorted(USAGE_SOURCE_FORMATS)}."
        )
    if cache_included_in_input is not None and not isinstance(cache_included_in_input, bool):
        raise ValueError(
            f"cache_included_in_input must be a strict bool, got {cache_included_in_input!r}."
        )
    if thinking_included_in_output is not None and not isinstance(
        thinking_included_in_output, bool
    ):
        raise ValueError(
            "thinking_included_in_output must be a strict bool, "
            f"got {thinking_included_in_output!r}."
        )

    fixed_axes = USAGE_SOURCE_FORMATS[source_format]
    if fixed_axes is None:
        if cache_included_in_input is None or thinking_included_in_output is None:
            raise ValueError(
                "source_format='provider_explicit_v1' requires explicit boolean "
                "cache_included_in_input and thinking_included_in_output."
            )
        return UsageSemantics(
            usage_schema_version=2,
            source_format=source_format,
            cache_included_in_input=cache_included_in_input,
            thinking_included_in_output=thinking_included_in_output,
        )

    fixed_cache, fixed_think = fixed_axes
    if cache_included_in_input is not None and cache_included_in_input is not fixed_cache:
        raise ValueError(
            f"source_format={source_format!r} fixes cache_included_in_input={fixed_cache}, "
            f"got {cache_included_in_input!r}."
        )
    if (
        thinking_included_in_output is not None
        and thinking_included_in_output is not fixed_think
    ):
        raise ValueError(
            f"source_format={source_format!r} fixes "
            f"thinking_included_in_output={fixed_think}, got {thinking_included_in_output!r}."
        )
    return UsageSemantics(
        usage_schema_version=2,
        source_format=source_format,
        cache_included_in_input=fixed_cache,
        thinking_included_in_output=fixed_think,
    )


def normalize_usage_counters(
    input_tokens: int = 0,
    output_tokens: int = 0,
    thinking_tokens: int = 0,
    cache_read_tokens: int = 0,
    *,
    source_format: str = "normalized_v1",
    cache_included_in_input: bool | None = None,
    thinking_included_in_output: bool | None = None,
    total_tokens: int | None = None,
) -> tuple[int, int, int, int, UsageSemantics]:
    """Normalize raw token counters into billable uncached counts + diagnostic thinking."""
    for name, val in (
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("thinking_tokens", thinking_tokens),
        ("cache_read_tokens", cache_read_tokens),
    ):
        if not is_strict_int(val) or val < 0:
            raise ValueError(f"{name} must be a non-negative integer, got {val!r}.")
    if total_tokens is not None and (not is_strict_int(total_tokens) or total_tokens < 0):
        raise ValueError(f"total_tokens must be a non-negative integer, got {total_tokens!r}.")

    semantics = _resolve_usage_semantics(
        source_format=source_format,
        cache_included_in_input=cache_included_in_input,
        thinking_included_in_output=thinking_included_in_output,
    )

    if semantics.cache_included_in_input:
        if cache_read_tokens > input_tokens:
            raise ValueError(
                f"Invalid {source_format} usage: cache_read_tokens ({cache_read_tokens}) "
                f"> input_tokens ({input_tokens})."
            )
        billable_input = input_tokens - cache_read_tokens
        billable_cache_read = cache_read_tokens
    else:
        billable_input = input_tokens
        billable_cache_read = cache_read_tokens

    if semantics.thinking_included_in_output:
        if thinking_tokens > output_tokens:
            raise ValueError(
                f"Invalid {source_format} usage: thinking_tokens ({thinking_tokens}) "
                f"> output_tokens ({output_tokens})."
            )
        billable_output = output_tokens
        diagnostic_thinking = thinking_tokens
    else:
        billable_output = output_tokens + thinking_tokens
        diagnostic_thinking = thinking_tokens

    if source_format == "agy_stream_json_v1" and total_tokens is not None:
        if input_tokens + output_tokens != total_tokens:
            raise ValueError(
                f"Invalid agy_stream_json_v1 usage: input_tokens ({input_tokens}) + "
                f"output_tokens ({output_tokens}) != total_tokens ({total_tokens})."
            )

    return (
        billable_input,
        billable_cache_read,
        billable_output,
        diagnostic_thinking,
        semantics,
    )


def compute_usage_cost_usd(
    model: str,
    *,
    input_tokens: int = 0,
    output_tokens: int = 0,
    thinking_tokens: int = 0,
    cache_read_tokens: int = 0,
    pricing: dict[str, dict[str, float]] | None = None,
    source_format: str | None = None,
    cache_included_in_input: bool | None = None,
    thinking_included_in_output: bool | None = None,
    total_tokens: int | None = None,
) -> float:
    """Compute USD API-equivalent cost from token counts and pricing table."""
    rates = _resolve_pricing(model, pricing=pricing)
    if source_format is None:
        if (
            cache_included_in_input is not None
            or thinking_included_in_output is not None
            or total_tokens is not None
        ):
            raise ValueError(
                "cache_included_in_input, thinking_included_in_output, and total_tokens "
                "require explicit source_format."
            )
        bill_in = input_tokens
        bill_cache = cache_read_tokens
        bill_out = output_tokens + thinking_tokens
    else:
        bill_in, bill_cache, bill_out, _, _ = normalize_usage_counters(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            thinking_tokens=thinking_tokens,
            cache_read_tokens=cache_read_tokens,
            source_format=source_format,
            cache_included_in_input=cache_included_in_input,
            thinking_included_in_output=thinking_included_in_output,
            total_tokens=total_tokens,
        )
    in_cost = (bill_in * float(rates["input"])) / 1_000_000.0
    out_cost = (bill_out * float(rates["output"])) / 1_000_000.0
    cache_cost = (bill_cache * float(rates["cache_read"])) / 1_000_000.0
    return in_cost + out_cost + cache_cost


def _validate_usage_inputs(
    *,
    input_tokens: int,
    output_tokens: int,
    thinking_tokens: int,
    cache_read_tokens: int,
    counter_mode: str,
) -> None:
    for name, val in (
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("thinking_tokens", thinking_tokens),
        ("cache_read_tokens", cache_read_tokens),
    ):
        if not is_strict_int(val) or val < 0:
            raise ValueError(f"{name} must be a non-negative integer, got {val!r}.")
    if counter_mode not in {"cumulative", "delta"}:
        raise ValueError(f"counter_mode must be 'cumulative' or 'delta', got {counter_mode!r}.")


def _pause_usage_semantics_mismatch(
    ledger: dict[str, Any],
    *,
    reason: str,
    conversation_id: str,
    details: dict[str, Any] | None = None,
) -> tuple[float, int]:
    """Fail closed into PAUSED_USAGE_SEMANTICS_MISMATCH without mutating counters or spend."""
    if ledger.get("state") not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
        ledger["state"] = "PAUSED_USAGE_SEMANTICS_MISMATCH"
    payload = {"reason": reason, "conversation_id": conversation_id}
    if details:
        payload.update(details)
    _append_event(ledger, "USAGE_SEMANTICS_MISMATCH", payload)
    return 0.0, 2


def _collect_raw_log_keys(rec: dict[str, Any] | None) -> list[str]:
    """Return deduplicated non-empty attempt_raw_log_key history in insertion order."""
    if not isinstance(rec, dict):
        return []
    keys: list[str] = []
    raw_list = rec.get("attempt_raw_log_keys")
    if isinstance(raw_list, list):
        for item in raw_list:
            if isinstance(item, str):
                cleaned = item.strip()
                if cleaned and cleaned not in keys:
                    keys.append(cleaned)
    legacy_key = rec.get("attempt_raw_log_key")
    if isinstance(legacy_key, str):
        cleaned_legacy = legacy_key.strip()
        if cleaned_legacy and cleaned_legacy not in keys:
            keys.append(cleaned_legacy)
    return keys


def apply_usage_to_ledger_dict(
    ledger: dict[str, Any],
    *,
    model: str,
    input_tokens: int = 0,
    output_tokens: int = 0,
    thinking_tokens: int = 0,
    cache_read_tokens: int = 0,
    conversation_id: str | None = None,
    counter_mode: str = "cumulative",
    pricing: dict[str, dict[str, float]] | None = None,
    source_format: str | None = None,
    cache_included_in_input: bool | None = None,
    thinking_included_in_output: bool | None = None,
    total_tokens: int | None = None,
    provider_session_id: str | None = None,
    attempt_raw_log_key: str | None = None,
) -> tuple[float, int]:
    """Apply token usage in memory with dual-axis normalization, 4-tuple guard, and dedup."""
    _validate_usage_inputs(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        thinking_tokens=thinking_tokens,
        cache_read_tokens=cache_read_tokens,
        counter_mode=counter_mode,
    )
    if source_format is None and (
        cache_included_in_input is not None or thinking_included_in_output is not None
    ):
        raise ValueError(
            "cache_included_in_input and thinking_included_in_output require explicit source_format."
        )
    eff_source_format = source_format if source_format is not None else "normalized_v1"
    bill_in, bill_cache, bill_out, diag_think, semantics = normalize_usage_counters(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        thinking_tokens=thinking_tokens,
        cache_read_tokens=cache_read_tokens,
        source_format=eff_source_format,
        cache_included_in_input=cache_included_in_input,
        thinking_included_in_output=thinking_included_in_output,
        total_tokens=total_tokens,
    )
    _resolve_pricing(model, pricing=pricing)

    usage_map = ledger.setdefault("usage_by_conversation", {})
    conv_key = (conversation_id or "").strip()
    norm_sess_id = (
        provider_session_id.strip()
        if isinstance(provider_session_id, str) and provider_session_id.strip()
        else None
    )
    norm_raw_key = (
        attempt_raw_log_key.strip()
        if isinstance(attempt_raw_log_key, str) and attempt_raw_log_key.strip()
        else None
    )

    if conv_key:
        for other_key, other_rec in usage_map.items():
            if other_key == conv_key or not isinstance(other_rec, dict):
                continue
            other_sess = other_rec.get("provider_session_id")
            if (
                norm_sess_id is not None
                and isinstance(other_sess, str)
                and other_sess.strip() == norm_sess_id
            ):
                return _pause_usage_semantics_mismatch(
                    ledger,
                    reason="provider_session_id alias collision across conversation keys",
                    conversation_id=conv_key,
                    details={"existing_conv_key": other_key, "provider_session_id": norm_sess_id},
                )
            other_raw_keys = _collect_raw_log_keys(other_rec)
            if norm_raw_key is not None and norm_raw_key in other_raw_keys:
                return _pause_usage_semantics_mismatch(
                    ledger,
                    reason="attempt_raw_log_key alias collision across conversation keys",
                    conversation_id=conv_key,
                    details={"existing_conv_key": other_key, "attempt_raw_log_key": norm_raw_key},
                )

        prev = usage_map.get(conv_key)
        if prev is not None and not isinstance(prev, dict):
            return _pause_usage_semantics_mismatch(
                ledger,
                reason="Corrupt non-dict usage record for conversation key",
                conversation_id=conv_key,
            )

        if isinstance(prev, dict):
            prev_ver = prev.get("usage_schema_version")
            if prev_ver is not None and prev_ver != 1:
                if (
                    prev_ver != semantics.usage_schema_version
                    or not isinstance(prev.get("cache_included_in_input"), bool)
                    or not isinstance(prev.get("thinking_included_in_output"), bool)
                ):
                    return _pause_usage_semantics_mismatch(
                        ledger,
                        reason="Invalid or unsupported v2 semantic metadata on existing record",
                        conversation_id=conv_key,
                    )
                prev_tuple = (
                    prev_ver,
                    prev.get("source_format"),
                    prev.get("cache_included_in_input"),
                    prev.get("thinking_included_in_output"),
                )
                if prev_tuple != semantics.as_tuple():
                    return _pause_usage_semantics_mismatch(
                        ledger,
                        reason="4-tuple semantic mismatch on existing conversation",
                        conversation_id=conv_key,
                        details={
                            "existing_tuple": list(prev_tuple),
                            "incoming_tuple": list(semantics.as_tuple()),
                        },
                    )
                prev_in = int(prev.get("billable_input_tokens", prev.get("input_tokens", 0)))
                prev_cache = int(
                    prev.get("billable_cache_read_tokens", prev.get("cache_read_tokens", 0))
                )
                prev_out = int(prev.get("billable_output_tokens", prev.get("output_tokens", 0)))
                prev_diag_think = int(prev.get("diagnostic_thinking_tokens", 0))
                prev_billed = float(prev.get("billed_usd", 0.0))
                prev_sess_id = prev.get("provider_session_id")
                prev_raw_key = prev.get("attempt_raw_log_key")
                prev_raw_keys = _collect_raw_log_keys(prev)
                if counter_mode == "cumulative":
                    d_in = max(0, bill_in - prev_in)
                    d_cache = max(0, bill_cache - prev_cache)
                    d_out = max(0, bill_out - prev_out)
                    new_in = max(prev_in, bill_in)
                    new_cache = max(prev_cache, bill_cache)
                    new_out = max(prev_out, bill_out)
                    new_diag_think = max(prev_diag_think, diag_think)
                else:
                    d_in, d_cache, d_out = bill_in, bill_cache, bill_out
                    new_in = prev_in + bill_in
                    new_cache = prev_cache + bill_cache
                    new_out = prev_out + bill_out
                    new_diag_think = prev_diag_think + diag_think
            else:
                # Legacy v1 -> v2 continuation (Cases 1-4)
                prev_in = int(prev.get("input_tokens", 0))
                prev_cache = int(prev.get("cache_read_tokens", 0))
                prev_out = int(prev.get("output_tokens", 0))
                prev_think = int(prev.get("thinking_tokens", 0))
                prev_billed = float(prev.get("billed_usd", 0.0))
                prev_sess_id = prev.get("provider_session_id")
                prev_raw_key = prev.get("attempt_raw_log_key")
                prev_raw_keys = _collect_raw_log_keys(prev)
                if prev_think < 0:
                    return _pause_usage_semantics_mismatch(
                        ledger,
                        reason="Negative legacy thinking_tokens on existing v1 record",
                        conversation_id=conv_key,
                    )
                if prev_think > 0 and semantics.thinking_included_in_output:
                    # Case 4: ambiguous legacy thinking_tokens > 0 with inclusive incoming format
                    return _pause_usage_semantics_mismatch(
                        ledger,
                        reason=(
                            "Legacy v1 record with thinking_tokens > 0 cannot safely continue "
                            "with thinking_included_in_output=True"
                        ),
                        conversation_id=conv_key,
                        details={
                            "prev_thinking_tokens": prev_think,
                            "incoming_tuple": list(semantics.as_tuple()),
                        },
                    )
                # Case 1 (prev_think == 0, excl), Case 2 (prev_think == 0, incl),
                # Case 3 (prev_think > 0, excl -> migrated_prev_bill_out = prev_out + prev_think).
                migrated_prev_bill_out = prev_out + prev_think
                if counter_mode == "cumulative":
                    d_in = max(0, bill_in - prev_in)
                    d_cache = max(0, bill_cache - prev_cache)
                    d_out = max(0, bill_out - migrated_prev_bill_out)
                    new_in = max(prev_in, bill_in)
                    new_cache = max(prev_cache, bill_cache)
                    new_out = max(migrated_prev_bill_out, bill_out)
                    new_diag_think = diag_think
                else:
                    d_in, d_cache, d_out = bill_in, bill_cache, bill_out
                    new_in = prev_in + bill_in
                    new_cache = prev_cache + bill_cache
                    new_out = migrated_prev_bill_out + bill_out
                    new_diag_think = prev_think + diag_think
        else:
            prev_billed = 0.0
            prev_sess_id = None
            prev_raw_key = None
            prev_raw_keys = []
            d_in, d_cache, d_out = bill_in, bill_cache, bill_out
            new_in, new_cache, new_out = bill_in, bill_cache, bill_out
            new_diag_think = diag_think

        delta_usd = compute_usage_cost_usd(
            model,
            input_tokens=d_in,
            output_tokens=d_out,
            thinking_tokens=0,
            cache_read_tokens=d_cache,
            pricing=pricing,
        )
        eff_sess_id = norm_sess_id if norm_sess_id is not None else prev_sess_id
        eff_raw_key = norm_raw_key if norm_raw_key is not None else prev_raw_key
        eff_raw_keys = list(prev_raw_keys)
        if norm_raw_key is not None and norm_raw_key not in eff_raw_keys:
            eff_raw_keys.append(norm_raw_key)
        usage_map[conv_key] = {
            "model": model,
            "usage_schema_version": semantics.usage_schema_version,
            "source_format": semantics.source_format,
            "cache_included_in_input": semantics.cache_included_in_input,
            "thinking_included_in_output": semantics.thinking_included_in_output,
            "provider_session_id": eff_sess_id,
            "attempt_raw_log_key": eff_raw_key,
            "attempt_raw_log_keys": eff_raw_keys,
            "billable_input_tokens": new_in,
            "billable_cache_read_tokens": new_cache,
            "billable_output_tokens": new_out,
            "diagnostic_thinking_tokens": new_diag_think,
            "input_tokens": new_in,
            "cache_read_tokens": new_cache,
            "output_tokens": new_out,
            "thinking_tokens": 0,
            "billed_usd": round(prev_billed + delta_usd, 8),
        }
    else:
        delta_usd = compute_usage_cost_usd(
            model,
            input_tokens=bill_in,
            output_tokens=bill_out,
            thinking_tokens=0,
            cache_read_tokens=bill_cache,
            pricing=pricing,
        )

    ledger["spent_api_equiv_usd"] = round(float(ledger["spent_api_equiv_usd"]) + delta_usd, 8)
    committed = _refresh_budget_warning(ledger)
    limit = float(ledger["budget_limit_usd"])
    rc = 0
    if ledger.get("state") == "PAUSED_USAGE_SEMANTICS_MISMATCH":
        rc = 2
    elif round(committed, 8) > round(limit, 8):
        if ledger["state"] not in {"VERIFIED", "ESCALATE_TO_HUMAN"}:
            ledger["state"] = "PAUSED_BUDGET"
            rc = 2
        _append_event(
            ledger,
            "BUDGET_EXCEEDED_USAGE",
            {"committed_usd": committed, "limit_usd": limit},
        )
    return delta_usd, rc


def record_usage(
    ledger_path: Path,
    *,
    model: str,
    input_tokens: int = 0,
    output_tokens: int = 0,
    thinking_tokens: int = 0,
    cache_read_tokens: int = 0,
    conversation_id: str | None = None,
    counter_mode: str = "cumulative",
    pricing: dict[str, dict[str, float]] | None = None,
    source_format: str | None = None,
    cache_included_in_input: bool | None = None,
    thinking_included_in_output: bool | None = None,
    total_tokens: int | None = None,
    provider_session_id: str | None = None,
    attempt_raw_log_key: str | None = None,
) -> tuple[dict[str, Any], float, int]:
    """Record token usage with dual-axis normalization, 4-tuple guard, and deduplication."""
    _validate_usage_inputs(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        thinking_tokens=thinking_tokens,
        cache_read_tokens=cache_read_tokens,
        counter_mode=counter_mode,
    )

    with _ledger_lock(ledger_path):
        ledger = load_ledger(ledger_path)
        delta_usd, rc = apply_usage_to_ledger_dict(
            ledger,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            thinking_tokens=thinking_tokens,
            cache_read_tokens=cache_read_tokens,
            conversation_id=conversation_id,
            counter_mode=counter_mode,
            pricing=pricing,
            source_format=source_format,
            cache_included_in_input=cache_included_in_input,
            thinking_included_in_output=thinking_included_in_output,
            total_tokens=total_tokens,
            provider_session_id=provider_session_id,
            attempt_raw_log_key=attempt_raw_log_key,
        )
        save_ledger(ledger_path, ledger)
        return ledger, delta_usd, rc


def reserve_budget(
    ledger_path: Path,
    reservation_id: str,
    amount_usd: float,
) -> tuple[bool, dict[str, Any], int]:
    """Atomically reserve USD against remaining budget; pause on >100% exhaustion."""
    if not reservation_id.strip():
        raise ValueError("reservation_id must be non-empty.")
    valid_amt = _require_finite_number(amount_usd, "amount_usd")

    with _ledger_lock(ledger_path):
        ledger = load_ledger(ledger_path)
        if ledger["state"] in {
            "VERIFIED",
            "ESCALATE_TO_HUMAN",
            "PAUSED_USAGE_SEMANTICS_MISMATCH",
        }:
            return False, ledger, 2
        reservations = ledger.setdefault("active_reservations", {})
        other_reserved = sum(
            float(v) for k, v in reservations.items() if k != reservation_id
        )
        spent = float(ledger.get("spent_api_equiv_usd", 0.0))
        limit = float(ledger.get("budget_limit_usd", 0.0))
        projected = round(spent + other_reserved + valid_amt, 8)

        if projected > round(limit, 8):
            ledger["state"] = "PAUSED_BUDGET"
            _append_event(
                ledger,
                "BUDGET_RESERVATION_REJECTED",
                {
                    "reservation_id": reservation_id,
                    "projected_usd": projected,
                    "limit_usd": limit,
                },
            )
            save_ledger(ledger_path, ledger)
            return False, ledger, 2

        reservations[reservation_id] = valid_amt
        _refresh_budget_warning(ledger)
        _append_event(
            ledger,
            "BUDGET_RESERVED",
            {"reservation_id": reservation_id, "amount_usd": valid_amt},
        )
        save_ledger(ledger_path, ledger)
        return True, ledger, 0


def release_reservation(ledger_path: Path, reservation_id: str) -> dict[str, Any]:
    """Release an active budget reservation if present."""
    with _ledger_lock(ledger_path):
        ledger = load_ledger(ledger_path)
        reservations = ledger.setdefault("active_reservations", {})
        if reservation_id in reservations:
            reservations.pop(reservation_id)
            _append_event(ledger, "BUDGET_RELEASED", {"reservation_id": reservation_id})
            save_ledger(ledger_path, ledger)
        return ledger


def _canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize a dict deterministically for HMAC signing and verification."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


def _validate_worker_name(worker_name: Any) -> str | None:
    if not isinstance(worker_name, str) or not worker_name:
        return "worker_name must be a non-empty string."
    if not WORKER_NAME_RE.fullmatch(worker_name):
        return (
            f"Invalid worker_name {worker_name!r}: must match "
            f"{WORKER_NAME_RE.pattern!r}."
        )
    if worker_name in {"all", "coordinator"} or worker_name.startswith("coordinator-"):
        return f"Reserved worker_name {worker_name!r} is forbidden."
    return None


def _validate_g4_review_for_packet(
    g4_review_path: Path | None,
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    packet_sha256: str,
    base_sha: str,
    g4_invocations_by_sha: dict[str, Any] | None = None,
    last_g4_candidate_sha: str | None = None,
) -> str | None:
    if g4_review_path is None:
        return "g4_review_path is required when owner_override is False."
    resolved = g4_review_path.resolve(strict=False)
    if not resolved.is_file():
        return f"Missing g4_review_path at {resolved}."
    try:
        data = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return f"Invalid g4_review_path JSON ({resolved}): {exc}"
    if not isinstance(data, dict) or not data:
        return f"g4_review_path must be a non-empty JSON object ({resolved})."

    gate_status = data.get("review_gate_status")
    blocking_open = data.get("blocking_open_count")
    has_changes_requested = gate_status == "CHANGES_REQUESTED" or (
        is_strict_int(blocking_open) and int(blocking_open) >= 1
    )
    if not has_changes_requested:
        return (
            f"g4_review_path must report review_gate_status=='CHANGES_REQUESTED' "
            f"or blocking_open_count >= 1 ({resolved})."
        )

    if "root_task_id" in data and data.get("root_task_id") != root_task_id:
        return (
            f"g4_review_path root_task_id ({data.get('root_task_id')!r}) != "
            f"{root_task_id!r}."
        )
    if "task_id" in data and task_id and data.get("task_id") != task_id:
        return f"g4_review_path task_id ({data.get('task_id')!r}) != {task_id!r}."
    if "packet_version" in data and data.get("packet_version") != packet_version:
        return (
            f"g4_review_path packet_version ({data.get('packet_version')!r}) != "
            f"{packet_version!r}."
        )
    if "packet_sha256" in data and data.get("packet_sha256") != packet_sha256:
        return "g4_review_path packet_sha256 mismatch."
    if "base_sha" in data and data.get("base_sha") != base_sha:
        return f"g4_review_path base_sha ({data.get('base_sha')!r}) != {base_sha!r}."

    has_packet_sha_binding = (
        isinstance(data.get("packet_sha256"), str)
        and bool(data["packet_sha256"].strip())
        and data.get("packet_sha256") == packet_sha256
    )
    has_task_pair_binding = (
        isinstance(data.get("root_task_id"), str)
        and bool(data["root_task_id"].strip())
        and data.get("root_task_id") == root_task_id
        and isinstance(data.get("task_id"), str)
        and bool(data["task_id"].strip())
        and bool(task_id)
        and data.get("task_id") == task_id
    )
    rev_sha = data.get("revision_sha")
    inv_map = g4_invocations_by_sha if isinstance(g4_invocations_by_sha, dict) else {}
    has_rev_sha_binding = (
        isinstance(rev_sha, str)
        and bool(rev_sha.strip())
        and (
            rev_sha in inv_map
            or (
                isinstance(last_g4_candidate_sha, str)
                and bool(last_g4_candidate_sha.strip())
                and rev_sha == last_g4_candidate_sha
            )
        )
    )
    if not (has_packet_sha_binding or has_task_pair_binding or has_rev_sha_binding):
        return (
            f"g4_review_path lacks positive packet/candidate binding to current task "
            f"({resolved})."
        )
    return None


def _ensure_escalation_hmac_key(runs_dir: Path) -> bytes:
    """Atomically create or load the 32-random-byte hex HMAC key under runs_dir."""
    key_path = runs_dir / ".escalation-hmac.key"
    if key_path.is_symlink():
        raise ValueError(f"Refused symlink HMAC key path: {key_path}")
    with _ledger_lock(key_path):
        if key_path.is_symlink():
            raise ValueError(f"Refused symlink HMAC key path: {key_path}")
        if not key_path.is_file():
            raw_key = secrets.token_hex(32).encode("ascii")
            _atomic_write_bytes(key_path, raw_key)
        key_bytes = key_path.read_bytes().strip()
        if not key_bytes:
            raise ValueError(f"Empty escalation HMAC key at {key_path}.")
        return key_bytes


def mint_escalation_grant(
    ledger_path: Path,
    readiness_path: Path,
    packet_path: Path,
    worker_name: str,
    peer_model: str = "gemini-4-neon-medium",
    *,
    reserve_usd: float = 0.0,
    reservation_id: str | None = None,
    g4_review_path: Path | None = None,
    ttl_sec: int = 900,
    owner_override: bool = False,
    owner_override_reason: str | None = None,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
    now_utc: datetime | None = None,
) -> tuple[bool, dict[str, Any], int, str]:
    """Mint a bounded, single-use HMAC-signed Neon Peer escalation grant under lock."""
    root = (repo_root or REPO_ROOT).resolve()
    with _ledger_lock(ledger_path):
        return _mint_escalation_grant_locked(
            ledger_path,
            readiness_path,
            packet_path,
            worker_name,
            peer_model,
            reserve_usd=reserve_usd,
            reservation_id=reservation_id,
            g4_review_path=g4_review_path,
            ttl_sec=ttl_sec,
            owner_override=owner_override,
            owner_override_reason=owner_override_reason,
            root=root,
            policy_path=policy_path,
            now_utc=now_utc,
        )


def _mint_escalation_grant_locked(
    ledger_path: Path,
    readiness_path: Path,
    packet_path: Path,
    worker_name: str,
    peer_model: str,
    *,
    reserve_usd: float,
    reservation_id: str | None,
    g4_review_path: Path | None,
    ttl_sec: int,
    owner_override: bool,
    owner_override_reason: str | None,
    root: Path,
    policy_path: Path | None,
    now_utc: datetime | None,
) -> tuple[bool, dict[str, Any], int, str]:
    ledger = load_ledger(ledger_path, repo_root=root, policy_path=policy_path)
    root_task_id = _validate_safe_task_id(str(ledger["root_task_id"]), "root_task_id")

    # 1. Policy check: strict roles.peer_escalation.enable_escalated_peer is True
    effective_policy = (
        policy_path.resolve()
        if policy_path is not None
        else (root / "harness" / "model-policy.json").resolve()
    )
    if not effective_policy.is_file():
        return False, ledger, 2, f"Missing model-policy.json at {effective_policy}."
    try:
        policy_raw = effective_policy.read_bytes()
        policy_obj = json.loads(policy_raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, ledger, 2, f"Invalid model-policy.json ({effective_policy}): {exc}"
    if not isinstance(policy_obj, dict):
        return False, ledger, 2, "model-policy.json must be a JSON object."

    excluded_prefixes, current_policy_sha, policy_err = _load_policy_state(
        root, effective_policy
    )
    if policy_err:
        return False, ledger, 2, policy_err
    esc_models, esc_err = load_escalation_only_peer_models(root, effective_policy)
    if esc_err:
        return False, ledger, 2, esc_err

    roles = policy_obj.get("roles")
    esc_role = roles.get("peer_escalation") if isinstance(roles, dict) else None
    if not isinstance(esc_role, dict) or esc_role.get("enable_escalated_peer") is not True:
        return (
            False,
            ledger,
            2,
            "Policy roles.peer_escalation.enable_escalated_peer is not strictly True.",
        )

    # 2. Model check: peer_model in escalation_only_peer_models and not excluded
    if not isinstance(peer_model, str) or not peer_model.strip():
        return False, ledger, 2, "peer_model must be a non-empty string."
    peer_model_slug = normalize_model_slug(peer_model)
    excluded_slugs = tuple(normalize_model_slug(p) for p in excluded_prefixes if p.strip())
    if _is_model_excluded(peer_model, excluded_prefixes) or any(
        peer_model_slug.startswith(ps) for ps in excluded_slugs if ps
    ):
        return False, ledger, 2, f"peer_model {peer_model!r} is excluded by MOD-001."
    allowed_esc_slugs = {normalize_model_slug(m) for m in esc_models if m.strip()}
    if peer_model_slug not in allowed_esc_slugs:
        return (
            False,
            ledger,
            2,
            f"peer_model {peer_model!r} is not in escalation_only_peer_models.",
        )

    # 3. Ledger state + readiness.json + live packet.md SHA-256
    if ledger["state"] not in ESCALATION_MINT_ALLOWED_STATES:
        return (
            False,
            ledger,
            2,
            f"Cannot mint escalation grant in state {ledger['state']!r}.",
        )
    if not readiness_path.is_file():
        return False, ledger, 2, f"Missing readiness.json at {readiness_path}."
    try:
        readiness = json.loads(readiness_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, ledger, 2, f"Invalid readiness.json: {exc}"
    if not isinstance(readiness, dict):
        return False, ledger, 2, "readiness.json must be a JSON object."
    if readiness.get("status") != "VALID":
        return (
            False,
            ledger,
            2,
            f"readiness status is {readiness.get('status')!r}, expected 'VALID'.",
        )
    if readiness.get("root_task_id") != root_task_id:
        return (
            False,
            ledger,
            2,
            f"readiness root_task_id ({readiness.get('root_task_id')!r}) != {root_task_id!r}.",
        )
    ledger_task_id = str(ledger.get("task_id") or "").strip()
    readiness_task_id = readiness.get("task_id")
    if (
        not ledger_task_id
        or not isinstance(readiness_task_id, str)
        or not readiness_task_id.strip()
        or readiness_task_id.strip() != ledger_task_id
    ):
        return (
            False,
            ledger,
            2,
            f"readiness task_id ({readiness_task_id!r}) != {ledger_task_id!r}.",
        )
    if readiness.get("packet_version") != ledger["packet_version"]:
        return (
            False,
            ledger,
            2,
            f"readiness packet_version ({readiness.get('packet_version')!r}) != "
            f"{ledger['packet_version']!r}.",
        )
    base_sha = readiness.get("base_sha", "")
    if not is_hex_sha40(base_sha):
        return False, ledger, 2, f"Invalid readiness base_sha {base_sha!r}."
    ledger_base = str(ledger.get("base_sha") or "")
    if ledger_base and ledger_base != base_sha:
        return (
            False,
            ledger,
            2,
            f"readiness base_sha ({base_sha}) != ledger base_sha ({ledger_base}).",
        )
    if readiness.get("policy_sha256") and current_policy_sha and (
        readiness.get("policy_sha256") != current_policy_sha
    ):
        return False, ledger, 2, "Stale readiness.json: policy_sha256 mismatch."
    if not packet_path.is_file():
        return False, ledger, 2, f"Missing packet.md at {packet_path}."
    raw_packet = packet_path.read_bytes()
    if len(raw_packet) == 0 or not raw_packet.decode("utf-8", errors="replace").strip():
        return False, ledger, 2, f"Task packet at {packet_path} is empty."
    current_packet_sha = _sha256_bytes(raw_packet)
    if current_packet_sha != readiness.get("packet_sha256"):
        return False, ledger, 2, "Stale readiness.json: packet SHA-256 mismatch."

    # 4. Worker name validation
    worker_err = _validate_worker_name(worker_name)
    if worker_err:
        return False, ledger, 2, worker_err

    # 5. Escalation trigger & G4 review validation
    if not isinstance(owner_override, bool):
        return False, ledger, 2, "owner_override must be a strict bool."
    if owner_override:
        if not isinstance(owner_override_reason, str) or not owner_override_reason.strip():
            return (
                False,
                ledger,
                2,
                "owner_override=True requires a non-empty owner_override_reason.",
            )
    else:
        failed_in_pkt = int(ledger.get("failed_candidates_in_packet", 0))
        consec_failed = int(ledger.get("consecutive_failed_candidates", 0))
        effective_failed = max(failed_in_pkt, consec_failed)
        if effective_failed < 2:
            return (
                False,
                ledger,
                2,
                f"Escalation trigger not met: effective_failed={effective_failed} "
                f"(failed_candidates_in_packet={failed_in_pkt}, "
                f"consecutive_failed_candidates={consec_failed}) < 2.",
            )
        g4_err = _validate_g4_review_for_packet(
            g4_review_path,
            root_task_id=root_task_id,
            task_id=ledger_task_id,
            packet_version=int(ledger["packet_version"]),
            packet_sha256=current_packet_sha,
            base_sha=str(base_sha),
            g4_invocations_by_sha=ledger.get("g4_invocations_by_sha"),
            last_g4_candidate_sha=ledger.get("last_g4_candidate_sha"),
        )
        if g4_err:
            return False, ledger, 2, g4_err

    # 6. Budget & TTL validation
    if not is_strict_int(ttl_sec) or ttl_sec < 60 or ttl_sec > 3600:
        return False, ledger, 2, f"ttl_sec must be an integer in [60, 3600], got {ttl_sec!r}."
    if (
        isinstance(reserve_usd, bool)
        or not isinstance(reserve_usd, (int, float))
        or not math.isfinite(float(reserve_usd))
        or float(reserve_usd) <= 0.0
    ):
        return False, ledger, 2, f"reserve_usd must be finite > 0, got {reserve_usd!r}."
    valid_reserve = float(reserve_usd)

    if not isinstance(reservation_id, str) or not reservation_id.strip():
        return False, ledger, 2, "reservation_id must be a non-empty string."
    res_id_clean = reservation_id.strip()
    reservations = ledger.get("active_reservations", {})
    if res_id_clean in reservations:
        return False, ledger, 2, f"Reservation ID {res_id_clean!r} is already active."

    spent = float(ledger.get("spent_api_equiv_usd", 0.0))
    committed = round(spent + _active_reserved_usd(ledger), 8)
    limit = float(ledger["budget_limit_usd"])
    if round(committed + valid_reserve, 8) > round(limit, 8):
        return (
            False,
            ledger,
            2,
            f"Budget exceeded: committed ${committed:.4f} + reserve ${valid_reserve:.4f} "
            f"> limit ${limit:.4f}.",
        )

    # All preconditions passed: mint grant atomically before persisting reservation
    runs_dir = (root / "harness" / "runs").resolve()
    key_bytes = _ensure_escalation_hmac_key(runs_dir)

    grant_id = f"grant-{secrets.token_hex(12)}"
    grant_path = runs_dir / root_task_id / "escalation-grants" / f"{grant_id}.json"
    issued_dt = now_utc or _now_utc()
    if issued_dt.tzinfo is None:
        issued_dt = issued_dt.replace(tzinfo=UTC)
    else:
        issued_dt = issued_dt.astimezone(UTC)
    expires_dt = issued_dt + timedelta(seconds=int(ttl_sec))

    grant_core: dict[str, Any] = {
        "schema_version": 1,
        "grant_id": grant_id,
        "root_task_id": root_task_id,
        "task_id": ledger_task_id or root_task_id,
        "packet_version": int(ledger["packet_version"]),
        "packet_sha256": current_packet_sha,
        "base_sha": str(base_sha),
        "worker_name": worker_name,
        "allowed_model": peer_model_slug,
        "reservation_id": res_id_clean,
        "reserve_usd": valid_reserve,
        "ttl_sec": int(ttl_sec),
        "issued_at_utc": issued_dt.isoformat(),
        "expires_at_utc": expires_dt.isoformat(),
        "owner_override": owner_override,
        "owner_override_reason": (
            owner_override_reason.strip()
            if owner_override and isinstance(owner_override_reason, str)
            else None
        ),
        "g4_review_path": str(g4_review_path) if g4_review_path is not None else None,
    }
    hmac_hex = hmac.new(key_bytes, _canonical_json_bytes(grant_core), hashlib.sha256).hexdigest()
    grant_payload: dict[str, Any] = {
        **grant_core,
        "hmac_sha256": hmac_hex,
        "consumed_at_utc": None,
    }
    _atomic_write_json(grant_path, grant_payload)

    prev_state = str(ledger.get("state") or "")
    ledger["state"] = "ACTIVE_PEER_G1"
    ledger.setdefault("active_reservations", {})[res_id_clean] = valid_reserve
    _refresh_budget_warning(ledger)
    _append_event(
        ledger,
        "ESCALATION_GRANT_MINTED",
        {
            "grant_id": grant_id,
            "previous_state": prev_state,
            "new_state": "ACTIVE_PEER_G1",
            "worker_name": worker_name,
            "allowed_model": peer_model_slug,
            "reservation_id": res_id_clean,
            "reserve_usd": valid_reserve,
            "ttl_sec": int(ttl_sec),
            "expires_at_utc": grant_core["expires_at_utc"],
            "owner_override": owner_override,
        },
    )
    try:
        save_ledger(ledger_path, ledger)
    except Exception:
        if grant_path.exists():
            try:
                grant_path.unlink()
            except OSError:
                pass
        raise
    return True, ledger, 0, f"[ESCALATION_GRANT:{root_task_id}:{grant_id}]"


def _parse_strict_cli_bool(raw: str) -> bool:
    norm = raw.strip().lower()
    if norm == "true":
        return True
    if norm == "false":
        return False
    raise argparse.ArgumentTypeError(
        f"Expected 'true' or 'false', got {raw!r}."
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Durable S-L-P task state & budget runner.")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize or load ledger by root_task_id.")
    p_init.add_argument("--ledger", type=Path, required=True)
    p_init.add_argument("--root-task-id", required=True)
    p_init.add_argument("--task-id", default=None)
    p_init.add_argument("--packet-version", type=int, default=1)
    p_init.add_argument("--base-sha", default="")
    p_init.add_argument("--budget-usd", type=float, default=6.0)
    p_init.add_argument("--json", action="store_true")

    p_disp = sub.add_parser("check-dispatch", help="Validate G0.5 + model + breakers + budget.")
    p_disp.add_argument("--ledger", type=Path, required=True)
    p_disp.add_argument("--readiness", type=Path, required=True)
    p_disp.add_argument("--packet", type=Path, required=True)
    p_disp.add_argument("--peer-model", required=True)
    p_disp.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    p_disp.add_argument("--policy", type=Path, default=None)
    p_disp.add_argument("--reserve-usd", type=float, default=0.0)
    p_disp.add_argument("--reservation-id", default=None)
    p_disp.add_argument("--json", action="store_true")

    p_peer = sub.add_parser("record-peer", help="Record Peer signal, infra error, or SHA.")
    p_peer.add_argument("--ledger", type=Path, required=True)
    p_peer.add_argument("--signal", default=None)
    p_peer.add_argument("--raw-output", default=None)
    p_peer.add_argument("--status", default=None)
    p_peer.add_argument("--exit-code", type=int, default=0)
    p_peer.add_argument("--total-tokens", type=int, default=None)
    p_peer.add_argument("--error-message", default="")
    p_peer.add_argument("--candidate-sha", default=None)
    p_peer.add_argument("--readiness", type=Path, default=None)
    p_peer.add_argument("--packet", type=Path, default=None)
    p_peer.add_argument("--base-sha", default=None)
    p_peer.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    p_peer.add_argument("--json", action="store_true")

    p_gate = sub.add_parser("record-gate", help="Record G3/G4/G5 gate outcome.")
    p_gate.add_argument("--ledger", type=Path, required=True)
    p_gate.add_argument("--gate", required=True)
    p_gate.add_argument("--outcome", required=True)
    p_gate.add_argument("--candidate-sha", default=None)
    p_gate.add_argument("--json", action="store_true")

    p_rep = sub.add_parser("record-replan", help="Apply bumped packet_version replan.")
    p_rep.add_argument("--ledger", type=Path, required=True)
    p_rep.add_argument("--readiness", type=Path, required=True)
    p_rep.add_argument("--packet", type=Path, default=None)
    p_rep.add_argument("--human-approved", action="store_true")
    p_rep.add_argument("--max-total-candidates", type=int, default=None)
    p_rep.add_argument("--max-g4-rounds", type=int, default=None)
    p_rep.add_argument("--split-children", default=None)
    p_rep.add_argument("--split-reason", default=None)
    p_rep.add_argument("--repo-root", type=Path, default=None)
    p_rep.add_argument("--policy", type=Path, default=None)
    p_rep.add_argument("--json", action="store_true")

    p_use = sub.add_parser("record-usage", help="Record model token usage with deduplication.")
    p_use.add_argument("--ledger", type=Path, required=True)
    p_use.add_argument("--model", required=True)
    p_use.add_argument("--input-tokens", type=int, default=0)
    p_use.add_argument("--output-tokens", type=int, default=0)
    p_use.add_argument("--thinking-tokens", type=int, default=0)
    p_use.add_argument("--cache-read-tokens", type=int, default=0)
    p_use.add_argument("--conversation-id", default=None)
    p_use.add_argument("--counter-mode", choices=["cumulative", "delta"], default="cumulative")
    p_use.add_argument(
        "--source-format",
        choices=sorted(USAGE_SOURCE_FORMATS),
        default=None,
    )
    p_use.add_argument(
        "--cache-included-in-input",
        type=_parse_strict_cli_bool,
        default=None,
    )
    p_use.add_argument(
        "--thinking-included-in-output",
        type=_parse_strict_cli_bool,
        default=None,
    )
    p_use.add_argument("--total-tokens", type=int, default=None)
    p_use.add_argument("--provider-session-id", default=None)
    p_use.add_argument("--attempt-raw-log-key", default=None)
    p_use.add_argument("--json", action="store_true")

    p_res = sub.add_parser("reserve-budget", help="Reserve USD against task budget.")
    p_res.add_argument("--ledger", type=Path, required=True)
    p_res.add_argument("--reservation-id", required=True)
    p_res.add_argument("--amount-usd", type=float, required=True)
    p_res.add_argument("--json", action="store_true")

    p_rel = sub.add_parser("release-reservation", help="Release an active budget reservation.")
    p_rel.add_argument("--ledger", type=Path, required=True)
    p_rel.add_argument("--reservation-id", required=True)
    p_rel.add_argument("--json", action="store_true")

    p_stat = sub.add_parser("status", help="Inspect current ledger state.")
    p_stat.add_argument("--ledger", type=Path, required=True)
    p_stat.add_argument("--json", action="store_true")

    p_mint = sub.add_parser(
        "mint-escalation-grant",
        help="Mint a bounded, single-use Neon Peer escalation grant.",
    )
    p_mint.add_argument("--ledger", type=Path, required=True)
    p_mint.add_argument("--readiness", type=Path, required=True)
    p_mint.add_argument("--packet", type=Path, required=True)
    p_mint.add_argument("--worker-name", required=True)
    p_mint.add_argument("--peer-model", default="gemini-4-neon-medium")
    p_mint.add_argument("--reserve-usd", type=float, required=True)
    p_mint.add_argument("--reservation-id", required=True)
    p_mint.add_argument("--g4-review", "--g4-review-path", dest="g4_review_path", type=Path, default=None)
    p_mint.add_argument("--ttl-sec", type=int, default=900)
    p_mint.add_argument("--owner-override", action="store_true")
    p_mint.add_argument("--owner-override-reason", default=None)
    p_mint.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    p_mint.add_argument("--policy", type=Path, default=None)
    p_mint.add_argument("--json", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        return _dispatch_cli(args)
    except (ValueError, FileNotFoundError) as exc:
        print(f"[task_runner] ERROR: {exc}", file=sys.stderr)
        return 2


def _dispatch_cli(args: argparse.Namespace) -> int:
    cmd = args.command

    if cmd == "init":
        ledger = init_or_load_ledger(
            args.ledger,
            root_task_id=args.root_task_id,
            task_id=args.task_id,
            packet_version=args.packet_version,
            base_sha=args.base_sha,
            budget_usd=args.budget_usd,
        )
        if args.json:
            print(json.dumps(ledger, indent=2, allow_nan=False))
        else:
            print(f"[task_runner] state={ledger['state']} root_task_id={ledger['root_task_id']}")
        return 0

    if cmd == "check-dispatch":
        ok, ledger, rc, msg = check_dispatch(
            args.ledger,
            args.readiness,
            args.packet,
            args.peer_model,
            repo_root=args.repo_root,
            policy_path=args.policy,
            reserve_usd=args.reserve_usd,
            reservation_id=args.reservation_id,
        )
        if args.json:
            print(
                json.dumps(
                    {"allowed": ok, "message": msg, "ledger": ledger},
                    indent=2,
                    allow_nan=False,
                )
            )
        else:
            print(f"[task_runner] allowed={ok} state={ledger['state']} msg={msg}")
        return rc

    if cmd == "record-peer":
        outcome, ledger, rc = record_peer_outcome(
            args.ledger,
            signal=args.signal,
            raw_output=args.raw_output,
            status=args.status,
            exit_code=args.exit_code,
            total_tokens=args.total_tokens,
            error_message=args.error_message,
            candidate_sha=args.candidate_sha,
            readiness_path=args.readiness,
            packet_path=args.packet,
            base_sha=args.base_sha,
            repo_root=args.repo_root,
        )
        if args.json:
            print(json.dumps({"outcome": outcome, "ledger": ledger}, indent=2, allow_nan=False))
        else:
            print(f"[task_runner] outcome={outcome} state={ledger['state']}")
        return rc

    if cmd == "record-gate":
        ledger, rc = record_gate_outcome(
            args.ledger,
            gate=args.gate,
            outcome=args.outcome,
            candidate_sha=args.candidate_sha,
        )
        if args.json:
            print(json.dumps(ledger, indent=2))
        else:
            print(f"[task_runner] state={ledger['state']}")
        return rc

    if cmd == "record-replan":
        parsed_split_children: list[str] | None = None
        if args.split_children is not None:
            parsed_split_children = [
                part.strip() for part in str(args.split_children).split(",") if part.strip()
            ]
        ledger, rc, msg = record_replan(
            args.ledger,
            args.readiness,
            packet_path=args.packet,
            human_approved=args.human_approved,
            max_total_candidates=args.max_total_candidates,
            max_g4_rounds=args.max_g4_rounds,
            split_children=parsed_split_children,
            split_reason=args.split_reason,
            repo_root=args.repo_root,
            policy_path=args.policy,
        )
        if args.json:
            print(json.dumps({"message": msg, "ledger": ledger}, indent=2))
        else:
            print(f"[task_runner] state={ledger['state']} msg={msg}")
        return rc

    if cmd == "record-usage":
        if args.source_format is None:
            if (
                args.cache_included_in_input is not None
                or args.thinking_included_in_output is not None
                or args.total_tokens is not None
            ):
                raise ValueError(
                    "--cache-included-in-input, --thinking-included-in-output, and "
                    "--total-tokens require explicit --source-format."
                )
            if args.thinking_tokens > 0:
                raise ValueError(
                    "record-usage with --thinking-tokens > 0 requires explicit --source-format."
                )
            effective_source_format = "normalized_v1"
        else:
            effective_source_format = args.source_format
        ledger, delta_usd, rc = record_usage(
            args.ledger,
            model=args.model,
            input_tokens=args.input_tokens,
            output_tokens=args.output_tokens,
            thinking_tokens=args.thinking_tokens,
            cache_read_tokens=args.cache_read_tokens,
            conversation_id=args.conversation_id,
            counter_mode=args.counter_mode,
            source_format=effective_source_format,
            cache_included_in_input=args.cache_included_in_input,
            thinking_included_in_output=args.thinking_included_in_output,
            total_tokens=args.total_tokens,
            provider_session_id=args.provider_session_id,
            attempt_raw_log_key=args.attempt_raw_log_key,
        )
        if args.json:
            print(json.dumps({"delta_usd": delta_usd, "ledger": ledger}, indent=2))
        else:
            print(
                f"[task_runner] delta_usd={delta_usd:.6f} "
                f"spent={ledger['spent_api_equiv_usd']:.6f} state={ledger['state']}"
            )
        return rc

    if cmd == "reserve-budget":
        ok, ledger, rc = reserve_budget(args.ledger, args.reservation_id, args.amount_usd)
        if args.json:
            print(json.dumps({"reserved": ok, "ledger": ledger}, indent=2))
        else:
            print(f"[task_runner] reserved={ok} state={ledger['state']}")
        return rc

    if cmd == "release-reservation":
        ledger = release_reservation(args.ledger, args.reservation_id)
        if args.json:
            print(json.dumps(ledger, indent=2))
        else:
            print(f"[task_runner] state={ledger['state']}")
        return 0

    if cmd == "status":
        ledger = load_ledger(args.ledger)
        if args.json:
            print(json.dumps(ledger, indent=2))
        else:
            print(f"[task_runner] state={ledger['state']} root_task_id={ledger['root_task_id']}")
        return 0

    if cmd == "mint-escalation-grant":
        ok, ledger, rc, msg = mint_escalation_grant(
            args.ledger,
            args.readiness,
            args.packet,
            args.worker_name,
            args.peer_model,
            reserve_usd=args.reserve_usd,
            reservation_id=args.reservation_id,
            g4_review_path=args.g4_review_path,
            ttl_sec=args.ttl_sec,
            owner_override=args.owner_override,
            owner_override_reason=args.owner_override_reason,
            repo_root=args.repo_root,
            policy_path=args.policy,
        )
        if args.json:
            print(
                json.dumps(
                    {
                        "minted": ok,
                        "token": msg if ok else None,
                        "message": msg,
                        "ledger": ledger,
                    },
                    indent=2,
                    allow_nan=False,
                )
            )
        else:
            print(f"[task_runner] minted={ok} state={ledger['state']} msg={msg}")
        return rc

    return 2


if __name__ == "__main__":
    sys.exit(main())
