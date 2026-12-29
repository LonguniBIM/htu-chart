"""Immutable gate receipt generator and final task adjudicator.

Implements pstack-codex-room.md §7 (immutable receipts with artifact SHA-256)
and test-required.md §§5, 7, 8, 9 (RED->GREEN bugfix proof, 2-pass review
consolidation, verifier gate, and VERIFIED/FAILED/BLOCKED verdict table).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
from collections.abc import Sequence
from contextlib import ExitStack, suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from harness.scripts import task_runner
    from harness.scripts.codex_room_review import (
        HEX_SHA40_RE,
        _extract_packet_prior_g4_shas,
        _is_critical_prop_firm_or_secret_finding,
    )
    from harness.scripts.codex_room_sync import is_excluded_model, load_model_policy
    from harness.scripts.red_proof_verifier import (
        ENV_OR_IMPORT_ERROR_MARKERS,
        verify_red_proof_in_frozen_trees,
    )
    from harness.scripts.schema_utils import (
        cleanup_readonly_tree,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_bool,
        is_strict_int,
        resolve_git_toplevel,
        run_managed_cmd,
    )
except ImportError:
    import task_runner
    from codex_room_review import (
        HEX_SHA40_RE,
        _extract_packet_prior_g4_shas,
        _is_critical_prop_firm_or_secret_finding,
    )
    from codex_room_sync import is_excluded_model, load_model_policy
    from red_proof_verifier import (
        ENV_OR_IMPORT_ERROR_MARKERS,
        verify_red_proof_in_frozen_trees,
    )
    from schema_utils import (
        cleanup_readonly_tree,
        is_hex_sha40,
        is_reparse_or_symlink,
        is_strict_bool,
        is_strict_int,
        resolve_git_toplevel,
        run_managed_cmd,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]

VALID_SEVERITIES = frozenset({"critical", "high", "medium", "low", "info"})
BLOCKING_SEVERITIES = frozenset({"critical", "high", "medium"})
EVIDENCE_REF_RE = re.compile(r"^(?P<path>[^\s:]+):(?P<start>\d+)(?:-(?P<end>\d+))?$")
HEX_SHA64_RE = re.compile(r"^[0-9a-f]{64}$")
EXTRA_RECEIPT_PRIOR_G4_EVENTS = frozenset({"G4_BLOCKED"})


def _sha256_file(path: Path | None) -> str | None:
    if not path or not path.is_file():
        return None
    return hashlib.sha256(path.read_bytes()).hexdigest()


SAFE_STRIP_ENV_KEYS = frozenset(
    {
        "PYTHONPATH",
        "VIRTUAL_ENV",
        "PYTHONUNBUFFERED",
        "PYTHONDONTWRITEBYTECODE",
        "NO_COLOR",
        "FORCE_COLOR",
        "TERM",
    }
)


def _strip_quotes(tok: str) -> str:
    if len(tok) >= 2 and ((tok[0] == '"' and tok[-1] == '"') or (tok[0] == "'" and tok[-1] == "'")):
        return tok[1:-1]
    return tok


def _normalize_dir_arg(raw: str) -> str:
    d = raw.strip().replace("\\", "/")
    if re.fullmatch(r"/+", d):
        return "/"
    if re.fullmatch(r"[A-Za-z]:/+", d):
        return f"{d[0].upper()}:/"
    stripped = d.rstrip("/")
    if stripped.startswith("./") and len(stripped) > 2:
        stripped = stripped[2:]
    return stripped or "."


def _extract_test_target(command_text: str) -> str:
    try:
        raw_tokens = shlex.split(command_text.strip(), posix=False)
    except ValueError:
        raw_tokens = command_text.strip().split()
    tokens = [_strip_quotes(t) for t in raw_tokens if t.strip()]

    preserved_env: list[str] = []
    idx = 0
    while idx < len(tokens):
        env_match = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]*)=(.*)", tokens[idx])
        if not env_match:
            break
        if env_match.group(1) not in SAFE_STRIP_ENV_KEYS:
            preserved_env.append(tokens[idx])
        idx += 1

    if idx < len(tokens) and Path(tokens[idx]).name.lower() in {"uv", "uv.exe"}:
        idx += 1
        if idx < len(tokens) and tokens[idx] == "run":
            idx += 1
        while idx < len(tokens):
            if tokens[idx] in {"--directory", "-C"} and idx + 1 < len(tokens):
                norm_dir = _normalize_dir_arg(tokens[idx + 1])
                preserved_env.extend(["--directory", norm_dir])
                idx += 2
                continue
            if tokens[idx].startswith(("--directory=", "-C=")):
                dir_val = _normalize_dir_arg(tokens[idx].split("=", 1)[1])
                preserved_env.extend(["--directory", dir_val])
                idx += 1
                continue
            break

    if idx < len(tokens) and Path(tokens[idx]).name.lower() in {"python", "python3", "python.exe", "py", "py.exe"}:
        idx += 1
        if idx + 1 < len(tokens) and tokens[idx] == "-m":
            idx += 1

    if idx < len(tokens) and Path(tokens[idx]).name.lower() in {"pytest", "pytest.exe"}:
        idx += 1

    kept: list[str] = [*preserved_env]
    verbosity_flags = {"-q", "--quiet", "-v", "-vv", "-vvv", "--verbose", "-s", "--no-header", "-ra", "-rx", "-rA"}
    while idx < len(tokens):
        tok = tokens[idx]
        if tok in verbosity_flags or tok.startswith(("--tb=", "--capture=", "--color=")):
            idx += 1
            continue
        if tok in {"--tb", "--capture", "--color"}:
            idx += 2
            continue
        if tok in {"-k", "-m"} and idx + 1 < len(tokens):
            kept.append(tok)
            kept.append(tokens[idx + 1])
            idx += 2
            continue
        kept.append(tok.replace("\\", "/"))
        idx += 1

    return " ".join(kept) if kept else " ".join(tokens)


def _validate_red_proof(
    red_proof: dict[str, Any] | None,
    *,
    base_sha: str,
    candidate_sha: str,
) -> tuple[bool, str]:
    if not isinstance(red_proof, dict):
        return False, "BLOCKED — chưa chứng minh được regression trên phiên bản còn lỗi (missing red_proof)."

    red_exit = red_proof.get("red_exit_code")
    green_exit = red_proof.get("green_exit_code")
    red_sha = red_proof.get("red_sha")
    green_sha = red_proof.get("green_sha")
    reason = str(red_proof.get("red_failure_reason", "")).strip()

    if not is_strict_int(red_exit) or red_exit == 0:
        return False, "BLOCKED — chưa chứng minh được regression trên phiên bản còn lỗi (red_exit_code must be non-zero int)."
    if not reason:
        return False, "BLOCKED — chưa chứng minh được regression trên phiên bản còn lỗi (missing failure reason)."
    lowered = reason.lower()
    if any(marker in lowered for marker in ENV_OR_IMPORT_ERROR_MARKERS):
        return False, f"BLOCKED — chưa chứng minh được regression trên phiên bản còn lỗi (invalid RED reason: {reason})."
    if not is_hex_sha40(red_sha):
        return False, f"BLOCKED — chưa chứng minh được regression trên phiên bản còn lỗi (invalid red_sha {red_sha!r})."
    if red_sha != base_sha:
        return False, f"BLOCKED — red_sha ({red_sha}) does not match base_sha ({base_sha})."
    if not is_hex_sha40(green_sha):
        return False, f"BLOCKED — missing or invalid green_sha ({green_sha!r})."
    if green_sha != candidate_sha:
        return False, f"BLOCKED — GREEN test ran on mismatched SHA ({green_sha} != {candidate_sha})."
    if not is_strict_int(green_exit):
        return False, f"BLOCKED — green_exit_code must be an integer, got {green_exit!r}."
    if green_exit != 0:
        return False, f"FAILED — regression test failed after fix (green_exit_code={green_exit})."

    if "red_test_command" in red_proof or "green_test_command" in red_proof:
        red_cmd = red_proof.get("red_test_command")
        green_cmd = red_proof.get("green_test_command")
        if not isinstance(red_cmd, str) or not red_cmd.strip() or not isinstance(green_cmd, str) or not green_cmd.strip():
            return False, "BLOCKED — red_test_command and green_test_command must both be non-empty strings."
        if _extract_test_target(red_cmd) != _extract_test_target(green_cmd):
            return False, "BLOCKED — red_test_command and green_test_command target different tests."

    return True, f"RED on {red_sha[:12]} (exit={red_exit}: {reason}) -> GREEN on {candidate_sha[:12]} (exit=0)"


def _validate_dispositions(
    dispositions: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], str | None]:
    """Validate dispositions payload structure and enforce unique non-empty string IDs."""
    if dispositions is None:
        return [], None
    if not isinstance(dispositions, dict):
        return [], "Dispositions payload must be a JSON object."
    raw_disps = dispositions.get("dispositions", [])
    if not isinstance(raw_disps, list):
        return [], "Dispositions 'dispositions' field must be a list."
    seen_ids: set[str] = set()
    validated: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_disps):
        if not isinstance(item, dict):
            return [], f"Malformed non-dict disposition at index {idx}."
        raw_id = item.get("id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            return [], f"Disposition at index {idx} must have a non-empty string 'id'."
        fid = raw_id.strip()
        if fid in seen_ids:
            return [], f"Duplicate disposition id {fid!r}."
        seen_ids.add(fid)
        validated.append(item)
    return validated, None


def _finding_ids(finding: dict[str, Any]) -> list[str]:
    raw_id = str(finding.get("id", "")).strip()
    raw_src = finding.get("source_ids")
    src_ids = [str(s).strip() for s in raw_src] if isinstance(raw_src, list) else []
    return [cid for cid in (raw_id, *src_ids) if cid]


def _finding_identity_key(finding: dict[str, Any]) -> tuple[str, str, str]:
    raw_file = str(finding.get("file", "")).replace("\\", "/").strip()
    if raw_file.startswith("./"):
        raw_file = raw_file[2:]
    raw_cat = str(finding.get("category", "")).strip().lower()
    raw_title = re.sub(r"\s+", " ", str(finding.get("title", "")).strip().lower())
    return (raw_file, raw_cat, raw_title)


def _is_blocking_finding(finding: dict[str, Any]) -> bool:
    status = str(finding.get("status", "")).strip().upper()
    if status == "UNSUPPORTED":
        repro_res = finding.get("reproduction_result")
        if (
            finding.get("blocking") is False
            and isinstance(repro_res, dict)
            and repro_res.get("verified") is False
        ):
            return False
        return True
    if status == "DEFERRED_BACKLOG":
        if (
            finding.get("blocking") is False
            and isinstance(finding.get("reproduction"), dict)
            and not _is_critical_prop_firm_or_secret_finding(finding)
        ):
            return False
        return True
    sev = str(finding.get("severity", "")).lower()
    return (sev in BLOCKING_SEVERITIES) or (finding.get("blocking") is True)


def _is_valid_prior_review(
    review_obj: Any,
    expected_sha: str,
    excluded_prefixes: tuple[str, ...],
) -> bool:
    if not isinstance(review_obj, dict) or review_obj.get("revision_sha") != expected_sha:
        return False
    rev_model = review_obj.get("review_model")
    if isinstance(rev_model, str) and rev_model.strip() and is_excluded_model(rev_model, excluded_prefixes):
        return False
    passes = review_obj.get("passes_completed")
    if review_obj.get("qualified") is False:
        return False
    if not is_strict_int(passes) or passes < 2:
        return False
    independent = review_obj.get("independent_contexts")
    if not is_strict_bool(independent) or independent is not True:
        return False
    gate_status = review_obj.get("review_gate_status")
    if gate_status is not None and gate_status not in {"PASSED", "CHANGES_REQUESTED"}:
        return False
    return isinstance(review_obj.get("consolidated_findings"), list)


def _discover_prior_reviews(attempt_roots: list[Path] | None) -> dict[str, list[dict[str, Any]]]:
    discovered: dict[str, list[dict[str, Any]]] = {}
    if not attempt_roots:
        return discovered
    seen_roots: set[Path] = set()
    for raw_dir in attempt_roots:
        resolved_dir = raw_dir.resolve()
        if resolved_dir in seen_roots or not resolved_dir.is_dir():
            continue
        seen_roots.add(resolved_dir)
        for child in sorted(resolved_dir.iterdir()):
            if not child.is_dir():
                continue
            rev_path = child / "consolidated-review.json"
            if not rev_path.is_file():
                continue
            try:
                loaded = json.loads(rev_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(loaded, dict):
                continue
            rev_sha = loaded.get("revision_sha")
            if is_hex_sha40(rev_sha):
                discovered.setdefault(rev_sha, []).append(loaded)
    return discovered


def _validate_refuted_disposition(
    fid_label: Any,
    disp_item: dict[str, Any],
    candidate_sha: str,
    repo_root: Path,
) -> tuple[dict[str, Any] | None, str | None]:
    rationale = str(disp_item.get("rationale", "")).strip()
    evidence_ref = str(disp_item.get("evidence_ref", "")).strip()
    if not rationale or not evidence_ref:
        return None, f"{fid_label}: REFUTED_WITH_EVIDENCE requires rationale and evidence_ref"
    ref_ok, ref_err = _verify_evidence_ref(evidence_ref, candidate_sha, repo_root)
    if not ref_ok:
        return None, f"{fid_label}: {ref_err}"
    return {"id": fid_label, "status": "REFUTED_WITH_EVIDENCE", "evidence_ref": evidence_ref}, None


def _has_refuted_current_blocking(review_summary: dict[str, Any] | None) -> bool:
    if not isinstance(review_summary, dict):
        return False
    resolved_list = review_summary.get("resolved_blocking")
    if not isinstance(resolved_list, list):
        return False
    return any(
        isinstance(item, dict) and item.get("status") == "REFUTED_WITH_EVIDENCE"
        for item in resolved_list
    )


def _resolve_attempt_roots(
    *,
    task_id: str,
    active_root: Path,
    ledger_data: dict[str, Any] | None = None,
    expected_root_task_id: str | None = None,
) -> tuple[str, list[Path], list[str]]:
    blockers: list[str] = []
    tracker_id = expected_root_task_id or task_id
    if isinstance(ledger_data, dict):
        bind_err = task_runner.validate_ledger_task_binding(
            ledger_data,
            task_id=task_id,
            expected_root_task_id=expected_root_task_id,
        )
        if bind_err:
            blockers.append(bind_err)
        if isinstance(ledger_data.get("root_task_id"), str) and ledger_data["root_task_id"]:
            tracker_id = str(ledger_data["root_task_id"])

    try:
        task_runner._validate_safe_task_id(tracker_id, "root_task_id")
    except ValueError as exc:
        blockers.append(f"Invalid root_task_id for tracker binding: {exc}")
        tracker_id = task_id

    attempt_roots = [active_root / "harness" / "runs" / task_id / "attempts"]
    if tracker_id != task_id:
        attempt_roots.append(active_root / "harness" / "runs" / tracker_id / "attempts")
    for sib_dir in task_runner.discover_child_runs_for_root(
        tracker_id, repo_root=active_root, exclude_ids={tracker_id, task_id}
    ):
        sib_attempts = sib_dir / "attempts"
        if sib_attempts not in attempt_roots:
            attempt_roots.append(sib_attempts)
    return tracker_id, attempt_roots, blockers


def _verify_evidence_ref(evidence_ref: str, candidate_sha: str, repo_root: Path) -> tuple[bool, str]:
    match = EVIDENCE_REF_RE.fullmatch(evidence_ref.strip())
    if not match:
        return False, f"invalid evidence_ref format {evidence_ref!r} (expected '<repo_rel_path>:<line>' or '<path>:<start>-<end>')"

    raw_path = match.group("path").replace("\\", "/")
    line_start = int(match.group("start"))
    line_end = int(match.group("end") or line_start)
    if line_start < 1 or line_end < line_start:
        return False, f"invalid line range {line_start}-{line_end} in {evidence_ref!r}"

    rel_parts = Path(raw_path).parts
    if raw_path.startswith("/") or ".." in rel_parts or ":" in raw_path:
        return False, f"unsafe evidence_ref path {raw_path!r}"

    try:
        git_top = resolve_git_toplevel(repo_root, timeout_sec=60.0)
    except (ValueError, TimeoutError) as exc:
        return False, f"evidence_ref requires a valid git repository: {exc}"

    try:
        cat = run_managed_cmd(["git", "-C", str(git_top), "cat-file", "-e", f"{candidate_sha}^{{commit}}"], timeout_sec=60.0)
    except subprocess.TimeoutExpired:
        return False, f"git timed out checking commit {candidate_sha[:12]}"
    if cat.returncode != 0:
        return False, f"evidence_ref commit {candidate_sha[:12]} does not exist in git repository"

    try:
        obj_type = run_managed_cmd(
            ["git", "-C", str(git_top), "cat-file", "-t", f"{candidate_sha}:{raw_path}"],
            timeout_sec=60.0,
        )
    except subprocess.TimeoutExpired:
        return False, f"git timed out checking object type for {raw_path!r}"
    if obj_type.returncode != 0 or obj_type.stdout.strip() != "blob":
        return False, f"evidence_ref {raw_path!r} does not point to a file blob at commit {candidate_sha[:12]}"

    try:
        blob = run_managed_cmd(
            ["git", "-C", str(git_top), "show", f"{candidate_sha}:{raw_path}"],
            timeout_sec=60.0,
        )
    except subprocess.TimeoutExpired:
        return False, f"git timed out reading {raw_path!r} at commit {candidate_sha[:12]}"
    if blob.returncode != 0:
        return False, f"evidence_ref file {raw_path!r} does not exist at commit {candidate_sha[:12]}"
    total_lines = len(blob.stdout.splitlines())

    if line_end > total_lines:
        return False, f"evidence_ref line {line_end} exceeds {raw_path} line count ({total_lines})"
    return True, ""


def _evaluate_review_gate(
    review_data: dict[str, Any] | None,
    candidate_sha: str,
    dispositions: dict[str, Any] | None,
    repo_root: Path = REPO_ROOT,
    excluded_prefixes: tuple[str, ...] = (),
    prior_reviews: list[dict[str, Any]] | None = None,
    attempt_roots: list[Path] | None = None,
    ledger_data: dict[str, Any] | None = None,
) -> tuple[str, list[str], dict[str, Any]]:
    if not isinstance(review_data, dict):
        return "BLOCKED", ["Missing consolidated Codex Room review JSON."], {"passes_completed": 0}

    rev_model = review_data.get("review_model")
    if isinstance(rev_model, str) and rev_model.strip() and is_excluded_model(
        rev_model, excluded_prefixes
    ):
        return (
            "BLOCKED",
            [f"Review model {rev_model!r} is excluded by model-policy.json (MOD-001)."],
            {"passes_completed": review_data.get("passes_completed", 0), "review_model": rev_model},
        )

    passes = review_data.get("passes_completed", 0)
    independent = review_data.get("independent_contexts")
    rev_sha = review_data.get("revision_sha")
    gate_status = review_data.get("review_gate_status")

    if review_data.get("qualified") is False:
        return (
            "BLOCKED",
            [
                "Review report is marked qualified=false (e.g. --consolidate-only or unqualified "
                "codex pass) and cannot satisfy G4."
            ],
            {"passes_completed": passes, "revision_sha": rev_sha, "qualified": False},
        )
    if not is_strict_int(passes) or passes < 2:
        return "BLOCKED", [f"Review gate requires integer passes_completed >= 2, got {passes!r}."], {"passes_completed": passes}
    if not is_strict_bool(independent) or independent is not True:
        return "BLOCKED", [f"Review passes did not run in independent contexts (got {independent!r})."], {"passes_completed": passes}
    if not is_hex_sha40(rev_sha) or rev_sha != candidate_sha:
        return (
            "BLOCKED",
            [f"Review revision_sha mismatch ({rev_sha!r} != {candidate_sha!r}); stale or invalid review cannot approve."],
            {"passes_completed": passes, "revision_sha": rev_sha},
        )
    if gate_status not in {"PASSED", "CHANGES_REQUESTED"}:
        err_list = list(review_data.get("errors", [])) if isinstance(review_data.get("errors"), list) else []
        if not err_list:
            err_list = [f"Review gate status must be PASSED or CHANGES_REQUESTED, got {gate_status!r}."]
        return "BLOCKED", err_list, {"passes_completed": passes, "revision_sha": rev_sha}

    raw_findings = review_data.get("consolidated_findings")
    if not isinstance(raw_findings, list):
        return "BLOCKED", ["Review consolidated_findings must be a list."], {"passes_completed": passes, "revision_sha": rev_sha}

    disp_items, disp_err = _validate_dispositions(dispositions)
    if disp_err:
        return "BLOCKED", [disp_err], {"passes_completed": passes, "revision_sha": rev_sha}

    disp_map = {str(item["id"]).strip(): item for item in disp_items}
    consumed_disp_ids: set[str] = set()
    active_blocking_ids: set[str] = set()
    active_blocking_keys: set[tuple[str, str, str]] = set()
    advisory_ids: set[str] = set()
    unresolved: list[str] = []
    resolved: list[dict[str, Any]] = []
    effective_blocking_count = 0

    for finding in raw_findings:
        if not isinstance(finding, dict):
            return "BLOCKED", ["Malformed non-dict item in consolidated_findings."], {"passes_completed": passes, "revision_sha": rev_sha}
        sev = finding.get("severity")
        if not isinstance(sev, str) or sev.lower() not in VALID_SEVERITIES:
            return (
                "BLOCKED",
                [f"Invalid finding severity {sev!r} for finding {finding.get('id')!r}."],
                {"passes_completed": passes, "revision_sha": rev_sha},
            )
        blocking_flag = finding.get("blocking")
        if not is_strict_bool(blocking_flag):
            return (
                "BLOCKED",
                [f"Finding {finding.get('id')!r} has non-boolean blocking flag {blocking_flag!r}."],
                {"passes_completed": passes, "revision_sha": rev_sha},
            )
        if (
            "evidence" not in finding
            or not isinstance(finding["evidence"], str)
            or not finding["evidence"].strip()
        ):
            return (
                "BLOCKED",
                [f"Review finding {finding.get('id')!r} has missing or empty/invalid 'evidence' string."],
                {"passes_completed": passes, "revision_sha": rev_sha},
            )
        if "reproduction" in finding and finding["reproduction"] is not None:
            repro = finding["reproduction"]
            if not isinstance(repro, dict):
                return (
                    "BLOCKED",
                    [f"Review finding {finding.get('id')!r} has non-dict 'reproduction' field."],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            expected_repro_keys = {"kind", "command", "expected_failure_pattern"}
            actual_repro_keys = set(repro.keys())
            missing_repro_keys = sorted(expected_repro_keys - actual_repro_keys)
            if missing_repro_keys:
                return (
                    "BLOCKED",
                    [
                        f"Review finding {finding.get('id')!r} has 'reproduction' missing "
                        f"required key(s): {missing_repro_keys}."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            extra_repro_keys = sorted(actual_repro_keys - expected_repro_keys)
            if extra_repro_keys:
                return (
                    "BLOCKED",
                    [
                        f"Review finding {finding.get('id')!r} has unexpected key(s) in "
                        f"'reproduction': {extra_repro_keys}."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            repro_kind = repro.get("kind")
            if not isinstance(repro_kind, str) or repro_kind not in ("pytest", "vitest", "static_assert"):
                return (
                    "BLOCKED",
                    [f"Review finding {finding.get('id')!r} has invalid 'reproduction.kind' {repro_kind!r}."],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            repro_cmd = repro.get("command")
            if not isinstance(repro_cmd, str) or not repro_cmd.strip():
                return (
                    "BLOCKED",
                    [f"Review finding {finding.get('id')!r} has empty/invalid 'reproduction.command'."],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            repro_pattern = repro.get("expected_failure_pattern")
            if not isinstance(repro_pattern, str):
                return (
                    "BLOCKED",
                    [
                        f"Review finding {finding.get('id')!r} has non-string "
                        f"'reproduction.expected_failure_pattern'."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
        f_status = str(finding.get("status", "")).strip().upper()
        if f_status == "DEFERRED_BACKLOG":
            if "reproduction" not in finding or finding["reproduction"] is None:
                return (
                    "BLOCKED",
                    [
                        f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG without required "
                        f"non-null 'reproduction' dict."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            if "reproduction_result" in finding and finding["reproduction_result"] is not None:
                repro_res = finding["reproduction_result"]
                if not isinstance(repro_res, dict) or repro_res.get("verified") is not True:
                    return (
                        "BLOCKED",
                        [
                            f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG without "
                            f"verified reproduction_result."
                        ],
                        {"passes_completed": passes, "revision_sha": rev_sha},
                    )
            if (
                not is_strict_bool(review_data.get("scope_freeze_applied"))
                or review_data.get("scope_freeze_applied") is not True
            ):
                return (
                    "BLOCKED",
                    [
                        f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG but "
                        f"scope_freeze_applied is not True."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            sf_base = review_data.get("scope_freeze_base_sha")
            if (
                not isinstance(sf_base, str)
                or not HEX_SHA40_RE.fullmatch(sf_base.strip())
                or sf_base.strip().lower() == candidate_sha.strip().lower()
            ):
                return (
                    "BLOCKED",
                    [
                        f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG with invalid or "
                        f"non-distinct scope_freeze_base_sha ({sf_base!r})."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            if blocking_flag is not False:
                return (
                    "BLOCKED",
                    [
                        f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG but blocking is "
                        f"{blocking_flag!r} (expected False)."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            if _is_critical_prop_firm_or_secret_finding(finding):
                return (
                    "BLOCKED",
                    [
                        f"Critical SEC-001/SEC-002 finding {finding.get('id')!r} cannot be "
                        f"deferred as DEFERRED_BACKLOG."
                    ],
                    {"passes_completed": passes, "revision_sha": rev_sha},
                )
            if ledger_data is not None:
                g4_pkt = ledger_data.get("g4_rounds_in_packet", 0)
                if not is_strict_int(g4_pkt) or g4_pkt < 2:
                    return (
                        "BLOCKED",
                        [
                            f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG in Round 1 "
                            f"(ledger g4_rounds_in_packet={g4_pkt!r} < 2)."
                        ],
                        {"passes_completed": passes, "revision_sha": rev_sha},
                    )
                pkt_shas, saw_replan = _extract_packet_prior_g4_shas(
                    ledger_data,
                    extra_event_kinds=EXTRA_RECEIPT_PRIOR_G4_EVENTS,
                )
                norm_cand = candidate_sha.strip().lower()
                valid_prior_shas = {s for s in pkt_shas if s != norm_cand}
                if not valid_prior_shas:
                    msg = (
                        f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG without any "
                        f"prior G4 round candidate SHA since last REPLAN_APPLIED."
                        if saw_replan
                        else f"Finding {finding.get('id')!r} is DEFERRED_BACKLOG without a distinct "
                        f"prior 40-hex G4 candidate SHA in the current packet_version."
                    )
                    return (
                        "BLOCKED",
                        [msg],
                        {"passes_completed": passes, "revision_sha": rev_sha},
                    )
                if sf_base.strip().lower() not in valid_prior_shas:
                    return (
                        "BLOCKED",
                        [
                            f"Finding {finding.get('id')!r} has scope_freeze_base_sha "
                            f"({sf_base!r}) not matching any prior G4 candidate SHA in the "
                            f"current packet_version."
                        ],
                        {"passes_completed": passes, "revision_sha": rev_sha},
                    )

    for finding in raw_findings:
        candidate_ids = _finding_ids(finding)
        effective_blocking = _is_blocking_finding(finding)
        if not effective_blocking:
            advisory_ids.update(candidate_ids)
            continue
        effective_blocking_count += 1
        active_blocking_ids.update(candidate_ids)
        fkey = _finding_identity_key(finding)
        if any(fkey):
            active_blocking_keys.add(fkey)

        matched_pair = next(((cid, disp_map[cid]) for cid in candidate_ids if cid in disp_map), None)
        if not matched_pair:
            unresolved.append(f"{finding.get('id')}: {finding.get('title')} (OPEN)")
            continue

        matched_cid, matched_disp = matched_pair
        consumed_disp_ids.add(matched_cid)

        if "candidate_sha" in matched_disp and matched_disp.get("candidate_sha") != candidate_sha:
            unresolved.append(
                f"{finding.get('id')}: disposition candidate_sha mismatch "
                f"({matched_disp.get('candidate_sha')!r} != {candidate_sha!r})"
            )
            continue

        d_status = str(matched_disp.get("status", "")).strip().upper()
        if d_status == "REFUTED_WITH_EVIDENCE":
            resolved_entry, ref_err = _validate_refuted_disposition(
                finding.get("id"), matched_disp, candidate_sha, repo_root
            )
            if ref_err or resolved_entry is None:
                unresolved.append(ref_err or f"{finding.get('id')}: invalid REFUTED_WITH_EVIDENCE")
                continue
            resolved.append(resolved_entry)
        elif d_status == "FIXED":
            unresolved.append(
                f"{finding.get('id')}: marked FIXED while still present in review of candidate "
                f"{candidate_sha[:12]} (test-required.md §7)"
            )
        else:
            unresolved.append(f"{finding.get('id')}: invalid disposition {d_status!r}")

    explicit_by_sha: dict[str, list[dict[str, Any]]] = {}
    for pr in prior_reviews or []:
        if isinstance(pr, dict) and is_hex_sha40(pr.get("revision_sha")):
            explicit_by_sha.setdefault(pr["revision_sha"], []).append(pr)
    discovered_by_sha: dict[str, list[dict[str, Any]]] | None = None

    for item in disp_items:
        fid = str(item["id"]).strip()
        if fid in consumed_disp_ids:
            continue

        if "candidate_sha" in item and item.get("candidate_sha") != candidate_sha:
            unresolved.append(
                f"{fid}: disposition candidate_sha mismatch "
                f"({item.get('candidate_sha')!r} != {candidate_sha!r})"
            )
            continue

        d_status = str(item.get("status", "")).strip().upper()
        if d_status == "FIXED":
            raised_on_sha = item.get("raised_on_sha")
            verified_on_sha = item.get("verified_on_sha")
            if not is_hex_sha40(raised_on_sha) or raised_on_sha == candidate_sha:
                unresolved.append(
                    f"{fid}: FIXED requires valid 40-hex raised_on_sha != candidate_sha "
                    f"(got {raised_on_sha!r})"
                )
                continue
            if not is_hex_sha40(verified_on_sha) or verified_on_sha != candidate_sha:
                unresolved.append(
                    f"{fid}: FIXED requires verified_on_sha == candidate_sha "
                    f"({verified_on_sha!r} != {candidate_sha!r})"
                )
                continue

            if raised_on_sha in explicit_by_sha:
                sha_reviews = explicit_by_sha[raised_on_sha]
            else:
                if discovered_by_sha is None:
                    discovered_by_sha = _discover_prior_reviews(attempt_roots)
                sha_reviews = discovered_by_sha.get(raised_on_sha, [])

            matched_prior_findings: list[dict[str, Any]] = []
            for pr in sha_reviews:
                if not _is_valid_prior_review(pr, raised_on_sha, excluded_prefixes):
                    continue
                for pf in pr.get("consolidated_findings", []):
                    if isinstance(pf, dict) and fid in _finding_ids(pf) and _is_blocking_finding(pf):
                        matched_prior_findings.append(pf)

            if not matched_prior_findings:
                unresolved.append(
                    f"{fid}: FIXED could not be verified against a valid 2-pass independent prior review "
                    f"containing blocking finding {fid!r} on {raised_on_sha[:12]}"
                )
                continue

            still_present_id = fid in active_blocking_ids
            still_present_identity = any(
                any(pf_key := _finding_identity_key(pf)) and pf_key in active_blocking_keys
                for pf in matched_prior_findings
            )
            if still_present_id or still_present_identity:
                unresolved.append(
                    f"{fid}: marked FIXED while matching blocking finding is still present in review "
                    f"of candidate {candidate_sha[:12]} (test-required.md §7)"
                )
                continue

            resolved.append(
                {
                    "id": fid,
                    "status": "FIXED",
                    "raised_on_sha": raised_on_sha,
                    "verified_on_sha": verified_on_sha,
                }
            )
        elif d_status == "REFUTED_WITH_EVIDENCE":
            if fid in active_blocking_ids:
                _, ref_err = _validate_refuted_disposition(fid, item, candidate_sha, repo_root)
                if ref_err:
                    unresolved.append(ref_err)
            elif fid not in advisory_ids:
                unresolved.append(
                    f"{fid}: stale REFUTED_WITH_EVIDENCE disposition does not match any finding "
                    f"in review of candidate {candidate_sha[:12]}"
                )
        else:
            unresolved.append(f"{fid}: invalid disposition {d_status!r}")

    if gate_status == "CHANGES_REQUESTED" and effective_blocking_count == 0:
        return (
            "BLOCKED",
            ["Inconsistent review: review_gate_status='CHANGES_REQUESTED' with 0 blocking findings."],
            {"passes_completed": passes, "revision_sha": rev_sha},
        )

    summary = {
        "passes_completed": passes,
        "independent_contexts": independent,
        "revision_sha": rev_sha,
        "review_backend": review_data.get("review_backend", "codex"),
        "review_model": review_data.get("review_model"),
        "fallback_used": bool(review_data.get("fallback_used", False)),
        "fallback_reason": review_data.get("fallback_reason"),
        "total_findings": len(raw_findings),
        "deferred_backlog_findings": sum(
            1
            for f in raw_findings
            if isinstance(f, dict) and str(f.get("status", "")).strip().upper() == "DEFERRED_BACKLOG"
        ),
        "unsupported_findings": sum(
            1
            for f in raw_findings
            if isinstance(f, dict) and str(f.get("status", "")).strip().upper() == "UNSUPPORTED"
        ),
        "resolved_blocking": resolved,
        "unresolved_blocking": unresolved,
    }
    if unresolved:
        return "FAILED", unresolved, summary
    return "PASSED", [], summary


def _evaluate_verifier_gate(
    verifier_data: dict[str, Any] | None,
    review_data: dict[str, Any] | None,
    candidate_sha: str,
    *,
    phase: int,
    require_frozen: bool = False,
) -> tuple[str, list[str], list[str]]:
    if not isinstance(verifier_data, dict):
        return "BLOCKED", [], ["Missing build_verifier output JSON."]

    v_status = str(verifier_data.get("status", "FAILED"))
    v_sha = verifier_data.get("git_sha")
    if v_status == "FAILED":
        return "FAILED", ["build_verifier reported FAILED."], []
    if not is_hex_sha40(v_sha) or v_sha != candidate_sha:
        return "BLOCKED", [], [f"build_verifier git_sha mismatch ({v_sha!r} != {candidate_sha!r})."]
    if v_status == "BLOCKED":
        return "BLOCKED", [], ["build_verifier reported BLOCKED (missing required phase target)."]
    if v_status != "VERIFIED":
        return "FAILED", [f"Unexpected build_verifier status: {v_status!r}"], []

    v_phase = verifier_data.get("phase")
    if not is_strict_int(v_phase) or v_phase != phase:
        return "BLOCKED", [], [f"build_verifier phase mismatch ({v_phase!r} != {phase})."]

    worktree_dirty = verifier_data.get("worktree_dirty")
    if not is_strict_bool(worktree_dirty) or worktree_dirty is not False:
        return "BLOCKED", [], [f"build_verifier worktree_dirty must be boolean false, got {worktree_dirty!r}."]

    steps = verifier_data.get("steps")
    if not isinstance(steps, list) or len(steps) < 1:
        return "BLOCKED", [], ["build_verifier must record at least one executed step."]

    for idx, step in enumerate(steps):
        if not isinstance(step, dict):
            return "BLOCKED", [], [f"build_verifier step[{idx}] is malformed."]
        s_status = step.get("status")
        s_exit = step.get("exit_code")
        s_name = step.get("name", f"step[{idx}]")
        if s_status == "FAILED" or (is_strict_int(s_exit) and s_exit != 0):
            return "FAILED", [f"build_verifier step '{s_name}' failed (status={s_status!r}, exit_code={s_exit!r})."], []
        if s_status != "PASSED" or not is_strict_int(s_exit) or s_exit != 0:
            return "BLOCKED", [], [f"build_verifier step '{s_name}' did not pass cleanly (status={s_status!r}, exit_code={s_exit!r})."]

    required_steps: set[str] = {"arch_check", "harness_ruff", "harness_pytest"}
    if require_frozen or verifier_data.get("source_mode") == "frozen_commit_archive":
        required_steps.add("upstream_fork_clean")
    if phase >= 1:
        required_steps.update({"backend_ruff", "backend_pytest"})
    if phase >= 3:
        required_steps.update({"frontend_typecheck", "frontend_build", "frontend_test"})

    passed_step_names = {str(s.get("name", "")) for s in steps}
    missing_steps = sorted(required_steps - passed_step_names)
    if missing_steps:
        return (
            "BLOCKED",
            [],
            [f"build_verifier missing required step(s) for phase {phase}: {', '.join(missing_steps)}."],
        )

    if require_frozen:
        if verifier_data.get("source_mode") != "frozen_commit_archive":
            return (
                "BLOCKED",
                [],
                [f"Frozen archive required: verifier source_mode={verifier_data.get('source_mode')!r}."],
            )
        v_tree_hash = verifier_data.get("frozen_tree_sha256")
        if not isinstance(v_tree_hash, str) or not HEX_SHA64_RE.fullmatch(v_tree_hash):
            return "BLOCKED", [], ["Frozen archive required: verifier missing valid 64-hex frozen_tree_sha256."]
        if isinstance(review_data, dict):
            r_tree_hash = review_data.get("frozen_tree_sha256")
            if not isinstance(r_tree_hash, str) or not HEX_SHA64_RE.fullmatch(r_tree_hash):
                return "BLOCKED", [], ["Frozen archive required: review missing valid 64-hex frozen_tree_sha256."]
            if r_tree_hash != v_tree_hash:
                return (
                    "BLOCKED",
                    [],
                    [f"Frozen tree hash mismatch between verifier ({v_tree_hash[:12]}) and review ({r_tree_hash[:12]})."],
                )

    return "VERIFIED", [], []


def _evaluate_ledger_and_attempts(
    *,
    task_id: str,
    candidate_sha: str,
    active_root: Path,
    ledger_data: dict[str, Any] | None,
    tracker_data: dict[str, Any] | None,
    require_ledger: bool,
    has_refuted_current_blocking: bool = False,
    expected_root_task_id: str | None = None,
    packet_candidate: Path | None = None,
) -> list[str]:
    """Enforce G4/candidate ceilings and ledger state/SHA invariants for G5."""
    breakers = task_runner.load_circuit_breakers(repo_root=active_root)
    max_g4_root = int(breakers.get("max_g4_rounds_per_root_task", 6))
    max_g4_pkt = int(breakers.get("max_g4_rounds_per_packet_version", 3))
    max_g4_sha = int(breakers.get("max_g4_invocations_per_candidate_sha", 2))
    max_cand_pkt = int(breakers.get("max_candidates_per_packet_version", 3))
    max_total_cand = int(breakers.get("max_total_candidates_per_root_task", 6))

    tracker_id, attempt_roots, blockers = _resolve_attempt_roots(
        task_id=task_id,
        active_root=active_root,
        ledger_data=ledger_data,
        expected_root_task_id=expected_root_task_id,
    )
    if isinstance(ledger_data, dict):
        cb = ledger_data.get("circuit_breakers")
        if isinstance(cb, dict):
            max_g4_root = int(cb.get("max_g4_rounds_per_root_task", max_g4_root))
            max_g4_pkt = int(cb.get("max_g4_rounds_per_packet_version", max_g4_pkt))
            max_g4_sha = int(cb.get("max_g4_invocations_per_candidate_sha", max_g4_sha))
            max_cand_pkt = int(cb.get("max_candidates_per_packet_version", max_cand_pkt))
            max_total_cand = int(cb.get("max_total_candidates_per_root_task", max_total_cand))

    effective_tracker = tracker_data
    if effective_tracker is None:
        t_path = task_runner.default_g4_tracker_path(tracker_id, repo_root=active_root)
        if t_path.is_file():
            try:
                effective_tracker = task_runner.load_g4_tracker(t_path, task_id=tracker_id)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                blockers.append(f"Invalid root g4-tracker.json at {t_path}: {exc}")
    if tracker_id != task_id:
        child_t_path = task_runner.default_g4_tracker_path(task_id, repo_root=active_root)
        if child_t_path.is_file():
            try:
                child_tracker = task_runner.load_g4_tracker(child_t_path, task_id=task_id)
                effective_tracker = task_runner.merge_g4_trackers(
                    effective_tracker, child_tracker
                )
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                blockers.append(f"Invalid child g4-tracker.json at {child_t_path}: {exc}")

    for sib_dir in task_runner.discover_child_runs_for_root(
        tracker_id, repo_root=active_root, exclude_ids={tracker_id, task_id}
    ):
        sib_t_path = sib_dir / "g4-tracker.json"
        if sib_t_path.is_file():
            try:
                sib_tracker = task_runner.load_g4_tracker(sib_t_path, task_id=sib_dir.name)
                effective_tracker = task_runner.merge_g4_trackers(
                    effective_tracker, sib_tracker
                )
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                blockers.append(f"Invalid sibling g4-tracker.json at {sib_t_path}: {exc}")

    attempt_union = task_runner.collect_g4_attempt_union(
        attempt_roots, effective_tracker, candidate_sha=candidate_sha
    )
    effective_attempts = int(attempt_union["total_rounds"])
    if isinstance(effective_tracker, dict) and effective_tracker.get("in_flight"):
        blockers.append("Task G4 tracker still has active in-flight reservation(s).")
    if effective_attempts > max_g4_root:
        blockers.append(
            f"Review attempts ({effective_attempts}) exceed "
            f"max_g4_rounds_per_root_task ({max_g4_root})."
        )

    sha_union_count = int(attempt_union["sha_count"])
    tracker_sha_count = (
        int(effective_tracker.get("sha_invocations", {}).get(candidate_sha, 0))
        if isinstance(effective_tracker, dict)
        else 0
    )
    if sha_union_count > max_g4_sha or tracker_sha_count > max_g4_sha:
        blockers.append(
            f"G4 invocations for candidate {candidate_sha[:12]} "
            f"(union={sha_union_count}, tracker={tracker_sha_count}) exceed "
            f"max_g4_invocations_per_candidate_sha ({max_g4_sha})."
        )

    eff_packet = packet_candidate or (
        active_root / "harness" / "runs" / task_id / "packet.md"
    )
    packet_epoch = task_runner.extract_packet_epoch(eff_packet)
    pkt_rounds = task_runner.count_tracker_packet_rounds(effective_tracker, packet_epoch)
    if packet_epoch is not None and pkt_rounds > max_g4_pkt:
        blockers.append(
            f"Packet G4 rounds ({pkt_rounds}) exceed "
            f"max_g4_rounds_per_packet_version ({max_g4_pkt})."
        )

    if require_ledger and ledger_data is None:
        blockers.append("Missing required ledger.json for G5 verification.")
        return blockers

    if ledger_data is None:
        return blockers

    state = ledger_data.get("state")
    halted_states = {
        "PAUSED_BUDGET",
        "ESCALATE_TO_HUMAN",
        "BLOCKED",
        "BLOCKED_BRIEF",
        "BLOCKED_AUTH",
        "BLOCKED_INFRA",
    }
    if state in halted_states:
        blockers.append(
            f"Task ledger is halted in state {state!r}; cannot issue VERIFIED receipt."
        )

    human_cap_used = ledger_data.get("human_cap_increases_used", 0)
    if (
        not task_runner.is_strict_int(human_cap_used)
        or human_cap_used < 0
        or human_cap_used > 1
    ):
        blockers.append(
            f"Ledger human_cap_increases_used={human_cap_used!r} violates maximum 1 cap increase per root task."
        )

    if ledger_data.get("active_g4_reservations"):
        blockers.append("Task ledger still has active in-flight G4 reservation(s).")

    ledger_sha_count = int(ledger_data.get("g4_invocations_by_sha", {}).get(candidate_sha, 0))
    if ledger_sha_count > max_g4_sha:
        blockers.append(
            f"Ledger g4_invocations_by_sha[{candidate_sha[:12]}] ({ledger_sha_count}) "
            f"exceeds max_g4_invocations_per_candidate_sha ({max_g4_sha})."
        )

    g4_total = int(ledger_data.get("g4_rounds_total", 0))
    total_cand = int(ledger_data.get("total_candidates", 0))
    if g4_total > max_g4_root or total_cand > max_total_cand:
        blockers.append(
            f"Task ledger exceeds ceiling (g4_rounds_total={g4_total}/{max_g4_root}, "
            f"total_candidates={total_cand}/{max_total_cand})."
        )

    g4_pkt = int(ledger_data.get("g4_rounds_in_packet", 0))
    cand_pkt = int(ledger_data.get("candidates_in_packet", 0))
    if g4_pkt > max_g4_pkt or cand_pkt > max_cand_pkt:
        blockers.append(
            f"Task ledger exceeds per-packet ceiling "
            f"(g4_rounds_in_packet={g4_pkt}/{max_g4_pkt}, "
            f"candidates_in_packet={cand_pkt}/{max_cand_pkt})."
        )

    budget_limit = float(ledger_data.get("budget_limit_usd", 0.0) or 0.0)
    spent_usd = float(ledger_data.get("spent_api_equiv_usd", 0.0) or 0.0)
    reserved_usd = task_runner._active_reserved_usd(ledger_data)
    committed_usd = round(spent_usd + reserved_usd, 8)
    if budget_limit > 0 and committed_usd > round(budget_limit, 8):
        blockers.append(
            f"Task ledger committed spend (${committed_usd:.4f} = "
            f"${spent_usd:.4f} spent + ${reserved_usd:.4f} reserved) exceeds "
            f"budget_limit_usd (${budget_limit:.4f})."
        )

    ready_or_verified = (
        state in {"READY_FOR_ACCEPTANCE", "VERIFIED"}
        and ledger_data.get("candidate_sha") == candidate_sha
    )
    resolved_via_disp = (
        has_refuted_current_blocking
        and state in {"ACTIVE_PEER_G1", "NEEDS_REPLAN"}
        and ledger_data.get("last_g4_candidate_sha") == candidate_sha
    )
    if not (ready_or_verified or resolved_via_disp):
        blockers.append(
            f"Task ledger state/SHA mismatch for G5 (state={state!r}, "
            f"candidate_sha={ledger_data.get('candidate_sha')!r}, "
            f"last_g4_candidate_sha={ledger_data.get('last_g4_candidate_sha')!r})."
        )
    return blockers


def evaluate_receipt(
    *,
    task_id: str,
    phase: int,
    base_sha: str,
    candidate_sha: str,
    verifier_data: dict[str, Any] | None,
    review_data: dict[str, Any] | None = None,
    is_bugfix: bool = False,
    red_proof: dict[str, Any] | None = None,
    dispositions: dict[str, Any] | None = None,
    prior_reviews: list[dict[str, Any]] | None = None,
    debate_data: dict[str, Any] | None = None,
    behavior_summary: str = "",
    artifact_hashes: dict[str, Any] | None = None,
    repo_root: Path | None = None,
    require_frozen: bool = False,
    verify_red_proof: bool | None = None,
    ledger_data: dict[str, Any] | None = None,
    tracker_data: dict[str, Any] | None = None,
    require_ledger: bool = False,
    expected_root_task_id: str | None = None,
    packet_candidate: Path | None = None,
) -> dict[str, Any]:
    """Evaluate all gates and build the immutable receipt payload."""
    active_root = repo_root or REPO_ROOT
    blockers: list[str] = []
    failures: list[str] = []
    effective_verify_red_proof = (
        bool(require_frozen) if verify_red_proof is None else bool(verify_red_proof)
    )
    red_proof_verification: dict[str, Any] | None = None

    if not is_hex_sha40(base_sha):
        blockers.append(f"Invalid base_sha: expected 40-char lowercase hex, got {base_sha!r}.")
    if not is_hex_sha40(candidate_sha):
        blockers.append(f"Invalid candidate_sha: expected 40-char lowercase hex, got {candidate_sha!r}.")
    if is_hex_sha40(base_sha) and is_hex_sha40(candidate_sha) and base_sha == candidate_sha:
        blockers.append(f"base_sha and candidate_sha must differ (both {candidate_sha}).")

    # 1. Verifier gate
    verifier_gate, v_failures, v_blockers = _evaluate_verifier_gate(
        verifier_data,
        review_data,
        candidate_sha,
        phase=phase,
        require_frozen=require_frozen,
    )
    failures.extend(v_failures)
    blockers.extend(v_blockers)

    # 2. Bugfix RED -> GREEN gate
    if is_bugfix:
        red_ok, red_msg = _validate_red_proof(red_proof, base_sha=base_sha, candidate_sha=candidate_sha)
        red_gate = "PASSED" if red_ok else ("FAILED" if red_msg.startswith("FAILED") else "BLOCKED")
        if red_gate == "FAILED":
            failures.append(red_msg)
        elif red_gate == "BLOCKED":
            blockers.append(red_msg)
        elif effective_verify_red_proof:
            v_status, v_msg, v_detail = verify_red_proof_in_frozen_trees(
                repo_root=active_root,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                red_proof=red_proof or {},
            )
            red_proof_verification = v_detail
            if v_status == "FAILED":
                red_gate = "FAILED"
                red_msg = v_msg
                failures.append(v_msg)
            elif v_status == "BLOCKED":
                red_gate = "BLOCKED"
                red_msg = v_msg
                blockers.append(v_msg)
            else:
                red_gate = "PASSED"
                red_msg = f"{red_msg} | {v_msg}"
    else:
        red_gate = "NOT_APPLICABLE"
        red_msg = "Không áp dụng (non-bugfix task)."

    # 3. Review gate (2 independent Codex Room passes)
    _, excluded_prefixes, policy_err = load_model_policy(active_root, require_exists=False)
    if policy_err:
        blockers.append(f"Model policy error: {policy_err}")
    eff_packet = packet_candidate or (active_root / "harness" / "runs" / task_id / "packet.md")
    discovery_root_id = expected_root_task_id or task_runner.extract_root_task_id(task_packet=eff_packet)
    _, attempt_roots, _ = _resolve_attempt_roots(
        task_id=task_id,
        active_root=active_root,
        ledger_data=ledger_data,
        expected_root_task_id=discovery_root_id,
    )
    review_gate, review_reasons, review_summary = _evaluate_review_gate(
        review_data,
        candidate_sha,
        dispositions,
        repo_root=active_root,
        excluded_prefixes=excluded_prefixes,
        prior_reviews=prior_reviews,
        attempt_roots=attempt_roots,
        ledger_data=ledger_data,
    )
    if review_gate == "FAILED":
        failures.extend(review_reasons)
    elif review_gate == "BLOCKED":
        blockers.extend(review_reasons)

    # 4. Ledger & filesystem G4/candidate ceiling verification
    ledger_blockers = _evaluate_ledger_and_attempts(
        task_id=task_id,
        candidate_sha=candidate_sha,
        active_root=active_root,
        ledger_data=ledger_data,
        tracker_data=tracker_data,
        require_ledger=require_ledger,
        has_refuted_current_blocking=_has_refuted_current_blocking(review_summary),
        expected_root_task_id=expected_root_task_id,
        packet_candidate=packet_candidate,
    )
    blockers.extend(ledger_blockers)

    if ledger_blockers:
        conclusion = "BLOCKED"
    elif failures:
        conclusion = "FAILED"
    elif blockers:
        conclusion = "BLOCKED"
    else:
        conclusion = "VERIFIED"

    raw_steps = verifier_data.get("steps") if isinstance(verifier_data, dict) else None
    verifier_steps = raw_steps if isinstance(raw_steps, list) else []
    commands_summary = [
        f"`{' '.join(s.get('command', []))}` -> {s.get('status')} (exit={s.get('exit_code')})"
        for s in verifier_steps
        if isinstance(s, dict)
    ]

    receipt_payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "task_id": task_id,
        "phase": phase,
        "base_sha": base_sha,
        "candidate_sha": candidate_sha,
        "is_bugfix": is_bugfix,
        "behavior_summary": behavior_summary or f"Task {task_id} (Phase {phase})",
        "gates": {
            "verifier": verifier_gate,
            "red_to_green": red_gate,
            "review": review_gate,
        },
        "red_to_green_detail": red_msg,
        "commands_summary": commands_summary,
        "review_summary": review_summary,
        "debate_summary": debate_data or {},
        "artifact_hashes": artifact_hashes or {},
        "failures": failures,
        "blockers": blockers,
        "conclusion": conclusion,
    }
    if red_proof_verification is not None:
        receipt_payload["red_proof_verification"] = red_proof_verification
    return receipt_payload


def render_receipt_markdown(receipt: dict[str, Any]) -> str:
    """Render receipt in the 7-row Vietnamese evidence table from test-required.md §9."""
    rev_short = receipt["candidate_sha"][:12]
    red_row = receipt["red_to_green_detail"] if receipt["is_bugfix"] else "Không áp dụng (task không phải bug fix)."
    green_row = (
        f"GREEN trên `{rev_short}`"
        if receipt["gates"]["red_to_green"] == "PASSED"
        else (
            "Chưa đạt" if receipt["is_bugfix"] else "Tất cả kiểm tra bắt buộc GREEN trên candidate."
        )
    )
    cmds_row = "<br>".join(receipt["commands_summary"]) or "Chưa có lệnh được ghi nhận."
    rev_sum = receipt["review_summary"]
    backend_tag = str(rev_sum.get("review_backend", "codex"))
    if rev_sum.get("review_model"):
        backend_tag += f"/{rev_sum['review_model']}"
    if rev_sum.get("fallback_used"):
        backend_tag += ", fallback"
    review_row = (
        f"Revision `{rev_short}`, backend=`{backend_tag}`, passes={rev_sum.get('passes_completed', 0)}, "
        f"gate=`{receipt['gates']['review']}`, unresolved={len(rev_sum.get('unresolved_blocking', []))}"
    )
    verifier_row = f"gate=`{receipt['gates']['verifier']}` on `{rev_short}`"
    reasons = receipt["failures"] + receipt["blockers"]
    reason_text = "; ".join(reasons) if reasons else "Đầy đủ bằng chứng verifier, review 2 lượt độc lập và không còn finding chặn."

    lines = [
        f"# Gate Receipt — {receipt['task_id']} (`{rev_short}`)",
        "",
        f"- **Base SHA**: `{receipt['base_sha']}`",
        f"- **Candidate SHA**: `{receipt['candidate_sha']}`",
        f"- **Generated (UTC)**: `{receipt['generated_at_utc']}`",
        "",
        "| Nội dung | Bằng chứng thực thi |",
        "| :--- | :--- |",
        f"| **Hành vi được bảo vệ** | {receipt['behavior_summary']} |",
        f"| **RED trước sửa** | {red_row} |",
        f"| **GREEN sau sửa** | {green_row} |",
        f"| **Kiểm tra liên quan** | {cmds_row} |",
        f"| **Review gate** | {review_row} |",
        f"| **Verifier gate** | {verifier_row} |",
        f"| **Kết luận** | **`{receipt['conclusion']}`** — {reason_text} |",
        "",
    ]
    return "\n".join(lines)


def _load_optional_json(path: Path | None) -> dict[str, Any] | None:
    if not path or not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _validate_task_manifest(manifest_path: Path, args: argparse.Namespace) -> str | None:
    if not manifest_path.is_file():
        return f"Task manifest not found: {manifest_path}"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return f"Invalid task manifest JSON: {exc}"
    if not isinstance(manifest, dict):
        return "Task manifest must be a JSON object."

    m_bugfix = manifest.get("is_bugfix")
    if not is_strict_bool(m_bugfix):
        return f"Task manifest missing strict boolean 'is_bugfix' (got {m_bugfix!r})."
    if m_bugfix != bool(args.bugfix):
        return f"Task manifest is_bugfix={m_bugfix} conflicts with CLI --bugfix={bool(args.bugfix)}."

    m_base = manifest.get("base_sha")
    if not is_hex_sha40(m_base) or m_base != args.base_sha:
        return f"Task manifest base_sha ({m_base!r}) does not match CLI --base-sha ({args.base_sha!r})."

    if "task_id" in manifest and manifest.get("task_id") != args.task_id:
        return f"Task manifest task_id ({manifest.get('task_id')!r}) does not match --task-id ({args.task_id!r})."

    return None


_FROZEN_TREE_NAMES = frozenset({"topstep-chart-app", "_site_guard"})


def _merge_extra_protected_strs(*groups: Sequence[str | Path] | None) -> list[str]:
    """Return sorted, deduplicated normalized path strings across multiple sources."""
    merged: set[str] = set()
    for group in groups:
        if not group:
            continue
        for item in group:
            raw = str(item).strip()
            if raw and "\x00" not in raw:
                merged.add(str(Path(os.path.abspath(raw))))
    return sorted(merged, key=lambda s: Path(s).as_posix())


def _load_sibling_frozen_cleanup(out_dir: Path) -> tuple[dict[str, Any] | None, str | None]:
    """Load and validate sibling ``frozen-cleanup.json`` fail-closed on symlink/read/JSON errors."""
    path = out_dir / "frozen-cleanup.json"
    if is_reparse_or_symlink(path):
        return None, f"Refused symlink/junction frozen-cleanup.json: {path}"
    try:
        st = path.lstat()
    except FileNotFoundError:
        return None, None
    except OSError as exc:
        return None, f"Failed to stat frozen-cleanup.json at {path}: {exc}"
    if not stat.S_ISREG(st.st_mode):
        return None, f"Refused non-regular frozen-cleanup.json: {path}"
    try:
        raw_text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        return None, f"Unreadable frozen-cleanup.json at {path}: {exc}"
    try:
        payload = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return None, f"Invalid JSON in frozen-cleanup.json at {path}: {exc}"
    if not isinstance(payload, dict):
        return None, f"Invalid frozen-cleanup.json at {path}: expected JSON object."
    _, extra_err = _extract_receipt_extra_protected_list(
        payload, source_name="frozen-cleanup.json"
    )
    if extra_err is not None:
        return None, extra_err
    return payload, None


def _write_frozen_cleanup_report(out_dir: Path, report: dict[str, Any]) -> None:
    report_path = out_dir / "frozen-cleanup.json"
    if is_reparse_or_symlink(out_dir):
        print(
            f"[receipt] WARNING: Refusing to overwrite frozen-cleanup.json at {out_dir}: "
            f"Refused symlink/junction out_dir: {out_dir}",
            file=sys.stderr,
        )
        return
    if not out_dir.is_dir():
        return
    # Check report_path before _ledger_lock so .resolve() never follows a symlink/junction out of out_dir.
    if is_reparse_or_symlink(report_path):
        print(
            f"[receipt] WARNING: Refusing to overwrite frozen-cleanup.json at {out_dir}: "
            f"Refused symlink/junction frozen-cleanup.json: {report_path}",
            file=sys.stderr,
        )
        return
    try:
        with task_runner._ledger_lock(report_path):
            if is_reparse_or_symlink(out_dir) or is_reparse_or_symlink(report_path):
                print(
                    f"[receipt] WARNING: Refusing to overwrite frozen-cleanup.json at {out_dir}: "
                    f"Refused symlink/junction frozen-cleanup.json: {report_path}",
                    file=sys.stderr,
                )
                return
            existing_fc, existing_err = _load_sibling_frozen_cleanup(out_dir)
            if existing_err is not None:
                print(
                    f"[receipt] WARNING: Refusing to overwrite frozen-cleanup.json at {out_dir}: {existing_err}",
                    file=sys.stderr,
                )
                return
            report_to_write = dict(report)
            existing_extra: list[str] = []
            if existing_fc is not None:
                existing_extra, _ = _extract_receipt_extra_protected_list(
                    existing_fc, source_name="frozen-cleanup.json"
                )
            raw_report_extra = report_to_write.get("extra_protected_paths")
            report_extra_list = raw_report_extra if isinstance(raw_report_extra, list) else []
            merged_extra = _merge_extra_protected_strs(existing_extra, report_extra_list)
            if merged_extra or "extra_protected_paths" in report_to_write:
                report_to_write["extra_protected_paths"] = merged_extra
            task_runner._atomic_write_json(report_path, report_to_write)
    except (OSError, TimeoutError) as exc:
        print(
            f"[receipt] WARNING: Failed to write frozen-cleanup.json at {out_dir}: {exc}",
            file=sys.stderr,
        )


def _verify_published_receipt_files(
    *,
    out_dir: Path,
    task_id: str,
    receipt_data: dict[str, Any],
) -> tuple[bool, str, str | None]:
    """Verify durable on-disk publication of ``receipt.json`` and ``receipt.md`` in ``out_dir``."""
    if not out_dir.is_dir() or is_reparse_or_symlink(out_dir):
        return False, f"Receipt output directory is missing or is a symlink/junction: {out_dir}", None

    receipt_json_path = out_dir / "receipt.json"
    if is_reparse_or_symlink(receipt_json_path):
        return False, f"Refusing symlink/junction receipt.json: {receipt_json_path}", None
    try:
        st_json = receipt_json_path.lstat()
    except OSError as exc:
        return False, f"Published receipt.json missing on disk ({receipt_json_path}): {exc}", None
    if not stat.S_ISREG(st_json.st_mode):
        return False, f"Published receipt.json is not a regular file: {receipt_json_path}", None

    try:
        disk_receipt = json.loads(receipt_json_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (
            False,
            f"Published receipt.json is unreadable or invalid JSON ({receipt_json_path}): {exc}",
            None,
        )

    if not isinstance(disk_receipt, dict):
        return False, f"Published receipt.json must be a JSON object: {receipt_json_path}", None
    if disk_receipt.get("conclusion") != "VERIFIED":
        return (
            False,
            f"Published receipt.json conclusion is {disk_receipt.get('conclusion')!r}, expected 'VERIFIED'.",
            None,
        )
    if disk_receipt.get("task_id") != task_id:
        return (
            False,
            f"Published receipt.json task_id ({disk_receipt.get('task_id')!r}) does not match {task_id!r}.",
            None,
        )

    expected_sha = receipt_data.get("candidate_sha")
    disk_sha = disk_receipt.get("candidate_sha")
    if not is_hex_sha40(disk_sha):
        return (
            False,
            f"Published receipt.json missing valid 40-hex candidate_sha ({disk_sha!r}).",
            None,
        )
    if expected_sha is not None and (not is_hex_sha40(expected_sha) or disk_sha != expected_sha):
        return (
            False,
            f"Published receipt.json candidate_sha ({disk_sha!r}) does not match {expected_sha!r}.",
            None,
        )
    effective_sha: str = disk_sha

    receipt_md_path = out_dir / "receipt.md"
    if is_reparse_or_symlink(receipt_md_path):
        return False, f"Refusing symlink/junction receipt.md: {receipt_md_path}", None
    try:
        st_md = receipt_md_path.lstat()
    except OSError as exc:
        return False, f"Published receipt.md missing on disk ({receipt_md_path}): {exc}", None
    if not stat.S_ISREG(st_md.st_mode):
        return False, f"Published receipt.md is not a regular file: {receipt_md_path}", None
    if st_md.st_size <= 0:
        return False, f"Published receipt.md is empty: {receipt_md_path}", None
    try:
        if not receipt_md_path.read_text(encoding="utf-8").strip():
            return False, f"Published receipt.md contains only whitespace: {receipt_md_path}", None
    except (OSError, UnicodeDecodeError) as exc:
        return False, f"Published receipt.md is unreadable ({receipt_md_path}): {exc}", None

    return True, "", effective_sha


def _normalize_logical_repo_root(repo_root: Path) -> tuple[Path, Path, str | None]:
    """Validate ``repo_root`` is not a symlink/junction and normalize only ancestors above it."""
    active_root_raw = Path(os.path.abspath(repo_root))
    if is_reparse_or_symlink(active_root_raw):
        return (
            active_root_raw,
            active_root_raw,
            f"Refused symlink/junction repo_root: {active_root_raw}",
        )
    if active_root_raw.parent == active_root_raw:
        logical_repo = active_root_raw
    else:
        repo_parent_resolved = active_root_raw.parent.resolve(strict=False)
        logical_repo = repo_parent_resolved / active_root_raw.name
    if is_reparse_or_symlink(logical_repo):
        return (
            active_root_raw,
            logical_repo,
            f"Refused symlink/junction repo_root: {logical_repo}",
        )
    return active_root_raw, logical_repo, None


def _rebase_to_logical_repo(
    path: Path,
    *,
    active_root_raw: Path,
    logical_repo: Path,
) -> Path:
    """Rebase ``path`` onto ``logical_repo`` if its repo-root prefix matches, without resolving inside repo."""
    p_abs = Path(os.path.abspath(path))
    if p_abs.is_relative_to(active_root_raw):
        return logical_repo / p_abs.relative_to(active_root_raw)
    if p_abs.is_relative_to(logical_repo):
        return p_abs
    if len(p_abs.parts) >= len(logical_repo.parts):
        prefix = Path(*p_abs.parts[: len(logical_repo.parts)])
        if not is_reparse_or_symlink(prefix):
            prefix_norm = (
                prefix
                if prefix.parent == prefix
                else prefix.parent.resolve(strict=False) / prefix.name
            )
            if prefix_norm == logical_repo:
                return logical_repo / Path(*p_abs.parts[len(logical_repo.parts) :])
    return p_abs


def _check_segment_symlinks(base: Path, target: Path) -> Path | None:
    """Return the first symlink/junction segment from ``base`` down to ``target`` (inclusive)."""
    if not target.is_relative_to(base):
        return None
    cur = base
    for part in target.relative_to(base).parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return cur
    return None


def _can_write_early_cleanup_report(
    out_dir_logical: Path,
    *,
    bad_roots: tuple[Path, ...],
    runs_root_raw: Path,
    runs_root: Path,
    task_id: str | None,
) -> bool:
    """Return True only when ``out_dir_logical`` is non-symlink and safely owned by ``task_id``."""
    if any(out_dir_logical.is_relative_to(bad_root) for bad_root in bad_roots):
        return False
    if is_reparse_or_symlink(out_dir_logical) or is_reparse_or_symlink(out_dir_logical.parent):
        return False

    safe_tid: str | None = None
    allowed_ids: set[str] = set()
    if isinstance(task_id, str):
        try:
            safe_tid = task_runner._validate_safe_task_id(task_id, "task_id")
            allowed_ids.add(safe_tid)
        except ValueError:
            safe_tid = None
    if safe_tid is None:
        return False

    def _add_owned_packet_root_id(runs_dir: Path) -> None:
        if (
            is_reparse_or_symlink(runs_dir)
            or is_reparse_or_symlink(runs_dir.parent)
            or is_reparse_or_symlink(runs_dir.parent.parent)
        ):
            return
        task_run_dir = runs_dir / safe_tid
        pkt = task_run_dir / "packet.md"
        if (
            not is_reparse_or_symlink(task_run_dir)
            and not is_reparse_or_symlink(pkt)
            and pkt.is_file()
        ):
            extracted = task_runner.extract_root_task_id(task_packet=pkt)
            if extracted:
                with suppress(ValueError):
                    allowed_ids.add(
                        task_runner._validate_safe_task_id(extracted, "packet_root_task_id")
                    )

    try:
        out_dir_res = out_dir_logical.resolve(strict=False)
    except OSError:
        return False

    trusted_runs_dirs = (runs_root_raw, runs_root)
    for path_cand in (out_dir_logical, out_dir_res):
        for anc in (path_cand, *path_cand.parents):
            if anc.name == "harness" and anc.parent != anc:
                if (
                    is_reparse_or_symlink(anc.parent)
                    or _check_segment_symlinks(anc.parent, path_cand) is not None
                    or path_cand == anc
                ):
                    return False
            if (
                anc.name == "runs"
                and anc.parent.name == "harness"
                and anc.parent.parent != anc.parent
            ):
                if (
                    is_reparse_or_symlink(anc.parent.parent)
                    or _check_segment_symlinks(anc.parent.parent, path_cand) is not None
                ):
                    return False
                rel = path_cand.relative_to(anc)
                if not rel.parts:
                    return False
                for r_dir in trusted_runs_dirs:
                    _add_owned_packet_root_id(r_dir)
                if rel.parts[0] not in allowed_ids:
                    return False

        for r_cand in trusted_runs_dirs:
            if path_cand.is_relative_to(r_cand):
                rel_r = path_cand.relative_to(r_cand)
                if not rel_r.parts:
                    return False
                _add_owned_packet_root_id(r_cand)
                if rel_r.parts[0] not in allowed_ids:
                    return False

    return True


def _check_containment_roots_and_out_dir(
    *,
    repo_root: Path,
    out_dir: Path,
    task_id: str | None = None,
) -> tuple[Path, Path, Path, Path, Path, Path, bool, Path | None, str | None]:
    """Check repo_root, harness, harness/runs, and out_dir for symlinks/junctions before any traversal."""
    active_root_raw, logical_repo, root_err = _normalize_logical_repo_root(repo_root)
    harness_dir_raw = logical_repo / "harness"
    runs_root_raw = harness_dir_raw / "runs"
    runs_root = runs_root_raw.resolve(strict=False)
    out_dir_logical = _rebase_to_logical_repo(
        out_dir, active_root_raw=active_root_raw, logical_repo=logical_repo
    )

    if root_err is not None:
        can_write = _can_write_early_cleanup_report(
            out_dir_logical,
            bad_roots=(active_root_raw, logical_repo),
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            task_id=task_id,
        )
        return (
            active_root_raw,
            logical_repo,
            harness_dir_raw,
            runs_root_raw,
            runs_root,
            out_dir_logical,
            can_write,
            active_root_raw,
            root_err,
        )

    for label, root_p in (
        ("harness", harness_dir_raw),
        ("harness/runs", runs_root_raw),
    ):
        if is_reparse_or_symlink(root_p):
            can_write = _can_write_early_cleanup_report(
                out_dir_logical,
                bad_roots=(root_p,),
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
                task_id=task_id,
            )
            return (
                active_root_raw,
                logical_repo,
                harness_dir_raw,
                runs_root_raw,
                runs_root,
                out_dir_logical,
                can_write,
                root_p,
                f"Refused because {label} is a symlink/junction: {root_p}",
            )

    if out_dir_logical.is_relative_to(runs_root_raw):
        bad_seg = _check_segment_symlinks(runs_root_raw, out_dir_logical)
        if bad_seg is not None:
            return (
                active_root_raw,
                logical_repo,
                harness_dir_raw,
                runs_root_raw,
                runs_root,
                out_dir_logical,
                False,
                bad_seg,
                f"Refused symlink/junction segment in out_dir: {bad_seg}",
            )
    elif out_dir_logical.is_relative_to(logical_repo):
        bad_seg = _check_segment_symlinks(logical_repo, out_dir_logical)
        if bad_seg is not None:
            return (
                active_root_raw,
                logical_repo,
                harness_dir_raw,
                runs_root_raw,
                runs_root,
                out_dir_logical,
                False,
                bad_seg,
                f"Refused symlink/junction segment in out_dir: {bad_seg}",
            )
    elif is_reparse_or_symlink(out_dir_logical):
        return (
            active_root_raw,
            logical_repo,
            harness_dir_raw,
            runs_root_raw,
            runs_root,
            out_dir_logical,
            False,
            out_dir_logical,
            f"Refused symlink/junction out_dir: {out_dir_logical}",
        )

    can_write = _can_write_early_cleanup_report(
        out_dir_logical,
        bad_roots=(),
        runs_root_raw=runs_root_raw,
        runs_root=runs_root,
        task_id=task_id,
    )
    return (
        active_root_raw,
        logical_repo,
        harness_dir_raw,
        runs_root_raw,
        runs_root,
        out_dir_logical,
        can_write,
        None,
        None,
    )


def _derive_task_run_dirs(
    *,
    active_root_raw: Path,
    logical_repo: Path,
    runs_root_raw: Path,
    runs_root: Path,
    task_id: str,
    out_dir: Path,
    verifier_path: Path | None,
    review_path: Path | None,
    ledger_path: Path | None,
    tracker_path: Path | None = None,
) -> tuple[list[Path], str | None, str | None, str | None, str | None]:
    """Derive strictly owned run directories and reject foreign task hints or packet/ledger conflicts."""
    ordered: list[Path] = []
    seen_abs: set[str] = set()

    def _add_run_dir(candidate: Path) -> None:
        key = os.path.abspath(candidate)
        if key not in seen_abs:
            seen_abs.add(key)
            ordered.append(Path(key))

    try:
        safe_tid = task_runner._validate_safe_task_id(task_id, "task_id")
    except ValueError as exc:
        return ordered, None, None, f"Invalid task_id {task_id!r}: {exc}", "SKIPPED"
    _add_run_dir(runs_root_raw / safe_tid)

    packet_root_task_id: str | None = None
    task_run_dir = runs_root_raw / safe_tid
    pkt = task_run_dir / "packet.md"
    if not is_reparse_or_symlink(task_run_dir) and not is_reparse_or_symlink(pkt) and pkt.is_file():
        extracted_pkt_root = task_runner.extract_root_task_id(task_packet=pkt)
        if extracted_pkt_root:
            try:
                packet_root_task_id = task_runner._validate_safe_task_id(
                    extracted_pkt_root, "packet_root_task_id"
                )
            except ValueError as exc:
                return (
                    ordered,
                    None,
                    None,
                    f"Invalid Root Task ID in {pkt}: {exc}",
                    "SKIPPED",
                )

    ledger_root_task_id: str | None = None
    if ledger_path is not None:
        led_logical = _rebase_to_logical_repo(
            ledger_path, active_root_raw=active_root_raw, logical_repo=logical_repo
        )
        bad_led_seg = _check_segment_symlinks(runs_root_raw, led_logical)
        if bad_led_seg is not None or is_reparse_or_symlink(led_logical):
            bad_p = bad_led_seg or led_logical
            return ordered, None, None, f"Refused symlink/junction ledger path: {bad_p}", "REFUSED"
        if led_logical.is_file():
            raw_led = task_runner._read_optional_json_dict(led_logical)
            if isinstance(raw_led, dict):
                raw_rt = raw_led.get("root_task_id")
                if isinstance(raw_rt, str) and raw_rt.strip():
                    try:
                        ledger_root_task_id = task_runner._validate_safe_task_id(
                            raw_rt.strip(), "root_task_id"
                        )
                    except ValueError as exc:
                        return (
                            ordered,
                            None,
                            None,
                            f"Invalid root_task_id in ledger {led_logical}: {exc}",
                            "SKIPPED",
                        )
                if packet_root_task_id and ledger_root_task_id and packet_root_task_id != ledger_root_task_id:
                    return (
                        ordered,
                        None,
                        None,
                        (
                            f"Ledger root_task_id ({ledger_root_task_id!r}) conflicts with "
                            f"packet.md Root Task ID ({packet_root_task_id!r})."
                        ),
                        "SKIPPED",
                    )
                bind_err = task_runner.validate_ledger_task_binding(
                    raw_led,
                    task_id=task_id,
                    expected_root_task_id=packet_root_task_id,
                )
                if bind_err:
                    return (
                        ordered,
                        None,
                        None,
                        f"Ledger binding mismatch at {led_logical}: {bind_err}",
                        "SKIPPED",
                    )

    expected_root_task_id = packet_root_task_id or ledger_root_task_id
    if expected_root_task_id and expected_root_task_id != safe_tid:
        _add_run_dir(runs_root_raw / expected_root_task_id)

    allowed_task_ids = {
        tid for tid in (safe_tid, packet_root_task_id, ledger_root_task_id) if tid
    }
    for hint_name, path_hint in (
        ("out_dir", out_dir),
        ("ledger_path", ledger_path),
        ("verifier_path", verifier_path),
        ("review_path", review_path),
        ("tracker_path", tracker_path),
    ):
        if path_hint is None:
            continue
        hint_logical = _rebase_to_logical_repo(
            path_hint, active_root_raw=active_root_raw, logical_repo=logical_repo
        )
        if hint_logical.is_relative_to(runs_root_raw):
            bad_seg = _check_segment_symlinks(runs_root_raw, hint_logical)
            if bad_seg is not None:
                return (
                    ordered,
                    expected_root_task_id,
                    packet_root_task_id,
                    f"Refused symlink/junction segment in {hint_name}: {bad_seg}",
                    "REFUSED",
                )
            rel = hint_logical.relative_to(runs_root_raw)
            if rel.parts and rel.parts[0] not in allowed_task_ids:
                return (
                    ordered,
                    expected_root_task_id,
                    packet_root_task_id,
                    (
                        f"Refused {hint_name} targeting foreign task directory "
                        f"'{rel.parts[0]}' (expected {sorted(allowed_task_ids)}): {hint_logical}"
                    ),
                    "REFUSED",
                )
        try:
            hint_res = hint_logical.resolve(strict=False)
        except OSError as exc:
            return (
                ordered,
                expected_root_task_id,
                packet_root_task_id,
                f"Refused unresolvable {hint_name} {hint_logical}: {exc}",
                "REFUSED",
            )
        if hint_res.is_relative_to(runs_root):
            rel_res = hint_res.relative_to(runs_root)
            if rel_res.parts and rel_res.parts[0] not in allowed_task_ids:
                return (
                    ordered,
                    expected_root_task_id,
                    packet_root_task_id,
                    (
                        f"Refused {hint_name} resolving into foreign task directory "
                        f"'{rel_res.parts[0]}' (expected {sorted(allowed_task_ids)}): {hint_res}"
                    ),
                    "REFUSED",
                )

    return ordered, expected_root_task_id, packet_root_task_id, None, None


def _fsync_dir_if_supported(dir_path: Path) -> None:
    """Best-effort directory fsync on POSIX platforms; no-op where unsupported."""
    o_rdonly = getattr(os, "O_RDONLY", None)
    if o_rdonly is None:
        return
    try:
        fd = os.open(dir_path, o_rdonly)
    except (OSError, AttributeError):
        return
    try:
        with suppress(OSError):
            os.fsync(fd)
    finally:
        with suppress(OSError):
            os.close(fd)


def _has_unresolved_direct_attempt_lock(lock_dir: Path) -> bool:
    """Return True if ``lock_dir`` directly contains an unresolved ``.review-attempt.lock``."""
    if is_reparse_or_symlink(lock_dir) or not lock_dir.is_dir():
        return False
    lock_path = lock_dir / ".review-attempt.lock"
    if is_reparse_or_symlink(lock_path):
        return True
    if not lock_path.is_file():
        return False
    if (lock_dir / "consolidated-review.json").is_file():
        return False
    reclaimed_path = lock_dir / ".reclaimed.json"
    if reclaimed_path.is_file():
        try:
            reclaimed_data = json.loads(reclaimed_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return True
        if isinstance(reclaimed_data, dict) and reclaimed_data.get("stage") == "PRE_DISPATCH":
            return False
    try:
        lock_data = json.loads(lock_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return True
    if isinstance(lock_data, dict) and lock_data.get("dry_run") is True:
        return False
    return True


def _validate_safe_runs_subpath(
    raw_path: str | Path,
    *,
    active_root: Path,
    harness_dir_raw: Path,
    runs_root_raw: Path,
    runs_root: Path,
) -> tuple[Path | None, str | None]:
    """Validate that a recovered artifact path stays inside ``harness/runs`` without symlinks/junctions."""
    for label, root_p in (
        ("repo_root", active_root),
        ("harness", harness_dir_raw),
        ("harness/runs", runs_root_raw),
    ):
        if is_reparse_or_symlink(root_p):
            return None, f"Refused recovered path because {label} is a symlink/junction: {root_p}"

    cand = Path(raw_path)
    if not cand.is_absolute():
        cand = active_root / cand
    cand_abs = Path(os.path.abspath(cand))
    if not cand_abs.is_relative_to(runs_root_raw):
        return None, f"Refused recovered path outside harness/runs: {cand_abs}"

    rel = cand_abs.relative_to(runs_root_raw)
    cur = runs_root_raw
    for part in rel.parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return None, f"Refused symlink/junction segment in recovered path: {cur}"

    try:
        resolved = cand_abs.resolve(strict=False)
    except OSError as exc:
        return None, f"Refused unresolvable recovered path {cand_abs}: {exc}"
    if not resolved.is_relative_to(runs_root):
        return None, f"Refused recovered path resolving outside {runs_root}: {resolved}"
    return resolved, None


def _check_cleanup_guards(
    *,
    task_id: str,
    active_root: Path,
    run_dirs: list[Path],
    root_task_id: str | None,
    expected_root_task_id: str | None = None,
    ledger_path: Path | None,
    tracker_path: Path | None,
    out_dir: Path | None = None,
    verifier_path: Path | None = None,
    review_path: Path | None = None,
    expected_candidate_sha: str | None = None,
) -> str | None:
    ledger_candidates: list[Path] = []
    seen_ledgers: set[Path] = set()

    def _add_ledger(p: Path | None) -> None:
        if p is None or not p.is_file() or is_reparse_or_symlink(p):
            return
        res = p.resolve()
        if res not in seen_ledgers:
            seen_ledgers.add(res)
            ledger_candidates.append(res)

    _add_ledger(ledger_path)
    for run_dir in run_dirs:
        if not is_reparse_or_symlink(run_dir):
            _add_ledger(run_dir / "ledger.json")

    if not ledger_candidates:
        return "No ledger.json found on disk to verify G5_VERIFIED publication."

    tracker_candidates: list[Path] = []
    seen_trackers: set[Path] = set()

    def _add_tracker(p: Path | None) -> None:
        if p is None or not p.is_file() or is_reparse_or_symlink(p):
            return
        res = p.resolve()
        if res not in seen_trackers:
            seen_trackers.add(res)
            tracker_candidates.append(res)

    _add_tracker(tracker_path)
    for run_dir in run_dirs:
        if not is_reparse_or_symlink(run_dir):
            _add_tracker(run_dir / "g4-tracker.json")

    attempt_roots: list[Path] = []
    seen_attempt_roots: set[Path] = set()

    def _add_attempt_root(p: Path | None) -> None:
        if p is None or is_reparse_or_symlink(p) or not p.is_dir():
            return
        res = p.resolve()
        if res not in seen_attempt_roots:
            seen_attempt_roots.add(res)
            attempt_roots.append(res)

    direct_lock_dirs: list[Path] = []
    seen_lock_dirs: set[Path] = set()

    def _add_lock_dir(p: Path | None) -> None:
        if p is None or is_reparse_or_symlink(p) or not p.is_dir():
            return
        res = p.resolve()
        if res not in seen_lock_dirs:
            seen_lock_dirs.add(res)
            direct_lock_dirs.append(res)

    for run_dir in run_dirs:
        if not is_reparse_or_symlink(run_dir):
            _add_lock_dir(run_dir)
            _add_attempt_root(run_dir / "attempts")

    if root_task_id:
        for sib_dir in task_runner.discover_child_runs_for_root(
            root_task_id, repo_root=active_root
        ):
            if not is_reparse_or_symlink(sib_dir):
                _add_tracker(sib_dir / "g4-tracker.json")
                _add_lock_dir(sib_dir)
                _add_attempt_root(sib_dir / "attempts")

    _add_lock_dir(out_dir)
    if review_path is not None:
        _add_lock_dir(review_path.parent)
        if review_path.parent.parent.name == "attempts":
            _add_attempt_root(review_path.parent.parent)
    if verifier_path is not None:
        _add_lock_dir(verifier_path.parent)
        if verifier_path.parent.parent.name == "attempts":
            _add_attempt_root(verifier_path.parent.parent)

    ordered_trackers = sorted(
        {p.resolve() for p in tracker_candidates},
        key=lambda p: p.as_posix(),
    )
    tracker_set = set(ordered_trackers)
    ordered_ledgers = sorted(
        {p.resolve() for p in ledger_candidates if p.resolve() not in tracker_set},
        key=lambda p: p.as_posix(),
    )
    lock_paths = [*ordered_trackers, *ordered_ledgers]
    with ExitStack() as stack:
        for lp in lock_paths:
            stack.enter_context(task_runner._ledger_lock(lp))

        for lp in ledger_candidates:
            try:
                led = task_runner.load_ledger(lp, repo_root=active_root)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                return f"Invalid ledger at {lp}: {exc}"
            binding_err = task_runner.validate_ledger_task_binding(
                led,
                task_id=task_id,
                expected_root_task_id=expected_root_task_id,
            )
            if binding_err:
                return f"Ledger binding mismatch at {lp}: {binding_err}"
            if led.get("state") != "VERIFIED":
                return f"Ledger state at {lp} is {led.get('state')!r}, expected 'VERIFIED'."
            if led.get("active_g4_reservations"):
                return f"Ledger at {lp} still has active_g4_reservations."
            if expected_candidate_sha and led.get("candidate_sha") != expected_candidate_sha:
                return (
                    f"Ledger candidate_sha at {lp} ({led.get('candidate_sha')!r}) "
                    f"does not match receipt candidate_sha ({expected_candidate_sha!r})."
                )
            events = led.get("events")
            has_g5_verified = False
            if isinstance(events, list):
                for ev in events:
                    if not isinstance(ev, dict) or ev.get("kind") != "G5_VERIFIED":
                        continue
                    detail = ev.get("detail")
                    ev_sha = detail.get("candidate_sha") if isinstance(detail, dict) else None
                    if (
                        expected_candidate_sha
                        and ev_sha is not None
                        and ev_sha != expected_candidate_sha
                    ):
                        continue
                    has_g5_verified = True
                    break
            if not has_g5_verified:
                return f"Ledger at {lp} is missing a matching G5_VERIFIED event."

        for tp in tracker_candidates:
            try:
                trk = task_runner.load_g4_tracker(tp, task_id=tp.parent.name)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                return f"Invalid g4-tracker at {tp}: {exc}"
            if trk.get("in_flight"):
                return f"G4 tracker at {tp} still has in_flight reservations."

        if task_runner.has_unresolved_orphan_attempt_locks(attempt_roots):
            return "Unresolved .review-attempt.lock found under attempts/."
        for lock_dir in direct_lock_dirs:
            if _has_unresolved_direct_attempt_lock(lock_dir):
                return f"Unresolved .review-attempt.lock found in {lock_dir}."

    return None


def _discover_frozen_tree_targets(
    *,
    run_dirs: list[Path],
    runs_root_raw: Path,
    runs_root: Path,
    out_dir: Path | None,
    verifier_path: Path | None,
    review_path: Path | None,
) -> list[Path]:
    candidates: list[Path] = []
    seen: set[str] = set()

    def _add_candidate(path: Path) -> None:
        key = os.path.abspath(path)
        if key not in seen:
            seen.add(key)
            candidates.append(Path(key))

    for run_dir in run_dirs:
        _add_candidate(run_dir / "frozen" / "topstep-chart-app")
        _add_candidate(run_dir / "frozen" / "_site_guard")
        attempts_dir = run_dir / "attempts"
        if (
            not is_reparse_or_symlink(run_dir)
            and not is_reparse_or_symlink(attempts_dir)
            and attempts_dir.is_dir()
        ):
            for att_dir in sorted(attempts_dir.iterdir()):
                if att_dir.is_dir() or is_reparse_or_symlink(att_dir):
                    _add_candidate(att_dir / "frozen" / "topstep-chart-app")
                    _add_candidate(att_dir / "frozen" / "_site_guard")

    if out_dir is not None:
        out_abs = Path(os.path.abspath(out_dir))
        if out_abs.is_relative_to(runs_root_raw) or out_abs.is_relative_to(runs_root):
            _add_candidate(out_abs / "frozen" / "topstep-chart-app")
            _add_candidate(out_abs / "frozen" / "_site_guard")

    if review_path is not None:
        rev_abs = Path(os.path.abspath(review_path))
        if rev_abs.is_relative_to(runs_root_raw) or rev_abs.is_relative_to(runs_root):
            _add_candidate(rev_abs.parent / "frozen" / "topstep-chart-app")

    if verifier_path is not None:
        ver_abs = Path(os.path.abspath(verifier_path))
        if ver_abs.is_relative_to(runs_root_raw) or ver_abs.is_relative_to(runs_root):
            _add_candidate(ver_abs.parent / "frozen" / "topstep-chart-app")
            _add_candidate(ver_abs.parent / "frozen" / "_site_guard")

    existing = [p for p in candidates if p.exists() or is_reparse_or_symlink(p)]
    return sorted(existing, key=lambda p: p.as_posix())


def _validate_frozen_cleanup_target(
    candidate: Path,
    *,
    active_root_raw: Path,
    active_root: Path,
    harness_dir_raw: Path,
    runs_root_raw: Path,
    runs_root: Path,
    protected_paths: Sequence[Path] = (),
) -> tuple[bool, str]:
    cand_abs = Path(os.path.abspath(candidate))
    if cand_abs.parent.name != "frozen" or cand_abs.name not in _FROZEN_TREE_NAMES:
        return False, f"Refused target outside allowed frozen tree names: {cand_abs}"

    for root_label, root_path in (
        ("repo_root", active_root_raw),
        ("repo_root", active_root),
        ("harness", harness_dir_raw),
        ("harness/runs", runs_root_raw),
    ):
        if is_reparse_or_symlink(root_path):
            return (
                False,
                f"Refused because harness or harness/runs is a symlink/junction ({root_label}): {root_path}",
            )

    if not cand_abs.is_relative_to(runs_root_raw):
        return False, f"Refused target outside harness/runs: {cand_abs}"

    rel = cand_abs.relative_to(runs_root_raw)
    cur = runs_root_raw
    for part in rel.parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return False, f"Refused symlink/junction segment under harness/runs: {cur}"

    try:
        resolved_cand = cand_abs.resolve(strict=False)
    except OSError as exc:
        return False, f"Refused unresolvable target {cand_abs}: {exc}"

    if not resolved_cand.is_relative_to(runs_root):
        return False, f"Refused target resolving outside {runs_root}: {resolved_cand}"
    if resolved_cand.parent.name != "frozen" or resolved_cand.name not in _FROZEN_TREE_NAMES:
        return False, f"Refused resolved target outside frozen tree names: {resolved_cand}"

    for prot in protected_paths:
        prot_abs = Path(os.path.abspath(prot))
        if cand_abs == prot_abs or cand_abs in prot_abs.parents:
            return (
                False,
                f"Refused target containing protected receipt/artifact path: {prot_abs}",
            )
        try:
            prot_res = prot_abs.resolve(strict=False)
        except OSError as exc:
            return (
                False,
                f"Refused target due to unresolvable protected path {prot_abs}: {exc}",
            )
        if (
            resolved_cand == prot_res
            or resolved_cand in prot_res.parents
            or cand_abs == prot_res
            or cand_abs in prot_res.parents
            or resolved_cand == prot_abs
            or resolved_cand in prot_abs.parents
        ):
            return (
                False,
                f"Refused target containing protected receipt/artifact path: {prot_abs}",
            )

    return True, ""


def _collect_protected_cleanup_paths(
    *,
    out_dir: Path,
    run_dirs: list[Path],
    receipt_data: dict[str, Any],
    ledger_path: Path | None,
    eff_ledger_path: Path | None,
    tracker_path: Path | None,
    verifier_path: Path | None,
    review_path: Path | None,
    extra_protected_paths: Sequence[Path] | None = None,
) -> list[Path]:
    protected: list[Path] = [
        out_dir,
        out_dir / "receipt.json",
        out_dir / "receipt.md",
        out_dir / "frozen-cleanup.json",
    ]
    for path_item in (
        ledger_path,
        eff_ledger_path,
        tracker_path,
        verifier_path,
        review_path,
        *(extra_protected_paths or ()),
    ):
        if path_item is not None:
            protected.append(path_item)
    for key in ("ledger_path", "tracker_path", "verifier_path", "review_path"):
        val = receipt_data.get(key)
        if isinstance(val, str) and val.strip():
            protected.append(Path(val.strip()))
    for run_dir in run_dirs:
        for artifact_name in (
            "ledger.json",
            "g4-tracker.json",
            "packet.md",
            "readiness.json",
            "verifier.json",
            "consolidated-review.json",
            "backlog-findings.json",
        ):
            protected.append(run_dir / artifact_name)
    return protected


def _validate_extra_protected_paths(
    raw_items: Sequence[str | Path],
    *,
    active_root_raw: Path,
    logical_repo: Path,
    harness_dir_raw: Path,
    runs_root_raw: Path,
    runs_root: Path,
    allowed_task_ids: set[str] | None = None,
) -> tuple[list[Path], str | None]:
    """Validate and deduplicate extra protected paths without traversing junctions."""
    validated: list[Path] = []
    seen: set[str] = set()
    for item in raw_items:
        raw_str = str(item).strip()
        if not raw_str:
            return [], "Refused empty entry in extra_protected_paths."
        p_logical = _rebase_to_logical_repo(
            Path(raw_str), active_root_raw=active_root_raw, logical_repo=logical_repo
        )
        try:
            p_res = p_logical.resolve(strict=False)
        except OSError as exc:
            return [], f"Refused unresolvable extra_protected_path {p_logical}: {exc}"
        if p_logical.is_relative_to(runs_root_raw) or p_res.is_relative_to(runs_root):
            safe_p, err = _validate_safe_runs_subpath(
                p_logical,
                active_root=logical_repo,
                harness_dir_raw=harness_dir_raw,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
            )
            if err or safe_p is None:
                return [], err or f"Refused invalid extra_protected_path {p_logical}."
            if allowed_task_ids is not None:
                rel = (
                    p_logical.relative_to(runs_root_raw)
                    if p_logical.is_relative_to(runs_root_raw)
                    else safe_p.relative_to(runs_root)
                )
                if rel.parts and rel.parts[0] not in allowed_task_ids:
                    return (
                        [],
                        f"Refused extra_protected_path targeting foreign task '{rel.parts[0]}': {p_logical}",
                    )
            key = str(safe_p)
            if key not in seen:
                seen.add(key)
                validated.append(safe_p)
        else:
            if is_reparse_or_symlink(p_logical):
                return [], f"Refused symlink/junction extra_protected_path: {p_logical}"
            key = str(p_logical)
            if key not in seen:
                seen.add(key)
                validated.append(p_logical)
    return sorted(validated, key=lambda p: p.as_posix()), None


def _extract_receipt_extra_protected_list(
    payload: dict[str, Any] | None,
    *,
    source_name: str,
) -> tuple[list[str], str | None]:
    """Extract raw ``extra_protected_paths`` strings from a JSON dict with strict type checking."""
    if not isinstance(payload, dict) or "extra_protected_paths" not in payload:
        return [], None
    raw_val = payload.get("extra_protected_paths")
    if raw_val is None:
        return [], None
    if not isinstance(raw_val, list):
        return [], f"Invalid 'extra_protected_paths' in {source_name}: expected list."
    out: list[str] = []
    for entry in raw_val:
        if not isinstance(entry, str) or not entry.strip():
            return [], f"Invalid entry in {source_name}['extra_protected_paths']: {entry!r}"
        out.append(entry.strip())
    return out, None


def _is_owned_ledger_for_report(
    eff_ledger_path: Path | None,
    *,
    active_root_raw: Path,
    logical_repo: Path,
    runs_root_raw: Path,
    runs_root: Path,
    task_id: str,
    allowed_report_ids: set[str],
    packet_root_task_id: str | None,
) -> bool:
    """Return True only when ``eff_ledger_path`` is safely inside an allowed task dir and binds to ``task_id``."""
    if eff_ledger_path is None:
        return False
    led_logical = _rebase_to_logical_repo(
        eff_ledger_path, active_root_raw=active_root_raw, logical_repo=logical_repo
    )
    if is_reparse_or_symlink(led_logical) or not led_logical.is_relative_to(runs_root_raw):
        return False
    if _check_segment_symlinks(runs_root_raw, led_logical) is not None:
        return False
    rel = led_logical.relative_to(runs_root_raw)
    if not rel.parts or rel.parts[0] not in allowed_report_ids:
        return False
    try:
        led_res = led_logical.resolve(strict=False)
    except OSError:
        return False
    if not led_res.is_relative_to(runs_root):
        return False
    rel_res = led_res.relative_to(runs_root)
    if not rel_res.parts or rel_res.parts[0] not in allowed_report_ids:
        return False
    if led_logical.is_file():
        raw_led = task_runner._read_optional_json_dict(led_logical)
        if not isinstance(raw_led, dict):
            return False
        if task_runner.validate_ledger_task_binding(
            raw_led, task_id=task_id, expected_root_task_id=packet_root_task_id
        ):
            return False
    return True


def cleanup_verified_frozen_trees(
    repo_root: Path,
    task_id: str,
    out_dir: Path,
    receipt_data: dict[str, Any],
    verifier_path: Path | None = None,
    review_path: Path | None = None,
    ledger_path: Path | None = None,
    tracker_path: Path | None = None,
    extra_protected_paths: Sequence[Path] | None = None,
) -> dict[str, Any]:
    """Remove disposable frozen working trees for a ``VERIFIED`` task while preserving audit artifacts."""
    cleaned_at = datetime.now(timezone.utc).isoformat()
    if not isinstance(receipt_data, dict) or receipt_data.get("conclusion") != "VERIFIED":
        return {
            "schema_version": 1,
            "cleaned_at_utc": cleaned_at,
            "task_id": task_id,
            "status": "SKIPPED",
            "reason": "Receipt conclusion is not 'VERIFIED'.",
            "deleted_count": 0,
            "refused_count": 0,
            "error_count": 0,
            "targets": [],
        }

    (
        active_root_raw,
        logical_repo,
        harness_dir_raw,
        runs_root_raw,
        runs_root,
        out_dir_logical,
        can_write_report,
        bad_root_path,
        root_junc_err,
    ) = _check_containment_roots_and_out_dir(
        repo_root=repo_root, out_dir=out_dir, task_id=task_id
    )

    rec_extra_raw, rec_extra_err = _extract_receipt_extra_protected_list(
        receipt_data, source_name="receipt_data"
    )
    eff_ledger_path: Path | None = ledger_path
    if root_junc_err is not None:
        report: dict[str, Any] = {
            "schema_version": 1,
            "cleaned_at_utc": cleaned_at,
            "task_id": task_id,
            "status": "REFUSED",
            "reason": root_junc_err,
            "deleted_count": 0,
            "refused_count": 1,
            "error_count": 0,
            "targets": [
                {
                    "path": str(bad_root_path or active_root_raw),
                    "status": "REFUSED",
                    "error": root_junc_err,
                }
            ],
            "extra_protected_paths": _merge_extra_protected_strs(
                extra_protected_paths, rec_extra_raw
            ),
        }
        if can_write_report and out_dir_logical.is_dir() and not is_reparse_or_symlink(out_dir_logical):
            _write_frozen_cleanup_report(out_dir_logical, report)
        return report

    report_path = out_dir_logical / "frozen-cleanup.json"
    can_lock_out_dir = (
        out_dir_logical.is_dir()
        and not is_reparse_or_symlink(out_dir_logical)
        and not is_reparse_or_symlink(report_path)
    )
    with ExitStack() as out_lock_stack:
        if can_lock_out_dir:
            try:
                out_lock_stack.enter_context(task_runner._ledger_lock(report_path))
            except (OSError, TimeoutError) as exc:
                err_msg = f"{type(exc).__name__}: {exc}"
                print(
                    f"[receipt] WARNING: Frozen tree cleanup failed acquiring out_dir report lock: {err_msg}",
                    file=sys.stderr,
                )
                return {
                    "schema_version": 1,
                    "cleaned_at_utc": cleaned_at,
                    "task_id": task_id,
                    "status": "ERROR",
                    "reason": err_msg,
                    "error": err_msg,
                    "deleted_count": 0,
                    "refused_count": 0,
                    "error_count": 1,
                    "targets": [],
                    "extra_protected_paths": _merge_extra_protected_strs(
                        extra_protected_paths, rec_extra_raw
                    ),
                }
        return _cleanup_verified_frozen_trees_locked(
            cleaned_at=cleaned_at,
            active_root_raw=active_root_raw,
            logical_repo=logical_repo,
            harness_dir_raw=harness_dir_raw,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            out_dir_logical=out_dir_logical,
            can_write_report=can_write_report,
            task_id=task_id,
            receipt_data=receipt_data,
            rec_extra_raw=rec_extra_raw,
            rec_extra_err=rec_extra_err,
            verifier_path=verifier_path,
            review_path=review_path,
            ledger_path=ledger_path,
            eff_ledger_path=eff_ledger_path,
            tracker_path=tracker_path,
            extra_protected_paths=extra_protected_paths,
        )


def _cleanup_verified_frozen_trees_locked(
    *,
    cleaned_at: str,
    active_root_raw: Path,
    logical_repo: Path,
    harness_dir_raw: Path,
    runs_root_raw: Path,
    runs_root: Path,
    out_dir_logical: Path,
    can_write_report: bool,
    task_id: str,
    receipt_data: dict[str, Any],
    rec_extra_raw: list[str],
    rec_extra_err: str | None,
    verifier_path: Path | None,
    review_path: Path | None,
    ledger_path: Path | None,
    eff_ledger_path: Path | None,
    tracker_path: Path | None,
    extra_protected_paths: Sequence[Path] | None,
) -> dict[str, Any]:
    """Execute frozen cleanup under the per-``out_dir`` ``frozen-cleanup.json`` lock."""
    sibling_cleanup_data: dict[str, Any] | None = None
    if out_dir_logical.is_dir() and not is_reparse_or_symlink(out_dir_logical):
        sibling_cleanup_data, sibling_err = _load_sibling_frozen_cleanup(out_dir_logical)
        if sibling_err is not None:
            print(f"[receipt] WARNING: {sibling_err}", file=sys.stderr)
            is_link_err = (
                "symlink/junction" in sibling_err or "non-regular" in sibling_err
            )
            fail_status = "REFUSED" if is_link_err else "ERROR"
            return {
                "schema_version": 1,
                "cleaned_at_utc": cleaned_at,
                "task_id": task_id,
                "status": fail_status,
                "reason": sibling_err,
                "error": sibling_err,
                "deleted_count": 0,
                "refused_count": 1 if is_link_err else 0,
                "error_count": 0 if is_link_err else 1,
                "targets": [
                    {
                        "path": str(out_dir_logical / "frozen-cleanup.json"),
                        "status": fail_status,
                        "error": sibling_err,
                    }
                ],
            }

    sib_extra_raw, _ = _extract_receipt_extra_protected_list(
        sibling_cleanup_data, source_name="frozen-cleanup.json"
    )
    raw_extra_combined: list[str | Path] = [
        *(extra_protected_paths or ()),
        *sib_extra_raw,
        *rec_extra_raw,
    ]
    fallback_extra_strs = _merge_extra_protected_strs(raw_extra_combined)

    if rec_extra_err is not None:
        report = {
            "schema_version": 1,
            "cleaned_at_utc": cleaned_at,
            "task_id": task_id,
            "status": "REFUSED",
            "reason": rec_extra_err,
            "deleted_count": 0,
            "refused_count": 1,
            "error_count": 0,
            "targets": [{"path": str(out_dir_logical), "status": "REFUSED", "error": rec_extra_err}],
            "extra_protected_paths": fallback_extra_strs,
        }
        if can_write_report and out_dir_logical.is_dir() and not is_reparse_or_symlink(out_dir_logical):
            _write_frozen_cleanup_report(out_dir_logical, report)
        return report

    try:
        pub_ok, pub_reason, expected_candidate_sha = _verify_published_receipt_files(
            out_dir=out_dir_logical,
            task_id=task_id,
            receipt_data=receipt_data,
        )
        if not pub_ok:
            report = {
                "schema_version": 1,
                "cleaned_at_utc": cleaned_at,
                "task_id": task_id,
                "status": "SKIPPED",
                "reason": pub_reason,
                "deleted_count": 0,
                "refused_count": 0,
                "error_count": 0,
                "targets": [],
                "extra_protected_paths": fallback_extra_strs,
            }
            if _is_owned_ledger_for_report(
                eff_ledger_path,
                active_root_raw=active_root_raw,
                logical_repo=logical_repo,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
                task_id=task_id,
                allowed_report_ids={task_id},
                packet_root_task_id=None,
            ):
                report["ledger_path"] = str(eff_ledger_path)
            if out_dir_logical.is_dir() and not is_reparse_or_symlink(out_dir_logical):
                _write_frozen_cleanup_report(out_dir_logical, report)
            return report

        if eff_ledger_path is None:
            eff_ledger_path = task_runner.find_ledger_path_for_task(
                task_id,
                repo_root=logical_repo,
            )

        run_dirs, root_task_id, packet_root_task_id, ownership_err, ownership_kind = _derive_task_run_dirs(
            active_root_raw=active_root_raw,
            logical_repo=logical_repo,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            task_id=task_id,
            out_dir=out_dir_logical,
            verifier_path=verifier_path,
            review_path=review_path,
            ledger_path=eff_ledger_path,
            tracker_path=tracker_path,
        )
        if ownership_err is not None:
            err_status = ownership_kind or "REFUSED"
            allowed_report_ids = {
                tid for tid in (task_id, root_task_id, packet_root_task_id) if tid
            }
            report = {
                "schema_version": 1,
                "cleaned_at_utc": cleaned_at,
                "task_id": task_id,
                "status": err_status,
                "reason": ownership_err,
                "deleted_count": 0,
                "refused_count": 1 if err_status == "REFUSED" else 0,
                "error_count": 0,
                "targets": (
                    [{"path": str(out_dir_logical), "status": "REFUSED", "error": ownership_err}]
                    if err_status == "REFUSED"
                    else []
                ),
                "extra_protected_paths": fallback_extra_strs,
            }
            if _is_owned_ledger_for_report(
                eff_ledger_path,
                active_root_raw=active_root_raw,
                logical_repo=logical_repo,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
                task_id=task_id,
                allowed_report_ids=allowed_report_ids,
                packet_root_task_id=packet_root_task_id,
            ):
                report["ledger_path"] = str(eff_ledger_path)
            out_in_foreign = (
                out_dir_logical.is_relative_to(runs_root_raw)
                and bool(out_dir_logical.relative_to(runs_root_raw).parts)
                and out_dir_logical.relative_to(runs_root_raw).parts[0] not in allowed_report_ids
            )
            if (
                not out_in_foreign
                and out_dir_logical.is_dir()
                and not is_reparse_or_symlink(out_dir_logical)
            ):
                _write_frozen_cleanup_report(out_dir_logical, report)
            return report

        allowed_task_ids = {
            tid for tid in (task_id, root_task_id, packet_root_task_id) if tid
        }
        validated_extra_protected, extra_err = _validate_extra_protected_paths(
            raw_extra_combined,
            active_root_raw=active_root_raw,
            logical_repo=logical_repo,
            harness_dir_raw=harness_dir_raw,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            allowed_task_ids=allowed_task_ids,
        )
        if extra_err is not None:
            report = {
                "schema_version": 1,
                "cleaned_at_utc": cleaned_at,
                "task_id": task_id,
                "status": "REFUSED",
                "reason": extra_err,
                "deleted_count": 0,
                "refused_count": 1,
                "error_count": 0,
                "targets": [{"path": str(out_dir_logical), "status": "REFUSED", "error": extra_err}],
                "extra_protected_paths": fallback_extra_strs,
            }
            if eff_ledger_path is not None:
                report["ledger_path"] = str(eff_ledger_path)
            _write_frozen_cleanup_report(out_dir_logical, report)
            return report
        extra_protected_strs = [str(p) for p in validated_extra_protected]

        eff_ledger_logical = (
            _rebase_to_logical_repo(
                eff_ledger_path, active_root_raw=active_root_raw, logical_repo=logical_repo
            )
            if eff_ledger_path is not None
            else None
        )
        tracker_logical = (
            _rebase_to_logical_repo(
                tracker_path, active_root_raw=active_root_raw, logical_repo=logical_repo
            )
            if tracker_path is not None
            else None
        )
        verifier_logical = (
            _rebase_to_logical_repo(
                verifier_path, active_root_raw=active_root_raw, logical_repo=logical_repo
            )
            if verifier_path is not None
            else None
        )
        review_logical = (
            _rebase_to_logical_repo(
                review_path, active_root_raw=active_root_raw, logical_repo=logical_repo
            )
            if review_path is not None
            else None
        )

        skip_reason = _check_cleanup_guards(
            task_id=task_id,
            active_root=logical_repo,
            run_dirs=run_dirs,
            root_task_id=root_task_id,
            expected_root_task_id=packet_root_task_id or root_task_id,
            ledger_path=eff_ledger_logical,
            tracker_path=tracker_logical,
            out_dir=out_dir_logical,
            verifier_path=verifier_logical,
            review_path=review_logical,
            expected_candidate_sha=expected_candidate_sha,
        )
        if skip_reason is not None:
            report = {
                "schema_version": 1,
                "cleaned_at_utc": cleaned_at,
                "task_id": task_id,
                "status": "SKIPPED",
                "reason": skip_reason,
                "deleted_count": 0,
                "refused_count": 0,
                "error_count": 0,
                "targets": [],
                "extra_protected_paths": extra_protected_strs,
            }
            if eff_ledger_logical is not None:
                report["ledger_path"] = str(eff_ledger_logical)
            _write_frozen_cleanup_report(out_dir_logical, report)
            return report

        targets = _discover_frozen_tree_targets(
            run_dirs=run_dirs,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            out_dir=out_dir_logical,
            verifier_path=verifier_logical,
            review_path=review_logical,
        )
        protected_paths = _collect_protected_cleanup_paths(
            out_dir=out_dir_logical,
            run_dirs=run_dirs,
            receipt_data=receipt_data,
            ledger_path=ledger_path,
            eff_ledger_path=eff_ledger_logical,
            tracker_path=tracker_logical,
            verifier_path=verifier_logical,
            review_path=review_logical,
            extra_protected_paths=validated_extra_protected,
        )
    except (OSError, TimeoutError, ValueError, RuntimeError) as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        print(
            f"[receipt] WARNING: Frozen tree cleanup failed during pre-check/discovery: {err_msg}",
            file=sys.stderr,
        )
        report = {
            "schema_version": 1,
            "cleaned_at_utc": cleaned_at,
            "task_id": task_id,
            "status": "ERROR",
            "reason": err_msg,
            "error": err_msg,
            "deleted_count": 0,
            "refused_count": 0,
            "error_count": 1,
            "targets": [],
            "extra_protected_paths": fallback_extra_strs,
        }
        if _is_owned_ledger_for_report(
            eff_ledger_path,
            active_root_raw=active_root_raw,
            logical_repo=logical_repo,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            task_id=task_id,
            allowed_report_ids={task_id},
            packet_root_task_id=None,
        ):
            report["ledger_path"] = str(eff_ledger_path)
        if out_dir_logical.is_dir() and not is_reparse_or_symlink(out_dir_logical):
            _write_frozen_cleanup_report(out_dir_logical, report)
        return report

    target_results: list[dict[str, Any]] = []
    for target in targets:
        ok, refuse_reason = _validate_frozen_cleanup_target(
            target,
            active_root_raw=active_root_raw,
            active_root=logical_repo,
            harness_dir_raw=harness_dir_raw,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            protected_paths=protected_paths,
        )
        if not ok:
            print(f"[receipt] WARNING: {refuse_reason}", file=sys.stderr)
            target_results.append(
                {
                    "path": str(target),
                    "status": "REFUSED",
                    "error": refuse_reason,
                }
            )
            continue
        try:
            cleanup_readonly_tree(target)
            target_results.append({"path": str(target), "status": "DELETED"})
        except OSError as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            print(
                f"[receipt] WARNING: Failed to clean frozen tree '{target}': {err_msg}",
                file=sys.stderr,
            )
            target_results.append(
                {"path": str(target), "status": "ERROR", "error": err_msg}
            )

    deleted_count = sum(1 for item in target_results if item["status"] == "DELETED")
    refused_count = sum(1 for item in target_results if item["status"] == "REFUSED")
    error_count = sum(1 for item in target_results if item["status"] == "ERROR")
    if error_count > 0:
        overall_status = "ERROR"
    elif refused_count > 0 or any(
        is_reparse_or_symlink(p)
        for p in (active_root_raw, logical_repo, harness_dir_raw, runs_root_raw)
    ):
        overall_status = "REFUSED"
    else:
        overall_status = "CLEANED"

    report = {
        "schema_version": 1,
        "cleaned_at_utc": cleaned_at,
        "task_id": task_id,
        "status": overall_status,
        "deleted_count": deleted_count,
        "refused_count": refused_count,
        "error_count": error_count,
        "targets": target_results,
        "extra_protected_paths": extra_protected_strs,
    }
    if eff_ledger_logical is not None:
        report["ledger_path"] = str(eff_ledger_logical)
    _write_frozen_cleanup_report(out_dir_logical, report)
    return report


def _infer_repo_root_from_receipt(
    receipt_path: Path,
    receipt_data: dict[str, Any] | None = None,
) -> Path:
    """Infer logical ``repo_root`` from ``receipt_path`` or ``receipt_data`` without resolving junctions."""
    receipt_abs = Path(os.path.abspath(receipt_path))
    for anc in receipt_abs.parents:
        if anc.name == "runs" and anc.parent.name == "harness":
            return anc.parent.parent
    for anc in receipt_abs.parents:
        if (anc / "harness" / "runs").is_dir():
            return anc
    if isinstance(receipt_data, dict):
        for key in ("ledger_path", "tracker_path", "verifier_path", "review_path"):
            raw_hint = receipt_data.get(key)
            if not isinstance(raw_hint, str) or not raw_hint.strip():
                continue
            hint_abs = Path(os.path.abspath(raw_hint.strip()))
            for anc in hint_abs.parents:
                if anc.name == "runs" and anc.parent.name == "harness":
                    return anc.parent.parent
            for anc in hint_abs.parents:
                if (anc / "harness" / "runs").is_dir():
                    return anc
    return REPO_ROOT


def _run_cleanup_frozen_only(args: argparse.Namespace) -> int:
    if args.receipt_json is None:
        print(
            "[receipt] --cleanup-frozen-only requires --receipt-json <path>.",
            file=sys.stderr,
        )
        return 2

    receipt_abs = Path(os.path.abspath(args.receipt_json))
    if is_reparse_or_symlink(receipt_abs):
        print(
            f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={receipt_abs.parent}",
        )
        print(
            f"[receipt] Refusing symlink/junction receipt.json: {receipt_abs}",
            file=sys.stderr,
        )
        return 2
    if not receipt_abs.is_file():
        print(f"[receipt] Receipt file not found: {receipt_abs}", file=sys.stderr)
        return 2

    try:
        receipt_data = json.loads(receipt_abs.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"[receipt] Invalid receipt JSON at {receipt_abs}: {exc}", file=sys.stderr)
        return 2

    if not isinstance(receipt_data, dict):
        print(f"[receipt] Receipt payload must be a JSON object: {receipt_abs}", file=sys.stderr)
        return 2

    conclusion = receipt_data.get("conclusion")
    if conclusion != "VERIFIED":
        print(
            f"[receipt] Refusing frozen tree cleanup: receipt conclusion is {conclusion!r}, not 'VERIFIED'.",
            file=sys.stderr,
        )
        return 2

    task_id = receipt_data.get("task_id")
    if not isinstance(task_id, str) or not task_id.strip():
        print(f"[receipt] Receipt missing valid 'task_id': {receipt_abs}", file=sys.stderr)
        return 2
    task_id = task_id.strip()

    active_root_raw = (
        Path(os.path.abspath(args.repo_root))
        if args.repo_root is not None
        else _infer_repo_root_from_receipt(receipt_abs, receipt_data)
    )
    (
        active_root_raw,
        logical_repo,
        harness_dir_raw,
        runs_root_raw,
        runs_root,
        out_dir,
        can_write_report,
        bad_root_path,
        root_junc_err,
    ) = _check_containment_roots_and_out_dir(
        repo_root=active_root_raw, out_dir=receipt_abs.parent, task_id=task_id
    )
    rec_extra_list, rec_extra_err = _extract_receipt_extra_protected_list(
        receipt_data, source_name="receipt.json"
    )
    cli_extra_paths = [
        Path(os.path.abspath(p))
        for p in (
            args.task_packet,
            args.red_proof_json,
            args.dispositions_json,
            args.debate_json,
            args.task_manifest,
            *(args.prior_review_json or ()),
        )
        if p is not None
    ]
    if root_junc_err is not None:
        refused_report = {
            "schema_version": 1,
            "cleaned_at_utc": datetime.now(timezone.utc).isoformat(),
            "task_id": task_id,
            "status": "REFUSED",
            "reason": root_junc_err,
            "deleted_count": 0,
            "refused_count": 1,
            "error_count": 0,
            "targets": [
                {
                    "path": str(bad_root_path or active_root_raw),
                    "status": "REFUSED",
                    "error": root_junc_err,
                }
            ],
            "extra_protected_paths": _merge_extra_protected_strs(
                rec_extra_list, cli_extra_paths
            ),
        }
        if can_write_report and out_dir.is_dir() and not is_reparse_or_symlink(out_dir):
            _write_frozen_cleanup_report(out_dir, refused_report)
        print(f"[receipt] {root_junc_err}", file=sys.stderr)
        print(
            f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
        )
        return 2

    report_path = out_dir / "frozen-cleanup.json"
    can_lock_out_dir = (
        out_dir.is_dir()
        and not is_reparse_or_symlink(out_dir)
        and not is_reparse_or_symlink(report_path)
    )
    with ExitStack() as out_lock_stack:
        if can_lock_out_dir:
            try:
                out_lock_stack.enter_context(task_runner._ledger_lock(report_path))
            except (OSError, TimeoutError) as exc:
                print(
                    f"[receipt] Failed acquiring out_dir report lock at {report_path}: {exc}",
                    file=sys.stderr,
                )
                print(
                    f"[receipt] cleanup_frozen status=ERROR deleted=0 refused=0 errors=1 out={out_dir}"
                )
                return 1
        return _run_cleanup_frozen_only_locked(
            args=args,
            receipt_data=receipt_data,
            task_id=task_id,
            active_root_raw=active_root_raw,
            logical_repo=logical_repo,
            harness_dir_raw=harness_dir_raw,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
            out_dir=out_dir,
            can_write_report=can_write_report,
            rec_extra_list=rec_extra_list,
            rec_extra_err=rec_extra_err,
            cli_extra_paths=cli_extra_paths,
        )


def _run_cleanup_frozen_only_locked(
    *,
    args: argparse.Namespace,
    receipt_data: dict[str, Any],
    task_id: str,
    active_root_raw: Path,
    logical_repo: Path,
    harness_dir_raw: Path,
    runs_root_raw: Path,
    runs_root: Path,
    out_dir: Path,
    can_write_report: bool,
    rec_extra_list: list[str],
    rec_extra_err: str | None,
    cli_extra_paths: list[Path],
) -> int:
    """Execute ``--cleanup-frozen-only`` sibling read, CLI validation, and cleanup under ``out_dir`` lock."""
    sibling_cleanup_data, sibling_err = _load_sibling_frozen_cleanup(out_dir)
    if sibling_err is not None:
        is_link_err = "symlink/junction" in sibling_err or "non-regular" in sibling_err
        print(f"[receipt] {sibling_err}", file=sys.stderr)
        if is_link_err:
            print(
                f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
            )
            return 2
        print(
            f"[receipt] cleanup_frozen status=ERROR deleted=0 refused=0 errors=1 out={out_dir}"
        )
        return 1

    sib_extra_list, sib_extra_err = _extract_receipt_extra_protected_list(
        sibling_cleanup_data, source_name="frozen-cleanup.json"
    )
    cli_fallback_extra = _merge_extra_protected_strs(
        rec_extra_list, sib_extra_list, cli_extra_paths
    )

    ledger_path: Path | None = None
    if args.ledger is not None:
        ledger_path = Path(os.path.abspath(args.ledger))
    else:
        for raw_led_hint in (
            receipt_data.get("ledger_path"),
            sibling_cleanup_data.get("ledger_path") if sibling_cleanup_data else None,
        ):
            if not isinstance(raw_led_hint, str) or not raw_led_hint.strip():
                continue
            cand_led, led_err = _validate_safe_runs_subpath(
                raw_led_hint.strip(),
                active_root=logical_repo,
                harness_dir_raw=harness_dir_raw,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
            )
            if led_err:
                refused_report = {
                    "schema_version": 1,
                    "cleaned_at_utc": datetime.now(timezone.utc).isoformat(),
                    "task_id": task_id,
                    "status": "REFUSED",
                    "reason": led_err,
                    "deleted_count": 0,
                    "refused_count": 1,
                    "error_count": 0,
                    "targets": [{"path": str(out_dir), "status": "REFUSED", "error": led_err}],
                    "extra_protected_paths": cli_fallback_extra,
                }
                if can_write_report and out_dir.is_dir() and not is_reparse_or_symlink(out_dir):
                    _write_frozen_cleanup_report(out_dir, refused_report)
                print(f"[receipt] {led_err}", file=sys.stderr)
                print(
                    f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
                )
                return 2
            if cand_led is not None and cand_led.is_file():
                ledger_path = cand_led
                break
        if ledger_path is None:
            ledger_path = task_runner.find_ledger_path_for_task(task_id, repo_root=logical_repo)

    verifier_path = (
        Path(os.path.abspath(args.verifier_json)) if args.verifier_json is not None else None
    )
    if verifier_path is None:
        raw_ver_hint = receipt_data.get("verifier_path")
        if isinstance(raw_ver_hint, str) and raw_ver_hint.strip():
            cand_ver, ver_err = _validate_safe_runs_subpath(
                raw_ver_hint.strip(),
                active_root=logical_repo,
                harness_dir_raw=harness_dir_raw,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
            )
            if ver_err and "symlink/junction" in ver_err:
                print(f"[receipt] {ver_err}", file=sys.stderr)
                print(
                    f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
                )
                return 2
            if cand_ver is not None and cand_ver.is_file():
                verifier_path = cand_ver

    review_path = (
        Path(os.path.abspath(args.review_json)) if args.review_json is not None else None
    )
    if review_path is None:
        raw_rev_hint = receipt_data.get("review_path")
        if isinstance(raw_rev_hint, str) and raw_rev_hint.strip():
            cand_rev, rev_err = _validate_safe_runs_subpath(
                raw_rev_hint.strip(),
                active_root=logical_repo,
                harness_dir_raw=harness_dir_raw,
                runs_root_raw=runs_root_raw,
                runs_root=runs_root,
            )
            if rev_err and "symlink/junction" in rev_err:
                print(f"[receipt] {rev_err}", file=sys.stderr)
                print(
                    f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
                )
                return 2
            if cand_rev is not None and cand_rev.is_file():
                review_path = cand_rev

    tracker_id = task_id
    if ledger_path is not None and ledger_path.is_file() and not is_reparse_or_symlink(ledger_path):
        raw_led = task_runner._read_optional_json_dict(ledger_path)
        if isinstance(raw_led, dict) and raw_led.get("root_task_id"):
            tracker_id = str(raw_led["root_task_id"])

    tracker_path: Path | None = None
    raw_trk_hint = receipt_data.get("tracker_path")
    if isinstance(raw_trk_hint, str) and raw_trk_hint.strip():
        cand_trk, trk_err = _validate_safe_runs_subpath(
            raw_trk_hint.strip(),
            active_root=logical_repo,
            harness_dir_raw=harness_dir_raw,
            runs_root_raw=runs_root_raw,
            runs_root=runs_root,
        )
        if trk_err and "symlink/junction" in trk_err:
            print(f"[receipt] {trk_err}", file=sys.stderr)
            print(
                f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
            )
            return 2
        if cand_trk is not None and cand_trk.is_file():
            tracker_path = cand_trk
    if tracker_path is None:
        try:
            task_runner._validate_safe_task_id(tracker_id, "root_task_id")
            cand_tracker = task_runner.default_g4_tracker_path(
                tracker_id, repo_root=logical_repo
            )
            if cand_tracker.is_file():
                tracker_path = cand_tracker
        except ValueError:
            tracker_path = None

    if rec_extra_err is not None or sib_extra_err is not None:
        bad_msg = rec_extra_err or sib_extra_err or "Invalid extra_protected_paths."
        print(f"[receipt] {bad_msg}", file=sys.stderr)
        print(
            f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
        )
        return 2

    raw_cli_extra = [*rec_extra_list, *sib_extra_list, *cli_extra_paths]
    validated_extra, extra_err = _validate_extra_protected_paths(
        raw_cli_extra,
        active_root_raw=active_root_raw,
        logical_repo=logical_repo,
        harness_dir_raw=harness_dir_raw,
        runs_root_raw=runs_root_raw,
        runs_root=runs_root,
    )
    if extra_err is not None:
        refused_report = {
            "schema_version": 1,
            "cleaned_at_utc": datetime.now(timezone.utc).isoformat(),
            "task_id": task_id,
            "status": "REFUSED",
            "reason": extra_err,
            "deleted_count": 0,
            "refused_count": 1,
            "error_count": 0,
            "targets": [{"path": str(out_dir), "status": "REFUSED", "error": extra_err}],
            "extra_protected_paths": cli_fallback_extra,
        }
        if can_write_report and out_dir.is_dir() and not is_reparse_or_symlink(out_dir):
            _write_frozen_cleanup_report(out_dir, refused_report)
        print(f"[receipt] {extra_err}", file=sys.stderr)
        print(
            f"[receipt] cleanup_frozen status=REFUSED deleted=0 refused=1 errors=0 out={out_dir}"
        )
        return 2

    result = cleanup_verified_frozen_trees(
        repo_root=active_root_raw,
        task_id=task_id,
        out_dir=out_dir,
        receipt_data=receipt_data,
        verifier_path=verifier_path,
        review_path=review_path,
        ledger_path=ledger_path,
        tracker_path=tracker_path,
        extra_protected_paths=validated_extra,
    )
    print(
        f"[receipt] cleanup_frozen status={result['status']} "
        f"deleted={result['deleted_count']} refused={result['refused_count']} "
        f"errors={result['error_count']} out={out_dir}"
    )
    if result["status"] in {"SKIPPED", "REFUSED"}:
        return 2
    if result["status"] == "ERROR":
        return 1
    if result["status"] == "CLEANED":
        return 0
    return 2


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generate immutable task gate receipt.")
    parser.add_argument("--task-id", default=None)
    parser.add_argument("--phase", type=int, default=None, choices=range(0, 7))
    parser.add_argument("--base-sha", default=None)
    parser.add_argument("--candidate-sha", default=None)
    parser.add_argument("--verifier-json", type=Path, default=None)
    parser.add_argument("--review-json", type=Path, default=None)
    parser.add_argument(
        "--prior-review-json",
        action="append",
        type=Path,
        default=None,
        help="Optional prior consolidated-review.json path(s) for verifying historical FIXED dispositions.",
    )
    parser.add_argument("--bugfix", action="store_true")
    parser.add_argument("--red-proof-json", type=Path, default=None)
    parser.add_argument("--dispositions-json", type=Path, default=None)
    parser.add_argument("--debate-json", type=Path, default=None)
    parser.add_argument("--task-manifest", type=Path, default=None, help="Optional task manifest JSON verifying is_bugfix and base_sha.")
    parser.add_argument(
        "--task-packet",
        type=Path,
        default=None,
        help="Optional Task Packet path for Root Task ID discovery.",
    )
    parser.add_argument(
        "--ledger",
        type=Path,
        default=None,
        help="Optional task ledger.json path for G5 ceiling and state checks.",
    )
    parser.add_argument(
        "--require-ledger",
        action="store_true",
        help="Require a valid ledger.json and fail closed (BLOCKED) if missing.",
    )
    parser.add_argument("--require-frozen", action="store_true", help="Require frozen_commit_archive verification evidence.")
    parser.add_argument(
        "--verify-red-proof",
        action="store_true",
        help="Re-execute bugfix RED->GREEN test commands in isolated frozen git-archive trees.",
    )
    parser.add_argument("--attempt-id", type=str, default=None, help="Optional attempt identifier for default write-once path.")
    parser.add_argument("--repo-root", type=Path, default=None)
    parser.add_argument("--behavior", type=str, default="")
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument(
        "--cleanup-frozen-only",
        action="store_true",
        help="Standalone retry mode: clean disposable frozen trees for an already-VERIFIED receipt.json.",
    )
    parser.add_argument(
        "--receipt-json",
        type=Path,
        default=None,
        help="Path to an existing receipt.json when running with --cleanup-frozen-only.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.cleanup_frozen_only:
        return _run_cleanup_frozen_only(args)

    missing_flags = [
        flag
        for flag, val in (
            ("--task-id", args.task_id),
            ("--phase", args.phase),
            ("--base-sha", args.base_sha),
            ("--candidate-sha", args.candidate_sha),
            ("--verifier-json", args.verifier_json),
        )
        if val is None
    ]
    if missing_flags:
        parser.error(f"the following arguments are required: {', '.join(missing_flags)}")

    if args.task_manifest is not None:
        manifest_err = _validate_task_manifest(args.task_manifest, args)
        if manifest_err:
            print(f"[receipt] BLOCKED — {manifest_err}", file=sys.stderr)
            return 2

    active_root_raw = (
        Path(os.path.abspath(args.repo_root))
        if args.repo_root is not None
        else REPO_ROOT
    )
    _, logical_repo_for_out, root_junc_err_for_out = _normalize_logical_repo_root(active_root_raw)
    if args.out_dir is not None:
        out_abs = Path(os.path.abspath(args.out_dir))
        if root_junc_err_for_out is None:
            rebased_out = _rebase_to_logical_repo(
                out_abs, active_root_raw=active_root_raw, logical_repo=logical_repo_for_out
            )
            if rebased_out.is_relative_to(logical_repo_for_out):
                out_dir = rebased_out
            elif out_abs.parent == out_abs or is_reparse_or_symlink(out_abs):
                out_dir = out_abs
            else:
                out_dir = out_abs.parent.resolve(strict=False) / out_abs.name
        else:
            out_dir = out_abs
    else:
        attempt_stamp = args.attempt_id or f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')}-{os.getpid()}"
        out_dir = Path(
            os.path.abspath(
                REPO_ROOT
                / "harness"
                / "runs"
                / args.task_id
                / "attempts"
                / f"{attempt_stamp}-{args.candidate_sha[:12]}"
            )
        )

    receipt_json_path = out_dir / "receipt.json"
    receipt_md_path = out_dir / "receipt.md"
    if receipt_json_path.exists():
        print(f"[receipt] Write-once refusal: {receipt_json_path} already exists.", file=sys.stderr)
        return 2

    out_dir.mkdir(parents=True, exist_ok=True)

    active_root = active_root_raw.resolve()
    packet_candidate = args.task_packet or (
        active_root / "harness" / "runs" / args.task_id / "packet.md"
    )
    raw_extra_protected = [
        p
        for p in (
            packet_candidate,
            args.task_packet,
            args.red_proof_json,
            args.dispositions_json,
            args.debate_json,
            args.task_manifest,
            *(args.prior_review_json or ()),
        )
        if p is not None
    ]
    extra_protected_strs = sorted({str(Path(os.path.abspath(p))) for p in raw_extra_protected})
    expected_root_id = task_runner.extract_root_task_id(
        task_packet=packet_candidate,
        task_manifest=args.task_manifest,
    )
    ledger_path: Path | None
    if args.ledger is not None:
        ledger_path = args.ledger.resolve()
    else:
        ledger_path = task_runner.find_ledger_path_for_task(
            args.task_id,
            repo_root=active_root,
            task_packet=packet_candidate,
            task_manifest=args.task_manifest,
        )

    tracker_id = expected_root_id or args.task_id
    if ledger_path is not None and ledger_path.is_file():
        raw_led = task_runner._read_optional_json_dict(ledger_path)
        if isinstance(raw_led, dict) and raw_led.get("root_task_id"):
            tracker_id = str(raw_led["root_task_id"])

    tracker_path: Path | None = None
    try:
        task_runner._validate_safe_task_id(tracker_id, "root_task_id")
        cand_tracker = task_runner.default_g4_tracker_path(tracker_id, repo_root=active_root)
        if cand_tracker.is_file():
            tracker_path = cand_tracker
    except ValueError:
        tracker_path = None

    dispositions_obj = _load_optional_json(args.dispositions_json)
    explicit_missing = args.ledger is not None and (
        ledger_path is None or not ledger_path.is_file()
    )

    def _eval_write_and_transition_locked() -> tuple[dict[str, Any] | None, int | None]:
        ledger_data: dict[str, Any] | None = None
        ledger_load_err: str | None = None
        if ledger_path is not None and ledger_path.is_file():
            try:
                ledger_data = task_runner.load_ledger(ledger_path, repo_root=active_root)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                ledger_load_err = f"Invalid ledger.json at {ledger_path}: {exc}"

        tracker_data: dict[str, Any] | None = None
        if tracker_path is not None and tracker_path.is_file():
            try:
                tracker_data = task_runner.load_g4_tracker(tracker_path, task_id=tracker_id)
            except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                if not ledger_load_err:
                    ledger_load_err = f"Invalid g4-tracker.json at {tracker_path}: {exc}"

        artifact_hashes: dict[str, Any] = {
            "verifier_json_sha256": _sha256_file(args.verifier_json),
            "review_json_sha256": _sha256_file(args.review_json),
            "red_proof_json_sha256": _sha256_file(args.red_proof_json),
            "dispositions_json_sha256": _sha256_file(args.dispositions_json),
            "debate_json_sha256": _sha256_file(args.debate_json),
            "task_manifest_json_sha256": _sha256_file(args.task_manifest),
        }
        prior_reviews_list: list[dict[str, Any]] | None = None
        if args.prior_review_json:
            artifact_hashes["prior_review_json_sha256"] = [
                _sha256_file(p) for p in args.prior_review_json
            ]
            prior_reviews_list = []
            for prior_path in args.prior_review_json:
                loaded_prior = _load_optional_json(prior_path)
                if isinstance(loaded_prior, dict):
                    prior_reviews_list.append(loaded_prior)
        if ledger_path is not None and ledger_path.is_file():
            artifact_hashes["ledger_json_sha256"] = _sha256_file(ledger_path)

        receipt = evaluate_receipt(
            task_id=args.task_id,
            phase=args.phase,
            base_sha=args.base_sha,
            candidate_sha=args.candidate_sha,
            verifier_data=_load_optional_json(args.verifier_json),
            review_data=_load_optional_json(args.review_json),
            is_bugfix=args.bugfix,
            red_proof=_load_optional_json(args.red_proof_json),
            dispositions=dispositions_obj,
            prior_reviews=prior_reviews_list,
            debate_data=_load_optional_json(args.debate_json),
            behavior_summary=args.behavior,
            artifact_hashes=artifact_hashes,
            repo_root=active_root,
            require_frozen=args.require_frozen,
            verify_red_proof=bool(args.verify_red_proof or args.require_frozen),
            ledger_data=ledger_data,
            tracker_data=tracker_data,
            require_ledger=bool(args.require_ledger or explicit_missing),
            expected_root_task_id=expected_root_id,
            packet_candidate=packet_candidate,
        )
        if ledger_load_err and ledger_load_err not in receipt["blockers"]:
            receipt["blockers"].append(ledger_load_err)
            receipt["conclusion"] = "BLOCKED"

        if ledger_path is not None:
            receipt["ledger_path"] = str(ledger_path)
        if tracker_path is not None:
            receipt["tracker_path"] = str(tracker_path)
        if args.verifier_json is not None:
            receipt["verifier_path"] = str(args.verifier_json.resolve())
        if args.review_json is not None:
            receipt["review_path"] = str(args.review_json.resolve())
        receipt["extra_protected_paths"] = extra_protected_strs

        if receipt_json_path.exists() or receipt_md_path.exists():
            print(
                f"[receipt] Write-once refusal: {receipt_json_path} or "
                f"{receipt_md_path} already exists.",
                file=sys.stderr,
            )
            return None, 2

        orig_ledger_bytes: bytes | None = None
        ledger_mutated = False
        if (
            receipt["conclusion"] == "VERIFIED"
            and ledger_path is not None
            and ledger_path.is_file()
        ):
            try:
                orig_ledger_bytes = ledger_path.read_bytes()
                cur_ledger = task_runner.load_ledger(ledger_path, repo_root=active_root)
                if cur_ledger["state"] == "READY_FOR_ACCEPTANCE":
                    _, g5_rc = task_runner.record_gate_outcome(
                        ledger_path,
                        gate="G5",
                        outcome="VERIFIED",
                        candidate_sha=args.candidate_sha,
                    )
                    if g5_rc != 0:
                        return None, 2
                    ledger_mutated = True
                elif (
                    _has_refuted_current_blocking(receipt.get("review_summary"))
                    and cur_ledger["state"] in {"ACTIVE_PEER_G1", "NEEDS_REPLAN"}
                    and cur_ledger.get("last_g4_candidate_sha") == args.candidate_sha
                ):
                    cur_ledger["state"] = "VERIFIED"
                    cur_ledger["candidate_sha"] = args.candidate_sha
                    cur_ledger["consecutive_failed_candidates"] = 0
                    cur_ledger["transient_retries_in_stage"] = 0
                    task_runner._append_event(
                        cur_ledger,
                        "G5_VERIFIED",
                        {"candidate_sha": args.candidate_sha, "via_dispositions": True},
                    )
                    task_runner.save_ledger(ledger_path, cur_ledger)
                    ledger_mutated = True
            except (OSError, ValueError) as exc:
                print(
                    f"[receipt] Failed to persist G5_VERIFIED transition to "
                    f"{ledger_path}: {exc}",
                    file=sys.stderr,
                )
                return None, 2

        created_receipts: list[Path] = []
        try:
            with receipt_json_path.open("x", encoding="utf-8") as fh:
                created_receipts.append(receipt_json_path)
                fh.write(json.dumps(receipt, indent=2) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            with receipt_md_path.open("x", encoding="utf-8") as fh:
                created_receipts.append(receipt_md_path)
                fh.write(render_receipt_markdown(receipt))
                fh.flush()
                os.fsync(fh.fileno())
            _fsync_dir_if_supported(out_dir)
        except OSError as exc:
            for created_p in created_receipts:
                try:
                    created_p.unlink(missing_ok=True)
                except OSError:
                    pass
            if ledger_mutated and orig_ledger_bytes is not None and ledger_path is not None:
                try:
                    task_runner._atomic_write_bytes(ledger_path, orig_ledger_bytes)
                except OSError:
                    pass
            print(
                f"[receipt] Failed to publish receipt artifacts at {out_dir}: {exc}",
                file=sys.stderr,
            )
            return None, 2
        return receipt, None

    if tracker_path is not None:
        with task_runner._ledger_lock(tracker_path):
            if ledger_path is not None:
                with task_runner._ledger_lock(ledger_path):
                    receipt, err_rc = _eval_write_and_transition_locked()
            else:
                receipt, err_rc = _eval_write_and_transition_locked()
    elif ledger_path is not None:
        with task_runner._ledger_lock(ledger_path):
            receipt, err_rc = _eval_write_and_transition_locked()
    else:
        receipt, err_rc = _eval_write_and_transition_locked()

    if err_rc is not None or receipt is None:
        return err_rc if err_rc is not None else 2

    print(f"[receipt] conclusion={receipt['conclusion']} out={out_dir}")

    if receipt["conclusion"] == "VERIFIED":
        try:
            cleanup_verified_frozen_trees(
                repo_root=active_root_raw,
                task_id=args.task_id,
                out_dir=out_dir,
                receipt_data=receipt,
                verifier_path=args.verifier_json,
                review_path=args.review_json,
                ledger_path=ledger_path,
                tracker_path=tracker_path,
                extra_protected_paths=[Path(p) for p in extra_protected_strs],
            )
        except (OSError, TimeoutError, ValueError, RuntimeError) as exc:
            print(
                f"[receipt] WARNING: Post-VERIFIED frozen tree cleanup failed: {exc}",
                file=sys.stderr,
            )
        return 0
    if receipt["conclusion"] == "BLOCKED":
        return 2
    return 1


if __name__ == "__main__":
    sys.exit(main())
