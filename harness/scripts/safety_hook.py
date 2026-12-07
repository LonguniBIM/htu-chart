"""Antigravity PreToolUse safety hook for topstep-chart-app.

Protects:
  1. Upstream fork lightweight-charts/ ('deny' in Peer worktrees, 'ask' otherwise).
  2. Secret .env* files excluding .env.example ('deny' in Peer, 'ask' otherwise).
  3. Protected harness files (.agents/hooks.json, harness/runs/**, model-policy.json).
  4. Prop Firm Hard Read-Only boundary inside app code (hard 'deny', NC-08 canonicalized).
  5. Model policy & orchestration guards for swarm, invoke_subagent, and run_command.

Note on boundary scope: local hook checks enforce the swarm dispatch boundary
(``swarm(action="add")`` / ``swarm(action="model")``) and do not claim universal
resistance against arbitrary shell commands outside the swarm boundary. Role
Separation (R2 §4B) preserves ``gemini-4-neon-medium`` for CLI Coordinator and
G4 reviewer ``run_command`` invocations while hard-disabling Neon Peer escalation.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import re
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
MANDATORY_EXCLUDED_MODEL_PREFIXES = (
    "gemini-3.8-flash",
    "gemini-4-argon",
    "gemini-pro-orchestrator-argon",
    "gemini-3.7-flash",
    "gemini-2.5-pro",
)
DISCONTINUED_SUBAGENT_TIERS = frozenset({"flash", "flash_lite"})
ESCALATION_ONLY_PEER_MODELS = ("gemini-4-neon-medium",)
REQUIRED_GRANT_CONSUME_STATE = "ACTIVE_PEER_G1"
SAFE_GRANT_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ESCALATION_GRANT_TOKEN_RE = re.compile(r"\[ESCALATION_GRANT:([^\]]+)\]")

FORBIDDEN_READONLY_URL_RE = re.compile(r"(/api/Order|/api/Position|/hubs/user)", re.IGNORECASE)
FORBIDDEN_READONLY_METHOD_RE = re.compile(
    r"\b(placeOrder|cancelOrder|modifyOrder|closePosition)\b"
)
NET_CLIENT_RE = re.compile(
    r"\b(curl|wget|Invoke-WebRequest|Invoke-RestMethod|iwr|irm)\b",
    re.IGNORECASE,
)
SHELL_WRITE_OP_RE = re.compile(
    r"(?<![-=>&])>>?(?![=&>])|\b(?:Out-File|Set-Content|Add-Content|"
    r"Copy-Item|Move-Item|Remove-Item|New-Item|Clear-Content|Tee-Object|"
    r"rm|del|cp|mv)\b",
    re.IGNORECASE,
)
ENV_TARGET_RE = re.compile(r"(?<![A-Za-z0-9_])\.env(?:\.[A-Za-z0-9_-]+)?", re.IGNORECASE)
GIT_COMMIT_HEAD_RE = re.compile(r"^\s*git\b(?:\s+-C\s+\S+)?\s+commit\b", re.IGNORECASE)
GIT_PUSH_RE = re.compile(r"(?:^|[;&|]\s*)git\b(?:\s+-C\s+\S+)?\s+push\b", re.IGNORECASE)
SAFE_COMMIT_MSG_RE = re.compile(
    r"(?:^|\s)(?:-m|--message)(?:\s+|=)(?:'[^'\r\n]*'|\"[^\"$`\r\n]*\")"
)
GIT_LWC_DIR_RE = re.compile(
    r"\bgit\b[^\r\n]*\s-C\s+['\"]?[^\s'\"]*lightweight-charts",
    re.IGNORECASE,
)


def _deny(reason: str) -> dict[str, str]:
    return {"decision": "deny", "reason": reason}


def _ask(reason: str) -> dict[str, str]:
    return {"decision": "ask", "reason": reason}


def _allow() -> dict[str, str]:
    return {"decision": "allow"}


def _extract_path(args: dict[str, Any]) -> str:
    for key in ("Path", "TargetFile", "path", "file_path", "target_file"):
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _extract_written_text(args: dict[str, Any]) -> str:
    chunks: list[str] = []
    for key in (
        "Content",
        "Replacement",
        "CodeContent",
        "content",
        "replacement",
        "ReplacementContent",
    ):
        val = args.get(key)
        if isinstance(val, str):
            chunks.append(val)
    chunks_list = args.get("ReplacementChunks")
    if isinstance(chunks_list, list):
        for chunk in chunks_list:
            if isinstance(chunk, dict) and isinstance(chunk.get("ReplacementContent"), str):
                chunks.append(chunk["ReplacementContent"])
    return "\n".join(chunks)


def _is_peer_worktree(cwd_str: str) -> bool:
    norm = cwd_str.replace("\\", "/").lower()
    return "/worktrees/" in norm or "/swarm-peer-" in norm


def _resolve_target_path(raw_path: str, base_cwd: Path) -> Path:
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        candidate = base_cwd / candidate
    return candidate.resolve(strict=False)


def _normalize_model_slug(val: str) -> str:
    return re.sub(r"[\s_()-]+", "-", val.strip().lower()).strip("-")


def _matches_escalation_only_peer_model(
    model: str,
    escalation_models: tuple[str, ...] = ESCALATION_ONLY_PEER_MODELS,
) -> bool:
    """Return True when ``model`` matches an escalation-only Peer model (hard-disabled)."""
    raw = model.strip()
    if not raw:
        return False
    slug = _normalize_model_slug(raw)
    tail = slug.rsplit("/", 1)[-1]
    for esc in (*ESCALATION_ONLY_PEER_MODELS, *escalation_models):
        esc_slug = _normalize_model_slug(esc)
        if not esc_slug:
            continue
        for candidate in (slug, tail):
            if (
                candidate == esc_slug
                or candidate.startswith(f"{esc_slug}-")
                or candidate.startswith(f"{esc_slug}:")
            ):
                return True
    return False


def _matches_excluded_model(model: str, prefixes: tuple[str, ...]) -> bool:
    low = model.strip().lower()
    if not low:
        return False
    slug = _normalize_model_slug(model)
    if "orchestrator-argon" in slug:
        return True
    for prefix in prefixes:
        p_low = prefix.strip().lower()
        p_slug = _normalize_model_slug(prefix)
        if low.startswith(p_low) or slug.startswith(p_slug):
            return True
    return False


def _validate_policy_obj(data: Any) -> str | None:
    if not isinstance(data, dict):
        return "model-policy.json must be a JSON object."
    prefixes = data.get("excluded_model_prefixes")
    if not isinstance(prefixes, list) or not all(
        isinstance(p, str) and p.strip() for p in prefixes
    ):
        return "model-policy.json 'excluded_model_prefixes' must be a list of non-empty strings."
    present_low = {p.strip().lower() for p in prefixes}
    missing = [p for p in MANDATORY_EXCLUDED_MODEL_PREFIXES if p.lower() not in present_low]
    if missing:
        return f"model-policy.json missing mandatory excluded_model_prefixes: {missing}"

    merged_prefixes = tuple(
        dict.fromkeys([*MANDATORY_EXCLUDED_MODEL_PREFIXES, *(p.strip() for p in prefixes)])
    )
    if "escalation_only_peer_models" in data:
        esc = data.get("escalation_only_peer_models")
        if not isinstance(esc, list) or not all(isinstance(m, str) and m.strip() for m in esc):
            return "model-policy.json 'escalation_only_peer_models' must be a list of non-empty strings."

    roles = data.get("roles", {})
    if not isinstance(roles, dict):
        return "model-policy.json 'roles' must be an object."

    for role_key, role_val in roles.items():
        if not isinstance(role_val, dict):
            continue
        for field in (
            "selected_model",
            "selected_mode",
            "fallback_model",
            "planner_label",
            "internal_executor_label",
        ):
            val = role_val.get(field)
            if isinstance(val, str) and _matches_excluded_model(val, merged_prefixes):
                return f"Excluded model {val!r} found in active role '{role_key}.{field}'."
        if role_key == "independent_reviewer_fallbacks":
            routes = role_val.get("qualified_routes", [])
            if not isinstance(routes, list):
                return "independent_reviewer_fallbacks.qualified_routes must be a list."
            for item in routes:
                model_val = item.get("model") if isinstance(item, dict) else item
                if isinstance(model_val, str) and _matches_excluded_model(
                    model_val, merged_prefixes
                ):
                    return f"Excluded model {model_val!r} found in qualified_routes."
    return None


def _extract_escalation_models_from_policy_data(data: dict[str, Any]) -> tuple[str, ...]:
    merged: list[str] = list(ESCALATION_ONLY_PEER_MODELS)
    seen = {_normalize_model_slug(m) for m in merged}
    raw_list = data.get("escalation_only_peer_models")
    if isinstance(raw_list, list):
        for item in raw_list:
            if isinstance(item, str) and item.strip():
                cleaned = item.strip()
                slug = _normalize_model_slug(cleaned)
                if slug and slug not in seen:
                    merged.append(cleaned)
                    seen.add(slug)
    roles = data.get("roles")
    if isinstance(roles, dict):
        esc_role = roles.get("peer_escalation")
        if isinstance(esc_role, dict):
            role_list = esc_role.get("escalation_only_peer_models")
            if isinstance(role_list, list):
                for item in role_list:
                    if isinstance(item, str) and item.strip():
                        cleaned = item.strip()
                        slug = _normalize_model_slug(cleaned)
                        if slug and slug not in seen:
                            merged.append(cleaned)
                            seen.add(slug)
    return tuple(merged)


def _extract_enable_escalated_peer(data: dict[str, Any]) -> bool:
    roles = data.get("roles")
    if isinstance(roles, dict):
        esc_role = roles.get("peer_escalation")
        if isinstance(esc_role, dict):
            return esc_role.get("enable_escalated_peer") is True
    return False


def _load_disk_policy_state(
    base_cwd: Path,
) -> tuple[tuple[str, ...], tuple[str, ...], bool, str | None]:
    candidates = [base_cwd / "harness" / "model-policy.json"]
    repo_policy = REPO_ROOT / "harness" / "model-policy.json"
    if repo_policy not in candidates:
        candidates.append(repo_policy)
    policy_path = next((p for p in candidates if p.is_file()), None)
    if policy_path is None:
        return MANDATORY_EXCLUDED_MODEL_PREFIXES, ESCALATION_ONLY_PEER_MODELS, False, None

    try:
        data = json.loads(policy_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            ESCALATION_ONLY_PEER_MODELS,
            False,
            f"Corrupt model-policy.json: {exc}",
        )

    err = _validate_policy_obj(data)
    if err:
        return MANDATORY_EXCLUDED_MODEL_PREFIXES, ESCALATION_ONLY_PEER_MODELS, False, err

    prefixes = [p.strip() for p in data["excluded_model_prefixes"]]
    merged = tuple(dict.fromkeys([*MANDATORY_EXCLUDED_MODEL_PREFIXES, *prefixes]))
    esc_models = _extract_escalation_models_from_policy_data(data)
    enable_esc = _extract_enable_escalated_peer(data)
    return merged, esc_models, enable_esc, None


def _load_disk_policy_bundle(
    base_cwd: Path,
) -> tuple[tuple[str, ...], tuple[str, ...], str | None]:
    merged, esc_models, _, err = _load_disk_policy_state(base_cwd)
    return merged, esc_models, err


def _load_disk_policy(base_cwd: Path) -> tuple[tuple[str, ...], str | None]:
    merged, _, err = _load_disk_policy_bundle(base_cwd)
    return merged, err


def _compute_resulting_policy_text(
    tool_name: str,
    args: dict[str, Any],
    resolved: Path,
) -> str | None:
    is_write_op = (
        tool_name in {"write_file", "write_to_file"}
        or "Content" in args
        or "CodeContent" in args
        or "content" in args
    )
    if is_write_op:
        if bool(args.get("Append") or args.get("append")):
            return None
        for key in ("Content", "CodeContent", "content"):
            if key in args:
                val = args.get(key)
                return val if isinstance(val, str) else None
        return None

    if not resolved.is_file():
        return None

    text = resolved.read_text(encoding="utf-8", errors="replace")
    if "Target" in args and "Replacement" in args:
        target = args["Target"]
        replacement = args["Replacement"]
        if not isinstance(target, str) or not isinstance(replacement, str):
            return None
        if target not in text:
            return None
        return text.replace(target, replacement)

    chunks = args.get("ReplacementChunks")
    if isinstance(chunks, list):
        if not chunks:
            return None
        for chunk in chunks:
            if not isinstance(chunk, dict):
                return None
            target = chunk.get("TargetContent")
            repl = chunk.get("ReplacementContent")
            if not isinstance(target, str) or not isinstance(repl, str) or target not in text:
                return None
            if chunk.get("AllowMultiple") is True:
                text = text.replace(target, repl)
            else:
                text = text.replace(target, repl, 1)
        return text

    if "TargetContent" in args and "ReplacementContent" in args:
        target = args["TargetContent"]
        repl = args["ReplacementContent"]
        if not isinstance(target, str) or not isinstance(repl, str) or target not in text:
            return None
        if args.get("AllowMultiple") is True:
            return text.replace(target, repl)
        return text.replace(target, repl, 1)

    return None


def _is_protected_app_code(rel_posix: str, norm_resolved: str) -> bool:
    if rel_posix.startswith(("backend/app/", "frontend/src/")):
        return True
    if "/backend/app/" in norm_resolved or "/frontend/src/" in norm_resolved:
        return True
    if rel_posix and "/" not in rel_posix and Path(rel_posix).suffix in {".mjs", ".js", ".html"}:
        return True
    if re.search(r"/topstep-chart-app/[^/]+\.(mjs|js|html)$", norm_resolved):
        return True
    if re.search(r"/swarm-peer-[^/]+/[^/]+\.(mjs|js|html)$", norm_resolved):
        return True
    if re.search(r"/worktrees/[^/]+/[^/]+/[^/]+\.(mjs|js|html)$", norm_resolved):
        return True
    return False


def _is_peer_owned_product_code(rel_posix: str, norm_resolved: str) -> bool:
    """Return True if path targets Peer-owned product code (backend/, frontend/, research/, or root app scripts)."""
    if rel_posix.startswith(("backend/", "frontend/", "research/")):
        return True
    if any(marker in norm_resolved for marker in ("/backend/", "/frontend/", "/research/")):
        if "/harness/runs/" not in norm_resolved:
            return True
    if rel_posix and "/" not in rel_posix and Path(rel_posix).suffix in {".mjs", ".js", ".html"}:
        return True
    return False


def _evaluate_file_tool(
    tool_name: str,
    args: dict[str, Any],
    base_cwd: Path,
    is_peer: bool,
) -> dict[str, str]:
    raw_path = _extract_path(args)
    if not raw_path:
        return _allow()

    resolved = _resolve_target_path(raw_path, base_cwd)
    norm_resolved = resolved.as_posix().lower()
    base_resolved = base_cwd.resolve(strict=False)
    try:
        rel_posix = resolved.relative_to(base_resolved).as_posix().lower()
    except ValueError:
        rel_posix = ""

    filename = resolved.name.lower()

    if "/lightweight-charts/" in norm_resolved or norm_resolved.endswith("/lightweight-charts"):
        if is_peer:
            return _deny("Peer worktrees must never modify upstream fork lightweight-charts/.")
        return _ask("Upstream fork lightweight-charts/ is protected. Confirm intentional edit.")

    if (filename == ".env" or filename.startswith(".env.")) and filename != ".env.example":
        if is_peer:
            return _deny("Peer worktrees must never read or modify .env secret files.")
        return _ask("Secret environment file is protected. Confirm intentional edit.")

    if rel_posix == ".agents/hooks.json" or norm_resolved.endswith("/.agents/hooks.json"):
        if is_peer:
            return _deny("Peer worktrees must never tamper with .agents/hooks.json.")
        return _ask("Hook configuration .agents/hooks.json is protected. Confirm intentional edit.")

    if rel_posix == "harness/model-policy.json" or norm_resolved.endswith(
        "/harness/model-policy.json"
    ):
        candidate_text = _compute_resulting_policy_text(tool_name, args, resolved)
        if candidate_text is None:
            return _deny("Unable to verify resulting harness/model-policy.json integrity.")
        try:
            parsed = json.loads(candidate_text)
        except json.JSONDecodeError as exc:
            return _deny(f"Invalid JSON in harness/model-policy.json: {exc}")
        err = _validate_policy_obj(parsed)
        if err:
            return _deny(f"Model policy integrity violation: {err}")
        return _allow()

    if _is_protected_app_code(rel_posix, norm_resolved):
        written = _extract_written_text(args)
        if FORBIDDEN_READONLY_URL_RE.search(written) or FORBIDDEN_READONLY_METHOD_RE.search(
            written
        ):
            return _deny(
                "Prop Firm Hard Read-Only Violation: TopstepX order/position/user-hub "
                "endpoints and order mutation calls are strictly forbidden."
            )

    if not is_peer and _is_peer_owned_product_code(rel_posix, norm_resolved):
        return _deny(
            "S-L-P Role Separation Violation: Coordinator cannot directly edit Peer-owned "
            "product code (backend/, frontend/, research/). Load "
            ".agents/skills/slp-orchestrator/SKILL.md and dispatch a Peer via "
            "swarm(action='add', model='gemini-4-hydrogen-high', workspace='share')."
        )

    is_harness_runs = (
        rel_posix == "harness/runs"
        or rel_posix.startswith("harness/runs/")
        or (
            rel_posix == ""
            and "/harness/runs/" in norm_resolved
            and "/backend/app/" not in norm_resolved
            and "/frontend/src/" not in norm_resolved
        )
    )
    if is_harness_runs:
        if is_peer:
            return _deny(
                "Peer worktrees must never modify Coordinator/Runner artifacts in harness/runs/."
            )
        return _allow()

    return _allow()


_GRANT_THREAD_LOCKS_GUARD = threading.Lock()
_GRANT_THREAD_LOCKS: dict[Path, threading.RLock] = {}


def _get_grant_thread_lock(resolved: Path) -> threading.RLock:
    with _GRANT_THREAD_LOCKS_GUARD:
        lock = _GRANT_THREAD_LOCKS.get(resolved)
        if lock is None:
            lock = threading.RLock()
            _GRANT_THREAD_LOCKS[resolved] = lock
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
                    raise TimeoutError("Timed out acquiring Windows escalation grant lock.") from exc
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
def _grant_lock(grant_path: Path) -> Iterator[None]:
    resolved = grant_path.resolve(strict=False)
    tlock = _get_grant_thread_lock(resolved)
    with tlock:
        lock_path = resolved.parent / f"{resolved.name}.lock"
        fh = lock_path.open("a+b")
        try:
            fh.seek(0, os.SEEK_END)
            if fh.tell() == 0:
                fh.write(b"\0")
                fh.flush()
            _acquire_os_lock(fh)
            try:
                yield
            finally:
                try:
                    _release_os_lock(fh)
                except OSError:
                    pass
        finally:
            fh.close()


def _atomic_write_json_unlocked(target_path: Path, data: dict[str, Any]) -> None:
    resolved = target_path.resolve(strict=False)
    payload = (json.dumps(data, indent=2, allow_nan=False) + "\n").encode("utf-8")
    tmp_name = f".{resolved.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    tmp_path = resolved.parent / tmp_name
    try:
        with tmp_path.open("wb") as fh:
            fh.write(payload)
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


def _canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


def _is_valid_grant_segment(seg: str) -> bool:
    if not seg or ".." in seg or "/" in seg or "\\" in seg or "\x00" in seg:
        return False
    return bool(SAFE_GRANT_SEGMENT_RE.fullmatch(seg))


def _is_finite_nonneg(val: Any, *, positive: bool = False) -> bool:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    fval = float(val)
    if not math.isfinite(fval):
        return False
    return fval > 0.0 if positive else fval >= 0.0


def _verify_and_consume_escalation_grant(
    *,
    args: dict[str, Any],
    model_str: str,
    base_cwd: Path,
    excluded_prefixes: tuple[str, ...],
    escalation_models: tuple[str, ...],
) -> dict[str, str]:
    brief = args.get("brief")
    if not isinstance(brief, str) or not brief.strip():
        return _deny("Neon Peer escalation requires a brief containing [ESCALATION_GRANT:...].")

    matches = ESCALATION_GRANT_TOKEN_RE.findall(brief)
    if len(matches) != 1:
        return _deny(
            "Neon Peer escalation requires exactly one [ESCALATION_GRANT:<root_task_id>:<grant_id>] token."
        )
    parts = matches[0].split(":")
    if len(parts) != 2:
        return _deny("Malformed [ESCALATION_GRANT:...] token; expected <root_task_id>:<grant_id>.")
    root_task_id, grant_id = parts
    if not _is_valid_grant_segment(root_task_id) or not _is_valid_grant_segment(grant_id):
        return _deny("Invalid root_task_id or grant_id in [ESCALATION_GRANT:...] token.")

    runs_root = base_cwd / "harness" / "runs"
    root_task_dir = runs_root / root_task_id
    grants_dir = root_task_dir / "escalation-grants"
    grant_path = grants_dir / f"{grant_id}.json"
    lock_path = grants_dir / f"{grant_id}.json.lock"
    key_path = runs_root / ".escalation-hmac.key"
    ledger_path = root_task_dir / "ledger.json"
    ledger_lock_path = ledger_path.with_suffix(".json.lock")

    for p in (
        runs_root,
        root_task_dir,
        grants_dir,
        grant_path,
        lock_path,
        key_path,
        ledger_path,
        ledger_lock_path,
    ):
        if p.is_symlink():
            return _deny(f"Refused symlink in escalation grant verification path: {p.name}.")

    try:
        grant_resolved = grant_path.resolve(strict=False)
        grants_resolved = grants_dir.resolve(strict=False)
        grant_resolved.relative_to(grants_resolved)
        ledger_path.resolve(strict=False).relative_to(root_task_dir.resolve(strict=False))
    except ValueError:
        return _deny("Escalation grant path escapes root task runs directory.")

    if not key_path.is_file() or not grant_path.is_file() or not ledger_path.is_file():
        return _deny("Escalation grant, HMAC key, or ledger.json not found.")

    try:
        # Lock order matches task_runner.py: ledger lock outer, grant lock inner.
        with _grant_lock(ledger_path):
            with _grant_lock(grant_path):
                if grant_path.is_symlink() or not grant_path.is_file():
                    return _deny("Escalation grant file missing or unsafe.")
                if ledger_path.is_symlink() or not ledger_path.is_file():
                    return _deny("Ledger file missing or unsafe.")
                try:
                    grant_data = json.loads(grant_path.read_text(encoding="utf-8"))
                    key_bytes = key_path.read_bytes().strip()
                except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                    return _deny(f"Failed reading escalation grant or HMAC key: {exc}")

                if not isinstance(grant_data, dict) or not key_bytes:
                    return _deny("Invalid escalation grant payload or empty HMAC key.")
                if (
                    grant_data.get("root_task_id") != root_task_id
                    or grant_data.get("grant_id") != grant_id
                ):
                    return _deny("Escalation grant identity mismatch.")

                actual_hmac = grant_data.get("hmac_sha256")
                if not isinstance(actual_hmac, str) or not actual_hmac:
                    return _deny("Escalation grant missing hmac_sha256.")
                unsigned = {
                    k: v
                    for k, v in grant_data.items()
                    if k not in {"hmac_sha256", "consumed_at_utc"}
                }
                try:
                    expected_hmac = hmac.new(
                        key_bytes, _canonical_json_bytes(unsigned), hashlib.sha256
                    ).hexdigest()
                except (TypeError, ValueError):
                    return _deny("Escalation grant contains non-canonical JSON values.")
                if not hmac.compare_digest(expected_hmac, actual_hmac):
                    return _deny("Escalation grant HMAC verification failed.")

                if "consumed_at_utc" not in grant_data or grant_data["consumed_at_utc"] is not None:
                    return _deny("Escalation grant has already been consumed or is malformed.")

                exp_raw = grant_data.get("expires_at_utc")
                if not isinstance(exp_raw, str) or not exp_raw.strip():
                    return _deny("Escalation grant missing expires_at_utc.")
                try:
                    exp_dt = datetime.fromisoformat(exp_raw.strip())
                except ValueError:
                    return _deny("Escalation grant has invalid expires_at_utc timestamp.")
                if exp_dt.tzinfo is None:
                    return _deny("Escalation grant expires_at_utc must be timezone-aware.")
                now_dt = datetime.now(UTC)
                if now_dt > exp_dt.astimezone(UTC):
                    return _deny("Escalation grant is expired.")

                req_name = str(args.get("name") or "").strip()
                grant_worker = grant_data.get("worker_name")
                if not isinstance(grant_worker, str) or not req_name or grant_worker != req_name:
                    return _deny("Escalation grant worker_name mismatch.")
                raw_n = args.get("n")
                if raw_n is not None and (isinstance(raw_n, bool) or raw_n != 1):
                    return _deny(
                        "Escalation grant authorizes only a single worker (n must be 1 or omitted)."
                    )
                raw_tasks = args.get("tasks")
                if isinstance(raw_tasks, list) and len(raw_tasks) > 0:
                    return _deny("Escalation grant does not authorize sharded tasks spawning.")

                grant_model = grant_data.get("allowed_model")
                if not isinstance(grant_model, str) or not grant_model.strip():
                    return _deny("Escalation grant missing allowed_model.")
                if _normalize_model_slug(grant_model) != _normalize_model_slug(model_str):
                    return _deny("Escalation grant allowed_model does not match requested model.")
                if _matches_excluded_model(grant_model, excluded_prefixes):
                    return _deny("Escalation grant model is excluded by MOD-001.")
                if not _matches_escalation_only_peer_model(grant_model, escalation_models):
                    return _deny("Escalation grant model is not in escalation_only_peer_models.")

                ledger_obj: Any = None
                for attempt in range(3):
                    try:
                        ledger_obj = json.loads(ledger_path.read_text(encoding="utf-8"))
                        break
                    except PermissionError:
                        if attempt == 2:
                            return _deny("Unable to read ledger.json during grant verification.")
                        time.sleep(0.005)
                    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                        return _deny(f"Invalid ledger.json for escalation grant: {exc}")

                if (
                    not isinstance(ledger_obj, dict)
                    or ledger_obj.get("root_task_id") != root_task_id
                ):
                    return _deny("Ledger root_task_id mismatch for escalation grant.")
                grant_task_id = grant_data.get("task_id")
                ledger_task_id = ledger_obj.get("task_id")
                if (
                    not isinstance(grant_task_id, str)
                    or not grant_task_id.strip()
                    or grant_task_id != ledger_task_id
                ):
                    return _deny("Escalation grant task_id mismatch with ledger.")
                grant_pkt_ver = grant_data.get("packet_version")
                ledger_pkt_ver = ledger_obj.get("packet_version")
                if (
                    isinstance(grant_pkt_ver, bool)
                    or not isinstance(grant_pkt_ver, int)
                    or isinstance(ledger_pkt_ver, bool)
                    or grant_pkt_ver != ledger_pkt_ver
                ):
                    return _deny("Escalation grant packet_version mismatch with ledger.")
                grant_base_sha = grant_data.get("base_sha")
                ledger_base_sha = ledger_obj.get("base_sha")
                if (
                    not isinstance(grant_base_sha, str)
                    or not grant_base_sha.strip()
                    or grant_base_sha != ledger_base_sha
                ):
                    return _deny("Escalation grant base_sha mismatch with ledger.")
                ledger_state = str(ledger_obj.get("state") or "").strip()
                if ledger_state != REQUIRED_GRANT_CONSUME_STATE:
                    return _deny(
                        f"Ledger state {ledger_state!r} does not permit Peer dispatch "
                        f"(expected {REQUIRED_GRANT_CONSUME_STATE!r})."
                    )

                res_id = grant_data.get("reservation_id")
                active_res = ledger_obj.get("active_reservations")
                if (
                    not isinstance(res_id, str)
                    or not res_id.strip()
                    or not isinstance(active_res, dict)
                    or res_id not in active_res
                ):
                    return _deny("Escalation grant reservation_id is missing from active_reservations.")
                if not _is_finite_nonneg(active_res[res_id], positive=True):
                    return _deny("Escalation grant ledger reservation amount is invalid.")
                grant_reserve = grant_data.get("reserve_usd")
                if not _is_finite_nonneg(grant_reserve, positive=True):
                    return _deny("Escalation grant reserve_usd is invalid.")
                if abs(float(active_res[res_id]) - float(grant_reserve)) > 1e-8:
                    return _deny(
                        "Escalation grant reserve_usd does not match ledger active_reservations."
                    )

                spent = ledger_obj.get("spent_api_equiv_usd")
                limit = ledger_obj.get("budget_limit_usd")
                if not _is_finite_nonneg(spent) or not _is_finite_nonneg(limit, positive=True):
                    return _deny("Ledger budget fields are invalid.")
                if not all(_is_finite_nonneg(v) for v in active_res.values()):
                    return _deny("Ledger active_reservations contain invalid amounts.")

                active_reserved = sum(float(v) for v in active_res.values())
                if round(float(spent) + active_reserved, 8) > round(float(limit), 8):
                    return _deny("Ledger budget exceeded for escalation grant.")

                updated_grant = dict(grant_data)
                updated_grant["consumed_at_utc"] = now_dt.isoformat()
                _atomic_write_json_unlocked(grant_path, updated_grant)
                return _allow()
    except (OSError, TimeoutError) as exc:
        return _deny(f"Escalation grant lock/consume failure: {exc}")


def _evaluate_swarm_tool(
    args: dict[str, Any],
    is_peer: bool,
    excluded_prefixes: tuple[str, ...],
    escalation_models: tuple[str, ...] = ESCALATION_ONLY_PEER_MODELS,
    *,
    base_cwd: Path | None = None,
    enable_escalated_peer: bool = False,
) -> dict[str, str]:
    """Enforce the Peer swarm dispatch boundary (Role Separation Invariant R2 §4B).

    Denies ``swarm(action="model")`` for escalation-only Peer models unconditionally,
    and enforces Option 1 single-use bound grant verification for ``swarm(action="add")``
    when ``enable_escalated_peer`` is strictly ``True``.
    """
    action = str(args.get("action") or "").strip().lower()
    if is_peer and action in {"add", "kill", "model", "title"}:
        return _deny(f"Peer worktrees are forbidden from executing swarm(action={action!r}).")

    model = args.get("model")
    model_str = model.strip() if isinstance(model, str) else ""
    if action == "add" and not model_str:
        return _deny("swarm(action='add') requires an explicit pinned 'model' ID.")
    if action in {"add", "model"} and model_str:
        if _matches_excluded_model(model_str, excluded_prefixes):
            return _deny(
                f"Model {model_str!r} is excluded by harness/model-policy.json (MOD-001)."
            )
        if _matches_escalation_only_peer_model(model_str, escalation_models):
            if action != "add":
                return _deny(
                    f"Peer escalation model {model_str!r} is unconditionally denied for "
                    f"swarm(action={action!r})."
                )
            if enable_escalated_peer is not True:
                return _deny(
                    f"Peer escalation model {model_str!r} is disabled in model-policy.json "
                    "(enable_escalated_peer is not true)."
                )
            return _verify_and_consume_escalation_grant(
                args=args,
                model_str=model_str,
                base_cwd=base_cwd or REPO_ROOT,
                excluded_prefixes=excluded_prefixes,
                escalation_models=escalation_models,
            )
    return _allow()


def _evaluate_invoke_subagent_tool(
    args: dict[str, Any],
    is_peer: bool,
    excluded_prefixes: tuple[str, ...],
) -> dict[str, str]:
    if is_peer:
        return _deny("Peer worktrees must never spawn subagents via invoke_subagent.")

    type_name = str(args.get("TypeName") or args.get("type_name") or "").strip().lower()
    model = str(args.get("Model") or args.get("model") or "").strip()
    role = str(args.get("Role") or args.get("role") or "").strip().lower()

    if model and _matches_excluded_model(model, excluded_prefixes):
        return _deny(f"Subagent model {model!r} is excluded by harness/model-policy.json.")
    if type_name == "peer-coder":  # MOD-001 guard: forbid legacy subagent
        return _deny("Legacy subagent is discontinued; use swarm(workspace='share').")
    if type_name != "browser" and "peer" in role:
        return _deny("Peer roles must be dispatched via swarm(workspace='share'), not subagents.")
    if type_name != "browser" and model.lower() in DISCONTINUED_SUBAGENT_TIERS:
        return _deny(f"Discontinued non-browser subagent tier {model!r} is forbidden (MOD-001).")
    return _allow()


def _normalize_shell_paths(cmd: str) -> str:
    slashed = cmd.replace("\\", "/")
    collapsed = re.sub(r"(?<!:)/{2,}", "/", slashed)
    return re.sub(r"/(?:\./)+", "/", collapsed).lower()


def _check_git_push_receipt_gate(base_cwd: Path) -> dict[str, str]:
    """Require a VERIFIED G4/G5 receipt.json matching HEAD when HEAD modifies product code."""
    import subprocess

    head_proc = subprocess.run(
        ["git", "-C", str(base_cwd), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    if head_proc.returncode != 0 or not head_proc.stdout.strip():
        return _allow()
    head_sha = head_proc.stdout.strip().lower()

    files_proc = subprocess.run(
        ["git", "-C", str(base_cwd), "diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    if files_proc.returncode != 0:
        return _allow()

    changed = [ln.strip().replace("\\", "/").lower() for ln in files_proc.stdout.splitlines() if ln.strip()]
    touches_product = any(
        p.startswith(("backend/", "frontend/", "research/")) for p in changed
    )
    if not touches_product:
        return _allow()

    runs_dir = base_cwd / "harness" / "runs"
    if runs_dir.is_dir():
        for receipt_path in runs_dir.rglob("receipt.json"):
            try:
                data = json.loads(receipt_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(data, dict):
                continue
            verdict = str(data.get("conclusion") or data.get("verdict") or "").strip().upper()
            cand_sha = str(
                data.get("candidate_sha") or data.get("revision_sha") or ""
            ).strip().lower()
            if verdict == "VERIFIED" and cand_sha == head_sha:
                return _allow()

    return _deny(
        f"S-L-P G4/G5 Push Gate: git push denied because HEAD ({head_sha[:12]}) modifies "
        "product code (backend/, frontend/, research/) without a matching VERIFIED "
        "harness/runs/**/receipt.json (build_verifier.py + 2-pass codex_room_review.py + receipt.py)."
    )


def _evaluate_run_command_tool(
    args: dict[str, Any],
    is_peer: bool,
    *,
    base_cwd: Path | None = None,
) -> dict[str, str]:
    cmd = str(args.get("CommandLine") or args.get("command") or args.get("Command") or "").strip()
    if not cmd:
        return _allow()

    if GIT_LWC_DIR_RE.search(_normalize_shell_paths(cmd)):
        return _deny("git -C targeting lightweight-charts/ is denied.")

    if is_peer and "mint-escalation-grant" in cmd.lower():
        return _deny("Peer worktrees are forbidden from invoking mint-escalation-grant via CLI.")

    scrubbed_cmd = cmd
    if GIT_COMMIT_HEAD_RE.match(cmd):
        scrubbed_cmd = SAFE_COMMIT_MSG_RE.sub(' -m ""', cmd)

    if NET_CLIENT_RE.search(scrubbed_cmd) and FORBIDDEN_READONLY_URL_RE.search(scrubbed_cmd):
        return _deny(
            "Prop Firm Hard Read-Only Violation: network call targeting forbidden TopstepX "
            "order/position/user-hub endpoint."
        )

    if SHELL_WRITE_OP_RE.search(scrubbed_cmd):
        lowered = _normalize_shell_paths(scrubbed_cmd)
        if (
            "lightweight-charts" in lowered
            or ".agents/hooks.json" in lowered
            or "harness/model-policy.json" in lowered
        ):
            return _deny(
                "Shell modification of lightweight-charts, .agents/hooks.json, "
                "or harness/model-policy.json is denied."
            )
        if is_peer and "harness/runs" in lowered:
            return _deny("Peer shell modification of harness/runs/ is denied.")
        for match in ENV_TARGET_RE.finditer(scrubbed_cmd):
            if match.group(0).lower() != ".env.example":
                return _deny("Shell modification or removal of .env secret files is denied.")

    if GIT_PUSH_RE.search(scrubbed_cmd):
        if is_peer:
            return _deny("Peer worktrees must never execute git push.")
        return _check_git_push_receipt_gate(base_cwd or REPO_ROOT)

    return _allow()


def evaluate_hook_payload(payload: Any) -> dict[str, str]:
    """Evaluate a PreToolUse hook payload and return allow/ask/deny decision."""
    if not isinstance(payload, dict):
        return _deny("Hook payload must be a JSON object.")
    raw_cwd = payload.get("cwd")
    cwd_str = raw_cwd.strip() if isinstance(raw_cwd, str) else ""
    if cwd_str:
        cwd_path = Path(cwd_str)
        base_cwd = (
            cwd_path if cwd_path.is_absolute() else (REPO_ROOT / cwd_path)
        ).resolve(strict=False)
    else:
        base_cwd = REPO_ROOT.resolve(strict=False)
    is_peer = _is_peer_worktree(base_cwd.as_posix())

    excluded_prefixes, escalation_models, enable_escalated_peer, policy_err = (
        _load_disk_policy_state(base_cwd)
    )
    if policy_err:
        return _deny(f"Fail-closed model policy error: {policy_err}")

    tool_call = payload.get("toolCall", {})
    if not isinstance(tool_call, dict):
        return _allow()
    tool_name = str(tool_call.get("name") or "").strip().lower()
    args = tool_call.get("args", {})
    if not isinstance(args, dict):
        args = {}

    if tool_name == "swarm":
        return _evaluate_swarm_tool(
            args,
            is_peer,
            excluded_prefixes,
            escalation_models,
            base_cwd=base_cwd,
            enable_escalated_peer=enable_escalated_peer,
        )
    if tool_name == "invoke_subagent":
        return _evaluate_invoke_subagent_tool(args, is_peer, excluded_prefixes)
    if tool_name == "run_command":
        return _evaluate_run_command_tool(args, is_peer, base_cwd=base_cwd)

    return _evaluate_file_tool(tool_name, args, base_cwd, is_peer)


def main() -> int:
    raw = sys.stdin.read().strip()
    if not raw:
        print(json.dumps(_allow()))
        return 0
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        print(json.dumps(_deny("Invalid hook payload JSON; failing closed.")))
        return 0
    if not isinstance(payload, dict):
        print(json.dumps(_deny("Hook payload must be a JSON object.")))
        return 0

    decision = evaluate_hook_payload(payload)
    print(json.dumps(decision))
    return 0


if __name__ == "__main__":
    sys.exit(main())
