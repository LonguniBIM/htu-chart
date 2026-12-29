"""Windows-native Codex Room runtime sync for topstep-chart-app Lead Review.

Creates isolated CODEX_HOME directories outside the git repository so each
review pass uses its own session traces/SQLite while sharing auth.json and
enforcing read-only sandbox + disabled native multi-agent features.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import re
import shutil
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from harness.scripts.schema_utils import is_strict_int
except ImportError:
    from schema_utils import is_strict_int

REPO_ROOT = Path(__file__).resolve().parents[2]
OVERLAYS_DIR = REPO_ROOT / "harness" / "codex-room" / "overlays"

ROLE_MAP: dict[str, tuple[str, str]] = {
    "pass1": ("topstep-review-pass1", "review-pass1-correctness.config.toml"),
    "pass2": ("topstep-review-pass2", "review-pass2-security.config.toml"),
}
EXPECTED_REVIEW_MODEL = "gpt-6.2-sol"
EXPECTED_REASONING_EFFORT = "medium"
MANDATORY_EXCLUDED_MODEL_PREFIXES = (
    "gemini-3.8-flash",
    "gemini-4-argon",
    "gemini-pro-orchestrator-argon",
    "gemini-3.7-flash",
    "gemini-2.5-pro",
)

BARE_KEY_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")


def _normalize_model_slug(val: str) -> str:
    return re.sub(r"[\s_()]+", "-", val.strip().lower()).strip("-")


def is_excluded_model(model: str | None, prefixes: tuple[str, ...]) -> bool:
    """Return True if ``model`` (ID or display name) matches any excluded prefix."""
    if not isinstance(model, str):
        return False
    low = model.strip().lower()
    if not low:
        return False
    slug = _normalize_model_slug(model)
    if "orchestrator-argon" in slug:
        return True
    for p in prefixes:
        p_low = p.strip().lower()
        p_slug = _normalize_model_slug(p)
        if low.startswith(p_low) or slug.startswith(p_slug):
            return True
    return False


def load_model_policy(
    repo_root: Path,
    *,
    require_exists: bool = False,
) -> tuple[dict[str, Any] | None, tuple[str, ...], str | None]:
    """Load and validate ``harness/model-policy.json`` fail-closed."""
    policy_path = repo_root / "harness" / "model-policy.json"
    if not policy_path.is_file():
        if require_exists:
            return (
                None,
                MANDATORY_EXCLUDED_MODEL_PREFIXES,
                f"Missing required model policy: {policy_path}",
            )
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None

    try:
        data = json.loads(policy_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            f"Malformed model-policy.json ({policy_path}): {exc}",
        )

    if not isinstance(data, dict):
        return (
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            "model-policy.json root must be a JSON object.",
        )

    prefixes = data.get("excluded_model_prefixes")
    if not isinstance(prefixes, list) or not all(
        isinstance(p, str) and p.strip() for p in prefixes
    ):
        return (
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            "model-policy.json 'excluded_model_prefixes' must be non-empty strings.",
        )

    present_low = {p.strip().lower() for p in prefixes}
    missing = [p for p in MANDATORY_EXCLUDED_MODEL_PREFIXES if p.lower() not in present_low]
    if missing:
        return (
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            f"model-policy.json missing mandatory excluded_model_prefixes: {missing}",
        )

    merged = tuple(
        dict.fromkeys([*MANDATORY_EXCLUDED_MODEL_PREFIXES, *(p.strip() for p in prefixes)])
    )
    return data, merged, None


@dataclass(frozen=True)
class RouteSpec:
    """Resolved execution and quota-pool configuration for one reviewer route."""

    backend: str
    model: str
    parallel_passes: bool
    launch_stagger_sec: float
    quota_pool: str
    max_transient_retries: int
    is_primary: bool = False


@dataclass(frozen=True)
class ReviewerRoutePlan:
    """Ordered primary and fallback reviewer route plan."""

    primary: RouteSpec
    fallbacks: tuple[RouteSpec, ...]


def resolve_quota_pool(
    model: str | None,
    policy: dict[str, Any] | None = None,
    *,
    backend: str | None = None,
) -> str:
    """Map a reviewer model name to its quota pool identifier."""
    if isinstance(policy, dict):
        roles = policy.get("roles")
        if isinstance(roles, dict):
            if backend == "codex":
                primary = roles.get("independent_reviewer_primary")
                if isinstance(primary, dict):
                    p_pool = primary.get("quota_pool")
                    if isinstance(p_pool, str) and p_pool.strip():
                        return p_pool.strip()
            fb = roles.get("independent_reviewer_fallbacks")
            if isinstance(fb, dict):
                rs = fb.get("route_settings")
                if isinstance(rs, dict) and isinstance(model, str) and model in rs:
                    entry = rs[model]
                    if isinstance(entry, dict):
                        r_pool = entry.get("quota_pool")
                        if isinstance(r_pool, str) and r_pool.strip():
                            return r_pool.strip()
                pools = fb.get("quota_pools")
                if isinstance(pools, dict) and isinstance(model, str) and model in pools:
                    pool_val = pools[model]
                    if isinstance(pool_val, str) and pool_val.strip():
                        return pool_val.strip()
    if model is None or model == EXPECTED_REVIEW_MODEL or str(model).lower().startswith("gpt-"):
        return "openai_codex"
    low = str(model).strip().lower()
    if low.startswith("claude-"):
        return "anthropic_agy"
    if low.startswith("gemini-"):
        return "gemini_agy"
    return f"pool:{low}"


def _parse_route_cfg_fields(
    route_cfg: dict[str, Any],
    *,
    backend: str,
    model: str,
    default_parallel: bool,
    default_retries: int,
    policy: dict[str, Any] | None,
) -> tuple[bool, float, str, int]:
    """Validate and extract per-route execution, quota_pool, and retry settings."""
    parallel_passes = default_parallel
    launch_stagger_sec = 0.0
    quota_pool = resolve_quota_pool(model, policy, backend=backend)
    max_retries = default_retries

    if "parallel_passes" in route_cfg:
        raw_par = route_cfg["parallel_passes"]
        if not isinstance(raw_par, bool):
            raise ValueError(f"parallel_passes for {backend}:{model} must be a strict boolean.")
        parallel_passes = raw_par

    if "launch_stagger_sec" in route_cfg:
        raw_stag = route_cfg["launch_stagger_sec"]
        if (
            isinstance(raw_stag, bool)
            or not isinstance(raw_stag, (int, float))
            or not math.isfinite(float(raw_stag))
            or float(raw_stag) < 0.0
        ):
            raise ValueError(
                f"launch_stagger_sec for {backend}:{model} must be a non-negative finite number."
            )
        launch_stagger_sec = float(raw_stag)

    if "quota_pool" in route_cfg:
        raw_pool = route_cfg["quota_pool"]
        if not isinstance(raw_pool, str) or not raw_pool.strip():
            raise ValueError(f"quota_pool for {backend}:{model} must be a non-empty string.")
        quota_pool = raw_pool.strip()

    for retry_key in ("max_transient_retries", "max_transient_retries_per_provider_pass"):
        if retry_key in route_cfg:
            raw_ret = route_cfg[retry_key]
            if not is_strict_int(raw_ret) or int(raw_ret) < 0:
                raise ValueError(
                    f"{retry_key} for {backend}:{model} must be a non-negative integer."
                )
            max_retries = int(raw_ret)

    return parallel_passes, launch_stagger_sec, quota_pool, max_retries


def extract_route_execution_settings(
    backend: str,
    model: str | None,
    policy: dict[str, Any] | None,
    *,
    sequential_flag: bool = False,
) -> tuple[bool, float, str | None]:
    """Read and validate per-route ``parallel_passes`` and ``launch_stagger_sec``."""
    default_parallel = backend == "codex"
    route_cfg: dict[str, Any] = {}
    if isinstance(policy, dict):
        roles = policy.get("roles")
        if roles is not None and not isinstance(roles, dict):
            return False, 0.0, "model-policy.json roles must be an object."
        if isinstance(roles, dict):
            if backend == "codex":
                primary = roles.get("independent_reviewer_primary")
                if primary is not None and not isinstance(primary, dict):
                    return (
                        False,
                        0.0,
                        "model-policy.json roles.independent_reviewer_primary must be an object.",
                    )
                if isinstance(primary, dict):
                    route_cfg = primary
            else:
                fb = roles.get("independent_reviewer_fallbacks")
                if fb is not None and not isinstance(fb, dict):
                    return (
                        False,
                        0.0,
                        "model-policy.json roles.independent_reviewer_fallbacks must be an object.",
                    )
                if isinstance(fb, dict):
                    rs = fb.get("route_settings")
                    if rs is not None and not isinstance(rs, dict):
                        return (
                            False,
                            0.0,
                            "independent_reviewer_fallbacks.route_settings must be an object.",
                        )
                    if isinstance(rs, dict) and isinstance(model, str) and model in rs:
                        entry = rs[model]
                        if not isinstance(entry, dict):
                            return (
                                False,
                                0.0,
                                f"independent_reviewer_fallbacks.route_settings[{model!r}] must be an object.",
                            )
                        route_cfg = entry
    try:
        par, stag, _, _ = _parse_route_cfg_fields(
            route_cfg,
            backend=backend,
            model=model or EXPECTED_REVIEW_MODEL,
            default_parallel=default_parallel,
            default_retries=1,
            policy=policy,
        )
    except ValueError as exc:
        return False, 0.0, str(exc)
    if sequential_flag:
        par = False
    return par, stag, None


def validate_all_route_settings(policy: dict[str, Any] | None) -> str | None:
    """Validate codex primary and all configured agy route_settings entries."""
    _, _, codex_err = extract_route_execution_settings("codex", EXPECTED_REVIEW_MODEL, policy)
    if codex_err:
        return codex_err
    _, _, agy_err = extract_route_execution_settings("agy", None, policy)
    if agy_err:
        return agy_err
    if isinstance(policy, dict):
        roles = policy.get("roles")
        fb = roles.get("independent_reviewer_fallbacks") if isinstance(roles, dict) else None
        rs = fb.get("route_settings") if isinstance(fb, dict) else None
        if isinstance(rs, dict):
            for model_key in rs:
                _, _, entry_err = extract_route_execution_settings("agy", str(model_key), policy)
                if entry_err:
                    return entry_err
    return None


def resolve_reviewer_route_plan(
    policy_data: dict[str, Any] | None,
    excluded_prefixes: tuple[str, ...],
    *,
    sequential_override: bool = False,
    model_override: str | None = None,
    fallback_model_override: str | None = None,
    allow_unqualified_fallback: bool = False,
    max_transient_retries_override: int | None = None,
) -> ReviewerRoutePlan:
    """Resolve and validate the unified primary and fallback reviewer route plan."""
    if policy_data is not None and not isinstance(policy_data, dict):
        raise ValueError("model-policy.json root must be a JSON object.")

    if max_transient_retries_override is not None:
        if not is_strict_int(max_transient_retries_override) or int(max_transient_retries_override) < 0:
            raise ValueError(
                f"max_transient_retries_override must be a non-negative integer, "
                f"got {max_transient_retries_override!r}."
            )

    default_retries = 1
    if isinstance(policy_data, dict):
        breakers = policy_data.get("circuit_breakers")
        if breakers is not None and not isinstance(breakers, dict):
            raise ValueError("model-policy.json circuit_breakers must be an object.")
        if isinstance(breakers, dict) and "max_transient_retries_per_provider_pass" in breakers:
            raw_cb_retries = breakers["max_transient_retries_per_provider_pass"]
            if is_strict_int(raw_cb_retries) and int(raw_cb_retries) >= 0:
                default_retries = int(raw_cb_retries)
            else:
                raise ValueError(
                    "circuit_breakers.max_transient_retries_per_provider_pass "
                    "must be a non-negative integer."
                )

    roles: dict[str, Any] = {}
    if isinstance(policy_data, dict):
        raw_roles = policy_data.get("roles")
        if raw_roles is not None and not isinstance(raw_roles, dict):
            raise ValueError("model-policy.json roles must be an object.")
        if isinstance(raw_roles, dict):
            roles = raw_roles

    primary_cfg: dict[str, Any] = {}
    if "independent_reviewer_primary" in roles and roles["independent_reviewer_primary"] is not None:
        if not isinstance(roles["independent_reviewer_primary"], dict):
            raise ValueError("model-policy.json roles.independent_reviewer_primary must be an object.")
        primary_cfg = roles["independent_reviewer_primary"]

    primary_backend = str(primary_cfg.get("backend") or "codex").strip() or "codex"
    if primary_backend != "codex":
        raise ValueError(
            f"Unsupported independent_reviewer_primary.backend {primary_backend!r}; expected 'codex'."
        )

    if model_override is not None:
        if not isinstance(model_override, str) or not model_override.strip():
            raise ValueError("model_override must be a non-empty string.")
        primary_model = model_override.strip()
    else:
        raw_pm = primary_cfg.get("selected_model", EXPECTED_REVIEW_MODEL)
        if not isinstance(raw_pm, str) or not raw_pm.strip():
            raise ValueError("independent_reviewer_primary.selected_model must be a non-empty string.")
        primary_model = raw_pm.strip()

    if is_excluded_model(primary_model, excluded_prefixes):
        raise ValueError(f"Primary reviewer model {primary_model!r} is excluded by policy (MOD-001).")

    p_par, p_stag, p_pool, p_ret = _parse_route_cfg_fields(
        primary_cfg,
        backend="codex",
        model=primary_model,
        default_parallel=True,
        default_retries=default_retries,
        policy=policy_data,
    )
    if max_transient_retries_override is not None:
        p_ret = int(max_transient_retries_override)
    if sequential_override:
        p_par = False

    primary_spec = RouteSpec(
        backend="codex",
        model=primary_model,
        parallel_passes=p_par,
        launch_stagger_sec=p_stag,
        quota_pool=p_pool,
        max_transient_retries=p_ret,
        is_primary=True,
    )

    fb_cfg: dict[str, Any] = {}
    if "independent_reviewer_fallbacks" in roles and roles["independent_reviewer_fallbacks"] is not None:
        if not isinstance(roles["independent_reviewer_fallbacks"], dict):
            raise ValueError("model-policy.json roles.independent_reviewer_fallbacks must be an object.")
        fb_cfg = roles["independent_reviewer_fallbacks"]

    rs_map: dict[str, Any] = {}
    if "route_settings" in fb_cfg and fb_cfg["route_settings"] is not None:
        if not isinstance(fb_cfg["route_settings"], dict):
            raise ValueError("independent_reviewer_fallbacks.route_settings must be an object.")
        rs_map = fb_cfg["route_settings"]
        for rs_model, rs_entry in rs_map.items():
            if not isinstance(rs_entry, dict):
                raise ValueError(
                    f"independent_reviewer_fallbacks.route_settings[{rs_model!r}] must be an object."
                )
            _parse_route_cfg_fields(
                rs_entry,
                backend="agy",
                model=str(rs_model),
                default_parallel=False,
                default_retries=default_retries,
                policy=policy_data,
            )

    def _build_agy_spec(agy_model: str) -> RouteSpec:
        if is_excluded_model(agy_model, excluded_prefixes):
            raise ValueError(f"Excluded model {agy_model!r} in reviewer fallback route (MOD-001).")
        entry = rs_map.get(agy_model)
        cfg = entry if isinstance(entry, dict) else {}
        f_par, f_stag, f_pool, f_ret = _parse_route_cfg_fields(
            cfg,
            backend="agy",
            model=agy_model,
            default_parallel=False,
            default_retries=default_retries,
            policy=policy_data,
        )
        if max_transient_retries_override is not None:
            f_ret = int(max_transient_retries_override)
        if sequential_override:
            f_par = False
        return RouteSpec(
            backend="agy",
            model=agy_model,
            parallel_passes=f_par,
            launch_stagger_sec=f_stag,
            quota_pool=f_pool,
            max_transient_retries=f_ret,
            is_primary=False,
        )

    has_qualified_routes = "qualified_routes" in fb_cfg and fb_cfg["qualified_routes"] is not None
    raw_routes = fb_cfg.get("qualified_routes", [])
    if not isinstance(raw_routes, list):
        raise ValueError("model-policy.json qualified_routes must be a list.")
    qualified_models: list[str] = []
    for item in raw_routes:
        model_val = item.get("model") if isinstance(item, dict) else item
        if not isinstance(model_val, str) or not model_val.strip():
            raise ValueError(f"Invalid entry in qualified_routes: {item!r}")
        qualified_models.append(model_val.strip())

    def _parse_route_name_set(field_name: str) -> set[str]:
        raw_list = fb_cfg.get(field_name)
        if raw_list is None:
            return set()
        if not isinstance(raw_list, list):
            raise ValueError(f"model-policy.json {field_name} must be a list.")
        names: set[str] = set()
        for item in raw_list:
            model_val = item.get("model") if isinstance(item, dict) else item
            if not isinstance(model_val, str) or not model_val.strip():
                raise ValueError(f"Invalid entry in {field_name}: {item!r}")
            names.add(model_val.strip())
        return names

    removed_models = _parse_route_name_set("removed_routes")
    unqualified_models = _parse_route_name_set("unqualified_candidates_requiring_canary")
    for q_model in qualified_models:
        if q_model in removed_models:
            raise ValueError(
                f"Contradictory model-policy.json: qualified_routes model {q_model!r} "
                "also appears in removed_routes (G4-SEC-01)."
            )
        if q_model in unqualified_models:
            raise ValueError(
                f"Contradictory model-policy.json: qualified_routes model {q_model!r} "
                "also appears in unqualified_candidates_requiring_canary (G4-SEC-01)."
            )

    fallback_specs: list[RouteSpec] = []
    if fallback_model_override is not None:
        if not isinstance(fallback_model_override, str) or not fallback_model_override.strip():
            raise ValueError("fallback_model_override must be a non-empty string.")
        fb_model = fallback_model_override.strip()
        spec = _build_agy_spec(fb_model)
        if not allow_unqualified_fallback:
            if fb_model in removed_models:
                raise ValueError(
                    f"Fallback reviewer model {fb_model!r} is in removed_routes (G4-SEC-01)."
                )
            if fb_model in unqualified_models:
                raise ValueError(
                    f"Fallback reviewer model {fb_model!r} requires canary qualification (G4-SEC-01)."
                )
            if has_qualified_routes and fb_model not in qualified_models:
                raise ValueError(
                    f"Fallback reviewer model {fb_model!r} is not in qualified_routes "
                    f"{qualified_models!r} (G4-SEC-01)."
                )
        fallback_specs.append(spec)
    else:
        for q_model in qualified_models:
            fallback_specs.append(_build_agy_spec(q_model))

    return ReviewerRoutePlan(primary=primary_spec, fallbacks=tuple(fallback_specs))


def compute_route_plan_wall_budget_sec(
    plan: ReviewerRoutePlan,
    pass_total_sec: float,
    *,
    remaining_passes: int = 2,
    remaining_root_deadline_sec: float | None = None,
) -> float:
    """Compute bounded wall-clock budget for primary + fallback reviewer routes."""
    if (
        isinstance(pass_total_sec, bool)
        or not isinstance(pass_total_sec, (int, float))
        or not math.isfinite(float(pass_total_sec))
        or float(pass_total_sec) < 0.0
    ):
        raise ValueError(f"pass_total_sec must be a non-negative finite number, got {pass_total_sec!r}.")
    if not is_strict_int(remaining_passes) or int(remaining_passes) < 0:
        raise ValueError(
            f"remaining_passes must be a non-negative integer, got {remaining_passes!r}."
        )
    if remaining_root_deadline_sec is not None and (
        isinstance(remaining_root_deadline_sec, bool)
        or not isinstance(remaining_root_deadline_sec, (int, float))
        or not math.isfinite(float(remaining_root_deadline_sec))
        or float(remaining_root_deadline_sec) < 0.0
    ):
        raise ValueError(
            "remaining_root_deadline_sec must be a non-negative finite number when provided."
        )

    pass_sec = float(pass_total_sec)
    rem_passes = int(remaining_passes)
    if pass_sec <= 0.0 or rem_passes <= 0:
        return 0.0

    total_sec = 0.0
    for route in (plan.primary, *plan.fallbacks):
        attempts = 1 + max(0, int(route.max_transient_retries))
        if rem_passes >= 2 and route.parallel_passes:
            route_window = pass_sec + max(0.0, float(route.launch_stagger_sec))
        else:
            route_window = float(rem_passes) * pass_sec
        total_sec += float(attempts) * route_window

    margin = min(120.0, max(0.5, pass_sec * 0.2))
    budget = total_sec + margin
    if remaining_root_deadline_sec is not None:
        budget = min(budget, max(0.0, float(remaining_root_deadline_sec)))
    return budget


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str | None:
    if not path.is_file():
        return None
    return _sha256_bytes(path.read_bytes())


def deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge ``overlay`` into a copy of ``base``."""
    merged = copy.deepcopy(base)
    for key, val in overlay.items():
        if isinstance(val, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_merge(merged[key], val)
        else:
            merged[key] = copy.deepcopy(val)
    return merged


def apply_safety_locks(cfg: dict[str, Any], model_override: str | None = None) -> dict[str, Any]:
    """Enforce non-overridable read-only Codex Room invariants."""
    if model_override is not None and model_override != EXPECTED_REVIEW_MODEL:
        raise ValueError(
            f"Primary Codex Room reviewer model is locked to {EXPECTED_REVIEW_MODEL!r}, got {model_override!r}"
        )
    locked = copy.deepcopy(cfg)
    locked["model"] = EXPECTED_REVIEW_MODEL
    locked["model_reasoning_effort"] = EXPECTED_REASONING_EFFORT
    locked["sandbox_mode"] = "read-only"
    locked["approval_policy"] = "never"
    locked.pop("agents", None)

    features = locked.get("features")
    if not isinstance(features, dict):
        features = {}
    features["multi_agent"] = False
    features["multi_agent_v2"] = False
    features["agent_message_board"] = False
    features.pop("dangerously-bypass-approvals-and-sandbox", None)
    locked["features"] = features
    return locked


def normalize_toml_v11(src: str) -> str:
    """Normalize TOML 1.1 multiline inline tables so Python 3.14 tomllib (TOML 1.0) parses them."""
    out: list[str] = []
    i = 0
    n = len(src)
    brace_depth = 0
    string_mode: str | None = None

    while i < n:
        ch = src[i]

        if string_mode is not None:
            if string_mode in ('"""', "'''"):
                if src.startswith(string_mode, i):
                    out.append(string_mode)
                    i += 3
                    string_mode = None
                    continue
                if string_mode == '"""' and ch == "\\" and i + 1 < n:
                    out.append(src[i : i + 2])
                    i += 2
                    continue
                out.append(ch)
                i += 1
                continue

            if string_mode == '"' and ch == "\\" and i + 1 < n:
                out.append(src[i : i + 2])
                i += 2
                continue
            out.append(ch)
            if ch == string_mode:
                string_mode = None
            i += 1
            continue

        if src.startswith('"""', i) or src.startswith("'''", i):
            delim = src[i : i + 3]
            out.append(delim)
            string_mode = delim
            i += 3
            continue

        if ch in ('"', "'"):
            out.append(ch)
            string_mode = ch
            i += 1
            continue

        if ch == "#":
            end_nl = src.find("\n", i)
            if brace_depth > 0:
                if end_nl == -1:
                    break
                out.append(" ")
                i = end_nl + 1
                continue
            if end_nl == -1:
                out.append(src[i:])
                break
            out.append(src[i : end_nl + 1])
            i = end_nl + 1
            continue

        if ch == "{":
            brace_depth += 1
            out.append(ch)
            i += 1
            continue

        if ch == "}":
            if brace_depth > 0:
                # Drop trailing comma before '}' permitted in TOML 1.1 inline tables.
                j = len(out) - 1
                while j >= 0 and out[j] in (" ", "\t"):
                    j -= 1
                if j >= 0 and out[j] == ",":
                    del out[j:]
                brace_depth -= 1
            out.append(ch)
            i += 1
            continue

        if brace_depth > 0 and ch in ("\r", "\n"):
            out.append(" ")
            i += 1
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def loads_toml(src: str) -> dict[str, Any]:
    """Parse TOML string, normalizing TOML 1.1 inline tables when needed."""
    try:
        return tomllib.loads(src)
    except tomllib.TOMLDecodeError:
        return tomllib.loads(normalize_toml_v11(src))


def _escape_basic_string(val: str) -> str:
    escaped = (
        val.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\b", "\\b")
        .replace("\t", "\\t")
        .replace("\n", "\\n")
        .replace("\f", "\\f")
        .replace("\r", "\\r")
    )
    out = []
    for ch in escaped:
        code = ord(ch)
        if code < 0x20 or code == 0x7F:
            out.append(f"\\u{code:04x}")
        else:
            out.append(ch)
    return f'"{"".join(out)}"'


def _format_toml_key(key: str) -> str:
    if key and all(ch in BARE_KEY_CHARS for ch in key):
        return key
    return _escape_basic_string(key)


def _format_toml_string(val: str) -> str:
    if "\n" in val and "\r" not in val:
        body = val.replace("\\", "\\\\").replace('"""', '\\"\\"\\"')
        if body.endswith('"'):
            body = body[:-1] + '\\"'
        return f'"""\n{body}"""'
    return _escape_basic_string(val)


def _format_toml_value(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    if isinstance(val, str):
        return _format_toml_string(val)
    if isinstance(val, list):
        if all(isinstance(item, dict) for item in val):
            return "[" + ", ".join(_format_inline_table(item) for item in val) + "]"
        return "[" + ", ".join(_format_toml_value(item) for item in val) + "]"
    if isinstance(val, dict):
        return _format_inline_table(val)
    if hasattr(val, "isoformat"):
        return val.isoformat()
    raise TypeError(f"Unsupported TOML value type: {type(val).__name__}")


def _format_inline_table(tbl: dict[str, Any]) -> str:
    parts = [f"{_format_toml_key(k)} = {_format_toml_value(v)}" for k, v in tbl.items()]
    return "{ " + ", ".join(parts) + " }"


def _emit_table(lines: list[str], data: dict[str, Any], prefix: list[str]) -> None:
    scalars: list[tuple[str, Any]] = []
    nested_dicts: list[tuple[str, dict[str, Any]]] = []
    array_tables: list[tuple[str, list[dict[str, Any]]]] = []

    for k, v in data.items():
        if isinstance(v, dict):
            nested_dicts.append((k, v))
        elif isinstance(v, list) and v and all(isinstance(item, dict) for item in v):
            array_tables.append((k, v))
        else:
            scalars.append((k, v))

    if prefix and (scalars or (not nested_dicts and not array_tables)):
        header = ".".join(_format_toml_key(p) for p in prefix)
        lines.append(f"[{header}]")

    for k, v in scalars:
        lines.append(f"{_format_toml_key(k)} = {_format_toml_value(v)}")

    for k, list_items in array_tables:
        header = ".".join(_format_toml_key(p) for p in [*prefix, k])
        for item in list_items:
            if lines and lines[-1] != "":
                lines.append("")
            lines.append(f"[[{header}]]")
            _emit_table_body_only(lines, item, [*prefix, k])

    for k, subdict in nested_dicts:
        if lines and lines[-1] != "":
            lines.append("")
        _emit_table(lines, subdict, [*prefix, k])


def _emit_table_body_only(lines: list[str], data: dict[str, Any], prefix: list[str]) -> None:
    scalars: list[tuple[str, Any]] = []
    nested_dicts: list[tuple[str, dict[str, Any]]] = []
    for k, v in data.items():
        if isinstance(v, dict):
            nested_dicts.append((k, v))
        else:
            scalars.append((k, v))
    for k, v in scalars:
        lines.append(f"{_format_toml_key(k)} = {_format_toml_value(v)}")
    for k, subdict in nested_dicts:
        lines.append("")
        _emit_table(lines, subdict, [*prefix, k])


def dumps_toml(data: dict[str, Any]) -> str:
    """Serialize nested dict to TOML and validate exact round-trip via tomllib."""
    lines: list[str] = []
    _emit_table(lines, data, [])
    rendered = "\n".join(lines).rstrip() + "\n"
    reparsed = tomllib.loads(rendered)
    if reparsed != data:
        raise ValueError("TOML round-trip mismatch detected before writing config.toml")
    return rendered


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(content)
            fh.flush()
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _atomic_copy_file(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=dst.parent,
            prefix=f".{dst.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            with src.open("rb") as src_fh:
                shutil.copyfileobj(src_fh, fh)
            fh.flush()
        os.replace(tmp_path, dst)
    except Exception:
        if tmp_path and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def sync_role(
    role: str,
    base_home: Path,
    runtime_root: Path,
    overlays_dir: Path | None = None,
    model_override: str | None = None,
    dry_run: bool = False,
    repo_root: Path = REPO_ROOT,
) -> dict[str, Any]:
    """Merge base Codex config + role overlay and write isolated runtime dir."""
    if role not in ROLE_MAP:
        raise ValueError(f"Unknown Codex Room role '{role}'. Expected one of: {sorted(ROLE_MAP)}")

    _, excluded_prefixes, policy_err = load_model_policy(repo_root, require_exists=False)
    if policy_err:
        raise ValueError(policy_err)
    if is_excluded_model(EXPECTED_REVIEW_MODEL, excluded_prefixes):
        raise ValueError(f"EXPECTED_REVIEW_MODEL {EXPECTED_REVIEW_MODEL!r} is excluded by policy.")
    if is_excluded_model(model_override, excluded_prefixes):
        raise ValueError(f"Requested model {model_override!r} is excluded by model-policy.json.")

    runtime_name, overlay_filename = ROLE_MAP[role]
    active_overlays_dir = (
        overlays_dir
        if overlays_dir is not None
        else (repo_root / "harness" / "codex-room" / "overlays")
    )
    overlay_path = active_overlays_dir / overlay_filename
    if not overlay_path.is_file():
        raise FileNotFoundError(f"Missing Codex Room overlay: {overlay_path}")

    base_config_path = base_home / "config.toml"
    base_cfg: dict[str, Any] = {}
    if base_config_path.is_file():
        base_cfg = loads_toml(base_config_path.read_text(encoding="utf-8"))

    overlay_cfg = loads_toml(overlay_path.read_text(encoding="utf-8"))
    if is_excluded_model(overlay_cfg.get("model"), excluded_prefixes):
        raise ValueError(
            f"Overlay {overlay_filename} model {overlay_cfg.get('model')!r} is excluded by policy."
        )
    merged = apply_safety_locks(deep_merge(base_cfg, overlay_cfg), model_override=model_override)
    rendered_toml = dumps_toml(merged)

    runtime_dir = runtime_root / runtime_name
    auth_src = base_home / "auth.json"
    auth_present = auth_src.is_file()

    receipt = {
        "role": role,
        "runtime_dir": str(runtime_dir),
        "base_home": str(base_home),
        "base_config_present": base_config_path.is_file(),
        "base_config_sha256": _sha256_file(base_config_path),
        "overlay_path": str(overlay_path),
        "overlay_sha256": _sha256_file(overlay_path),
        "rendered_config_sha256": _sha256_bytes(rendered_toml.encode("utf-8")),
        "auth_copied": False,
        "model": merged.get("model"),
        "sandbox_mode": merged.get("sandbox_mode"),
        "approval_policy": merged.get("approval_policy"),
        "features": {
            "multi_agent": merged["features"]["multi_agent"],
            "multi_agent_v2": merged["features"]["multi_agent_v2"],
            "agent_message_board": merged["features"]["agent_message_board"],
        },
        "dry_run": dry_run,
        "synced_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    if not dry_run:
        runtime_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_text(runtime_dir / "config.toml", rendered_toml)
        if auth_present:
            _atomic_copy_file(auth_src, runtime_dir / "auth.json")
            receipt["auth_copied"] = True
        import json

        _atomic_write_text(runtime_dir / "sync-receipt.json", json.dumps(receipt, indent=2) + "\n")

    return receipt


def verify_role(
    role: str,
    runtime_root: Path,
    *,
    repo_root: Path = REPO_ROOT,
) -> dict[str, Any]:
    """Verify an existing isolated Codex Room runtime satisfies all safety invariants."""
    runtime_name, overlay_filename = ROLE_MAP[role]
    runtime_dir = runtime_root / runtime_name
    cfg_path = runtime_dir / "config.toml"
    errors: list[str] = []

    _, excluded_prefixes, policy_err = load_model_policy(repo_root, require_exists=False)
    if policy_err:
        errors.append(policy_err)
    if is_excluded_model(EXPECTED_REVIEW_MODEL, excluded_prefixes):
        errors.append(f"EXPECTED_REVIEW_MODEL {EXPECTED_REVIEW_MODEL!r} is excluded by policy.")

    overlay_path = repo_root / "harness" / "codex-room" / "overlays" / overlay_filename
    if overlay_path.is_file():
        try:
            overlay_cfg = loads_toml(overlay_path.read_text(encoding="utf-8"))
            if is_excluded_model(overlay_cfg.get("model"), excluded_prefixes):
                errors.append(
                    f"Overlay {overlay_filename} model {overlay_cfg.get('model')!r} is excluded."
                )
        except tomllib.TOMLDecodeError as exc:
            errors.append(f"Invalid overlay TOML {overlay_filename}: {exc}")

    if not cfg_path.is_file():
        errors.append("Missing config.toml")
        return {"role": role, "runtime_dir": str(runtime_dir), "ok": False, "errors": errors}

    try:
        cfg = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        errors.append(f"Invalid TOML: {exc}")
        return {"role": role, "runtime_dir": str(runtime_dir), "ok": False, "errors": errors}

    if is_excluded_model(cfg.get("model"), excluded_prefixes):
        errors.append(f"Runtime model {cfg.get('model')!r} is excluded by model-policy.json.")
    if cfg.get("model") != EXPECTED_REVIEW_MODEL:
        errors.append(f"Expected model={EXPECTED_REVIEW_MODEL!r}, got {cfg.get('model')!r}")
    if cfg.get("model_reasoning_effort") != EXPECTED_REASONING_EFFORT:
        errors.append(
            f"Expected model_reasoning_effort={EXPECTED_REASONING_EFFORT!r}, got {cfg.get('model_reasoning_effort')!r}"
        )
    if cfg.get("sandbox_mode") != "read-only":
        errors.append(f"Expected sandbox_mode='read-only', got {cfg.get('sandbox_mode')!r}")
    if cfg.get("approval_policy") != "never":
        errors.append(f"Expected approval_policy='never', got {cfg.get('approval_policy')!r}")
    if "agents" in cfg:
        errors.append("Forbidden [agents] table present in runtime config")

    features = cfg.get("features", {})
    for flag in ("multi_agent", "multi_agent_v2", "agent_message_board"):
        if features.get(flag) is not False:
            errors.append(f"Expected features.{flag}=false, got {features.get(flag)!r}")

    return {
        "role": role,
        "runtime_dir": str(runtime_dir),
        "ok": not errors,
        "auth_present": (runtime_dir / "auth.json").is_file(),
        "errors": errors,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Sync isolated Codex Room runtimes for topstep-chart-app.")
    parser.add_argument("--role", choices=["pass1", "pass2", "all"], default="all")
    parser.add_argument("--base-home", type=Path, default=Path.home() / ".codex")
    parser.add_argument("--runtime-root", type=Path, default=Path.home() / ".codex-runtime")
    parser.add_argument("--model", type=str, default=None, help="Optional Codex model slug override.")
    parser.add_argument("--dry-run", action="store_true", help="Validate merge and TOML without writing.")
    parser.add_argument("--verify-only", action="store_true", help="Verify synced runtimes without modifying.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        from harness.scripts import codex_launch
    except ImportError:
        import codex_launch

    if args.verify_only:
        cmd = codex_launch.build_codex_exec_command(
            "codex.exe",
            model=args.model or EXPECTED_REVIEW_MODEL,
            reasoning_effort=EXPECTED_REASONING_EFFORT,
            openai_base_url="http://127.0.0.1:1/verify",
            cwd=REPO_ROOT,
            box_verified=True,
        )
        ok, errs = codex_launch.verify_codex_command(
            cmd,
            {},
            box_verified=True,
            expected_model=args.model or EXPECTED_REVIEW_MODEL,
            expected_effort=EXPECTED_REASONING_EFFORT,
        )
        status = "OK" if ok else "FAIL"
        print(f"[codex_room_sync:verify] command_profile={status}")
        for err in errs:
            print(f"  - {err}")
        return 0 if ok else 1

    print(
        "[codex_room_sync] Login sync is no longer needed: G4 Codex review routes directly "
        "through AI Quota (when enabled) or native `codex login` without copying auth.json. "
        "Old ~/.codex-runtime/topstep-review-* folders are unused and may be deleted by the user."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
