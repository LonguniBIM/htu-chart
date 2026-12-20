"""Executable Brief Readiness Gate (G0.5) for S-L-P Task Packets.

Performs two-layer validation before any Peer session can launch:
  Layer 1: Structural headers, git-anchor commit/blob existence, scope overlap,
           peer-system-prompt SHA-256 verification, and local check commands.
  Layer 2: Risk-dependent semantic contracts and eligible peer model filtering.

Writes an immutable write-once readiness.json compatible with receipt.py.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:
    from harness.scripts.schema_utils import (
        is_hex_sha40,
        resolve_git_toplevel,
        run_managed_cmd,
    )
except ImportError:
    from schema_utils import (
        is_hex_sha40,
        resolve_git_toplevel,
        run_managed_cmd,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]
PEER_PROMPT_REL = ".agents/skills/slp-orchestrator/references/peer-system-prompt.md"
DEFAULT_POLICY_REL = "harness/model-policy.json"
DEFAULT_EXCLUDED_MODEL_PREFIXES = (
    "gemini-3.8-flash",
    "gemini-4-argon",
    "gemini-pro-orchestrator-argon",
    "gemini-3.7-flash",
    "gemini-2.5-pro",
)
ALLOWED_PEER_HIGH = "gemini-helium-high"
ALLOWED_PEER_LOW = "gemini-helium-low"
ESCALATION_ONLY_PEER_MODELS = ("gemini-4-neon-medium",)
MATRIX_HEADER_LABELS = (
    "Input / State Class",
    "Required Observable Outcome",
    "Permitted Side Effects",
    "Rollback / Failure Behavior",
    "Acceptance Oracle / Test Ref",
)
MATRIX_EXPECTED_HEADERS = tuple(h.lower() for h in MATRIX_HEADER_LABELS)
MATRIX_SEP_CELL_RE = re.compile(r"^:?-{2,}:?$")
MATRIX_ANGLE_PLACEHOLDER_RE = re.compile(r"<(?:\.\.\.|[^\s<>][^<>\n]*)>")
MATRIX_TBD_TODO_RE = re.compile(r"\b(?:TBD|TODO)\b", re.IGNORECASE)
MATRIX_NA_RE = re.compile(r"\bN\s*/\s*A\b", re.IGNORECASE)
MATRIX_NOT_APPLICABLE_RE = re.compile(r"\bNOT_APPLICABLE\b", re.IGNORECASE)
MATRIX_NOT_APPLICABLE_COLON_RE = re.compile(r"\s*:")
_DIRECTIVE_LABEL_WORDS = frozenset(
    {
        "touches_persistence",
        "persistence",
        "touches_concurrency_or_ws",
        "concurrency",
        "websocket",
        "ws",
        "touches_session_calendar",
        "session_calendar",
        "session-calendar",
        "session",
        "calendar",
        "globex",
        "storage",
        "db",
        "sqlite",
        "parquet",
        "ledger",
        "outbox",
        "async",
        "lock",
        "race",
    }
)
_TRAILING_CLAUSE_OPENERS = frozenset("([|")
_MARKDOWN_WRAPPERS = frozenset("*_`~")
_LABEL_SEPARATORS = frozenset("-/&,:;")
MATRIX_RISK_KEYWORDS: dict[str, re.Pattern[str]] = {
    "touches_persistence": re.compile(
        r"(?<![A-Za-z0-9])(touches_persistence|persistence|persist(?:ent|ed|s)?|"
        r"atomic(?:ity)?|rollback|fsync|os\.replace|ledger|storage|sqlite|duckdb|"
        r"parquet|outbox|disk|crash|corrupt(?:ion|ed)?|mutation|mutat(?:e|ing)|"
        r"reservation|counter|write-once|save|flush|serializ(?:e|ation))(?![A-Za-z0-9])",
        re.IGNORECASE,
    ),
    "touches_concurrency_or_ws": re.compile(
        r"(?<![A-Za-z0-9])(touches_concurrency_or_ws|concurren(?:cy|t)|"
        r"lock(?:ed|ing|s)?|race|websocket|ws|signalr|hub|broadcaster|"
        r"async(?:io)?|thread(?:ing|s)?|reentr(?:ant|ancy)|deadlock|parallel|"
        r"in-flight|timeout|watchdog|cancel(?:lation|led)?|reconnect|"
        r"backpressure|queue|swarm|dispatch)(?![A-Za-z0-9])",
        re.IGNORECASE,
    ),
    "touches_session_calendar": re.compile(
        r"(?<![A-Za-z0-9])(touches_session_calendar|session[_\s-]*calendar|"
        r"session|calendar|globex|rth|eth|new_york|america/new_york|18:00|"
        r"09:30|16:00|dst|timezone|tz|holiday|boundary|rollover|"
        r"bar[_\s-]*aggregation|vwap|utc)(?![A-Za-z0-9])",
        re.IGNORECASE,
    ),
}
HEX_SHA64_RE = re.compile(r"^[0-9a-f]{64}$")
SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

METADATA_BULLET_RE = re.compile(
    r"^(?P<indent>[ \t]*)[-*]\s*(?:\*\*|__)?(?P<key>[A-Za-z0-9 _/()-]+?)"
    r"(?:\*\*|__)?\s*:\s*(?P<val>.*)$"
)
HEADING_RE = re.compile(r"^(?P<level>#{1,6})\s+(?P<title>.+?)\s*$")
OWNED_MODE_RE = re.compile(r"^(?P<path>.+?)\s*\((?P<mode>new|modify)\)\s*$", re.IGNORECASE)
TEST_SENSITIVITY_RE = re.compile(r"\bwhen\b.+\bif\b.+\btest\s+fails\s+at\b", re.IGNORECASE)
CHECK_CMD_RE = re.compile(r"\b(arch_check|pytest|ruff|build_verifier|pnpm)\b", re.IGNORECASE)

PERSISTENCE_PATH_MARKERS = (
    "storage/",
    "sqlite",
    "parquet",
    "duckdb",
    "ledger",
    "outbox",
    "receipt.py",
    "task_runner.py",
)
CONCURRENCY_PATH_MARKERS = (
    "ws_",
    "live_feed",
    "signalr",
    "hub",
    "routes_market",
    "broadcaster",
    "task_runner.py",
    "watchdog",
)
SECURITY_PATH_MARKERS = (
    ".env",
    "security",
    "auth",
    "config.py",
    "safety_hook",
    "hooks.json",
    "model-policy",
    "arch_check",
)
CALENDAR_PATH_MARKERS = (
    "session",
    "calendar",
    "globex",
    "aggregation",
    "vwap",
)
VALID_RISK_TAGS = frozenset(
    {
        "none",
        "persistence",
        "concurrency",
        "websocket",
        "security",
        "auth",
        "session_calendar",
    }
)
HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
TEMPLATE_PLACEHOLDER_RE = re.compile(
    r"<(?:"
    r"TASK_ID|ROOT_TASK_ID|0\.\.6|40-char[^>\n]*|F01\.\.F08[^>\n]*|"
    r"None\s*\|[^>\n]*|Yes\s*\|[^>\n]*|positive float[^>\n]*|"
    r"DESCRIBE_[^>\n]*|scenario|specific defect|assertion|expected|"
    r"path/[^>\n]*|ruff\s*/\s*pytest[^>\n]*"
    r")>"
)

KNOWN_META_KEYS = frozenset(
    {
        "root task id",
        "task id",
        "packet version",
        "phase",
        "audit refs",
        "base sha",
        "is bugfix",
        "risk tags",
        "budget usd",
        "peer prompt sha256",
    }
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _strip_backticks(raw: str) -> str:
    text = raw.strip()
    if len(text) >= 2 and text.startswith("`") and text.endswith("`"):
        return text[1:-1].strip()
    return text


def _extract_scalar_value(raw: str) -> str:
    text = raw.strip()
    lead_bt = re.match(r"^`([^`]+)`(?:\s*\(.*\))?$", text)
    if lead_bt:
        return lead_bt.group(1).strip()
    if text.startswith("`") and text.count("`") >= 2:
        end_idx = text.find("`", 1)
        if end_idx > 1:
            return text[1:end_idx].strip()
    return text.strip("`").strip()


def _normalize_key(raw: str) -> str:
    return re.sub(r"\s+", " ", raw.strip().lower())


def _normalize_rel_path(raw: str) -> str:
    cleaned = _strip_backticks(raw).replace("\\", "/").strip()
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return cleaned


def _validate_rel_path(path_str: str, *, is_owned: bool) -> str | None:
    if not path_str:
        return "Path cannot be empty."
    if path_str.startswith("/") or re.match(r"^[A-Za-z]:", path_str):
        return f"Absolute paths are forbidden: {path_str!r}"
    if "//" in path_str:
        return f"Empty '//' path segment is forbidden: {path_str!r}"
    if "<" in path_str or ">" in path_str:
        return f"Unfilled template placeholder in path: {path_str!r}"

    trimmed = path_str[:-1] if (not is_owned and path_str.endswith("/")) else path_str
    parts = trimmed.split("/")
    if is_owned:
        if _has_glob(trimmed):
            return f"Glob metacharacters are forbidden in Owned Paths: {path_str!r}"
        if any(p in {"", ".", ".."} for p in parts):
            return f"Invalid segment ('.', '..', or empty) in Owned Paths: {path_str!r}"
        base_lower = parts[-1].lower()
        if base_lower == ".env" or (
            base_lower.startswith(".env.") and base_lower != ".env.example"
        ):
            return f"Forbidden secret env file in Owned Paths: {path_str!r}"
        return None

    if len(parts) >= 2 and parts[0] == ".." and parts[1].lower() == "lightweight-charts":
        if any(p in {"", ".", ".."} for p in parts[2:]):
            return f"Invalid traversal segment in Denied Paths: {path_str!r}"
        return None

    if any(p in {"", ".", ".."} for p in parts):
        return f"Unsafe or invalid path segment in Denied Paths: {path_str!r}"
    return None


def _glob_base(pattern: str) -> str | None:
    if pattern.endswith("/**"):
        return pattern[:-3].rstrip("/")
    if pattern.endswith("/*"):
        return pattern[:-2].rstrip("/")
    return None


def _has_glob(pattern: str) -> bool:
    return any(ch in pattern for ch in ("*", "?", "[", "]"))


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    parts: list[str] = ["^"]
    idx = 0
    length = len(pattern)
    while idx < length:
        if pattern.startswith("**/", idx):
            parts.append("(?:.+/)?")
            idx += 3
        elif pattern.startswith("/**", idx):
            parts.append("(?:/.*)?")
            idx += 3
        elif pattern.startswith("**", idx):
            parts.append(".*")
            idx += 2
        elif pattern[idx] == "*":
            parts.append("[^/]*")
            idx += 1
        elif pattern[idx] == "?":
            parts.append("[^/]")
            idx += 1
        elif pattern[idx] == "[":
            end = pattern.find("]", idx + 1)
            if end == -1:
                parts.append(r"\[")
                idx += 1
            else:
                body = pattern[idx + 1 : end]
                if body.startswith("!"):
                    body = "^" + body[1:]
                parts.append(f"[{body}]")
                idx = end + 1
        else:
            parts.append(re.escape(pattern[idx]))
            idx += 1
    parts.append("$")
    return re.compile("".join(parts))


def _glob_matches(path_lower: str, pattern_lower: str) -> bool:
    return bool(_glob_to_regex(pattern_lower).fullmatch(path_lower))


def _paths_overlap(owned: str, denied: str) -> bool:
    o = owned.rstrip("/").lower()
    d = denied.rstrip("/").lower()
    if o == d:
        return True
    if _glob_matches(o, d) or _glob_matches(d, o):
        return True

    d_base = _glob_base(d)
    if d_base and (o == d_base or o.startswith(d_base + "/")):
        return True
    o_base = _glob_base(o)
    if o_base and (d == o_base or d.startswith(o_base + "/")):
        return True

    if not _has_glob(d) and o.startswith(d + "/"):
        return True
    if not _has_glob(o) and d.startswith(o + "/"):
        return True
    return False


def _parse_bool_strict(raw: str) -> bool | None:
    val = _extract_scalar_value(raw).lower()
    if val in {"yes", "true"}:
        return True
    if val in {"no", "false"}:
        return False
    return None


def _parse_int_strict(raw: str) -> int | None:
    val = _extract_scalar_value(raw)
    if not re.fullmatch(r"-?\d+", val):
        return None
    return int(val)


def _parse_pos_float(raw: str) -> float | None:
    val = _extract_scalar_value(raw)
    try:
        parsed = float(val)
    except ValueError:
        return None
    if not math.isfinite(parsed) or parsed <= 0.0:
        return None
    return parsed


def _parse_risk_tags(raw: str | None) -> tuple[list[str], str | None]:
    if raw is None:
        return [], None
    cleaned = raw.replace("`", "").strip()
    if not cleaned:
        return [], "Risk Tags header cannot be empty when specified (use 'None' if no risk tags)."
    if "/" in cleaned:
        return [], f"Risk Tags must be comma-separated without '/': {raw!r}."
    raw_tokens = [part.strip().lower() for part in cleaned.split(",")]
    if any(not tok for tok in raw_tokens):
        return [], f"Risk Tags contains empty entry: {raw!r}."
    unknown = [tok for tok in raw_tokens if tok not in VALID_RISK_TAGS]
    if unknown:
        return [], f"Unknown Risk Tags {unknown!r}; allowed: {sorted(VALID_RISK_TAGS)!r}."
    if "none" in raw_tokens and len(raw_tokens) > 1:
        return [], f"Risk Tags cannot combine 'None' with other tags: {raw!r}."
    return [tok for tok in raw_tokens if tok != "none"], None


def _iter_non_fenced_lines(text: str) -> list[tuple[int, str]]:
    in_fence = False
    raw_lines: list[tuple[int, str]] = []
    for idx, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            raw_lines.append((idx, line))
    joined = "\n".join(ln for _, ln in raw_lines)
    cleaned = HTML_COMMENT_RE.sub("", joined)
    return list(enumerate(cleaned.splitlines(), start=1))


def _parse_packet_structure(
    text: str,
) -> tuple[dict[str, str], list[str], list[str], dict[str, str]]:
    """Parse metadata bullets, owned/denied paths, and hierarchical sections."""
    lines = _iter_non_fenced_lines(text)
    metadata: dict[str, str] = {}
    owned_raw: list[str] = []
    denied_raw: list[str] = []
    sections: dict[str, list[str]] = {}

    active_scope: str | None = None
    active_scope_indent: int = -1
    heading_stack: list[tuple[int, str]] = []
    item_stack: list[tuple[int, str]] = []

    def _append_to_headings(line_text: str) -> None:
        for _, h_key in heading_stack:
            sections.setdefault(h_key, []).append(line_text)

    def _append_to_items(line_text: str) -> None:
        for _, i_key in item_stack:
            sections.setdefault(i_key, []).append(line_text)

    for _, line in lines:
        stripped = line.strip()
        h_match = HEADING_RE.match(stripped)
        if h_match:
            level = len(h_match.group("level"))
            title = h_match.group("title").strip()
            norm_title = _normalize_key(title.replace("`", ""))
            active_scope = None
            active_scope_indent = -1
            item_stack.clear()
            if "owned paths" in norm_title:
                active_scope = "owned"
                active_scope_indent = -1
            elif "denied paths" in norm_title or "do not touch" in norm_title:
                active_scope = "denied"
                active_scope_indent = -1

            while heading_stack and heading_stack[-1][0] >= level:
                heading_stack.pop()
            _append_to_headings(stripped)
            heading_stack.append((level, norm_title))
            sections.setdefault(norm_title, [])
            continue

        item_match = re.match(r"^(?P<indent>[ \t]*)[-*]\s+(?P<body>.+?)\s*$", line)
        b_match = METADATA_BULLET_RE.match(line)
        b_key_norm = _normalize_key(b_match.group("key")) if b_match else ""
        is_scope_header = b_key_norm.startswith(
            ("owned paths", "denied paths", "do not touch")
        )
        if item_match and active_scope is not None and not is_scope_header:
            indent = len(item_match.group("indent").expandtabs(2))
            if active_scope_indent == -1 or indent > active_scope_indent:
                body = item_match.group("body").strip()
                if active_scope == "owned":
                    owned_raw.append(body)
                else:
                    denied_raw.append(body)
                continue
            active_scope = None
            active_scope_indent = -1

        if b_match:
            indent = len(b_match.group("indent").expandtabs(2))
            key_norm = b_key_norm
            val = b_match.group("val").strip()

            if active_scope is not None and indent <= active_scope_indent:
                active_scope = None
                active_scope_indent = -1

            if key_norm in KNOWN_META_KEYS and indent <= 1 and key_norm not in metadata:
                metadata[key_norm] = val
                item_stack.clear()
            elif key_norm.startswith("owned paths"):
                active_scope = "owned"
                active_scope_indent = indent
                item_stack.clear()
            elif key_norm.startswith("denied paths") or key_norm.startswith("do not touch"):
                active_scope = "denied"
                active_scope_indent = indent
                item_stack.clear()
            else:
                while item_stack and item_stack[-1][0] >= indent:
                    item_stack.pop()
                _append_to_headings(stripped)
                _append_to_items(stripped)
                sections.setdefault(key_norm, [])
                if val:
                    sections[key_norm].append(val)
                item_stack.append((indent, key_norm))
            continue

        num_match = re.match(
            r"^(?P<indent>[ \t]*)\d+\.\s*\*\*(?P<title>[^*]+)\*\*\s*:?\s*(?P<rest>.*)$",
            line,
        )
        if num_match:
            indent = len(num_match.group("indent").expandtabs(2))
            label_norm = _normalize_key(num_match.group("title"))
            rest = num_match.group("rest").strip()
            while item_stack and item_stack[-1][0] >= indent:
                item_stack.pop()
            _append_to_headings(stripped)
            _append_to_items(stripped)
            sections.setdefault(label_norm, [])
            if rest:
                sections[label_norm].append(rest)
            item_stack.append((indent, label_norm))
            continue

        if stripped:
            cur_indent = len(line[: len(line) - len(line.lstrip(" \t"))].expandtabs(2))
            while item_stack and item_stack[-1][0] >= cur_indent:
                item_stack.pop()
            _append_to_headings(stripped)
            _append_to_items(stripped)

    section_text = {k: "\n".join(v).strip() for k, v in sections.items()}
    return metadata, owned_raw, denied_raw, section_text


def _find_section_body(sections: dict[str, str], patterns: tuple[str, ...]) -> str | None:
    matched: list[str] = []
    for title, body in sections.items():
        if any(re.search(pat, title, re.IGNORECASE) for pat in patterns):
            stripped = body.strip()
            if stripped:
                matched.append(stripped)
    return "\n".join(matched) if matched else None


def _load_policy_peer_models(
    repo_root: Path,
    policy_path: Path | None,
) -> tuple[str, str]:
    """Read peer_default and peer_low_risk selected_model from model-policy.json."""
    target = policy_path.resolve() if policy_path is not None else (repo_root / DEFAULT_POLICY_REL)
    if not target.is_file():
        return ALLOWED_PEER_HIGH, ALLOWED_PEER_LOW
    try:
        data = json.loads(target.read_bytes().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return ALLOWED_PEER_HIGH, ALLOWED_PEER_LOW
    if not isinstance(data, dict):
        return ALLOWED_PEER_HIGH, ALLOWED_PEER_LOW
    roles = data.get("roles")
    if not isinstance(roles, dict):
        return ALLOWED_PEER_HIGH, ALLOWED_PEER_LOW
    high_model = ALLOWED_PEER_HIGH
    low_model = ALLOWED_PEER_LOW
    peer_default = roles.get("peer_default")
    if isinstance(peer_default, dict):
        cand = peer_default.get("selected_model")
        if isinstance(cand, str) and cand.strip():
            high_model = cand.strip()
    peer_low = roles.get("peer_low_risk")
    if isinstance(peer_low, dict):
        cand = peer_low.get("selected_model")
        if isinstance(cand, str) and cand.strip():
            low_model = cand.strip()
    return high_model, low_model


def _load_policy(
    repo_root: Path,
    policy_path: Path | None,
) -> tuple[tuple[str, ...], str | None, str | None, str | None]:
    target = policy_path.resolve() if policy_path is not None else (repo_root / DEFAULT_POLICY_REL)
    if policy_path is not None and not target.is_file():
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, None, f"Policy file not found: {target}"
    if not target.is_file():
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, None, None

    try:
        raw_bytes = target.read_bytes()
        data = json.loads(raw_bytes.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (
            DEFAULT_EXCLUDED_MODEL_PREFIXES,
            None,
            None,
            f"Invalid model policy JSON ({target}): {exc}",
        )

    if not isinstance(data, dict):
        return DEFAULT_EXCLUDED_MODEL_PREFIXES, None, None, "Model policy JSON must be an object."

    prefixes = data.get("excluded_model_prefixes", [])
    if not isinstance(prefixes, list) or not all(
        isinstance(p, str) and p.strip() for p in prefixes
    ):
        return (
            DEFAULT_EXCLUDED_MODEL_PREFIXES,
            None,
            None,
            "Policy 'excluded_model_prefixes' must be a list of non-empty strings.",
        )
    merged: list[str] = list(DEFAULT_EXCLUDED_MODEL_PREFIXES)
    seen = {p.lower() for p in merged}
    for raw_p in prefixes:
        cleaned = raw_p.strip()
        if cleaned.lower() not in seen:
            merged.append(cleaned)
            seen.add(cleaned.lower())

    esc_models = data.get("escalation_only_peer_models")
    if esc_models is not None and (
        not isinstance(esc_models, list)
        or not all(isinstance(m, str) and m.strip() for m in esc_models)
    ):
        return (
            DEFAULT_EXCLUDED_MODEL_PREFIXES,
            None,
            None,
            "Policy 'escalation_only_peer_models' must be a list of non-empty strings.",
        )

    return tuple(merged), _sha256_bytes(raw_bytes), target.as_posix(), None


def normalize_model_slug(val: str) -> str:
    """Normalize model IDs and display names to a canonical lowercase hyphen slug."""
    return re.sub(r"[\s_()-]+", "-", val.strip().lower()).strip("-")


def is_escalation_only_peer_model(
    model_name: str,
    escalation_models: tuple[str, ...] = ESCALATION_ONLY_PEER_MODELS,
) -> bool:
    """Return True when ``model_name`` matches an escalation-only Peer model."""
    raw = model_name.strip()
    if not raw:
        return False
    slug = normalize_model_slug(raw)
    tail = slug.rsplit("/", 1)[-1]
    for esc in (*ESCALATION_ONLY_PEER_MODELS, *escalation_models):
        esc_slug = normalize_model_slug(esc)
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


def load_escalation_only_peer_models(
    repo_root: Path,
    policy_path: Path | None = None,
) -> tuple[tuple[str, ...], str | None]:
    """Return unconditional + policy-declared escalation-only Peer models."""
    target = policy_path.resolve() if policy_path is not None else (repo_root / DEFAULT_POLICY_REL)
    merged: list[str] = list(ESCALATION_ONLY_PEER_MODELS)
    seen = {normalize_model_slug(m) for m in merged}
    if not target.is_file():
        return tuple(merged), None
    try:
        data = json.loads(target.read_bytes().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return tuple(merged), f"Invalid model policy JSON ({target}): {exc}"
    if not isinstance(data, dict):
        return tuple(merged), "Model policy JSON must be an object."

    raw_list = data.get("escalation_only_peer_models")
    if raw_list is not None:
        if not isinstance(raw_list, list) or not all(
            isinstance(m, str) and m.strip() for m in raw_list
        ):
            return (
                tuple(merged),
                "Policy 'escalation_only_peer_models' must be a list of non-empty strings.",
            )
        for m in raw_list:
            cleaned = m.strip()
            slug = normalize_model_slug(cleaned)
            if slug and slug not in seen:
                merged.append(cleaned)
                seen.add(slug)

    roles = data.get("roles")
    if isinstance(roles, dict):
        esc_role = roles.get("peer_escalation")
        if isinstance(esc_role, dict):
            role_list = esc_role.get("escalation_only_peer_models")
            if isinstance(role_list, list):
                for m in role_list:
                    if isinstance(m, str) and m.strip():
                        cleaned = m.strip()
                        slug = normalize_model_slug(cleaned)
                        if slug and slug not in seen:
                            merged.append(cleaned)
                            seen.add(slug)
    return tuple(merged), None


def _split_md_table_row(line: str) -> list[str]:
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|") and not s.endswith(r"\|"):
        s = s[:-1]
    return [re.sub(r"\\\|", "|", cell).strip() for cell in re.split(r"(?<!\\)\|", s)]


def _is_md_separator_row(cells: list[str]) -> bool:
    return len(cells) == 5 and all(bool(MATRIX_SEP_CELL_RE.fullmatch(c.strip())) for c in cells)


def _find_placeholder_error(cell: str) -> str | None:
    cleaned = _strip_backticks(cell).strip()
    if not cleaned:
        return "cell is empty"
    if re.fullmatch(r"[-–—]+", cleaned):
        return f"cell contains placeholder dash ({cleaned!r})"
    if not re.search(r"[A-Za-z0-9]", cleaned):
        return f"cell contains no alphanumeric content ({cleaned!r})"
    if MATRIX_ANGLE_PLACEHOLDER_RE.search(cleaned):
        return f"cell contains unfilled placeholder ({cleaned!r})"
    if MATRIX_TBD_TODO_RE.search(cleaned) or "???" in cleaned:
        return f"cell contains TBD/TODO/??? placeholder ({cleaned!r})"
    if MATRIX_NA_RE.search(cleaned):
        without_na = MATRIX_NA_RE.sub("", cleaned)
        remainder = re.sub(r"[-:;,.()\[\]`\"'\s]+", "", without_na)
        if len(remainder) < 4:
            return f"cell contains unjustified 'N/A' ({cleaned!r})"
    return None


def _is_placeholder_cell(cell: str) -> bool:
    """Return True if text is empty, punctuation-only, or an unfilled placeholder."""
    return _find_placeholder_error(cell) is not None


def _strip_trailing_directive_label(segment: str) -> str:
    """Strip trailing risk-dimension directive labels and Markdown wrappers in O(n) time."""
    end = len(segment)
    while end > 0 and (segment[end - 1].isspace() or segment[end - 1] in _TRAILING_CLAUSE_OPENERS):
        end -= 1

    checkpoint = end
    while end > 0:
        cursor = end
        saw_semicolon = False
        while cursor > 0:
            ch = segment[cursor - 1]
            if ch.isspace() or ch in _MARKDOWN_WRAPPERS or ch in _LABEL_SEPARATORS:
                if ch == ";":
                    saw_semicolon = True
                    cursor -= 1
                    while cursor > 0 and (segment[cursor - 1].isspace() or segment[cursor - 1] == ";"):
                        cursor -= 1
                    break
                cursor -= 1
            else:
                break

        if saw_semicolon:
            checkpoint = cursor
            break

        word_end = cursor
        while cursor > 0 and (segment[cursor - 1].isalnum() or segment[cursor - 1] == "_"):
            cursor -= 1

        if cursor == word_end:
            break

        token = segment[cursor:word_end].strip("_").lower()
        if token not in _DIRECTIVE_LABEL_WORDS:
            break

        while cursor > 0 and segment[cursor - 1] in _MARKDOWN_WRAPPERS:
            cursor -= 1

        end = cursor
        checkpoint = cursor

    return segment[:checkpoint]


def _extract_not_applicable_reasons(text: str) -> list[str | None]:
    """Extract each NOT_APPLICABLE directive's own reason without borrowing later directives."""
    matches = list(MATRIX_NOT_APPLICABLE_RE.finditer(text))
    reasons: list[str | None] = []
    for idx, match in enumerate(matches):
        colon_m = MATRIX_NOT_APPLICABLE_COLON_RE.match(text, match.end())
        if not colon_m:
            reasons.append(None)
            continue
        reason_start = colon_m.end()
        raw_end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        raw_seg = text[reason_start:raw_end]
        if idx + 1 < len(matches):
            if re.match(r"^[\s`]*[;|,]", raw_seg):
                reasons.append("")
                continue
            seg = _strip_trailing_directive_label(raw_seg)
            seg = seg.rstrip(" \t\r\n;,|")
            reason = _strip_backticks(seg).strip()
        else:
            reason = _strip_backticks(raw_seg).strip()
        reasons.append(reason)
    return reasons


def _is_substantive_na_reason(reason: str | None) -> bool:
    return (
        reason is not None
        and bool(re.search(r"[A-Za-z0-9]", reason))
        and not _is_placeholder_cell(reason)
    )


def _validate_not_applicable_directives(text: str) -> str | None:
    """Validate every NOT_APPLICABLE directive in text has a substantive reason."""
    for reason in _extract_not_applicable_reasons(text):
        if not _is_substantive_na_reason(reason):
            return f"'NOT_APPLICABLE' requires a substantive ': <reason>' ({text!r})"
    return None


def _validate_matrix_cell(cell: str) -> str | None:
    cleaned = _strip_backticks(cell).strip()
    placeholder_err = _find_placeholder_error(cleaned)
    if placeholder_err is not None:
        return placeholder_err
    return _validate_not_applicable_directives(cleaned)


def _is_valid_not_applicable_text(text: str) -> bool:
    reasons = _extract_not_applicable_reasons(text)
    return bool(reasons) and all(_is_substantive_na_reason(reason) for reason in reasons)


def _validate_boundary_failure_matrix(
    matrix_body: str,
    risk_flags: dict[str, bool],
) -> list[str]:
    """Validate 5-column Boundary & Failure Matrix structure, cells, and risk coverage."""
    errors: list[str] = []
    lines = matrix_body.splitlines()

    header_idx: int | None = None
    for idx, line in enumerate(lines):
        if "|" not in line:
            continue
        cells = _split_md_table_row(line)
        norm_cells = tuple(_normalize_key(c.replace("`", "")) for c in cells)
        if norm_cells == MATRIX_EXPECTED_HEADERS and idx + 1 < len(lines):
            sep_cells = _split_md_table_row(lines[idx + 1])
            if "|" in lines[idx + 1] and _is_md_separator_row(sep_cells):
                header_idx = idx
                break

    if header_idx is None:
        return [
            "Boundary & Failure Matrix must contain a 5-column Markdown table with headers: "
            + " | ".join(MATRIX_HEADER_LABELS)
            + "."
        ]

    data_rows: list[list[str]] = []
    col_error_seen = False
    table_end_idx = header_idx + 2
    for offset, r_line in enumerate(lines[header_idx + 2 :]):
        stripped = r_line.strip()
        if not stripped:
            break
        if "|" not in stripped:
            break
        table_end_idx = header_idx + 2 + offset + 1
        row_cells = _split_md_table_row(stripped)
        if len(row_cells) != 5:
            col_error_seen = True
            errors.append(
                f"Boundary & Failure Matrix row must have 5 columns (got {len(row_cells)}): "
                f"{stripped!r}."
            )
            continue
        data_rows.append(row_cells)

    if not data_rows and not col_error_seen:
        errors.append("Boundary & Failure Matrix must contain at least one data row.")
        return errors

    for row_num, row_cells in enumerate(data_rows, start=1):
        for col_label, cell in zip(MATRIX_HEADER_LABELS, row_cells, strict=True):
            cell_err = _validate_matrix_cell(cell)
            if cell_err:
                errors.append(
                    f"Boundary & Failure Matrix row {row_num} ({col_label}): {cell_err}."
                )

    for idx, line in enumerate(lines):
        if header_idx <= idx < table_end_idx:
            continue
        if MATRIX_NOT_APPLICABLE_RE.search(line):
            na_err = _validate_not_applicable_directives(_strip_backticks(line).strip())
            if na_err:
                errors.append(f"Boundary & Failure Matrix line {idx + 1}: {na_err}.")

    active_dims = [
        dim
        for dim in ("touches_persistence", "touches_concurrency_or_ws", "touches_session_calendar")
        if risk_flags.get(dim)
    ]
    for dim in active_dims:
        kw_re = MATRIX_RISK_KEYWORDS[dim]
        row_covered = any(kw_re.search(" ".join(row)) for row in data_rows)
        note_covered = any(
            kw_re.search(line) and _is_valid_not_applicable_text(line)
            for line in lines
        )
        single_dim_na = len(active_dims) == 1 and (
            any(_is_valid_not_applicable_text(" ".join(row)) for row in data_rows)
            or any(_is_valid_not_applicable_text(line) for line in lines)
        )
        if not (row_covered or note_covered or single_dim_na):
            errors.append(
                f"Boundary & Failure Matrix missing row or justified "
                f"'NOT_APPLICABLE: <reason>' for active risk flag {dim!r}."
            )

    return errors


def _compute_peer_prompt_sha256(
    repo_root: Path,
    git_top: Path | None,
    base_sha: str | None,
) -> tuple[str | None, str | None]:
    if git_top is not None and base_sha and is_hex_sha40(base_sha):
        try:
            proc = run_managed_cmd(
                ["git", "-C", str(git_top), "show", f"{base_sha}:{PEER_PROMPT_REL}"],
                timeout_sec=30.0,
                text=False,
            )
            if proc.returncode == 0 and proc.stdout:
                return _sha256_bytes(proc.stdout), None
        except (subprocess.TimeoutExpired, OSError):
            pass

    local_prompt = repo_root / PEER_PROMPT_REL
    if local_prompt.is_file():
        raw = local_prompt.read_bytes()
        if raw.strip():
            return _sha256_bytes(raw), None
    return None, f"Missing peer system prompt at {PEER_PROMPT_REL}"


def _build_readiness_payload(
    *,
    root_task_id: str,
    task_id: str,
    packet_version: int,
    phase: int,
    packet_path: str,
    packet_sha256: str | None,
    base_sha: str,
    is_bugfix: bool,
    budget_usd: float,
    owned_paths: list[dict[str, str]],
    denied_paths: list[str],
    peer_prompt_sha256: str | None,
    policy_sha256: str | None,
    policy_path: str | None,
    risk_flags: dict[str, bool],
    eligible_peer_models: list[str],
    status: str,
    errors: list[str],
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "root_task_id": root_task_id,
        "task_id": task_id,
        "packet_version": packet_version,
        "phase": phase,
        "packet_path": packet_path,
        "packet_sha256": packet_sha256,
        "base_sha": base_sha,
        "is_bugfix": is_bugfix,
        "budget_usd": budget_usd,
        "owned_paths": owned_paths,
        "denied_paths": denied_paths,
        "peer_prompt_sha256": peer_prompt_sha256,
        "policy_sha256": policy_sha256,
        "policy_path": policy_path,
        "risk_flags": risk_flags,
        "eligible_peer_models": eligible_peer_models,
        "status": status,
        "errors": errors,
        "generated_at_utc": datetime.now(UTC).isoformat(),
    }


def _compute_risk_flags(
    *,
    is_bugfix: bool,
    risk_tags: list[str],
    owned_paths: list[dict[str, str]],
) -> dict[str, bool]:
    tag_set = set(risk_tags)
    paths_lower = [item["path"].lower() for item in owned_paths]

    def _matches(markers: tuple[str, ...]) -> bool:
        return any(m in p for p in paths_lower for m in markers)

    return {
        "is_bugfix": bool(is_bugfix),
        "touches_persistence": ("persistence" in tag_set) or _matches(PERSISTENCE_PATH_MARKERS),
        "touches_concurrency_or_ws": (
            ("concurrency" in tag_set)
            or ("websocket" in tag_set)
            or _matches(CONCURRENCY_PATH_MARKERS)
        ),
        "touches_security_or_auth": (
            ("security" in tag_set) or ("auth" in tag_set) or _matches(SECURITY_PATH_MARKERS)
        ),
        "touches_session_calendar": (
            ("session_calendar" in tag_set) or _matches(CALENDAR_PATH_MARKERS)
        ),
    }


def validate_brief(
    packet_path: Path,
    *,
    repo_root: Path | None = None,
    policy_path: Path | None = None,
) -> dict[str, Any]:
    """Validate a Task Packet against G0.5 Layer 1 & Layer 2 rules."""
    resolved_root = (repo_root or REPO_ROOT).resolve()
    resolved_packet = packet_path.resolve()
    blocked_errors: list[str] = []
    replan_errors: list[str] = []

    excluded_prefixes, policy_sha256, resolved_policy_path, policy_err = _load_policy(
        resolved_root, policy_path
    )
    if policy_err:
        blocked_errors.append(policy_err)
    escalation_models, esc_err = load_escalation_only_peer_models(resolved_root, policy_path)
    if esc_err and esc_err not in blocked_errors:
        blocked_errors.append(esc_err)

    default_flags = {
        "is_bugfix": False,
        "touches_persistence": False,
        "touches_concurrency_or_ws": False,
        "touches_security_or_auth": False,
        "touches_session_calendar": False,
    }

    if not resolved_packet.is_file():
        blocked_errors.append(f"Task packet file not found: {resolved_packet}")
        return _build_readiness_payload(
            root_task_id="",
            task_id="",
            packet_version=0,
            phase=0,
            packet_path=resolved_packet.as_posix(),
            packet_sha256=None,
            base_sha="",
            is_bugfix=False,
            budget_usd=0.0,
            owned_paths=[],
            denied_paths=[],
            peer_prompt_sha256=None,
            policy_sha256=policy_sha256,
            policy_path=resolved_policy_path,
            risk_flags=default_flags,
            eligible_peer_models=[],
            status="BLOCKED_BRIEF",
            errors=blocked_errors,
        )

    try:
        raw_bytes = resolved_packet.read_bytes()
        text = raw_bytes.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        blocked_errors.append(f"Unable to read task packet {resolved_packet}: {exc}")
        return _build_readiness_payload(
            root_task_id="",
            task_id="",
            packet_version=0,
            phase=0,
            packet_path=resolved_packet.as_posix(),
            packet_sha256=None,
            base_sha="",
            is_bugfix=False,
            budget_usd=0.0,
            owned_paths=[],
            denied_paths=[],
            peer_prompt_sha256=None,
            policy_sha256=policy_sha256,
            policy_path=resolved_policy_path,
            risk_flags=default_flags,
            eligible_peer_models=[],
            status="BLOCKED_BRIEF",
            errors=blocked_errors,
        )

    packet_sha256 = _sha256_bytes(raw_bytes)
    if len(raw_bytes) == 0 or not text.strip():
        blocked_errors.append("Task packet is empty (0 bytes or whitespace-only).")
        return _build_readiness_payload(
            root_task_id="",
            task_id="",
            packet_version=0,
            phase=0,
            packet_path=resolved_packet.as_posix(),
            packet_sha256=packet_sha256,
            base_sha="",
            is_bugfix=False,
            budget_usd=0.0,
            owned_paths=[],
            denied_paths=[],
            peer_prompt_sha256=None,
            policy_sha256=policy_sha256,
            policy_path=resolved_policy_path,
            risk_flags=default_flags,
            eligible_peer_models=[],
            status="BLOCKED_BRIEF",
            errors=blocked_errors,
        )

    metadata, owned_raw, denied_raw, sections = _parse_packet_structure(text)

    root_task_id = _extract_scalar_value(metadata.get("root task id", ""))
    if not root_task_id:
        blocked_errors.append("Missing required metadata header: Root Task ID.")
    elif not SAFE_TASK_ID_RE.fullmatch(root_task_id):
        blocked_errors.append(
            f"Invalid Root Task ID {root_task_id!r} (must match {SAFE_TASK_ID_RE.pattern})."
        )

    task_id = _extract_scalar_value(metadata.get("task id", ""))
    if not task_id:
        blocked_errors.append("Missing required metadata header: Task ID.")
    elif not SAFE_TASK_ID_RE.fullmatch(task_id):
        blocked_errors.append(
            f"Invalid Task ID {task_id!r} (must match {SAFE_TASK_ID_RE.pattern})."
        )

    for hdr_key, hdr_label in (("risk tags", "Risk Tags"), ("audit refs", "Audit Refs")):
        raw_hdr = metadata.get(hdr_key, "")
        if "<" in raw_hdr or ">" in raw_hdr:
            blocked_errors.append(f"Unfilled template placeholder in {hdr_label}: {raw_hdr!r}.")

    packet_version = _parse_int_strict(metadata.get("packet version", ""))
    if packet_version is None or packet_version < 1:
        blocked_errors.append("Missing or invalid Packet Version (requires integer >= 1).")
        packet_version = 0

    phase = _parse_int_strict(metadata.get("phase", ""))
    if phase is None or phase < 0 or phase > 6:
        blocked_errors.append("Missing or invalid Phase (requires integer in 0..6).")
        phase = 0

    base_sha = _extract_scalar_value(metadata.get("base sha", ""))
    if not is_hex_sha40(base_sha):
        blocked_errors.append(
            f"Missing or invalid Base SHA (requires 40-char lowercase hex, got {base_sha!r})."
        )

    is_bugfix_raw = metadata.get("is bugfix", "")
    is_bugfix = _parse_bool_strict(is_bugfix_raw)
    if is_bugfix is None:
        blocked_errors.append(
            f"Missing or invalid Is Bugfix (requires Yes/No/true/false, got {is_bugfix_raw!r})."
        )
        is_bugfix = False

    budget_usd = _parse_pos_float(metadata.get("budget usd", ""))
    if budget_usd is None:
        blocked_errors.append("Missing or invalid Budget USD (requires positive finite float).")
        budget_usd = 0.0

    risk_tags, risk_err = _parse_risk_tags(metadata.get("risk tags"))
    if risk_err:
        blocked_errors.append(risk_err)

    git_top: Path | None = None
    git_commit_ok = False
    try:
        git_top = resolve_git_toplevel(resolved_root, timeout_sec=30.0)
    except (ValueError, TimeoutError) as exc:
        blocked_errors.append(f"Git repository unavailable: {exc}")

    if git_top is not None and is_hex_sha40(base_sha):
        try:
            rev = run_managed_cmd(
                ["git", "-C", str(git_top), "rev-parse", "--verify", f"{base_sha}^{{commit}}"],
                timeout_sec=30.0,
            )
            if rev.returncode == 0:
                git_commit_ok = True
            else:
                blocked_errors.append(f"Unreachable Base SHA {base_sha} in git repository.")
        except subprocess.TimeoutExpired:
            blocked_errors.append(f"Git timed out verifying Base SHA {base_sha}.")

    owned_paths: list[dict[str, str]] = []
    for entry in owned_raw:
        mode_match = OWNED_MODE_RE.match(entry.strip())
        if not mode_match:
            blocked_errors.append(
                f"Owned path entry missing explicit (new) or (modify) marker: {entry!r}"
            )
            continue
        rel_p = _normalize_rel_path(mode_match.group("path"))
        mode = mode_match.group("mode").lower()
        path_err = _validate_rel_path(rel_p, is_owned=True)
        if path_err:
            blocked_errors.append(path_err)
            continue
        owned_paths.append({"path": rel_p, "mode": mode})

    if not owned_paths and not owned_raw:
        blocked_errors.append("Owned Paths list cannot be empty.")

    denied_paths: list[str] = []
    for entry in denied_raw:
        rel_d = _normalize_rel_path(entry)
        path_err = _validate_rel_path(rel_d, is_owned=False)
        if path_err:
            blocked_errors.append(path_err)
            continue
        denied_paths.append(rel_d)

    if not denied_paths and not denied_raw:
        blocked_errors.append("Denied Paths / Do Not Touch list cannot be empty.")

    for owned_item in owned_paths:
        for denied_item in denied_paths:
            if _paths_overlap(owned_item["path"], denied_item):
                blocked_errors.append(
                    f"Write scope overlap: owned {owned_item['path']!r} conflicts with "
                    f"denied {denied_item!r}."
                )

    peer_prompt_sha256, prompt_err = _compute_peer_prompt_sha256(
        resolved_root,
        git_top,
        base_sha if git_commit_ok else None,
    )
    if prompt_err:
        blocked_errors.append(prompt_err)

    expected_prompt_sha = metadata.get("peer prompt sha256")
    if expected_prompt_sha is not None:
        cleaned_expected = _extract_scalar_value(expected_prompt_sha)
        if not HEX_SHA64_RE.fullmatch(cleaned_expected):
            blocked_errors.append(
                f"Invalid Peer Prompt SHA256 header format: {cleaned_expected!r}."
            )
        elif peer_prompt_sha256 and cleaned_expected != peer_prompt_sha256:
            blocked_errors.append(
                f"Peer Prompt SHA256 mismatch ({cleaned_expected} != {peer_prompt_sha256})."
            )

    checks_body = _find_section_body(
        sections,
        (r"required\s+local\s+checks", r"verification\s+commands"),
    )
    if not checks_body or not CHECK_CMD_RE.search(checks_body):
        blocked_errors.append(
            "Missing non-empty Required Local Checks / Verification Commands section "
            "with executable check commands (arch_check/pytest/ruff/build_verifier/pnpm)."
        )

    if git_top is not None and git_commit_ok:
        for owned_item in owned_paths:
            rel_p = owned_item["path"]
            mode = owned_item["mode"]
            try:
                cat = run_managed_cmd(
                    ["git", "-C", str(git_top), "cat-file", "-t", f"{base_sha}:{rel_p}"],
                    timeout_sec=30.0,
                )
            except subprocess.TimeoutExpired:
                blocked_errors.append(f"Git timed out checking {rel_p!r} in {base_sha}.")
                continue
            exists_blob = cat.returncode == 0 and cat.stdout.strip() == "blob"
            exists_any = cat.returncode == 0
            if mode == "modify" and not exists_blob:
                replan_errors.append(
                    f"Owned path {rel_p!r} marked (modify) does not exist as blob in {base_sha}."
                )
            elif mode == "new" and exists_any:
                replan_errors.append(
                    f"Owned path {rel_p!r} marked (new) already exists in {base_sha}."
                )

    risk_flags = _compute_risk_flags(
        is_bugfix=is_bugfix,
        risk_tags=risk_tags,
        owned_paths=owned_paths,
    )

    non_fenced_lines = [line for _, line in _iter_non_fenced_lines(text)]
    non_fenced_text = "\n".join(non_fenced_lines)
    found_placeholders = sorted(set(TEMPLATE_PLACEHOLDER_RE.findall(non_fenced_text)))
    if found_placeholders:
        replan_errors.append(
            f"Unfilled template placeholder(s) detected: {', '.join(found_placeholders)}."
        )

    matched_sensitivity = [
        line for line in non_fenced_lines if TEST_SENSITIVITY_RE.search(line)
    ]
    if not matched_sensitivity:
        replan_errors.append(
            "Missing test sensitivity statement matching 'When ... if ... test fails at ...'."
        )
    elif all(
        any(tok in line.lower() for tok in ("<scenario>", "<specific defect>", "<assertion>"))
        for line in matched_sensitivity
    ):
        replan_errors.append(
            "Test sensitivity statement still contains unfilled template placeholders."
        )

    if risk_flags["is_bugfix"]:
        red_body = _find_section_body(sections, (r"pre-fix\s+red", r"red\s+reproduction"))
        if not red_body:
            replan_errors.append(
                "Bugfix packet requires a non-empty 'Pre-Fix RED' / 'RED Reproduction' section."
            )

    if risk_flags["touches_persistence"] or risk_flags["touches_concurrency_or_ws"]:
        arc_body = _find_section_body(
            sections,
            (
                r"atomicity.*concurrency\s+contract",
                r"(?:atomicity|rollback|concurrency).*contract",
            ),
        )
        if not arc_body:
            replan_errors.append(
                "Persistence/concurrency packet requires an 'Atomicity / Rollback / "
                "Concurrency Contract' section."
            )

    if risk_flags["touches_security_or_auth"]:
        sec_body = _find_section_body(
            sections,
            (r"security.*read-only", r"security\s*/\s*read-only\s+invariants", r"security.*auth"),
        )
        if not sec_body or not re.search(
            r"(SEC-00[123]|read-only|hook|policy|F01|auth|secret)", sec_body, re.IGNORECASE
        ):
            replan_errors.append(
                "Security/auth packet requires a 'Security / Read-Only Invariants' section "
                "referencing applicable invariants."
            )

    if risk_flags["touches_session_calendar"]:
        cal_body = _find_section_body(sections, (r"session\s+calendar\s+contract",))
        if not cal_body or not re.search(
            r"(America/New_York|18:00|R05)", cal_body, re.IGNORECASE
        ):
            replan_errors.append(
                "Session calendar packet requires a 'Session Calendar Contract' section "
                "referencing America/New_York / 18:00 / R05."
            )

    if (
        risk_flags["touches_persistence"]
        or risk_flags["touches_concurrency_or_ws"]
        or risk_flags["touches_session_calendar"]
    ):
        matrix_body = _find_section_body(
            sections, (r"boundary\s*(?:&|and)\s*failure\s+matrix",)
        )
        if not matrix_body:
            replan_errors.append(
                "Persistence/concurrency/session_calendar packet requires a "
                "'### Boundary & Failure Matrix' section with a 5-column table."
            )
        else:
            replan_errors.extend(_validate_boundary_failure_matrix(matrix_body, risk_flags))

    peer_high_model, peer_low_model = _load_policy_peer_models(resolved_root, policy_path)
    all_flags_false = not any(risk_flags.values())
    raw_candidates = [peer_high_model]
    if all_flags_false:
        raw_candidates.append(peer_low_model)

    lower_prefixes = tuple(p.lower() for p in excluded_prefixes)
    eligible_peer_models = [
        m
        for m in raw_candidates
        if not any(m.lower().startswith(p) for p in lower_prefixes)
        and not is_escalation_only_peer_model(m, escalation_models)
    ]

    if blocked_errors:
        status = "BLOCKED_BRIEF"
        all_errors = blocked_errors + replan_errors
    elif replan_errors:
        status = "NEEDS_REPLAN"
        all_errors = replan_errors
    else:
        status = "VALID"
        all_errors = []

    return _build_readiness_payload(
        root_task_id=root_task_id,
        task_id=task_id,
        packet_version=packet_version,
        phase=phase,
        packet_path=resolved_packet.as_posix(),
        packet_sha256=packet_sha256,
        base_sha=base_sha,
        is_bugfix=is_bugfix,
        budget_usd=budget_usd,
        owned_paths=owned_paths,
        denied_paths=denied_paths,
        peer_prompt_sha256=peer_prompt_sha256,
        policy_sha256=policy_sha256,
        policy_path=resolved_policy_path,
        risk_flags=risk_flags,
        eligible_peer_models=eligible_peer_models,
        status=status,
        errors=all_errors,
    )


def _write_once_json(out_path: Path, payload: dict[str, Any]) -> str | None:
    resolved = out_path.resolve()
    if resolved.exists():
        return f"Write-once refusal: {resolved} already exists."
    resolved.parent.mkdir(parents=True, exist_ok=True)
    try:
        with resolved.open("x", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, indent=2) + "\n")
    except FileExistsError:
        return f"Write-once refusal: {resolved} already exists."
    return None


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate Task Packet readiness (G0.5).")
    parser.add_argument("--packet", type=Path, required=True, help="Path to packet.md")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT, help="Git repository root.")
    parser.add_argument("--out", type=Path, default=None, help="Write-once readiness.json path.")
    parser.add_argument("--policy", type=Path, default=None, help="Optional model-policy.json.")
    parser.add_argument("--json", action="store_true", help="Print readiness JSON to stdout.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.out is not None and args.out.resolve().exists():
        msg = f"[brief_gate] BLOCKED_BRIEF — Write-once refusal: {args.out.resolve()} exists."
        print(msg, file=sys.stderr)
        return 2

    result = validate_brief(
        args.packet,
        repo_root=args.repo_root,
        policy_path=args.policy,
    )

    if args.out is not None:
        write_err = _write_once_json(args.out, result)
        if write_err:
            print(f"[brief_gate] BLOCKED_BRIEF — {write_err}", file=sys.stderr)
            return 2

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(
            f"[brief_gate] status={result['status']} task_id={result['task_id']} "
            f"eligible={result['eligible_peer_models']}"
        )
        for err in result["errors"]:
            print(f"  - {err}", file=sys.stderr)

    if result["status"] == "VALID":
        return 0
    if result["status"] == "NEEDS_REPLAN":
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
