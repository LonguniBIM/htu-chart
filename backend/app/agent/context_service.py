"""Shared ChartContextService coordinating pane state, F08 replay isolation, and R01 gates."""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import copy
import hashlib
import json
import logging
import math
import os
import re
import uuid
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypeGuard

from app.agent.sandbox import SandboxRunner, SandboxValidationError, validate_custom_code_static
from app.config import Settings
from app.engine.bt7h import BT7HState, step_bt7h_state
from app.engine.indicators import (
    Bt7hDetectionRule,
    RuleSpec,
    TrendMagicDetectionRule,
    TrendMagicMtfTimeframeInput,
    compute_trend_magic_mtf_table,
    evaluate_rule_spec,
    validate_rule_spec,
)
from app.engine.instruments import (
    StorageDatasetKey,
    get_instrument_spec,
    validate_root_symbol,
)
from app.engine.ohlcv import (
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    OHLCVBar,
    validate_ohlcv_bar,
    validate_query_timestamp,
)
from app.engine.session_calendar import (
    LIVE_AGGREGATION_TIMEFRAMES,
    TOPSTEP_UNITS,
    assign_bucket_open_utc,
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    is_bar_closed,
    is_market_open,
    latest_closed_bucket_end_utc,
    latest_tradable_closed_bucket_end_utc,
    normalize_timeframe,
    resolve_live_stream_timeframe,
    resolve_resample_source,
    timeframe_seconds,
)
from app.services.command_service import BatchOperation, CommandService, DrawingCommandRequest
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.executor_arbiter import (
    ExecutorOverloadError,
    PriorityClass,
    _SharedExecutorArbiter,
    run_in_arbiter,
    with_offload_class,
)
from app.storage.parquet_store import ParquetStore, ResampleIssue, validate_resample_path
from app.storage.publication import ScopedStamp, _StoragePublicationCoordinator
from app.storage.sqlite_store import (
    DEFAULT_LAYOUT_PANES,
    CoverageInterval,
    QualityIssueInput,
    RevisionConflictError,
    SqliteStore,
)

_WORKSPACE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_PANE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
logger = logging.getLogger(__name__)
_MAX_PERSISTED_CUSTOM_OUTPUT_BYTES = 262_144
_OBJECT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_INDICATOR_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_PNG_DATA_URL_PREFIX = "data:image/png;base64,"
_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_MAX_GATE_REGISTRY = 256
_DEFAULT_BAR_LIMIT = 500


class ChartContextError(Exception):
    """Base error raised by ChartContextService."""


class AgentDisabledError(ChartContextError):
    """Raised when AGENT_ENABLED=false disables Agent API and MCP calls."""


class PaneNotFoundError(ChartContextError):
    """Raised when a requested pane_id does not exist in the workspace."""


class IndicatorWorkflowOrderError(ChartContextError):
    """Raised when validate -> preview -> apply gate ordering is violated."""


class IndicatorNotFoundError(ChartContextError):
    """Raised when remove_indicator targets an absent indicator_id."""


class DataQualityError(ChartContextError):
    """Raised when overlapping bar coverage contains CORRUPTED or quarantined data."""


class ServiceUnavailableError(ChartContextError):
    """Raised when bounded overload or linearizable snapshot capture fails closed."""


@dataclass
class PaneState:
    """Mutable per-pane state tracked by ChartContextService."""

    pane_id: str
    root_symbol: str
    contract_id: str | None = None
    timeframe: str = "5m"
    live_mode: bool = False
    playback_mode: Literal["live", "replay"] = "live"
    visible_time_range: dict[str, int] | None = None
    replay_cursor_time: int | None = None
    selected_object_ids: list[str] = field(default_factory=list)

    def scope_key(self) -> tuple[str, str | None, str, bool]:
        return (self.root_symbol, self.contract_id, self.timeframe, self.live_mode)

    def indicator_scope_key(self) -> tuple[str, str | None, bool]:
        return (self.root_symbol, self.contract_id, self.live_mode)

    def to_dict(self) -> dict[str, Any]:
        return {
            "pane_id": self.pane_id,
            "root_symbol": self.root_symbol,
            "contract_id": self.contract_id,
            "timeframe": self.timeframe,
            "live_mode": self.live_mode,
            "playback_mode": self.playback_mode,
            "visible_time_range": (
                dict(self.visible_time_range) if self.visible_time_range is not None else None
            ),
            "replay_cursor_time": self.replay_cursor_time,
            "selected_object_ids": list(self.selected_object_ids),
        }


@dataclass(frozen=True)
class CaptureRecord:
    """Validated supplementary PNG canvas capture scoped to pane & cursor state."""

    pane_id: str
    root_symbol: str
    contract_id: str | None
    timeframe: str
    live_mode: bool
    playback_mode: Literal["live", "replay"]
    replay_cursor_time: int | None
    visible_time_range: dict[str, int] | None
    width: int
    height: int
    image_data_url: str
    captured_at_utc: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "pane_id": self.pane_id,
            "root_symbol": self.root_symbol,
            "contract_id": self.contract_id,
            "timeframe": self.timeframe,
            "live_mode": self.live_mode,
            "playback_mode": self.playback_mode,
            "replay_cursor_time": self.replay_cursor_time,
            "visible_time_range": (
                dict(self.visible_time_range) if self.visible_time_range is not None else None
            ),
            "width": self.width,
            "height": self.height,
            "image_data_url": self.image_data_url,
            "captured_at_utc": self.captured_at_utc,
        }


@dataclass
class ActiveIndicatorRecord:
    """Persisted in-memory active indicator applied to a pane."""

    indicator_id: str
    name: str
    tier: Literal["rule_spec", "custom_code"]
    spec_digest: str
    confirmation_timing: Literal["on_bar_close", "intrabar"]
    repaint_allowed: bool
    rule_spec: RuleSpec | None
    code: str | None
    params: dict[str, Any]
    cached_outputs: dict[str, Any]
    applied_at_utc: int
    scope_key: tuple[str, str | None, str, bool] | tuple[str, str | None, bool]
    resolved_contract_id: str | None = None
    evaluated_timeframe: str | None = None
    evaluated_replay_cursor_time: int | None = None


@dataclass
class WorkspaceState:
    """In-memory workspace context containing panes, captures, and active indicators."""

    workspace_id: str
    active_pane_id: str
    panes: dict[str, PaneState]
    captures: dict[str, CaptureRecord] = field(default_factory=dict)
    active_indicators: dict[str, dict[str, ActiveIndicatorRecord]] = field(default_factory=dict)
    context_revision: int = 1
    updated_at_utc: int = 0


def _validate_identifier(value: str, pattern: re.Pattern[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    cleaned = value.strip()
    if not cleaned or cleaned in {".", ".."} or not pattern.fullmatch(cleaned):
        raise ValueError(f"{field_name} {value!r} has invalid format")
    return cleaned


def _normalize_live_mode(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low == "live":
            return True
        if low == "sim":
            return False
    raise ValueError("live_mode must be a boolean or 'live'/'sim'")


def _normalize_visible_range(raw: Any) -> dict[str, int] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise ValueError("visible_time_range must be an object with 'from' and 'to'")
    extra_keys = set(raw.keys()) - {"from", "to"}
    if extra_keys:
        raise ValueError(f"visible_time_range has unsupported keys: {sorted(extra_keys)}")
    start_ts = validate_query_timestamp(raw.get("from"), "visible_time_range.from")
    end_ts = validate_query_timestamp(raw.get("to"), "visible_time_range.to")
    if start_ts > end_ts:
        raise ValueError("visible_time_range.from must be <= visible_time_range.to")
    return {"from": start_ts, "to": end_ts}


def _normalize_contract_id(
    contract_id: str | None,
    root_symbol: str,
) -> str | None:
    if contract_id is None:
        return None
    if not isinstance(contract_id, str):
        raise ValueError("contract_id must be a string or null")
    cleaned = contract_id.strip().upper()
    if not cleaned:
        return None
    StorageDatasetKey("topstepx", False, cleaned, "1m")
    validate_root_symbol(cleaned, root_symbol)
    return cleaned


def _normalize_selected_ids(raw: Any) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise ValueError("selected_object_ids must be a list of drawing IDs")
    if len(raw) > 500:
        raise ValueError("selected_object_ids cannot exceed 500 items")
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        cleaned = _validate_identifier(item, _OBJECT_ID_RE, "selected_object_ids[]")
        if cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return out


def _is_object_visible_at_cursor(drawing: Mapping[str, Any], cursor: int) -> bool:
    """Enforce strict F08 replay visibility for drawing objects."""
    metadata = drawing.get("metadata")
    if isinstance(metadata, Mapping) and "detected_at_time" in metadata:
        det = metadata["detected_at_time"]
        if (
            isinstance(det, bool)
            or not isinstance(det, (int, float))
            or not math.isfinite(float(det))
            or float(det) > cursor
        ):
            return False

    refs = drawing.get("source_bar_refs") or []
    for ref in refs:
        if isinstance(ref, bool) or not isinstance(ref, (int, float)) or float(ref) > cursor:
            return False

    coords = drawing.get("coordinates")
    anchors = coords.get("anchors") if isinstance(coords, Mapping) else None
    if not isinstance(anchors, list) or not anchors:
        return False
    for anchor in anchors:
        if not isinstance(anchor, Mapping):
            return False
        a_time = anchor.get("time")
        if (
            isinstance(a_time, bool)
            or not isinstance(a_time, (int, float))
            or float(a_time) > cursor
        ):
            return False
    return True


def _validate_mutation_payload_cursor(
    payload: Mapping[str, Any],
    cursor: int,
    *,
    require_anchors: bool,
) -> None:
    """Reject any create/update drawing payload referencing timestamps > replay_cursor_time."""
    metadata = payload.get("metadata")
    if isinstance(metadata, Mapping) and "detected_at_time" in metadata:
        det = metadata["detected_at_time"]
        if (
            isinstance(det, bool)
            or not isinstance(det, (int, float))
            or not math.isfinite(float(det))
            or float(det) > cursor
        ):
            raise ValueError(
                f"F08 replay violation: metadata.detected_at_time ({det!r}) exceeds "
                f"replay_cursor_time ({cursor})"
            )

    refs = payload.get("source_bar_refs")
    if refs is not None:
        for ref in refs:
            if isinstance(ref, bool) or not isinstance(ref, int) or ref > cursor:
                raise ValueError(
                    f"F08 replay violation: source_bar_ref ({ref!r}) exceeds "
                    f"replay_cursor_time ({cursor})"
                )

    coords = payload.get("coordinates")
    if coords is None:
        if require_anchors:
            raise ValueError("coordinates.anchors is required")
        return
    anchors = coords.get("anchors") if isinstance(coords, Mapping) else None
    if not isinstance(anchors, list) or not anchors:
        raise ValueError("coordinates.anchors must be a non-empty list")
    for anchor in anchors:
        if not isinstance(anchor, Mapping):
            raise ValueError("Each anchor must be a mapping")
        a_time = anchor.get("time")
        if isinstance(a_time, bool) or not isinstance(a_time, int) or a_time > cursor:
            raise ValueError(
                f"F08 replay violation: anchor.time ({a_time!r}) exceeds "
                f"replay_cursor_time ({cursor})"
            )


def _compute_spec_digest(
    *,
    tier: Literal["rule_spec", "custom_code"],
    rule_spec_dict: dict[str, Any] | None,
    code: str | None,
    params: Mapping[str, Any] | None,
    confirmation_timing: str,
    repaint_allowed: bool,
) -> str:
    payload = {
        "tier": tier,
        "rule_spec": rule_spec_dict,
        "code": code,
        "params": dict(params or {}),
        "confirmation_timing": confirmation_timing,
        "repaint_allowed": bool(repaint_allowed),
    }
    try:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Indicator parameters must be finite JSON: {exc}") from exc
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _coerce_box_timestamp(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("box timestamp must be numeric")
    fval = float(value)
    if not math.isfinite(fval):
        raise ValueError("box timestamp must be finite")
    return int(fval)


_VALID_MTF_TABLE_STATUSES = frozenset(
    {"ok", "warmup", "stale", "incomplete", "no_data", "corrupted"}
)
_VALID_MTF_TABLE_POSITIONS = frozenset({"top_right", "bottom_right"})
_VALID_GATE_LEVELS = frozenset({"ok", "caution", "block", "unavailable"})
_VALID_GATE_REASON_CODES = frozenset(
    {"ok", "cci_spike", "late_trend", "age_unproven", "fx_tm405_align", "unavailable"}
)
_VALID_GATE_AGE_CERTAINTIES = frozenset({"exact", "lower_bound", "unavailable"})
_VALID_GATE_DIRECTIONS = frozenset({"LONG", "SHORT"})


def _sanitize_gate_405m_at_cursor(
    raw_gate: Any,
    *,
    cursor: int | None,
    expected_cutoff_utc: int | None,
) -> dict[str, Any] | None:
    if not isinstance(raw_gate, Mapping):
        return None
    asset_class = raw_gate.get("asset_class")
    if not isinstance(asset_class, str) or asset_class not in {"FUT", "FX"}:
        return None
    if not _is_non_empty_str(raw_gate.get("rule_profile")):
        return None
    level = raw_gate.get("level")
    if not isinstance(level, str) or level not in _VALID_GATE_LEVELS:
        return None
    reason_code = raw_gate.get("reason_code")
    if not isinstance(reason_code, str) or reason_code not in _VALID_GATE_REASON_CODES:
        return None
    if not _is_non_empty_str(raw_gate.get("action_label")):
        return None
    allowed = raw_gate.get("allowed_directions")
    if not isinstance(allowed, (list, tuple)) or any(
        not isinstance(d, str) or d not in _VALID_GATE_DIRECTIONS for d in allowed
    ):
        return None
    for dir_field in ("blocked_direction", "affected_direction"):
        val = raw_gate.get(dir_field)
        if val is not None and (not isinstance(val, str) or val not in _VALID_GATE_DIRECTIONS):
            return None
    tm_dir = raw_gate.get("tm_dir")
    if tm_dir is not None and (not isinstance(tm_dir, str) or tm_dir not in {"bull", "bear"}):
        return None
    tm_age = raw_gate.get("tm_age")
    if tm_age is not None and (not _is_strict_int(tm_age) or tm_age < 1):
        return None
    age_certainty = raw_gate.get("age_certainty")
    if not isinstance(age_certainty, str) or age_certainty not in _VALID_GATE_AGE_CERTAINTIES:
        return None
    cci = raw_gate.get("cci")
    if cci is not None and (
        isinstance(cci, bool)
        or not isinstance(cci, (int, float))
        or not math.isfinite(float(cci))
    ):
        return None
    if not isinstance(raw_gate.get("show_exhaustion_metrics"), bool):
        return None

    source_status = raw_gate.get("source_status")
    if not isinstance(source_status, str) or source_status not in _VALID_MTF_TABLE_STATUSES:
        return None
    src_time = raw_gate.get("source_bar_time")
    src_close = raw_gate.get("source_bar_close_utc")
    if source_status in {"no_data", "corrupted"}:
        if src_time is not None or src_close is not None or level != "unavailable":
            return None
    else:
        if not (_is_strict_int(src_time) and _is_strict_int(src_close)):
            return None
        if src_time >= src_close:
            return None
        if source_status == "ok":
            if level == "unavailable" and reason_code != "age_unproven":
                return None
        elif level != "unavailable":
            return None
        if cursor is not None:
            if expected_cutoff_utc is None or not _is_strict_int(expected_cutoff_utc):
                return None
            if src_close > expected_cutoff_utc:
                return None

    copied = dict(raw_gate)
    copied["allowed_directions"] = list(allowed)
    return copied


def _is_strict_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _extract_pane_provenance(
    pane: PaneState | Mapping[str, Any] | None,
    contract_id: str | None,
    cursor: int | None,
    expected_cutoff_utc: int | None,
) -> tuple[str | None, bool | None, str | None, int | None]:
    expected_contract_id = contract_id
    expected_live_mode: bool | None = None
    expected_pane_tf: str | None = None
    pane_root_symbol: str | None = None
    if pane is not None:
        if isinstance(pane, PaneState):
            expected_live_mode = bool(pane.live_mode)
            expected_pane_tf = normalize_timeframe(pane.timeframe)
            pane_root_symbol = pane.root_symbol
            if expected_contract_id is None:
                expected_contract_id = pane.contract_id
        else:
            raw_live = pane.get("live_mode")
            if isinstance(raw_live, bool):
                expected_live_mode = raw_live
            raw_tf = pane.get("timeframe")
            if isinstance(raw_tf, str) and raw_tf.strip():
                expected_pane_tf = normalize_timeframe(raw_tf)
            raw_root = pane.get("root_symbol")
            if isinstance(raw_root, str) and raw_root.strip():
                pane_root_symbol = raw_root
            if expected_contract_id is None:
                raw_cid = pane.get("contract_id")
                expected_contract_id = str(raw_cid) if raw_cid is not None else None

    eff_cutoff = expected_cutoff_utc
    if eff_cutoff is None and cursor is not None and expected_pane_tf is not None:
        eff_cutoff = bucket_bounds(
            cursor,
            expected_pane_tf,
            root_symbol=pane_root_symbol,
        )[1]
    return expected_contract_id, expected_live_mode, expected_pane_tf, eff_cutoff


def _build_mtf_table_spec(tm_rule: TrendMagicDetectionRule) -> dict[str, Any]:
    """Build capability metadata for a Trend Magic MTF table without reading Parquet."""
    return {
        "eligible": bool(tm_rule.show_mtf_table),
        "default_position": tm_rule.mtf_table_position,
        "timeframes": list(tm_rule.mtf_timeframes),
    }


def _snapshot_indicator_record(rec: ActiveIndicatorRecord) -> ActiveIndicatorRecord:
    """Create a shallow immutable-safe snapshot of an ActiveIndicatorRecord for lock-free I/O."""
    return ActiveIndicatorRecord(
        indicator_id=rec.indicator_id,
        name=rec.name,
        tier=rec.tier,
        spec_digest=rec.spec_digest,
        confirmation_timing=rec.confirmation_timing,
        repaint_allowed=rec.repaint_allowed,
        rule_spec=rec.rule_spec,
        code=rec.code,
        params=dict(rec.params),
        cached_outputs=dict(rec.cached_outputs),
        applied_at_utc=rec.applied_at_utc,
        scope_key=rec.scope_key,
        resolved_contract_id=rec.resolved_contract_id,
        evaluated_timeframe=rec.evaluated_timeframe,
        evaluated_replay_cursor_time=rec.evaluated_replay_cursor_time,
    )


def _validate_and_copy_mtf_table(
    table: Any,
    *,
    cursor: int | None,
    expected_contract_id: str | None,
    expected_live_mode: bool | None,
    expected_pane_timeframe: str | None,
    expected_cutoff_utc: int | None,
) -> dict[str, Any] | None:
    if not isinstance(table, Mapping):
        return None
    for key in ("id", "indicator_id", "kind", "contract_id", "pane_timeframe"):
        if not _is_non_empty_str(table.get(key)):
            return None
    if table.get("position") not in _VALID_MTF_TABLE_POSITIONS:
        return None
    playback_mode = table.get("playback_mode")
    if playback_mode not in {"live", "replay"}:
        return None
    live_mode = table.get("live_mode")
    if not isinstance(live_mode, bool):
        return None
    try:
        table_pane_tf = normalize_timeframe(str(table["pane_timeframe"]))
    except ValueError:
        return None

    if expected_contract_id is not None and table["contract_id"] != expected_contract_id:
        return None
    if expected_live_mode is not None and live_mode is not expected_live_mode:
        return None
    if expected_pane_timeframe is not None and table_pane_tf != expected_pane_timeframe:
        return None

    replay_cursor_time = table.get("replay_cursor_time")
    replay_cutoff_utc = table.get("replay_cutoff_utc")
    as_of_time = table.get("as_of_time")
    for ts_field in (replay_cursor_time, replay_cutoff_utc, as_of_time):
        if ts_field is not None and not _is_strict_int(ts_field):
            return None

    if cursor is not None:
        if expected_cutoff_utc is None or not _is_strict_int(expected_cutoff_utc):
            return None
        if playback_mode != "replay":
            return None
        if not _is_strict_int(replay_cursor_time) or replay_cursor_time != cursor:
            return None
        if not _is_strict_int(replay_cutoff_utc) or replay_cutoff_utc != expected_cutoff_utc:
            return None
        if not _is_strict_int(as_of_time) or as_of_time > expected_cutoff_utc:
            return None
    else:
        if playback_mode != "live":
            return None
        if replay_cursor_time is not None or replay_cutoff_utc is not None:
            return None

    raw_rows = table.get("rows")
    if not isinstance(raw_rows, (list, tuple)):
        return None

    copied_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if not isinstance(row, Mapping):
            return None
        raw_row_tf = row.get("timeframe")
        if not _is_non_empty_str(raw_row_tf):
            return None
        try:
            norm_row_tf = normalize_timeframe(str(raw_row_tf))
        except ValueError:
            return None
        status = row.get("status")
        if status not in _VALID_MTF_TABLE_STATUSES:
            return None
        is_forming = row.get("is_forming")
        if not isinstance(is_forming, bool):
            return None
        if cursor is not None and is_forming is True:
            return None

        level = row.get("level")
        is_bull = row.get("is_bull")
        direction = row.get("direction")
        bar_time = row.get("bar_time")
        bar_close_time = row.get("bar_close_time")

        if level is not None:
            if isinstance(level, bool) or not isinstance(level, (int, float)):
                return None
            if not math.isfinite(float(level)):
                return None
            if not isinstance(is_bull, bool):
                return None
            expected_dir = "bull" if is_bull else "bear"
            if direction != expected_dir:
                return None
            if not (_is_strict_int(bar_time) and _is_strict_int(bar_close_time)):
                return None
            if bar_time >= bar_close_time:
                return None
        else:
            if is_bull is not None or direction is not None:
                return None
            if bar_time is not None or bar_close_time is not None:
                if not (_is_strict_int(bar_time) and _is_strict_int(bar_close_time)):
                    return None
                if bar_time >= bar_close_time:
                    return None

        if cursor is not None and (bar_time is not None or bar_close_time is not None):
            if expected_cutoff_utc is None or not _is_strict_int(expected_cutoff_utc):
                return None
            if not (_is_strict_int(bar_time) and _is_strict_int(bar_close_time)):
                return None
            if bar_time >= bar_close_time or bar_close_time > expected_cutoff_utc:
                return None

        row_copy = dict(row)
        row_copy["timeframe"] = norm_row_tf
        copied_rows.append(row_copy)

    table_copy = dict(table)
    table_copy["pane_timeframe"] = table_pane_tf
    table_copy["rows"] = copied_rows
    if "gate_405m" in table_copy:
        table_copy["gate_405m"] = (
            _sanitize_gate_405m_at_cursor(
                table_copy.get("gate_405m"),
                cursor=cursor,
                expected_cutoff_utc=expected_cutoff_utc,
            )
            if table_copy.get("gate_405m") is not None
            else None
        )
    return table_copy


def _filter_outputs_at_cursor(
    outputs: Mapping[str, Any],
    cursor: int | None,
    *,
    pane: PaneState | Mapping[str, Any] | None = None,
    contract_id: str | None = None,
    expected_cutoff_utc: int | None = None,
) -> dict[str, Any]:
    exp_cid, exp_live, exp_pane_tf, eff_cutoff = _extract_pane_provenance(
        pane,
        contract_id,
        cursor,
        expected_cutoff_utc,
    )

    def _filter_tables(raw_tables: Any) -> list[dict[str, Any]]:
        if not isinstance(raw_tables, (list, tuple)):
            return []
        valid: list[dict[str, Any]] = []
        for tbl in raw_tables:
            checked = _validate_and_copy_mtf_table(
                tbl,
                cursor=cursor,
                expected_contract_id=exp_cid,
                expected_live_mode=exp_live,
                expected_pane_timeframe=exp_pane_tf,
                expected_cutoff_utc=eff_cutoff,
            )
            if checked is not None:
                valid.append(checked)
        return valid

    if cursor is None:
        out: dict[str, Any] = {
            "lines": list(outputs.get("lines", [])),
            "markers": list(outputs.get("markers", [])),
            "boxes": list(outputs.get("boxes", [])),
        }
        if "tables" in outputs:
            out["tables"] = _filter_tables(outputs.get("tables"))
        if "history_truncated" in outputs:
            out["history_truncated"] = bool(outputs["history_truncated"])
        return out

    filtered_lines: list[dict[str, Any]] = []
    for line in outputs.get("lines", []):
        pts = [pt for pt in line.get("points", []) if int(pt["time"]) <= cursor]
        line_copy = dict(line)
        line_copy["points"] = pts
        filtered_lines.append(line_copy)

    filtered_markers = [
        dict(marker)
        for marker in outputs.get("markers", [])
        if int(marker["time"]) <= cursor
        and int(marker.get("detected_at_time", marker["time"])) <= cursor
    ]

    filtered_boxes: list[dict[str, Any]] = []
    for box in outputs.get("boxes", []):
        try:
            start_ts = _coerce_box_timestamp(box.get("start_time"))
            end_ts = _coerce_box_timestamp(box.get("end_time"))
            raw_det = box.get("detected_at_time")
            det_ts = _coerce_box_timestamp(raw_det) if raw_det is not None else end_ts
            raw_inv = box.get("invalidated_at_close_utc")
            inv_ts = _coerce_box_timestamp(raw_inv) if raw_inv is not None else None
        except (TypeError, ValueError):
            continue

        if start_ts > cursor or det_ts > cursor:
            continue
        box_copy = dict(box)
        invalidation_at = inv_ts if inv_ts is not None else end_ts
        if invalidation_at > cursor:
            box_copy["end_time"] = cursor
            box_copy["mitigated"] = False
            box_copy["invalidated"] = False
            if "invalidated_at_close_utc" in box_copy:
                box_copy["invalidated_at_close_utc"] = None
        filtered_boxes.append(box_copy)

    out = {
        "lines": filtered_lines,
        "markers": filtered_markers,
        "boxes": filtered_boxes,
    }
    if "tables" in outputs:
        out["tables"] = _filter_tables(outputs.get("tables"))
    if "history_truncated" in outputs:
        out["history_truncated"] = bool(outputs["history_truncated"])
    return out


def _expected_open_sub_buckets(
    b_open: int,
    b_end: int,
    source_tf: str,
    *,
    root_symbol: str,
) -> list[int]:
    """Return all expected open-session source bar opens inside [b_open, b_end)."""
    step = timeframe_seconds(source_tf)
    expected: list[int] = []
    cur = b_open
    while cur < b_end:
        if is_market_open(cur, root_symbol=root_symbol):
            expected.append(cur)
        cur += step
    return expected


def assemble_custom_forming_bar(
    *,
    tf: str,
    live_source_tf: str,
    row_capture_utc: int,
    root_symbol: str | None,
    closed_source_bars: Sequence[OHLCVBar],
    source_open: OHLCVBar | None,
) -> OHLCVBar | None:
    """Assemble a provisional forming bar for custom tf outside LIVE_AGGREGATION_TIMEFRAMES."""
    norm_tf = normalize_timeframe(tf)
    if norm_tf in LIVE_AGGREGATION_TIMEFRAMES:
        raise ValueError(
            "assemble_custom_forming_bar only supports custom timeframes outside "
            f"LIVE_AGGREGATION_TIMEFRAMES, got {norm_tf!r}"
        )
    norm_src_tf = normalize_timeframe(live_source_tf)
    t_open = bucket_open_utc(row_capture_utc, norm_tf)
    t_open, t_end = bucket_bounds(t_open, norm_tf, root_symbol=root_symbol)
    if row_capture_utc >= t_end:
        return None
    active_source_open = bucket_open_utc(row_capture_utc, norm_src_tf)

    closed_in_bucket: dict[int, OHLCVBar] = {}
    for bar in closed_source_bars:
        if not bar.is_closed:
            continue
        if not (t_open <= bar.time < t_end):
            continue
        if bucket_open_utc(bar.time, norm_src_tf) != bar.time:
            continue
        _, bar_end = bucket_bounds(bar.time, norm_src_tf, root_symbol=root_symbol)
        if bar_end > row_capture_utc:
            continue
        closed_in_bucket[bar.time] = bar

    # Verify every expected finalized source leg in [t_open, row_capture_utc] is present.
    cur = first_bucket_open_at_or_after(t_open, norm_src_tf)
    while cur < t_end:
        cur_open, cur_end = bucket_bounds(cur, norm_src_tf, root_symbol=root_symbol)
        if cur_end > row_capture_utc or cur_end > t_end:
            break
        if cur_open >= t_open and has_open_session_in_range(
            cur_open, cur_end, root_symbol=root_symbol
        ):
            if cur_open not in closed_in_bucket:
                return None
        if cur_end <= cur:
            break
        cur = first_bucket_open_at_or_after(cur_end, norm_src_tf)

    legs = [closed_in_bucket[ts] for ts in sorted(closed_in_bucket)]
    if (
        source_open is not None
        and not source_open.is_closed
        and source_open.time == active_source_open
        and t_open <= source_open.time < t_end
        and source_open.time not in closed_in_bucket
        and not is_bar_closed(
            source_open.time,
            norm_src_tf,
            row_capture_utc,
            root_symbol=root_symbol,
        )
    ):
        legs.append(source_open)

    if not legs:
        return None
    legs.sort(key=lambda b: b.time)
    candidate = {
        "time": t_open,
        "open": float(legs[0].open),
        "high": max(float(b.high) for b in legs),
        "low": min(float(b.low) for b in legs),
        "close": float(legs[-1].close),
        "volume": sum(float(b.volume) for b in legs),
        "is_closed": False,
    }
    val = validate_ohlcv_bar(
        candidate,
        is_closed=False,
        max_timestamp=max(row_capture_utc, t_open) + DEFAULT_MAX_FUTURE_SKEW_SEC,
    )
    return val.bar if val.is_valid else None


def _resample_source_bars_with_issues(
    source_bars: Sequence[OHLCVBar],
    *,
    source_tf: str,
    target_tf: str,
    root_symbol: str,
    include_provisional: bool,
    effective_cursor: int | None,
    now_utc: int | None = None,
    require_complete_buckets: bool = False,
    causal_closed_bounds: bool = False,
) -> tuple[list[OHLCVBar], list[ResampleIssue], set[int]]:
    """Resample source bars (<= effective_cursor), collecting issues and dropped leading buckets."""
    if not source_bars:
        return [], [], set()
    ordered = sorted(source_bars, key=lambda b: b.time)
    times = [b.time for b in ordered]
    buckets = assign_bucket_open_utc(times, target_tf)

    grouped: OrderedDict[int, list[OHLCVBar]] = OrderedDict()
    for b_open, bar in zip(buckets, ordered, strict=True):
        grouped.setdefault(b_open, []).append(bar)

    src_sec = timeframe_seconds(source_tf)
    strict_cursor_close = effective_cursor is not None and (
        require_complete_buckets or causal_closed_bounds
    )
    eff_now = (
        effective_cursor
        if strict_cursor_close
        else (
            effective_cursor + src_sec
            if effective_cursor is not None
            else (now_utc if now_utc is not None else ordered[-1].time + src_sec)
        )
    )
    out: list[OHLCVBar] = []
    issues: list[ResampleIssue] = []
    dropped_leading_buckets: set[int] = set()
    bucket_keys = list(grouped.keys())

    for b_idx, (b_open, items) in enumerate(grouped.items()):
        if effective_cursor is not None and b_open > effective_cursor:
            continue
        _, b_end = bucket_bounds(b_open, target_tf, root_symbol=root_symbol)
        expected_opens: tuple[int, ...] = ()
        eligible_items = items
        if require_complete_buckets:
            expected_opens = tuple(
                _expected_open_sub_buckets(
                    b_open,
                    b_end,
                    source_tf,
                    root_symbol=root_symbol,
                )
            )
            if not expected_opens:
                if b_idx == 0 and len(bucket_keys) > 1:
                    dropped_leading_buckets.add(b_open)
                continue
            expected_opens_set = set(expected_opens)
            eligible_items = [item for item in items if item.time in expected_opens_set]
            if not eligible_items:
                if b_idx == 0 and len(bucket_keys) > 1:
                    dropped_leading_buckets.add(b_open)
                continue

        all_closed = all(item.is_closed for item in eligible_items)
        if strict_cursor_close:
            bucket_closed = all_closed and (b_end <= effective_cursor)
        else:
            bucket_closed = all_closed and is_bar_closed(
                b_open,
                target_tf,
                eff_now,
                root_symbol=root_symbol,
            )
        if not include_provisional and not bucket_closed:
            continue

        candidate = {
            "time": b_open,
            "open": float(eligible_items[0].open),
            "high": max(float(item.high) for item in eligible_items),
            "low": min(float(item.low) for item in eligible_items),
            "close": float(eligible_items[-1].close),
            "volume": sum(float(item.volume) for item in eligible_items),
            "is_closed": bucket_closed,
        }
        val = validate_ohlcv_bar(
            candidate,
            is_closed=bucket_closed,
            max_timestamp=max(eff_now, b_open) + DEFAULT_MAX_FUTURE_SKEW_SEC,
        )
        if not val.is_valid or val.bar is None:
            safe_payload = json.dumps(
                {
                    k: (str(v) if isinstance(v, float) and not math.isfinite(v) else v)
                    for k, v in candidate.items()
                },
                allow_nan=False,
            )
            issues.append(
                ResampleIssue(
                    bar_time=b_open,
                    interval_start=b_open,
                    interval_end=b_end,
                    issue_code=val.issue_code or "invalid_ohlcv",
                    detail=val.issue_detail or "Post-resample OHLCV validation failed",
                    raw_payload=safe_payload[:2048],
                )
            )
            continue

        if require_complete_buckets:
            present_opens = {item.time for item in eligible_items if item.is_closed}
            if not set(expected_opens).issubset(present_opens):
                is_leading_mid_bucket = b_idx == 0 and eligible_items[0].time > expected_opens[0]
                if is_leading_mid_bucket or (b_idx == 0 and len(bucket_keys) > 1):
                    dropped_leading_buckets.add(b_open)
                continue

        out.append(val.bar)
    return out, issues, dropped_leading_buckets


def _resample_source_bars(
    source_bars: Sequence[OHLCVBar],
    *,
    source_tf: str,
    target_tf: str,
    root_symbol: str,
    include_provisional: bool,
    effective_cursor: int,
    causal_closed_bounds: bool = False,
) -> list[OHLCVBar]:
    """Resample pre-filtered source bars (time <= effective_cursor) without future leaks."""
    bars, _, _ = _resample_source_bars_with_issues(
        source_bars,
        source_tf=source_tf,
        target_tf=target_tf,
        root_symbol=root_symbol,
        include_provisional=include_provisional,
        effective_cursor=effective_cursor,
        causal_closed_bounds=causal_closed_bounds,
    )
    return bars


def _serialize_bar(bar: OHLCVBar) -> dict[str, Any]:
    return {
        "time": bar.time,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
        "is_closed": bar.is_closed,
    }


_MTF_CLOSED_BAR_CACHE_MAX_ENTRIES = 128
_BT7H_EVAL_INPUTS_CACHE_MAX_ENTRIES = 64
_UNSTATABLE_CACHE_PATH = object()


async def _run_to_thread_draining[ThreadResultT](
    func: Callable[..., ThreadResultT],
    *args: Any,
    arbiter: _SharedExecutorArbiter | None = None,
    op_default_class: PriorityClass = PriorityClass.P1,
    **kwargs: Any,
) -> ThreadResultT:
    """Run sync work in a worker thread, draining the thread on cancellation before unwinding."""
    thread_fut = asyncio.ensure_future(
        run_in_arbiter(
            func,
            *args,
            arbiter=arbiter,
            op_default_class=op_default_class,
            **kwargs,
        )
    )
    try:
        return await asyncio.shield(thread_fut)
    except asyncio.CancelledError:
        await asyncio.gather(thread_fut, return_exceptions=True)
        raise


@dataclass
class _InflightMtfTableEntry:
    """Ref-counted single-flight holder for Lane 2 MTF table evaluation."""

    task: asyncio.Task[dict[str, Any]]
    producer_epoch: int = 0
    waiters: int = 0
    cancelled: bool = False


@dataclass
class _InflightBt7hEntry:
    """Ref-counted single-flight holder for an in-progress live BT_7H eval-inputs load."""

    task: asyncio.Task[tuple[tuple[OHLCVBar, ...], BT7HState | None, bool, int | None]]
    waiters: int = 0
    cancel_requested: bool = False


def _fold_bt7h_prefix_state(
    prefix_bars: Sequence[OHLCVBar],
    *,
    live_mode: bool,
    contract_id: str,
    root_symbol: str,
) -> BT7HState:
    """Fold causal BT_7H prefix bars beyond the tail window into an initial BT7HState."""
    state = BT7HState(history_truncated=True)
    for p_bar in prefix_bars:
        state, _ = step_bt7h_state(
            state,
            p_bar,
            provider="topstepx",
            live_mode=live_mode,
            contract_id=contract_id,
            root_symbol=root_symbol,
        )
    return state


class ChartContextService:
    """Shared workspace/pane state, F08 replay isolation, and R01 indicator lifecycle manager."""

    def __init__(
        self,
        settings: Settings,
        *,
        parquet_store: ParquetStore,
        sqlite_store: SqliteStore | None,
        command_service: CommandService,
        sandbox_runner: SandboxRunner | None = None,
        broadcaster: WsBroadcaster | None = None,
        clock: Callable[[], int] | None = None,
        open_bar_provider: Callable[[str, bool, str], OHLCVBar | None] | None = None,
        coordinator: _StoragePublicationCoordinator | None = None,
        arbiter: _SharedExecutorArbiter | None = None,
        forming_snapshot_provider: (
            Callable[[str, bool], tuple[dict[str, OHLCVBar], int]] | None
        ) = None,
        forming_rev_provider: Callable[[str, bool], int] | None = None,
        storage_unhealthy_provider: Callable[[], bool] | None = None,
        journal_fence_state_provider: Callable[[str, bool], tuple[int, bool]] | None = None,
    ) -> None:
        self._settings = settings
        self._parquet_store = parquet_store
        self._sqlite_store = sqlite_store
        self._command_service = command_service
        self._sandbox_runner = sandbox_runner or SandboxRunner(settings)
        self._broadcaster = broadcaster
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._open_bar_provider = open_bar_provider
        self._coordinator = (
            coordinator
            or getattr(parquet_store, "_coordinator", None)
            or getattr(sqlite_store, "_coordinator", None)
            or _StoragePublicationCoordinator()
        )
        self._arbiter = arbiter
        self._forming_snapshot_provider = forming_snapshot_provider
        self._forming_rev_provider = forming_rev_provider
        self._storage_unhealthy_provider = storage_unhealthy_provider
        self._journal_fence_state_provider = journal_fence_state_provider
        self._workspaces: dict[str, WorkspaceState] = {}
        self._workspace_locks: dict[str, asyncio.Lock] = {}
        self._validated_digests: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._previewed_specs: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self._mtf_closed_bar_cache: OrderedDict[
            tuple[Any, ...],
            tuple[
                tuple[OHLCVBar, ...],
                bool,
                int,
                bool,
                tuple[OHLCVBar, ...],
                int | None,
                ScopedStamp | None,
            ],
        ] = OrderedDict()
        self._bt7h_eval_inputs_cache: OrderedDict[
            tuple[Any, ...],
            tuple[tuple[OHLCVBar, ...], BT7HState | None, bool, int | None, ScopedStamp | None],
        ] = OrderedDict()
        self._bt7h_eval_inflight: dict[tuple[Any, ...], _InflightBt7hEntry] = {}
        self._mtf_table_inflight: dict[tuple[Any, ...], _InflightMtfTableEntry] = {}
        self._forming_indicators_inflight: dict[tuple[Any, ...], _InflightMtfTableEntry] = {}

    def _now_utc(self) -> int:
        return int(self._clock())

    def _require_enabled(self) -> None:
        if not self._settings.agent_enabled:
            raise AgentDisabledError("Chart Agent is disabled (AGENT_ENABLED=false)")

    def _require_healthy_storage(self) -> None:
        if (
            self._storage_unhealthy_provider is not None
            and self._storage_unhealthy_provider()
        ):
            raise DataQualityError(
                "Indicator evaluation refused: storage is unhealthy after failed "
                "durable quarantine write (R04 fail-closed)"
            )

    def _get_journal_fence_state(self, contract_id: str, live_mode: bool) -> tuple[int, bool]:
        if self._journal_fence_state_provider is None:
            return (0, False)
        return self._journal_fence_state_provider(contract_id, live_mode)

    async def _require_no_startup_pending_fences(
        self,
        contract_id: str | None,
        live_mode: bool,
    ) -> int:
        if not contract_id:
            return (
                self._get_journal_fence_state("", live_mode)[0]
                if self._journal_fence_state_provider is not None
                else 0
            )
        for _attempt in range(2):
            epoch_0, has_intent_0 = self._get_journal_fence_state(contract_id, live_mode)
            if has_intent_0:
                raise DataQualityError(
                    f"Indicator evaluation refused: close-intent journal active "
                    f"for {contract_id} (live_mode={bool(live_mode)}) (R04 fail-closed)"
                )
            if (
                self._sqlite_store is not None
                and await self._sqlite_store.has_startup_pending_fences(
                    live_mode=bool(live_mode),
                    contract_id=contract_id,
                )
            ):
                raise DataQualityError(
                    f"Indicator evaluation refused: dirty-startup pending verification fence "
                    f"active for {contract_id} (live_mode={bool(live_mode)}) (R04 fail-closed)"
                )
            epoch_1, has_intent_1 = self._get_journal_fence_state(contract_id, live_mode)
            if has_intent_1:
                raise DataQualityError(
                    f"Indicator evaluation refused: close-intent journal active "
                    f"for {contract_id} (live_mode={bool(live_mode)}) (R04 fail-closed)"
                )
            if epoch_1 == epoch_0:
                return epoch_1
        raise DataQualityError(
            f"Indicator evaluation refused: journal fence epoch unstable "
            f"for {contract_id} (live_mode={bool(live_mode)}) (R04 fail-closed)"
        )

    async def _verify_publication_fence(
        self,
        contract_id: str | None,
        live_mode: bool,
        producer_epoch: int,
    ) -> None:
        self._require_healthy_storage()
        if not contract_id:
            return
        epoch_pub, has_intent_pub = self._get_journal_fence_state(contract_id, live_mode)
        if has_intent_pub or epoch_pub != producer_epoch:
            raise DataQualityError(
                f"Indicator publication refused: fence epoch drifted ({producer_epoch} -> "
                f"{epoch_pub}, has_intent={has_intent_pub}) for {contract_id} (R04 fail-closed)"
            )
        if (
            self._sqlite_store is not None
            and await self._sqlite_store.has_startup_pending_fences(
                live_mode=bool(live_mode),
                contract_id=contract_id,
            )
        ):
            raise DataQualityError(
                f"Indicator publication refused: dirty-startup pending verification fence "
                f"active for {contract_id} (live_mode={bool(live_mode)}) (R04 fail-closed)"
            )
        self._require_healthy_storage()
        epoch_pub2, has_intent_pub2 = self._get_journal_fence_state(contract_id, live_mode)
        if has_intent_pub2 or epoch_pub2 != producer_epoch:
            raise DataQualityError(
                f"Indicator publication refused: fence epoch drifted ({producer_epoch} -> "
                f"{epoch_pub2}, has_intent={has_intent_pub2}) for {contract_id} (R04 fail-closed)"
            )

    def _workspace_lock(self, workspace_id: str) -> asyncio.Lock:
        lock = self._workspace_locks.get(workspace_id)
        if lock is None:
            lock = asyncio.Lock()
            self._workspace_locks[workspace_id] = lock
        return lock

    async def _ensure_workspace(self, workspace_id: str) -> WorkspaceState:
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        existing = self._workspaces.get(norm_ws)
        if existing is not None:
            return existing

        raw_panes: list[dict[str, Any]]
        if self._sqlite_store is not None:
            layout = await self._sqlite_store.ensure_default_layout()
            raw_panes = list(layout.panes)
        else:
            raw_panes = [dict(p) for p in DEFAULT_LAYOUT_PANES]

        panes: dict[str, PaneState] = {}
        for idx, item in enumerate(raw_panes, start=1):
            pid = _validate_identifier(
                str(item.get("pane_id") or f"pane-{idx}"),
                _PANE_ID_RE,
                "pane_id",
            )
            root = get_instrument_spec(str(item["root_symbol"])).root_symbol
            tf = normalize_timeframe(str(item.get("timeframe") or "5m"))
            live_mode = bool(item.get("live_mode", False))
            playback_mode_raw = str(item.get("playback_mode") or "live").strip().lower()
            playback_mode: Literal["live", "replay"] = (
                "replay" if playback_mode_raw == "replay" else "live"
            )
            panes[pid] = PaneState(
                pane_id=pid,
                root_symbol=root,
                contract_id=_normalize_contract_id(item.get("contract_id"), root),
                timeframe=tf,
                live_mode=live_mode,
                playback_mode=playback_mode,
                visible_time_range=None,
                replay_cursor_time=None,
                selected_object_ids=[],
            )
        if not panes:
            panes["pane-1"] = PaneState(pane_id="pane-1", root_symbol="MES")
        first_pane = next(iter(panes.keys()))
        ws = WorkspaceState(
            workspace_id=norm_ws,
            active_pane_id=first_pane,
            panes=panes,
            context_revision=1,
            updated_at_utc=self._now_utc(),
        )
        persisted_indicators = await self._sqlite_store.list_agent_indicators(norm_ws)
        for row in persisted_indicators:
            try:
                tier_val: Literal["rule_spec", "custom_code"] = (
                    "custom_code" if row.get("tier") == "custom_code" else "rule_spec"
                )
                restored_rule: RuleSpec | None = None
                if tier_val == "rule_spec" and row.get("rule_spec") is not None:
                    restored_rule = RuleSpec.model_validate(row["rule_spec"])
                scope_raw = row.get("scope") or []
                restored_scope: tuple[str, str | None, str, bool] | tuple[str, str | None, bool]
                if isinstance(scope_raw, list) and len(scope_raw) == 4:
                    restored_scope = (
                        str(scope_raw[0]),
                        str(scope_raw[1]) if scope_raw[1] is not None else None,
                        str(scope_raw[2]),
                        bool(scope_raw[3]),
                    )
                elif isinstance(scope_raw, list) and len(scope_raw) == 3:
                    restored_scope = (
                        str(scope_raw[0]),
                        str(scope_raw[1]) if scope_raw[1] is not None else None,
                        bool(scope_raw[2]),
                    )
                else:
                    p_state = ws.panes.get(str(row["pane_id"]))
                    restored_scope = (
                        p_state.scope_key() if p_state is not None else ("MES", None, "5m", False)
                    )
                timing_val: Literal["on_bar_close", "intrabar"] = (
                    "intrabar"
                    if row.get("confirmation_timing") == "intrabar"
                    else "on_bar_close"
                )
                rec = ActiveIndicatorRecord(
                    indicator_id=str(row["indicator_id"]),
                    name=str(row["name"]),
                    tier=tier_val,
                    spec_digest=str(row["spec_digest"]),
                    confirmation_timing=timing_val,
                    repaint_allowed=bool(row.get("repaint_allowed", False)),
                    rule_spec=restored_rule,
                    code=row.get("code"),
                    params=dict(row.get("params") or {}),
                    cached_outputs=(
                        dict(
                            row.get("cached_outputs")
                            or {"lines": [], "markers": [], "boxes": []}
                        )
                        if tier_val == "custom_code"
                        else {"lines": [], "markers": [], "boxes": []}
                    ),
                    applied_at_utc=int(row["applied_at_utc"]),
                    scope_key=restored_scope,
                    resolved_contract_id=row.get("resolved_contract_id"),
                    evaluated_timeframe=None,
                    evaluated_replay_cursor_time=None,
                )
                ws.active_indicators.setdefault(str(row["pane_id"]), {})[
                    rec.indicator_id
                ] = rec
            except Exception as exc:
                logger.warning(
                    "Skipping invalid persisted agent indicator %s: %s",
                    row.get("indicator_id"),
                    exc,
                )
        self._workspaces[norm_ws] = ws
        return ws

    def _resolve_target_pane(
        self,
        ws: WorkspaceState,
        *,
        pane_id: str | None = None,
        root_symbol: str | None = None,
        symbol: str | None = None,
        contract_id: str | None = None,
        replay_cursor_time: int | None = None,
    ) -> tuple[PaneState, str | None, int | None]:
        target_id = (
            _validate_identifier(pane_id, _PANE_ID_RE, "pane_id")
            if pane_id is not None
            else ws.active_pane_id
        )
        pane = ws.panes.get(target_id)
        if pane is None:
            raise PaneNotFoundError(
                f"Pane {target_id!r} not found in workspace {ws.workspace_id!r}"
            )

        supplied_symbol = symbol if symbol is not None else root_symbol
        if supplied_symbol is not None and supplied_symbol.strip():
            norm_sym = get_instrument_spec(supplied_symbol).root_symbol
            if norm_sym != pane.root_symbol:
                raise ValueError(
                    f"Symbol mismatch for pane {pane.pane_id!r}: pane is configured for "
                    f"{pane.root_symbol!r}, got {norm_sym!r}"
                )

        eff_contract = pane.contract_id
        if contract_id is not None and contract_id.strip():
            norm_cid = _normalize_contract_id(contract_id, pane.root_symbol)
            if pane.contract_id is not None and norm_cid != pane.contract_id:
                raise ValueError(
                    f"contract_id mismatch for pane {pane.pane_id!r}: pane is configured for "
                    f"{pane.contract_id!r}, got {norm_cid!r}"
                )
            eff_contract = norm_cid

        caller_cursor: int | None = None
        if replay_cursor_time is not None:
            caller_cursor = validate_query_timestamp(replay_cursor_time, "replay_cursor_time")

        if pane.playback_mode == "replay":
            if pane.replay_cursor_time is None:
                raise ValueError(
                    f"Pane {pane.pane_id!r} is in replay mode without replay_cursor_time"
                )
            eff_cursor: int | None = (
                pane.replay_cursor_time
                if caller_cursor is None
                else min(pane.replay_cursor_time, caller_cursor)
            )
        else:
            eff_cursor = caller_cursor

        return pane, eff_contract, eff_cursor

    def _record_validated_digest(self, entry: dict[str, Any]) -> None:
        digest = entry["spec_digest"]
        if digest in self._validated_digests:
            self._validated_digests.move_to_end(digest)
        self._validated_digests[digest] = entry
        while len(self._validated_digests) > _MAX_GATE_REGISTRY:
            self._validated_digests.popitem(last=False)

    def _record_previewed_spec(
        self,
        pane_scope_key: str,
        spec_digest: str,
        entry: dict[str, Any],
    ) -> None:
        key = (pane_scope_key, spec_digest)
        if key in self._previewed_specs:
            self._previewed_specs.move_to_end(key)
        self._previewed_specs[key] = entry
        while len(self._previewed_specs) > _MAX_GATE_REGISTRY:
            self._previewed_specs.popitem(last=False)

    @staticmethod
    def _pane_scope_key(workspace_id: str, pane: PaneState, contract_id: str | None) -> str:
        return (
            f"{workspace_id}:{pane.pane_id}:{pane.root_symbol}:"
            f"{contract_id or ''}:{pane.timeframe}:{int(pane.live_mode)}"
        )

    @staticmethod
    def _indicator_scope_matches(rec_scope: tuple[Any, ...], pane: PaneState) -> bool:
        if len(rec_scope) == 4:
            rec_root, rec_cid, _rec_tf, rec_live = rec_scope
        elif len(rec_scope) == 3:
            rec_root, rec_cid, rec_live = rec_scope
        else:
            return False
        if rec_root != pane.root_symbol or bool(rec_live) != bool(pane.live_mode):
            return False
        return pane.contract_id is None or rec_cid == pane.contract_id

    async def _load_pane_bars(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        timeframe: str,
        start_time: int | None,
        end_time: int | None,
        include_partial: bool,
        limit: int,
        resample_from: str | None,
        effective_cursor: int | None,
        causal_closed_bounds: bool = False,
    ) -> tuple[list[OHLCVBar], dict[str, Any]]:
        norm_tf = normalize_timeframe(timeframe)
        eff_resample_from = resample_from
        if not eff_resample_from and norm_tf not in TOPSTEP_UNITS:
            eff_resample_from = resolve_resample_source(norm_tf)
        source_tf = normalize_timeframe(eff_resample_from) if eff_resample_from else norm_tf
        is_resampled = bool(eff_resample_from and source_tf != norm_tf)
        if is_resampled:
            validate_resample_path(source_tf, norm_tf)

        eff_end = end_time
        if effective_cursor is not None:
            eff_end = effective_cursor if eff_end is None else min(eff_end, effective_cursor)
            if start_time is not None and start_time > effective_cursor:
                empty_quality = {
                    "is_complete": False,
                    "truncated": False,
                    "provider_gap": False,
                    "quarantined_count": 0,
                    "has_corrupted_coverage": False,
                }
                return [], empty_quality

        if start_time is not None and eff_end is not None and start_time > eff_end:
            empty_quality = {
                "is_complete": False,
                "truncated": False,
                "provider_gap": False,
                "quarantined_count": 0,
                "has_corrupted_coverage": False,
            }
            return [], empty_quality

        source_key = StorageDatasetKey("topstepx", live_mode, contract_id, source_tf)
        target_key = StorageDatasetKey("topstepx", live_mode, contract_id, norm_tf)
        m1_used_for_straddle = False
        straddling_open_ts: int | None = None

        if not is_resampled:
            if effective_cursor is not None and norm_tf != "1m":
                straddling_open = bucket_open_utc(effective_cursor, norm_tf)
                _, straddling_end = bucket_bounds(
                    straddling_open,
                    norm_tf,
                    root_symbol=root_symbol,
                )
                m1_key = StorageDatasetKey("topstepx", live_mode, contract_id, "1m")
                m1_straddling = await self._parquet_store.read_bars(
                    m1_key,
                    start_ts=straddling_open,
                    end_ts=effective_cursor,
                    include_provisional=include_partial,
                    limit=None,
                )
                if causal_closed_bounds and m1_straddling:
                    m1_straddling = [
                        b
                        for b in m1_straddling
                        if b.is_closed
                        and bucket_bounds(b.time, "1m", root_symbol=root_symbol)[1]
                        <= effective_cursor
                    ]
                if m1_straddling:
                    m1_used_for_straddle = True
                    straddling_open_ts = straddling_open
                    pre_bars: list[OHLCVBar] = []
                    if straddling_open > 0 and (
                        start_time is None or start_time < straddling_open
                    ):
                        pre_end = (
                            min(eff_end, straddling_open - 1)
                            if eff_end is not None
                            else straddling_open - 1
                        )
                        if start_time is None or start_time <= pre_end:
                            pre_bars = await self._parquet_store.read_bars(
                                target_key,
                                start_ts=start_time,
                                end_ts=pre_end,
                                include_provisional=include_partial,
                                limit=limit,
                            )
                    reconstructed = await run_in_arbiter(
                        _resample_source_bars,
                        m1_straddling,
                        source_tf="1m",
                        target_tf=norm_tf,
                        root_symbol=root_symbol,
                        include_provisional=include_partial,
                        effective_cursor=effective_cursor,
                        causal_closed_bounds=causal_closed_bounds,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P1,
                    )
                    filtered_straddle: list[OHLCVBar] = []
                    for bar in reconstructed:
                        if bar.time > effective_cursor:
                            continue
                        if eff_end is not None and bar.time > eff_end:
                            continue
                        if start_time is not None:
                            _, b_end = bucket_bounds(bar.time, norm_tf, root_symbol=root_symbol)
                            if b_end <= start_time:
                                continue
                        filtered_straddle.append(bar)
                    combined = {b.time: b for b in pre_bars}
                    for b in filtered_straddle:
                        combined[b.time] = b
                    sorted_bars = [combined[t] for t in sorted(combined)]
                    bars = sorted_bars[-limit:] if limit > 0 else []
                else:
                    bars = await self._parquet_store.read_bars(
                        target_key,
                        start_ts=start_time,
                        end_ts=eff_end,
                        include_provisional=include_partial,
                        limit=limit,
                    )
                    if straddling_open < effective_cursor < straddling_end:
                        bars = [b for b in bars if b.time != straddling_open]
            else:
                bars = await self._parquet_store.read_bars(
                    target_key,
                    start_ts=start_time,
                    end_ts=eff_end,
                    include_provisional=include_partial,
                    limit=limit,
                )
                if causal_closed_bounds and effective_cursor is not None:
                    bars = [
                        b
                        for b in bars
                        if not (
                            b.time
                            < effective_cursor
                            < bucket_bounds(b.time, norm_tf, root_symbol=root_symbol)[1]
                        )
                    ]
        elif effective_cursor is not None:
            aligned_start = bucket_open_utc(start_time, norm_tf) if start_time is not None else None
            src_sec = max(1, timeframe_seconds(source_tf))
            dst_sec = max(1, timeframe_seconds(norm_tf))
            source_per_target = max(1, (dst_sec + src_sec - 1) // src_sec)
            source_limit = max(
                limit,
                min(
                    self._settings.agent_sandbox_max_bars,
                    limit * source_per_target + source_per_target,
                ),
            )
            raw_source = await self._parquet_store.read_bars(
                source_key,
                start_ts=aligned_start,
                end_ts=effective_cursor,
                include_provisional=include_partial,
                limit=source_limit,
            )
            if len(raw_source) == source_limit and start_time is None and raw_source:
                first_open = bucket_open_utc(raw_source[0].time, norm_tf)
                if raw_source[0].time > first_open:
                    raw_source = [
                        b for b in raw_source if bucket_open_utc(b.time, norm_tf) != first_open
                    ]
            if causal_closed_bounds and raw_source:
                raw_source = [
                    b
                    for b in raw_source
                    if b.is_closed
                    and bucket_bounds(b.time, source_tf, root_symbol=root_symbol)[1]
                    <= effective_cursor
                ]
            resampled = await run_in_arbiter(
                _resample_source_bars,
                raw_source,
                source_tf=source_tf,
                target_tf=norm_tf,
                root_symbol=root_symbol,
                include_provisional=include_partial,
                effective_cursor=effective_cursor,
                causal_closed_bounds=causal_closed_bounds,
                arbiter=self._arbiter,
                op_default_class=PriorityClass.P1,
            )
            filtered: list[OHLCVBar] = []
            for bar in resampled:
                if bar.time > effective_cursor:
                    continue
                if start_time is not None:
                    _, b_end = bucket_bounds(bar.time, norm_tf, root_symbol=root_symbol)
                    if b_end <= start_time:
                        continue
                if eff_end is not None and bar.time > eff_end:
                    continue
                filtered.append(bar)
            bars = filtered[-limit:] if limit > 0 else []
        else:
            res = await self._parquet_store.resample_with_issues(
                source_key,
                norm_tf,
                start_ts=start_time,
                end_ts=eff_end,
                include_provisional=include_partial,
                root_symbol=root_symbol,
                limit=limit,
            )
            bars = res.bars

        if effective_cursor is not None:
            bars = [b for b in bars if b.time <= effective_cursor]

        q_start = start_time if start_time is not None else (bars[0].time if bars else None)
        q_end = eff_end if eff_end is not None else (bars[-1].time if bars else None)
        quality = await self._compute_quality_metadata(
            key=source_key if is_resampled else target_key,
            start_ts=q_start,
            end_ts=q_end,
        )
        if m1_used_for_straddle and straddling_open_ts is not None and effective_cursor is not None:
            m1_key = StorageDatasetKey("topstepx", live_mode, contract_id, "1m")
            m1_quality = await self._compute_quality_metadata(
                key=m1_key,
                start_ts=straddling_open_ts,
                end_ts=effective_cursor,
            )
            quality = {
                "is_complete": bool(quality["is_complete"] and m1_quality["is_complete"]),
                "truncated": bool(quality["truncated"] or m1_quality["truncated"]),
                "provider_gap": bool(quality["provider_gap"] or m1_quality["provider_gap"]),
                "quarantined_count": int(quality["quarantined_count"])
                + int(m1_quality["quarantined_count"]),
                "has_corrupted_coverage": bool(
                    quality["has_corrupted_coverage"] or m1_quality["has_corrupted_coverage"]
                ),
            }
        return bars, quality

    @staticmethod
    def _collect_overlapping_coverage(
        intervals: Sequence[CoverageInterval],
        pending_fences: Sequence[Any],
        *,
        start_ts: int | None,
        end_ts: int | None,
        half_open: bool,
    ) -> tuple[list[CoverageInterval], list[Any]]:
        if start_ts is not None and end_ts is not None:
            if half_open:
                overlapping = [
                    iv for iv in intervals if iv.start_ts < end_ts and iv.end_ts > start_ts
                ]
                overlapping_fences = [
                    pf
                    for pf in pending_fences
                    if pf.reason in ("unknown_floor", "unreadable_journal")
                    or (pf.start_ts < end_ts and pf.end_ts > start_ts)
                ]
            else:
                overlapping = [
                    iv for iv in intervals if iv.start_ts <= end_ts and iv.end_ts >= start_ts
                ]
                overlapping_fences = [
                    pf
                    for pf in pending_fences
                    if pf.reason in ("unknown_floor", "unreadable_journal")
                    or (pf.start_ts <= end_ts and pf.end_ts >= start_ts)
                ]
            return overlapping, overlapping_fences
        return list(intervals), list(pending_fences)

    @staticmethod
    def _intervals_have_corruption(
        overlapping: Sequence[CoverageInterval],
        overlapping_fences: Sequence[Any],
    ) -> bool:
        return bool(overlapping_fences) or any(
            iv.status == "CORRUPTED" or iv.quarantined_count > 0 for iv in overlapping
        )

    async def _compute_quality_metadata(
        self,
        *,
        key: StorageDatasetKey,
        start_ts: int | None,
        end_ts: int | None,
        half_open: bool = False,
        include_next_corrupted_start: bool = False,
        closed_end_ts: int | None = None,
    ) -> dict[str, Any]:
        if self._sqlite_store is None:
            result: dict[str, Any] = {
                "is_complete": False,
                "truncated": False,
                "provider_gap": False,
                "quarantined_count": 0,
                "has_corrupted_coverage": False,
            }
            if include_next_corrupted_start:
                result["next_corrupted_start_ts"] = None
            if closed_end_ts is not None:
                result["closed_has_corrupted"] = False
            return result
        intervals: list[CoverageInterval] = await self._sqlite_store.get_coverage_intervals(key)
        pending_fences = await self._sqlite_store.get_startup_pending_fences(key=key)
        overlapping, overlapping_fences = self._collect_overlapping_coverage(
            intervals,
            pending_fences,
            start_ts=start_ts,
            end_ts=end_ts,
            half_open=half_open,
        )
        next_corrupted_start_ts: int | None = None
        if include_next_corrupted_start and end_ts is not None:
            future_starts = [
                iv.start_ts
                for iv in intervals
                if (iv.status == "CORRUPTED" or iv.quarantined_count > 0)
                and (iv.start_ts >= end_ts if half_open else iv.start_ts > end_ts)
                and (start_ts is None or iv.end_ts > start_ts)
            ]
            future_starts.extend(
                pf.start_ts
                for pf in pending_fences
                if (pf.start_ts >= end_ts if half_open else pf.start_ts > end_ts)
                and (start_ts is None or pf.end_ts > start_ts)
            )
            if future_starts:
                next_corrupted_start_ts = min(future_starts)
        truncated = any(iv.truncated for iv in overlapping)
        provider_gap = any(iv.provider_gap for iv in overlapping)
        quarantined_count = sum(iv.quarantined_count for iv in overlapping)
        has_corrupted = self._intervals_have_corruption(overlapping, overlapping_fences)
        closed_has_corrupted: bool | None = None
        if closed_end_ts is not None:
            if end_ts is None or closed_end_ts < end_ts:
                closed_ov, closed_fences = self._collect_overlapping_coverage(
                    intervals,
                    pending_fences,
                    start_ts=start_ts,
                    end_ts=closed_end_ts,
                    half_open=half_open,
                )
                closed_has_corrupted = self._intervals_have_corruption(closed_ov, closed_fences)
            else:
                closed_has_corrupted = has_corrupted
        all_clean = (
            not overlapping_fences
            and bool(overlapping)
            and all(
                iv.status == "COMPLETE"
                and not iv.truncated
                and not iv.provider_gap
                and iv.quarantined_count == 0
                for iv in overlapping
            )
        )
        if start_ts is None or end_ts is None or not all_clean:
            is_complete = False
        elif start_ts == end_ts:
            is_complete = (
                False
                if half_open
                else any(
                    iv.status == "COMPLETE" and iv.start_ts <= start_ts <= iv.end_ts
                    for iv in overlapping
                )
            )
        else:
            is_complete = await self._sqlite_store.is_interval_complete(key, start_ts, end_ts)
        result = {
            "is_complete": is_complete,
            "truncated": truncated,
            "provider_gap": provider_gap,
            "quarantined_count": quarantined_count,
            "has_corrupted_coverage": has_corrupted,
        }
        if include_next_corrupted_start:
            result["next_corrupted_start_ts"] = next_corrupted_start_ts
        if closed_has_corrupted is not None:
            result["closed_has_corrupted"] = closed_has_corrupted
        return result

    async def _evaluate_indicator_records(
        self,
        records: Sequence[ActiveIndicatorRecord],
        pane_snapshot: Mapping[str, Any],
        *,
        effective_cursor: int | None,
        show_closed_bt7h: bool | None = None,
        include_mtf_table: bool = True,
        forming_snapshot: Mapping[str, OHLCVBar] | None = None,
        pre_storage_stamp: ScopedStamp | None = None,
        now_utc: int | None = None,
    ) -> tuple[list[dict[str, Any]], dict[str, tuple[dict[str, Any], str, int | None]]]:
        self._require_healthy_storage()
        if not records:
            return [], {}
        pane_id = str(pane_snapshot["pane_id"])
        root_symbol = str(pane_snapshot["root_symbol"])
        pane_timeframe = str(pane_snapshot["timeframe"])
        pane_contract_id = (
            str(pane_snapshot["contract_id"])
            if pane_snapshot.get("contract_id") is not None
            else None
        )
        pane_live_mode = bool(pane_snapshot["live_mode"])
        pane_scope_probe = PaneState(
            pane_id=pane_id,
            root_symbol=root_symbol,
            contract_id=pane_contract_id,
            timeframe=pane_timeframe,
            live_mode=pane_live_mode,
        )
        result: list[dict[str, Any]] = []
        custom_cache_updates: dict[str, tuple[dict[str, Any], str, int | None]] = {}
        bars_cache: dict[tuple[str, Literal["on_bar_close", "intrabar"]], list[OHLCVBar]] = {}
        mtf_load_cache: dict[
            tuple[str, bool, str, int, int | None, bool, bool],
            TrendMagicMtfTimeframeInput,
        ] = {}
        bt7h_eval_cache: dict[str, tuple[list[OHLCVBar], BT7HState | None, bool]] = {}
        right_edge_cache: dict[
            tuple[str, Literal["on_bar_close", "intrabar"]],
            tuple[int | None, float | None],
        ] = {}
        inst = get_instrument_spec(root_symbol)
        replay_cutoff_utc = self._resolve_replay_cutoff_utc(
            effective_cursor,
            pane_timeframe=pane_timeframe,
            root_symbol=root_symbol,
        )

        if pane_contract_id is not None:
            await self._require_no_startup_pending_fences(pane_contract_id, pane_live_mode)
        for rec in records:
            if not self._indicator_scope_matches(rec.scope_key, pane_scope_probe):
                continue
            if pane_contract_id is None and rec.resolved_contract_id is not None:
                await self._require_no_startup_pending_fences(
                    rec.resolved_contract_id, pane_live_mode
                )
            outputs: dict[str, Any]
            eval_cursor: int | None = None
            if rec.tier == "rule_spec" and rec.rule_spec is not None:
                eff_cid = pane_contract_id or rec.resolved_contract_id
                if eff_cid is None:
                    outputs = {"lines": [], "markers": [], "boxes": []}
                elif isinstance(rec.rule_spec.detection_rule, Bt7hDetectionRule):
                    if eff_cid not in bt7h_eval_cache:
                        bt7h_eval_cache[eff_cid] = await self._prepare_bt7h_eval_inputs(
                            contract_id=eff_cid,
                            root_symbol=root_symbol,
                            live_mode=pane_live_mode,
                            effective_cursor=effective_cursor,
                            limit=None,
                            pre_storage_stamp=pre_storage_stamp,
                        )
                    edge_key = (eff_cid, rec.confirmation_timing)
                    if edge_key not in right_edge_cache:
                        right_edge_cache[edge_key] = await self._resolve_pane_right_edge_anchor(
                            pane_snapshot=pane_snapshot,
                            contract_id=eff_cid,
                            effective_cursor=effective_cursor,
                            confirmation_timing=rec.confirmation_timing,
                            resample_from=None,
                        )
                    tail_405m, initial_state, history_truncated = bt7h_eval_cache[eff_cid]
                    right_edge_ts, anchor_ref_price = right_edge_cache[edge_key]
                    right_edge = self._fallback_right_edge_time(
                        right_edge_ts,
                        tail_405m,
                        effective_cursor,
                        initial_state=initial_state,
                    )
                    eff_ref_price = (
                        anchor_ref_price
                        if anchor_ref_price is not None
                        else (float(tail_405m[-1].close) if tail_405m else None)
                    )
                    eval_rule_spec = rec.rule_spec
                    if show_closed_bt7h is not None:
                        eval_rule_spec = rec.rule_spec.model_copy(
                            update={
                                "detection_rule": rec.rule_spec.detection_rule.model_copy(
                                    update={"show_closed": bool(show_closed_bt7h)}
                                )
                            }
                        )
                    raw_eval = await run_in_arbiter(
                        evaluate_rule_spec,
                        eval_rule_spec,
                        tail_405m,
                        tick_size=inst.tick_size,
                        htf_bars=tail_405m,
                        right_edge_time_utc=right_edge,
                        reference_price=eff_ref_price,
                        provider="topstepx",
                        live_mode=pane_live_mode,
                        contract_id=eff_cid,
                        root_symbol=root_symbol,
                        initial_state=initial_state,
                        history_truncated=history_truncated,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P1,
                    )
                    outputs = _filter_outputs_at_cursor(raw_eval, effective_cursor)
                elif isinstance(rec.rule_spec.detection_rule, TrendMagicDetectionRule):
                    cache_key = (eff_cid, rec.confirmation_timing)
                    if cache_key not in bars_cache:
                        bars_cache[cache_key] = await self._load_causal_bars_for_indicator(
                            pane_snapshot=pane_snapshot,
                            contract_id=eff_cid,
                            effective_cursor=effective_cursor,
                            confirmation_timing=rec.confirmation_timing,
                            limit=None,
                            resample_from=None,
                        )
                    tm_rule = rec.rule_spec.detection_rule
                    mtf_inputs: dict[str, TrendMagicMtfTimeframeInput] | None = None
                    eval_now = now_utc if now_utc is not None else self._now_utc()
                    horizon_utc = (
                        replay_cutoff_utc if replay_cutoff_utc is not None else eval_now
                    )
                    if tm_rule.show_mtf_table and include_mtf_table:
                        mtf_inputs = await self._load_trend_magic_mtf_inputs(
                            rule=tm_rule,
                            contract_id=eff_cid,
                            root_symbol=root_symbol,
                            live_mode=pane_live_mode,
                            replay_cutoff_utc=replay_cutoff_utc,
                            confirmation_timing=rec.confirmation_timing,
                            cache=mtf_load_cache,
                            forming_snapshot=forming_snapshot,
                            now_utc=eval_now,
                        )
                    raw_eval = await run_in_arbiter(
                        evaluate_rule_spec,
                        rec.rule_spec,
                        bars_cache[cache_key],
                        tick_size=inst.tick_size,
                        live_mode=pane_live_mode,
                        contract_id=eff_cid,
                        root_symbol=root_symbol,
                        mtf_inputs=mtf_inputs,
                        indicator_id=rec.indicator_id,
                        pane_timeframe=pane_timeframe,
                        playback_mode="replay" if effective_cursor is not None else "live",
                        replay_cursor_time=effective_cursor,
                        replay_cutoff_utc=replay_cutoff_utc,
                        as_of_time=horizon_utc,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P1,
                    )
                    outputs = _filter_outputs_at_cursor(
                        raw_eval,
                        effective_cursor,
                        pane=pane_snapshot,
                        contract_id=eff_cid,
                        expected_cutoff_utc=replay_cutoff_utc,
                    )
                else:
                    cache_key = (eff_cid, rec.confirmation_timing)
                    if cache_key not in bars_cache:
                        bars_cache[cache_key] = await self._load_causal_bars_for_indicator(
                            pane_snapshot=pane_snapshot,
                            contract_id=eff_cid,
                            effective_cursor=effective_cursor,
                            confirmation_timing=rec.confirmation_timing,
                            limit=None,
                            resample_from=None,
                        )
                    raw_eval = await run_in_arbiter(
                        evaluate_rule_spec,
                        rec.rule_spec,
                        bars_cache[cache_key],
                        tick_size=inst.tick_size,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P1,
                    )
                    outputs = _filter_outputs_at_cursor(raw_eval, effective_cursor)
            elif rec.tier == "custom_code":
                cache_matches_pane = (
                    rec.evaluated_timeframe == pane_timeframe
                    and rec.evaluated_replay_cursor_time == effective_cursor
                )
                if rec.code is not None and not cache_matches_pane:
                    eff_cid = pane_contract_id or rec.resolved_contract_id
                    if eff_cid is None:
                        outputs = {"lines": [], "markers": [], "boxes": []}
                        eval_cursor = None
                    else:
                        try:
                            bars = await self._load_causal_bars_for_indicator(
                                pane_snapshot=pane_snapshot,
                                contract_id=eff_cid,
                                effective_cursor=effective_cursor,
                                confirmation_timing=rec.confirmation_timing,
                                limit=None,
                                resample_from=None,
                            )
                            raw_eval = await self._sandbox_runner.run_custom_indicator(
                                rec.code,
                                bars,
                                rec.params,
                                inst,
                                max_allowed_time=effective_cursor,
                            )
                            outputs = _filter_outputs_at_cursor(raw_eval, effective_cursor)
                            custom_cache_updates[rec.indicator_id] = (
                                dict(outputs),
                                pane_timeframe,
                                effective_cursor,
                            )
                            eval_cursor = effective_cursor
                        except (asyncio.CancelledError, ExecutorOverloadError):
                            raise
                        except Exception as exc:
                            logger.warning(
                                "Failed to re-evaluate custom_code indicator %s on %s: %s",
                                rec.indicator_id,
                                pane_timeframe,
                                exc,
                            )
                            outputs = {"lines": [], "markers": [], "boxes": []}
                            eval_cursor = None
                elif rec.code is None and (
                    (
                        rec.evaluated_timeframe
                        or (rec.scope_key[2] if len(rec.scope_key) == 4 else None)
                    )
                    != pane_timeframe
                    or (
                        effective_cursor is not None
                        and rec.evaluated_replay_cursor_time != effective_cursor
                    )
                ):
                    outputs = {"lines": [], "markers": [], "boxes": []}
                    eval_cursor = None
                else:
                    outputs = _filter_outputs_at_cursor(rec.cached_outputs, effective_cursor)
                    eval_cursor = rec.evaluated_replay_cursor_time
            else:
                outputs = _filter_outputs_at_cursor(rec.cached_outputs, effective_cursor)

            entry: dict[str, Any] = {
                "indicator_id": rec.indicator_id,
                "name": rec.name,
                "tier": rec.tier,
                "detection_kind": (
                    rec.rule_spec.detection_rule.kind if rec.rule_spec is not None else None
                ),
                "spec_digest": rec.spec_digest,
                "confirmation_timing": rec.confirmation_timing,
                "repaint_allowed": rec.repaint_allowed,
                "applied_at_utc": rec.applied_at_utc,
                "outputs": outputs,
            }
            if rec.tier == "custom_code":
                entry["computed_replay_cursor_time"] = eval_cursor
            if rec.rule_spec is not None and isinstance(
                rec.rule_spec.detection_rule, TrendMagicDetectionRule
            ):
                entry["mtf_table_spec"] = _build_mtf_table_spec(rec.rule_spec.detection_rule)
            result.append(entry)
        return result, custom_cache_updates

    async def _evaluate_active_indicators_for_pane(
        self,
        ws: WorkspaceState,
        pane: PaneState,
        *,
        effective_cursor: int | None,
        show_closed_bt7h: bool | None = None,
        include_mtf_table: bool = True,
    ) -> list[dict[str, Any]]:
        self._require_healthy_storage()
        pane_records = ws.active_indicators.get(pane.pane_id, {})
        if not pane_records:
            return []
        result, custom_cache_updates = await self._evaluate_indicator_records(
            list(pane_records.values()),
            pane.to_dict(),
            effective_cursor=effective_cursor,
            show_closed_bt7h=show_closed_bt7h,
            include_mtf_table=include_mtf_table,
        )
        for ind_id, (cached_out, eval_tf, eval_cur) in custom_cache_updates.items():
            rec = pane_records.get(ind_id)
            if rec is not None:
                rec.cached_outputs = cached_out
                rec.evaluated_timeframe = eval_tf
                rec.evaluated_replay_cursor_time = eval_cur
        return result

    def _serialize_workspace_snapshot(self, ws: WorkspaceState) -> dict[str, Any]:
        active = ws.panes[ws.active_pane_id]
        return {
            "workspace_id": ws.workspace_id,
            "context_revision": ws.context_revision,
            "active_pane_id": ws.active_pane_id,
            "active_pane": active.to_dict(),
            "panes": [pane.to_dict() for pane in ws.panes.values()],
            "updated_at_utc": ws.updated_at_utc,
        }

    async def update_context(
        self,
        *,
        workspace_id: str = "default",
        active_pane_id: str | None = None,
        panes: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Validate and atomically update workspace/pane state and broadcast WS context update."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            staged_panes = dict(ws.panes)
            cleared_capture_pids: set[str] = set()
            cleared_indicator_scopes: dict[str, tuple[str, str | None, bool]] = {}

            if panes is not None:
                if len(panes) > 8:
                    raise ValueError("Workspace cannot exceed 8 panes")
                seen_update_pids: set[str] = set()
                for raw_pane in panes:
                    if not isinstance(raw_pane, Mapping):
                        raise ValueError("Each pane entry must be an object")
                    allowed_pane_keys = {
                        "pane_id",
                        "root_symbol",
                        "contract_id",
                        "timeframe",
                        "live_mode",
                        "playback_mode",
                        "visible_time_range",
                        "replay_cursor_time",
                        "selected_object_ids",
                    }
                    extra = set(raw_pane.keys()) - allowed_pane_keys
                    if extra:
                        raise ValueError(f"Unsupported pane fields: {sorted(extra)}")
                    raw_pid = raw_pane.get("pane_id")
                    if raw_pid is None:
                        raise ValueError("pane_id is required in pane updates")
                    pid = _validate_identifier(str(raw_pid), _PANE_ID_RE, "pane_id")
                    if pid in seen_update_pids:
                        raise ValueError(f"Duplicate pane_id {pid!r} in context update")
                    seen_update_pids.add(pid)
                    existing = staged_panes.get(pid)

                    root_sym = (
                        get_instrument_spec(str(raw_pane["root_symbol"])).root_symbol
                        if "root_symbol" in raw_pane and raw_pane["root_symbol"] is not None
                        else (existing.root_symbol if existing is not None else "MES")
                    )
                    if "contract_id" in raw_pane:
                        contract_id = _normalize_contract_id(raw_pane["contract_id"], root_sym)
                    elif existing is not None:
                        if "root_symbol" in raw_pane and existing.contract_id is not None:
                            try:
                                contract_id = _normalize_contract_id(existing.contract_id, root_sym)
                            except ValueError:
                                contract_id = None
                        else:
                            contract_id = existing.contract_id
                    else:
                        contract_id = None

                    timeframe = (
                        normalize_timeframe(str(raw_pane["timeframe"]))
                        if "timeframe" in raw_pane and raw_pane["timeframe"] is not None
                        else (existing.timeframe if existing is not None else "5m")
                    )
                    live_mode = (
                        _normalize_live_mode(raw_pane["live_mode"])
                        if "live_mode" in raw_pane
                        else (existing.live_mode if existing is not None else False)
                    )
                    raw_pb = (
                        raw_pane["playback_mode"]
                        if "playback_mode" in raw_pane
                        else (existing.playback_mode if existing is not None else "live")
                    )
                    if raw_pb not in {"live", "replay"}:
                        raise ValueError(
                            f"playback_mode must be 'live' or 'replay', got {raw_pb!r}"
                        )
                    playback_mode: Literal["live", "replay"] = raw_pb

                    if playback_mode == "replay":
                        raw_cursor = (
                            raw_pane["replay_cursor_time"]
                            if "replay_cursor_time" in raw_pane
                            else (existing.replay_cursor_time if existing is not None else None)
                        )
                        if raw_cursor is None:
                            raise ValueError(
                                "replay_cursor_time is required when playback_mode='replay'"
                            )
                        replay_cursor_time: int | None = validate_query_timestamp(
                            raw_cursor,
                            "replay_cursor_time",
                        )
                    else:
                        replay_cursor_time = None

                    visible_time_range = (
                        _normalize_visible_range(raw_pane["visible_time_range"])
                        if "visible_time_range" in raw_pane
                        else (existing.visible_time_range if existing is not None else None)
                    )
                    selected_object_ids = (
                        _normalize_selected_ids(raw_pane["selected_object_ids"])
                        if "selected_object_ids" in raw_pane
                        else (
                            list(existing.selected_object_ids) if existing is not None else []
                        )
                    )

                    updated_pane = PaneState(
                        pane_id=pid,
                        root_symbol=root_sym,
                        contract_id=contract_id,
                        timeframe=timeframe,
                        live_mode=live_mode,
                        playback_mode=playback_mode,
                        visible_time_range=visible_time_range,
                        replay_cursor_time=replay_cursor_time,
                        selected_object_ids=selected_object_ids,
                    )
                    if existing is not None and existing.scope_key() != updated_pane.scope_key():
                        cleared_capture_pids.add(pid)
                    if (
                        existing is not None
                        and existing.indicator_scope_key() != updated_pane.indicator_scope_key()
                    ):
                        cleared_indicator_scopes[pid] = updated_pane.indicator_scope_key()
                    staged_panes[pid] = updated_pane

            if len(staged_panes) > 8:
                raise ValueError("Workspace cannot exceed 8 panes")

            next_active = ws.active_pane_id
            if active_pane_id is not None:
                norm_active = _validate_identifier(active_pane_id, _PANE_ID_RE, "active_pane_id")
                if norm_active not in staged_panes:
                    raise PaneNotFoundError(
                        f"active_pane_id {norm_active!r} not found in workspace {ws.workspace_id!r}"
                    )
                next_active = norm_active

            # Commit staged changes atomically only after every validation succeeds.
            ws.panes = staged_panes
            ws.active_pane_id = next_active
            for pid in cleared_capture_pids:
                ws.captures.pop(pid, None)
            for pid in cleared_indicator_scopes:
                pane_inds = ws.active_indicators.get(pid)
                target_pane = ws.panes.get(pid)
                if pane_inds and target_pane is not None:
                    for ind_id in list(pane_inds.keys()):
                        rec = pane_inds[ind_id]
                        if self._indicator_scope_matches(rec.scope_key, target_pane):
                            continue
                        pane_inds.pop(ind_id, None)
                        await self._sqlite_store.delete_agent_indicator(
                            ws.workspace_id, pid, ind_id
                        )

            ws.context_revision += 1
            ws.updated_at_utc = self._now_utc()
            snapshot = self._serialize_workspace_snapshot(ws)

        if self._broadcaster is not None:
            self._broadcaster.publish_agent_context_update(snapshot)
        return snapshot

    async def get_chart_context(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
    ) -> dict[str, Any]:
        """Return active workspace/pane context, active indicators, and sandbox readiness."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, _, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            snapshot = self._serialize_workspace_snapshot(ws)
            indicators = await self._evaluate_active_indicators_for_pane(
                ws,
                pane,
                effective_cursor=eff_cursor,
                include_mtf_table=False,
            )
            capture_rec = ws.captures.get(pane.pane_id)
            has_valid_capture = bool(
                capture_rec is not None
                and (
                    capture_rec.root_symbol,
                    capture_rec.contract_id,
                    capture_rec.timeframe,
                    capture_rec.live_mode,
                )
                == pane.scope_key()
                and (
                    eff_cursor is None
                    or (
                        capture_rec.playback_mode == "replay"
                        and capture_rec.replay_cursor_time is not None
                        and capture_rec.replay_cursor_time <= eff_cursor
                    )
                )
            )
        runtime_status = await run_in_arbiter(
            self._sandbox_runner.probe_runtime,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )
        snapshot["target_pane"] = pane.to_dict()
        snapshot["active_indicators"] = indicators
        snapshot["has_capture"] = has_valid_capture
        snapshot["custom_code_enabled"] = self._settings.agent_custom_code_enabled
        snapshot["sandbox_available"] = runtime_status.available
        return snapshot

    async def get_bars(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        symbol: str | None = None,
        root_symbol: str | None = None,
        contract_id: str | None = None,
        timeframe: str | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
        include_partial: bool = False,
        resample_from: str | None = None,
        replay_cursor_time: int | None = None,
        include_mtf_table: bool = True,
    ) -> dict[str, Any]:
        """Read OHLCV bars for target pane clamped strictly to effective replay_cursor_time."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                root_symbol=root_symbol,
                symbol=symbol,
                contract_id=contract_id,
                replay_cursor_time=replay_cursor_time,
            )
            pane_snapshot = pane.to_dict()

        if eff_contract is None:
            raise ValueError(
                f"Pane {pane_snapshot['pane_id']!r} has no resolved contract_id; "
                "provide contract_id or configure it on the pane"
            )
        eff_tf = (
            normalize_timeframe(timeframe)
            if timeframe is not None
            else pane_snapshot["timeframe"]
        )
        if start_time is not None:
            validate_query_timestamp(start_time, "start_time")
        if end_time is not None:
            validate_query_timestamp(end_time, "end_time")

        eff_limit = _DEFAULT_BAR_LIMIT if limit is None else limit
        if isinstance(eff_limit, bool) or not isinstance(eff_limit, int) or eff_limit < 1:
            raise ValueError("limit must be a positive integer")
        if eff_limit > self._settings.agent_sandbox_max_bars:
            raise ValueError(
                f"limit ({eff_limit}) exceeds agent_sandbox_max_bars "
                f"({self._settings.agent_sandbox_max_bars})"
            )

        bars, quality = await self._load_pane_bars(
            contract_id=eff_contract,
            root_symbol=pane_snapshot["root_symbol"],
            live_mode=bool(pane_snapshot["live_mode"]),
            timeframe=eff_tf,
            start_time=start_time,
            end_time=end_time,
            include_partial=bool(include_partial),
            limit=eff_limit,
            resample_from=resample_from,
            effective_cursor=eff_cursor,
        )
        return {
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "root_symbol": pane_snapshot["root_symbol"],
            "contract_id": eff_contract,
            "timeframe": eff_tf,
            "live_mode": bool(pane_snapshot["live_mode"]),
            "playback_mode": pane_snapshot["playback_mode"],
            "replay_cursor_time": eff_cursor,
            "count": len(bars),
            "quality": quality,
            "bars": [_serialize_bar(bar) for bar in bars],
        }

    async def list_chart_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        symbol: str | None = None,
        root_symbol: str | None = None,
        contract_id: str | None = None,
        replay_cursor_time: int | None = None,
    ) -> dict[str, Any]:
        """List drawing objects in pane scope strictly filtered by replay_cursor_time (F08)."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                root_symbol=root_symbol,
                symbol=symbol,
                contract_id=contract_id,
                replay_cursor_time=replay_cursor_time,
            )
            pane_snapshot = pane.to_dict()

        scope = await self._command_service.list_scope_drawings(
            pane_snapshot["root_symbol"],
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
        )
        drawings = scope["drawings"]
        if eff_cursor is not None:
            drawings = [d for d in drawings if _is_object_visible_at_cursor(d, eff_cursor)]

        return {
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "symbol": scope["symbol"],
            "contract_id": scope["contract_id"],
            "scope_revision": scope["scope_revision"],
            "can_undo": scope["can_undo"],
            "can_redo": scope["can_redo"],
            "replay_cursor_time": eff_cursor,
            "drawings": drawings,
        }

    async def get_selected_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
    ) -> dict[str, Any]:
        """Return currently selected objects intersected with visible pane drawings."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            selected_order = list(pane.selected_object_ids)
            pane_snapshot = pane.to_dict()

        scope = await self._command_service.list_scope_drawings(
            pane_snapshot["root_symbol"],
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
        )
        visible_drawings = scope["drawings"]
        if eff_cursor is not None:
            visible_drawings = [
                d for d in visible_drawings if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        by_id = {d["id"]: d for d in visible_drawings}
        selected_objects = [by_id[oid] for oid in selected_order if oid in by_id]
        return {
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "symbol": scope["symbol"],
            "contract_id": scope["contract_id"],
            "scope_revision": scope["scope_revision"],
            "selected_object_ids": [obj["id"] for obj in selected_objects],
            "objects": selected_objects,
        }

    async def create_chart_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_revision: int,
        objects: Sequence[Mapping[str, Any]],
        idempotency_key: str | None = None,
        symbol: str | None = None,
        root_symbol: str | None = None,
        contract_id: str | None = None,
    ) -> dict[str, Any]:
        """Atomically create drawing objects via CommandService with OCC and replay guards."""
        self._require_enabled()
        if not objects or len(objects) > 500:
            raise ValueError("objects must contain 1..500 drawing payloads")
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                root_symbol=root_symbol,
                symbol=symbol,
                contract_id=contract_id,
            )
            pane_snapshot = pane.to_dict()

        ops: list[BatchOperation] = []
        for raw_obj in objects:
            if not isinstance(raw_obj, Mapping):
                raise ValueError("Each object entry must be a JSON object")
            obj_dict = dict(raw_obj)
            obj_dict["created_by"] = "agent"
            if eff_cursor is not None:
                _validate_mutation_payload_cursor(obj_dict, eff_cursor, require_anchors=True)
            ops.append(BatchOperation(action="create", drawing=obj_dict, created_by="agent"))

        cmd = DrawingCommandRequest(
            action="batch",
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
            created_by="agent",
            operations=ops,
        )
        res = await self._command_service.execute_command(pane_snapshot["root_symbol"], cmd)
        if eff_cursor is not None:
            res["drawings"] = [
                d for d in res["drawings"] if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        return res

    async def update_chart_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_revision: int,
        updates: Sequence[Mapping[str, Any]],
        idempotency_key: str | None = None,
        symbol: str | None = None,
        root_symbol: str | None = None,
        contract_id: str | None = None,
    ) -> dict[str, Any]:
        """Atomically update drawing objects via CommandService with OCC and replay guards."""
        self._require_enabled()
        if not updates or len(updates) > 500:
            raise ValueError("updates must contain 1..500 update entries")
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                root_symbol=root_symbol,
                symbol=symbol,
                contract_id=contract_id,
            )
            pane_snapshot = pane.to_dict()

        existing_by_id: dict[str, dict[str, Any]] = {}
        if eff_cursor is not None:
            scope = await self._command_service.list_scope_drawings(
                pane_snapshot["root_symbol"],
                contract_id=eff_contract,
                pane_id=pane_snapshot["pane_id"],
            )
            existing_by_id = {d["id"]: d for d in scope["drawings"]}

        ops: list[BatchOperation] = []
        for raw_entry in updates:
            if not isinstance(raw_entry, Mapping):
                raise ValueError("Each update entry must be a JSON object")
            entry = dict(raw_entry)
            drawing_id = entry.get("drawing_id") or entry.get("id")
            if "drawing" in entry and isinstance(entry["drawing"], Mapping):
                patch = dict(entry["drawing"])
            else:
                patch = {k: v for k, v in entry.items() if k != "drawing_id"}
            target_id = drawing_id or patch.get("id")
            if not isinstance(target_id, str) or not target_id.strip():
                raise ValueError("Each update requires drawing_id or id")
            clean_id = _validate_identifier(target_id, _OBJECT_ID_RE, "drawing_id")

            if eff_cursor is not None:
                existing_obj = existing_by_id.get(clean_id)
                if existing_obj is not None and not _is_object_visible_at_cursor(
                    existing_obj, eff_cursor
                ):
                    raise ValueError(
                        f"F08 replay violation: drawing {clean_id!r} lies beyond "
                        f"replay_cursor_time ({eff_cursor})"
                    )
                _validate_mutation_payload_cursor(patch, eff_cursor, require_anchors=False)

            ops.append(
                BatchOperation(
                    action="update",
                    drawing_id=clean_id,
                    drawing=patch,
                    created_by="agent",
                )
            )

        cmd = DrawingCommandRequest(
            action="batch",
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
            created_by="agent",
            operations=ops,
        )
        res = await self._command_service.execute_command(pane_snapshot["root_symbol"], cmd)
        if eff_cursor is not None:
            res["drawings"] = [
                d for d in res["drawings"] if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        return res

    async def delete_chart_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_revision: int,
        object_ids: Sequence[str],
        idempotency_key: str | None = None,
        symbol: str | None = None,
        root_symbol: str | None = None,
        contract_id: str | None = None,
    ) -> dict[str, Any]:
        """Atomically delete drawing objects via CommandService with OCC and replay guards."""
        self._require_enabled()
        if not object_ids or len(object_ids) > 500:
            raise ValueError("object_ids must contain 1..500 IDs")
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                root_symbol=root_symbol,
                symbol=symbol,
                contract_id=contract_id,
            )
            pane_snapshot = pane.to_dict()

        existing_by_id: dict[str, dict[str, Any]] = {}
        if eff_cursor is not None:
            scope = await self._command_service.list_scope_drawings(
                pane_snapshot["root_symbol"],
                contract_id=eff_contract,
                pane_id=pane_snapshot["pane_id"],
            )
            existing_by_id = {d["id"]: d for d in scope["drawings"]}

        ops: list[BatchOperation] = []
        seen_ids: set[str] = set()
        for raw_id in object_ids:
            clean_id = _validate_identifier(raw_id, _OBJECT_ID_RE, "object_ids[]")
            if clean_id in seen_ids:
                continue
            seen_ids.add(clean_id)
            if eff_cursor is not None:
                existing_obj = existing_by_id.get(clean_id)
                if existing_obj is not None and not _is_object_visible_at_cursor(
                    existing_obj, eff_cursor
                ):
                    raise ValueError(
                        f"F08 replay violation: drawing {clean_id!r} lies beyond "
                        f"replay_cursor_time ({eff_cursor})"
                    )
            ops.append(BatchOperation(action="delete", drawing_id=clean_id, created_by="agent"))

        cmd = DrawingCommandRequest(
            action="batch",
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
            created_by="agent",
            operations=ops,
        )
        res = await self._command_service.execute_command(pane_snapshot["root_symbol"], cmd)
        if eff_cursor is not None:
            res["drawings"] = [
                d for d in res["drawings"] if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        return res

    async def undo_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_revision: int,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Undo latest drawing command in target pane scope via CommandService."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_snapshot = pane.to_dict()

        res = await self._command_service.undo(
            pane_snapshot["root_symbol"],
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
            actor="agent",
        )
        if eff_cursor is not None:
            res["drawings"] = [
                d for d in res["drawings"] if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        return res

    async def redo_objects(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_revision: int,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Redo most recently undone drawing command in target pane scope via CommandService."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_snapshot = pane.to_dict()

        res = await self._command_service.redo(
            pane_snapshot["root_symbol"],
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=eff_contract,
            pane_id=pane_snapshot["pane_id"],
            actor="agent",
        )
        if eff_cursor is not None:
            res["drawings"] = [
                d for d in res["drawings"] if _is_object_visible_at_cursor(d, eff_cursor)
            ]
        return res

    async def store_chart_capture(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str,
        image_data_url: str,
        width: int,
        height: int,
        playback_mode: Literal["live", "replay"] | None = None,
        replay_cursor_time: int | None = None,
        visible_time_range: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Validate and store a supplementary PNG canvas snapshot for a pane."""
        self._require_enabled()
        if not isinstance(image_data_url, str) or not image_data_url.startswith(
            _PNG_DATA_URL_PREFIX
        ):
            raise ValueError("image_data_url must start with 'data:image/png;base64,'")
        b64_part = image_data_url[len(_PNG_DATA_URL_PREFIX) :]
        if not b64_part:
            raise ValueError("image_data_url base64 payload cannot be empty")
        try:
            raw_bytes = base64.b64decode(b64_part, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError(f"Invalid PNG base64 encoding: {exc}") from exc
        if len(raw_bytes) > self._settings.agent_capture_max_bytes:
            raise ValueError(
                f"Capture size ({len(raw_bytes)} bytes) exceeds agent_capture_max_bytes "
                f"({self._settings.agent_capture_max_bytes})"
            )
        if not raw_bytes.startswith(_PNG_SIGNATURE):
            raise ValueError("Capture payload is missing valid PNG signature")
        if isinstance(width, bool) or not isinstance(width, int) or not (1 <= width <= 16384):
            raise ValueError("width must be an integer in [1, 16384]")
        if isinstance(height, bool) or not isinstance(height, int) or not (1 <= height <= 16384):
            raise ValueError("height must be an integer in [1, 16384]")

        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, _, _ = self._resolve_target_pane(ws, pane_id=pane_id)

            eff_pb = playback_mode if playback_mode is not None else pane.playback_mode
            if eff_pb not in {"live", "replay"}:
                raise ValueError(f"playback_mode must be 'live' or 'replay', got {eff_pb!r}")
            if eff_pb == "replay":
                raw_cur = (
                    replay_cursor_time
                    if replay_cursor_time is not None
                    else pane.replay_cursor_time
                )
                if raw_cur is None:
                    raise ValueError("replay_cursor_time is required for replay captures")
                eff_cursor: int | None = validate_query_timestamp(raw_cur, "replay_cursor_time")
            else:
                eff_cursor = None

            eff_range = (
                _normalize_visible_range(visible_time_range)
                if visible_time_range is not None
                else (
                    dict(pane.visible_time_range)
                    if pane.visible_time_range is not None
                    else None
                )
            )
            record = CaptureRecord(
                pane_id=pane.pane_id,
                root_symbol=pane.root_symbol,
                contract_id=pane.contract_id,
                timeframe=pane.timeframe,
                live_mode=pane.live_mode,
                playback_mode=eff_pb,
                replay_cursor_time=eff_cursor,
                visible_time_range=eff_range,
                width=width,
                height=height,
                image_data_url=image_data_url,
                captured_at_utc=self._now_utc(),
            )
            ws.captures[pane.pane_id] = record
        return {
            "stored": True,
            "workspace_id": norm_ws,
            "pane_id": record.pane_id,
            "width": record.width,
            "height": record.height,
            "playback_mode": record.playback_mode,
            "replay_cursor_time": record.replay_cursor_time,
            "captured_at_utc": record.captured_at_utc,
        }

    async def capture_chart(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
    ) -> dict[str, Any]:
        """Return structured (time, price) state plus supplementary PNG if cursor-safe."""
        self._require_enabled()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_snapshot = pane.to_dict()
            cap = ws.captures.get(pane.pane_id)

        objs = await self.list_chart_objects(
            workspace_id=norm_ws,
            pane_id=pane_snapshot["pane_id"],
        )
        visible_ids = {d["id"] for d in objs["drawings"]}
        selected_visible = [
            oid for oid in pane_snapshot["selected_object_ids"] if oid in visible_ids
        ]

        bar_summary: dict[str, Any] = {
            "count": 0,
            "earliest_time": None,
            "latest_time": None,
            "latest_close": None,
        }
        if eff_contract is not None:
            bars, _ = await self._load_pane_bars(
                contract_id=eff_contract,
                root_symbol=pane_snapshot["root_symbol"],
                live_mode=bool(pane_snapshot["live_mode"]),
                timeframe=pane_snapshot["timeframe"],
                start_time=None,
                end_time=eff_cursor,
                include_partial=False,
                limit=min(200, self._settings.agent_sandbox_max_bars),
                resample_from=None,
                effective_cursor=eff_cursor,
            )
            if bars:
                bar_summary = {
                    "count": len(bars),
                    "earliest_time": bars[0].time,
                    "latest_time": bars[-1].time,
                    "latest_close": bars[-1].close,
                }

        capture_payload: dict[str, Any] | None = None
        if cap is not None and (
            cap.root_symbol,
            cap.contract_id,
            cap.timeframe,
            cap.live_mode,
        ) == (
            pane_snapshot["root_symbol"],
            pane_snapshot["contract_id"],
            pane_snapshot["timeframe"],
            bool(pane_snapshot["live_mode"]),
        ):
            if eff_cursor is None or (
                cap.playback_mode == "replay"
                and cap.replay_cursor_time is not None
                and cap.replay_cursor_time <= eff_cursor
            ):
                capture_payload = {
                    "image_data_url": cap.image_data_url,
                    "width": cap.width,
                    "height": cap.height,
                    "captured_at_utc": cap.captured_at_utc,
                    "playback_mode": cap.playback_mode,
                    "replay_cursor_time": cap.replay_cursor_time,
                    "visible_time_range": (
                        dict(cap.visible_time_range) if cap.visible_time_range is not None else None
                    ),
                }

        return {
            "workspace_id": norm_ws,
            "pane": pane_snapshot,
            "scope_revision": objs["scope_revision"],
            "object_count": len(objs["drawings"]),
            "selected_object_ids": selected_visible,
            "bar_summary": bar_summary,
            "source_of_truth": "structured_time_price_json",
            "supplementary_visual_only": True,
            "capture": capture_payload,
        }

    def _prepare_indicator_input(
        self,
        *,
        tier: Literal["rule_spec", "custom_code"],
        rule_spec: Mapping[str, Any] | None,
        code: str | None,
        params: Mapping[str, Any] | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"],
        repaint_allowed: bool,
    ) -> tuple[
        RuleSpec | None,
        str | None,
        dict[str, Any],
        Literal["on_bar_close", "intrabar"],
        bool,
        str,
    ]:
        if isinstance(repaint_allowed, bool) is False:
            raise ValueError("repaint_allowed must be a strict boolean")
        if tier == "rule_spec":
            if rule_spec is None:
                raise ValueError("rule_spec is required when tier='rule_spec'")
            parsed = validate_rule_spec(rule_spec)
            eff_timing = parsed.confirmation_timing
            eff_repaint = parsed.repaint_allowed
            spec_dict = parsed.to_dict()
            digest = _compute_spec_digest(
                tier="rule_spec",
                rule_spec_dict=spec_dict,
                code=None,
                params=None,
                confirmation_timing=eff_timing,
                repaint_allowed=eff_repaint,
            )
            return parsed, None, {}, eff_timing, eff_repaint, digest

        if tier == "custom_code":
            if code is None:
                raise ValueError("code is required when tier='custom_code'")
            if confirmation_timing not in {"on_bar_close", "intrabar"}:
                raise ValueError("confirmation_timing must be 'on_bar_close' or 'intrabar'")
            if confirmation_timing == "intrabar" and not repaint_allowed:
                raise ValueError(
                    "confirmation_timing='intrabar' requires explicit repaint_allowed=True"
                )
            validate_custom_code_static(code)
            clean_params = dict(params or {})
            digest = _compute_spec_digest(
                tier="custom_code",
                rule_spec_dict=None,
                code=code,
                params=clean_params,
                confirmation_timing=confirmation_timing,
                repaint_allowed=repaint_allowed,
            )
            return None, code, clean_params, confirmation_timing, repaint_allowed, digest

        raise ValueError(f"Unsupported indicator tier: {tier!r}")

    async def validate_indicator(
        self,
        *,
        tier: Literal["rule_spec", "custom_code"] = "rule_spec",
        rule_spec: Mapping[str, Any] | None = None,
        code: str | None = None,
        params: Mapping[str, Any] | None = None,
        confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close",
        repaint_allowed: bool = False,
    ) -> dict[str, Any]:
        """Validate Tier 1 Rule Spec or Tier 2 syntax/readiness without executing code."""
        self._require_enabled()
        runtime_status = await run_in_arbiter(
            self._sandbox_runner.probe_runtime,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )
        errors: list[str] = []
        warnings: list[str] = []

        try:
            parsed, norm_code, clean_params, eff_timing, eff_repaint, digest = (
                self._prepare_indicator_input(
                    tier=tier,
                    rule_spec=rule_spec,
                    code=code,
                    params=params,
                    confirmation_timing=confirmation_timing,
                    repaint_allowed=repaint_allowed,
                )
            )
        except (ValueError, SandboxValidationError) as exc:
            errors.append(str(exc))
            return {
                "valid": False,
                "tier": tier,
                "spec_digest": None,
                "validation_token": None,
                "normalized_spec": None,
                "errors": errors,
                "warnings": warnings,
                "custom_code_enabled": self._settings.agent_custom_code_enabled,
                "sandbox_available": runtime_status.available,
            }

        if tier == "custom_code":
            if not self._settings.agent_custom_code_enabled:
                warnings.append(
                    "AGENT_CUSTOM_CODE_ENABLED=false; Tier 2 execution is disabled at preview/apply"
                )
            if not runtime_status.available:
                warnings.append(
                    f"Container sandbox unavailable ({runtime_status.detail}); "
                    "execution will fail closed"
                )

        token = f"val-{uuid.uuid4().hex[:16]}"
        self._record_validated_digest(
            {
                "validation_token": token,
                "tier": tier,
                "spec_digest": digest,
                "normalized_spec": parsed.to_dict() if parsed is not None else None,
                "code": norm_code,
                "params": clean_params,
                "confirmation_timing": eff_timing,
                "repaint_allowed": eff_repaint,
                "created_at_utc": self._now_utc(),
            }
        )
        return {
            "valid": True,
            "tier": tier,
            "spec_digest": digest,
            "validation_token": token,
            "normalized_spec": parsed.to_dict() if parsed is not None else None,
            "errors": [],
            "warnings": warnings,
            "custom_code_enabled": self._settings.agent_custom_code_enabled,
            "sandbox_available": runtime_status.available,
        }

    def _validate_indicator_limit(self, limit: int | None, *, default_limit: int) -> int:
        eff_limit = default_limit if limit is None else limit
        if isinstance(eff_limit, bool) or not isinstance(eff_limit, int) or eff_limit < 1:
            raise ValueError("limit must be a positive integer")
        if eff_limit > self._settings.agent_sandbox_max_bars:
            raise ValueError(
                f"limit ({eff_limit}) exceeds agent_sandbox_max_bars "
                f"({self._settings.agent_sandbox_max_bars})"
            )
        return eff_limit

    async def _load_causal_bars_for_indicator(
        self,
        *,
        pane_snapshot: Mapping[str, Any],
        contract_id: str,
        effective_cursor: int | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"],
        limit: int | None,
        resample_from: str | None,
    ) -> list[OHLCVBar]:
        eff_limit = self._validate_indicator_limit(limit, default_limit=_DEFAULT_BAR_LIMIT)
        include_partial = confirmation_timing == "intrabar"
        bars, quality = await self._load_pane_bars(
            contract_id=contract_id,
            root_symbol=pane_snapshot["root_symbol"],
            live_mode=bool(pane_snapshot["live_mode"]),
            timeframe=pane_snapshot["timeframe"],
            start_time=None,
            end_time=effective_cursor,
            include_partial=include_partial,
            limit=eff_limit,
            resample_from=resample_from,
            effective_cursor=effective_cursor,
            causal_closed_bounds=effective_cursor is not None,
        )
        if quality["has_corrupted_coverage"]:
            raise DataQualityError(
                "Indicator evaluation refused: overlapping coverage is CORRUPTED "
                "or has quarantined bars"
            )
        if confirmation_timing == "on_bar_close":
            bars = [b for b in bars if b.is_closed]
        return bars

    async def _quarantine_resample_issues(
        self,
        target_key: StorageDatasetKey,
        issues: Sequence[ResampleIssue],
        *,
        source_tf: str,
        target_tf: str,
    ) -> None:
        if self._sqlite_store is not None and issues:
            await self._sqlite_store.record_quality_issues(
                target_key,
                [
                    QualityIssueInput(
                        bar_time=issue.bar_time,
                        interval_start=issue.interval_start,
                        interval_end=issue.interval_end,
                        issue_code=issue.issue_code,
                        detail=issue.detail,
                        raw_payload=issue.raw_payload[:2048],
                    )
                    for issue in issues
                ],
                deduplicate=True,
            )
            for issue in issues:
                if hasattr(self._sqlite_store, "commit_quarantine_rule_a"):
                    await self._sqlite_store.commit_quarantine_rule_a(
                        target_key,
                        issue.interval_start,
                        issue.interval_end,
                        quarantined_count=1,
                        repair_reason="resample_quarantine",
                    )
                else:
                    await self._sqlite_store.record_coverage(
                        target_key,
                        issue.interval_start,
                        issue.interval_end,
                        status="CORRUPTED",
                        quarantined_count=1,
                    )
        raise DataQualityError(
            f"Indicator evaluation refused: resampling {source_tf}->{target_tf} "
            f"encountered {len(issues)} corrupted bar(s)"
        )

    async def _read_bars_paginated_bounded(
        self,
        key: StorageDatasetKey,
        *,
        end_ts: int | None,
        chunk_limit: int,
        max_chunks: int = 64,
    ) -> tuple[list[OHLCVBar], bool]:
        collected: dict[int, OHLCVBar] = {}
        cur_end = end_ts
        hit_ceiling = False
        for _ in range(max_chunks):
            batch = await self._parquet_store.read_bars(
                key,
                start_ts=None,
                end_ts=cur_end,
                include_provisional=False,
                limit=chunk_limit,
            )
            if not batch:
                break
            for bar in batch:
                collected[bar.time] = bar
            if len(batch) < chunk_limit:
                break
            earliest_ts = batch[0].time
            if earliest_ts <= 0:
                break
            next_end = earliest_ts - 1
            if cur_end is not None and next_end >= cur_end:
                break
            cur_end = next_end
        else:
            hit_ceiling = True
        return [collected[t] for t in sorted(collected)], hit_ceiling

    def _closed_405m_quality_bounds(
        self,
        *,
        root_symbol: str,
        effective_cursor: int | None,
        now_utc: int | None = None,
    ) -> tuple[int, int]:
        eff_now = self._now_utc() if now_utc is None else now_utc
        closed_405m_end = latest_closed_bucket_end_utc(
            eff_now,
            "405m",
            root_symbol=root_symbol,
        )
        q_end = (
            closed_405m_end
            if effective_cursor is None
            else min(effective_cursor, closed_405m_end)
        )
        return 0, q_end

    async def _load_resampled_405m_from_source(
        self,
        *,
        source_tf: str,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        effective_cursor: int | None,
        next_corrupted_out: list[int] | None = None,
    ) -> tuple[list[OHLCVBar], bool, set[int]]:
        source_key = StorageDatasetKey("topstepx", live_mode, contract_id, source_tf)
        target_key_405m = StorageDatasetKey("topstepx", live_mode, contract_id, "405m")
        q_start, q_end = self._closed_405m_quality_bounds(
            root_symbol=root_symbol,
            effective_cursor=effective_cursor,
        )
        q_src = await self._compute_quality_metadata(
            key=source_key,
            start_ts=q_start,
            end_ts=q_end,
            half_open=True,
            include_next_corrupted_start=(
                effective_cursor is None and next_corrupted_out is not None
            ),
        )
        if next_corrupted_out is not None and q_src.get("next_corrupted_start_ts") is not None:
            next_corrupted_out.append(int(q_src["next_corrupted_start_ts"]))
        if q_src["has_corrupted_coverage"]:
            raise DataQualityError(
                f"Indicator evaluation refused: overlapping {source_tf} coverage is "
                "CORRUPTED or has quarantined bars"
            )

        max_bars = self._settings.agent_sandbox_max_bars
        truncated = bool(q_src["truncated"])

        src_sec = max(1, timeframe_seconds(source_tf))
        dst_sec = max(1, timeframe_seconds("405m"))
        source_per_target = max(1, (dst_sec + src_sec - 1) // src_sec)
        raw_chunk_limit = min(max(max_bars, source_per_target) * source_per_target, 50_000)

        raw_src, hit_ceiling = await self._read_bars_paginated_bounded(
            source_key,
            end_ts=(max(0, q_end - 1) if effective_cursor is None else effective_cursor),
            chunk_limit=raw_chunk_limit,
        )
        truncated = truncated or hit_ceiling
        if not raw_src:
            return [], truncated, set()

        bars, issues, dropped_leading = await _run_to_thread_draining(
            _resample_source_bars_with_issues,
            raw_src,
            source_tf=source_tf,
            target_tf="405m",
            root_symbol=root_symbol,
            include_provisional=False,
            effective_cursor=effective_cursor,
            now_utc=self._now_utc(),
            require_complete_buckets=True,
            arbiter=self._arbiter,
        )
        if issues:
            await self._quarantine_resample_issues(
                target_key_405m,
                issues,
                source_tf=source_tf,
                target_tf="405m",
            )
        return bars, truncated, dropped_leading

    async def _load_canonical_405m_closed_bars(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        effective_cursor: int | None,
        next_corrupted_out: list[int] | None = None,
    ) -> tuple[list[OHLCVBar], bool]:
        key_405m = StorageDatasetKey("topstepx", live_mode, contract_id, "405m")
        q_start, q_end = self._closed_405m_quality_bounds(
            root_symbol=root_symbol,
            effective_cursor=effective_cursor,
        )
        q_405m = await self._compute_quality_metadata(
            key=key_405m,
            start_ts=q_start,
            end_ts=q_end,
            half_open=True,
            include_next_corrupted_start=(
                effective_cursor is None and next_corrupted_out is not None
            ),
        )
        if next_corrupted_out is not None and q_405m.get("next_corrupted_start_ts") is not None:
            next_corrupted_out.append(int(q_405m["next_corrupted_start_ts"]))
        if q_405m["has_corrupted_coverage"]:
            raise DataQualityError(
                "Indicator evaluation refused: overlapping 405m coverage is CORRUPTED "
                "or has quarantined bars"
            )

        max_bars = self._settings.agent_sandbox_max_bars
        history_truncated = bool(q_405m["truncated"])
        merged: dict[int, OHLCVBar] = {}
        dropped_leading_buckets: set[int] = set()

        # Merge lowest-to-highest fidelity complete 405m buckets so older 1m/5m prefixes
        # remain intact while complete 15m and direct 405m bars override overlapping buckets.
        for source_tf in ("1m", "5m", "15m"):
            src_bars, src_truncated, src_dropped_leading = (
                await self._load_resampled_405m_from_source(
                    source_tf=source_tf,
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    effective_cursor=effective_cursor,
                    next_corrupted_out=next_corrupted_out,
                )
            )
            history_truncated = history_truncated or src_truncated
            dropped_leading_buckets.update(src_dropped_leading)
            for bar in src_bars:
                merged[bar.time] = bar

        direct_405m, direct_hit_ceiling = await self._read_bars_paginated_bounded(
            key_405m,
            end_ts=(max(0, q_end - 1) if effective_cursor is None else effective_cursor),
            chunk_limit=max_bars,
        )
        history_truncated = history_truncated or direct_hit_ceiling
        for bar in direct_405m:
            merged[bar.time] = bar

        for b_open in dropped_leading_buckets:
            if b_open not in merged:
                history_truncated = True
                break

        causal_405m: list[OHLCVBar] = []
        for ts in sorted(merged):
            bar = merged[ts]
            if not bar.is_closed:
                continue
            if effective_cursor is not None:
                _, b_end = bucket_bounds(bar.time, "405m", root_symbol=root_symbol)
                if b_end > effective_cursor:
                    continue
            causal_405m.append(bar)
        return causal_405m, history_truncated

    def _build_bt7h_eval_inputs_cache_key(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        max_bars: int,
        eff_limit: int,
        effective_cursor: int | None,
        now_utc: int,
        scoped_stamp: ScopedStamp | None = None,
    ) -> tuple[Any, ...] | None:
        if effective_cursor is not None:
            return None
        if self._settings.agent_cache_strict_stat_bypass:
            return None
        if not isinstance(self._parquet_store, ParquetStore):
            return None
        if not isinstance(self._sqlite_store, SqliteStore):
            return None

        _, q_end = self._closed_405m_quality_bounds(
            root_symbol=root_symbol,
            effective_cursor=None,
            now_utc=now_utc,
        )
        stamp = (
            scoped_stamp
            if scoped_stamp is not None
            else self._coordinator.capture_scoped_stamp(
                self._bt7h_relevant_keys(
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    effective_cursor=None,
                    now_utc=now_utc,
                )
            )
        )
        if stamp is None:
            return None
        return (
            contract_id,
            root_symbol,
            live_mode,
            max_bars,
            eff_limit,
            q_end,
            stamp,
        )

    async def _compute_bt7h_eval_inputs(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        effective_cursor: int | None,
        eff_limit: int,
        collect_next_corrupted: bool,
    ) -> tuple[tuple[OHLCVBar, ...], BT7HState | None, bool, int | None]:
        next_corrupted_candidates: list[int] = []
        causal_405m, history_truncated = await self._load_canonical_405m_closed_bars(
            contract_id=contract_id,
            root_symbol=root_symbol,
            live_mode=live_mode,
            effective_cursor=effective_cursor,
            next_corrupted_out=next_corrupted_candidates if collect_next_corrupted else None,
        )
        if len(causal_405m) <= eff_limit:
            tail_405m = causal_405m
            state: BT7HState | None = None
        else:
            history_truncated = True
            prefix_bars = causal_405m[:-eff_limit]
            tail_405m = causal_405m[-eff_limit:]
            state = await _run_to_thread_draining(
                _fold_bt7h_prefix_state,
                prefix_bars,
                live_mode=live_mode,
                contract_id=contract_id,
                root_symbol=root_symbol,
                arbiter=self._arbiter,
            )
        next_corrupted_start_ts = (
            min(next_corrupted_candidates) if next_corrupted_candidates else None
        )
        return (
            tuple(tail_405m),
            copy.deepcopy(state) if state is not None else None,
            history_truncated,
            next_corrupted_start_ts,
        )

    def _bt7h_relevant_keys(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        effective_cursor: int | None,
        now_utc: int,
    ) -> list[tuple[StorageDatasetKey, int | None]]:
        _, q_end = self._closed_405m_quality_bounds(
            root_symbol=root_symbol,
            effective_cursor=effective_cursor,
            now_utc=now_utc,
        )
        return [
            (StorageDatasetKey("topstepx", live_mode, contract_id, tf_name), q_end)
            for tf_name in ("1m", "5m", "15m", "405m")
        ]

    async def _prepare_bt7h_eval_inputs(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        effective_cursor: int | None,
        limit: int | None,
        pre_storage_stamp: ScopedStamp | None = None,
    ) -> tuple[list[OHLCVBar], BT7HState | None, bool]:
        max_bars = self._settings.agent_sandbox_max_bars
        eff_limit = self._validate_indicator_limit(limit, default_limit=max_bars)

        max_attempts = 3
        for _attempt in range(max_attempts):
            now_utc = self._now_utc()
            bt7h_keys = self._bt7h_relevant_keys(
                contract_id=contract_id,
                root_symbol=root_symbol,
                live_mode=live_mode,
                effective_cursor=effective_cursor,
                now_utc=now_utc,
            )
            scoped_stamp = self._coordinator.capture_scoped_stamp(bt7h_keys)
            attempt_key = (
                None
                if self._settings.agent_cache_strict_stat_bypass
                else self._build_bt7h_eval_inputs_cache_key(
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    max_bars=max_bars,
                    eff_limit=eff_limit,
                    effective_cursor=effective_cursor,
                    now_utc=now_utc,
                    scoped_stamp=scoped_stamp,
                )
            )
            if attempt_key is None or scoped_stamp is None:
                tail_tuple, state_snap, history_truncated, _ = await self._compute_bt7h_eval_inputs(
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    effective_cursor=effective_cursor,
                    eff_limit=eff_limit,
                    collect_next_corrupted=False,
                )
                return (
                    list(tail_tuple),
                    copy.deepcopy(state_snap) if state_snap is not None else None,
                    history_truncated,
                )

            cached_entry = self._bt7h_eval_inputs_cache.get(attempt_key)
            if cached_entry is not None:
                (
                    cached_tail,
                    cached_state,
                    cached_truncated,
                    next_corrupted_start_ts,
                    entry_scoped_stamp,
                ) = cached_entry
                if entry_scoped_stamp != scoped_stamp:
                    self._bt7h_eval_inputs_cache.pop(attempt_key, None)
                    cached_entry = None
                elif next_corrupted_start_ts is not None:
                    _, q_end = self._closed_405m_quality_bounds(
                        root_symbol=root_symbol,
                        effective_cursor=effective_cursor,
                        now_utc=now_utc,
                    )
                    if q_end > next_corrupted_start_ts:
                        self._bt7h_eval_inputs_cache.pop(attempt_key, None)
                        cached_entry = None
                if cached_entry is not None:
                    self._bt7h_eval_inputs_cache.move_to_end(attempt_key)
                    return (
                        list(cached_tail),
                        copy.deepcopy(cached_state) if cached_state is not None else None,
                        cached_truncated,
                    )

            while True:
                inflight_entry = self._bt7h_eval_inflight.get(attempt_key)
                if inflight_entry is not None and inflight_entry.cancel_requested:
                    await asyncio.gather(
                        asyncio.shield(inflight_entry.task),
                        return_exceptions=True,
                    )
                    continue
                break

            if inflight_entry is None:

                async def _load_and_cache(
                    bound_key: tuple[Any, ...] = attempt_key,
                    bound_stamp: ScopedStamp = scoped_stamp,
                    bound_keys: list[tuple[StorageDatasetKey, int | None]] = bt7h_keys,
                ) -> tuple[tuple[OHLCVBar, ...], BT7HState | None, bool, int | None]:
                    try:
                        entry = await self._compute_bt7h_eval_inputs(
                            contract_id=contract_id,
                            root_symbol=root_symbol,
                            live_mode=live_mode,
                            effective_cursor=effective_cursor,
                            eff_limit=eff_limit,
                            collect_next_corrupted=True,
                        )
                        post_now_utc = self._now_utc()
                        post_keys = self._bt7h_relevant_keys(
                            contract_id=contract_id,
                            root_symbol=root_symbol,
                            live_mode=live_mode,
                            effective_cursor=effective_cursor,
                            now_utc=post_now_utc,
                        )
                        post_stamp = self._coordinator.capture_scoped_stamp(post_keys)
                        post_key = self._build_bt7h_eval_inputs_cache_key(
                            contract_id=contract_id,
                            root_symbol=root_symbol,
                            live_mode=live_mode,
                            max_bars=max_bars,
                            eff_limit=eff_limit,
                            effective_cursor=effective_cursor,
                            now_utc=post_now_utc,
                            scoped_stamp=post_stamp,
                        )
                        if post_key == bound_key and post_stamp == bound_stamp:
                            self._bt7h_eval_inputs_cache[bound_key] = (*entry, bound_stamp)
                            self._bt7h_eval_inputs_cache.move_to_end(bound_key)
                            while (
                                len(self._bt7h_eval_inputs_cache)
                                > _BT7H_EVAL_INPUTS_CACHE_MAX_ENTRIES
                            ):
                                self._bt7h_eval_inputs_cache.popitem(last=False)
                        return entry
                    finally:
                        current_entry = self._bt7h_eval_inflight.get(bound_key)
                        if (
                            current_entry is not None
                            and current_entry.task is asyncio.current_task()
                        ):
                            self._bt7h_eval_inflight.pop(bound_key, None)

                task = asyncio.create_task(_load_and_cache())

                def _cleanup_inflight(
                    done_task: asyncio.Task[Any],
                    *,
                    bound_key: tuple[Any, ...] = attempt_key,
                ) -> None:
                    if not done_task.cancelled():
                        done_task.exception()
                    current_entry = self._bt7h_eval_inflight.get(bound_key)
                    if current_entry is not None and current_entry.task is done_task:
                        self._bt7h_eval_inflight.pop(bound_key, None)

                task.add_done_callback(_cleanup_inflight)
                inflight_entry = _InflightBt7hEntry(task=task)
                self._bt7h_eval_inflight[attempt_key] = inflight_entry

            inflight_entry.waiters += 1
            try:
                tail_tuple, state_snap, history_truncated, _ = await asyncio.shield(
                    inflight_entry.task
                )
            finally:
                inflight_entry.waiters -= 1
                if inflight_entry.waiters == 0 and not inflight_entry.task.done():
                    inflight_entry.cancel_requested = True
                    inflight_entry.task.cancel()

            after_key = self._build_bt7h_eval_inputs_cache_key(
                contract_id=contract_id,
                root_symbol=root_symbol,
                live_mode=live_mode,
                max_bars=max_bars,
                eff_limit=eff_limit,
                effective_cursor=effective_cursor,
                now_utc=self._now_utc(),
            )
            if after_key == attempt_key:
                return (
                    list(tail_tuple),
                    copy.deepcopy(state_snap) if state_snap is not None else None,
                    history_truncated,
                )

        tail_tuple, state_snap, history_truncated, _ = await self._compute_bt7h_eval_inputs(
            contract_id=contract_id,
            root_symbol=root_symbol,
            live_mode=live_mode,
            effective_cursor=effective_cursor,
            eff_limit=eff_limit,
            collect_next_corrupted=False,
        )
        return (
            list(tail_tuple),
            copy.deepcopy(state_snap) if state_snap is not None else None,
            history_truncated,
        )

    async def _defective_coverage_intervals(
        self,
        key: StorageDatasetKey,
    ) -> list[tuple[int, int]]:
        if self._sqlite_store is None:
            return []
        cov_rows = await self._sqlite_store.get_coverage_intervals(key)
        fences = await self._sqlite_store.get_startup_pending_fences(key=key)
        defective = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_rows
            if cov.status == "CORRUPTED" or cov.quarantined_count > 0
        ]
        defective.extend((pf.start_ts, pf.end_ts) for pf in fences)
        return defective

    @staticmethod
    def _bar_overlaps_intervals(
        bar: OHLCVBar,
        timeframe: str,
        *,
        root_symbol: str,
        intervals: Sequence[tuple[int, int]],
    ) -> bool:
        if not intervals:
            return False
        _, b_end = bucket_bounds(bar.time, timeframe, root_symbol=root_symbol)
        return any(cov_start < b_end and cov_end > bar.time for cov_start, cov_end in intervals)

    async def _read_clean_anchor_bars(
        self,
        key: StorageDatasetKey,
        timeframe: str,
        *,
        root_symbol: str,
        end_ts: int | None,
        include_provisional: bool,
        needed: int = 2,
        max_chunks: int = 64,
    ) -> list[OHLCVBar]:
        defective = await self._defective_coverage_intervals(key)
        if not defective:
            return await self._parquet_store.read_bars(
                key,
                start_ts=None,
                end_ts=end_ts,
                include_provisional=include_provisional,
                limit=needed,
            )
        cur_end = end_ts
        chunk_limit = 32
        clean_desc: list[OHLCVBar] = []
        for _ in range(max_chunks):
            if len(clean_desc) >= needed:
                break
            batch = await self._parquet_store.read_bars(
                key,
                start_ts=None,
                end_ts=cur_end,
                include_provisional=include_provisional,
                limit=chunk_limit,
            )
            if not batch:
                break
            for bar in reversed(batch):
                if not self._bar_overlaps_intervals(
                    bar,
                    timeframe,
                    root_symbol=root_symbol,
                    intervals=defective,
                ):
                    clean_desc.append(bar)
                    if len(clean_desc) >= needed:
                        break
            if len(batch) < chunk_limit or batch[0].time <= 0:
                break
            next_end = batch[0].time - 1
            if cur_end is not None and next_end >= cur_end:
                break
            cur_end = next_end
        return list(reversed(clean_desc))

    async def _resolve_pane_right_edge_anchor(
        self,
        *,
        pane_snapshot: Mapping[str, Any],
        contract_id: str,
        effective_cursor: int | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"],
        resample_from: str | None,
    ) -> tuple[int | None, float | None]:
        # Only include provisional bars in live mode; replay lacks point-in-time snapshots.
        del confirmation_timing
        include_anchor_partial = effective_cursor is None
        pane_tf = normalize_timeframe(str(pane_snapshot["timeframe"]))
        root_symbol = str(pane_snapshot["root_symbol"])
        live_mode = bool(pane_snapshot["live_mode"])
        pane_bars, quality = await self._load_pane_bars(
            contract_id=contract_id,
            root_symbol=root_symbol,
            live_mode=live_mode,
            timeframe=pane_tf,
            start_time=None,
            end_time=effective_cursor,
            include_partial=include_anchor_partial,
            limit=2,
            resample_from=resample_from,
            effective_cursor=effective_cursor,
            causal_closed_bounds=True,
        )
        if quality["has_corrupted_coverage"]:
            raise DataQualityError(
                "Indicator evaluation refused: overlapping coverage is CORRUPTED "
                "or has quarantined bars"
            )

        best_bar: OHLCVBar | None = None
        best_rank = -1

        def _consider(
            bar: OHLCVBar | None,
            rank: int,
            *,
            tf_for_bounds: str | None = None,
        ) -> None:
            nonlocal best_bar, best_rank
            if bar is None:
                return
            if effective_cursor is not None:
                if bar.time > effective_cursor:
                    return
                if tf_for_bounds is not None:
                    _, b_end = bucket_bounds(bar.time, tf_for_bounds, root_symbol=root_symbol)
                    if b_end > effective_cursor:
                        return
            if best_bar is None or (bar.time, rank) > (best_bar.time, best_rank):
                best_bar = bar
                best_rank = rank

        for bar in pane_bars:
            _consider(bar, 0, tf_for_bounds=pane_tf)

        if pane_tf not in TOPSTEP_UNITS:
            direct_key = StorageDatasetKey("topstepx", live_mode, contract_id, pane_tf)
            direct_bars = await self._read_clean_anchor_bars(
                direct_key,
                pane_tf,
                root_symbol=root_symbol,
                end_ts=effective_cursor,
                include_provisional=include_anchor_partial,
            )
            for bar in direct_bars:
                _consider(bar, 1, tf_for_bounds=pane_tf)

        for rank, src_tf in ((2, "15m"), (3, "5m"), (4, "1m")):
            src_key = StorageDatasetKey("topstepx", live_mode, contract_id, src_tf)
            src_bars = await self._read_clean_anchor_bars(
                src_key,
                src_tf,
                root_symbol=root_symbol,
                end_ts=effective_cursor,
                include_provisional=include_anchor_partial,
            )
            for bar in src_bars:
                _consider(bar, rank, tf_for_bounds=src_tf)

        if best_bar is None:
            return None, None
        anchor_ts = (
            min(best_bar.time, effective_cursor)
            if effective_cursor is not None
            else best_bar.time
        )
        return anchor_ts, float(best_bar.close)

    async def _resolve_pane_right_edge_time(
        self,
        *,
        pane_snapshot: Mapping[str, Any],
        contract_id: str,
        effective_cursor: int | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"],
        resample_from: str | None,
    ) -> int | None:
        anchor_ts, _ = await self._resolve_pane_right_edge_anchor(
            pane_snapshot=pane_snapshot,
            contract_id=contract_id,
            effective_cursor=effective_cursor,
            confirmation_timing=confirmation_timing,
            resample_from=resample_from,
        )
        return anchor_ts

    @staticmethod
    def _fallback_right_edge_time(
        right_edge: int | None,
        bars_405m: Sequence[OHLCVBar],
        effective_cursor: int | None,
        *,
        initial_state: BT7HState | None = None,
    ) -> int:
        candidates: list[int] = []
        if right_edge is not None:
            candidates.append(
                min(right_edge, effective_cursor) if effective_cursor is not None else right_edge
            )
        if bars_405m:
            latest_405m = bars_405m[-1].time
            candidates.append(
                min(latest_405m, effective_cursor)
                if effective_cursor is not None
                else latest_405m
            )
        if initial_state is not None and initial_state.last_bar_time_utc is not None:
            last_ts = initial_state.last_bar_time_utc
            candidates.append(
                min(last_ts, effective_cursor) if effective_cursor is not None else last_ts
            )
        if candidates:
            return max(candidates)
        return effective_cursor if effective_cursor is not None else 0

    @staticmethod
    def _resolve_replay_cutoff_utc(
        effective_cursor: int | None,
        *,
        pane_timeframe: str,
        root_symbol: str,
    ) -> int | None:
        if effective_cursor is None:
            return None
        return bucket_bounds(
            effective_cursor,
            pane_timeframe,
            root_symbol=root_symbol,
        )[1]

    @staticmethod
    def _compute_mtf_missing_bucket_count(
        eligible_bars: Sequence[OHLCVBar],
        *,
        timeframe: str,
        root_symbol: str,
        expected_closed_end_utc: int | None,
    ) -> int:
        if not eligible_bars or expected_closed_end_utc is None:
            return 0
        norm_tf = normalize_timeframe(timeframe)
        tf_sec = timeframe_seconds(norm_tf)
        present_opens = {bar.time for bar in eligible_bars}
        if tf_sec <= 3600:
            # Sub-hourly/hourly Globex closures are >= 3600s, so consecutive aligned
            # bars spaced by tf_sec inside expected_closed_end_utc have zero missing bars.
            cur = first_bucket_open_at_or_after(eligible_bars[0].time, norm_tf)
            bar_times = sorted(present_opens)
            idx = 0
            n_bars = len(bar_times)
            while cur < expected_closed_end_utc:
                while idx < n_bars and bar_times[idx] < cur:
                    idx += 1
                if (
                    idx + 1 < n_bars
                    and bar_times[idx] == cur
                    and bar_times[idx + 1] == cur + tf_sec
                    and cur + tf_sec <= expected_closed_end_utc
                ):
                    cur += tf_sec
                    idx += 1
                    continue
                b_open, b_end = bucket_bounds(cur, norm_tf, root_symbol=root_symbol)
                if b_end > expected_closed_end_utc:
                    break
                if (
                    has_open_session_in_range(b_open, b_end, root_symbol=root_symbol)
                    and b_open not in present_opens
                ):
                    return 1
                if b_end <= cur:
                    break
                cur = first_bucket_open_at_or_after(b_end, norm_tf)
            return 0
        cur = first_bucket_open_at_or_after(eligible_bars[0].time, norm_tf)
        while cur < expected_closed_end_utc:
            b_open, b_end = bucket_bounds(cur, norm_tf, root_symbol=root_symbol)
            if b_end > expected_closed_end_utc:
                break
            if (
                has_open_session_in_range(b_open, b_end, root_symbol=root_symbol)
                and b_open not in present_opens
            ):
                return 1
            if b_end <= cur:
                break
            cur = first_bucket_open_at_or_after(b_end, norm_tf)
        return 0

    def _resolve_sqlite_metadata_fp(
        self,
    ) -> tuple[tuple[int, int], tuple[int, int] | None] | None:
        if self._sqlite_store is None:
            return None
        raw_db_path = getattr(self._sqlite_store, "_db_path", None)
        if raw_db_path is None:
            raw_db_path = getattr(self._sqlite_store, "db_path", None)
        if raw_db_path is None or str(raw_db_path) == ":memory:":
            return None
        try:
            db_path = Path(raw_db_path)
            db_st = os.stat(db_path)
        except (OSError, TypeError, ValueError):
            return None
        db_main_fp = (db_st.st_mtime_ns, db_st.st_size)

        wal_path = Path(f"{db_path}-wal")
        try:
            wal_st = os.stat(wal_path)
            db_wal_fp: tuple[int, int] | None = (wal_st.st_mtime_ns, wal_st.st_size)
        except FileNotFoundError:
            db_wal_fp = None
        except OSError:
            return None
        return (db_main_fp, db_wal_fp)

    def _resolve_parquet_path_fn(self) -> Callable[[StorageDatasetKey], Path] | None:
        resolve_path = getattr(self._parquet_store, "resolve_path", None)
        if not callable(resolve_path):
            resolve_path = getattr(self._parquet_store, "dataset_path", None)
        if not callable(resolve_path):
            return None
        return resolve_path

    @staticmethod
    def _stat_parquet_dataset(
        resolve_path: Callable[[StorageDatasetKey], Path],
        key: StorageDatasetKey | None,
    ) -> tuple[int, int] | None | object:
        if key is None:
            return None
        try:
            ds_path = Path(resolve_path(key))
            st = os.stat(ds_path)
            return (st.st_mtime_ns, st.st_size)
        except FileNotFoundError:
            return None
        except (OSError, TypeError, ValueError):
            return _UNSTATABLE_CACHE_PATH

    def _build_mtf_closed_bar_cache_key(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        norm_tf: str,
        closed_limit: int,
        require_complete_buckets: bool,
        allow_forming: bool,
        expected_closed_end_utc: int | None,
        horizon_utc: int,
        source_tf: str | None,
        live_source_tf: str,
        is_native_live_tf: bool,
        target_key: StorageDatasetKey,
        source_key: StorageDatasetKey | None,
        live_source_key: StorageDatasetKey | None,
        active_bucket_open_utc: int | None,
        scoped_stamp: ScopedStamp | None = None,
    ) -> tuple[Any, ...] | None:
        if self._settings.agent_cache_strict_stat_bypass:
            return None
        if not isinstance(self._parquet_store, ParquetStore):
            return None
        if not isinstance(self._sqlite_store, SqliteStore):
            return None

        stamp = scoped_stamp
        if stamp is None:
            mtf_scoped_keys: list[tuple[StorageDatasetKey, int | None]] = [
                (target_key, expected_closed_end_utc)
            ]
            if source_key is not None:
                mtf_scoped_keys.append((source_key, expected_closed_end_utc))
            if live_source_key is not None:
                mtf_scoped_keys.append((live_source_key, None))
            stamp = self._coordinator.capture_scoped_stamp(mtf_scoped_keys)
        if stamp is None:
            return None

        source_bucket_open_utc = (
            bucket_open_utc(horizon_utc, source_tf) if source_tf is not None else None
        )
        live_source_bucket_open_utc = (
            bucket_open_utc(horizon_utc, live_source_tf)
            if (allow_forming and not is_native_live_tf and live_source_tf != source_tf)
            else None
        )

        quality_cutoff_utc = horizon_utc + 1 if allow_forming else horizon_utc
        return (
            contract_id,
            root_symbol,
            live_mode,
            norm_tf,
            closed_limit,
            require_complete_buckets,
            allow_forming,
            expected_closed_end_utc,
            source_bucket_open_utc,
            live_source_bucket_open_utc,
            stamp,
            self._coordinator.capture_quality_stamp(
                [
                    (target_key, quality_cutoff_utc),
                    *(([(source_key, quality_cutoff_utc)]) if source_key is not None else []),
                ]
            ),
            active_bucket_open_utc,
        )

    async def _load_trend_magic_mtf_bars_for_tf(
        self,
        *,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        timeframe: str,
        closed_limit: int,
        replay_cutoff_utc: int | None,
        require_complete_buckets: bool = True,
        include_forming: bool = False,
        shared_raw_reads: (
            dict[tuple[str, bool, str, int], tuple[int, asyncio.Task[list[OHLCVBar]]]] | None
        ) = None,
        dataset_max_limits: Mapping[str, int] | None = None,
        forming_snapshot: Mapping[str, OHLCVBar] | None = None,
        now_utc: int | None = None,
    ) -> TrendMagicMtfTimeframeInput:
        norm_tf = normalize_timeframe(timeframe)
        allow_forming = include_forming and (replay_cutoff_utc is None)
        horizon_utc = (
            replay_cutoff_utc
            if replay_cutoff_utc is not None
            else (now_utc if now_utc is not None else self._now_utc())
        )
        live_source_tf = resolve_live_stream_timeframe(norm_tf)
        is_native_live_tf = norm_tf in LIVE_AGGREGATION_TIMEFRAMES

        # Per-row open-bar-first capture BEFORE reading Parquet to prevent rollover races.
        snap_open_bar: OHLCVBar | None = None
        snap_source_open: OHLCVBar | None = None
        if allow_forming:
            if forming_snapshot is not None:
                if is_native_live_tf:
                    snap_open_bar = forming_snapshot.get(norm_tf)
                else:
                    snap_source_open = forming_snapshot.get(live_source_tf)
            elif self._open_bar_provider is not None:
                if is_native_live_tf:
                    snap_open_bar = self._open_bar_provider(contract_id, live_mode, norm_tf)
                else:
                    snap_source_open = self._open_bar_provider(
                        contract_id, live_mode, live_source_tf
                    )

        async def _read_closed_bars(
            key: StorageDatasetKey, needed_limit: int
        ) -> list[OHLCVBar]:
            if shared_raw_reads is None:
                return await self._parquet_store.read_bars(
                    key,
                    start_ts=None,
                    end_ts=horizon_utc,
                    include_provisional=False,
                    limit=needed_limit,
                )
            cache_k = (key.contract_id, key.live_mode, key.timeframe, horizon_utc)
            entry = shared_raw_reads.get(cache_k)
            hint_limit = (
                dataset_max_limits.get(key.timeframe, needed_limit)
                if dataset_max_limits
                else needed_limit
            )
            fetch_limit = max(needed_limit, hint_limit)
            if entry is None or entry[0] < needed_limit:
                task = asyncio.create_task(
                    self._parquet_store.read_bars(
                        key,
                        start_ts=None,
                        end_ts=horizon_utc,
                        include_provisional=False,
                        limit=fetch_limit,
                    )
                )
                entry = (fetch_limit, task)
                shared_raw_reads[cache_k] = entry
            try:
                rows = await entry[1]
            except Exception:
                if needed_limit >= entry[0]:
                    raise
                rows = await self._parquet_store.read_bars(
                    key,
                    start_ts=None,
                    end_ts=horizon_utc,
                    include_provisional=False,
                    limit=needed_limit,
                )
            return rows[-needed_limit:] if len(rows) > needed_limit else list(rows)

        expected_closed_end_utc = latest_tradable_closed_bucket_end_utc(
            horizon_utc,
            norm_tf,
            root_symbol=root_symbol,
        )
        source_tf = resolve_resample_source(norm_tf)
        target_key = StorageDatasetKey("topstepx", live_mode, contract_id, norm_tf)
        source_key = (
            StorageDatasetKey("topstepx", live_mode, contract_id, source_tf)
            if source_tf is not None
            else None
        )
        live_source_key = (
            StorageDatasetKey("topstepx", live_mode, contract_id, live_source_tf)
            if (allow_forming and not is_native_live_tf)
            else None
        )
        active_bucket_open_utc: int | None = None
        if allow_forming:
            t_open = bucket_open_utc(horizon_utc, norm_tf)
            _, t_end = bucket_bounds(t_open, norm_tf, root_symbol=root_symbol)
            if horizon_utc < t_end:
                active_bucket_open_utc = t_open

        mtf_scoped_keys: list[tuple[StorageDatasetKey, int | None]] = [
            (target_key, expected_closed_end_utc)
        ]
        if source_key is not None:
            mtf_scoped_keys.append((source_key, expected_closed_end_utc))
        if live_source_key is not None:
            mtf_scoped_keys.append((live_source_key, None))
        entry_stamp = self._coordinator.capture_scoped_stamp(mtf_scoped_keys)

        mtf_cache_key = (
            self._build_mtf_closed_bar_cache_key(
                contract_id=contract_id,
                root_symbol=root_symbol,
                live_mode=live_mode,
                norm_tf=norm_tf,
                closed_limit=closed_limit,
                require_complete_buckets=require_complete_buckets,
                allow_forming=allow_forming,
                expected_closed_end_utc=expected_closed_end_utc,
                horizon_utc=horizon_utc,
                source_tf=source_tf,
                live_source_tf=live_source_tf,
                is_native_live_tf=is_native_live_tf,
                target_key=target_key,
                source_key=source_key,
                live_source_key=live_source_key,
                active_bucket_open_utc=active_bucket_open_utc,
                scoped_stamp=entry_stamp,
            )
            if (
                replay_cutoff_utc is None
                and not self._settings.agent_cache_strict_stat_bypass
            )
            else None
        )
        cached_entry = (
            self._mtf_closed_bar_cache.get(mtf_cache_key)
            if mtf_cache_key is not None
            else None
        )

        eligible_bars_tuple: tuple[OHLCVBar, ...]
        live_closed_source_tuple: tuple[OHLCVBar, ...] = ()
        has_live_source_corrupted = False
        if cached_entry is not None and mtf_cache_key is not None:
            (
                eligible_bars_tuple,
                closed_corrupted,
                missing_bucket_count,
                has_live_source_corrupted,
                live_closed_source_tuple,
                next_corrupted_start_ts,
                entry_scoped_stamp,
            ) = cached_entry
            if entry_stamp is None or entry_scoped_stamp != entry_stamp:
                self._mtf_closed_bar_cache.pop(mtf_cache_key, None)
                cached_entry = None
            elif next_corrupted_start_ts is not None and horizon_utc > next_corrupted_start_ts:
                self._mtf_closed_bar_cache.pop(mtf_cache_key, None)
                cached_entry = None
            else:
                self._mtf_closed_bar_cache.move_to_end(mtf_cache_key)
                corrupted = closed_corrupted or has_live_source_corrupted

        if cached_entry is None:
            eligible_bars: list[OHLCVBar] = []
            closed_source: list[OHLCVBar] = []
            has_resample_issues = False
            used_source_key: StorageDatasetKey | None = None

            def _filter_closed_causal(
                bars: Sequence[OHLCVBar], tf_name: str
            ) -> list[OHLCVBar]:
                max_dur = 90000 if tf_name == "1d" else timeframe_seconds(tf_name)
                safe_cutoff = horizon_utc - max_dur
                return [
                    bar
                    for bar in bars
                    if bar.is_closed
                    and (
                        bar.time <= safe_cutoff
                        or (
                            bucket_bounds(bar.time, tf_name, root_symbol=root_symbol)[1]
                            <= horizon_utc
                        )
                    )
                ]

            if source_key is None or source_tf is None:
                raw_target = await _read_closed_bars(target_key, closed_limit + 4)
                eligible_bars = _filter_closed_causal(raw_target, norm_tf)[-closed_limit:]
            else:
                src_sec = max(1, timeframe_seconds(source_tf))
                dst_sec = max(1, timeframe_seconds(norm_tf))
                source_per_target = max(1, (dst_sec + src_sec - 1) // src_sec)
                source_limit = (closed_limit + 4) * source_per_target
                raw_source = await _read_closed_bars(source_key, source_limit)
                closed_source = _filter_closed_causal(raw_source, source_tf)
                source_exists = bool(closed_source)

                if source_exists:
                    used_source_key = source_key
                    resampled, issues, _ = await run_in_arbiter(
                        _resample_source_bars_with_issues,
                        closed_source,
                        source_tf=source_tf,
                        target_tf=norm_tf,
                        root_symbol=root_symbol,
                        include_provisional=False,
                        effective_cursor=horizon_utc if replay_cutoff_utc is not None else None,
                        now_utc=horizon_utc,
                        require_complete_buckets=require_complete_buckets,
                        causal_closed_bounds=True,
                        arbiter=self._arbiter,
                        op_default_class=PriorityClass.P1,
                    )
                    has_resample_issues = bool(issues)
                    eligible_bars = _filter_closed_causal(resampled, norm_tf)[-closed_limit:]
                else:
                    raw_target = await _read_closed_bars(target_key, closed_limit + 4)
                    eligible_bars = _filter_closed_causal(raw_target, norm_tf)[-closed_limit:]

            q_start = eligible_bars[0].time if len(eligible_bars) >= closed_limit else 0
            closed_quality_end = (
                expected_closed_end_utc
                if (expected_closed_end_utc is not None and expected_closed_end_utc < horizon_utc)
                else horizon_utc
            )
            next_corrupted_candidates: list[int] = []
            q_target = await self._compute_quality_metadata(
                key=target_key,
                start_ts=q_start,
                end_ts=horizon_utc,
                half_open=True,
                include_next_corrupted_start=replay_cutoff_utc is None,
                closed_end_ts=closed_quality_end,
            )
            if q_target.get("next_corrupted_start_ts") is not None:
                next_corrupted_candidates.append(int(q_target["next_corrupted_start_ts"]))
            target_closed_corrupted = bool(q_target["closed_has_corrupted"])
            target_overall_corrupted = bool(q_target["has_corrupted_coverage"])
            closed_corrupted = has_resample_issues or target_closed_corrupted
            has_live_source_corrupted = target_overall_corrupted and not target_closed_corrupted
            corrupted = has_resample_issues or target_overall_corrupted
            if used_source_key is not None:
                if not corrupted:
                    q_source = await self._compute_quality_metadata(
                        key=used_source_key,
                        start_ts=q_start,
                        end_ts=horizon_utc,
                        half_open=True,
                        include_next_corrupted_start=replay_cutoff_utc is None,
                        closed_end_ts=closed_quality_end,
                    )
                    if q_source.get("next_corrupted_start_ts") is not None:
                        next_corrupted_candidates.append(int(q_source["next_corrupted_start_ts"]))
                    source_closed_corrupted = bool(q_source["closed_has_corrupted"])
                    source_overall_corrupted = bool(q_source["has_corrupted_coverage"])
                    if source_closed_corrupted:
                        closed_corrupted = True
                    if source_overall_corrupted and not source_closed_corrupted:
                        has_live_source_corrupted = True
                    corrupted = corrupted or source_overall_corrupted
                else:
                    # Target is already overall-corrupted, so q_source is skipped to guarantee
                    # zero extra SQLite reads vs baseline; fail closed for closed_corrupted
                    # because the resample source's closed coverage was not verified.
                    closed_corrupted = True

            missing_bucket_count = (
                0
                if corrupted
                else await run_in_arbiter(
                    self._compute_mtf_missing_bucket_count,
                    eligible_bars,
                    timeframe=norm_tf,
                    root_symbol=root_symbol,
                    expected_closed_end_utc=expected_closed_end_utc,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P1,
                )
            )

            if (
                allow_forming
                and not corrupted
                and not is_native_live_tf
                and active_bucket_open_utc is not None
            ):
                t_open = active_bucket_open_utc
                _, t_end = bucket_bounds(t_open, norm_tf, root_symbol=root_symbol)
                if used_source_key is not None and source_tf == live_source_tf:
                    live_closed_source_tuple = tuple(
                        bar for bar in closed_source if t_open <= bar.time < t_end
                    )
                elif live_source_key is not None:
                    q_live = await self._compute_quality_metadata(
                        key=live_source_key,
                        start_ts=t_open,
                        end_ts=horizon_utc,
                        half_open=True,
                        include_next_corrupted_start=replay_cutoff_utc is None,
                    )
                    if q_live.get("next_corrupted_start_ts") is not None:
                        next_corrupted_candidates.append(int(q_live["next_corrupted_start_ts"]))
                    if bool(q_live["has_corrupted_coverage"]):
                        has_live_source_corrupted = True
                        corrupted = True
                        live_closed_source_tuple = ()
                    else:
                        cached_raw_entry = (
                            shared_raw_reads.get(
                                (contract_id, live_mode, live_source_tf, horizon_utc)
                            )
                            if shared_raw_reads is not None
                            else None
                        )
                        if cached_raw_entry is not None:
                            cached_limit, cached_task = cached_raw_entry
                            cached_bars = await cached_task
                            if len(cached_bars) < cached_limit or (
                                cached_bars and cached_bars[0].time <= t_open
                            ):
                                live_closed_source_tuple = tuple(
                                    bar
                                    for bar in cached_bars
                                    if t_open <= bar.time <= horizon_utc
                                )
                            else:
                                live_closed_source_tuple = tuple(
                                    await self._parquet_store.read_bars(
                                        live_source_key,
                                        start_ts=t_open,
                                        end_ts=horizon_utc,
                                        include_provisional=False,
                                        limit=None,
                                    )
                                )
                        else:
                            live_closed_source_tuple = tuple(
                                await self._parquet_store.read_bars(
                                    live_source_key,
                                    start_ts=t_open,
                                    end_ts=horizon_utc,
                                    include_provisional=False,
                                    limit=None,
                                )
                            )

            eligible_bars_tuple = tuple(eligible_bars)
            next_corrupted_start_ts = (
                min(next_corrupted_candidates) if next_corrupted_candidates else None
            )
            if mtf_cache_key is not None and entry_stamp is not None:
                post_entry_stamp = self._coordinator.capture_scoped_stamp(mtf_scoped_keys)
                if post_entry_stamp == entry_stamp:
                    self._mtf_closed_bar_cache[mtf_cache_key] = (
                        eligible_bars_tuple,
                        closed_corrupted,
                        missing_bucket_count,
                        has_live_source_corrupted,
                        live_closed_source_tuple,
                        next_corrupted_start_ts,
                        entry_stamp,
                    )
                    self._mtf_closed_bar_cache.move_to_end(mtf_cache_key)
                    while len(self._mtf_closed_bar_cache) > _MTF_CLOSED_BAR_CACHE_MAX_ENTRIES:
                        self._mtf_closed_bar_cache.popitem(last=False)

        target_open_bar: OHLCVBar | None = None
        if allow_forming and not corrupted:
            if is_native_live_tf:
                target_open_bar = snap_open_bar
            elif active_bucket_open_utc is not None:
                target_open_bar = assemble_custom_forming_bar(
                    tf=norm_tf,
                    live_source_tf=live_source_tf,
                    row_capture_utc=horizon_utc,
                    root_symbol=root_symbol,
                    closed_source_bars=live_closed_source_tuple,
                    source_open=snap_source_open,
                )

            # 4-case supersession & rollover guard.
            if (
                target_open_bar is not None
                and eligible_bars_tuple
                and eligible_bars_tuple[-1].time >= target_open_bar.time
            ):
                target_open_bar = None
            if target_open_bar is not None and (
                target_open_bar.time != bucket_open_utc(horizon_utc, norm_tf)
                or target_open_bar.is_closed
                or is_bar_closed(
                    target_open_bar.time,
                    norm_tf,
                    horizon_utc,
                    root_symbol=root_symbol,
                )
            ):
                target_open_bar = None
            if target_open_bar is not None and expected_closed_end_utc is not None:
                last_closed_close_utc = (
                    bucket_bounds(eligible_bars_tuple[-1].time, norm_tf, root_symbol=root_symbol)[1]
                    if eligible_bars_tuple
                    else None
                )
                if (
                    last_closed_close_utc is None
                    or last_closed_close_utc < expected_closed_end_utc
                ):
                    target_open_bar = None

        return TrendMagicMtfTimeframeInput(
            timeframe=norm_tf,
            closed_bars=eligible_bars_tuple,
            forming_bar=target_open_bar,
            expected_closed_end_utc=expected_closed_end_utc,
            missing_bucket_count=missing_bucket_count,
            corrupted=corrupted,
            closed_corrupted=closed_corrupted,
            root_symbol=root_symbol,
        )

    async def _load_trend_magic_mtf_inputs(
        self,
        *,
        rule: TrendMagicDetectionRule,
        contract_id: str,
        root_symbol: str,
        live_mode: bool,
        replay_cutoff_utc: int | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close",
        cache: (
            dict[tuple[str, bool, str, int, int | None, bool, bool], TrendMagicMtfTimeframeInput]
            | None
        ) = None,
        forming_snapshot: Mapping[str, OHLCVBar] | None = None,
        now_utc: int | None = None,
    ) -> dict[str, TrendMagicMtfTimeframeInput]:
        eff_now_utc = now_utc if now_utc is not None else self._now_utc()
        closed_limit = min(
            self._settings.agent_sandbox_max_bars,
            max(_DEFAULT_BAR_LIMIT, max(rule.cci_period, rule.atr_period) + 200),
        )
        require_complete_buckets = True
        include_forming = (replay_cutoff_utc is None) and (confirmation_timing == "intrabar")
        mtf_inputs: dict[str, TrendMagicMtfTimeframeInput] = {}
        pending_loads: list[tuple[str, tuple[str, bool, str, int, int | None, bool, bool]]] = []
        seen_keys: set[tuple[str, bool, str, int, int | None, bool, bool]] = set()
        for raw_tf in rule.mtf_timeframes:
            norm_tf = normalize_timeframe(raw_tf)
            cache_key = (
                contract_id,
                live_mode,
                norm_tf,
                closed_limit,
                replay_cutoff_utc,
                require_complete_buckets,
                include_forming,
            )
            if cache is not None and cache_key in cache:
                mtf_inputs[norm_tf] = cache[cache_key]
                continue
            if cache_key not in seen_keys:
                seen_keys.add(cache_key)
                pending_loads.append((norm_tf, cache_key))

        if pending_loads:
            dataset_max_limits: dict[str, int] = {}
            for norm_tf, _ in pending_loads:
                dataset_max_limits[norm_tf] = max(
                    dataset_max_limits.get(norm_tf, 0), closed_limit + 4
                )
                src_tf = resolve_resample_source(norm_tf)
                if src_tf is not None:
                    src_sec = max(1, timeframe_seconds(src_tf))
                    dst_sec = max(1, timeframe_seconds(norm_tf))
                    per_target = max(1, (dst_sec + src_sec - 1) // src_sec)
                    src_lim = (closed_limit + 4) * per_target
                    dataset_max_limits[src_tf] = max(
                        dataset_max_limits.get(src_tf, 0), src_lim
                    )
            shared_raw_reads: dict[
                tuple[str, bool, str, int], tuple[int, asyncio.Task[list[OHLCVBar]]]
            ] = {}

            async def _load_one_tf(norm_tf: str) -> TrendMagicMtfTimeframeInput:
                try:
                    return await self._load_trend_magic_mtf_bars_for_tf(
                        contract_id=contract_id,
                        root_symbol=root_symbol,
                        live_mode=live_mode,
                        timeframe=norm_tf,
                        closed_limit=closed_limit,
                        replay_cutoff_utc=replay_cutoff_utc,
                        require_complete_buckets=require_complete_buckets,
                        include_forming=include_forming,
                        shared_raw_reads=shared_raw_reads,
                        dataset_max_limits=dataset_max_limits,
                        forming_snapshot=forming_snapshot,
                        now_utc=eff_now_utc,
                    )
                except (asyncio.CancelledError, ExecutorOverloadError):
                    raise
                except Exception as exc:
                    logger.warning(
                        "Trend Magic MTF load failed for contract=%s tf=%s: %s",
                        contract_id,
                        norm_tf,
                        exc,
                    )
                    return TrendMagicMtfTimeframeInput(
                        timeframe=norm_tf,
                        closed_bars=(),
                        corrupted=True,
                        closed_corrupted=True,
                    )

            results = await asyncio.gather(
                *(_load_one_tf(norm_tf) for norm_tf, _ in pending_loads)
            )
            for (norm_tf, cache_key), loaded in zip(pending_loads, results, strict=True):
                if cache is not None:
                    cache[cache_key] = loaded
                mtf_inputs[norm_tf] = loaded
        return mtf_inputs

    async def _evaluate_rule_spec_for_pane(
        self,
        *,
        parsed: RuleSpec,
        pane_snapshot: Mapping[str, Any],
        contract_id: str,
        effective_cursor: int | None,
        confirmation_timing: Literal["on_bar_close", "intrabar"],
        limit: int | None,
        resample_from: str | None,
        indicator_id: str | None = None,
        include_mtf_table: bool = True,
    ) -> tuple[dict[str, Any], int]:
        inst = get_instrument_spec(pane_snapshot["root_symbol"])
        if isinstance(parsed.detection_rule, Bt7hDetectionRule):
            tail_405m, initial_state, history_truncated = await self._prepare_bt7h_eval_inputs(
                contract_id=contract_id,
                root_symbol=pane_snapshot["root_symbol"],
                live_mode=bool(pane_snapshot["live_mode"]),
                effective_cursor=effective_cursor,
                limit=limit,
            )
            right_edge_ts, anchor_ref_price = await self._resolve_pane_right_edge_anchor(
                pane_snapshot=pane_snapshot,
                contract_id=contract_id,
                effective_cursor=effective_cursor,
                confirmation_timing=confirmation_timing,
                resample_from=resample_from,
            )
            eff_right_edge = self._fallback_right_edge_time(
                right_edge_ts,
                tail_405m,
                effective_cursor,
                initial_state=initial_state,
            )
            eff_ref_price = (
                anchor_ref_price
                if anchor_ref_price is not None
                else (float(tail_405m[-1].close) if tail_405m else None)
            )
            raw_outputs = await run_in_arbiter(
                evaluate_rule_spec,
                parsed,
                tail_405m,
                tick_size=inst.tick_size,
                htf_bars=tail_405m,
                right_edge_time_utc=eff_right_edge,
                reference_price=eff_ref_price,
                provider="topstepx",
                live_mode=bool(pane_snapshot["live_mode"]),
                contract_id=contract_id,
                root_symbol=pane_snapshot["root_symbol"],
                initial_state=initial_state,
                history_truncated=history_truncated,
                arbiter=self._arbiter,
                op_default_class=PriorityClass.P1,
            )
            return raw_outputs, len(tail_405m)

        bars = await self._load_causal_bars_for_indicator(
            pane_snapshot=pane_snapshot,
            contract_id=contract_id,
            effective_cursor=effective_cursor,
            confirmation_timing=confirmation_timing,
            limit=limit,
            resample_from=resample_from,
        )
        if isinstance(parsed.detection_rule, TrendMagicDetectionRule):
            tm_rule = parsed.detection_rule
            pane_tf = str(pane_snapshot["timeframe"])
            root_symbol = str(pane_snapshot["root_symbol"])
            live_mode = bool(pane_snapshot["live_mode"])
            replay_cutoff_utc = self._resolve_replay_cutoff_utc(
                effective_cursor,
                pane_timeframe=pane_tf,
                root_symbol=root_symbol,
            )
            eval_now = self._now_utc()
            horizon_utc = (
                replay_cutoff_utc if replay_cutoff_utc is not None else eval_now
            )
            mtf_inputs = (
                await self._load_trend_magic_mtf_inputs(
                    rule=tm_rule,
                    contract_id=contract_id,
                    root_symbol=root_symbol,
                    live_mode=live_mode,
                    replay_cutoff_utc=replay_cutoff_utc,
                    confirmation_timing=confirmation_timing,
                    now_utc=eval_now,
                )
                if tm_rule.show_mtf_table and include_mtf_table
                else None
            )
            raw_outputs = await run_in_arbiter(
                evaluate_rule_spec,
                parsed,
                bars,
                tick_size=inst.tick_size,
                live_mode=live_mode,
                contract_id=contract_id,
                root_symbol=root_symbol,
                mtf_inputs=mtf_inputs,
                indicator_id=indicator_id,
                pane_timeframe=pane_tf,
                playback_mode="replay" if effective_cursor is not None else "live",
                replay_cursor_time=effective_cursor,
                replay_cutoff_utc=replay_cutoff_utc,
                as_of_time=horizon_utc,
                arbiter=self._arbiter,
                op_default_class=PriorityClass.P1,
            )
            return raw_outputs, len(bars)

        raw_outputs = await run_in_arbiter(
            evaluate_rule_spec,
            parsed,
            bars,
            tick_size=inst.tick_size,
            arbiter=self._arbiter,
            op_default_class=PriorityClass.P1,
        )
        return raw_outputs, len(bars)

    async def run_indicator_preview(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        tier: Literal["rule_spec", "custom_code"] = "rule_spec",
        rule_spec: Mapping[str, Any] | None = None,
        code: str | None = None,
        params: Mapping[str, Any] | None = None,
        confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close",
        repaint_allowed: bool = False,
        spec_digest: str | None = None,
        contract_id: str | None = None,
        limit: int | None = None,
        resample_from: str | None = None,
        replay_cursor_time: int | None = None,
        include_mtf_table: bool = True,
    ) -> dict[str, Any]:
        """Execute validated Tier 1 or Tier 2 indicator over causal bars (mandatory gate)."""
        self._require_enabled()
        self._require_healthy_storage()
        try:
            parsed, norm_code, clean_params, eff_timing, _, computed_digest = (
                self._prepare_indicator_input(
                    tier=tier,
                    rule_spec=rule_spec,
                    code=code,
                    params=params,
                    confirmation_timing=confirmation_timing,
                    repaint_allowed=repaint_allowed,
                )
            )
        except SandboxValidationError as exc:
            raise ValueError(str(exc)) from exc

        if spec_digest is not None and spec_digest != computed_digest:
            raise IndicatorWorkflowOrderError(
                "Supplied spec_digest does not match indicator specification"
            )
        if computed_digest not in self._validated_digests:
            raise IndicatorWorkflowOrderError(
                "Indicator must pass validate_indicator before run_indicator_preview"
            )

        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                contract_id=contract_id,
                replay_cursor_time=replay_cursor_time,
            )
            pane_snapshot = pane.to_dict()
            scope_key = self._pane_scope_key(norm_ws, pane, eff_contract)
            initial_state = (pane.scope_key(), pane.playback_mode, pane.replay_cursor_time)

        if eff_contract is None:
            raise ValueError(
                f"Pane {pane_snapshot['pane_id']!r} has no resolved contract_id "
                "for indicator preview"
            )
        admission_epoch = await self._require_no_startup_pending_fences(
            eff_contract, bool(pane_snapshot["live_mode"])
        )

        if tier == "rule_spec":
            if parsed is None:
                raise ValueError("rule_spec is required when tier='rule_spec'")
            raw_outputs, evaluated_bar_count = await self._evaluate_rule_spec_for_pane(
                parsed=parsed,
                pane_snapshot=pane_snapshot,
                contract_id=eff_contract,
                effective_cursor=eff_cursor,
                confirmation_timing=eff_timing,
                limit=limit,
                resample_from=resample_from,
                include_mtf_table=include_mtf_table,
            )
        else:
            if norm_code is None:
                raise ValueError("code is required when tier='custom_code'")
            bars = await self._load_causal_bars_for_indicator(
                pane_snapshot=pane_snapshot,
                contract_id=eff_contract,
                effective_cursor=eff_cursor,
                confirmation_timing=eff_timing,
                limit=limit,
                resample_from=resample_from,
            )
            inst = get_instrument_spec(pane_snapshot["root_symbol"])
            raw_outputs = await self._sandbox_runner.run_custom_indicator(
                norm_code,
                bars,
                clean_params,
                inst,
                max_allowed_time=eff_cursor,
            )
            raw_outputs["drawing_candidates"] = []
            evaluated_bar_count = len(bars)

        replay_cutoff_utc = self._resolve_replay_cutoff_utc(
            eff_cursor,
            pane_timeframe=str(pane_snapshot["timeframe"]),
            root_symbol=str(pane_snapshot["root_symbol"]),
        )
        filtered = _filter_outputs_at_cursor(
            raw_outputs,
            eff_cursor,
            pane=pane_snapshot,
            contract_id=eff_contract,
            expected_cutoff_utc=replay_cutoff_utc,
        )
        await self._verify_publication_fence(
            eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
        )
        preview_token = f"prev-{uuid.uuid4().hex[:16]}"
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            cur_pane = ws.panes.get(pane_snapshot["pane_id"])
            if cur_pane is None or (
                cur_pane.scope_key(),
                cur_pane.playback_mode,
                cur_pane.replay_cursor_time,
            ) != initial_state:
                raise IndicatorWorkflowOrderError(
                    "Pane context or replay cursor changed while computing indicator; "
                    "re-run preview"
                )
            self._record_previewed_spec(
                scope_key,
                computed_digest,
                {
                    "preview_token": preview_token,
                    "spec_digest": computed_digest,
                    "tier": tier,
                    "created_at_utc": self._now_utc(),
                },
            )
        await self._verify_publication_fence(
            eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
        )
        preview_resp: dict[str, Any] = {
            "preview_token": preview_token,
            "spec_digest": computed_digest,
            "tier": tier,
            "detection_kind": (parsed.detection_rule.kind if parsed is not None else None),
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "root_symbol": pane_snapshot["root_symbol"],
            "contract_id": eff_contract,
            "timeframe": pane_snapshot["timeframe"],
            "bar_count": evaluated_bar_count,
            "replay_cursor_time": eff_cursor,
            "replay_cutoff_utc": replay_cutoff_utc,
            "lines": filtered["lines"],
            "markers": filtered["markers"],
            "boxes": filtered["boxes"],
            "drawing_candidates": list(raw_outputs.get("drawing_candidates", [])),
        }
        if "tables" in filtered:
            preview_resp["tables"] = filtered["tables"]
        if "history_truncated" in filtered:
            preview_resp["history_truncated"] = filtered["history_truncated"]
        return preview_resp

    async def apply_indicator(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        tier: Literal["rule_spec", "custom_code"] = "rule_spec",
        rule_spec: Mapping[str, Any] | None = None,
        code: str | None = None,
        params: Mapping[str, Any] | None = None,
        confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close",
        repaint_allowed: bool = False,
        spec_digest: str | None = None,
        preview_token: str | None = None,
        indicator_id: str | None = None,
        name: str | None = None,
        expected_revision: int | None = None,
        idempotency_key: str | None = None,
        contract_id: str | None = None,
        limit: int | None = None,
        resample_from: str | None = None,
        replay_cursor_time: int | None = None,
        include_mtf_table: bool = True,
    ) -> dict[str, Any]:
        """Apply a previously validated and previewed indicator onto target pane."""
        self._require_enabled()
        self._require_healthy_storage()
        try:
            parsed, norm_code, clean_params, eff_timing, eff_repaint, computed_digest = (
                self._prepare_indicator_input(
                    tier=tier,
                    rule_spec=rule_spec,
                    code=code,
                    params=params,
                    confirmation_timing=confirmation_timing,
                    repaint_allowed=repaint_allowed,
                )
            )
        except SandboxValidationError as exc:
            raise ValueError(str(exc)) from exc

        if spec_digest is not None and spec_digest != computed_digest:
            raise IndicatorWorkflowOrderError(
                "Supplied spec_digest does not match indicator specification"
            )

        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_contract, eff_cursor = self._resolve_target_pane(
                ws,
                pane_id=pane_id,
                contract_id=contract_id,
                replay_cursor_time=replay_cursor_time,
            )
            pane_snapshot = pane.to_dict()
            scope_key = self._pane_scope_key(norm_ws, pane, eff_contract)
            initial_state = (pane.scope_key(), pane.playback_mode, pane.replay_cursor_time)

        preview_entry = self._previewed_specs.get((scope_key, computed_digest))
        if preview_entry is None:
            raise IndicatorWorkflowOrderError(
                "Indicator must pass run_indicator_preview on the target pane "
                "before apply_indicator"
            )
        if preview_token is not None and preview_token != preview_entry["preview_token"]:
            raise IndicatorWorkflowOrderError(
                "preview_token does not match latest preview for this specification"
            )
        if eff_contract is None:
            raise ValueError(
                f"Pane {pane_snapshot['pane_id']!r} has no resolved contract_id for apply_indicator"
            )
        admission_epoch = await self._require_no_startup_pending_fences(
            eff_contract, bool(pane_snapshot["live_mode"])
        )

        raw_ind_id = (
            indicator_id
            or (parsed.indicator_id if parsed is not None else None)
            or f"ind-{computed_digest[:12]}"
        )
        eff_ind_id = _validate_identifier(raw_ind_id, _INDICATOR_ID_RE, "indicator_id")
        replay_cutoff_utc = self._resolve_replay_cutoff_utc(
            eff_cursor,
            pane_timeframe=str(pane_snapshot["timeframe"]),
            root_symbol=str(pane_snapshot["root_symbol"]),
        )

        if tier == "rule_spec":
            if parsed is None:
                raise ValueError("rule_spec is required when tier='rule_spec'")
            raw_outputs, _ = await self._evaluate_rule_spec_for_pane(
                parsed=parsed,
                pane_snapshot=pane_snapshot,
                contract_id=eff_contract,
                effective_cursor=eff_cursor,
                confirmation_timing=eff_timing,
                limit=limit,
                resample_from=resample_from,
                indicator_id=eff_ind_id,
                include_mtf_table=include_mtf_table,
            )
            if parsed.mode == "one_off_draw":
                if expected_revision is None:
                    raise ValueError(
                        "expected_revision is required when applying mode='one_off_draw'"
                    )
                async with self._workspace_lock(norm_ws):
                    ws = await self._ensure_workspace(norm_ws)
                    cur_pane = ws.panes.get(pane_snapshot["pane_id"])
                    if cur_pane is None or (
                        cur_pane.scope_key(),
                        cur_pane.playback_mode,
                        cur_pane.replay_cursor_time,
                    ) != initial_state:
                        raise IndicatorWorkflowOrderError(
                            "Pane context or replay cursor changed while computing indicator; "
                            "re-run preview"
                        )
                candidates = list(raw_outputs.get("drawing_candidates", []))
                if not candidates:
                    scope = await self._command_service.list_scope_drawings(
                        pane_snapshot["root_symbol"],
                        contract_id=eff_contract,
                        pane_id=pane_snapshot["pane_id"],
                    )
                    drawings = scope["drawings"]
                    if eff_cursor is not None:
                        drawings = [
                            d for d in drawings if _is_object_visible_at_cursor(d, eff_cursor)
                        ]
                    await self._verify_publication_fence(
                        eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
                    )
                    return {
                        "applied": True,
                        "mode": "one_off_draw",
                        "tier": tier,
                        "spec_digest": computed_digest,
                        "pane_id": pane_snapshot["pane_id"],
                        "replay_cutoff_utc": replay_cutoff_utc,
                        "affected_ids": [],
                        "scope_revision": scope["scope_revision"],
                        "drawings": drawings,
                    }

                ops = [
                    BatchOperation(action="create", drawing=dict(cand), created_by="agent")
                    for cand in candidates
                ]
                cmd = DrawingCommandRequest(
                    action="batch",
                    expected_revision=expected_revision,
                    idempotency_key=idempotency_key,
                    contract_id=eff_contract,
                    pane_id=pane_snapshot["pane_id"],
                    created_by="agent",
                    operations=ops,
                )
                await self._verify_publication_fence(
                    eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
                )
                cmd_res = await self._command_service.execute_command(
                    pane_snapshot["root_symbol"],
                    cmd,
                )
                try:
                    await self._verify_publication_fence(
                        eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
                    )
                except DataQualityError:
                    if not cmd_res.get("deduplicated"):
                        with contextlib.suppress(Exception):
                            await self._command_service.undo(
                                pane_snapshot["root_symbol"],
                                contract_id=eff_contract,
                                pane_id=pane_snapshot["pane_id"],
                                expected_revision=int(cmd_res["scope_revision"]),
                                actor="agent",
                            )
                    raise
                if eff_cursor is not None:
                    cmd_res["drawings"] = [
                        d
                        for d in cmd_res["drawings"]
                        if _is_object_visible_at_cursor(d, eff_cursor)
                    ]
                return {
                    "applied": True,
                    "mode": "one_off_draw",
                    "tier": tier,
                    "spec_digest": computed_digest,
                    "pane_id": pane_snapshot["pane_id"],
                    "replay_cutoff_utc": replay_cutoff_utc,
                    "affected_ids": cmd_res["affected_ids"],
                    "scope_revision": cmd_res["scope_revision"],
                    "deduplicated": cmd_res["deduplicated"],
                    "drawings": cmd_res["drawings"],
                }
        else:
            if norm_code is None:
                raise ValueError("code is required when tier='custom_code'")
            bars = await self._load_causal_bars_for_indicator(
                pane_snapshot=pane_snapshot,
                contract_id=eff_contract,
                effective_cursor=eff_cursor,
                confirmation_timing=eff_timing,
                limit=limit,
                resample_from=resample_from,
            )
            inst = get_instrument_spec(pane_snapshot["root_symbol"])
            raw_outputs = await self._sandbox_runner.run_custom_indicator(
                norm_code,
                bars,
                clean_params,
                inst,
                max_allowed_time=eff_cursor,
            )

        filtered = _filter_outputs_at_cursor(
            raw_outputs,
            eff_cursor,
            pane=pane_snapshot,
            contract_id=eff_contract,
            expected_cutoff_utc=replay_cutoff_utc,
        )
        await self._verify_publication_fence(
            eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
        )
        eff_name = (
            name.strip()
            if isinstance(name, str) and name.strip()
            else (parsed.name if parsed is not None else f"Custom Indicator ({eff_ind_id})")
        )
        applied_ts = self._now_utc()

        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane = ws.panes.get(pane_snapshot["pane_id"])
            if pane is None:
                raise PaneNotFoundError(
                    f"Pane {pane_snapshot['pane_id']!r} no longer exists"
                )
            if (pane.scope_key(), pane.playback_mode, pane.replay_cursor_time) != initial_state:
                raise IndicatorWorkflowOrderError(
                    "Pane context or replay cursor changed while computing indicator; "
                    "re-run preview"
                )
            await self._verify_publication_fence(
                eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
            )
            pane_ind_map = ws.active_indicators.setdefault(pane.pane_id, {})
            had_prev_ind = eff_ind_id in pane_ind_map
            prev_ind_record = pane_ind_map.get(eff_ind_id)
            prev_ctx_rev = ws.context_revision
            prev_updated_at = ws.updated_at_utc

            def _restore_in_memory_ind() -> None:
                if had_prev_ind and prev_ind_record is not None:
                    pane_ind_map[eff_ind_id] = prev_ind_record
                else:
                    pane_ind_map.pop(eff_ind_id, None)
                ws.context_revision = prev_ctx_rev
                ws.updated_at_utc = prev_updated_at

            record = ActiveIndicatorRecord(
                indicator_id=eff_ind_id,
                name=eff_name,
                tier=tier,
                spec_digest=computed_digest,
                confirmation_timing=eff_timing,
                repaint_allowed=eff_repaint,
                rule_spec=parsed,
                code=norm_code,
                params=clean_params,
                cached_outputs=filtered,
                applied_at_utc=applied_ts,
                scope_key=pane.scope_key(),
                resolved_contract_id=eff_contract,
                evaluated_timeframe=pane.timeframe,
                evaluated_replay_cursor_time=eff_cursor,
            )
            pane_ind_map[eff_ind_id] = record
            persisted_outputs: dict[str, Any] = {"lines": [], "markers": [], "boxes": []}
            if tier == "custom_code":
                try:
                    encoded_outputs = json.dumps(
                        filtered, allow_nan=False, separators=(",", ":")
                    )
                    if len(encoded_outputs.encode("utf-8")) <= _MAX_PERSISTED_CUSTOM_OUTPUT_BYTES:
                        persisted_outputs = filtered
                except (TypeError, ValueError):
                    persisted_outputs = {"lines": [], "markers": [], "boxes": []}

            def _sqlite_payload_for(rec: ActiveIndicatorRecord) -> dict[str, Any]:
                rec_outputs: dict[str, Any] = (
                    persisted_outputs if rec is record else (rec.cached_outputs or {})
                )
                return {
                    "indicator_id": rec.indicator_id,
                    "name": rec.name,
                    "tier": rec.tier,
                    "spec_digest": rec.spec_digest,
                    "confirmation_timing": rec.confirmation_timing,
                    "repaint_allowed": rec.repaint_allowed,
                    "rule_spec": (
                        rec.rule_spec.model_dump(mode="json")
                        if rec.rule_spec is not None
                        else None
                    ),
                    "code": rec.code,
                    "params": dict(rec.params),
                    "cached_outputs": rec_outputs,
                    "scope": list(rec.scope_key),
                    "resolved_contract_id": rec.resolved_contract_id,
                    "applied_at_utc": rec.applied_at_utc,
                }

            try:
                active_list = await self._evaluate_active_indicators_for_pane(
                    ws,
                    pane,
                    effective_cursor=eff_cursor,
                    include_mtf_table=False,
                )
                await self._verify_publication_fence(
                    eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
                )
            except Exception:
                _restore_in_memory_ind()
                raise

            await self._sqlite_store.upsert_agent_indicator(
                norm_ws,
                pane.pane_id,
                _sqlite_payload_for(record),
            )
            ws.context_revision += 1
            ws.updated_at_utc = applied_ts
            context_rev = ws.context_revision
            try:
                await self._verify_publication_fence(
                    eff_contract, bool(pane_snapshot["live_mode"]), admission_epoch
                )
            except Exception:
                _restore_in_memory_ind()
                with contextlib.suppress(Exception):
                    if had_prev_ind and prev_ind_record is not None:
                        await self._sqlite_store.upsert_agent_indicator(
                            norm_ws,
                            pane.pane_id,
                            _sqlite_payload_for(prev_ind_record),
                        )
                    else:
                        await self._sqlite_store.delete_agent_indicator(
                            norm_ws, pane.pane_id, eff_ind_id
                        )
                raise
        broadcast_payload = {
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "context_revision": context_rev,
            "indicators": active_list,
        }
        if self._broadcaster is not None:
            self._broadcaster.publish_agent_indicators_update(broadcast_payload)

        apply_resp: dict[str, Any] = {
            "applied": True,
            "mode": "live_indicator",
            "indicator_id": eff_ind_id,
            "name": eff_name,
            "tier": tier,
            "detection_kind": (parsed.detection_rule.kind if parsed is not None else None),
            "spec_digest": computed_digest,
            "workspace_id": norm_ws,
            "pane_id": pane_snapshot["pane_id"],
            "context_revision": context_rev,
            "replay_cursor_time": eff_cursor,
            "replay_cutoff_utc": replay_cutoff_utc,
            "outputs": filtered,
        }
        if parsed is not None and isinstance(parsed.detection_rule, TrendMagicDetectionRule):
            apply_resp["mtf_table_spec"] = _build_mtf_table_spec(parsed.detection_rule)
        return apply_resp

    async def remove_indicator(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        indicator_id: str,
    ) -> dict[str, Any]:
        """Remove an active indicator from a pane and broadcast updated indicator list."""
        self._require_enabled()
        eff_ind_id = _validate_identifier(indicator_id, _INDICATOR_ID_RE, "indicator_id")
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")

        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, _, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_inds = ws.active_indicators.get(pane.pane_id, {})
            if eff_ind_id not in pane_inds:
                raise IndicatorNotFoundError(
                    f"Indicator {eff_ind_id!r} not found on pane {pane.pane_id!r}"
                )
            pane_inds.pop(eff_ind_id)
            await self._sqlite_store.delete_agent_indicator(
                norm_ws, pane.pane_id, eff_ind_id
            )
            ws.context_revision += 1
            ws.updated_at_utc = self._now_utc()
            context_rev = ws.context_revision
            active_list = await self._evaluate_active_indicators_for_pane(
                ws,
                pane,
                effective_cursor=eff_cursor,
                include_mtf_table=False,
            )

        broadcast_payload = {
            "workspace_id": norm_ws,
            "pane_id": pane.pane_id,
            "context_revision": context_rev,
            "indicators": active_list,
        }
        if self._broadcaster is not None:
            self._broadcaster.publish_agent_indicators_update(broadcast_payload)

        return {
            "removed": True,
            "indicator_id": eff_ind_id,
            "workspace_id": norm_ws,
            "pane_id": pane.pane_id,
            "context_revision": context_rev,
            "indicators": active_list,
        }

    def _collect_relevant_keys_with_cutoffs(
        self,
        records: Sequence[ActiveIndicatorRecord],
        pane_snapshot: Mapping[str, Any],
        *,
        effective_cursor: int | None,
        replay_cutoff_utc: int | None,
        include_mtf_table: bool,
        now_utc: int,
        tables_only: bool = False,
    ) -> list[tuple[StorageDatasetKey, int | None]]:
        eff_cid = (
            str(pane_snapshot["contract_id"])
            if pane_snapshot.get("contract_id") is not None
            else None
        )
        live_mode = bool(pane_snapshot["live_mode"])
        root_symbol = str(pane_snapshot["root_symbol"])
        pane_tf = str(pane_snapshot["timeframe"])
        cutoffs_by_key: dict[StorageDatasetKey, int | None] = {}

        def _add_key(k: StorageDatasetKey, cutoff: int | None) -> None:
            if k not in cutoffs_by_key:
                cutoffs_by_key[k] = cutoff
            elif cutoff is None or cutoffs_by_key[k] is None:
                cutoffs_by_key[k] = None
            else:
                cutoffs_by_key[k] = max(cutoffs_by_key[k], cutoff)

        def _add_pane_keys(cid_val: str) -> None:
            _add_key(
                StorageDatasetKey("topstepx", live_mode, cid_val, pane_tf),
                replay_cutoff_utc,
            )
            pane_src = resolve_resample_source(pane_tf)
            if pane_src is not None:
                _add_key(
                    StorageDatasetKey("topstepx", live_mode, cid_val, pane_src),
                    replay_cutoff_utc,
                )

        for rec in records:
            cid = eff_cid or rec.resolved_contract_id
            if cid is None:
                continue
            if rec.tier == "rule_spec" and rec.rule_spec is not None:
                rule = rec.rule_spec.detection_rule
                if isinstance(rule, Bt7hDetectionRule):
                    for k, c in self._bt7h_relevant_keys(
                        contract_id=cid,
                        root_symbol=root_symbol,
                        live_mode=live_mode,
                        effective_cursor=effective_cursor,
                        now_utc=now_utc,
                    ):
                        _add_key(k, c)
                    if not tables_only:
                        _add_pane_keys(cid)
                        for src_tf in ("15m", "5m", "1m"):
                            _add_key(
                                StorageDatasetKey("topstepx", live_mode, cid, src_tf),
                                replay_cutoff_utc,
                            )
                elif isinstance(rule, TrendMagicDetectionRule):
                    if not tables_only:
                        _add_pane_keys(cid)
                    if rule.show_mtf_table and include_mtf_table:
                        horizon_utc = (
                            replay_cutoff_utc if replay_cutoff_utc is not None else now_utc
                        )
                        closed_cutoff = (
                            replay_cutoff_utc
                            if replay_cutoff_utc is not None
                            else horizon_utc + 1
                        )
                        for raw_tf in rule.mtf_timeframes:
                            norm_tf = normalize_timeframe(raw_tf)
                            _add_key(
                                StorageDatasetKey("topstepx", live_mode, cid, norm_tf),
                                closed_cutoff,
                            )
                            source_tf = resolve_resample_source(norm_tf)
                            if source_tf is not None:
                                _add_key(
                                    StorageDatasetKey("topstepx", live_mode, cid, source_tf),
                                    closed_cutoff,
                                )
                            live_source_tf = resolve_live_stream_timeframe(norm_tf)
                            if (
                                replay_cutoff_utc is None
                                and rec.confirmation_timing == "intrabar"
                                and norm_tf not in LIVE_AGGREGATION_TIMEFRAMES
                            ):
                                _add_key(
                                    StorageDatasetKey("topstepx", live_mode, cid, live_source_tf),
                                    None,
                                )
                else:
                    _add_pane_keys(cid)
            else:
                _add_pane_keys(cid)

        return sorted(
            cutoffs_by_key.items(),
            key=lambda kv: (kv[0].provider, kv[0].live_mode, kv[0].contract_id, kv[0].timeframe),
        )

    def _capture_forming_state(
        self,
        contract_id: str | None,
        live_mode: bool,
    ) -> tuple[dict[str, OHLCVBar] | None, int]:
        if contract_id is None or self._forming_snapshot_provider is None:
            return None, 0
        bars, rev = self._forming_snapshot_provider(contract_id, live_mode)
        return dict(bars), int(rev)

    def _is_forming_rev_unchanged(
        self,
        contract_id: str | None,
        live_mode: bool,
        expected_rev: int,
    ) -> bool:
        if contract_id is None or self._forming_rev_provider is None:
            return True
        return int(self._forming_rev_provider(contract_id, live_mode)) == expected_rev

    @staticmethod
    def _derive_status_by_indicator_id(
        indicators: Sequence[Mapping[str, Any]],
    ) -> dict[str, Literal["ok", "corrupted", "unavailable"]]:
        status_map: dict[str, Literal["ok", "corrupted", "unavailable"]] = {}
        for ind in indicators:
            ind_id = str(ind["indicator_id"])
            outputs = ind.get("outputs") or {}
            tables = outputs.get("tables") or []
            if tables:
                rows = [row for tbl in tables for row in (tbl.get("rows") or [])]
                if any(row.get("status") == "corrupted" for row in rows):
                    status_map[ind_id] = "corrupted"
                elif rows and all(
                    row.get("status") in {"no_data", "incomplete", "stale"} for row in rows
                ):
                    status_map[ind_id] = "unavailable"
                else:
                    status_map[ind_id] = "ok"
            else:
                status_map[ind_id] = "ok"
        return status_map

    async def _compute_indicators_snapshot(
        self,
        *,
        norm_ws: str,
        pane_id: str | None = None,
        show_closed_bt7h: bool | None = None,
        include_mtf_table: bool = True,
        trigger: Literal["interactive", "forming"] | None = None,
        expected_producer_epoch: int | None = None,
    ) -> dict[str, Any]:
        self._require_healthy_storage()
        lane_class = PriorityClass.P3 if trigger == "forming" else PriorityClass.P1
        with with_offload_class(lane_class):
            max_attempts = 3
            last_initial_rev = 0
            last_current_rev = 0
            saw_revision_conflict = False
            saw_coherence_failure = False
            for attempt in range(max_attempts):
                async with self._workspace_lock(norm_ws):
                    ws = await self._ensure_workspace(norm_ws)
                    pane, eff_cid, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
                    replay_cutoff_utc = self._resolve_replay_cutoff_utc(
                        eff_cursor,
                        pane_timeframe=pane.timeframe,
                        root_symbol=pane.root_symbol,
                    )
                    pane_records = ws.active_indicators.get(pane.pane_id, {})
                    pane_snapshot = pane.to_dict()
                    initial_scope = (
                        pane.scope_key(),
                        pane.playback_mode,
                        pane.replay_cursor_time,
                    )
                    initial_context_revision = ws.context_revision
                    matching_records = [
                        _snapshot_indicator_record(rec)
                        for rec in pane_records.values()
                        if self._indicator_scope_matches(rec.scope_key, pane)
                    ]
                    initial_indicator_sigs = [
                        (rec.indicator_id, rec.spec_digest) for rec in matching_records
                    ]

                producer_epoch = (
                    expected_producer_epoch
                    if expected_producer_epoch is not None
                    else await self._require_no_startup_pending_fences(
                        eff_cid, bool(pane_snapshot["live_mode"])
                    )
                )

                now_utc = self._now_utc()
                relevant_keys = self._collect_relevant_keys_with_cutoffs(
                    matching_records,
                    pane_snapshot,
                    effective_cursor=eff_cursor,
                    replay_cutoff_utc=replay_cutoff_utc,
                    include_mtf_table=include_mtf_table,
                    now_utc=now_utc,
                )
                pre_storage = self._coordinator.capture_scoped_stamp(relevant_keys)
                if pre_storage is None:
                    saw_coherence_failure = True
                    if attempt + 1 < max_attempts:
                        await asyncio.sleep(0.005)
                    continue
                has_intrabar_mtf = any(
                    rec.confirmation_timing == "intrabar"
                    and rec.tier == "rule_spec"
                    and rec.rule_spec is not None
                    and isinstance(rec.rule_spec.detection_rule, TrendMagicDetectionRule)
                    and rec.rule_spec.detection_rule.show_mtf_table
                    and include_mtf_table
                    for rec in matching_records
                )
                if eff_cursor is not None or not has_intrabar_mtf:
                    # F08: Replay and on_bar_close MTF never depend on live forming ticks.
                    forming_snapshot: dict[str, OHLCVBar] | None = None
                    pre_forming_rev: int | None = None
                else:
                    forming_snapshot, pre_forming_rev = self._capture_forming_state(
                        eff_cid,
                        bool(pane_snapshot["live_mode"]),
                    )

                if not matching_records:
                    indicators: list[dict[str, Any]] = []
                    custom_cache_updates: dict[str, tuple[dict[str, Any], str, int | None]] = {}
                else:
                    indicators, custom_cache_updates = await self._evaluate_indicator_records(
                        matching_records,
                        pane_snapshot,
                        effective_cursor=eff_cursor,
                        show_closed_bt7h=show_closed_bt7h,
                        include_mtf_table=include_mtf_table,
                        forming_snapshot=forming_snapshot,
                        pre_storage_stamp=pre_storage,
                        now_utc=now_utc,
                    )

                async with self._workspace_lock(norm_ws):
                    ws = await self._ensure_workspace(norm_ws)
                    cur_pane = ws.panes.get(str(pane_snapshot["pane_id"]))
                    if cur_pane is None:
                        raise PaneNotFoundError(
                            f"Pane {pane_snapshot['pane_id']!r} not found in workspace "
                            f"{ws.workspace_id!r}"
                        )
                    cur_scope = (
                        cur_pane.scope_key(),
                        cur_pane.playback_mode,
                        cur_pane.replay_cursor_time,
                    )
                    cur_records = ws.active_indicators.get(cur_pane.pane_id, {})
                    cur_indicator_sigs = [
                        (rec.indicator_id, rec.spec_digest)
                        for rec in cur_records.values()
                        if self._indicator_scope_matches(rec.scope_key, cur_pane)
                    ]
                    last_initial_rev = initial_context_revision
                    last_current_rev = ws.context_revision
                    if not (
                        cur_scope == initial_scope
                        and ws.context_revision == initial_context_revision
                        and cur_indicator_sigs == initial_indicator_sigs
                    ):
                        saw_revision_conflict = True
                        continue

                    bound_live_mode = bool(pane_snapshot["live_mode"])
                    forming_check = (
                        None
                        if pre_forming_rev is None
                        else (
                            lambda cid=eff_cid, live=bound_live_mode, rev=pre_forming_rev: (
                                self._is_forming_rev_unchanged(cid, live, rev)
                            )
                        )
                    )
                    await self._verify_publication_fence(
                        eff_cid, bool(pane_snapshot["live_mode"]), producer_epoch
                    )
                    snapshot_order_id = self._coordinator.verify_and_assign_snapshot_order(
                        relevant_keys,
                        pre_storage,
                        forming_rev_check=forming_check,
                    )
                    if snapshot_order_id is None:
                        saw_coherence_failure = True
                        continue

                    for ind_id, (cached_out, eval_tf, eval_cur) in custom_cache_updates.items():
                        rec = cur_records.get(ind_id)
                        if rec is not None:
                            rec.cached_outputs = cached_out
                            rec.evaluated_timeframe = eval_tf
                            rec.evaluated_replay_cursor_time = eval_cur
                    return {
                        "workspace_id": norm_ws,
                        "pane_id": cur_pane.pane_id,
                        "context_revision": initial_context_revision,
                        "replay_cursor_time": eff_cursor,
                        "replay_cutoff_utc": replay_cutoff_utc,
                        "table_snapshot_token": {
                            "boot_id": self._coordinator.boot_id,
                            "context_revision": initial_context_revision,
                            "snapshot_order_id": snapshot_order_id,
                        },
                        "status_by_indicator_id": self._derive_status_by_indicator_id(indicators),
                        "indicators": indicators,
                    }

            if saw_coherence_failure:
                raise ServiceUnavailableError(
                    "Indicator snapshot coherence check failed after 3 attempts"
                )
            if saw_revision_conflict:
                raise RevisionConflictError(last_current_rev, last_initial_rev)
            raise ServiceUnavailableError("Unable to produce coherent indicator snapshot")

    async def list_indicators(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        show_closed_bt7h: bool | None = None,
        include_mtf_table: bool = True,
        trigger: Literal["interactive", "forming"] | None = None,
    ) -> dict[str, Any]:
        """List active indicators on target pane evaluated causally against replay cursor."""
        self._require_enabled()
        self._require_healthy_storage()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        if trigger != "forming":
            return await self._compute_indicators_snapshot(
                norm_ws=norm_ws,
                pane_id=pane_id,
                show_closed_bt7h=show_closed_bt7h,
                include_mtf_table=include_mtf_table,
                trigger=trigger,
            )

        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            pane, eff_cid_entry, _ = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_live_entry = bool(pane.live_mode)
            base_sf_key = (
                norm_ws,
                pane.pane_id,
                pane.scope_key(),
                pane.playback_mode,
                pane.replay_cursor_time,
                ws.context_revision,
                show_closed_bt7h,
                bool(include_mtf_table),
            )
        admission_epoch = await self._require_no_startup_pending_fences(
            eff_cid_entry, pane_live_entry
        )
        sf_key = (*base_sf_key, admission_epoch)

        entry = self._forming_indicators_inflight.get(sf_key)
        if entry is None or entry.cancelled or entry.task.done():
            task = asyncio.create_task(
                self._compute_indicators_snapshot(
                    norm_ws=norm_ws,
                    pane_id=pane_id,
                    show_closed_bt7h=show_closed_bt7h,
                    include_mtf_table=include_mtf_table,
                    trigger="forming",
                    expected_producer_epoch=admission_epoch,
                )
            )
            entry = _InflightMtfTableEntry(task=task, producer_epoch=admission_epoch)
            self._forming_indicators_inflight[sf_key] = entry

            def _cleanup_forming_ind(done_task: asyncio.Task[Any]) -> None:
                if not done_task.cancelled():
                    done_task.exception()
                cur = self._forming_indicators_inflight.get(sf_key)
                if cur is not None and cur.task is done_task:
                    self._forming_indicators_inflight.pop(sf_key, None)

            task.add_done_callback(_cleanup_forming_ind)

        entry.waiters += 1
        try:
            res = await asyncio.shield(entry.task)
            await self._verify_publication_fence(
                eff_cid_entry, pane_live_entry, entry.producer_epoch
            )
            return res
        finally:
            entry.waiters -= 1
            if entry.waiters <= 0 and not entry.task.done():
                entry.cancelled = True
                if self._forming_indicators_inflight.get(sf_key) is entry:
                    self._forming_indicators_inflight.pop(sf_key, None)
                entry.task.cancel()

    async def _compute_mtf_table_snapshot(
        self,
        *,
        norm_ws: str,
        pane_id: str | None,
        expected_context_revision: int | None = None,
        indicator_ids: tuple[str, ...] | None = None,
        expected_producer_epoch: int | None = None,
    ) -> dict[str, Any]:
        self._require_healthy_storage()
        requested_id_set = set(indicator_ids) if indicator_ids is not None else None
        with with_offload_class(PriorityClass.P3):
            max_attempts = 3
            last_initial_rev = 0
            last_current_rev = 0
            saw_revision_conflict = False
            saw_coherence_failure = False
            for attempt in range(max_attempts):
                async with self._workspace_lock(norm_ws):
                    ws = await self._ensure_workspace(norm_ws)
                    if (
                        expected_context_revision is not None
                        and ws.context_revision != expected_context_revision
                    ):
                        raise RevisionConflictError(
                            ws.context_revision,
                            expected_context_revision,
                        )
                    pane, eff_cid, eff_cursor = self._resolve_target_pane(ws, pane_id=pane_id)
                    replay_cutoff_utc = self._resolve_replay_cutoff_utc(
                        eff_cursor,
                        pane_timeframe=pane.timeframe,
                        root_symbol=pane.root_symbol,
                    )
                    pane_records = ws.active_indicators.get(pane.pane_id, {})
                    pane_snapshot = pane.to_dict()
                    initial_scope = (
                        pane.scope_key(),
                        pane.playback_mode,
                        pane.replay_cursor_time,
                    )
                    initial_context_revision = ws.context_revision
                    mtf_records = [
                        _snapshot_indicator_record(rec)
                        for rec in pane_records.values()
                        if self._indicator_scope_matches(rec.scope_key, pane)
                        and rec.tier == "rule_spec"
                        and rec.rule_spec is not None
                        and isinstance(rec.rule_spec.detection_rule, TrendMagicDetectionRule)
                        and (requested_id_set is None or rec.indicator_id in requested_id_set)
                    ]
                    initial_indicator_sigs = [
                        (rec.indicator_id, rec.spec_digest) for rec in mtf_records
                    ]

                producer_epoch = (
                    expected_producer_epoch
                    if expected_producer_epoch is not None
                    else await self._require_no_startup_pending_fences(
                        eff_cid, bool(pane_snapshot["live_mode"])
                    )
                )

                now_utc = self._now_utc()
                relevant_keys = self._collect_relevant_keys_with_cutoffs(
                    mtf_records,
                    pane_snapshot,
                    effective_cursor=eff_cursor,
                    replay_cutoff_utc=replay_cutoff_utc,
                    include_mtf_table=True,
                    now_utc=now_utc,
                    tables_only=True,
                )
                pre_storage = self._coordinator.capture_scoped_stamp(relevant_keys)
                if pre_storage is None:
                    saw_coherence_failure = True
                    if attempt + 1 < max_attempts:
                        await asyncio.sleep(0.005)
                    continue
                has_intrabar_mtf = any(
                    rec.confirmation_timing == "intrabar"
                    and rec.rule_spec is not None
                    and isinstance(rec.rule_spec.detection_rule, TrendMagicDetectionRule)
                    and rec.rule_spec.detection_rule.show_mtf_table
                    for rec in mtf_records
                )
                if eff_cursor is not None or not has_intrabar_mtf:
                    # F08: Replay and on_bar_close MTF never depend on live forming ticks.
                    forming_snapshot = None
                    pre_forming_rev: int | None = None
                else:
                    forming_snapshot, pre_forming_rev = self._capture_forming_state(
                        eff_cid,
                        bool(pane_snapshot["live_mode"]),
                    )

                if not mtf_records:
                    evaluated_indicators: list[dict[str, Any]] = []
                else:
                    evaluated_indicators = await self._evaluate_mtf_tables_only(
                        mtf_records,
                        pane_snapshot,
                        effective_cursor=eff_cursor,
                        forming_snapshot=forming_snapshot,
                        now_utc=now_utc,
                    )

                async with self._workspace_lock(norm_ws):
                    ws = await self._ensure_workspace(norm_ws)
                    cur_pane = ws.panes.get(str(pane_snapshot["pane_id"]))
                    if cur_pane is None:
                        raise PaneNotFoundError(
                            f"Pane {pane_snapshot['pane_id']!r} not found in workspace "
                            f"{ws.workspace_id!r}"
                        )
                    cur_scope = (
                        cur_pane.scope_key(),
                        cur_pane.playback_mode,
                        cur_pane.replay_cursor_time,
                    )
                    cur_records = ws.active_indicators.get(cur_pane.pane_id, {})
                    cur_indicator_sigs = [
                        (rec.indicator_id, rec.spec_digest)
                        for rec in cur_records.values()
                        if self._indicator_scope_matches(rec.scope_key, cur_pane)
                        and rec.tier == "rule_spec"
                        and rec.rule_spec is not None
                        and isinstance(rec.rule_spec.detection_rule, TrendMagicDetectionRule)
                        and (requested_id_set is None or rec.indicator_id in requested_id_set)
                    ]
                    if (
                        expected_context_revision is not None
                        and ws.context_revision != expected_context_revision
                    ):
                        raise RevisionConflictError(
                            ws.context_revision,
                            expected_context_revision,
                        )
                    last_initial_rev = initial_context_revision
                    last_current_rev = ws.context_revision
                    if not (
                        cur_scope == initial_scope
                        and ws.context_revision == initial_context_revision
                        and cur_indicator_sigs == initial_indicator_sigs
                    ):
                        saw_revision_conflict = True
                        continue

                    bound_live_mode = bool(pane_snapshot["live_mode"])
                    forming_check = (
                        None
                        if pre_forming_rev is None
                        else (
                            lambda cid=eff_cid, live=bound_live_mode, rev=pre_forming_rev: (
                                self._is_forming_rev_unchanged(cid, live, rev)
                            )
                        )
                    )
                    await self._verify_publication_fence(
                        eff_cid, bool(pane_snapshot["live_mode"]), producer_epoch
                    )
                    snapshot_order_id = self._coordinator.verify_and_assign_snapshot_order(
                        relevant_keys,
                        pre_storage,
                        forming_rev_check=forming_check,
                    )
                    if snapshot_order_id is None:
                        saw_coherence_failure = True
                        continue

                    tables_by_indicator_id: dict[str, list[dict[str, Any]]] = {}
                    for ind in evaluated_indicators:
                        ind_id = str(ind["indicator_id"])
                        tables_by_indicator_id[ind_id] = list(
                            (ind.get("outputs") or {}).get("tables") or []
                        )
                    spec_digests_by_indicator_id = {
                        rec.indicator_id: rec.spec_digest
                        for rec in mtf_records
                    }
                    return {
                        "workspace_id": norm_ws,
                        "pane_id": cur_pane.pane_id,
                        "context_revision": initial_context_revision,
                        "replay_cursor_time": eff_cursor,
                        "replay_cutoff_utc": replay_cutoff_utc,
                        "table_snapshot_token": {
                            "boot_id": self._coordinator.boot_id,
                            "context_revision": initial_context_revision,
                            "snapshot_order_id": snapshot_order_id,
                        },
                        "status_by_indicator_id": self._derive_status_by_indicator_id(
                            evaluated_indicators
                        ),
                        "spec_digests_by_indicator_id": spec_digests_by_indicator_id,
                        "tables_by_indicator_id": tables_by_indicator_id,
                    }

            if saw_coherence_failure:
                raise ServiceUnavailableError(
                    "MTF table snapshot coherence check failed after 3 attempts"
                )
            if saw_revision_conflict:
                raise RevisionConflictError(last_current_rev, last_initial_rev)
            raise ServiceUnavailableError("Unable to produce coherent MTF table snapshot")

    async def _evaluate_mtf_tables_only(
        self,
        records: Sequence[ActiveIndicatorRecord],
        pane_snapshot: Mapping[str, Any],
        *,
        effective_cursor: int | None,
        forming_snapshot: Mapping[str, OHLCVBar] | None = None,
        now_utc: int | None = None,
    ) -> list[dict[str, Any]]:
        """Evaluate ONLY Trend Magic MTF tables without loading pane bars or pane series."""
        if not records:
            return []
        pane_id = str(pane_snapshot["pane_id"])
        root_symbol = str(pane_snapshot["root_symbol"])
        pane_timeframe = str(pane_snapshot["timeframe"])
        pane_contract_id = (
            str(pane_snapshot["contract_id"])
            if pane_snapshot.get("contract_id") is not None
            else None
        )
        pane_live_mode = bool(pane_snapshot["live_mode"])
        pane_scope_probe = PaneState(
            pane_id=pane_id,
            root_symbol=root_symbol,
            contract_id=pane_contract_id,
            timeframe=pane_timeframe,
            live_mode=pane_live_mode,
        )
        replay_cutoff_utc = self._resolve_replay_cutoff_utc(
            effective_cursor,
            pane_timeframe=pane_timeframe,
            root_symbol=root_symbol,
        )
        mtf_load_cache: dict[
            tuple[str, bool, str, int, int | None, bool, bool],
            TrendMagicMtfTimeframeInput,
        ] = {}
        result: list[dict[str, Any]] = []
        if pane_contract_id is not None:
            await self._require_no_startup_pending_fences(pane_contract_id, pane_live_mode)
        for rec in records:
            if not self._indicator_scope_matches(rec.scope_key, pane_scope_probe):
                continue
            if pane_contract_id is None and rec.resolved_contract_id is not None:
                await self._require_no_startup_pending_fences(
                    rec.resolved_contract_id, pane_live_mode
                )
            if rec.tier != "rule_spec" or rec.rule_spec is None:
                continue
            rule = rec.rule_spec.detection_rule
            if not isinstance(rule, TrendMagicDetectionRule):
                continue
            eff_cid = pane_contract_id or rec.resolved_contract_id
            if eff_cid is None or not rule.show_mtf_table:
                result.append(
                    {
                        "indicator_id": rec.indicator_id,
                        "outputs": {"lines": [], "markers": [], "boxes": []},
                    }
                )
                continue
            eval_now = now_utc if now_utc is not None else self._now_utc()
            horizon_utc = (
                replay_cutoff_utc if replay_cutoff_utc is not None else eval_now
            )
            mtf_inputs = await self._load_trend_magic_mtf_inputs(
                rule=rule,
                contract_id=eff_cid,
                root_symbol=root_symbol,
                live_mode=pane_live_mode,
                replay_cutoff_utc=replay_cutoff_utc,
                confirmation_timing=rec.confirmation_timing,
                cache=mtf_load_cache,
                forming_snapshot=forming_snapshot,
                now_utc=eval_now,
            )
            resolved_table = await run_in_arbiter(
                compute_trend_magic_mtf_table,
                rule,
                mtf_inputs,
                indicator_id=rec.indicator_id,
                playback_mode="replay" if effective_cursor is not None else "live",
                contract_id=eff_cid,
                live_mode=pane_live_mode,
                pane_timeframe=pane_timeframe,
                replay_cursor_time=effective_cursor,
                replay_cutoff_utc=replay_cutoff_utc,
                as_of_time=horizon_utc,
                root_symbol=root_symbol,
                arbiter=self._arbiter,
                op_default_class=PriorityClass.P3,
            )
            outputs = _filter_outputs_at_cursor(
                {"lines": [], "markers": [], "boxes": [], "tables": [resolved_table]},
                effective_cursor,
                pane=pane_snapshot,
                contract_id=eff_cid,
                expected_cutoff_utc=replay_cutoff_utc,
            )
            result.append(
                {
                    "indicator_id": rec.indicator_id,
                    "outputs": outputs,
                }
            )
        return result

    async def get_mtf_table(
        self,
        *,
        workspace_id: str = "default",
        pane_id: str | None = None,
        expected_context_revision: int | None = None,
        indicator_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Return linearizable Trend Magic MTF table snapshot on Lane 2 (P3) with single-flight."""
        self._require_enabled()
        self._require_healthy_storage()
        norm_ws = _validate_identifier(workspace_id, _WORKSPACE_ID_RE, "workspace_id")
        clean_indicator_ids: tuple[str, ...] | None = None
        if indicator_ids is not None:
            seen_ids: set[str] = set()
            ordered_ids: list[str] = []
            for raw_id in indicator_ids:
                for part in str(raw_id).split(","):
                    clean_part = part.strip()
                    if clean_part and clean_part not in seen_ids:
                        seen_ids.add(clean_part)
                        ordered_ids.append(clean_part)
            clean_indicator_ids = tuple(ordered_ids)
        async with self._workspace_lock(norm_ws):
            ws = await self._ensure_workspace(norm_ws)
            if (
                expected_context_revision is not None
                and ws.context_revision != expected_context_revision
            ):
                raise RevisionConflictError(
                    ws.context_revision,
                    expected_context_revision,
                )
            pane, eff_cid_mtf, _ = self._resolve_target_pane(ws, pane_id=pane_id)
            pane_live_mtf = bool(pane.live_mode)
            base_sf_key = (
                norm_ws,
                pane.pane_id,
                pane.scope_key(),
                pane.playback_mode,
                pane.replay_cursor_time,
                ws.context_revision,
                expected_context_revision,
                clean_indicator_ids,
            )
        admission_epoch = await self._require_no_startup_pending_fences(
            eff_cid_mtf, pane_live_mtf
        )
        sf_key = (*base_sf_key, admission_epoch)

        entry = self._mtf_table_inflight.get(sf_key)
        if entry is None or entry.cancelled or entry.task.done():
            task = asyncio.create_task(
                self._compute_mtf_table_snapshot(
                    norm_ws=norm_ws,
                    pane_id=pane_id,
                    expected_context_revision=expected_context_revision,
                    indicator_ids=clean_indicator_ids,
                    expected_producer_epoch=admission_epoch,
                )
            )
            entry = _InflightMtfTableEntry(task=task, producer_epoch=admission_epoch)
            self._mtf_table_inflight[sf_key] = entry

            def _cleanup_mtf(done_task: asyncio.Task[Any]) -> None:
                if not done_task.cancelled():
                    done_task.exception()
                cur = self._mtf_table_inflight.get(sf_key)
                if cur is not None and cur.task is done_task:
                    self._mtf_table_inflight.pop(sf_key, None)

            task.add_done_callback(_cleanup_mtf)

        entry.waiters += 1
        try:
            res = await asyncio.shield(entry.task)
            await self._verify_publication_fence(
                eff_cid_mtf, pane_live_mtf, entry.producer_epoch
            )
            return res
        finally:
            entry.waiters -= 1
            if entry.waiters <= 0 and not entry.task.done():
                entry.cancelled = True
                if self._mtf_table_inflight.get(sf_key) is entry:
                    self._mtf_table_inflight.pop(sf_key, None)
                entry.task.cancel()

    def get_status_snapshot(self) -> dict[str, Any]:
        """Return strictly redacted agent and sandbox readiness status for /api/status."""
        runtime_status = self._sandbox_runner.probe_runtime()
        total_active_indicators = sum(
            len(inds)
            for ws in self._workspaces.values()
            for inds in ws.active_indicators.values()
        )
        return {
            "enabled": self._settings.agent_enabled,
            "custom_code_enabled": self._settings.agent_custom_code_enabled,
            "sandbox_runtime": self._settings.agent_sandbox_runtime,
            "sandbox_available": runtime_status.available,
            "active_runtime": runtime_status.runtime,
            "workspaces_count": len(self._workspaces),
            "active_indicators_count": total_active_indicators,
        }
