"""Authenticated routes for persistent Chart Settings, Custom Intervals, and Templates."""

from __future__ import annotations

import asyncio
import json
from typing import Annotated, Any, Literal
from weakref import WeakKeyDictionary

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.engine.session_calendar import normalize_timeframe
from app.security import SessionData, require_csrf, require_session
from app.storage.sqlite_store import ScopeLimitError, SqliteStore

router = APIRouter(prefix="/api/chart-settings", tags=["chart-settings"])

_PREF_KEY = "chart_settings_state"
_MAX_JSON_BYTES = 65_536
_MAX_CUSTOM_TIMEFRAMES = 32
_MAX_HISTORY_LOOKBACK_DAYS = 180


def _get_sqlite_store(request: Request) -> SqliteStore:
    return request.app.state.sqlite_store


def _get_pref_lock(request: Request) -> asyncio.Lock:
    locks = getattr(request.app.state, "_chart_settings_pref_locks", None)
    if locks is None:
        locks = WeakKeyDictionary()
        request.app.state._chart_settings_pref_locks = locks
    loop = asyncio.get_running_loop()
    lock = locks.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        locks[loop] = lock
    return lock


def _validate_json_dict(value: Any, field_name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{field_name} must be a JSON object")
    try:
        serialized = json.dumps(value, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be finite JSON without NaN/Infinity") from exc
    if len(serialized.encode("utf-8")) > _MAX_JSON_BYTES:
        raise ValueError(f"{field_name} exceeds {_MAX_JSON_BYTES} bytes limit")
    return dict(value)


class ChartSettingsStateRequest(BaseModel):
    """Validated request body for saving persistent chart preferences and custom intervals."""

    model_config = ConfigDict(extra="forbid")

    settings: dict[str, Any]
    custom_timeframes: list[str] = Field(default_factory=list)
    crosshair_magnet_locked: bool = False
    hide_bar_marks: bool = False
    history_lookback_days: int | None = None
    trend_magic_table_visible: bool = True
    trend_magic_table_position: Literal["top_right", "bottom_right"] | None = None

    @field_validator("settings")
    @classmethod
    def _validate_settings(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json_dict(value, "settings")

    @field_validator("history_lookback_days", mode="before")
    @classmethod
    def _validate_history_lookback_days(cls, value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                "history_lookback_days must be an integer between 1 and "
                f"{_MAX_HISTORY_LOOKBACK_DAYS}, or null"
            )
        if not (1 <= value <= _MAX_HISTORY_LOOKBACK_DAYS):
            raise ValueError(
                f"history_lookback_days must be between 1 and {_MAX_HISTORY_LOOKBACK_DAYS}"
            )
        return value

    @field_validator("custom_timeframes")
    @classmethod
    def _validate_custom_timeframes(cls, value: list[str]) -> list[str]:
        if len(value) > _MAX_CUSTOM_TIMEFRAMES:
            raise ValueError(f"At most {_MAX_CUSTOM_TIMEFRAMES} custom timeframes allowed")
        seen: set[str] = set()
        normalized: list[str] = []
        for raw in value:
            norm = normalize_timeframe(str(raw))
            if norm not in seen:
                seen.add(norm)
                normalized.append(norm)
        return normalized


class ChartSettingTemplateUpsertRequest(BaseModel):
    """Validated request body for creating or updating a named Chart Settings template."""

    model_config = ConfigDict(extra="forbid")

    name: str
    settings: dict[str, Any]

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("Template name must be 1..64 non-whitespace characters")
        return cleaned

    @field_validator("settings")
    @classmethod
    def _validate_settings(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json_dict(value, "settings")


def _extract_valid_lookback_days(pref: dict[str, Any] | None) -> int | None:
    if not isinstance(pref, dict):
        return None
    raw = pref.get("history_lookback_days")
    if (
        isinstance(raw, int)
        and not isinstance(raw, bool)
        and 1 <= raw <= _MAX_HISTORY_LOOKBACK_DAYS
    ):
        return raw
    return None


def _extract_custom_timeframes(pref: dict[str, Any] | None) -> list[str]:
    if isinstance(pref, dict) and isinstance(pref.get("custom_timeframes"), list):
        return list(pref["custom_timeframes"])
    return []


def _extract_bool_flag(
    pref: dict[str, Any] | None,
    key: str,
    default: bool = False,
) -> bool:
    if isinstance(pref, dict) and key in pref and pref[key] is not None:
        return bool(pref[key])
    return default


def _extract_valid_mtf_table_position(
    pref: dict[str, Any] | None,
) -> Literal["top_right", "bottom_right"] | None:
    if not isinstance(pref, dict):
        return None
    raw = pref.get("trend_magic_table_position")
    if raw in ("top_right", "bottom_right"):
        return raw
    return None


def _format_state_response(
    pref: dict[str, Any] | None,
    templates: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "settings": pref.get("settings") if isinstance(pref, dict) else None,
        "custom_timeframes": _extract_custom_timeframes(pref),
        "crosshair_magnet_locked": _extract_bool_flag(pref, "crosshair_magnet_locked"),
        "hide_bar_marks": _extract_bool_flag(pref, "hide_bar_marks"),
        "history_lookback_days": _extract_valid_lookback_days(pref),
        "trend_magic_table_visible": _extract_bool_flag(
            pref, "trend_magic_table_visible", default=True
        ),
        "trend_magic_table_position": _extract_valid_mtf_table_position(pref),
        "templates": templates,
    }


@router.get("")
async def get_chart_settings_state(
    _session: Annotated[SessionData, Depends(require_session)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Return persisted chart settings, custom intervals, flags, and templates."""
    pref = await sqlite_store.get_user_preference(_PREF_KEY)
    templates = await sqlite_store.list_chart_setting_templates()
    return _format_state_response(pref, templates)


@router.put("")
async def put_chart_settings_state(
    body: ChartSettingsStateRequest,
    request: Request,
    _session: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Persist chart settings, custom intervals, and UI flags in SQLite."""
    async with _get_pref_lock(request):
        existing = await sqlite_store.get_user_preference(_PREF_KEY)
        fields = body.model_fields_set
        payload = {
            "settings": body.settings,
            "custom_timeframes": (
                body.custom_timeframes
                if "custom_timeframes" in fields
                else _extract_custom_timeframes(existing)
            ),
            "crosshair_magnet_locked": (
                body.crosshair_magnet_locked
                if "crosshair_magnet_locked" in fields
                else _extract_bool_flag(existing, "crosshair_magnet_locked")
            ),
            "hide_bar_marks": (
                body.hide_bar_marks
                if "hide_bar_marks" in fields
                else _extract_bool_flag(existing, "hide_bar_marks")
            ),
            "history_lookback_days": (
                body.history_lookback_days
                if "history_lookback_days" in fields
                else _extract_valid_lookback_days(existing)
            ),
            "trend_magic_table_visible": (
                body.trend_magic_table_visible
                if "trend_magic_table_visible" in fields
                else _extract_bool_flag(existing, "trend_magic_table_visible", default=True)
            ),
            "trend_magic_table_position": (
                body.trend_magic_table_position
                if "trend_magic_table_position" in fields
                else _extract_valid_mtf_table_position(existing)
            ),
        }
        saved = await sqlite_store.upsert_user_preference(_PREF_KEY, payload)
        templates = await sqlite_store.list_chart_setting_templates()
        return _format_state_response(saved, templates)


@router.get("/templates")
async def list_chart_setting_templates(
    _session: Annotated[SessionData, Depends(require_session)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """List saved named Chart Settings templates."""
    templates = await sqlite_store.list_chart_setting_templates()
    return {"templates": templates}


@router.post("/templates")
async def upsert_chart_setting_template(
    body: ChartSettingTemplateUpsertRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Create or update a named Chart Settings template in SQLite."""
    try:
        record = await sqlite_store.upsert_chart_setting_template(body.name, body.settings)
    except ScopeLimitError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "scope_limit_exceeded",
                "message": str(exc),
                "limit": exc.limit,
            },
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    templates = await sqlite_store.list_chart_setting_templates()
    return {"template": record, "templates": templates}


@router.delete("/templates/{template_id}")
async def delete_chart_setting_template(
    template_id: str,
    _session: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Delete a saved Chart Settings template by ID."""
    deleted = await sqlite_store.delete_chart_setting_template(template_id)
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "template_not_found", "message": "Chart setting template not found"},
        )
    templates = await sqlite_store.list_chart_setting_templates()
    return {"deleted": True, "template_id": template_id, "templates": templates}
