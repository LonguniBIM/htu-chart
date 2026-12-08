"""Authenticated routes for domain-coordinate drawings and unified CommandService (F01)."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

from app.security import SessionData, require_csrf, require_session
from app.services.command_service import (
    CommandService,
    DrawingCommandRequest,
    DrawingType,
    UndoRedoRequest,
    _validate_json_dict,
)
from app.storage.sqlite_store import (
    DrawingConflictError,
    DrawingNotFoundError,
    DrawingStoreError,
    IdempotencyConflictError,
    NothingToRedoError,
    NothingToUndoError,
    RevisionConflictError,
    ScopeLimitError,
    SqliteStore,
)

router = APIRouter(prefix="/api/drawings", tags=["drawings"])


def _get_command_service(request: Request) -> CommandService:
    return request.app.state.command_service


def _get_sqlite_store(request: Request) -> SqliteStore:
    return request.app.state.sqlite_store


class DrawingTemplateUpsertRequest(BaseModel):
    """Validated request body for creating or updating a named drawing template."""

    model_config = ConfigDict(extra="forbid")

    name: str
    drawing_type: DrawingType
    style: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("Template name must be 1..64 non-whitespace characters")
        return cleaned

    @field_validator("style")
    @classmethod
    def _validate_style(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json_dict(value, "style")

    @field_validator("metadata")
    @classmethod
    def _validate_metadata(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json_dict(value, "metadata")


class DrawingTemplateDefaultRequest(BaseModel):
    """Validated optional request body for setting or unsetting a default drawing template."""

    model_config = ConfigDict(extra="forbid")

    is_default: StrictBool = True


def _translate_domain_error(exc: Exception) -> HTTPException:
    if isinstance(exc, RevisionConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "revision_conflict",
                "message": str(exc),
                "current_revision": exc.current_revision,
                "expected_revision": exc.expected_revision,
            },
        )
    if isinstance(exc, IdempotencyConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "idempotency_key_conflict",
                "message": str(exc),
            },
        )
    if isinstance(exc, NothingToUndoError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "nothing_to_undo",
                "message": str(exc),
            },
        )
    if isinstance(exc, NothingToRedoError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "nothing_to_redo",
                "message": str(exc),
            },
        )
    if isinstance(exc, DrawingConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "drawing_conflict",
                "message": str(exc),
                "drawing_id": exc.drawing_id,
            },
        )
    if isinstance(exc, ScopeLimitError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "scope_limit_exceeded",
                "message": str(exc),
                "limit": exc.limit,
            },
        )
    if isinstance(exc, DrawingNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "code": "drawing_not_found",
                "message": str(exc),
                "drawing_id": exc.drawing_id,
            },
        )
    if isinstance(exc, ValueError):
        return HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        )
    return HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Unexpected drawing command failure",
    )


@router.get("/templates")
async def list_drawing_templates(
    _session: Annotated[SessionData, Depends(require_session)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
    drawing_type: Annotated[DrawingType | None, Query()] = None,
) -> dict[str, Any]:
    """List saved named drawing templates, optionally filtered by drawing_type."""
    templates = await sqlite_store.list_drawing_templates(drawing_type=drawing_type)
    return {"templates": [item.to_dict() for item in templates]}


@router.post("/templates")
async def upsert_drawing_template(
    body: DrawingTemplateUpsertRequest,
    _session: Annotated[SessionData, Depends(require_session)],
    _csrf: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Create or overwrite a named drawing template for a drawing type."""
    try:
        record = await sqlite_store.upsert_drawing_template(
            name=body.name,
            drawing_type=body.drawing_type,
            style=body.style,
            metadata=body.metadata,
        )
        return {"template": record.to_dict()}
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc


@router.post("/templates/{template_id}/default")
async def set_default_drawing_template(
    template_id: str,
    _session: Annotated[SessionData, Depends(require_session)],
    _csrf: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
    body: Annotated[DrawingTemplateDefaultRequest | None, Body()] = None,
) -> dict[str, Any]:
    """Atomically set or unset a saved drawing template as default for its drawing_type."""
    is_default = True if body is None else bool(body.is_default)
    try:
        record = await sqlite_store.set_default_drawing_template(
            template_id, is_default=is_default
        )
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc
    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "code": "template_not_found",
                "message": f"Drawing template {template_id!r} not found",
                "template_id": template_id,
            },
        )
    return {"template": record.to_dict()}


@router.delete("/templates/{template_id}")
async def delete_drawing_template(
    template_id: str,
    _session: Annotated[SessionData, Depends(require_session)],
    _csrf: Annotated[SessionData, Depends(require_csrf)],
    sqlite_store: Annotated[SqliteStore, Depends(_get_sqlite_store)],
) -> dict[str, Any]:
    """Delete a saved named drawing template by ID."""
    deleted = await sqlite_store.delete_drawing_template(template_id)
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "code": "template_not_found",
                "message": f"Drawing template {template_id!r} not found",
                "template_id": template_id,
            },
        )
    return {"deleted": True, "template_id": template_id}


@router.get("/{symbol}")
async def list_drawings(
    symbol: str,
    _session: Annotated[SessionData, Depends(require_session)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
    contract_id: Annotated[str | None, Query()] = None,
    pane_id: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """List persisted domain-coordinate drawings and scope revision metadata."""
    try:
        return await command_service.list_scope_drawings(
            symbol,
            contract_id=contract_id,
            pane_id=pane_id,
        )
    except ValueError as exc:
        raise _translate_domain_error(exc) from exc


@router.post("/{symbol}")
async def execute_drawing_command(
    symbol: str,
    body: DrawingCommandRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
) -> dict[str, Any]:
    """Execute a create/update/delete/clear/batch drawing command atomically."""
    try:
        return await command_service.execute_command(symbol, body)
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc


@router.post("/{symbol}/undo")
async def undo_drawing_command(
    symbol: str,
    body: UndoRedoRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
) -> dict[str, Any]:
    """Undo the most recent drawing command in the target scope."""
    try:
        return await command_service.undo(
            symbol,
            expected_revision=body.expected_revision,
            idempotency_key=body.idempotency_key,
            contract_id=body.contract_id,
            pane_id=body.pane_id,
            actor=body.actor,
        )
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc


@router.post("/{symbol}/redo")
async def redo_drawing_command(
    symbol: str,
    body: UndoRedoRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
) -> dict[str, Any]:
    """Redo the most recently undone drawing command in the target scope."""
    try:
        return await command_service.redo(
            symbol,
            expected_revision=body.expected_revision,
            idempotency_key=body.idempotency_key,
            contract_id=body.contract_id,
            pane_id=body.pane_id,
            actor=body.actor,
        )
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc


@router.delete("/{symbol}")
async def clear_drawings_scope(
    symbol: str,
    _session: Annotated[SessionData, Depends(require_csrf)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
    expected_revision: Annotated[int, Query(ge=0)],
    idempotency_key: Annotated[str | None, Query()] = None,
    contract_id: Annotated[str | None, Query()] = None,
    pane_id: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """Clear all drawings in the target scope through CommandService."""
    try:
        req = DrawingCommandRequest(
            action="clear",
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            contract_id=contract_id,
            pane_id=pane_id,
        )
        return await command_service.execute_command(symbol, req)
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc


@router.delete("/{symbol}/{drawing_id}")
async def delete_single_drawing(
    symbol: str,
    drawing_id: str,
    _session: Annotated[SessionData, Depends(require_csrf)],
    command_service: Annotated[CommandService, Depends(_get_command_service)],
    expected_revision: Annotated[int, Query(ge=0)],
    idempotency_key: Annotated[str | None, Query()] = None,
    contract_id: Annotated[str | None, Query()] = None,
    pane_id: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """Delete a single drawing by ID through CommandService."""
    try:
        req = DrawingCommandRequest(
            action="delete",
            expected_revision=expected_revision,
            drawing_id=drawing_id,
            idempotency_key=idempotency_key,
            contract_id=contract_id,
            pane_id=pane_id,
        )
        return await command_service.execute_command(symbol, req)
    except (ValueError, DrawingStoreError) as exc:
        raise _translate_domain_error(exc) from exc
