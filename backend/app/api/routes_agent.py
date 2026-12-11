"""Authenticated /api/agent routes for ChartContextService, indicators, and MCP HTTP mirror."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Coroutine, Mapping
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt

from app.agent.context_service import (
    AgentDisabledError,
    ChartContextService,
    DataQualityError,
    IndicatorNotFoundError,
    IndicatorWorkflowOrderError,
    PaneNotFoundError,
    ServiceUnavailableError,
)
from app.agent.sandbox import (
    SandboxDisabledError,
    SandboxExecutionError,
    SandboxTimeoutError,
    SandboxUnavailableError,
    SandboxValidationError,
)
from app.config import Settings
from app.mcp.server import McpServer
from app.security import SessionData, get_settings, redact_secrets, require_csrf, require_session
from app.storage.executor_arbiter import ExecutorOverloadError
from app.storage.sqlite_store import (
    DrawingConflictError,
    DrawingNotFoundError,
    IdempotencyConflictError,
    NothingToRedoError,
    NothingToUndoError,
    RevisionConflictError,
    ScopeLimitError,
)

router = APIRouter(prefix="/api/agent", tags=["agent"])


async def _await_with_disconnect_watch[T](
    request: Request,
    work: Coroutine[Any, Any, T] | asyncio.Task[T],
) -> T:
    """Pair an async route operation with an active ASGI http.disconnect watcher."""
    work_task = work if isinstance(work, asyncio.Task) else asyncio.create_task(work)

    async def _watch_disconnect() -> None:
        while not work_task.done():
            try:
                msg = await request.receive()
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.Future()
                return
            if isinstance(msg, Mapping) and msg.get("type") == "http.disconnect":
                return

    watch_task = asyncio.create_task(_watch_disconnect())
    try:
        done, _ = await asyncio.wait(
            {work_task, watch_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if work_task in done:
            return await work_task
        work_task.cancel()
        await asyncio.gather(work_task, return_exceptions=True)
        raise asyncio.CancelledError("Client disconnected before response completed")
    finally:
        if not watch_task.done():
            watch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await watch_task
        if not work_task.done():
            work_task.cancel()
            await asyncio.gather(work_task, return_exceptions=True)


class ContextUpdateRequest(BaseModel):
    """Validated payload for PUT /api/agent/context."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    active_pane_id: str | None = None
    panes: list[dict[str, Any]] | None = None


class CaptureStoreRequest(BaseModel):
    """Validated payload for POST /api/agent/capture."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str
    image_data_url: str
    width: StrictInt
    height: StrictInt
    playback_mode: Literal["live", "replay"] | None = None
    replay_cursor_time: StrictInt | None = None
    visible_time_range: dict[str, Any] | None = None


class AgentUndoRedoRequest(BaseModel):
    """Validated payload for POST /api/agent/objects/undo and /redo."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    expected_revision: StrictInt = Field(ge=0)
    idempotency_key: str | None = None


class IndicatorValidateRequest(BaseModel):
    """Validated payload for POST /api/agent/indicators/validate."""

    model_config = ConfigDict(extra="forbid")

    tier: Literal["rule_spec", "custom_code"] = "rule_spec"
    rule_spec: dict[str, Any] | None = None
    code: str | None = None
    params: dict[str, Any] | None = None
    confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close"
    repaint_allowed: StrictBool = False


class IndicatorPreviewRequest(BaseModel):
    """Validated payload for POST /api/agent/indicators/preview."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    tier: Literal["rule_spec", "custom_code"] = "rule_spec"
    rule_spec: dict[str, Any] | None = None
    code: str | None = None
    params: dict[str, Any] | None = None
    confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close"
    repaint_allowed: StrictBool = False
    spec_digest: str | None = None
    contract_id: str | None = None
    limit: StrictInt | None = Field(default=None, ge=1, le=100000)
    resample_from: str | None = None
    replay_cursor_time: StrictInt | None = None
    include_mtf_table: StrictBool = True


class IndicatorApplyRequest(BaseModel):
    """Validated payload for POST /api/agent/indicators/apply."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    tier: Literal["rule_spec", "custom_code"] = "rule_spec"
    rule_spec: dict[str, Any] | None = None
    code: str | None = None
    params: dict[str, Any] | None = None
    confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close"
    repaint_allowed: StrictBool = False
    spec_digest: str | None = None
    preview_token: str | None = None
    indicator_id: str | None = None
    name: str | None = None
    expected_revision: StrictInt | None = Field(default=None, ge=0)
    idempotency_key: str | None = None
    contract_id: str | None = None
    limit: StrictInt | None = Field(default=None, ge=1, le=100000)
    resample_from: str | None = None
    replay_cursor_time: StrictInt | None = None
    include_mtf_table: StrictBool = True


class McpCallRequest(BaseModel):
    """Validated payload for POST /api/agent/mcp/call."""

    model_config = ConfigDict(extra="forbid")

    name: str
    arguments: dict[str, Any] | None = None


def _get_context_service(request: Request) -> ChartContextService:
    return request.app.state.chart_context_service


def _get_mcp_server(request: Request) -> McpServer:
    return request.app.state.mcp_server


def _require_agent_enabled(settings: Settings) -> None:
    if not settings.agent_enabled:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Chart Agent is disabled (AGENT_ENABLED=false)",
        )


def _translate_agent_error(exc: Exception, settings: Settings) -> HTTPException:
    secrets = (
        settings.topstepx_api_key,
        settings.app_password_hash,
        settings.app_session_secret,
        settings.telegram_bot_token,
        settings.telegram_chat_id,
    )
    msg = redact_secrets(str(exc), secrets)
    if isinstance(exc, (ServiceUnavailableError, ExecutorOverloadError)):
        return HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"code": "service_unavailable", "message": msg},
        )
    if isinstance(exc, AgentDisabledError):
        return HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=msg)
    if isinstance(exc, SandboxDisabledError):
        return HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "sandbox_disabled", "message": msg},
        )
    if isinstance(exc, SandboxUnavailableError):
        return HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"code": "sandbox_unavailable", "message": msg},
        )
    if isinstance(exc, SandboxTimeoutError):
        return HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail={"code": "sandbox_timeout", "message": msg},
        )
    if isinstance(exc, (SandboxValidationError, SandboxExecutionError, DataQualityError)):
        return HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={"code": type(exc).__name__, "message": msg},
        )
    if isinstance(exc, PaneNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "pane_not_found", "message": msg},
        )
    if isinstance(exc, IndicatorNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "indicator_not_found", "message": msg},
        )
    if isinstance(exc, DrawingNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "drawing_not_found", "message": msg, "drawing_id": exc.drawing_id},
        )
    if isinstance(exc, IndicatorWorkflowOrderError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "indicator_workflow_order", "message": msg},
        )
    if isinstance(exc, RevisionConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "revision_conflict",
                "message": msg,
                "current_revision": exc.current_revision,
                "expected_revision": exc.expected_revision,
            },
        )
    if isinstance(exc, IdempotencyConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "idempotency_key_conflict", "message": msg},
        )
    if isinstance(exc, NothingToUndoError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "nothing_to_undo", "message": msg},
        )
    if isinstance(exc, NothingToRedoError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "nothing_to_redo", "message": msg},
        )
    if isinstance(exc, DrawingConflictError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "drawing_conflict", "message": msg, "drawing_id": exc.drawing_id},
        )
    if isinstance(exc, ScopeLimitError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "scope_limit_exceeded", "message": msg, "limit": exc.limit},
        )
    if isinstance(exc, ValueError):
        return HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=msg,
        )
    return HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Unexpected Chart Agent error",
    )


@router.get("/context")
async def get_agent_context(
    _session: Annotated[SessionData, Depends(require_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
    workspace_id: Annotated[str, Query()] = "default",
    pane_id: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """Return active Chart Agent workspace/pane context and indicators."""
    _require_agent_enabled(settings)
    try:
        return await context_service.get_chart_context(
            workspace_id=workspace_id,
            pane_id=pane_id,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.put("/context")
async def update_agent_context(
    body: ContextUpdateRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Update active Chart Agent workspace/pane state and broadcast WS update."""
    _require_agent_enabled(settings)
    try:
        return await context_service.update_context(
            workspace_id=body.workspace_id,
            active_pane_id=body.active_pane_id,
            panes=body.panes,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/capture")
async def store_agent_capture(
    body: CaptureStoreRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Store a validated supplementary PNG canvas snapshot for a pane."""
    _require_agent_enabled(settings)
    try:
        return await context_service.store_chart_capture(
            workspace_id=body.workspace_id,
            pane_id=body.pane_id,
            image_data_url=body.image_data_url,
            width=body.width,
            height=body.height,
            playback_mode=body.playback_mode,
            replay_cursor_time=body.replay_cursor_time,
            visible_time_range=body.visible_time_range,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.get("/objects")
async def get_agent_objects(
    _session: Annotated[SessionData, Depends(require_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
    workspace_id: Annotated[str, Query()] = "default",
    pane_id: Annotated[str | None, Query()] = None,
    symbol: Annotated[str | None, Query()] = None,
    root_symbol: Annotated[str | None, Query()] = None,
    contract_id: Annotated[str | None, Query()] = None,
    replay_cursor_time: Annotated[int | None, Query()] = None,
) -> dict[str, Any]:
    """List drawing objects in pane scope filtered strictly by replay cursor."""
    _require_agent_enabled(settings)
    try:
        return await context_service.list_chart_objects(
            workspace_id=workspace_id,
            pane_id=pane_id,
            symbol=symbol,
            root_symbol=root_symbol,
            contract_id=contract_id,
            replay_cursor_time=replay_cursor_time,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/objects/undo")
async def undo_agent_objects(
    body: AgentUndoRedoRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Undo most recent drawing command in pane scope through CommandService."""
    _require_agent_enabled(settings)
    try:
        return await context_service.undo_objects(
            workspace_id=body.workspace_id,
            pane_id=body.pane_id,
            expected_revision=body.expected_revision,
            idempotency_key=body.idempotency_key,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/objects/redo")
async def redo_agent_objects(
    body: AgentUndoRedoRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Redo most recently undone drawing command in pane scope through CommandService."""
    _require_agent_enabled(settings)
    try:
        return await context_service.redo_objects(
            workspace_id=body.workspace_id,
            pane_id=body.pane_id,
            expected_revision=body.expected_revision,
            idempotency_key=body.idempotency_key,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.get("/indicators", response_model=None)
async def list_agent_indicators(
    request: Request,
    _session: Annotated[SessionData, Depends(require_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
    workspace_id: Annotated[str, Query()] = "default",
    pane_id: Annotated[str | None, Query()] = None,
    show_closed_bt7h: Annotated[bool | None, Query()] = None,
    include_mtf_table: Annotated[bool, Query()] = True,
    trigger: Annotated[Literal["interactive", "forming"] | None, Query()] = None,
) -> dict[str, Any] | Response:
    """List active indicators on target pane evaluated causally against replay cursor."""
    _require_agent_enabled(settings)
    try:
        return await _await_with_disconnect_watch(
            request,
            context_service.list_indicators(
                workspace_id=workspace_id,
                pane_id=pane_id,
                show_closed_bt7h=show_closed_bt7h,
                include_mtf_table=include_mtf_table,
                trigger=trigger,
            ),
        )
    except asyncio.CancelledError:
        return Response(status_code=499)
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.get("/indicators/mtf-table", response_model=None)
async def get_agent_mtf_table(
    request: Request,
    _session: Annotated[SessionData, Depends(require_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
    workspace_id: Annotated[str, Query()] = "default",
    pane_id: Annotated[str | None, Query()] = None,
    expected_context_revision: Annotated[int | None, Query(ge=0)] = None,
    indicator_ids: Annotated[list[str] | None, Query()] = None,
) -> dict[str, Any] | Response:
    """Return lightweight linearizable Trend Magic MTF table snapshot on Lane 2 (P3)."""
    _require_agent_enabled(settings)
    try:
        return await _await_with_disconnect_watch(
            request,
            context_service.get_mtf_table(
                workspace_id=workspace_id,
                pane_id=pane_id,
                expected_context_revision=expected_context_revision,
                indicator_ids=indicator_ids,
            ),
        )
    except asyncio.CancelledError:
        return Response(status_code=499)
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/indicators/validate")
async def validate_agent_indicator(
    body: IndicatorValidateRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Validate Tier 1 Rule Spec or Tier 2 Python syntax/signature (mandatory step 1)."""
    _require_agent_enabled(settings)
    try:
        return await context_service.validate_indicator(
            tier=body.tier,
            rule_spec=body.rule_spec,
            code=body.code,
            params=body.params,
            confirmation_timing=body.confirmation_timing,
            repaint_allowed=body.repaint_allowed,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/indicators/preview")
async def preview_agent_indicator(
    body: IndicatorPreviewRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Dry-run validated Tier 1 or Tier 2 indicator over causal bars (mandatory step 2)."""
    _require_agent_enabled(settings)
    try:
        return await context_service.run_indicator_preview(
            workspace_id=body.workspace_id,
            pane_id=body.pane_id,
            tier=body.tier,
            rule_spec=body.rule_spec,
            code=body.code,
            params=body.params,
            confirmation_timing=body.confirmation_timing,
            repaint_allowed=body.repaint_allowed,
            spec_digest=body.spec_digest,
            contract_id=body.contract_id,
            limit=body.limit,
            resample_from=body.resample_from,
            replay_cursor_time=body.replay_cursor_time,
            include_mtf_table=body.include_mtf_table,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.post("/indicators/apply")
async def apply_agent_indicator(
    body: IndicatorApplyRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
) -> dict[str, Any]:
    """Apply previewed indicator onto pane or commit one_off_draw objects (step 3)."""
    _require_agent_enabled(settings)
    try:
        return await context_service.apply_indicator(
            workspace_id=body.workspace_id,
            pane_id=body.pane_id,
            tier=body.tier,
            rule_spec=body.rule_spec,
            code=body.code,
            params=body.params,
            confirmation_timing=body.confirmation_timing,
            repaint_allowed=body.repaint_allowed,
            spec_digest=body.spec_digest,
            preview_token=body.preview_token,
            indicator_id=body.indicator_id,
            name=body.name,
            expected_revision=body.expected_revision,
            idempotency_key=body.idempotency_key,
            contract_id=body.contract_id,
            limit=body.limit,
            resample_from=body.resample_from,
            replay_cursor_time=body.replay_cursor_time,
            include_mtf_table=body.include_mtf_table,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.delete("/indicators/{indicator_id}")
async def remove_agent_indicator(
    indicator_id: str,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    context_service: Annotated[ChartContextService, Depends(_get_context_service)],
    workspace_id: Annotated[str, Query()] = "default",
    pane_id: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """Remove an active indicator from target pane."""
    _require_agent_enabled(settings)
    try:
        return await context_service.remove_indicator(
            workspace_id=workspace_id,
            pane_id=pane_id,
            indicator_id=indicator_id,
        )
    except Exception as exc:
        raise _translate_agent_error(exc, settings) from exc


@router.get("/mcp/tools")
async def list_mcp_tools(
    _session: Annotated[SessionData, Depends(require_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    mcp_server: Annotated[McpServer, Depends(_get_mcp_server)],
) -> dict[str, Any]:
    """List the 12 read-only/charting MCP tools and strict JSON Schemas."""
    _require_agent_enabled(settings)
    return {"tools": mcp_server.list_tools()}


@router.post("/mcp/call")
async def call_mcp_tool(
    body: McpCallRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    mcp_server: Annotated[McpServer, Depends(_get_mcp_server)],
) -> dict[str, Any]:
    """Invoke a single MCP tool over authenticated HTTP."""
    _require_agent_enabled(settings)
    return await mcp_server.call_tool(body.name, body.arguments)


@router.post("/mcp")
async def handle_mcp_jsonrpc(
    request: Request,
    _session: Annotated[SessionData, Depends(require_csrf)],
    settings: Annotated[Settings, Depends(get_settings)],
    mcp_server: Annotated[McpServer, Depends(_get_mcp_server)],
) -> Response:
    """Handle JSON-RPC 2.0 MCP requests over authenticated HTTP."""
    _require_agent_enabled(settings)
    raw_bytes = await request.body()
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error"},
            },
        )
    response = await mcp_server.handle_jsonrpc(parsed)
    if response is None:
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    return JSONResponse(status_code=status.HTTP_200_OK, content=response)
