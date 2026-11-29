"""Pure-Python JSON-RPC 2.0 & stdio MCP server exposing 12 read-only/charting tools."""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, TextIO

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, ValidationError

from app.agent.context_service import (
    AgentDisabledError,
    ChartContextService,
    DataQualityError,
    IndicatorNotFoundError,
    IndicatorWorkflowOrderError,
    PaneNotFoundError,
)
from app.agent.sandbox import (
    AgentSandboxError,
    SandboxDisabledError,
    SandboxExecutionError,
    SandboxTimeoutError,
    SandboxUnavailableError,
    SandboxValidationError,
)
from app.config import Settings, load_settings
from app.security import redact_secrets
from app.services.command_service import CommandService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import (
    DrawingConflictError,
    DrawingNotFoundError,
    DrawingStoreError,
    IdempotencyConflictError,
    RevisionConflictError,
    ScopeLimitError,
    SqliteStore,
)

ALLOWED_MCP_TOOLS: tuple[str, ...] = (
    "get_chart_context",
    "get_bars",
    "list_chart_objects",
    "get_selected_objects",
    "create_chart_objects",
    "update_chart_objects",
    "delete_chart_objects",
    "capture_chart",
    "validate_indicator",
    "run_indicator_preview",
    "apply_indicator",
    "remove_indicator",
)
_ALLOWED_TOOL_SET = frozenset(ALLOWED_MCP_TOOLS)


class GetChartContextArgs(BaseModel):
    """Input schema for MCP tool get_chart_context."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None


class GetBarsArgs(BaseModel):
    """Input schema for MCP tool get_bars."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    symbol: str | None = None
    root_symbol: str | None = None
    contract_id: str | None = None
    timeframe: str | None = None
    start_time: StrictInt | None = None
    end_time: StrictInt | None = None
    limit: StrictInt | None = Field(default=None, ge=1, le=100000)
    include_partial: StrictBool = False
    resample_from: str | None = None
    replay_cursor_time: StrictInt | None = None


class ListChartObjectsArgs(BaseModel):
    """Input schema for MCP tool list_chart_objects."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    symbol: str | None = None
    root_symbol: str | None = None
    contract_id: str | None = None
    replay_cursor_time: StrictInt | None = None


class GetSelectedObjectsArgs(BaseModel):
    """Input schema for MCP tool get_selected_objects."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None


class CreateChartObjectsArgs(BaseModel):
    """Input schema for MCP tool create_chart_objects."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    expected_revision: StrictInt = Field(ge=0)
    objects: list[dict[str, Any]] = Field(min_length=1, max_length=500)
    idempotency_key: str | None = None
    symbol: str | None = None
    root_symbol: str | None = None
    contract_id: str | None = None


class UpdateChartObjectsArgs(BaseModel):
    """Input schema for MCP tool update_chart_objects."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    expected_revision: StrictInt = Field(ge=0)
    updates: list[dict[str, Any]] = Field(min_length=1, max_length=500)
    idempotency_key: str | None = None
    symbol: str | None = None
    root_symbol: str | None = None
    contract_id: str | None = None


class DeleteChartObjectsArgs(BaseModel):
    """Input schema for MCP tool delete_chart_objects."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    expected_revision: StrictInt = Field(ge=0)
    object_ids: list[str] = Field(min_length=1, max_length=500)
    idempotency_key: str | None = None
    symbol: str | None = None
    root_symbol: str | None = None
    contract_id: str | None = None


class CaptureChartArgs(BaseModel):
    """Input schema for MCP tool capture_chart."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None


class ValidateIndicatorArgs(BaseModel):
    """Input schema for MCP tool validate_indicator."""

    model_config = ConfigDict(extra="forbid")

    tier: Literal["rule_spec", "custom_code"] = "rule_spec"
    rule_spec: dict[str, Any] | None = None
    code: str | None = None
    params: dict[str, Any] | None = None
    confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close"
    repaint_allowed: StrictBool = False


class RunIndicatorPreviewArgs(BaseModel):
    """Input schema for MCP tool run_indicator_preview."""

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


class ApplyIndicatorArgs(BaseModel):
    """Input schema for MCP tool apply_indicator."""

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


class RemoveIndicatorArgs(BaseModel):
    """Input schema for MCP tool remove_indicator."""

    model_config = ConfigDict(extra="forbid")

    workspace_id: str = "default"
    pane_id: str | None = None
    indicator_id: str


_TOOL_SPECS: tuple[tuple[str, str, type[BaseModel]], ...] = (
    (
        "get_chart_context",
        "Read active workspace/pane symbol, contract, timeframe, replay cursor, and indicators.",
        GetChartContextArgs,
    ),
    (
        "get_bars",
        "Read validated OHLCV bars for target pane clamped strictly to replay cursor.",
        GetBarsArgs,
    ),
    (
        "list_chart_objects",
        "List domain-coordinate drawing objects in pane scope filtered by replay cursor.",
        ListChartObjectsArgs,
    ),
    (
        "get_selected_objects",
        "Read currently selected drawing objects in target pane.",
        GetSelectedObjectsArgs,
    ),
    (
        "create_chart_objects",
        "Atomically create domain-coordinate drawing objects via CommandService OCC.",
        CreateChartObjectsArgs,
    ),
    (
        "update_chart_objects",
        "Atomically update domain-coordinate drawing objects via CommandService OCC.",
        UpdateChartObjectsArgs,
    ),
    (
        "delete_chart_objects",
        "Atomically delete drawing objects via CommandService OCC.",
        DeleteChartObjectsArgs,
    ),
    (
        "capture_chart",
        "Get structured (time, price) chart summary and cursor-safe supplementary PNG snapshot.",
        CaptureChartArgs,
    ),
    (
        "validate_indicator",
        "Validate Tier 1 Rule Spec JSON or Tier 2 Python syntax/entrypoint before preview.",
        ValidateIndicatorArgs,
    ),
    (
        "run_indicator_preview",
        "Run causal dry-run preview of a validated Tier 1 or Tier 2 indicator.",
        RunIndicatorPreviewArgs,
    ),
    (
        "apply_indicator",
        "Apply a previewed indicator to target pane or commit one_off_draw objects.",
        ApplyIndicatorArgs,
    ),
    (
        "remove_indicator",
        "Remove an active indicator from target pane.",
        RemoveIndicatorArgs,
    ),
)


def _build_strict_json_schema(model_cls: type[BaseModel]) -> dict[str, Any]:
    schema = model_cls.model_json_schema()
    schema.setdefault("type", "object")
    schema["additionalProperties"] = False
    return schema


def _jsonrpc_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


class McpServer:
    """12-tool read-only charting MCP server (JSON-RPC 2.0 + stdio + HTTP mirror)."""

    def __init__(
        self,
        settings: Settings,
        context_service: ChartContextService,
    ) -> None:
        self._settings = settings
        self._context = context_service
        self._schema_by_tool: dict[str, type[BaseModel]] = {
            name: model_cls for name, _, model_cls in _TOOL_SPECS
        }
        self._tool_defs: list[dict[str, Any]] = [
            {
                "name": name,
                "description": desc,
                "inputSchema": _build_strict_json_schema(model_cls),
            }
            for name, desc, model_cls in _TOOL_SPECS
        ]

    def _redaction_secrets(self) -> tuple[str, ...]:
        return (
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
            self._settings.telegram_bot_token,
            self._settings.telegram_chat_id,
        )

    def _error_payload(self, exc: Exception) -> dict[str, Any]:
        msg = redact_secrets(str(exc), self._redaction_secrets())
        code = "internal_error"
        extra: dict[str, Any] = {}
        if isinstance(exc, AgentDisabledError):
            code = "agent_disabled"
        elif isinstance(exc, PaneNotFoundError):
            code = "pane_not_found"
        elif isinstance(exc, IndicatorWorkflowOrderError):
            code = "indicator_workflow_order"
        elif isinstance(exc, IndicatorNotFoundError):
            code = "indicator_not_found"
        elif isinstance(exc, DataQualityError):
            code = "data_quality_error"
        elif isinstance(exc, SandboxDisabledError):
            code = "sandbox_disabled"
        elif isinstance(exc, SandboxUnavailableError):
            code = "sandbox_unavailable"
        elif isinstance(exc, SandboxTimeoutError):
            code = "sandbox_timeout"
        elif isinstance(exc, SandboxValidationError):
            code = "sandbox_validation_error"
        elif isinstance(exc, SandboxExecutionError):
            code = "sandbox_execution_error"
        elif isinstance(exc, RevisionConflictError):
            code = "revision_conflict"
            extra = {
                "current_revision": exc.current_revision,
                "expected_revision": exc.expected_revision,
            }
        elif isinstance(exc, IdempotencyConflictError):
            code = "idempotency_key_conflict"
        elif isinstance(exc, DrawingConflictError):
            code = "drawing_conflict"
            extra = {"drawing_id": exc.drawing_id}
        elif isinstance(exc, DrawingNotFoundError):
            code = "drawing_not_found"
            extra = {"drawing_id": exc.drawing_id}
        elif isinstance(exc, ScopeLimitError):
            code = "scope_limit_exceeded"
            extra = {"limit": exc.limit}
        elif isinstance(exc, ValueError):
            code = "validation_error"
        return {"code": code, "message": msg, **extra}

    def list_tools(self) -> list[dict[str, Any]]:
        """Return MCP tool definitions with strict JSON Schemas."""
        return [dict(item) for item in self._tool_defs]

    async def call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Validate tool name and arguments, execute tool, and return MCP content envelope."""
        if not self._settings.agent_enabled:
            err = {
                "code": "agent_disabled",
                "message": "Chart Agent is disabled (AGENT_ENABLED=false)",
            }
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }

        if name not in _ALLOWED_TOOL_SET:
            err = {"code": "unknown_tool", "message": f"Unknown MCP tool: {name!r}"}
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }

        if arguments is not None and not isinstance(arguments, Mapping):
            err = {"code": "invalid_params", "message": "Tool arguments must be a JSON object"}
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }

        model_cls = self._schema_by_tool[name]
        try:
            parsed_args = model_cls.model_validate(dict(arguments or {}))
        except ValidationError as exc:
            err = {
                "code": "invalid_params",
                "message": redact_secrets(str(exc), self._redaction_secrets()),
            }
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }

        try:
            payload = await self._dispatch_tool(name, parsed_args)
        except (
            AgentDisabledError,
            PaneNotFoundError,
            IndicatorWorkflowOrderError,
            IndicatorNotFoundError,
            DataQualityError,
            AgentSandboxError,
            DrawingStoreError,
            ValueError,
        ) as exc:
            err = self._error_payload(exc)
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }
        except Exception as exc:
            err = {
                "code": "internal_error",
                "message": redact_secrets(str(exc), self._redaction_secrets()),
            }
            return {
                "content": [{"type": "text", "text": json.dumps(err, allow_nan=False)}],
                "structuredContent": err,
                "isError": True,
            }

        return {
            "content": [{"type": "text", "text": json.dumps(payload, allow_nan=False)}],
            "structuredContent": payload,
            "isError": False,
        }

    async def _dispatch_tool(self, name: str, args: BaseModel) -> dict[str, Any]:
        if isinstance(args, GetChartContextArgs):
            return await self._context.get_chart_context(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
            )
        if isinstance(args, GetBarsArgs):
            return await self._context.get_bars(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                symbol=args.symbol,
                root_symbol=args.root_symbol,
                contract_id=args.contract_id,
                timeframe=args.timeframe,
                start_time=args.start_time,
                end_time=args.end_time,
                limit=args.limit,
                include_partial=args.include_partial,
                resample_from=args.resample_from,
                replay_cursor_time=args.replay_cursor_time,
            )
        if isinstance(args, ListChartObjectsArgs):
            return await self._context.list_chart_objects(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                symbol=args.symbol,
                root_symbol=args.root_symbol,
                contract_id=args.contract_id,
                replay_cursor_time=args.replay_cursor_time,
            )
        if isinstance(args, GetSelectedObjectsArgs):
            return await self._context.get_selected_objects(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
            )
        if isinstance(args, CreateChartObjectsArgs):
            return await self._context.create_chart_objects(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                expected_revision=args.expected_revision,
                objects=args.objects,
                idempotency_key=args.idempotency_key,
                symbol=args.symbol,
                root_symbol=args.root_symbol,
                contract_id=args.contract_id,
            )
        if isinstance(args, UpdateChartObjectsArgs):
            return await self._context.update_chart_objects(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                expected_revision=args.expected_revision,
                updates=args.updates,
                idempotency_key=args.idempotency_key,
                symbol=args.symbol,
                root_symbol=args.root_symbol,
                contract_id=args.contract_id,
            )
        if isinstance(args, DeleteChartObjectsArgs):
            return await self._context.delete_chart_objects(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                expected_revision=args.expected_revision,
                object_ids=args.object_ids,
                idempotency_key=args.idempotency_key,
                symbol=args.symbol,
                root_symbol=args.root_symbol,
                contract_id=args.contract_id,
            )
        if isinstance(args, CaptureChartArgs):
            return await self._context.capture_chart(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
            )
        if isinstance(args, ValidateIndicatorArgs):
            return await self._context.validate_indicator(
                tier=args.tier,
                rule_spec=args.rule_spec,
                code=args.code,
                params=args.params,
                confirmation_timing=args.confirmation_timing,
                repaint_allowed=args.repaint_allowed,
            )
        if isinstance(args, RunIndicatorPreviewArgs):
            return await self._context.run_indicator_preview(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                tier=args.tier,
                rule_spec=args.rule_spec,
                code=args.code,
                params=args.params,
                confirmation_timing=args.confirmation_timing,
                repaint_allowed=args.repaint_allowed,
                spec_digest=args.spec_digest,
                contract_id=args.contract_id,
                limit=args.limit,
                resample_from=args.resample_from,
                replay_cursor_time=args.replay_cursor_time,
            )
        if isinstance(args, ApplyIndicatorArgs):
            return await self._context.apply_indicator(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                tier=args.tier,
                rule_spec=args.rule_spec,
                code=args.code,
                params=args.params,
                confirmation_timing=args.confirmation_timing,
                repaint_allowed=args.repaint_allowed,
                spec_digest=args.spec_digest,
                preview_token=args.preview_token,
                indicator_id=args.indicator_id,
                name=args.name,
                expected_revision=args.expected_revision,
                idempotency_key=args.idempotency_key,
                contract_id=args.contract_id,
                limit=args.limit,
                resample_from=args.resample_from,
                replay_cursor_time=args.replay_cursor_time,
            )
        if isinstance(args, RemoveIndicatorArgs):
            return await self._context.remove_indicator(
                workspace_id=args.workspace_id,
                pane_id=args.pane_id,
                indicator_id=args.indicator_id,
            )
        raise ValueError(f"Unsupported tool: {name!r}")

    async def _handle_single_jsonrpc(self, message: Any) -> dict[str, Any] | None:
        if not isinstance(message, Mapping):
            return _jsonrpc_error(None, -32600, "Invalid Request")
        has_id = "id" in message
        req_id = message.get("id")
        if message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str):
            return _jsonrpc_error(req_id if has_id else None, -32600, "Invalid Request")

        method = message["method"]
        params = message.get("params")

        if method == "notifications/initialized":
            if not has_id:
                return None
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "initialize":
            result: dict[str, Any] = {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "topstep-chart-mcp", "version": "0.1.0"},
            }
            return {"jsonrpc": "2.0", "id": req_id, "result": result} if has_id else None

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}} if has_id else None

        if method == "tools/list":
            res = {"tools": self.list_tools()}
            return {"jsonrpc": "2.0", "id": req_id, "result": res} if has_id else None

        if method == "tools/call":
            if not isinstance(params, Mapping):
                return (
                    _jsonrpc_error(req_id, -32602, "Invalid params: expected object")
                    if has_id
                    else None
                )
            tool_name = params.get("name")
            tool_args = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return (
                    _jsonrpc_error(req_id, -32602, "Invalid params: 'name' string required")
                    if has_id
                    else None
                )
            if tool_args is not None and not isinstance(tool_args, Mapping):
                return (
                    _jsonrpc_error(req_id, -32602, "Invalid params: 'arguments' must be an object")
                    if has_id
                    else None
                )
            if tool_name not in _ALLOWED_TOOL_SET:
                return (
                    _jsonrpc_error(req_id, -32601, f"Unknown tool: {tool_name!r}")
                    if has_id
                    else None
                )
            tool_res = await self.call_tool(tool_name, tool_args)
            return {"jsonrpc": "2.0", "id": req_id, "result": tool_res} if has_id else None

        return _jsonrpc_error(req_id, -32601, f"Method not found: {method!r}") if has_id else None

    async def handle_jsonrpc(
        self,
        message: Mapping[str, Any] | list[Any] | str | bytes,
    ) -> dict[str, Any] | list[dict[str, Any]] | None:
        """Handle a single or batch JSON-RPC 2.0 MCP message."""
        if isinstance(message, (str, bytes)):
            try:
                raw_text = message.decode("utf-8") if isinstance(message, bytes) else message
                parsed = json.loads(raw_text)
            except (UnicodeDecodeError, json.JSONDecodeError):
                return _jsonrpc_error(None, -32700, "Parse error")
        else:
            parsed = message

        if isinstance(parsed, list):
            if not parsed:
                return _jsonrpc_error(None, -32600, "Invalid Request: empty batch")
            responses: list[dict[str, Any]] = []
            for item in parsed:
                resp = await self._handle_single_jsonrpc(item)
                if resp is not None:
                    responses.append(resp)
            return responses or None

        return await self._handle_single_jsonrpc(parsed)

    async def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> None:
        """Run line-delimited JSON-RPC 2.0 MCP loop over stdio streams."""
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        while True:
            line = await asyncio.to_thread(in_stream.readline)
            if line == "":
                break
            stripped = line.strip()
            if not stripped:
                continue
            response = await self.handle_jsonrpc(stripped)
            if response is not None:
                out_stream.write(json.dumps(response, allow_nan=False) + "\n")
                out_stream.flush()


async def _run_stdio_cli() -> None:
    settings = load_settings()
    data_dir = Path(settings.data_dir)
    sqlite_store = SqliteStore(data_dir / "metadata.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(data_dir, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    context_service = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
    )
    server = McpServer(settings, context_service)
    try:
        await server.serve_stdio()
    finally:
        await context_service._sandbox_runner.stop()
        sqlite_store.close()


if __name__ == "__main__":
    asyncio.run(_run_stdio_cli())
