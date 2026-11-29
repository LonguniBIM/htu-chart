"""Pure-Python JSON-RPC 2.0 & stdio MCP server exposing 12 read-only/charting tools."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hmac
import json
import os
import secrets
import sys
import tempfile
from collections.abc import Mapping, Sequence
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


BRIDGE_FILENAME = "agent_mcp_bridge.json"
BRIDGE_UNAVAILABLE_MSG = (
    "Live backend MCP bridge unavailable; start the backend or pass --standalone"
)


class McpLocalBridge:
    """Authenticated loopback-only IPC bridge sharing live McpServer with stdio CLI."""

    def __init__(self, mcp_server: McpServer, data_dir: Path) -> None:
        self._mcp_server = mcp_server
        self._bridge_path = Path(data_dir) / BRIDGE_FILENAME
        self._token = secrets.token_hex(32)
        self._server: asyncio.AbstractServer | None = None
        self._port: int | None = None
        self._active_tasks: set[asyncio.Task[None]] = set()

    @property
    def bridge_path(self) -> Path:
        """Return path to the loopback bridge metadata file."""
        return self._bridge_path

    @property
    def port(self) -> int | None:
        """Return bound loopback TCP port when running."""
        return self._port

    async def start(self) -> int:
        """Bind strictly to 127.0.0.1:0 (SEC-003) and atomically write bridge metadata."""
        if self._server is not None and self._port is not None:
            return self._port
        self._bridge_path.parent.mkdir(parents=True, exist_ok=True)
        self._server = await asyncio.start_server(
            self._handle_connection,
            host="127.0.0.1",
            port=0,
            limit=16 * 1024 * 1024,
        )
        sockets = self._server.sockets
        if not sockets:
            raise RuntimeError("Failed to bind loopback MCP bridge socket")
        self._port = int(sockets[0].getsockname()[1])
        payload = json.dumps(
            {
                "host": "127.0.0.1",
                "port": self._port,
                "token": self._token,
                "pid": os.getpid(),
            },
            allow_nan=False,
            separators=(",", ":"),
        )
        tmp_file = tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=self._bridge_path.parent,
            prefix=".agent_mcp_bridge.",
            suffix=".tmp",
            delete=False,
        )
        tmp_path = Path(tmp_file.name)
        try:
            tmp_file.write(payload)
            tmp_file.flush()
            tmp_file.close()
            if os.name != "nt":
                os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, self._bridge_path)
        finally:
            if not tmp_file.closed:
                tmp_file.close()
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
        return self._port

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._active_tasks.add(task)
        try:
            while True:
                raw_line = await reader.readline()
                if not raw_line:
                    break
                try:
                    frame = json.loads(raw_line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    err = _jsonrpc_error(None, -32700, "Parse error")
                    payload_err = json.dumps({"ok": False, "response": err}) + "\n"
                    writer.write(payload_err.encode("utf-8"))
                    await writer.drain()
                    break

                if not isinstance(frame, Mapping):
                    err = _jsonrpc_error(None, -32600, "Invalid bridge frame")
                    payload_err = json.dumps({"ok": False, "response": err}) + "\n"
                    writer.write(payload_err.encode("utf-8"))
                    await writer.drain()
                    break

                auth_token = frame.get("auth_token")
                if not isinstance(auth_token, str) or not hmac.compare_digest(
                    auth_token, self._token
                ):
                    req = frame.get("request")
                    req_id = req.get("id") if isinstance(req, Mapping) else None
                    err = _jsonrpc_error(req_id, -32001, "Unauthorized MCP bridge token")
                    payload_err = json.dumps({"ok": False, "response": err}) + "\n"
                    writer.write(payload_err.encode("utf-8"))
                    await writer.drain()
                    break

                response = await self._mcp_server.handle_jsonrpc(frame.get("request"))
                out_frame = json.dumps(
                    {"ok": True, "response": response},
                    allow_nan=False,
                )
                writer.write((out_frame + "\n").encode("utf-8"))
                await writer.drain()
        except asyncio.CancelledError:
            raise
        except (OSError, RuntimeError, ValueError):
            return
        finally:
            if task is not None:
                self._active_tasks.discard(task)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def stop(self) -> None:
        """Remove bridge metadata file and close loopback server cleanly."""
        with contextlib.suppress(OSError):
            self._bridge_path.unlink(missing_ok=True)
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None
        self._port = None
        pending = list(self._active_tasks)
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


def _read_bridge_metadata(bridge_path: Path) -> tuple[str, int, str] | None:
    if not bridge_path.is_file():
        return None
    try:
        raw = json.loads(bridge_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict):
        return None
    host = raw.get("host")
    port = raw.get("port")
    token = raw.get("token")
    if (
        host != "127.0.0.1"
        or isinstance(port, bool)
        or not isinstance(port, int)
        or not (1 <= port <= 65535)
        or not isinstance(token, str)
        or not token
    ):
        return None
    return host, port, token


async def _proxy_jsonrpc_over_bridge(
    bridge_path: Path,
    rpc_message: Any,
    *,
    timeout_sec: float = 15.0,
) -> dict[str, Any] | list[dict[str, Any]] | None:
    info = _read_bridge_metadata(bridge_path)
    if info is None:
        raise ConnectionError(BRIDGE_UNAVAILABLE_MSG)
    host, port, token = info
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, limit=16 * 1024 * 1024),
            timeout=2.0,
        )
    except (OSError, TimeoutError) as exc:
        raise ConnectionError(BRIDGE_UNAVAILABLE_MSG) from exc
    try:
        frame = json.dumps(
            {"auth_token": token, "request": rpc_message},
            allow_nan=False,
            separators=(",", ":"),
        )
        writer.write((frame + "\n").encode("utf-8"))
        await asyncio.wait_for(writer.drain(), timeout=2.0)
        raw_resp = await asyncio.wait_for(reader.readline(), timeout=timeout_sec)
        if not raw_resp:
            raise ConnectionError(BRIDGE_UNAVAILABLE_MSG)
        decoded = json.loads(raw_resp.decode("utf-8"))
        if not isinstance(decoded, dict) or "response" not in decoded:
            raise ConnectionError(BRIDGE_UNAVAILABLE_MSG)
        return decoded["response"]
    except (OSError, TimeoutError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ConnectionError(BRIDGE_UNAVAILABLE_MSG) from exc
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()


async def _serve_stdio_via_bridge(
    bridge_path: Path,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
) -> None:
    in_stream = stdin or sys.stdin
    out_stream = stdout or sys.stdout
    while True:
        line = await asyncio.to_thread(in_stream.readline)
        if line == "":
            break
        stripped = line.strip()
        if not stripped:
            continue
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            err = _jsonrpc_error(None, -32700, "Parse error")
            out_stream.write(json.dumps(err, allow_nan=False) + "\n")
            out_stream.flush()
            continue

        try:
            response = await _proxy_jsonrpc_over_bridge(bridge_path, parsed)
        except ConnectionError:
            if isinstance(parsed, Mapping):
                if "id" not in parsed:
                    continue
                response = _jsonrpc_error(parsed.get("id"), -32002, BRIDGE_UNAVAILABLE_MSG)
            elif isinstance(parsed, list):
                errs = [
                    _jsonrpc_error(item.get("id"), -32002, BRIDGE_UNAVAILABLE_MSG)
                    for item in parsed
                    if isinstance(item, Mapping) and "id" in item
                ]
                response = errs or None
            else:
                response = _jsonrpc_error(None, -32002, BRIDGE_UNAVAILABLE_MSG)

        if response is not None:
            out_stream.write(json.dumps(response, allow_nan=False) + "\n")
            out_stream.flush()


async def _run_stdio_cli(
    argv: Sequence[str] | None = None,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
) -> None:
    parser = argparse.ArgumentParser(description="TopstepX Chart MCP stdio server")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument(
        "--standalone",
        action="store_true",
        help="Run an isolated standalone MCP context instead of bridging to the live backend",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    settings = load_settings()
    data_dir = Path(args.data_dir) if args.data_dir is not None else Path(settings.data_dir)

    if not args.standalone:
        await _serve_stdio_via_bridge(
            data_dir / BRIDGE_FILENAME,
            stdin=stdin,
            stdout=stdout,
        )
        return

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
        await server.serve_stdio(stdin=stdin, stdout=stdout)
    finally:
        await context_service._sandbox_runner.stop()
        sqlite_store.close()


if __name__ == "__main__":
    asyncio.run(_run_stdio_cli())
