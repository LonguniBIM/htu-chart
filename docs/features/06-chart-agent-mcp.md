# 06 — Chart Agent Workspace, MCP & Isolated Sandbox (Phase 6 `VERIFIED`)

## 1. Sub-features
- **Shared `ChartContextService` (`backend/app/agent/context_service.py`, §7.1)**: Exposes active workspace/pane, `contract_id`, `root_symbol`, `timeframe`, `live_mode`, `playback_mode`, `visible_time_range`, `replay_cursor_time`, `selected_object_ids`, causal OHLCV bars, supplementary PNG captures, active indicators, and revisioned drawing objects via unified `CommandService`.
- **MCP Server (`backend/app/mcp/server.py`, §7.2)**: JSON-RPC 2.0 (`handle_jsonrpc`), stdio (`serve_stdio` / `python -m app.mcp.server`, proxied over authenticated loopback `McpLocalBridge` via `<data_dir>/agent_mcp_bridge.json` unless `--standalone`), and authenticated HTTP mirror (`/api/agent/mcp/tools`, `/api/agent/mcp/call`, `/api/agent/mcp`) exposing the 12 read-only/charting tools: `get_chart_context`, `get_bars`, `list_chart_objects`, `get_selected_objects`, `create_chart_objects`, `update_chart_objects`, `delete_chart_objects`, `capture_chart`, `validate_indicator`, `run_indicator_preview`, `apply_indicator`, `remove_indicator`.
- **Two-Tier Safe Indicator Execution (`R01`)**:
  - **Tier 1 (Default Everywhere, `backend/app/engine/indicators.py`)**: Declarative **Rule Spec DSL** (`RuleSpec`, `validate_rule_spec`, `evaluate_rule_spec` supporting `fvg`, `order_block`, `liquidity_sweep`, `ema`, `session_vwap`, `rsi`, `ema_crossover`, `price_threshold`, causal `extension_policy`, CME Globex `18:00 America/New_York` VWAP reset, and explicit `repaint_allowed=True` opt-in for `intrabar`).
  - **Tier 2 (Opt-in `AGENT_CUSTOM_CODE_ENABLED=false`, `backend/app/agent/sandbox.py`)**: Ephemeral OS-isolated container sandbox (`--network=none --read-only --cap-drop=ALL --security-opt=no-new-privileges --user 65534:65534 --memory=256m --cpus=0.5 --pids-limit=32`, zero host mounts/env-files, secret-stripped host `env`, OHLCV via stdin JSON, tree-kill + `rm -f` on timeout/overflow); fails closed (`SandboxDisabledError` / `SandboxUnavailableError`) if disabled or container runtime unavailable.
- **Authenticated Agent HTTP & WS Surface (`backend/app/api/routes_agent.py`, `ws_broadcaster.py`)**: `/api/agent/*` endpoints guarded by `require_session`/`require_csrf`, `/api/status` `agent` readiness snapshot, and `agent_context_update` / `agent_indicators_update` WebSocket events.
- **Frontend Agent / Copilot Bridge (`frontend/src/agent/`, `ChartPane.tsx`, `BacktestOverlayPrimitive.ts`, `App.tsx`)**:
  - `useAgentStore` (`agentStore.ts`) maintains canonical `150ms`-debounced bidirectional context sync (`scheduleContextSync` / `flushContextSync` / `applyWsContextUpdate`) with JSON fingerprint deduplication, `ensureContextSyncedForAction` fail-closed preflight preventing `/preview`, `/apply`, or `/capture` on stale context sync errors, and monotonic `contextRevision` + per-pane scope generation guards (`paneScopeGen`, `paneIndicatorsControllers`, `PUT /api/agent/context -> GET /api/agent/indicators` ordering).
  - `AgentPanel` (`AgentPanel.tsx`) & `TopToolbar` (`Agent` drawer toggle) expose shared Context/Capture status, collapsible 12-tool MCP catalog, shared `CommandService` Undo/Redo (`/api/agent/objects/undo`, `/redo`), Tier 1 8-preset Rule Spec JSON & Tier 2 Python editors, mandatory `1. Validate -> 2. Preview -> 3. Apply` controls, visibility toggles (`Lines`, `Zones`, `Markers`, `Preview`), active indicator `Remove`, and replay-filtered `created_by === "agent"` drawing `Select`/`Delete`.
  - `ChartPane.tsx` & `BacktestOverlayPrimitive.ts` keep attached primitives at 2 per pane, render active + `[Preview]` boxes (with 50% midpoint and muted mitigated/invalidated state), merge & sort markers, isolate `oscillator` lines onto `agent-oscillator` scale (`scaleMargins: { top: 0.72, bottom: 0.04 }`), refresh `loadPaneIndicators` in `applyLiveBarUpdate` on closed bars (or open bars for `intrabar` indicators), enforce `filterAgentOutputsByReplayCursor` & `filterDrawingsByReplayCursor` (fail-closed `source_bar_refs <= replay_cursor_time`, `end` anchor clamping, and `mitigated: false` / `invalidated: false` rewind state reconstruction when clamping `box.end_time > cursorTime`), and register `chart.takeScreenshot().toDataURL("image/png")` providers.

## 2. Entry Points
- **Backend & MCP**:
  - `backend/app/agent/context_service.py`, `backend/app/agent/sandbox.py`
  - `backend/app/mcp/server.py` (`python -m app.mcp.server`)
  - `backend/app/engine/indicators.py` (`RuleSpec`, `validate_rule_spec`, `evaluate_rule_spec`)
  - `backend/app/api/routes_agent.py` (`/api/agent/*`), `backend/app/api/routes_status.py` (`/api/status` `agent` summary)
  - `backend/app/services/ws_broadcaster.py` (`publish_agent_context_update`, `publish_agent_indicators_update`)
- **Frontend Agent Bridge & Chart Integration**:
  - `frontend/src/agent/agentStore.ts`, `frontend/src/agent/AgentPanel.tsx`
  - `frontend/src/api/types.ts`, `frontend/src/api/client.ts`, `frontend/src/api/wsClient.ts`
  - `frontend/src/backtest/BacktestOverlayPrimitive.ts`, `frontend/src/chart/ChartPane.tsx`
  - `frontend/src/replay/replayEngine.ts`, `frontend/src/layout/TopToolbar.tsx`, `frontend/src/App.tsx`, `frontend/src/styles/app.css`

## 3. Driving & Verification
- Backend `pytest` (`backend/tests/test_agent_context_mcp.py`, `backend/tests/test_agent_sandbox.py`, `backend/tests/test_indicators.py`):
  - Agent and UI observe identical `object_id` and `revision`; stale `expected_revision` fails `409`.
  - Replay mode `get_bars` / `list_chart_objects` / `run_indicator_preview` strictly hide bars & zones with `time > replay_cursor_time` or `detected_at_time > replay_cursor_time` (`F08`).
  - Arbitrary code sandbox rejects network/FS/`.env` reads and fails closed on hosts without container sandbox (`R01`).
  - Zero MCP tools expose real order placement (`SEC-001`).
- Frontend `vitest` & gates (`frontend/src/agent/agentUi.test.tsx`, `frontend/src/api/wsClient.test.ts`, `frontend/src/replay/replayEngine.test.ts`):
  - Verifies 8 Tier 1 presets, `150ms` debounce + WS anti-echo guards, mandatory 3-step `Validate -> Preview -> Apply` gate invalidation, `one_off_draw` OCC + `409` resync, PNG capture validation, 2-primitive invariant + `agent-oscillator` scale + replay cursor filtering, and `SLOP-002` timer isolation (`arch_check.py`).

## 4. Gotchas & Invariants
- Visual screenshots (`capture_chart`) are supplementary only; structured `(time, price)` JSON is always source of truth.
- Never allow Python AST filtering alone to act as a security boundary (`R01`).
- Debounce timers (`150ms`) for `scheduleContextSync` must live strictly inside `frontend/src/agent/agentStore.ts`, never in `frontend/src/chart/` or `frontend/src/drawings/` (`SLOP-002`).
