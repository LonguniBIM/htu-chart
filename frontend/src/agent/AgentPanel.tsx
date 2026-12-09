import { useMemo, useState } from "react";
import type {
  AgentConfirmationTiming,
  AgentContextUpdateRequest,
  AgentRuleSpec,
  StatusResponse,
} from "../api/types";
import { useChartSettingsStore } from "../chart/chartSettingsStore";
import { filterDrawingsByReplayCursor } from "../replay/replayEngine";
import { useReplayStore } from "../replay/replayStore";
import {
  buildDrawingScopeKey,
  useDrawingStore,
  type DrawingScopeTarget,
} from "../store/drawingStore";
import {
  AGENT_RULE_PRESETS,
  computeAgentDraftFingerprint,
  useAgentStore,
  type AgentRulePresetKey,
  type AgentTargetPaneInfo,
} from "./agentStore";

export interface AgentPanelProps {
  activeTarget: AgentTargetPaneInfo | null;
  activeDrawingScope: DrawingScopeTarget | null;
  statusData: StatusResponse | null;
  contextUpdateRequest?: AgentContextUpdateRequest | null | undefined;
}

const PRESET_LABELS: Record<AgentRulePresetKey, string> = {
  fvg: "FVG Zones",
  order_block: "Order Blocks",
  liquidity_sweep: "Liquidity Sweeps",
  ema: "EMA (20)",
  session_vwap: "Session VWAP",
  session_breaks: "Session Breaks (Globex 18:00 ET)",
  trend_magic: "Trend Magic (20, 5, 1.0)",
  bt7h: "BT_7H (405m POI)",
  rsi: "RSI (14)",
  ema_crossover: "EMA Crossover",
  price_threshold: "Price Threshold (One-Off)",
};

function parseRuleSpecMode(ruleSpecText: string): "one_off_draw" | "live_indicator" {
  try {
    const parsed = JSON.parse(ruleSpecText) as Partial<AgentRuleSpec>;
    return parsed?.mode === "one_off_draw" ? "one_off_draw" : "live_indicator";
  } catch {
    return "live_indicator";
  }
}

export function AgentPanel({
  activeTarget,
  activeDrawingScope,
  statusData,
  contextUpdateRequest,
}: AgentPanelProps) {
  const isOpen = useAgentStore((s) => s.isOpen);
  const workspaceId = useAgentStore((s) => s.workspaceId);
  const contextRevision = useAgentStore((s) => s.contextRevision);
  const visibleRangesByPane = useAgentStore((s) => s.visibleRangesByPane);

  const tier = useAgentStore((s) => s.tier);
  const selectedPreset = useAgentStore((s) => s.selectedPreset);
  const ruleSpecText = useAgentStore((s) => s.ruleSpecText);
  const customCode = useAgentStore((s) => s.customCode);
  const customParamsText = useAgentStore((s) => s.customParamsText);
  const customName = useAgentStore((s) => s.customName);
  const confirmationTiming = useAgentStore((s) => s.confirmationTiming);
  const repaintAllowed = useAgentStore((s) => s.repaintAllowed);

  const validationResult = useAgentStore((s) => s.validationResult);
  const validatedDraftFingerprint = useAgentStore((s) => s.validatedDraftFingerprint);
  const previewResult = useAgentStore((s) => s.previewResult);
  const previewDraftFingerprint = useAgentStore((s) => s.previewDraftFingerprint);
  const indicatorsByPane = useAgentStore((s) => s.indicatorsByPane);

  const mcpTools = useAgentStore((s) => s.mcpTools);
  const mcpToolsLoaded = useAgentStore((s) => s.mcpToolsLoaded);
  const mcpToolsLoading = useAgentStore((s) => s.mcpToolsLoading);

  const showLines = useAgentStore((s) => s.showLines);
  const showBoxes = useAgentStore((s) => s.showBoxes);
  const showMarkers = useAgentStore((s) => s.showMarkers);
  const showPreview = useAgentStore((s) => s.showPreview);
  const showClosedBt7h = useAgentStore((s) => s.showClosedBt7h);
  const trendMagicTableVisible = useChartSettingsStore((s) => s.trendMagicTableVisible);
  const toggleTrendMagicTableVisible = useChartSettingsStore((s) => s.toggleTrendMagicTableVisible);

  const syncingContext = useAgentStore((s) => s.syncingContext);
  const validating = useAgentStore((s) => s.validating);
  const previewing = useAgentStore((s) => s.previewing);
  const applying = useAgentStore((s) => s.applying);
  const removingId = useAgentStore((s) => s.removingId);
  const capturing = useAgentStore((s) => s.capturing);
  const undoingObjects = useAgentStore((s) => s.undoingObjects);
  const lastCapture = useAgentStore((s) => s.lastCapture);
  const error = useAgentStore((s) => s.error);
  const notice = useAgentStore((s) => s.notice);

  const togglePanel = useAgentStore((s) => s.togglePanel);
  const setTier = useAgentStore((s) => s.setTier);
  const selectPreset = useAgentStore((s) => s.selectPreset);
  const setRuleSpecText = useAgentStore((s) => s.setRuleSpecText);
  const setCustomCode = useAgentStore((s) => s.setCustomCode);
  const setCustomParamsText = useAgentStore((s) => s.setCustomParamsText);
  const setCustomName = useAgentStore((s) => s.setCustomName);
  const setConfirmationTiming = useAgentStore((s) => s.setConfirmationTiming);
  const setRepaintAllowed = useAgentStore((s) => s.setRepaintAllowed);
  const toggleOverlayFlag = useAgentStore((s) => s.toggleOverlayFlag);
  const toggleShowClosedBt7h = useAgentStore((s) => s.toggleShowClosedBt7h);
  const clearPreview = useAgentStore((s) => s.clearPreview);
  const syncContextNow = useAgentStore((s) => s.syncContextNow);
  const validateDraft = useAgentStore((s) => s.validateDraft);
  const runPreview = useAgentStore((s) => s.runPreview);
  const applyCurrentIndicator = useAgentStore((s) => s.applyCurrentIndicator);
  const removeActiveIndicator = useAgentStore((s) => s.removeActiveIndicator);
  const undoAgentScope = useAgentStore((s) => s.undoAgentScope);
  const redoAgentScope = useAgentStore((s) => s.redoAgentScope);
  const capturePaneSnapshot = useAgentStore((s) => s.capturePaneSnapshot);
  const loadMcpTools = useAgentStore((s) => s.loadMcpTools);

  const [mcpExpanded, setMcpExpanded] = useState(false);

  const drawingScopeKey =
    activeDrawingScope !== null
      ? buildDrawingScopeKey(
          activeDrawingScope.symbol,
          activeDrawingScope.contractId,
          activeDrawingScope.paneId,
        )
      : "";
  const scopeState = useDrawingStore((s) =>
    drawingScopeKey ? s.scopes[drawingScopeKey] : undefined,
  );
  const selectedDrawingId = useDrawingStore((s) =>
    drawingScopeKey ? (s.selectedByScope[drawingScopeKey] ?? null) : null,
  );
  const replayTarget = useReplayStore((s) => s.target);
  const replaySession = useReplayStore((s) => s.session);
  const isReplayActiveOnPane =
    activeTarget !== null &&
    replaySession !== null &&
    replayTarget !== null &&
    replayTarget.paneId === activeTarget.paneId &&
    replayTarget.contractId.trim().toUpperCase() ===
      (activeTarget.contractId ?? "").trim().toUpperCase() &&
    replayTarget.timeframe === activeTarget.timeframe &&
    replayTarget.liveMode === activeTarget.liveMode;
  const replayCursorTime = isReplayActiveOnPane
    ? (replaySession.bars[replaySession.cursorIndex]?.time ?? null)
    : null;

  const agentDrawings = useMemo(() => {
    const rawDrawings = scopeState?.drawings ?? [];
    const visibleDrawings =
      replayCursorTime !== null
        ? filterDrawingsByReplayCursor(rawDrawings, replayCursorTime)
        : rawDrawings;
    return visibleDrawings.filter((d) => d.created_by === "agent");
  }, [replayCursorTime, scopeState?.drawings]);

  if (!isOpen) {
    return null;
  }

  const paneId = activeTarget?.paneId ?? "";
  const activeIndicators = paneId ? (indicatorsByPane[paneId] ?? []) : [];
  const visibleRange = paneId ? visibleRangesByPane[paneId] : undefined;
  const selectedIds = selectedDrawingId ? [selectedDrawingId] : [];
  const scopeRevision = scopeState?.scopeRevision ?? 0;
  const canUndo = Boolean(scopeState?.canUndo);
  const canRedo = Boolean(scopeState?.canRedo);
  const drawingMutating = Boolean(scopeState?.mutating) || undoingObjects;

  const currentFingerprint = computeAgentDraftFingerprint({
    tier,
    ruleSpecText,
    customCode,
    customParamsText,
    confirmationTiming,
    repaintAllowed,
    customName,
  });
  const isCurrentValidated =
    validationResult !== null &&
    validationResult.valid &&
    validatedDraftFingerprint === currentFingerprint;
  const isCurrentPreviewed =
    previewResult !== null &&
    previewDraftFingerprint === currentFingerprint &&
    activeTarget !== null &&
    previewResult.pane_id === activeTarget.paneId;

  const draftMode = tier === "rule_spec" ? parseRuleSpecMode(ruleSpecText) : "live_indicator";
  const applyButtonLabel =
    draftMode === "one_off_draw" ? "3. Commit Agent Drawings" : "3. Apply Indicator";

  const agentStatus = statusData?.agent;
  const customCodeEnabled = agentStatus?.custom_code_enabled ?? false;
  const sandboxAvailable = agentStatus?.sandbox_available ?? false;

  const handleSyncContext = () => {
    if (contextUpdateRequest !== null && contextUpdateRequest !== undefined) {
      void syncContextNow(contextUpdateRequest);
      return;
    }
    if (activeTarget === null) {
      return;
    }
    void syncContextNow({
      workspace_id: workspaceId,
      active_pane_id: activeTarget.paneId,
      panes: [
        {
          pane_id: activeTarget.paneId,
          root_symbol: activeTarget.rootSymbol,
          contract_id: activeTarget.contractId,
          timeframe: activeTarget.timeframe,
          live_mode: activeTarget.liveMode,
          playback_mode: activeTarget.playbackMode,
          visible_time_range: visibleRange ?? null,
          replay_cursor_time: activeTarget.replayCursorTime,
          selected_object_ids: selectedIds,
        },
      ],
    });
  };

  const handleToggleMcp = () => {
    const next = !mcpExpanded;
    setMcpExpanded(next);
    if (next && !mcpToolsLoaded && !mcpToolsLoading) {
      void loadMcpTools();
    }
  };

  return (
    <aside className="agent-drawer" aria-label="Chart Agent Workspace">
      <div className="agent-drawer__header">
        <div>
          <strong>Chart Agent Workspace</strong>
          {activeTarget !== null && (
            <span className="terminal-badge">
              {activeTarget.paneId} · {activeTarget.rootSymbol} · {activeTarget.timeframe} ·{" "}
              {activeTarget.contractId ?? "Unresolved"}
            </span>
          )}
        </div>
        <button type="button" className="terminal-button" onClick={togglePanel}>
          Close
        </button>
      </div>

      <section className="agent-section" aria-label="Shared Context and Capture">
        <div className="agent-section__title">Shared Context &amp; Capture</div>
        <div className="agent-context-grid">
          <div className="agent-context-item">
            <span>Context Rev</span>
            <strong>{contextRevision}</strong>
          </div>
          <div className="agent-context-item">
            <span>Mode</span>
            <strong
              className={`agent-mode-badge ${
                activeTarget?.playbackMode === "replay"
                  ? "agent-mode-badge--replay"
                  : "agent-mode-badge--live"
              }`}
            >
              {activeTarget?.playbackMode === "replay"
                ? `REPLAY @ ${activeTarget.replayCursorTime ?? "--"}`
                : "LIVE"}
            </strong>
          </div>
          <div className="agent-context-item">
            <span>Visible Range</span>
            <strong>
              {visibleRange !== undefined
                ? `${visibleRange.from}..${visibleRange.to}`
                : "--"}
            </strong>
          </div>
          <div className="agent-context-item">
            <span>Selected Objects</span>
            <strong>{selectedIds.length > 0 ? selectedIds.join(", ") : "None"}</strong>
          </div>
          <div className="agent-context-item">
            <span>Scope Rev</span>
            <strong>{scopeRevision}</strong>
          </div>
          <div className="agent-context-item">
            <span>Agent Runtime</span>
            <strong>
              {agentStatus?.enabled === false
                ? "Disabled"
                : customCodeEnabled
                  ? sandboxAvailable
                    ? "Tier 1+2 Ready"
                    : "Tier 2 Unavailable"
                  : "Tier 1 Only"}
            </strong>
          </div>
        </div>

        <div className="agent-actions-row">
          <button
            type="button"
            className="terminal-button"
            disabled={activeTarget === null || syncingContext}
            onClick={handleSyncContext}
          >
            {syncingContext ? "Syncing..." : "Sync Context"}
          </button>
          <button
            type="button"
            className="terminal-button"
            disabled={activeTarget === null || capturing}
            onClick={() => {
              if (activeTarget !== null) {
                void capturePaneSnapshot(activeTarget.paneId);
              }
            }}
          >
            {capturing ? "Capturing..." : "Capture PNG Snapshot"}
          </button>
          <button
            type="button"
            className="terminal-button"
            aria-label="Agent Undo"
            disabled={
              activeTarget === null ||
              activeDrawingScope === null ||
              !activeDrawingScope.contractId ||
              !canUndo ||
              drawingMutating
            }
            onClick={() => {
              if (activeTarget !== null && activeDrawingScope !== null) {
                void undoAgentScope(activeTarget.paneId, activeDrawingScope);
              }
            }}
          >
            Undo
          </button>
          <button
            type="button"
            className="terminal-button"
            aria-label="Agent Redo"
            disabled={
              activeTarget === null ||
              activeDrawingScope === null ||
              !activeDrawingScope.contractId ||
              !canRedo ||
              drawingMutating
            }
            onClick={() => {
              if (activeTarget !== null && activeDrawingScope !== null) {
                void redoAgentScope(activeTarget.paneId, activeDrawingScope);
              }
            }}
          >
            Redo
          </button>
        </div>

        <p className="agent-note">
          Structured (time, price) JSON is source of truth; PNG snapshots are supplementary visual
          context only.
        </p>

        {lastCapture !== null && (
          <div className="agent-capture-meta">
            Last capture: {lastCapture.pane_id} ({lastCapture.width}×{lastCapture.height},{" "}
            {lastCapture.playback_mode})
          </div>
        )}

        <div>
          <button
            type="button"
            className="terminal-button"
            aria-expanded={mcpExpanded}
            onClick={handleToggleMcp}
          >
            {mcpExpanded ? "Hide MCP Tools" : `MCP Tools (${mcpTools.length || 12})`}
          </button>
          {mcpExpanded && (
            <div className="agent-mcp-list">
              {mcpToolsLoading && <p className="agent-note">Loading MCP tools...</p>}
              {!mcpToolsLoading && mcpTools.length === 0 && (
                <p className="agent-note">No MCP tools returned.</p>
              )}
              {mcpTools.map((tool) => (
                <div key={tool.name} className="agent-mcp-item">
                  <code>{tool.name}</code>
                  <span>{tool.description}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      </section>

      <section className="agent-section" aria-label="Indicator Workflow">
        <div className="agent-section__title">Indicator &amp; Drawing Spec (R01)</div>
        <div className="agent-tier-tabs" role="tablist" aria-label="Indicator Tier">
          <button
            type="button"
            role="tab"
            aria-selected={tier === "rule_spec"}
            className={`terminal-button ${tier === "rule_spec" ? "terminal-button--active" : ""}`}
            onClick={() => setTier("rule_spec")}
          >
            Tier 1: Rule Spec
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tier === "custom_code"}
            className={`terminal-button ${tier === "custom_code" ? "terminal-button--active" : ""}`}
            onClick={() => setTier("custom_code")}
          >
            Tier 2: Custom Python
          </button>
        </div>

        {tier === "rule_spec" ? (
          <div className="agent-editor-stack">
            <label className="agent-field">
              <span>Rule Spec Preset</span>
              <select
                aria-label="Rule Spec Preset"
                value={selectedPreset}
                onChange={(e) => selectPreset(e.target.value as AgentRulePresetKey)}
              >
                {(Object.keys(AGENT_RULE_PRESETS) as AgentRulePresetKey[]).map((key) => (
                  <option key={key} value={key}>
                    {PRESET_LABELS[key]}
                  </option>
                ))}
              </select>
            </label>
            <label className="agent-field">
              <span>RuleSpec JSON (spec_version: 1.0)</span>
              <textarea
                aria-label="RuleSpec JSON"
                rows={10}
                value={ruleSpecText}
                onChange={(e) => setRuleSpecText(e.target.value)}
                spellCheck={false}
              />
            </label>
          </div>
        ) : (
          <div className="agent-editor-stack">
            {(!customCodeEnabled || !sandboxAvailable) && (
              <p className="agent-warn-banner">
                {!customCodeEnabled
                  ? "AGENT_CUSTOM_CODE_ENABLED=false: Tier 2 preview/apply will fail closed (403)."
                  : "Container sandbox unavailable: Tier 2 preview/apply will fail closed (503)."}
              </p>
            )}
            <label className="agent-field">
              <span>Indicator Name</span>
              <input
                type="text"
                aria-label="Custom Indicator Name"
                value={customName}
                onChange={(e) => setCustomName(e.target.value)}
              />
            </label>
            <label className="agent-field">
              <span>Python Code (compute_indicator(bars, params))</span>
              <textarea
                aria-label="Custom Python Code"
                rows={8}
                value={customCode}
                onChange={(e) => setCustomCode(e.target.value)}
                spellCheck={false}
              />
            </label>
            <div className="backtest-grid-2">
              <label className="agent-field">
                <span>Params JSON</span>
                <input
                  type="text"
                  aria-label="Custom Params JSON"
                  value={customParamsText}
                  onChange={(e) => setCustomParamsText(e.target.value)}
                />
              </label>
              <label className="agent-field">
                <span>Confirmation Timing</span>
                <select
                  aria-label="Confirmation Timing"
                  value={confirmationTiming}
                  onChange={(e) =>
                    setConfirmationTiming(e.target.value as AgentConfirmationTiming)
                  }
                >
                  <option value="on_bar_close">on_bar_close</option>
                  <option value="intrabar">intrabar</option>
                </select>
              </label>
            </div>
            <label className="layout-picker__checkbox">
              <input
                type="checkbox"
                aria-label="Allow Intrabar Repaint"
                checked={repaintAllowed}
                onChange={(e) => setRepaintAllowed(e.target.checked)}
              />
              <span>repaint_allowed (required for intrabar)</span>
            </label>
          </div>
        )}

        <div className="agent-actions-row">
          <button
            type="button"
            className="terminal-button"
            disabled={validating}
            onClick={() => void validateDraft()}
          >
            {validating ? "Validating..." : "1. Validate"}
          </button>
          <button
            type="button"
            className="terminal-button"
            disabled={
              !isCurrentValidated ||
              previewing ||
              activeTarget === null ||
              !activeTarget.contractId
            }
            onClick={() => {
              if (activeTarget !== null) {
                void runPreview(activeTarget);
              }
            }}
          >
            {previewing ? "Previewing..." : "2. Preview"}
          </button>
          <button
            type="button"
            className="terminal-button backtest-run-btn"
            disabled={
              !isCurrentPreviewed ||
              applying ||
              activeTarget === null ||
              (draftMode === "one_off_draw" && !activeDrawingScope?.contractId)
            }
            onClick={() => {
              if (activeTarget !== null) {
                void applyCurrentIndicator(activeTarget, activeDrawingScope);
              }
            }}
          >
            {applying ? "Applying..." : applyButtonLabel}
          </button>
          {previewResult !== null && (
            <button type="button" className="terminal-button" onClick={clearPreview}>
              Clear Preview
            </button>
          )}
        </div>

        <div className="backtest-toggles">
          <button
            type="button"
            className={`sync-controls__toggle ${showLines ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={showLines}
            onClick={() => toggleOverlayFlag("showLines")}
          >
            Lines
          </button>
          <button
            type="button"
            className={`sync-controls__toggle ${showBoxes ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={showBoxes}
            onClick={() => toggleOverlayFlag("showBoxes")}
          >
            Zones
          </button>
          <button
            type="button"
            className={`sync-controls__toggle ${showMarkers ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={showMarkers}
            onClick={() => toggleOverlayFlag("showMarkers")}
          >
            Markers
          </button>
          <button
            type="button"
            className={`sync-controls__toggle ${showPreview ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={showPreview}
            onClick={() => toggleOverlayFlag("showPreview")}
          >
            Preview
          </button>
          <button
            type="button"
            className={`sync-controls__toggle ${showClosedBt7h ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={showClosedBt7h}
            onClick={() => void toggleShowClosedBt7h()}
          >
            {showClosedBt7h ? "Closed BT7H: On" : "Closed BT7H: Off"}
          </button>
          <button
            type="button"
            className={`sync-controls__toggle ${trendMagicTableVisible ? "sync-controls__toggle--active" : ""}`}
            aria-pressed={trendMagicTableVisible}
            onClick={() => toggleTrendMagicTableVisible()}
          >
            {trendMagicTableVisible ? "TM Table: On" : "TM Table: Off"}
          </button>
        </div>

        {error !== null && (
          <div className="login-error" role="alert">
            {error}
          </div>
        )}
        {notice !== null && <div className="agent-notice">{notice}</div>}
      </section>

      <section className="agent-section" aria-label="Active Agent Indicators">
        <div className="agent-section__title">
          Active Indicators ({activeIndicators.length})
        </div>
        {activeIndicators.length === 0 ? (
          <p className="agent-note">No active agent indicators on {paneId || "active pane"}.</p>
        ) : (
          <ul className="agent-list">
            {activeIndicators.map((ind) => (
              <li key={ind.indicator_id} className="agent-list__item">
                <div>
                  <strong>{ind.name}</strong>
                  <span className="agent-list__meta">
                    {ind.indicator_id} · {ind.tier} · {ind.outputs.lines.length}L /{" "}
                    {ind.outputs.boxes.length}Z / {ind.outputs.markers.length}M
                  </span>
                </div>
                <button
                  type="button"
                  className="terminal-button"
                  aria-label={`Remove indicator ${ind.indicator_id}`}
                  disabled={removingId === ind.indicator_id || !paneId}
                  onClick={() => {
                    if (paneId) {
                      void removeActiveIndicator(paneId, ind.indicator_id);
                    }
                  }}
                >
                  {removingId === ind.indicator_id ? "Removing..." : "Remove"}
                </button>
              </li>
            ))}
          </ul>
        )}
      </section>

      <section className="agent-section" aria-label="Agent Created Drawings">
        <div className="agent-section__title">
          Agent Drawings ({agentDrawings.length})
        </div>
        {agentDrawings.length === 0 ? (
          <p className="agent-note">No agent-created drawings in active pane scope.</p>
        ) : (
          <ul className="agent-list">
            {agentDrawings.map((drawing) => {
              const isSelected = selectedDrawingId === drawing.id;
              return (
                <li key={drawing.id} className="agent-list__item">
                  <div>
                    <strong>
                      {drawing.type} {isSelected ? "(Selected)" : ""}
                    </strong>
                    <span className="agent-list__meta">
                      {drawing.id} · rev {drawing.revision}
                    </span>
                  </div>
                  <div className="agent-list__btns">
                    <button
                      type="button"
                      className="terminal-button"
                      aria-label={`Select drawing ${drawing.id}`}
                      disabled={activeDrawingScope === null}
                      onClick={() => {
                        if (activeDrawingScope !== null) {
                          useDrawingStore
                            .getState()
                            .setSelectedDrawing(activeDrawingScope, drawing.id);
                        }
                      }}
                    >
                      Select
                    </button>
                    <button
                      type="button"
                      className="terminal-button"
                      aria-label={`Delete drawing ${drawing.id}`}
                      disabled={activeDrawingScope === null || drawingMutating}
                      onClick={() => {
                        if (activeDrawingScope !== null) {
                          void useDrawingStore
                            .getState()
                            .deleteDrawing(activeDrawingScope, drawing.id);
                        }
                      }}
                    >
                      Delete
                    </button>
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </section>
    </aside>
  );
}
