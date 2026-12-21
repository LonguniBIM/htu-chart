import { create } from "zustand";
import { scheduleRetry } from "../api/retryTimer";
import {
  ApiError,
  applyAgentIndicator,
  fetchAgentContext,
  fetchAgentIndicators,
  fetchAgentMcpTools,
  fetchAgentMtfTable,
  previewAgentIndicator,
  redoAgentObjects,
  removeAgentIndicator,
  undoAgentObjects,
  updateAgentContext,
  uploadAgentCapture,
  validateAgentIndicator,
} from "../api/client";
import {
  LIVE_WS_TIMEFRAMES,
  timeframeToSeconds,
  type AgentActiveIndicator,
  type AgentApplyIndicatorRequest,
  type AgentApplyIndicatorResponse,
  type AgentCaptureUploadResponse,
  type AgentConfirmationTiming,
  type AgentContextPaneUpdateInput,
  type AgentContextUpdateRequest,
  type AgentIndicatorBox,
  type AgentIndicatorLine,
  type AgentIndicatorMarker,
  type AgentIndicatorOutputs,
  type AgentIndicatorTable,
  type AgentIndicatorTier,
  type AgentMcpToolSchema,
  type AgentMtfTableSpec,
  type AgentPreviewIndicatorRequest,
  type AgentPreviewIndicatorResponse,
  type AgentRuleSpec,
  type AgentValidateIndicatorResponse,
  type AgentVisibleTimeRange,
  type AgentWorkspaceSnapshot,
  type MtfIndicatorStatus,
  type PlaybackMode,
  type RootSymbol,
  type StatusResponse,
  type TableSnapshotToken,
  type Timeframe,
  type TrendMagic405mGate,
  type TrendMagicMtfTableRowStatus,
  type WsAgentContextUpdateMessage,
  type WsAgentIndicatorsUpdateMessage,
  type WsFeedStatusMessage,
} from "../api/types";
import type { WsConnectionState } from "../api/wsClient";
import { useChartSettingsStore } from "../chart/chartSettingsStore";
import { useDrawingStore, type DrawingScopeTarget, buildDrawingScopeKey } from "../store/drawingStore";
import { type AuthErrorHandler, useLayoutStore } from "../store/layoutStore";

export const AGENT_CONTEXT_SYNC_DEBOUNCE_MS = 150;
export const MTF_FORMING_TICK_MIN_INTERVAL_MS = 2500;
export const MAX_WS_SUBSCRIPTIONS_PER_CLIENT = 16;
export const MIN_AGENT_TIMESTAMP_SEC = 946_684_800;
export const MAX_AGENT_TIMESTAMP_SEC = 4_102_444_800;

const LIVE_STREAM_SOURCES: readonly string[] = ["1h", "15m", "5m", "1m"];

/** Map any timeframe to the coarsest native live WS aggregation stream that feeds it. */
export function resolveLiveStreamTimeframe(tf: string): string {
  const norm = tf.trim().toLowerCase();
  const canonical = norm === "d" ? "1d" : norm;
  if (LIVE_WS_TIMEFRAMES.includes(canonical)) {
    return canonical;
  }
  const targetSec = timeframeToSeconds(canonical);
  for (const cand of LIVE_STREAM_SOURCES) {
    const candSec = timeframeToSeconds(cand);
    if (targetSec >= candSec && targetSec % candSec === 0) {
      return cand;
    }
  }
  return "1m";
}

function stripTablesFromOutputs(outputs: AgentIndicatorOutputs): AgentIndicatorOutputs {
  if (outputs.tables === undefined) {
    return outputs;
  }
  const copy: AgentIndicatorOutputs = { ...outputs };
  delete copy.tables;
  return copy;
}

export type PaneIndicatorsRefreshReason =
  | "bar_close"
  | "mtf_boundary"
  | "forming_tick"
  | "table_shown"
  | "resync";

export interface MergeCapabilityIndicatorsParams {
  existingIndicators: readonly AgentActiveIndicator[] | undefined;
  incomingIndicators: readonly AgentActiveIndicator[];
  paneId: string;
  scopeKey: string | undefined;
  playbackMode: PlaybackMode;
  replayCursorTime: number | null;
  mtfDemandGen: number;
  trendMagicTableVisible: boolean;
}

export type AgentRulePresetKey =
  | "fvg"
  | "order_block"
  | "liquidity_sweep"
  | "ema"
  | "session_vwap"
  | "session_breaks"
  | "trend_magic"
  | "bt7h"
  | "rsi"
  | "ema_crossover"
  | "price_threshold";

export const AGENT_RULE_PRESETS: Record<AgentRulePresetKey, AgentRuleSpec> = {
  fvg: {
    spec_version: "1.0",
    indicator_id: "agent-fvg",
    name: "Fair Value Gaps (FVG)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "fvg",
      direction: "both",
      min_gap_ticks: 1,
    },
    zone_coordinates: {
      price_anchors: "high_low",
      include_midpoint: true,
    },
    extension_policy: {
      mode: "until_50pct_touch",
      max_bars: 20,
    },
    touch_invalidation_rule: "none",
  },
  order_block: {
    spec_version: "1.0",
    indicator_id: "agent-ob",
    name: "Order Blocks (OB)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "order_block",
      direction: "both",
      lookback: 3,
    },
    zone_coordinates: {
      price_anchors: "high_low",
      include_midpoint: true,
    },
    extension_policy: {
      mode: "until_invalidation",
      max_bars: 25,
    },
    touch_invalidation_rule: "wick_cross",
  },
  liquidity_sweep: {
    spec_version: "1.0",
    indicator_id: "agent-liquidity-sweep",
    name: "Liquidity Sweeps",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "liquidity_sweep",
      direction: "both",
      swing_lookback: 5,
    },
  },
  ema: {
    spec_version: "1.0",
    indicator_id: "agent-ema-20",
    name: "EMA (20)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "ema",
      period: 20,
      color: "#2962ff",
    },
  },
  session_vwap: {
    spec_version: "1.0",
    indicator_id: "agent-session-vwap",
    name: "Globex Session VWAP",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "session_vwap",
      color: "#ff9800",
    },
  },
  session_breaks: {
    spec_version: "1.0",
    indicator_id: "agent-session-breaks",
    name: "Session Breaks (Globex 18:00 ET)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "session_breaks",
      color: "#3b82f6",
    },
  },
  trend_magic: {
    spec_version: "1.0",
    indicator_id: "agent-trend-magic-20-5",
    name: "Trend Magic (20, 5, 1.0)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "trend_magic",
      cci_period: 20,
      atr_period: 5,
      atr_multiplier: 1.0,
      use_typical_price: true,
      atr_smoothing: "sma",
      disconnect_on_flip: false,
      reset_on_flip: false,
      bull_color: "#2962ff",
      bear_color: "#ef5350",
      show_mtf_table: true,
      mtf_table_position: "top_right",
      mtf_timeframes: ["405m", "135m", "45m", "15m"],
    },
  },
  bt7h: {
    spec_version: "1.0",
    indicator_id: "agent-bt7h",
    name: "BT_7H (405m POI)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "bt7h",
      color: "#a855f7",
      show_closed: false,
    },
  },
  rsi: {
    spec_version: "1.0",
    indicator_id: "agent-rsi-14",
    name: "RSI (14)",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "rsi",
      period: 14,
      overbought: 70,
      oversold: 30,
    },
  },
  ema_crossover: {
    spec_version: "1.0",
    indicator_id: "agent-ema-cross-9-21",
    name: "EMA 9/21 Crossover",
    mode: "live_indicator",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "ema_crossover",
      fast_period: 9,
      slow_period: 21,
    },
  },
  price_threshold: {
    spec_version: "1.0",
    indicator_id: "agent-price-threshold",
    name: "Price Threshold",
    mode: "one_off_draw",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    detection_rule: {
      kind: "price_threshold",
      field: "close",
      op: "crosses_above",
      level: 5000,
    },
  },
};

export const DEFAULT_AUTO_INDICATOR_PRESETS = [
  "session_breaks",
  "trend_magic",
  "bt7h",
] as const;

const DEFAULT_AUTO_INDICATOR_IDS = new Set<string>(
  DEFAULT_AUTO_INDICATOR_PRESETS.flatMap((key) => {
    const id = AGENT_RULE_PRESETS[key].indicator_id;
    return typeof id === "string" && id.length > 0 ? [id] : [];
  }),
);

export const DEFAULT_CUSTOM_INDICATOR_CODE = [
  "def compute_indicator(bars, params=None):",
  '    """Causal indicator template returning lines, markers, and boxes."""',
  "    period = int((params or {}).get('period', 10))",
  "    if period < 1 or len(bars) < period:",
  "        return {'lines': [], 'markers': [], 'boxes': []}",
  "    points = []",
  "    for idx in range(period - 1, len(bars)):",
  "        window = bars[idx - period + 1 : idx + 1]",
  "        avg = sum(float(b['close']) for b in window) / float(period)",
  "        points.append({'time': int(bars[idx]['time']), 'value': avg})",
  "    return {",
  "        'lines': [{'id': 'custom-sma', 'name': f'SMA ({period})', 'kind': 'custom', 'pane': 'main', 'color': '#38bdf8', 'points': points}],",
  "        'markers': [],",
  "        'boxes': [],",
  "    }",
].join("\n");

export interface PaneCapturePayload {
  imageDataUrl: string;
  width: number;
  height: number;
  visibleTimeRange?: AgentVisibleTimeRange | null | undefined;
  renderedPlaybackMode?: PlaybackMode | undefined;
  renderedReplayCursorTime?: number | null | undefined;
  maxRenderedBarTime?: number | null | undefined;
  renderedScopeKey?: string | undefined;
}

export type PaneCaptureProvider = () => Promise<PaneCapturePayload | null> | PaneCapturePayload | null;

export interface AgentTargetPaneInfo {
  paneId: string;
  rootSymbol: RootSymbol;
  contractId: string | null;
  timeframe: Timeframe;
  liveMode: boolean;
  playbackMode: PlaybackMode;
  replayCursorTime: number | null;
}

export type AgentOverlayFlag = "showLines" | "showBoxes" | "showMarkers" | "showPreview";

export type PaneHydrationStatus =
  | "idle"
  | "pending"
  | "retrying"
  | "hydrated"
  | "exhausted"
  | "context_failed"
  | "failed_permanent";

export interface PaneHydrationEntry {
  status: PaneHydrationStatus;
  gen: number;
  scopeKey: string;
  attempts: number;
  lastError?: string | null | undefined;
  bootId?: string | null | undefined;
}

export interface ScheduleContextSyncOptions {
  refreshPaneIds?: readonly string[] | undefined;
  layout_id?: string | undefined;
  layoutId?: string | undefined;
}

export interface AgentReplayFilterMeta {
  tier?: AgentIndicatorTier | undefined;
  computedReplayCursorTime?: number | null | undefined;
  evaluatedMaxTime?: number | null | undefined;
  contractId?: string | null | undefined;
  liveMode?: boolean | undefined;
  paneTimeframe?: Timeframe | undefined;
  playbackMode?: PlaybackMode | undefined;
  expectedReplayCutoffUtc?: number | null | undefined;
}

export interface AgentStoreState {
  isOpen: boolean;
  workspaceId: string;
  workspaceContext: AgentWorkspaceSnapshot | null;
  contextRevision: number;
  localDirtyGeneration: number;
  syncedGeneration: number;
  lastSyncedFingerprint: string | null;
  visibleRangesByPane: Record<string, AgentVisibleTimeRange>;

  tier: AgentIndicatorTier;
  selectedPreset: AgentRulePresetKey;
  ruleSpecText: string;
  customCode: string;
  customParamsText: string;
  customName: string;
  confirmationTiming: AgentConfirmationTiming;
  repaintAllowed: boolean;

  validationResult: AgentValidateIndicatorResponse | null;
  validatedDraftFingerprint: string | null;
  previewResult: AgentPreviewIndicatorResponse | null;
  previewDraftFingerprint: string | null;
  indicatorsByPane: Record<string, AgentActiveIndicator[]>;
  indicatorScopeByPane: Record<string, string>;
  dismissedDefaultIndicatorsByPane: Record<string, string[]>;
  replayCutoffUtcByPane: Record<string, number | null>;
  hydrationByPane: Record<string, PaneHydrationEntry>;
  hydrationGenByPane: Record<string, number>;

  mcpTools: AgentMcpToolSchema[];
  mcpToolsLoaded: boolean;
  mcpToolsLoading: boolean;

  showLines: boolean;
  showBoxes: boolean;
  showMarkers: boolean;
  showPreview: boolean;
  showClosedBt7h: boolean;

  syncingContext: boolean;
  validating: boolean;
  previewing: boolean;
  applying: boolean;
  removingId: string | null;
  capturing: boolean;
  undoingObjects: boolean;
  lastCapture: AgentCaptureUploadResponse | null;
  error: string | null;
  notice: string | null;

  sessionEpoch: number;
  authErrorHandler: AuthErrorHandler | null;
  liveFeedState: string | null;
  wsConnectionState: WsConnectionState | null;
  hubConnected: boolean | null;
  globalRecoveryActive: boolean | null;
  activeHealthBootId: string | null;
  lastHealthStatusSeq: number;
  hasAuthoritativeContractsSnapshot: boolean;
  awaitingCompleteHealthSnapshot: boolean;
  contractHealthByKey: Record<string, string>;
  tableCapacityStaleByPane: Record<string, boolean>;
  tableQualityStatusByPane: Record<string, Record<string, MtfIndicatorStatus>>;

  setAuthErrorHandler: (handler: AuthErrorHandler | null) => void;
  setWsConnectionState: (wsState: WsConnectionState | null) => void;
  applyHealthSnapshot: (
    snapshot: WsFeedStatusMessage | StatusResponse,
    source: "ws" | "rest",
  ) => boolean;
  getEffectiveContractHealth: (
    contractId: string | null | undefined,
    liveMode?: boolean | null,
  ) => string | null;
  setLiveFeedState: (feedState: string | null) => void;
  setContractHealthState: (
    contractId: string,
    liveMode: boolean,
    state: string | null,
  ) => void;
  togglePanel: () => void;
  setOpen: (open: boolean) => void;
  setTier: (tier: AgentIndicatorTier) => void;
  selectPreset: (preset: AgentRulePresetKey) => void;
  setRuleSpecText: (text: string) => void;
  setCustomCode: (code: string) => void;
  setCustomParamsText: (text: string) => void;
  setCustomName: (name: string) => void;
  setConfirmationTiming: (timing: AgentConfirmationTiming) => void;
  setRepaintAllowed: (allowed: boolean) => void;
  toggleOverlayFlag: (flag: AgentOverlayFlag) => void;
  toggleShowClosedBt7h: () => Promise<void>;
  clearMessages: () => void;
  clearPreview: () => void;

  reportPaneVisibleTimeRange: (
    paneId: string,
    range: AgentVisibleTimeRange | null,
  ) => void;
  scheduleContextSync: (
    request: AgentContextUpdateRequest,
    options?: ScheduleContextSyncOptions,
  ) => void;
  flushContextSync: () => Promise<AgentWorkspaceSnapshot | null>;
  syncContextNow: (
    request: AgentContextUpdateRequest,
    options?: ScheduleContextSyncOptions,
  ) => Promise<AgentWorkspaceSnapshot | null>;
  loadContextDetail: (paneId?: string) => Promise<void>;
  applyWsContextUpdate: (msg: WsAgentContextUpdateMessage) => void;
  applyWsIndicatorsUpdate: (msg: WsAgentIndicatorsUpdateMessage) => void;

  loadPaneIndicators: (
    paneId: string,
    options?: {
      forceReload?: boolean | undefined;
      coalesceOnly?: boolean | undefined;
      trigger?: "interactive" | "forming" | undefined;
    },
  ) => Promise<AgentActiveIndicator[] | null>;
  loadPaneMtfTable: (paneId: string) => Promise<AgentActiveIndicator[] | null>;
  requestPaneIndicatorsRefresh: (
    paneId: string,
    options: { reason: PaneIndicatorsRefreshReason },
  ) => Promise<AgentActiveIndicator[] | null>;
  clearPaneIndicatorsRefreshTimer: (paneId: string) => void;
  restartPaneHydration: (paneIds?: readonly string[]) => void;
  validateDraft: () => Promise<AgentValidateIndicatorResponse | null>;
  runPreview: (targetPane: AgentTargetPaneInfo) => Promise<AgentPreviewIndicatorResponse | null>;
  applyCurrentIndicator: (
    targetPane: AgentTargetPaneInfo,
    drawingScope: DrawingScopeTarget | null,
  ) => Promise<AgentApplyIndicatorResponse | null>;
  removeActiveIndicator: (paneId: string, indicatorId: string) => Promise<boolean>;
  ensureDefaultIndicatorsForPane: (paneId: string) => Promise<string[]>;

  undoAgentScope: (paneId: string, drawingScope: DrawingScopeTarget) => Promise<boolean>;
  redoAgentScope: (paneId: string, drawingScope: DrawingScopeTarget) => Promise<boolean>;
  capturePaneSnapshot: (paneId: string) => Promise<AgentCaptureUploadResponse | null>;
  loadMcpTools: () => Promise<AgentMcpToolSchema[]>;
  reset: () => void;
}

function hasValidSourceBarRefsAtCursor(
  item: { source_bar_refs?: unknown },
  cursorTime: number,
): boolean {
  const refs = item.source_bar_refs;
  if (refs === undefined || refs === null) {
    return true;
  }
  if (!Array.isArray(refs)) {
    return false;
  }
  return refs.every(
    (ref) => typeof ref === "number" && Number.isFinite(ref) && ref <= cursorTime,
  );
}

export function getAgentOutputsMaxTime(outputs: AgentIndicatorOutputs): number | null {
  let maxTime: number | null = null;
  const recordTime = (t: unknown) => {
    if (typeof t === "number" && Number.isFinite(t)) {
      maxTime = maxTime === null ? t : Math.max(maxTime, t);
    }
  };
  for (const line of outputs.lines) {
    for (const pt of line.points) {
      recordTime(pt.time);
    }
  }
  for (const marker of outputs.markers) {
    recordTime(marker.time);
    recordTime(marker.detected_at_time);
    if (Array.isArray(marker.source_bar_refs)) {
      for (const ref of marker.source_bar_refs) {
        recordTime(ref);
      }
    }
  }
  for (const box of outputs.boxes) {
    recordTime(box.start_time);
    recordTime(box.end_time);
    recordTime(box.detected_at_time);
    recordTime(box.invalidated_at_close_utc);
    if (Array.isArray(box.source_bar_refs)) {
      for (const ref of box.source_bar_refs) {
        recordTime(ref);
      }
    }
  }
  return maxTime;
}

const VALID_MTF_TABLE_POSITIONS = new Set(["top_right", "bottom_right"]);
const VALID_MTF_ROW_STATUSES = new Set<TrendMagicMtfTableRowStatus>([
  "ok",
  "warmup",
  "stale",
  "incomplete",
  "corrupted",
  "no_data",
]);

function isValidMtfTableAtCursor(
  table: AgentIndicatorTable,
  cursorTime: number | null,
  meta?: AgentReplayFilterMeta,
): boolean {
  if (
    typeof table !== "object" ||
    table === null ||
    typeof table.id !== "string" ||
    !table.id.trim() ||
    typeof table.indicator_id !== "string" ||
    !table.indicator_id.trim() ||
    typeof table.kind !== "string" ||
    !table.kind.trim() ||
    typeof table.contract_id !== "string" ||
    !table.contract_id.trim() ||
    typeof table.pane_timeframe !== "string" ||
    !table.pane_timeframe.trim() ||
    !VALID_MTF_TABLE_POSITIONS.has(table.position) ||
    typeof table.live_mode !== "boolean" ||
    (table.playback_mode !== "live" && table.playback_mode !== "replay") ||
    !Array.isArray(table.rows)
  ) {
    return false;
  }
  if (meta?.contractId) {
    if (table.contract_id.trim().toUpperCase() !== meta.contractId.trim().toUpperCase()) {
      return false;
    }
  }
  if (meta?.liveMode !== undefined && table.live_mode !== meta.liveMode) {
    return false;
  }
  const tableTfNorm = table.pane_timeframe.trim().toLowerCase();
  if (meta?.paneTimeframe !== undefined && tableTfNorm !== meta.paneTimeframe.trim().toLowerCase()) {
    return false;
  }
  if (meta?.playbackMode !== undefined && table.playback_mode !== meta.playbackMode) {
    return false;
  }

  let expectedCutoff: number | null = null;
  if (cursorTime === null) {
    if (table.playback_mode !== "live") {
      return false;
    }
    if (table.replay_cursor_time !== null || table.replay_cutoff_utc !== null) {
      return false;
    }
  } else {
    if (table.playback_mode !== "replay" || table.replay_cursor_time !== cursorTime) {
      return false;
    }
    const paneTfSec = timeframeToSeconds(meta?.paneTimeframe ?? table.pane_timeframe);
    if (
      meta?.expectedReplayCutoffUtc === undefined ||
      meta.expectedReplayCutoffUtc === null ||
      !Number.isInteger(meta.expectedReplayCutoffUtc)
    ) {
      return false;
    }
    expectedCutoff = meta.expectedReplayCutoffUtc;
    if (
      expectedCutoff < cursorTime ||
      expectedCutoff > cursorTime + paneTfSec ||
      table.replay_cutoff_utc !== expectedCutoff
    ) {
      return false;
    }
    if (
      typeof table.as_of_time !== "number" ||
      !Number.isInteger(table.as_of_time) ||
      table.as_of_time > expectedCutoff
    ) {
      return false;
    }
  }

  for (const row of table.rows) {
    if (
      typeof row !== "object" ||
      row === null ||
      typeof row.timeframe !== "string" ||
      !row.timeframe.trim() ||
      !VALID_MTF_ROW_STATUSES.has(row.status) ||
      typeof row.is_forming !== "boolean"
    ) {
      return false;
    }
    if (cursorTime !== null && row.is_forming) {
      return false;
    }
    if (row.level !== null) {
      if (
        typeof row.level !== "number" ||
        !Number.isFinite(row.level) ||
        typeof row.is_bull !== "boolean" ||
        row.direction !== (row.is_bull ? "bull" : "bear") ||
        typeof row.bar_time !== "number" ||
        !Number.isInteger(row.bar_time) ||
        typeof row.bar_close_time !== "number" ||
        !Number.isInteger(row.bar_close_time) ||
        row.bar_time >= row.bar_close_time
      ) {
        return false;
      }
    } else {
      if (row.is_bull !== null || row.direction !== null) {
        return false;
      }
      if (row.bar_time !== null || row.bar_close_time !== null) {
        if (
          typeof row.bar_time !== "number" ||
          !Number.isInteger(row.bar_time) ||
          typeof row.bar_close_time !== "number" ||
          !Number.isInteger(row.bar_close_time) ||
          row.bar_time >= row.bar_close_time
        ) {
          return false;
        }
      }
    }
    if (cursorTime !== null && expectedCutoff !== null && row.bar_close_time !== null) {
      if (
        typeof row.bar_time !== "number" ||
        row.bar_time >= row.bar_close_time ||
        row.bar_close_time > expectedCutoff
      ) {
        return false;
      }
    }
  }
  return true;
}

const VALID_GATE_LEVELS = new Set(["ok", "caution", "block", "unavailable"]);
const VALID_GATE_REASON_CODES = new Set([
  "ok",
  "cci_spike",
  "late_trend",
  "age_unproven",
  "fx_tm405_align",
  "unavailable",
]);
const VALID_GATE_AGE_CERTAINTIES = new Set(["exact", "lower_bound", "unavailable"]);
const VALID_GATE_DIRECTIONS = new Set(["LONG", "SHORT"]);

function sanitizeGate405mAtCursor(
  rawGate: unknown,
  cursorTime: number | null,
  expectedCutoff: number | null,
): TrendMagic405mGate | undefined {
  if (typeof rawGate !== "object" || rawGate === null) {
    return undefined;
  }
  const g = rawGate as Record<string, unknown>;
  if (
    (g.asset_class !== "FUT" && g.asset_class !== "FX") ||
    typeof g.rule_profile !== "string" ||
    !g.rule_profile.trim() ||
    typeof g.level !== "string" ||
    !VALID_GATE_LEVELS.has(g.level) ||
    typeof g.reason_code !== "string" ||
    !VALID_GATE_REASON_CODES.has(g.reason_code) ||
    typeof g.action_label !== "string" ||
    !g.action_label.trim() ||
    !Array.isArray(g.allowed_directions) ||
    g.allowed_directions.some((d) => typeof d !== "string" || !VALID_GATE_DIRECTIONS.has(d)) ||
    (g.blocked_direction !== null &&
      (typeof g.blocked_direction !== "string" || !VALID_GATE_DIRECTIONS.has(g.blocked_direction))) ||
    (g.affected_direction !== null &&
      (typeof g.affected_direction !== "string" || !VALID_GATE_DIRECTIONS.has(g.affected_direction))) ||
    (g.tm_dir !== null && g.tm_dir !== "bull" && g.tm_dir !== "bear") ||
    (g.tm_age !== null &&
      (typeof g.tm_age !== "number" || !Number.isInteger(g.tm_age) || g.tm_age < 1)) ||
    typeof g.age_certainty !== "string" ||
    !VALID_GATE_AGE_CERTAINTIES.has(g.age_certainty) ||
    (g.cci !== null && (typeof g.cci !== "number" || !Number.isFinite(g.cci))) ||
    typeof g.show_exhaustion_metrics !== "boolean" ||
    typeof g.source_status !== "string" ||
    !VALID_MTF_ROW_STATUSES.has(g.source_status as TrendMagicMtfTableRowStatus)
  ) {
    return undefined;
  }

  const sourceStatus = g.source_status as TrendMagicMtfTableRowStatus;
  const sourceBarTime = g.source_bar_time;
  const sourceBarCloseUtc = g.source_bar_close_utc;

  if (sourceStatus === "no_data" || sourceStatus === "corrupted") {
    if (
      sourceBarTime !== null ||
      sourceBarCloseUtc !== null ||
      g.level !== "unavailable" ||
      g.reason_code !== "unavailable" ||
      g.tm_dir !== null ||
      g.tm_age !== null ||
      g.age_certainty !== "unavailable" ||
      g.cci !== null
    ) {
      return undefined;
    }
  } else {
    if (
      typeof sourceBarTime !== "number" ||
      !Number.isInteger(sourceBarTime) ||
      typeof sourceBarCloseUtc !== "number" ||
      !Number.isInteger(sourceBarCloseUtc) ||
      sourceBarTime >= sourceBarCloseUtc
    ) {
      return undefined;
    }
    if (sourceStatus === "ok") {
      if (g.level === "unavailable" && g.reason_code !== "age_unproven") {
        return undefined;
      }
    } else if (g.level !== "unavailable") {
      return undefined;
    }
    if (cursorTime !== null) {
      if (expectedCutoff === null || !Number.isInteger(expectedCutoff) || sourceBarCloseUtc > expectedCutoff) {
        return undefined;
      }
    }
  }

  return {
    ...(g as unknown as TrendMagic405mGate),
    allowed_directions: [...(g.allowed_directions as TrendMagic405mGate["allowed_directions"])],
  };
}

function filterTablesAtReplayCursor(
  rawTables: readonly AgentIndicatorTable[] | undefined,
  cursorTime: number | null,
  meta?: AgentReplayFilterMeta,
): AgentIndicatorTable[] | undefined {
  if (rawTables === undefined) {
    return undefined;
  }
  const expectedCutoff =
    cursorTime !== null &&
    meta?.expectedReplayCutoffUtc !== undefined &&
    meta.expectedReplayCutoffUtc !== null &&
    Number.isInteger(meta.expectedReplayCutoffUtc)
      ? meta.expectedReplayCutoffUtc
      : null;

  return rawTables
    .filter((tbl) => isValidMtfTableAtCursor(tbl, cursorTime, meta))
    .map((tbl) => {
      const sanitizedGate = sanitizeGate405mAtCursor(tbl.gate_405m, cursorTime, expectedCutoff);
      const nextTable: AgentIndicatorTable = {
        ...tbl,
        rows: tbl.rows.map((row) => ({ ...row })),
      };
      if (sanitizedGate !== undefined) {
        nextTable.gate_405m = sanitizedGate;
      } else {
        delete nextTable.gate_405m;
      }
      return nextTable;
    });
}

export function filterAgentOutputsByReplayCursor(
  outputs: AgentIndicatorOutputs,
  cursorTime: number | null,
  meta?: AgentReplayFilterMeta,
): AgentIndicatorOutputs {
  const filteredTables = filterTablesAtReplayCursor(outputs.tables, cursorTime, meta);
  if (cursorTime === null) {
    return {
      lines: outputs.lines.map((line) => ({
        ...line,
        points: [...line.points],
      })),
      markers: outputs.markers.map((marker) => ({ ...marker })),
      boxes: outputs.boxes.map((box) => ({ ...box })),
      ...(filteredTables !== undefined ? { tables: filteredTables } : {}),
      ...(outputs.history_truncated !== undefined
        ? { history_truncated: outputs.history_truncated }
        : {}),
    };
  }

  if (meta?.tier === "custom_code") {
    const evalMax =
      meta.evaluatedMaxTime !== undefined
        ? meta.evaluatedMaxTime
        : getAgentOutputsMaxTime(outputs);
    if (
      meta.computedReplayCursorTime === null ||
      meta.computedReplayCursorTime === undefined ||
      !Number.isFinite(meta.computedReplayCursorTime) ||
      meta.computedReplayCursorTime > cursorTime ||
      (evalMax !== null && evalMax > cursorTime)
    ) {
      return { lines: [], markers: [], boxes: [] };
    }
  }

  const lines: AgentIndicatorLine[] = outputs.lines.map((line) => ({
    ...line,
    points: line.points.filter((pt) => pt.time <= cursorTime),
  }));

  const markers: AgentIndicatorMarker[] = outputs.markers.filter(
    (marker) =>
      marker.time <= cursorTime &&
      (marker.detected_at_time ?? marker.time) <= cursorTime &&
      hasValidSourceBarRefsAtCursor(marker, cursorTime),
  );

  const boxes: AgentIndicatorBox[] = [];
  for (const box of outputs.boxes) {
    if (!hasValidSourceBarRefsAtCursor(box, cursorTime)) {
      continue;
    }
    if (box.start_time > cursorTime) {
      continue;
    }
    const detectedAt = box.detected_at_time ?? box.end_time;
    if (detectedAt > cursorTime) {
      continue;
    }
    const invalidationAt = box.invalidated_at_close_utc ?? box.end_time;
    if (invalidationAt > cursorTime) {
      boxes.push({
        ...box,
        end_time: cursorTime,
        mitigated: false,
        invalidated: false,
        ...(box.invalidated_at_close_utc !== undefined
          ? { invalidated_at_close_utc: null }
          : {}),
      });
    } else {
      boxes.push({ ...box });
    }
  }

  return {
    lines,
    markers,
    boxes,
    ...(filteredTables !== undefined ? { tables: filteredTables } : {}),
    ...(outputs.history_truncated !== undefined
      ? { history_truncated: outputs.history_truncated }
      : {}),
  };
}

function clampAgentTimestamp(ts: number): number {
  const truncated = Math.trunc(ts);
  return Math.max(MIN_AGENT_TIMESTAMP_SEC, Math.min(MAX_AGENT_TIMESTAMP_SEC, truncated));
}

export function normalizeAgentVisibleTimeRange(
  range: AgentVisibleTimeRange | null | undefined,
): AgentVisibleTimeRange | null {
  if (range === null || range === undefined) {
    return null;
  }
  if (!Number.isFinite(range.from) || !Number.isFinite(range.to)) {
    return null;
  }
  const a = clampAgentTimestamp(range.from);
  const b = clampAgentTimestamp(range.to);
  return {
    from: Math.min(a, b),
    to: Math.max(a, b),
  };
}

function canonicalizePaneUpdate(pane: AgentContextPaneUpdateInput): {
  pane_id: string;
  root_symbol: RootSymbol;
  contract_id: string | null;
  timeframe: Timeframe;
  live_mode: boolean;
  playback_mode: PlaybackMode;
  visible_time_range: AgentVisibleTimeRange | null;
  replay_cursor_time: number | null;
  selected_object_ids: string[];
} {
  const hasValidCursor =
    pane.playback_mode === "replay" &&
    typeof pane.replay_cursor_time === "number" &&
    Number.isFinite(pane.replay_cursor_time);
  const playbackMode: PlaybackMode = hasValidCursor ? "replay" : "live";
  const replayCursorTime = hasValidCursor
    ? clampAgentTimestamp(pane.replay_cursor_time!)
    : null;

  const contractId =
    typeof pane.contract_id === "string" && pane.contract_id.trim().length > 0
      ? pane.contract_id.trim().toUpperCase()
      : null;

  const selectedIds: string[] = [];
  const seenIds = new Set<string>();
  for (const rawId of pane.selected_object_ids ?? []) {
    const cleaned = rawId.trim();
    if (cleaned && !seenIds.has(cleaned)) {
      seenIds.add(cleaned);
      selectedIds.push(cleaned);
    }
  }

  return {
    pane_id: pane.pane_id.trim(),
    root_symbol: pane.root_symbol ?? "MES",
    contract_id: contractId,
    timeframe: pane.timeframe ?? "5m",
    live_mode: Boolean(pane.live_mode),
    playback_mode: playbackMode,
    visible_time_range: normalizeAgentVisibleTimeRange(pane.visible_time_range),
    replay_cursor_time: replayCursorTime,
    selected_object_ids: selectedIds,
  };
}

export function canonicalizeAgentContextRequest(
  request: AgentContextUpdateRequest,
): AgentContextUpdateRequest {
  const workspaceId = request.workspace_id?.trim() || "default";
  const activePaneId =
    typeof request.active_pane_id === "string" && request.active_pane_id.trim().length > 0
      ? request.active_pane_id.trim()
      : null;
  const panes = (request.panes ?? []).map(canonicalizePaneUpdate);
  return {
    workspace_id: workspaceId,
    active_pane_id: activePaneId,
    panes,
  };
}

function contextFingerprint(request: AgentContextUpdateRequest): string {
  return JSON.stringify(canonicalizeAgentContextRequest(request));
}

function snapshotToFingerprint(snapshot: AgentWorkspaceSnapshot): string {
  return contextFingerprint({
    workspace_id: snapshot.workspace_id,
    active_pane_id: snapshot.active_pane_id,
    panes: snapshot.panes,
  });
}

function buildPaneScopeKey(pane: {
  root_symbol?: RootSymbol | undefined;
  contract_id?: string | null | undefined;
  timeframe?: Timeframe | undefined;
  live_mode?: boolean | undefined;
}): string {
  const sym = pane.root_symbol ?? "MES";
  const cid = pane.contract_id ? pane.contract_id.trim().toUpperCase() : "";
  const tf = pane.timeframe ?? "5m";
  const live = pane.live_mode ? 1 : 0;
  return `${sym}|${cid}|${tf}|${live}`;
}

export function buildIndicatorBindingScopeKey(pane: {
  root_symbol?: RootSymbol | undefined;
  contract_id?: string | null | undefined;
  live_mode?: boolean | undefined;
}): string {
  const sym = pane.root_symbol ?? "MES";
  const cid = pane.contract_id ? pane.contract_id.trim().toUpperCase() : "";
  const live = pane.live_mode ? 1 : 0;
  return `${sym}|${cid}|${live}`;
}

export function extractIndicatorBindingScopeKey(scopeKey: string): string {
  const parts = scopeKey.split("|");
  if (parts.length === 4) {
    return `${parts[0]}|${parts[1]}|${parts[3]}`;
  }
  return scopeKey;
}

export function selectActiveTrendMagicTableIndicator(
  indicators: readonly AgentActiveIndicator[],
): AgentActiveIndicator | null {
  let best: AgentActiveIndicator | null = null;
  for (const ind of indicators) {
    if (ind.detection_kind !== "trend_magic" || ind.mtf_table_spec?.eligible !== true) {
      continue;
    }
    if (
      best === null ||
      ind.applied_at_utc > best.applied_at_utc ||
      (ind.applied_at_utc === best.applied_at_utc && ind.indicator_id < best.indicator_id)
    ) {
      best = ind;
    }
  }
  return best;
}

export function isBt7hActiveIndicator(ind: AgentActiveIndicator): boolean {
  if (ind.detection_kind !== undefined) {
    return ind.detection_kind === "bt7h";
  }
  return (
    ind.indicator_id.toLowerCase().includes("bt7h") ||
    ind.name.toUpperCase().includes("BT_7H") ||
    ind.name.toUpperCase().includes("BT7H") ||
    ind.outputs.boxes.some((b) => b.kind === "bt7h_high" || b.kind === "bt7h_low")
  );
}

export function mayNeedBt7hClosedReload(ind: AgentActiveIndicator): boolean {
  return (
    isBt7hActiveIndicator(ind) ||
    (ind.tier === "rule_spec" && ind.detection_kind === undefined)
  );
}

function isClosedBt7hBox(box: AgentIndicatorBox): boolean {
  return (box.kind === "bt7h_high" || box.kind === "bt7h_low") && Boolean(box.invalidated);
}

function preserveClosedBt7hBoxesIfEnabled(
  showClosedBt7h: boolean,
  existingIndicators: readonly AgentActiveIndicator[] | undefined,
  incomingIndicators: readonly AgentActiveIndicator[],
): AgentActiveIndicator[] {
  if (!showClosedBt7h || !existingIndicators || existingIndicators.length === 0) {
    return [...incomingIndicators];
  }
  const existingById = new Map(existingIndicators.map((ind) => [ind.indicator_id, ind]));
  return incomingIndicators.map((ind) => {
    if (!isBt7hActiveIndicator(ind)) {
      return ind;
    }
    const prev = existingById.get(ind.indicator_id);
    if (prev === undefined || prev.spec_digest !== ind.spec_digest) {
      return ind;
    }
    if (ind.outputs.boxes.some(isClosedBt7hBox)) {
      return ind;
    }
    const prevClosedBoxes = prev.outputs.boxes.filter(isClosedBt7hBox);
    if (prevClosedBoxes.length === 0) {
      return ind;
    }
    const seenKeys = new Set(
      ind.outputs.boxes.map((b) => `${b.kind}|${b.direction}|${b.start_time}|${b.top}|${b.bottom}`),
    );
    const mergedBoxes = [...ind.outputs.boxes];
    for (const box of prevClosedBoxes) {
      const key = `${box.kind}|${box.direction}|${box.start_time}|${box.top}|${box.bottom}`;
      if (!seenKeys.has(key)) {
        mergedBoxes.push(box);
      }
    }
    return {
      ...ind,
      outputs: {
        ...ind.outputs,
        boxes: mergedBoxes,
      },
    };
  });
}

export function computeAgentDraftFingerprint(params: {
  tier: AgentIndicatorTier;
  ruleSpecText: string;
  customCode: string;
  customParamsText: string;
  confirmationTiming: AgentConfirmationTiming;
  repaintAllowed: boolean;
  customName?: string | undefined;
}): string {
  if (params.tier === "rule_spec") {
    return JSON.stringify({
      tier: "rule_spec",
      ruleSpecText: params.ruleSpecText.trim(),
    });
  }
  return JSON.stringify({
    tier: "custom_code",
    customCode: params.customCode,
    customParamsText: params.customParamsText.trim(),
    confirmationTiming: params.confirmationTiming,
    repaintAllowed: params.repaintAllowed,
    customName: params.customName ?? "Custom Indicator",
  });
}

function isAbortError(err: unknown): boolean {
  return err instanceof DOMException && err.name === "AbortError";
}

function getApiErrorCode(err: ApiError): string | undefined {
  if (err.code !== undefined) {
    return err.code;
  }
  const objCode = err.detailObject?.code;
  return typeof objCode === "string" ? objCode : undefined;
}

function isAuthStatusError(err: unknown): err is ApiError {
  if (!(err instanceof ApiError)) {
    return false;
  }
  if (err.status === 401) {
    return true;
  }
  if (err.status === 403) {
    return getApiErrorCode(err) !== "sandbox_disabled";
  }
  return false;
}

function generateIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `agent-${crypto.randomUUID()}`;
  }
  return `agent-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function formatRuleSpecJson(spec: AgentRuleSpec): string {
  return JSON.stringify(spec, null, 2);
}

interface PaneTrackMeta {
  scopeKey: string;
  bindingScopeKey: string;
  playbackMode: PlaybackMode;
  replayCursorTime: number | null;
}

interface FailedContextPayload {
  request: AgentContextUpdateRequest;
  dirtyGen: number;
  explicitRefreshPanes: string[];
  cursorRefreshPanes: string[];
}

interface CustomProvenanceEntry {
  computedReplayCursorTime: number | null;
  specDigest: string;
  confirmationTiming: AgentConfirmationTiming;
  repaintAllowed: boolean;
  appliedContextRevision: number;
  serverAppliedAtUtc?: number | undefined;
  rawOutputs: AgentIndicatorOutputs;
}

const HYDRATION_RETRY_DELAYS_MS = [1500, 3000] as const;
const MAX_HYDRATION_ATTEMPTS = 3;

interface PaneLoadOutcome {
  kind: "ok" | "not_ready" | "stale" | "auth_error" | "http_error";
  status?: number | null | undefined;
  message?: string | undefined;
}

function buildHydrationScopeKey(
  workspaceId: string,
  layoutId: string,
  pane: Pick<AgentContextPaneUpdateInput, "pane_id" | "root_symbol" | "contract_id" | "timeframe" | "live_mode">,
): string {
  const normContract = (pane.contract_id ?? "").trim().toUpperCase();
  return `${workspaceId}|${layoutId}|${pane.pane_id}|${pane.root_symbol}|${normContract}|${pane.timeframe}|${pane.live_mode ? 1 : 0}`;
}

function isPermanentHydrationHttpStatus(status: number | null | undefined): boolean {
  return status === 400 || status === 404 || status === 422;
}

interface MtfTableProvenanceEntry {
  indicatorId: string;
  specDigest: string;
  scopeKey: string;
  playbackMode: PlaybackMode;
  replayCursorTime: number | null;
  mtfDemandGen: number;
}

let globalMtfDemandGen = 0;
const paneMtfDemandGen = new Map<string, number>();
const mtfTableProvenanceByPane = new Map<string, Map<string, MtfTableProvenanceEntry>>();
const paneFormingRefreshLastAtMs = new Map<string, number>();
const paneFormingFlushTimer = new Map<string, ReturnType<typeof setTimeout>>();
const paneMtfTableControllers = new Map<string, AbortController>();
const paneIndicatorsTriggerByPane = new Map<string, "interactive" | "forming">();
const paneNextTableDispatchSeq = new Map<string, number>();
const paneLastAppliedTableDispatchSeq = new Map<string, number>();
const lastAppliedTableTokenByPane = new Map<string, TableSnapshotToken>();
const paneHydrationFallbackUsedKeys = new Set<string>();
const seenRetiredBootIds = new Set<string>();
const retiredHealthBootIds = new Set<string>();
let activeHealthBootIdSource: "ws" | "rest" | null = null;
let activeTableServerBootId: string | null = null;
let lastBootAdoptionDispatchSeq = 0;
let globalTableDispatchSeq = 0;

function nextTableDispatchSeq(paneId: string): number {
  const next = (paneNextTableDispatchSeq.get(paneId) ?? 0) + 1;
  paneNextTableDispatchSeq.set(paneId, next);
  return next;
}

function isTokenStrictlyNewer(
  paneId: string,
  token: TableSnapshotToken | undefined,
  globalDispatchSeq?: number,
): boolean {
  if (token === undefined) {
    return true;
  }
  if (seenRetiredBootIds.has(token.boot_id)) {
    return false;
  }
  if (activeTableServerBootId === null) {
    return true;
  }
  if (token.boot_id !== activeTableServerBootId) {
    if (globalDispatchSeq !== undefined && globalDispatchSeq < lastBootAdoptionDispatchSeq) {
      return false;
    }
    return true;
  }
  const prev = lastAppliedTableTokenByPane.get(paneId);
  if (prev === undefined) {
    return true;
  }
  if (token.context_revision !== prev.context_revision) {
    return token.context_revision > prev.context_revision;
  }
  return token.snapshot_order_id > prev.snapshot_order_id;
}

function commitAppliedTableToken(
  paneId: string,
  token: TableSnapshotToken | undefined,
  dispatchSeq: number,
  globalDispatchSeq: number,
): void {
  const prevSeq = paneLastAppliedTableDispatchSeq.get(paneId) ?? 0;
  if (dispatchSeq > prevSeq) {
    paneLastAppliedTableDispatchSeq.set(paneId, dispatchSeq);
  }
  if (token !== undefined) {
    if (seenRetiredBootIds.has(token.boot_id)) {
      return;
    }
    if (activeTableServerBootId !== token.boot_id) {
      if (
        activeTableServerBootId !== null &&
        globalDispatchSeq < lastBootAdoptionDispatchSeq
      ) {
        return;
      }
      if (activeTableServerBootId !== null) {
        seenRetiredBootIds.add(activeTableServerBootId);
      }
      activeTableServerBootId = token.boot_id;
      lastBootAdoptionDispatchSeq = globalDispatchSeq;
      lastAppliedTableTokenByPane.clear();
    }
    lastAppliedTableTokenByPane.set(paneId, token);
  }
}

export function computeEffectiveContractHealth(
  state: Pick<
    AgentStoreState,
    | "liveFeedState"
    | "wsConnectionState"
    | "hubConnected"
    | "globalRecoveryActive"
    | "hasAuthoritativeContractsSnapshot"
    | "awaitingCompleteHealthSnapshot"
    | "contractHealthByKey"
  >,
  contractId: string | null | undefined,
  liveMode?: boolean | null,
): string | null {
  if (state.wsConnectionState !== null && state.wsConnectionState !== "connected") {
    return "DISCONNECTED";
  }
  if (state.awaitingCompleteHealthSnapshot) {
    return "DISCONNECTED";
  }
  if (state.hubConnected === false) {
    return "DISCONNECTED";
  }
  if (state.globalRecoveryActive === true) {
    return "RECOVERING";
  }
  const cid = contractId?.trim().toUpperCase() ?? "";
  if (state.hasAuthoritativeContractsSnapshot) {
    if (!cid) {
      return "DISCONNECTED";
    }
    if (liveMode !== undefined && liveMode !== null) {
      const entry = state.contractHealthByKey[`${cid}|${liveMode ? "1" : "0"}`];
      return entry ?? "DISCONNECTED";
    }
    const liveEntry = state.contractHealthByKey[`${cid}|1`];
    const simEntry = state.contractHealthByKey[`${cid}|0`];
    return liveEntry ?? simEntry ?? "DISCONNECTED";
  }
  if (cid && liveMode !== undefined && liveMode !== null) {
    const legacyEntry = state.contractHealthByKey[`${cid}|${liveMode ? "1" : "0"}`];
    if (legacyEntry !== undefined) {
      return legacyEntry;
    }
  }
  return state.liveFeedState;
}

function abortBlockedPaneFormingWork(curState: AgentStoreState): void {
  const candidatePaneIds = new Set<string>([
    ...paneFormingFlushTimer.keys(),
    ...paneMtfTableControllers.keys(),
    ...paneIndicatorsControllers.keys(),
  ]);
  for (const paneId of candidatePaneIds) {
    if (!isPaneLiveFeedBlockedForForming(paneId, curState)) {
      continue;
    }
    clearPaneFormingFlushTimer(paneId);
    paneMtfTableControllers.get(paneId)?.abort();
    if (paneIndicatorsTriggerByPane.get(paneId) === "forming") {
      paneIndicatorsControllers.get(paneId)?.abort();
    }
  }
}

function isPaneLiveFeedBlockedForForming(
  paneId: string,
  state: Pick<
    AgentStoreState,
    | "workspaceContext"
    | "indicatorScopeByPane"
    | "liveFeedState"
    | "wsConnectionState"
    | "hubConnected"
    | "globalRecoveryActive"
    | "hasAuthoritativeContractsSnapshot"
    | "awaitingCompleteHealthSnapshot"
    | "contractHealthByKey"
  >,
): boolean {
  const meta = resolvePaneMtfContext(paneId, state);
  // F08: Replay mode never applies live transport health.
  if (meta.playbackMode === "replay" || meta.replayCursorTime !== null) {
    return false;
  }
  const scopeParts = meta.scopeKey?.split("|");
  const cid =
    scopeParts && scopeParts.length === 4 && scopeParts[1]
      ? scopeParts[1].trim().toUpperCase()
      : null;
  const live =
    scopeParts && scopeParts.length === 4 ? scopeParts[3] === "1" : null;
  const effective = computeEffectiveContractHealth(state, cid, live);
  return (
    effective === "DEGRADED" ||
    effective === "RECOVERING" ||
    effective === "DISCONNECTED"
  );
}

export function getPaneMtfDemandGen(paneId: string): number {
  return globalMtfDemandGen + (paneMtfDemandGen.get(paneId) ?? 0);
}

function bumpPaneMtfDemandGen(paneId: string): number {
  paneMtfDemandGen.set(paneId, (paneMtfDemandGen.get(paneId) ?? 0) + 1);
  return getPaneMtfDemandGen(paneId);
}

function clearPaneFormingFlushTimer(paneId: string): void {
  const timerId = paneFormingFlushTimer.get(paneId);
  if (timerId !== undefined) {
    clearTimeout(timerId);
    paneFormingFlushTimer.delete(paneId);
  }
}

function clearAllPaneFormingFlushTimers(): void {
  for (const timerId of paneFormingFlushTimer.values()) {
    clearTimeout(timerId);
  }
  paneFormingFlushTimer.clear();
}

function resolvePaneMtfContext(
  paneId: string,
  state?: Pick<AgentStoreState, "workspaceContext" | "indicatorScopeByPane">,
): {
  scopeKey: string | undefined;
  playbackMode: PlaybackMode;
  replayCursorTime: number | null;
  hasPlaybackState: boolean;
} {
  const tracked = paneTrackMeta.get(paneId) ?? localRenderedPaneMeta.get(paneId);
  if (tracked !== undefined) {
    return {
      scopeKey: tracked.scopeKey,
      playbackMode: tracked.playbackMode,
      replayCursorTime: tracked.replayCursorTime,
      hasPlaybackState: true,
    };
  }
  const wsPane = state?.workspaceContext?.panes.find((p) => p.pane_id === paneId);
  if (wsPane !== undefined) {
    return {
      scopeKey: buildPaneScopeKey(wsPane),
      playbackMode: wsPane.playback_mode,
      replayCursorTime: wsPane.replay_cursor_time,
      hasPlaybackState: true,
    };
  }
  const rawScope = state?.indicatorScopeByPane[paneId];
  if (rawScope !== undefined && rawScope.split("|").length === 4) {
    return {
      scopeKey: rawScope,
      playbackMode: "live",
      replayCursorTime: null,
      hasPlaybackState: false,
    };
  }
  return {
    scopeKey: undefined,
    playbackMode: "live",
    replayCursorTime: null,
    hasPlaybackState: false,
  };
}

function doesTableMatchPaneProvenance(
  table: AgentIndicatorTable,
  expectedIndicatorId: string,
  scopeKey: string,
  playbackMode: PlaybackMode,
  replayCursorTime: number | null,
): boolean {
  if (table.indicator_id !== expectedIndicatorId) {
    return false;
  }
  if (table.playback_mode !== playbackMode || table.replay_cursor_time !== replayCursorTime) {
    return false;
  }
  const parts = scopeKey.split("|");
  if (parts.length === 4) {
    const cid = (parts[1] ?? "").trim().toUpperCase();
    const tf = (parts[2] ?? "").trim().toLowerCase();
    const live = parts[3] === "1";
    if (cid && table.contract_id.trim().toUpperCase() !== cid) {
      return false;
    }
    if (tf && table.pane_timeframe.trim().toLowerCase() !== tf) {
      return false;
    }
    if (table.live_mode !== live) {
      return false;
    }
  }
  return true;
}

function recordMtfTableProvenance(
  paneId: string,
  indicators: readonly AgentActiveIndicator[],
  params: {
    scopeKey: string | undefined;
    playbackMode: PlaybackMode;
    replayCursorTime: number | null;
    mtfDemandGen: number;
  },
): void {
  if (params.scopeKey === undefined) {
    mtfTableProvenanceByPane.delete(paneId);
    return;
  }
  const nextMap = new Map<string, MtfTableProvenanceEntry>();
  for (const ind of indicators) {
    if (Array.isArray(ind.outputs.tables) && ind.outputs.tables.length > 0) {
      nextMap.set(ind.indicator_id, {
        indicatorId: ind.indicator_id,
        specDigest: ind.spec_digest,
        scopeKey: params.scopeKey,
        playbackMode: params.playbackMode,
        replayCursorTime: params.replayCursorTime,
        mtfDemandGen: params.mtfDemandGen,
      });
    }
  }
  if (nextMap.size > 0) {
    mtfTableProvenanceByPane.set(paneId, nextMap);
  } else {
    mtfTableProvenanceByPane.delete(paneId);
  }
}

export function mergeCapabilityOnlyIndicators(
  params: MergeCapabilityIndicatorsParams,
): AgentActiveIndicator[] {
  const existingById = new Map(
    (params.existingIndicators ?? []).map((ind) => [ind.indicator_id, ind]),
  );
  const provMap = mtfTableProvenanceByPane.get(params.paneId);
  const incomingIds = new Set(params.incomingIndicators.map((ind) => ind.indicator_id));
  if (provMap !== undefined) {
    for (const key of provMap.keys()) {
      if (!incomingIds.has(key)) {
        provMap.delete(key);
      }
    }
  }

  return params.incomingIndicators.map((incoming) => {
    const baseOutputs = stripTablesFromOutputs(incoming.outputs);
    const prev = existingById.get(incoming.indicator_id);
    const prevTables = prev?.outputs.tables;
    const prov = provMap?.get(incoming.indicator_id);
    const canPreserveTables =
      params.trendMagicTableVisible === true &&
      params.scopeKey !== undefined &&
      prev !== undefined &&
      prev.spec_digest === incoming.spec_digest &&
      incoming.mtf_table_spec?.eligible !== false &&
      Array.isArray(prevTables) &&
      prevTables.length > 0 &&
      (prov === undefined ||
        (prov.indicatorId === incoming.indicator_id &&
          prov.specDigest === incoming.spec_digest &&
          prov.scopeKey === params.scopeKey &&
          prov.playbackMode === params.playbackMode &&
          prov.replayCursorTime === params.replayCursorTime &&
          prov.mtfDemandGen === params.mtfDemandGen)) &&
      prevTables.every((tbl) =>
        doesTableMatchPaneProvenance(
          tbl,
          incoming.indicator_id,
          params.scopeKey!,
          params.playbackMode,
          params.replayCursorTime,
        ),
      );

    if (canPreserveTables) {
      if (incoming.outputs.tables === undefined && prev === incoming) {
        return incoming;
      }
      return {
        ...incoming,
        outputs: {
          ...baseOutputs,
          tables: prevTables,
        },
      };
    }

    provMap?.delete(incoming.indicator_id);
    if (incoming.outputs.tables === undefined) {
      return incoming;
    }
    return {
      ...incoming,
      outputs: baseOutputs,
    };
  });
}

const captureProviders = new Map<string, PaneCaptureProvider>();
const paneTrackMeta = new Map<string, PaneTrackMeta>();
const localRenderedPaneMeta = new Map<string, PaneTrackMeta>();
const paneScopeGen = new Map<string, number>();
const indicatorRevisionByPane = new Map<string, number>();
const paneIndicatorsControllers = new Map<string, AbortController>();
const paneIndicatorsInFlight = new Map<string, Promise<AgentActiveIndicator[] | null>>();
const paneIndicatorsPendingReload = new Set<string>();
const lastPaneLoadOutcome = new Map<string, PaneLoadOutcome>();

export function getLastPaneLoadOutcome(paneId: string): PaneLoadOutcome | undefined {
  return lastPaneLoadOutcome.get(paneId);
}
const paneHydrationRetryTimers = new Map<string, () => void>();
const needsPostSyncHydration = new Set<string>();
const removeControllersByPane = new Map<string, Map<string, AbortController>>();
const pendingScopeChangePanes = new Set<string>();
const foreignWsScopePanes = new Set<string>();
const customIndicatorProvenance = new Map<string, CustomProvenanceEntry>();

let activeHydrationLayoutId: string | null = null;
let lastEagerContextRequest: AgentContextUpdateRequest | null = null;
let inFlightContextStartupKey: string | null = null;
let inFlightContextIdentityKey: string | null = null;
let inFlightContextDirtyGen = 0;
let contextStartupBudgetKey = "";
let contextStartupAttempts = 0;
let contextStartupExhausted = false;
let contextStartupRetryCancel: (() => void) | null = null;

let contextSyncTimerId: number | null = null;
let pendingContextRequest: AgentContextUpdateRequest | null = null;
let pendingContextDirtyGeneration = 0;
const pendingExplicitRefreshPanes = new Set<string>();
const pendingCursorRefreshPanes = new Set<string>();
let failedContextRequest: FailedContextPayload | null = null;
let lastContextSyncFailed = false;
let inFlightContextController: AbortController | null = null;
let inFlightContextPromise: Promise<AgentWorkspaceSnapshot | null> | null = null;
let contextDetailController: AbortController | null = null;
let validateController: AbortController | null = null;
let previewController: AbortController | null = null;
let previewTargetPaneId: string | null = null;
let lastPreviewTargetPane: AgentTargetPaneInfo | null = null;
let applyController: AbortController | null = null;
let applyTargetPaneId: string | null = null;
let captureController: AbortController | null = null;
let captureTargetPaneId: string | null = null;
let mcpController: AbortController | null = null;
let undoRedoController: AbortController | null = null;
let undoRedoTargetPaneId: string | null = null;

let activeValidateOp = 0;
let activePreviewOp = 0;
let activeApplyOp = 0;
let activeRemoveOp = 0;
let activeUndoRedoOp = 0;
let activeCaptureOp = 0;
let activeMcpOp = 0;

function clearCustomProvenanceForPane(paneId: string): void {
  const prefix = `${paneId}::`;
  for (const key of customIndicatorProvenance.keys()) {
    if (key.startsWith(prefix)) {
      customIndicatorProvenance.delete(key);
    }
  }
}

function areOutputsConsistentWithProvenance(
  incoming: AgentIndicatorOutputs,
  raw: AgentIndicatorOutputs,
): boolean {
  if (incoming.lines.length !== raw.lines.length) {
    return false;
  }
  for (let i = 0; i < incoming.lines.length; i += 1) {
    const inLine = incoming.lines[i]!;
    const rawLine = raw.lines[i]!;
    if (
      inLine.id !== rawLine.id ||
      inLine.name !== rawLine.name ||
      inLine.kind !== rawLine.kind ||
      inLine.pane !== rawLine.pane ||
      inLine.points.length > rawLine.points.length
    ) {
      return false;
    }
    for (let j = 0; j < inLine.points.length; j += 1) {
      const inPt = inLine.points[j]!;
      const rawPt = rawLine.points[j]!;
      if (inPt.time !== rawPt.time || inPt.value !== rawPt.value) {
        return false;
      }
    }
  }

  if (incoming.markers.length > raw.markers.length) {
    return false;
  }
  for (let i = 0; i < incoming.markers.length; i += 1) {
    const inM = incoming.markers[i]!;
    const rawM = raw.markers[i]!;
    if (
      inM.time !== rawM.time ||
      inM.direction !== rawM.direction ||
      inM.position !== rawM.position ||
      inM.shape !== rawM.shape ||
      inM.color !== rawM.color ||
      inM.text !== rawM.text ||
      inM.price !== rawM.price ||
      inM.value !== rawM.value
    ) {
      return false;
    }
  }

  if (incoming.boxes.length > raw.boxes.length) {
    return false;
  }
  for (let i = 0; i < incoming.boxes.length; i += 1) {
    const inB = incoming.boxes[i]!;
    const rawB = raw.boxes[i]!;
    if (
      inB.kind !== rawB.kind ||
      inB.direction !== rawB.direction ||
      inB.start_time !== rawB.start_time ||
      inB.end_time > rawB.end_time ||
      inB.top !== rawB.top ||
      inB.bottom !== rawB.bottom ||
      inB.midpoint !== rawB.midpoint ||
      inB.label !== rawB.label
    ) {
      return false;
    }
  }

  return true;
}

function normalizeServerIndicators(
  paneId: string,
  indicators: readonly AgentActiveIndicator[],
  contextRevision = 0,
): AgentActiveIndicator[] {
  const prefix = `${paneId}::`;
  const activeIds = new Set(indicators.map((ind) => ind.indicator_id));
  for (const key of customIndicatorProvenance.keys()) {
    if (key.startsWith(prefix) && !activeIds.has(key.slice(prefix.length))) {
      customIndicatorProvenance.delete(key);
    }
  }

  return indicators.map((ind) => {
    if (ind.tier !== "custom_code") {
      return ind;
    }
    const provKey = `${paneId}::${ind.indicator_id}`;
    if (ind.computed_replay_cursor_time !== undefined) {
      customIndicatorProvenance.set(provKey, {
        computedReplayCursorTime: ind.computed_replay_cursor_time,
        specDigest: ind.spec_digest,
        confirmationTiming: ind.confirmation_timing,
        repaintAllowed: ind.repaint_allowed,
        appliedContextRevision: contextRevision,
        serverAppliedAtUtc: ind.applied_at_utc,
        rawOutputs: ind.outputs,
      });
      return ind;
    }
    const entry = customIndicatorProvenance.get(provKey);
    const matchesEntry =
      entry !== undefined &&
      entry.specDigest === ind.spec_digest &&
      entry.confirmationTiming === ind.confirmation_timing &&
      entry.repaintAllowed === ind.repaint_allowed &&
      (entry.serverAppliedAtUtc === undefined ||
        entry.serverAppliedAtUtc === ind.applied_at_utc) &&
      areOutputsConsistentWithProvenance(ind.outputs, entry.rawOutputs);

    if (matchesEntry) {
      if (entry.serverAppliedAtUtc === undefined) {
        entry.serverAppliedAtUtc = ind.applied_at_utc;
      }
      return {
        ...ind,
        computed_replay_cursor_time: entry.computedReplayCursorTime,
      };
    }

    customIndicatorProvenance.delete(provKey);
    // Fail-closed for custom_code with unknown/external/replaced provenance
    return {
      ...ind,
      computed_replay_cursor_time: null,
    };
  });
}

function doesTrackedPaneMatchDrawingScope(
  paneId: string,
  drawingScope: DrawingScopeTarget,
  capturedScopeKey?: string,
): boolean {
  const trackedScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
  if (capturedScopeKey !== undefined && trackedScopeKey !== capturedScopeKey) {
    return false;
  }
  const activeScopeKey = trackedScopeKey ?? capturedScopeKey;
  if (activeScopeKey !== undefined) {
    const parts = activeScopeKey.split("|");
    const trackedSymbol = parts[0] ?? "";
    const trackedContractId = parts[1] ?? "";
    if (
      trackedSymbol !== drawingScope.symbol ||
      trackedContractId !== (drawingScope.contractId ?? "").trim().toUpperCase()
    ) {
      return false;
    }
  }
  return true;
}

export function registerPaneCaptureProvider(
  paneId: string,
  provider: PaneCaptureProvider,
): () => void {
  captureProviders.set(paneId, provider);
  return () => {
    if (captureProviders.get(paneId) === provider) {
      captureProviders.delete(paneId);
    }
  };
}

function clearContextSyncTimer(): void {
  if (contextSyncTimerId !== null) {
    window.clearTimeout(contextSyncTimerId);
    contextSyncTimerId = null;
  }
}

interface AbortedPaneOps {
  preview: boolean;
  apply: boolean;
  undoRedo: boolean;
  capture: boolean;
  removeIds: string[];
}

function abortPaneScopedControllers(paneId: string): AbortedPaneOps {
  clearPaneFormingFlushTimer(paneId);
  paneFormingRefreshLastAtMs.delete(paneId);
  mtfTableProvenanceByPane.delete(paneId);
  bumpPaneMtfDemandGen(paneId);
  paneMtfTableControllers.get(paneId)?.abort();
  paneMtfTableControllers.delete(paneId);
  lastAppliedTableTokenByPane.delete(paneId);
  paneLastAppliedTableDispatchSeq.delete(paneId);
  paneIndicatorsControllers.get(paneId)?.abort();
  paneIndicatorsControllers.delete(paneId);
  paneIndicatorsTriggerByPane.delete(paneId);
  paneIndicatorsInFlight.delete(paneId);
  paneIndicatorsPendingReload.delete(paneId);
  lastPaneLoadOutcome.delete(paneId);
  needsPostSyncHydration.delete(paneId);
  paneHydrationRetryTimers.get(paneId)?.();
  paneHydrationRetryTimers.delete(paneId);
  const removeIds: string[] = [];
  const paneRemoveMap = removeControllersByPane.get(paneId);
  if (paneRemoveMap !== undefined) {
    for (const [indicatorId, controller] of paneRemoveMap.entries()) {
      removeIds.push(indicatorId);
      controller.abort();
    }
    paneRemoveMap.clear();
    removeControllersByPane.delete(paneId);
  }
  let preview = false;
  if (previewTargetPaneId === paneId) {
    previewController?.abort();
    previewController = null;
    previewTargetPaneId = null;
    preview = true;
  }
  if (lastPreviewTargetPane?.paneId === paneId) {
    lastPreviewTargetPane = null;
  }
  let apply = false;
  if (applyTargetPaneId === paneId) {
    applyController?.abort();
    applyController = null;
    applyTargetPaneId = null;
    apply = true;
  }
  let undoRedo = false;
  if (undoRedoTargetPaneId === paneId) {
    undoRedoController?.abort();
    undoRedoController = null;
    undoRedoTargetPaneId = null;
    undoRedo = true;
  }
  let capture = false;
  if (captureTargetPaneId === paneId) {
    captureController?.abort();
    captureController = null;
    captureTargetPaneId = null;
    capture = true;
  }
  return { preview, apply, undoRedo, capture, removeIds };
}

const defaultIndicatorEnsureKeys = new Set<string>();
const defaultIndicatorEnsureControllersByPane = new Map<
  string,
  { inFlightScopeKey: string; dedupKey: string; controller: AbortController }
>();
const indicatorHydratedBootIdByPane = new Map<string, string | null>();

function abortAllAgentControllers(): void {
  clearContextSyncTimer();
  clearAllPaneFormingFlushTimers();
  paneFormingRefreshLastAtMs.clear();
  paneMtfTableControllers.forEach((ctrl) => ctrl.abort());
  paneMtfTableControllers.clear();
  paneIndicatorsTriggerByPane.clear();
  paneNextTableDispatchSeq.clear();
  paneLastAppliedTableDispatchSeq.clear();
  lastAppliedTableTokenByPane.clear();
  paneHydrationFallbackUsedKeys.clear();
  seenRetiredBootIds.clear();
  retiredHealthBootIds.clear();
  activeHealthBootIdSource = null;
  activeTableServerBootId = null;
  lastBootAdoptionDispatchSeq = 0;
  globalTableDispatchSeq = 0;
  mtfTableProvenanceByPane.clear();
  globalMtfDemandGen += 1;
  paneMtfDemandGen.clear();
  pendingContextRequest = null;
  pendingExplicitRefreshPanes.clear();
  pendingCursorRefreshPanes.clear();
  pendingScopeChangePanes.clear();
  foreignWsScopePanes.clear();
  localRenderedPaneMeta.clear();
  customIndicatorProvenance.clear();
  failedContextRequest = null;
  lastContextSyncFailed = false;
  inFlightContextController?.abort();
  inFlightContextController = null;
  inFlightContextPromise = null;
  contextDetailController?.abort();
  contextDetailController = null;
  validateController?.abort();
  validateController = null;
  previewController?.abort();
  previewController = null;
  previewTargetPaneId = null;
  lastPreviewTargetPane = null;
  applyController?.abort();
  applyController = null;
  applyTargetPaneId = null;
  for (const controller of paneIndicatorsControllers.values()) {
    controller.abort();
  }
  paneIndicatorsControllers.clear();
  paneIndicatorsInFlight.clear();
  paneIndicatorsPendingReload.clear();
  defaultIndicatorEnsureControllersByPane.forEach((entry) => entry.controller.abort());
  defaultIndicatorEnsureControllersByPane.clear();
  defaultIndicatorEnsureKeys.clear();
  indicatorHydratedBootIdByPane.clear();
  lastPaneLoadOutcome.clear();
  needsPostSyncHydration.clear();
  for (const cancel of paneHydrationRetryTimers.values()) {
    cancel();
  }
  paneHydrationRetryTimers.clear();
  contextStartupRetryCancel?.();
  contextStartupRetryCancel = null;
  inFlightContextStartupKey = null;
  inFlightContextIdentityKey = null;
  inFlightContextDirtyGen = 0;
  contextStartupBudgetKey = "";
  contextStartupAttempts = 0;
  contextStartupExhausted = false;
  activeHydrationLayoutId = null;
  lastEagerContextRequest = null;
  for (const paneMap of removeControllersByPane.values()) {
    for (const controller of paneMap.values()) {
      controller.abort();
    }
  }
  removeControllersByPane.clear();
  captureController?.abort();
  captureController = null;
  captureTargetPaneId = null;
  mcpController?.abort();
  mcpController = null;
  undoRedoController?.abort();
  undoRedoController = null;
  undoRedoTargetPaneId = null;
}

export const useAgentStore = create<AgentStoreState>((set, get) => {
  const handlePossibleAuthError = (err: unknown, requestEpoch: number): boolean => {
    if (isAuthStatusError(err) && requestEpoch === get().sessionEpoch) {
      get().authErrorHandler?.(err.status, err.detail);
      return true;
    }
    return false;
  };

  const invalidateDraftWorkflow = (clearValidation: boolean) => {
    activePreviewOp += 1;
    previewController?.abort();
    previewController = null;
    previewTargetPaneId = null;
    lastPreviewTargetPane = null;
    if (clearValidation) {
      activeValidateOp += 1;
      validateController?.abort();
      validateController = null;
    }
    set({
      ...(clearValidation
        ? { validationResult: null, validatedDraftFingerprint: null, validating: false }
        : {}),
      previewResult: null,
      previewDraftFingerprint: null,
      previewing: false,
      error: null,
      notice: null,
    });
  };

  const parseDraftPayload = (): {
    ok: true;
    tier: AgentIndicatorTier;
    ruleSpec: AgentRuleSpec | null;
    code: string | null;
    params: Record<string, unknown> | null;
    confirmationTiming: AgentConfirmationTiming;
    repaintAllowed: boolean;
    customName: string;
    fingerprint: string;
  } | {
    ok: false;
    error: string;
  } => {
    const state = get();
    const fingerprint = computeAgentDraftFingerprint(state);
    if (state.tier === "rule_spec") {
      let parsed: unknown;
      try {
        parsed = JSON.parse(state.ruleSpecText);
      } catch (err: unknown) {
        return {
          ok: false,
          error: `Invalid RuleSpec JSON: ${err instanceof Error ? err.message : "parse error"}`,
        };
      }
      if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
        return { ok: false, error: "RuleSpec JSON must be an object" };
      }
      const spec = parsed as AgentRuleSpec;
      if (typeof spec.name !== "string" || !spec.name.trim()) {
        return { ok: false, error: "RuleSpec requires a non-empty 'name'" };
      }
      if (!spec.detection_rule || typeof spec.detection_rule !== "object") {
        return { ok: false, error: "RuleSpec requires a 'detection_rule' object" };
      }
      const timing: AgentConfirmationTiming =
        spec.confirmation_timing === "intrabar" ? "intrabar" : "on_bar_close";
      const repaint = Boolean(spec.repaint_allowed);
      return {
        ok: true,
        tier: "rule_spec",
        ruleSpec: spec,
        code: null,
        params: null,
        confirmationTiming: timing,
        repaintAllowed: repaint,
        customName: spec.name,
        fingerprint,
      };
    }

    if (!state.customCode.trim()) {
      return { ok: false, error: "Custom Python code cannot be empty" };
    }
    let parsedParams: unknown = {};
    if (state.customParamsText.trim()) {
      try {
        parsedParams = JSON.parse(state.customParamsText);
      } catch (err: unknown) {
        return {
          ok: false,
          error: `Invalid params JSON: ${err instanceof Error ? err.message : "parse error"}`,
        };
      }
    }
    if (
      parsedParams === null ||
      typeof parsedParams !== "object" ||
      Array.isArray(parsedParams)
    ) {
      return { ok: false, error: "Custom indicator params must be a JSON object" };
    }
    return {
      ok: true,
      tier: "custom_code",
      ruleSpec: null,
      code: state.customCode,
      params: parsedParams as Record<string, unknown>,
      confirmationTiming: state.confirmationTiming,
      repaintAllowed: state.repaintAllowed,
      customName: state.customName.trim() || "Custom Indicator",
      fingerprint,
    };
  };

  const applyPaneTrackingUpdates = (
    panes: readonly AgentContextPaneUpdateInput[],
    options: {
      source: "local" | "ws";
      markPendingScopeChange?: boolean | undefined;
    },
  ): {
    clearedPanes: string[];
    timeframeChangedPanes: string[];
    cursorChangedPanes: string[];
    customPreviewInvalidatedPanes: string[];
  } => {
    const clearedPanes: string[] = [];
    const timeframeChangedPanes: string[] = [];
    const cursorChangedPanes: string[] = [];
    const customPreviewInvalidatedPanes: string[] = [];
    const abortedOps: AbortedPaneOps = {
      preview: false,
      apply: false,
      undoRedo: false,
      capture: false,
      removeIds: [],
    };
    const recordAbortedPaneOps = (paneAborted: AbortedPaneOps) => {
      if (paneAborted.preview) {
        abortedOps.preview = true;
        activePreviewOp += 1;
      }
      if (paneAborted.apply) {
        abortedOps.apply = true;
        activeApplyOp += 1;
      }
      if (paneAborted.undoRedo) {
        abortedOps.undoRedo = true;
        activeUndoRedoOp += 1;
      }
      if (paneAborted.capture) {
        abortedOps.capture = true;
        activeCaptureOp += 1;
      }
      if (paneAborted.removeIds.length > 0) {
        abortedOps.removeIds.push(...paneAborted.removeIds);
        activeRemoveOp += 1;
      }
    };
    const preview = get().previewResult;
    for (const pane of panes) {
      const pid = pane.pane_id;
      const nextScopeKey = buildPaneScopeKey(pane);
      const nextBindingKey = buildIndicatorBindingScopeKey(pane);
      const nextPlayback: PlaybackMode = pane.playback_mode ?? "live";
      const nextCursor = pane.replay_cursor_time ?? null;

      if (options.source === "ws") {
        let localScopeKey = localRenderedPaneMeta.get(pid)?.scopeKey;
        if (localScopeKey === undefined) {
          const layoutPane = useLayoutStore
            .getState()
            .activeLayout?.panes.find((p) => p.pane_id === pid);
          if (layoutPane !== undefined) {
            const knownContractId =
              paneTrackMeta.get(pid)?.scopeKey.split("|")[1] ||
              get().workspaceContext?.panes.find((p) => p.pane_id === pid)?.contract_id ||
              "";
            const matchesLayoutTuple =
              layoutPane.root_symbol === pane.root_symbol &&
              layoutPane.timeframe === pane.timeframe &&
              layoutPane.live_mode === pane.live_mode &&
              (!knownContractId ||
                knownContractId.trim().toUpperCase() ===
                  (pane.contract_id ?? "").trim().toUpperCase());
            localScopeKey = matchesLayoutTuple
              ? nextScopeKey
              : buildPaneScopeKey({
                  root_symbol: layoutPane.root_symbol,
                  contract_id: knownContractId || pane.contract_id,
                  timeframe: layoutPane.timeframe,
                  live_mode: layoutPane.live_mode,
                });
          }
        }
        const nextMeta: PaneTrackMeta = {
          scopeKey: nextScopeKey,
          bindingScopeKey: nextBindingKey,
          playbackMode: nextPlayback,
          replayCursorTime: nextCursor,
        };
        if (localScopeKey !== undefined && localScopeKey !== nextScopeKey) {
          foreignWsScopePanes.add(pid);
          const localBindingKey = extractIndicatorBindingScopeKey(localScopeKey);
          if (localBindingKey !== nextBindingKey) {
            clearedPanes.push(pid);
            indicatorRevisionByPane.delete(pid);
          } else {
            timeframeChangedPanes.push(pid);
          }
          clearCustomProvenanceForPane(pid);
          recordAbortedPaneOps(abortPaneScopedControllers(pid));
          paneScopeGen.set(pid, (paneScopeGen.get(pid) ?? 0) + 1);
          paneTrackMeta.set(pid, nextMeta);
          continue;
        }
        foreignWsScopePanes.delete(pid);
      } else if (foreignWsScopePanes.has(pid) && options.markPendingScopeChange) {
        pendingScopeChangePanes.add(pid);
      }

      const prev = paneTrackMeta.get(pid);
      if (prev !== undefined) {
        if (prev.bindingScopeKey !== nextBindingKey) {
          clearedPanes.push(pid);
          clearCustomProvenanceForPane(pid);
          recordAbortedPaneOps(abortPaneScopedControllers(pid));
          paneScopeGen.set(pid, (paneScopeGen.get(pid) ?? 0) + 1);
          indicatorRevisionByPane.delete(pid);
          if (options.markPendingScopeChange) {
            pendingScopeChangePanes.add(pid);
          }
        } else if (prev.scopeKey !== nextScopeKey) {
          timeframeChangedPanes.push(pid);
          clearCustomProvenanceForPane(pid);
          recordAbortedPaneOps(abortPaneScopedControllers(pid));
          paneScopeGen.set(pid, (paneScopeGen.get(pid) ?? 0) + 1);
          if (options.markPendingScopeChange) {
            pendingScopeChangePanes.add(pid);
          }
        } else if (
          prev.playbackMode !== nextPlayback ||
          prev.replayCursorTime !== nextCursor
        ) {
          cursorChangedPanes.push(pid);
          clearPaneFormingFlushTimer(pid);
          paneFormingRefreshLastAtMs.delete(pid);
          mtfTableProvenanceByPane.delete(pid);
          bumpPaneMtfDemandGen(pid);
          if (
            preview !== null &&
            preview.pane_id === pid &&
            preview.tier === "custom_code" &&
            nextPlayback === "replay" &&
            (preview.replay_cursor_time === null ||
              nextCursor === null ||
              preview.replay_cursor_time > nextCursor)
          ) {
            customPreviewInvalidatedPanes.push(pid);
          }
        }
      }
      const nextMeta: PaneTrackMeta = {
        scopeKey: nextScopeKey,
        bindingScopeKey: nextBindingKey,
        playbackMode: nextPlayback,
        replayCursorTime: nextCursor,
      };
      paneTrackMeta.set(pid, nextMeta);
      if (options.source === "local") {
        localRenderedPaneMeta.set(pid, nextMeta);
      }
    }
    if (
      abortedOps.preview ||
      abortedOps.apply ||
      abortedOps.undoRedo ||
      abortedOps.capture ||
      abortedOps.removeIds.length > 0
    ) {
      set((state) => ({
        ...(abortedOps.preview ? { previewing: false } : {}),
        ...(abortedOps.apply ? { applying: false } : {}),
        ...(abortedOps.undoRedo ? { undoingObjects: false } : {}),
        ...(abortedOps.capture ? { capturing: false } : {}),
        ...(abortedOps.removeIds.length > 0 &&
        state.removingId !== null &&
        abortedOps.removeIds.includes(state.removingId)
          ? { removingId: null }
          : {}),
      }));
    }
      return {
        clearedPanes,
        timeframeChangedPanes,
        cursorChangedPanes,
        customPreviewInvalidatedPanes,
      };
    };

  const activeHydrationAttemptKeys = new Map<string, string>();

  const cancelPaneHydrationRetry = (paneId: string): void => {
    paneHydrationRetryTimers.get(paneId)?.();
    paneHydrationRetryTimers.delete(paneId);
  };

  const cancelContextStartupRetry = (): void => {
    contextStartupRetryCancel?.();
    contextStartupRetryCancel = null;
  };

  const isPaneScopeReadyForHydration = (paneId: string): boolean => {
    if (pendingScopeChangePanes.has(paneId) || foreignWsScopePanes.has(paneId)) {
      return false;
    }
    const localScopeKey = localRenderedPaneMeta.get(paneId)?.scopeKey;
    const trackedScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
    if (
      localScopeKey !== undefined &&
      trackedScopeKey !== undefined &&
      localScopeKey !== trackedScopeKey
    ) {
      return false;
    }
    const wsPane = get().workspaceContext?.panes.find((p) => p.pane_id === paneId);
    if (
      localScopeKey !== undefined &&
      wsPane !== undefined &&
      buildPaneScopeKey(wsPane) !== localScopeKey
    ) {
      return false;
    }
    return true;
  };

  const isHydrationTargetCurrent = (
    paneId: string,
    capturedGen: number,
    capturedEpoch: number,
    capturedScopeKey: string,
  ): boolean => {
    const state = get();
    if (state.sessionEpoch !== capturedEpoch) {
      return false;
    }
    if ((state.hydrationGenByPane[paneId] ?? 0) !== capturedGen) {
      return false;
    }
    const entry = state.hydrationByPane[paneId];
    return (
      entry !== undefined &&
      entry.gen === capturedGen &&
      entry.scopeKey === capturedScopeKey
    );
  };

  const writeHydrationEntryIfCurrent = (
    paneId: string,
    capturedGen: number,
    capturedEpoch: number,
    capturedScopeKey: string,
    nextEntry: PaneHydrationEntry,
  ): boolean => {
    let wrote = false;
    set((state) => {
      if (
        state.sessionEpoch !== capturedEpoch ||
        (state.hydrationGenByPane[paneId] ?? 0) !== capturedGen
      ) {
        return state;
      }
      const current = state.hydrationByPane[paneId];
      if (
        current === undefined ||
        current.gen !== capturedGen ||
        current.scopeKey !== capturedScopeKey
      ) {
        return state;
      }
      wrote = true;
      return {
        hydrationByPane: {
          ...state.hydrationByPane,
          [paneId]: nextEntry,
        },
      };
    });
    return wrote;
  };

  const runPaneHydrationAttempt = async (
    paneId: string,
    capturedGen: number,
    capturedEpoch: number,
    capturedScopeKey: string,
  ): Promise<void> => {
    if (!isHydrationTargetCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey)) {
      return;
    }
    const currentEntry = get().hydrationByPane[paneId];
    if (
      currentEntry === undefined ||
      (currentEntry.status !== "pending" && currentEntry.status !== "retrying")
    ) {
      return;
    }
    const attemptKey = `${capturedEpoch}|${capturedGen}|${capturedScopeKey}`;
    if (activeHydrationAttemptKeys.get(paneId) === attemptKey) {
      return;
    }
    activeHydrationAttemptKeys.set(paneId, attemptKey);
    try {
      lastPaneLoadOutcome.delete(paneId);
      const result = await get().loadPaneIndicators(paneId, { coalesceOnly: true });
      if (!isHydrationTargetCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey)) {
        return;
      }
      const entryAfter = get().hydrationByPane[paneId];
      if (
        entryAfter === undefined ||
        (entryAfter.status !== "pending" && entryAfter.status !== "retrying")
      ) {
        return;
      }
      const outcome = lastPaneLoadOutcome.get(paneId);

      if (result !== null) {
        needsPostSyncHydration.delete(paneId);
        cancelPaneHydrationRetry(paneId);
        writeHydrationEntryIfCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey, {
          ...entryAfter,
          status: "hydrated",
          attempts: entryAfter.attempts + 1,
          lastError: null,
          bootId:
            indicatorHydratedBootIdByPane.get(paneId) ??
            activeTableServerBootId ??
            get().activeHealthBootId ??
            null,
        });
        return;
      }

      if (outcome?.kind === "stale" || outcome?.kind === "auth_error") {
        return;
      }

      if (
        outcome?.kind === "not_ready" ||
        (outcome === undefined && !isPaneScopeReadyForHydration(paneId))
      ) {
        needsPostSyncHydration.add(paneId);
        return;
      }

      if (outcome?.kind === "http_error" && isPermanentHydrationHttpStatus(outcome.status)) {
        needsPostSyncHydration.delete(paneId);
        cancelPaneHydrationRetry(paneId);
        writeHydrationEntryIfCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey, {
          ...entryAfter,
          status: "failed_permanent",
          attempts: entryAfter.attempts + 1,
          lastError: outcome.message ?? `HTTP ${outcome.status ?? ""}`.trim(),
        });
        return;
      }

      const nextAttempts = entryAfter.attempts + 1;
      const errMsg = outcome?.message ?? "Failed to hydrate pane indicators";
      if (nextAttempts < MAX_HYDRATION_ATTEMPTS) {
        const delayMs = HYDRATION_RETRY_DELAYS_MS[nextAttempts - 1] ?? 3000;
        const wrote = writeHydrationEntryIfCurrent(
          paneId,
          capturedGen,
          capturedEpoch,
          capturedScopeKey,
          {
            ...entryAfter,
            status: "retrying",
            attempts: nextAttempts,
            lastError: errMsg,
          },
        );
        if (wrote) {
          cancelPaneHydrationRetry(paneId);
          const cancel = scheduleRetry(() => {
            paneHydrationRetryTimers.delete(paneId);
            if (isHydrationTargetCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey)) {
              void runPaneHydrationAttempt(paneId, capturedGen, capturedEpoch, capturedScopeKey);
            }
          }, delayMs);
          paneHydrationRetryTimers.set(paneId, cancel);
        }
      } else {
        needsPostSyncHydration.delete(paneId);
        cancelPaneHydrationRetry(paneId);
        writeHydrationEntryIfCurrent(paneId, capturedGen, capturedEpoch, capturedScopeKey, {
          ...entryAfter,
          status: "exhausted",
          attempts: nextAttempts,
          lastError: errMsg,
        });
      }
    } finally {
      if (activeHydrationAttemptKeys.get(paneId) === attemptKey) {
        activeHydrationAttemptKeys.delete(paneId);
      }
    }
  };

  const drainPendingHydrations = (): Set<string> => {
    const triggered = new Set<string>();
    const state = get();
    const epoch = state.sessionEpoch;
    for (const [paneId, entry] of Object.entries(state.hydrationByPane)) {
      const wantsPostSync = needsPostSyncHydration.has(paneId);
      if (
        (entry.status === "pending" && !paneHydrationRetryTimers.has(paneId)) ||
        (wantsPostSync &&
          (entry.status === "pending" || entry.status === "retrying") &&
          isPaneScopeReadyForHydration(paneId))
      ) {
        needsPostSyncHydration.delete(paneId);
        triggered.add(paneId);
        void runPaneHydrationAttempt(paneId, entry.gen, epoch, entry.scopeKey);
      }
    }
    return triggered;
  };

  const resetPaneInFlightState = (paneId: string): void => {
    paneMtfTableControllers.get(paneId)?.abort();
  paneMtfTableControllers.delete(paneId);
  lastAppliedTableTokenByPane.delete(paneId);
  paneLastAppliedTableDispatchSeq.delete(paneId);
  paneIndicatorsControllers.get(paneId)?.abort();
    paneIndicatorsControllers.delete(paneId);
    paneIndicatorsInFlight.delete(paneId);
    paneIndicatorsPendingReload.delete(paneId);
    lastPaneLoadOutcome.delete(paneId);
    activeHydrationAttemptKeys.delete(paneId);
  };

  const prepareEagerHydration = (
    canonical: AgentContextUpdateRequest,
    options?: ScheduleContextSyncOptions,
  ): string | null => {
    const layoutId = options?.layout_id ?? options?.layoutId;
    if (layoutId === undefined || !layoutId.trim()) {
      return null;
    }
    const cleanLayoutId = layoutId.trim();
    const workspaceId = canonical.workspace_id ?? get().workspaceId;
    activeHydrationLayoutId = cleanLayoutId;
    lastEagerContextRequest = canonical;

    const panes = canonical.panes ?? [];
    const seenPanes = new Set(panes.map((p) => p.pane_id));
    set((state) => {
      const nextHydrationByPane: Record<string, PaneHydrationEntry> = {};
      const nextHydrationGenByPane: Record<string, number> = { ...state.hydrationGenByPane };
      let changed = false;

      for (const oldPid of Object.keys(state.hydrationByPane)) {
        if (!seenPanes.has(oldPid)) {
          cancelPaneHydrationRetry(oldPid);
          needsPostSyncHydration.delete(oldPid);
          resetPaneInFlightState(oldPid);
          changed = true;
        }
      }

      for (const pane of panes) {
        const pid = pane.pane_id;
        const scopeKey = buildHydrationScopeKey(workspaceId, cleanLayoutId, pane);
        const existing = state.hydrationByPane[pid];
        if (existing === undefined || existing.scopeKey !== scopeKey) {
          cancelPaneHydrationRetry(pid);
          needsPostSyncHydration.delete(pid);
          resetPaneInFlightState(pid);
          const nextGen = (nextHydrationGenByPane[pid] ?? 0) + 1;
          nextHydrationGenByPane[pid] = nextGen;
          nextHydrationByPane[pid] = {
            status: "pending",
            gen: nextGen,
            scopeKey,
            attempts: 0,
            lastError: null,
          };
          changed = true;
        } else {
          nextHydrationByPane[pid] = existing;
        }
      }

      if (!changed) {
        return state;
      }
      return {
        hydrationByPane: nextHydrationByPane,
        hydrationGenByPane: nextHydrationGenByPane,
      };
    });
    return cleanLayoutId;
  };

  const markUnhydratedPanesContextFailed = (errMessage: string): void => {
    set((state) => {
      let changed = false;
      const nextHydrationByPane: Record<string, PaneHydrationEntry> = { ...state.hydrationByPane };
      for (const [pid, entry] of Object.entries(state.hydrationByPane)) {
        if (entry.status === "idle" || entry.status === "pending") {
          cancelPaneHydrationRetry(pid);
          needsPostSyncHydration.delete(pid);
          nextHydrationByPane[pid] = {
            ...entry,
            status: "context_failed",
            lastError: errMessage,
          };
          changed = true;
        }
      }
      return changed ? { hydrationByPane: nextHydrationByPane } : state;
    });
  };

  const drainContextSyncQueue = (): Promise<AgentWorkspaceSnapshot | null> => {
    if (inFlightContextPromise !== null) {
      return inFlightContextPromise;
    }
    const requestEpoch = get().sessionEpoch;
    set({ syncingContext: true });

    let runPromise: Promise<AgentWorkspaceSnapshot | null> | null = null;
    runPromise = (async (): Promise<AgentWorkspaceSnapshot | null> => {
      let lastSnapshot: AgentWorkspaceSnapshot | null = null;
      try {
        while (pendingContextRequest !== null) {
          if (requestEpoch !== get().sessionEpoch) {
            return null;
          }
          const canonical = pendingContextRequest;
          const dirtyGen = pendingContextDirtyGeneration;
          const explicitRefreshPanes = Array.from(pendingExplicitRefreshPanes);
          const cursorRefreshPanes = Array.from(pendingCursorRefreshPanes);
          pendingContextRequest = null;
          pendingExplicitRefreshPanes.clear();
          pendingCursorRefreshPanes.clear();

          const controller = new AbortController();
          inFlightContextController = controller;
          const dispatchedLayoutId = activeHydrationLayoutId;
          const dispatchedStartupKey =
            dispatchedLayoutId !== null
              ? `${requestEpoch}|${canonical.workspace_id ?? get().workspaceId}|${dispatchedLayoutId}|${contextFingerprint(canonical)}`
              : null;
          inFlightContextStartupKey = dispatchedStartupKey;
          inFlightContextIdentityKey =
            dispatchedStartupKey ??
            `${requestEpoch}|${canonical.workspace_id ?? get().workspaceId}||${contextFingerprint(canonical)}`;
          inFlightContextDirtyGen = dirtyGen;

          try {
            const snapshot = await updateAgentContext(canonical, controller.signal);
            if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
              return null;
            }
            failedContextRequest = null;
            lastContextSyncFailed = false;
            cancelContextStartupRetry();
            contextStartupBudgetKey = "";
            contextStartupAttempts = 0;
            contextStartupExhausted = false;
            lastSnapshot = snapshot;

            const superseded =
              pendingContextRequest !== null || get().localDirtyGeneration > dirtyGen;
            if (superseded) {
              set((state) => ({
                contextRevision: Math.max(state.contextRevision, snapshot.context_revision),
                syncedGeneration: Math.max(state.syncedGeneration, dirtyGen),
                syncingContext: true,
              }));
              for (const pid of explicitRefreshPanes) {
                pendingExplicitRefreshPanes.add(pid);
              }
              for (const pid of cursorRefreshPanes) {
                pendingCursorRefreshPanes.add(pid);
              }
              continue;
            }

            const restoredFromForeignPanes: string[] = [];
            for (const pane of snapshot.panes) {
              pendingScopeChangePanes.delete(pane.pane_id);
              if (foreignWsScopePanes.delete(pane.pane_id)) {
                restoredFromForeignPanes.push(pane.pane_id);
              }
            }
            const fp = snapshotToFingerprint(snapshot);
            set((state) => {
              const nextIndicatorsByPane = { ...state.indicatorsByPane };
              let indicatorsChanged = false;
              const visible = useChartSettingsStore.getState().trendMagicTableVisible;
              for (const pane of snapshot.panes) {
                const existing = state.indicatorsByPane[pane.pane_id];
                if (existing !== undefined && existing.length > 0) {
                  const merged = mergeCapabilityOnlyIndicators({
                    existingIndicators: existing,
                    incomingIndicators: existing,
                    paneId: pane.pane_id,
                    scopeKey: buildPaneScopeKey(pane),
                    playbackMode: pane.playback_mode,
                    replayCursorTime: pane.replay_cursor_time,
                    mtfDemandGen: getPaneMtfDemandGen(pane.pane_id),
                    trendMagicTableVisible: visible,
                  });
                  if (merged.some((ind, idx) => ind !== existing[idx])) {
                    nextIndicatorsByPane[pane.pane_id] = merged;
                    indicatorsChanged = true;
                  }
                }
              }
              return {
                workspaceContext: snapshot,
                contextRevision: Math.max(state.contextRevision, snapshot.context_revision),
                syncedGeneration: Math.max(state.syncedGeneration, dirtyGen),
                lastSyncedFingerprint: fp,
                syncingContext: false,
                ...(indicatorsChanged ? { indicatorsByPane: nextIndicatorsByPane } : {}),
              };
            });
            const triggered = drainPendingHydrations();
            for (const pid of explicitRefreshPanes) {
              if (!triggered.has(pid)) {
                triggered.add(pid);
                void get().loadPaneIndicators(pid);
              }
            }
            for (const pid of restoredFromForeignPanes) {
              if (!triggered.has(pid)) {
                triggered.add(pid);
                void get().loadPaneIndicators(pid);
              }
            }
            for (const pid of cursorRefreshPanes) {
              if (!triggered.has(pid) && (get().indicatorsByPane[pid]?.length ?? 0) > 0) {
                triggered.add(pid);
                void get().loadPaneIndicators(pid);
              }
            }
          } catch (err: unknown) {
            if (
              controller.signal.aborted ||
              isAbortError(err) ||
              requestEpoch !== get().sessionEpoch
            ) {
              return null;
            }
            if (isAuthStatusError(err) && requestEpoch === get().sessionEpoch) {
              pendingContextRequest = null;
              pendingExplicitRefreshPanes.clear();
              pendingCursorRefreshPanes.clear();
              lastContextSyncFailed = true;
              failedContextRequest = null;
              set({ syncingContext: false });
              handlePossibleAuthError(err, requestEpoch);
              return null;
            }
            const pendingStartupKey =
              pendingContextRequest !== null && activeHydrationLayoutId !== null
                ? `${requestEpoch}|${pendingContextRequest.workspace_id ?? get().workspaceId}|${activeHydrationLayoutId}|${contextFingerprint(pendingContextRequest)}`
                : null;
            const hasQueuedFollowup =
              pendingContextRequest !== null &&
              (dispatchedStartupKey === null
                ? contextFingerprint(pendingContextRequest) !== contextFingerprint(canonical)
                : pendingStartupKey !== dispatchedStartupKey);
            if (hasQueuedFollowup) {
              if (dispatchedLayoutId === activeHydrationLayoutId) {
                for (const pid of explicitRefreshPanes) {
                  pendingExplicitRefreshPanes.add(pid);
                }
                for (const pid of cursorRefreshPanes) {
                  pendingCursorRefreshPanes.add(pid);
                }
              }
              continue;
            }
            if (pendingContextRequest !== null) {
              pendingContextRequest = null;
            }
            const errMessage =
              err instanceof Error ? err.message : "Failed to sync agent chart context";
            lastContextSyncFailed = true;
            failedContextRequest = {
              request: canonical,
              dirtyGen,
              explicitRefreshPanes: [...explicitRefreshPanes],
              cursorRefreshPanes: [...cursorRefreshPanes],
            };
            set({
              syncingContext: false,
              error: errMessage,
            });
            if (
              dispatchedStartupKey !== null &&
              dispatchedLayoutId === activeHydrationLayoutId
            ) {
              const budgetKey = dispatchedStartupKey;
              if (contextStartupBudgetKey !== budgetKey) {
                contextStartupBudgetKey = budgetKey;
                contextStartupAttempts = 1;
                contextStartupExhausted = false;
              } else {
                contextStartupAttempts += 1;
              }
              if (contextStartupAttempts < MAX_HYDRATION_ATTEMPTS) {
                const delayMs = HYDRATION_RETRY_DELAYS_MS[contextStartupAttempts - 1] ?? 3000;
                cancelContextStartupRetry();
                contextStartupRetryCancel = scheduleRetry(() => {
                  contextStartupRetryCancel = null;
                  if (
                    requestEpoch === get().sessionEpoch &&
                    contextStartupBudgetKey === budgetKey &&
                    !contextStartupExhausted &&
                    failedContextRequest !== null &&
                    pendingContextRequest === null &&
                    inFlightContextPromise === null
                  ) {
                    pendingContextRequest = failedContextRequest.request;
                    pendingContextDirtyGeneration = failedContextRequest.dirtyGen;
                    for (const pid of failedContextRequest.explicitRefreshPanes) {
                      pendingExplicitRefreshPanes.add(pid);
                    }
                    for (const pid of failedContextRequest.cursorRefreshPanes) {
                      pendingCursorRefreshPanes.add(pid);
                    }
                    failedContextRequest = null;
                    lastContextSyncFailed = false;
                    void drainContextSyncQueue();
                  }
                }, delayMs);
              } else {
                cancelContextStartupRetry();
                contextStartupExhausted = true;
                markUnhydratedPanesContextFailed(errMessage);
              }
            }
            return null;
          } finally {
            inFlightContextStartupKey = null;
            inFlightContextIdentityKey = null;
            inFlightContextDirtyGen = 0;
            if (inFlightContextController === controller) {
              inFlightContextController = null;
            }
          }
        }
        if (requestEpoch === get().sessionEpoch && get().syncingContext) {
          set({ syncingContext: false });
        }
        return lastSnapshot;
      } finally {
        inFlightContextController = null;
        if (inFlightContextPromise === runPromise) {
          inFlightContextPromise = null;
        }
      }
    })();

    inFlightContextPromise = runPromise;
    return runPromise;
  };

  const ensureContextSyncedForAction = async (requestEpoch: number): Promise<boolean> => {
    for (let attempt = 0; attempt < 10; attempt += 1) {
      if (requestEpoch !== get().sessionEpoch) {
        return false;
      }
      const state = get();
      if (
        pendingContextRequest === null &&
        inFlightContextPromise === null &&
        !lastContextSyncFailed &&
        state.localDirtyGeneration <= state.syncedGeneration
      ) {
        return true;
      }
      if (pendingContextRequest === null && failedContextRequest !== null) {
        pendingContextRequest = failedContextRequest.request;
        pendingContextDirtyGeneration = failedContextRequest.dirtyGen;
        for (const pid of failedContextRequest.explicitRefreshPanes) {
          pendingExplicitRefreshPanes.add(pid);
        }
        for (const pid of failedContextRequest.cursorRefreshPanes) {
          pendingCursorRefreshPanes.add(pid);
        }
        failedContextRequest = null;
      }
      const snap = await get().flushContextSync();
      if (
        snap === null ||
        lastContextSyncFailed ||
        requestEpoch !== get().sessionEpoch
      ) {
        return false;
      }
    }
    const finalState = get();
    return (
      requestEpoch === finalState.sessionEpoch &&
      pendingContextRequest === null &&
      inFlightContextPromise === null &&
      !lastContextSyncFailed &&
      finalState.localDirtyGeneration <= finalState.syncedGeneration
    );
  };

  return {
    isOpen: false,
    workspaceId: "default",
    workspaceContext: null,
    contextRevision: 0,
    localDirtyGeneration: 0,
    syncedGeneration: 0,
    lastSyncedFingerprint: null,
    visibleRangesByPane: {},

    tier: "rule_spec",
    selectedPreset: "fvg",
    ruleSpecText: formatRuleSpecJson(AGENT_RULE_PRESETS.fvg),
    customCode: DEFAULT_CUSTOM_INDICATOR_CODE,
    customParamsText: "{}",
    customName: "Custom Indicator",
    confirmationTiming: "on_bar_close",
    repaintAllowed: false,

    validationResult: null,
    validatedDraftFingerprint: null,
    previewResult: null,
    previewDraftFingerprint: null,
    indicatorsByPane: {},
    indicatorScopeByPane: {},
    dismissedDefaultIndicatorsByPane: {},
    replayCutoffUtcByPane: {},
    hydrationByPane: {},
    hydrationGenByPane: {},

    mcpTools: [],
    mcpToolsLoaded: false,
    mcpToolsLoading: false,

    showLines: true,
    showBoxes: true,
    showMarkers: true,
    showPreview: true,
    showClosedBt7h: false,

    syncingContext: false,
    validating: false,
    previewing: false,
    applying: false,
    removingId: null,
    capturing: false,
    undoingObjects: false,
    lastCapture: null,
    error: null,
    notice: null,

    sessionEpoch: 0,
    authErrorHandler: null,
    liveFeedState: null,
    wsConnectionState: null,
    hubConnected: null,
    globalRecoveryActive: null,
    activeHealthBootId: null,
    lastHealthStatusSeq: 0,
    hasAuthoritativeContractsSnapshot: false,
    awaitingCompleteHealthSnapshot: false,
    contractHealthByKey: {},
    tableCapacityStaleByPane: {},
    tableQualityStatusByPane: {},

    setAuthErrorHandler: (handler) => {
      set({ authErrorHandler: handler });
    },

    setWsConnectionState: (wsState) => {
      const cur = get();
      const prev = cur.wsConnectionState;
      if (prev === wsState) {
        return;
      }
      if (wsState !== "connected" && wsState !== null) {
        const shouldAwaitOnReconnect = prev === "connected" || cur.activeHealthBootId !== null;
        set({
          wsConnectionState: wsState,
          ...(shouldAwaitOnReconnect ? { awaitingCompleteHealthSnapshot: true } : {}),
        });
        abortBlockedPaneFormingWork(get());
      } else {
        set({ wsConnectionState: wsState });
      }
    },

    getEffectiveContractHealth: (contractId, liveMode) => {
      return computeEffectiveContractHealth(get(), contractId, liveMode);
    },

    applyHealthSnapshot: (snapshot, source) => {
      const rawBootId =
        typeof snapshot.boot_id === "string" && snapshot.boot_id.trim().length > 0
          ? snapshot.boot_id.trim()
          : null;
      const rawSeq =
        typeof snapshot.status_seq === "number" &&
        Number.isFinite(snapshot.status_seq) &&
        snapshot.status_seq >= 0
          ? Math.floor(snapshot.status_seq)
          : null;
      const hasBooleanFlags =
        typeof snapshot.hub_connected === "boolean" &&
        typeof snapshot.global_recovery_active === "boolean";
      const hasContractsMap =
        snapshot.contracts !== undefined &&
        snapshot.contracts !== null &&
        typeof snapshot.contracts === "object" &&
        !Array.isArray(snapshot.contracts);
      const hasFeedState =
        typeof snapshot.feed_state === "string" && snapshot.feed_state.trim().length > 0;
      const isComplete =
        rawBootId !== null &&
        rawSeq !== null &&
        hasBooleanFlags &&
        hasContractsMap &&
        hasFeedState;
      const cur = get();

      if (
        rawBootId !== null ||
        rawSeq !== null ||
        cur.activeHealthBootId !== null ||
        cur.awaitingCompleteHealthSnapshot
      ) {
        if (!isComplete) {
          return false;
        }
        if (cur.awaitingCompleteHealthSnapshot && source !== "ws") {
          return false;
        }
      } else {
        if (typeof snapshot.feed_state !== "string" || !snapshot.feed_state.trim()) {
          return false;
        }
        set({ liveFeedState: snapshot.feed_state.trim() });
        abortBlockedPaneFormingWork(get());
        return true;
      }

      let nextBootId = cur.activeHealthBootId;
      let nextSeq = cur.lastHealthStatusSeq;
      let didResetBootRevisions = false;

      if (nextBootId !== null && rawBootId !== nextBootId) {
        if (
          source === "rest" &&
          (retiredHealthBootIds.has(rawBootId) ||
            activeHealthBootIdSource === "ws" ||
            cur.wsConnectionState === "connected")
        ) {
          return false;
        }
        retiredHealthBootIds.add(nextBootId);
        seenRetiredBootIds.add(nextBootId);
        if (activeTableServerBootId !== rawBootId) {
          lastAppliedTableTokenByPane.clear();
          paneLastAppliedTableDispatchSeq.clear();
          indicatorRevisionByPane.clear();
          activeTableServerBootId = rawBootId;
          didResetBootRevisions = true;
        }
        nextBootId = rawBootId;
        activeHealthBootIdSource = source;
        nextSeq = rawSeq;
      } else if (nextBootId === null) {
        if (source === "rest" && retiredHealthBootIds.has(rawBootId)) {
          return false;
        }
        if (activeTableServerBootId !== null && activeTableServerBootId !== rawBootId) {
          lastAppliedTableTokenByPane.clear();
          paneLastAppliedTableDispatchSeq.clear();
          indicatorRevisionByPane.clear();
          activeTableServerBootId = rawBootId;
          didResetBootRevisions = true;
        } else if (activeTableServerBootId === null) {
          activeTableServerBootId = rawBootId;
        }
        nextBootId = rawBootId;
        activeHealthBootIdSource = source;
        nextSeq = rawSeq;
      } else {
        if (source === "rest" && rawSeq <= nextSeq) {
          return false;
        }
        if (source === "ws" && rawSeq < nextSeq) {
          return false;
        }
        nextSeq = rawSeq;
        if (source === "ws") {
          activeHealthBootIdSource = "ws";
        }
      }

      const rebuilt: Record<string, string> = {};
      for (const [k, entry] of Object.entries(
        snapshot.contracts as Record<
          string,
          { contract_id?: string; live_mode?: boolean; state: string }
        >,
      )) {
        if (!entry || typeof entry !== "object") {
          continue;
        }
        const cid = (entry.contract_id || k).trim().toUpperCase();
        if (!cid) {
          continue;
        }
        const liveFlag = entry.live_mode ? "1" : "0";
        rebuilt[`${cid}|${liveFlag}`] = entry.state;
      }
      const nextLiveFeedState =
        typeof snapshot.feed_state === "string" && snapshot.feed_state.trim()
          ? snapshot.feed_state.trim()
          : cur.liveFeedState;

      set({
        activeHealthBootId: nextBootId,
        lastHealthStatusSeq: nextSeq,
        hubConnected: snapshot.hub_connected as boolean,
        globalRecoveryActive: snapshot.global_recovery_active as boolean,
        hasAuthoritativeContractsSnapshot: true,
        awaitingCompleteHealthSnapshot: false,
        contractHealthByKey: rebuilt,
        liveFeedState: nextLiveFeedState,
        ...(didResetBootRevisions ? { contextRevision: 0 } : {}),
      });
      abortBlockedPaneFormingWork(get());
      return true;
    },

    setLiveFeedState: (feedState) => {
      const normalized = typeof feedState === "string" && feedState.trim() ? feedState.trim() : null;
      const prevFeedState = get().liveFeedState;
      if (prevFeedState === normalized) {
        return;
      }
      set({ liveFeedState: normalized });
      if (normalized !== "LIVE" && (prevFeedState === "LIVE" || normalized !== null)) {
        const curState = get();
        const candidatePaneIds = new Set<string>([
          ...paneFormingFlushTimer.keys(),
          ...paneMtfTableControllers.keys(),
          ...paneIndicatorsControllers.keys(),
        ]);
        for (const paneId of candidatePaneIds) {
          const meta = resolvePaneMtfContext(paneId, curState);
          if (meta.playbackMode === "replay" || meta.replayCursorTime !== null) {
            continue;
          }
          if (normalized !== null && !isPaneLiveFeedBlockedForForming(paneId, curState)) {
            continue;
          }
          clearPaneFormingFlushTimer(paneId);
          paneMtfTableControllers.get(paneId)?.abort();
          if (paneIndicatorsTriggerByPane.get(paneId) === "forming") {
            paneIndicatorsControllers.get(paneId)?.abort();
          }
        }
      }
    },

    setContractHealthState: (contractId, liveMode, healthState) => {
      const cid = contractId.trim().toUpperCase();
      if (!cid) {
        return;
      }
      const key = `${cid}|${liveMode ? "1" : "0"}`;
      const normalized =
        typeof healthState === "string" && healthState.trim() ? healthState.trim() : null;
      set((state) => {
        const prev = state.contractHealthByKey[key] ?? null;
        if (prev === normalized) {
          return state;
        }
        const next = { ...state.contractHealthByKey };
        if (normalized === null) {
          delete next[key];
        } else {
          next[key] = normalized;
        }
        return { contractHealthByKey: next };
      });
      if (normalized !== "LIVE" && normalized !== null) {
        const curState = get();
        const candidatePaneIds = new Set<string>([
          ...paneFormingFlushTimer.keys(),
          ...paneMtfTableControllers.keys(),
          ...paneIndicatorsControllers.keys(),
        ]);
        for (const paneId of candidatePaneIds) {
          if (!isPaneLiveFeedBlockedForForming(paneId, curState)) {
            continue;
          }
          clearPaneFormingFlushTimer(paneId);
          paneMtfTableControllers.get(paneId)?.abort();
          if (paneIndicatorsTriggerByPane.get(paneId) === "forming") {
            paneIndicatorsControllers.get(paneId)?.abort();
          }
        }
      }
    },

    togglePanel: () => {
      set((state) => ({ isOpen: !state.isOpen, error: null }));
    },

    setOpen: (open) => {
      set({ isOpen: open, error: null });
    },

    setTier: (tier) => {
      if (get().tier === tier) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ tier });
    },

    selectPreset: (preset) => {
      const baseSpec = AGENT_RULE_PRESETS[preset];
      const spec: AgentRuleSpec =
        preset === "bt7h" && baseSpec.detection_rule.kind === "bt7h"
          ? {
              ...baseSpec,
              detection_rule: {
                ...baseSpec.detection_rule,
                show_closed: get().showClosedBt7h,
              },
            }
          : baseSpec;
      invalidateDraftWorkflow(true);
      set({
        tier: "rule_spec",
        selectedPreset: preset,
        ruleSpecText: formatRuleSpecJson(spec),
        confirmationTiming: spec.confirmation_timing,
        repaintAllowed: spec.repaint_allowed,
      });
    },

    setRuleSpecText: (text) => {
      if (get().ruleSpecText === text) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ ruleSpecText: text });
    },

    setCustomCode: (code) => {
      if (get().customCode === code) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ customCode: code });
    },

    setCustomParamsText: (text) => {
      if (get().customParamsText === text) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ customParamsText: text });
    },

    setCustomName: (name) => {
      if (get().customName === name) {
        return;
      }
      invalidateDraftWorkflow(false);
      set({ customName: name });
    },

    setConfirmationTiming: (timing) => {
      if (get().confirmationTiming === timing) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ confirmationTiming: timing });
    },

    setRepaintAllowed: (allowed) => {
      if (get().repaintAllowed === allowed) {
        return;
      }
      invalidateDraftWorkflow(true);
      set({ repaintAllowed: allowed });
    },

    toggleOverlayFlag: (flag) => {
      set((state) => ({ [flag]: !state[flag] }));
    },

    toggleShowClosedBt7h: async () => {
      const requestEpoch = get().sessionEpoch;
      const next = !get().showClosedBt7h;
      let isDraftBt7h = false;
      let nextRuleSpecText: string | null = null;
      if (get().tier === "rule_spec") {
        try {
          const parsed: unknown = JSON.parse(get().ruleSpecText);
          if (
            typeof parsed === "object" &&
            parsed !== null &&
            !Array.isArray(parsed) &&
            typeof (parsed as { detection_rule?: unknown }).detection_rule === "object" &&
            (parsed as { detection_rule?: unknown }).detection_rule !== null &&
            !Array.isArray((parsed as { detection_rule?: unknown }).detection_rule)
          ) {
            const parsedRecord = parsed as Record<string, unknown>;
            const rule = parsedRecord.detection_rule as Record<string, unknown>;
            if (rule.kind === "bt7h") {
              isDraftBt7h = true;
              nextRuleSpecText = formatRuleSpecJson({
                ...parsedRecord,
                detection_rule: {
                  ...rule,
                  show_closed: next,
                },
              } as AgentRuleSpec);
            }
          }
        } catch {
          // Ignore malformed draft JSON while toggling Closed BT7H overlay visibility.
        }
      }

      set((state) => ({
        showClosedBt7h: next,
        ...(nextRuleSpecText !== null && nextRuleSpecText !== state.ruleSpecText
          ? { ruleSpecText: nextRuleSpecText }
          : {}),
      }));

      const indicatorsByPane = get().indicatorsByPane;
      const targetPanes = Object.entries(indicatorsByPane)
        .filter(([, inds]) => inds.some(mayNeedBt7hClosedReload))
        .map(([pid]) => pid);
      await Promise.all(
        targetPanes.map((pid) => get().loadPaneIndicators(pid, { forceReload: true })),
      );

      if (requestEpoch !== get().sessionEpoch || get().showClosedBt7h !== next) {
        return;
      }
      const currentPreview = get().previewResult;
      if (currentPreview !== null && isDraftBt7h) {
        const wsPane = get().workspaceContext?.panes.find(
          (p) => p.pane_id === currentPreview.pane_id,
        );
        let previewTarget: AgentTargetPaneInfo | null = null;
        if (wsPane !== undefined) {
          previewTarget = {
            paneId: wsPane.pane_id,
            rootSymbol: wsPane.root_symbol,
            contractId: wsPane.contract_id,
            timeframe: wsPane.timeframe,
            liveMode: wsPane.live_mode,
            playbackMode: wsPane.playback_mode,
            replayCursorTime: wsPane.replay_cursor_time,
          };
        } else if (
          lastPreviewTargetPane !== null &&
          lastPreviewTargetPane.paneId === currentPreview.pane_id
        ) {
          previewTarget = { ...lastPreviewTargetPane };
        } else {
          const tracked = paneTrackMeta.get(currentPreview.pane_id);
          const trackedLive = tracked?.scopeKey.endsWith("|1") ?? false;
          previewTarget = {
            paneId: currentPreview.pane_id,
            rootSymbol: currentPreview.root_symbol,
            contractId: currentPreview.contract_id,
            timeframe: currentPreview.timeframe,
            liveMode: trackedLive,
            playbackMode:
              tracked?.playbackMode ??
              (currentPreview.replay_cursor_time !== null ? "replay" : "live"),
            replayCursorTime: tracked?.replayCursorTime ?? currentPreview.replay_cursor_time,
          };
        }

        if (previewTarget.contractId) {
          const valid = await get().validateDraft();
          if (
            requestEpoch !== get().sessionEpoch ||
            get().showClosedBt7h !== next ||
            get().previewResult === null
          ) {
            return;
          }
          if (valid !== null && valid.valid) {
            await get().runPreview(previewTarget);
          }
        }
      }
    },

    clearMessages: () => {
      set({ error: null, notice: null });
    },

    clearPreview: () => {
      activePreviewOp += 1;
      previewController?.abort();
      previewController = null;
      previewTargetPaneId = null;
      lastPreviewTargetPane = null;
      set({ previewResult: null, previewDraftFingerprint: null, previewing: false });
    },

    reportPaneVisibleTimeRange: (paneId, range) => {
      const norm = normalizeAgentVisibleTimeRange(range);
      set((state) => {
        const existing = state.visibleRangesByPane[paneId];
        if (norm === null) {
          if (existing === undefined) {
            return state;
          }
          const next = { ...state.visibleRangesByPane };
          delete next[paneId];
          return { visibleRangesByPane: next };
        }
        if (existing !== undefined && existing.from === norm.from && existing.to === norm.to) {
          return state;
        }
        return {
          visibleRangesByPane: {
            ...state.visibleRangesByPane,
            [paneId]: norm,
          },
        };
      });
    },

    scheduleContextSync: (request, options) => {
      const canonical = canonicalizeAgentContextRequest(request);
      const eagerLayoutId = prepareEagerHydration(canonical, options);
      const {
        clearedPanes,
        timeframeChangedPanes,
        cursorChangedPanes,
        customPreviewInvalidatedPanes,
      } = applyPaneTrackingUpdates(canonical.panes ?? [], {
        source: "local",
        markPendingScopeChange: true,
      });
      if (
        clearedPanes.length > 0 ||
        timeframeChangedPanes.length > 0 ||
        cursorChangedPanes.length > 0 ||
        customPreviewInvalidatedPanes.length > 0
      ) {
        set((state) => {
          const nextIndicators = { ...state.indicatorsByPane };
          const nextIndicatorScopes = { ...state.indicatorScopeByPane };
          for (const pid of clearedPanes) {
            delete nextIndicators[pid];
            delete nextIndicatorScopes[pid];
          }
          const visible = useChartSettingsStore.getState().trendMagicTableVisible;
          for (const pid of [...timeframeChangedPanes, ...cursorChangedPanes]) {
            const existing = nextIndicators[pid];
            if (existing !== undefined && existing.length > 0) {
              const meta = resolvePaneMtfContext(pid, state);
              nextIndicators[pid] = mergeCapabilityOnlyIndicators({
                existingIndicators: existing,
                incomingIndicators: existing,
                paneId: pid,
                scopeKey: meta.scopeKey,
                playbackMode: meta.playbackMode,
                replayCursorTime: meta.replayCursorTime,
                mtfDemandGen: getPaneMtfDemandGen(pid),
                trendMagicTableVisible: visible,
              });
            }
          }
          const shouldClearPreview =
            state.previewResult !== null &&
            (clearedPanes.includes(state.previewResult.pane_id) ||
              timeframeChangedPanes.includes(state.previewResult.pane_id) ||
              customPreviewInvalidatedPanes.includes(state.previewResult.pane_id));
          return {
            indicatorsByPane: nextIndicators,
            indicatorScopeByPane: nextIndicatorScopes,
            previewResult: shouldClearPreview ? null : state.previewResult,
            previewDraftFingerprint: shouldClearPreview ? null : state.previewDraftFingerprint,
          };
        });
      }

      for (const pid of options?.refreshPaneIds ?? []) {
        pendingExplicitRefreshPanes.add(pid);
      }
      for (const pid of cursorChangedPanes) {
        pendingCursorRefreshPanes.add(pid);
      }
      for (const pid of timeframeChangedPanes) {
        if ((get().indicatorsByPane[pid]?.length ?? 0) > 0) {
          pendingCursorRefreshPanes.add(pid);
        }
      }

      const hasForeignPane = (canonical.panes ?? []).some((pane) =>
        foreignWsScopePanes.has(pane.pane_id),
      );
      const fp = contextFingerprint(canonical);
      if (
        !hasForeignPane &&
        fp === get().lastSyncedFingerprint &&
        inFlightContextController === null &&
        inFlightContextPromise === null
      ) {
        clearContextSyncTimer();
        pendingContextRequest = null;
        failedContextRequest = null;
        lastContextSyncFailed = false;
        cancelContextStartupRetry();
        contextStartupBudgetKey = "";
        contextStartupAttempts = 0;
        contextStartupExhausted = false;
        for (const pane of canonical.panes ?? []) {
          pendingScopeChangePanes.delete(pane.pane_id);
        }
        set((state) => ({
          syncedGeneration: Math.max(state.syncedGeneration, state.localDirtyGeneration),
        }));
        const triggered = drainPendingHydrations();
        for (const pid of pendingExplicitRefreshPanes) {
          if (!triggered.has(pid)) {
            triggered.add(pid);
            void get().loadPaneIndicators(pid);
          }
        }
        for (const pid of pendingCursorRefreshPanes) {
          if (!triggered.has(pid) && (get().indicatorsByPane[pid]?.length ?? 0) > 0) {
            triggered.add(pid);
            void get().loadPaneIndicators(pid);
          }
        }
        pendingExplicitRefreshPanes.clear();
        pendingCursorRefreshPanes.clear();
        return;
      }

      const currentEpoch = get().sessionEpoch;
      const currentWsId = canonical.workspace_id ?? get().workspaceId;
      const identityKey =
        eagerLayoutId !== null
          ? `${currentEpoch}|${currentWsId}|${eagerLayoutId}|${fp}`
          : `${currentEpoch}|${currentWsId}||${fp}`;
      if (inFlightContextPromise !== null && inFlightContextIdentityKey === identityKey) {
        clearContextSyncTimer();
        pendingContextRequest = null;
        pendingContextDirtyGeneration = inFlightContextDirtyGen;
        failedContextRequest = null;
        lastContextSyncFailed = false;
        if (get().localDirtyGeneration !== inFlightContextDirtyGen) {
          set({ localDirtyGeneration: inFlightContextDirtyGen });
        }
        return;
      }

      if (eagerLayoutId !== null) {
        const startupKey = identityKey;
        if (
          inFlightContextPromise !== null &&
          inFlightContextStartupKey === startupKey
        ) {
          return;
        }
        if (
          contextStartupBudgetKey === startupKey &&
          (contextStartupExhausted || contextStartupRetryCancel !== null) &&
          pendingContextRequest === null &&
          inFlightContextPromise === null
        ) {
          return;
        }
        if (contextStartupBudgetKey !== startupKey) {
          cancelContextStartupRetry();
          contextStartupBudgetKey = startupKey;
          contextStartupAttempts = 0;
          contextStartupExhausted = false;
        }
      }

      failedContextRequest = null;
      lastContextSyncFailed = false;
      const nextDirtyGen = get().localDirtyGeneration + 1;
      set({ localDirtyGeneration: nextDirtyGen });
      pendingContextRequest = canonical;
      pendingContextDirtyGeneration = nextDirtyGen;

      clearContextSyncTimer();
      contextSyncTimerId = window.setTimeout(() => {
        contextSyncTimerId = null;
        void get().flushContextSync();
      }, AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
    },

    flushContextSync: async () => {
      clearContextSyncTimer();
      if (inFlightContextPromise !== null) {
        return inFlightContextPromise;
      }
      if (pendingContextRequest === null) {
        return lastContextSyncFailed ? null : get().workspaceContext;
      }
      return drainContextSyncQueue();
    },

    syncContextNow: async (request, options) => {
      clearContextSyncTimer();
      cancelContextStartupRetry();
      contextStartupBudgetKey = "";
      contextStartupAttempts = 0;
      contextStartupExhausted = false;
      const canonical = canonicalizeAgentContextRequest(request);
      prepareEagerHydration(canonical, options);
      const {
        clearedPanes,
        timeframeChangedPanes,
        cursorChangedPanes,
        customPreviewInvalidatedPanes,
      } = applyPaneTrackingUpdates(canonical.panes ?? [], {
        source: "local",
        markPendingScopeChange: true,
      });
      if (
        clearedPanes.length > 0 ||
        timeframeChangedPanes.length > 0 ||
        cursorChangedPanes.length > 0 ||
        customPreviewInvalidatedPanes.length > 0
      ) {
        set((state) => {
          const nextIndicators = { ...state.indicatorsByPane };
          const nextIndicatorScopes = { ...state.indicatorScopeByPane };
          for (const pid of clearedPanes) {
            delete nextIndicators[pid];
            delete nextIndicatorScopes[pid];
          }
          const visible = useChartSettingsStore.getState().trendMagicTableVisible;
          for (const pid of [...timeframeChangedPanes, ...cursorChangedPanes]) {
            const existing = nextIndicators[pid];
            if (existing !== undefined && existing.length > 0) {
              const meta = resolvePaneMtfContext(pid, state);
              nextIndicators[pid] = mergeCapabilityOnlyIndicators({
                existingIndicators: existing,
                incomingIndicators: existing,
                paneId: pid,
                scopeKey: meta.scopeKey,
                playbackMode: meta.playbackMode,
                replayCursorTime: meta.replayCursorTime,
                mtfDemandGen: getPaneMtfDemandGen(pid),
                trendMagicTableVisible: visible,
              });
            }
          }
          const shouldClearPreview =
            state.previewResult !== null &&
            (clearedPanes.includes(state.previewResult.pane_id) ||
              timeframeChangedPanes.includes(state.previewResult.pane_id) ||
              customPreviewInvalidatedPanes.includes(state.previewResult.pane_id));
          return {
            indicatorsByPane: nextIndicators,
            indicatorScopeByPane: nextIndicatorScopes,
            previewResult: shouldClearPreview ? null : state.previewResult,
            previewDraftFingerprint: shouldClearPreview ? null : state.previewDraftFingerprint,
          };
        });
      }
      for (const pid of options?.refreshPaneIds ?? []) {
        pendingExplicitRefreshPanes.add(pid);
      }
      for (const pid of cursorChangedPanes) {
        pendingCursorRefreshPanes.add(pid);
      }
      for (const pid of timeframeChangedPanes) {
        if ((get().indicatorsByPane[pid]?.length ?? 0) > 0) {
          pendingCursorRefreshPanes.add(pid);
        }
      }
      failedContextRequest = null;
      lastContextSyncFailed = false;

      const nextDirtyGen = get().localDirtyGeneration + 1;
      set({ localDirtyGeneration: nextDirtyGen });
      pendingContextRequest = canonical;
      pendingContextDirtyGeneration = nextDirtyGen;
      return get().flushContextSync();
    },

    loadContextDetail: async (paneId) => {
      const requestEpoch = get().sessionEpoch;
      const capturedPaneGen = paneId !== undefined ? (paneScopeGen.get(paneId) ?? 0) : null;
      contextDetailController?.abort();
      const controller = new AbortController();
      contextDetailController = controller;
      try {
        const detail = await fetchAgentContext(
          {
            workspace_id: get().workspaceId,
            ...(paneId !== undefined ? { pane_id: paneId } : {}),
          },
          controller.signal,
        );
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return;
        }
        const targetPid = detail.target_pane.pane_id;
        if (
          paneId !== undefined &&
          capturedPaneGen !== null &&
          (paneScopeGen.get(targetPid) ?? 0) !== capturedPaneGen
        ) {
          return;
        }
        if (pendingScopeChangePanes.has(targetPid) || foreignWsScopePanes.has(targetPid)) {
          return;
        }
        const detailScopeKey = buildPaneScopeKey(detail.target_pane);
        const detailBindingKey = buildIndicatorBindingScopeKey(detail.target_pane);
        const localDetailScopeKey = localRenderedPaneMeta.get(targetPid)?.scopeKey;
        if (localDetailScopeKey !== undefined && localDetailScopeKey !== detailScopeKey) {
          return;
        }
        const fp = snapshotToFingerprint(detail);
        const normalizedIndicators = normalizeServerIndicators(
          targetPid,
          detail.active_indicators,
          detail.context_revision,
        );
        let shouldReloadBt7hClosed = false;
        set((state) => {
          const prevIndRev = indicatorRevisionByPane.get(targetPid) ?? 0;
          const canUpdateContext = detail.context_revision >= state.contextRevision;
          const canUpdateIndicators = detail.context_revision >= prevIndRev;
          if (canUpdateIndicators) {
            indicatorRevisionByPane.set(targetPid, detail.context_revision);
          }
          const mergedWithBt7h = canUpdateIndicators
            ? preserveClosedBt7hBoxesIfEnabled(
                state.showClosedBt7h,
                state.indicatorsByPane[targetPid],
                normalizedIndicators,
              )
            : undefined;
          const mergedIndicators =
            mergedWithBt7h !== undefined
              ? mergeCapabilityOnlyIndicators({
                  existingIndicators: state.indicatorsByPane[targetPid],
                  incomingIndicators: mergedWithBt7h,
                  paneId: targetPid,
                  scopeKey: detailScopeKey,
                  playbackMode: detail.target_pane.playback_mode,
                  replayCursorTime: detail.target_pane.replay_cursor_time,
                  mtfDemandGen: getPaneMtfDemandGen(targetPid),
                  trendMagicTableVisible: useChartSettingsStore.getState().trendMagicTableVisible,
                })
              : undefined;
          shouldReloadBt7hClosed =
            canUpdateIndicators &&
            state.showClosedBt7h &&
            normalizedIndicators.some(mayNeedBt7hClosedReload);
          return {
            ...(canUpdateContext
              ? {
                  workspaceContext: detail,
                  contextRevision: detail.context_revision,
                  lastSyncedFingerprint: fp,
                }
              : {}),
            ...(canUpdateIndicators && mergedIndicators !== undefined
              ? {
                  indicatorsByPane: {
                    ...state.indicatorsByPane,
                    [targetPid]: mergedIndicators,
                  },
                  indicatorScopeByPane: {
                    ...state.indicatorScopeByPane,
                    [targetPid]: detailBindingKey,
                  },
                }
              : {}),
          };
        });
        if (shouldReloadBt7hClosed) {
          void get().loadPaneIndicators(targetPid, { forceReload: true });
        }
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          requestEpoch !== get().sessionEpoch ||
          isAbortError(err)
        ) {
          return;
        }
        if (handlePossibleAuthError(err, requestEpoch)) {
          return;
        }
        set({
          error: err instanceof Error ? err.message : "Failed to load agent context",
        });
      } finally {
        if (contextDetailController === controller) {
          contextDetailController = null;
        }
      }
    },

    applyWsContextUpdate: (msg) => {
      const state = get();
      if (msg.workspace_id !== state.workspaceId) {
        return;
      }
      if (msg.context_revision < state.contextRevision) {
        return;
      }
      const hasPendingLocalDirty =
        pendingContextRequest !== null || state.localDirtyGeneration > state.syncedGeneration;
      if (hasPendingLocalDirty) {
        return;
      }

      const snapshot: AgentWorkspaceSnapshot = {
        workspace_id: msg.workspace_id,
        context_revision: msg.context_revision,
        active_pane_id: msg.active_pane_id,
        active_pane: msg.active_pane,
        panes: msg.panes,
        updated_at_utc: msg.updated_at_utc,
      };
      const { clearedPanes, timeframeChangedPanes, cursorChangedPanes, customPreviewInvalidatedPanes } =
        applyPaneTrackingUpdates(msg.panes, {
          source: "ws",
        });
      const fp = snapshotToFingerprint(snapshot);

      set((prev) => {
        const nextIndicators = { ...prev.indicatorsByPane };
        const nextIndicatorScopes = { ...prev.indicatorScopeByPane };
        for (const pid of clearedPanes) {
          delete nextIndicators[pid];
          delete nextIndicatorScopes[pid];
        }
        const visible = useChartSettingsStore.getState().trendMagicTableVisible;
        for (const pid of [...timeframeChangedPanes, ...cursorChangedPanes]) {
          const existing = nextIndicators[pid];
          if (existing !== undefined && existing.length > 0) {
            const meta = resolvePaneMtfContext(pid, prev);
            nextIndicators[pid] = mergeCapabilityOnlyIndicators({
              existingIndicators: existing,
              incomingIndicators: existing,
              paneId: pid,
              scopeKey: meta.scopeKey,
              playbackMode: meta.playbackMode,
              replayCursorTime: meta.replayCursorTime,
              mtfDemandGen: getPaneMtfDemandGen(pid),
              trendMagicTableVisible: visible,
            });
          }
        }
        const shouldClearPreview =
          prev.previewResult !== null &&
          (clearedPanes.includes(prev.previewResult.pane_id) ||
            timeframeChangedPanes.includes(prev.previewResult.pane_id) ||
            customPreviewInvalidatedPanes.includes(prev.previewResult.pane_id));
        return {
          workspaceContext: snapshot,
          contextRevision: Math.max(prev.contextRevision, msg.context_revision),
          lastSyncedFingerprint: fp,
          indicatorsByPane: nextIndicators,
          indicatorScopeByPane: nextIndicatorScopes,
          previewResult: shouldClearPreview ? null : prev.previewResult,
          previewDraftFingerprint: shouldClearPreview ? null : prev.previewDraftFingerprint,
        };
      });

      const layoutState = useLayoutStore.getState();
      if (layoutState.activeLayout !== null && layoutState.activePaneId !== msg.active_pane_id) {
        layoutState.selectPane(msg.active_pane_id);
      }
      if (needsPostSyncHydration.size > 0) {
        drainPendingHydrations();
      }
    },

    applyWsIndicatorsUpdate: (msg) => {
      const state = get();
      if (msg.workspace_id !== state.workspaceId) {
        return;
      }
      if (pendingScopeChangePanes.has(msg.pane_id) || foreignWsScopePanes.has(msg.pane_id)) {
        return;
      }
      const prevPaneRev = indicatorRevisionByPane.get(msg.pane_id) ?? 0;
      if (msg.context_revision < prevPaneRev || msg.context_revision < state.contextRevision) {
        return;
      }
      const scopeToStore =
        localRenderedPaneMeta.get(msg.pane_id)?.bindingScopeKey ??
        paneTrackMeta.get(msg.pane_id)?.bindingScopeKey;
      const normalizedIndicators = normalizeServerIndicators(
        msg.pane_id,
        msg.indicators,
        msg.context_revision,
      );
      indicatorRevisionByPane.set(msg.pane_id, msg.context_revision);
      let shouldReloadBt7hClosed = false;
      let shouldReloadMtfTable = false;
      set((prev) => {
        const mergedWithBt7h = preserveClosedBt7hBoxesIfEnabled(
          prev.showClosedBt7h,
          prev.indicatorsByPane[msg.pane_id],
          normalizedIndicators,
        );
        const meta = resolvePaneMtfContext(msg.pane_id, prev);
        const tableVisible = useChartSettingsStore.getState().trendMagicTableVisible;
        const mergedIndicators = mergeCapabilityOnlyIndicators({
          existingIndicators: prev.indicatorsByPane[msg.pane_id],
          incomingIndicators: mergedWithBt7h,
          paneId: msg.pane_id,
          scopeKey: meta.scopeKey,
          playbackMode: meta.playbackMode,
          replayCursorTime: meta.replayCursorTime,
          mtfDemandGen: getPaneMtfDemandGen(msg.pane_id),
          trendMagicTableVisible: tableVisible,
        });
        shouldReloadBt7hClosed =
          prev.showClosedBt7h && normalizedIndicators.some(mayNeedBt7hClosedReload);
        const activeMtfInd = tableVisible
          ? selectActiveTrendMagicTableIndicator(mergedIndicators)
          : null;
        const hasMtfTable =
          activeMtfInd !== null &&
          (activeMtfInd.outputs.tables ?? []).some(
            (tbl) => tbl.kind === "trend_magic_mtf",
          );
        shouldReloadMtfTable = activeMtfInd !== null && !hasMtfTable;
        return {
          contextRevision: Math.max(prev.contextRevision, msg.context_revision),
          indicatorsByPane: {
            ...prev.indicatorsByPane,
            [msg.pane_id]: mergedIndicators,
          },
          ...(scopeToStore !== undefined
            ? {
                indicatorScopeByPane: {
                  ...prev.indicatorScopeByPane,
                  [msg.pane_id]: scopeToStore,
                },
              }
            : {}),
        };
      });
      if (shouldReloadBt7hClosed) {
        void get().loadPaneIndicators(msg.pane_id, { forceReload: true });
      } else if (shouldReloadMtfTable) {
        void get().requestPaneIndicatorsRefresh(msg.pane_id, { reason: "resync" });
      }
    },

    loadPaneIndicators: async (paneId, options) => {
      if (pendingScopeChangePanes.has(paneId) || foreignWsScopePanes.has(paneId)) {
        lastPaneLoadOutcome.set(paneId, { kind: "not_ready" });
        return null;
      }
      const existingInFlight = paneIndicatorsInFlight.get(paneId);
      if (existingInFlight !== undefined) {
        if (options?.coalesceOnly !== true) {
          paneIndicatorsPendingReload.add(paneId);
        }
        return existingInFlight;
      }

      const requestEpoch = get().sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedScopeKey =
        paneTrackMeta.get(paneId)?.scopeKey ?? localRenderedPaneMeta.get(paneId)?.scopeKey;
      const capturedHydrationGen = get().hydrationGenByPane[paneId] ?? 0;
      const capturedHydrationScopeKey = get().hydrationByPane[paneId]?.scopeKey;
      const isPaneScopeReady = (): boolean => isPaneScopeReadyForHydration(paneId);
      if (!isPaneScopeReady()) {
        lastPaneLoadOutcome.set(paneId, { kind: "not_ready" });
        return null;
      }

      let runPromise: Promise<AgentActiveIndicator[] | null> | null = null;
      runPromise = (async (): Promise<AgentActiveIndicator[] | null> => {
        let latestResult: AgentActiveIndicator[] | null = null;
        for (let iter = 0; iter < 10; iter += 1) {
          if (iter > 0) {
            if (!paneIndicatorsPendingReload.has(paneId)) {
              break;
            }
            paneIndicatorsPendingReload.delete(paneId);
          }
          if (
            requestEpoch !== get().sessionEpoch ||
            (paneScopeGen.get(paneId) ?? 0) !== capturedGen ||
            (get().hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
            (capturedHydrationScopeKey !== undefined &&
              get().hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey)
          ) {
            lastPaneLoadOutcome.set(paneId, { kind: "stale" });
            return null;
          }
          if (!isPaneScopeReady()) {
            lastPaneLoadOutcome.set(paneId, { kind: "not_ready" });
            return null;
          }

          const capturedMtfDemandGen = getPaneMtfDemandGen(paneId);
          const tableVisibleAtStart = useChartSettingsStore.getState().trendMagicTableVisible;
          const iterPaneCtx = resolvePaneMtfContext(paneId, get());
          const iterScopeKey = iterPaneCtx.scopeKey ?? capturedScopeKey;
          const iterPlaybackMode = iterPaneCtx.playbackMode;
          const iterReplayCursorTime = iterPaneCtx.replayCursorTime;

          const controller = new AbortController();
          paneIndicatorsControllers.set(paneId, controller);
          paneIndicatorsTriggerByPane.set(
            paneId,
            options?.trigger === "forming" ? "forming" : "interactive",
          );
          const requestDispatchSeq = nextTableDispatchSeq(paneId);
          const requestGlobalDispatchSeq = ++globalTableDispatchSeq;
          const dispatchBootId = activeTableServerBootId;
          const dispatchRevision = Math.max(
            get().contextRevision,
            indicatorRevisionByPane.get(paneId) ?? 0,
          );

          try {
            const showClosedBt7h = get().showClosedBt7h;
            const res = await fetchAgentIndicators(
              {
                workspace_id: get().workspaceId,
                pane_id: paneId,
                ...(showClosedBt7h ? { show_closed_bt7h: true } : {}),
                ...(!tableVisibleAtStart ? { include_mtf_table: false } : {}),
                ...(options?.trigger !== undefined ? { trigger: options.trigger } : {}),
              },
              controller.signal,
            );
            if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            if (
              (paneScopeGen.get(paneId) ?? 0) !== capturedGen ||
              (get().hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
              (capturedHydrationScopeKey !== undefined &&
                get().hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey)
            ) {
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            if (!isPaneScopeReady()) {
              lastPaneLoadOutcome.set(paneId, { kind: "not_ready" });
              return null;
            }
            const currentScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
            if (
              currentScopeKey !== undefined &&
              capturedScopeKey !== undefined &&
              currentScopeKey !== capturedScopeKey
            ) {
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            const nowVisible = useChartSettingsStore.getState().trendMagicTableVisible;
            const mtfDemandChanged = getPaneMtfDemandGen(paneId) !== capturedMtfDemandGen;
            const cursorChanged =
              iterPaneCtx.hasPlaybackState &&
              res.replay_cursor_time !== undefined &&
              res.replay_cursor_time !== iterReplayCursorTime;
            if (cursorChanged) {
              if (paneIndicatorsPendingReload.has(paneId)) {
                latestResult = null;
                continue;
              }
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            if ((mtfDemandChanged || nowVisible !== tableVisibleAtStart) && nowVisible) {
              if (paneIndicatorsPendingReload.has(paneId)) {
                latestResult = null;
                continue;
              }
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            const effectiveReplayCursorTime: number | null = iterPaneCtx.hasPlaybackState
              ? iterReplayCursorTime
              : (res.replay_cursor_time ?? null);
            const effectivePlaybackMode: PlaybackMode = iterPaneCtx.hasPlaybackState
              ? iterPlaybackMode
              : effectiveReplayCursorTime !== null
                ? "replay"
                : "live";
            const prevRev = indicatorRevisionByPane.get(res.pane_id) ?? 0;
            const tokenBootId = res.table_snapshot_token?.boot_id;
            const isOldBoot =
              tokenBootId !== undefined &&
              (seenRetiredBootIds.has(tokenBootId) ||
                (activeTableServerBootId !== null &&
                  tokenBootId !== activeTableServerBootId &&
                  requestGlobalDispatchSeq < lastBootAdoptionDispatchSeq));
            if (isOldBoot) {
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            const sameBoot =
              tokenBootId === undefined ||
              activeTableServerBootId === null ||
              tokenBootId === activeTableServerBootId;
            if (sameBoot && res.context_revision < prevRev) {
              latestResult = null;
              continue;
            }
            const scopeParts = iterScopeKey?.split("|");
            const expectedCid =
              scopeParts && scopeParts.length === 4 && scopeParts[1] ? scopeParts[1] : undefined;
            const expectedTf =
              scopeParts && scopeParts.length === 4 && scopeParts[2] ? scopeParts[2] : undefined;
            const expectedLive =
              scopeParts && scopeParts.length === 4 ? scopeParts[3] === "1" : undefined;
            const normalizedIndicators = normalizeServerIndicators(
              res.pane_id,
              res.indicators,
              res.context_revision,
            ).map((ind) => {
              if (ind.outputs.tables === undefined) {
                return ind;
              }
              if (!tableVisibleAtStart || !nowVisible) {
                return { ...ind, outputs: stripTablesFromOutputs(ind.outputs) };
              }
              const validated = filterAgentOutputsByReplayCursor(
                ind.outputs,
                effectiveReplayCursorTime,
                {
                  contractId: expectedCid,
                  liveMode: expectedLive,
                  paneTimeframe: expectedTf,
                  playbackMode: effectivePlaybackMode,
                  ...(res.replay_cutoff_utc !== undefined
                    ? { expectedReplayCutoffUtc: res.replay_cutoff_utc }
                    : {}),
                },
              );
              return { ...ind, outputs: validated };
            });
            const scopeToStore = currentScopeKey ?? iterScopeKey ?? capturedScopeKey;
            const bindingScopeToStore =
              paneTrackMeta.get(paneId)?.bindingScopeKey ??
              localRenderedPaneMeta.get(paneId)?.bindingScopeKey ??
              (scopeToStore !== undefined ? extractIndicatorBindingScopeKey(scopeToStore) : undefined);
            let wroteState = false;
            let appliedIncomingTables = false;
            set((state) => {
              const curVisible = useChartSettingsStore.getState().trendMagicTableVisible;
              const demandChangedWhileVisible =
                curVisible &&
                (getPaneMtfDemandGen(paneId) !== capturedMtfDemandGen ||
                  curVisible !== tableVisibleAtStart);
              if (
                state.sessionEpoch !== requestEpoch ||
                (state.hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
                (capturedHydrationScopeKey !== undefined &&
                  state.hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey) ||
                demandChangedWhileVisible
              ) {
                return state;
              }
              const prevAppliedSeq = paneLastAppliedTableDispatchSeq.get(res.pane_id) ?? 0;
              const blockedForming =
                options?.trigger === "forming" &&
                isPaneLiveFeedBlockedForForming(res.pane_id, state);
              const canApplyTables =
                !blockedForming &&
                isTokenStrictlyNewer(
                  res.pane_id,
                  res.table_snapshot_token,
                  requestGlobalDispatchSeq,
                ) &&
                (res.table_snapshot_token !== undefined ||
                  lastAppliedTableTokenByPane.get(res.pane_id) === undefined ||
                  requestDispatchSeq >= prevAppliedSeq);
              const bootChanged =
                tokenBootId !== undefined &&
                activeTableServerBootId !== null &&
                tokenBootId !== activeTableServerBootId;
              let indicatorsToCommit = normalizedIndicators;
              if (!canApplyTables && tableVisibleAtStart && nowVisible) {
                const existingById = new Map(
                  (state.indicatorsByPane[res.pane_id] ?? []).map((ind) => [
                    ind.indicator_id,
                    ind,
                  ]),
                );
                indicatorsToCommit = normalizedIndicators.map((ind) => {
                  const prevInd = existingById.get(ind.indicator_id);
                  if (
                    prevInd !== undefined &&
                    prevInd.spec_digest === ind.spec_digest &&
                    prevInd.outputs.tables !== undefined
                  ) {
                    return {
                      ...ind,
                      outputs: {
                        ...ind.outputs,
                        tables: prevInd.outputs.tables,
                      },
                    };
                  }
                  return {
                    ...ind,
                    outputs: stripTablesFromOutputs(ind.outputs),
                  };
                });
              } else if (canApplyTables) {
                appliedIncomingTables = true;
              }
              wroteState = true;
              const resolvedBootId =
                tokenBootId ?? activeTableServerBootId ?? state.activeHealthBootId ?? null;
              const existingHydration = state.hydrationByPane[res.pane_id];
              const shouldUpdateHydrationBootId =
                existingHydration !== undefined &&
                existingHydration.status === "hydrated" &&
                existingHydration.bootId !== resolvedBootId;
              return {
                contextRevision: bootChanged
                  ? res.context_revision
                  : Math.max(state.contextRevision, res.context_revision),
                indicatorsByPane: {
                  ...state.indicatorsByPane,
                  [res.pane_id]: indicatorsToCommit,
                },
                replayCutoffUtcByPane: {
                  ...state.replayCutoffUtcByPane,
                  [res.pane_id]: res.replay_cutoff_utc ?? null,
                },
                ...(shouldUpdateHydrationBootId
                  ? {
                      hydrationByPane: {
                        ...state.hydrationByPane,
                        [res.pane_id]: {
                          ...existingHydration,
                          bootId: resolvedBootId,
                        },
                      },
                    }
                  : {}),
                ...(canApplyTables
                  ? {
                      tableCapacityStaleByPane: {
                        ...state.tableCapacityStaleByPane,
                        [res.pane_id]: false,
                      },
                      ...(res.status_by_indicator_id !== undefined
                        ? {
                            tableQualityStatusByPane: {
                              ...state.tableQualityStatusByPane,
                              [res.pane_id]: res.status_by_indicator_id,
                            },
                          }
                        : {}),
                    }
                  : {}),
                ...(bindingScopeToStore !== undefined
                  ? {
                      indicatorScopeByPane: {
                        ...state.indicatorScopeByPane,
                        [res.pane_id]: bindingScopeToStore,
                      },
                    }
                  : {}),
              };
            });
            if (!wroteState) {
              if (paneIndicatorsPendingReload.has(paneId)) {
                latestResult = null;
                continue;
              }
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            indicatorHydratedBootIdByPane.set(
              res.pane_id,
              tokenBootId ?? activeTableServerBootId ?? get().activeHealthBootId ?? null,
            );
            const adoptedNewBoot =
              tokenBootId !== undefined &&
              activeTableServerBootId !== null &&
              tokenBootId !== activeTableServerBootId;
            if (appliedIncomingTables) {
              if (adoptedNewBoot) {
                indicatorRevisionByPane.clear();
              }
              commitAppliedTableToken(
                res.pane_id,
                res.table_snapshot_token,
                requestDispatchSeq,
                requestGlobalDispatchSeq,
              );
              recordMtfTableProvenance(res.pane_id, normalizedIndicators, {
                scopeKey: scopeToStore,
                playbackMode: effectivePlaybackMode,
                replayCursorTime: effectiveReplayCursorTime,
                mtfDemandGen: capturedMtfDemandGen,
              });
            }
            indicatorRevisionByPane.set(res.pane_id, res.context_revision);
            lastPaneLoadOutcome.set(paneId, { kind: "ok" });
            latestResult = normalizedIndicators;
          } catch (err: unknown) {
            if (
              controller.signal.aborted ||
              isAbortError(err) ||
              requestEpoch !== get().sessionEpoch
            ) {
              paneIndicatorsPendingReload.delete(paneId);
              lastPaneLoadOutcome.set(paneId, { kind: "stale" });
              return null;
            }
            if (handlePossibleAuthError(err, requestEpoch)) {
              paneIndicatorsPendingReload.delete(paneId);
              lastPaneLoadOutcome.set(paneId, { kind: "auth_error" });
              return null;
            }
            if (
              paneIndicatorsPendingReload.has(paneId) &&
              iter + 1 < 10 &&
              (paneScopeGen.get(paneId) ?? 0) === capturedGen &&
              (get().hydrationGenByPane[paneId] ?? 0) === capturedHydrationGen &&
              (capturedHydrationScopeKey === undefined ||
                get().hydrationByPane[paneId]?.scopeKey === capturedHydrationScopeKey) &&
              isPaneScopeReady()
            ) {
              continue;
            }
            paneIndicatorsPendingReload.delete(paneId);
            const curStateAfterErr = get();
            const prevAppliedSeq = paneLastAppliedTableDispatchSeq.get(paneId) ?? 0;
            const currentRevision = Math.max(
              curStateAfterErr.contextRevision,
              indicatorRevisionByPane.get(paneId) ?? 0,
            );
            const bootChanged =
              activeTableServerBootId !== dispatchBootId &&
              (dispatchBootId !== null || activeTableServerBootId !== null);
            const currentScopeKeyAfterErr = paneTrackMeta.get(paneId)?.scopeKey;
            if (
              bootChanged ||
              currentRevision !== dispatchRevision ||
              requestDispatchSeq < prevAppliedSeq ||
              (paneScopeGen.get(paneId) ?? 0) !== capturedGen ||
              (curStateAfterErr.hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
              (capturedHydrationScopeKey !== undefined &&
                curStateAfterErr.hydrationByPane[paneId]?.scopeKey !==
                  capturedHydrationScopeKey) ||
              (currentScopeKeyAfterErr !== undefined &&
                capturedScopeKey !== undefined &&
                currentScopeKeyAfterErr !== capturedScopeKey) ||
              !isPaneScopeReady()
            ) {
              return null;
            }
            const status = err instanceof ApiError ? err.status : null;
            if (status === 503) {
              set((state) => ({
                tableCapacityStaleByPane: {
                  ...state.tableCapacityStaleByPane,
                  [paneId]: true,
                },
              }));
            }
            const message = err instanceof Error ? err.message : "Failed to load pane indicators";
            lastPaneLoadOutcome.set(paneId, { kind: "http_error", status, message });
            return null;
          } finally {
            if (paneIndicatorsControllers.get(paneId) === controller) {
              paneIndicatorsControllers.delete(paneId);
              paneIndicatorsTriggerByPane.delete(paneId);
            }
          }
          if (!paneIndicatorsPendingReload.has(paneId)) {
            break;
          }
        }
        return latestResult;
      })().finally(() => {
        if (paneIndicatorsInFlight.get(paneId) === runPromise) {
          paneIndicatorsInFlight.delete(paneId);
        }
      });

      paneIndicatorsInFlight.set(paneId, runPromise);
      return runPromise;
    },

    loadPaneMtfTable: async (paneId) => {
      if (pendingScopeChangePanes.has(paneId) || foreignWsScopePanes.has(paneId)) {
        return null;
      }
      if (!isPaneScopeReadyForHydration(paneId)) {
        return null;
      }
      if (!useChartSettingsStore.getState().trendMagicTableVisible) {
        return null;
      }
      const stateAtStart = get();
      const paneIndicators = stateAtStart.indicatorsByPane[paneId] ?? [];
      const activeTableIndicator = selectActiveTrendMagicTableIndicator(paneIndicators);
      if (activeTableIndicator === null) {
        return null;
      }

      const requestEpoch = stateAtStart.sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedScopeKey =
        paneTrackMeta.get(paneId)?.scopeKey ?? localRenderedPaneMeta.get(paneId)?.scopeKey;
      const capturedHydrationGen = stateAtStart.hydrationGenByPane[paneId] ?? 0;
      const capturedHydrationScopeKey = stateAtStart.hydrationByPane[paneId]?.scopeKey;
      const capturedMtfDemandGen = getPaneMtfDemandGen(paneId);
      const iterPaneCtx = resolvePaneMtfContext(paneId, stateAtStart);
      const iterScopeKey = iterPaneCtx.scopeKey ?? capturedScopeKey;
      const iterPlaybackMode = iterPaneCtx.playbackMode;
      const iterReplayCursorTime = iterPaneCtx.replayCursorTime;
      const targetIndicatorIds = paneIndicators
        .filter((ind) => ind.mtf_table_spec?.eligible === true)
        .map((ind) => ind.indicator_id);
      const expectedRevision = Math.max(
        stateAtStart.contextRevision,
        indicatorRevisionByPane.get(paneId) ?? 0,
      );

      paneMtfTableControllers.get(paneId)?.abort();
      const controller = new AbortController();
      paneMtfTableControllers.set(paneId, controller);
      const requestDispatchSeq = nextTableDispatchSeq(paneId);
      const requestGlobalDispatchSeq = ++globalTableDispatchSeq;
      const dispatchBootId = activeTableServerBootId;

      const triggerBoundedHydrationFallback = (rev: number): Promise<AgentActiveIndicator[] | null> | null => {
        const fallbackScope = iterScopeKey ?? paneId;
        const fallbackKey = `${paneId}|${fallbackScope}|${rev}`;
        if (paneHydrationFallbackUsedKeys.has(fallbackKey)) {
          return null;
        }
        paneHydrationFallbackUsedKeys.add(fallbackKey);
        return get().loadPaneIndicators(paneId, {
          forceReload: true,
          trigger: "interactive",
        });
      };

      try {
        const res = await fetchAgentMtfTable(
          {
            workspace_id: stateAtStart.workspaceId,
            pane_id: paneId,
            ...(targetIndicatorIds.length > 0 ? { indicator_ids: targetIndicatorIds } : {}),
            ...(expectedRevision > 0 ? { expected_context_revision: expectedRevision } : {}),
          },
          controller.signal,
        );
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        if (
          (paneScopeGen.get(paneId) ?? 0) !== capturedGen ||
          (get().hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
          (capturedHydrationScopeKey !== undefined &&
            get().hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey) ||
          !isPaneScopeReadyForHydration(paneId)
        ) {
          return null;
        }
        const currentScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
        if (
          currentScopeKey !== undefined &&
          capturedScopeKey !== undefined &&
          currentScopeKey !== capturedScopeKey
        ) {
          return null;
        }
        const nowVisible = useChartSettingsStore.getState().trendMagicTableVisible;
        if (!nowVisible || getPaneMtfDemandGen(paneId) !== capturedMtfDemandGen) {
          return null;
        }
        if (
          iterPaneCtx.hasPlaybackState &&
          res.replay_cursor_time !== undefined &&
          res.replay_cursor_time !== iterReplayCursorTime
        ) {
          return null;
        }
        const prevRev = indicatorRevisionByPane.get(res.pane_id) ?? 0;
        const tokenBootId = res.table_snapshot_token?.boot_id;
        const isOldBoot =
          tokenBootId !== undefined &&
          (seenRetiredBootIds.has(tokenBootId) ||
            (activeTableServerBootId !== null &&
              tokenBootId !== activeTableServerBootId &&
              requestGlobalDispatchSeq < lastBootAdoptionDispatchSeq));
        if (isOldBoot) {
          return null;
        }
        const sameBoot =
          tokenBootId === undefined ||
          activeTableServerBootId === null ||
          tokenBootId === activeTableServerBootId;
        if (sameBoot && res.context_revision < prevRev) {
          return null;
        }
        const prevAppliedBeforeFallback = paneLastAppliedTableDispatchSeq.get(res.pane_id) ?? 0;
        if (requestDispatchSeq < prevAppliedBeforeFallback) {
          return null;
        }
        if (res.needs_full_hydration) {
          return triggerBoundedHydrationFallback(res.context_revision || expectedRevision);
        }

        const effectiveReplayCursorTime: number | null = iterPaneCtx.hasPlaybackState
          ? iterReplayCursorTime
          : (res.replay_cursor_time ?? null);
        const effectivePlaybackMode: PlaybackMode = iterPaneCtx.hasPlaybackState
          ? iterPlaybackMode
          : effectiveReplayCursorTime !== null
            ? "replay"
            : "live";
        const scopeToStore = currentScopeKey ?? iterScopeKey ?? capturedScopeKey;
        const scopeParts = scopeToStore?.split("|");
        const expectedCid =
          scopeParts && scopeParts.length === 4 && scopeParts[1] ? scopeParts[1] : undefined;
        const expectedTf =
          scopeParts && scopeParts.length === 4 && scopeParts[2] ? scopeParts[2] : undefined;
        const expectedLive =
          scopeParts && scopeParts.length === 4 ? scopeParts[3] === "1" : undefined;

        let wroteState = false;
        let digestMismatch = false;
        let adoptedNewBoot = false;
        let updatedIndicators: AgentActiveIndicator[] | null = null;
        set((state) => {
          const curVisible = useChartSettingsStore.getState().trendMagicTableVisible;
          if (
            !curVisible ||
            state.sessionEpoch !== requestEpoch ||
            (state.hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
            (capturedHydrationScopeKey !== undefined &&
              state.hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey) ||
            getPaneMtfDemandGen(paneId) !== capturedMtfDemandGen ||
            isPaneLiveFeedBlockedForForming(res.pane_id, state)
          ) {
            return state;
          }
          const prevAppliedSeq = paneLastAppliedTableDispatchSeq.get(res.pane_id) ?? 0;
          if (
            !isTokenStrictlyNewer(
              res.pane_id,
              res.table_snapshot_token,
              requestGlobalDispatchSeq,
            ) ||
            (res.table_snapshot_token === undefined &&
              lastAppliedTableTokenByPane.get(res.pane_id) !== undefined &&
              requestDispatchSeq < prevAppliedSeq)
          ) {
            return state;
          }
          const existingIndicators = state.indicatorsByPane[res.pane_id] ?? [];
          if (existingIndicators.length === 0) {
            return state;
          }
          const nextIndicators = existingIndicators.map((ind) => {
            if (ind.mtf_table_spec?.eligible !== true) {
              return ind;
            }
            const incomingDigest = res.spec_digests_by_indicator_id?.[ind.indicator_id];
            if (incomingDigest !== undefined && incomingDigest !== ind.spec_digest) {
              digestMismatch = true;
              return ind;
            }
            const rawTables = res.tables_by_indicator_id[ind.indicator_id] ?? [];
            const filteredTables = filterTablesAtReplayCursor(
              rawTables,
              effectiveReplayCursorTime,
              {
                contractId: expectedCid,
                liveMode: expectedLive,
                paneTimeframe: expectedTf,
                playbackMode: effectivePlaybackMode,
                ...(res.replay_cutoff_utc !== undefined
                  ? { expectedReplayCutoffUtc: res.replay_cutoff_utc }
                  : {}),
              },
            );
            return {
              ...ind,
              outputs: {
                ...ind.outputs,
                tables: filteredTables ?? [],
              },
            };
          });
          if (digestMismatch) {
            return state;
          }
          adoptedNewBoot =
            tokenBootId !== undefined &&
            activeTableServerBootId !== null &&
            tokenBootId !== activeTableServerBootId;
          wroteState = true;
          updatedIndicators = nextIndicators;
          return {
            contextRevision: adoptedNewBoot
              ? res.context_revision
              : Math.max(state.contextRevision, res.context_revision),
            indicatorsByPane: {
              ...state.indicatorsByPane,
              [res.pane_id]: nextIndicators,
            },
            replayCutoffUtcByPane: {
              ...state.replayCutoffUtcByPane,
              [res.pane_id]: res.replay_cutoff_utc ?? null,
            },
            tableCapacityStaleByPane: {
              ...state.tableCapacityStaleByPane,
              [res.pane_id]: false,
            },
            tableQualityStatusByPane: {
              ...state.tableQualityStatusByPane,
              [res.pane_id]: res.status_by_indicator_id,
            },
          };
        });
        if (digestMismatch) {
          return triggerBoundedHydrationFallback(res.context_revision || expectedRevision);
        }
        if (!wroteState || updatedIndicators === null) {
          return null;
        }
        if (adoptedNewBoot) {
          indicatorRevisionByPane.clear();
        }
        commitAppliedTableToken(
          res.pane_id,
          res.table_snapshot_token,
          requestDispatchSeq,
          requestGlobalDispatchSeq,
        );
        recordMtfTableProvenance(res.pane_id, updatedIndicators, {
          scopeKey: scopeToStore,
          playbackMode: effectivePlaybackMode,
          replayCursorTime: effectiveReplayCursorTime,
          mtfDemandGen: capturedMtfDemandGen,
        });
        indicatorRevisionByPane.set(
          res.pane_id,
          adoptedNewBoot
            ? res.context_revision
            : Math.max(indicatorRevisionByPane.get(res.pane_id) ?? 0, res.context_revision),
        );
        return updatedIndicators;
      } catch (err: unknown) {
        const curState = get();
        const currentScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
        const prevAppliedSeq = paneLastAppliedTableDispatchSeq.get(paneId) ?? 0;
        const currentContextRevision = Math.max(
          curState.contextRevision,
          indicatorRevisionByPane.get(paneId) ?? 0,
        );
        const bootChanged =
          activeTableServerBootId !== dispatchBootId &&
          (dispatchBootId !== null || activeTableServerBootId !== null);
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== curState.sessionEpoch ||
          (paneScopeGen.get(paneId) ?? 0) !== capturedGen ||
          (curState.hydrationGenByPane[paneId] ?? 0) !== capturedHydrationGen ||
          (capturedHydrationScopeKey !== undefined &&
            curState.hydrationByPane[paneId]?.scopeKey !== capturedHydrationScopeKey) ||
          !isPaneScopeReadyForHydration(paneId) ||
          getPaneMtfDemandGen(paneId) !== capturedMtfDemandGen ||
          (currentScopeKey !== undefined &&
            capturedScopeKey !== undefined &&
            currentScopeKey !== capturedScopeKey) ||
          bootChanged ||
          currentContextRevision !== expectedRevision ||
          requestDispatchSeq < prevAppliedSeq
        ) {
          return null;
        }
        if (handlePossibleAuthError(err, requestEpoch)) {
          return null;
        }
        if (err instanceof ApiError) {
          if (err.status === 409) {
            if (isPaneLiveFeedBlockedForForming(paneId, curState)) {
              return null;
            }
            return triggerBoundedHydrationFallback(expectedRevision);
          }
          if (err.status === 503) {
            set((state) => ({
              tableCapacityStaleByPane: {
                ...state.tableCapacityStaleByPane,
                [paneId]: true,
              },
            }));
          }
        }
        return null;
      } finally {
        if (paneMtfTableControllers.get(paneId) === controller) {
          paneMtfTableControllers.delete(paneId);
        }
      }
    },

    clearPaneIndicatorsRefreshTimer: (paneId) => {
      clearPaneFormingFlushTimer(paneId);
    },

    requestPaneIndicatorsRefresh: async (paneId, options) => {
      if (pendingScopeChangePanes.has(paneId) || foreignWsScopePanes.has(paneId)) {
        return null;
      }
      if (!isPaneScopeReadyForHydration(paneId)) {
        return null;
      }
      const reason = options.reason;
      if (reason !== "forming_tick") {
        clearPaneFormingFlushTimer(paneId);
        paneFormingRefreshLastAtMs.set(paneId, Date.now());
        return get().loadPaneIndicators(paneId, { forceReload: true, trigger: "interactive" });
      }

      const state = get();
      if (isPaneLiveFeedBlockedForForming(paneId, state)) {
        clearPaneFormingFlushTimer(paneId);
        return null;
      }
      const paneIndicators = state.indicatorsByPane[paneId] ?? [];
      const meta = resolvePaneMtfContext(paneId, state);
      const tableVisible = useChartSettingsStore.getState().trendMagicTableVisible;
      const hasIntrabar = paneIndicators.some((ind) => ind.confirmation_timing === "intrabar");
      const activeMtfIndicator = selectActiveTrendMagicTableIndicator(paneIndicators);
      const hasVisibleMtf =
        meta.playbackMode !== "replay" &&
        meta.replayCursorTime === null &&
        tableVisible &&
        activeMtfIndicator !== null &&
        activeMtfIndicator.confirmation_timing === "intrabar";
      if (!hasIntrabar && !hasVisibleMtf) {
        clearPaneFormingFlushTimer(paneId);
        return null;
      }

      const now = Date.now();
      const lastAt = paneFormingRefreshLastAtMs.get(paneId);
      const elapsed = lastAt !== undefined ? now - lastAt : MTF_FORMING_TICK_MIN_INTERVAL_MS;
      if (lastAt === undefined || elapsed >= MTF_FORMING_TICK_MIN_INTERVAL_MS) {
        clearPaneFormingFlushTimer(paneId);
        paneFormingRefreshLastAtMs.set(paneId, now);
        if (hasIntrabar) {
          return get().loadPaneIndicators(paneId, { forceReload: true, trigger: "forming" });
        }
        return get().loadPaneMtfTable(paneId);
      }

      if (!paneFormingFlushTimer.has(paneId)) {
        const delayMs = Math.max(1, MTF_FORMING_TICK_MIN_INTERVAL_MS - elapsed);
        const capturedEpoch = state.sessionEpoch;
        const capturedScopeGen = paneScopeGen.get(paneId) ?? 0;
        const capturedMtfDemand = getPaneMtfDemandGen(paneId);
        const timerId = setTimeout(() => {
          paneFormingFlushTimer.delete(paneId);
          const curState = get();
          if (
            curState.sessionEpoch !== capturedEpoch ||
            (paneScopeGen.get(paneId) ?? 0) !== capturedScopeGen ||
            getPaneMtfDemandGen(paneId) !== capturedMtfDemand ||
            pendingScopeChangePanes.has(paneId) ||
            foreignWsScopePanes.has(paneId) ||
            !isPaneScopeReadyForHydration(paneId) ||
            isPaneLiveFeedBlockedForForming(paneId, curState)
          ) {
            return;
          }
          const curInds = curState.indicatorsByPane[paneId] ?? [];
          const curMeta = resolvePaneMtfContext(paneId, curState);
          const curTableVisible = useChartSettingsStore.getState().trendMagicTableVisible;
          const stillIntrabar = curInds.some((ind) => ind.confirmation_timing === "intrabar");
          const curActiveMtfIndicator = selectActiveTrendMagicTableIndicator(curInds);
          const stillVisibleMtf =
            curMeta.playbackMode !== "replay" &&
            curMeta.replayCursorTime === null &&
            curTableVisible &&
            curActiveMtfIndicator !== null &&
            curActiveMtfIndicator.confirmation_timing === "intrabar";
          if (!stillIntrabar && !stillVisibleMtf) {
            return;
          }
          paneFormingRefreshLastAtMs.set(paneId, Date.now());
          if (stillIntrabar) {
            void curState.loadPaneIndicators(paneId, { forceReload: true, trigger: "forming" });
          } else {
            void curState.loadPaneMtfTable(paneId);
          }
        }, delayMs);
        paneFormingFlushTimer.set(paneId, timerId);
      }
      return paneIndicatorsInFlight.get(paneId) ?? null;
    },

    restartPaneHydration: (paneIds) => {
      const state = get();
      const targetIds =
        paneIds !== undefined
          ? Array.from(new Set(paneIds))
          : Object.keys(state.hydrationByPane);
      if (targetIds.length === 0) {
        return;
      }

      cancelContextStartupRetry();
      contextStartupBudgetKey = "";
      contextStartupAttempts = 0;
      contextStartupExhausted = false;

      let restartedAny = false;
      set((prev) => {
        const nextHydrationByPane: Record<string, PaneHydrationEntry> = { ...prev.hydrationByPane };
        const nextHydrationGenByPane: Record<string, number> = { ...prev.hydrationGenByPane };
        let changed = false;

        for (const pid of targetIds) {
          const entry = prev.hydrationByPane[pid];
          if (entry === undefined) {
            continue;
          }
          if (paneIndicatorsInFlight.has(pid)) {
            continue;
          }
          if (
            entry.status === "pending" &&
            (pendingContextRequest !== null || inFlightContextPromise !== null)
          ) {
            continue;
          }
          cancelPaneHydrationRetry(pid);
          needsPostSyncHydration.delete(pid);
          const nextGen = (nextHydrationGenByPane[pid] ?? entry.gen) + 1;
          nextHydrationGenByPane[pid] = nextGen;
          nextHydrationByPane[pid] = {
            status: "pending",
            gen: nextGen,
            scopeKey: entry.scopeKey,
            attempts: 0,
            lastError: null,
          };
          changed = true;
          restartedAny = true;
        }

        if (!changed) {
          return prev;
        }
        return {
          hydrationByPane: nextHydrationByPane,
          hydrationGenByPane: nextHydrationGenByPane,
        };
      });

      if (!restartedAny && pendingContextRequest === null && inFlightContextPromise === null) {
        drainPendingHydrations();
        return;
      }

      if (
        lastEagerContextRequest !== null &&
        (failedContextRequest !== null ||
          lastContextSyncFailed ||
          get().workspaceContext === null ||
          get().localDirtyGeneration > get().syncedGeneration)
      ) {
        failedContextRequest = null;
        lastContextSyncFailed = false;
        const nextDirtyGen = get().localDirtyGeneration + 1;
        set({ localDirtyGeneration: nextDirtyGen });
        pendingContextRequest = lastEagerContextRequest;
        pendingContextDirtyGeneration = nextDirtyGen;
        void drainContextSyncQueue();
      } else if (pendingContextRequest === null && inFlightContextPromise === null) {
        drainPendingHydrations();
      }
    },

    validateDraft: async () => {
      const requestEpoch = get().sessionEpoch;
      const parsed = parseDraftPayload();
      if (!parsed.ok) {
        set({ error: parsed.error, validationResult: null, validatedDraftFingerprint: null });
        return null;
      }

      const opId = ++activeValidateOp;
      validateController?.abort();
      const controller = new AbortController();
      validateController = controller;
      set({ validating: true, error: null, notice: null });

      try {
        const res = await validateAgentIndicator(
          {
            tier: parsed.tier,
            rule_spec: parsed.ruleSpec,
            code: parsed.code,
            params: parsed.params,
            confirmation_timing: parsed.confirmationTiming,
            repaint_allowed: parsed.repaintAllowed,
          },
          controller.signal,
        );
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        if (computeAgentDraftFingerprint(get()) !== parsed.fingerprint) {
          set({ validating: false });
          return null;
        }
        set({
          validating: false,
          validationResult: res,
          validatedDraftFingerprint: res.valid ? parsed.fingerprint : null,
          error: res.valid ? null : res.errors.join("; ") || "Indicator validation failed",
          notice: res.valid
            ? res.warnings.length > 0
              ? `Validated (${res.warnings.join(" | ")})`
              : `Validated (${res.spec_digest?.slice(0, 10) ?? "ok"})`
            : null,
        });
        return res;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return null;
        }
        set({ validating: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return null;
        }
        set({
          error: err instanceof Error ? err.message : "Failed to validate indicator",
        });
        return null;
      } finally {
        if (validateController === controller) {
          validateController = null;
        }
        if (activeValidateOp === opId && requestEpoch === get().sessionEpoch) {
          set({ validating: false });
        }
      }
    },

    runPreview: async (targetPane) => {
      const requestEpoch = get().sessionEpoch;
      if (!(await ensureContextSyncedForAction(requestEpoch))) {
        return null;
      }
      if (
        requestEpoch !== get().sessionEpoch ||
        foreignWsScopePanes.has(targetPane.paneId) ||
        pendingScopeChangePanes.has(targetPane.paneId)
      ) {
        return null;
      }
      const parsed = parseDraftPayload();
      if (!parsed.ok) {
        set({ error: parsed.error });
        return null;
      }
      const state = get();
      if (
        state.validationResult === null ||
        !state.validationResult.valid ||
        state.validatedDraftFingerprint !== parsed.fingerprint
      ) {
        set({ error: "Run step 1 (Validate) for the current specification before Preview." });
        return null;
      }
      if (!targetPane.contractId) {
        set({ error: "Target pane has no resolved contract for indicator preview." });
        return null;
      }

      const capturedGen = paneScopeGen.get(targetPane.paneId) ?? 0;
      const targetScopeKey = buildPaneScopeKey({
        root_symbol: targetPane.rootSymbol,
        contract_id: targetPane.contractId,
        timeframe: targetPane.timeframe,
        live_mode: targetPane.liveMode,
      });
      const trackedScopeKey = paneTrackMeta.get(targetPane.paneId)?.scopeKey;
      if (trackedScopeKey !== undefined && trackedScopeKey !== targetScopeKey) {
        set({ error: "Pane scope changed; refresh before previewing." });
        return null;
      }

      const opId = ++activePreviewOp;
      previewController?.abort();
      const controller = new AbortController();
      previewController = controller;
      previewTargetPaneId = targetPane.paneId;
      lastPreviewTargetPane = { ...targetPane };
      set({ previewing: true, error: null, notice: null });

      const reqPayload: AgentPreviewIndicatorRequest = {
        workspace_id: get().workspaceId,
        pane_id: targetPane.paneId,
        tier: parsed.tier,
        rule_spec: parsed.ruleSpec,
        code: parsed.code,
        params: parsed.params,
        confirmation_timing: parsed.confirmationTiming,
        repaint_allowed: parsed.repaintAllowed,
        spec_digest: state.validationResult.spec_digest,
        contract_id: targetPane.contractId,
        ...(targetPane.replayCursorTime !== null
          ? { replay_cursor_time: targetPane.replayCursorTime }
          : {}),
      };

      try {
        const res = await previewAgentIndicator(reqPayload, controller.signal);
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        if ((paneScopeGen.get(targetPane.paneId) ?? 0) !== capturedGen) {
          set({ previewing: false });
          return null;
        }
        const currentScopeKey = paneTrackMeta.get(targetPane.paneId)?.scopeKey;
        if (currentScopeKey !== undefined && currentScopeKey !== targetScopeKey) {
          set({ previewing: false });
          return null;
        }
        if (computeAgentDraftFingerprint(get()) !== parsed.fingerprint) {
          set({ previewing: false });
          return null;
        }
        const nextPreview: AgentPreviewIndicatorResponse = {
          ...res,
          detection_kind:
            res.detection_kind !== undefined
              ? res.detection_kind
              : parsed.tier === "rule_spec"
                ? (parsed.ruleSpec?.detection_rule.kind ?? null)
                : null,
        };
        set({
          previewing: false,
          previewResult: nextPreview,
          previewDraftFingerprint: parsed.fingerprint,
          showPreview: true,
          error: null,
          notice: `Preview ready: ${res.lines.length} line(s), ${res.boxes.length} zone(s), ${res.markers.length} marker(s), ${res.drawing_candidates.length} candidate drawing(s) over ${res.bar_count} bars.`,
        });
        return nextPreview;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return null;
        }
        set({ previewing: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return null;
        }
        if (err instanceof ApiError && getApiErrorCode(err) === "indicator_workflow_order") {
          set({
            validationResult: null,
            validatedDraftFingerprint: null,
            previewResult: null,
            previewDraftFingerprint: null,
            error: err.detail || "Validation expired; please re-run Validate before Preview.",
          });
          return null;
        }
        set({
          error: err instanceof Error ? err.message : "Indicator preview failed",
        });
        return null;
      } finally {
        if (previewController === controller) {
          previewController = null;
          previewTargetPaneId = null;
        }
        if (activePreviewOp === opId && requestEpoch === get().sessionEpoch) {
          set({ previewing: false });
        }
      }
    },

    applyCurrentIndicator: async (targetPane, drawingScope) => {
      const requestEpoch = get().sessionEpoch;
      if (!(await ensureContextSyncedForAction(requestEpoch))) {
        return null;
      }
      if (
        requestEpoch !== get().sessionEpoch ||
        foreignWsScopePanes.has(targetPane.paneId) ||
        pendingScopeChangePanes.has(targetPane.paneId)
      ) {
        return null;
      }
      const parsed = parseDraftPayload();
      if (!parsed.ok) {
        set({ error: parsed.error });
        return null;
      }
      const currentState = get();
      const preview = currentState.previewResult;
      if (
        preview === null ||
        currentState.previewDraftFingerprint !== parsed.fingerprint ||
        preview.pane_id !== targetPane.paneId
      ) {
        set({
          error: "Run step 2 (Preview) on the active pane for the current spec before Apply.",
        });
        return null;
      }

      const capturedGen = paneScopeGen.get(targetPane.paneId) ?? 0;
      const targetScopeKey = buildPaneScopeKey({
        root_symbol: targetPane.rootSymbol,
        contract_id: targetPane.contractId,
        timeframe: targetPane.timeframe,
        live_mode: targetPane.liveMode,
      });
      const trackedScopeKey = paneTrackMeta.get(targetPane.paneId)?.scopeKey;
      if (trackedScopeKey !== undefined && trackedScopeKey !== targetScopeKey) {
        set({ error: "Pane scope changed; please re-run Preview before Apply." });
        return null;
      }
      if (
        parsed.tier === "custom_code" &&
        targetPane.replayCursorTime !== null &&
        (preview.replay_cursor_time === null ||
          preview.replay_cursor_time > targetPane.replayCursorTime)
      ) {
        set({
          previewResult: null,
          previewDraftFingerprint: null,
          error: "Replay cursor moved for custom indicator; please re-run Preview before Apply.",
        });
        return null;
      }

      const isOneOff = parsed.tier === "rule_spec" && parsed.ruleSpec?.mode === "one_off_draw";
      let expectedRevision: number | undefined;
      if (isOneOff) {
        if (drawingScope === null || !drawingScope.contractId) {
          set({ error: "Target pane has no resolved drawing scope for one_off_draw commit." });
          return null;
        }
        const scopeKey = buildDrawingScopeKey(
          drawingScope.symbol,
          drawingScope.contractId,
          drawingScope.paneId,
        );
        let scopeState = useDrawingStore.getState().scopes[scopeKey];
        if (!scopeState || !scopeState.initialized) {
          await useDrawingStore.getState().loadScope(drawingScope);
          if (requestEpoch !== get().sessionEpoch) {
            return null;
          }
          if ((paneScopeGen.get(targetPane.paneId) ?? 0) !== capturedGen) {
            return null;
          }
          if (
            (paneTrackMeta.get(targetPane.paneId)?.scopeKey ?? targetScopeKey) !==
            targetScopeKey
          ) {
            return null;
          }
          const postLoadState = get();
          if (
            postLoadState.previewResult !== preview ||
            postLoadState.previewDraftFingerprint !== parsed.fingerprint ||
            computeAgentDraftFingerprint(postLoadState) !== parsed.fingerprint
          ) {
            return null;
          }
          scopeState = useDrawingStore.getState().scopes[scopeKey];
        }
        if (!scopeState || !scopeState.initialized) {
          set({ error: "Failed to initialize drawing scope before commit." });
          return null;
        }
        expectedRevision = scopeState.scopeRevision;
      }

      const opId = ++activeApplyOp;
      applyController?.abort();
      const controller = new AbortController();
      applyController = controller;
      applyTargetPaneId = targetPane.paneId;
      set({ applying: true, error: null, notice: null });

      const applyPayload: AgentApplyIndicatorRequest = {
        workspace_id: get().workspaceId,
        pane_id: targetPane.paneId,
        tier: parsed.tier,
        rule_spec: parsed.ruleSpec,
        code: parsed.code,
        params: parsed.params,
        confirmation_timing: parsed.confirmationTiming,
        repaint_allowed: parsed.repaintAllowed,
        spec_digest: preview.spec_digest,
        preview_token: preview.preview_token,
        ...(parsed.tier === "custom_code" ? { name: parsed.customName } : {}),
        ...(expectedRevision !== undefined
          ? {
              expected_revision: expectedRevision,
              idempotency_key: generateIdempotencyKey(),
            }
          : {}),
        ...(targetPane.contractId ? { contract_id: targetPane.contractId } : {}),
        ...(targetPane.replayCursorTime !== null
          ? { replay_cursor_time: targetPane.replayCursorTime }
          : {}),
        include_mtf_table: false,
      };

      try {
        const res = await applyAgentIndicator(applyPayload, controller.signal);
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        if ((paneScopeGen.get(targetPane.paneId) ?? 0) !== capturedGen) {
          set({ applying: false });
          return null;
        }
        const currentScopeKey = paneTrackMeta.get(targetPane.paneId)?.scopeKey;
        if (currentScopeKey !== undefined && currentScopeKey !== targetScopeKey) {
          set({ applying: false });
          return null;
        }
        if (res.mode === "one_off_draw") {
          if (drawingScope !== null) {
            await useDrawingStore.getState().loadScope(drawingScope);
          }
          if (
            requestEpoch !== get().sessionEpoch ||
            (paneScopeGen.get(targetPane.paneId) ?? 0) !== capturedGen
          ) {
            return null;
          }
          set((state) => {
            const keepNewerPreview = state.previewResult !== preview;
            return {
              applying: false,
              ...(keepNewerPreview ? {} : { previewResult: null, previewDraftFingerprint: null }),
              error: null,
              notice: `Committed ${res.affected_ids.length} agent drawing(s) at rev ${res.scope_revision}.`,
            };
          });
          return res;
        }

        const prevRev = indicatorRevisionByPane.get(res.pane_id) ?? 0;
        if (res.context_revision < prevRev) {
          set((state) => {
            const keepNewerPreview = state.previewResult !== preview;
            return {
              applying: false,
              ...(keepNewerPreview ? {} : { previewResult: null, previewDraftFingerprint: null }),
            };
          });
          void get().loadPaneIndicators(res.pane_id, { forceReload: true });
          return null;
        }

        let appliedProvenance: number | null = null;
        let seededAppliedAtUtc: number | undefined;
        if (res.tier === "custom_code") {
          if (
            targetPane.replayCursorTime !== null &&
            (preview.replay_cursor_time === null ||
              preview.replay_cursor_time > targetPane.replayCursorTime)
          ) {
            set((state) => {
              const keepNewerPreview = state.previewResult !== preview;
              return {
                applying: false,
                ...(keepNewerPreview ? {} : { previewResult: null, previewDraftFingerprint: null }),
                error: "Replay cursor moved during apply; please re-run Preview before Apply.",
              };
            });
            return null;
          }
          if (
            targetPane.replayCursorTime === null ||
            res.replay_cursor_time === null ||
            res.replay_cursor_time === undefined
          ) {
            appliedProvenance = null;
          } else {
            appliedProvenance = res.replay_cursor_time;
          }
          const existingAtSameRev =
            prevRev === res.context_revision
              ? (get().indicatorsByPane[res.pane_id] ?? []).find(
                  (item) =>
                    item.indicator_id === res.indicator_id &&
                    item.spec_digest === res.spec_digest,
                )
              : undefined;
          seededAppliedAtUtc = existingAtSameRev?.applied_at_utc;
          customIndicatorProvenance.set(`${res.pane_id}::${res.indicator_id}`, {
            computedReplayCursorTime: appliedProvenance,
            specDigest: res.spec_digest,
            confirmationTiming: parsed.confirmationTiming,
            repaintAllowed: parsed.repaintAllowed,
            appliedContextRevision: res.context_revision,
            ...(seededAppliedAtUtc !== undefined ? { serverAppliedAtUtc: seededAppliedAtUtc } : {}),
            rawOutputs: res.outputs,
          });
        }

        const fallbackMtfSpec: AgentMtfTableSpec | null | undefined =
          parsed.tier === "rule_spec" && parsed.ruleSpec?.detection_rule.kind === "trend_magic"
            ? {
                eligible: parsed.ruleSpec.detection_rule.show_mtf_table ?? true,
                default_position: parsed.ruleSpec.detection_rule.mtf_table_position ?? "top_right",
                timeframes: parsed.ruleSpec.detection_rule.mtf_timeframes ?? [
                  "405m",
                  "135m",
                  "45m",
                  "15m",
                ],
              }
            : undefined;
        const resolvedMtfSpec =
          res.mtf_table_spec !== undefined ? res.mtf_table_spec : fallbackMtfSpec;
        const applyBaseOutputs = stripTablesFromOutputs(res.outputs);
        const nextRecord: AgentActiveIndicator = {
          indicator_id: res.indicator_id,
          name: res.name,
          tier: res.tier,
          detection_kind:
            res.detection_kind !== undefined
              ? res.detection_kind
              : parsed.tier === "rule_spec"
                ? (parsed.ruleSpec?.detection_rule.kind ?? null)
                : null,
          spec_digest: res.spec_digest,
          confirmation_timing: parsed.confirmationTiming,
          repaint_allowed: parsed.repaintAllowed,
          applied_at_utc: seededAppliedAtUtc ?? Math.floor(Date.now() / 1000),
          ...(res.tier === "custom_code"
            ? { computed_replay_cursor_time: appliedProvenance }
            : {}),
          ...(resolvedMtfSpec !== undefined ? { mtf_table_spec: resolvedMtfSpec } : {}),
          outputs: applyBaseOutputs,
        };
        indicatorRevisionByPane.set(res.pane_id, res.context_revision);
        set((state) => {
          const keepNewerPreview = state.previewResult !== preview;
          const existing = state.indicatorsByPane[res.pane_id] ?? [];
          const filtered = existing.filter((item) => item.indicator_id !== res.indicator_id);
          const paneMeta = resolvePaneMtfContext(res.pane_id, state);
          const mergedIndicators = mergeCapabilityOnlyIndicators({
            existingIndicators: existing,
            incomingIndicators: [...filtered, nextRecord],
            paneId: res.pane_id,
            scopeKey: paneMeta.scopeKey ?? targetScopeKey,
            playbackMode: paneMeta.playbackMode ?? targetPane.playbackMode,
            replayCursorTime: paneMeta.replayCursorTime ?? targetPane.replayCursorTime,
            mtfDemandGen: getPaneMtfDemandGen(res.pane_id),
            trendMagicTableVisible: useChartSettingsStore.getState().trendMagicTableVisible,
          });
          return {
            applying: false,
            contextRevision: Math.max(state.contextRevision, res.context_revision),
            indicatorsByPane: {
              ...state.indicatorsByPane,
              [res.pane_id]: mergedIndicators,
            },
            indicatorScopeByPane: {
              ...state.indicatorScopeByPane,
              [res.pane_id]: extractIndicatorBindingScopeKey(targetScopeKey),
            },
            ...(keepNewerPreview ? {} : { previewResult: null, previewDraftFingerprint: null }),
            error: null,
            notice: `Applied indicator "${res.name}" (${res.indicator_id}).`,
          };
        });
        if (
          useChartSettingsStore.getState().trendMagicTableVisible &&
          resolvedMtfSpec?.eligible === true
        ) {
          void get().requestPaneIndicatorsRefresh(res.pane_id, { reason: "resync" });
        }
        return res;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return null;
        }
        set({ applying: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return null;
        }
        if (err instanceof ApiError) {
          const code = getApiErrorCode(err);
          if (err.status === 409 && code === "revision_conflict") {
            if (drawingScope !== null) {
              await useDrawingStore.getState().loadScope(drawingScope);
            }
            if (requestEpoch === get().sessionEpoch) {
              set({
                error: "Drawing revision conflict — synced to latest revision. Retry commit.",
              });
            }
            return null;
          }
          if (err.status === 409 && code === "indicator_workflow_order") {
            set((state) => {
              const keepNewerPreview = state.previewResult !== preview;
              return {
                ...(keepNewerPreview ? {} : { previewResult: null, previewDraftFingerprint: null }),
                error:
                  err.detail ||
                  "Indicator workflow out of order or context changed — please re-run Preview.",
              };
            });
            return null;
          }
        }
        set({
          error: err instanceof Error ? err.message : "Failed to apply indicator",
        });
        return null;
      } finally {
        if (applyController === controller) {
          applyController = null;
          applyTargetPaneId = null;
        }
        if (activeApplyOp === opId && requestEpoch === get().sessionEpoch) {
          set({ applying: false });
        }
      }
    },

    removeActiveIndicator: async (paneId, indicatorId) => {
      const requestEpoch = get().sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedScopeKey = paneTrackMeta.get(paneId)?.scopeKey;

      const opId = ++activeRemoveOp;
      let paneMap = removeControllersByPane.get(paneId);
      if (paneMap === undefined) {
        paneMap = new Map();
        removeControllersByPane.set(paneId, paneMap);
      }
      paneMap.get(indicatorId)?.abort();
      const controller = new AbortController();
      paneMap.set(indicatorId, controller);

      set({ removingId: indicatorId, error: null, notice: null });
      try {
        const res = await removeAgentIndicator(
          indicatorId,
          {
            workspace_id: get().workspaceId,
            pane_id: paneId,
          },
          controller.signal,
        );
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return false;
        }
        if ((paneScopeGen.get(paneId) ?? 0) !== capturedGen) {
          return false;
        }
        const currentScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
        if (
          currentScopeKey !== undefined &&
          capturedScopeKey !== undefined &&
          currentScopeKey !== capturedScopeKey
        ) {
          return false;
        }
        const prevRev = indicatorRevisionByPane.get(res.pane_id) ?? 0;
        if (res.context_revision < prevRev) {
          set((state) => ({
            removingId: state.removingId === indicatorId ? null : state.removingId,
          }));
          return true;
        }
        const normalizedIndicators = normalizeServerIndicators(
          res.pane_id,
          res.indicators,
          res.context_revision,
        );
        const scopeToStore =
          paneTrackMeta.get(res.pane_id)?.bindingScopeKey ??
          localRenderedPaneMeta.get(res.pane_id)?.bindingScopeKey ??
          (currentScopeKey ?? capturedScopeKey !== undefined
            ? extractIndicatorBindingScopeKey((currentScopeKey ?? capturedScopeKey)!)
            : undefined);
        indicatorRevisionByPane.set(res.pane_id, res.context_revision);
        let shouldReloadBt7hClosed = false;
        set((state) => {
          const mergedWithBt7h = preserveClosedBt7hBoxesIfEnabled(
            state.showClosedBt7h,
            state.indicatorsByPane[res.pane_id],
            normalizedIndicators,
          );
          const meta = resolvePaneMtfContext(res.pane_id, state);
          const mergedIndicators = mergeCapabilityOnlyIndicators({
            existingIndicators: state.indicatorsByPane[res.pane_id],
            incomingIndicators: mergedWithBt7h,
            paneId: res.pane_id,
            scopeKey: meta.scopeKey ?? currentScopeKey ?? capturedScopeKey,
            playbackMode: meta.playbackMode,
            replayCursorTime: meta.replayCursorTime,
            mtfDemandGen: getPaneMtfDemandGen(res.pane_id),
            trendMagicTableVisible: useChartSettingsStore.getState().trendMagicTableVisible,
          });
          shouldReloadBt7hClosed =
            state.showClosedBt7h && normalizedIndicators.some(mayNeedBt7hClosedReload);
          const prevDismissed = state.dismissedDefaultIndicatorsByPane[res.pane_id] ?? [];
          const shouldRecordDismissed =
            DEFAULT_AUTO_INDICATOR_IDS.has(indicatorId) && !prevDismissed.includes(indicatorId);
          return {
            removingId: state.removingId === indicatorId ? null : state.removingId,
            contextRevision: Math.max(state.contextRevision, res.context_revision),
            indicatorsByPane: {
              ...state.indicatorsByPane,
              [res.pane_id]: mergedIndicators,
            },
            ...(shouldRecordDismissed
              ? {
                  dismissedDefaultIndicatorsByPane: {
                    ...state.dismissedDefaultIndicatorsByPane,
                    [res.pane_id]: [...prevDismissed, indicatorId],
                  },
                }
              : {}),
            ...(scopeToStore !== undefined
              ? {
                  indicatorScopeByPane: {
                    ...state.indicatorScopeByPane,
                    [res.pane_id]: scopeToStore,
                  },
                }
              : {}),
            notice: `Removed indicator ${indicatorId}.`,
          };
        });
        if (shouldReloadBt7hClosed) {
          void get().loadPaneIndicators(res.pane_id, { forceReload: true });
        }
        return true;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          requestEpoch !== get().sessionEpoch ||
          isAbortError(err)
        ) {
          return false;
        }
        set((state) => ({
          removingId: state.removingId === indicatorId ? null : state.removingId,
        }));
        if (handlePossibleAuthError(err, requestEpoch)) {
          return false;
        }
        set({
          error: err instanceof Error ? err.message : "Failed to remove indicator",
        });
        return false;
      } finally {
        const curMap = removeControllersByPane.get(paneId);
        if (curMap?.get(indicatorId) === controller) {
          curMap.delete(indicatorId);
          if (curMap.size === 0) {
            removeControllersByPane.delete(paneId);
          }
        }
        if (activeRemoveOp === opId && requestEpoch === get().sessionEpoch) {
          set((state) => ({
            removingId: state.removingId === indicatorId ? null : state.removingId,
          }));
        }
      }
    },

    ensureDefaultIndicatorsForPane: async (paneId) => {
      const stateAtStart = get();
      const loadedIndicators = stateAtStart.indicatorsByPane[paneId];
      if (loadedIndicators === undefined) {
        return [];
      }
      const hydrationEntry = stateAtStart.hydrationByPane[paneId];
      if (hydrationEntry?.status !== "hydrated") {
        return [];
      }
      const workspacePane = stateAtStart.workspaceContext?.panes.find(
        (p) => p.pane_id === paneId,
      );
      const contractId = workspacePane?.contract_id?.trim() || null;
      if (contractId === null) {
        return [];
      }
      const requestEpoch = stateAtStart.sessionEpoch;
      const activeBootId =
        stateAtStart.activeHealthBootId ?? activeTableServerBootId ?? null;
      if (activeBootId !== null) {
        const hydratedBootId =
          indicatorHydratedBootIdByPane.get(paneId) ??
          hydrationEntry.bootId ??
          null;
        if (hydratedBootId !== activeBootId) {
          return [];
        }
      }
      const bootId = activeBootId ?? "default";
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedMtfCtx = resolvePaneMtfContext(paneId, stateAtStart);
      const capturedPlaybackMode = capturedMtfCtx.playbackMode;
      const capturedReplayCursorTime = capturedMtfCtx.replayCursorTime;
      const targetScopeKey =
        paneTrackMeta.get(paneId)?.scopeKey ??
        (workspacePane !== undefined
          ? buildPaneScopeKey({
              root_symbol: workspacePane.root_symbol,
              contract_id: contractId,
              timeframe: workspacePane.timeframe,
              live_mode: workspacePane.live_mode,
            })
          : undefined);
      const matchesHydrationScope = (
        hydrationScopeKey: string,
        scopeKey: string | undefined,
      ): boolean =>
        scopeKey === undefined ||
        hydrationScopeKey.length === 0 ||
        hydrationScopeKey === scopeKey ||
        hydrationScopeKey.endsWith(`|${scopeKey}`);
      if (!matchesHydrationScope(hydrationEntry.scopeKey, targetScopeKey)) {
        return [];
      }
      const inFlightScopeKey = `${paneId}|${requestEpoch}|${bootId}|${targetScopeKey ?? "no-scope"}`;
      const dedupKey = `${inFlightScopeKey}|${capturedGen}`;

      const prevActive = defaultIndicatorEnsureControllersByPane.get(paneId);
      if (prevActive !== undefined) {
        if (prevActive.inFlightScopeKey === inFlightScopeKey) {
          return [];
        }
        prevActive.controller.abort();
      }
      if (defaultIndicatorEnsureKeys.has(dedupKey)) {
        return [];
      }

      const existingIds = new Set(loadedIndicators.map((item) => item.indicator_id));
      const dismissedIds = new Set(
        stateAtStart.dismissedDefaultIndicatorsByPane[paneId] ?? [],
      );
      const missingPresets = DEFAULT_AUTO_INDICATOR_PRESETS.filter((presetKey) => {
        const indicatorId = AGENT_RULE_PRESETS[presetKey].indicator_id;
        return (
          typeof indicatorId === "string" &&
          indicatorId.length > 0 &&
          !existingIds.has(indicatorId) &&
          !dismissedIds.has(indicatorId)
        );
      });

      defaultIndicatorEnsureKeys.add(dedupKey);
      if (missingPresets.length === 0) {
        return [];
      }

      const controller = new AbortController();
      defaultIndicatorEnsureControllersByPane.set(paneId, {
        inFlightScopeKey,
        dedupKey,
        controller,
      });
      const appliedIds: string[] = [];
      let completedCleanly = false;
      let hadFailure = false;

      const shouldSkipPreset = (indicatorId: string): boolean => {
        const cur = get();
        return (
          (cur.dismissedDefaultIndicatorsByPane[paneId] ?? []).includes(
            indicatorId,
          ) ||
          (cur.indicatorsByPane[paneId] ?? []).some(
            (item) => item.indicator_id === indicatorId,
          )
        );
      };

      const isStale = (): boolean => {
        const cur = get();
        const curBootId = cur.activeHealthBootId ?? activeTableServerBootId ?? "default";
        if (
          controller.signal.aborted ||
          cur.sessionEpoch !== requestEpoch ||
          curBootId !== bootId ||
          (paneScopeGen.get(paneId) ?? 0) !== capturedGen
        ) {
          return true;
        }
        const curHydration = cur.hydrationByPane[paneId];
        if (curHydration?.status !== "hydrated") {
          return true;
        }
        const curMtfCtx = resolvePaneMtfContext(paneId, cur);
        if (
          curMtfCtx.playbackMode !== capturedPlaybackMode ||
          curMtfCtx.replayCursorTime !== capturedReplayCursorTime
        ) {
          return true;
        }
        const curWsPane = cur.workspaceContext?.panes.find((p) => p.pane_id === paneId);
        const curScopeKey =
          paneTrackMeta.get(paneId)?.scopeKey ??
          (curWsPane !== undefined && curWsPane.contract_id?.trim()
            ? buildPaneScopeKey({
                root_symbol: curWsPane.root_symbol,
                contract_id: curWsPane.contract_id.trim(),
                timeframe: curWsPane.timeframe,
                live_mode: curWsPane.live_mode,
              })
            : undefined);
        if (!matchesHydrationScope(curHydration.scopeKey, curScopeKey ?? targetScopeKey)) {
          return true;
        }
        return (
          curScopeKey !== undefined &&
          targetScopeKey !== undefined &&
          curScopeKey !== targetScopeKey
        );
      };

      try {
        for (const presetKey of missingPresets) {
          if (isStale()) {
            return appliedIds;
          }
          const spec = AGENT_RULE_PRESETS[presetKey];
          const specIndicatorId = spec.indicator_id;
          if (typeof specIndicatorId !== "string" || specIndicatorId.length === 0) {
            continue;
          }
          if (shouldSkipPreset(specIndicatorId)) {
            continue;
          }
          const curState = get();

          try {
            const validated = await validateAgentIndicator(
              {
                tier: "rule_spec",
                rule_spec: spec,
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
              },
              controller.signal,
            );
            if (isStale()) {
              return appliedIds;
            }
            if (validated === undefined || !validated.valid) {
              hadFailure = true;
              continue;
            }
            if (shouldSkipPreset(specIndicatorId)) {
              continue;
            }

            const previewed = await previewAgentIndicator(
              {
                workspace_id: curState.workspaceId,
                pane_id: paneId,
                tier: "rule_spec",
                rule_spec: spec,
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
                spec_digest: validated.spec_digest,
                contract_id: contractId,
                ...(capturedReplayCursorTime !== null
                  ? { replay_cursor_time: capturedReplayCursorTime }
                  : {}),
                include_mtf_table: false,
              },
              controller.signal,
            );
            if (isStale()) {
              return appliedIds;
            }
            if (previewed === undefined || !previewed.preview_token) {
              hadFailure = true;
              continue;
            }
            if (shouldSkipPreset(specIndicatorId)) {
              continue;
            }

            const res = await applyAgentIndicator(
              {
                workspace_id: curState.workspaceId,
                pane_id: paneId,
                tier: "rule_spec",
                rule_spec: spec,
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
                spec_digest: previewed.spec_digest,
                preview_token: previewed.preview_token,
                contract_id: contractId,
                ...(capturedReplayCursorTime !== null
                  ? { replay_cursor_time: capturedReplayCursorTime }
                  : {}),
                include_mtf_table: false,
              },
              controller.signal,
            );
            if (isStale()) {
              return appliedIds;
            }
            if (res === undefined || res.mode !== "live_indicator") {
              continue;
            }
            if (shouldSkipPreset(specIndicatorId)) {
              continue;
            }

            const prevRev = indicatorRevisionByPane.get(res.pane_id) ?? 0;
            if (res.context_revision < prevRev) {
              continue;
            }
            indicatorRevisionByPane.set(res.pane_id, res.context_revision);
            const fallbackMtfSpec: AgentMtfTableSpec | undefined =
              spec.detection_rule.kind === "trend_magic"
                ? {
                    eligible: spec.detection_rule.show_mtf_table ?? true,
                    default_position:
                      spec.detection_rule.mtf_table_position ?? "top_right",
                    timeframes: spec.detection_rule.mtf_timeframes ?? [
                      "405m",
                      "135m",
                      "45m",
                      "15m",
                    ],
                  }
                : undefined;
            const resolvedMtfSpec =
              res.mtf_table_spec !== undefined ? res.mtf_table_spec : fallbackMtfSpec;
            const applyBaseOutputs = stripTablesFromOutputs(res.outputs);
            const nextRecord: AgentActiveIndicator = {
              indicator_id: res.indicator_id,
              name: res.name,
              tier: res.tier,
              detection_kind:
                res.detection_kind !== undefined
                  ? res.detection_kind
                  : spec.detection_rule.kind,
              spec_digest: res.spec_digest,
              confirmation_timing: "on_bar_close",
              repaint_allowed: false,
              applied_at_utc: Math.floor(Date.now() / 1000),
              ...(resolvedMtfSpec !== undefined
                ? { mtf_table_spec: resolvedMtfSpec }
                : {}),
              outputs: applyBaseOutputs,
            };
            set((state) => {
              const existing = state.indicatorsByPane[res.pane_id] ?? [];
              const filtered = existing.filter(
                (item) => item.indicator_id !== res.indicator_id,
              );
              const paneMeta = resolvePaneMtfContext(res.pane_id, state);
              const effectiveScopeKey = paneMeta.scopeKey ?? targetScopeKey;
              const mergedIndicators = mergeCapabilityOnlyIndicators({
                existingIndicators: existing,
                incomingIndicators: [...filtered, nextRecord],
                paneId: res.pane_id,
                scopeKey: effectiveScopeKey,
                playbackMode: paneMeta.playbackMode,
                replayCursorTime: paneMeta.replayCursorTime,
                mtfDemandGen: getPaneMtfDemandGen(res.pane_id),
                trendMagicTableVisible:
                  useChartSettingsStore.getState().trendMagicTableVisible,
              });
              return {
                contextRevision: Math.max(
                  state.contextRevision,
                  res.context_revision,
                ),
                indicatorsByPane: {
                  ...state.indicatorsByPane,
                  [res.pane_id]: mergedIndicators,
                },
                ...(effectiveScopeKey !== undefined
                  ? {
                      indicatorScopeByPane: {
                        ...state.indicatorScopeByPane,
                        [res.pane_id]:
                          extractIndicatorBindingScopeKey(effectiveScopeKey),
                      },
                    }
                  : {}),
              };
            });
            appliedIds.push(specIndicatorId);
            if (
              useChartSettingsStore.getState().trendMagicTableVisible &&
              resolvedMtfSpec?.eligible === true
            ) {
              void get().requestPaneIndicatorsRefresh(res.pane_id, {
                reason: "resync",
              });
            }
          } catch (err: unknown) {
            if (isAbortError(err) || isStale()) {
              return appliedIds;
            }
            // Fail soft: background default auto-load never crashes or sets error state.
            hadFailure = true;
            continue;
          }
        }
        completedCleanly = !isStale();
        return appliedIds;
      } finally {
        if (!completedCleanly || hadFailure) {
          defaultIndicatorEnsureKeys.delete(dedupKey);
        }
        if (defaultIndicatorEnsureControllersByPane.get(paneId)?.controller === controller) {
          defaultIndicatorEnsureControllersByPane.delete(paneId);
        }
      }
    },

    undoAgentScope: async (paneId, drawingScope) => {
      const requestEpoch = get().sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
      const isScopeStillValid = () =>
        requestEpoch === get().sessionEpoch &&
        (paneScopeGen.get(paneId) ?? 0) === capturedGen &&
        doesTrackedPaneMatchDrawingScope(paneId, drawingScope, capturedScopeKey);

      if (!drawingScope.contractId) {
        set({ error: "No resolved contract scope for Undo." });
        return false;
      }
      if (!doesTrackedPaneMatchDrawingScope(paneId, drawingScope, capturedScopeKey)) {
        set({ error: "Pane scope changed before Undo; refresh before retrying." });
        return false;
      }
      if (!(await ensureContextSyncedForAction(requestEpoch))) {
        return false;
      }
      if (
        !isScopeStillValid() ||
        foreignWsScopePanes.has(paneId) ||
        pendingScopeChangePanes.has(paneId)
      ) {
        return false;
      }

      const scopeKey = buildDrawingScopeKey(
        drawingScope.symbol,
        drawingScope.contractId,
        drawingScope.paneId,
      );
      let scopeState = useDrawingStore.getState().scopes[scopeKey];
      if (!scopeState || !scopeState.initialized) {
        await useDrawingStore.getState().loadScope(drawingScope);
        if (!isScopeStillValid()) {
          return false;
        }
        scopeState = useDrawingStore.getState().scopes[scopeKey];
      }
      const expectedRevision = scopeState?.scopeRevision ?? 0;

      const opId = ++activeUndoRedoOp;
      undoRedoController?.abort();
      const controller = new AbortController();
      undoRedoController = controller;
      undoRedoTargetPaneId = paneId;
      set({ undoingObjects: true, error: null, notice: null });

      try {
        const res = await undoAgentObjects(
          {
            workspace_id: get().workspaceId,
            pane_id: paneId,
            expected_revision: expectedRevision,
            idempotency_key: generateIdempotencyKey(),
          },
          controller.signal,
        );
        if (controller.signal.aborted || !isScopeStillValid()) {
          return false;
        }
        await useDrawingStore.getState().loadScope(drawingScope);
        if (controller.signal.aborted || !isScopeStillValid()) {
          return false;
        }
        set({
          undoingObjects: false,
          notice: `Undo complete (rev ${res.scope_revision}).`,
        });
        return true;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return false;
        }
        set({ undoingObjects: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return false;
        }
        if (err instanceof ApiError && err.status === 409 && getApiErrorCode(err) === "revision_conflict") {
          await useDrawingStore.getState().loadScope(drawingScope);
          if (!isScopeStillValid()) {
            return false;
          }
        }
        set({
          error: err instanceof Error ? err.message : "Agent undo failed",
        });
        return false;
      } finally {
        if (undoRedoController === controller) {
          undoRedoController = null;
          undoRedoTargetPaneId = null;
        }
        if (activeUndoRedoOp === opId && requestEpoch === get().sessionEpoch) {
          set({ undoingObjects: false });
        }
      }
    },

    redoAgentScope: async (paneId, drawingScope) => {
      const requestEpoch = get().sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      const capturedScopeKey = paneTrackMeta.get(paneId)?.scopeKey;
      const isScopeStillValid = () =>
        requestEpoch === get().sessionEpoch &&
        (paneScopeGen.get(paneId) ?? 0) === capturedGen &&
        doesTrackedPaneMatchDrawingScope(paneId, drawingScope, capturedScopeKey);

      if (!drawingScope.contractId) {
        set({ error: "No resolved contract scope for Redo." });
        return false;
      }
      if (!doesTrackedPaneMatchDrawingScope(paneId, drawingScope, capturedScopeKey)) {
        set({ error: "Pane scope changed before Redo; refresh before retrying." });
        return false;
      }
      if (!(await ensureContextSyncedForAction(requestEpoch))) {
        return false;
      }
      if (
        !isScopeStillValid() ||
        foreignWsScopePanes.has(paneId) ||
        pendingScopeChangePanes.has(paneId)
      ) {
        return false;
      }

      const scopeKey = buildDrawingScopeKey(
        drawingScope.symbol,
        drawingScope.contractId,
        drawingScope.paneId,
      );
      let scopeState = useDrawingStore.getState().scopes[scopeKey];
      if (!scopeState || !scopeState.initialized) {
        await useDrawingStore.getState().loadScope(drawingScope);
        if (!isScopeStillValid()) {
          return false;
        }
        scopeState = useDrawingStore.getState().scopes[scopeKey];
      }
      const expectedRevision = scopeState?.scopeRevision ?? 0;

      const opId = ++activeUndoRedoOp;
      undoRedoController?.abort();
      const controller = new AbortController();
      undoRedoController = controller;
      undoRedoTargetPaneId = paneId;
      set({ undoingObjects: true, error: null, notice: null });

      try {
        const res = await redoAgentObjects(
          {
            workspace_id: get().workspaceId,
            pane_id: paneId,
            expected_revision: expectedRevision,
            idempotency_key: generateIdempotencyKey(),
          },
          controller.signal,
        );
        if (controller.signal.aborted || !isScopeStillValid()) {
          return false;
        }
        await useDrawingStore.getState().loadScope(drawingScope);
        if (controller.signal.aborted || !isScopeStillValid()) {
          return false;
        }
        set({
          undoingObjects: false,
          notice: `Redo complete (rev ${res.scope_revision}).`,
        });
        return true;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return false;
        }
        set({ undoingObjects: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return false;
        }
        if (err instanceof ApiError && err.status === 409 && getApiErrorCode(err) === "revision_conflict") {
          await useDrawingStore.getState().loadScope(drawingScope);
          if (!isScopeStillValid()) {
            return false;
          }
        }
        set({
          error: err instanceof Error ? err.message : "Agent redo failed",
        });
        return false;
      } finally {
        if (undoRedoController === controller) {
          undoRedoController = null;
          undoRedoTargetPaneId = null;
        }
        if (activeUndoRedoOp === opId && requestEpoch === get().sessionEpoch) {
          set({ undoingObjects: false });
        }
      }
    },

    capturePaneSnapshot: async (paneId) => {
      const requestEpoch = get().sessionEpoch;
      const capturedGen = paneScopeGen.get(paneId) ?? 0;
      if (!(await ensureContextSyncedForAction(requestEpoch))) {
        return null;
      }
      if (requestEpoch !== get().sessionEpoch || (paneScopeGen.get(paneId) ?? 0) !== capturedGen) {
        return null;
      }
      const provider = captureProviders.get(paneId);
      if (provider === undefined) {
        set({ error: `No chart screenshot provider registered for ${paneId}.` });
        return null;
      }

      const opId = ++activeCaptureOp;
      captureController?.abort();
      const controller = new AbortController();
      captureController = controller;
      captureTargetPaneId = paneId;
      set({ capturing: true, error: null, notice: null });

      try {
        const payload = await provider();
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        if (payload === null) {
          set({
            capturing: false,
            error: "Chart canvas screenshot unavailable (takeScreenshot not supported).",
          });
          return null;
        }
        const prefix = "data:image/png;base64,";
        if (
          typeof payload.imageDataUrl !== "string" ||
          !payload.imageDataUrl.startsWith(prefix) ||
          payload.imageDataUrl.length <= prefix.length
        ) {
          set({
            capturing: false,
            error: "Invalid PNG screenshot data URL (must start with data:image/png;base64,).",
          });
          return null;
        }
        const width = Math.trunc(payload.width);
        const height = Math.trunc(payload.height);
        if (
          !Number.isInteger(payload.width) ||
          !Number.isInteger(payload.height) ||
          width < 1 ||
          width > 16384 ||
          height < 1 ||
          height > 16384
        ) {
          set({
            capturing: false,
            error: "Invalid PNG dimensions: width and height must be integers in [1, 16384].",
          });
          return null;
        }

        const localMeta = localRenderedPaneMeta.get(paneId);
        const paneCtx = get().workspaceContext?.panes.find((p) => p.pane_id === paneId);
        const paneCtxScopeKey = paneCtx !== undefined ? buildPaneScopeKey(paneCtx) : undefined;
        const canvasMode: PlaybackMode =
          payload.renderedPlaybackMode ?? localMeta?.playbackMode ?? "live";
        const canvasCursor: number | null =
          canvasMode === "replay"
            ? (payload.renderedReplayCursorTime ?? localMeta?.replayCursorTime ?? null)
            : null;
        const rawVisibleRange =
          payload.visibleTimeRange !== undefined
            ? payload.visibleTimeRange
            : canvasMode === "replay"
              ? (() => {
                  const cached = get().visibleRangesByPane[paneId];
                  if (cached !== undefined && canvasCursor !== null && cached.to > canvasCursor) {
                    return null;
                  }
                  return cached ?? paneCtx?.visible_time_range;
                })()
              : (get().visibleRangesByPane[paneId] ?? paneCtx?.visible_time_range);
        const visibleRange = normalizeAgentVisibleTimeRange(rawVisibleRange);

        const isForeignScope = foreignWsScopePanes.has(paneId);
        const isRenderedScopeMismatch =
          payload.renderedScopeKey !== undefined &&
          localMeta !== undefined &&
          payload.renderedScopeKey !== localMeta.scopeKey;
        const isWorkspaceScopeMismatch =
          paneCtxScopeKey !== undefined &&
          ((payload.renderedScopeKey !== undefined &&
            payload.renderedScopeKey !== paneCtxScopeKey) ||
            (localMeta !== undefined && localMeta.scopeKey !== paneCtxScopeKey));
        const isWorkspaceReplayMismatch =
          paneCtx !== undefined &&
          (paneCtx.playback_mode !== canvasMode ||
            (paneCtx.playback_mode === "replay" && paneCtx.replay_cursor_time !== canvasCursor));
        const isReplayBoundsInvalid =
          canvasMode === "replay" &&
          (canvasCursor === null ||
            (visibleRange !== null && visibleRange.to > canvasCursor) ||
            (payload.maxRenderedBarTime !== undefined &&
              payload.maxRenderedBarTime !== null &&
              payload.maxRenderedBarTime > canvasCursor));

        if (
          isForeignScope ||
          isRenderedScopeMismatch ||
          isWorkspaceScopeMismatch ||
          isWorkspaceReplayMismatch ||
          isReplayBoundsInvalid
        ) {
          set({
            capturing: false,
            error:
              "Chart canvas state is out of sync with workspace replay/scope state; sync before capturing.",
          });
          return null;
        }

        const res = await uploadAgentCapture(
          {
            workspace_id: get().workspaceId,
            pane_id: paneId,
            image_data_url: payload.imageDataUrl,
            width,
            height,
            playback_mode: canvasMode,
            replay_cursor_time: canvasCursor,
            visible_time_range: visibleRange,
          },
          controller.signal,
        );
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return null;
        }
        set({
          capturing: false,
          lastCapture: res,
          error: null,
          notice: `Captured ${res.width}x${res.height} PNG for ${res.pane_id} (${res.playback_mode}).`,
        });
        return res;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return null;
        }
        set({ capturing: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return null;
        }
        set({
          error: err instanceof Error ? err.message : "Failed to upload PNG capture",
        });
        return null;
      } finally {
        if (captureController === controller) {
          captureController = null;
          captureTargetPaneId = null;
        }
        if (activeCaptureOp === opId && requestEpoch === get().sessionEpoch) {
          set({ capturing: false });
        }
      }
    },

    loadMcpTools: async () => {
      const requestEpoch = get().sessionEpoch;
      const opId = ++activeMcpOp;
      mcpController?.abort();
      const controller = new AbortController();
      mcpController = controller;
      set({ mcpToolsLoading: true, error: null });

      try {
        const res = await fetchAgentMcpTools(controller.signal);
        if (controller.signal.aborted || requestEpoch !== get().sessionEpoch) {
          return [];
        }
        set({
          mcpTools: res.tools,
          mcpToolsLoaded: true,
          mcpToolsLoading: false,
        });
        return res.tools;
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          isAbortError(err) ||
          requestEpoch !== get().sessionEpoch
        ) {
          return [];
        }
        set({ mcpToolsLoading: false });
        if (handlePossibleAuthError(err, requestEpoch)) {
          return [];
        }
        set({
          error: err instanceof Error ? err.message : "Failed to load MCP tools",
        });
        return [];
      } finally {
        if (mcpController === controller) {
          mcpController = null;
        }
        if (activeMcpOp === opId && requestEpoch === get().sessionEpoch) {
          set({ mcpToolsLoading: false });
        }
      }
    },

    reset: () => {
      abortAllAgentControllers();
      captureProviders.clear();
      paneTrackMeta.clear();
      paneScopeGen.clear();
      indicatorRevisionByPane.clear();
      set((state) => ({
        isOpen: false,
        workspaceId: "default",
        workspaceContext: null,
        contextRevision: 0,
        localDirtyGeneration: 0,
        syncedGeneration: 0,
        lastSyncedFingerprint: null,
        visibleRangesByPane: {},
        tier: "rule_spec",
        selectedPreset: "fvg",
        ruleSpecText: formatRuleSpecJson(AGENT_RULE_PRESETS.fvg),
        customCode: DEFAULT_CUSTOM_INDICATOR_CODE,
        customParamsText: "{}",
        customName: "Custom Indicator",
        confirmationTiming: "on_bar_close",
        repaintAllowed: false,
        validationResult: null,
        validatedDraftFingerprint: null,
        previewResult: null,
        previewDraftFingerprint: null,
        indicatorsByPane: {},
        indicatorScopeByPane: {},
        dismissedDefaultIndicatorsByPane: {},
        replayCutoffUtcByPane: {},
        hydrationByPane: {},
        hydrationGenByPane: {},
        mcpTools: [],
        mcpToolsLoaded: false,
        mcpToolsLoading: false,
        showLines: true,
        showBoxes: true,
        showMarkers: true,
        showPreview: true,
        showClosedBt7h: false,
        syncingContext: false,
        validating: false,
        previewing: false,
        applying: false,
        removingId: null,
        capturing: false,
        undoingObjects: false,
        lastCapture: null,
        error: null,
        notice: null,
        liveFeedState: null,
        wsConnectionState: null,
        hubConnected: null,
        globalRecoveryActive: null,
        activeHealthBootId: null,
        lastHealthStatusSeq: 0,
        hasAuthoritativeContractsSnapshot: false,
        awaitingCompleteHealthSnapshot: false,
        contractHealthByKey: {},
        tableCapacityStaleByPane: {},
        tableQualityStatusByPane: {},
        sessionEpoch: state.sessionEpoch + 1,
      }));
    },
  };
});

let lastObservedTrendMagicTableVisible = useChartSettingsStore.getState().trendMagicTableVisible;
useChartSettingsStore.subscribe((settingsState) => {
  const nextVisible = settingsState.trendMagicTableVisible;
  if (nextVisible === lastObservedTrendMagicTableVisible) {
    return;
  }
  lastObservedTrendMagicTableVisible = nextVisible;
  globalMtfDemandGen += 1;
  clearAllPaneFormingFlushTimers();
  if (!nextVisible) {
    mtfTableProvenanceByPane.clear();
    useAgentStore.setState((agentState) => {
      let changed = false;
      const nextIndicatorsByPane: Record<string, AgentActiveIndicator[]> = {
        ...agentState.indicatorsByPane,
      };
      for (const [pid, inds] of Object.entries(agentState.indicatorsByPane)) {
        const meta = resolvePaneMtfContext(pid, agentState);
        const sanitized = mergeCapabilityOnlyIndicators({
          existingIndicators: inds,
          incomingIndicators: inds,
          paneId: pid,
          scopeKey: meta.scopeKey,
          playbackMode: meta.playbackMode,
          replayCursorTime: meta.replayCursorTime,
          mtfDemandGen: getPaneMtfDemandGen(pid),
          trendMagicTableVisible: false,
        });
        if (sanitized.some((ind, idx) => ind !== inds[idx])) {
          nextIndicatorsByPane[pid] = sanitized;
          changed = true;
        }
      }
      return changed ? { indicatorsByPane: nextIndicatorsByPane } : agentState;
    });
    return;
  }

  const agentState = useAgentStore.getState();
  const visiblePaneIds =
    agentState.workspaceContext !== null
      ? new Set(agentState.workspaceContext.panes.map((p) => p.pane_id))
      : null;
  for (const [pid, inds] of Object.entries(agentState.indicatorsByPane)) {
    if (visiblePaneIds !== null && !visiblePaneIds.has(pid)) {
      continue;
    }
    if (selectActiveTrendMagicTableIndicator(inds) !== null) {
      void agentState.requestPaneIndicatorsRefresh(pid, { reason: "table_shown" });
    }
  }
});
