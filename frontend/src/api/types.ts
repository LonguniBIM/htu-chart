export type RootSymbol = "MES" | "MNQ" | "MYM" | "MGC" | "6E" | "6B" | "6A";

export type CanonicalTimeframe = "1m" | "3m" | "5m" | "15m" | "30m" | "1h" | "4h" | "1d";

export type Timeframe = string;

export type PlaybackMode = "live" | "replay";

export type LayoutTemplateId =
  | "1-single"
  | "2-cols"
  | "2-rows"
  | "3-cols"
  | "3-rows"
  | "3-left-main"
  | "3-right-main"
  | "3-top-main"
  | "3-bottom-main"
  | "4-grid-2x2"
  | "4-cols"
  | "4-rows"
  | "4-left-main"
  | "4-top-main"
  | "5-top2-bot3"
  | "5-left-main-4"
  | "6-grid-3x2"
  | "6-grid-2x3"
  | "7-top3-bot4"
  | "8-grid-4x2"
  | "8-grid-2x4";

export const ROOT_SYMBOLS: readonly RootSymbol[] = ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"];

export const TIMEFRAMES: readonly Timeframe[] = [
  "1m",
  "3m",
  "5m",
  "15m",
  "30m",
  "1h",
  "4h",
  "1d",
];

export const DEFAULT_DISPLAY_TIMEFRAMES: readonly string[] = [
  "5m",
  "15m",
  "45m",
  "135m",
  "405m",
  "1d",
];

export const LIVE_WS_TIMEFRAMES: readonly string[] = [
  "1m",
  "5m",
  "15m",
  "45m",
  "1h",
  "135m",
  "4h",
  "405m",
  "1d",
];

export function isLiveWsTimeframe(tf: Timeframe): boolean {
  return LIVE_WS_TIMEFRAMES.includes(tf);
}

export function formatTimeframeLabel(tf: string): string {
  const norm = tf.trim().toLowerCase();
  if (norm === "1d" || norm === "d") {
    return "D";
  }
  return norm;
}

export function parseCustomInterval(amount: number, unit: "m" | "h" | "d"): string | null {
  if (!Number.isFinite(amount)) {
    return null;
  }
  const intVal = Math.round(amount);
  if (intVal < 1) {
    return null;
  }
  if (unit === "d") {
    return intVal === 1 ? "1d" : null;
  }
  if (unit === "m") {
    return intVal <= 1440 ? `${intVal}m` : null;
  }
  return intVal <= 24 ? `${intVal}h` : null;
}

export function timeframeToSeconds(tf: string): number {
  const norm = tf.trim().toLowerCase();
  if (norm === "1d" || norm === "d") {
    return 86400;
  }
  const match = /^([1-9]\d*)(m|h)$/.exec(norm);
  if (!match) {
    return 300;
  }
  const amount = Number(match[1]);
  return match[2] === "h" ? amount * 3600 : amount * 60;
}

export const LAYOUT_TEMPLATE_PANE_COUNTS: Record<LayoutTemplateId, number> = {
  "1-single": 1,
  "2-cols": 2,
  "2-rows": 2,
  "3-cols": 3,
  "3-rows": 3,
  "3-left-main": 3,
  "3-right-main": 3,
  "3-top-main": 3,
  "3-bottom-main": 3,
  "4-grid-2x2": 4,
  "4-cols": 4,
  "4-rows": 4,
  "4-left-main": 4,
  "4-top-main": 4,
  "5-top2-bot3": 5,
  "5-left-main-4": 5,
  "6-grid-3x2": 6,
  "6-grid-2x3": 6,
  "7-top3-bot4": 7,
  "8-grid-4x2": 8,
  "8-grid-2x4": 8,
};

export interface SyncConfig {
  symbol: boolean;
  interval: boolean;
  crosshair: boolean;
  time: boolean;
  dateRange: boolean;
}

export interface PaneConfig {
  pane_id: string;
  root_symbol: RootSymbol;
  timeframe: Timeframe;
  live_mode: boolean;
  playback_mode: PlaybackMode;
}

export interface LayoutRecord {
  id: string;
  name: string;
  template_id: LayoutTemplateId;
  panes: PaneConfig[];
  sync_config: SyncConfig;
  is_default: boolean;
  created_at_utc: number;
  updated_at_utc: number;
}

export interface LayoutPayload {
  name: string;
  template_id: LayoutTemplateId;
  panes: PaneConfig[];
  sync_config: SyncConfig;
  is_default?: boolean;
}

export interface OhlcvBar {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  is_closed: boolean;
}

export interface BarsQuality {
  is_complete: boolean;
  truncated: boolean;
  provider_gap: boolean;
  quarantined_count: number;
}

export interface MarketClockMetadata {
  server_now_utc: number;
  server_now_ms: number;
  market_open: boolean;
  active_bar_open_utc: number | null;
  active_bar_close_utc: number | null;
  session_close_utc: number | null;
  next_session_open_utc: number | null;
}

const MIN_VALID_CLOCK_MS = 946_684_800_000;

function isFiniteInt(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && Number.isInteger(value);
}

export function decodeMarketClock(raw: unknown): MarketClockMetadata | null {
  if (raw === null || raw === undefined || typeof raw !== "object" || Array.isArray(raw)) {
    return null;
  }
  const obj = raw as Record<string, unknown>;
  const serverNowMs = obj.server_now_ms;
  const serverNowUtc = obj.server_now_utc;
  const marketOpen = obj.market_open;
  if (
    !isFiniteInt(serverNowMs) ||
    serverNowMs < MIN_VALID_CLOCK_MS ||
    !isFiniteInt(serverNowUtc) ||
    serverNowUtc !== Math.floor(serverNowMs / 1000) ||
    typeof marketOpen !== "boolean"
  ) {
    return null;
  }

  let sessionCloseUtc: number | null = null;
  if (obj.session_close_utc !== null && obj.session_close_utc !== undefined) {
    if (!isFiniteInt(obj.session_close_utc) || obj.session_close_utc <= 0) {
      return null;
    }
    sessionCloseUtc = obj.session_close_utc;
  }

  let nextSessionOpenUtc: number | null = null;
  if (obj.next_session_open_utc !== null && obj.next_session_open_utc !== undefined) {
    if (!isFiniteInt(obj.next_session_open_utc) || obj.next_session_open_utc <= 0) {
      return null;
    }
    nextSessionOpenUtc = obj.next_session_open_utc;
  }

  if (marketOpen) {
    const barOpen = obj.active_bar_open_utc;
    const barClose = obj.active_bar_close_utc;
    if (
      !isFiniteInt(barOpen) ||
      !isFiniteInt(barClose) ||
      sessionCloseUtc === null ||
      barOpen <= 0 ||
      !(barOpen < barClose && barClose <= sessionCloseUtc)
    ) {
      return null;
    }
    return {
      server_now_utc: serverNowUtc,
      server_now_ms: serverNowMs,
      market_open: true,
      active_bar_open_utc: barOpen,
      active_bar_close_utc: barClose,
      session_close_utc: sessionCloseUtc,
      next_session_open_utc: nextSessionOpenUtc,
    };
  }

  if (obj.active_bar_open_utc !== null || obj.active_bar_close_utc !== null) {
    return null;
  }

  return {
    server_now_utc: serverNowUtc,
    server_now_ms: serverNowMs,
    market_open: false,
    active_bar_open_utc: null,
    active_bar_close_utc: null,
    session_close_utc: sessionCloseUtc,
    next_session_open_utc: nextSessionOpenUtc,
  };
}

export interface BarsResponse {
  provider: string;
  live: boolean;
  contract_id: string;
  root_symbol: string | null;
  timeframe: Timeframe;
  start_time: number;
  end_time: number;
  count: number;
  include_partial: boolean;
  clock?: MarketClockMetadata | null | undefined;
  quality: BarsQuality;
  bars: OhlcvBar[];
}

export interface ContractInfo {
  id?: string;
  contractId?: string;
  name?: string;
  symbolId?: string;
  description?: string;
  activeContract?: boolean;
}

export interface ContractResolutionEntry {
  selected: ContractInfo | null;
  error_type: string | null;
  error: string | null;
}

export interface ContractsResponse {
  live: boolean;
  contracts: Record<string, ContractResolutionEntry>;
}

export interface AgentStatusSnapshot {
  enabled: boolean;
  custom_code_enabled: boolean;
  sandbox_runtime?: string | undefined;
  sandbox_available?: boolean | undefined;
  sandbox_detail?: string | undefined;
  sandbox_image?: string | undefined;
  active_runtime?: string | null | undefined;
  max_bars?: number | undefined;
  timeout_sec?: number | undefined;
  workspaces_count?: number | undefined;
  active_indicator_count?: number | undefined;
  active_indicators_count?: number | undefined;
}

export interface ScannerContractStatus {
  contract_id: string;
  root_symbol: string | null;
  live_mode?: boolean;
  state: string;
  ready: boolean;
  last_135m_close_utc: number | null;
}

export interface ScannerStatusSnapshot {
  enabled: boolean;
  symbols: string[];
  contracts: Record<string, ScannerContractStatus>;
  symbol_errors?: Record<string, string>;
}

export interface AlertOutboxSummary {
  pending: number;
  delivered: number;
  expired: number;
  failed: number;
  total: number;
}

export interface AlertsStatusSnapshot {
  telegram_configured: boolean;
  scanner_enabled: boolean;
  alert_ttl_seconds: number;
  outbox: AlertOutboxSummary;
  suppressed_signals: number;
  recovered_historical_skipped: number;
  last_error: string | null;
}

export interface AlertOutboxRecord {
  id: number;
  strategy_id: string;
  strategy_version: string;
  live_mode: boolean;
  contract_id: string;
  timeframe: string;
  bar_time: number;
  direction: string;
  alert_kind: string;
  payload_text: string;
  status: string;
  attempt_count: number;
  max_attempts: number;
  created_at_utc: number;
  expires_at_utc: number;
  next_attempt_at_utc: number | null;
  delivered_at_utc: number | null;
  updated_at_utc: number;
  last_error: string | null;
}

export interface TestTelegramAlertResponse {
  ok: boolean;
  alert: AlertOutboxRecord;
}

export interface ResumeFeedResponse {
  resumed: boolean;
  reason: string;
  previous_pause_reason?: string | null | undefined;
  feed_state: string;
  hub_paused: boolean;
  pause_reason: string | null;
}

export interface ContractHealthSnapshot {
  contract_id: string;
  live_mode: boolean;
  root_symbol?: string | null | undefined;
  state: string;
  generation?: number | undefined;
  local_overflowed?: boolean | undefined;
  write_owner_mode?: string | undefined;
  watermarks?: Record<string, number> | undefined;
  unresolved_gaps?: number | undefined;
  recovery_duration_ms?: number | null | undefined;
  last_error?: string | null | undefined;
  is_scanner?: boolean | undefined;
  scanner_ready?: boolean | undefined;
  last_135m_close_utc?: number | null | undefined;
}

export interface StatusResponse {
  connected?: boolean;
  live?: boolean;
  boot_id?: string | undefined;
  status_seq?: number | undefined;
  hub_connected?: boolean | undefined;
  global_recovery_active?: boolean | undefined;
  feed_state?: string | undefined;
  hub_paused?: boolean | undefined;
  pause_reason?: string | null | undefined;
  provider_restriction_uncertain?: boolean | undefined;
  transport_unverified?: boolean | undefined;
  cooldown_remaining_sec?: number | undefined;
  key_age_days?: number | null;
  key_rotation_days?: number;
  key_rotation_due?: boolean;
  contracts?: Record<string, ContractHealthSnapshot> | undefined;
  scanner?: ScannerStatusSnapshot | undefined;
  alerts?: AlertsStatusSnapshot | undefined;
  agent?: AgentStatusSnapshot | undefined;
  [key: string]: unknown;
}

export interface WsBarUpdateMessage {
  type: "bar_update";
  contract_id: string;
  live_mode: boolean;
  timeframe: Timeframe;
  is_recovered_historical: boolean;
  recovery_tag: string | null;
  bar: OhlcvBar;
  clock?: MarketClockMetadata | null | undefined;
}

export interface WsFeedStatusMessage {
  type: "feed_status";
  boot_id?: string | undefined;
  status_seq?: number | undefined;
  hub_connected?: boolean | undefined;
  global_recovery_active?: boolean | undefined;
  feed_state?: string | undefined;
  hub_paused?: boolean | undefined;
  pause_reason?: string | null | undefined;
  provider_restriction_uncertain?: boolean | undefined;
  transport_unverified?: boolean | undefined;
  cooldown_remaining_sec?: number | undefined;
  contracts?: Record<string, ContractHealthSnapshot> | undefined;
  scanner?: ScannerStatusSnapshot;
  [key: string]: unknown;
}

export interface WsResyncRequiredMessage {
  type: "resync_required";
  reason: string;
  contract_id: string | null;
}

export interface WsSubscribedMessage {
  type: "subscribed" | "unsubscribed";
  contract_id: string;
  timeframe: Timeframe;
}

export interface WsErrorMessage {
  type: "error";
  detail: string;
}

export interface WsPongMessage {
  type: "pong";
}

export type PersistedDrawingType =
  | "trendline"
  | "ray"
  | "hline"
  | "vline"
  | "rectangle"
  | "path"
  | "fvg_box"
  | "order_block"
  | "long_position"
  | "short_position"
  | "measure";

export type DrawingActor = "user" | "agent";

export interface DrawingAnchor {
  role: string;
  time: number;
  price: number;
}

export interface DrawingCoordinates {
  anchors: DrawingAnchor[];
}

export interface DrawingRecord {
  id: string;
  revision: number;
  type: PersistedDrawingType;
  symbol: RootSymbol;
  contract_id: string | null;
  pane_id: string | null;
  created_by: DrawingActor;
  source_bar_refs: number[];
  coordinates: DrawingCoordinates;
  style: Record<string, unknown>;
  metadata: Record<string, unknown>;
  created_at_utc: number;
  updated_at_utc: number;
}

export interface DrawingInstrumentSpec {
  root_symbol: RootSymbol;
  name: string;
  exchange: string;
  tick_size: number;
  tick_value: number;
  currency: string;
}

export interface DrawingScopeResponse {
  symbol: RootSymbol;
  contract_id: string | null;
  pane_id: string | null;
  instrument: DrawingInstrumentSpec;
  scope_revision: number;
  can_undo: boolean;
  can_redo: boolean;
  drawings: DrawingRecord[];
}

export interface DrawingCommandResponse extends DrawingScopeResponse {
  deduplicated: boolean;
  affected_ids: string[];
}

export interface DrawingCreateInput {
  id?: string;
  type: PersistedDrawingType;
  coordinates: DrawingCoordinates;
  created_by?: DrawingActor;
  source_bar_refs?: number[];
  style?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
}

export interface DrawingUpdateInput {
  id?: string;
  type?: PersistedDrawingType;
  coordinates?: DrawingCoordinates;
  source_bar_refs?: number[];
  style?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
}

export interface DrawingTemplateRecord {
  id: string;
  name: string;
  drawing_type: PersistedDrawingType;
  style: Record<string, unknown>;
  metadata: Record<string, unknown>;
  is_default?: boolean;
  created_at_utc: number;
  updated_at_utc: number;
}

export interface DrawingTemplateUpsertInput {
  name: string;
  drawing_type: PersistedDrawingType;
  style?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
}

export type DrawingBatchOperation =
  | {
      action: "create";
      drawing: DrawingCreateInput;
      created_by?: DrawingActor;
    }
  | {
      action: "update";
      drawing_id: string;
      drawing: DrawingUpdateInput;
      created_by?: DrawingActor;
    }
  | {
      action: "delete";
      drawing_id: string;
      created_by?: DrawingActor;
    };

export interface DrawingCommandEnvelopeBase {
  expected_revision: number;
  idempotency_key?: string;
  contract_id?: string | null;
  pane_id?: string | null;
  created_by?: DrawingActor;
}

export type DrawingCommandRequest =
  | (DrawingCommandEnvelopeBase & {
      action: "create";
      drawing: DrawingCreateInput;
    })
  | (DrawingCommandEnvelopeBase & {
      action: "update";
      drawing_id: string;
      drawing: DrawingUpdateInput;
    })
  | (DrawingCommandEnvelopeBase & {
      action: "delete";
      drawing_id: string;
    })
  | (DrawingCommandEnvelopeBase & {
      action: "clear";
    })
  | (DrawingCommandEnvelopeBase & {
      action: "batch";
      operations: DrawingBatchOperation[];
    });

export interface UndoRedoRequest {
  expected_revision: number;
  idempotency_key?: string;
  contract_id?: string | null;
  pane_id?: string | null;
  actor?: DrawingActor;
}

export interface WsDrawingsUpdateMessage {
  type: "drawings_update";
  symbol: RootSymbol;
  contract_id: string | null;
  pane_id: string | null;
  scope_revision: number;
  command_type: string;
  can_undo: boolean;
  can_redo: boolean;
  drawings: DrawingRecord[];
}

export interface WsAgentContextUpdateMessage {
  type: "agent_context_update";
  workspace_id: string;
  context_revision: number;
  active_pane_id: string;
  active_pane: AgentPaneContext;
  panes: AgentPaneContext[];
  updated_at_utc: number;
}

export interface WsAgentIndicatorsUpdateMessage {
  type: "agent_indicators_update";
  workspace_id: string;
  pane_id: string;
  context_revision: number;
  indicators: AgentActiveIndicator[];
}

export type WsInboundMessage =
  | WsBarUpdateMessage
  | WsFeedStatusMessage
  | WsResyncRequiredMessage
  | WsSubscribedMessage
  | WsDrawingsUpdateMessage
  | WsAgentContextUpdateMessage
  | WsAgentIndicatorsUpdateMessage
  | WsErrorMessage
  | WsPongMessage;

export type BacktestJobStatus =
  | "QUEUED"
  | "RUNNING"
  | "COMPLETED"
  | "CANCELLED"
  | "TIMED_OUT"
  | "FAILED";

export interface BacktestParamSchemaField {
  type: "integer" | "number" | "string" | "boolean";
  min?: number;
  max?: number;
  enum?: readonly string[];
  default: number | string | boolean;
}

export interface BacktestStrategyInfo {
  strategy_id: string;
  strategy_version: string;
  name: string;
  description: string;
  default_params: Record<string, unknown>;
  param_schema: Record<string, BacktestParamSchemaField>;
}

export interface BacktestStrategiesResponse {
  strategies: BacktestStrategyInfo[];
  count: number;
}

export interface BacktestSubmitRequest {
  contract_id: string;
  root_symbol?: RootSymbol;
  timeframe?: Timeframe;
  resample_from?: Timeframe | null;
  live_mode?: boolean;
  start_time: number;
  end_time: number;
  strategy_id?: string;
  params?: Record<string, unknown> | null;
  max_bars?: number | null;
}

export interface BacktestTrade {
  trade_id: string;
  direction: "LONG" | "SHORT";
  signal_time: number;
  entry_time: number;
  entry_price: number;
  exit_time: number;
  exit_price: number;
  stop_loss: number;
  take_profit: number;
  quantity: number;
  pnl_ticks: number;
  pnl_dollars: number;
  exit_reason: "stop_loss" | "take_profit" | "end_of_data";
  ambiguous_fill: boolean;
  reason: string;
}

export interface BacktestMarker {
  time: number;
  position: "aboveBar" | "belowBar" | "inBar";
  color: string;
  shape: "arrowUp" | "arrowDown" | "circle" | "square";
  text: string;
}

export interface BacktestTradeLine {
  trade_id: string;
  direction: "LONG" | "SHORT";
  entry_time: number;
  entry_price: number;
  exit_time: number;
  exit_price: number;
  pnl_dollars: number;
  pnl_ticks: number;
  color: string;
  ambiguous_fill: boolean;
}

export interface BacktestZone {
  kind: "fvg" | "order_block" | "liquidity_level";
  direction: "bullish" | "bearish";
  start_time: number;
  end_time: number;
  detected_at_time: number;
  top: number;
  bottom: number;
  midpoint: number | null;
  label: string;
}

export interface BacktestIndicatorPoint {
  time: number;
  value: number;
}

export interface BacktestIndicatorSeries {
  id: string;
  name: string;
  color: string;
  overlay: boolean;
  points: BacktestIndicatorPoint[];
}

export interface BacktestEquityPoint {
  time: number;
  equity_dollars: number;
  trade_id: string;
}

export interface BacktestSummary {
  net_profit_dollars: number;
  gross_profit_dollars: number;
  gross_loss_dollars: number;
  win_rate_pct: number;
  profit_factor: number | null;
  max_drawdown_dollars: number;
  total_trades: number;
  winning_trades: number;
  losing_trades: number;
  breakeven_trades: number;
  ambiguous_fill_count: number;
  equity_curve: BacktestEquityPoint[];
}

export interface BacktestInstrumentSpec {
  root_symbol: RootSymbol;
  name: string;
  exchange: string;
  tick_size: number;
  tick_value: number;
  currency: string;
}

export interface BacktestResultPayload {
  strategy_id: string;
  strategy_version: string;
  contract_id: string;
  root_symbol: RootSymbol;
  timeframe: Timeframe;
  live_mode: boolean;
  params: Record<string, unknown>;
  instrument: BacktestInstrumentSpec;
  bar_count: number;
  start_time: number | null;
  end_time: number | null;
  excluded_provisional_count: number;
  trades: BacktestTrade[];
  markers: BacktestMarker[];
  trade_lines: BacktestTradeLine[];
  zones: BacktestZone[];
  indicators: BacktestIndicatorSeries[];
  summary: BacktestSummary;
}

export interface BacktestJobSummary {
  job_id: string;
  status: BacktestJobStatus;
  contract_id: string;
  root_symbol: RootSymbol;
  timeframe: Timeframe;
  resample_from: Timeframe | null;
  live_mode: boolean;
  start_time: number;
  end_time: number;
  strategy_id: string;
  params: Record<string, unknown>;
  max_bars: number;
  created_at_utc: number;
  started_at_utc: number | null;
  finished_at_utc: number | null;
  error: string | null;
  result_bytes: number | null;
  summary: BacktestSummary | null;
}

export interface BacktestJobDetail extends BacktestJobSummary {
  result: BacktestResultPayload | null;
}

export interface BacktestJobListResponse {
  items: BacktestJobSummary[];
  count: number;
  enabled: boolean;
  running_job_id: string | null;
  queue_depth: number;
  max_queue_depth: number;
}

export interface AgentVisibleTimeRange {
  from: number;
  to: number;
}

export interface AgentPaneContext {
  pane_id: string;
  root_symbol: RootSymbol;
  contract_id: string | null;
  timeframe: Timeframe;
  live_mode: boolean;
  playback_mode: PlaybackMode;
  visible_time_range: AgentVisibleTimeRange | null;
  replay_cursor_time: number | null;
  selected_object_ids: string[];
}

export interface AgentContextPaneUpdateInput {
  pane_id: string;
  root_symbol?: RootSymbol | undefined;
  contract_id?: string | null | undefined;
  timeframe?: Timeframe | undefined;
  live_mode?: boolean | undefined;
  playback_mode?: PlaybackMode | undefined;
  visible_time_range?: AgentVisibleTimeRange | null | undefined;
  replay_cursor_time?: number | null | undefined;
  selected_object_ids?: string[] | undefined;
}

export interface AgentContextUpdateRequest {
  workspace_id?: string | undefined;
  active_pane_id?: string | null | undefined;
  panes?: AgentContextPaneUpdateInput[] | undefined;
}

export interface AgentWorkspaceSnapshot {
  workspace_id: string;
  context_revision: number;
  active_pane_id: string;
  active_pane: AgentPaneContext;
  panes: AgentPaneContext[];
  updated_at_utc: number;
}

export interface AgentContextDetailResponse extends AgentWorkspaceSnapshot {
  target_pane: AgentPaneContext;
  active_indicators: AgentActiveIndicator[];
  has_capture: boolean;
  custom_code_enabled: boolean;
  sandbox_available: boolean;
}

export interface AgentCaptureUploadRequest {
  workspace_id?: string | undefined;
  pane_id: string;
  image_data_url: string;
  width: number;
  height: number;
  playback_mode?: PlaybackMode | null | undefined;
  replay_cursor_time?: number | null | undefined;
  visible_time_range?: AgentVisibleTimeRange | null | undefined;
}

export interface AgentCaptureUploadResponse {
  stored: boolean;
  workspace_id: string;
  pane_id: string;
  width: number;
  height: number;
  playback_mode: PlaybackMode;
  replay_cursor_time: number | null;
  captured_at_utc: number;
}

export interface AgentObjectsListResponse {
  workspace_id: string;
  pane_id: string;
  symbol: RootSymbol;
  contract_id: string | null;
  scope_revision: number;
  can_undo: boolean;
  can_redo: boolean;
  replay_cursor_time: number | null;
  drawings: DrawingRecord[];
}

export interface AgentUndoRedoRequest {
  workspace_id?: string | undefined;
  pane_id?: string | null | undefined;
  expected_revision: number;
  idempotency_key?: string | undefined;
}

export type AgentIndicatorTier = "rule_spec" | "custom_code";
export type AgentIndicatorMode = "one_off_draw" | "live_indicator";
export type AgentConfirmationTiming = "on_bar_close" | "intrabar";
export type AgentTouchInvalidationRule = "none" | "wick_cross" | "close_through";

export type MtfTablePosition = "top_right" | "bottom_right";
export type TrendMagicMtfTableRowStatus =
  | "ok"
  | "warmup"
  | "stale"
  | "incomplete"
  | "corrupted"
  | "no_data";

export type TrendMagic405mAssetClass = "FUT" | "FX";
export type TrendMagic405mGateLevel = "ok" | "caution" | "block" | "unavailable";
export type TrendMagic405mAgeCertainty = "exact" | "lower_bound" | "unavailable";
export type TrendMagic405mDirection = "LONG" | "SHORT";
export type TrendMagic405mReasonCode =
  | "ok"
  | "cci_spike"
  | "late_trend"
  | "age_unproven"
  | "fx_tm405_align"
  | "unavailable";

export interface TrendMagic405mGate {
  asset_class: TrendMagic405mAssetClass;
  rule_profile: string;
  level: TrendMagic405mGateLevel;
  reason_code: TrendMagic405mReasonCode;
  action_label: string;
  allowed_directions: TrendMagic405mDirection[];
  blocked_direction: TrendMagic405mDirection | null;
  affected_direction: TrendMagic405mDirection | null;
  tm_dir: "bull" | "bear" | null;
  tm_age: number | null;
  age_certainty: TrendMagic405mAgeCertainty;
  cci: number | null;
  show_exhaustion_metrics: boolean;
  source_status: TrendMagicMtfTableRowStatus;
  source_bar_time: number | null;
  source_bar_close_utc: number | null;
}

export interface TrendMagicMtfTableRow {
  timeframe: Timeframe;
  level: number | null;
  is_bull: boolean | null;
  direction: "bull" | "bear" | null;
  bar_time: number | null;
  bar_close_time: number | null;
  is_forming: boolean;
  status: TrendMagicMtfTableRowStatus;
}

export interface AgentIndicatorTable {
  id: string;
  indicator_id: string;
  kind: "trend_magic_mtf" | string;
  position: MtfTablePosition;
  playback_mode: PlaybackMode;
  contract_id: string;
  live_mode: boolean;
  pane_timeframe: Timeframe;
  replay_cursor_time: number | null;
  replay_cutoff_utc: number | null;
  as_of_time: number | null;
  rows: TrendMagicMtfTableRow[];
  gate_405m?: TrendMagic405mGate | null | undefined;
}

export interface AgentMtfTableSpec {
  eligible: boolean;
  default_position: MtfTablePosition;
  timeframes: Timeframe[];
}

export interface TrendMagicDetectionRule {
  kind: "trend_magic";
  cci_period?: number | undefined;
  atr_period?: number | undefined;
  atr_multiplier?: number | undefined;
  use_typical_price?: boolean | undefined;
  atr_smoothing?: "sma" | "rma" | undefined;
  disconnect_on_flip?: boolean | undefined;
  reset_on_flip?: boolean | undefined;
  bull_color?: string | null | undefined;
  bear_color?: string | null | undefined;
  show_mtf_table?: boolean | undefined;
  mtf_table_position?: MtfTablePosition | undefined;
  mtf_timeframes?: Timeframe[] | undefined;
}

export type AgentDetectionRule =
  | {
      kind: "fvg";
      direction?: "bullish" | "bearish" | "both" | undefined;
      min_gap_ticks?: number | undefined;
    }
  | {
      kind: "order_block";
      direction?: "bullish" | "bearish" | "both" | undefined;
      lookback?: number | undefined;
    }
  | {
      kind: "liquidity_sweep";
      direction?: "bullish" | "bearish" | "both" | undefined;
      swing_lookback?: number | undefined;
    }
  | {
      kind: "ema";
      period?: number | undefined;
      color?: string | null | undefined;
    }
  | {
      kind: "session_vwap";
      color?: string | null | undefined;
    }
  | {
      kind: "session_breaks";
      color?: string | null | undefined;
    }
  | {
      kind: "rsi";
      period?: number | undefined;
      overbought?: number | null | undefined;
      oversold?: number | null | undefined;
    }
  | {
      kind: "ema_crossover";
      fast_period?: number | undefined;
      slow_period?: number | undefined;
    }
  | {
      kind: "price_threshold";
      field?: "open" | "high" | "low" | "close" | undefined;
      op: "gt" | "gte" | "lt" | "lte" | "crosses_above" | "crosses_below";
      level: number;
    }
  | TrendMagicDetectionRule
  | {
      kind: "bt7h";
      color?: string | undefined;
      show_closed?: boolean | undefined;
    };

export interface AgentZoneCoordinatesSpec {
  price_anchors?: "high_low" | "open_close" | undefined;
  include_midpoint?: boolean | undefined;
}

export interface AgentExtensionPolicySpec {
  mode?: "fixed_bars" | "until_50pct_touch" | "until_invalidation" | undefined;
  max_bars?: number | undefined;
}

export interface AgentRuleSpec {
  spec_version: "1.0";
  indicator_id?: string | null | undefined;
  name: string;
  mode: AgentIndicatorMode;
  confirmation_timing: AgentConfirmationTiming;
  repaint_allowed: boolean;
  detection_rule: AgentDetectionRule;
  zone_coordinates?: AgentZoneCoordinatesSpec | undefined;
  extension_policy?: AgentExtensionPolicySpec | undefined;
  touch_invalidation_rule?: AgentTouchInvalidationRule | undefined;
  style?: Record<string, unknown> | undefined;
}

export interface AgentIndicatorLinePoint {
  time: number;
  value: number | null;
  color?: string | undefined;
}

export interface AgentIndicatorLine {
  id: string;
  name: string;
  kind: string;
  pane: "main" | "oscillator" | string;
  color: string;
  points: AgentIndicatorLinePoint[];
}

export interface AgentIndicatorMarker {
  time: number;
  detected_at_time?: number | undefined;
  source_bar_refs?: number[] | undefined;
  direction: "bullish" | "bearish";
  position: "aboveBar" | "belowBar" | "inBar";
  shape: "arrowUp" | "arrowDown" | "circle" | "square";
  color: string;
  text: string;
  price?: number | undefined;
  value?: number | undefined;
  [key: string]: unknown;
}

export interface AgentIndicatorBox {
  kind: "fvg" | "order_block" | "session_break" | "bt7h_high" | "bt7h_low" | string;
  direction: "bullish" | "bearish" | "neutral";
  top: number;
  bottom: number;
  midpoint: number | null;
  start_time: number;
  end_time: number;
  detected_at_time?: number | undefined;
  invalidated_at_close_utc?: number | null | undefined;
  source_bar_refs?: number[] | undefined;
  mitigated?: boolean | undefined;
  invalidated?: boolean | undefined;
  history_truncated?: boolean | undefined;
  label?: string | undefined;
  color?: string | undefined;
}

export interface AgentOverlayBox extends AgentIndicatorBox {
  isPreview?: boolean | undefined;
}

export interface AgentIndicatorOutputs {
  lines: AgentIndicatorLine[];
  markers: AgentIndicatorMarker[];
  boxes: AgentIndicatorBox[];
  tables?: AgentIndicatorTable[] | undefined;
  history_truncated?: boolean | undefined;
}

export interface AgentValidateIndicatorRequest {
  tier: AgentIndicatorTier;
  rule_spec?: AgentRuleSpec | null | undefined;
  code?: string | null | undefined;
  params?: Record<string, unknown> | null | undefined;
  confirmation_timing: AgentConfirmationTiming;
  repaint_allowed: boolean;
}

export interface AgentValidateIndicatorResponse {
  valid: boolean;
  tier: AgentIndicatorTier;
  spec_digest: string | null;
  validation_token: string | null;
  normalized_spec: AgentRuleSpec | null;
  errors: string[];
  warnings: string[];
  custom_code_enabled: boolean;
  sandbox_available: boolean;
}

export interface AgentPreviewIndicatorRequest {
  workspace_id?: string | undefined;
  pane_id?: string | null | undefined;
  tier: AgentIndicatorTier;
  rule_spec?: AgentRuleSpec | null | undefined;
  code?: string | null | undefined;
  params?: Record<string, unknown> | null | undefined;
  confirmation_timing: AgentConfirmationTiming;
  repaint_allowed: boolean;
  spec_digest?: string | null | undefined;
  contract_id?: string | null | undefined;
  limit?: number | null | undefined;
  resample_from?: Timeframe | null | undefined;
  replay_cursor_time?: number | null | undefined;
  include_mtf_table?: boolean | undefined;
}

export interface AgentPreviewIndicatorResponse extends AgentIndicatorOutputs {
  preview_token: string;
  spec_digest: string;
  tier: AgentIndicatorTier;
  detection_kind?: string | null | undefined;
  workspace_id: string;
  pane_id: string;
  root_symbol: RootSymbol;
  contract_id: string;
  timeframe: Timeframe;
  bar_count: number;
  replay_cursor_time: number | null;
  replay_cutoff_utc?: number | null | undefined;
  drawing_candidates: Array<Record<string, unknown>>;
}

export interface AgentApplyIndicatorRequest {
  workspace_id?: string | undefined;
  pane_id?: string | null | undefined;
  tier: AgentIndicatorTier;
  rule_spec?: AgentRuleSpec | null | undefined;
  code?: string | null | undefined;
  params?: Record<string, unknown> | null | undefined;
  confirmation_timing: AgentConfirmationTiming;
  repaint_allowed: boolean;
  spec_digest?: string | null | undefined;
  preview_token?: string | null | undefined;
  indicator_id?: string | null | undefined;
  name?: string | null | undefined;
  expected_revision?: number | null | undefined;
  idempotency_key?: string | null | undefined;
  contract_id?: string | null | undefined;
  limit?: number | null | undefined;
  resample_from?: Timeframe | null | undefined;
  replay_cursor_time?: number | null | undefined;
  include_mtf_table?: boolean | undefined;
}

export interface AgentApplyOneOffResponse {
  applied: boolean;
  mode: "one_off_draw";
  tier: AgentIndicatorTier;
  spec_digest: string;
  pane_id: string;
  affected_ids: string[];
  scope_revision: number;
  deduplicated?: boolean | undefined;
  drawings: DrawingRecord[];
}

export interface AgentApplyLiveIndicatorResponse {
  applied: boolean;
  mode: "live_indicator";
  indicator_id: string;
  name: string;
  tier: AgentIndicatorTier;
  detection_kind?: string | null | undefined;
  spec_digest: string;
  workspace_id: string;
  pane_id: string;
  context_revision: number;
  replay_cursor_time: number | null;
  replay_cutoff_utc?: number | null | undefined;
  mtf_table_spec?: AgentMtfTableSpec | null | undefined;
  outputs: AgentIndicatorOutputs;
}

export type AgentApplyIndicatorResponse =
  | AgentApplyOneOffResponse
  | AgentApplyLiveIndicatorResponse;

export interface AgentActiveIndicator {
  indicator_id: string;
  name: string;
  tier: AgentIndicatorTier;
  detection_kind?: string | null | undefined;
  spec_digest: string;
  confirmation_timing: AgentConfirmationTiming;
  repaint_allowed: boolean;
  applied_at_utc: number;
  computed_replay_cursor_time?: number | null | undefined;
  mtf_table_spec?: AgentMtfTableSpec | null | undefined;
  outputs: AgentIndicatorOutputs;
}

export interface TableSnapshotToken {
  boot_id: string;
  context_revision: number;
  snapshot_order_id: number;
}

export type MtfIndicatorStatus = "ok" | "corrupted" | "unavailable";

export interface AgentIndicatorsListResponse {
  workspace_id: string;
  pane_id: string;
  context_revision: number;
  replay_cursor_time: number | null;
  replay_cutoff_utc?: number | null | undefined;
  table_snapshot_token?: TableSnapshotToken | undefined;
  status_by_indicator_id?: Record<string, MtfIndicatorStatus> | undefined;
  indicators: AgentActiveIndicator[];
}

export interface AgentMtfTableResponse {
  workspace_id: string;
  pane_id: string;
  context_revision: number;
  replay_cursor_time: number | null;
  replay_cutoff_utc?: number | null | undefined;
  table_snapshot_token: TableSnapshotToken;
  status_by_indicator_id: Record<string, MtfIndicatorStatus>;
  tables_by_indicator_id: Record<string, AgentIndicatorTable[]>;
  spec_digests_by_indicator_id?: Record<string, string> | undefined;
  needs_full_hydration?: boolean | undefined;
}

export interface AgentRemoveIndicatorResponse {
  removed: boolean;
  indicator_id: string;
  workspace_id: string;
  pane_id: string;
  context_revision: number;
  indicators: AgentActiveIndicator[];
}

export interface AgentMcpToolSchema {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
}

export interface AgentMcpToolsResponse {
  tools: AgentMcpToolSchema[];
}

export interface AgentMcpCallRequest {
  name: string;
  arguments?: Record<string, unknown> | null | undefined;
}

export interface AgentMcpCallResponse {
  content: Array<{ type: string; text: string }>;
  structuredContent?: Record<string, unknown> | undefined;
  isError: boolean;
}

export interface ChartSettingTemplateRecord {
  id: string;
  name: string;
  settings: Record<string, unknown>;
  created_at_utc?: number | undefined;
  updated_at_utc?: number | undefined;
}

export interface ChartSettingsPersistedStatePayload {
  settings: Record<string, unknown>;
  custom_timeframes: string[];
  crosshair_magnet_locked: boolean;
  hide_bar_marks: boolean;
  history_lookback_days?: number | null | undefined;
  trend_magic_table_visible?: boolean | undefined;
  trend_magic_table_position?: MtfTablePosition | null | undefined;
}

export interface ChartSettingsPersistedStateResponse {
  settings: Record<string, unknown> | null;
  custom_timeframes: string[];
  crosshair_magnet_locked: boolean;
  hide_bar_marks: boolean;
  history_lookback_days?: number | null | undefined;
  trend_magic_table_visible?: boolean | undefined;
  trend_magic_table_position?: MtfTablePosition | null | undefined;
  templates: ChartSettingTemplateRecord[];
}

export interface ChartSettingTemplateMutationResponse {
  template?: ChartSettingTemplateRecord | undefined;
  deleted?: boolean | undefined;
  template_id?: string | undefined;
  templates: ChartSettingTemplateRecord[];
}

export type ResearchWarehouseStatus = "OK" | "NOT_FOUND" | "LOCK_BUSY" | "DEGRADED";

export interface ResearchStorageTierLocal {
  status: string;
  generation_id: string | null;
  updated_at_utc: number | null;
}

export interface ResearchStorageTierMirror {
  status: string;
  generation_id: string | null;
  verified_files: number | null;
  retained_count: number;
  topology_class: string | null;
}

export interface ResearchStorageTierGdrive {
  status: string;
  off_device_protected: boolean;
  generation_id: string | null;
  exported_generation_id?: string | null | undefined;
  last_remote_confirmed_generation_id: string | null;
  last_remote_confirmed_at_utc: number | null;
}

export interface ResearchShadowCaptureHeartbeat {
  enabled: boolean;
  status: string | null;
  lifecycle_mode: string | null;
  post_restore_dispatch_armed: boolean;
  active_generation_id: string | null;
  last_attempt_utc: number | null;
  last_attempt_status: string | null;
  last_successful_capture_utc: number | null;
  fut_rows_written: number;
  fx_rows_written: number;
  inspected_rows_total: number;
  clean_oos_rows_total: number;
  per_campaign_verified: Record<string, boolean>;
  per_root_degraded_count: number;
}

export type ResearchAssetScopeKey = "fut" | "fx" | "legacy_v2";

export interface ResearchHeartbeat {
  warehouse_status: ResearchWarehouseStatus;
  active_generation_id: string | null;
  last_daily_sync_utc: number | null;
  last_daily_sync_status: string | null;
  peak_rss_mb: number | null;
  storage_tiers: {
    d_local: ResearchStorageTierLocal;
    e_mirror: ResearchStorageTierMirror;
    gdrive: ResearchStorageTierGdrive;
  };
  shadow_capture?: ResearchShadowCaptureHeartbeat | undefined;
  stale_cache: boolean;
  checked_at_utc: number;
  error: string | null;
}

export interface ResearchMilestoneSentRecord {
  milestone: string;
  sent_at_utc: number | null;
  channels: Record<string, { status: string }>;
}

export interface ResearchCampaign {
  campaign_id: string | null;
  campaign_name: string | null;
  status: string | null;
  champion_policy_id: string | null;
  eligibility_policy_sha256: string | null;
  excluded_windows: string[];
  n_groups: number;
  targets: {
    s01: number;
    wp5b: number;
    wp5c: number;
  };
  active_weeks: number;
  globex_days: number;
  wins: number;
  losses: number;
  minority_class_count: number;
  rolls_completed: number;
  excluded_oct_dec_2026_count: number;
  milestones_ready: {
    S01_READY: boolean;
    WP5B_READY: boolean;
    WP5C_READY: boolean;
  };
  milestone_alerts_sent: Record<string, ResearchMilestoneSentRecord>;
}

export interface ResearchPolicyEntry {
  policy_id: string;
  policy_version: string;
  policy_status: string;
  is_executable: boolean;
  spec_completeness_status: string;
  mgc_role: string;
  incompleteness_reason: string | null;
  barred: boolean;
  state: string;
  transition_reason: string | null;
  updated_at_utc: number;
}

export interface ResearchEvaluationRun {
  eval_run_id: string;
  campaign_id: string;
  run_kind: string;
  champion_policy_id: string;
  challenger_policy_id: string | null;
  outcome_status: string;
  n_groups: number;
  pbo_value: number | null;
  pbo_status: string;
  psi_value: number | null;
  psi_status: string;
  summary: Record<string, unknown>;
  created_at_utc: number;
}

export interface ResearchV09Replay {
  eval_run_id: string;
  outcome_status: string;
  claim_id: string | null;
  provenance_label: string | null;
  blocks_fresh_shadow_capture: boolean;
  legacy_filled: number | null;
  legacy_net_pnl: number | null;
  active_filled: number | null;
  active_net_pnl: number | null;
  cutoff_divergence_count: number | null;
  mismatch_reasons: string[];
  created_at_utc: number;
}

export interface ResearchRollingWindowSummary {
  window_size: 20 | 25 | number;
  observed_trades: number;
  rolling_wr_fraction: number | null;
  win_rate_pct: number | null;
  rolling_net_pnl_dollars: number | null;
  status: "INSUFFICIENT_TRADES" | "OK" | "DESCRIPTIVE_WARNING" | string;
  warning_codes: string[];
  auto_mutate_strategy: false;
}

export interface ResearchRolling2025 {
  status: "OK" | "WARNING" | "DESCRIPTIVE_WARNING" | "INSUFFICIENT_SAMPLE" | "INSUFFICIENT_TRADES" | string;
  sample_size: number;
  window_size: number;
  min_sample: number;
  win_rate_pct: number | null;
  net_pnl_dollars: number;
  warning_codes?: string[] | undefined;
  window_20?: ResearchRollingWindowSummary | undefined;
  window_25?: ResearchRollingWindowSummary | undefined;
  auto_mutate_strategy: false;
}

export interface ResearchWp5bCusum {
  status: "DATA_GATED" | "PENDING_RUN" | "IN_CONTROL" | "DRIFT_ALERT" | string;
  detail_status: string;
  observed_count: number;
  required_n_groups: number;
  max_c_pos: number;
  max_c_neg: number;
  first_alert_index: number | null;
  h_threshold: number | null;
  k_allowance: number | null;
  auto_mutate_strategy: false;
  requires_owner_review: boolean;
}

export interface ResearchEvaluations {
  latest_runs: ResearchEvaluationRun[];
  v09_replay: ResearchV09Replay | null;
  rolling_20_25: ResearchRolling2025;
  wp5b_cusum: ResearchWp5bCusum;
  auto_mutate_strategy: false;
}

export interface ResearchCampaignScope {
  campaign: ResearchCampaign;
  policies: ResearchPolicyEntry[];
  evaluations: ResearchEvaluations;
}

export interface ResearchStatusResponse {
  heartbeat: ResearchHeartbeat;
  campaign: ResearchCampaign;
  policies: ResearchPolicyEntry[];
  evaluations: ResearchEvaluations;
  campaigns_by_asset?: Record<ResearchAssetScopeKey, ResearchCampaignScope | null> | undefined;
}
