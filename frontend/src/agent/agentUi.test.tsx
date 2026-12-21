// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, type FetchBarsParams } from "../api/client";
import type {
  AgentActiveIndicator,
  AgentApplyIndicatorRequest,
  AgentApplyIndicatorResponse,
  AgentCaptureUploadRequest,
  AgentCaptureUploadResponse,
  AgentContextDetailResponse,
  AgentContextUpdateRequest,
  AgentIndicatorsListResponse,
  AgentMcpToolsResponse,
  AgentMtfTableResponse,
  AgentPreviewIndicatorRequest,
  AgentPreviewIndicatorResponse,
  AgentRemoveIndicatorResponse,
  AgentUndoRedoRequest,
  AgentValidateIndicatorRequest,
  AgentValidateIndicatorResponse,
  AgentWorkspaceSnapshot,
  AgentIndicatorTable,
  BarsResponse,
  ContractsResponse,
  DrawingCommandRequest,
  DrawingCommandResponse,
  DrawingRecord,
  DrawingScopeResponse,
  LayoutRecord,
  OhlcvBar,
  PaneConfig,
  RootSymbol,
  StatusResponse,
  WsBarUpdateMessage,
  WsErrorMessage,
  WsFeedStatusMessage,
  WsSubscribedMessage,
} from "../api/types";
import { MarketWsClient } from "../api/wsClient";
import { App } from "../App";
import { BacktestOverlayPrimitive } from "../backtest/BacktestOverlayPrimitive";
import { useBacktestStore } from "../backtest/backtestStore";
import { ChartPane } from "../chart/ChartPane";
import { useChartSettingsStore } from "../chart/chartSettingsStore";
import { PaneFetchCoordinator } from "../chart/fetchGuard";
import { TopToolbar } from "../layout/TopToolbar";
import { useReplayStore } from "../replay/replayStore";
import { buildDrawingScopeKey, useDrawingStore } from "../store/drawingStore";
import { useLayoutStore } from "../store/layoutStore";
import { AgentPanel } from "./AgentPanel";
import {
  AGENT_CONTEXT_SYNC_DEBOUNCE_MS,
  AGENT_RULE_PRESETS,
  DEFAULT_AUTO_INDICATOR_PRESETS,
  MAX_WS_SUBSCRIPTIONS_PER_CLIENT,
  MTF_FORMING_TICK_MIN_INTERVAL_MS,
  filterAgentOutputsByReplayCursor,
  getAgentOutputsMaxTime,
  getLastPaneLoadOutcome,
  getPaneMtfDemandGen,
  isBt7hActiveIndicator,
  mergeCapabilityOnlyIndicators,
  registerPaneCaptureProvider,
  resolveLiveStreamTimeframe,
  selectActiveTrendMagicTableIndicator,
  useAgentStore,
  type AgentTargetPaneInfo,
} from "./agentStore";

const candleSetData = vi.fn();
const volumeSetData = vi.fn();
const lineSetData = vi.fn();
const lineApplyOptions = vi.fn();
const lineSeriesApplyOptions = vi.fn();
const lineAddSeriesMock = vi.fn();
const removeSeriesMock = vi.fn();
const setMarkersMock = vi.fn();
const attachPrimitiveMock = vi.fn();
const fitContentMock = vi.fn();
const getVisibleRangeMock = vi.fn<() => { from: number; to: number } | null>(() => null);
const takeScreenshotMock = vi.fn(() => ({
  width: 640,
  height: 360,
  toDataURL: () => "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
}));
let visibleRangeHandlers: Array<(range: { from: number; to: number } | null) => void> = [];

vi.mock("lightweight-charts", () => {
  const CandlestickSeries = Symbol("CandlestickSeries");
  const HistogramSeries = Symbol("HistogramSeries");
  const LineSeries = Symbol("LineSeries");
  return {
    CandlestickSeries,
    HistogramSeries,
    LineSeries,
    ColorType: { Solid: "solid" },
    CrosshairMode: { Normal: 0 },
    createSeriesMarkers: vi.fn((_series: unknown, initialMarkers: unknown[] = []) => {
      setMarkersMock(initialMarkers);
      return {
        setMarkers: setMarkersMock,
        markers: () => [],
        detach: vi.fn(),
      };
    }),
    createChart: vi.fn(() => {
      let candleSeriesApi: unknown;
      const timeScaleApi = {
        fitContent: fitContentMock,
        width: () => 640,
        height: () => 28,
        timeToCoordinate: (time: number) => (time - 1700000000) / 10 + 100,
        coordinateToTime: () => null,
        logicalToCoordinate: (logical: number) => 100 + logical * 20,
        coordinateToLogical: (x: number) => (x - 100) / 20,
        subscribeVisibleTimeRangeChange: vi.fn(
          (handler: (range: { from: number; to: number } | null) => void) => {
            visibleRangeHandlers.push(handler);
          },
        ),
        unsubscribeVisibleTimeRangeChange: vi.fn(
          (handler: (range: { from: number; to: number } | null) => void) => {
            visibleRangeHandlers = visibleRangeHandlers.filter((h) => h !== handler);
          },
        ),
        getVisibleRange: getVisibleRangeMock,
        setVisibleRange: vi.fn(),
      };
      const chartApi = {
        addSeries: vi.fn((seriesType: unknown, options?: Record<string, unknown>) => {
          if (seriesType === CandlestickSeries) {
            candleSeriesApi = {
              setData: candleSetData,
              update: vi.fn(),
              attachPrimitive: vi.fn((primitive: { attached?: (param: unknown) => void }) => {
                attachPrimitiveMock(primitive);
                primitive.attached?.({
                  chart: chartApi,
                  series: candleSeriesApi,
                  requestUpdate: vi.fn(),
                  horzScaleBehavior: {},
                });
              }),
              detachPrimitive: vi.fn((primitive: { detached?: () => void }) => {
                primitive.detached?.();
              }),
              priceToCoordinate: (price: number) => (5050 - price) * 4,
              coordinateToPrice: (y: number) => 5050 - y / 4,
              priceScale: () => ({ applyOptions: vi.fn() }),
            };
            return candleSeriesApi;
          }
          if (seriesType === LineSeries) {
            lineAddSeriesMock(options);
            return {
              setData: lineSetData,
              applyOptions: lineSeriesApplyOptions,
              priceScale: () => ({ applyOptions: lineApplyOptions }),
            };
          }
          return {
            setData: volumeSetData,
            update: vi.fn(),
            priceScale: () => ({ applyOptions: vi.fn() }),
          };
        }),
        removeSeries: removeSeriesMock,
        subscribeCrosshairMove: vi.fn(),
        unsubscribeCrosshairMove: vi.fn(),
        subscribeClick: vi.fn(),
        unsubscribeClick: vi.fn(),
        setCrosshairPosition: vi.fn(),
        clearCrosshairPosition: vi.fn(),
        applyOptions: vi.fn(),
        takeScreenshot: takeScreenshotMock,
        remove: vi.fn(),
        timeScale: () => timeScaleApi,
      };
      return chartApi;
    }),
  };
});

const fetchSessionMock = vi.fn<
  (signal?: AbortSignal) => Promise<{ authenticated: boolean; csrf_token: string }>
>();
const fetchStatusMock = vi.fn<(signal?: AbortSignal) => Promise<StatusResponse>>();
const listLayoutsMock = vi.fn<(signal?: AbortSignal) => Promise<LayoutRecord[]>>();
const fetchContractsMock = vi.fn<
  (
    symbols?: readonly RootSymbol[],
    live?: boolean,
    signal?: AbortSignal,
  ) => Promise<ContractsResponse>
>();
const fetchBarsMock = vi.fn<(params: FetchBarsParams, signal?: AbortSignal) => Promise<BarsResponse>>();
const fetchDrawingsMock = vi.fn<
  (
    symbol: RootSymbol,
    params?: { contract_id?: string | null; pane_id?: string | null },
    signal?: AbortSignal,
  ) => Promise<DrawingScopeResponse>
>();
const postDrawingCommandMock = vi.fn<
  (
    symbol: RootSymbol,
    command: DrawingCommandRequest,
    signal?: AbortSignal,
  ) => Promise<DrawingCommandResponse>
>();
const fetchAgentContextMock = vi.fn<
  (
    params?: { workspace_id?: string; pane_id?: string },
    signal?: AbortSignal,
  ) => Promise<AgentContextDetailResponse>
>();
const updateAgentContextMock = vi.fn<
  (payload: AgentContextUpdateRequest, signal?: AbortSignal) => Promise<AgentWorkspaceSnapshot>
>();
const uploadAgentCaptureMock = vi.fn<
  (
    payload: AgentCaptureUploadRequest,
    signal?: AbortSignal,
  ) => Promise<AgentCaptureUploadResponse>
>();
const fetchAgentIndicatorsMock = vi.fn<
  (
    params?: {
      workspace_id?: string | undefined;
      pane_id?: string | undefined;
      show_closed_bt7h?: boolean | undefined;
      include_mtf_table?: boolean | undefined;
    },
    signal?: AbortSignal,
  ) => Promise<AgentIndicatorsListResponse>
>();
const validateAgentIndicatorMock = vi.fn<
  (
    payload: AgentValidateIndicatorRequest,
    signal?: AbortSignal,
  ) => Promise<AgentValidateIndicatorResponse>
>();
const previewAgentIndicatorMock = vi.fn<
  (
    payload: AgentPreviewIndicatorRequest,
    signal?: AbortSignal,
  ) => Promise<AgentPreviewIndicatorResponse>
>();
const applyAgentIndicatorMock = vi.fn<
  (
    payload: AgentApplyIndicatorRequest,
    signal?: AbortSignal,
  ) => Promise<AgentApplyIndicatorResponse>
>();
const removeAgentIndicatorMock = vi.fn<
  (
    indicatorId: string,
    params?: { workspace_id?: string; pane_id?: string },
    signal?: AbortSignal,
  ) => Promise<AgentRemoveIndicatorResponse>
>();
const undoAgentObjectsMock = vi.fn<
  (payload: AgentUndoRedoRequest, signal?: AbortSignal) => Promise<DrawingCommandResponse>
>();
const redoAgentObjectsMock = vi.fn<
  (payload: AgentUndoRedoRequest, signal?: AbortSignal) => Promise<DrawingCommandResponse>
>();
const fetchAgentMcpToolsMock = vi.fn<
  (signal?: AbortSignal) => Promise<AgentMcpToolsResponse>
>();
const fetchAgentMtfTableMock = vi.fn<
  (
    params?: {
      workspace_id?: string | undefined;
      pane_id?: string | undefined;
      indicator_ids?: readonly string[] | undefined;
      expected_context_revision?: number | undefined;
    },
    signal?: AbortSignal,
  ) => Promise<AgentMtfTableResponse>
>();

vi.mock("../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/client")>();
  return {
    ...actual,
    fetchSession: (signal?: AbortSignal) => fetchSessionMock(signal),
    fetchStatus: (signal?: AbortSignal) => fetchStatusMock(signal),
    listLayouts: (signal?: AbortSignal) => listLayoutsMock(signal),
    fetchContracts: (
      symbols?: readonly RootSymbol[],
      live?: boolean,
      signal?: AbortSignal,
    ) => fetchContractsMock(symbols, live, signal),
    fetchBars: (params: FetchBarsParams, signal?: AbortSignal) => fetchBarsMock(params, signal),
    fetchDrawings: (
      symbol: RootSymbol,
      params?: { contract_id?: string | null; pane_id?: string | null },
      signal?: AbortSignal,
    ) => fetchDrawingsMock(symbol, params, signal),
    postDrawingCommand: (
      symbol: RootSymbol,
      command: DrawingCommandRequest,
      signal?: AbortSignal,
    ) => postDrawingCommandMock(symbol, command, signal),
    fetchAgentContext: (
      params?: { workspace_id?: string; pane_id?: string },
      signal?: AbortSignal,
    ) => fetchAgentContextMock(params, signal),
    updateAgentContext: (payload: AgentContextUpdateRequest, signal?: AbortSignal) =>
      updateAgentContextMock(payload, signal),
    uploadAgentCapture: (payload: AgentCaptureUploadRequest, signal?: AbortSignal) =>
      uploadAgentCaptureMock(payload, signal),
    fetchAgentIndicators: (
      params?: {
        workspace_id?: string | undefined;
        pane_id?: string | undefined;
        show_closed_bt7h?: boolean | undefined;
        include_mtf_table?: boolean | undefined;
        trigger?: "interactive" | "forming" | undefined;
      },
      signal?: AbortSignal,
    ) => fetchAgentIndicatorsMock(params, signal),
    validateAgentIndicator: (payload: AgentValidateIndicatorRequest, signal?: AbortSignal) =>
      validateAgentIndicatorMock(payload, signal),
    previewAgentIndicator: (payload: AgentPreviewIndicatorRequest, signal?: AbortSignal) =>
      previewAgentIndicatorMock(payload, signal),
    applyAgentIndicator: (payload: AgentApplyIndicatorRequest, signal?: AbortSignal) =>
      applyAgentIndicatorMock(payload, signal),
    removeAgentIndicator: (
      indicatorId: string,
      params?: { workspace_id?: string; pane_id?: string },
      signal?: AbortSignal,
    ) => removeAgentIndicatorMock(indicatorId, params, signal),
    undoAgentObjects: (payload: AgentUndoRedoRequest, signal?: AbortSignal) =>
      undoAgentObjectsMock(payload, signal),
    redoAgentObjects: (payload: AgentUndoRedoRequest, signal?: AbortSignal) =>
      redoAgentObjectsMock(payload, signal),
    fetchAgentMcpTools: (signal?: AbortSignal) => fetchAgentMcpToolsMock(signal),
    fetchAgentMtfTable: (
      params?: {
        workspace_id?: string | undefined;
        pane_id?: string | undefined;
        indicator_ids?: readonly string[] | undefined;
        expected_context_revision?: number | undefined;
      },
      signal?: AbortSignal,
    ) => fetchAgentMtfTableMock(params, signal),
  };
});

class MockResizeObserver {
  observe = vi.fn();
  unobserve = vi.fn();
  disconnect = vi.fn();
}

function makeFakeWsClient(): MarketWsClient {
  const stub = {
    subscribe: vi.fn(() => vi.fn()),
    onBarUpdate: vi.fn(() => vi.fn()),
    onResyncRequired: vi.fn(() => vi.fn()),
    onSubscribed: vi.fn(() => vi.fn()),
    onConnectionState: vi.fn(() => vi.fn()),
  };
  return stub as unknown as MarketWsClient;
}

function createInteractiveFakeWsClient() {
  const barListeners = new Set<(msg: WsBarUpdateMessage) => void>();
  const stub = {
    subscribe: vi.fn(() => vi.fn()),
    onBarUpdate: vi.fn((listener: (msg: WsBarUpdateMessage) => void) => {
      barListeners.add(listener);
      return () => {
        barListeners.delete(listener);
      };
    }),
    onResyncRequired: vi.fn(() => vi.fn()),
    onSubscribed: vi.fn(() => vi.fn()),
    onConnectionState: vi.fn(() => vi.fn()),
  };
  return {
    client: stub as unknown as MarketWsClient,
    emitBarUpdate: (msg: WsBarUpdateMessage) => {
      for (const listener of barListeners) {
        listener(msg);
      }
    },
  };
}

function createInteractiveMtfWsClient() {
  const barListeners = new Set<(msg: WsBarUpdateMessage) => void>();
  const subscribedListeners = new Set<(msg: WsSubscribedMessage) => void>();
  const errorListeners = new Set<(msg: WsErrorMessage) => void>();
  const feedStatusListeners = new Set<(msg: WsFeedStatusMessage) => void>();
  const activeCounts = new Map<string, number>();
  const subscribeCalls: Array<{ contractId: string; timeframe: string }> = [];
  const unsubscribeCalls: Array<{ contractId: string; timeframe: string }> = [];

  const stub = {
    subscribe: vi.fn((contractId: string, timeframe: string) => {
      const key = `${contractId.trim().toUpperCase()}|${timeframe.trim().toLowerCase()}`;
      subscribeCalls.push({ contractId, timeframe });
      activeCounts.set(key, (activeCounts.get(key) ?? 0) + 1);
      let disposed = false;
      return () => {
        if (disposed) {
          return;
        }
        disposed = true;
        unsubscribeCalls.push({ contractId, timeframe });
        const next = (activeCounts.get(key) ?? 1) - 1;
        if (next <= 0) {
          activeCounts.delete(key);
        } else {
          activeCounts.set(key, next);
        }
      };
    }),
    onBarUpdate: vi.fn((listener: (msg: WsBarUpdateMessage) => void) => {
      barListeners.add(listener);
      return () => {
        barListeners.delete(listener);
      };
    }),
    onResyncRequired: vi.fn(() => vi.fn()),
    onSubscribed: vi.fn((listener: (msg: WsSubscribedMessage) => void) => {
      subscribedListeners.add(listener);
      return () => {
        subscribedListeners.delete(listener);
      };
    }),
    onError: vi.fn((listener: (msg: WsErrorMessage) => void) => {
      errorListeners.add(listener);
      return () => {
        errorListeners.delete(listener);
      };
    }),
    onFeedStatus: vi.fn((listener: (msg: WsFeedStatusMessage) => void) => {
      feedStatusListeners.add(listener);
      return () => {
        feedStatusListeners.delete(listener);
      };
    }),
    onConnectionState: vi.fn(() => vi.fn()),
  };
  return {
    client: stub as unknown as MarketWsClient,
    subscribeCalls,
    unsubscribeCalls,
    getActiveKeys: () => Array.from(activeCounts.keys()),
    emitBarUpdate: (msg: WsBarUpdateMessage) => {
      for (const listener of barListeners) {
        listener(msg);
      }
    },
    emitSubscribed: (msg: WsSubscribedMessage) => {
      for (const listener of subscribedListeners) {
        listener(msg);
      }
    },
    emitError: (msg: WsErrorMessage) => {
      for (const listener of errorListeners) {
        listener(msg);
      }
    },
    emitFeedStatus: (msg: WsFeedStatusMessage) => {
      for (const listener of feedStatusListeners) {
        listener(msg);
      }
    },
  };
}

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const REAL_PNG_DATA_URL =
  "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

function makeBar(time: number, close: number): OhlcvBar {
  return {
    time,
    open: close - 0.5,
    high: close + 1,
    low: close - 1,
    close,
    volume: 100,
    is_closed: true,
  };
}

function makeScopeResponse(
  drawings: DrawingRecord[],
  rev = 1,
  canUndo = false,
  canRedo = false,
): DrawingScopeResponse {
  return {
    symbol: "MES",
    contract_id: "CON.F.US.MES.H26",
    pane_id: "pane-1",
    instrument: {
      root_symbol: "MES",
      name: "Micro E-mini S&P 500",
      exchange: "CME",
      tick_size: 0.25,
      tick_value: 1.25,
      currency: "USD",
    },
    scope_revision: rev,
    can_undo: canUndo,
    can_redo: canRedo,
    drawings,
  };
}

const SAMPLE_LAYOUT: LayoutRecord = {
  id: "layout-1",
  name: "2-Pane",
  template_id: "2-cols",
  panes: [
    {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    },
    {
      pane_id: "pane-2",
      root_symbol: "MNQ",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    },
  ],
  sync_config: {
    symbol: false,
    interval: false,
    crosshair: false,
    time: false,
    dateRange: false,
  },
  is_default: true,
  created_at_utc: 1700000000,
  updated_at_utc: 1700000000,
};

const TARGET_PANE_1: AgentTargetPaneInfo = {
  paneId: "pane-1",
  rootSymbol: "MES",
  contractId: "CON.F.US.MES.H26",
  timeframe: "5m",
  liveMode: false,
  playbackMode: "live",
  replayCursorTime: null,
};

describe("Chart Agent UI & Store (Phase 6 Part 2)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    useAgentStore.getState().setAuthErrorHandler(null);
    useAgentStore.getState().reset();
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    useBacktestStore.getState().setAuthErrorHandler(null);
    useBacktestStore.getState().reset();
    useReplayStore.getState().reset();
    useLayoutStore.getState().setAuthErrorHandler(null);
    useLayoutStore.getState().reset();
    useLayoutStore.getState().hydrateLayouts([SAMPLE_LAYOUT]);
    visibleRangeHandlers = [];
    getVisibleRangeMock.mockReturnValue(null);
    vi.stubGlobal("ResizeObserver", MockResizeObserver);
  });

  afterEach(() => {
    vi.useRealTimers();
    cleanup();
    useAgentStore.getState().reset();
    useDrawingStore.getState().reset();
    useReplayStore.getState().reset();
    vi.unstubAllGlobals();
  });

  it("provides all 11 Tier 1 RuleSpec presets and filters outputs strictly by replayCursorTime", () => {
    /**
     * Contract: AGENT_RULE_PRESETS covers all 11 backend RuleSpec detection_rule.kind values with
     * spec_version='1.0', and filterAgentOutputsByReplayCursor clamps lines, markers, and boxes
     * strictly at cursorTime without future leakage.
     * Defect caught: Missing preset rule kinds or future FVG/OB/RSI/BT_7H points leaking into replay view.
     */
    const kinds = Object.values(AGENT_RULE_PRESETS).map((s) => s.detection_rule.kind);
    expect(kinds).toEqual([
      "fvg",
      "order_block",
      "liquidity_sweep",
      "ema",
      "session_vwap",
      "session_breaks",
      "trend_magic",
      "bt7h",
      "rsi",
      "ema_crossover",
      "price_threshold",
    ]);
    expect(AGENT_RULE_PRESETS.bt7h.detection_rule).toEqual({
      kind: "bt7h",
      color: "#a855f7",
      show_closed: false,
    });
    expect(AGENT_RULE_PRESETS.trend_magic.detection_rule).toEqual({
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
    });
    for (const spec of Object.values(AGENT_RULE_PRESETS)) {
      expect(spec.spec_version).toBe("1.0");
    }

    const cursor = 1700000600;
    const filtered = filterAgentOutputsByReplayCursor(
      {
        lines: [
          {
            id: "rsi-14",
            name: "RSI (14)",
            kind: "rsi",
            pane: "oscillator",
            color: "#ab47bc",
            points: [
              { time: 1700000300, value: 45 },
              { time: 1700000600, value: 55 },
              { time: 1700000900, value: 72 },
            ],
          },
        ],
        markers: [
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "Past",
          },
          {
            time: 1700000600,
            detected_at_time: 1700000900,
            direction: "bearish",
            position: "aboveBar",
            shape: "arrowDown",
            color: "#ef5350",
            text: "Future detected_at",
          },
        ],
        boxes: [
          {
            kind: "fvg",
            direction: "bullish",
            top: 5010,
            bottom: 5004,
            midpoint: 5007,
            start_time: 1700000000,
            end_time: 1700001200,
            detected_at_time: 1700000600,
          },
          {
            kind: "order_block",
            direction: "bearish",
            top: 5020,
            bottom: 5015,
            midpoint: 5017.5,
            start_time: 1700000300,
            end_time: 1700000900,
            detected_at_time: 1700000900,
          },
        ],
      },
      cursor,
    );

    expect(filtered.lines[0]!.points.map((p) => p.time)).toEqual([1700000300, 1700000600]);
    expect(filtered.markers.map((m) => m.text)).toEqual(["Past"]);
    expect(filtered.boxes).toHaveLength(1);
    expect(filtered.boxes[0]!.end_time).toBe(cursor);
  });

  it("debounces context sync at 150ms, canonicalizes fields, deduplicates, and avoids WS echo loops", async () => {
    /**
     * Contract: scheduleContextSync debounces at 150ms, canonicalizes visible_time_range and replay
     * cursor invariants, prevents redundant PUT calls, ignores stale/dirty WS echoes, and syncs
     * external WS active_pane_id into useLayoutStore without triggering an echo loop.
     * Defect caught: Infinite WS->store->PUT echo loops or out-of-order WS overwrites during local edits.
     */
    vi.useFakeTimers();
    const snapshotRev2: AgentWorkspaceSnapshot = {
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
        visible_time_range: { from: 1700000000, to: 1700003600 },
        replay_cursor_time: null,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: { from: 1700000000, to: 1700003600 },
          replay_cursor_time: null,
          selected_object_ids: [],
        },
        {
          pane_id: "pane-2",
          root_symbol: "MNQ",
          contract_id: "CON.F.US.MNQ.H26",
          timeframe: "15m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700003600,
    };
    updateAgentContextMock.mockResolvedValue(snapshotRev2);

    const request: AgentContextUpdateRequest = {
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "con.f.us.mes.h26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "replay",
          replay_cursor_time: null, // must normalize to playback_mode="live"
          visible_time_range: { from: 1700003600.8, to: 1700000000.2 }, // must sort & int-truncate
          selected_object_ids: [],
        },
        {
          pane_id: "pane-2",
          root_symbol: "MNQ",
          contract_id: "CON.F.US.MNQ.H26",
          timeframe: "15m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    };

    useAgentStore.getState().scheduleContextSync(request);
    expect(updateAgentContextMock).not.toHaveBeenCalled();

    // WS update arriving while localDirtyGeneration > syncedGeneration must be ignored
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      ...snapshotRev2,
      context_revision: 3,
      active_pane_id: "pane-2",
    });
    expect(useLayoutStore.getState().activePaneId).toBe("pane-1");

    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
    });

    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
    expect(updateAgentContextMock.mock.calls[0]![0]).toEqual({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: { from: 1700000000, to: 1700003600 },
          replay_cursor_time: null,
          selected_object_ids: [],
        },
        {
          pane_id: "pane-2",
          root_symbol: "MNQ",
          contract_id: "CON.F.US.MNQ.H26",
          timeframe: "15m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    // Re-scheduling identical canonical state must NOT fire another PUT
    useAgentStore.getState().scheduleContextSync(request);
    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);

    // External WS update with higher revision and no pending local dirty syncs active_pane_id
    const wsSnapshotRev4: AgentWorkspaceSnapshot = {
      ...snapshotRev2,
      context_revision: 4,
      active_pane_id: "pane-2",
    };
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      ...wsSnapshotRev4,
    });
    expect(useLayoutStore.getState().activePaneId).toBe("pane-2");

    // Scheduling the WS-received state does NOT emit a PUT echo
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-2",
      panes: wsSnapshotRev4.panes,
    });
    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
  });

  it("clears stale pane indicators on scopeKey change and refreshes on replay cursor change", async () => {
    /**
     * Contract: Changing a pane's scopeKey clears stale indicatorsByPane[paneId] and previewResult,
     * while changing replay cursor on a pane with active indicators refreshes loadPaneIndicators.
     * Defect caught: Stale indicator series from MES/5m persisting after switch to MNQ/15m or stale replay cursor.
     */
    const activeInd: AgentActiveIndicator = {
      indicator_id: "agent-ema-20",
      name: "EMA 20",
      tier: "rule_spec",
      spec_digest: "dig-1",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [activeInd] },
      previewResult: {
        preview_token: "prev-1",
        spec_digest: "dig-1",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [],
        drawing_candidates: [],
      },
      previewDraftFingerprint: "fp-1",
    });

    updateAgentContextMock.mockResolvedValue({
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700000600,
    });
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 3,
      replay_cursor_time: 1700000300,
      indicators: [activeInd],
    });

    // Establish initial pane tracking
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    // Change replay cursor -> refreshes loadPaneIndicators
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 3,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "replay",
        visible_time_range: null,
        replay_cursor_time: 1700000300,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "replay",
          visible_time_range: null,
          replay_cursor_time: 1700000300,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "replay",
          visible_time_range: null,
          replay_cursor_time: 1700000300,
          selected_object_ids: [],
        },
      ],
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1" },
      expect.any(AbortSignal),
    );

    // Change scopeKey (MES -> MNQ) -> clears indicatorsByPane['pane-1'] and previewResult
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MNQ",
          contract_id: "CON.F.US.MNQ.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "replay",
          visible_time_range: null,
          replay_cursor_time: 1700000300,
          selected_object_ids: [],
        },
      ],
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();
    expect(useAgentStore.getState().previewResult).toBeNull();
  });

  it("enforces Validate -> Preview -> Apply lifecycle, invalidates on edit, and handles one_off_draw OCC + Undo/Redo", async () => {
    /**
     * Contract: AgentPanel disables Preview until Validate succeeds and Apply until Preview succeeds,
     * invalidates gates on spec edit, commits one_off_draw with expected_revision + idempotency_key,
     * and wires shared Undo/Redo + Select/Delete for agent-created drawings.
     * Defect caught: Out-of-order apply without preview, stale revision conflict, or missing drawingStore sync.
     */
    const scopeTarget = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    fetchDrawingsMock.mockResolvedValueOnce(makeScopeResponse([], 2, false, false));
    await useDrawingStore.getState().loadScope(scopeTarget);

    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "digest-oneoff",
      validation_token: "val-1",
      normalized_spec: AGENT_RULE_PRESETS.price_threshold,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-oneoff",
      spec_digest: "digest-oneoff",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 20,
      replay_cursor_time: null,
      lines: [
        {
          id: "price-threshold",
          name: "Price Threshold",
          kind: "price_threshold",
          pane: "main",
          color: "#42a5f5",
          points: [{ time: 1700000000, value: 5000 }],
        },
      ],
      markers: [],
      boxes: [],
      drawing_candidates: [{ type: "hline" }],
    });
    const agentDrawing: DrawingRecord = {
      id: "agent-hline-1",
      revision: 1,
      type: "hline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "agent",
      source_bar_refs: [1700000000],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
      style: {},
      metadata: { detected_at_time: 1700000000 },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    applyAgentIndicatorMock.mockResolvedValue({
      applied: true,
      mode: "one_off_draw",
      tier: "rule_spec",
      spec_digest: "digest-oneoff",
      pane_id: "pane-1",
      affected_ids: ["agent-hline-1"],
      scope_revision: 3,
      deduplicated: false,
      drawings: [agentDrawing],
    });
    fetchDrawingsMock.mockResolvedValueOnce(makeScopeResponse([agentDrawing], 3, true, false));
    undoAgentObjectsMock.mockResolvedValue(
      Object.assign(makeScopeResponse([], 4, false, true), {
        deduplicated: false,
        affected_ids: ["agent-hline-1"],
      }),
    );
    fetchDrawingsMock.mockResolvedValueOnce(makeScopeResponse([], 4, false, true));
    redoAgentObjectsMock.mockResolvedValue(
      Object.assign(makeScopeResponse([agentDrawing], 5, true, false), {
        deduplicated: false,
        affected_ids: ["agent-hline-1"],
      }),
    );
    fetchDrawingsMock.mockResolvedValueOnce(makeScopeResponse([agentDrawing], 5, true, false));

    useAgentStore.getState().setOpen(true);
    useAgentStore.getState().selectPreset("price_threshold");

    render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={scopeTarget}
        statusData={{ agent: { enabled: true, custom_code_enabled: false, sandbox_available: false } }}
      />,
    );

    const validateBtn = screen.getByRole("button", { name: "1. Validate" }) as HTMLButtonElement;
    const previewBtn = screen.getByRole("button", { name: "2. Preview" }) as HTMLButtonElement;
    const applyBtn = screen.getByRole("button", {
      name: "3. Commit Agent Drawings",
    }) as HTMLButtonElement;

    expect(validateBtn.disabled).toBe(false);
    expect(previewBtn.disabled).toBe(true);
    expect(applyBtn.disabled).toBe(true);

    // Step 1: Validate
    await act(async () => {
      fireEvent.click(validateBtn);
      await Promise.resolve();
    });
    expect(previewBtn.disabled).toBe(false);
    expect(applyBtn.disabled).toBe(true);

    // Editing RuleSpec JSON invalidates validation immediately
    const specTextarea = screen.getByLabelText("RuleSpec JSON") as HTMLTextAreaElement;
    fireEvent.change(specTextarea, {
      target: { value: specTextarea.value.replace("5000", "5005") },
    });
    expect(previewBtn.disabled).toBe(true);

    // Re-validate -> Preview -> Apply
    await act(async () => {
      fireEvent.click(validateBtn);
      await Promise.resolve();
    });
    expect(previewBtn.disabled).toBe(false);

    await act(async () => {
      fireEvent.click(previewBtn);
      await Promise.resolve();
    });
    expect(applyBtn.disabled).toBe(false);

    await act(async () => {
      fireEvent.click(applyBtn);
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(applyAgentIndicatorMock).toHaveBeenCalledWith(
      expect.objectContaining({
        pane_id: "pane-1",
        spec_digest: "digest-oneoff",
        preview_token: "prev-oneoff",
        expected_revision: 2,
        idempotency_key: expect.stringMatching(/^agent-/),
      }),
      expect.any(AbortSignal),
    );
    expect(screen.getByText(/agent-hline-1/)).toBeTruthy();

    // Select drawing in Agent Drawings list
    fireEvent.click(screen.getByRole("button", { name: "Select drawing agent-hline-1" }));
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");
    expect(useDrawingStore.getState().selectedByScope[scopeKey]).toBe("agent-hline-1");

    // Agent Undo uses expected_revision=3 and reloads drawingStore to rev 4
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Agent Undo" }));
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(undoAgentObjectsMock).toHaveBeenCalledWith(
      expect.objectContaining({
        pane_id: "pane-1",
        expected_revision: 3,
      }),
      expect.any(AbortSignal),
    );
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(4);

    // Agent Redo uses expected_revision=4 and reloads drawingStore to rev 5
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Agent Redo" }));
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(redoAgentObjectsMock).toHaveBeenCalledWith(
      expect.objectContaining({
        pane_id: "pane-1",
        expected_revision: 4,
      }),
      expect.any(AbortSignal),
    );
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(5);
  });

  it("handles 409 revision_conflict, 409 indicator_workflow_order, Tier 2 403 fail-closed, and PNG capture validation", async () => {
    /**
     * Contract: 409 revision_conflict reloads drawingStore, 409 indicator_workflow_order clears
     * stale previewResult, Tier 2 403 surfaces fail-closed error, and capturePaneSnapshot validates
     * PNG data URL & integer dimensions before calling POST /api/agent/capture.
     * Defect caught: Stale drawing revision after 409, stale preview token reuse, or invalid capture upload.
     */
    const scopeTarget = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));
    await useDrawingStore.getState().loadScope(scopeTarget);

    // Seed validated + previewed one_off_draw state
    useAgentStore.getState().selectPreset("price_threshold");
    const fp1 = useAgentStore.getState().ruleSpecText;
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-1",
      validation_token: "val-1",
      normalized_spec: AGENT_RULE_PRESETS.price_threshold,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-1",
      spec_digest: "dig-1",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().validateDraft();
    await useAgentStore.getState().runPreview(TARGET_PANE_1);
    expect(fp1).toContain("price_threshold");

    // 409 revision_conflict triggers drawingStore.loadScope
    fetchDrawingsMock.mockClear();
    fetchDrawingsMock.mockResolvedValueOnce(makeScopeResponse([], 5, false, false));
    applyAgentIndicatorMock.mockRejectedValueOnce(
      new ApiError(409, "Revision conflict", { code: "revision_conflict" }),
    );
    await useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, scopeTarget);
    expect(fetchDrawingsMock).toHaveBeenCalledTimes(1);
    expect(useAgentStore.getState().error).toContain("revision conflict");

    // 409 indicator_workflow_order clears stale previewResult
    applyAgentIndicatorMock.mockRejectedValueOnce(
      new ApiError(409, "Preview expired", { code: "indicator_workflow_order" }),
    );
    await useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, scopeTarget);
    expect(useAgentStore.getState().previewResult).toBeNull();
    expect(useAgentStore.getState().error).toContain("Preview expired");

    // Tier 2 403 sandbox_disabled fails closed WITHOUT triggering authErrorHandler logout
    const authSpy = vi.fn();
    useAgentStore.getState().setAuthErrorHandler(authSpy);
    useAgentStore.getState().setTier("custom_code");
    validateAgentIndicatorMock.mockResolvedValueOnce({
      valid: true,
      tier: "custom_code",
      spec_digest: "dig-tier2",
      validation_token: "val-tier2",
      normalized_spec: null,
      errors: [],
      warnings: ["AGENT_CUSTOM_CODE_ENABLED=false"],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    await useAgentStore.getState().validateDraft();
    previewAgentIndicatorMock.mockRejectedValueOnce(
      new ApiError(403, "Tier 2 custom code disabled", { code: "sandbox_disabled" }),
    );
    const tier2Res = await useAgentStore.getState().runPreview(TARGET_PANE_1);
    expect(tier2Res).toBeNull();
    expect(authSpy).not.toHaveBeenCalled();
    expect(useAgentStore.getState().error).toContain("Tier 2 custom code disabled");
    useAgentStore.getState().setAuthErrorHandler(null);

    // Capture validation: rejects non-PNG, accepts valid PNG
    const unsubBad = registerPaneCaptureProvider("pane-1", () => ({
      imageDataUrl: "data:image/jpeg;base64,abc",
      width: 400,
      height: 300,
    }));
    const badCap = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(badCap).toBeNull();
    expect(uploadAgentCaptureMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().error).toContain("PNG");
    unsubBad();

    const unsubGood = registerPaneCaptureProvider("pane-1", () => ({
      imageDataUrl: REAL_PNG_DATA_URL,
      width: 640,
      height: 360,
    }));
    uploadAgentCaptureMock.mockResolvedValueOnce({
      stored: true,
      workspace_id: "default",
      pane_id: "pane-1",
      width: 640,
      height: 360,
      playback_mode: "live",
      replay_cursor_time: null,
      captured_at_utc: 1700000600,
    });
    const goodCap = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(goodCap?.stored).toBe(true);
    expect(uploadAgentCaptureMock).toHaveBeenCalledTimes(1);
    unsubGood();
  });

  it("renders Agent boxes, RSI oscillator priceScale, merged markers, and capture provider in ChartPane while keeping 2 primitives", async () => {
    /**
     * Contract: ChartPane keeps attached primitives at 2 (Drawings + Backtest/Agent), projects
     * Agent preview & active boxes into BacktestOverlayPrimitive, creates separate 'agent-oscillator'
     * scale with scaleMargins {top: 0.72, bottom: 0.04} for oscillator lines, merges sorted markers,
     * reports visible range, and registers takeScreenshot PNG provider.
     * Defect caught: Extra attached primitive breaking ChartPane primitive count, RSI compressing price
     * bars, or missing replay cursor filtering on Agent overlays.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5004),
      makeBar(1700000600, 5008),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 0, false, false));

    useAgentStore.setState({
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-rsi-14",
            name: "RSI (14)",
            tier: "rule_spec",
            spec_digest: "dig-rsi",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000600,
            outputs: {
              lines: [
                {
                  id: "rsi-14",
                  name: "RSI (14)",
                  kind: "rsi",
                  pane: "oscillator",
                  color: "#ab47bc",
                  points: [
                    { time: 1700000000, value: 42 },
                    { time: 1700000600, value: 74 },
                  ],
                },
              ],
              markers: [
                {
                  time: 1700000600,
                  detected_at_time: 1700000600,
                  direction: "bearish",
                  position: "aboveBar",
                  shape: "arrowDown",
                  color: "#ef5350",
                  text: "RSI >= 70",
                },
              ],
              boxes: [
                {
                  kind: "fvg",
                  direction: "bullish",
                  top: 5006,
                  bottom: 5002,
                  midpoint: 5004,
                  start_time: 1700000000,
                  end_time: 1700000600,
                  detected_at_time: 1700000600,
                  mitigated: false,
                  invalidated: false,
                },
              ],
            },
          },
        ],
      },
      previewResult: {
        preview_token: "prev-box",
        spec_digest: "dig-box",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        bar_count: 3,
        replay_cursor_time: null,
        lines: [],
        markers: [
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "Preview Sweep",
          },
        ],
        boxes: [
          {
            kind: "order_block",
            direction: "bearish",
            top: 5009,
            bottom: 5005,
            midpoint: null,
            start_time: 1700000000,
            end_time: 1700000600,
            detected_at_time: 1700000300,
            mitigated: true,
            invalidated: false,
          },
        ],
        drawing_candidates: [],
      },
      showPreview: true,
    });

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={makeFakeWsClient()}
        coordinator={new PaneFetchCoordinator()}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(attachPrimitiveMock).toHaveBeenCalledTimes(2);
    const btPrimitive = attachPrimitiveMock.mock.calls[1]![0] as BacktestOverlayPrimitive;
    const snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(2);
    expect(snap.projectedAgentBoxes[0]!.box.isPreview).toBe(false);
    expect(snap.projectedAgentBoxes[0]!.yMid).not.toBeNull();
    expect(snap.projectedAgentBoxes[1]!.box.isPreview).toBe(true);
    expect(snap.projectedAgentBoxes[1]!.yMid).toBeNull();

    // Oscillator line uses dedicated 'agent-oscillator' priceScaleId + margins, no title banner or right-axis pill
    expect(lineAddSeriesMock).toHaveBeenCalledWith(
      expect.objectContaining({
        priceScaleId: "agent-oscillator",
        title: "",
        lastValueVisible: false,
      }),
    );
    expect(lineApplyOptions).toHaveBeenCalledWith({
      scaleMargins: { top: 0.72, bottom: 0.04 },
    });

    // Markers merged & sorted ascending by time (1700000300 before 1700000600)
    const lastMarkers = setMarkersMock.mock.calls.at(-1)?.[0] as Array<{
      time: number;
      text: string;
    }>;
    expect(lastMarkers.map((m) => m.time)).toEqual([1700000300, 1700000600]);
    expect(lastMarkers[0]!.text).toBe("[Preview] Preview Sweep");
    expect(lastMarkers[1]!.text).toBe("RSI >= 70");

    // Visible range reporting & takeScreenshot capture provider
    act(() => {
      visibleRangeHandlers[0]?.({ from: 1700000000, to: 1700000600 });
    });
    expect(useAgentStore.getState().visibleRangesByPane["pane-1"]).toEqual({
      from: 1700000000,
      to: 1700000600,
    });

    uploadAgentCaptureMock.mockResolvedValueOnce({
      stored: true,
      workspace_id: "default",
      pane_id: "pane-1",
      width: 640,
      height: 360,
      playback_mode: "live",
      replay_cursor_time: null,
      captured_at_utc: 1700000600,
    });
    const cap = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(cap?.stored).toBe(true);
    expect(takeScreenshotMock).toHaveBeenCalledTimes(1);
  });

  it("renders TopToolbar Agent toggle, MCP 12-tools viewer, active indicator Remove, and auth/reset fail-closed cleanup", async () => {
    /**
     * Contract: TopToolbar toggles AgentPanel, AgentPanel displays source-of-truth note, loads the
     * 12 MCP tools, removes active indicators, routes 401/403 to authErrorHandler, and reset()
     * aborts timers/controllers while bumping sessionEpoch.
     * Defect caught: Missing TopToolbar Agent button, missing MCP schema viewer, or leaked timers/state on logout.
     */
    const tools = Array.from({ length: 12 }, (_, idx) => ({
      name: `tool_${idx + 1}`,
      description: `Description ${idx + 1}`,
      inputSchema: { type: "object" },
    }));
    fetchAgentMcpToolsMock.mockResolvedValueOnce({ tools });
    removeAgentIndicatorMock.mockResolvedValueOnce({
      removed: true,
      indicator_id: "agent-ema-20",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      indicators: [],
    });

    useAgentStore.setState({
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-ema-20",
            name: "EMA (20)",
            tier: "rule_spec",
            spec_digest: "dig-ema",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000600,
            outputs: { lines: [], markers: [], boxes: [] },
          },
        ],
      },
    });

    const onToggleAgent = vi.fn(() => useAgentStore.getState().togglePanel());
    const { rerender } = render(
      <>
        <TopToolbar
          wsState="connected"
          statusData={{ feed_state: "LIVE" }}
          contractsPendingRetry={false}
          loadError={null}
          onSelectLayout={vi.fn()}
          onRetryContracts={vi.fn()}
          onLogout={vi.fn()}
          isAgentOpen={false}
          onToggleAgent={onToggleAgent}
        />
        <AgentPanel
          activeTarget={TARGET_PANE_1}
          activeDrawingScope={{
            symbol: "MES",
            contractId: "CON.F.US.MES.H26",
            paneId: "pane-1",
          }}
          statusData={{ agent: { enabled: true, custom_code_enabled: false, sandbox_available: false } }}
        />
      </>,
    );

    expect(screen.queryByLabelText("Chart Agent Workspace")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Agent" }));
    expect(onToggleAgent).toHaveBeenCalledTimes(1);

    rerender(
      <>
        <TopToolbar
          wsState="connected"
          statusData={{ feed_state: "LIVE" }}
          contractsPendingRetry={false}
          loadError={null}
          onSelectLayout={vi.fn()}
          onRetryContracts={vi.fn()}
          onLogout={vi.fn()}
          isAgentOpen={true}
          onToggleAgent={onToggleAgent}
        />
        <AgentPanel
          activeTarget={TARGET_PANE_1}
          activeDrawingScope={{
            symbol: "MES",
            contractId: "CON.F.US.MES.H26",
            paneId: "pane-1",
          }}
          statusData={{ agent: { enabled: true, custom_code_enabled: false, sandbox_available: false } }}
        />
      </>,
    );

    expect(screen.getByLabelText("Chart Agent Workspace")).toBeTruthy();
    expect(screen.getByText(/Structured \(time, price\) JSON is source of truth/)).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: /MCP Tools/ }));
      await Promise.resolve();
    });
    expect(screen.getByText("tool_1")).toBeTruthy();
    expect(screen.getByText("tool_12")).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Remove indicator agent-ema-20" }));
      await Promise.resolve();
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toEqual([]);

    // 401/403 triggers authErrorHandler
    const authErrHandler = vi.fn();
    useAgentStore.getState().setAuthErrorHandler(authErrHandler);
    validateAgentIndicatorMock.mockRejectedValueOnce(new ApiError(401, "Session expired"));
    await useAgentStore.getState().validateDraft();
    expect(authErrHandler).toHaveBeenCalledWith(401, "Session expired");

    // reset() bumps sessionEpoch and clears state + pending timers
    const prevEpoch = useAgentStore.getState().sessionEpoch;
    useAgentStore.getState().reset();
    expect(useAgentStore.getState().sessionEpoch).toBe(prevEpoch + 1);
    expect(useAgentStore.getState().isOpen).toBe(false);
    expect(useAgentStore.getState().indicatorsByPane).toEqual({});
  });

  it("resets mitigated/invalidated on rewind and rejects invalid/future source_bar_refs on markers and boxes", () => {
    /**
     * Contract: filterAgentOutputsByReplayCursor resets mitigated/invalidated to false when
     * box.end_time > cursorTime (while preserving them when box.end_time <= cursorTime), and
     * rejects markers/boxes with future, non-finite, or non-array source_bar_refs.
     * Defect caught: P1-04 future source_bar_refs leakage and P2-02 future mitigated/invalidated leak.
     */
    const cursor = 1700000600;
    const out = filterAgentOutputsByReplayCursor(
      {
        lines: [],
        markers: [
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            source_bar_refs: [1700000000, 1700000300],
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "Valid Marker",
          },
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            source_bar_refs: [1700000000, 1700000900],
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "Future Ref Marker",
          },
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            source_bar_refs: [Number.NaN],
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "NaN Ref Marker",
          },
          {
            time: 1700000300,
            detected_at_time: 1700000300,
            source_bar_refs: "bad" as unknown as number[],
            direction: "bullish",
            position: "belowBar",
            shape: "arrowUp",
            color: "#26a69a",
            text: "Bad Ref Type Marker",
          },
        ],
        boxes: [
          {
            kind: "fvg",
            direction: "bullish",
            top: 5010,
            bottom: 5004,
            midpoint: 5007,
            start_time: 1700000000,
            end_time: 1700001200,
            detected_at_time: 1700000300,
            source_bar_refs: [1700000000, 1700000300],
            mitigated: true,
            invalidated: true,
            label: "Extended Clamped",
          },
          {
            kind: "order_block",
            direction: "bearish",
            top: 5020,
            bottom: 5015,
            midpoint: 5017.5,
            start_time: 1700000000,
            end_time: 1700000600,
            detected_at_time: 1700000300,
            source_bar_refs: [1700000000, 1700000600],
            mitigated: true,
            invalidated: false,
            label: "Already Mitigated",
          },
          {
            kind: "fvg",
            direction: "bullish",
            top: 5010,
            bottom: 5004,
            midpoint: 5007,
            start_time: 1700000000,
            end_time: 1700000600,
            detected_at_time: 1700000300,
            source_bar_refs: [1700000900],
            label: "Future Ref Box",
          },
        ],
      },
      cursor,
    );

    expect(out.markers.map((m) => m.text)).toEqual(["Valid Marker"]);
    expect(out.boxes.map((b) => b.label)).toEqual(["Extended Clamped", "Already Mitigated"]);
    expect(out.boxes[0]!.end_time).toBe(cursor);
    expect(out.boxes[0]!.mitigated).toBe(false);
    expect(out.boxes[0]!.invalidated).toBe(false);
    expect(out.boxes[1]!.end_time).toBe(1700000600);
    expect(out.boxes[1]!.mitigated).toBe(true);
    expect(out.boxes[1]!.invalidated).toBe(false);
  });

  it("enforces live_indicator 3-step UI flow and invalidates Apply on post-Preview draft edits", async () => {
    /**
     * Contract: live_indicator follows 1. Validate -> 2. Preview -> 3. Apply Indicator in UI,
     * editing RuleSpec JSON after Preview disables Apply and blocks applyCurrentIndicator, and
     * re-validating + re-previewing updates indicatorsByPane and clears previewResult.
     * Defect caught: Stale preview surviving post-preview edits or live_indicator apply failing to persist.
     */
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-ema",
      validation_token: "val-ema",
      normalized_spec: AGENT_RULE_PRESETS.ema,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-ema",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 15,
      replay_cursor_time: null,
      lines: [
        {
          id: "agent-ema-20",
          name: "EMA (20)",
          kind: "ema",
          pane: "main",
          color: "#2962ff",
          points: [{ time: 1700000000, value: 5000 }],
        },
      ],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    applyAgentIndicatorMock.mockResolvedValue({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-ema-20",
      name: "EMA (20)",
      tier: "rule_spec",
      spec_digest: "dig-ema",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      outputs: {
        lines: [
          {
            id: "agent-ema-20",
            name: "EMA (20)",
            kind: "ema",
            pane: "main",
            color: "#2962ff",
            points: [{ time: 1700000000, value: 5000 }],
          },
        ],
        markers: [],
        boxes: [],
      },
    });

    useAgentStore.getState().setOpen(true);
    useAgentStore.getState().selectPreset("ema");

    render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ agent: { enabled: true, custom_code_enabled: false, sandbox_available: false } }}
      />,
    );

    const validateBtn = screen.getByRole("button", { name: "1. Validate" }) as HTMLButtonElement;
    const previewBtn = screen.getByRole("button", { name: "2. Preview" }) as HTMLButtonElement;
    const applyBtn = screen.getByRole("button", { name: "3. Apply Indicator" }) as HTMLButtonElement;

    await act(async () => {
      fireEvent.click(validateBtn);
      await Promise.resolve();
    });
    await act(async () => {
      fireEvent.click(previewBtn);
      await Promise.resolve();
    });
    expect(applyBtn.disabled).toBe(false);

    // Edit RuleSpec AFTER Preview -> disables Apply and blocks programmatic applyCurrentIndicator
    const specTextarea = screen.getByLabelText("RuleSpec JSON") as HTMLTextAreaElement;
    fireEvent.change(specTextarea, {
      target: { value: specTextarea.value.replace('"period": 20', '"period": 21') },
    });
    expect(applyBtn.disabled).toBe(true);
    expect(previewBtn.disabled).toBe(true);

    const blockedApply = await useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, null);
    expect(blockedApply).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    // Re-validate -> Re-preview -> Apply
    await act(async () => {
      fireEvent.click(validateBtn);
      await Promise.resolve();
    });
    await act(async () => {
      fireEvent.click(previewBtn);
      await Promise.resolve();
    });
    await act(async () => {
      fireEvent.click(applyBtn);
      await Promise.resolve();
    });

    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(1);
    expect(useAgentStore.getState().previewResult).toBeNull();
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]?.map((i) => i.indicator_id)).toEqual([
      "agent-ema-20",
    ]);
  });

  it("ignores stale scope loadPaneIndicators, older HTTP revisions, and fixes debounce collapse syncedGeneration", async () => {
    /**
     * Contract:
     * 1. Switching pane scope aborts/invalidates in-flight loadPaneIndicators so late MES responses never overwrite MNQ.
     * 2. HTTP loadPaneIndicators / loadContextDetail with context_revision < WS rev is ignored.
     * 3. scheduleContextSync(A) -> scheduleContextSync(B) -> scheduleContextSync(A) within 150ms advances
     *    syncedGeneration === localDirtyGeneration so subsequent WS updates are accepted.
     * Defect caught: P1-02/P2-01 stale scope overwrite, P1-06 revision regression, P1-05 stuck dirty generation.
     */
    vi.useFakeTimers();
    const makeSnap = (sym: RootSymbol, rev: number): AgentWorkspaceSnapshot => ({
      workspace_id: "default",
      context_revision: rev,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: sym,
        contract_id: `CON.F.US.${sym}.H26`,
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: sym,
          contract_id: `CON.F.US.${sym}.H26`,
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700000600,
    });

    // 1. Debounce collapse: sync A -> schedule B -> schedule A within 150ms
    const snapA = makeSnap("MES", 1);
    updateAgentContextMock.mockResolvedValueOnce(snapA);
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: snapA.panes,
    });
    expect(useAgentStore.getState().syncedGeneration).toBe(
      useAgentStore.getState().localDirtyGeneration,
    );

    const reqB: AgentContextUpdateRequest = {
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [{ ...snapA.panes[0]!, timeframe: "15m" }],
    };
    const reqA: AgentContextUpdateRequest = {
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: snapA.panes,
    };
    useAgentStore.getState().scheduleContextSync(reqB);
    useAgentStore.getState().scheduleContextSync(reqA);
    expect(useAgentStore.getState().syncedGeneration).toBe(
      useAgentStore.getState().localDirtyGeneration,
    );

    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);

    // Subsequent WS rev 2 must NOT be dropped
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      ...makeSnap("MES", 2),
    });
    expect(useAgentStore.getState().contextRevision).toBe(2);

    // 2. Stale scope loadPaneIndicators: MES resolves late after switch to MNQ
    const deferredMesInd = createDeferred<AgentIndicatorsListResponse>();
    let capturedSignal: AbortSignal | undefined;
    fetchAgentIndicatorsMock.mockImplementationOnce((_params, signal) => {
      capturedSignal = signal;
      return deferredMesInd.promise;
    });

    const mesLoadPromise = useAgentStore.getState().loadPaneIndicators("pane-1");
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeSnap("MNQ", 3).panes,
    });
    expect(capturedSignal?.aborted).toBe(true);

    deferredMesInd.resolve({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 10,
      replay_cursor_time: null,
      indicators: [
        {
          indicator_id: "stale-mes",
          name: "Stale MES",
          tier: "rule_spec",
          spec_digest: "d-mes",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000600,
          outputs: { lines: [], markers: [], boxes: [] },
        },
      ],
    });
    const mesLoadRes = await mesLoadPromise;
    expect(mesLoadRes).toBeNull();
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();

    // Complete MNQ context sync so pane-1 leaves pendingScopeChangePanes before testing rev 8 WS vs rev 7 HTTP
    updateAgentContextMock.mockResolvedValueOnce(makeSnap("MNQ", 3));
    await useAgentStore.getState().flushContextSync();

    // 3. Older HTTP revision (rev 7) resolving after WS rev 8 must be ignored
    const deferredOlderInd = createDeferred<AgentIndicatorsListResponse>();
    fetchAgentIndicatorsMock.mockReturnValueOnce(deferredOlderInd.promise);
    const olderPromise = useAgentStore.getState().loadPaneIndicators("pane-1");

    const wsInd: AgentActiveIndicator = {
      indicator_id: "ws-rev-8",
      name: "WS Rev 8",
      tier: "rule_spec",
      spec_digest: "d-8",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000700,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 8,
      indicators: [wsInd],
    });

    deferredOlderInd.resolve({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      replay_cursor_time: null,
      indicators: [],
    });
    const olderRes = await olderPromise;
    expect(olderRes).toBeNull();
    expect(useAgentStore.getState().contextRevision).toBe(8);
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]?.map((i) => i.indicator_id)).toEqual([
      "ws-rev-8",
    ]);
  });

  it("aborts in-flight requests and pre-await mutations when reset() fires, and fails closed on PUT /context errors", async () => {
    /**
     * Contract:
     * 1. reset() cancels pending debounce timers, aborts in-flight requests, and stops
     *    applyCurrentIndicator / undoAgentScope from firing mutations if reset() runs during loadScope await.
     * 2. Failing PUT /api/agent/context blocks runPreview, applyCurrentIndicator, and capturePaneSnapshot
     *    fail-closed without calling downstream endpoints.
     * Defect caught: P1-01 post-logout mutations after await, P1-07/P2-03 stale backend preview/apply/capture.
     */
    vi.useFakeTimers();

    // 1a. Pending debounce timer cancelled by reset()
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });
    useAgentStore.getState().reset();
    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS * 2);
      await Promise.resolve();
    });
    expect(updateAgentContextMock).not.toHaveBeenCalled();

    // 1b. In-flight validateDraft aborted & late response ignored on reset()
    const deferredValidate = createDeferred<AgentValidateIndicatorResponse>();
    let validateSignal: AbortSignal | undefined;
    validateAgentIndicatorMock.mockImplementationOnce((_payload, signal) => {
      validateSignal = signal;
      return deferredValidate.promise;
    });
    const validatePromise = useAgentStore.getState().validateDraft();
    expect(validateSignal?.aborted).toBe(false);
    useAgentStore.getState().reset();
    expect(validateSignal?.aborted).toBe(true);
    deferredValidate.resolve({
      valid: true,
      tier: "rule_spec",
      spec_digest: "late",
      validation_token: "val-late",
      normalized_spec: AGENT_RULE_PRESETS.fvg,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    expect(await validatePromise).toBeNull();
    expect(useAgentStore.getState().validationResult).toBeNull();

    // 1c. Pre-await sessionEpoch check in applyCurrentIndicator & undoAgentScope during loadScope await
    const scopeTarget = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    useAgentStore.getState().selectPreset("price_threshold");
    validateAgentIndicatorMock.mockResolvedValueOnce({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-1",
      validation_token: "val-1",
      normalized_spec: AGENT_RULE_PRESETS.price_threshold,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-1",
      spec_digest: "dig-1",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 5,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [{ type: "hline" }],
    });
    await useAgentStore.getState().validateDraft();
    await useAgentStore.getState().runPreview(TARGET_PANE_1);

    const deferredDrawings1 = createDeferred<DrawingScopeResponse>();
    fetchDrawingsMock.mockReturnValueOnce(deferredDrawings1.promise);
    const applyDuringReset = useAgentStore
      .getState()
      .applyCurrentIndicator(TARGET_PANE_1, scopeTarget);
    await Promise.resolve();
    useAgentStore.getState().reset();
    deferredDrawings1.resolve(makeScopeResponse([], 1, false, false));
    expect(await applyDuringReset).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    useDrawingStore.getState().reset();
    const deferredDrawings2 = createDeferred<DrawingScopeResponse>();
    fetchDrawingsMock.mockReturnValueOnce(deferredDrawings2.promise);
    const undoDuringReset = useAgentStore.getState().undoAgentScope("pane-1", scopeTarget);
    await Promise.resolve();
    useAgentStore.getState().reset();
    deferredDrawings2.resolve(makeScopeResponse([], 2, true, false));
    expect(await undoDuringReset).toBe(false);
    expect(undoAgentObjectsMock).not.toHaveBeenCalled();

    // 2. Fail-closed PUT /context blocks runPreview, applyCurrentIndicator, and capturePaneSnapshot
    useAgentStore.getState().selectPreset("ema");
    validateAgentIndicatorMock.mockResolvedValueOnce({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-ema",
      validation_token: "val-ema",
      normalized_spec: AGENT_RULE_PRESETS.ema,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    await useAgentStore.getState().validateDraft();
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-ema",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 5,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(TARGET_PANE_1);

    const unsubCap = registerPaneCaptureProvider("pane-1", () => ({
      imageDataUrl: REAL_PNG_DATA_URL,
      width: 640,
      height: 360,
    }));
    updateAgentContextMock.mockRejectedValue(new Error("PUT context 500 failure"));
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: { from: 1700000000, to: 1700000600 },
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    previewAgentIndicatorMock.mockClear();
    expect(await useAgentStore.getState().runPreview(TARGET_PANE_1)).toBeNull();
    expect(previewAgentIndicatorMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().error).toContain("PUT context 500 failure");

    expect(await useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, scopeTarget)).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    expect(await useAgentStore.getState().capturePaneSnapshot("pane-1")).toBeNull();
    expect(uploadAgentCaptureMock).not.toHaveBeenCalled();
    unsubCap();
  });

  it("enforces replay cursor on rendered ChartPane overlays with exact coordinates, live closed-bar refresh, and AgentPanel drawing list", async () => {
    /**
     * Contract:
     * 1. ChartPane filters agentBoxes (asserting exact x1/x2/yTop/yBottom/yMid & mitigated/invalidated reset),
     *    markers, and oscillator LineSeries by replayCursorTime during active replay.
     * 2. ChartPane refreshes loadPaneIndicators on closed bar_update (and skips open bars for on_bar_close).
     * 3. AgentPanel hides future created_by='agent' drawings during active replay.
     * Defect caught: P1-03 frozen live indicators, P2-02/P2-04 future replay box/drawing leakage.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5004),
      makeBar(1700000600, 5008),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    const pastDrawing: DrawingRecord = {
      id: "agent-past",
      revision: 1,
      type: "hline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "agent",
      source_bar_refs: [1700000000],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
      style: {},
      metadata: { detected_at_time: 1700000000 },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const futureDrawing: DrawingRecord = {
      id: "agent-future",
      revision: 1,
      type: "hline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "agent",
      source_bar_refs: [1700000600],
      coordinates: { anchors: [{ role: "level", time: 1700000600, price: 5008 }] },
      style: {},
      metadata: { detected_at_time: 1700000600 },
      created_at_utc: 1700000600,
      updated_at_utc: 1700000600,
    };
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([pastDrawing, futureDrawing], 2, true, false));
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 3,
      replay_cursor_time: null,
      indicators: [],
    });

    useAgentStore.setState({
      isOpen: true,
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-rsi-fvg",
            name: "RSI+FVG",
            tier: "rule_spec",
            spec_digest: "dig-combo",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000600,
            outputs: {
              lines: [
                {
                  id: "rsi-14",
                  name: "RSI (14)",
                  kind: "rsi",
                  pane: "oscillator",
                  color: "#ab47bc",
                  points: [
                    { time: 1700000000, value: 40 },
                    { time: 1700000300, value: 55 },
                    { time: 1700000600, value: 78 },
                  ],
                },
              ],
              markers: [
                {
                  time: 1700000300,
                  detected_at_time: 1700000300,
                  direction: "bullish",
                  position: "belowBar",
                  shape: "arrowUp",
                  color: "#26a69a",
                  text: "Past Signal",
                },
                {
                  time: 1700000600,
                  detected_at_time: 1700000600,
                  direction: "bearish",
                  position: "aboveBar",
                  shape: "arrowDown",
                  color: "#ef5350",
                  text: "Future Signal",
                },
              ],
              boxes: [
                {
                  kind: "fvg",
                  direction: "bullish",
                  top: 5006,
                  bottom: 5002,
                  midpoint: 5004,
                  start_time: 1700000000,
                  end_time: 1700000600,
                  detected_at_time: 1700000300,
                  mitigated: true,
                  invalidated: true,
                },
              ],
            },
          },
        ],
      },
    });

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };
    const interactiveWs = createInteractiveFakeWsClient();

    render(
      <>
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={interactiveWs.client}
          coordinator={new PaneFetchCoordinator()}
        />
        <AgentPanel
          activeTarget={{ ...TARGET_PANE_1, playbackMode: "replay", replayCursorTime: 1700000300 }}
          activeDrawingScope={{ symbol: "MES", contractId: "CON.F.US.MES.H26", paneId: "pane-1" }}
          statusData={{ agent: { enabled: true, custom_code_enabled: false, sandbox_available: false } }}
        />
      </>,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Open bar_update must NOT refresh on_bar_close indicator; closed bar_update MUST
    fetchAgentIndicatorsMock.mockClear();
    act(() => {
      interactiveWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "5m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: {
          time: 1700000900,
          open: 5008,
          high: 5010,
          low: 5007,
          close: 5009,
          volume: 50,
          is_closed: false,
        },
      });
    });
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    act(() => {
      interactiveWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "5m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: {
          time: 1700000900,
          open: 5008,
          high: 5011,
          low: 5007,
          close: 5010,
          volume: 90,
          is_closed: true,
        },
      });
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);

    // Start replay at bar index 1 (cursorTime = 1700000300)
    act(() => {
      useReplayStore.getState().startReplayAtBar(
        {
          paneId: "pane-1",
          contractId: "CON.F.US.MES.H26",
          rootSymbol: "MES",
          timeframe: "5m",
          liveMode: false,
        },
        bars,
        1,
      );
    });

    // Exact projectedAgentBoxes coordinates & reset mitigated/invalidated flags
    const btPrimitive = attachPrimitiveMock.mock.calls[1]![0] as BacktestOverlayPrimitive;
    const snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(1);
    const projected = snap.projectedAgentBoxes[0]!;
    expect(projected.x1).toBe(100);
    expect(projected.x2).toBe(130);
    expect(projected.yTop).toBe(176);
    expect(projected.yBottom).toBe(192);
    expect(projected.yMid).toBe(184);
    expect(projected.box.mitigated).toBe(false);
    expect(projected.box.invalidated).toBe(false);

    // Oscillator line & markers filtered to <= 1700000300
    const lastLinePoints = lineSetData.mock.calls.at(-1)?.[0] as Array<{ time: number }>;
    expect(lastLinePoints.map((p) => p.time)).toEqual([1700000000, 1700000300]);
    const lastMarkers = setMarkersMock.mock.calls.at(-1)?.[0] as Array<{ text: string }>;
    expect(lastMarkers.map((m) => m.text)).toEqual(["Past Signal"]);

    // AgentPanel hides future agent drawing while showing past agent drawing
    expect(screen.getByText(/agent-past/)).toBeTruthy();
    expect(screen.queryByText(/agent-future/)).toBeNull();
  });

  it("enforces App PUT /api/agent/context -> GET /api/agent/indicators ordering on bootstrap", async () => {
    /**
     * Contract: When App authenticates with agent.enabled=true, it issues PUT /api/agent/context
     * before GET /api/agent/indicators so backend pane scope is established prior to indicator fetch.
     * Defect caught: P2-01 parallel scheduleContextSync + loadPaneIndicators race.
     */
    vi.useFakeTimers();
    const callOrder: string[] = [];
    fetchSessionMock.mockResolvedValue({ authenticated: true, csrf_token: "csrf-app" });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
      agent: { enabled: true, custom_code_enabled: false, sandbox_available: false },
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.H26" }, error_type: null, error: null },
        MNQ: { selected: { id: "CON.F.US.MNQ.H26" }, error_type: null, error: null },
        MYM: { selected: { id: "CON.F.US.MYM.H26" }, error_type: null, error: null },
        MGC: { selected: { id: "CON.F.US.MGC.H26" }, error_type: null, error: null },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000300,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [makeBar(1700000000, 5000)],
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 0, false, false));
    updateAgentContextMock.mockImplementation(async (payload) => {
      callOrder.push("PUT /api/agent/context");
      return {
        workspace_id: payload.workspace_id ?? "default",
        context_revision: 2,
        active_pane_id: payload.active_pane_id ?? "pane-1",
        active_pane: {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
        panes: (payload.panes ?? []).map((p) => ({
          pane_id: p.pane_id,
          root_symbol: p.root_symbol ?? "MES",
          contract_id: p.contract_id ?? null,
          timeframe: p.timeframe ?? "5m",
          live_mode: Boolean(p.live_mode),
          playback_mode: p.playback_mode ?? "live",
          visible_time_range: p.visible_time_range ?? null,
          replay_cursor_time: p.replay_cursor_time ?? null,
          selected_object_ids: p.selected_object_ids ?? [],
        })),
        updated_at_utc: 1700000300,
      };
    });
    fetchAgentIndicatorsMock.mockImplementation(async (params) => {
      callOrder.push(`GET /api/agent/indicators:${params?.pane_id ?? ""}`);
      return {
        workspace_id: "default",
        pane_id: params?.pane_id ?? "pane-1",
        context_revision: 2,
        replay_cursor_time: null,
        indicators: [],
      };
    });

    render(<App />);
    await act(async () => {
      for (let i = 0; i < 12; i += 1) {
        await Promise.resolve();
      }
    });

    expect(callOrder).toEqual([]);
    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      for (let i = 0; i < 6; i += 1) {
        await Promise.resolve();
      }
    });

    expect(callOrder[0]).toBe("PUT /api/agent/context");
    expect(new Set(callOrder.slice(1))).toEqual(
      new Set(["GET /api/agent/indicators:pane-1", "GET /api/agent/indicators:pane-2"]),
    );
  });

  it("verifies real client.ts Agent HTTP wrappers (method, URL, CSRF header, credentials, AbortSignal)", async () => {
    /**
     * Contract: Unmocked client.ts wrappers send exact HTTP methods, URLs, credentials='same-origin',
     * X-CSRF-Token on mutations, JSON bodies, and AbortSignal to fetch.
     * Defect caught: Broken URL paths, missing CSRF headers, or dropped AbortSignal in client.ts.
     */
    const actualClient = await vi.importActual<typeof import("../api/client")>("../api/client");
    const fetchCalls: Array<{ url: string; init: RequestInit | undefined }> = [];
    const fetchStub = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input.toString();
      fetchCalls.push({ url, init });
      if (url === "/api/auth/session") {
        return new Response(
          JSON.stringify({ authenticated: true, csrf_token: "csrf-token-xyz" }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });
    vi.stubGlobal("fetch", fetchStub);

    await actualClient.fetchSession();
    const ac = new AbortController();

    await actualClient.updateAgentContext(
      { workspace_id: "default", active_pane_id: "pane-1", panes: [] },
      ac.signal,
    );
    await actualClient.uploadAgentCapture(
      {
        workspace_id: "default",
        pane_id: "pane-1",
        image_data_url: REAL_PNG_DATA_URL,
        width: 640,
        height: 360,
      },
      ac.signal,
    );
    await actualClient.validateAgentIndicator(
      {
        tier: "rule_spec",
        rule_spec: AGENT_RULE_PRESETS.ema,
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
      },
      ac.signal,
    );
    await actualClient.previewAgentIndicator(
      {
        workspace_id: "default",
        pane_id: "pane-1",
        tier: "rule_spec",
        rule_spec: AGENT_RULE_PRESETS.ema,
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
      },
      ac.signal,
    );
    await actualClient.applyAgentIndicator(
      {
        workspace_id: "default",
        pane_id: "pane-1",
        tier: "rule_spec",
        rule_spec: AGENT_RULE_PRESETS.ema,
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
      },
      ac.signal,
    );
    await actualClient.removeAgentIndicator(
      "agent-ema-20",
      { workspace_id: "default", pane_id: "pane-1" },
      ac.signal,
    );

    const mutationCalls = fetchCalls.slice(1);
    expect(mutationCalls.map((c) => [c.url, c.init?.method])).toEqual([
      ["/api/agent/context", "PUT"],
      ["/api/agent/capture", "POST"],
      ["/api/agent/indicators/validate", "POST"],
      ["/api/agent/indicators/preview", "POST"],
      ["/api/agent/indicators/apply", "POST"],
      ["/api/agent/indicators/agent-ema-20?workspace_id=default&pane_id=pane-1", "DELETE"],
    ]);
    for (const call of mutationCalls) {
      expect(call.init?.credentials).toBe("same-origin");
      expect(call.init?.signal).toBe(ac.signal);
      expect((call.init?.headers as Record<string, string>)["X-CSRF-Token"]).toBe("csrf-token-xyz");
    }
    actualClient.clearCsrfToken();
  });

  it("guards applyCurrentIndicator and removeActiveIndicator against higher WS rev and scope switch races", async () => {
    /**
     * Contract:
     * 1. applyCurrentIndicator receiving context_revision < state.contextRevision preserves newer WS state
     *    and calls loadPaneIndicators rather than overwriting indicatorsByPane with stale apply response.
     * 2. Switching pane scope (MES -> MNQ) discards in-flight applyCurrentIndicator writes and marks
     *    pendingScopeChangePanes so stale MES applyWsIndicatorsUpdate frames cannot pollute MNQ.
     * 3. reset() aborts in-flight removeActiveIndicator requests via AbortSignal.
     * Defect caught: P1-01/P2-01 stale apply/WS indicator race across removal or scope switch; P1-03 un-aborted remove.
     */
    const activeInd: AgentActiveIndicator = {
      indicator_id: "agent-ema-20",
      name: "EMA (20)",
      tier: "rule_spec",
      spec_digest: "dig-ema",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      computed_replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    };

    updateAgentContextMock.mockResolvedValue({
      workspace_id: "default",
      context_revision: 3,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-ema",
      validation_token: "val-race-1",
      normalized_spec: AGENT_RULE_PRESETS.fvg,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();

    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-race-1",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 20,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(TARGET_PANE_1);

    // 1. Concurrent WS removal at rev 5 while applyCurrentIndicator finishes at rev 4
    let resolveApply!: (value: AgentApplyIndicatorResponse) => void;
    applyAgentIndicatorMock.mockImplementationOnce(
      () =>
        new Promise<AgentApplyIndicatorResponse>((resolve) => {
          resolveApply = resolve;
        }),
    );
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      indicators: [],
    });

    const applyPromise = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, null);
    await Promise.resolve();
    await Promise.resolve();

    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      indicators: [],
    });

    resolveApply({
      applied: true,
      mode: "live_indicator",
      indicator_id: activeInd.indicator_id,
      name: activeInd.name,
      tier: activeInd.tier,
      spec_digest: activeInd.spec_digest,
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 4,
      replay_cursor_time: null,
      outputs: activeInd.outputs,
    });
    const staleRes = await applyPromise;
    expect(staleRes).toBeNull();
    expect(useAgentStore.getState().contextRevision).toBe(5);
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toEqual([]);
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);

    // 2. Scope switch (MES -> MNQ) drops both in-flight applyCurrentIndicator and stale WS frames
    await useAgentStore.getState().runPreview(TARGET_PANE_1);
    let resolveApply2!: (value: AgentApplyIndicatorResponse) => void;
    applyAgentIndicatorMock.mockImplementationOnce(
      () =>
        new Promise<AgentApplyIndicatorResponse>((resolve) => {
          resolveApply2 = resolve;
        }),
    );
    const apply2Promise = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, null);
    await Promise.resolve();
    await Promise.resolve();

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MNQ",
          contract_id: "CON.F.US.MNQ.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    // Stale WS frame while MNQ context sync is still pending must be ignored
    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 9,
      indicators: [activeInd],
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();

    resolveApply2({
      applied: true,
      mode: "live_indicator",
      indicator_id: activeInd.indicator_id,
      name: activeInd.name,
      tier: activeInd.tier,
      spec_digest: activeInd.spec_digest,
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 10,
      replay_cursor_time: null,
      outputs: activeInd.outputs,
    });
    expect(await apply2Promise).toBeNull();
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();

    // 3. reset() aborts in-flight removeActiveIndicator signal
    let capturedRemoveSignal: AbortSignal | undefined;
    let resolveRemove!: (value: AgentRemoveIndicatorResponse) => void;
    removeAgentIndicatorMock.mockImplementationOnce(
      (_id: string, _params?: unknown, signal?: AbortSignal) => {
        capturedRemoveSignal = signal;
        return new Promise<AgentRemoveIndicatorResponse>((resolve) => {
          resolveRemove = resolve;
        });
      },
    );
    const removePromise = useAgentStore.getState().removeActiveIndicator("pane-1", "agent-ema-20");
    await Promise.resolve();
    expect(capturedRemoveSignal?.aborted).toBe(false);
    useAgentStore.getState().reset();
    expect(capturedRemoveSignal?.aborted).toBe(true);
    resolveRemove({
      workspace_id: "default",
      pane_id: "pane-1",
      indicator_id: "agent-ema-20",
      removed: true,
      context_revision: 11,
      indicators: [],
    });
    expect(await removePromise).toBe(false);
  });

  it("drains context sync B scheduled during in-flight PUT A, blocks A->B->A draft revert until re-Preview, and handles null canvas capture", async () => {
    /**
     * Contract:
     * 1. When scheduleContextSync(B) occurs while PUT(A) is in-flight, validateDraft waits until
     *    both PUT(A) and PUT(B) drain before calling validateAgentIndicator.
     * 2. Editing draft clears previewResult immediately, and reverting A -> B -> A keeps Apply
     *    disabled and applyCurrentIndicator blocked until re-Preview completes.
     * 3. capturePaneSnapshot returns null and sets an error when the canvas capture returns null.
     * Defect caught: P1-02 un-drained context race, P1-04 A->B->A stale preview reuse, silent null screenshot failure.
     */
    let resolvePutA!: (value: AgentWorkspaceSnapshot) => void;
    updateAgentContextMock.mockImplementationOnce(
      () =>
        new Promise<AgentWorkspaceSnapshot>((resolve) => {
          resolvePutA = resolve;
        }),
    );

    const makePaneCtx = (timeframe: "5m" | "15m") => ({
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    });
    const makeSnapReq = (timeframe: "5m" | "15m"): AgentContextUpdateRequest => ({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx(timeframe)],
    });
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-ema",
      validation_token: "val-1",
      normalized_spec: AGENT_RULE_PRESETS.ema,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();

    const putAPromise = useAgentStore.getState().syncContextNow(makeSnapReq("5m"));
    await Promise.resolve();

    const callSeq: string[] = [];
    // While PUT A is in flight, schedule B and immediately call runPreview
    useAgentStore.getState().scheduleContextSync(makeSnapReq("15m"));
    updateAgentContextMock.mockImplementationOnce(async () => {
      callSeq.push("PUT_B");
      return {
        workspace_id: "default",
        context_revision: 2,
        active_pane_id: "pane-1",
        active_pane: makePaneCtx("15m"),
        panes: [makePaneCtx("15m")],
        updated_at_utc: 1700000605,
      };
    });
    previewAgentIndicatorMock.mockImplementationOnce(async () => {
      callSeq.push("PREVIEW");
      return {
        preview_token: "prev-drain-1",
        spec_digest: "dig-ema",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [],
        drawing_candidates: [],
      };
    });

    const previewPromise = useAgentStore.getState().runPreview({ ...TARGET_PANE_1, timeframe: "15m" });
    await Promise.resolve();
    await Promise.resolve();
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
    expect(previewAgentIndicatorMock).not.toHaveBeenCalled();

    resolvePutA({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("5m"),
      panes: [makePaneCtx("5m")],
      updated_at_utc: 1700000600,
    });
    await putAPromise;
    await previewPromise;
    expect(updateAgentContextMock).toHaveBeenCalledTimes(2);
    expect(previewAgentIndicatorMock).toHaveBeenCalledTimes(1);
    expect(callSeq).toEqual(["PUT_B", "PREVIEW"]);

    // 2. Render AgentPanel and verify A -> B -> A revert does NOT resurrect Preview
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-aba-1",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "15m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    useAgentStore.setState({ isOpen: true });
    render(
      <AgentPanel
        activeTarget={{ ...TARGET_PANE_1, timeframe: "15m" }}
        activeDrawingScope={null}
        statusData={{ agent: { enabled: true, custom_code_enabled: true, sandbox_available: true } }}
      />,
    );

    const previewBtn = screen.getByRole("button", { name: "2. Preview" }) as HTMLButtonElement;
    const applyBtn = screen.getByRole("button", { name: "3. Apply Indicator" }) as HTMLButtonElement;
    await act(async () => {
      fireEvent.click(previewBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(applyBtn.disabled).toBe(false);
    expect(useAgentStore.getState().previewResult?.preview_token).toBe("prev-aba-1");

    const originalText = useAgentStore.getState().ruleSpecText;
    const editedText = originalText.replace('"min_gap_ticks": 1', '"min_gap_ticks": 3');
    expect(editedText).not.toBe(originalText);
    const specTextarea = screen.getByLabelText("RuleSpec JSON") as HTMLTextAreaElement;
    fireEvent.change(specTextarea, {
      target: { value: editedText },
    });
    expect(useAgentStore.getState().previewResult).toBeNull();
    expect(applyBtn.disabled).toBe(true);

    // Revert back to A -> Preview must stay cleared and Apply blocked
    fireEvent.change(specTextarea, { target: { value: originalText } });
    expect(useAgentStore.getState().previewResult).toBeNull();
    expect(applyBtn.disabled).toBe(true);
    expect(
      await useAgentStore.getState().applyCurrentIndicator({ ...TARGET_PANE_1, timeframe: "15m" }, null),
    ).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    // 3. capturePaneSnapshot falls back cleanly when capture provider returns null
    const unsubNullCap = registerPaneCaptureProvider("pane-1", () => null);
    const nullCapRes = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(nullCapRes).toBeNull();
    expect(uploadAgentCaptureMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().error).toMatch(/unavailable|not ready/i);
    unsubNullCap();
  });

  it("hides Tier 2 custom_code outputs computed without replay cutoff or beyond current replay cursor in store and ChartPane", async () => {
    /**
     * Contract:
     * 1. filterAgentOutputsByReplayCursor fails closed for Tier 2 custom_code during replay when
     *    computed_replay_cursor_time is null/non-finite or > replayCursorTime, or outputs exceed replayCursorTime.
     * 2. ChartPane renders live custom_code line/markers when playback_mode="live", clears them when
     *    switching to replay at T1 if computed_replay_cursor_time is null or T2 > T1, and restores once T1 matches.
     * Defect caught: P2-02 Tier 2 custom_code look-ahead leakage from live bars[-1] into historical replay.
     */
    const customOutputs = {
      lines: [
        {
          id: "custom-sma",
          name: "Custom SMA",
          kind: "custom",
          pane: "main" as const,
          color: "#38bdf8",
          points: [
            { time: 1700000000, value: 5000 },
            { time: 1700000300, value: 5004 },
            { time: 1700000600, value: 5008 },
          ],
        },
      ],
      markers: [
        {
          time: 1700000000,
          direction: "bullish" as const,
          position: "belowBar" as const,
          shape: "arrowUp" as const,
          color: "#22c55e",
          text: "Signal",
          detected_at_time: 1700000600,
        },
      ],
      boxes: [],
    };

    // Fail-closed in pure helper
    expect(
      filterAgentOutputsByReplayCursor(customOutputs, 1700000300, {
        tier: "custom_code",
        computedReplayCursorTime: null,
        evaluatedMaxTime: 1700000600,
      }),
    ).toEqual({ lines: [], markers: [], boxes: [] });
    expect(
      filterAgentOutputsByReplayCursor(customOutputs, 1700000300, {
        tier: "custom_code",
        computedReplayCursorTime: 1700000600,
        evaluatedMaxTime: 1700000600,
      }),
    ).toEqual({ lines: [], markers: [], boxes: [] });

    const safeAt300 = filterAgentOutputsByReplayCursor(
      {
        lines: [
          {
            ...customOutputs.lines[0]!,
            points: customOutputs.lines[0]!.points.slice(0, 2),
          },
        ],
        markers: [],
        boxes: [],
      },
      1700000300,
      {
        tier: "custom_code",
        computedReplayCursorTime: 1700000300,
        evaluatedMaxTime: 1700000300,
      },
    );
    expect(safeAt300.lines[0]?.points).toEqual([
      { time: 1700000000, value: 5000 },
      { time: 1700000300, value: 5004 },
    ]);

    // ChartPane verification
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5004),
      makeBar(1700000600, 5008),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const liveCustomInd: AgentActiveIndicator = {
      indicator_id: "custom-lookahead",
      name: "Custom Lookahead",
      tier: "custom_code",
      spec_digest: "dig-custom",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      computed_replay_cursor_time: null,
      outputs: customOutputs,
    };

    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [liveCustomInd] },
    });

    const interactiveWs = createInteractiveFakeWsClient();
    const livePane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={livePane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={interactiveWs.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(lineSetData).toHaveBeenLastCalledWith([
      { time: 1700000000, value: 5000 },
      { time: 1700000300, value: 5004 },
      { time: 1700000600, value: 5008 },
    ]);

    // Enter replay at T1=1700000300 while custom indicator still only has live output (computed_replay_cursor_time: null)
    lineSetData.mockClear();
    setMarkersMock.mockClear();
    act(() => {
      useReplayStore.getState().startReplayAtBar(
        {
          paneId: "pane-1",
          contractId: "CON.F.US.MES.H26",
          rootSymbol: "MES",
          timeframe: "5m",
          liveMode: false,
        },
        bars,
        1,
      );
    });

    await act(async () => {
      await Promise.resolve();
    });
    expect(lineSetData).not.toHaveBeenCalledWith(
      expect.arrayContaining([{ time: 1700000300, value: 5004 }]),
    );

    // Once backend refreshes with computed_replay_cursor_time = 1700000300, safe points render
    act(() => {
      useAgentStore.setState({
        indicatorsByPane: {
          "pane-1": [
            {
              ...liveCustomInd,
              computed_replay_cursor_time: 1700000300,
              outputs: {
                lines: [
                  {
                    ...customOutputs.lines[0]!,
                    points: customOutputs.lines[0]!.points.slice(0, 2),
                  },
                ],
                markers: [],
                boxes: [],
              },
            },
          ],
        },
      });
    });
    await act(async () => {
      await Promise.resolve();
    });
    expect(lineSetData).toHaveBeenLastCalledWith([
      { time: 1700000000, value: 5000 },
      { time: 1700000300, value: 5004 },
    ]);
  });

  it("tracks Tier 2 custom_code provenance end-to-end without setState bypass across live/replay loadPaneIndicators", async () => {
    /**
     * Contract:
     * 1. Applying custom_code in live mode stores null provenance; when entering replay and calling
     *    loadPaneIndicators (server omits computed_replay_cursor_time while returning query replay_cursor_time),
     *    the normalized indicator preserves computed_replay_cursor_time === null and fails closed (0 points).
     * 2. Applying custom_code in replay at T1=1700000300 stores provenance 1700000300; loadPaneIndicators
     *    preserves computed_replay_cursor_time === 1700000300 (visible at 1700000300, hidden on rewind to 1700000000).
     * Defect caught: P1-01/P2-01 inferring custom_code provenance from GET replay_cursor_time.
     */
    const liveCustomTarget: AgentTargetPaneInfo = {
      ...TARGET_PANE_1,
      playbackMode: "live",
      replayCursorTime: null,
    };
    const replayCustomTarget: AgentTargetPaneInfo = {
      ...TARGET_PANE_1,
      playbackMode: "replay",
      replayCursorTime: 1700000300,
    };
    const makePaneCtx = (playbackMode: "live" | "replay", cursor: number | null) => ({
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: playbackMode,
      visible_time_range: null,
      replay_cursor_time: cursor,
      selected_object_ids: [] as string[],
    });

    updateAgentContextMock.mockResolvedValue({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("live", null),
      panes: [makePaneCtx("live", null)],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("live", null)],
    });

    useAgentStore.getState().setTier("custom_code");
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "custom_code",
      spec_digest: "dig-custom-prov",
      validation_token: "val-prov",
      normalized_spec: null,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();

    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-live-custom",
      spec_digest: "dig-custom-prov",
      tier: "custom_code",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(liveCustomTarget);

    const leakedLine = {
      id: "custom-sma",
      name: "Custom SMA",
      kind: "custom",
      pane: "main" as const,
      color: "#38bdf8",
      points: [{ time: 1700000000, value: 9999 }],
    };
    applyAgentIndicatorMock.mockResolvedValueOnce({
      applied: true,
      mode: "live_indicator",
      indicator_id: "custom-prov-ind",
      name: "Custom Indicator",
      tier: "custom_code",
      spec_digest: "dig-custom-prov",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 2,
      replay_cursor_time: null,
      outputs: { lines: [leakedLine], markers: [], boxes: [] },
    });
    await useAgentStore.getState().applyCurrentIndicator(liveCustomTarget, null);

    // Enter replay and refresh via loadPaneIndicators (server omits computed_replay_cursor_time)
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 3,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("replay", 1700000300),
      panes: [makePaneCtx("replay", 1700000300)],
      updated_at_utc: 1700000605,
    });
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 4,
      replay_cursor_time: 1700000300,
      indicators: [
        {
          indicator_id: "custom-prov-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-custom-prov",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000600,
          outputs: { lines: [leakedLine], markers: [], boxes: [] },
        },
      ],
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("replay", 1700000300)],
    });
    await Promise.resolve();
    const afterLiveToReplay = await useAgentStore.getState().loadPaneIndicators("pane-1");
    expect(afterLiveToReplay).toHaveLength(1);
    const liveInd = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(liveInd.computed_replay_cursor_time).toBeNull();
    expect(
      filterAgentOutputsByReplayCursor(liveInd.outputs, 1700000300, {
        tier: liveInd.tier,
        computedReplayCursorTime: liveInd.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(liveInd.outputs),
      }).lines,
    ).toEqual([]);

    // 2. Now validate -> preview -> apply IN replay at 1700000300
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-replay-custom",
      spec_digest: "dig-custom-prov",
      tier: "custom_code",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: 1700000300,
      lines: [leakedLine],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(replayCustomTarget);
    applyAgentIndicatorMock.mockResolvedValueOnce({
      applied: true,
      mode: "live_indicator",
      indicator_id: "custom-prov-ind",
      name: "Custom Indicator",
      tier: "custom_code",
      spec_digest: "dig-custom-prov",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: 1700000300,
      outputs: { lines: [leakedLine], markers: [], boxes: [] },
    });
    await useAgentStore.getState().applyCurrentIndicator(replayCustomTarget, null);

    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      replay_cursor_time: 1700000300,
      indicators: [
        {
          indicator_id: "custom-prov-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-custom-prov",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000610,
          outputs: { lines: [leakedLine], markers: [], boxes: [] },
        },
      ],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1");
    const replayInd = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(replayInd.computed_replay_cursor_time).toBe(1700000300);

    // Visible at 1700000300
    expect(
      filterAgentOutputsByReplayCursor(replayInd.outputs, 1700000300, {
        tier: replayInd.tier,
        computedReplayCursorTime: replayInd.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(replayInd.outputs),
      }).lines[0]?.points,
    ).toEqual([{ time: 1700000000, value: 9999 }]);

    // Rewind to 1700000000 (< computed_replay_cursor_time 1700000300) -> hidden fail-closed
    expect(
      filterAgentOutputsByReplayCursor(replayInd.outputs, 1700000000, {
        tier: replayInd.tier,
        computedReplayCursorTime: replayInd.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(replayInd.outputs),
      }).lines,
    ).toEqual([]);
  });

  it("resets previewing and applying immediately when scope switch aborts in-flight calls and recovers without reset()", async () => {
    /**
     * Contract:
     * 1. Switching pane scope (MES -> MNQ) synchronously aborts in-flight runPreview and clears previewing=false.
     * 2. Switching pane scope (MNQ -> MES) synchronously aborts in-flight applyCurrentIndicator and clears applying=false.
     * 3. Subsequent validateDraft -> runPreview -> applyCurrentIndicator succeeds cleanly without calling reset().
     * Defect caught: P1-02 stuck previewing/applying busy flags after scope-switch AbortSignal cancellation.
     */
    const makePaneCtx = (sym: RootSymbol) => ({
      pane_id: "pane-1",
      root_symbol: sym,
      contract_id: `CON.F.US.${sym}.H26`,
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    });
    const makeTarget = (sym: RootSymbol): AgentTargetPaneInfo => ({
      paneId: "pane-1",
      rootSymbol: sym,
      contractId: `CON.F.US.${sym}.H26`,
      timeframe: "5m",
      liveMode: false,
      playbackMode: "live",
      replayCursorTime: null,
    });

    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MES"),
      panes: [makePaneCtx("MES")],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });

    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-ema",
      validation_token: "val-1",
      normalized_spec: AGENT_RULE_PRESETS.ema,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();

    // 1. Scope switch aborts in-flight runPreview and clears previewing=false
    let previewSignal: AbortSignal | undefined;
    let resolvePreview1!: (v: AgentPreviewIndicatorResponse) => void;
    previewAgentIndicatorMock.mockImplementationOnce((_payload, signal) => {
      previewSignal = signal;
      return new Promise<AgentPreviewIndicatorResponse>((resolve) => {
        resolvePreview1 = resolve;
      });
    });
    const preview1Promise = useAgentStore.getState().runPreview(makeTarget("MES"));
    await Promise.resolve();
    expect(useAgentStore.getState().previewing).toBe(true);
    expect(previewSignal?.aborted).toBe(false);

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MNQ")],
    });
    expect(previewSignal?.aborted).toBe(true);
    expect(useAgentStore.getState().previewing).toBe(false);
    resolvePreview1({
      preview_token: "prev-aborted",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    expect(await preview1Promise).toBeNull();
    expect(useAgentStore.getState().previewing).toBe(false);

    // 2. Complete MNQ sync, preview on MNQ, then abort in-flight applyCurrentIndicator via MNQ -> MES switch
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MNQ"),
      panes: [makePaneCtx("MNQ")],
      updated_at_utc: 1700000605,
    });
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-mnq-1",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MNQ",
      contract_id: "CON.F.US.MNQ.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(makeTarget("MNQ"));

    let applySignal: AbortSignal | undefined;
    let resolveApply1!: (v: AgentApplyIndicatorResponse) => void;
    applyAgentIndicatorMock.mockImplementationOnce((_payload, signal) => {
      applySignal = signal;
      return new Promise<AgentApplyIndicatorResponse>((resolve) => {
        resolveApply1 = resolve;
      });
    });
    const apply1Promise = useAgentStore.getState().applyCurrentIndicator(makeTarget("MNQ"), null);
    await Promise.resolve();
    expect(useAgentStore.getState().applying).toBe(true);
    expect(applySignal?.aborted).toBe(false);

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });
    expect(applySignal?.aborted).toBe(true);
    expect(useAgentStore.getState().applying).toBe(false);
    resolveApply1({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-fvg",
      name: "FVG",
      tier: "rule_spec",
      spec_digest: "dig-ema",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 3,
      replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    });
    expect(await apply1Promise).toBeNull();
    expect(useAgentStore.getState().applying).toBe(false);

    // 3. Subsequent full flow on MES succeeds WITHOUT calling reset()
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 4,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MES"),
      panes: [makePaneCtx("MES")],
      updated_at_utc: 1700000610,
    });
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-mes-recovered",
      spec_digest: "dig-ema",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    applyAgentIndicatorMock.mockResolvedValueOnce({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-fvg",
      name: "FVG",
      tier: "rule_spec",
      spec_digest: "dig-ema",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    });

    await useAgentStore.getState().validateDraft();
    const recoveredPreview = await useAgentStore.getState().runPreview(makeTarget("MES"));
    expect(recoveredPreview?.preview_token).toBe("prev-mes-recovered");
    const recoveredApply = await useAgentStore.getState().applyCurrentIndicator(makeTarget("MES"), null);
    expect(recoveredApply).toMatchObject({ applied: true, context_revision: 5 });
  });

  it("enables Preview and Apply in rendered AgentPanel for Tier 2 custom_code with customName changed to My Custom SMA", async () => {
    /**
     * Contract:
     * Selecting Tier 2 Custom Python, changing Custom Indicator Name to "My Custom SMA", and clicking
     * 1. Validate -> 2. Preview enables 2. Preview -> 3. Apply Indicator because AgentPanel includes
     * customName in computeAgentDraftFingerprint.
     * Defect caught: P1-03 AgentPanel missing customName in fingerprint permanently disabling Preview/Apply.
     */
    useAgentStore.setState({ isOpen: true });
    validateAgentIndicatorMock.mockResolvedValueOnce({
      valid: true,
      tier: "custom_code",
      spec_digest: "dig-my-custom-sma",
      validation_token: "val-custom",
      normalized_spec: null,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-my-custom-sma",
      spec_digest: "dig-my-custom-sma",
      tier: "custom_code",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    applyAgentIndicatorMock.mockResolvedValueOnce({
      applied: true,
      mode: "live_indicator",
      indicator_id: "my-custom-sma",
      name: "My Custom SMA",
      tier: "custom_code",
      spec_digest: "dig-my-custom-sma",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 2,
      replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    });

    render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={null}
        statusData={{ agent: { enabled: true, custom_code_enabled: true, sandbox_available: true } }}
      />,
    );

    fireEvent.click(screen.getByRole("tab", { name: "Tier 2: Custom Python" }));
    const nameInput = screen.getByLabelText("Custom Indicator Name") as HTMLInputElement;
    fireEvent.change(nameInput, { target: { value: "My Custom SMA" } });

    const validateBtn = screen.getByRole("button", { name: "1. Validate" }) as HTMLButtonElement;
    const previewBtn = screen.getByRole("button", { name: "2. Preview" }) as HTMLButtonElement;
    const applyBtn = screen.getByRole("button", { name: "3. Apply Indicator" }) as HTMLButtonElement;

    expect(previewBtn.disabled).toBe(true);
    expect(applyBtn.disabled).toBe(true);

    await act(async () => {
      fireEvent.click(validateBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(previewBtn.disabled).toBe(false);
    expect(applyBtn.disabled).toBe(true);

    await act(async () => {
      fireEvent.click(previewBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(applyBtn.disabled).toBe(false);

    await act(async () => {
      fireEvent.click(applyBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(applyAgentIndicatorMock).toHaveBeenCalledWith(
      expect.objectContaining({
        tier: "custom_code",
        name: "My Custom SMA",
      }),
      expect.any(AbortSignal),
    );
  });

  it("flushes pending debounced PUT context before undoAgentScope/redoAgentScope and aborts cleanly on mid-flight scope switch", async () => {
    /**
     * Contract:
     * 1. When pane contract switches MES -> MNQ while context sync PUT is pending on debounce,
     *    undoAgentScope flushes PUT /api/agent/context (MNQ) before calling POST /api/agent/objects/undo,
     *    and redoAgentScope flushes pending context PUT before calling POST /api/agent/objects/redo.
     * 2. Mid-flight scope switch during undoAgentObjects aborts the request and resets undoingObjects=false.
     * Defect caught: P2-02 undo/redo racing ahead of debounced contract context switch or leaving undoingObjects stuck.
     */
    vi.useFakeTimers();
    const callOrder: string[] = [];
    const makePaneCtx = (sym: RootSymbol) => ({
      pane_id: "pane-1",
      root_symbol: sym,
      contract_id: `CON.F.US.${sym}.H26`,
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    });

    updateAgentContextMock.mockImplementation(async (payload) => {
      const sym = payload.panes?.[0]?.root_symbol ?? "MES";
      callOrder.push(`PUT:${sym}`);
      return {
        workspace_id: "default",
        context_revision: callOrder.length,
        active_pane_id: "pane-1",
        active_pane: makePaneCtx(sym),
        panes: [makePaneCtx(sym)],
        updated_at_utc: 1700000600,
      };
    });

    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });
    callOrder.length = 0;

    const mnqScope = { symbol: "MNQ" as const, contractId: "CON.F.US.MNQ.H26", paneId: "pane-1" };
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 2, true, true));
    undoAgentObjectsMock.mockImplementationOnce(async () => {
      callOrder.push("POST:undo");
      return Object.assign(makeScopeResponse([], 3, false, true), {
        deduplicated: false,
        affected_ids: ["agent-1"],
      });
    });

    // Switch MES -> MNQ on debounce, then call undoAgentScope immediately
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MNQ")],
    });
    const undoOk = await useAgentStore.getState().undoAgentScope("pane-1", mnqScope);
    expect(undoOk).toBe(true);
    expect(callOrder).toEqual(["PUT:MNQ", "POST:undo"]);

    // Repeat pending debounce flush check for redoAgentScope (MNQ -> MES)
    callOrder.length = 0;
    const mesScope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    redoAgentObjectsMock.mockImplementationOnce(async () => {
      callOrder.push("POST:redo");
      return Object.assign(makeScopeResponse([], 4, true, false), {
        deduplicated: false,
        affected_ids: ["agent-1"],
      });
    });
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });
    const redoOk = await useAgentStore.getState().redoAgentScope("pane-1", mesScope);
    expect(redoOk).toBe(true);
    expect(callOrder).toEqual(["PUT:MES", "POST:redo"]);

    // Mid-flight scope switch aborts in-flight undoAgentObjects and resets undoingObjects=false
    let undoSignal: AbortSignal | undefined;
    let resolveInFlightUndo!: (v: DrawingCommandResponse) => void;
    undoAgentObjectsMock.mockImplementationOnce((_payload, signal) => {
      undoSignal = signal;
      return new Promise<DrawingCommandResponse>((resolve) => {
        resolveInFlightUndo = resolve;
      });
    });
    const inFlightUndoPromise = useAgentStore.getState().undoAgentScope("pane-1", mesScope);
    await Promise.resolve();
    await Promise.resolve();
    expect(useAgentStore.getState().undoingObjects).toBe(true);
    expect(undoSignal?.aborted).toBe(false);

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MNQ")],
    });
    expect(undoSignal?.aborted).toBe(true);
    expect(useAgentStore.getState().undoingObjects).toBe(false);
    resolveInFlightUndo(
      Object.assign(makeScopeResponse([], 5, false, true), {
        deduplicated: false,
        affected_ids: ["agent-1"],
      }),
    );
    expect(await inFlightUndoPromise).toBe(false);
    expect(useAgentStore.getState().undoingObjects).toBe(false);
  });

  it("records res.replay_cursor_time from Apply(T2) rather than Preview(T1) so rewinding to T1 hides T2 custom_code outputs", async () => {
    /**
     * Contract:
     * Validate -> Preview(T1=1700000300) -> advance cursor to T2=1700000600 -> Apply(T2) returning
     * replay_cursor_time: 1700000600 records computed_replay_cursor_time === 1700000600 (not T1=1700000300),
     * so rewinding back to T1=1700000300 causes filterAgentOutputsByReplayCursor to hide all points (0 points).
     * Defect caught: P1-01/P2-01 using preview.replay_cursor_time instead of res.replay_cursor_time.
     */
    const targetT1: AgentTargetPaneInfo = {
      ...TARGET_PANE_1,
      playbackMode: "replay",
      replayCursorTime: 1700000300,
    };
    const targetT2: AgentTargetPaneInfo = {
      ...TARGET_PANE_1,
      playbackMode: "replay",
      replayCursorTime: 1700000600,
    };

    useAgentStore.getState().setTier("custom_code");
    validateAgentIndicatorMock.mockResolvedValueOnce({
      valid: true,
      tier: "custom_code",
      spec_digest: "dig-t2",
      validation_token: "val-t2",
      normalized_spec: null,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();

    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "prev-t1",
      spec_digest: "dig-t2",
      tier: "custom_code",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: 1700000300,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(targetT1);

    const t2Outputs = {
      lines: [
        {
          id: "custom-sma",
          name: "Custom SMA",
          kind: "custom",
          pane: "main" as const,
          color: "#38bdf8",
          points: [{ time: 1700000000, value: 5005 }],
        },
      ],
      markers: [],
      boxes: [],
    };
    applyAgentIndicatorMock.mockResolvedValueOnce({
      applied: true,
      mode: "live_indicator",
      indicator_id: "custom-t2-ind",
      name: "Custom Indicator",
      tier: "custom_code",
      spec_digest: "dig-t2",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 4,
      replay_cursor_time: 1700000600,
      outputs: t2Outputs,
    });
    await useAgentStore.getState().applyCurrentIndicator(targetT2, null);

    const applied = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(applied.computed_replay_cursor_time).toBe(1700000600);
    expect(
      filterAgentOutputsByReplayCursor(applied.outputs, 1700000300, {
        tier: applied.tier,
        computedReplayCursorTime: applied.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(applied.outputs),
      }).lines,
    ).toEqual([]);
  });

  it("aborts one_off_draw applyCurrentIndicator if draft is edited or preview cleared while loadScope is pending", async () => {
    /**
     * Contract:
     * When one_off_draw applyCurrentIndicator awaits useDrawingStore.loadScope(scope), editing the draft
     * (setRuleSpecText) or calling clearPreview() before loadScope settles prevents applyAgentIndicator from
     * running (0 calls) and leaves applying === false.
     * Defect caught: P1-03 stale fingerprint/preview bypass across await loadScope.
     */
    const drawingScope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    useAgentStore.getState().selectPreset("price_threshold");
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-pt",
      validation_token: "val-pt",
      normalized_spec: AGENT_RULE_PRESETS.price_threshold,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-pt-1",
      spec_digest: "dig-pt",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });

    // Case 1: edit RuleSpec while loadScope is pending
    await useAgentStore.getState().validateDraft();
    await useAgentStore.getState().runPreview(TARGET_PANE_1);
    const deferredScope1 = createDeferred<DrawingScopeResponse>();
    fetchDrawingsMock.mockReturnValueOnce(deferredScope1.promise);

    const applyPromise1 = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, drawingScope);
    await Promise.resolve();
    const origSpec = useAgentStore.getState().ruleSpecText;
    useAgentStore.getState().setRuleSpecText(origSpec.replace("5000", "5010"));
    deferredScope1.resolve(makeScopeResponse([], 2, false, false));

    expect(await applyPromise1).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().applying).toBe(false);

    // Case 2: clearPreview() while loadScope is pending
    useDrawingStore.getState().reset();
    await useAgentStore.getState().validateDraft();
    await useAgentStore.getState().runPreview(TARGET_PANE_1);
    const deferredScope2 = createDeferred<DrawingScopeResponse>();
    fetchDrawingsMock.mockReturnValueOnce(deferredScope2.promise);

    const applyPromise2 = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, drawingScope);
    await Promise.resolve();
    useAgentStore.getState().clearPreview();
    deferredScope2.resolve(makeScopeResponse([], 3, false, false));

    expect(await applyPromise2).toBeNull();
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().applying).toBe(false);
  });

  it("invalidates customIndicatorProvenance fail-closed when HTTP or WS replaces custom_code indicator metadata or outputs", async () => {
    /**
     * Contract:
     * When HTTP (loadPaneIndicators) or WS (applyWsIndicatorsUpdate) delivers the same custom_code
     * indicator_id without computed_replay_cursor_time after changing spec_digest, applied_at_utc,
     * or outputs (e.g. value: 999), customIndicatorProvenance invalidates fail-closed to null so
     * filterAgentOutputsByReplayCursor hides all points (0 points) in replay.
     * Defect caught: P2-02 unkeyed provenance leakage across indicator overwrite/mutation.
     */
    const replayTarget: AgentTargetPaneInfo = {
      ...TARGET_PANE_1,
      playbackMode: "replay",
      replayCursorTime: 1700000300,
    };
    const safeOutputs = {
      lines: [
        {
          id: "custom-sma",
          name: "Custom SMA",
          kind: "custom",
          pane: "main" as const,
          color: "#38bdf8",
          points: [{ time: 1700000000, value: 5000 }],
        },
      ],
      markers: [],
      boxes: [],
    };
    const mutatedOutputs = {
      lines: [
        {
          id: "custom-sma",
          name: "Custom SMA",
          kind: "custom",
          pane: "main" as const,
          color: "#38bdf8",
          points: [{ time: 1700000000, value: 999 }],
        },
      ],
      markers: [],
      boxes: [],
    };

    const setupReplayCustom = async (rev: number) => {
      useAgentStore.getState().setTier("custom_code");
      validateAgentIndicatorMock.mockResolvedValueOnce({
        valid: true,
        tier: "custom_code",
        spec_digest: "dig-orig",
        validation_token: `val-${rev}`,
        normalized_spec: null,
        warnings: [],
        errors: [],
        custom_code_enabled: true,
        sandbox_available: true,
      });
      await useAgentStore.getState().validateDraft();
      previewAgentIndicatorMock.mockResolvedValueOnce({
        preview_token: `prev-${rev}`,
        spec_digest: "dig-orig",
        tier: "custom_code",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        bar_count: 10,
        replay_cursor_time: 1700000300,
        lines: safeOutputs.lines,
        markers: [],
        boxes: [],
        drawing_candidates: [],
      });
      await useAgentStore.getState().runPreview(replayTarget);
      applyAgentIndicatorMock.mockResolvedValueOnce({
        applied: true,
        mode: "live_indicator",
        indicator_id: "custom-replace-ind",
        name: "Custom Indicator",
        tier: "custom_code",
        spec_digest: "dig-orig",
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: rev,
        replay_cursor_time: 1700000300,
        outputs: safeOutputs,
      });
      await useAgentStore.getState().applyCurrentIndicator(replayTarget, null);
    };

    // 1. HTTP replacement with new spec_digest
    await setupReplayCustom(2);
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 3,
      replay_cursor_time: 1700000300,
      indicators: [
        {
          indicator_id: "custom-replace-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-new",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000700,
          outputs: safeOutputs,
        },
      ],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1");
    let ind = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(ind.computed_replay_cursor_time).toBeNull();
    expect(
      filterAgentOutputsByReplayCursor(ind.outputs, 1700000300, {
        tier: ind.tier,
        computedReplayCursorTime: ind.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(ind.outputs),
      }).lines,
    ).toEqual([]);

    // 2. HTTP replacement with new applied_at_utc after initial serverAppliedAtUtc capture
    await setupReplayCustom(4);
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: 1700000300,
      indicators: [
        {
          indicator_id: "custom-replace-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-orig",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000701,
          outputs: safeOutputs,
        },
      ],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1");
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.computed_replay_cursor_time).toBe(
      1700000300,
    );
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      replay_cursor_time: 1700000300,
      indicators: [
        {
          indicator_id: "custom-replace-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-orig",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000999,
          outputs: safeOutputs,
        },
      ],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1");
    ind = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(ind.computed_replay_cursor_time).toBeNull();
    expect(
      filterAgentOutputsByReplayCursor(ind.outputs, 1700000300, {
        tier: ind.tier,
        computedReplayCursorTime: ind.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(ind.outputs),
      }).lines,
    ).toEqual([]);

    // 3. WS replacement with altered outputs (value: 999)
    await setupReplayCustom(7);
    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 8,
      indicators: [
        {
          indicator_id: "custom-replace-ind",
          name: "Custom Indicator",
          tier: "custom_code",
          spec_digest: "dig-orig",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700000705,
          outputs: mutatedOutputs,
        },
      ],
    });
    ind = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(ind.computed_replay_cursor_time).toBeNull();
    expect(
      filterAgentOutputsByReplayCursor(ind.outputs, 1700000300, {
        tier: ind.tier,
        computedReplayCursorTime: ind.computed_replay_cursor_time,
        evaluatedMaxTime: getAgentOutputsMaxTime(ind.outputs),
      }).lines,
    ).toEqual([]);
  });

  it("blocks capturePaneSnapshot when remote WS sets replay while local canvas stays live", async () => {
    /**
     * Contract:
     * When remote WS agent_context_update marks pane-1 in replay (1700000300) while local
     * canvas/pane remains live (visibleTimeRange.to=1700000900), capturePaneSnapshot fails closed,
     * returns null, and makes 0 calls to uploadAgentCapture.
     * Defect caught: P1-01 uploading live future bars under remote replay labels.
     */
    const livePane = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: livePane,
      panes: [livePane],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [livePane],
    });

    // Remote Tab B WS pushes replay cursor 1700000300 while local ChartPane still renders live bars up to 1700000900
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: {
        ...livePane,
        playback_mode: "replay",
        replay_cursor_time: 1700000300,
      },
      panes: [
        {
          ...livePane,
          playback_mode: "replay",
          replay_cursor_time: 1700000300,
        },
      ],
      updated_at_utc: 1700000610,
    });

    const unsub = registerPaneCaptureProvider("pane-1", () => ({
      imageDataUrl:
        "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
      width: 640,
      height: 360,
      visibleTimeRange: { from: 1700000000, to: 1700000900 },
      renderedPlaybackMode: "live",
      renderedReplayCursorTime: null,
      maxRenderedBarTime: 1700000900,
      renderedScopeKey: "MES|CON.F.US.MES.H26|5m|0",
    }));

    const captureRes = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(captureRes).toBeNull();
    expect(uploadAgentCaptureMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().error).toMatch(/out of sync/i);
    expect(useAgentStore.getState().capturing).toBe(false);
    unsub();
  });

  it("fails closed on 401 and 403 in drainContextSyncQueue without dispatching queued PUT B", async () => {
    /**
     * Contract:
     * When PUT A fails with ApiError(401) or ApiError(403) while PUT B is queued in
     * pendingContextRequest, authErrorHandler fires once immediately and PUT B is never sent.
     * Defect caught: P1-02/P2-02 draining queued PUT B after session expiry (401/403).
     */
    const makeReq = (tf: "5m" | "15m"): AgentContextUpdateRequest => ({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: tf,
          live_mode: false,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
    });

    for (const status of [401, 403] as const) {
      useAgentStore.getState().reset();
      updateAgentContextMock.mockReset();
      validateAgentIndicatorMock.mockReset();
      previewAgentIndicatorMock.mockReset();
      const authHandler = vi.fn(() => {
        useAgentStore.getState().reset();
      });
      useAgentStore.getState().setAuthErrorHandler(authHandler);
      const preResetEpoch = useAgentStore.getState().sessionEpoch;

      const deferredPutA = createDeferred<AgentWorkspaceSnapshot>();
      updateAgentContextMock.mockReturnValueOnce(deferredPutA.promise);

      const putAPromise = useAgentStore.getState().syncContextNow(makeReq("5m"));
      await Promise.resolve();
      useAgentStore.getState().scheduleContextSync(makeReq("15m"));

      deferredPutA.reject(new ApiError(status, status === 401 ? "unauthorized" : "forbidden"));
      const snap = await putAPromise;
      expect(snap).toBeNull();
      expect(authHandler).toHaveBeenCalledTimes(1);
      expect(authHandler).toHaveBeenCalledWith(status, expect.any(String));
      expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
      expect(useAgentStore.getState().syncingContext).toBe(false);
      expect(useAgentStore.getState().sessionEpoch).toBe(preResetEpoch + 1);

      // Re-login in the new sessionEpoch: validateDraft -> runPreview must NOT be blocked by stale lastContextSyncFailed
      validateAgentIndicatorMock.mockResolvedValueOnce({
        valid: true,
        tier: "rule_spec",
        spec_digest: "dig-relogin",
        validation_token: "val-relogin",
        normalized_spec: AGENT_RULE_PRESETS.fvg,
        warnings: [],
        errors: [],
        custom_code_enabled: true,
        sandbox_available: true,
      });
      previewAgentIndicatorMock.mockResolvedValueOnce({
        preview_token: "prev-relogin",
        spec_digest: "dig-relogin",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [],
        drawing_candidates: [],
      });
      const val = await useAgentStore.getState().validateDraft();
      expect(val?.valid).toBe(true);
      const prev = await useAgentStore.getState().runPreview(TARGET_PANE_1);
      expect(prev?.preview_token).toBe("prev-relogin");
    }
  });

  it("preserves newer preview-2 when in-flight Apply A resolves after draft edit A->B and re-Preview", async () => {
    /**
     * Contract:
     * Starting Apply A (for preview-1), editing draft A -> B while Apply A is in flight, and
     * completing validateDraft + runPreview (preview-2) keeps state.previewResult equal to preview-2
     * when Apply A later resolves (instead of wiping preview-2 to null).
     * Defect caught: P1-03 unconditional previewResult: null in Apply A wiping newer preview-2.
     */
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-aba",
      validation_token: "val-aba",
      normalized_spec: AGENT_RULE_PRESETS.fvg,
      warnings: [],
      errors: [],
      custom_code_enabled: true,
      sandbox_available: true,
    });
    await useAgentStore.getState().validateDraft();
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "preview-1",
      spec_digest: "dig-aba",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(TARGET_PANE_1);

    const deferredApplyA = createDeferred<AgentApplyIndicatorResponse>();
    applyAgentIndicatorMock.mockReturnValueOnce(deferredApplyA.promise);
    const applyAPromise = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, null);
    await Promise.resolve();
    expect(useAgentStore.getState().applying).toBe(true);

    // Edit draft A -> B, re-validate, and produce preview-2 while Apply A is in flight
    const origSpec = useAgentStore.getState().ruleSpecText;
    useAgentStore.getState().setRuleSpecText(origSpec.replace('"min_gap_ticks": 1', '"min_gap_ticks": 4'));
    await useAgentStore.getState().validateDraft();
    previewAgentIndicatorMock.mockResolvedValueOnce({
      preview_token: "preview-2",
      spec_digest: "dig-b",
      tier: "rule_spec",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    const prev2 = await useAgentStore.getState().runPreview(TARGET_PANE_1);
    expect(prev2?.preview_token).toBe("preview-2");

    deferredApplyA.resolve({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-fvg",
      name: "FVG A",
      tier: "rule_spec",
      spec_digest: "dig-aba",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    });
    await applyAPromise;
    expect(useAgentStore.getState().applying).toBe(false);
    expect(useAgentStore.getState().previewResult?.preview_token).toBe("preview-2");
  });

  it("coalesces 8 rapid intrabar loadPaneIndicators calls with zero aborts and applies latest state", async () => {
    /**
     * Contract:
     * Firing 8 rapid loadPaneIndicators("pane-1") calls on the same scope while each
     * fetchAgentIndicators takes 2 microtask ticks coalesces without self-aborting
     * (abortedRequests === 0, completedRefreshes >= 2) and commits the latest indicator state.
     * Defect caught: P1-04 intrabar self-abort loop starving indicator updates.
     */
    let abortedRequests = 0;
    let completedRefreshes = 0;
    fetchAgentIndicatorsMock.mockImplementation(async (_params, signal) => {
      const onAbort = () => {
        abortedRequests += 1;
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      await Promise.resolve();
      await Promise.resolve();
      signal?.removeEventListener("abort", onAbort);
      if (signal?.aborted) {
        throw new DOMException("Aborted", "AbortError");
      }
      completedRefreshes += 1;
      const rev = completedRefreshes;
      return {
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        indicators: [
          {
            indicator_id: `ind-rev-${rev}`,
            name: `Indicator Rev ${rev}`,
            tier: "rule_spec",
            spec_digest: `dig-${rev}`,
            confirmation_timing: "intrabar",
            repaint_allowed: false,
            applied_at_utc: 1700000600 + rev,
            outputs: { lines: [], markers: [], boxes: [] },
          },
        ],
      };
    });

    const calls = Array.from({ length: 8 }, () => useAgentStore.getState().loadPaneIndicators("pane-1"));
    await Promise.all(calls);

    expect(abortedRequests).toBe(0);
    expect(completedRefreshes).toBeGreaterThanOrEqual(2);
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.indicator_id).toBe(
      `ind-rev-${completedRefreshes}`,
    );
  });

  it("rejects foreign-scope WS MNQ indicators when local ChartPane and layout stay on MES", async () => {
    /**
     * Contract:
     * When local pane-1 (useLayoutStore / localRenderedPaneMeta) is on MES and a remote WS
     * agent_context_update + applyWsIndicatorsUpdate pushes MNQ indicators for pane-1,
     * the store marks pane-1 foreignWsScope, drops the MNQ indicators, and ChartPane renders
     * zero MNQ indicator lines.
     * Defect caught: P2-01 cross-tab foreign-scope WS indicator leakage onto MES ChartPane.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5004)];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000300,
      count: 2,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const mesPaneCtx = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: mesPaneCtx,
      panes: [mesPaneCtx],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [mesPaneCtx],
    });

    const interactiveWs = createInteractiveFakeWsClient();
    const localMesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={localMesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={interactiveWs.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    lineSetData.mockClear();

    // Tab B sends remote WS context update + WS indicator update for MNQ on pane-1
    const foreignMnqPane = {
      ...mesPaneCtx,
      root_symbol: "MNQ" as const,
      contract_id: "CON.F.US.MNQ.H26",
    };
    act(() => {
      useAgentStore.getState().applyWsContextUpdate({
        type: "agent_context_update",
        workspace_id: "default",
        context_revision: 5,
        active_pane_id: "pane-1",
        active_pane: foreignMnqPane,
        panes: [foreignMnqPane],
        updated_at_utc: 1700000620,
      });
      useAgentStore.getState().applyWsIndicatorsUpdate({
        type: "agent_indicators_update",
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 6,
        indicators: [
          {
            indicator_id: "mnq-ema",
            name: "MNQ EMA",
            tier: "rule_spec",
            spec_digest: "dig-mnq",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000625,
            outputs: {
              lines: [
                {
                  id: "mnq-line",
                  name: "MNQ Line",
                  kind: "ema",
                  pane: "main",
                  color: "#f97316",
                  points: [{ time: 1700000300, value: 21500 }],
                },
              ],
              markers: [],
              boxes: [],
            },
          },
        ],
      });
    });

    await act(async () => {
      await Promise.resolve();
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();
    expect(lineSetData).not.toHaveBeenCalledWith(
      expect.arrayContaining([{ time: 1700000300, value: 21500 }]),
    );
  });

  it("captures mounted ChartPane in Bar Replay when getVisibleRange returns null and blocks F02 contract mismatch", async () => {
    /**
     * Contract:
     * 1. Mounted ChartPane entering Bar Replay when getVisibleRange() returns null clears/clamps
     *    any stale live visibleRangesByPane entry and lets capturePaneSnapshot succeed with
     *    playback_mode="replay" and matching replay_cursor_time.
     * 2. If workspaceContext holds a rolled contract CON.F.US.MES.Z26 while ChartPane renders
     *    CON.F.US.MES.H26, capturePaneSnapshot fails closed (null, 0 uploads).
     * Defect caught: P1-02/P2-03 stale live visibleTimeRange blocking Bar Replay capture and F02 contract drift.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5004),
      makeBar(1700000600, 5008),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));
    getVisibleRangeMock.mockReturnValue(null);

    // Seed stale live visible range before mounting & entering replay
    useAgentStore.getState().reportPaneVisibleTimeRange("pane-1", {
      from: 1700000000,
      to: 1700000900,
    });

    const interactiveWs = createInteractiveFakeWsClient();
    const livePane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={livePane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={interactiveWs.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const replayPaneCtx = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "replay" as const,
      visible_time_range: null,
      replay_cursor_time: 1700000300,
      selected_object_ids: [] as string[],
    };
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: replayPaneCtx,
      panes: [replayPaneCtx],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [replayPaneCtx],
    });

    act(() => {
      useReplayStore.getState().startReplayAtBar(
        {
          paneId: "pane-1",
          contractId: "CON.F.US.MES.H26",
          rootSymbol: "MES",
          timeframe: "5m",
          liveMode: false,
        },
        bars,
        1,
      );
    });
    await act(async () => {
      await Promise.resolve();
    });

    uploadAgentCaptureMock.mockResolvedValueOnce({
      stored: true,
      workspace_id: "default",
      pane_id: "pane-1",
      width: 640,
      height: 360,
      playback_mode: "replay",
      replay_cursor_time: 1700000300,
      captured_at_utc: 1700000601,
    });

    const okCap = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(okCap).not.toBeNull();
    expect(uploadAgentCaptureMock).toHaveBeenCalledWith(
      expect.objectContaining({
        pane_id: "pane-1",
        playback_mode: "replay",
        replay_cursor_time: 1700000300,
      }),
      expect.any(AbortSignal),
    );

    // 2. F02 rollover contract mismatch: workspaceContext has CON.F.US.MES.Z26 while ChartPane renders H26
    uploadAgentCaptureMock.mockClear();
    useAgentStore.setState((s) => ({
      workspaceContext:
        s.workspaceContext !== null
          ? {
              ...s.workspaceContext,
              active_pane: { ...replayPaneCtx, contract_id: "CON.F.US.MES.Z26" },
              panes: [{ ...replayPaneCtx, contract_id: "CON.F.US.MES.Z26" }],
            }
          : null,
    }));
    const mismatchCap = await useAgentStore.getState().capturePaneSnapshot("pane-1");
    expect(mismatchCap).toBeNull();
    expect(uploadAgentCaptureMock).not.toHaveBeenCalled();
  });

  it("blocks foreign WS and loadPaneIndicators MNQ writes while Tab A has a debounced local MES restore pending", async () => {
    /**
     * Contract:
     * When Tab A is on MES, receives foreign WS applyWsContextUpdate(MNQ), and schedules a
     * debounced local MES scheduleContextSync (pending 150ms), BOTH applyWsIndicatorsUpdate(MNQ)
     * and loadPaneIndicators("pane-1") are blocked until Tab A's PUT /api/agent/context(MES)
     * commits and restores the local MES scope.
     * Defect caught: P2-01/P1-01 premature foreignWsScope clear before PUT /context commits.
     */
    vi.useFakeTimers();
    const makePaneCtx = (sym: RootSymbol) => ({
      pane_id: "pane-1",
      root_symbol: sym,
      contract_id: `CON.F.US.${sym}.H26`,
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    });

    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MES"),
      panes: [makePaneCtx("MES")],
      updated_at_utc: 1700000600,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });

    // Tab B switches pane-1 to MNQ via WS
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 5,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MNQ"),
      panes: [makePaneCtx("MNQ")],
      updated_at_utc: 1700000610,
    });

    // Tab A schedules local MES restore on 150ms debounce (NOT committed yet)
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [makePaneCtx("MES")],
    });

    const mnqIndicator: AgentActiveIndicator = {
      indicator_id: "mnq-leak",
      name: "MNQ Leak",
      tier: "rule_spec",
      spec_digest: "dig-mnq",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000615,
      outputs: { lines: [], markers: [], boxes: [] },
    };

    // During the 150ms debounce window, BOTH WS indicators and loadPaneIndicators must reject MNQ
    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      indicators: [mnqIndicator],
    });
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      replay_cursor_time: null,
      indicators: [mnqIndicator],
    });
    const blockedLoad = await useAgentStore.getState().loadPaneIndicators("pane-1");
    expect(blockedLoad).toBeNull();
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();

    // Once Tab A's debounced PUT (MES) commits, foreignWsScope clears and MES indicators load cleanly
    const mesIndicator: AgentActiveIndicator = {
      indicator_id: "mes-ok",
      name: "MES OK",
      tier: "rule_spec",
      spec_digest: "dig-mes",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000620,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 7,
      active_pane_id: "pane-1",
      active_pane: makePaneCtx("MES"),
      panes: [makePaneCtx("MES")],
      updated_at_utc: 1700000620,
    });
    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      replay_cursor_time: null,
      indicators: [mesIndicator],
    });

    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]?.map((i) => i.indicator_id)).toEqual([
      "mes-ok",
    ]);
  });

  it("renders Trend Magic preset in AgentPanel and LWC per-point colors, WhitespaceData gaps, and legend values in ChartPane", async () => {
    /**
     * Contract:
     * 1. AgentPanel exposes the Trend Magic (20, 5, 1.0) Rule Spec preset.
     * 2. ChartPane preserves per-point `color` on LineData, updates existing series options via
     *    applyOptions, emits `{ time }` WhitespaceData (no `value` property) when `value === null`,
     *    and formatLegendText displays the active finite value across lines even when lines[0] ends
     *    on `value: null`.
     * Defect caught: Stripped per-point colors, `value: null` passed to LWC instead of WhitespaceData,
     * stale series options on reuse, or blank legend text in disconnect_on_flip=true mode.
     */
    useAgentStore.setState({ isOpen: true });
    render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ connected: true, live: false, agent: { enabled: true, custom_code_enabled: false } }}
      />,
    );

    const presetSelect = screen.getByLabelText("Rule Spec Preset") as HTMLSelectElement;
    expect(screen.getByRole("option", { name: "Trend Magic (20, 5, 1.0)" })).toBeTruthy();
    fireEvent.change(presetSelect, { target: { value: "trend_magic" } });
    expect(useAgentStore.getState().selectedPreset).toBe("trend_magic");
    expect(JSON.parse(useAgentStore.getState().ruleSpecText).detection_rule.kind).toBe("trend_magic");
    cleanup();

    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5004),
      makeBar(1700000600, 4996),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|5m|0" },
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-trend-magic-20-5",
            name: "Trend Magic",
            tier: "rule_spec",
            spec_digest: "dig-tm-1",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000600,
            outputs: {
              lines: [
                {
                  id: "tm-single",
                  name: "Trend Magic",
                  kind: "trend_magic",
                  pane: "main",
                  color: "#2962ff",
                  points: [
                    { time: 1700000000, value: 4997.5, color: "#2962ff" },
                    { time: 1700000300, value: 4999.0, color: "#2962ff" },
                    { time: 1700000600, value: 5003.25, color: "#ef5350" },
                  ],
                },
              ],
              markers: [],
              boxes: [],
            },
          },
        ],
      },
    });
    useChartSettingsStore.getState().patchSettings({
      statusLine: {
        ...useChartSettingsStore.getState().settings.statusLine,
        showIndicatorValues: true,
      },
    });

    try {
      const { container } = render(
        <ChartPane
          pane={paneConfig}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={makeFakeWsClient()}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(lineAddSeriesMock).toHaveBeenCalledWith({
        color: "#ef5350",
        lineWidth: 2,
        title: "",
        priceLineVisible: false,
        lastValueVisible: true,
      });
      expect(lineSetData).toHaveBeenLastCalledWith([
        { time: 1700000000, value: 4997.5, color: "#2962ff" },
        { time: 1700000300, value: 4999.0, color: "#2962ff" },
        { time: 1700000600, value: 5003.25, color: "#ef5350" },
      ]);

      // Update the same single-series line in place -> applyOptions updates active color, empty title, and lastValueVisible
      lineSetData.mockClear();
      lineSeriesApplyOptions.mockClear();
      act(() => {
        useAgentStore.setState({
          indicatorsByPane: {
            "pane-1": [
              {
                indicator_id: "agent-trend-magic-20-5",
                name: "Trend Magic Updated",
                tier: "rule_spec",
                spec_digest: "dig-tm-1b",
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
                applied_at_utc: 1700000610,
                outputs: {
                  lines: [
                    {
                      id: "tm-single",
                      name: "Trend Magic Updated",
                      kind: "trend_magic",
                      pane: "main",
                      color: "#00aa88",
                      points: [{ time: 1700000600, value: 5004.0, color: "#00aa88" }],
                    },
                  ],
                  markers: [],
                  boxes: [],
                },
              },
            ],
          },
        });
      });
      expect(lineSeriesApplyOptions).toHaveBeenCalledWith({
        color: "#00aa88",
        title: "",
        lastValueVisible: true,
      });

      // Switch to disconnect_on_flip=true 2-series with WhitespaceData (`value: null`) gaps
      lineSetData.mockClear();
      lineAddSeriesMock.mockClear();
      act(() => {
        useAgentStore.setState({
          indicatorsByPane: {
            "pane-1": [
              {
                indicator_id: "agent-trend-magic-split",
                name: "Trend Magic Split",
                tier: "rule_spec",
                spec_digest: "dig-tm-2",
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
                applied_at_utc: 1700000620,
                outputs: {
                  lines: [
                    {
                      id: "tm-bull",
                      name: "Trend Magic Split (Bull)",
                      kind: "trend_magic",
                      pane: "main",
                      color: "#2962ff",
                      points: [
                        { time: 1700000000, value: 4997.5 },
                        { time: 1700000300, value: 4999.0 },
                        { time: 1700000600, value: null },
                      ],
                    },
                    {
                      id: "tm-bear",
                      name: "Trend Magic Split (Bear)",
                      kind: "trend_magic",
                      pane: "main",
                      color: "#ef5350",
                      points: [
                        { time: 1700000000, value: null },
                        { time: 1700000300, value: null },
                        { time: 1700000600, value: 5003.25 },
                      ],
                    },
                  ],
                  markers: [],
                  boxes: [],
                },
              },
            ],
          },
        });
      });

      expect(lineAddSeriesMock).toHaveBeenNthCalledWith(1, {
        color: "#2962ff",
        lineWidth: 2,
        title: "",
        priceLineVisible: false,
        lastValueVisible: false,
      });
      expect(lineAddSeriesMock).toHaveBeenNthCalledWith(2, {
        color: "#ef5350",
        lineWidth: 2,
        title: "",
        priceLineVisible: false,
        lastValueVisible: true,
      });

      const bullCall = lineSetData.mock.calls[0]![0] as Array<Record<string, unknown>>;
      const bearCall = lineSetData.mock.calls[1]![0] as Array<Record<string, unknown>>;
      expect(bullCall).toEqual([
        { time: 1700000000, value: 4997.5 },
        { time: 1700000300, value: 4999.0 },
        { time: 1700000600 },
      ]);
      expect("value" in bullCall[2]!).toBe(false);
      expect(bearCall).toEqual([
        { time: 1700000000 },
        { time: 1700000300 },
        { time: 1700000600, value: 5003.25 },
      ]);
      expect("value" in bearCall[0]!).toBe(false);

      // Legend must display active finite value from lines[1] even though lines[0] ends on null
      const legendEl = container.querySelector(".chart-pane__legend");
      expect(legendEl?.textContent).toContain("Trend Magic Split: 5003.25");

      // Reusing 2-series across a bear->bull flip toggles lastValueVisible via applyOptions,
      // and preview lines always stay lastValueVisible=false with title="".
      lineSeriesApplyOptions.mockClear();
      lineAddSeriesMock.mockClear();
      act(() => {
        useAgentStore.setState({
          indicatorsByPane: {
            "pane-1": [
              {
                indicator_id: "agent-trend-magic-split",
                name: "Trend Magic Split",
                tier: "rule_spec",
                spec_digest: "dig-tm-3",
                confirmation_timing: "on_bar_close",
                repaint_allowed: false,
                applied_at_utc: 1700000630,
                outputs: {
                  lines: [
                    {
                      id: "tm-bull",
                      name: "Trend Magic Split (Bull)",
                      kind: "trend_magic",
                      pane: "main",
                      color: "#2962ff",
                      points: [{ time: 1700000600, value: 5004.5 }],
                    },
                    {
                      id: "tm-bear",
                      name: "Trend Magic Split (Bear)",
                      kind: "trend_magic",
                      pane: "main",
                      color: "#ef5350",
                      points: [{ time: 1700000600, value: null }],
                    },
                  ],
                  markers: [],
                  boxes: [],
                },
              },
            ],
          },
          showPreview: true,
          previewResult: {
            preview_token: "prev-tm",
            spec_digest: "dig-tm-prev",
            tier: "rule_spec",
            workspace_id: "default",
            pane_id: "pane-1",
            root_symbol: "MES",
            contract_id: "CON.F.US.MES.H26",
            timeframe: "5m",
            bar_count: 3,
            replay_cursor_time: null,
            lines: [
              {
                id: "tm-preview",
                name: "TM Preview",
                kind: "trend_magic",
                pane: "main",
                color: "#2962ff",
                points: [{ time: 1700000600, value: 5001.0, color: "#2962ff" }],
              },
            ],
            markers: [],
            boxes: [],
            drawing_candidates: [],
          },
        });
      });
      expect(lineSeriesApplyOptions).toHaveBeenNthCalledWith(1, {
        color: "#2962ff",
        title: "",
        lastValueVisible: true,
      });
      expect(lineSeriesApplyOptions).toHaveBeenNthCalledWith(2, {
        color: "#ef5350",
        title: "",
        lastValueVisible: false,
      });
      expect(lineAddSeriesMock).toHaveBeenCalledWith({
        color: "#2962ff",
        lineWidth: 1,
        lineStyle: 2,
        title: "",
        priceLineVisible: false,
        lastValueVisible: false,
      });
    } finally {
      useChartSettingsStore.getState().resetSettings();
    }
  });

  it("filters Trend Magic 2-series legend values strictly by replayCursorTime on Bar Replay rewind (F08)", async () => {
    /**
     * Contract:
     * When Bar Replay is active or rewound while useAgentStore retains cached Trend Magic
     * 2-series outputs past replayCursorTime, ChartPane's legend must display only the value
     * at/before replayCursorTime (4997.50) and never leak future regime values (5003.25).
     * Defect caught: P1-001 / P2-F08-001 — renderLegendForBar, legend refresh effect, and JSX
     * formatLegendText reading unfiltered activeAgentIndicators instead of replay-filtered outputs.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000600, 4996),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000600,
      count: 2,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|5m|0" },
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-trend-magic-replay",
            name: "Trend Magic Replay",
            tier: "rule_spec",
            spec_digest: "dig-tm-replay",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000600,
            outputs: {
              lines: [
                {
                  id: "tm-bull",
                  name: "Trend Magic Replay (Bull)",
                  kind: "trend_magic",
                  pane: "main",
                  color: "#2962ff",
                  points: [
                    { time: 1700000000, value: 4997.5 },
                    { time: 1700000600, value: null },
                  ],
                },
                {
                  id: "tm-bear",
                  name: "Trend Magic Replay (Bear)",
                  kind: "trend_magic",
                  pane: "main",
                  color: "#ef5350",
                  points: [
                    { time: 1700000000, value: null },
                    { time: 1700000600, value: 5003.25 },
                  ],
                },
              ],
              markers: [],
              boxes: [],
            },
          },
        ],
      },
    });
    useChartSettingsStore.getState().patchSettings({
      statusLine: {
        ...useChartSettingsStore.getState().settings.statusLine,
        showIndicatorValues: true,
      },
    });

    try {
      const { container } = render(
        <ChartPane
          pane={paneConfig}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={makeFakeWsClient()}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      const legendEl = container.querySelector(".chart-pane__legend");
      expect(legendEl?.textContent).toContain("5003.25");

      // Enter Bar Replay at bar 0 (1700000000): legend must immediately drop future 5003.25 and show 4997.50
      act(() => {
        useReplayStore.getState().startReplayAtBar(
          {
            paneId: "pane-1",
            contractId: "CON.F.US.MES.H26",
            rootSymbol: "MES",
            timeframe: "5m",
            liveMode: false,
          },
          bars,
          0,
        );
      });
      await act(async () => {
        await Promise.resolve();
      });
      expect(
        useReplayStore.getState().session?.bars[useReplayStore.getState().session!.cursorIndex]?.time,
      ).toBe(1700000000);
      expect(legendEl?.textContent).toContain("4997.50");
      expect(legendEl?.textContent).not.toContain("5003.25");

      // Step forward to bar 1 (1700000600), then step back (rewind) to bar 0 (1700000000)
      act(() => {
        useReplayStore.getState().stepForward();
      });
      await act(async () => {
        await Promise.resolve();
      });
      expect(legendEl?.textContent).toContain("5003.25");

      act(() => {
        useReplayStore.getState().stepBack();
      });
      await act(async () => {
        await Promise.resolve();
      });
      expect(
        useReplayStore.getState().session?.bars[useReplayStore.getState().session!.cursorIndex]?.time,
      ).toBe(1700000000);
      expect(legendEl?.textContent).toContain("4997.50");
      expect(legendEl?.textContent).not.toContain("5003.25");
    } finally {
      useReplayStore.getState().reset();
      useChartSettingsStore.getState().resetSettings();
    }
  });

  it("alternates bullSeries and bearSeries values and { time } WhitespaceData gaps across multi-flip bull -> bear -> bull", async () => {
    /**
     * Contract:
     * In disconnect_on_flip=true mode across multiple regime changes (bull -> bear -> bull),
     * ChartPane emits alternating finite values and `{ time }` WhitespaceData gaps (without `value`
     * property) on bullSeries and bearSeries, and renders the final bull regime value in the legend.
     * Defect caught: WhitespaceData gaps retaining `value` or failing to alternate across bull->bear->bull flips.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 4995),
      makeBar(1700000600, 4994),
      makeBar(1700000900, 5002),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000900,
      count: 4,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|5m|0" },
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-trend-magic-multiflip",
            name: "Trend Magic MultiFlip",
            tier: "rule_spec",
            spec_digest: "dig-tm-multiflip",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000900,
            outputs: {
              lines: [
                {
                  id: "tm-bull",
                  name: "Trend Magic MultiFlip (Bull)",
                  kind: "trend_magic",
                  pane: "main",
                  color: "#2962ff",
                  points: [
                    { time: 1700000000, value: 4997.5 },
                    { time: 1700000300, value: null },
                    { time: 1700000600, value: null },
                    { time: 1700000900, value: 4998.75 },
                  ],
                },
                {
                  id: "tm-bear",
                  name: "Trend Magic MultiFlip (Bear)",
                  kind: "trend_magic",
                  pane: "main",
                  color: "#ef5350",
                  points: [
                    { time: 1700000000, value: null },
                    { time: 1700000300, value: 5003.25 },
                    { time: 1700000600, value: 5002.0 },
                    { time: 1700000900, value: null },
                  ],
                },
              ],
              markers: [],
              boxes: [],
            },
          },
        ],
      },
    });
    useChartSettingsStore.getState().patchSettings({
      statusLine: {
        ...useChartSettingsStore.getState().settings.statusLine,
        showIndicatorValues: true,
      },
    });

    try {
      const { container } = render(
        <ChartPane
          pane={paneConfig}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={makeFakeWsClient()}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      const bullCall = lineSetData.mock.calls[0]![0] as Array<Record<string, unknown>>;
      const bearCall = lineSetData.mock.calls[1]![0] as Array<Record<string, unknown>>;
      expect(bullCall).toEqual([
        { time: 1700000000, value: 4997.5 },
        { time: 1700000300 },
        { time: 1700000600 },
        { time: 1700000900, value: 4998.75 },
      ]);
      expect("value" in bullCall[1]!).toBe(false);
      expect("value" in bullCall[2]!).toBe(false);

      expect(bearCall).toEqual([
        { time: 1700000000 },
        { time: 1700000300, value: 5003.25 },
        { time: 1700000600, value: 5002.0 },
        { time: 1700000900 },
      ]);
      expect("value" in bearCall[0]!).toBe(false);
      expect("value" in bearCall[3]!).toBe(false);

      const legendEl = container.querySelector(".chart-pane__legend");
      expect(legendEl?.textContent).toContain("Trend Magic MultiFlip: 4998.75");
    } finally {
      useChartSettingsStore.getState().resetSettings();
    }
  });

  it("exposes BT_7H (405m POI) preset in AgentPanel and passes bt7h_low/bt7h_high boxes to BacktestOverlayPrimitive", async () => {
    /**
     * Contract: AgentPanel renders BT_7H (405m POI) preset with kind='bt7h' and #a855f7 color,
     * and ChartPane forwards bt7h_low / bt7h_high boxes to BacktestOverlayPrimitive.
     * Defect caught: Missing bt7h preset option or dropped bt7h boxes in ChartPane overlay sync.
     */
    useAgentStore.setState({ isOpen: true });
    render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ connected: true, live: false, agent: { enabled: true, custom_code_enabled: false } }}
      />,
    );

    const presetSelect = screen.getByLabelText("Rule Spec Preset") as HTMLSelectElement;
    expect(screen.getByRole("option", { name: "BT_7H (405m POI)" })).toBeTruthy();
    fireEvent.change(presetSelect, { target: { value: "bt7h" } });
    expect(useAgentStore.getState().selectedPreset).toBe("bt7h");
    expect(JSON.parse(useAgentStore.getState().ruleSpecText).detection_rule).toEqual({
      kind: "bt7h",
      color: "#a855f7",
      show_closed: false,
    });
    cleanup();

    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000900, 5010),
      makeBar(1700001800, 5020),
    ];
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "15m",
      start_time: 1700000000,
      end_time: 1700001800,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars,
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    };

    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|15m|0" },
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-bt7h",
            name: "BT_7H (405m POI)",
            tier: "rule_spec",
            spec_digest: "dig-bt7h-1",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700001800,
            outputs: {
              lines: [],
              markers: [],
              boxes: [
                {
                  kind: "bt7h_low",
                  direction: "bullish",
                  top: 5020,
                  bottom: 5000,
                  midpoint: 5010,
                  start_time: 1700000000,
                  end_time: 1700001800,
                  detected_at_time: 1700000900,
                  source_bar_refs: [1700000000],
                  invalidated: false,
                  mitigated: false,
                  label: "BT_7H_LOW",
                  color: "#a855f7",
                },
                {
                  kind: "bt7h_high",
                  direction: "bearish",
                  top: 5030,
                  bottom: 5015,
                  midpoint: 5022.5,
                  start_time: 1700000900,
                  end_time: 1700001800,
                  detected_at_time: 1700001800,
                  source_bar_refs: [1700000000, 1700000900],
                  invalidated: false,
                  mitigated: false,
                  label: "BT_7H_HIGH",
                  color: "#a855f7",
                },
              ],
            },
          },
        ],
      },
    });

    attachPrimitiveMock.mockClear();
    render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={makeFakeWsClient()}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const btPrimitive = attachPrimitiveMock.mock.calls[1]![0] as BacktestOverlayPrimitive;
    const snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(2);
    expect(snap.projectedAgentBoxes[0]!.box.kind).toBe("bt7h_low");
    expect(snap.projectedAgentBoxes[0]!.yMid).not.toBeNull();
    expect(snap.projectedAgentBoxes[1]!.box.kind).toBe("bt7h_high");
    expect(snap.projectedAgentBoxes[1]!.yMid).not.toBeNull();
  });

  it("filterAgentOutputsByReplayCursor gates closed bt7h boxes on invalidated_at_close_utc", () => {
    /**
     * Contract: When rewinding replay_cursor_time into [closed_by_bar_time_utc, invalidated_at_close_utc),
     * filterAgentOutputsByReplayCursor keeps the BT_7H box active (invalidated=false, end_time=cursorTime),
     * while cursorTime >= invalidated_at_close_utc preserves invalidated=true and end_time=closed_by_bar_time_utc.
     * Defect caught: Prematurely showing invalidated=true because end_time holds 405m bar-open time.
     */
    const bar1Time = 1700000000;
    const bar2Time = 1700024300;
    const activatedAtClose = 1700048600;
    const closedByBarOpen = 1700048600;
    const invalidatedAtClose = 1700072900;

    const outputs = {
      lines: [],
      markers: [],
      history_truncated: true,
      boxes: [
        {
          kind: "bt7h_low" as const,
          direction: "bullish" as const,
          top: 5930,
          bottom: 5900,
          midpoint: 5915,
          start_time: bar2Time,
          end_time: closedByBarOpen,
          detected_at_time: activatedAtClose,
          invalidated_at_close_utc: invalidatedAtClose,
          source_bar_refs: [bar1Time, bar2Time],
          invalidated: true,
          mitigated: false,
          history_truncated: true,
          label: "BT_7H_LOW",
          color: "#a855f7",
        },
      ],
    };

    // Unfiltered (cursorTime === null): preserves history_truncated and closed box fields
    const unfiltered = filterAgentOutputsByReplayCursor(outputs, null);
    expect(unfiltered.history_truncated).toBe(true);
    expect(unfiltered.boxes).toHaveLength(1);
    expect(unfiltered.boxes[0]!.invalidated_at_close_utc).toBe(invalidatedAtClose);

    // Before activatedAtClose: hidden, history_truncated preserved
    const beforeAct = filterAgentOutputsByReplayCursor(outputs, activatedAtClose - 1);
    expect(beforeAct.boxes).toEqual([]);
    expect(beforeAct.history_truncated).toBe(true);

    // Rewound inside closing 405m bar [closedByBarOpen, invalidatedAtClose): still active & scrubbed
    const midCursor = closedByBarOpen + 900;
    const rewound = filterAgentOutputsByReplayCursor(outputs, midCursor);
    expect(rewound.boxes).toHaveLength(1);
    expect(rewound.boxes[0]!.invalidated).toBe(false);
    expect(rewound.boxes[0]!.mitigated).toBe(false);
    expect(rewound.boxes[0]!.end_time).toBe(midCursor);
    expect(rewound.boxes[0]!.invalidated_at_close_utc).toBeNull();
    expect(rewound.history_truncated).toBe(true);

    // At invalidatedAtClose: closed at closedByBarOpen
    const atClose = filterAgentOutputsByReplayCursor(outputs, invalidatedAtClose);
    expect(atClose.boxes).toHaveLength(1);
    expect(atClose.boxes[0]!.invalidated).toBe(true);
    expect(atClose.boxes[0]!.end_time).toBe(closedByBarOpen);
    expect(atClose.boxes[0]!.invalidated_at_close_utc).toBe(invalidatedAtClose);
    expect(atClose.history_truncated).toBe(true);
  });

  it("retains active indicators across timeframe-only switches, auto-reloads on commit, and preserves zero-indicator A->B->A debounce", async () => {
    /**
     * Contract:
     * 1. Switching ONLY timeframe on a pane with active indicators retains indicatorsByPane[pid],
     *    clears stale previewResult, and auto-reloads via drainContextSyncQueue after PUT /api/agent/context commits.
     * 2. Switching symbol, contract_id, or live_mode clears indicatorsByPane[pid].
     * 3. Zero-indicator panes switching A -> B -> A within 150ms emit zero PUT and zero GET /indicators calls.
     * Defect caught: Clearing active indicators on TF switch, leaving stale previewResult, or breaking A->B->A debounce.
     */
    vi.useFakeTimers();
    const activeBt7h: AgentActiveIndicator = {
      indicator_id: "agent-bt7h",
      name: "BT_7H (405m POI)",
      tier: "rule_spec",
      spec_digest: "dig-bt7h",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    const makeCtx = (
      tf: string,
      rev: number,
      opts?: { sym?: RootSymbol; cid?: string; live?: boolean },
    ): AgentWorkspaceSnapshot => {
      const sym = opts?.sym ?? "MES";
      const cid = opts?.cid ?? `CON.F.US.${sym}.H26`;
      const live = opts?.live ?? false;
      return {
        workspace_id: "default",
        context_revision: rev,
        active_pane_id: "pane-1",
        active_pane: {
          pane_id: "pane-1",
          root_symbol: sym,
          contract_id: cid,
          timeframe: tf,
          live_mode: live,
          playback_mode: "live",
          visible_time_range: null,
          replay_cursor_time: null,
          selected_object_ids: [],
        },
        panes: [
          {
            pane_id: "pane-1",
            root_symbol: sym,
            contract_id: cid,
            timeframe: tf,
            live_mode: live,
            playback_mode: "live",
            visible_time_range: null,
            replay_cursor_time: null,
            selected_object_ids: [],
          },
        ],
        updated_at_utc: 1700000600,
      };
    };

    // Part A: Zero-indicator pane A -> B -> A collapses within 150ms with zero GET /indicators
    updateAgentContextMock.mockResolvedValueOnce(makeCtx("405m", 1));
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeCtx("405m", 1).panes,
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeCtx("135m", 1).panes,
    });
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeCtx("405m", 1).panes,
    });
    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    // Part B: Pane with active indicator retains it across TF-only change, clears preview, and reloads on commit
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [activeBt7h] },
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|0" },
      previewResult: {
        preview_token: "prev-tf",
        spec_digest: "dig-bt7h",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "405m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [],
        drawing_candidates: [],
      },
      previewDraftFingerprint: "fp-tf",
    });

    updateAgentContextMock.mockResolvedValueOnce(makeCtx("135m", 2));
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 2,
      replay_cursor_time: null,
      indicators: [{ ...activeBt7h, applied_at_utc: 1700000900 }],
    });

    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeCtx("135m", 2).panes,
    });
    // Immediately after scheduling TF change: indicators retained, stale preview cleared, not yet fetched
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toHaveLength(1);
    expect(useAgentStore.getState().previewResult).toBeNull();
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    await act(async () => {
      vi.advanceTimersByTime(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(updateAgentContextMock).toHaveBeenCalledTimes(2);
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1" },
      expect.any(AbortSignal),
    );
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.applied_at_utc).toBe(1700000900);

    // Part C: Changing contract_id or live_mode clears indicatorsByPane['pane-1']
    useAgentStore.getState().scheduleContextSync({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: makeCtx("135m", 3, { cid: "CON.F.US.MES.M26" }).panes,
    });
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]).toBeUndefined();
  });

  it("toggles Closed BT7H in AgentPanel and reloads only panes with active bt7h indicators", async () => {
    /**
     * Contract: AgentPanel renders Closed BT7H: Off/On inside .backtest-toggles; clicking it flips
     * showClosedBt7h and reloads only panes with active bt7h indicators (passing show_closed_bt7h=true
     * when enabled and omitting it when disabled).
     * Defect caught: Missing Closed BT7H toggle, leaking show_closed_bt7h=false query param, or
     * unnecessarily reloading non-BT_7H panes.
     */
    const bt7hInd: AgentActiveIndicator = {
      indicator_id: "agent-bt7h",
      name: "BT_7H (405m POI)",
      tier: "rule_spec",
      detection_kind: "bt7h",
      spec_digest: "dig-bt7h",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    const emaInd: AgentActiveIndicator = {
      indicator_id: "agent-ema-20",
      name: "EMA (20)",
      tier: "rule_spec",
      detection_kind: "ema",
      spec_digest: "dig-ema",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000600,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    useAgentStore.setState({
      isOpen: true,
      indicatorsByPane: {
        "pane-1": [bt7hInd],
        "pane-2": [emaInd],
      },
      indicatorScopeByPane: {
        "pane-1": "MES|CON.F.US.MES.H26|0",
        "pane-2": "MNQ|CON.F.US.MNQ.H26|0",
      },
    });
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      indicators: [bt7hInd],
    });

    const { container } = render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ connected: true, live: false, agent: { enabled: true, custom_code_enabled: false } }}
      />,
    );

    const togglesRow = container.querySelector(".backtest-toggles");
    expect(togglesRow).not.toBeNull();
    const toggleBtn = within(togglesRow as HTMLElement).getByRole("button", {
      name: "Closed BT7H: Off",
    });
    expect(toggleBtn.getAttribute("aria-pressed")).toBe("false");

    await act(async () => {
      fireEvent.click(toggleBtn);
      await Promise.resolve();
    });
    expect(useAgentStore.getState().showClosedBt7h).toBe(true);
    expect(toggleBtn.textContent).toBe("Closed BT7H: On");
    expect(toggleBtn.getAttribute("aria-pressed")).toBe("true");
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock).toHaveBeenLastCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );

    await act(async () => {
      fireEvent.click(toggleBtn);
      await Promise.resolve();
    });
    expect(useAgentStore.getState().showClosedBt7h).toBe(false);
    expect(toggleBtn.textContent).toBe("Closed BT7H: Off");
    expect(toggleBtn.getAttribute("aria-pressed")).toBe("false");
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(2);
    expect(fetchAgentIndicatorsMock).toHaveBeenLastCalledWith(
      { workspace_id: "default", pane_id: "pane-1" },
      expect.any(AbortSignal),
    );
  });

  it("preserves custom_code replay provenance across cross-TF switch when server returns computed_replay_cursor_time and fails closed when omitted", async () => {
    /**
     * Contract (P1-001 / P2-R01-001):
     * 1. After switching pane TF (405m -> 15m) in replay, clearCustomProvenanceForPane clears
     *    old provenance, and loadPaneIndicators records the server's newly returned
     *    computed_replay_cursor_time so filterAgentOutputsByReplayCursor renders causal points.
     * 2. If a server response after TF change omits computed_replay_cursor_time (undefined),
     *    normalizeServerIndicators fails closed to null and hides all custom_code points.
     * Defect caught: Discarding computed_replay_cursor_time on TF switch or allowing unprovenanced
     * custom_code outputs to render in replay.
     */
    const cursor = 1700000300;
    const pane405m = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "405m" as const,
      live_mode: false,
      playback_mode: "replay" as const,
      visible_time_range: null,
      replay_cursor_time: cursor,
      selected_object_ids: [] as string[],
    };
    const pane15m = { ...pane405m, timeframe: "15m" as const };
    const customOutputs = {
      lines: [
        {
          id: "custom-sma",
          name: "Custom SMA",
          kind: "custom" as const,
          pane: "main" as const,
          color: "#38bdf8",
          points: [
            { time: 1700000000, value: 5900 },
            { time: cursor, value: 5905 },
          ],
        },
      ],
      markers: [],
      boxes: [],
    };

    fetchAgentIndicatorsMock.mockReset();
    updateAgentContextMock
      .mockResolvedValueOnce({
        workspace_id: "default",
        context_revision: 1,
        active_pane_id: "pane-1",
        active_pane: pane405m,
        panes: [pane405m],
        updated_at_utc: cursor,
      })
      .mockResolvedValueOnce({
        workspace_id: "default",
        context_revision: 2,
        active_pane_id: "pane-1",
        active_pane: pane15m,
        panes: [pane15m],
        updated_at_utc: cursor + 1,
      });

    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [pane405m],
    });

    fetchAgentIndicatorsMock
      .mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 2,
        replay_cursor_time: cursor,
        indicators: [
          {
            indicator_id: "custom-tf-ind",
            name: "Custom TF",
            tier: "custom_code",
            spec_digest: "dig-custom-tf",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: cursor,
            computed_replay_cursor_time: cursor,
            outputs: customOutputs,
          },
        ],
      })
      .mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 3,
        replay_cursor_time: cursor,
        indicators: [
          {
            indicator_id: "custom-tf-ind",
            name: "Custom TF",
            tier: "custom_code",
            spec_digest: "dig-custom-tf",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: cursor,
            outputs: customOutputs,
          },
        ],
      });

    // Switch TF 405m -> 15m in replay and load indicators with computed_replay_cursor_time
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [pane15m],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1");

    const loaded = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(loaded.computed_replay_cursor_time).toBe(cursor);
    const rendered = filterAgentOutputsByReplayCursor(loaded.outputs, cursor, {
      tier: loaded.tier,
      computedReplayCursorTime: loaded.computed_replay_cursor_time,
      evaluatedMaxTime: getAgentOutputsMaxTime(loaded.outputs),
    });
    expect(rendered.lines[0]!.points).toHaveLength(2);

    // Switch TF again and receive an unprovenanced payload (omits computed_replay_cursor_time) -> fail closed
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 3,
      active_pane_id: "pane-1",
      active_pane: { ...pane405m, timeframe: "45m" },
      panes: [{ ...pane405m, timeframe: "45m" }],
      updated_at_utc: cursor + 2,
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [{ ...pane405m, timeframe: "45m" }],
    });
    await Promise.resolve();
    await Promise.resolve();

    const unprovenanced = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
    expect(unprovenanced.computed_replay_cursor_time).toBeNull();
    const failClosed = filterAgentOutputsByReplayCursor(unprovenanced.outputs, cursor, {
      tier: unprovenanced.tier,
      computedReplayCursorTime: unprovenanced.computed_replay_cursor_time,
      evaluatedMaxTime: getAgentOutputsMaxTime(unprovenanced.outputs),
    });
    expect(failClosed.lines).toEqual([]);
  });

  it("re-validates and re-runs previewAgentIndicator with show_closed=true when Closed BT7H is toggled during BT_7H preview", async () => {
    /**
     * Contract (P1-002):
     * 1. Previewing BT_7H preset with default showClosedBt7h=false validates and previews show_closed=false.
     * 2. Clicking Closed BT7H: Off updates ruleSpecText.detection_rule.show_closed=true, re-validates,
     *    and re-runs previewAgentIndicator with show_closed=true so closed boxes populate in previewResult.
     * 3. Selecting the bt7h preset while showClosedBt7h=true initializes detection_rule.show_closed=true.
     * Defect caught: Stale BT_7H preview missing closed zones after toggling Closed BT7H: On.
     */
    const activeLowBox = {
      kind: "bt7h_low" as const,
      direction: "bullish" as const,
      top: 5930,
      bottom: 5900,
      midpoint: 5915,
      start_time: 1700000000,
      end_time: 1700000900,
      invalidated: false,
      label: "BT7H_L",
      color: "#a855f7",
    };
    const closedHighBox = {
      kind: "bt7h_high" as const,
      direction: "bearish" as const,
      top: 5960,
      bottom: 5940,
      midpoint: 5950,
      start_time: 1700000300,
      end_time: 1700000600,
      invalidated: true,
      label: "BT7H_H",
      color: "#a855f7",
    };

    validateAgentIndicatorMock
      .mockResolvedValueOnce({
        valid: true,
        tier: "rule_spec",
        spec_digest: "dig-bt7h-open",
        validation_token: "val-bt7h-open",
        normalized_spec: null,
        errors: [],
        warnings: [],
        custom_code_enabled: false,
        sandbox_available: false,
      })
      .mockResolvedValueOnce({
        valid: true,
        tier: "rule_spec",
        spec_digest: "dig-bt7h-closed",
        validation_token: "val-bt7h-closed",
        normalized_spec: null,
        errors: [],
        warnings: [],
        custom_code_enabled: false,
        sandbox_available: false,
      });

    previewAgentIndicatorMock
      .mockResolvedValueOnce({
        preview_token: "prev-open",
        spec_digest: "dig-bt7h-open",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [activeLowBox],
        drawing_candidates: [],
      })
      .mockResolvedValueOnce({
        preview_token: "prev-closed",
        spec_digest: "dig-bt7h-closed",
        tier: "rule_spec",
        workspace_id: "default",
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
        bar_count: 10,
        replay_cursor_time: null,
        lines: [],
        markers: [],
        boxes: [activeLowBox, closedHighBox],
        drawing_candidates: [],
      });

    useAgentStore.setState({ isOpen: true });
    useAgentStore.getState().selectPreset("bt7h");
    await useAgentStore.getState().validateDraft();
    await useAgentStore.getState().runPreview(TARGET_PANE_1);
    expect(useAgentStore.getState().previewResult?.boxes).toHaveLength(1);

    const { container } = render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ connected: true, live: false, agent: { enabled: true, custom_code_enabled: false } }}
      />,
    );
    const togglesRow = container.querySelector(".backtest-toggles");
    expect(togglesRow).not.toBeNull();
    const toggleBtn = within(togglesRow as HTMLElement).getByRole("button", {
      name: "Closed BT7H: Off",
    });

    await act(async () => {
      fireEvent.click(toggleBtn);
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(useAgentStore.getState().showClosedBt7h).toBe(true);
    expect(validateAgentIndicatorMock).toHaveBeenCalledTimes(2);
    expect(validateAgentIndicatorMock.mock.calls[1]![0].rule_spec?.detection_rule).toMatchObject({
      kind: "bt7h",
      show_closed: true,
    });
    expect(previewAgentIndicatorMock).toHaveBeenCalledTimes(2);
    expect(previewAgentIndicatorMock.mock.calls[1]![0].rule_spec?.detection_rule).toMatchObject({
      kind: "bt7h",
      show_closed: true,
    });
    expect(useAgentStore.getState().previewResult?.boxes).toHaveLength(2);

    // Re-selecting bt7h preset while showClosedBt7h=true preserves show_closed: true
    useAgentStore.getState().selectPreset("ema");
    useAgentStore.getState().selectPreset("bt7h");
    const reselectedSpec = JSON.parse(useAgentStore.getState().ruleSpecText) as {
      detection_rule: { kind: string; show_closed: boolean };
    };
    expect(reselectedSpec.detection_rule).toMatchObject({ kind: "bt7h", show_closed: true });
  });

  it("identifies custom-named BT_7H by detection_kind in ChartPane header and preserves showClosedBt7h=true across WS, loadContextDetail, and removeActiveIndicator", async () => {
    /**
     * Contract (P1-001 / P1-002):
     * 1. Custom-named BT_7H (indicator_id="my-poi", name="Supply and demand", detection_kind="bt7h",
     *    boxes=[]) is recognized via detection_kind (while a lookalike id="bt7h-fake" with
     *    detection_kind="ema" is NOT), renders the ChartPane Closed BT7H header button, and reloads
     *    with show_closed_bt7h=true on click.
     * 2. While showClosedBt7h=true, applyWsIndicatorsUpdate, loadContextDetail, and
     *    removeActiveIndicator preserve closed BT_7H boxes synchronously and immediately trigger
     *    loadPaneIndicators (with show_closed_bt7h=true) so closed BT_7H zones never silently vanish.
     * Defect caught: Heuristic-only BT_7H detection missing custom-named rules or WS/context/remove
     * updates resetting closed BT_7H zones back to server show_closed=false outputs.
     */
    const t0 = 1700000000;
    const t1 = 1700000900;
    const t2 = 1700001800;

    const customPoiEmpty: AgentActiveIndicator = {
      indicator_id: "my-poi",
      name: "Supply and demand",
      tier: "rule_spec",
      detection_kind: "bt7h",
      spec_digest: "dig-poi",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t2,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    const fakeNameEma: AgentActiveIndicator = {
      indicator_id: "bt7h-fake",
      name: "BT7H Lookalike",
      tier: "rule_spec",
      detection_kind: "ema",
      spec_digest: "dig-fake",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t2,
      outputs: { lines: [], markers: [], boxes: [] },
    };
    expect(isBt7hActiveIndicator(customPoiEmpty)).toBe(true);
    expect(isBt7hActiveIndicator(fakeNameEma)).toBe(false);

    const activeLowBox = {
      kind: "bt7h_low" as const,
      direction: "bullish" as const,
      top: 5020,
      bottom: 5000,
      midpoint: 5010,
      start_time: t0,
      end_time: t2,
      invalidated: false,
      label: "BT7H_L",
      color: "#a855f7",
    };
    const closedHighBox = {
      kind: "bt7h_high" as const,
      direction: "bearish" as const,
      top: 5040,
      bottom: 5025,
      midpoint: 5032.5,
      start_time: t0,
      end_time: t1,
      invalidated: true,
      label: "BT7H_H",
      color: "#a855f7",
    };
    const customPoiWithClosed: AgentActiveIndicator = {
      ...customPoiEmpty,
      outputs: { lines: [], markers: [], boxes: [activeLowBox, closedHighBox] },
    };
    const customPoiOpenOnly: AgentActiveIndicator = {
      ...customPoiEmpty,
      outputs: { lines: [], markers: [], boxes: [activeLowBox] },
    };
    const emaInd: AgentActiveIndicator = {
      indicator_id: "agent-ema-20",
      name: "EMA (20)",
      tier: "rule_spec",
      detection_kind: "ema",
      spec_digest: "dig-ema",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t2,
      outputs: { lines: [], markers: [], boxes: [] },
    };

    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "15m",
      start_time: t0,
      end_time: t2,
      count: 3,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [
        makeBar(t0, 5010),
        makeBar(t1, 5020),
        makeBar(t2, 5015),
      ],
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      indicators: [customPoiWithClosed],
    });

    useAgentStore.setState({
      contextRevision: 5,
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|0" },
      indicatorsByPane: { "pane-1": [customPoiEmpty] },
    });

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    };
    render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={makeFakeWsClient()}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const headerToggle = screen.getByRole("button", { name: "Closed BT7H: Off" });
    await act(async () => {
      fireEvent.click(headerToggle);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useAgentStore.getState().showClosedBt7h).toBe(true);
    expect(headerToggle.textContent).toBe("Closed BT7H: On");
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.boxes).toHaveLength(2);

    // Part B: WS push (e.g. adding EMA) returns server show_closed=false boxes for my-poi
    fetchAgentIndicatorsMock.mockClear();
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      replay_cursor_time: null,
      indicators: [customPoiWithClosed, emaInd],
    });

    await act(async () => {
      useAgentStore.getState().applyWsIndicatorsUpdate({
        type: "agent_indicators_update",
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 6,
        indicators: [customPoiOpenOnly, emaInd],
      });
      // Synchronously preserves closed box before async reload completes
      const syncBoxes = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.boxes;
      expect(syncBoxes.some((b) => b.kind === "bt7h_high" && b.invalidated === true)).toBe(true);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock).toHaveBeenLastCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.boxes).toHaveLength(2);

    // Part C: loadContextDetail with show_closed=false server payload preserves closed boxes + reloads
    fetchAgentIndicatorsMock.mockClear();
    const paneDetail = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "15m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    fetchAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 7,
      active_pane_id: "pane-1",
      active_pane: paneDetail,
      panes: [paneDetail],
      updated_at_utc: t2,
      target_pane: paneDetail,
      has_capture: false,
      custom_code_enabled: false,
      sandbox_available: false,
      active_indicators: [customPoiOpenOnly, emaInd],
    });
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      replay_cursor_time: null,
      indicators: [customPoiWithClosed, emaInd],
    });
    await act(async () => {
      await useAgentStore.getState().loadContextDetail("pane-1");
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.boxes).toHaveLength(2);

    // Part D: removeActiveIndicator with show_closed=false response preserves closed boxes + reloads
    fetchAgentIndicatorsMock.mockClear();
    removeAgentIndicatorMock.mockResolvedValueOnce({
      removed: true,
      indicator_id: "agent-ema-20",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 8,
      indicators: [customPoiOpenOnly],
    });
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 8,
      replay_cursor_time: null,
      indicators: [customPoiWithClosed],
    });
    await act(async () => {
      const removed = await useAgentStore.getState().removeActiveIndicator("pane-1", "agent-ema-20");
      expect(removed).toBe(true);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );
    expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.boxes).toHaveLength(2);
  });

  it("eagerly hydrates all 4 panes with separated startup/GET budgets, permanent 404/422 short-circuit, coalesced null recovery, and gen isolation", async () => {
    /**
     * Contract (WP4 / DR-005):
     * - scheduleContextSync(req, { layout_id }) hydrates all 4 panes in parallel; empty [] -> 'hydrated'.
     * - Context-sync startup failures retry 1 + [1500, 3000]ms then mark unhydrated panes 'context_failed'
     *   without charging per-pane GET attempts.
     * - Permanent 404/422 -> immediate 'failed_permanent' (0 retries); transient 5xx -> 'retrying' -> 'exhausted' (3 attempts).
     * - Repeated context updates never reopen terminal/hydrated generations; layout switch with reused pane IDs
     *   drops stale late responses on BOTH indicatorsByPane and hydrationByPane.
     * - restartPaneHydration() bumps gen for terminal panes and re-hydrates without duplicating in-flight loads.
     * Defect caught: Only active pane hydrating, shared startup/GET retry counters, or stale writes across layout switches.
     */
    vi.useFakeTimers();
    try {
      const make4PaneReq = (contractSuffix: string): AgentContextUpdateRequest => ({
        workspace_id: "default",
        active_pane_id: "pane-1",
        panes: [
          {
            pane_id: "pane-1",
            root_symbol: "MES",
            contract_id: `CON.F.US.MES.${contractSuffix}`,
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          },
          {
            pane_id: "pane-2",
            root_symbol: "MNQ",
            contract_id: `CON.F.US.MNQ.${contractSuffix}`,
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          },
          {
            pane_id: "pane-3",
            root_symbol: "MYM",
            contract_id: `CON.F.US.MYM.${contractSuffix}`,
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          },
          {
            pane_id: "pane-4",
            root_symbol: "MGC",
            contract_id: `CON.F.US.MGC.${contractSuffix}`,
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          },
        ],
      });

      const snapFor = (req: AgentContextUpdateRequest, rev: number): AgentWorkspaceSnapshot => {
        const panes = (req.panes ?? []).map((p) => ({
          pane_id: p.pane_id,
          root_symbol: p.root_symbol ?? "MES",
          contract_id: p.contract_id ?? null,
          timeframe: p.timeframe ?? "135m",
          live_mode: p.live_mode ?? false,
          playback_mode: p.playback_mode ?? ("live" as const),
          replay_cursor_time: null,
          visible_time_range: null,
          selected_object_ids: [],
        }));
        return {
          workspace_id: "default",
          context_revision: rev,
          active_pane_id: req.active_pane_id ?? "pane-1",
          active_pane: panes[0]!,
          panes,
          updated_at_utc: 1700000000 + rev,
        };
      };

      // 1) Startup context-sync exhaustion (3 attempts: 0 + 1500ms + 3000ms) -> 'context_failed' with 0 GET attempts
      const reqFail = make4PaneReq("Z26");
      updateAgentContextMock.mockRejectedValue(new ApiError(503, "unavailable"));
      useAgentStore.getState().scheduleContextSync(reqFail, { layout_id: "layout-startup-fail" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(1);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(2);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(3);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10000);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(3);
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();
      for (const pid of ["pane-1", "pane-2", "pane-3", "pane-4"]) {
        expect(useAgentStore.getState().hydrationByPane[pid]).toMatchObject({
          status: "context_failed",
          attempts: 0,
        });
      }

      // Repeated scheduleContextSync on exhausted startup does NOT reopen context_failed
      useAgentStore.getState().scheduleContextSync(reqFail, { layout_id: "layout-startup-fail" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(500);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(3);

      // 2) Mixed 4-pane outcomes on layout-2: pane-1 empty [] -> hydrated, pane-2 404 -> failed_permanent (0 retries),
      //    pane-3 transient 503 x3 -> exhausted, pane-4 503 then 200 -> hydrated
      updateAgentContextMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      const req2 = make4PaneReq("H26");
      updateAgentContextMock.mockResolvedValue(snapFor(req2, 2));

      const deferredPane1 = createDeferred<AgentIndicatorsListResponse>();
      const deferredPane1New = createDeferred<AgentIndicatorsListResponse>();
      let pane1Calls = 0;
      let pane3Calls = 0;
      let pane4Calls = 0;
      fetchAgentIndicatorsMock.mockImplementation((params) => {
        const pid = params?.pane_id ?? "";
        if (pid === "pane-1") {
          pane1Calls += 1;
          return pane1Calls === 1 ? deferredPane1.promise : deferredPane1New.promise;
        }
        if (pid === "pane-2") {
          return Promise.reject(new ApiError(404, "not found"));
        }
        if (pid === "pane-3") {
          pane3Calls += 1;
          return Promise.reject(new ApiError(503, "busy"));
        }
        if (pid === "pane-4") {
          pane4Calls += 1;
          if (pane4Calls === 1) {
            return Promise.reject(new ApiError(503, "busy-once"));
          }
          return Promise.resolve({
            workspace_id: "default",
            pane_id: "pane-4",
            context_revision: 2,
            replay_cursor_time: null,
            indicators: [],
          });
        }
        return Promise.resolve({
          workspace_id: "default",
          pane_id: pid,
          context_revision: 2,
          replay_cursor_time: null,
          indicators: [],
        });
      });

      useAgentStore.getState().scheduleContextSync(req2, { layout_id: "layout-mixed" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(useAgentStore.getState().hydrationByPane["pane-2"]?.status).toBe("failed_permanent");
      expect(useAgentStore.getState().hydrationByPane["pane-2"]?.attempts).toBe(1);
      expect(useAgentStore.getState().hydrationByPane["pane-3"]?.status).toBe("retrying");
      expect(useAgentStore.getState().hydrationByPane["pane-4"]?.status).toBe("retrying");

      // Advance 1500ms -> pane-4 succeeds, pane-3 retries again
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(useAgentStore.getState().hydrationByPane["pane-4"]?.status).toBe("hydrated");
      expect(useAgentStore.getState().hydrationByPane["pane-3"]?.attempts).toBe(2);

      // Advance 3000ms -> pane-3 hits 3rd failure -> terminal exhausted (never retries a 4th time)
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(pane3Calls).toBe(3);
      expect(useAgentStore.getState().hydrationByPane["pane-3"]?.status).toBe("exhausted");

      // Repeated scheduleContextSync with same layout does NOT reopen pane-2/pane-3/pane-4
      const pane2GenBefore = useAgentStore.getState().hydrationGenByPane["pane-2"];
      useAgentStore.getState().scheduleContextSync(req2, { layout_id: "layout-mixed" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(500);
      });
      expect(useAgentStore.getState().hydrationGenByPane["pane-2"]).toBe(pane2GenBefore);
      expect(useAgentStore.getState().hydrationByPane["pane-3"]?.status).toBe("exhausted");

      // Layout switch while pane-1's deferred request is still in-flight -> late response dropped on BOTH stores!
      const req3 = make4PaneReq("M26");
      updateAgentContextMock.mockResolvedValueOnce(snapFor(req3, 3));
      useAgentStore.getState().scheduleContextSync(req3, { layout_id: "layout-switched" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        await Promise.resolve();
        await Promise.resolve();
      });

      const pane1NewGen = useAgentStore.getState().hydrationGenByPane["pane-1"]!;
      await act(async () => {
        deferredPane1.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 2,
          replay_cursor_time: null,
          indicators: [
            {
              indicator_id: "stale-old-layout-ind",
              name: "Stale",
              tier: "rule_spec",
              spec_digest: "old",
              confirmation_timing: "on_bar_close",
              repaint_allowed: false,
              applied_at_utc: 1700000000,
              outputs: { lines: [], markers: [], boxes: [] },
            },
          ],
        });
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(useAgentStore.getState().hydrationGenByPane["pane-1"]).toBe(pane1NewGen);
      expect(useAgentStore.getState().indicatorsByPane["pane-1"] ?? []).toEqual([]);

      // New layout pane-1 resolves with empty [] -> hydrated
      await act(async () => {
        deferredPane1New.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 3,
          replay_cursor_time: null,
          indicators: [],
        });
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("hydrated");

      // restartPaneHydration bumps gen on terminal panes and refreshes cleanly
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-3",
        context_revision: 3,
        replay_cursor_time: null,
        indicators: [],
      });
      useAgentStore.getState().restartPaneHydration(["pane-3"]);
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(useAgentStore.getState().hydrationByPane["pane-3"]?.status).toBe("hydrated");

      // Coalesced / null waiter guarantee:
      // (a) !isPaneScopeReady() keeps pending without charging budget until scope matches, then drains
      const reqU = make4PaneReq("U26");
      updateAgentContextMock.mockResolvedValueOnce(snapFor(req2, 4));
      useAgentStore.getState().scheduleContextSync(reqU, { layout_id: "layout-null-retry" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("pending");
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.attempts).toBe(0);

      // (b) Once synced and ready, synthetic null from loadPaneIndicators charges 1 retry (max 3)
      const loadSpy = vi.spyOn(useAgentStore.getState(), "loadPaneIndicators").mockResolvedValue(null);
      updateAgentContextMock.mockImplementation(async (payload) => snapFor(payload, 5));
      await act(async () => {
        await useAgentStore.getState().syncContextNow(reqU, { layout_id: "layout-null-retry" });
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("retrying");
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.attempts).toBe(1);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.attempts).toBe(2);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("exhausted");
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.attempts).toBe(3);
      loadSpy.mockRestore();

      // P1-001 & P2-01: Layout A -> Layout B with IDENTICAL (paneId, rootSymbol, contractId, timeframe, liveMode)
      // while Layout A's GET is in-flight aborts A's in-flight GET, fires fresh GET for B, and hydrates cleanly.
      const singlePaneReq: AgentContextUpdateRequest = {
        workspace_id: "default",
        active_pane_id: "pane-1",
        panes: [
          {
            pane_id: "pane-1",
            root_symbol: "MES",
            contract_id: "CON.F.US.MES.Z26",
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          },
        ],
      };
      updateAgentContextMock.mockImplementation(async (payload) => snapFor(payload, 6));
      const inFlightA = createDeferred<AgentIndicatorsListResponse>();
      const inFlightB = createDeferred<AgentIndicatorsListResponse>();
      const signalsSeen: AbortSignal[] = [];
      let abCount = 0;
      fetchAgentIndicatorsMock.mockImplementation((_params, signal) => {
        abCount += 1;
        if (signal !== undefined) {
          signalsSeen.push(signal);
        }
        return abCount === 1 ? inFlightA.promise : inFlightB.promise;
      });

      useAgentStore.getState().scheduleContextSync(singlePaneReq, { layout_id: "layout-identical-a" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(abCount).toBe(1);
      expect(signalsSeen[0]?.aborted).toBe(false);

      // Switch to layout-identical-b with identical pane tuple while layout-identical-a is still in-flight
      useAgentStore.getState().scheduleContextSync(singlePaneReq, { layout_id: "layout-identical-b" });
      expect(signalsSeen[0]?.aborted).toBe(true);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      // Layout B issued its own fresh GET instead of coalescing onto Layout A's stale promise!
      expect(abCount).toBe(2);

      // Resolve stale A first (ignored), then resolve B (hydrates layout-identical-b)
      await act(async () => {
        inFlightA.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 6,
          replay_cursor_time: null,
          indicators: [],
        });
        await Promise.resolve();
        inFlightB.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 6,
          replay_cursor_time: null,
          indicators: [],
        });
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("hydrated");

      // Real promise coalescing: concurrent non-forced loadPaneIndicators while hydration GET is in-flight
      // shares the single in-flight GET without scheduling a duplicate trailing reload
      const coalesceFirst = createDeferred<AgentIndicatorsListResponse>();
      let coalesceCalls = 0;
      fetchAgentIndicatorsMock.mockImplementation(() => {
        coalesceCalls += 1;
        return coalesceFirst.promise;
      });
      useAgentStore.getState().scheduleContextSync(singlePaneReq, { layout_id: "layout-coalesce" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(coalesceCalls).toBe(1);
      const waiterPromise = useAgentStore
        .getState()
        .loadPaneIndicators("pane-1", { coalesceOnly: true });
      await act(async () => {
        coalesceFirst.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 6,
          replay_cursor_time: null,
          indicators: [],
        });
        const waited = await waiterPromise;
        expect(waited).toEqual([]);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(coalesceCalls).toBe(1);
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("hydrated");

      // Coalesced waiter + transient 503, 503, 200 across retries -> shares bounded 3-attempt budget and hydrates
      const firstRetryDeferred = createDeferred<AgentIndicatorsListResponse>();
      let retryCoalesceCalls = 0;
      fetchAgentIndicatorsMock.mockImplementation(() => {
        retryCoalesceCalls += 1;
        if (retryCoalesceCalls === 1) {
          return firstRetryDeferred.promise;
        }
        if (retryCoalesceCalls === 2) {
          return Promise.reject(new ApiError(503, "busy-2"));
        }
        return Promise.resolve({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 7,
          replay_cursor_time: null,
          indicators: [],
        });
      });
      useAgentStore.getState().scheduleContextSync(singlePaneReq, { layout_id: "layout-coalesce-retry" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(retryCoalesceCalls).toBe(1);
      const retryWaiterPromise = useAgentStore
        .getState()
        .loadPaneIndicators("pane-1", { coalesceOnly: true });
      await act(async () => {
        firstRetryDeferred.reject(new ApiError(503, "busy-1"));
        await Promise.resolve();
        const waited = await retryWaiterPromise;
        expect(waited).toBeNull();
        await vi.advanceTimersByTimeAsync(1500);
        await vi.advanceTimersByTimeAsync(3000);
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(retryCoalesceCalls).toBe(3);
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("hydrated");

      // P1-005: Identical scheduleContextSync while PUT /api/agent/context is in-flight skips pendingContextRequest
      // so total PUT attempts remain capped at 3 with [1500, 3000]ms backoff before context_failed.
      updateAgentContextMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      const putDedupeReq: AgentContextUpdateRequest = {
        ...singlePaneReq,
        panes: [
          {
            ...singlePaneReq.panes![0]!,
            timeframe: "15m",
          },
        ],
      };
      const firstPutDeferred = createDeferred<AgentWorkspaceSnapshot>();
      let putAttempts = 0;
      updateAgentContextMock.mockImplementation(() => {
        putAttempts += 1;
        if (putAttempts === 1) {
          return firstPutDeferred.promise;
        }
        return Promise.reject(new ApiError(503, `put-busy-${putAttempts}`));
      });
      useAgentStore.getState().scheduleContextSync(putDedupeReq, { layout_id: "layout-put-dedupe" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(putAttempts).toBe(1);
      // Enqueue identical fingerprint while PUT attempt #1 is in-flight -> must NOT queue duplicate PUT
      useAgentStore.getState().scheduleContextSync(putDedupeReq, { layout_id: "layout-put-dedupe" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      await act(async () => {
        firstPutDeferred.reject(new ApiError(503, "put-busy-1"));
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(putAttempts).toBe(1);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
      });
      expect(putAttempts).toBe(2);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
      });
      expect(putAttempts).toBe(3);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      expect(putAttempts).toBe(3);
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("context_failed");

      // P1-002 & P2-001: Switching A -> B (same fingerprint, different layoutId) while A's PUT
      // is in-flight and fails with 503 must dispatch B's PUT and give B its full 3-attempt budget.
      updateAgentContextMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      const layoutAPutDeferred = createDeferred<AgentWorkspaceSnapshot>();
      let switchPutCount = 0;
      let layoutBFailCount = 0;
      updateAgentContextMock.mockImplementation(() => {
        switchPutCount += 1;
        if (switchPutCount === 1) {
          return layoutAPutDeferred.promise;
        }
        layoutBFailCount += 1;
        return Promise.reject(new ApiError(503, `layout-b-busy-${layoutBFailCount}`));
      });
      const switchReq: AgentContextUpdateRequest = {
        ...singlePaneReq,
        panes: [
          {
            ...singlePaneReq.panes![0]!,
            timeframe: "45m",
          },
        ],
      };
      useAgentStore.getState().scheduleContextSync(switchReq, { layout_id: "layout-switch-a" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(switchPutCount).toBe(1);

      // Switch to layout-switch-b with identical fingerprint while layout-switch-a PUT is still in-flight
      useAgentStore.getState().scheduleContextSync(switchReq, { layout_id: "layout-switch-b" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      // Reject A's in-flight PUT -> B's queued PUT fires (attempt #1 of B's 3-attempt budget)
      await act(async () => {
        layoutAPutDeferred.reject(new ApiError(503, "layout-a-503"));
        for (let i = 0; i < 6; i += 1) {
          await Promise.resolve();
        }
      });
      expect(layoutBFailCount).toBe(1);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
      });
      expect(layoutBFailCount).toBe(2);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
      });
      expect(layoutBFailCount).toBe(3);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      expect(layoutBFailCount).toBe(3);
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("context_failed");

      // P2-002: Marking pane-1 in foreignWsScopePanes must NOT let repeated scheduleContextSync calls
      // bypass the 3-PUT startup cap on the same startupKey.
      updateAgentContextMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      const foreignCapPane = {
        pane_id: "pane-1",
        root_symbol: "MES" as const,
        contract_id: "CON.F.US.MES.H26",
        timeframe: "135m" as const,
        live_mode: false,
        playback_mode: "live" as const,
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [] as string[],
      };
      const foreignCapReq: AgentContextUpdateRequest = {
        ...singlePaneReq,
        panes: [foreignCapPane],
      };
      const foreignMnqCtx = {
        ...foreignCapPane,
        root_symbol: "MNQ" as const,
        contract_id: "CON.F.US.MNQ.H26",
      };
      useAgentStore.getState().applyWsContextUpdate({
        type: "agent_context_update",
        workspace_id: "default",
        context_revision: 99,
        active_pane_id: "pane-1",
        active_pane: foreignMnqCtx,
        panes: [foreignMnqCtx],
        updated_at_utc: 1700000999,
      });
      updateAgentContextMock.mockRejectedValue(new ApiError(503, "foreign-cap-503"));
      useAgentStore.getState().scheduleContextSync(foreignCapReq, { layout_id: "layout-foreign-cap" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        await vi.advanceTimersByTimeAsync(1500);
        await vi.advanceTimersByTimeAsync(3000);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(3);
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("context_failed");
      useAgentStore.getState().scheduleContextSync(foreignCapReq, { layout_id: "layout-foreign-cap" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      expect(updateAgentContextMock).toHaveBeenCalledTimes(3);

      // P1-001: Fast A (MES) -> B (MNQ) -> A (MES) while A's PUT is in-flight clears queued B
      // and avoids superseded=true stranding A without hydrating.
      updateAgentContextMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 20,
        replay_cursor_time: null,
        indicators: [],
      });
      const reqAbaMes: AgentContextUpdateRequest = {
        ...singlePaneReq,
        panes: [
          {
            ...singlePaneReq.panes![0]!,
            root_symbol: "MES",
            contract_id: "CON.F.US.MES.H26",
            timeframe: "15m",
          },
        ],
      };
      const reqAbaMnq: AgentContextUpdateRequest = {
        ...singlePaneReq,
        panes: [
          {
            ...singlePaneReq.panes![0]!,
            root_symbol: "MNQ",
            contract_id: "CON.F.US.MNQ.H26",
            timeframe: "15m",
          },
        ],
      };
      const putADeferred = createDeferred<AgentWorkspaceSnapshot>();
      const putSymbols: string[] = [];
      updateAgentContextMock.mockImplementation((req) => {
        putSymbols.push(req.panes?.[0]?.root_symbol ?? "");
        if (putSymbols.length === 1) {
          return putADeferred.promise;
        }
        return Promise.resolve(snapFor(req, 21));
      });
      useAgentStore.getState().scheduleContextSync(reqAbaMes, { layout_id: "layout-aba" });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(AGENT_CONTEXT_SYNC_DEBOUNCE_MS);
        for (let i = 0; i < 4; i += 1) {
          await Promise.resolve();
        }
      });
      expect(putSymbols).toEqual(["MES"]);

      // A -> B -> A while PUT A is still in-flight
      useAgentStore.getState().scheduleContextSync(reqAbaMnq, { layout_id: "layout-aba" });
      useAgentStore.getState().scheduleContextSync(reqAbaMes, { layout_id: "layout-aba" });

      await act(async () => {
        putADeferred.resolve(snapFor(reqAbaMes, 20));
        await vi.advanceTimersByTimeAsync(500);
        for (let i = 0; i < 8; i += 1) {
          await Promise.resolve();
        }
      });
      expect(putSymbols).toEqual(["MES"]);
      expect(useAgentStore.getState().workspaceContext?.panes[0]?.root_symbol).toBe("MES");
      expect(useAgentStore.getState().hydrationByPane["pane-1"]?.status).toBe("hydrated");
    } finally {
      vi.useRealTimers();
    }
  });

  it("preserves matching outputs.tables across delayed same-rev POST /apply and capability-only producers while invalidating on digest/visibility/scope/replay changes", async () => {
    /**
     * Contract:
     * 1. selectActiveTrendMagicTableIndicator picks max(applied_at_utc) with ascending indicator_id tie-break.
     * 2. Guarded GET /indicators is the sole writer of outputs.tables; delayed same-revision POST /apply,
     *    GET /context, PUT /context, DELETE, and WS agent_indicators_update route through
     *    mergeCapabilityOnlyIndicators, preserving matching tables with zero blank interval.
     * 3. Changing spec_digest, trendMagicTableVisible, scope, or replay cursor drops stale tables
     *    immediately, and late pre-hide GET responses cannot commit pre-hide tables.
     * Defect caught: Capability-only producers clobbering active MTF tables on delayed apply/WS/context,
     * or retaining stale tables across digest/visibility/scope/replay transitions.
     */
    const cid = "CON.F.US.MES.H26";
    const mkTable = (indicatorId: string): AgentIndicatorTable => ({
      id: `${indicatorId}-mtf-table`,
      indicator_id: indicatorId,
      kind: "trend_magic_mtf",
      position: "top_right",
      playback_mode: "live",
      contract_id: cid,
      live_mode: false,
      pane_timeframe: "5m",
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      as_of_time: 1700000300,
      rows: [
        {
          timeframe: "15m",
          level: 5002.5,
          is_bull: true,
          direction: "bull",
          bar_time: 1700000100,
          bar_close_time: 1700001000,
          is_forming: true,
          status: "ok",
        },
      ],
    });
    const tmSpec = AGENT_RULE_PRESETS.trend_magic;
    const mkTmInd = (
      id: string,
      digest: string,
      appliedAt: number,
      eligible = true,
      tables?: AgentIndicatorTable[],
    ): AgentActiveIndicator => ({
      indicator_id: id,
      name: `TM ${id}`,
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: digest,
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: appliedAt,
      mtf_table_spec: {
        eligible,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [
          {
            id,
            name: `TM ${id}`,
            kind: "trend_magic",
            pane: "main",
            color: "#2962ff",
            points: [{ time: 1700000000, value: 5001.0 }],
          },
        ],
        markers: [],
        boxes: [],
        ...(tables !== undefined ? { tables } : {}),
      },
    });

    // Selection tie-break: max(applied_at_utc), tie-break ascending indicator_id
    const sel = selectActiveTrendMagicTableIndicator([
      mkTmInd("tm-z", "d-z", 200, true),
      mkTmInd("tm-a", "d-a", 200, true),
      mkTmInd("tm-inelig", "d-i", 300, false),
    ]);
    expect(sel?.indicator_id).toBe("tm-a");

    const pane5m = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: cid,
      timeframe: "5m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    updateAgentContextMock.mockResolvedValue({
      workspace_id: "default",
      context_revision: 5,
      active_pane_id: "pane-1",
      active_pane: pane5m,
      panes: [pane5m],
      updated_at_utc: 1700000300,
    });
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true, [
          mkTable("agent-trend-magic-20-5"),
        ]),
        mkTmInd("tm-secondary", "dig-tm-2", 90, true, [mkTable("tm-secondary")]),
      ],
    });

    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [pane5m],
    });
    await useAgentStore.getState().loadPaneIndicators("pane-1", { forceReload: true });
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);

    // Prepare validated + previewed state for delayed same-revision POST /apply
    useAgentStore.getState().selectPreset("trend_magic");
    validateAgentIndicatorMock.mockResolvedValue({
      valid: true,
      tier: "rule_spec",
      spec_digest: "dig-tm-1",
      validation_token: "val-tm-1",
      normalized_spec: tmSpec,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    await useAgentStore.getState().validateDraft();
    previewAgentIndicatorMock.mockResolvedValue({
      preview_token: "prev-tm-1",
      spec_digest: "dig-tm-1",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: cid,
      timeframe: "5m",
      bar_count: 10,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      lines: [],
      markers: [],
      boxes: [],
      drawing_candidates: [],
    });
    await useAgentStore.getState().runPreview(TARGET_PANE_1);

    // Delayed POST /apply (same rev 5, same indicator_id & spec_digest, capability-only)
    const deferredApply = createDeferred<AgentApplyIndicatorResponse>();
    applyAgentIndicatorMock.mockReturnValueOnce(deferredApply.promise);
    const applyPromise = useAgentStore.getState().applyCurrentIndicator(TARGET_PANE_1, null);
    await Promise.resolve();
    await Promise.resolve();

    // Fresh GET resolves BEFORE delayed apply completes
    fetchAgentIndicatorsMock.mockClear();
    const resyncDeferred = createDeferred<AgentIndicatorsListResponse>();
    fetchAgentIndicatorsMock.mockReturnValueOnce(resyncDeferred.promise);

    deferredApply.resolve({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic Updated Line",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-tm-1",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [
          {
            id: "agent-trend-magic-20-5",
            name: "Trend Magic Updated Line",
            kind: "trend_magic",
            pane: "main",
            color: "#ef5350",
            points: [{ time: 1700000300, value: 5005.0 }],
          },
        ],
        markers: [],
        boxes: [],
      },
    });
    await applyPromise;

    // Must have sent include_mtf_table: false and scheduled resync GET
    expect(applyAgentIndicatorMock).toHaveBeenCalledWith(
      expect.objectContaining({ include_mtf_table: false }),
      expect.any(AbortSignal),
    );
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);

    // Zero blank interval: matching tables on BOTH applied indicator and secondary indicator preserved!
    const afterApply = useAgentStore.getState().indicatorsByPane["pane-1"]!;
    const appliedInd = afterApply.find((i) => i.indicator_id === "agent-trend-magic-20-5")!;
    const secondaryInd = afterApply.find((i) => i.indicator_id === "tm-secondary")!;
    expect(appliedInd.outputs.tables).toHaveLength(1);
    expect(appliedInd.outputs.lines[0]!.color).toBe("#ef5350");
    expect(secondaryInd.outputs.tables).toHaveLength(1);

    // Resolve resync GET cleanly
    resyncDeferred.resolve({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 5,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true, [
          mkTable("agent-trend-magic-20-5"),
        ]),
        mkTmInd("tm-secondary", "dig-tm-2", 90, true, [mkTable("tm-secondary")]),
      ],
    });
    await Promise.resolve();
    await Promise.resolve();

    // Capability-only GET /context, WS update, and DELETE preserve matching tables on remaining indicator
    fetchAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 5,
      active_pane_id: "pane-1",
      active_pane: pane5m,
      panes: [pane5m],
      updated_at_utc: 1700000300,
      target_pane: pane5m,
      has_capture: false,
      custom_code_enabled: false,
      sandbox_available: false,
      active_indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true),
        mkTmInd("tm-secondary", "dig-tm-2", 90, true),
      ],
    });
    await useAgentStore.getState().loadContextDetail("pane-1");
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);

    useAgentStore.getState().applyWsIndicatorsUpdate({
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true),
        mkTmInd("tm-secondary", "dig-tm-2", 90, true),
      ],
    });
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);

    removeAgentIndicatorMock.mockResolvedValueOnce({
      removed: true,
      indicator_id: "tm-secondary",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      indicators: [mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true)],
    });
    await useAgentStore.getState().removeActiveIndicator("pane-1", "tm-secondary");
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);

    // Changed spec_digest via mergeCapabilityOnlyIndicators drops old tables immediately
    const changedDigestMerged = mergeCapabilityOnlyIndicators({
      existingIndicators: useAgentStore.getState().indicatorsByPane["pane-1"],
      incomingIndicators: [mkTmInd("agent-trend-magic-20-5", "dig-tm-new", 105, true)],
      paneId: "pane-1",
      scopeKey: "MES|CON.F.US.MES.H26|5m|0",
      playbackMode: "live",
      replayCursorTime: null,
      mtfDemandGen: getPaneMtfDemandGen("pane-1"),
      trendMagicTableVisible: true,
    });
    expect(changedDigestMerged[0]?.outputs.tables).toBeUndefined();

    // Late GET started while visible must NOT commit pre-hide tables after visibility flips false
    const lateGetDeferred = createDeferred<AgentIndicatorsListResponse>();
    fetchAgentIndicatorsMock.mockReturnValueOnce(lateGetDeferred.promise);
    const lateLoadPromise = useAgentStore
      .getState()
      .loadPaneIndicators("pane-1", { forceReload: true });
    await Promise.resolve();
    useChartSettingsStore.getState().setTrendMagicTableVisible(false);
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toBeUndefined();
    lateGetDeferred.resolve({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true, [
          mkTable("agent-trend-magic-20-5"),
        ]),
      ],
    });
    await lateLoadPromise;
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toBeUndefined();

    // Toggling visibility back true triggers table_shown refresh
    fetchAgentIndicatorsMock.mockClear();
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 7,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [
        mkTmInd("agent-trend-magic-20-5", "dig-tm-1", 100, true, [
          mkTable("agent-trend-magic-20-5"),
        ]),
      ],
    });
    useChartSettingsStore.getState().setTrendMagicTableVisible(true);
    await Promise.resolve();
    await Promise.resolve();
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);

    // Scope change (5m -> 15m) drops old tables immediately
    const pane15m = { ...pane5m, timeframe: "15m" as const };
    updateAgentContextMock.mockResolvedValueOnce({
      workspace_id: "default",
      context_revision: 8,
      active_pane_id: "pane-1",
      active_pane: pane15m,
      panes: [pane15m],
      updated_at_utc: 1700000400,
    });
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 8,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [],
    });
    await useAgentStore.getState().syncContextNow({
      workspace_id: "default",
      active_pane_id: "pane-1",
      panes: [pane15m],
    });
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toBeUndefined();
  });

  it("enforces full pane provenance and replay_cutoff_utc in filterAgentOutputsByReplayCursor", () => {
    /**
     * Contract:
     * filterAgentOutputsByReplayCursor accepts MTF tables matching contract_id, live_mode,
     * pane_timeframe, playback_mode='replay', replay_cursor_time, expectedReplayCutoffUtc <=
     * cursor + timeframeSeconds(paneTimeframe), as_of_time <= expectedCutoff, is_forming === false,
     * and bar_time < bar_close_time <= expectedCutoff; rejects any violation fail-closed.
     * Defect caught: Leaking wrong-pane, forming, or future-cutoff MTF tables during replay.
     */
    const cursor = 1700000100;
    const cutoff = 1700000400; // cursor + 300s (5m)
    const validTable: AgentIndicatorTable = {
      id: "tm-mtf-table",
      indicator_id: "tm-1",
      kind: "trend_magic_mtf",
      position: "top_right",
      playback_mode: "replay",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      pane_timeframe: "5m",
      replay_cursor_time: cursor,
      replay_cutoff_utc: cutoff,
      as_of_time: cutoff,
      rows: [
        {
          timeframe: "15m",
          level: 5001.25,
          is_bull: true,
          direction: "bull",
          bar_time: 1699999500,
          bar_close_time: cutoff,
          is_forming: false,
          status: "ok",
        },
      ],
    };
    const meta = {
      contractId: "CON.F.US.MES.H26",
      liveMode: false,
      paneTimeframe: "5m",
      playbackMode: "replay" as const,
      expectedReplayCutoffUtc: cutoff,
    };

    const okOut = filterAgentOutputsByReplayCursor(
      { lines: [], markers: [], boxes: [], tables: [validTable] },
      cursor,
      meta,
    );
    expect(okOut.tables).toEqual([validTable]);

    const invalidCases: Array<{
      label: string;
      tbl: AgentIndicatorTable;
      m?: {
        contractId: string;
        liveMode: boolean;
        paneTimeframe: string;
        playbackMode: "replay";
        expectedReplayCutoffUtc?: number | null | undefined;
      };
    }> = [
      { label: "wrong contract", tbl: { ...validTable, contract_id: "CON.F.US.MNQ.H26" } },
      { label: "wrong live_mode", tbl: { ...validTable, live_mode: true } },
      { label: "wrong pane_timeframe", tbl: { ...validTable, pane_timeframe: "15m" } },
      { label: "wrong playback_mode", tbl: { ...validTable, playback_mode: "live" } },
      { label: "wrong replay_cursor_time", tbl: { ...validTable, replay_cursor_time: cursor + 300 } },
      {
        label: "missing expectedReplayCutoffUtc (undefined)",
        tbl: validTable,
        m: {
          contractId: meta.contractId,
          liveMode: meta.liveMode,
          paneTimeframe: meta.paneTimeframe,
          playbackMode: meta.playbackMode,
        },
      },
      {
        label: "missing expectedReplayCutoffUtc (null)",
        tbl: validTable,
        m: { ...meta, expectedReplayCutoffUtc: null },
      },
      {
        label: "cutoff exceeds cursor + paneTf",
        tbl: { ...validTable, replay_cutoff_utc: cursor + 900, as_of_time: cursor + 900 },
        m: { ...meta, expectedReplayCutoffUtc: cursor + 900 },
      },
      { label: "as_of_time > cutoff", tbl: { ...validTable, as_of_time: cutoff + 1 } },
      {
        label: "forming row in replay",
        tbl: {
          ...validTable,
          rows: [{ ...validTable.rows[0]!, is_forming: true }],
        },
      },
      {
        label: "bar_close_time > cutoff",
        tbl: {
          ...validTable,
          rows: [{ ...validTable.rows[0]!, bar_close_time: cutoff + 60 }],
        },
      },
    ];
    for (const tc of invalidCases) {
      const res = filterAgentOutputsByReplayCursor(
        { lines: [], markers: [], boxes: [], tables: [tc.tbl] },
        cursor,
        tc.m ?? meta,
      );
      expect(res.tables, tc.label).toEqual([]);
    }
  });

  it("routes off-pane WS bar_update closes immediately and throttles forming bursts to <=3 refreshes/3s with zero idle timers", async () => {
    /**
     * Contract:
     * 1. resolveLiveStreamTimeframe maps 30m->15m, 9m->1m, 3m->1m, native->native.
     * 2. 405m pane with eligible Trend Magic acquires off-pane WS subs (135m, 45m, 15m) without
     *    duplicating 405m; 15m WS close fires mtf_boundary refresh immediately without touching chart series.
     * 3. 20 forming ticks over 3s trigger <=3 refreshes and leave zero idle timers; hide or replay
     *    releases all off-pane WS subs immediately.
     * Defect caught: Off-pane candles corrupting chart series, missing off-pane routing, forming burst
     * storming backend, or leaked timers/subscriptions on hide/replay/unmount.
     */
    expect(resolveLiveStreamTimeframe("30m")).toBe("15m");
    expect(resolveLiveStreamTimeframe("9m")).toBe("1m");
    expect(resolveLiveStreamTimeframe("3m")).toBe("1m");
    expect(resolveLiveStreamTimeframe("405m")).toBe("405m");
    expect(resolveLiveStreamTimeframe("15m")).toBe("15m");

    vi.useFakeTimers();
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));
      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-405",
        name: "TM 405",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-tm-405",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "135m", "45m", "15m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        indicators: [tmInd],
      });
      fetchAgentMtfTableMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: {
          boot_id: "boot-mtf-1",
          context_revision: 1,
          snapshot_order_id: 1,
        },
        status_by_indicator_id: { "tm-405": "ok" },
        tables_by_indicator_id: {},
      });
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-1": [tmInd] },
      });

      const fakeWs = createInteractiveMtfWsClient();
      const paneConfig: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "405m",
        live_mode: false,
        playback_mode: "live",
      };

      const { unmount } = render(
        <ChartPane
          pane={paneConfig}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(fakeWs.getActiveKeys().sort()).toEqual([
        "CON.F.US.MES.H26|135m",
        "CON.F.US.MES.H26|15m",
        "CON.F.US.MES.H26|405m",
        "CON.F.US.MES.H26|45m",
      ]);

      // 15m WS close arrives with no 405m boundary -> immediate refresh, chart series untouched
      fetchAgentIndicatorsMock.mockClear();
      candleSetData.mockClear();
      await act(async () => {
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: {
            time: t0 + 900,
            open: 5001,
            high: 5009,
            low: 4999,
            close: 5008,
            volume: 200,
            is_closed: true,
          },
        });
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
      expect(candleSetData).not.toHaveBeenCalled();

      // Advance past 2500ms cooldown, then fire 20 15m forming ticks with on_bar_close -> zero refreshes
      await act(async () => {
        await vi.advanceTimersByTimeAsync(MTF_FORMING_TICK_MIN_INTERVAL_MS);
      });
      fetchAgentIndicatorsMock.mockClear();
      fetchAgentMtfTableMock.mockClear();

      for (let i = 0; i < 20; i += 1) {
        await act(async () => {
          fakeWs.emitBarUpdate({
            type: "bar_update",
            contract_id: "CON.F.US.MES.H26",
            timeframe: "15m",
            live_mode: false,
            is_recovered_historical: false,
            recovery_tag: null,
            bar: {
              time: t0 + 1800,
              open: 5008,
              high: 5010 + i,
              low: 5007,
              close: 5009 + i * 0.25,
              volume: 10 + i,
              is_closed: false,
            },
          });
          await vi.advanceTimersByTimeAsync(150);
        });
      }
      await act(async () => {
        await vi.advanceTimersByTimeAsync(MTF_FORMING_TICK_MIN_INTERVAL_MS);
      });
      expect(fetchAgentMtfTableMock).not.toHaveBeenCalled();
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();
      expect(vi.getTimerCount()).toBe(0);

      // Opt-in intrabar Trend Magic throttles 20 forming bursts to <=3 refreshes/3s with zero idle timers
      const intrabarTmInd: AgentActiveIndicator = {
        ...tmInd,
        confirmation_timing: "intrabar",
        repaint_allowed: true,
      };
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        indicators: [intrabarTmInd],
      });
      useAgentStore.setState({
        indicatorsByPane: { "pane-1": [intrabarTmInd] },
      });
      for (let i = 0; i < 20; i += 1) {
        await act(async () => {
          fakeWs.emitBarUpdate({
            type: "bar_update",
            contract_id: "CON.F.US.MES.H26",
            timeframe: "15m",
            live_mode: false,
            is_recovered_historical: false,
            recovery_tag: null,
            bar: {
              time: t0 + 1800,
              open: 5008,
              high: 5020 + i,
              low: 5007,
              close: 5015 + i * 0.25,
              volume: 20 + i,
              is_closed: false,
            },
          });
          await vi.advanceTimersByTimeAsync(150);
        });
      }
      await act(async () => {
        await vi.advanceTimersByTimeAsync(MTF_FORMING_TICK_MIN_INTERVAL_MS);
      });
      expect(fetchAgentIndicatorsMock.mock.calls.length).toBeGreaterThanOrEqual(2);
      expect(fetchAgentIndicatorsMock.mock.calls.length).toBeLessThanOrEqual(3);
      expect(fetchAgentMtfTableMock).not.toHaveBeenCalled();
      expect(vi.getTimerCount()).toBe(0);

      // Hide table -> immediately releases off-pane subs while keeping 405m ordinary sub
      await act(async () => {
        useChartSettingsStore.getState().setTrendMagicTableVisible(false);
        await Promise.resolve();
      });
      expect(fakeWs.getActiveKeys()).toEqual(["CON.F.US.MES.H26|405m"]);

      // Re-show -> re-acquires off-pane subs, then entering replay releases them
      await act(async () => {
        useChartSettingsStore.getState().setTrendMagicTableVisible(true);
        await Promise.resolve();
      });
      expect(fakeWs.getActiveKeys().sort()).toEqual([
        "CON.F.US.MES.H26|135m",
        "CON.F.US.MES.H26|15m",
        "CON.F.US.MES.H26|405m",
        "CON.F.US.MES.H26|45m",
      ]);

      await act(async () => {
        useReplayStore.getState().startReplayAtBar(
          {
            paneId: "pane-1",
            contractId: "CON.F.US.MES.H26",
            rootSymbol: "MES",
            timeframe: "405m",
            liveMode: false,
          },
          [makeBar(t0, 5000)],
          0,
        );
        await Promise.resolve();
      });
      expect(fakeWs.getActiveKeys()).toEqual(["CON.F.US.MES.H26|405m"]);

      unmount();
      expect(fakeWs.getActiveKeys()).toEqual([]);
    } finally {
      vi.useRealTimers();
      useReplayStore.getState().reset();
      useAgentStore.getState().reset();
      useChartSettingsStore.getState().reset();
    }
  });

  it("prioritizes ordinary chart pane subscriptions under cap=16 and degrades refused off-pane streams cleanly", async () => {
    /**
     * Contract:
     * 1. When activeChartPaneSubscriptionCount = 14 (offPaneBudget = max(0, 16 - 14 - 2) = 0),
     *    ordinary chart pane WS subscription stays intact and zero off-pane MTF subs are attempted.
     * 2. When server sends WS error while an off-pane subscription is awaiting ACK, the refused
     *    off-pane stream is unsubscribed cleanly without error loops while ordinary chart subs stay intact.
     * Defect caught: Off-pane MTF subscriptions starving ordinary chart pane feeds or retrying in a loop.
     */
    const t0 = 1700000000;
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "405m",
      start_time: t0,
      end_time: t0,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [makeBar(t0, 5000)],
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const tmInd: AgentActiveIndicator = {
      indicator_id: "tm-cap",
      name: "TM Cap",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-tm-cap",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    };

    // Part A: 14 active chart pane streams across layout -> offPaneBudget = 0
    const manyTfs = [
      "1m",
      "5m",
      "15m",
      "45m",
      "1h",
      "135m",
      "4h",
      "405m",
      "1d",
      "1m",
      "5m",
      "15m",
      "45m",
      "1h",
    ];
    const manySyms: RootSymbol[] = [
      "MES",
      "MES",
      "MES",
      "MES",
      "MES",
      "MES",
      "MES",
      "MES",
      "MES",
      "MNQ",
      "MNQ",
      "MNQ",
      "MNQ",
      "MNQ",
    ];
    expect(MAX_WS_SUBSCRIPTIONS_PER_CLIENT).toBe(16);
    useLayoutStore.setState({
      activeLayout: {
        ...SAMPLE_LAYOUT,
        panes: manyTfs.map((tf, idx) => ({
          pane_id: idx === 0 ? "pane-1" : `pane-${idx + 1}`,
          root_symbol: idx === 0 ? "MES" : manySyms[idx]!,
          timeframe: idx === 0 ? "405m" : tf,
          live_mode: false,
          playback_mode: "live",
        })),
      },
    });
    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
      indicatorsByPane: { "pane-1": [tmInd] },
    });

    const cappedWs = createInteractiveMtfWsClient();
    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };
    const renderedA = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={cappedWs.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
    });
    expect(cappedWs.getActiveKeys()).toEqual(["CON.F.US.MES.H26|405m"]);
    renderedA.unmount();

    // Part B: Server error refusal while awaiting ACK degrades refused off-pane stream cleanly
    useLayoutStore.setState({ activeLayout: null });
    const refusedWs = createInteractiveMtfWsClient();
    const renderedB = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={refusedWs.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
    });
    expect(refusedWs.getActiveKeys().sort()).toEqual([
      "CON.F.US.MES.H26|135m",
      "CON.F.US.MES.H26|15m",
      "CON.F.US.MES.H26|405m",
      "CON.F.US.MES.H26|45m",
    ]);

    const subCallsBeforeRefusal = refusedWs.subscribeCalls.length;
    await act(async () => {
      refusedWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "405m",
      });
      refusedWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "135m",
      });
      refusedWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "45m",
      });
      // 15m is still awaiting ACK -> server error refuses 15m
      refusedWs.emitError({
        type: "error",
        detail: "Subscription limit exceeded (maximum 16 per client)",
      });
      await Promise.resolve();
    });

    expect(refusedWs.getActiveKeys().sort()).toEqual([
      "CON.F.US.MES.H26|135m",
      "CON.F.US.MES.H26|405m",
      "CON.F.US.MES.H26|45m",
    ]);
    // No retry storm after refusal
    expect(refusedWs.subscribeCalls.length).toBe(subCallsBeforeRefusal);

    renderedB.unmount();
    expect(refusedWs.getActiveKeys()).toEqual([]);
  });

  it("exposes MTF defaults in AGENT_RULE_PRESETS.trend_magic and toggles TM Table from AgentPanel across eligible visible panes", async () => {
    /**
     * Contract:
     * 1. AGENT_RULE_PRESETS.trend_magic includes show_mtf_table=true, mtf_table_position="top_right",
     *    and mtf_timeframes=["405m", "135m", "45m", "15m"].
     * 2. AgentPanel renders TM Table: On/Off in .backtest-toggles shared with useChartSettingsStore;
     *    toggling Off -> On increments mtfDemandGen and triggers table_shown GET refresh only on
     *    visible panes with an eligible Trend Magic indicator.
     * Defect caught: Missing MTF fields on trend_magic preset, unwired AgentPanel TM Table toggle,
     * or missed multi-pane refresh when toggling back On.
     */
    expect(AGENT_RULE_PRESETS.trend_magic.indicator_id).toBe("agent-trend-magic-20-5");
    expect(AGENT_RULE_PRESETS.trend_magic.detection_rule).toMatchObject({
      kind: "trend_magic",
      show_mtf_table: true,
      mtf_table_position: "top_right",
      mtf_timeframes: ["405m", "135m", "45m", "15m"],
    });

    const mkTm = (id: string, eligible: boolean): AgentActiveIndicator => ({
      indicator_id: id,
      name: id,
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: `dig-${id}`,
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000500,
      mtf_table_spec: {
        eligible,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    });
    const emaInd: AgentActiveIndicator = {
      indicator_id: "agent-ema-20",
      name: "EMA (20)",
      tier: "rule_spec",
      detection_kind: "ema",
      spec_digest: "dig-ema",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000500,
      outputs: { lines: [], markers: [], boxes: [] },
    };

    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "405m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [],
    };
    const pane2 = { ...pane1, pane_id: "pane-2", root_symbol: "MNQ" as const, contract_id: "CON.F.US.MNQ.H26" };
    const pane3 = { ...pane1, pane_id: "pane-3" };

    useAgentStore.setState({
      isOpen: true,
      workspaceContext: {
        workspace_id: "default",
        context_revision: 2,
        active_pane_id: "pane-1",
        active_pane: pane1,
        panes: [pane1, pane2, pane3],
        updated_at_utc: 1700000500,
      },
      indicatorsByPane: {
        "pane-1": [mkTm("tm-1", true)],
        "pane-2": [mkTm("tm-2", true)],
        "pane-3": [emaInd],
        "pane-hidden": [mkTm("tm-hidden", true)],
      },
      indicatorScopeByPane: {
        "pane-1": "MES|CON.F.US.MES.H26|405m|0",
        "pane-2": "MNQ|CON.F.US.MNQ.H26|405m|0",
        "pane-3": "MES|CON.F.US.MES.H26|405m|0",
        "pane-hidden": "MES|CON.F.US.MES.H26|405m|0",
      },
    });

    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 2,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [],
    });

    const { container, unmount } = render(
      <AgentPanel
        activeTarget={TARGET_PANE_1}
        activeDrawingScope={{
          symbol: "MES",
          contractId: "CON.F.US.MES.H26",
          paneId: "pane-1",
        }}
        statusData={{ connected: true, live: false, agent: { enabled: true, custom_code_enabled: false } }}
      />,
    );

    const togglesRow = container.querySelector(".backtest-toggles") as HTMLElement;
    const tmBtn = within(togglesRow).getByRole("button", { name: "TM Table: On" });
    expect(tmBtn.getAttribute("aria-pressed")).toBe("true");

    const genBefore = getPaneMtfDemandGen("pane-1");
    await act(async () => {
      fireEvent.click(tmBtn);
      await Promise.resolve();
    });
    expect(useChartSettingsStore.getState().trendMagicTableVisible).toBe(false);
    expect(tmBtn.textContent).toBe("TM Table: Off");
    expect(tmBtn.getAttribute("aria-pressed")).toBe("false");
    expect(getPaneMtfDemandGen("pane-1")).toBeGreaterThan(genBefore);
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    const genWhileOff = getPaneMtfDemandGen("pane-1");
    await act(async () => {
      fireEvent.click(tmBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useChartSettingsStore.getState().trendMagicTableVisible).toBe(true);
    expect(tmBtn.textContent).toBe("TM Table: On");
    expect(getPaneMtfDemandGen("pane-1")).toBeGreaterThan(genWhileOff);

    const refreshedPaneIds = fetchAgentIndicatorsMock.mock.calls
      .map(([params]) => params?.pane_id)
      .sort();
    expect(refreshedPaneIds).toEqual(["pane-1", "pane-2"]);

    unmount();
    useChartSettingsStore.getState().reset();
  });

  it("refreshes MTF table when WS agent_indicators_update delivers eligible Trend Magic without tables (P1-03)", async () => {
    /**
     * Contract:
     * When another tab applies an eligible Trend Magic indicator and WS broadcasts capability-only
     * agent_indicators_update (no outputs.tables) while trendMagicTableVisible=true,
     * applyWsIndicatorsUpdate triggers a guarded refresh to populate table rows.
     * Defect caught: Receiving tab left with blank Trend Magic MTF table until next live bar.
     */
    const t0 = 1700000000;
    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "405m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [],
    };
    const tmCapabilityOnly: AgentActiveIndicator = {
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic (20, 5, 1.0)",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-ws-mtf",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    };
    const tmWithTable: AgentActiveIndicator = {
      ...tmCapabilityOnly,
      outputs: {
        lines: [],
        markers: [],
        boxes: [],
        tables: [
          {
            id: "tm-mtf-table",
            indicator_id: "agent-trend-magic-20-5",
            kind: "trend_magic_mtf",
            position: "top_right",
            playback_mode: "live",
            contract_id: "CON.F.US.MES.H26",
            live_mode: false,
            pane_timeframe: "405m",
            replay_cursor_time: null,
            replay_cutoff_utc: null,
            as_of_time: t0,
            rows: [
              {
                timeframe: "405m",
                level: 5005.5,
                is_bull: true,
                direction: "bull",
                bar_time: t0,
                bar_close_time: t0 + 24300,
                is_forming: true,
                status: "ok",
              },
            ],
          },
        ],
      },
    };

    useChartSettingsStore.getState().setTrendMagicTableVisible(true);
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        context_revision: 1,
        active_pane_id: "pane-1",
        active_pane: pane1,
        panes: [pane1],
        updated_at_utc: t0,
      },
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
    });

    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 2,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [tmWithTable],
    });

    await act(async () => {
      useAgentStore.getState().applyWsIndicatorsUpdate({
        type: "agent_indicators_update",
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 2,
        indicators: [tmCapabilityOnly],
      });
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);
    useChartSettingsStore.getState().reset();
  });

  it("retries pending table_shown GET when an in-flight include_mtf_table=false GET rejects (P1-02)", async () => {
    /**
     * Contract:
     * When an Off-state GET (include_mtf_table=false) is in flight, toggling trendMagicTableVisible=true
     * sets paneIndicatorsPendingReload; if the Off-state GET rejects with a 500/network error,
     * loadPaneIndicators immediately continues to run the pending table_shown GET and populates tables.
     * Defect caught: Failed Off-state GET clearing paneIndicatorsPendingReload and leaving MTF table blank.
     */
    const t0 = 1700000000;
    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "405m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [],
    };
    const tmWithTable: AgentActiveIndicator = {
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic (20, 5, 1.0)",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-retry-mtf",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [],
        markers: [],
        boxes: [],
        tables: [
          {
            id: "tm-mtf-table",
            indicator_id: "agent-trend-magic-20-5",
            kind: "trend_magic_mtf",
            position: "top_right",
            playback_mode: "live",
            contract_id: "CON.F.US.MES.H26",
            live_mode: false,
            pane_timeframe: "405m",
            replay_cursor_time: null,
            replay_cutoff_utc: null,
            as_of_time: t0,
            rows: [
              {
                timeframe: "405m",
                level: 5001.25,
                is_bull: true,
                direction: "bull",
                bar_time: t0,
                bar_close_time: t0 + 24300,
                is_forming: true,
                status: "ok",
              },
            ],
          },
        ],
      },
    };

    useChartSettingsStore.getState().setTrendMagicTableVisible(false);
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        context_revision: 1,
        active_pane_id: "pane-1",
        active_pane: pane1,
        panes: [pane1],
        updated_at_utc: t0,
      },
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
      indicatorsByPane: {
        "pane-1": [{ ...tmWithTable, outputs: { lines: [], markers: [], boxes: [] } }],
      },
    });

    const offGetDeferred = createDeferred<AgentIndicatorsListResponse>();
    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock
      .mockReturnValueOnce(offGetDeferred.promise)
      .mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        indicators: [tmWithTable],
      });

    const loadPromise = useAgentStore.getState().loadPaneIndicators("pane-1");
    await Promise.resolve();
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock.mock.calls[0]?.[0]).toMatchObject({
      include_mtf_table: false,
    });

    // User enables TM Table while Off-state GET is still pending, then Off-state GET fails with 500
    useChartSettingsStore.getState().setTrendMagicTableVisible(true);
    offGetDeferred.reject(new ApiError(500, "Internal Server Error"));

    await loadPromise;
    await Promise.resolve();
    await Promise.resolve();

    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(2);
    expect(fetchAgentIndicatorsMock.mock.calls[1]?.[0]?.include_mtf_table).not.toBe(false);
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.[0]?.outputs.tables,
    ).toHaveLength(1);
    useChartSettingsStore.getState().reset();
  });

  it("isolates WS subscription-limit error to a single pending off-pane stream across multiple panes (P1-04)", async () => {
    /**
     * Contract:
     * When two mounted ChartPanes share one wsClient and both have pending off-pane MTF ACKs,
     * a single subscription-limit WS error pops ONLY the single most-recent pending entry and
     * leaves the other pane's off-pane subscription active and responsive to bar_update.
     * Defect caught: Every mounted pane popping its own pendingAckOrder on one broadcast error.
     */
    const t0 = 1700000000;
    fetchBarsMock.mockImplementation(async (params) => ({
      provider: "topstepx",
      live: false,
      contract_id: params.contract_id,
      root_symbol: params.contract_id.includes("MNQ") ? "MNQ" : "MES",
      timeframe: params.timeframe,
      start_time: t0,
      end_time: t0,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [makeBar(t0, 5000)],
    }));
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const mkTm = (id: string, mtfTf: string): AgentActiveIndicator => ({
      indicator_id: id,
      name: id,
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: `dig-${id}`,
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", mtfTf],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    });

    const tm1 = mkTm("tm-p1", "15m");
    const tm2 = mkTm("tm-p2", "5m");

    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock.mockImplementation(async (params) => ({
      workspace_id: "default",
      pane_id: params?.pane_id ?? "pane-1",
      context_revision: 1,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: params?.pane_id === "pane-2" ? [tm2] : [tm1],
    }));

    useAgentStore.setState({
      indicatorScopeByPane: {
        "pane-1": "MES|CON.F.US.MES.H26|405m|0",
        "pane-2": "MNQ|CON.F.US.MNQ.H26|405m|0",
      },
      indicatorsByPane: {
        "pane-1": [tm1],
        "pane-2": [tm2],
      },
    });

    const sharedWs = createInteractiveMtfWsClient();
    const coordinator = new PaneFetchCoordinator();
    const pane1Cfg: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };
    const pane2Cfg: PaneConfig = {
      pane_id: "pane-2",
      root_symbol: "MNQ",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <div>
        <ChartPane
          pane={pane1Cfg}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={sharedWs.client}
          coordinator={coordinator}
        />
        <ChartPane
          pane={pane2Cfg}
          contractId="CON.F.US.MNQ.H26"
          activeFeedLive={false}
          wsClient={sharedWs.client}
          coordinator={coordinator}
        />
      </div>,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(sharedWs.getActiveKeys().sort()).toEqual([
      "CON.F.US.MES.H26|15m",
      "CON.F.US.MES.H26|405m",
      "CON.F.US.MNQ.H26|405m",
      "CON.F.US.MNQ.H26|5m",
    ]);

    // When pane-2 mounts and bumps ordinarySubVersion, pane-1 cleans up (marking MES|15m #1
    // cancelled=true without splicing) and re-subscribes MES|15m #3, so the wire FIFO queue
    // holds [MES|15m #1 (cancelled), MNQ|5m #2, MES|15m #3].
    // First error is absorbed by cancelled MES|15m #1 leaving all 4 streams active;
    // second error refuses MNQ|5m #2 while surviving MES|15m #3 still refreshes pane-1.
    await act(async () => {
      sharedWs.emitError({
        type: "error",
        detail: "Subscription limit exceeded (maximum 16 per client)",
      });
      await Promise.resolve();
    });
    expect(sharedWs.getActiveKeys().sort()).toEqual([
      "CON.F.US.MES.H26|15m",
      "CON.F.US.MES.H26|405m",
      "CON.F.US.MNQ.H26|405m",
      "CON.F.US.MNQ.H26|5m",
    ]);

    await act(async () => {
      sharedWs.emitError({
        type: "error",
        detail: "Subscription limit exceeded (maximum 16 per client)",
      });
      await Promise.resolve();
    });

    expect(sharedWs.getActiveKeys().sort()).toEqual([
      "CON.F.US.MES.H26|15m",
      "CON.F.US.MES.H26|405m",
      "CON.F.US.MNQ.H26|405m",
    ]);

    // Refused MNQ|5m no longer triggers off-pane refresh; surviving MES|15m triggers pane-1 refresh
    fetchAgentIndicatorsMock.mockClear();
    await act(async () => {
      sharedWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MNQ.H26",
        timeframe: "5m",
        live_mode: false,
        is_recovered_historical: false,
        recovery_tag: null,
        bar: {
          time: t0 + 300,
          open: 21000,
          high: 21010,
          low: 20995,
          close: 21008,
          volume: 100,
          is_closed: true,
        },
      });
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    await act(async () => {
      sharedWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
        live_mode: false,
        is_recovered_historical: false,
        recovery_tag: null,
        bar: {
          time: t0 + 900,
          open: 5000,
          high: 5005,
          low: 4998,
          close: 5004,
          volume: 100,
          is_closed: true,
        },
      });
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    expect(fetchAgentIndicatorsMock.mock.calls[0]?.[0]?.pane_id).toBe("pane-1");

    view.unmount();
    expect(sharedWs.getActiveKeys()).toEqual([]);
    useChartSettingsStore.getState().reset();
  });

  it("commits Trend Magic line and mtf_table_spec with tables stripped when trendMagicTableVisible flips true -> false mid-GET (P1-02)", async () => {
    /**
     * Contract:
     * When initial GET /api/agent/indicators starts with default trendMagicTableVisible=true and
     * hydrateFromServer() sets trendMagicTableVisible=false while that GET is in flight,
     * resolving the GET commits lines/markers/boxes and mtf_table_spec with outputs.tables stripped
     * (so chart lines and TM Table: Off button hydrate cleanly without discarding the response).
     * Defect caught: Initial hydration dropping Trend Magic chart line and TM Table: Off toggle
     * when persisted trend_magic_table_visible=false arrives mid-flight.
     */
    const t0 = 1700000000;
    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "405m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [],
    };
    const tmWithLineAndTable: AgentActiveIndicator = {
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic (20, 5, 1.0)",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-hydrate-off",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [
          {
            id: "tm-line",
            name: "Trend Magic",
            kind: "trend_magic",
            pane: "main",
            color: "#2962ff",
            points: [{ time: t0, value: 5002.5 }],
          },
        ],
        markers: [],
        boxes: [],
        tables: [
          {
            id: "tm-mtf-table",
            indicator_id: "agent-trend-magic-20-5",
            kind: "trend_magic_mtf",
            position: "top_right",
            playback_mode: "live",
            contract_id: "CON.F.US.MES.H26",
            live_mode: false,
            pane_timeframe: "405m",
            replay_cursor_time: null,
            replay_cutoff_utc: null,
            as_of_time: t0,
            rows: [
              {
                timeframe: "405m",
                level: 5002.5,
                is_bull: true,
                direction: "bull",
                bar_time: t0,
                bar_close_time: t0 + 24300,
                is_forming: true,
                status: "ok",
              },
            ],
          },
        ],
      },
    };

    useChartSettingsStore.getState().setTrendMagicTableVisible(true);
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        context_revision: 1,
        active_pane_id: "pane-1",
        active_pane: pane1,
        panes: [pane1],
        updated_at_utc: t0,
      },
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
    });

    const deferredGet = createDeferred<AgentIndicatorsListResponse>();
    fetchAgentIndicatorsMock.mockReset();
    fetchAgentIndicatorsMock.mockReturnValueOnce(deferredGet.promise);

    const loadPromise = useAgentStore.getState().loadPaneIndicators("pane-1");
    await Promise.resolve();

    // Simulate hydrateFromServer flipping trendMagicTableVisible false while initial GET is in flight
    useChartSettingsStore.getState().setTrendMagicTableVisible(false);

    deferredGet.resolve({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 1,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [tmWithLineAndTable],
    });
    const committed = await loadPromise;

    expect(committed).toHaveLength(1);
    const paneInds = useAgentStore.getState().indicatorsByPane["pane-1"] ?? [];
    expect(paneInds).toHaveLength(1);
    expect(paneInds[0]!.mtf_table_spec?.eligible).toBe(true);
    expect(paneInds[0]!.outputs.lines).toHaveLength(1);
    expect(paneInds[0]!.outputs.tables).toBeUndefined();
    useChartSettingsStore.getState().reset();
  });

  it("suppresses mismatched or leftover replay MTF tables when replayCursorTime is null (P1-04)", async () => {
    /**
     * Contract:
     * When replayCursorTime === null (live mode / after exiting replay), ChartPane filters out
     * any trend_magic_mtf table whose pane_timeframe, contract_id, live_mode, playback_mode, or
     * replay_cutoff_utc/replay_cursor_time does not match the active live pane, while retaining
     * the Trend Magic chart line.
     * Defect caught: Stale timeframe or leftover replay MTF tables rendering on the first frame
     * after switching timeframe or exiting replay.
     */
    const t0 = 1700000000;
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "405m",
      start_time: t0,
      end_time: t0,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [makeBar(t0, 5000)],
    });
    fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

    const staleTfTable: AgentIndicatorTable = {
      id: "tm-stale-tf",
      indicator_id: "agent-trend-magic-20-5",
      kind: "trend_magic_mtf",
      position: "top_right",
      playback_mode: "live",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      pane_timeframe: "15m",
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      as_of_time: t0,
      rows: [
        {
          timeframe: "405m",
          level: 5001,
          is_bull: true,
          direction: "bull",
          bar_time: t0,
          bar_close_time: t0 + 24300,
          is_forming: true,
          status: "ok",
        },
      ],
    };
    const leftoverReplayTable: AgentIndicatorTable = {
      ...staleTfTable,
      id: "tm-leftover-replay",
      pane_timeframe: "405m",
      playback_mode: "replay",
      replay_cursor_time: t0,
      replay_cutoff_utc: t0 + 24300,
    };
    const tmInd: AgentActiveIndicator = {
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic (20, 5, 1.0)",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-stale-live",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: t0,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "15m"],
      },
      outputs: {
        lines: [
          {
            id: "tm-line",
            name: "Trend Magic",
            kind: "trend_magic",
            pane: "main",
            color: "#2962ff",
            points: [{ time: t0, value: 5001 }],
          },
        ],
        markers: [],
        boxes: [],
        tables: [staleTfTable, leftoverReplayTable],
      },
    };

    useChartSettingsStore.getState().setTrendMagicTableVisible(true);
    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
      indicatorsByPane: { "pane-1": [tmInd] },
    });

    const wsFake = createInteractiveMtfWsClient();
    const view = render(
      <ChartPane
        pane={{
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "405m",
          live_mode: false,
          playback_mode: "live",
        }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(
      screen.queryByRole("table", { name: "Trend Magic Multi-Timeframe Table" }),
    ).toBeNull();
    expect(lineSetData).toHaveBeenCalledWith(
      expect.arrayContaining([expect.objectContaining({ time: t0, value: 5001 })]),
    );

    view.unmount();
    useChartSettingsStore.getState().reset();
  });

  it("skips pending ACK queuing on ref-counted MarketWsClient reuse so server refusal targets the newly sent frame (P1-03, P2-003)", async () => {
    /**
     * Contract:
     * When 15m is already subscribed and ACKed on a real MarketWsClient, mounting a ChartPane
     * that re-uses 15m (no subscribe frame sent) and sends a new subscribe frame for 45m
     * only enqueues 45m in the pending ACK queue; a server subscription-limit error refuses 45m
     * while leaving 15m active.
     * Defect caught: Ref-counted duplicate subscribe() pushing phantom entries into pending ACK
     * queue and causing server errors to drop the wrong stream.
     */
    class FakeTransportWs {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      static instances: FakeTransportWs[] = [];
      readyState = FakeTransportWs.CONNECTING;
      readonly url: string;
      readonly sentFrames: Array<Record<string, unknown>> = [];
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor(url: string) {
        this.url = url;
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, listener: (ev: unknown) => void): void {
        let bucket = this.listeners.get(type);
        if (bucket === undefined) {
          bucket = new Set();
          this.listeners.set(type, bucket);
        }
        bucket.add(listener);
      }

      send(data: string): void {
        this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
      }

      close(): void {
        this.readyState = FakeTransportWs.CLOSED;
      }

      emitOpen(): void {
        this.readyState = FakeTransportWs.OPEN;
        for (const fn of this.listeners.get("open") ?? []) {
          fn({});
        }
      }

      emitMessage(payload: unknown): void {
        for (const fn of this.listeners.get("message") ?? []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.stubGlobal("WebSocket", FakeTransportWs);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock = FakeTransportWs.instances[0]!;
      sock.emitOpen();

      // Pre-subscribe & ACK 15m (simulating another pane holding 15m)
      const releasePre15m = realWs.subscribe("CON.F.US.MES.H26", "15m");
      sock.emitMessage({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
      });
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "15m")).toBe(true);
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "45m")).toBe(false);

      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-refcount",
        name: "TM Refcount",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-refcount",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "15m", "45m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };

      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-1": [tmInd] },
      });

      const sentCountBeforePane = sock.sentFrames.length;
      const view = render(
        <ChartPane
          pane={{
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      // Only 405m and 45m sent new subscribe frames; 15m was ref-counted without sending a frame
      const newSubscribeTfs = sock.sentFrames
        .slice(sentCountBeforePane)
        .filter((f) => f.type === "subscribe")
        .map((f) => f.timeframe);
      expect(newSubscribeTfs).toEqual(["405m", "45m"]);

      // ACK 405m, then reject the pending 45m frame with subscription-limit error
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        sock.emitMessage({
          type: "error",
          detail: "Subscription limit exceeded (maximum 16 per client)",
        });
        await Promise.resolve();
      });

      // 45m must be refused & unsubscribed, while 15m remains active
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "45m")).toBe(false);
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "15m")).toBe(true);
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "405m")).toBe(true);

      view.unmount();
      releasePre15m();
      realWs.disconnect();
    } finally {
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("preserves another pane's MTF subscription when an unmounted pane's delayed refusal arrives (P1-001, P2-R06-001)", async () => {
    /**
     * Contract:
     * When Pane A unmounts while its MTF subscribe frame is still in flight and a delayed
     * server error later arrives for Pane A's wire slot, the error consumes Pane A's slot
     * safely without touching Pane B's active pending slot or MTF stream.
     * Defect caught: Unmount splicing pending FIFO entries or clobbering Pane B's handler.
     */
    class FakeTransportWs {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      static instances: FakeTransportWs[] = [];
      readyState = FakeTransportWs.CONNECTING;
      readonly url: string;
      readonly sentFrames: Array<Record<string, unknown>> = [];
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor(url: string) {
        this.url = url;
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, listener: (ev: unknown) => void): void {
        let bucket = this.listeners.get(type);
        if (bucket === undefined) {
          bucket = new Set();
          this.listeners.set(type, bucket);
        }
        bucket.add(listener);
      }

      send(data: string): void {
        this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
      }

      close(): void {
        this.readyState = FakeTransportWs.CLOSED;
      }

      emitOpen(): void {
        this.readyState = FakeTransportWs.OPEN;
        for (const fn of this.listeners.get("open") ?? []) {
          fn({});
        }
      }

      emitMessage(payload: unknown): void {
        for (const fn of this.listeners.get("message") ?? []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.stubGlobal("WebSocket", FakeTransportWs);
    const refreshSpy = vi
      .spyOn(useAgentStore.getState(), "requestPaneIndicatorsRefresh")
      .mockResolvedValue(null);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock = FakeTransportWs.instances[0]!;
      sock.emitOpen();

      const paneAInd: AgentActiveIndicator = {
        indicator_id: "tm-a",
        name: "TM A",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-a",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "15m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };
      const paneBInd: AgentActiveIndicator = {
        ...paneAInd,
        indicator_id: "tm-b",
        name: "TM B",
        spec_digest: "dig-b",
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["135m", "45m"],
        },
      };

      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: {
          "pane-a": "MES|CON.F.US.MES.H26|405m|0",
          "pane-b": "MES|CON.F.US.MES.H26|135m|0",
        },
        indicatorsByPane: {
          "pane-a": [paneAInd],
          "pane-b": [paneBInd],
        },
      });

      const viewA = render(
        <ChartPane
          pane={{
            pane_id: "pane-a",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        await Promise.resolve();
      });

      const viewB = render(
        <ChartPane
          pane={{
            pane_id: "pane-b",
            root_symbol: "MES",
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "135m",
        });
        await Promise.resolve();
      });

      // Unmount Pane A while 15m (Pane A) and 45m (Pane B) are both awaiting server reply
      viewA.unmount();

      // Delayed error arrives for Pane A's 15m frame, then ACK arrives for Pane B's 45m frame
      await act(async () => {
        sock.emitMessage({
          type: "error",
          detail: "Subscription limit exceeded (maximum 16 per client)",
        });
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "45m",
        });
        await Promise.resolve();
      });

      expect(realWs.hasSubscription("CON.F.US.MES.H26", "45m")).toBe(true);
      await act(async () => {
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "45m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: {
            time: t0 + 2700,
            open: 5000,
            high: 5005,
            low: 4999,
            close: 5004,
            volume: 100,
            is_closed: true,
          },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-b", { reason: "mtf_boundary" });

      viewB.unmount();
      realWs.disconnect();
    } finally {
      refreshSpy.mockRestore();
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("clears pending ACK slots on disconnect and refuses re-subscribed MTF stream on reconnect socket (P1-002)", async () => {
    /**
     * Contract:
     * When the WebSocket disconnects and reconnects across two sockets, stale un-ACKed slots
     * from socket 1 are cleared and socket 2's re-sent subscribe frames are tracked in FIFO order
     * so a subscription-limit error on socket 2 refuses the MTF stream.
     * Defect caught: Reconnect re-subscribes missing from pending ACK queue or stale slots
     * misaligning socket 2 errors.
     */
    class FakeTransportWs {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      static instances: FakeTransportWs[] = [];
      readyState = FakeTransportWs.CONNECTING;
      readonly url: string;
      readonly sentFrames: Array<Record<string, unknown>> = [];
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor(url: string) {
        this.url = url;
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, listener: (ev: unknown) => void): void {
        let bucket = this.listeners.get(type);
        if (bucket === undefined) {
          bucket = new Set();
          this.listeners.set(type, bucket);
        }
        bucket.add(listener);
      }

      send(data: string): void {
        this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
      }

      close(): void {
        this.readyState = FakeTransportWs.CLOSED;
      }

      emitOpen(): void {
        this.readyState = FakeTransportWs.OPEN;
        for (const fn of this.listeners.get("open") ?? []) {
          fn({});
        }
      }

      emitMessage(payload: unknown): void {
        for (const fn of this.listeners.get("message") ?? []) {
          fn({ data: JSON.stringify(payload) });
        }
      }

      emitClose(code = 1006, reason = "network_drop"): void {
        this.readyState = FakeTransportWs.CLOSED;
        for (const fn of this.listeners.get("close") ?? []) {
          fn({ code, reason });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeTransportWs);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock1 = FakeTransportWs.instances[0]!;
      sock1.emitOpen();

      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-reconn",
        name: "TM Reconnect",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-reconn",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "45m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };

      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-1": [tmInd] },
      });

      const view = render(
        <ChartPane
          pane={{
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      // ACK only 405m on socket 1; leave 45m pending when socket 1 drops
      await act(async () => {
        sock1.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        sock1.emitClose(1006, "network_drop");
      });

      await act(async () => {
        vi.advanceTimersByTime(1_000);
      });
      const sock2 = FakeTransportWs.instances[1]!;
      expect(sock2).toBeDefined();

      await act(async () => {
        sock2.emitOpen();
      });
      expect(
        sock2.sentFrames
          .filter((f) => f.type === "subscribe")
          .map((f) => f.timeframe),
      ).toEqual(["405m", "45m"]);

      // ACK 405m on socket 2, then refuse 45m on socket 2
      await act(async () => {
        sock2.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        sock2.emitMessage({
          type: "error",
          detail: "Subscription limit exceeded (maximum 16 per client)",
        });
        await Promise.resolve();
      });

      expect(realWs.hasSubscription("CON.F.US.MES.H26", "45m")).toBe(false);
      expect(realWs.hasSubscription("CON.F.US.MES.H26", "405m")).toBe(true);

      view.unmount();
      realWs.disconnect();
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("does not cancel a newly re-subscribed MTF stream when an unsubscribed same-key frame receives a delayed refusal (P1-R06-002)", async () => {
    /**
     * Contract:
     * When a pane unsubscribes an MTF stream (e.g. hides the TM table) while its subscribe
     * frame is still awaiting ACK, immediately re-subscribing the same key marks the prior
     * wire slot cancelled without splicing it; a delayed refusal error consumes the cancelled
     * slot cleanly while keeping the new subscription active.
     * Defect caught: Cancelled same-key wire frame's delayed error invoking the replacement
     * handler and killing the active MTF stream.
     */
    class FakeTransportWs {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      static instances: FakeTransportWs[] = [];
      readyState = FakeTransportWs.CONNECTING;
      readonly url: string;
      readonly sentFrames: Array<Record<string, unknown>> = [];
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor(url: string) {
        this.url = url;
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, listener: (ev: unknown) => void): void {
        let bucket = this.listeners.get(type);
        if (bucket === undefined) {
          bucket = new Set();
          this.listeners.set(type, bucket);
        }
        bucket.add(listener);
      }

      send(data: string): void {
        this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
      }

      close(): void {
        this.readyState = FakeTransportWs.CLOSED;
      }

      emitOpen(): void {
        this.readyState = FakeTransportWs.OPEN;
        for (const fn of this.listeners.get("open") ?? []) {
          fn({});
        }
      }

      emitMessage(payload: unknown): void {
        for (const fn of this.listeners.get("message") ?? []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.stubGlobal("WebSocket", FakeTransportWs);
    const refreshSpy = vi
      .spyOn(useAgentStore.getState(), "requestPaneIndicatorsRefresh")
      .mockResolvedValue(null);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock = FakeTransportWs.instances[0]!;
      sock.emitOpen();

      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-resub",
        name: "TM Resub",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-resub",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "15m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };

      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-1": [tmInd] },
      });

      const view = render(
        <ChartPane
          pane={{
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      // ACK ordinary 405m, leaving 15m frame 1 pending
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        await Promise.resolve();
      });

      // Hide then immediately re-show TM table while frame 1 is still un-ACKed
      await act(async () => {
        useChartSettingsStore.getState().setTrendMagicTableVisible(false);
        await Promise.resolve();
      });
      await act(async () => {
        useChartSettingsStore.getState().setTrendMagicTableVisible(true);
        await Promise.resolve();
      });

      expect(
        sock.sentFrames.filter((f) => f.type === "subscribe" && f.timeframe === "15m"),
      ).toHaveLength(2);

      // Delayed error arrives for frame 1, followed by ACK for frame 2
      await act(async () => {
        sock.emitMessage({
          type: "error",
          detail: "Subscription limit exceeded (maximum 16 per client)",
        });
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
        });
        await Promise.resolve();
      });

      expect(realWs.hasSubscription("CON.F.US.MES.H26", "15m")).toBe(true);
      await act(async () => {
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "15m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: {
            time: t0 + 900,
            open: 5000,
            high: 5005,
            low: 4999,
            close: 5004,
            volume: 100,
            is_closed: true,
          },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-1", { reason: "mtf_boundary" });

      view.unmount();
      realWs.disconnect();
    } finally {
      refreshSpy.mockRestore();
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("retains pending wire slots across last-pane unmount until pending frames drain so delayed refusal does not hit replacement pane (P2-R06-001)", async () => {
    /**
     * Contract:
     * When the last mounted ChartPane unmounts while a subscribe frame is still pending
     * (activeRefs drops to 0), the tracker stays attached until pending drains. A replacement
     * pane mounting on the same MarketWsClient shares that tracker so the old pane's delayed
     * refusal error consumes the cancelled slot instead of refusing the replacement pane.
     * Defect caught: Disposing the tracker when activeRefs==0 while pending>0 and losing track
     * of the in-flight frame when a new pane mounts.
     */
    class FakeTransportWs {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      static instances: FakeTransportWs[] = [];
      readyState = FakeTransportWs.CONNECTING;
      readonly url: string;
      readonly sentFrames: Array<Record<string, unknown>> = [];
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor(url: string) {
        this.url = url;
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, listener: (ev: unknown) => void): void {
        let bucket = this.listeners.get(type);
        if (bucket === undefined) {
          bucket = new Set();
          this.listeners.set(type, bucket);
        }
        bucket.add(listener);
      }

      send(data: string): void {
        this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
      }

      close(): void {
        this.readyState = FakeTransportWs.CLOSED;
      }

      emitOpen(): void {
        this.readyState = FakeTransportWs.OPEN;
        for (const fn of this.listeners.get("open") ?? []) {
          fn({});
        }
      }

      emitMessage(payload: unknown): void {
        for (const fn of this.listeners.get("message") ?? []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.stubGlobal("WebSocket", FakeTransportWs);
    const refreshSpy = vi
      .spyOn(useAgentStore.getState(), "requestPaneIndicatorsRefresh")
      .mockResolvedValue(null);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock = FakeTransportWs.instances[0]!;
      sock.emitOpen();

      const mkTm = (id: string, mtfTfs: string[]): AgentActiveIndicator => ({
        indicator_id: id,
        name: id,
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: `dig-${id}`,
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: mtfTfs,
        },
        outputs: { lines: [], markers: [], boxes: [] },
      });

      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: {
          "pane-1": "MES|CON.F.US.MES.H26|405m|0",
          "pane-2": "MES|CON.F.US.MES.H26|135m|0",
        },
        indicatorsByPane: {
          "pane-1": [mkTm("tm-p1", ["405m", "15m"])],
          "pane-2": [mkTm("tm-p2", ["135m", "15m"])],
        },
      });

      const view1 = render(
        <ChartPane
          pane={{
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
        });
        await Promise.resolve();
      });

      // Unmount last pane while 15m frame is still pending on the wire
      view1.unmount();

      // Mount replacement pane on the same MarketWsClient and ACK its 135m ordinary sub
      const view2 = render(
        <ChartPane
          pane={{
            pane_id: "pane-2",
            root_symbol: "MES",
            timeframe: "135m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "135m",
        });
        await Promise.resolve();
      });

      // Delayed error for view1's 15m frame, then ACK for view2's 15m frame
      await act(async () => {
        sock.emitMessage({
          type: "error",
          detail: "Subscription limit exceeded (maximum 16 per client)",
        });
        sock.emitMessage({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
        });
        await Promise.resolve();
      });

      expect(realWs.hasSubscription("CON.F.US.MES.H26", "15m")).toBe(true);
      await act(async () => {
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "15m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: {
            time: t0 + 900,
            open: 5000,
            high: 5005,
            low: 4999,
            close: 5004,
            volume: 100,
            is_closed: true,
          },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-2", { reason: "mtf_boundary" });

      view2.unmount();
      realWs.disconnect();
    } finally {
      refreshSpy.mockRestore();
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("suppresses forming_tick MTF refreshes while feed_state is RECOVERING or DISCONNECTED and resumes on LIVE", async () => {
    /**
     * Contract:
     * 1. While feed_state is RECOVERING or DISCONNECTED, neither on-pane bar_update nor off-pane
     *    MTF bar_update with is_closed=false triggers requestPaneIndicatorsRefresh(..., { reason: "forming_tick" }).
     * 2. Scanner-only feed_status messages without feed_state do not clear RECOVERING suppression,
     *    and is_closed=true (bar_close / mtf_boundary) still triggers normally.
     * 3. Once feed_state transitions to LIVE, forming_tick refreshes resume on both handlers.
     * Defect caught: Continuous forming_tick MTF refreshes during SignalR RECOVERING/DISCONNECTED
     * saturating the backend event loop.
     */
    const refreshSpy = vi
      .spyOn(useAgentStore.getState(), "requestPaneIndicatorsRefresh")
      .mockResolvedValue(null);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));
      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-405-feed-guard",
        name: "TM 405 Feed Guard",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-tm-405-feed-guard",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "15m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-1": [tmInd] },
      });

      const fakeWs = createInteractiveMtfWsClient();
      const { unmount } = render(
        <ChartPane
          pane={{
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      refreshSpy.mockClear();

      // Transition to RECOVERING: forming_tick must be suppressed on both on-pane and off-pane
      await act(async () => {
        fakeWs.emitFeedStatus({ type: "feed_status", feed_state: "RECOVERING" });
        // Scanner-only feed_status without feed_state must not clear RECOVERING
        fakeWs.emitFeedStatus({ type: "feed_status" });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: false },
        });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: false },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).not.toHaveBeenCalledWith("pane-1", { reason: "forming_tick" });

      // Closed bars (bar_close / mtf_boundary) still refresh while RECOVERING
      await act(async () => {
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5003, low: 4999, close: 5002, volume: 20, is_closed: true },
        });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5003, low: 4999, close: 5002, volume: 20, is_closed: true },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-1", { reason: "bar_close" });
      expect(refreshSpy).toHaveBeenCalledWith("pane-1", { reason: "mtf_boundary" });

      // DISCONNECTED also suppresses forming_tick
      refreshSpy.mockClear();
      await act(async () => {
        fakeWs.emitFeedStatus({ type: "feed_status", feed_state: "DISCONNECTED" });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 48600, open: 5002, high: 5004, low: 5001, close: 5003, volume: 12, is_closed: false },
        });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 48600, open: 5002, high: 5004, low: 5001, close: 5003, volume: 12, is_closed: false },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).not.toHaveBeenCalled();

      // Transition back to LIVE: forming_tick resumes on both on-pane and off-pane
      await act(async () => {
        fakeWs.emitFeedStatus({ type: "feed_status", feed_state: "LIVE" });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "405m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 48600, open: 5002, high: 5005, low: 5001, close: 5004, volume: 15, is_closed: false },
        });
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          live_mode: false,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 48600, open: 5002, high: 5005, low: 5001, close: 5004, volume: 15, is_closed: false },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-1", { reason: "forming_tick" });
      expect(
        refreshSpy.mock.calls.filter(
          ([, opts]) => opts?.reason === "forming_tick",
        ),
      ).toHaveLength(2);

      unmount();
    } finally {
      refreshSpy.mockRestore();
      useChartSettingsStore.getState().reset();
    }
  });

  it("suppresses forming_tick on a late-mounted ChartPane when shared MarketWsClient already received RECOVERING", async () => {
    /**
     * Contract:
     * 1. When a real MarketWsClient receives feed_status="RECOVERING" BEFORE a new ChartPane mounts,
     *    the late-mounted ChartPane initializes feedStateRef from wsClient.getLastFeedState() and
     *    immediately suppresses forming_tick refreshes on both on-pane and off-pane bar_update.
     * 2. Once feed_status="LIVE" arrives, forming_tick refreshes resume; disconnect() resets state.
     * Defect caught: Late-mounted ChartPane initializing feedStateRef=null and firing forming_tick
     * refreshes during an already-active RECOVERING/DISCONNECTED feed state.
     */
    class FakeTransportWs {
      static instances: FakeTransportWs[] = [];
      static OPEN = 1;
      static CONNECTING = 0;
      readyState = 0;
      private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

      constructor() {
        FakeTransportWs.instances.push(this);
      }

      addEventListener(type: string, cb: (ev: unknown) => void) {
        let set = this.listeners.get(type);
        if (!set) {
          set = new Set();
          this.listeners.set(type, set);
        }
        set.add(cb);
      }

      send() {
        // no-op
      }

      close() {
        this.readyState = 3;
      }

      emitOpen() {
        this.readyState = 1;
        for (const cb of this.listeners.get("open") ?? []) {
          cb({});
        }
      }

      emitMessage(payload: unknown) {
        const data = JSON.stringify(payload);
        for (const cb of this.listeners.get("message") ?? []) {
          cb({ data });
        }
      }
    }

    FakeTransportWs.instances = [];
    vi.stubGlobal("WebSocket", FakeTransportWs);
    const refreshSpy = vi
      .spyOn(useAgentStore.getState(), "requestPaneIndicatorsRefresh")
      .mockResolvedValue(null);
    try {
      const t0 = 1700000000;
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "405m",
        start_time: t0,
        end_time: t0,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [makeBar(t0, 5000)],
      });
      fetchDrawingsMock.mockResolvedValue(makeScopeResponse([], 1, false, false));

      const realWs = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
      realWs.connect();
      const sock = FakeTransportWs.instances[0]!;
      sock.emitOpen();

      // Feed enters RECOVERING BEFORE the late ChartPane mounts
      sock.emitMessage({
        type: "feed_status",
        boot_id: "boot-late",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "RECOVERING",
        contracts: {
          "CON.F.US.MES.H26": {
            contract_id: "CON.F.US.MES.H26",
            live_mode: false,
            state: "RECOVERING",
          },
        },
      });

      const tmInd: AgentActiveIndicator = {
        indicator_id: "tm-late-pane",
        name: "TM Late Pane",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-tm-late-pane",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: t0,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m", "15m"],
        },
        outputs: { lines: [], markers: [], boxes: [] },
      };
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        indicatorScopeByPane: { "pane-late": "MES|CON.F.US.MES.H26|405m|0" },
        indicatorsByPane: { "pane-late": [tmInd] },
      });

      const view = render(
        <ChartPane
          pane={{
            pane_id: "pane-late",
            root_symbol: "MES",
            timeframe: "405m",
            live_mode: false,
            playback_mode: "live",
          }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={realWs}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      refreshSpy.mockClear();

      // Both on-pane (405m) and off-pane (15m) forming ticks must be suppressed immediately
      await act(async () => {
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: false },
        });
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "15m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: false },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).not.toHaveBeenCalledWith("pane-late", { reason: "forming_tick" });

      // Once LIVE arrives, forming_tick resumes
      await act(async () => {
        sock.emitMessage({
          type: "feed_status",
          boot_id: "boot-late",
          status_seq: 2,
          hub_connected: true,
          global_recovery_active: false,
          feed_state: "LIVE",
          contracts: {
            "CON.F.US.MES.H26": {
              contract_id: "CON.F.US.MES.H26",
              live_mode: false,
              state: "LIVE",
            },
          },
        });
        sock.emitMessage({
          type: "bar_update",
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: { time: t0 + 24300, open: 5000, high: 5003, low: 4999, close: 5002, volume: 15, is_closed: false },
        });
        await Promise.resolve();
      });
      expect(refreshSpy).toHaveBeenCalledWith("pane-late", { reason: "forming_tick" });

      view.unmount();
      realWs.disconnect();
      expect(realWs.getLastFeedState()).toBeNull();
    } finally {
      refreshSpy.mockRestore();
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });

  it("Packet 1A unified arbiter: enforces 2500ms cadence via /mtf-table, DEGRADED vs Replay isolation, late 503 fence, and token ordering preserving series identity", async () => {
    /**
     * Contract:
     * 1. MTF_FORMING_TICK_MIN_INTERVAL_MS is 2500ms and steady no-intrabar forming ticks route to fetchAgentMtfTable (0 full GETs).
     * 2. Live DEGRADED suppresses forming_tick trigger & pending timer fire while full/interactive loadPaneIndicators remains allowed;
     *    Replay mode (F08) never checks live feed health and continues applying replay-causal outputs.tables under DEGRADED/DISCONNECTED.
     * 3. Late 503 with requestDispatchSeq < lastAppliedTableDispatchSeq is discarded without marking tableCapacityStaleByPane.
     * 4. Same-revision table_snapshot_token enforces monotonic (context_revision, snapshot_order_id), adopts new boot_id, and table-only patches preserve outputs.lines/boxes/markers identity.
     * Defect caught: Baseline 1500ms cadence, full /indicators GETs on forming ticks, DEGRADED fall-through, Replay health leakage, late-503 clobber, and out-of-order token application.
     */
    expect(MTF_FORMING_TICK_MIN_INTERVAL_MS).toBe(2500);

    vi.useFakeTimers();
    const origLines = [
      {
        id: "tm-line-1",
        name: "Trend Magic",
        kind: "trend_magic",
        pane: "main",
        color: "#2962ff",
        points: [{ time: 1700000000, value: 5000 }],
      },
    ];
    const origMarkers = [
      {
        time: 1700000000,
        direction: "bullish" as const,
        position: "belowBar" as const,
        color: "#22c55e",
        shape: "arrowUp" as const,
        text: "TM",
      },
    ];
    const origBoxes = [
      {
        kind: "fvg" as const,
        direction: "bullish" as const,
        top: 5010,
        bottom: 4990,
        midpoint: 5000,
        start_time: 1700000000,
        end_time: 1700000900,
        color: "#22c55e",
      },
    ];
    const baseTable: AgentIndicatorTable = {
      id: "tm-tbl-arb-1",
      kind: "trend_magic_mtf",
      indicator_id: "tm-arb-1",
      position: "top_right",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      pane_timeframe: "135m",
      playback_mode: "live",
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      as_of_time: 1700000000,
      rows: [
        {
          timeframe: "405m",
          level: 5000,
          direction: "bull",
          is_bull: true,
          status: "ok",
          is_forming: false,
          bar_time: 1700000000,
          bar_close_time: 1700024300,
        },
      ],
    };
    const initialInd: AgentActiveIndicator = {
      indicator_id: "tm-arb-1",
      name: "Trend Magic",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-arb-1",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000000,
      mtf_table_spec: { eligible: true, default_position: "top_right", timeframes: ["405m", "135m", "45m", "15m"] },
      outputs: { lines: origLines, markers: origMarkers, boxes: origBoxes, tables: [baseTable] },
    };

    try {
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      const store = useAgentStore.getState() as unknown as Record<string, unknown>;
      expect(typeof store.setLiveFeedState).toBe("function");

      const livePaneCtx = {
        pane_id: "pane-1",
        root_symbol: "MES" as const,
        contract_id: "CON.F.US.MES.H26",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "live" as const,
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [],
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 5,
          updated_at_utc: 1700000000,
          active_pane: livePaneCtx,
          panes: [livePaneCtx],
        },
        contextRevision: 5,
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|135m|0" },
        indicatorsByPane: { "pane-1": [initialInd] },
      });

      fetchAgentIndicatorsMock.mockReset();
      fetchAgentMtfTableMock.mockReset();

      let resolveFirst503!: (val: AgentMtfTableResponse) => void;
      let rejectFirst503!: (err: unknown) => void;
      fetchAgentMtfTableMock
        .mockImplementationOnce(
          () =>
            new Promise((res, rej) => {
              resolveFirst503 = res;
              rejectFirst503 = rej;
            }),
        )
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 5,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-1", context_revision: 5, snapshot_order_id: 20 },
          status_by_indicator_id: { "tm-arb-1": "ok" },
          tables_by_indicator_id: {
            "tm-arb-1": [
              {
                ...baseTable,
                rows: [
                  {
                    timeframe: "405m",
                    level: 5020,
                    direction: "bull",
                    is_bull: true,
                    status: "ok",
                    is_forming: false,
                    bar_time: 1700000600,
                    bar_close_time: 1700024900,
                  },
                ],
              },
            ],
          },
        })
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 5,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-1", context_revision: 5, snapshot_order_id: 19 },
          status_by_indicator_id: { "tm-arb-1": "ok" },
          tables_by_indicator_id: {
            "tm-arb-1": [
              {
                ...baseTable,
                rows: [
                  {
                    timeframe: "405m",
                    level: 4999,
                    direction: "bear",
                    is_bull: false,
                    status: "ok",
                    is_forming: false,
                    bar_time: 1700000300,
                    bar_close_time: 1700024600,
                  },
                ],
              },
            ],
          },
        })
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 5,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-2", context_revision: 5, snapshot_order_id: 1 },
          status_by_indicator_id: { "tm-arb-1": "ok" },
          tables_by_indicator_id: {
            "tm-arb-1": [
              {
                ...baseTable,
                rows: [
                  {
                    timeframe: "405m",
                    level: 5030,
                    direction: "bull",
                    is_bull: true,
                    status: "ok",
                    is_forming: false,
                    bar_time: 1700000900,
                    bar_close_time: 1700025200,
                  },
                ],
              },
            ],
          },
        });

      const setLiveFeedState = store.setLiveFeedState as (state: string | null) => void;
      setLiveFeedState("LIVE");

      // With default confirmation_timing="on_bar_close", forming_tick issues ZERO /mtf-table or /indicators calls
      await act(async () => {
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
      });
      expect(fetchAgentMtfTableMock).not.toHaveBeenCalled();
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      // Direct loadPaneMtfTable preserves series identity, fences late 503, and enforces token ordering
      await act(async () => {
        void useAgentStore.getState().loadPaneMtfTable("pane-1");
        await Promise.resolve();
      });
      expect(fetchAgentMtfTableMock).toHaveBeenCalledTimes(1);
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      await act(async () => {
        void useAgentStore.getState().loadPaneMtfTable("pane-1");
        await Promise.resolve();
        await Promise.resolve();
      });
      // Request #2 dispatched and applied token (5, 20) with level=5020
      expect(fetchAgentMtfTableMock).toHaveBeenCalledTimes(2);
      const afterSecond = useAgentStore.getState().indicatorsByPane["pane-1"]![0]!;
      expect(afterSecond.outputs.tables![0]!.rows[0]!.level).toBe(5020);
      // Series/zones/markers object identity preserved!
      expect(afterSecond.outputs.lines).toBe(origLines);
      expect(afterSecond.outputs.markers).toBe(origMarkers);
      expect(afterSecond.outputs.boxes).toBe(origBoxes);

      // Late 503 for request #1 arrives AFTER #2 applied -> MUST be discarded!
      await act(async () => {
        rejectFirst503(new ApiError(503, "Overloaded"));
        await Promise.resolve();
        await Promise.resolve();
      });
      void resolveFirst503;
      const staleFlags = (useAgentStore.getState() as unknown as { tableCapacityStaleByPane?: Record<string, boolean> }).tableCapacityStaleByPane;
      expect(staleFlags?.["pane-1"] ?? false).toBe(false);
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      // Request #3 returns lower same-revision snapshot_order_id=19 < 20 -> discarded!
      await act(async () => {
        await useAgentStore.getState().loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5020);

      // Request #4 returns new boot_id="boot-2" with snapshot_order_id=1 -> adopted and applied!
      await act(async () => {
        await useAgentStore.getState().loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5030);

      // 409 triggers bounded <= 1 full hydration fallback per (scopeKey, targetRevision)
      fetchAgentMtfTableMock.mockRejectedValue(new ApiError(409, "Revision mismatch"));
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 5,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: { boot_id: "boot-2", context_revision: 5, snapshot_order_id: 2 },
        status_by_indicator_id: { "tm-arb-1": "ok" },
        indicators: [
          {
            ...initialInd,
            outputs: { lines: origLines, markers: origMarkers, boxes: origBoxes, tables: [baseTable] },
          },
        ],
      });
      await act(async () => {
        await useAgentStore.getState().loadPaneMtfTable("pane-1");
        await useAgentStore.getState().loadPaneMtfTable("pane-1");
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
      fetchAgentIndicatorsMock.mockClear();

      // Opt-in intrabar indicator enforces 2500ms forming_tick cadence AND suppresses armed timer on LIVE -> DEGRADED
      const intrabarInd: AgentActiveIndicator = {
        ...initialInd,
        confirmation_timing: "intrabar",
        repaint_allowed: true,
      };
      useAgentStore.setState({
        indicatorsByPane: { "pane-1": [intrabarInd] },
      });
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 5,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: { boot_id: "boot-2", context_revision: 5, snapshot_order_id: 3 },
        status_by_indicator_id: { "tm-arb-1": "ok" },
        indicators: [intrabarInd],
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2500);
        void useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
        await Promise.resolve();
        // Second call within 2500ms arms trailing flush timer
        void useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
      });
      const indCallsBeforeArmedDegraded = fetchAgentIndicatorsMock.mock.calls.length;
      expect(indCallsBeforeArmedDegraded).toBe(1);
      setLiveFeedState("DEGRADED");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(indCallsBeforeArmedDegraded);
      expect(fetchAgentMtfTableMock).toHaveBeenCalledTimes(6);

      // Full/interactive loadPaneIndicators still works in DEGRADED Live mode AND Replay mode (F08) stays completely isolated from live DEGRADED
      const replayTable: AgentIndicatorTable = {
        ...baseTable,
        playback_mode: "replay",
        replay_cursor_time: 1700000300,
        replay_cutoff_utc: 1700000300,
        as_of_time: 1700000300,
        rows: [
          {
            timeframe: "405m",
            level: 5015,
            direction: "bull",
            is_bull: true,
            status: "ok",
            is_forming: false,
            bar_time: 1700000000,
            bar_close_time: 1700000300,
          },
        ],
      };
      const replayPaneCtx = {
        pane_id: "pane-1",
        root_symbol: "MES" as const,
        contract_id: "CON.F.US.MES.H26",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "replay" as const,
        visible_time_range: null,
        replay_cursor_time: 1700000300,
        selected_object_ids: [],
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 6,
          updated_at_utc: 1700000300,
          active_pane: replayPaneCtx,
          panes: [replayPaneCtx],
        },
        contextRevision: 6,
      });
      fetchAgentIndicatorsMock.mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 6,
        replay_cursor_time: 1700000300,
        replay_cutoff_utc: 1700000300,
        table_snapshot_token: { boot_id: "boot-2", context_revision: 6, snapshot_order_id: 2 },
        status_by_indicator_id: { "tm-arb-1": "ok" },
        indicators: [
          {
            ...initialInd,
            outputs: { lines: origLines, markers: origMarkers, boxes: origBoxes, tables: [replayTable] },
          },
        ],
      });
      await act(async () => {
        const res = await useAgentStore.getState().loadPaneIndicators("pane-1", { forceReload: true });
        expect(res).not.toBeNull();
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5015);

      // Even while liveFeedState === "DEGRADED", Replay (F08) mode does not suppress Replay refresh (intrabar / boundary)
      const replayIntrabarInd: AgentActiveIndicator = {
        ...initialInd,
        confirmation_timing: "intrabar",
        outputs: { lines: origLines, markers: origMarkers, boxes: origBoxes, tables: [replayTable] },
      };
      useAgentStore.setState({
        indicatorsByPane: { "pane-1": [replayIntrabarInd] },
      });
      fetchAgentIndicatorsMock.mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 6,
        replay_cursor_time: 1700000300,
        replay_cutoff_utc: 1700000300,
        table_snapshot_token: { boot_id: "boot-2", context_revision: 6, snapshot_order_id: 3 },
        status_by_indicator_id: { "tm-arb-1": "ok" },
        indicators: [
          {
            ...replayIntrabarInd,
            outputs: { lines: origLines, markers: origMarkers, boxes: origBoxes, tables: [replayTable] },
          },
        ],
      });
      fetchAgentIndicatorsMock.mockClear();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2500);
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
      useChartSettingsStore.getState().reset();
    }
  });

  it("rejects old-boot reclaim, discards forming 200 after LIVE->DEGRADED, and fences late 409 without hydration fallback", async () => {
    const baseTable: AgentIndicatorTable = {
      id: "tm-tbl-fence-1",
      kind: "trend_magic_mtf",
      indicator_id: "tm-fence-1",
      position: "top_right",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      pane_timeframe: "135m",
      playback_mode: "live",
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      as_of_time: 1700000000,
      rows: [
        {
          timeframe: "405m",
          level: 5000,
          direction: "bull",
          is_bull: true,
          status: "ok",
          is_forming: false,
          bar_time: 1700000000,
          bar_close_time: 1700024300,
        },
      ],
    };
    const initialInd: AgentActiveIndicator = {
      indicator_id: "tm-fence-1",
      name: "Trend Magic",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-fence-1",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000000,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m"],
      },
      outputs: { lines: [], markers: [], boxes: [], tables: [baseTable] },
    };

    try {
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      const pane1Ctx = {
        pane_id: "pane-1",
        root_symbol: "MES" as const,
        contract_id: "CON.F.US.MES.H26",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "live" as const,
        visible_time_range: null,
        replay_cursor_time: null,
        selected_object_ids: [],
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 10,
          updated_at_utc: 1700000000,
          active_pane: pane1Ctx,
          panes: [pane1Ctx],
        },
        contextRevision: 10,
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|135m|0" },
        indicatorsByPane: { "pane-1": [initialInd] },
      });
      const store = useAgentStore.getState() as unknown as {
        setLiveFeedState: (state: string | null) => void;
        loadPaneMtfTable: (paneId: string) => Promise<AgentActiveIndicator[] | null>;
      };
      store.setLiveFeedState("LIVE");
      fetchAgentIndicatorsMock.mockReset();
      fetchAgentMtfTableMock.mockReset();

      const makeResp = (bootId: string, orderId: number, level: number): AgentMtfTableResponse => ({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 10,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: { boot_id: bootId, context_revision: 10, snapshot_order_id: orderId },
        status_by_indicator_id: { "tm-fence-1": "ok" },
        tables_by_indicator_id: {
          "tm-fence-1": [
            {
              ...baseTable,
              rows: [{ ...baseTable.rows[0]!, level }],
            },
          ],
        },
      });

      // 1) Old-boot reclaim rejected: boot-1 established -> slow boot-1 request vs faster boot-2 -> late boot-1 ignored + retired boot-1 rejected.
      fetchAgentMtfTableMock.mockResolvedValueOnce(makeResp("boot-1", 1, 5010));
      await act(async () => {
        await store.loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5010);

      let resolveSlowOldBoot!: (v: AgentMtfTableResponse) => void;
      fetchAgentMtfTableMock
        .mockImplementationOnce(
          () =>
            new Promise((res) => {
              resolveSlowOldBoot = res;
            }),
        )
        .mockResolvedValueOnce(makeResp("boot-2", 1, 5025))
        .mockResolvedValueOnce(makeResp("boot-1", 99, 4901));

      let slowOldPromise!: Promise<AgentActiveIndicator[] | null>;
      await act(async () => {
        slowOldPromise = store.loadPaneMtfTable("pane-1");
        await store.loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5025);

      await act(async () => {
        resolveSlowOldBoot(makeResp("boot-1", 50, 4900));
        await slowOldPromise;
        // Even a fresh dispatch carrying retired boot-1 must be rejected.
        await store.loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5025);

      // 2) In-flight forming 200 discarded after LIVE -> DEGRADED transition (aborts signal AND rejects un-aborted 200 inside set()).
      let resolveInFlightDegraded!: (v: AgentMtfTableResponse) => void;
      let capturedSignal: AbortSignal | undefined;
      fetchAgentMtfTableMock.mockImplementationOnce((_req, signal) => {
        capturedSignal = signal;
        return new Promise((res) => {
          resolveInFlightDegraded = res;
        });
      });
      let degradedPromise!: Promise<AgentActiveIndicator[] | null>;
      await act(async () => {
        degradedPromise = store.loadPaneMtfTable("pane-1");
      });
      expect(capturedSignal?.aborted).toBe(false);
      await act(async () => {
        store.setLiveFeedState("DEGRADED");
      });
      expect(capturedSignal?.aborted).toBe(true);
      await act(async () => {
        resolveInFlightDegraded(makeResp("boot-2", 5, 4888));
        const out = await degradedPromise;
        expect(out).toBeNull();
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5025);

      // 3) Late 409 on a NON-aborted request (separate full-load controller advancing revision)
      //    and stale boot/revision error fencing across panes.
      store.setLiveFeedState("LIVE");
      let rejectNonAborted409!: (err: unknown) => void;
      let nonAbortedSignal409: AbortSignal | undefined;
      fetchAgentMtfTableMock.mockImplementationOnce((_req, signal) => {
        nonAbortedSignal409 = signal;
        return new Promise((_res, rej) => {
          rejectNonAborted409 = rej;
        });
      });

      let nonAborted409Promise!: Promise<AgentActiveIndicator[] | null>;
      await act(async () => {
        nonAborted409Promise = store.loadPaneMtfTable("pane-1");
      });
      // Advance contextRevision via separate loadPaneIndicators controller (does NOT abort pane-1 MTF controller!)
      fetchAgentIndicatorsMock.mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 11,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: { boot_id: "boot-2", context_revision: 11, snapshot_order_id: 1 },
        status_by_indicator_id: { "tm-fence-1": "ok" },
        indicators: [
          {
            ...initialInd,
            outputs: {
              lines: [],
              markers: [],
              boxes: [],
              tables: [{ ...baseTable, rows: [{ ...baseTable.rows[0]!, level: 5060 }] }],
            },
          },
        ],
      });
      await act(async () => {
        useAgentStore.setState({ contextRevision: 11 });
        await useAgentStore.getState().loadPaneIndicators("pane-1", { forceReload: true });
      });
      expect(nonAbortedSignal409?.aborted).toBe(false);
      fetchAgentIndicatorsMock.mockClear();

      await act(async () => {
        rejectNonAborted409(new ApiError(409, "Revision mismatch"));
        const res = await nonAborted409Promise;
        expect(res).toBeNull();
      });
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      // Cross-pane boot adoption: pane-1 in-flight (non-aborted) under boot-2 while pane-2 adopts boot-3
      const pane2Ctx = {
        ...pane1Ctx,
        pane_id: "pane-2",
        contract_id: "CON.F.US.MNQ.H26",
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 11,
          updated_at_utc: 1700000000,
          active_pane: pane1Ctx,
          panes: [pane1Ctx, pane2Ctx],
        },
        contextRevision: 11,
        indicatorScopeByPane: {
          "pane-1": "MES|CON.F.US.MES.H26|135m|0",
          "pane-2": "MES|CON.F.US.MNQ.H26|135m|0",
        },
        indicatorsByPane: {
          "pane-1": useAgentStore.getState().indicatorsByPane["pane-1"]!,
          "pane-2": [{ ...initialInd, indicator_id: "tm-fence-2" }],
        },
        tableCapacityStaleByPane: { "pane-1": false, "pane-2": false },
      });

      let rejectCrossBoot409!: (err: unknown) => void;
      let crossBootSignal: AbortSignal | undefined;
      fetchAgentMtfTableMock
        .mockImplementationOnce((_req, signal) => {
          crossBootSignal = signal;
          return new Promise((_res, rej) => {
            rejectCrossBoot409 = rej;
          });
        })
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-2",
          context_revision: 11,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-3", context_revision: 11, snapshot_order_id: 1 },
          status_by_indicator_id: { "tm-fence-2": "ok" },
          tables_by_indicator_id: {
            "tm-fence-2": [{ ...baseTable, indicator_id: "tm-fence-2" }],
          },
        });

      let crossBootPromise!: Promise<AgentActiveIndicator[] | null>;
      await act(async () => {
        crossBootPromise = store.loadPaneMtfTable("pane-1");
        await store.loadPaneMtfTable("pane-2");
      });
      expect(crossBootSignal?.aborted).toBe(false);
      await act(async () => {
        rejectCrossBoot409(new ApiError(503, "Overloaded from old boot"));
        const res = await crossBootPromise;
        expect(res).toBeNull();
      });
      expect(useAgentStore.getState().tableCapacityStaleByPane["pane-1"]).toBe(false);
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      // 4) Stale-revision 503 on loadPaneIndicators does not set tableCapacityStaleByPane or overwrite lastPaneLoadOutcome.
      let rejectStaleFull503!: (err: unknown) => void;
      fetchAgentIndicatorsMock.mockImplementationOnce(
        () =>
          new Promise((_res, rej) => {
            rejectStaleFull503 = rej;
          }),
      );
      let staleFullPromise!: Promise<AgentActiveIndicator[] | null>;
      await act(async () => {
        staleFullPromise = useAgentStore.getState().loadPaneIndicators("pane-1", { forceReload: true });
      });
      await act(async () => {
        useAgentStore.setState({ contextRevision: 12 });
        rejectStaleFull503(new ApiError(503, "Stale revision overload"));
        const out = await staleFullPromise;
        expect(out).toBeNull();
      });
      expect(useAgentStore.getState().tableCapacityStaleByPane["pane-1"]).toBe(false);
      expect(getLastPaneLoadOutcome("pane-1")?.kind).toBe("ok");

      // 5) Two panes sharing the SAME scopeKey each get their own 1-shot 409 bounded hydration fallback.
      const sharedScopePane2 = {
        ...pane1Ctx,
        pane_id: "pane-2",
        contract_id: "CON.F.US.MES.H26",
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 12,
          updated_at_utc: 1700000000,
          active_pane: pane1Ctx,
          panes: [pane1Ctx, sharedScopePane2],
        },
        contextRevision: 12,
        indicatorScopeByPane: {
          "pane-1": "MES|CON.F.US.MES.H26|135m|0",
          "pane-2": "MES|CON.F.US.MES.H26|135m|0",
        },
        indicatorsByPane: {
          "pane-1": [{ ...initialInd, indicator_id: "tm-shared-1" }],
          "pane-2": [{ ...initialInd, indicator_id: "tm-shared-2" }],
        },
      });
      fetchAgentIndicatorsMock.mockReset();
      fetchAgentMtfTableMock.mockReset();
      fetchAgentMtfTableMock.mockRejectedValue(new ApiError(409, "Revision mismatch"));
      fetchAgentIndicatorsMock
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-1",
          context_revision: 12,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-3", context_revision: 12, snapshot_order_id: 2 },
          status_by_indicator_id: { "tm-shared-1": "ok" },
          indicators: [{ ...initialInd, indicator_id: "tm-shared-1" }],
        })
        .mockResolvedValueOnce({
          workspace_id: "default",
          pane_id: "pane-2",
          context_revision: 12,
          replay_cursor_time: null,
          replay_cutoff_utc: null,
          table_snapshot_token: { boot_id: "boot-3", context_revision: 12, snapshot_order_id: 3 },
          status_by_indicator_id: { "tm-shared-2": "ok" },
          indicators: [{ ...initialInd, indicator_id: "tm-shared-2" }],
        });

      await act(async () => {
        await store.loadPaneMtfTable("pane-1");
        await store.loadPaneMtfTable("pane-2");
        await store.loadPaneMtfTable("pane-1");
        await store.loadPaneMtfTable("pane-2");
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(2);

      // 6) Adopting a new boot_id resets indicatorRevisionByPane so Boot A rev 10 -> Boot B rev 1 order 1 -> Boot B rev 1 order 2 succeeds.
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 10,
          updated_at_utc: 1700000000,
          active_pane: pane1Ctx,
          panes: [pane1Ctx],
        },
        contextRevision: 10,
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|135m|0" },
        indicatorsByPane: { "pane-1": [initialInd] },
      });
      fetchAgentIndicatorsMock.mockReset();
      fetchAgentMtfTableMock.mockReset();
      const makeBootRevResp = (
        bootId: string,
        rev: number,
        orderId: number,
        level: number,
      ): AgentMtfTableResponse => ({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        table_snapshot_token: { boot_id: bootId, context_revision: rev, snapshot_order_id: orderId },
        status_by_indicator_id: { "tm-fence-1": "ok" },
        tables_by_indicator_id: {
          "tm-fence-1": [
            {
              ...baseTable,
              rows: [{ ...baseTable.rows[0]!, level }],
            },
          ],
        },
      });
      fetchAgentMtfTableMock
        .mockResolvedValueOnce(makeBootRevResp("boot-a", 10, 1, 5010))
        .mockResolvedValueOnce(makeBootRevResp("boot-b", 1, 1, 6001))
        .mockResolvedValueOnce(makeBootRevResp("boot-b", 1, 2, 6002));

      await act(async () => {
        await store.loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(5010);
      expect(useAgentStore.getState().contextRevision).toBe(10);

      await act(async () => {
        await store.loadPaneMtfTable("pane-1");
      });
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(6001);
      expect(useAgentStore.getState().contextRevision).toBe(1);

      await act(async () => {
        await store.loadPaneMtfTable("pane-1");
      });
      expect(fetchAgentMtfTableMock).toHaveBeenLastCalledWith(
        expect.objectContaining({ expected_context_revision: 1 }),
        expect.any(AbortSignal),
      );
      expect(useAgentStore.getState().indicatorsByPane["pane-1"]![0]!.outputs.tables![0]!.rows[0]!.level).toBe(6002);
    } finally {
      useChartSettingsStore.getState().reset();
    }
  });

  it("enforces Packet 2B per-contract isolation, global fence, WS disconnect precedence, and F08 replay isolation", async () => {
    const store = useAgentStore.getState();
    store.setWsConnectionState("connected");
    store.applyHealthSnapshot(
      {
        type: "feed_status",
        boot_id: "boot-1",
        status_seq: 10,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "RECOVERING",
        contracts: {
          "CON.F.US.MES.Z26": {
            contract_id: "CON.F.US.MES.Z26",
            live_mode: false,
            state: "RECOVERING",
          },
          "CON.F.US.MNQ.Z26": {
            contract_id: "CON.F.US.MNQ.Z26",
            live_mode: false,
            state: "LIVE",
          },
        },
      },
      "ws",
    );
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe(
      "RECOVERING",
    );
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "LIVE",
    );

    // Stale REST with seq=10 must not overwrite seq=10 WS state, and partial WS missing
    // hub_connected/global_recovery_active/contracts must be rejected.
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          boot_id: "boot-1",
          status_seq: 10,
          hub_connected: false,
          global_recovery_active: true,
          feed_state: "DISCONNECTED",
          contracts: {},
        },
        "rest",
      ),
    ).toBe(false);
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: "boot-1",
          status_seq: 11,
          feed_state: "LIVE",
        },
        "ws",
      ),
    ).toBe(false);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "LIVE",
    );

    // Global recovery fences even healthy MNQ, and WS disconnect forces DISCONNECTED.
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: "boot-1",
          status_seq: 11,
          hub_connected: true,
          global_recovery_active: true,
          feed_state: "RECOVERING",
          contracts: {},
        },
        "ws",
      ),
    ).toBe(true);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "RECOVERING",
    );
    useAgentStore.getState().setWsConnectionState("disconnected");
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "DISCONNECTED",
    );
    // Reconnecting WS keeps DISCONNECTED until the first complete snapshot arrives.
    useAgentStore.getState().setWsConnectionState("connected");
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "DISCONNECTED",
    );
    useAgentStore.getState().setWsConnectionState("disconnected");

    // F08 Replay Isolation: while live feed is DISCONNECTED/DEGRADED, replay pane
    // (playbackMode: "replay", replayCursorTime !== null) loads & applies MTF table unaffected.
    try {
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      fetchAgentMtfTableMock.mockReset();
      const replayPaneCtx = {
        pane_id: "pane-replay",
        root_symbol: "MES" as const,
        contract_id: "CON.F.US.MES.Z26",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "replay" as const,
        visible_time_range: null,
        replay_cursor_time: 1700000300,
        selected_object_ids: [],
      };
      const replayInd: AgentActiveIndicator = {
        indicator_id: "tm-replay-2b",
        name: "Trend Magic Replay",
        tier: "rule_spec",
        detection_kind: "trend_magic",
        spec_digest: "dig-replay-2b",
        confirmation_timing: "on_bar_close",
        repaint_allowed: false,
        applied_at_utc: 1700000300,
        mtf_table_spec: {
          eligible: true,
          default_position: "top_right",
          timeframes: ["405m"],
        },
        outputs: { lines: [], markers: [], boxes: [], tables: [] },
      };
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-replay",
          context_revision: 3,
          updated_at_utc: 1700000300,
          active_pane: replayPaneCtx,
          panes: [replayPaneCtx],
        },
        contextRevision: 3,
        indicatorScopeByPane: { "pane-replay": "MES|CON.F.US.MES.Z26|135m|0" },
        indicatorsByPane: { "pane-replay": [replayInd] },
      });
      fetchAgentMtfTableMock.mockResolvedValueOnce({
        workspace_id: "default",
        pane_id: "pane-replay",
        context_revision: 3,
        replay_cursor_time: 1700000300,
        replay_cutoff_utc: 1700000300,
        table_snapshot_token: { boot_id: "boot-1", context_revision: 3, snapshot_order_id: 1 },
        status_by_indicator_id: { "tm-replay-2b": "ok" },
        tables_by_indicator_id: {
          "tm-replay-2b": [
            {
              id: "tm-tbl-replay-2b",
              kind: "trend_magic_mtf",
              indicator_id: "tm-replay-2b",
              position: "top_right",
              contract_id: "CON.F.US.MES.Z26",
              live_mode: false,
              pane_timeframe: "135m",
              playback_mode: "replay",
              replay_cursor_time: 1700000300,
              replay_cutoff_utc: 1700000300,
              as_of_time: 1700000300,
              rows: [
                {
                  timeframe: "405m",
                  level: 5988,
                  direction: "bull",
                  is_bull: true,
                  status: "ok",
                  is_forming: false,
                  bar_time: 1700000000,
                  bar_close_time: 1700000300,
                },
              ],
            },
          ],
        },
      });
      await act(async () => {
        await useAgentStore.getState().loadPaneMtfTable("pane-replay");
      });
      expect(fetchAgentMtfTableMock).toHaveBeenCalledTimes(1);
      expect(
        useAgentStore.getState().indicatorsByPane["pane-replay"]![0]!.outputs.tables![0]!.rows[0]!
          .level,
      ).toBe(5988);
    } finally {
      useChartSettingsStore.getState().reset();
    }

    // Server restart boot-2 seq=1 resets boot, resets stale boot-1 contextRevision=3 -> 0,
    // and adopts new complete snapshot cleanly.
    useAgentStore.getState().setWsConnectionState("connected");
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "DISCONNECTED",
    );
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: "boot-2",
          status_seq: 1,
          hub_connected: true,
          global_recovery_active: false,
          feed_state: "LIVE",
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              state: "LIVE",
            },
          },
        },
        "ws",
      ),
    ).toBe(true);
    expect(useAgentStore.getState().activeHealthBootId).toBe("boot-2");
    expect(useAgentStore.getState().lastHealthStatusSeq).toBe(1);
    expect(useAgentStore.getState().contextRevision).toBe(0);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "LIVE",
    );

    // Reconnect barrier keeps DISCONNECTED: missing feed_state and REST snapshots must be rejected
    // until a complete WS snapshot arrives!
    useAgentStore.getState().setWsConnectionState("disconnected");
    useAgentStore.getState().setWsConnectionState("connected");
    expect(useAgentStore.getState().awaitingCompleteHealthSnapshot).toBe(true);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "DISCONNECTED",
    );
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: "boot-2",
          status_seq: 2,
          hub_connected: true,
          global_recovery_active: false,
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              state: "LIVE",
            },
          },
        },
        "ws",
      ),
    ).toBe(false);
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          boot_id: "boot-2",
          status_seq: 3,
          hub_connected: true,
          global_recovery_active: false,
          feed_state: "LIVE",
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              state: "LIVE",
            },
          },
        },
        "rest",
      ),
    ).toBe(false);
    expect(useAgentStore.getState().awaitingCompleteHealthSnapshot).toBe(true);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "DISCONNECTED",
    );
    expect(
      useAgentStore.getState().applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: "boot-2",
          status_seq: 4,
          hub_connected: true,
          global_recovery_active: false,
          feed_state: "LIVE",
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              state: "LIVE",
            },
          },
        },
        "ws",
      ),
    ).toBe(true);
    expect(useAgentStore.getState().awaitingCompleteHealthSnapshot).toBe(false);
    expect(useAgentStore.getState().getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe(
      "LIVE",
    );
  });

  it("skips forming_tick polling for on_bar_close Trend Magic while still refreshing on bar_close and table_shown", async () => {
    /**
     * Contract:
     * When a pane only has confirmation_timing="on_bar_close" Trend Magic indicators,
     * requestPaneIndicatorsRefresh(..., { reason: "forming_tick" }) issues zero /mtf-table
     * and zero /indicators calls, while bar_close and table_shown still refresh immediately.
     * Defect caught: Unconditional /mtf-table polling every 2500ms on forming ticks even
     * when the active Trend Magic indicator is closed-bar only.
     */
    const onBarCloseInd: AgentActiveIndicator = {
      indicator_id: "tm-closed-only",
      name: "Trend Magic",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-closed-only",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000000,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [], tables: [] },
    };
    const paneCtx = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [],
    };
    try {
      useChartSettingsStore.getState().setTrendMagicTableVisible(true);
      useAgentStore.setState({
        workspaceContext: {
          workspace_id: "default",
          active_pane_id: "pane-1",
          context_revision: 1,
          updated_at_utc: 1700000000,
          active_pane: paneCtx,
          panes: [paneCtx],
        },
        contextRevision: 1,
        indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|135m|0" },
        indicatorsByPane: { "pane-1": [onBarCloseInd] },
      });
      (useAgentStore.getState() as unknown as { setLiveFeedState: (s: string | null) => void }).setLiveFeedState("LIVE");
      fetchAgentMtfTableMock.mockReset();
      fetchAgentIndicatorsMock.mockReset();
      fetchAgentIndicatorsMock.mockResolvedValue({
        workspace_id: "default",
        pane_id: "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        replay_cutoff_utc: null,
        indicators: [onBarCloseInd],
      });

      await act(async () => {
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "forming_tick" });
      });
      expect(fetchAgentMtfTableMock).not.toHaveBeenCalled();
      expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

      await act(async () => {
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "bar_close" });
        await useAgentStore.getState().requestPaneIndicatorsRefresh("pane-1", { reason: "table_shown" });
      });
      expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(2);
      expect(fetchAgentMtfTableMock).not.toHaveBeenCalled();
    } finally {
      useChartSettingsStore.getState().reset();
    }
  });

  it("enforces status-dependent gate_405m timestamp pairing and replay cutoff while preserving containing table", () => {
    /**
     * Contract:
     * Under filterAgentOutputsByReplayCursor in replay mode:
     * 1. Genuine sourceless N/A (source_status="no_data" or "corrupted", null/null timestamps, level="unavailable")
     *    is preserved.
     * 2. Active Gate with (null, null), one-null timestamp pair, time >= close, or source_bar_close_utc > expectedCutoff
     *    strips ONLY gate_405m (undefined) while preserving the valid containing MTF table.
     * 3. Valid ok Gate with source_bar_close_utc <= expectedCutoff is preserved.
     * Defect caught: Dropping genuine sourceless N/A in replay, leaking post-cutoff/malformed Gate,
     * or discarding the whole MTF table when only gate_405m is invalid.
     */
    const expectedCutoff = 1700024300;
    const baseTable: AgentIndicatorTable = {
      id: "tm-mtf-gate-replay",
      indicator_id: "tm-1",
      kind: "trend_magic_mtf",
      position: "top_right",
      playback_mode: "replay",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      pane_timeframe: "5m",
      replay_cursor_time: 1700024000,
      replay_cutoff_utc: expectedCutoff,
      as_of_time: expectedCutoff,
      rows: [
        {
          timeframe: "405m",
          level: 5012.5,
          is_bull: true,
          direction: "bull",
          bar_time: 1700000000,
          bar_close_time: expectedCutoff,
          is_forming: false,
          status: "ok",
        },
      ],
    };
    const meta = {
      contractId: "CON.F.US.MES.H26",
      liveMode: false,
      paneTimeframe: "5m" as const,
      playbackMode: "replay" as const,
      expectedReplayCutoffUtc: expectedCutoff,
    };

    const runCase = (gate: AgentIndicatorTable["gate_405m"]) =>
      filterAgentOutputsByReplayCursor(
        {
          lines: [],
          markers: [],
          boxes: [],
          tables: [{ ...baseTable, gate_405m: gate }],
        },
        1700024000,
        meta,
      ).tables![0]!;

    // Genuine sourceless no_data / corrupted N/A preserved in replay
    for (const status of ["no_data", "corrupted"] as const) {
      const tbl = runCase({
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: null,
        age_certainty: "unavailable",
        cci: null,
        show_exhaustion_metrics: true,
        source_status: status,
        source_bar_time: null,
        source_bar_close_utc: null,
      });
      expect(tbl.rows).toHaveLength(1);
      expect(tbl.gate_405m?.source_status).toBe(status);
      expect(tbl.gate_405m?.level).toBe("unavailable");
    }

    // Valid warmup/stale/incomplete Gates with valid timestamp pair <= expectedCutoff preserved
    for (const status of ["warmup", "stale", "incomplete"] as const) {
      const tbl = runCase({
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: null,
        age_certainty: "unavailable",
        cci: null,
        show_exhaustion_metrics: true,
        source_status: status,
        source_bar_time: 1700000000,
        source_bar_close_utc: expectedCutoff,
      });
      expect(tbl.rows).toHaveLength(1);
      expect(tbl.gate_405m?.source_status).toBe(status);
      expect(tbl.gate_405m?.level).toBe("unavailable");
    }

    // Valid ok Gate <= expectedCutoff preserved
    const validTbl = runCase({
      asset_class: "FUT",
      rule_profile: "fut_exhaustion",
      level: "ok",
      reason_code: "ok",
      action_label: "OK (2-Way)",
      allowed_directions: ["LONG", "SHORT"],
      blocked_direction: null,
      affected_direction: null,
      tm_dir: "bull",
      tm_age: 3,
      age_certainty: "exact",
      cci: 40.0,
      show_exhaustion_metrics: true,
      source_status: "ok",
      source_bar_time: 1700000000,
      source_bar_close_utc: expectedCutoff,
    });
    expect(validTbl.gate_405m?.level).toBe("ok");

    // Stripped ONLY gate_405m (table preserved!) on invalid timestamp pairings & post-cutoff close
    const invalidGates: Array<NonNullable<AgentIndicatorTable["gate_405m"]>> = [
      // Active ok Gate with (null, null)
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "ok",
        reason_code: "ok",
        action_label: "OK (2-Way)",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: "bull",
        tm_age: 3,
        age_certainty: "exact",
        cci: 40.0,
        show_exhaustion_metrics: true,
        source_status: "ok",
        source_bar_time: null,
        source_bar_close_utc: null,
      },
      // One-null pair
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: null,
        age_certainty: "unavailable",
        cci: null,
        show_exhaustion_metrics: true,
        source_status: "stale",
        source_bar_time: 1700000000,
        source_bar_close_utc: null,
      },
      // Post-cutoff close
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "ok",
        reason_code: "ok",
        action_label: "OK (2-Way)",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: "bull",
        tm_age: 3,
        age_certainty: "exact",
        cci: 40.0,
        show_exhaustion_metrics: true,
        source_status: "ok",
        source_bar_time: 1700000000,
        source_bar_close_utc: expectedCutoff + 1,
      },
      // no_data with non-null timestamp
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: null,
        age_certainty: "unavailable",
        cci: null,
        show_exhaustion_metrics: true,
        source_status: "no_data",
        source_bar_time: 1700000000,
        source_bar_close_utc: expectedCutoff,
      },
      // sourceless no_data smuggling non-null metrics (tm_age/cci/age_certainty)
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: "bull",
        tm_age: 3,
        age_certainty: "exact",
        cci: 45.0,
        show_exhaustion_metrics: true,
        source_status: "no_data",
        source_bar_time: null,
        source_bar_close_utc: null,
      },
      // sourceless corrupted smuggling non-unavailable reason_code/metrics
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "age_unproven",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: 2,
        age_certainty: "lower_bound",
        cci: -15.0,
        show_exhaustion_metrics: true,
        source_status: "corrupted",
        source_bar_time: null,
        source_bar_close_utc: null,
      },
      // inverted timestamp pair (source_bar_time > source_bar_close_utc)
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "ok",
        reason_code: "ok",
        action_label: "OK (2-Way)",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: "bull",
        tm_age: 3,
        age_certainty: "exact",
        cci: 40.0,
        show_exhaustion_metrics: true,
        source_status: "ok",
        source_bar_time: expectedCutoff,
        source_bar_close_utc: expectedCutoff - 1,
      },
      // equal timestamp pair (source_bar_time === source_bar_close_utc)
      {
        asset_class: "FUT",
        rule_profile: "fut_exhaustion",
        level: "unavailable",
        reason_code: "unavailable",
        action_label: "GATE N/A",
        allowed_directions: ["LONG", "SHORT"],
        blocked_direction: null,
        affected_direction: null,
        tm_dir: null,
        tm_age: null,
        age_certainty: "unavailable",
        cci: null,
        show_exhaustion_metrics: true,
        source_status: "stale",
        source_bar_time: expectedCutoff,
        source_bar_close_utc: expectedCutoff,
      },
    ];

    for (const badGate of invalidGates) {
      const stripped = runCase(badGate);
      expect(stripped.rows).toHaveLength(1);
      expect(stripped.rows[0]!.level).toBe(5012.5);
      expect(stripped.gate_405m).toBeUndefined();
    }
  });

  it("auto-loads default 3 indicators via validate->preview->apply, skips dismissed in session, deduplicates per bootId, and fails soft", async () => {
    /**
     * Contract: ensureDefaultIndicatorsForPane applies missing presets from
     * DEFAULT_AUTO_INDICATOR_PRESETS (session_breaks, trend_magic, bt7h) using the backend's
     * validate -> preview -> apply workflow, deduplicates per (paneId, sessionEpoch, bootId),
     * skips indicators dismissed via removeActiveIndicator during the same browser session
     * (even across server restart bootId changes), clears dismissed state on reset(), and
     * fails soft on API errors without setting store error state.
     * Defect caught: Missing default indicators on web open/restart, duplicate apply bursts,
     * or re-applying indicators explicitly dismissed by the user in the same session.
     */
    expect(DEFAULT_AUTO_INDICATOR_PRESETS).toEqual([
      "session_breaks",
      "trend_magic",
      "bt7h",
    ]);

    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();
    removeAgentIndicatorMock.mockReset();

    let rev = 10;
    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      confirmation_timing: req.confirmation_timing,
      repaint_allowed: req.repaint_allowed,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req) => ({
      preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
      spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      workspace_id: req.workspace_id ?? "default",
      pane_id: req.pane_id ?? "pane-1",
      root_symbol: "MES",
      contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    }));
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    const snapshot: AgentWorkspaceSnapshot = {
      workspace_id: "default",
      active_pane_id: "pane-1",
      active_pane: pane1,
      context_revision: 10,
      updated_at_utc: 1700000000,
      panes: [pane1],
    };
    useAgentStore.setState({
      workspaceContext: snapshot,
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-1",
        },
      },
    });
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-1",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    const appliedFirst = await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(appliedFirst).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);
    expect(validateAgentIndicatorMock).toHaveBeenCalledTimes(3);
    expect(previewAgentIndicatorMock).toHaveBeenCalledTimes(3);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
    expect(
      useAgentStore.getState().indicatorsByPane["pane-1"]?.map((i) => i.indicator_id),
    ).toEqual(["agent-session-breaks", "agent-trend-magic-20-5", "agent-bt7h"]);

    // Repeat call for same (paneId, sessionEpoch, bootId) is deduplicated (zero extra POSTs).
    const appliedDup = await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(appliedDup).toEqual([]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);

    // User explicitly removes agent-bt7h -> recorded in dismissedDefaultIndicatorsByPane.
    removeAgentIndicatorMock.mockResolvedValueOnce({
      removed: true,
      indicator_id: "agent-bt7h",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 20,
      indicators: (useAgentStore.getState().indicatorsByPane["pane-1"] ?? []).filter(
        (i) => i.indicator_id !== "agent-bt7h",
      ),
    });
    const removed = await useAgentStore.getState().removeActiveIndicator("pane-1", "agent-bt7h");
    expect(removed).toBe(true);
    expect(useAgentStore.getState().dismissedDefaultIndicatorsByPane["pane-1"]).toEqual([
      "agent-bt7h",
    ]);

    // Simulate server restart (new bootId via health snapshot resets context_revision tracking
    // and server lost indicators) -> re-applies session_breaks & trend_magic, but skips
    // dismissed agent-bt7h within the same browser session.
    validateAgentIndicatorMock.mockClear();
    previewAgentIndicatorMock.mockClear();
    applyAgentIndicatorMock.mockClear();
    rev = 0;
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-2",
        },
      },
    });
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-2",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );
    const appliedAfterRestart = await useAgentStore
      .getState()
      .ensureDefaultIndicatorsForPane("pane-1");
    expect(appliedAfterRestart).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
    ]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(2);

    // Reset clears dismissedDefaultIndicatorsByPane (fresh page load / session).
    useAgentStore.getState().reset();
    expect(useAgentStore.getState().dismissedDefaultIndicatorsByPane).toEqual({});

    // Fail-soft: validate/apply error does not throw or set store error state.
    validateAgentIndicatorMock.mockRejectedValueOnce(new Error("Server unavailable"));
    previewAgentIndicatorMock.mockRejectedValue(new Error("Preview failed"));
    useAgentStore.setState({
      workspaceContext: snapshot,
      indicatorsByPane: { "pane-1": [] },
      activeHealthBootId: "boot-3",
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-3",
        },
      },
    });
    const appliedSoftFail = await useAgentStore
      .getState()
      .ensureDefaultIndicatorsForPane("pane-1");
    expect(appliedSoftFail).toEqual([]);
    expect(useAgentStore.getState().error).toBeNull();
  });

  it("re-runs default indicator auto-load when pane scope changes mid-flight (P1-002)", async () => {
    /**
     * Contract: dedupKey includes pane scopeKey and is cleared if an ensure run is invalidated
     * by a scope/generation change mid-flight, so switching symbol/layout on the same paneId
     * runs validate -> preview -> apply cleanly for the new scope.
     * Defect caught: In-flight cancellation poisoning dedupKey and starving the new pane scope.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    const firstValidate = createDeferred<AgentValidateIndicatorResponse>();
    let validateCalls = 0;
    let rev = 1;
    validateAgentIndicatorMock.mockImplementation(async (req) => {
      validateCalls += 1;
      if (validateCalls === 1) {
        return firstValidate.promise;
      }
      return {
        valid: true,
        validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
        tier: req.tier,
        spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        confirmation_timing: req.confirmation_timing,
        repaint_allowed: req.repaint_allowed,
        normalized_spec: req.rule_spec ?? null,
        errors: [],
        warnings: [],
        custom_code_enabled: false,
        sandbox_available: false,
      };
    });
    previewAgentIndicatorMock.mockImplementation(async (req) => ({
      preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
      spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      workspace_id: req.workspace_id ?? "default",
      pane_id: req.pane_id ?? "pane-1",
      root_symbol: "MNQ",
      contract_id: req.contract_id ?? "CON.F.US.MNQ.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    }));
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const paneMes = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    const paneMnq = {
      ...paneMes,
      root_symbol: "MNQ" as const,
      contract_id: "CON.F.US.MNQ.Z26",
    };
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        active_pane_id: "pane-1",
        active_pane: paneMes,
        context_revision: 1,
        updated_at_utc: 1700000000,
        panes: [paneMes],
      },
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-scope",
        },
      },
    });
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-scope",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    const inflightMes = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await Promise.resolve();

    // Switch pane-1 scope to MNQ mid-flight while MES validate is still pending.
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        active_pane_id: "pane-1",
        active_pane: paneMnq,
        context_revision: 2,
        updated_at_utc: 1700000001,
        panes: [paneMnq],
      },
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 2,
          scopeKey: "default|layout-1|pane-1|MNQ|CON.F.US.MNQ.Z26|135m|0",
          attempts: 1,
          bootId: "boot-scope",
        },
      },
    });

    const appliedMnq = await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(appliedMnq).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);

    firstValidate.resolve({
      valid: true,
      validation_token: "val-stale-mes",
      tier: "rule_spec",
      spec_digest: "dig-stale-mes",
      normalized_spec: AGENT_RULE_PRESETS.session_breaks,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    await inflightMes;
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
  });

  it("defers default indicator auto-load on bootId change until new boot indicators hydrate (P1-003)", async () => {
    /**
     * Contract: When activeHealthBootId advances while old-boot indicators are still cached,
     * ensureDefaultIndicatorsForPane returns [] without poisoning the new boot's dedupKey.
     * Once fetchAgentIndicators completes for the new boot with [], all 3 default indicators
     * are applied cleanly.
     * Defect caught: Poisoning new bootId dedupKey using stale pre-restart indicatorsByPane.
     */
    useAgentStore.getState().reset();
    fetchAgentIndicatorsMock.mockReset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    let rev = 1;
    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      confirmation_timing: req.confirmation_timing,
      repaint_allowed: req.repaint_allowed,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req) => ({
      preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
      spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      workspace_id: req.workspace_id ?? "default",
      pane_id: req.pane_id ?? "pane-1",
      root_symbol: "MES",
      contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    }));
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    const mkCached = (id: string): AgentActiveIndicator => ({
      indicator_id: id,
      name: id,
      tier: "rule_spec",
      spec_digest: `old-${id}`,
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 1700000000,
      outputs: { lines: [], markers: [], boxes: [] },
    });

    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        active_pane_id: "pane-1",
        active_pane: pane1,
        context_revision: 5,
        updated_at_utc: 1700000000,
        panes: [pane1],
      },
      indicatorsByPane: {
        "pane-1": [
          mkCached("agent-session-breaks"),
          mkCached("agent-trend-magic-20-5"),
          mkCached("agent-bt7h"),
        ],
      },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-old",
        },
      },
    });
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-new",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    // Must return [] WITHOUT poisoning boot-new's dedupKey while boot-old indicators are cached.
    const deferred = await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(deferred).toEqual([]);
    expect(validateAgentIndicatorMock).not.toHaveBeenCalled();

    // Now fetchAgentIndicators completes for boot-new with empty [].
    fetchAgentIndicatorsMock.mockResolvedValueOnce({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 1,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [],
    });
    const loaded = await useAgentStore.getState().loadPaneIndicators("pane-1", {
      forceReload: true,
    });
    expect(loaded).toEqual([]);

    const applied = await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(applied).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
  });

  it("re-ensures defaults on MES->MNQ->MES round-trip via scopeGen and deduplicates WS reconnect while apply is in flight (P1-001)", async () => {
    /**
     * Contract:
     * (a) dedupKey includes capturedGen (paneScopeGen), so MES -> MNQ -> MES on the same pane
     *     re-ensures all 3 defaults when returning to MES.
     * (b) inFlightScopeKey ignores hydrationGen-only bumps when requestEpoch, bootId, capturedGen,
     *     and targetScopeKey are unchanged, so WS reconnect while an apply POST is in flight
     *     completes the single run with 0 duplicate POSTs.
     * Defect caught: Round-trip scope reuse blocked by stale dedupKey OR duplicate apply POST on WS reconnect.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    let rev = 100;
    let blockNextApply = false;
    let blockedApplyDeferred: ReturnType<typeof createDeferred<AgentApplyIndicatorResponse>> | null = null;
    let blockedSignal: AbortSignal | undefined;

    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req) => ({
      preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
      spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      workspace_id: req.workspace_id ?? "default",
      pane_id: req.pane_id ?? "pane-1",
      root_symbol: "MES",
      contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    }));
    applyAgentIndicatorMock.mockImplementation(async (req, signal) => {
      if (blockNextApply) {
        blockNextApply = false;
        blockedSignal = signal;
        blockedApplyDeferred = createDeferred<AgentApplyIndicatorResponse>();
        return blockedApplyDeferred.promise;
      }
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const mkPane = (root: "MES" | "MNQ", cid: string) => ({
      pane_id: "pane-1",
      root_symbol: root,
      contract_id: cid,
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    });
    const mesPane = mkPane("MES", "CON.F.US.MES.Z26");
    const mnqPane = mkPane("MNQ", "CON.F.US.MNQ.Z26");

    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-r3",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    // (a) MES -> MNQ -> MES round-trip using applyWsContextUpdate to bump real paneScopeGen.
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: ++rev,
      active_pane_id: "pane-1",
      active_pane: mesPane,
      panes: [mesPane],
      updated_at_utc: 1700000000,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r3",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);

    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: ++rev,
      active_pane_id: "pane-1",
      active_pane: mnqPane,
      panes: [mnqPane],
      updated_at_utc: 1700000001,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 2,
          scopeKey: "default|layout-1|pane-1|MNQ|CON.F.US.MNQ.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r3",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);

    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: ++rev,
      active_pane_id: "pane-1",
      active_pane: mesPane,
      panes: [mesPane],
      updated_at_utc: 1700000002,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 3,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r3",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);

    // (b) WS reconnect (hydrationGen bump) while apply POST is in flight MUST NOT abort or duplicate POST.
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: ++rev,
      active_pane_id: "pane-1",
      active_pane: mnqPane,
      panes: [mnqPane],
      updated_at_utc: 1700000003,
    });
    applyAgentIndicatorMock.mockClear();
    blockNextApply = true;
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 4,
          scopeKey: "default|layout-1|pane-1|MNQ|CON.F.US.MNQ.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r3",
        },
      },
    });
    const inFlightApply = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(blockedApplyDeferred).not.toBeNull();
    });

    // Bump hydrationGen only (same pane, epoch, bootId, capturedGen, scopeKey).
    useAgentStore.setState({
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 5,
          scopeKey: "default|layout-1|pane-1|MNQ|CON.F.US.MNQ.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r3",
        },
      },
    });
    const duplicateDuringReconnect = await useAgentStore
      .getState()
      .ensureDefaultIndicatorsForPane("pane-1");
    expect(duplicateDuringReconnect).toEqual([]);
    expect(blockedSignal?.aborted).toBe(false);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(1);

    blockedApplyDeferred!.resolve({
      applied: true,
      mode: "live_indicator",
      indicator_id: "agent-session-breaks",
      name: "Session Breaks (Globex 18:00 ET)",
      tier: "rule_spec",
      detection_kind: "session_breaks",
      spec_digest: "dig-agent-session-breaks",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: ++rev,
      replay_cursor_time: null,
      outputs: { lines: [], markers: [], boxes: [] },
    });
    expect(await inFlightApply).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
  });

  it("blocks pending/mismatched hydration, preserves mid-flight user-applied indicators, and forwards/invalidates replay_cursor_time (P1-002, P2-001, P2-002)", async () => {
    /**
     * Contract:
     * (a) ensureDefaultIndicatorsForPane returns [] without poisoning dedupKey when hydration is
     *     pending or hydration.scopeKey mismatches the pane's current scopeKey.
     * (b) A user-customized indicator applied with the same ID while preview is pending is NOT
     *     overwritten (0 apply calls for that ID).
     * (c) In replay mode, replay_cursor_time is forwarded to both preview and apply, and changing
     *     replay_cursor_time mid-flight invalidates the ensure run cleanly.
     * Defect caught: Applying against pending/stale scope, overwriting user indicator, or replay lookahead.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    let rev = 10;
    const bt7hPreview = createDeferred<AgentPreviewIndicatorResponse>();
    let holdBt7hPreview = false;
    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req) => {
      if (holdBt7hPreview && req.rule_spec?.indicator_id === "agent-bt7h") {
        holdBt7hPreview = false;
        return bt7hPreview.promise;
      }
      return {
        preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        root_symbol: "MES",
        contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
        timeframe: "135m",
        bar_count: 100,
        replay_cursor_time: req.replay_cursor_time ?? null,
        drawing_candidates: [],
        lines: [],
        markers: [],
        boxes: [],
      };
    });
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: req.replay_cursor_time ?? null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const livePane = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-guards",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    // (a) Pending hydration and mismatched scopeKey both return [] with 0 HTTP calls.
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        active_pane_id: "pane-1",
        active_pane: livePane,
        context_revision: 1,
        updated_at_utc: 1700000000,
        panes: [livePane],
      },
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "pending",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 0,
          bootId: "boot-guards",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([]);
    useAgentStore.setState({
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|45m|0",
          attempts: 1,
          bootId: "boot-guards",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([]);
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    // (b) Hydrated with matching scopeKey; user applies custom agent-bt7h while preview is pending.
    holdBt7hPreview = true;
    useAgentStore.setState({
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-guards",
        },
      },
    });
    const ensureLive = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(previewAgentIndicatorMock).toHaveBeenCalledWith(
        expect.objectContaining({
          rule_spec: expect.objectContaining({ indicator_id: "agent-bt7h" }),
        }),
        expect.any(AbortSignal),
      );
    });
    useAgentStore.setState((state) => ({
      indicatorsByPane: {
        ...state.indicatorsByPane,
        "pane-1": [
          ...(state.indicatorsByPane["pane-1"] ?? []),
          {
            indicator_id: "agent-bt7h",
            name: "User Custom BT_7H",
            tier: "rule_spec",
            spec_digest: "user-custom-bt7h",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: 1700000005,
            outputs: { lines: [], markers: [], boxes: [] },
          },
        ],
      },
    }));
    bt7hPreview.resolve({
      preview_token: "tok-bt7h-stale",
      spec_digest: "dig-agent-bt7h",
      tier: "rule_spec",
      detection_kind: "bt7h",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    });
    expect(await ensureLive).toEqual(["agent-session-breaks", "agent-trend-magic-20-5"]);
    expect(
      applyAgentIndicatorMock.mock.calls.map((c) => c[0].rule_spec?.indicator_id),
    ).toEqual(["agent-session-breaks", "agent-trend-magic-20-5"]);
    expect(
      useAgentStore
        .getState()
        .indicatorsByPane["pane-1"]?.find((i) => i.indicator_id === "agent-bt7h")?.name,
    ).toBe("User Custom BT_7H");

    // (c) Replay mode forwards replay_cursor_time to preview and apply; cursor move invalidates run.
    previewAgentIndicatorMock.mockClear();
    applyAgentIndicatorMock.mockClear();
    const replayPane = {
      ...livePane,
      playback_mode: "replay" as const,
      replay_cursor_time: 1700010000,
    };
    const replayPreview = createDeferred<AgentPreviewIndicatorResponse>();
    previewAgentIndicatorMock.mockImplementationOnce(() => replayPreview.promise);
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 50,
      active_pane_id: "pane-1",
      active_pane: replayPane,
      panes: [replayPane],
      updated_at_utc: 1700010000,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 2,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-guards",
        },
      },
    });
    const replayEnsure = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(previewAgentIndicatorMock).toHaveBeenCalledWith(
        expect.objectContaining({ replay_cursor_time: 1700010000 }),
        expect.any(AbortSignal),
      );
    });
    // Move replay cursor mid-flight -> invalidates ensure run (0 apply calls).
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 51,
      active_pane_id: "pane-1",
      active_pane: { ...replayPane, replay_cursor_time: 1700020000 },
      panes: [{ ...replayPane, replay_cursor_time: 1700020000 }],
      updated_at_utc: 1700020000,
    });
    replayPreview.resolve({
      preview_token: "tok-replay-old",
      spec_digest: "dig-agent-session-breaks",
      tier: "rule_spec",
      detection_kind: "session_breaks",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: 1700010000,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    });
    expect(await replayEnsure).toEqual([]);
    expect(applyAgentIndicatorMock).not.toHaveBeenCalled();

    // Fresh ensure at the new cursor forwards replay_cursor_time=1700020000 to both preview and apply.
    previewAgentIndicatorMock.mockClear();
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);
    for (const call of previewAgentIndicatorMock.mock.calls) {
      expect(call[0].replay_cursor_time).toBe(1700020000);
    }
    for (const call of applyAgentIndicatorMock.mock.calls) {
      expect(call[0].replay_cursor_time).toBe(1700020000);
    }
  });

  it("skips applyAgentIndicator when user dismisses default indicator while preview is pending (P1-002, P2-001)", async () => {
    /**
     * Contract: Re-checking dismissedDefaultIndicatorsByPane immediately before preview and
     * apply ensures dismissing an indicator while validate/preview is in flight sends 0
     * applyAgentIndicator requests for the dismissed indicator without failing the run.
     * Defect caught: Applying a default indicator after the user removed it mid-flight.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();
    removeAgentIndicatorMock.mockReset();

    const bt7hPreview = createDeferred<AgentPreviewIndicatorResponse>();
    let rev = 1;
    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req) => {
      if (req.rule_spec?.indicator_id === "agent-bt7h") {
        return bt7hPreview.promise;
      }
      return {
        preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        root_symbol: "MES",
        contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
        timeframe: "135m",
        bar_count: 100,
        replay_cursor_time: null,
        drawing_candidates: [],
        lines: [],
        markers: [],
        boxes: [],
      };
    });
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });
    removeAgentIndicatorMock.mockResolvedValueOnce({
      removed: true,
      indicator_id: "agent-bt7h",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 50,
      indicators: [],
    });

    const pane1 = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    useAgentStore.setState({
      workspaceContext: {
        workspace_id: "default",
        active_pane_id: "pane-1",
        active_pane: pane1,
        context_revision: 1,
        updated_at_utc: 1700000000,
        panes: [pane1],
      },
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-dismiss",
        },
      },
    });
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-dismiss",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );

    const ensurePromise = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(previewAgentIndicatorMock).toHaveBeenCalledWith(
        expect.objectContaining({
          rule_spec: expect.objectContaining({ indicator_id: "agent-bt7h" }),
        }),
        expect.any(AbortSignal),
      );
    });

    // User dismisses agent-bt7h while its preview is still pending.
    expect(await useAgentStore.getState().removeActiveIndicator("pane-1", "agent-bt7h")).toBe(true);
    bt7hPreview.resolve({
      preview_token: "tok-agent-bt7h",
      spec_digest: "dig-agent-bt7h",
      tier: "rule_spec",
      detection_kind: "bt7h",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    });

    const applied = await ensurePromise;
    expect(applied).toEqual(["agent-session-breaks", "agent-trend-magic-20-5"]);
    const appliedIndicatorIds = applyAgentIndicatorMock.mock.calls.map(
      (call) => call[0].rule_spec?.indicator_id,
    );
    expect(appliedIndicatorIds).not.toContain("agent-bt7h");
    expect(appliedIndicatorIds).toEqual(["agent-session-breaks", "agent-trend-magic-20-5"]);
  });

  it("aborts stale in-flight ensure and starts fresh run when paneScopeGen bumps on the same scopeKey (G4 R4 P1-001)", async () => {
    /**
     * Contract: Comparing prevActive.dedupKey === dedupKey (which includes capturedGen) aborts a
     * stale in-flight run and starts a fresh validate -> preview -> apply run when paneScopeGen
     * bumps on the exact same scopeKey (e.g. rapid MES -> MNQ -> MES).
     * Defect caught: Comparing inFlightScopeKey (omitting capturedGen) suppressing the fresh gen run.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    const firstValidate = createDeferred<AgentValidateIndicatorResponse>();
    let firstSignal: AbortSignal | undefined;
    let validateCalls = 0;
    let rev = 10;

    validateAgentIndicatorMock.mockImplementation(async (req, signal) => {
      validateCalls += 1;
      if (validateCalls === 1) {
        firstSignal = signal;
        return firstValidate.promise;
      }
      return {
        valid: true,
        validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
        tier: req.tier,
        spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        normalized_spec: req.rule_spec ?? null,
        errors: [],
        warnings: [],
        custom_code_enabled: false,
        sandbox_available: false,
      };
    });
    previewAgentIndicatorMock.mockImplementation(async (req) => ({
      preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}`,
      spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      detection_kind: req.rule_spec?.detection_rule.kind ?? null,
      workspace_id: req.workspace_id ?? "default",
      pane_id: req.pane_id ?? "pane-1",
      root_symbol: "MES",
      contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: null,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    }));
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const mesPane = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "live" as const,
      visible_time_range: null,
      replay_cursor_time: null,
      selected_object_ids: [] as string[],
    };
    const mnqPane = {
      ...mesPane,
      root_symbol: "MNQ" as const,
      contract_id: "CON.F.US.MNQ.Z26",
    };
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-r4",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: mesPane,
      panes: [mesPane],
      updated_at_utc: 1700000000,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r4",
        },
      },
    });

    // Start ensure at gen 0 (MES).
    const staleMesEnsure = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(validateCalls).toBe(1);
    });

    // Bump paneScopeGen twice via MES -> MNQ -> MES back onto the exact same MES scopeKey.
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: mnqPane,
      panes: [mnqPane],
      updated_at_utc: 1700000001,
    });
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 3,
      active_pane_id: "pane-1",
      active_pane: mesPane,
      panes: [mesPane],
      updated_at_utc: 1700000002,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 3,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r4",
        },
      },
    });

    const freshMesEnsure = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(firstSignal?.aborted).toBe(true);
    expect(await freshMesEnsure).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);

    firstValidate.resolve({
      valid: true,
      validation_token: "val-stale-gen0",
      tier: "rule_spec",
      spec_digest: "dig-stale-gen0",
      normalized_spec: AGENT_RULE_PRESETS.session_breaks,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    });
    await staleMesEnsure;
    expect(validateCalls).toBe(4);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
  });

  it("restarts ensure at new replay cursor before old preview resolves and retains dedupKey on completed soft-fail (G4 R5 P1-001, P1-002)", async () => {
    /**
     * Contract:
     * (a) dedupKey includes playbackMode and replayCursorTime so advancing replay cursor while an
     *     old preview is pending aborts the stale controller and immediately previews & applies at
     *     the new cursor BEFORE the old preview resolves.
     * (b) When a non-stale ensure pass finishes cleanly with soft-failed applyAgentIndicator POSTs,
     *     dedupKey is retained so repeat calls for the same tuple send 0 duplicate POSTs.
     * Defect caught: Blocked replay cursor recovery and retry-spam on failed apply POSTs.
     */
    useAgentStore.getState().reset();
    validateAgentIndicatorMock.mockReset();
    previewAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockReset();

    const oldPreview = createDeferred<AgentPreviewIndicatorResponse>();
    let oldSignal: AbortSignal | undefined;
    let holdOldPreview = true;
    let rev = 10;

    validateAgentIndicatorMock.mockImplementation(async (req) => ({
      valid: true,
      validation_token: `val-${req.rule_spec?.indicator_id ?? "unknown"}`,
      tier: req.tier,
      spec_digest: `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
      normalized_spec: req.rule_spec ?? null,
      errors: [],
      warnings: [],
      custom_code_enabled: false,
      sandbox_available: false,
    }));
    previewAgentIndicatorMock.mockImplementation(async (req, signal) => {
      if (holdOldPreview && req.replay_cursor_time === 1700010000) {
        holdOldPreview = false;
        oldSignal = signal;
        return oldPreview.promise;
      }
      return {
        preview_token: `tok-${req.rule_spec?.indicator_id ?? "unknown"}-${req.replay_cursor_time ?? "live"}`,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        root_symbol: "MES",
        contract_id: req.contract_id ?? "CON.F.US.MES.Z26",
        timeframe: "135m",
        bar_count: 100,
        replay_cursor_time: req.replay_cursor_time ?? null,
        drawing_candidates: [],
        lines: [],
        markers: [],
        boxes: [],
      };
    });
    applyAgentIndicatorMock.mockImplementation(async (req) => {
      rev += 1;
      return {
        applied: true,
        mode: "live_indicator",
        indicator_id: req.rule_spec?.indicator_id ?? "unknown",
        name: req.rule_spec?.name ?? "Unknown",
        tier: req.tier,
        detection_kind: req.rule_spec?.detection_rule.kind ?? null,
        spec_digest: req.spec_digest ?? `dig-${req.rule_spec?.indicator_id ?? "unknown"}`,
        workspace_id: req.workspace_id ?? "default",
        pane_id: req.pane_id ?? "pane-1",
        context_revision: rev,
        replay_cursor_time: req.replay_cursor_time ?? null,
        outputs: { lines: [], markers: [], boxes: [] },
      };
    });

    const replayPane = {
      pane_id: "pane-1",
      root_symbol: "MES" as const,
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m" as const,
      live_mode: false,
      playback_mode: "replay" as const,
      visible_time_range: null,
      replay_cursor_time: 1700010000,
      selected_object_ids: [] as string[],
    };
    useAgentStore.getState().applyHealthSnapshot(
      {
        connected: true,
        live: false,
        boot_id: "boot-r5",
        status_seq: 1,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      },
      "ws",
    );
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 1,
      active_pane_id: "pane-1",
      active_pane: replayPane,
      panes: [replayPane],
      updated_at_utc: 1700010000,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 1,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r5",
        },
      },
    });

    // (a) Hold preview pending at cursor 1700010000.
    const oldRun = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    await vi.waitFor(() => {
      expect(oldSignal).toBeDefined();
    });

    // Advance cursor to 1700020000 and call ensure BEFORE releasing oldPreview.
    const nextReplayPane = { ...replayPane, replay_cursor_time: 1700020000 };
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 2,
      active_pane_id: "pane-1",
      active_pane: nextReplayPane,
      panes: [nextReplayPane],
      updated_at_utc: 1700020000,
    });
    const newRun = useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1");
    expect(oldSignal?.aborted).toBe(true);
    expect(await newRun).toEqual([
      "agent-session-breaks",
      "agent-trend-magic-20-5",
      "agent-bt7h",
    ]);
    for (const call of applyAgentIndicatorMock.mock.calls) {
      expect(call[0].replay_cursor_time).toBe(1700020000);
    }

    oldPreview.resolve({
      preview_token: "tok-old-1700010000",
      spec_digest: "dig-agent-session-breaks",
      tier: "rule_spec",
      detection_kind: "session_breaks",
      workspace_id: "default",
      pane_id: "pane-1",
      root_symbol: "MES",
      contract_id: "CON.F.US.MES.Z26",
      timeframe: "135m",
      bar_count: 100,
      replay_cursor_time: 1700010000,
      drawing_candidates: [],
      lines: [],
      markers: [],
      boxes: [],
    });
    await oldRun;
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);

    // (b) Completed pass where apply rejects retains dedupKey (0 duplicate apply POSTs on repeat).
    applyAgentIndicatorMock.mockReset();
    applyAgentIndicatorMock.mockRejectedValue(new Error("Apply HTTP 500"));
    const livePane = {
      ...replayPane,
      playback_mode: "live" as const,
      replay_cursor_time: null,
    };
    useAgentStore.getState().applyWsContextUpdate({
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 50,
      active_pane_id: "pane-1",
      active_pane: livePane,
      panes: [livePane],
      updated_at_utc: 1700020100,
    });
    useAgentStore.setState({
      indicatorsByPane: { "pane-1": [] },
      hydrationByPane: {
        "pane-1": {
          status: "hydrated",
          gen: 2,
          scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|135m|0",
          attempts: 1,
          bootId: "boot-r5",
        },
      },
    });
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);

    // Second call on same tuple must send 0 additional apply POSTs.
    expect(await useAgentStore.getState().ensureDefaultIndicatorsForPane("pane-1")).toEqual([]);
    expect(applyAgentIndicatorMock).toHaveBeenCalledTimes(3);
  });
});
