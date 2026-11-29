// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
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
  AgentPreviewIndicatorRequest,
  AgentPreviewIndicatorResponse,
  AgentRemoveIndicatorResponse,
  AgentUndoRedoRequest,
  AgentValidateIndicatorRequest,
  AgentValidateIndicatorResponse,
  AgentWorkspaceSnapshot,
  BarsResponse,
  DrawingCommandRequest,
  DrawingCommandResponse,
  DrawingRecord,
  DrawingScopeResponse,
  LayoutRecord,
  OhlcvBar,
  PaneConfig,
  RootSymbol,
} from "../api/types";
import type { MarketWsClient } from "../api/wsClient";
import { BacktestOverlayPrimitive } from "../backtest/BacktestOverlayPrimitive";
import { useBacktestStore } from "../backtest/backtestStore";
import { ChartPane } from "../chart/ChartPane";
import { PaneFetchCoordinator } from "../chart/fetchGuard";
import { TopToolbar } from "../layout/TopToolbar";
import { useReplayStore } from "../replay/replayStore";
import { buildDrawingScopeKey, useDrawingStore } from "../store/drawingStore";
import { useLayoutStore } from "../store/layoutStore";
import { AgentPanel } from "./AgentPanel";
import {
  AGENT_CONTEXT_SYNC_DEBOUNCE_MS,
  AGENT_RULE_PRESETS,
  filterAgentOutputsByReplayCursor,
  registerPaneCaptureProvider,
  useAgentStore,
  type AgentTargetPaneInfo,
} from "./agentStore";

const candleSetData = vi.fn();
const volumeSetData = vi.fn();
const lineSetData = vi.fn();
const lineApplyOptions = vi.fn();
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
    params?: { workspace_id?: string; pane_id?: string },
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

vi.mock("../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/client")>();
  return {
    ...actual,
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
      params?: { workspace_id?: string; pane_id?: string },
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

  it("provides all 8 Tier 1 RuleSpec presets and filters outputs strictly by replayCursorTime", () => {
    /**
     * Contract: AGENT_RULE_PRESETS covers all 8 backend RuleSpec detection_rule.kind values with
     * spec_version='1.0', and filterAgentOutputsByReplayCursor clamps lines, markers, and boxes
     * strictly at cursorTime without future leakage.
     * Defect caught: Missing preset rule kinds or future FVG/OB/RSI points leaking into replay view.
     */
    const kinds = Object.values(AGENT_RULE_PRESETS).map((s) => s.detection_rule.kind);
    expect(kinds).toEqual([
      "fvg",
      "order_block",
      "liquidity_sweep",
      "ema",
      "session_vwap",
      "rsi",
      "ema_crossover",
      "price_threshold",
    ]);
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
      imageDataUrl: "data:image/png;base64,AAAA",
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

    // Oscillator line uses dedicated 'agent-oscillator' priceScaleId + margins
    expect(lineAddSeriesMock).toHaveBeenCalledWith(
      expect.objectContaining({ priceScaleId: "agent-oscillator" }),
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
});
