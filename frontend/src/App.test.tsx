// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError } from "./api/client";
import type {
  AgentContextUpdateRequest,
  AgentIndicatorsListResponse,
  AgentWorkspaceSnapshot,
  AlertsStatusSnapshot,
  BarsResponse,
  ContractsResponse,
  DrawingCommandRequest,
  DrawingCommandResponse,
  DrawingScopeResponse,
  LayoutPayload,
  LayoutRecord,
  RootSymbol,
  StatusResponse,
  TestTelegramAlertResponse,
  Timeframe,
  WsBarUpdateMessage,
  WsDrawingsUpdateMessage,
  WsErrorMessage,
  WsFeedStatusMessage,
  WsResyncRequiredMessage,
  WsSubscribedMessage,
} from "./api/types";
import type { WsConnectionState } from "./api/wsClient";
import { App } from "./App";
import { useAgentStore } from "./agent/agentStore";
import { useBacktestStore } from "./backtest/backtestStore";
import { useReplayStore } from "./replay/replayStore";
import { buildDrawingScopeKey, useDrawingStore } from "./store/drawingStore";
import { useLayoutStore } from "./store/layoutStore";

const mockWsConnect = vi.fn();
const mockWsDisconnect = vi.fn();
const mockWsSubscribe = vi.fn<(contractId: string, timeframe: Timeframe) => () => void>(
  () => () => {},
);
const clearCsrfTokenMock = vi.fn();

let feedStatusListeners = new Set<(msg: WsFeedStatusMessage) => void>();
let connectionStateListeners = new Set<(state: WsConnectionState) => void>();
let barUpdateListeners = new Set<(msg: WsBarUpdateMessage) => void>();
let resyncListeners = new Set<(msg: WsResyncRequiredMessage) => void>();
let errorListeners = new Set<(msg: WsErrorMessage) => void>();
let subscribedListeners = new Set<(msg: WsSubscribedMessage) => void>();
let drawingsUpdateListeners = new Set<(msg: WsDrawingsUpdateMessage) => void>();
let sessionExpiredListeners = new Set<(reason: string) => void>();
let useRealWsClient = false;

vi.mock("./api/wsClient", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./api/wsClient")>();
  return {
    ...actual,
    MarketWsClient: class MockMarketWsClient {
      connect = mockWsConnect;
      disconnect = mockWsDisconnect;
      subscribe = mockWsSubscribe;

      constructor(
        urlFactory?: () => string,
        verifySession?: (signal: AbortSignal) => Promise<boolean>,
      ) {
        if (useRealWsClient) {
          const real = new actual.MarketWsClient(urlFactory, verifySession);
          const origDisconnect = real.disconnect.bind(real);
          vi.spyOn(real, "disconnect").mockImplementation(() => {
            mockWsDisconnect();
            origDisconnect();
          });
          return real as unknown as MockMarketWsClient;
        }
      }

    onConnectionState(listener: (state: WsConnectionState) => void) {
      connectionStateListeners.add(listener);
      return () => {
        connectionStateListeners.delete(listener);
      };
    }

    onFeedStatus(listener: (msg: WsFeedStatusMessage) => void) {
      feedStatusListeners.add(listener);
      return () => {
        feedStatusListeners.delete(listener);
      };
    }

    onBarUpdate(listener: (msg: WsBarUpdateMessage) => void) {
      barUpdateListeners.add(listener);
      return () => {
        barUpdateListeners.delete(listener);
      };
    }

    onResyncRequired(listener: (msg: WsResyncRequiredMessage) => void) {
      resyncListeners.add(listener);
      return () => {
        resyncListeners.delete(listener);
      };
    }

    onError(listener: (msg: WsErrorMessage) => void) {
      errorListeners.add(listener);
      return () => {
        errorListeners.delete(listener);
      };
    }

    onSubscribed(listener: (msg: WsSubscribedMessage) => void) {
      subscribedListeners.add(listener);
      return () => {
        subscribedListeners.delete(listener);
      };
    }

    onDrawingsUpdate(listener: (msg: WsDrawingsUpdateMessage) => void) {
      drawingsUpdateListeners.add(listener);
      return () => {
        drawingsUpdateListeners.delete(listener);
      };
    }

      onSessionExpired(listener: (reason: string) => void) {
        sessionExpiredListeners.add(listener);
        return () => {
          sessionExpiredListeners.delete(listener);
        };
      }
    },
  };
});

const appAttachPrimitiveMock = vi.fn();
const appDetachPrimitiveMock = vi.fn();
const appApplyOptionsMock = vi.fn();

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
    createSeriesMarkers: vi.fn(() => ({
      setMarkers: vi.fn(),
      markers: () => [],
      detach: vi.fn(),
    })),
    createChart: vi.fn(() => {
      let candleSeriesApi: unknown;
      const timeScaleApi = {
        fitContent: vi.fn(),
        width: () => 530,
        height: () => 28,
        timeToCoordinate: () => 100,
        coordinateToTime: () => null,
        logicalToCoordinate: () => 100,
        coordinateToLogical: () => 0,
        subscribeVisibleTimeRangeChange: vi.fn(),
        unsubscribeVisibleTimeRangeChange: vi.fn(),
        getVisibleRange: vi.fn(() => null),
        setVisibleRange: vi.fn(),
      };
      const chartApi = {
        addSeries: vi.fn((seriesType: unknown) => {
          if (seriesType === CandlestickSeries) {
            candleSeriesApi = {
              setData: vi.fn(),
              update: vi.fn(),
              attachPrimitive: vi.fn((primitive: { attached?: (param: unknown) => void }) => {
                appAttachPrimitiveMock(primitive);
                primitive.attached?.({
                  chart: chartApi,
                  series: candleSeriesApi,
                  requestUpdate: vi.fn(),
                  horzScaleBehavior: {},
                });
              }),
              detachPrimitive: vi.fn((primitive: { detached?: () => void }) => {
                appDetachPrimitiveMock(primitive);
                primitive.detached?.();
              }),
              priceToCoordinate: vi.fn((price: number) => (5050 - price) * 4),
              coordinateToPrice: vi.fn((y: number) => 5050 - y / 4),
              priceScale: () => ({ applyOptions: vi.fn() }),
            };
            return candleSeriesApi;
          }
          return {
            setData: vi.fn(),
            update: vi.fn(),
            priceScale: () => ({ applyOptions: vi.fn() }),
          };
        }),
        subscribeCrosshairMove: vi.fn(),
        unsubscribeCrosshairMove: vi.fn(),
        subscribeClick: vi.fn(),
        unsubscribeClick: vi.fn(),
        setCrosshairPosition: vi.fn(),
        clearCrosshairPosition: vi.fn(),
        applyOptions: appApplyOptionsMock,
        remove: vi.fn(),
        timeScale: () => timeScaleApi,
      };
      return chartApi;
    }),
  };
});

const loginMock = vi.fn<
  (password: string, signal?: AbortSignal) => Promise<{ authenticated: boolean; csrf_token: string }>
>();
const logoutMock = vi.fn<(signal?: AbortSignal) => Promise<{ authenticated: boolean }>>();
const fetchSessionMock = vi.fn<
  (signal?: AbortSignal) => Promise<{ authenticated: boolean; csrf_token: string }>
>();
const fetchStatusMock = vi.fn<(signal?: AbortSignal) => Promise<StatusResponse>>();
const listLayoutsMock = vi.fn<(signal?: AbortSignal) => Promise<LayoutRecord[]>>();
const createLayoutMock = vi.fn<
  (payload: LayoutPayload, signal?: AbortSignal) => Promise<LayoutRecord>
>();
const updateLayoutMock = vi.fn<
  (layoutId: string, payload: LayoutPayload, signal?: AbortSignal) => Promise<LayoutRecord>
>();
const deleteLayoutMock = vi.fn<
  (layoutId: string, signal?: AbortSignal) => Promise<{ deleted: boolean; id: string }>
>();
const fetchContractsMock = vi.fn<
  (
    symbols?: readonly RootSymbol[],
    live?: boolean,
    signal?: AbortSignal,
  ) => Promise<ContractsResponse>
>();
const fetchBarsMock = vi.fn<
  (params: { contract_id: string; timeframe: Timeframe }, signal?: AbortSignal) => Promise<BarsResponse>
>();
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
const undoDrawingCommandMock = vi.fn();
const redoDrawingCommandMock = vi.fn();
const clearDrawingsMock = vi.fn();
const setScannerEnabledMock = vi.fn<
  (enabled: boolean, signal?: AbortSignal) => Promise<AlertsStatusSnapshot>
>();
const sendTestTelegramAlertMock = vi.fn<
  (signal?: AbortSignal) => Promise<TestTelegramAlertResponse>
>();
const resumeFeedMock = vi.fn<
  (
    options?: { force_clear_uncertain?: boolean },
    signal?: AbortSignal,
  ) => Promise<{
    resumed: boolean;
    reason: string;
    previous_pause_reason?: string | null;
    feed_state: string;
    hub_paused: boolean;
    pause_reason: string | null;
  }>
>();
const updateAgentContextMock = vi.fn<
  (payload: AgentContextUpdateRequest, signal?: AbortSignal) => Promise<AgentWorkspaceSnapshot>
>();
const fetchAgentIndicatorsMock = vi.fn<
  (
    params?: { workspace_id?: string; pane_id?: string; show_closed_bt7h?: boolean },
    signal?: AbortSignal,
  ) => Promise<AgentIndicatorsListResponse>
>();

vi.mock("./api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./api/client")>();
  return {
    ...actual,
    clearCsrfToken: () => {
      clearCsrfTokenMock();
      actual.clearCsrfToken();
    },
    login: (password: string, signal?: AbortSignal) => loginMock(password, signal),
    logout: (signal?: AbortSignal) => logoutMock(signal),
    fetchSession: (signal?: AbortSignal) => fetchSessionMock(signal),
    fetchStatus: (signal?: AbortSignal) => fetchStatusMock(signal),
    listLayouts: (signal?: AbortSignal) => listLayoutsMock(signal),
    createLayout: (payload: LayoutPayload, signal?: AbortSignal) =>
      createLayoutMock(payload, signal),
    updateLayout: (layoutId: string, payload: LayoutPayload, signal?: AbortSignal) =>
      updateLayoutMock(layoutId, payload, signal),
    deleteLayout: (layoutId: string, signal?: AbortSignal) =>
      deleteLayoutMock(layoutId, signal),
    fetchContracts: (
      symbols?: readonly RootSymbol[],
      live?: boolean,
      signal?: AbortSignal,
    ) => fetchContractsMock(symbols, live, signal),
    fetchBars: (
      params: { contract_id: string; timeframe: Timeframe },
      signal?: AbortSignal,
    ) => fetchBarsMock(params, signal),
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
    undoDrawingCommand: (symbol: RootSymbol, request: unknown, signal?: AbortSignal) =>
      undoDrawingCommandMock(symbol, request, signal),
    redoDrawingCommand: (symbol: RootSymbol, request: unknown, signal?: AbortSignal) =>
      redoDrawingCommandMock(symbol, request, signal),
    clearDrawings: (symbol: RootSymbol, params: unknown, signal?: AbortSignal) =>
      clearDrawingsMock(symbol, params, signal),
    setScannerEnabled: (enabled: boolean, signal?: AbortSignal) =>
      setScannerEnabledMock(enabled, signal),
    sendTestTelegramAlert: (signal?: AbortSignal) => sendTestTelegramAlertMock(signal),
    resumeFeed: (options?: { force_clear_uncertain?: boolean }, signal?: AbortSignal) =>
      resumeFeedMock(options, signal),
    updateAgentContext: (payload: AgentContextUpdateRequest, signal?: AbortSignal) =>
      updateAgentContextMock(payload, signal),
    fetchAgentIndicators: (
      params?: { workspace_id?: string; pane_id?: string; show_closed_bt7h?: boolean },
      signal?: AbortSignal,
    ) => fetchAgentIndicatorsMock(params, signal),
    fetchChartSettings: () =>
      Promise.resolve({
        settings: null,
        custom_timeframes: [],
        crosshair_magnet_locked: false,
        hide_bar_marks: false,
        templates: [],
      }),
    saveChartSettingsState: () =>
      Promise.resolve({
        settings: null,
        custom_timeframes: [],
        crosshair_magnet_locked: false,
        hide_bar_marks: false,
        templates: [],
      }),
    upsertChartSettingTemplate: () => Promise.resolve({ templates: [] }),
    deleteChartSettingTemplate: () => Promise.resolve({ deleted: true, templates: [] }),
  };
});

class MockResizeObserver {
  observe = vi.fn();
  unobserve = vi.fn();
  disconnect = vi.fn();
}

const SAMPLE_LAYOUT: LayoutRecord = {
  id: "layout-1",
  name: "Default Sim",
  template_id: "1-single",
  panes: [
    {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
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

async function flushMicrotasks(rounds = 6): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

describe("App bootstrap and R03 503 recovery (P1-R3-03, P1-R3-04, P2-005)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    loginMock.mockReset();
    logoutMock.mockReset();
    fetchSessionMock.mockReset();
    fetchStatusMock.mockReset();
    listLayoutsMock.mockReset();
    createLayoutMock.mockReset();
    updateLayoutMock.mockReset();
    deleteLayoutMock.mockReset();
    fetchContractsMock.mockReset();
    fetchBarsMock.mockReset();
    fetchDrawingsMock.mockReset();
    postDrawingCommandMock.mockReset();
    undoDrawingCommandMock.mockReset();
    redoDrawingCommandMock.mockReset();
    clearDrawingsMock.mockReset();
    setScannerEnabledMock.mockReset();
    sendTestTelegramAlertMock.mockReset();
    resumeFeedMock.mockReset();
    updateAgentContextMock.mockReset();
    fetchAgentIndicatorsMock.mockReset();
    fetchDrawingsMock.mockResolvedValue({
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
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });
    clearCsrfTokenMock.mockReset();
    useLayoutStore.getState().setAuthErrorHandler(null);
    useLayoutStore.getState().reset();
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    useAgentStore.getState().setAuthErrorHandler(null);
    useAgentStore.getState().reset();
    feedStatusListeners = new Set();
    connectionStateListeners = new Set();
    barUpdateListeners = new Set();
    resyncListeners = new Set();
    errorListeners = new Set();
    subscribedListeners = new Set();
    drawingsUpdateListeners = new Set();
    sessionExpiredListeners = new Set();
    useRealWsClient = false;
    vi.stubGlobal("ResizeObserver", MockResizeObserver);
  });

  afterEach(() => {
    vi.useRealTimers();
    cleanup();
    useLayoutStore.getState().setAuthErrorHandler(null);
    useLayoutStore.getState().reset();
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    useAgentStore.getState().setAuthErrorHandler(null);
    useAgentStore.getState().reset();
    vi.unstubAllGlobals();
  });

  it("retries GET /api/contracts via bounded backoff timer without WS feed_status LIVE event (P1-01, P2-001)", async () => {
    /**
     * Contract: When initial /api/contracts returns 503 while feed_status stays DISCONNECTED,
     * App autonomously retries /api/contracts via its bounded exponential-backoff timer (2s initial)
     * without requiring any WS feed_status: LIVE event.
     * Defect caught: Startup 503 deadlock when LiveFeedService._contracts is empty and feed stays DISCONNECTED.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock
      .mockResolvedValueOnce({
        connected: false,
        live: false,
        feed_state: "DISCONNECTED",
      })
      .mockResolvedValue({
        connected: false,
        live: false,
        feed_state: "DISCONNECTED",
      });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock
      .mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"))
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        {
          time: 1000,
          open: 5000,
          high: 5002,
          low: 4999,
          close: 5001,
          volume: 10,
          is_closed: true,
        },
      ],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
    expect(mockWsConnect).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();
    expect(screen.getByText("Unresolved")).toBeTruthy();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1999);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
    expect(fetchBarsMock).toHaveBeenCalled();
  });

  it("caps automatic 503 retries at 12 attempts with [2s, 4s, 8s, 15s] backoff and resets on manual retry", async () => {
    /**
     * Contract: Auto-retry uses [2000, 4000, 8000, 15000] ms exponential backoff, stops after
     * 12 automatic attempts, and resets the counter when Retry Contracts is clicked manually.
     * Defect caught: Unbounded retry loops or missing counter reset on manual retry.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: false,
      live: false,
      feed_state: "DISCONNECTED",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValue(new ApiError(503, "TopstepX is not connected"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);

    const expectedDelays = [
      2000, 4000, 8000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000,
    ];
    for (let i = 0; i < expectedDelays.length; i += 1) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(expectedDelays[i]!);
        await flushMicrotasks();
      });
      expect(fetchContractsMock).toHaveBeenCalledTimes(i + 2);
    }

    // 12 automatic attempts reached -> no further automatic retries
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(13);

    // Manual Retry Contracts resets counter and restarts backoff cycle
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(14);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(15);
  });

  it("keeps Retry Contracts visible on HTTP 200 with selected=null and resolves on retry (P2-002)", async () => {
    /**
     * Contract: When /api/contracts returns HTTP 200 with selected=null for a symbol, App keeps
     * the mode unresolved, surfaces a per-symbol failure summary, merges resolved symbols, and
     * keeps Retry Contracts visible until subsequent retry resolves all symbols.
     * Defect caught: Partial contract failure treated as fully resolved because HTTP status was 200.
     */
    const twoPaneLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      template_id: "2-cols",
      panes: [
        SAMPLE_LAYOUT.panes[0]!,
        {
          pane_id: "pane-2",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
        },
      ],
    };
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([twoPaneLayout]);
    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
          MNQ: {
            selected: null,
            error_type: "UpstreamTimeoutError",
            error: "Timed out querying MNQ",
          },
        },
      })
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
          MNQ: {
            selected: { id: "CON.F.US.MNQ.H26" },
            error_type: null,
            error: null,
          },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(screen.getByText("Unresolved")).toBeTruthy();
    expect(screen.getByRole("button", { name: /retry contracts/i })).toBeTruthy();
    expect(screen.getByText(/MNQ \(UpstreamTimeoutError\)/)).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: /retry contracts/i }));
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(screen.getByText("CON.F.US.MNQ.H26")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
  });

  it("aborts pending fetchContracts on unmount and never calls wsClient.connect()", async () => {
    /**
     * Contract: Unmounting App while bootstrap fetchContracts is in flight aborts the
     * AbortController signal and propagates AbortError without calling wsClient.connect().
     * Defect caught: Swallowed AbortError leaking WebSocket connections after unmount (P1-R3-04).
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);

    let capturedSignal: AbortSignal | undefined;
    fetchContractsMock.mockImplementation((_symbols, _live, signal) => {
      capturedSignal = signal;
      return new Promise<ContractsResponse>((_resolve, reject) => {
        signal?.addEventListener("abort", () => {
          reject(new DOMException("The operation was aborted.", "AbortError"));
        });
      });
    });

    const { unmount } = render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
    expect(capturedSignal?.aborted).toBe(false);

    await act(async () => {
      unmount();
      await flushMicrotasks();
    });

    expect(capturedSignal?.aborted).toBe(true);
    expect(mockWsConnect).not.toHaveBeenCalled();
  });

  it("aborts handleLogin bootstrap fetchContracts on unmount and never calls wsClient.connect() (P1-02, P2-003)", async () => {
    /**
     * Contract: Starting from 401 and submitting login passes an App-owned AbortSignal through
     * login() and bootstrapWorkspace(), aborts on unmount, and never invokes wsClient.connect().
     * Defect caught: handleLogin running un-cancellable bootstrap that connects WS after unmount.
     */
    fetchSessionMock
      .mockRejectedValueOnce(new ApiError(401, "Authentication required"))
      .mockResolvedValue({
        authenticated: true,
        csrf_token: "csrf-token-login-123",
      });

    let loginSignal: AbortSignal | undefined;
    loginMock.mockImplementation((_password, signal) => {
      loginSignal = signal;
      return Promise.resolve({
        authenticated: true,
        csrf_token: "csrf-token-login-123",
      });
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);

    let capturedSignal: AbortSignal | undefined;
    let resolvePending!: (value: ContractsResponse) => void;
    fetchContractsMock.mockImplementation((_symbols, _live, signal) => {
      capturedSignal = signal;
      return new Promise<ContractsResponse>((resolve) => {
        resolvePending = resolve;
      });
    });

    const { unmount } = render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    fireEvent.change(screen.getByLabelText("Terminal password"), {
      target: { value: "terminal-secret" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Unlock Terminal" }));
      await flushMicrotasks();
    });

    expect(loginMock).toHaveBeenCalledTimes(1);
    expect(loginSignal).toBeDefined();
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
    expect(capturedSignal).toBeDefined();
    expect(capturedSignal?.aborted).toBe(false);

    await act(async () => {
      unmount();
      resolvePending({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      });
      await flushMicrotasks();
    });

    expect(capturedSignal?.aborted).toBe(true);
    expect(mockWsConnect).not.toHaveBeenCalled();
  });

  it("observes concurrent fetchStatus and fetchContracts rejections without unhandledrejection (P1-03)", async () => {
    /**
     * Contract: When both fetchStatus and fetchContracts reject concurrently during Retry Contracts,
     * Promise.allSettled attaches handlers synchronously to both promises so zero unhandledrejection
     * events fire.
     * Defect caught: Detached statusPromise leaking unhandledrejection when fetchContracts fails first.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValueOnce({
      connected: false,
      live: false,
      feed_state: "DISCONNECTED",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    let rejectStatus!: (reason?: unknown) => void;
    let rejectContracts!: (reason?: unknown) => void;
    fetchStatusMock.mockImplementationOnce(
      () =>
        new Promise<StatusResponse>((_resolve, reject) => {
          rejectStatus = reject;
        }),
    );
    fetchContractsMock.mockImplementationOnce(
      () =>
        new Promise<ContractsResponse>((_resolve, reject) => {
          rejectContracts = reject;
        }),
    );

    const unhandledRejections: unknown[] = [];
    const onWindowUnhandled = (event: PromiseRejectionEvent) => {
      unhandledRejections.push(event.reason);
    };
    window.addEventListener("unhandledrejection", onWindowUnhandled);

    try {
      await act(async () => {
        fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
        await flushMicrotasks();
      });

      await act(async () => {
        rejectContracts(new ApiError(503, "contracts unavailable"));
        rejectStatus(new ApiError(503, "status unavailable"));
        await flushMicrotasks();
      });

      await new Promise<void>((resolve) => {
        setTimeout(resolve, 0);
      });

      expect(unhandledRejections).toEqual([]);
      expect(screen.getByRole("button", { name: /retry contracts/i })).toBeTruthy();
    } finally {
      window.removeEventListener("unhandledrejection", onWindowUnhandled);
    }
  });

  it("aborts and epoch-guards pending layout-switch fetchContracts across Logout -> Login (P1-02)", async () => {
    /**
     * Contract: Switching layouts passes a dedicated layoutResolveControllerRef AbortSignal to
     * fetchContractsForModes and binds completion to sessionEpochRef. Across Logout -> Login,
     * the stale signal is aborted and a late-resolving stale response never overwrites new
     * session contracts, loadError, or contractsPendingRetry.
     * Defect caught: Un-cancelled layout switch request mutating state after session change.
     */
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };
    const newSessionLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-new-session",
      name: "New Session Live",
      is_default: true,
      panes: [
        {
          pane_id: "pane-new",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-session-1",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock
      .mockResolvedValueOnce([SAMPLE_LAYOUT, liveLayout])
      .mockResolvedValueOnce([newSessionLayout]);
    logoutMock.mockResolvedValue({ authenticated: false });
    loginMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-session-2",
    });

    let staleSignal: AbortSignal | undefined;
    let resolveStaleLayout!: (value: ContractsResponse) => void;
    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      })
      .mockImplementationOnce((_symbols, _live, signal) => {
        staleSignal = signal;
        return new Promise<ContractsResponse>((resolve) => {
          resolveStaleLayout = resolve;
        });
      })
      .mockResolvedValueOnce({
        live: true,
        contracts: {
          MNQ: {
            selected: { id: "CON.F.US.MNQ.NEW" },
            error_type: null,
            error: null,
          },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: true,
      contract_id: "CON.F.US.MNQ.NEW",
      root_symbol: "MNQ",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();

    // Switch layout -> starts pending fetchContracts for live_mode=true
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(staleSignal).toBeDefined();
    expect(staleSignal?.aborted).toBe(false);

    // Logout -> aborts staleSignal and advances sessionEpochRef
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Logout" }));
      await flushMicrotasks();
    });
    expect(staleSignal?.aborted).toBe(true);

    // Login into new session -> resolves CON.F.US.MNQ.NEW
    fireEvent.change(screen.getByLabelText("Terminal password"), {
      target: { value: "terminal-secret" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Unlock Terminal" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(3);
    expect(screen.getByText(/CON\.F\.US\.MNQ\.NEW/)).toBeTruthy();

    // Late resolution of stale layout switch with partial failure & stale contract ID
    await act(async () => {
      resolveStaleLayout({
        live: true,
        contracts: {
          MNQ: {
            selected: { id: "CON.F.US.MNQ.STALE" },
            error_type: null,
            error: null,
          },
          MYM: {
            selected: null,
            error_type: "StaleLayoutError",
            error: "Should be ignored across sessions",
          },
        },
      });
      await flushMicrotasks();
    });

    expect(staleSignal?.aborted).toBe(true);
    expect(screen.getByText(/CON\.F\.US\.MNQ\.NEW/)).toBeTruthy();
    expect(screen.queryByText(/CON\.F\.US\.MNQ\.STALE/)).toBeNull();
    expect(screen.queryByText(/StaleLayoutError/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
  });

  it("surfaces inbound WS error frames via wsClient.onError in loadError (P1-01)", async () => {
    /**
     * Contract: When /ws/market emits { type: "error", detail }, App surfaces detail
     * visibly in the header error banner via wsClient.onError.
     * Defect caught: Server WS error frames silently dropped without user visibility.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    act(() => {
      for (const listener of errorListeners) {
        listener({ type: "error", detail: "Timeframe '3m' is not enabled" });
      }
    });

    expect(screen.getByText("Timeframe '3m' is not enabled")).toBeTruthy();
  });

  it("mutually aborts and generation-guards retryUnresolvedContracts vs layout-switch fetchContracts (P1-R5-01)", async () => {
    /**
     * Contract: Starting a layout-switch contract fetch aborts an in-flight retryUnresolvedContracts
     * request and advances contractResolveGenerationRef so that a late-resolving oldRetryDeferred
     * (even if transport ignores AbortSignal) cannot clobber fresh layout-switch contracts,
     * cleared error banner, or cleared Retry Contracts state.
     * Defect caught: Out-of-order retryUnresolvedContracts vs layout-switch overwriting fresh contracts.
     */
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT, liveLayout]);

    let oldRetrySignal: AbortSignal | undefined;
    let resolveOldRetry!: (value: ContractsResponse) => void;
    let liveSwitchSignal: AbortSignal | undefined;

    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: null,
            error_type: "InitialTimeout",
            error: "Timed out querying MES",
          },
        },
      })
      .mockImplementationOnce((_symbols, _live, signal) => {
        oldRetrySignal = signal;
        return new Promise<ContractsResponse>((resolve) => {
          resolveOldRetry = resolve;
        });
      })
      .mockImplementationOnce((_symbols, _live, signal) => {
        liveSwitchSignal = signal;
        return new Promise<ContractsResponse>(() => {
          // Aborted before resolving when user switches back to SAMPLE_LAYOUT
        });
      })
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.FRESH" },
            error_type: null,
            error: null,
          },
        },
      });

    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.FRESH",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();
    expect(screen.getByText(/MES \(InitialTimeout\)/)).toBeTruthy();

    // Start retryUnresolvedContracts (pending oldRetryDeferred)
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(oldRetrySignal?.aborted).toBe(false);

    // Switch to Live MNQ layout, then immediately back to Default Sim layout
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(3);
    expect(oldRetrySignal?.aborted).toBe(true);
    expect(liveSwitchSignal?.aborted).toBe(false);

    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-1" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(4);
    expect(liveSwitchSignal?.aborted).toBe(true);
    expect(screen.getByText(/CON\.F\.US\.MES\.FRESH/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
    expect(screen.queryByText(/Incomplete contracts/)).toBeNull();

    // Late resolution of oldRetryDeferred with stale contract ID and partial selected=null failure
    await act(async () => {
      resolveOldRetry({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.STALE" },
            error_type: null,
            error: null,
          },
          MNQ: {
            selected: null,
            error_type: "LateRetryError",
            error: "Stale retry partial failure",
          },
        },
      });
      await flushMicrotasks();
    });

    expect(screen.getByText(/CON\.F\.US\.MES\.FRESH/)).toBeTruthy();
    expect(screen.queryByText(/CON\.F\.US\.MES\.STALE/)).toBeNull();
    expect(screen.queryByText(/LateRetryError/)).toBeNull();
    expect(screen.queryByText(/Incomplete contracts/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
  });

  it("adopts active Live layout unresolved modes when retryUnresolvedContracts aborts layout switch (P1-R6-01)", async () => {
    /**
     * Contract: When Sim bootstrap is incomplete (unresolvedModesRef has false) and user switches
     * to a Live layout whose fetchContracts is in flight, the 2000ms auto-retry timer aborting
     * layoutResolveControllerRef requests BOTH Sim (live=false) and Live (live=true) and resolves
     * the active Live layout cleanly.
     * Defect caught: retryUnresolvedContracts dropping active layout mode on mutual cancellation.
     */
    vi.useFakeTimers();
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT, liveLayout]);

    let liveSwitchSignal: AbortSignal | undefined;
    const requestedLiveModes: boolean[] = [];

    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: null,
            error_type: "InitialTimeout",
            error: "Timed out querying MES",
          },
        },
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        liveSwitchSignal = signal;
        expect(live).toBe(true);
        return new Promise<ContractsResponse>((_resolve, reject) => {
          signal?.addEventListener("abort", () => {
            reject(new DOMException("The operation was aborted.", "AbortError"));
          });
        });
      })
      .mockImplementation(async (_symbols, live) => {
        const isLive = Boolean(live);
        requestedLiveModes.push(isLive);
        if (!isLive) {
          return {
            live: false,
            contracts: {
              MES: {
                selected: { id: "CON.F.US.MES.H26" },
                error_type: null,
                error: null,
              },
            },
          };
        }
        return {
          live: true,
          contracts: {
            MNQ: {
              selected: { id: "CON.F.US.MNQ.H26" },
              error_type: null,
              error: null,
            },
          },
        };
      });

    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: true,
      contract_id: "CON.F.US.MNQ.H26",
      root_symbol: "MNQ",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(liveSwitchSignal?.aborted).toBe(false);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
      await flushMicrotasks();
    });

    expect(liveSwitchSignal?.aborted).toBe(true);
    expect(requestedLiveModes).toContain(false);
    expect(requestedLiveModes).toContain(true);
    expect(screen.getByText(/CON\.F\.US\.MNQ\.H26/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
    expect(screen.queryByText(/Incomplete contracts/)).toBeNull();
  });

  it("retains unresolved mode and auto-retries when switching to Live fails with network TypeError (P1-R8-01, P2-001)", async () => {
    /**
     * Contract: When Sim bootstrap succeeds and switching to a Live layout fails with a transient
     * network TypeError("Failed to fetch"), App surfaces the error message alongside "Retry Contracts",
     * records live=true in unresolvedModesRef, and autonomously retries live=true after 2000ms.
     * Defect caught: applyContractResolutionError ignoring non-503 transient errors and stranding Retry Contracts.
     */
    vi.useFakeTimers();
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT, liveLayout]);

    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      })
      .mockRejectedValueOnce(new TypeError("Failed to fetch"))
      .mockResolvedValueOnce({
        live: true,
        contracts: {
          MNQ: {
            selected: { id: "CON.F.US.MNQ.H26" },
            error_type: null,
            error: null,
          },
        },
      });

    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();

    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(fetchContractsMock.mock.calls[1]?.[1]).toBe(true);
    expect(screen.getByText(/Live: Failed to fetch/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(3);
    expect(fetchContractsMock.mock.calls[2]?.[1]).toBe(true);
    expect(screen.getByText("CON.F.US.MNQ.H26")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
    expect(screen.queryByText(/Live: Failed to fetch/)).toBeNull();
  });

  it("isolates per-mode failures in fetchContractsForModes so Live resolves when Sim rejects (P1-R10-01)", async () => {
    /**
     * Contract: When initial Sim bootstrap is incomplete, switching to a Live layout is pending,
     * and the 2000ms auto-retry runs [false, true], a TypeError("Sim transport error") on Sim
     * (live=false) does not abort Live (live=true): Live still requests and resolves
     * CON.F.US.MNQ.H26 onto the active Live pane, "Sim: Sim transport error" surfaces, and the
     * subsequent 4000ms auto-retry requests only Sim (live=false) while Live stays resolved.
     * Defect caught: Per-mode exception in fetchContractsForModes aborting remaining modes in batch.
     */
    vi.useFakeTimers();
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT, liveLayout]);

    let liveSwitchSignal: AbortSignal | undefined;
    const retry1Modes: boolean[] = [];
    const retry2Modes: boolean[] = [];

    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: {
            selected: null,
            error_type: "InitialTimeout",
            error: "Timed out querying MES",
          },
        },
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        liveSwitchSignal = signal;
        expect(live).toBe(true);
        return new Promise<ContractsResponse>((_resolve, reject) => {
          signal?.addEventListener("abort", () => {
            reject(new DOMException("The operation was aborted.", "AbortError"));
          });
        });
      })
      .mockImplementationOnce(async (_symbols, live) => {
        const isLive = Boolean(live);
        retry1Modes.push(isLive);
        expect(isLive).toBe(false);
        throw new TypeError("Sim transport error");
      })
      .mockImplementationOnce(async (_symbols, live) => {
        const isLive = Boolean(live);
        retry1Modes.push(isLive);
        expect(isLive).toBe(true);
        return {
          live: true,
          contracts: {
            MNQ: {
              selected: { id: "CON.F.US.MNQ.H26" },
              error_type: null,
              error: null,
            },
          },
        };
      })
      .mockImplementationOnce(async (_symbols, live) => {
        const isLive = Boolean(live);
        retry2Modes.push(isLive);
        expect(isLive).toBe(false);
        return {
          live: false,
          contracts: {
            MES: {
              selected: { id: "CON.F.US.MES.H26" },
              error_type: null,
              error: null,
            },
          },
        };
      });

    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: true,
      contract_id: "CON.F.US.MNQ.H26",
      root_symbol: "MNQ",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(liveSwitchSignal?.aborted).toBe(false);

    // First auto-retry (2000ms): Sim rejects with TypeError, Live still resolves MNQ
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
      await flushMicrotasks();
    });

    expect(liveSwitchSignal?.aborted).toBe(true);
    expect(retry1Modes).toEqual([false, true]);
    expect(screen.getByText(/CON\.F\.US\.MNQ\.H26/)).toBeTruthy();
    expect(screen.getByText(/Sim: Sim transport error/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    // Subsequent auto-retry (4000ms): only Sim (live=false) is requested; Live remains resolved
    await act(async () => {
      await vi.advanceTimersByTimeAsync(4000);
      await flushMicrotasks();
    });

    expect(retry2Modes).toEqual([false]);
    expect(fetchContractsMock).toHaveBeenCalledTimes(5);
    expect(screen.getByText(/CON\.F\.US\.MNQ\.H26/)).toBeTruthy();
    expect(screen.queryByText(/Sim: Sim transport error/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
  });

  it("invalidates session without calling wsClient.connect or scheduling retries when bootstrap fetchContracts returns 401 (P1-R11-01)", async () => {
    /**
     * Contract: When fetchSession, fetchStatus, and listLayouts succeed during mount bootstrap
     * but fetchContracts rejects with ApiError(401), App re-throws past wsClient.connect(),
     * clears partial bootstrap state via invalidateSessionLocally, renders the login gate,
     * and schedules zero further fetchContracts retries.
     * Defect caught: bootstrapWorkspace swallowing 401 from fetchContracts and opening WS anyway.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValueOnce(new ApiError(401, "Session expired"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(mockWsConnect).not.toHaveBeenCalled();
    expect(screen.queryByRole("button", { name: "Retry Contracts" })).toBeNull();
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
  });

  it("invalidates session and surfaces 403 error when handleLogin bootstrap fetchContracts returns 403 (P1-R11-01)", async () => {
    /**
     * Contract: When login() succeeds and bootstrapWorkspace fetchContracts rejects with
     * ApiError(403), handleLogin calls invalidateSessionLocally(err.message), never calls
     * wsClient.connect(), returns to the login gate with the 403 error, and schedules zero retries.
     * Defect caught: handleLogin bootstrap swallowing 403 and leaving authenticated/retry state.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockRejectedValueOnce(new ApiError(401, "Authentication required"));
    loginMock.mockResolvedValueOnce({
      authenticated: true,
      csrf_token: "csrf-token-login-123",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValueOnce(new ApiError(403, "Invalid CSRF token"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    fireEvent.change(screen.getByLabelText("Terminal password"), {
      target: { value: "terminal-secret" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Unlock Terminal" }));
      await flushMicrotasks();
    });

    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(screen.getByText(/Invalid CSRF token/)).toBeTruthy();
    expect(mockWsConnect).not.toHaveBeenCalled();
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
  });

  it("stops auto-retry, disconnects WS, and returns to login when 503 retry receives 401 (P2-R11-001)", async () => {
    /**
     * Contract: When initial bootstrap receives 503 on fetchContracts (scheduling auto-retry)
     * and the 2000ms retry attempt receives ApiError(401), App immediately calls
     * invalidateSessionLocally, disconnects WS, clears retry state, returns to the login gate,
     * and triggers zero further retry requests.
     * Defect caught: retryUnresolvedContracts leaving authenticated workspace/retry loop on 401.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: false,
      live: false,
      feed_state: "DISCONNECTED",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock
      .mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"))
      .mockRejectedValueOnce(new ApiError(401, "Session expired"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
    expect(mockWsConnect).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
  });

  it("fails fast on fetchStatus 401 in retryUnresolvedContracts and aborts pending fetchContracts (P1-R12-002)", async () => {
    /**
     * Contract: When retryUnresolvedContracts runs fetchStatus and fetchContracts in parallel and
     * fetchStatus rejects with ApiError(401) while fetchContracts remains pending, App immediately
     * invalidates the session, disconnects WS, renders login gate, and aborts fetchContracts'
     * AbortSignal BEFORE the pending fetchContracts promise resolves.
     * Defect caught: Waiting on Promise.allSettled before handling 401/403 from the faster sibling.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValueOnce({
      connected: false,
      live: false,
      feed_state: "DISCONNECTED",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    let rejectStatus!: (reason?: unknown) => void;
    fetchStatusMock.mockImplementationOnce(
      () =>
        new Promise<StatusResponse>((_resolve, reject) => {
          rejectStatus = reject;
        }),
    );
    let contractsSignal: AbortSignal | undefined;
    let resolveContracts!: (value: ContractsResponse) => void;
    fetchContractsMock.mockImplementationOnce((_symbols, _live, signal) => {
      contractsSignal = signal;
      return new Promise<ContractsResponse>((resolve) => {
        resolveContracts = resolve;
      });
    });

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(contractsSignal?.aborted).toBe(false);

    await act(async () => {
      rejectStatus(new ApiError(401, "Session expired"));
      await flushMicrotasks();
    });

    expect(contractsSignal?.aborted).toBe(true);
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();

    await act(async () => {
      resolveContracts({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      });
      await flushMicrotasks();
    });
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
  });

  it("fails fast on fetchContracts 401 in retryUnresolvedContracts and aborts pending fetchStatus (P1-R12-002)", async () => {
    /**
     * Contract: When retryUnresolvedContracts runs fetchStatus and fetchContracts in parallel and
     * fetchContracts rejects with ApiError(401) while fetchStatus remains pending, App immediately
     * invalidates the session, disconnects WS, renders login gate, and aborts fetchStatus's
     * AbortSignal BEFORE the pending fetchStatus promise resolves.
     * Defect caught: Waiting on Promise.allSettled before handling 401/403 from fetchContracts.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValueOnce({
      connected: false,
      live: false,
      feed_state: "DISCONNECTED",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    let statusSignal: AbortSignal | undefined;
    let resolveStatus!: (value: StatusResponse) => void;
    fetchStatusMock.mockImplementationOnce((signal) => {
      statusSignal = signal;
      return new Promise<StatusResponse>((resolve) => {
        resolveStatus = resolve;
      });
    });
    let rejectContracts!: (reason?: unknown) => void;
    fetchContractsMock.mockImplementationOnce(
      () =>
        new Promise<ContractsResponse>((_resolve, reject) => {
          rejectContracts = reject;
        }),
    );

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(statusSignal?.aborted).toBe(false);

    await act(async () => {
      rejectContracts(new ApiError(401, "Session expired"));
      await flushMicrotasks();
    });

    expect(statusSignal?.aborted).toBe(true);
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();

    await act(async () => {
      resolveStatus({
        connected: true,
        live: false,
        feed_state: "LIVE",
      });
      await flushMicrotasks();
    });
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
  });

  it("serializes handleLogin behind an in-flight logout() request (P1-R12-003)", async () => {
    /**
     * Contract: When user clicks Logout and immediately submits Login while logout() is still
     * pending, handleLogin must await pendingLogoutPromiseRef before calling login() and only
     * proceed to bootstrapWorkspace after logout() settles.
     * Defect caught: Concurrent login() racing with in-flight logout() and losing new session/CSRF.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-session-1",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    let resolveLogout!: (value: { authenticated: boolean }) => void;
    logoutMock.mockImplementationOnce(
      () =>
        new Promise<{ authenticated: boolean }>((resolve) => {
          resolveLogout = resolve;
        }),
    );
    loginMock.mockResolvedValueOnce({
      authenticated: true,
      csrf_token: "csrf-token-session-2",
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Logout" }));
      await flushMicrotasks();
    });
    expect(logoutMock).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();

    fireEvent.change(screen.getByLabelText("Terminal password"), {
      target: { value: "terminal-secret" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Unlock Terminal" }));
      await flushMicrotasks();
    });

    expect(loginMock).not.toHaveBeenCalled();

    await act(async () => {
      resolveLogout({ authenticated: false });
      await flushMicrotasks();
    });

    expect(loginMock).toHaveBeenCalledTimes(1);
    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
  });

  it("guards in-memory CSRF token with monotonic authGeneration across logout/login/clearCsrfToken (P1-R12-003)", async () => {
    /**
     * Contract: client.ts sends the existing X-CSRF-Token on POST /api/auth/logout, prevents an
     * older in-flight logout() finally block from clearing a newer login()'s CSRF token, and
     * clearCsrfToken() prevents a stale in-flight fetchSession() from restoring CSRF memory.
     * Defect caught: Overlapping auth calls or stale logout finally clobbering newer CSRF token.
     */
    const actualClient = await vi.importActual<typeof import("./api/client")>("./api/client");
    actualClient.clearCsrfToken();

    let resolveLogoutFetch!: (res: Response) => void;
    let resolveStaleSessionFetch!: (res: Response) => void;
    const seenHeaders: Array<{ url: string; csrf: string | null }> = [];

    const fetchStub = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input.toString();
      const headers = (init?.headers ?? {}) as Record<string, string>;
      seenHeaders.push({ url, csrf: headers["X-CSRF-Token"] ?? null });

      if (url === "/api/auth/login") {
        const body = JSON.parse(String(init?.body ?? "{}")) as { password?: string };
        const token = body.password === "pw-new" ? "csrf-new" : "csrf-old";
        return Promise.resolve(
          new Response(JSON.stringify({ authenticated: true, csrf_token: token }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          }),
        );
      }
      if (url === "/api/auth/logout") {
        return new Promise<Response>((resolve) => {
          resolveLogoutFetch = resolve;
        });
      }
      if (url === "/api/auth/session") {
        return new Promise<Response>((resolve) => {
          resolveStaleSessionFetch = resolve;
        });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });
    vi.stubGlobal("fetch", fetchStub);

    await actualClient.login("pw-old");
    expect(actualClient.getCsrfToken()).toBe("csrf-old");

    const pendingLogout = actualClient.logout();
    expect(seenHeaders.find((h) => h.url === "/api/auth/logout")?.csrf).toBe("csrf-old");

    // Newer login completes while older logout is still in flight
    await actualClient.login("pw-new");
    expect(actualClient.getCsrfToken()).toBe("csrf-new");

    resolveLogoutFetch(
      new Response(JSON.stringify({ authenticated: false }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    await pendingLogout;
    expect(actualClient.getCsrfToken()).toBe("csrf-new");

    // Stale fetchSession cannot restore token after clearCsrfToken()
    const pendingSession = actualClient.fetchSession();
    actualClient.clearCsrfToken();
    expect(actualClient.getCsrfToken()).toBeNull();

    resolveStaleSessionFetch(
      new Response(JSON.stringify({ authenticated: true, csrf_token: "csrf-stale" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    await pendingSession;
    expect(actualClient.getCsrfToken()).toBeNull();
  });

  it("invalidates session, disconnects WS, and renders login gate on WS close 1008 (P1-R12-004)", async () => {
    /**
     * Contract: When wsClient emits onSessionExpired (from WS close 1008 "Session expired"),
     * App calls invalidateSessionLocally, disconnects WS, clears workspace state, and shows
     * the login gate.
     * Defect caught: WS close 1008 leaving authenticated workspace open until a manual action.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();

    act(() => {
      for (const listener of sessionExpiredListeners) {
        listener("Session expired");
      }
    });

    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(screen.queryByText("CON.F.US.MES.H26")).toBeNull();
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);
  });

  it("invalidates session, disconnects WS, and schedules zero retries when ChartPane fetchBars fails with 401 (P1-R12-001)", async () => {
    /**
     * Contract: When bootstrap succeeds and ChartPane's fetchBars rejects with ApiError(401),
     * App invalidates the session via onAuthError, renders the login screen, disconnects WS,
     * and fires zero fetchBars retries when timers advance.
     * Defect caught: Pane /api/bars 401 leaving App authenticated and retrying bars indefinitely.
     */
    vi.useFakeTimers();
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockRejectedValueOnce(new ApiError(401, "Session expired"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(fetchBarsMock).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20000);
      await flushMicrotasks();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(1);
  });

  it("transitions to login gate on pre-open WS reconnect close 1006 when fetchSession returns 401 (P1-R13-001, P2-R13-001)", async () => {
    /**
     * Contract: When an authenticated session loses WS and the reconnect socket closes with 1006
     * before open (pre-accept HTTP 403), App's MarketWsClient verifySession calls fetchSession(signal);
     * on ApiError(401), App transitions to the login gate, clears workspace state, disconnects WS,
     * and schedules zero further WS reconnects.
     * Defect caught: Pre-open WS close 1006 looping reconnects forever without checking HTTP session.
     */
    const FakeWebSocket = setupPreOpenWsIntegrationMocks(
      new ApiError(401, "Session expired"),
    );

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(FakeWebSocket.instances).toHaveLength(1);
    const ws1 = FakeWebSocket.instances[0]!;

    // Open initial socket, then simulate unexpected drop after open
    act(() => {
      ws1.emitOpen();
    });
    act(() => {
      ws1.emitClose(1006, "network_drop");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1]!;

    // Reconnect socket closes before open (browser close 1006 on HTTP 403 upgrade rejection)
    await act(async () => {
      ws2.emitClose(1006, "");
      await flushMicrotasks();
    });

    expect(fetchSessionMock).toHaveBeenCalledTimes(2);
    expect(clearCsrfTokenMock).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(screen.queryByText("CON.F.US.MES.H26")).toBeNull();
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);
  });

  it("transitions to login gate, clears workspace, and clears CSRF token on pre-open WS close 1006 when fetchSession returns 403 (P1-R13-001, P2-R15-001)", async () => {
    /**
     * Contract: When a pre-open WS close 1006 triggers App's verifySession probe and fetchSession
     * rejects with ApiError(403), App treats the session as invalid, transitions to the login gate,
     * clears workspace state and in-memory CSRF token, disconnects WS, and schedules zero reconnects.
     * Defect caught: Pre-open WS close 1006 failing to clear workspace/CSRF on HTTP 403 session probe.
     */
    const FakeWebSocket = setupPreOpenWsIntegrationMocks(
      new ApiError(403, "Invalid session"),
    );

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(FakeWebSocket.instances).toHaveLength(1);
    expect(clearCsrfTokenMock).not.toHaveBeenCalled();
    const ws1 = FakeWebSocket.instances[0]!;

    act(() => {
      ws1.emitOpen();
    });
    act(() => {
      ws1.emitClose(1006, "network_drop");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1]!;

    await act(async () => {
      ws2.emitClose(1006, "");
      await flushMicrotasks();
    });

    expect(fetchSessionMock).toHaveBeenCalledTimes(2);
    expect(clearCsrfTokenMock).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(screen.queryByText("CON.F.US.MES.H26")).toBeNull();
    expect(mockWsDisconnect).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);
  });

  it("stays authenticated, preserves CSRF/session, and schedules WS reconnect on pre-open close 1006 when fetchSession returns transient 503 (P1-R13-001, P2-R15-001)", async () => {
    /**
     * Contract: When a pre-open WS close 1006 triggers App's verifySession probe and fetchSession
     * rejects with transient ApiError(503), App stays authenticated, does NOT clear session/CSRF
     * or disconnect WS, and schedules the next WS reconnect attempt after exponential backoff.
     * Defect caught: Transient 503 during WS session probe falsely logging user out or halting WS reconnect.
     */
    const FakeWebSocket = setupPreOpenWsIntegrationMocks(
      new ApiError(503, "Service unavailable"),
    );

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
    expect(FakeWebSocket.instances).toHaveLength(1);
    const ws1 = FakeWebSocket.instances[0]!;

    act(() => {
      ws1.emitOpen();
    });
    act(() => {
      ws1.emitClose(1006, "network_drop");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1]!;

    await act(async () => {
      ws2.emitClose(1006, "");
      await flushMicrotasks();
    });

    expect(fetchSessionMock).toHaveBeenCalledTimes(2);
    expect(clearCsrfTokenMock).not.toHaveBeenCalled();
    expect(mockWsDisconnect).not.toHaveBeenCalled();
    expect(screen.queryByPlaceholderText("Enter terminal password")).toBeNull();
    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();

    // Second reconnect uses 2000ms backoff (reconnectAttempt=1)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_999);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(2);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
      await flushMicrotasks();
    });
    expect(FakeWebSocket.instances).toHaveLength(3);
    const ws3 = FakeWebSocket.instances[2]!;
    act(() => {
      ws3.emitOpen();
    });
    expect(screen.getByText("CON.F.US.MES.H26")).toBeTruthy();
  });

  it("integrates LayoutPicker, SyncControls, WorkspaceGrid, CRUD persistence, and Logout store reset (Phase 3 Part 2)", async () => {
    /**
     * Contract: App hydrates useLayoutStore into WorkspaceGrid, supports template switches,
     * Symbol/Interval sync toggles across panes, Save/Save As/Rename/Delete via LayoutPicker,
     * fail-closed 403 invalidation on layout save, and resets useLayoutStore on Logout.
     * Defect caught: Disconnected layout store, stale store state after Logout, or unhandled 403 on layout save.
     */
    const fourFutureLayout: LayoutRecord = {
      id: "layout-4-future",
      name: "4 Future",
      template_id: "4-grid-2x2",
      panes: [
        { pane_id: "pane-1", root_symbol: "MES", timeframe: "5m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-2", root_symbol: "MNQ", timeframe: "5m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-3", root_symbol: "MYM", timeframe: "5m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-4", root_symbol: "MGC", timeframe: "5m", live_mode: false, playback_mode: "live" },
      ],
      sync_config: {
        symbol: false,
        interval: true,
        crosshair: true,
        time: false,
        dateRange: false,
      },
      is_default: true,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([fourFutureLayout]);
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
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });
    logoutMock.mockResolvedValue({ authenticated: false });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    const grid = document.querySelector(".terminal-grid") as HTMLElement;
    expect(grid.getAttribute("data-template-id")).toBe("4-grid-2x2");
    expect(grid.getAttribute("data-pane-count")).toBe("4");

    // Interval sync is ON by default -> changing pane-1 timeframe updates all 4 panes
    fireEvent.click(
      within(screen.getByRole("group", { name: "pane-1 timeframe" })).getByRole("button", {
        name: "15m",
      }),
    );
    expect(
      within(screen.getByRole("group", { name: "pane-2 timeframe" }))
        .getByRole("button", { name: "15m" })
        .getAttribute("aria-pressed"),
    ).toBe("true");
    expect(
      within(screen.getByRole("group", { name: "pane-4 timeframe" }))
        .getByRole("button", { name: "15m" })
        .getAttribute("aria-pressed"),
    ).toBe("true");

    // Enable Symbol sync -> changing pane-1 symbol updates all panes
    fireEvent.click(screen.getByRole("switch", { name: "Sync Symbol" }));
    fireEvent.change(screen.getByLabelText("pane-1 symbol"), {
      target: { value: "MNQ" },
    });
    expect((screen.getByLabelText("pane-3 symbol") as HTMLSelectElement).value).toBe("MNQ");

    // Open LayoutPicker -> Save As -> Rename -> Delete -> Save 403 fail-closed
    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    const savedCopy: LayoutRecord = {
      ...useLayoutStore.getState().activeLayout!,
      id: "layout-copy",
      name: "Copy Layout",
      is_default: false,
    };
    createLayoutMock.mockResolvedValueOnce(savedCopy);
    fireEvent.change(screen.getByLabelText("Save layout as"), {
      target: { value: "Copy Layout" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Save As" }));
      await flushMicrotasks();
    });
    expect(createLayoutMock).toHaveBeenCalledTimes(1);
    expect(useLayoutStore.getState().activeLayout?.id).toBe("layout-copy");

    const renamedCopy: LayoutRecord = { ...savedCopy, name: "Copy Renamed" };
    updateLayoutMock.mockResolvedValueOnce(renamedCopy);
    fireEvent.change(screen.getByLabelText("Rename layout"), {
      target: { value: "Copy Renamed" },
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Rename" }));
      await flushMicrotasks();
    });
    expect(useLayoutStore.getState().activeLayout?.name).toBe("Copy Renamed");

    deleteLayoutMock.mockResolvedValueOnce({ deleted: true, id: "layout-copy" });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Delete Copy Renamed" }));
      await flushMicrotasks();
    });
    expect(useLayoutStore.getState().activeLayout?.id).toBe("layout-4-future");

    // Save button is disabled while clean, then enabled after editing
    const saveButton = screen.getByRole("button", { name: "Save" }) as HTMLButtonElement;
    expect(saveButton.disabled).toBe(true);
    fireEvent.click(screen.getByRole("switch", { name: "Sync Time" }));
    expect(saveButton.disabled).toBe(false);

    // 403 during Save fails closed and clears session + store
    updateLayoutMock.mockRejectedValueOnce(new ApiError(403, "Invalid CSRF token"));
    await act(async () => {
      fireEvent.click(saveButton);
      await flushMicrotasks();
    });
    expect(clearCsrfTokenMock).toHaveBeenCalledTimes(1);
    expect(useLayoutStore.getState().activeLayout).toBeNull();
    expect(useLayoutStore.getState().layouts).toEqual([]);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
  });

  it("resets useLayoutStore state cleanly when Logout is clicked (Phase 3 Part 2)", async () => {
    /**
     * Contract: Clicking Logout invokes invalidateSessionLocally(), calling
     * useLayoutStore.getState().reset() so layouts, activeLayout, activePaneId, and dirty reset.
     * Defect caught: Layout store retaining previous user session's layouts/dirty state after Logout.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.H26" }, error_type: null, error: null },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });
    logoutMock.mockResolvedValue({ authenticated: false });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    fireEvent.click(screen.getByRole("switch", { name: "Sync Crosshair" }));
    expect(useLayoutStore.getState().dirty).toBe(true);
    expect(useLayoutStore.getState().activeLayout).not.toBeNull();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Logout" }));
      await flushMicrotasks();
    });

    expect(useLayoutStore.getState().activeLayout).toBeNull();
    expect(useLayoutStore.getState().layouts).toEqual([]);
    expect(useLayoutStore.getState().activePaneId).toBeNull();
    expect(useLayoutStore.getState().dirty).toBe(false);
  });

  it("resolves missing Sim contracts when expanding a Live-only layout via setTemplate (P1-004, P2-003)", async () => {
    /**
     * Contract: When App bootstraps a Live-only layout (live_mode=true) and the user expands
     * the template via LayoutPicker to create a Sim pane (live_mode=false), App's effect
     * resolves fetchContracts(..., false, signal) while preserving existing Live contracts.
     * Defect caught: Newly expanded Sim pane stuck Unresolved after template expansion.
     */
    const liveOnlyLayout: LayoutRecord = {
      id: "layout-live-only",
      name: "Live Single",
      template_id: "1-single",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: true,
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

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-live-sim",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([liveOnlyLayout]);
    fetchContractsMock
      .mockResolvedValueOnce({
        live: true,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.LIVE" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.LIVE" }, error_type: null, error: null },
          MYM: { selected: { id: "CON.F.US.MYM.LIVE" }, error_type: null, error: null },
          MGC: { selected: { id: "CON.F.US.MGC.LIVE" }, error_type: null, error: null },
        },
      })
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.SIM" }, error_type: null, error: null },
          MYM: { selected: { id: "CON.F.US.MYM.SIM" }, error_type: null, error: null },
          MGC: { selected: { id: "CON.F.US.MGC.SIM" }, error_type: null, error: null },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: true,
      contract_id: "CON.F.US.MES.LIVE",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(1);
    expect(fetchContractsMock).toHaveBeenNthCalledWith(
      1,
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      true,
      expect.any(AbortSignal),
    );
    expect(screen.getByText("CON.F.US.MES.LIVE")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "2 Columns" }));
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(fetchContractsMock).toHaveBeenNthCalledWith(
      2,
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      false,
      expect.any(AbortSignal),
    );
    expect(screen.getByText("CON.F.US.MES.LIVE")).toBeTruthy();
    expect(screen.getByText("CON.F.US.MNQ.SIM")).toBeTruthy();
  });

  it("clears per-controller in-flight tracking when layout switch aborts so subsequent Live activation re-fetches and resolves contractId (P1-001, P2-001)", async () => {
    /**
     * Contract: Switching from Sim -> Live -> Sim aborts the pending Live fetchContracts controller
     * and immediately clears its per-controller in-flight mode entry; subsequently deleting the Sim
     * layout (activating Live) invokes fetchContracts(..., true) again and resolves the Live pane's
     * contractId instead of leaking live=true in an in-flight Set forever.
     * Defect caught: Aborted controller leaking modes in inFlightContractModesRef and stranding Unresolved panes.
     */
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-abort-race",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock
      .mockResolvedValueOnce([SAMPLE_LAYOUT, liveLayout])
      .mockResolvedValueOnce([{ ...liveLayout, is_default: true }]);
    deleteLayoutMock.mockResolvedValueOnce({ deleted: true, id: "layout-1" });

    let abortedLiveSignal: AbortSignal | undefined;
    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
        },
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(true);
        abortedLiveSignal = signal;
        return new Promise<ContractsResponse>((_resolve, reject) => {
          signal?.addEventListener("abort", () => {
            reject(new DOMException("The operation was aborted.", "AbortError"));
          });
        });
      })
      .mockResolvedValueOnce({
        live: true,
        contracts: {
          MNQ: { selected: { id: "CON.F.US.MNQ.LIVE" }, error_type: null, error: null },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.SIM",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();
    expect(fetchContractsMock).toHaveBeenCalledTimes(1);

    // Switch to Live layout -> starts pending fetchContracts(..., true)
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(abortedLiveSignal?.aborted).toBe(false);

    // Switch back to Sim before Live settles -> aborts Live fetch
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-1" },
      });
      await flushMicrotasks();
    });
    expect(abortedLiveSignal?.aborted).toBe(true);
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();

    // Delete Sim layout -> activates Live layout; Live contract fetch must run again and resolve
    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Delete Default Sim" }));
      await flushMicrotasks();
    });

    expect(fetchContractsMock).toHaveBeenCalledTimes(3);
    expect(fetchContractsMock).toHaveBeenNthCalledWith(
      3,
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      true,
      expect.any(AbortSignal),
    );
    expect(screen.getByText("CON.F.US.MNQ.LIVE")).toBeTruthy();
  });

  it("isolates retryGenerationRef from store-driven resolveMissingContractModes so both Live and Sim resolve (P1-001a)", async () => {
    /**
     * Contract: When retryUnresolvedContracts is in flight for Live (true) and LayoutPicker
     * expands the layout to add a Sim pane (false), resolveMissingContractModes([false]) increments
     * layoutResolveGenerationRef without invalidating retryGenerationRef, so both responses commit.
     * Defect caught: Shared contractResolveGenerationRef dropping retryUnresolvedContracts HTTP 200 results.
     */
    const liveOnlyLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live-only",
      name: "Live Single",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p1-001a",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([liveOnlyLayout]);
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: true,
      contract_id: "CON.F.US.MES.LIVE",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    let resolveRetryLive!: (value: ContractsResponse) => void;
    let resolveExpandSim!: (value: ContractsResponse) => void;
    fetchContractsMock
      .mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"))
      .mockImplementationOnce((_symbols, live) => {
        expect(live).toBe(true);
        return new Promise<ContractsResponse>((resolve) => {
          resolveRetryLive = resolve;
        });
      })
      .mockImplementationOnce((_symbols, live) => {
        expect(live).toBe(false);
        return new Promise<ContractsResponse>((resolve) => {
          resolveExpandSim = resolve;
        });
      });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);

    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "2 Columns" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(3);

    await act(async () => {
      resolveRetryLive({
        live: true,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.LIVE" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.LIVE" }, error_type: null, error: null },
        },
      });
      resolveExpandSim({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.SIM" }, error_type: null, error: null },
        },
      });
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.LIVE")).toBeTruthy();
    expect(screen.getByText("CON.F.US.MNQ.SIM")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
  });

  it("still invalidates session on 401 in retryUnresolvedContracts when store-driven resolveMissingContractModes runs concurrently (P1-001b)", async () => {
    /**
     * Contract: When retryUnresolvedContracts is pending and store-driven resolveMissingContractModes([false])
     * resolves, a subsequent ApiError(401) from retryUnresolvedContracts still triggers invalidateSessionLocally()
     * and renders the login gate.
     * Defect caught: Shared generation counter suppressing 401/403 fail-closed logout in retryUnresolvedContracts.
     */
    const liveOnlyLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live-only",
      name: "Live Single",
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p1-001b",
    });
    fetchStatusMock
      .mockResolvedValueOnce({
        connected: false,
        live: true,
        feed_state: "DISCONNECTED",
      })
      .mockResolvedValueOnce({
        connected: true,
        live: true,
        feed_state: "LIVE",
      });
    listLayoutsMock.mockResolvedValue([liveOnlyLayout]);
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MNQ.SIM",
      root_symbol: "MNQ",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    let rejectRetryLive!: (reason?: unknown) => void;
    let resolveExpandSim!: (value: ContractsResponse) => void;
    fetchContractsMock
      .mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"))
      .mockImplementationOnce((_symbols, live) => {
        expect(live).toBe(true);
        return new Promise<ContractsResponse>((_resolve, reject) => {
          rejectRetryLive = reject;
        });
      })
      .mockImplementationOnce((_symbols, live) => {
        expect(live).toBe(false);
        return new Promise<ContractsResponse>((resolve) => {
          resolveExpandSim = resolve;
        });
      });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);

    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "2 Columns" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(3);

    await act(async () => {
      resolveExpandSim({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.SIM" }, error_type: null, error: null },
        },
      });
      rejectRetryLive(new ApiError(401, "Session expired"));
      await flushMicrotasks();
    });

    expect(clearCsrfTokenMock).toHaveBeenCalledTimes(1);
    expect(screen.getByPlaceholderText("Enter terminal password")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Unlock Terminal" })).toBeTruthy();
  });

  it("aborts superseded layoutResolveControllerRef when deleting active Live layout returns to Sim (P1-002a)", async () => {
    /**
     * Contract: Switching Sim -> Live starts a pending fetchContracts(true) on layoutResolveControllerRef;
     * deleting the Live layout via LayoutPicker promotes Sim, aborts the pending Live AbortSignal, and
     * ignores any late 503 rejection without showing Retry Contracts.
     * Defect caught: Deleting active layout leaving superseded layoutResolveControllerRef un-aborted.
     */
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p1-002a",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT, liveLayout]);
    deleteLayoutMock.mockResolvedValueOnce({ deleted: true, id: "layout-live" });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.SIM",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    let liveSignal: AbortSignal | undefined;
    let rejectPendingLive!: (reason?: unknown) => void;
    fetchContractsMock
      .mockResolvedValueOnce({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
        },
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(true);
        liveSignal = signal;
        return new Promise<ContractsResponse>((_resolve, reject) => {
          rejectPendingLive = reject;
        });
      });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();

    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(2);
    expect(liveSignal?.aborted).toBe(false);

    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Delete Live MNQ" }));
      await flushMicrotasks();
    });

    expect(liveSignal?.aborted).toBe(true);

    await act(async () => {
      rejectPendingLive(new ApiError(503, "Late 503 after abort"));
      await flushMicrotasks();
    });

    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
  });

  it("recovers unresolved Live mode when deleting Sim promotes Live even after auto-retry cap (P1-002b)", async () => {
    /**
     * Contract: When live=true is in unresolvedModesRef after auto-retry exhaustion while viewing Sim,
     * deleting Sim via LayoutPicker switches activeLayout.id to Live and triggers a fresh fetchContracts(true).
     * Defect caught: Active layout effect skipping unresolvedModesRef on layout ID change after retry exhaustion.
     */
    vi.useFakeTimers();
    const liveLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live",
      name: "Live MNQ",
      is_default: false,
      panes: [
        {
          pane_id: "pane-live",
          root_symbol: "MNQ",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p1-002b",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock
      .mockResolvedValueOnce([SAMPLE_LAYOUT, liveLayout])
      .mockResolvedValueOnce([{ ...liveLayout, is_default: true }]);
    deleteLayoutMock.mockResolvedValueOnce({ deleted: true, id: "layout-1" });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.SIM",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    fetchContractsMock.mockImplementation(async (_symbols, live) => {
      if (live === false) {
        return {
          live: false,
          contracts: {
            MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
          },
        };
      }
      throw new ApiError(503, "TopstepX Live unavailable");
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();

    // Switch to Live -> 503 puts live=true in unresolvedModesRef
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live" },
      });
      await flushMicrotasks();
    });
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    // Switch back to Sim and exhaust the 12 automatic retry attempts
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-1" },
      });
      await flushMicrotasks();
    });

    const expectedDelays = [
      2000, 4000, 8000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000,
    ];
    for (const delay of expectedDelays) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(delay);
        await flushMicrotasks();
      });
    }
    const callsBeforeDelete = fetchContractsMock.mock.calls.length;

    // Now Live succeeds when Sim is deleted and Live is promoted
    fetchContractsMock.mockResolvedValueOnce({
      live: true,
      contracts: {
        MNQ: { selected: { id: "CON.F.US.MNQ.LIVE" }, error_type: null, error: null },
      },
    });

    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Delete Default Sim" }));
      await flushMicrotasks();
    });

    expect(fetchContractsMock.mock.calls.length).toBe(callsBeforeDelete + 1);
    expect(fetchContractsMock).toHaveBeenLastCalledWith(
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      true,
      expect.any(AbortSignal),
    );
    expect(screen.getByText("CON.F.US.MNQ.LIVE")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
  });

  it("keeps pending Live layout fetchContracts(true) alive when expanding template adds Sim [false] after auto-retry exhaustion (P2-001)", async () => {
    /**
     * Contract: After exhausting MAX_AUTO_CONTRACT_RETRIES (12) on Live (503), switching to a
     * Live layout starts fetchContracts(true); expanding the template to add Sim [false] before
     * fetchContracts(true) settles starts fetchContracts(false) without aborting fetchContracts(true)
     * or bumping layoutResolveGenerationRef, so both CON.F.US.MES.LIVE and CON.F.US.MNQ.SIM resolve.
     * Defect caught: resolveMissingContractModes unconditionally aborting in-flight Live resolve
     * and leaving Live stranded at attempt=12 in unresolvedModesRef.
     */
    vi.useFakeTimers();
    const liveLayoutA: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live-a",
      name: "Live A",
      is_default: true,
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };
    const liveLayoutB: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-live-b",
      name: "Live B",
      is_default: false,
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p2-001-concurrent",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: true,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([liveLayoutA, liveLayoutB]);
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.LIVE",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    fetchContractsMock.mockRejectedValue(new ApiError(503, "TopstepX Live unavailable"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    const expectedDelays = [
      2000, 4000, 8000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000,
    ];
    for (const delay of expectedDelays) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(delay);
        await flushMicrotasks();
      });
    }
    const callsAfterExhaustion = fetchContractsMock.mock.calls.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock.mock.calls.length).toBe(callsAfterExhaustion);

    let liveSignal: AbortSignal | undefined;
    let simSignal: AbortSignal | undefined;
    let resolveLive!: (value: ContractsResponse) => void;
    let resolveSim!: (value: ContractsResponse) => void;
    fetchContractsMock
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(true);
        liveSignal = signal;
        return new Promise<ContractsResponse>((resolve) => {
          resolveLive = resolve;
        });
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(false);
        simSignal = signal;
        return new Promise<ContractsResponse>((resolve) => {
          resolveSim = resolve;
        });
      });

    // Trigger Live resolve via handleLayoutChange leaving fetchContracts(true) pending
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-live-b" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(callsAfterExhaustion + 1);
    expect(liveSignal).toBeDefined();
    expect(liveSignal?.aborted).toBe(false);

    // Expand template to add Sim [false] before fetchContracts(true) settles
    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "2 Columns" }));
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(callsAfterExhaustion + 2);
    expect(liveSignal?.aborted).toBe(false);
    expect(simSignal).toBeDefined();
    expect(simSignal?.aborted).toBe(false);

    // Settle both concurrent fetches
    await act(async () => {
      resolveLive({
        live: true,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.LIVE" }, error_type: null, error: null },
        },
      });
      resolveSim({
        live: false,
        contracts: {
          MNQ: { selected: { id: "CON.F.US.MNQ.SIM" }, error_type: null, error: null },
        },
      });
      await flushMicrotasks();
    });

    expect(liveSignal?.aborted).toBe(false);
    expect(simSignal?.aborted).toBe(false);
    expect(screen.getByText("CON.F.US.MES.LIVE")).toBeTruthy();
    expect(screen.getByText("CON.F.US.MNQ.SIM")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
  });

  it("re-dispatches Sim fetchContracts(false) when shrinking mixed [Sim, Live] layout to 1-single aborts pending batch after auto-retry exhaustion (P1-001)", async () => {
    /**
     * Contract: After exhausting MAX_AUTO_CONTRACT_RETRIES (12) on Sim (503), switching to a
     * mixed [Sim, Live] layout starts a pending [false, true] batch on fetchContracts(false);
     * shrinking the template to 1-single (Sim only) aborts the [false, true] batch because true
     * left the layout, and immediately dispatches a replacement fetchContracts(..., false) that
     * resolves the Sim pane's contract even though false is still in unresolvedModesRef.
     * Defect caught: Aborting a mixed batch leaving still-needed unresolved modes stranded without re-dispatch.
     */
    vi.useFakeTimers();
    const simLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-sim-only",
      name: "Sim Only",
      is_default: true,
    };
    const mixedLayout: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-mixed",
      name: "Mixed Sim Live",
      template_id: "2-cols",
      is_default: false,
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
          timeframe: "5m",
          live_mode: true,
          playback_mode: "live",
        },
      ],
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p1-001-mixed-shrink",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([simLayout, mixedLayout]);
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.SIM",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 0,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [],
    });

    fetchContractsMock.mockRejectedValue(new ApiError(503, "TopstepX Sim unavailable"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    const expectedDelays = [
      2000, 4000, 8000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000, 15000,
    ];
    for (const delay of expectedDelays) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(delay);
        await flushMicrotasks();
      });
    }
    const callsAfterExhaustion = fetchContractsMock.mock.calls.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15000);
      await flushMicrotasks();
    });
    expect(fetchContractsMock.mock.calls.length).toBe(callsAfterExhaustion);

    let mixedSimSignal: AbortSignal | undefined;
    let replacementSimSignal: AbortSignal | undefined;
    let resolveReplacementSim!: (value: ContractsResponse) => void;
    fetchContractsMock
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(false);
        mixedSimSignal = signal;
        return new Promise<ContractsResponse>(() => {});
      })
      .mockImplementationOnce((_symbols, live, signal) => {
        expect(live).toBe(false);
        replacementSimSignal = signal;
        return new Promise<ContractsResponse>((resolve) => {
          resolveReplacementSim = resolve;
        });
      });

    // Switch via handleLayoutChange to mixed [Sim, Live] layout, leaving batch pending on fetchContracts(false)
    await act(async () => {
      fireEvent.change(screen.getByLabelText("Active layout"), {
        target: { value: "layout-mixed" },
      });
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledTimes(callsAfterExhaustion + 1);
    expect(mixedSimSignal).toBeDefined();
    expect(mixedSimSignal?.aborted).toBe(false);

    // Shrink template to 1-single (Sim only), aborting the [false, true] batch and re-dispatching Sim
    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "1 Pane" }));
      await flushMicrotasks();
    });
    expect(mixedSimSignal?.aborted).toBe(true);
    expect(fetchContractsMock).toHaveBeenCalledTimes(callsAfterExhaustion + 2);
    expect(fetchContractsMock).toHaveBeenLastCalledWith(
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      false,
      expect.any(AbortSignal),
    );
    expect(replacementSimSignal).toBeDefined();
    expect(replacementSimSignal?.aborted).toBe(false);

    // Resolve replacement Sim request and verify the Sim pane's contract resolves cleanly
    await act(async () => {
      resolveReplacementSim({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.SIM" }, error_type: null, error: null },
        },
      });
      await flushMicrotasks();
    });

    expect(replacementSimSignal?.aborted).toBe(false);
    expect(screen.getByText("CON.F.US.MES.SIM")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /retry contracts/i })).toBeNull();
    expect(fetchContractsMock).toHaveBeenCalledTimes(callsAfterExhaustion + 2);
  });

  it("wires DrawingToolbar, WS drawings_update, keyboard shortcuts (ignored in inputs), and Logout store reset (Phase 4 Part 2)", async () => {
    /**
     * Contract: Authenticated App mounts DrawingToolbar inside .terminal-body, routes WS
     * drawings_update frames into useDrawingStore, triggers Undo/Redo/Delete/Escape shortcuts
     * globally while ignoring editable form inputs, and resets useDrawingStore on Logout.
     * Defect caught: Dead keyboard shortcuts, shortcut firing while typing in inputs, or stale drawings surviving Logout.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-p4",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.H26" }, error_type: null, error: null },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000000,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [
        { time: 1700000000, open: 5000, high: 5005, low: 4995, close: 5000, volume: 10, is_closed: true },
      ],
    });
    logoutMock.mockResolvedValue({ authenticated: false });

    const scope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(document.querySelector(".terminal-body")).not.toBeNull();
    expect(screen.getByRole("complementary", { name: "Drawing toolbar" })).toBeTruthy();

    // WS drawings_update hydrates scope
    const wsDrawing = {
      id: "draw-ws-1",
      revision: 1,
      type: "hline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "agent" as const,
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    act(() => {
      for (const listener of drawingsUpdateListeners) {
        listener({
          type: "drawings_update",
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          scope_revision: 2,
          command_type: "create",
          can_undo: true,
          can_redo: true,
          drawings: [wsDrawing],
        });
      }
    });
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(2);
    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings).toEqual([wsDrawing]);

    // Escape resets activeTool to cursor
    fireEvent.click(screen.getByRole("button", { name: "Trendline tool" }));
    expect(useDrawingStore.getState().activeTool).toBe("trendline");
    fireEvent.keyDown(window, { key: "Escape" });
    expect(useDrawingStore.getState().activeTool).toBe("cursor");

    // Editable target (<select>) must suppress Delete/Ctrl+Z shortcuts
    const symbolSelect = screen.getByLabelText("pane-1 symbol");
    useDrawingStore.getState().setSelectedDrawing(scope, "draw-ws-1");
    fireEvent.keyDown(symbolSelect, { key: "Delete" });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();

    // Ctrl+Z -> undo, Ctrl+Shift+Z -> redo, Delete -> delete
    undoDrawingCommandMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 3,
      can_undo: false,
      can_redo: true,
      deduplicated: false,
      affected_ids: ["draw-ws-1"],
      drawings: [],
    });
    redoDrawingCommandMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 4,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["draw-ws-1"],
      drawings: [wsDrawing],
    });
    postDrawingCommandMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 5,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["draw-ws-1"],
      drawings: [],
    });

    await act(async () => {
      fireEvent.keyDown(window, { key: "z", ctrlKey: true });
      await flushMicrotasks();
    });
    expect(undoDrawingCommandMock).toHaveBeenCalledTimes(1);

    await act(async () => {
      fireEvent.keyDown(window, { key: "Z", ctrlKey: true, shiftKey: true });
      await flushMicrotasks();
    });
    expect(redoDrawingCommandMock).toHaveBeenCalledTimes(1);

    useDrawingStore.getState().setSelectedDrawing(scope, "draw-ws-1");
    await act(async () => {
      fireEvent.keyDown(window, { key: "Delete" });
      await flushMicrotasks();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledWith(
      "MES",
      expect.objectContaining({ action: "delete", drawing_id: "draw-ws-1" }),
      expect.any(AbortSignal),
    );

    // Logout resets useDrawingStore
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Logout" }));
      await flushMicrotasks();
    });
    expect(useDrawingStore.getState().scopes).toEqual({});
    expect(useDrawingStore.getState().selectedByScope).toEqual({});
  });

  it("preserves persisted drawings and re-attaches primitives cleanly across layout template switches 1-single -> 4-grid-2x2 -> 1-single (Phase 4 Part 2)", async () => {
    /**
     * Contract: Switching layout templates (1-single -> 4-grid-2x2 -> 1-single) keeps persisted
     * pane-1 drawings intact in useDrawingStore, attaches DrawingsOverlayPrimitive to all active
     * candlestick series, and cleanly detaches removed panes on template shrink.
     * Defect caught: Template switch wiping drawingStore state or leaking detached chart primitives.
     */
    const persistedHline = {
      id: "draw-persist-1",
      revision: 1,
      type: "hline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-tpl",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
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
      end_time: 1700000000,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [
        { time: 1700000000, open: 5000, high: 5005, low: 4995, close: 5000, volume: 10, is_closed: true },
      ],
    });
    fetchDrawingsMock.mockImplementation(async (symbol, params) => ({
      symbol,
      contract_id: params?.contract_id ?? null,
      pane_id: params?.pane_id ?? null,
      instrument: { root_symbol: symbol, name: symbol, exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: params?.pane_id === "pane-1" ? 1 : 0,
      can_undo: false,
      can_redo: false,
      drawings: params?.pane_id === "pane-1" ? [persistedHline] : [],
    }));

    const pane1ScopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(appAttachPrimitiveMock).toHaveBeenCalledTimes(2);
    expect(useDrawingStore.getState().scopes[pane1ScopeKey]?.drawings).toEqual([persistedHline]);

    // Expand 1-single -> 4-grid-2x2
    fireEvent.click(screen.getByRole("button", { name: "Layout picker" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "4 Grid (2x2)" }));
      await flushMicrotasks();
    });

    expect(document.querySelectorAll("[data-pane-id]")).toHaveLength(4);
    expect(appAttachPrimitiveMock).toHaveBeenCalledTimes(8);
    expect(useDrawingStore.getState().scopes[pane1ScopeKey]?.drawings).toEqual([persistedHline]);

    // Shrink 4-grid-2x2 -> 1-single -> 3 panes detach, pane-1 retains persisted drawing
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "1 Pane" }));
      await flushMicrotasks();
    });

    expect(document.querySelectorAll("[data-pane-id]")).toHaveLength(1);
    expect(appDetachPrimitiveMock).toHaveBeenCalledTimes(6);
    expect(useDrawingStore.getState().scopes[pane1ScopeKey]?.drawings).toEqual([persistedHline]);
  });

  it("cancels active drag synchronously on Delete shortcut while delete HTTP request is pending and never sends updateDrawing on pointerUp (P1-C03)", async () => {
    /**
     * Contract: Pressing Delete mid-drag while postDrawingCommand(action="delete") is still in-flight
     * synchronously advances mutationEpoch, clears selection, restores handleScroll/handleScale, and
     * blocks updateDrawing on pointerUp both before and after the deferred delete resolves.
     * Defect caught: In-flight delete leaving active drag armed so pointerUp sends stale updateDrawing.
     */
    const persistedHline = {
      id: "draw-del-mid",
      revision: 1,
      type: "hline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-del-mid",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.H26" }, error_type: null, error: null },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1700000000,
      end_time: 1700000000,
      count: 1,
      include_partial: true,
      quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
      bars: [
        { time: 1700000000, open: 5000, high: 5005, low: 4995, close: 5000, volume: 10, is_closed: true },
      ],
    });
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: true,
      can_redo: false,
      drawings: [persistedHline],
    });

    let resolveDelete!: (res: DrawingCommandResponse) => void;
    postDrawingCommandMock.mockImplementationOnce(
      () =>
        new Promise<DrawingCommandResponse>((resolve) => {
          resolveDelete = resolve;
        }),
    );

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      right: 600,
      bottom: 400,
      width: 600,
      height: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    appApplyOptionsMock.mockClear();
    // Start dragging hline at price=5000 (y=(5050-5000)*4 = 200) -> move >= 5px
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
    });
    expect(appApplyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });

    // Press Delete while drag is active (delete HTTP call stays pending)
    act(() => {
      fireEvent.keyDown(window, { key: "Delete" });
    });

    // Synchronous drag cancellation restores handleScroll/handleScale immediately before any async microtask
    expect(appApplyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock).toHaveBeenCalledWith(
      "MES",
      expect.objectContaining({ action: "delete", drawing_id: "draw-del-mid" }),
      expect.any(AbortSignal),
    );

    // Release pointer BEFORE deferred delete resolves -> zero updateDrawing calls
    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      await flushMicrotasks();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);

    // Resolve deferred delete -> still zero updateDrawing calls
    await act(async () => {
      resolveDelete({
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 2,
        can_undo: true,
        can_redo: false,
        deduplicated: false,
        affected_ids: ["draw-del-mid"],
        drawings: [],
      });
      await flushMicrotasks();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
  });
});

function setupPreOpenWsIntegrationMocks(secondSessionError: ApiError) {
  class FakeWebSocket {
    static readonly CONNECTING = 0;
    static readonly OPEN = 1;
    static readonly CLOSING = 2;
    static readonly CLOSED = 3;
    static instances: FakeWebSocket[] = [];

    readonly url: string;
    readyState = FakeWebSocket.CONNECTING;
    private readonly listeners = new Map<string, Set<(event: unknown) => void>>();

    constructor(url: string) {
      this.url = url;
      FakeWebSocket.instances.push(this);
    }

    addEventListener(type: string, listener: (event: unknown) => void): void {
      let bucket = this.listeners.get(type);
      if (bucket === undefined) {
        bucket = new Set();
        this.listeners.set(type, bucket);
      }
      bucket.add(listener);
    }

    send(): void {}

    close(): void {
      this.readyState = FakeWebSocket.CLOSED;
    }

    emitOpen(): void {
      this.readyState = FakeWebSocket.OPEN;
      this.dispatch("open", {});
    }

    emitClose(code: number, reason = ""): void {
      this.readyState = FakeWebSocket.CLOSED;
      this.dispatch("close", { code, reason });
    }

    private dispatch(type: string, event: unknown): void {
      const bucket = this.listeners.get(type);
      if (bucket === undefined) {
        return;
      }
      for (const listener of bucket) {
        listener(event);
      }
    }
  }

  vi.useFakeTimers();
  vi.stubGlobal("WebSocket", FakeWebSocket);
  useRealWsClient = true;

  fetchSessionMock
    .mockResolvedValueOnce({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    })
    .mockRejectedValueOnce(secondSessionError);
  fetchStatusMock.mockResolvedValue({
    connected: true,
    live: false,
    feed_state: "LIVE",
  });
  listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
  fetchContractsMock.mockResolvedValue({
    live: false,
    contracts: {
      MES: {
        selected: { id: "CON.F.US.MES.H26" },
        error_type: null,
        error: null,
      },
    },
  });
  fetchBarsMock.mockResolvedValue({
    provider: "topstepx",
    live: false,
    contract_id: "CON.F.US.MES.H26",
    root_symbol: "MES",
    timeframe: "5m",
    start_time: 1000,
    end_time: 1000,
    count: 0,
    include_partial: true,
    quality: {
      is_complete: true,
      truncated: false,
      provider_gap: false,
      quarantined_count: 0,
    },
    bars: [],
  });

  return FakeWebSocket;
}

describe("App Replay & Backtest Integration (Phase 5 Part 2)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal("ResizeObserver", MockResizeObserver);
    useLayoutStore.getState().setAuthErrorHandler(null);
    useLayoutStore.getState().reset();
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    useAgentStore.getState().setAuthErrorHandler(null);
    useAgentStore.getState().reset();
    useBacktestStore.getState().setAuthErrorHandler(null);
    useBacktestStore.getState().reset();
    useReplayStore.getState().reset();
  });

  afterEach(() => {
    cleanup();
    useBacktestStore.getState().reset();
    useReplayStore.getState().reset();
    vi.unstubAllGlobals();
  });

  it("toggles ReplayControlBar & BacktestPanel from TopToolbar and resets both stores on logout", async () => {
    /**
     * Contract: Clicking Replay and Backtest in TopToolbar toggles their panels inside App,
     * and logging out resets both useReplayStore and useBacktestStore cleanly.
     * Defect caught: Unmounted panels, missing toolbar handlers, or stale replay/backtest state surviving logout.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
    });
    listLayoutsMock.mockResolvedValue([
      {
        id: "layout-1",
        name: "Default",
        template_id: "1-single",
        panes: [
          {
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "5m",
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
      },
    ]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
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
      count: 2,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1700000000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
        { time: 1700000300, open: 5001, high: 5003, low: 5000, close: 5002, volume: 12, is_closed: true },
      ],
    });
    fetchDrawingsMock.mockResolvedValue({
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
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });
    logoutMock.mockResolvedValue({ authenticated: false });

    render(<App />);
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    fireEvent.click(screen.getByRole("button", { name: "Replay" }));
    expect(screen.getByLabelText("Bar Replay Controls")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Backtest" }));
    expect(screen.getByLabelText("Backtest Runner")).toBeTruthy();

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Logout" }));
      await Promise.resolve();
    });

    expect(useReplayStore.getState().isOpen).toBe(false);
    expect(useBacktestStore.getState().isOpen).toBe(false);
  });

  it("toggles alert scanner with status refresh and sends Test Telegram alert cleanly", async () => {
    /**
     * Contract: Clicking Scanner Off/On calls setScannerEnabled(!enabled) + refreshes fetchStatus,
     * and clicking Test TG calls sendTestTelegramAlert() and shows inline TG Sent feedback.
     * Defect caught: Missing status refresh after scanner toggle or missing Test TG wiring.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock
      .mockResolvedValueOnce({
        connected: true,
        live: false,
        feed_state: "LIVE",
        scanner: {
          enabled: false,
          symbols: ["MES", "MNQ", "MYM", "MGC"],
          contracts: {},
        },
        alerts: {
          telegram_configured: true,
          scanner_enabled: false,
          alert_ttl_seconds: 180,
          outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
          suppressed_signals: 0,
          recovered_historical_skipped: 0,
          last_error: null,
        },
      })
      .mockResolvedValueOnce({
        connected: true,
        live: false,
        feed_state: "LIVE",
        scanner: {
          enabled: true,
          symbols: ["MES", "MNQ", "MYM", "MGC"],
          contracts: {
            "CON.F.US.MES.H26": {
              contract_id: "CON.F.US.MES.H26",
              root_symbol: "MES",
              state: "LIVE",
              ready: true,
              last_135m_close_utc: null,
            },
          },
        },
        alerts: {
          telegram_configured: true,
          scanner_enabled: true,
          alert_ttl_seconds: 180,
          outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
          suppressed_signals: 0,
          recovered_historical_skipped: 0,
          last_error: null,
        },
      });
    setScannerEnabledMock.mockResolvedValue({
      telegram_configured: true,
      scanner_enabled: true,
      alert_ttl_seconds: 180,
      outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
      suppressed_signals: 0,
      recovered_historical_skipped: 0,
      last_error: null,
    });
    sendTestTelegramAlertMock.mockResolvedValue({
      ok: true,
      alert: {
        id: 1,
        strategy_id: "test",
        strategy_version: "1",
        live_mode: false,
        contract_id: "TEST",
        timeframe: "135m",
        bar_time: 1700000000,
        direction: "TEST",
        alert_kind: "TEST",
        payload_text: "Test",
        status: "DELIVERED",
        attempt_count: 1,
        max_attempts: 3,
        created_at_utc: 1700000000,
        expires_at_utc: 1700000180,
        next_attempt_at_utc: null,
        delivered_at_utc: 1700000001,
        updated_at_utc: 1700000001,
        last_error: null,
      },
    });
    listLayoutsMock.mockResolvedValue([
      {
        id: "layout-1",
        name: "Default",
        template_id: "1-single",
        panes: [
          {
            pane_id: "pane-1",
            root_symbol: "MES",
            timeframe: "5m",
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
      },
    ]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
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
      count: 2,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1700000000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
        { time: 1700000300, open: 5001, high: 5003, low: 5000, close: 5002, volume: 12, is_closed: true },
      ],
    });
    fetchDrawingsMock.mockResolvedValue({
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
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });

    render(<App />);
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: OFF");

    await act(async () => {
      fireEvent.click(screen.getByTestId("scanner-toggle-btn"));
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(setScannerEnabledMock).toHaveBeenCalledWith(true, expect.any(AbortSignal));
    expect(fetchStatusMock).toHaveBeenCalledTimes(2);
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: DEGRADED (1/4)");

    await act(async () => {
      fireEvent.click(screen.getByTestId("test-telegram-btn"));
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(sendTestTelegramAlertMock).toHaveBeenCalledTimes(1);
    expect(screen.getByTestId("test-telegram-feedback").textContent).toBe("TG Sent");
  });

  it("re-enables Scanner and Test TG buttons when retryUnresolvedContracts aborts in-flight requests (P1-001, P2-001)", async () => {
    /**
     * Contract: Aborting pending Scanner toggle or Test TG requests inside retryUnresolvedContracts
     * (via manual Retry Contracts or WS feed_status recovery) immediately resets both in-flight
     * flags so buttons never stay permanently disabled, and stale aborted completions neither
     * surface spurious errors nor clobber a subsequent click's in-flight state.
     * Defect caught: abortAndClearController nulling ref.current before abort(), causing finally()
     * guards to skip resetting scannerToggleInFlight / testTelegramInFlight.
     */
    const disabledStatus: StatusResponse = {
      connected: true,
      live: false,
      feed_state: "DISCONNECTED",
      scanner: {
        enabled: false,
        symbols: ["MES", "MNQ", "MYM", "MGC"],
        contracts: {},
      },
      alerts: {
        telegram_configured: true,
        scanner_enabled: false,
        alert_ttl_seconds: 180,
        outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
        suppressed_signals: 0,
        recovered_historical_skipped: 0,
        last_error: null,
      },
    };
    const enabledStatus: StatusResponse = {
      ...disabledStatus,
      feed_state: "LIVE",
      scanner: {
        enabled: true,
        symbols: ["MES", "MNQ", "MYM", "MGC"],
        contracts: {},
      },
      alerts: {
        ...disabledStatus.alerts!,
        scanner_enabled: true,
      },
    };

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue(disabledStatus);
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock
      .mockRejectedValueOnce(new ApiError(503, "TopstepX is not connected"))
      .mockRejectedValueOnce(new ApiError(503, "Still connecting"))
      .mockResolvedValue({
        live: false,
        contracts: {
          MES: {
            selected: { id: "CON.F.US.MES.H26" },
            error_type: null,
            error: null,
          },
        },
      });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
      ],
    });

    type Deferred<T> = {
      promise: Promise<T>;
      resolve: (value: T) => void;
      reject: (reason?: unknown) => void;
    };
    const defer = <T,>(): Deferred<T> => {
      let resolve!: (value: T) => void;
      let reject!: (reason?: unknown) => void;
      const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
      });
      return { promise, resolve, reject };
    };

    const scannerSignals: AbortSignal[] = [];
    const tgSignals: AbortSignal[] = [];
    const scannerCalls: Deferred<AlertsStatusSnapshot>[] = [];
    const tgCalls: Deferred<TestTelegramAlertResponse>[] = [];

    setScannerEnabledMock.mockImplementation((_enabled, signal) => {
      if (signal) scannerSignals.push(signal);
      const d = defer<AlertsStatusSnapshot>();
      scannerCalls.push(d);
      return d.promise;
    });
    sendTestTelegramAlertMock.mockImplementation((signal) => {
      if (signal) tgSignals.push(signal);
      const d = defer<TestTelegramAlertResponse>();
      tgCalls.push(d);
      return d.promise;
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    const scannerBtn = () => screen.getByTestId("scanner-toggle-btn") as HTMLButtonElement;
    const tgBtn = () => screen.getByTestId("test-telegram-btn") as HTMLButtonElement;
    expect(screen.getByRole("button", { name: "Retry Contracts" })).toBeTruthy();

    // 1) Start both requests and leave them pending -> both buttons disabled
    fireEvent.click(scannerBtn());
    fireEvent.click(tgBtn());
    expect(scannerBtn().disabled).toBe(true);
    expect(tgBtn().disabled).toBe(true);
    expect(scannerSignals[0]?.aborted).toBe(false);
    expect(tgSignals[0]?.aborted).toBe(false);

    // 2) Manual Retry Contracts aborts both and immediately re-enables both buttons
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry Contracts" }));
      await flushMicrotasks();
    });
    expect(scannerSignals[0]?.aborted).toBe(true);
    expect(tgSignals[0]?.aborted).toBe(true);
    expect(scannerBtn().disabled).toBe(false);
    expect(tgBtn().disabled).toBe(false);

    // 3) Start a second round of requests BEFORE settling the first aborted promises
    fireEvent.click(scannerBtn());
    fireEvent.click(tgBtn());
    expect(scannerBtn().disabled).toBe(true);
    expect(tgBtn().disabled).toBe(true);

    // Settle the stale aborted promises -> must NOT clear the active 2nd clicks or show errors
    await act(async () => {
      scannerCalls[0]!.reject(new DOMException("Aborted", "AbortError"));
      tgCalls[0]!.reject(new DOMException("Aborted", "AbortError"));
      await flushMicrotasks();
    });
    expect(scannerBtn().disabled).toBe(true);
    expect(tgBtn().disabled).toBe(true);
    expect(screen.queryByTestId("test-telegram-feedback")).toBeNull();

    // 4) Trigger retryUnresolvedContracts via WS feed_status while 2nd requests are pending
    await act(async () => {
      for (const listener of feedStatusListeners) {
        listener({
          type: "feed_status",
          feed_state: "LIVE",
          connected: true,
          live: false,
        });
      }
      await flushMicrotasks();
    });
    expect(scannerSignals[1]?.aborted).toBe(true);
    expect(tgSignals[1]?.aborted).toBe(true);
    expect(scannerBtn().disabled).toBe(false);
    expect(tgBtn().disabled).toBe(false);

    // Resolve stale 2nd promises after abort -> ignored cleanly
    await act(async () => {
      scannerCalls[1]!.resolve(enabledStatus.alerts!);
      tgCalls[1]!.resolve({
        ok: true,
        alert: {
          id: 9,
          strategy_id: "test",
          strategy_version: "1",
          live_mode: false,
          contract_id: "TEST",
          timeframe: "135m",
          bar_time: 1700000000,
          direction: "TEST",
          alert_kind: "TEST",
          payload_text: "Test",
          status: "DELIVERED",
          attempt_count: 1,
          max_attempts: 3,
          created_at_utc: 1700000000,
          expires_at_utc: 1700000180,
          next_attempt_at_utc: null,
          delivered_at_utc: 1700000001,
          updated_at_utc: 1700000001,
          last_error: null,
        },
      });
      await flushMicrotasks();
    });
    expect(screen.queryByTestId("test-telegram-feedback")).toBeNull();
    expect(scannerBtn().disabled).toBe(false);
    expect(tgBtn().disabled).toBe(false);
  });

  it("surfaces API rejection feedback for Test TG and Scanner toggle and re-enables buttons", async () => {
    /**
     * Contract: When sendTestTelegramAlert or setScannerEnabled rejects with a non-abort ApiError,
     * App surfaces TG Failed / loadError feedback and resets the respective in-flight flag.
     * Defect caught: Unhandled rejection leaving in-flight flag true or swallowing API error feedback.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
      scanner: {
        enabled: false,
        symbols: ["MES", "MNQ", "MYM", "MGC"],
        contracts: {},
      },
      alerts: {
        telegram_configured: true,
        scanner_enabled: false,
        alert_ttl_seconds: 180,
        outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
        suppressed_signals: 0,
        recovered_historical_skipped: 0,
        last_error: null,
      },
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
      ],
    });
    sendTestTelegramAlertMock.mockRejectedValue(new ApiError(502, "Telegram gateway timeout"));
    setScannerEnabledMock.mockRejectedValue(new ApiError(500, "Scanner toggle failed"));

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    await act(async () => {
      fireEvent.click(screen.getByTestId("test-telegram-btn"));
      await flushMicrotasks();
    });

    const feedback = screen.getByTestId("test-telegram-feedback");
    expect(feedback.textContent).toBe("TG Failed");
    expect(feedback.getAttribute("title")).toBe("API error 502: Telegram gateway timeout");
    expect((screen.getByTestId("test-telegram-btn") as HTMLButtonElement).disabled).toBe(false);

    await act(async () => {
      fireEvent.click(screen.getByTestId("scanner-toggle-btn"));
      await flushMicrotasks();
    });

    expect(screen.getByText("API error 500: Scanner toggle failed")).toBeTruthy();
    expect((screen.getByTestId("scanner-toggle-btn") as HTMLButtonElement).disabled).toBe(false);
  });

  it("syncs alerts.scanner_enabled when WS feed_status enables scanner from OFF (P1-001)", async () => {
    /**
     * Contract: When initial HTTP /api/status has scanner.enabled=false and
     * alerts.scanner_enabled=false, a WS feed_status update with scanner.enabled=true syncs
     * alerts.scanner_enabled so TopToolbar flips to Scanner: LIVE (1/1) / Scanner Off and
     * clicking the toggle calls setScannerEnabled(false).
     * Defect caught: WS feed_status updating only statusData.scanner while leaving stale
     * alerts.scanner_enabled=false and inverting the toggle target.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      feed_state: "LIVE",
      scanner: {
        enabled: false,
        symbols: ["MES"],
        contracts: {},
      },
      alerts: {
        telegram_configured: true,
        scanner_enabled: false,
        alert_ttl_seconds: 180,
        outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
        suppressed_signals: 0,
        recovered_historical_skipped: 0,
        last_error: null,
      },
    });
    setScannerEnabledMock.mockResolvedValue({
      telegram_configured: true,
      scanner_enabled: false,
      alert_ttl_seconds: 180,
      outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
      suppressed_signals: 0,
      recovered_historical_skipped: 0,
      last_error: null,
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
      ],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: OFF");
    expect(screen.getByTestId("scanner-toggle-btn").textContent).toBe("Scanner On");

    await act(async () => {
      for (const listener of feedStatusListeners) {
        listener({
          type: "feed_status",
          feed_state: "LIVE",
          connected: true,
          live: false,
          scanner: {
            enabled: true,
            symbols: ["MES"],
            contracts: {
              "CON.F.US.MES.H26": {
                contract_id: "CON.F.US.MES.H26",
                root_symbol: "MES",
                state: "LIVE",
                ready: true,
                last_135m_close_utc: 1700000000,
              },
            },
          },
        });
      }
      await flushMicrotasks();
    });

    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: LIVE (1/1)");
    const toggleBtn = screen.getByTestId("scanner-toggle-btn");
    expect(toggleBtn.textContent).toBe("Scanner Off");
    expect(toggleBtn.getAttribute("aria-pressed")).toBe("true");

    await act(async () => {
      fireEvent.click(toggleBtn);
      await flushMicrotasks();
    });

    expect(setScannerEnabledMock).toHaveBeenCalledTimes(1);
    expect(setScannerEnabledMock).toHaveBeenCalledWith(false, expect.any(AbortSignal));
  });

  it("eagerly hydrates all 4 panes on mount without clicking panes 2-4 and restarts hydration on ws_reconnected", async () => {
    /**
     * Contract (WP4 / DR-005): App passes layout_id to scheduleContextSync so agentStore hydrates
     * all 4 panes in parallel without pane focus, and restarts hydration on ws_reconnected.
     * Defect caught: Only active pane hydrating on boot or stale indicators after WebSocket reconnect.
     */
    vi.useFakeTimers();
    try {
      const fourPaneLayout: LayoutRecord = {
        ...SAMPLE_LAYOUT,
        id: "layout-4-future",
        template_id: "4-grid-2x2",
        panes: [
          { pane_id: "pane-1", root_symbol: "MES", timeframe: "135m", live_mode: false, playback_mode: "live" },
          { pane_id: "pane-2", root_symbol: "MNQ", timeframe: "135m", live_mode: false, playback_mode: "live" },
          { pane_id: "pane-3", root_symbol: "MYM", timeframe: "135m", live_mode: false, playback_mode: "live" },
          { pane_id: "pane-4", root_symbol: "MGC", timeframe: "135m", live_mode: false, playback_mode: "live" },
        ],
      };

      fetchSessionMock.mockResolvedValue({ authenticated: true, csrf_token: "csrf-1" });
      fetchStatusMock.mockResolvedValue({
        authenticated: true,
        connected: true,
        live: false,
        user_name: "trader",
        agent: { enabled: true },
      } as unknown as StatusResponse);
      listLayoutsMock.mockResolvedValue([fourPaneLayout]);
      fetchContractsMock.mockResolvedValue({
        live: false,
        contracts: {
          MES: { selected: { id: "CON.F.US.MES.Z26", name: "MES" }, error_type: null, error: null },
          MNQ: { selected: { id: "CON.F.US.MNQ.Z26", name: "MNQ" }, error_type: null, error: null },
          MYM: { selected: { id: "CON.F.US.MYM.Z26", name: "MYM" }, error_type: null, error: null },
          MGC: { selected: { id: "CON.F.US.MGC.Z26", name: "MGC" }, error_type: null, error: null },
        },
      } as unknown as ContractsResponse);
      fetchBarsMock.mockResolvedValue({
        provider: "topstepx",
        live: false,
        contract_id: "CON.F.US.MES.Z26",
        root_symbol: "MES",
        timeframe: "135m",
        start_time: 1000,
        end_time: 2000,
        count: 1,
        include_partial: true,
        quality: { is_complete: true, truncated: false, provider_gap: false, quarantined_count: 0 },
        bars: [{ time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true }],
      });
      updateAgentContextMock.mockImplementation(async (payload) => {
        const panes = (payload.panes ?? []).map((p) => ({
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
          workspace_id: payload.workspace_id ?? "default",
          context_revision: 1,
          active_pane_id: payload.active_pane_id ?? "pane-1",
          active_pane: panes[0]!,
          panes,
          updated_at_utc: 1700000000,
        };
      });
      fetchAgentIndicatorsMock.mockImplementation(async (params) => ({
        workspace_id: "default",
        pane_id: params?.pane_id ?? "pane-1",
        context_revision: 1,
        replay_cursor_time: null,
        indicators: [],
      }));

      render(<App />);
      await act(async () => {
        await flushMicrotasks(16);
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(250);
        await flushMicrotasks(12);
      });

      const fetchedPaneIds = new Set(
        fetchAgentIndicatorsMock.mock.calls.map((call) => call[0]?.pane_id),
      );
      expect(fetchedPaneIds).toEqual(new Set(["pane-1", "pane-2", "pane-3", "pane-4"]));

      fetchAgentIndicatorsMock.mockClear();
      await act(async () => {
        for (const listener of resyncListeners) {
          listener({ type: "resync_required", contract_id: null, reason: "ws_reconnected" });
        }
        await flushMicrotasks();
      });

      const rehydratedPaneIds = new Set(
        fetchAgentIndicatorsMock.mock.calls.map((call) => call[0]?.pane_id),
      );
      expect(rehydratedPaneIds).toEqual(new Set(["pane-1", "pane-2", "pane-3", "pane-4"]));
    } finally {
      vi.useRealTimers();
    }
  });

  it("renders Reconnect Feed button when paused and calls resumeFeed with force_clear_uncertain", async () => {
    /**
     * Contract: WS feed_status updates hub_paused, pause_reason, provider_restriction_uncertain,
     * transport_unverified, and cooldown_remaining_sec in statusData. TopToolbar displays
     * "Feed: PAUSED" and a "Reconnect Feed" button, calls resumeFeed({ force_clear_uncertain: true }),
     * clears pause state on refresh, disables button on transport_unverified, and surfaces API errors.
     * Defect caught: App ignoring WS pause fields or TopToolbar omitting manual Reconnect Feed recovery.
     */
    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock
      .mockResolvedValueOnce({
        connected: true,
        live: false,
        feed_state: "DISCONNECTED",
        hub_paused: false,
        pause_reason: null,
        provider_restriction_uncertain: false,
        transport_unverified: false,
        cooldown_remaining_sec: 0,
      })
      .mockResolvedValueOnce({
        connected: true,
        live: false,
        feed_state: "LIVE",
        hub_paused: false,
        pause_reason: null,
        provider_restriction_uncertain: false,
        transport_unverified: false,
        cooldown_remaining_sec: 0,
      });
    resumeFeedMock
      .mockRejectedValueOnce(new ApiError(409, "auth_unavailable"))
      .mockResolvedValueOnce({
        resumed: true,
        reason: "resumed",
        previous_pause_reason: "provider_restriction_uncertain",
        feed_state: "LIVE",
        hub_paused: false,
        pause_reason: null,
      });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
      ],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.queryByTestId("feed-resume-btn")).toBeNull();

    // 1. WS feed_status marks transport_unverified -> button shown but disabled
    await act(async () => {
      for (const listener of feedStatusListeners) {
        listener({
          type: "feed_status",
          feed_state: "DISCONNECTED",
          hub_paused: true,
          pause_reason: "transport_teardown_unresolved",
          provider_restriction_uncertain: false,
          transport_unverified: true,
          cooldown_remaining_sec: 0,
        });
      }
      await flushMicrotasks();
    });

    expect(screen.getByTestId("feed-status-label").textContent).toBe("Feed: PAUSED");
    expect(screen.getByTestId("feed-status-label").getAttribute("title")).toBe(
      "transport_teardown_unresolved",
    );
    expect((screen.getByTestId("feed-resume-btn") as HTMLButtonElement).disabled).toBe(true);

    // 2. WS feed_status switches to provider_restriction_uncertain -> button enabled
    await act(async () => {
      for (const listener of feedStatusListeners) {
        listener({
          type: "feed_status",
          feed_state: "DISCONNECTED",
          hub_paused: true,
          pause_reason: "provider_restriction_uncertain",
          provider_restriction_uncertain: true,
          transport_unverified: false,
          cooldown_remaining_sec: 0,
        });
      }
      await flushMicrotasks();
    });

    const resumeBtn = screen.getByTestId("feed-resume-btn") as HTMLButtonElement;
    expect(resumeBtn.textContent).toBe("Reconnect Feed");
    expect(resumeBtn.disabled).toBe(false);

    // 3. First click fails -> displays loadError and re-enables button
    await act(async () => {
      fireEvent.click(resumeBtn);
      await flushMicrotasks();
    });

    expect(resumeFeedMock).toHaveBeenCalledTimes(1);
    expect(resumeFeedMock.mock.calls[0]?.[0]).toEqual({ force_clear_uncertain: true });
    expect(screen.getByText("API error 409: auth_unavailable")).toBeTruthy();
    expect((screen.getByTestId("feed-resume-btn") as HTMLButtonElement).disabled).toBe(false);

    // 4. Second click succeeds -> refreshes status and clears PAUSED state
    await act(async () => {
      fireEvent.click(screen.getByTestId("feed-resume-btn"));
      await flushMicrotasks();
    });

    expect(resumeFeedMock).toHaveBeenCalledTimes(2);
    expect(resumeFeedMock.mock.calls[1]?.[0]).toEqual({ force_clear_uncertain: true });
    expect(screen.getByTestId("feed-status-label").textContent).toBe("Feed: LIVE");
    expect(screen.queryByTestId("feed-resume-btn")).toBeNull();
  });

  it("preserves newer WS feed_status fields when in-flight fetchStatus resolves with stale state (P1-04)", async () => {
    /**
     * Contract: When a WS feed_status arrives while handleResumeFeed's fetchStatus() request is
     * in flight, resolving fetchStatus() with stale values must NOT overwrite the newer WS
     * feed_state, hub_paused, pause_reason, or scanner fields.
     * Defect caught: Unconditional setStatusData(freshStatus) clobbering newer WS state.
     */
    let resolveDelayedStatus!: (value: StatusResponse) => void;
    const delayedStatusPromise = new Promise<StatusResponse>((resolve) => {
      resolveDelayedStatus = resolve;
    });

    fetchSessionMock.mockResolvedValue({
      authenticated: true,
      csrf_token: "csrf-token-1234567890",
    });
    fetchStatusMock
      .mockResolvedValueOnce({
        connected: true,
        live: false,
        feed_state: "DISCONNECTED",
        hub_paused: true,
        pause_reason: "provider_restriction_uncertain",
        provider_restriction_uncertain: true,
        transport_unverified: false,
        cooldown_remaining_sec: 0,
        scanner: { enabled: false, symbols: ["MES"], contracts: {} },
        alerts: {
          telegram_configured: true,
          scanner_enabled: false,
          alert_ttl_seconds: 180,
          outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
          suppressed_signals: 0,
          recovered_historical_skipped: 0,
          last_error: null,
        },
      })
      .mockReturnValueOnce(delayedStatusPromise);
    resumeFeedMock.mockResolvedValue({
      resumed: true,
      reason: "resumed",
      previous_pause_reason: "provider_restriction_uncertain",
      feed_state: "LIVE",
      hub_paused: false,
      pause_reason: null,
    });
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: {
          selected: { id: "CON.F.US.MES.H26" },
          error_type: null,
          error: null,
        },
      },
    });
    fetchBarsMock.mockResolvedValue({
      provider: "topstepx",
      live: false,
      contract_id: "CON.F.US.MES.H26",
      root_symbol: "MES",
      timeframe: "5m",
      start_time: 1000,
      end_time: 1000,
      count: 1,
      include_partial: true,
      quality: {
        is_complete: true,
        truncated: false,
        provider_gap: false,
        quarantined_count: 0,
      },
      bars: [
        { time: 1000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
      ],
    });

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    expect(screen.getByTestId("feed-status-label").textContent).toBe("Feed: PAUSED");

    // Click Reconnect Feed: resumeFeed resolves and fetchStatus stays in flight
    await act(async () => {
      fireEvent.click(screen.getByTestId("feed-resume-btn"));
      await flushMicrotasks();
    });

    // Newer WS feed_status arrives while fetchStatus() is still pending
    await act(async () => {
      for (const listener of feedStatusListeners) {
        listener({
          type: "feed_status",
          boot_id: "boot-ws",
          status_seq: 9,
          hub_connected: true,
          global_recovery_active: true,
          feed_state: "DEGRADED",
          contracts: {
            "CON.F.US.MES.H26": {
              contract_id: "CON.F.US.MES.H26",
              live_mode: false,
              state: "RECOVERING",
            },
          },
          hub_paused: true,
          pause_reason: "rate_limited_paused",
          provider_restriction_uncertain: false,
          transport_unverified: false,
          cooldown_remaining_sec: 30,
          scanner: {
            enabled: true,
            symbols: ["MES"],
            contracts: {
              "CON.F.US.MES.H26": {
                contract_id: "CON.F.US.MES.H26",
                root_symbol: "MES",
                state: "LIVE",
                ready: true,
                last_135m_close_utc: 1700000000,
              },
            },
          },
        });
      }
      await flushMicrotasks();
    });

    // Stale fetchStatus resolves claiming unpaused + LIVE + lower status_seq
    await act(async () => {
      resolveDelayedStatus({
        connected: true,
        live: false,
        boot_id: "boot-ws",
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
        hub_paused: false,
        pause_reason: null,
        provider_restriction_uncertain: false,
        transport_unverified: false,
        cooldown_remaining_sec: 0,
        scanner: { enabled: false, symbols: ["MES"], contracts: {} },
        alerts: {
          telegram_configured: true,
          scanner_enabled: false,
          alert_ttl_seconds: 180,
          outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
          suppressed_signals: 0,
          recovered_historical_skipped: 0,
          last_error: null,
        },
      });
      await flushMicrotasks();
    });

    expect(screen.getByTestId("feed-status-label").textContent).toBe("Feed: PAUSED");
    expect(screen.getByTestId("feed-status-label").getAttribute("title")).toBe(
      "rate_limited_paused",
    );
    expect(screen.getByTestId("feed-resume-btn")).toBeTruthy();
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: LIVE (1/1)");
    expect(useAgentStore.getState().activeHealthBootId).toBe("boot-ws");
    expect(useAgentStore.getState().lastHealthStatusSeq).toBe(9);
    expect(useAgentStore.getState().globalRecoveryActive).toBe(true);
  });

  it("requests all 7 FUT and FX root symbols when resolving contracts on bootstrap", async () => {
    /**
     * Contract: App bootstraps contract resolution with all 7 ROOT_SYMBOLS
     * (MES, MNQ, MYM, MGC, 6E, 6B, 6A) while keeping layout-4-future default unchanged.
     * Defect caught: App.tsx defaulting contract fetches to only the original 4 FUT symbols.
     */
    const defaultFourPane: LayoutRecord = {
      ...SAMPLE_LAYOUT,
      id: "layout-4-future",
      name: "4 Future",
      template_id: "4-grid-2x2",
      panes: [
        { pane_id: "pane-1", root_symbol: "MES", timeframe: "135m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-2", root_symbol: "MNQ", timeframe: "135m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-3", root_symbol: "MYM", timeframe: "135m", live_mode: false, playback_mode: "live" },
        { pane_id: "pane-4", root_symbol: "MGC", timeframe: "135m", live_mode: false, playback_mode: "live" },
      ],
      is_default: true,
    };
    fetchSessionMock.mockResolvedValue({ authenticated: true, csrf_token: "csrf-7sym" });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      boot_id: "boot-7sym",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {},
      scanner: {
        enabled: true,
        symbols: ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
        contracts: {},
      },
    } as unknown as StatusResponse);
    listLayoutsMock.mockResolvedValue([defaultFourPane]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.Z26", name: "MES" }, error_type: null, error: null },
        MNQ: { selected: { id: "CON.F.US.MNQ.Z26", name: "MNQ" }, error_type: null, error: null },
        MYM: { selected: { id: "CON.F.US.MYM.Z26", name: "MYM" }, error_type: null, error: null },
        MGC: { selected: { id: "CON.F.US.MGC.Z26", name: "MGC" }, error_type: null, error: null },
        "6E": { selected: { id: "CON.F.US.EU6.H26", name: "6E" }, error_type: null, error: null },
        "6B": { selected: { id: "CON.F.US.BP6.M26", name: "6B" }, error_type: null, error: null },
        "6A": { selected: { id: "CON.F.US.DA6.U26", name: "6A" }, error_type: null, error: null },
      },
    } as unknown as ContractsResponse);

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });
    expect(fetchContractsMock).toHaveBeenCalledWith(
      ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"],
      false,
      expect.any(AbortSignal),
    );
    const activeLayout = useLayoutStore.getState().activeLayout;
    expect(activeLayout?.id).toBe("layout-4-future");
    expect(activeLayout?.template_id).toBe("4-grid-2x2");
    expect(activeLayout?.panes.map((p) => p.root_symbol)).toEqual(["MES", "MNQ", "MYM", "MGC"]);
  });

  it("invokes ensureDefaultIndicatorsForPane when a pane transitions to hydrated", async () => {
    /**
     * Contract: Once App has agent sync enabled and a pane's hydrationByPane entry becomes
     * "hydrated", App invokes useAgentStore.getState().ensureDefaultIndicatorsForPane(paneId)
     * without raw timers or crashing.
     * Defect caught: App.tsx failing to wire default 3-indicator auto-load after hydration.
     */
    const ensureSpy = vi
      .spyOn(useAgentStore.getState(), "ensureDefaultIndicatorsForPane")
      .mockResolvedValue([]);
    fetchSessionMock.mockResolvedValue({ authenticated: true, csrf_token: "csrf-auto-ind" });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      boot_id: "boot-auto-ind",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {},
      agent: { enabled: true },
    } as unknown as StatusResponse);
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.Z26", name: "MES" }, error_type: null, error: null },
        MNQ: { selected: { id: "CON.F.US.MNQ.Z26", name: "MNQ" }, error_type: null, error: null },
        MYM: { selected: { id: "CON.F.US.MYM.Z26", name: "MYM" }, error_type: null, error: null },
        MGC: { selected: { id: "CON.F.US.MGC.Z26", name: "MGC" }, error_type: null, error: null },
      },
    } as unknown as ContractsResponse);

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    await act(async () => {
      useAgentStore.setState({
        hydrationByPane: {
          "pane-1": {
            status: "hydrated",
            gen: 1,
            scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|5m|0",
            attempts: 1,
          },
        },
      });
      await flushMicrotasks();
    });

    expect(ensureSpy).toHaveBeenCalledWith("pane-1");
    ensureSpy.mockRestore();
  });

  it("re-invokes ensureDefaultIndicatorsForPane when replay cursor advances (G4 R4 P1-002, P2-001)", async () => {
    /**
     * Contract: When replaySession advances cursorIndex (changing the cursor bar time), App's
     * auto-load useEffect re-invokes ensureDefaultIndicatorsForPane for hydrated panes so a run
     * invalidated mid-scrub recovers automatically at the new replay cursor.
     * Defect caught: Stale effect deps leaving replay panes without default indicators after scrub.
     */
    useReplayStore.getState().reset();
    const ensureSpy = vi
      .spyOn(useAgentStore.getState(), "ensureDefaultIndicatorsForPane")
      .mockResolvedValue([]);
    fetchSessionMock.mockResolvedValue({ authenticated: true, csrf_token: "csrf-replay-ind" });
    fetchStatusMock.mockResolvedValue({
      connected: true,
      live: false,
      boot_id: "boot-replay-ind",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {},
      agent: { enabled: true },
    } as unknown as StatusResponse);
    listLayoutsMock.mockResolvedValue([SAMPLE_LAYOUT]);
    fetchContractsMock.mockResolvedValue({
      live: false,
      contracts: {
        MES: { selected: { id: "CON.F.US.MES.Z26", name: "MES" }, error_type: null, error: null },
        MNQ: { selected: { id: "CON.F.US.MNQ.Z26", name: "MNQ" }, error_type: null, error: null },
        MYM: { selected: { id: "CON.F.US.MYM.Z26", name: "MYM" }, error_type: null, error: null },
        MGC: { selected: { id: "CON.F.US.MGC.Z26", name: "MGC" }, error_type: null, error: null },
      },
    } as unknown as ContractsResponse);

    render(<App />);
    await act(async () => {
      await flushMicrotasks();
    });

    await act(async () => {
      useAgentStore.setState({
        hydrationByPane: {
          "pane-1": {
            status: "hydrated",
            gen: 1,
            scopeKey: "default|layout-1|pane-1|MES|CON.F.US.MES.Z26|5m|0",
            attempts: 1,
          },
        },
      });
      await flushMicrotasks();
    });
    expect(ensureSpy).toHaveBeenCalledTimes(1);

    await act(async () => {
      useReplayStore.setState({
        isOpen: true,
        target: {
          paneId: "pane-1",
          rootSymbol: "MES",
          contractId: "CON.F.US.MES.Z26",
          timeframe: "5m",
          liveMode: false,
        },
        session: {
          rootSymbol: "MES",
          bars: [
            { time: 1700000000, open: 5000, high: 5002, low: 4999, close: 5001, volume: 10, is_closed: true },
            { time: 1700000300, open: 5001, high: 5003, low: 5000, close: 5002, volume: 12, is_closed: true },
          ],
          startIndex: 0,
          cursorIndex: 0,
          nextSeq: 1,
          nextTradeNum: 1,
          openPosition: null,
          closedTrades: [],
          realizedPnlDollars: 0,
          actions: [],
          checkpoints: [],
        },
      });
      await flushMicrotasks();
    });
    const callsAtCursor0 = ensureSpy.mock.calls.length;
    expect(callsAtCursor0).toBeGreaterThan(1);

    await act(async () => {
      const curSession = useReplayStore.getState().session!;
      useReplayStore.setState({
        session: { ...curSession, cursorIndex: 1 },
      });
      await flushMicrotasks();
    });
    expect(ensureSpy.mock.calls.length).toBeGreaterThan(callsAtCursor0);
    expect(ensureSpy).toHaveBeenLastCalledWith("pane-1");

    ensureSpy.mockRestore();
    useReplayStore.getState().reset();
  });
});
