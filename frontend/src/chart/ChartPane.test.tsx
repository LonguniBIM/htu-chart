// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, type FetchBarsParams } from "../api/client";
import type {
  AgentIndicatorsListResponse,
  BarsResponse,
  DrawingCommandRequest,
  DrawingCommandResponse,
  DrawingRecord,
  DrawingScopeResponse,
  OhlcvBar,
  PaneConfig,
  RootSymbol,
  Timeframe,
  WsBarUpdateMessage,
  WsResyncRequiredMessage,
  WsSubscribedMessage,
} from "../api/types";
import type { MarketWsClient, WsConnectionState } from "../api/wsClient";
import { useAgentStore } from "../agent/agentStore";
import { useBacktestStore } from "../backtest/backtestStore";
import { LayoutSyncController } from "../layout/syncController";
import { useReplayStore } from "../replay/replayStore";
import { buildDrawingScopeKey, useDrawingStore } from "../store/drawingStore";
import { ChartPane } from "./ChartPane";
import { snapFutureCrosshairTime } from "./futureCrosshair";
import { BacktestOverlayPrimitive } from "../backtest/BacktestOverlayPrimitive";
import { DrawingsOverlayPrimitive } from "../drawings/DrawingsOverlayPrimitive";
import { BarCountdownPrimitive } from "./BarCountdownPrimitive";
import { VerticalCursorLockPrimitive } from "./VerticalCursorLockPrimitive";
import { resetCountdownClockHubForTests } from "./countdownClock";
import {
  DEFAULT_CHART_SETTINGS,
  clampLookbackDaysForTimeframe,
  cloneChartSettings,
  resolveEffectiveLookbackDays,
  useChartSettingsStore,
} from "./chartSettingsStore";
import { PaneFetchCoordinator } from "./fetchGuard";

const candleSetData = vi.fn();
const candleUpdate = vi.fn();
const volumeSetData = vi.fn();
const volumeUpdate = vi.fn();
const lineSetData = vi.fn();
const removeSeriesMock = vi.fn();
const setMarkersMock = vi.fn();
const markersDetachMock = vi.fn();
const fitContentMock = vi.fn();
const applyOptionsMock = vi.fn();
const candleApplyOptionsMock = vi.fn();
const volumeApplyOptionsMock = vi.fn();
const chartPriceScaleApplyOptionsMock = vi.fn();
const leftPriceScaleWidthMock = vi.fn<() => number>(() => 0);
const attachPrimitiveMock = vi.fn();
const detachPrimitiveMock = vi.fn();
const priceToCoordinateMock = vi.fn<(price: number) => number | null>((price) => (5050 - price) * 4);
const coordinateToPriceMock = vi.fn<(y: number) => number | null>((y) => 5050 - y / 4);
const timeToCoordinateMock = vi.fn<(time: number) => number | null>((time) => (time - 1700000000) / 10 + 100);
const coordinateToTimeMock = vi.fn<(x: number) => number | null>(() => null);
const logicalToCoordinateMock = vi.fn<(logical: number) => number | null>((logical) => 100 + logical * 30);
const coordinateToLogicalMock = vi.fn<(x: number) => number | null>((x) => (x - 100) / 30);
const timeScaleWidthMock = vi.fn<() => number>(() => 530);
const timeScaleHeightMock = vi.fn<() => number>(() => 28);
const setCrosshairPositionMock = vi.fn();
const clearCrosshairPositionMock = vi.fn();
const getVisibleRangeMock = vi.fn<() => { from: number; to: number } | null>(() => null);
const setVisibleRangeMock = vi.fn<(range: { from: number; to: number }) => void>();
const getVisibleLogicalRangeMock = vi.fn<() => { from: number; to: number } | null>(() => null);
const setVisibleLogicalRangeMock = vi.fn<(range: { from: number; to: number }) => void>();
let scrollPositionImpl: (() => number) | undefined;
const scrollPositionMock = vi.fn<() => number>(() => 0);
const scrollToRealTimeMock = vi.fn();
let timeToIndexImpl: ((time: number, findNearest?: boolean) => number | null) | undefined;
let crosshairMoveHandlers: Array<(param: unknown) => void> = [];
let clickHandlers: Array<(param: unknown) => void> = [];
let visibleRangeHandlers: Array<(range: { from: number; to: number } | null) => void> = [];
let visibleLogicalRangeHandlers: Array<(range: { from: number; to: number } | null) => void> = [];

vi.mock("lightweight-charts", () => {
  const CandlestickSeries = Symbol("CandlestickSeries");
  const HistogramSeries = Symbol("HistogramSeries");
  const LineSeries = Symbol("LineSeries");
  return {
    CandlestickSeries,
    HistogramSeries,
    LineSeries,
    ColorType: { Solid: "solid", VerticalGradient: "gradient" },
    CrosshairMode: { Normal: 0, Magnet: 1 },
    createSeriesMarkers: vi.fn((_series: unknown, initialMarkers: unknown[] = []) => {
      setMarkersMock(initialMarkers);
      return {
        setMarkers: setMarkersMock,
        markers: () => [],
        detach: markersDetachMock,
      };
    }),
    createChart: vi.fn(() => {
      let candleSeriesApi: unknown;
      const timeScaleApi = {
        fitContent: fitContentMock,
        width: timeScaleWidthMock,
        height: timeScaleHeightMock,
        timeToCoordinate: timeToCoordinateMock,
        coordinateToTime: coordinateToTimeMock,
        logicalToCoordinate: logicalToCoordinateMock,
        coordinateToLogical: coordinateToLogicalMock,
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
        subscribeVisibleLogicalRangeChange: vi.fn(
          (handler: (range: { from: number; to: number } | null) => void) => {
            visibleLogicalRangeHandlers.push(handler);
          },
        ),
        unsubscribeVisibleLogicalRangeChange: vi.fn(
          (handler: (range: { from: number; to: number } | null) => void) => {
            visibleLogicalRangeHandlers = visibleLogicalRangeHandlers.filter((h) => h !== handler);
          },
        ),
        get scrollPosition() {
          return scrollPositionImpl;
        },
        scrollToRealTime: scrollToRealTimeMock,
        getVisibleRange: getVisibleRangeMock,
        setVisibleRange: setVisibleRangeMock,
        getVisibleLogicalRange: getVisibleLogicalRangeMock,
        setVisibleLogicalRange: setVisibleLogicalRangeMock,
        get timeToIndex() {
          return timeToIndexImpl;
        },
      };
      const chartApi = {
        addSeries: vi.fn((seriesType: unknown) => {
          if (seriesType === CandlestickSeries) {
            candleSeriesApi = {
              setData: candleSetData,
              update: candleUpdate,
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
                detachPrimitiveMock(primitive);
                primitive.detached?.();
              }),
              priceToCoordinate: priceToCoordinateMock,
              coordinateToPrice: coordinateToPriceMock,
              applyOptions: candleApplyOptionsMock,
              priceScale: () => ({ applyOptions: vi.fn() }),
            };
            return candleSeriesApi;
          }
          if (seriesType === LineSeries) {
            return {
              setData: lineSetData,
              priceScale: () => ({ applyOptions: vi.fn() }),
            };
          }
          return {
            setData: volumeSetData,
            update: volumeUpdate,
            applyOptions: volumeApplyOptionsMock,
            priceScale: () => ({ applyOptions: vi.fn() }),
          };
        }),
        removeSeries: removeSeriesMock,
        subscribeCrosshairMove: vi.fn((handler: (param: unknown) => void) => {
          crosshairMoveHandlers.push(handler);
        }),
        unsubscribeCrosshairMove: vi.fn((handler: (param: unknown) => void) => {
          crosshairMoveHandlers = crosshairMoveHandlers.filter((h) => h !== handler);
        }),
        subscribeClick: vi.fn((handler: (param: unknown) => void) => {
          clickHandlers.push(handler);
        }),
        unsubscribeClick: vi.fn((handler: (param: unknown) => void) => {
          clickHandlers = clickHandlers.filter((h) => h !== handler);
        }),
        setCrosshairPosition: setCrosshairPositionMock,
        clearCrosshairPosition: clearCrosshairPositionMock,
        applyOptions: applyOptionsMock,
        priceScale: (priceScaleId?: string) =>
          priceScaleId === "left"
            ? {
                applyOptions: chartPriceScaleApplyOptionsMock,
                width: leftPriceScaleWidthMock,
              }
            : { applyOptions: chartPriceScaleApplyOptionsMock },
        remove: vi.fn(),
        timeScale: () => timeScaleApi,
      };
      return chartApi;
    }),
  };
});

const fetchBarsMock = vi.fn<
  (params: FetchBarsParams, signal?: AbortSignal) => Promise<BarsResponse>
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
const fetchAgentIndicatorsMock = vi.fn<
  (
    params?: {
      workspace_id?: string | undefined;
      pane_id?: string | undefined;
      show_closed_bt7h?: boolean | undefined;
    },
    signal?: AbortSignal,
  ) => Promise<AgentIndicatorsListResponse>
>();

vi.mock("../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/client")>();
  return {
    ...actual,
    fetchBars: (params: FetchBarsParams, signal?: AbortSignal) =>
      fetchBarsMock(params, signal),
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
    fetchAgentIndicators: (
      params?: {
        workspace_id?: string | undefined;
        pane_id?: string | undefined;
        show_closed_bt7h?: boolean | undefined;
      },
      signal?: AbortSignal,
    ) => fetchAgentIndicatorsMock(params, signal),
  };
});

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

function makeBar(time: number, close: number, isClosed = true, volume = 25): OhlcvBar {
  return {
    time,
    open: close - 1,
    high: close + 1,
    low: close - 2,
    close,
    volume,
    is_closed: isClosed,
  };
}

function makeBarsResponse(contractId: string, bars: OhlcvBar[]): BarsResponse {
  return {
    provider: "topstepx",
    live: false,
    contract_id: contractId,
    root_symbol: "MES",
    timeframe: "5m",
    start_time: bars[0]?.time ?? 0,
    end_time: bars[bars.length - 1]?.time ?? 0,
    count: bars.length,
    include_partial: true,
    quality: {
      is_complete: true,
      truncated: false,
      provider_gap: false,
      quarantined_count: 0,
    },
    bars,
  };
}

function createFakeWsClient() {
  const barListeners = new Set<(msg: WsBarUpdateMessage) => void>();
  const resyncListeners = new Set<(msg: WsResyncRequiredMessage) => void>();
  const subscribedListeners = new Set<(msg: WsSubscribedMessage) => void>();
  const connectionStateListeners = new Set<(state: WsConnectionState) => void>();
  const subscribe = vi.fn<(contractId: string, timeframe: Timeframe) => () => void>(
    () => vi.fn(),
  );

  const stub = {
    subscribe,
    onBarUpdate: (listener: (msg: WsBarUpdateMessage) => void) => {
      barListeners.add(listener);
      return () => {
        barListeners.delete(listener);
      };
    },
    onResyncRequired: (listener: (msg: WsResyncRequiredMessage) => void) => {
      resyncListeners.add(listener);
      return () => {
        resyncListeners.delete(listener);
      };
    },
    onSubscribed: (listener: (msg: WsSubscribedMessage) => void) => {
      subscribedListeners.add(listener);
      return () => {
        subscribedListeners.delete(listener);
      };
    },
    onConnectionState: (listener: (state: WsConnectionState) => void) => {
      connectionStateListeners.add(listener);
      return () => {
        connectionStateListeners.delete(listener);
      };
    },
  };

  return {
    client: stub as unknown as MarketWsClient,
    subscribe,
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
    emitResyncRequired: (msg: WsResyncRequiredMessage) => {
      for (const listener of resyncListeners) {
        listener(msg);
      }
    },
    emitConnectionState: (state: WsConnectionState) => {
      for (const listener of connectionStateListeners) {
        listener(state);
      }
    },
  };
}

class MockResizeObserver {
  observe = vi.fn();
  unobserve = vi.fn();
  disconnect = vi.fn();
}

describe("ChartPane (F06, P1-R3-01, P1-R3-02)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    fetchBarsMock.mockReset();
    fetchDrawingsMock.mockReset();
    postDrawingCommandMock.mockReset();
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
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    useBacktestStore.getState().setAuthErrorHandler(null);
    useBacktestStore.getState().reset();
    useReplayStore.getState().reset();
    useAgentStore.getState().reset();
    useChartSettingsStore.getState().resetSettings();
    useChartSettingsStore.getState().setHistoryLookbackDays(null);
    candleApplyOptionsMock.mockReset();
    volumeApplyOptionsMock.mockReset();
    chartPriceScaleApplyOptionsMock.mockReset();
    leftPriceScaleWidthMock.mockReset();
    leftPriceScaleWidthMock.mockReturnValue(0);
    timeScaleWidthMock.mockReset();
    timeScaleWidthMock.mockReturnValue(530);
    lineSetData.mockReset();
    removeSeriesMock.mockReset();
    setMarkersMock.mockReset();
    markersDetachMock.mockReset();
    crosshairMoveHandlers = [];
    clickHandlers = [];
    visibleRangeHandlers = [];
    visibleLogicalRangeHandlers = [];
    getVisibleRangeMock.mockReset();
    getVisibleRangeMock.mockReturnValue(null);
    setVisibleRangeMock.mockReset();
    getVisibleLogicalRangeMock.mockReset();
    getVisibleLogicalRangeMock.mockReturnValue(null);
    setVisibleLogicalRangeMock.mockReset();
    scrollPositionMock.mockReset();
    scrollPositionMock.mockReturnValue(0);
    scrollPositionImpl = scrollPositionMock;
    scrollToRealTimeMock.mockReset();
    timeToIndexImpl = undefined;
    setCrosshairPositionMock.mockReset();
    clearCrosshairPositionMock.mockReset();
    vi.stubGlobal("ResizeObserver", MockResizeObserver);
  });

  afterEach(() => {
    vi.useRealTimers();
    cleanup();
    useDrawingStore.getState().reset();
    useAgentStore.getState().reset();
    useChartSettingsStore.getState().resetSettings();
    useChartSettingsStore.getState().setHistoryLookbackDays(null);
    timeToIndexImpl = undefined;
    vi.unstubAllGlobals();
  });

  it("clears candle and volume series immediately on MES -> MNQ switch before fetchBars resolves", async () => {
    /**
     * Contract: Switching a mounted ChartPane from MES to MNQ immediately clears
     * candleSeries and volumeSeries with setData([]) before the new fetchBars resolves.
     * Defect caught: Prior symbol's bars lingering on screen during slow/pending switch fetches.
     */
    const mesFetch = createDeferred<BarsResponse>();
    const mnqFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(mesFetch.promise).mockReturnValueOnce(mnqFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const mesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender } = render(
      <ChartPane
        pane={mesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      mesFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await mesFetch.promise;
    });

    expect(candleSetData).toHaveBeenCalledTimes(2);
    candleSetData.mockClear();
    volumeSetData.mockClear();

    const mnqPane: PaneConfig = { ...mesPane, root_symbol: "MNQ" };
    rerender(
      <ChartPane
        pane={mnqPane}
        contractId="CON.F.US.MNQ.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(candleSetData).toHaveBeenCalledWith([]);
    expect(volumeSetData).toHaveBeenCalledWith([]);
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    await act(async () => {
      mnqFetch.resolve(makeBarsResponse("CON.F.US.MNQ.H26", [makeBar(2000, 18000)]));
      await mnqFetch.promise;
    });
  });

  it("buffers WS bar_update while fetchBars is pending and reconciles on resolve", async () => {
    /**
     * Contract: WS bar_update messages arriving while fetchBars is in flight are buffered
     * (not applied prematurely via series.update) and merged into candleSeries.setData on resolve.
     * Defect caught: Real-time ticks dropped or misordered while REST snapshot is in flight.
     */
    const pendingFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(pendingFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fakeWs.subscribe).toHaveBeenCalledWith("CON.F.US.MES.H26", "5m");

    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(2000, 5025),
    });

    // Cross-contract bar must be ignored by matchesWsBarTarget
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MNQ.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(2100, 18000),
    });

    expect(candleUpdate).not.toHaveBeenCalled();

    await act(async () => {
      pendingFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await pendingFetch.promise;
    });

    const lastCallBars = candleSetData.mock.calls[candleSetData.mock.calls.length - 1]?.[0] as
      | Array<{ time: number; close: number }>
      | undefined;
    expect(lastCallBars?.map((b) => b.time)).toEqual([1000, 2000]);
    expect(lastCallBars?.map((b) => b.time)).toContain(2000);
  });

  it("skips WS subscription and shows Hist only status when pane.live_mode !== activeFeedLive", async () => {
    /**
     * Contract: When activeFeedLive is known and differs from pane.live_mode, ChartPane must
     * NOT subscribe to /ws/market and must display an explicit Hist only status in the header.
     * Defect caught: Silent WS subscription mismatch leaving panes waiting indefinitely for live bars.
     */
    const pendingFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(pendingFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const livePane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: true,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={livePane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fakeWs.subscribe).not.toHaveBeenCalled();
    expect(screen.getByText(/Hist only \(feed: Sim\)/)).toBeTruthy();

    await act(async () => {
      pendingFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await pendingFetch.promise;
    });

    expect(screen.getByText(/Hist only \(feed: Sim\) · 1 bars/)).toBeTruthy();
  });

  it("triggers a second fetchBars resync when >500 distinct-timestamp WS bars overflow buffer while initial fetch is pending (P1-R3-01)", async () => {
    /**
     * Contract: When more than MAX_PENDING_WS_BARS (500) distinct-timestamp bar_update frames
     * arrive while fetchBars is pending, resolving fetchBars detects bufferOverflowRef and
     * increments resyncNonce to trigger a second fetchBars snapshot request.
     * Defect caught: Silent WS bar eviction without resync when buffer overflows during REST fetch.
     */
    const firstFetch = createDeferred<BarsResponse>();
    const resyncFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(firstFetch.promise).mockReturnValueOnce(resyncFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fetchBarsMock).toHaveBeenCalledTimes(1);

    for (let i = 0; i < 502; i += 1) {
      fakeWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "5m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(2000 + i * 300, 5000 + i),
      });
    }

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 4999)]));
      await firstFetch.promise;
    });

    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    await act(async () => {
      resyncFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 4999), makeBar(152300, 5501)]),
      );
      await resyncFetch.promise;
    });

    expect(screen.getByText("2 bars")).toBeTruthy();
  });

  it("ignores late-resolving MES fetchBars response after MNQ switch even if AbortSignal is ignored (P1-03)", async () => {
    /**
     * Contract: Even when an underlying transport ignores AbortSignal, resolving a stale MES
     * fetchBars promise after switching to MNQ and applying mnqBars must be rejected by
     * coordinator.isResponseCurrent and never overwrite candleSeries or volumeSeries.
     * Defect caught: Out-of-order late fetchBars response overwriting newer symbol chart data.
     */
    const mesDeferred = createDeferred<BarsResponse>();
    const mnqBars = [makeBar(2000, 20001)];
    const mesBars = [makeBar(1000, 5001)];

    fetchBarsMock
      .mockImplementationOnce(() => mesDeferred.promise)
      .mockImplementationOnce(() => Promise.resolve(makeBarsResponse("CON.F.US.MNQ.H26", mnqBars)));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const mesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender } = render(
      <ChartPane
        pane={mesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    const mnqPane: PaneConfig = { ...mesPane, root_symbol: "MNQ" };
    await act(async () => {
      rerender(
        <ChartPane
          pane={mnqPane}
          contractId="CON.F.US.MNQ.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await Promise.resolve();
    });

    await act(async () => {
      mesDeferred.resolve(makeBarsResponse("CON.F.US.MES.H26", mesBars));
      await mesDeferred.promise;
    });

    const lastCandleCall = candleSetData.mock.calls[candleSetData.mock.calls.length - 1]?.[0] as
      | Array<{ time: number; close: number }>
      | undefined;
    const lastVolumeCall = volumeSetData.mock.calls[volumeSetData.mock.calls.length - 1]?.[0] as
      | Array<{ time: number; value: number }>
      | undefined;
    const lastSetDataPrices = lastCandleCall?.map((bar) => bar.close);
    expect(lastSetDataPrices).toEqual([20001]);
    expect(lastVolumeCall?.map((bar) => bar.time)).toEqual([2000]);
  });

  it("skips WS subscription and shows Hist only status for 3m timeframe (P1-01)", async () => {
    /**
     * Contract: Non-aggregated timeframes (3m, 30m) must not subscribe over /ws/market and must
     * display explicit "Hist only (3m no live feed)" status alongside bar count.
     * Defect caught: Subscribing to unsupported 3m/30m live feeds causing server WS error frames.
     */
    const pendingFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(pendingFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane3m: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "3m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane3m}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fakeWs.subscribe).not.toHaveBeenCalled();
    expect(screen.getByText(/Hist only \(3m no live feed\)/)).toBeTruthy();

    await act(async () => {
      pendingFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await pendingFetch.promise;
    });

    expect(screen.getByText(/Hist only \(3m no live feed\) · 1 bars/)).toBeTruthy();
  });

  it("ignores delayed provisional WS tick when latest chart bar at same timestamp is already closed (P2-001)", async () => {
    /**
     * Contract: When the latest applied bar at timestamp T has is_closed=true, an inbound
     * provisional bar_update at timestamp T (is_closed=false) must be ignored.
     * Defect caught: Stale provisional WS bar overwriting a finalized closed bar on live chart.
     */
    const snapshotFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(snapshotFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      snapshotFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5008, true)]));
      await snapshotFetch.promise;
    });

    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1000, 5001, false),
    });

    expect(candleUpdate).not.toHaveBeenCalled();
    expect(volumeUpdate).not.toHaveBeenCalled();
  });

  it("triggers a post-ACK fetchBars snapshot resync when subscribed ACK arrives after initial load (P2-001)", async () => {
    /**
     * Contract: When initial fetchBars resolves with [1000] before the server's WS "subscribed"
     * ACK arrives, receiving { type: "subscribed", contract_id, timeframe } for this pane triggers
     * a second fetchBars snapshot and applies [1000, 1060] to candleSeries.setData.
     * Defect caught: Bar gap between initial REST snapshot and server WS subscription registration.
     */
    const firstFetch = createDeferred<BarsResponse>();
    const resyncFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(firstFetch.promise).mockReturnValueOnce(resyncFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fetchBarsMock).toHaveBeenCalledTimes(1);

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await firstFetch.promise;
    });

    // Unrelated contract/timeframe subscribed ACKs must not trigger resync
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MNQ.H26",
        timeframe: "5m",
      });
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "15m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(1);

    // Matching subscribed ACK triggers second snapshot fetch
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    await act(async () => {
      resyncFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1060, 5012)]),
      );
      await resyncFetch.promise;
    });

    const lastCallBars = candleSetData.mock.calls[candleSetData.mock.calls.length - 1]?.[0] as
      | Array<{ time: number; close: number }>
      | undefined;
    expect(lastCallBars?.map((b) => b.time)).toEqual([1000, 1060]);
    expect(screen.getByText("2 bars")).toBeTruthy();
  });

  it("keeps live bar_update unblocked and retries after post-ACK resync fetchBars rejection (P1-R6-02, P2-002)", async () => {
    /**
     * Contract: When initial snapshot succeeds ([1000]) and a subsequent post-ACK resync fetchBars
     * rejects, ChartPane restores snapshotReadyGenRef so live bar_update (1060) immediately updates
     * candleSeries.update(...) rather than freezing in the buffer, surfaces a Retry button, and
     * schedules a bounded retry via scheduleRetry that recovers on a 3rd fetchBars call.
     * Defect caught: Post-ACK resync failure leaving snapshotReadyGenRef != activeGenerationRef forever.
     */
    vi.useFakeTimers();
    const firstFetch = createDeferred<BarsResponse>();
    const failedResyncFetch = createDeferred<BarsResponse>();
    const retryResyncFetch = createDeferred<BarsResponse>();
    fetchBarsMock
      .mockReturnValueOnce(firstFetch.promise)
      .mockReturnValueOnce(failedResyncFetch.promise)
      .mockReturnValueOnce(retryResyncFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await firstFetch.promise;
    });

    // Subscribed ACK triggers 2nd fetchBars resync
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    // 2nd fetchBars rejects with transient error
    await act(async () => {
      failedResyncFetch.reject(new Error("Transient upstream 503"));
      await Promise.resolve();
    });

    expect(screen.getByText(/resync error: Transient upstream 503/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Retry" })).toBeTruthy();

    // Live bar_update after failed resync must apply immediately (not freeze in buffer)
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1060, 5015),
    });

    expect(candleUpdate).toHaveBeenCalledWith(
      expect.objectContaining({ time: 1060, close: 5015 }),
    );
    expect(volumeUpdate).toHaveBeenCalledWith(
      expect.objectContaining({ time: 1060, value: 25 }),
    );

    // Advancing fake timers past 1500ms backoff triggers 3rd fetchBars retry
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(3);

    await act(async () => {
      retryResyncFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1060, 5015)]),
      );
      await retryResyncFetch.promise;
    });

    expect(screen.getByText("2 bars")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("flushes buffered WS bars in ascending order with closed-bar priority when post-ACK resync fetchBars rejects", async () => {
    /**
     * Contract: When WS bar_update frames (including a closed bar, a stale provisional tick at
     * the same timestamp, and a newer bar) arrive while a post-ACK fetchBars resync is pending,
     * rejecting that resync flushes pendingWsBarsRef onto candleSeries.update in ascending timestamp
     * order while preserving the closed bar's OHLCV over the stale provisional tick.
     * Defect caught: Buffered WS bars dropped or overwritten by stale provisional ticks on resync rejection.
     */
    const firstFetch = createDeferred<BarsResponse>();
    const failedResyncFetch = createDeferred<BarsResponse>();
    fetchBarsMock
      .mockReturnValueOnce(firstFetch.promise)
      .mockReturnValueOnce(failedResyncFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000, true)]));
      await firstFetch.promise;
    });

    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    // Emit newer bar first, then closed bar at 1060, then stale provisional tick at 1060
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1120, 5030, false, 55),
    });
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1060, 5020, true, 84),
    });
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1060, 5010, false, 17),
    });

    expect(candleUpdate).not.toHaveBeenCalled();

    await act(async () => {
      failedResyncFetch.reject(new Error("Transient upstream 503"));
      await Promise.resolve();
    });

    expect(screen.getByText(/resync error: Transient upstream 503/)).toBeTruthy();
    expect(candleUpdate).toHaveBeenCalledTimes(2);
    expect(candleUpdate.mock.calls.map((call) => (call[0] as { time: number }).time)).toEqual([
      1060, 1120,
    ]);
    expect(candleUpdate.mock.calls[0]?.[0]).toEqual({
      time: 1060,
      open: 5019,
      high: 5021,
      low: 5018,
      close: 5020,
    });
    expect(candleUpdate.mock.calls[1]?.[0]).toEqual({
      time: 1120,
      open: 5029,
      high: 5031,
      low: 5028,
      close: 5030,
    });
    expect(volumeUpdate.mock.calls[0]?.[0]).toEqual(
      expect.objectContaining({ time: 1060, value: 84 }),
    );
    expect(volumeUpdate.mock.calls[1]?.[0]).toEqual(
      expect.objectContaining({ time: 1120, value: 55 }),
    );

    // Subsequent live update after flush continues applying immediately
    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1180, 5040, false),
    });
    expect(candleUpdate).toHaveBeenCalledTimes(3);
    expect(candleUpdate.mock.calls[2]?.[0]).toEqual(
      expect.objectContaining({ time: 1180, close: 5040 }),
    );
  });

  it("enforces 1500ms -> 3000ms -> 6000ms automatic retry cap and recovers on manual Retry click", async () => {
    /**
     * Contract: Post-ACK resync rejections schedule automatic retries at [1500, 3000, 6000] ms,
     * stop after 3 automatic retries, and allow manual Retry click to reset the counter and recover.
     * Defect caught: Wrong backoff schedule, unbounded retry loop, or broken manual Retry recovery.
     */
    vi.useFakeTimers();
    const firstFetch = createDeferred<BarsResponse>();
    const resyncReject1 = createDeferred<BarsResponse>();
    const resyncReject2 = createDeferred<BarsResponse>();
    const resyncReject3 = createDeferred<BarsResponse>();
    const resyncReject4 = createDeferred<BarsResponse>();
    const manualSuccess = createDeferred<BarsResponse>();

    fetchBarsMock
      .mockReturnValueOnce(firstFetch.promise)
      .mockReturnValueOnce(resyncReject1.promise)
      .mockReturnValueOnce(resyncReject2.promise)
      .mockReturnValueOnce(resyncReject3.promise)
      .mockReturnValueOnce(resyncReject4.promise)
      .mockReturnValueOnce(manualSuccess.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await firstFetch.promise;
    });

    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    await act(async () => {
      resyncReject1.reject(new Error("fail-1"));
      await Promise.resolve();
    });

    // Retry 1 at 1500ms
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1499);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(3);

    await act(async () => {
      resyncReject2.reject(new Error("fail-2"));
      await Promise.resolve();
    });

    // Retry 2 at 3000ms
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2999);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(3);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(4);

    await act(async () => {
      resyncReject3.reject(new Error("fail-3"));
      await Promise.resolve();
    });

    // Retry 3 at 6000ms
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5999);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(4);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(5);

    await act(async () => {
      resyncReject4.reject(new Error("fail-4"));
      await Promise.resolve();
    });

    // Cap reached: advancing timer further triggers zero additional automatic fetches
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60000);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(5);

    // Manual Retry button triggers recovery fetch and clears Retry button
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Retry" }));
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(6);

    await act(async () => {
      manualSuccess.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1060, 5015)]),
      );
      await manualSuccess.promise;
    });

    expect(screen.getByText("2 bars")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("cancels pending retry timers on target change and unmount", async () => {
    /**
     * Contract: Pending snapshot retry timers scheduled by scheduleRetry must be cancelled when
     * the pane target changes (MES -> MNQ) or when ChartPane unmounts, triggering zero stale fetches.
     * Defect caught: Leaked retry timers firing stale fetchBars after symbol switch or unmount.
     */
    vi.useFakeTimers();
    const mesInitial = createDeferred<BarsResponse>();
    const mesResyncFail = createDeferred<BarsResponse>();
    const mnqInitial = createDeferred<BarsResponse>();
    const mnqResyncFail = createDeferred<BarsResponse>();

    fetchBarsMock
      .mockReturnValueOnce(mesInitial.promise)
      .mockReturnValueOnce(mesResyncFail.promise)
      .mockReturnValueOnce(mnqInitial.promise)
      .mockReturnValueOnce(mnqResyncFail.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const mesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender, unmount } = render(
      <ChartPane
        pane={mesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      mesInitial.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await mesInitial.promise;
      await vi.advanceTimersByTimeAsync(20);
    });

    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    await act(async () => {
      mesResyncFail.reject(new Error("mes-resync-fail"));
      await Promise.resolve();
    });
    expect(vi.getTimerCount()).toBe(1);

    // Switch target MES -> MNQ while 1500ms MES retry timer is pending
    const mnqPane: PaneConfig = { ...mesPane, root_symbol: "MNQ" };
    rerender(
      <ChartPane
        pane={mnqPane}
        contractId="CON.F.US.MNQ.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    expect(vi.getTimerCount()).toBe(0);
    expect(fetchBarsMock).toHaveBeenCalledTimes(3);

    await act(async () => {
      mnqInitial.resolve(makeBarsResponse("CON.F.US.MNQ.H26", [makeBar(2000, 18000)]));
      await mnqInitial.promise;
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(3);

    // Trigger pending MNQ resync retry timer, then unmount before timer fires
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MNQ.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(4);

    await act(async () => {
      mnqResyncFail.reject(new Error("mnq-resync-fail"));
      await Promise.resolve();
    });
    expect(vi.getTimerCount()).toBe(1);

    unmount();
    expect(vi.getTimerCount()).toBe(0);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(15000);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(4);
  });

  it("displays BarsQuality warnings alongside valid bars and clears them on clean target switch (P2-R11-002)", async () => {
    /**
     * Contract: When GET /api/bars returns HTTP 200 with degraded quality flags
     * ({ is_complete: false, truncated: true, provider_gap: true, quarantined_count: 2 }),
     * ChartPane renders valid bars (candleSetData + bar count) AND renders a status warning pill
     * ("Warning: truncated, provider gap, 2 quarantined"), and clears the warning immediately on
     * target switch and when switching to a target with clean quality.
     * Defect caught: ChartPane discarding response.quality or leaking stale warnings across switches.
     */
    const mesFetch = createDeferred<BarsResponse>();
    const mnqFetch = createDeferred<BarsResponse>();
    const incompleteFetch = createDeferred<BarsResponse>();
    fetchBarsMock
      .mockReturnValueOnce(mesFetch.promise)
      .mockReturnValueOnce(mnqFetch.promise)
      .mockReturnValueOnce(incompleteFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const mesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender } = render(
      <ChartPane
        pane={mesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      mesFetch.resolve({
        ...makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1300, 5010)]),
        quality: {
          is_complete: false,
          truncated: true,
          provider_gap: true,
          quarantined_count: 2,
        },
      });
      await mesFetch.promise;
    });

    const lastCandleCall = candleSetData.mock.calls[candleSetData.mock.calls.length - 1]?.[0] as
      | Array<{ time: number; close: number }>
      | undefined;
    expect(lastCandleCall?.map((b) => b.time)).toEqual([1000, 1300]);
    expect(screen.getByText("2 bars")).toBeTruthy();
    expect(screen.getByRole("status").textContent).toBe(
      "Warning: truncated, provider gap, 2 quarantined",
    );

    const mnqPane: PaneConfig = { ...mesPane, root_symbol: "MNQ" };
    rerender(
      <ChartPane
        pane={mnqPane}
        contractId="CON.F.US.MNQ.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(screen.queryByRole("status")).toBeNull();

    await act(async () => {
      mnqFetch.resolve(makeBarsResponse("CON.F.US.MNQ.H26", [makeBar(2000, 18000)]));
      await mnqFetch.promise;
    });

    expect(screen.getByText("1 bars")).toBeTruthy();
    expect(screen.queryByRole("status")).toBeNull();

    const mnq15mPane: PaneConfig = { ...mnqPane, timeframe: "15m" };
    rerender(
      <ChartPane
        pane={mnq15mPane}
        contractId="CON.F.US.MNQ.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      incompleteFetch.resolve({
        ...makeBarsResponse("CON.F.US.MNQ.H26", [makeBar(2000, 18000)]),
        timeframe: "15m",
        quality: {
          is_complete: false,
          truncated: false,
          provider_gap: false,
          quarantined_count: 0,
        },
      });
      await incompleteFetch.promise;
    });

    expect(screen.getByRole("status").textContent).toBe("Warning: incomplete");
  });

  it("clears series, skips retries, and invokes onAuthError on initial fetchBars 401 (P1-R12-001)", async () => {
    /**
     * Contract: When initial fetchBars rejects with ApiError(401), ChartPane immediately clears
     * candleSeries and volumeSeries, sets auth error status without Retry button, invokes
     * onAuthError(401, message), and schedules zero retry timers.
     * Defect caught: Treating 401 on /api/bars as transient error with retry amplification.
     */
    vi.useFakeTimers();
    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const onAuthError = vi.fn();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        onAuthError={onAuthError}
      />,
    );

    candleSetData.mockClear();
    volumeSetData.mockClear();

    await act(async () => {
      initialFetch.reject(new ApiError(401, "Session expired"));
      await Promise.resolve();
    });

    expect(candleSetData).toHaveBeenCalledWith([]);
    expect(volumeSetData).toHaveBeenCalledWith([]);
    expect(onAuthError).toHaveBeenCalledWith(401, expect.stringContaining("Session expired"));
    expect(screen.getByText("auth error")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(vi.getTimerCount()).toBe(0);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20000);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(1);
  });

  it("wipes loaded series, drops buffered WS bars, and invokes onAuthError on post-snapshot resync 403 (P1-R12-001, P2-R12-001)", async () => {
    /**
     * Contract: When a post-snapshot resync fetchBars rejects with ApiError(403), ChartPane clears
     * previously loaded series data and quality warnings, discards buffered WS bars without
     * calling series.update, schedules zero retries, and invokes onAuthError(403, message).
     * Defect caught: Post-snapshot resync 401/403 retaining stale bars and scheduling retries.
     */
    vi.useFakeTimers();
    const initialFetch = createDeferred<BarsResponse>();
    const resyncFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise).mockReturnValueOnce(resyncFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const onAuthError = vi.fn();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        onAuthError={onAuthError}
      />,
    );

    await act(async () => {
      initialFetch.resolve({
        ...makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]),
        quality: {
          is_complete: false,
          truncated: true,
          provider_gap: false,
          quarantined_count: 0,
        },
      });
      await initialFetch.promise;
      await vi.advanceTimersByTimeAsync(20);
    });
    expect(screen.getByRole("status").textContent).toBe("Warning: truncated");

    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);

    fakeWs.emitBarUpdate({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: makeBar(1060, 5025),
    });

    candleSetData.mockClear();
    volumeSetData.mockClear();

    await act(async () => {
      resyncFetch.reject(new ApiError(403, "Invalid CSRF token"));
      await Promise.resolve();
    });

    expect(candleSetData).toHaveBeenCalledWith([]);
    expect(volumeSetData).toHaveBeenCalledWith([]);
    expect(candleUpdate).not.toHaveBeenCalled();
    expect(volumeUpdate).not.toHaveBeenCalled();
    expect(screen.queryByRole("status")).toBeNull();
    expect(screen.getByText("auth error")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(onAuthError).toHaveBeenCalledWith(403, expect.stringContaining("Invalid CSRF token"));
    expect(vi.getTimerCount()).toBe(0);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20000);
      await Promise.resolve();
    });
    expect(fetchBarsMock).toHaveBeenCalledTimes(2);
  });

  it("registers imperative LayoutSyncController handle and applies crosshair, range, and centerOnTime with error isolation", async () => {
    /**
     * Contract: ChartPane registers a ChartPaneSyncHandle with LayoutSyncController, resolves
     * bar close price (exact or nearest) for setCrosshairPosition, calls clearCrosshairPosition
     * on null, applies setVisibleRange, computes centerOnTime from getVisibleRange or loaded bars,
     * and isolates chart errors without crashing.
     * Defect caught: Missing imperative sync registration, broken price lookup, or uncaught chart exceptions.
     */
    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: true,
      time: true,
      dateRange: true,
    });
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { unmount } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [
          makeBar(1000, 5000),
          makeBar(1300, 5012),
          makeBar(1600, 5025),
        ]),
      );
      await initialFetch.promise;
    });

    // Exact bar close match -> setCrosshairPosition(5012, 1300, series)
    syncController.onCrosshairMove("pane-2", 1300 as never);
    expect(setCrosshairPositionMock).toHaveBeenCalledWith(5012, 1300, expect.any(Object));

    // Nearest bar close match (1400 is closer to 1300 than 1600)
    syncController.onCrosshairMove("pane-2", 1400 as never);
    expect(setCrosshairPositionMock).toHaveBeenLastCalledWith(5012, 1400, expect.any(Object));

    // Null clears crosshair
    syncController.onCrosshairMove("pane-2", null);
    expect(clearCrosshairPositionMock).toHaveBeenCalledTimes(1);

    // Date range sync forwards to timeScale().setVisibleRange
    const targetRange = { from: 1000 as never, to: 1600 as never };
    syncController.onVisibleTimeRangeChange("pane-2", targetRange);
    expect(setVisibleRangeMock).toHaveBeenCalledWith(targetRange);

    // Time click sync with null getVisibleRange derives positive halfSpan from loaded bars ((1600-1000)/2 = 300)
    getVisibleRangeMock.mockReturnValueOnce(null);
    syncController.onTimeClick("pane-2", 1300 as never);
    expect(setVisibleRangeMock).toHaveBeenLastCalledWith({ from: 1000, to: 1600 });

    // Time click sync with existing getVisibleRange preserves halfSpan ((2000-1200)/2 = 400)
    getVisibleRangeMock.mockReturnValueOnce({ from: 1200, to: 2000 });
    syncController.onTimeClick("pane-2", 1500 as never);
    expect(setVisibleRangeMock).toHaveBeenLastCalledWith({ from: 1100, to: 1900 });

    // Chart errors are isolated cleanly
    setCrosshairPositionMock.mockImplementationOnce(() => {
      throw new Error("Out of range");
    });
    expect(() => syncController.onCrosshairMove("pane-2", 1300 as never)).not.toThrow();

    setVisibleRangeMock.mockImplementationOnce(() => {
      throw new Error("No data");
    });
    expect(() => syncController.onVisibleTimeRangeChange("pane-2", targetRange)).not.toThrow();

    // Unmount unregisters handle and unsubscribes listeners
    unmount();
    expect(crosshairMoveHandlers).toHaveLength(0);
    expect(clickHandlers).toHaveLength(0);
    expect(visibleRangeHandlers).toHaveLength(0);
    setCrosshairPositionMock.mockClear();
    syncController.onCrosshairMove("pane-2", 1300 as never);
    expect(setCrosshairPositionMock).not.toHaveBeenCalled();
  });

  it("forwards chart crosshair, click, and visible range events to LayoutSyncController", async () => {
    /**
     * Contract: User crosshair move, click, and visible time range changes inside ChartPane
     * invoke syncController.onCrosshairMove, onTimeClick, and onVisibleTimeRangeChange for other panes.
     * Defect caught: ChartPane chart events failing to propagate to peer panes via syncController.
     */
    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: true,
      time: true,
      dateRange: true,
    });
    const peerHandle = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerHandle);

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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000)]));
      await initialFetch.promise;
      await new Promise((resolve) => requestAnimationFrame(resolve));
    });

    const emptySeriesData = new Map();
    crosshairMoveHandlers[0]!({ time: 1000, seriesData: emptySeriesData });
    expect(peerHandle.applyCrosshairTime).toHaveBeenCalledWith(1000, null, "MES");

    crosshairMoveHandlers[0]!({ time: undefined, seriesData: emptySeriesData });
    expect(peerHandle.applyCrosshairTime).toHaveBeenLastCalledWith(null, null, "MES");

    clickHandlers[0]!({ time: 1000, seriesData: emptySeriesData });
    expect(peerHandle.centerOnTime).toHaveBeenCalledWith(1000);

    visibleRangeHandlers[0]!({ from: 900, to: 1200 });
    expect(peerHandle.applyVisibleTimeRange).toHaveBeenCalledWith({ from: 900, to: 1200 });
  });

  it("suppresses async next-frame visibleTimeRangeChange echo after applyVisibleTimeRange without blocking subsequent user pan/zoom (P1-001)", async () => {
    /**
     * Contract: When applyVisibleTimeRange invokes setVisibleRange and the chart asynchronously
     * emits subscribeVisibleTimeRangeChange on the next animation frame (e.g. timeframe-adjusted
     * range), ChartPane suppresses the echo so it never bounces back to the source pane, while
     * subsequent user pan/zoom events still propagate.
     * Defect caught: Lightweight Charts v5 async InvalidateMask echo bypassing LayoutSyncController's synchronous guard.
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    const rafMock = vi.fn((cb: FrameRequestCallback) => {
      const id = nextId++;
      rafCallbacks.set(id, cb);
      return id;
    });
    const cafMock = vi.fn((id: number) => {
      rafCallbacks.delete(id);
    });
    vi.stubGlobal("requestAnimationFrame", rafMock);
    vi.stubGlobal("cancelAnimationFrame", cafMock);

    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const sourcePane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(sourcePane);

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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1600, 5025)]),
      );
      await initialFetch.promise;
    });
    for (const [, cb] of Array.from(rafCallbacks.entries())) {
      cb(16);
    }
    rafCallbacks.clear();
    cafMock.mockClear();

    setVisibleRangeMock.mockImplementationOnce((range) => {
      requestAnimationFrame(() => {
        for (const handler of visibleRangeHandlers) {
          handler({ from: range.from - 60, to: range.to + 60 });
          handler({ from: range.from - 30, to: range.to + 30 });
        }
      });
    });

    syncController.onVisibleTimeRangeChange("pane-2", {
      from: 1000 as never,
      to: 1600 as never,
    });
    expect(setVisibleRangeMock).toHaveBeenCalledWith({ from: 1000, to: 1600 });
    expect(sourcePane.applyVisibleTimeRange).not.toHaveBeenCalled();

    const frameEntries = Array.from(rafCallbacks.entries());
    rafCallbacks.clear();
    for (const [, cb] of frameEntries) {
      cb(16);
    }

    expect(sourcePane.applyVisibleTimeRange).not.toHaveBeenCalled();
    expect(rafCallbacks.size).toBe(0);

    // Subsequent user pan/zoom propagates normally
    visibleRangeHandlers[0]!({ from: 1100, to: 1500 });
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledWith({ from: 1100, to: 1500 });
  });

  it("suppresses async next-frame visibleTimeRangeChange after centerOnTime when both time and dateRange sync are enabled (P1-001)", async () => {
    /**
     * Contract: When both time and dateRange sync are enabled, an async next-frame
     * visibleTimeRangeChange emitted after centerOnTime is suppressed and does not trigger
     * a dateRange broadcast back to sourcePane.
     * Defect caught: centerOnTime triggering an async dateRange feedback broadcast after activeTimeSource clears.
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );

    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: true,
      dateRange: true,
    });
    const sourcePane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(sourcePane);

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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [
          makeBar(1000, 5000),
          makeBar(1300, 5012),
          makeBar(1600, 5025),
        ]),
      );
      await initialFetch.promise;
    });

    setVisibleRangeMock.mockImplementationOnce((range) => {
      requestAnimationFrame(() => {
        for (const handler of visibleRangeHandlers) {
          handler(range);
        }
      });
    });

    syncController.onTimeClick("pane-2", 1300 as never);
    expect(setVisibleRangeMock).toHaveBeenCalledWith({ from: 1000, to: 1600 });

    const frameEntries = Array.from(rafCallbacks.entries());
    rafCallbacks.clear();
    for (const [, cb] of frameEntries) {
      cb(16);
    }

    expect(sourcePane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // Subsequent user pan/zoom propagates normally
    visibleRangeHandlers[0]!({ from: 1050, to: 1550 });
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledWith({ from: 1050, to: 1550 });
  });

  it("resets echo suppression on the next animation frame when setVisibleRange is a no-op and cancels pending rAF on unmount (P1-001)", async () => {
    /**
     * Contract: When setVisibleRange fires no visibleTimeRangeChange callback (e.g. identical
     * range no-op), the scheduled animation frame resets suppression so subsequent user pan/zoom
     * propagates, and unmounting cancels any pending suppression rAF.
     * Defect caught: Stuck suppressRangeEchoRef swallowing future user pan/zoom after a no-op range update.
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    const cafMock = vi.fn((id: number) => {
      rafCallbacks.delete(id);
    });
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal("cancelAnimationFrame", cafMock);

    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const sourcePane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(sourcePane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { unmount } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1000, 5000), makeBar(1600, 5025)]),
      );
      await initialFetch.promise;
    });
    for (const [, cb] of Array.from(rafCallbacks.entries())) {
      cb(16);
    }
    rafCallbacks.clear();
    cafMock.mockClear();

    // No-op setVisibleRange: no visibleRangeHandlers callback fired
    syncController.onVisibleTimeRangeChange("pane-2", {
      from: 1000 as never,
      to: 1600 as never,
    });
    expect(setVisibleRangeMock).toHaveBeenCalledTimes(1);
    expect(rafCallbacks.size).toBe(1);

    // Flush the next animation frame -> clears suppression
    const frameEntries = Array.from(rafCallbacks.entries());
    rafCallbacks.clear();
    for (const [, cb] of frameEntries) {
      cb(16);
    }
    expect(rafCallbacks.size).toBe(0);

    // Subsequent user pan/zoom now propagates
    visibleRangeHandlers[0]!({ from: 1200, to: 1500 });
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(sourcePane.applyVisibleTimeRange).toHaveBeenCalledWith({ from: 1200, to: 1500 });

    // Pending rAF from another no-op update is cancelled cleanly on unmount
    syncController.onVisibleTimeRangeChange("pane-2", {
      from: 1000 as never,
      to: 1600 as never,
    });
    expect(rafCallbacks.size).toBe(1);
    unmount();
    expect(cafMock).toHaveBeenCalledTimes(1);
    expect(rafCallbacks.size).toBe(0);
  });

  it("hydrates drawings, attaches/detaches primitive, places drawings with Magnet & distinct ray, drags handles, and suppresses Time sync mid-draw (Phase 4 Part 2)", async () => {
    /**
     * Contract: ChartPane hydrates drawings on target ready and resyncNonce, attaches/detaches
     * DrawingsOverlayPrimitive, supports pointer placement (hline, trendline, ray distinct anchors,
     * Magnet OHLC snap), disables/restores handleScroll/handleScale on handle drag, persists domain
     * (time, price) updates on pointerup, and suppresses syncController.onTimeClick while drawing.
     * Defect caught: Chart scroll hijacking handle drags, raw pixels persisted, or Time sync jumping panes mid-draw.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockImplementation(async (symbol, cmd) => {
      const anchors =
        cmd.action === "create"
          ? cmd.drawing.coordinates.anchors
          : cmd.action === "update" && cmd.drawing.coordinates !== undefined
            ? cmd.drawing.coordinates.anchors
            : [];
      return {
        symbol,
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        instrument: {
          root_symbol: "MES",
          name: "MES",
          exchange: "CME",
          tick_size: 0.25,
          tick_value: 1.25,
          currency: "USD",
        },
        scope_revision: cmd.expected_revision + 1,
        can_undo: true,
        can_redo: false,
        deduplicated: false,
        affected_ids: ["draw-created"],
        drawings:
          cmd.action === "create" || cmd.action === "update"
            ? [
                {
                  id: "draw-created",
                  revision: cmd.expected_revision + 1,
                  type: "ray",
                  symbol: "MES",
                  contract_id: "CON.F.US.MES.H26",
                  pane_id: "pane-1",
                  created_by: "user",
                  source_bar_refs: [],
                  coordinates: { anchors },
                  style: {},
                  metadata: {},
                  created_at_utc: 1700000000,
                  updated_at_utc: 1700000000,
                },
              ]
            : [],
      };
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: true,
      dateRange: false,
    });
    const otherPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(otherPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { unmount } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(attachPrimitiveMock).toHaveBeenCalledTimes(2);
    expect(fetchDrawingsMock).toHaveBeenCalledWith(
      "MES",
      { contract_id: "CON.F.US.MES.H26", pane_id: "pane-1" },
      expect.any(AbortSignal),
    );

    // Resync via subscribed ACK triggers drawings re-hydration
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchDrawingsMock).toHaveBeenCalledTimes(2);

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

    // Place a Ray with two clicks at identical point -> distinct end.time enforced + Time sync suppressed
    useDrawingStore.getState().setActiveTool("ray");
    useDrawingStore.getState().setMagnetEnabled(true);
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      clickHandlers[0]?.({ time: 1700000000 });
      await Promise.resolve();
    });

    // Suppressed Time sync while placing drawing
    expect(otherPane.centerOnTime).not.toHaveBeenCalled();
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    const rayCreateCmd = postDrawingCommandMock.mock.calls[0]![1];
    expect(rayCreateCmd.action).toBe("create");
    if (rayCreateCmd.action === "create") {
      // Magnet snapped y=160 (price=5010) to nearest OHLC high=5012 on bar 1700000000, and ray end.time !== start.time
      expect(rayCreateCmd.drawing.type).toBe("ray");
      expect(rayCreateCmd.drawing.coordinates.anchors[0]).toEqual({
        role: "start",
        time: 1700000000,
        price: 5012,
      });
      expect(rayCreateCmd.drawing.coordinates.anchors[1]!.time).toBe(1700000300);
    }

    // Drag start anchor handle of the selected ray -> disables handleScroll/handleScale then restores on pointerup
    useDrawingStore.getState().setMagnetEnabled(false);
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");
    expect(useDrawingStore.getState().selectedByScope[scopeKey]).toBe("draw-created");

    applyOptionsMock.mockClear();
    // Start handle is at bar 0 (x=100) and price 5012 (y=(5050-5012)*4 = 152)
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 152, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });

    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    const updateCmd = postDrawingCommandMock.mock.calls[1]![1];
    expect(updateCmd.action).toBe("update");
    if (updateCmd.action === "update") {
      expect(updateCmd.drawing.coordinates?.anchors[0]?.time).toBe(1700000300);
      expect(updateCmd.drawing.coordinates?.anchors[0]?.price).toBe(5005);
    }

    // pointercancel mid-drag restores handleScroll/handleScale without persisting update
    applyOptionsMock.mockClear();
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerMove(canvas, { clientX: 140, clientY: 190, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerCancel(canvas, { pointerId: 3 });
      await Promise.resolve();
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);

    unmount();
    expect(detachPrimitiveMock).toHaveBeenCalledTimes(2);
  });

  it("persists explicit metadata.direction for auto FVG, places hline/order_block/long_position, discards stale draft/drag across tool & symbol switches, restores empty-pane Time sync, and resyncs 3m panes (Phase 4 Part 2)", async () => {
    /**
     * Contract:
     * 1. Placing fvg_box under "auto" preset persists metadata.direction ("bullish" when end >= start, "bearish" when end < start).
     * 2. hline, order_block, and long_position placement persist exact domain coordinates and directional >=1*tickSize clamping.
     * 3. Switching tools mid-draft (trendline -> fvg_box) clears Anchor 1 so the second tool starts fresh.
     * 4. Switching pane symbol/contract mid-draft/mid-drag (MES -> MYM) aborts stale draft/drag and restores handleScroll/handleScale.
     * 5. Empty-pane click in cursor mode triggers syncController.onTimeClick even after drag or pointercancel.
     * 6. Non-live-WS 3m pane re-fetches drawings on wsClient.onResyncRequired.
     * Defect caught: P1-001, P1-002, P1-003, P2-001, P2-002 regressions.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockImplementation(async (symbol, cmd) => ({
      symbol,
      contract_id: cmd.contract_id ?? null,
      pane_id: cmd.pane_id ?? null,
      instrument: {
        root_symbol: symbol,
        name: symbol,
        exchange: "CME",
        tick_size: symbol === "MYM" ? 1 : 0.25,
        tick_value: 1.25,
        currency: "USD",
      },
      scope_revision: cmd.expected_revision + 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["draw-1"],
      drawings:
        cmd.action === "create"
          ? [
              {
                id: "draw-1",
                revision: cmd.expected_revision + 1,
                type: cmd.drawing.type,
                symbol,
                contract_id: cmd.contract_id ?? null,
                pane_id: cmd.pane_id ?? null,
                created_by: "user",
                source_bar_refs: [],
                coordinates: cmd.drawing.coordinates,
                style: {},
                metadata: cmd.drawing.metadata ?? {},
                created_at_utc: 1700000000,
                updated_at_utc: 1700000000,
              },
            ]
          : [],
    }));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: true,
      dateRange: false,
    });
    const siblingPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(siblingPane);

    const mesPane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "3m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender } = render(
      <ChartPane
        pane={mesPane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // 3m non-live-WS pane still re-fetches drawings on wsClient.onResyncRequired (P2-001)
    expect(fetchDrawingsMock).toHaveBeenCalledTimes(1);
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "slow_consumer_disconnect",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchDrawingsMock).toHaveBeenCalledTimes(2);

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

    // 1. Place bullish auto-FVG (y=200 -> 5000, y=160 -> 5010)
    useDrawingStore.getState().setFvgPreset("auto");
    useDrawingStore.getState().setActiveTool("fvg_box");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "fvg_box",
          metadata: { direction: "bullish" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 2. Place bearish auto-FVG (y=160 -> 5010, y=200 -> 5000)
    useDrawingStore.getState().setActiveTool("fvg_box");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "fvg_box",
          metadata: { direction: "bearish" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 3. Place hline, order_block, and long_position
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "hline",
          coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
        }),
      }),
      expect.any(AbortSignal),
    );

    useDrawingStore.getState().setActiveTool("order_block");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 4 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "order_block",
          metadata: { extend_right: true, label: "OB" },
        }),
      }),
      expect.any(AbortSignal),
    );

    useDrawingStore.getState().setActiveTool("long_position");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 5 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 5 });
      await Promise.resolve();
    });
    const lastPosCmd = postDrawingCommandMock.mock.calls[postDrawingCommandMock.mock.calls.length - 1]![1];
    expect(lastPosCmd.action).toBe("create");
    if (lastPosCmd.action === "create") {
      expect(lastPosCmd.drawing.type).toBe("long_position");
      const entry = lastPosCmd.drawing.coordinates.anchors.find((a) => a.role === "entry")!;
      const target = lastPosCmd.drawing.coordinates.anchors.find((a) => a.role === "target")!;
      const stop = lastPosCmd.drawing.coordinates.anchors.find((a) => a.role === "stop")!;
      expect(target.price).toBeGreaterThanOrEqual(entry.price + 0.25);
      expect(stop.price).toBeLessThanOrEqual(entry.price - 0.25);
    }

    // 4. Empty-pane click after placement/pointercancel still fires syncController.onTimeClick (P1-003)
    await act(async () => {
      fireEvent.pointerCancel(canvas, { pointerId: 5 });
      fireEvent.pointerDown(canvas, { clientX: 450, clientY: 50, button: 0, pointerType: "mouse", pointerId: 6 });
      fireEvent.pointerUp(canvas, { clientX: 450, clientY: 50, button: 0, pointerType: "mouse", pointerId: 6 });
      clickHandlers[0]?.({ time: 1700000300 });
      await Promise.resolve();
    });
    expect(siblingPane.centerOnTime).toHaveBeenCalledWith(1700000300);

    // 5. Tool-to-tool switch mid-draft discards stale Anchor 1 (P1-001)
    const callsBeforeSwitch = postDrawingCommandMock.mock.calls.length;
    await act(async () => {
      useDrawingStore.getState().setActiveTool("trendline");
      await Promise.resolve();
    });
    act(() => {
      // Click 1 of trendline at x=100, y=220 (price=4995)
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 220, button: 0, pointerType: "mouse", pointerId: 7 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 220, button: 0, pointerType: "mouse", pointerId: 7 });
    });
    await act(async () => {
      useDrawingStore.getState().setActiveTool("fvg_box");
      await Promise.resolve();
    });
    await act(async () => {
      // Click 1 & 2 of fvg_box at (130, 180 -> 5005) and (160, 140 -> 5015)
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 140, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 140, button: 0, pointerType: "mouse", pointerId: 8 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(callsBeforeSwitch + 1);
    const switchedCmd = postDrawingCommandMock.mock.calls[postDrawingCommandMock.mock.calls.length - 1]![1];
    if (switchedCmd.action === "create") {
      expect(switchedCmd.drawing.type).toBe("fvg_box");
      expect(switchedCmd.drawing.coordinates.anchors[0]!.price).toBe(5005);
      expect(switchedCmd.drawing.coordinates.anchors[1]!.price).toBe(5015);
    }

    // 6. Symbol/contract switch mid-drag aborts drag & restores handleScroll/handleScale without leaking update (P2-002)
    const callsBeforeSymbolSwitch = postDrawingCommandMock.mock.calls.length;
    applyOptionsMock.mockClear();
    // Start dragging the newly selected fvg-box anchor at (130, 180)
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 9 });
      fireEvent.pointerMove(canvas, { clientX: 160, clientY: 160, button: 0, pointerType: "mouse", pointerId: 9 });
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });

    const mymPane: PaneConfig = { ...mesPane, root_symbol: "MYM" };
    await act(async () => {
      rerender(
        <ChartPane
          pane={mymPane}
          contractId="CON.F.US.MYM.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          syncController={syncController}
        />,
      );
      await Promise.resolve();
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    fireEvent.pointerUp(canvas, { clientX: 160, clientY: 160, button: 0, pointerType: "mouse", pointerId: 9 });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(callsBeforeSymbolSwitch);
  });

  it("supports whole-body drag, zoom re-projection, deadzone/jitter guard, mid-drag Escape/Delete cancellation, and axis scale isolation (Phase 4 Part 2)", async () => {
    /**
     * Contract:
     * 1. Whole-body drag translation shifts all anchors by domain (deltaTime, deltaPrice).
     * 2. Zooming updates projected coordinates from domain (time, price) via updateAllViews().
     * 3. 0-2px jitter on body click and 6px off-center anchor click preserve canRedo=true without mutating.
     * 4. Mid-drag Escape deselection or Delete removal cancels drag, restores handleScroll/handleScale, and blocks updateDrawing on pointerUp.
     * 5. Clicks/drags on Right Price Scale (px >= 530) and Bottom Time Scale (py >= 372) are completely ignored.
     * Defect caught: P1-001, P1-002, P1-003 regressions.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const trendlineDrawing = {
      id: "tl-body",
      revision: 1,
      type: "trendline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5000 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const hlineDrawing = {
      id: "hl-axis",
      revision: 1,
      type: "hline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 4980 }] },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 3,
      can_undo: true,
      can_redo: true,
      drawings: [trendlineDrawing, hlineDrawing],
    });
    postDrawingCommandMock.mockImplementation(async (symbol, cmd) => ({
      symbol,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: cmd.expected_revision + 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["tl-body"],
      drawings: [
        cmd.action === "update" && cmd.drawing.coordinates
          ? { ...trendlineDrawing, coordinates: cmd.drawing.coordinates }
          : trendlineDrawing,
        hlineDrawing,
      ],
    }));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    const scope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");

    // 1. 0-2px jitter on body click (midpoint x=115, y=200) & 6px off-center handle click (x=106, y=200) keep canRedo=true and zero mutations
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 115, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 117, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 117, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerDown(canvas, { clientX: 106, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 107, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 107, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();
    expect(useDrawingStore.getState().scopes[scopeKey]?.canRedo).toBe(true);

    // 2. Whole-body drag translation (hit midpoint x=115, y=200 -> drag +30px right, -20px up => +300s, +5 price)
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 115, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerMove(canvas, { clientX: 145, clientY: 180, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerUp(canvas, { clientX: 145, clientY: 180, button: 0, pointerType: "mouse", pointerId: 3 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    const bodyUpdateCmd = postDrawingCommandMock.mock.calls[0]![1];
    expect(bodyUpdateCmd.action).toBe("update");
    if (bodyUpdateCmd.action === "update") {
      expect(bodyUpdateCmd.drawing.coordinates?.anchors).toEqual([
        { role: "start", time: 1700000300, price: 5005 },
        { role: "end", time: 1700000600, price: 5005 },
      ]);
    }

    // 3. Zoom coordinate scale re-projection from domain (time, price)
    const attachedPrimitive = attachPrimitiveMock.mock.calls[0]![0] as {
      updateAllViews: () => void;
      getRenderSnapshot: () => { projectedDrawings: Array<{ drawing: { id: string }; anchors: Array<{ x: number; y: number }> }> };
    };
    const beforeZoom = attachedPrimitive
      .getRenderSnapshot()
      .projectedDrawings.find((d) => d.drawing.id === "hl-axis")!.anchors[0]!;
    expect(beforeZoom.y).toBe(280);

    priceToCoordinateMock.mockImplementation((price) => (5050 - price) * 8);
    attachedPrimitive.updateAllViews();
    const afterZoom = attachedPrimitive
      .getRenderSnapshot()
      .projectedDrawings.find((d) => d.drawing.id === "hl-axis")!.anchors[0]!;
    expect(afterZoom.y).toBe(560);
    priceToCoordinateMock.mockImplementation((price) => (5050 - price) * 4);
    attachedPrimitive.updateAllViews();

    // 4. Mid-drag Escape deselection & Delete removal cancel drag synchronously and block updateDrawing
    applyOptionsMock.mockClear();
    // Start dragging hline at (200, 280) -> moves > 5px
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 200, clientY: 280, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerMove(canvas, { clientX: 200, clientY: 240, button: 0, pointerType: "mouse", pointerId: 4 });
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    // Deselect (Escape) mid-drag -> synchronously restores handleScroll/handleScale and reverts
    act(() => {
      useDrawingStore.getState().setSelectedDrawing(scope, null);
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 200, clientY: 240, button: 0, pointerType: "mouse", pointerId: 4 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);

    // Now test deletion mid-drag via WS drawings_update
    applyOptionsMock.mockClear();
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 200, clientY: 280, button: 0, pointerType: "mouse", pointerId: 5 });
      fireEvent.pointerMove(canvas, { clientX: 200, clientY: 240, button: 0, pointerType: "mouse", pointerId: 5 });
      useDrawingStore.getState().applyWsDrawingsUpdate({
        type: "drawings_update",
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        scope_revision: 10,
        command_type: "delete",
        can_undo: true,
        can_redo: false,
        drawings: [trendlineDrawing],
      });
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 200, clientY: 240, button: 0, pointerType: "mouse", pointerId: 5 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);

    // 5. Right Price Scale (px=565 >= 530) & Bottom Time Scale (py=385 >= 372) isolation in hline & cursor modes (P1-003)
    applyOptionsMock.mockClear();
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 565, clientY: 280, button: 0, pointerType: "mouse", pointerId: 6 });
      fireEvent.pointerUp(canvas, { clientX: 565, clientY: 280, button: 0, pointerType: "mouse", pointerId: 6 });
      fireEvent.pointerDown(canvas, { clientX: 200, clientY: 385, button: 0, pointerType: "mouse", pointerId: 7 });
      fireEvent.pointerUp(canvas, { clientX: 200, clientY: 385, button: 0, pointerType: "mouse", pointerId: 7 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);

    // Cursor mode click on Right Price Scale at exact hline Y=280 must NOT hit/drag hline or disable handleScale
    useDrawingStore.getState().setActiveTool("cursor");
    useDrawingStore.getState().applyWsDrawingsUpdate({
      type: "drawings_update",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      scope_revision: 11,
      command_type: "create",
      can_undo: true,
      can_redo: false,
      drawings: [hlineDrawing],
    });
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 565, clientY: 280, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerMove(canvas, { clientX: 565, clientY: 140, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerUp(canvas, { clientX: 565, clientY: 140, button: 0, pointerType: "mouse", pointerId: 8 });
      await Promise.resolve();
    });
    expect(applyOptionsMock).not.toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    expect(useDrawingStore.getState().selectedByScope[scopeKey]).toBeNull();
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
  });

  it("cancels active drag synchronously and blocks updateDrawing when WS drawings_update bumps the dragged drawing revision mid-drag (P1-C01, P2-001)", async () => {
    /**
     * Contract: When a concurrent WS drawings_update edits another anchor on the same drawing
     * (bumping revision 1 -> 2, e.g. end.price 5010 -> 5020) while an anchor drag is in progress
     * (>= 5px before pointerUp), ChartPane immediately restores handleScroll/handleScale, reverts
     * the drag preview, sends zero updateDrawing calls on pointerUp, and preserves end.price === 5020.
     * Defect caught: Stale drag commit clobbering concurrent agent/tab edit to another anchor.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const initialTrendline = {
      id: "tl-concurrent",
      revision: 1,
      type: "trendline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const wsUpdatedTrendline = {
      ...initialTrendline,
      revision: 2,
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5020 },
        ],
      },
    };

    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [initialTrendline],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    applyOptionsMock.mockClear();
    // Drag start handle at (100, 200) -> move >= 5px to (100, 180)
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 100, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });

    // Concurrent WS update bumps revision 1 -> 2 and moves end.price to 5020
    act(() => {
      useDrawingStore.getState().applyWsDrawingsUpdate({
        type: "drawings_update",
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        scope_revision: 2,
        command_type: "update",
        can_undo: true,
        can_redo: false,
        drawings: [wsUpdatedTrendline],
      });
    });

    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });

    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });

    expect(postDrawingCommandMock).not.toHaveBeenCalled();
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");
    const saved = useDrawingStore.getState().scopes[scopeKey]?.drawings[0];
    expect(saved?.coordinates.anchors.find((a) => a.role === "end")?.price).toBe(5020);
  });

  it("keeps open 2-point draft active across axis clicks/drags and omits extend_right on fvg_box drafts when obExtendRight is true (P1-001, P1-002)", async () => {
    /**
     * Contract:
     * 1. After click #1 opens a 2-point fvg_box draft inside the plot, clicking/dragging on the
     *    Right Price Scale or Bottom Time Scale must NOT finalize the draft onto a clamped edge;
     *    the draft remains open and only finalizes when click #2 lands inside the plot.
     * 2. With obExtendRight=true, the fvg_box draft and persisted payload omit metadata.extend_right.
     * Defect caught: Axis pointerup prematurely finalizing open 2-point drafts or obExtendRight leaking onto fvg_box.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["fvg-new"],
      drawings: [],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    const attachedPrimitive = attachPrimitiveMock.mock.calls[0]![0] as {
      getRenderSnapshot: () => {
        projectedDraft: { drawing: { type: string; metadata: Record<string, unknown> }; anchors: Array<{ x: number; price: number }> } | null;
      };
    };

    useDrawingStore.getState().setObExtendRight(true);
    useDrawingStore.getState().setActiveTool("fvg_box");

    // Click #1 inside plot (< 5px pointerup) opens fvg_box draft without extendRight
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
    });
    expect(attachedPrimitive.getRenderSnapshot().projectedDraft?.drawing.type).toBe("fvg_box");
    expect(attachedPrimitive.getRenderSnapshot().projectedDraft?.drawing.metadata.extend_right).toBeUndefined();

    // Pointer gestures on Right Price Scale (565, 200) and Bottom Time Scale (200, 385) must NOT finalize draft
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 565, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 580, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 580, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerDown(canvas, { clientX: 200, clientY: 385, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerMove(canvas, { clientX: 240, clientY: 390, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerUp(canvas, { clientX: 240, clientY: 390, button: 0, pointerType: "mouse", pointerId: 3 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();

    // Draft is still open and previews on subsequent in-plot pointermove
    act(() => {
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4 });
    });
    expect(attachedPrimitive.getRenderSnapshot().projectedDraft?.anchors[1]).toMatchObject({
      x: 130,
      price: 5010,
    });

    // Click #2 inside plot finalizes fvg_box cleanly without extend_right
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    const createdCmd = postDrawingCommandMock.mock.calls[0]![1];
    if (createdCmd.action === "create") {
      expect(createdCmd.drawing.type).toBe("fvg_box");
      expect(createdCmd.drawing.metadata?.extend_right).toBeUndefined();
      expect(createdCmd.drawing.metadata?.direction).toBe("bullish");
    }
  });

  it("isolates active drag and drag-to-place draft gestures by pointerId against secondary pointers (P1-C01)", async () => {
    /**
     * Contract:
     * 1. While pointerId=1 is dragging an hline (>= 5px), secondary pointerId=2 pointerDown/Move/Up
     *    on the Right Price Scale or plot must NOT commit, cancel, or restore chart handleScroll/handleScale;
     *    pointerUp(pointerId=1) restores interaction and commits pointer 1's dragged price.
     * 2. While pointerId=1 is mid-drag-to-place on an fvg_box draft, secondary pointerId=2
     *    pointerDown/Move/Up must NOT prematurely finalize or cancel the draft until pointerId=1 releases.
     * Defect caught: Secondary/stray pointer events clobbering captured drag/draft state or unlocking scroll/scale.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const hlineDrawing = {
      id: "hl-pointer-iso",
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

    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [hlineDrawing],
    });
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 2,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["hl-pointer-iso"],
      drawings: [
        {
          ...hlineDrawing,
          revision: 2,
          coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
        },
      ],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    const attachedPrimitive = attachPrimitiveMock.mock.calls[0]![0] as {
      getRenderSnapshot: () => {
        projectedDraft: { drawing: { type: string }; anchors: Array<{ x: number; price: number }> } | null;
      };
    };

    // 1. Active hline drag with pointerId=1 (5000 -> y=200 moved to y=180 => price=5005)
    applyOptionsMock.mockClear();
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 160, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });

    // Secondary pointerId=2 events (on Right Price Scale and inside plot) must be completely ignored
    applyOptionsMock.mockClear();
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 565, clientY: 200, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 250, clientY: 120, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 250, clientY: 120, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerCancel(canvas, { pointerType: "touch", pointerId: 2 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();
    expect(applyOptionsMock).not.toHaveBeenCalledWith({ handleScroll: true, handleScale: true });

    // Matching pointerId=1 pointerUp restores scroll/scale and commits pointer 1's coordinates (price=5005)
    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "update",
      drawing_id: "hl-pointer-iso",
      drawing: {
        coordinates: {
          anchors: [{ role: "level", price: 5005 }],
        },
      },
    });

    // 2. Active drag-to-place fvg_box draft with pointerId=1 ignores secondary pointerId=2
    postDrawingCommandMock.mockClear();
    postDrawingCommandMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 3,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["fvg-pointer-iso"],
      drawings: [],
    });
    useDrawingStore.getState().setActiveTool("fvg_box");
    applyOptionsMock.mockClear();
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
    });
    expect(attachedPrimitive.getRenderSnapshot().projectedDraft?.anchors[1]).toMatchObject({
      x: 130,
      price: 5010,
    });

    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 220, clientY: 100, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 260, clientY: 90, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 260, clientY: 90, button: 0, pointerType: "touch", pointerId: 2 });
      fireEvent.pointerCancel(canvas, { pointerType: "touch", pointerId: 2 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();
    expect(applyOptionsMock).not.toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    // Secondary pointerMove did NOT overwrite draft's second anchor
    expect(attachedPrimitive.getRenderSnapshot().projectedDraft?.anchors[1]).toMatchObject({
      x: 130,
      price: 5010,
    });

    // Releasing matching pointerId=1 finalizes the drag-to-place fvg_box at (130, 160) -> price=5010
    await act(async () => {
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });
    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "fvg_box",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000300, price: 5010 },
          ],
        },
      },
    });
  });

  it("keeps suppressTimeClickRef armed across mid-gesture WS revision and Escape cancellations, then syncs on fresh empty click (P1-002)", async () => {
    /**
     * Contract: When pointerdown hits a drawing (< 5px deadzone) and a concurrent WS revision bump
     * or Escape cancellation clears dragRef/selection before pointerup + Lightweight Charts click,
     * the trailing click must NOT trigger Time-sync centerOnTime; a subsequent empty-plot click DOES sync.
     * Defect caught: Mid-gesture cancellation resetting suppressTimeClickRef prematurely and causing unintended Time sync jump.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const hlineDrawing = {
      id: "hl-time-suppress",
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

    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [hlineDrawing],
    });

    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: true,
      dateRange: false,
    });
    const peerCenterOnTime = vi.fn();
    syncController.registerPane({
      paneId: "pane-peer",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: peerCenterOnTime,
    });
    const onTimeClickSpy = vi.spyOn(syncController, "onTimeClick");

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // Case A: pointerdown hits hline (y=200), < 5px move, WS bumps revision 1 -> 2 mid-gesture
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 161, clientY: 201, button: 0, pointerType: "mouse", pointerId: 1 });
      useDrawingStore.getState().applyWsDrawingsUpdate({
        type: "drawings_update",
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        scope_revision: 2,
        command_type: "update",
        can_undo: true,
        can_redo: false,
        drawings: [{ ...hlineDrawing, revision: 2 }],
      });
      fireEvent.pointerUp(canvas, { clientX: 161, clientY: 201, button: 0, pointerType: "mouse", pointerId: 1 });
      for (const handler of clickHandlers) {
        handler({ time: 1700000000 });
      }
    });
    expect(onTimeClickSpy).not.toHaveBeenCalled();
    expect(peerCenterOnTime).not.toHaveBeenCalled();

    // Case B: pointerdown hits hline again, simulated Escape clears selection mid-gesture (< 5px) before pointerup + click
    const scopeTarget = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      useDrawingStore.getState().setSelectedDrawing(scopeTarget, null);
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      for (const handler of clickHandlers) {
        handler({ time: 1700000000 });
      }
    });
    expect(onTimeClickSpy).not.toHaveBeenCalled();
    expect(peerCenterOnTime).not.toHaveBeenCalled();

    // Fresh empty-plot click (y=60 misses hline at y=200) resets suppressTimeClickRef and triggers Time sync
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 60, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 60, button: 0, pointerType: "mouse", pointerId: 3 });
      for (const handler of clickHandlers) {
        handler({ time: 1700000000 });
      }
    });
    expect(onTimeClickSpy).toHaveBeenCalledTimes(1);
    expect(onTimeClickSpy).toHaveBeenCalledWith("pane-1", 1700000000);
    expect(peerCenterOnTime).toHaveBeenCalledTimes(1);
    expect(peerCenterOnTime).toHaveBeenCalledWith(1700000000);
  });

  it("re-syncs drawing scope when /ws/market transitions to connected even on historical-only 3m panes (P2-INIT-001)", async () => {
    /**
     * Contract: Historical-only panes (e.g. 3m, !canSubscribeWs) do not receive subscribed ACKs,
     * so ChartPane subscribes to wsClient.onConnectionState and re-runs loadScope() when WS enters
     * 'connected', closing any pre-handshake drawings_update race.
     * Defect caught: Stale drawings on 3m panes when another client/agent mutates before WS handshake completes.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue({
      ...makeBarsResponse("CON.F.US.MES.H26", bars),
      timeframe: "3m",
    });
    fetchDrawingsMock
      .mockResolvedValueOnce({
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-3m",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 1,
        can_undo: false,
        can_redo: false,
        drawings: [],
      })
      .mockResolvedValueOnce({
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-3m",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 2,
        can_undo: true,
        can_redo: false,
        drawings: [
          {
            id: "hl-missed-handshake",
            revision: 1,
            type: "hline",
            symbol: "MES",
            contract_id: "CON.F.US.MES.H26",
            pane_id: "pane-3m",
            created_by: "agent",
            source_bar_refs: [],
            coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5002 }] },
            style: {},
            metadata: {},
            created_at_utc: 1700000000,
            updated_at_utc: 1700000000,
          },
        ],
      });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-3m",
      root_symbol: "MES",
      timeframe: "3m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-3m");
    expect(fetchDrawingsMock).toHaveBeenCalledTimes(1);
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(1);

    await act(async () => {
      fakeWs.emitConnectionState("connected");
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fetchDrawingsMock).toHaveBeenCalledTimes(2);
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(2);
    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings.map((d) => d.id)).toEqual([
      "hl-missed-handshake",
    ]);
  });

  it("isolates live WS bar_update past replayCursorTime and renders full bars on exitReplay (F06, F08)", async () => {
    /**
     * Contract: While Replay Mode is active on ChartPane, live WS bar_update events past
     * replayCursorTime merge into fullBars without leaking onto visible candleSeries, and
     * immediately render once exitReplay() runs. Backtest markers and indicator LineSeries
     * are likewise causally filtered by replayCursorTime.
     * Defect caught: Live WS bars leaking past replay cursor or losing live bars on exitReplay.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5002),
      makeBar(1700000600, 5004),
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    useBacktestStore.setState({
      activeJob: {
        job_id: "bt-1",
        status: "COMPLETED",
        contract_id: "CON.F.US.MES.H26",
        root_symbol: "MES",
        timeframe: "5m",
        resample_from: null,
        live_mode: false,
        start_time: 1700000000,
        end_time: 1700000600,
        strategy_id: "ict_fvg_sweep",
        params: {},
        max_bars: 50000,
        created_at_utc: 1700000600,
        started_at_utc: 1700000600,
        finished_at_utc: 1700000601,
        error: null,
        result_bytes: 512,
        summary: null,
        result: {
          strategy_id: "ict_fvg_sweep",
          strategy_version: "1.0.0",
          contract_id: "CON.F.US.MES.H26",
          root_symbol: "MES",
          timeframe: "5m",
          live_mode: false,
          params: {},
          instrument: {
            root_symbol: "MES",
            name: "Micro E-mini S&P 500",
            exchange: "CME",
            tick_size: 0.25,
            tick_value: 1.25,
            currency: "USD",
          },
          bar_count: 3,
          start_time: 1700000000,
          end_time: 1700000600,
          excluded_provisional_count: 0,
          trades: [],
          markers: [
            { time: 1700000000, position: "belowBar", color: "#22c55e", shape: "arrowUp", text: "M1" },
            { time: 1700000600, position: "aboveBar", color: "#ef4444", shape: "arrowDown", text: "M2" },
          ],
          trade_lines: [
            {
              trade_id: "T_PAST",
              direction: "LONG",
              entry_time: 1700000000,
              entry_price: 5000,
              exit_time: 1700000000,
              exit_price: 5001,
              pnl_dollars: 5,
              pnl_ticks: 4,
              color: "#22c55e",
              ambiguous_fill: false,
            },
            {
              trade_id: "T_FUTURE",
              direction: "SHORT",
              entry_time: 1700000300,
              entry_price: 5002,
              exit_time: 1700000600,
              exit_price: 5004,
              pnl_dollars: -10,
              pnl_ticks: -8,
              color: "#ef4444",
              ambiguous_fill: false,
            },
          ],
          zones: [
            {
              kind: "fvg",
              direction: "bullish",
              start_time: 1700000000,
              end_time: 1700000000,
              detected_at_time: 1700000000,
              top: 5002,
              bottom: 4999,
              midpoint: 5000.5,
              label: "Past FVG",
            },
            {
              kind: "order_block",
              direction: "bearish",
              start_time: 1700000300,
              end_time: 1700000600,
              detected_at_time: 1700000600,
              top: 5006,
              bottom: 5003,
              midpoint: null,
              label: "Future OB",
            },
          ],
          indicators: [
            {
              id: "ema_20",
              name: "EMA (20)",
              color: "#f59e0b",
              overlay: true,
              points: [
                { time: 1700000000, value: 5000 },
                { time: 1700000600, value: 5003 },
              ],
            },
          ],
          summary: {
            net_profit_dollars: 0,
            gross_profit_dollars: 0,
            gross_loss_dollars: 0,
            win_rate_pct: 0,
            profit_factor: null,
            max_drawdown_dollars: 0,
            total_trades: 0,
            winning_trades: 0,
            losing_trades: 0,
            breakeven_trades: 0,
            ambiguous_fill_count: 0,
            equity_curve: [],
          },
        },
      },
    });

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(setMarkersMock.mock.calls.at(-1)?.[0]).toHaveLength(2);
    expect(lineSetData.mock.calls.at(-1)?.[0]).toHaveLength(2);
    const btPrimitive = attachPrimitiveMock.mock.calls[1]![0] as {
      getRenderSnapshot: () => {
        projectedZones: Array<{ zone: { label: string } }>;
        projectedTradeLines: Array<{ line: { trade_id: string } }>;
      };
    };
    expect(btPrimitive.getRenderSnapshot().projectedZones.map((z) => z.zone.label)).toEqual([
      "Past FVG",
      "Future OB",
    ]);
    expect(btPrimitive.getRenderSnapshot().projectedTradeLines.map((l) => l.line.trade_id)).toEqual([
      "T_PAST",
      "T_FUTURE",
    ]);

    // Arm click-to-start replay and click bar at 1700000000
    act(() => {
      useReplayStore.getState().armPickStart();
      clickHandlers[0]?.({ time: 1700000000 });
    });

    expect(useReplayStore.getState().session?.cursorIndex).toBe(0);
    const replayVisible = candleSetData.mock.calls.at(-1)?.[0] as Array<{ time: number }>;
    expect(replayVisible.map((b) => b.time)).toEqual([1700000000]);
    expect(setMarkersMock.mock.calls.at(-1)?.[0]).toHaveLength(1);
    expect(lineSetData.mock.calls.at(-1)?.[0]).toHaveLength(1);
    expect(btPrimitive.getRenderSnapshot().projectedZones.map((z) => z.zone.label)).toEqual([
      "Past FVG",
    ]);
    expect(btPrimitive.getRenderSnapshot().projectedTradeLines.map((l) => l.line.trade_id)).toEqual([
      "T_PAST",
    ]);

    // Live WS bar at === cursorTime AND past cursorTime must NOT call candleUpdate
    candleUpdate.mockClear();
    act(() => {
      fakeWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "5m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(1700000000, 5009, false),
      });
      fakeWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "5m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(1700000900, 5010),
      });
    });
    expect(candleUpdate).not.toHaveBeenCalled();

    // Exiting replay immediately restores full bars including the WS bar
    act(() => {
      useReplayStore.getState().exitReplay();
    });
    const restored = candleSetData.mock.calls.at(-1)?.[0] as Array<{ time: number }>;
    expect(restored.map((b) => b.time)).toEqual([
      1700000000, 1700000300, 1700000600, 1700000900,
    ]);
  });

  it("stops playback setInterval and exits replay cleanly when switching timeframe on active replay pane (P2-004)", async () => {
    /**
     * Contract: Switching symbol or timeframe on a pane with active Replay playback stops the
     * playback interval and clears the replay session so timers never run on stale bars.
     * Defect caught: Orphaned replay playback timer continuing after pane symbol/timeframe switch.
     */
    vi.useFakeTimers();
    try {
      const bars = [
        makeBar(1700000000, 5000),
        makeBar(1700000300, 5002),
        makeBar(1700000600, 5004),
        makeBar(1700000900, 5006),
      ];
      fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));

      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const pane5m: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
      };

      const { rerender } = render(
        <ChartPane
          pane={pane5m}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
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
          0,
        );
        useReplayStore.getState().play();
      });
      expect(useReplayStore.getState().isPlaying).toBe(true);
      expect(useReplayStore.getState().session?.cursorIndex).toBe(0);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000);
      });
      expect(useReplayStore.getState().session?.cursorIndex).toBe(1);

      // Switch timeframe 5m -> 15m on same pane_id
      const pane15m: PaneConfig = { ...pane5m, timeframe: "15m" };
      rerender(
        <ChartPane
          pane={pane15m}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(useReplayStore.getState().isPlaying).toBe(false);
      expect(useReplayStore.getState().session).toBeNull();
      expect(useReplayStore.getState().target).toBeNull();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
      });
      expect(useReplayStore.getState().isPlaying).toBe(false);
      expect(useReplayStore.getState().session).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps frozen replay bars and OHLC legend during fetchBars snapshot resync and restores mutated bars after exitReplay (P1-001, P2-001)", async () => {
    /**
     * Contract: When Replay Mode is started on a provisional bar (close=5001, is_closed=false)
     * and a subsequent fetchBars resync (triggered by WS subscribed/resync_required) returns a
     * mutated close=4995 + newer bar, ChartPane continues rendering frozen replaySession.bars
     * (close=5001) on candleSeries and legend until exitReplay(), after which fullBarsRef
     * (close=4995 + newer bar) renders immediately.
     * Defect caught: fetchBars.then() overwriting visible candleSeries/legend with mutable mergedBars during replay.
     */
    const initialBars: OhlcvBar[] = [
      { time: 1700000000, open: 5000, high: 5002, low: 4999, close: 5000, volume: 10, is_closed: true },
      { time: 1700000300, open: 5000, high: 5002, low: 4999.5, close: 5001, volume: 12, is_closed: false },
    ];
    const resyncedBars: OhlcvBar[] = [
      initialBars[0]!,
      { time: 1700000300, open: 5000, high: 5002, low: 4994, close: 4995, volume: 22, is_closed: true },
      { time: 1700000600, open: 4995, high: 4998, low: 4994.5, close: 4997, volume: 18, is_closed: false },
    ];
    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", initialBars))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncedBars));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { container } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Start replay at bar index 1 (the provisional bar close=5001)
    act(() => {
      useReplayStore.getState().startReplayAtBar(
        {
          paneId: "pane-1",
          contractId: "CON.F.US.MES.H26",
          rootSymbol: "MES",
          timeframe: "5m",
          liveMode: false,
        },
        initialBars,
        1,
      );
    });

    const legendEl = container.querySelector(".chart-pane__legend");
    expect(legendEl?.textContent).toContain("C 5001.00");

    // Trigger fetchBars resync via WS subscribed + resync_required
    fitContentMock.mockClear();
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fetchBarsMock).toHaveBeenCalledTimes(2);
    expect(fitContentMock).not.toHaveBeenCalled();

    const duringReplayCandles = candleSetData.mock.calls.at(-1)?.[0] as Array<{
      time: number;
      close: number;
    }>;
    expect(duringReplayCandles).toHaveLength(2);
    expect(duringReplayCandles[1]?.close).toBe(5001);
    expect(legendEl?.textContent).toContain("C 5001.00");
    expect(legendEl?.textContent).not.toContain("C 4995.00");

    // Exiting replay must restore the resynced bars (close=4995 + newer bar close=4997)
    act(() => {
      useReplayStore.getState().exitReplay();
    });
    const afterExitCandles = candleSetData.mock.calls.at(-1)?.[0] as Array<{
      time: number;
      close: number;
    }>;
    expect(afterExitCandles.map((b) => ({ time: b.time, close: b.close }))).toEqual([
      { time: 1700000000, close: 5000 },
      { time: 1700000300, close: 4995 },
      { time: 1700000600, close: 4997 },
    ]);
    expect(legendEl?.textContent).toContain("C 4997.00");
  });

  it("keeps handleScroll/handleScale disabled across click-1 pointerUp during 2-click trendline placement with Magnet OFF", async () => {
    /**
     * Contract: During 2-click trendline placement (click-1 < 5px drag, pointerUp, pointerMove, click-2),
     * chart scroll/scale remain disabled after click-1 pointerUp while the draft is still open and are
     * restored only when click-2 finalizes the trendline.
     * Defect caught: Premature restoreChartInteraction on click-1 pointerUp allowing chart pan/scroll mid-draw.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["tl-two-click"],
      drawings: [],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("trendline");
    applyOptionsMock.mockClear();

    // Click #1 (press + release < 5px) opens trendline draft and keeps scroll/scale disabled
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 115, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 115, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
    });

    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    expect(applyOptionsMock).not.toHaveBeenCalledWith({ handleScroll: true, handleScale: true });

    // Move pointer to second point and click #2 to finalize -> restores scroll/scale
    await act(async () => {
      fireEvent.pointerMove(canvas, { clientX: 145, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerDown(canvas, { clientX: 145, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 145, clientY: 160, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });

    expect(applyOptionsMock).toHaveBeenCalledWith({ handleScroll: true, handleScale: true });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    const createCmd = postDrawingCommandMock.mock.calls[0]![1];
    expect(createCmd.action).toBe("create");
    if (createCmd.action === "create") {
      expect(createCmd.drawing.type).toBe("trendline");
      expect(createCmd.drawing.coordinates.anchors).toEqual([
        { role: "start", time: 1700000150, price: 5000 },
        { role: "end", time: 1700000450, price: 5010 },
      ]);
    }
  });

  it("shows TradingView-style floating toolbar & context popup menu on selected drawings and blocks dragging locked drawings", async () => {
    /**
     * Contract: Clicking a drawing shows the floating DrawingObjectToolbar; right-clicking opens
     * DrawingContextMenu; locked drawings can be selected to edit/unlock but cannot be dragged;
     * style changes, Clone, Hide, and Remove dispatch the expected CommandService mutations.
     * Defect caught: Missing floating toolbar/context menu wiring or locked drawings still draggable.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const trendlineDrawing = {
      id: "tl-tv-1",
      revision: 1,
      type: "trendline" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [trendlineDrawing],
    });
    postDrawingCommandMock.mockImplementation(async (symbol, cmd) => ({
      symbol,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 2,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["tl-tv-1"],
      drawings: cmd.action === "delete" ? [] : [trendlineDrawing],
    }));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // Click trendline midpoint (115, 180) -> selects drawing and mounts Floating Object Toolbar
    act(() => {
      fireEvent.pointerDown(canvas, { clientX: 115, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 115, clientY: 180, button: 0, pointerType: "mouse", pointerId: 1 });
    });

    expect(screen.getByRole("toolbar", { name: "Selected drawing toolbar" })).toBeTruthy();

    // Update line color via floating toolbar
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Line color" }));
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Line color #22c55e" }));
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "update",
      drawing_id: "tl-tv-1",
      drawing: { style: { color: "#22c55e" } },
    });

    // Right-click trendline -> opens TradingView-style context menu popup
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 115, clientY: 180 });
    });
    expect(screen.getByRole("menu", { name: "Drawing actions menu" })).toBeTruthy();

    // Clone via context menu
    await act(async () => {
      fireEvent.click(screen.getByRole("menuitem", { name: /Clone/ }));
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "create",
      drawing: { type: "trendline" },
    });

    // Mark drawing as locked via WS update -> dragging it must NOT disable scroll/scale or issue update
    act(() => {
      useDrawingStore.getState().applyWsDrawingsUpdate({
        type: "drawings_update",
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        scope_revision: 3,
        command_type: "update",
        can_undo: true,
        can_redo: false,
        drawings: [{ ...trendlineDrawing, revision: 3, metadata: { locked: true } }],
      });
    });
    applyOptionsMock.mockClear();
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 115, clientY: 180, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 150, clientY: 140, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 150, clientY: 140, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });
    expect(applyOptionsMock).not.toHaveBeenCalledWith({ handleScroll: false, handleScale: false });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
  });

  it("constrains trendlines to 0°/45°/90° when holding Shift and temporarily inverts Magnet Mode when holding Ctrl", async () => {
    /**
     * Contract: Holding Shift during trendline placement constrains end anchors to 0° (exact start.price),
     * ±90° (exact start.time), or ±45°; holding Ctrl temporarily activates Magnet OHLC snap when
     * magnetEnabled=false and disables Magnet snap when magnetEnabled=true.
     * Defect caught: Shift angle lock ignored on trendlines or Ctrl failing to invert Magnet Mode.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["tl-mod"],
      drawings: [],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // 1. Shift + Drag near horizontal (100, 200 -> 160, 205): locks end.price === start.price (5000)
    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("trendline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 160, clientY: 205, button: 0, pointerType: "mouse", pointerId: 1, shiftKey: true });
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 205, button: 0, pointerType: "mouse", pointerId: 1, shiftKey: true });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "trendline",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000600, price: 5000 },
          ],
        },
      },
    });

    // 2. Shift + Drag near vertical (100, 200 -> 106, 120): locks end.time === start.time (1700000000)
    useDrawingStore.getState().setActiveTool("trendline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerMove(canvas, { clientX: 106, clientY: 120, button: 0, pointerType: "mouse", pointerId: 2, shiftKey: true });
      fireEvent.pointerUp(canvas, { clientX: 106, clientY: 120, button: 0, pointerType: "mouse", pointerId: 2, shiftKey: true });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "trendline",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000000, price: 5020 },
          ],
        },
      },
    });

    // 3. Shift + Drag near -45° (100, 200 -> 140, 162 => snapped diagonal dx=39, dy=-39)
    useDrawingStore.getState().setActiveTool("trendline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerMove(canvas, { clientX: 140, clientY: 162, button: 0, pointerType: "mouse", pointerId: 3, shiftKey: true });
      fireEvent.pointerUp(canvas, { clientX: 140, clientY: 162, button: 0, pointerType: "mouse", pointerId: 3, shiftKey: true });
      await Promise.resolve();
    });
    const diagCall = postDrawingCommandMock.mock.calls[2]![1];
    expect(diagCall.action).toBe("create");
    if (diagCall.action === "create") {
      const [s, e] = diagCall.drawing.coordinates.anchors;
      expect(e!.time).toBeGreaterThan(s!.time);
      expect(e!.price).toBeGreaterThan(s!.price);
    }

    // 4. Ctrl with Magnet OFF temporarily activates OHLC snap (104, 160 -> bar 1700000000 high=5012)
    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 104, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4, ctrlKey: true });
      fireEvent.pointerUp(canvas, { clientX: 104, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4, ctrlKey: true });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[3]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "hline",
        coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5012 }] },
      },
    });

    // 5. Ctrl with Magnet ON temporarily disables OHLC snap (104, 160 -> raw interpolated time=1700000040, price=5010)
    useDrawingStore.getState().setMagnetEnabled(true);
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 104, clientY: 160, button: 0, pointerType: "mouse", pointerId: 5, ctrlKey: true });
      fireEvent.pointerUp(canvas, { clientX: 104, clientY: 160, button: 0, pointerType: "mouse", pointerId: 5, ctrlKey: true });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[4]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "hline",
        coordinates: { anchors: [{ role: "level", time: 1700000040, price: 5010 }] },
      },
    });
  });

  it("opens DrawingSettingsDialog on double-click and places Rectangle drawings cleanly", async () => {
    /**
     * Contract: Double-clicking a drawing in cursor mode selects it and opens DrawingSettingsDialog;
     * selecting the rectangle tool and dragging creates a rectangle drawing via CommandService.
     * Defect caught: Double-click failing to open Settings or rectangle placement broken.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    const existingRect = {
      id: "rect-existing-1",
      revision: 1,
      type: "rectangle" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [existingRect],
    });
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 2,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["rect-new-1"],
      drawings: [existingRect],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // Double-click inside existing rectangle (115, 180) -> opens TradingView Settings Dialog
    act(() => {
      fireEvent.dblClick(canvas, { clientX: 115, clientY: 180 });
    });
    expect(screen.getByRole("dialog", { name: "Drawing settings" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "Style" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "Text" })).toBeTruthy();

    // Place a new Rectangle via drag
    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("rectangle");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "rectangle",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000300, price: 5010 },
          ],
        },
      },
    });
  });

  it("opens ChartContextMenu on empty chart right-click, resets view, hides marks, and applies 4-tab ChartSettings", async () => {
    /**
     * Contract: Right-clicking empty chart canvas in cursor mode opens ChartContextMenu (not DrawingContextMenu),
     * Reset chart view fits content, Hide marks on bars clears series markers, and ChartSettingsDialog applies
     * Canvas watermark/colors + Symbol/Status line options cleanly.
     * Defect caught: Empty right-click being ignored or ChartSettings failing to update Lightweight Charts options.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    fitContentMock.mockClear();

    // Right-click empty chart area (400, 180 -> coordinateToPrice(180) = 5005.00)
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 400, clientY: 180 });
    });

    expect(screen.getByRole("menu", { name: "Chart actions menu" })).toBeTruthy();
    expect(screen.getByRole("menuitem", { name: /Copy price 5005\.00/ })).toBeTruthy();

    // Reset chart view
    act(() => {
      fireEvent.click(screen.getByRole("menuitem", { name: /Reset chart view/ }));
    });
    expect(fitContentMock).toHaveBeenCalledTimes(1);

    // Re-open context menu -> Hide marks on bars
    setMarkersMock.mockClear();
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 400, clientY: 180 });
    });
    act(() => {
      fireEvent.click(screen.getByRole("menuitemcheckbox", { name: "Hide marks on bars" }));
    });
    expect(useChartSettingsStore.getState().hideBarMarks).toBe(true);
    expect(setMarkersMock).toHaveBeenLastCalledWith([]);

    // Re-open context menu -> Settings...
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 400, clientY: 180 });
    });
    act(() => {
      fireEvent.click(screen.getByRole("menuitem", { name: "Settings..." }));
    });

    expect(screen.getByRole("dialog", { name: "Chart settings" })).toBeTruthy();

    // Switch to Canvas tab -> toggle Watermark -> click Ok
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Canvas" }));
    });
    act(() => {
      fireEvent.click(screen.getByLabelText("Watermark"));
    });
    applyOptionsMock.mockClear();
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    });

    expect(document.querySelector(".chart-pane__watermark")?.textContent).toContain("MES · 5m");
    expect(applyOptionsMock).toHaveBeenCalled();

    // Bottom-right Auto Fit (A) toggle calls priceScale("right").applyOptions({ autoScale })
    const autoFitBtn = screen.getByRole("button", { name: "Auto (fits data to screen)" });
    expect(autoFitBtn.getAttribute("aria-pressed")).toBe("true");
    chartPriceScaleApplyOptionsMock.mockClear();
    act(() => {
      fireEvent.click(autoFitBtn);
    });
    expect(autoFitBtn.getAttribute("aria-pressed")).toBe("false");
    expect(chartPriceScaleApplyOptionsMock).toHaveBeenCalledWith({ autoScale: false });

    // Vertical line (vline) single-click placement
    useDrawingStore.getState().setActiveTool("vline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "vline",
        coordinates: {
          anchors: [{ role: "level", time: 1700000000, price: 5000 }],
        },
      },
    });
  });

  it("renders default interval bar (5m, 15m, 45m, 135m, 405m, D), adds custom 7h interval, and places multi-point Path drawing", async () => {
    /**
     * Contract: Pane header displays default interval buttons (5m, 15m, 45m, 135m, 405m, D),
     * allows adding custom intervals (e.g. 7h) via popover, and Path tool creates 3-anchor drawings
     * across multiple clicks + double-click finalization.
     * Defect caught: Missing default intervals, broken custom interval parser/store, or Path tool
     * terminating after 2 points.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });

    const onTimeframeChange = vi.fn();
    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        onTimeframeChange={onTimeframeChange}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const intervalGroup = screen.getByRole("group", { name: "pane-1 timeframe" });
    for (const label of ["5m", "15m", "45m", "135m", "405m", "D"]) {
      expect(within(intervalGroup).getByRole("button", { name: label })).toBeTruthy();
    }

    fireEvent.click(within(intervalGroup).getByRole("button", { name: "45m" }));
    expect(onTimeframeChange).toHaveBeenCalledWith("pane-1", "45m");

    // Open Add custom interval popover -> add 7h
    fireEvent.click(screen.getByRole("button", { name: "pane-1 add custom interval" }));
    const popover = screen.getByRole("dialog", { name: "Add custom interval" });
    fireEvent.change(within(popover).getByLabelText("Custom interval value"), { target: { value: "7" } });
    fireEvent.change(within(popover).getByLabelText("Custom interval unit"), { target: { value: "h" } });
    fireEvent.click(within(popover).getByRole("button", { name: "Add" }));

    expect(useChartSettingsStore.getState().customTimeframes).toContain("7h");
    expect(onTimeframeChange).toHaveBeenCalledWith("pane-1", "7h");
    expect(within(intervalGroup).getByRole("button", { name: "7h" })).toBeTruthy();

    // Multi-click Path placement: click 1 (100,200), click 2 (130,180), click 3 + dblClick detail=2 (150,160)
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

    postDrawingCommandMock.mockClear();
    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("path");

    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 10 });
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 180, button: 0, pointerType: "mouse", pointerId: 10, detail: 1 });
      fireEvent.pointerDown(canvas, { clientX: 150, clientY: 160, button: 0, pointerType: "mouse", pointerId: 10, detail: 1 });
      fireEvent.pointerDown(canvas, { clientX: 150, clientY: 160, button: 0, pointerType: "mouse", pointerId: 10, detail: 2 });
      await Promise.resolve();
    });

    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "path",
        coordinates: {
          anchors: [
            { role: "p0" },
            { role: "p1" },
            { role: "p2" },
          ],
        },
      },
    });
  });

  it("preserves zoomed visibleRange across WS subscribed/resync_required resyncs and avoids rightOffset/setData resets on indicator/unrelated settings updates", async () => {
    /**
     * Contract: After initial load, subsequent WS subscribed/resync_required fetches on the same target
     * snapshot and restore the user's visible time range without calling fitContent(); activeAgentIndicators
     * and unrelated chartSettings updates update legend/options without re-sending rightOffset or rebuilding
     * candle data, while colorBarsOnPrevClose changes rebuild candle data while preserving visibleRange.
     * Defect caught: Live resync snapping chart back to fitContent, or indicator/settings updates resetting
     * horizontal scroll via rightOffset or candleSeries.setData.
     */
    const initialBars = [
      makeBar(1700000000, 5000, true, 20),
      makeBar(1700000300, 5005, true, 25),
      makeBar(1700000600, 5010, false, 30),
    ];
    const resyncBars1 = [
      ...initialBars.slice(0, 2),
      makeBar(1700000600, 5012, true, 35),
    ];
    const resyncBars2 = [
      ...resyncBars1,
      makeBar(1700000900, 5015, false, 12),
    ];

    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", initialBars))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncBars1))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncBars2));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { container } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).toHaveBeenCalledTimes(1);

    // Simulate user zooming/panning to a custom range
    const zoomedRange = { from: 1700000150, to: 1700000450 };
    getVisibleRangeMock.mockReturnValue(zoomedRange);
    fitContentMock.mockClear();
    setVisibleRangeMock.mockClear();
    applyOptionsMock.mockClear();
    candleSetData.mockClear();

    // 1. WS subscribed ACK triggers resync on same target -> must restore zoomedRange, NOT fitContent
    act(() => {
      fakeWs.emitSubscribed({
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleRangeMock).toHaveBeenCalledWith(zoomedRange);

    // 2. WS resync_required triggers resync on same target -> must restore zoomedRange, NOT fitContent
    setVisibleRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "slow_consumer_disconnect",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleRangeMock).toHaveBeenCalledWith(zoomedRange);

    // 3. Updating activeAgentIndicators on bar close updates legend ONLY (no rightOffset, no candleSetData)
    applyOptionsMock.mockClear();
    candleSetData.mockClear();
    act(() => {
      useAgentStore.setState({
        indicatorsByPane: {
          "pane-1": [
            {
              indicator_id: "ind-ema-20",
              name: "EMA (20)",
              tier: "rule_spec",
              spec_digest: "digest-1",
              confirmation_timing: "on_bar_close",
              repaint_allowed: false,
              applied_at_utc: 1700000600,
              computed_replay_cursor_time: null,
              outputs: {
                lines: [
                  {
                    id: "ema",
                    name: "EMA",
                    kind: "line",
                    pane: "main",
                    color: "#38bdf8",
                    points: [{ time: 1700000600, value: 5011.25 }],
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

    expect(container.querySelector(".chart-pane__legend")?.textContent).toContain("EMA (20)");
    expect(candleSetData).not.toHaveBeenCalled();
    expect(applyOptionsMock).not.toHaveBeenCalled();

    // 4. Unrelated chartSettings change (watermarkVisible) must NOT re-send rightOffset or call candleSetData
    act(() => {
      const next = cloneChartSettings(DEFAULT_CHART_SETTINGS);
      next.canvas.watermarkVisible = true;
      useChartSettingsStore.getState().updateSettings(next);
    });
    expect(candleSetData).not.toHaveBeenCalled();
    const sentRightOffset = applyOptionsMock.mock.calls.some(
      ([opts]) =>
        opts &&
        typeof opts === "object" &&
        "timeScale" in opts &&
        opts.timeScale !== undefined &&
        "rightOffset" in (opts.timeScale as Record<string, unknown>),
    );
    expect(sentRightOffset).toBe(false);

    // 5. Candle color setting change (colorBarsOnPrevClose) DOES rebuild candle data and preserves visibleRange
    setVisibleRangeMock.mockClear();
    act(() => {
      const next = cloneChartSettings(useChartSettingsStore.getState().settings);
      next.symbol.colorBarsOnPrevClose = true;
      useChartSettingsStore.getState().updateSettings(next);
    });
    expect(candleSetData).toHaveBeenCalledTimes(1);
    expect(setVisibleRangeMock).toHaveBeenCalledWith(zoomedRange);
  });

  it("keeps CrosshairMode.Normal when crosshairMagnetLocked is true and locks/unlocks VerticalCursorLockPrimitive by time", async () => {
    /**
     * Contract: ChartPane always uses CrosshairMode.Normal (never CrosshairMode.Magnet) even if
     * crosshairMagnetLocked is true in chartSettingsStore. Clicking "Lock vertical cursor line by time"
     * pins VerticalCursorLockPrimitive at the right-clicked bar timestamp, hides moving vertLine while
     * keeping horzLine visible, suppresses crosshair sync movement while locked, and toggles back cleanly.
     * Defect caught: Horizontal crosshair snapping to candle close (Magnet mode) or "Lock vertical cursor
     * line by time" failing to anchor a vertical line by time.
     */
    const bars = [
      makeBar(1700000000, 5005, true, 25),
      makeBar(1700000300, 5015, true, 30),
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));

    const peerApplyCrosshair = vi.fn();
    const peerApplyLocked = vi.fn();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: true,
      time: false,
      dateRange: false,
    });
    syncController.registerPane({
      paneId: "pane-2",
      applyCrosshairTime: peerApplyCrosshair,
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
      applyLockedVerticalTime: peerApplyLocked,
    });

    useChartSettingsStore.getState().setCrosshairMagnetLocked(true);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Even with crosshairMagnetLocked=true, CrosshairMode must always be Normal (0), never Magnet (1)
    const crosshairCallsBefore = applyOptionsMock.mock.calls
      .map(([opts]) => opts as { crosshair?: { mode?: number } })
      .filter((opts) => opts?.crosshair !== undefined);
    expect(crosshairCallsBefore.length).toBeGreaterThan(0);
    for (const opts of crosshairCallsBefore) {
      expect(opts.crosshair?.mode).toBe(0);
    }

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

    // Right-click at x=130 -> coordinateToLogical(130) = 1 -> bars[1].time = 1700000300
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 130, clientY: 180 });
    });

    applyOptionsMock.mockClear();
    clearCrosshairPositionMock.mockClear();
    setCrosshairPositionMock.mockClear();
    candleSetData.mockClear();

    const lockItem = screen.getByRole("menuitemcheckbox", {
      name: /Lock vertical cursor line by time/,
    });
    expect(lockItem.getAttribute("aria-checked")).toBe("false");

    act(() => {
      fireEvent.click(lockItem);
    });

    // Must configure Normal mode, vertLine.visible=false, horzLine.visible=true, without rightOffset or setData
    expect(applyOptionsMock).toHaveBeenCalledWith(
      expect.objectContaining({
        crosshair: expect.objectContaining({
          mode: 0,
          vertLine: expect.objectContaining({ visible: false }),
          horzLine: expect.objectContaining({ visible: true }),
        }),
      }),
    );
    const lockSentRightOffset = applyOptionsMock.mock.calls.some(
      ([opts]) =>
        opts &&
        typeof opts === "object" &&
        "timeScale" in opts &&
        opts.timeScale !== undefined &&
        "rightOffset" in (opts.timeScale as Record<string, unknown>),
    );
    expect(lockSentRightOffset).toBe(false);
    expect(candleSetData).not.toHaveBeenCalled();
    expect(clearCrosshairPositionMock).toHaveBeenCalled();
    expect(peerApplyLocked).toHaveBeenCalledWith(1700000300);

    // Attached VerticalCursorLockPrimitive must hold lockedTime = 1700000300
    const lockPrimitive = attachPrimitiveMock.mock.calls
      .map(([prim]) => prim as { getLockedTime?: () => number | null })
      .find((prim) => typeof prim?.getLockedTime === "function");
    expect(lockPrimitive).toBeDefined();
    expect(lockPrimitive?.getLockedTime?.()).toBe(1700000300);

    // While locked: hover must not emit onCrosshairMove, and incoming sync must not move/clear crosshair
    const clearCallsAfterLock = clearCrosshairPositionMock.mock.calls.length;
    act(() => {
      crosshairMoveHandlers[0]?.({
        time: 1700000000,
        seriesData: new Map(),
      });
      syncController.onCrosshairMove("pane-2", 1700000000 as never);
    });
    expect(peerApplyCrosshair).not.toHaveBeenCalled();
    expect(setCrosshairPositionMock).not.toHaveBeenCalled();
    expect(clearCrosshairPositionMock).toHaveBeenCalledTimes(clearCallsAfterLock);

    // Re-open context menu -> shows checked state & checkmark, click again to unlock
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 130, clientY: 180 });
    });
    const checkedItem = screen.getByRole("menuitemcheckbox", {
      name: /Lock vertical cursor line by time/,
    });
    expect(checkedItem.getAttribute("aria-checked")).toBe("true");
    expect(checkedItem.textContent).toContain("✓");

    applyOptionsMock.mockClear();
    act(() => {
      fireEvent.click(checkedItem);
    });

    expect(lockPrimitive?.getLockedTime?.()).toBeNull();
    expect(peerApplyLocked).toHaveBeenLastCalledWith(null);
    expect(applyOptionsMock).toHaveBeenCalledWith(
      expect.objectContaining({
        crosshair: expect.objectContaining({
          mode: 0,
          vertLine: expect.objectContaining({ visible: true }),
          horzLine: expect.objectContaining({ visible: true }),
        }),
      }),
    );

    // Unlocked crosshair move resumes broadcasting to peer pane
    act(() => {
      crosshairMoveHandlers[0]?.({
        time: 1700000000,
        seriesData: new Map(),
      });
    });
    expect(peerApplyCrosshair).toHaveBeenCalledWith(1700000000, null, "MES");
  });

  it("renders VerticalCursorLockPrimitive anchored to lockedTime across pan/zoom with crisp 1px dash and bottom timestamp badge", () => {
    /**
     * Contract: VerticalCursorLockPrimitive projects lockedTime via timeToX on every render frame,
     * draws a crisp 1px vertical line (Math.round(x) + 0.5) across the plot height with the configured
     * dash pattern and color plus a bottom timestamp badge, and tracks pan/zoom coordinate changes.
     * Defect caught: Locked vertical line drifting off its anchored bar timestamp on pan/zoom or
     * skipping dash/badge rendering.
     */
    let shiftX = 0;
    const mockChart = {
      timeScale: () => ({
        timeToCoordinate: (t: number) => (t === 1700000300 ? 220 + shiftX : null),
        coordinateToTime: () => null,
        logicalToCoordinate: () => null,
        coordinateToLogical: () => null,
      }),
    };
    const requestUpdate = vi.fn();
    const primitive = new VerticalCursorLockPrimitive();
    primitive.setViewportSize(600, 360);
    primitive.attached({
      chart: mockChart as never,
      series: {} as never,
      requestUpdate,
      horzScaleBehavior: {} as never,
    });

    primitive.setData({
      lockedTime: 1700000300,
      bars: [makeBar(1700000000, 5000), makeBar(1700000300, 5010)],
      timeframeSec: 300,
      color: "#38bdf8",
      lineStyle: "dotted",
      labelText: "2023-11-14 17:25",
    });

    expect(requestUpdate).toHaveBeenCalledTimes(1);
    expect(primitive.getLockedTime()).toBe(1700000300);
    expect(primitive.computeX()).toBe(220);

    const ctxCalls: Array<{ op: string; args: unknown[] }> = [];
    const fakeCtx = {
      save: () => ctxCalls.push({ op: "save", args: [] }),
      restore: () => ctxCalls.push({ op: "restore", args: [] }),
      beginPath: () => ctxCalls.push({ op: "beginPath", args: [] }),
      rect: (...args: unknown[]) => ctxCalls.push({ op: "rect", args }),
      clip: () => ctxCalls.push({ op: "clip", args: [] }),
      setLineDash: (dash: number[]) => ctxCalls.push({ op: "setLineDash", args: [dash] }),
      moveTo: (x: number, y: number) => ctxCalls.push({ op: "moveTo", args: [x, y] }),
      lineTo: (x: number, y: number) => ctxCalls.push({ op: "lineTo", args: [x, y] }),
      stroke: () => ctxCalls.push({ op: "stroke", args: [] }),
      fillRect: (...args: unknown[]) => ctxCalls.push({ op: "fillRect", args }),
      strokeRect: (...args: unknown[]) => ctxCalls.push({ op: "strokeRect", args }),
      fillText: (...args: unknown[]) => ctxCalls.push({ op: "fillText", args }),
      measureText: (text: string) => ({ width: text.length * 6 }),
      strokeStyle: "",
      fillStyle: "",
      lineWidth: 1,
      font: "",
      textBaseline: "",
    };

    const renderer = primitive.paneViews()[0]!.renderer()!;
    renderer.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: unknown; mediaSize: { width: number; height: number } }) => void) =>
        cb({ context: fakeCtx, mediaSize: { width: 600, height: 360 } }),
    } as never);

    expect(ctxCalls).toContainEqual({ op: "setLineDash", args: [[1, 3]] });
    expect(ctxCalls).toContainEqual({ op: "moveTo", args: [220.5, 0] });
    expect(ctxCalls).toContainEqual({ op: "lineTo", args: [220.5, 360] });
    expect(ctxCalls).toContainEqual({
      op: "fillText",
      args: ["2023-11-14 17:25", expect.any(Number), expect.any(Number)],
    });

    // Simulate chart pan without calling setData() again: draw() recomputes X at new position
    shiftX = 75;
    ctxCalls.length = 0;
    renderer.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: unknown; mediaSize: { width: number; height: number } }) => void) =>
        cb({ context: fakeCtx, mediaSize: { width: 600, height: 360 } }),
    } as never);
    expect(ctxCalls).toContainEqual({ op: "moveTo", args: [295.5, 0] });
    expect(ctxCalls).toContainEqual({ op: "lineTo", args: [295.5, 360] });
  });

  it("draws locked vertical line and badge using mediaSize when stale viewportWidth is smaller than mediaSize.width (P1-002)", () => {
    /**
     * Contract: VerticalCursorLockRenderer.draw() trusts positive finite mediaSize dimensions from
     * Lightweight Charts rather than clamping down to a stale cached setViewportSize width.
     * Defect caught: Locked cursor line and badge disappearing near the right edge after pane resize.
     */
    const mockChart = {
      timeScale: () => ({
        timeToCoordinate: (t: number) => (t === 1700000300 ? 560 : null),
        coordinateToTime: () => null,
        logicalToCoordinate: () => null,
        coordinateToLogical: () => null,
      }),
    };
    const primitive = new VerticalCursorLockPrimitive();
    primitive.setViewportSize(530, 372);
    primitive.attached({
      chart: mockChart as never,
      series: {} as never,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setData({
      lockedTime: 1700000300,
      bars: [makeBar(1700000000, 5000), makeBar(1700000300, 5010)],
      timeframeSec: 300,
      color: "#38bdf8",
      lineStyle: "dashed",
      labelText: "2023-11-14 17:25",
    });

    const ctxCalls: Array<{ op: string; args: unknown[] }> = [];
    const fakeCtx = {
      save: () => ctxCalls.push({ op: "save", args: [] }),
      restore: () => ctxCalls.push({ op: "restore", args: [] }),
      beginPath: () => ctxCalls.push({ op: "beginPath", args: [] }),
      rect: (...args: unknown[]) => ctxCalls.push({ op: "rect", args }),
      clip: () => ctxCalls.push({ op: "clip", args: [] }),
      setLineDash: (dash: number[]) => ctxCalls.push({ op: "setLineDash", args: [dash] }),
      moveTo: (x: number, y: number) => ctxCalls.push({ op: "moveTo", args: [x, y] }),
      lineTo: (x: number, y: number) => ctxCalls.push({ op: "lineTo", args: [x, y] }),
      stroke: () => ctxCalls.push({ op: "stroke", args: [] }),
      fillRect: (...args: unknown[]) => ctxCalls.push({ op: "fillRect", args }),
      strokeRect: (...args: unknown[]) => ctxCalls.push({ op: "strokeRect", args }),
      fillText: (...args: unknown[]) => ctxCalls.push({ op: "fillText", args }),
      measureText: (text: string) => ({ width: text.length * 6 }),
      strokeStyle: "",
      fillStyle: "",
      lineWidth: 1,
      font: "",
      textBaseline: "",
    };

    const renderer = primitive.paneViews()[0]!.renderer()!;
    renderer.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: unknown; mediaSize: { width: number; height: number } }) => void) =>
        cb({ context: fakeCtx, mediaSize: { width: 600, height: 372 } }),
    } as never);

    expect(ctxCalls).toContainEqual({ op: "moveTo", args: [560.5, 0] });
    expect(ctxCalls).toContainEqual({ op: "lineTo", args: [560.5, 372] });
    expect(ctxCalls).toContainEqual({
      op: "fillText",
      args: ["2023-11-14 17:25", expect.any(Number), expect.any(Number)],
    });
  });

  it("subtracts left price scale width before resolving context-menu timestamp while keeping menu container-relative (P1-003)", async () => {
    /**
     * Contract: handleContextMenu converts container-relative px to plot-relative plotX by
     * subtracting chart.priceScale("left").width() before checking plot bounds, hit-testing
     * drawings, and projecting xToTime, while keeping menu positioning container-relative (px, py).
     * Defect caught: Locking vertical cursor or opening chart menu shifted right by left price
     * scale width, projecting bar 4 (x=190) instead of bar 2 (plotX=130) when left scale width=60.
     */
    leftPriceScaleWidthMock.mockReturnValue(60);
    const bars = [
      makeBar(1700000000, 5005, true, 25),
      makeBar(1700000300, 5015, true, 30),
      makeBar(1700000600, 5025, true, 35),
      makeBar(1700000900, 5035, true, 40),
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));

    const peerApplyLocked = vi.fn();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: true,
      time: false,
      dateRange: false,
    });
    syncController.registerPane({
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
      applyLockedVerticalTime: peerApplyLocked,
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // Right-click at clientX=190 -> px=190, plotX = 190 - 60 = 130 -> coordinateToLogical(130) = 1 -> bars[1].time = 1700000300
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 190, clientY: 180 });
    });

    const menu = screen.getByRole("menu", { name: "Chart actions menu" });
    expect(menu.style.left).toBe("190px");

    const lockItem = screen.getByRole("menuitemcheckbox", {
      name: /Lock vertical cursor line by time/,
    });
    act(() => {
      fireEvent.click(lockItem);
    });

    const lockPrimitive = attachPrimitiveMock.mock.calls
      .map(([prim]) => prim as { getLockedTime?: () => number | null })
      .find((prim) => typeof prim?.getLockedTime === "function");
    expect(lockPrimitive).toBeDefined();
    expect(lockPrimitive?.getLockedTime?.()).toBe(1700000300);
    expect(lockPrimitive?.getLockedTime?.()).not.toBe(1700000900);
    expect(peerApplyLocked).toHaveBeenCalledWith(1700000300);

    // Right-click inside the left price scale (px=40, plotX=-20 < 0) must not open chart menu
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 40, clientY: 180 });
    });
    expect(screen.queryByRole("menu", { name: "Chart actions menu" })).toBeNull();
  });

  it("preserves pixel-exact logical range with anchor shift on resync and candleColorChanged without falling back to setVisibleRange", async () => {
    /**
     * Contract: When getVisibleLogicalRange/setVisibleLogicalRange are available, resyncing via
     * WS resync_required restores setVisibleLogicalRange shifted by newAnchorIdx (when earlier bars
     * are prepended) instead of calling setVisibleRange, and candleColorChanged also restores
     * savedLogicalRange via setVisibleLogicalRange.
     * Defect caught: Resync resetting zoom/rightOffset via time-based setVisibleRange or shifting
     * viewport index when prepended history shifts bar indices.
     */
    const initialBars = [
      makeBar(1700000300, 5005),
      makeBar(1700000600, 5010),
      makeBar(1700000900, 5015),
    ];
    const resyncBars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5005),
      makeBar(1700000600, 5010),
      makeBar(1700000900, 5015),
      makeBar(1700001200, 5020),
    ];
    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", initialBars))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncBars));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    getVisibleLogicalRangeMock.mockReturnValue({ from: 0.5, to: 2.5 });
    getVisibleRangeMock.mockReturnValue({ from: 1700000300, to: 1700000900 });
    setVisibleLogicalRangeMock.mockClear();
    setVisibleRangeMock.mockClear();

    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "slow_consumer_disconnect",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Anchor 1700000300 moved from index 0 to index 1 -> indexShift = 1
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 1.5, to: 3.5 });
    expect(setVisibleRangeMock).not.toHaveBeenCalled();

    // candleColorChanged rebuilds candle data and preserves savedLogicalRange via setVisibleLogicalRange
    setVisibleLogicalRangeMock.mockClear();
    setVisibleRangeMock.mockClear();
    getVisibleLogicalRangeMock.mockReturnValue({ from: 1.5, to: 3.5 });
    act(() => {
      const next = cloneChartSettings(useChartSettingsStore.getState().settings);
      next.symbol.colorBarsOnPrevClose = true;
      useChartSettingsStore.getState().updateSettings(next);
    });
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 1.5, to: 3.5 });
    expect(setVisibleRangeMock).not.toHaveBeenCalled();
  });

  it("shifts logical range backward (indexShift = -1) when resync drops the oldest bar in a sliding window", async () => {
    /**
     * Contract: When a resync drops the oldest bar(s) so bars[0] from the snapshot no longer exists,
     * restoreViewportRange falls back to visible/tail/head anchor candidates (e.g. logicalRange.from
     * or logicalRange.to) and applies a negative indexShift (-1) to keep the same time window visible.
     * Defect caught: Anchoring solely on bars[0].time causes findIndex to return -1 when the oldest
     * bar is evicted by a sliding-window resync, resetting indexShift to 0 and shifting the viewport
     * forward by one bar.
     */
    const t = 1700000000;
    const initialBars = [
      makeBar(t, 5000),
      makeBar(t + 300, 5005),
      makeBar(t + 600, 5010),
      makeBar(t + 900, 5015),
      makeBar(t + 1200, 5020),
    ];
    const resyncBars = [
      makeBar(t + 300, 5005),
      makeBar(t + 600, 5010),
      makeBar(t + 900, 5015),
      makeBar(t + 1200, 5020),
      makeBar(t + 1500, 5025),
    ];
    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", initialBars))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncBars));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    getVisibleLogicalRangeMock.mockReturnValue({ from: 1.5, to: 3.5 });
    getVisibleRangeMock.mockReturnValue({ from: t + 300, to: t + 900 });
    setVisibleLogicalRangeMock.mockClear();
    setVisibleRangeMock.mockClear();

    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "slow_consumer_disconnect",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Anchor at index 1 (t+300) moved to index 0 -> indexShift = -1 -> { from: 0.5, to: 2.5 }
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 0.5, to: 2.5 });
    expect(setVisibleRangeMock).not.toHaveBeenCalled();
  });

  it("uses timeScale.timeToIndex chart indices when an indicator series retains dropped timestamps on resync", async () => {
    /**
     * Contract: When timeScale.timeToIndex is available, snapshotViewportRange and
     * restoreViewportRange resolve anchor indices in shared chart-timeline coordinates rather
     * than raw candle bars[] array indices, so if another series (e.g. an indicator line series)
     * retains an evicted timestamp (1700000000 at chart index 0) after candle bars[] drops it,
     * indexShift stays 0 and the viewport remains at { from: 1.5, to: 3.5 }.
     * Defect caught: Comparing bar-array indices instead of chart timeScale indices causes
     * indexShift = -1 ({ from: 0.5, to: 2.5 }) when an overlay/indicator series keeps older
     * timestamps on the shared timeScale.
     */
    const t = 1700000000;
    const initialBars = [
      makeBar(t, 5000),
      makeBar(t + 300, 5005),
      makeBar(t + 600, 5010),
      makeBar(t + 900, 5015),
      makeBar(t + 1200, 5020),
    ];
    const resyncBars = [
      makeBar(t + 300, 5005),
      makeBar(t + 600, 5010),
      makeBar(t + 900, 5015),
      makeBar(t + 1200, 5020),
      makeBar(t + 1500, 5025),
    ];
    const sharedTimeline = [t, t + 300, t + 600, t + 900, t + 1200, t + 1500];
    timeToIndexImpl = (time: number) => {
      const idx = sharedTimeline.indexOf(time);
      return idx >= 0 ? idx : null;
    };

    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", initialBars))
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", resyncBars));

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    getVisibleLogicalRangeMock.mockReturnValue({ from: 1.5, to: 3.5 });
    getVisibleRangeMock.mockReturnValue({ from: t + 300, to: t + 900 });
    setVisibleLogicalRangeMock.mockClear();
    setVisibleRangeMock.mockClear();

    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "slow_consumer_disconnect",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Timestamp 1700000300 remains at chart index 1 before & after setData -> indexShift = 0
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 1.5, to: 3.5 });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalledWith({ from: 0.5, to: 2.5 });
    expect(setVisibleRangeMock).not.toHaveBeenCalled();
  });

  it("wraps initial fitContent in runProgrammaticVisibleRange to suppress dateRange echo across panes", async () => {
    /**
     * Contract: Initial fetchBars fitContent() runs inside runProgrammaticVisibleRange so any
     * synchronous or next-frame visibleTimeRangeChange fired by fitContent is suppressed and does
     * not propagate to peer panes when dateRange sync is enabled, while later user pan/zoom does.
     * Defect caught: Initial pane load fitContent echoing a visible-range sync to other panes.
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );

    fitContentMock.mockImplementationOnce(() => {
      requestAnimationFrame(() => {
        for (const handler of visibleRangeHandlers) {
          handler({ from: 1700000000, to: 1700000900 });
        }
      });
    });

    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [makeBar(1700000000, 5000), makeBar(1700000900, 5020)]),
      );
      await initialFetch.promise;
    });

    // Flush the async fitContent visibleRange event before the suppression RAF clears
    const entries = Array.from(rafCallbacks.entries());
    rafCallbacks.clear();
    for (const [, cb] of entries) {
      cb(16);
    }

    expect(fitContentMock).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // Subsequent user pan/zoom propagates normally
    visibleRangeHandlers[0]!({ from: 1700000100, to: 1700000800 });
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith({
      from: 1700000100,
      to: 1700000800,
    });
  });

  it("propagates free mouse price via coordinateToPrice on crosshair move and honors syncedPrice for same-symbol panes", async () => {
    /**
     * Contract: handleCrosshair converts param.point.y via coordinateToPrice and forwards
     * (time, syncPrice, symbol) to LayoutSyncController; applyCrosshairTime passes syncedPrice
     * directly to setCrosshairPosition when finite & same-symbol (or sourceSymbol omitted), and
     * falls back to resolveNearestClosePrice when syncedPrice is null/omitted or cross-symbol.
     * Defect caught: Horizontal crosshair snapping to candle close on synced same-symbol panes.
     */
    const initialFetch = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(initialFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: true,
      time: false,
      dateRange: false,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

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
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      initialFetch.resolve(
        makeBarsResponse("CON.F.US.MES.H26", [
          makeBar(1700000000, 5000),
          makeBar(1700000300, 5012),
        ]),
      );
      await initialFetch.promise;
    });

    // Outbound: point.y = 80 -> coordinateToPrice(80) = 5050 - 20 = 5030 (not bar close 5012)
    crosshairMoveHandlers[0]!({
      time: 1700000300,
      point: { x: 130, y: 80 },
      seriesData: new Map(),
    });
    expect(peerPane.applyCrosshairTime).toHaveBeenCalledWith(1700000300, 5030, "MES");

    // Inbound same-symbol free price -> uses 5030 directly without snapping to 5012
    setCrosshairPositionMock.mockClear();
    syncController.onCrosshairMove("pane-2", 1700000300 as never, 5030, "MES");
    expect(setCrosshairPositionMock).toHaveBeenCalledWith(5030, 1700000300, expect.any(Object));

    // Inbound with sourceSymbol omitted -> uses syncedPrice directly
    setCrosshairPositionMock.mockClear();
    syncController.onCrosshairMove("pane-2", 1700000300 as never, 5042);
    expect(setCrosshairPositionMock).toHaveBeenCalledWith(5042, 1700000300, expect.any(Object));

    // Inbound cross-symbol ("MNQ" != "MES") -> falls back to nearest bar close (5012)
    setCrosshairPositionMock.mockClear();
    syncController.onCrosshairMove("pane-2", 1700000300 as never, 21000, "MNQ");
    expect(setCrosshairPositionMock).toHaveBeenCalledWith(5012, 1700000300, expect.any(Object));

    // Inbound with null syncedPrice -> falls back to nearest bar close (5012)
    setCrosshairPositionMock.mockClear();
    syncController.onCrosshairMove("pane-2", 1700000300 as never, null, "MES");
    expect(setCrosshairPositionMock).toHaveBeenCalledWith(5012, 1700000300, expect.any(Object));
  });

  it("portals custom interval '+' popover into document.body without nested dialogs and closes on outside pointerdown/mousedown", async () => {
    /**
     * Contract: ChartPane custom interval '+' popover renders into document.body via
     * AnchoredPortalPopover (no duplicate nested role="dialog") and auto-closes on outside
     * pointerdown or mousedown.
     * Defect caught: Custom interval popover clipped or left open when clicking outside.
     */
    fetchBarsMock.mockResolvedValue(
      makeBarsResponse("CON.F.US.MES.H26", [makeBar(1700000000, 5000)]),
    );
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 0,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { container } = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    fireEvent.click(screen.getByRole("button", { name: "pane-1 add custom interval" }));
    const dialogs = screen.getAllByRole("dialog", { name: "Add custom interval" });
    expect(dialogs).toHaveLength(1);
    const popover = dialogs[0]!;
    expect(popover.parentElement).toBe(document.body);
    expect(container.contains(popover)).toBe(false);

    fireEvent.pointerDown(document.body);
    expect(screen.queryByRole("dialog", { name: "Add custom interval" })).toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "pane-1 add custom interval" }));
    expect(screen.getByRole("dialog", { name: "Add custom interval" })).toBeTruthy();
    fireEvent.mouseDown(container);
    expect(screen.queryByRole("dialog", { name: "Add custom interval" })).toBeNull();
  });

  it("resizes a rectangle by dragging its virtual (start.x, end.y) corner handle in ChartPane", async () => {
    /**
     * Contract: Grabbing and dragging a rectangle's virtual (start.x, end.y) corner updates
     * start.time and end.price while keeping the opposite diagonal corner (end.time, start.price)
     * pinned in the persisted updateDrawing payload.
     * Defect caught: ChartPane ignoring virtual corner handle drags on rectangle drawings.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5010),
      makeBar(1700000600, 5020),
    ];
    const existingRect = {
      id: "rect-corners-1",
      revision: 1,
      type: "rectangle" as const,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const updatedRect = {
      ...existingRect,
      revision: 2,
      coordinates: {
        anchors: [
          { role: "start", time: 1699999700, price: 5000 },
          { role: "end", time: 1700000300, price: 5015 },
        ],
      },
    };
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [existingRect],
    });
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 2,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["rect-corners-1"],
      drawings: [updatedRect],
    });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("cursor");

    // Virtual (start.x, end.y) corner is at x=100 (1700000000), y=160 (5010)
    // Drag to x=70 (logical -1 => 1699999700), y=140 (price 5015)
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 160, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerMove(canvas, { clientX: 70, clientY: 140, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 70, clientY: 140, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });

    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "update",
      drawing_id: "rect-corners-1",
      drawing: {
        coordinates: {
          anchors: [
            { role: "start", time: 1699999700, price: 5000 },
            { role: "end", time: 1700000300, price: 5015 },
          ],
        },
      },
    });
  });

  it("subscribes to live WS updates without Hist only banner for 45m, 135m, and 405m and defaults to 90d lookback (WP1)", async () => {
    /**
     * Contract: Panes on 45m, 135m, and 405m in matching feed mode subscribe via wsClient,
     * receive live WS bar updates without showing "Hist only (... no live feed)", and request
     * extended 90-day lookback by default.
     * Defect caught: Custom BT_7H timeframes stuck in historical-only mode or capped at 14 days.
     */
    for (const tf of ["45m", "135m", "405m"] as const) {
      fetchBarsMock.mockReset();
      fetchBarsMock.mockResolvedValue(
        makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 6000)]),
      );
      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const pane: PaneConfig = {
        pane_id: `pane-${tf}`,
        root_symbol: "MES",
        timeframe: tf,
        live_mode: false,
        playback_mode: "live",
      };

      const { unmount } = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );

      expect(fakeWs.subscribe).toHaveBeenCalledWith("CON.F.US.MES.Z26", tf);
      expect(screen.queryByText(/Hist only/i)).toBeNull();
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);
      expect(fetchBarsMock.mock.calls[0]![0]).toMatchObject({
        contract_id: "CON.F.US.MES.Z26",
        timeframe: tf,
        days: 90,
      });

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(screen.getByText("1 bars")).toBeTruthy();

      act(() => {
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: tf,
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(2000, 6012, false, 40),
        });
      });

      expect(candleUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ time: 2000, close: 6012 }),
      );
      unmount();
    }
  });

  it("updates /api/bars days query when user adjusts lookback input and resets cleanly on Auto (WP1)", async () => {
    /**
     * Contract: Adjusting the pane lookback days input updates chartSettingsStore.historyLookbackDays,
     * re-fetches bars with the chosen days parameter, ignores out-of-range edits, and resets to
     * smart default on Auto click.
     * Defect caught: UI lookback input disconnected from fetchBars query or accepting invalid bounds.
     */
    useChartSettingsStore.getState().reset();
    fetchBarsMock.mockResolvedValue(
      makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 6000)]),
    );
    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.Z26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fetchBarsMock.mock.calls[0]![0]).toMatchObject({ timeframe: "405m", days: 90 });

    const lookbackInput = screen.getByRole("spinbutton", {
      name: "pane-1 lookback days",
    }) as HTMLInputElement;
    const autoBtn = screen.getByRole("button", {
      name: "pane-1 lookback auto",
    }) as HTMLButtonElement;
    expect(autoBtn.disabled).toBe(true);

    // Intermediate keystrokes ("1", "18", "180") update only local draft without mutating store or fetching.
    const callsBeforeDraft = fetchBarsMock.mock.calls.length;
    await act(async () => {
      fireEvent.change(lookbackInput, { target: { value: "1" } });
      fireEvent.change(lookbackInput, { target: { value: "18" } });
      fireEvent.change(lookbackInput, { target: { value: "180" } });
      await Promise.resolve();
    });
    expect(lookbackInput.value).toBe("180");
    expect(useChartSettingsStore.getState().historyLookbackDays).toBeNull();
    expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeDraft);

    // Pressing Escape reverts local draft without mutating store or fetching, and blurs input.
    await act(async () => {
      lookbackInput.focus();
      expect(document.activeElement).toBe(lookbackInput);
      fireEvent.keyDown(lookbackInput, { key: "Escape" });
      await Promise.resolve();
    });
    expect(document.activeElement).not.toBe(lookbackInput);
    expect(lookbackInput.value).toBe("");
    expect(useChartSettingsStore.getState().historyLookbackDays).toBeNull();
    expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeDraft);

    // Out-of-range value (181) on Blur must revert draft and not mutate store or fire fetchBars.
    await act(async () => {
      fireEvent.change(lookbackInput, { target: { value: "181" } });
      fireEvent.blur(lookbackInput);
      await Promise.resolve();
    });
    expect(lookbackInput.value).toBe("");
    expect(useChartSettingsStore.getState().historyLookbackDays).toBeNull();
    expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeDraft);

    // Valid value (180) commits on Enter, blurs input, and triggers fetchBars with days: 180.
    await act(async () => {
      lookbackInput.focus();
      expect(document.activeElement).toBe(lookbackInput);
      fireEvent.change(lookbackInput, { target: { value: "180" } });
      fireEvent.keyDown(lookbackInput, { key: "Enter" });
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(document.activeElement).not.toBe(lookbackInput);
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(180);
    expect(autoBtn.disabled).toBe(false);
    const lastCall = fetchBarsMock.mock.calls[fetchBarsMock.mock.calls.length - 1]![0];
    expect(lastCall).toMatchObject({ timeframe: "405m", days: 180 });

    // Valid value (120) also commits on Blur and triggers fetchBars with days: 120.
    await act(async () => {
      fireEvent.change(lookbackInput, { target: { value: "120" } });
      fireEvent.blur(lookbackInput);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(120);
    expect(fetchBarsMock.mock.calls[fetchBarsMock.mock.calls.length - 1]![0]).toMatchObject({
      timeframe: "405m",
      days: 120,
    });

    // Clicking Auto resets historyLookbackDays to null and reverts fetchBars days back to 90.
    await act(async () => {
      fireEvent.click(autoBtn);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useChartSettingsStore.getState().historyLookbackDays).toBeNull();
    expect(autoBtn.disabled).toBe(true);
    const resetCall = fetchBarsMock.mock.calls[fetchBarsMock.mock.calls.length - 1]![0];
    expect(resetCall).toMatchObject({ timeframe: "405m", days: 90 });
  });

  it("serializes hydrated setHistoryLookbackDays persistence across rapid 180 -> null updates (P1-002)", async () => {
    /**
     * Contract: Rapid lookback edits (180 -> null) while hydrated must serialize PUT /api/chart-settings
     * calls in single-flight order and converge on the latest local value (history_lookback_days: null).
     * Defect caught: Concurrent PUT requests finishing out of order and overwriting Auto (null) with 180.
     */
    const firstPut = createDeferred<Response>();
    const secondPut = createDeferred<Response>();
    const putPayloads: Array<Record<string, unknown>> = [];
    let putCount = 0;

    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: 60,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        const parsed = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
        putPayloads.push(parsed);
        putCount += 1;
        return putCount === 1 ? firstPut.promise : secondPut.promise;
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    await useChartSettingsStore.getState().hydrateFromServer();
    expect(useChartSettingsStore.getState().hydrated).toBe(true);
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(60);

    // Rapidly issue 180 then null before the first PUT resolves.
    useChartSettingsStore.getState().setHistoryLookbackDays(180);
    await Promise.resolve();
    expect(putPayloads).toHaveLength(1);
    expect(putPayloads[0]).toMatchObject({
      history_lookback_days: 180,
      custom_timeframes: ["7h"],
      crosshair_magnet_locked: true,
      hide_bar_marks: true,
    });

    useChartSettingsStore.getState().setHistoryLookbackDays(null);
    await Promise.resolve();
    // Single-flight guard: second PUT must NOT start while first PUT is still pending.
    expect(putPayloads).toHaveLength(1);

    await act(async () => {
      firstPut.resolve(
        new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: 180,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(putPayloads).toHaveLength(2);
    expect(putPayloads[1]).toMatchObject({
      history_lookback_days: null,
      custom_timeframes: ["7h"],
      crosshair_magnet_locked: true,
      hide_bar_marks: true,
    });
    expect(useChartSettingsStore.getState().historyLookbackDays).toBeNull();

    await act(async () => {
      secondPut.resolve(
        new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: null,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await Promise.resolve();
      await Promise.resolve();
    });

    useChartSettingsStore.getState().reset();
  });

  it("preserves pre-hydration setHistoryLookbackDays edit when GET /api/chart-settings resolves and persists it (P1-R01)", async () => {
    /**
     * Contract: Editing historyLookbackDays while hydrateFromServer() GET is pending preserves the
     * user's local lookback choice instead of overwriting it with the server value, and immediately
     * persists the preserved edit once hydration finishes.
     * Defect caught: Async hydrateFromServer() overwriting user's pre-hydration lookback edit.
     */
    const deferredGet = createDeferred<Response>();
    const putPayloads: Array<Record<string, unknown>> = [];

    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return deferredGet.promise;
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        putPayloads.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: 180,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    const hydratePromise = useChartSettingsStore.getState().hydrateFromServer();

    // User changes lookback to 180 while GET /api/chart-settings is still pending.
    useChartSettingsStore.getState().setHistoryLookbackDays(180);
    expect(useChartSettingsStore.getState().hydrated).toBe(false);
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(180);
    expect(putPayloads).toHaveLength(0);

    deferredGet.resolve(
      new Response(
        JSON.stringify({
          settings: {},
          custom_timeframes: ["7h"],
          crosshair_magnet_locked: true,
          hide_bar_marks: true,
          history_lookback_days: 60,
          templates: [],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    );
    await hydratePromise;
    await Promise.resolve();
    await Promise.resolve();

    const state = useChartSettingsStore.getState();
    expect(state.hydrated).toBe(true);
    expect(state.historyLookbackDays).toBe(180);
    expect(state.customTimeframes).toEqual(["7h"]);
    expect(state.crosshairMagnetLocked).toBe(true);
    expect(state.hideBarMarks).toBe(true);
    expect(putPayloads).toHaveLength(1);
    expect(putPayloads[0]).toMatchObject({
      history_lookback_days: 180,
      custom_timeframes: ["7h"],
      crosshair_magnet_locked: true,
      hide_bar_marks: true,
    });

    useChartSettingsStore.getState().reset();
  });

  it("handles lookback change while fetchBars snapshot is pending and WS emits live bar updates (WP1)", async () => {
    /**
     * Contract: Changing lookback while /api/bars is in-flight aborts the stale snapshot fetch,
     * requests the updated days parameter, buffers/applies live WS bar_update cleanly, and renders
     * without stale overwrite or crashes.
     * Defect caught: Stale snapshot resolving over updated lookback or crashing on pending WS bars.
     */
    useChartSettingsStore.getState().reset();
    const firstFetch = createDeferred<BarsResponse>();
    const secondFetch = createDeferred<BarsResponse>();
    fetchBarsMock
      .mockReturnValueOnce(firstFetch.promise)
      .mockReturnValueOnce(secondFetch.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.Z26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    expect(fetchBarsMock).toHaveBeenCalledTimes(1);
    expect(fetchBarsMock.mock.calls[0]![0]).toMatchObject({ timeframe: "405m", days: 90 });

    // WS emits a bar while firstFetch is pending, then user switches lookback to 180d.
    act(() => {
      fakeWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.Z26",
        live_mode: false,
        timeframe: "405m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(2000, 5990, false, 10),
      });
    });

    const lookbackInput = screen.getByRole("spinbutton", {
      name: "pane-1 lookback days",
    }) as HTMLInputElement;
    await act(async () => {
      lookbackInput.focus();
      fireEvent.change(lookbackInput, { target: { value: "180" } });
      fireEvent.keyDown(lookbackInput, { key: "Enter" });
      await Promise.resolve();
    });

    expect(fetchBarsMock).toHaveBeenCalledTimes(2);
    expect(fetchBarsMock.mock.calls[1]![0]).toMatchObject({ timeframe: "405m", days: 180 });

    // WS emits live bar during secondFetch, and stale firstFetch resolves late (must be ignored).
    act(() => {
      fakeWs.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.Z26",
        live_mode: false,
        timeframe: "405m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(3000, 6025, false, 15),
      });
    });

    await act(async () => {
      firstFetch.resolve(makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 5000)]));
      await firstFetch.promise;
    });
    expect(candleSetData).not.toHaveBeenCalledWith(
      expect.arrayContaining([expect.objectContaining({ time: 1000, close: 5000 })]),
    );

    await act(async () => {
      secondFetch.resolve(makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 6000), makeBar(2000, 6010)]));
      await secondFetch.promise;
    });

    expect(screen.getByText("3 bars")).toBeTruthy();
    const lastSetData = candleSetData.mock.calls[candleSetData.mock.calls.length - 1]![0] as Array<{
      time: number;
      close: number;
    }>;
    expect(lastSetData.map((b) => [b.time, b.close])).toEqual([
      [1000, 6000],
      [2000, 6010],
      [3000, 6025],
    ]);
  });

  it("does not PUT unhydrated defaults when initial GET fails, and persists preserved lookback once subsequent GET succeeds (P1-001/P2-001)", async () => {
    /**
     * Contract: If GET /api/chart-settings rejects while a pre-hydration setHistoryLookbackDays(180)
     * edit is present, the store keeps 180 locally without firing a destructive PUT with unhydrated
     * defaults; once a subsequent GET succeeds, it hydrates server fields, keeps 180, and PUTs
     * the merged state.
     * Defect caught: Failed hydrateFromServer() flushing default empty custom_timeframes/flags to server.
     */
    const failedGet = createDeferred<Response>();
    const putPayloads: Array<Record<string, unknown>> = [];
    let getAttempt = 0;

    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        getAttempt += 1;
        if (getAttempt === 1) {
          return failedGet.promise;
        }
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: 60,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        putPayloads.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            history_lookback_days: 180,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    const firstHydrate = useChartSettingsStore.getState().hydrateFromServer();
    useChartSettingsStore.getState().setHistoryLookbackDays(180);

    failedGet.reject(new Error("Temporary 503"));
    await firstHydrate;
    await Promise.resolve();
    await Promise.resolve();

    expect(putPayloads).toHaveLength(0);
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(180);

    // Subsequent successful hydration loads server prefs, preserves 180, and persists full payload.
    await useChartSettingsStore.getState().hydrateFromServer();
    await Promise.resolve();
    await Promise.resolve();

    const state = useChartSettingsStore.getState();
    expect(state.customTimeframes).toEqual(["7h"]);
    expect(state.crosshairMagnetLocked).toBe(true);
    expect(state.hideBarMarks).toBe(true);
    expect(state.historyLookbackDays).toBe(180);
    expect(putPayloads).toHaveLength(1);
    expect(putPayloads[0]).toMatchObject({
      custom_timeframes: ["7h"],
      crosshair_magnet_locked: true,
      hide_bar_marks: true,
      history_lookback_days: 180,
    });

    useChartSettingsStore.getState().reset();
  });

  it("clamps effective lookback days per timeframe and avoids PUT /api/chart-settings on intermediate typing", async () => {
    /**
     * Contract: clampLookbackDaysForTimeframe & resolveEffectiveLookbackDays clamp 1m<=14d,
     * 5m<=45d, >=15m<=180d; typing intermediate digits in Lookback input does not fire PUT
     * /api/chart-settings until Enter/Blur.
     * Defect caught: 1m/5m panes requesting 180d or firing intermediate PUT/fetch bursts per digit.
     */
    expect(clampLookbackDaysForTimeframe("1m", 180)).toBe(14);
    expect(clampLookbackDaysForTimeframe("5m", 180)).toBe(45);
    expect(clampLookbackDaysForTimeframe("405m", 300)).toBe(180);
    expect(resolveEffectiveLookbackDays("1m", 180)).toBe(14);
    expect(resolveEffectiveLookbackDays("5m", 180)).toBe(45);
    expect(resolveEffectiveLookbackDays("405m", 180)).toBe(180);

    const putPayloads: Array<Record<string, unknown>> = [];
    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            history_lookback_days: null,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        putPayloads.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            history_lookback_days: 180,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    await useChartSettingsStore.getState().hydrateFromServer();

    fetchBarsMock.mockResolvedValue(
      makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 6000)]),
    );
    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1m",
      root_symbol: "MES",
      timeframe: "1m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.Z26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const callsInitial = fetchBarsMock.mock.calls.length;
    const lookbackInput = screen.getByRole("spinbutton", {
      name: "pane-1m lookback days",
    }) as HTMLInputElement;

    await act(async () => {
      fireEvent.change(lookbackInput, { target: { value: "1" } });
      fireEvent.change(lookbackInput, { target: { value: "18" } });
      fireEvent.change(lookbackInput, { target: { value: "180" } });
      await Promise.resolve();
    });
    expect(putPayloads).toHaveLength(0);
    expect(fetchBarsMock.mock.calls.length).toBe(callsInitial);

    await act(async () => {
      lookbackInput.focus();
      expect(document.activeElement).toBe(lookbackInput);
      fireEvent.keyDown(lookbackInput, { key: "Enter" });
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(document.activeElement).not.toBe(lookbackInput);
    expect(putPayloads).toHaveLength(1);
    expect(putPayloads[0]).toMatchObject({ history_lookback_days: 180 });
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(180);
    // For 1m pane, effective days is clamped to 14 despite global store = 180.
    expect(fetchBarsMock.mock.calls[fetchBarsMock.mock.calls.length - 1]![0]).toMatchObject({
      timeframe: "1m",
      days: 14,
    });

    useChartSettingsStore.getState().reset();
  });

  it("reverts cleared empty lookback draft back to explicit 7d override on Enter and Blur without mutating store or fetching (P1-001)", async () => {
    /**
     * Contract: Clearing the lookback input to "" when an explicit override (7d) is active and
     * pressing Enter or Blur must revert lookbackDraft to "7" without setting historyLookbackDays
     * to null or firing PUT /api/chart-settings or GET /api/bars (Auto button resets to null).
     * Defect caught: Accidentally wiping an explicit lookback override to Auto on empty Enter/Blur.
     */
    const putPayloads: Array<Record<string, unknown>> = [];
    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            history_lookback_days: 7,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        putPayloads.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            history_lookback_days: 7,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    await useChartSettingsStore.getState().hydrateFromServer();
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(7);

    fetchBarsMock.mockResolvedValue(
      makeBarsResponse("CON.F.US.MES.Z26", [makeBar(1000, 6000)]),
    );
    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-7d",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.Z26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const callsInitial = fetchBarsMock.mock.calls.length;
    const lookbackInput = screen.getByRole("spinbutton", {
      name: "pane-7d lookback days",
    }) as HTMLInputElement;
    expect(lookbackInput.value).toBe("7");

    // Clear input to "" and press Enter while focused -> reverts to "7", blurs, zero PUT/fetchBars.
    await act(async () => {
      lookbackInput.focus();
      expect(document.activeElement).toBe(lookbackInput);
      fireEvent.change(lookbackInput, { target: { value: "" } });
      fireEvent.keyDown(lookbackInput, { key: "Enter" });
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(document.activeElement).not.toBe(lookbackInput);
    expect(lookbackInput.value).toBe("7");
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(7);
    expect(putPayloads).toHaveLength(0);
    expect(fetchBarsMock.mock.calls.length).toBe(callsInitial);

    // Clear input to "" and blur -> also reverts to "7", zero PUT/fetchBars.
    await act(async () => {
      lookbackInput.focus();
      fireEvent.change(lookbackInput, { target: { value: "" } });
      fireEvent.blur(lookbackInput);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(lookbackInput.value).toBe("7");
    expect(useChartSettingsStore.getState().historyLookbackDays).toBe(7);
    expect(putPayloads).toHaveLength(0);
    expect(fetchBarsMock.mock.calls.length).toBe(callsInitial);

    useChartSettingsStore.getState().reset();
  });

  it("renders borderless bt7h_low and bt7h_high boxes in #a855f7 purple (0.2 opacity), dashed 50% midlines, and 8px BT7H_L/BT7H_H badges", () => {
    /**
     * Contract: BacktestOverlayPrimitive renders both bt7h_low (bullish) and bt7h_high (bearish)
     * with rgba(168, 85, 247, 0.2) fill, zero border strokeRect (while preserving strokeRect for FVG),
     * dashed 50% midpoint lines, and compact 8px badges showing only BT7H_L / BT7H_H.
     * Defect caught: Drawing border outlines on BT_7H boxes, cyan bullish fallback, missing dashed
     * 50% midline, or [Agent]/[Preview]/(inv)/(mit) badge clutter.
     */
    const primitive = new BacktestOverlayPrimitive();
    const requestUpdate = vi.fn();
    const mockChart = {
      timeScale: () => ({
        timeToCoordinate: (t: number) => (t - 1700000000) / 10 + 100,
        logicalToCoordinate: (l: number) => 100 + l * 30,
      }),
    };
    const mockSeries = {
      priceToCoordinate: (price: number) => (5050 - price) * 4,
    };

    primitive.attached({
      chart: mockChart as never,
      series: mockSeries as never,
      requestUpdate,
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(800, 400);
    primitive.setData({
      zones: [],
      tradeLines: [],
      showZones: false,
      showTradeLines: false,
      showAgentBoxes: true,
      replayPosition: null,
      bars: [
        makeBar(1700000000, 5000),
        makeBar(1700000900, 5015),
        makeBar(1700001800, 5025),
      ],
      timeframeSec: 900,
      tickSize: 0.25,
      agentBoxes: [
        {
          kind: "bt7h_low",
          direction: "bullish",
          top: 5020,
          bottom: 5000,
          midpoint: 5010,
          start_time: 1700000000,
          end_time: 1700001800,
          detected_at_time: 1700000900,
          invalidated: false,
          mitigated: false,
          color: "#a855f7",
        },
        {
          kind: "bt7h_high",
          direction: "bearish",
          top: 5035,
          bottom: 5020,
          midpoint: 5027.5,
          start_time: 1700000900,
          end_time: 1700001800,
          detected_at_time: 1700001800,
          invalidated: true,
          mitigated: false,
          isPreview: true,
          color: "#a855f7",
        },
        {
          kind: "fvg",
          direction: "bullish",
          top: 5012,
          bottom: 5006,
          midpoint: 5009,
          start_time: 1700000000,
          end_time: 1700000900,
          invalidated: false,
          mitigated: false,
        },
      ],
    });

    const recorded: Array<{
      op: string;
      strokeStyle: string;
      fillStyle: string;
      font: string;
      dash: number[];
      args: unknown[];
    }> = [];
    let currentDash: number[] = [];
    const fakeCtx = {
      strokeStyle: "",
      fillStyle: "",
      lineWidth: 1,
      globalAlpha: 1,
      font: "",
      textBaseline: "",
      save: () => recorded.push({ op: "save", strokeStyle: "", fillStyle: "", font: "", dash: [...currentDash], args: [] }),
      restore: () => recorded.push({ op: "restore", strokeStyle: "", fillStyle: "", font: "", dash: [...currentDash], args: [] }),
      beginPath: () => recorded.push({ op: "beginPath", strokeStyle: "", fillStyle: "", font: "", dash: [...currentDash], args: [] }),
      rect: (...args: unknown[]) => recorded.push({ op: "rect", strokeStyle: "", fillStyle: "", font: "", dash: [...currentDash], args }),
      clip: () => recorded.push({ op: "clip", strokeStyle: "", fillStyle: "", font: "", dash: [...currentDash], args: [] }),
      setLineDash: (dash: number[]) => {
        currentDash = [...dash];
        recorded.push({ op: "setLineDash", strokeStyle: "", fillStyle: "", font: "", dash: [...dash], args: [dash] });
      },
      moveTo: (x: number, y: number) =>
        recorded.push({ op: "moveTo", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args: [x, y] }),
      lineTo: (x: number, y: number) =>
        recorded.push({ op: "lineTo", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args: [x, y] }),
      stroke: () =>
        recorded.push({ op: "stroke", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args: [] }),
      fillRect: (...args: unknown[]) =>
        recorded.push({ op: "fillRect", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args }),
      strokeRect: (...args: unknown[]) =>
        recorded.push({ op: "strokeRect", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args }),
      fillText: (...args: unknown[]) =>
        recorded.push({ op: "fillText", strokeStyle: fakeCtx.strokeStyle, fillStyle: fakeCtx.fillStyle, font: fakeCtx.font, dash: [...currentDash], args }),
      measureText: (text: string) => ({ width: text.length * 6 }),
    };

    const renderer = primitive.paneViews()[0]!.renderer()!;
    renderer.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: unknown; mediaSize: { width: number; height: number } }) => void) =>
        cb({ context: fakeCtx, mediaSize: { width: 800, height: 400 } }),
    } as never);

    // Expect two BT_7H box fills with rgba(168, 85, 247, 0.2) and zero cyan (#06b6d4 / rgba(6, 182, 212...))
    const boxFills = recorded.filter((c) => c.op === "fillRect" && c.fillStyle === "rgba(168, 85, 247, 0.2)");
    expect(boxFills).toHaveLength(2);
    expect(recorded.some((c) => c.fillStyle.includes("6, 182, 212") || c.strokeStyle === "#06b6d4")).toBe(false);

    // Expect zero strokeRect for BT_7H boxes (#a855f7), while FVG box keeps its #10b981 strokeRect
    const bt7hStrokes = recorded.filter((c) => c.op === "strokeRect" && c.strokeStyle === "#a855f7");
    expect(bt7hStrokes).toHaveLength(0);
    const fvgStrokes = recorded.filter((c) => c.op === "strokeRect" && c.strokeStyle === "#10b981");
    expect(fvgStrokes).toHaveLength(1);

    // Expect two dashed 50% midpoint lines at yMid(5010)=160 and yMid(5027.5)=90
    const midMoveTos = recorded.filter((c) => c.op === "moveTo" && c.dash.length === 2 && c.strokeStyle === "#a855f7");
    expect(midMoveTos.map((c) => c.args[1])).toEqual([160, 90]);
    const midStrokes = recorded.filter((c) => c.op === "stroke" && c.dash.length === 2 && c.strokeStyle === "#a855f7");
    expect(midStrokes).toHaveLength(2);

    // Expect compact 8px monospace badges showing ONLY BT7H_L and BT7H_H (no [Agent]/[Preview]/(inv) clutter)
    const texts = recorded.filter((c) => c.op === "fillText").map((c) => ({ text: c.args[0], font: c.font }));
    expect(texts).toContainEqual({
      text: "BT7H_L",
      font: "8px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace",
    });
    expect(texts).toContainEqual({
      text: "BT7H_H",
      font: "8px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace",
    });
    expect(texts.some((t) => String(t.text).includes("[Agent]") && String(t.text).includes("BT7H"))).toBe(false);
    expect(texts.some((t) => String(t.text).includes("(inv)"))).toBe(false);
  });

  it("extends active BT_7H boxes to the latest loaded bar while keeping closed BT_7H boxes anchored", () => {
    /**
     * Contract: BacktestOverlayPrimitive.updateAllViews() stretches active BT_7H boxes
     * (invalidated !== true) to latestBarTime / latestBarX, while closed BT_7H boxes stay anchored at box.end_time.
     * Defect caught: Active BT_7H zones ending at stale indicator snapshot time instead of extending to latest bar.
     */
    const primitive = new BacktestOverlayPrimitive();
    const t0 = 1700000000;
    const t1 = 1700000900;
    const t2 = 1700001800;
    const t3 = 1700002700;
    const mockChart = {
      timeScale: () => ({
        timeToCoordinate: (t: number) => (t - t0) / 10 + 100,
        logicalToCoordinate: (l: number) => 100 + l * 30,
      }),
    };
    const mockSeries = {
      priceToCoordinate: (price: number) => (5050 - price) * 4,
    };

    primitive.attached({
      chart: mockChart as never,
      series: mockSeries as never,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setData({
      zones: [],
      tradeLines: [],
      showZones: false,
      showTradeLines: false,
      showAgentBoxes: true,
      replayPosition: null,
      bars: [makeBar(t0, 5000), makeBar(t1, 5010), makeBar(t2, 5015), makeBar(t3, 5020)],
      timeframeSec: 900,
      tickSize: 0.25,
      agentBoxes: [
        {
          kind: "bt7h_low",
          direction: "bullish",
          top: 5020,
          bottom: 5000,
          midpoint: 5010,
          start_time: t0,
          end_time: t1,
          invalidated: false,
          color: "#a855f7",
        },
        {
          kind: "bt7h_high",
          direction: "bearish",
          top: 5035,
          bottom: 5025,
          midpoint: 5030,
          start_time: t0,
          end_time: t1,
          invalidated: true,
          color: "#a855f7",
        },
      ],
    });

    const snap = primitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(2);
    // Active bt7h_low stretches to t3 -> (t3 - t0)/10 + 100 = 370
    expect(snap.projectedAgentBoxes[0]!.x2).toBe(370);
    // Closed bt7h_high stays anchored at t1 -> (t1 - t0)/10 + 100 = 190
    expect(snap.projectedAgentBoxes[1]!.x2).toBe(190);
  });

  it("shows header Closed BT7H toggle only for BT_7H panes, filters closed active/preview boxes, and extends on live WS bars", async () => {
    /**
     * Contract:
     * 1. ChartPane renders Closed BT7H: Off/On in header ONLY when pane has active bt7h indicator or bt7h_* preview.
     * 2. Closed bt7h boxes (active & preview) are filtered out while showClosedBt7h=false and shown when toggled true.
     * 3. Live WS bar updates immediately extend active bt7h right edge via applyLiveBarUpdate without waiting for indicator reload.
     * Defect caught: Closed BT_7H boxes leaking when toggle is Off, missing header toggle, or active BT_7H right edge lagging on live bars.
     */
    const t0 = 1700000000;
    const t1 = 1700000900;
    const t2 = 1700001800;
    const t3 = 1700002700;

    fetchBarsMock.mockResolvedValue(
      makeBarsResponse("CON.F.US.MES.H26", [makeBar(t0, 5000), makeBar(t1, 5010), makeBar(t2, 5015)]),
    );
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
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });

    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    };

    // 1. Non-BT_7H indicator -> header Closed BT7H toggle is absent
    useAgentStore.getState().reset();
    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|0" },
      indicatorsByPane: {
        "pane-1": [
          {
            indicator_id: "agent-ema-20",
            name: "EMA (20)",
            tier: "rule_spec",
            spec_digest: "dig-ema",
            confirmation_timing: "on_bar_close",
            repaint_allowed: false,
            applied_at_utc: t2,
            outputs: { lines: [], markers: [], boxes: [] },
          },
        ],
      },
    });

    const wsFake = createFakeWsClient();
    const coordinator = new PaneFetchCoordinator();
    const { rerender } = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(screen.queryByRole("button", { name: /Closed BT7H:/ })).toBeNull();

    // 2. Active BT_7H (1 active + 1 closed) + closed preview box -> header toggle appears, closed boxes filtered
    const activeLowBox = {
      kind: "bt7h_low" as const,
      direction: "bullish" as const,
      top: 5018,
      bottom: 5002,
      midpoint: 5010,
      start_time: t0,
      end_time: t1,
      invalidated: false,
      label: "BT7H_L",
      color: "#a855f7",
    };
    const closedHighBox = {
      kind: "bt7h_high" as const,
      direction: "bearish" as const,
      top: 5032,
      bottom: 5022,
      midpoint: 5027,
      start_time: t0,
      end_time: t1,
      invalidated: true,
      label: "BT7H_H",
      color: "#a855f7",
    };
    const bt7hInd = {
      indicator_id: "agent-bt7h",
      name: "BT_7H (405m POI)",
      tier: "rule_spec" as const,
      spec_digest: "dig-bt7h",
      confirmation_timing: "on_bar_close" as const,
      repaint_allowed: false,
      applied_at_utc: t2,
      outputs: {
        lines: [],
        markers: [],
        boxes: [activeLowBox, closedHighBox],
      },
    };
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 4,
      replay_cursor_time: null,
      indicators: [bt7hInd],
    });

    await act(async () => {
      useAgentStore.setState({
        indicatorsByPane: { "pane-1": [bt7hInd] },
        previewResult: {
          preview_token: "prev-bt7h",
          spec_digest: "dig-bt7h",
          tier: "rule_spec",
          workspace_id: "default",
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "15m",
          bar_count: 3,
          replay_cursor_time: null,
          lines: [],
          markers: [],
          boxes: [closedHighBox],
          drawing_candidates: [],
        },
        showPreview: true,
      });
      await Promise.resolve();
    });
    rerender(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );

    const headerToggle = screen.getByRole("button", { name: "Closed BT7H: Off" });
    expect(headerToggle.getAttribute("aria-pressed")).toBe("false");

    const btPrimitive = attachPrimitiveMock.mock.calls[1]![0] as BacktestOverlayPrimitive;
    let snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(1);
    expect(snap.projectedAgentBoxes[0]!.box.invalidated).toBe(false);
    // Stretches to t2 -> (t2 - t0)/10 + 100 = 280
    expect(snap.projectedAgentBoxes[0]!.x2).toBe(280);

    // 3. Emit live unclosed WS bar at t3 -> active BT_7H right edge immediately stretches to t3 (370)
    await act(async () => {
      wsFake.emitBarUpdate({
        type: "bar_update",
        contract_id: "CON.F.US.MES.H26",
        live_mode: false,
        timeframe: "15m",
        is_recovered_historical: false,
        recovery_tag: null,
        bar: makeBar(t3, 5022, false),
      });
      await Promise.resolve();
    });
    snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(1);
    expect(snap.projectedAgentBoxes[0]!.x2).toBe(370);
    // Unclosed bar must not have called fetchAgentIndicators yet
    expect(fetchAgentIndicatorsMock).not.toHaveBeenCalled();

    // 4. Click header Closed BT7H toggle -> flips On, reloads indicators, shows closed active + preview boxes anchored at t1 (190)
    await act(async () => {
      fireEvent.click(headerToggle);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(useAgentStore.getState().showClosedBt7h).toBe(true);
    expect(headerToggle.textContent).toBe("Closed BT7H: On");
    expect(headerToggle.getAttribute("aria-pressed")).toBe("true");
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledWith(
      { workspace_id: "default", pane_id: "pane-1", show_closed_bt7h: true },
      expect.any(AbortSignal),
    );
    snap = btPrimitive.getRenderSnapshot();
    expect(snap.projectedAgentBoxes).toHaveLength(3);
    expect(snap.projectedAgentBoxes[0]!.x2).toBe(370);
    expect(snap.projectedAgentBoxes[1]!.x2).toBe(190);
    expect(snap.projectedAgentBoxes[2]!.x2).toBe(190);
  });

  it("shows floating scroll-to-recent-bar button when scrolled left and supports click + Alt+Shift+ArrowRight", async () => {
    const t0 = 1700000000;
    const bars = [
      makeBar(t0, 5000),
      makeBar(t0 + 300, 5005),
      makeBar(t0 + 600, 5010),
      makeBar(t0 + 900, 5015),
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    const wsFake = createFakeWsClient();
    const coordinator = new PaneFetchCoordinator();
    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { rerender } = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
        isActive={true}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // At real-time right edge (scrollPosition === 0), button must be hidden.
    expect(screen.queryByRole("button", { name: "Scroll to the most recent bar" })).toBeNull();

    // Scroll left into history -> button becomes visible with TradingView tooltip/label.
    scrollPositionMock.mockReturnValue(-6);
    act(() => {
      for (const h of visibleRangeHandlers) {
        h({ from: t0, to: t0 + 300 });
      }
    });
    const scrollBtn = screen.getByRole("button", { name: "Scroll to the most recent bar" });
    expect(scrollBtn.getAttribute("title")).toBe("Scroll to the most recent bar (Alt+Shift+→)");
    expect(scrollBtn.textContent).toBe("»");

    // Manual scroll back to the right edge hides the button automatically without clicking.
    scrollPositionMock.mockReturnValue(0);
    act(() => {
      for (const h of visibleRangeHandlers) {
        h({ from: t0 + 300, to: t0 + 900 });
      }
    });
    expect(screen.queryByRole("button", { name: "Scroll to the most recent bar" })).toBeNull();

    // Scroll left again, then verify scalesPlacement ("left" -> "right") updates right inset without resize.
    scrollPositionMock.mockReturnValue(-6);
    leftPriceScaleWidthMock.mockReturnValue(72);
    timeScaleWidthMock.mockReturnValue(528);
    const leftScaleSettings = cloneChartSettings(useChartSettingsStore.getState().settings);
    leftScaleSettings.scales.scalesPlacement = "left";
    act(() => {
      useChartSettingsStore.getState().updateSettings(leftScaleSettings);
      for (const h of visibleRangeHandlers) {
        h({ from: t0, to: t0 + 300 });
      }
    });
    expect(
      (screen.getByRole("button", { name: "Scroll to the most recent bar" }) as HTMLElement).style
        .right,
    ).toBe("12px");

    leftPriceScaleWidthMock.mockReturnValue(0);
    timeScaleWidthMock.mockReturnValue(528);
    const rightScaleSettings = cloneChartSettings(useChartSettingsStore.getState().settings);
    rightScaleSettings.scales.scalesPlacement = "right";
    act(() => {
      useChartSettingsStore.getState().updateSettings(rightScaleSettings);
    });
    const scrollBtnAfterScaleChange = screen.getByRole("button", {
      name: "Scroll to the most recent bar",
    }) as HTMLElement;
    expect(scrollBtnAfterScaleChange.style.right).toBe("84px");

    // Clicking calls scrollToRealTime(), and when timeScale returns to right edge it hides the button.
    scrollToRealTimeMock.mockImplementation(() => {
      scrollPositionMock.mockReturnValue(0);
    });
    fireEvent.click(scrollBtnAfterScaleChange);
    expect(scrollToRealTimeMock).toHaveBeenCalledTimes(1);
    act(() => {
      for (const h of visibleRangeHandlers) {
        h({ from: t0 + 300, to: t0 + 900 });
      }
    });
    expect(screen.queryByRole("button", { name: "Scroll to the most recent bar" })).toBeNull();

    // Fallback when scrollPosition() is unavailable: logicalRange.to < bars.length - 1 shows button.
    scrollPositionImpl = undefined;
    getVisibleLogicalRangeMock.mockReturnValue({ from: 0, to: 1.5 });
    act(() => {
      for (const h of visibleLogicalRangeHandlers) {
        h({ from: 0, to: 1.5 });
      }
    });
    expect(screen.getByRole("button", { name: "Scroll to the most recent bar" })).toBeTruthy();

    // Alt+Shift+ArrowRight while focus is inside an input must be ignored.
    const lookbackInput = screen.getByLabelText("pane-1 lookback days");
    fireEvent.keyDown(lookbackInput, {
      key: "ArrowRight",
      altKey: true,
      shiftKey: true,
    });
    expect(scrollToRealTimeMock).toHaveBeenCalledTimes(1);

    // Alt+Shift+ArrowRight on active pane calls scrollToRealTime(), and range update at right edge hides button.
    scrollToRealTimeMock.mockImplementation(() => {
      getVisibleLogicalRangeMock.mockReturnValue({ from: 0, to: 3 });
    });
    fireEvent.keyDown(window, {
      key: "ArrowRight",
      altKey: true,
      shiftKey: true,
    });
    expect(scrollToRealTimeMock).toHaveBeenCalledTimes(2);
    act(() => {
      for (const h of visibleLogicalRangeHandlers) {
        h({ from: 0, to: 3 });
      }
    });
    expect(screen.queryByRole("button", { name: "Scroll to the most recent bar" })).toBeNull();

    // Inactive pane ignores Alt+Shift+ArrowRight.
    rerender(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
        isActive={false}
      />,
    );
    fireEvent.keyDown(window, {
      key: "ArrowRight",
      altKey: true,
      shiftKey: true,
    });
    expect(scrollToRealTimeMock).toHaveBeenCalledTimes(2);
  });

  it("renders future crosshair timestamp badge on time axis and hides when leaving future margin", async () => {
    const t0 = 1700000000;
    const bars = [
      makeBar(t0, 5000),
      makeBar(t0 + 300, 5005),
      makeBar(t0 + 600, 5010),
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    const wsFake = createFakeWsClient();
    const coordinator = new PaneFetchCoordinator();
    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { container } = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Logical indices: 0->x=100, 1->x=130, 2->x=160 (last bar t0+600).
    // Hovering at x=220 (logical=4, i.e., 2 bars = 600s after t0+600 -> 1700001200 = 2023-11-14 17:33 NY).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 220, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    const badge = container.querySelector(".chart-pane__future-time-badge") as HTMLElement | null;
    expect(badge).not.toBeNull();
    expect(badge?.textContent).toBe("2023-11-14 17:33");
    expect(badge?.style.left).toBe("220px");

    // Long formatted label (day-of-week + seconds + 12h AM/PM) updates text and clamps inside [0, 530].
    const nextSettings = cloneChartSettings(useChartSettingsStore.getState().settings);
    nextSettings.scales.timeHoursFormat = "12h";
    nextSettings.scales.dayOfWeekOnLabels = true;
    nextSettings.scales.showSeconds = true;
    act(() => {
      useChartSettingsStore.getState().updateSettings(nextSettings);
    });
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 220, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    const longBadge = container.querySelector(
      ".chart-pane__future-time-badge",
    ) as HTMLElement | null;
    expect(longBadge?.textContent).toBe("Tue 2023-11-14 05:33:20 PM");

    // Hovering near the right plot edge with a wide 220px badge clamps both edges strictly inside [0, 530].
    const origOffsetWidth = Object.getOwnPropertyDescriptor(HTMLElement.prototype, "offsetWidth");
    Object.defineProperty(HTMLElement.prototype, "offsetWidth", {
      configurable: true,
      get() {
        return this.classList?.contains("chart-pane__future-time-badge") ? 220 : 0;
      },
    });
    try {
      act(() => {
        for (const h of crosshairMoveHandlers) {
          h({ point: { x: 525, y: 80 }, time: undefined, seriesData: new Map() });
        }
      });
      const clampedBadge = container.querySelector(
        ".chart-pane__future-time-badge",
      ) as HTMLElement | null;
      expect(clampedBadge).not.toBeNull();
      const clampedLeft = Number.parseFloat(clampedBadge!.style.left);
      expect(clampedLeft - 110).toBeGreaterThanOrEqual(0);
      expect(clampedLeft + 110).toBeLessThanOrEqual(530);
    } finally {
      if (origOffsetWidth !== undefined) {
        Object.defineProperty(HTMLElement.prototype, "offsetWidth", origOffsetWidth);
      } else {
        delete (HTMLElement.prototype as { offsetWidth?: number }).offsetWidth;
      }
    }

    // Moving onto an existing bar (param.time defined) hides the badge immediately.
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 160, y: 80 }, time: t0 + 600, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")).toBeNull();

    // Hovering left of the last bar (x=70 -> logical=-1 < lastBar) stays hidden.
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 70, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")).toBeNull();

    // Re-show in future margin, then hide when pointer leaves chart (point === undefined).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 220, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")).not.toBeNull();
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: undefined, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")).toBeNull();
  });

  it("snaps fractional future crosshair hover positions to exact timeframe boundaries in ChartPane", async () => {
    /**
     * Contract: Hovering at fractional pixel positions in the future whitespace margin
     * must snap the displayed future crosshair badge timestamp to exact bar boundaries
     * of the active pane's timeframe (>= 1 bar ahead of lastBarTime) with zero mid-bar minutes.
     * Defect caught: Unsnapped xToTime extrapolation showing odd mid-bar minutes (e.g. 17:33
     * or 17:26 on 5m, 09:52 on 15m) when hovering between bar slots in the future margin.
     */
    const t5m0 = 1700000100; // 2023-11-14 17:15:00 NY
    const bars5m = [
      makeBar(t5m0, 5000),
      makeBar(t5m0 + 300, 5005),
      makeBar(t5m0 + 600, 5010), // 17:25:00 NY
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars5m));
    const wsFake = createFakeWsClient();
    const coordinator = new PaneFetchCoordinator();
    const pane5m: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const { container, rerender } = render(
      <ChartPane
        pane={pane5m}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // x=208 -> logical=3.6 (+1.6 bars = +480s -> raw 17:33:00), must snap to +2 bars (17:35).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 208, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")?.textContent).toBe(
      "2023-11-14 17:35",
    );

    // x=202 -> logical=3.4 (+1.4 bars = +420s -> raw 17:32:00), must round to +1 bar (17:30), NOT +2 (Math.ceil).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 202, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")?.textContent).toBe(
      "2023-11-14 17:30",
    );

    // x=166 -> logical=2.2 (+0.2 bars = +60s -> raw 17:26:00), must clamp to >= 1 bar ahead (17:30).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 166, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")?.textContent).toBe(
      "2023-11-14 17:30",
    );

    // Switch to 15m aligned bars (09:00, 09:15, 09:30 NY on 2023-11-15).
    const t15m0 = 1700056800; // 2023-11-15 09:00:00 NY
    const bars15m = [
      makeBar(t15m0, 5020),
      makeBar(t15m0 + 900, 5025),
      makeBar(t15m0 + 1800, 5030), // 09:30:00 NY
    ];
    fetchBarsMock.mockResolvedValue({
      ...makeBarsResponse("CON.F.US.MES.H26", bars15m),
      timeframe: "15m",
    });
    const pane15m: PaneConfig = { ...pane5m, timeframe: "15m" };
    rerender(
      <ChartPane
        pane={pane15m}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // x=205 -> logical=3.5 (+1.5 bars = +1350s -> raw 09:52:30), must snap to +2 bars (10:00).
    act(() => {
      for (const h of crosshairMoveHandlers) {
        h({ point: { x: 205, y: 80 }, time: undefined, seriesData: new Map() });
      }
    });
    expect(container.querySelector(".chart-pane__future-time-badge")?.textContent).toBe(
      "2023-11-15 10:00",
    );
  });

  it("snapFutureCrosshairTime snaps across 5m, 15m, 1h, and 135m timeframes and rejects non-future or invalid inputs", () => {
    /**
     * Contract: snapFutureCrosshairTime returns null for non-finite inputs, tfSec <= 0,
     * or extrapolatedTime <= lastBarTime; otherwise it snaps strictly >= 1 timeframe
     * step ahead of lastBarTime using nearest-step rounding.
     * Defect caught: Snapping backwards onto lastBarTime for small positive offsets,
     * accepting non-finite/non-positive timeframe inputs, or drifting off CME session-anchored
     * bar phases such as 135m (18:00 -> 20:15 -> 22:30 NY).
     */
    // Invalid & non-future guards
    expect(snapFutureCrosshairTime(1700000700, 1700000700, 300)).toBeNull();
    expect(snapFutureCrosshairTime(1700000400, 1700000700, 300)).toBeNull();
    expect(snapFutureCrosshairTime(1700001000, 1700000700, 0)).toBeNull();
    expect(snapFutureCrosshairTime(1700001000, 1700000700, -300)).toBeNull();
    expect(snapFutureCrosshairTime(Number.NaN, 1700000700, 300)).toBeNull();
    expect(snapFutureCrosshairTime(1700001000, Number.POSITIVE_INFINITY, 300)).toBeNull();
    expect(snapFutureCrosshairTime(1700001000, 1700000700, Number.NaN)).toBeNull();

    // 5m (300s): 17:25:00 NY = 1700000700
    // +1s -> clamps to +1 bar (17:30:00 = 1700001000); +449s (~1.497 bars) -> +1 bar; +450s (1.5 bars) -> +2 bars (17:35:00 = 1700001300)
    expect(snapFutureCrosshairTime(1700000701, 1700000700, 300)).toBe(1700001000);
    expect(snapFutureCrosshairTime(1700001149, 1700000700, 300)).toBe(1700001000);
    expect(snapFutureCrosshairTime(1700001150, 1700000700, 300)).toBe(1700001300);

    // 15m (900s): 09:30:00 NY = 1700058600 -> +1100s (~1.22 bars) -> 09:45:00 (1700059500); +1350s (1.5 bars) -> 10:00:00 (1700060400)
    expect(snapFutureCrosshairTime(1700059700, 1700058600, 900)).toBe(1700059500);
    expect(snapFutureCrosshairTime(1700059950, 1700058600, 900)).toBe(1700060400);

    // 1h (3600s): 10:00:00 NY = 1700060400 -> +2700s (0.75 bars) -> 11:00:00 (1700064000); +9000s (2.5 bars) -> 13:00:00 (1700071200)
    expect(snapFutureCrosshairTime(1700063100, 1700060400, 3600)).toBe(1700064000);
    expect(snapFutureCrosshairTime(1700069400, 1700060400, 3600)).toBe(1700071200);

    // 135m (8100s) CME Globex session open 18:00:00 NY = 1700002800 (23:00 UTC)
    // +1000s -> 20:15:00 NY (1700010900); +12150s (1.5 bars) -> 22:30:00 NY (1700019000)
    expect(snapFutureCrosshairTime(1700003800, 1700002800, 8100)).toBe(1700010900);
    expect(snapFutureCrosshairTime(1700014950, 1700002800, 8100)).toBe(1700019000);
  });

  it("supports Shift+Click quick measure in cursor mode, Escape cancellation, and respects rebound/unbound measure shortcut", async () => {
    /**
     * Contract: When activeTool === "cursor" and chartSettings.shortcuts.measure is "Shift+Click",
     * Shift+Click inside the plot initiates a "measure" draft that completes on 2nd click or
     * drag-release without switching activeTool away from "cursor", cancels cleanly on Escape,
     * and does NOT trigger when measure is rebound away from "Shift+Click" or unbound ("").
     * Also verifies Escape while recording inside ChartSettingsDialog does not close ChartPane's dialog.
     * Defect caught: Shift+Click failing to start/complete quick measure, firing after rebind,
     * or ChartPane's window Escape handler closing ChartSettingsDialog during shortcut recording.
     */
    const bars = [
      { time: 1700000000, open: 5000, high: 5012, low: 4996, close: 5005, volume: 25, is_closed: true },
      { time: 1700000300, open: 5005, high: 5020, low: 5002, close: 5015, volume: 30, is_closed: true },
    ];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchDrawingsMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [],
    });
    postDrawingCommandMock.mockResolvedValue({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
      scope_revision: 2,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["meas-1"],
      drawings: [],
    });

    useDrawingStore.getState().setMagnetEnabled(false);
    useDrawingStore.getState().setActiveTool("cursor");

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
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
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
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

    // 1. Two-click Shift+Click quick measure across separate React render cycles
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
        shiftKey: true,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();

    await act(async () => {
      fireEvent.pointerMove(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
      fireEvent.pointerDown(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "measure",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000300, price: 5010 },
          ],
        },
      },
    });
    expect(useDrawingStore.getState().activeTool).toBe("cursor");

    // 2. Drag-to-place Shift+Click quick measure
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
        shiftKey: true,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
        shiftKey: true,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "measure",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000300, price: 5010 },
          ],
        },
      },
    });
    expect(useDrawingStore.getState().activeTool).toBe("cursor");

    // 3. Escape cancels an open Shift+Click measure draft without creating a drawing
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
        shiftKey: true,
      });
      fireEvent.keyDown(window, { key: "Escape" });
      // Subsequent click must NOT finalize a cancelled measure draft
      fireEvent.pointerDown(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 5,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    expect(useDrawingStore.getState().activeTool).toBe("cursor");

    // 4. Rebinding measure away from "Shift+Click" or unbinding ("") disables Shift+Click quick measure
    const rebound = cloneChartSettings(useChartSettingsStore.getState().settings);
    rebound.shortcuts.measure = "Shift+Q";
    act(() => {
      useChartSettingsStore.getState().updateSettings(rebound);
    });
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 6,
        shiftKey: true,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 6,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 6,
        shiftKey: true,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);

    const unbound = cloneChartSettings(useChartSettingsStore.getState().settings);
    unbound.shortcuts.measure = "";
    act(() => {
      useChartSettingsStore.getState().updateSettings(unbound);
    });
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 7,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 100,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 7,
        shiftKey: true,
      });
      fireEvent.pointerDown(canvas, {
        clientX: 130,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 8,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);

    // 5. Opening ChartSettingsDialog inside ChartPane and pressing Escape while recording keeps dialog open
    act(() => {
      fireEvent.contextMenu(canvas, { clientX: 200, clientY: 200 });
    });
    act(() => {
      fireEvent.click(screen.getByRole("menuitem", { name: "Settings..." }));
    });
    expect(screen.getByRole("dialog", { name: "Chart settings" })).toBeTruthy();
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Shortcut key" }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Shortcut for Trendline" }));
    });
    act(() => {
      fireEvent.keyDown(window, { key: "Escape" });
    });
    expect(screen.getByRole("dialog", { name: "Chart settings" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Shortcut for Trendline" }).textContent).toBe("Shift+T");
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    });

    // 6. Guard against in-flight scope mutation (scopeState.mutating === true)
    const restored = cloneChartSettings(useChartSettingsStore.getState().settings);
    restored.shortcuts.measure = "Shift+Click";
    act(() => {
      useChartSettingsStore.getState().updateSettings(restored);
    });
    const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");
    const seededDrawing: DrawingRecord = {
      id: "d-lock-guard",
      revision: 1,
      type: "trendline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5030 },
          { role: "end", time: 1700000300, price: 5030 },
        ],
      },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    act(() => {
      useDrawingStore.setState((state) => ({
        scopes: {
          ...state.scopes,
          [scopeKey]: {
            symbol: "MES",
            contractId: "CON.F.US.MES.H26",
            paneId: "pane-1",
            initialized: true,
            drawings: [seededDrawing],
            scopeRevision: 1,
            mutationEpoch: 0,
            canUndo: false,
            canRedo: false,
            loading: false,
            mutating: true,
            error: null,
          },
        },
        selectedByScope: {
          ...state.selectedByScope,
          [scopeKey]: "d-lock-guard",
        },
      }));
    });

    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 200,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 9,
        shiftKey: true,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 240,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 9,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 240,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 9,
        shiftKey: true,
      });
      await Promise.resolve();
    });
    expect(useDrawingStore.getState().selectedByScope[scopeKey]).toBe("d-lock-guard");
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);

    // Once mutating clears, Shift+Click starts & completes quick measure cleanly
    act(() => {
      useDrawingStore.setState((state) => ({
        scopes: {
          ...state.scopes,
          [scopeKey]: {
            ...state.scopes[scopeKey]!,
            mutating: false,
          },
        },
      }));
    });
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 200,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 10,
        shiftKey: true,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 240,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 10,
        shiftKey: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 240,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 10,
        shiftKey: true,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(3);
    expect(useDrawingStore.getState().selectedByScope[scopeKey]).toBeNull();

    // 7. Left price scale bounds (leftWidth = 50, plotWidth = 550): x=20 on left scale is ignored, x=570 inside plot succeeds
    leftPriceScaleWidthMock.mockReturnValue(50);
    timeScaleWidthMock.mockReturnValue(550);
    try {
      await act(async () => {
        fireEvent.pointerDown(canvas, {
          clientX: 20,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 11,
          shiftKey: true,
        });
        fireEvent.pointerMove(canvas, {
          clientX: 35,
          clientY: 160,
          button: 0,
          pointerType: "mouse",
          pointerId: 11,
          shiftKey: true,
        });
        fireEvent.pointerUp(canvas, {
          clientX: 35,
          clientY: 160,
          button: 0,
          pointerType: "mouse",
          pointerId: 11,
          shiftKey: true,
        });
        await Promise.resolve();
      });
      expect(postDrawingCommandMock).toHaveBeenCalledTimes(3);

      await act(async () => {
        fireEvent.pointerDown(canvas, {
          clientX: 570,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 12,
          shiftKey: true,
        });
        fireEvent.pointerMove(canvas, {
          clientX: 590,
          clientY: 160,
          button: 0,
          pointerType: "mouse",
          pointerId: 12,
          shiftKey: true,
        });
        fireEvent.pointerUp(canvas, {
          clientX: 590,
          clientY: 160,
          button: 0,
          pointerType: "mouse",
          pointerId: 12,
          shiftKey: true,
        });
        await Promise.resolve();
      });
      expect(postDrawingCommandMock).toHaveBeenCalledTimes(4);
      expect(postDrawingCommandMock.mock.calls[3]![1]).toMatchObject({
        action: "create",
        drawing: {
          type: "measure",
          coordinates: {
            anchors: [
              { role: "start", time: 1700004200, price: 5000 },
              { role: "end", time: 1700004400, price: 5010 },
            ],
          },
        },
      });

      // Double-click hit-tests with plotX = px - leftWidth (trendline spans plotX [100, 130] at y=80)
      act(() => {
        useDrawingStore.setState((state) => ({
          scopes: {
            ...state.scopes,
            [scopeKey]: {
              ...state.scopes[scopeKey]!,
              drawings: [seededDrawing],
            },
          },
        }));
      });
      act(() => {
        fireEvent.dblClick(canvas, { clientX: 110, clientY: 80 });
      });
      expect(screen.queryByRole("dialog", { name: "Drawing settings" })).toBeNull();
      act(() => {
        fireEvent.dblClick(canvas, { clientX: 165, clientY: 80 });
      });
      expect(screen.getByRole("dialog", { name: "Drawing settings" })).toBeTruthy();
    } finally {
      leftPriceScaleWidthMock.mockReturnValue(0);
      timeScaleWidthMock.mockReturnValue(530);
    }
  });

  it("aligns candleSeries priceScaleId & minimumWidth=68, enforces BarCountdownPrimitive mutual exclusion, and drives bounded reopen refresh", async () => {
    /**
     * Contract (WP1 / DR-001 / DR-002):
     * - candleSeries priceScaleId matches scalesPlacement ('left' vs 'right' for right/both) while
     *   volumeSeries keeps ''; rightPriceScale/leftPriceScale enforce minimumWidth: 68.
     * - Live open clock attaches BarCountdownPrimitive and disables native lastValueVisible;
     *   toggling showCountdown, lastPriceLabelVisible=false, Replay, or silent close restores mutual exclusion.
     * - Recovered historical / closed WS updates ignore clock; crossing next_session_open_utc runs
     *   bounded [1500, 3000, 6000]ms reopen retries cancelled by a later live WS open clock.
     * Defect caught: Overlapping/missing price labels, wrong left/right scale ownership, or unbounded reopen polling.
     */
    vi.useFakeTimers();
    let monoMs = 1000;
    vi.spyOn(performance, "now").mockImplementation(() => monoMs);
    const rafQueue: Array<FrameRequestCallback> = [];
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      rafQueue.push(cb);
      return rafQueue.length;
    });
    vi.stubGlobal("cancelAnimationFrame", vi.fn());

    try {
      const barTime = 1765221300;
      const sessionClose = 1765231200;
      const nextOpen = 1765234800;
      const serverStartSec = sessionClose - 10;

      fetchBarsMock.mockResolvedValue({
        ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, false)]),
        timeframe: "405m",
        clock: {
          server_now_utc: serverStartSec,
          server_now_ms: serverStartSec * 1000,
          market_open: true,
          active_bar_open_utc: barTime,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
      });

      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const pane: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "405m",
        live_mode: false,
        playback_mode: "live",
      };

      const { unmount } = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      // Scale alignment + minimumWidth: 68 while volumeSeries keeps ""
      expect(applyOptionsMock).toHaveBeenCalledWith(
        expect.objectContaining({
          rightPriceScale: expect.objectContaining({ minimumWidth: 68 }),
          leftPriceScale: expect.objectContaining({ minimumWidth: 68 }),
        }),
      );
      const countdownPrim = attachPrimitiveMock.mock.calls
        .map((call) => call[0])
        .find((prim): prim is BarCountdownPrimitive => prim instanceof BarCountdownPrimitive);
      expect(countdownPrim).toBeDefined();
      expect(countdownPrim?.isBadgeVisible()).toBe(true);
      expect(candleApplyOptionsMock).toHaveBeenCalledWith(
        expect.objectContaining({
          priceScaleId: "right",
        }),
      );
      expect(candleApplyOptionsMock).toHaveBeenLastCalledWith({
        lastValueVisible: false,
      });

      // Switching scalesPlacement to left moves candleSeries to "left" while keeping volumeSeries on ""
      act(() => {
        useChartSettingsStore.getState().updateSettings({
          ...useChartSettingsStore.getState().settings,
          scales: {
            ...useChartSettingsStore.getState().settings.scales,
            scalesPlacement: "left",
          },
        });
      });
      expect(candleApplyOptionsMock).toHaveBeenLastCalledWith(
        expect.objectContaining({
          priceScaleId: "left",
        }),
      );

      // Toggling showCountdown off restores native lastValueVisible=true and hides custom pill
      act(() => {
        useChartSettingsStore.getState().updateSettings({
          ...useChartSettingsStore.getState().settings,
          scales: {
            ...useChartSettingsStore.getState().settings.scales,
            showCountdown: false,
          },
        });
      });
      expect(countdownPrim?.isBadgeVisible()).toBe(false);
      expect(candleApplyOptionsMock).toHaveBeenLastCalledWith(
        expect.objectContaining({
          lastValueVisible: true,
        }),
      );

      // Re-enable showCountdown, then set lastPriceLabelVisible=false -> both hidden
      act(() => {
        useChartSettingsStore.getState().updateSettings({
          ...useChartSettingsStore.getState().settings,
          scales: {
            ...useChartSettingsStore.getState().settings.scales,
            showCountdown: true,
            lastPriceLabelVisible: false,
          },
        });
      });
      expect(countdownPrim?.isBadgeVisible()).toBe(false);
      expect(candleApplyOptionsMock).toHaveBeenLastCalledWith(
        expect.objectContaining({
          lastValueVisible: false,
        }),
      );

      // Restore lastPriceLabelVisible=true -> custom pill active again
      act(() => {
        useChartSettingsStore.getState().updateSettings({
          ...useChartSettingsStore.getState().settings,
          scales: {
            ...useChartSettingsStore.getState().settings.scales,
            lastPriceLabelVisible: true,
          },
        });
      });
      expect(countdownPrim?.isBadgeVisible()).toBe(true);

      // Silent close via rAF clock tick at session_close_utc -> hides pill & restores native label
      const flushRaf = async (nextMonoMs: number) => {
        monoMs = nextMonoMs;
        const pending = [...rafQueue];
        rafQueue.length = 0;
        for (const cb of pending) {
          cb(monoMs);
        }
        await Promise.resolve();
      };

      await act(async () => {
        await flushRaf(1000 + 10_000);
      });
      expect(countdownPrim?.isBadgeVisible()).toBe(false);
      expect(candleApplyOptionsMock).toHaveBeenLastCalledWith(
        expect.objectContaining({
          lastValueVisible: true,
        }),
      );

      // Cross next_session_open_utc -> triggers initial reopen snapshot + bounded retries [1500, 3000]
      fetchBarsMock.mockClear();
      fetchBarsMock.mockResolvedValue({
        ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
        timeframe: "405m",
        clock: {
          server_now_utc: nextOpen,
          server_now_ms: nextOpen * 1000,
          market_open: false,
          active_bar_open_utc: null,
          active_bar_close_utc: null,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
      });
      await act(async () => {
        await flushRaf(1000 + (nextOpen - serverStartSec) * 1000);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);

      // 1500ms retry fires
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(2);

      // Live WS open bar cancels remaining reopen retries (3000ms timer never fires!)
      act(() => {
        fakeWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(nextOpen, 5960, false),
          clock: {
            server_now_utc: nextOpen + 2,
            server_now_ms: (nextOpen + 2) * 1000,
            market_open: true,
            active_bar_open_utc: nextOpen,
            active_bar_close_utc: nextOpen + 24300,
            session_close_utc: nextOpen + 82800,
            next_session_open_utc: nextOpen + 86400,
          },
        });
      });
      expect(countdownPrim?.isBadgeVisible()).toBe(true);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(2);

      unmount();

      // P1-007: Silent WS + all-closed/error reopen responses cap total attempts at 3 (1 initial + [1500, 3000])
      fetchBarsMock.mockClear();
      let p7ClockNow = nextOpen - 10;
      fetchBarsMock.mockImplementation(async () => ({
        ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
        timeframe: "405m",
        clock: {
          server_now_utc: p7ClockNow,
          server_now_ms: p7ClockNow * 1000,
          market_open: false,
          active_bar_open_utc: null,
          active_bar_close_utc: null,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
      }));
      const p7Ws = createFakeWsClient();
      const p7View = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={p7Ws.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);
      fetchBarsMock.mockClear();
      p7ClockNow = nextOpen;

      await act(async () => {
        await flushRaf(monoMs + 10_000);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1); // attempt 1 (initial)

      fetchBarsMock.mockRejectedValueOnce(new Error("transient-reopen-err"));
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(2); // attempt 2 (1500ms)

      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(3); // attempt 3 (3000ms)

      // No 4th attempt (e.g. 6000ms never fires)
      await act(async () => {
        await vi.advanceTimersByTimeAsync(15_000);
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(3);
      p7View.unmount();

      // P1-003: A -> B -> A on same socket rejects delayed frame captured from old A1 subscription
      const p3Ws = createFakeWsClient();
      const capturedOnBarListeners: Array<(msg: WsBarUpdateMessage) => void> = [];
      const origOnBarUpdate = p3Ws.client.onBarUpdate.bind(p3Ws.client);
      p3Ws.client.onBarUpdate = (cb) => {
        capturedOnBarListeners.push(cb);
        return origOnBarUpdate(cb);
      };
      const barA = 1765221300;
      const barB = 1765224000;
      fetchBarsMock.mockImplementation(async (params) => ({
        ...makeBarsResponse(
          params.contract_id,
          [makeBar(params.contract_id === "CON.F.US.MES.Z26" ? barA : barB, 5950, false)],
        ),
        timeframe: params.timeframe,
      }));
      const p3Coord = new PaneFetchCoordinator();
      const p3View = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={p3Ws.client}
          coordinator={p3Coord}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      const staleListenerA1 = capturedOnBarListeners[0]!;
      // Switch A -> B -> A
      p3View.rerender(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MNQ.Z26"
          activeFeedLive={false}
          wsClient={p3Ws.client}
          coordinator={p3Coord}
        />,
      );
      await act(async () => {
        await Promise.resolve();
      });
      p3View.rerender(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={p3Ws.client}
          coordinator={p3Coord}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      attachPrimitiveMock.mockClear();
      // Delayed frame delivered to stale A1 callback is rejected by capturedClockSubGen
      act(() => {
        staleListenerA1({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(barA, 5955, false),
          clock: {
            server_now_utc: barA + 10,
            server_now_ms: (barA + 10) * 1000,
            market_open: true,
            active_bar_open_utc: barA,
            active_bar_close_utc: sessionClose,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        });
      });
      const p3Prims = attachPrimitiveMock.mock.calls
        .map((c) => c[0])
        .filter((p): p is BarCountdownPrimitive => p instanceof BarCountdownPrimitive);
      expect(p3Prims).toHaveLength(0);
      p3View.unmount();

      // P1-004 & P2-02: Buffered WS live open clock while /api/bars is in-flight survives older closed HTTP snapshot
      const p4Deferred = createDeferred<BarsResponse>();
      fetchBarsMock.mockReset();
      fetchBarsMock.mockReturnValueOnce(p4Deferred.promise);
      const p4Ws = createFakeWsClient();
      attachPrimitiveMock.mockClear();
      const p4View = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={p4Ws.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      // Deliver live WS open bar + clock while HTTP snapshot is still pending
      act(() => {
        p4Ws.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(nextOpen, 5970, false),
          clock: {
            server_now_utc: nextOpen + 2,
            server_now_ms: (nextOpen + 2) * 1000,
            market_open: true,
            active_bar_open_utc: nextOpen,
            active_bar_close_utc: nextOpen + 24300,
            session_close_utc: nextOpen + 82800,
            next_session_open_utc: nextOpen + 86400,
          },
        });
      });
      // Resolve HTTP snapshot with older closed clock -> buffered live WS open clock wins immediately
      await act(async () => {
        p4Deferred.resolve({
          ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
          timeframe: "405m",
          clock: {
            server_now_utc: nextOpen - 1,
            server_now_ms: (nextOpen - 1) * 1000,
            market_open: false,
            active_bar_open_utc: null,
            active_bar_close_utc: null,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        });
        await Promise.resolve();
        await Promise.resolve();
      });
      const p4Prim = attachPrimitiveMock.mock.calls
        .map((c) => c[0])
        .find((p): p is BarCountdownPrimitive => p instanceof BarCountdownPrimitive);
      expect(p4Prim).toBeDefined();
      expect(p4Prim?.isBadgeVisible()).toBe(true);
      p4View.unmount();

      // P1-003 (Round 2): HTTP-only timeframe (30m) keeps valid HTTP snapshot clock when initial WS "connected" fires
      fetchBarsMock.mockReset();
      fetchBarsMock.mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, false)]),
        timeframe: "30m",
        clock: {
          server_now_utc: serverStartSec,
          server_now_ms: serverStartSec * 1000,
          market_open: true,
          active_bar_open_utc: barTime,
          active_bar_close_utc: barTime + 1800,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
      });
      const p30Ws = createFakeWsClient();
      attachPrimitiveMock.mockClear();
      const p30View = render(
        <ChartPane
          pane={{ ...pane, pane_id: "pane-30m", timeframe: "30m" }}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={p30Ws.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      const p30Prim = attachPrimitiveMock.mock.calls
        .map((c) => c[0])
        .find((p): p is BarCountdownPrimitive => p instanceof BarCountdownPrimitive);
      expect(p30Prim).toBeDefined();
      expect(p30Prim?.isBadgeVisible()).toBe(true);
      act(() => {
        p30Ws.emitConnectionState("connected");
      });
      expect(p30Prim?.isBadgeVisible()).toBe(true);
      p30View.unmount();

      // P1-002 / P2-04 (Round 2): Reopen HTTP fetchBars failure after live WS open bar+clock still activates countdown immediately
      const reopenErrDeferred = createDeferred<BarsResponse>();
      fetchBarsMock.mockReset();
      fetchBarsMock
        .mockResolvedValueOnce({
          ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
          timeframe: "405m",
          clock: {
            server_now_utc: nextOpen - 10,
            server_now_ms: (nextOpen - 10) * 1000,
            market_open: false,
            active_bar_open_utc: null,
            active_bar_close_utc: null,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        })
        .mockReturnValueOnce(reopenErrDeferred.promise);
      const pReopenErrWs = createFakeWsClient();
      attachPrimitiveMock.mockClear();
      const pReopenErrView = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={pReopenErrWs.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      fetchBarsMock.mockClear();
      // Trigger reopen snapshot (in-flight)
      await act(async () => {
        await flushRaf(monoMs + 10_000);
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);
      // Emit live WS open bar + clock while reopen HTTP fetchBars is still in-flight
      act(() => {
        pReopenErrWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(nextOpen, 5980, false),
          clock: {
            server_now_utc: nextOpen + 2,
            server_now_ms: (nextOpen + 2) * 1000,
            market_open: true,
            active_bar_open_utc: nextOpen,
            active_bar_close_utc: nextOpen + 24300,
            session_close_utc: nextOpen + 82800,
            next_session_open_utc: nextOpen + 86400,
          },
        });
      });
      // Reject reopen HTTP fetchBars -> buffered WS clock still activates countdown immediately and stops retries
      await act(async () => {
        reopenErrDeferred.reject(new Error("transient reopen error"));
        await Promise.resolve();
        await Promise.resolve();
      });
      const pReopenErrPrim = attachPrimitiveMock.mock.calls
        .map((c) => c[0])
        .find((p): p is BarCountdownPrimitive => p instanceof BarCountdownPrimitive);
      expect(pReopenErrPrim).toBeDefined();
      expect(pReopenErrPrim?.isBadgeVisible()).toBe(true);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);
      pReopenErrView.unmount();

      // P1-003 & P2-002: Stale previous-session market_open=true WS clock while reopen HTTP fetch is in-flight
      // must NOT cancel reopen retry timers; rejecting HTTP snapshot still schedules 1500ms retry.
      const staleReopenDeferred = createDeferred<BarsResponse>();
      fetchBarsMock.mockReset();
      fetchBarsMock
        .mockResolvedValueOnce({
          ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
          timeframe: "405m",
          clock: {
            server_now_utc: nextOpen - 10,
            server_now_ms: (nextOpen - 10) * 1000,
            market_open: false,
            active_bar_open_utc: null,
            active_bar_close_utc: null,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        })
        .mockReturnValueOnce(staleReopenDeferred.promise)
        .mockResolvedValueOnce({
          ...makeBarsResponse("CON.F.US.MES.Z26", [makeBar(barTime, 5950, true)]),
          timeframe: "405m",
          clock: {
            server_now_utc: nextOpen + 5,
            server_now_ms: (nextOpen + 5) * 1000,
            market_open: false,
            active_bar_open_utc: null,
            active_bar_close_utc: null,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        });
      const staleWs = createFakeWsClient();
      const staleView = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.Z26"
          activeFeedLive={false}
          wsClient={staleWs.client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      fetchBarsMock.mockClear();
      // Trigger initial reopen snapshot (in-flight)
      await act(async () => {
        await flushRaf(monoMs + 10_000);
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(1);

      // Deliver stale previous-session market_open=true frame while reopen HTTP fetch is in-flight
      act(() => {
        staleWs.emitBarUpdate({
          type: "bar_update",
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          timeframe: "405m",
          is_recovered_historical: false,
          recovery_tag: null,
          bar: makeBar(barTime, 5955, false),
          clock: {
            server_now_utc: nextOpen + 1,
            server_now_ms: (nextOpen + 1) * 1000,
            market_open: true,
            active_bar_open_utc: barTime,
            active_bar_close_utc: sessionClose,
            session_close_utc: sessionClose,
            next_session_open_utc: nextOpen,
          },
        });
      });

      // Reject reopen HTTP fetchBars -> stale WS frame did NOT clear activeReopenKey, so 1500ms retry fires
      await act(async () => {
        staleReopenDeferred.reject(new Error("transient reopen error"));
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
      });
      expect(fetchBarsMock).toHaveBeenCalledTimes(2);
      staleView.unmount();
    } finally {
      resetCountdownClockHubForTests();
    }
  });

  it("snaps vline creation, handle-drag, and body-drag to loaded candles even with Magnet OFF and treats empty bars as no-op", async () => {
    /**
     * Contract (WP2 / DR-003): ChartPane enforces snapTimeToCandle() on vline create, handle-drag,
     * and body-drag regardless of Magnet Mode; empty bars make create a no-op and drag keep anchor.
     * Defect caught: Off-candle vline coordinates persisted when Magnet Mode is disabled or empty bars.
     */
    const t0 = 1700000000;
    const t1 = 1700024300;
    const t2 = 1700048600;
    const bars405m = [makeBar(t0, 5000), makeBar(t1, 5010), makeBar(t2, 5020)];

    // 1) Empty bars -> vline click is a no-op
    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", []));
    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    useDrawingStore.getState().setMagnetEnabled(false);
    const emptyView = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const emptyCanvas = emptyView.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(emptyCanvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });
    coordinateToTimeMock.mockReturnValue(t0 + 5000);
    act(() => {
      useDrawingStore.getState().setActiveTool("vline");
      fireEvent.pointerDown(emptyCanvas, {
        clientX: 250,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
    });
    expect(postDrawingCommandMock).not.toHaveBeenCalled();
    emptyView.unmount();

    // 2) Loaded 405m bars with Magnet OFF -> click in future right margin (x=220 -> logical=4 -> t2 + 2*24300)
    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", bars405m));
    const tFuture2 = t2 + 2 * 24300;
    const vlineBase: DrawingRecord = {
      id: "vline-1",
      revision: 1,
      type: "vline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: tFuture2, price: 5010 }] },
      style: { color: "#2962ff", line_width: 1, line_style: "solid" },
      metadata: {},
      created_at_utc: t0,
      updated_at_utc: t0,
    };
    const makeCmdResp = (drawing: DrawingRecord, scopeRevision: number) => ({
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: {
        root_symbol: "MES" as const,
        name: "MES",
        exchange: "CME",
        tick_size: 0.25,
        tick_value: 1.25,
        currency: "USD",
      },
      scope_revision: scopeRevision,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: [drawing.id],
      drawings: [drawing],
    });
    postDrawingCommandMock.mockResolvedValueOnce(makeCmdResp(vlineBase, 1));
    // Align timeToCoordinate with logicalToCoordinateMock (100 + idx * 30): t0=100, t1=130, t2=160
    timeToCoordinateMock.mockImplementation((t: number) =>
      t === t0 ? 100 : t === t1 ? 130 : t === t2 ? 160 : null,
    );

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const canvas = view.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    await act(async () => {
      useDrawingStore.getState().setActiveTool("vline");
      // Click in future right margin (x=220 -> logical=4 -> 2 slots ahead of t2)
      fireEvent.pointerDown(canvas, {
        clientX: 220,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      await Promise.resolve();
    });

    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "vline",
        coordinates: {
          anchors: [{ role: "level", time: tFuture2 }],
        },
      },
    });

    // Body-drag seeded vline from future slot tFuture2 (x=220) to near t1 (x=136 -> logical=1.2) -> snaps to exact t1
    postDrawingCommandMock.mockResolvedValueOnce(
      makeCmdResp(
        {
          ...vlineBase,
          revision: 2,
          coordinates: { anchors: [{ role: "level", time: t1, price: 5010 }] },
        },
        2,
      ),
    );
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 220,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 136,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 136,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "update",
      drawing: {
        coordinates: {
          anchors: [{ role: "level", time: t1 }],
        },
      },
    });

    // Handle-drag from t1 (x=130, handle y=200) toward left margin (x=40 -> logical=-2 < 0) -> clamps to exact t0
    postDrawingCommandMock.mockResolvedValueOnce(
      makeCmdResp(
        {
          ...vlineBase,
          revision: 3,
          coordinates: { anchors: [{ role: "level", time: t0, price: 5010 }] },
        },
        3,
      ),
    );
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 130,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 40,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 40,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(3);
    expect(postDrawingCommandMock.mock.calls[2]![1]).toMatchObject({
      action: "update",
      drawing: {
        coordinates: {
          anchors: [{ role: "level", time: t0 }],
        },
      },
    });

    // Timeframe switches 405m -> 135m -> 45m -> 15m -> 5m -> 405m use distinct bar arrays
    // and preserve single UTC anchor t0 with exact 0px center projection (timeToX) on every TF
    const overlayPrim = attachPrimitiveMock.mock.calls
      .map((c) => c[0])
      .reverse()
      .find((p): p is DrawingsOverlayPrimitive => p instanceof DrawingsOverlayPrimitive);
    expect(overlayPrim).toBeDefined();

    const tfScenarios: Array<{ tf: Timeframe; bars: OhlcvBar[]; expectedIdx: number }> = [
      { tf: "135m", bars: [makeBar(t0 - 8100, 4990), makeBar(t0, 5000), makeBar(t0 + 8100, 5010)], expectedIdx: 1 },
      {
        tf: "45m",
        bars: [makeBar(t0 - 5400, 4985), makeBar(t0 - 2700, 4992), makeBar(t0, 5000), makeBar(t0 + 2700, 5008)],
        expectedIdx: 2,
      },
      { tf: "15m", bars: [makeBar(t0 - 900, 4998), makeBar(t0, 5000), makeBar(t0 + 900, 5003)], expectedIdx: 1 },
      {
        tf: "5m",
        bars: [
          makeBar(t0 - 900, 4994),
          makeBar(t0 - 600, 4996),
          makeBar(t0 - 300, 4998),
          makeBar(t0, 5000),
          makeBar(t0 + 300, 5002),
        ],
        expectedIdx: 3,
      },
      { tf: "405m", bars: bars405m, expectedIdx: 0 },
    ];

    for (const { tf, bars: tfBars, expectedIdx } of tfScenarios) {
      fetchBarsMock.mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", tfBars),
        timeframe: tf,
      });
      timeToCoordinateMock.mockImplementation((t: number) => {
        const idx = tfBars.findIndex((b) => b.time === t);
        return idx >= 0 ? 100 + idx * 30 : null;
      });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: tf }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      const stored = useDrawingStore
        .getState()
        .scopes[buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1")]?.drawings.find(
          (d) => d.id === "vline-1",
        );
      expect(stored?.coordinates.anchors[0]?.time).toBe(t0);
      const expectedCenterX = 100 + expectedIdx * 30;
      expect(overlayPrim?.hitTestAt(expectedCenterX, 220)?.drawingId).toBe("vline-1");
      expect(overlayPrim?.hitTestAt(expectedCenterX + 18, 220)).toBeNull();
    }

    view.unmount();

    // Dragging an existing vline when bars are empty leaves anchor.time unchanged
    const seededVline: DrawingRecord = {
      ...vlineBase,
      id: "vline-empty-drag",
      coordinates: { anchors: [{ role: "level", time: t1, price: 5010 }] },
    };
    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", []));
    fetchDrawingsMock.mockResolvedValueOnce({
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
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [seededVline],
    });
    postDrawingCommandMock.mockClear();
    postDrawingCommandMock.mockResolvedValueOnce(makeCmdResp(seededVline, 2));
    timeToCoordinateMock.mockImplementation((t: number) => (t === t1 ? 130 : null));
    coordinateToTimeMock.mockImplementation(() => t2);

    const emptyDragView = render(
      <ChartPane
        pane={pane}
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
    const emptyDragCanvas = emptyDragView.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(emptyDragCanvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });
    await act(async () => {
      fireEvent.pointerDown(emptyDragCanvas, {
        clientX: 130,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 5,
      });
      fireEvent.pointerMove(emptyDragCanvas, {
        clientX: 160,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 5,
      });
      fireEvent.pointerUp(emptyDragCanvas, {
        clientX: 160,
        clientY: 200,
        button: 0,
        pointerType: "mouse",
        pointerId: 5,
      });
      await Promise.resolve();
    });
    if (postDrawingCommandMock.mock.calls.length > 0) {
      expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
        action: "update",
        drawing: {
          coordinates: {
            anchors: [{ role: "level", time: t1 }],
          },
        },
      });
    }
    emptyDragView.unmount();
  });

  it("places and drags vlines in future whitespace with Magnet ON/OFF, avoids <0.5 step jump, passes tfSec across gaps, and projects across TF switches", async () => {
    /**
     * Contract (F06): ChartPane passes tfSec to snapTimeToCandle() on vline create, handle-drag,
     * and body-drag, uses rawTime from xToTime() so Magnet Mode ON does not clamp future vlines
     * to lastBar.time, avoids +1 jump when < 0.5 * tfSec right of lastBar, and preserves future
     * UTC anchors across 405m -> 135m -> 45m -> 15m -> 5m switches.
     * Defect caught: Magnet Mode clamping vline to lastBar.time via snapToNearestOhlc, missing
     * tfSec collapsing weekend-gap future snaps to lastBar.time, or future vlines drifting on TF switch.
     */
    const t0 = 1700000000;
    const tf405 = 24300;
    const t1 = t0 + tf405;
    const t2 = t0 + 2 * tf405;
    const tFuture1 = t2 + tf405;
    const tFuture2 = t2 + 2 * tf405;
    const tFuture3 = t2 + 3 * tf405;
    const bars405m = [makeBar(t0, 5000), makeBar(t1, 5010), makeBar(t2, 5020)];

    const makeCmdResp = (drawing: DrawingRecord, scopeRevision: number) => ({
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: {
        root_symbol: "MES" as const,
        name: "MES",
        exchange: "CME",
        tick_size: 0.25,
        tick_value: 1.25,
        currency: "USD",
      },
      scope_revision: scopeRevision,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: [drawing.id],
      drawings: [drawing],
    });

    const vlineOnLast: DrawingRecord = {
      id: "vline-subhalf",
      revision: 1,
      type: "vline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: t2, price: 5010 }] },
      style: { color: "#2962ff", line_width: 1, line_style: "solid" },
      metadata: {},
      created_at_utc: t0,
      updated_at_utc: t0,
    };
    const vlineFuture2: DrawingRecord = {
      ...vlineOnLast,
      id: "vline-future",
      coordinates: { anchors: [{ role: "level", time: tFuture2, price: 5018 }] },
    };
    const vlineFuture3: DrawingRecord = {
      ...vlineFuture2,
      revision: 2,
      coordinates: { anchors: [{ role: "level", time: tFuture3, price: 5018 }] },
    };
    const vlineFuture1: DrawingRecord = {
      ...vlineFuture2,
      revision: 3,
      coordinates: { anchors: [{ role: "level", time: tFuture1, price: 5018 }] },
    };

    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", bars405m));
    postDrawingCommandMock
      .mockResolvedValueOnce(makeCmdResp(vlineOnLast, 1))
      .mockResolvedValueOnce(makeCmdResp(vlineFuture2, 2))
      .mockResolvedValueOnce(makeCmdResp(vlineFuture3, 3))
      .mockResolvedValueOnce(makeCmdResp(vlineFuture1, 4));
    timeToCoordinateMock.mockImplementation((t: number) =>
      t === t0 ? 100 : t === t1 ? 130 : t === t2 ? 160 : null,
    );

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    useDrawingStore.getState().setMagnetEnabled(false);
    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const canvas = view.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    // 1) Magnet OFF, click 0.4 * tfSec right of lastBar (x=172 -> logical=2.4) -> snaps back to t2 (no +1 jump)
    await act(async () => {
      useDrawingStore.getState().setActiveTool("vline");
      fireEvent.pointerDown(canvas, {
        clientX: 172,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: { type: "vline", coordinates: { anchors: [{ role: "level", time: t2 }] } },
    });

    // 2) Magnet ON, click 2.3 * tfSec right of lastBar (x=229 -> logical=4.3) -> snaps to tFuture2 (NOT clamped to t2!)
    useDrawingStore.getState().setMagnetEnabled(true);
    await act(async () => {
      useDrawingStore.getState().setActiveTool("vline");
      fireEvent.pointerDown(canvas, {
        clientX: 229,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "create",
      drawing: { type: "vline", coordinates: { anchors: [{ role: "level", time: tFuture2 }] } },
    });

    // 3) Magnet ON, handle-drag vlineFuture2 (x=220, handle y=128 for price 5018) to x=259 (logical=5.3) -> tFuture3
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 220,
        clientY: 128,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 259,
        clientY: 128,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 259,
        clientY: 128,
        button: 0,
        pointerType: "mouse",
        pointerId: 3,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[2]![1]).toMatchObject({
      action: "update",
      drawing: { coordinates: { anchors: [{ role: "level", time: tFuture3 }] } },
    });

    // 4) Magnet ON, body-drag vlineFuture3 (x=250, y=240) left to x=199 (logical=3.3) -> tFuture1
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 250,
        clientY: 240,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 199,
        clientY: 240,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 199,
        clientY: 240,
        button: 0,
        pointerType: "mouse",
        pointerId: 4,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock.mock.calls[3]![1]).toMatchObject({
      action: "update",
      drawing: { coordinates: { anchors: [{ role: "level", time: tFuture1 }] } },
    });

    // 5) Multi-TF projection of future anchor tFuture1 across 135m -> 45m -> 15m -> 5m
    const overlayPrim = attachPrimitiveMock.mock.calls
      .map((c) => c[0])
      .reverse()
      .find((p): p is DrawingsOverlayPrimitive => p instanceof DrawingsOverlayPrimitive);
    expect(overlayPrim).toBeDefined();

    const futureTfScenarios: Array<{ tf: Timeframe; tfSec: number; lastBarTime: number }> = [
      { tf: "135m", tfSec: 8100, lastBarTime: t2 },
      { tf: "45m", tfSec: 2700, lastBarTime: t2 },
      { tf: "15m", tfSec: 900, lastBarTime: tFuture1 - 900 },
      { tf: "5m", tfSec: 300, lastBarTime: tFuture1 - 300 },
    ];
    for (const { tf, tfSec, lastBarTime } of futureTfScenarios) {
      const tfBars = [makeBar(lastBarTime - tfSec, 5015), makeBar(lastBarTime, 5020)];
      fetchBarsMock.mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", tfBars),
        timeframe: tf,
      });
      timeToCoordinateMock.mockImplementation((t: number) => {
        const idx = tfBars.findIndex((b) => b.time === t);
        return idx >= 0 ? 100 + idx * 30 : null;
      });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: tf }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      const stored = useDrawingStore
        .getState()
        .scopes[buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1")]?.drawings.find(
          (d) => d.id === "vline-future",
        );
      expect(stored?.coordinates.anchors[0]?.time).toBe(tFuture1);
      const expectedLogical = 1 + (tFuture1 - lastBarTime) / tfSec;
      const expectedX = 100 + expectedLogical * 30;
      expect(overlayPrim?.hitTestAt(expectedX, 240)?.drawingId).toBe("vline-future");
    }
    view.unmount();

    // 6) Weekend gap on 5m proves ChartPane passes tfSec=300 to snapTimeToCandle (not 172800s gap)
    const gapBars5m = [makeBar(1700000000, 5000), makeBar(1700172800, 5010)];
    const expectedGapFuture = 1700172800 + 2 * 300;
    const gapVline: DrawingRecord = {
      ...vlineOnLast,
      id: "vline-gap",
      coordinates: { anchors: [{ role: "level", time: expectedGapFuture, price: 5010 }] },
    };
    fetchBarsMock.mockResolvedValueOnce({
      ...makeBarsResponse("CON.F.US.MES.H26", gapBars5m),
      timeframe: "5m",
    });
    fetchDrawingsMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: {
        root_symbol: "MES",
        name: "MES",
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
    postDrawingCommandMock.mockClear();
    postDrawingCommandMock.mockResolvedValueOnce(makeCmdResp(gapVline, 1));
    timeToCoordinateMock.mockImplementation((t: number) =>
      t === 1700000000 ? 100 : t === 1700172800 ? 130 : null,
    );
    useDrawingStore.getState().setMagnetEnabled(false);

    const gapView = render(
      <ChartPane
        pane={{ ...pane, timeframe: "5m" }}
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
    const gapCanvas = gapView.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(gapCanvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });
    await act(async () => {
      useDrawingStore.getState().setActiveTool("vline");
      // x=190 -> logical=3 (2 slots past index 1) -> 1700172800 + 2 * 300 = 1700173400
      fireEvent.pointerDown(gapCanvas, {
        clientX: 190,
        clientY: 160,
        button: 0,
        pointerType: "mouse",
        pointerId: 5,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "create",
      drawing: {
        type: "vline",
        coordinates: { anchors: [{ role: "level", time: expectedGapFuture }] },
      },
    });
    gapView.unmount();
  });

  it("body-drags vline across a 48h weekend gap without teleporting and body-drags into future space with Magnet OFF", async () => {
    /**
     * Contract (F06, VLINE-01): Body-dragging a vline snaps directly to pointer rawTime via
     * snapTimeToCandle(pt.rawTime, bars, tfSec) rather than adding deltaRawTime across uneven
     * bar gaps; grabbing 5px left of lastBar across a 48h gap and dragging 1 slot right snaps
     * to lastBar + 300 (not +97 bars), and body-drag into future space works with Magnet OFF.
     * Defect caught: deltaRawTime interpolating across a 48h weekend gap and teleporting vline.
     */
    const gapPrev = 1700000000;
    const gapLast = 1700172800; // +48h (172800s) on 5m
    const tf5mSec = 300;
    const tFuture1 = gapLast + tf5mSec;
    const tFuture3 = gapLast + 3 * tf5mSec;
    const gapBars5m = [makeBar(gapPrev, 5000), makeBar(gapLast, 5010)];

    const makeCmdResp = (drawing: DrawingRecord, scopeRevision: number) => ({
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: {
        root_symbol: "MES" as const,
        name: "MES",
        exchange: "CME",
        tick_size: 0.25,
        tick_value: 1.25,
        currency: "USD",
      },
      scope_revision: scopeRevision,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: [drawing.id],
      drawings: [drawing],
    });

    const seededVline: DrawingRecord = {
      id: "vline-gap-body",
      revision: 1,
      type: "vline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: gapLast, price: 5010 }] },
      style: { color: "#2962ff", line_width: 1, line_style: "solid" },
      metadata: {},
      created_at_utc: gapPrev,
      updated_at_utc: gapPrev,
    };

    fetchBarsMock.mockResolvedValueOnce({
      ...makeBarsResponse("CON.F.US.MES.H26", gapBars5m),
      timeframe: "5m",
    });
    fetchDrawingsMock.mockResolvedValueOnce({
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      instrument: {
        root_symbol: "MES",
        name: "MES",
        exchange: "CME",
        tick_size: 0.25,
        tick_value: 1.25,
        currency: "USD",
      },
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [seededVline],
    });
    postDrawingCommandMock
      .mockResolvedValueOnce(
        makeCmdResp(
          {
            ...seededVline,
            revision: 2,
            coordinates: { anchors: [{ role: "level", time: tFuture1, price: 5010 }] },
          },
          2,
        ),
      )
      .mockResolvedValueOnce(
        makeCmdResp(
          {
            ...seededVline,
            revision: 3,
            coordinates: { anchors: [{ role: "level", time: tFuture3, price: 5010 }] },
          },
          3,
        ),
      );
    timeToCoordinateMock.mockImplementation((t: number) =>
      t === gapPrev ? 100 : t === gapLast ? 130 : null,
    );
    useDrawingStore.getState().setMagnetEnabled(false);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };
    const fakeWs = createFakeWsClient();
    const view = render(
      <ChartPane
        pane={pane}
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
    const canvas = view.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    // 1) Grab vline body 5px left of gapLast (x=125 within 6px body tolerance, inside 48h gap)
    // and drag 1 slot right of gapLast (x=160 -> logical=2 -> gapLast + 300)
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 125,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 160,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 160,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 1,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
    expect(postDrawingCommandMock.mock.calls[0]![1]).toMatchObject({
      action: "update",
      drawing: {
        coordinates: { anchors: [{ role: "level", time: tFuture1 }] },
      },
    });

    // 2) Body-drag with Magnet OFF from tFuture1 (x=160) to tFuture3 (x=220 -> logical=4)
    await act(async () => {
      fireEvent.pointerDown(canvas, {
        clientX: 160,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 220,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 220,
        clientY: 220,
        button: 0,
        pointerType: "mouse",
        pointerId: 2,
      });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
    expect(postDrawingCommandMock.mock.calls[1]![1]).toMatchObject({
      action: "update",
      drawing: {
        coordinates: { anchors: [{ role: "level", time: tFuture3 }] },
      },
    });
    view.unmount();
  });

  it("applies active per-tool default templates to new drawings (hline, vline, order_block, fvg_box, path, long_position) while keeping Clone and factory reset isolated", async () => {
    /**
     * Contract:
     * 1. When a template has is_default=true for a drawing_type, new drawings created via
     *    ChartPane (hline, vline, order_block, fvg_box, path, long_position) inherit template
     *    style and sanitized extractTemplateMetadata() (excluding locked/hidden/zIndex) merged
     *    over tool-specific metadata (e.g., fvg_box direction, order_block extend_right/label).
     * 2. Clone preserves the cloned drawing's own style/metadata rather than applying default template.
     * 3. Apply Default Drawing Template continues to reset an existing drawing to factory defaults.
     * 4. Unsetting the default template reverts subsequent new drawings to built-in defaults.
     * Defect caught: Default template ignored on new drawings, locked/hidden leaking from template
     * metadata, or Clone/factory-reset hijacked by active default template.
     */
    const t0 = 1700000000;
    const bars: OhlcvBar[] = [
      makeBar(t0, 5000),
      makeBar(t0 + 300, 5002),
      makeBar(t0 + 600, 5004),
    ];
    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", bars));

    const existingHline: DrawingRecord = {
      id: "hline-existing",
      revision: 1,
      type: "hline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: t0, price: 4990 }] },
      style: { color: "#f472b6", lineWidth: 4 },
      metadata: { label: "Cloned Custom", locked: false, hidden: false },
      created_at_utc: t0,
      updated_at_utc: t0,
    };
    fetchDrawingsMock.mockResolvedValueOnce({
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
      scope_revision: 1,
      can_undo: false,
      can_redo: false,
      drawings: [existingHline],
    });

    let rev = 1;
    postDrawingCommandMock.mockImplementation(async (_sym, cmd) => {
      rev += 1;
      const drawing: DrawingRecord =
        cmd.action === "create"
          ? {
              id: `created-${rev}`,
              revision: 1,
              type: cmd.drawing.type,
              symbol: "MES",
              contract_id: "CON.F.US.MES.H26",
              pane_id: "pane-1",
              created_by: "user",
              source_bar_refs: [],
              coordinates: cmd.drawing.coordinates,
              style: cmd.drawing.style ?? {},
              metadata: cmd.drawing.metadata ?? {},
              created_at_utc: t0,
              updated_at_utc: t0,
            }
          : {
              ...existingHline,
              revision: 2,
              style: cmd.action === "update" ? (cmd.drawing.style ?? {}) : existingHline.style,
              metadata: cmd.action === "update" ? (cmd.drawing.metadata ?? {}) : existingHline.metadata,
            };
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
        can_undo: true,
        can_redo: false,
        deduplicated: false,
        affected_ids: [drawing.id],
        drawings: [existingHline, drawing],
      };
    });

    useDrawingStore.setState({
      templatesLoaded: true,
      templates: [
        {
          id: "tpl-hline-def",
          name: "Key Level",
          drawing_type: "hline",
          style: { color: "#22c55e", lineWidth: 3, lineStyle: "dashed" },
          metadata: { label: "Key Level", locked: true, hidden: true, zIndex: 99 },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
        {
          id: "tpl-vline-def",
          name: "Session Open",
          drawing_type: "vline",
          style: { color: "#f59e0b", lineStyle: "dotted" },
          metadata: { label: "NY Open" },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
        {
          id: "tpl-ob-def",
          name: "HTF OB",
          drawing_type: "order_block",
          style: { color: "#ef4444", fillColor: "#ef4444", fillOpacity: 0.3 },
          metadata: { label: "HTF OB", extend_right: false, locked: true },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
        {
          id: "tpl-fvg-def",
          name: "15m FVG",
          drawing_type: "fvg_box",
          style: { fillColor: "#38bdf8", fillOpacity: 0.25 },
          metadata: { label: "15m FVG" },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
        {
          id: "tpl-path-def",
          name: "Impulse Path",
          drawing_type: "path",
          style: { color: "#a855f7", lineWidth: 2 },
          metadata: { label: "Wave" },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
        {
          id: "tpl-pos-def",
          name: "Scalp Long",
          drawing_type: "long_position",
          style: { targetColor: "#10b981", stopColor: "#f43f5e" },
          metadata: { accountSize: 50000, riskAmount: 1, riskType: "percent" },
          is_default: true,
          created_at_utc: t0,
          updated_at_utc: t0,
        },
      ],
    });

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "5m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={createFakeWsClient().client}
        coordinator={new PaneFetchCoordinator()}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const canvas = view.container.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    // 1. hline inherits default style + sanitized metadata (no locked/hidden/zIndex)
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "hline",
          style: { color: "#22c55e", lineWidth: 3, lineStyle: "dashed" },
          metadata: { label: "Key Level" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 2. vline inherits default style + metadata
    useDrawingStore.getState().setActiveTool("vline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 130, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      fireEvent.pointerUp(canvas, { clientX: 130, clientY: 200, button: 0, pointerType: "mouse", pointerId: 2 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "vline",
          style: { color: "#f59e0b", lineStyle: "dotted" },
          metadata: { label: "NY Open" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 3. order_block default template overrides default label="OB" and extend_right=true
    useDrawingStore.getState().setActiveTool("order_block");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerMove(canvas, { clientX: 140, clientY: 180, button: 0, pointerType: "mouse", pointerId: 3 });
      fireEvent.pointerUp(canvas, { clientX: 140, clientY: 180, button: 0, pointerType: "mouse", pointerId: 3 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "order_block",
          style: { color: "#ef4444", fillColor: "#ef4444", fillOpacity: 0.3 },
          metadata: { extend_right: false, label: "HTF OB" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 4. fvg_box keeps auto direction="bullish" AND merges template label/style
    useDrawingStore.getState().setActiveTool("fvg_box");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerMove(canvas, { clientX: 140, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4 });
      fireEvent.pointerUp(canvas, { clientX: 140, clientY: 160, button: 0, pointerType: "mouse", pointerId: 4 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "fvg_box",
          style: { fillColor: "#38bdf8", fillOpacity: 0.25 },
          metadata: { direction: "bullish", label: "15m FVG" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 5. path inherits default style + metadata
    useDrawingStore.getState().setActiveTool("path");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 5 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 5 });
      fireEvent.pointerDown(canvas, { clientX: 160, clientY: 180, button: 0, pointerType: "mouse", pointerId: 6, detail: 2 });
      fireEvent.pointerUp(canvas, { clientX: 160, clientY: 180, button: 0, pointerType: "mouse", pointerId: 6 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "path",
          style: { color: "#a855f7", lineWidth: 2 },
          metadata: { label: "Wave" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 6. long_position inherits default style + metadata
    useDrawingStore.getState().setActiveTool("long_position");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 7 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 7 });
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "long_position",
          style: { targetColor: "#10b981", stopColor: "#f43f5e" },
          metadata: { accountSize: 50000, riskAmount: 1, riskType: "percent" },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 7. Clone existingHline (y=240 for price=4990) keeps cloned drawing's own style/metadata
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 150, clientY: 240, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.pointerUp(canvas, { clientX: 150, clientY: 240, button: 0, pointerType: "mouse", pointerId: 8 });
      fireEvent.contextMenu(canvas, { clientX: 150, clientY: 240 });
      await Promise.resolve();
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("menuitem", { name: /Clone/ }));
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "create",
        drawing: expect.objectContaining({
          type: "hline",
          style: { color: "#f472b6", lineWidth: 4 },
          metadata: { label: "Cloned Custom", locked: false, hidden: false },
        }),
      }),
      expect.any(AbortSignal),
    );

    // 8. Apply Default Drawing Template on selected cloned hline resets to factory defaults
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
      await Promise.resolve();
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("menuitem", { name: "Apply Default Drawing Template" }));
      await Promise.resolve();
    });
    expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
      "MES",
      expect.objectContaining({
        action: "update",
        drawing_id: "created-8",
        drawing: { style: {}, metadata: { locked: false, hidden: false } },
      }),
      expect.any(AbortSignal),
    );

    // 9. Clearing default template for hline reverts new hline creation to factory defaults
    useDrawingStore.setState((state) => ({
      templates: state.templates.map((t) =>
        t.id === "tpl-hline-def" ? { ...t, is_default: false } : t,
      ),
    }));
    useDrawingStore.getState().setActiveTool("hline");
    await act(async () => {
      fireEvent.pointerDown(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 9 });
      fireEvent.pointerUp(canvas, { clientX: 100, clientY: 200, button: 0, pointerType: "mouse", pointerId: 9 });
      await Promise.resolve();
    });
    const finalCreate = postDrawingCommandMock.mock.calls[postDrawingCommandMock.mock.calls.length - 1]![1];
    expect(finalCreate.action).toBe("create");
    if (finalCreate.action === "create") {
      expect(finalCreate.drawing.type).toBe("hline");
      expect(finalCreate.drawing.style).toBeUndefined();
      expect(finalCreate.drawing.metadata).toBeUndefined();
    }

    view.unmount();
  });

  it("awaits initial loadTemplates() before creating a drawing when templatesLoaded is false and applies short_position default template", async () => {
    /**
     * Contract: When a user creates a drawing (e.g. vline or short_position) before initial
     * loadTemplates() finishes (templatesLoaded === false), ChartPane awaits loadTemplates()
     * and applies the loaded default template's style and sanitized metadata instead of silently
     * dropping it.
     * Defect caught: Drawing placed immediately after mount missing active default template or
     * short_position omitting default template style/metadata.
     */
    const t0 = 1700000000;
    const bars: OhlcvBar[] = [makeBar(t0, 5000), makeBar(t0 + 300, 5002)];
    fetchBarsMock.mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", bars));
    postDrawingCommandMock.mockImplementation(async (_sym, cmd) => ({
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
      scope_revision: 1,
      can_undo: true,
      can_redo: false,
      deduplicated: false,
      affected_ids: ["created-async"],
      drawings:
        cmd.action === "create"
          ? [
              {
                id: "created-async",
                revision: 1,
                type: cmd.drawing.type,
                symbol: "MES",
                contract_id: "CON.F.US.MES.H26",
                pane_id: "pane-1",
                created_by: "user",
                source_bar_refs: [],
                coordinates: cmd.drawing.coordinates,
                style: cmd.drawing.style ?? {},
                metadata: cmd.drawing.metadata ?? {},
                created_at_utc: t0,
                updated_at_utc: t0,
              },
            ]
          : [],
    }));

    let resolveTemplatesFetch!: (res: Response) => void;
    const fetchStub = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/drawings/templates") {
        return new Promise<Response>((resolve) => {
          resolveTemplatesFetch = resolve;
        });
      }
      return Promise.resolve(new Response(JSON.stringify({}), { status: 404 }));
    });
    vi.stubGlobal("fetch", fetchStub);

    try {
      const pane: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
      };

      const view = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={createFakeWsClient().client}
          coordinator={new PaneFetchCoordinator()}
        />,
      );

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(useDrawingStore.getState().templatesLoaded).toBe(false);

      const canvas = view.container.querySelector(".chart-pane__canvas") as HTMLElement;
      vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
        left: 0,
        top: 0,
        width: 600,
        height: 400,
        right: 600,
        bottom: 400,
        x: 0,
        y: 0,
        toJSON: () => ({}),
      });

      // Place vline while templatesLoaded is still false
      useDrawingStore.getState().setActiveTool("vline");
      await act(async () => {
        fireEvent.pointerDown(canvas, {
          clientX: 130,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 1,
        });
        fireEvent.pointerUp(canvas, {
          clientX: 130,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 1,
        });
        await Promise.resolve();
      });

      // createDrawing must wait for initial loadTemplates() before dispatching
      expect(postDrawingCommandMock).not.toHaveBeenCalled();

      // Now resolve GET /api/drawings/templates with active defaults for vline + short_position
      await act(async () => {
        resolveTemplatesFetch(
          new Response(
            JSON.stringify({
              templates: [
                {
                  id: "tpl-vl-async",
                  name: "Async VLine",
                  drawing_type: "vline",
                  style: { color: "#f59e0b", lineWidth: 3 },
                  metadata: { label: "London", locked: true },
                  is_default: true,
                  created_at_utc: t0,
                  updated_at_utc: t0,
                },
                {
                  id: "tpl-short-async",
                  name: "Async Short",
                  drawing_type: "short_position",
                  style: { stopColor: "#dc2626", targetColor: "#16a34a" },
                  metadata: { accountSize: 25000, riskAmount: 2, riskType: "percent" },
                  is_default: true,
                  created_at_utc: t0,
                  updated_at_utc: t0,
                },
              ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          ),
        );
        await Promise.resolve();
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(postDrawingCommandMock).toHaveBeenCalledTimes(1);
      expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
        "MES",
        expect.objectContaining({
          action: "create",
          drawing: expect.objectContaining({
            type: "vline",
            style: { color: "#f59e0b", lineWidth: 3 },
            metadata: { label: "London" },
          }),
        }),
        expect.any(AbortSignal),
      );

      // Now place short_position -> applies short_position default template synchronously
      useDrawingStore.getState().setActiveTool("short_position");
      await act(async () => {
        fireEvent.pointerDown(canvas, {
          clientX: 100,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 2,
        });
        fireEvent.pointerUp(canvas, {
          clientX: 100,
          clientY: 200,
          button: 0,
          pointerType: "mouse",
          pointerId: 2,
        });
        await Promise.resolve();
      });

      expect(postDrawingCommandMock).toHaveBeenCalledTimes(2);
      expect(postDrawingCommandMock).toHaveBeenLastCalledWith(
        "MES",
        expect.objectContaining({
          action: "create",
          drawing: expect.objectContaining({
            type: "short_position",
            style: { stopColor: "#dc2626", targetColor: "#16a34a" },
            metadata: { accountSize: 25000, riskAmount: 2, riskType: "percent" },
          }),
        }),
        expect.any(AbortSignal),
      );

      view.unmount();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("preserves reviewed range on same-scope TF switch via shared-axis indices, supports single_bar, and falls back to fitContent on missing timeToIndex", async () => {
    /**
     * Contract: Switching 135m <-> 15m on the same scope captures visible range + margin,
     * applies setVisibleLogicalRange([chartLeft, chartRight + margin]) without outward -0.5/+0.5
     * bleed or fitContent(), handles single_bar with [idx-0.5, idx+0.5+margin], and falls back
     * to fitContent() when timeToIndex returns null for both exact and nearest.
     * Defect caught: TF switch resetting chart to fitContent() or leaking raw array indices
     * when shared-axis overlays offset timeToIndex.
     */
    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 270 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i * 0.1));

    fetchBarsMock
      .mockResolvedValueOnce(makeBarsResponse("CON.F.US.MES.H26", bars135m))
      .mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", bars15m),
        timeframe: "15m",
      })
      .mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", [bars135m[10]!]),
        timeframe: "5m",
      })
      .mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", bars135m),
        timeframe: "135m",
      });

    // Shared axis has a +5 offset relative to bars15m[]
    let activeSharedBars: OhlcvBar[] = bars135m;
    let sharedOffset = 0;
    let forceMissingIndex = false;
    timeToIndexImpl = (t: number) => {
      if (forceMissingIndex) {
        return null;
      }
      const idx = activeSharedBars.findIndex((b) => b.time === t);
      return idx >= 0 ? idx + sharedOffset : null;
    };

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane135m: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane135m}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Simulate user reviewing historical bars135m[5..9] (range spans 5*9 = 45 bars on 15m -> exact)
    const revFrom = bars135m[5]!.time;
    const revTo = bars135m[9]!.time;
    getVisibleRangeMock.mockReturnValue({ from: revFrom, to: revTo });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 5, to: 9 });

    activeSharedBars = bars15m;
    sharedOffset = 5;
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();

    view.rerender(
      <ChartPane
        pane={{ ...pane135m, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).not.toHaveBeenCalled();
    // bars15m[45] == revFrom (chartIdx 50), bars15m[81] == revTo (chartIdx 86) -> no -0.5/+0.5 bleed
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 50, to: 86 });

    // Switch to 5m with 1 bar at right edge + fractional 2.5 margin -> single_bar mode
    activeSharedBars = [bars135m[10]!];
    sharedOffset = 2;
    getVisibleRangeMock.mockReturnValue({ from: bars15m[0]!.time, to: bars15m[269]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 250, to: 276.5 }); // lastChartIdx=274 => 2.5 margin
    timeToIndexImpl = (t: number) => {
      if (t === bars15m[269]!.time) {
        return 274;
      }
      const idx = activeSharedBars.findIndex((b) => b.time === t);
      return idx >= 0 ? idx + sharedOffset : null;
    };
    setVisibleLogicalRangeMock.mockClear();
    fitContentMock.mockClear();

    view.rerender(
      <ChartPane
        pane={{ ...pane135m, timeframe: "5m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 1.5, to: 5 });

    // Switch back to 135m with forced missing timeToIndex -> safe fitContent() fallback
    getVisibleRangeMock.mockReturnValue({ from: bars135m[10]!.time, to: bars135m[10]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 1.5, to: 5 });
    forceMissingIndex = true;
    timeToIndexImpl = () => null;
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();

    view.rerender(
      <ChartPane
        pane={{ ...pane135m, timeframe: "135m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
    expect(fitContentMock).toHaveBeenCalledTimes(1);
    view.unmount();
  });

  it("retains original A snapshot across rapid A -> B -> C and A -> B -> A timeframe switches (F06)", async () => {
    /**
     * Contract: Rapidly switching 405m -> 45m -> 15m (or 405m -> 45m -> 405m) while B is
     * pending/aborted retains the original 405m viewport snapshot across empty axis clears so
     * only the final current ticket consumes it.
     * Defect caught: Intermediate B switch clearing pendingRestoreRef when barsRef is empty.
     */
    const baseTime = 1_700_000_000;
    const bars405m = Array.from({ length: 20 }, (_, i) => makeBar(baseTime + i * 24300, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    const deferredB = createDeferred<BarsResponse>();
    const deferredC = createDeferred<BarsResponse>();
    const deferredB2 = createDeferred<BarsResponse>();
    const deferredA2 = createDeferred<BarsResponse>();

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars405m), timeframe: "405m" })
      .mockReturnValueOnce(deferredB.promise)
      .mockReturnValueOnce(deferredC.promise)
      .mockReturnValueOnce(deferredB2.promise)
      .mockReturnValueOnce(deferredA2.promise);

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    getVisibleRangeMock.mockReturnValue({ from: bars405m[2]!.time, to: bars405m[3]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 3 });

    // A (405m) -> B (45m) -> C (15m) before B resolves
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "45m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    // Late B resolves -> ignored by F06 coordinator
    await act(async () => {
      deferredB.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "45m" });
      await Promise.resolve();
    });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

    // Final C resolves -> consumes original A snapshot (exact bars15m[54..81])
    await act(async () => {
      deferredC.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });
      await deferredC.promise;
    });
    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledTimes(1);
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 54, to: 81 });

    // Now test A (15m) -> B (45m) -> A (15m)
    getVisibleRangeMock.mockReturnValue({ from: bars15m[30]!.time, to: bars15m[55]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 30, to: 55 });
    setVisibleLogicalRangeMock.mockClear();
    fitContentMock.mockClear();

    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "45m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
      />,
    );

    await act(async () => {
      deferredB2.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars405m), timeframe: "45m" });
      deferredA2.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });
      await deferredA2.promise;
    });
    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 30, to: 55 });
    view.unmount();
  });

  it("retains pendingRestore across empty response, invalidates on >30s TTL expiry and retry exhaustion, and skips restore on Replay exit", async () => {
    /**
     * Contract:
     * 1. Empty 15m response retains pendingRestore and applies it when subsequent resync returns bars.
     * 2. Pending restore older than 30_000ms expires cleanly to fitContent().
     * 3. Retry exhaustion (3 failed retries) clears pendingRestore so manual Retry falls back to fitContent().
     * 4. Switching timeframe while Bar Replay is active does NOT capture pendingRestore and runs fitContent().
     * Defect caught: Dropping restore on transient empty loads, honoring stale >30s snapshots,
     * or restoring truncated replay viewport onto a new normal timeframe.
     */
    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date("2026-12-09T12:00:00Z"));
      const baseTime = 1_700_000_000;
      const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
      const bars15m = Array.from({ length: 270 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

      // 1. Empty -> populated
      fetchBarsMock
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "15m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
        // 2. TTL expiry (> 30_000ms)
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "5m" })
        // 3. Retry exhaustion (initial + 3 retries fail -> manual Retry succeeds)
        .mockRejectedValueOnce(new Error("net-0"))
        .mockRejectedValueOnce(new Error("net-1"))
        .mockRejectedValueOnce(new Error("net-2"))
        .mockRejectedValueOnce(new Error("net-3"))
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
        // 4. Replay exit on TF switch
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const pane: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "live",
      };

      const view = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      getVisibleRangeMock.mockReturnValue({ from: bars135m[4]!.time, to: bars135m[8]!.time });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 4, to: 8 });
      fitContentMock.mockClear();
      setVisibleLogicalRangeMock.mockClear();

      // Switch to 15m -> returns empty
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "15m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fitContentMock).not.toHaveBeenCalled();
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

      // WS resync returns populated 15m bars -> consumes retained pendingRestore
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "gap",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fitContentMock).not.toHaveBeenCalled();
      expect(setVisibleLogicalRangeMock).toHaveBeenCalledTimes(1);

      // 2. TTL expiry (>30s)
      getVisibleRangeMock.mockReturnValue({ from: bars15m[20]!.time, to: bars15m[50]!.time });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 20, to: 50 });
      const deferredTtl = createDeferred<BarsResponse>();
      fetchBarsMock.mockReset();
      fetchBarsMock
        .mockReturnValueOnce(deferredTtl.promise)
        .mockRejectedValueOnce(new Error("net-0"))
        .mockRejectedValueOnce(new Error("net-1"))
        .mockRejectedValueOnce(new Error("net-2"))
        .mockRejectedValueOnce(new Error("net-3"))
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

      fitContentMock.mockClear();
      setVisibleLogicalRangeMock.mockClear();
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "5m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      vi.advanceTimersByTime(31_000);
      await act(async () => {
        deferredTtl.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "5m" });
        await deferredTtl.promise;
      });
      expect(fitContentMock).toHaveBeenCalledTimes(1);
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

      // 3. Retry exhaustion invalidates pendingRestore
      fitContentMock.mockClear();
      setVisibleLogicalRangeMock.mockClear();
      getVisibleRangeMock.mockReturnValue({ from: bars15m[10]!.time, to: bars15m[40]!.time });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 10, to: 40 });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "135m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      for (const ms of [1500, 3000, 6000]) {
        await act(async () => {
          await vi.advanceTimersByTimeAsync(ms);
          await Promise.resolve();
          await Promise.resolve();
        });
      }
      fireEvent.click(screen.getByRole("button", { name: "Retry" }));
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fitContentMock).toHaveBeenCalledTimes(1);
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

      // 4. Departing active Bar Replay on TF switch skips pendingRestore -> fitContent()
      act(() => {
        useReplayStore.getState().startReplayAtBar(
          {
            paneId: "pane-1",
            contractId: "CON.F.US.MES.H26",
            rootSymbol: "MES",
            timeframe: "135m",
            liveMode: false,
          },
          bars135m,
          3,
        );
      });
      fitContentMock.mockClear();
      setVisibleLogicalRangeMock.mockClear();
      getVisibleRangeMock.mockReturnValue({ from: bars135m[0]!.time, to: bars135m[3]!.time });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 0, to: 3 });

      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "15m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          wsClient={fakeWs.client}
          coordinator={coordinator}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(useReplayStore.getState().session).toBeNull();
      expect(fitContentMock).toHaveBeenCalledTimes(1);
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
      view.unmount();
    } finally {
      vi.useRealTimers();
    }
  });

  it("retains 32d Auto lookback expansion on 5m across ACK/resync/overflow/retry, surfaces coverage status, and releases on Lookback edit/Reset/401", async () => {
    /**
     * Contract: Switching 135m -> 5m in Auto mode with reviewed range 30d ago expands fetchBars
     * days=32 and retains days=32 across WS subscribed ACK, resync_required, didOverflow, and retry,
     * surfaces coverage note (e.g. 14d cap / 7d limit) when coverageStatus !== "ok", and releases
     * transientExpandedLookback on explicit Lookback edit, Reset, or 401 auth error.
     * Defect caught: ACK/resync reverting 5m back to default 14d and wiping historical bars.
     */
    vi.useFakeTimers();
    try {
      const nowSec = 1_750_000_000;
      vi.setSystemTime(new Date(nowSec * 1000));
      const thirtyDaysAgo = nowSec - 30 * 86400;
      const bars135m = Array.from({ length: 40 }, (_, i) =>
        makeBar(thirtyDaysAgo - 5 * 86400 + i * 8100, 5000 + i),
      );
      const bars5m = Array.from({ length: 60 }, (_, i) =>
        makeBar(thirtyDaysAgo + i * 300, 5000 + i),
      );

      fetchBarsMock.mockImplementation(async (params) => ({
        ...makeBarsResponse(params.contract_id, params.timeframe === "5m" ? bars5m : bars135m),
        timeframe: params.timeframe,
        start_time: nowSec - (params.days ?? 14) * 86400,
        end_time: nowSec,
      }));

      const onAuthError = vi.fn();
      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const pane: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "live",
      };

      const view = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          onAuthError={onAuthError}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      // Reviewing 30d ago on 135m -> switch to 5m Auto => expands to 32d
      getVisibleRangeMock.mockReturnValue({ from: thirtyDaysAgo, to: thirtyDaysAgo + 16200 });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 5, to: 10 });

      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "5m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          onAuthError={onAuthError}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      // WS subscribed ACK triggers new fetchBars keeping days=32
      const callsBeforeAck = fetchBarsMock.mock.calls.length;
      act(() => {
        fakeWs.emitSubscribed({
          type: "subscribed",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeAck + 1);
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      // WS resync_required triggers new fetchBars keeping days=32
      const callsBeforeResync = fetchBarsMock.mock.calls.length;
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "gap",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeResync + 1);
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      // WS >500 overflow while resync fetch is pending triggers didOverflow resync keeping days=32
      const callsBeforeOverflow = fetchBarsMock.mock.calls.length;
      const overflowFetch = createDeferred<BarsResponse>();
      fetchBarsMock.mockReturnValueOnce(overflowFetch.promise);
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "overflow-prep",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      for (let i = 0; i < 505; i += 1) {
        act(() => {
          fakeWs.emitBarUpdate({
            type: "bar_update",
            contract_id: "CON.F.US.MES.H26",
            timeframe: "5m",
            live_mode: false,
            is_recovered_historical: false,
            recovery_tag: null,
            bar: makeBar(thirtyDaysAgo + 100_000 + i * 300, 5050),
          });
        });
      }
      await act(async () => {
        overflowFetch.resolve({
          ...makeBarsResponse("CON.F.US.MES.H26", bars5m),
          timeframe: "5m",
          start_time: nowSec - 32 * 86400,
          end_time: nowSec,
        });
        await overflowFetch.promise;
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.length).toBeGreaterThanOrEqual(callsBeforeOverflow + 2);
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      // Retryable error retains transient 32d expansion across retry
      const callsBeforeRetry = fetchBarsMock.mock.calls.length;
      fetchBarsMock.mockRejectedValueOnce(new Error("transient-network-error"));
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "retry-test",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.length).toBe(callsBeforeRetry + 2);
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      // Reset (Alt+R) releases transient 32d override -> next resync omits days (default Auto)
      fireEvent.keyDown(window, { key: "r", altKey: true });
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "post-reset",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.at(-1)?.[0].days).toBeUndefined();

      // Switch to 1m with reviewed range 20d ago (> 14d cap) -> surfaces "14d cap" on status
      getVisibleRangeMock.mockReturnValue({ from: nowSec - 20 * 86400, to: nowSec - 19 * 86400 });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 10 });
      fetchBarsMock.mockResolvedValueOnce({
        ...makeBarsResponse("CON.F.US.MES.H26", [makeBar(nowSec - 14 * 86400, 5000)]),
        timeframe: "1m",
        start_time: nowSec - 14 * 86400,
        end_time: nowSec,
      });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "1m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          onAuthError={onAuthError}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(document.querySelector(".chart-pane__status")?.textContent).toContain("14d cap");

      // Explicit lookback 7d clears transient expansion
      act(() => {
        useChartSettingsStore.getState().setHistoryLookbackDays(7);
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "1m", days: 7 });

      // 401 auth error in Auto mode with active 32d expansion clears transient state and invokes onAuthError
      vi.setSystemTime(new Date(nowSec * 1000));
      act(() => {
        useChartSettingsStore.getState().setHistoryLookbackDays(null);
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "135m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          onAuthError={onAuthError}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      getVisibleRangeMock.mockReturnValue({ from: thirtyDaysAgo, to: thirtyDaysAgo + 16200 });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 5, to: 10 });
      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "5m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          onAuthError={onAuthError}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.at(-1)?.[0]).toMatchObject({ timeframe: "5m", days: 32 });

      fetchBarsMock.mockRejectedValueOnce(new ApiError(401, "unauthorized"));
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "auth",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(onAuthError).toHaveBeenCalledWith(401, "API error 401: unauthorized");

      // Subsequent resync after 401 does NOT reuse cleared transient 32d expansion
      act(() => {
        fakeWs.emitResyncRequired({
          type: "resync_required",
          reason: "post-401",
          contract_id: "CON.F.US.MES.H26",
        });
      });
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(fetchBarsMock.mock.calls.at(-1)?.[0].days).toBeUndefined();
      view.unmount();
    } finally {
      vi.useRealTimers();
    }
  });

  it("coordinates two-pane Date range sync, empty-pane inbound queueing, wheel/drag supersession, and overlay endpoint preservation", async () => {
    /**
     * Contract:
     * 1. Pane A TF switch suppresses intermediate echoes to Pane B and AgentStore, then publishes
     *    settled range once after 1 rAF; ordinary click & drawing drag never supersede.
     * 2. Inbound range/center while empty queues pendingInboundSync and applies on populated load.
     * 3. Pre-draw wheel and window mousemove (in cursor mode) supersede with user_focus and
     *    publish once on settle; overtaking overlay update preserves broadcastOnSettle and
     *    independently re-resolves surviving candle endpoints via timeToIndex(t, false).
     * Defect caught: Echo leaks on TF switch, dropped broadcastOnSettle on overlay overtake,
     * ordinary clicks superseding restore, or overlay endpoint removal shifting candle bounds.
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    let currentSharedTimes = bars135m.map((b) => b.time);
    timeToIndexImpl = (t: number) => {
      const idx = currentSharedTimes.indexOf(t);
      return idx >= 0 ? idx : null;
    };

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: true,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    // Switch 135m -> 15m with Date range sync enabled
    getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });

    const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
    setVisibleLogicalRangeMock.mockImplementationOnce(() => {
      // Simulate synchronous + async intermediate callbacks before settle
      visibleRangeHandlers.forEach((h) => h({ from: bars15m[0]!.time, to: bars15m[119]!.time }));
      getVisibleRangeMock.mockReturnValue(settled15mRange);
    });

    currentSharedTimes = bars15m.map((b) => b.time);
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Before 1 rAF settles: zero echoes to peerPane or stale range in AgentStore
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // Ordinary click before settle must NOT supersede tf_plan
    const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
    fireEvent.pointerDown(canvas, { clientX: 200, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });
    fireEvent.pointerUp(canvas, { clientX: 200, clientY: 200, button: 0, pointerType: "mouse", pointerId: 1 });

    // Overtaking indicator update in same frame preserves broadcastOnSettle and re-applies tf_plan
    setVisibleLogicalRangeMock.mockClear();
    currentSharedTimes = [baseTime - 900, ...bars15m.map((b) => b.time), baseTime + 120 * 900];
    act(() => {
      useAgentStore.setState({
        indicatorsByPane: {
          "pane-1": [
            {
              indicator_id: "ind-1",
              name: "EMA",
              tier: "rule_spec",
              spec_digest: "d1",
              confirmation_timing: "on_bar_close",
              repaint_allowed: false,
              applied_at_utc: baseTime,
              computed_replay_cursor_time: null,
              outputs: {
                lines: [
                  {
                    id: "ema",
                    name: "EMA",
                    kind: "line",
                    pane: "main",
                    color: "#38bdf8",
                    points: [
                      { time: baseTime - 900, value: 4999 },
                      { time: baseTime + 120 * 900, value: 5120 },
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
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 19, to: 55 });

    // Now flush 1 rAF -> publishes settled range once to peerPane and AgentStore
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(settled15mRange);
    expect(useAgentStore.getState().visibleRangesByPane["pane-1"]).toEqual(settled15mRange);

    // Removing ephemeral overlay endpoints re-resolves surviving candle bounds via timeToIndex(t, false)
    peerPane.applyVisibleTimeRange.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    getVisibleRangeMock.mockReturnValue({ from: baseTime - 900, to: bars15m[54]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 0, to: 55 });
    currentSharedTimes = bars15m.map((b) => b.time);
    act(() => {
      useAgentStore.setState({ indicatorsByPane: { "pane-1": [] } });
    });
    // Left endpoint anchored at surviving bars15m[0].time -> idx 0, right at bars15m[54].time -> idx 54
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 0, to: 54 });
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // Pre-draw wheel supersession during an active programmatic op wins and publishes once
    const deferred45m = createDeferred<BarsResponse>();
    fetchBarsMock.mockReturnValueOnce(deferred45m.promise);
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "45m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    // Inbound range while empty queues pendingInboundSync and applies on load without echoing
    const inboundRange = { from: bars15m[5]!.time as never, to: bars15m[25]!.time as never };
    syncController.onVisibleTimeRangeChange("pane-2", inboundRange);
    setVisibleRangeMock.mockClear();
    await act(async () => {
      deferred45m.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "45m" });
      await deferred45m.promise;
    });
    expect(setVisibleRangeMock).toHaveBeenCalledWith(inboundRange);

    // Simulate wheel before rAF settles -> supersedes with user_focus and publishes once on settle
    const wheelRange = { from: bars15m[10]!.time, to: bars15m[30]!.time };
    getVisibleRangeMock.mockReturnValue(wheelRange);
    getVisibleLogicalRangeMock.mockReturnValue({ from: 10, to: 30 });
    setVisibleLogicalRangeMock.mockClear();
    fireEvent.wheel(canvas, { deltaY: -100 });
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 10, to: 30 });
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(wheelRange);

    // Simulate native drag (window mousemove) during an active inbound_range op -> supersedes and publishes once
    peerPane.applyVisibleTimeRange.mockClear();
    syncController.onVisibleTimeRangeChange("pane-2", inboundRange);
    const dragRange = { from: bars15m[15]!.time, to: bars15m[35]!.time };
    setVisibleLogicalRangeMock.mockClear();
    fireEvent.mouseDown(canvas, { button: 0, clientX: 200, clientY: 200 });
    getVisibleRangeMock.mockReturnValue(dragRange);
    getVisibleLogicalRangeMock.mockReturnValue({ from: 15, to: 35 });
    fireEvent.mouseMove(window, { buttons: 1, clientX: 240, clientY: 200 });
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 15, to: 35 });
    fireEvent.mouseUp(window, { button: 0 });
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(dragRange);
    view.unmount();
  });

  it("consumes pendingInboundSync after populated -> empty resync -> recovery and preserves pending tf_plan across same-target refetch before rAF", async () => {
    /**
     * Contract:
     * 1. When an already-loaded target receives an empty same-target resync ([]), an inbound
     *    sync range queued while barsRef is empty is consumed via setVisibleRange once bars
     *    recover (without fitContent or peer echo).
     * 2. When a same-target refetch resolves while a tf_plan programmatic op is still active
     *    (pre-rAF), tf_plan is re-applied on the refreshed bars with broadcastOnSettle=true
     *    preserved so 1 rAF publishes the settled range once.
     * Defect caught: G4 P1-01 (dropped pendingInboundSync after empty resync) and P1-02
     * (same-target refetch overwriting active tf_plan and dropping broadcastOnSettle).
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    // 1. Populated -> same-target empty resync -> inbound sync queued -> recovery consumes it
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "empty-gap",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const queuedRange = { from: bars15m[8]!.time as never, to: bars15m[24]!.time as never };
    syncController.onVisibleTimeRangeChange("pane-2", queuedRange);

    fitContentMock.mockClear();
    setVisibleRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "recovered",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(setVisibleRangeMock).toHaveBeenCalledWith(queuedRange);
    expect(fitContentMock).not.toHaveBeenCalled();
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // 2. Active tf_plan pre-rAF survives same-target refetch and still broadcasts on settle
    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "135m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });
    const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
    getVisibleRangeMock.mockReturnValueOnce({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    setVisibleLogicalRangeMock.mockImplementation(() => {
      getVisibleRangeMock.mockReturnValue(settled15mRange);
    });

    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Before rAF settles, a same-target resync arrives
    setVisibleLogicalRangeMock.mockClear();
    fitContentMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "same-target-ack-race",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Must re-apply tf_plan { from: 18, to: 54 }, NOT fitContent or pre-draw snapshot, and must still settle once
    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 18, to: 54 });
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(settled15mRange);

    view.unmount();
  });

  it("ignores zero-delta and locked-interaction wheel events while dropping cross-scope pendingInboundSync", async () => {
    /**
     * Contract:
     * 1. Zero-delta wheel (deltaX=0, deltaY=0) or wheel while chart scroll/scale is locked by
     *    an active drawing placement/drag does NOT supersede an active tf_plan op.
     * 2. Inbound sync queued while empty in Scope B (MNQ) is cleared when switching to Scope C
     *    (MES) before Scope B loads bars.
     * Defect caught: G4 P1-03 (zero-delta/locked wheel supersession) and P2-F06-02
     * (pendingInboundSync leaking across empty scopes).
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    const deferredScopeB = createDeferred<BarsResponse>();
    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockReturnValueOnce(deferredScopeB.promise)
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MYM.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });
    const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
    const wheelBogusRange = { from: bars15m[40]!.time, to: bars15m[60]!.time };
    getVisibleRangeMock.mockReturnValueOnce({ from: bars135m[2]!.time, to: bars135m[6]!.time });

    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 600,
      height: 400,
      right: 600,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });
    getVisibleRangeMock.mockReturnValue(wheelBogusRange);
    getVisibleLogicalRangeMock.mockReturnValue({ from: 40, to: 60 });

    // 1a. Zero-delta wheel must NOT supersede tf_plan
    setVisibleLogicalRangeMock.mockClear();
    fireEvent.wheel(canvas, { deltaX: 0, deltaY: 0 });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

    // 1b. Non-zero wheel while drawing draft locks handleScroll/handleScale must NOT supersede tf_plan
    act(() => {
      useDrawingStore.getState().setActiveTool("trendline");
    });
    fireEvent.pointerDown(canvas, {
      clientX: 200,
      clientY: 200,
      button: 0,
      pointerType: "mouse",
      pointerId: 9,
    });
    fireEvent.wheel(canvas, { deltaY: -120 });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

    // Release draft lock via Escape and settle tf_plan cleanly
    fireEvent.keyDown(window, { key: "Escape" });
    getVisibleRangeMock.mockReturnValue(settled15mRange);
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(settled15mRange);

    // 2. Scope A (MES) -> Scope B (MNQ, still empty/pending) + inbound sync -> Scope C (MYM)
    peerPane.applyVisibleTimeRange.mockClear();
    view.rerender(
      <ChartPane
        pane={{ ...pane, root_symbol: "MNQ", timeframe: "15m" }}
        contractId="CON.F.US.MNQ.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );

    const mnqInbound = { from: bars15m[5]!.time as never, to: bars15m[15]!.time as never };
    syncController.onVisibleTimeRangeChange("pane-2", mnqInbound);

    fitContentMock.mockClear();
    setVisibleRangeMock.mockClear();
    view.rerender(
      <ChartPane
        pane={{ ...pane, root_symbol: "MYM", timeframe: "15m" }}
        contractId="CON.F.US.MYM.H26"
        activeFeedLive={false}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Scope C must NOT apply Scope B's queued inbound sync; must run initial fitContent()
    expect(setVisibleRangeMock).not.toHaveBeenCalledWith(mnqInbound);
    expect(fitContentMock).toHaveBeenCalledTimes(1);
    deferredScopeB.resolve({ ...makeBarsResponse("CON.F.US.MNQ.H26", []), timeframe: "15m" });
    view.unmount();
  });

  it("ignores sub-5px unmoved mousemove, guards reset_view pre-settle AgentStore & same-target refetch, and keeps hasUsableBarsForTarget across empty resync without inbound sync", async () => {
    /**
     * Contract:
     * 1. Unmoved primary-button mousemove (<5px and unchanged logical range) does NOT supersede an
     *    active tf_plan or publish to peer; >=5px movement DOES supersede and publish on settle.
     * 2. Explicit reset_view (Alt+R) suppresses intermediate pre-settle visibleTimeRangeChange
     *    reports to AgentStore until rAF settles, and survives a same-target refetch arriving
     *    before rAF (re-applying fitContent rather than reverting to pre-Reset zoom).
     * 3. Populated target -> empty resync ([]) -> populated resync (no inbound sync) does NOT
     *    clear hasUsableBarsForTargetRef or call fitContent(), restoring the chart logical range.
     * Defect caught: G4 Round 2 P1-01 (sub-5px mousemove click supersession), P1-02/P2-F06-01
     * (Reset clobbered by refetch), P1-03/P2-F06-02 (pre-settle AgentStore noise on Reset),
     * and P1-04 (empty resync forcing fitContent() on recovery without inbound sync).
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    // Switch 135m -> 15m (tf_plan active pre-rAF)
    getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });
    const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
    setVisibleLogicalRangeMock.mockImplementationOnce(() => {
      getVisibleRangeMock.mockReturnValue(settled15mRange);
      getVisibleLogicalRangeMock.mockReturnValue({ from: 18, to: 54 });
    });

    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // 1a. Sub-5px jitter (delta 2px, unchanged logical range) must NOT supersede tf_plan
    const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
    setVisibleLogicalRangeMock.mockClear();
    fireEvent.mouseDown(canvas, { button: 0, clientX: 200, clientY: 200 });
    fireEvent.mouseMove(window, { buttons: 1, clientX: 202, clientY: 202 });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // 1b. >=5px move DOES supersede tf_plan and broadcasts panned range on settle
    const pannedRange = { from: bars15m[22]!.time, to: bars15m[58]!.time };
    getVisibleRangeMock.mockReturnValue(pannedRange);
    getVisibleLogicalRangeMock.mockReturnValue({ from: 22, to: 58 });
    fireEvent.mouseMove(window, { buttons: 1, clientX: 206, clientY: 200 });
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 22, to: 58 });
    fireEvent.mouseUp(window, { button: 0 });
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(pannedRange);

    // 2. Reset chart view (Alt+R) suppresses intermediate AgentStore report and survives pre-rAF refetch
    const intermediateResetRange = { from: bars15m[0]!.time, to: bars15m[2]!.time };
    const settledFullRange = { from: bars15m[0]!.time, to: bars15m[119]!.time };
    getVisibleRangeMock.mockReturnValue(pannedRange);
    useAgentStore.getState().reportPaneVisibleTimeRange("pane-1", pannedRange);

    fitContentMock.mockClear();
    fitContentMock.mockImplementation(() => {
      visibleRangeHandlers.forEach((h) => h(intermediateResetRange));
      getVisibleRangeMock.mockReturnValue(settledFullRange);
      getVisibleLogicalRangeMock.mockReturnValue({ from: 0, to: 119 });
    });

    fireEvent.keyDown(window, { key: "r", altKey: true });
    expect(fitContentMock).toHaveBeenCalledTimes(1);
    // Pre-settle intermediate callback must NOT overwrite AgentStore
    expect(useAgentStore.getState().visibleRangesByPane["pane-1"]).toEqual(pannedRange);

    // Same-target refetch arrives BEFORE rAF settles -> preserves reset_view (re-runs fitContent)
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "pre-reset-settle",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fitContentMock).toHaveBeenCalledTimes(1);
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

    flushRaf();
    expect(useAgentStore.getState().visibleRangesByPane["pane-1"]).toEqual(settledFullRange);

    // 3. Populated -> empty resync ([]) -> populated resync (no inbound sync) preserves hasUsableBarsForTargetRef
    const zoomedLogical = { from: 40, to: 70 };
    const zoomedTime = { from: bars15m[40]!.time, to: bars15m[70]!.time };
    getVisibleLogicalRangeMock.mockReturnValue(zoomedLogical);
    getVisibleRangeMock.mockReturnValue(zoomedTime);

    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "empty-transient",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "recovered-no-inbound",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith(zoomedLogical);

    view.unmount();
  });

  it("ignores vertical non-panning mousemove, suppresses isNewTarget setData([]) echoes, and propagates setData errors without consuming pendingRestore", async () => {
    /**
     * Contract:
     * 1. When origin.logicalRange is available, vertical/non-panning mousemove (dx=0, dy=20 with
     *    unchanged logicalRange) does NOT supersede an active tf_plan or publish to peers;
     *    only logicalRange change triggers supersession.
     * 2. Wrapping isNewTarget setData([]) in clear_series guard suppresses intermediate visible-range
     *    callbacks (both synchronous and pre-rAF) from reaching LayoutSyncController or AgentStore.
     * 3. A series setData() error during fetchBars.then propagates to error handling (reporting
     *    error status instead of loaded bar count) and preserves pendingRestoreRef so retry recovers.
     * Defect caught: G4 Round 3 P1-01/P2-F06-01 (vertical mousemove supersession), P1-02 (unguarded
     * setData([]) range leak), and P1-03 (swallowed setData exception falsely claiming success).
     */
    vi.useFakeTimers();
    try {
      let nextId = 1;
      const rafCallbacks = new Map<number, FrameRequestCallback>();
      vi.stubGlobal(
        "requestAnimationFrame",
        vi.fn((cb: FrameRequestCallback) => {
          const id = nextId++;
          rafCallbacks.set(id, cb);
          return id;
        }),
      );
      vi.stubGlobal(
        "cancelAnimationFrame",
        vi.fn((id: number) => {
          rafCallbacks.delete(id);
        }),
      );
      const flushRaf = () => {
        const entries = Array.from(rafCallbacks.entries());
        rafCallbacks.clear();
        for (const [, cb] of entries) {
          cb(16);
        }
      };

      const baseTime = 1_700_000_000;
      const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
      const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

      fetchBarsMock
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

      const coordinator = new PaneFetchCoordinator();
      const fakeWs = createFakeWsClient();
      const syncController = new LayoutSyncController({
        symbol: false,
        interval: false,
        crosshair: false,
        time: false,
        dateRange: true,
      });
      const peerPane = {
        paneId: "pane-2",
        applyCrosshairTime: vi.fn(),
        applyLockedVerticalTime: vi.fn(),
        applyVisibleTimeRange: vi.fn(),
        centerOnTime: vi.fn(),
      };
      syncController.registerPane(peerPane);

      const pane: PaneConfig = {
        pane_id: "pane-1",
        root_symbol: "MES",
        timeframe: "135m",
        live_mode: false,
        playback_mode: "live",
      };

      const view = render(
        <ChartPane
          pane={pane}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          syncController={syncController}
        />,
      );
      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      flushRaf();
      peerPane.applyVisibleTimeRange.mockClear();

      // Switch 135m -> 15m and inject synchronous + pre-rAF callbacks during isNewTarget setData([])
      getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
      getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });

      const deferred15m = createDeferred<BarsResponse>();
      fetchBarsMock.mockReset();
      fetchBarsMock
        .mockReturnValueOnce(deferred15m.promise)
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
        .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

      const overlayOnlyRange = { from: baseTime - 3600, to: baseTime + 3600 };
      candleSetData.mockImplementationOnce(() => {
        // Synchronous visible-range callback triggered by setData([])
        visibleRangeHandlers.forEach((h) => h(overlayOnlyRange));
      });

      view.rerender(
        <ChartPane
          pane={{ ...pane, timeframe: "15m" }}
          contractId="CON.F.US.MES.H26"
          activeFeedLive={false}
          isActive={true}
          wsClient={fakeWs.client}
          coordinator={coordinator}
          syncController={syncController}
        />,
      );

      // Simulate async LWC callback on empty series while clear_series is pending pre-rAF
      visibleRangeHandlers.forEach((h) => h(overlayOnlyRange));
      expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();
      expect(useAgentStore.getState().visibleRangesByPane["pane-1"]).toBeUndefined();

      // First 15m setData throws -> must route to error handler & preserve pendingRestoreRef
      candleSetData.mockImplementationOnce(() => {
        throw new Error("series-write-failed");
      });
      await act(async () => {
        deferred15m.resolve({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });
        await deferred15m.promise;
        await Promise.resolve();
        await Promise.resolve();
      });

      const statusText = document.querySelector(".chart-pane__status")?.textContent ?? "";
      expect(statusText).toContain("error: series-write-failed");
      expect(statusText).not.toContain("120 bars");
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();

      // Retry recovers and consumes preserved pendingRestoreRef (tf_plan for bars135m[2..6] -> bars15m[18..54])
      const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
      setVisibleLogicalRangeMock.mockImplementationOnce(() => {
        getVisibleRangeMock.mockReturnValue(settled15mRange);
        getVisibleLogicalRangeMock.mockReturnValue({ from: 18, to: 54 });
      });
      fitContentMock.mockClear();
      setVisibleLogicalRangeMock.mockClear();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1500);
        await Promise.resolve();
        await Promise.resolve();
      });

      expect(fitContentMock).not.toHaveBeenCalled();
      expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 18, to: 54 });
      expect(document.querySelector(".chart-pane__status")?.textContent).toContain("120 bars");

      // Vertical mousemove (dx=0, dy=20, logicalChanged=false) must NOT supersede active tf_plan
      const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
      setVisibleLogicalRangeMock.mockClear();
      peerPane.applyVisibleTimeRange.mockClear();
      fireEvent.mouseDown(canvas, { button: 0, clientX: 200, clientY: 200 });
      fireEvent.mouseMove(window, { buttons: 1, clientX: 200, clientY: 220 });
      expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
      expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

      // Horizontal pan changing logicalRange DOES supersede and publish panned range on settle
      const pannedRange = { from: bars15m[22]!.time, to: bars15m[58]!.time };
      getVisibleRangeMock.mockReturnValue(pannedRange);
      getVisibleLogicalRangeMock.mockReturnValue({ from: 22, to: 58 });
      fireEvent.mouseMove(window, { buttons: 1, clientX: 204, clientY: 220 });
      expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 22, to: 58 });
      fireEvent.mouseUp(window, { button: 0 });
      flushRaf();
      expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
      expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(pannedRange);

      view.unmount();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps inbound range across mousedown + vertical mousemove and preserves reset_view across an intermediate empty refetch", async () => {
    /**
     * Contract:
     * 1. When mousedown captures range X, an independent programmatic inbound range Y updates the
     *    axis, and a purely vertical mousemove (dx=0, dy=20) fires, the pane does NOT misattribute
     *    the programmatic logical delta to the mouse drag -> keeps range Y with 0 peer echoes.
     * 2. Triggering Reset chart view (Alt+R) followed pre-rAF by an empty same-target refetch ([])
     *    preserves the active reset_view op so a subsequent populated same-target refetch executes
     *    fitContent() rather than falling back to stale zoom.
     * Defect caught: G4 H2 P1-03 (programmatic delta triggering vertical-drag supersession) and
     * P1-02 (empty same-target refetch overwriting active reset_view with clear_series).
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars15m = Array.from({ length: 100 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "15m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    // 1. Mousedown at range X -> inbound sync applies range Y -> vertical mousemove (dx=0, dy=20)
    const rangeXTime = { from: bars15m[10]!.time, to: bars15m[30]!.time };
    const rangeYTime = { from: bars15m[40]!.time as never, to: bars15m[60]!.time as never };
    getVisibleRangeMock.mockReturnValue(rangeXTime);
    getVisibleLogicalRangeMock.mockReturnValue({ from: 10, to: 30 });

    const canvas = document.querySelector(".chart-pane__canvas") as HTMLElement;
    fireEvent.mouseDown(canvas, { button: 0, clientX: 200, clientY: 200 });

    setVisibleRangeMock.mockImplementationOnce(() => {
      getVisibleRangeMock.mockReturnValue(rangeYTime);
      getVisibleLogicalRangeMock.mockReturnValue({ from: 40, to: 60 });
    });
    setVisibleLogicalRangeMock.mockClear();
    syncController.onVisibleTimeRangeChange("pane-2", rangeYTime);
    expect(setVisibleRangeMock).toHaveBeenCalledWith(rangeYTime);

    fireEvent.mouseMove(window, { buttons: 1, clientX: 200, clientY: 220 });
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
    fireEvent.mouseUp(window, { button: 0 });
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    // 2. Reset chart view (Alt+R) -> empty same-target refetch pre-rAF -> populated same-target refetch
    fitContentMock.mockClear();
    fireEvent.keyDown(window, { key: "r", altKey: true });
    expect(fitContentMock).toHaveBeenCalledTimes(1);

    // Empty same-target refetch pre-rAF must preserve reset_view
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "empty-during-reset",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Next populated same-target refetch pre-rAF must still execute fitContent()
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "recovered-during-reset",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).toHaveBeenCalledTimes(1);
    expect(setVisibleLogicalRangeMock).not.toHaveBeenCalled();
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();

    view.unmount();
  });

  it("preserves pending tf_plan across an intermediate empty same-target resync pre-rAF", async () => {
    /**
     * Contract: When a TF switch applies tf_plan and a transient empty same-target resync ([])
     * arrives before rAF settles, active tf_plan (with its candle endpoints and broadcastOnSettle)
     * is preserved across the empty intermediate load and re-applied when bars recover pre-rAF.
     * Defect caught: G4 P1-01/P2-01 (clearSeriesProgrammatically overwriting active tf_plan
     * with clear_series on transient empty same-target resync).
     */
    let nextId = 1;
    const rafCallbacks = new Map<number, FrameRequestCallback>();
    vi.stubGlobal(
      "requestAnimationFrame",
      vi.fn((cb: FrameRequestCallback) => {
        const id = nextId++;
        rafCallbacks.set(id, cb);
        return id;
      }),
    );
    vi.stubGlobal(
      "cancelAnimationFrame",
      vi.fn((id: number) => {
        rafCallbacks.delete(id);
      }),
    );
    const flushRaf = () => {
      const entries = Array.from(rafCallbacks.entries());
      rafCallbacks.clear();
      for (const [, cb] of entries) {
        cb(16);
      }
    };

    const baseTime = 1_700_000_000;
    const bars135m = Array.from({ length: 30 }, (_, i) => makeBar(baseTime + i * 8100, 5000 + i));
    const bars15m = Array.from({ length: 120 }, (_, i) => makeBar(baseTime + i * 900, 5000 + i));

    fetchBarsMock
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars135m), timeframe: "135m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", []), timeframe: "15m" })
      .mockResolvedValueOnce({ ...makeBarsResponse("CON.F.US.MES.H26", bars15m), timeframe: "15m" });

    const coordinator = new PaneFetchCoordinator();
    const fakeWs = createFakeWsClient();
    const syncController = new LayoutSyncController({
      symbol: false,
      interval: false,
      crosshair: false,
      time: false,
      dateRange: true,
    });
    const peerPane = {
      paneId: "pane-2",
      applyCrosshairTime: vi.fn(),
      applyLockedVerticalTime: vi.fn(),
      applyVisibleTimeRange: vi.fn(),
      centerOnTime: vi.fn(),
    };
    syncController.registerPane(peerPane);

    const pane: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "135m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={pane}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    flushRaf();
    peerPane.applyVisibleTimeRange.mockClear();

    getVisibleRangeMock.mockReturnValue({ from: bars135m[2]!.time, to: bars135m[6]!.time });
    getVisibleLogicalRangeMock.mockReturnValue({ from: 2, to: 6 });
    const settled15mRange = { from: bars15m[18]!.time, to: bars15m[54]!.time };
    setVisibleLogicalRangeMock.mockImplementation(() => {
      getVisibleRangeMock.mockReturnValue(settled15mRange);
      getVisibleLogicalRangeMock.mockReturnValue({ from: 18, to: 54 });
    });

    view.rerender(
      <ChartPane
        pane={{ ...pane, timeframe: "15m" }}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        isActive={true}
        wsClient={fakeWs.client}
        coordinator={coordinator}
        syncController={syncController}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 18, to: 54 });

    // Pre-rAF empty same-target resync must preserve active tf_plan instead of replacing with clear_series
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "empty-during-tf-plan",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Next populated same-target resync pre-rAF re-applies preserved tf_plan endpoints & settles once
    fitContentMock.mockClear();
    setVisibleLogicalRangeMock.mockClear();
    act(() => {
      fakeWs.emitResyncRequired({
        type: "resync_required",
        reason: "recovered-during-tf-plan",
        contract_id: "CON.F.US.MES.H26",
      });
    });
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(fitContentMock).not.toHaveBeenCalled();
    expect(setVisibleLogicalRangeMock).toHaveBeenCalledWith({ from: 18, to: 54 });
    expect(peerPane.applyVisibleTimeRange).not.toHaveBeenCalled();
    flushRaf();
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(peerPane.applyVisibleTimeRange).toHaveBeenCalledWith(settled15mRange);

    view.unmount();
  });

  it("renders TM Table header toggle from mtf_table_spec.eligible, toggles without dropping chart line, and honors plotInsets & position overrides", async () => {
    /**
     * Contract:
     * 1. When trendMagicTableVisible=false after reload and outputs.tables is empty/suppressed,
     *    TM Table: Off button remains visible via mtf_table_spec.eligible while Trend Magic chart line stays rendered.
     * 2. Clicking TM Table: Off dispatches table_shown GET refresh and renders <TrendMagicMtfTable /> for the
     *    newest eligible indicator (ignoring eligible=false); clicking TM Table: On hides table and retains line.
     * 3. top_right default vs bottom_right override clears plotInsets.scrollBtnBottom + 36 when Scroll to recent is visible,
     *    and adapts rightOffsetPx to left vs right scale placement.
     * Defect caught: Disappearing toggle button when hidden, line removal on hide, or table overlapping price scale / scroll button.
     */
    const t0 = 1700000000;
    const t1 = 1700000900;
    const bars = [makeBar(t0, 5000), makeBar(t1, 5010)];
    fetchBarsMock.mockResolvedValue(makeBarsResponse("CON.F.US.MES.H26", bars));
    fetchAgentIndicatorsMock.mockReset();

    const tmOlder: import("../api/types").AgentActiveIndicator = {
      indicator_id: "tm-older",
      name: "TM Older",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-tm-older",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 100,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [
          {
            id: "tm-older-line",
            name: "TM Older",
            kind: "trend_magic",
            pane: "main",
            color: "#2962ff",
            points: [{ time: t0, value: 4998 }],
          },
        ],
        markers: [],
        boxes: [],
      },
    };
    const tmPrimaryNoTables: import("../api/types").AgentActiveIndicator = {
      indicator_id: "agent-trend-magic-20-5",
      name: "Trend Magic (20, 5, 1.0)",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-tm-primary",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 200,
      mtf_table_spec: {
        eligible: true,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: {
        lines: [
          {
            id: "tm-primary-line",
            name: "Trend Magic",
            kind: "trend_magic",
            pane: "main",
            color: "#2962ff",
            points: [
              { time: t0, value: 4999.5 },
              { time: t1, value: 5005.25 },
            ],
          },
        ],
        markers: [],
        boxes: [],
      },
    };
    const tmDisabledNewest: import("../api/types").AgentActiveIndicator = {
      indicator_id: "tm-disabled",
      name: "TM Disabled",
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: "dig-tm-disabled",
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: 300,
      mtf_table_spec: {
        eligible: false,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    };
    const tmPrimaryWithTables: import("../api/types").AgentActiveIndicator = {
      ...tmPrimaryNoTables,
      outputs: {
        ...tmPrimaryNoTables.outputs,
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
            as_of_time: t1,
            rows: [
              {
                timeframe: "405m",
                level: 5005.25,
                is_bull: true,
                direction: "bull",
                bar_time: t0,
                bar_close_time: t1,
                is_forming: true,
                status: "ok",
              },
              {
                timeframe: "135m",
                level: 5002.5,
                is_bull: false,
                direction: "bear",
                bar_time: t0,
                bar_close_time: t1,
                is_forming: false,
                status: "ok",
              },
            ],
          },
        ],
      },
    };

    // Start hidden (reload simulation with suppressed tables)
    useChartSettingsStore.getState().setTrendMagicTableVisible(false);
    useChartSettingsStore.getState().setTrendMagicTablePosition(null);
    useAgentStore.setState({
      indicatorScopeByPane: { "pane-1": "MES|CON.F.US.MES.H26|405m|0" },
      indicatorsByPane: { "pane-1": [tmOlder, tmPrimaryNoTables, tmDisabledNewest] },
    });
    fetchAgentIndicatorsMock.mockResolvedValue({
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 4,
      replay_cursor_time: null,
      replay_cutoff_utc: null,
      indicators: [tmOlder, tmPrimaryWithTables, tmDisabledNewest],
    });

    const wsFake = createFakeWsClient();
    const coordinator = new PaneFetchCoordinator();
    const paneConfig: PaneConfig = {
      pane_id: "pane-1",
      root_symbol: "MES",
      timeframe: "405m",
      live_mode: false,
      playback_mode: "live",
    };

    const view = render(
      <ChartPane
        pane={paneConfig}
        contractId="CON.F.US.MES.H26"
        activeFeedLive={false}
        wsClient={wsFake.client}
        coordinator={coordinator}
      />,
    );
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    // Header button visible as TM Table: Off even while table is hidden & outputs.tables is absent
    const tmToggleBtn = screen.getByRole("button", { name: "TM Table: Off" });
    expect(tmToggleBtn.getAttribute("aria-pressed")).toBe("false");
    expect(screen.queryByRole("table", { name: "Trend Magic Multi-Timeframe Table" })).toBeNull();
    // Trend Magic line must still be plotted on the chart
    expect(lineSetData).toHaveBeenCalledWith(
      expect.arrayContaining([
        expect.objectContaining({ time: t0, value: 4999.5 }),
        expect.objectContaining({ time: t1, value: 5005.25 }),
      ]),
    );

    // Click TM Table: Off -> triggers table_shown GET refresh and displays floating table
    fetchAgentIndicatorsMock.mockClear();
    await act(async () => {
      fireEvent.click(tmToggleBtn);
      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(useChartSettingsStore.getState().trendMagicTableVisible).toBe(true);
    expect(tmToggleBtn.textContent).toBe("TM Table: On");
    expect(tmToggleBtn.getAttribute("aria-pressed")).toBe("true");
    expect(fetchAgentIndicatorsMock).toHaveBeenCalledTimes(1);

    const tableEl = screen.getByRole("table", {
      name: "Trend Magic Multi-Timeframe Table",
    });
    expect(within(tableEl).getByText("405m")).toBeTruthy();
    expect(within(tableEl).getByText("5005.25")).toBeTruthy();
    const tableWrap = tableEl.parentElement as HTMLElement;
    expect(tableWrap.dataset.position).toBe("top_right");

    // Override position to bottom_right + scroll left -> clears scrollBtnBottom + 36 & left/right scale insets
    scrollPositionMock.mockReturnValue(-6);
    leftPriceScaleWidthMock.mockReturnValue(72);
    timeScaleWidthMock.mockReturnValue(528);
    const leftScaleSettings = cloneChartSettings(useChartSettingsStore.getState().settings);
    leftScaleSettings.scales.scalesPlacement = "left";
    act(() => {
      useChartSettingsStore.getState().setTrendMagicTablePosition("bottom_right");
      useChartSettingsStore.getState().updateSettings(leftScaleSettings);
      for (const h of visibleRangeHandlers) {
        h({ from: t0, to: t0 + 300 });
      }
    });

    const scrollBtn = screen.getByRole("button", { name: "Scroll to the most recent bar" }) as HTMLElement;
    const scrollBottom = Number.parseFloat(scrollBtn.style.bottom);
    expect(tableWrap.dataset.position).toBe("bottom_right");
    expect(tableWrap.style.right).toBe("12px");
    expect(tableWrap.style.bottom).toBe(`${scrollBottom + 36}px`);

    // Switching back to right scale shifts rightOffsetPx with right price scale width
    leftPriceScaleWidthMock.mockReturnValue(0);
    timeScaleWidthMock.mockReturnValue(528);
    const rightScaleSettings = cloneChartSettings(useChartSettingsStore.getState().settings);
    rightScaleSettings.scales.scalesPlacement = "right";
    act(() => {
      useChartSettingsStore.getState().updateSettings(rightScaleSettings);
    });
    expect(tableWrap.style.right).toBe("84px");

    // Toggle back Off -> table disappears while Trend Magic line remains on chart
    lineSetData.mockClear();
    await act(async () => {
      fireEvent.click(tmToggleBtn);
      await Promise.resolve();
    });
    expect(tmToggleBtn.textContent).toBe("TM Table: Off");
    expect(screen.queryByRole("table", { name: "Trend Magic Multi-Timeframe Table" })).toBeNull();
    expect(
      useAgentStore
        .getState()
        .indicatorsByPane["pane-1"]?.find((i) => i.indicator_id === "agent-trend-magic-20-5")
        ?.outputs.lines,
    ).toHaveLength(1);

    view.unmount();
    useChartSettingsStore.getState().reset();
  });
});
