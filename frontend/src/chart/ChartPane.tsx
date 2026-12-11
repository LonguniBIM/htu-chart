import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
} from "react";
import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  createChart,
  createSeriesMarkers,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type IRange,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type LineData,
  type MouseEventParams,
  type SeriesMarker,
  type Time,
  type UTCTimestamp,
  type WhitespaceData,
} from "lightweight-charts";
import {
  MAX_WS_SUBSCRIPTIONS_PER_CLIENT,
  extractIndicatorBindingScopeKey,
  filterAgentOutputsByReplayCursor,
  getAgentOutputsMaxTime,
  isBt7hActiveIndicator,
  registerPaneCaptureProvider,
  resolveLiveStreamTimeframe,
  selectActiveTrendMagicTableIndicator,
  useAgentStore,
} from "../agent/agentStore";
import { ApiError, fetchBars } from "../api/client";
import { scheduleRetry } from "../api/retryTimer";
import {
  DEFAULT_DISPLAY_TIMEFRAMES,
  ROOT_SYMBOLS,
  formatTimeframeLabel,
  isLiveWsTimeframe,
  parseCustomInterval,
  type AgentActiveIndicator,
  type AgentIndicatorLinePoint,
  type AgentOverlayBox,
  type AgentVisibleTimeRange,
  type BarsQuality,
  type DrawingTemplateRecord,
  type DrawingUpdateInput,
  type MarketClockMetadata,
  type OhlcvBar,
  type PaneConfig,
  type PersistedDrawingType,
  type PlaybackMode,
  type RootSymbol,
  type Timeframe,
} from "../api/types";
import type { MarketWsClient } from "../api/wsClient";
import { BacktestOverlayPrimitive, type BacktestOverlayInput } from "../backtest/BacktestOverlayPrimitive";
import { useBacktestStore } from "../backtest/backtestStore";
import { DrawingContextMenu, DrawingSettingsDialog } from "../drawings/DrawingContextMenu";
import { DrawingObjectToolbar } from "../drawings/DrawingObjectToolbar";
import { DrawingsOverlayPrimitive } from "../drawings/DrawingsOverlayPrimitive";
import {
  MIN_DRAWING_TIMESTAMP_SEC,
  applyDrawingHandleDrag,
  clampPositionAnchors,
  constrainPointTo45Deg,
  getTimeframeSeconds,
  snapPriceToTick,
  snapTimeToCandle,
  snapToNearestOhlc,
  timeToX,
  xToTime,
} from "../drawings/geometry";
import {
  INSTRUMENT_SPECS,
  extractTemplateMetadata,
  type DrawingAnchor,
  type DrawingCoordinates,
  type DrawingDraft,
  type DrawingMetadataConfig,
  type DrawingRecord,
  type DrawingStyleConfig,
} from "../drawings/types";
import type {
  ChartPaneSyncHandle,
  LayoutSyncController,
  VisibleTimeRange,
} from "../layout/syncController";
import {
  filterBarsByReplayCursor,
  filterDrawingsByReplayCursor,
  filterIndicatorsByReplayCursor,
  filterMarkersByReplayCursor,
  filterTradeLinesByReplayCursor,
  filterZonesByReplayCursor,
} from "../replay/replayEngine";
import { useReplayStore } from "../replay/replayStore";
import {
  buildDrawingScopeKey,
  useDrawingStore,
  type DrawingScopeTarget,
} from "../store/drawingStore";
import { useLayoutStore } from "../store/layoutStore";
import { AnchoredPortalPopover } from "../components/AnchoredPortalPopover";
import { BarCountdownPrimitive } from "./BarCountdownPrimitive";
import { ChartContextMenu, ChartObjectTreePopover } from "./ChartContextMenu";
import { ChartSettingsDialog } from "./ChartSettingsDialog";
import { TrendMagicMtfTable } from "./TrendMagicMtfTable";
import { VerticalCursorLockPrimitive } from "./VerticalCursorLockPrimitive";
import {
  PaneCountdownController,
  buildClockRank,
  compareClockRanks,
  subscribeCountdownTick,
} from "./countdownClock";
import {
  DEFAULT_CHART_SETTINGS,
  MAX_HISTORY_LOOKBACK_DAYS,
  MIN_HISTORY_LOOKBACK_DAYS,
  formatChartTimestamp,
  formatTickMarkTimestamp,
  isMeasureShiftClickShortcut,
  normalizeHistoryLookbackDays,
  resolveDefaultLookbackDaysForTimeframe,
  resolveEffectiveLookbackDays,
  resolvePrecisionFormat,
  useChartSettingsStore,
  type ChartCrosshairStyle,
  type ChartScaleMode,
  type ChartSettings,
} from "./chartSettingsStore";
import {
  PaneFetchCoordinator,
  appendBoundedWsBar,
  buildPaneTargetKey,
  matchesWsBarTarget,
  reconcileSnapshotWithBufferedBars,
  type PaneFetchTarget,
} from "./fetchGuard";
import { snapFutureCrosshairTime } from "./futureCrosshair";
import {
  PENDING_RESTORE_TTL_MS,
  clampRightEdgeOffsetBars,
  computeTimeframeViewportPlan,
  coveringBarIndex,
  formatTimeframeCoverageNote,
  nearestBarIndex,
  resolveLookbackDaysForTfSwitch,
  type TimeframeViewportPlan,
  type TimeframeViewportSnapshot,
} from "./timeframeViewport";

export interface ChartPaneProps {
  pane: PaneConfig;
  contractId: string | null;
  activeFeedLive: boolean | null;
  wsClient: MarketWsClient;
  coordinator: PaneFetchCoordinator;
  syncController?: LayoutSyncController | undefined;
  isActive?: boolean | undefined;
  onSelectPane?: ((paneId: string) => void) | undefined;
  gridStyle?: CSSProperties | undefined;
  onSymbolChange?: ((paneId: string, symbol: RootSymbol) => void) | undefined;
  onTimeframeChange?: ((paneId: string, timeframe: Timeframe) => void) | undefined;
  onAuthError?: ((status: number, message: string) => void) | undefined;
}

const SNAPSHOT_RETRY_BACKOFF_MS = [1500, 3000, 6000] as const;
const REOPEN_RETRY_BACKOFF_MS = [1500, 3000] as const;
const PRICE_SCALE_MINIMUM_WIDTH = 68;

const LWC_SCALE_MODE_MAP: Record<ChartScaleMode, number> = {
  normal: 0,
  logarithmic: 1,
  percentage: 2,
  indexed_to_100: 3,
};

const LWC_LINE_STYLE_MAP: Record<ChartCrosshairStyle, number> = {
  solid: 0,
  dotted: 1,
  dashed: 2,
};

function toCandleDatum(
  bar: OhlcvBar,
  prevClose: number | null = null,
  settings: ChartSettings = DEFAULT_CHART_SETTINGS,
): CandlestickData<UTCTimestamp> {
  if (settings.symbol.colorBarsOnPrevClose && prevClose !== null) {
    const isUp = bar.close >= prevClose;
    return {
      time: bar.time as UTCTimestamp,
      open: bar.open,
      high: bar.high,
      low: bar.low,
      close: bar.close,
      color: settings.symbol.bodyVisible
        ? isUp
          ? settings.symbol.bodyUpColor
          : settings.symbol.bodyDownColor
        : "transparent",
      borderColor: isUp ? settings.symbol.borderUpColor : settings.symbol.borderDownColor,
      wickColor: isUp ? settings.symbol.wickUpColor : settings.symbol.wickDownColor,
    };
  }
  return {
    time: bar.time as UTCTimestamp,
    open: bar.open,
    high: bar.high,
    low: bar.low,
    close: bar.close,
  };
}

function buildCandleSeriesData(
  bars: readonly OhlcvBar[],
  settings: ChartSettings,
): CandlestickData<UTCTimestamp>[] {
  return bars.map((bar, index) =>
    toCandleDatum(bar, index > 0 ? bars[index - 1]!.close : null, settings),
  );
}

function toVolumeDatum(bar: OhlcvBar): HistogramData<UTCTimestamp> {
  return {
    time: bar.time as UTCTimestamp,
    value: bar.volume,
    color: bar.close >= bar.open ? "rgba(38, 166, 154, 0.45)" : "rgba(239, 83, 80, 0.45)",
  };
}

function resolveDefaultTemplatePayload(
  drawingType: PersistedDrawingType,
  baseMetadata?: Record<string, unknown>,
): { style?: Record<string, unknown>; metadata?: Record<string, unknown> } {
  const defaultTpl = useDrawingStore
    .getState()
    .templates.find((t) => t.drawing_type === drawingType && t.is_default === true);
  const mergedMetadata: Record<string, unknown> = { ...(baseMetadata ?? {}) };
  if (defaultTpl === undefined) {
    return Object.keys(mergedMetadata).length > 0 ? { metadata: mergedMetadata } : {};
  }
  const tplStyle = defaultTpl.style ? { ...defaultTpl.style } : {};
  const tplMeta = extractTemplateMetadata(defaultTpl.metadata);
  Object.assign(mergedMetadata, tplMeta);
  return {
    ...(Object.keys(tplStyle).length > 0 ? { style: tplStyle } : {}),
    ...(Object.keys(mergedMetadata).length > 0 ? { metadata: mergedMetadata } : {}),
  };
}

function createUserDrawingWithDefault(
  scope: DrawingScopeTarget,
  type: PersistedDrawingType,
  coordinates: DrawingCoordinates,
  baseMetadata?: Record<string, unknown>,
): void {
  const store = useDrawingStore.getState();
  const dispatch = () => {
    const tplPayload = resolveDefaultTemplatePayload(type, baseMetadata);
    void useDrawingStore.getState().createDrawing(scope, {
      type,
      coordinates,
      ...tplPayload,
    });
  };
  if (store.templatesLoaded) {
    dispatch();
    return;
  }
  const requestEpoch = store.sessionEpoch;
  void store.loadTemplates().then(() => {
    if (useDrawingStore.getState().sessionEpoch !== requestEpoch) {
      return;
    }
    dispatch();
  });
}

interface FormatLegendOptions {
  contractId?: string | null | undefined;
  prevClose?: number | null | undefined;
  settings?: ChartSettings | undefined;
  indicators?: readonly AgentActiveIndicator[] | undefined;
  replayCursorTime?: number | null | undefined;
  precisionDigits?: number | undefined;
}

function formatLegendText(
  symbol: RootSymbol,
  timeframe: Timeframe,
  bar: { open: number; high: number; low: number; close: number; volume?: number } | null,
  options?: FormatLegendOptions,
): string {
  const settings = options?.settings ?? DEFAULT_CHART_SETTINGS;
  const statusLine = settings.statusLine;
  const digits = options?.precisionDigits ?? 2;
  const titleText = statusLine.showTitle
    ? statusLine.titleMode === "symbol_contract" && options?.contractId
      ? `${symbol} (${options.contractId}) · ${timeframe}`
      : `${symbol} · ${timeframe}`
    : "";

  const indicatorParts: string[] = [];
  if (
    (statusLine.showIndicatorTitles || statusLine.showIndicatorValues) &&
    options?.indicators !== undefined
  ) {
    const replayCursorTime = options.replayCursorTime ?? null;
    for (const ind of options.indicators) {
      let indLabel = statusLine.showIndicatorTitles ? ind.name : "";
      if (statusLine.showIndicatorValues) {
        let activePt: { time: number; value: number } | null = null;
        for (const line of ind.outputs.lines) {
          for (const pt of line.points) {
            if (replayCursorTime !== null && pt.time > replayCursorTime) {
              continue;
            }
            if (typeof pt.value === "number" && Number.isFinite(pt.value)) {
              if (activePt === null || pt.time >= activePt.time) {
                activePt = { time: pt.time, value: pt.value };
              }
            }
          }
        }
        if (activePt !== null) {
          const formattedVal = activePt.value.toFixed(digits);
          indLabel = indLabel ? `${indLabel}: ${formattedVal}` : formattedVal;
        }
      }
      if (indLabel) {
        indicatorParts.push(indLabel);
      }
    }
  }
  const indicatorSuffix = indicatorParts.length > 0 ? `  |  ${indicatorParts.join(", ")}` : "";

  if (bar === null) {
    return titleText ? `${titleText} · --${indicatorSuffix}` : `--${indicatorSuffix}`;
  }

  const parts: string[] = [];
  if (titleText) {
    parts.push(titleText);
  }
  if (statusLine.showOhlc) {
    parts.push(
      `O ${bar.open.toFixed(digits)}  H ${bar.high.toFixed(digits)}  ` +
        `L ${bar.low.toFixed(digits)}  C ${bar.close.toFixed(digits)}`,
    );
  }
  if (statusLine.showBarChange) {
    const baseline =
      options?.prevClose !== undefined && options.prevClose !== null && options.prevClose !== 0
        ? options.prevClose
        : bar.open;
    const delta = bar.close - baseline;
    const pct = baseline !== 0 ? (delta / baseline) * 100 : 0;
    const sign = delta >= 0 ? "+" : "";
    parts.push(`${sign}${delta.toFixed(digits)} (${sign}${pct.toFixed(2)}%)`);
  }
  if (statusLine.showVolume && bar.volume !== undefined) {
    parts.push(`V ${bar.volume}`);
  }
  const baseText = parts.join("  ") || `${symbol} · ${timeframe}`;
  return `${baseText}${indicatorSuffix}`;
}

function formatQualityWarning(quality: BarsQuality | null): string | null {
  if (quality === null) {
    return null;
  }
  const flags: string[] = [];
  if (quality.truncated) {
    flags.push("truncated");
  }
  if (quality.provider_gap) {
    flags.push("provider gap");
  }
  if (quality.quarantined_count > 0) {
    flags.push(`${quality.quarantined_count} quarantined`);
  }
  if (flags.length === 0 && !quality.is_complete) {
    flags.push("incomplete");
  }
  return flags.length > 0 ? `Warning: ${flags.join(", ")}` : null;
}

function resolveNearestClosePrice(
  bars: readonly OhlcvBar[],
  closeByTime: ReadonlyMap<number, number>,
  timeSec: number,
  fallbackClose: number | undefined,
): number | undefined {
  const exact = closeByTime.get(timeSec);
  if (exact !== undefined) {
    return exact;
  }
  if (bars.length === 0) {
    return fallbackClose;
  }
  let lo = 0;
  let hi = bars.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (bars[mid]!.time < timeSec) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  const rightBar = bars[lo];
  const leftBar = lo > 0 ? bars[lo - 1] : undefined;
  if (leftBar === undefined) {
    return rightBar?.close ?? fallbackClose;
  }
  if (rightBar === undefined) {
    return leftBar.close;
  }
  return Math.abs(leftBar.time - timeSec) <= Math.abs(rightBar.time - timeSec)
    ? leftBar.close
    : rightBar.close;
}

interface ViewportRangeSnapshot {
  logicalRange: { from: number; to: number } | null;
  visibleRange: { from: number; to: number } | null;
  anchors: readonly { index: number; time: number }[];
  usesChartIndex: boolean;
}

type TimeToIndexFn = (time: Time, findNearest?: boolean) => number | null;

function resolveTimeToIndexFn(
  timeScale: ReturnType<IChartApi["timeScale"]> | undefined,
): TimeToIndexFn | null {
  const candidate = (timeScale as { timeToIndex?: unknown } | undefined)?.timeToIndex;
  if (typeof candidate !== "function") {
    return null;
  }
  return (candidate as TimeToIndexFn).bind(timeScale);
}

/** Snapshot logical + time ranges and prioritized bar anchors before replacing series data. */
function snapshotViewportRange(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
): ViewportRangeSnapshot {
  const timeScale = chart?.timeScale();
  const rawLogical =
    timeScale !== undefined && typeof timeScale.getVisibleLogicalRange === "function"
      ? timeScale.getVisibleLogicalRange()
      : null;
  const logicalRange =
    rawLogical !== null &&
    typeof rawLogical.from === "number" &&
    typeof rawLogical.to === "number" &&
    Number.isFinite(rawLogical.from) &&
    Number.isFinite(rawLogical.to)
      ? { from: rawLogical.from, to: rawLogical.to }
      : null;
  const rawVisible =
    timeScale !== undefined && typeof timeScale.getVisibleRange === "function"
      ? timeScale.getVisibleRange()
      : null;
  const visibleRange =
    rawVisible !== null &&
    typeof rawVisible.from === "number" &&
    typeof rawVisible.to === "number" &&
    Number.isFinite(rawVisible.from) &&
    Number.isFinite(rawVisible.to)
      ? { from: rawVisible.from, to: rawVisible.to }
      : null;
  const timeToIndexFn = resolveTimeToIndexFn(timeScale);
  const usesChartIndex = timeToIndexFn !== null;
  const anchors: { index: number; time: number }[] = [];
  if (bars.length > 0) {
    const maxIndex = bars.length - 1;
    const seenIndices = new Set<number>();
    const pushAnchor = (rawIndex: number): void => {
      const clampedIdx = Math.min(Math.max(rawIndex, 0), maxIndex);
      if (seenIndices.has(clampedIdx)) {
        return;
      }
      seenIndices.add(clampedIdx);
      const barTime = bars[clampedIdx]!.time;
      if (timeToIndexFn !== null) {
        const chartIdx = timeToIndexFn(barTime as UTCTimestamp, false);
        if (typeof chartIdx === "number" && Number.isFinite(chartIdx)) {
          anchors.push({ index: chartIdx, time: barTime });
        }
      } else {
        anchors.push({ index: clampedIdx, time: barTime });
      }
    };
    if (logicalRange !== null) {
      pushAnchor(Math.floor(logicalRange.from));
      pushAnchor(Math.floor(logicalRange.to));
    }
    pushAnchor(maxIndex);
    pushAnchor(0);
  }
  return {
    logicalRange,
    visibleRange,
    anchors,
    usesChartIndex,
  };
}

/** Apply logical range (shifted by first matching anchor delta) or fallback time range. */
function applyRestoredViewportRange(
  chart: IChartApi | null | undefined,
  snapshot: ViewportRangeSnapshot,
  bars: readonly OhlcvBar[],
): void {
  const timeScale = chart?.timeScale();
  if (timeScale === undefined) {
    return;
  }
  if (snapshot.logicalRange !== null && typeof timeScale.setVisibleLogicalRange === "function") {
    let indexShift = 0;
    if (snapshot.usesChartIndex) {
      const timeToIndexFn = resolveTimeToIndexFn(timeScale);
      if (timeToIndexFn !== null) {
        for (const anchor of snapshot.anchors) {
          const newIdx = timeToIndexFn(anchor.time as UTCTimestamp, false);
          if (typeof newIdx === "number" && Number.isFinite(newIdx)) {
            indexShift = newIdx - anchor.index;
            break;
          }
        }
      }
    } else {
      for (const anchor of snapshot.anchors) {
        const newIdx = bars.findIndex((b) => b.time === anchor.time);
        if (newIdx >= 0) {
          indexShift = newIdx - anchor.index;
          break;
        }
      }
    }
    const { from, to } = snapshot.logicalRange;
    timeScale.setVisibleLogicalRange({
      from: from + indexShift,
      to: to + indexShift,
    });
    return;
  }
  if (snapshot.visibleRange !== null) {
    const { from, to } = snapshot.visibleRange;
    timeScale.setVisibleRange({
      from: from as UTCTimestamp,
      to: to as UTCTimestamp,
    });
  }
}

const OFF_PANE_MTF_RESERVE = 2;

interface ClientOrdinarySubTracker {
  streams: Map<string, Set<string>>;
  paneIds: Set<string>;
  listeners: Set<() => void>;
}

const ordinaryChartSubsByClient = new WeakMap<MarketWsClient, ClientOrdinarySubTracker>();
const lastKnownFeedStateByClient = new WeakMap<MarketWsClient, string | null>();

function getOrCreateOrdinaryTracker(wsClient: MarketWsClient): ClientOrdinarySubTracker {
  let tracker = ordinaryChartSubsByClient.get(wsClient);
  if (tracker === undefined) {
    tracker = {
      streams: new Map(),
      paneIds: new Set(),
      listeners: new Set(),
    };
    ordinaryChartSubsByClient.set(wsClient, tracker);
  }
  return tracker;
}

function notifyOrdinarySubListeners(tracker: ClientOrdinarySubTracker): void {
  for (const listener of tracker.listeners) {
    listener();
  }
}

function registerOrdinaryChartSub(
  wsClient: MarketWsClient,
  paneId: string,
  contractId: string,
  timeframe: Timeframe,
): () => void {
  const tracker = getOrCreateOrdinaryTracker(wsClient);
  const key = `${contractId.trim().toUpperCase()}|${timeframe.trim().toLowerCase()}`;
  let holders = tracker.streams.get(key);
  if (holders === undefined) {
    holders = new Set();
    tracker.streams.set(key, holders);
  }
  holders.add(paneId);
  tracker.paneIds.add(paneId);
  notifyOrdinarySubListeners(tracker);
  return () => {
    const curHolders = tracker.streams.get(key);
    if (curHolders !== undefined) {
      curHolders.delete(paneId);
      if (curHolders.size === 0) {
        tracker.streams.delete(key);
      }
    }
    let stillPresent = false;
    for (const s of tracker.streams.values()) {
      if (s.has(paneId)) {
        stillPresent = true;
        break;
      }
    }
    if (!stillPresent) {
      tracker.paneIds.delete(paneId);
    }
    notifyOrdinarySubListeners(tracker);
  };
}

function subscribeOrdinaryChartSubCount(
  wsClient: MarketWsClient,
  listener: () => void,
): () => void {
  const tracker = getOrCreateOrdinaryTracker(wsClient);
  tracker.listeners.add(listener);
  return () => {
    tracker.listeners.delete(listener);
  };
}

function countActiveChartPaneSubscriptions(
  wsClient: MarketWsClient,
  activeFeedLive: boolean | null,
): number {
  const tracker = ordinaryChartSubsByClient.get(wsClient);
  let count = tracker?.streams.size ?? 0;
  const layoutPanes = useLayoutStore.getState().activeLayout?.panes;
  if (layoutPanes !== undefined && activeFeedLive !== null) {
    const unmountedStreamKeys = new Set<string>();
    for (const p of layoutPanes) {
      if (
        p.live_mode === activeFeedLive &&
        isLiveWsTimeframe(p.timeframe) &&
        !(tracker?.paneIds.has(p.pane_id) ?? false)
      ) {
        unmountedStreamKeys.add(`${p.root_symbol}|${p.timeframe.trim().toLowerCase()}`);
      }
    }
    count += unmountedStreamKeys.size;
  }
  return count;
}

type MtfRefusalHandler = () => void;

interface PendingMtfWireSlot {
  contractId: string;
  timeframe: string;
  cancelled: boolean;
}

interface ClientMtfAckTracker {
  pending: PendingMtfWireSlot[];
  handlersByKey: Map<string, Set<MtfRefusalHandler>>;
  hasWireSentHook: boolean;
  activeRefs: number;
  maybeDispose: () => void;
}

const mtfAckTrackersByClient = new WeakMap<MarketWsClient, ClientMtfAckTracker>();

function acquireClientMtfAckTracker(wsClient: MarketWsClient): {
  hasWireSentHook: boolean;
  enqueueFallbackSlot: (contractId: string, timeframe: string) => void;
  removeFallbackSlot: (contractId: string, timeframe: string) => void;
  registerHandler: (
    contractId: string,
    timeframe: string,
    handler: MtfRefusalHandler,
  ) => () => void;
  release: () => void;
} {
  let tracker = mtfAckTrackersByClient.get(wsClient);
  if (tracker === undefined) {
    const pending: PendingMtfWireSlot[] = [];
    const handlersByKey = new Map<string, Set<MtfRefusalHandler>>();
    const hasWireSentHook = typeof wsClient.onSubscribeFrameSent === "function";
    let removeSubscribeFrameSent = () => {};
    let removeConnectionState = () => {};
    let removeSubscribed = () => {};
    let removeError = () => {};
    const newTracker: ClientMtfAckTracker = {
      pending,
      handlersByKey,
      hasWireSentHook,
      activeRefs: 0,
      maybeDispose: () => {
        if (newTracker.activeRefs === 0 && newTracker.pending.length === 0) {
          removeSubscribeFrameSent();
          removeConnectionState();
          removeSubscribed();
          removeError();
          mtfAckTrackersByClient.delete(wsClient);
        }
      },
    };
    removeSubscribeFrameSent = hasWireSentHook
      ? wsClient.onSubscribeFrameSent((contractId, timeframe) => {
          pending.push({
            contractId: contractId.trim().toUpperCase(),
            timeframe: timeframe.trim().toLowerCase(),
            cancelled: false,
          });
        })
      : () => {};
    removeConnectionState =
      typeof wsClient.onConnectionState === "function"
        ? wsClient.onConnectionState((state) => {
            if (state === "disconnected" || state === "connecting") {
              pending.length = 0;
              newTracker.maybeDispose();
            }
          })
        : () => {};
    removeSubscribed =
      typeof wsClient.onSubscribed === "function"
        ? wsClient.onSubscribed((msg) => {
            const cid = msg.contract_id.trim().toUpperCase();
            const ackTf = msg.timeframe.trim().toLowerCase();
            const idx = pending.findIndex(
              (item) => item.contractId === cid && item.timeframe === ackTf,
            );
            if (idx >= 0) {
              pending.splice(idx, 1);
            }
            newTracker.maybeDispose();
          })
        : () => {};
    removeError =
      typeof wsClient.onError === "function"
        ? wsClient.onError((msg) => {
            if (pending.length === 0) {
              return;
            }
            if (!/subscription|limit|supported|enabled/i.test(msg.detail)) {
              return;
            }
            const refused = pending.shift();
            if (refused === undefined) {
              return;
            }
            if (!refused.cancelled) {
              const key = `${refused.contractId}|${refused.timeframe}`;
              const handlers = handlersByKey.get(key);
              if (handlers !== undefined && handlers.size > 0) {
                for (const handler of [...handlers]) {
                  handler();
                }
              }
            }
            newTracker.maybeDispose();
          })
        : () => {};
    tracker = newTracker;
    mtfAckTrackersByClient.set(wsClient, tracker);
  }
  tracker.activeRefs += 1;
  const activeTracker = tracker;
  let released = false;

  return {
    hasWireSentHook: activeTracker.hasWireSentHook,
    enqueueFallbackSlot: (contractId, timeframe) => {
      activeTracker.pending.push({
        contractId: contractId.trim().toUpperCase(),
        timeframe: timeframe.trim().toLowerCase(),
        cancelled: false,
      });
    },
    removeFallbackSlot: (contractId, timeframe) => {
      const cid = contractId.trim().toUpperCase();
      const tf = timeframe.trim().toLowerCase();
      for (let i = activeTracker.pending.length - 1; i >= 0; i -= 1) {
        const item = activeTracker.pending[i]!;
        if (item.contractId === cid && item.timeframe === tf) {
          activeTracker.pending.splice(i, 1);
          break;
        }
      }
    },
    registerHandler: (contractId, timeframe, handler) => {
      const cid = contractId.trim().toUpperCase();
      const tf = timeframe.trim().toLowerCase();
      const key = `${cid}|${tf}`;
      let set = activeTracker.handlersByKey.get(key);
      if (set === undefined) {
        set = new Set();
        activeTracker.handlersByKey.set(key, set);
      }
      set.add(handler);
      return () => {
        const current = activeTracker.handlersByKey.get(key);
        if (current !== undefined) {
          current.delete(handler);
          if (current.size === 0) {
            activeTracker.handlersByKey.delete(key);
            for (const slot of activeTracker.pending) {
              if (slot.contractId === cid && slot.timeframe === tf) {
                slot.cancelled = true;
              }
            }
          }
        }
      };
    },
    release: () => {
      if (released) {
        return;
      }
      released = true;
      activeTracker.activeRefs = Math.max(0, activeTracker.activeRefs - 1);
      activeTracker.maybeDispose();
    },
  };
}

function buildScopeIdentity(
  paneId: string,
  rootSymbol: RootSymbol,
  contractId: string,
  liveMode: boolean,
  playbackMode: PlaybackMode,
): string {
  return `${paneId}|${rootSymbol}|${contractId.trim().toUpperCase()}|${liveMode ? 1 : 0}|${playbackMode}`;
}

interface LastRenderedScope {
  scopeIdentity: string;
  timeframe: Timeframe;
  hasUsableBars: boolean;
  wasReplayActive: boolean;
}

type PendingTimeframeRestore = TimeframeViewportSnapshot & {
  intentRev: number;
  createdAtMs: number;
};

type PendingInboundSync =
  | { kind: "range"; range: VisibleTimeRange; intentRev: number; scopeIdentity: string }
  | { kind: "center"; time: UTCTimestamp; intentRev: number; scopeIdentity: string };

type UserFocusAnchor =
  | { kind: "empty" }
  | {
      kind: "single_bar";
      candleTime: number;
      rightMarginOffset: number;
      fallbackLogical: { from: number; to: number } | null;
    }
  | {
      kind: "candle_bounds";
      leftCandleTime: number;
      rightCandleTime: number;
      rightMarginOffset: number;
      fallbackLogical: { from: number; to: number } | null;
    };

type ActiveViewportIntent =
  | { kind: "tf_plan"; plan: TimeframeViewportPlan; bars: readonly OhlcvBar[] }
  | { kind: "inbound_range"; range: VisibleTimeRange }
  | { kind: "inbound_center"; time: UTCTimestamp }
  | { kind: "initial_fit" }
  | { kind: "clear_series" }
  | { kind: "reset_view" }
  | { kind: "scroll_to_realtime" }
  | { kind: "user_focus"; focus: UserFocusAnchor };

interface ActiveProgrammaticOp {
  opRev: number;
  intent: ActiveViewportIntent;
  suppressPeer: boolean;
  broadcastOnSettle: boolean;
}

function binarySearchBarIndex(bars: readonly OhlcvBar[], timeSec: number): number | null {
  let lo = 0;
  let hi = bars.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const t = bars[mid]!.time;
    if (t === timeSec) {
      return mid;
    }
    if (t < timeSec) {
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return null;
}

function firstCandleAtOrAfter(bars: readonly OhlcvBar[], timeSec: number): number {
  if (bars.length <= 1 || timeSec <= bars[0]!.time) {
    return 0;
  }
  const last = bars.length - 1;
  if (timeSec >= bars[last]!.time) {
    return last;
  }
  let lo = 0;
  let hi = last;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (bars[mid]!.time < timeSec) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

function resolveChartTimeIndex(
  timeScale: ReturnType<IChartApi["timeScale"]> | undefined,
  bars: readonly OhlcvBar[],
  timeSec: number,
): number | null {
  if (timeScale === undefined) {
    return null;
  }
  const timeToIndexFn = resolveTimeToIndexFn(timeScale);
  if (timeToIndexFn !== null) {
    const exact = timeToIndexFn(timeSec as UTCTimestamp, false);
    if (typeof exact === "number" && Number.isFinite(exact)) {
      return exact;
    }
    const nearest = timeToIndexFn(timeSec as UTCTimestamp, true);
    if (typeof nearest === "number" && Number.isFinite(nearest)) {
      return nearest;
    }
    return null;
  }
  return binarySearchBarIndex(bars, timeSec);
}

function captureTimeframeViewportSnapshot(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
  scopeIdentity: string,
  sourceTimeframe: Timeframe,
  lockedVerticalTime: number | null,
): TimeframeViewportSnapshot | null {
  const timeScale = chart?.timeScale();
  if (timeScale === undefined || bars.length === 0) {
    return null;
  }
  const rawLogical =
    typeof timeScale.getVisibleLogicalRange === "function"
      ? timeScale.getVisibleLogicalRange()
      : null;
  const logical =
    rawLogical !== null &&
    typeof rawLogical.from === "number" &&
    typeof rawLogical.to === "number" &&
    Number.isFinite(rawLogical.from) &&
    Number.isFinite(rawLogical.to)
      ? { from: rawLogical.from, to: rawLogical.to }
      : null;
  const rawVisible =
    typeof timeScale.getVisibleRange === "function"
      ? timeScale.getVisibleRange()
      : null;
  const visible =
    rawVisible !== null &&
    typeof rawVisible.from === "number" &&
    typeof rawVisible.to === "number" &&
    Number.isFinite(rawVisible.from) &&
    Number.isFinite(rawVisible.to)
      ? { from: rawVisible.from, to: rawVisible.to }
      : null;

  if (logical === null && visible === null) {
    return null;
  }

  const lastBar = bars[bars.length - 1]!;
  const lastChartIdx = resolveChartTimeIndex(timeScale, bars, lastBar.time);
  const isAtRightEdge =
    logical !== null && lastChartIdx !== null
      ? logical.to >= lastChartIdx - 0.5
      : visible !== null
        ? visible.to >= lastBar.time
        : false;
  const rightEdgeOffsetBars =
    isAtRightEdge && logical !== null && lastChartIdx !== null
      ? clampRightEdgeOffsetBars(logical.to - lastChartIdx)
      : 0;

  let visibleTimeRange: { from: number; to: number };
  if (visible !== null) {
    visibleTimeRange = visible;
  } else {
    const tfSec = getTimeframeSeconds(sourceTimeframe);
    const refLastIdx = lastChartIdx ?? bars.length - 1;
    const resolveApproxTime = (idx: number): number => {
      const offsetFromLast = idx - refLastIdx;
      if (offsetFromLast > 0) {
        return lastBar.time + offsetFromLast * tfSec;
      }
      const arrIdx = Math.min(
        Math.max(Math.floor(idx - (refLastIdx - (bars.length - 1))), 0),
        bars.length - 1,
      );
      return bars[arrIdx]!.time;
    };
    visibleTimeRange = {
      from: resolveApproxTime(logical!.from),
      to: resolveApproxTime(logical!.to),
    };
  }

  let prevBarCount: number;
  if (logical !== null) {
    prevBarCount = Math.max(
      1,
      logical.to - logical.from - (isAtRightEdge ? rightEdgeOffsetBars : 0) + 1,
    );
  } else {
    const leftIdx = firstCandleAtOrAfter(bars, visibleTimeRange.from);
    const rightIdx = coveringBarIndex(bars, visibleTimeRange.to);
    prevBarCount = Math.max(1, rightIdx - leftIdx + 1);
  }

  return {
    scopeIdentity,
    sourceTimeframe,
    visibleTimeRange,
    prevBarCount,
    isAtRightEdge,
    rightEdgeOffsetBars,
    lockedVerticalTime,
  };
}

function applyTimeframeViewportPlanToChart(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
  plan: TimeframeViewportPlan,
): void {
  const timeScale = chart?.timeScale();
  if (timeScale === undefined || bars.length === 0 || plan.mode === "noop_empty") {
    return;
  }
  const margin = plan.rightEdgeOffsetBars > 0 ? plan.rightEdgeOffsetBars : 0;
  if (plan.mode === "single_bar") {
    if (
      plan.leftCandleTime === null ||
      typeof timeScale.setVisibleLogicalRange !== "function"
    ) {
      timeScale.fitContent();
      return;
    }
    const idx = resolveChartTimeIndex(timeScale, bars, plan.leftCandleTime);
    if (idx === null) {
      timeScale.fitContent();
      return;
    }
    timeScale.setVisibleLogicalRange({
      from: idx - 0.5,
      to: idx + 0.5 + margin,
    });
    return;
  }

  if (
    plan.leftCandleTime === null ||
    plan.rightCandleTime === null ||
    typeof timeScale.setVisibleLogicalRange !== "function"
  ) {
    timeScale.fitContent();
    return;
  }
  const chartLeft = resolveChartTimeIndex(timeScale, bars, plan.leftCandleTime);
  const chartRight = resolveChartTimeIndex(timeScale, bars, plan.rightCandleTime);
  if (chartLeft === null || chartRight === null || chartLeft > chartRight) {
    timeScale.fitContent();
    return;
  }
  timeScale.setVisibleLogicalRange({
    from: chartLeft,
    to: chartRight + margin,
  });
}

function captureCandleAnchoredUserFocus(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
): UserFocusAnchor {
  if (bars.length === 0) {
    return { kind: "empty" };
  }
  const timeScale = chart?.timeScale();
  const rawLogical =
    timeScale !== undefined && typeof timeScale.getVisibleLogicalRange === "function"
      ? timeScale.getVisibleLogicalRange()
      : null;
  const fallbackLogical =
    rawLogical !== null &&
    typeof rawLogical.from === "number" &&
    typeof rawLogical.to === "number" &&
    Number.isFinite(rawLogical.from) &&
    Number.isFinite(rawLogical.to)
      ? { from: rawLogical.from, to: rawLogical.to }
      : null;
  const rawVisible =
    timeScale !== undefined && typeof timeScale.getVisibleRange === "function"
      ? timeScale.getVisibleRange()
      : null;
  const visibleRange =
    rawVisible !== null &&
    typeof rawVisible.from === "number" &&
    typeof rawVisible.to === "number" &&
    Number.isFinite(rawVisible.from) &&
    Number.isFinite(rawVisible.to)
      ? { from: rawVisible.from, to: rawVisible.to }
      : null;

  if (visibleRange === null && fallbackLogical === null) {
    return { kind: "empty" };
  }

  const lastBar = bars[bars.length - 1]!;
  const lastChartIdx = resolveChartTimeIndex(timeScale, bars, lastBar.time);
  const rightMarginOffset =
    fallbackLogical !== null &&
    lastChartIdx !== null &&
    fallbackLogical.to >= lastChartIdx - 0.5
      ? clampRightEdgeOffsetBars(fallbackLogical.to - lastChartIdx)
      : 0;

  if (bars.length === 1) {
    return {
      kind: "single_bar",
      candleTime: bars[0]!.time,
      rightMarginOffset,
      fallbackLogical,
    };
  }

  let leftCandleTime: number;
  let rightCandleTime: number;
  if (visibleRange !== null) {
    const firstTime = bars[0]!.time;
    const lastTime = lastBar.time;
    if (visibleRange.to < firstTime) {
      leftCandleTime = firstTime;
      rightCandleTime = firstTime;
    } else if (visibleRange.from > lastTime) {
      leftCandleTime = lastTime;
      rightCandleTime = lastTime;
    } else {
      const leftIdx = firstCandleAtOrAfter(bars, visibleRange.from);
      const rightIdx = coveringBarIndex(bars, visibleRange.to);
      if (leftIdx <= rightIdx) {
        leftCandleTime = bars[leftIdx]!.time;
        rightCandleTime = bars[rightIdx]!.time;
      } else {
        const clampedIdx = nearestBarIndex(bars, (visibleRange.from + visibleRange.to) / 2);
        leftCandleTime = bars[clampedIdx]!.time;
        rightCandleTime = bars[clampedIdx]!.time;
      }
    }
  } else {
    const leftIdx = Math.min(Math.max(Math.round(fallbackLogical!.from), 0), bars.length - 1);
    const rightIdx = Math.min(
      Math.max(Math.round(fallbackLogical!.to - rightMarginOffset), leftIdx),
      bars.length - 1,
    );
    leftCandleTime = bars[leftIdx]!.time;
    rightCandleTime = bars[rightIdx]!.time;
  }

  return {
    kind: "candle_bounds",
    leftCandleTime,
    rightCandleTime,
    rightMarginOffset,
    fallbackLogical,
  };
}

function applyUserFocusToChart(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
  focus: UserFocusAnchor,
): void {
  const timeScale = chart?.timeScale();
  if (timeScale === undefined || bars.length === 0 || focus.kind === "empty") {
    return;
  }
  const hasTimeToIndex = resolveTimeToIndexFn(timeScale) !== null;
  const setLogical = typeof timeScale.setVisibleLogicalRange === "function";

  if (focus.kind === "single_bar") {
    if (hasTimeToIndex && setLogical) {
      const idx = resolveChartTimeIndex(timeScale, bars, focus.candleTime);
      if (idx === null) {
        timeScale.fitContent();
        return;
      }
      timeScale.setVisibleLogicalRange({
        from: idx - 0.5,
        to: idx + 0.5 + focus.rightMarginOffset,
      });
      return;
    }
    if (focus.fallbackLogical !== null && setLogical) {
      timeScale.setVisibleLogicalRange(focus.fallbackLogical);
      return;
    }
    if (setLogical) {
      const idx = binarySearchBarIndex(bars, focus.candleTime);
      if (idx === null) {
        timeScale.fitContent();
        return;
      }
      timeScale.setVisibleLogicalRange({
        from: idx - 0.5,
        to: idx + 0.5 + focus.rightMarginOffset,
      });
      return;
    }
    timeScale.fitContent();
    return;
  }

  if (hasTimeToIndex && setLogical) {
    const leftIdx = resolveChartTimeIndex(timeScale, bars, focus.leftCandleTime);
    const rightIdx = resolveChartTimeIndex(timeScale, bars, focus.rightCandleTime);
    if (leftIdx === null || rightIdx === null || leftIdx > rightIdx) {
      timeScale.fitContent();
      return;
    }
    timeScale.setVisibleLogicalRange({
      from: leftIdx,
      to: rightIdx + (focus.rightMarginOffset > 0 ? focus.rightMarginOffset : 0),
    });
    return;
  }
  if (focus.fallbackLogical !== null && setLogical) {
    timeScale.setVisibleLogicalRange(focus.fallbackLogical);
    return;
  }
  if (setLogical) {
    const leftIdx = binarySearchBarIndex(bars, focus.leftCandleTime);
    const rightIdx = binarySearchBarIndex(bars, focus.rightCandleTime);
    if (leftIdx !== null && rightIdx !== null && leftIdx <= rightIdx) {
      timeScale.setVisibleLogicalRange({
        from: leftIdx,
        to: rightIdx + (focus.rightMarginOffset > 0 ? focus.rightMarginOffset : 0),
      });
      return;
    }
  }
  if (typeof timeScale.setVisibleRange === "function") {
    timeScale.setVisibleRange({
      from: focus.leftCandleTime as UTCTimestamp,
      to: focus.rightCandleTime as UTCTimestamp,
    });
  }
}

function computeCurrentOrFallbackHalfSpan(
  chart: IChartApi | null | undefined,
  bars: readonly OhlcvBar[],
): number {
  let halfSpan = 0;
  try {
    const current = chart?.timeScale().getVisibleRange();
    if (
      current !== null &&
      current !== undefined &&
      typeof current.from === "number" &&
      typeof current.to === "number"
    ) {
      const span = current.to - current.from;
      if (Number.isFinite(span) && span > 0) {
        halfSpan = span / 2;
      }
    }
  } catch {
    // Ignore unavailable visible range
  }
  return halfSpan > 0 ? halfSpan : computeFallbackHalfSpan(bars);
}

function isTimeScaleScrolledAwayFromRight(
  timeScale: ReturnType<IChartApi["timeScale"]> | undefined,
  barCount: number,
): boolean {
  if (timeScale === undefined || barCount <= 0) {
    return false;
  }
  const scrollPosFn = (timeScale as { scrollPosition?: unknown }).scrollPosition;
  if (typeof scrollPosFn === "function") {
    const pos = (scrollPosFn as () => unknown).call(timeScale);
    if (typeof pos === "number" && Number.isFinite(pos)) {
      return pos < -1;
    }
  }
  if (typeof timeScale.getVisibleLogicalRange === "function") {
    const logical = timeScale.getVisibleLogicalRange();
    if (
      logical !== null &&
      typeof logical.to === "number" &&
      Number.isFinite(logical.to)
    ) {
      return logical.to < barCount - 1;
    }
  }
  return false;
}

function computeClampedFutureBadgeX(
  pointX: number,
  label: string,
  leftWidth: number,
  plotWidth: number,
  badgeEl: HTMLDivElement | null,
): number {
  const effPlotWidth = Math.max(1, plotWidth);
  const measuredWidth =
    badgeEl !== null && Number.isFinite(badgeEl.offsetWidth) && badgeEl.offsetWidth > 0
      ? badgeEl.offsetWidth
      : 0;
  const estimatedWidth = Math.max(64, Math.ceil(label.length * 7.2 + 20));
  const badgeWidth = Math.max(measuredWidth, estimatedWidth);
  const halfWidth = Math.min(effPlotWidth / 2, Math.ceil(badgeWidth / 2) + 2);
  const clampedPlotX = Math.min(
    Math.max(pointX, halfWidth),
    Math.max(halfWidth, effPlotWidth - halfWidth),
  );
  return Math.round(leftWidth + clampedPlotX);
}

function getLeftPriceScaleWidth(chart: IChartApi | null | undefined): number {
  if (chart === null || chart === undefined || typeof chart.priceScale !== "function") {
    return 0;
  }
  try {
    const leftScale = chart.priceScale("left") as { width?: () => number } | undefined;
    const rawWidth = typeof leftScale?.width === "function" ? leftScale.width() : 0;
    return Number.isFinite(rawWidth) && rawWidth > 0 ? rawWidth : 0;
  } catch {
    return 0;
  }
}

function computeFallbackHalfSpan(bars: readonly OhlcvBar[]): number {
  if (bars.length >= 2) {
    const span = bars[bars.length - 1]!.time - bars[0]!.time;
    if (Number.isFinite(span) && span > 0) {
      return span / 2;
    }
  }
  return 300;
}

function anchorsEqual(a: readonly DrawingAnchor[], b: readonly DrawingAnchor[]): boolean {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i += 1) {
    const left = a[i]!;
    const right = b[i]!;
    if (left.role !== right.role || left.time !== right.time || left.price !== right.price) {
      return false;
    }
  }
  return true;
}

export function ChartPane({
  pane,
  contractId,
  activeFeedLive,
  wsClient,
  coordinator,
  syncController,
  isActive = false,
  onSelectPane,
  gridStyle,
  onSymbolChange,
  onTimeframeChange,
  onAuthError,
}: ChartPaneProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const legendRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candleSeriesRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const fullBarsRef = useRef<OhlcvBar[]>([]);
  const latestFullBarRef = useRef<OhlcvBar | null>(null);
  const lastFullBarTimeRef = useRef<number | null>(null);
  const barsRef = useRef<OhlcvBar[]>([]);
  const barCloseByTimeRef = useRef<Map<number, number>>(new Map());
  const latestBarRef = useRef<OhlcvBar | null>(null);
  const lastBarTimeRef = useRef<number | null>(null);
  const activeGenerationRef = useRef<number>(0);
  const snapshotReadyGenRef = useRef<number>(0);
  const pendingWsBarsRef = useRef<OhlcvBar[]>([]);
  const bufferOverflowRef = useRef<boolean>(false);
  const lastTargetKeyRef = useRef<string>("");
  const lastTargetScopeIdentityRef = useRef<string>("");
  const hasLoadedTargetKeyRef = useRef<string>("");
  const hasUsableBarsForTargetRef = useRef<string>("");
  const lastRenderedScopeRef = useRef<LastRenderedScope | null>(null);
  const pendingRestoreRef = useRef<PendingTimeframeRestore | null>(null);
  const pendingInboundSyncRef = useRef<PendingInboundSync | null>(null);
  const transientExpandedLookbackRef = useRef<{ targetKey: string; days: number } | null>(null);
  const prevHistoryLookbackDaysRef = useRef<number | null | undefined>(undefined);
  const viewportIntentRevRef = useRef<number>(0);
  const viewportOpRevRef = useRef<number>(0);
  const activeProgrammaticOpRef = useRef<ActiveProgrammaticOp | null>(null);
  const isApplyingProgrammaticRef = useRef<boolean>(false);
  const chartInteractionLockedRef = useRef<boolean>(false);
  const panePanCandidateRef = useRef<boolean>(false);
  const mouseDownOriginRef = useRef<{
    clientX: number;
    clientY: number;
    logicalRange: { from: number; to: number } | null;
  } | null>(null);
  const snapshotRetryCountRef = useRef<number>(0);
  const retryCancelRef = useRef<(() => void) | null>(null);
  const suppressRangeRafRef = useRef<number | null>(null);
  const primitiveRef = useRef<DrawingsOverlayPrimitive | null>(null);
  const backtestPrimitiveRef = useRef<BacktestOverlayPrimitive | null>(null);
  const lastBacktestOverlayStaticRef = useRef<
    Omit<BacktestOverlayInput, "bars" | "timeframeSec" | "tickSize"> | null
  >(null);
  const verticalCursorPrimitiveRef = useRef<VerticalCursorLockPrimitive | null>(null);
  const verticalCursorAttachedRef = useRef(false);
  const [hasClockTick, setHasClockTick] = useState(false);
  const [wsClockEpoch, setWsClockEpoch] = useState(0);
  const wasWsConnectedRef = useRef(false);
  const canSubscribeWsRef = useRef(false);
  const feedStateRef = useRef<string | null>(
    typeof wsClient.getLastFeedState === "function"
      ? wsClient.getLastFeedState()
      : (lastKnownFeedStateByClient.get(wsClient) ?? null),
  );
  const wsClientRef = useRef(wsClient);
  wsClientRef.current = wsClient;
  const countdownPrimitiveRef = useRef<BarCountdownPrimitive | null>(null);
  const countdownAttachedRef = useRef(false);
  const countdownControllerRef = useRef<PaneCountdownController>(new PaneCountdownController());
  const pendingWsClockRef = useRef<{ clock: MarketClockMetadata; gen: number } | null>(null);
  const reopenRetryCancelRef = useRef<(() => void) | null>(null);
  const reopenRetryAttemptRef = useRef<number>(0);
  const activeReopenKeyRef = useRef<string | null>(null);
  const lastAppliedNativeLastValueRef = useRef<boolean | null>(null);
  const lastAppliedRightOffsetRef = useRef<number | null>(null);
  const lastCandleColorKeyRef = useRef<string>("");
  const lastHoveredTimeRef = useRef<UTCTimestamp | null>(null);
  const markersPluginRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const indicatorSeriesMapRef = useRef<Map<string, ISeriesApi<"Line">>>(new Map());
  const agentIndicatorSeriesMapRef = useRef<Map<string, ISeriesApi<"Line">>>(new Map());
  const wasReplayActiveRef = useRef<boolean>(false);
  const suppressTimeClickRef = useRef(false);
  const draftRef = useRef<DrawingDraft | null>(null);
  const finalizePathRef = useRef<(() => void) | null>(null);
  const placementStartPxRef = useRef<{ px: number; py: number } | null>(null);
  const draftGestureStartedInPlotRef = useRef(false);
  const draftPlacementPointerIdRef = useRef<number | null>(null);
  const dragRef = useRef<{
    pointerId: number;
    drawingId: string;
    scope: DrawingScopeTarget;
    scopeKey: string;
    startMutationEpoch: number;
    originalDrawing: DrawingRecord;
    anchorRole: string | null;
    startPx: number;
    startPy: number;
    startTime: number;
    startPrice: number;
    currentAnchors: DrawingAnchor[];
    hasMoved: boolean;
  } | null>(null);
  const [draftState, setDraftState] = useState<DrawingDraft | null>(null);
  const [contextMenuState, setContextMenuState] = useState<{
    x: number;
    y: number;
    drawingId: string;
  } | null>(null);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [chartContextMenu, setChartContextMenu] = useState<{
    x: number;
    y: number;
    price: number | null;
    time: UTCTimestamp | null;
  } | null>(null);
  const [lockedVerticalTime, setLockedVerticalTime] = useState<UTCTimestamp | null>(null);
  const lockedVerticalTimeRef = useRef<UTCTimestamp | null>(null);
  lockedVerticalTimeRef.current = lockedVerticalTime;
  const [chartSettingsOpen, setChartSettingsOpen] = useState(false);
  const [objectTreeOpen, setObjectTreeOpen] = useState(false);
  const contextMenuOpenRef = useRef(false);
  contextMenuOpenRef.current =
    contextMenuState !== null || chartContextMenu !== null || objectTreeOpen;
  const [autoFitEnabled, setAutoFitEnabled] = useState(true);
  const [customTfPopoverOpen, setCustomTfPopoverOpen] = useState(false);
  const customTfBtnRef = useRef<HTMLButtonElement | null>(null);
  const [customTfValue, setCustomTfValue] = useState("7");
  const [customTfUnit, setCustomTfUnit] = useState<"m" | "h" | "d">("h");
  const [customTfError, setCustomTfError] = useState<string | null>(null);
  const [paneBounds, setPaneBounds] = useState<{ width: number; height: number }>({
    width: 600,
    height: 400,
  });
  const paneBoundsRef = useRef(paneBounds);
  paneBoundsRef.current = paneBounds;
  const syncPlotInsetsRef = useRef<(() => void) | null>(null);
  const [showScrollToRecent, setShowScrollToRecent] = useState(false);
  const futureBadgeRef = useRef<HTMLDivElement | null>(null);
  const [futureCrosshairBadge, setFutureCrosshairBadge] = useState<{
    x: number;
    pointX: number;
    leftWidth: number;
    plotWidth: number;
    label: string;
  } | null>(null);
  const [plotInsets, setPlotInsets] = useState<{
    scrollBtnRight: number;
    scrollBtnBottom: number;
    timeAxisHeight: number;
  }>({
    scrollBtnRight: 70,
    scrollBtnBottom: 38,
    timeAxisHeight: 28,
  });

  const chartSettings = useChartSettingsStore((s) => s.settings);
  const hideBarMarks = useChartSettingsStore((s) => s.hideBarMarks);
  const historyLookbackDays = useChartSettingsStore((s) => s.historyLookbackDays);
  const chartTemplates = useChartSettingsStore((s) => s.templates);
  const customTimeframes = useChartSettingsStore((s) => s.customTimeframes);
  const effectiveLookbackDays = resolveEffectiveLookbackDays(pane.timeframe, historyLookbackDays);
  const defaultLookbackDays = resolveDefaultLookbackDaysForTimeframe(pane.timeframe);
  const syncedLookbackDraft = historyLookbackDays === null ? "" : String(historyLookbackDays);
  const [lookbackDraft, setLookbackDraft] = useState<string>(() => syncedLookbackDraft);
  const lookbackRevertOnBlurRef = useRef(false);
  useEffect(() => {
    setLookbackDraft(syncedLookbackDraft);
  }, [syncedLookbackDraft]);
  const commitLookbackDraft = useCallback(() => {
    const trimmed = lookbackDraft.trim();
    const parsed = /^\d+$/.test(trimmed)
      ? normalizeHistoryLookbackDays(Number(trimmed))
      : null;
    if (parsed !== null) {
      const current = useChartSettingsStore.getState().historyLookbackDays;
      if (parsed !== current) {
        useChartSettingsStore.getState().setHistoryLookbackDays(parsed);
      }
      setLookbackDraft(String(parsed));
    } else {
      setLookbackDraft(syncedLookbackDraft);
    }
  }, [lookbackDraft, syncedLookbackDraft]);
  const chartSettingsRef = useRef<ChartSettings>(chartSettings);
  chartSettingsRef.current = chartSettings;
  const isActiveRef = useRef(isActive);
  isActiveRef.current = isActive;

  const cancelPendingRangeSuppressionRaf = useCallback(() => {
    if (suppressRangeRafRef.current !== null) {
      if (typeof cancelAnimationFrame === "function") {
        cancelAnimationFrame(suppressRangeRafRef.current);
      }
      suppressRangeRafRef.current = null;
    }
  }, []);

  const applyViewportIntentToChart = useCallback(
    (intent: ActiveViewportIntent, barsOverride?: readonly OhlcvBar[]) => {
      const chart = chartRef.current;
      if (chart === null) {
        return;
      }
      const activeBars = barsOverride ?? barsRef.current;
      const timeScale = chart.timeScale();
      switch (intent.kind) {
        case "tf_plan":
          applyTimeframeViewportPlanToChart(chart, barsOverride ?? intent.bars, intent.plan);
          break;
        case "inbound_range":
          timeScale.setVisibleRange(intent.range);
          break;
        case "inbound_center": {
          const halfSpan = computeCurrentOrFallbackHalfSpan(chart, activeBars);
          const center = Number(intent.time);
          timeScale.setVisibleRange({
            from: (center - halfSpan) as UTCTimestamp,
            to: (center + halfSpan) as UTCTimestamp,
          });
          break;
        }
        case "initial_fit":
        case "reset_view":
          timeScale.fitContent();
          break;
        case "clear_series":
          break;
        case "scroll_to_realtime":
          if (typeof timeScale.scrollToRealTime === "function") {
            timeScale.scrollToRealTime();
          }
          break;
        case "user_focus":
          applyUserFocusToChart(chart, activeBars, intent.focus);
          break;
      }
    },
    [],
  );

  const clearSeriesProgrammatically = useCallback(
    (
      candles: CandlestickData<Time>[],
      volumes: HistogramData<Time>[],
      rethrow = false,
      preserveExistingOp = false,
    ) => {
      let opRev = viewportOpRevRef.current;
      if (!preserveExistingOp) {
        cancelPendingRangeSuppressionRaf();
        opRev = ++viewportOpRevRef.current;
        activeProgrammaticOpRef.current = {
          opRev,
          intent: { kind: "clear_series" },
          suppressPeer: true,
          broadcastOnSettle: false,
        };
      }
      isApplyingProgrammaticRef.current = true;
      try {
        candleSeriesRef.current?.setData(candles);
        volumeSeriesRef.current?.setData(volumes);
      } catch (err: unknown) {
        if (!preserveExistingOp && viewportOpRevRef.current === opRev) {
          activeProgrammaticOpRef.current = null;
        }
        if (rethrow) {
          throw err;
        }
      } finally {
        isApplyingProgrammaticRef.current = false;
      }
    },
    [cancelPendingRangeSuppressionRaf],
  );

  const runProgrammaticVisibleRange = useCallback(
    (
      apply: () => void,
      intent: ActiveViewportIntent = { kind: "initial_fit" },
      options?: { suppressPeer?: boolean; broadcastOnSettle?: boolean; rethrow?: boolean },
    ) => {
      const suppressPeer = options?.suppressPeer ?? true;
      const broadcastOnSettle = options?.broadcastOnSettle ?? false;
      const rethrow = options?.rethrow ?? false;
      cancelPendingRangeSuppressionRaf();
      const opRev = ++viewportOpRevRef.current;
      activeProgrammaticOpRef.current = {
        opRev,
        intent,
        suppressPeer,
        broadcastOnSettle,
      };
      isApplyingProgrammaticRef.current = true;
      try {
        apply();
        if (mouseDownOriginRef.current !== null) {
          const ts = chartRef.current?.timeScale();
          const rawLogical =
            ts !== undefined && typeof ts.getVisibleLogicalRange === "function"
              ? ts.getVisibleLogicalRange()
              : null;
          mouseDownOriginRef.current = {
            ...mouseDownOriginRef.current,
            logicalRange:
              rawLogical !== null &&
              typeof rawLogical.from === "number" &&
              typeof rawLogical.to === "number" &&
              Number.isFinite(rawLogical.from) &&
              Number.isFinite(rawLogical.to)
                ? { from: rawLogical.from, to: rawLogical.to }
                : null,
          };
        }
      } catch (err: unknown) {
        if (viewportOpRevRef.current === opRev) {
          activeProgrammaticOpRef.current = null;
        }
        if (rethrow) {
          throw err;
        }
        return;
      } finally {
        isApplyingProgrammaticRef.current = false;
      }
      const settle = () => {
        if (viewportOpRevRef.current !== opRev) {
          return;
        }
        suppressRangeRafRef.current = null;
        activeProgrammaticOpRef.current = null;
        const ts = chartRef.current?.timeScale();
        const rawVr =
          ts !== undefined && typeof ts.getVisibleRange === "function"
            ? ts.getVisibleRange()
            : null;
        const vr =
          rawVr !== null &&
          typeof rawVr.from === "number" &&
          typeof rawVr.to === "number" &&
          Number.isFinite(rawVr.from) &&
          Number.isFinite(rawVr.to)
            ? { from: rawVr.from, to: rawVr.to }
            : null;
        if (barsRef.current.length === 0 || vr === null) {
          useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, null);
        } else {
          const activeCursor = wasReplayActiveRef.current ? replayCursorTimeRef.current : null;
          if (activeCursor !== null) {
            const clampedTo = Math.min(vr.to, activeCursor);
            const clampedFrom = Math.min(vr.from, clampedTo);
            useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, {
              from: clampedFrom,
              to: clampedTo,
            });
          } else {
            useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, vr);
          }
          if (broadcastOnSettle) {
            syncControllerRef.current?.onVisibleTimeRangeChange(paneIdRef.current, {
              from: vr.from as UTCTimestamp,
              to: vr.to as UTCTimestamp,
            });
          }
        }
      };
      if (typeof requestAnimationFrame === "function") {
        suppressRangeRafRef.current = requestAnimationFrame(() => {
          settle();
        });
      } else {
        settle();
      }
    },
    [cancelPendingRangeSuppressionRaf],
  );

  const supersedeWithCurrentUserFocus = useCallback(() => {
    const chart = chartRef.current;
    if (chart === null || barsRef.current.length === 0) {
      return;
    }
    pendingRestoreRef.current = null;
    pendingInboundSyncRef.current = null;
    viewportIntentRevRef.current += 1;
    const focus = captureCandleAnchoredUserFocus(chart, barsRef.current);
    runProgrammaticVisibleRange(
      () => {
        applyUserFocusToChart(chart, barsRef.current, focus);
      },
      { kind: "user_focus", focus },
      { suppressPeer: true, broadcastOnSettle: true },
    );
  }, [runProgrammaticVisibleRange]);

  const [loadStatus, setLoadStatus] = useState<string>("idle");
  const [coverageNote, setCoverageNote] = useState<string | null>(null);
  const [barsQuality, setBarsQuality] = useState<BarsQuality | null>(null);
  const [resyncNonce, setResyncNonce] = useState<number>(0);

  const currentTarget: PaneFetchTarget = {
    pane_id: pane.pane_id,
    contract_id: contractId ?? "",
    timeframe: pane.timeframe,
    live_mode: pane.live_mode,
    playback_mode: pane.playback_mode,
  };
  const currentTargetRef = useRef<PaneFetchTarget>(currentTarget);
  currentTargetRef.current = currentTarget;

  const symbolRef = useRef<RootSymbol>(pane.root_symbol);
  symbolRef.current = pane.root_symbol;
  const timeframeRef = useRef<Timeframe>(pane.timeframe);
  timeframeRef.current = pane.timeframe;
  const paneIdRef = useRef<string>(pane.pane_id);
  paneIdRef.current = pane.pane_id;
  const paneLiveModeRef = useRef<boolean>(pane.live_mode);
  paneLiveModeRef.current = pane.live_mode;
  const syncControllerRef = useRef<LayoutSyncController | undefined>(syncController);
  syncControllerRef.current = syncController;
  const onAuthErrorRef = useRef(onAuthError);
  onAuthErrorRef.current = onAuthError;

  const resolvedContractIdForScope = contractId?.trim() ? contractId.trim().toUpperCase() : "";
  const resolvedContractIdRef = useRef<string>(resolvedContractIdForScope);
  resolvedContractIdRef.current = resolvedContractIdForScope;
  const currentScopeIdentity = buildScopeIdentity(
    pane.pane_id,
    pane.root_symbol,
    resolvedContractIdForScope,
    pane.live_mode,
    pane.playback_mode,
  );
  const currentScopeIdentityRef = useRef<string>(currentScopeIdentity);
  currentScopeIdentityRef.current = currentScopeIdentity;

  const currentReplayTarget = useMemo(
    () => ({
      paneId: pane.pane_id,
      contractId: resolvedContractIdForScope,
      rootSymbol: pane.root_symbol,
      timeframe: pane.timeframe,
      liveMode: pane.live_mode,
    }),
    [pane.live_mode, pane.pane_id, pane.root_symbol, pane.timeframe, resolvedContractIdForScope],
  );
  const currentReplayTargetRef = useRef(currentReplayTarget);
  currentReplayTargetRef.current = currentReplayTarget;

  const replayTarget = useReplayStore((s) => s.target);
  const replaySession = useReplayStore((s) => s.session);
  const isReplayActiveOnPane =
    replaySession !== null &&
    replayTarget !== null &&
    replayTarget.paneId === pane.pane_id &&
    replayTarget.contractId.trim().toUpperCase() === resolvedContractIdForScope &&
    replayTarget.timeframe === pane.timeframe &&
    replayTarget.liveMode === pane.live_mode;
  const replayCursorTime = isReplayActiveOnPane
    ? (replaySession.bars[replaySession.cursorIndex]?.time ?? null)
    : null;
  const replayOpenPosition = isReplayActiveOnPane ? replaySession.openPosition : null;
  const replayCursorTimeRef = useRef<number | null>(replayCursorTime);
  replayCursorTimeRef.current = replayCursorTime;

  const backtestActiveJob = useBacktestStore((s) => s.activeJob);
  const showZones = useBacktestStore((s) => s.showZones);
  const showTradeLines = useBacktestStore((s) => s.showTradeLines);
  const showMarkers = useBacktestStore((s) => s.showMarkers);
  const showIndicators = useBacktestStore((s) => s.showIndicators);

  const paneBindingScopeKey = `${pane.root_symbol}|${resolvedContractIdForScope}|${pane.live_mode ? 1 : 0}`;
  const agentIndicatorsForPane = useAgentStore((s) => s.indicatorsByPane[pane.pane_id]);
  const indicatorScopeForPane = useAgentStore((s) => s.indicatorScopeByPane[pane.pane_id]);
  const replayCutoffUtcForPane = useAgentStore((s) => s.replayCutoffUtcByPane[pane.pane_id]);
  const activeAgentIndicators = useMemo(
    () =>
      indicatorScopeForPane !== undefined &&
      extractIndicatorBindingScopeKey(indicatorScopeForPane) !== paneBindingScopeKey
        ? []
        : (agentIndicatorsForPane ?? []),
    [agentIndicatorsForPane, indicatorScopeForPane, paneBindingScopeKey],
  );
  const replayFilteredAgentIndicators = useMemo(() => {
    if (replayCursorTime !== null) {
      return activeAgentIndicators.map((ind) => ({
        ...ind,
        outputs: filterAgentOutputsByReplayCursor(ind.outputs, replayCursorTime, {
          tier: ind.tier,
          computedReplayCursorTime: ind.computed_replay_cursor_time,
          evaluatedMaxTime: getAgentOutputsMaxTime(ind.outputs),
          contractId: resolvedContractIdForScope || null,
          liveMode: pane.live_mode,
          paneTimeframe: pane.timeframe,
          playbackMode: "replay",
          expectedReplayCutoffUtc: replayCutoffUtcForPane ?? null,
        }),
      }));
    }
    const paneTfNorm = pane.timeframe.trim().toLowerCase();
    return activeAgentIndicators.map((ind) => {
      const tables = ind.outputs.tables;
      if (tables === undefined) {
        return ind;
      }
      const filteredTables = tables.filter((table) => {
        if (table.kind !== "trend_magic_mtf") {
          return true;
        }
        return (
          table.contract_id.trim().toUpperCase() === resolvedContractIdForScope &&
          table.live_mode === pane.live_mode &&
          table.pane_timeframe.trim().toLowerCase() === paneTfNorm &&
          table.playback_mode === "live" &&
          table.replay_cutoff_utc == null &&
          table.replay_cursor_time == null
        );
      });
      if (filteredTables.length === tables.length) {
        return ind;
      }
      return {
        ...ind,
        outputs: {
          ...ind.outputs,
          tables: filteredTables,
        },
      };
    });
  }, [
    activeAgentIndicators,
    pane.live_mode,
    pane.timeframe,
    replayCursorTime,
    replayCutoffUtcForPane,
    resolvedContractIdForScope,
  ]);
  const activeAgentIndicatorsRef = useRef<readonly AgentActiveIndicator[]>(
    replayFilteredAgentIndicators,
  );
  activeAgentIndicatorsRef.current = replayFilteredAgentIndicators;
  const agentPreviewResult = useAgentStore((s) => s.previewResult);
  const agentShowLines = useAgentStore((s) => s.showLines);
  const agentShowBoxes = useAgentStore((s) => s.showBoxes);
  const agentShowMarkers = useAgentStore((s) => s.showMarkers);
  const agentShowPreview = useAgentStore((s) => s.showPreview);
  const showClosedBt7h = useAgentStore((s) => s.showClosedBt7h);
  const toggleShowClosedBt7h = useAgentStore((s) => s.toggleShowClosedBt7h);

  const renderLegendForBar = useCallback(
    (
      bar: { open: number; high: number; low: number; close: number; volume?: number } | null,
      prevClose?: number | null,
    ) => {
      const legendEl = legendRef.current;
      if (legendEl === null) {
        return;
      }
      const precision = resolvePrecisionFormat(
        chartSettingsRef.current.symbol.precision,
        INSTRUMENT_SPECS[symbolRef.current].tickSize,
      ).precision;
      legendEl.textContent = formatLegendText(symbolRef.current, timeframeRef.current, bar, {
        contractId: resolvedContractIdRef.current || null,
        prevClose,
        settings: chartSettingsRef.current,
        indicators: activeAgentIndicatorsRef.current,
        replayCursorTime: replayCursorTimeRef.current,
        precisionDigits: precision,
      });
    },
    [],
  );

  const matchingAgentPreview = useMemo(() => {
    if (agentPreviewResult === null || !agentShowPreview) {
      return null;
    }
    if (
      agentPreviewResult.pane_id !== pane.pane_id ||
      agentPreviewResult.timeframe !== pane.timeframe ||
      agentPreviewResult.root_symbol !== pane.root_symbol
    ) {
      return null;
    }
    if (
      resolvedContractIdForScope &&
      agentPreviewResult.contract_id.trim().toUpperCase() !== resolvedContractIdForScope
    ) {
      return null;
    }
    return agentPreviewResult;
  }, [
    agentPreviewResult,
    agentShowPreview,
    pane.pane_id,
    pane.root_symbol,
    pane.timeframe,
    resolvedContractIdForScope,
  ]);

  const agentDraftIsBt7h = useAgentStore((s) => {
    if (s.tier !== "rule_spec") {
      return false;
    }
    try {
      const parsed: unknown = JSON.parse(s.ruleSpecText);
      return (
        typeof parsed === "object" &&
        parsed !== null &&
        !Array.isArray(parsed) &&
        typeof (parsed as { detection_rule?: unknown }).detection_rule === "object" &&
        (parsed as { detection_rule?: unknown }).detection_rule !== null &&
        (parsed as { detection_rule: { kind?: unknown } }).detection_rule.kind === "bt7h"
      );
    } catch {
      return false;
    }
  });

  const hasBt7hOnPane = useMemo(() => {
    if (activeAgentIndicators.some(isBt7hActiveIndicator)) {
      return true;
    }
    if (matchingAgentPreview !== null) {
      if (matchingAgentPreview.detection_kind !== undefined) {
        return matchingAgentPreview.detection_kind === "bt7h";
      }
      if (
        matchingAgentPreview.boxes.some(
          (b) => b.kind === "bt7h_high" || b.kind === "bt7h_low",
        )
      ) {
        return true;
      }
      return agentDraftIsBt7h;
    }
    return false;
  }, [activeAgentIndicators, agentDraftIsBt7h, matchingAgentPreview]);

  const matchingBacktestResult = useMemo(() => {
    if (backtestActiveJob?.status !== "COMPLETED" || backtestActiveJob.result === null) {
      return null;
    }
    const res = backtestActiveJob.result;
    if (
      !resolvedContractIdForScope ||
      res.contract_id.trim().toUpperCase() !== resolvedContractIdForScope ||
      res.timeframe !== pane.timeframe ||
      res.live_mode !== pane.live_mode ||
      res.root_symbol !== pane.root_symbol
    ) {
      return null;
    }
    return res;
  }, [
    backtestActiveJob,
    pane.live_mode,
    pane.root_symbol,
    pane.timeframe,
    resolvedContractIdForScope,
  ]);
  const drawingScope = useMemo<DrawingScopeTarget | null>(
    () =>
      resolvedContractIdForScope
        ? {
            symbol: pane.root_symbol,
            contractId: resolvedContractIdForScope,
            paneId: pane.pane_id,
          }
        : null,
    [pane.pane_id, pane.root_symbol, resolvedContractIdForScope],
  );
  const drawingScopeKey =
    drawingScope !== null
      ? buildDrawingScopeKey(drawingScope.symbol, drawingScope.contractId, drawingScope.paneId)
      : "";

  const activeTool = useDrawingStore((s) => s.activeTool);
  const drawingTemplates = useDrawingStore((s) => s.templates);
  const templatesLoaded = useDrawingStore((s) => s.templatesLoaded);
  const scopeDrawingState = useDrawingStore((s) =>
    drawingScopeKey ? s.scopes[drawingScopeKey] : undefined,
  );
  const selectedDrawingId = useDrawingStore((s) =>
    drawingScopeKey ? (s.selectedByScope[drawingScopeKey] ?? null) : null,
  );
  const persistedDrawings = useMemo(
    () => scopeDrawingState?.drawings ?? [],
    [scopeDrawingState?.drawings],
  );

  const drawingScopeRef = useRef<DrawingScopeTarget | null>(drawingScope);
  drawingScopeRef.current = drawingScope;
  const drawingScopeKeyRef = useRef<string>(drawingScopeKey);
  drawingScopeKeyRef.current = drawingScopeKey;
  const persistedDrawingsRef = useRef<readonly DrawingRecord[]>(persistedDrawings);
  persistedDrawingsRef.current = persistedDrawings;
  const selectedDrawingIdRef = useRef<string | null>(selectedDrawingId);
  selectedDrawingIdRef.current = selectedDrawingId;

  const syncOverlayPrimitive = useCallback((nextDraft?: DrawingDraft | null) => {
    const primitive = primitiveRef.current;
    if (primitive === null) {
      return;
    }
    const activeDrag = dragRef.current;
    const overrideDrawing =
      activeDrag !== null
        ? {
            ...activeDrag.originalDrawing,
            coordinates: { anchors: activeDrag.currentAnchors },
          }
        : null;
    const scope = drawingScopeRef.current;
    const storeState = useDrawingStore.getState();
    const scopeKey =
      scope !== null
        ? buildDrawingScopeKey(scope.symbol, scope.contractId, scope.paneId)
        : "";
    const rawDrawings = scopeKey
      ? (storeState.scopes[scopeKey]?.drawings ?? persistedDrawingsRef.current)
      : persistedDrawingsRef.current;
    const cursorTime = replayCursorTimeRef.current;
    const drawings =
      cursorTime !== null ? filterDrawingsByReplayCursor(rawDrawings, cursorTime) : rawDrawings;
    const selectedId = scopeKey
      ? (storeState.selectedByScope[scopeKey] ?? null)
      : selectedDrawingIdRef.current;

    primitive.setData({
      drawings,
      selectedDrawingId: selectedId,
      draft: nextDraft !== undefined ? nextDraft : draftRef.current,
      overrideDrawing,
      bars: barsRef.current,
      timeframeSec: getTimeframeSeconds(timeframeRef.current),
      instrumentSpec: INSTRUMENT_SPECS[symbolRef.current],
    });
  }, []);

  const syncVerticalCursorPrimitive = useCallback(
    (overrideLockedTime?: UTCTimestamp | null) => {
      const verticalPrim = verticalCursorPrimitiveRef.current;
      if (verticalPrim === null) {
        return;
      }
      const activeLockedTime =
        overrideLockedTime !== undefined ? overrideLockedTime : lockedVerticalTimeRef.current;
      const settings = chartSettingsRef.current;
      const labelText =
        activeLockedTime !== null
          ? formatChartTimestamp(activeLockedTime as Time, settings)
          : "";
      verticalPrim.setData({
        lockedTime: activeLockedTime,
        bars: barsRef.current,
        timeframeSec: getTimeframeSeconds(timeframeRef.current),
        color: settings.canvas.crosshairColor,
        lineStyle: settings.canvas.crosshairStyle,
        labelText,
      });
    },
    [],
  );

  const applyNativeLastValueVisibility = useCallback((badgeVisible: boolean) => {
    const series = candleSeriesRef.current;
    if (series === null || typeof series.applyOptions !== "function") {
      return;
    }
    const desired = chartSettingsRef.current.scales.lastPriceLabelVisible && !badgeVisible;
    if (lastAppliedNativeLastValueRef.current !== desired) {
      lastAppliedNativeLastValueRef.current = desired;
      series.applyOptions({ lastValueVisible: desired });
    }
  }, []);

  const syncCountdownPrimitive = useCallback(() => {
    const countdownPrim = countdownPrimitiveRef.current;
    const series = candleSeriesRef.current;
    const settings = chartSettingsRef.current;
    const clock = countdownControllerRef.current.getClock();
    const latestBar = latestBarRef.current;
    const replayActive = replayCursorTimeRef.current !== null;
    const remainingSeconds = countdownControllerRef.current.getRemainingSeconds();

    if (
      series !== null &&
      countdownPrim !== null &&
      !countdownAttachedRef.current &&
      clock !== null &&
      clock.market_open &&
      settings.scales.showCountdown &&
      settings.scales.lastPriceLabelVisible &&
      !replayActive &&
      latestBar !== null &&
      clock.active_bar_open_utc === latestBar.time &&
      typeof series.attachPrimitive === "function"
    ) {
      series.attachPrimitive(countdownPrim);
      countdownAttachedRef.current = true;
    }

    if (countdownPrim === null) {
      applyNativeLastValueVisibility(false);
      return;
    }

    const upColor = settings.symbol.bodyVisible ? settings.symbol.bodyUpColor : "#26a69a";
    const downColor = settings.symbol.bodyVisible ? settings.symbol.bodyDownColor : "#ef5350";
    const bars = barsRef.current;
    const prevClose =
      bars.length >= 2 && latestBar !== null && bars[bars.length - 1]!.time === latestBar.time
        ? bars[bars.length - 2]!.close
        : null;
    countdownPrim.setData({
      showCountdown: settings.scales.showCountdown,
      lastPriceLabelVisible: settings.scales.lastPriceLabelVisible,
      replayActive,
      marketOpen: clock?.market_open ?? false,
      activeBarOpenUtc: clock?.active_bar_open_utc ?? null,
      latestBar,
      prevClose,
      colorBarsOnPrevClose: settings.symbol.colorBarsOnPrevClose,
      remainingSeconds,
      upColor,
      downColor,
      textColor: "#ffffff",
    });
    applyNativeLastValueVisibility(countdownPrim.isBadgeVisible());
  }, [applyNativeLastValueVisibility]);

  const syncBacktestPrimitive = useCallback(() => {
    const btPrimitive = backtestPrimitiveRef.current;
    const staticInput = lastBacktestOverlayStaticRef.current;
    if (btPrimitive === null || staticInput === null) {
      return;
    }
    btPrimitive.setData({
      ...staticInput,
      bars: barsRef.current,
      timeframeSec: getTimeframeSeconds(timeframeRef.current),
      tickSize: INSTRUMENT_SPECS[symbolRef.current].tickSize,
    });
  }, []);

  const updateScrollToRealTimeVisibility = useCallback(() => {
    const next = isTimeScaleScrolledAwayFromRight(
      chartRef.current?.timeScale(),
      barsRef.current.length,
    );
    setShowScrollToRecent((prev) => (prev === next ? prev : next));
  }, []);

  useLayoutEffect(() => {
    const el = futureBadgeRef.current;
    if (el === null || futureCrosshairBadge === null) {
      return;
    }
    const actualWidth = el.offsetWidth;
    if (!Number.isFinite(actualWidth) || actualWidth <= 0) {
      return;
    }
    const effPlotWidth = Math.max(1, futureCrosshairBadge.plotWidth);
    const halfActual = Math.min(effPlotWidth / 2, Math.ceil(actualWidth / 2) + 2);
    const clampedPlotX = Math.min(
      Math.max(futureCrosshairBadge.pointX, halfActual),
      Math.max(halfActual, effPlotWidth - halfActual),
    );
    const nextX = Math.round(futureCrosshairBadge.leftWidth + clampedPlotX);
    if (nextX !== futureCrosshairBadge.x) {
      setFutureCrosshairBadge((prev) =>
        prev !== null && prev.label === futureCrosshairBadge.label
          ? { ...prev, x: nextX }
          : prev,
      );
    }
  }, [futureCrosshairBadge]);

  const applyLiveBarUpdate = useCallback((bar: OhlcvBar) => {
    if (lastFullBarTimeRef.current !== null && bar.time < lastFullBarTimeRef.current) {
      return;
    }
    if (
      lastFullBarTimeRef.current !== null &&
      bar.time === lastFullBarTimeRef.current &&
      latestFullBarRef.current?.is_closed === true &&
      !bar.is_closed
    ) {
      return;
    }
    const nextFullBars = fullBarsRef.current;
    if (
      nextFullBars.length > 0 &&
      nextFullBars[nextFullBars.length - 1]!.time === bar.time
    ) {
      nextFullBars[nextFullBars.length - 1] = bar;
    } else {
      nextFullBars.push(bar);
    }
    latestFullBarRef.current = bar;
    lastFullBarTimeRef.current = bar.time;
    useReplayStore
      .getState()
      .registerPaneBars(paneIdRef.current, nextFullBars, currentReplayTargetRef.current);

    if (replayCursorTimeRef.current !== null) {
      return;
    }

    const existingBars = barsRef.current;
    const isReplacingLast =
      existingBars.length > 0 && existingBars[existingBars.length - 1]!.time === bar.time;
    const prevClose = isReplacingLast
      ? existingBars.length >= 2
        ? existingBars[existingBars.length - 2]!.close
        : null
      : existingBars.length >= 1
        ? existingBars[existingBars.length - 1]!.close
        : null;
    candleSeriesRef.current?.update(toCandleDatum(bar, prevClose, chartSettingsRef.current));
    volumeSeriesRef.current?.update(toVolumeDatum(bar));
    barCloseByTimeRef.current.set(bar.time, bar.close);
    if (isReplacingLast) {
      existingBars[existingBars.length - 1] = bar;
    } else {
      existingBars.push(bar);
    }
    latestBarRef.current = bar;
    lastBarTimeRef.current = bar.time;
    syncOverlayPrimitive();
    syncVerticalCursorPrimitive();
    syncBacktestPrimitive();
    syncCountdownPrimitive();
    updateScrollToRealTimeVisibility();
    renderLegendForBar(bar, prevClose);
    const paneIndicators = useAgentStore.getState().indicatorsByPane[paneIdRef.current];
    if (paneIndicators !== undefined && paneIndicators.length > 0) {
      if (bar.is_closed) {
        void useAgentStore
          .getState()
          .requestPaneIndicatorsRefresh(paneIdRef.current, { reason: "bar_close" });
      } else {
        const effHealth =
          useAgentStore
            .getState()
            .getEffectiveContractHealth(
              resolvedContractIdRef.current || null,
              paneLiveModeRef.current,
            ) ??
          (typeof wsClientRef.current.getEffectiveContractHealth === "function"
            ? wsClientRef.current.getEffectiveContractHealth(
                resolvedContractIdRef.current || null,
                paneLiveModeRef.current,
              )
            : null) ??
          feedStateRef.current;
        if (
          effHealth !== "DEGRADED" &&
          effHealth !== "RECOVERING" &&
          effHealth !== "DISCONNECTED"
        ) {
          const tableVisible = useChartSettingsStore.getState().trendMagicTableVisible;
          const hasIntrabar = paneIndicators.some((ind) => ind.confirmation_timing === "intrabar");
          const hasVisibleMtf =
            tableVisible && selectActiveTrendMagicTableIndicator(paneIndicators) !== null;
          if (hasIntrabar || hasVisibleMtf) {
            void useAgentStore
              .getState()
              .requestPaneIndicatorsRefresh(paneIdRef.current, { reason: "forming_tick" });
          }
        }
      }
    }
  }, [
    renderLegendForBar,
    syncBacktestPrimitive,
    syncCountdownPrimitive,
    syncOverlayPrimitive,
    syncVerticalCursorPrimitive,
    updateScrollToRealTimeVisibility,
  ]);

  useEffect(() => {
    const container = containerRef.current;
    if (container === null) {
      return;
    }

    const chart = createChart(container, {
      width: Math.max(container.clientWidth, 240),
      height: Math.max(container.clientHeight, 200),
      layout: {
        background: { type: ColorType.Solid, color: "#0d1117" },
        textColor: "#b9c4d4",
      },
      grid: {
        vertLines: { color: "rgba(148, 163, 184, 0.10)" },
        horzLines: { color: "rgba(148, 163, 184, 0.10)" },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
      },
      rightPriceScale: {
        borderColor: "rgba(148, 163, 184, 0.22)",
        minimumWidth: PRICE_SCALE_MINIMUM_WIDTH,
      },
      leftPriceScale: {
        minimumWidth: PRICE_SCALE_MINIMUM_WIDTH,
      },
      timeScale: {
        borderColor: "rgba(148, 163, 184, 0.22)",
        timeVisible: true,
        secondsVisible: false,
      },
    });

    const initialPlacement = chartSettingsRef.current.scales.scalesPlacement;
    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: "#26a69a",
      downColor: "#ef5350",
      borderVisible: false,
      wickUpColor: "#26a69a",
      wickDownColor: "#ef5350",
      priceScaleId: initialPlacement === "left" ? "left" : "right",
    });

    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "",
    });
    volumeSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    });

    chartRef.current = chart;
    candleSeriesRef.current = candleSeries;
    volumeSeriesRef.current = volumeSeries;

    const getPlotBounds = (rectWidth: number, rectHeight: number) => {
      const tsApi = chart.timeScale();
      const leftWidth = getLeftPriceScaleWidth(chart);
      const tsWidth = typeof tsApi.width === "function" ? tsApi.width() : rectWidth;
      const availableWidth = Math.max(0, rectWidth - leftWidth);
      const plotWidth =
        Number.isFinite(tsWidth) && tsWidth > 0 && (availableWidth <= 0 || tsWidth <= availableWidth)
          ? tsWidth
          : availableWidth > 0
            ? availableWidth
            : rectWidth;
      const tsHeight = typeof tsApi.height === "function" ? tsApi.height() : 0;
      const plotHeight =
        Number.isFinite(tsHeight) && tsHeight > 0 && tsHeight < rectHeight
          ? rectHeight - tsHeight
          : rectHeight;
      return { plotWidth, plotHeight, leftWidth, tsHeight };
    };

    const syncPlotInsets = (rectWidth: number, rectHeight: number) => {
      const { plotWidth, plotHeight, leftWidth, tsHeight } = getPlotBounds(rectWidth, rectHeight);
      const timeAxisHeight = Number.isFinite(tsHeight) && tsHeight > 0 ? Math.round(tsHeight) : 28;
      if (rectWidth <= 0 || rectHeight <= 0) {
        setPlotInsets((prev) =>
          prev.timeAxisHeight === timeAxisHeight
            ? prev
            : { ...prev, timeAxisHeight },
        );
        return;
      }
      const rightScaleWidth = Math.max(0, rectWidth - leftWidth - plotWidth);
      const scrollBtnRight = Math.round(rightScaleWidth + 12);
      const scrollBtnBottom = Math.round(
        Math.max(12, rectHeight - plotHeight > 0 ? rectHeight - plotHeight + 10 : timeAxisHeight + 10),
      );
      setPlotInsets((prev) =>
        prev.scrollBtnRight === scrollBtnRight &&
        prev.scrollBtnBottom === scrollBtnBottom &&
        prev.timeAxisHeight === timeAxisHeight
          ? prev
          : { scrollBtnRight, scrollBtnBottom, timeAxisHeight },
      );
    };

    const initialBounds = getPlotBounds(
      Math.max(container.clientWidth, 240),
      Math.max(container.clientHeight, 200),
    );
    const primitive = new DrawingsOverlayPrimitive();
    primitive.setViewportSize(initialBounds.plotWidth, initialBounds.plotHeight);
    primitiveRef.current = primitive;
    if (typeof candleSeries.attachPrimitive === "function") {
      candleSeries.attachPrimitive(primitive);
    }
    const backtestPrimitive = new BacktestOverlayPrimitive();
    backtestPrimitive.setViewportSize(initialBounds.plotWidth, initialBounds.plotHeight);
    backtestPrimitiveRef.current = backtestPrimitive;
    if (typeof candleSeries.attachPrimitive === "function") {
      candleSeries.attachPrimitive(backtestPrimitive);
    }
    const verticalCursorPrimitive = new VerticalCursorLockPrimitive();
    verticalCursorPrimitive.setViewportSize(initialBounds.plotWidth, initialBounds.plotHeight);
    verticalCursorPrimitiveRef.current = verticalCursorPrimitive;
    verticalCursorAttachedRef.current = false;
    const countdownPrimitive = new BarCountdownPrimitive((visible) => {
      applyNativeLastValueVisibility(visible);
    });
    countdownPrimitiveRef.current = countdownPrimitive;
    countdownAttachedRef.current = false;
    lastAppliedNativeLastValueRef.current = null;
    lastAppliedRightOffsetRef.current = null;
    lastCandleColorKeyRef.current = "";
    markersPluginRef.current =
      typeof createSeriesMarkers === "function"
        ? createSeriesMarkers(candleSeries, [])
        : null;

    const handleCrosshair = (param: MouseEventParams<Time>) => {
      if (param.time === undefined) {
        const lastBar = latestBarRef.current;
        const bars = barsRef.current;
        const prevClose = bars.length >= 2 ? bars[bars.length - 2]!.close : null;
        renderLegendForBar(lastBar, prevClose);
      } else {
        const candlePoint = param.seriesData.get(candleSeries);
        if (candlePoint !== undefined && "open" in candlePoint) {
          const volPoint = param.seriesData.get(volumeSeries);
          const volValue =
            volPoint !== undefined && "value" in volPoint ? volPoint.value : undefined;
          const timeNum = typeof param.time === "number" ? param.time : null;
          let prevClose: number | null = null;
          if (timeNum !== null) {
            const idx = barsRef.current.findIndex((b) => b.time === timeNum);
            if (idx > 0) {
              prevClose = barsRef.current[idx - 1]!.close;
            }
          }
          renderLegendForBar(
            {
              open: candlePoint.open,
              high: candlePoint.high,
              low: candlePoint.low,
              close: candlePoint.close,
              ...(volValue !== undefined ? { volume: volValue } : {}),
            },
            prevClose,
          );
        }
      }

      const activeBars = barsRef.current;
      if (param.time !== undefined || param.point === undefined || activeBars.length === 0) {
        setFutureCrosshairBadge((prev) => (prev === null ? prev : null));
      } else {
        const { plotWidth, plotHeight, leftWidth } = getPlotBounds(
          Math.max(container.clientWidth, 0),
          Math.max(container.clientHeight, 0),
        );
        const insideX =
          Number.isFinite(param.point.x) &&
          param.point.x >= 0 &&
          (plotWidth <= 0 || param.point.x <= plotWidth);
        const insideY =
          Number.isFinite(param.point.y) &&
          param.point.y >= 0 &&
          (plotHeight <= 0 || param.point.y <= plotHeight);
        if (!insideX || !insideY) {
          setFutureCrosshairBadge((prev) => (prev === null ? prev : null));
        } else {
          const tfSec = getTimeframeSeconds(timeframeRef.current);
          const extrapolatedTime = xToTime(
            param.point.x,
            chart.timeScale(),
            activeBars,
            tfSec,
          );
          const lastBarTime = activeBars[activeBars.length - 1]!.time;
          const snappedFutureTime =
            extrapolatedTime !== null
              ? snapFutureCrosshairTime(extrapolatedTime, lastBarTime, tfSec)
              : null;
          if (snappedFutureTime !== null) {
            const label = formatChartTimestamp(
              snappedFutureTime as Time,
              chartSettingsRef.current,
            );
            const effPlotWidth = plotWidth > 0 ? plotWidth : Math.max(container.clientWidth, 240);
            const clampedX = computeClampedFutureBadgeX(
              param.point.x,
              label,
              leftWidth,
              effPlotWidth,
              futureBadgeRef.current,
            );
            setFutureCrosshairBadge((prev) =>
              prev !== null &&
              prev.x === clampedX &&
              prev.pointX === param.point!.x &&
              prev.leftWidth === leftWidth &&
              prev.plotWidth === effPlotWidth &&
              prev.label === label
                ? prev
                : {
                    x: clampedX,
                    pointX: param.point!.x,
                    leftWidth,
                    plotWidth: effPlotWidth,
                    label,
                  },
            );
          } else {
            setFutureCrosshairBadge((prev) => (prev === null ? prev : null));
          }
        }
      }

      const syncTime = typeof param.time === "number" ? (param.time as UTCTimestamp) : null;
      let syncPrice: number | null = null;
      if (
        syncTime !== null &&
        param.point !== undefined &&
        typeof candleSeries.coordinateToPrice === "function"
      ) {
        const rawPrice = candleSeries.coordinateToPrice(param.point.y);
        syncPrice = rawPrice !== null && Number.isFinite(rawPrice) ? Number(rawPrice) : null;
      }
      if (syncTime !== null) {
        lastHoveredTimeRef.current = syncTime;
      }
      if (lockedVerticalTimeRef.current === null) {
        syncControllerRef.current?.onCrosshairMove(
          paneIdRef.current,
          syncTime,
          syncPrice,
          symbolRef.current,
        );
      }
    };
    chart.subscribeCrosshairMove(handleCrosshair);

    const handleClick = (param: MouseEventParams<Time>) => {
      const replayState = useReplayStore.getState();
      if (replayState.pickStartArmed) {
        if (typeof param.time === "number" && resolvedContractIdRef.current) {
          replayState.startReplayAtTime(
            {
              paneId: paneIdRef.current,
              contractId: resolvedContractIdRef.current,
              rootSymbol: symbolRef.current,
              timeframe: timeframeRef.current,
              liveMode: paneLiveModeRef.current,
            },
            param.time,
          );
        }
        return;
      }
      if (
        suppressTimeClickRef.current ||
        useDrawingStore.getState().activeTool !== "cursor" ||
        dragRef.current !== null ||
        draftRef.current !== null
      ) {
        suppressTimeClickRef.current = false;
        return;
      }
      if (typeof param.time === "number") {
        syncControllerRef.current?.onTimeClick(paneIdRef.current, param.time as UTCTimestamp);
      }
    };
    chart.subscribeClick(handleClick);

    const getAnglePivot = (
      anchor: DrawingAnchor,
    ): { px: number; py: number; time: number; price: number } | null => {
      if (typeof candleSeries.priceToCoordinate !== "function") {
        return null;
      }
      const tfSec = getTimeframeSeconds(timeframeRef.current);
      const px = timeToX(anchor.time, chart.timeScale(), barsRef.current, tfSec);
      const py = candleSeries.priceToCoordinate(anchor.price);
      if (px === null || py === null || !Number.isFinite(px) || !Number.isFinite(py)) {
        return null;
      }
      return { px, py: Number(py), time: anchor.time, price: anchor.price };
    };

    const resolveChartPoint = (
      clientX: number,
      clientY: number,
      options?: {
        clampToPlot?: boolean;
        invertMagnet?: boolean;
        anglePivot?: { px: number; py: number; time: number; price: number } | null;
      },
    ): {
      px: number;
      py: number;
      time: number;
      rawTime: number;
      price: number;
      plotWidth: number;
      plotHeight: number;
    } | null => {
      const clampToPlot = options?.clampToPlot ?? false;
      const rect = container.getBoundingClientRect();
      const { plotWidth, plotHeight, leftWidth } = getPlotBounds(rect.width, rect.height);
      const rawPx = clientX - rect.left - leftWidth;
      const rawPy = clientY - rect.top;
      if (!Number.isFinite(rawPx) || !Number.isFinite(rawPy)) {
        return null;
      }
      let px = clampToPlot ? Math.min(Math.max(rawPx, 0), Math.max(0, plotWidth - 1)) : rawPx;
      let py = clampToPlot ? Math.min(Math.max(rawPy, 0), Math.max(0, plotHeight - 1)) : rawPy;
      let snapAxis: "horizontal" | "vertical" | "diagonal" | null = null;
      const pivot = options?.anglePivot ?? null;
      if (pivot !== null) {
        const constrained = constrainPointTo45Deg(pivot.px, pivot.py, px, py);
        px = clampToPlot
          ? Math.min(Math.max(constrained.px, 0), Math.max(0, plotWidth - 1))
          : constrained.px;
        py = clampToPlot
          ? Math.min(Math.max(constrained.py, 0), Math.max(0, plotHeight - 1))
          : constrained.py;
        snapAxis = constrained.snapAxis;
      }
      if (typeof candleSeries.coordinateToPrice !== "function") {
        return null;
      }
      const rawPrice = candleSeries.coordinateToPrice(py);
      if (rawPrice === null || !Number.isFinite(rawPrice) || rawPrice <= 0) {
        return null;
      }
      const tfSec = getTimeframeSeconds(timeframeRef.current);
      const rawTime = xToTime(px, chart.timeScale(), barsRef.current, tfSec);
      if (rawTime === null) {
        return null;
      }
      const tickSize = INSTRUMENT_SPECS[symbolRef.current].tickSize;
      const effectiveMagnet =
        useDrawingStore.getState().magnetEnabled !== Boolean(options?.invertMagnet);
      const snapped = effectiveMagnet
        ? snapToNearestOhlc(rawTime, Number(rawPrice), barsRef.current, tickSize)
        : {
            time: Math.max(MIN_DRAWING_TIMESTAMP_SEC, Math.round(rawTime)),
            price: snapPriceToTick(Number(rawPrice), tickSize),
          };
      let finalTime = Math.max(MIN_DRAWING_TIMESTAMP_SEC, Math.round(snapped.time));
      let finalPrice = Math.max(tickSize, snapped.price);
      if (pivot !== null && snapAxis === "horizontal") {
        finalPrice = pivot.price;
      } else if (pivot !== null && snapAxis === "vertical") {
        finalTime = pivot.time;
      }
      return {
        px,
        py,
        time: finalTime,
        rawTime,
        price: finalPrice,
        plotWidth,
        plotHeight,
      };
    };

    const restoreChartInteraction = () => {
      chartInteractionLockedRef.current = false;
      chart.applyOptions({ handleScroll: true, handleScale: true });
    };

    const lockChartInteraction = () => {
      chartInteractionLockedRef.current = true;
      chart.applyOptions({ handleScroll: false, handleScale: false });
    };

    const finalizeTwoPointTool = (
      scope: DrawingScopeTarget,
      draft: DrawingDraft,
      endPoint: { time: number; price: number },
    ) => {
      const start = draft.anchors[0]!;
      let endTime = endPoint.time;
      const endPrice = endPoint.price;
      const tfSec = getTimeframeSeconds(timeframeRef.current);
      if (draft.tool === "ray" && start.time === endTime && start.price === endPrice) {
        endTime = start.time + Math.max(1, tfSec);
      }
      const metadata: Record<string, unknown> = {};
      if (draft.tool === "fvg_box") {
        const resolvedDirection =
          draft.fvgPreset === "bullish" || draft.fvgPreset === "bearish"
            ? draft.fvgPreset
            : endPrice >= start.price
              ? "bullish"
              : "bearish";
        metadata.direction = resolvedDirection;
      }
      if (draft.tool === "order_block") {
        metadata.extend_right = draft.extendRight ?? true;
        metadata.label = "OB";
      }
      draftRef.current = null;
      placementStartPxRef.current = null;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      restoreChartInteraction();
      setDraftState(null);
      useDrawingStore.getState().setActiveTool("cursor");
      createUserDrawingWithDefault(
        scope,
        draft.tool,
        {
          anchors: [
            { role: "start", time: start.time, price: start.price },
            { role: "end", time: endTime, price: endPrice },
          ],
        },
        metadata,
      );
    };

    const finalizePathTool = (scope: DrawingScopeTarget, draft: DrawingDraft) => {
      const confirmed =
        draft.anchors.length >= 3 ? draft.anchors.slice(0, -1) : draft.anchors;
      const normalized = confirmed.map((anchor, idx) => ({
        role: `p${idx}`,
        time: anchor.time,
        price: anchor.price,
      }));
      draftRef.current = null;
      placementStartPxRef.current = null;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      restoreChartInteraction();
      setDraftState(null);
      useDrawingStore.getState().setActiveTool("cursor");
      if (normalized.length < 2) {
        syncOverlayPrimitive(null);
        return;
      }
      createUserDrawingWithDefault(scope, "path", { anchors: normalized });
    };

    const releasePointerSafely = (pointerId: number) => {
      try {
        if (typeof container.releasePointerCapture === "function") {
          container.releasePointerCapture(pointerId);
        }
      } catch {
        // Ignore jsdom / synthetic pointer events without active capture
      }
    };

    const startTwoPointDraft = (
      draftTool: PersistedDrawingType,
      pt: { px: number; py: number; time: number; price: number },
      pointerId: number,
      storeState: ReturnType<typeof useDrawingStore.getState>,
    ) => {
      const nextDraft: DrawingDraft = {
        tool: draftTool,
        anchors: [
          { role: "start", time: pt.time, price: pt.price },
          { role: "end", time: pt.time, price: pt.price },
        ],
        ...(draftTool === "fvg_box" ? { fvgPreset: storeState.fvgPreset } : {}),
        ...(draftTool === "order_block" ? { extendRight: storeState.obExtendRight } : {}),
      };
      draftRef.current = nextDraft;
      placementStartPxRef.current = { px: pt.px, py: pt.py };
      draftGestureStartedInPlotRef.current = true;
      draftPlacementPointerIdRef.current = pointerId;
      setDraftState(nextDraft);
      syncOverlayPrimitive(nextDraft);
      lockChartInteraction();
      try {
        if (typeof container.setPointerCapture === "function") {
          container.setPointerCapture(pointerId);
        }
      } catch {
        // Ignore jsdom / synthetic pointer events without active capture
      }
    };

    const handlePointerDown = (event: PointerEvent) => {
      if (useReplayStore.getState().pickStartArmed) {
        return;
      }
      if (event.pointerType === "mouse" && event.button !== 0) {
        return;
      }
      const hadOpenMenu = contextMenuOpenRef.current;
      setChartContextMenu(null);
      setObjectTreeOpen(false);
      if (dragRef.current !== null || draftPlacementPointerIdRef.current !== null) {
        return;
      }
      const scope = drawingScopeRef.current;
      if (scope === null) {
        return;
      }
      const rect = container.getBoundingClientRect();
      const px = event.clientX - rect.left;
      const py = event.clientY - rect.top;
      const { plotWidth, plotHeight, leftWidth } = getPlotBounds(rect.width, rect.height);
      const plotX = px - leftWidth;
      if (
        !Number.isFinite(px) ||
        !Number.isFinite(py) ||
        plotX < 0 ||
        py < 0 ||
        plotX >= plotWidth ||
        py >= plotHeight
      ) {
        return;
      }
      primitive.setViewportSize(plotWidth, plotHeight);

      const activeDraftPivot =
        draftRef.current !== null &&
        event.shiftKey &&
        ((draftRef.current.tool === "trendline" || draftRef.current.tool === "ray") &&
        draftRef.current.anchors[0] !== undefined
          ? true
          : draftRef.current.tool === "path" && draftRef.current.anchors.length >= 2)
          ? getAnglePivot(
              draftRef.current.tool === "path"
                ? draftRef.current.anchors[draftRef.current.anchors.length - 2]!
                : draftRef.current.anchors[0]!,
            )
          : null;
      const pt = resolveChartPoint(event.clientX, event.clientY, {
        invertMagnet: event.ctrlKey,
        anglePivot: activeDraftPivot,
      });
      const storeState = useDrawingStore.getState();
      const tool = storeState.activeTool;
      const scopeKey = buildDrawingScopeKey(scope.symbol, scope.contractId, scope.paneId);
      const scopeState = storeState.scopes[scopeKey];
      const scopeMutating = scopeState?.mutating === true;
      const liveDrawings = scopeState?.drawings ?? persistedDrawingsRef.current;
      const liveSelectedId = storeState.selectedByScope[scopeKey] ?? null;

      if (tool === "cursor") {
        if (draftRef.current !== null) {
          if (draftRef.current.tool === "measure" && pt !== null) {
            suppressTimeClickRef.current = true;
            finalizeTwoPointTool(scope, draftRef.current, pt);
          }
          return;
        }
        const hit = primitive.hitTestAt(plotX, py);
        if (hit === null) {
          suppressTimeClickRef.current = false;
          setContextMenuState(null);
          setSettingsOpen(false);
          if (scopeMutating) {
            return;
          }
          if (
            !hadOpenMenu &&
            event.shiftKey &&
            event.button === 0 &&
            pt !== null &&
            isMeasureShiftClickShortcut(chartSettingsRef.current.shortcuts.measure)
          ) {
            if (liveSelectedId !== null) {
              storeState.setSelectedDrawing(scope, null);
            }
            suppressTimeClickRef.current = true;
            startTwoPointDraft("measure", pt, event.pointerId, storeState);
            return;
          }
          if (liveSelectedId !== null) {
            storeState.setSelectedDrawing(scope, null);
          }
          if (event.button === 0) {
            panePanCandidateRef.current = true;
          }
          return;
        }
        panePanCandidateRef.current = false;
        suppressTimeClickRef.current = true;
        setContextMenuState(null);
        storeState.setSelectedDrawing(scope, hit.drawingId);
        const targetDrawing = liveDrawings.find((d) => d.id === hit.drawingId);
        if (targetDrawing === undefined || pt === null || targetDrawing.metadata?.locked === true) {
          return;
        }
        dragRef.current = {
          pointerId: event.pointerId,
          drawingId: targetDrawing.id,
          scope,
          scopeKey,
          startMutationEpoch: storeState.scopes[scopeKey]?.mutationEpoch ?? 0,
          originalDrawing: targetDrawing,
          anchorRole: hit.anchorRole,
          startPx: px,
          startPy: py,
          startTime: pt.time,
          startPrice: pt.price,
          currentAnchors: targetDrawing.coordinates.anchors.map((a) => ({ ...a })),
          hasMoved: false,
        };
        lockChartInteraction();
        try {
          if (typeof container.setPointerCapture === "function") {
            container.setPointerCapture(event.pointerId);
          }
        } catch {
          // Ignore jsdom / synthetic pointer events without active capture
        }
        return;
      }

      if (pt === null) {
        return;
      }
      suppressTimeClickRef.current = true;
      const tickSize = INSTRUMENT_SPECS[symbolRef.current].tickSize;
      const tfSec = getTimeframeSeconds(timeframeRef.current);

      if (tool === "vline") {
        const snappedTime = snapTimeToCandle(pt.rawTime, barsRef.current, tfSec);
        if (snappedTime === null) {
          return;
        }
        storeState.setActiveTool("cursor");
        createUserDrawingWithDefault(scope, "vline", {
          anchors: [{ role: "level", time: snappedTime, price: pt.price }],
        });
        return;
      }

      if (tool === "hline") {
        storeState.setActiveTool("cursor");
        createUserDrawingWithDefault(scope, "hline", {
          anchors: [{ role: "level", time: pt.time, price: pt.price }],
        });
        return;
      }

      if (tool === "long_position" || tool === "short_position") {
        const widthTime = Math.max(tfSec * 5, 60);
        const rawAnchors: DrawingAnchor[] =
          tool === "long_position"
            ? [
                { role: "entry", time: pt.time, price: pt.price },
                { role: "target", time: pt.time + widthTime, price: pt.price + tickSize * 20 },
                {
                  role: "stop",
                  time: pt.time + widthTime,
                  price: Math.max(tickSize, pt.price - tickSize * 10),
                },
              ]
            : [
                { role: "entry", time: pt.time, price: pt.price },
                {
                  role: "target",
                  time: pt.time + widthTime,
                  price: Math.max(tickSize, pt.price - tickSize * 20),
                },
                { role: "stop", time: pt.time + widthTime, price: pt.price + tickSize * 10 },
              ];
        const clampedAnchors = clampPositionAnchors(tool, rawAnchors, "entry", tickSize);
        storeState.setActiveTool("cursor");
        createUserDrawingWithDefault(scope, tool, { anchors: clampedAnchors });
        return;
      }

      if (tool === "path") {
        if (draftRef.current === null || draftRef.current.tool !== "path") {
          const nextDraft: DrawingDraft = {
            tool: "path",
            anchors: [
              { role: "p0", time: pt.time, price: pt.price },
              { role: "p1", time: pt.time, price: pt.price },
            ],
          };
          draftRef.current = nextDraft;
          placementStartPxRef.current = { px: pt.px, py: pt.py };
          draftGestureStartedInPlotRef.current = false;
          draftPlacementPointerIdRef.current = null;
          setDraftState(nextDraft);
          syncOverlayPrimitive(nextDraft);
          lockChartInteraction();
          return;
        }
        if (event.detail >= 2) {
          finalizePathTool(scope, draftRef.current);
          return;
        }
        const existing = draftRef.current.anchors;
        const commitIdx = Math.max(0, existing.length - 1);
        const committedAnchors: DrawingAnchor[] = [
          ...existing.slice(0, commitIdx),
          { role: `p${commitIdx}`, time: pt.time, price: pt.price },
        ];
        if (committedAnchors.length >= 64) {
          finalizePathTool(scope, {
            tool: "path",
            anchors: [
              ...committedAnchors,
              { role: `p${committedAnchors.length}`, time: pt.time, price: pt.price },
            ],
          });
          return;
        }
        const nextDraft: DrawingDraft = {
          tool: "path",
          anchors: [
            ...committedAnchors,
            { role: `p${commitIdx + 1}`, time: pt.time, price: pt.price },
          ],
        };
        draftRef.current = nextDraft;
        setDraftState(nextDraft);
        syncOverlayPrimitive(nextDraft);
        return;
      }

      if (draftRef.current === null) {
        startTwoPointDraft(tool, pt, event.pointerId, storeState);
      } else {
        finalizeTwoPointTool(scope, draftRef.current, pt);
      }
    };

    const handlePointerMove = (event: PointerEvent) => {
      const activeDrag = dragRef.current;
      if (activeDrag !== null) {
        if (event.pointerId !== activeDrag.pointerId) {
          return;
        }
        if (activeDrag.scopeKey !== drawingScopeKeyRef.current) {
          dragRef.current = null;
          restoreChartInteraction();
          syncOverlayPrimitive(null);
          return;
        }
        const rect = container.getBoundingClientRect();
        const rawPx = event.clientX - rect.left;
        const rawPy = event.clientY - rect.top;
        if (!activeDrag.hasMoved && Math.hypot(rawPx - activeDrag.startPx, rawPy - activeDrag.startPy) < 5) {
          return;
        }
        let dragAnglePivot: { px: number; py: number; time: number; price: number } | null = null;
        if (
          event.shiftKey &&
          activeDrag.anchorRole !== null &&
          (activeDrag.originalDrawing.type === "trendline" ||
            activeDrag.originalDrawing.type === "ray")
        ) {
          const opposite = activeDrag.originalDrawing.coordinates.anchors.find(
            (a) => a.role !== activeDrag.anchorRole,
          );
          if (opposite !== undefined) {
            dragAnglePivot = getAnglePivot(opposite);
          }
        }
        const pt = resolveChartPoint(event.clientX, event.clientY, {
          clampToPlot: true,
          invertMagnet: event.ctrlKey,
          anglePivot: dragAnglePivot,
        });
        if (pt === null) {
          return;
        }
        const tickSize = INSTRUMENT_SPECS[symbolRef.current].tickSize;
        const tfSec = getTimeframeSeconds(timeframeRef.current);
        let nextAnchors: DrawingAnchor[];

        if (activeDrag.originalDrawing.type === "vline") {
          const snappedTime = snapTimeToCandle(pt.rawTime, barsRef.current, tfSec);
          if (activeDrag.anchorRole !== null) {
            nextAnchors = activeDrag.originalDrawing.coordinates.anchors.map((a) =>
              a.role === activeDrag.anchorRole
                ? {
                    ...a,
                    time: snappedTime !== null ? snappedTime : a.time,
                    price: pt.price,
                  }
                : { ...a },
            );
          } else {
            const deltaPrice = pt.price - activeDrag.startPrice;
            nextAnchors = activeDrag.originalDrawing.coordinates.anchors.map((a) => ({
              ...a,
              time: snappedTime !== null ? snappedTime : a.time,
              price: Math.max(tickSize, snapPriceToTick(a.price + deltaPrice, tickSize)),
            }));
          }
        } else if (activeDrag.anchorRole !== null) {
          nextAnchors = applyDrawingHandleDrag(
            activeDrag.originalDrawing,
            activeDrag.anchorRole,
            pt,
          );
        } else {
          const deltaTime = pt.time - activeDrag.startTime;
          const deltaPrice = pt.price - activeDrag.startPrice;
          nextAnchors = activeDrag.originalDrawing.coordinates.anchors.map((a) => ({
            ...a,
            time: Math.max(MIN_DRAWING_TIMESTAMP_SEC, Math.round(a.time + deltaTime)),
            price: Math.max(tickSize, snapPriceToTick(a.price + deltaPrice, tickSize)),
          }));
        }

        if (
          activeDrag.originalDrawing.type === "long_position" ||
          activeDrag.originalDrawing.type === "short_position"
        ) {
          const movedRole =
            activeDrag.anchorRole === "entry" ||
            activeDrag.anchorRole === "target" ||
            activeDrag.anchorRole === "stop"
              ? activeDrag.anchorRole
              : "body";
          nextAnchors = clampPositionAnchors(
            activeDrag.originalDrawing.type,
            nextAnchors,
            movedRole,
            tickSize,
          );
        } else if (activeDrag.originalDrawing.type === "ray" && nextAnchors.length >= 2) {
          const start = nextAnchors[0]!;
          const end = nextAnchors[1]!;
          if (start.time === end.time && start.price === end.price) {
            nextAnchors[1] = { ...end, time: start.time + Math.max(1, tfSec) };
          }
        }

        activeDrag.currentAnchors = nextAnchors;
        activeDrag.hasMoved = true;
        syncOverlayPrimitive();
        return;
      }

      if (draftRef.current !== null) {
        if (draftRef.current.tool === "path") {
          const anchors = draftRef.current.anchors;
          const prevAnchor = anchors.length >= 2 ? anchors[anchors.length - 2] : anchors[0];
          const pathPivot =
            event.shiftKey && prevAnchor !== undefined ? getAnglePivot(prevAnchor) : null;
          const pt = resolveChartPoint(event.clientX, event.clientY, {
            clampToPlot: true,
            invertMagnet: event.ctrlKey,
            anglePivot: pathPivot,
          });
          if (pt === null) {
            return;
          }
          const updatedDraft: DrawingDraft = {
            ...draftRef.current,
            anchors: [
              ...anchors.slice(0, -1),
              { role: `p${anchors.length - 1}`, time: pt.time, price: pt.price },
            ],
          };
          draftRef.current = updatedDraft;
          setDraftState(updatedDraft);
          syncOverlayPrimitive(updatedDraft);
          return;
        }
        if (
          draftPlacementPointerIdRef.current !== null &&
          event.pointerId !== draftPlacementPointerIdRef.current
        ) {
          return;
        }
        const draftAnglePivot =
          event.shiftKey &&
          (draftRef.current.tool === "trendline" || draftRef.current.tool === "ray") &&
          draftRef.current.anchors[0] !== undefined
            ? getAnglePivot(draftRef.current.anchors[0])
            : null;
        const pt = resolveChartPoint(event.clientX, event.clientY, {
          clampToPlot: true,
          invertMagnet: event.ctrlKey,
          anglePivot: draftAnglePivot,
        });
        if (pt === null) {
          return;
        }
        const updatedDraft: DrawingDraft = {
          ...draftRef.current,
          anchors: [draftRef.current.anchors[0]!, { role: "end", time: pt.time, price: pt.price }],
        };
        draftRef.current = updatedDraft;
        setDraftState(updatedDraft);
        syncOverlayPrimitive(updatedDraft);
      }
    };

    const handlePointerUp = (event: PointerEvent) => {
      panePanCandidateRef.current = false;
      const finishedDrag = dragRef.current;
      if (finishedDrag !== null) {
        if (event.pointerId !== finishedDrag.pointerId) {
          return;
        }
        dragRef.current = null;
        restoreChartInteraction();
        releasePointerSafely(event.pointerId);
        syncOverlayPrimitive();
        const currentState = useDrawingStore.getState();
        const scopeState = currentState.scopes[finishedDrag.scopeKey];
        const currentDrawings = scopeState?.drawings ?? [];
        const liveDrawing = currentDrawings.find((d) => d.id === finishedDrag.drawingId);
        const stillValid =
          currentState.activeTool === "cursor" &&
          currentState.selectedByScope[finishedDrag.scopeKey] === finishedDrag.drawingId &&
          (scopeState?.mutationEpoch ?? 0) === finishedDrag.startMutationEpoch &&
          liveDrawing !== undefined &&
          liveDrawing.revision === finishedDrag.originalDrawing.revision;
        if (
          stillValid &&
          finishedDrag.hasMoved &&
          finishedDrag.scopeKey === drawingScopeKeyRef.current &&
          !anchorsEqual(
            finishedDrag.originalDrawing.coordinates.anchors,
            finishedDrag.currentAnchors,
          )
        ) {
          void currentState.updateDrawing(
            finishedDrag.scope,
            finishedDrag.drawingId,
            { coordinates: { anchors: finishedDrag.currentAnchors } },
            { expectedDrawingRevision: finishedDrag.originalDrawing.revision },
          );
        }
        return;
      }

      if (
        draftRef.current !== null &&
        draftPlacementPointerIdRef.current !== null &&
        event.pointerId !== draftPlacementPointerIdRef.current
      ) {
        return;
      }

      const wasDraftGesture = draftGestureStartedInPlotRef.current;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      releasePointerSafely(event.pointerId);

      if (draftRef.current !== null && placementStartPxRef.current !== null && wasDraftGesture) {
        const rect = container.getBoundingClientRect();
        const { leftWidth } = getPlotBounds(rect.width, rect.height);
        const px = event.clientX - rect.left - leftWidth;
        const py = event.clientY - rect.top;
        const dist = Math.hypot(
          px - placementStartPxRef.current.px,
          py - placementStartPxRef.current.py,
        );
        if (dist >= 5 && drawingScopeRef.current !== null) {
          const draftAnglePivot =
            event.shiftKey &&
            (draftRef.current.tool === "trendline" || draftRef.current.tool === "ray") &&
            draftRef.current.anchors[0] !== undefined
              ? getAnglePivot(draftRef.current.anchors[0])
              : null;
          const pt = resolveChartPoint(event.clientX, event.clientY, {
            clampToPlot: true,
            invertMagnet: event.ctrlKey,
            anglePivot: draftAnglePivot,
          });
          if (pt !== null) {
            finalizeTwoPointTool(drawingScopeRef.current, draftRef.current, pt);
          }
        }
      }
      if (draftRef.current === null) {
        restoreChartInteraction();
      }
    };

    const handlePointerCancel = (event: PointerEvent) => {
      panePanCandidateRef.current = false;
      if (dragRef.current !== null && event.pointerId !== dragRef.current.pointerId) {
        return;
      }
      if (
        dragRef.current === null &&
        draftRef.current !== null &&
        draftPlacementPointerIdRef.current !== null &&
        event.pointerId !== draftPlacementPointerIdRef.current
      ) {
        return;
      }
      restoreChartInteraction();
      releasePointerSafely(event.pointerId);
      dragRef.current = null;
      draftRef.current = null;
      placementStartPxRef.current = null;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      suppressTimeClickRef.current = false;
      setDraftState(null);
      syncOverlayPrimitive(null);
    };

    const handleContextMenu = (event: MouseEvent) => {
      const scope = drawingScopeRef.current;
      const storeState = useDrawingStore.getState();
      if (
        scope !== null &&
        storeState.activeTool === "path" &&
        draftRef.current !== null &&
        draftRef.current.tool === "path"
      ) {
        event.preventDefault();
        event.stopPropagation();
        finalizePathTool(scope, draftRef.current);
        return;
      }
      if (storeState.activeTool !== "cursor") {
        setContextMenuState(null);
        setChartContextMenu(null);
        return;
      }
      const rect = container.getBoundingClientRect();
      const px = event.clientX - rect.left;
      const py = event.clientY - rect.top;
      const { plotWidth, plotHeight } = getPlotBounds(rect.width, rect.height);
      let leftScaleWidth = 0;
      if (typeof chart.priceScale === "function") {
        try {
          const leftScale = chart.priceScale("left") as { width?: () => number } | undefined;
          const rawWidth = typeof leftScale?.width === "function" ? leftScale.width() : 0;
          if (Number.isFinite(rawWidth) && rawWidth > 0) {
            leftScaleWidth = rawWidth;
          }
        } catch {
          leftScaleWidth = 0;
        }
      }
      const plotX = px - leftScaleWidth;
      if (
        !Number.isFinite(px) ||
        !Number.isFinite(py) ||
        plotX < 0 ||
        py < 0 ||
        plotX >= plotWidth ||
        py >= plotHeight
      ) {
        setContextMenuState(null);
        setChartContextMenu(null);
        return;
      }
      primitive.setViewportSize(plotWidth, plotHeight);
      const hit = scope !== null ? primitive.hitTestAt(plotX, py) : null;
      event.preventDefault();
      event.stopPropagation();
      setPaneBounds({ width: rect.width, height: rect.height });
      if (hit !== null && scope !== null) {
        storeState.setSelectedDrawing(scope, hit.drawingId);
        setChartContextMenu(null);
        setObjectTreeOpen(false);
        setChartSettingsOpen(false);
        setContextMenuState({ x: px, y: py, drawingId: hit.drawingId });
        setSettingsOpen(false);
        return;
      }
      const rawPrice =
        typeof candleSeries.coordinateToPrice === "function"
          ? candleSeries.coordinateToPrice(py)
          : null;
      const clickedPrice =
        rawPrice !== null && Number.isFinite(rawPrice) && Number(rawPrice) > 0
          ? Number(rawPrice)
          : null;
      const rawClickedTime = xToTime(
        plotX,
        chart.timeScale(),
        barsRef.current,
        getTimeframeSeconds(timeframeRef.current),
      );
      const clickedTime: UTCTimestamp | null =
        rawClickedTime !== null && Number.isFinite(rawClickedTime)
          ? (Math.round(rawClickedTime) as UTCTimestamp)
          : (lastHoveredTimeRef.current ??
            (latestBarRef.current !== null
              ? (Math.round(latestBarRef.current.time) as UTCTimestamp)
              : null));
      setContextMenuState(null);
      setSettingsOpen(false);
      setObjectTreeOpen(false);
      setChartSettingsOpen(false);
      setChartContextMenu({ x: px, y: py, price: clickedPrice, time: clickedTime });
    };

    const handleDoubleClick = (event: MouseEvent) => {
      const scope = drawingScopeRef.current;
      const storeState = useDrawingStore.getState();
      if (
        scope !== null &&
        storeState.activeTool === "path" &&
        draftRef.current !== null &&
        draftRef.current.tool === "path"
      ) {
        event.preventDefault();
        event.stopPropagation();
        finalizePathTool(scope, draftRef.current);
        return;
      }
      if (scope === null || storeState.activeTool !== "cursor") {
        return;
      }
      const rect = container.getBoundingClientRect();
      const px = event.clientX - rect.left;
      const py = event.clientY - rect.top;
      const { plotWidth, plotHeight, leftWidth } = getPlotBounds(rect.width, rect.height);
      const plotX = px - leftWidth;
      if (
        !Number.isFinite(px) ||
        !Number.isFinite(py) ||
        plotX < 0 ||
        py < 0 ||
        plotX >= plotWidth ||
        py >= plotHeight
      ) {
        return;
      }
      primitive.setViewportSize(plotWidth, plotHeight);
      const hit = primitive.hitTestAt(plotX, py);
      if (hit === null) {
        return;
      }
      event.preventDefault();
      event.stopPropagation();
      storeState.setSelectedDrawing(scope, hit.drawingId);
      setContextMenuState(null);
      setSettingsOpen(true);
    };

    finalizePathRef.current = () => {
      const scope = drawingScopeRef.current;
      const activeDraft = draftRef.current;
      if (scope !== null && activeDraft !== null && activeDraft.tool === "path") {
        finalizePathTool(scope, activeDraft);
      }
    };

    const handlePointerLeave = () => {
      setFutureCrosshairBadge((prev) => (prev === null ? prev : null));
    };

    const handleContainerMouseDown = (event: MouseEvent) => {
      if (
        event.button === 0 &&
        useDrawingStore.getState().activeTool === "cursor" &&
        dragRef.current === null &&
        draftRef.current === null &&
        !useReplayStore.getState().pickStartArmed
      ) {
        panePanCandidateRef.current = true;
        const rawLogical =
          typeof chart.timeScale().getVisibleLogicalRange === "function"
            ? chart.timeScale().getVisibleLogicalRange()
            : null;
        const logicalRange =
          rawLogical !== null &&
          typeof rawLogical.from === "number" &&
          typeof rawLogical.to === "number" &&
          Number.isFinite(rawLogical.from) &&
          Number.isFinite(rawLogical.to)
            ? { from: rawLogical.from, to: rawLogical.to }
            : null;
        mouseDownOriginRef.current = {
          clientX: event.clientX,
          clientY: event.clientY,
          logicalRange,
        };
      } else {
        panePanCandidateRef.current = false;
        mouseDownOriginRef.current = null;
      }
    };

    const handleContainerWheel = (event: WheelEvent) => {
      if (
        (event.deltaX === 0 && event.deltaY === 0) ||
        dragRef.current !== null ||
        draftRef.current !== null ||
        chartInteractionLockedRef.current ||
        barsRef.current.length === 0
      ) {
        return;
      }
      if (
        activeProgrammaticOpRef.current !== null ||
        pendingRestoreRef.current !== null ||
        pendingInboundSyncRef.current !== null
      ) {
        supersedeWithCurrentUserFocus();
      }
    };

    const handleWindowMouseMove = (event: MouseEvent) => {
      if (
        !panePanCandidateRef.current ||
        (event.buttons & 1) === 0 ||
        useDrawingStore.getState().activeTool !== "cursor" ||
        dragRef.current !== null ||
        draftRef.current !== null ||
        chartInteractionLockedRef.current ||
        barsRef.current.length === 0
      ) {
        if ((event.buttons & 1) === 0) {
          panePanCandidateRef.current = false;
          mouseDownOriginRef.current = null;
        }
        return;
      }
      const origin = mouseDownOriginRef.current;
      if (origin === null) {
        return;
      }
      const movedPx = Math.hypot(event.clientX - origin.clientX, event.clientY - origin.clientY);
      const rawCurrentLogical =
        typeof chart.timeScale().getVisibleLogicalRange === "function"
          ? chart.timeScale().getVisibleLogicalRange()
          : null;
      const currentLogical =
        rawCurrentLogical !== null &&
        typeof rawCurrentLogical.from === "number" &&
        typeof rawCurrentLogical.to === "number" &&
        Number.isFinite(rawCurrentLogical.from) &&
        Number.isFinite(rawCurrentLogical.to)
          ? { from: rawCurrentLogical.from, to: rawCurrentLogical.to }
          : null;
      const logicalChanged =
        (origin.logicalRange === null) !== (currentLogical === null) ||
        (origin.logicalRange !== null &&
          currentLogical !== null &&
          (currentLogical.from !== origin.logicalRange.from ||
            currentLogical.to !== origin.logicalRange.to));
      const horizontalMoved = Math.abs(event.clientX - origin.clientX) > 0;
      const hasPanMovement =
        origin.logicalRange !== null
          ? horizontalMoved && logicalChanged
          : horizontalMoved && movedPx >= 5;
      if (!hasPanMovement) {
        return;
      }
      if (
        activeProgrammaticOpRef.current !== null ||
        pendingRestoreRef.current !== null ||
        pendingInboundSyncRef.current !== null
      ) {
        supersedeWithCurrentUserFocus();
      }
    };

    const handleWindowMouseUpOrBlur = () => {
      panePanCandidateRef.current = false;
      mouseDownOriginRef.current = null;
    };

    container.addEventListener("pointerdown", handlePointerDown);
    container.addEventListener("pointermove", handlePointerMove);
    container.addEventListener("pointerup", handlePointerUp);
    container.addEventListener("pointercancel", handlePointerCancel);
    container.addEventListener("pointerleave", handlePointerLeave);
    container.addEventListener("contextmenu", handleContextMenu);
    container.addEventListener("dblclick", handleDoubleClick);
    container.addEventListener("mousedown", handleContainerMouseDown);
    container.addEventListener("wheel", handleContainerWheel, { capture: false, passive: true });
    window.addEventListener("mousemove", handleWindowMouseMove, { capture: false });
    window.addEventListener("mouseup", handleWindowMouseUpOrBlur);
    window.addEventListener("blur", handleWindowMouseUpOrBlur);

    const unsubscribeDrawingStore = useDrawingStore.subscribe((state) => {
      const activeDrag = dragRef.current;
      if (activeDrag === null) {
        return;
      }
      const scopeState = state.scopes[activeDrag.scopeKey];
      const scopeDrawings = scopeState?.drawings ?? [];
      const liveDrawing = scopeDrawings.find((d) => d.id === activeDrag.drawingId);
      const stillSelected = state.selectedByScope[activeDrag.scopeKey] === activeDrag.drawingId;
      const sameMutationEpoch = (scopeState?.mutationEpoch ?? 0) === activeDrag.startMutationEpoch;
      const sameDrawingRevision =
        liveDrawing !== undefined && liveDrawing.revision === activeDrag.originalDrawing.revision;
      if (
        state.activeTool !== "cursor" ||
        !stillSelected ||
        !sameMutationEpoch ||
        !sameDrawingRevision
      ) {
        dragRef.current = null;
        restoreChartInteraction();
        syncOverlayPrimitive(null);
      }
    });

    const timeScale = chart.timeScale();
    const handleVisibleTimeRangeChange = (range: IRange<Time> | null) => {
      updateScrollToRealTimeVisibility();
      const activeOp = activeProgrammaticOpRef.current;
      if (isApplyingProgrammaticRef.current) {
        return;
      }
      // Keep passive initial_fit transparent to AgentStore so immediate post-mount callbacks
      // report directly, while explicit reset_view suppresses pre-settle noise until rAF.
      if (activeOp !== null && activeOp.intent.kind !== "initial_fit") {
        if (activeOp.suppressPeer) {
          return;
        }
      }
      if (
        range !== null &&
        typeof range.from === "number" &&
        typeof range.to === "number"
      ) {
        const activeCursor =
          wasReplayActiveRef.current ? replayCursorTimeRef.current : null;
        if (activeCursor !== null) {
          const clampedTo = Math.min(range.to, activeCursor);
          const clampedFrom = Math.min(range.from, clampedTo);
          useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, {
            from: clampedFrom,
            to: clampedTo,
          });
        } else {
          useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, {
            from: range.from,
            to: range.to,
          });
        }
      } else if (range === null && wasReplayActiveRef.current) {
        useAgentStore.getState().reportPaneVisibleTimeRange(paneIdRef.current, null);
      }
      if (activeOp !== null && activeOp.suppressPeer) {
        return;
      }
      if (
        range !== null &&
        typeof range.from === "number" &&
        typeof range.to === "number"
      ) {
        syncControllerRef.current?.onVisibleTimeRangeChange(paneIdRef.current, {
          from: range.from as UTCTimestamp,
          to: range.to as UTCTimestamp,
        });
      }
    };
    timeScale.subscribeVisibleTimeRangeChange(handleVisibleTimeRangeChange);
    const handleVisibleLogicalRangeChange = () => {
      updateScrollToRealTimeVisibility();
    };
    const hasLogicalSub =
      typeof (timeScale as { subscribeVisibleLogicalRangeChange?: unknown })
        .subscribeVisibleLogicalRangeChange === "function";
    if (hasLogicalSub) {
      timeScale.subscribeVisibleLogicalRangeChange(handleVisibleLogicalRangeChange);
    }

    const resizeObserver = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry === undefined) {
        return;
      }
      const nextWidth = Math.floor(entry.contentRect.width);
      const nextHeight = Math.floor(entry.contentRect.height);
      if (nextWidth > 0 && nextHeight > 0) {
        chart.applyOptions({ width: nextWidth, height: nextHeight });
        const nextBounds = getPlotBounds(nextWidth, nextHeight);
        primitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        backtestPrimitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        verticalCursorPrimitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        setPaneBounds({ width: nextWidth, height: nextHeight });
        syncPlotInsets(nextWidth, nextHeight);
        updateScrollToRealTimeVisibility();
      }
    });
    resizeObserver.observe(container);
    syncPlotInsetsRef.current = () => {
      const rectWidth =
        container.clientWidth > 0 ? container.clientWidth : paneBoundsRef.current.width;
      const rectHeight =
        container.clientHeight > 0 ? container.clientHeight : paneBoundsRef.current.height;
      if (rectWidth > 0 && rectHeight > 0) {
        const nextBounds = getPlotBounds(rectWidth, rectHeight);
        primitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        backtestPrimitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        verticalCursorPrimitive.setViewportSize(nextBounds.plotWidth, nextBounds.plotHeight);
        syncPlotInsets(rectWidth, rectHeight);
      }
    };
    syncPlotInsets(container.clientWidth, container.clientHeight);

    const indicatorSeriesMap = indicatorSeriesMapRef.current;
    const agentIndicatorSeriesMap = agentIndicatorSeriesMapRef.current;

    return () => {
      unsubscribeDrawingStore();
      cancelPendingRangeSuppressionRaf();
      activeProgrammaticOpRef.current = null;
      panePanCandidateRef.current = false;
      mouseDownOriginRef.current = null;
      suppressTimeClickRef.current = false;
      dragRef.current = null;
      draftRef.current = null;
      placementStartPxRef.current = null;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      restoreChartInteraction();
      container.removeEventListener("pointerdown", handlePointerDown);
      container.removeEventListener("pointermove", handlePointerMove);
      container.removeEventListener("pointerup", handlePointerUp);
      container.removeEventListener("pointercancel", handlePointerCancel);
      container.removeEventListener("pointerleave", handlePointerLeave);
      container.removeEventListener("contextmenu", handleContextMenu);
      container.removeEventListener("dblclick", handleDoubleClick);
      container.removeEventListener("mousedown", handleContainerMouseDown);
      container.removeEventListener("wheel", handleContainerWheel);
      window.removeEventListener("mousemove", handleWindowMouseMove);
      window.removeEventListener("mouseup", handleWindowMouseUpOrBlur);
      window.removeEventListener("blur", handleWindowMouseUpOrBlur);
      finalizePathRef.current = null;
      syncPlotInsetsRef.current = null;
      resizeObserver.disconnect();
      chart.unsubscribeCrosshairMove(handleCrosshair);
      chart.unsubscribeClick(handleClick);
      timeScale.unsubscribeVisibleTimeRangeChange(handleVisibleTimeRangeChange);
      if (
        hasLogicalSub &&
        typeof (timeScale as { unsubscribeVisibleLogicalRangeChange?: unknown })
          .unsubscribeVisibleLogicalRangeChange === "function"
      ) {
        timeScale.unsubscribeVisibleLogicalRangeChange(handleVisibleLogicalRangeChange);
      }
      if (typeof candleSeries.detachPrimitive === "function") {
        candleSeries.detachPrimitive(primitive);
        candleSeries.detachPrimitive(backtestPrimitive);
        if (verticalCursorAttachedRef.current) {
          candleSeries.detachPrimitive(verticalCursorPrimitive);
        }
        if (countdownAttachedRef.current) {
          candleSeries.detachPrimitive(countdownPrimitive);
        }
      }
      markersPluginRef.current?.detach();
      markersPluginRef.current = null;
      indicatorSeriesMap.clear();
      agentIndicatorSeriesMap.clear();
      verticalCursorAttachedRef.current = false;
      verticalCursorPrimitiveRef.current = null;
      countdownAttachedRef.current = false;
      countdownPrimitiveRef.current = null;
      lastAppliedNativeLastValueRef.current = null;
      pendingWsClockRef.current = null;
      setHasClockTick(false);
      reopenRetryCancelRef.current?.();
      reopenRetryCancelRef.current = null;
      activeReopenKeyRef.current = null;
      reopenRetryAttemptRef.current = 0;
      lastAppliedRightOffsetRef.current = null;
      lastCandleColorKeyRef.current = "";
      lastHoveredTimeRef.current = null;
      backtestPrimitiveRef.current = null;
      primitiveRef.current = null;
      chart.remove();
      chartRef.current = null;
      candleSeriesRef.current = null;
      volumeSeriesRef.current = null;
      fullBarsRef.current = [];
      latestFullBarRef.current = null;
      lastFullBarTimeRef.current = null;
      barsRef.current = [];
      barCloseByTimeRef.current.clear();
      latestBarRef.current = null;
      lastBarTimeRef.current = null;
      setShowScrollToRecent(false);
      setFutureCrosshairBadge(null);
    };
  }, [
    applyNativeLastValueVisibility,
    cancelPendingRangeSuppressionRaf,
    renderLegendForBar,
    supersedeWithCurrentUserFocus,
    syncOverlayPrimitive,
    updateScrollToRealTimeVisibility,
  ]);

  useEffect(() => {
    if (draftRef.current !== null && activeTool !== draftRef.current.tool) {
      draftRef.current = null;
      placementStartPxRef.current = null;
      draftGestureStartedInPlotRef.current = false;
      draftPlacementPointerIdRef.current = null;
      setDraftState(null);
      syncOverlayPrimitive(null);
      chartInteractionLockedRef.current = false;
      chartRef.current?.applyOptions({ handleScroll: true, handleScale: true });
    }
    if (activeTool !== "cursor") {
      setContextMenuState(null);
      setSettingsOpen(false);
      setChartContextMenu(null);
      setObjectTreeOpen(false);
    }
  }, [activeTool, syncOverlayPrimitive]);

  useEffect(() => {
    dragRef.current = null;
    draftRef.current = null;
    placementStartPxRef.current = null;
    draftGestureStartedInPlotRef.current = false;
    draftPlacementPointerIdRef.current = null;
    suppressTimeClickRef.current = false;
    setDraftState(null);
    setContextMenuState(null);
    setSettingsOpen(false);
    setChartContextMenu(null);
    setChartSettingsOpen(false);
    setObjectTreeOpen(false);
    syncOverlayPrimitive(null);
    chartInteractionLockedRef.current = false;
    chartRef.current?.applyOptions({ handleScroll: true, handleScale: true });
  }, [drawingScopeKey, pane.root_symbol, pane.pane_id, syncOverlayPrimitive]);

  useEffect(() => {
    if (selectedDrawingId === null) {
      setContextMenuState(null);
      setSettingsOpen(false);
    }
  }, [selectedDrawingId]);

  useEffect(() => {
    if (drawingScope !== null && !templatesLoaded) {
      void useDrawingStore.getState().loadTemplates();
    }
  }, [drawingScope, templatesLoaded]);

  useEffect(() => {
    const chart = chartRef.current;
    const candleSeries = candleSeriesRef.current;
    const volumeSeries = volumeSeriesRef.current;
    if (chart === null || candleSeries === null) {
      return;
    }
    const { symbol, scales, canvas, statusLine } = chartSettings;
    const gradientType =
      (ColorType as unknown as { VerticalGradient?: ColorType }).VerticalGradient ??
      ("gradient" as ColorType);
    const background =
      canvas.backgroundType === "gradient"
        ? {
            type: gradientType,
            topColor: canvas.backgroundColor1,
            bottomColor: canvas.backgroundColor2,
          }
        : {
            type: ColorType.Solid,
            color: canvas.backgroundColor1,
          };
    const scaleModeValue = LWC_SCALE_MODE_MAP[scales.scaleMode];
    const scaleMargins = {
      top: Math.max(0, Math.min(0.45, canvas.marginTop / 100)),
      bottom: Math.max(0, Math.min(0.45, canvas.marginBottom / 100)),
    };
    const rightVisible =
      scales.scalesPlacement === "right" || scales.scalesPlacement === "both";
    const leftVisible = scales.scalesPlacement === "left" || scales.scalesPlacement === "both";
    const rightOffsetChanged = lastAppliedRightOffsetRef.current !== canvas.marginRightBars;

    if (typeof chart.applyOptions === "function") {
      chart.applyOptions({
        layout: {
          background,
          textColor: canvas.scalesTextColor,
          fontSize: canvas.scalesFontSize,
        },
        grid: {
          vertLines: {
            visible: canvas.vertGridVisible,
            color: canvas.vertGridColor,
          },
          horzLines: {
            visible: canvas.horzGridVisible,
            color: canvas.horzGridColor,
          },
        },
        rightPriceScale: {
          visible: rightVisible,
          mode: scaleModeValue,
          invertScale: scales.invertScale,
          borderColor: canvas.scalesLineColor,
          scaleMargins,
          minimumWidth: PRICE_SCALE_MINIMUM_WIDTH,
        },
        leftPriceScale: {
          visible: leftVisible,
          mode: scaleModeValue,
          invertScale: scales.invertScale,
          borderColor: canvas.scalesLineColor,
          scaleMargins,
          minimumWidth: PRICE_SCALE_MINIMUM_WIDTH,
        },
        timeScale: {
          borderColor: canvas.scalesLineColor,
          timeVisible: scales.showTime,
          secondsVisible: scales.showSeconds,
          ...(rightOffsetChanged ? { rightOffset: canvas.marginRightBars } : {}),
          tickMarkFormatter: (time: Time, tickMarkType: number) =>
            formatTickMarkTimestamp(time, tickMarkType, chartSettings),
        },
        localization: {
          timeFormatter: (time: Time) => formatChartTimestamp(time, chartSettings),
        },
      });
    }
    if (rightOffsetChanged) {
      lastAppliedRightOffsetRef.current = canvas.marginRightBars;
    }
    syncPlotInsetsRef.current?.();

    if (typeof candleSeries.applyOptions === "function") {
      const tickSize = INSTRUMENT_SPECS[pane.root_symbol].tickSize;
      const targetPriceScaleId = scales.scalesPlacement === "left" ? "left" : "right";
      const badgeVisible = countdownPrimitiveRef.current?.isBadgeVisible() ?? false;
      const desiredLastValueVisible = scales.lastPriceLabelVisible && !badgeVisible;
      lastAppliedNativeLastValueRef.current = desiredLastValueVisible;
      candleSeries.applyOptions({
        priceScaleId: targetPriceScaleId,
        upColor: symbol.bodyVisible ? symbol.bodyUpColor : "transparent",
        downColor: symbol.bodyVisible ? symbol.bodyDownColor : "transparent",
        borderVisible: symbol.borderVisible,
        borderUpColor: symbol.borderUpColor,
        borderDownColor: symbol.borderDownColor,
        wickVisible: symbol.wickVisible,
        wickUpColor: symbol.wickUpColor,
        wickDownColor: symbol.wickDownColor,
        priceLineVisible: scales.lastPriceLineVisible,
        lastValueVisible: desiredLastValueVisible,
        priceFormat: resolvePrecisionFormat(symbol.precision, tickSize),
      });
    }
    syncCountdownPrimitive();

    if (volumeSeries !== null && typeof volumeSeries.applyOptions === "function") {
      volumeSeries.applyOptions({
        visible: statusLine.showVolume,
      });
    }

    const nextCandleColorKey = symbol.colorBarsOnPrevClose
      ? `1|${symbol.bodyVisible ? 1 : 0}|${symbol.bodyUpColor}|${symbol.bodyDownColor}|${symbol.borderUpColor}|${symbol.borderDownColor}|${symbol.wickUpColor}|${symbol.wickDownColor}`
      : "0";
    const candleColorChanged = lastCandleColorKeyRef.current !== nextCandleColorKey;
    lastCandleColorKeyRef.current = nextCandleColorKey;
    if (barsRef.current.length > 0 && candleColorChanged) {
      const activeOp = activeProgrammaticOpRef.current;
      if (activeOp !== null && activeOp.intent.kind !== "user_focus") {
        runProgrammaticVisibleRange(
          () => {
            candleSeries.setData(buildCandleSeriesData(barsRef.current, chartSettings));
            applyViewportIntentToChart(activeOp.intent);
          },
          activeOp.intent,
          { suppressPeer: activeOp.suppressPeer, broadcastOnSettle: activeOp.broadcastOnSettle },
        );
      } else {
        const snapshot =
          hasLoadedTargetKeyRef.current !== ""
            ? snapshotViewportRange(chart, barsRef.current)
            : null;
        if (snapshot !== null) {
          const focus = captureCandleAnchoredUserFocus(chart, barsRef.current);
          runProgrammaticVisibleRange(
            () => {
              candleSeries.setData(buildCandleSeriesData(barsRef.current, chartSettings));
              applyRestoredViewportRange(chart, snapshot, barsRef.current);
            },
            { kind: "user_focus", focus },
            {
              suppressPeer: activeOp?.suppressPeer ?? true,
              broadcastOnSettle: activeOp?.broadcastOnSettle ?? false,
            },
          );
        } else {
          candleSeries.setData(buildCandleSeriesData(barsRef.current, chartSettings));
        }
      }
    }
    const bars = barsRef.current;
    const prevClose = bars.length >= 2 ? bars[bars.length - 2]!.close : null;
    renderLegendForBar(latestBarRef.current, prevClose);
  }, [
    applyViewportIntentToChart,
    chartSettings,
    pane.root_symbol,
    renderLegendForBar,
    runProgrammaticVisibleRange,
    syncCountdownPrimitive,
  ]);

  useEffect(() => {
    const bars = barsRef.current;
    const prevClose = bars.length >= 2 ? bars[bars.length - 2]!.close : null;
    renderLegendForBar(latestBarRef.current, prevClose);
  }, [replayFilteredAgentIndicators, renderLegendForBar]);

  useEffect(() => {
    const chart = chartRef.current;
    const candleSeries = candleSeriesRef.current;
    const verticalPrim = verticalCursorPrimitiveRef.current;
    if (chart === null) {
      return;
    }
    const { canvas } = chartSettings;
    const normalMode = CrosshairMode.Normal ?? 0;
    const crosshairStyleValue = LWC_LINE_STYLE_MAP[canvas.crosshairStyle];
    if (typeof chart.applyOptions === "function") {
      chart.applyOptions({
        crosshair: {
          mode: normalMode as CrosshairMode,
          vertLine: {
            visible: lockedVerticalTime === null,
            color: canvas.crosshairColor,
            style: crosshairStyleValue,
          },
          horzLine: {
            visible: true,
            color: canvas.crosshairColor,
            style: crosshairStyleValue,
          },
        },
      });
    }
    if (candleSeries !== null && verticalPrim !== null) {
      if (lockedVerticalTime !== null) {
        if (!verticalCursorAttachedRef.current && typeof candleSeries.attachPrimitive === "function") {
          candleSeries.attachPrimitive(verticalPrim);
          verticalCursorAttachedRef.current = true;
        }
        syncVerticalCursorPrimitive(lockedVerticalTime);
      } else {
        syncVerticalCursorPrimitive(null);
        if (verticalCursorAttachedRef.current && typeof candleSeries.detachPrimitive === "function") {
          candleSeries.detachPrimitive(verticalPrim);
          verticalCursorAttachedRef.current = false;
        }
      }
    }
  }, [chartSettings, lockedVerticalTime, pane.timeframe, syncVerticalCursorPrimitive]);

  const applyPriceScaleAutoFit = useCallback((enabled: boolean) => {
    const chart = chartRef.current;
    if (chart === null || typeof chart.priceScale !== "function") {
      return;
    }
    try {
      chart.priceScale("right").applyOptions({ autoScale: enabled });
    } catch {
      // Ignore mocks or disabled right scale
    }
    try {
      chart.priceScale("left").applyOptions({ autoScale: enabled });
    } catch {
      // Ignore disabled left scale
    }
  }, []);

  const handleToggleAutoFit = useCallback(() => {
    setAutoFitEnabled((prev) => {
      const next = !prev;
      applyPriceScaleAutoFit(next);
      return next;
    });
  }, [applyPriceScaleAutoFit]);

  const handleResetChartView = useCallback(() => {
    const chart = chartRef.current;
    if (chart === null) {
      return;
    }
    pendingRestoreRef.current = null;
    pendingInboundSyncRef.current = null;
    transientExpandedLookbackRef.current = null;
    viewportIntentRevRef.current += 1;
    runProgrammaticVisibleRange(
      () => {
        chart.timeScale().fitContent();
      },
      { kind: "reset_view" },
      { suppressPeer: true, broadcastOnSettle: false },
    );
    setAutoFitEnabled(true);
    applyPriceScaleAutoFit(true);
    updateScrollToRealTimeVisibility();
  }, [applyPriceScaleAutoFit, runProgrammaticVisibleRange, updateScrollToRealTimeVisibility]);

  const handleScrollToRealTime = useCallback(() => {
    const chart = chartRef.current;
    if (chart === null) {
      return;
    }
    pendingRestoreRef.current = null;
    pendingInboundSyncRef.current = null;
    viewportIntentRevRef.current += 1;
    runProgrammaticVisibleRange(
      () => {
        const ts = chart.timeScale();
        if (typeof ts.scrollToRealTime === "function") {
          ts.scrollToRealTime();
        }
      },
      { kind: "scroll_to_realtime" },
      { suppressPeer: true, broadcastOnSettle: true },
    );
    setShowScrollToRecent(false);
  }, [runProgrammaticVisibleRange]);

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setContextMenuState(null);
        setSettingsOpen(false);
        setChartContextMenu(null);
        setChartSettingsOpen(false);
        setObjectTreeOpen(false);
        setCustomTfPopoverOpen(false);
        if (draftRef.current !== null) {
          draftRef.current = null;
          placementStartPxRef.current = null;
          draftGestureStartedInPlotRef.current = false;
          draftPlacementPointerIdRef.current = null;
          setDraftState(null);
          syncOverlayPrimitive(null);
          chartInteractionLockedRef.current = false;
          chartRef.current?.applyOptions({ handleScroll: true, handleScale: true });
        }
        return;
      }
      if (event.key === "Enter" && draftRef.current?.tool === "path") {
        event.preventDefault();
        finalizePathRef.current?.();
        return;
      }
      if (
        !event.defaultPrevented &&
        event.altKey &&
        event.shiftKey &&
        !event.ctrlKey &&
        !event.metaKey &&
        event.key === "ArrowRight" &&
        isActiveRef.current
      ) {
        const target = event.target as HTMLElement | null;
        const tag = target?.tagName?.toUpperCase() ?? "";
        if (
          tag === "INPUT" ||
          tag === "TEXTAREA" ||
          tag === "SELECT" ||
          target?.isContentEditable
        ) {
          return;
        }
        event.preventDefault();
        handleScrollToRealTime();
        return;
      }
      if (
        !event.defaultPrevented &&
        event.altKey &&
        (event.key === "r" || event.key === "R") &&
        isActiveRef.current
      ) {
        const target = event.target as HTMLElement | null;
        const tag = target?.tagName?.toUpperCase() ?? "";
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
          return;
        }
        event.preventDefault();
        handleResetChartView();
      }
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => {
      window.removeEventListener("keydown", handleKeyDown);
    };
  }, [handleResetChartView, handleScrollToRealTime, syncOverlayPrimitive]);

  useEffect(() => {
    syncOverlayPrimitive(draftState);
  }, [
    draftState,
    pane.root_symbol,
    pane.timeframe,
    persistedDrawings,
    selectedDrawingId,
    syncOverlayPrimitive,
  ]);

  useEffect(() => {
    if (!resolvedContractIdForScope) {
      return;
    }
    void useDrawingStore.getState().loadScope({
      symbol: pane.root_symbol,
      contractId: resolvedContractIdForScope,
      paneId: pane.pane_id,
    });
  }, [pane.pane_id, pane.root_symbol, resyncNonce, resolvedContractIdForScope]);

  useEffect(() => {
    feedStateRef.current =
      typeof wsClient.getLastFeedState === "function"
        ? wsClient.getLastFeedState()
        : (lastKnownFeedStateByClient.get(wsClient) ?? null);
    const agentStore = useAgentStore.getState();
    if (typeof wsClient.getConnectionState === "function") {
      agentStore.setWsConnectionState(wsClient.getConnectionState());
    }
    const existingBootId =
      typeof wsClient.getActiveBootId === "function" ? wsClient.getActiveBootId() : null;
    const awaitingInitial =
      typeof wsClient.isAwaitingInitialSnapshot === "function" &&
      wsClient.isAwaitingInitialSnapshot();
    if (
      !awaitingInitial &&
      existingBootId !== null &&
      typeof wsClient.getContractsHealth === "function"
    ) {
      const hubConn = wsClient.getHubConnected();
      const globalRec = wsClient.getGlobalRecoveryActive();
      agentStore.applyHealthSnapshot(
        {
          type: "feed_status",
          boot_id: existingBootId,
          status_seq: wsClient.getLastStatusSeq(),
          ...(hubConn !== null ? { hub_connected: hubConn } : {}),
          ...(globalRec !== null ? { global_recovery_active: globalRec } : {}),
          ...(feedStateRef.current !== null ? { feed_state: feedStateRef.current } : {}),
          contracts: wsClient.getContractsHealth(),
        },
        "ws",
      );
    } else if (!awaitingInitial) {
      agentStore.setLiveFeedState(feedStateRef.current);
    }
    if (typeof wsClient.onFeedStatus !== "function") {
      return;
    }
    const removeFeedStatusListener = wsClient.onFeedStatus((msg) => {
      const accepted = useAgentStore.getState().applyHealthSnapshot(msg, "ws");
      if (!accepted) {
        return;
      }
      if (typeof msg.feed_state === "string") {
        feedStateRef.current = msg.feed_state;
        lastKnownFeedStateByClient.set(wsClient, msg.feed_state);
      }
    });
    return () => {
      removeFeedStatusListener();
      feedStateRef.current = null;
      useAgentStore.getState().setLiveFeedState(null);
    };
  }, [wsClient]);

  useEffect(() => {
    if (!resolvedContractIdForScope || typeof wsClient.onConnectionState !== "function") {
      return;
    }
    return wsClient.onConnectionState((state) => {
      useAgentStore.getState().setWsConnectionState(state);
      if (state === "connected") {
        const isReconnect = wasWsConnectedRef.current;
        wasWsConnectedRef.current = true;
        if (isReconnect && canSubscribeWsRef.current) {
          countdownControllerRef.current.bumpGeneration();
          pendingWsClockRef.current = null;
          setHasClockTick(false);
          setWsClockEpoch((n) => n + 1);
          reopenRetryCancelRef.current?.();
          reopenRetryCancelRef.current = null;
          activeReopenKeyRef.current = null;
          reopenRetryAttemptRef.current = 0;
          syncCountdownPrimitive();
        }
        void useDrawingStore.getState().loadScope({
          symbol: pane.root_symbol,
          contractId: resolvedContractIdForScope,
          paneId: pane.pane_id,
        });
      } else if (state === "disconnected") {
        wasWsConnectedRef.current = true;
      }
    });
  }, [pane.pane_id, pane.root_symbol, resolvedContractIdForScope, syncCountdownPrimitive, wsClient]);

  useEffect(() => {
    if (syncController === undefined) {
      return;
    }
    const handle: ChartPaneSyncHandle = {
      paneId: pane.pane_id,
      applyCrosshairTime: (time, syncedPrice, sourceSymbol) => {
        if (lockedVerticalTimeRef.current !== null) {
          return;
        }
        const chart = chartRef.current;
        if (chart === null) {
          return;
        }
        if (time === null) {
          try {
            chart.clearCrosshairPosition();
          } catch {
            // Ignore chart disposal or uninitialized scale errors
          }
          return;
        }
        const series = candleSeriesRef.current;
        if (series === null || barsRef.current.length === 0) {
          return;
        }
        const canUseSyncedPrice =
          syncedPrice !== undefined &&
          syncedPrice !== null &&
          Number.isFinite(syncedPrice) &&
          (sourceSymbol === undefined || sourceSymbol === symbolRef.current);
        const price = canUseSyncedPrice
          ? syncedPrice
          : resolveNearestClosePrice(
              barsRef.current,
              barCloseByTimeRef.current,
              Number(time),
              latestBarRef.current?.close,
            );
        if (price === undefined) {
          return;
        }
        try {
          chart.setCrosshairPosition(price, time, series);
        } catch {
          // Ignore when synced timestamp is outside current chart bounds
        }
      },
      applyLockedVerticalTime: (time) => {
        lockedVerticalTimeRef.current = time;
        setLockedVerticalTime(time);
        if (time !== null) {
          try {
            chartRef.current?.clearCrosshairPosition();
          } catch {
            // Ignore chart disposal errors
          }
        }
      },
      applyVisibleTimeRange: (range) => {
        const chart = chartRef.current;
        if (chart === null) {
          return;
        }
        pendingRestoreRef.current = null;
        const intentRev = ++viewportIntentRevRef.current;
        if (barsRef.current.length === 0 || hasUsableBarsForTargetRef.current === "") {
          pendingInboundSyncRef.current = {
            kind: "range",
            range,
            intentRev,
            scopeIdentity: currentScopeIdentityRef.current,
          };
          return;
        }
        pendingInboundSyncRef.current = null;
        runProgrammaticVisibleRange(
          () => {
            chart.timeScale().setVisibleRange(range);
          },
          { kind: "inbound_range", range },
          { suppressPeer: true, broadcastOnSettle: false },
        );
      },
      centerOnTime: (time) => {
        const chart = chartRef.current;
        if (chart === null) {
          return;
        }
        pendingRestoreRef.current = null;
        const intentRev = ++viewportIntentRevRef.current;
        if (barsRef.current.length === 0 || hasUsableBarsForTargetRef.current === "") {
          pendingInboundSyncRef.current = {
            kind: "center",
            time,
            intentRev,
            scopeIdentity: currentScopeIdentityRef.current,
          };
          return;
        }
        pendingInboundSyncRef.current = null;
        const halfSpan = computeCurrentOrFallbackHalfSpan(chart, barsRef.current);
        const center = Number(time);
        runProgrammaticVisibleRange(
          () => {
            chart.timeScale().setVisibleRange({
              from: (center - halfSpan) as UTCTimestamp,
              to: (center + halfSpan) as UTCTimestamp,
            });
          },
          { kind: "inbound_center", time },
          { suppressPeer: true, broadcastOnSettle: false },
        );
      },
    };
    return syncController.registerPane(handle);
  }, [pane.pane_id, runProgrammaticVisibleRange, syncController]);

  const historyLookbackDaysRef = useRef<number | null>(historyLookbackDays);
  historyLookbackDaysRef.current = historyLookbackDays;

  useEffect(() => {
    if (
      prevHistoryLookbackDaysRef.current !== undefined &&
      prevHistoryLookbackDaysRef.current !== historyLookbackDays
    ) {
      const hadTransient = transientExpandedLookbackRef.current !== null;
      transientExpandedLookbackRef.current = null;
      if (hadTransient) {
        setResyncNonce((n) => n + 1);
      }
    }
    prevHistoryLookbackDaysRef.current = historyLookbackDays;
  }, [historyLookbackDays]);

  useEffect(() => {
    const resolvedContractId = contractId?.trim() ?? "";
    const target: PaneFetchTarget = {
      pane_id: pane.pane_id,
      contract_id: resolvedContractId,
      timeframe: pane.timeframe,
      live_mode: pane.live_mode,
      playback_mode: pane.playback_mode,
    };
    const nextTargetKey = buildPaneTargetKey(target);
    const nextScopeIdentity = buildScopeIdentity(
      pane.pane_id,
      pane.root_symbol,
      resolvedContractId,
      pane.live_mode,
      pane.playback_mode,
    );
    const isNewTarget = nextTargetKey !== lastTargetKeyRef.current;
    const activeHistoryLookbackDays = historyLookbackDaysRef.current;

    if (
      prevHistoryLookbackDaysRef.current !== undefined &&
      prevHistoryLookbackDaysRef.current !== activeHistoryLookbackDays
    ) {
      transientExpandedLookbackRef.current = null;
      prevHistoryLookbackDaysRef.current = activeHistoryLookbackDays;
    }

    if (isNewTarget) {
      lastTargetKeyRef.current = nextTargetKey;
      const prevTargetScopeIdentity = lastTargetScopeIdentityRef.current;
      lastTargetScopeIdentityRef.current = nextScopeIdentity;
      if (
        pendingRestoreRef.current !== null &&
        Date.now() - pendingRestoreRef.current.createdAtMs > PENDING_RESTORE_TTL_MS
      ) {
        pendingRestoreRef.current = null;
      }

      const prevRendered = lastRenderedScopeRef.current;
      const canCaptureRestore =
        Boolean(resolvedContractId) &&
        prevRendered !== null &&
        prevRendered.scopeIdentity === nextScopeIdentity &&
        prevRendered.timeframe !== pane.timeframe &&
        prevRendered.hasUsableBars &&
        !prevRendered.wasReplayActive &&
        !wasReplayActiveRef.current &&
        barsRef.current.length > 0;

      if (canCaptureRestore) {
        const captured = captureTimeframeViewportSnapshot(
          chartRef.current,
          barsRef.current,
          prevRendered.scopeIdentity,
          prevRendered.timeframe,
          lockedVerticalTimeRef.current,
        );
        if (captured !== null) {
          const intentRev = ++viewportIntentRevRef.current;
          pendingRestoreRef.current = {
            ...captured,
            intentRev,
            createdAtMs: Date.now(),
          };
        } else {
          pendingRestoreRef.current = null;
        }
      } else if (
        Boolean(resolvedContractId) &&
        barsRef.current.length === 0 &&
        pendingRestoreRef.current !== null &&
        pendingRestoreRef.current.scopeIdentity === nextScopeIdentity
      ) {
        // Rapid A -> B -> C or A -> B -> A while axis is empty: retain existing pendingRestoreRef
      } else {
        pendingRestoreRef.current = null;
      }

      const scopeChanged =
        !resolvedContractId ||
        (prevTargetScopeIdentity !== "" && prevTargetScopeIdentity !== nextScopeIdentity) ||
        (prevRendered !== null && prevRendered.scopeIdentity !== nextScopeIdentity);
      if (scopeChanged) {
        pendingInboundSyncRef.current = null;
        lastRenderedScopeRef.current = null;
      }

      transientExpandedLookbackRef.current = null;
      if (
        Boolean(resolvedContractId) &&
        activeHistoryLookbackDays === null &&
        pendingRestoreRef.current !== null &&
        pendingRestoreRef.current.scopeIdentity === nextScopeIdentity
      ) {
        const tfSwitchLookback = resolveLookbackDaysForTfSwitch(
          pane.timeframe,
          activeHistoryLookbackDays,
          effectiveLookbackDays,
          pendingRestoreRef.current,
          Math.floor(Date.now() / 1000),
        );
        if (
          tfSwitchLookback !== undefined &&
          tfSwitchLookback !== effectiveLookbackDays
        ) {
          transientExpandedLookbackRef.current = {
            targetKey: nextTargetKey,
            days: tfSwitchLookback,
          };
        }
      }

      hasLoadedTargetKeyRef.current = "";
      hasUsableBarsForTargetRef.current = "";
      setCoverageNote(null);
      snapshotRetryCountRef.current = 0;
      retryCancelRef.current?.();
      retryCancelRef.current = null;
      reopenRetryCancelRef.current?.();
      reopenRetryCancelRef.current = null;
      activeReopenKeyRef.current = null;
      reopenRetryAttemptRef.current = 0;
      countdownControllerRef.current.bumpGeneration();
      pendingWsClockRef.current = null;
      setHasClockTick(false);
      clearSeriesProgrammatically([], []);
      fullBarsRef.current = [];
      latestFullBarRef.current = null;
      lastFullBarTimeRef.current = null;
      barsRef.current = [];
      barCloseByTimeRef.current.clear();
      latestBarRef.current = null;
      lastBarTimeRef.current = null;
      lastHoveredTimeRef.current = null;
      setShowScrollToRecent(false);
      setFutureCrosshairBadge(null);
      syncVerticalCursorPrimitive();
      syncCountdownPrimitive();
      useReplayStore
        .getState()
        .registerPaneBars(pane.pane_id, [], currentReplayTargetRef.current);
      useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, null);
      setBarsQuality(null);
      renderLegendForBar(null, null);
    }

    if (!resolvedContractId) {
      hasLoadedTargetKeyRef.current = "";
      hasUsableBarsForTargetRef.current = "";
      lastRenderedScopeRef.current = null;
      pendingRestoreRef.current = null;
      pendingInboundSyncRef.current = null;
      transientExpandedLookbackRef.current = null;
      setCoverageNote(null);
      snapshotRetryCountRef.current = 0;
      retryCancelRef.current?.();
      retryCancelRef.current = null;
      reopenRetryCancelRef.current?.();
      reopenRetryCancelRef.current = null;
      activeReopenKeyRef.current = null;
      reopenRetryAttemptRef.current = 0;
      countdownControllerRef.current.bumpGeneration();
      pendingWsClockRef.current = null;
      setHasClockTick(false);
      coordinator.abortPane(pane.pane_id);
      activeGenerationRef.current += 1;
      pendingWsBarsRef.current = [];
      bufferOverflowRef.current = false;
      fullBarsRef.current = [];
      latestFullBarRef.current = null;
      lastFullBarTimeRef.current = null;
      barsRef.current = [];
      barCloseByTimeRef.current.clear();
      lastHoveredTimeRef.current = null;
      setShowScrollToRecent(false);
      setFutureCrosshairBadge(null);
      syncVerticalCursorPrimitive();
      syncCountdownPrimitive();
      useReplayStore
        .getState()
        .registerPaneBars(pane.pane_id, [], currentReplayTargetRef.current);
      useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, null);
      setBarsQuality(null);
      renderLegendForBar(null, null);
      setLoadStatus("no-contract");
      return;
    }

    retryCancelRef.current?.();
    retryCancelRef.current = null;
    const capturedClockGen = countdownControllerRef.current.getGeneration();
    const ticket = coordinator.beginFetch(target);
    activeGenerationRef.current = ticket.generation;
    pendingWsBarsRef.current = [];
    pendingWsClockRef.current = null;
    bufferOverflowRef.current = false;
    setLoadStatus("loading");

    const requestLookbackDays =
      activeHistoryLookbackDays === null &&
      transientExpandedLookbackRef.current !== null &&
      transientExpandedLookbackRef.current.targetKey === nextTargetKey
        ? transientExpandedLookbackRef.current.days
        : effectiveLookbackDays;

    void fetchBars(
      {
        contract_id: resolvedContractId,
        timeframe: pane.timeframe,
        live: pane.live_mode,
        ...(requestLookbackDays !== undefined ? { days: requestLookbackDays } : {}),
        include_partial: true,
        root_symbol: pane.root_symbol,
      },
      ticket.signal,
    )
      .then((response) => {
        if (!coordinator.isResponseCurrent(ticket, currentTargetRef.current)) {
          return;
        }
        const mergedBars = reconcileSnapshotWithBufferedBars(
          response.bars,
          pendingWsBarsRef.current,
        );
        const liveReplay = useReplayStore.getState();
        const liveReplayMatchesPane =
          liveReplay.session !== null &&
          liveReplay.target !== null &&
          liveReplay.target.paneId === pane.pane_id &&
          liveReplay.target.contractId.trim().toUpperCase() === resolvedContractId.toUpperCase() &&
          liveReplay.target.rootSymbol === pane.root_symbol &&
          liveReplay.target.timeframe === pane.timeframe &&
          liveReplay.target.liveMode === pane.live_mode;
        const liveCursorTime = liveReplayMatchesPane
          ? (liveReplay.session!.bars[liveReplay.session!.cursorIndex]?.time ?? null)
          : null;
        const visibleBars =
          liveReplayMatchesPane && liveCursorTime !== null
            ? filterBarsByReplayCursor(liveReplay.session!.bars, liveCursorTime)
            : mergedBars;

        if (
          pendingRestoreRef.current !== null &&
          Date.now() - pendingRestoreRef.current.createdAtMs > PENDING_RESTORE_TTL_MS
        ) {
          pendingRestoreRef.current = null;
        }

        const isInitialLoadForTarget = hasLoadedTargetKeyRef.current !== nextTargetKey;
        const needsInitialViewportApply =
          isInitialLoadForTarget || hasUsableBarsForTargetRef.current !== nextTargetKey;
        const activeInboundSync = pendingInboundSyncRef.current;
        const hasValidPendingInbound =
          activeInboundSync !== null &&
          activeInboundSync.scopeIdentity === nextScopeIdentity &&
          activeInboundSync.intentRev === viewportIntentRevRef.current;
        const pendingActiveOp = activeProgrammaticOpRef.current;
        // Preserve active programmatic intents (including explicit reset_view) except passive initial_fit
        // and clear_series so immediate pre-rAF user zoom snapshots on resync still inspect live viewport bounds.
        const shouldPreserveActiveOp =
          liveCursorTime === null &&
          visibleBars.length > 0 &&
          !needsInitialViewportApply &&
          !hasValidPendingInbound &&
          pendingActiveOp !== null &&
          pendingActiveOp.intent.kind !== "initial_fit" &&
          pendingActiveOp.intent.kind !== "clear_series" &&
          (pendingActiveOp.intent.kind !== "user_focus" || pendingActiveOp.broadcastOnSettle);
        const prevBarsForSnapshot = barsRef.current;
        const viewportSnapshot =
          !needsInitialViewportApply &&
          !hasValidPendingInbound &&
          !shouldPreserveActiveOp &&
          liveCursorTime === null &&
          visibleBars.length > 0
            ? snapshotViewportRange(chartRef.current, prevBarsForSnapshot)
            : null;
        const candles = buildCandleSeriesData(visibleBars, chartSettingsRef.current);
        const volumes = visibleBars.map(toVolumeDatum);

        let nextCoverageNote: string | null | undefined;
        let consumePendingRestore = false;
        let consumePendingInbound = false;
        let computedReplayVisibleRange: { from: number; to: number } | null | undefined;

        if (visibleBars.length === 0) {
          const preserveActiveOp =
            pendingActiveOp !== null &&
            pendingActiveOp.intent.kind !== "initial_fit" &&
            pendingActiveOp.intent.kind !== "clear_series";
          clearSeriesProgrammatically(candles, volumes, true, preserveActiveOp);
          if (pendingRestoreRef.current !== null) {
            nextCoverageNote = formatTimeframeCoverageNote(
              "history_unavailable",
              pane.timeframe,
              historyLookbackDaysRef.current,
              visibleBars,
              pendingRestoreRef.current.visibleTimeRange.from,
            );
          }
          computedReplayVisibleRange = null;
        } else if (liveCursorTime !== null) {
          candleSeriesRef.current?.setData(candles);
          volumeSeriesRef.current?.setData(volumes);
          const rawReplayRange =
            typeof chartRef.current?.timeScale().getVisibleRange === "function"
              ? chartRef.current.timeScale().getVisibleRange()
              : null;
          if (
            rawReplayRange !== null &&
            typeof rawReplayRange.from === "number" &&
            typeof rawReplayRange.to === "number"
          ) {
            const clampedTo = Math.min(rawReplayRange.to, liveCursorTime);
            const clampedFrom = Math.min(rawReplayRange.from, clampedTo);
            computedReplayVisibleRange = { from: clampedFrom, to: clampedTo };
          } else {
            computedReplayVisibleRange = {
              from: visibleBars[0]!.time,
              to: Math.min(visibleBars[visibleBars.length - 1]!.time, liveCursorTime),
            };
          }
        } else if (hasValidPendingInbound && activeInboundSync !== null) {
          const intent: ActiveViewportIntent =
            activeInboundSync.kind === "range"
              ? { kind: "inbound_range", range: activeInboundSync.range }
              : { kind: "inbound_center", time: activeInboundSync.time };
          runProgrammaticVisibleRange(
            () => {
              candleSeriesRef.current?.setData(candles);
              volumeSeriesRef.current?.setData(volumes);
              applyViewportIntentToChart(intent, visibleBars);
            },
            intent,
            { suppressPeer: true, broadcastOnSettle: false, rethrow: true },
          );
          consumePendingInbound = true;
          consumePendingRestore = true;
          nextCoverageNote = null;
        } else if (needsInitialViewportApply) {
          if (
            pendingRestoreRef.current !== null &&
            pendingRestoreRef.current.scopeIdentity === nextScopeIdentity
          ) {
            const restoreSnap = pendingRestoreRef.current;
            const tsWidth =
              typeof chartRef.current?.timeScale().width === "function"
                ? chartRef.current.timeScale().width()
                : 0;
            const plotWidth =
              Number.isFinite(tsWidth) && tsWidth > 0 ? tsWidth : paneBoundsRef.current.width;
            const plan = computeTimeframeViewportPlan({
              bars: visibleBars,
              snapshot: restoreSnap,
              targetTf: pane.timeframe,
              targetTfSec: getTimeframeSeconds(pane.timeframe),
              plotWidth,
              responseStartSec: response.start_time,
              responseEndSec: response.end_time,
              historyLookbackDays: historyLookbackDaysRef.current,
              quality: response.quality ?? null,
            });
            runProgrammaticVisibleRange(
              () => {
                candleSeriesRef.current?.setData(candles);
                volumeSeriesRef.current?.setData(volumes);
                applyTimeframeViewportPlanToChart(chartRef.current, visibleBars, plan);
              },
              { kind: "tf_plan", plan, bars: visibleBars },
              { suppressPeer: true, broadcastOnSettle: true, rethrow: true },
            );
            consumePendingInbound = activeInboundSync !== null;
            consumePendingRestore = true;
            nextCoverageNote = formatTimeframeCoverageNote(
              plan.coverageStatus,
              pane.timeframe,
              historyLookbackDaysRef.current,
              visibleBars,
              restoreSnap.visibleTimeRange.from,
            );
          } else {
            runProgrammaticVisibleRange(
              () => {
                candleSeriesRef.current?.setData(candles);
                volumeSeriesRef.current?.setData(volumes);
                chartRef.current?.timeScale().fitContent();
              },
              { kind: "initial_fit" },
              { suppressPeer: true, broadcastOnSettle: false, rethrow: true },
            );
            consumePendingInbound = activeInboundSync !== null;
            nextCoverageNote = null;
          }
        } else if (shouldPreserveActiveOp && pendingActiveOp !== null) {
          const preservedIntent: ActiveViewportIntent =
            pendingActiveOp.intent.kind === "tf_plan"
              ? { kind: "tf_plan", plan: pendingActiveOp.intent.plan, bars: visibleBars }
              : pendingActiveOp.intent;
          runProgrammaticVisibleRange(
            () => {
              candleSeriesRef.current?.setData(candles);
              volumeSeriesRef.current?.setData(volumes);
              applyViewportIntentToChart(preservedIntent, visibleBars);
            },
            preservedIntent,
            {
              suppressPeer: pendingActiveOp.suppressPeer,
              broadcastOnSettle: pendingActiveOp.broadcastOnSettle,
              rethrow: true,
            },
          );
          consumePendingInbound = activeInboundSync !== null;
        } else if (viewportSnapshot !== null) {
          const focus = captureCandleAnchoredUserFocus(chartRef.current, prevBarsForSnapshot);
          runProgrammaticVisibleRange(
            () => {
              candleSeriesRef.current?.setData(candles);
              volumeSeriesRef.current?.setData(volumes);
              applyRestoredViewportRange(chartRef.current, viewportSnapshot, visibleBars);
            },
            { kind: "user_focus", focus },
            { suppressPeer: true, broadcastOnSettle: false, rethrow: true },
          );
          consumePendingInbound = activeInboundSync !== null;
        } else {
          candleSeriesRef.current?.setData(candles);
          volumeSeriesRef.current?.setData(volumes);
          consumePendingInbound = activeInboundSync !== null;
        }

        // Commit pane refs/store state only after series setData() & viewport calls succeed.
        fullBarsRef.current = mergedBars;
        latestFullBarRef.current = mergedBars[mergedBars.length - 1] ?? null;
        lastFullBarTimeRef.current = latestFullBarRef.current?.time ?? null;
        useReplayStore
          .getState()
          .registerPaneBars(pane.pane_id, mergedBars, currentReplayTargetRef.current);
        barsRef.current = visibleBars;
        const closeMap = new Map<number, number>();
        for (const bar of visibleBars) {
          closeMap.set(bar.time, bar.close);
        }
        barCloseByTimeRef.current = closeMap;
        snapshotReadyGenRef.current = ticket.generation;
        hasLoadedTargetKeyRef.current = nextTargetKey;
        snapshotRetryCountRef.current = 0;
        retryCancelRef.current?.();
        retryCancelRef.current = null;
        pendingWsBarsRef.current = [];
        const didOverflow = bufferOverflowRef.current;
        bufferOverflowRef.current = false;
        const lastBar = visibleBars[visibleBars.length - 1] ?? null;
        latestBarRef.current = lastBar;
        lastBarTimeRef.current = lastBar?.time ?? null;
        const prevClose = visibleBars.length >= 2 ? visibleBars[visibleBars.length - 2]!.close : null;
        renderLegendForBar(lastBar, prevClose);

        if (consumePendingInbound) {
          pendingInboundSyncRef.current = null;
        }
        if (consumePendingRestore) {
          pendingRestoreRef.current = null;
        }
        if (nextCoverageNote !== undefined) {
          setCoverageNote(nextCoverageNote);
        }
        if (visibleBars.length > 0) {
          hasUsableBarsForTargetRef.current = nextTargetKey;
          lastRenderedScopeRef.current = {
            scopeIdentity: nextScopeIdentity,
            timeframe: pane.timeframe,
            hasUsableBars: true,
            wasReplayActive: liveCursorTime !== null,
          };
        }
        if (computedReplayVisibleRange !== undefined) {
          useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, computedReplayVisibleRange);
        }

        syncOverlayPrimitive();
        syncVerticalCursorPrimitive();
        syncBacktestPrimitive();
        updateScrollToRealTimeVisibility();
        setBarsQuality(response.quality ?? null);
        setLoadStatus(`${mergedBars.length} bars`);
        const bufferedWsClock = pendingWsClockRef.current;
        pendingWsClockRef.current = null;
        const applyIngestResult = (ingestRes: {
          accepted: boolean;
          shouldCancelReopenRetry: boolean;
        }) => {
          if (ingestRes.accepted) {
            setHasClockTick(true);
          }
          if (ingestRes.shouldCancelReopenRetry) {
            reopenRetryCancelRef.current?.();
            reopenRetryCancelRef.current = null;
            activeReopenKeyRef.current = null;
            reopenRetryAttemptRef.current = 0;
          }
        };
        if (response.clock !== undefined && response.clock !== null) {
          applyIngestResult(
            countdownControllerRef.current.ingestClock(response.clock, capturedClockGen),
          );
        }
        if (bufferedWsClock !== null) {
          applyIngestResult(
            countdownControllerRef.current.ingestClock(
              bufferedWsClock.clock,
              bufferedWsClock.gen,
            ),
          );
        }
        const activeReopenKey = activeReopenKeyRef.current;
        if (
          activeReopenKey !== null &&
          activeReopenKey.startsWith(`${capturedClockGen}:`) &&
          !countdownControllerRef.current.getClock()?.market_open
        ) {
          const attempt = reopenRetryAttemptRef.current;
          if (attempt < REOPEN_RETRY_BACKOFF_MS.length) {
            reopenRetryAttemptRef.current = attempt + 1;
            const delayMs = REOPEN_RETRY_BACKOFF_MS[attempt]!;
            reopenRetryCancelRef.current?.();
            reopenRetryCancelRef.current = scheduleRetry(() => {
              reopenRetryCancelRef.current = null;
              if (
                countdownControllerRef.current.getGeneration() === capturedClockGen &&
                activeReopenKeyRef.current === activeReopenKey &&
                !countdownControllerRef.current.getClock()?.market_open
              ) {
                setResyncNonce((n) => n + 1);
              }
            }, delayMs);
          } else {
            activeReopenKeyRef.current = null;
          }
        }
        syncCountdownPrimitive();
        if (didOverflow) {
          setResyncNonce((n) => n + 1);
        }
      })
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") {
          return;
        }
        if (!coordinator.isResponseCurrent(ticket, currentTargetRef.current)) {
          return;
        }
        if (err instanceof ApiError && (err.status === 401 || err.status === 403)) {
          candleSeriesRef.current?.setData([]);
          volumeSeriesRef.current?.setData([]);
          pendingWsBarsRef.current = [];
          bufferOverflowRef.current = false;
          hasLoadedTargetKeyRef.current = "";
          hasUsableBarsForTargetRef.current = "";
          lastRenderedScopeRef.current = null;
          pendingRestoreRef.current = null;
          pendingInboundSyncRef.current = null;
          transientExpandedLookbackRef.current = null;
          setCoverageNote(null);
          fullBarsRef.current = [];
          latestFullBarRef.current = null;
          lastFullBarTimeRef.current = null;
          barsRef.current = [];
          barCloseByTimeRef.current.clear();
          latestBarRef.current = null;
          lastBarTimeRef.current = null;
          setShowScrollToRecent(false);
          setFutureCrosshairBadge(null);
          syncVerticalCursorPrimitive();
          useReplayStore
            .getState()
            .registerPaneBars(pane.pane_id, [], currentReplayTargetRef.current);
          useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, null);
          renderLegendForBar(null, null);
          setBarsQuality(null);
          retryCancelRef.current?.();
          retryCancelRef.current = null;
          snapshotRetryCountRef.current = 0;
          setLoadStatus("auth error");
          onAuthErrorRef.current?.(err.status, err.message);
          return;
        }
        const message = err instanceof Error ? err.message : "Failed to load bars";
        const bufferedWsClock = pendingWsClockRef.current;
        pendingWsClockRef.current = null;
        if (hasLoadedTargetKeyRef.current === nextTargetKey) {
          const buffered = [...pendingWsBarsRef.current].sort((a, b) => a.time - b.time);
          for (const bar of buffered) {
            applyLiveBarUpdate(bar);
          }
          pendingWsBarsRef.current = [];
          bufferOverflowRef.current = false;
          snapshotReadyGenRef.current = ticket.generation;
          setLoadStatus(`resync error: ${message}`);
          if (bufferedWsClock !== null) {
            const ingestRes = countdownControllerRef.current.ingestClock(
              bufferedWsClock.clock,
              bufferedWsClock.gen,
            );
            if (ingestRes.accepted) {
              setHasClockTick(true);
            }
            if (ingestRes.shouldCancelReopenRetry) {
              reopenRetryCancelRef.current?.();
              reopenRetryCancelRef.current = null;
              activeReopenKeyRef.current = null;
              reopenRetryAttemptRef.current = 0;
              snapshotRetryCountRef.current = 0;
              syncCountdownPrimitive();
              return;
            }
            syncCountdownPrimitive();
          }
        } else {
          setLoadStatus(`error: ${message}`);
        }

        const activeReopenKey = activeReopenKeyRef.current;
        if (
          activeReopenKey !== null &&
          activeReopenKey.startsWith(`${capturedClockGen}:`) &&
          !countdownControllerRef.current.getClock()?.market_open
        ) {
          const attempt = reopenRetryAttemptRef.current;
          if (attempt < REOPEN_RETRY_BACKOFF_MS.length) {
            reopenRetryAttemptRef.current = attempt + 1;
            const delayMs = REOPEN_RETRY_BACKOFF_MS[attempt]!;
            reopenRetryCancelRef.current?.();
            reopenRetryCancelRef.current = scheduleRetry(() => {
              reopenRetryCancelRef.current = null;
              if (
                countdownControllerRef.current.getGeneration() === capturedClockGen &&
                activeReopenKeyRef.current === activeReopenKey &&
                !countdownControllerRef.current.getClock()?.market_open
              ) {
                setResyncNonce((n) => n + 1);
              }
            }, delayMs);
          } else {
            activeReopenKeyRef.current = null;
          }
          return;
        }

        const attempt = snapshotRetryCountRef.current;
        if (attempt < SNAPSHOT_RETRY_BACKOFF_MS.length) {
          snapshotRetryCountRef.current = attempt + 1;
          const delayMs = SNAPSHOT_RETRY_BACKOFF_MS[attempt]!;
          retryCancelRef.current?.();
          retryCancelRef.current = scheduleRetry(() => {
            retryCancelRef.current = null;
            setResyncNonce((n) => n + 1);
          }, delayMs);
        } else {
          pendingRestoreRef.current = null;
        }
      });

    return () => {
      retryCancelRef.current?.();
      retryCancelRef.current = null;
      coordinator.abortPane(pane.pane_id);
    };
  }, [
    applyLiveBarUpdate,
    applyViewportIntentToChart,
    clearSeriesProgrammatically,
    contractId,
    coordinator,
    effectiveLookbackDays,
    pane.live_mode,
    pane.pane_id,
    pane.playback_mode,
    pane.root_symbol,
    pane.timeframe,
    renderLegendForBar,
    resyncNonce,
    runProgrammaticVisibleRange,
    syncBacktestPrimitive,
    syncCountdownPrimitive,
    syncOverlayPrimitive,
    syncVerticalCursorPrimitive,
    updateScrollToRealTimeVisibility,
  ]);

  useEffect(() => {
    useReplayStore.getState().syncPaneTarget(currentReplayTarget);
  }, [currentReplayTarget]);

  useEffect(() => {
    const id = pane.pane_id;
    return () => {
      useReplayStore.getState().unregisterPaneBars(id);
    };
  }, [pane.pane_id]);

  useEffect(() => {
    return registerPaneCaptureProvider(pane.pane_id, () => {
      const chart = chartRef.current;
      if (chart === null || typeof chart.takeScreenshot !== "function") {
        return null;
      }
      const canvas = chart.takeScreenshot();
      if (!canvas || typeof canvas.toDataURL !== "function") {
        return null;
      }
      const imageDataUrl = canvas.toDataURL("image/png");
      const rawRange =
        typeof chart.timeScale().getVisibleRange === "function"
          ? chart.timeScale().getVisibleRange()
          : null;
      const visibleTimeRange: AgentVisibleTimeRange | null =
        rawRange !== null &&
        typeof rawRange.from === "number" &&
        typeof rawRange.to === "number"
          ? { from: rawRange.from, to: rawRange.to }
          : null;
      const isReplayRendered = wasReplayActiveRef.current;
      return {
        imageDataUrl,
        width: Math.max(1, Math.round(canvas.width || containerRef.current?.clientWidth || 1)),
        height: Math.max(1, Math.round(canvas.height || containerRef.current?.clientHeight || 1)),
        visibleTimeRange,
        renderedPlaybackMode: isReplayRendered ? "replay" : "live",
        renderedReplayCursorTime: isReplayRendered ? replayCursorTimeRef.current : null,
        maxRenderedBarTime: lastBarTimeRef.current,
        renderedScopeKey: `${symbolRef.current}|${resolvedContractIdRef.current}|${timeframeRef.current}|${paneLiveModeRef.current ? 1 : 0}`,
      };
    });
  }, [pane.pane_id]);

  const replaySessionBars = isReplayActiveOnPane && replaySession !== null ? replaySession.bars : null;

  useEffect(() => {
    const isReplayNow = replayCursorTime !== null && replaySessionBars !== null;
    if (!isReplayNow && !wasReplayActiveRef.current) {
      return;
    }
    wasReplayActiveRef.current = isReplayNow;
    const visibleBars =
      isReplayNow
        ? filterBarsByReplayCursor(replaySessionBars, replayCursorTime)
        : [...fullBarsRef.current];
    const resolvedReplayContract = resolvedContractIdRef.current;
    if (resolvedReplayContract) {
      lastRenderedScopeRef.current = {
        scopeIdentity: buildScopeIdentity(
          pane.pane_id,
          pane.root_symbol,
          resolvedReplayContract,
          pane.live_mode,
          pane.playback_mode,
        ),
        timeframe: pane.timeframe,
        hasUsableBars: visibleBars.length > 0,
        wasReplayActive: isReplayNow,
      };
    }
    candleSeriesRef.current?.setData(buildCandleSeriesData(visibleBars, chartSettingsRef.current));
    volumeSeriesRef.current?.setData(visibleBars.map(toVolumeDatum));
    barsRef.current = visibleBars;
    const closeMap = new Map<number, number>();
    for (const bar of visibleBars) {
      closeMap.set(bar.time, bar.close);
    }
    barCloseByTimeRef.current = closeMap;
    const lastBar = visibleBars[visibleBars.length - 1] ?? null;
    latestBarRef.current = lastBar;
    lastBarTimeRef.current = lastBar?.time ?? null;
    const prevClose = visibleBars.length >= 2 ? visibleBars[visibleBars.length - 2]!.close : null;
    renderLegendForBar(lastBar, prevClose);
    const currentScaleRange =
      chartRef.current !== null &&
      typeof chartRef.current.timeScale().getVisibleRange === "function"
        ? chartRef.current.timeScale().getVisibleRange()
        : null;
    if (isReplayNow && replayCursorTime !== null) {
      if (
        currentScaleRange !== null &&
        typeof currentScaleRange.from === "number" &&
        typeof currentScaleRange.to === "number"
      ) {
        const clampedTo = Math.min(currentScaleRange.to, replayCursorTime);
        const clampedFrom = Math.min(currentScaleRange.from, clampedTo);
        useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, {
          from: clampedFrom,
          to: clampedTo,
        });
      } else if (visibleBars.length > 0) {
        useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, {
          from: visibleBars[0]!.time,
          to: Math.min(visibleBars[visibleBars.length - 1]!.time, replayCursorTime),
        });
      } else {
        useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, null);
      }
    } else if (
      currentScaleRange !== null &&
      typeof currentScaleRange.from === "number" &&
      typeof currentScaleRange.to === "number"
    ) {
      useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, {
        from: currentScaleRange.from,
        to: currentScaleRange.to,
      });
    } else {
      useAgentStore.getState().reportPaneVisibleTimeRange(pane.pane_id, null);
    }
    syncOverlayPrimitive();
    syncVerticalCursorPrimitive();
    syncCountdownPrimitive();
    updateScrollToRealTimeVisibility();
  }, [
    pane.live_mode,
    pane.pane_id,
    pane.playback_mode,
    pane.root_symbol,
    pane.timeframe,
    renderLegendForBar,
    replayCursorTime,
    replaySessionBars,
    syncCountdownPrimitive,
    syncOverlayPrimitive,
    syncVerticalCursorPrimitive,
    updateScrollToRealTimeVisibility,
  ]);

  useEffect(() => {
    const btPrimitive = backtestPrimitiveRef.current;
    const filteredZones =
      matchingBacktestResult !== null
        ? replayCursorTime !== null
          ? filterZonesByReplayCursor(matchingBacktestResult.zones, replayCursorTime)
          : matchingBacktestResult.zones
        : [];
    const filteredLines =
      matchingBacktestResult !== null
        ? replayCursorTime !== null
          ? filterTradeLinesByReplayCursor(matchingBacktestResult.trade_lines, replayCursorTime)
          : matchingBacktestResult.trade_lines
        : [];

    const filteredActiveAgentOutputs = replayFilteredAgentIndicators.map((ind) => ({
      indicator: ind,
      outputs: ind.outputs,
    }));
    const previewOutputsRaw =
      matchingAgentPreview !== null
        ? {
            lines: matchingAgentPreview.lines,
            markers: matchingAgentPreview.markers,
            boxes: matchingAgentPreview.boxes,
          }
        : null;
    const filteredPreviewOutputs =
      matchingAgentPreview !== null && previewOutputsRaw !== null
        ? filterAgentOutputsByReplayCursor(previewOutputsRaw, replayCursorTime, {
            tier: matchingAgentPreview.tier,
            computedReplayCursorTime: matchingAgentPreview.replay_cursor_time,
            evaluatedMaxTime: getAgentOutputsMaxTime(previewOutputsRaw),
          })
        : null;

    const agentBoxes: AgentOverlayBox[] = [];
    if (agentShowBoxes) {
      for (const { indicator, outputs } of filteredActiveAgentOutputs) {
        for (const box of outputs.boxes) {
          const isBt7hBox = box.kind === "bt7h_high" || box.kind === "bt7h_low";
          if (isBt7hBox && box.invalidated && !showClosedBt7h) {
            continue;
          }
          agentBoxes.push({
            ...box,
            isPreview: false,
            label:
              box.label ??
              (isBt7hBox
                ? box.kind === "bt7h_high"
                  ? "BT7H_H"
                  : "BT7H_L"
                : indicator.name),
          });
        }
      }
      if (filteredPreviewOutputs !== null) {
        for (const box of filteredPreviewOutputs.boxes) {
          const isBt7hBox = box.kind === "bt7h_high" || box.kind === "bt7h_low";
          if (isBt7hBox && box.invalidated && !showClosedBt7h) {
            continue;
          }
          agentBoxes.push({
            ...box,
            isPreview: true,
            label:
              box.label ??
              (isBt7hBox
                ? box.kind === "bt7h_high"
                  ? "BT7H_H"
                  : "BT7H_L"
                : box.kind.toUpperCase()),
          });
        }
      }
    }

    lastBacktestOverlayStaticRef.current = {
      zones: filteredZones,
      tradeLines: filteredLines,
      showZones,
      showTradeLines,
      agentBoxes,
      showAgentBoxes: agentShowBoxes,
      replayPosition: replayOpenPosition,
    };
    btPrimitive?.setData({
      ...lastBacktestOverlayStaticRef.current,
      bars: barsRef.current,
      timeframeSec: getTimeframeSeconds(pane.timeframe),
      tickSize: INSTRUMENT_SPECS[pane.root_symbol].tickSize,
    });

    const markersPlugin = markersPluginRef.current;
    if (markersPlugin !== null) {
      const mergedMarkers: SeriesMarker<Time>[] = [];
      if (matchingBacktestResult !== null && showMarkers) {
        const filteredMarkers =
          replayCursorTime !== null
            ? filterMarkersByReplayCursor(matchingBacktestResult.markers, replayCursorTime)
            : matchingBacktestResult.markers;
        for (const m of filteredMarkers) {
          mergedMarkers.push({
            time: m.time as UTCTimestamp,
            position: m.position,
            color: m.color,
            shape: m.shape,
            text: m.text,
          });
        }
      }
      if (agentShowMarkers) {
        for (const { outputs } of filteredActiveAgentOutputs) {
          for (const m of outputs.markers) {
            mergedMarkers.push({
              time: m.time as UTCTimestamp,
              position: m.position,
              color: m.color,
              shape: m.shape,
              text: m.text,
            });
          }
        }
        if (filteredPreviewOutputs !== null) {
          for (const m of filteredPreviewOutputs.markers) {
            mergedMarkers.push({
              time: m.time as UTCTimestamp,
              position: m.position,
              color: m.color,
              shape: m.shape,
              text: `[Preview] ${m.text}`,
            });
          }
        }
      }
      if (!hideBarMarks && mergedMarkers.length > 0) {
        mergedMarkers.sort((a, b) => Number(a.time) - Number(b.time));
        markersPlugin.setMarkers(mergedMarkers);
      } else {
        markersPlugin.setMarkers([]);
      }
    }

    const chart = chartRef.current;
    const seriesMap = indicatorSeriesMapRef.current;
    const agentSeriesMap = agentIndicatorSeriesMapRef.current;
    const hasLineSeries = (LineSeries as unknown) !== undefined;
    if (chart === null || !hasLineSeries) {
      return;
    }

    const filteredIndicators =
      matchingBacktestResult !== null && showIndicators
        ? (() => {
            const rawIndicators = matchingBacktestResult.indicators.filter((ind) => ind.overlay);
            return replayCursorTime !== null
              ? filterIndicatorsByReplayCursor(rawIndicators, replayCursorTime)
              : rawIndicators;
          })()
        : [];

    const desiredAgentLines: Array<{
      key: string;
      color: string;
      pane: string;
      isPreview: boolean;
      points: readonly AgentIndicatorLinePoint[];
    }> = [];
    if (agentShowLines) {
      for (const { indicator, outputs } of filteredActiveAgentOutputs) {
        for (const line of outputs.lines) {
          desiredAgentLines.push({
            key: `active:${indicator.indicator_id}:${line.id}:${line.pane}`,
            color: line.color,
            pane: line.pane,
            isPreview: false,
            points: line.points,
          });
        }
      }
      if (filteredPreviewOutputs !== null) {
        for (const line of filteredPreviewOutputs.lines) {
          desiredAgentLines.push({
            key: `preview:${line.id}:${line.pane}`,
            color: line.color,
            pane: line.pane,
            isPreview: true,
            points: line.points,
          });
        }
      }
    }

    const willMutateOverlaySeries =
      filteredIndicators.length > 0 ||
      seriesMap.size > 0 ||
      desiredAgentLines.length > 0 ||
      agentSeriesMap.size > 0;
    if (!willMutateOverlaySeries) {
      return;
    }

    const mutateOverlaySeries = () => {
      if (matchingBacktestResult === null || !showIndicators) {
        for (const series of seriesMap.values()) {
          if (typeof chart.removeSeries === "function") {
            chart.removeSeries(series);
          }
        }
        seriesMap.clear();
      } else {
        const nextIds = new Set(filteredIndicators.map((ind) => ind.id));
        for (const [id, series] of Array.from(seriesMap.entries())) {
          if (!nextIds.has(id)) {
            if (typeof chart.removeSeries === "function") {
              chart.removeSeries(series);
            }
            seriesMap.delete(id);
          }
        }
        for (const ind of filteredIndicators) {
          let lineSeries = seriesMap.get(ind.id);
          if (lineSeries === undefined) {
            lineSeries = chart.addSeries(LineSeries, {
              color: ind.color,
              lineWidth: 2,
              title: ind.name,
              priceLineVisible: false,
              lastValueVisible: false,
            });
            seriesMap.set(ind.id, lineSeries);
          }
          lineSeries.setData(
            ind.points.map((pt) => ({
              time: pt.time as UTCTimestamp,
              value: pt.value,
            })),
          );
        }
      }

      if (!agentShowLines) {
        for (const series of agentSeriesMap.values()) {
          if (typeof chart.removeSeries === "function") {
            chart.removeSeries(series);
          }
        }
        agentSeriesMap.clear();
        return;
      }

      const nextAgentKeys = new Set(desiredAgentLines.map((item) => item.key));
      for (const [key, series] of Array.from(agentSeriesMap.entries())) {
        if (!nextAgentKeys.has(key)) {
          if (typeof chart.removeSeries === "function") {
            chart.removeSeries(series);
          }
          agentSeriesMap.delete(key);
        }
      }

      for (const item of desiredAgentLines) {
        const isOscillator = item.pane === "oscillator";
        const lastPt = item.points[item.points.length - 1];
        const hasFiniteLastPoint =
          lastPt !== undefined && typeof lastPt.value === "number" && Number.isFinite(lastPt.value);
        const activeSeriesColor =
          hasFiniteLastPoint && typeof lastPt.color === "string" && lastPt.color.trim().length > 0
            ? lastPt.color.trim()
            : item.color;
        const showLastValue = !item.isPreview && !isOscillator && hasFiniteLastPoint;
        let lineSeries = agentSeriesMap.get(item.key);
        if (lineSeries === undefined) {
          lineSeries = chart.addSeries(LineSeries, {
            color: activeSeriesColor,
            lineWidth: item.isPreview ? 1 : 2,
            ...(item.isPreview ? { lineStyle: 2 } : {}),
            title: "",
            priceLineVisible: false,
            lastValueVisible: showLastValue,
            ...(isOscillator ? { priceScaleId: "agent-oscillator" } : {}),
          });
          if (isOscillator && typeof lineSeries.priceScale === "function") {
            lineSeries.priceScale().applyOptions({
              scaleMargins: { top: 0.72, bottom: 0.04 },
            });
          }
          agentSeriesMap.set(item.key, lineSeries);
        } else if (typeof lineSeries.applyOptions === "function") {
          lineSeries.applyOptions({
            color: activeSeriesColor,
            title: "",
            lastValueVisible: showLastValue,
          });
        }
        const seriesData: Array<LineData<Time> | WhitespaceData<Time>> = item.points.map((pt) => {
          if (
            pt.value === null ||
            pt.value === undefined ||
            typeof pt.value !== "number" ||
            !Number.isFinite(pt.value)
          ) {
            return { time: pt.time as UTCTimestamp };
          }
          const trimmedColor = typeof pt.color === "string" ? pt.color.trim() : "";
          return trimmedColor
            ? { time: pt.time as UTCTimestamp, value: pt.value, color: trimmedColor }
            : { time: pt.time as UTCTimestamp, value: pt.value };
        });
        lineSeries.setData(seriesData);
      }
    };

    const activeOp = activeProgrammaticOpRef.current;
    if (activeOp !== null) {
      runProgrammaticVisibleRange(
        () => {
          mutateOverlaySeries();
          applyViewportIntentToChart(activeOp.intent);
        },
        activeOp.intent,
        { suppressPeer: activeOp.suppressPeer, broadcastOnSettle: activeOp.broadcastOnSettle },
      );
    } else if (barsRef.current.length > 0 && hasUsableBarsForTargetRef.current !== "") {
      const focus = captureCandleAnchoredUserFocus(chart, barsRef.current);
      if (focus.kind !== "empty") {
        runProgrammaticVisibleRange(
          () => {
            mutateOverlaySeries();
            applyUserFocusToChart(chart, barsRef.current, focus);
          },
          { kind: "user_focus", focus },
          { suppressPeer: true, broadcastOnSettle: false },
        );
      } else {
        mutateOverlaySeries();
      }
    } else {
      mutateOverlaySeries();
    }
  }, [
    agentShowBoxes,
    agentShowLines,
    agentShowMarkers,
    applyViewportIntentToChart,
    hideBarMarks,
    loadStatus,
    matchingAgentPreview,
    matchingBacktestResult,
    pane.root_symbol,
    pane.timeframe,
    replayCursorTime,
    replayFilteredAgentIndicators,
    replayOpenPosition,
    runProgrammaticVisibleRange,
    showClosedBt7h,
    showIndicators,
    showMarkers,
    showTradeLines,
    showZones,
  ]);

  const isModeMismatch = activeFeedLive !== null && pane.live_mode !== activeFeedLive;
  const isLiveTimeframe = isLiveWsTimeframe(pane.timeframe);
  const canSubscribeWs =
    activeFeedLive !== null && pane.live_mode === activeFeedLive && isLiveTimeframe;
  canSubscribeWsRef.current = canSubscribeWs;

  useEffect(() => {
    const resolvedContractId = contractId?.trim() ?? "";
    if (!resolvedContractId) {
      return;
    }
    return wsClient.onResyncRequired((msg) => {
      if (
        msg.contract_id === null ||
        msg.contract_id.toUpperCase() === resolvedContractId.toUpperCase()
      ) {
        setResyncNonce((n) => n + 1);
      }
    });
  }, [contractId, wsClient]);

  useEffect(() => {
    const resolvedContractId = contractId?.trim() ?? "";
    if (!resolvedContractId || !canSubscribeWs) {
      return;
    }

    const unregisterOrdinary = registerOrdinaryChartSub(
      wsClient,
      pane.pane_id,
      resolvedContractId,
      pane.timeframe,
    );
    const wireAckObserver = acquireClientMtfAckTracker(wsClient);
    const unsubscribeWs = wsClient.subscribe(resolvedContractId, pane.timeframe);
    const removeSubscribedListener = wsClient.onSubscribed((msg) => {
      if (
        msg.contract_id.trim().toUpperCase() === resolvedContractId.toUpperCase() &&
        msg.timeframe === pane.timeframe
      ) {
        setResyncNonce((n) => n + 1);
      }
    });

    return () => {
      removeSubscribedListener();
      unsubscribeWs();
      wireAckObserver.release();
      unregisterOrdinary();
    };
  }, [canSubscribeWs, contractId, pane.pane_id, pane.timeframe, wsClient]);

  const trendMagicTableVisible = useChartSettingsStore((s) => s.trendMagicTableVisible);
  const trendMagicTablePosition = useChartSettingsStore((s) => s.trendMagicTablePosition);
  const selectedMtfIndicator = useMemo(
    () => selectActiveTrendMagicTableIndicator(replayFilteredAgentIndicators),
    [replayFilteredAgentIndicators],
  );
  const hasEligibleTrendMagicOnPane = selectedMtfIndicator !== null;
  const activeTrendMagicTable = useMemo(() => {
    if (selectedMtfIndicator === null) {
      return null;
    }
    const tables = selectedMtfIndicator.outputs.tables ?? [];
    return (
      tables.find(
        (tbl) =>
          tbl.kind === "trend_magic_mtf" &&
          tbl.indicator_id === selectedMtfIndicator.indicator_id,
      ) ?? null
    );
  }, [selectedMtfIndicator]);
  const effectiveTrendMagicTablePosition =
    trendMagicTablePosition ??
    activeTrendMagicTable?.position ??
    selectedMtfIndicator?.mtf_table_spec?.default_position ??
    "top_right";
  const mtfSpecTimeframesKey = useMemo(
    () =>
      (selectedMtfIndicator?.mtf_table_spec?.timeframes ?? [])
        .map((tf) => tf.trim().toLowerCase())
        .join(","),
    [selectedMtfIndicator],
  );
  const [ordinarySubVersion, setOrdinarySubVersion] = useState(0);
  const refusedOffPaneStreamsRef = useRef<Set<string>>(new Set());

  useEffect(() => {
    refusedOffPaneStreamsRef.current.clear();
  }, [
    contractId,
    mtfSpecTimeframesKey,
    pane.live_mode,
    pane.playback_mode,
    replayCursorTime,
    trendMagicTableVisible,
  ]);

  useEffect(() => {
    const unsubTracker = subscribeOrdinaryChartSubCount(wsClient, () => {
      setOrdinarySubVersion((v) => v + 1);
    });
    const unsubLayout = useLayoutStore.subscribe(() => {
      setOrdinarySubVersion((v) => v + 1);
    });
    return () => {
      unsubLayout();
      unsubTracker();
    };
  }, [wsClient]);

  useEffect(() => {
    return () => {
      useAgentStore.getState().clearPaneIndicatorsRefreshTimer(pane.pane_id);
    };
  }, [pane.pane_id]);

  const canSubscribeMtfOffPane =
    Boolean(resolvedContractIdForScope) &&
    activeFeedLive !== null &&
    pane.live_mode === activeFeedLive &&
    hasEligibleTrendMagicOnPane &&
    trendMagicTableVisible &&
    replayCursorTime === null &&
    pane.playback_mode === "live";

  useEffect(() => {
    if (!canSubscribeMtfOffPane) {
      useAgentStore.getState().clearPaneIndicatorsRefreshTimer(pane.pane_id);
      return;
    }
    const resolvedContractId = resolvedContractIdForScope;
    const rawTimeframes = mtfSpecTimeframesKey ? mtfSpecTimeframesKey.split(",") : [];
    const paneOwnStreamTf = canSubscribeWs ? pane.timeframe.trim().toLowerCase() : null;
    const activeChartSubCount = countActiveChartPaneSubscriptions(wsClient, activeFeedLive);
    const offPaneBudget = Math.max(
      0,
      MAX_WS_SUBSCRIPTIONS_PER_CLIENT - activeChartSubCount - OFF_PANE_MTF_RESERVE,
    );
    const scopePrefix = `${resolvedContractId}|${pane.live_mode ? 1 : 0}|`;

    const uniqueStreamTfs: string[] = [];
    const seenTfs = new Set<string>();
    for (const rawTf of rawTimeframes) {
      if (!rawTf) {
        continue;
      }
      const streamTf = resolveLiveStreamTimeframe(rawTf);
      if (streamTf === paneOwnStreamTf || seenTfs.has(streamTf)) {
        continue;
      }
      if (refusedOffPaneStreamsRef.current.has(`${scopePrefix}${streamTf}`)) {
        continue;
      }
      seenTfs.add(streamTf);
      uniqueStreamTfs.push(streamTf);
    }

    const desiredOffPaneTfs = uniqueStreamTfs.slice(0, offPaneBudget);
    if (desiredOffPaneTfs.length === 0) {
      return;
    }

    const activeSubs = new Map<string, () => void>();
    const unregisterHandlers: Array<() => void> = [];
    const ackTracker = acquireClientMtfAckTracker(wsClient);
    let disposed = false;

    for (const streamTf of desiredOffPaneTfs) {
      const onRefused = () => {
        if (disposed) {
          return;
        }
        const unsub = activeSubs.get(streamTf);
        if (unsub !== undefined) {
          activeSubs.delete(streamTf);
          unsub();
        }
        refusedOffPaneStreamsRef.current.add(`${scopePrefix}${streamTf}`);
      };
      const unregisterHandler = ackTracker.registerHandler(
        resolvedContractId,
        streamTf,
        onRefused,
      );
      unregisterHandlers.push(unregisterHandler);
      const willSendFrame =
        typeof wsClient.hasSubscription === "function"
          ? !wsClient.hasSubscription(resolvedContractId, streamTf)
          : true;
      if (!ackTracker.hasWireSentHook && willSendFrame) {
        ackTracker.enqueueFallbackSlot(resolvedContractId, streamTf);
      }
      try {
        const unsub = wsClient.subscribe(resolvedContractId, streamTf);
        activeSubs.set(streamTf, unsub);
      } catch {
        if (!ackTracker.hasWireSentHook && willSendFrame) {
          ackTracker.removeFallbackSlot(resolvedContractId, streamTf);
        }
        unregisterHandler();
        refusedOffPaneStreamsRef.current.add(`${scopePrefix}${streamTf}`);
      }
    }

    const removeBarListener = wsClient.onBarUpdate((msg) => {
      if (disposed || replayCursorTimeRef.current !== null) {
        return;
      }
      if (
        msg.contract_id.trim().toUpperCase() !== resolvedContractId ||
        msg.live_mode !== pane.live_mode
      ) {
        return;
      }
      const msgTf = msg.timeframe.trim().toLowerCase();
      if (!activeSubs.has(msgTf)) {
        return;
      }
      if (!msg.bar.is_closed) {
        const effHealth =
          useAgentStore
            .getState()
            .getEffectiveContractHealth(resolvedContractId, pane.live_mode) ??
          (typeof wsClient.getEffectiveContractHealth === "function"
            ? wsClient.getEffectiveContractHealth(resolvedContractId, pane.live_mode)
            : null) ??
          feedStateRef.current;
        if (
          effHealth === "DEGRADED" ||
          effHealth === "RECOVERING" ||
          effHealth === "DISCONNECTED"
        ) {
          return;
        }
      }
      void useAgentStore.getState().requestPaneIndicatorsRefresh(pane.pane_id, {
        reason: msg.bar.is_closed ? "mtf_boundary" : "forming_tick",
      });
    });

    return () => {
      disposed = true;
      removeBarListener();
      for (const unregister of unregisterHandlers) {
        unregister();
      }
      ackTracker.release();
      for (const unsub of activeSubs.values()) {
        unsub();
      }
      activeSubs.clear();
      useAgentStore.getState().clearPaneIndicatorsRefreshTimer(pane.pane_id);
    };
  }, [
    activeFeedLive,
    canSubscribeMtfOffPane,
    canSubscribeWs,
    mtfSpecTimeframesKey,
    ordinarySubVersion,
    pane.live_mode,
    pane.pane_id,
    pane.timeframe,
    resolvedContractIdForScope,
    wsClient,
  ]);

  useEffect(() => {
    const resolvedContractId = contractId?.trim() ?? "";
    if (!resolvedContractId || !canSubscribeWs) {
      return;
    }

    const capturedClockSubGen = countdownControllerRef.current.getGeneration();
    const removeBarListener = wsClient.onBarUpdate((msg) => {
      if (!matchesWsBarTarget(msg, currentTargetRef.current)) {
        return;
      }
      if (snapshotReadyGenRef.current !== activeGenerationRef.current) {
        const { overflowed } = appendBoundedWsBar(pendingWsBarsRef.current, msg.bar);
        if (overflowed) {
          bufferOverflowRef.current = true;
        }
        if (
          !msg.is_recovered_historical &&
          !msg.bar.is_closed &&
          msg.clock !== undefined &&
          msg.clock !== null
        ) {
          const canAcceptLiveOpen =
            !msg.clock.market_open ||
            countdownControllerRef.current.canAcceptLiveOpenClock(msg.clock, capturedClockSubGen);
          const prevBuffered = pendingWsClockRef.current;
          if (
            canAcceptLiveOpen &&
            (prevBuffered === null ||
              capturedClockSubGen > prevBuffered.gen ||
              (capturedClockSubGen === prevBuffered.gen &&
                compareClockRanks(
                  buildClockRank(msg.clock),
                  buildClockRank(prevBuffered.clock),
                ) > 0))
          ) {
            pendingWsClockRef.current = {
              clock: msg.clock,
              gen: capturedClockSubGen,
            };
            if (msg.clock.market_open && canAcceptLiveOpen) {
              reopenRetryCancelRef.current?.();
              reopenRetryCancelRef.current = null;
              activeReopenKeyRef.current = null;
              reopenRetryAttemptRef.current = 0;
            }
          }
        }
        return;
      }
      applyLiveBarUpdate(msg.bar);
      if (
        !msg.is_recovered_historical &&
        !msg.bar.is_closed &&
        msg.clock !== undefined &&
        msg.clock !== null
      ) {
        const ingestRes = countdownControllerRef.current.ingestClock(
          msg.clock,
          capturedClockSubGen,
        );
        if (ingestRes.accepted) {
          setHasClockTick(true);
        }
        if (ingestRes.shouldCancelReopenRetry) {
          reopenRetryCancelRef.current?.();
          reopenRetryCancelRef.current = null;
          activeReopenKeyRef.current = null;
          reopenRetryAttemptRef.current = 0;
        }
      }
      syncCountdownPrimitive();
    });

    return () => {
      removeBarListener();
    };
  }, [
    applyLiveBarUpdate,
    canSubscribeWs,
    contractId,
    pane.live_mode,
    pane.timeframe,
    syncCountdownPrimitive,
    wsClient,
    wsClockEpoch,
  ]);

  useEffect(() => {
    if (!hasClockTick) {
      return;
    }
    return subscribeCountdownTick(
      (nowMonoMs) => {
        const controller = countdownControllerRef.current;
        const tickResult = controller.evaluateTick(nowMonoMs);
        if (tickResult.reopenTrigger !== null) {
          const { reopenKey } = tickResult.reopenTrigger;
          activeReopenKeyRef.current = reopenKey;
          reopenRetryAttemptRef.current = 0;
          reopenRetryCancelRef.current?.();
          reopenRetryCancelRef.current = null;
          setResyncNonce((n) => n + 1);
        }
        if (tickResult.becameClosed || controller.getClock()?.market_open) {
          syncCountdownPrimitive();
        }
      },
      (nowMonoMs) => countdownControllerRef.current.getEffectiveNowSec(nowMonoMs),
    );
  }, [hasClockTick, syncCountdownPrimitive]);

  const histOnlyLabel = !isLiveTimeframe
    ? `Hist only (${pane.timeframe} no live feed)`
    : isModeMismatch
      ? `Hist only (feed: ${activeFeedLive ? "Live" : "Sim"})`
      : null;
  const statusText = [histOnlyLabel, loadStatus, coverageNote].filter((v) => v !== null).join(" · ");
  const qualityWarning = formatQualityWarning(barsQuality);
  const showRetryButton =
    loadStatus.startsWith("error:") || loadStatus.startsWith("resync error:");

  const selectedDrawing = useMemo(
    () =>
      selectedDrawingId !== null
        ? (persistedDrawings.find((d) => d.id === selectedDrawingId) ?? null)
        : null,
    [persistedDrawings, selectedDrawingId],
  );
  const contextMenuDrawing = useMemo(
    () =>
      contextMenuState !== null
        ? (persistedDrawings.find((d) => d.id === contextMenuState.drawingId) ?? selectedDrawing)
        : null,
    [contextMenuState, persistedDrawings, selectedDrawing],
  );
  const drawingMutating = scopeDrawingState?.mutating ?? false;
  const tickSizeForScope = INSTRUMENT_SPECS[pane.root_symbol].tickSize;

  const handleUpdateSelectedStyle = useCallback(
    (patch: Partial<DrawingStyleConfig>) => {
      if (drawingScope === null || selectedDrawing === null) {
        return;
      }
      void useDrawingStore.getState().updateDrawing(
        drawingScope,
        selectedDrawing.id,
        { style: { ...selectedDrawing.style, ...patch } },
        { expectedDrawingRevision: selectedDrawing.revision },
      );
    },
    [drawingScope, selectedDrawing],
  );

  const handleUpdateSelectedMetadata = useCallback(
    (patch: Partial<DrawingMetadataConfig>) => {
      if (drawingScope === null || selectedDrawing === null) {
        return;
      }
      void useDrawingStore.getState().updateDrawing(
        drawingScope,
        selectedDrawing.id,
        { metadata: { ...selectedDrawing.metadata, ...patch } },
        { expectedDrawingRevision: selectedDrawing.revision },
      );
    },
    [drawingScope, selectedDrawing],
  );

  const handleBringToFront = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    const maxZ = persistedDrawings.reduce((acc, item) => {
      const z = typeof item.metadata?.zIndex === "number" && Number.isFinite(item.metadata.zIndex)
        ? item.metadata.zIndex
        : 0;
      return Math.max(acc, z);
    }, 0);
    void useDrawingStore.getState().updateDrawing(
      drawingScope,
      target.id,
      { metadata: { ...target.metadata, zIndex: maxZ + 1 } },
      { expectedDrawingRevision: target.revision },
    );
  }, [contextMenuDrawing, drawingScope, persistedDrawings, selectedDrawing]);

  const handleSendToBack = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    const minZ = persistedDrawings.reduce((acc, item) => {
      const z = typeof item.metadata?.zIndex === "number" && Number.isFinite(item.metadata.zIndex)
        ? item.metadata.zIndex
        : 0;
      return Math.min(acc, z);
    }, 0);
    void useDrawingStore.getState().updateDrawing(
      drawingScope,
      target.id,
      { metadata: { ...target.metadata, zIndex: minZ - 1 } },
      { expectedDrawingRevision: target.revision },
    );
  }, [contextMenuDrawing, drawingScope, persistedDrawings, selectedDrawing]);

  const handleCloneSelected = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    const clonedAnchors = target.coordinates.anchors.map((anchor) => ({
      ...anchor,
      price: snapPriceToTick(anchor.price + tickSizeForScope * 4, tickSizeForScope),
    }));
    void useDrawingStore.getState().createDrawing(drawingScope, {
      type: target.type,
      coordinates: { anchors: clonedAnchors },
      style: { ...target.style },
      metadata: { ...target.metadata, locked: false, hidden: false },
    });
  }, [contextMenuDrawing, drawingScope, selectedDrawing, tickSizeForScope]);

  const handleToggleLockSelected = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    void useDrawingStore.getState().updateDrawing(
      drawingScope,
      target.id,
      { metadata: { ...target.metadata, locked: !(target.metadata?.locked === true) } },
      { expectedDrawingRevision: target.revision },
    );
  }, [contextMenuDrawing, drawingScope, selectedDrawing]);

  const handleToggleHideDrawing = useCallback(
    (target: DrawingRecord) => {
      if (drawingScope === null) {
        return;
      }
      const nextHidden = !(target.metadata?.hidden === true);
      if (nextHidden && selectedDrawing?.id === target.id) {
        setContextMenuState(null);
        setSettingsOpen(false);
      }
      void useDrawingStore.getState().updateDrawing(
        drawingScope,
        target.id,
        { metadata: { ...target.metadata, hidden: nextHidden } },
        { expectedDrawingRevision: target.revision },
      );
    },
    [drawingScope, selectedDrawing?.id],
  );

  const handleDeleteSelected = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    setContextMenuState(null);
    setSettingsOpen(false);
    void useDrawingStore.getState().deleteDrawing(drawingScope, target.id);
  }, [contextMenuDrawing, drawingScope, selectedDrawing]);

  const handleSaveSettings = useCallback(
    (payload: DrawingUpdateInput) => {
      if (drawingScope === null || selectedDrawing === null) {
        return;
      }
      setSettingsOpen(false);
      void useDrawingStore.getState().updateDrawing(
        drawingScope,
        selectedDrawing.id,
        payload,
        { expectedDrawingRevision: selectedDrawing.revision },
      );
    },
    [drawingScope, selectedDrawing],
  );

  const handleSaveTemplateFromDrawing = useCallback(
    (name: string) => {
      const target = contextMenuDrawing ?? selectedDrawing;
      if (target === null) {
        return;
      }
      void useDrawingStore.getState().saveTemplate({
        name,
        drawing_type: target.type,
        style: { ...target.style },
        metadata: extractTemplateMetadata(target.metadata),
      });
    },
    [contextMenuDrawing, selectedDrawing],
  );

  const handleSaveTemplatePayload = useCallback(
    (name: string, style: Record<string, unknown>, metadata: Record<string, unknown>) => {
      if (selectedDrawing === null) {
        return;
      }
      void useDrawingStore.getState().saveTemplate({
        name,
        drawing_type: selectedDrawing.type,
        style,
        metadata,
      });
    },
    [selectedDrawing],
  );

  const handleApplyTemplate = useCallback(
    (template: DrawingTemplateRecord) => {
      const target = contextMenuDrawing ?? selectedDrawing;
      if (drawingScope === null || target === null) {
        return;
      }
      const nextMetadata: Record<string, unknown> = { ...template.metadata };
      if (target.metadata?.locked !== undefined) {
        nextMetadata.locked = target.metadata.locked;
      }
      if (target.metadata?.hidden !== undefined) {
        nextMetadata.hidden = target.metadata.hidden;
      }
      if (target.metadata?.zIndex !== undefined) {
        nextMetadata.zIndex = target.metadata.zIndex;
      }
      void useDrawingStore.getState().updateDrawing(
        drawingScope,
        target.id,
        { style: { ...template.style }, metadata: nextMetadata },
        { expectedDrawingRevision: target.revision },
      );
    },
    [contextMenuDrawing, drawingScope, selectedDrawing],
  );

  const handleApplyDefaultTemplate = useCallback(() => {
    const target = contextMenuDrawing ?? selectedDrawing;
    if (drawingScope === null || target === null) {
      return;
    }
    const nextMetadata: Record<string, unknown> = {};
    if (target.type === "order_block") {
      nextMetadata.extend_right = true;
      nextMetadata.label = "OB";
    }
    if (target.metadata?.locked !== undefined) {
      nextMetadata.locked = target.metadata.locked;
    }
    if (target.metadata?.hidden !== undefined) {
      nextMetadata.hidden = target.metadata.hidden;
    }
    if (target.metadata?.zIndex !== undefined) {
      nextMetadata.zIndex = target.metadata.zIndex;
    }
    void useDrawingStore.getState().updateDrawing(
      drawingScope,
      target.id,
      { style: {}, metadata: nextMetadata },
      { expectedDrawingRevision: target.revision },
    );
  }, [contextMenuDrawing, drawingScope, selectedDrawing]);

  const handleDeleteTemplate = useCallback((templateId: string) => {
    void useDrawingStore.getState().removeTemplate(templateId);
  }, []);

  const handleSetDefaultTemplate = useCallback(
    (templateId: string, isDefault: boolean) => {
      void useDrawingStore.getState().setDefaultTemplate(templateId, isDefault);
    },
    [],
  );

  const pricePrecisionDigits = resolvePrecisionFormat(
    chartSettings.symbol.precision,
    tickSizeForScope,
  ).precision;

  const handleCopyChartPrice = useCallback(
    (price: number) => {
      const formatted = price.toFixed(pricePrecisionDigits);
      try {
        void navigator.clipboard?.writeText(formatted);
      } catch {
        // Ignore clipboard errors in non-secure / headless contexts
      }
    },
    [pricePrecisionDigits],
  );

  const handleToggleLockCursor = useCallback(() => {
    if (lockedVerticalTimeRef.current !== null) {
      lockedVerticalTimeRef.current = null;
      setLockedVerticalTime(null);
      syncControllerRef.current?.onVerticalCursorLockChange(paneIdRef.current, null);
      return;
    }
    const targetTime =
      chartContextMenu?.time ??
      lastHoveredTimeRef.current ??
      (latestBarRef.current !== null
        ? (Math.round(latestBarRef.current.time) as UTCTimestamp)
        : null);
    if (targetTime === null || !Number.isFinite(targetTime)) {
      return;
    }
    const normalizedTime = Math.round(targetTime) as UTCTimestamp;
    lockedVerticalTimeRef.current = normalizedTime;
    setLockedVerticalTime(normalizedTime);
    chartRef.current?.clearCrosshairPosition();
    syncControllerRef.current?.onVerticalCursorLockChange(paneIdRef.current, normalizedTime);
  }, [chartContextMenu]);

  const handleRemoveAllDrawings = useCallback(() => {
    if (drawingScope === null) {
      return;
    }
    setContextMenuState(null);
    setSettingsOpen(false);
    void useDrawingStore.getState().clearScopeDrawings(drawingScope);
  }, [drawingScope]);

  const handleRemoveAllIndicators = useCallback(() => {
    for (const ind of activeAgentIndicators) {
      void useAgentStore.getState().removeActiveIndicator(pane.pane_id, ind.indicator_id);
    }
  }, [activeAgentIndicators, pane.pane_id]);

  const legendStyle = useMemo<CSSProperties>(
    () => ({
      backgroundColor: chartSettings.statusLine.showBackground
        ? `rgba(15, 23, 42, ${Math.max(0, Math.min(100, chartSettings.statusLine.backgroundOpacity)) / 100})`
        : "transparent",
    }),
    [chartSettings.statusLine.backgroundOpacity, chartSettings.statusLine.showBackground],
  );

  return (
    <section
      className={isActive ? "chart-pane chart-pane--active" : "chart-pane"}
      data-pane-id={pane.pane_id}
      data-active={isActive ? "true" : "false"}
      style={gridStyle}
      onMouseDown={() => onSelectPane?.(pane.pane_id)}
    >
      <header className="chart-pane__header">
        <div className="chart-pane__controls">
          <select
            aria-label={`${pane.pane_id} symbol`}
            value={pane.root_symbol}
            onChange={(e) => onSymbolChange?.(pane.pane_id, e.target.value as RootSymbol)}
          >
            {ROOT_SYMBOLS.map((sym) => (
              <option key={sym} value={sym}>
                {sym}
              </option>
            ))}
          </select>
          <div
            className="chart-pane__intervals"
            role="group"
            aria-label={`${pane.pane_id} timeframe`}
          >
            {DEFAULT_DISPLAY_TIMEFRAMES.map((tf) => (
              <button
                key={tf}
                type="button"
                aria-pressed={pane.timeframe === tf}
                className={`chart-pane__tf-btn${pane.timeframe === tf ? " chart-pane__tf-btn--active" : ""}`}
                onClick={() => onTimeframeChange?.(pane.pane_id, tf)}
              >
                {formatTimeframeLabel(tf)}
              </button>
            ))}
            {customTimeframes
              .filter((tf) => !DEFAULT_DISPLAY_TIMEFRAMES.includes(tf))
              .map((tf) => (
                <span key={tf} className="chart-pane__tf-custom-wrap">
                  <button
                    type="button"
                    aria-pressed={pane.timeframe === tf}
                    className={`chart-pane__tf-btn chart-pane__tf-btn--custom${pane.timeframe === tf ? " chart-pane__tf-btn--active" : ""}`}
                    onClick={() => onTimeframeChange?.(pane.pane_id, tf)}
                  >
                    {formatTimeframeLabel(tf)}
                  </button>
                  <button
                    type="button"
                    className="chart-pane__tf-remove"
                    aria-label={`Remove custom interval ${formatTimeframeLabel(tf)}`}
                    title={`Remove ${formatTimeframeLabel(tf)}`}
                    onClick={() => useChartSettingsStore.getState().removeCustomTimeframe(tf)}
                  >
                    ×
                  </button>
                </span>
              ))}
            {!DEFAULT_DISPLAY_TIMEFRAMES.includes(pane.timeframe) &&
              !customTimeframes.includes(pane.timeframe) && (
                <button
                  type="button"
                  aria-pressed={true}
                  className="chart-pane__tf-btn chart-pane__tf-btn--active"
                  onClick={() => onTimeframeChange?.(pane.pane_id, pane.timeframe)}
                >
                  {formatTimeframeLabel(pane.timeframe)}
                </button>
              )}
            <div className="chart-pane__tf-add-wrap">
              <button
                ref={customTfBtnRef}
                type="button"
                className="chart-pane__tf-btn chart-pane__tf-add"
                aria-label={`${pane.pane_id} add custom interval`}
                title="Add custom interval..."
                aria-expanded={customTfPopoverOpen}
                onClick={() => {
                  setCustomTfError(null);
                  setCustomTfPopoverOpen((prev) => !prev);
                }}
              >
                +
              </button>
              <AnchoredPortalPopover
                open={customTfPopoverOpen}
                anchorEl={customTfBtnRef.current}
                onClose={() => setCustomTfPopoverOpen(false)}
                placement="bottom-end"
                role="dialog"
                ariaLabel="Add custom interval"
              >
                <form
                  className="chart-pane__custom-tf-popover"
                  onSubmit={(e) => {
                    e.preventDefault();
                    const parsed = parseCustomInterval(Number(customTfValue), customTfUnit);
                    if (parsed === null) {
                      setCustomTfError("Enter 1-1440m or 1-24h");
                      return;
                    }
                    useChartSettingsStore.getState().addCustomTimeframe(parsed);
                    onTimeframeChange?.(pane.pane_id, parsed);
                    setCustomTfError(null);
                    setCustomTfPopoverOpen(false);
                  }}
                >
                  <div className="chart-pane__custom-tf-row">
                    <input
                      type="number"
                      min={1}
                      max={customTfUnit === "m" ? 1440 : customTfUnit === "h" ? 24 : 1}
                      aria-label="Custom interval value"
                      value={customTfValue}
                      onChange={(e) => {
                        setCustomTfValue(e.target.value);
                        setCustomTfError(null);
                      }}
                    />
                    <select
                      aria-label="Custom interval unit"
                      value={customTfUnit}
                      onChange={(e) => {
                        setCustomTfUnit(e.target.value as "m" | "h" | "d");
                        setCustomTfError(null);
                      }}
                    >
                      <option value="m">minutes</option>
                      <option value="h">hours</option>
                      <option value="d">days</option>
                    </select>
                    <button type="submit" className="terminal-button">
                      Add
                    </button>
                  </div>
                  {customTfError !== null && (
                    <div className="chart-pane__custom-tf-error" role="alert">
                      {customTfError}
                    </div>
                  )}
                </form>
              </AnchoredPortalPopover>
            </div>
          </div>
          <span className="chart-pane__contract">{contractId ?? "Unresolved"}</span>
          <div
            className="chart-pane__lookback"
            role="group"
            aria-label={`${pane.pane_id} history lookback`}
          >
            <label className="chart-pane__lookback-label">
              <span>Lookback</span>
              <input
                type="number"
                min={MIN_HISTORY_LOOKBACK_DAYS}
                max={MAX_HISTORY_LOOKBACK_DAYS}
                step={1}
                aria-label={`${pane.pane_id} lookback days`}
                placeholder={String(defaultLookbackDays)}
                value={lookbackDraft}
                onChange={(e) => {
                  setLookbackDraft(e.target.value);
                }}
                onBlur={() => {
                  if (lookbackRevertOnBlurRef.current) {
                    lookbackRevertOnBlurRef.current = false;
                    setLookbackDraft(syncedLookbackDraft);
                    return;
                  }
                  commitLookbackDraft();
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    commitLookbackDraft();
                    e.currentTarget.blur();
                  } else if (e.key === "Escape") {
                    e.preventDefault();
                    e.stopPropagation();
                    lookbackRevertOnBlurRef.current = true;
                    setLookbackDraft(syncedLookbackDraft);
                    e.currentTarget.blur();
                  }
                }}
              />
              <span>d</span>
            </label>
            <button
              type="button"
              className="chart-pane__tf-btn"
              aria-label={`${pane.pane_id} lookback auto`}
              aria-pressed={historyLookbackDays === null}
              disabled={historyLookbackDays === null}
              title={`Reset lookback to Auto (${defaultLookbackDays}d)`}
              onClick={() => {
                setLookbackDraft("");
                useChartSettingsStore.getState().setHistoryLookbackDays(null);
              }}
            >
              Auto
            </button>
          </div>
        </div>
        <div className="chart-pane__controls">
          {hasBt7hOnPane && (
            <button
              type="button"
              className={`chart-pane__tf-btn${showClosedBt7h ? " chart-pane__tf-btn--active" : ""}`}
              aria-pressed={showClosedBt7h}
              onClick={() => void toggleShowClosedBt7h()}
            >
              {showClosedBt7h ? "Closed BT7H: On" : "Closed BT7H: Off"}
            </button>
          )}
          {hasEligibleTrendMagicOnPane && (
            <button
              type="button"
              className={`chart-pane__tf-btn${trendMagicTableVisible ? " chart-pane__tf-btn--active" : ""}`}
              aria-pressed={trendMagicTableVisible}
              onClick={() => useChartSettingsStore.getState().toggleTrendMagicTableVisible()}
            >
              {trendMagicTableVisible ? "TM Table: On" : "TM Table: Off"}
            </button>
          )}
          {qualityWarning !== null && (
            <span className="chart-pane__quality-warning" role="status">
              {qualityWarning}
            </span>
          )}
          <span className="chart-pane__status">{statusText}</span>
          {showRetryButton && (
            <button
              type="button"
              className="terminal-button"
              onClick={() => {
                snapshotRetryCountRef.current = 0;
                retryCancelRef.current?.();
                retryCancelRef.current = null;
                setResyncNonce((n) => n + 1);
              }}
            >
              Retry
            </button>
          )}
        </div>
      </header>
      <div className="chart-pane__canvas-wrap">
        <div ref={legendRef} className="chart-pane__legend" style={legendStyle}>
          {formatLegendText(pane.root_symbol, pane.timeframe, null, {
            contractId: resolvedContractIdForScope || null,
            settings: chartSettings,
            indicators: replayFilteredAgentIndicators,
            replayCursorTime,
            precisionDigits: pricePrecisionDigits,
          })}
        </div>
        {chartSettings.canvas.watermarkVisible && (
          <div
            className="chart-pane__watermark"
            aria-hidden="true"
            style={{ color: chartSettings.canvas.watermarkColor }}
          >
            {`${pane.root_symbol} · ${pane.timeframe}`}
          </div>
        )}
        {drawingScope !== null &&
          selectedDrawing !== null &&
          selectedDrawing.metadata?.hidden !== true &&
          activeTool === "cursor" && (
            <DrawingObjectToolbar
              drawing={selectedDrawing}
              scope={drawingScope}
              mutating={drawingMutating}
              templates={drawingTemplates}
              onSaveTemplate={handleSaveTemplateFromDrawing}
              onApplyTemplate={handleApplyTemplate}
              onApplyDefaultTemplate={handleApplyDefaultTemplate}
              onSetDefaultTemplate={handleSetDefaultTemplate}
              onDeleteTemplate={handleDeleteTemplate}
              onUpdateStyle={handleUpdateSelectedStyle}
              onUpdateMetadata={handleUpdateSelectedMetadata}
              onToggleLock={handleToggleLockSelected}
              onDelete={handleDeleteSelected}
              onOpenSettings={() => {
                setContextMenuState(null);
                setSettingsOpen(true);
              }}
              onToggleMoreMenu={(anchor) => {
                const rect = containerRef.current?.getBoundingClientRect();
                if (rect) {
                  setPaneBounds({ width: rect.width, height: rect.height });
                }
                setSettingsOpen(false);
                setContextMenuState((prev) =>
                  prev !== null
                    ? null
                    : { x: anchor.x, y: anchor.y, drawingId: selectedDrawing.id },
                );
              }}
            />
          )}
        {drawingScope !== null &&
          contextMenuState !== null &&
          contextMenuDrawing !== null &&
          activeTool === "cursor" && (
            <DrawingContextMenu
              drawing={contextMenuDrawing}
              allDrawings={persistedDrawings}
              templates={drawingTemplates}
              position={{ x: contextMenuState.x, y: contextMenuState.y }}
              containerSize={paneBounds}
              mutating={drawingMutating}
              onBringToFront={handleBringToFront}
              onSendToBack={handleSendToBack}
              onClone={handleCloneSelected}
              onToggleLock={handleToggleLockSelected}
              onToggleHide={handleToggleHideDrawing}
              onSelectDrawing={(drawingId) => {
                useDrawingStore.getState().setSelectedDrawing(drawingScope, drawingId);
                setContextMenuState((prev) => (prev ? { ...prev, drawingId } : null));
              }}
              onSaveTemplate={handleSaveTemplateFromDrawing}
              onApplyTemplate={handleApplyTemplate}
              onApplyDefaultTemplate={handleApplyDefaultTemplate}
              onSetDefaultTemplate={handleSetDefaultTemplate}
              onDeleteTemplate={handleDeleteTemplate}
              onRemove={handleDeleteSelected}
              onOpenSettings={() => {
                setContextMenuState(null);
                setSettingsOpen(true);
              }}
              onClose={() => setContextMenuState(null)}
            />
          )}
        {drawingScope !== null &&
          settingsOpen &&
          selectedDrawing !== null &&
          activeTool === "cursor" && (
            <DrawingSettingsDialog
              drawing={selectedDrawing}
              tickSize={tickSizeForScope}
              mutating={drawingMutating}
              templates={drawingTemplates}
              onSaveTemplatePayload={handleSaveTemplatePayload}
              onSetDefaultTemplate={handleSetDefaultTemplate}
              onDeleteTemplate={handleDeleteTemplate}
              onSave={handleSaveSettings}
              onClose={() => setSettingsOpen(false)}
            />
          )}
        {chartContextMenu !== null && activeTool === "cursor" && (
          <ChartContextMenu
            position={{ x: chartContextMenu.x, y: chartContextMenu.y }}
            containerSize={paneBounds}
            clickedPrice={chartContextMenu.price}
            pricePrecision={pricePrecisionDigits}
            drawingsCount={persistedDrawings.length}
            indicatorsCount={activeAgentIndicators.length}
            verticalCursorLocked={lockedVerticalTime !== null}
            hideBarMarks={hideBarMarks}
            onResetChartView={handleResetChartView}
            onCopyPrice={handleCopyChartPrice}
            onToggleLockCursor={handleToggleLockCursor}
            onOpenObjectTree={() => setObjectTreeOpen(true)}
            onRemoveAllDrawings={handleRemoveAllDrawings}
            onRemoveAllIndicators={handleRemoveAllIndicators}
            onToggleHideBarMarks={() => useChartSettingsStore.getState().toggleHideBarMarks()}
            onOpenSettings={() => setChartSettingsOpen(true)}
            onClose={() => setChartContextMenu(null)}
          />
        )}
        {objectTreeOpen && activeTool === "cursor" && (
          <ChartObjectTreePopover
            drawings={persistedDrawings}
            selectedDrawingId={selectedDrawingId}
            indicators={activeAgentIndicators}
            mutating={drawingMutating}
            onSelectDrawing={(drawingId) => {
              if (drawingScope !== null) {
                useDrawingStore.getState().setSelectedDrawing(drawingScope, drawingId);
              }
            }}
            onToggleHideDrawing={handleToggleHideDrawing}
            onDeleteDrawing={(drawingId) => {
              if (drawingScope !== null) {
                void useDrawingStore.getState().deleteDrawing(drawingScope, drawingId);
              }
            }}
            onRemoveIndicator={(indicatorId) => {
              void useAgentStore.getState().removeActiveIndicator(pane.pane_id, indicatorId);
            }}
            onClose={() => setObjectTreeOpen(false)}
          />
        )}
        {chartSettingsOpen && (
          <ChartSettingsDialog
            settings={chartSettings}
            templates={chartTemplates}
            trendMagicTablePosition={trendMagicTablePosition}
            onSaveTrendMagicTablePosition={(position) => {
              useChartSettingsStore.getState().setTrendMagicTablePosition(position);
            }}
            onSave={(next, options) =>
              useChartSettingsStore.getState().updateSettings(next, options)
            }
            onSaveTemplate={(name, tplSettings) => {
              useChartSettingsStore.getState().saveTemplate(name, tplSettings);
            }}
            onDeleteTemplate={(templateId) => {
              useChartSettingsStore.getState().deleteTemplate(templateId);
            }}
            onClose={() => setChartSettingsOpen(false)}
          />
        )}
        <div ref={containerRef} className="chart-pane__canvas" />
        {hasEligibleTrendMagicOnPane &&
          trendMagicTableVisible &&
          activeTrendMagicTable !== null && (
            <TrendMagicMtfTable
              table={activeTrendMagicTable}
              position={effectiveTrendMagicTablePosition}
              rightOffsetPx={plotInsets.scrollBtnRight}
              bottomOffsetPx={plotInsets.scrollBtnBottom + (showScrollToRecent ? 36 : 0)}
              precisionDigits={pricePrecisionDigits}
            />
          )}
        {showScrollToRecent && (
          <button
            type="button"
            className="chart-pane__scroll-recent-btn"
            aria-label="Scroll to the most recent bar"
            title="Scroll to the most recent bar (Alt+Shift+→)"
            style={{
              right: `${plotInsets.scrollBtnRight}px`,
              bottom: `${plotInsets.scrollBtnBottom}px`,
            }}
            onPointerDown={(event) => event.stopPropagation()}
            onMouseDown={(event) => event.stopPropagation()}
            onClick={handleScrollToRealTime}
          >
            »
          </button>
        )}
        {futureCrosshairBadge !== null && (
          <div
            ref={futureBadgeRef}
            className="chart-pane__future-time-badge"
            style={{
              left: `${futureCrosshairBadge.x}px`,
              height: `${Math.max(18, plotInsets.timeAxisHeight - 4)}px`,
              maxWidth: `${Math.max(0, Math.floor(futureCrosshairBadge.plotWidth))}px`,
            }}
          >
            {futureCrosshairBadge.label}
          </div>
        )}
        <button
          type="button"
          className={
            autoFitEnabled
              ? "chart-pane__auto-fit-btn chart-pane__auto-fit-btn--active"
              : "chart-pane__auto-fit-btn"
          }
          aria-label="Auto (fits data to screen)"
          aria-pressed={autoFitEnabled}
          title="Auto (fits data to screen)"
          onPointerDown={(event) => event.stopPropagation()}
          onMouseDown={(event) => event.stopPropagation()}
          onClick={handleToggleAutoFit}
        >
          A
        </button>
      </div>
    </section>
  );
}
