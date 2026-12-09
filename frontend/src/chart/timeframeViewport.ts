import { timeframeToSeconds, type BarsQuality, type OhlcvBar, type Timeframe } from "../api/types";
import {
  MAX_HISTORY_LOOKBACK_DAYS,
  clampLookbackDaysForTimeframe,
  resolveDefaultLookbackDaysForTimeframe,
} from "./chartSettingsStore";

export const MIN_VISIBLE_BARS = 20;
export const MAX_VISIBLE_BARS_CEILING = 400;
export const TARGET_MIN_BAR_SPACING_PX = 2;
export const MAX_RIGHT_EDGE_OFFSET_BARS = 60;
export const PENDING_RESTORE_TTL_MS = 30_000;

export type TimeframeCoverageStatus =
  | "ok"
  | "cap_reached"
  | "lookback_limit"
  | "history_unavailable";

export type TimeframeViewportMode =
  | "noop_empty"
  | "single_bar"
  | "exact"
  | "right_edge"
  | "anchored_htf_to_ltf"
  | "anchored_ltf_to_htf"
  | "clamped_earliest";

export interface TimeframeViewportSnapshot {
  scopeIdentity: string;
  sourceTimeframe: Timeframe;
  visibleTimeRange: { from: number; to: number };
  prevBarCount: number;
  isAtRightEdge: boolean;
  rightEdgeOffsetBars: number;
  lockedVerticalTime: number | null;
}

export interface TimeframeViewportPlan {
  mode: TimeframeViewportMode;
  leftCandleTime: number | null;
  rightCandleTime: number | null;
  anchorCandleTime: number | null;
  rightEdgeOffsetBars: number;
  coverageStatus: TimeframeCoverageStatus;
}

export interface ResolveCoverageStatusParams {
  bars: readonly OhlcvBar[];
  reviewedFromSec: number;
  reviewedToSec: number;
  isAtRightEdge: boolean;
  responseStartSec: number;
  responseEndSec: number;
  targetTf: Timeframe;
  targetTfSec?: number | undefined;
  historyLookbackDays: number | null;
  quality: BarsQuality | null;
}

export interface ComputeTimeframeViewportPlanParams {
  bars: readonly OhlcvBar[];
  snapshot: TimeframeViewportSnapshot;
  targetTf: Timeframe;
  targetTfSec?: number | undefined;
  plotWidth: number;
  responseStartSec?: number | undefined;
  responseEndSec?: number | undefined;
  historyLookbackDays?: number | null | undefined;
  quality?: BarsQuality | null | undefined;
}

function clampNumber(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

export function clampRightEdgeOffsetBars(value: number): number {
  if (!Number.isFinite(value)) {
    return 0;
  }
  return clampNumber(value, 0, MAX_RIGHT_EDGE_OFFSET_BARS);
}

/** Return the largest bar index with `bar.time <= timeSec` (clamped to `0`). */
export function coveringBarIndex(bars: readonly OhlcvBar[], timeSec: number): number {
  if (bars.length <= 1 || timeSec <= bars[0]!.time) {
    return 0;
  }
  let lo = 0;
  let hi = bars.length - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (bars[mid]!.time <= timeSec) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  return lo;
}

/** Return the nearest bar index to `timeSec` (equidistant ties resolve to earlier bar `i - 1`). */
export function nearestBarIndex(bars: readonly OhlcvBar[], timeSec: number): number {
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
  const rightDist = bars[lo]!.time - timeSec;
  const leftDist = timeSec - bars[lo - 1]!.time;
  return leftDist <= rightDist ? lo - 1 : lo;
}

/**
 * Attribute missing history cleanly across left-side (cap / explicit lookback / unavailable)
 * and right-side (degraded in-window overlap vs healthy closed session or future whitespace).
 */
export function resolveCoverageStatus(
  params: ResolveCoverageStatusParams,
): TimeframeCoverageStatus {
  const {
    bars,
    reviewedFromSec,
    reviewedToSec,
    isAtRightEdge,
    responseStartSec,
    responseEndSec,
    targetTf,
    historyLookbackDays,
    quality,
  } = params;

  if (bars.length === 0) {
    return "history_unavailable";
  }

  const targetTfSec = params.targetTfSec ?? timeframeToSeconds(targetTf);
  const hardCapDays = clampLookbackDaysForTimeframe(targetTf, MAX_HISTORY_LOOKBACK_DAYS);
  const hardCapStartSec = responseEndSec - hardCapDays * 86400;
  const isDegraded =
    quality !== null && (!quality.is_complete || quality.provider_gap || quality.truncated);
  const lastBarCloseEstimate = bars[bars.length - 1]!.time + targetTfSec;

  if (reviewedFromSec < bars[0]!.time) {
    if (reviewedFromSec < hardCapStartSec) {
      return "cap_reached";
    }
    if (historyLookbackDays !== null && reviewedFromSec < responseStartSec) {
      return "lookback_limit";
    }
    return "history_unavailable";
  }

  const inWindowRightStart = Math.max(reviewedFromSec, lastBarCloseEstimate);
  const inWindowRightEnd = Math.min(reviewedToSec, responseEndSec);
  const overlapsMissingRightInWindow = inWindowRightEnd > inWindowRightStart;

  if (overlapsMissingRightInWindow && isDegraded) {
    return "history_unavailable";
  }
  if (
    overlapsMissingRightInWindow &&
    quality === null &&
    !isAtRightEdge &&
    reviewedFromSec > lastBarCloseEstimate
  ) {
    return "history_unavailable";
  }
  return "ok";
}

/**
 * Compute a deterministic candle-space viewport restoration plan for a timeframe switch,
 * keeping all candle indices strictly integral while preserving fractional `rightEdgeOffsetBars`.
 */
export function computeTimeframeViewportPlan(
  params: ComputeTimeframeViewportPlanParams,
): TimeframeViewportPlan {
  const { bars, snapshot, targetTf, plotWidth } = params;
  if (bars.length === 0) {
    return {
      mode: "noop_empty",
      leftCandleTime: null,
      rightCandleTime: null,
      anchorCandleTime: null,
      rightEdgeOffsetBars: 0,
      coverageStatus: "history_unavailable",
    };
  }

  const targetTfSec = params.targetTfSec ?? timeframeToSeconds(targetTf);
  const firstTime = bars[0]!.time;
  const lastIdx = bars.length - 1;
  const lastTime = bars[lastIdx]!.time;
  const responseStartSec = params.responseStartSec ?? firstTime;
  const responseEndSec = params.responseEndSec ?? lastTime + targetTfSec;
  const historyLookbackDays = params.historyLookbackDays ?? null;
  const quality = params.quality ?? null;

  const safeRightMargin = snapshot.isAtRightEdge
    ? clampRightEdgeOffsetBars(snapshot.rightEdgeOffsetBars)
    : 0;
  const reservedRightSlotsInt = snapshot.isAtRightEdge
    ? Math.ceil(Math.max(0, safeRightMargin))
    : 0;
  const safePlotWidth = Number.isFinite(plotWidth) ? Math.max(0, plotWidth) : 0;
  const effectiveMaxBars = Math.trunc(
    Math.min(
      MAX_VISIBLE_BARS_CEILING,
      Math.max(
        MIN_VISIBLE_BARS,
        Math.floor(safePlotWidth / TARGET_MIN_BAR_SPACING_PX) - reservedRightSlotsInt,
      ),
    ),
  );
  const roundedPrev = Number.isFinite(snapshot.prevBarCount)
    ? Math.round(snapshot.prevBarCount)
    : MIN_VISIBLE_BARS;
  const targetBarCount = Math.trunc(
    Math.min(effectiveMaxBars, Math.max(MIN_VISIBLE_BARS, roundedPrev)),
  );

  const from = snapshot.visibleTimeRange.from;
  const to = snapshot.visibleTimeRange.to;

  const coverageStatus = resolveCoverageStatus({
    bars,
    reviewedFromSec: from,
    reviewedToSec: to,
    isAtRightEdge: snapshot.isAtRightEdge,
    responseStartSec,
    responseEndSec,
    targetTf,
    targetTfSec,
    historyLookbackDays,
    quality,
  });

  if (bars.length === 1) {
    return {
      mode: "single_bar",
      leftCandleTime: firstTime,
      rightCandleTime: firstTime,
      anchorCandleTime: firstTime,
      rightEdgeOffsetBars: safeRightMargin,
      coverageStatus,
    };
  }

  if (to < firstTime) {
    const rightIdx = Math.min(lastIdx, targetBarCount - 1);
    return {
      mode: "clamped_earliest",
      leftCandleTime: firstTime,
      rightCandleTime: bars[rightIdx]!.time,
      anchorCandleTime: null,
      rightEdgeOffsetBars: 0,
      coverageStatus,
    };
  }

  if (from > lastTime) {
    const leftIdx = Math.max(0, bars.length - targetBarCount);
    return {
      mode: "right_edge",
      leftCandleTime: bars[leftIdx]!.time,
      rightCandleTime: lastTime,
      anchorCandleTime: null,
      rightEdgeOffsetBars: safeRightMargin,
      coverageStatus,
    };
  }

  if (snapshot.isAtRightEdge) {
    const idxFrom = coveringBarIndex(bars, Math.max(from, firstTime));
    const inclusiveCount = lastIdx - idxFrom + 1;
    if (
      from < to &&
      inclusiveCount >= MIN_VISIBLE_BARS &&
      inclusiveCount <= effectiveMaxBars
    ) {
      return {
        mode: "exact",
        leftCandleTime: bars[idxFrom]!.time,
        rightCandleTime: lastTime,
        anchorCandleTime: null,
        rightEdgeOffsetBars: safeRightMargin,
        coverageStatus,
      };
    }
    const leftIdx = Math.max(0, bars.length - targetBarCount);
    return {
      mode: "right_edge",
      leftCandleTime: bars[leftIdx]!.time,
      rightCandleTime: lastTime,
      anchorCandleTime: null,
      rightEdgeOffsetBars: safeRightMargin,
      coverageStatus,
    };
  }

  const overlapFrom = Math.max(from, firstTime);
  const overlapTo = Math.min(to, lastTime);
  const idxFrom = coveringBarIndex(bars, overlapFrom);
  const idxTo = coveringBarIndex(bars, overlapTo);
  const inclusiveCount = idxTo - idxFrom + 1;

  if (
    from < to &&
    inclusiveCount >= MIN_VISIBLE_BARS &&
    inclusiveCount <= effectiveMaxBars
  ) {
    return {
      mode: "exact",
      leftCandleTime: bars[idxFrom]!.time,
      rightCandleTime: bars[idxTo]!.time,
      anchorCandleTime: null,
      rightEdgeOffsetBars: 0,
      coverageStatus,
    };
  }

  const minRange = Math.min(from, to);
  const maxRange = Math.max(from, to);
  const hasValidLock =
    snapshot.lockedVerticalTime !== null &&
    Number.isFinite(snapshot.lockedVerticalTime) &&
    snapshot.lockedVerticalTime >= minRange &&
    snapshot.lockedVerticalTime <= maxRange;
  const rawAnchor = hasValidLock ? snapshot.lockedVerticalTime! : (from + to) / 2;
  const clampedAnchor = clampNumber(rawAnchor, firstTime, lastTime);
  const anchorIdx = nearestBarIndex(bars, clampedAnchor);

  const windowLen = Math.min(bars.length, targetBarCount);
  const halfLeft = Math.floor((windowLen - 1) / 2);
  let leftIdx = anchorIdx - halfLeft;
  let rightIdx = leftIdx + windowLen - 1;
  if (leftIdx < 0) {
    leftIdx = 0;
    rightIdx = windowLen - 1;
  }
  if (rightIdx > lastIdx) {
    rightIdx = lastIdx;
    leftIdx = Math.max(0, rightIdx - windowLen + 1);
  }

  const mode: TimeframeViewportMode =
    inclusiveCount > effectiveMaxBars ? "anchored_htf_to_ltf" : "anchored_ltf_to_htf";

  return {
    mode,
    leftCandleTime: bars[leftIdx]!.time,
    rightCandleTime: bars[rightIdx]!.time,
    anchorCandleTime: bars[anchorIdx]!.time,
    rightEdgeOffsetBars: 0,
    coverageStatus,
  };
}

/**
 * In Auto lookback mode (`historyLookbackDays === null`), expand the target timeframe's
 * fetch depth only when the reviewed range starts older than its default lookback.
 * Explicit user lookback remains a hard ceiling.
 */
export function resolveLookbackDaysForTfSwitch(
  targetTf: Timeframe,
  historyLookbackDays: number | null,
  effectiveLookbackDays: number | undefined,
  snapshot: TimeframeViewportSnapshot | null,
  nowSec: number,
): number | undefined {
  if (snapshot === null || historyLookbackDays !== null) {
    return effectiveLookbackDays;
  }
  const baseDays = effectiveLookbackDays ?? resolveDefaultLookbackDaysForTimeframe(targetTf);
  const reviewedFromSec = snapshot.visibleTimeRange.from;
  if (!Number.isFinite(reviewedFromSec) || !Number.isFinite(nowSec)) {
    return effectiveLookbackDays;
  }
  if (reviewedFromSec < nowSec - baseDays * 86400) {
    const neededDays = Math.max(
      baseDays,
      Math.ceil((nowSec - reviewedFromSec) / 86400) + 2,
    );
    return clampLookbackDaysForTimeframe(targetTf, neededDays);
  }
  return effectiveLookbackDays;
}

export function formatTimeframeCoverageNote(
  coverageStatus: TimeframeCoverageStatus,
  targetTf: Timeframe,
  historyLookbackDays: number | null,
  bars: readonly OhlcvBar[],
  reviewedFromSec: number,
): string | null {
  if (coverageStatus === "ok") {
    return null;
  }
  if (coverageStatus === "cap_reached") {
    const hardCapDays = clampLookbackDaysForTimeframe(targetTf, MAX_HISTORY_LOOKBACK_DAYS);
    return `${hardCapDays}d cap`;
  }
  if (coverageStatus === "lookback_limit") {
    const explicitDays = clampLookbackDaysForTimeframe(
      targetTf,
      historyLookbackDays ?? MAX_HISTORY_LOOKBACK_DAYS,
    );
    return `${explicitDays}d limit`;
  }
  if (bars.length > 0 && reviewedFromSec < bars[0]!.time) {
    return "earliest available";
  }
  return "history gap";
}
