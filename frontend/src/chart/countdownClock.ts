import { decodeMarketClock, type MarketClockMetadata } from "../api/types";

export { decodeMarketClock };

export type ClockRankTuple = readonly [serverNowMs: number, closedRank: 0 | 1, barOpenUtc: number];

export interface CountdownBadgeVisibilityInput {
  showCountdown: boolean;
  lastPriceLabelVisible: boolean;
  replayActive: boolean;
  marketOpen: boolean;
  activeBarOpenUtc: number | null;
  latestBarTime: number | null;
  hasValidPriceCoordinate: boolean;
}

export interface ClockIngestResult {
  accepted: boolean;
  shouldCancelReopenRetry: boolean;
}

export interface ClockTickResult {
  becameClosed: boolean;
  reopenTrigger: {
    reopenKey: string;
    clockSubGen: number;
    targetNextSessionOpenUtc: number;
  } | null;
}

export function shouldShowCountdownBadge(input: CountdownBadgeVisibilityInput): boolean {
  return (
    input.showCountdown &&
    input.lastPriceLabelVisible &&
    !input.replayActive &&
    input.marketOpen &&
    input.activeBarOpenUtc !== null &&
    input.latestBarTime !== null &&
    input.activeBarOpenUtc === input.latestBarTime &&
    input.hasValidPriceCoordinate
  );
}

/**
 * Format remaining seconds as MM:SS below 1 hour and H:MM:SS at or above 1 hour.
 */
export function formatCountdownDuration(remainingSeconds: number): string {
  const clamped = Math.max(0, Math.floor(remainingSeconds));
  const hours = Math.floor(clamped / 3600);
  const minutes = Math.floor((clamped % 3600) / 60);
  const seconds = clamped % 60;
  const mm = String(minutes).padStart(2, "0");
  const ss = String(seconds).padStart(2, "0");
  if (hours >= 1) {
    return `${hours}:${mm}:${ss}`;
  }
  return `${mm}:${ss}`;
}

export function buildClockRank(clock: MarketClockMetadata): ClockRankTuple {
  return [clock.server_now_ms, clock.market_open ? 0 : 1, clock.active_bar_open_utc ?? -1];
}

export function compareClockRanks(a: ClockRankTuple, b: ClockRankTuple): number {
  if (a[0] !== b[0]) {
    return a[0] < b[0] ? -1 : 1;
  }
  if (a[1] !== b[1]) {
    return a[1] < b[1] ? -1 : 1;
  }
  if (a[2] !== b[2]) {
    return a[2] < b[2] ? -1 : 1;
  }
  return 0;
}

export type CountdownTickListener = (nowMonoMs: number) => void;

interface CountdownSubscription {
  listener: CountdownTickListener;
  getEffectiveSec?: ((nowMonoMs: number) => number | null) | undefined;
  lastNotifiedSec: number | null;
}

const tickSubscriptions = new Set<CountdownSubscription>();
let activeRafId: number | null = null;
let visibilityListenerAttached = false;

function isPageHidden(): boolean {
  return typeof document !== "undefined" && document.visibilityState === "hidden";
}

function nowMonoMsDefault(): number {
  if (typeof performance !== "undefined" && typeof performance.now === "function") {
    return performance.now();
  }
  return Date.now();
}

function cancelPendingRaf(): void {
  if (activeRafId !== null && typeof cancelAnimationFrame === "function") {
    cancelAnimationFrame(activeRafId);
  }
  activeRafId = null;
}

function notifyPhaseAlignedSubscribers(): void {
  const nowMonoMs = nowMonoMsDefault();
  for (const sub of [...tickSubscriptions]) {
    const currentSec = sub.getEffectiveSec
      ? sub.getEffectiveSec(nowMonoMs)
      : Math.floor(nowMonoMs / 1000);
    if (currentSec !== null && (sub.lastNotifiedSec === null || currentSec > sub.lastNotifiedSec)) {
      sub.lastNotifiedSec = currentSec;
      sub.listener(nowMonoMs);
    }
  }
}

function scheduleNextRaf(): void {
  if (activeRafId !== null || tickSubscriptions.size === 0 || isPageHidden()) {
    return;
  }
  if (typeof requestAnimationFrame !== "function") {
    return;
  }
  activeRafId = requestAnimationFrame(() => {
    activeRafId = null;
    if (tickSubscriptions.size === 0 || isPageHidden()) {
      return;
    }
    notifyPhaseAlignedSubscribers();
    scheduleNextRaf();
  });
}

function handleVisibilityChange(): void {
  if (isPageHidden()) {
    cancelPendingRaf();
    return;
  }
  if (tickSubscriptions.size > 0) {
    notifyPhaseAlignedSubscribers();
    scheduleNextRaf();
  }
}

function ensureVisibilityListener(): void {
  if (!visibilityListenerAttached && typeof document !== "undefined") {
    document.addEventListener("visibilitychange", handleVisibilityChange);
    visibilityListenerAttached = true;
  }
}

function cleanupVisibilityListenerIfUnused(): void {
  if (visibilityListenerAttached && tickSubscriptions.size === 0 && typeof document !== "undefined") {
    document.removeEventListener("visibilitychange", handleVisibilityChange);
    visibilityListenerAttached = false;
  }
}

/**
 * Subscribe to the shared module-level requestAnimationFrame clock hub.
 * Automatically pauses when the document is hidden and notifies each subscriber at most once per
 * phase-aligned integer effective second boundary (defaulting to monotonic seconds).
 */
export function subscribeCountdownTick(
  listener: CountdownTickListener,
  getEffectiveSec?: (nowMonoMs: number) => number | null,
): () => void {
  const initialMonoMs = nowMonoMsDefault();
  const initialSec = getEffectiveSec
    ? getEffectiveSec(initialMonoMs)
    : Math.floor(initialMonoMs / 1000);
  const sub: CountdownSubscription = {
    listener,
    getEffectiveSec,
    lastNotifiedSec: initialSec,
  };
  tickSubscriptions.add(sub);
  ensureVisibilityListener();
  scheduleNextRaf();

  return () => {
    tickSubscriptions.delete(sub);
    if (tickSubscriptions.size === 0) {
      cancelPendingRaf();
      cleanupVisibilityListenerIfUnused();
    }
  };
}

/** Reset module-level clock hub state (intended for deterministic unit tests). */
export function resetCountdownClockHubForTests(): void {
  tickSubscriptions.clear();
  cancelPendingRaf();
  cleanupVisibilityListenerIfUnused();
}

/**
 * Per-pane monotonic countdown clock state machine enforcing generation scoping,
 * session-close fencing, same-millisecond rank ordering, silent close, and reopen deduplication.
 */
export class PaneCountdownController {
  private clockSubGen = 1;
  private acceptedClock: MarketClockMetadata | null = null;
  private acceptedRank: ClockRankTuple | null = null;
  private closedSessionFenceUtc: number | null = null;
  private anchorServerMs: number | null = null;
  private anchorMonoMs: number | null = null;
  private readonly triggeredReopenKeys = new Set<string>();

  getGeneration(): number {
    return this.clockSubGen;
  }

  getClock(): MarketClockMetadata | null {
    return this.acceptedClock;
  }

  getClosedSessionFenceUtc(): number | null {
    return this.closedSessionFenceUtc;
  }

  /**
   * Increment generation and clear prior scope state (scope switches including A->B->A, WS reconnect).
   */
  bumpGeneration(): number {
    this.clockSubGen += 1;
    this.acceptedClock = null;
    this.acceptedRank = null;
    this.closedSessionFenceUtc = null;
    this.anchorServerMs = null;
    this.anchorMonoMs = null;
    this.triggeredReopenKeys.clear();
    return this.clockSubGen;
  }

  getEffectiveNowMs(nowMonoMs: number = nowMonoMsDefault()): number | null {
    if (this.anchorServerMs === null || this.anchorMonoMs === null) {
      return null;
    }
    return this.anchorServerMs + Math.max(0, nowMonoMs - this.anchorMonoMs);
  }

  getEffectiveNowSec(nowMonoMs: number = nowMonoMsDefault()): number | null {
    const effMs = this.getEffectiveNowMs(nowMonoMs);
    return effMs === null ? null : Math.floor(effMs / 1000);
  }

  getRemainingSeconds(nowMonoMs: number = nowMonoMsDefault()): number | null {
    if (
      this.acceptedClock === null ||
      !this.acceptedClock.market_open ||
      this.acceptedClock.active_bar_close_utc === null
    ) {
      return null;
    }
    const effSec = this.getEffectiveNowSec(nowMonoMs);
    if (effSec === null) {
      return null;
    }
    return Math.max(0, this.acceptedClock.active_bar_close_utc - effSec);
  }

  /**
   * Pure read-only check whether a candidate frame passes generation, rank, monotonic bar,
   * closed-session fence, and self-close invariants without mutating controller state.
   */
  private validateCandidateClock(
    rawClock: unknown,
    capturedGen: number,
  ): { incoming: MarketClockMetadata; incomingRank: ClockRankTuple; pastOwnSessionClose: boolean } | null {
    if (capturedGen !== this.clockSubGen) {
      return null;
    }
    const incoming = decodeMarketClock(rawClock);
    if (incoming === null) {
      return null;
    }

    const incomingRank = buildClockRank(incoming);
    if (this.acceptedRank !== null && compareClockRanks(incomingRank, this.acceptedRank) <= 0) {
      return null;
    }

    if (
      this.acceptedClock !== null &&
      this.acceptedClock.market_open &&
      this.acceptedClock.active_bar_open_utc !== null &&
      incoming.market_open &&
      incoming.active_bar_open_utc !== null &&
      incoming.active_bar_open_utc < this.acceptedClock.active_bar_open_utc
    ) {
      return null;
    }

    if (incoming.market_open) {
      if (this.closedSessionFenceUtc !== null) {
        const openAfterFence =
          incoming.active_bar_open_utc !== null &&
          incoming.active_bar_open_utc >= this.closedSessionFenceUtc;
        const closeAfterFence =
          incoming.session_close_utc !== null &&
          incoming.session_close_utc > this.closedSessionFenceUtc;
        if (!openAfterFence || !closeAfterFence) {
          return null;
        }
      }
      if (
        incoming.session_close_utc !== null &&
        incoming.server_now_utc >= incoming.session_close_utc
      ) {
        return { incoming, incomingRank, pastOwnSessionClose: true };
      }
    }

    return { incoming, incomingRank, pastOwnSessionClose: false };
  }

  /**
   * Read-only predicate used before cancelling reopen retries on buffered WS open frames.
   */
  canAcceptLiveOpenClock(rawClock: unknown, capturedGen: number): boolean {
    const validated = this.validateCandidateClock(rawClock, capturedGen);
    return validated !== null && validated.incoming.market_open && !validated.pastOwnSessionClose;
  }

  ingestClock(
    rawClock: unknown,
    capturedGen: number,
    nowMonoMs: number = nowMonoMsDefault()
  ): ClockIngestResult {
    const validated = this.validateCandidateClock(rawClock, capturedGen);
    if (validated === null) {
      return { accepted: false, shouldCancelReopenRetry: false };
    }
    const { incoming, incomingRank, pastOwnSessionClose } = validated;

    if (incoming.market_open) {
      // Also guard against a sample whose own server clock is already at/past session close.
      if (pastOwnSessionClose && incoming.session_close_utc !== null) {
        this.closedSessionFenceUtc =
          this.closedSessionFenceUtc === null
            ? incoming.session_close_utc
            : Math.max(this.closedSessionFenceUtc, incoming.session_close_utc);
        return { accepted: false, shouldCancelReopenRetry: false };
      }
    } else {
      const fenceCandidate =
        incoming.session_close_utc ??
        this.acceptedClock?.session_close_utc ??
        incoming.server_now_utc;
      this.closedSessionFenceUtc =
        this.closedSessionFenceUtc === null
          ? fenceCandidate
          : Math.max(this.closedSessionFenceUtc, fenceCandidate);
    }

    const prevEffMs = this.getEffectiveNowMs(nowMonoMs) ?? 0;
    this.anchorServerMs = Math.max(prevEffMs, incoming.server_now_ms);
    this.anchorMonoMs = nowMonoMs;
    this.acceptedClock = incoming;
    this.acceptedRank = incomingRank;

    return {
      accepted: true,
      shouldCancelReopenRetry: incoming.market_open,
    };
  }

  evaluateTick(nowMonoMs: number = nowMonoMsDefault()): ClockTickResult {
    if (this.acceptedClock === null) {
      return { becameClosed: false, reopenTrigger: null };
    }
    const effMs = this.getEffectiveNowMs(nowMonoMs);
    if (effMs === null) {
      return { becameClosed: false, reopenTrigger: null };
    }
    const effSec = Math.floor(effMs / 1000);
    let becameClosed = false;

    if (
      this.acceptedClock.market_open &&
      this.acceptedClock.session_close_utc !== null &&
      effSec >= this.acceptedClock.session_close_utc
    ) {
      const fence = this.acceptedClock.session_close_utc;
      this.closedSessionFenceUtc =
        this.closedSessionFenceUtc === null ? fence : Math.max(this.closedSessionFenceUtc, fence);
      this.acceptedClock = {
        ...this.acceptedClock,
        market_open: false,
        active_bar_open_utc: null,
        active_bar_close_utc: null,
      };
      this.acceptedRank = [Math.max(this.acceptedRank?.[0] ?? 0, fence * 1000), 1, -1];
      becameClosed = true;
    }

    let reopenTrigger: ClockTickResult["reopenTrigger"] = null;
    const nextOpen = this.acceptedClock.next_session_open_utc;
    if (!this.acceptedClock.market_open && nextOpen !== null && effSec >= nextOpen) {
      const reopenKey = `${this.clockSubGen}:${nextOpen}`;
      if (!this.triggeredReopenKeys.has(reopenKey)) {
        this.triggeredReopenKeys.add(reopenKey);
        reopenTrigger = {
          reopenKey,
          clockSubGen: this.clockSubGen,
          targetNextSessionOpenUtc: nextOpen,
        };
      }
    }

    return { becameClosed, reopenTrigger };
  }
}
