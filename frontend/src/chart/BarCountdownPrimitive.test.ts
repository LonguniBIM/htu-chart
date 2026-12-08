// @vitest-environment jsdom
import type { ISeriesApi, SeriesAttachedParameter, SeriesType, Time } from "lightweight-charts";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { OhlcvBar } from "../api/types";
import { BarCountdownPrimitive } from "./BarCountdownPrimitive";
import {
  PaneCountdownController,
  decodeMarketClock,
  formatCountdownDuration,
  resetCountdownClockHubForTests,
  shouldShowCountdownBadge,
  subscribeCountdownTick,
} from "./countdownClock";

function makeBar(time: number, open = 5000, close = 5002): OhlcvBar {
  return {
    time,
    open,
    high: Math.max(open, close) + 1,
    low: Math.min(open, close) - 1,
    close,
    volume: 100,
    is_closed: false,
  };
}

function makeFakeSeries(options?: {
  coord?: number | null;
  formattedPrice?: string;
}): ISeriesApi<SeriesType, Time> {
  const coord = options?.coord === undefined ? 120 : options.coord;
  const formattedPrice = options?.formattedPrice ?? "5,002.00";
  return {
    priceToCoordinate: vi.fn(() => coord),
    priceFormatter: vi.fn(() => ({
      format: vi.fn(() => formattedPrice),
    })),
  } as unknown as ISeriesApi<SeriesType, Time>;
}

describe("WP1 countdownClock and BarCountdownPrimitive", () => {
  afterEach(() => {
    resetCountdownClockHubForTests();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
  });

  it("formats MM:SS below 1h and H:MM:SS at or above 1h without degrading >= 1h", () => {
    /**
     * Contract (WP1 / DR-002): formatCountdownDuration formats < 3600s as MM:SS and >= 3600s as H:MM:SS.
     * Defect caught: Degrading 405m (6:45:00) or >= 1h countdowns to 405:00 or 60:00 MM:SS.
     */
    expect(formatCountdownDuration(-5)).toBe("00:00");
    expect(formatCountdownDuration(0)).toBe("00:00");
    expect(formatCountdownDuration(299)).toBe("04:59");
    expect(formatCountdownDuration(3599)).toBe("59:59");
    expect(formatCountdownDuration(3600)).toBe("1:00:00");
    expect(formatCountdownDuration(24300)).toBe("6:45:00");
  });

  it("validates clock metadata strictly and drops malformed payloads", () => {
    /**
     * Contract (WP1 / DR-001): decodeMarketClock enforces server_now_ms bounds,
     * server_now_utc floor match, open interval ordering, and null bar fields when closed.
     * Defect caught: Accepting synthetic/corrupt clock payloads with mismatched seconds or inverted bounds.
     */
    expect(
      decodeMarketClock({
        server_now_utc: 1765200000,
        server_now_ms: 1765200000125,
        market_open: true,
        active_bar_open_utc: 1765191900,
        active_bar_close_utc: 1765200000,
        session_close_utc: 1765231200,
        next_session_open_utc: 1765234800,
      }),
    ).toEqual({
      server_now_utc: 1765200000,
      server_now_ms: 1765200000125,
      market_open: true,
      active_bar_open_utc: 1765191900,
      active_bar_close_utc: 1765200000,
      session_close_utc: 1765231200,
      next_session_open_utc: 1765234800,
    });

    // Bad server_now_ms (< 2000-01-01)
    expect(
      decodeMarketClock({
        server_now_utc: 1000,
        server_now_ms: 1000100,
        market_open: false,
        active_bar_open_utc: null,
        active_bar_close_utc: null,
        session_close_utc: null,
        next_session_open_utc: 1765234800,
      }),
    ).toBeNull();

    // Open bar close exceeds session_close_utc
    expect(
      decodeMarketClock({
        server_now_utc: 1765200000,
        server_now_ms: 1765200000125,
        market_open: true,
        active_bar_open_utc: 1765191900,
        active_bar_close_utc: 1765232000,
        session_close_utc: 1765231200,
        next_session_open_utc: 1765234800,
      }),
    ).toBeNull();

    // Closed clock with non-null active bar fields rejected
    expect(
      decodeMarketClock({
        server_now_utc: 1765200000,
        server_now_ms: 1765200000125,
        market_open: false,
        active_bar_open_utc: 1765191900,
        active_bar_close_utc: null,
        session_close_utc: 1765231200,
        next_session_open_utc: 1765234800,
      }),
    ).toBeNull();
  });

  it("enforces same-ms rank tie-break, closedSessionFenceUtc, clockSubGen, silent close, and deduplicated reopen", () => {
    /**
     * Contract (WP1 / DR-001): Closed outranks open at identical timestamps; closedSessionFenceUtc
     * blocks stale/recovered open updates from reviving expired sessions; clockSubGen isolates A->B->A
     * and reconnects; silent close triggers at session_close_utc and reopen triggers once per
     * (clockSubGen, next_session_open_utc).
     * Defect caught: Late/recovered open frames reviving a closed countdown or duplicate reopen fetches.
     */
    const ctrl = new PaneCountdownController();
    const gen1 = ctrl.getGeneration();

    const sessionClose = 1765231200; // 17:00 ET
    const nextOpen = 1765234800; // 18:00 ET
    const bar4Open = 1765221300; // 14:15 ET (shortened 4th 405m bar -> 17:00 ET)

    // Same-ms rank Order A (closed -> open): closed outranks open
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 10,
          server_now_ms: (sessionClose - 10) * 1000,
          market_open: false,
          active_bar_open_utc: null,
          active_bar_close_utc: null,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen1,
        1000,
      ).accepted,
    ).toBe(true);
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 10,
          server_now_ms: (sessionClose - 10) * 1000,
          market_open: true,
          active_bar_open_utc: bar4Open,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen1,
        1005,
      ).accepted,
    ).toBe(false);
    expect(ctrl.getClock()?.market_open).toBe(false);

    // Same-ms rank Order B (open -> closed on fresh generation): closed outranks open independently of fence
    const gen1b = ctrl.bumpGeneration();
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 10,
          server_now_ms: (sessionClose - 10) * 1000,
          market_open: true,
          active_bar_open_utc: bar4Open,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen1b,
        1010,
      ).accepted,
    ).toBe(true);
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 10,
          server_now_ms: (sessionClose - 10) * 1000,
          market_open: false,
          active_bar_open_utc: null,
          active_bar_close_utc: null,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen1b,
        1012,
      ).accepted,
    ).toBe(true);
    expect(ctrl.getClock()?.market_open).toBe(false);

    // Bump gen (A -> B -> A) rejects stale gen1 sample
    const gen2 = ctrl.bumpGeneration();
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 60,
          server_now_ms: (sessionClose - 60) * 1000,
          market_open: true,
          active_bar_open_utc: bar4Open,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen1,
        2000,
      ).accepted,
    ).toBe(false);

    // Accept shortened 4th 405m bar on gen2 (remaining = 60s, clamped to 17:00 ET)
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 60,
          server_now_ms: (sessionClose - 60) * 1000,
          market_open: true,
          active_bar_open_utc: bar4Open,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen2,
        2000,
      ).accepted,
    ).toBe(true);
    expect(ctrl.getRemainingSeconds(2000)).toBe(60);

    // Silent close at effectiveNowSec >= session_close_utc (60_000ms later)
    const closeTick = ctrl.evaluateTick(62000);
    expect(closeTick.becameClosed).toBe(true);
    expect(closeTick.reopenTrigger).toBeNull();
    expect(ctrl.getClock()?.market_open).toBe(false);
    expect(ctrl.getClosedSessionFenceUtc()).toBe(sessionClose);

    // Open frame from expired session (even with server_now_utc < sessionClose and higher server_now_ms)
    // is blocked specifically by closedSessionFenceUtc because active_bar_open_utc < fence.
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 5,
          server_now_ms: (sessionClose - 5) * 1000,
          market_open: true,
          active_bar_open_utc: bar4Open - 900,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: nextOpen,
        },
        gen2,
        67000,
      ).accepted,
    ).toBe(false);

    // Crossing next_session_open_utc emits exactly ONE reopen trigger for (gen2, nextOpen)
    const reopenMonoMs = 2000 + (nextOpen - (sessionClose - 60)) * 1000;
    const reopenTick1 = ctrl.evaluateTick(reopenMonoMs);
    expect(reopenTick1.reopenTrigger).toEqual({
      reopenKey: `${gen2}:${nextOpen}`,
      clockSubGen: gen2,
      targetNextSessionOpenUtc: nextOpen,
    });
    const reopenTick2 = ctrl.evaluateTick(reopenMonoMs + 1000);
    expect(reopenTick2.reopenTrigger).toBeNull();

    // New session frame past closedSessionFenceUtc accepted and cancels pending reopen retry
    const nextSessionRes = ctrl.ingestClock(
      {
        server_now_utc: nextOpen + 1,
        server_now_ms: (nextOpen + 1) * 1000,
        market_open: true,
        active_bar_open_utc: nextOpen,
        active_bar_close_utc: nextOpen + 24300,
        session_close_utc: nextOpen + 82800,
        next_session_open_utc: nextOpen + 86400,
      },
      gen2,
      reopenMonoMs + 1500,
    );
    expect(nextSessionRes).toEqual({ accepted: true, shouldCancelReopenRetry: true });
    expect(ctrl.getRemainingSeconds(reopenMonoMs + 1500)).toBe(24299);
  });

  it("pauses rAF clock hub when hidden and notifies at most once per integer second boundary", () => {
    /**
     * Contract (WP1 / SLOP-002): Shared requestAnimationFrame hub stops scheduling while document
     * is hidden and emits at most one notification per integer second transition.
     * Defect caught: Per-pane timers or 60fps redundant primitive redraws.
     */
    let monoMs = 100;
    vi.spyOn(performance, "now").mockImplementation(() => monoMs);
    const rafCallbacks: Array<{ id: number; cb: FrameRequestCallback }> = [];
    let nextId = 1;
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      const id = nextId++;
      rafCallbacks.push({ id, cb });
      return id;
    });
    const cancelSpy = vi.fn((id: number) => {
      const idx = rafCallbacks.findIndex((entry) => entry.id === id);
      if (idx >= 0) {
        rafCallbacks.splice(idx, 1);
      }
    });
    vi.stubGlobal("cancelAnimationFrame", cancelSpy);

    const listener = vi.fn();
    const unsub = subscribeCountdownTick(listener);
    expect(rafCallbacks).toHaveLength(1);

    // Same second (0.5s) -> no notify, next rAF scheduled
    monoMs = 500;
    rafCallbacks.shift()!.cb(monoMs);
    expect(listener).not.toHaveBeenCalled();
    expect(rafCallbacks).toHaveLength(1);

    // Crosses 1s boundary (1000ms) -> notifies once
    monoMs = 1000;
    rafCallbacks.shift()!.cb(monoMs);
    expect(listener).toHaveBeenCalledTimes(1);

    // Second frame within same second (1500ms) -> no notify
    monoMs = 1500;
    rafCallbacks.shift()!.cb(monoMs);
    expect(listener).toHaveBeenCalledTimes(1);

    // Hide page -> cancels active rAF immediately
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "hidden",
    });
    document.dispatchEvent(new Event("visibilitychange"));
    expect(cancelSpy).toHaveBeenCalled();
    expect(rafCallbacks).toHaveLength(0);

    // Resume visibility at 3100ms -> catches up once and resumes rAF loop
    monoMs = 3100;
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
    document.dispatchEvent(new Event("visibilitychange"));
    expect(listener).toHaveBeenCalledTimes(2);
    expect(rafCallbacks).toHaveLength(1);

    unsub();
  });

  it("triggers phase-aligned session_close_utc transition within the same monotonic second (P1-006)", () => {
    /**
     * Contract (WP1 / P1-006): When server_now_ms and performance.now() are out of phase
     * (e.g. mono=100ms with 500ms left to session_close_utc), advancing to mono=650ms inside
     * the same monotonic second 0 fires the phase-aligned callback and flips market_open=false immediately.
     * Defect caught: Waiting up to ~999ms past session_close_utc for Math.floor(mono/1000) to increment.
     */
    let monoMs = 100;
    vi.spyOn(performance, "now").mockImplementation(() => monoMs);
    const rafQueue: FrameRequestCallback[] = [];
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      rafQueue.push(cb);
      return rafQueue.length;
    });
    vi.stubGlobal("cancelAnimationFrame", vi.fn());

    const ctrl = new PaneCountdownController();
    const gen = ctrl.getGeneration();
    const sessionClose = 1765231200;
    expect(
      ctrl.ingestClock(
        {
          server_now_utc: sessionClose - 1,
          server_now_ms: (sessionClose - 1) * 1000 + 500,
          market_open: true,
          active_bar_open_utc: sessionClose - 900,
          active_bar_close_utc: sessionClose,
          session_close_utc: sessionClose,
          next_session_open_utc: sessionClose + 3600,
        },
        gen,
        100,
      ).accepted,
    ).toBe(true);

    const onFrame = vi.fn((frameMonoMs: number) => {
      ctrl.evaluateTick(frameMonoMs);
    });
    const unsub = subscribeCountdownTick(onFrame, (m) => ctrl.getEffectiveNowSec(m));

    // At mono=550ms (effective ...999.95s < sessionClose): no redundant tick, still open
    monoMs = 550;
    rafQueue.shift()!(monoMs);
    expect(onFrame).not.toHaveBeenCalled();
    expect(ctrl.getClock()?.market_open).toBe(true);

    // At mono=650ms (still monotonic second 0, but effective ...200.05s >= sessionClose): flips immediately!
    monoMs = 650;
    rafQueue.shift()!(monoMs);
    expect(onFrame).toHaveBeenCalledTimes(1);
    expect(ctrl.getClock()?.market_open).toBe(false);

    unsub();
  });

  it("shares shouldShowCountdownBadge mutual exclusion and paints two-line H:MM:SS pill on price axis", () => {
    /**
     * Contract (WP1 / DR-002): BarCountdownPrimitive paints top formatted price + bottom countdown
     * with zOrder='top' and flips visibility identically with shouldShowCountdownBadge().
     * Defect caught: Overlapping native and custom price labels or both vanishing under Replay/off-scale/toggle.
     */
    expect(
      shouldShowCountdownBadge({
        showCountdown: true,
        lastPriceLabelVisible: true,
        replayActive: false,
        marketOpen: true,
        activeBarOpenUtc: 1000,
        latestBarTime: 1000,
        hasValidPriceCoordinate: true,
      }),
    ).toBe(true);
    expect(
      shouldShowCountdownBadge({
        showCountdown: true,
        lastPriceLabelVisible: false,
        replayActive: false,
        marketOpen: true,
        activeBarOpenUtc: 1000,
        latestBarTime: 1000,
        hasValidPriceCoordinate: true,
      }),
    ).toBe(false);

    const onVisibilityChange = vi.fn();
    const prim = new BarCountdownPrimitive(onVisibilityChange);
    const requestUpdate = vi.fn();
    const series = makeFakeSeries({ coord: 140, formattedPrice: "5,952.50" });
    prim.attached({
      series,
      requestUpdate,
    } as unknown as SeriesAttachedParameter<Time, SeriesType>);

    prim.setData({
      showCountdown: true,
      lastPriceLabelVisible: true,
      replayActive: false,
      marketOpen: true,
      activeBarOpenUtc: 1765191900,
      latestBar: makeBar(1765191900, 5950, 5952.5),
      remainingSeconds: 24300,
      upColor: "#26a69a",
      downColor: "#ef5350",
    });

    expect(prim.isBadgeVisible()).toBe(true);
    expect(onVisibilityChange).toHaveBeenLastCalledWith(true);
    expect(prim.getViewData()).toEqual({
      y: 140,
      priceText: "5,952.50",
      countdownText: "6:45:00",
      backgroundColor: "#26a69a",
      textColor: "#ffffff",
    });

    const views = prim.priceAxisPaneViews();
    expect(views).toHaveLength(1);
    expect(views[0]?.zOrder?.()).toBe("top");

    const fillText = vi.fn();
    const fillRect = vi.fn();
    const fakeCtx = {
      save: vi.fn(),
      restore: vi.fn(),
      fillRect,
      fillText,
      fillStyle: "",
      textAlign: "",
      textBaseline: "",
      font: "",
    };
    views[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (fn: (scope: { context: unknown; mediaSize: { width: number; height: number } }) => void) => {
        fn({ context: fakeCtx, mediaSize: { width: 68, height: 300 } });
      },
    } as unknown as Parameters<NonNullable<ReturnType<typeof views[0]["renderer"]>>["draw"]>[0]);
    expect(fillRect).toHaveBeenCalledTimes(1);
    expect(fillText).toHaveBeenNthCalledWith(1, "5,952.50", 34, expect.any(Number));
    expect(fillText).toHaveBeenNthCalledWith(2, "6:45:00", 34, expect.any(Number));

    // Replay active -> hides custom badge and notifies false
    prim.setData({
      showCountdown: true,
      lastPriceLabelVisible: true,
      replayActive: true,
      marketOpen: true,
      activeBarOpenUtc: 1765191900,
      latestBar: makeBar(1765191900, 5950, 5952.5),
      remainingSeconds: 24300,
      upColor: "#26a69a",
      downColor: "#ef5350",
    });
    expect(prim.isBadgeVisible()).toBe(false);
    expect(onVisibilityChange).toHaveBeenLastCalledWith(false);
  });

  it("colors badge using prevClose when colorBarsOnPrevClose is enabled", () => {
    const prim = new BarCountdownPrimitive();
    const requestUpdate = vi.fn();
    const series = makeFakeSeries({ coord: 140, formattedPrice: "101.00" });
    prim.attached({
      series,
      requestUpdate,
    } as unknown as SeriesAttachedParameter<Time, SeriesType>);

    // Bullish vs open (101 >= 100), but bearish vs prevClose (101 < 102) -> downColor
    prim.setData({
      showCountdown: true,
      lastPriceLabelVisible: true,
      replayActive: false,
      marketOpen: true,
      activeBarOpenUtc: 1765191900,
      latestBar: makeBar(1765191900, 100, 101),
      prevClose: 102,
      colorBarsOnPrevClose: true,
      remainingSeconds: 120,
      upColor: "#26a69a",
      downColor: "#ef5350",
    });

    expect(prim.isBadgeVisible()).toBe(true);
    expect(prim.getViewData()?.backgroundColor).toBe("#ef5350");
  });
});
