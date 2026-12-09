import { describe, expect, it } from "vitest";
import type { BarsQuality, OhlcvBar } from "../api/types";
import {
  computeTimeframeViewportPlan,
  formatTimeframeCoverageNote,
  resolveCoverageStatus,
  resolveLookbackDaysForTfSwitch,
  type TimeframeViewportSnapshot,
} from "./timeframeViewport";

function makeBars(startSec: number, stepSec: number, count: number): OhlcvBar[] {
  const out: OhlcvBar[] = [];
  for (let i = 0; i < count; i += 1) {
    const close = 5000 + i * 0.25;
    out.push({
      time: startSec + i * stepSec,
      open: close - 0.25,
      high: close + 0.5,
      low: close - 0.5,
      close,
      volume: 100 + i,
      is_closed: true,
    });
  }
  return out;
}

const HEALTHY_QUALITY: BarsQuality = {
  is_complete: true,
  truncated: false,
  provider_gap: false,
  quarantined_count: 0,
};

function makeSnapshot(overrides: Partial<TimeframeViewportSnapshot> = {}): TimeframeViewportSnapshot {
  return {
    scopeIdentity: "pane-1|MES|CON.F.US.MES.H26|0|live",
    sourceTimeframe: "135m",
    visibleTimeRange: { from: 1_700_000_000, to: 1_700_080_000 },
    prevBarCount: 50,
    isAtRightEdge: false,
    rightEdgeOffsetBars: 0,
    lockedVerticalTime: null,
    ...overrides,
  };
}

describe("timeframeViewport", () => {
  it("enforces strictly integral density budget while preserving fractional rightEdgeOffsetBars", () => {
    /**
     * Contract: When plotWidth=85, rightEdgeOffsetBars=2.5, bars.length=200, prevBarCount=50,
     * reservedRightSlotsInt=3, effectiveMaxBars=39, targetBarCount=39, leftIdx=161, and
     * plan.rightEdgeOffsetBars preserves 2.5 for the chart adapter.
     * Defect caught: Fractional rightEdgeOffsetBars leaking into array indices or targetBarCount.
     */
    const bars = makeBars(1_700_000_000, 300, 200);
    const snapshot = makeSnapshot({
      visibleTimeRange: { from: bars[0]!.time, to: bars[199]!.time },
      prevBarCount: 50,
      isAtRightEdge: true,
      rightEdgeOffsetBars: 2.5,
    });

    const plan = computeTimeframeViewportPlan({
      bars,
      snapshot,
      targetTf: "5m",
      plotWidth: 85,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[199]!.time + 300,
      historyLookbackDays: null,
      quality: HEALTHY_QUALITY,
    });

    expect(plan.mode).toBe("right_edge");
    expect(plan.leftCandleTime).toBe(bars[161]!.time);
    expect(plan.rightCandleTime).toBe(bars[199]!.time);
    expect(plan.rightEdgeOffsetBars).toBe(2.5);
    const leftIdx = bars.findIndex((b) => b.time === plan.leftCandleTime);
    const rightIdx = bars.findIndex((b) => b.time === plan.rightCandleTime);
    expect(Number.isInteger(leftIdx)).toBe(true);
    expect(Number.isInteger(rightIdx)).toBe(true);
    expect(rightIdx - leftIdx + 1).toBe(39);
  });

  it("handles empty, single-bar, earliest-clamp, and beyond-latest-bar modes", () => {
    /**
     * Contract: 0 bars -> noop_empty; 1 bar -> single_bar; to < bars[0].time -> clamped_earliest;
     * from > bars[last].time -> right_edge with preserved rightEdgeOffsetBars.
     * Defect caught: Out-of-bounds bar indexing or lost single-bar/edge clamping.
     */
    const snapshot = makeSnapshot({
      visibleTimeRange: { from: 1_700_000_000, to: 1_700_003_000 },
      prevBarCount: 30,
      isAtRightEdge: true,
      rightEdgeOffsetBars: 4.25,
    });

    const emptyPlan = computeTimeframeViewportPlan({
      bars: [],
      snapshot,
      targetTf: "5m",
      plotWidth: 500,
    });
    expect(emptyPlan).toEqual({
      mode: "noop_empty",
      leftCandleTime: null,
      rightCandleTime: null,
      anchorCandleTime: null,
      rightEdgeOffsetBars: 0,
      coverageStatus: "history_unavailable",
    });

    const oneBar = makeBars(1_700_000_000, 300, 1);
    const singlePlan = computeTimeframeViewportPlan({
      bars: oneBar,
      snapshot,
      targetTf: "5m",
      plotWidth: 500,
      responseStartSec: oneBar[0]!.time,
      responseEndSec: oneBar[0]!.time + 300,
      historyLookbackDays: null,
      quality: HEALTHY_QUALITY,
    });
    expect(singlePlan).toEqual({
      mode: "single_bar",
      leftCandleTime: oneBar[0]!.time,
      rightCandleTime: oneBar[0]!.time,
      anchorCandleTime: oneBar[0]!.time,
      rightEdgeOffsetBars: 4.25,
      coverageStatus: "ok",
    });

    const bars = makeBars(1_700_010_000, 300, 60);
    const earliestPlan = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: 1_700_000_000, to: 1_700_005_000 },
        prevBarCount: 25,
        isAtRightEdge: false,
      }),
      targetTf: "5m",
      plotWidth: 500,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[59]!.time + 300,
      historyLookbackDays: null,
      quality: HEALTHY_QUALITY,
    });
    expect(earliestPlan.mode).toBe("clamped_earliest");
    expect(earliestPlan.leftCandleTime).toBe(bars[0]!.time);
    expect(earliestPlan.rightCandleTime).toBe(bars[24]!.time);
    expect(earliestPlan.rightEdgeOffsetBars).toBe(0);

    const futurePlan = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: bars[59]!.time + 1000, to: bars[59]!.time + 3000 },
        prevBarCount: 25,
        isAtRightEdge: true,
        rightEdgeOffsetBars: 6,
      }),
      targetTf: "5m",
      plotWidth: 500,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[59]!.time + 4000,
      historyLookbackDays: null,
      quality: HEALTHY_QUALITY,
    });
    expect(futurePlan.mode).toBe("right_edge");
    expect(futurePlan.leftCandleTime).toBe(bars[35]!.time);
    expect(futurePlan.rightCandleTime).toBe(bars[59]!.time);
    expect(futurePlan.rightEdgeOffsetBars).toBe(6);
  });

  it("selects exact range within [20, effectiveMaxBars] and anchors with lockedVerticalTime or midpoint tie-break", () => {
    /**
     * Contract: Historical overlap with 20 <= inclusiveCount <= effectiveMaxBars yields mode="exact".
     * Outside those bounds, anchored_htf_to_ltf (> effectiveMaxBars) or anchored_ltf_to_htf (< 20)
     * centers an integral window of targetBarCount on valid lockedVerticalTime or midpoint
     * (equidistant tie -> earlier bar i - 1).
     * Defect caught: Ignored lockedVerticalTime, wrong tie-break bar, or off-by-one window length.
     */
    const bars = makeBars(1_700_000_000, 300, 120);

    // Exact historical overlap (30 bars: idx 20..49)
    const exactPlan = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: bars[20]!.time + 60, to: bars[49]!.time + 60 },
        prevBarCount: 40,
      }),
      targetTf: "5m",
      plotWidth: 600,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[119]!.time + 300,
      quality: HEALTHY_QUALITY,
    });
    expect(exactPlan.mode).toBe("exact");
    expect(exactPlan.leftCandleTime).toBe(bars[20]!.time);
    expect(exactPlan.rightCandleTime).toBe(bars[49]!.time);
    expect(exactPlan.rightEdgeOffsetBars).toBe(0);

    // HTF -> LTF overflow (> effectiveMaxBars): plotWidth=100 -> effectiveMaxBars=50, targetBarCount=30
    // Midpoint falls equidistant between bar[50] and bar[51] -> tie resolves to earlier bar[50].
    const equidistantMid = (bars[50]!.time + bars[51]!.time) / 2;
    const htfToLtf = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: equidistantMid - 30_000, to: equidistantMid + 30_000 },
        prevBarCount: 30,
        lockedVerticalTime: null,
      }),
      targetTf: "5m",
      plotWidth: 100,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[119]!.time + 300,
      quality: HEALTHY_QUALITY,
    });
    expect(htfToLtf.mode).toBe("anchored_htf_to_ltf");
    expect(htfToLtf.anchorCandleTime).toBe(bars[50]!.time);
    expect(htfToLtf.leftCandleTime).toBe(bars[36]!.time);
    expect(htfToLtf.rightCandleTime).toBe(bars[65]!.time);

    // LTF -> HTF (< 20 bars) with lockedVerticalTime inside [from, to]
    const ltfToHtfLocked = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: bars[40]!.time, to: bars[45]!.time },
        prevBarCount: 24,
        lockedVerticalTime: bars[41]!.time,
      }),
      targetTf: "5m",
      plotWidth: 600,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[119]!.time + 300,
      quality: HEALTHY_QUALITY,
    });
    expect(ltfToHtfLocked.mode).toBe("anchored_ltf_to_htf");
    expect(ltfToHtfLocked.anchorCandleTime).toBe(bars[41]!.time);
    expect(ltfToHtfLocked.leftCandleTime).toBe(bars[30]!.time);
    expect(ltfToHtfLocked.rightCandleTime).toBe(bars[53]!.time);

    // Out-of-range lockedVerticalTime is ignored in favor of midpoint
    const ignoredLock = computeTimeframeViewportPlan({
      bars,
      snapshot: makeSnapshot({
        visibleTimeRange: { from: bars[80]!.time, to: bars[84]!.time },
        prevBarCount: 20,
        lockedVerticalTime: bars[10]!.time,
      }),
      targetTf: "5m",
      plotWidth: 600,
      responseStartSec: bars[0]!.time,
      responseEndSec: bars[119]!.time + 300,
      quality: HEALTHY_QUALITY,
    });
    expect(ignoredLock.anchorCandleTime).toBe(bars[82]!.time);
    expect(ignoredLock.leftCandleTime).toBe(bars[73]!.time);
    expect(ignoredLock.rightCandleTime).toBe(bars[92]!.time);
  });

  it("attributes two-sided coverage truthfully across all 14 contract cases", () => {
    /**
     * Contract: Left-side unpadded hard-cap -> cap_reached; 13d 1m hitting 12d history -> history_unavailable;
     * explicit lookback limit -> lookback_limit; degraded right-side overlap [750,900], [850,900],
     * [750,1100], [850,1100] -> history_unavailable; wholly future [1050,1100] & healthy tail -> ok;
     * unknown quality non-right-edge strictly after lastBarCloseEstimate -> history_unavailable.
     * Defect caught: Misattributing history gaps as caps, or flagging healthy closed/future tails as errors.
     */
    const degradedQuality: BarsQuality = {
      is_complete: false,
      truncated: false,
      provider_gap: true,
      quarantined_count: 0,
    };
    const rightBars = makeBars(700, 5, 21); // last bar time = 800, lastBarCloseEstimate = 805
    expect(rightBars[rightBars.length - 1]!.time).toBe(800);

    const cases: Array<{
      name: string;
      status: ReturnType<typeof resolveCoverageStatus>;
      expected: ReturnType<typeof resolveCoverageStatus>;
    }> = [
      {
        name: "1. empty bars",
        status: resolveCoverageStatus({
          bars: [],
          reviewedFromSec: 700,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: HEALTHY_QUALITY,
        }),
        expected: "history_unavailable",
      },
      {
        name: "2. unpadded 1m hard cap (15d ago > 14d cap)",
        status: resolveCoverageStatus({
          bars: makeBars(1_700_000_000 - 14 * 86400, 60, 100),
          reviewedFromSec: 1_700_000_000 - 15 * 86400,
          reviewedToSec: 1_700_000_000 - 14 * 86400,
          isAtRightEdge: false,
          responseStartSec: 1_700_000_000 - 14 * 86400,
          responseEndSec: 1_700_000_000,
          targetTf: "1m",
          historyLookbackDays: null,
          quality: HEALTHY_QUALITY,
        }),
        expected: "cap_reached",
      },
      {
        name: "3. 13d 1m selection hitting 12d available history (not cap)",
        status: resolveCoverageStatus({
          bars: makeBars(1_700_000_000 - 12 * 86400, 60, 100),
          reviewedFromSec: 1_700_000_000 - 13 * 86400,
          reviewedToSec: 1_700_000_000 - 12 * 86400,
          isAtRightEdge: false,
          responseStartSec: 1_700_000_000 - 14 * 86400,
          responseEndSec: 1_700_000_000,
          targetTf: "1m",
          historyLookbackDays: null,
          quality: HEALTHY_QUALITY,
        }),
        expected: "history_unavailable",
      },
      {
        name: "4. explicit 7d lookback limit",
        status: resolveCoverageStatus({
          bars: makeBars(1_700_000_000 - 7 * 86400, 300, 100),
          reviewedFromSec: 1_700_000_000 - 10 * 86400,
          reviewedToSec: 1_700_000_000 - 7 * 86400,
          isAtRightEdge: false,
          responseStartSec: 1_700_000_000 - 7 * 86400,
          responseEndSec: 1_700_000_000,
          targetTf: "5m",
          historyLookbackDays: 7,
          quality: HEALTHY_QUALITY,
        }),
        expected: "lookback_limit",
      },
      {
        name: "5. explicit 7d lookback but backend returned only 4d",
        status: resolveCoverageStatus({
          bars: makeBars(1_700_000_000 - 4 * 86400, 300, 100),
          reviewedFromSec: 1_700_000_000 - 6 * 86400,
          reviewedToSec: 1_700_000_000 - 4 * 86400,
          isAtRightEdge: false,
          responseStartSec: 1_700_000_000 - 7 * 86400,
          responseEndSec: 1_700_000_000,
          targetTf: "5m",
          historyLookbackDays: 7,
          quality: HEALTHY_QUALITY,
        }),
        expected: "history_unavailable",
      },
      {
        name: "6. degraded right [750, 900]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 750,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: degradedQuality,
        }),
        expected: "history_unavailable",
      },
      {
        name: "7. degraded right [850, 900]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 850,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: degradedQuality,
        }),
        expected: "history_unavailable",
      },
      {
        name: "8. degraded straddling right [750, 1100]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 750,
          reviewedToSec: 1100,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: degradedQuality,
        }),
        expected: "history_unavailable",
      },
      {
        name: "9. degraded straddling right [850, 1100]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 850,
          reviewedToSec: 1100,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: degradedQuality,
        }),
        expected: "history_unavailable",
      },
      {
        name: "10. degraded wholly future [1050, 1100]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 1050,
          reviewedToSec: 1100,
          isAtRightEdge: true,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: degradedQuality,
        }),
        expected: "ok",
      },
      {
        name: "11. healthy closed CME Globex session tail [850, 900]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 850,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: HEALTHY_QUALITY,
        }),
        expected: "ok",
      },
      {
        name: "12. unknown quality non-right-edge past lastBarCloseEstimate [850, 900]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 850,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: null,
        }),
        expected: "history_unavailable",
      },
      {
        name: "13. unknown quality right-edge tail [750, 900]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 750,
          reviewedToSec: 900,
          isAtRightEdge: true,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: null,
        }),
        expected: "ok",
      },
      {
        name: "14. healthy fully covered historical window [710, 790]",
        status: resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 710,
          reviewedToSec: 790,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: HEALTHY_QUALITY,
        }),
        expected: "ok",
      },
    ];

    for (const c of cases) {
      expect(c.status, c.name).toBe(c.expected);
    }

    expect(formatTimeframeCoverageNote("cap_reached", "1m", null, rightBars, 0)).toBe("14d cap");
    expect(formatTimeframeCoverageNote("lookback_limit", "5m", 7, rightBars, 0)).toBe("7d limit");
    expect(formatTimeframeCoverageNote("history_unavailable", "5m", null, rightBars, 500)).toBe(
      "earliest available",
    );
    expect(formatTimeframeCoverageNote("history_unavailable", "5m", null, rightBars, 850)).toBe(
      "history gap",
    );
    expect(formatTimeframeCoverageNote("ok", "5m", null, rightBars, 750)).toBeNull();
  });

  it("treats provider_gap, incomplete, and truncated quality flags independently as degraded right-edge tails", () => {
    /**
     * Contract: Each individual quality degradation flag (provider_gap=true, is_complete=false,
     * truncated=true) independently marks an overlapping right-edge tail as history_unavailable
     * while leaving wholly future windows [1050, 1100] as ok.
     * Defect caught: Degraded check accidentally requiring multiple flags simultaneously.
     */
    const rightBars = makeBars(700, 5, 21);
    const degradedVariants: Array<{ label: string; quality: BarsQuality }> = [
      { label: "provider_gap only", quality: { ...HEALTHY_QUALITY, provider_gap: true } },
      { label: "is_complete=false only", quality: { ...HEALTHY_QUALITY, is_complete: false } },
      { label: "truncated only", quality: { ...HEALTHY_QUALITY, truncated: true } },
    ];

    for (const variant of degradedVariants) {
      expect(
        resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 750,
          reviewedToSec: 900,
          isAtRightEdge: false,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: variant.quality,
        }),
        `${variant.label} overlapping tail`,
      ).toBe("history_unavailable");

      expect(
        resolveCoverageStatus({
          bars: rightBars,
          reviewedFromSec: 1050,
          reviewedToSec: 1100,
          isAtRightEdge: true,
          responseStartSec: 700,
          responseEndSec: 1000,
          targetTf: "5m",
          targetTfSec: 5,
          historyLookbackDays: null,
          quality: variant.quality,
        }),
        `${variant.label} wholly future tail`,
      ).toBe("ok");
    }
  });

  it("expands Auto lookback with +2d pad and per-TF cap while keeping explicit lookback a hard ceiling", () => {
    /**
     * Contract: In Auto mode, switching to 5m with reviewed range 30d ago expands days to 32
     * (clamped at 45 for 5m, 14 for 1m, 180 for >=15m); recent ranges keep effectiveLookbackDays
     * unchanged; explicit historyLookbackDays never expands.
     * Defect caught: Missing +2d Auto expansion or overriding user's explicit lookback ceiling.
     */
    const nowSec = 1_700_000_000;
    const snap30d = makeSnapshot({
      visibleTimeRange: { from: nowSec - 30 * 86400, to: nowSec - 29 * 86400 },
    });
    expect(resolveLookbackDaysForTfSwitch("5m", null, undefined, snap30d, nowSec)).toBe(32);

    const snap60d = makeSnapshot({
      visibleTimeRange: { from: nowSec - 60 * 86400, to: nowSec - 59 * 86400 },
    });
    expect(resolveLookbackDaysForTfSwitch("5m", null, undefined, snap60d, nowSec)).toBe(45);
    expect(resolveLookbackDaysForTfSwitch("1m", null, undefined, snap60d, nowSec)).toBe(14);

    const snap5d = makeSnapshot({
      visibleTimeRange: { from: nowSec - 5 * 86400, to: nowSec - 4 * 86400 },
    });
    expect(resolveLookbackDaysForTfSwitch("5m", null, undefined, snap5d, nowSec)).toBeUndefined();
    expect(resolveLookbackDaysForTfSwitch("15m", null, 90, snap5d, nowSec)).toBe(90);

    // Explicit lookback is a hard ceiling
    expect(resolveLookbackDaysForTfSwitch("5m", 7, 7, snap30d, nowSec)).toBe(7);
    expect(resolveLookbackDaysForTfSwitch("5m", null, undefined, null, nowSec)).toBeUndefined();
  });
});
