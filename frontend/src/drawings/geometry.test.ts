import type { Coordinate, Logical, Time } from "lightweight-charts";
import { describe, expect, it } from "vitest";
import type { OhlcvBar } from "../api/types";
import {
  RECTANGLE_CORNER_END_X_START_Y,
  RECTANGLE_CORNER_START_X_END_Y,
  applyDrawingHandleDrag,
  clampPositionAnchors,
  computeFvgMidpoint,
  computeMeasureMetrics,
  computePositionMetrics,
  constrainPointTo45Deg,
  getDrawingHandleAnchors,
  hitTestAnchorHandle,
  hitTestDrawing,
  snapPriceToTick,
  snapTimeToCandle,
  snapToNearestOhlc,
  timeToX,
  xToTime,
  type ProjectedDrawingGeometry,
  type TimeScaleCoordinateApi,
} from "./geometry";
import { INSTRUMENT_SPECS, type DrawingRecord } from "./types";

function makeBar(time: number, open: number, high: number, low: number, close: number): OhlcvBar {
  return { time, open, high, low, close, volume: 100, is_closed: true };
}

function makeFakeTimeScale(
  bars: readonly OhlcvBar[],
  pxPerBar = 10,
  originX = 100,
  snapMode: "continuous" | "round" | "ceil" | "floor" = "continuous",
): TimeScaleCoordinateApi {
  const indexByTime = new Map<number, number>();
  bars.forEach((b, i) => indexByTime.set(b.time, i));
  return {
    timeToCoordinate: (time) => {
      const idx = typeof time === "number" ? indexByTime.get(time) : undefined;
      return idx !== undefined ? ((originX + idx * pxPerBar) as Coordinate) : null;
    },
    coordinateToTime: (x) => {
      const logical = (x - originX) / pxPerBar;
      const rounded = Math.round(logical);
      if (rounded >= 0 && rounded < bars.length && Math.abs(logical - rounded) < 0.45) {
        return bars[rounded]!.time as never;
      }
      return null;
    },
    logicalToCoordinate: (logical) => (originX + Number(logical) * pxPerBar) as Coordinate,
    coordinateToLogical: (x) => {
      const raw = (x - originX) / pxPerBar;
      if (snapMode === "round") {
        return Math.round(raw) as Logical;
      }
      if (snapMode === "ceil") {
        return Math.ceil(raw) as Logical;
      }
      if (snapMode === "floor") {
        return Math.floor(raw) as Logical;
      }
      return raw as Logical;
    },
  };
}

describe("drawing geometry and domain math (Phase 4 Part 2)", () => {
  it("snaps prices cleanly to CME tick sizes across MES/MNQ/MYM/MGC without float drift", () => {
    /**
     * Contract: snapPriceToTick rounds raw prices to exact multiples of instrument tickSize
     * without IEEE-754 floating-point artifacts.
     * Defect caught: Off-tick drawing prices or 2400.3000000000002 precision drift on MGC/MES.
     */
    expect(snapPriceToTick(5000.14, INSTRUMENT_SPECS.MES.tickSize)).toBe(5000.25);
    expect(snapPriceToTick(5000.12, INSTRUMENT_SPECS.MES.tickSize)).toBe(5000.0);
    expect(snapPriceToTick(18250.37, INSTRUMENT_SPECS.MNQ.tickSize)).toBe(18250.25);
    expect(snapPriceToTick(42111.6, INSTRUMENT_SPECS.MYM.tickSize)).toBe(42112);
    expect(snapPriceToTick(2400.34, INSTRUMENT_SPECS.MGC.tickSize)).toBe(2400.3);
  });

  it("snaps Magnet Mode coordinates to nearest bar timestamp and closest OHLC price", () => {
    /**
     * Contract: snapToNearestOhlc selects the nearest bar by time and the closest price
     * among [open, high, low, close].
     * Defect caught: Magnet Mode snapping to raw pointer time or ignoring bar high/low wicks.
     */
    const bars = [
      makeBar(1700000000, 5000, 5008, 4996, 5005),
      makeBar(1700000300, 5005, 5015, 5001, 5010),
    ];
    expect(snapToNearestOhlc(1700000100, 5007.2, bars)).toEqual({
      time: 1700000000,
      price: 5008,
    });
    expect(snapToNearestOhlc(1700000280, 5001.4, bars)).toEqual({
      time: 1700000300,
      price: 5001,
    });
  });

  it("interpolates timeToX between higher-timeframe bars and extrapolates into future margin", () => {
    /**
     * Contract: timeToX/xToTime handle exact bar timestamps, timestamps strictly between
     * higher-timeframe bars via logicalToCoordinate, and timestamps in the right-hand future margin.
     * Defect caught: Drawings disappearing on TF switch (e.g. 5m -> 1h) or failing in future margin.
     */
    const bars1h = [
      makeBar(1700000000, 5000, 5010, 4995, 5005),
      makeBar(1700003600, 5005, 5015, 5000, 5012),
    ];
    const timeScale = makeFakeTimeScale(bars1h, 40, 100);

    // Exact bar
    expect(timeToX(1700000000, timeScale, bars1h, 3600)).toBe(100);
    // 25% between 1h bars (15m offset = +900s) -> logical 0.25 -> x = 110
    const betweenX = timeToX(1700000900, timeScale, bars1h, 3600);
    expect(betweenX).toBe(110);
    // Exact round-trip timeToX -> xToTime -> timeToX even when coordinateToTime snaps to nearest bar
    const roundTrippedTime = xToTime(betweenX!, timeScale, bars1h, 3600);
    expect(roundTrippedTime).toBe(1700000900);
    expect(timeToX(roundTrippedTime!, timeScale, bars1h, 3600)).toBe(110);

    // Larger bar gap (e.g. weekend gap of 72h = 259200s): midpoint interpolates cleanly
    const gapBars = [
      makeBar(1700000000, 5000, 5010, 4995, 5005),
      makeBar(1700259200, 5005, 5015, 5000, 5012),
    ];
    const gapScale = makeFakeTimeScale(gapBars, 40, 100);
    const gapMidX = timeToX(1700129600, gapScale, gapBars, 3600);
    expect(gapMidX).toBe(120);
    expect(xToTime(gapMidX!, gapScale, gapBars, 3600)).toBe(1700129600);

    // 2 bars into future margin (+7200s after last bar) -> logical 1 + 2 = 3 -> x = 220
    expect(timeToX(1700010800, timeScale, bars1h, 3600)).toBe(220);
    // Round-trip xToTime from future margin
    expect(xToTime(220, timeScale, bars1h, 3600)).toBe(1700010800);

    // Lightweight Charts v5 snapped integer coordinateToLogical (round/ceil/floor) still recovers continuous fractional time
    for (const snapMode of ["round", "ceil", "floor"] as const) {
      const snappedScale = makeFakeTimeScale(bars1h, 40, 100, snapMode);
      expect(timeToX(1700000900, snappedScale, bars1h, 3600)).toBe(110);
      expect(xToTime(110, snappedScale, bars1h, 3600)).toBe(1700000900);
      expect(timeToX(1700000900, snappedScale, bars1h, 3600)).toBe(110);

      // Fractional future whitespace (logical 3.25 => x = 230 => 1700011700)
      expect(xToTime(230, snappedScale, bars1h, 3600)).toBe(1700011700);
      expect(timeToX(1700011700, snappedScale, bars1h, 3600)).toBe(230);
    }
  });

  it("computes exact 50% FVG midpoint, Position R:R/ticks/$ metrics, and Measure metrics", () => {
    /**
     * Contract: computeFvgMidpoint returns exact 50% CE, computePositionMetrics returns
     * tick/dollar/R:R metrics with zero-risk guard, and computeMeasureMetrics computes delta/bars/duration.
     * Defect caught: Wrong FVG 50% CE, wrong instrument tickValue multiplier, or NaN on zero risk.
     */
    expect(computeFvgMidpoint(5010, 5020)).toBe(5015);

    const longMetrics = computePositionMetrics(
      "long_position",
      5000,
      5010,
      4995,
      INSTRUMENT_SPECS.MES,
      2,
    );
    expect(longMetrics).toEqual({
      riskPrice: 5,
      rewardPrice: 10,
      riskTicks: 20,
      rewardTicks: 40,
      dollarRisk: 50,
      dollarReward: 100,
      rrRatio: 2,
    });

    const zeroRisk = computePositionMetrics("short_position", 5000, 4990, 5000, INSTRUMENT_SPECS.MNQ);
    expect(zeroRisk.rrRatio).toBe(0);

    const mnqMetrics = computePositionMetrics("short_position", 18000, 17980, 18010, INSTRUMENT_SPECS.MNQ);
    expect(mnqMetrics).toEqual({
      riskPrice: 10,
      rewardPrice: 20,
      riskTicks: 40,
      rewardTicks: 80,
      dollarRisk: 20,
      dollarReward: 40,
      rrRatio: 2,
    });

    const mymMetrics = computePositionMetrics("long_position", 42000, 42030, 41990, INSTRUMENT_SPECS.MYM);
    expect(mymMetrics).toEqual({
      riskPrice: 10,
      rewardPrice: 30,
      riskTicks: 10,
      rewardTicks: 30,
      dollarRisk: 5,
      dollarReward: 15,
      rrRatio: 3,
    });

    const mgcMetrics = computePositionMetrics("short_position", 2400, 2394, 2403, INSTRUMENT_SPECS.MGC, 2);
    expect(mgcMetrics.riskPrice).toBeCloseTo(3, 6);
    expect(mgcMetrics.rewardPrice).toBeCloseTo(6, 6);
    expect(mgcMetrics.riskTicks).toBeCloseTo(30, 6);
    expect(mgcMetrics.rewardTicks).toBeCloseTo(60, 6);
    expect(mgcMetrics.dollarRisk).toBeCloseTo(60, 6);
    expect(mgcMetrics.dollarReward).toBeCloseTo(120, 6);
    expect(mgcMetrics.rrRatio).toBeCloseTo(2, 6);

    const bars5m = [
      makeBar(1700000000, 5000, 5002, 4998, 5001),
      makeBar(1700000300, 5001, 5005, 5000, 5004),
      makeBar(1700000600, 5004, 5008, 5003, 5006),
      makeBar(1700000900, 5006, 5010, 5005, 5009),
    ];
    const measure = computeMeasureMetrics(
      { time: 1700000000, price: 5000 },
      { time: 1700000900, price: 5005 },
      bars5m,
      300,
      INSTRUMENT_SPECS.MES,
    );
    expect(measure.priceDelta).toBe(5);
    expect(measure.pctChange).toBeCloseTo(0.1, 6);
    expect(measure.ticks).toBe(20);
    expect(measure.barCount).toBe(3);
    expect(measure.durationSec).toBe(900);
    expect(measure.durationLabel).toBe("15m");
  });

  it("enforces directional >= 1*tickSize clamping for long_position and short_position", () => {
    /**
     * Contract: clampPositionAnchors prevents target/stop inversion or equality relative to entry
     * by enforcing at least 1 * tickSize separation.
     * Defect caught: Dragging TP below entry on long_position causing backend 422 rejection.
     */
    const clampedLong = clampPositionAnchors(
      "long_position",
      [
        { role: "entry", time: 1700000000, price: 5000 },
        { role: "target", time: 1700000300, price: 4998 },
        { role: "stop", time: 1700000300, price: 5001 },
      ],
      "target",
      0.25,
    );
    expect(clampedLong.find((a) => a.role === "target")?.price).toBe(5000.25);
    expect(clampedLong.find((a) => a.role === "stop")?.price).toBe(4999.75);

    const clampedShort = clampPositionAnchors(
      "short_position",
      [
        { role: "entry", time: 1700000000, price: 5000 },
        { role: "target", time: 1700000300, price: 5002 },
        { role: "stop", time: 1700000300, price: 4999 },
      ],
      "stop",
      0.25,
    );
    expect(clampedShort.find((a) => a.role === "target")?.price).toBe(4999.75);
    expect(clampedShort.find((a) => a.role === "stop")?.price).toBe(5000.25);
  });

  it("prioritizes anchor handles over line/box bodies in hitTestDrawing", () => {
    /**
     * Contract: hitTestDrawing returns the anchor handle role whenever a pointer hits within
     * handleRadiusPx of an anchor, taking precedence over overlapping body segments.
     * Defect caught: Body hit intercepting handle drags so users cannot resize trendlines or boxes.
     */
    const trendline: DrawingRecord = {
      id: "tl-1",
      revision: 1,
      type: "trendline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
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
    const ob: DrawingRecord = {
      ...trendline,
      id: "ob-1",
      type: "order_block",
      metadata: { extend_right: true },
    };
    const projected: ProjectedDrawingGeometry[] = [
      {
        drawing: ob,
        anchors: [
          { role: "start", time: 1700000000, price: 5000, x: 100, y: 200 },
          { role: "end", time: 1700000300, price: 5010, x: 200, y: 100 },
        ],
      },
      {
        drawing: trendline,
        anchors: [
          { role: "start", time: 1700000000, price: 5000, x: 100, y: 200 },
          { role: "end", time: 1700000300, price: 5010, x: 200, y: 100 },
        ],
      },
    ];

    // Hit near anchor handle -> handle takes priority over body
    expect(hitTestAnchorHandle(202, 102, projected[1]!.anchors)).toMatchObject({ role: "end" });
    expect(hitTestDrawing(202, 102, projected, "tl-1", 800)).toEqual({
      drawingId: "tl-1",
      anchorRole: "end",
    });

    // Hit midpoint of trendline -> body hit (anchorRole: null)
    expect(hitTestDrawing(150, 150, projected, "tl-1", 800)).toEqual({
      drawingId: "tl-1",
      anchorRole: null,
    });

    // Hit rightward extension of order_block beyond end.x -> ob-1 body hit
    expect(hitTestDrawing(650, 150, projected, null, 800)).toEqual({
      drawingId: "ob-1",
      anchorRole: null,
    });
  });

  it("projects fractional timestamps via integer logicalToCoordinate interpolation (LWC v5 returns 0 for non-integers)", () => {
    /**
     * Contract: timeToX never passes fractional logical indices to logicalToCoordinate,
     * interpolating between adjacent integer logical coordinates instead so LWC v5's
     * !isInteger(index) => 0 guard cannot collapse non-magnet drawings to the left edge (x=0).
     * Defect caught: Trendline/Ray/FVG/OB/Measure anchors snapping to x=0 when Magnet Mode is off.
     */
    const bars1h = [
      makeBar(1700000000, 5000, 5010, 4995, 5005),
      makeBar(1700003600, 5005, 5015, 5000, 5012),
    ];
    const originX = 100;
    const pxPerBar = 40;
    const baseScale = makeFakeTimeScale(bars1h, pxPerBar, originX);
    const strictLwcTimeScale: TimeScaleCoordinateApi = {
      ...baseScale,
      logicalToCoordinate: (logical) =>
        (Number.isInteger(Number(logical)) ? originX + Number(logical) * pxPerBar : 0) as Coordinate,
    };

    // 1. Between two 1h bars (1700000900 -> logical 0.25 -> expected 110, NOT 0)
    expect(timeToX(1700000900, strictLwcTimeScale, bars1h, 3600)).toBe(110);
    // 2. Right future margin (1700011700 -> logical 3.25 -> expected 230, NOT 0)
    expect(timeToX(1700011700, strictLwcTimeScale, bars1h, 3600)).toBe(230);
    // 3. Left whitespace margin (1699999100 -> logical -0.25 -> expected 90, NOT 0)
    expect(timeToX(1699999100, strictLwcTimeScale, bars1h, 3600)).toBe(90);
    // 4. Exact integer logical in future margin (1700010800 -> logical 3 -> expected 220)
    expect(timeToX(1700010800, strictLwcTimeScale, bars1h, 3600)).toBe(220);
  });

  it("constrains target coordinates to 0°, ±45°, and ±90° increments relative to pivot", () => {
    /**
     * Contract: constrainPointTo45Deg locks pointer coordinates to horizontal (0°/180°),
     * vertical (±90°), or diagonal (±45°/±135°) relative to the pivot point.
     * Defect caught: Shift-constrained trendlines drifting off exact 0°/45°/90° angles.
     */
    // Near 0° horizontal
    expect(constrainPointTo45Deg(100, 200, 180, 206)).toEqual({
      px: 180,
      py: 200,
      snapAxis: "horizontal",
    });
    // Near 180° horizontal
    expect(constrainPointTo45Deg(100, 200, 20, 194)).toEqual({
      px: 20,
      py: 200,
      snapAxis: "horizontal",
    });
    // Near +90° / -90° vertical
    expect(constrainPointTo45Deg(100, 200, 105, 120)).toEqual({
      px: 100,
      py: 120,
      snapAxis: "vertical",
    });
    expect(constrainPointTo45Deg(100, 200, 95, 290)).toEqual({
      px: 100,
      py: 290,
      snapAxis: "vertical",
    });
    // Near -45° (up-right in screen coordinates)
    const diagUp = constrainPointTo45Deg(100, 200, 150, 146);
    expect(diagUp.snapAxis).toBe("diagonal");
    expect(diagUp.px - 100).toBeCloseTo(200 - diagUp.py, 6);
    // Near +45° (down-right in screen coordinates)
    const diagDown = constrainPointTo45Deg(100, 200, 150, 254);
    expect(diagDown.snapAxis).toBe("diagonal");
    expect(diagDown.px - 100).toBeCloseTo(diagDown.py - 200, 6);
  });

  it("projects and hit-tests all 4 corner handles on rectangle drawings while keeping other tools unchanged", () => {
    /**
     * Contract: getDrawingHandleAnchors returns 4 corners (start, end, corner_start_x_end_y,
     * corner_end_x_start_y) for rectangle drawings and leaves non-rectangle anchors untouched;
     * hitTestDrawing resolves pointer hits on both virtual corners to their respective roles.
     * Defect caught: Rectangles exposing only 2 diagonal handles or missing virtual-corner hits.
     */
    const baseRect: DrawingRecord = {
      id: "rect-handles",
      revision: 1,
      type: "rectangle",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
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
    const projectedRect: ProjectedDrawingGeometry = {
      drawing: baseRect,
      anchors: [
        { role: "start", time: 1700000000, price: 5000, x: 100, y: 200 },
        { role: "end", time: 1700000300, price: 5010, x: 200, y: 120 },
      ],
    };

    expect(getDrawingHandleAnchors(projectedRect)).toEqual([
      { role: "start", time: 1700000000, price: 5000, x: 100, y: 200 },
      { role: "end", time: 1700000300, price: 5010, x: 200, y: 120 },
      { role: RECTANGLE_CORNER_START_X_END_Y, time: 1700000000, price: 5010, x: 100, y: 120 },
      { role: RECTANGLE_CORNER_END_X_START_Y, time: 1700000300, price: 5000, x: 200, y: 200 },
    ]);

    expect(hitTestDrawing(102, 122, [projectedRect], "rect-handles", 800)).toEqual({
      drawingId: "rect-handles",
      anchorRole: RECTANGLE_CORNER_START_X_END_Y,
    });
    expect(hitTestDrawing(198, 198, [projectedRect], null, 800)).toEqual({
      drawingId: "rect-handles",
      anchorRole: RECTANGLE_CORNER_END_X_START_Y,
    });

    const projectedTrendline: ProjectedDrawingGeometry = {
      drawing: { ...baseRect, id: "tl-handles", type: "trendline" },
      anchors: projectedRect.anchors,
    };
    expect(getDrawingHandleAnchors(projectedTrendline)).toEqual(projectedRect.anchors);
  });

  it("resizes rectangle via virtual corner drags while pinning the opposite diagonal corner", () => {
    /**
     * Contract: applyDrawingHandleDrag updates start.time + end.price on RECTANGLE_CORNER_START_X_END_Y
     * (and end.time + start.price on RECTANGLE_CORNER_END_X_START_Y), including cross-over drags
     * that flip orientation, while preserving the 2-anchor persisted schema.
     * Defect caught: Opposite diagonal corner shifting or schema mutating beyond [start, end].
     */
    const rect: DrawingRecord = {
      id: "rect-drag",
      revision: 1,
      type: "rectangle",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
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

    // Drag (start.x, end.y) across the opposite corner (end.time=1700000300, start.price=5000)
    const flippedStartXEndY = applyDrawingHandleDrag(rect, RECTANGLE_CORNER_START_X_END_Y, {
      time: 1700000600,
      price: 4990,
    });
    expect(flippedStartXEndY).toEqual([
      { role: "start", time: 1700000600, price: 5000 },
      { role: "end", time: 1700000300, price: 4990 },
    ]);

    // Drag (end.x, start.y) while keeping (start.time=1700000000, end.price=5010) pinned
    const draggedEndXStartY = applyDrawingHandleDrag(rect, RECTANGLE_CORNER_END_X_START_Y, {
      time: 1700000450,
      price: 4995,
    });
    expect(draggedEndXStartY).toEqual([
      { role: "start", time: 1700000000, price: 4995 },
      { role: "end", time: 1700000450, price: 5010 },
    ]);

    // Concrete anchor drag updates only that anchor
    expect(
      applyDrawingHandleDrag(rect, "start", { time: 1699999700, price: 4998 }),
    ).toEqual([
      { role: "start", time: 1699999700, price: 4998 },
      { role: "end", time: 1700000300, price: 5010 },
    ]);
  });

  it("snaps vline timestamps to loaded candles, clamps left margin, snaps future slots, and returns null on empty bars", () => {
    /**
     * Contract (WP2 / DR-003 + F06): snapTimeToCandle returns null for empty/invalid inputs,
     * clamps left margin to bars[0].time, breaks equidistant loaded-bar ties earlier, and snaps
     * rawTime > lastBar.time to future bar-open slots (lastBar.time + stepsAhead * stepSec)
     * with < 0.5 * stepSec snapping back to lastBar.time without a +1 jump.
     * Defect caught: Clamping future vlines to lastBar.time, negative left extrapolation,
     * wrong gap-derived stepSec when timeframeSec is supplied, or +1 jump near lastBar.
     */
    expect(snapTimeToCandle(1700000000, [])).toBeNull();

    const bars405m: OhlcvBar[] = [
      makeBar(1700000000, 5000, 5010, 4995, 5005),
      makeBar(1700024300, 5005, 5015, 5000, 5010),
      makeBar(1700048600, 5010, 5020, 5005, 5015),
    ];
    const tf405Sec = 24300;
    const lastBar405 = bars405m[bars405m.length - 1]!.time;

    // Left margin clamp & loaded-bar tie break
    expect(snapTimeToCandle(1699990000, bars405m, tf405Sec)).toBe(1700000000);
    expect(snapTimeToCandle(1700012150, bars405m, tf405Sec)).toBe(1700000000);
    expect(snapTimeToCandle(1700012151, bars405m, tf405Sec)).toBe(1700024300);
    expect(snapTimeToCandle(lastBar405, bars405m, tf405Sec)).toBe(lastBar405);
    expect(snapTimeToCandle(Number.NaN, bars405m, tf405Sec)).toBeNull();

    // Future margin: < 0.5 * tfSec right of lastBar snaps to lastBar.time (no +1 jump)
    expect(snapTimeToCandle(lastBar405 + 0.4 * tf405Sec, bars405m, tf405Sec)).toBe(lastBar405);
    // Future margin: 2.3 * tfSec past lastBar snaps to lastBar.time + 2 * tfSec
    expect(snapTimeToCandle(lastBar405 + 2.3 * tf405Sec, bars405m, tf405Sec)).toBe(
      lastBar405 + 2 * tf405Sec,
    );
    // Derives stepSec from last two bars when timeframeSec is omitted
    expect(snapTimeToCandle(lastBar405 + 1.8 * tf405Sec, bars405m)).toBe(
      lastBar405 + 2 * tf405Sec,
    );

    // Explicit timeframeSec overrides weekend/session gap between last two loaded bars
    const weekendGap5m: OhlcvBar[] = [
      makeBar(1700000000, 5000, 5005, 4998, 5002),
      makeBar(1700172800, 5002, 5008, 5000, 5006),
    ];
    expect(snapTimeToCandle(1700172800 + 2.2 * 300, weekendGap5m, 300)).toBe(
      1700172800 + 2 * 300,
    );

    // Single bar: falls back to lastBar.time without timeframeSec, snaps to future slots with timeframeSec
    const singleBar: OhlcvBar[] = [makeBar(1700000000, 5000, 5005, 4998, 5002)];
    expect(snapTimeToCandle(1700000900, singleBar)).toBe(1700000000);
    expect(snapTimeToCandle(1700000000 + 2.7 * 300, singleBar, 300)).toBe(1700000000 + 3 * 300);
  });

  it("preserves exact multi-TF future-slot alignment for vline across 405m -> 135m -> 45m -> 15m -> 5m", () => {
    /**
     * Contract (F06): A vline placed 2 slots into the future on 405m (lastBar405m + 2 * 24300)
     * keeps its exact UTC timestamp across 135m/45m/15m/5m switches and projects onto exact
     * integer future logical slots via timeToX / xToTime.
     * Defect caught: Future-slot timestamps drifting or mutating across timeframe switches.
     */
    const t0 = 1700000000;
    const tf405Sec = 24300;
    const last405 = t0 + tf405Sec;
    const bars405m = [
      makeBar(t0, 5000, 5010, 4995, 5005),
      makeBar(last405, 5005, 5015, 5000, 5010),
    ];
    const futureVlineTime = snapTimeToCandle(last405 + 2.1 * tf405Sec, bars405m, tf405Sec);
    expect(futureVlineTime).toBe(last405 + 2 * tf405Sec);

    const tfSpecs = [
      { tfSec: 8100, subBarsInLast405: 3 },
      { tfSec: 2700, subBarsInLast405: 9 },
      { tfSec: 900, subBarsInLast405: 27 },
      { tfSec: 300, subBarsInLast405: 81 },
    ];

    for (const { tfSec, subBarsInLast405 } of tfSpecs) {
      const tfBars: OhlcvBar[] = [];
      for (let i = 0; i < subBarsInLast405; i += 1) {
        tfBars.push(makeBar(last405 + i * tfSec, 5005, 5015, 5000, 5010));
      }
      const tfLast = tfBars[tfBars.length - 1]!.time;
      const expectedSlotsAhead = Math.round((futureVlineTime! - tfLast) / tfSec);
      expect(futureVlineTime! - tfLast).toBe(expectedSlotsAhead * tfSec);
      expect(snapTimeToCandle(futureVlineTime!, tfBars, tfSec)).toBe(futureVlineTime);

      const scale = makeFakeTimeScale(tfBars, 20, 100);
      const expectedX = 100 + (tfBars.length - 1 + expectedSlotsAhead) * 20;
      expect(timeToX(futureVlineTime!, scale, tfBars, tfSec)).toBe(expectedX);
      expect(xToTime(expectedX, scale, tfBars, tfSec)).toBe(futureVlineTime);
    }
  });

  it("aligns future-margin, left-margin, and intra-bar timeToX/xToTime when indicators shift timeToIndex beyond bar array indices", () => {
    /**
     * Contract (F06): When secondary indicator series add timestamps to Lightweight Charts' merged
     * TimeScale, timeToX and xToTime resolve each candle's real chart logical index via
     * timeScale.timeToIndex(bar.time, false) rather than assuming bar array indices 0..bars.length-1.
     * Defect caught: Future-margin vlines and intra-bar coordinates drifting leftward by K slots
     * (e.g. timeToX returning 190 instead of 490, xToTime returning +11 bars instead of +1 bar).
     */
    const t0730 = 1700051400; // 2023-11-15 07:30 ET (12:30 UTC)
    const tf135mSec = 8100;
    const t0945 = t0730 + tf135mSec; // 1700059500
    const t1200 = t0730 + 2 * tf135mSec; // 1700067600
    const future1415 = t1200 + tf135mSec; // 1700075700
    const past0515 = t0730 - tf135mSec; // 1700043300

    const bars135m = [
      makeBar(t0730, 5000, 5010, 4995, 5005),
      makeBar(t0945, 5005, 5015, 5000, 5012),
      makeBar(t1200, 5012, 5020, 5008, 5016),
    ];

    const makeShiftedScale = (
      chartIndexByTime: ReadonlyMap<number, number>,
      snapToIntegerLogical = false,
    ): TimeScaleCoordinateApi & {
      timeToIndex: (time: Time, findNearest?: boolean) => number | null;
    } => {
      const originX = 100;
      const pxPerBar = 30;
      return {
        timeToCoordinate: (time) => {
          const chartIdx = typeof time === "number" ? chartIndexByTime.get(time) : undefined;
          return chartIdx !== undefined ? ((originX + chartIdx * pxPerBar) as Coordinate) : null;
        },
        coordinateToTime: () => null,
        logicalToCoordinate: (logical) =>
          (Number.isInteger(Number(logical))
            ? originX + Number(logical) * pxPerBar
            : 0) as Coordinate,
        coordinateToLogical: (x) => {
          const raw = (x - originX) / pxPerBar;
          return (snapToIntegerLogical ? Math.round(raw) : raw) as Logical;
        },
        timeToIndex: (time) => {
          if (typeof time !== "number") {
            return null;
          }
          return chartIndexByTime.get(time) ?? null;
        },
      };
    };

    // Case 1: Uniform +10 shift from earlier indicator timestamps (bars at chart logicals 10, 11, 12)
    const uniformShiftMap = new Map<number, number>([
      [t0730, 10],
      [t0945, 11],
      [t1200, 12],
    ]);
    const shiftedScale = makeShiftedScale(uniformShiftMap);

    // 1 slot right of lastBar (chart logical 12 + 1 = 13 -> x = 100 + 13 * 30 = 490)
    expect(timeToX(future1415, shiftedScale, bars135m, tf135mSec)).toBe(490);
    expect(xToTime(490, shiftedScale, bars135m, tf135mSec)).toBe(future1415);

    // 1 slot left of firstBar (chart logical 10 - 1 = 9 -> x = 100 + 9 * 30 = 370)
    expect(timeToX(past0515, shiftedScale, bars135m, tf135mSec)).toBe(370);
    expect(xToTime(370, shiftedScale, bars135m, tf135mSec)).toBe(past0515);

    // Case 2: Non-uniform internal extra indicator timestamps (bars at chart logicals 10, 13, 15)
    // and snapped integer coordinateToLogical (matching LWC v5 mouse interaction behavior)
    const nonUniformShiftMap = new Map<number, number>([
      [t0730, 10],
      [t0945, 13],
      [t1200, 15],
    ]);
    const nonUniformScale = makeShiftedScale(nonUniformShiftMap, true);

    // Midpoint between t0730 (logical 10) and t0945 (logical 13) -> logical 11.5 -> x = 100 + 11.5 * 30 = 445
    const midTime = t0730 + 4050;
    expect(timeToX(midTime, nonUniformScale, bars135m, tf135mSec)).toBe(445);
    expect(xToTime(445, nonUniformScale, bars135m, tf135mSec)).toBe(midTime);

    // Exact interior bar at shifted logical 13 -> x = 100 + 13 * 30 = 490
    expect(xToTime(490, nonUniformScale, bars135m, tf135mSec)).toBe(t0945);

    // Future margin after non-uniformly shifted lastBar at logical 15 (+1.5 slots -> logical 16.5 -> x = 595)
    expect(timeToX(t1200 + 1.5 * tf135mSec, nonUniformScale, bars135m, tf135mSec)).toBe(595);
    expect(xToTime(595, nonUniformScale, bars135m, tf135mSec)).toBe(t1200 + 1.5 * tf135mSec);
  });

  it("falls back cleanly to array indices when timeScale.timeToIndex is undefined or returns null", () => {
    /**
     * Contract: Backward compatibility with minimal TimeScaleCoordinateApi implementations that
     * omit timeToIndex or return null for unmapped bars.
     * Defect caught: Runtime crash or null coordinate/time when timeToIndex is unavailable.
     */
    const bars135m = [
      makeBar(1700051400, 5000, 5010, 4995, 5005),
      makeBar(1700059500, 5005, 5015, 5000, 5012),
      makeBar(1700067600, 5012, 5020, 5008, 5016),
    ];
    const scaleWithoutTimeToIndex = makeFakeTimeScale(bars135m, 30, 100);
    // Future slot (+1 bar past index 2 -> logical 3 -> x = 100 + 3 * 30 = 190)
    expect(timeToX(1700075700, scaleWithoutTimeToIndex, bars135m, 8100)).toBe(190);
    expect(xToTime(190, scaleWithoutTimeToIndex, bars135m, 8100)).toBe(1700075700);
    // Intra-bar midpoint (between index 0 and 1 -> logical 0.5 -> x = 115)
    expect(timeToX(1700055450, scaleWithoutTimeToIndex, bars135m, 8100)).toBe(115);
    expect(xToTime(115, scaleWithoutTimeToIndex, bars135m, 8100)).toBe(1700055450);

    // timeToIndex returning null also falls back cleanly to array indices
    const nullIndexScale: TimeScaleCoordinateApi & {
      timeToIndex: (time: Time, findNearest?: boolean) => number | null;
    } = {
      ...scaleWithoutTimeToIndex,
      timeToIndex: () => null,
    };
    expect(timeToX(1700075700, nullIndexScale, bars135m, 8100)).toBe(190);
    expect(xToTime(190, nullIndexScale, bars135m, 8100)).toBe(1700075700);
  });
});
