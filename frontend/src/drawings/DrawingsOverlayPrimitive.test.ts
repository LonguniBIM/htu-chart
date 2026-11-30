import type { Coordinate, IChartApiBase, ISeriesApi, Logical, SeriesType, Time } from "lightweight-charts";
import { describe, expect, it, vi } from "vitest";
import type { OhlcvBar } from "../api/types";
import { DrawingsOverlayPrimitive } from "./DrawingsOverlayPrimitive";
import { RECTANGLE_CORNER_END_X_START_Y, RECTANGLE_CORNER_START_X_END_Y } from "./geometry";
import { INSTRUMENT_SPECS, type DrawingRecord } from "./types";

function makeBar(time: number, close: number): OhlcvBar {
  return {
    time,
    open: close - 1,
    high: close + 2,
    low: close - 2,
    close,
    volume: 50,
    is_closed: true,
  };
}

function makeChartSeriesMocks(bars: readonly OhlcvBar[]) {
  const indexByTime = new Map<number, number>();
  bars.forEach((b, i) => indexByTime.set(b.time, i));

  const chart = {
    timeScale: () => ({
      timeToCoordinate: (time: Time) => {
        const idx = typeof time === "number" ? indexByTime.get(time) : undefined;
        return idx !== undefined ? ((100 + idx * 50) as Coordinate) : null;
      },
      coordinateToTime: () => null,
      logicalToCoordinate: (logical: Logical) => (100 + Number(logical) * 50) as Coordinate,
      coordinateToLogical: (x: number) => ((x - 100) / 50) as Logical,
    }),
  } as unknown as IChartApiBase<Time>;

  const series = {
    priceToCoordinate: (price: number) => ((5050 - price) * 4) as Coordinate,
    coordinateToPrice: (y: number) => 5050 - y / 4,
  } as unknown as ISeriesApi<SeriesType, Time>;

  return { chart, series };
}

function makeFakeCanvasContext() {
  const fillTexts: string[] = [];
  const dashCalls: number[][] = [];
  const fillRects: Array<[number, number, number, number]> = [];
  const lineSegments: Array<{ x1: number; y1: number; x2: number; y2: number }> = [];
  const rectSpy = vi.fn();
  const clipSpy = vi.fn();
  const fillTextAlphas: Array<{ text: string; alpha: number }> = [];
  const strokeClipCallCounts: number[] = [];
  let moveX = 0;
  let moveY = 0;

  const ctx = {
    font: "",
    fillStyle: "",
    strokeStyle: "",
    lineWidth: 1,
    globalAlpha: 1,
    textBaseline: "alphabetic",
    save: vi.fn(),
    restore: vi.fn(),
    beginPath: vi.fn(),
    rect: rectSpy,
    clip: clipSpy,
    moveTo: vi.fn((x: number, y: number) => {
      moveX = x;
      moveY = y;
    }),
    lineTo: vi.fn((x: number, y: number) => {
      lineSegments.push({ x1: moveX, y1: moveY, x2: x, y2: y });
      moveX = x;
      moveY = y;
    }),
    stroke: vi.fn(() => {
      strokeClipCallCounts.push(clipSpy.mock.calls.length);
    }),
    fill: vi.fn(),
    arc: vi.fn(),
    fillRect: vi.fn((x: number, y: number, w: number, h: number) => {
      fillRects.push([x, y, w, h]);
    }),
    strokeRect: vi.fn(() => {
      strokeClipCallCounts.push(clipSpy.mock.calls.length);
    }),
    setLineDash: vi.fn((segments: number[]) => {
      dashCalls.push(segments);
    }),
    measureText: vi.fn((text: string) => ({ width: text.length * 6 })),
    fillText: vi.fn((text: string) => {
      fillTexts.push(text);
      fillTextAlphas.push({ text, alpha: ctx.globalAlpha });
    }),
  } as unknown as CanvasRenderingContext2D;

  return {
    ctx,
    fillTexts,
    fillTextAlphas,
    dashCalls,
    fillRects,
    lineSegments,
    rectSpy,
    clipSpy,
    strokeClipCallCounts,
  };
}

describe("DrawingsOverlayPrimitive (Phase 4 Part 2)", () => {
  it("renders all 8 drawing types, Bullish/Bearish FVG CE labels, draft preview, and right-axis tags", () => {
    /**
     * Contract: DrawingsOverlayPrimitive implements ISeriesPrimitive<Time>, renders all 8 drawing
     * types (trendline, ray, hline, bullish/bearish fvg_box with formatted CE labels, order_block,
     * long_position, short_position, measure) plus non-null draft previews via useMediaCoordinateSpace,
     * and emits right-axis price tags for hlines and selected position Entry/TP/SL.
     * Defect caught: Missing drawing type renderers, static "50% CE" label, or dropped draft preview.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010), makeBar(1700000600, 5020)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const requestUpdate = vi.fn();

    const base = {
      revision: 1,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      style: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const drawings: DrawingRecord[] = [
      {
        ...base,
        id: "tl-1",
        type: "trendline",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 4990 },
            { role: "end", time: 1700000300, price: 5000 },
          ],
        },
        metadata: {},
      },
      {
        ...base,
        id: "ray-1",
        type: "ray",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 4992 },
            { role: "end", time: 1700000300, price: 4996 },
          ],
        },
        metadata: {},
      },
      {
        ...base,
        id: "hl-1",
        type: "hline",
        coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
        metadata: {},
      },
      {
        ...base,
        id: "fvg-bull",
        type: "fvg_box",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000300, price: 5010 },
          ],
        },
        metadata: { direction: "bullish" },
      },
      {
        ...base,
        id: "fvg-bear",
        type: "fvg_box",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000300, price: 5020 },
            { role: "end", time: 1700000600, price: 5010 },
          ],
        },
        metadata: { direction: "bearish" },
      },
      {
        ...base,
        id: "ob-1",
        type: "order_block",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 4995 },
            { role: "end", time: 1700000300, price: 5000 },
          ],
        },
        metadata: { extend_right: true, label: "Bull OB" },
      },
      {
        ...base,
        id: "pos-long",
        type: "long_position",
        coordinates: {
          anchors: [
            { role: "entry", time: 1700000000, price: 5000 },
            { role: "target", time: 1700000600, price: 5010 },
            { role: "stop", time: 1700000600, price: 4995 },
          ],
        },
        metadata: {},
      },
      {
        ...base,
        id: "pos-short",
        type: "short_position",
        coordinates: {
          anchors: [
            { role: "entry", time: 1700000000, price: 5020 },
            { role: "target", time: 1700000600, price: 5000 },
            { role: "stop", time: 1700000600, price: 5030 },
          ],
        },
        metadata: {},
      },
      {
        ...base,
        id: "meas-1",
        type: "measure",
        coordinates: {
          anchors: [
            { role: "start", time: 1700000000, price: 5000 },
            { role: "end", time: 1700000600, price: 5005 },
          ],
        },
        metadata: {},
      },
    ];

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate,
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings,
      selectedDrawingId: "pos-short",
      draft: {
        tool: "trendline",
        anchors: [
          { role: "start", time: 1700000000, price: 4980 },
          { role: "end", time: 1700000600, price: 4988 },
        ],
      },
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    expect(requestUpdate).toHaveBeenCalledTimes(1);

    // Axis views: hline + selected short_position (Entry, TP, SL) — unselected long_position omitted
    const axisViews = primitive.priceAxisViews();
    expect(axisViews.map((v) => v.text())).toEqual([
      "5005.00",
      "Entry 5020.00",
      "TP 5000.00",
      "SL 5030.00",
    ]);
    expect(axisViews.every((v) => v.visible?.() === true)).toBe(true);

    const snapshot = primitive.getRenderSnapshot();
    expect(snapshot.projectedDrawings).toHaveLength(9);
    expect(snapshot.projectedDraft?.drawing.id).toBe("__draft__");

    const { ctx, fillTexts, dashCalls, fillRects, lineSegments, rectSpy, clipSpy } =
      makeFakeCanvasContext();
    const renderer = primitive.paneViews()[0]!.renderer();
    expect(renderer).not.toBeNull();
    renderer!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    // Plot-area clip bounded to viewportWidth/viewportHeight (850x470)
    expect(rectSpy).toHaveBeenCalledWith(0, 0, 850, 470);
    expect(clipSpy).toHaveBeenCalledTimes(1);

    // hline at price 5005 => y = (5050 - 5005) * 4 = 180 across plotWidth (0..850)
    expect(lineSegments).toContainEqual({ x1: 0, y1: 180, x2: 850, y2: 180 });
    expect(ctx.stroke).toHaveBeenCalled();

    // Exact FVG 50% CE dashed midlines: bullish (5005 -> y=180) and bearish (5015 -> y=140)
    expect(dashCalls).toContainEqual([5, 4]);
    expect(lineSegments).toContainEqual({ x1: 100, y1: 180, x2: 150, y2: 180 });
    expect(lineSegments).toContainEqual({ x1: 150, y1: 140, x2: 200, y2: 140 });
    expect(fillTexts).toContain("Bullish FVG · CE 5005.00");
    expect(fillTexts).toContain("Bearish FVG · CE 5015.00");
    expect(fillTexts).toContain("Bull OB");
    // Selected short_position (Entry 5020, TP 5000, SL 5030 -> R:R 2.00) renders TradingView Target/Center/Stop HUD
    expect(fillTexts.some((t) => t.includes("R:R 2.00") && t.includes("Qty"))).toBe(true);
    expect(fillTexts.some((t) => t.includes("Target:") && t.includes("20.00"))).toBe(true);
    expect(fillTexts.some((t) => t.includes("Stop:") && t.includes("10.00"))).toBe(true);
    expect(fillTexts.some((t) => t.includes("+5.00") && t.includes("2 bars") && t.includes("10m"))).toBe(true);
    // OB extend_right reaches plotWidth (850 - 100 = 750 width)
    expect(fillRects.some((r) => r[0] === 100 && r[2] === 750)).toBe(true);
    // Trendline (100,240)->(150,200), ray extending past viewport (x2 > 850), and draft trendline (100,280)->(200,248)
    expect(lineSegments).toContainEqual({ x1: 100, y1: 240, x2: 150, y2: 200 });
    expect(lineSegments.some((s) => s.x1 === 100 && s.y1 === 232 && s.x2 > 850)).toBe(true);
    expect(lineSegments).toContainEqual({ x1: 100, y1: 280, x2: 200, y2: 248 });

    // Hit-test selects anchor handle of selected short_position (entry at 100, (5050-5020)*4 = 120)
    expect(primitive.hitTestAt(100, 120)).toEqual({ drawingId: "pos-short", anchorRole: "entry" });

    primitive.detached();
    expect(primitive.priceAxisViews()).toEqual([]);
  });

  it("renders a single hline with exact single stroke() call and keeps fvg_box draft bounded when obExtendRight is not applied", () => {
    /**
     * Contract:
     * 1. A single hline drawing invokes context.moveTo(0, expectedY), lineTo(plotWidth, expectedY),
     *    and context.stroke() exactly once.
     * 2. An fvg_box draft without extendRight stays bounded to [start.x, end.x] rather than extending
     *    to plotWidth (whereas an order_block draft with extendRight=true extends to plotWidth).
     * Defect caught: Missing hline stroke() call or obExtendRight leaking onto fvg_box draft preview.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);

    const hlineOnly: DrawingRecord = {
      id: "hl-solo",
      revision: 1,
      type: "hline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
      style: {},
      metadata: {},
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const hlinePrimitive = new DrawingsOverlayPrimitive();
    hlinePrimitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    hlinePrimitive.setViewportSize(850, 470);
    hlinePrimitive.setData({
      drawings: [hlineOnly],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    const hlineCanvas = makeFakeCanvasContext();
    hlinePrimitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: hlineCanvas.ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    expect(hlineCanvas.lineSegments).toEqual([{ x1: 0, y1: 180, x2: 850, y2: 180 }]);
    expect(hlineCanvas.ctx.stroke).toHaveBeenCalledTimes(1);

    // fvg_box draft (no extendRight) stays bounded to 50px width (100..150), not 750px
    const fvgDraftPrimitive = new DrawingsOverlayPrimitive();
    fvgDraftPrimitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    fvgDraftPrimitive.setViewportSize(850, 470);
    fvgDraftPrimitive.setData({
      drawings: [],
      selectedDrawingId: null,
      draft: {
        tool: "fvg_box",
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
        fvgPreset: "auto",
      },
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });
    const fvgCanvas = makeFakeCanvasContext();
    fvgDraftPrimitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: fvgCanvas.ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);
    expect(fvgCanvas.fillRects.some((r) => r[0] === 100 && r[2] === 50)).toBe(true);
    expect(fvgCanvas.fillRects.some((r) => r[2] === 750)).toBe(false);
  });

  it("applies custom style, trendline label badge, hidden filtering, and zIndex visual ordering", () => {
    /**
     * Contract: DrawingsOverlayPrimitive excludes metadata.hidden drawings from render and hitTest,
     * sorts visible drawings by metadata.zIndex ascending, applies style.lineStyle dash patterns,
     * and renders metadata.label badges on trendlines.
     * Defect caught: Hidden objects remaining clickable, visual order ignored, or trendline style/labels dropped.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const base = {
      revision: 1,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const frontTl: DrawingRecord = {
      ...base,
      id: "tl-front",
      type: "trendline",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: { color: "#22c55e", lineWidth: 3, lineStyle: "dashed", textColor: "#fde047" },
      metadata: { label: "HH Trend", zIndex: 5 },
    };
    const backTl: DrawingRecord = {
      ...base,
      id: "tl-back",
      type: "trendline",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5002 },
          { role: "end", time: 1700000300, price: 5008 },
        ],
      },
      style: { lineStyle: "dotted" },
      metadata: { zIndex: -1 },
    };
    const hiddenHl: DrawingRecord = {
      ...base,
      id: "hl-hidden",
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
      style: {},
      metadata: { hidden: true },
    };

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [frontTl, hiddenHl, backTl],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    const snapshot = primitive.getRenderSnapshot();
    expect(snapshot.projectedDrawings.map((d) => d.drawing.id)).toEqual(["tl-back", "tl-front"]);
    expect(primitive.priceAxisViews()).toEqual([]);
    expect(primitive.hitTestAt(200, 180)).toBeNull();

    const { ctx, fillTexts, dashCalls } = makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    expect(dashCalls).toContainEqual([2, 3]);
    expect(dashCalls).toContainEqual([6, 4]);
    expect(fillTexts).toContain("HH Trend");
  });

  it("renders rectangle (background, border, middle line, extend, styled text) and trendline extend/middlePoint/priceLabels/stats", () => {
    /**
     * Contract: rectangle renders background fill, border, optional dashed middle line,
     * extension modes, and multiline styled text; trendline renders extend modes, middle point,
     * price axis labels, and stats badge.
     * Defect caught: Missing rectangle canvas renderer or Trendline Style/Text options ignored.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const base = {
      revision: 1,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const rectDrawing: DrawingRecord = {
      ...base,
      id: "rect-1",
      type: "rectangle",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {
        color: "#a855f7",
        borderEnabled: true,
        fillColor: "#a855f7",
        fillOpacity: 0.25,
        showBackground: true,
        showMiddleLine: true,
        middleLineColor: "#a855f7",
        middleLineStyle: "dashed",
        fontSize: 10,
        fontBold: true,
        textVAlign: "middle",
        textHAlign: "right",
      },
      metadata: {
        extend: "right",
        label: "Zone A\nH4",
      },
    };

    const tlDrawing: DrawingRecord = {
      ...base,
      id: "tl-ext",
      type: "trendline",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 4990 },
          { role: "end", time: 1700000300, price: 4995 },
        ],
      },
      style: {
        color: "#f23645",
        leftEnd: "normal",
        rightEnd: "arrow",
      },
      metadata: {
        extend: "right",
        showMiddlePoint: true,
        showPriceLabels: true,
        statsMode: "full",
        statsPosition: "right",
        alwaysShowStats: true,
      },
    };

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [rectDrawing, tlDrawing],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    // Trendline price labels emit 2 price axis tags
    expect(primitive.priceAxisViews().map((v) => v.text())).toEqual(["4990.00", "4995.00"]);
    // Extended rectangle hit-tests rightward beyond end.x (x=600)
    expect(primitive.hitTestAt(600, 180)).toEqual({ drawingId: "rect-1", anchorRole: null });

    const { ctx, fillTexts, fillRects, lineSegments, dashCalls } = makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    // Rectangle extended right width = 850 - 100 = 750, middle line drawn at y=(160+200)/2 = 180
    expect(fillRects.some((r) => r[0] === 100 && r[2] === 750)).toBe(true);
    expect(lineSegments).toContainEqual({ x1: 100, y1: 180, x2: 850, y2: 180 });
    expect(dashCalls).toContainEqual([6, 4]);
    expect(fillTexts).toContain("Zone A");
    expect(fillTexts).toContain("H4");
    // Trendline middle point arc + extended line + full stats badge
    expect(ctx.arc).toHaveBeenCalled();
    expect(lineSegments.some((s) => s.x2 > 850)).toBe(true);
    expect(fillTexts.some((t) => t.includes("+5.00") && t.includes("1 bars"))).toBe(true);
  });

  it("renders Vertical Line (vline) with hit-testing and opaque transparent-background text labels", () => {
    /**
     * Contract: vline draws a full-height vertical line at anchor X, hit-tests within tolerance,
     * and draws custom labels with no opaque background fillRect behind text.
     * Defect caught: Missing vline renderer/hitTest or regression adding dark pill behind labels.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const vlineDrawing: DrawingRecord = {
      id: "vl-1",
      revision: 1,
      type: "vline",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: { anchors: [{ role: "level", time: 1700000300, price: 5005 }] },
      style: { color: "#f59e0b", textColor: "#0f172a" },
      metadata: { label: "Session Open" },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [vlineDrawing],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    // time 1700000300 => x = 150
    expect(primitive.hitTestAt(151, 220)).toEqual({ drawingId: "vl-1", anchorRole: null });
    expect(primitive.hitTestAt(220, 220)).toBeNull();

    const { ctx, fillTexts, fillRects, lineSegments } = makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    expect(lineSegments).toContainEqual({ x1: 150, y1: 0, x2: 150, y2: 470 });
    expect(fillTexts).toContain("Session Open");
    // Transparent background: zero fillRect drawn for vline or its text label
    expect(fillRects).toHaveLength(0);
  });

  it("renders Path (path) polyline with default right arrowhead and multi-segment hit-testing", () => {
    /**
     * Contract: path renders contiguous segments between p0..pn, draws a default arrowhead at the
     * final vertex, and hit-tests along intermediate segments.
     * Defect caught: Missing path segments, missing arrowhead, or broken multi-anchor hit testing.
     */
    const bars = [
      makeBar(1700000000, 5000),
      makeBar(1700000300, 5010),
      makeBar(1700000600, 5020),
    ];
    const { chart, series } = makeChartSeriesMocks(bars);
    const pathDrawing: DrawingRecord = {
      id: "path-1",
      revision: 1,
      type: "path",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user",
      source_bar_refs: [],
      coordinates: {
        anchors: [
          { role: "p0", time: 1700000000, price: 5000 },
          { role: "p1", time: 1700000300, price: 5020 },
          { role: "p2", time: 1700000600, price: 5000 },
        ],
      },
      style: { color: "#2962ff" },
      metadata: { label: "Elliott ABC" },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [pathDrawing],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    // p0=(100, 200), p1=(150, 120), p2=(200, 200). Midpoint on p1->p2 is (175, 160)
    expect(primitive.hitTestAt(175, 160)).toEqual({ drawingId: "path-1", anchorRole: null });
    expect(primitive.hitTestAt(450, 100)).toBeNull();

    const { ctx, fillTexts, lineSegments } = makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    // Expect at least 2 main polyline segments + 2 arrowhead wings
    expect(lineSegments.length).toBeGreaterThanOrEqual(4);
    expect(fillTexts).toContain("Elliott ABC");
  });

  it("clips rectangle borders/middleLine, hline, and trendline around transparent-background 100%-opaque text labels via evenodd clip", () => {
    /**
     * Contract: rectangle (with border + showMiddleLine), hline, and trendline with custom labels
     * compute a StyledTextBox and invoke clip("evenodd") before stroking lines so lines do not cut
     * through text, while rendering text at globalAlpha = 1 with zero solid fillRect behind text.
     * Defect caught: Middle line or trendline/hline stroking across label text or drawing opaque text pill.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const base = {
      revision: 1,
      symbol: "MES" as const,
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      created_by: "user" as const,
      source_bar_refs: [],
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const rectWithLabel: DrawingRecord = {
      ...base,
      id: "rect-gap-1",
      type: "rectangle",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5000 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: {
        borderEnabled: true,
        showBackground: true,
        fillOpacity: 0.2,
        showMiddleLine: true,
        textVAlign: "middle",
        textHAlign: "center",
      },
      metadata: { label: "BT_2H" },
    };

    const hlineWithLabel: DrawingRecord = {
      ...base,
      id: "hl-gap-1",
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5005 }] },
      style: {},
      metadata: { label: "PDH" },
    };

    const tlWithLabel: DrawingRecord = {
      ...base,
      id: "tl-gap-1",
      type: "trendline",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 4990 },
          { role: "end", time: 1700000300, price: 4995 },
        ],
      },
      style: {},
      metadata: { label: "TL_GAP" },
    };

    const rayWithLabel: DrawingRecord = {
      ...base,
      id: "ray-gap-1",
      type: "ray",
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 4985 },
          { role: "end", time: 1700000300, price: 4988 },
        ],
      },
      style: {},
      metadata: { label: "RAY_GAP" },
    };

    const pathWithLabel: DrawingRecord = {
      ...base,
      id: "path-gap-1",
      type: "path",
      coordinates: {
        anchors: [
          { role: "p0", time: 1700000000, price: 4970 },
          { role: "p1", time: 1700000300, price: 4975 },
        ],
      },
      style: {},
      metadata: { label: "PATH_GAP" },
    };

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [rectWithLabel, hlineWithLabel, tlWithLabel, rayWithLabel, pathWithLabel],
      selectedDrawingId: null,
      draft: null,
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    const { ctx, fillTexts, fillTextAlphas, fillRects, clipSpy, strokeClipCallCounts } =
      makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    expect(fillTexts).toEqual(["BT_2H", "PDH", "TL_GAP", "RAY_GAP", "PATH_GAP"]);
    // Only 1 fillRect for rectangle's translucent background; zero opaque text background rects
    expect(fillRects).toHaveLength(1);
    expect(fillTextAlphas).toEqual([
      { text: "BT_2H", alpha: 1 },
      { text: "PDH", alpha: 1 },
      { text: "TL_GAP", alpha: 1 },
      { text: "RAY_GAP", alpha: 1 },
      { text: "PATH_GAP", alpha: 1 },
    ]);
    // Outer plot clip + rectangle border + rectangle middleLine + hline + trendline + ray + path => >= 6 evenodd clips
    expect(clipSpy.mock.calls.filter((args) => args[0] === "evenodd").length).toBeGreaterThanOrEqual(6);
    // Every stroke/strokeRect for labeled items occurred AFTER at least one evenodd clip
    expect(strokeClipCallCounts.every((count) => count >= 2)).toBe(true);
  });

  it("renders all 4 corner handles on selected and draft rectangles and hit-tests virtual corners", () => {
    /**
     * Contract: Selected and draft rectangle drawings render 4 corner handles via drawAnchorHandles
     * at (start.x, start.y), (end.x, end.y), (start.x, end.y), and (end.x, start.y), and hitTestAt
     * resolves both virtual corners to RECTANGLE_CORNER_START_X_END_Y / RECTANGLE_CORNER_END_X_START_Y.
     * Defect caught: Selected/draft rectangles drawing only 2 handles or failing virtual-corner hit-tests.
     */
    const bars = [makeBar(1700000000, 5000), makeBar(1700000300, 5010)];
    const { chart, series } = makeChartSeriesMocks(bars);
    const rectDrawing: DrawingRecord = {
      id: "rect-4h-1",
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

    const primitive = new DrawingsOverlayPrimitive();
    primitive.attached({
      chart,
      series,
      requestUpdate: vi.fn(),
      horzScaleBehavior: {} as never,
    });
    primitive.setViewportSize(850, 470);
    primitive.setData({
      drawings: [rectDrawing],
      selectedDrawingId: "rect-4h-1",
      draft: {
        tool: "rectangle",
        anchors: [
          { role: "start", time: 1700000000, price: 5015 },
          { role: "end", time: 1700000300, price: 5025 },
        ],
      },
      bars,
      timeframeSec: 300,
      instrumentSpec: INSTRUMENT_SPECS.MES,
    });

    // Selected rect: start=(100, 200), end=(150, 160) -> virtual corners (100, 160) and (150, 200)
    expect(primitive.hitTestAt(100, 160)).toEqual({
      drawingId: "rect-4h-1",
      anchorRole: RECTANGLE_CORNER_START_X_END_Y,
    });
    expect(primitive.hitTestAt(150, 200)).toEqual({
      drawingId: "rect-4h-1",
      anchorRole: RECTANGLE_CORNER_END_X_START_Y,
    });

    const { ctx } = makeFakeCanvasContext();
    primitive.paneViews()[0]!.renderer()!.draw({
      useMediaCoordinateSpace: (cb: (scope: { context: CanvasRenderingContext2D; mediaSize: { width: number; height: number } }) => void) => {
        cb({ context: ctx, mediaSize: { width: 900, height: 500 } });
      },
    } as never);

    const arcPoints = vi.mocked(ctx.arc).mock.calls.map((args) => [args[0], args[1], args[2]]);
    // 4 handles for selected rectangle + 4 handles for draft rectangle = 8 handle arcs
    expect(arcPoints).toHaveLength(8);
    expect(arcPoints).toEqual(
      expect.arrayContaining([
        [100, 200, 4.5],
        [150, 160, 4.5],
        [100, 160, 4.5],
        [150, 200, 4.5],
        [100, 140, 4.5],
        [150, 100, 4.5],
        [100, 100, 4.5],
        [150, 140, 4.5],
      ]),
    );
  });
});
