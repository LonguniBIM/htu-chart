import type {
  IChartApiBase,
  IPrimitivePaneRenderer,
  IPrimitivePaneView,
  ISeriesApi,
  ISeriesPrimitive,
  ISeriesPrimitiveAxisView,
  SeriesAttachedParameter,
  SeriesOptionsMap,
  SeriesType,
  Time,
} from "lightweight-charts";

type MediaCanvasTarget = Parameters<IPrimitivePaneRenderer["draw"]>[0];
import type { OhlcvBar } from "../api/types";
import {
  computeFvgMidpoint,
  computeMeasureMetrics,
  computePositionMetrics,
  getDrawingHandleAnchors,
  hitTestDrawing,
  resolveDrawingExtendMode,
  timeToX,
  type ProjectedDrawingGeometry,
} from "./geometry";
import {
  hexToRgba,
  type DrawingDraft,
  type DrawingEndpointStyle,
  type DrawingExtendMode,
  type DrawingHitResult,
  type DrawingLineStyle,
  type DrawingRecord,
  type DrawingStyleConfig,
  type DrawingTextHAlign,
  type DrawingTextVAlign,
  type InstrumentDrawingSpec,
  type ProjectedAnchor,
} from "./types";

export interface DrawingsOverlayInput {
  drawings: readonly DrawingRecord[];
  selectedDrawingId: string | null;
  draft: DrawingDraft | null;
  overrideDrawing?: DrawingRecord | null;
  bars: readonly OhlcvBar[];
  timeframeSec: number;
  instrumentSpec: InstrumentDrawingSpec;
}

class DrawingPriceAxisView implements ISeriesPrimitiveAxisView {
  private readonly _coord: number | null;
  private readonly _text: string;
  private readonly _textColor: string;
  private readonly _backColor: string;

  constructor(
    coord: number | null,
    text: string,
    backColor: string,
    textColor = "#ffffff",
  ) {
    this._coord = coord;
    this._text = text;
    this._backColor = backColor;
    this._textColor = textColor;
  }

  coordinate(): number {
    return this._coord ?? -10000;
  }

  text(): string {
    return this._text;
  }

  textColor(): string {
    return this._textColor;
  }

  backColor(): string {
    return this._backColor;
  }

  visible(): boolean {
    return this._coord !== null && Number.isFinite(this._coord);
  }
}

function priceDecimals(tickSize: number): number {
  const str = tickSize.toString();
  const dot = str.indexOf(".");
  return dot === -1 ? 0 : Math.min(4, str.length - dot - 1);
}

function drawBadge(
  context: CanvasRenderingContext2D,
  text: string,
  x: number,
  y: number,
  backColor: string,
  textColor = "#f8fafc",
): void {
  context.font = "11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
  const metrics = context.measureText(text);
  const padX = 6;
  const boxH = 18;
  const boxW = metrics.width + padX * 2;
  const clampedX = Math.max(2, x);
  const clampedY = Math.max(2, y);
  context.fillStyle = backColor;
  context.fillRect(clampedX, clampedY, boxW, boxH);
  context.fillStyle = textColor;
  context.textBaseline = "middle";
  context.fillText(text, clampedX + padX, clampedY + boxH / 2);
}

function drawAnchorHandles(
  context: CanvasRenderingContext2D,
  anchors: readonly ProjectedAnchor[],
  strokeColor: string,
): void {
  for (const anchor of anchors) {
    context.beginPath();
    context.arc(anchor.x, anchor.y, 4.5, 0, Math.PI * 2);
    context.fillStyle = "#0f172a";
    context.fill();
    context.lineWidth = 2;
    context.strokeStyle = strokeColor;
    context.stroke();
  }
}

interface ResolvedDrawingStyle {
  color: string | null;
  opacity: number | null;
  borderEnabled: boolean;
  fillColor: string | null;
  fillOpacity: number | null;
  stopColor: string | null;
  stopOpacity: number | null;
  targetColor: string | null;
  targetOpacity: number | null;
  showBackground: boolean;
  showMiddleLine: boolean;
  middleLineColor: string;
  middleLineOpacity: number;
  middleLineWidth: number;
  middleLineStyle: DrawingLineStyle;
  leftEnd: DrawingEndpointStyle;
  rightEnd: DrawingEndpointStyle;
  textColor: string;
  fontSize: number;
  fontBold: boolean;
  fontItalic: boolean;
  textVAlign: DrawingTextVAlign;
  textHAlign: DrawingTextHAlign;
  lineWidth: number | null;
  lineStyle: DrawingLineStyle;
}

function clampUnit(value: unknown): number | null {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return null;
  }
  return Math.min(1, Math.max(0, value));
}

function resolveDrawingStyle(raw: Record<string, unknown> | undefined): ResolvedDrawingStyle {
  const style = (raw ?? {}) as DrawingStyleConfig;
  const color = typeof style.color === "string" && style.color.trim() ? style.color.trim() : null;
  const opacity = clampUnit(style.opacity);
  const borderEnabled = style.borderEnabled !== false;
  const fillColor =
    typeof style.fillColor === "string" && style.fillColor.trim() ? style.fillColor.trim() : null;
  const fillOpacity = clampUnit(style.fillOpacity);
  const stopColor =
    typeof style.stopColor === "string" && style.stopColor.trim() ? style.stopColor.trim() : null;
  const stopOpacity = clampUnit(style.stopOpacity);
  const targetColor =
    typeof style.targetColor === "string" && style.targetColor.trim()
      ? style.targetColor.trim()
      : null;
  const targetOpacity = clampUnit(style.targetOpacity);
  const showBackground = style.showBackground !== false;
  const showMiddleLine = style.showMiddleLine === true;
  const middleLineColor =
    typeof style.middleLineColor === "string" && style.middleLineColor.trim()
      ? style.middleLineColor.trim()
      : "#a855f7";
  const middleLineOpacity = clampUnit(style.middleLineOpacity) ?? 1;
  const middleLineWidth =
    typeof style.middleLineWidth === "number" &&
    Number.isFinite(style.middleLineWidth) &&
    style.middleLineWidth > 0
      ? Math.min(8, Math.max(0.5, style.middleLineWidth))
      : 1;
  const middleLineStyle: DrawingLineStyle =
    style.middleLineStyle === "solid" || style.middleLineStyle === "dotted"
      ? style.middleLineStyle
      : "dashed";
  const leftEnd: DrawingEndpointStyle = style.leftEnd === "arrow" ? "arrow" : "normal";
  const rightEnd: DrawingEndpointStyle = style.rightEnd === "arrow" ? "arrow" : "normal";
  const textColor =
    typeof style.textColor === "string" && style.textColor.trim()
      ? style.textColor.trim()
      : "#f8fafc";
  const fontSize =
    typeof style.fontSize === "number" && Number.isFinite(style.fontSize) && style.fontSize >= 8
      ? Math.min(36, Math.round(style.fontSize))
      : 11;
  const fontBold = style.fontBold === true;
  const fontItalic = style.fontItalic === true;
  const textVAlign: DrawingTextVAlign =
    style.textVAlign === "top" || style.textVAlign === "bottom" ? style.textVAlign : "middle";
  const textHAlign: DrawingTextHAlign =
    style.textHAlign === "left" || style.textHAlign === "right" ? style.textHAlign : "center";
  const lineWidth =
    typeof style.lineWidth === "number" && Number.isFinite(style.lineWidth) && style.lineWidth > 0
      ? Math.min(8, Math.max(0.5, style.lineWidth))
      : null;
  const lineStyle: DrawingLineStyle =
    style.lineStyle === "dashed" || style.lineStyle === "dotted" ? style.lineStyle : "solid";
  return {
    color,
    opacity,
    borderEnabled,
    fillColor,
    fillOpacity,
    stopColor,
    stopOpacity,
    targetColor,
    targetOpacity,
    showBackground,
    showMiddleLine,
    middleLineColor,
    middleLineOpacity,
    middleLineWidth,
    middleLineStyle,
    leftEnd,
    rightEnd,
    textColor,
    fontSize,
    fontBold,
    fontItalic,
    textVAlign,
    textHAlign,
    lineWidth,
    lineStyle,
  };
}

function applyLineDash(context: CanvasRenderingContext2D, lineStyle: DrawingLineStyle): void {
  if (typeof context.setLineDash !== "function") {
    return;
  }
  if (lineStyle === "dashed") {
    context.setLineDash([6, 4]);
  } else if (lineStyle === "dotted") {
    context.setLineDash([2, 3]);
  } else {
    context.setLineDash([]);
  }
}

function drawArrowHead(
  context: CanvasRenderingContext2D,
  fromX: number,
  fromY: number,
  toX: number,
  toY: number,
  color: string,
  lineWidth: number,
): void {
  const dx = toX - fromX;
  const dy = toY - fromY;
  if (Math.hypot(dx, dy) < 1e-3) {
    return;
  }
  const angle = Math.atan2(dy, dx);
  const headLen = Math.max(8, lineWidth * 3.5);
  const spread = 0.42;
  context.save();
  context.strokeStyle = color;
  context.lineWidth = lineWidth;
  context.beginPath();
  context.moveTo(toX, toY);
  context.lineTo(
    toX - headLen * Math.cos(angle - spread),
    toY - headLen * Math.sin(angle - spread),
  );
  context.moveTo(toX, toY);
  context.lineTo(
    toX - headLen * Math.cos(angle + spread),
    toY - headLen * Math.sin(angle + spread),
  );
  context.stroke();
  context.restore();
}

export interface StyledTextBox {
  boxX: number;
  boxY: number;
  boxW: number;
  boxH: number;
  padX: number;
  padY: number;
  lineH: number;
  lines: readonly string[];
  font: string;
}

export interface StyledTextMeasureStyle {
  fontSize: number;
  fontBold: boolean;
  fontItalic: boolean;
  textHAlign: DrawingTextHAlign;
}

export function measureStyledTextBox(
  context: CanvasRenderingContext2D,
  text: string,
  anchorX: number,
  anchorY: number,
  style: StyledTextMeasureStyle,
): StyledTextBox {
  const lines = text.split("\n");
  const prefix = `${style.fontItalic ? "italic " : ""}${style.fontBold ? "bold " : ""}`;
  const font = `${prefix}${style.fontSize}px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace`;
  context.save();
  context.font = font;
  let maxW = 0;
  for (const line of lines) {
    const w = context.measureText(line).width;
    if (w > maxW) {
      maxW = w;
    }
  }
  context.restore();
  const padX = 6;
  const padY = 4;
  const lineH = Math.max(14, style.fontSize + 4);
  const boxW = maxW + padX * 2;
  const boxH = lines.length * lineH + padY * 2;
  let rawX = anchorX;
  if (style.textHAlign === "center") {
    rawX = anchorX - boxW / 2;
  } else if (style.textHAlign === "right") {
    rawX = anchorX - boxW;
  }
  const boxX = Math.max(2, rawX);
  const boxY = Math.max(2, anchorY);
  return { boxX, boxY, boxW, boxH, padX, padY, lineH, lines, font };
}

export function withTextGapClip(
  context: CanvasRenderingContext2D,
  mediaWidth: number,
  mediaHeight: number,
  gapBox: StyledTextBox | null,
  drawFn: () => void,
): void {
  if (gapBox === null) {
    drawFn();
    return;
  }
  context.save();
  context.beginPath();
  context.rect(-4096, -4096, mediaWidth + 8192, mediaHeight + 8192);
  context.rect(gapBox.boxX, gapBox.boxY, gapBox.boxW, gapBox.boxH);
  context.clip("evenodd");
  try {
    drawFn();
  } finally {
    context.restore();
  }
}

function drawStyledText(
  context: CanvasRenderingContext2D,
  text: string,
  anchorX: number,
  anchorY: number,
  style: ResolvedDrawingStyle,
  backColor: string | null,
  measured?: StyledTextBox,
): StyledTextBox {
  const box = measured ?? measureStyledTextBox(context, text, anchorX, anchorY, style);
  context.save();
  context.globalAlpha = 1;
  context.font = box.font;
  if (backColor !== null) {
    context.fillStyle = backColor;
    context.fillRect(box.boxX, box.boxY, box.boxW, box.boxH);
  }
  context.fillStyle = style.textColor;
  context.textBaseline = "middle";
  for (let i = 0; i < box.lines.length; i += 1) {
    const lineText = box.lines[i]!;
    const lineWidth = context.measureText(lineText).width;
    let textX = box.boxX + box.padX;
    if (style.textHAlign === "center") {
      textX = box.boxX + (box.boxW - lineWidth) / 2;
    } else if (style.textHAlign === "right") {
      textX = box.boxX + box.boxW - box.padX - lineWidth;
    }
    context.fillText(lineText, textX, box.boxY + box.padY + box.lineH * (i + 0.5));
  }
  context.restore();
  return box;
}

function resolveExtendedSegment(
  startX: number,
  startY: number,
  endX: number,
  endY: number,
  extendMode: DrawingExtendMode,
  mediaWidth: number,
  mediaHeight: number,
): { x1: number; y1: number; x2: number; y2: number } {
  if (extendMode === "none") {
    return { x1: startX, y1: startY, x2: endX, y2: endY };
  }
  const leftPt = startX <= endX ? { x: startX, y: startY } : { x: endX, y: endY };
  const rightPt = startX <= endX ? { x: endX, y: endY } : { x: startX, y: startY };
  const dx = rightPt.x - leftPt.x;
  const dy = rightPt.y - leftPt.y;
  const mag = Math.hypot(dx, dy);
  if (mag <= 0.001) {
    return { x1: startX, y1: startY, x2: endX, y2: endY };
  }
  const farDist = Math.max(mediaWidth, mediaHeight, 2000) * 2 + Math.abs(leftPt.x) + Math.abs(leftPt.y);
  const ux = dx / mag;
  const uy = dy / mag;
  const x1 = extendMode === "left" || extendMode === "both" ? leftPt.x - ux * farDist : leftPt.x;
  const y1 = extendMode === "left" || extendMode === "both" ? leftPt.y - uy * farDist : leftPt.y;
  const x2 = extendMode === "right" || extendMode === "both" ? rightPt.x + ux * farDist : rightPt.x;
  const y2 = extendMode === "right" || extendMode === "both" ? rightPt.y + uy * farDist : rightPt.y;
  return { x1, y1, x2, y2 };
}

function renderProjectedItem(
  context: CanvasRenderingContext2D,
  mediaWidth: number,
  mediaHeight: number,
  item: ProjectedDrawingGeometry,
  options: {
    selected: boolean;
    isDraft: boolean;
    bars: readonly OhlcvBar[];
    timeframeSec: number;
    instrumentSpec: InstrumentDrawingSpec;
    series: ISeriesApi<keyof SeriesOptionsMap, Time>;
  },
): void {
  const { drawing, anchors } = item;
  const { selected, isDraft, bars, timeframeSec, instrumentSpec, series } = options;
  const decimals = priceDecimals(instrumentSpec.tickSize);
  const style = resolveDrawingStyle(drawing.style);
  const baseStroke = style.color ?? (selected ? "#facc15" : "#38bdf8");
  const accentStroke = style.opacity !== null ? hexToRgba(baseStroke, style.opacity) : baseStroke;
  const lineStrokeWidth = (style.lineWidth ?? 1.5) + (selected ? 0.5 : 0);
  const boxStrokeWidth =
    style.lineWidth !== null ? style.lineWidth + (selected ? 0.5 : 0) : selected ? 2 : 1.25;
  const customLabel =
    typeof drawing.metadata?.label === "string" && drawing.metadata.label.trim()
      ? drawing.metadata.label.trim()
      : null;

  context.save();
  if (isDraft) {
    context.globalAlpha = 0.85;
  }

  if (drawing.type === "hline" && anchors[0] !== undefined) {
    const level = anchors[0];
    const hStrokeBase = style.color ?? (selected ? "#facc15" : "#38bdf8");
    const hStroke = style.opacity !== null ? hexToRgba(hStrokeBase, style.opacity) : hStrokeBase;
    const label = customLabel ?? level.price.toFixed(decimals);
    const hStyle = { ...style, textHAlign: "left" as const };
    const labelX = 8;
    const labelY = Math.max(4, level.y - style.fontSize - 8);
    const labelBox =
      customLabel !== null ? measureStyledTextBox(context, label, labelX, labelY, hStyle) : null;
    withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
      context.save();
      applyLineDash(context, style.lineStyle);
      context.beginPath();
      context.strokeStyle = hStroke;
      context.lineWidth = lineStrokeWidth;
      context.moveTo(0, level.y);
      context.lineTo(mediaWidth, level.y);
      context.stroke();
      context.restore();
    });
    drawStyledText(context, label, labelX, labelY, hStyle, null, labelBox ?? undefined);
  } else if (drawing.type === "vline" && anchors[0] !== undefined) {
    const level = anchors[0];
    const vStrokeBase = style.color ?? (selected ? "#facc15" : "#38bdf8");
    const vStroke = style.opacity !== null ? hexToRgba(vStrokeBase, style.opacity) : vStrokeBase;
    const vStyle = { ...style, textHAlign: "left" as const };
    const labelX = Math.min(Math.max(4, level.x + 6), Math.max(4, mediaWidth - 40));
    const labelY = 12;
    const labelBox =
      customLabel !== null
        ? measureStyledTextBox(context, customLabel, labelX, labelY, vStyle)
        : null;
    withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
      context.save();
      applyLineDash(context, style.lineStyle);
      context.beginPath();
      context.strokeStyle = vStroke;
      context.lineWidth = lineStrokeWidth;
      context.moveTo(level.x, 0);
      context.lineTo(level.x, mediaHeight);
      context.stroke();
      context.restore();
    });
    if (customLabel !== null && labelBox !== null) {
      drawStyledText(context, customLabel, labelX, labelY, vStyle, null, labelBox);
    }
  } else if (drawing.type === "trendline" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const extendMode = resolveDrawingExtendMode(drawing);
    const seg = resolveExtendedSegment(
      start.x,
      start.y,
      end.x,
      end.y,
      extendMode,
      mediaWidth,
      mediaHeight,
    );
    let labelAnchor: { x: number; y: number } | null = null;
    let labelBox: StyledTextBox | null = null;
    if (customLabel !== null) {
      const anchorX =
        style.textHAlign === "left"
          ? Math.min(start.x, end.x) + 4
          : style.textHAlign === "right"
            ? Math.max(start.x, end.x) - 4
            : (start.x + end.x) / 2;
      const baseMidY = (start.y + end.y) / 2;
      const anchorY =
        style.textVAlign === "top"
          ? Math.max(4, baseMidY - style.fontSize - 14)
          : style.textVAlign === "bottom"
            ? baseMidY + 8
            : Math.max(4, baseMidY - 12);
      labelAnchor = { x: anchorX, y: anchorY };
      labelBox = measureStyledTextBox(context, customLabel, anchorX, anchorY, style);
    }

    withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
      context.save();
      applyLineDash(context, style.lineStyle);
      context.beginPath();
      context.strokeStyle = accentStroke;
      context.lineWidth = lineStrokeWidth;
      context.moveTo(seg.x1, seg.y1);
      context.lineTo(seg.x2, seg.y2);
      context.stroke();
      context.restore();

      if (style.leftEnd === "arrow") {
        drawArrowHead(context, end.x, end.y, start.x, start.y, accentStroke, lineStrokeWidth);
      }
      if (style.rightEnd === "arrow") {
        drawArrowHead(context, start.x, start.y, end.x, end.y, accentStroke, lineStrokeWidth);
      }
    });

    if (drawing.metadata?.showMiddlePoint === true) {
      context.beginPath();
      context.arc((start.x + end.x) / 2, (start.y + end.y) / 2, 4, 0, Math.PI * 2);
      context.fillStyle = accentStroke;
      context.fill();
    }
    if (customLabel !== null && labelAnchor !== null && labelBox !== null) {
      drawStyledText(context, customLabel, labelAnchor.x, labelAnchor.y, style, null, labelBox);
    }
    const statsMode = drawing.metadata?.statsMode;
    const showStats =
      (statsMode === "compact" || statsMode === "full") &&
      (drawing.metadata?.alwaysShowStats === true || selected);
    if (showStats) {
      const metrics = computeMeasureMetrics(start, end, bars, timeframeSec, instrumentSpec);
      const sign = metrics.priceDelta >= 0 ? "+" : "";
      const statsText =
        statsMode === "compact"
          ? `${sign}${metrics.priceDelta.toFixed(decimals)} (${sign}${metrics.pctChange.toFixed(2)}%)`
          : `${sign}${metrics.priceDelta.toFixed(decimals)} (${sign}${metrics.pctChange.toFixed(2)}%) | ${sign}${metrics.ticks.toFixed(0)}t | ${metrics.barCount} bars | ${metrics.durationLabel}`;
      const statsPos = drawing.metadata?.statsPosition;
      const statsX =
        statsPos === "left"
          ? Math.min(start.x, end.x)
          : statsPos === "center"
            ? (start.x + end.x) / 2 - 48
            : Math.max(start.x, end.x) + 6;
      const statsY =
        statsPos === "left"
          ? Math.min(start.y, end.y) - 22
          : statsPos === "center"
            ? (start.y + end.y) / 2 + 12
            : end.y - 10;
      drawBadge(context, statsText, statsX, statsY, "rgba(15, 23, 42, 0.90)", style.textColor);
    }
  } else if (drawing.type === "ray" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const dx = end.x - start.x;
    const dy = end.y - start.y;
    const mag = Math.hypot(dx, dy);
    const farDist = Math.max(mediaWidth, mediaHeight, 2000) * 2 + Math.abs(start.x) + Math.abs(start.y);
    const rayEndX = mag > 0.001 ? start.x + (dx / mag) * farDist : end.x;
    const rayEndY = mag > 0.001 ? start.y + (dy / mag) * farDist : end.y;
    const rayStyle = { ...style, textHAlign: "left" as const };
    const labelX = start.x + 8;
    const labelY = Math.max(4, start.y - 20);
    const labelBox =
      customLabel !== null
        ? measureStyledTextBox(context, customLabel, labelX, labelY, rayStyle)
        : null;
    withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
      context.save();
      applyLineDash(context, style.lineStyle);
      context.beginPath();
      context.strokeStyle = accentStroke;
      context.lineWidth = lineStrokeWidth;
      context.moveTo(start.x, start.y);
      context.lineTo(rayEndX, rayEndY);
      context.stroke();
      context.restore();
      if (style.leftEnd === "arrow") {
        drawArrowHead(context, end.x, end.y, start.x, start.y, accentStroke, lineStrokeWidth);
      }
      if (style.rightEnd === "arrow") {
        drawArrowHead(context, start.x, start.y, end.x, end.y, accentStroke, lineStrokeWidth);
      }
    });
    if (customLabel !== null && labelBox !== null) {
      drawStyledText(context, customLabel, labelX, labelY, rayStyle, null, labelBox);
    }
  } else if (drawing.type === "path" && anchors.length >= 2) {
    const labelX = (anchors[0]!.x + anchors[1]!.x) / 2;
    const labelY = Math.max(4, (anchors[0]!.y + anchors[1]!.y) / 2 - style.fontSize - 10);
    const labelBox =
      customLabel !== null
        ? measureStyledTextBox(context, customLabel, labelX, labelY, style)
        : null;
    withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
      context.save();
      applyLineDash(context, style.lineStyle);
      context.beginPath();
      context.strokeStyle = accentStroke;
      context.lineWidth = lineStrokeWidth;
      context.moveTo(anchors[0]!.x, anchors[0]!.y);
      for (let i = 1; i < anchors.length; i += 1) {
        context.lineTo(anchors[i]!.x, anchors[i]!.y);
      }
      context.stroke();
      context.restore();
      if (style.leftEnd === "arrow") {
        drawArrowHead(
          context,
          anchors[1]!.x,
          anchors[1]!.y,
          anchors[0]!.x,
          anchors[0]!.y,
          accentStroke,
          lineStrokeWidth,
        );
      }
      const rawRightEnd = (drawing.style as DrawingStyleConfig | undefined)?.rightEnd;
      const effectiveRightEnd = rawRightEnd === "normal" ? "normal" : "arrow";
      if (effectiveRightEnd === "arrow") {
        const prev = anchors[anchors.length - 2]!;
        const last = anchors[anchors.length - 1]!;
        drawArrowHead(context, prev.x, prev.y, last.x, last.y, accentStroke, lineStrokeWidth);
      }
    });
    if (customLabel !== null && labelBox !== null) {
      drawStyledText(context, customLabel, labelX, labelY, style, null, labelBox);
    }
  } else if (drawing.type === "rectangle" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const extendMode = resolveDrawingExtendMode(drawing);
    const minX =
      extendMode === "left" || extendMode === "both" ? 0 : Math.min(start.x, end.x);
    const maxX =
      extendMode === "right" || extendMode === "both"
        ? Math.max(mediaWidth, start.x, end.x)
        : Math.max(start.x, end.x);
    const minY = Math.min(start.y, end.y);
    const maxY = Math.max(start.y, end.y);
    const width = Math.max(2, maxX - minX);
    const height = Math.max(2, maxY - minY);

    if (style.showBackground) {
      context.fillStyle = hexToRgba(style.fillColor ?? "#a855f7", style.fillOpacity ?? 0.20);
      context.fillRect(minX, minY, width, height);
    }

    let labelCoords: { x: number; y: number } | null = null;
    let labelBox: StyledTextBox | null = null;
    if (customLabel !== null) {
      const textX =
        style.textHAlign === "left"
          ? minX + 6
          : style.textHAlign === "right"
            ? minX + width - 6
            : minX + width / 2;
      const lineCount = customLabel.split("\n").length;
      const blockH = lineCount * Math.max(14, style.fontSize + 4) + 8;
      const textY =
        style.textVAlign === "top"
          ? minY + 4
          : style.textVAlign === "bottom"
            ? Math.max(minY + 4, maxY - blockH - 4)
            : minY + Math.max(4, (height - blockH) / 2);
      labelCoords = { x: textX, y: textY };
      labelBox = measureStyledTextBox(context, customLabel, textX, textY, style);
    }

    if (style.borderEnabled) {
      const borderBase = style.color ?? (selected ? "#facc15" : "#a855f7");
      withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
        context.save();
        applyLineDash(context, style.lineStyle);
        context.strokeStyle =
          style.opacity !== null ? hexToRgba(borderBase, style.opacity) : borderBase;
        context.lineWidth = boxStrokeWidth;
        context.strokeRect(minX, minY, width, height);
        context.restore();
      });
    }
    if (style.showMiddleLine) {
      const midY = (minY + maxY) / 2;
      withTextGapClip(context, mediaWidth, mediaHeight, labelBox, () => {
        context.save();
        applyLineDash(context, style.middleLineStyle);
        context.beginPath();
        context.strokeStyle = hexToRgba(style.middleLineColor, style.middleLineOpacity);
        context.lineWidth = style.middleLineWidth;
        context.moveTo(minX, midY);
        context.lineTo(minX + width, midY);
        context.stroke();
        context.restore();
      });
    }
    if (customLabel !== null && labelCoords !== null && labelBox !== null) {
      drawStyledText(context, customLabel, labelCoords.x, labelCoords.y, style, null, labelBox);
    }
  } else if (drawing.type === "fvg_box" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const preset =
      typeof drawing.metadata?.direction === "string"
        ? drawing.metadata.direction
        : typeof drawing.metadata?.preset === "string"
          ? drawing.metadata.preset
          : "auto";
    const isBullish =
      preset === "bullish" ? true : preset === "bearish" ? false : end.price >= start.price;
    const extendMode = resolveDrawingExtendMode(drawing);
    const minX =
      extendMode === "left" || extendMode === "both" ? 0 : Math.min(start.x, end.x);
    const maxX =
      extendMode === "right" || extendMode === "both"
        ? Math.max(mediaWidth, start.x, end.x)
        : Math.max(start.x, end.x);
    const minY = Math.min(start.y, end.y);
    const maxY = Math.max(start.y, end.y);
    const width = Math.max(2, maxX - minX);
    const height = Math.max(2, maxY - minY);

    if (style.showBackground) {
      context.fillStyle =
        style.fillColor !== null || style.fillOpacity !== null
          ? hexToRgba(
              style.fillColor ?? (isBullish ? "#22c55e" : "#ef4444"),
              style.fillOpacity ?? 0.22,
            )
          : isBullish
            ? "rgba(34, 197, 94, 0.22)"
            : "rgba(239, 68, 68, 0.22)";
      context.fillRect(minX, minY, width, height);
    }
    if (style.borderEnabled) {
      const fvgBorderBase = style.color ?? (selected ? "#facc15" : isBullish ? "#22c55e" : "#ef4444");
      context.save();
      applyLineDash(context, style.lineStyle);
      context.strokeStyle =
        style.opacity !== null ? hexToRgba(fvgBorderBase, style.opacity) : fvgBorderBase;
      context.lineWidth = boxStrokeWidth;
      context.strokeRect(minX, minY, width, height);
      context.restore();
    }

    const midPrice = computeFvgMidpoint(start.price, end.price);
    const midCoord = series.priceToCoordinate(midPrice);
    const midY = midCoord !== null ? Number(midCoord) : (minY + maxY) / 2;
    context.save();
    context.setLineDash([5, 4]);
    context.beginPath();
    context.strokeStyle = style.color ?? (isBullish ? "#4ade80" : "#f87171");
    context.lineWidth = 1;
    context.moveTo(minX, midY);
    context.lineTo(minX + width, midY);
    context.stroke();
    context.restore();

    const ceLabel =
      customLabel !== null
        ? `${customLabel} · CE ${midPrice.toFixed(Math.max(2, decimals))}`
        : `${isBullish ? "Bullish" : "Bearish"} FVG · CE ${midPrice.toFixed(Math.max(2, decimals))}`;
    drawBadge(
      context,
      ceLabel,
      minX + 4,
      Math.max(2, midY - 18),
      isBullish ? "rgba(21, 128, 61, 0.85)" : "rgba(185, 28, 28, 0.85)",
      style.textColor,
    );
  } else if (drawing.type === "order_block" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const extendMode = resolveDrawingExtendMode(drawing);
    const minX =
      extendMode === "left" || extendMode === "both" ? 0 : Math.min(start.x, end.x);
    const maxX =
      extendMode === "right" || extendMode === "both"
        ? Math.max(mediaWidth, start.x, end.x)
        : Math.max(start.x, end.x);
    const minY = Math.min(start.y, end.y);
    const maxY = Math.max(start.y, end.y);
    const width = Math.max(2, maxX - minX);
    const height = Math.max(2, maxY - minY);

    if (style.showBackground) {
      context.fillStyle =
        style.fillColor !== null || style.fillOpacity !== null
          ? hexToRgba(style.fillColor ?? "#a855f7", style.fillOpacity ?? 0.20)
          : "rgba(168, 85, 247, 0.20)";
      context.fillRect(minX, minY, width, height);
    }
    if (style.borderEnabled) {
      const obBorderBase = style.color ?? (selected ? "#facc15" : "#a855f7");
      context.save();
      applyLineDash(context, style.lineStyle);
      context.strokeStyle =
        style.opacity !== null ? hexToRgba(obBorderBase, style.opacity) : obBorderBase;
      context.lineWidth = boxStrokeWidth;
      context.strokeRect(minX, minY, width, height);
      context.restore();
    }
    if (style.showMiddleLine) {
      const midY = (minY + maxY) / 2;
      context.save();
      applyLineDash(context, style.middleLineStyle);
      context.beginPath();
      context.strokeStyle = hexToRgba(style.middleLineColor, style.middleLineOpacity);
      context.lineWidth = style.middleLineWidth;
      context.moveTo(minX, midY);
      context.lineTo(minX + width, midY);
      context.stroke();
      context.restore();
    }

    drawBadge(
      context,
      customLabel ?? "OB",
      minX + 4,
      minY + 4,
      "rgba(126, 34, 206, 0.88)",
      style.textColor,
    );
  } else if (
    (drawing.type === "long_position" || drawing.type === "short_position") &&
    anchors.length >= 3
  ) {
    const entry = anchors.find((a) => a.role === "entry") ?? anchors[0]!;
    const target = anchors.find((a) => a.role === "target") ?? anchors[1]!;
    const stop = anchors.find((a) => a.role === "stop") ?? anchors[2]!;
    const minX = Math.min(entry.x, target.x, stop.x);
    const rawMaxX = Math.max(entry.x, target.x, stop.x);
    const maxX = rawMaxX - minX < 24 ? minX + 80 : rawMaxX;
    const width = maxX - minX;

    const targetBase = style.targetColor ?? "#22c55e";
    const targetAlpha = style.targetOpacity ?? 0.22;
    const stopBase = style.stopColor ?? "#ef4444";
    const stopAlpha = style.stopOpacity ?? 0.22;
    const dividerColor = style.color ?? (selected ? "#facc15" : "#94a3b8");

    // Reward (TP) box
    const tpTop = Math.min(entry.y, target.y);
    const tpHeight = Math.max(2, Math.abs(target.y - entry.y));
    context.fillStyle = hexToRgba(targetBase, targetAlpha);
    context.fillRect(minX, tpTop, width, tpHeight);
    context.strokeStyle = selected ? "#facc15" : targetBase;
    context.lineWidth = style.lineWidth !== null ? style.lineWidth : selected ? 1.75 : 1;
    context.strokeRect(minX, tpTop, width, tpHeight);

    // Risk (SL) box
    const slTop = Math.min(entry.y, stop.y);
    const slHeight = Math.max(2, Math.abs(stop.y - entry.y));
    context.fillStyle = hexToRgba(stopBase, stopAlpha);
    context.fillRect(minX, slTop, width, slHeight);
    context.strokeStyle = selected ? "#facc15" : stopBase;
    context.lineWidth = style.lineWidth !== null ? style.lineWidth : selected ? 1.75 : 1;
    context.strokeRect(minX, slTop, width, slHeight);

    // Entry divider line
    context.save();
    applyLineDash(context, style.lineStyle);
    context.beginPath();
    context.strokeStyle = style.opacity !== null ? hexToRgba(dividerColor, style.opacity) : dividerColor;
    context.lineWidth = style.lineWidth ?? 1.5;
    context.moveTo(minX, entry.y);
    context.lineTo(maxX, entry.y);
    context.stroke();
    context.restore();

    const meta = drawing.metadata ?? {};
    const accountSize =
      typeof meta.accountSize === "number" && Number.isFinite(meta.accountSize) && meta.accountSize > 0
        ? meta.accountSize
        : 1000;
    const lotSize =
      typeof meta.lotSize === "number" && Number.isFinite(meta.lotSize) && meta.lotSize > 0
        ? meta.lotSize
        : 1;
    const riskAmount =
      typeof meta.riskAmount === "number" && Number.isFinite(meta.riskAmount) && meta.riskAmount > 0
        ? meta.riskAmount
        : 25;
    const riskType = meta.riskType === "currency" ? "currency" : "percent";
    const statsMode =
      meta.statsMode === "hidden" || meta.statsMode === "compact" ? meta.statsMode : "full";
    const compactStats = meta.compactStatsMode !== false;
    const alwaysShowStats = meta.alwaysShowStats === true;

    const posMetrics = computePositionMetrics(
      drawing.type,
      entry.price,
      target.price,
      stop.price,
      instrumentSpec,
      1,
    );
    const riskDollarsBudget =
      riskType === "percent" ? (accountSize * riskAmount) / 100 : riskAmount;
    const oneContractRisk = Math.max(posMetrics.dollarRisk * lotSize, 1e-6);
    const qty = riskDollarsBudget / oneContractRisk;
    const qtyPrec =
      meta.qtyPrecision === "0"
        ? 0
        : meta.qtyPrecision === "1"
          ? 1
          : meta.qtyPrecision === "2"
            ? 2
            : 2;
    const tpPct = entry.price > 0 ? (posMetrics.rewardPrice / entry.price) * 100 : 0;
    const slPct = entry.price > 0 ? (posMetrics.riskPrice / entry.price) * 100 : 0;
    const rewardTotalUsd = qty * posMetrics.dollarReward * lotSize;
    const riskTotalUsd = qty * posMetrics.dollarRisk * lotSize;

    const showPositionBadges = statsMode !== "hidden" && (selected || alwaysShowStats);
    if (showPositionBadges) {
      const centerX = minX + width / 2;
      const isLong = drawing.type === "long_position";
      const tpBadgeY = isLong ? Math.max(4, target.y - 22) : Math.min(mediaHeight - 24, target.y + 4);
      const slBadgeY = isLong ? Math.min(mediaHeight - 24, stop.y + 4) : Math.max(4, stop.y - 22);

      const tpText = compactStats
        ? `Target: ${posMetrics.rewardPrice.toFixed(decimals)} (${tpPct.toFixed(2)}%) ${posMetrics.rewardTicks.toFixed(0)}t | $${(accountSize + rewardTotalUsd).toFixed(2)}`
        : `Target: +${posMetrics.rewardPrice.toFixed(decimals)} (+${tpPct.toFixed(2)}%) · ${posMetrics.rewardTicks.toFixed(0)} ticks · Amount: $${(accountSize + rewardTotalUsd).toFixed(2)}`;
      const slText = compactStats
        ? `Stop: ${posMetrics.riskPrice.toFixed(decimals)} (${slPct.toFixed(2)}%) ${posMetrics.riskTicks.toFixed(0)}t | $${(accountSize - riskTotalUsd).toFixed(2)}`
        : `Stop: -${posMetrics.riskPrice.toFixed(decimals)} (-${slPct.toFixed(2)}%) · ${posMetrics.riskTicks.toFixed(0)} ticks · Amount: $${(accountSize - riskTotalUsd).toFixed(2)}`;
      const prefix = customLabel !== null ? `${customLabel} | ` : "";
      const centerText = compactStats
        ? `${prefix}R:R ${posMetrics.rrRatio.toFixed(2)} · Qty ${qty.toFixed(qtyPrec)}`
        : `${prefix}R:R ${posMetrics.rrRatio.toFixed(2)} · Qty ${qty.toFixed(qtyPrec)} · Risk $${riskTotalUsd.toFixed(2)}`;

      drawBadge(context, tpText, minX, tpBadgeY, hexToRgba(targetBase, 0.92), style.textColor);
      drawBadge(context, slText, minX, slBadgeY, hexToRgba(stopBase, 0.92), style.textColor);
      drawBadge(
        context,
        centerText,
        Math.max(minX, centerX - 64),
        Math.max(4, entry.y - 11),
        "rgba(15, 23, 42, 0.92)",
        style.textColor,
      );
    }
  } else if (drawing.type === "measure" && anchors[0] && anchors[1]) {
    const [start, end] = anchors;
    const minX = Math.min(start.x, end.x);
    const maxX = Math.max(start.x, end.x);
    const minY = Math.min(start.y, end.y);
    const maxY = Math.max(start.y, end.y);
    const width = Math.max(2, maxX - minX);
    const height = Math.max(2, maxY - minY);

    context.fillStyle =
      style.fillColor !== null || style.fillOpacity !== null
        ? hexToRgba(style.fillColor ?? "#3b82f6", style.fillOpacity ?? 0.16)
        : "rgba(59, 130, 246, 0.16)";
    context.fillRect(minX, minY, width, height);
    context.save();
    applyLineDash(context, style.lineStyle);
    context.strokeStyle = style.color ?? (selected ? "#facc15" : "#60a5fa");
    context.lineWidth = boxStrokeWidth;
    context.strokeRect(minX, minY, width, height);
    context.restore();

    context.save();
    context.setLineDash([4, 3]);
    context.beginPath();
    context.moveTo(start.x, start.y);
    context.lineTo(end.x, end.y);
    context.stroke();
    context.restore();

    const metrics = computeMeasureMetrics(start, end, bars, timeframeSec, instrumentSpec);
    const sign = metrics.priceDelta >= 0 ? "+" : "";
    const prefix = customLabel !== null ? `${customLabel} | ` : "";
    const hudText =
      `${prefix}${sign}${metrics.priceDelta.toFixed(decimals)} (${sign}${metrics.pctChange.toFixed(2)}%) | ` +
      `${sign}${metrics.ticks.toFixed(0)}t | ${metrics.barCount} bars | ${metrics.durationLabel}`;
    drawBadge(
      context,
      hudText,
      minX,
      Math.max(4, minY - 22),
      metrics.priceDelta >= 0 ? "rgba(21, 128, 61, 0.90)" : "rgba(185, 28, 28, 0.90)",
      style.textColor,
    );
  }

  if (selected || isDraft) {
    drawAnchorHandles(context, getDrawingHandleAnchors(item), selected ? "#facc15" : "#38bdf8");
  }
  context.restore();
}

class DrawingsPaneRenderer implements IPrimitivePaneRenderer {
  private readonly _overlay: DrawingsOverlayPrimitive;

  constructor(overlay: DrawingsOverlayPrimitive) {
    this._overlay = overlay;
  }

  draw(target: MediaCanvasTarget): void {
    const snapshot = this._overlay.getRenderSnapshot();
    if (snapshot.series === null) {
      return;
    }
    const series = snapshot.series;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      const plotWidth = Math.min(mediaSize.width, snapshot.viewportWidth);
      const plotHeight = Math.min(mediaSize.height, snapshot.viewportHeight);
      if (plotWidth <= 0 || plotHeight <= 0) {
        return;
      }
      context.save();
      if (typeof context.rect === "function" && typeof context.clip === "function") {
        context.beginPath();
        context.rect(0, 0, plotWidth, plotHeight);
        context.clip();
      }
      for (const item of snapshot.projectedDrawings) {
        renderProjectedItem(context, plotWidth, plotHeight, item, {
          selected: item.drawing.id === snapshot.selectedDrawingId,
          isDraft: false,
          bars: snapshot.bars,
          timeframeSec: snapshot.timeframeSec,
          instrumentSpec: snapshot.instrumentSpec,
          series,
        });
      }
      if (snapshot.projectedDraft !== null) {
        renderProjectedItem(context, plotWidth, plotHeight, snapshot.projectedDraft, {
          selected: false,
          isDraft: true,
          bars: snapshot.bars,
          timeframeSec: snapshot.timeframeSec,
          instrumentSpec: snapshot.instrumentSpec,
          series,
        });
      }
      context.restore();
    });
  }
}

class DrawingsPaneView implements IPrimitivePaneView {
  private readonly _renderer: DrawingsPaneRenderer;

  constructor(overlay: DrawingsOverlayPrimitive) {
    this._renderer = new DrawingsPaneRenderer(overlay);
  }

  zOrder(): "top" {
    return "top";
  }

  renderer(): IPrimitivePaneRenderer {
    return this._renderer;
  }
}

/**
 * Lightweight Charts v5 ISeriesPrimitive rendering persisted domain-coordinate drawings,
 * active interactive drafts, and right-axis price tags.
 */
export class DrawingsOverlayPrimitive implements ISeriesPrimitive<Time> {
  private _chart: IChartApiBase<Time> | null = null;
  private _series: ISeriesApi<SeriesType, Time> | null = null;
  private _requestUpdate: (() => void) | null = null;
  private readonly _paneView: DrawingsPaneView;

  private _drawings: readonly DrawingRecord[] = [];
  private _selectedDrawingId: string | null = null;
  private _draft: DrawingDraft | null = null;
  private _overrideDrawing: DrawingRecord | null = null;
  private _bars: readonly OhlcvBar[] = [];
  private _timeframeSec = 300;
  private _instrumentSpec: InstrumentDrawingSpec = { tickSize: 0.25, tickValue: 1.25 };
  private _viewportWidth = 800;
  private _viewportHeight = 600;

  private _projectedDrawings: ProjectedDrawingGeometry[] = [];
  private _projectedDraft: ProjectedDrawingGeometry | null = null;
  private _priceAxisViews: ISeriesPrimitiveAxisView[] = [];

  constructor() {
    this._paneView = new DrawingsPaneView(this);
  }

  attached(param: SeriesAttachedParameter<Time, SeriesType>): void {
    this._chart = param.chart;
    this._series = param.series;
    this._requestUpdate = param.requestUpdate;
    this.updateAllViews();
  }

  detached(): void {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._projectedDrawings = [];
    this._projectedDraft = null;
    this._priceAxisViews = [];
  }

  setViewportWidth(width: number): void {
    if (Number.isFinite(width) && width > 0) {
      this._viewportWidth = width;
    }
  }

  setViewportSize(width: number, height: number): void {
    if (Number.isFinite(width) && width > 0) {
      this._viewportWidth = width;
    }
    if (Number.isFinite(height) && height > 0) {
      this._viewportHeight = height;
    }
  }

  setData(input: DrawingsOverlayInput): void {
    this._drawings = input.drawings;
    this._selectedDrawingId = input.selectedDrawingId;
    this._draft = input.draft;
    this._overrideDrawing = input.overrideDrawing ?? null;
    this._bars = input.bars;
    this._timeframeSec = input.timeframeSec;
    this._instrumentSpec = input.instrumentSpec;
    this.updateAllViews();
    this._requestUpdate?.();
  }

  private _projectDrawing(drawing: DrawingRecord): ProjectedDrawingGeometry | null {
    if (this._chart === null || this._series === null) {
      return null;
    }
    const timeScale = this._chart.timeScale();
    const series = this._series;
    const projectedAnchors: ProjectedAnchor[] = [];

    for (const anchor of drawing.coordinates.anchors) {
      const yCoord = series.priceToCoordinate(anchor.price);
      if (yCoord === null || !Number.isFinite(yCoord)) {
        return null;
      }
      const xCoord = timeToX(anchor.time, timeScale, this._bars, this._timeframeSec);
      if (xCoord === null || !Number.isFinite(xCoord)) {
        if (drawing.type !== "hline") {
          return null;
        }
        projectedAnchors.push({
          role: anchor.role,
          time: anchor.time,
          price: anchor.price,
          x: this._viewportWidth * 0.5,
          y: Number(yCoord),
        });
      } else {
        projectedAnchors.push({
          role: anchor.role,
          time: anchor.time,
          price: anchor.price,
          x: Number(xCoord),
          y: Number(yCoord),
        });
      }
    }

    return { drawing, anchors: projectedAnchors };
  }

  updateAllViews(): void {
    if (this._chart === null || this._series === null) {
      this._projectedDrawings = [];
      this._projectedDraft = null;
      this._priceAxisViews = [];
      return;
    }

    const effectiveDrawings = this._drawings
      .map((d) =>
        this._overrideDrawing !== null && this._overrideDrawing.id === d.id
          ? this._overrideDrawing
          : d,
      )
      .filter((d) => d.metadata?.hidden !== true)
      .sort((a, b) => {
        const za = typeof a.metadata?.zIndex === "number" && Number.isFinite(a.metadata.zIndex) ? a.metadata.zIndex : 0;
        const zb = typeof b.metadata?.zIndex === "number" && Number.isFinite(b.metadata.zIndex) ? b.metadata.zIndex : 0;
        return za - zb;
      });

    const nextProjected: ProjectedDrawingGeometry[] = [];
    const nextAxisViews: ISeriesPrimitiveAxisView[] = [];
    const decimals = priceDecimals(this._instrumentSpec.tickSize);

    for (const drawing of effectiveDrawings) {
      const projected = this._projectDrawing(drawing);
      if (projected !== null) {
        nextProjected.push(projected);
      }

      if (drawing.type === "hline" && drawing.coordinates.anchors[0] !== undefined) {
        const price = drawing.coordinates.anchors[0].price;
        const coord = this._series.priceToCoordinate(price);
        nextAxisViews.push(
          new DrawingPriceAxisView(
            coord !== null ? Number(coord) : null,
            price.toFixed(decimals),
            drawing.id === this._selectedDrawingId ? "#ca8a04" : "#0284c7",
          ),
        );
      }

      if (
        (drawing.type === "trendline" || drawing.type === "ray") &&
        drawing.metadata?.showPriceLabels === true
      ) {
        const lineStyle = resolveDrawingStyle(drawing.style);
        const tagBg = lineStyle.color ?? (drawing.id === this._selectedDrawingId ? "#ca8a04" : "#0284c7");
        for (const anchor of drawing.coordinates.anchors) {
          const coord = this._series.priceToCoordinate(anchor.price);
          nextAxisViews.push(
            new DrawingPriceAxisView(
              coord !== null ? Number(coord) : null,
              anchor.price.toFixed(decimals),
              tagBg,
            ),
          );
        }
      }

      if (
        (drawing.type === "long_position" || drawing.type === "short_position") &&
        (drawing.id === this._selectedDrawingId || drawing.metadata?.showPriceLabels === true)
      ) {
        const entry = drawing.coordinates.anchors.find((a) => a.role === "entry");
        const target = drawing.coordinates.anchors.find((a) => a.role === "target");
        const stop = drawing.coordinates.anchors.find((a) => a.role === "stop");
        if (entry !== undefined) {
          const c = this._series.priceToCoordinate(entry.price);
          nextAxisViews.push(
            new DrawingPriceAxisView(
              c !== null ? Number(c) : null,
              `Entry ${entry.price.toFixed(decimals)}`,
              "#475569",
            ),
          );
        }
        if (target !== undefined) {
          const c = this._series.priceToCoordinate(target.price);
          nextAxisViews.push(
            new DrawingPriceAxisView(
              c !== null ? Number(c) : null,
              `TP ${target.price.toFixed(decimals)}`,
              "#16a34a",
            ),
          );
        }
        if (stop !== undefined) {
          const c = this._series.priceToCoordinate(stop.price);
          nextAxisViews.push(
            new DrawingPriceAxisView(
              c !== null ? Number(c) : null,
              `SL ${stop.price.toFixed(decimals)}`,
              "#dc2626",
            ),
          );
        }
      }
    }

    let nextDraft: ProjectedDrawingGeometry | null = null;
    if (this._draft !== null) {
      const draftMetadata: Record<string, unknown> = {};
      if (this._draft.tool === "fvg_box" && this._draft.fvgPreset !== undefined) {
        draftMetadata.direction = this._draft.fvgPreset;
      }
      if (this._draft.tool === "order_block" && this._draft.extendRight !== undefined) {
        draftMetadata.extend_right = this._draft.extendRight;
      }
      const draftRecord: DrawingRecord = {
        id: "__draft__",
        revision: 0,
        type: this._draft.tool,
        symbol: "MES",
        contract_id: null,
        pane_id: null,
        created_by: "user",
        source_bar_refs: [],
        coordinates: { anchors: this._draft.anchors },
        style: {},
        metadata: draftMetadata,
        created_at_utc: 0,
        updated_at_utc: 0,
      };
      nextDraft = this._projectDrawing(draftRecord);
    }

    this._projectedDrawings = nextProjected;
    this._projectedDraft = nextDraft;
    this._priceAxisViews = nextAxisViews;
  }

  paneViews(): readonly IPrimitivePaneView[] {
    return [this._paneView];
  }

  priceAxisViews(): readonly ISeriesPrimitiveAxisView[] {
    return this._priceAxisViews;
  }

  getRenderSnapshot(): {
    series: ISeriesApi<SeriesType, Time> | null;
    projectedDrawings: readonly ProjectedDrawingGeometry[];
    projectedDraft: ProjectedDrawingGeometry | null;
    selectedDrawingId: string | null;
    bars: readonly OhlcvBar[];
    timeframeSec: number;
    instrumentSpec: InstrumentDrawingSpec;
    viewportWidth: number;
    viewportHeight: number;
  } {
    return {
      series: this._series,
      projectedDrawings: this._projectedDrawings,
      projectedDraft: this._projectedDraft,
      selectedDrawingId: this._selectedDrawingId,
      bars: this._bars,
      timeframeSec: this._timeframeSec,
      instrumentSpec: this._instrumentSpec,
      viewportWidth: this._viewportWidth,
      viewportHeight: this._viewportHeight,
    };
  }

  hitTestAt(px: number, py: number): DrawingHitResult | null {
    this.updateAllViews();
    return hitTestDrawing(px, py, this._projectedDrawings, this._selectedDrawingId, this._viewportWidth, {
      viewportHeight: this._viewportHeight,
    });
  }
}
