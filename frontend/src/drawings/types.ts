import type {
  DrawingActor,
  DrawingAnchor,
  DrawingCoordinates,
  DrawingRecord,
  PersistedDrawingType,
  RootSymbol,
} from "../api/types";

export type DrawingToolId = "cursor" | PersistedDrawingType;

export type FvgPreset = "auto" | "bullish" | "bearish";

export type DrawingLineStyle = "solid" | "dashed" | "dotted";

export type DrawingExtendMode = "none" | "left" | "right" | "both";

export type DrawingEndpointStyle = "normal" | "arrow";

export type DrawingStatsMode = "hidden" | "compact" | "full";

export type DrawingTextVAlign = "top" | "middle" | "bottom";

export type DrawingTextHAlign = "left" | "center" | "right";

export interface DrawingStyleConfig {
  color?: string;
  opacity?: number;
  borderEnabled?: boolean;
  fillColor?: string;
  fillOpacity?: number;
  stopColor?: string;
  stopOpacity?: number;
  targetColor?: string;
  targetOpacity?: number;
  showBackground?: boolean;
  showMiddleLine?: boolean;
  middleLineColor?: string;
  middleLineOpacity?: number;
  middleLineWidth?: number;
  middleLineStyle?: DrawingLineStyle;
  leftEnd?: DrawingEndpointStyle;
  rightEnd?: DrawingEndpointStyle;
  textColor?: string;
  fontSize?: number;
  fontBold?: boolean;
  fontItalic?: boolean;
  textVAlign?: DrawingTextVAlign;
  textHAlign?: DrawingTextHAlign;
  lineWidth?: number;
  lineStyle?: DrawingLineStyle;
}

export interface DrawingMetadataConfig {
  label?: string;
  locked?: boolean;
  hidden?: boolean;
  zIndex?: number;
  extend?: DrawingExtendMode;
  extend_right?: boolean;
  direction?: string;
  showMiddlePoint?: boolean;
  showPriceLabels?: boolean;
  statsMode?: DrawingStatsMode;
  statsPosition?: DrawingTextHAlign;
  alwaysShowStats?: boolean;
  compactStatsMode?: boolean;
  accountSize?: number;
  lotSize?: number;
  riskAmount?: number;
  riskType?: "percent" | "currency";
  leverage?: number;
  qtyPrecision?: "default" | "0" | "1" | "2";
}

export const TRADINGVIEW_COLOR_GRID: readonly (readonly string[])[] = [
  ["#ffffff", "#e2e8f0", "#cbd5e1", "#94a3b8", "#64748b", "#475569", "#334155", "#1e293b", "#0f172a", "#000000"],
  ["#f23645", "#ff9800", "#ffeb3b", "#4caf50", "#00bcd4", "#2962ff", "#673ab7", "#9c27b0", "#e91e63", "#38bdf8"],
  ["#fccbcd", "#ffe0b2", "#fff9c4", "#c8e6c9", "#b2ebf2", "#bbdefb", "#d1c4e9", "#e1bee7", "#f8bbd0", "#bae6fd"],
  ["#f77c80", "#ffb74d", "#fff176", "#81c784", "#4dd0e1", "#64b5f6", "#9575cd", "#ba68c8", "#f06292", "#7dd3fc"],
  ["#cc2936", "#e65100", "#fbc02d", "#2e7d32", "#00838f", "#1565c0", "#4527a0", "#6a1b9a", "#ad1457", "#0284c7"],
  ["#801922", "#993d00", "#8d6e00", "#1b5e20", "#004d40", "#0d47a1", "#311b92", "#4a148c", "#880e4f", "#0369a1"],
];

export const DRAWING_COLOR_PALETTE: readonly string[] = [
  "#38bdf8",
  "#22c55e",
  "#ef4444",
  "#f59e0b",
  "#a855f7",
  "#f472b6",
  "#e2e8f0",
  "#94a3b8",
];

/**
 * Extract template-reusable metadata keys (omitting per-instance lock/hidden/zIndex state).
 */
export function extractTemplateMetadata(
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  if (!metadata) {
    return {};
  }
  const result: Record<string, unknown> = {};
  if (typeof metadata.label === "string" && metadata.label.trim()) {
    result.label = metadata.label.trim();
  }
  if (
    metadata.extend === "none" ||
    metadata.extend === "left" ||
    metadata.extend === "right" ||
    metadata.extend === "both"
  ) {
    result.extend = metadata.extend;
  }
  if (typeof metadata.extend_right === "boolean") {
    result.extend_right = metadata.extend_right;
  }
  if (typeof metadata.direction === "string" && metadata.direction.trim()) {
    result.direction = metadata.direction.trim();
  }
  if (typeof metadata.showMiddlePoint === "boolean") {
    result.showMiddlePoint = metadata.showMiddlePoint;
  }
  if (typeof metadata.showPriceLabels === "boolean") {
    result.showPriceLabels = metadata.showPriceLabels;
  }
  if (
    metadata.statsMode === "hidden" ||
    metadata.statsMode === "compact" ||
    metadata.statsMode === "full"
  ) {
    result.statsMode = metadata.statsMode;
  }
  if (
    metadata.statsPosition === "left" ||
    metadata.statsPosition === "center" ||
    metadata.statsPosition === "right"
  ) {
    result.statsPosition = metadata.statsPosition;
  }
  if (typeof metadata.alwaysShowStats === "boolean") {
    result.alwaysShowStats = metadata.alwaysShowStats;
  }
  if (typeof metadata.compactStatsMode === "boolean") {
    result.compactStatsMode = metadata.compactStatsMode;
  }
  for (const numKey of ["accountSize", "lotSize", "riskAmount", "leverage"] as const) {
    const val = metadata[numKey];
    if (typeof val === "number" && Number.isFinite(val)) {
      result[numKey] = val;
    }
  }
  if (metadata.riskType === "percent" || metadata.riskType === "currency") {
    result.riskType = metadata.riskType;
  }
  if (
    metadata.qtyPrecision === "default" ||
    metadata.qtyPrecision === "0" ||
    metadata.qtyPrecision === "1" ||
    metadata.qtyPrecision === "2"
  ) {
    result.qtyPrecision = metadata.qtyPrecision;
  }
  return result;
}

/**
 * Convert a 3-digit or 6-digit hex color string into an rgba() CSS string.
 * Falls back to returning the original string when it is not a hex color.
 */
export function hexToRgba(hex: string, alpha: number): string {
  const clampedAlpha = Number.isFinite(alpha) ? Math.min(1, Math.max(0, alpha)) : 0.2;
  const trimmed = hex.trim();
  const match6 = /^#([0-9a-f]{6})$/i.exec(trimmed);
  if (match6) {
    const num = Number.parseInt(match6[1]!, 16);
    const r = (num >> 16) & 255;
    const g = (num >> 8) & 255;
    const b = num & 255;
    return `rgba(${r}, ${g}, ${b}, ${clampedAlpha})`;
  }
  const match3 = /^#([0-9a-f]{3})$/i.exec(trimmed);
  if (match3) {
    const chars = match3[1]!;
    const r = Number.parseInt(chars[0]! + chars[0]!, 16);
    const g = Number.parseInt(chars[1]! + chars[1]!, 16);
    const b = Number.parseInt(chars[2]! + chars[2]!, 16);
    return `rgba(${r}, ${g}, ${b}, ${clampedAlpha})`;
  }
  return trimmed;
}

export interface InstrumentDrawingSpec {
  tickSize: number;
  tickValue: number;
}

/**
 * CME / TopstepX instrument tick geometry mirroring backend/app/engine/instruments.py.
 */
export const INSTRUMENT_SPECS: Record<RootSymbol, InstrumentDrawingSpec> = {
  MES: { tickSize: 0.25, tickValue: 1.25 },
  MNQ: { tickSize: 0.25, tickValue: 0.5 },
  MYM: { tickSize: 1.0, tickValue: 0.5 },
  MGC: { tickSize: 0.1, tickValue: 1.0 },
  "6E": { tickSize: 0.00005, tickValue: 6.25 },
  "6B": { tickSize: 0.0001, tickValue: 6.25 },
  "6A": { tickSize: 0.00005, tickValue: 5.0 },
};

export interface DrawingPoint {
  time: number;
  price: number;
}

export interface DrawingDraft {
  tool: Exclude<DrawingToolId, "cursor">;
  anchors: DrawingAnchor[];
  fvgPreset?: FvgPreset;
  extendRight?: boolean;
}

export interface PositionMetrics {
  riskPrice: number;
  rewardPrice: number;
  riskTicks: number;
  rewardTicks: number;
  dollarRisk: number;
  dollarReward: number;
  rrRatio: number;
}

export interface MeasureMetrics {
  priceDelta: number;
  pctChange: number;
  ticks: number;
  barCount: number;
  durationSec: number;
  durationLabel: string;
}

export interface ProjectedAnchor {
  role: string;
  time: number;
  price: number;
  x: number;
  y: number;
}

export interface DrawingHitResult {
  drawingId: string;
  anchorRole: string | null;
}

export type {
  DrawingActor,
  DrawingAnchor,
  DrawingCoordinates,
  DrawingRecord,
  PersistedDrawingType,
};
