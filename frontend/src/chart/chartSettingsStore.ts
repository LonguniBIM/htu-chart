import type { Time } from "lightweight-charts";
import { create } from "zustand";
import {
  deleteChartSettingTemplate,
  fetchChartSettings,
  saveChartSettingsState,
  upsertChartSettingTemplate,
} from "../api/client";
import { DEFAULT_DISPLAY_TIMEFRAMES, type MtfTablePosition } from "../api/types";

export type ChartPrecision = "default" | "1/10" | "1/100" | "1/1000" | "1/10000";

export type ChartTimezone =
  | "UTC"
  | "America/New_York"
  | "Asia/Ho_Chi_Minh"
  | "Europe/London"
  | "Asia/Tokyo";

export type ChartTitleMode = "symbol" | "symbol_contract";

export type ChartScaleMode = "normal" | "logarithmic" | "percentage" | "indexed_to_100";

export type ChartScalesPlacement = "right" | "left" | "both";

export type ChartDateFormat = "yyyy-mm-dd" | "dd-mmm-yy" | "mm/dd/yy";

export type ChartTimeHoursFormat = "24h" | "12h";

export type ChartBackgroundType = "solid" | "gradient";

export type ChartCrosshairStyle = "solid" | "dashed" | "dotted";

export interface ChartSymbolSettings {
  colorBarsOnPrevClose: boolean;
  bodyVisible: boolean;
  bodyUpColor: string;
  bodyDownColor: string;
  borderVisible: boolean;
  borderUpColor: string;
  borderDownColor: string;
  wickVisible: boolean;
  wickUpColor: string;
  wickDownColor: string;
  precision: ChartPrecision;
  timezone: ChartTimezone;
}

export interface ChartStatusLineSettings {
  showTitle: boolean;
  titleMode: ChartTitleMode;
  showOhlc: boolean;
  showBarChange: boolean;
  showVolume: boolean;
  showIndicatorTitles: boolean;
  showIndicatorValues: boolean;
  showBackground: boolean;
  backgroundOpacity: number;
}

export interface ChartScalesSettings {
  scaleMode: ChartScaleMode;
  scalesPlacement: ChartScalesPlacement;
  invertScale: boolean;
  lastPriceLineVisible: boolean;
  lastPriceLabelVisible: boolean;
  showCountdown: boolean;
  showTime: boolean;
  showSeconds: boolean;
  dayOfWeekOnLabels: boolean;
  dateFormat: ChartDateFormat;
  timeHoursFormat: ChartTimeHoursFormat;
}

export interface ChartCanvasSettings {
  backgroundType: ChartBackgroundType;
  backgroundColor1: string;
  backgroundColor2: string;
  vertGridVisible: boolean;
  vertGridColor: string;
  horzGridVisible: boolean;
  horzGridColor: string;
  crosshairColor: string;
  crosshairStyle: ChartCrosshairStyle;
  watermarkVisible: boolean;
  watermarkColor: string;
  scalesTextColor: string;
  scalesFontSize: number;
  scalesLineColor: string;
  marginTop: number;
  marginBottom: number;
  marginRightBars: number;
}

export type DrawingShortcutToolId =
  | "cursor"
  | "trendline"
  | "ray"
  | "hline"
  | "vline"
  | "rectangle"
  | "path"
  | "long_position"
  | "short_position"
  | "measure";

export type ChartShortcutsSettings = Record<DrawingShortcutToolId, string>;

export const DRAWING_SHORTCUT_TOOL_IDS: readonly DrawingShortcutToolId[] = [
  "cursor",
  "trendline",
  "ray",
  "hline",
  "vline",
  "rectangle",
  "path",
  "long_position",
  "short_position",
  "measure",
];

export const DEFAULT_DRAWING_SHORTCUTS: ChartShortcutsSettings = {
  cursor: "Shift+M",
  trendline: "Shift+T",
  ray: "Shift+A",
  hline: "Shift+H",
  vline: "Shift+V",
  rectangle: "Shift+R",
  path: "Shift+P",
  long_position: "Shift+L",
  short_position: "Shift+S",
  measure: "Shift+Click",
};

export interface ChartSettings {
  symbol: ChartSymbolSettings;
  statusLine: ChartStatusLineSettings;
  scales: ChartScalesSettings;
  canvas: ChartCanvasSettings;
  shortcuts: ChartShortcutsSettings;
}

export interface ChartSettingsTemplate {
  id: string;
  name: string;
  settings: ChartSettings;
}

export interface ChartSettingsPatch {
  symbol?: Partial<ChartSymbolSettings> | undefined;
  statusLine?: Partial<ChartStatusLineSettings> | undefined;
  scales?: Partial<ChartScalesSettings> | undefined;
  canvas?: Partial<ChartCanvasSettings> | undefined;
  shortcuts?: Partial<ChartShortcutsSettings> | undefined;
}

export const MIN_HISTORY_LOOKBACK_DAYS = 1;
export const MAX_HISTORY_LOOKBACK_DAYS = 180;
export const DEFAULT_EXTENDED_LOOKBACK_DAYS = 90;
export const DEFAULT_STANDARD_LOOKBACK_DAYS = 14;
export const EXTENDED_LOOKBACK_TIMEFRAMES: readonly string[] = ["15m", "45m", "135m", "405m"];

export function normalizeHistoryLookbackDays(raw: unknown): number | null {
  if (
    typeof raw === "number" &&
    Number.isInteger(raw) &&
    raw >= MIN_HISTORY_LOOKBACK_DAYS &&
    raw <= MAX_HISTORY_LOOKBACK_DAYS
  ) {
    return raw;
  }
  return null;
}

export function normalizeTrendMagicTablePosition(raw: unknown): MtfTablePosition | null {
  if (raw === "top_right" || raw === "bottom_right") {
    return raw;
  }
  return null;
}

export function resolveDefaultLookbackDaysForTimeframe(timeframe: string): number {
  const norm = timeframe.trim().toLowerCase();
  return EXTENDED_LOOKBACK_TIMEFRAMES.includes(norm)
    ? DEFAULT_EXTENDED_LOOKBACK_DAYS
    : DEFAULT_STANDARD_LOOKBACK_DAYS;
}

export function clampLookbackDaysForTimeframe(timeframe: string, days: number): number {
  const norm = timeframe.trim().toLowerCase();
  const clampedGlobal = Math.max(
    MIN_HISTORY_LOOKBACK_DAYS,
    Math.min(Math.trunc(days), MAX_HISTORY_LOOKBACK_DAYS),
  );
  if (norm === "1m") {
    return Math.min(clampedGlobal, 14);
  }
  if (norm === "5m") {
    return Math.min(clampedGlobal, 45);
  }
  return clampedGlobal;
}

export function resolveEffectiveLookbackDays(
  timeframe: string,
  historyLookbackDays: number | null,
): number | undefined {
  if (historyLookbackDays !== null) {
    return clampLookbackDaysForTimeframe(timeframe, historyLookbackDays);
  }
  const norm = timeframe.trim().toLowerCase();
  return EXTENDED_LOOKBACK_TIMEFRAMES.includes(norm)
    ? DEFAULT_EXTENDED_LOOKBACK_DAYS
    : undefined;
}

export interface ChartSettingsState {
  hydrated: boolean;
  settings: ChartSettings;
  crosshairMagnetLocked: boolean;
  hideBarMarks: boolean;
  historyLookbackDays: number | null;
  trendMagicTableVisible: boolean;
  trendMagicTablePosition: MtfTablePosition | null;
  templates: ChartSettingsTemplate[];
  customTimeframes: string[];
  hydrateFromServer: (signal?: AbortSignal) => Promise<void>;
  reset: () => void;
  updateSettings: (
    next: ChartSettings,
    options?: { touchedShortcuts?: readonly DrawingShortcutToolId[] },
  ) => void;
  patchSettings: (patch: ChartSettingsPatch) => void;
  resetSettings: () => void;
  toggleCrosshairMagnetLocked: () => void;
  setCrosshairMagnetLocked: (locked: boolean) => void;
  toggleHideBarMarks: () => void;
  setHideBarMarks: (hidden: boolean) => void;
  setHistoryLookbackDays: (days: number | null) => void;
  setTrendMagicTableVisible: (visible: boolean) => void;
  toggleTrendMagicTableVisible: () => void;
  setTrendMagicTablePosition: (position: MtfTablePosition | null) => void;
  saveTemplate: (name: string, settings: ChartSettings) => ChartSettingsTemplate | null;
  deleteTemplate: (templateId: string) => void;
  addCustomTimeframe: (tf: string) => boolean;
  removeCustomTimeframe: (tf: string) => void;
}

export const CHART_PRECISION_OPTIONS: readonly { value: ChartPrecision; label: string }[] = [
  { value: "default", label: "Default" },
  { value: "1/10", label: "1/10" },
  { value: "1/100", label: "1/100" },
  { value: "1/1000", label: "1/1000" },
  { value: "1/10000", label: "1/10000" },
];

export const CHART_TIMEZONE_OPTIONS: readonly { value: ChartTimezone; label: string }[] = [
  { value: "America/New_York", label: "UTC-5 / -4 New York" },
  { value: "UTC", label: "UTC" },
  { value: "Asia/Ho_Chi_Minh", label: "UTC+7 Ho Chi Minh" },
  { value: "Europe/London", label: "UTC+0 / +1 London" },
  { value: "Asia/Tokyo", label: "UTC+9 Tokyo" },
];

export const CHART_DATE_FORMAT_OPTIONS: readonly { value: ChartDateFormat; label: string }[] = [
  { value: "yyyy-mm-dd", label: "YYYY-MM-DD" },
  { value: "dd-mmm-yy", label: "DD MMM 'YY" },
  { value: "mm/dd/yy", label: "MM/DD/YY" },
];

export const DEFAULT_CHART_SETTINGS: ChartSettings = {
  symbol: {
    colorBarsOnPrevClose: false,
    bodyVisible: true,
    bodyUpColor: "#26a69a",
    bodyDownColor: "#ef5350",
    borderVisible: false,
    borderUpColor: "#26a69a",
    borderDownColor: "#ef5350",
    wickVisible: true,
    wickUpColor: "#26a69a",
    wickDownColor: "#ef5350",
    precision: "default",
    timezone: "America/New_York",
  },
  statusLine: {
    showTitle: true,
    titleMode: "symbol",
    showOhlc: true,
    showBarChange: false,
    showVolume: true,
    showIndicatorTitles: true,
    showIndicatorValues: false,
    showBackground: true,
    backgroundOpacity: 65,
  },
  scales: {
    scaleMode: "normal",
    scalesPlacement: "right",
    invertScale: false,
    lastPriceLineVisible: true,
    lastPriceLabelVisible: true,
    showCountdown: true,
    showTime: true,
    showSeconds: false,
    dayOfWeekOnLabels: false,
    dateFormat: "yyyy-mm-dd",
    timeHoursFormat: "24h",
  },
  canvas: {
    backgroundType: "solid",
    backgroundColor1: "#131722",
    backgroundColor2: "#1e222d",
    vertGridVisible: true,
    vertGridColor: "#1e222d",
    horzGridVisible: true,
    horzGridColor: "#1e222d",
    crosshairColor: "#758696",
    crosshairStyle: "dashed",
    watermarkVisible: false,
    watermarkColor: "rgba(209, 212, 220, 0.12)",
    scalesTextColor: "#d1d4dc",
    scalesFontSize: 12,
    scalesLineColor: "#2a2e39",
    marginTop: 10,
    marginBottom: 20,
    marginRightBars: 8,
  },
  shortcuts: { ...DEFAULT_DRAWING_SHORTCUTS },
};

const DISALLOWED_SHORTCUT_KEYS = new Set([
  "escape",
  "esc",
  "tab",
  "enter",
  "return",
  "capslock",
  "numlock",
  "scrolllock",
  "contextmenu",
  "printscreen",
  "pause",
  "unidentified",
  "dead",
  "shift",
  "control",
  "ctrl",
  "alt",
  "option",
  "meta",
  "cmd",
  "command",
  "win",
  "super",
  "altgraph",
  "os",
]);

const NAMED_SHORTCUT_KEYS = new Map<string, string>([
  ["space", "Space"],
  ["spacebar", "Space"],
  ["arrowup", "ArrowUp"],
  ["up", "ArrowUp"],
  ["arrowdown", "ArrowDown"],
  ["down", "ArrowDown"],
  ["arrowleft", "ArrowLeft"],
  ["left", "ArrowLeft"],
  ["arrowright", "ArrowRight"],
  ["right", "ArrowRight"],
  ["home", "Home"],
  ["end", "End"],
  ["pageup", "PageUp"],
  ["pagedown", "PageDown"],
  ["insert", "Insert"],
]);

const RESERVED_RAW_KEYS = new Map<string, string>([
  ["delete", "Delete"],
  ["backspace", "Backspace"],
]);

const CODE_PUNCTUATION_MAP = new Map<string, string>([
  ["Minus", "-"],
  ["Equal", "="],
  ["BracketLeft", "["],
  ["BracketRight", "]"],
  ["Backslash", "\\"],
  ["Semicolon", ";"],
  ["Quote", "'"],
  ["Comma", ","],
  ["Period", "."],
  ["Slash", "/"],
  ["Backquote", "`"],
]);

function normalizeSingleShortcutKey(
  rawKey: string,
  allowReservedKeys = false,
): string | null {
  const lower = rawKey.toLowerCase();
  if (DISALLOWED_SHORTCUT_KEYS.has(lower)) {
    return null;
  }
  if (/^[a-zA-Z]$/.test(rawKey)) {
    return rawKey.toUpperCase();
  }
  if (/^[0-9]$/.test(rawKey)) {
    return rawKey;
  }
  if (/^f([1-9]|1[0-9]|2[0-4])$/.test(lower)) {
    return lower.toUpperCase();
  }
  const named = NAMED_SHORTCUT_KEYS.get(lower);
  if (named !== undefined) {
    return named;
  }
  if (allowReservedKeys) {
    const reservedNamed = RESERVED_RAW_KEYS.get(lower);
    if (reservedNamed !== undefined) {
      return reservedNamed;
    }
  }
  if (/^[\x21-\x2a\x2c-\x7e]$/.test(rawKey)) {
    return rawKey;
  }
  return null;
}

function parseShortcutCombo(
  raw: unknown,
  allowReserved = false,
): string | null {
  if (typeof raw !== "string") {
    return null;
  }
  if (raw === "") {
    return "";
  }
  const trimmed = raw.trim();
  if (trimmed === "") {
    return null;
  }
  const tokens = trimmed.split("+").map((part) => part.trim());
  if (tokens.some((part) => part.length === 0)) {
    return null;
  }

  let ctrl = false;
  let alt = false;
  let shift = false;
  let meta = false;
  let keyToken: string | null = null;

  for (const token of tokens) {
    const lower = token.toLowerCase();
    if (lower === "ctrl" || lower === "control") {
      if (ctrl) return null;
      ctrl = true;
    } else if (lower === "alt" || lower === "option") {
      if (alt) return null;
      alt = true;
    } else if (lower === "shift") {
      if (shift) return null;
      shift = true;
    } else if (
      lower === "meta" ||
      lower === "cmd" ||
      lower === "command" ||
      lower === "win" ||
      lower === "super"
    ) {
      if (meta) return null;
      meta = true;
    } else {
      if (keyToken !== null) {
        return null;
      }
      keyToken = token;
    }
  }

  if (keyToken === null) {
    return null;
  }

  if (keyToken.toLowerCase() === "click") {
    return shift && !ctrl && !alt && !meta ? "Shift+Click" : null;
  }

  const normalizedKey = normalizeSingleShortcutKey(keyToken, allowReserved);
  if (normalizedKey === null) {
    return null;
  }

  const parts: string[] = [];
  if (ctrl) parts.push("Ctrl");
  if (alt) parts.push("Alt");
  if (shift) parts.push("Shift");
  if (meta) parts.push("Meta");
  parts.push(normalizedKey);
  const combo = parts.join("+");
  if (!allowReserved && isReservedShortcutCombo(combo)) {
    return null;
  }
  return combo;
}

export function isReservedShortcutCombo(combo: string): boolean {
  const tokens = combo.split("+").filter(Boolean);
  if (tokens.length === 0) {
    return false;
  }
  const key = tokens[tokens.length - 1]!;
  if (key === "Delete" || key === "Backspace") {
    return true;
  }
  const mods = new Set(tokens.slice(0, -1));
  const hasCtrl = mods.has("Ctrl");
  const hasAlt = mods.has("Alt");
  const hasShift = mods.has("Shift");
  const hasMeta = mods.has("Meta");
  if ((hasCtrl || hasMeta) && (key === "Z" || key === "Y")) {
    return true;
  }
  if (hasAlt && key === "R") {
    return true;
  }
  if (hasAlt && hasShift && !hasCtrl && !hasMeta && key === "ArrowRight") {
    return true;
  }
  return false;
}

export function normalizeShortcutCombo(raw: unknown, fallback: string): string {
  const parsed = parseShortcutCombo(raw, false);
  return parsed !== null ? parsed : fallback;
}

function buildRawKeyboardCombo(event: KeyboardEvent): string | null {
  const rawKey = typeof event.key === "string" ? event.key : "";
  const lowerKey = rawKey.toLowerCase();
  if (!rawKey || DISALLOWED_SHORTCUT_KEYS.has(lowerKey) || lowerKey === "click") {
    return null;
  }

  const code = typeof event.code === "string" ? event.code : "";
  let baseKey: string | null = null;
  const keyMatch = /^Key([A-Z])$/.exec(code);
  if (keyMatch) {
    baseKey = keyMatch[1]!;
  } else {
    const digitMatch = /^(?:Digit|Numpad)([0-9])$/.exec(code);
    if (digitMatch) {
      baseKey = digitMatch[1]!;
    } else if (code === "Space" || rawKey === " ") {
      baseKey = "Space";
    } else {
      const punct = CODE_PUNCTUATION_MAP.get(code);
      baseKey = punct !== undefined ? punct : rawKey;
    }
  }

  if (!baseKey || baseKey.toLowerCase() === "click") {
    return null;
  }

  const parts: string[] = [];
  if (event.ctrlKey) parts.push("Ctrl");
  if (event.altKey) parts.push("Alt");
  if (event.shiftKey) parts.push("Shift");
  if (event.metaKey) parts.push("Meta");
  parts.push(baseKey);
  return parts.join("+");
}

export function isReservedShortcutEvent(event: KeyboardEvent): boolean {
  const rawCombo = buildRawKeyboardCombo(event);
  if (rawCombo !== null) {
    const parsed = parseShortcutCombo(rawCombo, true);
    if (parsed !== null && parsed !== "" && isReservedShortcutCombo(parsed)) {
      return true;
    }
  }
  const keyLower = typeof event.key === "string" ? event.key.toLowerCase() : "";
  if (keyLower === "delete" || keyLower === "backspace") {
    return true;
  }
  if ((event.ctrlKey || event.metaKey) && (keyLower === "z" || keyLower === "y")) {
    return true;
  }
  if (event.altKey && keyLower === "r") {
    return true;
  }
  if (
    event.altKey &&
    event.shiftKey &&
    !event.ctrlKey &&
    !event.metaKey &&
    event.key === "ArrowRight"
  ) {
    return true;
  }
  return false;
}

export function formatKeyboardEventToShortcut(event: KeyboardEvent): string | null {
  if (isReservedShortcutEvent(event)) {
    return null;
  }
  const rawCombo = buildRawKeyboardCombo(event);
  if (rawCombo === null) {
    return null;
  }
  const normalized = normalizeShortcutCombo(rawCombo, "");
  return normalized.length > 0 && normalized !== "Shift+Click" ? normalized : null;
}

export function matchesShortcutEvent(event: KeyboardEvent, combo: string): boolean {
  const normalized = normalizeShortcutCombo(combo, "");
  if (!normalized || normalized === "Shift+Click") {
    return false;
  }
  const formatted = formatKeyboardEventToShortcut(event);
  return formatted !== null && formatted === normalized;
}

export function isMeasureShiftClickShortcut(combo: string): boolean {
  return normalizeShortcutCombo(combo, "") === "Shift+Click";
}

function sanitizeChartShortcuts(
  raw: unknown,
  fallback: ChartShortcutsSettings = DEFAULT_DRAWING_SHORTCUTS,
): ChartShortcutsSettings {
  const next: ChartShortcutsSettings = { ...fallback };
  if (!isPlainObject(raw)) {
    return next;
  }
  for (const toolId of DRAWING_SHORTCUT_TOOL_IDS) {
    if (Object.prototype.hasOwnProperty.call(raw, toolId)) {
      next[toolId] = normalizeShortcutCombo(raw[toolId], fallback[toolId]);
    }
  }
  return next;
}

export function cloneChartSettings(settings: ChartSettings): ChartSettings {
  return {
    symbol: { ...settings.symbol },
    statusLine: { ...settings.statusLine },
    scales: { ...settings.scales },
    canvas: { ...settings.canvas },
    shortcuts: sanitizeChartShortcuts(settings.shortcuts),
  };
}

function resolveEpochSeconds(time: Time): number | null {
  if (typeof time === "number" && Number.isFinite(time)) {
    return time;
  }
  if (typeof time === "string") {
    const parsed = Date.parse(time);
    return Number.isFinite(parsed) ? Math.floor(parsed / 1000) : null;
  }
  if (typeof time === "object" && time !== null && "year" in time && "month" in time && "day" in time) {
    return Math.floor(Date.UTC(time.year, time.month - 1, time.day) / 1000);
  }
  return null;
}

const MONTH_ABBR = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
] as const;

export function formatChartDateParts(
  year: number,
  month: number,
  day: number,
  dateFormat: ChartDateFormat,
): string {
  const mm = String(month).padStart(2, "0");
  const dd = String(day).padStart(2, "0");
  const yy = String(year).slice(-2).padStart(2, "0");
  if (dateFormat === "dd-mmm-yy") {
    const mmm = MONTH_ABBR[Math.max(0, Math.min(11, month - 1))] ?? mm;
    return `${dd} ${mmm} '${yy}`;
  }
  if (dateFormat === "mm/dd/yy") {
    return `${mm}/${dd}/${yy}`;
  }
  return `${year}-${mm}-${dd}`;
}

export function formatChartTimestamp(time: Time, settings: ChartSettings): string {
  const epochSec = resolveEpochSeconds(time);
  if (epochSec === null) {
    return "";
  }
  const date = new Date(epochSec * 1000);
  const hour12 = settings.scales.timeHoursFormat === "12h";
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: settings.symbol.timezone,
    weekday: "short",
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12,
  });
  const parts = formatter.formatToParts(date);
  const partMap = new Map<string, string>();
  for (const part of parts) {
    partMap.set(part.type, part.value);
  }
  const year = Number(partMap.get("year") ?? "1970");
  const month = Number(partMap.get("month") ?? "1");
  const day = Number(partMap.get("day") ?? "1");
  const weekday = partMap.get("weekday") ?? "";
  const hour = partMap.get("hour") ?? "00";
  const minute = partMap.get("minute") ?? "00";
  const second = partMap.get("second") ?? "00";
  const dayPeriod = partMap.get("dayPeriod") ?? "";

  const dateText = formatChartDateParts(year, month, day, settings.scales.dateFormat);
  const prefix = settings.scales.dayOfWeekOnLabels && weekday ? `${weekday} ` : "";
  if (!settings.scales.showTime) {
    return `${prefix}${dateText}`;
  }
  const secPart = settings.scales.showSeconds ? `:${second}` : "";
  const periodPart = hour12 && dayPeriod ? ` ${dayPeriod}` : "";
  return `${prefix}${dateText} ${hour}:${minute}${secPart}${periodPart}`;
}

export function formatTickMarkTimestamp(
  time: Time,
  tickMarkType: number,
  settings: ChartSettings,
): string {
  const epochSec = resolveEpochSeconds(time);
  if (epochSec === null) {
    return "";
  }
  const date = new Date(epochSec * 1000);
  const hour12 = settings.scales.timeHoursFormat === "12h";
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: settings.symbol.timezone,
    weekday: "short",
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12,
  });
  const parts = formatter.formatToParts(date);
  const partMap = new Map<string, string>();
  for (const part of parts) {
    partMap.set(part.type, part.value);
  }
  const year = Number(partMap.get("year") ?? "1970");
  const month = Number(partMap.get("month") ?? "1");
  const day = Number(partMap.get("day") ?? "1");
  const weekday = partMap.get("weekday") ?? "";
  const hour = partMap.get("hour") ?? "00";
  const minute = partMap.get("minute") ?? "00";
  const second = partMap.get("second") ?? "00";
  const dayPeriod = partMap.get("dayPeriod") ?? "";

  // TickMarkType: 0=Year, 1=Month, 2=DayOfMonth, 3=Time, 4=TimeWithSeconds
  if (tickMarkType === 0) {
    return String(year);
  }
  if (tickMarkType === 1) {
    const mmm = MONTH_ABBR[Math.max(0, Math.min(11, month - 1))] ?? String(month);
    return `${mmm} '${String(year).slice(-2)}`;
  }
  if (tickMarkType === 2 || !settings.scales.showTime) {
    const base = formatChartDateParts(year, month, day, settings.scales.dateFormat);
    return settings.scales.dayOfWeekOnLabels && weekday ? `${weekday} ${base}` : base;
  }
  const includeSec = settings.scales.showSeconds || tickMarkType === 4;
  const secPart = includeSec ? `:${second}` : "";
  const periodPart = hour12 && dayPeriod ? ` ${dayPeriod}` : "";
  return `${hour}:${minute}${secPart}${periodPart}`;
}

export function resolvePrecisionFormat(
  precision: ChartPrecision,
  tickSize: number,
): { type: "price"; precision: number; minMove: number } {
  switch (precision) {
    case "1/10":
      return { type: "price", precision: 1, minMove: 0.1 };
    case "1/100":
      return { type: "price", precision: 2, minMove: 0.01 };
    case "1/1000":
      return { type: "price", precision: 3, minMove: 0.001 };
    case "1/10000":
      return { type: "price", precision: 4, minMove: 0.0001 };
    case "default":
    default: {
      const safeTick = Number.isFinite(tickSize) && tickSize > 0 ? tickSize : 0.25;
      const tickStr = safeTick.toString();
      const dotIdx = tickStr.indexOf(".");
      const inferredPrecision = dotIdx >= 0 ? Math.min(6, tickStr.length - dotIdx - 1) : 0;
      return {
        type: "price",
        precision: Math.max(0, inferredPrecision),
        minMove: safeTick,
      };
    }
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function sanitizeChartSettings(raw: unknown): ChartSettings {
  const base = cloneChartSettings(DEFAULT_CHART_SETTINGS);
  if (!isPlainObject(raw)) {
    return base;
  }
  return {
    symbol: isPlainObject(raw.symbol)
      ? { ...base.symbol, ...(raw.symbol as Partial<ChartSymbolSettings>) }
      : base.symbol,
    statusLine: isPlainObject(raw.statusLine)
      ? { ...base.statusLine, ...(raw.statusLine as Partial<ChartStatusLineSettings>) }
      : base.statusLine,
    scales: isPlainObject(raw.scales)
      ? {
          ...base.scales,
          ...(raw.scales as Partial<ChartScalesSettings>),
          showCountdown:
            typeof raw.scales.showCountdown === "boolean"
              ? raw.scales.showCountdown
              : base.scales.showCountdown,
        }
      : base.scales,
    canvas: isPlainObject(raw.canvas)
      ? { ...base.canvas, ...(raw.canvas as Partial<ChartCanvasSettings>) }
      : base.canvas,
    shortcuts: sanitizeChartShortcuts(raw.shortcuts, base.shortcuts),
  };
}

export function mergeChartSettings(raw: unknown): ChartSettings {
  return sanitizeChartSettings(raw);
}

let settingsHydrateEpoch = 0;
let serverHydrated = false;
let persistInFlight = false;
let persistDirty = false;
let historyLookbackDirtyBeforeHydrate = false;
let trendMagicTableVisibleDirtyBeforeHydrate = false;
let trendMagicTablePositionDirtyBeforeHydrate = false;
let pendingPreHydratePatch: ChartSettingsPatch = {};

const CHART_SETTINGS_SECTIONS = [
  "symbol",
  "statusLine",
  "scales",
  "canvas",
  "shortcuts",
] as const;

function diffSection<T extends object>(prev: T, next: T): Partial<T> | undefined {
  const diff: Partial<T> = {};
  let changed = false;
  for (const key of Object.keys(next) as (keyof T)[]) {
    if (!Object.is(next[key], prev[key])) {
      diff[key] = next[key];
      changed = true;
    }
  }
  return changed ? diff : undefined;
}

export function diffChartSettingsPatch(
  prev: ChartSettings,
  next: ChartSettings,
): ChartSettingsPatch {
  const delta: ChartSettingsPatch = {};
  for (const section of CHART_SETTINGS_SECTIONS) {
    const sectionDelta = diffSection(prev[section], next[section]);
    if (sectionDelta !== undefined) {
      (delta as Record<string, unknown>)[section] = sectionDelta;
    }
  }
  return delta;
}

function mergePendingPatch(
  existing: ChartSettingsPatch,
  delta: ChartSettingsPatch,
): ChartSettingsPatch {
  const next: ChartSettingsPatch = {};
  for (const section of CHART_SETTINGS_SECTIONS) {
    const prevSec = existing[section];
    const deltaSec = delta[section];
    if (prevSec !== undefined || deltaSec !== undefined) {
      const combined: Record<string, unknown> = { ...(prevSec ?? {}) };
      if (deltaSec !== undefined) {
        for (const [key, val] of Object.entries(deltaSec)) {
          if (val !== undefined) {
            if (section === "shortcuts" && typeof val === "string" && val !== "") {
              for (const [otherKey, prevVal] of Object.entries(combined)) {
                if (otherKey !== key && prevVal === val) {
                  combined[otherKey] = "";
                }
              }
            }
            combined[key] = val;
          }
        }
      }
      if (Object.keys(combined).length > 0) {
        (next as Record<string, unknown>)[section] = combined;
      }
    }
  }
  return next;
}

function hasAnyPatchKeys(patch: ChartSettingsPatch): boolean {
  return CHART_SETTINGS_SECTIONS.some((section) => {
    const sec = patch[section];
    return sec !== undefined && Object.keys(sec).length > 0;
  });
}

function deduplicateShortcutsForPatch(
  merged: ChartShortcutsSettings,
  patched: Partial<ChartShortcutsSettings>,
): ChartShortcutsSettings {
  const next: ChartShortcutsSettings = { ...merged };
  for (const toolId of DRAWING_SHORTCUT_TOOL_IDS) {
    if (!Object.prototype.hasOwnProperty.call(patched, toolId)) {
      continue;
    }
    const assigned = next[toolId];
    if (assigned === "") {
      continue;
    }
    for (const otherId of DRAWING_SHORTCUT_TOOL_IDS) {
      if (otherId !== toolId && next[otherId] === assigned) {
        next[otherId] = "";
      }
    }
  }
  return next;
}

export function applyChartSettingsPatch(
  base: ChartSettings,
  patch: ChartSettingsPatch,
): ChartSettings {
  const mergedShortcuts = patch.shortcuts
    ? deduplicateShortcutsForPatch(
        sanitizeChartShortcuts({ ...base.shortcuts, ...patch.shortcuts }, base.shortcuts),
        patch.shortcuts,
      )
    : base.shortcuts;
  return sanitizeChartSettings({
    symbol: patch.symbol ? { ...base.symbol, ...patch.symbol } : base.symbol,
    statusLine: patch.statusLine ? { ...base.statusLine, ...patch.statusLine } : base.statusLine,
    scales: patch.scales ? { ...base.scales, ...patch.scales } : base.scales,
    canvas: patch.canvas ? { ...base.canvas, ...patch.canvas } : base.canvas,
    shortcuts: mergedShortcuts,
  });
}

async function runPersistLoop(): Promise<void> {
  if (persistInFlight) {
    return;
  }
  persistInFlight = true;
  try {
    while (persistDirty) {
      const state = useChartSettingsStore.getState();
      const activeEpoch = settingsHydrateEpoch;
      if (!state.hydrated || !serverHydrated) {
        persistDirty = false;
        break;
      }
      persistDirty = false;
      try {
        await saveChartSettingsState({
          settings: state.settings as unknown as Record<string, unknown>,
          custom_timeframes: state.customTimeframes,
          crosshair_magnet_locked: state.crosshairMagnetLocked,
          hide_bar_marks: state.hideBarMarks,
          history_lookback_days: state.historyLookbackDays,
          trend_magic_table_visible: state.trendMagicTableVisible,
          trend_magic_table_position: state.trendMagicTablePosition,
        });
      } catch {
        // Non-blocking persistence: local store remains authoritative and next edit retries.
      }
      if (
        activeEpoch !== settingsHydrateEpoch ||
        !useChartSettingsStore.getState().hydrated ||
        !serverHydrated
      ) {
        continue;
      }
    }
  } finally {
    persistInFlight = false;
  }
}

function persistPreferencesIfHydrated(): void {
  if (!useChartSettingsStore.getState().hydrated || !serverHydrated) {
    return;
  }
  persistDirty = true;
  void runPersistLoop();
}

export const useChartSettingsStore = create<ChartSettingsState>((set, get) => ({
  hydrated: false,
  settings: cloneChartSettings(DEFAULT_CHART_SETTINGS),
  crosshairMagnetLocked: false,
  hideBarMarks: false,
  historyLookbackDays: null,
  trendMagicTableVisible: true,
  trendMagicTablePosition: null,
  templates: [],
  customTimeframes: [],

  hydrateFromServer: async (signal) => {
    const reqEpoch = ++settingsHydrateEpoch;
    try {
      const res = await fetchChartSettings(signal);
      if (reqEpoch !== settingsHydrateEpoch) {
        return;
      }
      serverHydrated = true;
      const preserveLocalLookback = historyLookbackDirtyBeforeHydrate;
      const preserveLocalTableVisible = trendMagicTableVisibleDirtyBeforeHydrate;
      const preserveLocalTablePosition = trendMagicTablePositionDirtyBeforeHydrate;
      historyLookbackDirtyBeforeHydrate = false;
      trendMagicTableVisibleDirtyBeforeHydrate = false;
      trendMagicTablePositionDirtyBeforeHydrate = false;
      const preHydratePatch = pendingPreHydratePatch;
      pendingPreHydratePatch = {};
      const hasPreHydrateSettings = hasAnyPatchKeys(preHydratePatch);
      set((state) => {
        const serverSettings =
          res.settings !== null ? mergeChartSettings(res.settings) : state.settings;
        return {
          hydrated: true,
          settings: hasPreHydrateSettings
            ? applyChartSettingsPatch(serverSettings, preHydratePatch)
            : serverSettings,
          customTimeframes: Array.isArray(res.custom_timeframes)
            ? res.custom_timeframes
            : state.customTimeframes,
          crosshairMagnetLocked: res.crosshair_magnet_locked,
          hideBarMarks: res.hide_bar_marks,
          historyLookbackDays: preserveLocalLookback
            ? state.historyLookbackDays
            : normalizeHistoryLookbackDays(res.history_lookback_days),
          trendMagicTableVisible: preserveLocalTableVisible
            ? state.trendMagicTableVisible
            : typeof res.trend_magic_table_visible === "boolean"
              ? res.trend_magic_table_visible
              : true,
          trendMagicTablePosition: preserveLocalTablePosition
            ? state.trendMagicTablePosition
            : normalizeTrendMagicTablePosition(res.trend_magic_table_position),
          templates: res.templates.map((tpl) => ({
            id: tpl.id,
            name: tpl.name,
            settings: mergeChartSettings(tpl.settings),
          })),
        };
      });
      if (
        preserveLocalLookback ||
        preserveLocalTableVisible ||
        preserveLocalTablePosition ||
        hasPreHydrateSettings
      ) {
        persistPreferencesIfHydrated();
      }
    } catch (err: unknown) {
      if (reqEpoch === settingsHydrateEpoch && !(err instanceof DOMException && err.name === "AbortError")) {
        set({ hydrated: true });
      }
    }
  },

  reset: () => {
    settingsHydrateEpoch += 1;
    serverHydrated = false;
    persistDirty = false;
    historyLookbackDirtyBeforeHydrate = false;
    trendMagicTableVisibleDirtyBeforeHydrate = false;
    trendMagicTablePositionDirtyBeforeHydrate = false;
    pendingPreHydratePatch = {};
    set({
      hydrated: false,
      settings: cloneChartSettings(DEFAULT_CHART_SETTINGS),
      crosshairMagnetLocked: false,
      hideBarMarks: false,
      historyLookbackDays: null,
      trendMagicTableVisible: true,
      trendMagicTablePosition: null,
      templates: [],
      customTimeframes: [],
    });
  },

  updateSettings: (next, options) => {
    const sanitizedNext = cloneChartSettings(next);
    const delta = diffChartSettingsPatch(get().settings, sanitizedNext);
    const hasTouchedShortcuts = Boolean(
      options?.touchedShortcuts && options.touchedShortcuts.length > 0,
    );
    if (options?.touchedShortcuts !== undefined) {
      delete delta.shortcuts;
      if (options.touchedShortcuts.length > 0) {
        const explicitShortcuts: Partial<ChartShortcutsSettings> = {};
        for (const toolId of options.touchedShortcuts) {
          explicitShortcuts[toolId] = sanitizedNext.shortcuts[toolId];
        }
        delta.shortcuts = explicitShortcuts;
      }
    }
    if (!hasAnyPatchKeys(delta) && !hasTouchedShortcuts) {
      return;
    }
    if (!get().hydrated || !serverHydrated) {
      pendingPreHydratePatch = mergePendingPatch(pendingPreHydratePatch, delta);
    }
    set({
      settings: sanitizedNext,
    });
    persistPreferencesIfHydrated();
  },

  patchSettings: (patch) => {
    if (!get().hydrated || !serverHydrated) {
      pendingPreHydratePatch = mergePendingPatch(pendingPreHydratePatch, patch);
    }
    set((state) => ({
      settings: applyChartSettingsPatch(state.settings, patch),
    }));
    persistPreferencesIfHydrated();
  },

  resetSettings: () => {
    pendingPreHydratePatch = {};
    trendMagicTableVisibleDirtyBeforeHydrate = false;
    trendMagicTablePositionDirtyBeforeHydrate = false;
    set({
      settings: cloneChartSettings(DEFAULT_CHART_SETTINGS),
      crosshairMagnetLocked: false,
      hideBarMarks: false,
      trendMagicTableVisible: true,
      trendMagicTablePosition: null,
    });
    persistPreferencesIfHydrated();
  },

  toggleCrosshairMagnetLocked: () => {
    set((state) => ({ crosshairMagnetLocked: !state.crosshairMagnetLocked }));
    persistPreferencesIfHydrated();
  },

  setCrosshairMagnetLocked: (locked) => {
    set({ crosshairMagnetLocked: locked });
    persistPreferencesIfHydrated();
  },

  toggleHideBarMarks: () => {
    set((state) => ({ hideBarMarks: !state.hideBarMarks }));
    persistPreferencesIfHydrated();
  },

  setHideBarMarks: (hidden) => {
    set({ hideBarMarks: hidden });
    persistPreferencesIfHydrated();
  },

  setHistoryLookbackDays: (days) => {
    if (days === null) {
      if (!get().hydrated || !serverHydrated) {
        historyLookbackDirtyBeforeHydrate = true;
      }
      set({ historyLookbackDays: null });
      persistPreferencesIfHydrated();
      return;
    }
    const normalized = normalizeHistoryLookbackDays(days);
    if (normalized === null) {
      return;
    }
    if (!get().hydrated || !serverHydrated) {
      historyLookbackDirtyBeforeHydrate = true;
    }
    set({ historyLookbackDays: normalized });
    persistPreferencesIfHydrated();
  },

  setTrendMagicTableVisible: (visible) => {
    if (!get().hydrated || !serverHydrated) {
      trendMagicTableVisibleDirtyBeforeHydrate = true;
    }
    set({ trendMagicTableVisible: Boolean(visible) });
    persistPreferencesIfHydrated();
  },

  toggleTrendMagicTableVisible: () => {
    if (!get().hydrated || !serverHydrated) {
      trendMagicTableVisibleDirtyBeforeHydrate = true;
    }
    set((state) => ({ trendMagicTableVisible: !state.trendMagicTableVisible }));
    persistPreferencesIfHydrated();
  },

  setTrendMagicTablePosition: (position) => {
    if (position !== null && position !== "top_right" && position !== "bottom_right") {
      return;
    }
    if (!get().hydrated || !serverHydrated) {
      trendMagicTablePositionDirtyBeforeHydrate = true;
    }
    set({ trendMagicTablePosition: position });
    persistPreferencesIfHydrated();
  },

  saveTemplate: (name, settings) => {
    const trimmed = name.trim();
    if (!trimmed) {
      return null;
    }
    const existingIndex = get().templates.findIndex(
      (tpl) => tpl.name.toLowerCase() === trimmed.toLowerCase(),
    );
    const id =
      existingIndex >= 0
        ? get().templates[existingIndex]!.id
        : `chart-tpl-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
    const record: ChartSettingsTemplate = {
      id,
      name: trimmed,
      settings: cloneChartSettings(settings),
    };
    set((state) => {
      const next = [...state.templates];
      const idx = next.findIndex((tpl) => tpl.id === record.id);
      if (idx >= 0) {
        next[idx] = record;
      } else {
        next.push(record);
      }
      return { templates: next };
    });
    if (get().hydrated) {
      const activeEpoch = settingsHydrateEpoch;
      void upsertChartSettingTemplate({
        name: record.name,
        settings: record.settings as unknown as Record<string, unknown>,
      })
        .then((res) => {
          if (activeEpoch === settingsHydrateEpoch && get().hydrated) {
            set({
              templates: res.templates.map((tpl) => ({
                id: tpl.id,
                name: tpl.name,
                settings: mergeChartSettings(tpl.settings),
              })),
            });
          }
        })
        .catch(() => undefined);
    }
    return record;
  },

  deleteTemplate: (templateId) => {
    set((state) => ({
      templates: state.templates.filter((tpl) => tpl.id !== templateId),
    }));
    if (get().hydrated) {
      const activeEpoch = settingsHydrateEpoch;
      void deleteChartSettingTemplate(templateId)
        .then((res) => {
          if (activeEpoch === settingsHydrateEpoch && get().hydrated) {
            set({
              templates: res.templates.map((tpl) => ({
                id: tpl.id,
                name: tpl.name,
                settings: mergeChartSettings(tpl.settings),
              })),
            });
          }
        })
        .catch(() => undefined);
    }
  },

  addCustomTimeframe: (tf) => {
    const norm = tf.trim().toLowerCase() === "d" ? "1d" : tf.trim().toLowerCase();
    if (!norm) {
      return false;
    }
    if (
      DEFAULT_DISPLAY_TIMEFRAMES.includes(norm) ||
      get().customTimeframes.includes(norm)
    ) {
      return false;
    }
    set((state) => ({
      customTimeframes: [...state.customTimeframes, norm],
    }));
    persistPreferencesIfHydrated();
    return true;
  },

  removeCustomTimeframe: (tf) => {
    set((state) => ({
      customTimeframes: state.customTimeframes.filter((item) => item !== tf),
    }));
    persistPreferencesIfHydrated();
  },
}));
