import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type {
  DrawingTemplateRecord,
  DrawingUpdateInput,
  PersistedDrawingType,
} from "../api/types";
import { AnchoredPortalPopover } from "../components/AnchoredPortalPopover";
import { DrawingTemplateMenu } from "./DrawingTemplateMenu";
import { clampPositionAnchors, resolveDrawingExtendMode, snapPriceToTick } from "./geometry";
import { useDraggableDialog } from "./useDraggableDialog";
import {
  TRADINGVIEW_COLOR_GRID,
  extractTemplateMetadata,
  type DrawingAnchor,
  type DrawingEndpointStyle,
  type DrawingExtendMode,
  type DrawingLineStyle,
  type DrawingMetadataConfig,
  type DrawingRecord,
  type DrawingStatsMode,
  type DrawingStyleConfig,
  type DrawingTextHAlign,
  type DrawingTextVAlign,
} from "./types";

export interface DrawingSettingsDialogProps {
  drawing: DrawingRecord;
  tickSize: number;
  mutating: boolean;
  templates?: readonly DrawingTemplateRecord[] | undefined;
  onSaveTemplatePayload?:
    | ((
        name: string,
        style: Record<string, unknown>,
        metadata: Record<string, unknown>,
      ) => void)
    | undefined;
  onSetDefaultTemplate?: ((templateId: string, isDefault: boolean) => void) | undefined;
  onDeleteTemplate?: ((templateId: string) => void) | undefined;
  onSave: (payload: DrawingUpdateInput) => void;
  onClose: () => void;
}

type SettingsTabId = "inputs" | "style" | "text" | "coordinates" | "visibility";

const BOX_TYPES = new Set<PersistedDrawingType>([
  "rectangle",
  "fvg_box",
  "order_block",
  "measure",
]);
const EXTEND_BOX_TYPES = new Set<PersistedDrawingType>([
  "rectangle",
  "fvg_box",
  "order_block",
]);
const LINE_TYPES = new Set<PersistedDrawingType>(["trendline", "ray", "hline", "vline", "path"]);
const FONT_SIZE_OPTIONS: readonly number[] = [10, 12, 14, 16, 18, 20, 24];

const FRIENDLY_TYPE_LABELS: Record<PersistedDrawingType, string> = {
  trendline: "Trendline",
  ray: "Ray",
  hline: "Horizontal Line",
  vline: "Vertical Line",
  rectangle: "Rectangle",
  path: "Path",
  fvg_box: "FVG Box",
  order_block: "Order Block",
  long_position: "Long Position",
  short_position: "Short Position",
  measure: "Measure",
};

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

function defaultLineColorForType(type: PersistedDrawingType): string {
  if (type === "rectangle" || type === "order_block") {
    return "#a855f7";
  }
  if (type === "fvg_box") {
    return "#22c55e";
  }
  if (type === "long_position" || type === "short_position") {
    return "#94a3b8";
  }
  return "#38bdf8";
}

function priceDecimalsForTick(tickSize: number): number {
  const str = tickSize.toString();
  const dot = str.indexOf(".");
  return dot === -1 ? 0 : Math.min(4, str.length - dot - 1);
}

interface ColorStylePickerProps {
  ariaLabel: string;
  color: string;
  opacity: number;
  thickness?: number;
  lineStyle?: DrawingLineStyle;
  showOpacity?: boolean;
  showLineControls?: boolean;
  isOpen: boolean;
  onToggleOpen: () => void;
  onClose: () => void;
  onChangeColor: (next: string) => void;
  onChangeOpacity?: (next: number) => void;
  onChangeThickness?: (next: number) => void;
  onChangeLineStyle?: (next: DrawingLineStyle) => void;
}

function ColorStylePicker({
  ariaLabel,
  color,
  opacity,
  thickness = 2,
  lineStyle = "solid",
  showOpacity = true,
  showLineControls = true,
  isOpen,
  onToggleOpen,
  onClose,
  onChangeColor,
  onChangeOpacity,
  onChangeThickness,
  onChangeLineStyle,
}: ColorStylePickerProps) {
  const triggerRef = useRef<HTMLButtonElement | null>(null);
  const safeHex = /^#[0-9a-f]{6}$/i.test(color) ? color : "#38bdf8";

  return (
    <div className="drawing-color-picker">
      <button
        ref={triggerRef}
        type="button"
        className="drawing-style-pill"
        aria-label={ariaLabel}
        aria-expanded={isOpen}
        onClick={onToggleOpen}
      >
        <span
          className="drawing-style-pill__swatch"
          style={{ backgroundColor: color, opacity }}
        />
        {showLineControls && (
          <span
            className={`drawing-style-pill__preview drawing-style-pill__preview--${lineStyle}`}
            style={{ borderTopColor: color, borderTopWidth: `${Math.min(4, Math.max(1, thickness))}px` }}
          />
        )}
      </button>

      <AnchoredPortalPopover
        open={isOpen}
        anchorEl={triggerRef.current}
        onClose={onClose}
        placement="bottom-start"
        className="drawing-color-popover"
        role="dialog"
        ariaLabel={`${ariaLabel} palette`}
      >
        <div className="drawing-color-grid">
          {TRADINGVIEW_COLOR_GRID.flat().map((hex) => (
            <button
              key={hex}
              type="button"
              className={
                color.toLowerCase() === hex.toLowerCase()
                  ? "drawing-color-grid__cell drawing-color-grid__cell--active"
                  : "drawing-color-grid__cell"
              }
              style={{ backgroundColor: hex }}
              aria-label={`${ariaLabel} ${hex}`}
              onClick={() => onChangeColor(hex)}
            />
          ))}
        </div>

        <label className="drawing-popover__custom-row">
          <span>Custom</span>
          <input
            type="color"
            aria-label={`${ariaLabel} custom color`}
            value={safeHex}
            onChange={(event) => onChangeColor(event.target.value)}
          />
        </label>

        {showOpacity && onChangeOpacity && (
          <label className="drawing-color-popover__section">
            <div className="drawing-color-popover__label-row">
              <span>Opacity</span>
              <span>{Math.round(opacity * 100)}%</span>
            </div>
            <input
              type="range"
              aria-label={`${ariaLabel} opacity`}
              min={0}
              max={100}
              step={5}
              value={Math.round(opacity * 100)}
              onChange={(event) => onChangeOpacity(Number(event.target.value) / 100)}
            />
          </label>
        )}

        {showLineControls && onChangeThickness && (
          <div className="drawing-color-popover__section">
            <span>Thickness</span>
            <div className="drawing-segmented">
              {[1, 2, 3, 4].map((w) => (
                <button
                  key={w}
                  type="button"
                  aria-label={`${ariaLabel} ${w}px`}
                  className={
                    thickness === w
                      ? "drawing-segmented__btn drawing-segmented__btn--active"
                      : "drawing-segmented__btn"
                  }
                  onClick={() => onChangeThickness(w)}
                >
                  {w}px
                </button>
              ))}
            </div>
          </div>
        )}

        {showLineControls && onChangeLineStyle && (
          <div className="drawing-color-popover__section">
            <span>Line style</span>
            <div className="drawing-segmented">
              {(["solid", "dashed", "dotted"] as const).map((st) => (
                <button
                  key={st}
                  type="button"
                  aria-label={`${ariaLabel} ${st}`}
                  className={
                    lineStyle === st
                      ? "drawing-segmented__btn drawing-segmented__btn--active"
                      : "drawing-segmented__btn"
                  }
                  onClick={() => onChangeLineStyle(st)}
                >
                  {st === "solid" ? "――" : st === "dashed" ? "---" : "···"}
                </button>
              ))}
            </div>
          </div>
        )}
      </AnchoredPortalPopover>
    </div>
  );
}

export function DrawingSettingsDialog({
  drawing,
  tickSize,
  mutating,
  templates = [],
  onSaveTemplatePayload,
  onSetDefaultTemplate,
  onDeleteTemplate,
  onSave,
  onClose,
}: DrawingSettingsDialogProps) {
  const isPosition = drawing.type === "long_position" || drawing.type === "short_position";
  const [activeTab, setActiveTab] = useState<SettingsTabId>(() =>
    drawing.type === "long_position" || drawing.type === "short_position" ? "inputs" : "style",
  );
  const [openPicker, setOpenPicker] = useState<
    "line" | "middle" | "background" | "text" | "stop" | "target" | null
  >(null);
  const [templateMenuOpen, setTemplateMenuOpen] = useState(false);
  const templateBtnRef = useRef<HTMLButtonElement | null>(null);
  const closePicker = () => setOpenPicker(null);
  const { position, dragging, handleHeaderPointerDown } = useDraggableDialog(364, 480);

  const defaultColor = defaultLineColorForType(drawing.type);
  const style = (drawing.style ?? {}) as DrawingStyleConfig;
  const meta = (drawing.metadata ?? {}) as DrawingMetadataConfig;

  const [color, setColor] = useState<string>(
    typeof style.color === "string" && style.color.trim() ? style.color.trim() : defaultColor,
  );
  const [opacity, setOpacity] = useState<number>(
    typeof style.opacity === "number" && Number.isFinite(style.opacity)
      ? Math.min(1, Math.max(0, style.opacity))
      : 1,
  );
  const [borderEnabled, setBorderEnabled] = useState<boolean>(style.borderEnabled !== false);
  const [lineWidth, setLineWidth] = useState<number>(
    typeof style.lineWidth === "number" && Number.isFinite(style.lineWidth)
      ? Math.min(4, Math.max(1, Math.round(style.lineWidth)))
      : 2,
  );
  const [lineStyle, setLineStyle] = useState<DrawingLineStyle>(
    style.lineStyle === "dashed" || style.lineStyle === "dotted" ? style.lineStyle : "solid",
  );
  const [leftEnd, setLeftEnd] = useState<DrawingEndpointStyle>(
    style.leftEnd === "arrow" ? "arrow" : "normal",
  );
  const [rightEnd, setRightEnd] = useState<DrawingEndpointStyle>(
    style.rightEnd === "arrow"
      ? "arrow"
      : style.rightEnd === "normal"
        ? "normal"
        : drawing.type === "path"
          ? "arrow"
          : "normal",
  );

  const [showMiddleLine, setShowMiddleLine] = useState<boolean>(style.showMiddleLine === true);
  const [middleLineColor, setMiddleLineColor] = useState<string>(
    typeof style.middleLineColor === "string" && style.middleLineColor.trim()
      ? style.middleLineColor.trim()
      : defaultColor,
  );
  const [middleLineOpacity, setMiddleLineOpacity] = useState<number>(
    typeof style.middleLineOpacity === "number" && Number.isFinite(style.middleLineOpacity)
      ? Math.min(1, Math.max(0, style.middleLineOpacity))
      : 1,
  );
  const [middleLineWidth, setMiddleLineWidth] = useState<number>(
    typeof style.middleLineWidth === "number" && Number.isFinite(style.middleLineWidth)
      ? Math.min(4, Math.max(1, Math.round(style.middleLineWidth)))
      : 1,
  );
  const [middleLineStyle, setMiddleLineStyle] = useState<DrawingLineStyle>(
    style.middleLineStyle === "solid" || style.middleLineStyle === "dotted"
      ? style.middleLineStyle
      : "dashed",
  );

  const [showBackground, setShowBackground] = useState<boolean>(style.showBackground !== false);
  const [fillColor, setFillColor] = useState<string>(
    typeof style.fillColor === "string" && style.fillColor.trim()
      ? style.fillColor.trim()
      : defaultColor,
  );
  const [fillOpacity, setFillOpacity] = useState<number>(
    typeof style.fillOpacity === "number" && Number.isFinite(style.fillOpacity)
      ? Math.min(1, Math.max(0, style.fillOpacity))
      : 0.2,
  );

  const [extendMode, setExtendMode] = useState<DrawingExtendMode>(resolveDrawingExtendMode(drawing));
  const [showMiddlePoint, setShowMiddlePoint] = useState<boolean>(meta.showMiddlePoint === true);
  const [showPriceLabels, setShowPriceLabels] = useState<boolean>(meta.showPriceLabels === true);
  const [statsMode, setStatsMode] = useState<DrawingStatsMode>(
    meta.statsMode === "compact" || meta.statsMode === "full" ? meta.statsMode : "hidden",
  );
  const [statsPosition, setStatsPosition] = useState<DrawingTextHAlign>(
    meta.statsPosition === "left" || meta.statsPosition === "center"
      ? meta.statsPosition
      : "right",
  );
  const [alwaysShowStats, setAlwaysShowStats] = useState<boolean>(meta.alwaysShowStats === true);

  const [label, setLabel] = useState<string>(typeof meta.label === "string" ? meta.label : "");
  const [textColor, setTextColor] = useState<string>(
    typeof style.textColor === "string" && style.textColor.trim()
      ? style.textColor.trim()
      : "#f8fafc",
  );
  const [fontSize, setFontSize] = useState<number>(
    typeof style.fontSize === "number" && Number.isFinite(style.fontSize)
      ? Math.round(style.fontSize)
      : 12,
  );
  const [fontBold, setFontBold] = useState<boolean>(style.fontBold === true);
  const [fontItalic, setFontItalic] = useState<boolean>(style.fontItalic === true);
  const [textVAlign, setTextVAlign] = useState<DrawingTextVAlign>(
    style.textVAlign === "top" || style.textVAlign === "bottom" ? style.textVAlign : "middle",
  );
  const [textHAlign, setTextHAlign] = useState<DrawingTextHAlign>(
    style.textHAlign === "left" || style.textHAlign === "right" ? style.textHAlign : "center",
  );

  const [locked, setLocked] = useState<boolean>(meta.locked === true);
  const [hidden, setHidden] = useState<boolean>(meta.hidden === true);
  const [stopColor, setStopColor] = useState<string>(
    typeof style.stopColor === "string" && style.stopColor.trim() ? style.stopColor.trim() : "#ef4444",
  );
  const [stopOpacity, setStopOpacity] = useState<number>(
    typeof style.stopOpacity === "number" && Number.isFinite(style.stopOpacity)
      ? Math.min(1, Math.max(0, style.stopOpacity))
      : 0.22,
  );
  const [targetColor, setTargetColor] = useState<string>(
    typeof style.targetColor === "string" && style.targetColor.trim()
      ? style.targetColor.trim()
      : "#22c55e",
  );
  const [targetOpacity, setTargetOpacity] = useState<number>(
    typeof style.targetOpacity === "number" && Number.isFinite(style.targetOpacity)
      ? Math.min(1, Math.max(0, style.targetOpacity))
      : 0.22,
  );
  const [accountSize, setAccountSize] = useState<string>(
    typeof meta.accountSize === "number" && Number.isFinite(meta.accountSize)
      ? String(meta.accountSize)
      : "1000",
  );
  const [lotSize, setLotSize] = useState<string>(
    typeof meta.lotSize === "number" && Number.isFinite(meta.lotSize)
      ? String(meta.lotSize)
      : "1",
  );
  const [riskAmount, setRiskAmount] = useState<string>(
    typeof meta.riskAmount === "number" && Number.isFinite(meta.riskAmount)
      ? String(meta.riskAmount)
      : "25",
  );
  const [riskType, setRiskType] = useState<"percent" | "currency">(
    meta.riskType === "currency" ? "currency" : "percent",
  );
  const [leverage, setLeverage] = useState<string>(
    typeof meta.leverage === "number" && Number.isFinite(meta.leverage)
      ? String(meta.leverage)
      : "10000",
  );
  const [qtyPrecision, setQtyPrecision] = useState<"default" | "0" | "1" | "2">(
    meta.qtyPrecision === "0" || meta.qtyPrecision === "1" || meta.qtyPrecision === "2"
      ? meta.qtyPrecision
      : "default",
  );
  const [compactStatsMode, setCompactStatsMode] = useState<boolean>(
    meta.compactStatsMode !== false,
  );
  const [anchorPrices, setAnchorPrices] = useState<Record<string, string>>(() => {
    const initial: Record<string, string> = {};
    for (const anchor of drawing.coordinates.anchors) {
      initial[anchor.role] = String(anchor.price);
    }
    return initial;
  });

  const applyFormFromStyleAndMeta = (
    nextStyleRaw: Record<string, unknown>,
    nextMetaRaw: Record<string, unknown>,
    type: PersistedDrawingType,
  ) => {
    const fallback = defaultLineColorForType(type);
    const s = nextStyleRaw as DrawingStyleConfig;
    const m = nextMetaRaw as DrawingMetadataConfig;
    setColor(typeof s.color === "string" && s.color.trim() ? s.color.trim() : fallback);
    setOpacity(
      typeof s.opacity === "number" && Number.isFinite(s.opacity)
        ? Math.min(1, Math.max(0, s.opacity))
        : 1,
    );
    setBorderEnabled(s.borderEnabled !== false);
    setLineWidth(
      typeof s.lineWidth === "number" && Number.isFinite(s.lineWidth)
        ? Math.min(4, Math.max(1, Math.round(s.lineWidth)))
        : 2,
    );
    setLineStyle(
      s.lineStyle === "dashed" || s.lineStyle === "dotted" ? s.lineStyle : "solid",
    );
    setLeftEnd(s.leftEnd === "arrow" ? "arrow" : "normal");
    setRightEnd(
      s.rightEnd === "arrow"
        ? "arrow"
        : s.rightEnd === "normal"
          ? "normal"
          : type === "path"
            ? "arrow"
            : "normal",
    );
    setShowMiddleLine(s.showMiddleLine === true);
    setMiddleLineColor(
      typeof s.middleLineColor === "string" && s.middleLineColor.trim()
        ? s.middleLineColor.trim()
        : fallback,
    );
    setMiddleLineOpacity(
      typeof s.middleLineOpacity === "number" && Number.isFinite(s.middleLineOpacity)
        ? Math.min(1, Math.max(0, s.middleLineOpacity))
        : 1,
    );
    setMiddleLineWidth(
      typeof s.middleLineWidth === "number" && Number.isFinite(s.middleLineWidth)
        ? Math.min(4, Math.max(1, Math.round(s.middleLineWidth)))
        : 1,
    );
    setMiddleLineStyle(
      s.middleLineStyle === "solid" || s.middleLineStyle === "dotted"
        ? s.middleLineStyle
        : "dashed",
    );
    setShowBackground(s.showBackground !== false);
    setFillColor(
      typeof s.fillColor === "string" && s.fillColor.trim() ? s.fillColor.trim() : fallback,
    );
    setFillOpacity(
      typeof s.fillOpacity === "number" && Number.isFinite(s.fillOpacity)
        ? Math.min(1, Math.max(0, s.fillOpacity))
        : 0.2,
    );
    setTextColor(
      typeof s.textColor === "string" && s.textColor.trim() ? s.textColor.trim() : "#f8fafc",
    );
    setFontSize(
      typeof s.fontSize === "number" && Number.isFinite(s.fontSize) ? Math.round(s.fontSize) : 12,
    );
    setFontBold(s.fontBold === true);
    setFontItalic(s.fontItalic === true);
    setTextVAlign(s.textVAlign === "top" || s.textVAlign === "bottom" ? s.textVAlign : "middle");
    setTextHAlign(s.textHAlign === "left" || s.textHAlign === "right" ? s.textHAlign : "center");

    setLabel(typeof m.label === "string" ? m.label : "");
    setExtendMode(
      m.extend === "none" || m.extend === "left" || m.extend === "right" || m.extend === "both"
        ? m.extend
        : type === "order_block"
          ? m.extend_right === false
            ? "none"
            : "right"
          : type === "fvg_box" && m.extend_right === true
            ? "right"
            : "none",
    );
    setShowMiddlePoint(m.showMiddlePoint === true);
    setShowPriceLabels(m.showPriceLabels === true);
    const defaultStatsMode: DrawingStatsMode =
      type === "long_position" || type === "short_position" ? "full" : "hidden";
    setStatsMode(
      m.statsMode === "compact" || m.statsMode === "full" || m.statsMode === "hidden"
        ? m.statsMode
        : defaultStatsMode,
    );
    setStatsPosition(
      m.statsPosition === "left" || m.statsPosition === "center" ? m.statsPosition : "right",
    );
    setAlwaysShowStats(m.alwaysShowStats === true);
    setStopColor(
      typeof s.stopColor === "string" && s.stopColor.trim() ? s.stopColor.trim() : "#ef4444",
    );
    setStopOpacity(
      typeof s.stopOpacity === "number" && Number.isFinite(s.stopOpacity)
        ? Math.min(1, Math.max(0, s.stopOpacity))
        : 0.22,
    );
    setTargetColor(
      typeof s.targetColor === "string" && s.targetColor.trim() ? s.targetColor.trim() : "#22c55e",
    );
    setTargetOpacity(
      typeof s.targetOpacity === "number" && Number.isFinite(s.targetOpacity)
        ? Math.min(1, Math.max(0, s.targetOpacity))
        : 0.22,
    );
    setAccountSize(
      typeof m.accountSize === "number" && Number.isFinite(m.accountSize)
        ? String(m.accountSize)
        : "1000",
    );
    setLotSize(
      typeof m.lotSize === "number" && Number.isFinite(m.lotSize) ? String(m.lotSize) : "1",
    );
    setRiskAmount(
      typeof m.riskAmount === "number" && Number.isFinite(m.riskAmount)
        ? String(m.riskAmount)
        : "25",
    );
    setRiskType(m.riskType === "currency" ? "currency" : "percent");
    setLeverage(
      typeof m.leverage === "number" && Number.isFinite(m.leverage)
        ? String(m.leverage)
        : "10000",
    );
    setQtyPrecision(
      m.qtyPrecision === "0" || m.qtyPrecision === "1" || m.qtyPrecision === "2"
        ? m.qtyPrecision
        : "default",
    );
    setCompactStatsMode(m.compactStatsMode !== false);
  };

  useEffect(() => {
    const pos = drawing.type === "long_position" || drawing.type === "short_position";
    setActiveTab((prev) => {
      if (pos && (prev === "text" || prev === "coordinates")) {
        return "inputs";
      }
      if (!pos && prev === "inputs") {
        return "style";
      }
      return prev;
    });
    applyFormFromStyleAndMeta(drawing.style ?? {}, drawing.metadata ?? {}, drawing.type);
    setLocked(drawing.metadata?.locked === true);
    setHidden(drawing.metadata?.hidden === true);
    setOpenPicker(null);
    setTemplateMenuOpen(false);
    const nextPrices: Record<string, string> = {};
    for (const anchor of drawing.coordinates.anchors) {
      nextPrices[anchor.role] = String(anchor.price);
    }
    setAnchorPrices(nextPrices);
  }, [drawing]);

  const isBox = BOX_TYPES.has(drawing.type);
  const isLine = LINE_TYPES.has(drawing.type);
  const showExtend = drawing.type === "trendline" || EXTEND_BOX_TYPES.has(drawing.type);
  const showMiddleLineRow = drawing.type === "rectangle" || drawing.type === "order_block";
  const priceDecimals = priceDecimalsForTick(tickSize);
  const safeEntryPrice = (() => {
    const parsed = Number(anchorPrices.entry);
    if (Number.isFinite(parsed) && parsed > 0) {
      return parsed;
    }
    return drawing.coordinates.anchors.find((a) => a.role === "entry")?.price ?? 100;
  })();
  const safeTargetPrice = (() => {
    const parsed = Number(anchorPrices.target);
    if (Number.isFinite(parsed) && parsed > 0) {
      return parsed;
    }
    return drawing.coordinates.anchors.find((a) => a.role === "target")?.price ?? safeEntryPrice;
  })();
  const safeStopPrice = (() => {
    const parsed = Number(anchorPrices.stop);
    if (Number.isFinite(parsed) && parsed > 0) {
      return parsed;
    }
    return drawing.coordinates.anchors.find((a) => a.role === "stop")?.price ?? safeEntryPrice;
  })();
  const profitTicks = Math.max(
    1,
    Math.round(
      (drawing.type === "short_position"
        ? safeEntryPrice - safeTargetPrice
        : safeTargetPrice - safeEntryPrice) / tickSize,
    ),
  );
  const stopTicks = Math.max(
    1,
    Math.round(
      (drawing.type === "short_position"
        ? safeStopPrice - safeEntryPrice
        : safeEntryPrice - safeStopPrice) / tickSize,
    ),
  );

  const handlePositionProfitTicksChange = (rawTicks: string) => {
    const parsedTicks = Number(rawTicks);
    if (!Number.isFinite(parsedTicks)) {
      return;
    }
    const clampedTicks = Math.max(1, Math.round(parsedTicks));
    const nextPrice =
      drawing.type === "short_position"
        ? Math.max(tickSize, safeEntryPrice - clampedTicks * tickSize)
        : safeEntryPrice + clampedTicks * tickSize;
    const snapped = Math.max(tickSize, snapPriceToTick(nextPrice, tickSize));
    setAnchorPrices((prev) => ({ ...prev, target: snapped.toFixed(priceDecimals) }));
  };

  const handlePositionStopTicksChange = (rawTicks: string) => {
    const parsedTicks = Number(rawTicks);
    if (!Number.isFinite(parsedTicks)) {
      return;
    }
    const clampedTicks = Math.max(1, Math.round(parsedTicks));
    const nextPrice =
      drawing.type === "short_position"
        ? safeEntryPrice + clampedTicks * tickSize
        : Math.max(tickSize, safeEntryPrice - clampedTicks * tickSize);
    const snapped = Math.max(tickSize, snapPriceToTick(nextPrice, tickSize));
    setAnchorPrices((prev) => ({ ...prev, stop: snapped.toFixed(priceDecimals) }));
  };

  const buildCurrentStylePayload = (): Record<string, unknown> => {
    const nextStyle: Record<string, unknown> = {
      ...drawing.style,
      color,
      opacity,
      lineWidth,
      lineStyle,
      textColor,
      fontSize,
      fontBold,
      fontItalic,
      textVAlign,
      textHAlign,
    };
    if (drawing.type === "trendline" || drawing.type === "ray" || drawing.type === "path") {
      nextStyle.leftEnd = leftEnd;
      nextStyle.rightEnd = rightEnd;
    }
    if (isBox) {
      nextStyle.borderEnabled = borderEnabled;
      nextStyle.showBackground = showBackground;
      nextStyle.fillColor = fillColor;
      nextStyle.fillOpacity = fillOpacity;
    }
    if (isPosition) {
      nextStyle.stopColor = stopColor;
      nextStyle.stopOpacity = stopOpacity;
      nextStyle.targetColor = targetColor;
      nextStyle.targetOpacity = targetOpacity;
    }
    if (showMiddleLineRow) {
      nextStyle.showMiddleLine = showMiddleLine;
      nextStyle.middleLineColor = middleLineColor;
      nextStyle.middleLineOpacity = middleLineOpacity;
      nextStyle.middleLineWidth = middleLineWidth;
      nextStyle.middleLineStyle = middleLineStyle;
    }
    return nextStyle;
  };

  const buildCurrentMetadataPayload = (includeInstanceFlags: boolean): Record<string, unknown> => {
    const nextMetadata: Record<string, unknown> = {
      ...drawing.metadata,
      label: label.trim(),
    };
    if (showExtend) {
      nextMetadata.extend = extendMode;
      if (drawing.type === "order_block" || drawing.type === "fvg_box") {
        nextMetadata.extend_right = extendMode === "right" || extendMode === "both";
      }
    }
    if (drawing.type === "trendline") {
      nextMetadata.showMiddlePoint = showMiddlePoint;
      nextMetadata.statsMode = statsMode;
      nextMetadata.statsPosition = statsPosition;
      nextMetadata.alwaysShowStats = alwaysShowStats;
    }
    if (isPosition) {
      nextMetadata.showPriceLabels = showPriceLabels;
      nextMetadata.statsMode = statsMode;
      nextMetadata.compactStatsMode = compactStatsMode;
      nextMetadata.alwaysShowStats = alwaysShowStats;
      nextMetadata.accountSize = Math.max(1, Number(accountSize) || 1000);
      nextMetadata.lotSize = Math.max(0.01, Number(lotSize) || 1);
      nextMetadata.riskAmount = Math.max(0.01, Number(riskAmount) || 25);
      nextMetadata.riskType = riskType;
      nextMetadata.leverage = Math.max(1, Number(leverage) || 10000);
      nextMetadata.qtyPrecision = qtyPrecision;
    }
    if (isLine) {
      nextMetadata.showPriceLabels = showPriceLabels;
    }
    if (includeInstanceFlags) {
      nextMetadata.locked = locked;
      nextMetadata.hidden = hidden;
    }
    return nextMetadata;
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    let updatedAnchors: DrawingAnchor[] = drawing.coordinates.anchors.map((anchor) => {
      const parsed = Number(anchorPrices[anchor.role]);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        return { ...anchor };
      }
      return {
        ...anchor,
        price: Math.max(tickSize, snapPriceToTick(parsed, tickSize)),
      };
    });

    if (drawing.type === "long_position" || drawing.type === "short_position") {
      updatedAnchors = clampPositionAnchors(drawing.type, updatedAnchors, "entry", tickSize);
    }

    onSave({
      coordinates: { anchors: updatedAnchors },
      style: buildCurrentStylePayload(),
      metadata: buildCurrentMetadataPayload(true),
    });
  };

  const togglePicker = (target: "line" | "middle" | "background" | "text" | "stop" | "target") => {
    setOpenPicker((prev) => (prev === target ? null : target));
    setTemplateMenuOpen(false);
  };

  const tabItems = isPosition
    ? ([
        { id: "inputs", label: "Inputs" },
        { id: "style", label: "Style" },
        { id: "visibility", label: "Visibility" },
      ] as const)
    : ([
        { id: "style", label: "Style" },
        { id: "text", label: "Text" },
        { id: "coordinates", label: "Coordinates" },
        { id: "visibility", label: "Visibility" },
      ] as const);

  const dialogNode = (
    <div
      className="drawing-settings-dialog"
      role="dialog"
      aria-label="Drawing settings"
      style={{ left: `${position.x}px`, top: `${position.y}px` }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
    >
      <header
        className={
          dragging
            ? "drawing-settings-dialog__header drawing-settings-dialog__header--dragging"
            : "drawing-settings-dialog__header"
        }
        onPointerDown={handleHeaderPointerDown}
      >
        <strong>{FRIENDLY_TYPE_LABELS[drawing.type]}</strong>
        <button
          type="button"
          className="drawing-settings-dialog__close"
          aria-label="Close drawing settings"
          onClick={onClose}
        >
          ×
        </button>
      </header>

      <div className="drawing-settings-dialog__tabs" role="tablist" aria-label="Settings tabs">
        {tabItems.map((tab) => (
          <button
            key={tab.id}
            type="button"
            role="tab"
            aria-selected={activeTab === tab.id}
            className={
              activeTab === tab.id
                ? "drawing-settings-dialog__tab drawing-settings-dialog__tab--active"
                : "drawing-settings-dialog__tab"
            }
            onClick={() => {
              setActiveTab(tab.id);
              setOpenPicker(null);
            }}
          >
            {tab.label}
          </button>
        ))}
      </div>

      <form className="drawing-settings-dialog__form" onSubmit={handleSubmit}>
        {activeTab === "inputs" && isPosition && (
          <div className="drawing-settings-dialog__panel" role="tabpanel" aria-label="Inputs tab">
            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-account-size">
                Account size
              </label>
              <input
                id="pos-account-size"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={accountSize}
                onChange={(event) => setAccountSize(event.target.value)}
              />
            </div>

            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-lot-size">
                Lot size
              </label>
              <input
                id="pos-lot-size"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={lotSize}
                onChange={(event) => setLotSize(event.target.value)}
              />
            </div>

            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-risk">
                Risk
              </label>
              <div className="drawing-settings-dialog__inline-controls">
                <input
                  id="pos-risk"
                  type="number"
                  step="any"
                  className="drawing-settings-dialog__input-num drawing-settings-dialog__input-num--sm"
                  value={riskAmount}
                  onChange={(event) => setRiskAmount(event.target.value)}
                />
                <select
                  aria-label="Risk unit"
                  className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                  value={riskType}
                  onChange={(event) =>
                    setRiskType(event.target.value as "percent" | "currency")
                  }
                >
                  <option value="percent">%</option>
                  <option value="currency">USD</option>
                </select>
              </div>
            </div>

            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-entry-price">
                Entry price
              </label>
              <input
                id="pos-entry-price"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={anchorPrices.entry ?? String(safeEntryPrice)}
                onChange={(event) =>
                  setAnchorPrices((prev) => ({ ...prev, entry: event.target.value }))
                }
              />
            </div>

            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-leverage">
                Leverage
              </label>
              <input
                id="pos-leverage"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={leverage}
                onChange={(event) => setLeverage(event.target.value)}
              />
            </div>

            <div className="drawing-settings-dialog__section-title">PROFIT LEVEL</div>
            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-profit-ticks">
                Ticks
              </label>
              <input
                id="pos-profit-ticks"
                type="number"
                min={1}
                step={1}
                className="drawing-settings-dialog__input-num"
                value={profitTicks}
                onChange={(event) => handlePositionProfitTicksChange(event.target.value)}
              />
            </div>
            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-profit-price">
                Price
              </label>
              <input
                id="pos-profit-price"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={anchorPrices.target ?? String(safeTargetPrice)}
                onChange={(event) =>
                  setAnchorPrices((prev) => ({ ...prev, target: event.target.value }))
                }
              />
            </div>

            <div className="drawing-settings-dialog__section-title">STOP LEVEL</div>
            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-stop-ticks">
                Ticks
              </label>
              <input
                id="pos-stop-ticks"
                type="number"
                min={1}
                step={1}
                className="drawing-settings-dialog__input-num"
                value={stopTicks}
                onChange={(event) => handlePositionStopTicksChange(event.target.value)}
              />
            </div>
            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-stop-price">
                Price
              </label>
              <input
                id="pos-stop-price"
                type="number"
                step="any"
                className="drawing-settings-dialog__input-num"
                value={anchorPrices.stop ?? String(safeStopPrice)}
                onChange={(event) =>
                  setAnchorPrices((prev) => ({ ...prev, stop: event.target.value }))
                }
              />
            </div>

            <div className="drawing-settings-dialog__kv-row">
              <label className="drawing-settings-dialog__kv-label" htmlFor="pos-qty-precision">
                QTY precision
              </label>
              <select
                id="pos-qty-precision"
                className="drawing-settings-dialog__select"
                value={qtyPrecision}
                onChange={(event) =>
                  setQtyPrecision(event.target.value as "default" | "0" | "1" | "2")
                }
              >
                <option value="default">Default</option>
                <option value="0">0</option>
                <option value="1">1</option>
                <option value="2">2</option>
              </select>
            </div>
          </div>
        )}

        {activeTab === "style" && (
          <div className="drawing-settings-dialog__panel" role="tabpanel" aria-label="Style tab">
            {isPosition ? (
              <>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Lines</span>
                  <ColorStylePicker
                    ariaLabel="Position lines picker"
                    color={color}
                    opacity={opacity}
                    thickness={lineWidth}
                    lineStyle={lineStyle}
                    isOpen={openPicker === "line"}
                    onToggleOpen={() => togglePicker("line")}
                    onClose={closePicker}
                    onChangeColor={setColor}
                    onChangeOpacity={setOpacity}
                    onChangeThickness={setLineWidth}
                    onChangeLineStyle={setLineStyle}
                  />
                </div>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Stop color</span>
                  <ColorStylePicker
                    ariaLabel="Stop color picker"
                    color={stopColor}
                    opacity={stopOpacity}
                    showLineControls={false}
                    isOpen={openPicker === "stop"}
                    onToggleOpen={() => togglePicker("stop")}
                    onClose={closePicker}
                    onChangeColor={setStopColor}
                    onChangeOpacity={setStopOpacity}
                  />
                </div>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Target color</span>
                  <ColorStylePicker
                    ariaLabel="Target color picker"
                    color={targetColor}
                    opacity={targetOpacity}
                    showLineControls={false}
                    isOpen={openPicker === "target"}
                    onToggleOpen={() => togglePicker("target")}
                    onClose={closePicker}
                    onChangeColor={setTargetColor}
                    onChangeOpacity={setTargetOpacity}
                  />
                </div>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Text</span>
                  <div className="drawing-settings-dialog__inline-controls">
                    <ColorStylePicker
                      ariaLabel="Position text color picker"
                      color={textColor}
                      opacity={1}
                      showOpacity={false}
                      showLineControls={false}
                      isOpen={openPicker === "text"}
                      onToggleOpen={() => togglePicker("text")}
                      onClose={closePicker}
                      onChangeColor={setTextColor}
                    />
                    <select
                      aria-label="Position font size"
                      className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                      value={fontSize}
                      onChange={(event) => setFontSize(Number(event.target.value))}
                    >
                      {FONT_SIZE_OPTIONS.map((sz) => (
                        <option key={sz} value={sz}>
                          {sz}
                        </option>
                      ))}
                    </select>
                  </div>
                </div>
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    aria-label="Settings price labels"
                    checked={showPriceLabels}
                    onChange={(event) => setShowPriceLabels(event.target.checked)}
                  />
                  <span>Price labels</span>
                </label>

                <div className="drawing-settings-dialog__section-title">INFO</div>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Stats</span>
                  <select
                    aria-label="Position stats mode"
                    className="drawing-settings-dialog__select"
                    value={statsMode}
                    onChange={(event) => setStatsMode(event.target.value as DrawingStatsMode)}
                  >
                    <option value="full">TP price offset, TP p...</option>
                    <option value="compact">R:R &amp; Price</option>
                    <option value="hidden">Hidden</option>
                  </select>
                </div>
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    aria-label="Compact stats mode"
                    checked={compactStatsMode}
                    onChange={(event) => setCompactStatsMode(event.target.checked)}
                  />
                  <span>Compact stats mode</span>
                </label>
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    aria-label="Settings always show stats"
                    checked={alwaysShowStats}
                    onChange={(event) => setAlwaysShowStats(event.target.checked)}
                  />
                  <span>Always show stats</span>
                </label>
              </>
            ) : isBox ? (
              <>
                {showExtend && (
                  <div className="drawing-settings-dialog__kv-row">
                    <span className="drawing-settings-dialog__kv-label">Extend</span>
                    <select
                      aria-label="Settings extend"
                      className="drawing-settings-dialog__select"
                      value={extendMode}
                      onChange={(event) => setExtendMode(event.target.value as DrawingExtendMode)}
                    >
                      <option value="none">Don&apos;t extend</option>
                      <option value="left">Extend left</option>
                      <option value="right">Extend right</option>
                      <option value="both">Extend both</option>
                    </select>
                  </div>
                )}

                <div className="drawing-settings-dialog__kv-row">
                  <label className="drawing-settings-dialog__checkbox">
                    <input
                      type="checkbox"
                      aria-label="Settings border enabled"
                      checked={borderEnabled}
                      onChange={(event) => setBorderEnabled(event.target.checked)}
                    />
                    <span>Border</span>
                  </label>
                  <ColorStylePicker
                    ariaLabel="Settings border style picker"
                    color={color}
                    opacity={opacity}
                    thickness={lineWidth}
                    lineStyle={lineStyle}
                    isOpen={openPicker === "line"}
                    onToggleOpen={() => togglePicker("line")}
                    onClose={closePicker}
                    onChangeColor={setColor}
                    onChangeOpacity={setOpacity}
                    onChangeThickness={setLineWidth}
                    onChangeLineStyle={setLineStyle}
                  />
                </div>

                {showMiddleLineRow && (
                  <div className="drawing-settings-dialog__kv-row">
                    <label className="drawing-settings-dialog__checkbox">
                      <input
                        type="checkbox"
                        aria-label="Settings middle line enabled"
                        checked={showMiddleLine}
                        onChange={(event) => setShowMiddleLine(event.target.checked)}
                      />
                      <span>Middle line</span>
                    </label>
                    <ColorStylePicker
                      ariaLabel="Settings middle line style picker"
                      color={middleLineColor}
                      opacity={middleLineOpacity}
                      thickness={middleLineWidth}
                      lineStyle={middleLineStyle}
                      isOpen={openPicker === "middle"}
                      onToggleOpen={() => togglePicker("middle")}
                      onClose={closePicker}
                      onChangeColor={setMiddleLineColor}
                      onChangeOpacity={setMiddleLineOpacity}
                      onChangeThickness={setMiddleLineWidth}
                      onChangeLineStyle={setMiddleLineStyle}
                    />
                  </div>
                )}

                <div className="drawing-settings-dialog__kv-row">
                  <label className="drawing-settings-dialog__checkbox">
                    <input
                      type="checkbox"
                      aria-label="Settings background enabled"
                      checked={showBackground}
                      onChange={(event) => setShowBackground(event.target.checked)}
                    />
                    <span>Background</span>
                  </label>
                  <ColorStylePicker
                    ariaLabel="Settings background style picker"
                    color={fillColor}
                    opacity={fillOpacity}
                    showLineControls={false}
                    isOpen={openPicker === "background"}
                    onToggleOpen={() => togglePicker("background")}
                    onClose={closePicker}
                    onChangeColor={setFillColor}
                    onChangeOpacity={setFillOpacity}
                  />
                </div>
              </>
            ) : (
              <>
                <div className="drawing-settings-dialog__kv-row">
                  <span className="drawing-settings-dialog__kv-label">Line</span>
                  <div className="drawing-settings-dialog__inline-controls">
                    <ColorStylePicker
                      ariaLabel="Settings line style picker"
                      color={color}
                      opacity={opacity}
                      thickness={lineWidth}
                      lineStyle={lineStyle}
                      isOpen={openPicker === "line"}
                      onToggleOpen={() => togglePicker("line")}
                      onClose={closePicker}
                      onChangeColor={setColor}
                      onChangeOpacity={setOpacity}
                      onChangeThickness={setLineWidth}
                      onChangeLineStyle={setLineStyle}
                    />
                    {(drawing.type === "trendline" || drawing.type === "ray" || drawing.type === "path") && (
                      <>
                        <button
                          type="button"
                          className={
                            leftEnd === "arrow"
                              ? "drawing-endpoint-btn drawing-endpoint-btn--active"
                              : "drawing-endpoint-btn"
                          }
                          aria-label="Left endpoint"
                          aria-pressed={leftEnd === "arrow"}
                          title={leftEnd === "arrow" ? "Left: Arrow" : "Left: Normal"}
                          onClick={() =>
                            setLeftEnd((prev) => (prev === "arrow" ? "normal" : "arrow"))
                          }
                        >
                          {leftEnd === "arrow" ? "←" : "○―"}
                        </button>
                        <button
                          type="button"
                          className={
                            rightEnd === "arrow"
                              ? "drawing-endpoint-btn drawing-endpoint-btn--active"
                              : "drawing-endpoint-btn"
                          }
                          aria-label="Right endpoint"
                          aria-pressed={rightEnd === "arrow"}
                          title={rightEnd === "arrow" ? "Right: Arrow" : "Right: Normal"}
                          onClick={() =>
                            setRightEnd((prev) => (prev === "arrow" ? "normal" : "arrow"))
                          }
                        >
                          {rightEnd === "arrow" ? "→" : "―○"}
                        </button>
                      </>
                    )}
                  </div>
                </div>

                {showExtend && (
                  <div className="drawing-settings-dialog__kv-row">
                    <span className="drawing-settings-dialog__kv-label">Extend</span>
                    <select
                      aria-label="Settings extend"
                      className="drawing-settings-dialog__select"
                      value={extendMode}
                      onChange={(event) => setExtendMode(event.target.value as DrawingExtendMode)}
                    >
                      <option value="none">Don&apos;t extend</option>
                      <option value="left">Extend left</option>
                      <option value="right">Extend right</option>
                      <option value="both">Extend both</option>
                    </select>
                  </div>
                )}

                {drawing.type === "trendline" && (
                  <label className="drawing-settings-dialog__checkbox">
                    <input
                      type="checkbox"
                      aria-label="Settings middle point"
                      checked={showMiddlePoint}
                      onChange={(event) => setShowMiddlePoint(event.target.checked)}
                    />
                    <span>Middle point</span>
                  </label>
                )}

                {isLine && (
                  <label className="drawing-settings-dialog__checkbox">
                    <input
                      type="checkbox"
                      aria-label="Settings price labels"
                      checked={showPriceLabels}
                      onChange={(event) => setShowPriceLabels(event.target.checked)}
                    />
                    <span>Price labels</span>
                  </label>
                )}

                {drawing.type === "trendline" && (
                  <>
                    <div className="drawing-settings-dialog__section-title">INFO</div>
                    <div className="drawing-settings-dialog__kv-row">
                      <span className="drawing-settings-dialog__kv-label">Stats</span>
                      <select
                        aria-label="Settings stats"
                        className="drawing-settings-dialog__select"
                        value={statsMode}
                        onChange={(event) => setStatsMode(event.target.value as DrawingStatsMode)}
                      >
                        <option value="hidden">Hidden</option>
                        <option value="compact">Price &amp; %</option>
                        <option value="full">Full</option>
                      </select>
                    </div>
                    <div className="drawing-settings-dialog__kv-row">
                      <span className="drawing-settings-dialog__kv-label">Stats position</span>
                      <select
                        aria-label="Settings stats position"
                        className="drawing-settings-dialog__select"
                        value={statsPosition}
                        onChange={(event) =>
                          setStatsPosition(event.target.value as DrawingTextHAlign)
                        }
                      >
                        <option value="left">Left</option>
                        <option value="center">Center</option>
                        <option value="right">Right</option>
                      </select>
                    </div>
                    <label className="drawing-settings-dialog__checkbox">
                      <input
                        type="checkbox"
                        aria-label="Settings always show stats"
                        checked={alwaysShowStats}
                        onChange={(event) => setAlwaysShowStats(event.target.checked)}
                      />
                      <span>Always show stats</span>
                    </label>
                  </>
                )}
              </>
            )}
          </div>
        )}

        {activeTab === "text" && (
          <div className="drawing-settings-dialog__panel" role="tabpanel" aria-label="Text tab">
            <div className="drawing-settings-dialog__text-toolbar">
              <ColorStylePicker
                ariaLabel="Settings text color picker"
                color={textColor}
                opacity={1}
                showOpacity={false}
                showLineControls={false}
                isOpen={openPicker === "text"}
                onToggleOpen={() => togglePicker("text")}
                onClose={closePicker}
                onChangeColor={setTextColor}
              />
              <select
                aria-label="Settings font size"
                className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                value={fontSize}
                onChange={(event) => setFontSize(Number(event.target.value))}
              >
                {FONT_SIZE_OPTIONS.map((sz) => (
                  <option key={sz} value={sz}>
                    {sz}
                  </option>
                ))}
              </select>
              <button
                type="button"
                className={
                  fontBold
                    ? "drawing-endpoint-btn drawing-endpoint-btn--active"
                    : "drawing-endpoint-btn"
                }
                aria-label="Settings bold"
                aria-pressed={fontBold}
                onClick={() => setFontBold((prev) => !prev)}
              >
                <strong>B</strong>
              </button>
              <button
                type="button"
                className={
                  fontItalic
                    ? "drawing-endpoint-btn drawing-endpoint-btn--active"
                    : "drawing-endpoint-btn"
                }
                aria-label="Settings italic"
                aria-pressed={fontItalic}
                onClick={() => setFontItalic((prev) => !prev)}
              >
                <em>I</em>
              </button>
            </div>

            <textarea
              className="drawing-settings-dialog__textarea"
              aria-label="Settings label"
              rows={4}
              placeholder="Add text"
              value={label}
              onChange={(event) => setLabel(event.target.value)}
            />

            <div className="drawing-settings-dialog__kv-row">
              <span className="drawing-settings-dialog__kv-label">Text alignment</span>
              <div className="drawing-settings-dialog__inline-controls">
                <select
                  aria-label="Settings text vertical alignment"
                  className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                  value={textVAlign}
                  onChange={(event) => setTextVAlign(event.target.value as DrawingTextVAlign)}
                >
                  <option value="top">Top</option>
                  <option value="middle">{isBox ? "Inside" : "Middle"}</option>
                  <option value="bottom">Bottom</option>
                </select>
                <select
                  aria-label="Settings text horizontal alignment"
                  className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                  value={textHAlign}
                  onChange={(event) => setTextHAlign(event.target.value as DrawingTextHAlign)}
                >
                  <option value="left">Left</option>
                  <option value="center">Center</option>
                  <option value="right">Right</option>
                </select>
              </div>
            </div>
          </div>
        )}

        {activeTab === "coordinates" && (
          <div
            className="drawing-settings-dialog__panel"
            role="tabpanel"
            aria-label="Coordinates tab"
          >
            <div className="drawing-settings-dialog__anchors">
              {drawing.coordinates.anchors.map((anchor) => (
                <label key={anchor.role} className="drawing-settings-dialog__field">
                  <span>Price ({anchor.role})</span>
                  <input
                    type="number"
                    step="any"
                    aria-label={`Price ${anchor.role}`}
                    value={anchorPrices[anchor.role] ?? String(anchor.price)}
                    onChange={(event) =>
                      setAnchorPrices((prev) => ({
                        ...prev,
                        [anchor.role]: event.target.value,
                      }))
                    }
                  />
                </label>
              ))}
            </div>
          </div>
        )}

        {activeTab === "visibility" && (
          <div
            className="drawing-settings-dialog__panel"
            role="tabpanel"
            aria-label="Visibility tab"
          >
            <label className="drawing-settings-dialog__checkbox">
              <input
                type="checkbox"
                aria-label="Settings lock"
                checked={locked}
                onChange={(event) => setLocked(event.target.checked)}
              />
              <span>Lock position</span>
            </label>
            <label className="drawing-settings-dialog__checkbox">
              <input
                type="checkbox"
                aria-label="Settings hide"
                checked={hidden}
                onChange={(event) => setHidden(event.target.checked)}
              />
              <span>Hide drawing</span>
            </label>
          </div>
        )}

        <footer className="drawing-settings-dialog__actions drawing-settings-dialog__actions--split">
          <div className="drawing-settings-dialog__template-wrap">
            <button
              ref={templateBtnRef}
              type="button"
              className="terminal-button"
              aria-label="Settings template"
              aria-expanded={templateMenuOpen}
              disabled={mutating}
              onClick={() => {
                setTemplateMenuOpen((prev) => !prev);
                setOpenPicker(null);
              }}
            >
              Template ▾
            </button>
            <AnchoredPortalPopover
              open={templateMenuOpen}
              anchorEl={templateBtnRef.current}
              onClose={() => setTemplateMenuOpen(false)}
              placement="top-start"
              className="drawing-popover drawing-popover--wide"
              role="dialog"
              ariaLabel="Drawing templates"
            >
              <DrawingTemplateMenu
                drawingType={drawing.type}
                templates={templates}
                mutating={mutating}
                onSaveTemplate={(name) => {
                  onSaveTemplatePayload?.(
                    name,
                    buildCurrentStylePayload(),
                    extractTemplateMetadata(buildCurrentMetadataPayload(false)),
                  );
                }}
                onApplyTemplate={(tpl) => {
                  applyFormFromStyleAndMeta(tpl.style ?? {}, tpl.metadata ?? {}, drawing.type);
                }}
                onApplyDefaultTemplate={() => {
                  applyFormFromStyleAndMeta({}, {}, drawing.type);
                }}
                onSetDefaultTemplate={onSetDefaultTemplate}
                onDeleteTemplate={onDeleteTemplate}
                onClose={() => setTemplateMenuOpen(false)}
              />
            </AnchoredPortalPopover>
          </div>
          <div className="drawing-settings-dialog__action-btns">
            <button type="button" className="terminal-button" onClick={onClose}>
              Cancel
            </button>
            <button
              type="submit"
              className="terminal-button drawing-settings-dialog__ok-btn"
              disabled={mutating}
            >
              Ok
            </button>
          </div>
        </footer>
      </form>
    </div>
  );

  return typeof document !== "undefined" ? createPortal(dialogNode, document.body) : dialogNode;
}
