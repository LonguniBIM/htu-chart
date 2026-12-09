import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type { MtfTablePosition } from "../api/types";
import { AnchoredPortalPopover } from "../components/AnchoredPortalPopover";
import { TRADINGVIEW_COLOR_GRID } from "../drawings/types";
import { useDraggableDialog } from "../drawings/useDraggableDialog";
import {
  CHART_DATE_FORMAT_OPTIONS,
  CHART_PRECISION_OPTIONS,
  CHART_TIMEZONE_OPTIONS,
  DEFAULT_CHART_SETTINGS,
  DEFAULT_DRAWING_SHORTCUTS,
  applyChartSettingsPatch,
  cloneChartSettings,
  diffChartSettingsPatch,
  formatKeyboardEventToShortcut,
  isReservedShortcutEvent,
  useChartSettingsStore,
  type ChartBackgroundType,
  type ChartCrosshairStyle,
  type ChartDateFormat,
  type ChartPrecision,
  type ChartScaleMode,
  type ChartScalesPlacement,
  type ChartSettings,
  type ChartSettingsTemplate,
  type ChartShortcutsSettings,
  type ChartTimeHoursFormat,
  type ChartTimezone,
  type ChartTitleMode,
  type DrawingShortcutToolId,
} from "./chartSettingsStore";

export interface ChartSettingsDialogProps {
  settings: ChartSettings;
  templates: readonly ChartSettingsTemplate[];
  trendMagicTablePosition?: MtfTablePosition | null | undefined;
  onSaveTrendMagicTablePosition?: ((position: MtfTablePosition | null) => void) | undefined;
  onSave: (
    next: ChartSettings,
    options?: { touchedShortcuts?: readonly DrawingShortcutToolId[] },
  ) => void;
  onSaveTemplate: (name: string, settings: ChartSettings) => void;
  onDeleteTemplate: (templateId: string) => void;
  onClose: () => void;
}

type ChartSettingsTabId = "symbol" | "status_line" | "scales" | "canvas" | "shortcuts";

const FONT_SIZE_OPTIONS: readonly number[] = [10, 11, 12, 13, 14, 16];

const SHORTCUT_TOOL_ROWS: readonly {
  id: DrawingShortcutToolId;
  label: string;
  shortLabel: string;
}[] = [
  { id: "cursor", label: "Cursor", shortLabel: "Cur" },
  { id: "trendline", label: "Trendline", shortLabel: "TL" },
  { id: "ray", label: "Ray", shortLabel: "Ray" },
  { id: "hline", label: "Horizontal line", shortLabel: "HL" },
  { id: "vline", label: "Vertical line", shortLabel: "VL" },
  { id: "rectangle", label: "Rectangle", shortLabel: "Rect" },
  { id: "path", label: "Path", shortLabel: "Path" },
  { id: "long_position", label: "Long position", shortLabel: "Long" },
  { id: "short_position", label: "Short position", shortLabel: "Short" },
  { id: "measure", label: "Measure", shortLabel: "Meas" },
];

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

interface ChartColorButtonProps {
  id: string;
  ariaLabel: string;
  color: string;
  disabled?: boolean | undefined;
  activePopoverId: string | null;
  onTogglePopover: (id: string) => void;
  onClose: () => void;
  onChange: (nextColor: string) => void;
}

function ChartColorButton({
  id,
  ariaLabel,
  color,
  disabled = false,
  activePopoverId,
  onTogglePopover,
  onClose,
  onChange,
}: ChartColorButtonProps) {
  const triggerRef = useRef<HTMLButtonElement | null>(null);
  const isOpen = activePopoverId === id;
  return (
    <div className="drawing-color-picker">
      <button
        ref={triggerRef}
        type="button"
        className="chart-settings-color-btn"
        aria-label={ariaLabel}
        aria-expanded={isOpen}
        disabled={disabled}
        onClick={() => onTogglePopover(id)}
      >
        <span className="chart-settings-color-btn__swatch" style={{ backgroundColor: color }} />
      </button>
      <AnchoredPortalPopover
        open={isOpen}
        anchorEl={triggerRef.current}
        onClose={onClose}
        placement="bottom-end"
        className="drawing-color-popover chart-settings-color-popover"
        role="dialog"
        ariaLabel={ariaLabel}
      >
        <div className="drawing-color-grid">
          {TRADINGVIEW_COLOR_GRID.flat().map((swatch) => (
            <button
              key={swatch}
              type="button"
              className={
                swatch.toLowerCase() === color.toLowerCase()
                  ? "drawing-color-grid__cell drawing-color-grid__cell--active"
                  : "drawing-color-grid__cell"
              }
              style={{ backgroundColor: swatch }}
              aria-label={`${ariaLabel} ${swatch}`}
              onClick={() => {
                onChange(swatch);
                onClose();
              }}
            />
          ))}
        </div>
        <label className="drawing-popover__custom-row">
          <span>Custom</span>
          <input
            type="color"
            aria-label={`${ariaLabel} custom`}
            value={color.startsWith("#") && color.length === 7 ? color : "#26a69a"}
            onChange={(e) => onChange(e.target.value)}
          />
        </label>
      </AnchoredPortalPopover>
    </div>
  );
}

export function ChartSettingsDialog({
  settings,
  templates,
  trendMagicTablePosition,
  onSaveTrendMagicTablePosition,
  onSave,
  onSaveTemplate,
  onDeleteTemplate,
  onClose,
}: ChartSettingsDialogProps) {
  const storeTablePosition = useChartSettingsStore((s) => s.trendMagicTablePosition);
  const externalTablePosition =
    trendMagicTablePosition !== undefined ? trendMagicTablePosition : storeTablePosition;
  const [activeTab, setActiveTab] = useState<ChartSettingsTabId>("symbol");
  const [draft, setDraft] = useState<ChartSettings>(() => cloneChartSettings(settings));
  const [draftTablePosition, setDraftTablePosition] = useState<MtfTablePosition | null>(
    externalTablePosition,
  );
  const [activeColorPopover, setActiveColorPopover] = useState<string | null>(null);
  const [templateMenuOpen, setTemplateMenuOpen] = useState(false);
  const [savingTemplate, setSavingTemplate] = useState(false);
  const [templateName, setTemplateName] = useState("");
  const [recordingTool, setRecordingTool] = useState<DrawingShortcutToolId | null>(null);
  const [reassignmentNote, setReassignmentNote] = useState<string | null>(null);
  const baseSettingsRef = useRef<ChartSettings>(cloneChartSettings(settings));
  const touchedShortcutsRef = useRef<Set<DrawingShortcutToolId>>(new Set());
  const tablePositionTouchedRef = useRef(false);
  const mountedRef = useRef(false);
  const templateBtnRef = useRef<HTMLButtonElement | null>(null);
  const closeColorPopover = () => setActiveColorPopover(null);
  const { position, dragging, handleHeaderPointerDown } = useDraggableDialog(520, 480);

  useEffect(() => {
    if (!tablePositionTouchedRef.current) {
      setDraftTablePosition(externalTablePosition);
    }
  }, [externalTablePosition]);

  useEffect(() => {
    if (!mountedRef.current) {
      mountedRef.current = true;
      baseSettingsRef.current = cloneChartSettings(settings);
      return;
    }
    const prevBase = baseSettingsRef.current;
    const nextBase = cloneChartSettings(settings);
    baseSettingsRef.current = nextBase;
    setDraft((prevDraft) => {
      const localPatch = diffChartSettingsPatch(prevBase, prevDraft);
      delete localPatch.shortcuts;
      if (touchedShortcutsRef.current.size > 0) {
        const touchedMap: Partial<ChartShortcutsSettings> = {};
        for (const toolId of touchedShortcutsRef.current) {
          touchedMap[toolId] = prevDraft.shortcuts[toolId];
        }
        localPatch.shortcuts = touchedMap;
      }
      return applyChartSettingsPatch(nextBase, localPatch);
    });
  }, [settings]);

  const assignShortcut = (toolId: DrawingShortcutToolId, combo: string) => {
    touchedShortcutsRef.current.add(toolId);
    let reassignedFromLabel: string | null = null;
    if (combo !== "") {
      for (const row of SHORTCUT_TOOL_ROWS) {
        if (row.id !== toolId && draft.shortcuts[row.id] === combo) {
          reassignedFromLabel = row.label;
          break;
        }
      }
    }
    setDraft((prev) => {
      const nextShortcuts = { ...prev.shortcuts };
      if (combo !== "") {
        for (const row of SHORTCUT_TOOL_ROWS) {
          if (row.id !== toolId && nextShortcuts[row.id] === combo) {
            nextShortcuts[row.id] = "";
          }
        }
      }
      nextShortcuts[toolId] = combo;
      return { ...prev, shortcuts: nextShortcuts };
    });
    setReassignmentNote(reassignedFromLabel !== null ? `Reassigned from ${reassignedFromLabel}` : null);
  };

  useEffect(() => {
    if (recordingTool === null) {
      return;
    }
    const handleRecordingKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        event.stopPropagation();
        if (typeof event.stopImmediatePropagation === "function") {
          event.stopImmediatePropagation();
        }
        setRecordingTool(null);
        return;
      }
      if (isReservedShortcutEvent(event)) {
        event.preventDefault();
        event.stopPropagation();
        if (typeof event.stopImmediatePropagation === "function") {
          event.stopImmediatePropagation();
        }
        setReassignmentNote("Shortcut is reserved by the app");
        return;
      }
      const combo = formatKeyboardEventToShortcut(event);
      if (combo === null) {
        return;
      }
      event.preventDefault();
      event.stopPropagation();
      if (typeof event.stopImmediatePropagation === "function") {
        event.stopImmediatePropagation();
      }
      assignShortcut(recordingTool, combo);
      setRecordingTool(null);
    };
    const handleOutsidePointer = (event: Event) => {
      const target = event.target;
      if (target instanceof Element && target.closest("[data-shortcut-recorder]") !== null) {
        return;
      }
      setRecordingTool(null);
    };
    window.addEventListener("keydown", handleRecordingKeyDown, true);
    window.addEventListener("pointerdown", handleOutsidePointer, true);
    window.addEventListener("mousedown", handleOutsidePointer, true);
    return () => {
      window.removeEventListener("keydown", handleRecordingKeyDown, true);
      window.removeEventListener("pointerdown", handleOutsidePointer, true);
      window.removeEventListener("mousedown", handleOutsidePointer, true);
    };
  });

  useEffect(() => {
    if (reassignmentNote === null) {
      return;
    }
    const handleClearNotice = (event: Event) => {
      const target = event.target;
      if (target instanceof Element && target.closest("[data-shortcut-recorder]") !== null) {
        return;
      }
      setReassignmentNote(null);
    };
    window.addEventListener("pointerdown", handleClearNotice, true);
    return () => {
      window.removeEventListener("pointerdown", handleClearNotice, true);
    };
  }, [reassignmentNote]);

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        if (recordingTool !== null) {
          return;
        }
        if (activeColorPopover !== null) {
          setActiveColorPopover(null);
          return;
        }
        if (templateMenuOpen) {
          setTemplateMenuOpen(false);
          return;
        }
        onClose();
      }
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => {
      window.removeEventListener("keydown", handleKeyDown);
    };
  }, [activeColorPopover, onClose, recordingTool, templateMenuOpen]);

  const togglePopover = (id: string) => {
    setActiveColorPopover((prev) => (prev === id ? null : id));
    setTemplateMenuOpen(false);
  };

  const clampMargin = (raw: string, min: number, max: number, fallback: number): number => {
    const parsed = Number(raw);
    if (!Number.isFinite(parsed)) {
      return fallback;
    }
    return Math.max(min, Math.min(max, Math.round(parsed)));
  };

  const dialogNode = (
    <div
      className="chart-settings-dialog"
      role="dialog"
      aria-label="Chart settings"
      data-shortcut-recording={recordingTool !== null ? "true" : undefined}
      style={{ left: `${position.x}px`, top: `${position.y}px` }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
    >
      <div
        className={
          dragging
            ? "chart-settings-dialog__header chart-settings-dialog__header--dragging"
            : "chart-settings-dialog__header"
        }
        onPointerDown={handleHeaderPointerDown}
      >
        <strong>Settings</strong>
        <button
          type="button"
          className="drawing-settings-dialog__close"
          aria-label="Close chart settings"
          onClick={onClose}
        >
          ✕
        </button>
      </div>

      <div className="chart-settings-dialog__body">
        <nav className="chart-settings-dialog__sidebar" role="tablist" aria-label="Chart settings sections">
          {(
            [
              { id: "symbol", label: "Symbol" },
              { id: "status_line", label: "Status line" },
              { id: "scales", label: "Scales and lines" },
              { id: "canvas", label: "Canvas" },
              { id: "shortcuts", label: "Shortcut key" },
            ] as const
          ).map((tab) => (
            <button
              key={tab.id}
              type="button"
              role="tab"
              aria-selected={activeTab === tab.id}
              className={
                activeTab === tab.id
                  ? "chart-settings-dialog__nav-btn chart-settings-dialog__nav-btn--active"
                  : "chart-settings-dialog__nav-btn"
              }
              onClick={() => {
                setActiveTab(tab.id);
                setActiveColorPopover(null);
                setRecordingTool(null);
                setReassignmentNote(null);
              }}
            >
              {tab.label}
            </button>
          ))}
        </nav>

        <div className="chart-settings-dialog__content" role="tabpanel">
          {activeTab === "symbol" && (
            <div className="chart-settings-dialog__section-group">
              <div className="drawing-settings-dialog__section-title">CANDLES</div>
              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.symbol.colorBarsOnPrevClose}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      symbol: { ...prev.symbol, colorBarsOnPrevClose: e.target.checked },
                    }))
                  }
                />
                <span>Color bars based on previous close</span>
              </label>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.symbol.bodyVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, bodyVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Body</span>
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <ChartColorButton
                    id="body-up"
                    ariaLabel="Body up color"
                    color={draft.symbol.bodyUpColor}
                    disabled={!draft.symbol.bodyVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({ ...prev, symbol: { ...prev.symbol, bodyUpColor: color } }))
                    }
                  />
                  <ChartColorButton
                    id="body-down"
                    ariaLabel="Body down color"
                    color={draft.symbol.bodyDownColor}
                    disabled={!draft.symbol.bodyVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, bodyDownColor: color },
                      }))
                    }
                  />
                </div>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.symbol.borderVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, borderVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Borders</span>
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <ChartColorButton
                    id="border-up"
                    ariaLabel="Borders up color"
                    color={draft.symbol.borderUpColor}
                    disabled={!draft.symbol.borderVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, borderUpColor: color },
                      }))
                    }
                  />
                  <ChartColorButton
                    id="border-down"
                    ariaLabel="Borders down color"
                    color={draft.symbol.borderDownColor}
                    disabled={!draft.symbol.borderVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, borderDownColor: color },
                      }))
                    }
                  />
                </div>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.symbol.wickVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, wickVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Wick</span>
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <ChartColorButton
                    id="wick-up"
                    ariaLabel="Wick up color"
                    color={draft.symbol.wickUpColor}
                    disabled={!draft.symbol.wickVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({ ...prev, symbol: { ...prev.symbol, wickUpColor: color } }))
                    }
                  />
                  <ChartColorButton
                    id="wick-down"
                    ariaLabel="Wick down color"
                    color={draft.symbol.wickDownColor}
                    disabled={!draft.symbol.wickVisible}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        symbol: { ...prev.symbol, wickDownColor: color },
                      }))
                    }
                  />
                </div>
              </div>

              <div className="drawing-settings-dialog__section-title">DATA MODIFICATION</div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-precision-select">
                  Precision
                </label>
                <select
                  id="chart-precision-select"
                  className="drawing-settings-dialog__select"
                  value={draft.symbol.precision}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      symbol: { ...prev.symbol, precision: e.target.value as ChartPrecision },
                    }))
                  }
                >
                  {CHART_PRECISION_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-timezone-select">
                  Timezone
                </label>
                <select
                  id="chart-timezone-select"
                  className="drawing-settings-dialog__select"
                  value={draft.symbol.timezone}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      symbol: { ...prev.symbol, timezone: e.target.value as ChartTimezone },
                    }))
                  }
                >
                  {CHART_TIMEZONE_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
              </div>
            </div>
          )}

          {activeTab === "status_line" && (
            <div className="chart-settings-dialog__section-group">
              <div className="drawing-settings-dialog__section-title">INSTRUMENT</div>
              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.statusLine.showTitle}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        statusLine: { ...prev.statusLine, showTitle: e.target.checked },
                      }))
                    }
                  />
                  <span>Title</span>
                </label>
                <select
                  aria-label="Title display mode"
                  className="drawing-settings-dialog__select"
                  disabled={!draft.statusLine.showTitle}
                  value={draft.statusLine.titleMode}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: {
                        ...prev.statusLine,
                        titleMode: e.target.value as ChartTitleMode,
                      },
                    }))
                  }
                >
                  <option value="symbol">Symbol</option>
                  <option value="symbol_contract">Symbol and contract</option>
                </select>
              </div>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.statusLine.showOhlc}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: { ...prev.statusLine, showOhlc: e.target.checked },
                    }))
                  }
                />
                <span>Chart values</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.statusLine.showBarChange}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: { ...prev.statusLine, showBarChange: e.target.checked },
                    }))
                  }
                />
                <span>Bar change values</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.statusLine.showVolume}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: { ...prev.statusLine, showVolume: e.target.checked },
                    }))
                  }
                />
                <span>Volume</span>
              </label>

              <div className="drawing-settings-dialog__section-title">INDICATORS</div>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.statusLine.showIndicatorTitles}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: { ...prev.statusLine, showIndicatorTitles: e.target.checked },
                    }))
                  }
                />
                <span>Titles</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.statusLine.showIndicatorValues}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      statusLine: { ...prev.statusLine, showIndicatorValues: e.target.checked },
                    }))
                  }
                />
                <span>Values</span>
              </label>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.statusLine.showBackground}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        statusLine: { ...prev.statusLine, showBackground: e.target.checked },
                      }))
                    }
                  />
                  <span>Background</span>
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <input
                    type="range"
                    aria-label="Status line background opacity"
                    min={0}
                    max={100}
                    disabled={!draft.statusLine.showBackground}
                    value={draft.statusLine.backgroundOpacity}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        statusLine: {
                          ...prev.statusLine,
                          backgroundOpacity: Number(e.target.value),
                        },
                      }))
                    }
                  />
                  <span className="chart-settings-dialog__unit">{draft.statusLine.backgroundOpacity}%</span>
                </div>
              </div>

              <div className="drawing-settings-dialog__section-title">TREND MAGIC MTF TABLE</div>

              <div className="chart-settings-dialog__row">
                <label
                  className="drawing-settings-dialog__kv-label"
                  htmlFor="chart-tm-table-position-select"
                >
                  Trend Magic Table Position
                </label>
                <select
                  id="chart-tm-table-position-select"
                  aria-label="Trend Magic Table Position"
                  className="drawing-settings-dialog__select"
                  value={draftTablePosition ?? "default"}
                  onChange={(e) => {
                    const val = e.target.value;
                    tablePositionTouchedRef.current = true;
                    setDraftTablePosition(
                      val === "top_right" || val === "bottom_right" ? val : null,
                    );
                  }}
                >
                  <option value="default">Follow Indicator Default</option>
                  <option value="top_right">Top Right</option>
                  <option value="bottom_right">Bottom Right</option>
                </select>
              </div>
            </div>
          )}

          {activeTab === "scales" && (
            <div className="chart-settings-dialog__section-group">
              <div className="drawing-settings-dialog__section-title">PRICE SCALE</div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-scale-mode-select">
                  Scale mode
                </label>
                <select
                  id="chart-scale-mode-select"
                  className="drawing-settings-dialog__select"
                  value={draft.scales.scaleMode}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, scaleMode: e.target.value as ChartScaleMode },
                    }))
                  }
                >
                  <option value="normal">Normal</option>
                  <option value="logarithmic">Logarithmic</option>
                  <option value="percentage">Percentage</option>
                  <option value="indexed_to_100">Indexed to 100</option>
                </select>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-scale-placement-select">
                  Scales placement
                </label>
                <select
                  id="chart-scale-placement-select"
                  className="drawing-settings-dialog__select"
                  value={draft.scales.scalesPlacement}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: {
                        ...prev.scales,
                        scalesPlacement: e.target.value as ChartScalesPlacement,
                      },
                    }))
                  }
                >
                  <option value="right">Right</option>
                  <option value="left">Left</option>
                  <option value="both">Both</option>
                </select>
              </div>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.invertScale}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, invertScale: e.target.checked },
                    }))
                  }
                />
                <span>Invert scale</span>
              </label>

              <div className="drawing-settings-dialog__section-title">PRICE LABELS &amp; LINES</div>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.lastPriceLineVisible}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, lastPriceLineVisible: e.target.checked },
                    }))
                  }
                />
                <span>Last price line</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.lastPriceLabelVisible}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, lastPriceLabelVisible: e.target.checked },
                    }))
                  }
                />
                <span>Last price label</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.showCountdown}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, showCountdown: e.target.checked },
                    }))
                  }
                />
                <span>Countdown to bar close</span>
              </label>

              <div className="drawing-settings-dialog__section-title">TIME SCALE</div>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.showTime}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, showTime: e.target.checked },
                    }))
                  }
                />
                <span>Show time</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.showSeconds}
                  disabled={!draft.scales.showTime}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, showSeconds: e.target.checked },
                    }))
                  }
                />
                <span>Show seconds</span>
              </label>

              <label className="drawing-settings-dialog__checkbox">
                <input
                  type="checkbox"
                  checked={draft.scales.dayOfWeekOnLabels}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, dayOfWeekOnLabels: e.target.checked },
                    }))
                  }
                />
                <span>Day of week on labels</span>
              </label>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-date-format-select">
                  Date format
                </label>
                <select
                  id="chart-date-format-select"
                  className="drawing-settings-dialog__select"
                  value={draft.scales.dateFormat}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: { ...prev.scales, dateFormat: e.target.value as ChartDateFormat },
                    }))
                  }
                >
                  {CHART_DATE_FORMAT_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-hours-format-select">
                  Time hours format
                </label>
                <select
                  id="chart-hours-format-select"
                  className="drawing-settings-dialog__select"
                  value={draft.scales.timeHoursFormat}
                  onChange={(e) =>
                    setDraft((prev) => ({
                      ...prev,
                      scales: {
                        ...prev.scales,
                        timeHoursFormat: e.target.value as ChartTimeHoursFormat,
                      },
                    }))
                  }
                >
                  <option value="24h">24-hours</option>
                  <option value="12h">12-hours</option>
                </select>
              </div>
            </div>
          )}

          {activeTab === "canvas" && (
            <div className="chart-settings-dialog__section-group">
              <div className="drawing-settings-dialog__section-title">CHART BASIC STYLES</div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-bg-type-select">
                  Background
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <select
                    id="chart-bg-type-select"
                    className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                    value={draft.canvas.backgroundType}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: {
                          ...prev.canvas,
                          backgroundType: e.target.value as ChartBackgroundType,
                        },
                      }))
                    }
                  >
                    <option value="solid">Solid</option>
                    <option value="gradient">Gradient</option>
                  </select>
                  <ChartColorButton
                    id="canvas-bg-1"
                    ariaLabel="Background color 1"
                    color={draft.canvas.backgroundColor1}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, backgroundColor1: color },
                      }))
                    }
                  />
                  {draft.canvas.backgroundType === "gradient" && (
                    <ChartColorButton
                      id="canvas-bg-2"
                      ariaLabel="Background color 2"
                      color={draft.canvas.backgroundColor2}
                      activePopoverId={activeColorPopover}
                      onTogglePopover={togglePopover}
                      onClose={closeColorPopover}
                      onChange={(color) =>
                        setDraft((prev) => ({
                          ...prev,
                          canvas: { ...prev.canvas, backgroundColor2: color },
                        }))
                      }
                    />
                  )}
                </div>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.canvas.vertGridVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, vertGridVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Vertical grid lines</span>
                </label>
                <ChartColorButton
                  id="vert-grid-color"
                  ariaLabel="Vertical grid color"
                  color={draft.canvas.vertGridColor}
                  disabled={!draft.canvas.vertGridVisible}
                  activePopoverId={activeColorPopover}
                  onTogglePopover={togglePopover}
                  onClose={closeColorPopover}
                  onChange={(color) =>
                    setDraft((prev) => ({ ...prev, canvas: { ...prev.canvas, vertGridColor: color } }))
                  }
                />
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.canvas.horzGridVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, horzGridVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Horizontal grid lines</span>
                </label>
                <ChartColorButton
                  id="horz-grid-color"
                  ariaLabel="Horizontal grid color"
                  color={draft.canvas.horzGridColor}
                  disabled={!draft.canvas.horzGridVisible}
                  activePopoverId={activeColorPopover}
                  onTogglePopover={togglePopover}
                  onClose={closeColorPopover}
                  onChange={(color) =>
                    setDraft((prev) => ({ ...prev, canvas: { ...prev.canvas, horzGridColor: color } }))
                  }
                />
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-crosshair-style-select">
                  Crosshair
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <ChartColorButton
                    id="crosshair-color"
                    ariaLabel="Crosshair color"
                    color={draft.canvas.crosshairColor}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, crosshairColor: color },
                      }))
                    }
                  />
                  <select
                    id="chart-crosshair-style-select"
                    className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                    value={draft.canvas.crosshairStyle}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: {
                          ...prev.canvas,
                          crosshairStyle: e.target.value as ChartCrosshairStyle,
                        },
                      }))
                    }
                  >
                    <option value="solid">Solid</option>
                    <option value="dashed">Dashed</option>
                    <option value="dotted">Dotted</option>
                  </select>
                </div>
              </div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__checkbox">
                  <input
                    type="checkbox"
                    checked={draft.canvas.watermarkVisible}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, watermarkVisible: e.target.checked },
                      }))
                    }
                  />
                  <span>Watermark</span>
                </label>
                <ChartColorButton
                  id="watermark-color"
                  ariaLabel="Watermark color"
                  color={draft.canvas.watermarkColor}
                  disabled={!draft.canvas.watermarkVisible}
                  activePopoverId={activeColorPopover}
                  onTogglePopover={togglePopover}
                  onClose={closeColorPopover}
                  onChange={(color) =>
                    setDraft((prev) => ({
                      ...prev,
                      canvas: { ...prev.canvas, watermarkColor: color },
                    }))
                  }
                />
              </div>

              <div className="drawing-settings-dialog__section-title">SCALES</div>

              <div className="chart-settings-dialog__row">
                <label className="drawing-settings-dialog__kv-label" htmlFor="chart-scales-font-size">
                  Text
                </label>
                <div className="drawing-settings-dialog__inline-controls">
                  <ChartColorButton
                    id="scales-text-color"
                    ariaLabel="Scales text color"
                    color={draft.canvas.scalesTextColor}
                    activePopoverId={activeColorPopover}
                    onTogglePopover={togglePopover}
                    onClose={closeColorPopover}
                    onChange={(color) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, scalesTextColor: color },
                      }))
                    }
                  />
                  <select
                    id="chart-scales-font-size"
                    className="drawing-settings-dialog__select drawing-settings-dialog__select--compact"
                    value={draft.canvas.scalesFontSize}
                    onChange={(e) =>
                      setDraft((prev) => ({
                        ...prev,
                        canvas: { ...prev.canvas, scalesFontSize: Number(e.target.value) },
                      }))
                    }
                  >
                    {FONT_SIZE_OPTIONS.map((sz) => (
                      <option key={sz} value={sz}>
                        {sz}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              <div className="chart-settings-dialog__row">
                <span className="drawing-settings-dialog__kv-label">Lines</span>
                <ChartColorButton
                  id="scales-line-color"
                  ariaLabel="Scales line color"
                  color={draft.canvas.scalesLineColor}
                  activePopoverId={activeColorPopover}
                  onTogglePopover={togglePopover}
                  onClose={closeColorPopover}
                  onChange={(color) =>
                    setDraft((prev) => ({
                      ...prev,
                      canvas: { ...prev.canvas, scalesLineColor: color },
                    }))
                  }
                />
              </div>

              <div className="drawing-settings-dialog__section-title">MARGINS</div>

              <div className="chart-settings-dialog__margins">
                <label className="chart-settings-dialog__margin-field">
                  <span>Top</span>
                  <div className="chart-settings-dialog__margin-input-wrap">
                    <input
                      type="number"
                      aria-label="Top margin percent"
                      min={0}
                      max={40}
                      value={draft.canvas.marginTop}
                      onChange={(e) =>
                        setDraft((prev) => ({
                          ...prev,
                          canvas: {
                            ...prev.canvas,
                            marginTop: clampMargin(e.target.value, 0, 40, prev.canvas.marginTop),
                          },
                        }))
                      }
                    />
                    <span className="chart-settings-dialog__unit">%</span>
                  </div>
                </label>

                <label className="chart-settings-dialog__margin-field">
                  <span>Bottom</span>
                  <div className="chart-settings-dialog__margin-input-wrap">
                    <input
                      type="number"
                      aria-label="Bottom margin percent"
                      min={0}
                      max={40}
                      value={draft.canvas.marginBottom}
                      onChange={(e) =>
                        setDraft((prev) => ({
                          ...prev,
                          canvas: {
                            ...prev.canvas,
                            marginBottom: clampMargin(
                              e.target.value,
                              0,
                              40,
                              prev.canvas.marginBottom,
                            ),
                          },
                        }))
                      }
                    />
                    <span className="chart-settings-dialog__unit">%</span>
                  </div>
                </label>

                <label className="chart-settings-dialog__margin-field">
                  <span>Right</span>
                  <div className="chart-settings-dialog__margin-input-wrap">
                    <input
                      type="number"
                      aria-label="Right margin bars"
                      min={0}
                      max={50}
                      value={draft.canvas.marginRightBars}
                      onChange={(e) =>
                        setDraft((prev) => ({
                          ...prev,
                          canvas: {
                            ...prev.canvas,
                            marginRightBars: clampMargin(
                              e.target.value,
                              0,
                              50,
                              prev.canvas.marginRightBars,
                            ),
                          },
                        }))
                      }
                    />
                    <span className="chart-settings-dialog__unit">bars</span>
                  </div>
                </label>
              </div>
            </div>
          )}

          {activeTab === "shortcuts" && (
            <div className="chart-settings-dialog__section-group">
              <div className="chart-settings-shortcuts__header">
                <div className="drawing-settings-dialog__section-title">DRAWING TOOLS</div>
                <button
                  type="button"
                  className="terminal-button chart-settings-shortcuts__reset-btn"
                  onClick={() => {
                    for (const row of SHORTCUT_TOOL_ROWS) {
                      touchedShortcutsRef.current.add(row.id);
                    }
                    setDraft((prev) => ({
                      ...prev,
                      shortcuts: { ...DEFAULT_DRAWING_SHORTCUTS },
                    }));
                    setRecordingTool(null);
                    setReassignmentNote(null);
                  }}
                >
                  Reset shortcuts
                </button>
              </div>

              {reassignmentNote !== null && (
                <div className="chart-settings-shortcuts__notice" role="status">
                  {reassignmentNote}
                </div>
              )}

              <div className="chart-settings-shortcuts__list">
                {SHORTCUT_TOOL_ROWS.map((row) => {
                  const bound = draft.shortcuts[row.id];
                  const isRecording = recordingTool === row.id;
                  return (
                    <div key={row.id} className="chart-settings-shortcuts__row">
                      <div className="chart-settings-shortcuts__tool">
                        <span className="chart-settings-shortcuts__badge">{row.shortLabel}</span>
                        <span className="chart-settings-shortcuts__label">{row.label}</span>
                      </div>
                      <div className="chart-settings-shortcuts__controls">
                        <button
                          type="button"
                          data-shortcut-recorder={row.id}
                          aria-label={`Shortcut for ${row.label}`}
                          aria-pressed={isRecording}
                          className={
                            isRecording
                              ? "chart-settings-shortcuts__key-btn chart-settings-shortcuts__key-btn--recording"
                              : bound === ""
                                ? "chart-settings-shortcuts__key-btn chart-settings-shortcuts__key-btn--unassigned"
                                : "chart-settings-shortcuts__key-btn"
                          }
                          onClick={() => {
                            setReassignmentNote(null);
                            setRecordingTool((prev) => (prev === row.id ? null : row.id));
                          }}
                        >
                          {isRecording ? "Press keys..." : bound || "Unassigned"}
                        </button>
                        {row.id === "measure" && bound !== "Shift+Click" && (
                          <button
                            type="button"
                            className="chart-settings-shortcuts__quick-btn"
                            title="Assign Shift+Click to Measure"
                            onClick={() => {
                              setRecordingTool(null);
                              assignShortcut("measure", "Shift+Click");
                            }}
                          >
                            Shift+Click
                          </button>
                        )}
                        <button
                          type="button"
                          className="chart-settings-shortcuts__clear-btn"
                          aria-label={`Clear ${row.label} shortcut`}
                          title={`Clear ${row.label} shortcut`}
                          disabled={bound === ""}
                          onClick={() => {
                            setRecordingTool(null);
                            assignShortcut(row.id, "");
                          }}
                        >
                          ×
                        </button>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          )}
        </div>
      </div>

      <div className="drawing-settings-dialog__actions drawing-settings-dialog__actions--split chart-settings-dialog__footer">
        <div className="drawing-settings-dialog__template-wrap">
          <button
            ref={templateBtnRef}
            type="button"
            className="terminal-button"
            aria-expanded={templateMenuOpen}
            onClick={() => {
              setTemplateMenuOpen((prev) => !prev);
              setActiveColorPopover(null);
            }}
          >
            Template ▾
          </button>
          <AnchoredPortalPopover
            open={templateMenuOpen}
            anchorEl={templateBtnRef.current}
            onClose={() => setTemplateMenuOpen(false)}
            placement="top-start"
            className="drawing-popover chart-settings-template-popover"
            role="dialog"
            ariaLabel="Chart templates"
          >
            <div className="drawing-template-menu">
              <button
                type="button"
                className="drawing-popover__option"
                onClick={() => {
                  for (const row of SHORTCUT_TOOL_ROWS) {
                    touchedShortcutsRef.current.add(row.id);
                  }
                  tablePositionTouchedRef.current = true;
                  setDraftTablePosition(null);
                  setDraft(cloneChartSettings(DEFAULT_CHART_SETTINGS));
                  setRecordingTool(null);
                  setReassignmentNote(null);
                  setTemplateMenuOpen(false);
                }}
              >
                Apply Defaults
              </button>
              {!savingTemplate ? (
                <button
                  type="button"
                  className="drawing-popover__option"
                  onClick={() => setSavingTemplate(true)}
                >
                  Save Template As...
                </button>
              ) : (
                <div className="drawing-template-menu__save-row">
                  <input
                    type="text"
                    className="drawing-popover__input"
                    placeholder="Template name"
                    aria-label="Chart template name"
                    value={templateName}
                    onChange={(e) => setTemplateName(e.target.value)}
                  />
                  <button
                    type="button"
                    className="drawing-popover__apply"
                    onClick={() => {
                      const trimmed = templateName.trim();
                      if (!trimmed) {
                        return;
                      }
                      onSaveTemplate(trimmed, cloneChartSettings(draft));
                      setTemplateName("");
                      setSavingTemplate(false);
                      setTemplateMenuOpen(false);
                    }}
                  >
                    Save
                  </button>
                </div>
              )}
              {templates.length > 0 && <div className="drawing-context-menu__divider" />}
              <div className="drawing-template-menu__list">
                {templates.map((tpl) => (
                  <div key={tpl.id} className="drawing-template-row">
                    <button
                      type="button"
                      className="drawing-template-row__apply"
                      onClick={() => {
                        for (const row of SHORTCUT_TOOL_ROWS) {
                          touchedShortcutsRef.current.add(row.id);
                        }
                        setDraft(cloneChartSettings(tpl.settings));
                        setRecordingTool(null);
                        setReassignmentNote(null);
                        setTemplateMenuOpen(false);
                      }}
                    >
                      {tpl.name}
                    </button>
                    <button
                      type="button"
                      className="drawing-template-row__delete"
                      aria-label={`Delete chart template ${tpl.name}`}
                      onClick={() => onDeleteTemplate(tpl.id)}
                    >
                      ×
                    </button>
                  </div>
                ))}
              </div>
            </div>
          </AnchoredPortalPopover>
        </div>

        <div className="drawing-settings-dialog__action-btns">
          <button type="button" className="terminal-button" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="terminal-button drawing-settings-dialog__ok-btn"
            onClick={() => {
              onSave(cloneChartSettings(draft), {
                touchedShortcuts: Array.from(touchedShortcutsRef.current),
              });
              if (onSaveTrendMagicTablePosition !== undefined) {
                if (tablePositionTouchedRef.current || draftTablePosition !== externalTablePosition) {
                  onSaveTrendMagicTablePosition(draftTablePosition);
                }
              } else if (
                tablePositionTouchedRef.current ||
                draftTablePosition !== storeTablePosition
              ) {
                useChartSettingsStore.getState().setTrendMagicTablePosition(draftTablePosition);
              }
              onClose();
            }}
          >
            Ok
          </button>
        </div>
      </div>
    </div>
  );

  return typeof document !== "undefined" ? createPortal(dialogNode, document.body) : dialogNode;
}
