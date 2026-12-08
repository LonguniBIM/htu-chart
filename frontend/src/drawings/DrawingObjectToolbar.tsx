import { useEffect, useRef, useState } from "react";
import type { DrawingTemplateRecord } from "../api/types";
import { AnchoredPortalPopover } from "../components/AnchoredPortalPopover";
import type { DrawingScopeTarget } from "../store/drawingStore";
import { DrawingTemplateMenu } from "./DrawingTemplateMenu";
import {
  DRAWING_COLOR_PALETTE,
  type DrawingLineStyle,
  type DrawingMetadataConfig,
  type DrawingRecord,
  type DrawingStyleConfig,
} from "./types";

export interface DrawingObjectToolbarProps {
  drawing: DrawingRecord;
  scope: DrawingScopeTarget;
  mutating: boolean;
  templates?: readonly DrawingTemplateRecord[];
  onSaveTemplate?: (name: string) => void;
  onApplyTemplate?: (template: DrawingTemplateRecord) => void;
  onApplyDefaultTemplate?: () => void;
  onSetDefaultTemplate?: (templateId: string, isDefault: boolean) => void;
  onDeleteTemplate?: (templateId: string) => void;
  onUpdateStyle: (patch: Partial<DrawingStyleConfig>) => void;
  onUpdateMetadata: (patch: Partial<DrawingMetadataConfig>) => void;
  onToggleLock: () => void;
  onDelete: () => void;
  onOpenSettings: () => void;
  onToggleMoreMenu: (anchor: { x: number; y: number }) => void;
}

type ActivePopover =
  | "templates"
  | "lineColor"
  | "fillColor"
  | "text"
  | "lineWidth"
  | "lineStyle"
  | null;

const LINE_WIDTH_OPTIONS: readonly number[] = [1, 2, 3, 4];
const LINE_STYLE_OPTIONS: readonly { id: DrawingLineStyle; label: string }[] = [
  { id: "solid", label: "Solid" },
  { id: "dashed", label: "Dashed" },
  { id: "dotted", label: "Dotted" },
];
const BOX_TYPES = new Set(["rectangle", "fvg_box", "order_block", "measure"]);

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

export function DrawingObjectToolbar({
  drawing,
  mutating,
  templates = [],
  onSaveTemplate,
  onApplyTemplate,
  onApplyDefaultTemplate,
  onSetDefaultTemplate,
  onDeleteTemplate,
  onUpdateStyle,
  onUpdateMetadata,
  onToggleLock,
  onDelete,
  onOpenSettings,
  onToggleMoreMenu,
}: DrawingObjectToolbarProps) {
  const rootRef = useRef<HTMLDivElement | null>(null);
  const templatesBtnRef = useRef<HTMLButtonElement | null>(null);
  const lineColorBtnRef = useRef<HTMLButtonElement | null>(null);
  const fillColorBtnRef = useRef<HTMLButtonElement | null>(null);
  const textBtnRef = useRef<HTMLButtonElement | null>(null);
  const lineWidthBtnRef = useRef<HTMLButtonElement | null>(null);
  const lineStyleBtnRef = useRef<HTMLButtonElement | null>(null);
  const [openPopover, setOpenPopover] = useState<ActivePopover>(null);
  const closePopover = () => setOpenPopover(null);
  const [offset, setOffset] = useState<{ dx: number; dy: number }>({ dx: 0, dy: 0 });
  const dragStateRef = useRef<{
    pointerId: number;
    startX: number;
    startY: number;
    origDx: number;
    origDy: number;
  } | null>(null);

  const rawLabel = typeof drawing.metadata?.label === "string" ? drawing.metadata.label : "";
  const [labelDraft, setLabelDraft] = useState<string>(rawLabel);

  useEffect(() => {
    setLabelDraft(rawLabel);
  }, [drawing.id, rawLabel]);

  useEffect(() => {
    setOpenPopover(null);
  }, [drawing.id]);

  const style = (drawing.style ?? {}) as DrawingStyleConfig;
  const currentLineColor =
    typeof style.color === "string" && style.color.trim() ? style.color.trim() : "#38bdf8";
  const currentFillColor =
    typeof style.fillColor === "string" && style.fillColor.trim()
      ? style.fillColor.trim()
      : "#38bdf8";
  const currentFillOpacity =
    typeof style.fillOpacity === "number" && Number.isFinite(style.fillOpacity)
      ? Math.min(0.8, Math.max(0.05, style.fillOpacity))
      : 0.22;
  const currentTextColor =
    typeof style.textColor === "string" && style.textColor.trim()
      ? style.textColor.trim()
      : "#f8fafc";
  const currentLineWidth =
    typeof style.lineWidth === "number" && Number.isFinite(style.lineWidth)
      ? Math.round(style.lineWidth)
      : 2;
  const currentLineStyle: DrawingLineStyle =
    style.lineStyle === "dashed" || style.lineStyle === "dotted" ? style.lineStyle : "solid";
  const locked = drawing.metadata?.locked === true;
  const showFillControl = BOX_TYPES.has(drawing.type);

  const togglePopover = (target: Exclude<ActivePopover, null>) => {
    setOpenPopover((prev) => (prev === target ? null : target));
  };

  return (
    <div
      ref={rootRef}
      className="drawing-object-toolbar"
      role="toolbar"
      aria-label="Selected drawing toolbar"
      style={{ transform: `translate(calc(-50% + ${offset.dx}px), ${offset.dy}px)` }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
    >
      <button
        type="button"
        className="drawing-object-toolbar__grip"
        aria-label="Move floating toolbar"
        title="Drag toolbar"
        onPointerDown={(event) => {
          event.stopPropagation();
          dragStateRef.current = {
            pointerId: event.pointerId,
            startX: event.clientX,
            startY: event.clientY,
            origDx: offset.dx,
            origDy: offset.dy,
          };
          try {
            if (typeof event.currentTarget.setPointerCapture === "function") {
              event.currentTarget.setPointerCapture(event.pointerId);
            }
          } catch {
            // Ignore synthetic test environments without pointer capture
          }
        }}
        onPointerMove={(event) => {
          const drag = dragStateRef.current;
          if (drag === null || drag.pointerId !== event.pointerId) {
            return;
          }
          setOffset({
            dx: drag.origDx + (event.clientX - drag.startX),
            dy: drag.origDy + (event.clientY - drag.startY),
          });
        }}
        onPointerUp={(event) => {
          if (dragStateRef.current?.pointerId === event.pointerId) {
            dragStateRef.current = null;
          }
        }}
        onPointerCancel={() => {
          dragStateRef.current = null;
        }}
      >
        ⋮⋮
      </button>

      <div className="drawing-object-toolbar__item">
        <button
          ref={templatesBtnRef}
          type="button"
          className="drawing-object-toolbar__btn"
          aria-label="Drawing templates"
          aria-expanded={openPopover === "templates"}
          title="Templates"
          disabled={mutating}
          onClick={() => togglePopover("templates")}
        >
          <span className="drawing-object-toolbar__icon">⊞</span>
        </button>
        <AnchoredPortalPopover
          open={openPopover === "templates"}
          anchorEl={templatesBtnRef.current}
          onClose={closePopover}
          placement="bottom-start"
          className="drawing-popover drawing-popover--wide"
          role="dialog"
          ariaLabel="Drawing templates picker"
        >
          <DrawingTemplateMenu
            drawingType={drawing.type}
            templates={templates}
            mutating={mutating}
            onSaveTemplate={(name) => onSaveTemplate?.(name)}
            onApplyTemplate={(tpl) => onApplyTemplate?.(tpl)}
            onApplyDefaultTemplate={() => onApplyDefaultTemplate?.()}
            onSetDefaultTemplate={onSetDefaultTemplate}
            onDeleteTemplate={onDeleteTemplate}
            onClose={closePopover}
          />
        </AnchoredPortalPopover>
      </div>

      <div className="drawing-object-toolbar__item">
        <button
          ref={lineColorBtnRef}
          type="button"
          className="drawing-object-toolbar__btn"
          aria-label="Line color"
          aria-expanded={openPopover === "lineColor"}
          title="Line color"
          disabled={mutating}
          onClick={() => togglePopover("lineColor")}
        >
          <span className="drawing-object-toolbar__icon">✎</span>
          <span
            className="drawing-object-toolbar__swatch-bar"
            style={{ backgroundColor: currentLineColor }}
          />
        </button>
        <AnchoredPortalPopover
          open={openPopover === "lineColor"}
          anchorEl={lineColorBtnRef.current}
          onClose={closePopover}
          placement="bottom-start"
          className="drawing-popover"
          role="dialog"
          ariaLabel="Line color picker"
        >
          <div className="drawing-popover__swatches">
            {DRAWING_COLOR_PALETTE.map((hex) => (
              <button
                key={hex}
                type="button"
                className={
                  currentLineColor.toLowerCase() === hex.toLowerCase()
                    ? "drawing-popover__swatch drawing-popover__swatch--active"
                    : "drawing-popover__swatch"
                }
                style={{ backgroundColor: hex }}
                aria-label={`Line color ${hex}`}
                onClick={() => {
                  onUpdateStyle({ color: hex });
                  closePopover();
                }}
              />
            ))}
          </div>
          <label className="drawing-popover__custom-row">
            <span>Custom</span>
            <input
              type="color"
              aria-label="Custom line color"
              value={/^#[0-9a-f]{6}$/i.test(currentLineColor) ? currentLineColor : "#38bdf8"}
              onChange={(event) => onUpdateStyle({ color: event.target.value })}
            />
          </label>
        </AnchoredPortalPopover>
      </div>

      {showFillControl && (
        <div className="drawing-object-toolbar__item">
          <button
            ref={fillColorBtnRef}
            type="button"
            className="drawing-object-toolbar__btn"
            aria-label="Fill color"
            aria-expanded={openPopover === "fillColor"}
            title="Fill color & opacity"
            disabled={mutating}
            onClick={() => togglePopover("fillColor")}
          >
            <span className="drawing-object-toolbar__icon">◪</span>
            <span
              className="drawing-object-toolbar__swatch-bar"
              style={{ backgroundColor: currentFillColor }}
            />
          </button>
          <AnchoredPortalPopover
            open={openPopover === "fillColor"}
            anchorEl={fillColorBtnRef.current}
            onClose={closePopover}
            placement="bottom-start"
            className="drawing-popover"
            role="dialog"
            ariaLabel="Fill color picker"
          >
            <div className="drawing-popover__swatches">
              {DRAWING_COLOR_PALETTE.map((hex) => (
                <button
                  key={hex}
                  type="button"
                  className={
                    currentFillColor.toLowerCase() === hex.toLowerCase()
                      ? "drawing-popover__swatch drawing-popover__swatch--active"
                      : "drawing-popover__swatch"
                  }
                  style={{ backgroundColor: hex }}
                  aria-label={`Fill color ${hex}`}
                  onClick={() => {
                    onUpdateStyle({ fillColor: hex, fillOpacity: currentFillOpacity });
                    closePopover();
                  }}
                />
              ))}
            </div>
            <label className="drawing-popover__range-row">
              <span>Opacity {Math.round(currentFillOpacity * 100)}%</span>
              <input
                type="range"
                aria-label="Fill opacity"
                min={10}
                max={60}
                step={5}
                value={Math.round(currentFillOpacity * 100)}
                onChange={(event) =>
                  onUpdateStyle({
                    fillColor: currentFillColor,
                    fillOpacity: Number(event.target.value) / 100,
                  })
                }
              />
            </label>
          </AnchoredPortalPopover>
        </div>
      )}

      <div className="drawing-object-toolbar__item">
        <button
          ref={textBtnRef}
          type="button"
          className="drawing-object-toolbar__btn"
          aria-label="Text label"
          aria-expanded={openPopover === "text"}
          title="Label & text color"
          disabled={mutating}
          onClick={() => togglePopover("text")}
        >
          <span className="drawing-object-toolbar__icon">T</span>
          <span
            className="drawing-object-toolbar__swatch-bar"
            style={{ backgroundColor: currentTextColor }}
          />
        </button>
        <AnchoredPortalPopover
          open={openPopover === "text"}
          anchorEl={textBtnRef.current}
          onClose={closePopover}
          placement="bottom-start"
          className="drawing-popover drawing-popover--wide"
          role="dialog"
          ariaLabel="Text label editor"
        >
          <div className="drawing-popover__field">
            <input
              type="text"
              className="drawing-popover__input"
              aria-label="Label text"
              placeholder="Add label..."
              value={labelDraft}
              onChange={(event) => setLabelDraft(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  onUpdateMetadata({ label: labelDraft.trim() });
                  closePopover();
                }
              }}
            />
            <button
              type="button"
              className="drawing-popover__apply"
              onClick={() => {
                onUpdateMetadata({ label: labelDraft.trim() });
                closePopover();
              }}
            >
              Apply
            </button>
          </div>
          <div className="drawing-popover__swatches">
            {DRAWING_COLOR_PALETTE.map((hex) => (
              <button
                key={hex}
                type="button"
                className={
                  currentTextColor.toLowerCase() === hex.toLowerCase()
                    ? "drawing-popover__swatch drawing-popover__swatch--active"
                    : "drawing-popover__swatch"
                }
                style={{ backgroundColor: hex }}
                aria-label={`Text color ${hex}`}
                onClick={() => onUpdateStyle({ textColor: hex })}
              />
            ))}
          </div>
        </AnchoredPortalPopover>
      </div>

      <div className="drawing-object-toolbar__item">
        <button
          ref={lineWidthBtnRef}
          type="button"
          className="drawing-object-toolbar__btn drawing-object-toolbar__btn--text"
          aria-label="Line width"
          aria-expanded={openPopover === "lineWidth"}
          title="Line width"
          disabled={mutating}
          onClick={() => togglePopover("lineWidth")}
        >
          <span>— {currentLineWidth}px</span>
        </button>
        <AnchoredPortalPopover
          open={openPopover === "lineWidth"}
          anchorEl={lineWidthBtnRef.current}
          onClose={closePopover}
          placement="bottom-start"
          className="drawing-popover"
          role="dialog"
          ariaLabel="Line width picker"
        >
          {LINE_WIDTH_OPTIONS.map((w) => (
            <button
              key={w}
              type="button"
              className={
                currentLineWidth === w
                  ? "drawing-popover__option drawing-popover__option--active"
                  : "drawing-popover__option"
              }
              onClick={() => {
                onUpdateStyle({ lineWidth: w });
                closePopover();
              }}
            >
              {w}px
            </button>
          ))}
        </AnchoredPortalPopover>
      </div>

      <div className="drawing-object-toolbar__item">
        <button
          ref={lineStyleBtnRef}
          type="button"
          className="drawing-object-toolbar__btn drawing-object-toolbar__btn--text"
          aria-label="Line style"
          aria-expanded={openPopover === "lineStyle"}
          title="Line style"
          disabled={mutating}
          onClick={() => togglePopover("lineStyle")}
        >
          <span>
            {currentLineStyle === "dashed"
              ? "┄"
              : currentLineStyle === "dotted"
                ? "···"
                : "―"}
          </span>
        </button>
        <AnchoredPortalPopover
          open={openPopover === "lineStyle"}
          anchorEl={lineStyleBtnRef.current}
          onClose={closePopover}
          placement="bottom-start"
          className="drawing-popover"
          role="dialog"
          ariaLabel="Line style picker"
        >
          {LINE_STYLE_OPTIONS.map((opt) => (
            <button
              key={opt.id}
              type="button"
              className={
                currentLineStyle === opt.id
                  ? "drawing-popover__option drawing-popover__option--active"
                  : "drawing-popover__option"
              }
              onClick={() => {
                onUpdateStyle({ lineStyle: opt.id });
                closePopover();
              }}
            >
              {opt.label}
            </button>
          ))}
        </AnchoredPortalPopover>
      </div>

      <div className="drawing-object-toolbar__divider" />

      <button
        type="button"
        className="drawing-object-toolbar__btn"
        aria-label="Drawing settings"
        title="Settings..."
        disabled={mutating}
        onClick={() => {
          setOpenPopover(null);
          onOpenSettings();
        }}
      >
        ⚙
      </button>

      <button
        type="button"
        className={
          locked
            ? "drawing-object-toolbar__btn drawing-object-toolbar__btn--active"
            : "drawing-object-toolbar__btn"
        }
        aria-label={locked ? "Unlock drawing" : "Lock drawing"}
        aria-pressed={locked}
        title={locked ? "Unlock drawing" : "Lock drawing"}
        disabled={mutating}
        onClick={() => {
          setOpenPopover(null);
          onToggleLock();
        }}
      >
        {locked ? "🔒" : "🔓"}
      </button>

      <button
        type="button"
        className="drawing-object-toolbar__btn drawing-object-toolbar__btn--danger"
        aria-label="Delete selected drawing"
        title="Remove (Del)"
        disabled={mutating}
        onClick={() => {
          setOpenPopover(null);
          onDelete();
        }}
      >
        🗑
      </button>

      <button
        type="button"
        className="drawing-object-toolbar__btn"
        aria-label="More drawing actions"
        title="More actions"
        disabled={mutating}
        onClick={(event) => {
          setOpenPopover(null);
          const wrap = rootRef.current?.parentElement;
          const wrapRect = wrap?.getBoundingClientRect();
          const btnRect = event.currentTarget.getBoundingClientRect();
          const anchor = wrapRect
            ? {
                x: Math.max(8, btnRect.right - wrapRect.left - 210),
                y: Math.max(8, btnRect.bottom - wrapRect.top + 6),
              }
            : { x: 120, y: 64 };
          onToggleMoreMenu(anchor);
        }}
      >
        •••
      </button>
    </div>
  );
}
