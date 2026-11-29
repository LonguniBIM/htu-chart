import { useEffect, useRef } from "react";
import type { AgentActiveIndicator, DrawingRecord } from "../api/types";

export interface ChartContextMenuProps {
  position: { x: number; y: number };
  containerSize: { width: number; height: number };
  clickedPrice: number | null;
  pricePrecision?: number | undefined;
  drawingsCount: number;
  indicatorsCount: number;
  crosshairMagnetLocked: boolean;
  hideBarMarks: boolean;
  onResetChartView: () => void;
  onCopyPrice: (price: number) => void;
  onToggleLockCursor: () => void;
  onOpenObjectTree: () => void;
  onRemoveAllDrawings: () => void;
  onRemoveAllIndicators: () => void;
  onToggleHideBarMarks: () => void;
  onOpenSettings: () => void;
  onClose: () => void;
}

export interface ChartObjectTreePopoverProps {
  drawings: readonly DrawingRecord[];
  selectedDrawingId: string | null;
  indicators: readonly AgentActiveIndicator[];
  mutating?: boolean | undefined;
  onSelectDrawing: (drawingId: string) => void;
  onToggleHideDrawing: (drawing: DrawingRecord) => void;
  onDeleteDrawing: (drawingId: string) => void;
  onRemoveIndicator: (indicatorId: string) => void;
  onClose: () => void;
}

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

function formatDrawingTreeLabel(drawing: DrawingRecord): string {
  const customLabel =
    typeof drawing.metadata?.label === "string" && drawing.metadata.label.trim()
      ? drawing.metadata.label.trim()
      : null;
  if (customLabel !== null) {
    return `${drawing.type} · ${customLabel}`;
  }
  const firstPrice = drawing.coordinates.anchors[0]?.price;
  return firstPrice !== undefined ? `${drawing.type} · ${firstPrice}` : drawing.type;
}

export function ChartContextMenu({
  position,
  containerSize,
  clickedPrice,
  pricePrecision = 2,
  drawingsCount,
  indicatorsCount,
  crosshairMagnetLocked,
  hideBarMarks,
  onResetChartView,
  onCopyPrice,
  onToggleLockCursor,
  onOpenObjectTree,
  onRemoveAllDrawings,
  onRemoveAllIndicators,
  onToggleHideBarMarks,
  onOpenSettings,
  onClose,
}: ChartContextMenuProps) {
  const menuRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const handlePointerDown = (event: PointerEvent) => {
      const target = event.target as Node | null;
      if (menuRef.current !== null && target !== null && !menuRef.current.contains(target)) {
        onClose();
      }
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        onClose();
      }
    };
    window.addEventListener("pointerdown", handlePointerDown, true);
    window.addEventListener("keydown", handleKeyDown);
    return () => {
      window.removeEventListener("pointerdown", handlePointerDown, true);
      window.removeEventListener("keydown", handleKeyDown);
    };
  }, [onClose]);

  const menuWidth = 256;
  const menuHeight = 290;
  const clampedLeft = Math.max(8, Math.min(position.x, Math.max(8, containerSize.width - menuWidth)));
  const clampedTop = Math.max(8, Math.min(position.y, Math.max(8, containerSize.height - menuHeight)));
  const formattedPrice =
    clickedPrice !== null && Number.isFinite(clickedPrice)
      ? clickedPrice.toFixed(Math.max(0, Math.min(6, pricePrecision)))
      : "--";

  return (
    <div
      ref={menuRef}
      className="chart-context-menu"
      role="menu"
      aria-label="Chart actions menu"
      style={{ left: `${clampedLeft}px`, top: `${clampedTop}px` }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
      onContextMenu={(event) => {
        event.preventDefault();
        event.stopPropagation();
      }}
    >
      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        onClick={() => {
          onResetChartView();
          onClose();
        }}
      >
        <span>Reset chart view</span>
        <span className="drawing-context-menu__hint">Alt+R</span>
      </button>

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        disabled={clickedPrice === null}
        onClick={() => {
          if (clickedPrice !== null) {
            onCopyPrice(clickedPrice);
          }
          onClose();
        }}
      >
        <span>Copy price {formattedPrice}</span>
      </button>

      <button
        type="button"
        role="menuitemcheckbox"
        aria-checked={crosshairMagnetLocked}
        className="drawing-context-menu__item"
        onClick={() => {
          onToggleLockCursor();
          onClose();
        }}
      >
        <span>Lock vertical cursor line by time</span>
        <span className="drawing-context-menu__hint">{crosshairMagnetLocked ? "✓" : ""}</span>
      </button>

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        onClick={() => {
          onOpenObjectTree();
          onClose();
        }}
      >
        <span>Object tree...</span>
      </button>

      <div className="drawing-context-menu__divider" />

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item drawing-context-menu__item--danger"
        disabled={drawingsCount === 0}
        onClick={() => {
          onRemoveAllDrawings();
          onClose();
        }}
      >
        <span>Remove {drawingsCount} drawings</span>
      </button>

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item drawing-context-menu__item--danger"
        disabled={indicatorsCount === 0}
        onClick={() => {
          onRemoveAllIndicators();
          onClose();
        }}
      >
        <span>Remove {indicatorsCount} indicators</span>
      </button>

      <div className="drawing-context-menu__divider" />

      <button
        type="button"
        role="menuitemcheckbox"
        aria-checked={hideBarMarks}
        className="drawing-context-menu__item"
        onClick={() => {
          onToggleHideBarMarks();
          onClose();
        }}
      >
        <span>{hideBarMarks ? "Show marks on bars" : "Hide marks on bars"}</span>
      </button>

      <div className="drawing-context-menu__divider" />

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        onClick={() => {
          onOpenSettings();
          onClose();
        }}
      >
        <span>Settings...</span>
      </button>
    </div>
  );
}

export function ChartObjectTreePopover({
  drawings,
  selectedDrawingId,
  indicators,
  mutating = false,
  onSelectDrawing,
  onToggleHideDrawing,
  onDeleteDrawing,
  onRemoveIndicator,
  onClose,
}: ChartObjectTreePopoverProps) {
  const panelRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const handlePointerDown = (event: PointerEvent) => {
      const target = event.target as Node | null;
      if (panelRef.current !== null && target !== null && !panelRef.current.contains(target)) {
        onClose();
      }
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        onClose();
      }
    };
    window.addEventListener("pointerdown", handlePointerDown, true);
    window.addEventListener("keydown", handleKeyDown);
    return () => {
      window.removeEventListener("pointerdown", handlePointerDown, true);
      window.removeEventListener("keydown", handleKeyDown);
    };
  }, [onClose]);

  return (
    <div
      ref={panelRef}
      className="chart-object-tree"
      role="dialog"
      aria-label="Object tree"
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
    >
      <div className="chart-object-tree__header">
        <strong>Object Tree</strong>
        <button
          type="button"
          className="drawing-settings-dialog__close"
          aria-label="Close object tree"
          onClick={onClose}
        >
          ✕
        </button>
      </div>

      <div className="chart-object-tree__body">
        <div className="drawing-settings-dialog__section-title">
          INDICATORS ({indicators.length})
        </div>
        {indicators.length === 0 ? (
          <div className="drawing-context-menu__empty">No active indicators on this pane</div>
        ) : (
          <div className="chart-object-tree__list">
            {indicators.map((ind) => (
              <div key={ind.indicator_id} className="drawing-context-menu__object-row">
                <span className="chart-object-tree__item-name">{ind.name}</span>
                <button
                  type="button"
                  className="drawing-context-menu__object-vis chart-object-tree__delete-btn"
                  aria-label={`Remove indicator ${ind.name}`}
                  onClick={() => onRemoveIndicator(ind.indicator_id)}
                >
                  Remove
                </button>
              </div>
            ))}
          </div>
        )}

        <div className="drawing-settings-dialog__section-title">
          DRAWINGS ({drawings.length})
        </div>
        {drawings.length === 0 ? (
          <div className="drawing-context-menu__empty">No drawings in this pane</div>
        ) : (
          <div className="chart-object-tree__list">
            {drawings.map((item) => {
              const hidden = item.metadata?.hidden === true;
              const isSelected = item.id === selectedDrawingId;
              const label = formatDrawingTreeLabel(item);
              return (
                <div
                  key={item.id}
                  className={
                    isSelected
                      ? "drawing-context-menu__object-row drawing-context-menu__object-row--active"
                      : "drawing-context-menu__object-row"
                  }
                >
                  <button
                    type="button"
                    className="drawing-context-menu__object-select"
                    onClick={() => onSelectDrawing(item.id)}
                  >
                    {label}
                  </button>
                  <button
                    type="button"
                    className="drawing-context-menu__object-vis"
                    disabled={mutating}
                    aria-label={`${hidden ? "Show" : "Hide"} ${label}`}
                    onClick={() => onToggleHideDrawing(item)}
                  >
                    {hidden ? "Show" : "Hide"}
                  </button>
                  <button
                    type="button"
                    className="drawing-context-menu__object-vis chart-object-tree__delete-btn"
                    disabled={mutating}
                    aria-label={`Delete ${label}`}
                    onClick={() => onDeleteDrawing(item.id)}
                  >
                    Del
                  </button>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}
