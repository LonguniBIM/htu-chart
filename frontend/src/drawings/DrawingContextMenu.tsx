import { useState } from "react";
import type { DrawingTemplateRecord } from "../api/types";
import { DrawingTemplateMenu } from "./DrawingTemplateMenu";
import type { DrawingRecord } from "./types";

export { DrawingSettingsDialog, type DrawingSettingsDialogProps } from "./DrawingSettingsDialog";

export interface DrawingContextMenuProps {
  drawing: DrawingRecord;
  allDrawings: readonly DrawingRecord[];
  templates?: readonly DrawingTemplateRecord[];
  position: { x: number; y: number };
  containerSize: { width: number; height: number };
  mutating: boolean;
  onBringToFront: () => void;
  onSendToBack: () => void;
  onClone: () => void;
  onToggleLock: () => void;
  onToggleHide: (target: DrawingRecord) => void;
  onSelectDrawing: (drawingId: string) => void;
  onSaveTemplate?: (name: string) => void;
  onApplyTemplate?: (template: DrawingTemplateRecord) => void;
  onApplyDefaultTemplate?: () => void;
  onSetDefaultTemplate?: (templateId: string, isDefault: boolean) => void;
  onDeleteTemplate?: (templateId: string) => void;
  onRemove: () => void;
  onOpenSettings: () => void;
  onClose: () => void;
}

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

function formatDrawingSummary(drawing: DrawingRecord): string {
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

export function DrawingContextMenu({
  drawing,
  allDrawings,
  templates = [],
  position,
  containerSize,
  mutating,
  onBringToFront,
  onSendToBack,
  onClone,
  onToggleLock,
  onToggleHide,
  onSelectDrawing,
  onSaveTemplate,
  onApplyTemplate,
  onApplyDefaultTemplate,
  onSetDefaultTemplate,
  onDeleteTemplate,
  onRemove,
  onOpenSettings,
  onClose,
}: DrawingContextMenuProps) {
  const [showTemplateMenu, setShowTemplateMenu] = useState(false);
  const [showVisualOrder, setShowVisualOrder] = useState(false);
  const [showObjectList, setShowObjectList] = useState(false);

  const locked = drawing.metadata?.locked === true;
  const hidden = drawing.metadata?.hidden === true;

  const menuWidth = 236;
  const menuHeight = showObjectList || showTemplateMenu ? 380 : 320;
  const clampedLeft = Math.max(8, Math.min(position.x, Math.max(8, containerSize.width - menuWidth)));
  const clampedTop = Math.max(8, Math.min(position.y, Math.max(8, containerSize.height - menuHeight)));

  return (
    <div
      className="drawing-context-menu"
      role="menu"
      aria-label="Drawing actions menu"
      style={{ left: `${clampedLeft}px`, top: `${clampedTop}px` }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
      onContextMenu={(event) => {
        event.preventDefault();
        event.stopPropagation();
      }}
    >
      <div className="drawing-context-menu__group">
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          aria-expanded={showTemplateMenu}
          disabled={mutating}
          onClick={() => {
            setShowTemplateMenu((prev) => !prev);
            setShowVisualOrder(false);
            setShowObjectList(false);
          }}
        >
          <span>Template</span>
          <span className="drawing-context-menu__hint">{showTemplateMenu ? "▾" : "▸"}</span>
        </button>

        {showTemplateMenu && (
          <div className="drawing-context-menu__subpanel">
            <DrawingTemplateMenu
              drawingType={drawing.type}
              templates={templates}
              mutating={mutating}
              onSaveTemplate={(name) => onSaveTemplate?.(name)}
              onApplyTemplate={(tpl) => onApplyTemplate?.(tpl)}
              onApplyDefaultTemplate={() => onApplyDefaultTemplate?.()}
              onSetDefaultTemplate={onSetDefaultTemplate}
              onDeleteTemplate={onDeleteTemplate}
              onClose={onClose}
            />
          </div>
        )}

        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          aria-expanded={showVisualOrder}
          disabled={mutating}
          onClick={() => {
            setShowVisualOrder((prev) => !prev);
            setShowTemplateMenu(false);
            setShowObjectList(false);
          }}
        >
          <span>Visual order</span>
          <span className="drawing-context-menu__hint">{showVisualOrder ? "▾" : "▸"}</span>
        </button>

        {showVisualOrder && (
          <div className="drawing-context-menu__subpanel">
            <button
              type="button"
              role="menuitem"
              className="drawing-context-menu__item drawing-context-menu__item--nested"
              disabled={mutating}
              onClick={() => {
                onBringToFront();
                onClose();
              }}
            >
              <span>Bring to front</span>
            </button>
            <button
              type="button"
              role="menuitem"
              className="drawing-context-menu__item drawing-context-menu__item--nested"
              disabled={mutating}
              onClick={() => {
                onSendToBack();
                onClose();
              }}
            >
              <span>Send to back</span>
            </button>
          </div>
        )}

        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          aria-expanded={showObjectList}
          onClick={() => {
            setShowObjectList((prev) => !prev);
            setShowTemplateMenu(false);
            setShowVisualOrder(false);
          }}
        >
          <span>Object list ({allDrawings.length})</span>
          <span className="drawing-context-menu__hint">{showObjectList ? "▾" : "▸"}</span>
        </button>

        {showObjectList && (
          <div className="drawing-context-menu__object-list" aria-label="Pane object list">
            {allDrawings.length === 0 ? (
              <div className="drawing-context-menu__empty">No drawings in pane</div>
            ) : (
              allDrawings.map((item) => {
                const itemHidden = item.metadata?.hidden === true;
                const isCurrent = item.id === drawing.id;
                return (
                  <div
                    key={item.id}
                    className={
                      isCurrent
                        ? "drawing-context-menu__object-row drawing-context-menu__object-row--active"
                        : "drawing-context-menu__object-row"
                    }
                  >
                    <button
                      type="button"
                      className="drawing-context-menu__object-select"
                      onClick={() => onSelectDrawing(item.id)}
                    >
                      {formatDrawingSummary(item)}
                    </button>
                    <button
                      type="button"
                      className="drawing-context-menu__object-vis"
                      aria-label={itemHidden ? `Show ${item.id}` : `Hide ${item.id}`}
                      title={itemHidden ? "Show drawing" : "Hide drawing"}
                      disabled={mutating}
                      onClick={() => onToggleHide(item)}
                    >
                      {itemHidden ? "Show" : "Hide"}
                    </button>
                  </div>
                );
              })
            )}
          </div>
        )}
      </div>

      <div className="drawing-context-menu__divider" />

      <div className="drawing-context-menu__group">
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          disabled={mutating}
          onClick={() => {
            onClone();
            onClose();
          }}
        >
          <span>Clone</span>
          <span className="drawing-context-menu__hint">Copy</span>
        </button>
      </div>

      <div className="drawing-context-menu__divider" />

      <div className="drawing-context-menu__group">
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          disabled={mutating}
          onClick={() => {
            onToggleLock();
            onClose();
          }}
        >
          <span>{locked ? "Unlock" : "Lock"}</span>
        </button>
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          disabled={mutating}
          onClick={() => {
            onToggleHide(drawing);
            onClose();
          }}
        >
          <span>{hidden ? "Show" : "Hide"}</span>
        </button>
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item drawing-context-menu__item--danger"
          disabled={mutating}
          onClick={() => {
            onRemove();
            onClose();
          }}
        >
          <span>Remove</span>
          <span className="drawing-context-menu__hint">Del</span>
        </button>
      </div>

      <div className="drawing-context-menu__divider" />

      <div className="drawing-context-menu__group">
        <button
          type="button"
          role="menuitem"
          className="drawing-context-menu__item"
          disabled={mutating}
          onClick={() => {
            onOpenSettings();
            onClose();
          }}
        >
          <span>Settings...</span>
        </button>
      </div>
    </div>
  );
}
