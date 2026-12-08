import { useState } from "react";
import type { DrawingTemplateRecord, PersistedDrawingType } from "../api/types";

export interface DrawingTemplateMenuProps {
  drawingType: PersistedDrawingType;
  templates: readonly DrawingTemplateRecord[];
  mutating: boolean;
  onSaveTemplate: (name: string) => void;
  onApplyTemplate: (template: DrawingTemplateRecord) => void;
  onApplyDefaultTemplate: () => void;
  onSetDefaultTemplate?: ((templateId: string, isDefault: boolean) => void) | undefined;
  onDeleteTemplate?: ((templateId: string) => void) | undefined;
  onClose?: (() => void) | undefined;
  className?: string | undefined;
}

export function DrawingTemplateMenu({
  drawingType,
  templates,
  mutating,
  onSaveTemplate,
  onApplyTemplate,
  onApplyDefaultTemplate,
  onSetDefaultTemplate,
  onDeleteTemplate,
  onClose,
  className = "drawing-template-menu",
}: DrawingTemplateMenuProps) {
  const [namingOpen, setNamingOpen] = useState(false);
  const [templateName, setTemplateName] = useState("");

  const matchingTemplates = templates.filter((item) => item.drawing_type === drawingType);

  const commitSave = () => {
    const cleaned = templateName.trim();
    if (!cleaned) {
      return;
    }
    onSaveTemplate(cleaned);
    setTemplateName("");
    setNamingOpen(false);
    onClose?.();
  };

  return (
    <div className={className} role="menu" aria-label="Drawing templates menu">
      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        disabled={mutating}
        onClick={() => setNamingOpen((prev) => !prev)}
      >
        <span>Save Drawing Template As...</span>
      </button>

      {namingOpen && (
        <div className="drawing-template-menu__save-row">
          <input
            type="text"
            className="drawing-popover__input"
            aria-label="Template name"
            placeholder="e.g. OB_H4, PSH_D..."
            maxLength={64}
            value={templateName}
            onChange={(event) => setTemplateName(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.preventDefault();
                commitSave();
              }
            }}
          />
          <button
            type="button"
            className="drawing-popover__apply"
            disabled={mutating || templateName.trim().length === 0}
            onClick={commitSave}
          >
            Save
          </button>
        </div>
      )}

      <button
        type="button"
        role="menuitem"
        className="drawing-context-menu__item"
        disabled={mutating}
        onClick={() => {
          onApplyDefaultTemplate();
          onClose?.();
        }}
      >
        <span>Apply Default Drawing Template</span>
      </button>

      <div className="drawing-context-menu__divider" />

      {matchingTemplates.length === 0 ? (
        <div className="drawing-context-menu__empty">No saved templates</div>
      ) : (
        <div className="drawing-template-menu__list">
          {matchingTemplates.map((tpl) => (
            <div key={tpl.id} className="drawing-template-row">
              <button
                type="button"
                role="menuitem"
                className="drawing-template-row__apply"
                disabled={mutating}
                onClick={() => {
                  onApplyTemplate(tpl);
                  onClose?.();
                }}
              >
                {tpl.name}
              </button>
              {onSetDefaultTemplate && (
                <button
                  type="button"
                  className={
                    tpl.is_default === true
                      ? "drawing-template-row__default drawing-template-row__default--active"
                      : "drawing-template-row__default"
                  }
                  aria-pressed={Boolean(tpl.is_default)}
                  aria-label={
                    tpl.is_default === true
                      ? `Unset default template ${tpl.name}`
                      : `Set template ${tpl.name} as default`
                  }
                  title={
                    tpl.is_default === true
                      ? `Unset default (${tpl.name})`
                      : `Set ${tpl.name} as default`
                  }
                  disabled={mutating}
                  onClick={() => onSetDefaultTemplate(tpl.id, tpl.is_default !== true)}
                >
                  {tpl.is_default === true ? "★" : "☆"}
                </button>
              )}
              {onDeleteTemplate && (
                <button
                  type="button"
                  className="drawing-template-row__delete"
                  aria-label={`Delete template ${tpl.name}`}
                  title={`Delete ${tpl.name}`}
                  disabled={mutating}
                  onClick={() => onDeleteTemplate(tpl.id)}
                >
                  ×
                </button>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
