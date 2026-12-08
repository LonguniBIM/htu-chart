// @vitest-environment jsdom
import { useState } from "react";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DrawingTemplateRecord } from "../api/types";
import { DrawingContextMenu, DrawingSettingsDialog } from "./DrawingContextMenu";
import { DrawingObjectToolbar } from "./DrawingObjectToolbar";
import type { DrawingRecord } from "./types";

function makeDrawing(overrides: Partial<DrawingRecord> = {}): DrawingRecord {
  return {
    id: "tl-edit-1",
    revision: 1,
    type: "trendline",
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
    ...overrides,
  };
}

describe("TradingView-style Selected Drawing Toolbar, Context Menu & Settings Dialog", () => {
  const scope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };

  afterEach(() => {
    cleanup();
  });

  it("updates line color, fill color, label, line width, line style, lock, delete, and opens more menu", () => {
    /**
     * Contract: DrawingObjectToolbar renders quick editing controls for the selected drawing
     * and dispatches style/metadata/lock/delete/settings/more callbacks cleanly.
     * Defect caught: Unwired toolbar popovers, missing fill picker on box drawings, or broken lock/delete callbacks.
     */
    const onUpdateStyle = vi.fn();
    const onUpdateMetadata = vi.fn();
    const onToggleLock = vi.fn();
    const onDelete = vi.fn();
    const onOpenSettings = vi.fn();
    const onToggleMoreMenu = vi.fn();

    const fvgDrawing = makeDrawing({
      id: "fvg-edit-1",
      type: "fvg_box",
    });

    render(
      <DrawingObjectToolbar
        drawing={fvgDrawing}
        scope={scope}
        mutating={false}
        onUpdateStyle={onUpdateStyle}
        onUpdateMetadata={onUpdateMetadata}
        onToggleLock={onToggleLock}
        onDelete={onDelete}
        onOpenSettings={onOpenSettings}
        onToggleMoreMenu={onToggleMoreMenu}
      />,
    );

    // Line color swatch
    fireEvent.click(screen.getByRole("button", { name: "Line color" }));
    fireEvent.click(screen.getByRole("button", { name: "Line color #22c55e" }));
    expect(onUpdateStyle).toHaveBeenCalledWith({ color: "#22c55e" });

    // Fill color swatch (available on box types)
    fireEvent.click(screen.getByRole("button", { name: "Fill color" }));
    fireEvent.click(screen.getByRole("button", { name: "Fill color #ef4444" }));
    expect(onUpdateStyle).toHaveBeenCalledWith({ fillColor: "#ef4444", fillOpacity: 0.22 });

    // Text label editor
    fireEvent.click(screen.getByRole("button", { name: "Text label" }));
    fireEvent.change(screen.getByLabelText("Label text"), { target: { value: "HTF FVG" } });
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    expect(onUpdateMetadata).toHaveBeenCalledWith({ label: "HTF FVG" });

    // Line width
    fireEvent.click(screen.getByRole("button", { name: "Line width" }));
    fireEvent.click(screen.getByRole("button", { name: "3px" }));
    expect(onUpdateStyle).toHaveBeenCalledWith({ lineWidth: 3 });

    // Line style
    fireEvent.click(screen.getByRole("button", { name: "Line style" }));
    fireEvent.click(screen.getByRole("button", { name: "Dashed" }));
    expect(onUpdateStyle).toHaveBeenCalledWith({ lineStyle: "dashed" });

    // Settings, Lock, Delete, More
    fireEvent.click(screen.getByRole("button", { name: "Drawing settings" }));
    expect(onOpenSettings).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: "Lock drawing" }));
    expect(onToggleLock).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: "Delete selected drawing" }));
    expect(onDelete).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: "More drawing actions" }));
    expect(onToggleMoreMenu).toHaveBeenCalledTimes(1);
  });

  it("renders DrawingContextMenu items including Visual order, Object list (with hidden toggle), Clone, Lock, Hide, Remove, and Settings", () => {
    /**
     * Contract: DrawingContextMenu exposes Visual order (Bring to front / Send to back),
     * Object list (including hidden drawings for Show recovery), Clone, Lock, Hide, Remove, and Settings.
     * Defect caught: Hidden drawings becoming permanently unreachable or Visual order / Clone not wired.
     */
    const visibleTl = makeDrawing({ id: "tl-1", metadata: { label: "HH" } });
    const hiddenOb = makeDrawing({
      id: "ob-hidden",
      type: "order_block",
      metadata: { label: "Bull OB", hidden: true },
    });

    const onBringToFront = vi.fn();
    const onSendToBack = vi.fn();
    const onClone = vi.fn();
    const onToggleLock = vi.fn();
    const onToggleHide = vi.fn();
    const onSelectDrawing = vi.fn();
    const onRemove = vi.fn();
    const onOpenSettings = vi.fn();
    const onClose = vi.fn();

    render(
      <DrawingContextMenu
        drawing={visibleTl}
        allDrawings={[visibleTl, hiddenOb]}
        position={{ x: 180, y: 120 }}
        containerSize={{ width: 600, height: 400 }}
        mutating={false}
        onBringToFront={onBringToFront}
        onSendToBack={onSendToBack}
        onClone={onClone}
        onToggleLock={onToggleLock}
        onToggleHide={onToggleHide}
        onSelectDrawing={onSelectDrawing}
        onRemove={onRemove}
        onOpenSettings={onOpenSettings}
        onClose={onClose}
      />,
    );

    // Visual order -> Bring to front
    fireEvent.click(screen.getByRole("menuitem", { name: /Visual order/ }));
    fireEvent.click(screen.getByRole("menuitem", { name: "Bring to front" }));
    expect(onBringToFront).toHaveBeenCalledTimes(1);

    // Object list -> Show hidden drawing
    fireEvent.click(screen.getByRole("menuitem", { name: /Object list \(2\)/ }));
    fireEvent.click(screen.getByRole("button", { name: "Show ob-hidden" }));
    expect(onToggleHide).toHaveBeenCalledWith(hiddenOb);

    // Clone, Lock, Hide, Remove, Settings
    fireEvent.click(screen.getByRole("menuitem", { name: /Clone/ }));
    expect(onClone).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("menuitem", { name: "Lock" }));
    expect(onToggleLock).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("menuitem", { name: "Hide" }));
    expect(onToggleHide).toHaveBeenCalledWith(visibleTl);

    fireEvent.click(screen.getByRole("menuitem", { name: /Remove/ }));
    expect(onRemove).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("menuitem", { name: "Settings..." }));
    expect(onOpenSettings).toHaveBeenCalledTimes(1);
  });

  it("edits Style, Text, Coordinates, Visibility tabs and submits tick-snapped payload from TradingView DrawingSettingsDialog", () => {
    /**
     * Contract: DrawingSettingsDialog exposes Style, Text, Coordinates, and Visibility tabs,
     * supports Trendline Style/INFO options and Text formatting, and emits tick-snapped payload on Ok.
     * Defect caught: Missing TradingView tabs, Trendline Style/Text controls lost, or broken Ok submit.
     */
    const onSave = vi.fn();
    const onClose = vi.fn();

    render(
      <DrawingSettingsDialog
        drawing={makeDrawing()}
        tickSize={0.25}
        mutating={false}
        onSave={onSave}
        onClose={onClose}
      />,
    );

    // Style tab (default): Line color/thickness/style + Extend + Middle point + Price labels + Stats
    fireEvent.click(screen.getByRole("button", { name: "Settings line style picker" }));
    fireEvent.click(screen.getByRole("button", { name: "Settings line style picker 4px" }));
    fireEvent.click(screen.getByRole("button", { name: "Settings line style picker dotted" }));
    fireEvent.click(screen.getByRole("button", { name: "Right endpoint" }));
    fireEvent.change(screen.getByLabelText("Settings extend"), { target: { value: "right" } });
    fireEvent.click(screen.getByLabelText("Settings middle point"));
    fireEvent.click(screen.getByLabelText("Settings price labels"));
    fireEvent.change(screen.getByLabelText("Settings stats"), { target: { value: "full" } });
    fireEvent.click(screen.getByLabelText("Settings always show stats"));

    // Text tab: Font size, Bold, Italic, multiline text, alignment
    fireEvent.click(screen.getByRole("tab", { name: "Text" }));
    fireEvent.change(screen.getByLabelText("Settings font size"), { target: { value: "14" } });
    fireEvent.click(screen.getByRole("button", { name: "Settings bold" }));
    fireEvent.click(screen.getByRole("button", { name: "Settings italic" }));
    fireEvent.change(screen.getByLabelText("Settings label"), { target: { value: "Major HH" } });
    fireEvent.change(screen.getByLabelText("Settings text horizontal alignment"), {
      target: { value: "right" },
    });

    // Coordinates tab: tick-snapped price
    fireEvent.click(screen.getByRole("tab", { name: "Coordinates" }));
    fireEvent.change(screen.getByLabelText("Price start"), { target: { value: "5001.14" } });

    fireEvent.click(screen.getByRole("button", { name: "Ok" }));

    expect(onSave).toHaveBeenCalledWith({
      coordinates: {
        anchors: [
          { role: "start", time: 1700000000, price: 5001.25 },
          { role: "end", time: 1700000300, price: 5010 },
        ],
      },
      style: expect.objectContaining({
        color: "#38bdf8",
        lineWidth: 4,
        lineStyle: "dotted",
        rightEnd: "arrow",
        fontSize: 14,
        fontBold: true,
        fontItalic: true,
        textHAlign: "right",
      }),
      metadata: expect.objectContaining({
        label: "Major HH",
        extend: "right",
        showMiddlePoint: true,
        showPriceLabels: true,
        statsMode: "full",
        alwaysShowStats: true,
      }),
    });
  });

  it("renders Rectangle Style controls (Extend, Border, Middle line, Background) and submits cleanly", () => {
    /**
     * Contract: Rectangle settings expose Extend, Border, Middle line (checkbox + style picker),
     * and Background (checkbox + fill picker) plus Inside text alignment.
     * Defect caught: Rectangle lacking Middle line or Background/Border toggles.
     */
    const onSave = vi.fn();
    render(
      <DrawingSettingsDialog
        drawing={makeDrawing({ id: "rect-dlg-1", type: "rectangle" })}
        tickSize={0.25}
        mutating={false}
        onSave={onSave}
        onClose={vi.fn()}
      />,
    );

    fireEvent.change(screen.getByLabelText("Settings extend"), { target: { value: "both" } });
    fireEvent.click(screen.getByLabelText("Settings middle line enabled"));
    fireEvent.click(screen.getByRole("button", { name: "Ok" }));

    expect(onSave).toHaveBeenCalledWith(
      expect.objectContaining({
        style: expect.objectContaining({
          borderEnabled: true,
          showMiddleLine: true,
          showBackground: true,
        }),
        metadata: expect.objectContaining({
          extend: "both",
        }),
      }),
    );
  });

  it("saves, applies, resets to default, and deletes named drawing templates from toolbar and settings dialog", () => {
    /**
     * Contract: Both DrawingObjectToolbar (⊞) and DrawingSettingsDialog (Template ▾) allow
     * saving named templates, applying saved templates, applying default template, and deleting templates.
     * Defect caught: Template menus missing actions or leaking mismatched drawing_type templates.
     */
    const savedTrendlineTpl = {
      id: "tpl-tl-1",
      name: "PSH_D",
      drawing_type: "trendline" as const,
      style: { color: "#ef4444", lineWidth: 3, lineStyle: "dashed" },
      metadata: { label: "PSH_D" },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const otherTypeTpl = {
      id: "tpl-ob-1",
      name: "OB_H4",
      drawing_type: "order_block" as const,
      style: { color: "#22c55e" },
      metadata: { extend_right: true },
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const onSaveTemplate = vi.fn();
    const onApplyTemplate = vi.fn();
    const onApplyDefaultTemplate = vi.fn();
    const onDeleteTemplate = vi.fn();

    render(
      <DrawingObjectToolbar
        drawing={makeDrawing()}
        scope={scope}
        mutating={false}
        templates={[savedTrendlineTpl, otherTypeTpl]}
        onSaveTemplate={onSaveTemplate}
        onApplyTemplate={onApplyTemplate}
        onApplyDefaultTemplate={onApplyDefaultTemplate}
        onDeleteTemplate={onDeleteTemplate}
        onUpdateStyle={vi.fn()}
        onUpdateMetadata={vi.fn()}
        onToggleLock={vi.fn()}
        onDelete={vi.fn()}
        onOpenSettings={vi.fn()}
        onToggleMoreMenu={vi.fn()}
      />,
    );

    // Toolbar template popover filters by drawing.type ("trendline")
    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    expect(screen.getByRole("menuitem", { name: "PSH_D" })).toBeTruthy();
    expect(screen.queryByRole("menuitem", { name: "OB_H4" })).toBeNull();

    // Save As...
    fireEvent.click(screen.getByRole("menuitem", { name: "Save Drawing Template As..." }));
    fireEvent.change(screen.getByLabelText("Template name"), { target: { value: "SMT" } });
    fireEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(onSaveTemplate).toHaveBeenCalledWith("SMT");

    // Apply saved template
    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    fireEvent.click(screen.getByRole("menuitem", { name: "PSH_D" }));
    expect(onApplyTemplate).toHaveBeenCalledWith(savedTrendlineTpl);

    // Apply default & delete saved template
    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    fireEvent.click(screen.getByRole("menuitem", { name: "Apply Default Drawing Template" }));
    expect(onApplyDefaultTemplate).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete template PSH_D" }));
    expect(onDeleteTemplate).toHaveBeenCalledWith("tpl-tl-1");

    cleanup();

    // Settings dialog Template ▾ applies template values directly to form before Ok
    const onSaveSettings = vi.fn();
    const onSaveTemplatePayload = vi.fn();
    render(
      <DrawingSettingsDialog
        drawing={makeDrawing()}
        tickSize={0.25}
        mutating={false}
        templates={[savedTrendlineTpl]}
        onSaveTemplatePayload={onSaveTemplatePayload}
        onSave={onSaveSettings}
        onClose={vi.fn()}
      />,
    );

    fireEvent.click(screen.getByRole("button", { name: "Settings template" }));
    fireEvent.click(screen.getByRole("menuitem", { name: "PSH_D" }));
    fireEvent.click(screen.getByRole("button", { name: "Ok" }));

    expect(onSaveSettings).toHaveBeenCalledWith(
      expect.objectContaining({
        style: expect.objectContaining({
          color: "#ef4444",
          lineWidth: 3,
          lineStyle: "dashed",
        }),
        metadata: expect.objectContaining({ label: "PSH_D" }),
      }),
    );
  });

  it("renders TradingView Long Position Inputs/Style/Visibility dialog with Ticks<->Price sync and draggable header", () => {
    /**
     * Contract: Position drawings open with Inputs/Style/Visibility tabs, sync Profit/Stop Ticks
     * with prices, allow Stop/Target colors + compact stats toggles, and drag smoothly via header.
     * Defect caught: Broken Position Inputs/Style layout or non-draggable clipped palette.
     */
    const longPos = makeDrawing({
      id: "long-dlg-1",
      type: "long_position",
      coordinates: {
        anchors: [
          { role: "entry", time: 1700000000, price: 5000 },
          { role: "target", time: 1700000300, price: 5010 },
          { role: "stop", time: 1700000300, price: 4995 },
        ],
      },
    });
    const onSave = vi.fn();
    render(
      <DrawingSettingsDialog
        drawing={longPos}
        tickSize={0.25}
        mutating={false}
        onSave={onSave}
        onClose={vi.fn()}
      />,
    );

    const dialog = screen.getByRole("dialog", { name: "Drawing settings" }) as HTMLElement;
    expect(screen.getByRole("tab", { name: "Inputs" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "Style" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "Visibility" })).toBeTruthy();

    // Drag header to reposition fixed viewport palette
    const header = dialog.querySelector(".drawing-settings-dialog__header") as HTMLElement;
    const initLeft = Number.parseFloat(dialog.style.left || "0");
    fireEvent.pointerDown(header, { clientX: 200, clientY: 100, button: 0, pointerId: 9 });
    fireEvent.pointerMove(window, { clientX: 260, clientY: 140, pointerId: 9 });
    fireEvent.pointerUp(window, { clientX: 260, clientY: 140, pointerId: 9 });
    expect(Number.parseFloat(dialog.style.left || "0")).toBe(initLeft + 60);

    // Edit Account size & Profit Ticks (80 ticks * 0.25 = +20 -> 5020.00)
    fireEvent.change(screen.getByLabelText("Account size"), { target: { value: "2500" } });
    fireEvent.change(screen.getByLabelText("Ticks", { selector: "#pos-profit-ticks" }), {
      target: { value: "80" },
    });
    expect((screen.getByLabelText("Price", { selector: "#pos-profit-price" }) as HTMLInputElement).value).toBe("5020.00");

    // Style tab: verify Stop/Target color pickers & Always show stats
    fireEvent.click(screen.getByRole("tab", { name: "Style" }));
    fireEvent.click(screen.getByLabelText("Settings always show stats"));
    fireEvent.click(screen.getByRole("button", { name: "Ok" }));

    expect(onSave).toHaveBeenCalledWith(
      expect.objectContaining({
        coordinates: {
          anchors: [
            { role: "entry", time: 1700000000, price: 5000 },
            { role: "target", time: 1700000300, price: 5020 },
            { role: "stop", time: 1700000300, price: 4995 },
          ],
        },
        metadata: expect.objectContaining({
          accountSize: 2500,
          alwaysShowStats: true,
        }),
      }),
    );
  });

  it("portals DrawingSettingsDialog color & template popovers into document.body and closes on capture-phase outside click or Escape", () => {
    /**
     * Contract: DrawingSettingsDialog color pickers and Template ▾ popover render via
     * AnchoredPortalPopover into document.body (outside scrollable dialog panels), auto-close
     * on capture-phase pointerdown/mousedown anywhere outside (even inside the parent dialog
     * which calls stopPropagation), and dismiss only the open palette on Escape without closing
     * the parent settings dialog.
     * Defect caught: Color/template popovers clipped inside scrollable panels or ignoring outside clicks.
     */
    const onClose = vi.fn();
    const windowEscapeListener = vi.fn((e: KeyboardEvent) => {
      if (e.key === "Escape") {
        onClose();
      }
    });
    window.addEventListener("keydown", windowEscapeListener);

    try {
      render(
        <DrawingSettingsDialog
          drawing={makeDrawing({ id: "rect-portal-1", type: "rectangle" })}
          tickSize={0.25}
          mutating={false}
          onSave={vi.fn()}
          onClose={onClose}
        />,
      );

      const dialog = screen.getByRole("dialog", { name: "Drawing settings" });
      const panel = dialog.querySelector(".drawing-settings-dialog__panel") as HTMLElement;

      // 1. Color picker portals to document.body and closes on click inside parent dialog (stopPropagation)
      fireEvent.click(screen.getByRole("button", { name: "Settings border style picker" }));
      const palette = screen.getByRole("dialog", { name: "Settings border style picker palette" });
      expect(palette.parentElement).toBe(document.body);
      expect(panel.contains(palette)).toBe(false);
      expect(dialog.contains(palette)).toBe(false);

      fireEvent.pointerDown(dialog.querySelector(".drawing-settings-dialog__header")!);
      expect(screen.queryByRole("dialog", { name: "Settings border style picker palette" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();

      // 2. Escape closes active color picker without bubbling to parent Escape handler
      fireEvent.click(screen.getByRole("button", { name: "Settings background style picker" }));
      expect(screen.getByRole("dialog", { name: "Settings background style picker palette" })).toBeTruthy();
      fireEvent.keyDown(window, { key: "Escape" });
      expect(screen.queryByRole("dialog", { name: "Settings background style picker palette" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();

      // 3. Footer Template ▾ popover portals to document.body and closes on outside mouseDown
      fireEvent.click(screen.getByRole("button", { name: "Settings template" }));
      const tplDialog = screen.getByRole("dialog", { name: "Drawing templates" });
      expect(tplDialog.parentElement).toBe(document.body);
      expect(dialog.contains(tplDialog)).toBe(false);

      fireEvent.mouseDown(dialog.querySelector(".drawing-settings-dialog__header")!);
      expect(screen.queryByRole("dialog", { name: "Drawing templates" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();
    } finally {
      window.removeEventListener("keydown", windowEscapeListener);
    }
  });

  it("portals DrawingObjectToolbar popovers into document.body and closes them on outside pointerdown/mousedown", () => {
    /**
     * Contract: All DrawingObjectToolbar popovers render into document.body via AnchoredPortalPopover
     * and auto-close when pointerdown or mousedown occurs outside both the popover and its trigger.
     * Defect caught: Toolbar popovers left open on outside clicks or clipped by toolbar overflow.
     */
    render(
      <DrawingObjectToolbar
        drawing={makeDrawing({ id: "rect-tb-1", type: "rectangle" })}
        scope={scope}
        mutating={false}
        onUpdateStyle={vi.fn()}
        onUpdateMetadata={vi.fn()}
        onToggleLock={vi.fn()}
        onDelete={vi.fn()}
        onOpenSettings={vi.fn()}
        onToggleMoreMenu={vi.fn()}
      />,
    );

    const toolbar = screen.getByRole("toolbar", { name: "Selected drawing toolbar" });
    const cases: Array<{ btn: string; dialog: string; event: "pointerDown" | "mouseDown" }> = [
      { btn: "Drawing templates", dialog: "Drawing templates picker", event: "pointerDown" },
      { btn: "Line color", dialog: "Line color picker", event: "mouseDown" },
      { btn: "Fill color", dialog: "Fill color picker", event: "pointerDown" },
      { btn: "Text label", dialog: "Text label editor", event: "mouseDown" },
      { btn: "Line width", dialog: "Line width picker", event: "pointerDown" },
      { btn: "Line style", dialog: "Line style picker", event: "mouseDown" },
    ];

    for (const item of cases) {
      fireEvent.click(screen.getByRole("button", { name: item.btn }));
      const pop = screen.getByRole("dialog", { name: item.dialog });
      expect(pop.parentElement).toBe(document.body);
      expect(toolbar.contains(pop)).toBe(false);

      fireEvent[item.event](document.body);
      expect(screen.queryByRole("dialog", { name: item.dialog })).toBeNull();
    }
  });

  it("flips AnchoredPortalPopover vertically and clamps within viewport bounds when anchor sits near bottom-right", () => {
    /**
     * Contract: AnchoredPortalPopover flips bottom-* to top-* when below-anchor space overflows
     * and above-anchor space is larger, and clamps top/left within [8, innerSize - size - 8].
     * Defect caught: Floating palette clipping past bottom or right viewport edge.
     */
    const origInnerW = window.innerWidth;
    const origInnerH = window.innerHeight;
    Object.defineProperty(window, "innerWidth", { value: 400, configurable: true });
    Object.defineProperty(window, "innerHeight", { value: 300, configurable: true });

    const origGetRect = HTMLElement.prototype.getBoundingClientRect;
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      if (this.getAttribute("aria-label") === "Line color") {
        return { top: 260, bottom: 288, left: 320, right: 360, width: 40, height: 28, x: 320, y: 260, toJSON: () => ({}) } as DOMRect;
      }
      if (this.getAttribute("aria-label") === "Line color picker") {
        return { top: 0, bottom: 120, left: 0, right: 160, width: 160, height: 120, x: 0, y: 0, toJSON: () => ({}) } as DOMRect;
      }
      return origGetRect.call(this);
    });

    try {
      render(
        <DrawingObjectToolbar
          drawing={makeDrawing()}
          scope={scope}
          mutating={false}
          onUpdateStyle={vi.fn()}
          onUpdateMetadata={vi.fn()}
          onToggleLock={vi.fn()}
          onDelete={vi.fn()}
          onOpenSettings={vi.fn()}
          onToggleMoreMenu={vi.fn()}
        />,
      );

      fireEvent.click(screen.getByRole("button", { name: "Line color" }));
      const pop = screen.getByRole("dialog", { name: "Line color picker" }) as HTMLElement;
      // spaceBelow = 300 - 288 - 6 - 8 = -2; spaceAbove = 260 - 6 - 8 = 246 -> flips top: 260 - 120 - 6 = 134px
      // rawLeft = 320, maxLeft = 400 - 160 - 8 = 232px -> clamped to 232px
      expect(pop.style.position).toBe("fixed");
      expect(pop.style.zIndex).toBe("1200");
      expect(pop.style.top).toBe("134px");
      expect(pop.style.left).toBe("232px");
    } finally {
      vi.restoreAllMocks();
      Object.defineProperty(window, "innerWidth", { value: origInnerW, configurable: true });
      Object.defineProperty(window, "innerHeight", { value: origInnerH, configurable: true });
    }
  });

  it("toggles per-template default star (★/☆) in DrawingObjectToolbar, DrawingContextMenu, and DrawingSettingsDialog without closing the menu", () => {
    /**
     * Contract: DrawingTemplateMenu renders a star toggle (★ when is_default=true, ☆ otherwise)
     * with aria-pressed and accessible labels, wires onSetDefaultTemplate across Toolbar,
     * ContextMenu, and SettingsDialog, and keeps the menu open on star click.
     * Defect caught: Missing star button, inverted toggle state, or closing the menu on toggle.
     */
    const defaultTpl = {
      id: "tpl-tl-default",
      name: "PSH_D",
      drawing_type: "trendline" as const,
      style: { color: "#ef4444" },
      metadata: { label: "PSH_D" },
      is_default: true,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const nonDefaultTpl = {
      id: "tpl-tl-alt",
      name: "NY_Low",
      drawing_type: "trendline" as const,
      style: { color: "#22c55e" },
      metadata: { label: "NY_Low" },
      is_default: false,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    const onSetDefaultTemplate = vi.fn();
    render(
      <DrawingObjectToolbar
        drawing={makeDrawing()}
        scope={scope}
        mutating={false}
        templates={[defaultTpl, nonDefaultTpl]}
        onSetDefaultTemplate={onSetDefaultTemplate}
        onUpdateStyle={vi.fn()}
        onUpdateMetadata={vi.fn()}
        onToggleLock={vi.fn()}
        onDelete={vi.fn()}
        onOpenSettings={vi.fn()}
        onToggleMoreMenu={vi.fn()}
      />,
    );

    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    const activeStar = screen.getByRole("button", { name: "Unset default template PSH_D" });
    const inactiveStar = screen.getByRole("button", { name: "Set template NY_Low as default" });
    expect(activeStar.textContent).toBe("★");
    expect(activeStar.getAttribute("aria-pressed")).toBe("true");
    expect(activeStar.className).toContain("drawing-template-row__default--active");
    expect(inactiveStar.textContent).toBe("☆");
    expect(inactiveStar.getAttribute("aria-pressed")).toBe("false");

    // Clicking star dispatches toggle and keeps templates popover open
    fireEvent.click(inactiveStar);
    expect(onSetDefaultTemplate).toHaveBeenCalledWith("tpl-tl-alt", true);
    expect(screen.getByRole("dialog", { name: "Drawing templates picker" })).toBeTruthy();

    fireEvent.click(activeStar);
    expect(onSetDefaultTemplate).toHaveBeenCalledWith("tpl-tl-default", false);
    cleanup();

    // Context menu wiring keeps context menu open on star click
    const onContextClose = vi.fn();
    const onContextSetDefault = vi.fn();
    render(
      <DrawingContextMenu
        drawing={makeDrawing()}
        allDrawings={[makeDrawing()]}
        templates={[defaultTpl, nonDefaultTpl]}
        position={{ x: 120, y: 120 }}
        containerSize={{ width: 600, height: 400 }}
        mutating={false}
        onBringToFront={vi.fn()}
        onSendToBack={vi.fn()}
        onClone={vi.fn()}
        onToggleLock={vi.fn()}
        onToggleHide={vi.fn()}
        onSelectDrawing={vi.fn()}
        onSetDefaultTemplate={onContextSetDefault}
        onRemove={vi.fn()}
        onOpenSettings={vi.fn()}
        onClose={onContextClose}
      />,
    );
    fireEvent.click(screen.getByRole("menuitem", { name: /Template/ }));
    fireEvent.click(screen.getByRole("button", { name: "Set template NY_Low as default" }));
    expect(onContextSetDefault).toHaveBeenCalledWith("tpl-tl-alt", true);
    expect(onContextClose).not.toHaveBeenCalled();
    cleanup();

    // Settings dialog wiring keeps template menu open on star click
    const onSettingsSetDefault = vi.fn();
    render(
      <DrawingSettingsDialog
        drawing={makeDrawing()}
        tickSize={0.25}
        mutating={false}
        templates={[defaultTpl, nonDefaultTpl]}
        onSetDefaultTemplate={onSettingsSetDefault}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Settings template" }));
    fireEvent.click(screen.getByRole("button", { name: "Unset default template PSH_D" }));
    expect(onSettingsSetDefault).toHaveBeenCalledWith("tpl-tl-default", false);
    expect(screen.getByRole("dialog", { name: "Drawing templates" })).toBeTruthy();
    cleanup();

    // Stateful wrapper verifies visual star flip (☆ -> ★) and single-default update while menu stays open
    function StatefulToolbarWrapper() {
      const [tpls, setTpls] = useState<DrawingTemplateRecord[]>([defaultTpl, nonDefaultTpl]);
      return (
        <DrawingObjectToolbar
          drawing={makeDrawing()}
          scope={scope}
          mutating={false}
          templates={tpls}
          onSetDefaultTemplate={(templateId, nextDefault) => {
            setTpls((prev) =>
              prev.map((item) => {
                if (item.id === templateId) {
                  return { ...item, is_default: nextDefault };
                }
                if (nextDefault && item.drawing_type === "trendline") {
                  return { ...item, is_default: false };
                }
                return item;
              }),
            );
          }}
          onUpdateStyle={vi.fn()}
          onUpdateMetadata={vi.fn()}
          onToggleLock={vi.fn()}
          onDelete={vi.fn()}
          onOpenSettings={vi.fn()}
          onToggleMoreMenu={vi.fn()}
        />
      );
    }

    render(<StatefulToolbarWrapper />);
    fireEvent.click(screen.getByRole("button", { name: "Drawing templates" }));
    fireEvent.click(screen.getByRole("button", { name: "Set template NY_Low as default" }));

    expect(screen.getByRole("dialog", { name: "Drawing templates picker" })).toBeTruthy();
    const nyStarAfter = screen.getByRole("button", { name: "Unset default template NY_Low" });
    const pshStarAfter = screen.getByRole("button", { name: "Set template PSH_D as default" });
    expect(nyStarAfter.textContent).toBe("★");
    expect(nyStarAfter.getAttribute("aria-pressed")).toBe("true");
    expect(nyStarAfter.className).toContain("drawing-template-row__default--active");
    expect(pshStarAfter.textContent).toBe("☆");
    expect(pshStarAfter.getAttribute("aria-pressed")).toBe("false");
  });
});
