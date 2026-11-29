// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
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
});
