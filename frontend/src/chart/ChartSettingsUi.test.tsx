// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import type { UTCTimestamp } from "lightweight-charts";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AgentActiveIndicator, DrawingRecord } from "../api/types";
import { ChartContextMenu, ChartObjectTreePopover } from "./ChartContextMenu";
import { ChartSettingsDialog } from "./ChartSettingsDialog";
import {
  DEFAULT_CHART_SETTINGS,
  DEFAULT_DRAWING_SHORTCUTS,
  cloneChartSettings,
  formatChartTimestamp,
  formatKeyboardEventToShortcut,
  isMeasureShiftClickShortcut,
  matchesShortcutEvent,
  normalizeShortcutCombo,
  resolvePrecisionFormat,
  sanitizeChartSettings,
  useChartSettingsStore,
} from "./chartSettingsStore";

function makeDrawing(id: string): DrawingRecord {
  return {
    id,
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
  };
}

function makeIndicator(id: string, name: string): AgentActiveIndicator {
  return {
    indicator_id: id,
    name,
    tier: "rule_spec",
    spec_digest: "digest-1",
    confirmation_timing: "on_bar_close",
    repaint_allowed: false,
    applied_at_utc: 1700000000,
    computed_replay_cursor_time: null,
    outputs: {
      lines: [],
      markers: [],
      boxes: [],
    },
  };
}

describe("chartSettingsStore, ChartContextMenu, ChartObjectTreePopover, ChartSettingsDialog", () => {
  beforeEach(() => {
    useChartSettingsStore.getState().resetSettings();
  });

  afterEach(() => {
    cleanup();
    useChartSettingsStore.getState().resetSettings();
  });

  it("formats timestamps across timezones/formats and resolves precision cleanly", () => {
    const custom = cloneChartSettings(DEFAULT_CHART_SETTINGS);
    custom.symbol.timezone = "UTC";
    custom.scales.dateFormat = "dd-mmm-yy";
    custom.scales.dayOfWeekOnLabels = true;
    custom.scales.timeHoursFormat = "12h";
    custom.scales.showSeconds = true;

    const formatted = formatChartTimestamp(1700049600 as UTCTimestamp, custom); // 2023-11-15 12:00:00 UTC
    expect(formatted).toContain("Wed 15 Nov '23");
    expect(formatted).toContain("PM");

    expect(resolvePrecisionFormat("default", 0.25)).toEqual({
      type: "price",
      precision: 2,
      minMove: 0.25,
    });
    expect(resolvePrecisionFormat("1/1000", 0.25)).toEqual({
      type: "price",
      precision: 3,
      minMove: 0.001,
    });
  });

  it("manages in-memory chart settings templates without touching web storage", () => {
    const custom = cloneChartSettings(DEFAULT_CHART_SETTINGS);
    custom.canvas.backgroundColor1 = "#000000";
    const saved = useChartSettingsStore.getState().saveTemplate("Dark Pro", custom);
    expect(saved).not.toBeNull();
    expect(useChartSettingsStore.getState().templates).toHaveLength(1);
    expect(useChartSettingsStore.getState().templates[0]!.settings.canvas.backgroundColor1).toBe(
      "#000000",
    );

    useChartSettingsStore.getState().deleteTemplate(saved!.id);
    expect(useChartSettingsStore.getState().templates).toHaveLength(0);
  });

  it("renders ChartContextMenu items, enforces zero-count disabled states, and dispatches callbacks", () => {
    const onResetChartView = vi.fn();
    const onCopyPrice = vi.fn();
    const onToggleLockCursor = vi.fn();
    const onOpenObjectTree = vi.fn();
    const onRemoveAllDrawings = vi.fn();
    const onRemoveAllIndicators = vi.fn();
    const onToggleHideBarMarks = vi.fn();
    const onOpenSettings = vi.fn();
    const onClose = vi.fn();

    render(
      <ChartContextMenu
        position={{ x: 100, y: 120 }}
        containerSize={{ width: 800, height: 600 }}
        clickedPrice={5012.5}
        pricePrecision={2}
        drawingsCount={3}
        indicatorsCount={0}
        verticalCursorLocked={true}
        hideBarMarks={false}
        onResetChartView={onResetChartView}
        onCopyPrice={onCopyPrice}
        onToggleLockCursor={onToggleLockCursor}
        onOpenObjectTree={onOpenObjectTree}
        onRemoveAllDrawings={onRemoveAllDrawings}
        onRemoveAllIndicators={onRemoveAllIndicators}
        onToggleHideBarMarks={onToggleHideBarMarks}
        onOpenSettings={onOpenSettings}
        onClose={onClose}
      />,
    );

    expect(screen.getByRole("menuitem", { name: /Copy price 5012\.50/ })).toBeTruthy();
    const lockCursorItem = screen.getByRole("menuitemcheckbox", {
      name: /Lock vertical cursor line by time/,
    });
    expect(lockCursorItem.getAttribute("aria-checked")).toBe("true");
    expect(lockCursorItem.textContent).toContain("✓");
    const removeIndBtn = screen.getByRole("menuitem", {
      name: "Remove 0 indicators",
    }) as HTMLButtonElement;
    expect(removeIndBtn.disabled).toBe(true);

    act(() => {
      fireEvent.click(screen.getByRole("menuitem", { name: /Copy price 5012\.50/ }));
    });
    expect(onCopyPrice).toHaveBeenCalledWith(5012.5);
    expect(onClose).toHaveBeenCalledTimes(1);

    act(() => {
      fireEvent.click(screen.getByRole("menuitem", { name: "Remove 3 drawings" }));
      fireEvent.click(screen.getByRole("menuitem", { name: "Settings..." }));
    });
    expect(onRemoveAllDrawings).toHaveBeenCalledTimes(1);
    expect(onOpenSettings).toHaveBeenCalledTimes(1);
  });

  it("renders ChartObjectTreePopover with drawings and indicators and triggers actions", () => {
    const d1 = makeDrawing("d-1");
    const ind1 = makeIndicator("ind-1", "EMA (20)");
    const onSelectDrawing = vi.fn();
    const onToggleHideDrawing = vi.fn();
    const onDeleteDrawing = vi.fn();
    const onRemoveIndicator = vi.fn();

    render(
      <ChartObjectTreePopover
        drawings={[d1]}
        selectedDrawingId={null}
        indicators={[ind1]}
        onSelectDrawing={onSelectDrawing}
        onToggleHideDrawing={onToggleHideDrawing}
        onDeleteDrawing={onDeleteDrawing}
        onRemoveIndicator={onRemoveIndicator}
        onClose={vi.fn()}
      />,
    );

    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Remove indicator EMA (20)" }));
      fireEvent.click(screen.getByRole("button", { name: "trendline · 5000" }));
      fireEvent.click(screen.getByRole("button", { name: "Hide trendline · 5000" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete trendline · 5000" }));
    });

    expect(onRemoveIndicator).toHaveBeenCalledWith("ind-1");
    expect(onSelectDrawing).toHaveBeenCalledWith("d-1");
    expect(onToggleHideDrawing).toHaveBeenCalledWith(d1);
    expect(onDeleteDrawing).toHaveBeenCalledWith("d-1");
  });

  it("switches across all 4 tabs in ChartSettingsDialog, saves on Ok, and supports templates", () => {
    const onSave = vi.fn();
    const onSaveTemplate = vi.fn();
    const onDeleteTemplate = vi.fn();
    const onClose = vi.fn();

    render(
      <ChartSettingsDialog
        settings={DEFAULT_CHART_SETTINGS}
        templates={[]}
        onSave={onSave}
        onSaveTemplate={onSaveTemplate}
        onDeleteTemplate={onDeleteTemplate}
        onClose={onClose}
      />,
    );

    // Tab 1: Symbol
    act(() => {
      fireEvent.click(screen.getByLabelText("Color bars based on previous close"));
      fireEvent.change(screen.getByLabelText("Precision"), { target: { value: "1/1000" } });
    });

    // Tab 2: Status line
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Status line" }));
    });
    act(() => {
      fireEvent.click(screen.getByLabelText("Bar change values"));
    });

    // Tab 3: Scales and lines
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Scales and lines" }));
    });
    act(() => {
      fireEvent.click(screen.getByLabelText("Invert scale"));
      fireEvent.change(screen.getByLabelText("Scales placement"), { target: { value: "both" } });
    });

    // Tab 4: Canvas
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Canvas" }));
    });
    act(() => {
      fireEvent.click(screen.getByLabelText("Watermark"));
      fireEvent.change(screen.getByLabelText("Right margin bars"), { target: { value: "15" } });
    });

    // Save template via footer popover
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: /Template/i }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Save Template As..." }));
    });
    act(() => {
      fireEvent.change(screen.getByLabelText("Chart template name"), {
        target: { value: "Tape Setup" },
      });
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Save" }));
    });
    expect(onSaveTemplate).toHaveBeenCalledTimes(1);
    expect(onSaveTemplate.mock.calls[0]![0]).toBe("Tape Setup");

    // Submit Ok
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    });

    expect(onSave).toHaveBeenCalledTimes(1);
    const saved = onSave.mock.calls[0]![0];
    expect(saved.symbol.colorBarsOnPrevClose).toBe(true);
    expect(saved.symbol.precision).toBe("1/1000");
    expect(saved.statusLine.showBarChange).toBe(true);
    expect(saved.scales.invertScale).toBe(true);
    expect(saved.scales.scalesPlacement).toBe("both");
    expect(saved.canvas.watermarkVisible).toBe(true);
    expect(saved.canvas.marginRightBars).toBe(15);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("hydrates chart settings, templates, custom timeframes, and flags from server and persists mutations when hydrated", async () => {
    /**
     * Contract: chartSettingsStore hydrates persisted preferences & templates from /api/chart-settings,
     * syncs subsequent updates/templates/custom intervals back to backend while hydrated, and resets
     * cleanly on logout without wiping server data.
     * Defect caught: Chart settings, templates, or custom intervals lost on reload/logout hydration.
     */
    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Response(
          JSON.stringify({
            settings: {
              canvas: { watermarkVisible: true, watermarkColor: "#475569" },
            },
            custom_timeframes: ["7h"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            templates: [
              {
                id: "chart-tpl-1",
                name: "Saved Dark",
                settings: { symbol: { precision: "1/100" } },
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: ["7h", "90m"],
            crosshair_magnet_locked: true,
            hide_bar_marks: true,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings/templates" && method === "POST") {
        return new Response(
          JSON.stringify({
            template: { id: "chart-tpl-server-2", name: "Tape", settings: {} },
            templates: [
              { id: "chart-tpl-1", name: "Saved Dark", settings: { symbol: { precision: "1/100" } } },
              { id: "chart-tpl-server-2", name: "Tape", settings: {} },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url.startsWith("/api/chart-settings/templates/") && method === "DELETE") {
        return new Response(
          JSON.stringify({
            deleted: true,
            templates: [{ id: "chart-tpl-1", name: "Saved Dark", settings: {} }],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    useChartSettingsStore.getState().reset();
    expect(useChartSettingsStore.getState().hydrated).toBe(false);

    await useChartSettingsStore.getState().hydrateFromServer();
    const hydrated = useChartSettingsStore.getState();
    expect(hydrated.hydrated).toBe(true);
    expect(hydrated.settings.canvas.watermarkVisible).toBe(true);
    expect(hydrated.settings.canvas.watermarkColor).toBe("#475569");
    expect(hydrated.customTimeframes).toEqual(["7h"]);
    expect(hydrated.crosshairMagnetLocked).toBe(true);
    expect(hydrated.hideBarMarks).toBe(true);
    expect(hydrated.templates).toHaveLength(1);
    expect(hydrated.templates[0]!.settings.symbol.precision).toBe("1/100");

    // Mutating custom timeframe, settings, and templates triggers persistence calls
    expect(useChartSettingsStore.getState().addCustomTimeframe("90m")).toBe(true);
    useChartSettingsStore.getState().saveTemplate("Tape", hydrated.settings);
    await Promise.resolve();
    await Promise.resolve();

    expect(
      fetchMock.mock.calls.some(
        ([u, i]) => u === "/api/chart-settings" && i?.method === "PUT",
      ),
    ).toBe(true);
    expect(
      fetchMock.mock.calls.some(
        ([u, i]) => u === "/api/chart-settings/templates" && i?.method === "POST",
      ),
    ).toBe(true);

    useChartSettingsStore.getState().deleteTemplate("chart-tpl-server-2");
    await Promise.resolve();
    expect(
      fetchMock.mock.calls.some(
        ([u, i]) =>
          typeof u === "string" &&
          u.startsWith("/api/chart-settings/templates/") &&
          i?.method === "DELETE",
      ),
    ).toBe(true);

    // Logout reset restores unhydrated defaults cleanly
    useChartSettingsStore.getState().reset();
    expect(useChartSettingsStore.getState().hydrated).toBe(false);
    expect(useChartSettingsStore.getState().customTimeframes).toEqual([]);
    expect(useChartSettingsStore.getState().templates).toEqual([]);
  });

  it("portals ChartSettingsDialog color & template popovers into document.body and closes on capture-phase outside click or Escape", () => {
    /**
     * Contract: ChartSettingsDialog color pickers and Template ▾ menu render into document.body
     * via AnchoredPortalPopover, auto-close on capture-phase pointerdown/mousedown even inside the
     * parent dialog (which calls stopPropagation), and dismiss only the palette on Escape without
     * closing the parent dialog.
     * Defect caught: Color/template popovers clipped inside .chart-settings-dialog__content or
     * ignoring outside clicks / closing parent dialog on Escape.
     */
    const onClose = vi.fn();
    const parentWindowEscape = vi.fn((e: KeyboardEvent) => {
      if (e.key === "Escape") {
        onClose();
      }
    });
    window.addEventListener("keydown", parentWindowEscape);

    try {
      render(
        <ChartSettingsDialog
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={vi.fn()}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );

      const dialog = screen.getByRole("dialog", { name: "Chart settings" });
      const content = dialog.querySelector(".chart-settings-dialog__content") as HTMLElement;

      // Color picker portals to document.body and closes on capture-phase pointerDown inside dialog
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Body up color" }));
      });
      const palette = screen.getByRole("dialog", { name: "Body up color" });
      expect(palette.parentElement).toBe(document.body);
      expect(content.contains(palette)).toBe(false);
      expect(dialog.contains(palette)).toBe(false);

      act(() => {
        fireEvent.pointerDown(screen.getByText("CANDLES"));
      });
      expect(screen.queryByRole("dialog", { name: "Body up color" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();

      // Escape closes active color palette and stops propagation so parent window listener stays idle
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Body down color" }));
      });
      expect(screen.getByRole("dialog", { name: "Body down color" })).toBeTruthy();
      act(() => {
        fireEvent.keyDown(window, { key: "Escape" });
      });
      expect(screen.queryByRole("dialog", { name: "Body down color" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();

      // Footer Template ▾ portals to document.body and closes on outside mouseDown
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: /Template/i }));
      });
      const tplDialog = screen.getByRole("dialog", { name: "Chart templates" });
      expect(tplDialog.parentElement).toBe(document.body);
      expect(dialog.contains(tplDialog)).toBe(false);

      act(() => {
        fireEvent.mouseDown(screen.getByText("CANDLES"));
      });
      expect(screen.queryByRole("dialog", { name: "Chart templates" })).toBeNull();
      expect(onClose).not.toHaveBeenCalled();
    } finally {
      window.removeEventListener("keydown", parentWindowEscape);
    }
  });

  it("hydrates default shortcuts from legacy settings, preserves explicit empty unbindings, and validates shortcut helpers", async () => {
    /**
     * Contract: DEFAULT_DRAWING_SHORTCUTS provides all 10 exact defaults, sanitizeChartSettings
     * backwards-compatibly populates missing shortcuts from legacy payloads while preserving
     * explicit "" unbound entries and rejecting malformed combos, and pure shortcut helpers
     * normalize/format/match keyboard events and Shift+Click deterministically.
     * Defect caught: Legacy settings losing default shortcuts, explicit "" reverting to default,
     * Shift+KeyT failing to match, or Shift+Click firing as a keyboard event.
     */
    expect(DEFAULT_DRAWING_SHORTCUTS).toEqual({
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
    });

    // Legacy payload missing shortcuts entirely preserves symbol/canvas and hydrates all 10 defaults
    const legacySanitized = sanitizeChartSettings({
      symbol: { precision: "1/1000" },
      canvas: { watermarkVisible: true },
    });
    expect(legacySanitized.symbol.precision).toBe("1/1000");
    expect(legacySanitized.canvas.watermarkVisible).toBe(true);
    expect(legacySanitized.shortcuts).toEqual(DEFAULT_DRAWING_SHORTCUTS);

    // Partial/malformed shortcuts preserve explicit "" unbound and canonicalize valid overrides
    const partialSanitized = sanitizeChartSettings({
      shortcuts: {
        trendline: "shift+ctrl+q",
        ray: "",
        hline: "Escape",
        vline: 42,
        measure: "shift+click",
      },
    });
    expect(partialSanitized.shortcuts.trendline).toBe("Ctrl+Shift+Q");
    expect(partialSanitized.shortcuts.ray).toBe("");
    expect(partialSanitized.shortcuts.hline).toBe("Shift+H");
    expect(partialSanitized.shortcuts.vline).toBe("Shift+V");
    expect(partialSanitized.shortcuts.measure).toBe("Shift+Click");

    // Pure helpers (including reserved combos and prototype-safe key lookups)
    expect(normalizeShortcutCombo("alt+ctrl+shift+k", "fallback")).toBe("Ctrl+Alt+Shift+K");
    expect(normalizeShortcutCombo("Shift", "fallback")).toBe("fallback");
    expect(normalizeShortcutCombo("Enter", "fallback")).toBe("fallback");
    expect(normalizeShortcutCombo("Ctrl+Click", "fallback")).toBe("fallback");
    expect(normalizeShortcutCombo("", "fallback")).toBe("");
    expect(normalizeShortcutCombo("Delete", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Backspace", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Z", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Y", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Shift+Z", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Alt+R", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Alt+Shift+ArrowRight", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Alt+Z", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Alt+Y", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Ctrl+Alt+R", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("Shift+Delete", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("constructor", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("__proto__", "Shift+T")).toBe("Shift+T");
    expect(normalizeShortcutCombo("toString", "Shift+T")).toBe("Shift+T");

    expect(
      formatKeyboardEventToShortcut(new KeyboardEvent("keydown", { key: "Shift", shiftKey: true })),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(new KeyboardEvent("keydown", { key: "Escape" })),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(new KeyboardEvent("keydown", { key: "Delete" })),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(new KeyboardEvent("keydown", { key: "Backspace" })),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "z", ctrlKey: true, code: "KeyZ" }),
      ),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "z", ctrlKey: true, altKey: true, code: "KeyZ" }),
      ),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "y", ctrlKey: true, altKey: true, code: "KeyY" }),
      ),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "r", ctrlKey: true, altKey: true, code: "KeyR" }),
      ),
    ).toBeNull();
    // Dvorak layout: key='r' with Alt pressed is reserved even when physical code is KeyO
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "r", altKey: true, code: "KeyO" }),
      ),
    ).toBeNull();
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "!", shiftKey: true, code: "Digit1" }),
      ),
    ).toBe("Shift+1");
    expect(
      formatKeyboardEventToShortcut(
        new KeyboardEvent("keydown", { key: "t", shiftKey: true, code: "KeyT" }),
      ),
    ).toBe("Shift+T");

    const shiftT = new KeyboardEvent("keydown", { key: "T", shiftKey: true, code: "KeyT" });
    const ctrlShiftT = new KeyboardEvent("keydown", {
      key: "T",
      shiftKey: true,
      ctrlKey: true,
      code: "KeyT",
    });
    expect(matchesShortcutEvent(shiftT, "Shift+T")).toBe(true);
    expect(matchesShortcutEvent(ctrlShiftT, "Shift+T")).toBe(false);
    expect(matchesShortcutEvent(shiftT, "")).toBe(false);
    expect(
      matchesShortcutEvent(new KeyboardEvent("keydown", { key: "Click", shiftKey: true }), "Shift+Click"),
    ).toBe(false);

    expect(isMeasureShiftClickShortcut("Shift+Click")).toBe(true);
    expect(isMeasureShiftClickShortcut("shift+click")).toBe(true);
    expect(isMeasureShiftClickShortcut("Shift+Q")).toBe(false);
    expect(isMeasureShiftClickShortcut("")).toBe(false);

    // Round-trip persistence via /api/chart-settings without touching localStorage
    let persistedPayload: Record<string, unknown> | null = null;
    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Response(
          JSON.stringify({
            settings: persistedPayload ?? {
              shortcuts: {
                trendline: "Alt+T",
                ray: "",
              },
            },
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
        persistedPayload = body.settings;
        return new Response(
          JSON.stringify({
            settings: persistedPayload,
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    try {
      useChartSettingsStore.getState().reset();
      await useChartSettingsStore.getState().hydrateFromServer();
      expect(useChartSettingsStore.getState().settings.shortcuts.trendline).toBe("Alt+T");
      expect(useChartSettingsStore.getState().settings.shortcuts.ray).toBe("");
      expect(useChartSettingsStore.getState().settings.shortcuts.measure).toBe("Shift+Click");

      const updated = cloneChartSettings(useChartSettingsStore.getState().settings);
      updated.shortcuts.measure = "Shift+Q";
      updated.shortcuts.cursor = "";
      useChartSettingsStore.getState().updateSettings(updated);
      await Promise.resolve();
      await Promise.resolve();

      expect(persistedPayload).not.toBeNull();
      useChartSettingsStore.getState().reset();
      await useChartSettingsStore.getState().hydrateFromServer();
      expect(useChartSettingsStore.getState().settings.shortcuts.measure).toBe("Shift+Q");
      expect(useChartSettingsStore.getState().settings.shortcuts.cursor).toBe("");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("merges only locally-edited fields over server settings during in-flight hydrateFromServer and persists merged state", async () => {
    /**
     * Contract: When updateSettings is called while initial GET /api/chart-settings is in flight,
     * resolving the server response preserves untouched server-saved fields (precision, canvas colors,
     * watermarkVisible, unbound ray: "") while applying only the locally-edited fields (trendline: "Alt+T")
     * on top, and triggers PUT /api/chart-settings with the merged result.
     * Defect caught: In-flight hydrateFromServer race overwriting server settings with defaults or
     * dropping pre-hydrate user edits.
     */
    let resolveGet!: (res: Response) => void;
    const putPayloads: Array<Record<string, unknown>> = [];
    const flushMicrotasks = async () => {
      for (let i = 0; i < 8; i += 1) {
        await Promise.resolve();
      }
    };
    const fetchMock = vi.fn<typeof fetch>((input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        return new Promise<Response>((resolve) => {
          resolveGet = resolve;
        });
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
        putPayloads.push(body.settings);
        return Promise.resolve(
          new Response(
            JSON.stringify({
              settings: body.settings,
              custom_timeframes: [],
              crosshair_magnet_locked: false,
              hide_bar_marks: false,
              templates: [],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          ),
        );
      }
      return Promise.resolve(new Response("{}", { status: 404 }));
    });
    vi.stubGlobal("fetch", fetchMock);

    try {
      useChartSettingsStore.getState().reset();
      const hydratePromise = useChartSettingsStore.getState().hydrateFromServer();

      // Mutate ONLY shortcuts.trendline while GET is still pending
      const localEdit = cloneChartSettings(DEFAULT_CHART_SETTINGS);
      localEdit.shortcuts.trendline = "Alt+T";
      useChartSettingsStore.getState().updateSettings(localEdit);

      // Resolve GET with custom server settings across symbol, canvas, and shortcuts
      resolveGet(
        new Response(
          JSON.stringify({
            settings: {
              symbol: { precision: "1/1000" },
              canvas: { backgroundColor1: "#123abc", watermarkVisible: true },
              shortcuts: {
                trendline: "Shift+T",
                ray: "",
                measure: "Shift+Click",
              },
            },
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await hydratePromise;
      await flushMicrotasks();

      const finalSettings = useChartSettingsStore.getState().settings;
      expect(useChartSettingsStore.getState().hydrated).toBe(true);
      expect(finalSettings.symbol.precision).toBe("1/1000");
      expect(finalSettings.canvas.backgroundColor1).toBe("#123abc");
      expect(finalSettings.canvas.watermarkVisible).toBe(true);
      expect(finalSettings.shortcuts.ray).toBe("");
      expect(finalSettings.shortcuts.trendline).toBe("Alt+T");

      expect(putPayloads.length).toBeGreaterThanOrEqual(1);
      const lastPut = putPayloads[putPayloads.length - 1]!;
      expect(lastPut.symbol).toMatchObject({ precision: "1/1000" });
      expect(lastPut.canvas).toMatchObject({
        backgroundColor1: "#123abc",
        watermarkVisible: true,
      });
      expect(lastPut.shortcuts).toMatchObject({
        trendline: "Alt+T",
        ray: "",
      });

      // Pre-hydrate ray: "Alt+Q" colliding with server trendline: "Alt+Q" clears trendline to ""
      useChartSettingsStore.getState().reset();
      let resolveCollisionGet!: (res: Response) => void;
      fetchMock.mockImplementation((input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const method = init?.method ?? "GET";
        if (url === "/api/chart-settings" && method === "GET") {
          return new Promise<Response>((resolve) => {
            resolveCollisionGet = resolve;
          });
        }
        if (url === "/api/chart-settings" && method === "PUT") {
          const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
          return Promise.resolve(
            new Response(
              JSON.stringify({
                settings: body.settings,
                custom_timeframes: [],
                crosshair_magnet_locked: false,
                hide_bar_marks: false,
                templates: [],
              }),
              { status: 200, headers: { "Content-Type": "application/json" } },
            ),
          );
        }
        return Promise.resolve(new Response("{}", { status: 404 }));
      });
      const collisionHydrate = useChartSettingsStore.getState().hydrateFromServer();
      const collisionEdit = cloneChartSettings(DEFAULT_CHART_SETTINGS);
      collisionEdit.shortcuts.ray = "Alt+Q";
      useChartSettingsStore.getState().updateSettings(collisionEdit);
      resolveCollisionGet(
        new Response(
          JSON.stringify({
            settings: {
              shortcuts: {
                trendline: "Alt+Q",
                ray: "Shift+A",
              },
            },
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await collisionHydrate;
      await Promise.resolve();
      expect(useChartSettingsStore.getState().settings.shortcuts.ray).toBe("Alt+Q");
      expect(useChartSettingsStore.getState().settings.shortcuts.trendline).toBe("");

      // (a) Untouched Ok before GET resolves preserves server trendline: "Shift+Q" & measure: "" with 0 PUT calls
      useChartSettingsStore.getState().reset();
      let resolveNoopGet!: (res: Response) => void;
      const noopPutPayloads: Array<Record<string, unknown>> = [];
      fetchMock.mockImplementation((input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const method = init?.method ?? "GET";
        if (url === "/api/chart-settings" && method === "GET") {
          return new Promise<Response>((resolve) => {
            resolveNoopGet = resolve;
          });
        }
        if (url === "/api/chart-settings" && method === "PUT") {
          const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
          noopPutPayloads.push(body.settings);
          return Promise.resolve(
            new Response(
              JSON.stringify({
                settings: body.settings,
                custom_timeframes: [],
                crosshair_magnet_locked: false,
                hide_bar_marks: false,
                templates: [],
              }),
              { status: 200, headers: { "Content-Type": "application/json" } },
            ),
          );
        }
        return Promise.resolve(new Response("{}", { status: 404 }));
      });
      const noopHydrate = useChartSettingsStore.getState().hydrateFromServer();
      render(
        <ChartSettingsDialog
          settings={useChartSettingsStore.getState().settings}
          templates={[]}
          onSave={(next, opts) => useChartSettingsStore.getState().updateSettings(next, opts)}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={vi.fn()}
        />,
      );
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Ok" }));
      });
      resolveNoopGet(
        new Response(
          JSON.stringify({
            settings: {
              shortcuts: {
                trendline: "Shift+Q",
                measure: "",
              },
            },
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await noopHydrate;
      await Promise.resolve();
      expect(noopPutPayloads).toHaveLength(0);
      expect(useChartSettingsStore.getState().settings.shortcuts.trendline).toBe("Shift+Q");
      expect(useChartSettingsStore.getState().settings.shortcuts.measure).toBe("");
      cleanup();

      // (b) Assigning Shift+A to Trendline before GET (when default Ray was Shift+A) preserves server Ray: "Shift+Q"
      useChartSettingsStore.getState().reset();
      let resolveAutoClearGet!: (res: Response) => void;
      fetchMock.mockImplementation((input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const method = init?.method ?? "GET";
        if (url === "/api/chart-settings" && method === "GET") {
          return new Promise<Response>((resolve) => {
            resolveAutoClearGet = resolve;
          });
        }
        if (url === "/api/chart-settings" && method === "PUT") {
          const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
          return Promise.resolve(
            new Response(
              JSON.stringify({
                settings: body.settings,
                custom_timeframes: [],
                crosshair_magnet_locked: false,
                hide_bar_marks: false,
                templates: [],
              }),
              { status: 200, headers: { "Content-Type": "application/json" } },
            ),
          );
        }
        return Promise.resolve(new Response("{}", { status: 404 }));
      });
      const autoClearHydrate = useChartSettingsStore.getState().hydrateFromServer();
      render(
        <ChartSettingsDialog
          settings={useChartSettingsStore.getState().settings}
          templates={[]}
          onSave={(next, opts) => useChartSettingsStore.getState().updateSettings(next, opts)}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={vi.fn()}
        />,
      );
      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Shortcut key" }));
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Shortcut for Trendline" }));
      });
      act(() => {
        fireEvent.keyDown(window, { key: "A", shiftKey: true, code: "KeyA" });
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Ok" }));
      });
      resolveAutoClearGet(
        new Response(
          JSON.stringify({
            settings: {
              shortcuts: {
                ray: "Shift+Q",
              },
            },
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await autoClearHydrate;
      await Promise.resolve();
      expect(useChartSettingsStore.getState().settings.shortcuts.trendline).toBe("Shift+A");
      expect(useChartSettingsStore.getState().settings.shortcuts.ray).toBe("Shift+Q");

      // Sequential colliding pre-hydrate saves (Trendline=Shift+Q then Ray=Shift+Q) preserve the latest save (Ray=Shift+Q, Trendline="")
      useChartSettingsStore.getState().reset();
      let resolveSeqGet!: (res: Response) => void;
      const seqPutPayloads: Array<Record<string, unknown>> = [];
      fetchMock.mockImplementation((input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const method = init?.method ?? "GET";
        if (url === "/api/chart-settings" && method === "GET") {
          return new Promise<Response>((resolve) => {
            resolveSeqGet = resolve;
          });
        }
        if (url === "/api/chart-settings" && method === "PUT") {
          const body = JSON.parse(String(init?.body ?? "{}")) as { settings: Record<string, unknown> };
          seqPutPayloads.push(body.settings);
          return Promise.resolve(
            new Response(
              JSON.stringify({
                settings: body.settings,
                custom_timeframes: [],
                crosshair_magnet_locked: false,
                hide_bar_marks: false,
                templates: [],
              }),
              { status: 200, headers: { "Content-Type": "application/json" } },
            ),
          );
        }
        return Promise.resolve(new Response("{}", { status: 404 }));
      });
      const seqHydrate = useChartSettingsStore.getState().hydrateFromServer();
      const seqEdit1 = cloneChartSettings(DEFAULT_CHART_SETTINGS);
      seqEdit1.shortcuts.trendline = "Shift+Q";
      useChartSettingsStore.getState().updateSettings(seqEdit1, { touchedShortcuts: ["trendline"] });
      const seqEdit2 = cloneChartSettings(useChartSettingsStore.getState().settings);
      seqEdit2.shortcuts.ray = "Shift+Q";
      useChartSettingsStore.getState().updateSettings(seqEdit2, { touchedShortcuts: ["ray"] });
      resolveSeqGet(
        new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await seqHydrate;
      await Promise.resolve();
      await Promise.resolve();
      expect(useChartSettingsStore.getState().settings.shortcuts.ray).toBe("Shift+Q");
      expect(useChartSettingsStore.getState().settings.shortcuts.trendline).toBe("");
      expect(seqPutPayloads.length).toBeGreaterThanOrEqual(1);
      expect(seqPutPayloads[seqPutPayloads.length - 1]!.shortcuts).toMatchObject({
        ray: "Shift+Q",
        trendline: "",
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("rebases ChartSettingsDialog draft across consecutive settings updates without falsely carrying auto-deduplicated empty bindings", () => {
    /**
     * Contract: When ChartSettingsDialog is open and settings prop updates (once or consecutively),
     * untouched fields and shortcuts from the latest settings prop are preserved, and an auto-cleared
     * duplicate from an earlier update does not overwrite a non-colliding binding on a later update.
     * Defect caught: ChartSettingsDialog saving stale pre-GET defaults or carrying over auto-deduplicated
     * empty strings onto non-colliding updates.
     */
    const onSave = vi.fn();
    const initial = cloneChartSettings(DEFAULT_CHART_SETTINGS);
    const { rerender } = render(
      <ChartSettingsDialog
        settings={initial}
        templates={[]}
        onSave={onSave}
        onSaveTemplate={vi.fn()}
        onDeleteTemplate={vi.fn()}
        onClose={vi.fn()}
      />,
    );

    // User edits canvas.backgroundColor1 AND Trendline -> Alt+Q
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Canvas" }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Background color 1" }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Background color 1 #2962ff" }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Shortcut key" }));
    });
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Shortcut for Trendline" }));
    });
    act(() => {
      fireEvent.keyDown(window, { key: "Q", altKey: true, code: "KeyQ" });
    });

    // Update 1 sets Ray: "Alt+Q" (collides with Trendline) and Precision: "1/1000"
    const update1 = cloneChartSettings(DEFAULT_CHART_SETTINGS);
    update1.symbol.precision = "1/1000";
    update1.shortcuts.ray = "Alt+Q";
    rerender(
      <ChartSettingsDialog
        settings={update1}
        templates={[]}
        onSave={onSave}
        onSaveTemplate={vi.fn()}
        onDeleteTemplate={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(screen.getByRole("button", { name: "Shortcut for Ray" }).textContent).toBe("Unassigned");

    // (c) Update 2 sets Ray: "Alt+W" (no longer collides) -> Ray becomes "Alt+W" while Trendline stays "Alt+Q"
    const update2 = cloneChartSettings(DEFAULT_CHART_SETTINGS);
    update2.symbol.precision = "1/1000";
    update2.shortcuts.ray = "Alt+W";
    rerender(
      <ChartSettingsDialog
        settings={update2}
        templates={[]}
        onSave={onSave}
        onSaveTemplate={vi.fn()}
        onDeleteTemplate={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(screen.getByRole("button", { name: "Shortcut for Ray" }).textContent).toBe("Alt+W");
    expect(screen.getByRole("button", { name: "Shortcut for Trendline" }).textContent).toBe("Alt+Q");

    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    });
    expect(onSave).toHaveBeenCalledTimes(1);
    const saved = onSave.mock.calls[0]![0];
    expect(saved.canvas.backgroundColor1).toBe("#2962ff");
    expect(saved.symbol.precision).toBe("1/1000");
    expect(saved.shortcuts.ray).toBe("Alt+W");
    expect(saved.shortcuts.trendline).toBe("Alt+Q");
  });

  it("renders Shortcut key tab, records combos with duplicate reassignment and Escape guard, and saves/cancels cleanly", () => {
    /**
     * Contract: ChartSettingsDialog adds a 5th "Shortcut key" tab below "Canvas" showing all 10 tools,
     * records key combos while guarding Escape from closing the dialog, automatically clears duplicate
     * conflicts with an inline note, supports Clear / Shift+Click quick-assign / Reset shortcuts,
     * discards draft edits on Cancel, and persists on Ok.
     * Defect caught: Escape closing ChartSettingsDialog while recording, duplicate shortcuts silently
     * colliding, or Cancel/Ok failing to discard/persist draft.shortcuts.
     */
    const onSave = vi.fn();
    const onClose = vi.fn();
    const parentWindowEscape = vi.fn((e: KeyboardEvent) => {
      if (e.key === "Escape") {
        onClose();
      }
    });
    window.addEventListener("keydown", parentWindowEscape);

    try {
      const { rerender } = render(
        <ChartSettingsDialog
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={onSave}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );

      const tabs = screen.getAllByRole("tab").map((el) => el.textContent);
      expect(tabs).toEqual(["Symbol", "Status line", "Scales and lines", "Canvas", "Shortcut key"]);

      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Shortcut key" }));
      });

      // Recording Trendline then pressing Escape cancels recording WITHOUT closing dialog
      const trendBtn = screen.getByRole("button", { name: "Shortcut for Trendline" });
      expect(trendBtn.textContent).toBe("Shift+T");
      act(() => {
        fireEvent.click(trendBtn);
      });
      expect(trendBtn.textContent).toBe("Press keys...");
      expect(document.querySelector('[data-shortcut-recording="true"]')).not.toBeNull();

      act(() => {
        fireEvent.keyDown(window, { key: "Escape" });
      });
      expect(trendBtn.textContent).toBe("Shift+T");
      expect(document.querySelector('[data-shortcut-recording="true"]')).toBeNull();
      expect(onClose).not.toHaveBeenCalled();

      // Pressing a reserved shortcut while recording refuses assignment and shows notice
      act(() => {
        fireEvent.click(trendBtn);
      });
      act(() => {
        fireEvent.keyDown(window, { key: "Delete" });
      });
      expect(trendBtn.textContent).toBe("Press keys...");
      expect(screen.getByRole("status").textContent).toBe("Shortcut is reserved by the app");
      // Clicking blank area clears notice and stops recording
      act(() => {
        fireEvent.pointerDown(screen.getByText("DRAWING TOOLS"));
      });
      expect(screen.queryByRole("status")).toBeNull();
      expect(trendBtn.textContent).toBe("Shift+T");

      // Record duplicate Shift+A (currently bound to Ray) onto Trendline -> clears Ray + shows notice
      act(() => {
        fireEvent.click(trendBtn);
      });
      act(() => {
        fireEvent.keyDown(window, { key: "A", shiftKey: true, code: "KeyA" });
      });
      expect(trendBtn.textContent).toBe("Shift+A");
      expect(screen.getByRole("button", { name: "Shortcut for Ray" }).textContent).toBe("Unassigned");
      expect(screen.getByRole("status").textContent).toContain("Reassigned from Ray");

      // Clear Measure -> shows Shift+Click quick-assign button; clicking it restores Shift+Click
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Clear Measure shortcut" }));
      });
      const measureBtn = screen.getByRole("button", { name: "Shortcut for Measure" });
      expect(measureBtn.textContent).toBe("Unassigned");
      const quickBtn = screen.getByRole("button", { name: "Shift+Click" });
      act(() => {
        fireEvent.click(quickBtn);
      });
      expect(measureBtn.textContent).toBe("Shift+Click");

      // Cancel discards changes
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
      });
      expect(onSave).not.toHaveBeenCalled();
      expect(onClose).toHaveBeenCalledTimes(1);

      // Re-open, customize multiple tools, test Reset shortcuts restores all modified tools
      onClose.mockClear();
      rerender(
        <ChartSettingsDialog
          key="reopened"
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={onSave}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );
      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Shortcut key" }));
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Shortcut for Trendline" }));
      });
      act(() => {
        fireEvent.keyDown(window, { key: "Q", altKey: true, code: "KeyQ" });
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Shortcut for Ray" }));
      });
      act(() => {
        fireEvent.keyDown(window, { key: "W", altKey: true, code: "KeyW" });
      });
      expect(screen.getByRole("button", { name: "Shortcut for Trendline" }).textContent).toBe("Alt+Q");
      expect(screen.getByRole("button", { name: "Shortcut for Ray" }).textContent).toBe("Alt+W");

      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Reset shortcuts" }));
      });
      expect(screen.getByRole("button", { name: "Shortcut for Trendline" }).textContent).toBe("Shift+T");
      expect(screen.getByRole("button", { name: "Shortcut for Ray" }).textContent).toBe("Shift+A");

      // Apply duplicate reassignment (Shift+A -> Trendline, automatically clearing Ray) and persist on Ok
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Shortcut for Trendline" }));
      });
      act(() => {
        fireEvent.keyDown(window, { key: "A", shiftKey: true, code: "KeyA" });
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Shortcut for Measure" }));
      });
      act(() => {
        fireEvent.keyDown(window, { key: "M", altKey: true, code: "KeyM" });
      });
      act(() => {
        fireEvent.click(screen.getByRole("button", { name: "Ok" }));
      });

      expect(onSave).toHaveBeenCalledTimes(1);
      const savedSettings = onSave.mock.calls[0]![0];
      expect(savedSettings.shortcuts.measure).toBe("Alt+M");
      expect(savedSettings.shortcuts.trendline).toBe("Shift+A");
      expect(savedSettings.shortcuts.ray).toBe("");
    } finally {
      window.removeEventListener("keydown", parentWindowEscape);
    }
  });

  it("defaults showCountdown to true, sanitizes invalid values, and toggles Countdown to bar close", () => {
    /**
     * Contract (WP1 / DR-002): ChartSettings.scales.showCountdown defaults to true, non-boolean
     * values sanitize back to true, and ChartSettingsDialog toggles and saves showCountdown.
     * Defect caught: Missing showCountdown setting default/sanitization or unwired Scales checkbox.
     */
    expect(DEFAULT_CHART_SETTINGS.scales.showCountdown).toBe(true);
    expect(
      sanitizeChartSettings({
        scales: { showCountdown: "invalid" },
      }).scales.showCountdown,
    ).toBe(true);
    expect(
      sanitizeChartSettings({
        scales: { showCountdown: false },
      }).scales.showCountdown,
    ).toBe(false);

    const onSave = vi.fn();
    render(
      <ChartSettingsDialog
        settings={DEFAULT_CHART_SETTINGS}
        templates={[]}
        onSave={onSave}
        onSaveTemplate={vi.fn()}
        onDeleteTemplate={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    act(() => {
      fireEvent.click(screen.getByRole("tab", { name: "Scales and lines" }));
    });
    const checkbox = screen.getByRole("checkbox", {
      name: "Countdown to bar close",
    }) as HTMLInputElement;
    expect(checkbox.checked).toBe(true);
    act(() => {
      fireEvent.click(checkbox);
    });
    expect(checkbox.checked).toBe(false);
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    });
    expect(onSave).toHaveBeenCalledTimes(1);
    expect(onSave.mock.calls[0]![0].scales.showCountdown).toBe(false);
  });

  it("hydrates and persists trendMagicTableVisible/Position with pre-hydrate edit preservation and 3-option dialog selector", async () => {
    /**
     * Contract:
     * 1. hydrateFromServer hydrates trend_magic_table_visible (default true when absent) and
     *    trend_magic_table_position (default null when absent) and preserves pre-hydrate edits.
     * 2. ChartSettingsDialog Status line tab renders Trend Magic Table Position selector with
     *    Follow Indicator Default (null), Top Right ("top_right"), and Bottom Right ("bottom_right"),
     *    persisting overrides and null resets cleanly on Ok while ignoring changes on Cancel.
     * Defect caught: Lost Trend Magic table position/visibility on reload, pre-hydrate edit clobber,
     * or inability to override / reset back to indicator default (null).
     */
    const putPayloads: Array<Record<string, unknown>> = [];
    const flushMicrotasks = async () => {
      for (let i = 0; i < 8; i += 1) {
        await Promise.resolve();
      }
    };
    let resolveInFlightGet!: (res: Response) => void;
    let getMode: "legacy" | "deferred" = "legacy";
    const fetchMock = vi.fn<typeof fetch>(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";
      if (url === "/api/chart-settings" && method === "GET") {
        if (getMode === "deferred") {
          return new Promise<Response>((resolve) => {
            resolveInFlightGet = resolve;
          });
        }
        return new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url === "/api/chart-settings" && method === "PUT") {
        const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
        putPayloads.push(body);
        return new Response(
          JSON.stringify({
            ...body,
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response("{}", { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    try {
      // 1. Legacy server payload missing MTF keys -> defaults true / null
      useChartSettingsStore.getState().reset();
      await useChartSettingsStore.getState().hydrateFromServer();
      expect(useChartSettingsStore.getState().trendMagicTableVisible).toBe(true);
      expect(useChartSettingsStore.getState().trendMagicTablePosition).toBeNull();

      // 2. Pre-hydrate edit preservation over server values
      getMode = "deferred";
      useChartSettingsStore.getState().reset();
      const hydratePromise = useChartSettingsStore.getState().hydrateFromServer();
      useChartSettingsStore.getState().setTrendMagicTableVisible(false);
      useChartSettingsStore.getState().setTrendMagicTablePosition("bottom_right");
      resolveInFlightGet(
        new Response(
          JSON.stringify({
            settings: {},
            custom_timeframes: [],
            crosshair_magnet_locked: false,
            hide_bar_marks: false,
            trend_magic_table_visible: true,
            trend_magic_table_position: "top_right",
            templates: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      );
      await hydratePromise;
      await flushMicrotasks();
      expect(useChartSettingsStore.getState().trendMagicTableVisible).toBe(false);
      expect(useChartSettingsStore.getState().trendMagicTablePosition).toBe("bottom_right");
      expect(putPayloads.length).toBeGreaterThanOrEqual(1);
      expect(putPayloads[putPayloads.length - 1]).toMatchObject({
        trend_magic_table_visible: false,
        trend_magic_table_position: "bottom_right",
      });

      // 3. ChartSettingsDialog Status line 3-option selector: Cancel ignores, Ok saves Top Right & null reset
      const onSave = vi.fn();
      const onClose = vi.fn();
      const firstOpen = render(
        <ChartSettingsDialog
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={onSave}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );

      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Status line" }));
      });
      const selectEl = screen.getByLabelText("Trend Magic Table Position") as HTMLSelectElement;
      expect(selectEl.value).toBe("bottom_right");
      expect(Array.from(selectEl.options).map((o) => o.text)).toEqual([
        "Follow Indicator Default",
        "Top Right",
        "Bottom Right",
      ]);

      // Cancel must NOT mutate store
      act(() => {
        fireEvent.change(selectEl, { target: { value: "top_right" } });
        fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
      });
      expect(useChartSettingsStore.getState().trendMagicTablePosition).toBe("bottom_right");
      firstOpen.unmount();

      // Re-open, select Top Right, Ok -> saves "top_right"
      const secondOpen = render(
        <ChartSettingsDialog
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={onSave}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );
      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Status line" }));
      });
      const selectReopened = screen.getByLabelText("Trend Magic Table Position") as HTMLSelectElement;
      act(() => {
        fireEvent.change(selectReopened, { target: { value: "top_right" } });
        fireEvent.click(screen.getByRole("button", { name: "Ok" }));
      });
      await flushMicrotasks();
      expect(useChartSettingsStore.getState().trendMagicTablePosition).toBe("top_right");
      expect(putPayloads[putPayloads.length - 1]).toMatchObject({
        trend_magic_table_position: "top_right",
      });
      secondOpen.unmount();

      // Re-open, select Follow Indicator Default -> saves null
      const thirdOpen = render(
        <ChartSettingsDialog
          settings={DEFAULT_CHART_SETTINGS}
          templates={[]}
          onSave={onSave}
          onSaveTemplate={vi.fn()}
          onDeleteTemplate={vi.fn()}
          onClose={onClose}
        />,
      );
      act(() => {
        fireEvent.click(screen.getByRole("tab", { name: "Status line" }));
      });
      const selectForReset = screen.getByLabelText("Trend Magic Table Position") as HTMLSelectElement;
      act(() => {
        fireEvent.change(selectForReset, { target: { value: "default" } });
        fireEvent.click(screen.getByRole("button", { name: "Ok" }));
      });
      await flushMicrotasks();
      expect(useChartSettingsStore.getState().trendMagicTablePosition).toBeNull();
      expect(putPayloads[putPayloads.length - 1]).toMatchObject({
        trend_magic_table_position: null,
      });
      thirdOpen.unmount();
    } finally {
      vi.unstubAllGlobals();
      useChartSettingsStore.getState().reset();
    }
  });
});
