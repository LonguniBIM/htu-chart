// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import type { UTCTimestamp } from "lightweight-charts";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AgentActiveIndicator, DrawingRecord } from "../api/types";
import { ChartContextMenu, ChartObjectTreePopover } from "./ChartContextMenu";
import { ChartSettingsDialog } from "./ChartSettingsDialog";
import {
  DEFAULT_CHART_SETTINGS,
  cloneChartSettings,
  formatChartTimestamp,
  resolvePrecisionFormat,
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
});
