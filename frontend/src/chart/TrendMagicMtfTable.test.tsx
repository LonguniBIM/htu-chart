// @vitest-environment jsdom
import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { AgentActiveIndicator, AgentIndicatorTable } from "../api/types";
import { selectActiveTrendMagicTableIndicator } from "../agent/agentStore";
import { TrendMagicMtfTable } from "./TrendMagicMtfTable";

function makeTable(overrides?: Partial<AgentIndicatorTable>): AgentIndicatorTable {
  return {
    id: "tm-mtf-table",
    indicator_id: "agent-trend-magic-20-5",
    kind: "trend_magic_mtf",
    position: "top_right",
    playback_mode: "live",
    contract_id: "CON.F.US.MES.H26",
    live_mode: false,
    pane_timeframe: "405m",
    replay_cursor_time: null,
    replay_cutoff_utc: null,
    as_of_time: 1700000900,
    rows: [
      {
        timeframe: "405m",
        level: 5012.5,
        is_bull: true,
        direction: "bull",
        bar_time: 1700000000,
        bar_close_time: 1700024300,
        is_forming: true,
        status: "ok",
      },
      {
        timeframe: "135m",
        level: 5008.25,
        is_bull: false,
        direction: "bear",
        bar_time: 1700000000,
        bar_close_time: 1700008100,
        is_forming: false,
        status: "stale",
      },
      {
        timeframe: "45m",
        level: 5004.75,
        is_bull: true,
        direction: "bull",
        bar_time: 1700000000,
        bar_close_time: 1700002700,
        is_forming: false,
        status: "incomplete",
      },
      {
        timeframe: "15m",
        level: null,
        is_bull: null,
        direction: null,
        bar_time: null,
        bar_close_time: null,
        is_forming: false,
        status: "warmup",
      },
    ],
    ...overrides,
  };
}

describe("TrendMagicMtfTable", () => {
  afterEach(() => {
    cleanup();
  });

  it("renders semantic table, exact 4-row order, formatted levels, fixed dot colors, degraded tooltips, and offsets", () => {
    /**
     * Contract:
     * 1. Renders semantic <table aria-label="Trend Magic Multi-Timeframe Table"> with TF/Level/Dir headers.
     * 2. Preserves exact row order, formats finite levels with precisionDigits (em-dash when null),
     *    renders fixed #22c55e/#ef5350/#64748b direction dots with role="img" and aria-label,
     *    and exposes degraded status tooltips across all 5 degraded statuses.
     * 3. Positions top_right (top: 10px, right: rightOffsetPx) and bottom_right (bottom: bottomOffsetPx, right: rightOffsetPx)
     *    with pointer-events: auto and without any corner-flip button.
     * Defect caught: Wrong row order, unformatted levels, line-color leakage into dots, missing accessibility labels,
     * or missing degraded-state tooltips/placement offsets.
     */
    const table = makeTable();
    const { rerender } = render(
      <TrendMagicMtfTable
        table={table}
        position="top_right"
        rightOffsetPx={80}
        bottomOffsetPx={74}
        precisionDigits={2}
      />,
    );

    const semanticTable = screen.getByRole("table", {
      name: "Trend Magic Multi-Timeframe Table",
    });
    const headers = within(semanticTable)
      .getAllByRole("columnheader")
      .map((h) => h.textContent);
    expect(headers).toEqual(["TF", "Level", "Dir"]);

    const rows = within(semanticTable).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(4);
    expect(rows.map((r) => within(r).getAllByRole("cell")[0]!.textContent)).toEqual([
      "405m",
      "135m",
      "45m",
      "15m",
    ]);
    expect(rows.map((r) => within(r).getAllByRole("cell")[1]!.textContent)).toEqual([
      "5012.50",
      "5008.25",
      "5004.75",
      "—",
    ]);

    const bullDot = within(rows[0]!).getByRole("img", { name: "Bullish" }) as HTMLElement;
    const bearDot = within(rows[1]!).getByRole("img", { name: "Bearish" }) as HTMLElement;
    const unavailDot = within(rows[3]!).getByRole("img", { name: "Unavailable" }) as HTMLElement;
    expect(bullDot.style.backgroundColor).toBe("rgb(34, 197, 94)");
    expect(bearDot.style.backgroundColor).toBe("rgb(239, 83, 80)");
    expect(unavailDot.style.backgroundColor).toBe("rgb(100, 116, 139)");

    expect(rows[0]!.getAttribute("title")).toBeNull();
    expect(rows[1]!.getAttribute("title")).toBe("Stale data");
    expect(rows[2]!.getAttribute("title")).toBe("Incomplete source bars");
    expect(rows[3]!.getAttribute("title")).toBe("Warming up");

    const wrapTop = semanticTable.parentElement as HTMLElement;
    expect(wrapTop.style.position).toBe("absolute");
    expect(wrapTop.style.pointerEvents).toBe("auto");
    expect(wrapTop.style.top).toBe("10px");
    expect(wrapTop.style.right).toBe("80px");
    expect(screen.queryByRole("button")).toBeNull();

    // Verify corrupted & no_data tooltips, 3-digit precision, and bottom_right placement
    const degradedTable = makeTable({
      rows: [
        {
          timeframe: "405m",
          level: 21450.125,
          is_bull: true,
          direction: "bull",
          bar_time: 1700000000,
          bar_close_time: 1700024300,
          is_forming: false,
          status: "ok",
        },
        {
          timeframe: "135m",
          level: null,
          is_bull: null,
          direction: null,
          bar_time: null,
          bar_close_time: null,
          is_forming: false,
          status: "corrupted",
        },
        {
          timeframe: "45m",
          level: null,
          is_bull: null,
          direction: null,
          bar_time: null,
          bar_close_time: null,
          is_forming: false,
          status: "no_data",
        },
      ],
    });
    rerender(
      <TrendMagicMtfTable
        table={degradedTable}
        position="bottom_right"
        rightOffsetPx={12}
        bottomOffsetPx={74}
        precisionDigits={3}
      />,
    );

    const wrapBottom = screen
      .getByRole("table", { name: "Trend Magic Multi-Timeframe Table" })
      .parentElement as HTMLElement;
    expect(wrapBottom.style.bottom).toBe("74px");
    expect(wrapBottom.style.right).toBe("12px");
    expect(wrapBottom.style.top).toBe("");

    const updatedRows = within(wrapBottom).getAllByRole("row").slice(1);
    expect(within(updatedRows[0]!).getAllByRole("cell")[1]!.textContent).toBe("21450.125");
    expect(updatedRows[1]!.getAttribute("title")).toBe("Corrupted coverage");
    expect(updatedRows[2]!.getAttribute("title")).toBe("No local data");
  });

  it("deterministically selects the newest eligible Trend Magic rule and ignores ineligible rules", () => {
    /**
     * Contract:
     * With two eligible Trend Magic indicators plus one show_mtf_table=false (eligible=false) indicator
     * on the same pane, selectActiveTrendMagicTableIndicator ignores eligible=false and picks
     * max(applied_at_utc), tie-breaking on lexicographically smallest indicator_id.
     * Defect caught: Disabled rule hiding active MTF table or non-deterministic tie selection.
     */
    const mkInd = (
      id: string,
      appliedAt: number,
      eligible: boolean,
    ): AgentActiveIndicator => ({
      indicator_id: id,
      name: id,
      tier: "rule_spec",
      detection_kind: "trend_magic",
      spec_digest: `dig-${id}`,
      confirmation_timing: "on_bar_close",
      repaint_allowed: false,
      applied_at_utc: appliedAt,
      mtf_table_spec: {
        eligible,
        default_position: "top_right",
        timeframes: ["405m", "135m", "45m", "15m"],
      },
      outputs: { lines: [], markers: [], boxes: [] },
    });

    const older = mkInd("tm-older", 100, true);
    const newer = mkInd("tm-newer", 200, true);
    const disabledNewest = mkInd("tm-disabled", 300, false);
    expect(
      selectActiveTrendMagicTableIndicator([older, newer, disabledNewest])?.indicator_id,
    ).toBe("tm-newer");

    const tieB = mkInd("tm-b", 200, true);
    const tieA = mkInd("tm-a", 200, true);
    expect(selectActiveTrendMagicTableIndicator([tieB, tieA])?.indicator_id).toBe("tm-a");
  });
});
