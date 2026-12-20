// @vitest-environment jsdom
import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { AgentActiveIndicator, AgentIndicatorTable, TrendMagic405mGate } from "../api/types";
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

  it("renders all 10 FUT/FX gate truth-table rows, visible >130/<-130 spike boundaries, omits footer when absent, and enforces width-constrained Dark/Light CSS", async () => {
    /**
     * Contract:
     * 1. Renders .tm-mtf-gate footer below </table> for all 10 FUT/FX truth-table rows with exact
     *    metrics line, action pill, level modifier class, raw float tooltip, and visible >130/<-130 text.
     * 2. Omits .tm-mtf-gate when gate_405m is null or undefined (e.g., 405m omitted).
     * 3. App CSS constrains .tm-mtf-gate to table width (width: 0; min-width: 100%) and styles both
     *    Dark and Light themes without raw timers.
     * Defect caught: Wrong metrics/pill text across the 10 rows, unformatted boundary CCI, footer
     * widening MTF table, or missing Light/Dark contrast rules.
     */
    const cases: Array<{
      name: string;
      gate: TrendMagic405mGate;
      expectedMetrics: string;
      expectedPill: string;
      expectedLevelClass: string;
    }> = [
      {
        name: "row-1-fut-na",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "unavailable",
          reason_code: "unavailable",
          action_label: "GATE N/A",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: null,
          tm_dir: null,
          tm_age: null,
          age_certainty: "unavailable",
          cci: null,
          show_exhaustion_metrics: true,
          source_status: "no_data",
          source_bar_time: null,
          source_bar_close_utc: null,
        },
        expectedMetrics: "405m FUT · Age — · CCI —",
        expectedPill: "GATE N/A",
        expectedLevelClass: "tm-mtf-gate__pill--unavailable",
      },
      {
        name: "row-2-fut-bull-spike",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "block",
          reason_code: "cci_spike",
          action_label: "NO LONG (Spike)",
          allowed_directions: ["SHORT"],
          blocked_direction: "LONG",
          affected_direction: "LONG",
          tm_dir: "bull",
          tm_age: 2,
          age_certainty: "lower_bound",
          cci: 130.01,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age ≥2 · CCI >130",
        expectedPill: "NO LONG (Spike)",
        expectedLevelClass: "tm-mtf-gate__pill--block",
      },
      {
        name: "row-3-fut-bear-spike",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "block",
          reason_code: "cci_spike",
          action_label: "NO SHORT (Spike)",
          allowed_directions: ["LONG"],
          blocked_direction: "SHORT",
          affected_direction: "SHORT",
          tm_dir: "bear",
          tm_age: 5,
          age_certainty: "exact",
          cci: -130.049,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age 5 · CCI <-130",
        expectedPill: "NO SHORT (Spike)",
        expectedLevelClass: "tm-mtf-gate__pill--block",
      },
      {
        name: "row-4-fut-bull-late",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "caution",
          reason_code: "late_trend",
          action_label: "CAUTION LONG (Late)",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: "LONG",
          tm_dir: "bull",
          tm_age: 8,
          age_certainty: "lower_bound",
          cci: 130.0,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age ≥8 · CCI +130",
        expectedPill: "CAUTION LONG (Late)",
        expectedLevelClass: "tm-mtf-gate__pill--caution",
      },
      {
        name: "row-5-fut-bear-late",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "caution",
          reason_code: "late_trend",
          action_label: "CAUTION SHORT (Late)",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: "SHORT",
          tm_dir: "bear",
          tm_age: 9,
          age_certainty: "exact",
          cci: -92.4,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age 9 · CCI -92",
        expectedPill: "CAUTION SHORT (Late)",
        expectedLevelClass: "tm-mtf-gate__pill--caution",
      },
      {
        name: "row-6-fut-age-unproven",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "unavailable",
          reason_code: "age_unproven",
          action_label: "GATE N/A (Age?)",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: null,
          tm_dir: "bull",
          tm_age: 7,
          age_certainty: "lower_bound",
          cci: 55.2,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age ≥7 · CCI +55",
        expectedPill: "GATE N/A (Age?)",
        expectedLevelClass: "tm-mtf-gate__pill--unavailable",
      },
      {
        name: "row-7-fut-ok-2way",
        gate: {
          asset_class: "FUT",
          rule_profile: "fut_exhaustion",
          level: "ok",
          reason_code: "ok",
          action_label: "OK (2-Way)",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: null,
          tm_dir: "bear",
          tm_age: 4,
          age_certainty: "exact",
          cci: -64.0,
          show_exhaustion_metrics: true,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FUT · Age 4 · CCI -64",
        expectedPill: "OK (2-Way)",
        expectedLevelClass: "tm-mtf-gate__pill--ok",
      },
      {
        name: "row-8-fx-bull",
        gate: {
          asset_class: "FX",
          rule_profile: "fx_tm405_align",
          level: "ok",
          reason_code: "fx_tm405_align",
          action_label: "ONLY LONG (TM405 ↑)",
          allowed_directions: ["LONG"],
          blocked_direction: "SHORT",
          affected_direction: "SHORT",
          tm_dir: "bull",
          tm_age: 3,
          age_certainty: "exact",
          cci: 45.0,
          show_exhaustion_metrics: false,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FX · TM405 ↑",
        expectedPill: "ONLY LONG (TM405 ↑)",
        expectedLevelClass: "tm-mtf-gate__pill--ok",
      },
      {
        name: "row-9-fx-bear",
        gate: {
          asset_class: "FX",
          rule_profile: "fx_tm405_align",
          level: "ok",
          reason_code: "fx_tm405_align",
          action_label: "ONLY SHORT (TM405 ↓)",
          allowed_directions: ["SHORT"],
          blocked_direction: "LONG",
          affected_direction: "LONG",
          tm_dir: "bear",
          tm_age: 3,
          age_certainty: "exact",
          cci: -45.0,
          show_exhaustion_metrics: false,
          source_status: "ok",
          source_bar_time: 1700000000,
          source_bar_close_utc: 1700024300,
        },
        expectedMetrics: "405m FX · TM405 ↓",
        expectedPill: "ONLY SHORT (TM405 ↓)",
        expectedLevelClass: "tm-mtf-gate__pill--ok",
      },
      {
        name: "row-10-fx-na",
        gate: {
          asset_class: "FX",
          rule_profile: "fx_tm405_align",
          level: "unavailable",
          reason_code: "unavailable",
          action_label: "GATE N/A",
          allowed_directions: ["LONG", "SHORT"],
          blocked_direction: null,
          affected_direction: null,
          tm_dir: null,
          tm_age: null,
          age_certainty: "unavailable",
          cci: null,
          show_exhaustion_metrics: false,
          source_status: "corrupted",
          source_bar_time: null,
          source_bar_close_utc: null,
        },
        expectedMetrics: "405m FX · TM405 —",
        expectedPill: "GATE N/A",
        expectedLevelClass: "tm-mtf-gate__pill--unavailable",
      },
    ];

    const { rerender, container } = render(
      <TrendMagicMtfTable
        table={makeTable({ gate_405m: null })}
        position="top_right"
        rightOffsetPx={80}
        bottomOffsetPx={74}
        precisionDigits={2}
      />,
    );
    expect(container.querySelector(".tm-mtf-gate")).toBeNull();

    for (const tc of cases) {
      rerender(
        <TrendMagicMtfTable
          table={makeTable({ gate_405m: tc.gate })}
          position="top_right"
          rightOffsetPx={80}
          bottomOffsetPx={74}
          precisionDigits={2}
        />,
      );
      const footer = container.querySelector(".tm-mtf-gate") as HTMLElement | null;
      expect(footer, tc.name).not.toBeNull();
      expect(footer!.getAttribute("data-level"), tc.name).toBe(tc.gate.level);
      const metricsEl = footer!.querySelector(".tm-mtf-gate__metrics") as HTMLElement;
      const pillEl = footer!.querySelector(".tm-mtf-gate__pill") as HTMLElement;
      expect(metricsEl.textContent, tc.name).toBe(tc.expectedMetrics);
      expect(pillEl.textContent, tc.name).toBe(tc.expectedPill);
      expect(pillEl.classList.contains(tc.expectedLevelClass), tc.name).toBe(true);
      if (tc.gate.cci !== null) {
        const title = footer!.getAttribute("title") ?? "";
        expect(title, tc.name).toContain(`CCI ${tc.gate.cci}`);
        expect(title, tc.name).not.toContain("130.05");
      }
      // Verify footer sits strictly below </table>
      const tableEl = container.querySelector("table.tm-mtf-table")!;
      expect(tableEl.nextElementSibling).toBe(footer);
    }

    // Verify Python-parity round-half-to-even (130.5 -> +130, -131.5 -> -132, -0 / -0.5 -> -0)
    const roundingCases: Array<{ cci: number; expectedCciText: string }> = [
      { cci: 130.5, expectedCciText: "+130" },
      { cci: -131.5, expectedCciText: "-132" },
      { cci: 0.5, expectedCciText: "+0" },
      { cci: -0, expectedCciText: "-0" },
      { cci: -0.5, expectedCciText: "-0" },
    ];
    for (const rc of roundingCases) {
      rerender(
        <TrendMagicMtfTable
          table={makeTable({
            gate_405m: {
              ...cases[6]!.gate,
              level: Math.abs(rc.cci) > 130 ? "block" : "ok",
              reason_code: Math.abs(rc.cci) > 130 ? "cci_spike" : "ok",
              cci: rc.cci,
            },
          })}
          position="top_right"
          rightOffsetPx={80}
          bottomOffsetPx={74}
          precisionDigits={2}
        />,
      );
      const metricsEl = container.querySelector(".tm-mtf-gate__metrics") as HTMLElement;
      const expected =
        Math.abs(rc.cci) > 130 && Math.abs(rc.cci) < 130.5
          ? rc.expectedCciText
          : `CCI ${rc.expectedCciText}`;
      expect(metricsEl.textContent).toContain(expected);
    }

    // Verify Dark/Light CSS rules and width constraint without table bloat + zero raw timers
    const fsSpec = ["node", "fs/promises"].join(":");
    const fsPromises = (await import(/* @vite-ignore */ fsSpec)) as {
      readFile: (path: string, encoding: "utf-8") => Promise<string>;
    };
    const cssText = await fsPromises.readFile("src/styles/app.css", "utf-8");
    expect(cssText).toContain(".tm-mtf-gate");
    expect(cssText).toMatch(/\.tm-mtf-table-wrap\s*\{[^}]*width:\s*min-content/);
    expect(cssText).toMatch(
      /\.tm-mtf-gate\s*\{[^}]*width:\s*0;\s*min-width:\s*100%;\s*box-sizing:\s*border-box/,
    );
    expect(cssText).toMatch(
      /\.tm-mtf-gate__metrics\s*\{[^}]*white-space:\s*normal;\s*overflow:\s*visible;\s*text-overflow:\s*clip/,
    );
    expect(cssText).toContain('[data-theme="light"] .tm-mtf-gate');
    expect(cssText).toContain("prefers-color-scheme: light");

    const tsxText = await fsPromises.readFile("src/chart/TrendMagicMtfTable.tsx", "utf-8");
    expect(tsxText).toContain("TrendMagicMtfTable");
    expect(tsxText).not.toMatch(/\b(setTimeout|setInterval)\b/);
  });
});
