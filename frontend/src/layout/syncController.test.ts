import type { UTCTimestamp } from "lightweight-charts";
import { describe, expect, it, vi } from "vitest";
import type { SyncConfig } from "../api/types";
import { LayoutSyncController, type ChartPaneSyncHandle } from "./syncController";

function makeSyncConfig(overrides: Partial<SyncConfig> = {}): SyncConfig {
  return {
    symbol: false,
    interval: false,
    crosshair: false,
    time: false,
    dateRange: false,
    ...overrides,
  };
}

function makeHandle(
  paneId: string,
  hooks?: Partial<Omit<ChartPaneSyncHandle, "paneId">>,
): ChartPaneSyncHandle & {
  applyCrosshairTime: ReturnType<typeof vi.fn>;
  applyVisibleTimeRange: ReturnType<typeof vi.fn>;
  centerOnTime: ReturnType<typeof vi.fn>;
  applyLockedVerticalTime: ReturnType<typeof vi.fn>;
} {
  return {
    paneId,
    applyCrosshairTime: vi.fn(hooks?.applyCrosshairTime),
    applyVisibleTimeRange: vi.fn(hooks?.applyVisibleTimeRange),
    centerOnTime: vi.fn(hooks?.centerOnTime),
    applyLockedVerticalTime: vi.fn(hooks?.applyLockedVerticalTime),
  };
}

describe("LayoutSyncController (Phase 3 Part 2)", () => {
  it("propagates crosshair only to other panes when crosshair sync is enabled and supports null clear", () => {
    /**
     * Contract: When syncConfig.crosshair is true, onCrosshairMove calls applyCrosshairTime on
     * every registered pane except sourcePaneId, including null to clear; when false, no calls occur.
     * Defect caught: Crosshair echoing back to source pane or leaking when toggle is disabled.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ crosshair: false }));
    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2");
    const p3 = makeHandle("pane-3");
    controller.registerPane(p1);
    controller.registerPane(p2);
    controller.registerPane(p3);

    controller.onCrosshairMove("pane-1", 1700000300 as UTCTimestamp);
    expect(p1.applyCrosshairTime).not.toHaveBeenCalled();
    expect(p2.applyCrosshairTime).not.toHaveBeenCalled();
    expect(p3.applyCrosshairTime).not.toHaveBeenCalled();

    controller.setSyncConfig(makeSyncConfig({ crosshair: true }));
    controller.onCrosshairMove("pane-1", 1700000300 as UTCTimestamp);
    expect(p1.applyCrosshairTime).not.toHaveBeenCalled();
    expect(p2.applyCrosshairTime).toHaveBeenCalledWith(1700000300);
    expect(p3.applyCrosshairTime).toHaveBeenCalledWith(1700000300);

    controller.onCrosshairMove("pane-1", null);
    expect(p2.applyCrosshairTime).toHaveBeenLastCalledWith(null);
    expect(p3.applyCrosshairTime).toHaveBeenLastCalledWith(null);
  });

  it("propagates visible time range and time click independently based on toggles", () => {
    /**
     * Contract: dateRange toggle governs onVisibleTimeRangeChange and time toggle governs onTimeClick,
     * keeping the two mechanisms independent across panes.
     * Defect caught: Cross-coupling time and dateRange toggles or ignoring null arguments.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ dateRange: true, time: false }));
    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2");
    controller.registerPane(p1);
    controller.registerPane(p2);

    const range = {
      from: 1700000000 as UTCTimestamp,
      to: 1700003600 as UTCTimestamp,
    };
    controller.onVisibleTimeRangeChange("pane-1", range);
    controller.onTimeClick("pane-1", 1700001800 as UTCTimestamp);
    expect(p2.applyVisibleTimeRange).toHaveBeenCalledWith(range);
    expect(p2.centerOnTime).not.toHaveBeenCalled();

    controller.setSyncConfig(makeSyncConfig({ dateRange: false, time: true }));
    controller.onVisibleTimeRangeChange("pane-1", range);
    controller.onTimeClick("pane-1", 1700001800 as UTCTimestamp);
    expect(p2.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(p2.centerOnTime).toHaveBeenCalledWith(1700001800);
  });

  it("blocks synchronous re-entrancy loops for crosshair, dateRange, and time->range cascades", () => {
    /**
     * Contract: Synchronous re-entrant calls fired from inside applyCrosshairTime,
     * applyVisibleTimeRange, or centerOnTime (including centerOnTime -> onVisibleTimeRangeChange)
     * are ignored by the active source guards, and try/finally releases guards even after exceptions.
     * Defect caught: Infinite ping-pong event loops across synchronized Lightweight Charts instances.
     */
    const controller = new LayoutSyncController(
      makeSyncConfig({ crosshair: true, dateRange: true, time: true }),
    );

    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2", {
      applyCrosshairTime: (time) => {
        controller.onCrosshairMove("pane-2", time);
      },
      applyVisibleTimeRange: (range) => {
        controller.onVisibleTimeRangeChange("pane-2", range);
      },
      centerOnTime: (time) => {
        controller.onTimeClick("pane-2", time);
        controller.onVisibleTimeRangeChange("pane-2", {
          from: (Number(time) - 600) as UTCTimestamp,
          to: (Number(time) + 600) as UTCTimestamp,
        });
      },
    });
    const p3 = makeHandle("pane-3");

    controller.registerPane(p1);
    controller.registerPane(p2);
    controller.registerPane(p3);

    controller.onCrosshairMove("pane-1", 1700000300 as UTCTimestamp);
    expect(p1.applyCrosshairTime).not.toHaveBeenCalled();
    expect(p2.applyCrosshairTime).toHaveBeenCalledTimes(1);
    expect(p3.applyCrosshairTime).toHaveBeenCalledTimes(1);

    controller.onVisibleTimeRangeChange("pane-1", {
      from: 1700000000 as UTCTimestamp,
      to: 1700003600 as UTCTimestamp,
    });
    expect(p1.applyVisibleTimeRange).not.toHaveBeenCalled();
    expect(p2.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
    expect(p3.applyVisibleTimeRange).toHaveBeenCalledTimes(1);

    controller.onTimeClick("pane-1", 1700001800 as UTCTimestamp);
    expect(p1.centerOnTime).not.toHaveBeenCalled();
    expect(p2.centerOnTime).toHaveBeenCalledTimes(1);
    expect(p3.centerOnTime).toHaveBeenCalledTimes(1);
    // centerOnTime inside p2 also triggered onVisibleTimeRangeChange, which MUST be suppressed!
    expect(p1.applyVisibleTimeRange).not.toHaveBeenCalled();
    expect(p3.applyVisibleTimeRange).toHaveBeenCalledTimes(1);
  });

  it("releases synchronous guards in finally after callback errors and unregisters cleanly", () => {
    /**
     * Contract: If a target pane throws during sync propagation, the active guard still resets
     * in finally so future sync events work; unregistering only removes the matching handle.
     * Defect caught: Permanently stuck sync guard after a transient chart exception or stale unregister.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ crosshair: true }));
    const p1 = makeHandle("pane-1");
    const p2Broken = makeHandle("pane-2", {
      applyCrosshairTime: () => {
        throw new Error("Chart disposed");
      },
    });
    const p2Replacement = makeHandle("pane-2");

    controller.registerPane(p1);
    const unregisterOldP2 = controller.registerPane(p2Broken);

    expect(() =>
      controller.onCrosshairMove("pane-1", 1700000300 as UTCTimestamp),
    ).toThrow("Chart disposed");

    // Replace pane-2 before old unregister runs (rapid remount scenario)
    const unregisterNewP2 = controller.registerPane(p2Replacement);
    unregisterOldP2();

    controller.onCrosshairMove("pane-1", 1700000600 as UTCTimestamp);
    expect(p2Replacement.applyCrosshairTime).toHaveBeenCalledWith(1700000600);

    unregisterNewP2();
    controller.onCrosshairMove("pane-1", 1700000900 as UTCTimestamp);
    expect(p2Replacement.applyCrosshairTime).toHaveBeenCalledTimes(1);
  });

  it("synchronizes vertical cursor lock across panes, blocks re-entrancy, and propagates on late crosshair toggle or register", () => {
    /**
     * Contract: onVerticalCursorLockChange broadcasts applyLockedVerticalTime to peer panes when
     * crosshair sync is enabled, suppresses re-entrant feedback loops with try/finally guard recovery,
     * propagates lastLockedVerticalTime when crosshair sync transitions false -> true or a new pane
     * registers while locked, and clears lock state when all panes unregister.
     * Defect caught: Locked vertical cursor staying isolated to one pane, looping on sync, or failing
     * to sync when crosshair toggle is enabled after locking.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ crosshair: false }));

    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2", {
      applyLockedVerticalTime: (time) => {
        controller.onVerticalCursorLockChange("pane-2", time);
      },
    });
    const unreg1 = controller.registerPane(p1);
    const unreg2 = controller.registerPane(p2);

    // 1. Crosshair sync disabled: locking on pane-1 must NOT broadcast to pane-2 yet
    controller.onVerticalCursorLockChange("pane-1", 1700000300 as UTCTimestamp);
    expect(p2.applyLockedVerticalTime).not.toHaveBeenCalled();

    // 2. Enabling crosshair sync false -> true propagates lastLockedVerticalTime ONLY to panes not already at that timestamp
    controller.setSyncConfig(makeSyncConfig({ crosshair: true }));
    expect(p1.applyLockedVerticalTime).not.toHaveBeenCalled();
    expect(p2.applyLockedVerticalTime).toHaveBeenCalledTimes(1);
    expect(p2.applyLockedVerticalTime).toHaveBeenCalledWith(1700000300);

    // 3. New pane registering while crosshair sync & lock active receives the locked timestamp immediately
    const p3 = makeHandle("pane-3");
    const unreg3 = controller.registerPane(p3);
    expect(p3.applyLockedVerticalTime).toHaveBeenCalledTimes(1);
    expect(p3.applyLockedVerticalTime).toHaveBeenCalledWith(1700000300);

    // 4. Unlocking on pane-2 broadcasts null to pane-1 and pane-3 without echoing back
    p1.applyLockedVerticalTime.mockClear();
    p2.applyLockedVerticalTime.mockClear();
    p3.applyLockedVerticalTime.mockClear();
    controller.onVerticalCursorLockChange("pane-2", null);
    expect(p1.applyLockedVerticalTime).toHaveBeenCalledWith(null);
    expect(p3.applyLockedVerticalTime).toHaveBeenCalledWith(null);
    expect(p2.applyLockedVerticalTime).not.toHaveBeenCalled();

    // 5. Exception during broadcast still resets activeLockSource in finally
    const p2Throw = makeHandle("pane-2", {
      applyLockedVerticalTime: () => {
        throw new Error("Lock sync error");
      },
    });
    unreg2();
    const unreg2Throw = controller.registerPane(p2Throw);
    expect(() =>
      controller.onVerticalCursorLockChange("pane-1", 1700000600 as UTCTimestamp),
    ).toThrow("Lock sync error");

    unreg2Throw();
    const p2Recovered = makeHandle("pane-2");
    const unreg2Recovered = controller.registerPane(p2Recovered);
    expect(p2Recovered.applyLockedVerticalTime).toHaveBeenCalledWith(1700000600);

    // 6. Unregistering all panes clears lastLockedVerticalTime
    unreg1();
    unreg2Recovered();
    unreg3();
    const p4 = makeHandle("pane-4");
    controller.registerPane(p4);
    expect(p4.applyLockedVerticalTime).not.toHaveBeenCalled();
  });

  it("preserves the most recent lock timestamp when an unrelated unlocked pane unregisters before crosshair sync enables (P1-001)", () => {
    /**
     * Contract: When multiple panes lock independently while crosshair sync is false and an
     * unrelated unlocked pane unregisters, recomputing lastLockedVerticalTime preserves the
     * most recently locked timestamp (by monotonic lock sequence) rather than Map insertion order.
     * Defect caught: Older locked pane's timestamp overwriting a newer lock on unrelated pane unmount.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ crosshair: false }));
    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2");
    const p3 = makeHandle("pane-3");

    controller.registerPane(p1);
    controller.registerPane(p2);
    const unreg3 = controller.registerPane(p3);

    const t1 = 1700000300 as UTCTimestamp;
    const t2 = 1700000600 as UTCTimestamp;
    controller.onVerticalCursorLockChange("pane-1", t1);
    controller.onVerticalCursorLockChange("pane-2", t2);

    // Unregistering unrelated unlocked pane-3 must keep t2 as the most recent lock
    unreg3();

    controller.setSyncConfig(makeSyncConfig({ crosshair: true }));
    expect(p1.applyLockedVerticalTime).toHaveBeenCalledTimes(1);
    expect(p1.applyLockedVerticalTime).toHaveBeenCalledWith(t2);
    expect(p2.applyLockedVerticalTime).not.toHaveBeenCalled();
  });

  it("forwards optional free price and sourceSymbol on crosshair move and clear", () => {
    /**
     * Contract: When price or sourceSymbol are supplied to onCrosshairMove, LayoutSyncController
     * forwards (time, price, sourceSymbol) to every peer handle's applyCrosshairTime.
     * Defect caught: Dropping free mouse price or sourceSymbol before peer panes receive crosshair sync.
     */
    const controller = new LayoutSyncController(makeSyncConfig({ crosshair: true }));
    const p1 = makeHandle("pane-1");
    const p2 = makeHandle("pane-2");
    controller.registerPane(p1);
    controller.registerPane(p2);

    controller.onCrosshairMove("pane-1", 1700000300 as UTCTimestamp, 5025.5, "MES");
    expect(p1.applyCrosshairTime).not.toHaveBeenCalled();
    expect(p2.applyCrosshairTime).toHaveBeenCalledWith(1700000300, 5025.5, "MES");

    controller.onCrosshairMove("pane-1", null, null, "MES");
    expect(p2.applyCrosshairTime).toHaveBeenLastCalledWith(null, null, "MES");
  });
});
