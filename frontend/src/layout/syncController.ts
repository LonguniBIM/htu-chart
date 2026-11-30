import type { UTCTimestamp } from "lightweight-charts";
import type { SyncConfig } from "../api/types";

export interface VisibleTimeRange {
  from: UTCTimestamp;
  to: UTCTimestamp;
}

export interface ChartPaneSyncHandle {
  paneId: string;
  applyCrosshairTime(time: UTCTimestamp | null, price?: number | null, sourceSymbol?: string): void;
  applyLockedVerticalTime(time: UTCTimestamp | null): void;
  applyVisibleTimeRange(range: VisibleTimeRange): void;
  centerOnTime(time: UTCTimestamp): void;
}

const DEFAULT_SYNC_CONFIG: SyncConfig = {
  symbol: false,
  interval: false,
  crosshair: false,
  time: false,
  dateRange: false,
};

/**
 * Coordinates imperative Crosshair, Vertical Cursor Lock, Time, and Date range synchronization
 * across chart panes using synchronous try/finally source guards so propagated updates
 * never bounce back into ping-pong feedback loops.
 */
export class LayoutSyncController {
  private syncConfig: SyncConfig;
  private readonly panes = new Map<string, ChartPaneSyncHandle>();
  private readonly paneLockedTimes = new Map<string, UTCTimestamp | null>();
  private readonly paneLockedSeq = new Map<string, number>();
  private lockSeq = 0;
  private activeCrosshairSource: string | null = null;
  private activeLockSource: string | null = null;
  private activeRangeSource: string | null = null;
  private activeTimeSource: string | null = null;
  private lastLockedVerticalTime: UTCTimestamp | null = null;

  constructor(initialConfig: SyncConfig = DEFAULT_SYNC_CONFIG) {
    this.syncConfig = { ...initialConfig };
  }

  private recomputeLastLockedTime(): UTCTimestamp | null {
    let bestSeq = -1;
    let bestTime: UTCTimestamp | null = null;
    for (const [paneId, value] of this.paneLockedTimes) {
      if (value !== null) {
        const seq = this.paneLockedSeq.get(paneId) ?? 0;
        if (seq >= bestSeq) {
          bestSeq = seq;
          bestTime = value;
        }
      }
    }
    return bestTime;
  }

  setSyncConfig(config: SyncConfig): void {
    const prevCrosshair = this.syncConfig.crosshair;
    this.syncConfig = { ...config };
    if (
      !prevCrosshair &&
      this.syncConfig.crosshair &&
      this.lastLockedVerticalTime !== null &&
      this.activeLockSource === null
    ) {
      const targetTime = this.lastLockedVerticalTime;
      const syncSeq = ++this.lockSeq;
      this.activeLockSource = "__sync_config__";
      try {
        for (const [paneId, handle] of this.panes) {
          if (this.paneLockedTimes.get(paneId) !== targetTime) {
            this.paneLockedTimes.set(paneId, targetTime);
            this.paneLockedSeq.set(paneId, syncSeq);
            handle.applyLockedVerticalTime(targetTime);
          }
        }
      } finally {
        this.activeLockSource = null;
      }
    }
  }

  getSyncConfig(): SyncConfig {
    return { ...this.syncConfig };
  }

  registerPane(handle: ChartPaneSyncHandle): () => void {
    this.panes.set(handle.paneId, handle);
    if (
      this.syncConfig.crosshair &&
      this.lastLockedVerticalTime !== null &&
      this.activeLockSource === null
    ) {
      const targetTime = this.lastLockedVerticalTime;
      const regSeq = ++this.lockSeq;
      this.activeLockSource = "__register__";
      try {
        this.paneLockedTimes.set(handle.paneId, targetTime);
        this.paneLockedSeq.set(handle.paneId, regSeq);
        handle.applyLockedVerticalTime(targetTime);
      } finally {
        this.activeLockSource = null;
      }
    } else if (!this.paneLockedTimes.has(handle.paneId)) {
      this.paneLockedTimes.set(handle.paneId, null);
      this.paneLockedSeq.delete(handle.paneId);
    }
    return () => {
      if (this.panes.get(handle.paneId) === handle) {
        this.panes.delete(handle.paneId);
        this.paneLockedTimes.delete(handle.paneId);
        this.paneLockedSeq.delete(handle.paneId);
        if (this.panes.size === 0) {
          this.lastLockedVerticalTime = null;
        } else {
          this.lastLockedVerticalTime = this.recomputeLastLockedTime();
        }
      }
    };
  }

  onVerticalCursorLockChange(sourcePaneId: string, time: UTCTimestamp | null): void {
    if (this.activeLockSource !== null) {
      return;
    }
    this.paneLockedTimes.set(sourcePaneId, time);
    let broadcastSeq: number | null = null;
    if (time !== null) {
      broadcastSeq = ++this.lockSeq;
      this.paneLockedSeq.set(sourcePaneId, broadcastSeq);
      this.lastLockedVerticalTime = time;
    } else {
      this.paneLockedSeq.delete(sourcePaneId);
      this.lastLockedVerticalTime = this.syncConfig.crosshair
        ? null
        : this.recomputeLastLockedTime();
    }
    if (!this.syncConfig.crosshair) {
      return;
    }
    this.activeLockSource = sourcePaneId;
    try {
      for (const [paneId, handle] of this.panes) {
        if (paneId !== sourcePaneId) {
          this.paneLockedTimes.set(paneId, time);
          if (broadcastSeq !== null) {
            this.paneLockedSeq.set(paneId, broadcastSeq);
          } else {
            this.paneLockedSeq.delete(paneId);
          }
          handle.applyLockedVerticalTime(time);
        }
      }
    } finally {
      this.activeLockSource = null;
    }
  }

  onCrosshairMove(
    sourcePaneId: string,
    time: UTCTimestamp | null,
    price?: number | null,
    sourceSymbol?: string,
  ): void {
    if (!this.syncConfig.crosshair || this.activeCrosshairSource !== null) {
      return;
    }
    this.activeCrosshairSource = sourcePaneId;
    try {
      for (const [paneId, handle] of this.panes) {
        if (paneId !== sourcePaneId) {
          if (price === undefined && sourceSymbol === undefined) {
            handle.applyCrosshairTime(time);
          } else {
            handle.applyCrosshairTime(time, price, sourceSymbol);
          }
        }
      }
    } finally {
      this.activeCrosshairSource = null;
    }
  }

  onVisibleTimeRangeChange(sourcePaneId: string, range: VisibleTimeRange | null): void {
    if (
      !this.syncConfig.dateRange ||
      range === null ||
      this.activeRangeSource !== null ||
      this.activeTimeSource !== null
    ) {
      return;
    }
    this.activeRangeSource = sourcePaneId;
    try {
      for (const [paneId, handle] of this.panes) {
        if (paneId !== sourcePaneId) {
          handle.applyVisibleTimeRange(range);
        }
      }
    } finally {
      this.activeRangeSource = null;
    }
  }

  onTimeClick(sourcePaneId: string, time: UTCTimestamp | null): void {
    if (!this.syncConfig.time || time === null || this.activeTimeSource !== null) {
      return;
    }
    this.activeTimeSource = sourcePaneId;
    try {
      for (const [paneId, handle] of this.panes) {
        if (paneId !== sourcePaneId) {
          handle.centerOnTime(time);
        }
      }
    } finally {
      this.activeTimeSource = null;
    }
  }
}
