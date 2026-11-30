import type {
  IChartApiBase,
  IPrimitivePaneRenderer,
  IPrimitivePaneView,
  ISeriesPrimitive,
  SeriesAttachedParameter,
  SeriesType,
  Time,
} from "lightweight-charts";
import type { OhlcvBar } from "../api/types";
import { timeToX } from "../drawings/geometry";
import type { ChartCrosshairStyle } from "./chartSettingsStore";

type MediaCanvasTarget = Parameters<IPrimitivePaneRenderer["draw"]>[0];

export interface VerticalCursorLockInput {
  lockedTime: number | null;
  bars: readonly OhlcvBar[];
  timeframeSec: number;
  color: string;
  lineStyle: ChartCrosshairStyle;
  labelText: string;
}

const DEFAULT_LOCK_INPUT: VerticalCursorLockInput = {
  lockedTime: null,
  bars: [],
  timeframeSec: 300,
  color: "#94a3b8",
  lineStyle: "dashed",
  labelText: "",
};

function resolveLineDash(style: ChartCrosshairStyle): number[] {
  if (style === "dashed") {
    return [4, 4];
  }
  if (style === "dotted") {
    return [1, 3];
  }
  return [];
}

class VerticalCursorLockRenderer implements IPrimitivePaneRenderer {
  private readonly _primitive: VerticalCursorLockPrimitive;

  constructor(primitive: VerticalCursorLockPrimitive) {
    this._primitive = primitive;
  }

  draw(target: MediaCanvasTarget): void {
    const data = this._primitive.getData();
    if (data.lockedTime === null) {
      return;
    }
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      const plotWidth =
        Number.isFinite(mediaSize.width) && mediaSize.width > 0
          ? mediaSize.width
          : this._primitive.getViewportWidth();
      const plotHeight =
        Number.isFinite(mediaSize.height) && mediaSize.height > 0
          ? mediaSize.height
          : this._primitive.getViewportHeight();
      if (plotWidth <= 0 || plotHeight <= 0) {
        return;
      }
      const x = this._primitive.computeX();
      if (x === null || !Number.isFinite(x) || x < -1 || x > plotWidth + 1) {
        return;
      }

      const crispX = Math.round(x) + 0.5;
      context.save();
      if (typeof context.rect === "function" && typeof context.clip === "function") {
        context.beginPath();
        context.rect(0, 0, plotWidth, plotHeight);
        context.clip();
      }

      if (typeof context.setLineDash === "function") {
        context.setLineDash(resolveLineDash(data.lineStyle));
      }
      context.strokeStyle = data.color || "#94a3b8";
      context.lineWidth = 1;
      context.beginPath();
      context.moveTo(crispX, 0);
      context.lineTo(crispX, plotHeight);
      context.stroke();

      if (data.labelText) {
        if (typeof context.setLineDash === "function") {
          context.setLineDash([]);
        }
        context.font = "11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
        const metrics = context.measureText(data.labelText);
        const padX = 6;
        const boxH = 18;
        const boxW = metrics.width + padX * 2;
        const badgeX = Math.max(2, Math.min(plotWidth - boxW - 2, crispX - boxW / 2));
        const badgeY = Math.max(2, plotHeight - boxH - 2);
        context.fillStyle = "rgba(15, 23, 42, 0.92)";
        context.fillRect(badgeX, badgeY, boxW, boxH);
        context.strokeStyle = data.color || "#475569";
        context.lineWidth = 1;
        context.strokeRect(badgeX, badgeY, boxW, boxH);
        context.fillStyle = "#f8fafc";
        context.textBaseline = "middle";
        context.fillText(data.labelText, badgeX + padX, badgeY + boxH / 2);
      }

      context.restore();
    });
  }
}

class VerticalCursorLockPaneView implements IPrimitivePaneView {
  private readonly _renderer: VerticalCursorLockRenderer;

  constructor(primitive: VerticalCursorLockPrimitive) {
    this._renderer = new VerticalCursorLockRenderer(primitive);
  }

  zOrder(): "top" {
    return "top";
  }

  renderer(): IPrimitivePaneRenderer {
    return this._renderer;
  }
}

/**
 * Lightweight Charts v5 ISeriesPrimitive rendering a vertical cursor line anchored
 * to a UTC timestamp across pan, zoom, and resize, with a bottom timestamp badge.
 */
export class VerticalCursorLockPrimitive implements ISeriesPrimitive<Time> {
  private _chart: IChartApiBase<Time> | null = null;
  private _requestUpdate: (() => void) | null = null;
  private readonly _paneView: VerticalCursorLockPaneView;
  private _data: VerticalCursorLockInput = { ...DEFAULT_LOCK_INPUT };
  private _viewportWidth = 800;
  private _viewportHeight = 600;
  private _cachedX: number | null = null;

  constructor() {
    this._paneView = new VerticalCursorLockPaneView(this);
  }

  attached(param: SeriesAttachedParameter<Time, SeriesType>): void {
    this._chart = param.chart;
    this._requestUpdate = param.requestUpdate;
    this.updateAllViews();
  }

  detached(): void {
    this._chart = null;
    this._requestUpdate = null;
    this._cachedX = null;
  }

  setViewportSize(width: number, height: number): void {
    if (Number.isFinite(width) && width > 0) {
      this._viewportWidth = width;
    }
    if (Number.isFinite(height) && height > 0) {
      this._viewportHeight = height;
    }
  }

  getViewportWidth(): number {
    return this._viewportWidth;
  }

  getViewportHeight(): number {
    return this._viewportHeight;
  }

  setData(input: VerticalCursorLockInput): void {
    this._data = { ...input };
    this.updateAllViews();
    this._requestUpdate?.();
  }

  getData(): VerticalCursorLockInput {
    return { ...this._data };
  }

  getLockedTime(): number | null {
    return this._data.lockedTime;
  }

  computeX(): number | null {
    if (this._data.lockedTime === null || this._chart === null) {
      return null;
    }
    return timeToX(
      this._data.lockedTime,
      this._chart.timeScale(),
      this._data.bars,
      this._data.timeframeSec,
    );
  }

  updateAllViews(): void {
    this._cachedX = this.computeX();
  }

  getCachedX(): number | null {
    return this._cachedX;
  }

  paneViews(): readonly IPrimitivePaneView[] {
    return [this._paneView];
  }
}
