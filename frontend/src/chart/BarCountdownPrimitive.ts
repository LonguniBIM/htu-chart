import type {
  IPrimitivePaneRenderer,
  IPrimitivePaneView,
  ISeriesApi,
  ISeriesPrimitive,
  PrimitivePaneViewZOrder,
  SeriesAttachedParameter,
  SeriesType,
  Time,
} from "lightweight-charts";
import type { OhlcvBar } from "../api/types";
import { formatCountdownDuration, shouldShowCountdownBadge } from "./countdownClock";

type MediaCanvasTarget = Parameters<IPrimitivePaneRenderer["draw"]>[0];

export interface BarCountdownPrimitiveInput {
  showCountdown: boolean;
  lastPriceLabelVisible: boolean;
  replayActive: boolean;
  marketOpen: boolean;
  activeBarOpenUtc: number | null;
  latestBar: OhlcvBar | null;
  prevClose?: number | null | undefined;
  colorBarsOnPrevClose?: boolean | undefined;
  remainingSeconds: number | null;
  upColor: string;
  downColor: string;
  textColor?: string | undefined;
}

export interface BarCountdownViewData {
  y: number;
  priceText: string;
  countdownText: string;
  backgroundColor: string;
  textColor: string;
}

const DEFAULT_INPUT: BarCountdownPrimitiveInput = {
  showCountdown: true,
  lastPriceLabelVisible: true,
  replayActive: false,
  marketOpen: false,
  activeBarOpenUtc: null,
  latestBar: null,
  remainingSeconds: null,
  upColor: "#26a69a",
  downColor: "#ef5350",
  textColor: "#ffffff",
};

class BarCountdownRenderer implements IPrimitivePaneRenderer {
  private readonly _primitive: BarCountdownPrimitive;

  constructor(primitive: BarCountdownPrimitive) {
    this._primitive = primitive;
  }

  draw(target: MediaCanvasTarget): void {
    const view = this._primitive.getViewData();
    if (view === null) {
      return;
    }
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      const axisWidth = mediaSize.width;
      const axisHeight = mediaSize.height;
      if (!Number.isFinite(axisWidth) || !Number.isFinite(axisHeight) || axisWidth <= 0 || axisHeight <= 0) {
        return;
      }
      const pillHeight = 34;
      const clampedY = Math.max(
        1,
        Math.min(Math.max(1, axisHeight - pillHeight - 1), Math.round(view.y - pillHeight / 2))
      );

      context.save();
      context.fillStyle = view.backgroundColor;
      context.fillRect(0, clampedY, axisWidth, pillHeight);

      context.fillStyle = view.textColor;
      context.textAlign = "center";
      context.textBaseline = "middle";
      context.font = "600 11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
      context.fillText(view.priceText, axisWidth / 2, clampedY + 10);
      context.font = "500 10px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
      context.fillText(view.countdownText, axisWidth / 2, clampedY + 24);
      context.restore();
    });
  }
}

class BarCountdownPriceAxisPaneView implements IPrimitivePaneView {
  private readonly _renderer: BarCountdownRenderer;

  constructor(primitive: BarCountdownPrimitive) {
    this._renderer = new BarCountdownRenderer(primitive);
  }

  zOrder(): PrimitivePaneViewZOrder {
    return "top";
  }

  renderer(): IPrimitivePaneRenderer {
    return this._renderer;
  }
}

/**
 * Lightweight Charts v5 series primitive rendering a two-line price + bar-countdown pill
 * on the active price scale when authorized by `shouldShowCountdownBadge()`.
 */
export class BarCountdownPrimitive implements ISeriesPrimitive<Time> {
  private _series: ISeriesApi<SeriesType, Time> | null = null;
  private _requestUpdate: (() => void) | null = null;
  private readonly _priceAxisPaneView: BarCountdownPriceAxisPaneView;
  private _data: BarCountdownPrimitiveInput = { ...DEFAULT_INPUT };
  private _viewData: BarCountdownViewData | null = null;
  private _onVisibilityChange: ((visible: boolean) => void) | undefined;
  private _lastReportedVisibility: boolean | null = null;

  constructor(onVisibilityChange?: (visible: boolean) => void) {
    this._onVisibilityChange = onVisibilityChange;
    this._priceAxisPaneView = new BarCountdownPriceAxisPaneView(this);
  }

  attached(param: SeriesAttachedParameter<Time, SeriesType>): void {
    this._series = param.series;
    this._requestUpdate = param.requestUpdate;
    this.updateAllViews();
  }

  detached(): void {
    this._series = null;
    this._requestUpdate = null;
    this._viewData = null;
    this.reportVisibilityIfChanged(false);
  }

  setOnVisibilityChange(cb: ((visible: boolean) => void) | undefined): void {
    this._onVisibilityChange = cb;
  }

  setData(input: BarCountdownPrimitiveInput): void {
    this._data = { ...input };
    this.updateAllViews();
    this._requestUpdate?.();
  }

  requestRedraw(): void {
    this.updateAllViews();
    this._requestUpdate?.();
  }

  isBadgeVisible(): boolean {
    return this._viewData !== null;
  }

  getViewData(): BarCountdownViewData | null {
    return this._viewData;
  }

  updateAllViews(): void {
    const latestBar = this._data.latestBar;
    const rawCoord =
      this._series !== null && latestBar !== null
        ? this._series.priceToCoordinate(latestBar.close)
        : null;
    const hasValidPriceCoordinate = rawCoord !== null && Number.isFinite(rawCoord);

    const visible =
      shouldShowCountdownBadge({
        showCountdown: this._data.showCountdown,
        lastPriceLabelVisible: this._data.lastPriceLabelVisible,
        replayActive: this._data.replayActive,
        marketOpen: this._data.marketOpen,
        activeBarOpenUtc: this._data.activeBarOpenUtc,
        latestBarTime: latestBar?.time ?? null,
        hasValidPriceCoordinate,
      }) && this._data.remainingSeconds !== null;

    if (!visible || latestBar === null || rawCoord === null || this._data.remainingSeconds === null) {
      this._viewData = null;
      this.reportVisibilityIfChanged(false);
      return;
    }

    let priceText = latestBar.close.toFixed(2);
    if (this._series !== null && typeof this._series.priceFormatter === "function") {
      priceText = this._series.priceFormatter().format(latestBar.close);
    }

    const usePrevClose =
      Boolean(this._data.colorBarsOnPrevClose) &&
      this._data.prevClose !== null &&
      this._data.prevClose !== undefined &&
      Number.isFinite(this._data.prevClose);
    const refPrice = usePrevClose ? this._data.prevClose! : latestBar.open;
    const isUp = latestBar.close >= refPrice;
    this._viewData = {
      y: rawCoord,
      priceText,
      countdownText: formatCountdownDuration(this._data.remainingSeconds),
      backgroundColor: isUp ? this._data.upColor : this._data.downColor,
      textColor: this._data.textColor ?? "#ffffff",
    };
    this.reportVisibilityIfChanged(true);
  }

  priceAxisPaneViews(): readonly IPrimitivePaneView[] {
    return [this._priceAxisPaneView];
  }

  private reportVisibilityIfChanged(visible: boolean): void {
    if (this._lastReportedVisibility !== visible) {
      this._lastReportedVisibility = visible;
      this._onVisibilityChange?.(visible);
    }
  }
}
