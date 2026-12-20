"""Pure causal technical indicators and ICT market structure detectors (F08, R05, ARCH-001)."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    ValidationError,
    field_validator,
    model_validator,
)

from app.engine.bt7h import (
    BT7H_DEFAULT_COLOR,
    BT7HState,
    bt7h_zones_to_overlay_boxes,
    compute_bt7h_zones,
)
from app.engine.instruments import AssetClass, infer_asset_class, infer_root_symbol
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_bounds,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
    timeframe_seconds,
    vwap_session_open_utc,
)

CANONICAL_405M_CCI_PERIOD: int = 20
CANONICAL_405M_ATR_PERIOD: int = 5
CANONICAL_405M_ATR_MULT: float = 1.0
CANONICAL_405M_WARMUP: int = 20  # max(20, 5)
TREND_MAGIC_405M_CCI_SPIKE_THRESHOLD: float = 130.0
TREND_MAGIC_405M_AGE_CAUTION_THRESHOLD: int = 8


@dataclass(frozen=True)
class FVGZone:
    """Strictly causal 3-candle Fair Value Gap confirmed on bar i close."""

    direction: Literal["bullish", "bearish"]
    top: float
    bottom: float
    midpoint: float
    start_time: int
    end_time: int
    detected_at_time: int
    bar_index: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize FVGZone to a JSON-safe dictionary."""
        return {
            "direction": self.direction,
            "top": self.top,
            "bottom": self.bottom,
            "midpoint": self.midpoint,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "detected_at_time": self.detected_at_time,
            "bar_index": self.bar_index,
        }


@dataclass(frozen=True)
class OrderBlockZone:
    """Strictly causal Order Block confirmed at displacement bar i."""

    direction: Literal["bullish", "bearish"]
    top: float
    bottom: float
    start_time: int
    end_time: int
    detected_at_time: int
    bar_index: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize OrderBlockZone to a JSON-safe dictionary."""
        return {
            "direction": self.direction,
            "top": self.top,
            "bottom": self.bottom,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "detected_at_time": self.detected_at_time,
            "bar_index": self.bar_index,
        }


@dataclass(frozen=True)
class LiquiditySweepEvent:
    """Strictly causal prior swing high/low sweep event confirmed at bar i."""

    direction: Literal["bullish", "bearish"]
    level_price: float
    level_time: int
    sweep_extreme: float
    detected_at_time: int
    bar_index: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize LiquiditySweepEvent to a JSON-safe dictionary."""
        return {
            "direction": self.direction,
            "level_price": self.level_price,
            "level_time": self.level_time,
            "sweep_extreme": self.sweep_extreme,
            "detected_at_time": self.detected_at_time,
            "bar_index": self.bar_index,
        }


@dataclass(frozen=True)
class TrendMagicPoint:
    """Strictly causal Trend Magic output point for bar i."""

    time: int
    value: float
    is_bull: bool
    cci: float
    atr: float
    up_t: float
    down_t: float
    flipped: bool
    regime_bars: int = 1
    regime_flip_observed: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize TrendMagicPoint to a JSON-safe dictionary."""
        return {
            "time": self.time,
            "value": self.value,
            "is_bull": self.is_bull,
            "cci": self.cci,
            "atr": self.atr,
            "up_t": self.up_t,
            "down_t": self.down_t,
            "flipped": self.flipped,
        }


@dataclass(frozen=True)
class TrendMagicState:
    """Immutable committed Trend Magic state snapshot after bar i - 1."""

    prev_close: float | None = None
    prev_atr: float | None = None
    tr_window: tuple[float, ...] = ()
    src_window: tuple[float, ...] = ()
    bars_seen: int = 0
    prev_trend: float | None = None
    prev_is_bull: bool | None = None
    last_bar_time: int | None = None
    regime_bars: int = 0
    regime_flip_observed: bool = False


def _validate_positive_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be an integer >= 1, got {value!r}")
    return value


def ema(bars: Sequence[OHLCVBar], period: int) -> list[tuple[int, float]]:
    """Compute strictly causal Exponential Moving Average initialized via SMA(period)."""
    p = _validate_positive_int(period, "period")
    if len(bars) < p:
        return []

    sma = sum(float(bars[idx].close) for idx in range(p)) / float(p)
    current = sma
    result: list[tuple[int, float]] = [(bars[p - 1].time, current)]
    k = 2.0 / float(p + 1)
    one_minus_k = 1.0 - k
    for idx in range(p, len(bars)):
        current = float(bars[idx].close) * k + current * one_minus_k
        result.append((bars[idx].time, current))
    return result


def _rsi_value(avg_gain: float, avg_loss: float) -> float:
    if avg_gain == 0.0 and avg_loss == 0.0:
        return 50.0
    if avg_loss == 0.0:
        return 100.0
    if avg_gain == 0.0:
        return 0.0
    rs = avg_gain / avg_loss
    value = 100.0 - (100.0 / (1.0 + rs))
    return max(0.0, min(100.0, value))


def rsi(bars: Sequence[OHLCVBar], period: int = 14) -> list[tuple[int, float]]:
    """Compute strictly causal Wilder-smoothed Relative Strength Index in [0.0, 100.0]."""
    p = _validate_positive_int(period, "period")
    if len(bars) <= p:
        return []

    gain_sum = 0.0
    loss_sum = 0.0
    for idx in range(1, p + 1):
        delta = float(bars[idx].close) - float(bars[idx - 1].close)
        if delta > 0.0:
            gain_sum += delta
        elif delta < 0.0:
            loss_sum += -delta

    avg_gain = gain_sum / float(p)
    avg_loss = loss_sum / float(p)
    result: list[tuple[int, float]] = [(bars[p].time, _rsi_value(avg_gain, avg_loss))]

    p_minus_1 = float(p - 1)
    p_float = float(p)
    for idx in range(p + 1, len(bars)):
        delta = float(bars[idx].close) - float(bars[idx - 1].close)
        gain = delta if delta > 0.0 else 0.0
        loss = -delta if delta < 0.0 else 0.0
        avg_gain = (avg_gain * p_minus_1 + gain) / p_float
        avg_loss = (avg_loss * p_minus_1 + loss) / p_float
        result.append((bars[idx].time, _rsi_value(avg_gain, avg_loss)))
    return result


def session_vwap(bars: Sequence[OHLCVBar]) -> list[tuple[int, float]]:
    """Compute CME Globex 18:00 America/New_York session-resetting VWAP (R05)."""
    if not bars:
        return []

    result: list[tuple[int, float]] = []
    current_session: int | None = None
    cum_pv = Decimal("0")
    cum_vol = Decimal("0")
    three = Decimal("3")
    zero = Decimal("0")

    for bar in bars:
        sess_open = vwap_session_open_utc(bar.time)
        if sess_open != current_session:
            current_session = sess_open
            cum_pv = Decimal("0")
            cum_vol = Decimal("0")

        tp = (
            Decimal(str(float(bar.high)))
            + Decimal(str(float(bar.low)))
            + Decimal(str(float(bar.close)))
        ) / three
        vol = Decimal(str(float(bar.volume)))
        cum_pv += tp * vol
        cum_vol += vol
        vwap_val = float(cum_pv / cum_vol) if cum_vol > zero else float(tp)
        result.append((bar.time, vwap_val))

    return result


def _validate_trend_magic_params(
    *,
    cci_period: int,
    atr_period: int,
    atr_multiplier: float,
    use_typical_price: bool,
    atr_smoothing: Literal["sma", "rma"],
    reset_on_flip: bool = False,
) -> tuple[int, int, float]:
    cci_p = _validate_positive_int(cci_period, "cci_period")
    atr_p = _validate_positive_int(atr_period, "atr_period")
    mult = _coerce_finite_float(atr_multiplier, "atr_multiplier", exclusive_min=0.0)
    if not isinstance(use_typical_price, bool):
        raise ValueError(f"use_typical_price must be a bool, got {use_typical_price!r}")
    if atr_smoothing not in {"sma", "rma"}:
        raise ValueError(f"atr_smoothing must be 'sma' or 'rma', got {atr_smoothing!r}")
    if not isinstance(reset_on_flip, bool):
        raise ValueError(f"reset_on_flip must be a bool, got {reset_on_flip!r}")
    return cci_p, atr_p, mult


def step_trend_magic(
    state: TrendMagicState | None,
    bar: OHLCVBar,
    *,
    cci_period: int = 20,
    atr_period: int = 5,
    atr_multiplier: float = 1.0,
    use_typical_price: bool = True,
    atr_smoothing: Literal["sma", "rma"] = "sma",
    reset_on_flip: bool = False,
) -> tuple[TrendMagicState, TrendMagicPoint | None]:
    """Advance Trend Magic state purely by one bar without mutating prior state."""
    cci_p, atr_p, mult = _validate_trend_magic_params(
        cci_period=cci_period,
        atr_period=atr_period,
        atr_multiplier=atr_multiplier,
        use_typical_price=use_typical_price,
        atr_smoothing=atr_smoothing,
        reset_on_flip=reset_on_flip,
    )
    cur = TrendMagicState() if state is None else state
    if not isinstance(cur, TrendMagicState):
        raise ValueError("state must be TrendMagicState or None")
    _validate_eval_bar(bar, label="bar", prev_time=cur.last_bar_time)

    high = float(bar.high)
    low = float(bar.low)
    close = float(bar.close)

    tr_t = (
        (high - low)
        if cur.prev_close is None
        else max(high - low, abs(high - cur.prev_close), abs(low - cur.prev_close))
    )
    next_bars_seen = cur.bars_seen + 1
    next_tr_window = (cur.tr_window + (tr_t,))[-atr_p:]

    atr_t: float | None = None
    if atr_smoothing == "sma":
        if len(next_tr_window) == atr_p:
            atr_t = sum(next_tr_window) / float(atr_p)
    else:
        if next_bars_seen == atr_p:
            atr_t = sum(next_tr_window) / float(atr_p)
        elif next_bars_seen > atr_p:
            if cur.prev_atr is None:
                raise ValueError("Invalid TrendMagicState: prev_atr is required for rma after seed")
            atr_t = (cur.prev_atr * float(atr_p - 1) + tr_t) / float(atr_p)

    src_t = (high + low + close) / 3.0 if use_typical_price else close
    next_src_window = (cur.src_window + (src_t,))[-cci_p:]
    cci_t: float | None = None
    if len(next_src_window) == cci_p:
        mean = sum(next_src_window) / float(cci_p)
        md = sum(abs(x - mean) for x in next_src_window) / float(cci_p)
        cci_t = 0.0 if md == 0.0 else (src_t - mean) / (0.015 * md)

    point: TrendMagicPoint | None = None
    next_trend = cur.prev_trend
    next_is_bull = cur.prev_is_bull
    next_regime_bars = cur.regime_bars
    next_regime_flip_observed = cur.regime_flip_observed

    if atr_t is not None and cci_t is not None:
        up_t = low - atr_t * mult
        down_t = high + atr_t * mult
        is_bull = cci_t >= 0.0

        if cur.prev_trend is None or cur.prev_is_bull is None:
            magic = up_t if is_bull else down_t
            flipped = False
            next_regime_bars = 1
            next_regime_flip_observed = False
        else:
            flipped = is_bull != cur.prev_is_bull
            if flipped and reset_on_flip:
                magic = up_t if is_bull else down_t
            elif is_bull:
                magic = max(up_t, cur.prev_trend)
            else:
                magic = min(down_t, cur.prev_trend)

            if flipped:
                next_regime_bars = 1
                next_regime_flip_observed = True
            else:
                next_regime_bars = max(1, cur.regime_bars) + 1
                next_regime_flip_observed = cur.regime_flip_observed

        point = TrendMagicPoint(
            time=bar.time,
            value=magic,
            is_bull=is_bull,
            cci=cci_t,
            atr=atr_t,
            up_t=up_t,
            down_t=down_t,
            flipped=flipped,
            regime_bars=next_regime_bars,
            regime_flip_observed=next_regime_flip_observed,
        )
        next_trend = magic
        next_is_bull = is_bull

    next_state = TrendMagicState(
        prev_close=close,
        prev_atr=atr_t,
        tr_window=next_tr_window,
        src_window=next_src_window,
        bars_seen=next_bars_seen,
        prev_trend=next_trend,
        prev_is_bull=next_is_bull,
        last_bar_time=bar.time,
        regime_bars=next_regime_bars,
        regime_flip_observed=next_regime_flip_observed,
    )
    return next_state, point


def trend_magic(
    bars: Sequence[OHLCVBar],
    *,
    cci_period: int = 20,
    atr_period: int = 5,
    atr_multiplier: float = 1.0,
    use_typical_price: bool = True,
    atr_smoothing: Literal["sma", "rma"] = "sma",
    reset_on_flip: bool = False,
) -> list[TrendMagicPoint]:
    """Compute strictly causal TopstepX / LuxAlgo Trend Magic points across `bars`."""
    _validate_trend_magic_params(
        cci_period=cci_period,
        atr_period=atr_period,
        atr_multiplier=atr_multiplier,
        use_typical_price=use_typical_price,
        atr_smoothing=atr_smoothing,
        reset_on_flip=reset_on_flip,
    )
    _validate_eval_bars(bars)

    state: TrendMagicState | None = None
    points: list[TrendMagicPoint] = []
    for bar in bars:
        state, point = step_trend_magic(
            state,
            bar,
            cci_period=cci_period,
            atr_period=atr_period,
            atr_multiplier=atr_multiplier,
            use_typical_price=use_typical_price,
            atr_smoothing=atr_smoothing,
            reset_on_flip=reset_on_flip,
        )
        if point is not None:
            points.append(point)
    return points


TrendMagicMtfRowStatus = Literal[
    "ok",
    "warmup",
    "stale",
    "incomplete",
    "no_data",
    "corrupted",
]
TrendMagic405mGateLevel = Literal["ok", "caution", "block", "unavailable"]
TrendMagic405mAgeCertainty = Literal["exact", "lower_bound", "unavailable"]
TrendMagic405mDirection = Literal["LONG", "SHORT"]
TrendMagic405mReasonCode = Literal[
    "ok",
    "cci_spike",
    "late_trend",
    "age_unproven",
    "fx_tm405_align",
    "unavailable",
]


@dataclass(frozen=True)
class TrendMagicMtfTimeframeInput:
    """Per-timeframe causal bars and calendar/quality metadata for Trend Magic MTF table."""

    timeframe: str
    closed_bars: Sequence[OHLCVBar] = ()
    forming_bar: OHLCVBar | None = None
    expected_closed_end_utc: int | None = None
    missing_bucket_count: int = 0
    corrupted: bool = False
    root_symbol: str | None = None
    closed_corrupted: bool | None = None


@dataclass(frozen=True)
class Canonical405mGateNormalized:
    """Result of strict bucket-aligned, closed-only 405m Gate normalization."""

    canonical_status: TrendMagicMtfRowStatus
    valid_bars: tuple[OHLCVBar, ...]
    source_bar_time: int | None
    source_bar_close_utc: int | None


@dataclass(frozen=True)
class TrendMagic405mGate:
    """Canonical 405m Gate advisory verdict shared by Chart UI and Telegram."""

    asset_class: AssetClass
    rule_profile: str
    level: TrendMagic405mGateLevel
    reason_code: TrendMagic405mReasonCode
    action_label: str
    allowed_directions: tuple[TrendMagic405mDirection, ...]
    blocked_direction: TrendMagic405mDirection | None
    affected_direction: TrendMagic405mDirection | None
    tm_dir: Literal["bull", "bear"] | None
    tm_age: int | None
    age_certainty: TrendMagic405mAgeCertainty
    cci: float | None
    show_exhaustion_metrics: bool
    source_status: TrendMagicMtfRowStatus
    source_bar_time: int | None
    source_bar_close_utc: int | None

    def to_dict(self) -> dict[str, Any]:
        """Serialize TrendMagic405mGate to a JSON-safe dictionary."""
        return {
            "asset_class": self.asset_class,
            "rule_profile": self.rule_profile,
            "level": self.level,
            "reason_code": self.reason_code,
            "action_label": self.action_label,
            "allowed_directions": list(self.allowed_directions),
            "blocked_direction": self.blocked_direction,
            "affected_direction": self.affected_direction,
            "tm_dir": self.tm_dir,
            "tm_age": self.tm_age,
            "age_certainty": self.age_certainty,
            "cci": self.cci,
            "show_exhaustion_metrics": self.show_exhaustion_metrics,
            "source_status": self.source_status,
            "source_bar_time": self.source_bar_time,
            "source_bar_close_utc": self.source_bar_close_utc,
        }


def format_gate_405m_cci_display(
    cci: float | None,
    *,
    level: TrendMagic405mGateLevel,
) -> str:
    """Format canonical 405m Gate CCI display string (handles >130 / <-130 spike boundary)."""
    if cci is None or not math.isfinite(cci):
        return "—"
    if level == "block" and abs(cci) < 130.5:
        return ">130" if cci > 0.0 else "<-130"
    return f"{cci:+.0f}"


def _extract_valid_405m_ohlc(bar: OHLCVBar) -> tuple[float, float, float, float] | None:
    raw = (bar.open, bar.high, bar.low, bar.close)
    if any(isinstance(v, bool) for v in raw):
        return None
    try:
        op, hi, lo, cl = (float(v) for v in raw)
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(v) and v > 0.0 for v in (op, hi, lo, cl)):
        return None
    if not (lo <= op <= hi and lo <= cl <= hi and lo <= hi):
        return None
    return (op, hi, lo, cl)


def normalize_canonical_405m_gate_input(
    closed_bars: Sequence[OHLCVBar],
    *,
    root_symbol: str | None = None,
    effective_as_of_utc: int | None = None,
    expected_closed_end_utc: int | None = None,
    closed_corrupted: bool = False,
) -> Canonical405mGateNormalized:
    """Normalize closed 405m bars into distinct aligned tradable buckets <= effective_as_of_utc."""
    if closed_corrupted:
        return Canonical405mGateNormalized(
            canonical_status="corrupted",
            valid_bars=(),
            source_bar_time=None,
            source_bar_close_utc=None,
        )

    eff_expected_end = expected_closed_end_utc
    if eff_expected_end is None and effective_as_of_utc is not None:
        eff_expected_end = latest_closed_bucket_end_utc(
            effective_as_of_utc,
            "405m",
            root_symbol=root_symbol,
        )

    by_open: dict[int, OHLCVBar] = {}
    for bar in closed_bars:
        if not isinstance(bar, OHLCVBar) or bar.is_closed is not True:
            continue
        if isinstance(bar.time, bool) or not isinstance(bar.time, int):
            return Canonical405mGateNormalized(
                canonical_status="corrupted",
                valid_bars=(),
                source_bar_time=None,
                source_bar_close_utc=None,
            )
        b_open, b_close = bucket_bounds(bar.time, "405m", root_symbol=root_symbol)
        if bar.time != b_open:
            continue
        if not has_open_session_in_range(b_open, b_close, root_symbol=root_symbol):
            continue
        if effective_as_of_utc is not None and b_close > effective_as_of_utc:
            continue

        ohlc = _extract_valid_405m_ohlc(bar)
        if ohlc is None:
            return Canonical405mGateNormalized(
                canonical_status="corrupted",
                valid_bars=(),
                source_bar_time=None,
                source_bar_close_utc=None,
            )
        existing = by_open.get(b_open)
        if existing is not None:
            existing_ohlc = (
                float(existing.open),
                float(existing.high),
                float(existing.low),
                float(existing.close),
            )
            if ohlc != existing_ohlc:
                return Canonical405mGateNormalized(
                    canonical_status="corrupted",
                    valid_bars=(),
                    source_bar_time=None,
                    source_bar_close_utc=None,
                )
            continue
        by_open[b_open] = bar

    if not by_open:
        return Canonical405mGateNormalized(
            canonical_status="no_data",
            valid_bars=(),
            source_bar_time=None,
            source_bar_close_utc=None,
        )

    valid_bars = tuple(by_open[ts] for ts in sorted(by_open))
    last_open = valid_bars[-1].time
    _, last_close = bucket_bounds(last_open, "405m", root_symbol=root_symbol)

    if (
        eff_expected_end is not None
        and last_close < eff_expected_end
        and has_open_session_in_range(last_close, eff_expected_end, root_symbol=root_symbol)
    ):
        canonical_status: TrendMagicMtfRowStatus = "stale"
    elif len(valid_bars) < CANONICAL_405M_WARMUP:
        canonical_status = "warmup"
    else:
        canonical_status = "ok"

    return Canonical405mGateNormalized(
        canonical_status=canonical_status,
        valid_bars=valid_bars,
        source_bar_time=last_open,
        source_bar_close_utc=last_close,
    )


def evaluate_trend_magic_405m_gate(
    *,
    asset_class: AssetClass,
    cci_valid: bool,
    tm_dir: Literal["bull", "bear"] | None,
    tm_age: int | None,
    age_certainty: TrendMagic405mAgeCertainty,
    cci: float | None,
    source_status: TrendMagicMtfRowStatus,
    source_bar_time: int | None,
    source_bar_close_utc: int | None,
) -> TrendMagic405mGate:
    """Evaluate pure 10-row FUT/FX 405m Gate truth table."""
    show_exhaustion = asset_class == "FUT"
    rule_profile = "fut_exhaustion" if asset_class == "FUT" else "fx_tm405_align"

    valid_inputs = (
        cci_valid
        and tm_dir in {"bull", "bear"}
        and tm_age is not None
        and not isinstance(tm_age, bool)
        and tm_age >= 1
        and age_certainty in {"exact", "lower_bound"}
        and cci is not None
        and not isinstance(cci, bool)
        and math.isfinite(cci)
    )

    if (
        not valid_inputs
        or tm_dir not in {"bull", "bear"}
        or tm_age is None
        or cci is None
    ):
        return TrendMagic405mGate(
            asset_class=asset_class,
            rule_profile=rule_profile,
            level="unavailable",
            reason_code="unavailable",
            action_label="GATE N/A",
            allowed_directions=("LONG", "SHORT"),
            blocked_direction=None,
            affected_direction=None,
            tm_dir=None,
            tm_age=None,
            age_certainty="unavailable",
            cci=None,
            show_exhaustion_metrics=show_exhaustion,
            source_status=source_status,
            source_bar_time=source_bar_time,
            source_bar_close_utc=source_bar_close_utc,
        )

    cci_val = float(cci)

    if asset_class == "FX":
        if tm_dir == "bull":
            return TrendMagic405mGate(
                asset_class="FX",
                rule_profile=rule_profile,
                level="ok",
                reason_code="fx_tm405_align",
                action_label="ONLY LONG (TM405 ↑)",
                allowed_directions=("LONG",),
                blocked_direction="SHORT",
                affected_direction="SHORT",
                tm_dir=tm_dir,
                tm_age=tm_age,
                age_certainty=age_certainty,
                cci=cci_val,
                show_exhaustion_metrics=False,
                source_status=source_status,
                source_bar_time=source_bar_time,
                source_bar_close_utc=source_bar_close_utc,
            )
        return TrendMagic405mGate(
            asset_class="FX",
            rule_profile=rule_profile,
            level="ok",
            reason_code="fx_tm405_align",
            action_label="ONLY SHORT (TM405 ↓)",
            allowed_directions=("SHORT",),
            blocked_direction="LONG",
            affected_direction="LONG",
            tm_dir=tm_dir,
            tm_age=tm_age,
            age_certainty=age_certainty,
            cci=cci_val,
            show_exhaustion_metrics=False,
            source_status=source_status,
            source_bar_time=source_bar_time,
            source_bar_close_utc=source_bar_close_utc,
        )

    signed_cci = cci_val if tm_dir == "bull" else -cci_val
    if signed_cci > TREND_MAGIC_405M_CCI_SPIKE_THRESHOLD:
        if tm_dir == "bull":
            return TrendMagic405mGate(
                asset_class="FUT",
                rule_profile=rule_profile,
                level="block",
                reason_code="cci_spike",
                action_label="NO LONG (Spike)",
                allowed_directions=("SHORT",),
                blocked_direction="LONG",
                affected_direction="LONG",
                tm_dir=tm_dir,
                tm_age=tm_age,
                age_certainty=age_certainty,
                cci=cci_val,
                show_exhaustion_metrics=True,
                source_status=source_status,
                source_bar_time=source_bar_time,
                source_bar_close_utc=source_bar_close_utc,
            )
        return TrendMagic405mGate(
            asset_class="FUT",
            rule_profile=rule_profile,
            level="block",
            reason_code="cci_spike",
            action_label="NO SHORT (Spike)",
            allowed_directions=("LONG",),
            blocked_direction="SHORT",
            affected_direction="SHORT",
            tm_dir=tm_dir,
            tm_age=tm_age,
            age_certainty=age_certainty,
            cci=cci_val,
            show_exhaustion_metrics=True,
            source_status=source_status,
            source_bar_time=source_bar_time,
            source_bar_close_utc=source_bar_close_utc,
        )

    if tm_age >= TREND_MAGIC_405M_AGE_CAUTION_THRESHOLD:
        if tm_dir == "bull":
            return TrendMagic405mGate(
                asset_class="FUT",
                rule_profile=rule_profile,
                level="caution",
                reason_code="late_trend",
                action_label="CAUTION LONG (Late)",
                allowed_directions=("LONG", "SHORT"),
                blocked_direction=None,
                affected_direction="LONG",
                tm_dir=tm_dir,
                tm_age=tm_age,
                age_certainty=age_certainty,
                cci=cci_val,
                show_exhaustion_metrics=True,
                source_status=source_status,
                source_bar_time=source_bar_time,
                source_bar_close_utc=source_bar_close_utc,
            )
        return TrendMagic405mGate(
            asset_class="FUT",
            rule_profile=rule_profile,
            level="caution",
            reason_code="late_trend",
            action_label="CAUTION SHORT (Late)",
            allowed_directions=("LONG", "SHORT"),
            blocked_direction=None,
            affected_direction="SHORT",
            tm_dir=tm_dir,
            tm_age=tm_age,
            age_certainty=age_certainty,
            cci=cci_val,
            show_exhaustion_metrics=True,
            source_status=source_status,
            source_bar_time=source_bar_time,
            source_bar_close_utc=source_bar_close_utc,
        )

    if age_certainty == "lower_bound":
        return TrendMagic405mGate(
            asset_class="FUT",
            rule_profile=rule_profile,
            level="unavailable",
            reason_code="age_unproven",
            action_label="GATE N/A (Age?)",
            allowed_directions=("LONG", "SHORT"),
            blocked_direction=None,
            affected_direction=None,
            tm_dir=tm_dir,
            tm_age=tm_age,
            age_certainty=age_certainty,
            cci=cci_val,
            show_exhaustion_metrics=True,
            source_status=source_status,
            source_bar_time=source_bar_time,
            source_bar_close_utc=source_bar_close_utc,
        )

    return TrendMagic405mGate(
        asset_class="FUT",
        rule_profile=rule_profile,
        level="ok",
        reason_code="ok",
        action_label="OK (2-Way)",
        allowed_directions=("LONG", "SHORT"),
        blocked_direction=None,
        affected_direction=None,
        tm_dir=tm_dir,
        tm_age=tm_age,
        age_certainty=age_certainty,
        cci=cci_val,
        show_exhaustion_metrics=True,
        source_status=source_status,
        source_bar_time=source_bar_time,
        source_bar_close_utc=source_bar_close_utc,
    )


def compute_canonical_405m_gate_from_bars(
    closed_bars: Sequence[OHLCVBar],
    *,
    root_symbol: str | None = None,
    asset_class: AssetClass = "FUT",
    effective_as_of_utc: int | None = None,
    expected_closed_end_utc: int | None = None,
    closed_corrupted: bool = False,
) -> TrendMagic405mGate:
    """Compute canonical closed-only TrendMagic405mGate from 405m bars."""
    try:
        norm = normalize_canonical_405m_gate_input(
            closed_bars,
            root_symbol=root_symbol,
            effective_as_of_utc=effective_as_of_utc,
            expected_closed_end_utc=expected_closed_end_utc,
            closed_corrupted=closed_corrupted,
        )
        if norm.canonical_status != "ok":
            return evaluate_trend_magic_405m_gate(
                asset_class=asset_class,
                cci_valid=False,
                tm_dir=None,
                tm_age=None,
                age_certainty="unavailable",
                cci=None,
                source_status=norm.canonical_status,
                source_bar_time=norm.source_bar_time,
                source_bar_close_utc=norm.source_bar_close_utc,
            )

        valid_bars = norm.valid_bars
        last_gap_idx = 0
        for idx in range(1, len(valid_bars)):
            _, prev_close = bucket_bounds(
                valid_bars[idx - 1].time, "405m", root_symbol=root_symbol
            )
            if has_open_session_in_range(
                prev_close, valid_bars[idx].time, root_symbol=root_symbol
            ):
                last_gap_idx = idx

        clean_suffix = valid_bars[last_gap_idx:]
        if len(clean_suffix) < CANONICAL_405M_WARMUP:
            return evaluate_trend_magic_405m_gate(
                asset_class=asset_class,
                cci_valid=False,
                tm_dir=None,
                tm_age=None,
                age_certainty="unavailable",
                cci=None,
                source_status="incomplete",
                source_bar_time=norm.source_bar_time,
                source_bar_close_utc=norm.source_bar_close_utc,
            )

        state: TrendMagicState | None = None
        last_point: TrendMagicPoint | None = None
        for bar in clean_suffix:
            state, pt = step_trend_magic(
                state,
                bar,
                cci_period=CANONICAL_405M_CCI_PERIOD,
                atr_period=CANONICAL_405M_ATR_PERIOD,
                atr_multiplier=CANONICAL_405M_ATR_MULT,
                use_typical_price=True,
                atr_smoothing="sma",
                reset_on_flip=False,
            )
            if pt is not None:
                last_point = pt
    except (TypeError, ValueError):
        return evaluate_trend_magic_405m_gate(
            asset_class=asset_class,
            cci_valid=False,
            tm_dir=None,
            tm_age=None,
            age_certainty="unavailable",
            cci=None,
            source_status="corrupted",
            source_bar_time=None,
            source_bar_close_utc=None,
        )

    if last_point is None or not math.isfinite(last_point.cci):
        return evaluate_trend_magic_405m_gate(
            asset_class=asset_class,
            cci_valid=False,
            tm_dir=None,
            tm_age=None,
            age_certainty="unavailable",
            cci=None,
            source_status="corrupted",
            source_bar_time=None,
            source_bar_close_utc=None,
        )

    tm_dir: Literal["bull", "bear"] = "bull" if last_point.is_bull else "bear"
    age_certainty: TrendMagic405mAgeCertainty = (
        "exact" if last_point.regime_flip_observed else "lower_bound"
    )
    return evaluate_trend_magic_405m_gate(
        asset_class=asset_class,
        cci_valid=True,
        tm_dir=tm_dir,
        tm_age=last_point.regime_bars,
        age_certainty=age_certainty,
        cci=float(last_point.cci),
        source_status="ok",
        source_bar_time=norm.source_bar_time,
        source_bar_close_utc=norm.source_bar_close_utc,
    )


def _coerce_mtf_tf_input(
    tf_key: str | None,
    raw: TrendMagicMtfTimeframeInput | Mapping[str, Any],
) -> TrendMagicMtfTimeframeInput:
    if isinstance(raw, TrendMagicMtfTimeframeInput):
        norm_tf = normalize_timeframe(raw.timeframe)
        if tf_key is not None and normalize_timeframe(tf_key) != norm_tf:
            raise ValueError(
                f"Mismatched MTF input key {tf_key!r} for timeframe {raw.timeframe!r}"
            )
        return raw
    if not isinstance(raw, Mapping):
        raise ValueError(
            "MTF timeframe input must be TrendMagicMtfTimeframeInput or mapping, "
            f"got {type(raw).__name__}"
        )
    raw_tf = raw.get("timeframe", tf_key)
    if raw_tf is None:
        raise ValueError("MTF timeframe input requires 'timeframe'")
    raw_closed_corrupted = raw.get("closed_corrupted")
    return TrendMagicMtfTimeframeInput(
        timeframe=normalize_timeframe(str(raw_tf)),
        closed_bars=raw.get("closed_bars", ()),
        forming_bar=raw.get("forming_bar"),
        expected_closed_end_utc=raw.get("expected_closed_end_utc"),
        missing_bucket_count=int(raw.get("missing_bucket_count", 0)),
        corrupted=bool(raw.get("corrupted", False)),
        closed_corrupted=(
            None if raw_closed_corrupted is None else bool(raw_closed_corrupted)
        ),
        root_symbol=raw.get("root_symbol"),
    )


def _compute_trend_magic_mtf_row(
    rule: TrendMagicDetectionRule,
    item: TrendMagicMtfTimeframeInput,
    *,
    default_root_symbol: str | None,
) -> dict[str, Any]:
    tf = normalize_timeframe(item.timeframe)
    if (
        isinstance(item.missing_bucket_count, bool)
        or not isinstance(item.missing_bucket_count, int)
        or item.missing_bucket_count < 0
    ):
        raise ValueError(
            f"missing_bucket_count must be an integer >= 0, got {item.missing_bucket_count!r}"
        )
    if item.expected_closed_end_utc is not None and (
        isinstance(item.expected_closed_end_utc, bool)
        or not isinstance(item.expected_closed_end_utc, int)
    ):
        raise ValueError(
            "expected_closed_end_utc must be an integer or None, "
            f"got {item.expected_closed_end_utc!r}"
        )

    if item.corrupted:
        return {
            "timeframe": tf,
            "level": None,
            "is_bull": None,
            "direction": None,
            "bar_time": None,
            "bar_close_time": None,
            "is_forming": False,
            "status": "corrupted",
        }

    closed_bars = [bar for bar in item.closed_bars if bar.is_closed]
    forming_bar = item.forming_bar
    if forming_bar is not None:
        _validate_eval_bar(forming_bar, label="forming_bar")

    eligible_bar_count = len(closed_bars) + (1 if forming_bar is not None else 0)
    if eligible_bar_count == 0:
        return {
            "timeframe": tf,
            "level": None,
            "is_bull": None,
            "direction": None,
            "bar_time": None,
            "bar_close_time": None,
            "is_forming": False,
            "status": "no_data",
        }

    row_root = item.root_symbol if item.root_symbol is not None else default_root_symbol
    committed_state: TrendMagicState | None = None
    last_closed_point: TrendMagicPoint | None = None
    for bar in closed_bars:
        committed_state, pt = step_trend_magic(
            committed_state,
            bar,
            cci_period=rule.cci_period,
            atr_period=rule.atr_period,
            atr_multiplier=rule.atr_multiplier,
            use_typical_price=rule.use_typical_price,
            atr_smoothing=rule.atr_smoothing,
            reset_on_flip=rule.reset_on_flip,
        )
        if pt is not None:
            last_closed_point = pt

    is_forming = forming_bar is not None
    if forming_bar is not None:
        _, display_point = step_trend_magic(
            committed_state,
            forming_bar,
            cci_period=rule.cci_period,
            atr_period=rule.atr_period,
            atr_multiplier=rule.atr_multiplier,
            use_typical_price=rule.use_typical_price,
            atr_smoothing=rule.atr_smoothing,
            reset_on_flip=rule.reset_on_flip,
        )
        display_bar = forming_bar
    else:
        display_point = last_closed_point
        display_bar = closed_bars[-1]

    _, bar_close_time = bucket_bounds(display_bar.time, tf, root_symbol=row_root)
    last_closed_close_utc = (
        bucket_bounds(closed_bars[-1].time, tf, root_symbol=row_root)[1]
        if closed_bars
        else None
    )

    warmup_needed = max(rule.cci_period, rule.atr_period)
    if eligible_bar_count < warmup_needed or display_point is None:
        return {
            "timeframe": tf,
            "level": None,
            "is_bull": None,
            "direction": None,
            "bar_time": display_bar.time,
            "bar_close_time": bar_close_time,
            "is_forming": is_forming,
            "status": "warmup",
        }

    status: TrendMagicMtfRowStatus
    if item.expected_closed_end_utc is not None and (
        last_closed_close_utc is None or last_closed_close_utc < item.expected_closed_end_utc
    ):
        status = "stale"
    elif item.missing_bucket_count > 0:
        status = "incomplete"
    else:
        status = "ok"

    return {
        "timeframe": tf,
        "level": display_point.value,
        "is_bull": display_point.is_bull,
        "direction": "bull" if display_point.is_bull else "bear",
        "bar_time": display_bar.time,
        "bar_close_time": bar_close_time,
        "is_forming": is_forming,
        "status": status,
    }


def compute_trend_magic_mtf_table(
    rule: TrendMagicDetectionRule,
    tf_inputs: (
        Mapping[str, TrendMagicMtfTimeframeInput | Mapping[str, Any]]
        | Sequence[TrendMagicMtfTimeframeInput | Mapping[str, Any]]
    ),
    *,
    indicator_id: str | None = None,
    playback_mode: Literal["live", "replay"] | None = None,
    contract_id: str = "",
    live_mode: bool = False,
    pane_timeframe: str = "5m",
    replay_cursor_time: int | None = None,
    replay_cutoff_utc: int | None = None,
    as_of_time: int | None = None,
    root_symbol: str | None = None,
) -> dict[str, Any]:
    """Compute an AgentIndicatorTable ('trend_magic_mtf') from per-TF causal bars."""
    if not isinstance(rule, TrendMagicDetectionRule):
        raise ValueError("rule must be a TrendMagicDetectionRule")

    by_tf: dict[str, TrendMagicMtfTimeframeInput] = {}
    if isinstance(tf_inputs, Mapping):
        for raw_key, raw_item in tf_inputs.items():
            coerced = _coerce_mtf_tf_input(str(raw_key), raw_item)
            by_tf[normalize_timeframe(coerced.timeframe)] = coerced
    else:
        for raw_item in tf_inputs:
            coerced = _coerce_mtf_tf_input(None, raw_item)
            by_tf[normalize_timeframe(coerced.timeframe)] = coerced

    rows: list[dict[str, Any]] = []
    for tf in rule.mtf_timeframes:
        norm_tf = normalize_timeframe(tf)
        item = by_tf.get(norm_tf) or TrendMagicMtfTimeframeInput(timeframe=norm_tf)
        try:
            row = _compute_trend_magic_mtf_row(
                rule,
                item,
                default_root_symbol=root_symbol,
            )
        except ValueError:
            row = {
                "timeframe": norm_tf,
                "level": None,
                "is_bull": None,
                "direction": None,
                "bar_time": None,
                "bar_close_time": None,
                "is_forming": False,
                "status": "corrupted",
            }
        rows.append(row)

    eff_base_id = (
        indicator_id.strip()
        if isinstance(indicator_id, str) and indicator_id.strip()
        else f"trend-magic-{rule.cci_period}-{rule.atr_period}"
    )
    eff_playback: Literal["live", "replay"] = (
        playback_mode
        if playback_mode is not None
        else ("replay" if replay_cursor_time is not None else "live")
    )
    eff_as_of_time = as_of_time
    if eff_as_of_time is None and eff_playback == "replay":
        eff_as_of_time = (
            replay_cutoff_utc if replay_cutoff_utc is not None else replay_cursor_time
        )

    norm_tfs = [normalize_timeframe(tf) for tf in rule.mtf_timeframes]
    gate_405m_dict: dict[str, Any] | None = None
    if "405m" in norm_tfs:
        item_405m = by_tf.get("405m") or TrendMagicMtfTimeframeInput(timeframe="405m")
        gate_root = item_405m.root_symbol if item_405m.root_symbol is not None else root_symbol
        if gate_root is None and contract_id:
            gate_root = infer_root_symbol(contract_id)
        gate_asset_class = infer_asset_class(gate_root, contract_id)
        gate_closed_corrupted = (
            item_405m.closed_corrupted
            if item_405m.closed_corrupted is not None
            else bool(item_405m.corrupted)
        )
        gate_as_of_utc = (
            replay_cutoff_utc if replay_cutoff_utc is not None else eff_as_of_time
        )
        gate_expected_closed_end_utc = (
            latest_closed_bucket_end_utc(gate_as_of_utc, "405m", root_symbol=gate_root)
            if gate_as_of_utc is not None
            else item_405m.expected_closed_end_utc
        )
        gate_405m_dict = compute_canonical_405m_gate_from_bars(
            item_405m.closed_bars,
            root_symbol=gate_root,
            asset_class=gate_asset_class,
            effective_as_of_utc=gate_as_of_utc,
            expected_closed_end_utc=gate_expected_closed_end_utc,
            closed_corrupted=gate_closed_corrupted,
        ).to_dict()

    return {
        "id": f"{eff_base_id}-mtf-table",
        "indicator_id": eff_base_id,
        "kind": "trend_magic_mtf",
        "position": rule.mtf_table_position,
        "playback_mode": eff_playback,
        "contract_id": contract_id,
        "live_mode": bool(live_mode),
        "pane_timeframe": normalize_timeframe(pane_timeframe),
        "replay_cursor_time": replay_cursor_time,
        "replay_cutoff_utc": replay_cutoff_utc,
        "as_of_time": eff_as_of_time,
        "rows": rows,
        "gate_405m": gate_405m_dict,
    }


def _validate_fvg_thresholds(min_gap_ticks: float, tick_size: float) -> float:
    if isinstance(min_gap_ticks, bool) or not isinstance(min_gap_ticks, (int, float)):
        raise ValueError(f"min_gap_ticks must be numeric, got {min_gap_ticks!r}")
    if isinstance(tick_size, bool) or not isinstance(tick_size, (int, float)):
        raise ValueError(f"tick_size must be numeric, got {tick_size!r}")
    min_ticks_f = float(min_gap_ticks)
    tick_f = float(tick_size)
    if not math.isfinite(min_ticks_f) or min_ticks_f < 0.0:
        raise ValueError(f"min_gap_ticks must be finite and >= 0, got {min_gap_ticks!r}")
    if not math.isfinite(tick_f) or tick_f <= 0.0:
        raise ValueError(f"tick_size must be finite and > 0, got {tick_size!r}")
    return min_ticks_f * tick_f


def detect_fvg_at_index(
    bars: Sequence[OHLCVBar],
    index: int,
    *,
    min_gap_ticks: float = 1.0,
    tick_size: float = 0.25,
) -> FVGZone | None:
    """Check whether bar at `index` confirms a causal 3-candle FVG over [index-2, index]."""
    min_gap = _validate_fvg_thresholds(min_gap_ticks, tick_size)
    if index < 2 or index >= len(bars):
        return None

    left = bars[index - 2]
    right = bars[index]
    if right.low > left.high and (right.low - left.high) + 1e-12 >= min_gap:
        bottom = float(left.high)
        top = float(right.low)
        midpoint = float((Decimal(str(bottom)) + Decimal(str(top))) / Decimal("2"))
        return FVGZone(
            direction="bullish",
            top=top,
            bottom=bottom,
            midpoint=midpoint,
            start_time=left.time,
            end_time=right.time,
            detected_at_time=right.time,
            bar_index=index,
        )
    if right.high < left.low and (left.low - right.high) + 1e-12 >= min_gap:
        top = float(left.low)
        bottom = float(right.high)
        midpoint = float((Decimal(str(bottom)) + Decimal(str(top))) / Decimal("2"))
        return FVGZone(
            direction="bearish",
            top=top,
            bottom=bottom,
            midpoint=midpoint,
            start_time=left.time,
            end_time=right.time,
            detected_at_time=right.time,
            bar_index=index,
        )
    return None


def detect_fvg_zones(
    bars: Sequence[OHLCVBar],
    *,
    min_gap_ticks: float = 1.0,
    tick_size: float = 0.25,
) -> list[FVGZone]:
    """Detect all strictly causal 3-candle FVG zones confirmed at bar i >= 2."""
    _validate_fvg_thresholds(min_gap_ticks, tick_size)
    zones: list[FVGZone] = []
    for idx in range(2, len(bars)):
        zone = detect_fvg_at_index(
            bars,
            idx,
            min_gap_ticks=min_gap_ticks,
            tick_size=tick_size,
        )
        if zone is not None:
            zones.append(zone)
    return zones


def detect_order_blocks(
    bars: Sequence[OHLCVBar],
    *,
    lookback: int = 3,
) -> list[OrderBlockZone]:
    """Detect strictly causal bullish/bearish Order Blocks confirmed on displacement bar i."""
    lb = _validate_positive_int(lookback, "lookback")
    if len(bars) <= lb:
        return []

    zones: list[OrderBlockZone] = []
    seen_bull_ob_indices: set[int] = set()
    seen_bear_ob_indices: set[int] = set()
    last_bearish_idx: int | None = None
    last_bullish_idx: int | None = None

    for k in range(lb - 1):
        bar = bars[k]
        if bar.close < bar.open:
            last_bearish_idx = k
        elif bar.close > bar.open:
            last_bullish_idx = k

    for idx in range(lb, len(bars)):
        prev = bars[idx - 1]
        if prev.close < prev.open:
            last_bearish_idx = idx - 1
        elif prev.close > prev.open:
            last_bullish_idx = idx - 1

        current = bars[idx]
        prior_high = max(bars[k].high for k in range(idx - lb, idx))
        prior_low = min(bars[k].low for k in range(idx - lb, idx))

        if (
            current.close > current.open
            and current.close > prior_high
            and last_bearish_idx is not None
            and last_bearish_idx not in seen_bull_ob_indices
        ):
            candidate = bars[last_bearish_idx]
            seen_bull_ob_indices.add(last_bearish_idx)
            zones.append(
                OrderBlockZone(
                    direction="bullish",
                    top=float(candidate.high),
                    bottom=float(candidate.low),
                    start_time=candidate.time,
                    end_time=current.time,
                    detected_at_time=current.time,
                    bar_index=idx,
                )
            )

        if (
            current.close < current.open
            and current.close < prior_low
            and last_bullish_idx is not None
            and last_bullish_idx not in seen_bear_ob_indices
        ):
            candidate = bars[last_bullish_idx]
            seen_bear_ob_indices.add(last_bullish_idx)
            zones.append(
                OrderBlockZone(
                    direction="bearish",
                    top=float(candidate.high),
                    bottom=float(candidate.low),
                    start_time=candidate.time,
                    end_time=current.time,
                    detected_at_time=current.time,
                    bar_index=idx,
                )
            )

    return zones


def detect_liquidity_sweeps_at_index(
    bars: Sequence[OHLCVBar],
    index: int,
    *,
    swing_lookback: int = 5,
) -> list[LiquiditySweepEvent]:
    """Detect causal SSL/BSL liquidity sweeps at bar `index` using strictly prior bars."""
    lb = _validate_positive_int(swing_lookback, "swing_lookback")
    if index < lb or index >= len(bars):
        return []

    current = bars[index]
    low_bar = bars[index - 1]
    high_bar = bars[index - 1]
    for j in range(index - 2, index - lb - 1, -1):
        cand = bars[j]
        if cand.low < low_bar.low:
            low_bar = cand
        if cand.high > high_bar.high:
            high_bar = cand

    events: list[LiquiditySweepEvent] = []
    if current.low < low_bar.low and current.close > low_bar.low:
        events.append(
            LiquiditySweepEvent(
                direction="bullish",
                level_price=float(low_bar.low),
                level_time=low_bar.time,
                sweep_extreme=float(current.low),
                detected_at_time=current.time,
                bar_index=index,
            )
        )
    if current.high > high_bar.high and current.close < high_bar.high:
        events.append(
            LiquiditySweepEvent(
                direction="bearish",
                level_price=float(high_bar.high),
                level_time=high_bar.time,
                sweep_extreme=float(current.high),
                detected_at_time=current.time,
                bar_index=index,
            )
        )
    return events


def detect_liquidity_sweeps(
    bars: Sequence[OHLCVBar],
    *,
    swing_lookback: int = 5,
) -> list[LiquiditySweepEvent]:
    """Detect all strictly causal liquidity sweeps across `bars`."""
    lb = _validate_positive_int(swing_lookback, "swing_lookback")
    events: list[LiquiditySweepEvent] = []
    for idx in range(lb, len(bars)):
        events.extend(
            detect_liquidity_sweeps_at_index(bars, idx, swing_lookback=lb)
        )
    return events


_INDICATOR_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_MAX_RULE_STYLE_CHARS = 4096


def _coerce_finite_float(
    value: Any,
    field_name: str,
    *,
    min_value: float | None = None,
    max_value: float | None = None,
    exclusive_min: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field_name} must be a finite number")
    try:
        fval = float(value)
    except OverflowError as exc:
        raise ValueError(f"{field_name} overflowed float range") from exc
    if not math.isfinite(fval):
        raise ValueError(f"{field_name} must be finite (no NaN/Infinity)")
    if min_value is not None and fval < min_value:
        raise ValueError(f"{field_name} must be >= {min_value}")
    if exclusive_min is not None and fval <= exclusive_min:
        raise ValueError(f"{field_name} must be > {exclusive_min}")
    if max_value is not None and fval > max_value:
        raise ValueError(f"{field_name} must be <= {max_value}")
    return fval


def _validate_optional_color(value: Any, field_name: str = "color") -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 64:
        raise ValueError(f"{field_name} must be 1..64 non-whitespace characters")
    return cleaned


class FvgDetectionRule(BaseModel):
    """Tier 1 FVG detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["fvg"]
    direction: Literal["bullish", "bearish", "both"] = "both"
    min_gap_ticks: float = 1.0

    @field_validator("min_gap_ticks", mode="before")
    @classmethod
    def _check_min_gap_ticks(cls, value: Any) -> float:
        return _coerce_finite_float(value, "min_gap_ticks", min_value=0.0, max_value=1000.0)


class OrderBlockDetectionRule(BaseModel):
    """Tier 1 Order Block detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["order_block"]
    direction: Literal["bullish", "bearish", "both"] = "both"
    lookback: StrictInt = Field(default=3, ge=1, le=100)


class LiquiditySweepDetectionRule(BaseModel):
    """Tier 1 Liquidity Sweep detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["liquidity_sweep"]
    direction: Literal["bullish", "bearish", "both"] = "both"
    swing_lookback: StrictInt = Field(default=5, ge=1, le=100)


class EmaDetectionRule(BaseModel):
    """Tier 1 EMA detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["ema"]
    period: StrictInt = Field(default=20, ge=1, le=500)
    color: str | None = None

    @field_validator("color", mode="before")
    @classmethod
    def _check_color(cls, value: Any) -> str | None:
        return _validate_optional_color(value)


class SessionVwapDetectionRule(BaseModel):
    """Tier 1 CME Globex 18:00 ET Session VWAP detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["session_vwap"]
    color: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_vwap_alias(cls, data: Any) -> Any:
        if isinstance(data, Mapping) and data.get("kind") == "vwap":
            copied = dict(data)
            copied["kind"] = "session_vwap"
            return copied
        return data

    @field_validator("color", mode="before")
    @classmethod
    def _check_color(cls, value: Any) -> str | None:
        return _validate_optional_color(value)


class SessionBreaksDetectionRule(BaseModel):
    """Tier 1 CME Globex 18:00 ET Session Breaks vertical divider rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["session_breaks"]
    color: str | None = "#3b82f6"

    @field_validator("color", mode="before")
    @classmethod
    def _check_color(cls, value: Any) -> str | None:
        return _validate_optional_color(value)


class RsiDetectionRule(BaseModel):
    """Tier 1 Wilder RSI detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["rsi"]
    period: StrictInt = Field(default=14, ge=1, le=500)
    overbought: float | None = 70.0
    oversold: float | None = 30.0

    @field_validator("overbought", mode="before")
    @classmethod
    def _check_overbought(cls, value: Any) -> float | None:
        if value is None:
            return None
        return _coerce_finite_float(value, "overbought", min_value=0.0, max_value=100.0)

    @field_validator("oversold", mode="before")
    @classmethod
    def _check_oversold(cls, value: Any) -> float | None:
        if value is None:
            return None
        return _coerce_finite_float(value, "oversold", min_value=0.0, max_value=100.0)

    @model_validator(mode="after")
    def _check_thresholds(self) -> RsiDetectionRule:
        if (
            self.oversold is not None
            and self.overbought is not None
            and self.oversold >= self.overbought
        ):
            raise ValueError("oversold must be strictly less than overbought")
        return self


class EmaCrossoverDetectionRule(BaseModel):
    """Tier 1 EMA crossover detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["ema_crossover"]
    fast_period: StrictInt = Field(default=9, ge=1, le=499)
    slow_period: StrictInt = Field(default=21, ge=2, le=500)

    @model_validator(mode="after")
    def _check_periods(self) -> EmaCrossoverDetectionRule:
        if self.fast_period >= self.slow_period:
            raise ValueError("fast_period must be strictly less than slow_period")
        return self


class PriceThresholdDetectionRule(BaseModel):
    """Tier 1 price threshold detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["price_threshold"]
    field: Literal["open", "high", "low", "close"] = "close"
    op: Literal["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"]
    level: float

    @field_validator("level", mode="before")
    @classmethod
    def _check_level(cls, value: Any) -> float:
        return _coerce_finite_float(value, "level", exclusive_min=0.0)


_TREND_MAGIC_CAMEL_ALIASES: tuple[tuple[str, str], ...] = (
    ("cciPeriod", "cci_period"),
    ("atrPeriod", "atr_period"),
    ("atrMultiplier", "atr_multiplier"),
    ("useTypicalPrice", "use_typical_price"),
    ("atrSmoothing", "atr_smoothing"),
    ("disconnectOnFlip", "disconnect_on_flip"),
    ("resetOnFlip", "reset_on_flip"),
    ("bullColor", "bull_color"),
    ("bearColor", "bear_color"),
    ("showMtfTable", "show_mtf_table"),
    ("mtfTablePosition", "mtf_table_position"),
    ("mtfTimeframes", "mtf_timeframes"),
)


class TrendMagicDetectionRule(BaseModel):
    """Tier 1 TopstepX / LuxAlgo Trend Magic detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["trend_magic"]
    cci_period: StrictInt = Field(default=20, ge=1, le=500)
    atr_period: StrictInt = Field(default=5, ge=1, le=500)
    atr_multiplier: float = 1.0
    use_typical_price: StrictBool = True
    atr_smoothing: Literal["sma", "rma"] = "sma"
    disconnect_on_flip: StrictBool = False
    reset_on_flip: StrictBool = False
    bull_color: str | None = "#2962ff"
    bear_color: str | None = "#ef5350"
    show_mtf_table: StrictBool = True
    mtf_table_position: Literal["top_right", "bottom_right"] = "top_right"
    mtf_timeframes: list[str] = Field(default_factory=lambda: ["405m", "135m", "45m", "15m"])

    @model_validator(mode="before")
    @classmethod
    def _normalize_camel_aliases(cls, data: Any) -> Any:
        if not isinstance(data, Mapping):
            return data
        copied = dict(data)
        for camel, snake in _TREND_MAGIC_CAMEL_ALIASES:
            if camel in copied:
                if snake in copied:
                    raise ValueError(
                        f"Ambiguous TrendMagicDetectionRule field: specify either "
                        f"{snake!r} or {camel!r}, not both"
                    )
                copied[snake] = copied.pop(camel)
        return copied

    @field_validator("atr_multiplier", mode="before")
    @classmethod
    def _check_atr_multiplier(cls, value: Any) -> float:
        return _coerce_finite_float(
            value,
            "atr_multiplier",
            exclusive_min=0.0,
            max_value=100.0,
        )

    @field_validator("bull_color", mode="before")
    @classmethod
    def _check_bull_color(cls, value: Any) -> str | None:
        return _validate_optional_color(value, "bull_color")

    @field_validator("bear_color", mode="before")
    @classmethod
    def _check_bear_color(cls, value: Any) -> str | None:
        return _validate_optional_color(value, "bear_color")

    @field_validator("mtf_timeframes", mode="before")
    @classmethod
    def _check_mtf_timeframes(cls, value: Any) -> list[str]:
        if not isinstance(value, (list, tuple)):
            raise ValueError("mtf_timeframes must be a list of timeframe strings")
        if not (1 <= len(value) <= 8):
            raise ValueError("mtf_timeframes must contain between 1 and 8 timeframes")
        normalized: list[str] = []
        seen_seconds: dict[int, str] = {}
        for item in value:
            tf = normalize_timeframe(item)
            sec = timeframe_seconds(tf)
            if sec in seen_seconds:
                raise ValueError(
                    f"Duplicate mtf_timeframes duration: {item!r} ({tf}) has the same "
                    f"duration ({sec}s) as {seen_seconds[sec]!r}"
                )
            seen_seconds[sec] = tf
            normalized.append(tf)
        return normalized


class Bt7hDetectionRule(BaseModel):
    """Tier 1 causal 405m BT_7H zone detection rule."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["bt7h"] = "bt7h"
    color: str = BT7H_DEFAULT_COLOR
    show_closed: StrictBool = False

    @field_validator("color", mode="before")
    @classmethod
    def _check_color(cls, value: Any) -> str:
        checked = _validate_optional_color(value, "color")
        if checked is None:
            raise ValueError("color must be a non-empty string")
        return checked


DetectionRule = Annotated[
    FvgDetectionRule
    | OrderBlockDetectionRule
    | LiquiditySweepDetectionRule
    | EmaDetectionRule
    | SessionVwapDetectionRule
    | SessionBreaksDetectionRule
    | RsiDetectionRule
    | EmaCrossoverDetectionRule
    | PriceThresholdDetectionRule
    | TrendMagicDetectionRule
    | Bt7hDetectionRule,
    Field(discriminator="kind"),
]


class ZoneCoordinatesSpec(BaseModel):
    """Zone price anchor and midpoint display policy."""

    model_config = ConfigDict(extra="forbid")

    price_anchors: Literal["high_low", "open_close"] = "high_low"
    include_midpoint: StrictBool = True


class ExtensionPolicySpec(BaseModel):
    """Causal zone extension horizon policy."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["fixed_bars", "until_50pct_touch", "until_invalidation"] = "fixed_bars"
    max_bars: StrictInt = Field(default=20, ge=1, le=500)


class RuleSpec(BaseModel):
    """Strict Tier 1 declarative Rule Spec DSL model (R01, F08, R05)."""

    model_config = ConfigDict(extra="forbid")

    spec_version: Literal["1.0"] = "1.0"
    indicator_id: str | None = None
    name: str
    mode: Literal["one_off_draw", "live_indicator"] = "live_indicator"
    confirmation_timing: Literal["on_bar_close", "intrabar"] = "on_bar_close"
    repaint_allowed: StrictBool = False
    detection_rule: DetectionRule
    zone_coordinates: ZoneCoordinatesSpec = Field(default_factory=ZoneCoordinatesSpec)
    extension_policy: ExtensionPolicySpec = Field(default_factory=ExtensionPolicySpec)
    touch_invalidation_rule: Literal["none", "wick_cross", "close_through"] = "none"
    style: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _normalize_inputs(cls, data: Any) -> Any:
        if not isinstance(data, Mapping):
            raise ValueError("RuleSpec must be a mapping")
        copied = dict(data)
        raw_rule = copied.get("detection_rule")
        if isinstance(raw_rule, Mapping) and raw_rule.get("kind") == "vwap":
            norm_rule = dict(raw_rule)
            norm_rule["kind"] = "session_vwap"
            copied["detection_rule"] = norm_rule
        if "touch_invalidation_rule" not in copied:
            ext = copied.get("extension_policy")
            ext_mode = ext.get("mode") if isinstance(ext, Mapping) else None
            copied["touch_invalidation_rule"] = (
                "wick_cross" if ext_mode == "until_invalidation" else "none"
            )
        return copied

    @field_validator("indicator_id")
    @classmethod
    def _check_indicator_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned or cleaned in {".", ".."} or not _INDICATOR_ID_RE.fullmatch(cleaned):
            raise ValueError(
                "indicator_id must match ^[A-Za-z0-9._-]{1,80}$ and not be '.' or '..'"
            )
        return cleaned

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not (1 <= len(cleaned) <= 120):
            raise ValueError("name must be 1..120 non-whitespace characters")
        return cleaned

    @field_validator("style")
    @classmethod
    def _check_style(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            serialized = json.dumps(value, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"style must be finite JSON without NaN/Infinity: {exc}") from exc
        if len(serialized) > _MAX_RULE_STYLE_CHARS:
            raise ValueError(
                f"style serialized JSON length ({len(serialized)}) exceeds "
                f"{_MAX_RULE_STYLE_CHARS} characters"
            )
        return dict(value)

    @model_validator(mode="after")
    def _check_repaint_invariant(self) -> RuleSpec:
        if self.confirmation_timing == "intrabar" and self.repaint_allowed is False:
            raise ValueError(
                "confirmation_timing='intrabar' requires explicit repaint_allowed=True"
            )
        return self

    def to_dict(self) -> dict[str, Any]:
        """Serialize validated RuleSpec to a JSON-safe dictionary."""
        return self.model_dump(mode="json")


def validate_rule_spec(raw: Mapping[str, Any]) -> RuleSpec:
    """Validate and normalize a raw Tier 1 Rule Spec mapping."""
    if not isinstance(raw, Mapping):
        raise ValueError("Rule spec must be a JSON object")
    try:
        return RuleSpec.model_validate(raw)
    except ValidationError as exc:
        raise ValueError(str(exc)) from exc


def _validate_eval_bar(
    bar: OHLCVBar,
    *,
    label: str = "bar",
    prev_time: int | None = None,
) -> int:
    if not isinstance(bar, OHLCVBar):
        raise ValueError(f"{label} must be an OHLCVBar")
    if isinstance(bar.time, bool) or not isinstance(bar.time, int):
        raise ValueError(f"{label}.time must be an int")
    if prev_time is not None and bar.time <= prev_time:
        raise ValueError(
            f"{label} timestamps must be strictly increasing: {bar.time} <= {prev_time}"
        )
    for fname in ("open", "high", "low", "close"):
        val = getattr(bar, fname)
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise ValueError(f"{label}.{fname} must be numeric")
        fval = float(val)
        if not math.isfinite(fval) or fval <= 0.0:
            raise ValueError(f"{label}.{fname} must be finite and > 0")
    vol = bar.volume
    if isinstance(vol, bool) or not isinstance(vol, (int, float)):
        raise ValueError(f"{label}.volume must be numeric")
    fvol = float(vol)
    if not math.isfinite(fvol) or fvol < 0.0:
        raise ValueError(f"{label}.volume must be finite and >= 0")
    if float(bar.low) > float(bar.high):
        raise ValueError(f"{label} has low > high")
    return bar.time


def _validate_eval_bars(bars: Sequence[OHLCVBar]) -> None:
    prev_time: int | None = None
    for idx, bar in enumerate(bars):
        prev_time = _validate_eval_bar(bar, label=f"bars[{idx}]", prev_time=prev_time)


def _extend_zone_causally(
    eval_bars: Sequence[OHLCVBar],
    *,
    d_idx: int,
    direction: Literal["bullish", "bearish"],
    top: float,
    bottom: float,
    midpoint: float,
    extension_policy: ExtensionPolicySpec,
    touch_rule: Literal["none", "wick_cross", "close_through"],
) -> tuple[int, bool, bool]:
    horizon_idx = min(len(eval_bars) - 1, d_idx + extension_policy.max_bars)
    end_time = eval_bars[horizon_idx].time
    mitigated = False
    invalidated = False
    mode = extension_policy.mode

    if mode == "until_50pct_touch":
        for j in range(d_idx + 1, horizon_idx + 1):
            bar = eval_bars[j]
            if direction == "bullish" and float(bar.low) <= midpoint:
                end_time = bar.time
                mitigated = True
                break
            if direction == "bearish" and float(bar.high) >= midpoint:
                end_time = bar.time
                mitigated = True
                break
    elif mode == "until_invalidation" and touch_rule != "none":
        for j in range(d_idx + 1, horizon_idx + 1):
            bar = eval_bars[j]
            if touch_rule == "wick_cross":
                violated = (
                    float(bar.low) <= bottom
                    if direction == "bullish"
                    else float(bar.high) >= top
                )
            else:
                violated = (
                    float(bar.close) < bottom
                    if direction == "bullish"
                    else float(bar.close) > top
                )
            if violated:
                end_time = bar.time
                invalidated = True
                break

    return end_time, mitigated, invalidated


def evaluate_rule_spec(
    spec: RuleSpec | Mapping[str, Any],
    bars: Sequence[OHLCVBar],
    *,
    tick_size: float = 0.25,
    htf_bars: Sequence[OHLCVBar] | None = None,
    right_edge_time_utc: int | None = None,
    reference_price: float | None = None,
    provider: str = "topstepx",
    live_mode: bool = False,
    contract_id: str = "",
    root_symbol: str | None = None,
    initial_state: BT7HState | None = None,
    history_truncated: bool = False,
    mtf_table: Mapping[str, Any] | None = None,
    mtf_inputs: (
        Mapping[str, TrendMagicMtfTimeframeInput | Mapping[str, Any]]
        | Sequence[TrendMagicMtfTimeframeInput | Mapping[str, Any]]
        | None
    ) = None,
    indicator_id: str | None = None,
    pane_timeframe: str | None = None,
    playback_mode: Literal["live", "replay"] | None = None,
    replay_cursor_time: int | None = None,
    replay_cutoff_utc: int | None = None,
    as_of_time: int | None = None,
) -> dict[str, Any]:
    """Deterministically evaluate a Tier 1 RuleSpec over causal OHLCV bars (F08, R05)."""
    resolved = spec if isinstance(spec, RuleSpec) else validate_rule_spec(spec)
    eff_tick = _coerce_finite_float(tick_size, "tick_size", exclusive_min=0.0)
    _validate_eval_bars(bars)
    if htf_bars is not None:
        _validate_eval_bars(htf_bars)

    eval_bars = (
        [b for b in bars if b.is_closed]
        if resolved.confirmation_timing == "on_bar_close"
        else list(bars)
    )
    has_tm_mtf_payload = (
        isinstance(resolved.detection_rule, TrendMagicDetectionRule)
        and resolved.detection_rule.show_mtf_table
        and (mtf_table is not None or mtf_inputs is not None)
    )
    if not eval_bars and not (
        (
            isinstance(resolved.detection_rule, Bt7hDetectionRule)
            and (htf_bars is not None or initial_state is not None)
        )
        or has_tm_mtf_payload
    ):
        return {"lines": [], "markers": [], "boxes": [], "drawing_candidates": []}

    rule = resolved.detection_rule
    lines: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []
    boxes: list[dict[str, Any]] = []
    drawing_candidates: list[dict[str, Any]] = []
    bar_by_time = {b.time: b for b in eval_bars}

    if isinstance(rule, FvgDetectionRule):
        zones = detect_fvg_zones(
            eval_bars,
            min_gap_ticks=rule.min_gap_ticks,
            tick_size=eff_tick,
        )
        for zone in zones:
            if rule.direction != "both" and zone.direction != rule.direction:
                continue
            end_time, mitigated, invalidated = _extend_zone_causally(
                eval_bars,
                d_idx=zone.bar_index,
                direction=zone.direction,
                top=zone.top,
                bottom=zone.bottom,
                midpoint=zone.midpoint,
                extension_policy=resolved.extension_policy,
                touch_rule=resolved.touch_invalidation_rule,
            )
            boxes.append(
                {
                    "kind": "fvg",
                    "direction": zone.direction,
                    "top": zone.top,
                    "bottom": zone.bottom,
                    "midpoint": (
                        zone.midpoint if resolved.zone_coordinates.include_midpoint else None
                    ),
                    "start_time": zone.start_time,
                    "end_time": end_time,
                    "detected_at_time": zone.detected_at_time,
                    "mitigated": mitigated,
                    "invalidated": invalidated,
                }
            )
            drawing_candidates.append(
                {
                    "type": "fvg_box",
                    "created_by": "agent",
                    "source_bar_refs": [zone.start_time, zone.detected_at_time],
                    "coordinates": {
                        "anchors": [
                            {"role": "start", "time": zone.start_time, "price": zone.top},
                            {"role": "end", "time": end_time, "price": zone.bottom},
                        ]
                    },
                    "style": dict(resolved.style),
                    "metadata": {
                        "detected_at_time": zone.detected_at_time,
                        "rule_kind": "fvg",
                        "indicator_id": resolved.indicator_id,
                        "direction": zone.direction,
                        "mitigated": mitigated,
                        "invalidated": invalidated,
                    },
                }
            )

    elif isinstance(rule, OrderBlockDetectionRule):
        ob_zones = detect_order_blocks(eval_bars, lookback=rule.lookback)
        for ob in ob_zones:
            if rule.direction != "both" and ob.direction != rule.direction:
                continue
            cand = bar_by_time.get(ob.start_time)
            if resolved.zone_coordinates.price_anchors == "open_close" and cand is not None:
                top = max(float(cand.open), float(cand.close))
                bottom = min(float(cand.open), float(cand.close))
            else:
                top = ob.top
                bottom = ob.bottom
            midpoint = float((Decimal(str(bottom)) + Decimal(str(top))) / Decimal("2"))
            end_time, mitigated, invalidated = _extend_zone_causally(
                eval_bars,
                d_idx=ob.bar_index,
                direction=ob.direction,
                top=top,
                bottom=bottom,
                midpoint=midpoint,
                extension_policy=resolved.extension_policy,
                touch_rule=resolved.touch_invalidation_rule,
            )
            boxes.append(
                {
                    "kind": "order_block",
                    "direction": ob.direction,
                    "top": top,
                    "bottom": bottom,
                    "midpoint": midpoint if resolved.zone_coordinates.include_midpoint else None,
                    "start_time": ob.start_time,
                    "end_time": end_time,
                    "detected_at_time": ob.detected_at_time,
                    "mitigated": mitigated,
                    "invalidated": invalidated,
                }
            )
            drawing_candidates.append(
                {
                    "type": "order_block",
                    "created_by": "agent",
                    "source_bar_refs": [ob.start_time, ob.detected_at_time],
                    "coordinates": {
                        "anchors": [
                            {"role": "start", "time": ob.start_time, "price": top},
                            {"role": "end", "time": end_time, "price": bottom},
                        ]
                    },
                    "style": dict(resolved.style),
                    "metadata": {
                        "detected_at_time": ob.detected_at_time,
                        "rule_kind": "order_block",
                        "indicator_id": resolved.indicator_id,
                        "direction": ob.direction,
                        "mitigated": mitigated,
                        "invalidated": invalidated,
                    },
                }
            )

    elif isinstance(rule, LiquiditySweepDetectionRule):
        sweeps = detect_liquidity_sweeps(eval_bars, swing_lookback=rule.swing_lookback)
        for ev in sweeps:
            if rule.direction != "both" and ev.direction != rule.direction:
                continue
            markers.append(
                {
                    "time": ev.detected_at_time,
                    "detected_at_time": ev.detected_at_time,
                    "direction": ev.direction,
                    "position": "belowBar" if ev.direction == "bullish" else "aboveBar",
                    "shape": "arrowUp" if ev.direction == "bullish" else "arrowDown",
                    "color": str(
                        resolved.style.get(
                            "color",
                            "#26a69a" if ev.direction == "bullish" else "#ef5350",
                        )
                    ),
                    "text": f"Sweep {ev.direction} @ {ev.level_price}",
                    "price": ev.level_price,
                    "level_time": ev.level_time,
                    "sweep_extreme": ev.sweep_extreme,
                }
            )
            drawing_candidates.append(
                {
                    "type": "trendline",
                    "created_by": "agent",
                    "source_bar_refs": [ev.level_time, ev.detected_at_time],
                    "coordinates": {
                        "anchors": [
                            {"role": "start", "time": ev.level_time, "price": ev.level_price},
                            {
                                "role": "end",
                                "time": ev.detected_at_time,
                                "price": ev.level_price,
                            },
                        ]
                    },
                    "style": dict(resolved.style),
                    "metadata": {
                        "detected_at_time": ev.detected_at_time,
                        "rule_kind": "liquidity_sweep",
                        "indicator_id": resolved.indicator_id,
                        "direction": ev.direction,
                        "sweep_extreme": ev.sweep_extreme,
                    },
                }
            )

    elif isinstance(rule, EmaDetectionRule):
        points = ema(eval_bars, rule.period)
        line_color = rule.color or str(resolved.style.get("color", "#2962ff"))
        lines.append(
            {
                "id": resolved.indicator_id or f"ema-{rule.period}",
                "name": resolved.name,
                "kind": "ema",
                "pane": "main",
                "color": line_color,
                "points": [{"time": t, "value": v} for t, v in points],
            }
        )

    elif isinstance(rule, SessionVwapDetectionRule):
        points = session_vwap(eval_bars)
        line_color = rule.color or str(resolved.style.get("color", "#ff9800"))
        lines.append(
            {
                "id": resolved.indicator_id or "session-vwap",
                "name": resolved.name,
                "kind": "session_vwap",
                "pane": "main",
                "color": line_color,
                "points": [{"time": t, "value": v} for t, v in points],
            }
        )

    elif isinstance(rule, SessionBreaksDetectionRule):
        break_color = rule.color or str(resolved.style.get("color", "#3b82f6"))
        prev_session_open: int | None = None
        for idx, bar in enumerate(eval_bars):
            sess_open = vwap_session_open_utc(bar.time)
            is_new_session = (
                idx > 0 and prev_session_open is not None and sess_open != prev_session_open
            ) or bar.time == sess_open
            prev_session_open = sess_open
            if is_new_session:
                boxes.append(
                    {
                        "kind": "session_break",
                        "direction": "neutral",
                        "top": float(bar.high),
                        "bottom": float(bar.low),
                        "midpoint": None,
                        "start_time": bar.time,
                        "end_time": bar.time,
                        "detected_at_time": bar.time,
                        "mitigated": False,
                        "invalidated": False,
                        "label": resolved.name,
                        "color": break_color,
                        "source_bar_refs": [bar.time],
                    }
                )

    elif isinstance(rule, RsiDetectionRule):
        points = rsi(eval_bars, rule.period)
        lines.append(
            {
                "id": resolved.indicator_id or f"rsi-{rule.period}",
                "name": resolved.name,
                "kind": "rsi",
                "pane": "oscillator",
                "color": str(resolved.style.get("color", "#ab47bc")),
                "points": [{"time": t, "value": v} for t, v in points],
            }
        )
        for idx in range(1, len(points)):
            _, prev_val = points[idx - 1]
            cur_t, cur_val = points[idx]
            if rule.overbought is not None and prev_val < rule.overbought <= cur_val:
                markers.append(
                    {
                        "time": cur_t,
                        "detected_at_time": cur_t,
                        "direction": "bearish",
                        "position": "aboveBar",
                        "shape": "arrowDown",
                        "color": "#ef5350",
                        "text": f"RSI >= {rule.overbought}",
                        "value": cur_val,
                        "threshold": "overbought",
                    }
                )
            if rule.oversold is not None and prev_val > rule.oversold >= cur_val:
                markers.append(
                    {
                        "time": cur_t,
                        "detected_at_time": cur_t,
                        "direction": "bullish",
                        "position": "belowBar",
                        "shape": "arrowUp",
                        "color": "#26a69a",
                        "text": f"RSI <= {rule.oversold}",
                        "value": cur_val,
                        "threshold": "oversold",
                    }
                )

    elif isinstance(rule, EmaCrossoverDetectionRule):
        fast_pts = ema(eval_bars, rule.fast_period)
        slow_pts = ema(eval_bars, rule.slow_period)
        base_id = resolved.indicator_id or f"ema-cross-{rule.fast_period}-{rule.slow_period}"
        lines.append(
            {
                "id": f"{base_id}-fast",
                "name": f"{resolved.name} (EMA {rule.fast_period})",
                "kind": "ema",
                "pane": "main",
                "color": str(resolved.style.get("fast_color", "#26a69a")),
                "points": [{"time": t, "value": v} for t, v in fast_pts],
            }
        )
        lines.append(
            {
                "id": f"{base_id}-slow",
                "name": f"{resolved.name} (EMA {rule.slow_period})",
                "kind": "ema",
                "pane": "main",
                "color": str(resolved.style.get("slow_color", "#ef5350")),
                "points": [{"time": t, "value": v} for t, v in slow_pts],
            }
        )
        fast_by_time = dict(fast_pts)
        aligned = [(t, fast_by_time[t], sv) for t, sv in slow_pts if t in fast_by_time]
        for idx in range(1, len(aligned)):
            _, pf, ps = aligned[idx - 1]
            cur_t, cf, cs = aligned[idx]
            if pf <= ps and cf > cs:
                markers.append(
                    {
                        "time": cur_t,
                        "detected_at_time": cur_t,
                        "direction": "bullish",
                        "position": "belowBar",
                        "shape": "arrowUp",
                        "color": "#26a69a",
                        "text": f"EMA {rule.fast_period}/{rule.slow_period} Bull",
                        "fast": cf,
                        "slow": cs,
                    }
                )
            elif pf >= ps and cf < cs:
                markers.append(
                    {
                        "time": cur_t,
                        "detected_at_time": cur_t,
                        "direction": "bearish",
                        "position": "aboveBar",
                        "shape": "arrowDown",
                        "color": "#ef5350",
                        "text": f"EMA {rule.fast_period}/{rule.slow_period} Bear",
                        "fast": cf,
                        "slow": cs,
                    }
                )

    elif isinstance(rule, PriceThresholdDetectionRule):
        lines.append(
            {
                "id": resolved.indicator_id or "price-threshold",
                "name": resolved.name,
                "kind": "price_threshold",
                "pane": "main",
                "color": str(resolved.style.get("color", "#42a5f5")),
                "points": [{"time": b.time, "value": rule.level} for b in eval_bars],
            }
        )
        for idx, bar in enumerate(eval_bars):
            cur_val = float(getattr(bar, rule.field))
            matched = False
            if rule.op == "gt":
                matched = cur_val > rule.level
            elif rule.op == "gte":
                matched = cur_val >= rule.level
            elif rule.op == "lt":
                matched = cur_val < rule.level
            elif rule.op == "lte":
                matched = cur_val <= rule.level
            elif rule.op == "crosses_above" and idx >= 1:
                prev_val = float(getattr(eval_bars[idx - 1], rule.field))
                matched = prev_val <= rule.level < cur_val
            elif rule.op == "crosses_below" and idx >= 1:
                prev_val = float(getattr(eval_bars[idx - 1], rule.field))
                matched = prev_val >= rule.level > cur_val
            if matched:
                is_bull = rule.op in {"gt", "gte", "crosses_above"}
                markers.append(
                    {
                        "time": bar.time,
                        "detected_at_time": bar.time,
                        "direction": "bullish" if is_bull else "bearish",
                        "position": "belowBar" if is_bull else "aboveBar",
                        "shape": "arrowUp" if is_bull else "arrowDown",
                        "color": str(
                            resolved.style.get("color", "#26a69a" if is_bull else "#ef5350")
                        ),
                        "text": f"{rule.field} {rule.op} {rule.level}",
                        "value": cur_val,
                        "level": rule.level,
                    }
                )
        ref_time = markers[-1]["time"] if markers else eval_bars[-1].time
        drawing_candidates.append(
            {
                "type": "hline",
                "created_by": "agent",
                "source_bar_refs": [ref_time],
                "coordinates": {
                    "anchors": [{"role": "level", "time": ref_time, "price": rule.level}]
                },
                "style": dict(resolved.style),
                "metadata": {
                    "detected_at_time": ref_time,
                    "rule_kind": "price_threshold",
                    "indicator_id": resolved.indicator_id,
                    "field": rule.field,
                    "op": rule.op,
                },
            }
        )

    elif isinstance(rule, TrendMagicDetectionRule):
        tm_points = (
            trend_magic(
                eval_bars,
                cci_period=rule.cci_period,
                atr_period=rule.atr_period,
                atr_multiplier=rule.atr_multiplier,
                use_typical_price=rule.use_typical_price,
                atr_smoothing=rule.atr_smoothing,
                reset_on_flip=rule.reset_on_flip,
            )
            if eval_bars
            else []
        )
        bull_color = rule.bull_color or str(resolved.style.get("bull_color") or "#2962ff")
        bear_color = rule.bear_color or str(resolved.style.get("bear_color") or "#ef5350")
        base_id = resolved.indicator_id or f"trend-magic-{rule.cci_period}-{rule.atr_period}"
        if eval_bars:
            if not rule.disconnect_on_flip:
                tail_color = (
                    (bull_color if tm_points[-1].is_bull else bear_color)
                    if tm_points
                    else bull_color
                )
                lines.append(
                    {
                        "id": base_id,
                        "name": resolved.name,
                        "kind": "trend_magic",
                        "pane": "main",
                        "color": tail_color,
                        "points": [
                            {
                                "time": pt.time,
                                "value": pt.value,
                                "color": bull_color if pt.is_bull else bear_color,
                            }
                            for pt in tm_points
                        ],
                    }
                )
            else:
                lines.append(
                    {
                        "id": f"{base_id}-bull",
                        "name": f"{resolved.name} (Bull)",
                        "kind": "trend_magic",
                        "pane": "main",
                        "color": bull_color,
                        "points": [
                            {"time": pt.time, "value": pt.value}
                            if pt.is_bull
                            else {"time": pt.time, "value": None}
                            for pt in tm_points
                        ],
                    }
                )
                lines.append(
                    {
                        "id": f"{base_id}-bear",
                        "name": f"{resolved.name} (Bear)",
                        "kind": "trend_magic",
                        "pane": "main",
                        "color": bear_color,
                        "points": [
                            {"time": pt.time, "value": pt.value}
                            if not pt.is_bull
                            else {"time": pt.time, "value": None}
                            for pt in tm_points
                        ],
                    }
                )

        resolved_table: dict[str, Any] | None = None
        if rule.show_mtf_table:
            if mtf_table is not None:
                resolved_table = dict(mtf_table)
            elif mtf_inputs is not None:
                resolved_table = compute_trend_magic_mtf_table(
                    rule,
                    mtf_inputs,
                    indicator_id=indicator_id or base_id,
                    playback_mode=playback_mode,
                    contract_id=contract_id,
                    live_mode=live_mode,
                    pane_timeframe=pane_timeframe or "5m",
                    replay_cursor_time=replay_cursor_time,
                    replay_cutoff_utc=replay_cutoff_utc,
                    as_of_time=as_of_time,
                    root_symbol=root_symbol,
                )
        out_tm: dict[str, Any] = {
            "lines": lines,
            "markers": markers,
            "boxes": boxes,
            "drawing_candidates": drawing_candidates,
        }
        if resolved_table is not None:
            out_tm["tables"] = [resolved_table]
        return out_tm

    elif isinstance(rule, Bt7hDetectionRule):
        eff_truncated = bool(
            history_truncated
            or (initial_state.history_truncated if initial_state is not None else False)
        )
        source_405m = [b for b in (htf_bars if htf_bars is not None else bars) if b.is_closed]
        if source_405m or initial_state is not None:
            if right_edge_time_utc is not None:
                if isinstance(right_edge_time_utc, bool) or not isinstance(
                    right_edge_time_utc, int
                ):
                    raise ValueError("right_edge_time_utc must be an integer Unix timestamp")
                eff_right_edge = right_edge_time_utc
            elif bars:
                eff_right_edge = bars[-1].time
            elif source_405m:
                eff_right_edge = source_405m[-1].time
            else:
                eff_right_edge = initial_state.last_bar_time_utc or 0

            bt7h_zones = compute_bt7h_zones(
                source_405m,
                provider=provider,
                live_mode=live_mode,
                contract_id=contract_id,
                root_symbol=root_symbol,
                history_truncated=eff_truncated,
                initial_state=initial_state,
            )
            box_color = rule.color or str(resolved.style.get("color", BT7H_DEFAULT_COLOR))
            eff_ref_price = (
                reference_price
                if reference_price is not None
                else (
                    float(bars[-1].close)
                    if bars
                    else (float(source_405m[-1].close) if source_405m else None)
                )
            )
            boxes.extend(
                bt7h_zones_to_overlay_boxes(
                    bt7h_zones,
                    right_edge_time_utc=eff_right_edge,
                    color=box_color,
                    include_midpoint=resolved.zone_coordinates.include_midpoint,
                    show_closed=rule.show_closed,
                    history_truncated=eff_truncated,
                    reference_price=eff_ref_price,
                )
            )
        return {
            "lines": lines,
            "markers": markers,
            "boxes": boxes,
            "drawing_candidates": drawing_candidates,
            "history_truncated": eff_truncated,
        }

    return {
        "lines": lines,
        "markers": markers,
        "boxes": boxes,
        "drawing_candidates": drawing_candidates,
    }
