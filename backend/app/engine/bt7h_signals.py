"""Pure 135m BT_7H Case 1-4 classifier, 4-TF snapshot builder, and Telegram formatter."""

from __future__ import annotations

import hashlib
import html
import json
import logging
import math
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal

from app.engine.alert_engine import format_vn_timestamp
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone
from app.engine.indicators import (
    TrendMagic405mAgeCertainty,
    TrendMagic405mGate,
    TrendMagicMtfRowStatus,
    TrendMagicPoint,
    TrendMagicState,
    compute_canonical_405m_gate_from_bars,
    evaluate_trend_magic_405m_gate,
    format_gate_405m_cci_display,
    step_trend_magic,
)
from app.engine.instruments import AssetClass, infer_asset_class, infer_root_symbol
from app.engine.ohlcv import DEFAULT_MAX_FUTURE_SKEW_SEC, OHLCVBar, validate_ohlcv_bar
from app.engine.session_calendar import (
    NY_TZ,
    assign_bucket_open_utc,
    bucket_bounds,
    has_open_session_in_range,
    is_market_open,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
    timeframe_seconds,
)

BT7HCaseType = Literal[
    "CASE_1_SUPER_REVERSE",
    "CASE_2_STRONG_REVERSE",
    "CASE_3_MEDIUM_REVERSE",
    "CASE_4_WEAK_REVERSE",
    "CASE_5_POST_BREAK",
    "CASE_6A_CLOSE_BREAK_INSIDE",
    "CASE_6B_CLOSE_BREAK_OUTSIDE",
    "CASE_6_CLOSE_BREAK",
]
BT7HClaimGroup = Literal["REVERSE", "BREAK", "UNIFIED"]
BT7HBreakTiming = Literal["POST_BREAK", "CLOSE_BREAK"]
BT7HSessionBucket = Literal["ASIA", "LONDON", "NY_RTH", "NY_PM"]

BT7H_REVERSE_CASES: frozenset[BT7HCaseType] = frozenset(
    {
        "CASE_1_SUPER_REVERSE",
        "CASE_2_STRONG_REVERSE",
        "CASE_3_MEDIUM_REVERSE",
        "CASE_4_WEAK_REVERSE",
    }
)
BT7H_BREAK_CASES: frozenset[BT7HCaseType] = frozenset(
    {
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
        "CASE_6_CLOSE_BREAK",
    }
)
BT7H_FADE_CASES: frozenset[BT7HCaseType] = frozenset(
    {
        *BT7H_REVERSE_CASES,
        "CASE_6A_CLOSE_BREAK_INSIDE",
    }
)
BT7H_CONT_CASES: frozenset[BT7HCaseType] = frozenset(
    {
        "CASE_5_POST_BREAK",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
        "CASE_6_CLOSE_BREAK",
    }
)

BT7H_SESSION_BUCKET_VERSION = "ny_research_v1"
BT7H_MTF_TIMEFRAMES: tuple[str, ...] = ("15m", "45m", "135m", "405m")
BT7H_STRATEGY_ID = "bt7h_135m_revert"
DEFECTIVE_COVERAGE_STATUSES: frozenset[str] = frozenset(
    {"CORRUPTED", "PROVIDER_GAP", "TRUNCATED"}
)

_CASE_COLOR_ICONS: dict[BT7HCaseType, str] = {
    "CASE_1_SUPER_REVERSE": "🔴",
    "CASE_2_STRONG_REVERSE": "🟠",
    "CASE_3_MEDIUM_REVERSE": "🟢",
    "CASE_4_WEAK_REVERSE": "🔵",
    "CASE_5_POST_BREAK": "🟣",
    "CASE_6A_CLOSE_BREAK_INSIDE": "⚡",
    "CASE_6B_CLOSE_BREAK_OUTSIDE": "🚀",
    "CASE_6_CLOSE_BREAK": "⚡",
}

_TM_DIR_CELLS: dict[str, str] = {
    "BULL": "  🟢",
    "BEAR": "  🔴",
}
_TELEGRAM_HTML_MAX_CHARS = 4096
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BT7HTfSnapshot:
    """Synchronized closed-bar Trend Magic (20,5,1.0) and Volume snapshot for one timeframe."""

    timeframe: str
    tm_value: float | None
    tm_dir: Literal["BULL", "BEAR"] | None
    tm_dist_ticks: float | None
    tm_bars_since_flip: int | None
    cci_20: float | None
    atr_5: float | None
    volume: float | None
    vol_sma20: float | None
    vol_ratio: float | None
    bar_dir: Literal["BULL", "BEAR"] | None
    source_bar_close_utc: int | None
    tm_age: int | None = None
    age_certainty: TrendMagic405mAgeCertainty = "unavailable"
    gate_cci: float | None = None
    gate_tm_dir: Literal["bull", "bear"] | None = None


@dataclass(frozen=True)
class BT7HMtfSnapshot:
    """Multi-timeframe 15m/45m/135m/405m feature snapshot and trigger-candle context."""

    by_timeframe: dict[str, BT7HTfSnapshot]
    zone_width_ticks: float
    sweep_depth_ticks: float
    wick_ratio: float
    body_ratio: float
    ny_session_bucket: BT7HSessionBucket
    session_bucket_version: str
    quality_flags: dict[str, Any]
    quality_flags_json: str
    gate_405m_derivation_failed: bool = False
    gate_405m_source_status: TrendMagicMtfRowStatus | None = None
    gate_405m_source_bar_time: int | None = None
    gate_405m_source_bar_close_utc: int | None = None


def _validate_int_timestamp(value: int, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer Unix timestamp")
    return value


def _validate_tick_size(tick_size: float) -> float:
    if isinstance(tick_size, bool) or not isinstance(tick_size, (int, float)):
        raise ValueError(f"tick_size must be numeric, got {tick_size!r}")
    tick_f = float(tick_size)
    if not math.isfinite(tick_f) or tick_f <= 0.0:
        raise ValueError(f"tick_size must be finite and > 0, got {tick_size!r}")
    return tick_f


def _format_price(value: float | None) -> str:
    if value is None or not math.isfinite(value):
        return "N/A"
    return f"{value:.5f}".rstrip("0").rstrip(".")


def format_ny_timestamp(utc_sec: int) -> str:
    """Format UTC Unix seconds in America/New_York (ET) display format."""
    ny_dt = datetime.fromtimestamp(utc_sec, tz=UTC).astimezone(NY_TZ)
    tz_abbr = ny_dt.tzname() or "ET"
    return f"{ny_dt.strftime('%Y-%m-%d %H:%M:%S')} {tz_abbr}"


_format_ny_timestamp = format_ny_timestamp


def classify_ny_research_session_bucket(ts_utc: int) -> BT7HSessionBucket:
    """Classify trigger close UTC into half-open ny_research_v1 America/New_York buckets (D-03)."""
    safe_ts = _validate_int_timestamp(ts_utc, "ts_utc")
    ny_dt = datetime.fromtimestamp(safe_ts, tz=UTC).astimezone(NY_TZ)
    minute_of_day = ny_dt.hour * 60 + ny_dt.minute
    if minute_of_day >= 18 * 60:
        return "ASIA"
    if minute_of_day < 9 * 60 + 30:
        return "LONDON"
    if minute_of_day < 16 * 60:
        return "NY_RTH"
    return "NY_PM"


def _validate_finite_bar_and_zone(
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
) -> None:
    """Fail closed if any zone bound or 135m OHLC price is non-finite or structurally invalid."""
    for name, val in (
        ("zone.bot", zone.bot),
        ("zone.mid", zone.mid),
        ("zone.top", zone.top),
        ("prev_135m.open", prev_135m.open),
        ("prev_135m.high", prev_135m.high),
        ("prev_135m.low", prev_135m.low),
        ("prev_135m.close", prev_135m.close),
        ("curr_135m.open", curr_135m.open),
        ("curr_135m.high", curr_135m.high),
        ("curr_135m.low", curr_135m.low),
        ("curr_135m.close", curr_135m.close),
    ):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
            raise ValueError(f"{name} must be finite, got {val!r}")
    if not (float(zone.bot) <= float(zone.mid) <= float(zone.top)):
        raise ValueError(
            f"zone bounds must satisfy bot <= mid <= top, got "
            f"({zone.bot!r}, {zone.mid!r}, {zone.top!r})"
        )
    for bar_name, bar in (("prev_135m", prev_135m), ("curr_135m", curr_135m)):
        o_p = float(bar.open)
        h_p = float(bar.high)
        l_p = float(bar.low)
        c_p = float(bar.close)
        if l_p > h_p:
            raise ValueError(f"{bar_name}.low ({l_p!r}) must be <= high ({h_p!r})")
        if h_p < max(o_p, c_p):
            raise ValueError(
                f"{bar_name}.high ({h_p!r}) must be >= max(open, close) ({max(o_p, c_p)!r})"
            )
        if l_p > min(o_p, c_p):
            raise ValueError(
                f"{bar_name}.low ({l_p!r}) must be <= min(open, close) ({min(o_p, c_p)!r})"
            )


def _matching_bt7h_135m_cases(
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
    *,
    asset_class: AssetClass = "FUT",
) -> tuple[BT7HCaseType, ...]:
    """Evaluate all four BT_7H Case 1-4 predicates independently without short-circuiting."""
    if not isinstance(zone, BT7HZone):
        raise ValueError("zone must be a BT7HZone")
    if not isinstance(prev_135m, OHLCVBar):
        raise ValueError("prev_135m must be an OHLCVBar")
    if not isinstance(curr_135m, OHLCVBar):
        raise ValueError("curr_135m must be an OHLCVBar")
    if asset_class not in {"FUT", "FX"}:
        raise ValueError(f"Unsupported asset_class: {asset_class!r}")

    if not prev_135m.is_closed or not curr_135m.is_closed:
        return ()
    if prev_135m.time >= curr_135m.time:
        raise ValueError(
            f"prev_135m.time ({prev_135m.time}) must be strictly < "
            f"curr_135m.time ({curr_135m.time})"
        )
    _validate_finite_bar_and_zone(zone, prev_135m, curr_135m)

    mid = float(zone.mid)
    prev_close = float(prev_135m.close)
    curr_open = float(curr_135m.open)
    curr_high = float(curr_135m.high)
    curr_low = float(curr_135m.low)
    curr_close = float(curr_135m.close)

    matches: list[BT7HCaseType] = []
    if zone.kind == "LOW":
        opened_above_mid = (curr_open > mid) or (curr_open == mid and prev_close >= mid)
        swept_from_above = opened_above_mid and curr_low <= mid
        if swept_from_above and curr_close > mid and curr_close > curr_open:
            matches.append("CASE_1_SUPER_REVERSE")
        if swept_from_above and curr_close > mid and curr_close <= curr_open:
            matches.append("CASE_2_STRONG_REVERSE")
        if (prev_close < mid or curr_open < mid) and not swept_from_above and curr_close > mid:
            matches.append("CASE_3_MEDIUM_REVERSE")
        if asset_class == "FUT" and prev_close < mid and curr_close <= mid:
            matches.append("CASE_4_WEAK_REVERSE")
        return tuple(matches)

    if zone.kind == "HIGH":
        opened_below_mid = (curr_open < mid) or (curr_open == mid and prev_close <= mid)
        swept_from_below = opened_below_mid and curr_high >= mid
        if swept_from_below and curr_close < mid and curr_close < curr_open:
            matches.append("CASE_1_SUPER_REVERSE")
        if swept_from_below and curr_close < mid and curr_close >= curr_open:
            matches.append("CASE_2_STRONG_REVERSE")
        if (prev_close > mid or curr_open > mid) and not swept_from_below and curr_close < mid:
            matches.append("CASE_3_MEDIUM_REVERSE")
        if asset_class == "FUT" and prev_close > mid and curr_close >= mid:
            matches.append("CASE_4_WEAK_REVERSE")
        return tuple(matches)

    raise ValueError(f"Unsupported zone.kind: {zone.kind!r}")


def bt7h_claim_group_for_case(
    case_type: BT7HCaseType,
    *,
    calculation_version: str = BT7H_CALCULATION_VERSION,
) -> BT7HClaimGroup:
    """Return per-zone claim group ('UNIFIED' for bt7h_v3, legacy 'REVERSE'/'BREAK' else)."""
    if case_type not in BT7H_REVERSE_CASES and case_type not in BT7H_BREAK_CASES:
        raise ValueError(f"Unsupported case_type: {case_type!r}")
    if calculation_version.strip() == "bt7h_v3":
        if case_type == "CASE_6_CLOSE_BREAK":
            raise ValueError(
                "CASE_6_CLOSE_BREAK is legacy bt7h_v2 only and invalid for bt7h_v3"
            )
        return "UNIFIED"
    if case_type in BT7H_REVERSE_CASES:
        return "REVERSE"
    return "BREAK"


def bt7h_direction_for_case(
    zone_kind: Literal["HIGH", "LOW"],
    case_type: BT7HCaseType,
) -> Literal["LONG", "SHORT"]:
    """Return Smart-6 trade direction ('LONG' or 'SHORT') for a zone_kind and case_type."""
    if zone_kind not in {"HIGH", "LOW"}:
        raise ValueError(f"Unsupported zone_kind: {zone_kind!r}")
    if case_type in BT7H_FADE_CASES:
        return "LONG" if zone_kind == "LOW" else "SHORT"
    if case_type in BT7H_CONT_CASES:
        return "SHORT" if zone_kind == "LOW" else "LONG"
    raise ValueError(f"Unsupported case_type: {case_type!r}")


def classify_bt7h_135m_case(
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
    *,
    asset_class: AssetClass = "FUT",
) -> BT7HCaseType | None:
    """Classify closed 135m revert against an eligible BT_7H zone across Cases 1-4."""
    matches = _matching_bt7h_135m_cases(zone, prev_135m, curr_135m, asset_class=asset_class)
    if len(matches) > 1:
        raise RuntimeError(f"Overlapping BT_7H Case 1-4 predicates matched: {matches}")
    return matches[0] if matches else None


def classify_bt7h_135m_break_case(
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
    *,
    break_timing: BT7HBreakTiming,
) -> (
    Literal[
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
    ]
    | None
):
    """Classify closed 135m breakout against a freshly invalidated 405m BT_7H zone (Mode A)."""
    if not isinstance(zone, BT7HZone):
        raise ValueError("zone must be a BT7HZone")
    if not isinstance(prev_135m, OHLCVBar):
        raise ValueError("prev_135m must be an OHLCVBar")
    if not isinstance(curr_135m, OHLCVBar):
        raise ValueError("curr_135m must be an OHLCVBar")
    if break_timing not in {"POST_BREAK", "CLOSE_BREAK"}:
        raise ValueError(f"Unsupported break_timing: {break_timing!r}")
    if zone.kind not in {"HIGH", "LOW"}:
        raise ValueError(f"Unsupported zone.kind: {zone.kind!r}")

    if not prev_135m.is_closed or not curr_135m.is_closed:
        return None
    if prev_135m.time >= curr_135m.time:
        raise ValueError(
            f"prev_135m.time ({prev_135m.time}) must be strictly < "
            f"curr_135m.time ({curr_135m.time})"
        )
    _validate_finite_bar_and_zone(zone, prev_135m, curr_135m)

    mid = float(zone.mid)
    prev_close = float(prev_135m.close)
    curr_high = float(curr_135m.high)
    curr_low = float(curr_135m.low)
    curr_close = float(curr_135m.close)

    if break_timing == "POST_BREAK":
        if zone.kind == "LOW":
            return "CASE_5_POST_BREAK" if (prev_close < mid and curr_close <= mid) else None
        return "CASE_5_POST_BREAK" if (prev_close > mid and curr_close >= mid) else None

    # CLOSE_BREAK (Mode A: OUTSIDE_ZONE split between 6A_INSIDE fade and 6B_OUTSIDE cont)
    if zone.kind == "LOW":
        if not (prev_close < mid and curr_close < mid):
            return None
        return (
            "CASE_6A_CLOSE_BREAK_INSIDE"
            if curr_high >= float(zone.bot)
            else "CASE_6B_CLOSE_BREAK_OUTSIDE"
        )
    if not (prev_close > mid and curr_close > mid):
        return None
    return (
        "CASE_6A_CLOSE_BREAK_INSIDE"
        if curr_low <= float(zone.top)
        else "CASE_6B_CLOSE_BREAK_OUTSIDE"
    )


def compute_bt7h_event_id(
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    calculation_version: str,
    zone_id: str,
    bar_135m_time_utc: int,
) -> str:
    """Compute deterministic event_id bt7h-evt-{sha256[:16]} for D-01 auditability."""
    if not isinstance(live_mode, bool):
        raise ValueError(f"live_mode must be a bool, got {type(live_mode).__name__}")
    clean_provider = provider.strip().lower()
    clean_contract = contract_id.strip().upper()
    clean_version = calculation_version.strip()
    clean_zone = zone_id.strip()
    if not clean_provider or not clean_contract or not clean_version or not clean_zone:
        raise ValueError(
            "provider, contract_id, calculation_version, and zone_id must be non-empty"
        )
    safe_bar_time = _validate_int_timestamp(bar_135m_time_utc, "bar_135m_time_utc")

    payload = json.dumps(
        [
            clean_provider,
            live_mode,
            clean_contract,
            clean_version,
            clean_zone,
            safe_bar_time,
        ],
        separators=(",", ":"),
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return f"bt7h-evt-{digest[:16]}"


def _empty_tf_snapshot(norm_tf: str) -> BT7HTfSnapshot:
    return BT7HTfSnapshot(
        timeframe=norm_tf,
        tm_value=None,
        tm_dir=None,
        tm_dist_ticks=None,
        tm_bars_since_flip=None,
        cci_20=None,
        atr_5=None,
        volume=None,
        vol_sma20=None,
        vol_ratio=None,
        bar_dir=None,
        source_bar_close_utc=None,
    )


def _compute_single_tf_snapshot(
    *,
    tf: str,
    bars: Sequence[OHLCVBar],
    trigger_close_utc: int,
    tick_size: float,
    root_symbol: str | None,
) -> tuple[BT7HTfSnapshot, dict[str, Any]]:
    norm_tf = normalize_timeframe(tf)
    dedup_by_time: dict[int, OHLCVBar] = {}
    for bar in bars:
        if not isinstance(bar, OHLCVBar) or not bar.is_closed:
            continue
        _, b_end = bucket_bounds(bar.time, norm_tf, root_symbol=root_symbol)
        if b_end <= trigger_close_utc:
            dedup_by_time[bar.time] = bar

    causal_bars = [dedup_by_time[t] for t in sorted(dedup_by_time)]
    flags: dict[str, Any] = {}

    if not causal_bars:
        flags[f"missing_{norm_tf}_bars"] = True
        return _empty_tf_snapshot(norm_tf), flags

    last_bar = causal_bars[-1]
    _, source_close_utc = bucket_bounds(last_bar.time, norm_tf, root_symbol=root_symbol)
    if norm_tf in {"15m", "45m", "135m"} and source_close_utc < trigger_close_utc:
        flags[f"stale_{norm_tf}_bar"] = True
        return _empty_tf_snapshot(norm_tf), flags
    if norm_tf == "405m":
        expected_405_close = latest_closed_bucket_end_utc(
            trigger_close_utc, "405m", root_symbol=root_symbol
        )
        if source_close_utc < expected_405_close and has_open_session_in_range(
            source_close_utc, expected_405_close, root_symbol=root_symbol
        ):
            flags["stale_405m_bar"] = True
            return _empty_tf_snapshot(norm_tf), flags

    state: TrendMagicState | None = None
    last_point: TrendMagicPoint | None = None
    last_flip_idx: int | None = None
    tr_window: list[float] = []
    prev_close: float | None = None

    for idx, bar in enumerate(causal_bars):
        high = float(bar.high)
        low = float(bar.low)
        close = float(bar.close)
        tr_val = (
            (high - low)
            if prev_close is None
            else max(high - low, abs(high - prev_close), abs(low - prev_close))
        )
        prev_close = close
        tr_window.append(tr_val)
        if len(tr_window) > 5:
            tr_window.pop(0)

        state, point = step_trend_magic(
            state,
            bar,
            cci_period=20,
            atr_period=5,
            atr_multiplier=1.0,
            use_typical_price=True,
            atr_smoothing="sma",
            reset_on_flip=False,
        )
        if point is not None:
            last_point = point
            if point.flipped:
                last_flip_idx = idx

    atr_5: float | None = None
    if last_point is not None:
        atr_5 = float(last_point.atr)
    elif len(tr_window) == 5:
        atr_5 = sum(tr_window) / 5.0

    if last_point is not None:
        tm_value: float | None = float(last_point.value)
        tm_dir: Literal["BULL", "BEAR"] | None = "BULL" if last_point.is_bull else "BEAR"
        tm_dist_ticks: float | None = (float(last_bar.close) - tm_value) / tick_size
        cci_20: float | None = float(last_point.cci)
        tm_bars_since_flip: int | None = (
            (len(causal_bars) - 1) - last_flip_idx if last_flip_idx is not None else None
        )
    else:
        tm_value = None
        tm_dir = None
        tm_dist_ticks = None
        cci_20 = None
        tm_bars_since_flip = None
        flags[f"warmup_{norm_tf}_tm"] = True

    volume = float(last_bar.volume)
    bar_dir: Literal["BULL", "BEAR"] = (
        "BULL" if float(last_bar.close) >= float(last_bar.open) else "BEAR"
    )
    if len(causal_bars) >= 20:
        vol_sma20: float | None = sum(float(b.volume) for b in causal_bars[-20:]) / 20.0
        vol_ratio: float | None = (volume / vol_sma20) if vol_sma20 > 0.0 else None
    else:
        vol_sma20 = None
        vol_ratio = None
        flags[f"warmup_{norm_tf}_vol_sma20"] = True

    return (
        BT7HTfSnapshot(
            timeframe=norm_tf,
            tm_value=tm_value,
            tm_dir=tm_dir,
            tm_dist_ticks=tm_dist_ticks,
            tm_bars_since_flip=tm_bars_since_flip,
            cci_20=cci_20,
            atr_5=atr_5,
            volume=volume,
            vol_sma20=vol_sma20,
            vol_ratio=vol_ratio,
            bar_dir=bar_dir,
            source_bar_close_utc=source_close_utc,
        ),
        flags,
    )


def _safe_log_gate_warning(message: str, *args: Any) -> None:
    try:
        logger.warning(message, *args)
    except Exception:
        return


def _derive_optional_405m_gate_fields(
    *,
    bars_405m: Sequence[OHLCVBar],
    trigger_close_utc: int,
    root_symbol: str | None,
    contract_id: str,
) -> tuple[
    int | None,
    TrendMagic405mAgeCertainty,
    float | None,
    Literal["bull", "bear"] | None,
    TrendMagicMtfRowStatus,
    int | None,
    int | None,
]:
    expected_405_close = latest_closed_bucket_end_utc(
        trigger_close_utc,
        "405m",
        root_symbol=root_symbol,
    )
    gate = compute_canonical_405m_gate_from_bars(
        bars_405m,
        root_symbol=root_symbol,
        asset_class=infer_asset_class(root_symbol, contract_id),
        effective_as_of_utc=trigger_close_utc,
        expected_closed_end_utc=expected_405_close,
        closed_corrupted=False,
    )
    if (
        gate.age_certainty in {"exact", "lower_bound"}
        and gate.tm_age is not None
        and gate.cci is not None
        and gate.tm_dir in {"bull", "bear"}
    ):
        return (
            gate.tm_age,
            gate.age_certainty,
            gate.cci,
            gate.tm_dir,
            gate.source_status,
            gate.source_bar_time,
            gate.source_bar_close_utc,
        )
    return (
        None,
        "unavailable",
        None,
        None,
        gate.source_status,
        gate.source_bar_time,
        gate.source_bar_close_utc,
    )


def build_mtf_feature_snapshot(
    *,
    bars_by_tf: Mapping[str, Sequence[OHLCVBar]],
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
    trigger_close_utc: int,
    tick_size: float,
    root_symbol: str | None,
    extra_quality_flags: Mapping[str, Any] | None = None,
) -> BT7HMtfSnapshot:
    """Build synchronized causal 15m/45m/135m/405m features strictly <= trigger_close_utc.

    `wick_ratio` measures the directional rejection wick relative to the candle range:
    lower wick `(min(open, close) - low) / (high - low)` for `LOW` zones, and upper wick
    `(high - max(open, close)) / (high - low)` for `HIGH` zones (0.0 on zero-range bars).
    """
    if not isinstance(zone, BT7HZone):
        raise ValueError("zone must be a BT7HZone")
    if not isinstance(prev_135m, OHLCVBar) or not isinstance(curr_135m, OHLCVBar):
        raise ValueError("prev_135m and curr_135m must be OHLCVBar instances")
    safe_trigger_close = _validate_int_timestamp(trigger_close_utc, "trigger_close_utc")
    safe_tick = _validate_tick_size(tick_size)
    eff_root = (
        root_symbol.strip().upper()
        if root_symbol and root_symbol.strip()
        else infer_root_symbol(zone.contract_id)
    )

    normalized_bars: dict[str, Sequence[OHLCVBar]] = {}
    for raw_tf, seq in bars_by_tf.items():
        normalized_bars[normalize_timeframe(raw_tf)] = seq

    by_timeframe: dict[str, BT7HTfSnapshot] = {}
    quality_flags: dict[str, Any] = dict(extra_quality_flags) if extra_quality_flags else {}
    for tf in BT7H_MTF_TIMEFRAMES:
        tf_snap, tf_flags = _compute_single_tf_snapshot(
            tf=tf,
            bars=normalized_bars.get(tf, ()),
            trigger_close_utc=safe_trigger_close,
            tick_size=safe_tick,
            root_symbol=eff_root,
        )
        by_timeframe[tf] = tf_snap
        quality_flags.update(tf_flags)

    zone_width_ticks = (float(zone.top) - float(zone.bot)) / safe_tick
    curr_open = float(curr_135m.open)
    curr_high = float(curr_135m.high)
    curr_low = float(curr_135m.low)
    curr_close = float(curr_135m.close)

    if zone.kind == "LOW":
        sweep_depth_ticks = max(0.0, (float(zone.mid) - curr_low) / safe_tick)
        rejection_wick = max(0.0, min(curr_open, curr_close) - curr_low)
    else:
        sweep_depth_ticks = max(0.0, (curr_high - float(zone.mid)) / safe_tick)
        rejection_wick = max(0.0, curr_high - max(curr_open, curr_close))

    candle_range = curr_high - curr_low
    if candle_range <= 0.0:
        wick_ratio = 0.0
        body_ratio = 0.0
    else:
        wick_ratio = rejection_wick / candle_range
        body_ratio = abs(curr_close - curr_open) / candle_range

    ny_session_bucket = classify_ny_research_session_bucket(safe_trigger_close)
    quality_flags_json = json.dumps(
        quality_flags,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )

    gate_405m_derivation_failed = False
    gate_405m_source_status: TrendMagicMtfRowStatus | None = None
    gate_405m_source_bar_time: int | None = None
    gate_405m_source_bar_close_utc: int | None = None
    if "405m" in by_timeframe:
        try:
            (
                tm_age,
                age_certainty,
                gate_cci,
                gate_tm_dir,
                gate_405m_source_status,
                gate_405m_source_bar_time,
                gate_405m_source_bar_close_utc,
            ) = _derive_optional_405m_gate_fields(
                bars_405m=normalized_bars.get("405m", ()),
                trigger_close_utc=safe_trigger_close,
                root_symbol=eff_root,
                contract_id=zone.contract_id,
            )
            by_timeframe["405m"] = replace(
                by_timeframe["405m"],
                tm_age=tm_age,
                age_certainty=age_certainty,
                gate_cci=gate_cci,
                gate_tm_dir=gate_tm_dir,
            )
        except Exception as exc:
            gate_405m_derivation_failed = True
            _safe_log_gate_warning(
                "Optional 405m Gate age/certainty derivation failed for contract=%s (%s)",
                zone.contract_id,
                type(exc).__name__,
            )

    return BT7HMtfSnapshot(
        by_timeframe=by_timeframe,
        zone_width_ticks=zone_width_ticks,
        sweep_depth_ticks=sweep_depth_ticks,
        wick_ratio=wick_ratio,
        body_ratio=body_ratio,
        ny_session_bucket=ny_session_bucket,
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags=quality_flags,
        quality_flags_json=quality_flags_json,
        gate_405m_derivation_failed=gate_405m_derivation_failed,
        gate_405m_source_status=gate_405m_source_status,
        gate_405m_source_bar_time=gate_405m_source_bar_time,
        gate_405m_source_bar_close_utc=gate_405m_source_bar_close_utc,
    )


def _format_escaped_price(value: float | None) -> str:
    return html.escape(_format_price(value), quote=False)


def _build_zone_table(zone: BT7HZone) -> str:
    bot_s = _format_escaped_price(zone.bot)
    mid_s = _format_escaped_price(zone.mid)
    top_s = _format_escaped_price(zone.top)
    zone_val_w = max(8, len(bot_s), len(mid_s), len(top_s))
    top_border = f"┌{'─' * 6}┬{'─' * (zone_val_w + 2)}┐"
    bot_border = f"└{'─' * 6}┴{'─' * (zone_val_w + 2)}┘"
    rows = [
        f"│ Top  │ {top_s.ljust(zone_val_w)} │",
        f"│ Mid  │ {mid_s.ljust(zone_val_w)} │",
        f"│ Bot  │ {bot_s.ljust(zone_val_w)} │",
    ]
    return "\n".join([top_border, *rows, bot_border])


def _build_tm_table(snapshot: BT7HMtfSnapshot) -> str:
    tm_rows: list[tuple[str, str, str]] = []
    for tf in reversed(BT7H_MTF_TIMEFRAMES):
        tf_snap = snapshot.by_timeframe.get(tf)
        if tf_snap is None or tf_snap.tm_dir is None or tf_snap.tm_value is None:
            tm_rows.append((tf, "N/A", "  N/A"))
        else:
            level_s = _format_escaped_price(tf_snap.tm_value)
            dir_cell = _TM_DIR_CELLS.get(tf_snap.tm_dir)
            if dir_cell is None:
                safe_dir = html.escape(str(tf_snap.tm_dir), quote=False)
                dir_cell = f"  {safe_dir}"
            tm_rows.append((tf, level_s, dir_cell))

    tm_val_w = max(8, *(len(level_s) for _, level_s, _ in tm_rows))
    header_row = f"  TF  │ {'Level'.ljust(tm_val_w)} │  Dir"
    mid_border = f"{'─' * 6}┼{'─' * (tm_val_w + 2)}┼{'─' * 6}"
    body_rows = [
        f" {tf:>4} │ {level_s.ljust(tm_val_w)} │{dir_cell}"
        for tf, level_s, dir_cell in tm_rows
    ]
    return "\n".join([header_row, mid_border, *body_rows])


def _format_405m_gate_telegram_line(
    gate: TrendMagic405mGate,
    *,
    signal_direction: str,
) -> str:
    if gate.level == "unavailable":
        if gate.asset_class == "FX":
            return "⚪ 405m GATE [FX]: N/A"
        if (
            gate.reason_code == "age_unproven"
            and gate.tm_age is not None
            and gate.cci is not None
        ):
            cci_disp = format_gate_405m_cci_display(gate.cci, level=gate.level)
            return f"⚪ 405m GATE [FUT]: N/A (Age ≥{gate.tm_age} unproven · CCI {cci_disp})"
        return "⚪ 405m GATE [FUT]: N/A"

    if signal_direction not in {"LONG", "SHORT"}:
        return f"⚪ 405m GATE [{gate.asset_class}]: N/A"

    if gate.asset_class == "FX":
        if signal_direction == gate.blocked_direction:
            return "🔴 COUNTER-TM405 — Avoid"
        return "🟢 OK (Aligned TM405)"

    age_disp = (
        f"≥{gate.tm_age}"
        if gate.age_certainty == "lower_bound"
        else f"{gate.tm_age}"
    )
    cci_disp = format_gate_405m_cci_display(gate.cci, level=gate.level)
    if gate.level == "block":
        if signal_direction == gate.blocked_direction:
            return f"🔴 NO {signal_direction} (Spike · CCI {cci_disp}) — Avoid"
        return f"🟢 OK ({signal_direction} Allowed · Age {age_disp}, CCI {cci_disp})"
    if gate.level == "caution":
        if signal_direction == gate.affected_direction:
            return f"🟡 CAUTION {signal_direction} (Late · Age {age_disp}, CCI {cci_disp})"
        return f"🟢 OK ({signal_direction} Allowed · Age {age_disp}, CCI {cci_disp})"
    return f"🟢 OK ({signal_direction} Allowed · Age {age_disp}, CCI {cci_disp})"


def _try_append_405m_gate_line(
    *,
    base_message: str,
    symbol: str | None,
    contract_id: str,
    zone: BT7HZone,
    case_type: BT7HCaseType,
    snapshot: BT7HMtfSnapshot,
    gate_405m_closed_corrupted: bool = False,
) -> str:
    if snapshot.gate_405m_derivation_failed:
        logger.warning(
            "Skipping 405m Gate Telegram enrichment after optional derivation failure; "
            "falling back to legacy message for contract=%s",
            contract_id,
        )
        return base_message
    try:
        asset_class = infer_asset_class(symbol, contract_id)
        signal_direction = bt7h_direction_for_case(zone.kind, case_type)
        snap_405 = snapshot.by_timeframe.get("405m")

        eff_cci: float | None = None
        eff_dir: Literal["bull", "bear"] | None = None
        eff_age: int | None = None
        eff_certainty: TrendMagic405mAgeCertainty = "unavailable"
        if snap_405 is not None:
            eff_cci = snap_405.gate_cci if snap_405.gate_cci is not None else snap_405.cci_20
            if snap_405.gate_tm_dir in {"bull", "bear"}:
                eff_dir = snap_405.gate_tm_dir
            elif snap_405.tm_dir in {"BULL", "BEAR"}:
                eff_dir = "bull" if snap_405.tm_dir == "BULL" else "bear"
            eff_age = snap_405.tm_age
            eff_certainty = snap_405.age_certainty

        cci_valid = (
            not gate_405m_closed_corrupted
            and snap_405 is not None
            and eff_certainty in {"exact", "lower_bound"}
            and eff_age is not None
            and not isinstance(eff_age, bool)
            and eff_age >= 1
            and eff_cci is not None
            and not isinstance(eff_cci, bool)
            and math.isfinite(eff_cci)
            and eff_dir in {"bull", "bear"}
        )

        if gate_405m_closed_corrupted:
            eff_source_status: TrendMagicMtfRowStatus = "corrupted"
            eff_bar_time: int | None = None
            eff_bar_close: int | None = None
            eff_cci_valid = False
        elif snapshot.gate_405m_source_status is not None:
            eff_source_status = snapshot.gate_405m_source_status
            eff_bar_time = snapshot.gate_405m_source_bar_time
            eff_bar_close = snapshot.gate_405m_source_bar_close_utc
            eff_cci_valid = cci_valid and eff_source_status == "ok"
        else:
            eff_source_status = "ok" if cci_valid else "no_data"
            eff_bar_time = None
            eff_bar_close = (
                snap_405.source_bar_close_utc if (cci_valid and snap_405 is not None) else None
            )
            eff_cci_valid = cci_valid

        gate = evaluate_trend_magic_405m_gate(
            asset_class=asset_class,
            cci_valid=eff_cci_valid,
            tm_dir=eff_dir if eff_cci_valid else None,
            tm_age=eff_age if eff_cci_valid else None,
            age_certainty=eff_certainty if eff_cci_valid else "unavailable",
            cci=float(eff_cci) if (eff_cci_valid and eff_cci is not None) else None,
            source_status=eff_source_status,
            source_bar_time=eff_bar_time,
            source_bar_close_utc=eff_bar_close,
        )
        gate_line = _format_405m_gate_telegram_line(gate, signal_direction=signal_direction)
        safe_gate_line = html.escape(gate_line, quote=False)
        enriched = f"{base_message}\n{safe_gate_line}"
        if len(enriched) > _TELEGRAM_HTML_MAX_CHARS:
            logger.warning(
                "405m Gate Telegram enrichment exceeded %d chars (%d); "
                "falling back to legacy message",
                _TELEGRAM_HTML_MAX_CHARS,
                len(enriched),
            )
            return base_message
        return enriched
    except Exception as exc:
        _safe_log_gate_warning(
            "405m Gate Telegram enrichment failed; falling back to legacy message (%s)",
            type(exc).__name__,
        )
        return base_message


def format_bt7h_telegram_message(
    *,
    event_id: str,
    symbol: str | None,
    contract_id: str,
    live_mode: bool,
    zone: BT7HZone,
    case_type: BT7HCaseType,
    curr_135m: OHLCVBar,
    trigger_close_utc: int,
    snapshot: BT7HMtfSnapshot,
    gate_405m_closed_corrupted: bool = False,
) -> str:
    """Format a secret-free BT_7H 135m revert Telegram HTML grid notification (D-01)."""
    clean_contract = contract_id.strip().upper()
    clean_symbol = (
        symbol.strip().upper()
        if symbol and symbol.strip()
        else infer_root_symbol(clean_contract)
    )
    header_symbol = (
        clean_symbol if clean_symbol and clean_symbol != clean_contract else clean_contract
    )
    _ = live_mode
    mode_label = "LIVE"
    zone_label = f"BT_7H_{zone.kind}"
    case_icon = _CASE_COLOR_ICONS.get(case_type, "⚪")

    safe_header_symbol = html.escape(header_symbol, quote=False)
    safe_contract = html.escape(clean_contract, quote=False)
    safe_case_type = html.escape(case_type, quote=False)
    safe_zone_label = html.escape(zone_label, quote=False)
    safe_close = _format_escaped_price(curr_135m.close)
    safe_ny = html.escape(format_ny_timestamp(trigger_close_utc), quote=False)
    safe_vn = html.escape(format_vn_timestamp(trigger_close_utc), quote=False)
    safe_event_id = html.escape(event_id, quote=False)

    zone_table = _build_zone_table(zone)
    tm_table = _build_tm_table(snapshot)

    if case_type in BT7H_BREAK_CASES:
        safe_direction = html.escape(bt7h_direction_for_case(zone.kind, case_type), quote=False)
        case_line = (
            f"{case_icon} {safe_case_type} · {safe_direction} (405m INVALIDATED)"
            f" · <code>{safe_contract}</code>"
        )
    else:
        case_line = f"{case_icon} {safe_case_type} · <code>{safe_contract}</code>"

    base_message = "\n".join(
        [
            f"🤖 <b>[{mode_label}] {safe_header_symbol} · {safe_zone_label}</b>",
            case_line,
            "",
            f"🎯 <b>ZONE (135m Close: {safe_close})</b>",
            f"<pre>{zone_table}</pre>",
            "",
            "📊 <b>TREND MAGIC (20,5,1)</b>",
            f"<pre>{tm_table}</pre>",
            "",
            "⏳ <b>TIMEZONE</b>",
            f"NY: {safe_ny}",
            f"VN: {safe_vn}",
            f"⚠️ <code>{safe_event_id}</code>",
        ]
    )
    return _try_append_405m_gate_line(
        base_message=base_message,
        symbol=clean_symbol,
        contract_id=clean_contract,
        zone=zone,
        case_type=case_type,
        snapshot=snapshot,
        gate_405m_closed_corrupted=gate_405m_closed_corrupted,
    )


def format_bt7h_test_telegram_message(*, live_mode: bool, now_utc: int) -> str:
    """Format the sample BT_7H HTML grid message for manual Telegram connectivity tests."""
    sample_zone = BT7HZone(
        zone_id="bt7h-sample-test-zone",
        kind="LOW",
        provider="topstepx",
        live_mode=live_mode,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=now_utc - 48_600,
        bar2_time_utc=now_utc - 24_300,
        activated_at_close_utc=now_utc - 8_100,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=7359.0,
        mid=7382.125,
        top=7405.25,
        status="ACTIVE",
    )
    sample_curr_135m = OHLCVBar(
        time=now_utc - 8_100,
        open=7380.0,
        high=7395.0,
        low=7378.0,
        close=7392.75,
        volume=100.0,
        is_closed=True,
    )

    def _sample_tf(
        tf: str,
        tm_dir: Literal["BULL", "BEAR"],
        tm_value: float,
        *,
        cci_20: float | None = None,
        tm_age: int | None = None,
        age_certainty: TrendMagic405mAgeCertainty = "unavailable",
    ) -> BT7HTfSnapshot:
        return BT7HTfSnapshot(
            timeframe=tf,
            tm_value=tm_value,
            tm_dir=tm_dir,
            tm_dist_ticks=None,
            tm_bars_since_flip=None,
            cci_20=cci_20,
            atr_5=None,
            volume=None,
            vol_sma20=None,
            vol_ratio=None,
            bar_dir=None,
            source_bar_close_utc=None,
            tm_age=tm_age,
            age_certainty=age_certainty,
        )

    sample_snapshot = BT7HMtfSnapshot(
        by_timeframe={
            "15m": _sample_tf("15m", "BULL", 7388.5),
            "45m": _sample_tf("45m", "BULL", 7385.25),
            "135m": _sample_tf("135m", "BULL", 7379.0),
            "405m": _sample_tf(
                "405m",
                "BEAR",
                7412.5,
                cci_20=-64.0,
                tm_age=4,
                age_certainty="exact",
            ),
        },
        zone_width_ticks=185.0,
        sweep_depth_ticks=12.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )
    body = format_bt7h_telegram_message(
        event_id="bt7h-evt-sample-test",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=live_mode,
        zone=sample_zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=sample_curr_135m,
        trigger_close_utc=now_utc,
        snapshot=sample_snapshot,
    )
    return f"🧪 <b>[TEST FORMAT]</b> TopstepX Chart Terminal: Telegram test alert OK\n{body}"


def bar_intersects_ranges(
    start_ts: int,
    end_ts: int,
    ranges: Sequence[tuple[int, int]],
) -> bool:
    """Return True iff half-open interval [start_ts, end_ts) overlaps any [d_start, d_end)."""
    return any(d_start < end_ts and d_end > start_ts for d_start, d_end in ranges)


def filter_clean_closed_bars(
    raw_bars: Sequence[OHLCVBar],
    *,
    timeframe: str,
    root_symbol: str | None,
    horizon_close_utc: int,
    defective_ranges: Sequence[tuple[int, int]] = (),
) -> list[OHLCVBar]:
    """Keep closed bars strictly <= horizon_close_utc not overlapping defective ranges."""
    norm_tf = normalize_timeframe(timeframe)
    clean: list[OHLCVBar] = []
    for bar in raw_bars:
        if not bar.is_closed:
            continue
        _, b_end = bucket_bounds(bar.time, norm_tf, root_symbol=root_symbol)
        if b_end > horizon_close_utc:
            continue
        if defective_ranges and bar_intersects_ranges(bar.time, b_end, defective_ranges):
            continue
        clean.append(bar)
    return clean


def expected_open_sub_buckets(
    b_open: int,
    b_end: int,
    source_tf: str,
    *,
    root_symbol: str | None,
) -> list[int]:
    """Return all open-session source sub-bucket starts inside [b_open, b_end)."""
    step = timeframe_seconds(source_tf)
    expected: list[int] = []
    cur = b_open
    while cur < b_end:
        if is_market_open(cur, root_symbol=root_symbol):
            expected.append(cur)
        cur += step
    return expected


def resample_complete_buckets(
    source_bars: Sequence[OHLCVBar],
    *,
    source_tf: str,
    target_tf: str,
    root_symbol: str | None,
    horizon_close_utc: int,
    defective_target_ranges: Sequence[tuple[int, int]] = (),
) -> list[OHLCVBar]:
    """Resample closed source bars into validated complete target buckets <= horizon_close_utc."""
    if not source_bars:
        return []
    ordered = sorted(
        (b for b in source_bars if b.is_closed and b.time < horizon_close_utc),
        key=lambda b: b.time,
    )
    if not ordered:
        return []
    times = [b.time for b in ordered]
    buckets = assign_bucket_open_utc(times, target_tf)
    grouped: OrderedDict[int, list[OHLCVBar]] = OrderedDict()
    for b_open, bar in zip(buckets, ordered, strict=True):
        grouped.setdefault(b_open, []).append(bar)

    out: list[OHLCVBar] = []
    for b_open, items in grouped.items():
        _, b_end = bucket_bounds(b_open, target_tf, root_symbol=root_symbol)
        if b_end > horizon_close_utc:
            continue
        if defective_target_ranges and bar_intersects_ranges(
            b_open, b_end, defective_target_ranges
        ):
            continue
        expected_opens = expected_open_sub_buckets(
            b_open,
            b_end,
            source_tf,
            root_symbol=root_symbol,
        )
        present_opens = {item.time for item in items if item.is_closed}
        if not expected_opens or not set(expected_opens).issubset(present_opens):
            continue

        candidate = {
            "time": b_open,
            "open": float(items[0].open),
            "high": max(float(item.high) for item in items),
            "low": min(float(item.low) for item in items),
            "close": float(items[-1].close),
            "volume": sum(float(item.volume) for item in items),
            "is_closed": True,
        }
        val = validate_ohlcv_bar(
            candidate,
            is_closed=True,
            max_timestamp=max(horizon_close_utc, b_open) + DEFAULT_MAX_FUTURE_SKEW_SEC,
        )
        if val.is_valid and val.bar is not None:
            out.append(val.bar)
    return out


__all__ = [
    "BT7H_BREAK_CASES",
    "BT7H_MTF_TIMEFRAMES",
    "BT7H_REVERSE_CASES",
    "BT7H_SESSION_BUCKET_VERSION",
    "BT7H_STRATEGY_ID",
    "BT7HBreakTiming",
    "BT7HCaseType",
    "BT7HClaimGroup",
    "BT7HMtfSnapshot",
    "BT7HSessionBucket",
    "BT7HTfSnapshot",
    "DEFECTIVE_COVERAGE_STATUSES",
    "bar_intersects_ranges",
    "bt7h_claim_group_for_case",
    "bt7h_direction_for_case",
    "build_mtf_feature_snapshot",
    "classify_bt7h_135m_break_case",
    "classify_bt7h_135m_case",
    "classify_ny_research_session_bucket",
    "compute_bt7h_event_id",
    "expected_open_sub_buckets",
    "filter_clean_closed_bars",
    "format_bt7h_telegram_message",
    "format_bt7h_test_telegram_message",
    "format_ny_timestamp",
    "resample_complete_buckets",
]
