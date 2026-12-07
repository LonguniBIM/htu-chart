"""WP3A Causal Signal Feature Store: 100% support windows, feature_allowlist_v1, fail-closed MGC join (R2, F24, V07)."""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_right
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_causal_feature_to_catalog,
)
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path
from research.archive.coverage import enumerate_expected_open_buckets
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json
from research.roll.rollover import TimestampedBar

ensure_backend_engine_on_path()

from app.engine.bt7h import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    BT7HState,
    BT7HZone,
    eligible_bt7h_zones_for_ltf_bar,
    step_bt7h_state,
)
from app.engine.instruments import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    get_instrument_spec,
    validate_root_symbol,
)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    NY_TZ,
    HolidaySpec,
    bucket_bounds,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
)

BT7H_SESSION_BUCKET_VERSION = "ny_research_v1"
FEATURE_VERSION_V1 = "feat_v1"


@dataclass(frozen=True)
class _TfSnapshot:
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


@dataclass(frozen=True)
class _TmPoint:
    value: float
    is_bull: bool
    cci: float
    atr: float
    flipped: bool


@dataclass(frozen=True)
class _TmState:
    prev_close: float | None = None
    tr_window: tuple[float, ...] = ()
    src_window: tuple[float, ...] = ()
    prev_trend: float | None = None
    prev_is_bull: bool | None = None


def _step_trend_magic_pure(
    state: _TmState | None,
    bar: OHLCVBar,
    *,
    cci_period: int = 20,
    atr_period: int = 5,
    atr_multiplier: float = 1.0,
) -> tuple[_TmState, _TmPoint | None]:
    """Pure stdlib mirror of app.engine.indicators.step_trend_magic(20, 5, 1.0, sma)."""
    cur = _TmState() if state is None else state
    high = float(bar.high)
    low = float(bar.low)
    close = float(bar.close)

    tr_t = (
        (high - low)
        if cur.prev_close is None
        else max(high - low, abs(high - cur.prev_close), abs(low - cur.prev_close))
    )
    next_tr_window = (cur.tr_window + (tr_t,))[-atr_period:]
    atr_t = (sum(next_tr_window) / float(atr_period)) if len(next_tr_window) == atr_period else None

    src_t = (high + low + close) / 3.0
    next_src_window = (cur.src_window + (src_t,))[-cci_period:]
    cci_t: float | None = None
    if len(next_src_window) == cci_period:
        mean = sum(next_src_window) / float(cci_period)
        md = sum(abs(x - mean) for x in next_src_window) / float(cci_period)
        cci_t = 0.0 if md == 0.0 else (src_t - mean) / (0.015 * md)

    point: _TmPoint | None = None
    next_trend = cur.prev_trend
    next_is_bull = cur.prev_is_bull

    if atr_t is not None and cci_t is not None:
        up_t = low - atr_t * atr_multiplier
        down_t = high + atr_t * atr_multiplier
        is_bull = cci_t >= 0.0
        if cur.prev_trend is None or cur.prev_is_bull is None:
            magic = up_t if is_bull else down_t
            flipped = False
        else:
            flipped = is_bull != cur.prev_is_bull
            magic = max(up_t, cur.prev_trend) if is_bull else min(down_t, cur.prev_trend)
        point = _TmPoint(value=magic, is_bull=is_bull, cci=cci_t, atr=atr_t, flipped=flipped)
        next_trend = magic
        next_is_bull = is_bull

    next_state = _TmState(
        prev_close=close,
        tr_window=next_tr_window,
        src_window=next_src_window,
        prev_trend=next_trend,
        prev_is_bull=next_is_bull,
    )
    return next_state, point


def _classify_ny_session_bucket_pure(ts_utc: int) -> Literal["ASIA", "LONDON", "NY_RTH", "NY_PM"]:
    ny_dt = datetime.fromtimestamp(ts_utc, tz=UTC).astimezone(NY_TZ)
    minute_of_day = ny_dt.hour * 60 + ny_dt.minute
    if minute_of_day >= 18 * 60:
        return "ASIA"
    if minute_of_day < 9 * 60 + 30:
        return "LONDON"
    if minute_of_day < 16 * 60:
        return "NY_RTH"
    return "NY_PM"


def _classify_bt7h_135m_case_pure(
    zone: BT7HZone,
    prev_135m: OHLCVBar,
    curr_135m: OHLCVBar,
) -> str | None:
    """Pure stdlib mirror of app.engine.bt7h_signals.classify_bt7h_135m_case (Cases 1-4)."""
    if not prev_135m.is_closed or not curr_135m.is_closed:
        return None
    if prev_135m.time >= curr_135m.time:
        raise ValueError(f"prev_135m.time ({prev_135m.time}) must be < curr_135m.time ({curr_135m.time})")
    mid = float(zone.mid)
    prev_close = float(prev_135m.close)
    curr_open = float(curr_135m.open)
    curr_high = float(curr_135m.high)
    curr_low = float(curr_135m.low)
    curr_close = float(curr_135m.close)

    matches: list[str] = []
    if zone.kind == "LOW":
        opened_above_mid = (curr_open > mid) or (curr_open == mid and prev_close >= mid)
        swept_from_above = opened_above_mid and curr_low <= mid
        if swept_from_above and curr_close > mid and curr_close > curr_open:
            matches.append("CASE_1_SUPER_REVERSE")
        if swept_from_above and curr_close > mid and curr_close <= curr_open:
            matches.append("CASE_2_STRONG_REVERSE")
        if (prev_close < mid or curr_open < mid) and not swept_from_above and curr_close > mid:
            matches.append("CASE_3_MEDIUM_REVERSE")
        if prev_close < mid and curr_open <= mid and curr_close > curr_open and curr_close <= mid:
            matches.append("CASE_4_WEAK_REVERSE")
    elif zone.kind == "HIGH":
        opened_below_mid = (curr_open < mid) or (curr_open == mid and prev_close <= mid)
        swept_from_below = opened_below_mid and curr_high >= mid
        if swept_from_below and curr_close < mid and curr_close < curr_open:
            matches.append("CASE_1_SUPER_REVERSE")
        if swept_from_below and curr_close < mid and curr_close >= curr_open:
            matches.append("CASE_2_STRONG_REVERSE")
        if (prev_close > mid or curr_open > mid) and not swept_from_below and curr_close < mid:
            matches.append("CASE_3_MEDIUM_REVERSE")
        if prev_close > mid and curr_open >= mid and curr_close < curr_open and curr_close >= mid:
            matches.append("CASE_4_WEAK_REVERSE")
    else:
        raise ValueError(f"Unsupported zone.kind: {zone.kind!r}")

    if len(matches) > 1:
        raise RuntimeError(f"Overlapping BT_7H Case 1-4 predicates matched: {matches}")
    return matches[0] if matches else None


def _compute_bt7h_event_id_pure(
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    calculation_version: str,
    zone_id: str,
    bar_135m_time_utc: int,
) -> str:
    payload = json.dumps(
        [
            provider.strip().lower(),
            bool(live_mode),
            contract_id.strip().upper(),
            calculation_version.strip(),
            zone_id.strip(),
            int(bar_135m_time_utc),
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    return f"bt7h-evt-{hashlib.sha256(payload).hexdigest()[:16]}"

# Strictly causal feature allowlist (F24 / SPEC §6.3).
# Zero forward-excursion outcomes or horizon_* flags may ever enter this set.
FEATURE_ALLOWLIST_V1: frozenset[str] = frozenset(
    {
        "bar_open",
        "bar_high",
        "bar_low",
        "bar_close",
        "bar_volume",
        "zone_kind",
        "zone_bot",
        "zone_mid",
        "zone_top",
        "zone_width_ticks",
        "zone_activated_at_close_utc",
        "zone_invalidated_at_close_utc",
        "case_type",
        "trade_direction",
        "ny_session_bucket",
        "session_bucket_version",
        "sweep_depth_ticks",
        "wick_ratio",
        "body_ratio",
        "tm_135m_value",
        "tm_135m_dir",
        "tm_135m_dist_ticks",
        "tm_135m_bars_since_flip",
        "cci_135m",
        "atr_135m",
        "vol_ratio_135m",
        "bar_135m_dir",
        "tm_45m_dir",
        "atr_45m",
        "bar_45m_dir",
        "source_45m_bar_close_utc",
        "tm_15m_dir",
        "atr_15m",
        "bar_15m_dir",
        "source_15m_bar_close_utc",
        "tm_405m_dir",
        "atr_405m",
        "bar_405m_dir",
        "source_405m_bar_close_utc",
        "mgc_tm_135m_dir",
        "mgc_bar_45m_dir",
        "mgc_tm_aligned",
        "bar45_aligned",
        "causal_quality_flags",
    }
)

# Forward-excursion fields from bt7h_dataset_service.py:963-1007 quarantined out of feature store.
FORBIDDEN_FORWARD_EXCURSION_FIELDS: frozenset[str] = frozenset(
    {
        "mfe_1bar_ticks",
        "mae_1bar_ticks",
        "horizon_1bar_complete",
        "mfe_3bar_ticks",
        "mae_3bar_ticks",
        "horizon_3bar_complete",
        "mfe_6bar_ticks",
        "mae_6bar_ticks",
        "horizon_6bar_complete",
        "horizon_1bar_incomplete",
        "horizon_1bar_incomplete_reason",
        "horizon_3bar_incomplete",
        "horizon_3bar_incomplete_reason",
        "horizon_6bar_incomplete",
        "horizon_6bar_incomplete_reason",
    }
)

ALLOWED_CAUSAL_QUALITY_FLAGS: frozenset[str] = frozenset(
    {
        "missing_15m_bars",
        "missing_45m_bars",
        "missing_135m_bars",
        "missing_405m_bars",
        "stale_15m_bar",
        "stale_45m_bar",
        "stale_135m_bar",
        "stale_405m_bar",
        "warmup_15m_tm",
        "warmup_45m_tm",
        "warmup_135m_tm",
        "warmup_405m_tm",
        "warmup_15m_vol_sma20",
        "warmup_45m_vol_sma20",
        "warmup_135m_vol_sma20",
        "warmup_405m_vol_sma20",
    }
)

ELIGIBILITY_ELIGIBLE = "ELIGIBLE"
ELIGIBILITY_SUPPORT_GAP = "INELIGIBLE_SUPPORT_GAP"
ELIGIBILITY_STALE_MGC = "INELIGIBLE_STALE_MGC"
ELIGIBILITY_ZONE_BOUND = "INELIGIBLE_ZONE_BOUND"
ELIGIBILITY_CAUSAL_CLOCK = "INELIGIBLE_CAUSAL_CLOCK"
ELIGIBILITY_WARMUP = "INELIGIBLE_WARMUP"


@dataclass(frozen=True)
class SupportWindowCheck:
    """Result of 100% required expected open-session support bucket verification (R2)."""

    window_start_utc: int
    window_end_utc: int
    support_timeframe: str
    required_buckets: int
    observed_valid_buckets: int
    missing_buckets: tuple[int, ...]
    support_complete: bool
    latest_support_available_at_utc: int | None
    reason: str


@dataclass(frozen=True)
class MgcJoinResult:
    """Result of fail-closed backward MGC causal join (SPEC §6.3, F24)."""

    status: Literal["ALIGNED", "INELIGIBLE_STALE_MGC", "NOT_REQUIRED"]
    mgc_tm_135m_dir: Literal["BULL", "BEAR"] | None
    mgc_bar_45m_dir: Literal["BULL", "BEAR"] | None
    mgc_source_bar_close_utc: int | None
    mgc_source_available_at_utc: int | None
    reason: str


@dataclass(frozen=True)
class CausalSignalFeatureRecord:
    """Immutable WP3A causal_signal_features row ready for DuckDB projection."""

    event_id: str
    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    source_kind: str
    feature_version: str
    root_symbol: str
    bar_135m_time_utc: int
    bar_135m_close_utc: int
    decision_time_utc: int
    source_available_at_utc: int
    mgc_source_available_at_utc: int | None
    processing_delay_sec: int
    order_eligible_utc: int | None
    eligibility_status: str
    eligibility_reason: str
    required_support_buckets: int
    observed_valid_support_buckets: int
    support_complete: bool
    mgc_join_status: str
    mgc_source_bar_close_utc: int | None
    zone_id: str
    zone_kind: str
    zone_activated_at_close_utc: int
    zone_invalidated_at_close_utc: int | None
    zone_bot: float
    zone_mid: float
    zone_top: float
    zone_width_ticks: float
    case_type: str
    trade_direction: str
    ny_session_bucket: str
    session_bucket_version: str
    bar_open: float
    bar_high: float
    bar_low: float
    bar_close: float
    bar_volume: float
    sweep_depth_ticks: float
    wick_ratio: float
    body_ratio: float
    tm_135m_value: float | None
    tm_135m_dir: str | None
    tm_135m_dist_ticks: float | None
    tm_135m_bars_since_flip: int | None
    cci_135m: float | None
    atr_135m: float | None
    vol_ratio_135m: float | None
    bar_135m_dir: str | None
    tm_45m_dir: str | None
    atr_45m: float | None
    bar_45m_dir: str | None
    source_45m_bar_close_utc: int | None
    tm_15m_dir: str | None
    atr_15m: float | None
    bar_15m_dir: str | None
    source_15m_bar_close_utc: int | None
    tm_405m_dir: str | None
    atr_405m: float | None
    bar_405m_dir: str | None
    source_405m_bar_close_utc: int | None
    mgc_tm_135m_dir: str | None
    mgc_bar_45m_dir: str | None
    mgc_tm_aligned: bool | None
    bar45_aligned: bool | None
    features_json: str
    feature_row_sha256: str
    created_at_utc: int

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "provider": self.provider,
            "live_mode": self.live_mode,
            "contract_id": self.contract_id,
            "timeframe": self.timeframe,
            "source_kind": self.source_kind,
            "feature_version": self.feature_version,
            "root_symbol": self.root_symbol,
            "bar_135m_time_utc": self.bar_135m_time_utc,
            "bar_135m_close_utc": self.bar_135m_close_utc,
            "decision_time_utc": self.decision_time_utc,
            "source_available_at_utc": self.source_available_at_utc,
            "mgc_source_available_at_utc": self.mgc_source_available_at_utc,
            "processing_delay_sec": self.processing_delay_sec,
            "order_eligible_utc": self.order_eligible_utc,
            "eligibility_status": self.eligibility_status,
            "eligibility_reason": self.eligibility_reason,
            "required_support_buckets": self.required_support_buckets,
            "observed_valid_support_buckets": self.observed_valid_support_buckets,
            "support_complete": self.support_complete,
            "mgc_join_status": self.mgc_join_status,
            "mgc_source_bar_close_utc": self.mgc_source_bar_close_utc,
            "zone_id": self.zone_id,
            "zone_kind": self.zone_kind,
            "zone_activated_at_close_utc": self.zone_activated_at_close_utc,
            "zone_invalidated_at_close_utc": self.zone_invalidated_at_close_utc,
            "zone_bot": self.zone_bot,
            "zone_mid": self.zone_mid,
            "zone_top": self.zone_top,
            "zone_width_ticks": self.zone_width_ticks,
            "case_type": self.case_type,
            "trade_direction": self.trade_direction,
            "ny_session_bucket": self.ny_session_bucket,
            "session_bucket_version": self.session_bucket_version,
            "bar_open": self.bar_open,
            "bar_high": self.bar_high,
            "bar_low": self.bar_low,
            "bar_close": self.bar_close,
            "bar_volume": self.bar_volume,
            "sweep_depth_ticks": self.sweep_depth_ticks,
            "wick_ratio": self.wick_ratio,
            "body_ratio": self.body_ratio,
            "tm_135m_value": self.tm_135m_value,
            "tm_135m_dir": self.tm_135m_dir,
            "tm_135m_dist_ticks": self.tm_135m_dist_ticks,
            "tm_135m_bars_since_flip": self.tm_135m_bars_since_flip,
            "cci_135m": self.cci_135m,
            "atr_135m": self.atr_135m,
            "vol_ratio_135m": self.vol_ratio_135m,
            "bar_135m_dir": self.bar_135m_dir,
            "tm_45m_dir": self.tm_45m_dir,
            "atr_45m": self.atr_45m,
            "bar_45m_dir": self.bar_45m_dir,
            "source_45m_bar_close_utc": self.source_45m_bar_close_utc,
            "tm_15m_dir": self.tm_15m_dir,
            "atr_15m": self.atr_15m,
            "bar_15m_dir": self.bar_15m_dir,
            "source_15m_bar_close_utc": self.source_15m_bar_close_utc,
            "tm_405m_dir": self.tm_405m_dir,
            "atr_405m": self.atr_405m,
            "bar_405m_dir": self.bar_405m_dir,
            "source_405m_bar_close_utc": self.source_405m_bar_close_utc,
            "mgc_tm_135m_dir": self.mgc_tm_135m_dir,
            "mgc_bar_45m_dir": self.mgc_bar_45m_dir,
            "mgc_tm_aligned": self.mgc_tm_aligned,
            "bar45_aligned": self.bar45_aligned,
            "features_json": self.features_json,
            "feature_row_sha256": self.feature_row_sha256,
            "created_at_utc": self.created_at_utc,
        }


@dataclass(frozen=True)
class CausalFeaturePersistReport:
    """Outcome of persisting causal_signal_features rows to disk and DuckDB."""

    rows_persisted: int
    eligible_count: int
    ineligible_count: int
    batch_path: Path


def filter_feature_allowlist_v1(
    raw_features: Mapping[str, Any],
    *,
    raw_quality_flags: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], tuple[str, ...]]:
    """Enforce ``feature_allowlist_v1`` by stripping all non-allowlisted / forward-excursion fields."""
    clean_features: dict[str, Any] = {}
    stripped: list[str] = []

    for key, val in raw_features.items():
        if key in FORBIDDEN_FORWARD_EXCURSION_FIELDS or key not in FEATURE_ALLOWLIST_V1:
            stripped.append(str(key))
            continue
        if key == "causal_quality_flags":
            continue
        clean_features[key] = val

    clean_flags: dict[str, Any] = {}
    source_flags: Mapping[str, Any] | None = raw_quality_flags
    if source_flags is None and isinstance(raw_features.get("causal_quality_flags"), Mapping):
        source_flags = raw_features["causal_quality_flags"]
    if source_flags is not None:
        for flag_key, flag_val in source_flags.items():
            if (
                flag_key in FORBIDDEN_FORWARD_EXCURSION_FIELDS
                or flag_key not in ALLOWED_CAUSAL_QUALITY_FLAGS
            ):
                stripped.append(f"quality_flags.{flag_key}")
                continue
            clean_flags[flag_key] = flag_val

    clean_features["causal_quality_flags"] = clean_flags
    return clean_features, clean_flags, tuple(sorted(set(stripped)))


def is_bar_causally_available(bar: TimestampedBar, decision_time_utc: int) -> bool:
    """SPEC §6.3 dual-clock guard: bar_close_utc <= decision AND source_available_at_utc <= decision."""
    return (
        bar.bar.is_closed
        and bar.bar_close_utc <= decision_time_utc
        and bar.source_available_at_utc <= decision_time_utc
    )


def is_zone_eligible_for_ltf_bar(
    zone: BT7HZone,
    *,
    bar_open_utc: int,
    bar_close_utc: int,
) -> bool:
    """Exact nullable ``zone.invalidated_at_close_utc`` check matching ``bt7h.py:535-540``."""
    active_highs, active_lows = eligible_bt7h_zones_for_ltf_bar(
        [zone],
        bar_open_utc=bar_open_utc,
        bar_close_utc=bar_close_utc,
    )
    return bool(active_highs or active_lows)


def build_causal_bt7h_zones(
    bars_405m: Sequence[TimestampedBar],
    *,
    decision_time_utc: int,
    live_mode: bool,
    contract_id: str,
    root_symbol: str | None = None,
) -> list[BT7HZone]:
    """Compute canonical 405m BT_7H zones strictly from bars causally available at ``decision_time_utc``."""
    dedup: dict[int, TimestampedBar] = {}
    for tb in bars_405m:
        if is_bar_causally_available(tb, decision_time_utc):
            dedup[tb.bar.time] = tb
    ordered = [dedup[ts] for ts in sorted(dedup)]

    state: BT7HState | None = None
    closed_zones: list[BT7HZone] = []
    for tb in ordered:
        state, closed_now = step_bt7h_state(
            state,
            tb.bar,
            live_mode=live_mode,
            contract_id=contract_id,
            root_symbol=root_symbol,
        )
        closed_zones.extend(closed_now)
    if state is None:
        return []
    return closed_zones + list(state.active_highs) + list(state.active_lows)


def evaluate_support_window(
    support_bars: Sequence[TimestampedBar],
    *,
    window_start_utc: int,
    window_end_utc: int,
    decision_time_utc: int,
    support_timeframe: str = "1m",
    root_symbol: str | None = None,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
) -> SupportWindowCheck:
    """Enforce 100% required expected open-session support buckets (R2)."""
    tf = normalize_timeframe(support_timeframe)
    expected = enumerate_expected_open_buckets(
        window_start_utc,
        window_end_utc,
        tf,
        root_symbol=root_symbol,
        holiday_overrides=holiday_overrides,
    )
    expected_set = set(expected)
    valid_by_time: dict[int, TimestampedBar] = {}
    for tb in support_bars:
        if tb.bar.time in expected_set and is_bar_causally_available(tb, decision_time_utc):
            valid_by_time[tb.bar.time] = tb

    missing = tuple(ts for ts in expected if ts not in valid_by_time)
    required_count = len(expected)
    observed_count = len(valid_by_time)
    complete = required_count > 0 and observed_count == required_count
    latest_avail = (
        max(tb.source_available_at_utc for tb in valid_by_time.values())
        if valid_by_time
        else None
    )

    if required_count == 0:
        reason = f"Zero expected open-session {tf} support buckets in [{window_start_utc}, {window_end_utc})"
    elif complete:
        reason = f"100% support complete ({observed_count}/{required_count} {tf} buckets)"
    else:
        pct = 100.0 * observed_count / required_count
        reason = (
            f"INELIGIBLE_SUPPORT_GAP: {observed_count}/{required_count} ({pct:.2f}%) "
            f"{tf} support buckets valid ({len(missing)} missing or causally unavailable)"
        )

    return SupportWindowCheck(
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        support_timeframe=tf,
        required_buckets=required_count,
        observed_valid_buckets=observed_count,
        missing_buckets=missing,
        support_complete=complete,
        latest_support_available_at_utc=latest_avail,
        reason=reason,
    )


def _empty_tf_snapshot(norm_tf: str) -> _TfSnapshot:
    return _TfSnapshot(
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


class _CausalIndicatorIndex:
    """Pure causal Trend Magic (20,5,1.0) + ATR(5) + Volume index enforcing dual clocks."""

    def __init__(
        self,
        *,
        tf: str,
        bars: Sequence[TimestampedBar],
        decision_time_utc: int,
        tick_size: float,
        root_symbol: str | None,
    ) -> None:
        self._norm_tf = normalize_timeframe(tf)
        self._root_symbol = root_symbol
        dedup: dict[int, TimestampedBar] = {}
        for tb in bars:
            if is_bar_causally_available(tb, decision_time_utc):
                dedup[tb.bar.time] = tb
        ordered = [dedup[ts] for ts in sorted(dedup)]

        self._close_times: list[int] = []
        self._available_times: list[int] = []
        self._snapshots: list[_TfSnapshot] = []
        self._has_tm: list[bool] = []
        self._has_vol_sma20: list[bool] = []

        state: _TmState | None = None
        last_point: _TmPoint | None = None
        last_flip_idx: int | None = None
        tr_window: deque[float] = deque(maxlen=5)
        vol_window: deque[float] = deque(maxlen=20)
        vol_sum = 0.0
        prev_close: float | None = None

        for idx, tb in enumerate(ordered):
            bar = tb.bar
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

            state, point = _step_trend_magic_pure(
                state,
                bar,
                cci_period=20,
                atr_period=5,
                atr_multiplier=1.0,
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
                tm_dir: Literal["BULL", "BEAR"] | None = (
                    "BULL" if last_point.is_bull else "BEAR"
                )
                tm_dist_ticks: float | None = (close - tm_value) / tick_size
                cci_20: float | None = float(last_point.cci)
                tm_bars_since_flip: int | None = (
                    idx - last_flip_idx if last_flip_idx is not None else None
                )
                has_tm = True
            else:
                tm_value = None
                tm_dir = None
                tm_dist_ticks = None
                cci_20 = None
                tm_bars_since_flip = None
                has_tm = False

            volume = float(bar.volume)
            if len(vol_window) == 20:
                vol_sum -= vol_window[0]
            vol_window.append(volume)
            vol_sum += volume
            if len(vol_window) == 20:
                vol_sma20: float | None = vol_sum / 20.0
                vol_ratio: float | None = (volume / vol_sma20) if vol_sma20 > 0.0 else None
                has_vol = True
            else:
                vol_sma20 = None
                vol_ratio = None
                has_vol = False

            bar_dir: Literal["BULL", "BEAR"] = "BULL" if close >= float(bar.open) else "BEAR"
            self._close_times.append(tb.bar_close_utc)
            self._available_times.append(tb.source_available_at_utc)
            self._snapshots.append(
                _TfSnapshot(
                    timeframe=self._norm_tf,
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
                    source_bar_close_utc=tb.bar_close_utc,
                )
            )
            self._has_tm.append(has_tm)
            self._has_vol_sma20.append(has_vol)

    def snapshot_at(
        self, trigger_close_utc: int
    ) -> tuple[_TfSnapshot, int | None, dict[str, Any]]:
        idx = bisect_right(self._close_times, trigger_close_utc) - 1
        flags: dict[str, Any] = {}
        if idx < 0:
            flags[f"missing_{self._norm_tf}_bars"] = True
            return _empty_tf_snapshot(self._norm_tf), None, flags

        source_close_utc = self._close_times[idx]
        avail_utc = self._available_times[idx]
        if self._norm_tf in {"15m", "45m", "135m"} and source_close_utc < trigger_close_utc:
            flags[f"stale_{self._norm_tf}_bar"] = True
            return _empty_tf_snapshot(self._norm_tf), None, flags

        if self._norm_tf == "405m":
            expected_405_close = latest_closed_bucket_end_utc(
                trigger_close_utc, "405m", root_symbol=self._root_symbol
            )
            if source_close_utc < expected_405_close and has_open_session_in_range(
                source_close_utc, expected_405_close, root_symbol=self._root_symbol
            ):
                flags["stale_405m_bar"] = True
                return _empty_tf_snapshot(self._norm_tf), None, flags

        if not self._has_tm[idx]:
            flags[f"warmup_{self._norm_tf}_tm"] = True
        if not self._has_vol_sma20[idx]:
            flags[f"warmup_{self._norm_tf}_vol_sma20"] = True
        return self._snapshots[idx], avail_utc, flags


def join_causal_mgc_snapshot(
    *,
    root_symbol: str,
    mgc_135m_bars: Sequence[TimestampedBar],
    mgc_45m_bars: Sequence[TimestampedBar] = (),
    trigger_close_utc: int,
    decision_time_utc: int,
    max_mgc_staleness_sec: int = 0,
) -> MgcJoinResult:
    """Fail-closed backward MGC join requiring causal availability and freshness."""
    norm_root = root_symbol.strip().upper()
    if norm_root == "MGC":
        return MgcJoinResult(
            status="NOT_REQUIRED",
            mgc_tm_135m_dir=None,
            mgc_bar_45m_dir=None,
            mgc_source_bar_close_utc=None,
            mgc_source_available_at_utc=None,
            reason="MGC is informational-only; self-join not required",
        )

    mgc_spec = get_instrument_spec("MGC")
    idx_135 = _CausalIndicatorIndex(
        tf="135m",
        bars=mgc_135m_bars,
        decision_time_utc=decision_time_utc,
        tick_size=mgc_spec.tick_size,
        root_symbol="MGC",
    )
    snap_135, avail_135, flags_135 = idx_135.snapshot_at(trigger_close_utc)

    # Also inspect raw latest causal bar close to distinguish stale vs missing accurately
    causal_135 = [tb for tb in mgc_135m_bars if is_bar_causally_available(tb, decision_time_utc)]
    if not causal_135:
        return MgcJoinResult(
            status="INELIGIBLE_STALE_MGC",
            mgc_tm_135m_dir=None,
            mgc_bar_45m_dir=None,
            mgc_source_bar_close_utc=None,
            mgc_source_available_at_utc=None,
            reason="INELIGIBLE_STALE_MGC: no causally available MGC 135m bar at decision_time_utc",
        )

    latest_mgc = max(
        (tb for tb in causal_135 if tb.bar_close_utc <= trigger_close_utc),
        key=lambda tb: tb.bar_close_utc,
        default=None,
    )
    if latest_mgc is None:
        return MgcJoinResult(
            status="INELIGIBLE_STALE_MGC",
            mgc_tm_135m_dir=None,
            mgc_bar_45m_dir=None,
            mgc_source_bar_close_utc=None,
            mgc_source_available_at_utc=None,
            reason="INELIGIBLE_STALE_MGC: no MGC 135m bar closed at or before trigger_close_utc",
        )

    staleness_sec = trigger_close_utc - latest_mgc.bar_close_utc
    if staleness_sec > max_mgc_staleness_sec or has_open_session_in_range(
        latest_mgc.bar_close_utc, trigger_close_utc, root_symbol="MGC"
    ):
        return MgcJoinResult(
            status="INELIGIBLE_STALE_MGC",
            mgc_tm_135m_dir=None,
            mgc_bar_45m_dir=None,
            mgc_source_bar_close_utc=latest_mgc.bar_close_utc,
            mgc_source_available_at_utc=latest_mgc.source_available_at_utc,
            reason=(
                f"INELIGIBLE_STALE_MGC: latest causal MGC 135m close {latest_mgc.bar_close_utc} "
                f"lags trigger_close_utc {trigger_close_utc} by {staleness_sec}s"
            ),
        )

    if snap_135.tm_dir is None or flags_135.get("stale_135m_bar"):
        return MgcJoinResult(
            status="INELIGIBLE_STALE_MGC",
            mgc_tm_135m_dir=None,
            mgc_bar_45m_dir=None,
            mgc_source_bar_close_utc=latest_mgc.bar_close_utc,
            mgc_source_available_at_utc=latest_mgc.source_available_at_utc,
            reason="INELIGIBLE_STALE_MGC: MGC 135m Trend Magic (20,5,1) not warmed up or stale",
        )

    mgc_bar_45m_dir: Literal["BULL", "BEAR"] | None = None
    eff_avail = avail_135 if avail_135 is not None else latest_mgc.source_available_at_utc
    if mgc_45m_bars:
        idx_45 = _CausalIndicatorIndex(
            tf="45m",
            bars=mgc_45m_bars,
            decision_time_utc=decision_time_utc,
            tick_size=mgc_spec.tick_size,
            root_symbol="MGC",
        )
        snap_45, avail_45, flags_45 = idx_45.snapshot_at(trigger_close_utc)
        if not flags_45.get("stale_45m_bar") and snap_45.bar_dir is not None:
            mgc_bar_45m_dir = snap_45.bar_dir
            if avail_45 is not None:
                eff_avail = max(eff_avail, avail_45)

    return MgcJoinResult(
        status="ALIGNED",
        mgc_tm_135m_dir=snap_135.tm_dir,
        mgc_bar_45m_dir=mgc_bar_45m_dir,
        mgc_source_bar_close_utc=latest_mgc.bar_close_utc,
        mgc_source_available_at_utc=eff_avail,
        reason="MGC 135m causal snapshot aligned",
    )


def _compute_feature_row_sha256(
    *,
    event_id: str,
    eligibility_status: str,
    order_eligible_utc: int | None,
    required_support_buckets: int,
    observed_valid_support_buckets: int,
    mgc_join_status: str,
    features_json: str,
) -> str:
    payload = json.dumps(
        {
            "event_id": event_id,
            "eligibility_status": eligibility_status,
            "order_eligible_utc": order_eligible_utc,
            "required_support_buckets": required_support_buckets,
            "observed_valid_support_buckets": observed_valid_support_buckets,
            "mgc_join_status": mgc_join_status,
            "features_json": features_json,
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def build_causal_signal_feature_row(
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    source_kind: str,
    root_symbol: str,
    zone: BT7HZone,
    prev_135m: TimestampedBar,
    curr_135m: TimestampedBar,
    decision_time_utc: int,
    support_1m_bars: Sequence[TimestampedBar],
    bars_135m: Sequence[TimestampedBar],
    bars_45m: Sequence[TimestampedBar] = (),
    bars_15m: Sequence[TimestampedBar] = (),
    bars_405m: Sequence[TimestampedBar] = (),
    mgc_135m_bars: Sequence[TimestampedBar] = (),
    mgc_45m_bars: Sequence[TimestampedBar] = (),
    processing_delay_sec: int = 0,
    support_timeframe: str = "1m",
    max_mgc_staleness_sec: int = 0,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
    extra_untrusted_payload: Mapping[str, Any] | None = None,
    extra_untrusted_quality_flags: Mapping[str, Any] | None = None,
    now_utc: int | None = None,
) -> CausalSignalFeatureRecord | None:
    """Materialize one strictly causal WP3A feature row for a (zone, 135m bar) trigger candidate."""
    norm_root = validate_root_symbol(contract_id, root_symbol)
    spec = get_instrument_spec(norm_root)
    tick_size = float(spec.tick_size)
    created_ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)

    _, trigger_close_utc = bucket_bounds(
        curr_135m.bar.time,
        "135m",
        root_symbol=norm_root,
        holiday_overrides=holiday_overrides,
    )

    # 1. Dual causal clock guard on the trigger bar itself
    if not is_bar_causally_available(curr_135m, decision_time_utc) or not is_bar_causally_available(
        prev_135m, decision_time_utc
    ):
        return None

    # 2. Exact nullable zone.invalidated_at_close_utc bound (bt7h.py:535-540)
    if not is_zone_eligible_for_ltf_bar(
        zone,
        bar_open_utc=curr_135m.bar.time,
        bar_close_utc=trigger_close_utc,
    ):
        return None

    # 3. Classify Case 1-4 reverse trigger (Cases 5/6 excluded by Champion/Challenger §6.0)
    case_type = _classify_bt7h_135m_case_pure(zone, prev_135m.bar, curr_135m.bar)
    if case_type is None:
        return None
    trade_direction: Literal["LONG", "SHORT"] = "LONG" if zone.kind == "LOW" else "SHORT"

    # 4. Enforce 100% required expected open-session support buckets (R2)
    support_check = evaluate_support_window(
        support_1m_bars,
        window_start_utc=curr_135m.bar.time,
        window_end_utc=trigger_close_utc,
        decision_time_utc=decision_time_utc,
        support_timeframe=support_timeframe,
        root_symbol=norm_root,
        holiday_overrides=holiday_overrides,
    )

    # 5. Compute strictly causal MTF indicators
    idx_135 = _CausalIndicatorIndex(
        tf="135m",
        bars=bars_135m,
        decision_time_utc=decision_time_utc,
        tick_size=tick_size,
        root_symbol=norm_root,
    )
    snap_135, avail_135, flags_135 = idx_135.snapshot_at(trigger_close_utc)

    idx_45 = _CausalIndicatorIndex(
        tf="45m",
        bars=bars_45m,
        decision_time_utc=decision_time_utc,
        tick_size=tick_size,
        root_symbol=norm_root,
    )
    snap_45, avail_45, flags_45 = idx_45.snapshot_at(trigger_close_utc)

    idx_15 = _CausalIndicatorIndex(
        tf="15m",
        bars=bars_15m,
        decision_time_utc=decision_time_utc,
        tick_size=tick_size,
        root_symbol=norm_root,
    )
    snap_15, avail_15, flags_15 = idx_15.snapshot_at(trigger_close_utc)

    idx_405 = _CausalIndicatorIndex(
        tf="405m",
        bars=bars_405m,
        decision_time_utc=decision_time_utc,
        tick_size=tick_size,
        root_symbol=norm_root,
    )
    snap_405, avail_405, flags_405 = idx_405.snapshot_at(trigger_close_utc)

    merged_flags: dict[str, Any] = {}
    for fdict in (flags_15, flags_45, flags_135, flags_405):
        merged_flags.update(fdict)
    if extra_untrusted_quality_flags is not None:
        merged_flags.update(extra_untrusted_quality_flags)

    # 6. Fail-closed backward MGC join
    mgc_join = join_causal_mgc_snapshot(
        root_symbol=norm_root,
        mgc_135m_bars=mgc_135m_bars,
        mgc_45m_bars=mgc_45m_bars,
        trigger_close_utc=trigger_close_utc,
        decision_time_utc=decision_time_utc,
        max_mgc_staleness_sec=max_mgc_staleness_sec,
    )

    # 7. Candle geometry & alignment features
    curr_open = float(curr_135m.bar.open)
    curr_high = float(curr_135m.bar.high)
    curr_low = float(curr_135m.bar.low)
    curr_close = float(curr_135m.bar.close)
    curr_vol = float(curr_135m.bar.volume)
    candle_range = curr_high - curr_low
    body_ratio = (abs(curr_close - curr_open) / candle_range) if candle_range > 0.0 else 0.0
    if zone.kind == "LOW":
        sweep_depth_ticks = max(0.0, (float(zone.mid) - curr_low) / tick_size)
        rejection_wick = max(0.0, min(curr_open, curr_close) - curr_low)
    else:
        sweep_depth_ticks = max(0.0, (curr_high - float(zone.mid)) / tick_size)
        rejection_wick = max(0.0, curr_high - max(curr_open, curr_close))
    wick_ratio = (rejection_wick / candle_range) if candle_range > 0.0 else 0.0
    zone_width_ticks = (float(zone.top) - float(zone.bot)) / tick_size
    ny_session_bucket = _classify_ny_session_bucket_pure(trigger_close_utc)

    expected_dir = "BULL" if trade_direction == "LONG" else "BEAR"
    mgc_tm_aligned: bool | None = None
    if mgc_join.status == "ALIGNED" and snap_135.tm_dir is not None:
        mgc_tm_aligned = (snap_135.tm_dir == expected_dir) and (
            mgc_join.mgc_tm_135m_dir == expected_dir
        )

    bar45_aligned: bool | None = None
    if snap_45.bar_dir is not None and mgc_join.mgc_bar_45m_dir is not None:
        bar45_aligned = (snap_45.bar_dir == expected_dir) and (
            mgc_join.mgc_bar_45m_dir == expected_dir
        )

    # 8. Eligibility determination (fail-closed order: support gap -> stale MGC -> warmup -> eligible)
    required_avail_times: list[int] = [curr_135m.source_available_at_utc]
    if support_check.latest_support_available_at_utc is not None:
        required_avail_times.append(support_check.latest_support_available_at_utc)
    for a_ts in (avail_135, avail_45, avail_15, avail_405, mgc_join.mgc_source_available_at_utc):
        if a_ts is not None:
            required_avail_times.append(a_ts)
    max_avail_utc = max(required_avail_times)

    if not support_check.support_complete:
        eligibility_status = ELIGIBILITY_SUPPORT_GAP
        eligibility_reason = support_check.reason
        order_eligible_utc: int | None = None
    elif norm_root != "MGC" and mgc_join.status != "ALIGNED":
        eligibility_status = ELIGIBILITY_STALE_MGC
        eligibility_reason = mgc_join.reason
        order_eligible_utc = None
    elif snap_135.tm_dir is None or snap_135.atr_5 is None:
        eligibility_status = ELIGIBILITY_WARMUP
        eligibility_reason = "INELIGIBLE_WARMUP: 135m Trend Magic (20,5,1) or ATR(5) not warmed up"
        order_eligible_utc = None
    else:
        eligibility_status = ELIGIBILITY_ELIGIBLE
        eligibility_reason = "ELIGIBLE: 100% support complete, causal clocks & MGC aligned"
        order_eligible_utc = max_avail_utc + int(processing_delay_sec)

    # 9. Apply strict feature_allowlist_v1 filter (isolating bt7h_dataset_service:963-1007 excursions)
    raw_feature_dict: dict[str, Any] = {}
    if extra_untrusted_payload is not None:
        raw_feature_dict.update(extra_untrusted_payload)
    raw_feature_dict.update(
        {
            "bar_open": curr_open,
            "bar_high": curr_high,
            "bar_low": curr_low,
            "bar_close": curr_close,
            "bar_volume": curr_vol,
            "zone_kind": zone.kind,
            "zone_bot": float(zone.bot),
            "zone_mid": float(zone.mid),
            "zone_top": float(zone.top),
            "zone_width_ticks": zone_width_ticks,
            "zone_activated_at_close_utc": int(zone.activated_at_close_utc),
            "zone_invalidated_at_close_utc": (
                int(zone.invalidated_at_close_utc)
                if zone.invalidated_at_close_utc is not None
                else None
            ),
            "case_type": case_type,
            "trade_direction": trade_direction,
            "ny_session_bucket": ny_session_bucket,
            "session_bucket_version": BT7H_SESSION_BUCKET_VERSION,
            "sweep_depth_ticks": sweep_depth_ticks,
            "wick_ratio": wick_ratio,
            "body_ratio": body_ratio,
            "tm_135m_value": snap_135.tm_value,
            "tm_135m_dir": snap_135.tm_dir,
            "tm_135m_dist_ticks": snap_135.tm_dist_ticks,
            "tm_135m_bars_since_flip": snap_135.tm_bars_since_flip,
            "cci_135m": snap_135.cci_20,
            "atr_135m": snap_135.atr_5,
            "vol_ratio_135m": snap_135.vol_ratio,
            "bar_135m_dir": snap_135.bar_dir,
            "tm_45m_dir": snap_45.tm_dir,
            "atr_45m": snap_45.atr_5,
            "bar_45m_dir": snap_45.bar_dir,
            "source_45m_bar_close_utc": snap_45.source_bar_close_utc,
            "tm_15m_dir": snap_15.tm_dir,
            "atr_15m": snap_15.atr_5,
            "bar_15m_dir": snap_15.bar_dir,
            "source_15m_bar_close_utc": snap_15.source_bar_close_utc,
            "tm_405m_dir": snap_405.tm_dir,
            "atr_405m": snap_405.atr_5,
            "bar_405m_dir": snap_405.bar_dir,
            "source_405m_bar_close_utc": snap_405.source_bar_close_utc,
            "mgc_tm_135m_dir": mgc_join.mgc_tm_135m_dir,
            "mgc_bar_45m_dir": mgc_join.mgc_bar_45m_dir,
            "mgc_tm_aligned": mgc_tm_aligned,
            "bar45_aligned": bar45_aligned,
        }
    )

    clean_features, _, _ = filter_feature_allowlist_v1(
        raw_feature_dict,
        raw_quality_flags=merged_flags,
    )
    features_json = json.dumps(
        clean_features,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )

    event_id = _compute_bt7h_event_id_pure(
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        calculation_version=zone.calculation_version,
        zone_id=zone.zone_id,
        bar_135m_time_utc=curr_135m.bar.time,
    )
    row_sha256 = _compute_feature_row_sha256(
        event_id=event_id,
        eligibility_status=eligibility_status,
        order_eligible_utc=order_eligible_utc,
        required_support_buckets=support_check.required_buckets,
        observed_valid_support_buckets=support_check.observed_valid_buckets,
        mgc_join_status=mgc_join.status,
        features_json=features_json,
    )

    return CausalSignalFeatureRecord(
        event_id=event_id,
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe="135m",
        source_kind=source_kind,
        feature_version=FEATURE_VERSION_V1,
        root_symbol=norm_root,
        bar_135m_time_utc=int(curr_135m.bar.time),
        bar_135m_close_utc=int(trigger_close_utc),
        decision_time_utc=int(decision_time_utc),
        source_available_at_utc=int(curr_135m.source_available_at_utc),
        mgc_source_available_at_utc=mgc_join.mgc_source_available_at_utc,
        processing_delay_sec=int(processing_delay_sec),
        order_eligible_utc=order_eligible_utc,
        eligibility_status=eligibility_status,
        eligibility_reason=eligibility_reason,
        required_support_buckets=support_check.required_buckets,
        observed_valid_support_buckets=support_check.observed_valid_buckets,
        support_complete=support_check.support_complete,
        mgc_join_status=mgc_join.status,
        mgc_source_bar_close_utc=mgc_join.mgc_source_bar_close_utc,
        zone_id=zone.zone_id,
        zone_kind=zone.kind,
        zone_activated_at_close_utc=int(zone.activated_at_close_utc),
        zone_invalidated_at_close_utc=(
            int(zone.invalidated_at_close_utc)
            if zone.invalidated_at_close_utc is not None
            else None
        ),
        zone_bot=float(zone.bot),
        zone_mid=float(zone.mid),
        zone_top=float(zone.top),
        zone_width_ticks=zone_width_ticks,
        case_type=case_type,
        trade_direction=trade_direction,
        ny_session_bucket=ny_session_bucket,
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        bar_open=curr_open,
        bar_high=curr_high,
        bar_low=curr_low,
        bar_close=curr_close,
        bar_volume=curr_vol,
        sweep_depth_ticks=sweep_depth_ticks,
        wick_ratio=wick_ratio,
        body_ratio=body_ratio,
        tm_135m_value=snap_135.tm_value,
        tm_135m_dir=snap_135.tm_dir,
        tm_135m_dist_ticks=snap_135.tm_dist_ticks,
        tm_135m_bars_since_flip=snap_135.tm_bars_since_flip,
        cci_135m=snap_135.cci_20,
        atr_135m=snap_135.atr_5,
        vol_ratio_135m=snap_135.vol_ratio,
        bar_135m_dir=snap_135.bar_dir,
        tm_45m_dir=snap_45.tm_dir,
        atr_45m=snap_45.atr_5,
        bar_45m_dir=snap_45.bar_dir,
        source_45m_bar_close_utc=snap_45.source_bar_close_utc,
        tm_15m_dir=snap_15.tm_dir,
        atr_15m=snap_15.atr_5,
        bar_15m_dir=snap_15.bar_dir,
        source_15m_bar_close_utc=snap_15.source_bar_close_utc,
        tm_405m_dir=snap_405.tm_dir,
        atr_405m=snap_405.atr_5,
        bar_405m_dir=snap_405.bar_dir,
        source_405m_bar_close_utc=snap_405.source_bar_close_utc,
        mgc_tm_135m_dir=mgc_join.mgc_tm_135m_dir,
        mgc_bar_45m_dir=mgc_join.mgc_bar_45m_dir,
        mgc_tm_aligned=mgc_tm_aligned,
        bar45_aligned=bar45_aligned,
        features_json=features_json,
        feature_row_sha256=row_sha256,
        created_at_utc=created_ts,
    )


def persist_causal_signal_features(
    config: ArchiveConfig,
    records: Sequence[CausalSignalFeatureRecord],
    *,
    batch_id: str,
) -> CausalFeaturePersistReport:
    """Persist causal_signal_features atomically to warehouse JSON and project into DuckDB."""
    if not batch_id.strip():
        raise ValueError("batch_id must be non-empty")
    safe_batch = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in batch_id.strip())
    rows_payload = [r.to_catalog_dict() for r in records]

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.features_dir.mkdir(parents=True, exist_ok=True)
        batch_path = config.features_dir / f"features_{safe_batch}.json"
        _atomic_write_json(
            batch_path,
            {
                "schema_version": "bt7h.causal_signal_features.v1",
                "feature_version": FEATURE_VERSION_V1,
                "batch_id": safe_batch,
                "row_count": len(rows_payload),
                "rows": rows_payload,
            },
        )

        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            for row in rows_payload:
                project_causal_feature_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    eligible = sum(1 for r in records if r.eligibility_status == ELIGIBILITY_ELIGIBLE)
    return CausalFeaturePersistReport(
        rows_persisted=len(records),
        eligible_count=eligible,
        ineligible_count=len(records) - eligible,
        batch_path=batch_path,
    )
