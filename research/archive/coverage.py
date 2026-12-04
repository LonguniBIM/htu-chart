"""Fixed Globex coverage denominator, hole taxonomy, and 1m/5m/15m parity checks (R2, F05)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

from research.archive.config import ensure_backend_engine_on_path

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    HolidaySpec,
    assign_bucket_open_utc,
    bucket_bounds,
    get_session_schedule,
    normalize_timeframe,
    session_trading_date,
    timeframe_seconds,
)

VALID_HOLE_CLASSIFICATIONS = frozenset(
    {
        "OPEN_UNHEALED",
        "CONFIRMED_EXCHANGE_CLOSURE",
        "CONFIRMED_PROVIDER_UNAVAILABLE",
        "HEALED_BY_BACKFILL",
    }
)


@dataclass(frozen=True)
class CoverageHole:
    """Classified contiguous missing/healed interval inside the declared coverage window."""

    hole_start_utc: int
    hole_end_utc: int
    expected_bars: int
    classification: str
    evidence_detail: str


@dataclass(frozen=True)
class CoverageAuditResult:
    """Fixed-denominator Globex coverage audit for a single dataset."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    source_kind: str
    requested_start_utc: int
    capture_horizon_utc: int
    expected_open_buckets: int
    valid_observed_expected_buckets: int
    coverage_pct: float | None
    coverage_status: str
    integrity_failure_count: int
    holes: tuple[CoverageHole, ...]


@dataclass(frozen=True)
class ParityMismatch:
    """Discrepancy between aggregated 1m bars and native coarser timeframe bars."""

    timeframe: str
    bucket_open_utc: int
    field_name: str
    aggregated_value: float
    native_value: float


@dataclass(frozen=True)
class ParityPairSummary:
    """Comparison counts for 1m vs one coarser timeframe (e.g. 5m or 15m)."""

    target_timeframe: str
    complete_1m_buckets: int
    matched_buckets: int
    mismatch_count: int


@dataclass(frozen=True)
class ParityReport:
    """Cross-timeframe 1m/5m/15m OHLCV parity audit result."""

    status: str
    pairs: tuple[ParityPairSummary, ...]
    mismatches: tuple[ParityMismatch, ...]


def enumerate_expected_open_buckets(
    requested_start_utc: int,
    capture_horizon_utc: int,
    timeframe: str,
    *,
    root_symbol: str | None = None,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
) -> list[int]:
    """Enumerate expected closed CME Globex bar-open timestamps inside [start, horizon)."""
    if requested_start_utc >= capture_horizon_utc:
        return []
    tf = normalize_timeframe(timeframe)
    step = timeframe_seconds(tf)
    first_td = session_trading_date(requested_start_utc) - timedelta(days=1)
    last_td = session_trading_date(capture_horizon_utc) + timedelta(days=1)

    expected: list[int] = []
    seen: set[int] = set()
    cursor_td = first_td
    while cursor_td <= last_td:
        schedule = get_session_schedule(
            cursor_td,
            root_symbol=root_symbol,
            holiday_overrides=holiday_overrides,
        )
        if schedule.close_utc is not None:
            b_open = schedule.open_utc
            while b_open < schedule.close_utc:
                _, b_end = bucket_bounds(
                    b_open,
                    tf,
                    root_symbol=root_symbol,
                    holiday_overrides=holiday_overrides,
                )
                if b_open >= requested_start_utc and b_end <= capture_horizon_utc:
                    if b_open not in seen:
                        seen.add(b_open)
                        expected.append(b_open)
                if tf == "1d":
                    break
                b_open += step
        cursor_td += timedelta(days=1)

    expected.sort()
    return expected


def _match_interval_evidence(
    bucket_open: int,
    bucket_end: int,
    evidence_ranges: Sequence[tuple[int, int, str]],
) -> str | None:
    for ev_start, ev_end, detail in evidence_ranges:
        if ev_start <= bucket_open and bucket_end <= ev_end:
            return detail
    return None


def _coalesce_classified_buckets(
    buckets: Sequence[tuple[int, int, str, str]],
    contiguous_index_map: Mapping[int, int],
) -> list[CoverageHole]:
    if not buckets:
        return []
    holes: list[CoverageHole] = []
    cur_start, cur_end, cur_cls, cur_detail = buckets[0]
    cur_idx = contiguous_index_map[cur_start]
    cur_count = 1

    for b_open, b_end, b_cls, b_detail in buckets[1:]:
        b_idx = contiguous_index_map[b_open]
        if b_idx == cur_idx + 1 and b_cls == cur_cls and b_detail == cur_detail:
            cur_end = b_end
            cur_idx = b_idx
            cur_count += 1
        else:
            holes.append(
                CoverageHole(
                    hole_start_utc=cur_start,
                    hole_end_utc=cur_end,
                    expected_bars=cur_count,
                    classification=cur_cls,
                    evidence_detail=cur_detail,
                )
            )
            cur_start, cur_end, cur_cls, cur_detail = b_open, b_end, b_cls, b_detail
            cur_idx = b_idx
            cur_count = 1

    holes.append(
        CoverageHole(
            hole_start_utc=cur_start,
            hole_end_utc=cur_end,
            expected_bars=cur_count,
            classification=cur_cls,
            evidence_detail=cur_detail,
        )
    )
    return holes


def audit_coverage(
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    timeframe: str,
    source_kind: str,
    bars: Sequence[OHLCVBar],
    requested_start_utc: int,
    capture_horizon_utc: int,
    root_symbol: str | None = None,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
    confirmed_closures: Sequence[tuple[int, int, str]] = (),
    confirmed_provider_unavailable: Sequence[tuple[int, int, str]] = (),
    healed_bar_times: set[int] | None = None,
    integrity_failure_count: int = 0,
    completeness_threshold_pct: float = 99.0,
) -> CoverageAuditResult:
    """Compute fixed-denominator Globex coverage and classify every missing/healed interval.

    Never marks missing intervals complete from short-page or ``provider_gap=False`` flags.
    """
    tf = normalize_timeframe(timeframe)
    expected = enumerate_expected_open_buckets(
        requested_start_utc,
        capture_horizon_utc,
        tf,
        root_symbol=root_symbol,
        holiday_overrides=holiday_overrides,
    )
    expected_count = len(expected)
    observed_times = {bar.time for bar in bars if bar.is_closed}

    if expected_count == 0:
        return CoverageAuditResult(
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            timeframe=tf,
            source_kind=source_kind,
            requested_start_utc=requested_start_utc,
            capture_horizon_utc=capture_horizon_utc,
            expected_open_buckets=0,
            valid_observed_expected_buckets=0,
            coverage_pct=None,
            coverage_status="NOT_APPLICABLE",
            integrity_failure_count=integrity_failure_count,
            holes=(),
        )

    expected_set = set(expected)
    valid_observed = len(expected_set & observed_times)
    coverage_pct = 100.0 * valid_observed / expected_count
    status = "COMPLETE" if coverage_pct >= completeness_threshold_pct else "INCOMPLETE"

    index_map = {ts: idx for idx, ts in enumerate(expected)}
    missing_entries: list[tuple[int, int, str, str]] = []
    healed_entries: list[tuple[int, int, str, str]] = []
    healed_set = healed_bar_times or set()

    for b_open in expected:
        _, b_end = bucket_bounds(
            b_open,
            tf,
            root_symbol=root_symbol,
            holiday_overrides=holiday_overrides,
        )
        if b_open not in observed_times:
            closure_detail = _match_interval_evidence(b_open, b_end, confirmed_closures)
            if closure_detail is not None:
                missing_entries.append(
                    (b_open, b_end, "CONFIRMED_EXCHANGE_CLOSURE", closure_detail)
                )
                continue
            unavail_detail = _match_interval_evidence(
                b_open, b_end, confirmed_provider_unavailable
            )
            if unavail_detail is not None:
                missing_entries.append(
                    (b_open, b_end, "CONFIRMED_PROVIDER_UNAVAILABLE", unavail_detail)
                )
                continue
            missing_entries.append(
                (
                    b_open,
                    b_end,
                    "OPEN_UNHEALED",
                    "Missing closed expected Globex bar without confirmed closure or provider-gap evidence",
                )
            )
        elif b_open in healed_set:
            healed_entries.append(
                (
                    b_open,
                    b_end,
                    "HEALED_BY_BACKFILL",
                    "Filled from verified backfill/staging recovery source",
                )
            )

    holes = _coalesce_classified_buckets(missing_entries, index_map)
    holes.extend(_coalesce_classified_buckets(healed_entries, index_map))
    holes.sort(key=lambda h: (h.hole_start_utc, h.hole_end_utc, h.classification))

    return CoverageAuditResult(
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe=tf,
        source_kind=source_kind,
        requested_start_utc=requested_start_utc,
        capture_horizon_utc=capture_horizon_utc,
        expected_open_buckets=expected_count,
        valid_observed_expected_buckets=valid_observed,
        coverage_pct=coverage_pct,
        coverage_status=status,
        integrity_failure_count=integrity_failure_count,
        holes=tuple(holes),
    )


def check_timeframe_parity(
    bars_by_tf: Mapping[str, Sequence[OHLCVBar]],
    *,
    root_symbol: str | None = None,
    holiday_overrides: Mapping[date, HolidaySpec] | None = None,
    rel_tol: float = 1e-6,
    abs_tol: float = 1e-6,
) -> ParityReport:
    """Verify OHLCV parity between aggregated ``1m`` bars and native ``5m`` / ``15m`` bars."""
    bars_1m = [b for b in bars_by_tf.get("1m", ()) if b.is_closed]
    if not bars_1m:
        return ParityReport(status="NOT_APPLICABLE", pairs=(), mismatches=())

    bars_1m_sorted = sorted({b.time: b for b in bars_1m}.values(), key=lambda b: b.time)
    times_1m = [b.time for b in bars_1m_sorted]

    pair_summaries: list[ParityPairSummary] = []
    mismatches: list[ParityMismatch] = []

    for target_tf in ("5m", "15m"):
        native_list = [b for b in bars_by_tf.get(target_tf, ()) if b.is_closed]
        if not native_list:
            continue
        native_map = {b.time: b for b in native_list}
        bucket_opens = assign_bucket_open_utc(times_1m, target_tf)

        grouped: dict[int, list[OHLCVBar]] = {}
        for bar, b_open in zip(bars_1m_sorted, bucket_opens, strict=True):
            grouped.setdefault(b_open, []).append(bar)

        complete_buckets = 0
        matched_buckets = 0
        tf_mismatch_count = 0

        for b_open, sub_bars in sorted(grouped.items()):
            b_start, b_end = bucket_bounds(
                b_open,
                target_tf,
                root_symbol=root_symbol,
                holiday_overrides=holiday_overrides,
            )
            expected_1m_count = (b_end - b_start) // 60
            if expected_1m_count <= 0 or len(sub_bars) != expected_1m_count:
                continue
            native_bar = native_map.get(b_open)
            if native_bar is None:
                continue

            complete_buckets += 1
            agg_open = sub_bars[0].open
            agg_high = max(b.high for b in sub_bars)
            agg_low = min(b.low for b in sub_bars)
            agg_close = sub_bars[-1].close
            agg_vol = sum(b.volume for b in sub_bars)

            checks = (
                ("open", agg_open, native_bar.open),
                ("high", agg_high, native_bar.high),
                ("low", agg_low, native_bar.low),
                ("close", agg_close, native_bar.close),
                ("volume", agg_vol, native_bar.volume),
            )
            bucket_ok = True
            for field_name, agg_v, nat_v in checks:
                diff = abs(agg_v - nat_v)
                limit = max(abs_tol, rel_tol * max(abs(agg_v), abs(nat_v)))
                if diff > limit:
                    bucket_ok = False
                    tf_mismatch_count += 1
                    mismatches.append(
                        ParityMismatch(
                            timeframe=target_tf,
                            bucket_open_utc=b_open,
                            field_name=field_name,
                            aggregated_value=agg_v,
                            native_value=nat_v,
                        )
                    )
            if bucket_ok:
                matched_buckets += 1

        pair_summaries.append(
            ParityPairSummary(
                target_timeframe=target_tf,
                complete_1m_buckets=complete_buckets,
                matched_buckets=matched_buckets,
                mismatch_count=tf_mismatch_count,
            )
        )

    if not pair_summaries or all(p.complete_1m_buckets == 0 for p in pair_summaries):
        status = "NOT_APPLICABLE"
    elif mismatches:
        status = "MISMATCH"
    else:
        status = "PASS"

    return ParityReport(
        status=status,
        pairs=tuple(pair_summaries),
        mismatches=tuple(mismatches),
    )
