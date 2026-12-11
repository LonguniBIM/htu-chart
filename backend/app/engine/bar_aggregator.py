"""Pure real-time CME Globex OHLCV tick aggregator and reconciler (F03, R04, R05, ARCH-001)."""

from __future__ import annotations

import math
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from app.engine.instruments import infer_root_symbol
from app.engine.ohlcv import (
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    DEFAULT_MIN_BAR_TIMESTAMP,
    OHLCVBar,
    validate_ohlcv_bar,
)
from app.engine.session_calendar import (
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    is_bar_closed,
    is_market_open,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
)

DEFAULT_AGGREGATION_TIMEFRAMES: tuple[str, ...] = (
    "1m",
    "5m",
    "15m",
    "45m",
    "1h",
    "135m",
    "4h",
    "405m",
    "1d",
)
DEFAULT_MAX_PENDING_FUTURE_BUCKETS = 6
StreamKey = tuple[str, bool, str]


@dataclass
class _PendingBarState:
    """Staged provisional bar state awaiting grace deadline or chronological promotion."""

    bar: OHLCVBar
    first_ts: float
    last_ts: float
    incomplete: bool = False


@dataclass(frozen=True)
class NormalizedTick:
    """Normalized market tick/quote event consumed by BarAggregator."""

    contract_id: str
    live_mode: bool
    timestamp_utc_sec: int | float
    price: float
    volume: float = 0.0


@dataclass(frozen=True)
class AggregatedBarEvent:
    """Bar update emitted by BarAggregator (provisional open or finalized closed)."""

    contract_id: str
    live_mode: bool
    timeframe: str
    bar: OHLCVBar
    is_recovered_historical: bool = False
    root_symbol: str | None = None


@dataclass(frozen=True)
class TickProcessResult:
    """Outcome of ingesting a single NormalizedTick across configured timeframes."""

    accepted: bool
    reason: str | None
    events: tuple[AggregatedBarEvent, ...]
    stale_local_buckets: tuple[tuple[str, int], ...] = ()


@dataclass(frozen=True)
class ReconciliationResult:
    """Deterministic merge of overlapping historical closed bars and recovery ticks."""

    contract_id: str
    live_mode: bool
    timeframe: str
    closed_bars: tuple[AggregatedBarEvent, ...]
    open_bar: AggregatedBarEvent | None
    last_closed_bar_time: int | None
    rejected_ticks: tuple[tuple[NormalizedTick, str], ...] = ()
    rejected_bars: tuple[tuple[int, str, str], ...] = ()


def _utc_now_sec() -> int:
    return int(datetime.now(UTC).timestamp())


def _normalize_contract_id(contract_id: str) -> str:
    if not isinstance(contract_id, str) or not contract_id.strip():
        raise ValueError("contract_id must be a non-empty string")
    return contract_id.strip().upper()


def _collect_empty_elapsed_htf_buckets(
    *,
    covered_start_utc: int | None,
    timeframe: str,
    eff_now: int,
    root_symbol: str | None,
    present_buckets: Collection[int],
    late_tick_grace_sec: int = 0,
) -> list[tuple[int, str, str]]:
    """Reject elapsed open-session HTF buckets in covered range that have zero 1m bars."""
    if covered_start_utc is None:
        return []
    effective_now = max(0, eff_now - late_tick_grace_sec) if late_tick_grace_sec > 0 else eff_now
    missing: list[tuple[int, str, str]] = []
    cur_open = first_bucket_open_at_or_after(covered_start_utc, timeframe)
    while is_bar_closed(cur_open, timeframe, effective_now, root_symbol=root_symbol):
        _, cur_end = bucket_bounds(cur_open, timeframe, root_symbol=root_symbol)
        if cur_open not in present_buckets and has_open_session_in_range(
            cur_open, cur_end, root_symbol=root_symbol
        ):
            expected_1m_count = max(1, (cur_end - cur_open) // 60)
            missing.append(
                (
                    cur_open,
                    "incomplete_htf_source_bars",
                    (
                        f"Missing all 1m source bars for elapsed {timeframe} bucket "
                        f"{cur_open} (have 0/{expected_1m_count})"
                    ),
                )
            )
        next_open = first_bucket_open_at_or_after(cur_end, timeframe)
        if next_open <= cur_open:
            break
        cur_open = next_open
    return missing


def _validate_tick(
    tick: NormalizedTick,
    *,
    now_utc: int,
) -> tuple[str | None, bool, int | None, float | None, float | None, str | None]:
    if not isinstance(tick, NormalizedTick):
        return None, False, None, None, None, f"Expected NormalizedTick, got {type(tick).__name__}"
    if not isinstance(tick.contract_id, str) or not tick.contract_id.strip():
        return None, False, None, None, None, "Tick contract_id must be non-empty"
    if not isinstance(tick.live_mode, bool):
        return None, False, None, None, None, "Tick live_mode must be bool"

    raw_ts = tick.timestamp_utc_sec
    if isinstance(raw_ts, bool) or not isinstance(raw_ts, (int, float)):
        return None, False, None, None, None, f"Invalid tick timestamp type: {raw_ts!r}"
    try:
        ts_float = float(raw_ts)
    except (ValueError, TypeError, OverflowError):
        return None, False, None, None, None, f"Overflow tick timestamp: {raw_ts!r}"
    if not math.isfinite(ts_float):
        return None, False, None, None, None, f"Non-finite tick timestamp: {raw_ts!r}"
    ts_sec = math.floor(ts_float)
    max_ts = now_utc + DEFAULT_MAX_FUTURE_SKEW_SEC
    if ts_sec < DEFAULT_MIN_BAR_TIMESTAMP or ts_sec > max_ts:
        return (
            None,
            False,
            None,
            None,
            None,
            f"Tick timestamp {ts_sec} outside [{DEFAULT_MIN_BAR_TIMESTAMP}, {max_ts}]",
        )

    raw_price = tick.price
    if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float)):
        return None, False, None, None, None, f"Invalid tick price type: {raw_price!r}"
    try:
        price = float(raw_price)
    except OverflowError:
        return None, False, None, None, None, f"Overflow tick price: {raw_price!r}"
    if not math.isfinite(price) or price <= 0.0:
        return None, False, None, None, None, f"Invalid tick price: {raw_price!r}"

    raw_vol = tick.volume
    if isinstance(raw_vol, bool) or not isinstance(raw_vol, (int, float)):
        return None, False, None, None, None, f"Invalid tick volume type: {raw_vol!r}"
    try:
        volume = float(raw_vol)
    except OverflowError:
        return None, False, None, None, None, f"Overflow tick volume: {raw_vol!r}"
    if not math.isfinite(volume) or volume < 0.0:
        return None, False, None, None, None, f"Invalid tick volume: {raw_vol!r}"

    return tick.contract_id.strip().upper(), tick.live_mode, ts_sec, price, volume, None


def _bar_to_mapping(bar: OHLCVBar, *, is_closed: bool) -> dict[str, object]:
    return {
        "time": bar.time,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
        "is_closed": is_closed,
    }


class BarAggregator:
    """Pure stateful tick-to-OHLCV bar aggregator aligned to CME Globex 18:00 ET sessions."""

    def __init__(
        self,
        timeframes: Sequence[str] = DEFAULT_AGGREGATION_TIMEFRAMES,
        *,
        late_tick_grace_sec: int = 0,
    ) -> None:
        if isinstance(late_tick_grace_sec, bool) or not isinstance(late_tick_grace_sec, int):
            raise ValueError("late_tick_grace_sec must be an integer >= 0")
        if late_tick_grace_sec < 0:
            raise ValueError("late_tick_grace_sec must be >= 0")
        normalized: list[str] = []
        seen: set[str] = set()
        for tf in timeframes:
            canon = normalize_timeframe(tf)
            if canon not in seen:
                seen.add(canon)
                normalized.append(canon)
        if not normalized:
            raise ValueError("BarAggregator requires at least one timeframe")
        self._timeframes: tuple[str, ...] = tuple(normalized)
        self._late_tick_grace_sec: int = int(late_tick_grace_sec)
        self._open_bars: dict[StreamKey, OHLCVBar] = {}
        self._open_bar_ts_bounds: dict[StreamKey, tuple[float, float]] = {}
        self._grace_open_bars: dict[StreamKey, _PendingBarState] = {}
        self._pending_future_bars: dict[StreamKey, dict[int, _PendingBarState]] = {}
        self._incomplete_open_bars: set[StreamKey] = set()
        self._incomplete_open_buckets: dict[StreamKey, set[int]] = {}
        self._discarded_incomplete_bars: list[tuple[str, bool, str, int]] = []
        self._last_closed_times: dict[StreamKey, int] = {}
        self._rest_authoritative_closed_times: dict[StreamKey, int] = {}
        self._root_symbols: dict[tuple[str, bool], str | None] = {}

    @property
    def timeframes(self) -> tuple[str, ...]:
        """Configured canonical timeframes."""
        return self._timeframes

    @property
    def late_tick_grace_sec(self) -> int:
        """Configured late-tick grace window in seconds (0 = legacy immediate rollover)."""
        return self._late_tick_grace_sec

    def has_grace_open_bar(
        self,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
    ) -> bool:
        """Return True iff the stream currently has a grace-staged open bar awaiting deadline."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        return (cid, bool(live_mode), tf) in self._grace_open_bars

    def set_last_closed_time(
        self,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
        bar_time: int,
        *,
        authoritative: bool = True,
    ) -> None:
        """Seed or advance the closed-bar watermark (and optionally REST authority)."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        key = (cid, bool(live_mode), tf)
        val = int(bar_time)
        prev = self._last_closed_times.get(key)
        if prev is None or val > prev:
            self._last_closed_times[key] = val
        if authoritative:
            prev_rest = self._rest_authoritative_closed_times.get(key)
            if prev_rest is None or val > prev_rest:
                self._rest_authoritative_closed_times[key] = val

    def get_last_closed_time(
        self,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
    ) -> int | None:
        """Return latest closed bar-open UTC timestamp for a stream, if known."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        return self._last_closed_times.get((cid, bool(live_mode), tf))

    def get_rest_authoritative_closed_time(
        self,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
    ) -> int | None:
        """Return latest REST-confirmed closed bar-open UTC timestamp for a stream, if known."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        return self._rest_authoritative_closed_times.get((cid, bool(live_mode), tf))

    def get_open_bar(
        self,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
    ) -> OHLCVBar | None:
        """Return the current provisional open bar for a stream, if active."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        return self._open_bars.get((cid, bool(live_mode), tf))

    def reset_contract(self, contract_id: str, live_mode: bool | None = None) -> None:
        """Clear in-memory open bars and watermarks for a contract (e.g. rollover)."""
        cid = _normalize_contract_id(contract_id)
        for key in list(self._open_bars):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._open_bars.pop(key, None)
                self._open_bar_ts_bounds.pop(key, None)
                self._incomplete_open_bars.discard(key)
        for key in list(self._grace_open_bars):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._grace_open_bars.pop(key, None)
        for key in list(self._pending_future_bars):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._pending_future_bars.pop(key, None)
        for key in list(self._incomplete_open_buckets):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._incomplete_open_buckets.pop(key, None)
        self._discarded_incomplete_bars = [
            item
            for item in self._discarded_incomplete_bars
            if not (item[0] == cid and (live_mode is None or item[1] == bool(live_mode)))
        ]
        for key in list(self._last_closed_times):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._last_closed_times.pop(key, None)
        for key in list(self._rest_authoritative_closed_times):
            if key[0] == cid and (live_mode is None or key[1] == bool(live_mode)):
                self._rest_authoritative_closed_times.pop(key, None)
        for rkey in list(self._root_symbols):
            if rkey[0] == cid and (live_mode is None or rkey[1] == bool(live_mode)):
                self._root_symbols.pop(rkey, None)

    def mark_open_bucket_incomplete(
        self,
        contract_id: str,
        live_mode: bool,
        ts_sec: int,
        *,
        timeframes: Sequence[str] | None = None,
    ) -> None:
        """Mark the open bucket containing ts_sec as incomplete across target timeframes."""
        cid = _normalize_contract_id(contract_id)
        eff_live = bool(live_mode)
        target_tfs = (
            tuple(normalize_timeframe(tf) for tf in timeframes)
            if timeframes is not None
            else self._timeframes
        )
        for tf in target_tfs:
            if tf not in self._timeframes:
                continue
            stream_key = (cid, eff_live, tf)
            bucket_ts = bucket_open_utc(ts_sec, tf)
            grace_state = self._grace_open_bars.get(stream_key)
            existing = self._open_bars.get(stream_key)
            future_map = self._pending_future_bars.get(stream_key)
            if grace_state is not None and grace_state.bar.time == bucket_ts:
                grace_state.incomplete = True
            elif existing is not None and existing.time == bucket_ts:
                self._incomplete_open_bars.add(stream_key)
            elif future_map is not None and bucket_ts in future_map:
                future_map[bucket_ts].incomplete = True
            else:
                pending_set = self._incomplete_open_buckets.setdefault(stream_key, set())
                pending_set.add(bucket_ts)
                earliest_candidates = [
                    t
                    for t in (
                        grace_state.bar.time if grace_state is not None else None,
                        existing.time if existing is not None else None,
                    )
                    if t is not None
                ]
                if earliest_candidates:
                    earliest_active = min(earliest_candidates)
                    obsolete = {b for b in pending_set if b < earliest_active}
                    if obsolete:
                        pending_set.difference_update(obsolete)

    def mark_active_open_bars_incomplete(
        self,
        contract_id: str,
        live_mode: bool,
    ) -> None:
        """Mark every currently active open bar for contract_id/live_mode as incomplete."""
        cid = _normalize_contract_id(contract_id)
        eff_live = bool(live_mode)
        for tf in self._timeframes:
            stream_key = (cid, eff_live, tf)
            if stream_key in self._open_bars:
                self._incomplete_open_bars.add(stream_key)
            grace_state = self._grace_open_bars.get(stream_key)
            if grace_state is not None:
                grace_state.incomplete = True
            future_map = self._pending_future_bars.get(stream_key)
            if future_map:
                for state in future_map.values():
                    state.incomplete = True

    def _consume_pending_incomplete(
        self,
        stream_key: StreamKey,
        bucket_ts: int,
    ) -> bool:
        pending_set = self._incomplete_open_buckets.get(stream_key)
        if not pending_set:
            return False
        marked = bucket_ts in pending_set
        grace_state = self._grace_open_bars.get(stream_key)
        existing = self._open_bars.get(stream_key)
        active_times = [
            t
            for t in (
                bucket_ts,
                grace_state.bar.time if grace_state is not None else None,
                existing.time if existing is not None else None,
            )
            if t is not None
        ]
        min_active = min(active_times)
        obsolete = {b for b in pending_set if b == bucket_ts or b < min_active}
        if obsolete:
            pending_set.difference_update(obsolete)
        if not pending_set:
            self._incomplete_open_buckets.pop(stream_key, None)
        return marked

    def _apply_pending_incomplete(
        self,
        stream_key: StreamKey,
        bucket_ts: int,
    ) -> None:
        if self._consume_pending_incomplete(stream_key, bucket_ts):
            self._incomplete_open_bars.add(stream_key)

    def pop_discarded_incomplete_bars(
        self,
        *,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        timeframe: str | None = None,
    ) -> list[tuple[str, bool, str, int]]:
        """Drain (contract_id, live_mode, tf, bar_time) entries rejected due to incomplete data."""
        target_cid = _normalize_contract_id(contract_id) if contract_id is not None else None
        target_tf = normalize_timeframe(timeframe) if timeframe is not None else None
        matched: list[tuple[str, bool, str, int]] = []
        remaining: list[tuple[str, bool, str, int]] = []
        for item in self._discarded_incomplete_bars:
            cid_ok = target_cid is None or item[0] == target_cid
            mode_ok = live_mode is None or item[1] == bool(live_mode)
            tf_ok = target_tf is None or item[2] == target_tf
            if cid_ok and mode_ok and tf_ok:
                matched.append(item)
            else:
                remaining.append(item)
        self._discarded_incomplete_bars = remaining
        return matched

    def _resolve_root(
        self,
        cid: str,
        live_mode: bool,
        root_symbol: str | None,
    ) -> str | None:
        rkey = (cid, live_mode)
        if root_symbol is not None and root_symbol.strip():
            resolved = root_symbol.strip().upper()
            self._root_symbols[rkey] = resolved
            return resolved
        if rkey in self._root_symbols:
            return self._root_symbols[rkey]
        inferred = infer_root_symbol(cid)
        self._root_symbols[rkey] = inferred
        return inferred

    def _bar_deadline_utc(
        self,
        bar_time: int,
        timeframe: str,
        eff_root: str | None,
    ) -> int:
        _, bar_end = bucket_bounds(bar_time, timeframe, root_symbol=eff_root)
        return bar_end + self._late_tick_grace_sec

    def _is_bucket_due(
        self,
        bar_time: int,
        timeframe: str,
        eff_now: int,
        eff_root: str | None,
    ) -> bool:
        if self._late_tick_grace_sec > 0:
            return eff_now >= self._bar_deadline_utc(bar_time, timeframe, eff_root)
        return is_bar_closed(bar_time, timeframe, eff_now, root_symbol=eff_root)

    def _update_pending_state(
        self,
        state: _PendingBarState,
        *,
        price: float,
        volume: float,
        raw_ts: float,
        eff_now: int,
        tf: str,
    ) -> tuple[OHLCVBar | None, str | None]:
        if raw_ts < state.first_ts:
            new_open = price
            new_first = raw_ts
        else:
            new_open = state.bar.open
            new_first = state.first_ts
        if raw_ts >= state.last_ts:
            new_close = price
            new_last = raw_ts
        else:
            new_close = state.bar.close
            new_last = state.last_ts
        updated_candidate = {
            "time": state.bar.time,
            "open": new_open,
            "high": max(state.bar.high, price),
            "low": min(state.bar.low, price),
            "close": new_close,
            "volume": state.bar.volume + volume,
            "is_closed": False,
        }
        upd_res = validate_ohlcv_bar(
            updated_candidate,
            is_closed=False,
            now_utc=max(eff_now, state.bar.time),
        )
        if not upd_res.is_valid or upd_res.bar is None:
            return None, upd_res.issue_detail or f"Invalid updated {tf} bar"
        state.bar = upd_res.bar
        state.first_ts = new_first
        state.last_ts = new_last
        return upd_res.bar, None

    def _collect_staged_states(self, stream_key: StreamKey) -> list[_PendingBarState]:
        staged: dict[int, _PendingBarState] = {}
        grace_state = self._grace_open_bars.get(stream_key)
        if grace_state is not None:
            staged[grace_state.bar.time] = grace_state
        open_bar = self._open_bars.get(stream_key)
        if open_bar is not None:
            first_ts, last_ts = self._open_bar_ts_bounds.get(
                stream_key, (float(open_bar.time), float(open_bar.time))
            )
            staged[open_bar.time] = _PendingBarState(
                bar=open_bar,
                first_ts=first_ts,
                last_ts=last_ts,
                incomplete=stream_key in self._incomplete_open_bars,
            )
        future_map = self._pending_future_bars.get(stream_key)
        if future_map:
            for b_time, f_state in future_map.items():
                staged[b_time] = f_state
        return [staged[t] for t in sorted(staged)]

    def _drain_due_grace_bars(
        self,
        stream_key: StreamKey,
        eff_now: int,
        eff_root: str | None,
    ) -> tuple[list[AggregatedBarEvent], AggregatedBarEvent | None]:
        """Finalize all due staged bars for stream_key in strictly ascending bar.time order."""
        cid, live_mode, tf = stream_key
        grace_state = self._grace_open_bars.get(stream_key)
        if grace_state is not None and eff_now < self._bar_deadline_utc(
            grace_state.bar.time, tf, eff_root
        ):
            return [], None

        staged = self._collect_staged_states(stream_key)
        if not staged:
            return [], None

        prev_open_bar = self._open_bars.get(stream_key)
        self._grace_open_bars.pop(stream_key, None)
        self._open_bars.pop(stream_key, None)
        self._open_bar_ts_bounds.pop(stream_key, None)
        self._incomplete_open_bars.discard(stream_key)
        self._pending_future_bars.pop(stream_key, None)

        closed_events: list[AggregatedBarEvent] = []
        remaining: list[_PendingBarState] = []
        for state in staged:
            if not remaining and eff_now >= self._bar_deadline_utc(
                state.bar.time, tf, eff_root
            ):
                if state.incomplete:
                    self._discarded_incomplete_bars.append(
                        (cid, live_mode, tf, state.bar.time)
                    )
                else:
                    closed_res = validate_ohlcv_bar(
                        _bar_to_mapping(state.bar, is_closed=True),
                        is_closed=True,
                        now_utc=max(eff_now, state.bar.time),
                    )
                    if closed_res.is_valid and closed_res.bar is not None:
                        prev_closed = self._last_closed_times.get(stream_key)
                        if prev_closed is None or closed_res.bar.time > prev_closed:
                            self._last_closed_times[stream_key] = closed_res.bar.time
                        closed_events.append(
                            AggregatedBarEvent(
                                contract_id=cid,
                                live_mode=live_mode,
                                timeframe=tf,
                                bar=closed_res.bar,
                                is_recovered_historical=False,
                                root_symbol=eff_root,
                            )
                        )
            else:
                remaining.append(state)

        promoted_open_event: AggregatedBarEvent | None = None
        if remaining:
            earliest = remaining[0]
            self._open_bars[stream_key] = earliest.bar
            self._open_bar_ts_bounds[stream_key] = (earliest.first_ts, earliest.last_ts)
            if earliest.incomplete:
                self._incomplete_open_bars.add(stream_key)
            if len(remaining) > 1:
                self._pending_future_bars[stream_key] = {
                    s.bar.time: s for s in remaining[1:]
                }
            if prev_open_bar is None or earliest.bar.time != prev_open_bar.time:
                promoted_open_event = AggregatedBarEvent(
                    contract_id=cid,
                    live_mode=live_mode,
                    timeframe=tf,
                    bar=earliest.bar,
                    is_recovered_historical=False,
                    root_symbol=eff_root,
                )

        return closed_events, promoted_open_event

    def _build_new_open_bar(
        self,
        *,
        bucket_ts: int,
        price: float,
        volume: float,
        eff_now: int,
    ) -> OHLCVBar | None:
        candidate = {
            "time": bucket_ts,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "volume": volume,
            "is_closed": False,
        }
        res = validate_ohlcv_bar(
            candidate,
            is_closed=False,
            now_utc=max(eff_now, bucket_ts),
        )
        if res.is_valid and res.bar is not None:
            return res.bar
        return None

    def _drain_all_due_grace_events(
        self,
        *,
        cid: str,
        live_mode: bool,
        eff_now: int,
        eff_root: str | None,
        skip_timeframes: Collection[str] = (),
    ) -> list[AggregatedBarEvent]:
        """Drain all due grace/open/future bars across non-skipped timeframes at eff_now."""
        drained: list[AggregatedBarEvent] = []
        for drain_tf in self._timeframes:
            if drain_tf in skip_timeframes:
                continue
            due_closed, promoted_open = self._drain_due_grace_bars(
                (cid, live_mode, drain_tf), eff_now, eff_root
            )
            drained.extend(due_closed)
            if promoted_open is not None:
                drained.append(promoted_open)
        return drained

    def process_tick(
        self,
        tick: NormalizedTick,
        *,
        now_utc: int | None = None,
        root_symbol: str | None = None,
        skip_timeframes: Collection[str] = (),
    ) -> TickProcessResult:
        """Validate and aggregate a single tick into provisional/closed OHLCV bars."""
        eff_now = now_utc if now_utc is not None else _utc_now_sec()
        cid, live_mode, ts_sec, price, volume, err = _validate_tick(tick, now_utc=eff_now)
        if err is not None or cid is None or ts_sec is None or price is None or volume is None:
            return TickProcessResult(accepted=False, reason=err, events=())

        eff_root = self._resolve_root(cid, live_mode, root_symbol)
        raw_ts = float(tick.timestamp_utc_sec)
        if "1m" in self._timeframes:
            m1_key = (cid, live_mode, "1m")
            m1_bucket = bucket_open_utc(ts_sec, "1m")
            m1_rest_closed = self._rest_authoritative_closed_times.get(m1_key)
            if m1_rest_closed is not None and m1_bucket <= m1_rest_closed:
                # Never double-count ticks belonging to REST-confirmed 1m minutes into HTF bars,
                # while still draining any due grace/open/future bars at eff_now (P1-03).
                drained_events: list[AggregatedBarEvent] = []
                if self._late_tick_grace_sec > 0:
                    drained_events = self._drain_all_due_grace_events(
                        cid=cid,
                        live_mode=live_mode,
                        eff_now=eff_now,
                        eff_root=eff_root,
                        skip_timeframes=skip_timeframes,
                    )
                return TickProcessResult(
                    accepted=True,
                    reason=None,
                    events=tuple(drained_events),
                )
            m1_last_closed = self._last_closed_times.get(m1_key)
            m1_projected_closed = m1_last_closed
            if self._late_tick_grace_sec > 0 and "1m" not in skip_timeframes:
                for state in self._collect_staged_states(m1_key):
                    if eff_now < self._bar_deadline_utc(state.bar.time, "1m", eff_root):
                        break
                    m1_projected_closed = (
                        state.bar.time
                        if m1_projected_closed is None
                        else max(m1_projected_closed, state.bar.time)
                    )
            if m1_projected_closed is not None and m1_bucket <= m1_projected_closed:
                drained_events = []
                if self._late_tick_grace_sec > 0:
                    drained_events = self._drain_all_due_grace_events(
                        cid=cid,
                        live_mode=live_mode,
                        eff_now=eff_now,
                        eff_root=eff_root,
                        skip_timeframes=skip_timeframes,
                    )
                return TickProcessResult(
                    accepted=True,
                    reason=None,
                    events=tuple(drained_events),
                    stale_local_buckets=(("1m", m1_bucket),),
                )
        for tf in self._timeframes:
            if tf in skip_timeframes:
                continue
            stream_key = (cid, live_mode, tf)
            bucket_ts = bucket_open_utc(ts_sec, tf)
            rest_closed = self._rest_authoritative_closed_times.get(stream_key)
            if rest_closed is not None and bucket_ts <= rest_closed:
                continue
            last_closed = self._last_closed_times.get(stream_key)
            if last_closed is not None and bucket_ts <= last_closed:
                continue
            grace_state = self._grace_open_bars.get(stream_key)
            existing = self._open_bars.get(stream_key)
            future_map = self._pending_future_bars.get(stream_key)
            if self._late_tick_grace_sec > 0:
                staged_states = self._collect_staged_states(stream_key)
                non_due_states: list[_PendingBarState] = []
                for state in staged_states:
                    if not non_due_states and eff_now >= self._bar_deadline_utc(
                        state.bar.time, tf, eff_root
                    ):
                        continue
                    non_due_states.append(state)
                matching_state = next(
                    (s for s in non_due_states if s.bar.time == bucket_ts), None
                )
                if matching_state is not None:
                    if not math.isfinite(matching_state.bar.volume + volume):
                        return TickProcessResult(
                            accepted=False,
                            reason=f"Tick volume addition overflowed finite bounds for {tf}",
                            events=(),
                        )
                elif eff_now < self._bar_deadline_utc(bucket_ts, tf, eff_root):
                    grace_non_due = (
                        grace_state.bar.time
                        if (
                            grace_state is not None
                            and eff_now
                            < self._bar_deadline_utc(grace_state.bar.time, tf, eff_root)
                        )
                        else None
                    )
                    if grace_non_due is not None and bucket_ts < grace_non_due:
                        continue
                    all_non_due_count = len(non_due_states) + 1
                    open_non_due = non_due_states[0].bar.time if non_due_states else None
                    occupies_grace_and_open = grace_non_due is not None or (
                        open_non_due is not None and bucket_ts > open_non_due
                    )
                    projected_future = (
                        max(0, all_non_due_count - 2)
                        if occupies_grace_and_open
                        else max(0, all_non_due_count - 1)
                    )
                    if projected_future > DEFAULT_MAX_PENDING_FUTURE_BUCKETS:
                        return TickProcessResult(
                            accepted=False,
                            reason=(
                                "Pending future bucket limit "
                                f"({DEFAULT_MAX_PENDING_FUTURE_BUCKETS}) exceeded for {tf}"
                            ),
                            events=(),
                        )
            else:
                if existing is not None and bucket_ts == existing.time:
                    sum_vol = existing.volume + volume
                    if not math.isfinite(sum_vol):
                        return TickProcessResult(
                            accepted=False,
                            reason=f"Tick volume addition overflowed finite bounds for {tf}",
                            events=(),
                        )
                elif grace_state is not None and bucket_ts == grace_state.bar.time:
                    if not math.isfinite(grace_state.bar.volume + volume):
                        return TickProcessResult(
                            accepted=False,
                            reason=f"Tick volume addition overflowed finite bounds for {tf}",
                            events=(),
                        )
                elif future_map is not None and bucket_ts in future_map:
                    if not math.isfinite(future_map[bucket_ts].bar.volume + volume):
                        return TickProcessResult(
                            accepted=False,
                            reason=f"Tick volume addition overflowed finite bounds for {tf}",
                            events=(),
                        )
        emitted: list[AggregatedBarEvent] = []
        stale_local: list[tuple[str, int]] = []

        for tf in self._timeframes:
            if tf in skip_timeframes:
                continue
            stream_key = (cid, live_mode, tf)
            bucket_ts = bucket_open_utc(ts_sec, tf)
            rest_closed = self._rest_authoritative_closed_times.get(stream_key)
            if rest_closed is not None and bucket_ts <= rest_closed:
                continue

            if self._late_tick_grace_sec > 0:
                due_closed, promoted_open = self._drain_due_grace_bars(
                    stream_key, eff_now, eff_root
                )
                emitted.extend(due_closed)
            else:
                promoted_open = None

            last_closed = self._last_closed_times.get(stream_key)
            if last_closed is not None and bucket_ts <= last_closed:
                if promoted_open is not None:
                    emitted.append(promoted_open)
                stale_local.append((tf, bucket_ts))
                continue

            if self._late_tick_grace_sec > 0:
                grace_state = self._grace_open_bars.get(stream_key)
                existing = self._open_bars.get(stream_key)
                future_map = self._pending_future_bars.get(stream_key)

                if grace_state is not None and bucket_ts == grace_state.bar.time:
                    _, upd_err = self._update_pending_state(
                        grace_state,
                        price=price,
                        volume=volume,
                        raw_ts=raw_ts,
                        eff_now=eff_now,
                        tf=tf,
                    )
                    if upd_err is not None:
                        return TickProcessResult(accepted=False, reason=upd_err, events=())
                    continue

                if grace_state is not None and bucket_ts < grace_state.bar.time:
                    stale_local.append((tf, bucket_ts))
                    continue

                if existing is not None:
                    if bucket_ts == existing.time:
                        first_ts, last_ts = self._open_bar_ts_bounds.get(
                            stream_key, (float(existing.time), float(existing.time))
                        )
                        cur_state = _PendingBarState(
                            bar=existing,
                            first_ts=first_ts,
                            last_ts=last_ts,
                            incomplete=stream_key in self._incomplete_open_bars,
                        )
                        upd_bar, upd_err = self._update_pending_state(
                            cur_state,
                            price=price,
                            volume=volume,
                            raw_ts=raw_ts,
                            eff_now=eff_now,
                            tf=tf,
                        )
                        if upd_bar is None:
                            return TickProcessResult(
                                accepted=False,
                                reason=upd_err,
                                events=(),
                            )
                        self._open_bars[stream_key] = upd_bar
                        self._open_bar_ts_bounds[stream_key] = (
                            cur_state.first_ts,
                            cur_state.last_ts,
                        )
                        emitted.append(
                            AggregatedBarEvent(
                                contract_id=cid,
                                live_mode=live_mode,
                                timeframe=tf,
                                bar=upd_bar,
                                is_recovered_historical=False,
                                root_symbol=eff_root,
                            )
                        )
                        continue

                    if bucket_ts < existing.time:
                        if eff_now >= self._bar_deadline_utc(bucket_ts, tf, eff_root):
                            if promoted_open is not None:
                                emitted.append(promoted_open)
                            stale_local.append((tf, bucket_ts))
                            continue
                        new_open = self._build_new_open_bar(
                            bucket_ts=bucket_ts,
                            price=price,
                            volume=volume,
                            eff_now=eff_now,
                        )
                        if new_open is not None:
                            prev_first, prev_last = self._open_bar_ts_bounds.get(
                                stream_key, (float(existing.time), float(existing.time))
                            )
                            prev_inc = stream_key in self._incomplete_open_bars
                            self._incomplete_open_bars.discard(stream_key)
                            self._pending_future_bars.setdefault(stream_key, {})[
                                existing.time
                            ] = _PendingBarState(
                                bar=existing,
                                first_ts=prev_first,
                                last_ts=prev_last,
                                incomplete=prev_inc,
                            )
                            self._open_bars[stream_key] = new_open
                            self._open_bar_ts_bounds[stream_key] = (raw_ts, raw_ts)
                            self._apply_pending_incomplete(stream_key, bucket_ts)
                            emitted.append(
                                AggregatedBarEvent(
                                    contract_id=cid,
                                    live_mode=live_mode,
                                    timeframe=tf,
                                    bar=new_open,
                                    is_recovered_historical=False,
                                    root_symbol=eff_root,
                                )
                            )
                        elif promoted_open is not None:
                            emitted.append(promoted_open)
                        continue

                    # bucket_ts > existing.time
                    if grace_state is None:
                        prev_first, prev_last = self._open_bar_ts_bounds.get(
                            stream_key, (float(existing.time), float(existing.time))
                        )
                        prev_inc = stream_key in self._incomplete_open_bars
                        self._incomplete_open_bars.discard(stream_key)
                        self._open_bars.pop(stream_key, None)
                        self._open_bar_ts_bounds.pop(stream_key, None)
                        self._grace_open_bars[stream_key] = _PendingBarState(
                            bar=existing,
                            first_ts=prev_first,
                            last_ts=prev_last,
                            incomplete=prev_inc,
                        )
                        if future_map and min(future_map) <= bucket_ts:
                            earliest_future_ts = min(future_map)
                            promoted_state = future_map.pop(earliest_future_ts)
                            if not future_map:
                                self._pending_future_bars.pop(stream_key, None)
                            if earliest_future_ts == bucket_ts:
                                upd_bar, upd_err = self._update_pending_state(
                                    promoted_state,
                                    price=price,
                                    volume=volume,
                                    raw_ts=raw_ts,
                                    eff_now=eff_now,
                                    tf=tf,
                                )
                                if upd_bar is None:
                                    return TickProcessResult(
                                        accepted=False, reason=upd_err, events=()
                                    )
                                self._open_bars[stream_key] = upd_bar
                                self._open_bar_ts_bounds[stream_key] = (
                                    promoted_state.first_ts,
                                    promoted_state.last_ts,
                                )
                                if promoted_state.incomplete:
                                    self._incomplete_open_bars.add(stream_key)
                                emitted.append(
                                    AggregatedBarEvent(
                                        contract_id=cid,
                                        live_mode=live_mode,
                                        timeframe=tf,
                                        bar=upd_bar,
                                        is_recovered_historical=False,
                                        root_symbol=eff_root,
                                    )
                                )
                            else:
                                self._open_bars[stream_key] = promoted_state.bar
                                self._open_bar_ts_bounds[stream_key] = (
                                    promoted_state.first_ts,
                                    promoted_state.last_ts,
                                )
                                if promoted_state.incomplete:
                                    self._incomplete_open_bars.add(stream_key)
                                f_map = self._pending_future_bars.setdefault(stream_key, {})
                                if bucket_ts in f_map:
                                    _, upd_err = self._update_pending_state(
                                        f_map[bucket_ts],
                                        price=price,
                                        volume=volume,
                                        raw_ts=raw_ts,
                                        eff_now=eff_now,
                                        tf=tf,
                                    )
                                    if upd_err is not None:
                                        return TickProcessResult(
                                            accepted=False, reason=upd_err, events=()
                                        )
                                else:
                                    f_bar = self._build_new_open_bar(
                                        bucket_ts=bucket_ts,
                                        price=price,
                                        volume=volume,
                                        eff_now=eff_now,
                                    )
                                    if f_bar is not None:
                                        f_map[bucket_ts] = _PendingBarState(
                                            bar=f_bar,
                                            first_ts=raw_ts,
                                            last_ts=raw_ts,
                                            incomplete=self._consume_pending_incomplete(
                                                stream_key, bucket_ts
                                            ),
                                        )
                                emitted.append(
                                    AggregatedBarEvent(
                                        contract_id=cid,
                                        live_mode=live_mode,
                                        timeframe=tf,
                                        bar=promoted_state.bar,
                                        is_recovered_historical=False,
                                        root_symbol=eff_root,
                                    )
                                )
                        else:
                            new_open = self._build_new_open_bar(
                                bucket_ts=bucket_ts,
                                price=price,
                                volume=volume,
                                eff_now=eff_now,
                            )
                            if new_open is not None:
                                self._open_bars[stream_key] = new_open
                                self._open_bar_ts_bounds[stream_key] = (raw_ts, raw_ts)
                                self._apply_pending_incomplete(stream_key, bucket_ts)
                                emitted.append(
                                    AggregatedBarEvent(
                                        contract_id=cid,
                                        live_mode=live_mode,
                                        timeframe=tf,
                                        bar=new_open,
                                        is_recovered_historical=False,
                                        root_symbol=eff_root,
                                    )
                                )
                    else:
                        f_map = self._pending_future_bars.setdefault(stream_key, {})
                        if bucket_ts in f_map:
                            _, upd_err = self._update_pending_state(
                                f_map[bucket_ts],
                                price=price,
                                volume=volume,
                                raw_ts=raw_ts,
                                eff_now=eff_now,
                                tf=tf,
                            )
                            if upd_err is not None:
                                return TickProcessResult(
                                    accepted=False, reason=upd_err, events=()
                                )
                        else:
                            f_bar = self._build_new_open_bar(
                                bucket_ts=bucket_ts,
                                price=price,
                                volume=volume,
                                eff_now=eff_now,
                            )
                            if f_bar is not None:
                                f_map[bucket_ts] = _PendingBarState(
                                    bar=f_bar,
                                    first_ts=raw_ts,
                                    last_ts=raw_ts,
                                    incomplete=self._consume_pending_incomplete(
                                        stream_key, bucket_ts
                                    ),
                                )
                    continue

                # existing is None in grace mode
                if eff_now >= self._bar_deadline_utc(bucket_ts, tf, eff_root):
                    stale_local.append((tf, bucket_ts))
                    continue
                new_open = self._build_new_open_bar(
                    bucket_ts=bucket_ts,
                    price=price,
                    volume=volume,
                    eff_now=eff_now,
                )
                if new_open is not None:
                    self._open_bars[stream_key] = new_open
                    self._open_bar_ts_bounds[stream_key] = (raw_ts, raw_ts)
                    self._apply_pending_incomplete(stream_key, bucket_ts)
                    emitted.append(
                        AggregatedBarEvent(
                            contract_id=cid,
                            live_mode=live_mode,
                            timeframe=tf,
                            bar=new_open,
                            is_recovered_historical=False,
                            root_symbol=eff_root,
                        )
                    )
                continue

            existing = self._open_bars.get(stream_key)
            if existing is not None:
                if bucket_ts < existing.time:
                    stale_local.append((tf, bucket_ts))
                    continue
                if bucket_ts > existing.time:
                    is_incomplete_existing = stream_key in self._incomplete_open_bars
                    self._incomplete_open_bars.discard(stream_key)
                    self._open_bars.pop(stream_key, None)
                    self._open_bar_ts_bounds.pop(stream_key, None)
                    if is_incomplete_existing:
                        self._discarded_incomplete_bars.append(
                            (cid, live_mode, tf, existing.time)
                        )
                    else:
                        closed_res = validate_ohlcv_bar(
                            _bar_to_mapping(existing, is_closed=True),
                            is_closed=True,
                            now_utc=max(eff_now, existing.time),
                        )
                        if closed_res.is_valid and closed_res.bar is not None:
                            self._last_closed_times[stream_key] = closed_res.bar.time
                            emitted.append(
                                AggregatedBarEvent(
                                    contract_id=cid,
                                    live_mode=live_mode,
                                    timeframe=tf,
                                    bar=closed_res.bar,
                                    is_recovered_historical=False,
                                    root_symbol=eff_root,
                                )
                            )
                    open_bar = self._build_new_open_bar(
                        bucket_ts=bucket_ts,
                        price=price,
                        volume=volume,
                        eff_now=eff_now,
                    )
                    if open_bar is not None:
                        self._open_bars[stream_key] = open_bar
                        self._open_bar_ts_bounds[stream_key] = (raw_ts, raw_ts)
                        self._apply_pending_incomplete(stream_key, bucket_ts)
                        emitted.append(
                            AggregatedBarEvent(
                                contract_id=cid,
                                live_mode=live_mode,
                                timeframe=tf,
                                bar=open_bar,
                                is_recovered_historical=False,
                                root_symbol=eff_root,
                            )
                        )
                else:
                    first_ts, last_ts = self._open_bar_ts_bounds.get(
                        stream_key, (float(existing.time), float(existing.time))
                    )
                    cur_state = _PendingBarState(
                        bar=existing,
                        first_ts=first_ts,
                        last_ts=last_ts,
                        incomplete=stream_key in self._incomplete_open_bars,
                    )
                    upd_bar, upd_err = self._update_pending_state(
                        cur_state,
                        price=price,
                        volume=volume,
                        raw_ts=raw_ts,
                        eff_now=eff_now,
                        tf=tf,
                    )
                    if upd_bar is None:
                        return TickProcessResult(
                            accepted=False,
                            reason=upd_err,
                            events=(),
                        )
                    self._open_bars[stream_key] = upd_bar
                    self._open_bar_ts_bounds[stream_key] = (
                        cur_state.first_ts,
                        cur_state.last_ts,
                    )
                    emitted.append(
                        AggregatedBarEvent(
                            contract_id=cid,
                            live_mode=live_mode,
                            timeframe=tf,
                            bar=upd_bar,
                            is_recovered_historical=False,
                            root_symbol=eff_root,
                        )
                    )
            else:
                new_bar = self._build_new_open_bar(
                    bucket_ts=bucket_ts,
                    price=price,
                    volume=volume,
                    eff_now=eff_now,
                )
                if new_bar is not None:
                    self._open_bars[stream_key] = new_bar
                    self._open_bar_ts_bounds[stream_key] = (raw_ts, raw_ts)
                    self._apply_pending_incomplete(stream_key, bucket_ts)
                    emitted.append(
                        AggregatedBarEvent(
                            contract_id=cid,
                            live_mode=live_mode,
                            timeframe=tf,
                            bar=new_bar,
                            is_recovered_historical=False,
                            root_symbol=eff_root,
                        )
                    )

        return TickProcessResult(
            accepted=True,
            reason=None,
            events=tuple(emitted),
            stale_local_buckets=tuple(stale_local),
        )

    def flush_closed_bars(
        self,
        now_utc: int | None = None,
        *,
        contract_id: str | None = None,
        live_mode: bool | None = None,
        timeframe: str | None = None,
    ) -> list[AggregatedBarEvent]:
        """Finalize any provisional open bars whose CME bucket close has elapsed by now_utc."""
        eff_now = now_utc if now_utc is not None else _utc_now_sec()
        target_cid = _normalize_contract_id(contract_id) if contract_id is not None else None
        target_tf = normalize_timeframe(timeframe) if timeframe is not None else None
        flushed: list[AggregatedBarEvent] = []

        if self._late_tick_grace_sec > 0:
            candidate_keys = list(
                dict.fromkeys(
                    (
                        *self._grace_open_bars.keys(),
                        *self._open_bars.keys(),
                        *self._pending_future_bars.keys(),
                    )
                )
            )
            for stream_key in candidate_keys:
                cid, lmode, tf = stream_key
                if target_cid is not None and cid != target_cid:
                    continue
                if live_mode is not None and lmode != bool(live_mode):
                    continue
                if target_tf is not None and tf != target_tf:
                    continue
                eff_root = self._resolve_root(cid, lmode, None)
                due_closed, _ = self._drain_due_grace_bars(stream_key, eff_now, eff_root)
                flushed.extend(due_closed)
            return flushed

        for stream_key in list(self._open_bars):
            cid, lmode, tf = stream_key
            if target_cid is not None and cid != target_cid:
                continue
            if live_mode is not None and lmode != bool(live_mode):
                continue
            if target_tf is not None and tf != target_tf:
                continue
            open_bar = self._open_bars[stream_key]
            eff_root = self._resolve_root(cid, lmode, None)
            if not is_bar_closed(open_bar.time, tf, eff_now, root_symbol=eff_root):
                continue
            is_incomplete = stream_key in self._incomplete_open_bars
            self._incomplete_open_bars.discard(stream_key)
            self._open_bars.pop(stream_key, None)
            self._open_bar_ts_bounds.pop(stream_key, None)
            if is_incomplete:
                self._discarded_incomplete_bars.append((cid, lmode, tf, open_bar.time))
                continue
            closed_res = validate_ohlcv_bar(
                _bar_to_mapping(open_bar, is_closed=True),
                is_closed=True,
                now_utc=max(eff_now, open_bar.time),
            )
            if closed_res.is_valid and closed_res.bar is not None:
                self._last_closed_times[stream_key] = closed_res.bar.time
                flushed.append(
                    AggregatedBarEvent(
                        contract_id=cid,
                        live_mode=lmode,
                        timeframe=tf,
                        bar=closed_res.bar,
                        is_recovered_historical=False,
                        root_symbol=eff_root,
                    )
                )

        return flushed

    def reconcile_recovery(
        self,
        *,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
        historical_bars: Sequence[OHLCVBar],
        buffered_ticks: Sequence[NormalizedTick],
        now_utc: int | None = None,
        root_symbol: str | None = None,
        mark_open_incomplete: bool = True,
    ) -> ReconciliationResult:
        """Merge authoritative historical closed bars with newer buffered live ticks."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        eff_live = bool(live_mode)
        eff_now = now_utc if now_utc is not None else _utc_now_sec()
        eff_root = self._resolve_root(cid, eff_live, root_symbol)
        stream_key = (cid, eff_live, tf)
        pre_grace = self._grace_open_bars.pop(stream_key, None)
        pre_future = self._pending_future_bars.pop(stream_key, None)

        closed_by_time: dict[int, OHLCVBar] = {}
        for bar in historical_bars:
            if not isinstance(bar, OHLCVBar) or not bar.is_closed:
                continue
            val = validate_ohlcv_bar(
                _bar_to_mapping(bar, is_closed=True),
                is_closed=True,
                now_utc=max(eff_now, bar.time),
            )
            if val.is_valid and val.bar is not None:
                closed_by_time[val.bar.time] = val.bar

        latest_hist_closed = max(closed_by_time.keys(), default=None)
        prev_closed = self._last_closed_times.get(stream_key)
        prev_rest = self._rest_authoritative_closed_times.get(stream_key)
        auth_cutoff = max(
            (t for t in (latest_hist_closed, prev_rest) if t is not None),
            default=None,
        )
        m1_rest_closed = (
            self._rest_authoritative_closed_times.get((cid, eff_live, "1m"))
            if tf != "1m" and "1m" in self._timeframes
            else None
        )

        # Replay buffered ticks in buckets strictly newer than REST-confirmed history.
        # Preserve exact float timestamps for sub-second ordering, tie-breaking by arrival index.
        eligible_ticks: list[tuple[float, int, NormalizedTick]] = []
        rejected_ticks: list[tuple[NormalizedTick, str]] = []
        for idx, tick in enumerate(buffered_ticks):
            t_cid, t_live, ts_sec, _, _, err = _validate_tick(tick, now_utc=eff_now)
            if err is not None:
                rejected_ticks.append((tick, err))
                continue
            if t_cid != cid or t_live != eff_live or ts_sec is None:
                continue
            bucket_ts = bucket_open_utc(ts_sec, tf)
            if auth_cutoff is not None and bucket_ts <= auth_cutoff:
                continue
            if m1_rest_closed is not None and bucket_open_utc(ts_sec, "1m") <= m1_rest_closed:
                continue
            eligible_ticks.append((float(tick.timestamp_utc_sec), idx, tick))

        eligible_ticks.sort(key=lambda item: (item[0], item[1]))

        temp_agg = BarAggregator(
            timeframes=(tf,),
            late_tick_grace_sec=self._late_tick_grace_sec,
        )
        if auth_cutoff is not None:
            temp_agg.set_last_closed_time(cid, eff_live, tf, auth_cutoff)
        if (
            self._late_tick_grace_sec > 0
            and pre_grace is not None
            and (auth_cutoff is None or pre_grace.bar.time > auth_cutoff)
        ):
            temp_agg._grace_open_bars[stream_key] = pre_grace
        pre_open = self._open_bars.get(stream_key)
        if pre_open is not None and (auth_cutoff is None or pre_open.time > auth_cutoff):
            temp_agg._open_bars[stream_key] = pre_open
            if stream_key in self._open_bar_ts_bounds:
                temp_agg._open_bar_ts_bounds[stream_key] = self._open_bar_ts_bounds[stream_key]
            if stream_key in self._incomplete_open_bars:
                temp_agg._incomplete_open_bars.add(stream_key)
        if self._late_tick_grace_sec > 0 and pre_future:
            retained_futures = {
                b_time: state
                for b_time, state in pre_future.items()
                if auth_cutoff is None or b_time > auth_cutoff
            }
            if retained_futures:
                temp_agg._pending_future_bars[stream_key] = retained_futures

        tick_closed_bars: dict[int, OHLCVBar] = {}
        stale_unconfirmed_times: set[int] = set()
        for _, _, tick in eligible_ticks:
            res = temp_agg.process_tick(tick, now_utc=eff_now, root_symbol=eff_root)
            if not res.accepted:
                rejected_ticks.append((tick, res.reason or "Rejected buffered tick"))
                continue
            for evt in res.events:
                if evt.bar.is_closed:
                    tick_closed_bars[evt.bar.time] = evt.bar
            for _s_tf, s_time in res.stale_local_buckets:
                if s_time not in closed_by_time:
                    stale_unconfirmed_times.add(s_time)

        for flushed_evt in temp_agg.flush_closed_bars(
            eff_now, contract_id=cid, live_mode=eff_live
        ):
            tick_closed_bars[flushed_evt.bar.time] = flushed_evt.bar

        discarded_times = {d_t for _, _, _, d_t in temp_agg._discarded_incomplete_bars}
        for unconfirmed_time in sorted(
            set(tick_closed_bars) | stale_unconfirmed_times | discarded_times
        ):
            if unconfirmed_time not in closed_by_time:
                self._discarded_incomplete_bars.append((cid, eff_live, tf, unconfirmed_time))

        # Only authoritative historical closed bars close gaps and advance watermarks (PASS2-001).
        merged_closed: dict[int, OHLCVBar] = dict(closed_by_time)
        closed_events = tuple(
            AggregatedBarEvent(
                contract_id=cid,
                live_mode=eff_live,
                timeframe=tf,
                bar=merged_closed[t],
                is_recovered_historical=True,
                root_symbol=eff_root,
            )
            for t in sorted(merged_closed)
        )

        # Prune pending incomplete markers already confirmed closed by REST history.
        pending_set = self._incomplete_open_buckets.get(stream_key)
        if pending_set is not None and latest_hist_closed is not None:
            confirmed = {b for b in pending_set if b <= latest_hist_closed}
            if confirmed:
                pending_set.difference_update(confirmed)
            if not pending_set:
                self._incomplete_open_buckets.pop(stream_key, None)
                pending_set = None

        if self._late_tick_grace_sec > 0:
            rebuilt_grace = temp_agg._grace_open_bars.get(stream_key)
            if (
                rebuilt_grace is not None
                and (auth_cutoff is None or rebuilt_grace.bar.time > auth_cutoff)
                and eff_now < self._bar_deadline_utc(rebuilt_grace.bar.time, tf, eff_root)
            ):
                if mark_open_incomplete:
                    rebuilt_grace.incomplete = True
                if pending_set is not None and rebuilt_grace.bar.time in pending_set:
                    rebuilt_grace.incomplete = True
                    pending_set.discard(rebuilt_grace.bar.time)
                    if not pending_set:
                        self._incomplete_open_buckets.pop(stream_key, None)
                        pending_set = None
                self._grace_open_bars[stream_key] = rebuilt_grace
            rebuilt_futures = temp_agg._pending_future_bars.get(stream_key)
            if rebuilt_futures:
                copied_futures = {
                    b_ts: st
                    for b_ts, st in rebuilt_futures.items()
                    if auth_cutoff is None or b_ts > auth_cutoff
                }
                if copied_futures:
                    self._pending_future_bars[stream_key] = copied_futures

        rebuilt_open = temp_agg.get_open_bar(cid, eff_live, tf)
        open_event: AggregatedBarEvent | None = None
        if rebuilt_open is not None:
            self._open_bars[stream_key] = rebuilt_open
            if stream_key in temp_agg._open_bar_ts_bounds:
                self._open_bar_ts_bounds[stream_key] = temp_agg._open_bar_ts_bounds[stream_key]
            else:
                self._open_bar_ts_bounds[stream_key] = (
                    float(rebuilt_open.time),
                    float(rebuilt_open.time),
                )
            if pending_set is not None:
                pending_set.discard(rebuilt_open.time)
                if not pending_set:
                    self._incomplete_open_buckets.pop(stream_key, None)
            if mark_open_incomplete or stream_key in temp_agg._incomplete_open_bars:
                self._incomplete_open_bars.add(stream_key)
            else:
                self._incomplete_open_bars.discard(stream_key)
            open_event = AggregatedBarEvent(
                contract_id=cid,
                live_mode=eff_live,
                timeframe=tf,
                bar=rebuilt_open,
                is_recovered_historical=False,
                root_symbol=eff_root,
            )
        else:
            self._open_bars.pop(stream_key, None)
            self._open_bar_ts_bounds.pop(stream_key, None)
            self._incomplete_open_bars.discard(stream_key)
            recon_bucket = bucket_open_utc(eff_now, tf)
            if mark_open_incomplete:
                self._incomplete_open_buckets.setdefault(stream_key, set()).add(recon_bucket)
            else:
                pending_set = self._incomplete_open_buckets.get(stream_key)
                if pending_set is not None:
                    pending_set.discard(recon_bucket)
                    if not pending_set:
                        self._incomplete_open_buckets.pop(stream_key, None)

        final_last_closed = max(
            (t for t in (*merged_closed.keys(), prev_closed) if t is not None),
            default=None,
        )
        if final_last_closed is not None:
            self._last_closed_times[stream_key] = final_last_closed
        prev_rest = self._rest_authoritative_closed_times.get(stream_key)
        rest_last_closed = max(
            (t for t in (*merged_closed.keys(), prev_rest) if t is not None),
            default=None,
        )
        if rest_last_closed is not None:
            self._rest_authoritative_closed_times[stream_key] = rest_last_closed

        return ReconciliationResult(
            contract_id=cid,
            live_mode=eff_live,
            timeframe=tf,
            closed_bars=closed_events,
            open_bar=open_event,
            last_closed_bar_time=final_last_closed,
            rejected_ticks=tuple(rejected_ticks),
        )

    def _restore_htf_staged_state(
        self,
        *,
        stream_key: StreamKey,
        tf: str,
        eff_now: int,
        eff_root: str | None,
        pre_grace: _PendingBarState | None,
        pre_future: dict[int, _PendingBarState] | None,
        closed_times: set[int],
        rejected_times: set[int],
        last_closed: int | None,
        open_bar_time: int | None,
        incomplete_buckets: Collection[int] = (),
    ) -> None:
        """Restore unexpired pre-reconcile HTF grace/future bars when not superseded."""
        if (
            pre_grace is not None
            and self._late_tick_grace_sec > 0
            and eff_now < self._bar_deadline_utc(pre_grace.bar.time, tf, eff_root)
            and pre_grace.bar.time not in closed_times
            and pre_grace.bar.time not in rejected_times
            and (last_closed is None or pre_grace.bar.time > last_closed)
            and (open_bar_time is None or open_bar_time > pre_grace.bar.time)
        ):
            if pre_grace.bar.time in incomplete_buckets:
                pre_grace.incomplete = True
            self._grace_open_bars[stream_key] = pre_grace
        if pre_future and self._late_tick_grace_sec > 0 and not rejected_times:
            restored_grace = self._grace_open_bars.get(stream_key)
            min_allowed = max(
                (
                    t
                    for t in (
                        last_closed,
                        open_bar_time,
                        restored_grace.bar.time if restored_grace is not None else None,
                    )
                    if t is not None
                ),
                default=None,
            )
            retained_futures = {
                b_ts: f_state
                for b_ts, f_state in pre_future.items()
                if (min_allowed is None or b_ts > min_allowed)
                and eff_now < self._bar_deadline_utc(b_ts, tf, eff_root)
            }
            if retained_futures:
                self._pending_future_bars[stream_key] = retained_futures

    def reconcile_from_1m_bars(
        self,
        *,
        contract_id: str,
        live_mode: bool,
        timeframe: str,
        closed_1m_bars: Sequence[OHLCVBar],
        open_1m_bar: OHLCVBar | None = None,
        now_utc: int | None = None,
        root_symbol: str | None = None,
        covered_start_utc: int | None = None,
        mark_open_incomplete: bool = False,
        excused_1m_gap_spans: Sequence[tuple[int, int]] = (),
    ) -> ReconciliationResult:
        """Deterministically rebuild a higher timeframe from recovered 1m closed + open bars."""
        cid = _normalize_contract_id(contract_id)
        tf = normalize_timeframe(timeframe)
        if tf == "1m":
            raise ValueError("reconcile_from_1m_bars is for higher timeframes than 1m")
        eff_live = bool(live_mode)
        eff_now = now_utc if now_utc is not None else _utc_now_sec()
        eff_root = self._resolve_root(cid, eff_live, root_symbol)
        stream_key = (cid, eff_live, tf)
        pre_grace = self._grace_open_bars.pop(stream_key, None)
        pre_future = self._pending_future_bars.pop(stream_key, None)

        prev_closed = self._last_closed_times.get(stream_key)
        pre_open = self._open_bars.get(stream_key)

        dedup_1m: dict[int, OHLCVBar] = {}
        for bar in closed_1m_bars:
            if not isinstance(bar, OHLCVBar) or not bar.is_closed:
                continue
            if not is_market_open(bar.time, root_symbol=eff_root):
                continue
            dedup_1m[bar.time] = bar
        if (
            open_1m_bar is not None
            and open_1m_bar.time not in dedup_1m
            and is_market_open(open_1m_bar.time, root_symbol=eff_root)
        ):
            dedup_1m[open_1m_bar.time] = open_1m_bar

        if not dedup_1m:
            empty_rejected = _collect_empty_elapsed_htf_buckets(
                covered_start_utc=covered_start_utc,
                timeframe=tf,
                eff_now=eff_now,
                root_symbol=eff_root,
                present_buckets=(),
                late_tick_grace_sec=self._late_tick_grace_sec,
            )
            current_htf_open = bucket_open_utc(eff_now, tf)
            key_1m = (cid, eff_live, "1m")
            open_1m_cur = self._open_bars.get(key_1m)
            htf_incomplete_buckets: set[int] = {
                bucket_open_utc(m_ts, tf)
                for m_ts in (self._incomplete_open_buckets.get(key_1m) or ())
            }
            if key_1m in self._incomplete_open_bars and open_1m_cur is not None:
                htf_incomplete_buckets.add(bucket_open_utc(open_1m_cur.time, tf))
            grace_1m_cur = self._grace_open_bars.get(key_1m)
            if grace_1m_cur is not None and grace_1m_cur.incomplete:
                htf_incomplete_buckets.add(bucket_open_utc(grace_1m_cur.bar.time, tf))
            future_1m_cur = self._pending_future_bars.get(key_1m)
            if future_1m_cur:
                for f_state in future_1m_cur.values():
                    if f_state.incomplete:
                        htf_incomplete_buckets.add(bucket_open_utc(f_state.bar.time, tf))
            if mark_open_incomplete:
                htf_incomplete_buckets.add(current_htf_open)
            for htf_bucket in htf_incomplete_buckets:
                if (
                    pre_open is not None
                    and pre_open.time == htf_bucket
                    and pre_open.time >= current_htf_open
                ):
                    self._incomplete_open_bars.add(stream_key)
                else:
                    self._incomplete_open_buckets.setdefault(stream_key, set()).add(htf_bucket)

            if pre_open is not None and pre_open.time < current_htf_open:
                self._open_bars.pop(stream_key, None)
                self._open_bar_ts_bounds.pop(stream_key, None)
                self._incomplete_open_bars.discard(stream_key)
                if prev_closed is None or pre_open.time > prev_closed:
                    self._discarded_incomplete_bars.append((cid, eff_live, tf, pre_open.time))
                return ReconciliationResult(
                    contract_id=cid,
                    live_mode=eff_live,
                    timeframe=tf,
                    closed_bars=(),
                    open_bar=None,
                    last_closed_bar_time=prev_closed,
                    rejected_bars=tuple(empty_rejected),
                )

            if pre_open is not None and (prev_closed is None or pre_open.time > prev_closed):
                self._restore_htf_staged_state(
                    stream_key=stream_key,
                    tf=tf,
                    eff_now=eff_now,
                    eff_root=eff_root,
                    pre_grace=pre_grace,
                    pre_future=pre_future,
                    closed_times=set(),
                    rejected_times={r[0] for r in empty_rejected},
                    last_closed=prev_closed,
                    open_bar_time=pre_open.time,
                    incomplete_buckets=htf_incomplete_buckets,
                )
                open_event = AggregatedBarEvent(
                    contract_id=cid,
                    live_mode=eff_live,
                    timeframe=tf,
                    bar=pre_open,
                    is_recovered_historical=False,
                    root_symbol=eff_root,
                )
                return ReconciliationResult(
                    contract_id=cid,
                    live_mode=eff_live,
                    timeframe=tf,
                    closed_bars=(),
                    open_bar=open_event,
                    last_closed_bar_time=prev_closed,
                    rejected_bars=tuple(empty_rejected),
                )
            self._restore_htf_staged_state(
                stream_key=stream_key,
                tf=tf,
                eff_now=eff_now,
                eff_root=eff_root,
                pre_grace=pre_grace,
                pre_future=pre_future,
                closed_times=set(),
                rejected_times={r[0] for r in empty_rejected},
                last_closed=prev_closed,
                open_bar_time=None,
                incomplete_buckets=htf_incomplete_buckets,
            )
            return ReconciliationResult(
                contract_id=cid,
                live_mode=eff_live,
                timeframe=tf,
                closed_bars=(),
                open_bar=None,
                last_closed_bar_time=prev_closed,
                rejected_bars=tuple(empty_rejected),
            )

        grouped: dict[int, list[OHLCVBar]] = {}
        for bar_time in sorted(dedup_1m):
            bar = dedup_1m[bar_time]
            htf_open = bucket_open_utc(bar.time, tf)
            grouped.setdefault(htf_open, []).append(bar)

        current_htf_open = bucket_open_utc(eff_now, tf)
        closed_1m_end = latest_closed_bucket_end_utc(eff_now, "1m", root_symbol=eff_root)
        closed_events: list[AggregatedBarEvent] = []
        rejected_bars: list[tuple[int, str, str]] = _collect_empty_elapsed_htf_buckets(
            covered_start_utc=covered_start_utc,
            timeframe=tf,
            eff_now=eff_now,
            root_symbol=eff_root,
            present_buckets=grouped,
            late_tick_grace_sec=self._late_tick_grace_sec,
        )
        latest_open_bar: OHLCVBar | None = None
        latest_open_incomplete = False

        for htf_open in sorted(grouped):
            members = grouped[htf_open]
            _, htf_end = bucket_bounds(htf_open, tf, root_symbol=eff_root)
            expected_1m_count = max(1, (htf_end - htf_open) // 60)
            all_inputs_closed = all(b.is_closed for b in members)
            bucket_elapsed = self._is_bucket_due(htf_open, tf, eff_now, eff_root)
            covered_ok = covered_start_utc is None or covered_start_utc <= htf_open
            full_1m_coverage = (
                covered_ok
                and len(members) == expected_1m_count
                and all(
                    b.time == htf_open + (idx * 60)
                    for idx, b in enumerate(members)
                )
            )
            bar_closed = all_inputs_closed and bucket_elapsed and full_1m_coverage

            # Never finalize or publish an elapsed bucket with incomplete 1m source bars.
            if bucket_elapsed and not bar_closed:
                if covered_ok:
                    rejected_bars.append(
                        (
                            htf_open,
                            "incomplete_htf_source_bars",
                            (
                                f"Missing 1m source bars for elapsed {tf} bucket "
                                f"{htf_open} (have {len(members)}/{expected_1m_count})"
                            ),
                        )
                    )
                continue

            candidate = {
                "time": htf_open,
                "open": members[0].open,
                "high": max(b.high for b in members),
                "low": min(b.low for b in members),
                "close": members[-1].close,
                "volume": sum(b.volume for b in members),
                "is_closed": bar_closed,
            }
            val = validate_ohlcv_bar(
                candidate,
                is_closed=bar_closed,
                now_utc=max(eff_now, htf_open),
            )
            if not val.is_valid or val.bar is None:
                rejected_bars.append(
                    (
                        htf_open,
                        val.issue_code or "invalid_ohlcv",
                        val.issue_detail or f"Invalid aggregated {tf} bar",
                    )
                )
                if htf_open >= current_htf_open:
                    self._incomplete_open_buckets.setdefault(stream_key, set()).add(htf_open)
                continue
            if bar_closed:
                closed_events.append(
                    AggregatedBarEvent(
                        contract_id=cid,
                        live_mode=eff_live,
                        timeframe=tf,
                        bar=val.bar,
                        is_recovered_historical=True,
                        root_symbol=eff_root,
                    )
                )
            elif htf_open >= current_htf_open:
                expected_closed_end = min(htf_end, closed_1m_end)
                expected_closed_count = max(0, (expected_closed_end - htf_open) // 60)
                closed_times = {b.time for b in members if b.is_closed}
                all_elapsed_1m_present = (
                    all(
                        ts_min in closed_times
                        or any(g_s <= ts_min < g_e for g_s, g_e in excused_1m_gap_spans)
                        for ts_min in (
                            htf_open + (idx * 60) for idx in range(expected_closed_count)
                        )
                    )
                    if expected_closed_count > 0
                    else (members[0].time == htf_open)
                )
                latest_open_bar = val.bar
                m1_key = (cid, eff_live, "1m")
                m1_pending_incomplete = self._incomplete_open_buckets.get(m1_key) or set()
                grace_1m_cur = self._grace_open_bars.get(m1_key)
                future_1m_cur = self._pending_future_bars.get(m1_key) or {}
                open_1m_incomplete = (
                    (
                        open_1m_bar is not None
                        and any(b.time == open_1m_bar.time for b in members)
                        and m1_key in self._incomplete_open_bars
                    )
                    or (
                        grace_1m_cur is not None
                        and grace_1m_cur.incomplete
                        and htf_open <= grace_1m_cur.bar.time < htf_end
                    )
                    or any(
                        f_state.incomplete and htf_open <= f_state.bar.time < htf_end
                        for f_state in future_1m_cur.values()
                    )
                    or any(
                        htf_open <= pending_1m < htf_end
                        for pending_1m in m1_pending_incomplete
                    )
                )
                latest_open_incomplete = (
                    not (covered_ok and all_elapsed_1m_present) or open_1m_incomplete
                )

        open_event: AggregatedBarEvent | None = None
        if latest_open_bar is not None:
            self._open_bars[stream_key] = latest_open_bar
            open_1m_bounds = self._open_bar_ts_bounds.get((cid, eff_live, "1m"))
            open_members = grouped.get(latest_open_bar.time, ())
            closed_member_times = [b.time for b in open_members if b.is_closed]
            earliest_ts = float(latest_open_bar.time)
            max_closed_1m_end = max(
                (float(b.time + 59) for b in open_members if b.is_closed),
                default=float(latest_open_bar.time),
            )
            if open_1m_bounds is not None and open_1m_bar is not None:
                if not closed_member_times or open_1m_bar.time <= min(closed_member_times):
                    earliest_ts = open_1m_bounds[0]
                last_ts = max(max_closed_1m_end, open_1m_bounds[1])
            else:
                last_ts = max_closed_1m_end
            self._open_bar_ts_bounds[stream_key] = (earliest_ts, last_ts)
            if latest_open_incomplete:
                self._incomplete_open_bars.add(stream_key)
            else:
                self._incomplete_open_bars.discard(stream_key)
            open_event = AggregatedBarEvent(
                contract_id=cid,
                live_mode=eff_live,
                timeframe=tf,
                bar=latest_open_bar,
                is_recovered_historical=False,
                root_symbol=eff_root,
            )
        else:
            self._open_bars.pop(stream_key, None)
            self._open_bar_ts_bounds.pop(stream_key, None)
            self._incomplete_open_bars.discard(stream_key)
            m1_pending = self._incomplete_open_buckets.get((cid, eff_live, "1m")) or set()
            current_htf_start, current_htf_end = bucket_bounds(
                current_htf_open, tf, root_symbol=eff_root
            )
            if any(current_htf_start <= p < current_htf_end for p in m1_pending):
                self._incomplete_open_buckets.setdefault(stream_key, set()).add(current_htf_open)

        rejected_bars.sort(key=lambda item: item[0])
        earliest_rejected = min((r[0] for r in rejected_bars), default=None)
        contiguous_closed = [
            e.bar.time
            for e in closed_events
            if earliest_rejected is None or e.bar.time < earliest_rejected
        ]
        final_last_closed = max(
            (t for t in (*contiguous_closed, prev_closed) if t is not None),
            default=None,
        )
        if final_last_closed is not None:
            self._last_closed_times[stream_key] = final_last_closed
        prev_rest = self._rest_authoritative_closed_times.get(stream_key)
        rest_last_closed = max(
            (t for t in (*contiguous_closed, prev_rest) if t is not None),
            default=None,
        )
        if rest_last_closed is not None:
            self._rest_authoritative_closed_times[stream_key] = rest_last_closed

        self._restore_htf_staged_state(
            stream_key=stream_key,
            tf=tf,
            eff_now=eff_now,
            eff_root=eff_root,
            pre_grace=pre_grace,
            pre_future=pre_future,
            closed_times={e.bar.time for e in closed_events},
            rejected_times={r[0] for r in rejected_bars},
            last_closed=final_last_closed,
            open_bar_time=latest_open_bar.time if latest_open_bar is not None else None,
        )

        return ReconciliationResult(
            contract_id=cid,
            live_mode=eff_live,
            timeframe=tf,
            closed_bars=tuple(closed_events),
            open_bar=open_event,
            last_closed_bar_time=final_last_closed,
            rejected_bars=tuple(rejected_bars),
        )
