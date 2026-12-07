"""Causal same-time Panama rollover ledger and invertible continuous series builder (WP2B, F08, V05)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_rollover_to_catalog,
    seed_contract_lifecycle,
)
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json

ensure_backend_engine_on_path()

from app.engine.instruments import get_instrument_spec  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    normalize_timeframe,
    timeframe_seconds,
)

VALID_MISSING_OVERLAP_POLICIES = frozenset({"INELIGIBLE", "RAW_CONTRACT_RESET"})
VALID_ROLL_STATUSES = frozenset({"COMMITTED", "INELIGIBLE", "RAW_CONTRACT_RESET"})
DEFAULT_POLICY_VERSION = "panama_same_time_v1"
DEFAULT_PRE_ROLL_BUFFER_SEC = 86400  # 24h versioned research policy
INVERTIBILITY_TOLERANCE = 1e-9


class RolloverError(RuntimeError):
    """Raised when rollover calculation or continuous series construction violates WP2B invariants."""


@dataclass(frozen=True)
class TimestampedBar:
    """Closed OHLCV bar paired with explicit causal ``bar_close_utc`` and ``source_available_at_utc``."""

    bar: OHLCVBar
    bar_close_utc: int
    source_available_at_utc: int

    @property
    def time(self) -> int:
        return self.bar.time

    @property
    def open(self) -> float:
        return self.bar.open

    @property
    def high(self) -> float:
        return self.bar.high

    @property
    def low(self) -> float:
        return self.bar.low

    @property
    def close(self) -> float:
        return self.bar.close

    @property
    def volume(self) -> float:
        return self.bar.volume

    @property
    def is_closed(self) -> bool:
        return self.bar.is_closed

    def is_causally_available(self, decision_utc: int) -> bool:
        """Return True iff bar is closed and BOTH bar_close_utc and source_available_at_utc <= decision_utc."""
        return (
            self.bar.is_closed
            and self.bar_close_utc <= decision_utc
            and self.source_available_at_utc <= decision_utc
        )


def make_timestamped_bar(
    bar: OHLCVBar,
    *,
    timeframe: str,
    source_available_at_utc: int | None = None,
) -> TimestampedBar:
    """Helper constructing a ``TimestampedBar`` with ``bar_close_utc = bar.time + timeframe_seconds``."""
    tf_sec = timeframe_seconds(timeframe)
    close_utc = int(bar.time) + tf_sec
    avail_utc = close_utc if source_available_at_utc is None else int(source_available_at_utc)
    return TimestampedBar(
        bar=bar,
        bar_close_utc=close_utc,
        source_available_at_utc=avail_utc,
    )


@dataclass(frozen=True)
class RollPolicy:
    """Versioned WP2B rollover policy."""

    policy_version: str = DEFAULT_POLICY_VERSION
    missing_overlap_policy: str = "INELIGIBLE"
    pre_roll_buffer_sec: int = DEFAULT_PRE_ROLL_BUFFER_SEC
    min_overlap_volume: float = 0.0

    def __post_init__(self) -> None:
        if self.missing_overlap_policy not in VALID_MISSING_OVERLAP_POLICIES:
            raise RolloverError(
                f"Unsupported missing_overlap_policy {self.missing_overlap_policy!r}; "
                f"expected one of {sorted(VALID_MISSING_OVERLAP_POLICIES)}"
            )
        if self.pre_roll_buffer_sec < 0:
            raise RolloverError("pre_roll_buffer_sec must be >= 0")
        if self.min_overlap_volume < 0:
            raise RolloverError("min_overlap_volume must be >= 0")


@dataclass(frozen=True)
class RolloverDecision:
    """Immutable append-only row in ``contract_rollover_ledger``."""

    provider: str
    live_mode: bool
    root_symbol: str
    timeframe: str
    source_kind: str
    roll_seq: int
    revision_seq: int
    old_contract_id: str
    new_contract_id: str
    roll_decision_utc: int
    ledger_available_at_utc: int
    overlap_bar_time_utc: int | None
    overlap_bar_close_utc: int | None
    old_source_available_at_utc: int | None
    new_source_available_at_utc: int | None
    close_old: float | None
    close_new: float | None
    basis: float | None
    roll_status: str
    missing_overlap_policy: str
    policy_version: str
    pre_roll_buffer_sec: int
    reason: str

    def to_record(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ContinuousBar:
    """One bar in a causal same-time Panama continuous series with invertible raw mapping."""

    time: int
    bar_close_utc: int
    source_available_at_utc: int
    contract_id: str
    segment_id: int
    is_segment_reset: bool
    eligibility_status: str
    raw_open: float
    raw_high: float
    raw_low: float
    raw_close: float
    volume: float
    cumulative_offset: float | None
    adj_open: float | None
    adj_high: float | None
    adj_low: float | None
    adj_close: float | None


@dataclass(frozen=True)
class ContinuousSeriesResult:
    """Causal continuous series built strictly as of ``as_of_utc``."""

    root_symbol: str
    timeframe: str
    as_of_utc: int
    active_contract_id: str
    applied_rolls: tuple[RolloverDecision, ...]
    bars: tuple[ContinuousBar, ...]


def invert_adjusted_price(adjusted_price: float, cumulative_offset: float) -> float:
    """Recover exact raw contract price before tick rounding: ``raw_price = adjusted_price - cumulative_offset``."""
    return float(adjusted_price) - float(cumulative_offset)


def compute_same_time_rollover(
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
    root_symbol: str,
    timeframe: str,
    source_kind: str = "native",
    roll_seq: int,
    revision_seq: int = 1,
    old_contract_id: str,
    new_contract_id: str,
    old_bars: Sequence[TimestampedBar],
    new_bars: Sequence[TimestampedBar],
    roll_decision_utc: int,
    ledger_available_at_utc: int | None = None,
    policy: RollPolicy | None = None,
    reason: str = "Scheduled causal same-time Panama rollover",
) -> RolloverDecision:
    """Estimate additive Panama basis ``close_new(t*) - close_old(t*)`` at latest causal overlap ``t*``."""
    eff_policy = policy if policy is not None else RollPolicy()
    norm_root = get_instrument_spec(root_symbol).root_symbol
    norm_tf = normalize_timeframe(timeframe)
    norm_provider = provider.strip().lower()
    norm_old = old_contract_id.strip().upper()
    norm_new = new_contract_id.strip().upper()
    if norm_old == norm_new:
        raise RolloverError(f"old_contract_id and new_contract_id must differ: {norm_old}")
    if roll_seq < 1 or revision_seq < 1:
        raise RolloverError("roll_seq and revision_seq must be >= 1")
    eff_ledger_avail = (
        int(roll_decision_utc) if ledger_available_at_utc is None else int(ledger_available_at_utc)
    )
    if eff_ledger_avail < int(roll_decision_utc):
        raise RolloverError(
            "ledger_available_at_utc cannot precede roll_decision_utc "
            f"({eff_ledger_avail} < {roll_decision_utc})"
        )

    old_by_time: dict[int, TimestampedBar] = {
        b.time: b
        for b in old_bars
        if b.is_causally_available(roll_decision_utc) and b.volume >= eff_policy.min_overlap_volume
    }
    new_by_time: dict[int, TimestampedBar] = {
        b.time: b
        for b in new_bars
        if b.is_causally_available(roll_decision_utc) and b.volume >= eff_policy.min_overlap_volume
    }

    common_times = sorted(set(old_by_time.keys()) & set(new_by_time.keys()))
    if not common_times:
        if eff_policy.missing_overlap_policy == "RAW_CONTRACT_RESET":
            return RolloverDecision(
                provider=norm_provider,
                live_mode=bool(live_mode),
                root_symbol=norm_root,
                timeframe=norm_tf,
                source_kind=source_kind,
                roll_seq=int(roll_seq),
                revision_seq=int(revision_seq),
                old_contract_id=norm_old,
                new_contract_id=norm_new,
                roll_decision_utc=int(roll_decision_utc),
                ledger_available_at_utc=eff_ledger_avail,
                overlap_bar_time_utc=None,
                overlap_bar_close_utc=None,
                old_source_available_at_utc=None,
                new_source_available_at_utc=None,
                close_old=None,
                close_new=None,
                basis=0.0,
                roll_status="RAW_CONTRACT_RESET",
                missing_overlap_policy=eff_policy.missing_overlap_policy,
                policy_version=eff_policy.policy_version,
                pre_roll_buffer_sec=eff_policy.pre_roll_buffer_sec,
                reason=f"{reason.strip()} [fallback=RAW_CONTRACT_RESET: no causal overlap bar]",
            )
        return RolloverDecision(
            provider=norm_provider,
            live_mode=bool(live_mode),
            root_symbol=norm_root,
            timeframe=norm_tf,
            source_kind=source_kind,
            roll_seq=int(roll_seq),
            revision_seq=int(revision_seq),
            old_contract_id=norm_old,
            new_contract_id=norm_new,
            roll_decision_utc=int(roll_decision_utc),
            ledger_available_at_utc=eff_ledger_avail,
            overlap_bar_time_utc=None,
            overlap_bar_close_utc=None,
            old_source_available_at_utc=None,
            new_source_available_at_utc=None,
            close_old=None,
            close_new=None,
            basis=None,
            roll_status="INELIGIBLE",
            missing_overlap_policy=eff_policy.missing_overlap_policy,
            policy_version=eff_policy.policy_version,
            pre_roll_buffer_sec=eff_policy.pre_roll_buffer_sec,
            reason=f"{reason.strip()} [fail-closed=INELIGIBLE: no causal overlap bar]",
        )

    t_star = common_times[-1]
    old_b = old_by_time[t_star]
    new_b = new_by_time[t_star]
    basis = float(new_b.close) - float(old_b.close)

    return RolloverDecision(
        provider=norm_provider,
        live_mode=bool(live_mode),
        root_symbol=norm_root,
        timeframe=norm_tf,
        source_kind=source_kind,
        roll_seq=int(roll_seq),
        revision_seq=int(revision_seq),
        old_contract_id=norm_old,
        new_contract_id=norm_new,
        roll_decision_utc=int(roll_decision_utc),
        ledger_available_at_utc=eff_ledger_avail,
        overlap_bar_time_utc=int(t_star),
        overlap_bar_close_utc=max(int(old_b.bar_close_utc), int(new_b.bar_close_utc)),
        old_source_available_at_utc=int(old_b.source_available_at_utc),
        new_source_available_at_utc=int(new_b.source_available_at_utc),
        close_old=float(old_b.close),
        close_new=float(new_b.close),
        basis=basis,
        roll_status="COMMITTED",
        missing_overlap_policy=eff_policy.missing_overlap_policy,
        policy_version=eff_policy.policy_version,
        pre_roll_buffer_sec=eff_policy.pre_roll_buffer_sec,
        reason=reason.strip(),
    )


def record_rollover_decision(config: ArchiveConfig, decision: RolloverDecision) -> Path:
    """Persist an immutable rollover ledger record to JSON and project into DuckDB."""
    mode_label = "live" if decision.live_mode else "sim"
    rec_dir = (
        config.rollovers_dir
        / decision.provider
        / mode_label
        / decision.root_symbol
        / decision.timeframe
        / decision.source_kind
    )
    rec_path = rec_dir / f"roll_{decision.roll_seq:04d}_rev_{decision.revision_seq:04d}.json"
    payload = {
        "schema_version": "bt7h.rollover_ledger.v1",
        "recorded_at_utc": int(datetime.now(UTC).timestamp()),
        **decision.to_record(),
    }

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        if rec_path.is_file():
            raise RolloverError(
                f"Immutable rollover record already exists: {rec_path}; "
                "emit a higher revision_seq instead of mutating history."
            )
        _atomic_write_json(rec_path, payload)

        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            seed_contract_lifecycle(conn)
            project_rollover_to_catalog(conn, payload)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()
    return rec_path


def query_rollover_ledger_as_of(
    decisions: Sequence[RolloverDecision],
    *,
    root_symbol: str,
    timeframe: str,
    as_of_utc: int,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
) -> tuple[RolloverDecision, ...]:
    """Select the latest causal revision per ``roll_seq`` visible at ``as_of_utc``."""
    norm_root = get_instrument_spec(root_symbol).root_symbol
    norm_tf = normalize_timeframe(timeframe)
    norm_provider = provider.strip().lower()

    latest_by_seq: dict[int, RolloverDecision] = {}
    for dec in decisions:
        if (
            dec.provider != norm_provider
            or bool(dec.live_mode) != bool(live_mode)
            or dec.root_symbol != norm_root
            or dec.timeframe != norm_tf
            or dec.source_kind != source_kind
        ):
            continue
        if dec.roll_decision_utc > as_of_utc or dec.ledger_available_at_utc > as_of_utc:
            continue
        prev = latest_by_seq.get(dec.roll_seq)
        if prev is None or dec.revision_seq > prev.revision_seq:
            latest_by_seq[dec.roll_seq] = dec

    return tuple(latest_by_seq[seq] for seq in sorted(latest_by_seq.keys()))


def build_causal_continuous_series(
    *,
    root_symbol: str,
    timeframe: str,
    initial_contract_id: str,
    bars_by_contract: Mapping[str, Sequence[TimestampedBar]],
    roll_decisions: Sequence[RolloverDecision],
    as_of_utc: int,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
) -> ContinuousSeriesResult:
    """Build a strictly causal, invertible Panama continuous series as of ``as_of_utc`` (V05)."""
    norm_root = get_instrument_spec(root_symbol).root_symbol
    norm_tf = normalize_timeframe(timeframe)
    norm_init = initial_contract_id.strip().upper()

    applied = query_rollover_ledger_as_of(
        roll_decisions,
        root_symbol=norm_root,
        timeframe=norm_tf,
        as_of_utc=as_of_utc,
        provider=provider,
        live_mode=live_mode,
        source_kind=source_kind,
    )

    # Validate chain continuity: initial_contract -> roll_1.new -> roll_2.new -> ...
    chain_contracts: list[str] = [norm_init]
    switch_bounds: list[tuple[int, int]] = []
    for dec in applied:
        expected_old = chain_contracts[-1]
        if dec.old_contract_id != expected_old:
            raise RolloverError(
                f"Roll chain mismatch at roll_seq={dec.roll_seq}: "
                f"expected old_contract_id={expected_old}, got {dec.old_contract_id}"
            )
        chain_contracts.append(dec.new_contract_id)
        if dec.overlap_bar_time_utc is not None:
            t_star = int(dec.overlap_bar_time_utc)
            switch_bounds.append((t_star, t_star + 1))
        else:
            d_utc = int(dec.roll_decision_utc)
            switch_bounds.append((d_utc - 1, d_utc))

    # Compute per-segment offset & eligibility walking backward from active front contract.
    n_segments = len(chain_contracts)
    segment_offsets: list[float | None] = [0.0] * n_segments
    segment_eligibility: list[str] = ["ELIGIBLE"] * n_segments
    segment_resets: list[bool] = [False] * n_segments

    running_offset = 0.0
    broken_ineligible = False
    reset_occurred = False
    for idx in range(len(applied) - 1, -1, -1):
        dec = applied[idx]
        if dec.roll_status == "INELIGIBLE":
            broken_ineligible = True
            segment_offsets[idx] = None
            segment_eligibility[idx] = "INELIGIBLE_MISSING_OVERLAP"
        elif dec.roll_status == "RAW_CONTRACT_RESET":
            segment_resets[idx + 1] = True
            reset_occurred = True
            if broken_ineligible:
                segment_offsets[idx] = None
                segment_eligibility[idx] = "INELIGIBLE_MISSING_OVERLAP"
            else:
                # Raw-contract reset: do not bridge basis across reset; prior segment keeps raw offset 0.0
                running_offset = 0.0
                segment_offsets[idx] = 0.0
                segment_eligibility[idx] = "ELIGIBLE_PRE_RESET_RAW"
        else:
            if broken_ineligible:
                segment_offsets[idx] = None
                segment_eligibility[idx] = "INELIGIBLE_MISSING_OVERLAP"
            elif reset_occurred:
                # Prior to a raw reset, accumulate only up to the reset boundary (independent raw regime)
                running_offset += float(dec.basis if dec.basis is not None else 0.0)
                segment_offsets[idx] = running_offset
                segment_eligibility[idx] = "ELIGIBLE_PRE_RESET_RAW"
            else:
                if dec.basis is None:
                    raise RolloverError(f"COMMITTED roll_seq={dec.roll_seq} missing basis")
                running_offset += float(dec.basis)
                segment_offsets[idx] = running_offset
                segment_eligibility[idx] = "ELIGIBLE"

    continuous_bars: list[ContinuousBar] = []
    for seg_idx, contract_id in enumerate(chain_contracts):
        seg_start_inclusive = switch_bounds[seg_idx - 1][1] if seg_idx > 0 else None
        seg_end_inclusive = switch_bounds[seg_idx][0] if seg_idx < len(switch_bounds) else None

        raw_list = bars_by_contract.get(contract_id, ())
        filtered = [
            tb
            for tb in raw_list
            if tb.is_causally_available(as_of_utc)
            and (seg_start_inclusive is None or tb.time >= seg_start_inclusive)
            and (seg_end_inclusive is None or tb.time <= seg_end_inclusive)
        ]
        filtered.sort(key=lambda b: b.time)

        offset = segment_offsets[seg_idx]
        elig = segment_eligibility[seg_idx]
        is_reset_seg = segment_resets[seg_idx]

        for bar_pos, tb in enumerate(filtered):
            if offset is None:
                adj_o = adj_h = adj_l = adj_c = None
            else:
                adj_o = float(tb.open) + offset
                adj_h = float(tb.high) + offset
                adj_l = float(tb.low) + offset
                adj_c = float(tb.close) + offset
                # Verify exact invertibility before any tick rounding (SPEC §4.2)
                for raw_v, adj_v in (
                    (tb.open, adj_o),
                    (tb.high, adj_h),
                    (tb.low, adj_l),
                    (tb.close, adj_c),
                ):
                    if abs(invert_adjusted_price(adj_v, offset) - float(raw_v)) > INVERTIBILITY_TOLERANCE:
                        raise RolloverError(
                            f"Invertibility check failed for {contract_id} at t={tb.time}"
                        )

            continuous_bars.append(
                ContinuousBar(
                    time=tb.time,
                    bar_close_utc=tb.bar_close_utc,
                    source_available_at_utc=tb.source_available_at_utc,
                    contract_id=contract_id,
                    segment_id=seg_idx,
                    is_segment_reset=(is_reset_seg and bar_pos == 0),
                    eligibility_status=elig,
                    raw_open=float(tb.open),
                    raw_high=float(tb.high),
                    raw_low=float(tb.low),
                    raw_close=float(tb.close),
                    volume=float(tb.volume),
                    cumulative_offset=offset,
                    adj_open=adj_o,
                    adj_high=adj_h,
                    adj_low=adj_l,
                    adj_close=adj_c,
                )
            )

    return ContinuousSeriesResult(
        root_symbol=norm_root,
        timeframe=norm_tf,
        as_of_utc=int(as_of_utc),
        active_contract_id=chain_contracts[-1],
        applied_rolls=applied,
        bars=tuple(continuous_bars),
    )
