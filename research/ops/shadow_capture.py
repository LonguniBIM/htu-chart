"""Deterministic bt7h_v3 shadow-capture engine and crash-safe commit/project/ack protocol.

Implements Packet R1A / Candidate v9 §3.1, §3.3(1)-(2):
- Strict causal contract selection from ``contract_rollover_ledger`` (15m/native).
- Strict 15m bar pre-validation (rejects duplicate timestamps before resampling).
- Complete-bucket derivation of 135m and 405m bars via ``resample_complete_buckets`` with
  zero cross-contract blending and clean warm-up reset on ``RAW_CONTRACT_RESET``.
- Authoritative Smart-6 evaluation using ``app.engine.bt7h_signals`` (FX excludes C4 before
  Unified 1-Claim consumption) and ``compute_canonical_405m_gate_from_bars``.
- Causal contiguous closed-1m prefix adapter preventing lookahead, skipping scheduled Globex
  halts, and resolving terminal-before-gap vs finalized-gap vs pending-horizon outcomes.
- Paired offered opportunity universe across Champion and Challenger with reason-coded ``NO_FILL``
  on Gate rejections.
- Single canonical commit-log authority under ``sim/shadow_commits/<campaign_id>/`` with
  Commit -> Project -> Acknowledge recovery under ``WarehouseWriterLock``.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import math
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq

from research.archive.catalog import (
    ensure_archive_schema,
    list_rollover_ledger,
    open_catalog,
    project_action_outcome_to_catalog,
)
from research.archive.config import (
    ArchiveConfig,
    ensure_backend_engine_on_path,
    load_archive_config,
)
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import (
    _atomic_write_json,
    _compute_shadow_commit_sha256,
    _is_valid_committed_pointer,
    _read_current_pointer,
)
from research.eval.campaign import (
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
    INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
    INSPECTED_OCT_DEC_2026_LABEL,
    INSPECTED_OCT_DEC_2026_START_UTC,
    classify_campaign_window,
)
from research.features.policies import (
    FUT_ROOTS,
    FX_ROOTS,
    POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
    POLICY_ID_CHAL_V3_FX_TM405_ALIGN,
    POLICY_ID_CHAMPION_V3_FUT,
    POLICY_ID_CHAMPION_V3_FX,
    PolicyDefinitionRecord,
    build_v3_policy_records,
)
from research.roll.rollover import RolloverDecision, query_rollover_ledger_as_of
from research.sim.engine import (
    TradeDirection,
    compute_135m_atr_stop_plan,
    compute_causal_sizing_plan,
    simulate_single_action,
)
from research.sim.profiles import (
    AccountCostProfile,
    build_topstep_50k_combine_v2_fx_profile,
    compute_effective_flatten_utc,
    select_target_rr,
)

ensure_backend_engine_on_path()

from app.engine.bt7h import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    BT7HZone,
    eligible_bt7h_break_zones_for_ltf_bar,
    eligible_bt7h_zones_for_ltf_bar,
    step_bt7h_state,
)
from app.engine.bt7h_signals import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    bt7h_claim_group_for_case,
    bt7h_direction_for_case,
    classify_bt7h_135m_break_case,
    classify_bt7h_135m_case,
    compute_bt7h_event_id,
    resample_complete_buckets,
)
from app.engine.indicators import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    TrendMagic405mGate,
    compute_canonical_405m_gate_from_bars,
)
from app.engine.instruments import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    AssetClass,
    get_instrument_spec,
    infer_asset_class,
)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    bucket_bounds,
    is_market_open,
    latest_closed_bucket_end_utc,
)

SHADOW_COMMIT_SCHEMA_VERSION = "bt7h.sim.shadow_commit.v1"
SHADOW_STATE_SCHEMA_VERSION = "bt7h.ops.shadow_capture_state.v1"
SHADOW_CALCULATION_VERSION = "bt7h_v3"
SHADOW_RUN_ID_PREFIX = "shadow_v3"
PROCESSING_DELAY_SEC = 60

EXIT_REASON_GATE_CCI_SPIKE = "GATE_REJECTED_CCI_SPIKE"
EXIT_REASON_GATE_LATE_TREND = "GATE_REJECTED_LATE_TREND"
EXIT_REASON_GATE_COUNTER_TM405 = "GATE_REJECTED_COUNTER_TM405"
EXIT_REASON_MISSING_OPEN_1M = "MISSING_OPEN_SESSION_1M_BAR"
EXIT_REASON_PENDING_HORIZON = "PENDING_HORIZON_INCOMPLETE"

DEGRADED_MISSING_INPUT = "DEGRADED_MISSING_INPUT"
DEGRADED_INELIGIBLE_ROLL = "DEGRADED_INELIGIBLE_ROLL"
DEGRADED_BROKEN_ROLL_CHAIN = "DEGRADED_BROKEN_ROLL_CHAIN"
DEGRADED_DUPLICATE_15M = "DEGRADED_DUPLICATE_15M"
DEGRADED_INVALID_15M = "DEGRADED_INVALID_15M"

PrefixStopCause = Literal["GAP_DETECTED", "HORIZON_REACHED", "COMPLETE_TO_FLATTEN"]
GateAction = Literal["ALLOW", "REJECT", "FAIL_OPEN"]


class ShadowCaptureError(RuntimeError):
    """Base error for deterministic bt7h_v3 shadow capture failures."""


class DuplicateTimestampError(ShadowCaptureError):
    """Raised when archived 15m bars contain duplicate timestamps prior to resampling."""


class ShadowCommitIntegrityError(ShadowCaptureError):
    """Raised when shadow commit log files fail schema, hash, or chain-linkage checks."""


class ShadowCrashError(RuntimeError):
    """Deterministic fault-injection exception for crash-recovery testing."""


@dataclass(frozen=True)
class ContractSegment:
    """Single active raw contract segment with optional reset marker."""

    contract_id: str
    start_utc: int | None
    end_utc: int | None
    is_reset: bool


@dataclass(frozen=True)
class ContractTimeline:
    """Causal active-contract timeline for one root symbol derived from rollover ledger."""

    root_symbol: str
    segments: tuple[ContractSegment, ...]
    reset_boundaries: tuple[int, ...]
    degraded_reason: str | None = None
    degraded_from_utc: int | None = None


@dataclass(frozen=True)
class DerivedRootBars:
    """Validated per-segment 135m and 405m bars derived strictly from single-contract 15m input."""

    root_symbol: str
    segment_bars_135m: tuple[tuple[ContractSegment, tuple[OHLCVBar, ...]], ...]
    segment_bars_405m: tuple[tuple[ContractSegment, tuple[OHLCVBar, ...]], ...]
    degraded_reason: str | None = None
    degraded_from_utc: int | None = None


@dataclass(frozen=True)
class ContiguousPrefixResult:
    """Output of the causal closed-1m contiguous prefix adapter."""

    prefix_bars: tuple[OHLCVBar, ...]
    stop_cause: PrefixStopCause
    first_expected_open_utc: int | None
    first_gap_utc: int | None


@dataclass(frozen=True)
class GateDecision:
    """Outcome of applying canonical 405m Gate precedence rules to a policy & signal."""

    usable: bool
    action: GateAction
    exit_reason: str | None
    gate: TrendMagic405mGate


@dataclass(frozen=True)
class OfferedOpportunity:
    """Shared pre-Gate offered opportunity record paired across Champion and Challenger."""

    opportunity_id: str
    event_id: str
    root_symbol: str
    asset_class: AssetClass
    contract_id: str
    zone_id: str
    zone_kind: Literal["HIGH", "LOW"]
    case_type: str
    direction: TradeDirection
    bar_135m_time_utc: int
    trigger_close_utc: int
    order_eligible_utc: int
    sizing_ref_price: float
    atr5_135m: float
    gate: TrendMagic405mGate
    window_tag: str


@dataclass(frozen=True)
class CampaignCaptureSpec:
    """Static definition mapping a v3 campaign to its roots, champion, and challenger policies."""

    campaign_id: str
    asset_class: AssetClass
    root_symbols: tuple[str, ...]
    champion_policy_id: str
    challenger_policy_id: str


@dataclass(frozen=True)
class CampaignCaptureSummary:
    """Per-campaign shadow-capture result recorded in receipt and state."""

    campaign_id: str
    verified: bool
    status: Literal["COMPLETED", "PARTIAL_DEGRADED", "FAILED", "SKIPPED_NO_OPPORTUNITIES"]
    commit_id: str | None
    revision_seq: int | None
    commit_path: str | None
    offered_count: int
    outcome_row_count: int
    gate_na_fail_open_count: int
    degraded_roots: dict[str, str]


@dataclass(frozen=True)
class ShadowCaptureReport:
    """Aggregate report returned by ``run_shadow_capture``."""

    status: Literal["COMPLETED", "PARTIAL_DEGRADED", "BUSY_LOCK_CONTENTION", "FAILED"]
    generation_id: str | None
    capture_horizon_utc: int | None
    campaigns: dict[str, CampaignCaptureSummary]
    errors: tuple[str, ...] = ()


DEFAULT_V3_CAMPAIGN_SPECS: tuple[CampaignCaptureSpec, ...] = (
    CampaignCaptureSpec(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        asset_class="FUT",
        root_symbols=FUT_ROOTS,
        champion_policy_id=POLICY_ID_CHAMPION_V3_FUT,
        challenger_policy_id=POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
    ),
    CampaignCaptureSpec(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
        asset_class="FX",
        root_symbols=FX_ROOTS,
        champion_policy_id=POLICY_ID_CHAMPION_V3_FX,
        challenger_policy_id=POLICY_ID_CHAL_V3_FX_TM405_ALIGN,
    ),
)


def shadow_commits_dir(config: ArchiveConfig, campaign_id: str) -> Path:
    """Return canonical append-only commit directory for one campaign."""
    return config.sim_dir / "shadow_commits" / campaign_id.strip()


def shadow_state_path(config: ArchiveConfig) -> Path:
    """Return canonical acknowledged watermark state file path."""
    return config.ops_dir / "shadow_capture_state.json"


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _sort_outcomes_key(row: Mapping[str, Any]) -> tuple[str, str, str, float]:
    return (
        str(row["event_id"]),
        str(row["policy_id"]),
        str(row["entry_timeframe"]),
        float(row["rr_target"]),
    )


def validate_15m_bars(
    bars: Sequence[OHLCVBar],
    *,
    root_symbol: str | None,
    horizon_close_utc: int,
) -> tuple[OHLCVBar, ...]:
    """Pre-validate 15m bars strictly before resampling (rejects duplicates, unclosed, bad OHLC)."""
    seen_times: set[int] = set()
    validated: list[OHLCVBar] = []

    for bar in bars:
        if not isinstance(bar, OHLCVBar):
            raise ShadowCaptureError(f"Expected OHLCVBar, got {type(bar).__name__}")
        if isinstance(bar.time, bool) or not isinstance(bar.time, int):
            raise ShadowCaptureError(f"15m bar.time must be int, got {bar.time!r}")
        if bar.time in seen_times:
            raise DuplicateTimestampError(
                f"Duplicate 15m bar timestamp detected for root={root_symbol or 'UNKNOWN'}: "
                f"time={bar.time}"
            )
        seen_times.add(bar.time)

        if not bar.is_closed:
            raise ShadowCaptureError(
                f"Unclosed 15m bar rejected for root={root_symbol or 'UNKNOWN'} time={bar.time}"
            )

        b_open, b_end = bucket_bounds(bar.time, "15m", root_symbol=root_symbol)
        if b_open != bar.time:
            raise ShadowCaptureError(
                f"Misaligned 15m bar time={bar.time} (expected bucket_open={b_open}) "
                f"for root={root_symbol or 'UNKNOWN'}"
            )
        if b_end > horizon_close_utc:
            continue

        o_p = float(bar.open)
        h_p = float(bar.high)
        l_p = float(bar.low)
        c_p = float(bar.close)
        vol = float(bar.volume)
        for fname, val in (("open", o_p), ("high", h_p), ("low", l_p), ("close", c_p)):
            if not math.isfinite(val) or val <= 0.0:
                raise ShadowCaptureError(
                    f"Invalid 15m {fname}={val!r} at time={bar.time} "
                    f"for root={root_symbol or 'UNKNOWN'}"
                )
        if not math.isfinite(vol) or vol < 0.0:
            raise ShadowCaptureError(
                f"Invalid 15m volume={vol!r} at time={bar.time} "
                f"for root={root_symbol or 'UNKNOWN'}"
            )
        if l_p > min(o_p, c_p) or h_p < max(o_p, c_p) or l_p > h_p:
            raise ShadowCaptureError(
                f"Invalid 15m OHLC ordering at time={bar.time} "
                f"(o={o_p}, h={h_p}, l={l_p}, c={c_p}) for root={root_symbol or 'UNKNOWN'}"
            )
        validated.append(bar)

    validated.sort(key=lambda b: b.time)
    return tuple(validated)


def select_causal_contract_segments(
    *,
    root_symbol: str,
    initial_contract_id: str,
    roll_decisions: Sequence[RolloverDecision],
    as_of_utc: int,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
    timeframe: str = "15m",
) -> ContractTimeline:
    """Resolve causal raw-contract segments and fail-closed degradation from rollover ledger."""
    norm_root = get_instrument_spec(root_symbol).root_symbol
    current_contract = initial_contract_id.strip().upper()
    applied = query_rollover_ledger_as_of(
        roll_decisions,
        root_symbol=norm_root,
        timeframe=timeframe,
        as_of_utc=as_of_utc,
        provider=provider,
        live_mode=live_mode,
        source_kind=source_kind,
    )

    segments: list[ContractSegment] = []
    reset_boundaries: list[int] = []
    seg_start: int | None = None
    seg_is_reset = False
    degraded_reason: str | None = None
    degraded_from_utc: int | None = None

    for dec in applied:
        if dec.old_contract_id.strip().upper() != current_contract:
            degraded_reason = DEGRADED_BROKEN_ROLL_CHAIN
            degraded_from_utc = int(dec.roll_decision_utc)
            segments.append(
                ContractSegment(
                    contract_id=current_contract,
                    start_utc=seg_start,
                    end_utc=degraded_from_utc,
                    is_reset=seg_is_reset,
                )
            )
            return ContractTimeline(
                root_symbol=norm_root,
                segments=tuple(segments),
                reset_boundaries=tuple(reset_boundaries),
                degraded_reason=degraded_reason,
                degraded_from_utc=degraded_from_utc,
            )

        status = dec.roll_status.strip().upper()
        if status == "INELIGIBLE":
            degraded_reason = DEGRADED_INELIGIBLE_ROLL
            degraded_from_utc = int(dec.roll_decision_utc)
            segments.append(
                ContractSegment(
                    contract_id=current_contract,
                    start_utc=seg_start,
                    end_utc=degraded_from_utc,
                    is_reset=seg_is_reset,
                )
            )
            return ContractTimeline(
                root_symbol=norm_root,
                segments=tuple(segments),
                reset_boundaries=tuple(reset_boundaries),
                degraded_reason=degraded_reason,
                degraded_from_utc=degraded_from_utc,
            )

        if status in {"COMMITTED", "COMPLETED", "RAW_CONTRACT_RESET"}:
            switch_utc = (
                int(dec.overlap_bar_time_utc) + 1
                if dec.overlap_bar_time_utc is not None
                else int(dec.roll_decision_utc)
            )
            segments.append(
                ContractSegment(
                    contract_id=current_contract,
                    start_utc=seg_start,
                    end_utc=switch_utc,
                    is_reset=seg_is_reset,
                )
            )
            current_contract = dec.new_contract_id.strip().upper()
            seg_start = switch_utc
            if status == "RAW_CONTRACT_RESET":
                reset_boundaries.append(switch_utc)
                seg_is_reset = True
            else:
                seg_is_reset = False
        else:
            degraded_reason = DEGRADED_BROKEN_ROLL_CHAIN
            degraded_from_utc = int(dec.roll_decision_utc)
            segments.append(
                ContractSegment(
                    contract_id=current_contract,
                    start_utc=seg_start,
                    end_utc=degraded_from_utc,
                    is_reset=seg_is_reset,
                )
            )
            return ContractTimeline(
                root_symbol=norm_root,
                segments=tuple(segments),
                reset_boundaries=tuple(reset_boundaries),
                degraded_reason=degraded_reason,
                degraded_from_utc=degraded_from_utc,
            )

    segments.append(
        ContractSegment(
            contract_id=current_contract,
            start_utc=seg_start,
            end_utc=None,
            is_reset=seg_is_reset,
        )
    )
    return ContractTimeline(
        root_symbol=norm_root,
        segments=tuple(segments),
        reset_boundaries=tuple(reset_boundaries),
        degraded_reason=None,
        degraded_from_utc=None,
    )


def _straddling_target_ranges(
    switch_boundaries: Sequence[int],
    *,
    target_tf: str,
    root_symbol: str,
) -> tuple[tuple[int, int], ...]:
    ranges: list[tuple[int, int]] = []
    for switch_utc in switch_boundaries:
        b_open, b_end = bucket_bounds(switch_utc, target_tf, root_symbol=root_symbol)
        # If switch occurs strictly inside [b_open, b_end), omit the straddling bucket.
        if b_open < switch_utc < b_end:
            ranges.append((b_open, b_end))
        elif switch_utc == b_open:
            # Exact open boundary does not straddle the prior bucket.
            continue
    return tuple(ranges)


def derive_contract_tf_bars(
    *,
    timeline: ContractTimeline,
    bars_15m_by_contract: Mapping[str, Sequence[OHLCVBar]],
    horizon_close_utc: int,
) -> DerivedRootBars:
    """Validate 15m inputs per contract and derive complete 135m/405m buckets with zero blending."""
    root = timeline.root_symbol
    validated_cache: dict[str, tuple[OHLCVBar, ...]] = {}

    for seg in timeline.segments:
        cid = seg.contract_id
        if cid in validated_cache:
            continue
        raw = bars_15m_by_contract.get(cid)
        if not raw:
            return DerivedRootBars(
                root_symbol=root,
                segment_bars_135m=(),
                segment_bars_405m=(),
                degraded_reason=DEGRADED_MISSING_INPUT,
                degraded_from_utc=seg.start_utc,
            )
        try:
            validated_cache[cid] = validate_15m_bars(
                raw,
                root_symbol=root,
                horizon_close_utc=horizon_close_utc,
            )
        except DuplicateTimestampError:
            raise
        except ShadowCaptureError:
            return DerivedRootBars(
                root_symbol=root,
                segment_bars_135m=(),
                segment_bars_405m=(),
                degraded_reason=DEGRADED_INVALID_15M,
                degraded_from_utc=seg.start_utc,
            )

    defective_135 = _straddling_target_ranges(
        timeline.reset_boundaries, target_tf="135m", root_symbol=root
    )
    defective_405 = _straddling_target_ranges(
        timeline.reset_boundaries, target_tf="405m", root_symbol=root
    )

    seg_135_out: list[tuple[ContractSegment, tuple[OHLCVBar, ...]]] = []
    seg_405_out: list[tuple[ContractSegment, tuple[OHLCVBar, ...]]] = []

    for seg in timeline.segments:
        v_bars = validated_cache[seg.contract_id]
        seg_15m = [
            b
            for b in v_bars
            if (seg.start_utc is None or b.time >= seg.start_utc)
            and (seg.end_utc is None or b.time < seg.end_utc)
        ]
        bars_135 = tuple(
            resample_complete_buckets(
                seg_15m,
                source_tf="15m",
                target_tf="135m",
                root_symbol=root,
                horizon_close_utc=horizon_close_utc,
                defective_target_ranges=defective_135,
            )
        )
        bars_405 = tuple(
            resample_complete_buckets(
                seg_15m,
                source_tf="15m",
                target_tf="405m",
                root_symbol=root,
                horizon_close_utc=horizon_close_utc,
                defective_target_ranges=defective_405,
            )
        )
        seg_135_out.append((seg, bars_135))
        seg_405_out.append((seg, bars_405))

    return DerivedRootBars(
        root_symbol=root,
        segment_bars_135m=tuple(seg_135_out),
        segment_bars_405m=tuple(seg_405_out),
        degraded_reason=timeline.degraded_reason,
        degraded_from_utc=timeline.degraded_from_utc,
    )


def _ceil_minute(ts_utc: int) -> int:
    rem = ts_utc % 60
    return ts_utc if rem == 0 else ts_utc + (60 - rem)


def extract_contiguous_closed_1m_prefix(
    bars_1m: Sequence[OHLCVBar],
    *,
    order_eligible_utc: int,
    effective_flatten_utc: int,
    capture_horizon_utc: int,
    root_symbol: str,
) -> ContiguousPrefixResult:
    """Causal contiguous closed-1m prefix adapter (Candidate v9 §3.1(3) Steps A-C)."""
    # Step A: Filter strictly to closed 1m bars closing at or before capture_horizon_utc.
    closed_by_time: dict[int, OHLCVBar] = {}
    for bar in bars_1m:
        if not bar.is_closed:
            continue
        if int(bar.time) + 60 <= int(capture_horizon_utc):
            closed_by_time[int(bar.time)] = bar

    # Step B: First expected open-session minute >= order_eligible_utc and < effective_flatten_utc.
    first_open: int | None = None
    cursor = _ceil_minute(int(order_eligible_utc))
    flatten_ts = int(effective_flatten_utc)
    while cursor < flatten_ts:
        if is_market_open(cursor, root_symbol=root_symbol):
            first_open = cursor
            break
        cursor += 60

    if first_open is None:
        return ContiguousPrefixResult(
            prefix_bars=(),
            stop_cause="COMPLETE_TO_FLATTEN",
            first_expected_open_utc=None,
            first_gap_utc=None,
        )

    # Step C: Walk expected open-session 1m timestamps through min(flatten, horizon - 60).
    last_check_open_utc = min(flatten_ts, int(capture_horizon_utc) - 60)
    prefix: list[OHLCVBar] = []
    ts = first_open
    while ts <= last_check_open_utc:
        if is_market_open(ts, root_symbol=root_symbol):
            bar = closed_by_time.get(ts)
            if bar is None:
                return ContiguousPrefixResult(
                    prefix_bars=tuple(prefix),
                    stop_cause="GAP_DETECTED",
                    first_expected_open_utc=first_open,
                    first_gap_utc=ts,
                )
            prefix.append(bar)
        ts += 60

    stop_cause: PrefixStopCause = (
        "COMPLETE_TO_FLATTEN"
        if int(capture_horizon_utc) >= flatten_ts + 60
        else "HORIZON_REACHED"
    )
    return ContiguousPrefixResult(
        prefix_bars=tuple(prefix),
        stop_cause=stop_cause,
        first_expected_open_utc=first_open,
        first_gap_utc=None,
    )


def _compute_sma_atr5(bars_135m: Sequence[OHLCVBar]) -> float | None:
    if len(bars_135m) < 5:
        return None
    trs: list[float] = []
    prev_close: float | None = None
    for bar in bars_135m:
        h = float(bar.high)
        l_val = float(bar.low)
        c = float(bar.close)
        tr = (
            (h - l_val)
            if prev_close is None
            else max(h - l_val, abs(h - prev_close), abs(l_val - prev_close))
        )
        prev_close = c
        trs.append(tr)
    return sum(trs[-5:]) / 5.0


def evaluate_v3_gate_decision(
    *,
    policy_id: str,
    signal_direction: TradeDirection,
    gate: TrendMagic405mGate,
) -> GateDecision:
    """Apply canonical bt7h_v3 405m Gate precedence rules."""
    usable = gate.source_status == "ok" and gate.level != "unavailable"

    if policy_id in {POLICY_ID_CHAMPION_V3_FUT, POLICY_ID_CHAMPION_V3_FX}:
        return GateDecision(usable=usable, action="ALLOW", exit_reason=None, gate=gate)

    if not usable:
        return GateDecision(usable=False, action="FAIL_OPEN", exit_reason=None, gate=gate)

    if policy_id == POLICY_ID_CHAL_V3_FUT_GATE_STRICT:
        if gate.level == "block" and signal_direction == gate.blocked_direction:
            return GateDecision(
                usable=True,
                action="REJECT",
                exit_reason=EXIT_REASON_GATE_CCI_SPIKE,
                gate=gate,
            )
        if gate.level == "caution" and signal_direction == gate.affected_direction:
            return GateDecision(
                usable=True,
                action="REJECT",
                exit_reason=EXIT_REASON_GATE_LATE_TREND,
                gate=gate,
            )
        return GateDecision(usable=True, action="ALLOW", exit_reason=None, gate=gate)

    if policy_id == POLICY_ID_CHAL_V3_FX_TM405_ALIGN:
        if (
            signal_direction == gate.blocked_direction
            or signal_direction not in gate.allowed_directions
        ):
            return GateDecision(
                usable=True,
                action="REJECT",
                exit_reason=EXIT_REASON_GATE_COUNTER_TM405,
                gate=gate,
            )
        return GateDecision(usable=True, action="ALLOW", exit_reason=None, gate=gate)

    return GateDecision(usable=usable, action="ALLOW", exit_reason=None, gate=gate)


def _wrap_terminal_no_fill_row(
    *,
    campaign_id: str,
    run_id: str,
    opp: OfferedOpportunity,
    policy: PolicyDefinitionRecord,
    profile: AccountCostProfile,
    provider: str,
    live_mode: bool,
    source_kind: str,
    effective_flatten_utc: int,
    rr_target: float,
    outcome_status: str,
    exit_reason: str,
    source_generation_id: str,
    resolved_generation_id: str | None,
    outcome_available_at_utc: int | None,
    now_utc: int,
) -> dict[str, Any]:
    spec = get_instrument_spec(opp.root_symbol)
    stop_plan = compute_135m_atr_stop_plan(
        bar135_close=opp.sizing_ref_price,
        atr_135m=opp.atr5_135m,
        tick_size=spec.tick_size,
        min_sl_ticks=4,
    )
    sizing = compute_causal_sizing_plan(
        root_symbol=opp.root_symbol,
        direction=opp.direction,
        stop_plan=stop_plan,
        profile=profile,
        cost_stress_multiplier=1.0,
    )
    is_unresolved = outcome_status == "DATA_UNRESOLVED"
    return {
        "campaign_id": campaign_id,
        "run_id": run_id,
        "opportunity_id": opp.opportunity_id,
        "event_id": opp.event_id,
        "policy_id": policy.policy_id,
        "policy_spec_sha256": policy.policy_spec_sha256,
        "profile_id": profile.profile_id,
        "provider": provider,
        "live_mode": live_mode,
        "contract_id": opp.contract_id,
        "timeframe": "135m",
        "source_kind": source_kind,
        "root_symbol": opp.root_symbol,
        "entry_timeframe": "135m",
        "rr_target": float(rr_target),
        "trade_direction": opp.direction,
        "anchor_policy": sizing.anchor_policy,
        "decision_time_utc": opp.trigger_close_utc,
        "order_eligible_utc": opp.order_eligible_utc,
        "processing_delay_sec": PROCESSING_DELAY_SEC,
        "effective_flatten_utc": int(effective_flatten_utc),
        "entry_bar_utc": None,
        "exit_bar_utc": None,
        "sizing_ref_price": sizing.sizing_ref_price,
        "modeled_entry_fill": sizing.modeled_entry_fill,
        "modeled_sl_price": sizing.modeled_sl_price,
        "sl_ticks": sizing.sl_ticks,
        "modeled_fill_to_stop_ticks": sizing.modeled_fill_to_stop_ticks,
        "one_c_modeled_risk_dollars": sizing.one_c_modeled_risk_dollars,
        "qty": 0 if outcome_status == "NO_FILL" else sizing.qty,
        "initial_modeled_risk_dollars": (
            0.0 if outcome_status == "NO_FILL" else sizing.initial_modeled_risk_dollars
        ),
        "actual_open": None,
        "actual_entry_fill": None,
        "actual_sl_price": None,
        "actual_fill_to_stop_ticks": None,
        "tp_ticks": None,
        "tp_price": None,
        "exit_fill": None,
        "actual_entry_to_stop_risk_dollars": None,
        "entry_gap_risk_delta_dollars": None,
        "stop_gap_overrun_dollars": None,
        "gross_pnl_dollars": None if is_unresolved else 0.0,
        "commission_dollars": None if is_unresolved else 0.0,
        "net_pnl_dollars": None if is_unresolved else 0.0,
        "net_r_deployed": None,
        "opportunity_budget_return": None if is_unresolved else 0.0,
        "outcome_status": outcome_status,
        "exit_reason": exit_reason,
        "ambiguous_1m_bar": False,
        "created_at_utc": int(now_utc),
        "source_generation_id": source_generation_id,
        "resolved_generation_id": resolved_generation_id,
        "window_tag": opp.window_tag,
        "outcome_available_at_utc": outcome_available_at_utc,
    }


def simulate_with_causal_1m_prefix(
    *,
    campaign_id: str,
    run_id: str,
    opp: OfferedOpportunity,
    policy: PolicyDefinitionRecord,
    profile: AccountCostProfile,
    provider: str,
    live_mode: bool,
    source_kind: str,
    bars_1m: Sequence[OHLCVBar],
    capture_horizon_utc: int,
    generation_id: str,
    now_utc: int,
) -> tuple[dict[str, Any], GateDecision]:
    """Evaluate Gate precedence and execute single opportunity using causal closed-1m prefix."""
    effective_flatten_utc = compute_effective_flatten_utc(
        ts_utc=opp.order_eligible_utc,
        profile=profile,
        root_symbol=opp.root_symbol,
    )
    rr_target = select_target_rr(
        order_eligible_utc=opp.order_eligible_utc,
        effective_flatten_utc=effective_flatten_utc,
        default_rr=2.0,
        reduced_rr=1.5,
        mins_to_flatten_threshold=150.0,
    )

    gate_decision = evaluate_v3_gate_decision(
        policy_id=policy.policy_id,
        signal_direction=opp.direction,
        gate=opp.gate,
    )
    if gate_decision.action == "REJECT":
        row = _wrap_terminal_no_fill_row(
            campaign_id=campaign_id,
            run_id=run_id,
            opp=opp,
            policy=policy,
            profile=profile,
            provider=provider,
            live_mode=live_mode,
            source_kind=source_kind,
            effective_flatten_utc=effective_flatten_utc,
            rr_target=rr_target,
            outcome_status="NO_FILL",
            exit_reason=str(gate_decision.exit_reason),
            source_generation_id=generation_id,
            resolved_generation_id=generation_id,
            outcome_available_at_utc=opp.order_eligible_utc,
            now_utc=now_utc,
        )
        return row, gate_decision

    prefix_res = extract_contiguous_closed_1m_prefix(
        bars_1m,
        order_eligible_utc=opp.order_eligible_utc,
        effective_flatten_utc=effective_flatten_utc,
        capture_horizon_utc=capture_horizon_utc,
        root_symbol=opp.root_symbol,
    )

    if prefix_res.first_expected_open_utc is None:
        row = _wrap_terminal_no_fill_row(
            campaign_id=campaign_id,
            run_id=run_id,
            opp=opp,
            policy=policy,
            profile=profile,
            provider=provider,
            live_mode=live_mode,
            source_kind=source_kind,
            effective_flatten_utc=effective_flatten_utc,
            rr_target=rr_target,
            outcome_status="EXPIRED_PAST_FLATTEN",
            exit_reason="NO_OPEN_SESSION_1M_BEFORE_FLATTEN",
            source_generation_id=generation_id,
            resolved_generation_id=generation_id,
            outcome_available_at_utc=opp.order_eligible_utc,
            now_utc=now_utc,
        )
        return row, gate_decision

    if not prefix_res.prefix_bars:
        if prefix_res.stop_cause == "GAP_DETECTED" and prefix_res.first_gap_utc is not None:
            row = _wrap_terminal_no_fill_row(
                campaign_id=campaign_id,
                run_id=run_id,
                opp=opp,
                policy=policy,
                profile=profile,
                provider=provider,
                live_mode=live_mode,
                source_kind=source_kind,
                effective_flatten_utc=effective_flatten_utc,
                rr_target=rr_target,
                outcome_status="DATA_UNRESOLVED",
                exit_reason=EXIT_REASON_MISSING_OPEN_1M,
                source_generation_id=generation_id,
                resolved_generation_id=generation_id,
                outcome_available_at_utc=int(prefix_res.first_gap_utc) + 60,
                now_utc=now_utc,
            )
            return row, gate_decision

        row = _wrap_terminal_no_fill_row(
            campaign_id=campaign_id,
            run_id=run_id,
            opp=opp,
            policy=policy,
            profile=profile,
            provider=provider,
            live_mode=live_mode,
            source_kind=source_kind,
            effective_flatten_utc=effective_flatten_utc,
            rr_target=rr_target,
            outcome_status="DATA_UNRESOLVED",
            exit_reason=EXIT_REASON_PENDING_HORIZON,
            source_generation_id=generation_id,
            resolved_generation_id=None,
            outcome_available_at_utc=None,
            now_utc=now_utc,
        )
        return row, gate_decision

    spec = get_instrument_spec(opp.root_symbol)
    stop_plan = compute_135m_atr_stop_plan(
        bar135_close=opp.sizing_ref_price,
        atr_135m=opp.atr5_135m,
        tick_size=spec.tick_size,
        min_sl_ticks=4,
    )
    outcome = simulate_single_action(
        campaign_id=campaign_id,
        run_id=run_id,
        opportunity_id=opp.opportunity_id,
        event_id=opp.event_id,
        policy=policy,
        profile=profile,
        provider=provider,
        live_mode=live_mode,
        contract_id=opp.contract_id,
        source_kind=source_kind,
        root_symbol=opp.root_symbol,
        entry_timeframe="135m",
        direction=opp.direction,
        stop_plan=stop_plan,
        rr_target=rr_target,
        decision_time_utc=opp.trigger_close_utc,
        order_eligible_utc=opp.order_eligible_utc,
        processing_delay_sec=PROCESSING_DELAY_SEC,
        effective_flatten_utc=effective_flatten_utc,
        bars_1m=prefix_res.prefix_bars,
        cost_stress_multiplier=1.0,
        now_utc=now_utc,
    )
    row = outcome.to_catalog_dict()
    row["source_generation_id"] = generation_id
    row["window_tag"] = opp.window_tag

    if outcome.outcome_status != "DATA_UNRESOLVED":
        row["resolved_generation_id"] = generation_id
        row["outcome_available_at_utc"] = (
            int(outcome.exit_bar_utc) + 60
            if outcome.exit_bar_utc is not None
            else opp.order_eligible_utc
        )
    elif prefix_res.stop_cause == "GAP_DETECTED" and prefix_res.first_gap_utc is not None:
        row["exit_reason"] = EXIT_REASON_MISSING_OPEN_1M
        row["resolved_generation_id"] = generation_id
        row["outcome_available_at_utc"] = int(prefix_res.first_gap_utc) + 60
    elif prefix_res.stop_cause == "HORIZON_REACHED":
        row["exit_reason"] = EXIT_REASON_PENDING_HORIZON
        row["resolved_generation_id"] = None
        row["outcome_available_at_utc"] = None
    else:
        row["exit_reason"] = EXIT_REASON_MISSING_OPEN_1M
        row["resolved_generation_id"] = generation_id
        row["outcome_available_at_utc"] = int(effective_flatten_utc) + 60

    return row, gate_decision


def generate_root_opportunities(
    *,
    derived: DerivedRootBars,
    provider: str = "topstepx",
    live_mode: bool = False,
    capture_horizon_utc: int,
    frozen_at_utc: int = 0,
    activated_at_utc: int = 0,
    campaign_end_utc: int | None = None,
    excluded_windows: Sequence[Any] = (),
    backfill_inspected: bool = False,
    window_start_utc: int | None = None,
    window_end_utc: int | None = None,
) -> tuple[OfferedOpportunity, ...]:
    """Generate deterministic Smart-6 bt7h_v3 pre-Gate opportunities for one root symbol."""
    root = derived.root_symbol
    asset_class = infer_asset_class(root)
    opportunities: list[OfferedOpportunity] = []

    for seg_idx, (seg, bars_135m) in enumerate(derived.segment_bars_135m):
        _, bars_405m = derived.segment_bars_405m[seg_idx]
        if len(bars_135m) < 5:
            continue

        # Build 405m bar close timestamps for causal advancement.
        bars_405m_with_close = [
            (b, bucket_bounds(b.time, "405m", root_symbol=root)[1]) for b in bars_405m
        ]

        bt_state = None
        ptr_405 = 0
        closed_405_prefix: list[OHLCVBar] = []
        all_zones_by_id: dict[str, BT7HZone] = {}
        claimed_zone_ids: set[str] = set()

        for bar_idx in range(len(bars_135m)):
            curr_135 = bars_135m[bar_idx]
            _, trigger_close_utc = bucket_bounds(curr_135.time, "135m", root_symbol=root)
            if (
                derived.degraded_from_utc is not None
                and trigger_close_utc >= derived.degraded_from_utc
            ):
                break

            # Advance 405m zone state machine strictly causally up to trigger_close_utc.
            while ptr_405 < len(bars_405m_with_close):
                b405, b405_close = bars_405m_with_close[ptr_405]
                if b405_close > trigger_close_utc:
                    break
                closed_405_prefix.append(b405)
                bt_state, closed_now = step_bt7h_state(
                    bt_state,
                    b405,
                    provider=provider,
                    live_mode=live_mode,
                    contract_id=seg.contract_id,
                    root_symbol=root,
                    calculation_version=SHADOW_CALCULATION_VERSION,
                )
                for z in closed_now:
                    all_zones_by_id[z.zone_id] = z
                if bt_state is not None:
                    for z in (*bt_state.active_highs, *bt_state.active_lows):
                        all_zones_by_id[z.zone_id] = z
                ptr_405 += 1

            if bar_idx < 4:
                continue
            prev_135 = bars_135m[bar_idx - 1]
            _, prev_135_close_utc = bucket_bounds(prev_135.time, "135m", root_symbol=root)
            if prev_135_close_utc > curr_135.time:
                continue
            atr5 = _compute_sma_atr5(bars_135m[: bar_idx + 1])
            if atr5 is None or not math.isfinite(atr5) or atr5 < 0.0:
                continue

            if backfill_inspected:
                if not (
                    INSPECTED_OCT_DEC_2026_START_UTC
                    <= trigger_close_utc
                    < INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC
                ):
                    continue
                window_tag = INSPECTED_OCT_DEC_2026_LABEL
            else:
                if window_start_utc is not None and trigger_close_utc < window_start_utc:
                    continue
                if window_end_utc is not None and trigger_close_utc >= window_end_utc:
                    continue
                window_tag = classify_campaign_window(
                    trigger_close_utc,
                    frozen_at_utc=frozen_at_utc,
                    activated_at_utc=activated_at_utc,
                    observation_cutoff_utc=capture_horizon_utc,
                    campaign_end_utc=campaign_end_utc,
                    excluded_windows=excluded_windows,
                )

            expected_405_close = latest_closed_bucket_end_utc(
                trigger_close_utc, "405m", root_symbol=root
            )
            gate: TrendMagic405mGate | None = None

            def _ensure_gate(
                _prefix: Sequence[OHLCVBar] = closed_405_prefix,
                _trig_close: int = trigger_close_utc,
                _exp_close: int = expected_405_close,
            ) -> TrendMagic405mGate:
                nonlocal gate
                if gate is None:
                    gate = compute_canonical_405m_gate_from_bars(
                        _prefix,
                        root_symbol=root,
                        asset_class=asset_class,
                        effective_as_of_utc=_trig_close,
                        expected_closed_end_utc=_exp_close,
                    )
                return gate

            all_zones = list(all_zones_by_id.values())
            eligible_highs, eligible_lows = eligible_bt7h_zones_for_ltf_bar(
                all_zones,
                bar_open_utc=curr_135.time,
                bar_close_utc=trigger_close_utc,
            )
            break_highs, break_lows = eligible_bt7h_break_zones_for_ltf_bar(
                all_zones,
                prev_bar_close_utc=prev_135_close_utc,
                bar_open_utc=curr_135.time,
                bar_close_utc=trigger_close_utc,
            )

            # 1. Active zones: Cases 1-4 (FX excludes C4 BEFORE claim consumption)
            for zone in (*eligible_highs, *eligible_lows):
                z_id = zone.zone_id
                if z_id in claimed_zone_ids:
                    continue
                case_type = classify_bt7h_135m_case(
                    zone,
                    prev_135,
                    curr_135,
                    asset_class=asset_class,
                )
                if case_type is None:
                    continue
                bt7h_claim_group_for_case(case_type, calculation_version=SHADOW_CALCULATION_VERSION)
                claimed_zone_ids.add(z_id)
                direction = bt7h_direction_for_case(zone.kind, case_type)
                event_id = compute_bt7h_event_id(
                    provider=provider,
                    live_mode=live_mode,
                    contract_id=seg.contract_id,
                    calculation_version=SHADOW_CALCULATION_VERSION,
                    zone_id=z_id,
                    bar_135m_time_utc=curr_135.time,
                )
                opportunities.append(
                    OfferedOpportunity(
                        opportunity_id=f"opp_{event_id}",
                        event_id=event_id,
                        root_symbol=root,
                        asset_class=asset_class,
                        contract_id=seg.contract_id,
                        zone_id=z_id,
                        zone_kind=zone.kind,
                        case_type=case_type,
                        direction=direction,
                        bar_135m_time_utc=curr_135.time,
                        trigger_close_utc=trigger_close_utc,
                        order_eligible_utc=trigger_close_utc + PROCESSING_DELAY_SEC,
                        sizing_ref_price=float(curr_135.close),
                        atr5_135m=float(atr5),
                        gate=_ensure_gate(),
                        window_tag=window_tag,
                    )
                )

            # 2. Invalidated zones: Cases 5 & 6A/6B (Smart-6, no POST_BREAK_FAKEOUT; expires after prev_135_close_utc)
            for zone, timing in (*break_highs, *break_lows):
                z_id = zone.zone_id
                if z_id in claimed_zone_ids:
                    continue
                case_type = classify_bt7h_135m_break_case(
                    zone,
                    prev_135,
                    curr_135,
                    break_timing=timing,
                )
                if case_type is None:
                    continue
                bt7h_claim_group_for_case(case_type, calculation_version=SHADOW_CALCULATION_VERSION)
                claimed_zone_ids.add(z_id)
                direction = bt7h_direction_for_case(zone.kind, case_type)
                event_id = compute_bt7h_event_id(
                    provider=provider,
                    live_mode=live_mode,
                    contract_id=seg.contract_id,
                    calculation_version=SHADOW_CALCULATION_VERSION,
                    zone_id=z_id,
                    bar_135m_time_utc=curr_135.time,
                )
                opportunities.append(
                    OfferedOpportunity(
                        opportunity_id=f"opp_{event_id}",
                        event_id=event_id,
                        root_symbol=root,
                        asset_class=asset_class,
                        contract_id=seg.contract_id,
                        zone_id=z_id,
                        zone_kind=zone.kind,
                        case_type=case_type,
                        direction=direction,
                        bar_135m_time_utc=curr_135.time,
                        trigger_close_utc=trigger_close_utc,
                        order_eligible_utc=trigger_close_utc + PROCESSING_DELAY_SEC,
                        sizing_ref_price=float(curr_135.close),
                        atr5_135m=float(atr5),
                        gate=_ensure_gate(),
                        window_tag=window_tag,
                    )
                )

    return tuple(opportunities)


def build_shadow_commit_envelope(
    *,
    campaign_id: str,
    revision_seq: int,
    prev_commit_id: str | None,
    generation_id: str,
    action_outcomes: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Build canonical hashed ``bt7h.sim.shadow_commit.v1`` envelope."""
    sorted_outcomes = sorted(action_outcomes, key=_sort_outcomes_key)
    commit_sha = _compute_shadow_commit_sha256(sorted_outcomes)
    envelope_base = {
        "schema_version": SHADOW_COMMIT_SCHEMA_VERSION,
        "campaign_id": campaign_id,
        "revision_seq": int(revision_seq),
        "prev_commit_id": prev_commit_id,
        "generation_id": generation_id,
        "commit_sha256": commit_sha,
    }
    commit_id = _sha256_text(_canonical_json(envelope_base))
    return {
        **envelope_base,
        "commit_id": commit_id,
        "action_outcomes": sorted_outcomes,
    }


def load_shadow_capture_state(config: ArchiveConfig) -> dict[str, Any]:
    """Read acknowledged watermark state file, returning empty initial state if absent."""
    path = shadow_state_path(config)
    if not path.is_file():
        return {
            "schema_version": SHADOW_STATE_SCHEMA_VERSION,
            "campaigns": {},
            "last_attempt_utc": None,
            "last_attempt_status": None,
            "last_successful_capture_utc": None,
        }
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {
            "schema_version": SHADOW_STATE_SCHEMA_VERSION,
            "campaigns": {},
            "last_attempt_utc": None,
            "last_attempt_status": None,
            "last_successful_capture_utc": None,
        }
    data.setdefault("schema_version", SHADOW_STATE_SCHEMA_VERSION)
    data.setdefault("campaigns", {})
    return data


def _read_campaign_commit_chain(config: ArchiveConfig, campaign_id: str) -> list[dict[str, Any]]:
    cdir = shadow_commits_dir(config, campaign_id)
    if not cdir.is_dir():
        return []
    commits: list[dict[str, Any]] = []
    for path in cdir.glob("commit_*.json"):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ShadowCommitIntegrityError(f"Shadow commit is not an object: {path}")
        if data.get("schema_version") != SHADOW_COMMIT_SCHEMA_VERSION:
            raise ShadowCommitIntegrityError(
                f"Invalid schema_version in {path}: {data.get('schema_version')!r}"
            )
        outcomes = data.get("action_outcomes")
        if not isinstance(outcomes, list):
            raise ShadowCommitIntegrityError(f"Missing action_outcomes list in {path}")
        expected_sha = _compute_shadow_commit_sha256(outcomes)
        if data.get("commit_sha256") != expected_sha:
            raise ShadowCommitIntegrityError(
                f"Commit SHA-256 mismatch in {path}: expected {expected_sha}, "
                f"got {data.get('commit_sha256')!r}"
            )
        commits.append(data)

    seen_revs: set[int] = set()
    for c in commits:
        rev = int(c["revision_seq"])
        if rev in seen_revs:
            raise ShadowCommitIntegrityError(
                f"Duplicate revision_seq={rev} in shadow_commits/{campaign_id}"
            )
        seen_revs.add(rev)

    commits.sort(key=lambda c: int(c["revision_seq"]))
    prev_rev: int | None = None
    prev_id: str | None = None
    for c in commits:
        rev = int(c["revision_seq"])
        if prev_rev is not None:
            if rev != prev_rev + 1:
                raise ShadowCommitIntegrityError(
                    f"Non-contiguous revision_seq for {campaign_id}: expected {prev_rev + 1}, got {rev}"
                )
            if c.get("prev_commit_id") != prev_id:
                raise ShadowCommitIntegrityError(
                    f"Broken prev_commit_id linkage for {campaign_id} rev={rev}"
                )
        elif rev != 1:
            raise ShadowCommitIntegrityError(
                f"Truncated shadow commit chain for {campaign_id}: "
                f"expected genesis revision_seq=1, got {rev}"
            )
        elif c.get("prev_commit_id") is not None:
            raise ShadowCommitIntegrityError(
                f"Genesis commit rev=1 for {campaign_id} must have prev_commit_id=None"
            )
        prev_rev = rev
        prev_id = str(c["commit_id"])
    return commits


def reconcile_shadow_commits(
    config: ArchiveConfig,
    *,
    campaign_ids: Sequence[str] | None = None,
    _lock_held: bool = False,
) -> dict[str, int]:
    """Replay any unacknowledged shadow commits (``revision_seq > ack``) strictly ascending."""

    def _do_reconcile() -> dict[str, int]:
        state = load_shadow_capture_state(config)
        campaigns_state: dict[str, Any] = state.setdefault("campaigns", {})
        shadow_root = config.sim_dir / "shadow_commits"
        if not shadow_root.is_dir():
            return {}

        target_campaigns = (
            list(campaign_ids)
            if campaign_ids is not None
            else sorted(d.name for d in shadow_root.iterdir() if d.is_dir())
        )
        replayed_counts: dict[str, int] = {}
        state_dirty = False

        for cid in target_campaigns:
            commits = _read_campaign_commit_chain(config, cid)
            if not commits:
                continue
            c_state = campaigns_state.get(cid, {})
            ack_rev = int(c_state.get("acknowledged_revision_seq", 0))
            pending = [c for c in commits if int(c["revision_seq"]) > ack_rev]
            if not pending:
                replayed_counts[cid] = 0
                continue

            conn = open_catalog(
                config.duckdb_path,
                read_only=False,
                memory_limit=config.duckdb_memory_limit,
                threads=config.duckdb_threads,
            )
            try:
                conn.execute("BEGIN TRANSACTION")
                ensure_archive_schema(conn)
                for commit in pending:
                    for row in commit["action_outcomes"]:
                        project_action_outcome_to_catalog(conn, row)
                conn.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

            last_commit = pending[-1]
            campaigns_state[cid] = {
                **c_state,
                "acknowledged_revision_seq": int(last_commit["revision_seq"]),
                "acknowledged_commit_id": str(last_commit["commit_id"]),
                "acknowledged_generation_id": str(last_commit["generation_id"]),
            }
            replayed_counts[cid] = len(pending)
            state_dirty = True

        if state_dirty:
            _atomic_write_json(shadow_state_path(config), state)
        return replayed_counts

    if _lock_held:
        return _do_reconcile()
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        return _do_reconcile()


def commit_project_ack_outcomes(
    config: ArchiveConfig,
    *,
    campaign_id: str,
    generation_id: str,
    action_outcomes: Sequence[dict[str, Any]],
    now_utc: int,
    verified: bool = True,
    crash_after: str | None = None,
    _lock_held: bool = False,
) -> tuple[Path, dict[str, Any]]:
    """Execute crash-safe Commit -> Project -> Acknowledge for one campaign shadow commit."""

    def _do_commit() -> tuple[Path, dict[str, Any]]:
        reconcile_shadow_commits(config, campaign_ids=(campaign_id,), _lock_held=True)
        existing_commits = _read_campaign_commit_chain(config, campaign_id)
        if existing_commits:
            prev_rev = int(existing_commits[-1]["revision_seq"])
            prev_commit_id: str | None = str(existing_commits[-1]["commit_id"])
        else:
            prev_rev = 0
            prev_commit_id = None
        next_rev = prev_rev + 1

        envelope = build_shadow_commit_envelope(
            campaign_id=campaign_id,
            revision_seq=next_rev,
            prev_commit_id=prev_commit_id,
            generation_id=generation_id,
            action_outcomes=action_outcomes,
        )
        cdir = shadow_commits_dir(config, campaign_id)
        cdir.mkdir(parents=True, exist_ok=True)
        commit_path = (
            cdir / f"commit_{next_rev:06d}_{generation_id}_{envelope['commit_id'][:12]}.json"
        )

        # Step 1: Atomically persist canonical commit file (NO duplicate sim/run_*.json).
        _atomic_write_json(commit_path, envelope)
        if crash_after == "post_commit_write":
            raise ShadowCrashError("Injected crash after shadow commit file write")

        # Step 2: Transactionally project into DuckDB through guarded ON CONFLICT.
        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            for row in envelope["action_outcomes"]:
                project_action_outcome_to_catalog(conn, row)
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        if crash_after == "post_duckdb_commit":
            raise ShadowCrashError("Injected crash after DuckDB COMMIT before watermark update")

        # Step 3: Atomically advance watermark state ONLY after DuckDB COMMIT succeeded.
        state = load_shadow_capture_state(config)
        campaigns_state: dict[str, Any] = state.setdefault("campaigns", {})
        c_state = campaigns_state.get(campaign_id, {})
        campaigns_state[campaign_id] = {
            **c_state,
            "acknowledged_revision_seq": next_rev,
            "acknowledged_commit_id": envelope["commit_id"],
            "acknowledged_generation_id": generation_id,
            "verified": bool(verified),
            "last_commit_path": str(commit_path),
            "last_updated_utc": int(now_utc),
        }
        state["last_attempt_utc"] = int(now_utc)
        state["last_attempt_status"] = "COMPLETED"
        if verified:
            state["last_successful_capture_utc"] = int(now_utc)
        _atomic_write_json(shadow_state_path(config), state)
        return commit_path, envelope

    if _lock_held:
        return _do_commit()
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        return _do_commit()


def _load_bars_from_parquet(parquet_path: Path) -> tuple[OHLCVBar, ...]:
    table = pq.read_table(parquet_path)
    times = table["time"].to_pylist()
    opens = table["open"].to_pylist()
    highs = table["high"].to_pylist()
    lows = table["low"].to_pylist()
    closes = table["close"].to_pylist()
    volumes = table["volume"].to_pylist()
    closed_flags = table["is_closed"].to_pylist()
    return tuple(
        OHLCVBar(
            time=int(t),
            open=float(o),
            high=float(h),
            low=float(lv),
            close=float(c),
            volume=float(v),
            is_closed=bool(ic),
        )
        for t, o, h, lv, c, v, ic in zip(
            times, opens, highs, lows, closes, volumes, closed_flags, strict=True
        )
    )


def _load_rollover_decisions(config: ArchiveConfig) -> list[RolloverDecision]:
    if not config.duckdb_path.is_file():
        return []
    conn = open_catalog(
        config.duckdb_path,
        read_only=True,
        memory_limit=config.duckdb_memory_limit,
        threads=config.duckdb_threads,
    )
    try:
        rows = list_rollover_ledger(conn)
    except Exception:
        return []
    finally:
        conn.close()
    return [RolloverDecision(**r) for r in rows]


def _load_campaign_scope_metadata(
    config: ArchiveConfig,
    campaign_id: str,
) -> dict[str, Any]:
    """Load persisted campaign governance timestamps & excluded windows from DuckDB."""
    if not config.duckdb_path.is_file():
        return {}
    conn = open_catalog(
        config.duckdb_path,
        read_only=True,
        memory_limit=config.duckdb_memory_limit,
        threads=config.duckdb_threads,
    )
    try:
        ensure_row = conn.execute(
            """
            SELECT frozen_at_utc, activated_at_utc, campaign_end_utc, excluded_windows_json
            FROM evaluation_campaigns
            WHERE campaign_id = ?
            """,
            [campaign_id],
        ).fetchone()
    except Exception:
        return {}
    finally:
        conn.close()
    if ensure_row is None:
        return {}
    excluded_windows: tuple[Any, ...] = ()
    raw_excl = ensure_row[3]
    if isinstance(raw_excl, str) and raw_excl.strip():
        try:
            parsed = json.loads(raw_excl)
            if isinstance(parsed, list):
                excluded_windows = tuple(parsed)
        except json.JSONDecodeError:
            excluded_windows = ()
    return {
        "frozen_at_utc": int(ensure_row[0]) if ensure_row[0] is not None else None,
        "activated_at_utc": int(ensure_row[1]) if ensure_row[1] is not None else None,
        "campaign_end_utc": int(ensure_row[2]) if ensure_row[2] is not None else None,
        "excluded_windows": excluded_windows,
    }


def _load_active_generation_datasets(
    config: ArchiveConfig,
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
) -> tuple[str, int, dict[str, dict[str, tuple[OHLCVBar, ...]]]]:
    """Read strictly pinned active archive generation datasets from ``CURRENT.json``."""
    pointer = _read_current_pointer(config)
    if pointer is None or not _is_valid_committed_pointer(config, pointer):
        raise ShadowCaptureError("No valid committed CURRENT.json pointer found in warehouse")
    gen_id = str(pointer["generation_id"])
    gen_dir = config.generations_dir / gen_id
    manifest_path = gen_dir / "manifest.json"
    if not manifest_path.is_file():
        raise ShadowCaptureError(f"Active generation manifest missing: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    horizon = int(manifest["capture_horizon_utc"])

    bars_by_root_contract_tf: dict[str, dict[str, tuple[OHLCVBar, ...]]] = {}
    for ds in manifest.get("datasets", []):
        if (
            str(ds.get("provider", "")).lower() != provider.lower()
            or bool(ds.get("live_mode", False)) != bool(live_mode)
            or str(ds.get("source_kind", "")) != source_kind
        ):
            continue
        tf = str(ds.get("timeframe", "")).lower()
        if tf not in {"1m", "15m"}:
            continue
        contract_id = str(ds["contract_id"]).upper()
        pq_path = gen_dir / str(ds["rel_path"])
        if not pq_path.is_file():
            continue
        bars_by_root_contract_tf.setdefault(contract_id, {})[tf] = _load_bars_from_parquet(pq_path)
    return gen_id, horizon, bars_by_root_contract_tf


def _initial_contract_for_root(
    root_symbol: str,
    datasets_by_contract: Mapping[str, Mapping[str, Sequence[OHLCVBar]]],
    *,
    roll_decisions: Sequence[RolloverDecision] = (),
    as_of_utc: int | None = None,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
    timeframe: str = "15m",
) -> str | None:
    """Resolve initial raw contract from earliest rollover ledger entry, else earliest bar time."""
    if roll_decisions:
        norm_root = get_instrument_spec(root_symbol).root_symbol
        if as_of_utc is not None:
            applied = query_rollover_ledger_as_of(
                roll_decisions,
                root_symbol=norm_root,
                timeframe=timeframe,
                as_of_utc=as_of_utc,
                provider=provider,
                live_mode=live_mode,
                source_kind=source_kind,
            )
        else:
            norm_provider = provider.strip().lower()
            matching_decs = [
                dec
                for dec in roll_decisions
                if dec.provider == norm_provider
                and bool(dec.live_mode) == bool(live_mode)
                and dec.root_symbol == norm_root
                and dec.timeframe == timeframe
                and dec.source_kind == source_kind
            ]
            matching_decs.sort(key=lambda d: (d.roll_seq, -d.revision_seq))
            applied = tuple(matching_decs)
        if applied:
            return applied[0].old_contract_id.strip().upper()

    matching: list[tuple[float, str]] = []
    for cid, tf_map in datasets_by_contract.items():
        try:
            spec = get_instrument_spec(root_symbol)
            if (
                f".{spec.root_symbol}." in cid
                or (spec.root_symbol == "6E" and ".EU6." in cid)
                or (spec.root_symbol == "6B" and ".BP6." in cid)
                or (spec.root_symbol == "6A" and ".DA6." in cid)
            ):
                bars_15m = tf_map.get("15m") or tf_map.get("1m") or ()
                min_ts = float(min(b.time for b in bars_15m)) if bars_15m else float("inf")
                matching.append((min_ts, cid))
        except ValueError:
            continue
    if not matching:
        return None
    matching.sort(key=lambda item: (item[0], item[1]))
    return matching[0][1]


def run_shadow_capture(
    config: ArchiveConfig,
    *,
    campaign_specs: Sequence[CampaignCaptureSpec] = DEFAULT_V3_CAMPAIGN_SPECS,
    capture_horizon_utc: int | None = None,
    backfill_inspected: bool = False,
    window_start_utc: int | None = None,
    window_end_utc: int | None = None,
    frozen_at_utc: int | None = None,
    activated_at_utc: int | None = None,
    campaign_end_utc: int | None = None,
    excluded_windows: Sequence[Any] | None = None,
    provider: str = "topstepx",
    live_mode: bool = False,
    source_kind: str = "native",
    now_utc: int | None = None,
    crash_after: str | None = None,
) -> ShadowCaptureReport:
    """Run deterministic shadow capture over active archive generation under ``WarehouseWriterLock``."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    try:
        lock = WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec)
        lock.__enter__()
    except WarehouseLockBusyError as exc:
        return ShadowCaptureReport(
            status="BUSY_LOCK_CONTENTION",
            generation_id=None,
            capture_horizon_utc=capture_horizon_utc,
            campaigns={},
            errors=(str(exc),),
        )

    try:
        reconcile_shadow_commits(config, _lock_held=True)
        gen_id, manifest_horizon, datasets_by_contract = _load_active_generation_datasets(
            config,
            provider=provider,
            live_mode=live_mode,
            source_kind=source_kind,
        )
        eff_horizon = int(capture_horizon_utc) if capture_horizon_utc is not None else manifest_horizon
        roll_decisions = _load_rollover_decisions(config)
        profile = build_topstep_50k_combine_v2_fx_profile(created_at_utc=ts)
        policy_map = {p.policy_id: p for p in build_v3_policy_records(now_utc=ts)}
        run_id = (
            f"{SHADOW_RUN_ID_PREFIX}_inspected"
            if backfill_inspected
            else f"{SHADOW_RUN_ID_PREFIX}_live"
        )

        bars_15m_map: dict[str, Sequence[OHLCVBar]] = {
            cid: tf_map["15m"] for cid, tf_map in datasets_by_contract.items() if "15m" in tf_map
        }
        bars_1m_map: dict[str, Sequence[OHLCVBar]] = {
            cid: tf_map["1m"] for cid, tf_map in datasets_by_contract.items() if "1m" in tf_map
        }

        campaign_summaries: dict[str, CampaignCaptureSummary] = {}
        any_degraded = False

        for spec in campaign_specs:
            camp_meta = _load_campaign_scope_metadata(config, spec.campaign_id)
            eff_frozen_at = (
                int(frozen_at_utc)
                if frozen_at_utc is not None
                else int(camp_meta.get("frozen_at_utc") or 0)
            )
            eff_activated_at = (
                int(activated_at_utc)
                if activated_at_utc is not None
                else int(camp_meta.get("activated_at_utc") or 0)
            )
            eff_campaign_end = (
                campaign_end_utc
                if campaign_end_utc is not None
                else camp_meta.get("campaign_end_utc")
            )
            eff_excluded_windows = (
                tuple(excluded_windows)
                if excluded_windows is not None
                else tuple(camp_meta.get("excluded_windows") or ())
            )

            degraded_roots: dict[str, str] = {}
            all_opps: list[OfferedOpportunity] = []
            for root in spec.root_symbols:
                init_cid = _initial_contract_for_root(
                    root,
                    datasets_by_contract,
                    roll_decisions=roll_decisions,
                    as_of_utc=eff_horizon,
                    provider=provider,
                    live_mode=live_mode,
                    source_kind=source_kind,
                    timeframe="15m",
                )
                if init_cid is None or init_cid not in bars_15m_map:
                    degraded_roots[root] = DEGRADED_MISSING_INPUT
                    continue
                timeline = select_causal_contract_segments(
                    root_symbol=root,
                    initial_contract_id=init_cid,
                    roll_decisions=roll_decisions,
                    as_of_utc=eff_horizon,
                    provider=provider,
                    live_mode=live_mode,
                    source_kind=source_kind,
                    timeframe="15m",
                )
                derived = derive_contract_tf_bars(
                    timeline=timeline,
                    bars_15m_by_contract=bars_15m_map,
                    horizon_close_utc=eff_horizon,
                )
                if derived.degraded_reason is not None:
                    degraded_roots[root] = derived.degraded_reason
                root_opps = generate_root_opportunities(
                    derived=derived,
                    provider=provider,
                    live_mode=live_mode,
                    capture_horizon_utc=eff_horizon,
                    frozen_at_utc=eff_frozen_at,
                    activated_at_utc=eff_activated_at,
                    campaign_end_utc=eff_campaign_end,
                    excluded_windows=eff_excluded_windows,
                    backfill_inspected=backfill_inspected,
                    window_start_utc=window_start_utc,
                    window_end_utc=window_end_utc,
                )
                all_opps.extend(root_opps)

            champ_policy = policy_map[spec.champion_policy_id]
            chal_policy = policy_map[spec.challenger_policy_id]
            outcomes: list[dict[str, Any]] = []
            fail_open_count = 0

            for opp in all_opps:
                b1m = bars_1m_map.get(opp.contract_id, ())
                champ_row, _ = simulate_with_causal_1m_prefix(
                    campaign_id=spec.campaign_id,
                    run_id=run_id,
                    opp=opp,
                    policy=champ_policy,
                    profile=profile,
                    provider=provider,
                    live_mode=live_mode,
                    source_kind=source_kind,
                    bars_1m=b1m,
                    capture_horizon_utc=eff_horizon,
                    generation_id=gen_id,
                    now_utc=ts,
                )
                chal_row, chal_gate = simulate_with_causal_1m_prefix(
                    campaign_id=spec.campaign_id,
                    run_id=run_id,
                    opp=opp,
                    policy=chal_policy,
                    profile=profile,
                    provider=provider,
                    live_mode=live_mode,
                    source_kind=source_kind,
                    bars_1m=b1m,
                    capture_horizon_utc=eff_horizon,
                    generation_id=gen_id,
                    now_utc=ts,
                )
                if chal_gate.action == "FAIL_OPEN":
                    fail_open_count += 1
                outcomes.append(champ_row)
                outcomes.append(chal_row)

            if degraded_roots:
                any_degraded = True
            verified = len(degraded_roots) == 0
            c_status: Literal["COMPLETED", "PARTIAL_DEGRADED", "FAILED", "SKIPPED_NO_OPPORTUNITIES"]
            if degraded_roots:
                c_status = "PARTIAL_DEGRADED"
            elif not outcomes:
                c_status = "SKIPPED_NO_OPPORTUNITIES"
            else:
                c_status = "COMPLETED"

            commit_path_str: str | None = None
            commit_id: str | None = None
            rev_seq: int | None = None
            if outcomes:
                c_path, envelope = commit_project_ack_outcomes(
                    config,
                    campaign_id=spec.campaign_id,
                    generation_id=gen_id,
                    action_outcomes=outcomes,
                    now_utc=ts,
                    verified=verified,
                    crash_after=crash_after,
                    _lock_held=True,
                )
                commit_path_str = str(c_path)
                commit_id = str(envelope["commit_id"])
                rev_seq = int(envelope["revision_seq"])

            campaign_summaries[spec.campaign_id] = CampaignCaptureSummary(
                campaign_id=spec.campaign_id,
                verified=verified,
                status=c_status,
                commit_id=commit_id,
                revision_seq=rev_seq,
                commit_path=commit_path_str,
                offered_count=len(all_opps),
                outcome_row_count=len(outcomes),
                gate_na_fail_open_count=fail_open_count,
                degraded_roots=degraded_roots,
            )

        overall_status: Literal["COMPLETED", "PARTIAL_DEGRADED", "BUSY_LOCK_CONTENTION", "FAILED"] = (
            "PARTIAL_DEGRADED" if any_degraded else "COMPLETED"
        )
        return ShadowCaptureReport(
            status=overall_status,
            generation_id=gen_id,
            capture_horizon_utc=eff_horizon,
            campaigns=campaign_summaries,
        )
    finally:
        lock.__exit__(None, None, None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="research.ops.shadow_capture",
        description="Deterministic bt7h_v3 shadow-capture runner and commit-log reconciler.",
    )
    parser.add_argument("--warehouse-dir", default=None, help="Override BT7H_WAREHOUSE_DIR")
    parser.add_argument("--mirror-dir", default=None, help="Override BT7H_MIRROR_DIR")
    parser.add_argument("--source-data-dir", default=None, help="Override BT7H_SOURCE_DATA_DIR")
    parser.add_argument("--capture-horizon-utc", type=int, default=None)
    parser.add_argument(
        "--backfill-inspected",
        action="store_true",
        help="Run inspected sanity backfill tagged INSPECTED_OCT_DEC_2026 (zero Clean OOS leakage)",
    )
    parser.add_argument(
        "--reconcile-only",
        action="store_true",
        help="Only replay unacknowledged sim/shadow_commits/ entries into DuckDB",
    )
    parser.add_argument("--campaigns", default=None, help="Comma-separated campaign IDs filter")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        config = load_archive_config(
            warehouse_dir=args.warehouse_dir,
            mirror_dir=args.mirror_dir,
            source_data_dir=args.source_data_dir,
        )
        if args.reconcile_only:
            cids = (
                [c.strip() for c in args.campaigns.split(",") if c.strip()]
                if args.campaigns
                else None
            )
            replayed = reconcile_shadow_commits(config, campaign_ids=cids)
            print(json.dumps({"status": "RECONCILED", "replayed": replayed}, indent=2, sort_keys=True))
            return 0

        specs = DEFAULT_V3_CAMPAIGN_SPECS
        if args.campaigns:
            wanted = {c.strip() for c in args.campaigns.split(",") if c.strip()}
            specs = tuple(s for s in DEFAULT_V3_CAMPAIGN_SPECS if s.campaign_id in wanted)

        report = run_shadow_capture(
            config,
            campaign_specs=specs,
            capture_horizon_utc=args.capture_horizon_utc,
            backfill_inspected=bool(args.backfill_inspected),
        )
        payload = {
            "status": report.status,
            "generation_id": report.generation_id,
            "capture_horizon_utc": report.capture_horizon_utc,
            "errors": list(report.errors),
            "campaigns": {
                cid: {
                    "verified": s.verified,
                    "status": s.status,
                    "commit_id": s.commit_id,
                    "revision_seq": s.revision_seq,
                    "commit_path": s.commit_path,
                    "offered_count": s.offered_count,
                    "outcome_row_count": s.outcome_row_count,
                    "gate_na_fail_open_count": s.gate_na_fail_open_count,
                    "degraded_roots": s.degraded_roots,
                }
                for cid, s in report.campaigns.items()
            },
        }
        print(json.dumps(payload, indent=2, sort_keys=True))
        if report.status == "BUSY_LOCK_CONTENTION":
            return 3
        return 0 if report.status in {"COMPLETED", "PARTIAL_DEGRADED"} else 1
    except ShadowCaptureError as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
