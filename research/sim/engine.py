"""WP3B Determinate R5 Simulator Engine: R5-A structural stops, R5-B causal anchors, 1m fills (F11, F14)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from research.archive.config import ensure_backend_engine_on_path
from research.features.policies import PolicyDefinitionRecord, assert_policy_executable
from research.sim.profiles import AccountCostProfile

ensure_backend_engine_on_path()

from app.engine.instruments import get_instrument_spec  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

AnchorPolicy = Literal["FIXED_OBSERVED_LEVEL", "TRANSLATED_ATR_BRACKET"]
TradeDirection = Literal["LONG", "SHORT"]

COUNTERFACTUAL_RR_GRID: tuple[float, ...] = (1.0, 1.25, 1.5, 2.0, 2.5)
_FLOAT_EPS = 1e-9


def _ceil_ticks(price_distance: float, tick_size: float) -> int:
    if price_distance < 0.0:
        raise ValueError(f"price_distance must be >= 0, got {price_distance}")
    raw = price_distance / tick_size
    nearest = round(raw)
    if abs(raw - nearest) <= _FLOAT_EPS:
        return int(nearest)
    return int(math.ceil(raw - _FLOAT_EPS))


def _round_ticks(price_distance: float, tick_size: float) -> int:
    return int(round(price_distance / tick_size))


def _snap_price(price: float, tick_size: float) -> float:
    return round(round(price / tick_size) * tick_size, 10)


@dataclass(frozen=True)
class StopAnchorPlan:
    """Causal R5-A / R5-B stop distance & anchor policy computed at order_eligible_utc."""

    sizing_ref_price: float
    anchor_policy: AnchorPolicy
    sl_ticks: int
    struct_stop_price: float | None
    struct_dist_ticks: int | None
    atr_dist_ticks: int


@dataclass(frozen=True)
class CausalSizingPlan:
    """Step-1 causal sizing frozen at order_eligible_utc (NEVER recalculated from actual_open)."""

    sizing_ref_price: float
    anchor_policy: AnchorPolicy
    sl_ticks: int
    modeled_entry_fill: float
    modeled_sl_price: float
    modeled_fill_to_stop_ticks: int
    one_c_modeled_risk_dollars: float
    qty: int
    initial_modeled_risk_dollars: float


@dataclass(frozen=True)
class ActionOutcomeRecord:
    """Complete determinate single-action simulation outcome (SPEC §6.2 & §8)."""

    campaign_id: str
    run_id: str
    opportunity_id: str
    event_id: str
    policy_id: str
    policy_spec_sha256: str
    profile_id: str
    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    source_kind: str
    root_symbol: str
    entry_timeframe: str
    rr_target: float
    trade_direction: TradeDirection
    anchor_policy: AnchorPolicy
    decision_time_utc: int
    order_eligible_utc: int
    processing_delay_sec: int
    effective_flatten_utc: int
    entry_bar_utc: int | None
    exit_bar_utc: int | None
    sizing_ref_price: float
    modeled_entry_fill: float
    modeled_sl_price: float
    sl_ticks: int
    modeled_fill_to_stop_ticks: int
    one_c_modeled_risk_dollars: float
    qty: int
    initial_modeled_risk_dollars: float
    actual_open: float | None
    actual_entry_fill: float | None
    actual_sl_price: float | None
    actual_fill_to_stop_ticks: int | None
    tp_ticks: int | None
    tp_price: float | None
    exit_fill: float | None
    actual_entry_to_stop_risk_dollars: float | None
    entry_gap_risk_delta_dollars: float | None
    stop_gap_overrun_dollars: float | None
    gross_pnl_dollars: float | None
    commission_dollars: float | None
    net_pnl_dollars: float | None
    net_r_deployed: float | None
    opportunity_budget_return: float | None
    outcome_status: str
    exit_reason: str
    ambiguous_1m_bar: bool
    created_at_utc: int

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "run_id": self.run_id,
            "opportunity_id": self.opportunity_id,
            "event_id": self.event_id,
            "policy_id": self.policy_id,
            "policy_spec_sha256": self.policy_spec_sha256,
            "profile_id": self.profile_id,
            "provider": self.provider,
            "live_mode": self.live_mode,
            "contract_id": self.contract_id,
            "timeframe": self.timeframe,
            "source_kind": self.source_kind,
            "root_symbol": self.root_symbol,
            "entry_timeframe": self.entry_timeframe,
            "rr_target": self.rr_target,
            "trade_direction": self.trade_direction,
            "anchor_policy": self.anchor_policy,
            "decision_time_utc": self.decision_time_utc,
            "order_eligible_utc": self.order_eligible_utc,
            "processing_delay_sec": self.processing_delay_sec,
            "effective_flatten_utc": self.effective_flatten_utc,
            "entry_bar_utc": self.entry_bar_utc,
            "exit_bar_utc": self.exit_bar_utc,
            "sizing_ref_price": self.sizing_ref_price,
            "modeled_entry_fill": self.modeled_entry_fill,
            "modeled_sl_price": self.modeled_sl_price,
            "sl_ticks": self.sl_ticks,
            "modeled_fill_to_stop_ticks": self.modeled_fill_to_stop_ticks,
            "one_c_modeled_risk_dollars": self.one_c_modeled_risk_dollars,
            "qty": self.qty,
            "initial_modeled_risk_dollars": self.initial_modeled_risk_dollars,
            "actual_open": self.actual_open,
            "actual_entry_fill": self.actual_entry_fill,
            "actual_sl_price": self.actual_sl_price,
            "actual_fill_to_stop_ticks": self.actual_fill_to_stop_ticks,
            "tp_ticks": self.tp_ticks,
            "tp_price": self.tp_price,
            "exit_fill": self.exit_fill,
            "actual_entry_to_stop_risk_dollars": self.actual_entry_to_stop_risk_dollars,
            "entry_gap_risk_delta_dollars": self.entry_gap_risk_delta_dollars,
            "stop_gap_overrun_dollars": self.stop_gap_overrun_dollars,
            "gross_pnl_dollars": self.gross_pnl_dollars,
            "commission_dollars": self.commission_dollars,
            "net_pnl_dollars": self.net_pnl_dollars,
            "net_r_deployed": self.net_r_deployed,
            "opportunity_budget_return": self.opportunity_budget_return,
            "outcome_status": self.outcome_status,
            "exit_reason": self.exit_reason,
            "ambiguous_1m_bar": self.ambiguous_1m_bar,
            "created_at_utc": self.created_at_utc,
        }


def compute_135m_atr_stop_plan(
    *,
    bar135_close: float,
    atr_135m: float,
    tick_size: float,
    min_sl_ticks: int = 4,
) -> StopAnchorPlan:
    """SPEC §6.0 135m ATR bracket: sl_ticks = max(4, ceil(ATR(5)_135m / tick_size)), TRANSLATED_ATR_BRACKET."""
    atr_ticks = _ceil_ticks(float(atr_135m), float(tick_size))
    sl_ticks = max(int(min_sl_ticks), atr_ticks)
    return StopAnchorPlan(
        sizing_ref_price=float(bar135_close),
        anchor_policy="TRANSLATED_ATR_BRACKET",
        sl_ticks=sl_ticks,
        struct_stop_price=None,
        struct_dist_ticks=None,
        atr_dist_ticks=atr_ticks,
    )


def compute_45m_structural_stop_plan(
    *,
    direction: TradeDirection,
    bar45_low: float,
    bar45_high: float,
    bar45_close: float,
    atr_45m: float,
    tick_size: float,
    min_sl_ticks: int = 4,
) -> StopAnchorPlan:
    """R5-A direction-aware 45m structural stop & anchor selection (SPEC §6.0)."""
    tick = float(tick_size)
    ref = float(bar45_close)
    if direction == "LONG":
        struct_stop = _snap_price(float(bar45_low) - tick, tick)
    elif direction == "SHORT":
        struct_stop = _snap_price(float(bar45_high) + tick, tick)
    else:
        raise ValueError(f"Unsupported trade direction: {direction!r}")

    struct_dist = _ceil_ticks(abs(ref - struct_stop), tick)
    atr_dist = _ceil_ticks(float(atr_45m), tick)
    sl_ticks = max(struct_dist, atr_dist, int(min_sl_ticks))

    anchor_policy: AnchorPolicy = (
        "FIXED_OBSERVED_LEVEL"
        if struct_dist >= max(atr_dist, int(min_sl_ticks))
        else "TRANSLATED_ATR_BRACKET"
    )
    return StopAnchorPlan(
        sizing_ref_price=ref,
        anchor_policy=anchor_policy,
        sl_ticks=sl_ticks,
        struct_stop_price=struct_stop,
        struct_dist_ticks=struct_dist,
        atr_dist_ticks=atr_dist,
    )


def compute_causal_sizing_plan(
    *,
    root_symbol: str,
    direction: TradeDirection,
    stop_plan: StopAnchorPlan,
    profile: AccountCostProfile,
    cost_stress_multiplier: float = 1.0,
) -> CausalSizingPlan:
    """SPEC §6.2 Step 1: Freeze qty strictly at order_eligible_utc from causal sizing_ref_price."""
    spec = get_instrument_spec(root_symbol)
    tick_size = float(spec.tick_size)
    tick_value = float(spec.tick_value)
    rt_comm = profile.round_turn_fee(root_symbol) * float(cost_stress_multiplier)
    entry_slip = int(profile.entry_slip_ticks)
    stop_slip = int(profile.stop_slip_ticks)

    ref = float(stop_plan.sizing_ref_price)
    if direction == "LONG":
        modeled_entry = _snap_price(ref + entry_slip * tick_size, tick_size)
    else:
        modeled_entry = _snap_price(ref - entry_slip * tick_size, tick_size)

    if stop_plan.anchor_policy == "FIXED_OBSERVED_LEVEL":
        if stop_plan.struct_stop_price is None:
            raise ValueError("FIXED_OBSERVED_LEVEL requires struct_stop_price")
        modeled_sl = float(stop_plan.struct_stop_price)
        modeled_fill_to_stop = _round_ticks(abs(modeled_entry - modeled_sl), tick_size)
    else:
        if direction == "LONG":
            modeled_sl = _snap_price(ref - stop_plan.sl_ticks * tick_size, tick_size)
        else:
            modeled_sl = _snap_price(ref + stop_plan.sl_ticks * tick_size, tick_size)
        modeled_fill_to_stop = int(stop_plan.sl_ticks) + entry_slip

    one_c_risk = (modeled_fill_to_stop + stop_slip) * tick_value + rt_comm
    if one_c_risk <= 0.0:
        raise ValueError(f"one_c_modeled_risk_dollars must be > 0, got {one_c_risk}")

    qty = min(
        int(profile.account_max_contracts),
        int(math.floor(float(profile.risk_budget_dollars) / one_c_risk + _FLOAT_EPS)),
    )
    qty = max(0, qty)
    initial_risk = one_c_risk * qty

    return CausalSizingPlan(
        sizing_ref_price=ref,
        anchor_policy=stop_plan.anchor_policy,
        sl_ticks=stop_plan.sl_ticks,
        modeled_entry_fill=modeled_entry,
        modeled_sl_price=modeled_sl,
        modeled_fill_to_stop_ticks=modeled_fill_to_stop,
        one_c_modeled_risk_dollars=one_c_risk,
        qty=qty,
        initial_modeled_risk_dollars=initial_risk,
    )


def simulate_single_action(
    *,
    campaign_id: str,
    run_id: str,
    opportunity_id: str,
    event_id: str,
    policy: PolicyDefinitionRecord,
    profile: AccountCostProfile,
    provider: str,
    live_mode: bool,
    contract_id: str,
    source_kind: str,
    root_symbol: str,
    entry_timeframe: str,
    direction: TradeDirection,
    stop_plan: StopAnchorPlan,
    rr_target: float,
    decision_time_utc: int,
    order_eligible_utc: int,
    processing_delay_sec: int,
    effective_flatten_utc: int,
    bars_1m: Sequence[OHLCVBar],
    cost_stress_multiplier: float = 1.0,
    now_utc: int | None = None,
) -> ActionOutcomeRecord:
    """Simulate one determinate trade action with R5-A/R5-B anchors and 1m intrabar fills."""
    assert_policy_executable(policy)
    ts_created = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    spec = get_instrument_spec(root_symbol)
    tick_size = float(spec.tick_size)
    tick_value = float(spec.tick_value)
    rt_comm = profile.round_turn_fee(root_symbol) * float(cost_stress_multiplier)
    entry_slip = int(profile.entry_slip_ticks)
    stop_slip = int(profile.stop_slip_ticks)
    liq_slip = int(profile.liquidation_slip_ticks)

    sizing = compute_causal_sizing_plan(
        root_symbol=root_symbol,
        direction=direction,
        stop_plan=stop_plan,
        profile=profile,
        cost_stress_multiplier=cost_stress_multiplier,
    )

    def _terminal_no_fill(
        *,
        status: str,
        reason: str,
        entry_bar_utc: int | None = None,
        actual_open: float | None = None,
        actual_sl_price: float | None = None,
    ) -> ActionOutcomeRecord:
        return ActionOutcomeRecord(
            campaign_id=campaign_id,
            run_id=run_id,
            opportunity_id=opportunity_id,
            event_id=event_id,
            policy_id=policy.policy_id,
            policy_spec_sha256=policy.policy_spec_sha256,
            profile_id=profile.profile_id,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            timeframe="135m",
            source_kind=source_kind,
            root_symbol=root_symbol.strip().upper(),
            entry_timeframe=entry_timeframe,
            rr_target=float(rr_target),
            trade_direction=direction,
            anchor_policy=sizing.anchor_policy,
            decision_time_utc=int(decision_time_utc),
            order_eligible_utc=int(order_eligible_utc),
            processing_delay_sec=int(processing_delay_sec),
            effective_flatten_utc=int(effective_flatten_utc),
            entry_bar_utc=entry_bar_utc,
            exit_bar_utc=None,
            sizing_ref_price=sizing.sizing_ref_price,
            modeled_entry_fill=sizing.modeled_entry_fill,
            modeled_sl_price=sizing.modeled_sl_price,
            sl_ticks=sizing.sl_ticks,
            modeled_fill_to_stop_ticks=sizing.modeled_fill_to_stop_ticks,
            one_c_modeled_risk_dollars=sizing.one_c_modeled_risk_dollars,
            qty=sizing.qty,
            initial_modeled_risk_dollars=sizing.initial_modeled_risk_dollars,
            actual_open=actual_open,
            actual_entry_fill=None,
            actual_sl_price=actual_sl_price,
            actual_fill_to_stop_ticks=None,
            tp_ticks=None,
            tp_price=None,
            exit_fill=None,
            actual_entry_to_stop_risk_dollars=None,
            entry_gap_risk_delta_dollars=None,
            stop_gap_overrun_dollars=None,
            gross_pnl_dollars=0.0 if status != "DATA_UNRESOLVED" else None,
            commission_dollars=0.0 if status != "DATA_UNRESOLVED" else None,
            net_pnl_dollars=0.0 if status != "DATA_UNRESOLVED" else None,
            net_r_deployed=None,
            opportunity_budget_return=0.0 if status != "DATA_UNRESOLVED" else None,
            outcome_status=status,
            exit_reason=reason,
            ambiguous_1m_bar=False,
            created_at_utc=ts_created,
        )

    if sizing.qty == 0:
        return _terminal_no_fill(
            status="CAPITAL_REJECTED",
            reason=f"qty == 0 (one_c_modeled_risk_dollars={sizing.one_c_modeled_risk_dollars:.2f} > {profile.risk_budget_dollars:.2f})",
        )

    if order_eligible_utc >= effective_flatten_utc:
        return _terminal_no_fill(
            status="EXPIRED_PAST_FLATTEN",
            reason="order_eligible_utc >= effective_flatten_utc",
        )

    ordered_1m = sorted(
        (b for b in bars_1m if b.is_closed and b.time >= order_eligible_utc),
        key=lambda b: b.time,
    )
    if not ordered_1m:
        return _terminal_no_fill(
            status="DATA_UNRESOLVED",
            reason="No closed 1m execution bars at or after order_eligible_utc",
        )

    entry_bar = ordered_1m[0]
    if entry_bar.time >= effective_flatten_utc:
        return _terminal_no_fill(
            status="EXPIRED_PAST_FLATTEN",
            reason="First eligible 1m bar is at or after effective_flatten_utc",
        )

    actual_open = float(entry_bar.open)
    if direction == "LONG":
        actual_entry_fill = _snap_price(actual_open + entry_slip * tick_size, tick_size)
    else:
        actual_entry_fill = _snap_price(actual_open - entry_slip * tick_size, tick_size)

    if sizing.anchor_policy == "FIXED_OBSERVED_LEVEL":
        assert stop_plan.struct_stop_price is not None
        actual_sl_price = float(stop_plan.struct_stop_price)
        if (direction == "LONG" and actual_open <= actual_sl_price) or (
            direction == "SHORT" and actual_open >= actual_sl_price
        ):
            return _terminal_no_fill(
                status="CANCELLED_PRE_FILL_GAP_INVALIDATION",
                reason="Pre-fill open gapped through FIXED_OBSERVED_LEVEL structural stop",
                entry_bar_utc=int(entry_bar.time),
                actual_open=actual_open,
                actual_sl_price=actual_sl_price,
            )
        actual_fill_to_stop_ticks = _round_ticks(abs(actual_entry_fill - actual_sl_price), tick_size)
        actual_entry_to_stop_risk = (
            (actual_fill_to_stop_ticks + stop_slip) * tick_value + rt_comm
        ) * sizing.qty
        entry_gap_delta = actual_entry_to_stop_risk - sizing.initial_modeled_risk_dollars
    else:
        if direction == "LONG":
            actual_sl_price = _snap_price(actual_open - sizing.sl_ticks * tick_size, tick_size)
        else:
            actual_sl_price = _snap_price(actual_open + sizing.sl_ticks * tick_size, tick_size)
        actual_fill_to_stop_ticks = sizing.sl_ticks + entry_slip
        actual_entry_to_stop_risk = sizing.initial_modeled_risk_dollars
        entry_gap_delta = 0.0

    tp_ticks = int(math.ceil(float(rr_target) * actual_fill_to_stop_ticks - _FLOAT_EPS))
    if direction == "LONG":
        tp_price = _snap_price(actual_entry_fill + tp_ticks * tick_size, tick_size)
    else:
        tp_price = _snap_price(actual_entry_fill - tp_ticks * tick_size, tick_size)

    # Walk 1m bars chronologically from entry_bar onward
    exit_bar_utc: int | None = None
    exit_fill: float | None = None
    exit_reason = ""
    ambiguous_1m_bar = False

    for idx, bar in enumerate(ordered_1m):
        b_open = float(bar.open)
        b_high = float(bar.high)
        b_low = float(bar.low)

        # Hard flatten at effective_flatten_utc (never hold across halt)
        if bar.time >= effective_flatten_utc:
            exit_bar_utc = int(bar.time)
            exit_fill = _snap_price(
                b_open - liq_slip * tick_size if direction == "LONG" else b_open + liq_slip * tick_size,
                tick_size,
            )
            exit_reason = "TIME_FLATTEN"
            break

        # Known bar.open gaps evaluated BEFORE [bar.low, bar.high] on subsequent bars
        if idx > 0:
            if direction == "LONG":
                if b_open <= actual_sl_price:
                    exit_bar_utc = int(bar.time)
                    exit_fill = _snap_price(b_open - stop_slip * tick_size, tick_size)
                    exit_reason = "STOP_GAP_OPEN"
                    break
                if b_open >= tp_price:
                    exit_bar_utc = int(bar.time)
                    exit_fill = b_open  # Resting Limit TP fills at limit or better
                    exit_reason = "TP_GAP_OPEN"
                    break
            else:
                if b_open >= actual_sl_price:
                    exit_bar_utc = int(bar.time)
                    exit_fill = _snap_price(b_open + stop_slip * tick_size, tick_size)
                    exit_reason = "STOP_GAP_OPEN"
                    break
                if b_open <= tp_price:
                    exit_bar_utc = int(bar.time)
                    exit_fill = b_open
                    exit_reason = "TP_GAP_OPEN"
                    break

        if direction == "LONG":
            sl_hit = b_low <= actual_sl_price
            tp_hit = b_high >= tp_price
        else:
            sl_hit = b_high >= actual_sl_price
            tp_hit = b_low <= tp_price

        if sl_hit and tp_hit:
            ambiguous_1m_bar = True
            exit_bar_utc = int(bar.time)
            exit_fill = _snap_price(
                actual_sl_price - stop_slip * tick_size
                if direction == "LONG"
                else actual_sl_price + stop_slip * tick_size,
                tick_size,
            )
            exit_reason = "STOP_LOSS_AMBIGUOUS_PESSIMISTIC"
            break
        if sl_hit:
            exit_bar_utc = int(bar.time)
            exit_fill = _snap_price(
                actual_sl_price - stop_slip * tick_size
                if direction == "LONG"
                else actual_sl_price + stop_slip * tick_size,
                tick_size,
            )
            exit_reason = "STOP_LOSS"
            break
        if tp_hit:
            exit_bar_utc = int(bar.time)
            exit_fill = tp_price  # Resting Limit TP: zero adverse exit slippage
            exit_reason = "TAKE_PROFIT"
            break

    if exit_fill is None or exit_bar_utc is None:
        return ActionOutcomeRecord(
            campaign_id=campaign_id,
            run_id=run_id,
            opportunity_id=opportunity_id,
            event_id=event_id,
            policy_id=policy.policy_id,
            policy_spec_sha256=policy.policy_spec_sha256,
            profile_id=profile.profile_id,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            timeframe="135m",
            source_kind=source_kind,
            root_symbol=root_symbol.strip().upper(),
            entry_timeframe=entry_timeframe,
            rr_target=float(rr_target),
            trade_direction=direction,
            anchor_policy=sizing.anchor_policy,
            decision_time_utc=int(decision_time_utc),
            order_eligible_utc=int(order_eligible_utc),
            processing_delay_sec=int(processing_delay_sec),
            effective_flatten_utc=int(effective_flatten_utc),
            entry_bar_utc=int(entry_bar.time),
            exit_bar_utc=None,
            sizing_ref_price=sizing.sizing_ref_price,
            modeled_entry_fill=sizing.modeled_entry_fill,
            modeled_sl_price=sizing.modeled_sl_price,
            sl_ticks=sizing.sl_ticks,
            modeled_fill_to_stop_ticks=sizing.modeled_fill_to_stop_ticks,
            one_c_modeled_risk_dollars=sizing.one_c_modeled_risk_dollars,
            qty=sizing.qty,
            initial_modeled_risk_dollars=sizing.initial_modeled_risk_dollars,
            actual_open=actual_open,
            actual_entry_fill=actual_entry_fill,
            actual_sl_price=actual_sl_price,
            actual_fill_to_stop_ticks=actual_fill_to_stop_ticks,
            tp_ticks=tp_ticks,
            tp_price=tp_price,
            exit_fill=None,
            actual_entry_to_stop_risk_dollars=actual_entry_to_stop_risk,
            entry_gap_risk_delta_dollars=entry_gap_delta,
            stop_gap_overrun_dollars=None,
            gross_pnl_dollars=None,
            commission_dollars=None,
            net_pnl_dollars=None,
            net_r_deployed=None,
            opportunity_budget_return=None,
            outcome_status="DATA_UNRESOLVED",
            exit_reason="MISSING_FLATTEN_EXECUTION_BAR",
            ambiguous_1m_bar=False,
            created_at_utc=ts_created,
        )

    signed_ticks = (
        _round_ticks(exit_fill - actual_entry_fill, tick_size)
        if direction == "LONG"
        else _round_ticks(actual_entry_fill - exit_fill, tick_size)
    )
    gross_pnl = signed_ticks * tick_value * sizing.qty
    commission = rt_comm * sizing.qty
    net_pnl = gross_pnl - commission
    stop_gap_overrun = max(0.0, (-net_pnl) - actual_entry_to_stop_risk)
    net_r = (net_pnl / actual_entry_to_stop_risk) if actual_entry_to_stop_risk > 0.0 else None
    opp_return = net_pnl / float(profile.risk_budget_dollars)

    return ActionOutcomeRecord(
        campaign_id=campaign_id,
        run_id=run_id,
        opportunity_id=opportunity_id,
        event_id=event_id,
        policy_id=policy.policy_id,
        policy_spec_sha256=policy.policy_spec_sha256,
        profile_id=profile.profile_id,
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        timeframe="135m",
        source_kind=source_kind,
        root_symbol=root_symbol.strip().upper(),
        entry_timeframe=entry_timeframe,
        rr_target=float(rr_target),
        trade_direction=direction,
        anchor_policy=sizing.anchor_policy,
        decision_time_utc=int(decision_time_utc),
        order_eligible_utc=int(order_eligible_utc),
        processing_delay_sec=int(processing_delay_sec),
        effective_flatten_utc=int(effective_flatten_utc),
        entry_bar_utc=int(entry_bar.time),
        exit_bar_utc=exit_bar_utc,
        sizing_ref_price=sizing.sizing_ref_price,
        modeled_entry_fill=sizing.modeled_entry_fill,
        modeled_sl_price=sizing.modeled_sl_price,
        sl_ticks=sizing.sl_ticks,
        modeled_fill_to_stop_ticks=sizing.modeled_fill_to_stop_ticks,
        one_c_modeled_risk_dollars=sizing.one_c_modeled_risk_dollars,
        qty=sizing.qty,
        initial_modeled_risk_dollars=sizing.initial_modeled_risk_dollars,
        actual_open=actual_open,
        actual_entry_fill=actual_entry_fill,
        actual_sl_price=actual_sl_price,
        actual_fill_to_stop_ticks=actual_fill_to_stop_ticks,
        tp_ticks=tp_ticks,
        tp_price=tp_price,
        exit_fill=exit_fill,
        actual_entry_to_stop_risk_dollars=actual_entry_to_stop_risk,
        entry_gap_risk_delta_dollars=entry_gap_delta,
        stop_gap_overrun_dollars=stop_gap_overrun,
        gross_pnl_dollars=gross_pnl,
        commission_dollars=commission,
        net_pnl_dollars=net_pnl,
        net_r_deployed=net_r,
        opportunity_budget_return=opp_return,
        outcome_status="FILLED_CLOSED",
        exit_reason=exit_reason,
        ambiguous_1m_bar=ambiguous_1m_bar,
        created_at_utc=ts_created,
    )


def simulate_counterfactual_grid(
    *,
    campaign_id: str,
    run_id: str,
    opportunity_id: str,
    event_id: str,
    policy: PolicyDefinitionRecord,
    profile: AccountCostProfile,
    provider: str,
    live_mode: bool,
    contract_id: str,
    source_kind: str,
    root_symbol: str,
    direction: TradeDirection,
    plans_by_entry_tf: dict[str, tuple[StopAnchorPlan, int, int]],
    processing_delay_sec: int,
    effective_flatten_utc: int,
    bars_1m: Sequence[OHLCVBar],
    rr_grid: Sequence[float] = COUNTERFACTUAL_RR_GRID,
    now_utc: int | None = None,
) -> list[ActionOutcomeRecord]:
    """Simulate {135m, 45m_post135} x RR grid strictly for complete/enabled policies (SPEC §6.0)."""
    assert_policy_executable(policy)
    outcomes: list[ActionOutcomeRecord] = []
    for entry_tf, (stop_plan, dec_utc, elig_utc) in plans_by_entry_tf.items():
        if entry_tf not in {"135m", "45m_post135"}:
            raise ValueError(
                f"Unsupported counterfactual entry_timeframe {entry_tf!r}; "
                "pre-135m 15m early entry is OPTIONAL_LATER and barred."
            )
        for rr in rr_grid:
            outcomes.append(
                simulate_single_action(
                    campaign_id=campaign_id,
                    run_id=run_id,
                    opportunity_id=opportunity_id,
                    event_id=event_id,
                    policy=policy,
                    profile=profile,
                    provider=provider,
                    live_mode=live_mode,
                    contract_id=contract_id,
                    source_kind=source_kind,
                    root_symbol=root_symbol,
                    entry_timeframe=entry_tf,
                    direction=direction,
                    stop_plan=stop_plan,
                    rr_target=float(rr),
                    decision_time_utc=dec_utc,
                    order_eligible_utc=elig_utc,
                    processing_delay_sec=processing_delay_sec,
                    effective_flatten_utc=effective_flatten_utc,
                    bars_1m=bars_1m,
                    now_utc=now_utc,
                )
            )
    return outcomes
