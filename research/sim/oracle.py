"""Independent Decimal-based pure scalar oracle for cross-checking research/sim/engine.py (F14, IG-05)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from typing import Literal


@dataclass(frozen=True)
class ScalarBar:
    """Minimal pure-scalar 1m OHLC bar (independent of engine/backend types)."""

    time: int
    open: float
    high: float
    low: float
    close: float


@dataclass(frozen=True)
class ScalarOracleResult:
    """Independent Decimal-verified single-action outcome."""

    anchor_policy: Literal["FIXED_OBSERVED_LEVEL", "TRANSLATED_ATR_BRACKET"]
    sl_ticks: int
    modeled_fill_to_stop_ticks: int
    one_c_modeled_risk_dollars: float
    qty: int
    initial_modeled_risk_dollars: float
    actual_entry_fill: float | None
    actual_sl_price: float | None
    actual_fill_to_stop_ticks: int | None
    tp_ticks: int | None
    tp_price: float | None
    exit_fill: float | None
    actual_entry_to_stop_risk_dollars: float | None
    entry_gap_risk_delta_dollars: float | None
    stop_gap_overrun_dollars: float | None
    net_pnl_dollars: float | None
    net_r_deployed: float | None
    opportunity_budget_return: float | None
    outcome_status: str
    exit_reason: str
    ambiguous_1m_bar: bool


def _d(x: float | int | str) -> Decimal:
    return Decimal(str(x))


def _ceil_int(val: Decimal) -> int:
    return int(val.to_integral_value(rounding=ROUND_CEILING))


def _floor_int(val: Decimal) -> int:
    return int(val.to_integral_value(rounding=ROUND_FLOOR))


def _round_int(val: Decimal) -> int:
    return int(val.to_integral_value(rounding=ROUND_HALF_UP))


def run_scalar_oracle(
    *,
    direction: Literal["LONG", "SHORT"],
    entry_mode: Literal["135m_atr", "45m_struct"],
    sizing_ref_price: float,
    atr_value: float,
    tick_size: float,
    tick_value: float,
    rt_commission: float,
    risk_budget_dollars: float,
    account_max_contracts: int,
    entry_slip_ticks: int,
    stop_slip_ticks: int,
    liquidation_slip_ticks: int,
    rr_target: float,
    order_eligible_utc: int,
    effective_flatten_utc: int,
    bars_1m: Sequence[ScalarBar],
    bar45_low: float | None = None,
    bar45_high: float | None = None,
    min_sl_ticks: int = 4,
) -> ScalarOracleResult:
    """Pure independent Decimal implementation of SPEC §6.0-§6.2 R5-A/R5-B execution physics."""
    tick = _d(tick_size)
    tval = _d(tick_value)
    comm = _d(rt_commission)
    budget = _d(risk_budget_dollars)
    ref = _d(sizing_ref_price)
    atr_d = _d(atr_value)
    e_slip = int(entry_slip_ticks)
    s_slip = int(stop_slip_ticks)
    l_slip = int(liquidation_slip_ticks)

    atr_ticks = _ceil_int(atr_d / tick)
    struct_stop: Decimal | None = None
    if entry_mode == "45m_struct":
        if direction == "LONG":
            assert bar45_low is not None
            struct_stop = _d(bar45_low) - tick
        else:
            assert bar45_high is not None
            struct_stop = _d(bar45_high) + tick
        struct_dist = _ceil_int(abs(ref - struct_stop) / tick)
        sl_ticks = max(struct_dist, atr_ticks, int(min_sl_ticks))
        anchor_policy: Literal["FIXED_OBSERVED_LEVEL", "TRANSLATED_ATR_BRACKET"] = (
            "FIXED_OBSERVED_LEVEL"
            if struct_dist >= max(atr_ticks, int(min_sl_ticks))
            else "TRANSLATED_ATR_BRACKET"
        )
    else:
        sl_ticks = max(int(min_sl_ticks), atr_ticks)
        anchor_policy = "TRANSLATED_ATR_BRACKET"

    modeled_entry = ref + tick * e_slip if direction == "LONG" else ref - tick * e_slip
    if anchor_policy == "FIXED_OBSERVED_LEVEL":
        assert struct_stop is not None
        modeled_fill_to_stop = _round_int(abs(modeled_entry - struct_stop) / tick)
    else:
        modeled_fill_to_stop = sl_ticks + e_slip

    one_c_risk = Decimal(modeled_fill_to_stop + s_slip) * tval + comm
    qty = min(int(account_max_contracts), max(0, _floor_int(budget / one_c_risk)))
    initial_risk = one_c_risk * qty

    if qty == 0:
        return ScalarOracleResult(
            anchor_policy=anchor_policy,
            sl_ticks=sl_ticks,
            modeled_fill_to_stop_ticks=modeled_fill_to_stop,
            one_c_modeled_risk_dollars=float(one_c_risk),
            qty=0,
            initial_modeled_risk_dollars=0.0,
            actual_entry_fill=None,
            actual_sl_price=None,
            actual_fill_to_stop_ticks=None,
            tp_ticks=None,
            tp_price=None,
            exit_fill=None,
            actual_entry_to_stop_risk_dollars=None,
            entry_gap_risk_delta_dollars=None,
            stop_gap_overrun_dollars=None,
            net_pnl_dollars=0.0,
            net_r_deployed=None,
            opportunity_budget_return=0.0,
            outcome_status="CAPITAL_REJECTED",
            exit_reason="CAPITAL_REJECTED",
            ambiguous_1m_bar=False,
        )

    elig_bars = sorted((b for b in bars_1m if b.time >= order_eligible_utc), key=lambda b: b.time)
    if not elig_bars:
        return ScalarOracleResult(
            anchor_policy=anchor_policy,
            sl_ticks=sl_ticks,
            modeled_fill_to_stop_ticks=modeled_fill_to_stop,
            one_c_modeled_risk_dollars=float(one_c_risk),
            qty=qty,
            initial_modeled_risk_dollars=float(initial_risk),
            actual_entry_fill=None,
            actual_sl_price=None,
            actual_fill_to_stop_ticks=None,
            tp_ticks=None,
            tp_price=None,
            exit_fill=None,
            actual_entry_to_stop_risk_dollars=None,
            entry_gap_risk_delta_dollars=None,
            stop_gap_overrun_dollars=None,
            net_pnl_dollars=None,
            net_r_deployed=None,
            opportunity_budget_return=None,
            outcome_status="DATA_UNRESOLVED",
            exit_reason="NO_EXECUTION_BARS",
            ambiguous_1m_bar=False,
        )

    entry_bar = elig_bars[0]
    a_open = _d(entry_bar.open)
    a_entry = a_open + tick * e_slip if direction == "LONG" else a_open - tick * e_slip

    if anchor_policy == "FIXED_OBSERVED_LEVEL":
        assert struct_stop is not None
        a_sl = struct_stop
        if (direction == "LONG" and a_open <= a_sl) or (direction == "SHORT" and a_open >= a_sl):
            return ScalarOracleResult(
                anchor_policy=anchor_policy,
                sl_ticks=sl_ticks,
                modeled_fill_to_stop_ticks=modeled_fill_to_stop,
                one_c_modeled_risk_dollars=float(one_c_risk),
                qty=qty,
                initial_modeled_risk_dollars=float(initial_risk),
                actual_entry_fill=None,
                actual_sl_price=float(a_sl),
                actual_fill_to_stop_ticks=None,
                tp_ticks=None,
                tp_price=None,
                exit_fill=None,
                actual_entry_to_stop_risk_dollars=None,
                entry_gap_risk_delta_dollars=None,
                stop_gap_overrun_dollars=None,
                net_pnl_dollars=0.0,
                net_r_deployed=None,
                opportunity_budget_return=0.0,
                outcome_status="CANCELLED_PRE_FILL_GAP_INVALIDATION",
                exit_reason="CANCELLED_PRE_FILL_GAP_INVALIDATION",
                ambiguous_1m_bar=False,
            )
        a_f2s = _round_int(abs(a_entry - a_sl) / tick)
        a_risk = (Decimal(a_f2s + s_slip) * tval + comm) * qty
        gap_delta = a_risk - initial_risk
    else:
        a_sl = a_open - tick * sl_ticks if direction == "LONG" else a_open + tick * sl_ticks
        a_f2s = sl_ticks + e_slip
        a_risk = initial_risk
        gap_delta = Decimal("0")

    tp_ticks = _ceil_int(_d(rr_target) * Decimal(a_f2s))
    tp_px = a_entry + tick * tp_ticks if direction == "LONG" else a_entry - tick * tp_ticks

    exit_fill: Decimal | None = None
    exit_reason = ""
    ambiguous = False
    for idx, bar in enumerate(elig_bars):
        bo, bh, bl = _d(bar.open), _d(bar.high), _d(bar.low)
        if bar.time >= effective_flatten_utc:
            exit_fill = bo - tick * l_slip if direction == "LONG" else bo + tick * l_slip
            exit_reason = "TIME_FLATTEN"
            break
        if idx > 0:
            if direction == "LONG" and bo <= a_sl:
                exit_fill = bo - tick * s_slip
                exit_reason = "STOP_GAP_OPEN"
                break
            if direction == "LONG" and bo >= tp_px:
                exit_fill = bo
                exit_reason = "TP_GAP_OPEN"
                break
            if direction == "SHORT" and bo >= a_sl:
                exit_fill = bo + tick * s_slip
                exit_reason = "STOP_GAP_OPEN"
                break
            if direction == "SHORT" and bo <= tp_px:
                exit_fill = bo
                exit_reason = "TP_GAP_OPEN"
                break
        sl_hit = (bl <= a_sl) if direction == "LONG" else (bh >= a_sl)
        tp_hit = (bh >= tp_px) if direction == "LONG" else (bl <= tp_px)
        if sl_hit and tp_hit:
            ambiguous = True
            exit_fill = a_sl - tick * s_slip if direction == "LONG" else a_sl + tick * s_slip
            exit_reason = "STOP_LOSS_AMBIGUOUS_PESSIMISTIC"
            break
        if sl_hit:
            exit_fill = a_sl - tick * s_slip if direction == "LONG" else a_sl + tick * s_slip
            exit_reason = "STOP_LOSS"
            break
        if tp_hit:
            exit_fill = tp_px
            exit_reason = "TAKE_PROFIT"
            break

    if exit_fill is None:
        return ScalarOracleResult(
            anchor_policy=anchor_policy,
            sl_ticks=sl_ticks,
            modeled_fill_to_stop_ticks=modeled_fill_to_stop,
            one_c_modeled_risk_dollars=float(one_c_risk),
            qty=qty,
            initial_modeled_risk_dollars=float(initial_risk),
            actual_entry_fill=float(a_entry),
            actual_sl_price=float(a_sl),
            actual_fill_to_stop_ticks=a_f2s,
            tp_ticks=tp_ticks,
            tp_price=float(tp_px),
            exit_fill=None,
            actual_entry_to_stop_risk_dollars=float(a_risk),
            entry_gap_risk_delta_dollars=float(gap_delta),
            stop_gap_overrun_dollars=None,
            net_pnl_dollars=None,
            net_r_deployed=None,
            opportunity_budget_return=None,
            outcome_status="DATA_UNRESOLVED",
            exit_reason="MISSING_FLATTEN_EXECUTION_BAR",
            ambiguous_1m_bar=False,
        )

    signed_ticks = (
        _round_int((exit_fill - a_entry) / tick)
        if direction == "LONG"
        else _round_int((a_entry - exit_fill) / tick)
    )
    net_pnl = Decimal(signed_ticks) * tval * qty - comm * qty
    overrun = max(Decimal("0"), (-net_pnl) - a_risk)
    net_r = float(net_pnl / a_risk) if a_risk > 0 else None
    opp_ret = float(net_pnl / budget)
    return ScalarOracleResult(
        anchor_policy=anchor_policy,
        sl_ticks=sl_ticks,
        modeled_fill_to_stop_ticks=modeled_fill_to_stop,
        one_c_modeled_risk_dollars=float(one_c_risk),
        qty=qty,
        initial_modeled_risk_dollars=float(initial_risk),
        actual_entry_fill=float(a_entry),
        actual_sl_price=float(a_sl),
        actual_fill_to_stop_ticks=a_f2s,
        tp_ticks=tp_ticks,
        tp_price=float(tp_px),
        exit_fill=float(exit_fill),
        actual_entry_to_stop_risk_dollars=float(a_risk),
        entry_gap_risk_delta_dollars=float(gap_delta),
        stop_gap_overrun_dollars=float(overrun),
        net_pnl_dollars=float(net_pnl),
        net_r_deployed=net_r,
        opportunity_budget_return=opp_ret,
        outcome_status="FILLED_CLOSED",
        exit_reason=exit_reason,
        ambiguous_1m_bar=ambiguous,
    )
