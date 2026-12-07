"""WP3B Fit-Before-Reservation Portfolio Arbitration & Chronological 1m Open-Equity DLL/MLL Ledger (R5-C, F15)."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    ensure_archive_schema,
    open_catalog,
    project_action_outcome_to_catalog,
    project_equity_ledger_row_to_catalog,
    project_portfolio_run_to_catalog,
)
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import _atomic_write_json
from research.features.policies import PolicyDefinitionRecord, assert_policy_executable
from research.sim.engine import (
    ActionOutcomeRecord,
    StopAnchorPlan,
    TradeDirection,
    _round_ticks,
    _snap_price,
    compute_causal_sizing_plan,
)
from research.sim.profiles import AccountCostProfile, compute_session_eod_settlement_utc

ensure_backend_engine_on_path()

from app.engine.instruments import get_instrument_spec  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import session_trading_date  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

DEFAULT_SYMBOL_RANK: dict[str, int] = {"MES": 0, "MYM": 1, "MNQ": 2}
_FLOAT_EPS = 1e-9


@dataclass(frozen=True)
class PortfolioCandidate:
    """Candidate equity-index trade offered to chronological fit-before-reservation arbitration."""

    opportunity_id: str
    event_id: str
    provider: str
    live_mode: bool
    contract_id: str
    source_kind: str
    root_symbol: str
    entry_timeframe: str
    direction: TradeDirection
    stop_plan: StopAnchorPlan
    rr_target: float
    decision_time_utc: int
    order_eligible_utc: int
    processing_delay_sec: int
    effective_flatten_utc: int
    zone_id: str
    zone_activated_at_close_utc: int
    touch_num: int = 1
    feature_eligible: bool = True
    ineligibility_reason: str | None = None


@dataclass(frozen=True)
class EquityLedgerRow:
    """Single chronological 1m open-equity DLL/MLL observation (SPEC §6.1 R5-C)."""

    run_id: str
    campaign_id: str
    bar_time_utc: int
    session_date: str
    closed_balance: float
    closed_session_realized_pnl: float
    open_trade_worst_adverse_pnl_net: float
    intraday_session_equity_pnl: float
    intraday_equity_balance: float
    eod_hwm_balance: float
    mll_floor_balance: float
    dll_breached: bool
    mll_blown: bool
    ambiguous_account_limit_bar: bool
    event_note: str

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "campaign_id": self.campaign_id,
            "bar_time_utc": self.bar_time_utc,
            "session_date": self.session_date,
            "closed_balance": self.closed_balance,
            "closed_session_realized_pnl": self.closed_session_realized_pnl,
            "open_trade_worst_adverse_pnl_net": self.open_trade_worst_adverse_pnl_net,
            "intraday_session_equity_pnl": self.intraday_session_equity_pnl,
            "intraday_equity_balance": self.intraday_equity_balance,
            "eod_hwm_balance": self.eod_hwm_balance,
            "mll_floor_balance": self.mll_floor_balance,
            "dll_breached": self.dll_breached,
            "mll_blown": self.mll_blown,
            "ambiguous_account_limit_bar": self.ambiguous_account_limit_bar,
            "event_note": self.event_note,
        }


@dataclass(frozen=True)
class PortfolioRunSummary:
    """Summary and funnel counters for a chronological WP3B portfolio simulation run."""

    run_id: str
    campaign_id: str
    policy_id: str
    policy_spec_sha256: str
    profile_id: str
    processing_delay_sec: int
    offered_count: int
    pre_filtered_count: int
    arbitration_rejected_count: int
    filled_count: int
    dll_breach_count: int
    mll_blown: bool
    starting_balance: float
    ending_balance: float
    total_net_pnl_dollars: float
    funnel: Mapping[str, int]
    outcomes: tuple[ActionOutcomeRecord, ...]
    equity_ledger: tuple[EquityLedgerRow, ...]
    created_at_utc: int

    def to_catalog_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "campaign_id": self.campaign_id,
            "policy_id": self.policy_id,
            "policy_spec_sha256": self.policy_spec_sha256,
            "profile_id": self.profile_id,
            "processing_delay_sec": self.processing_delay_sec,
            "offered_count": self.offered_count,
            "pre_filtered_count": self.pre_filtered_count,
            "arbitration_rejected_count": self.arbitration_rejected_count,
            "filled_count": self.filled_count,
            "dll_breach_count": self.dll_breach_count,
            "mll_blown": self.mll_blown,
            "starting_balance": self.starting_balance,
            "ending_balance": self.ending_balance,
            "total_net_pnl_dollars": self.total_net_pnl_dollars,
            "funnel_json": json.dumps(dict(sorted(self.funnel.items())), sort_keys=True, separators=(",", ":")),
            "created_at_utc": self.created_at_utc,
        }


@dataclass
class _OpenPosition:
    candidate: PortfolioCandidate
    sizing_ref_price: float
    modeled_entry_fill: float
    modeled_sl_price: float
    sl_ticks: int
    modeled_fill_to_stop_ticks: int
    one_c_modeled_risk: float
    qty: int
    initial_modeled_risk: float
    anchor_policy: str
    entry_bar_utc: int
    actual_open: float
    actual_entry_fill: float
    actual_sl_price: float
    actual_fill_to_stop_ticks: int
    tp_ticks: int
    tp_price: float
    actual_entry_to_stop_risk: float
    entry_gap_risk_delta: float
    tick_size: float
    tick_value: float
    rt_comm: float


def _rank_key(cand: PortfolioCandidate) -> tuple[int, int, int, str, str]:
    sym_rank = DEFAULT_SYMBOL_RANK.get(cand.root_symbol.strip().upper(), 99)
    return (
        sym_rank,
        int(cand.touch_num),
        int(cand.zone_activated_at_close_utc),
        cand.zone_id,
        cand.event_id,
    )


def _worst_adverse_pnl_net(
    pos: _OpenPosition,
    bar: OHLCVBar,
    liq_slip_ticks: int,
) -> tuple[float, float]:
    """Compute worst intrabar open-trade P&L net of 1t exit liquidation slip and RT fee."""
    if pos.candidate.direction == "LONG":
        adverse_exit = _snap_price(float(bar.low) - liq_slip_ticks * pos.tick_size, pos.tick_size)
        signed_ticks = _round_ticks(adverse_exit - pos.actual_entry_fill, pos.tick_size)
    else:
        adverse_exit = _snap_price(float(bar.high) + liq_slip_ticks * pos.tick_size, pos.tick_size)
        signed_ticks = _round_ticks(pos.actual_entry_fill - adverse_exit, pos.tick_size)
    net_pnl = signed_ticks * pos.tick_value * pos.qty - pos.rt_comm * pos.qty
    return net_pnl, adverse_exit


def run_portfolio_simulation(
    *,
    campaign_id: str,
    run_id: str,
    policy: PolicyDefinitionRecord,
    profile: AccountCostProfile,
    candidates: Sequence[PortfolioCandidate],
    bars_1m_by_symbol: Mapping[str, Sequence[OHLCVBar]],
    processing_delay_sec: int = 0,
    initial_closed_session_pnl: float = 0.0,
    now_utc: int | None = None,
) -> PortfolioRunSummary:
    """Chronological 1m portfolio simulator with fit-before-reservation and R5-C DLL/MLL ledger."""
    assert_policy_executable(policy)
    ts_created = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)

    # Index 1m bars by symbol and collect unified chronological 1m clock
    bar_maps: dict[str, dict[int, OHLCVBar]] = {}
    all_times: set[int] = set()
    for sym, seq in bars_1m_by_symbol.items():
        s_up = sym.strip().upper()
        bmap = {b.time: b for b in seq if b.is_closed}
        bar_maps[s_up] = bmap
        all_times.update(bmap.keys())
    timeline = sorted(all_times)

    # Map candidates to their first eligible 1m bar time
    candidates_by_bar: dict[int, list[PortfolioCandidate]] = {}
    outcomes: list[ActionOutcomeRecord] = []
    funnel: dict[str, int] = {
        "offered": len(candidates),
        "pre_filtered_ineligible": 0,
        "pre_filtered_capital_rejected": 0,
        "pre_filtered_expired": 0,
        "pre_filtered_prefill_gap": 0,
        "pre_filtered_zone_filled": 0,
        "pre_filtered_dll_blocked": 0,
        "pre_filtered_mll_blown": 0,
        "arbitration_slot_busy": 0,
        "arbitration_rank_lost": 0,
        "filled": 0,
        "dll_breach_liquidations": 0,
        "mll_blown_events": 0,
    }

    def _emit_rejected(
        cand: PortfolioCandidate,
        *,
        status: str,
        reason: str,
        sizing_qty: int = 0,
        one_c_risk: float = 0.0,
        initial_risk: float = 0.0,
        modeled_entry: float | None = None,
        modeled_sl: float | None = None,
        modeled_f2s: int = 0,
        entry_bar_utc: int | None = None,
        actual_open: float | None = None,
        actual_sl: float | None = None,
    ) -> None:
        outcomes.append(
            ActionOutcomeRecord(
                campaign_id=campaign_id,
                run_id=run_id,
                opportunity_id=cand.opportunity_id,
                event_id=cand.event_id,
                policy_id=policy.policy_id,
                policy_spec_sha256=policy.policy_spec_sha256,
                profile_id=profile.profile_id,
                provider=cand.provider,
                live_mode=cand.live_mode,
                contract_id=cand.contract_id,
                timeframe="135m",
                source_kind=cand.source_kind,
                root_symbol=cand.root_symbol.strip().upper(),
                entry_timeframe=cand.entry_timeframe,
                rr_target=float(cand.rr_target),
                trade_direction=cand.direction,
                anchor_policy=cand.stop_plan.anchor_policy,
                decision_time_utc=int(cand.decision_time_utc),
                order_eligible_utc=int(cand.order_eligible_utc),
                processing_delay_sec=int(cand.processing_delay_sec),
                effective_flatten_utc=int(cand.effective_flatten_utc),
                entry_bar_utc=entry_bar_utc,
                exit_bar_utc=None,
                sizing_ref_price=cand.stop_plan.sizing_ref_price,
                modeled_entry_fill=(
                    modeled_entry if modeled_entry is not None else cand.stop_plan.sizing_ref_price
                ),
                modeled_sl_price=(
                    modeled_sl if modeled_sl is not None else cand.stop_plan.sizing_ref_price
                ),
                sl_ticks=cand.stop_plan.sl_ticks,
                modeled_fill_to_stop_ticks=modeled_f2s,
                one_c_modeled_risk_dollars=one_c_risk,
                qty=sizing_qty,
                initial_modeled_risk_dollars=initial_risk,
                actual_open=actual_open,
                actual_entry_fill=None,
                actual_sl_price=actual_sl,
                actual_fill_to_stop_ticks=None,
                tp_ticks=None,
                tp_price=None,
                exit_fill=None,
                actual_entry_to_stop_risk_dollars=None,
                entry_gap_risk_delta_dollars=None,
                stop_gap_overrun_dollars=None,
                gross_pnl_dollars=0.0,
                commission_dollars=0.0,
                net_pnl_dollars=0.0,
                net_r_deployed=None,
                opportunity_budget_return=0.0,
                outcome_status=status,
                exit_reason=reason,
                ambiguous_1m_bar=False,
                created_at_utc=ts_created,
            )
        )

    for cand in candidates:
        sym = cand.root_symbol.strip().upper()
        if not cand.feature_eligible:
            funnel["pre_filtered_ineligible"] += 1
            _emit_rejected(
                cand,
                status="FEATURE_INELIGIBLE",
                reason=cand.ineligibility_reason or "Feature ineligible",
            )
            continue
        if cand.order_eligible_utc >= cand.effective_flatten_utc:
            funnel["pre_filtered_expired"] += 1
            _emit_rejected(
                cand,
                status="EXPIRED_PAST_FLATTEN",
                reason="order_eligible_utc >= effective_flatten_utc",
            )
            continue
        sym_times = sorted(t for t in bar_maps.get(sym, {}) if t >= cand.order_eligible_utc)
        if not sym_times:
            funnel["pre_filtered_expired"] += 1
            _emit_rejected(
                cand,
                status="DATA_UNRESOLVED",
                reason="No 1m execution bar at or after order_eligible_utc",
            )
            continue
        first_bar_t = sym_times[0]
        if first_bar_t >= cand.effective_flatten_utc:
            funnel["pre_filtered_expired"] += 1
            _emit_rejected(
                cand,
                status="EXPIRED_PAST_FLATTEN",
                reason="First eligible 1m bar >= effective_flatten_utc",
            )
            continue
        candidates_by_bar.setdefault(first_bar_t, []).append(cand)

    # Account equity & session state (R5-C)
    closed_balance = float(profile.starting_balance) + float(initial_closed_session_pnl)
    eod_hwm = float(profile.starting_balance)
    mll_floor = min(float(profile.starting_balance), eod_hwm - float(profile.mll_dollars))
    current_session_date: str | None = None
    closed_session_pnl = float(initial_closed_session_pnl)
    dll_blocked_session = False
    mll_blown = False
    eod_settled_dates: set[str] = set()

    open_pos: _OpenPosition | None = None
    filled_zones: set[tuple[str, str]] = set()
    ledger: list[EquityLedgerRow] = []
    dll_breach_count = 0

    def _close_open_position(
        pos: _OpenPosition,
        *,
        exit_bar_utc: int,
        exit_fill: float,
        exit_reason: str,
        outcome_status: str = "FILLED_CLOSED",
        ambiguous_1m: bool = False,
    ) -> float:
        nonlocal closed_balance, closed_session_pnl
        signed_ticks = (
            _round_ticks(exit_fill - pos.actual_entry_fill, pos.tick_size)
            if pos.candidate.direction == "LONG"
            else _round_ticks(pos.actual_entry_fill - exit_fill, pos.tick_size)
        )
        gross_pnl = signed_ticks * pos.tick_value * pos.qty
        comm = pos.rt_comm * pos.qty
        net_pnl = gross_pnl - comm
        overrun = max(0.0, (-net_pnl) - pos.actual_entry_to_stop_risk)
        net_r = (net_pnl / pos.actual_entry_to_stop_risk) if pos.actual_entry_to_stop_risk > 0 else None
        opp_ret = net_pnl / float(profile.risk_budget_dollars)

        closed_balance += net_pnl
        closed_session_pnl += net_pnl

        outcomes.append(
            ActionOutcomeRecord(
                campaign_id=campaign_id,
                run_id=run_id,
                opportunity_id=pos.candidate.opportunity_id,
                event_id=pos.candidate.event_id,
                policy_id=policy.policy_id,
                policy_spec_sha256=policy.policy_spec_sha256,
                profile_id=profile.profile_id,
                provider=pos.candidate.provider,
                live_mode=pos.candidate.live_mode,
                contract_id=pos.candidate.contract_id,
                timeframe="135m",
                source_kind=pos.candidate.source_kind,
                root_symbol=pos.candidate.root_symbol.strip().upper(),
                entry_timeframe=pos.candidate.entry_timeframe,
                rr_target=float(pos.candidate.rr_target),
                trade_direction=pos.candidate.direction,
                anchor_policy=pos.anchor_policy,  # type: ignore[arg-type] - EXEMPT(str narrowed from AnchorPolicy, expires=2027-12-31, approved=LongDang)
                decision_time_utc=int(pos.candidate.decision_time_utc),
                order_eligible_utc=int(pos.candidate.order_eligible_utc),
                processing_delay_sec=int(pos.candidate.processing_delay_sec),
                effective_flatten_utc=int(pos.candidate.effective_flatten_utc),
                entry_bar_utc=pos.entry_bar_utc,
                exit_bar_utc=exit_bar_utc,
                sizing_ref_price=pos.sizing_ref_price,
                modeled_entry_fill=pos.modeled_entry_fill,
                modeled_sl_price=pos.modeled_sl_price,
                sl_ticks=pos.sl_ticks,
                modeled_fill_to_stop_ticks=pos.modeled_fill_to_stop_ticks,
                one_c_modeled_risk_dollars=pos.one_c_modeled_risk,
                qty=pos.qty,
                initial_modeled_risk_dollars=pos.initial_modeled_risk,
                actual_open=pos.actual_open,
                actual_entry_fill=pos.actual_entry_fill,
                actual_sl_price=pos.actual_sl_price,
                actual_fill_to_stop_ticks=pos.actual_fill_to_stop_ticks,
                tp_ticks=pos.tp_ticks,
                tp_price=pos.tp_price,
                exit_fill=exit_fill,
                actual_entry_to_stop_risk_dollars=pos.actual_entry_to_stop_risk,
                entry_gap_risk_delta_dollars=pos.entry_gap_risk_delta,
                stop_gap_overrun_dollars=overrun,
                gross_pnl_dollars=gross_pnl,
                commission_dollars=comm,
                net_pnl_dollars=net_pnl,
                net_r_deployed=net_r,
                opportunity_budget_return=opp_ret,
                outcome_status=outcome_status,
                exit_reason=exit_reason,
                ambiguous_1m_bar=ambiguous_1m,
                created_at_utc=ts_created,
            )
        )
        return net_pnl

    for bar_t in timeline:
        td_str = session_trading_date(bar_t).isoformat()
        if current_session_date is None:
            current_session_date = td_str
        elif td_str != current_session_date:
            # Settle previous session EOD if not already settled at 16:10 ET
            if current_session_date not in eod_settled_dates:
                eod_hwm = max(eod_hwm, closed_balance)
                mll_floor = min(float(profile.starting_balance), eod_hwm - float(profile.mll_dollars))
                eod_settled_dates.add(current_session_date)
            current_session_date = td_str
            closed_session_pnl = 0.0
            dll_blocked_session = False

        # Step A: Evaluate new candidates arriving on bar_t (Fit-Before-Reservation §6.4)
        arriving = candidates_by_bar.get(bar_t, [])
        if arriving:
            eligible_for_rank: list[tuple[PortfolioCandidate, Any, OHLCVBar, float, float, int, float, float]] = []
            for cand in arriving:
                sym = cand.root_symbol.strip().upper()
                sizing = compute_causal_sizing_plan(
                    root_symbol=sym,
                    direction=cand.direction,
                    stop_plan=cand.stop_plan,
                    profile=profile,
                )
                if mll_blown:
                    funnel["pre_filtered_mll_blown"] += 1
                    _emit_rejected(
                        cand,
                        status="MLL_ACCOUNT_BLOWN",
                        reason="Account terminated after MLL breach",
                        sizing_qty=sizing.qty,
                        one_c_risk=sizing.one_c_modeled_risk_dollars,
                        initial_risk=sizing.initial_modeled_risk_dollars,
                        modeled_entry=sizing.modeled_entry_fill,
                        modeled_sl=sizing.modeled_sl_price,
                        modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                    )
                    continue
                if dll_blocked_session:
                    funnel["pre_filtered_dll_blocked"] += 1
                    _emit_rejected(
                        cand,
                        status="DLL_SESSION_BLOCKED",
                        reason="Session blocked after intraday DLL breach until next 18:00 ET reopen",
                        sizing_qty=sizing.qty,
                        one_c_risk=sizing.one_c_modeled_risk_dollars,
                        initial_risk=sizing.initial_modeled_risk_dollars,
                        modeled_entry=sizing.modeled_entry_fill,
                        modeled_sl=sizing.modeled_sl_price,
                        modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                    )
                    continue
                if (sym, cand.zone_id) in filled_zones:
                    funnel["pre_filtered_zone_filled"] += 1
                    _emit_rejected(
                        cand,
                        status="ZONE_ALREADY_FILLED",
                        reason="Max 1 filled trade per (symbol, zone_id) already consumed",
                        sizing_qty=sizing.qty,
                        one_c_risk=sizing.one_c_modeled_risk_dollars,
                        initial_risk=sizing.initial_modeled_risk_dollars,
                        modeled_entry=sizing.modeled_entry_fill,
                        modeled_sl=sizing.modeled_sl_price,
                        modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                    )
                    continue
                if sizing.qty == 0:
                    funnel["pre_filtered_capital_rejected"] += 1
                    _emit_rejected(
                        cand,
                        status="CAPITAL_REJECTED",
                        reason="Fit-before-reservation: qty == 0 on $250 budget",
                        sizing_qty=0,
                        one_c_risk=sizing.one_c_modeled_risk_dollars,
                        initial_risk=0.0,
                        modeled_entry=sizing.modeled_entry_fill,
                        modeled_sl=sizing.modeled_sl_price,
                        modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                    )
                    continue

                entry_bar = bar_maps[sym][bar_t]
                spec = get_instrument_spec(sym)
                tick = float(spec.tick_size)
                tval = float(spec.tick_value)
                rt_comm = profile.round_turn_fee(sym)
                a_open = float(entry_bar.open)
                a_entry = _snap_price(
                    a_open + profile.entry_slip_ticks * tick
                    if cand.direction == "LONG"
                    else a_open - profile.entry_slip_ticks * tick,
                    tick,
                )
                if sizing.anchor_policy == "FIXED_OBSERVED_LEVEL":
                    assert cand.stop_plan.struct_stop_price is not None
                    a_sl = float(cand.stop_plan.struct_stop_price)
                    if (cand.direction == "LONG" and a_open <= a_sl) or (
                        cand.direction == "SHORT" and a_open >= a_sl
                    ):
                        funnel["pre_filtered_prefill_gap"] += 1
                        _emit_rejected(
                            cand,
                            status="CANCELLED_PRE_FILL_GAP_INVALIDATION",
                            reason="Pre-fill open gapped through FIXED_OBSERVED_LEVEL stop",
                            sizing_qty=sizing.qty,
                            one_c_risk=sizing.one_c_modeled_risk_dollars,
                            initial_risk=sizing.initial_modeled_risk_dollars,
                            modeled_entry=sizing.modeled_entry_fill,
                            modeled_sl=sizing.modeled_sl_price,
                            modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                            entry_bar_utc=bar_t,
                            actual_open=a_open,
                            actual_sl=a_sl,
                        )
                        continue
                    a_f2s = _round_ticks(abs(a_entry - a_sl), tick)
                    a_risk = ((a_f2s + profile.stop_slip_ticks) * tval + rt_comm) * sizing.qty
                    gap_delta = a_risk - sizing.initial_modeled_risk_dollars
                else:
                    a_sl = _snap_price(
                        a_open - sizing.sl_ticks * tick
                        if cand.direction == "LONG"
                        else a_open + sizing.sl_ticks * tick,
                        tick,
                    )
                    a_f2s = sizing.sl_ticks + profile.entry_slip_ticks
                    a_risk = sizing.initial_modeled_risk_dollars
                    gap_delta = 0.0

                eligible_for_rank.append(
                    (cand, sizing, entry_bar, a_entry, a_sl, a_f2s, a_risk, gap_delta)
                )

            if eligible_for_rank:
                eligible_for_rank.sort(key=lambda item: _rank_key(item[0]))
                for rank_idx, (cand, sizing, entry_bar, a_entry, a_sl, a_f2s, a_risk, gap_delta) in enumerate(
                    eligible_for_rank
                ):
                    if open_pos is not None:
                        if rank_idx == 0:
                            funnel["arbitration_slot_busy"] += 1
                            rej_reason = "Max 1 concurrent Equity Index trade already open"
                        else:
                            funnel["arbitration_rank_lost"] += 1
                            rej_reason = "Lost simultaneous MES > MYM > MNQ tie-break"
                        _emit_rejected(
                            cand,
                            status="ARBITRATION_REJECTED",
                            reason=rej_reason,
                            sizing_qty=sizing.qty,
                            one_c_risk=sizing.one_c_modeled_risk_dollars,
                            initial_risk=sizing.initial_modeled_risk_dollars,
                            modeled_entry=sizing.modeled_entry_fill,
                            modeled_sl=sizing.modeled_sl_price,
                            modeled_f2s=sizing.modeled_fill_to_stop_ticks,
                        )
                        continue

                    sym = cand.root_symbol.strip().upper()
                    spec = get_instrument_spec(sym)
                    tick = float(spec.tick_size)
                    tp_ticks = int(math.ceil(float(cand.rr_target) * a_f2s - _FLOAT_EPS))
                    tp_price = _snap_price(
                        a_entry + tp_ticks * tick
                        if cand.direction == "LONG"
                        else a_entry - tp_ticks * tick,
                        tick,
                    )
                    open_pos = _OpenPosition(
                        candidate=cand,
                        sizing_ref_price=sizing.sizing_ref_price,
                        modeled_entry_fill=sizing.modeled_entry_fill,
                        modeled_sl_price=sizing.modeled_sl_price,
                        sl_ticks=sizing.sl_ticks,
                        modeled_fill_to_stop_ticks=sizing.modeled_fill_to_stop_ticks,
                        one_c_modeled_risk=sizing.one_c_modeled_risk_dollars,
                        qty=sizing.qty,
                        initial_modeled_risk=sizing.initial_modeled_risk_dollars,
                        anchor_policy=sizing.anchor_policy,
                        entry_bar_utc=bar_t,
                        actual_open=float(entry_bar.open),
                        actual_entry_fill=a_entry,
                        actual_sl_price=a_sl,
                        actual_fill_to_stop_ticks=a_f2s,
                        tp_ticks=tp_ticks,
                        tp_price=tp_price,
                        actual_entry_to_stop_risk=a_risk,
                        entry_gap_risk_delta=gap_delta,
                        tick_size=tick,
                        tick_value=float(spec.tick_value),
                        rt_comm=profile.round_turn_fee(sym),
                    )
                    filled_zones.add((sym, cand.zone_id))
                    funnel["filled"] += 1

        # Step B: Evaluate open position & chronological open-equity DLL/MLL on bar_t (R5-C)
        bar_dll_breached = False
        bar_mll_blown = False
        bar_ambig_limit = False
        open_adverse_pnl = 0.0
        note = "FLAT"

        if open_pos is not None and not mll_blown:
            pos_sym = open_pos.candidate.root_symbol.strip().upper()
            pos_bar = bar_maps.get(pos_sym, {}).get(bar_t)
            if pos_bar is not None:
                open_adverse_pnl, adverse_exit_px = _worst_adverse_pnl_net(
                    open_pos, pos_bar, profile.liquidation_slip_ticks
                )
                intraday_sess_pnl = closed_session_pnl + open_adverse_pnl
                intraday_eq_bal = closed_balance + open_adverse_pnl

                b_open = float(pos_bar.open)
                b_high = float(pos_bar.high)
                b_low = float(pos_bar.low)
                if open_pos.candidate.direction == "LONG":
                    tp_reachable = b_high >= open_pos.tp_price
                    sl_reachable = b_low <= open_pos.actual_sl_price
                else:
                    tp_reachable = b_low <= open_pos.tp_price
                    sl_reachable = b_high >= open_pos.actual_sl_price

                mll_hit = intraday_eq_bal <= mll_floor + _FLOAT_EPS
                dll_hit = profile.dll_enabled and (
                    intraday_sess_pnl <= -float(profile.dll_dollars) + _FLOAT_EPS
                )

                # Conservative 1m Ambiguity Rule (R5-C): account limit breach resolves BEFORE TP!
                if mll_hit:
                    bar_mll_blown = True
                    mll_blown = True
                    bar_ambig_limit = bool(tp_reachable)
                    funnel["mll_blown_events"] += 1
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=adverse_exit_px,
                        exit_reason="MLL_ACCOUNT_BLOWN",
                        outcome_status="MLL_ACCOUNT_BLOWN",
                        ambiguous_1m=bar_ambig_limit,
                    )
                    open_pos = None
                    note = "MLL_ACCOUNT_BLOWN"
                elif dll_hit:
                    bar_dll_breached = True
                    dll_blocked_session = True
                    dll_breach_count += 1
                    bar_ambig_limit = bool(tp_reachable)
                    funnel["dll_breach_liquidations"] += 1
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=adverse_exit_px,
                        exit_reason="DLL_BREACH_LIQUIDATION",
                        outcome_status="DLL_BREACH_LIQUIDATION",
                        ambiguous_1m=bar_ambig_limit,
                    )
                    open_pos = None
                    note = "DLL_BREACH_LIQUIDATION"
                elif bar_t >= open_pos.candidate.effective_flatten_utc:
                    flat_px = _snap_price(
                        b_open - profile.liquidation_slip_ticks * open_pos.tick_size
                        if open_pos.candidate.direction == "LONG"
                        else b_open + profile.liquidation_slip_ticks * open_pos.tick_size,
                        open_pos.tick_size,
                    )
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=flat_px,
                        exit_reason="TIME_FLATTEN",
                    )
                    open_pos = None
                    note = "TIME_FLATTEN"
                elif sl_reachable and tp_reachable:
                    sl_px = _snap_price(
                        open_pos.actual_sl_price - profile.stop_slip_ticks * open_pos.tick_size
                        if open_pos.candidate.direction == "LONG"
                        else open_pos.actual_sl_price + profile.stop_slip_ticks * open_pos.tick_size,
                        open_pos.tick_size,
                    )
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=sl_px,
                        exit_reason="STOP_LOSS_AMBIGUOUS_PESSIMISTIC",
                        ambiguous_1m=True,
                    )
                    open_pos = None
                    note = "STOP_LOSS_AMBIGUOUS_PESSIMISTIC"
                elif sl_reachable:
                    sl_px = _snap_price(
                        open_pos.actual_sl_price - profile.stop_slip_ticks * open_pos.tick_size
                        if open_pos.candidate.direction == "LONG"
                        else open_pos.actual_sl_price + profile.stop_slip_ticks * open_pos.tick_size,
                        open_pos.tick_size,
                    )
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=sl_px,
                        exit_reason="STOP_LOSS",
                    )
                    open_pos = None
                    note = "STOP_LOSS"
                elif tp_reachable:
                    _close_open_position(
                        open_pos,
                        exit_bar_utc=bar_t,
                        exit_fill=open_pos.tp_price,
                        exit_reason="TAKE_PROFIT",
                    )
                    open_pos = None
                    note = "TAKE_PROFIT"
                else:
                    note = "OPEN"

                ledger.append(
                    EquityLedgerRow(
                        run_id=run_id,
                        campaign_id=campaign_id,
                        bar_time_utc=bar_t,
                        session_date=td_str,
                        closed_balance=closed_balance,
                        closed_session_realized_pnl=closed_session_pnl,
                        open_trade_worst_adverse_pnl_net=open_adverse_pnl,
                        intraday_session_equity_pnl=intraday_sess_pnl,
                        intraday_equity_balance=intraday_eq_bal,
                        eod_hwm_balance=eod_hwm,
                        mll_floor_balance=mll_floor,
                        dll_breached=bar_dll_breached,
                        mll_blown=bar_mll_blown,
                        ambiguous_account_limit_bar=bar_ambig_limit,
                        event_note=note,
                    )
                )
        else:
            # Flat bar equity snapshot + EOD settlement check at 16:10 ET
            eod_utc = compute_session_eod_settlement_utc(bar_t, profile)
            if bar_t >= eod_utc and td_str not in eod_settled_dates and not mll_blown:
                eod_hwm = max(eod_hwm, closed_balance)
                mll_floor = min(float(profile.starting_balance), eod_hwm - float(profile.mll_dollars))
                eod_settled_dates.add(td_str)
                note = "EOD_SETTLEMENT"
            ledger.append(
                EquityLedgerRow(
                    run_id=run_id,
                    campaign_id=campaign_id,
                    bar_time_utc=bar_t,
                    session_date=td_str,
                    closed_balance=closed_balance,
                    closed_session_realized_pnl=closed_session_pnl,
                    open_trade_worst_adverse_pnl_net=0.0,
                    intraday_session_equity_pnl=closed_session_pnl,
                    intraday_equity_balance=closed_balance,
                    eod_hwm_balance=eod_hwm,
                    mll_floor_balance=mll_floor,
                    dll_breached=False,
                    mll_blown=mll_blown,
                    ambiguous_account_limit_bar=False,
                    event_note=note,
                )
            )

    pre_filtered_total = (
        funnel["pre_filtered_ineligible"]
        + funnel["pre_filtered_capital_rejected"]
        + funnel["pre_filtered_expired"]
        + funnel["pre_filtered_prefill_gap"]
        + funnel["pre_filtered_zone_filled"]
        + funnel["pre_filtered_dll_blocked"]
        + funnel["pre_filtered_mll_blown"]
    )
    arb_rejected_total = funnel["arbitration_slot_busy"] + funnel["arbitration_rank_lost"]

    return PortfolioRunSummary(
        run_id=run_id,
        campaign_id=campaign_id,
        policy_id=policy.policy_id,
        policy_spec_sha256=policy.policy_spec_sha256,
        profile_id=profile.profile_id,
        processing_delay_sec=int(processing_delay_sec),
        offered_count=funnel["offered"],
        pre_filtered_count=pre_filtered_total,
        arbitration_rejected_count=arb_rejected_total,
        filled_count=funnel["filled"],
        dll_breach_count=dll_breach_count,
        mll_blown=mll_blown,
        starting_balance=float(profile.starting_balance),
        ending_balance=closed_balance,
        total_net_pnl_dollars=closed_balance - float(profile.starting_balance),
        funnel=funnel,
        outcomes=tuple(outcomes),
        equity_ledger=tuple(ledger),
        created_at_utc=ts_created,
    )


def persist_portfolio_run(
    config: ArchiveConfig,
    summary: PortfolioRunSummary,
) -> Path:
    """Persist portfolio_runs, action_outcomes, and account_equity_ledger to disk and DuckDB."""
    safe_run = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in summary.run_id)
    run_dict = summary.to_catalog_dict()
    outcomes_dicts = [o.to_catalog_dict() for o in summary.outcomes]
    ledger_dicts = [r.to_catalog_dict() for r in summary.equity_ledger]

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        config.sim_dir.mkdir(parents=True, exist_ok=True)
        out_path = config.sim_dir / f"run_{safe_run}.json"
        _atomic_write_json(
            out_path,
            {
                "schema_version": "bt7h.sim.portfolio_run.v1",
                "portfolio_runs": [run_dict],
                "action_outcomes": outcomes_dicts,
                "equity_ledger_rows": ledger_dicts,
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
            project_portfolio_run_to_catalog(conn, run_dict)
            for o_row in outcomes_dicts:
                project_action_outcome_to_catalog(conn, o_row)
            for l_row in ledger_dicts:
                project_equity_ledger_row_to_catalog(conn, l_row)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()
    return out_path
