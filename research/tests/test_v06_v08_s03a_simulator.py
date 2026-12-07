"""WP3B IG-05: V06-R5A, V06-R5B, V06-EQUITY (R5-C), V06 cutoff/schema, V08 arbitration/journal, S03a delay."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from research.archive.catalog import (
    ARCHIVE_TABLES,
    WP1_ARCHIVE_TABLES,
    WP2B_TABLES,
    WP3A_TABLES,
    list_account_cost_profiles,
    list_catalog_tables,
    open_catalog,
)
from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path, load_archive_config
from research.archive.publisher import verify_warehouse
from research.archive.recover import rebuild_catalog_only
from research.features.policies import (
    POLICY_ID_CHALLENGER_C3_BAR45_4ROOT,
    POLICY_ID_CHAMPION_ADAPT_TF,
    POLICY_ID_CHAMPION_PURE_135M,
    PolicyExecutionBarredError,
    build_default_policy_records,
)
from research.sim.engine import (
    compute_135m_atr_stop_plan,
    compute_45m_structural_stop_plan,
    simulate_counterfactual_grid,
    simulate_single_action,
)
from research.sim.journal import (
    ManualJournalInput,
    match_manual_journal_entry,
    persist_journal_entries,
)
from research.sim.oracle import ScalarBar, run_scalar_oracle
from research.sim.portfolio import (
    PortfolioCandidate,
    persist_portfolio_run,
    run_portfolio_simulation,
)
from research.sim.profiles import (
    PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1,
    build_campaign_manifest,
    build_topstep_50k_combine_profile,
    compute_effective_flatten_utc,
    persist_profile_and_campaign,
    select_target_rr,
)

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

FORBIDDEN_WP5A_PLUS_TABLES = frozenset(
    {
        "evaluation_campaigns",
        "trial_ledger",
        "strategy_registry",
        "evaluation_runs",
    }
)


def _make_cfg(tmp_path: Path) -> ArchiveConfig:
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    source_data = repo_root / "data"
    source_data.mkdir(parents=True)
    cfg = load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=source_data,
        warehouse_dir=tmp_path / "warehouse",
        mirror_dir=tmp_path / "mirror",
    )
    return replace(cfg, min_free_ram_bytes=0)


def _bar(t: int, o: float, h: float, l_px: float, c: float, v: float = 50.0) -> OHLCVBar:
    return OHLCVBar(time=t, open=o, high=h, low=l_px, close=c, volume=v, is_closed=True)


def _et_ts(y: int, m: int, d: int, hh: int, mm: int) -> int:
    return int(datetime(y, m, d, hh, mm, 0, tzinfo=NY_TZ).astimezone(UTC).timestamp())


def _policies_map() -> dict[str, object]:
    return {p.policy_id: p for p in build_default_policy_records(now_utc=1796600000)}


def test_v06_schema_migration_cutoff_algebra_and_rebuild(tmp_path: Path) -> None:
    """WP3B migrates 6 tables (19 total, 0 WP5A+), verifies cutoff algebra (zero double-buffering), and rebuilds."""
    cfg = _make_cfg(tmp_path)
    assert (
        cli_main(
            [
                "--warehouse-dir",
                str(cfg.warehouse_dir),
                "--source-data-dir",
                str(cfg.source_data_dir),
                "init",
            ]
        )
        == 0
    )

    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        tables = list_catalog_tables(conn)
        assert tables == sorted(ARCHIVE_TABLES)
        assert len(tables) == len(ARCHIVE_TABLES)
        assert {
            "account_cost_profiles",
            "campaign_manifests",
            "action_outcomes",
            "portfolio_runs",
            "account_equity_ledger",
            "live_execution_journal",
        }.issubset(set(tables))
    finally:
        conn.close()

    profile = build_topstep_50k_combine_profile(created_at_utc=1796600000)
    assert profile.profile_id == PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1
    assert profile.starting_balance == 50_000.0
    assert profile.dll_enabled is True
    assert profile.dll_dollars == 1_000.0
    assert profile.mll_dollars == 2_000.0
    assert profile.account_max_contracts == 50
    assert profile.round_turn_fee("MES") == 1.22
    assert profile.round_turn_fee("MGC") == 1.92

    # Ordinary day: 16:08 ET - 180s = 16:05:00 ET (zero double-buffering)
    t_1415 = _et_ts(2026, 12, 8, 14, 15)
    eff_ord = compute_effective_flatten_utc(ts_utc=t_1415, profile=profile, root_symbol="MES")
    assert eff_ord == _et_ts(2026, 12, 8, 16, 5)
    # 14:15 ET -> 110m < 150m -> 1.5R; 13:00 ET -> 185m >= 150m -> 2.0R
    assert select_target_rr(order_eligible_utc=t_1415, effective_flatten_utc=eff_ord) == 1.5
    assert select_target_rr(order_eligible_utc=_et_ts(2026, 12, 8, 13, 0), effective_flatten_utc=eff_ord) == 2.0

    # Thanksgiving early close (2026-11-26): 13:00 ET - 180s = 12:57:00 ET
    t_thx = _et_ts(2026, 11, 26, 10, 0)
    eff_thx = compute_effective_flatten_utc(ts_utc=t_thx, profile=profile, root_symbol="MES")
    assert eff_thx == _et_ts(2026, 11, 26, 12, 57)

    # Missing flatten bar emits DATA_UNRESOLVED (never holds across halt)
    pol = _policies_map()[POLICY_ID_CHAMPION_PURE_135M]
    stop_plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)
    out_missing = simulate_single_action(
        campaign_id="camp_01",
        run_id="run_01",
        opportunity_id="opp_1",
        event_id="evt_missing_flat",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=stop_plan,
        rr_target=2.0,
        decision_time_utc=t_thx,
        order_eligible_utc=t_thx,
        processing_delay_sec=0,
        effective_flatten_utc=eff_thx,
        bars_1m=[_bar(t_thx, 6000.0, 6000.5, 5999.5, 6000.25)],  # stops before 12:57 ET
        now_utc=1796600000,
    )
    assert out_missing.outcome_status == "DATA_UNRESOLVED"
    assert out_missing.exit_reason == "MISSING_FLATTEN_EXECUTION_BAR"
    assert out_missing.net_pnl_dollars is None

    # Persist profile + campaign manifest and verify rebuild_catalog_only restores them
    camp = build_campaign_manifest(
        campaign_id="camp_wp3b_01",
        profile=profile,
        policy_ids=[POLICY_ID_CHAMPION_PURE_135M, POLICY_ID_CHAMPION_ADAPT_TF],
        data_generation_id="gen_test_001",
        now_utc=1796600000,
    )
    persist_profile_and_campaign(cfg, profile=profile, campaign=camp, now_utc=1796600000)
    assert verify_warehouse(cfg).ok

    cfg.duckdb_path.unlink()
    rebuild_catalog_only(cfg, reason="WP3B rebuild test")
    assert verify_warehouse(cfg).ok
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        profs = list_account_cost_profiles(conn)
        assert len(profs) == 1 and profs[0]["profile_id"] == PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1
        camp_cnt = conn.execute("SELECT COUNT(*) FROM campaign_manifests").fetchone()[0]
        assert camp_cnt == 1
    finally:
        conn.close()

    # Backward compatibility: legacy 13-table (WP3A) catalog still passes verify_warehouse
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        wp3a_keep = set(WP1_ARCHIVE_TABLES + WP2B_TABLES + WP3A_TABLES)
        for tbl in list_catalog_tables(conn):
            if tbl not in wp3a_keep:
                conn.execute(f"DROP TABLE {tbl}")
        assert list_catalog_tables(conn) == sorted(WP1_ARCHIVE_TABLES + WP2B_TABLES + WP3A_TABLES)
    finally:
        conn.close()
    assert verify_warehouse(cfg).ok


def test_v06_r5a_direction_aware_45m_stops_and_scalar_oracle_parity() -> None:
    """V06-R5A: LONG & SHORT MES 45m structural stops match independent Decimal scalar oracle exactly."""
    profile = build_topstep_50k_combine_profile()
    pol_adapt = _policies_map()[POLICY_ID_CHAMPION_ADAPT_TF]
    pol_4root = _policies_map()[POLICY_ID_CHALLENGER_C3_BAR45_4ROOT]
    t0 = _et_ts(2026, 12, 8, 10, 0)
    eff_flat = compute_effective_flatten_utc(ts_utc=t0, profile=profile, root_symbol="MES")

    # 1. LONG MES: bar45.low=5998.0, bar45.close=6000.0, tick=0.25 -> struct_stop=5997.75 (9 ticks) > atr45=1.50 (6 ticks)
    plan_long = compute_45m_structural_stop_plan(
        direction="LONG",
        bar45_low=5998.0,
        bar45_high=6001.0,
        bar45_close=6000.0,
        atr_45m=1.50,
        tick_size=0.25,
    )
    assert plan_long.anchor_policy == "FIXED_OBSERVED_LEVEL"
    assert plan_long.struct_stop_price == pytest.approx(5997.75)
    assert plan_long.sl_ticks == 9

    bars_long = [
        _bar(t0, 6000.0, 6001.0, 5999.5, 6000.75),
        _bar(t0 + 60, 6000.75, 6006.0, 6000.5, 6005.5),  # hits TP
    ]
    res_long = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o1",
        event_id="e_long",
        policy=pol_adapt,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        entry_timeframe="45m_post135",
        direction="LONG",
        stop_plan=plan_long,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=bars_long,
    )
    oracle_long = run_scalar_oracle(
        direction="LONG",
        entry_mode="45m_struct",
        sizing_ref_price=6000.0,
        atr_value=1.50,
        tick_size=0.25,
        tick_value=1.25,
        rt_commission=1.22,
        risk_budget_dollars=250.0,
        account_max_contracts=50,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        rr_target=2.0,
        order_eligible_utc=t0,
        effective_flatten_utc=eff_flat,
        bars_1m=[ScalarBar(b.time, b.open, b.high, b.low, b.close) for b in bars_long],
        bar45_low=5998.0,
        bar45_high=6001.0,
    )
    assert res_long.outcome_status == "FILLED_CLOSED"
    assert res_long.exit_reason == "TAKE_PROFIT"
    assert res_long.qty == oracle_long.qty
    assert res_long.actual_entry_fill == pytest.approx(oracle_long.actual_entry_fill)
    assert res_long.actual_sl_price == pytest.approx(oracle_long.actual_sl_price)
    assert res_long.tp_price == pytest.approx(oracle_long.tp_price)
    assert res_long.net_pnl_dollars == pytest.approx(oracle_long.net_pnl_dollars, abs=1e-9)
    assert res_long.net_r_deployed == pytest.approx(oracle_long.net_r_deployed, abs=1e-9)

    # 2. SHORT MES: bar45.high=6002.0, bar45.close=6000.0 -> struct_stop=6002.25 (9 ticks) > atr45=1.25 (5 ticks)
    plan_short = compute_45m_structural_stop_plan(
        direction="SHORT",
        bar45_low=5999.0,
        bar45_high=6002.0,
        bar45_close=6000.0,
        atr_45m=1.25,
        tick_size=0.25,
    )
    assert plan_short.anchor_policy == "FIXED_OBSERVED_LEVEL"
    assert plan_short.struct_stop_price == pytest.approx(6002.25)
    assert plan_short.sl_ticks == 9

    bars_short = [
        _bar(t0, 6000.0, 6001.0, 5999.0, 5999.5),
        _bar(t0 + 60, 5999.5, 6003.0, 5999.25, 6002.5),  # hits SL
    ]
    res_short = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o2",
        event_id="e_short",
        policy=pol_adapt,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        entry_timeframe="45m_post135",
        direction="SHORT",
        stop_plan=plan_short,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=bars_short,
    )
    oracle_short = run_scalar_oracle(
        direction="SHORT",
        entry_mode="45m_struct",
        sizing_ref_price=6000.0,
        atr_value=1.25,
        tick_size=0.25,
        tick_value=1.25,
        rt_commission=1.22,
        risk_budget_dollars=250.0,
        account_max_contracts=50,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        rr_target=2.0,
        order_eligible_utc=t0,
        effective_flatten_utc=eff_flat,
        bars_1m=[ScalarBar(b.time, b.open, b.high, b.low, b.close) for b in bars_short],
        bar45_low=5999.0,
        bar45_high=6002.0,
    )
    assert res_short.exit_reason == "STOP_LOSS"
    assert res_short.net_pnl_dollars == pytest.approx(oracle_short.net_pnl_dollars, abs=1e-9)
    assert res_short.actual_sl_price == pytest.approx(6002.25)

    # 3. Counterfactual grid runs 2 x 5 = 10 outcomes for enabled policy, and bars INCOMPLETE_POLICY_SPEC 4ROOT
    grid = simulate_counterfactual_grid(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o1",
        event_id="e_grid",
        policy=pol_adapt,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        direction="LONG",
        plans_by_entry_tf={
            "135m": (compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25), t0, t0),
            "45m_post135": (plan_long, t0, t0),
        },
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=bars_long,
    )
    assert len(grid) == 10
    with pytest.raises(PolicyExecutionBarredError):
        simulate_counterfactual_grid(
            campaign_id="c1",
            run_id="r1",
            opportunity_id="o1",
            event_id="e_barred",
            policy=pol_4root,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
            profile=profile,
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            direction="LONG",
            plans_by_entry_tf={"135m": (plan_long, t0, t0)},
            processing_delay_sec=0,
            effective_flatten_utc=eff_flat,
            bars_1m=bars_long,
        )


def test_v06_r5b_mym_structural_gap_mes_atr_gap_and_prefill_invalidation() -> None:
    """V06-R5B: MYM structural gap (frozen qty + gap delta + overrun), MES ATR gap (0 delta), pre-fill cancel."""
    profile = build_topstep_50k_combine_profile()
    pol = _policies_map()[POLICY_ID_CHAMPION_ADAPT_TF]
    t0 = _et_ts(2026, 12, 8, 10, 0)
    eff_flat = compute_effective_flatten_utc(ts_utc=t0, profile=profile, root_symbol="MYM")

    # 1. MYM FIXED_OBSERVED_LEVEL gap up + stop gap overrun
    # bar45.low=44000, bar45.close=44020 -> struct_stop=43999 (21 ticks); modeled_entry=44021 -> 22 ticks + 1 stop slip = 23 ticks
    # one_c_risk = 23 * $0.50 + $1.22 = $12.72 -> qty = floor(250 / 12.72) = 19 (FROZEN!)
    # Actual 1m open gaps UP to 44030 (+10 ticks!) -> actual_entry=44031 -> actual_f2s = 32 ticks!
    # qty MUST stay 19; entry_gap_risk_delta = (32 - 22) * $0.50 * 19 = +$95.00!
    mym_plan = compute_45m_structural_stop_plan(
        direction="LONG",
        bar45_low=44000.0,
        bar45_high=44025.0,
        bar45_close=44020.0,
        atr_45m=10.0,
        tick_size=1.0,
    )
    mym_bars = [
        _bar(t0, 44030.0, 44035.0, 44025.0, 44028.0),
        _bar(t0 + 60, 43990.0, 43995.0, 43985.0, 43992.0),  # gaps below 43999 stop -> STOP_GAP_OPEN!
    ]
    res_mym = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o_mym",
        event_id="e_mym",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MYM.Z26",
        source_kind="native",
        root_symbol="MYM",
        entry_timeframe="45m_post135",
        direction="LONG",
        stop_plan=mym_plan,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=mym_bars,
    )
    oracle_mym = run_scalar_oracle(
        direction="LONG",
        entry_mode="45m_struct",
        sizing_ref_price=44020.0,
        atr_value=10.0,
        tick_size=1.0,
        tick_value=0.50,
        rt_commission=1.22,
        risk_budget_dollars=250.0,
        account_max_contracts=50,
        entry_slip_ticks=1,
        stop_slip_ticks=1,
        liquidation_slip_ticks=1,
        rr_target=2.0,
        order_eligible_utc=t0,
        effective_flatten_utc=eff_flat,
        bars_1m=[ScalarBar(b.time, b.open, b.high, b.low, b.close) for b in mym_bars],
        bar45_low=44000.0,
        bar45_high=44025.0,
    )
    assert res_mym.qty == 19 == oracle_mym.qty
    assert res_mym.entry_gap_risk_delta_dollars == pytest.approx(95.0, abs=1e-9)
    assert res_mym.exit_reason == "STOP_GAP_OPEN"
    assert res_mym.stop_gap_overrun_dollars == pytest.approx(oracle_mym.stop_gap_overrun_dollars, abs=1e-9)
    assert res_mym.stop_gap_overrun_dollars > 0.0
    assert res_mym.net_pnl_dollars == pytest.approx(oracle_mym.net_pnl_dollars, abs=1e-9)

    # 2. MES TRANSLATED_ATR_BRACKET with open gap -> entry_gap_risk_delta_dollars == 0.0
    mes_plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)
    mes_bars = [
        _bar(t0, 6005.0, 6012.0, 6004.5, 6011.0),  # +5pt open gap, hits TP cleanly
    ]
    res_mes = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o_mes",
        event_id="e_mes",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=mes_plan,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=mes_bars,
    )
    assert res_mes.anchor_policy == "TRANSLATED_ATR_BRACKET"
    assert res_mes.entry_gap_risk_delta_dollars == 0.0
    assert res_mes.actual_entry_to_stop_risk_dollars == pytest.approx(res_mes.initial_modeled_risk_dollars)
    assert res_mes.actual_sl_price == pytest.approx(6003.0)  # 6005.0 - 8 * 0.25

    # 3. Pre-fill gap invalidation on FIXED_OBSERVED_LEVEL -> $0 cash
    res_cancel = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o_cancel",
        event_id="e_cancel",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MYM.Z26",
        source_kind="native",
        root_symbol="MYM",
        entry_timeframe="45m_post135",
        direction="LONG",
        stop_plan=mym_plan,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=[_bar(t0, 43998.0, 44050.0, 43995.0, 44040.0)],  # opens <= 43999 struct stop!
    )
    assert res_cancel.outcome_status == "CANCELLED_PRE_FILL_GAP_INVALIDATION"
    assert res_cancel.net_pnl_dollars == 0.0

    # 4. Ambiguous 1m bar (both SL and TP reachable) -> pessimistic SL first + ambiguous_1m_bar=True
    res_ambig = simulate_single_action(
        campaign_id="c1",
        run_id="r1",
        opportunity_id="o_ambig",
        event_id="e_ambig",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        entry_timeframe="135m",
        direction="LONG",
        stop_plan=mes_plan,
        rr_target=2.0,
        decision_time_utc=t0,
        order_eligible_utc=t0,
        processing_delay_sec=0,
        effective_flatten_utc=eff_flat,
        bars_1m=[_bar(t0, 6000.0, 6020.0, 5980.0, 6015.0)],
    )
    assert res_ambig.ambiguous_1m_bar is True
    assert res_ambig.exit_reason == "STOP_LOSS_AMBIGUOUS_PESSIMISTIC"
    assert res_ambig.net_pnl_dollars is not None and res_ambig.net_pnl_dollars < 0.0


def test_v06_equity_r5c_dll_recovery_mll_floor_and_ambiguous_dual_hit() -> None:
    """V06-EQUITY: -$800-$210=-$1010 DLL breach (ignoring recovery) + EOD MLL blown + ambiguous limit-first."""
    profile = build_topstep_50k_combine_profile()
    pol = _policies_map()[POLICY_ID_CHAMPION_PURE_135M]

    # Part A: Intraday DLL breach (-$800 closed session loss + -$210+ adverse open excursion) even though bar recovers & hits TP!
    t_d1_1000 = _et_ts(2026, 12, 8, 10, 0)
    t_d1_1100 = _et_ts(2026, 12, 8, 11, 0)
    t_d2_1000 = _et_ts(2026, 12, 9, 10, 0)
    flat_d1 = compute_effective_flatten_utc(ts_utc=t_d1_1000, profile=profile, root_symbol="MES")
    flat_d2 = compute_effective_flatten_utc(ts_utc=t_d2_1000, profile=profile, root_symbol="MES")

    # MES sl_ticks=8 -> qty=19 (1c risk = 10*$1.25 + $1.22 = $13.72 -> floor(250/13.72) = 18)
    plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)
    cands_dll = [
        PortfolioCandidate(
            opportunity_id="opp_d1_1",
            event_id="evt_d1_1",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_d1_1000,
            order_eligible_utc=t_d1_1000,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z1",
            zone_activated_at_close_utc=t_d1_1000 - 3600,
        ),
        # Second candidate same session -> MUST be DLL_SESSION_BLOCKED
        PortfolioCandidate(
            opportunity_id="opp_d1_2",
            event_id="evt_d1_2",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_d1_1100,
            order_eligible_utc=t_d1_1100,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z2",
            zone_activated_at_close_utc=t_d1_1000 - 3600,
        ),
        # Next Globex session (2026-12-09) -> DLL unlocked!
        PortfolioCandidate(
            opportunity_id="opp_d2_1",
            event_id="evt_d2_1",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_d2_1000,
            order_eligible_utc=t_d2_1000,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d2,
            zone_id="z3",
            zone_activated_at_close_utc=t_d2_1000 - 3600,
        ),
    ]
    # On bar t_d1_1000: entry=6000.25, qty=18; low=5998.0 -> adverse exit=5997.75 (-10t * $1.25 * 18 - $21.96 = -$246.96)
    # Combined with -$800 initial closed session loss = -$1,046.96 <= -$1,000!
    # Also bar high=6010.0 reaches TP (6004.75) on SAME bar -> ambiguous_account_limit_bar MUST be True!
    bars_dll = [
        _bar(t_d1_1000, 6000.0, 6010.0, 5998.0, 6008.0),
        _bar(t_d1_1100, 6008.0, 6012.0, 6007.0, 6011.0),
        _bar(t_d2_1000, 6010.0, 6020.0, 6009.75, 6018.0),
    ]
    run_dll = run_portfolio_simulation(
        campaign_id="camp_eq",
        run_id="run_dll",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        candidates=cands_dll,
        bars_1m_by_symbol={"MES": bars_dll},
        initial_closed_session_pnl=-800.0,
    )
    by_evt = {o.event_id: o for o in run_dll.outcomes}
    assert run_dll.dll_breach_count == 1
    assert by_evt["evt_d1_1"].outcome_status == "DLL_BREACH_LIQUIDATION"
    assert by_evt["evt_d1_1"].ambiguous_1m_bar is True
    assert by_evt["evt_d1_2"].outcome_status == "DLL_SESSION_BLOCKED"
    assert by_evt["evt_d2_1"].outcome_status == "FILLED_CLOSED"
    assert by_evt["evt_d2_1"].exit_reason == "TAKE_PROFIT"
    assert any(r.dll_breached and r.ambiguous_account_limit_bar for r in run_dll.equity_ledger)

    # Part B: EOD-trailing MLL floor update at 16:10 ET + intraday MLL_ACCOUNT_BLOWN terminating run
    # Disable DLL for this sub-test so we isolate the $2,000 MLL floor breach cleanly
    prof_mll = replace(profile, dll_enabled=False)
    t_m1 = _et_ts(2026, 12, 8, 10, 0)
    t_m1_eod = _et_ts(2026, 12, 8, 16, 10)
    t_m2 = _et_ts(2026, 12, 9, 10, 0)
    t_m2_later = _et_ts(2026, 12, 9, 11, 0)
    cands_mll = [
        # Day 1 trade wins +$400+ -> EOD HWM rises above $50k, raising mll_floor > $48,000
        PortfolioCandidate(
            opportunity_id="om1",
            event_id="em1",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_m1,
            order_eligible_utc=t_m1,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="zm1",
            zone_activated_at_close_utc=t_m1 - 3600,
        ),
        # Day 2 trade crashes through MLL floor intraday (then recovers on close) -> MLL_ACCOUNT_BLOWN!
        PortfolioCandidate(
            opportunity_id="om2",
            event_id="em2",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_m2,
            order_eligible_utc=t_m2,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d2,
            zone_id="zm2",
            zone_activated_at_close_utc=t_m2 - 3600,
        ),
        # Later trade after MLL blown -> MUST be rejected MLL_ACCOUNT_BLOWN
        PortfolioCandidate(
            opportunity_id="om3",
            event_id="em3",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t_m2_later,
            order_eligible_utc=t_m2_later,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d2,
            zone_id="zm3",
            zone_activated_at_close_utc=t_m2 - 3600,
        ),
    ]
    bars_mll = [
        _bar(t_m1, 6000.0, 6010.0, 5999.75, 6009.0),  # hits TP -> +$383.04 -> balance $50,383.04
        _bar(t_m1_eod, 6009.0, 6009.5, 6008.5, 6009.0),  # EOD settlement -> eod_hwm=$50,383.04, mll_floor=$48,383.04
        _bar(t_m2, 6000.0, 6002.0, 5900.0, 6001.0),  # intraday low plunges through $48,383.04 MLL floor!
        _bar(t_m2_later, 6001.0, 6015.0, 6000.5, 6012.0),
    ]
    run_mll = run_portfolio_simulation(
        campaign_id="camp_mll",
        run_id="run_mll",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=prof_mll,
        candidates=cands_mll,
        bars_1m_by_symbol={"MES": bars_mll},
    )
    by_mll = {o.event_id: o for o in run_mll.outcomes}
    assert run_mll.mll_blown is True
    assert by_mll["em1"].exit_reason == "TAKE_PROFIT"
    assert by_mll["em2"].outcome_status == "MLL_ACCOUNT_BLOWN"
    assert by_mll["em3"].outcome_status == "MLL_ACCOUNT_BLOWN"
    eod_rows = [r for r in run_mll.equity_ledger if r.event_note == "EOD_SETTLEMENT"]
    assert len(eod_rows) == 1
    assert eod_rows[0].eod_hwm_balance > 50_000.0
    assert eod_rows[0].mll_floor_balance > 48_000.0


def test_v08_fit_before_reservation_arbitration_and_journal_matching(tmp_path: Path) -> None:
    """V08: Fit-before-reservation (qty==0 does not block), MES>MYM>MNQ rank, zone fill-only count, journal matching."""
    cfg = _make_cfg(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0
    profile = build_topstep_50k_combine_profile()
    pol = _policies_map()[POLICY_ID_CHAMPION_ADAPT_TF]

    t0 = _et_ts(2026, 12, 8, 10, 0)
    t1 = _et_ts(2026, 12, 8, 10, 10)
    flat_d1 = compute_effective_flatten_utc(ts_utc=t0, profile=profile, root_symbol="MES")

    # MNQ with huge ATR (200 pts -> 800 ticks * $0.50 = $400 > $250 -> qty==0) MUST NOT block MES/MYM!
    mnq_huge = compute_135m_atr_stop_plan(bar135_close=21000.0, atr_135m=200.0, tick_size=0.25)
    mes_ok = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)
    mym_ok = compute_135m_atr_stop_plan(bar135_close=44000.0, atr_135m=10.0, tick_size=1.0)
    # Pre-fill gap invalidation on zone z_gap_only at t0? Use t1 for zone fill-count test:
    mes_struct_gap = compute_45m_structural_stop_plan(
        direction="LONG", bar45_low=6000.0, bar45_high=6004.0, bar45_close=6002.0, atr_45m=1.0, tick_size=0.25
    )

    cands = [
        PortfolioCandidate(
            opportunity_id="opp_sim",
            event_id="evt_mnq_zero",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MNQ.Z26",
            source_kind="native",
            root_symbol="MNQ",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=mnq_huge,
            rr_target=2.0,
            decision_time_utc=t0,
            order_eligible_utc=t0,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z_mnq",
            zone_activated_at_close_utc=t0 - 3600,
        ),
        PortfolioCandidate(
            opportunity_id="opp_sim",
            event_id="evt_mym_lose",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MYM.Z26",
            source_kind="native",
            root_symbol="MYM",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=mym_ok,
            rr_target=2.0,
            decision_time_utc=t0,
            order_eligible_utc=t0,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z_mym",
            zone_activated_at_close_utc=t0 - 3600,
        ),
        PortfolioCandidate(
            opportunity_id="opp_sim",
            event_id="evt_mes_win",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=mes_ok,
            rr_target=2.0,
            decision_time_utc=t0,
            order_eligible_utc=t0,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z_mes",
            zone_activated_at_close_utc=t0 - 3600,
        ),
        # At t1: MES on z_reuse fails pre-fill gap -> MUST NOT consume z_reuse!
        PortfolioCandidate(
            opportunity_id="opp_gap",
            event_id="evt_mes_gap_cancel",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="45m_post135",
            direction="LONG",
            stop_plan=mes_struct_gap,
            rr_target=2.0,
            decision_time_utc=t1,
            order_eligible_utc=t1,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z_reuse",
            zone_activated_at_close_utc=t0 - 3600,
        ),
        # At t1 + 120: MES on same z_reuse succeeds because prior attempt did NOT fill!
        PortfolioCandidate(
            opportunity_id="opp_reuse_ok",
            event_id="evt_mes_reuse_fill",
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=mes_ok,
            rr_target=2.0,
            decision_time_utc=t1 + 120,
            order_eligible_utc=t1 + 120,
            processing_delay_sec=0,
            effective_flatten_utc=flat_d1,
            zone_id="z_reuse",
            zone_activated_at_close_utc=t0 - 3600,
        ),
    ]
    bars_map = {
        "MNQ": [_bar(t0, 21000.0, 21050.0, 20990.0, 21040.0)],
        "MYM": [_bar(t0, 44000.0, 44050.0, 43995.0, 44040.0)],
        "MES": [
            _bar(t0, 6000.0, 6010.0, 5999.75, 6008.0),  # fills & exits TP at t0
            _bar(t1, 5999.0, 6005.0, 5998.0, 6004.0),  # opens <= 5999.75 struct stop -> pre-fill cancel
            _bar(t1 + 120, 6004.0, 6015.0, 6003.75, 6012.0),  # z_reuse still open -> fills & hits TP!
        ],
    }
    summary = run_portfolio_simulation(
        campaign_id="camp_v08",
        run_id="run_v08",
        policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
        profile=profile,
        candidates=cands,
        bars_1m_by_symbol=bars_map,
    )
    by_evt = {o.event_id: o for o in summary.outcomes}
    assert by_evt["evt_mnq_zero"].outcome_status == "CAPITAL_REJECTED"
    assert by_evt["evt_mes_win"].outcome_status == "FILLED_CLOSED"
    assert by_evt["evt_mym_lose"].outcome_status == "ARBITRATION_REJECTED"
    assert by_evt["evt_mes_gap_cancel"].outcome_status == "CANCELLED_PRE_FILL_GAP_INVALIDATION"
    assert by_evt["evt_mes_reuse_fill"].outcome_status == "FILLED_CLOSED"

    persist_portfolio_run(cfg, summary)

    # Journal matching: exact match vs unmatched vs UNRESOLVED_MATCH on ambiguity
    j_ok = match_manual_journal_entry(
        ManualJournalInput(
            journal_id="j_01",
            campaign_id="camp_v08",
            opportunity_id="opp_sim",
            strategy_id=POLICY_ID_CHAMPION_ADAPT_TF,
            symbol="MES",
            entry_bar_utc=t0,
            actual_fill_price=6000.25,
            actual_qty=18,
        ),
        summary.outcomes,
    )
    assert j_ok.match_status == "MATCHED"
    assert j_ok.matched_event_id == "evt_mes_win"

    j_unmatched = match_manual_journal_entry(
        ManualJournalInput(
            journal_id="j_02",
            campaign_id="camp_v08",
            opportunity_id="opp_nonexistent",
            strategy_id=POLICY_ID_CHAMPION_ADAPT_TF,
            symbol="MES",
            entry_bar_utc=t0,
        ),
        summary.outcomes,
    )
    assert j_unmatched.match_status == "UNMATCHED"

    # Duplicate key -> UNRESOLVED_MATCH (never guesses)
    dup_outcome = replace(by_evt["evt_mes_win"], event_id="evt_mes_win_dup")
    j_ambig = match_manual_journal_entry(
        ManualJournalInput(
            journal_id="j_03",
            campaign_id="camp_v08",
            opportunity_id="opp_sim",
            strategy_id=POLICY_ID_CHAMPION_ADAPT_TF,
            symbol="MES",
            entry_bar_utc=t0,
        ),
        [*summary.outcomes, dup_outcome],
    )
    assert j_ambig.match_status == "UNRESOLVED_MATCH"
    assert j_ambig.matched_event_id is None
    assert j_ambig.candidate_count == 2

    persist_journal_entries(cfg, [j_ok, j_unmatched, j_ambig], batch_id="v08_batch")
    assert verify_warehouse(cfg).ok


def test_s03a_processing_delay_sensitivity_60s_and_120s() -> None:
    """S03a: >= 60s (1m) processing delay shifts order_eligible_utc and execution bar cleanly."""
    profile = build_topstep_50k_combine_profile()
    pol = _policies_map()[POLICY_ID_CHAMPION_PURE_135M]
    t0 = _et_ts(2026, 12, 8, 10, 0)
    eff_flat = compute_effective_flatten_utc(ts_utc=t0, profile=profile, root_symbol="MES")
    plan = compute_135m_atr_stop_plan(bar135_close=6000.0, atr_135m=2.0, tick_size=0.25)

    # Price drifts up +1.0 pt per 1m bar; 0s enters at 6000.0, 60s enters at 6001.0, 120s enters at 6002.0
    bars = [
        _bar(t0, 6000.0, 6001.0, 5999.75, 6001.0),
        _bar(t0 + 60, 6001.0, 6002.0, 6000.75, 6002.0),
        _bar(t0 + 120, 6002.0, 6003.0, 6001.75, 6002.5),
        _bar(t0 + 180, 6002.5, 6012.0, 6002.25, 6011.0),
    ]
    results = {}
    for delay in (0, 60, 120):
        results[delay] = simulate_single_action(
            campaign_id="camp_s03a",
            run_id=f"run_d{delay}",
            opportunity_id="opp_s03a",
            event_id="evt_s03a",
            policy=pol,  # type: ignore[arg-type] - EXEMPT(test map lookup, expires=2027-12-31, approved=LongDang)
            profile=profile,
            provider="topstepx",
            live_mode=False,
            contract_id="CON.F.US.MES.Z26",
            source_kind="native",
            root_symbol="MES",
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=plan,
            rr_target=2.0,
            decision_time_utc=t0,
            order_eligible_utc=t0 + delay,
            processing_delay_sec=delay,
            effective_flatten_utc=eff_flat,
            bars_1m=bars,
        )

    assert results[0].entry_bar_utc == t0
    assert results[60].entry_bar_utc == t0 + 60
    assert results[120].entry_bar_utc == t0 + 120
    assert results[0].actual_open == pytest.approx(6000.0)
    assert results[60].actual_open == pytest.approx(6001.0)
    assert results[120].actual_open == pytest.approx(6002.0)
    assert results[60].processing_delay_sec == 60
    assert results[120].processing_delay_sec == 120
