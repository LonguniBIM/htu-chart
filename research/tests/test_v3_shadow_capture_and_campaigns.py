"""Contract tests for Packet R1A: bt7h_v3 foundations, campaigns, and shadow-capture engine."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from research.archive.catalog import ensure_archive_schema, open_catalog, project_action_outcome_to_catalog
from research.archive.cli import DEFAULT_TIMEFRAMES, discover_archive_contracts
from research.archive.config import (
    DEFAULT_MIN_FREE_RAM_BYTES,
    ConfigError,
    ResourceGuardError,
    check_resource_guards,
    ensure_backend_engine_on_path,
    load_archive_config,
)
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import PublishError, _read_sim_records
from research.archive.recover import rebuild_catalog_only
from research.eval.campaign import (
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
    INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
    INSPECTED_OCT_DEC_2026_LABEL,
    INSPECTED_OCT_DEC_2026_START_UTC,
    OWNER_FROZEN_IG07_POLICY_SHA256,
    OpportunityOutcomeRow,
    PolicySpecificDeletionError,
    build_owner_frozen_ig07_policy,
    build_v3_fut_campaign,
    build_v3_fx_campaign,
    classify_campaign_window,
    evaluate_common_universe_missingness,
    persist_wp5a_records,
)
from research.features.policies import (
    POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
    POLICY_ID_CHAL_V3_FX_TM405_ALIGN,
    POLICY_ID_CHAMPION_V3_FUT,
    POLICY_ID_CHAMPION_V3_FX,
    assert_policy_executable,
    build_default_policy_records,
    build_v3_policy_records,
    seed_v3_policy_definitions,
)
from research.ops.shadow_capture import (
    DEGRADED_BROKEN_ROLL_CHAIN,
    DEGRADED_INELIGIBLE_ROLL,
    EXIT_REASON_GATE_CCI_SPIKE,
    EXIT_REASON_GATE_COUNTER_TM405,
    EXIT_REASON_GATE_LATE_TREND,
    EXIT_REASON_MISSING_OPEN_1M,
    EXIT_REASON_PENDING_HORIZON,
    CampaignCaptureSpec,
    ContractSegment,
    DerivedRootBars,
    DuplicateTimestampError,
    OfferedOpportunity,
    ShadowCaptureError,
    ShadowCommitIntegrityError,
    ShadowCrashError,
    _initial_contract_for_root,
    _load_active_generation_datasets,
    _load_campaign_scope_metadata,
    build_shadow_commit_envelope,
    commit_project_ack_outcomes,
    derive_contract_tf_bars,
    evaluate_v3_gate_decision,
    extract_contiguous_closed_1m_prefix,
    generate_root_opportunities,
    load_shadow_capture_state,
    reconcile_shadow_commits,
    run_shadow_capture,
    select_causal_contract_segments,
    shadow_commits_dir,
    shadow_state_path,
    simulate_with_causal_1m_prefix,
    validate_15m_bars,
)
from research.roll.rollover import RolloverDecision
from research.sim.engine import compute_135m_atr_stop_plan, simulate_single_action
from research.sim.profiles import (
    PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1,
    PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX,
    build_topstep_50k_combine_profile,
    build_topstep_50k_combine_v2_fx_profile,
)

ensure_backend_engine_on_path()

from app.engine.bt7h import BT7HZone  # noqa: E402
from app.engine.bt7h_signals import classify_bt7h_135m_case  # noqa: E402
from app.engine.indicators import TrendMagic405mGate  # noqa: E402
from app.engine.instruments import get_instrument_spec  # noqa: E402
from app.engine.ohlcv import OHLCVBar  # noqa: E402
from app.engine.session_calendar import bucket_bounds  # noqa: E402


def _make_cfg(tmp_path: Path, env: dict[str, str] | None = None):
    repo = tmp_path / "repo"
    data = repo / "data"
    wh = tmp_path / "warehouse"
    mirror = tmp_path / "mirror"
    data.mkdir(parents=True, exist_ok=True)
    return load_archive_config(
        env=env or {},
        repo_root=repo,
        source_data_dir=data,
        warehouse_dir=wh,
        mirror_dir=mirror,
    )


def _bar(ts: int, o: float, h: float, lo: float, c: float, v: float = 10.0, closed: bool = True) -> OHLCVBar:
    return OHLCVBar(time=ts, open=o, high=h, low=lo, close=c, volume=v, is_closed=closed)


def _ts_utc(y: int, m: int, d: int, hh: int, mm: int = 0, ss: int = 0) -> int:
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=UTC).timestamp())


def _make_roll_decision(
    *,
    root_symbol: str,
    roll_seq: int,
    revision_seq: int = 1,
    old_contract_id: str,
    new_contract_id: str,
    roll_decision_utc: int,
    ledger_available_at_utc: int | None = None,
    overlap_bar_time_utc: int | None = None,
    roll_status: str = "COMMITTED",
    basis: float | None = 0.0,
) -> RolloverDecision:
    return RolloverDecision(
        provider="topstepx",
        live_mode=False,
        root_symbol=root_symbol,
        timeframe="15m",
        source_kind="native",
        roll_seq=roll_seq,
        revision_seq=revision_seq,
        old_contract_id=old_contract_id,
        new_contract_id=new_contract_id,
        roll_decision_utc=roll_decision_utc,
        ledger_available_at_utc=(
            roll_decision_utc if ledger_available_at_utc is None else ledger_available_at_utc
        ),
        overlap_bar_time_utc=overlap_bar_time_utc,
        overlap_bar_close_utc=(
            None if overlap_bar_time_utc is None else overlap_bar_time_utc + 900
        ),
        old_source_available_at_utc=roll_decision_utc,
        new_source_available_at_utc=roll_decision_utc,
        close_old=5000.0,
        close_new=5000.0,
        basis=basis,
        roll_status=roll_status,
        missing_overlap_policy="INELIGIBLE",
        policy_version="panama_same_time_v1",
        pre_roll_buffer_sec=86400,
        reason="test",
    )


def _make_sample_outcome(
    *,
    campaign_id: str = CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    run_id: str = "shadow_v3_live",
    event_id: str = "bt7h-evt-0001",
    opportunity_id: str = "opp_bt7h-evt-0001",
    policy_id: str = POLICY_ID_CHAMPION_V3_FUT,
    outcome_status: str = "DATA_UNRESOLVED",
    exit_reason: str = EXIT_REASON_PENDING_HORIZON,
    source_gen: str = "gen_0001",
    resolved_gen: str | None = None,
    window_tag: str = "CLEAN_OOS_2027",
    outcome_avail: int | None = None,
    net_pnl: float | None = None,
    created_at_utc: int = 1800000000,
) -> dict:
    return {
        "campaign_id": campaign_id,
        "run_id": run_id,
        "opportunity_id": opportunity_id,
        "event_id": event_id,
        "policy_id": policy_id,
        "policy_spec_sha256": "a" * 64,
        "profile_id": PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX,
        "provider": "topstepx",
        "live_mode": False,
        "contract_id": "CON.F.US.MES.H27",
        "timeframe": "135m",
        "source_kind": "native",
        "root_symbol": "MES",
        "entry_timeframe": "135m",
        "rr_target": 2.0,
        "trade_direction": "LONG",
        "anchor_policy": "TRANSLATED_ATR_BRACKET",
        "decision_time_utc": 1800000000,
        "order_eligible_utc": 1800000060,
        "processing_delay_sec": 60,
        "effective_flatten_utc": 1800010000,
        "entry_bar_utc": None,
        "exit_bar_utc": None,
        "sizing_ref_price": 6000.0,
        "modeled_entry_fill": 6000.25,
        "modeled_sl_price": 5995.0,
        "sl_ticks": 20,
        "modeled_fill_to_stop_ticks": 21,
        "one_c_modeled_risk_dollars": 28.72,
        "qty": 8,
        "initial_modeled_risk_dollars": 229.76,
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
        "gross_pnl_dollars": net_pnl,
        "commission_dollars": 0.0 if net_pnl is not None else None,
        "net_pnl_dollars": net_pnl,
        "net_r_deployed": (net_pnl / 229.76) if net_pnl is not None else None,
        "opportunity_budget_return": (net_pnl / 250.0) if net_pnl is not None else None,
        "outcome_status": outcome_status,
        "exit_reason": exit_reason,
        "ambiguous_1m_bar": False,
        "created_at_utc": created_at_utc,
        "source_generation_id": source_gen,
        "resolved_generation_id": resolved_gen,
        "window_tag": window_tag,
        "outcome_available_at_utc": outcome_avail,
    }


def _make_gate(
    *,
    asset_class: str = "FUT",
    level: str = "ok",
    source_status: str = "ok",
    blocked_direction: str | None = None,
    affected_direction: str | None = None,
    allowed_directions: tuple[str, ...] = ("LONG", "SHORT"),
) -> TrendMagic405mGate:
    return TrendMagic405mGate(
        asset_class=asset_class,  # type: ignore[arg-type]
        rule_profile="fut_v1" if asset_class == "FUT" else "fx_v1",
        level=level,  # type: ignore[arg-type]
        reason_code=level,
        action_label=level,
        allowed_directions=allowed_directions,  # type: ignore[arg-type]
        blocked_direction=blocked_direction,  # type: ignore[arg-type]
        affected_direction=affected_direction,  # type: ignore[arg-type]
        tm_dir="bull" if source_status == "ok" else None,
        tm_age=5 if source_status == "ok" else None,
        age_certainty="exact" if source_status == "ok" else "unavailable",
        cci=50.0 if source_status == "ok" else None,
        show_exhaustion_metrics=asset_class == "FUT",
        source_status=source_status,  # type: ignore[arg-type]
        source_bar_time=1799000000 if source_status == "ok" else None,
        source_bar_close_utc=1799024300 if source_status == "ok" else None,
    )


def test_config_resource_guard_reasons_and_external_alert_dir(tmp_path: Path) -> None:
    """Contract: ResourceGuardError carries typed reason, 2 GiB default + env override, external_alert_dir outside warehouse."""
    cfg = _make_cfg(tmp_path)
    assert cfg.min_free_ram_bytes == DEFAULT_MIN_FREE_RAM_BYTES == 2 * 1024**3
    assert cfg.external_alert_dir is not None
    assert cfg.external_alert_dir == cfg.warehouse_dir.parent / f"{cfg.warehouse_dir.name}_external_alerts"

    with pytest.raises(ResourceGuardError) as exc_rss:
        check_resource_guards(
            cfg,
            rss_bytes=cfg.rss_stop_bytes,
            available_ram_bytes=cfg.min_free_ram_bytes + 1,
            free_disk_bytes=cfg.min_free_disk_bytes + 1,
        )
    assert exc_rss.value.reason == "RSS_LIMIT"

    with pytest.raises(ResourceGuardError) as exc_disk:
        check_resource_guards(
            cfg,
            rss_bytes=1024,
            available_ram_bytes=cfg.min_free_ram_bytes + 1,
            free_disk_bytes=cfg.min_free_disk_bytes - 1,
        )
    assert exc_disk.value.reason == "DISK_LOW"

    with pytest.raises(ResourceGuardError) as exc_ram:
        check_resource_guards(
            cfg,
            rss_bytes=1024,
            available_ram_bytes=cfg.min_free_ram_bytes - 1,
            free_disk_bytes=cfg.min_free_disk_bytes + 1,
        )
    assert exc_ram.value.reason == "RAM_LOW"

    cfg_1g = _make_cfg(tmp_path, env={"BT7H_MIN_FREE_RAM_BYTES": str(1024**3)})
    assert cfg_1g.min_free_ram_bytes == 1024**3

    with pytest.raises(ConfigError, match="BT7H_MIN_FREE_RAM_BYTES"):
        _make_cfg(tmp_path, env={"BT7H_MIN_FREE_RAM_BYTES": "0"})

    with pytest.raises(ConfigError, match="BT7H_EXTERNAL_ALERT_DIR"):
        _make_cfg(
            tmp_path,
            env={"BT7H_EXTERNAL_ALERT_DIR": str(tmp_path / "warehouse" / "nested_alerts")},
        )


def test_discover_archive_contracts_7_roots_and_fx_aliases(tmp_path: Path) -> None:
    """Contract: Dynamic discovery scans all 7 roots resolving EU6/BP6/DA6 aliases and skips empty/unknown dirs."""
    assert DEFAULT_TIMEFRAMES == ("1m", "5m", "15m")
    sim_dir = tmp_path / "data" / "parquet" / "topstepx" / "sim"
    expected_contracts = [
        "CON.F.US.BP6.H27",
        "CON.F.US.DA6.H27",
        "CON.F.US.EU6.H27",
        "CON.F.US.MES.H27",
        "CON.F.US.MGC.G27",
        "CON.F.US.MNQ.H27",
        "CON.F.US.MYM.H27",
    ]
    for cid in expected_contracts:
        d = sim_dir / cid
        d.mkdir(parents=True, exist_ok=True)
        (d / "15m.parquet").write_bytes(b"PAR1")

    # Empty dir and unknown root must be ignored.
    (sim_dir / "CON.F.US.MES.EMPTY").mkdir(parents=True, exist_ok=True)
    unknown = sim_dir / "CON.F.US.ES.H27"
    unknown.mkdir(parents=True, exist_ok=True)
    (unknown / "15m.parquet").write_bytes(b"PAR1")

    discovered = discover_archive_contracts(tmp_path / "data", provider="topstepx", live_mode=False)
    assert discovered == tuple(sorted(expected_contracts))


def test_duplicate_15m_timestamp_rejected() -> None:
    """Contract: Duplicate 15m timestamps fail closed prior to resampling (zero volume inflation)."""
    t0 = _ts_utc(2027, 1, 5, 14, 0)
    b1 = _bar(t0, 6000.0, 6002.0, 5999.0, 6001.0, 100.0)
    b2 = _bar(t0, 6000.0, 6003.0, 5999.0, 6002.0, 200.0)

    with pytest.raises(DuplicateTimestampError, match="Duplicate 15m"):
        validate_15m_bars([b1, b2], root_symbol="MES", horizon_close_utc=t0 + 3600)

    timeline = select_causal_contract_segments(
        root_symbol="MES",
        initial_contract_id="CON.F.US.MES.H27",
        roll_decisions=[],
        as_of_utc=t0 + 3600,
    )
    with pytest.raises(DuplicateTimestampError):
        derive_contract_tf_bars(
            timeline=timeline,
            bars_15m_by_contract={"CON.F.US.MES.H27": [b1, b2]},
            horizon_close_utc=t0 + 3600,
        )


def test_rollover_statuses_committed_reset_ineligible() -> None:
    """Contract: COMMITTED switches cleanly, RAW_CONTRACT_RESET omits straddling bucket, INELIGIBLE/broken fail closed."""
    # Find a 135m bucket start on Tuesday 2027-01-05 (open session)
    base_15m = _ts_utc(2027, 1, 5, 14, 0)
    b_open_135, b_end_135 = bucket_bounds(base_15m, "135m", root_symbol="MES")
    mid_switch = b_open_135 + 3 * 900  # inside the 135m bucket

    old_cid = "CON.F.US.MES.Z26"
    new_cid = "CON.F.US.MES.H27"
    later_cid = "CON.F.US.MES.M27"

    # 1. RAW_CONTRACT_RESET mid-bucket omits straddling 135m bucket (no cross-contract blend)
    reset_dec = _make_roll_decision(
        root_symbol="MES",
        roll_seq=1,
        old_contract_id=old_cid,
        new_contract_id=new_cid,
        roll_decision_utc=mid_switch,
        overlap_bar_time_utc=mid_switch - 1,
        roll_status="RAW_CONTRACT_RESET",
        basis=None,
    )
    tl_reset = select_causal_contract_segments(
        root_symbol="MES",
        initial_contract_id=old_cid,
        roll_decisions=[reset_dec],
        as_of_utc=b_end_135 + 10000,
    )
    assert tl_reset.degraded_reason is None
    assert len(tl_reset.segments) == 2
    assert tl_reset.segments[1].is_reset is True
    assert tl_reset.reset_boundaries == (mid_switch,)

    old_bars = [_bar(b_open_135 + i * 900, 6000, 6001, 5999, 6000.5) for i in range(9)]
    new_bars = [_bar(b_open_135 + i * 900, 6010, 6011, 6009, 6010.5) for i in range(18)]
    derived = derive_contract_tf_bars(
        timeline=tl_reset,
        bars_15m_by_contract={old_cid: old_bars, new_cid: new_bars},
        horizon_close_utc=b_end_135 + 20000,
    )
    all_135_times = [b.time for _, bs in derived.segment_bars_135m for b in bs]
    assert b_open_135 not in all_135_times  # straddling bucket omitted
    assert b_end_135 in all_135_times  # next clean new-contract bucket kept

    # 2. INELIGIBLE roll refuses silent switch and marks DEGRADED_INELIGIBLE_ROLL
    inelig_dec = _make_roll_decision(
        root_symbol="MES",
        roll_seq=1,
        old_contract_id=old_cid,
        new_contract_id=new_cid,
        roll_decision_utc=mid_switch,
        roll_status="INELIGIBLE",
        basis=None,
    )
    tl_inelig = select_causal_contract_segments(
        root_symbol="MES",
        initial_contract_id=old_cid,
        roll_decisions=[inelig_dec],
        as_of_utc=b_end_135 + 10000,
    )
    assert tl_inelig.degraded_reason == DEGRADED_INELIGIBLE_ROLL
    assert all(seg.contract_id == old_cid for seg in tl_inelig.segments)

    # 3. Broken chain fails closed DEGRADED_BROKEN_ROLL_CHAIN
    broken_dec = _make_roll_decision(
        root_symbol="MES",
        roll_seq=1,
        old_contract_id=new_cid,  # mismatch vs initial old_cid
        new_contract_id=later_cid,
        roll_decision_utc=mid_switch,
        roll_status="COMMITTED",
    )
    tl_broken = select_causal_contract_segments(
        root_symbol="MES",
        initial_contract_id=old_cid,
        roll_decisions=[broken_dec],
        as_of_utc=b_end_135 + 10000,
    )
    assert tl_broken.degraded_reason == DEGRADED_BROKEN_ROLL_CHAIN


def test_contiguous_1m_prefix_early_exit_vs_gap_vs_horizon() -> None:
    """Contract: Causal closed-1m prefix accepts exit-before-gap, finalizes gap-before-exit, excludes bar at horizon, skips halt."""
    profile = build_topstep_50k_combine_v2_fx_profile(created_at_utc=1800000000)
    champ = {p.policy_id: p for p in build_v3_policy_records(now_utc=1800000000)}[POLICY_ID_CHAMPION_V3_FUT]

    # Tuesday 2027-01-05 15:00 UTC (10:00 ET, well before 16:05 ET flatten)
    t_trig_close = _ts_utc(2027, 1, 5, 15, 0)
    t_elig = t_trig_close + 60
    opp = OfferedOpportunity(
        opportunity_id="opp_test_1",
        event_id="bt7h-evt-test-1",
        root_symbol="MES",
        asset_class="FUT",
        contract_id="CON.F.US.MES.H27",
        zone_id="bt7h-z1",
        zone_kind="LOW",
        case_type="CASE_1_SUPER_REVERSE",
        direction="LONG",
        bar_135m_time_utc=t_trig_close - 8100,
        trigger_close_utc=t_trig_close,
        order_eligible_utc=t_elig,
        sizing_ref_price=6000.0,
        atr5_135m=1.0,  # 4 ticks SL
        gate=_make_gate(asset_class="FUT", level="ok"),
        window_tag="CLEAN_OOS_2027",
    )

    # Case A: Early TP exit on bar t_elig+60 BEFORE a gap at t_elig+120
    bars_early_exit = [
        _bar(t_elig, 6000.0, 6000.5, 5999.75, 6000.25),
        _bar(t_elig + 60, 6000.25, 6010.0, 6000.25, 6009.5),  # hits TP cleanly
        # gap at t_elig + 120
        _bar(t_elig + 180, 6009.0, 6010.0, 6008.0, 6009.0),
    ]
    row_early, _ = simulate_with_causal_1m_prefix(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        run_id="shadow_v3_live",
        opp=opp,
        policy=champ,
        profile=profile,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        bars_1m=bars_early_exit,
        capture_horizon_utc=t_elig + 3600,
        generation_id="gen_0001",
        now_utc=t_elig + 3600,
    )
    assert row_early["outcome_status"] == "FILLED_CLOSED"
    assert row_early["exit_reason"] == "TAKE_PROFIT"
    assert row_early["resolved_generation_id"] == "gen_0001"
    assert row_early["outcome_available_at_utc"] == t_elig + 120

    # Case B: Gap at t_elig + 60 BEFORE apparent TP at t_elig + 120 -> finalized MISSING_OPEN_SESSION_1M_BAR
    bars_gap_before_exit = [
        _bar(t_elig, 6000.0, 6000.5, 5999.75, 6000.25),
        # missing t_elig + 60
        _bar(t_elig + 120, 6000.25, 6010.0, 6000.25, 6009.5),
    ]
    row_gap, _ = simulate_with_causal_1m_prefix(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        run_id="shadow_v3_live",
        opp=opp,
        policy=champ,
        profile=profile,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        bars_1m=bars_gap_before_exit,
        capture_horizon_utc=t_elig + 3600,
        generation_id="gen_0001",
        now_utc=t_elig + 3600,
    )
    assert row_gap["outcome_status"] == "DATA_UNRESOLVED"
    assert row_gap["exit_reason"] == EXIT_REASON_MISSING_OPEN_1M
    assert row_gap["net_pnl_dollars"] is None
    assert row_gap["resolved_generation_id"] == "gen_0001"
    assert row_gap["outcome_available_at_utc"] == t_elig + 120

    # Case C: Bar opening AT capture_horizon_utc is excluded -> PENDING_HORIZON_INCOMPLETE (resolved_generation_id=None)
    bars_at_horizon = [
        _bar(t_elig, 6000.0, 6000.5, 5999.75, 6000.25),
        _bar(t_elig + 60, 6000.25, 6010.0, 6000.25, 6009.5),  # opens AT horizon -> must be excluded
    ]
    row_pend, _ = simulate_with_causal_1m_prefix(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        run_id="shadow_v3_live",
        opp=opp,
        policy=champ,
        profile=profile,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        bars_1m=bars_at_horizon,
        capture_horizon_utc=t_elig + 60,
        generation_id="gen_0001",
        now_utc=t_elig + 60,
    )
    assert row_pend["outcome_status"] == "DATA_UNRESOLVED"
    assert row_pend["exit_reason"] == EXIT_REASON_PENDING_HORIZON
    assert row_pend["net_pnl_dollars"] is None
    assert row_pend["resolved_generation_id"] is None
    assert row_pend["outcome_available_at_utc"] is None

    # Case D: Scheduled Globex daily halt (17:00-18:00 ET on Tuesday = 22:00-23:00 UTC) is skipped cleanly
    halt_start = _ts_utc(2027, 1, 5, 22, 0)
    halt_reopen = _ts_utc(2027, 1, 5, 23, 0)
    pref_halt = extract_contiguous_closed_1m_prefix(
        [
            _bar(halt_reopen, 6000, 6001, 5999, 6000.5),
            _bar(halt_reopen + 60, 6000.5, 6001.5, 6000, 6001),
        ],
        order_eligible_utc=halt_start,
        effective_flatten_utc=halt_reopen + 3600,
        capture_horizon_utc=halt_reopen + 120,
        root_symbol="MES",
    )
    assert pref_halt.first_expected_open_utc == halt_reopen
    assert pref_halt.first_gap_utc is None
    assert len(pref_halt.prefix_bars) == 2


def test_gate_precedence_and_paired_universe() -> None:
    """Contract: v3 policies executable, v2 untouched, Gate reject emits NO_FILL with paired opportunity_id, N/A fails open."""
    v2_records = build_default_policy_records(now_utc=1800000000)
    assert len(v2_records) == 4

    v3_records = build_v3_policy_records(now_utc=1800000000)
    assert len(v3_records) == 4
    v3_map = {p.policy_id: p for p in v3_records}
    for pol in v3_records:
        assert_policy_executable(pol)
        assert len(pol.policy_spec_sha256) == 64

    # FUT Gate strict precedence
    g_block = _make_gate(asset_class="FUT", level="block", blocked_direction="LONG", allowed_directions=("SHORT",))
    d_block = evaluate_v3_gate_decision(policy_id=POLICY_ID_CHAL_V3_FUT_GATE_STRICT, signal_direction="LONG", gate=g_block)
    assert d_block.action == "REJECT" and d_block.exit_reason == EXIT_REASON_GATE_CCI_SPIKE

    g_caution = _make_gate(asset_class="FUT", level="caution", affected_direction="SHORT", allowed_directions=("LONG", "SHORT"))
    d_caution = evaluate_v3_gate_decision(policy_id=POLICY_ID_CHAL_V3_FUT_GATE_STRICT, signal_direction="SHORT", gate=g_caution)
    assert d_caution.action == "REJECT" and d_caution.exit_reason == EXIT_REASON_GATE_LATE_TREND

    g_unavail = _make_gate(asset_class="FUT", level="unavailable", source_status="incomplete")
    d_na = evaluate_v3_gate_decision(policy_id=POLICY_ID_CHAL_V3_FUT_GATE_STRICT, signal_direction="LONG", gate=g_unavail)
    assert d_na.usable is False and d_na.action == "FAIL_OPEN"

    # Champion advisory only
    d_champ = evaluate_v3_gate_decision(policy_id=POLICY_ID_CHAMPION_V3_FUT, signal_direction="LONG", gate=g_block)
    assert d_champ.action == "ALLOW"

    # FX Gate alignment precedence
    g_fx_counter = _make_gate(asset_class="FX", level="block", blocked_direction="SHORT", allowed_directions=("LONG",))
    d_fx = evaluate_v3_gate_decision(policy_id=POLICY_ID_CHAL_V3_FX_TM405_ALIGN, signal_direction="SHORT", gate=g_fx_counter)
    assert d_fx.action == "REJECT" and d_fx.exit_reason == EXIT_REASON_GATE_COUNTER_TM405

    # Verify FX excludes CASE_4_WEAK_REVERSE before Unified 1-Claim consumption
    t_z = _ts_utc(2027, 1, 5, 0, 0)
    low_zone = BT7HZone(
        zone_id="bt7h-fx-c4",
        kind="LOW",
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.EU6.H27",
        calculation_version="bt7h_v3",
        bar1_time_utc=t_z - 48600,
        bar2_time_utc=t_z - 24300,
        activated_at_close_utc=t_z,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=1.0800,
        mid=1.0850,
        top=1.0900,
        status="ACTIVE",
    )
    prev_b = _bar(t_z, 1.0840, 1.0845, 1.0830, 1.0835)
    curr_c4 = _bar(t_z + 8100, 1.0835, 1.0848, 1.0830, 1.0840)
    assert classify_bt7h_135m_case(low_zone, prev_b, curr_c4, asset_class="FUT") == "CASE_4_WEAK_REVERSE"
    assert classify_bt7h_135m_case(low_zone, prev_b, curr_c4, asset_class="FX") is None

    # Rejected Challenger row preserves shared opportunity_id as zero-return NO_FILL
    profile = build_topstep_50k_combine_v2_fx_profile(created_at_utc=1800000000)
    t_elig = _ts_utc(2027, 1, 5, 15, 1)
    opp = OfferedOpportunity(
        opportunity_id="opp_pair_1",
        event_id="bt7h-evt-pair-1",
        root_symbol="MES",
        asset_class="FUT",
        contract_id="CON.F.US.MES.H27",
        zone_id="bt7h-z1",
        zone_kind="LOW",
        case_type="CASE_1_SUPER_REVERSE",
        direction="LONG",
        bar_135m_time_utc=t_elig - 8160,
        trigger_close_utc=t_elig - 60,
        order_eligible_utc=t_elig,
        sizing_ref_price=6000.0,
        atr5_135m=1.0,
        gate=g_block,
        window_tag="CLEAN_OOS_2027",
    )
    chal_row, _ = simulate_with_causal_1m_prefix(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        run_id="shadow_v3_live",
        opp=opp,
        policy=v3_map[POLICY_ID_CHAL_V3_FUT_GATE_STRICT],
        profile=profile,
        provider="topstepx",
        live_mode=False,
        source_kind="native",
        bars_1m=[],
        capture_horizon_utc=t_elig + 3600,
        generation_id="gen_0001",
        now_utc=t_elig + 3600,
    )
    assert chal_row["opportunity_id"] == "opp_pair_1"
    assert chal_row["outcome_status"] == "NO_FILL"
    assert chal_row["exit_reason"] == EXIT_REASON_GATE_CCI_SPIKE
    assert chal_row["qty"] == 0
    assert chal_row["net_pnl_dollars"] == 0.0
    assert chal_row["net_r_deployed"] is None
    assert chal_row["opportunity_budget_return"] == 0.0
    assert chal_row["resolved_generation_id"] == "gen_0001"
    assert chal_row["outcome_available_at_utc"] == t_elig

    # Omission from paired common universe trips PolicySpecificDeletionError
    ig07 = build_owner_frozen_ig07_policy()
    champ_eval = OpportunityOutcomeRow(
        opportunity_id="opp_pair_1",
        event_id="bt7h-evt-pair-1",
        group_id="g1",
        policy_id=POLICY_ID_CHAMPION_V3_FUT,
        decision_time_utc=t_elig - 60,
        block_key="2027-01-05",
        week_key="2027-W01",
        status="FILLED",
        net_pnl_dollars=100.0,
        net_r_deployed=1.0,
    )
    with pytest.raises(PolicySpecificDeletionError):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=["opp_pair_1"],
            champion_rows=[champ_eval],
            challenger_rows=[],
            policy=ig07,
        )


def test_finalized_gap_immutable_across_generations(tmp_path: Path) -> None:
    """Contract: Finalized MISSING_OPEN_SESSION_1M_BAR with non-NULL resolved_generation_id is immutable under ON CONFLICT."""
    cfg = _make_cfg(tmp_path)
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ensure_archive_schema(conn)
        gap_row = _make_sample_outcome(
            event_id="bt7h-evt-gap",
            outcome_status="DATA_UNRESOLVED",
            exit_reason=EXIT_REASON_MISSING_OPEN_1M,
            source_gen="gen_0001",
            resolved_gen="gen_0001",
            window_tag="CLEAN_OOS_2027",
            outcome_avail=1800000120,
            net_pnl=None,
            created_at_utc=1800000000,
        )
        project_action_outcome_to_catalog(conn, gap_row)

        later_attempt = _make_sample_outcome(
            event_id="bt7h-evt-gap",
            outcome_status="FILLED_CLOSED",
            exit_reason="TAKE_PROFIT",
            source_gen="gen_0002",
            resolved_gen="gen_0002",
            window_tag="INSPECTED_OCT_DEC_2026",
            outcome_avail=1800000240,
            net_pnl=500.0,
            created_at_utc=1800009999,
        )
        project_action_outcome_to_catalog(conn, later_attempt)

        fetched = conn.execute(
            """
            SELECT outcome_status, exit_reason, net_pnl_dollars,
                   source_generation_id, resolved_generation_id, window_tag, created_at_utc
            FROM action_outcomes WHERE event_id = 'bt7h-evt-gap'
            """
        ).fetchone()
        assert fetched == (
            "DATA_UNRESOLVED",
            EXIT_REASON_MISSING_OPEN_1M,
            None,
            "gen_0001",
            "gen_0001",
            "CLEAN_OOS_2027",
            1800000000,
        )
    finally:
        conn.close()


def test_pending_horizon_resolves_on_next_generation(tmp_path: Path) -> None:
    """Contract: Pending PENDING_HORIZON_INCOMPLETE transitions once to FILLED_CLOSED and stays immutable after."""
    cfg = _make_cfg(tmp_path)
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ensure_archive_schema(conn)
        pending = _make_sample_outcome(
            event_id="bt7h-evt-pend",
            outcome_status="DATA_UNRESOLVED",
            exit_reason=EXIT_REASON_PENDING_HORIZON,
            source_gen="gen_0001",
            resolved_gen=None,
            window_tag="CLEAN_OOS_2027",
            outcome_avail=None,
            net_pnl=None,
            created_at_utc=1800000000,
        )
        project_action_outcome_to_catalog(conn, pending)

        resolved = _make_sample_outcome(
            event_id="bt7h-evt-pend",
            outcome_status="FILLED_CLOSED",
            exit_reason="TAKE_PROFIT",
            source_gen="gen_0002",
            resolved_gen="gen_0002",
            window_tag="POST_WINDOW",
            outcome_avail=1800000600,
            net_pnl=250.0,
            created_at_utc=1800000600,
        )
        project_action_outcome_to_catalog(conn, resolved)

        # Gen 3 attempts to overwrite terminal outcome — must be ignored!
        gen3 = _make_sample_outcome(
            event_id="bt7h-evt-pend",
            outcome_status="FILLED_CLOSED",
            exit_reason="STOP_LOSS",
            source_gen="gen_0003",
            resolved_gen="gen_0003",
            window_tag="POST_WINDOW",
            outcome_avail=1800000900,
            net_pnl=-250.0,
            created_at_utc=1800000900,
        )
        project_action_outcome_to_catalog(conn, gen3)

        fetched = conn.execute(
            """
            SELECT outcome_status, exit_reason, net_pnl_dollars,
                   source_generation_id, resolved_generation_id, window_tag,
                   outcome_available_at_utc, created_at_utc
            FROM action_outcomes WHERE event_id = 'bt7h-evt-pend'
            """
        ).fetchone()
        assert fetched == (
            "FILLED_CLOSED",
            "TAKE_PROFIT",
            250.0,
            "gen_0001",  # immutable source_generation_id
            "gen_0002",  # updated resolving generation
            "CLEAN_OOS_2027",  # immutable window_tag
            1800000600,
            1800000000,  # immutable created_at_utc
        )
    finally:
        conn.close()


def test_crash_recovery_and_reversed_enumeration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Contract: Commit->Project->Ack recovers across crashes, enforces monotonic rev replay under reversed enumeration, handles lock contention."""
    cfg = _make_cfg(tmp_path)
    cfg.warehouse_dir.mkdir(parents=True, exist_ok=True)
    seed_v3_policy_definitions(cfg, now_utc=1800000000)

    # Crash 1: after commit file write (rev=1 pending)
    pend_row = _make_sample_outcome(
        event_id="bt7h-evt-rec",
        outcome_status="DATA_UNRESOLVED",
        exit_reason=EXIT_REASON_PENDING_HORIZON,
        source_gen="gen_0001",
        resolved_gen=None,
        net_pnl=None,
    )
    with pytest.raises(ShadowCrashError, match="commit file write"):
        commit_project_ack_outcomes(
            cfg,
            campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            generation_id="gen_0001",
            action_outcomes=[pend_row],
            now_utc=1800000100,
            crash_after="post_commit_write",
        )
    # Zero duplicate sim/run_*.json files created
    assert list(cfg.sim_dir.glob("run_*.json")) == []
    assert load_shadow_capture_state(cfg)["campaigns"] == {}

    replayed = reconcile_shadow_commits(cfg)
    assert replayed[CAMPAIGN_ID_BT7H_V3_FUT_2027Q1] == 1
    assert load_shadow_capture_state(cfg)["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["acknowledged_revision_seq"] == 1

    # Crash 2: after DuckDB COMMIT before watermark update (rev=2 resolves pending -> FILLED_CLOSED)
    res_row = _make_sample_outcome(
        event_id="bt7h-evt-rec",
        outcome_status="FILLED_CLOSED",
        exit_reason="TAKE_PROFIT",
        source_gen="gen_0002",
        resolved_gen="gen_0002",
        outcome_avail=1800000500,
        net_pnl=300.0,
    )
    with pytest.raises(ShadowCrashError, match="DuckDB COMMIT"):
        commit_project_ack_outcomes(
            cfg,
            campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
            generation_id="gen_0002",
            action_outcomes=[res_row],
            now_utc=1800000500,
            crash_after="post_duckdb_commit",
        )
    assert load_shadow_capture_state(cfg)["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["acknowledged_revision_seq"] == 1

    # Force reversed directory enumeration when rebuilding DuckDB purely from shadow_commits/
    orig_rglob = Path.rglob

    def _reversed_rglob(self: Path, pattern: str):
        items = list(orig_rglob(self, pattern))
        return iter(reversed(items))

    monkeypatch.setattr(Path, "rglob", _reversed_rglob)
    sim_buckets = _read_sim_records(cfg)
    assert [r["outcome_status"] for r in sim_buckets["action_outcomes"]] == [
        "DATA_UNRESOLVED",
        "FILLED_CLOSED",
    ]
    monkeypatch.setattr(Path, "rglob", orig_rglob)

    # Full rebuild from manifests + shadow_commits yields exactly 1 resolved row
    cfg.duckdb_path.unlink()
    rebuild_catalog_only(cfg, reason="Shadow commit reversed rebuild test")
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        rows = conn.execute(
            "SELECT outcome_status, exit_reason, net_pnl_dollars, resolved_generation_id FROM action_outcomes"
        ).fetchall()
        assert rows == [("FILLED_CLOSED", "TAKE_PROFIT", 300.0, "gen_0002")]
    finally:
        conn.close()

    # Watermark recovers idempotently
    assert reconcile_shadow_commits(cfg)[CAMPAIGN_ID_BT7H_V3_FUT_2027Q1] == 1
    assert shadow_state_path(cfg).is_file()
    assert load_shadow_capture_state(cfg)["campaigns"][CAMPAIGN_ID_BT7H_V3_FUT_2027Q1]["acknowledged_revision_seq"] == 2

    # Tampered commit hash fails closed
    cfiles = sorted(shadow_commits_dir(cfg, CAMPAIGN_ID_BT7H_V3_FUT_2027Q1).glob("commit_*.json"))
    bad_data = json.loads(cfiles[-1].read_text(encoding="utf-8"))
    bad_data["commit_sha256"] = "0" * 64
    cfiles[-1].write_text(json.dumps(bad_data), encoding="utf-8")
    with pytest.raises(PublishError, match="SHA-256 mismatch"):
        _read_sim_records(cfg)

    # Overlapping concurrent shadow-capture run hits WarehouseWriterLock -> BUSY_LOCK_CONTENTION
    with WarehouseWriterLock(cfg.lock_path, timeout_sec=0.0):
        busy_cfg = _make_cfg(tmp_path, env={"BT7H_LOCK_TIMEOUT_SEC": "0.0"})
        report = run_shadow_capture(busy_cfg)
        assert report.status == "BUSY_LOCK_CONTENTION"


def test_six_state_eligibility_and_ig07_freeze(tmp_path: Path) -> None:
    """Contract: Exact IG-07 policy hash, 6-state UTC boundary precedence, sticky inspection, and dual open-ended v3 campaigns."""
    ig07 = build_owner_frozen_ig07_policy()
    comp = ig07.validate_completeness()
    assert comp.is_complete is True
    assert comp.status == "COMPLETE"
    assert ig07.policy_sha256 == OWNER_FROZEN_IG07_POLICY_SHA256

    frozen_ts = _ts_utc(2027, 1, 2, 0, 0)
    activated_ts = _ts_utc(2027, 1, 3, 0, 0)
    obs_cutoff = _ts_utc(2027, 2, 1, 0, 0)

    assert classify_campaign_window(
        INSPECTED_OCT_DEC_2026_START_UTC - 1,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "PRE_WINDOW"
    assert classify_campaign_window(
        INSPECTED_OCT_DEC_2026_START_UTC,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "INSPECTED_OCT_DEC_2026"
    assert classify_campaign_window(
        INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC - 1,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "INSPECTED_OCT_DEC_2026"
    assert classify_campaign_window(
        INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "PRE_ACTIVATION"
    assert classify_campaign_window(
        activated_ts,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "CLEAN_OOS_2027"
    assert classify_campaign_window(
        obs_cutoff + 1,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
    ) == "POST_WINDOW"
    # Sticky inspection overrides even Clean OOS timestamp
    assert classify_campaign_window(
        activated_ts + 100,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
        existing_window_tag=INSPECTED_OCT_DEC_2026_LABEL,
    ) == "INSPECTED_OCT_DEC_2026"
    assert classify_campaign_window(
        activated_ts + 100,
        frozen_at_utc=frozen_ts,
        activated_at_utc=activated_ts,
        observation_cutoff_utc=obs_cutoff,
        excluded_windows=[("AD_HOC_PEEK", activated_ts, activated_ts + 500)],
    ) == "INSPECTED_AD_HOC"

    cfg = _make_cfg(tmp_path)
    pol_map = {p.policy_id: p for p in build_v3_policy_records(now_utc=frozen_ts)}
    camp_fut = build_v3_fut_campaign(
        data_manifest_sha256="b" * 64,
        champion_policy_sha256=pol_map[POLICY_ID_CHAMPION_V3_FUT].policy_spec_sha256,
        activated_at_utc=activated_ts,
        now_utc=frozen_ts,
    )
    camp_fx = build_v3_fx_campaign(
        data_manifest_sha256="b" * 64,
        champion_policy_sha256=pol_map[POLICY_ID_CHAMPION_V3_FX].policy_spec_sha256,
        activated_at_utc=activated_ts,
        now_utc=frozen_ts,
    )
    assert camp_fut.campaign_id == CAMPAIGN_ID_BT7H_V3_FUT_2027Q1
    assert camp_fx.campaign_id == CAMPAIGN_ID_BT7H_V3_FX_2027Q1
    assert camp_fut.campaign_end_utc is None
    assert camp_fx.campaign_end_utc is None
    assert camp_fut.eligibility_policy.policy_sha256 == OWNER_FROZEN_IG07_POLICY_SHA256
    assert camp_fx.eligibility_policy.policy_sha256 == OWNER_FROZEN_IG07_POLICY_SHA256

    persist_wp5a_records(
        cfg,
        filename="campaigns_v3.json",
        evaluation_campaigns=[camp_fut.to_catalog_dict(), camp_fx.to_catalog_dict()],
    )
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        rows = conn.execute(
            "SELECT campaign_id, profile_id, root_symbols_json, activated_at_utc, campaign_end_utc "
            "FROM evaluation_campaigns ORDER BY campaign_id"
        ).fetchall()
        assert len(rows) == 2
        assert rows[0][0] == CAMPAIGN_ID_BT7H_V3_FUT_2027Q1
        assert json.loads(rows[0][2]) == ["MES", "MNQ", "MYM", "MGC"]
        assert rows[0][4] is None
        assert rows[1][0] == CAMPAIGN_ID_BT7H_V3_FX_2027Q1
        assert json.loads(rows[1][2]) == ["6E", "6B", "6A"]
        assert rows[1][4] is None
    finally:
        conn.close()


def test_fx_v2_profile_and_costed_exemplars() -> None:
    """Contract: v1 profile untouched, v2_fx charges exact $4.22 RT for 6E/6B/6A across costed exemplars."""
    v1 = build_topstep_50k_combine_profile()
    assert v1.profile_id == PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V1
    assert set(v1.round_turn_fees.keys()) == {"MES", "MNQ", "MYM", "MGC"}

    v2 = build_topstep_50k_combine_v2_fx_profile()
    assert v2.profile_id == PROFILE_ID_TOPSTEP_50K_COMBINE_DLL1000_V2_FX
    assert v2.round_turn_fee("6E") == 4.22
    assert v2.round_turn_fee("6B") == 4.22
    assert v2.round_turn_fee("6A") == 4.22
    assert v2.round_turn_fee("MES") == 1.22
    assert v2.round_turn_fee("MGC") == 1.92

    fx_policy = {p.policy_id: p for p in build_v3_policy_records(now_utc=1800000000)}[POLICY_ID_CHAMPION_V3_FX]
    t_elig = _ts_utc(2027, 1, 5, 15, 0)
    for root, ref_price, contract in (
        ("6E", 1.10000, "CON.F.US.EU6.H27"),
        ("6B", 1.2500, "CON.F.US.BP6.H27"),
        ("6A", 0.65000, "CON.F.US.DA6.H27"),
    ):
        spec = get_instrument_spec(root)
        stop_plan = compute_135m_atr_stop_plan(
            bar135_close=ref_price,
            atr_135m=spec.tick_size * 4,
            tick_size=spec.tick_size,
            min_sl_ticks=4,
        )
        bars_1m = [
            _bar(t_elig, ref_price, ref_price + spec.tick_size, ref_price - spec.tick_size, ref_price),
            _bar(
                t_elig + 60,
                ref_price,
                ref_price + 25 * spec.tick_size,  # hits 2.0R TP cleanly
                ref_price,
                ref_price + 20 * spec.tick_size,
            ),
        ]
        outcome = simulate_single_action(
            campaign_id=CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
            run_id="exemplar",
            opportunity_id=f"opp_{root}",
            event_id=f"evt_{root}",
            policy=fx_policy,
            profile=v2,
            provider="topstepx",
            live_mode=False,
            contract_id=contract,
            source_kind="native",
            root_symbol=root,
            entry_timeframe="135m",
            direction="LONG",
            stop_plan=stop_plan,
            rr_target=2.0,
            decision_time_utc=t_elig - 60,
            order_eligible_utc=t_elig,
            processing_delay_sec=60,
            effective_flatten_utc=t_elig + 3600,
            bars_1m=bars_1m,
            cost_stress_multiplier=1.0,
            now_utc=t_elig + 120,
        )
        assert outcome.outcome_status == "FILLED_CLOSED"
        assert outcome.qty >= 1
        assert outcome.commission_dollars == pytest.approx(4.22 * outcome.qty)
        assert outcome.net_pnl_dollars == pytest.approx(
            outcome.gross_pnl_dollars - 4.22 * outcome.qty
        )


def test_generate_root_opportunities_zone_activation_and_post_break_expiry() -> None:
    """Contract (P1-001): 405m zone activating at trigger_close_utc is ineligible on that 135m bar, and POST_BREAK expires after prev_135_close_utc."""
    from unittest.mock import patch

    # Build 8 aligned open-session 135m bars on Tuesday 2027-01-05..06
    start_405 = _ts_utc(2027, 1, 5, 1, 0)
    b405_open, b405_end = bucket_bounds(start_405, "405m", root_symbol="MES")
    bars_405m: list[OHLCVBar] = []
    bars_135m: list[OHLCVBar] = []
    cur = b405_open
    for _ in range(4):
        bo, be = bucket_bounds(cur, "405m", root_symbol="MES")
        bars_405m.append(_bar(bo, 6000.0, 6010.0, 5990.0, 6005.0))
        sub = bo
        while sub < be:
            so, se = bucket_bounds(sub, "135m", root_symbol="MES")
            if so < be:
                bars_135m.append(_bar(so, 6000.0, 6010.0, 5990.0, 6005.0))
            sub = se
        cur = be

    assert len(bars_135m) >= 8
    # Pick bar_idx=5 whose close equals a 405m bar close (so zone activates AT bar_idx=5's trigger_close_utc)
    target_405 = bars_405m[1]
    _, z_act_close = bucket_bounds(target_405.time, "405m", root_symbol="MES")
    # Pick a later 405m close for invalidation
    inv_405 = bars_405m[2]
    _, z_inv_close = bucket_bounds(inv_405.time, "405m", root_symbol="MES")

    active_zone = BT7HZone(
        zone_id="bt7h-causal-z1",
        kind="LOW",
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.H27",
        calculation_version="bt7h_v3",
        bar1_time_utc=bars_405m[0].time,
        bar2_time_utc=target_405.time,
        activated_at_close_utc=z_act_close,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=5995.0,
        mid=6000.0,
        top=6005.0,
        status="ACTIVE",
    )
    closed_zone = BT7HZone(
        **{
            **active_zone.__dict__,
            "status": "CLOSED",
            "invalidated_at_close_utc": z_inv_close,
            "closed_by_bar_time_utc": inv_405.time,
        }
    )

    # Craft 135m bars: bar closing at z_act_close matches Case 4 (prev_close < mid, close <= mid);
    # bars after z_inv_close match POST_BREAK (prev_close < mid, close <= mid).
    crafted_135: list[OHLCVBar] = []
    for b in bars_135m:
        crafted_135.append(_bar(b.time, 5998.0, 6002.0, 5994.0, 5997.0))

    class _FakeState:
        def __init__(self, highs: tuple[BT7HZone, ...], lows: tuple[BT7HZone, ...]) -> None:
            self.active_highs = highs
            self.active_lows = lows

    def _fake_step(state, bar, **_kw):
        if bar.time == target_405.time:
            return _FakeState((), (active_zone,)), []
        if bar.time == inv_405.time:
            return _FakeState((), ()), [closed_zone]
        return state or _FakeState((), ()), []

    seg = ContractSegment(contract_id="CON.F.US.MES.H27", start_utc=None, end_utc=None, is_reset=False)
    derived = DerivedRootBars(
        root_symbol="MES",
        segment_bars_135m=((seg, tuple(crafted_135)),),
        segment_bars_405m=((seg, tuple(bars_405m)),),
    )

    # First run with NO claim consumption by patching bt7h_claim_group_for_case?
    # Better: verify directly that bar closing at z_act_close does NOT emit active_zone,
    # AND in a separate run where active_zone was never claimed before invalidation,
    # POST_BREAK fires ONLY at prev_135_close == z_inv_close, never on later bars!
    with patch("research.ops.shadow_capture.step_bt7h_state", side_effect=_fake_step):
        opps_act = generate_root_opportunities(
            derived=derived,
            capture_horizon_utc=z_inv_close + 40_000,
            frozen_at_utc=0,
            activated_at_utc=0,
        )
    # Bar closing AT z_act_close must NOT trigger the zone (activated_at_close_utc > bar_open_utc)
    for opp in opps_act:
        assert opp.bar_135m_time_utc >= z_act_close

    # Verify stale POST_BREAK expires: craft bars where only bars strictly AFTER z_inv_close + 8100 trigger
    late_only_135 = [
        _bar(b.time, 6002.0, 6005.0, 6000.5, 6003.0)  # stays above mid -> no trigger
        if bucket_bounds(b.time, "135m", root_symbol="MES")[1] <= z_inv_close + 8100
        else _bar(b.time, 5998.0, 6001.0, 5995.0, 5997.0)  # would match POST_BREAK if not expired
        for b in bars_135m
    ]
    derived_late = DerivedRootBars(
        root_symbol="MES",
        segment_bars_135m=((seg, tuple(late_only_135)),),
        segment_bars_405m=((seg, tuple(bars_405m)),),
    )
    with patch("research.ops.shadow_capture.step_bt7h_state", side_effect=_fake_step):
        opps_expired = generate_root_opportunities(
            derived=derived_late,
            capture_horizon_utc=z_inv_close + 40_000,
            frozen_at_utc=0,
            activated_at_utc=0,
        )
    # Zone invalidated at z_inv_close must NOT emit POST_BREAK two+ bars later
    assert opps_expired == ()


def test_run_shadow_capture_z26_to_h27_campaign_metadata_and_truncated_commit_chain(
    tmp_path: Path,
) -> None:
    """Contract (P1-002/003, SEC-LOW-002/003): Z26 picked before H27, DuckDB campaign metadata loaded, tampered pointer rejected, truncated commit chain rejected."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from research.archive.publisher import _sha256_bytes, _sha256_file
    from research.roll.rollover import RolloverDecision

    cfg = _make_cfg(tmp_path)
    cfg.warehouse_dir.mkdir(parents=True, exist_ok=True)
    seed_v3_policy_definitions(cfg, now_utc=1800000000)

    # 1. Build real Parquet generation with BOTH CON.F.US.MES.H27 and CON.F.US.MES.Z26
    gen_id = "gen_20270105T000000Z_0001"
    gen_dir = cfg.generations_dir / gen_id
    t_start = _ts_utc(2027, 1, 5, 1, 0)
    b_open, _ = bucket_bounds(t_start, "15m", root_symbol="MES")
    z26_bars = [_bar(b_open + i * 900, 6000.0, 6002.0, 5999.0, 6001.0) for i in range(18)]
    h27_bars = [_bar(b_open + (18 + i) * 900, 6010.0, 6012.0, 6009.0, 6011.0) for i in range(18)]
    switch_ts = h27_bars[0].time
    horizon = h27_bars[-1].time + 900

    datasets_manifest = []
    for cid, bars in (("CON.F.US.MES.H27", h27_bars), ("CON.F.US.MES.Z26", z26_bars)):
        rel = Path("raw_contracts/topstepx/sim") / cid / "15m.native.parquet"
        abs_p = gen_dir / rel
        abs_p.parent.mkdir(parents=True, exist_ok=True)
        table = pa.table(
            {
                "time": pa.array([b.time for b in bars], type=pa.int64()),
                "open": pa.array([b.open for b in bars], type=pa.float64()),
                "high": pa.array([b.high for b in bars], type=pa.float64()),
                "low": pa.array([b.low for b in bars], type=pa.float64()),
                "close": pa.array([b.close for b in bars], type=pa.float64()),
                "volume": pa.array([b.volume for b in bars], type=pa.float64()),
                "is_closed": pa.array([b.is_closed for b in bars], type=pa.bool_()),
            }
        )
        pq.write_table(table, abs_p)
        datasets_manifest.append(
            {
                "provider": "topstepx",
                "live_mode": False,
                "contract_id": cid,
                "timeframe": "15m",
                "source_kind": "native",
                "root_symbol": "MES",
                "rel_path": rel.as_posix(),
                "file_sha256": _sha256_file(abs_p),
            }
        )

    manifest_path = gen_dir / "manifest.json"
    manifest_bytes = json.dumps(
        {"generation_id": gen_id, "capture_horizon_utc": horizon, "datasets": datasets_manifest},
        sort_keys=True,
    ).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    manifest_sha = _sha256_bytes(manifest_bytes)
    cfg.current_pointer_path.write_text(
        json.dumps(
            {
                "generation_id": gen_id,
                "manifest_sha256": manifest_sha,
                "selection_mode": "AUTO_LATEST",
            }
        ),
        encoding="utf-8",
    )

    # 2. Seed rollover Z26 -> H27 in DuckDB and persisted evaluation_campaigns metadata
    roll_dec = _make_roll_decision(
        root_symbol="MES",
        roll_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        roll_decision_utc=switch_ts,
        overlap_bar_time_utc=switch_ts - 1,
        roll_status="COMMITTED",
        basis=10.0,
    )
    assert isinstance(roll_dec, RolloverDecision)
    frozen_ts = _ts_utc(2027, 1, 2, 0, 0)
    activated_ts = _ts_utc(2027, 1, 4, 0, 0)
    adhoc_start = _ts_utc(2027, 1, 5, 2, 0)
    adhoc_end = _ts_utc(2027, 1, 5, 4, 0)
    pol_map = {p.policy_id: p for p in build_v3_policy_records(now_utc=frozen_ts)}
    camp_fut = build_v3_fut_campaign(
        data_manifest_sha256="c" * 64,
        champion_policy_sha256=pol_map[POLICY_ID_CHAMPION_V3_FUT].policy_spec_sha256,
        activated_at_utc=activated_ts,
        now_utc=frozen_ts,
        extra_excluded_windows=[("AD_HOC_PEEK", adhoc_start, adhoc_end)],
    )
    persist_wp5a_records(
        cfg,
        filename="campaigns_v3.json",
        evaluation_campaigns=[camp_fut.to_catalog_dict()],
    )
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        from research.archive.catalog import project_rollover_to_catalog

        ensure_archive_schema(conn)
        project_rollover_to_catalog(conn, roll_dec.__dict__)
    finally:
        conn.close()

    # Check P1-002 directly: Z26 chosen over lexicographically smaller H27 (both with and without rollover ledger)
    _, _, ds_loaded = _load_active_generation_datasets(cfg)
    assert _initial_contract_for_root("MES", ds_loaded) == "CON.F.US.MES.Z26"
    assert (
        _initial_contract_for_root(
            "MES", ds_loaded, roll_decisions=[roll_dec], as_of_utc=horizon
        )
        == "CON.F.US.MES.Z26"
    )

    # Check P1-003 directly: persisted evaluation_campaigns metadata loaded automatically
    meta = _load_campaign_scope_metadata(cfg, CAMPAIGN_ID_BT7H_V3_FUT_2027Q1)
    assert meta["frozen_at_utc"] == frozen_ts
    assert meta["activated_at_utc"] == activated_ts
    assert any(
        isinstance(w, list) and len(w) == 3 and w[0] == "AD_HOC_PEEK"
        for w in meta["excluded_windows"]
    )

    # End-to-end run_shadow_capture with MES-only spec: must NOT report DEGRADED_BROKEN_ROLL_CHAIN
    mes_spec = CampaignCaptureSpec(
        campaign_id=CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
        asset_class="FUT",
        root_symbols=("MES",),
        champion_policy_id=POLICY_ID_CHAMPION_V3_FUT,
        challenger_policy_id=POLICY_ID_CHAL_V3_FUT_GATE_STRICT,
    )
    report = run_shadow_capture(cfg, campaign_specs=(mes_spec,), capture_horizon_utc=horizon)
    assert report.campaigns[CAMPAIGN_ID_BT7H_V3_FUT_2027Q1].degraded_roots == {}

    # Check SEC-LOW-003: tampered CURRENT.json manifest_sha256 fails closed
    cfg.current_pointer_path.write_text(
        json.dumps(
            {
                "generation_id": gen_id,
                "manifest_sha256": "f" * 64,
                "selection_mode": "AUTO_LATEST",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ShadowCaptureError, match="CURRENT.json"):
        _load_active_generation_datasets(cfg)

    # Check SEC-LOW-002: truncated shadow commit chain missing revision_seq=1 is rejected
    trunc_cid = "camp_trunc_test"
    tdir = shadow_commits_dir(cfg, trunc_cid)
    tdir.mkdir(parents=True, exist_ok=True)
    rev2_env = build_shadow_commit_envelope(
        campaign_id=trunc_cid,
        revision_seq=2,
        prev_commit_id="a" * 64,
        generation_id=gen_id,
        action_outcomes=[_make_sample_outcome(campaign_id=trunc_cid)],
    )
    (tdir / f"commit_000002_{gen_id}_{rev2_env['commit_id'][:12]}.json").write_text(
        json.dumps(rev2_env), encoding="utf-8"
    )
    with pytest.raises(PublishError, match="Truncated shadow commit chain"):
        _read_sim_records(cfg)
    with pytest.raises(ShadowCommitIntegrityError, match="Truncated shadow commit chain"):
        reconcile_shadow_commits(cfg, campaign_ids=(trunc_cid,))
