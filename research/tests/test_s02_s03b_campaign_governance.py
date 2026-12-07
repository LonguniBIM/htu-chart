"""WP5A-Harness IG-07 tests: 23-table migration, S02 grouped purge & fold-local invariance, S03b 8-case truth table & missingness anti-deletion."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from research.archive.catalog import (
    ALLOWED_SCHEMA_TABLE_SETS,
    ARCHIVE_TABLES,
    WP1_ARCHIVE_TABLES,
    WP2B_TABLES,
    WP3A_TABLES,
    WP3B_TABLES,
    WP5A_HARNESS_TABLES,
    list_catalog_tables,
    open_catalog,
)
from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, load_archive_config
from research.archive.publisher import verify_warehouse
from research.archive.recover import rebuild_catalog_only
from research.eval.campaign import (
    INSPECTED_OCT_DEC_2026_LABEL,
    ApprovalHashMismatchError,
    CampaignEligibilityPolicy,
    CampaignGovernanceError,
    InvalidStateTransitionError,
    OpportunityOutcomeRow,
    OptionAMetrics,
    PolicySpecificDeletionError,
    StrategyRegistryRecord,
    compute_approval_bundle_sha256,
    compute_option_a_metrics,
    evaluate_common_universe_missingness,
    evaluate_option_a_truth_case,
    filter_clean_oos_records,
    freeze_evaluation_campaign,
    persist_wp5a_records,
)
from research.eval.splits import (
    FoldLocalStandardizer,
    GroupedObservation,
    build_grouped_purged_splits,
    compute_pbo_or_not_estimable,
    compute_psi_or_not_estimable,
    compute_weekly_descriptive_alerts,
    count_groups,
    verify_no_label_support_leakage,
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


def _valid_policy(*, wr_representation: str = "FRACTION_0_TO_1") -> CampaignEligibilityPolicy:
    scale = 100.0 if wr_representation == "PERCENT_0_TO_100" else 1.0
    return CampaignEligibilityPolicy(
        wr_representation=wr_representation,
        retention_denominator_selector="BASELINE_DEPLOYED_FILLS",
        paired_block_unit_selector="GLOBEX_TRADING_DAY",
        mandatory_completeness_check=True,
        zero_fill_policy="INSUFFICIENT_EVIDENCE",
        min_wr_delta=0.04 * scale,
        min_e_margin=0.05,
        min_direct_e_delta=0.15,
        max_wr_giveback=0.02 * scale,
        max_opp_val_drop_usd=5.0,
        min_retention_pct=60.0,
        max_unresolved_pct=5.0,
    )


def test_wp5a_schema_migration_23_tables_backward_compat_and_rebuild(tmp_path: Path) -> None:
    """WP5A-Harness migrates 4 tables (23 total), preserves 9/11/13/19/23 verify compat, and rebuilds cleanly."""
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

    assert len(ARCHIVE_TABLES) == 23
    assert [len(s) for s in ALLOWED_SCHEMA_TABLE_SETS] == [9, 11, 13, 19, 23]

    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        tables = list_catalog_tables(conn)
        assert tables == sorted(ARCHIVE_TABLES)
        assert set(WP5A_HARNESS_TABLES).issubset(set(tables))
    finally:
        conn.close()

    # Persist one record per WP5A table and verify rebuild_catalog_only restores all 4
    policy = _valid_policy()
    camp = freeze_evaluation_campaign(
        campaign_id="camp_wp5a_001",
        campaign_name="WP5A Shadow Campaign 001",
        profile_id="topstep_50k_combine_dll1000_v1",
        data_manifest_sha256="a" * 64,
        schema_version="bt7h.schema.v23",
        champion_policy_id="CHAMPION_PURE_135M",
        champion_policy_sha256="b" * 64,
        challenger_policy_ids=("CHAMPION_ADAPT_TF", "CHALLENGER_C3_BAR45_IDX"),
        eligibility_policy=policy,
        now_utc=1800000000,
    )
    reg = StrategyRegistryRecord(
        registry_entry_id="reg_001",
        campaign_id=camp.campaign_id,
        policy_id="CHAMPION_ADAPT_TF",
        policy_spec_sha256="c" * 64,
        schema_version=camp.schema_version,
        profile_id=camp.profile_id,
        profile_sha256="d" * 64,
        data_manifest_sha256=camp.data_manifest_sha256,
        campaign_policy_sha256=policy.policy_sha256,
        updated_at_utc=1800000000,
    )
    trial_row = {
        "trial_id": "trial_001",
        "campaign_id": camp.campaign_id,
        "trial_seq": 1,
        "policy_id": "CHAMPION_ADAPT_TF",
        "policy_spec_sha256": "c" * 64,
        "look_type": "CONFIRMATORY_LOOK_1",
        "status": "RECORDED",
        "n_groups": 35,
        "metrics_json": "{}",
        "recorded_at_utc": 1800000010,
    }
    eval_run_row = {
        "eval_run_id": "erun_001",
        "campaign_id": camp.campaign_id,
        "run_kind": "WEEKLY_DESCRIPTIVE",
        "champion_policy_id": "CHAMPION_PURE_135M",
        "challenger_policy_id": "CHAMPION_ADAPT_TF",
        "outcome_status": "OK",
        "n_groups": 12,
        "pbo_value": None,
        "pbo_status": "NOT_ESTIMABLE",
        "psi_value": None,
        "psi_status": "NOT_ESTIMABLE",
        "summary_json": "{}",
        "created_at_utc": 1800000020,
    }
    persist_wp5a_records(
        cfg,
        filename="wp5a_snapshot.json",
        evaluation_campaigns=[camp.to_catalog_dict()],
        trial_ledger_entries=[trial_row],
        strategy_registry_entries=[reg.to_catalog_dict()],
        evaluation_runs=[eval_run_row],
    )

    # Delete DuckDB and rebuild purely from files
    cfg.duckdb_path.unlink()
    rep = rebuild_catalog_only(cfg, reason="WP5A rebuild test")
    assert rep.catalog_rebuilt is True

    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        assert conn.execute("SELECT COUNT(*) FROM evaluation_campaigns").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM trial_ledger").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM strategy_registry").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM evaluation_runs").fetchone()[0] == 1
    finally:
        conn.close()

    # Verify backward compatibility with a 19-table WP3B warehouse
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        for tbl in WP5A_HARNESS_TABLES:
            conn.execute(f"DROP TABLE {tbl}")
        assert list_catalog_tables(conn) == sorted(
            WP1_ARCHIVE_TABLES + WP2B_TABLES + WP3A_TABLES + WP3B_TABLES
        )
    finally:
        conn.close()
    vrep = verify_warehouse(cfg)
    assert vrep.ok is True


def test_ig07_missing_selectors_fail_closed_and_oct_dec_2026_permanently_excluded() -> None:
    """Missing IG-07 selectors or unit mismatches fail closed; INSPECTED_OCT_DEC_2026 is always excluded."""
    # Default empty policy fails closed
    empty_pol = CampaignEligibilityPolicy()
    comp = empty_pol.validate_completeness()
    assert comp.is_complete is False
    assert comp.status == "INSUFFICIENT_EVIDENCE"
    assert len(comp.reasons) >= 10

    # Missing a single selector fails closed
    missing_sel = replace(_valid_policy(), retention_denominator_selector=None)
    assert missing_sel.validate_completeness().status == "INSUFFICIENT_EVIDENCE"
    with pytest.raises(CampaignGovernanceError, match="INSUFFICIENT_EVIDENCE"):
        freeze_evaluation_campaign(
            campaign_id="camp_fail",
            campaign_name="Should Fail",
            profile_id="topstep_50k_combine_dll1000_v1",
            data_manifest_sha256="a" * 64,
            schema_version="bt7h.schema.v23",
            champion_policy_id="CHAMPION_PURE_135M",
            champion_policy_sha256="b" * 64,
            challenger_policy_ids=("CHAMPION_ADAPT_TF",),
            eligibility_policy=missing_sel,
        )

    # Unit mismatch: min_wr_delta=5.0 under FRACTION_0_TO_1 fails closed
    bad_unit = replace(_valid_policy(wr_representation="FRACTION_0_TO_1"), min_wr_delta=5.0)
    res_unit = bad_unit.validate_completeness()
    assert res_unit.is_complete is False
    assert any("FRACTION_0_TO_1" in r for r in res_unit.reasons)

    # Permanent exclusion of INSPECTED_OCT_DEC_2026
    in_oct = int(datetime(2026, 11, 15, 14, 0, tzinfo=UTC).timestamp())
    in_jan_2027 = int(datetime(2027, 1, 12, 14, 0, tzinfo=UTC).timestamp())
    rows = [
        OpportunityOutcomeRow("o1", "e1", "g1", "CHAMPION_PURE_135M", in_oct, "2026-11-15", "2026-W46", "FILLED", 200.0, 0.8),
        OpportunityOutcomeRow("o2", "e2", "g2", "CHAMPION_PURE_135M", in_jan_2027, "2027-01-12", "2027-W02", "FILLED", 250.0, 1.0),
        OpportunityOutcomeRow(
            "o3",
            "e3",
            "g3",
            "CHAMPION_PURE_135M",
            in_jan_2027 + 3600,
            "2027-01-12",
            "2027-W02",
            "FILLED",
            100.0,
            0.4,
            window_tag=INSPECTED_OCT_DEC_2026_LABEL,
        ),
    ]
    filt = filter_clean_oos_records(rows)
    assert [r.opportunity_id for r in filt.clean_rows] == ["o2"]
    assert {r.opportunity_id for r in filt.excluded_rows} == {"o1", "o3"}


def test_s03b_eight_case_truth_table_and_sha256_state_machine() -> None:
    """S03b: 8-case Option A truth table + single state machine + SHA-256 approval binding."""
    pol = _valid_policy(wr_representation="FRACTION_0_TO_1")
    champ = OptionAMetrics(
        policy_id="CHAMPION_PURE_135M",
        n_common_offered=100,
        deployed_fills=50,
        net_wins=25,
        wr_representation="FRACTION_0_TO_1",
        deployed_wr=0.50,
        deployed_net_e_r=0.20,
        deployed_net_e_dollars=50.0,
        offered_opp_net_dollars=25.0,
        opportunity_budget_return=0.10,
        retention_denominator_selector="BASELINE_DEPLOYED_FILLS",
        opportunity_retention_pct=100.0,
        zero_fill_triggered=False,
    )

    def _chal(**overrides: object) -> OptionAMetrics:
        base = OptionAMetrics(
            policy_id="CHAMPION_ADAPT_TF",
            n_common_offered=100,
            deployed_fills=40,
            net_wins=24,
            wr_representation="FRACTION_0_TO_1",
            deployed_wr=0.60,  # +0.10 >= 0.04
            deployed_net_e_r=0.30,  # +0.10 >= 0.05
            deployed_net_e_dollars=75.0,
            offered_opp_net_dollars=30.0,  # +5.0 >= -5.0
            opportunity_budget_return=0.12,
            retention_denominator_selector="BASELINE_DEPLOYED_FILLS",
            opportunity_retention_pct=80.0,  # >= 60.0%
            zero_fill_triggered=False,
        )
        return replace(base, **overrides)  # type: ignore[arg-type]

    # Case 1: WR-led primary path + both guardrails + all safety -> STATISTICALLY_ELIGIBLE
    s1, r1 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ, challenger_metrics=_chal(),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s1 == "STATISTICALLY_ELIGIBLE" and r1 == ()

    # Case 2: EV-led primary path (small WR giveback <= 0.02, E_R delta >= 0.15) -> STATISTICALLY_ELIGIBLE
    s2, r2 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ,
        challenger_metrics=_chal(deployed_wr=0.49, deployed_net_e_r=0.38),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s2 == "STATISTICALLY_ELIGIBLE" and r2 == ()

    # Case 3: Guardrail 1 failure (offered_opp_net_dollars drops > $5) -> REJECTED
    s3, r3 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ,
        challenger_metrics=_chal(offered_opp_net_dollars=18.0),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s3 == "REJECTED" and any("Guardrail 1" in x for x in r3)

    # Case 4: Guardrail 2 failure (retention < 60%) -> REJECTED
    s4, r4 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ,
        challenger_metrics=_chal(opportunity_retention_pct=50.0),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s4 == "REJECTED" and any("Guardrail 2" in x for x in r4)

    # Case 5: 2.0x cost-stress failure -> REJECTED
    s5, r5 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ, challenger_metrics=_chal(),
        cost_stress_2x_survived=False, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s5 == "REJECTED" and any("2.0x" in x for x in r5)

    # Case 6: 100% pessimistic ambiguity failure -> REJECTED
    s6, r6 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ, challenger_metrics=_chal(),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=False,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s6 == "REJECTED" and any("ambiguity" in x for x in r6)

    # Case 7: Topstep DLL or MLL breach -> REJECTED
    s7, r7 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ, challenger_metrics=_chal(),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=1, mll_blown=False, readiness_floor_met=True, missingness_audit_ok=True,
    )
    assert s7 == "REJECTED" and any("DLL" in x for x in r7)

    # Case 8: Readiness floor not met -> INSUFFICIENT_EVIDENCE
    s8, r8 = evaluate_option_a_truth_case(
        policy=pol, champion_metrics=champ, challenger_metrics=_chal(),
        cost_stress_2x_survived=True, ambiguity_100pct_survived=True,
        dll_breach_count=0, mll_blown=False, readiness_floor_met=False, missingness_audit_ok=True,
    )
    assert s8 == "INSUFFICIENT_EVIDENCE" and any("Readiness" in x for x in r8)

    # Single state machine + SHA-256 binding
    reg = StrategyRegistryRecord(
        registry_entry_id="reg_s03b",
        campaign_id="camp_01",
        policy_id="CHAMPION_ADAPT_TF",
        policy_spec_sha256="1" * 64,
        schema_version="bt7h.schema.v23",
        profile_id="topstep_50k_combine_dll1000_v1",
        profile_sha256="2" * 64,
        data_manifest_sha256="3" * 64,
        campaign_policy_sha256=pol.policy_sha256,
    )
    # Direct jump EVALUATING -> ACTIVE is forbidden
    with pytest.raises(InvalidStateTransitionError):
        reg.transition("ACTIVE", reason="Illegal shortcut")

    reg = reg.transition("STATISTICALLY_ELIGIBLE", reason="Passed S01", now_utc=1800000001)
    reg = reg.transition("PROPOSED", reason="Proposed for owner review", now_utc=1800000002)

    # Approving without human name fails
    with pytest.raises(CampaignGovernanceError):
        reg.transition("APPROVED", reason="Missing owner", approved_by="", now_utc=1800000003)

    expected_sha = compute_approval_bundle_sha256(
        policy_spec_sha256="1" * 64,
        schema_version="bt7h.schema.v23",
        campaign_policy_sha256=pol.policy_sha256,
        profile_sha256="2" * 64,
        data_manifest_sha256="3" * 64,
    )
    reg = reg.transition(
        "APPROVED",
        reason="Owner approved",
        approved_by="Long Dang",
        expected_bundle_sha256=expected_sha,
        now_utc=1800000004,
    )
    assert reg.approval_bundle_sha256 == expected_sha

    # Tampered live data manifest hash must block ACTIVE transition
    tampered = replace(reg, data_manifest_sha256="9" * 64)
    with pytest.raises(ApprovalHashMismatchError):
        tampered.transition("ACTIVE", reason="Activate tampered bundle", now_utc=1800000005)

    # Matching hash activates cleanly
    reg_active = reg.transition("ACTIVE", reason="Activated with verified SHA-256", now_utc=1800000006)
    assert reg_active.state == "ACTIVE"
    assert len(reg_active.transition_history) == 4


def test_s03b_common_universe_missingness_anti_deletion_and_disentangled_units() -> None:
    """Missingness anti-deletion forbids dropping adverse rows or zeroing DATA_UNRESOLVED."""
    pol = _valid_policy()
    t0 = int(datetime(2027, 2, 1, 15, 0, tzinfo=UTC).timestamp())
    universe = [f"opp_{i}" for i in range(10)]
    champ_rows = [
        OpportunityOutcomeRow(f"opp_{i}", f"ev_{i}", f"grp_{i}", "CHAMP", t0 + i * 600, "2027-02-01", "2027-W05", "FILLED", 100.0, 0.4)
        for i in range(10)
    ]
    chal_rows = [
        OpportunityOutcomeRow(f"opp_{i}", f"ev_{i}", f"grp_{i}", "CHAL", t0 + i * 600, "2027-02-01", "2027-W05", "FILLED", 120.0, 0.48)
        for i in range(10)
    ]

    # 1. Policy-specific deletion raises PolicySpecificDeletionError
    with pytest.raises(PolicySpecificDeletionError):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=universe,
            champion_rows=champ_rows,
            challenger_rows=chal_rows[:-1],
            policy=pol,
        )

    # 2. Zeroing DATA_UNRESOLVED raises CampaignGovernanceError
    bad_zero = list(chal_rows)
    bad_zero[0] = replace(bad_zero[0], status="DATA_UNRESOLVED", net_pnl_dollars=0.0, net_r_deployed=None)
    with pytest.raises(CampaignGovernanceError, match="never zeroed"):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=universe,
            champion_rows=champ_rows,
            challenger_rows=bad_zero,
            policy=pol,
        )

    # 3. Missingness above max_unresolved_pct (1/10 = 10% > 5%) -> INSUFFICIENT_EVIDENCE
    unres_chal = list(chal_rows)
    unres_chal[0] = replace(unres_chal[0], status="DATA_UNRESOLVED", net_pnl_dollars=None, net_r_deployed=None)
    audit = evaluate_common_universe_missingness(
        common_universe_opportunity_ids=universe,
        champion_rows=champ_rows,
        challenger_rows=unres_chal,
        policy=pol,
    )
    assert audit.status == "INSUFFICIENT_EVIDENCE"
    assert audit.combined_unresolved_pct == pytest.approx(10.0)

    # 4. Disentangled retention denominator selector (BASELINE_DEPLOYED_FILLS vs COMMON_OFFERED_OPPORTUNITIES)
    m_base = compute_option_a_metrics(
        policy_id="CHAL",
        rows=chal_rows[:6] + [replace(r, status="NO_FILL", net_pnl_dollars=None, net_r_deployed=None) for r in chal_rows[6:]],
        n_common_offered=100,
        baseline_deployed_fills=10,
        eligibility_policy=pol,
    )
    assert m_base.opportunity_retention_pct == pytest.approx(60.0)
    assert m_base.offered_opp_net_dollars == pytest.approx(720.0 / 100.0)
    assert m_base.opportunity_budget_return == pytest.approx((720.0 / 100.0) / 250.0)

    pol_common = replace(pol, retention_denominator_selector="COMMON_OFFERED_OPPORTUNITIES")
    m_common = compute_option_a_metrics(
        policy_id="CHAL",
        rows=chal_rows[:6] + [replace(r, status="NO_FILL", net_pnl_dollars=None, net_r_deployed=None) for r in chal_rows[6:]],
        n_common_offered=100,
        baseline_deployed_fills=10,
        eligibility_policy=pol_common,
    )
    assert m_common.opportunity_retention_pct == pytest.approx(6.0)


def test_s03b_duplicate_opportunity_id_fails_closed() -> None:
    """P1-004: Duplicate opportunity_id rows in champion_rows or challenger_rows must raise CampaignGovernanceError."""
    pol = _valid_policy()
    t0 = int(datetime(2027, 2, 1, 15, 0, tzinfo=UTC).timestamp())
    universe = ["opp_0", "opp_1"]
    champ_rows = [
        OpportunityOutcomeRow("opp_0", "ev_0", "grp_0", "CHAMP", t0, "2027-02-01", "2027-W05", "FILLED", 100.0, 0.4),
        OpportunityOutcomeRow("opp_1", "ev_1", "grp_1", "CHAMP", t0 + 600, "2027-02-01", "2027-W05", "FILLED", 100.0, 0.4),
    ]
    chal_rows = [
        OpportunityOutcomeRow("opp_0", "ev_0", "grp_0", "CHAL", t0, "2027-02-01", "2027-W05", "FILLED", 120.0, 0.48),
        OpportunityOutcomeRow("opp_1", "ev_1", "grp_1", "CHAL", t0 + 600, "2027-02-01", "2027-W05", "FILLED", 120.0, 0.48),
    ]

    # Duplicate challenger row where earlier DATA_UNRESOLVED would be masked by later FILLED row
    dup_chal = [
        OpportunityOutcomeRow("opp_0", "ev_0", "grp_0", "CHAL", t0, "2027-02-01", "2027-W05", "DATA_UNRESOLVED", None, None),
        *chal_rows,
    ]
    with pytest.raises(CampaignGovernanceError, match="[Dd]uplicate"):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=universe,
            champion_rows=champ_rows,
            challenger_rows=dup_chal,
            policy=pol,
        )

    # Duplicate champion row must also fail closed
    dup_champ = [
        champ_rows[0],
        *champ_rows,
    ]
    with pytest.raises(CampaignGovernanceError, match="[Dd]uplicate"):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=universe,
            champion_rows=dup_champ,
            challenger_rows=chal_rows,
            policy=pol,
        )

    # Duplicate opportunity_id must still fail closed on empty universe or incomplete policy
    with pytest.raises(CampaignGovernanceError, match="[Dd]uplicate"):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=(),
            champion_rows=champ_rows,
            challenger_rows=dup_chal,
            policy=pol,
        )
    with pytest.raises(CampaignGovernanceError, match="[Dd]uplicate"):
        evaluate_common_universe_missingness(
            common_universe_opportunity_ids=universe,
            champion_rows=dup_champ,
            challenger_rows=chal_rows,
            policy=CampaignEligibilityPolicy(),
        )


def test_s02_grouped_purge_fold_local_invariance_and_descriptive_alerts() -> None:
    """S02: Grouped label-support purge, fold-local standardizer invariance, rolling 20/25 & nullable PBO/PSI."""
    base_t = 1800000000
    obs: list[GroupedObservation] = []
    # 12 groups, each with 2 simultaneous instrument observations; label horizon spans 7200s
    # adjacent groups spaced by 3600s so boundary groups overlap label support and MUST be purged!
    for g in range(12):
        t_dec = base_t + g * 3600
        t_end = t_dec + 7200
        for sym_idx in range(2):
            obs.append(
                GroupedObservation(
                    event_id=f"ev_{g}_{sym_idx}",
                    opportunity_id=f"opp_{g}",
                    group_id=f"grp_{g:02d}",
                    decision_time_utc=t_dec,
                    label_end_utc=t_end,
                    features={"f1": float(g * 2 + sym_idx), "f2": float(100 - g)},
                    label=float(g % 2),
                )
            )

    assert count_groups(obs) == 12
    folds = build_grouped_purged_splits(obs, n_splits=4, embargo_sec=600)
    assert len(folds) == 4
    total_purged = 0
    for fold in folds:
        assert verify_no_label_support_leakage(obs, fold, embargo_sec=600) is True
        assert not (set(fold.train_group_ids) & set(fold.test_group_ids))
        total_purged += len(fold.purged_group_ids)
    assert total_purged > 0

    # Fold-local standardizer invariance to extreme mutations in test fold
    f0 = folds[0]
    train_obs = [obs[i] for i in f0.train_indices]
    scaler_orig = FoldLocalStandardizer.fit(train_obs, ("f1", "f2"))

    mutated_obs = list(obs)
    for idx in f0.test_indices:
        mutated_obs[idx] = replace(mutated_obs[idx], features={"f1": 1e9, "f2": -1e9})
    scaler_after = FoldLocalStandardizer.fit([mutated_obs[i] for i in f0.train_indices], ("f1", "f2"))
    assert scaler_orig.means == scaler_after.means
    assert scaler_orig.stds == scaler_after.stds

    # Weekly descriptive rolling 20/25 warnings (never auto-mutate)
    w20_small, w25_small = compute_weekly_descriptive_alerts([100.0] * 10)
    assert w20_small.status == "INSUFFICIENT_TRADES"
    assert w25_small.status == "INSUFFICIENT_TRADES"
    assert w20_small.auto_mutate_strategy is False

    pnls_warn = [-200.0] * 18 + [100.0] * 7  # 25 trades, 28% WR, negative net PnL
    w20, w25 = compute_weekly_descriptive_alerts(pnls_warn)
    assert w20.status == "DESCRIPTIVE_WARNING"
    assert w25.status == "DESCRIPTIVE_WARNING"
    assert w25.auto_mutate_strategy is False

    # Sparse PBO & PSI return NULL / NOT_ESTIMABLE
    pbo_sparse = compute_pbo_or_not_estimable({"S1": [1.0] * 10, "S2": [0.5] * 10}, min_blocks=30)
    assert pbo_sparse.value is None and pbo_sparse.status == "NOT_ESTIMABLE"

    psi_sparse = compute_psi_or_not_estimable([1.0] * 10, [1.2] * 10, min_samples_per_side=30)
    assert psi_sparse.value is None and psi_sparse.status == "NOT_ESTIMABLE"

    # Sufficient PBO & PSI return ESTIMATED numeric values
    pbo_ok = compute_pbo_or_not_estimable(
        {"S1": [1.0 + (i % 3) for i in range(36)], "S2": [0.2 - (i % 2) for i in range(36)]},
        min_blocks=30,
    )
    assert pbo_ok.status == "ESTIMATED" and pbo_ok.value is not None and 0.0 <= pbo_ok.value <= 1.0

    psi_ok = compute_psi_or_not_estimable(
        [float(i) for i in range(40)],
        [float(i) for i in range(40)],
        min_samples_per_side=30,
    )
    assert psi_ok.status == "ESTIMATED" and psi_ok.value is not None and psi_ok.value < 0.01
