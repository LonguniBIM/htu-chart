"""WP3A V07 / IG-04: Causal feature store (100% support, allowlist, MGC join, zone bounds) & bounded policies."""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from research.archive.catalog import (
    ARCHIVE_TABLES,
    WP1_ARCHIVE_TABLES,
    WP2B_TABLES,
    list_catalog_tables,
    list_causal_signal_features,
    list_policy_definitions,
    open_catalog,
)
from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path, load_archive_config
from research.archive.publisher import verify_warehouse
from research.archive.recover import rebuild_catalog_only
from research.features.causal_store import (
    ELIGIBILITY_ELIGIBLE,
    ELIGIBILITY_STALE_MGC,
    ELIGIBILITY_SUPPORT_GAP,
    FEATURE_ALLOWLIST_V1,
    FORBIDDEN_FORWARD_EXCURSION_FIELDS,
    build_causal_bt7h_zones,
    build_causal_signal_feature_row,
    filter_feature_allowlist_v1,
    is_zone_eligible_for_ltf_bar,
    persist_causal_signal_features,
)
from research.features.policies import (
    MGC_ROLE_DESCRIPTIVE,
    POLICY_ID_CHALLENGER_C3_BAR45_4ROOT,
    POLICY_ID_CHALLENGER_C3_BAR45_IDX,
    POLICY_ID_CHAMPION_ADAPT_TF,
    POLICY_ID_CHAMPION_PURE_135M,
    STATUS_COMPLETE,
    STATUS_INCOMPLETE_POLICY_SPEC,
    PolicyExecutionBarredError,
    assert_policy_executable,
    build_default_policy_records,
    build_default_policy_specs,
    build_policy_definition_record,
    compute_policy_spec_sha256,
    seed_policy_definitions,
)
from research.roll.rollover import TimestampedBar, make_timestamped_bar

ensure_backend_engine_on_path()

from app.engine.bt7h import BT7HZone  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import bucket_bounds, bucket_open_utc  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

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


def _bar(t: int, o: float, h: float, l_px: float, c: float, v: float = 100.0) -> OHLCVBar:
    return OHLCVBar(time=t, open=o, high=h, low=l_px, close=c, volume=v, is_closed=True)


def _aligned_anchor_135m(root_symbol: str = "MES") -> tuple[int, int]:
    """Return a canonical open-session 135m (open_utc, close_utc) on Tue 2026-12-08."""
    raw = int(datetime(2026, 12, 8, 14, 0, tzinfo=UTC).timestamp())
    b_open = bucket_open_utc(raw, "135m")
    _, b_close = bucket_bounds(b_open, "135m", root_symbol=root_symbol)
    return b_open, b_close


def _build_135m_fixture_bars(
    *,
    anchor_open_utc: int,
    count: int = 25,
    base_price: float = 6000.0,
    root_symbol: str = "MES",
) -> list[TimestampedBar]:
    """Build contiguous closed 135m bars ending with a bullish Case-1 sweep above zone_mid."""
    # Start count-1 bars before anchor_open_utc on Monday-Tuesday open Globex hours
    step = 135 * 60
    bars: list[TimestampedBar] = []
    for i in range(count):
        ts = anchor_open_utc - (count - 1 - i) * step
        o = base_price + i * 0.5
        h = o + 2.0
        l_px = o - 1.0
        c = o + 1.25
        # Last bar (trigger) sweeps below zone_mid and closes strongly above open
        if i == count - 1:
            o = base_price + 14.0
            l_px = base_price + 9.0
            h = base_price + 18.0
            c = base_price + 17.0
        bars.append(
            make_timestamped_bar(
                _bar(ts, o, h, l_px, c, v=150.0 + i),
                timeframe="135m",
            )
        )
    return bars


def _build_1m_support_bars(
    *,
    window_start_utc: int,
    window_end_utc: int,
    base_price: float = 6014.0,
    root_symbol: str = "MES",
    drop_indices: set[int] | None = None,
    late_indices: dict[int, int] | None = None,
) -> list[TimestampedBar]:
    """Build 1m support bars across [window_start_utc, window_end_utc)."""
    drop = drop_indices or set()
    late = late_indices or {}
    out: list[TimestampedBar] = []
    ts = window_start_utc
    idx = 0
    while ts < window_end_utc:
        if idx not in drop:
            bar = _bar(ts, base_price, base_price + 1.0, base_price - 0.5, base_price + 0.5, v=10.0)
            avail = ts + 60 + late.get(idx, 0)
            out.append(
                TimestampedBar(
                    bar=bar,
                    bar_close_utc=ts + 60,
                    source_available_at_utc=avail,
                )
            )
        ts += 60
        idx += 1
    return out


def _make_zone(
    *,
    activated_at_close_utc: int,
    invalidated_at_close_utc: int | None = None,
    bot: float = 6008.0,
    mid: float = 6010.0,
    top: float = 6012.0,
    contract_id: str = "CON.F.US.MES.Z26",
) -> BT7HZone:
    return BT7HZone(
        zone_id="z_mes_low_1",
        kind="LOW",
        provider="topstepx",
        live_mode=False,
        contract_id=contract_id,
        calculation_version="bt7h_v2",
        bar1_time_utc=activated_at_close_utc - 2 * 405 * 60,
        bar2_time_utc=activated_at_close_utc - 405 * 60,
        activated_at_close_utc=activated_at_close_utc,
        invalidated_at_close_utc=invalidated_at_close_utc,
        closed_by_bar_time_utc=(invalidated_at_close_utc - 405 * 60)
        if invalidated_at_close_utc is not None
        else None,
        bot=bot,
        mid=mid,
        top=top,
        status="OPEN" if invalidated_at_close_utc is None else "CLOSED",
    )


def test_v07_schema_migration_backward_compat_and_rebuild_catalog_only(tmp_path: Path) -> None:
    """WP3A adds exactly 2 tables, forbids WP3B+ tables, keeps legacy verify OK, and survives rebuild."""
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
        assert "policy_definitions" in tables
        assert "causal_signal_features" in tables
        assert not (set(tables) & FORBIDDEN_WP5A_PLUS_TABLES)
    finally:
        conn.close()

    # Seed policies + persist 1 causal feature row
    seed_rep = seed_policy_definitions(cfg, now_utc=1796600000)
    assert seed_rep.policies_seeded == 4

    # Tuesday 2026-12-08 14:15 UTC = 09:15 ET (inside LONDON / open Globex)
    anchor_open, anchor_close = _aligned_anchor_135m("MES")
    mes_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=6000.0, root_symbol="MES")
    mgc_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=2600.0, root_symbol="MGC")
    support_1m = _build_1m_support_bars(window_start_utc=anchor_open, window_end_utc=anchor_close, root_symbol="MES")
    zone = _make_zone(activated_at_close_utc=anchor_open - 405 * 60)

    row = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        now_utc=1796600000,
    )
    assert row is not None
    assert row.eligibility_status == ELIGIBILITY_ELIGIBLE

    persist_rep = persist_causal_signal_features(cfg, [row], batch_id="wp3a_test_01")
    assert persist_rep.rows_persisted == 1
    assert persist_rep.eligible_count == 1
    assert verify_warehouse(cfg).ok

    # Delete DuckDB and verify manifest/file-only rebuild_catalog_only restores WP3A tables cleanly
    cfg.duckdb_path.unlink()
    rebuild_catalog_only(cfg, reason="WP3A rebuild_catalog_only test")
    assert verify_warehouse(cfg).ok

    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        rebuilt_policies = list_policy_definitions(conn)
        rebuilt_features = list_causal_signal_features(conn)
        assert len(rebuilt_policies) == 4
        assert len(rebuilt_features) == 1
        assert rebuilt_features[0]["event_id"] == row.event_id
        assert rebuilt_features[0]["feature_row_sha256"] == row.feature_row_sha256
    finally:
        conn.close()

    # Backward compatibility: a legacy 11-table (WP2B) DuckDB catalog MUST still pass verify_warehouse
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        wp2_keep = set(WP1_ARCHIVE_TABLES + WP2B_TABLES)
        for tbl in list_catalog_tables(conn):
            if tbl not in wp2_keep:
                conn.execute(f"DROP TABLE {tbl}")
        assert list_catalog_tables(conn) == sorted(WP1_ARCHIVE_TABLES + WP2B_TABLES)
    finally:
        conn.close()
    assert verify_warehouse(cfg).ok


def test_v07_policy_definitions_sha256_and_barring_incomplete_4root(tmp_path: Path) -> None:
    """Verify JSON + SHA-256 hashing for 3 enabled policies and execution barring of 4ROOT."""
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
    assert (
        cli_main(
            [
                "--warehouse-dir",
                str(cfg.warehouse_dir),
                "--source-data-dir",
                str(cfg.source_data_dir),
                "seed-policies",
            ]
        )
        == 0
    )
    assert (
        cli_main(
            [
                "--warehouse-dir",
                str(cfg.warehouse_dir),
                "--source-data-dir",
                str(cfg.source_data_dir),
                "policy-status",
                "--executable-only",
            ]
        )
        == 0
    )

    records = {r.policy_id: r for r in build_default_policy_records(now_utc=1796600000)}
    assert set(records) == {
        POLICY_ID_CHAMPION_PURE_135M,
        POLICY_ID_CHAMPION_ADAPT_TF,
        POLICY_ID_CHALLENGER_C3_BAR45_IDX,
        POLICY_ID_CHALLENGER_C3_BAR45_4ROOT,
    }

    for pid in (
        POLICY_ID_CHAMPION_PURE_135M,
        POLICY_ID_CHAMPION_ADAPT_TF,
        POLICY_ID_CHALLENGER_C3_BAR45_IDX,
    ):
        rec = records[pid]
        assert rec.spec_completeness_status == STATUS_COMPLETE
        assert rec.policy_status == "ENABLED"
        assert rec.is_executable is True
        assert rec.mgc_role == MGC_ROLE_DESCRIPTIVE
        assert rec.incompleteness_reason is None
        assert len(rec.policy_spec_sha256) == 64
        parsed = json.loads(rec.spec_json)
        assert compute_policy_spec_sha256(parsed) == rec.policy_spec_sha256
        assert_policy_executable(rec)

    # CHALLENGER_C3_BAR45_4ROOT MUST be INCOMPLETE_POLICY_SPEC and barred from execution
    p4 = records[POLICY_ID_CHALLENGER_C3_BAR45_4ROOT]
    assert p4.spec_completeness_status == STATUS_INCOMPLETE_POLICY_SPEC
    assert p4.policy_status == "DISABLED"
    assert p4.is_executable is False
    assert p4.incompleteness_reason is not None
    assert "mgc_slot_concurrency" in p4.incompleteness_reason
    assert "mgc_daily_trade_cap" in p4.incompleteness_reason
    assert "mgc_vs_index_rank_order" in p4.incompleteness_reason
    with pytest.raises(PolicyExecutionBarredError, match="INCOMPLETE_POLICY_SPEC"):
        assert_policy_executable(p4)

    # SHA-256 sensitivity & missing-field fail-closed on arbitrary policy
    base_spec = copy.deepcopy(build_default_policy_specs()[0])
    sha_orig = compute_policy_spec_sha256(base_spec)
    reordered = dict(reversed(list(base_spec.items())))
    assert compute_policy_spec_sha256(reordered) == sha_orig

    mutated = copy.deepcopy(base_spec)
    mutated["portfolio_rules"]["risk_budget_dollars"] = 300.0
    assert compute_policy_spec_sha256(mutated) != sha_orig

    broken = copy.deepcopy(base_spec)
    broken["portfolio_rules"]["risk_budget_dollars"] = None
    broken_rec = build_policy_definition_record(broken, now_utc=1796600000)
    assert broken_rec.spec_completeness_status == STATUS_INCOMPLETE_POLICY_SPEC
    assert broken_rec.is_executable is False
    with pytest.raises(PolicyExecutionBarredError):
        assert_policy_executable(broken_rec)


def test_v07_100pct_support_window_gap_fails_closed() -> None:
    """134/135 (99.26%) or late-arriving support bar MUST fail closed as INELIGIBLE_SUPPORT_GAP."""
    anchor_open, anchor_close = _aligned_anchor_135m("MES")
    mes_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=6000.0, root_symbol="MES")
    mgc_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=2600.0, root_symbol="MGC")
    zone = _make_zone(activated_at_close_utc=anchor_open - 405 * 60)

    # Case 1: 135/135 (100%) -> ELIGIBLE, with processing_delay_sec=60 reflected in order_eligible_utc
    full_1m = _build_1m_support_bars(window_start_utc=anchor_open, window_end_utc=anchor_close, root_symbol="MES")
    row_ok = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=full_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        processing_delay_sec=60,
        now_utc=1796600000,
    )
    assert row_ok is not None
    assert row_ok.eligibility_status == ELIGIBILITY_ELIGIBLE
    assert row_ok.support_complete is True
    assert row_ok.required_support_buckets == 135
    assert row_ok.observed_valid_support_buckets == 135
    assert row_ok.order_eligible_utc == anchor_close + 60

    # Case 2: Missing 1 single 1m bucket (134/135 = 99.26%) -> INELIGIBLE_SUPPORT_GAP
    gap_1m = _build_1m_support_bars(
        window_start_utc=anchor_open,
        window_end_utc=anchor_close,
        root_symbol="MES",
        drop_indices={67},
    )
    row_gap = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=gap_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        now_utc=1796600000,
    )
    assert row_gap is not None
    assert row_gap.eligibility_status == ELIGIBILITY_SUPPORT_GAP
    assert row_gap.support_complete is False
    assert row_gap.required_support_buckets == 135
    assert row_gap.observed_valid_support_buckets == 134
    assert row_gap.order_eligible_utc is None

    # Case 3: Late-arriving 1m bar (bar_close_utc <= decision BUT source_available_at_utc > decision) -> INELIGIBLE_SUPPORT_GAP
    late_1m = _build_1m_support_bars(
        window_start_utc=anchor_open,
        window_end_utc=anchor_close,
        root_symbol="MES",
        late_indices={134: 15},
    )
    row_late = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=late_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        now_utc=1796600000,
    )
    assert row_late is not None
    assert row_late.eligibility_status == ELIGIBILITY_SUPPORT_GAP
    assert row_late.observed_valid_support_buckets == 134
    assert row_late.order_eligible_utc is None


def test_v07_feature_allowlist_and_future_bar_excursion_mutation_invariance() -> None:
    """Mutating future bars or forward-excursion fields MUST NOT alter causal_signal_features."""
    anchor_open, anchor_close = _aligned_anchor_135m("MES")
    mes_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=6000.0, root_symbol="MES")
    mgc_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=2600.0, root_symbol="MGC")
    support_1m = _build_1m_support_bars(window_start_utc=anchor_open, window_end_utc=anchor_close, root_symbol="MES")
    zone = _make_zone(activated_at_close_utc=anchor_open - 405 * 60)

    # Direct allowlist filter check against bt7h_dataset_service:963-1007 excursion payloads
    dirty_payload = {
        "bar_close": 6017.0,
        "mfe_1bar_ticks": 24.0,
        "mae_1bar_ticks": 6.0,
        "horizon_1bar_complete": True,
        "mfe_3bar_ticks": 50.0,
        "mae_3bar_ticks": 12.0,
        "horizon_3bar_complete": True,
        "mfe_6bar_ticks": 110.0,
        "mae_6bar_ticks": 15.0,
        "horizon_6bar_complete": False,
        "future_cheat_col": 999.0,
    }
    dirty_flags = {
        "warmup_15m_tm": True,
        "horizon_1bar_incomplete": True,
        "horizon_1bar_incomplete_reason": "open_session_gap",
        "horizon_6bar_incomplete": True,
        "horizon_6bar_incomplete_reason": "insufficient_bars",
    }
    clean_feats, clean_flags, stripped = filter_feature_allowlist_v1(
        dirty_payload,
        raw_quality_flags=dirty_flags,
    )
    assert set(clean_feats) <= FEATURE_ALLOWLIST_V1
    assert not (set(clean_feats) & FORBIDDEN_FORWARD_EXCURSION_FIELDS)
    assert "future_cheat_col" not in clean_feats
    assert "warmup_15m_tm" in clean_flags
    assert "horizon_1bar_incomplete" not in clean_flags
    assert "horizon_6bar_incomplete_reason" not in clean_flags
    assert "mfe_1bar_ticks" in stripped

    # Baseline causal feature row with excursion payload A
    row_base = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        extra_untrusted_payload=dirty_payload,
        extra_untrusted_quality_flags=dirty_flags,
        now_utc=1796600000,
    )
    assert row_base is not None
    parsed_base = json.loads(row_base.features_json)
    assert set(parsed_base) <= FEATURE_ALLOWLIST_V1
    assert not (set(parsed_base) & FORBIDDEN_FORWARD_EXCURSION_FIELDS)

    # Mutate future 135m, 1m, and MGC bars wildly AND mutate forward excursions drastically
    future_135 = make_timestamped_bar(
        _bar(anchor_close, 6017.0, 6999.0, 5000.0, 5001.0, v=999999.0),
        timeframe="135m",
    )
    future_mgc_135 = make_timestamped_bar(
        _bar(anchor_close, 2617.0, 2999.0, 2000.0, 2001.0, v=999999.0),
        timeframe="135m",
    )
    future_1m = make_timestamped_bar(
        _bar(anchor_close, 6017.0, 6999.0, 5000.0, 5001.0, v=999999.0),
        timeframe="1m",
    )
    mutated_excursions = {
        "mfe_1bar_ticks": 99999.0,
        "mae_1bar_ticks": 0.0,
        "horizon_1bar_complete": False,
        "mfe_6bar_ticks": 88888.0,
        "horizon_6bar_complete": True,
    }
    mutated_flags = {
        "warmup_15m_tm": True,
        "horizon_1bar_incomplete": False,
        "horizon_6bar_incomplete": False,
    }

    row_mutated = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=[*support_1m, future_1m],
        bars_135m=[*mes_135, future_135],
        mgc_135m_bars=[*mgc_135, future_mgc_135],
        extra_untrusted_payload=mutated_excursions,
        extra_untrusted_quality_flags=mutated_flags,
        now_utc=1796600000,
    )
    assert row_mutated is not None
    assert row_mutated.features_json == row_base.features_json
    assert row_mutated.feature_row_sha256 == row_base.feature_row_sha256

    # Also prove build_causal_bt7h_zones ignores future 405m bars
    t405_0 = int(datetime(2026, 12, 7, 1, 0, tzinfo=UTC).timestamp())
    step405 = 405 * 60
    bars_405 = [
        make_timestamped_bar(_bar(t405_0, 6010.0, 6012.0, 6000.0, 6002.0), timeframe="405m"),
        make_timestamped_bar(_bar(t405_0 + step405, 6002.0, 6015.0, 6001.0, 6014.0), timeframe="405m"),
    ]
    decision_405 = bars_405[1].bar_close_utc
    zones_before = build_causal_bt7h_zones(
        bars_405,
        decision_time_utc=decision_405,
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
    )
    # Add a future 405m crash bar that would invalidate the LOW zone AFTER decision_405
    future_405_crash = make_timestamped_bar(
        _bar(t405_0 + 2 * step405, 6014.0, 6014.0, 5800.0, 5850.0),
        timeframe="405m",
    )
    zones_after = build_causal_bt7h_zones(
        [*bars_405, future_405_crash],
        decision_time_utc=decision_405,
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        root_symbol="MES",
    )
    assert zones_after == zones_before


def test_v07_stale_or_missing_mgc_fails_closed() -> None:
    """Missing, stale, or late-arriving MGC bars MUST fail closed as INELIGIBLE_STALE_MGC."""
    anchor_open, anchor_close = _aligned_anchor_135m("MES")
    mes_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=6000.0, root_symbol="MES")
    mgc_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=2600.0, root_symbol="MGC")
    support_1m = _build_1m_support_bars(window_start_utc=anchor_open, window_end_utc=anchor_close, root_symbol="MES")
    zone = _make_zone(activated_at_close_utc=anchor_open - 405 * 60)

    # 1. Missing MGC entirely
    row_missing = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=[],
        now_utc=1796600000,
    )
    assert row_missing is not None
    assert row_missing.eligibility_status == ELIGIBILITY_STALE_MGC
    assert row_missing.mgc_join_status == ELIGIBILITY_STALE_MGC
    assert row_missing.mgc_tm_aligned is None
    assert row_missing.order_eligible_utc is None

    # 2. Stale MGC (latest MGC bar is 135m older than trigger_close_utc)
    row_stale = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135[:-1],
        now_utc=1796600000,
    )
    assert row_stale is not None
    assert row_stale.eligibility_status == ELIGIBILITY_STALE_MGC
    assert row_stale.mgc_join_status == ELIGIBILITY_STALE_MGC
    assert row_stale.order_eligible_utc is None

    # 3. Late-arriving MGC bar (bar_close_utc == anchor_close BUT source_available_at_utc > decision)
    late_last_mgc = TimestampedBar(
        bar=mgc_135[-1].bar,
        bar_close_utc=mgc_135[-1].bar_close_utc,
        source_available_at_utc=anchor_close + 45,
    )
    row_late_mgc = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=zone,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=[*mgc_135[:-1], late_last_mgc],
        now_utc=1796600000,
    )
    assert row_late_mgc is not None
    assert row_late_mgc.eligibility_status == ELIGIBILITY_STALE_MGC
    assert row_late_mgc.mgc_join_status == ELIGIBILITY_STALE_MGC
    assert row_late_mgc.order_eligible_utc is None

    # 4. MGC root itself does not require self-join
    mgc_support_1m = _build_1m_support_bars(
        window_start_utc=anchor_open,
        window_end_utc=anchor_close,
        base_price=2614.0,
        root_symbol="MGC",
    )
    mgc_zone = _make_zone(
        activated_at_close_utc=anchor_open - 405 * 60,
        bot=2608.0,
        mid=2610.0,
        top=2612.0,
        contract_id="CON.F.US.MGC.G27",
    )
    row_mgc = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MGC.G27",
        source_kind="native",
        root_symbol="MGC",
        zone=mgc_zone,
        prev_135m=mgc_135[-2],
        curr_135m=mgc_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=mgc_support_1m,
        bars_135m=mgc_135,
        mgc_135m_bars=[],
        now_utc=1796600000,
    )
    assert row_mgc is not None
    assert row_mgc.mgc_join_status == "NOT_REQUIRED"
    assert row_mgc.eligibility_status == ELIGIBILITY_ELIGIBLE


def test_v07_nullable_zone_invalidation_exact_bounds() -> None:
    """Verify exact bt7h.py:535-540 boundary semantics for nullable zone.invalidated_at_close_utc."""
    anchor_open, anchor_close = _aligned_anchor_135m("MES")
    mes_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=6000.0, root_symbol="MES")
    mgc_135 = _build_135m_fixture_bars(anchor_open_utc=anchor_open, count=25, base_price=2600.0, root_symbol="MGC")
    support_1m = _build_1m_support_bars(window_start_utc=anchor_open, window_end_utc=anchor_close, root_symbol="MES")

    # 1. invalidated_at_close_utc is None, activated == bar_open_utc -> ELIGIBLE
    z_open = _make_zone(activated_at_close_utc=anchor_open, invalidated_at_close_utc=None)
    assert is_zone_eligible_for_ltf_bar(z_open, bar_open_utc=anchor_open, bar_close_utc=anchor_close) is True

    # 2. activated_at_close_utc > bar_open_utc -> NOT eligible
    z_future_act = _make_zone(activated_at_close_utc=anchor_open + 1, invalidated_at_close_utc=None)
    assert is_zone_eligible_for_ltf_bar(z_future_act, bar_open_utc=anchor_open, bar_close_utc=anchor_close) is False

    # 3. bar_close_utc < invalidated_at_close_utc (strict <) -> ELIGIBLE
    z_valid_until_after = _make_zone(
        activated_at_close_utc=anchor_open - 405 * 60,
        invalidated_at_close_utc=anchor_close + 1,
    )
    assert is_zone_eligible_for_ltf_bar(z_valid_until_after, bar_open_utc=anchor_open, bar_close_utc=anchor_close) is True
    row_valid = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=z_valid_until_after,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        now_utc=1796600000,
    )
    assert row_valid is not None
    assert row_valid.zone_invalidated_at_close_utc == anchor_close + 1

    # 4. bar_close_utc == invalidated_at_close_utc -> EXCLUDED (bt7h.py:539: bar_close_utc >= invalidated)
    z_inv_at_close = _make_zone(
        activated_at_close_utc=anchor_open - 405 * 60,
        invalidated_at_close_utc=anchor_close,
    )
    assert is_zone_eligible_for_ltf_bar(z_inv_at_close, bar_open_utc=anchor_open, bar_close_utc=anchor_close) is False
    row_inv_eq = build_causal_signal_feature_row(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        source_kind="native",
        root_symbol="MES",
        zone=z_inv_at_close,
        prev_135m=mes_135[-2],
        curr_135m=mes_135[-1],
        decision_time_utc=anchor_close,
        support_1m_bars=support_1m,
        bars_135m=mes_135,
        mgc_135m_bars=mgc_135,
        now_utc=1796600000,
    )
    assert row_inv_eq is None

    # 5. bar_close_utc > invalidated_at_close_utc -> EXCLUDED
    z_inv_before = _make_zone(
        activated_at_close_utc=anchor_open - 405 * 60,
        invalidated_at_close_utc=anchor_close - 60,
    )
    assert is_zone_eligible_for_ltf_bar(z_inv_before, bar_open_utc=anchor_open, bar_close_utc=anchor_close) is False
