"""WP2B V05 / IG-04: Lifecycle calendar, dated provider observations, and causal same-time Panama rollover."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from research.archive.catalog import (
    ARCHIVE_TABLES,
    list_calendar_events,
    list_catalog_tables,
    list_rollover_ledger,
    open_catalog,
)
from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, ensure_backend_engine_on_path, load_archive_config
from research.archive.publisher import verify_warehouse
from research.archive.recover import rebuild_catalog_only
from research.roll.calendar_seed import (
    DATED_PROVIDER_OBSERVATION_DATE,
    seed_calendar_events,
)
from research.roll.rollover import (
    RolloverError,
    RollPolicy,
    TimestampedBar,
    build_causal_continuous_series,
    compute_same_time_rollover,
    invert_adjusted_price,
    make_timestamped_bar,
    record_rollover_decision,
)

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

FORBIDDEN_WP3_PLUS_TABLES = frozenset(
    {
        "policy_definitions",
        "causal_signal_features",
        "account_cost_profiles",
        "campaign_manifests",
        "action_outcomes",
        "portfolio_runs",
        "account_equity_ledger",
        "live_execution_journal",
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


def test_v05_schema_migration_and_calendar_seeding(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    seed_res = seed_calendar_events(cfg, years=(2026, 2027), now_utc=1796500000)
    assert seed_res.events_seeded > 0
    assert seed_res.seed_path.is_file()

    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        tables = list_catalog_tables(conn)
        assert tables == sorted(ARCHIVE_TABLES)
        assert "calendar_events" in tables
        assert "contract_rollover_ledger" in tables
        assert not (set(tables) & FORBIDDEN_WP3_PLUS_TABLES)

        # Verify Thanksgiving 2026 early-close difference: Equity (13:00 ET) vs MGC (14:30 ET)
        mes_early = [
            e
            for e in list_calendar_events(conn, root_symbol="MES", event_type="EXCHANGE_EARLY_CLOSE")
            if e["event_date"] == "2026-11-26"
        ]
        mgc_early = [
            e
            for e in list_calendar_events(conn, root_symbol="MGC", event_type="EXCHANGE_EARLY_CLOSE")
            if e["event_date"] == "2026-11-26"
        ]
        assert len(mes_early) == 1 and mes_early[0]["early_close_et"] == "13:00"
        assert len(mgc_early) == 1 and mgc_early[0]["early_close_et"] == "14:30"

        # Verify MGC.G27 FND (2027-01-29) is distinct from expiration (2027-02-24)
        mgc_fnd = [
            e
            for e in list_calendar_events(conn, root_symbol="MGC", event_type="FIRST_NOTICE_DATE")
            if e["contract_id"] == "CON.F.US.MGC.G27"
        ]
        mgc_exp = [
            e
            for e in list_calendar_events(conn, root_symbol="MGC", event_type="CONTRACT_EXPIRATION")
            if e["contract_id"] == "CON.F.US.MGC.G27"
        ]
        assert len(mgc_fnd) == 1 and mgc_fnd[0]["event_date"] == "2027-01-29"
        assert len(mgc_exp) == 1 and mgc_exp[0]["event_date"] == "2027-02-24"

        # Verify dated 2026-12-04 TopstepX ~60d observation is explicitly NOT a universal guarantee
        obs_rows = list_calendar_events(conn, event_type="PROVIDER_OBSERVATION")
        assert len(obs_rows) == 4
        for obs in obs_rows:
            assert obs["observation_date"] == DATED_PROVIDER_OBSERVATION_DATE
            assert obs["is_universal_guarantee"] is False
            assert "NOT a universal provider guarantee" in obs["notes"]
    finally:
        conn.close()

    assert verify_warehouse(cfg).ok


def test_v05_same_time_panama_preserves_genuine_move_and_is_invertible() -> None:
    """10-pt contract basis + 2-pt genuine price move fixture (SPEC §4.2, PLAN WP2B)."""
    t0 = int(datetime(2026, 12, 14, 14, 0, tzinfo=UTC).timestamp())
    t1 = t0 + 900  # overlap bar t* (15m)
    t2 = t1 + 900  # post-roll bar on new contract

    old_bars = [
        make_timestamped_bar(_bar(t0, 5998.0, 6001.0, 5997.5, 5999.0), timeframe="15m"),
        make_timestamped_bar(_bar(t1, 5999.0, 6001.25, 5998.75, 6000.0), timeframe="15m"),
    ]
    new_bars = [
        # At t1 (t*): new close = 6010.0 vs old close = 6000.0 -> basis = +10.0
        make_timestamped_bar(_bar(t1, 6009.0, 6011.25, 6008.75, 6010.0), timeframe="15m"),
        # At t2: genuine +2.0 pt rally from 6010.0 -> 6012.0
        make_timestamped_bar(_bar(t2, 6010.0, 6013.0, 6009.5, 6012.0), timeframe="15m"),
    ]

    roll_decision_utc = t1 + 900  # right at close of t1
    dec = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        old_bars=old_bars,
        new_bars=new_bars,
        roll_decision_utc=roll_decision_utc,
    )
    assert dec.roll_status == "COMMITTED"
    assert dec.overlap_bar_time_utc == t1
    assert dec.basis == pytest.approx(10.0, abs=1e-12)

    series = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract={
            "CON.F.US.MES.Z26": old_bars,
            "CON.F.US.MES.H27": new_bars,
        },
        roll_decisions=[dec],
        as_of_utc=t2 + 900,
    )
    assert series.active_contract_id == "CON.F.US.MES.H27"
    assert len(series.bars) == 3

    b0, b1, b2 = series.bars
    assert b0.contract_id == "CON.F.US.MES.Z26"
    assert b1.contract_id == "CON.F.US.MES.Z26"
    assert b2.contract_id == "CON.F.US.MES.H27"

    # Adjusted close at t1 = 6000 + 10 = 6010; at t2 = 6012 + 0 = 6012 -> genuine +2.0 pt move preserved!
    assert b1.adj_close == pytest.approx(6010.0, abs=1e-12)
    assert b2.adj_close == pytest.approx(6012.0, abs=1e-12)
    assert (b2.adj_close - b1.adj_close) == pytest.approx(2.0, abs=1e-12)

    # Exact invertibility before tick rounding: raw_price == adjusted_price - cumulative_offset
    for cb in series.bars:
        assert cb.cumulative_offset is not None
        assert cb.adj_open is not None and cb.adj_high is not None
        assert cb.adj_low is not None and cb.adj_close is not None
        assert invert_adjusted_price(cb.adj_open, cb.cumulative_offset) == pytest.approx(cb.raw_open, abs=1e-12)
        assert invert_adjusted_price(cb.adj_high, cb.cumulative_offset) == pytest.approx(cb.raw_high, abs=1e-12)
        assert invert_adjusted_price(cb.adj_low, cb.cumulative_offset) == pytest.approx(cb.raw_low, abs=1e-12)
        assert invert_adjusted_price(cb.adj_close, cb.cumulative_offset) == pytest.approx(cb.raw_close, abs=1e-12)


def test_v05_causal_availability_requires_both_bar_close_and_source_available_at() -> None:
    """Overlap bar with bar_close_utc <= decision BUT source_available_at_utc > decision MUST be rejected."""
    t0 = int(datetime(2026, 12, 14, 14, 0, tzinfo=UTC).timestamp())
    t1 = t0 + 900
    roll_decision_utc = t1 + 900

    old_bars = [
        TimestampedBar(_bar(t0, 6000.0, 6001.0, 5999.0, 6000.0), bar_close_utc=t0 + 900, source_available_at_utc=t0 + 900),
        TimestampedBar(_bar(t1, 6000.0, 6002.0, 5999.5, 6001.0), bar_close_utc=t1 + 900, source_available_at_utc=t1 + 900),
    ]
    # New contract bar at t1 closed at roll_decision_utc, BUT arrived 30s late (source_available_at_utc > roll_decision_utc)!
    new_bars = [
        TimestampedBar(_bar(t0, 6008.0, 6009.0, 6007.0, 6008.0), bar_close_utc=t0 + 900, source_available_at_utc=t0 + 900),
        TimestampedBar(_bar(t1, 6015.0, 6016.0, 6014.0, 6015.0), bar_close_utc=t1 + 900, source_available_at_utc=roll_decision_utc + 30),
    ]

    dec = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        old_bars=old_bars,
        new_bars=new_bars,
        roll_decision_utc=roll_decision_utc,
    )
    # Must fall back to earlier causally available t0 (basis = 6008 - 6000 = 8.0), NOT t1 (14.0)
    assert dec.roll_status == "COMMITTED"
    assert dec.overlap_bar_time_utc == t0
    assert dec.basis == pytest.approx(8.0, abs=1e-12)


def test_v05_missing_overlap_ineligible_and_raw_contract_reset_fallbacks() -> None:
    t0 = int(datetime(2026, 12, 14, 14, 0, tzinfo=UTC).timestamp())
    t1 = t0 + 900
    t2 = t1 + 900

    old_bars = [make_timestamped_bar(_bar(t0, 6000.0, 6001.0, 5999.0, 6000.5), timeframe="15m")]
    # Non-overlapping new contract bar at t2 only
    new_bars = [make_timestamped_bar(_bar(t2, 6015.0, 6016.0, 6014.0, 6015.5), timeframe="15m")]

    # Case 1: Default strict INELIGIBLE fails closed on pre-roll segment
    dec_inelig = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        old_bars=old_bars,
        new_bars=new_bars,
        roll_decision_utc=t1 + 900,
        policy=RollPolicy(missing_overlap_policy="INELIGIBLE"),
    )
    assert dec_inelig.roll_status == "INELIGIBLE"
    assert dec_inelig.basis is None

    s_inelig = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract={"CON.F.US.MES.Z26": old_bars, "CON.F.US.MES.H27": new_bars},
        roll_decisions=[dec_inelig],
        as_of_utc=t2 + 900,
    )
    assert s_inelig.bars[0].eligibility_status == "INELIGIBLE_MISSING_OVERLAP"
    assert s_inelig.bars[0].adj_close is None
    assert s_inelig.bars[1].eligibility_status == "ELIGIBLE"
    assert s_inelig.bars[1].adj_close == pytest.approx(6015.5, abs=1e-12)

    # Case 2: Explicit RAW_CONTRACT_RESET fallback
    dec_reset = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        old_bars=old_bars,
        new_bars=new_bars,
        roll_decision_utc=t1 + 900,
        policy=RollPolicy(missing_overlap_policy="RAW_CONTRACT_RESET"),
    )
    assert dec_reset.roll_status == "RAW_CONTRACT_RESET"
    assert dec_reset.basis == 0.0

    s_reset = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract={"CON.F.US.MES.Z26": old_bars, "CON.F.US.MES.H27": new_bars},
        roll_decisions=[dec_reset],
        as_of_utc=t2 + 900,
    )
    assert s_reset.bars[0].cumulative_offset == 0.0
    assert s_reset.bars[0].segment_id == 0
    assert s_reset.bars[1].segment_id == 1
    assert s_reset.bars[1].is_segment_reset is True
    assert s_reset.bars[1].adj_close == pytest.approx(6015.5, abs=1e-12)


def test_v05_invariance_of_frozen_decisions_under_future_rolls_and_edits(tmp_path: Path) -> None:
    """Earlier frozen decision at as_of_utc=T_dec1 MUST remain bit-for-bit identical after future rolls or edits."""
    cfg = _make_cfg(tmp_path)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0
    seed_calendar_events(cfg, years=(2026, 2027), now_utc=1796500000)

    t0 = int(datetime(2026, 12, 14, 14, 0, tzinfo=UTC).timestamp())
    t1 = t0 + 900  # Roll 1 overlap
    t2 = t1 + 900  # Frozen decision point T_dec1
    t3 = t2 + 900  # Roll 2 overlap
    t4 = t3 + 900  # Post-Roll 2

    z26 = [
        make_timestamped_bar(_bar(t0, 5998.0, 6000.0, 5997.0, 5999.0), timeframe="15m"),
        make_timestamped_bar(_bar(t1, 5999.0, 6001.0, 5998.0, 6000.0), timeframe="15m"),
    ]
    h27 = [
        make_timestamped_bar(_bar(t1, 6009.0, 6011.0, 6008.0, 6010.0), timeframe="15m"),
        make_timestamped_bar(_bar(t2, 6010.0, 6013.0, 6009.0, 6012.0), timeframe="15m"),
        make_timestamped_bar(_bar(t3, 6012.0, 6015.0, 6011.0, 6014.0), timeframe="15m"),
    ]
    m27 = [
        make_timestamped_bar(_bar(t3, 6027.0, 6030.0, 6026.0, 6029.0), timeframe="15m"),
        make_timestamped_bar(_bar(t4, 6029.0, 6032.0, 6028.0, 6031.0), timeframe="15m"),
    ]
    bars_map = {
        "CON.F.US.MES.Z26": z26,
        "CON.F.US.MES.H27": h27,
        "CON.F.US.MES.M27": m27,
    }

    roll1 = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=1,
        revision_seq=1,
        old_contract_id="CON.F.US.MES.Z26",
        new_contract_id="CON.F.US.MES.H27",
        old_bars=z26,
        new_bars=h27,
        roll_decision_utc=t1 + 900,
    )
    record_rollover_decision(cfg, roll1)

    # Reject mutating existing immutable (roll_seq=1, revision_seq=1)
    with pytest.raises(RolloverError, match="already exists"):
        record_rollover_decision(cfg, roll1)

    t_dec1 = t2 + 900
    frozen_before = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract=bars_map,
        roll_decisions=[roll1],
        as_of_utc=t_dec1,
    )

    # Now add Roll 2 (future roll) AND a later correction revision to Roll 1 (ledger_available_at_utc > t_dec1)
    roll2 = compute_same_time_rollover(
        root_symbol="MES",
        timeframe="15m",
        roll_seq=2,
        revision_seq=1,
        old_contract_id="CON.F.US.MES.H27",
        new_contract_id="CON.F.US.MES.M27",
        old_bars=h27,
        new_bars=m27,
        roll_decision_utc=t3 + 900,
    )
    roll1_rev2 = replace(
        roll1,
        revision_seq=2,
        basis=12.5,
        ledger_available_at_utc=t4 + 900,
        reason="Post-hoc basis audit revision",
    )
    record_rollover_decision(cfg, roll2)
    record_rollover_decision(cfg, roll1_rev2)

    all_rolls = [roll1, roll2, roll1_rev2]

    # Re-evaluate at T_dec1 -> MUST be bit-for-bit identical to frozen_before!
    frozen_after = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract=bars_map,
        roll_decisions=all_rolls,
        as_of_utc=t_dec1,
    )
    assert frozen_after == frozen_before

    # Evaluating AFTER t4+900 sees both roll1_rev2 (12.5) and roll2 (15.0) -> total Z26 offset = 27.5
    later_series = build_causal_continuous_series(
        root_symbol="MES",
        timeframe="15m",
        initial_contract_id="CON.F.US.MES.Z26",
        bars_by_contract=bars_map,
        roll_decisions=all_rolls,
        as_of_utc=t4 + 900,
    )
    assert later_series.active_contract_id == "CON.F.US.MES.M27"
    assert later_series.bars[0].cumulative_offset == pytest.approx(27.5, abs=1e-12)
    assert later_series.bars[-1].cumulative_offset == pytest.approx(0.0, abs=1e-12)

    # Verify manifest-only catalog rebuild preserves calendar_events AND contract_rollover_ledger
    cfg.duckdb_path.unlink()
    rebuild_catalog_only(cfg, reason="WP2B catalog rebuild test")
    conn = open_catalog(cfg.duckdb_path, read_only=True)
    try:
        assert len(list_calendar_events(conn)) > 0
        rebuilt_rolls = list_rollover_ledger(conn, root_symbol="MES", timeframe="15m")
        assert len(rebuilt_rolls) == 3
        causal_rolls = list_rollover_ledger(conn, root_symbol="MES", timeframe="15m", as_of_utc=t_dec1)
        assert len(causal_rolls) == 1
        assert causal_rolls[0]["revision_seq"] == 1
        assert causal_rolls[0]["basis"] == pytest.approx(10.0, abs=1e-12)
    finally:
        conn.close()
