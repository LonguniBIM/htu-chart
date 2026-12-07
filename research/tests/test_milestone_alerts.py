"""WP4 Part 1 tests: idempotent clean OOS milestone alerts, Globex 18:00 ET calendar, and daily_sync integration."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research.archive.catalog import ensure_archive_schema, open_catalog
from research.archive.cli import main as cli_main
from research.archive.config import ArchiveConfig, load_archive_config
from research.ops import milestone_alerts as ma
from research.ops.daily_sync import run_daily_sync
from research.ops.milestone_alerts import (
    NY_TZ,
    ChannelDispatchOutcome,
    evaluate_and_dispatch_milestone_alerts,
    globex_iso_week,
    globex_trading_date,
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
        warehouse_dir=tmp_path / "d_warehouse",
        mirror_dir=tmp_path / "e_mirror",
        gdrive_backup_dir=None,
    )
    return replace(cfg, min_free_ram_bytes=0, lock_timeout_sec=0.2)


def _seed_campaign_duckdb(
    cfg: ArchiveConfig,
    *,
    campaign_id: str = "camp_bt7h_oos_2027q1",
    champion_policy_id: str = "CHAMPION_PURE_135M",
    outcomes: list[tuple[str, int, str, float]],
    rollovers: list[tuple[str, int, int, str]] | None = None,
) -> None:
    cfg.catalog_dir.mkdir(parents=True, exist_ok=True)
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ensure_archive_schema(conn)
        conn.execute(
            """
            INSERT OR REPLACE INTO evaluation_campaigns (
                campaign_id, campaign_name, status, profile_id, data_manifest_sha256,
                schema_version, champion_policy_id, champion_policy_sha256,
                challenger_policy_ids_json, excluded_windows_json,
                eligibility_policy_json, eligibility_policy_sha256,
                wr_representation, retention_denominator_selector, paired_block_unit_selector,
                mandatory_completeness_check, policy_complete, frozen_at_utc, created_at_utc
            )
            VALUES (?, ?, 'FROZEN', 'topstep_50k', 'manifest_sha', '1.0', ?, 'policy_sha',
                    '["CHALLENGER_C3_BAR45_IDX"]', '["INSPECTED_OCT_DEC_2026"]',
                    '{}', 'elig_sha', 'FRACTION_0_TO_1', 'COMMON_OFFERED_OPPORTUNITIES',
                    'GLOBEX_TRADING_DAY', TRUE, TRUE, 1798761600, 1798761600)
            """,
            [campaign_id, "BT_7H Clean OOS Shadow 2027 Q1", champion_policy_id],
        )
        for idx, (opp_id, decision_ts, status, pnl) in enumerate(outcomes):
            conn.execute(
                """
                INSERT OR REPLACE INTO action_outcomes (
                    campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                    profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                    root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                    decision_time_utc, order_eligible_utc, processing_delay_sec,
                    effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                    sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                    initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                    outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc
                )
                VALUES (?, 'run_1', ?, ?, ?, 'policy_sha', 'topstep_50k', 'topstepx', FALSE,
                        'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m', 2.0, 'LONG',
                        'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                        ?, ?, ?, 'TARGET', FALSE, ?)
                """,
                [
                    campaign_id,
                    opp_id,
                    f"evt_{idx}",
                    champion_policy_id,
                    decision_ts,
                    decision_ts,
                    decision_ts + 3600,
                    pnl,
                    1.0 if pnl > 0 else -1.0,
                    status,
                    decision_ts,
                ],
            )
        for root_symbol, roll_seq, roll_ts, roll_status in rollovers or []:
            conn.execute(
                """
                INSERT OR REPLACE INTO contract_rollover_ledger (
                    provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                    old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                    roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
                )
                VALUES ('topstepx', FALSE, ?, '1m', 'native', ?, 1, 'OLD', 'NEW', ?, ?, ?, 'INELIGIBLE', 'v1', 86400, 'test')
                """,
                [root_symbol, roll_seq, roll_ts, roll_ts, roll_status],
            )
    finally:
        conn.close()


def _build_clean_outcomes(
    count: int,
    *,
    start_day: date = date(2027, 1, 5),
    day_step: int = 2,
    wins_count: int | None = None,
) -> list[tuple[str, int, str, float]]:
    rows: list[tuple[str, int, str, float]] = []
    target_wins = count // 2 if wins_count is None else wins_count
    for i in range(count):
        cur_day = start_day + timedelta(days=i * day_step)
        dt = datetime(cur_day.year, cur_day.month, cur_day.day, 10, 0, tzinfo=NY_TZ)
        pnl = 250.0 if i < target_wins else -125.0
        rows.append((f"opp_{i:04d}", int(dt.timestamp()), "FILLED", pnl))
    return rows


def test_milestone_alerts_idempotency_and_dispatch(tmp_path: Path) -> None:
    """Contract: Crossing S01_READY, WP5B_READY, WP5C_READY dispatches once per campaign via Telegram + Toast and persists atomically without secrets.
    Defect caught: Duplicate milestone alerts on subsequent daily_sync runs or leaking Telegram credentials into ledger JSON.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    sent_telegram: list[tuple[str, str, str, str]] = []
    sent_toast: list[tuple[str, str]] = []

    def fake_tg(token: str, chat_id: str, text: str, base_url: str) -> ChannelDispatchOutcome:
        sent_telegram.append((token, chat_id, text, base_url))
        return ChannelDispatchOutcome("telegram", "SENT", "ok")

    def fake_toast(title: str, body: str) -> ChannelDispatchOutcome:
        sent_toast.append((title, body))
        return ChannelDispatchOutcome("windows_toast", "SENT", "ok")

    secret_token = "123456:SECRET_TEST_BOT_TOKEN_XYZ"
    secret_chat = "9988776655"
    env = {"TELEGRAM_BOT_TOKEN": secret_token, "TELEGRAM_CHAT_ID": secret_chat}

    res1 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env=env,
        telegram_sender=fake_tg,
        toast_sender=fake_toast,
        now_utc=1805000000,
    )
    assert res1.status == "ALERTED"
    assert res1.ready_milestones == ("S01_READY",)
    assert res1.triggered_milestones == ("S01_READY",)
    assert len(sent_telegram) == 1
    assert len(sent_toast) == 1
    assert "S01_READY" in sent_telegram[0][2]

    ledger_text = res1.ledger_path.read_text(encoding="utf-8")
    assert secret_token not in ledger_text
    assert secret_chat not in ledger_text
    ledger_json = json.loads(ledger_text)
    assert "S01_READY" in ledger_json["campaigns"]["camp_bt7h_oos_2027q1"]

    # Second run must NOT re-dispatch S01_READY
    res2 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env=env,
        telegram_sender=fake_tg,
        toast_sender=fake_toast,
        now_utc=1805086400,
    )
    assert res2.status == "NO_NEW_MILESTONES"
    assert res2.triggered_milestones == ()
    assert len(sent_telegram) == 1
    assert len(sent_toast) == 1

    # Advance to WP5B_READY & WP5C_READY with 200 groups across >=45 weeks + 2 clean OOS rollovers
    outcomes_200 = _build_clean_outcomes(200, start_day=date(2027, 1, 5), day_step=2, wins_count=100)
    rollovers = [
        ("MES", 1, int(datetime(2027, 3, 12, 10, 0, tzinfo=UTC).timestamp()), "COMPLETED"),
        ("MNQ", 1, int(datetime(2027, 6, 11, 10, 0, tzinfo=UTC).timestamp()), "COMMITTED"),
    ]
    _seed_campaign_duckdb(cfg, outcomes=outcomes_200, rollovers=rollovers)

    res3 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env=env,
        telegram_sender=fake_tg,
        toast_sender=fake_toast,
        now_utc=1820000000,
    )
    assert res3.status == "ALERTED"
    assert res3.triggered_milestones == ("WP5B_READY", "WP5C_READY")
    assert len(sent_telegram) == 3
    assert len(sent_toast) == 3


def test_inspected_oct_dec_2026_permanently_excluded(tmp_path: Path) -> None:
    """Contract: Observations inside INSPECTED_OCT_DEC_2026 are permanently excluded from clean OOS counts and milestones.
    Defect caught: Counting historical Oct-Dec 2026 exploration rows toward 2027+ clean OOS readiness thresholds.
    """
    cfg = _make_cfg(tmp_path)
    oct_dec_rows = _build_clean_outcomes(40, start_day=date(2026, 10, 2), day_step=2, wins_count=20)
    clean_2027_rows = [
        (f"clean_{i}", int(datetime(2027, 1, 5 + i * 2, 10, 0, tzinfo=NY_TZ).timestamp()), "FILLED", 200.0)
        for i in range(5)
    ]
    pre_2027_rolls = [
        ("MES", 1, int(datetime(2026, 12, 14, 15, 0, tzinfo=UTC).timestamp()), "COMPLETED"),
        ("MNQ", 1, int(datetime(2026, 12, 14, 15, 0, tzinfo=UTC).timestamp()), "COMPLETED"),
    ]
    _seed_campaign_duckdb(cfg, outcomes=oct_dec_rows + clean_2027_rows, rollovers=pre_2027_rolls)

    sent_calls: list[str] = []
    result = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={},
        telegram_sender=lambda *_a: sent_calls.append("tg") or ChannelDispatchOutcome("telegram", "SENT"),
        toast_sender=lambda *_a: sent_calls.append("toast") or ChannelDispatchOutcome("windows_toast", "SENT"),
    )
    assert result.progress is not None
    assert result.progress.n_groups == 5
    assert result.progress.excluded_oct_dec_2026_count == 40
    assert result.progress.rolls_completed == 0
    assert not result.ready_milestones
    assert not result.triggered_milestones
    assert sent_calls == []


def test_globex_1800_et_session_boundary_counting(tmp_path: Path) -> None:
    """Contract: CME Globex 18:00 America/New_York boundary rolls trading date and ISO week across DST boundaries.
    Defect caught: Using UTC midnight or naive utcnow() instead of 18:00 ET session calendar boundaries.
    """
    # Friday 2027-01-08 17:59:59 ET -> trading date 2027-01-08 (W01)
    ts_before = int(datetime(2027, 1, 8, 17, 59, 59, tzinfo=NY_TZ).timestamp())
    # Sunday 2027-01-10 18:00:00 ET -> trading date 2027-01-11 (W02)
    ts_after_sunday_open = int(datetime(2027, 1, 10, 18, 0, 0, tzinfo=NY_TZ).timestamp())
    # Monday 2027-01-11 17:59:59 ET -> same trading date 2027-01-11 (W02)
    ts_same_monday_day = int(datetime(2027, 1, 11, 17, 59, 59, tzinfo=NY_TZ).timestamp())
    # DST spring-forward date: 2027-03-14 18:00:00 ET (EDT) -> trading date 2027-03-15
    ts_dst_open = int(datetime(2027, 3, 14, 18, 0, 0, tzinfo=NY_TZ).timestamp())

    assert globex_trading_date(ts_before) == date(2027, 1, 8)
    assert globex_iso_week(globex_trading_date(ts_before)) == "2027-W01"
    assert globex_trading_date(ts_after_sunday_open) == date(2027, 1, 11)
    assert globex_iso_week(globex_trading_date(ts_after_sunday_open)) == "2027-W02"
    assert globex_trading_date(ts_same_monday_day) == date(2027, 1, 11)
    assert globex_trading_date(ts_dst_open) == date(2027, 3, 15)

    cfg = _make_cfg(tmp_path)
    _seed_campaign_duckdb(
        cfg,
        outcomes=[
            ("opp_1", ts_before, "FILLED", 100.0),
            ("opp_2", ts_after_sunday_open, "FILLED", -50.0),
            ("opp_3", ts_same_monday_day, "FILLED", 100.0),
            ("opp_4", ts_dst_open, "FILLED", 100.0),
        ],
    )
    res = evaluate_and_dispatch_milestone_alerts(cfg, env={})
    assert res.progress is not None
    assert res.progress.n_groups == 4
    # opp_2 and opp_3 share 2027-01-11 Globex day -> 3 distinct Globex days, 3 distinct ISO weeks
    assert res.progress.globex_days == 3
    assert res.progress.active_weeks == 3


def test_dotenv_fallback_https_guard_and_redaction(tmp_path: Path) -> None:
    """Contract: Telegram credentials fall back to repo .env transiently, enforce https:// for non-loopback, and redact secrets from errors.
    Defect caught: Leaking TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID in failure details or allowing insecure non-loopback http://.
    """
    cfg = _make_cfg(tmp_path)
    secret_token = "999888:DOTENV_TOKEN_SECRET"
    secret_chat = "77665544"
    (cfg.repo_root / ".env").write_text(
        f'TELEGRAM_BOT_TOKEN="{secret_token}"\n'
        f"TELEGRAM_CHAT_ID={secret_chat}\n"
        "TELEGRAM_API_BASE_URL=http://api.telegram.org\n",
        encoding="utf-8",
    )
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    res = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={},
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "FAILED", "toast disabled"),
    )
    assert res.status == "DISPATCH_ERROR"
    assert res.triggered_milestones == ()
    joined_errors = " ".join(res.errors)
    assert "https://" in joined_errors
    assert secret_token not in joined_errors
    assert secret_chat not in joined_errors


def _create_min_source_fixture(source_data_dir: Path, start_ts: int, count: int = 20) -> int:
    source_data_dir.mkdir(parents=True, exist_ok=True)
    db_path = source_data_dir / "metadata.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS coverage_intervals (
                provider TEXT, live_mode INTEGER, contract_id TEXT, timeframe TEXT,
                start_ts INTEGER, end_ts INTEGER, status TEXT, quarantined_count INTEGER,
                truncated INTEGER, provider_gap INTEGER, updated_at_utc INTEGER
            )
            """
        )
        conn.execute(
            "INSERT INTO coverage_intervals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("topstepx", 0, "CON.F.US.MES.Z26", "1m", start_ts, start_ts + count * 60, "COMPLETE", 0, 0, 0, start_ts + count * 60),
        )
        conn.commit()
    finally:
        conn.close()

    pq_dir = source_data_dir / "parquet" / "topstepx" / "sim" / "CON.F.US.MES.Z26"
    pq_dir.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "time": pa.array([start_ts + i * 60 for i in range(count)], type=pa.int64()),
            "open": pa.array([6000.0 + i * 0.25 for i in range(count)], type=pa.float64()),
            "high": pa.array([6000.5 + i * 0.25 for i in range(count)], type=pa.float64()),
            "low": pa.array([5999.5 + i * 0.25 for i in range(count)], type=pa.float64()),
            "close": pa.array([6000.25 + i * 0.25 for i in range(count)], type=pa.float64()),
            "volume": pa.array([10.0 + i for i in range(count)], type=pa.float64()),
            "is_closed": pa.array([True for _ in range(count)], type=pa.bool_()),
        }
    )
    pq.write_table(table, pq_dir / "1m.parquet", compression="zstd")
    return start_ts + count * 60


def test_daily_sync_integrates_milestone_alerts_and_survives_dispatch_and_write_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: daily_sync runs milestone_alerts as final stage and completes COMPLETED even when dispatch or ledger write fails.
    Defect caught: Alert dispatch or atomic write errors aborting daily archive sync or truncating prior milestone_alerts_sent.json.
    """
    cfg = _make_cfg(tmp_path)
    t0 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    horizon = _create_min_source_fixture(cfg.source_data_dir, t0, count=20)
    assert cli_main(["--warehouse-dir", str(cfg.warehouse_dir), "--source-data-dir", str(cfg.source_data_dir), "init"]) == 0

    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    # Pre-existing ledger with an earlier campaign record must remain intact if atomic write fails
    ledger_path = cfg.ops_dir / "milestone_alerts_sent.json"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    prior_ledger = {"schema_version": "bt7h.ops.milestone_alerts_sent.v1", "campaigns": {"prior_camp": {"S01_READY": {"sent_at_utc": 1700000000}}}}
    ledger_path.write_text(json.dumps(prior_ledger), encoding="utf-8")

    def boom_write(*_args: object, **_kwargs: object) -> None:
        raise OSError("disk write denied")

    monkeypatch.setattr(ma, "_atomic_write_json", boom_write)

    receipt = run_daily_sync(
        cfg,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon,
        chain_mirror=False,
        chain_gdrive_export=False,
        live_app_detected_override=False,
        milestone_telegram_sender=lambda *_a: ChannelDispatchOutcome("telegram", "SENT"),
        milestone_toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT"),
    )
    assert receipt.status == "COMPLETED"
    assert receipt.local_sync.status == "COMMITTED"
    assert receipt.milestone_alerts.status == "LEDGER_ERROR"
    assert receipt.milestone_alerts.metadata["errors"]
    assert json.loads(ledger_path.read_text(encoding="utf-8")) == prior_ledger

    # Raising inside sender must also not fail daily_sync
    def raising_tg(*_a: object) -> ChannelDispatchOutcome:
        raise RuntimeError("network exploded")

    receipt2 = run_daily_sync(
        cfg,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon,
        chain_mirror=False,
        chain_gdrive_export=False,
        live_app_detected_override=False,
        milestone_telegram_sender=raising_tg,
        milestone_toast_sender=raising_tg,
    )
    assert receipt2.status == "COMPLETED"
    assert receipt2.milestone_alerts.status == "DISPATCH_ERROR"
