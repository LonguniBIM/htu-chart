"""WP4 Part 1 tests: idempotent clean OOS milestone alerts, Globex 18:00 ET calendar, and daily_sync integration."""

from __future__ import annotations

import json
import logging
import math
import sqlite3
import subprocess
import threading
import time
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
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

    dispatched_on_write_err: list[str] = []
    receipt = run_daily_sync(
        cfg,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon,
        chain_mirror=False,
        chain_gdrive_export=False,
        live_app_detected_override=False,
        milestone_telegram_sender=lambda *_a: dispatched_on_write_err.append("tg") or ChannelDispatchOutcome("telegram", "SENT"),
        milestone_toast_sender=lambda *_a: dispatched_on_write_err.append("toast") or ChannelDispatchOutcome("windows_toast", "SENT"),
    )
    assert receipt.status == "COMPLETED"
    assert receipt.local_sync.status == "COMMITTED"
    assert receipt.milestone_alerts.status == "LEDGER_ERROR"
    assert receipt.milestone_alerts.metadata["errors"]
    assert dispatched_on_write_err == []
    assert json.loads(ledger_path.read_text(encoding="utf-8")) == prior_ledger

    # Raising inside sender must also not fail daily_sync
    def raising_tg(*_a: object) -> ChannelDispatchOutcome:
        raise RuntimeError("network exploded")

    monkeypatch.undo()
    cfg2 = _make_cfg(tmp_path / "run2")
    t2 = int(datetime(2026, 12, 1, 18, 0, tzinfo=NY_TZ).timestamp())
    horizon2 = _create_min_source_fixture(cfg2.source_data_dir, t2, count=20)
    assert cli_main(["--warehouse-dir", str(cfg2.warehouse_dir), "--source-data-dir", str(cfg2.source_data_dir), "init"]) == 0
    _seed_campaign_duckdb(cfg2, outcomes=outcomes)

    receipt2 = run_daily_sync(
        cfg2,
        contracts=("CON.F.US.MES.Z26",),
        timeframes=("1m",),
        capture_horizon_utc=horizon2,
        chain_mirror=False,
        chain_gdrive_export=False,
        live_app_detected_override=False,
        milestone_telegram_sender=raising_tg,
        milestone_toast_sender=raising_tg,
    )
    assert receipt2.status == "COMPLETED"
    assert receipt2.milestone_alerts.status == "DISPATCH_ERROR"


def test_urllib_telegram_send_never_logs_credentials_and_respects_timeout(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Contract: Real stdlib urllib Telegram dispatch emits zero token/chat_id logs at DEBUG/INFO and bounds timeout <= 0.8s.
    Defect caught: httpx INFO logs leaking /bot<TOKEN>/sendMessage URL into logs.
    """
    assert ma.DEFAULT_TELEGRAM_TIMEOUT_SEC <= 0.8
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    received: list[dict[str, str]] = []

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append({"path": self.path, "chat_id": str(body.get("chat_id", ""))})
            payload = json.dumps({"ok": True}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    secret_token = "555666:LOG_LEAK_GUARD_TOKEN"
    secret_chat = "4433221100"
    try:
        with caplog.at_level(logging.DEBUG):
            res = evaluate_and_dispatch_milestone_alerts(
                cfg,
                env={
                    "TELEGRAM_BOT_TOKEN": secret_token,
                    "TELEGRAM_CHAT_ID": secret_chat,
                    "TELEGRAM_API_BASE_URL": f"http://127.0.0.1:{port}",
                },
                toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT", "ok"),
            )
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)

    assert res.status == "ALERTED"
    assert len(received) == 1
    assert secret_token not in caplog.text
    assert secret_chat not in caplog.text
    ledger_text = res.ledger_path.read_text(encoding="utf-8")
    assert secret_token not in ledger_text
    assert secret_chat not in ledger_text


def test_filled_closed_sep2026_exclusion_and_rollover_latest_revision(tmp_path: Path) -> None:
    """Contract: Accepts FILLED_CLOSED outcomes, excludes pre-2027 (Sep 2026) rows, and counts only latest revision_seq rollovers.
    Defect caught: Dropping FILLED_CLOSED rows, counting Sep 2026 data, or counting superseded COMMITTED rollovers.
    """
    cfg = _make_cfg(tmp_path)
    sep_2026_rows = _build_clean_outcomes(20, start_day=date(2026, 9, 1), day_step=1, wins_count=10)
    clean_2027_rows = [
        (
            f"fc_{i}",
            int(
                datetime.combine(
                    date(2027, 1, 5) + timedelta(days=i * 2),
                    datetime.min.time(),
                    tzinfo=NY_TZ,
                ).replace(hour=10).timestamp()
            ),
            "FILLED_CLOSED",
            200.0 if i < 15 else -100.0,
        )
        for i in range(30)
    ]
    _seed_campaign_duckdb(cfg, outcomes=sep_2026_rows + clean_2027_rows)

    # Seed rollover seq 1 with rev 1 COMMITTED superseded by rev 2 INELIGIBLE, plus valid seq 2 COMMITTED
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        roll_ts = int(datetime(2027, 3, 12, 10, 0, tzinfo=UTC).timestamp())
        conn.execute(
            """
            INSERT INTO contract_rollover_ledger (
                provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
            )
            VALUES
                ('topstepx', FALSE, 'MES', '1m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'init'),
                ('topstepx', FALSE, 'MES', '1m', 'native', 1, 2, 'H27', 'M27', ?, ?, 'INELIGIBLE', 'INELIGIBLE', 'v1', 86400, 'superseded'),
                ('topstepx', FALSE, 'MNQ', '1m', 'native', 2, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'valid')
            """,
            [roll_ts, roll_ts, roll_ts, roll_ts, roll_ts, roll_ts],
        )
    finally:
        conn.close()

    res = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={},
        telegram_sender=lambda *_a: ChannelDispatchOutcome("telegram", "SENT"),
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT"),
    )
    assert res.progress is not None
    assert res.progress.n_groups == 30
    assert res.progress.wins == 15
    assert res.progress.losses == 15
    assert res.progress.rolls_completed == 1
    assert res.triggered_milestones == ("S01_READY",)


def test_concurrent_milestone_workers_dispatch_at_most_once(tmp_path: Path) -> None:
    """Contract: Concurrent workers evaluating the same milestone under file lock + write-ahead claim dispatch strictly once total.
    Defect caught: TOCTOU race sending duplicate milestone alerts when two processes run concurrently.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    count_lock = threading.Lock()
    tg_calls: list[str] = []
    toast_calls: list[str] = []
    barrier = threading.Barrier(2)

    def tg_sender(_tok: str, _chat: str, text: str, _url: str) -> ChannelDispatchOutcome:
        with count_lock:
            tg_calls.append(text)
        return ChannelDispatchOutcome("telegram", "SENT", "ok")

    def toast_sender(title: str, _body: str) -> ChannelDispatchOutcome:
        with count_lock:
            toast_calls.append(title)
        return ChannelDispatchOutcome("windows_toast", "SENT", "ok")

    results: list[ma.MilestoneAlertRunResult] = []

    def _worker() -> None:
        barrier.wait(timeout=5.0)
        res = evaluate_and_dispatch_milestone_alerts(
            cfg,
            env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
            telegram_sender=tg_sender,
            toast_sender=toast_sender,
            lock_timeout_sec=5.0,
        )
        with count_lock:
            results.append(res)

    t1 = threading.Thread(target=_worker)
    t2 = threading.Thread(target=_worker)
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)

    assert len(results) == 2
    assert len(tg_calls) == 1
    assert len(toast_calls) == 1
    assert sorted(r.status for r in results) == ["ALERTED", "NO_NEW_MILESTONES"]


def test_stage_budget_and_nonblocking_toast_dispatched_async(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Alert lock timeout <= 0.2s, stage budget <= 0.85s defers Telegram on exhaustion, and Popen toast returns DISPATCHED_ASYNC.
    Defect caught: Blocking subprocess.run toast or unbounded Telegram HTTP stalling daily_sync past 1s.
    """
    assert ma.DEFAULT_ALERT_LOCK_TIMEOUT_SEC == 0.2
    assert ma.STAGE_BUDGET_SEC == 0.85
    assert ma.MAX_TELEGRAM_TIMEOUT_SEC <= 0.4

    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    popen_calls: list[list[str]] = []

    class FakePopen:
        def __init__(self, args: list[str], **_kwargs: object) -> None:
            popen_calls.append(args)

    monkeypatch.setattr(subprocess, "Popen", FakePopen)
    if ma.os.name == "nt":
        toast_res = ma._default_toast_sender("Title", "Body")
        assert toast_res.status == "DISPATCHED_ASYNC"
        assert len(popen_calls) == 1

    # Inner channel budget exhausted -> Telegram deferred with TIMEOUT_BUDGET_EXCEEDED
    now_mono = time.monotonic()
    res = ma._run_milestone_alerts_inner(
        cfg,
        t0=now_mono,
        deadline=now_mono + 0.01,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=None,
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "DISPATCHED_ASYNC", "ok"),
        ts=1800000000,
        lock_timeout_sec=0.2,
    )
    assert res.dispatches[0]["channels"]["telegram"]["status"] == "TIMEOUT_BUDGET_EXCEEDED"
    assert res.dispatches[0]["channels"]["windows_toast"]["status"] == "DISPATCHED_ASYNC"
    assert res.triggered_milestones == ("S01_READY",)


def test_duplicate_opportunity_nan_pnl_and_live_mode_rollover_isolation(tmp_path: Path) -> None:
    """Contract: Duplicate opportunity_id deduplicates to latest row, NaN PnL is not a loss, and rollovers scope to campaign (provider, live_mode).
    Defect caught: Double-counting across run_ids, treating NaN as loss, or counting live_mode=True rollovers in a sim campaign.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ts_dup = int(datetime(2027, 1, 5, 10, 0, tzinfo=NY_TZ).timestamp())
        # Insert newer run_2 for opp_0000 (loss) and an extra NaN row (must not count as loss)
        conn.execute(
            """
            INSERT INTO action_outcomes (
                campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                decision_time_utc, order_eligible_utc, processing_delay_sec,
                effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc
            )
            VALUES
                ('camp_bt7h_oos_2027q1', 'run_2', 'opp_0000', 'evt_dup', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'topstepx', FALSE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 -50.0, -1.0, 'FILLED_CLOSED', 'STOP', FALSE, ?),
                ('camp_bt7h_oos_2027q1', 'run_1', 'opp_nan', 'evt_nan', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'topstepx', FALSE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 ?, 0.0, 'FILLED', 'TARGET', FALSE, ?)
            """,
            [
                ts_dup,
                ts_dup,
                ts_dup + 3600,
                ts_dup + 9999,
                ts_dup + 100,
                ts_dup + 100,
                ts_dup + 3700,
                float("nan"),
                ts_dup + 100,
            ],
        )
        roll_ts = int(datetime(2027, 3, 12, 10, 0, tzinfo=UTC).timestamp())
        # live_mode=True rollover and other provider rollover must be excluded from (topstepx, False)
        conn.execute(
            """
            INSERT INTO contract_rollover_ledger (
                provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
            )
            VALUES
                ('topstepx', TRUE, 'MES', '1m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'live'),
                ('other', FALSE, 'MES', '1m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'other')
            """,
            [roll_ts, roll_ts, roll_ts, roll_ts],
        )
    finally:
        conn.close()

    progress = ma.compute_clean_oos_progress(cfg.duckdb_path)
    assert progress is not None
    # 30 original opps (opp_0000 switched from win to loss via run_2) + opp_nan -> 31 groups, 14 wins, 16 losses (NaN excluded!)
    assert progress.n_groups == 31
    assert progress.wins == 14
    assert progress.losses == 16
    assert progress.rolls_completed == 0
    assert math.isfinite(progress.wins)


def test_scope_derivation_ignores_inspected_oct_dec_and_filters_live_mode(tmp_path: Path) -> None:
    """Contract: Campaign (provider, live_mode) derivation ignores INSPECTED_OCT_DEC_2026 and main query filters to derived scope.
    Defect caught: Oct-Dec 2026 row with another provider/live_mode hijacking scope or live_mode=True rows leaking into sim counts.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    roll_ts = int(datetime(2027, 2, 10, 10, 0, tzinfo=UTC).timestamp())
    _seed_campaign_duckdb(cfg, outcomes=outcomes, rollovers=[("MES", 1, roll_ts, "COMMITTED")])

    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        oct_ts = int(datetime(2026, 11, 15, 10, 0, tzinfo=NY_TZ).timestamp())
        jan_ts = int(datetime(2027, 1, 20, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            """
            INSERT INTO action_outcomes (
                campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                decision_time_utc, order_eligible_utc, processing_delay_sec,
                effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc
            )
            VALUES
                ('camp_bt7h_oos_2027q1', 'run_0', 'opp_oct_other', 'evt_oct', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'other', TRUE, 'CON.F.US.MES.Z26', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, ?),
                ('camp_bt7h_oos_2027q1', 'run_live', 'opp_live_1', 'evt_live', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'topstepx', TRUE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, ?)
            """,
            [oct_ts, oct_ts, oct_ts + 3600, oct_ts, jan_ts, jan_ts, jan_ts + 3600, jan_ts],
        )
        conn.execute(
            """
            INSERT INTO contract_rollover_ledger (
                provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
            )
            VALUES ('topstepx', TRUE, 'MES', '1m', 'native', 2, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'live')
            """,
            [roll_ts + 100, roll_ts + 100],
        )
    finally:
        conn.close()

    progress = ma.compute_clean_oos_progress(cfg.duckdb_path)
    assert progress is not None
    assert progress.n_groups == 30
    assert progress.rolls_completed == 1


def test_unconfigured_skips_claim_and_claimed_for_dispatch_locks_at_most_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Unconfigured/exhausted runs never write a claim; usable runs lock in claimed_for_dispatch=True before send for at-most-once delivery.
    Defect caught: Locking out future configured runs OR duplicate sending after post-send ledger update failure.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    # Simulate host with neither toast nor Telegram configured -> NO claim written
    monkeypatch.setattr(ma, "_is_windows_toast_supported", lambda: False)
    r1 = evaluate_and_dispatch_milestone_alerts(cfg, env={})
    assert r1.status == "DISPATCH_ERROR"
    ledger_path = cfg.ops_dir / "milestone_alerts_sent.json"
    assert not ledger_path.exists()

    # Pre-claim budget exhaustion with no toast -> NO claim written
    now_mono = time.monotonic()
    r_budget = ma._run_milestone_alerts_inner(
        cfg,
        t0=now_mono - 1.0,
        deadline=now_mono - 0.1,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=None,
        toast_sender=None,
        ts=1800000000,
        lock_timeout_sec=0.2,
    )
    assert r_budget.status == "TIMEOUT_BUDGET_EXCEEDED"
    assert not ledger_path.exists()

    # Now configure Telegram and simulate post-send ledger write failure -> claimed_for_dispatch=True blocks retry duplicate
    tg_calls: list[str] = []

    def tg_sender(_tok: str, _chat: str, text: str, _url: str) -> ChannelDispatchOutcome:
        tg_calls.append(text)
        return ChannelDispatchOutcome("telegram", "SENT", "ok")

    orig_atomic_write = ma._atomic_write_json
    write_count = 0

    def fail_second_write(path: Path, payload: Any) -> None:
        nonlocal write_count
        write_count += 1
        if write_count == 2:
            raise OSError("disk full after send")
        orig_atomic_write(path, payload)

    monkeypatch.setattr(ma, "_atomic_write_json", fail_second_write)
    r2 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=tg_sender,
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SKIPPED_UNSUPPORTED", "non-windows"),
    )
    assert r2.status == "PARTIAL_ALERT"
    assert r2.triggered_milestones == ("S01_READY",)
    assert len(tg_calls) == 1
    ledger2 = json.loads(ledger_path.read_text(encoding="utf-8"))
    rec2 = ledger2["campaigns"]["camp_bt7h_oos_2027q1"]["S01_READY"]
    assert rec2["claimed_for_dispatch"] is True
    assert rec2["delivered"] is False

    # Next run MUST respect claimed_for_dispatch=True and never duplicate-send
    monkeypatch.setattr(ma, "_atomic_write_json", orig_atomic_write)
    r3 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=tg_sender,
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SKIPPED_UNSUPPORTED", "non-windows"),
    )
    assert r3.status == "NO_NEW_MILESTONES"
    assert len(tg_calls) == 1


def test_whole_stage_budget_enforced_across_slow_duckdb_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Whole milestone stage enforces stage_budget_sec via cancel_event so timed-out worker executes 0 toasts and leaves ledger untouched.
    Defect caught: Slow worker waking up after timeout and still dispatching Toast or mutating the ledger.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    release = threading.Event()
    toast_calls: list[str] = []
    orig_progress = ma.compute_clean_oos_progress

    def slow_progress(duckdb_path: Path) -> ma.CleanOOSProgress | None:
        release.wait(timeout=1.5)
        return orig_progress(duckdb_path)

    monkeypatch.setattr(ma, "compute_clean_oos_progress", slow_progress)
    t0 = time.monotonic()
    res = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=lambda *_a: ChannelDispatchOutcome("telegram", "SENT", "ok"),
        toast_sender=lambda title, _body: (
            toast_calls.append(title) or ChannelDispatchOutcome("windows_toast", "DISPATCHED_ASYNC", "ok")
        ),
        stage_budget_sec=0.12,
    )
    elapsed = time.monotonic() - t0
    release.set()
    # Allow daemon worker a brief moment to hit cancel_event after waking
    time.sleep(0.08)

    assert res.status == "TIMEOUT_BUDGET_EXCEEDED"
    assert elapsed < 0.6
    assert toast_calls == []
    assert not (cfg.ops_dir / "milestone_alerts_sent.json").exists()


def test_nanosecond_decision_time_utc_skipped_cleanly_without_read_error(tmp_path: Path) -> None:
    """Contract: Nanosecond decision_time_utc (> MAX_VALID_EPOCH_SEC) is excluded in SQL WHERE (scope + main) and skipped in globex_trading_date.
    Defect caught: Nanosecond row in another provider/live_mode hijacking scope or raising OverflowError/READ_ERROR.
    """
    assert globex_trading_date(1_800_000_000_000_000_000) is None
    assert globex_trading_date(-10) is None

    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    roll_ts = int(datetime(2027, 2, 10, 10, 0, tzinfo=UTC).timestamp())
    _seed_campaign_duckdb(cfg, outcomes=outcomes, rollovers=[("MES", 1, roll_ts, "COMMITTED")])

    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        conn.execute(
            """
            INSERT INTO action_outcomes (
                campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                decision_time_utc, order_eligible_utc, processing_delay_sec,
                effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc
            )
            VALUES (
                'camp_bt7h_oos_2027q1', 'run_999', 'opp_ns_bad', 'evt_ns', 'CHAMPION_PURE_135M', 'policy_sha',
                'topstep_50k', 'other', TRUE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                2.0, 'LONG', 'WICK', 1800000000000000000, 1800000000000000000, 0, 1800000000000000000,
                6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0, 10.0, 1.0, 'FILLED', 'TARGET', FALSE, 9999999999
            )
            """
        )
    finally:
        conn.close()

    progress = ma.compute_clean_oos_progress(cfg.duckdb_path)
    assert progress is not None
    assert progress.n_groups == 30
    assert progress.rolls_completed == 1


def test_toast_subprocess_env_scrubs_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """Contract: Windows Toast Popen child environment scrubs bot tokens, API keys, and *_SECRET env vars.
    Defect caught: Leaking Telegram or TopstepX credentials into spawned PowerShell toast subprocesses.
    """
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "bot_secret_value")
    monkeypatch.setenv("TOPSTEPX_API_KEY", "topstep_secret_value")
    monkeypatch.setenv("CUSTOM_SECRET", "other_secret_value")
    monkeypatch.setenv("NON_SENSITIVE_VAR", "keep_me")

    clean_env = ma._sanitized_toast_env("Alert Title", "Alert Body")
    assert "TELEGRAM_BOT_TOKEN" not in clean_env
    assert "TOPSTEPX_API_KEY" not in clean_env
    assert "CUSTOM_SECRET" not in clean_env
    assert clean_env["NON_SENSITIVE_VAR"] == "keep_me"
    assert clean_env["BT7H_TOAST_TITLE"] == "Alert Title"
    assert clean_env["BT7H_TOAST_BODY"] == "Alert Body"


def test_per_milestone_claim_does_not_claim_second_milestone_on_timeout(tmp_path: Path) -> None:
    """Contract: Per-milestone claiming leaves unattempted milestones unclaimed on timeout so the next run dispatches them cleanly.
    Defect caught: Batch-claiming all pending milestones before loop permanently swallowing WP5B_READY after S01_READY timeout.
    """
    cfg = _make_cfg(tmp_path)
    # 60 clean groups spanning >=16 weeks with 30 wins / 30 losses -> both S01_READY and WP5B_READY ready
    outcomes = _build_clean_outcomes(60, start_day=date(2027, 1, 5), day_step=2, wins_count=30)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    tg_calls: list[str] = []
    toast_calls: list[str] = []

    def slow_first_tg(_tok: str, _chat: str, text: str, _url: str) -> ChannelDispatchOutcome:
        tg_calls.append(text)
        if len(tg_calls) == 1:
            # Delay inside milestone 1 dispatch so stage_budget_sec expires before milestone 2
            time.sleep(0.18)
        return ChannelDispatchOutcome("telegram", "SENT", "ok")

    def toast_sender(title: str, _body: str) -> ChannelDispatchOutcome:
        toast_calls.append(title)
        return ChannelDispatchOutcome("windows_toast", "DISPATCHED_ASYNC", "ok")

    r1 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=slow_first_tg,
        toast_sender=toast_sender,
        stage_budget_sec=0.14,
    )
    # Wait briefly for Run 1 daemon thread to abort cleanly and release lock
    time.sleep(0.12)

    assert r1.status == "TIMEOUT_BUDGET_EXCEEDED"
    ledger_path = cfg.ops_dir / "milestone_alerts_sent.json"
    assert ledger_path.is_file()
    camp1 = json.loads(ledger_path.read_text(encoding="utf-8"))["campaigns"]["camp_bt7h_oos_2027q1"]
    assert camp1["S01_READY"]["claimed_for_dispatch"] is True
    assert "WP5B_READY" not in camp1

    # Run 2 within full budget MUST skip S01_READY and dispatch WP5B_READY cleanly
    r2 = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=slow_first_tg,
        toast_sender=toast_sender,
        stage_budget_sec=0.85,
    )
    assert r2.status == "ALERTED"
    assert r2.triggered_milestones == ("WP5B_READY",)
    assert len(tg_calls) == 2
    camp2 = json.loads(ledger_path.read_text(encoding="utf-8"))["campaigns"]["camp_bt7h_oos_2027q1"]
    assert camp2["WP5B_READY"]["delivered"] is True


def test_pinned_scope_ignores_live_mode_and_mismatched_profile_or_policy_sha(tmp_path: Path) -> None:
    """Contract: Frozen campaign scope is pinned deterministically to (topstepx, FALSE, profile_id, champion_policy_sha256).
    Defect caught: Newer live_mode=True or mismatched profile_id/policy_spec_sha256 row hijacking campaign scope or counts.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ts = int(datetime(2027, 1, 20, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            """
            INSERT INTO action_outcomes (
                campaign_id, run_id, opportunity_id, event_id, policy_id, policy_spec_sha256,
                profile_id, provider, live_mode, contract_id, timeframe, source_kind,
                root_symbol, entry_timeframe, rr_target, trade_direction, anchor_policy,
                decision_time_utc, order_eligible_utc, processing_delay_sec,
                effective_flatten_utc, sizing_ref_price, modeled_entry_fill, modeled_sl_price,
                sl_ticks, modeled_fill_to_stop_ticks, one_c_modeled_risk_dollars, qty,
                initial_modeled_risk_dollars, net_pnl_dollars, net_r_deployed,
                outcome_status, exit_reason, ambiguous_1m_bar, created_at_utc
            )
            VALUES
                ('camp_bt7h_oos_2027q1', 'run_hi', 'opp_live', 'evt_1', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'topstepx', TRUE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, 9999999999),
                ('camp_bt7h_oos_2027q1', 'run_hi', 'opp_prof', 'evt_2', 'CHAMPION_PURE_135M', 'policy_sha',
                 'other_profile', 'topstepx', FALSE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, 9999999999),
                ('camp_bt7h_oos_2027q1', 'run_hi', 'opp_sha', 'evt_3', 'CHAMPION_PURE_135M', 'other_sha',
                 'topstep_50k', 'topstepx', FALSE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, 9999999999),
                ('camp_bt7h_oos_2027q1', 'run_hi', 'opp_prov', 'evt_4', 'CHAMPION_PURE_135M', 'policy_sha',
                 'topstep_50k', 'other', FALSE, 'CON.F.US.MES.H27', '135m', 'native', 'MES', '135m',
                 2.0, 'LONG', 'WICK', ?, ?, 0, ?, 6000.0, 6000.0, 5995.0, 20, 20, 250.0, 1, 250.0,
                 50.0, 1.0, 'FILLED', 'TARGET', FALSE, 9999999999)
            """,
            [ts, ts, ts + 3600, ts, ts, ts + 3600, ts, ts, ts + 3600, ts, ts, ts + 3600],
        )
    finally:
        conn.close()

    progress = ma.compute_clean_oos_progress(cfg.duckdb_path)
    assert progress is not None
    assert progress.n_groups == 30
    assert progress.wins == 15
    assert progress.losses == 15


def test_missing_action_outcomes_dedup_cols_fails_closed_schema_degraded(tmp_path: Path) -> None:
    """Contract: action_outcomes lacking run_id/created_at_utc fails closed with SCHEMA_DEGRADED and 0 alerts.
    Defect caught: Non-deduplicated fallback SQL double-counting duplicate rows to fire spurious milestone alerts.
    """
    cfg = _make_cfg(tmp_path)
    outcomes = _build_clean_outcomes(30, start_day=date(2027, 1, 5), day_step=2, wins_count=15)
    _seed_campaign_duckdb(cfg, outcomes=outcomes)

    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        conn.execute("DROP TABLE action_outcomes")
        conn.execute(
            """
            CREATE TABLE action_outcomes (
                campaign_id VARCHAR NOT NULL,
                opportunity_id VARCHAR NOT NULL,
                policy_id VARCHAR NOT NULL,
                provider VARCHAR NOT NULL,
                live_mode BOOLEAN NOT NULL,
                decision_time_utc BIGINT NOT NULL,
                outcome_status VARCHAR NOT NULL,
                net_pnl_dollars DOUBLE
            )
            """
        )
        ts = int(datetime(2027, 1, 5, 10, 0, tzinfo=NY_TZ).timestamp())
        for dup in range(35):
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'same_opp', 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED', 50.0)",
                [ts + dup * 86400],
            )
    finally:
        conn.close()

    progress = ma.compute_clean_oos_progress(cfg.duckdb_path)
    assert progress is not None
    assert progress.schema_degraded is True
    assert progress.n_groups == 0
    assert progress.wins == 0
    assert progress.losses == 0

    tg_calls: list[str] = []
    res = evaluate_and_dispatch_milestone_alerts(
        cfg,
        env={"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "123"},
        telegram_sender=lambda _t, _c, txt, _u: (
            tg_calls.append(txt) or ChannelDispatchOutcome("telegram", "SENT", "ok")
        ),
        toast_sender=lambda *_a: ChannelDispatchOutcome("windows_toast", "SENT", "ok"),
    )
    assert res.status == "SCHEMA_DEGRADED"
    assert res.triggered_milestones == ()
    assert tg_calls == []
    assert not (cfg.ops_dir / "milestone_alerts_sent.json").exists()


def test_v3_multi_campaign_causal_15m_rollover_scoping(tmp_path: Path) -> None:
    """Contract: v3 progress scopes rollovers strictly to campaign.root_symbols, timeframe='15m', source_kind='native',
    ledger_available_at_utc <= capture_horizon_utc, latest revision_seq, and COUNT(DISTINCT (root_symbol, old, new)).
    Defect caught: Counting 1m rollovers, FX rollovers inside FUT campaign, or future-dated ledger revisions.
    """
    from research.eval.campaign import build_v3_fut_campaign, build_v3_fx_campaign
    from research.features.policies import (
        POLICY_ID_CHAMPION_V3_FUT,
        POLICY_ID_CHAMPION_V3_FX,
        build_v3_policy_records,
    )

    cfg = _make_cfg(tmp_path)
    policies = {p.policy_id: p for p in build_v3_policy_records(now_utc=1798761600)}
    fut_camp = build_v3_fut_campaign(
        data_manifest_sha256="manifest_sha",
        champion_policy_sha256=policies[POLICY_ID_CHAMPION_V3_FUT].policy_spec_sha256,
        activated_at_utc=1798761600,
        now_utc=1798761600,
    )
    fx_camp = build_v3_fx_campaign(
        data_manifest_sha256="manifest_sha",
        champion_policy_sha256=policies[POLICY_ID_CHAMPION_V3_FX].policy_spec_sha256,
        activated_at_utc=1798761600,
        now_utc=1798761600,
    )
    cfg.catalog_dir.mkdir(parents=True, exist_ok=True)
    conn = open_catalog(cfg.duckdb_path, read_only=False)
    try:
        ensure_archive_schema(conn)
        for camp in (fut_camp, fx_camp):
            d = camp.to_catalog_dict()
            conn.execute(
                """
                INSERT INTO evaluation_campaigns (
                    campaign_id, campaign_name, status, profile_id, data_manifest_sha256,
                    schema_version, champion_policy_id, champion_policy_sha256,
                    challenger_policy_ids_json, excluded_windows_json,
                    eligibility_policy_json, eligibility_policy_sha256,
                    wr_representation, retention_denominator_selector, paired_block_unit_selector,
                    mandatory_completeness_check, policy_complete, frozen_at_utc, created_at_utc,
                    provider, live_mode, source_kind, archive_timeframe, root_symbols_json,
                    activated_at_utc, campaign_end_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    d["campaign_id"], d["campaign_name"], d["status"], d["profile_id"],
                    d["data_manifest_sha256"], d["schema_version"], d["champion_policy_id"],
                    d["champion_policy_sha256"], d["challenger_policy_ids_json"],
                    d["excluded_windows_json"], d["eligibility_policy_json"],
                    d["eligibility_policy_sha256"], d["wr_representation"],
                    d["retention_denominator_selector"], d["paired_block_unit_selector"],
                    d["mandatory_completeness_check"], d["policy_complete"],
                    d["frozen_at_utc"], d["created_at_utc"], d["provider"], d["live_mode"],
                    d["source_kind"], d["archive_timeframe"], d["root_symbols_json"],
                    d["activated_at_utc"], d["campaign_end_utc"],
                ],
            )
        r_ts = int(datetime(2027, 3, 12, 12, 0, tzinfo=UTC).timestamp())
        conn.execute(
            """
            INSERT INTO contract_rollover_ledger (
                provider, live_mode, root_symbol, timeframe, source_kind, roll_seq, revision_seq,
                old_contract_id, new_contract_id, roll_decision_utc, ledger_available_at_utc,
                roll_status, missing_overlap_policy, policy_version, pre_roll_buffer_sec, reason
            )
            VALUES
                -- Valid FUT 15m roll (duplicated under roll_seq 2 -> distinct count must be 1)
                ('topstepx', FALSE, 'MES', '15m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'ok'),
                ('topstepx', FALSE, 'MES', '15m', 'native', 2, 1, 'H27', 'M27', ?, ?, 'COMPLETED', 'INELIGIBLE', 'v1', 86400, 'dup'),
                -- Invalid timeframe '1m' (must be excluded)
                ('topstepx', FALSE, 'MNQ', '1m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'wrong_tf'),
                -- Future ledger_available_at_utc (must be excluded at cutoff r_ts + 3600)
                ('topstepx', FALSE, 'MYM', '15m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'future'),
                -- Valid FX 15m roll (must count ONLY for FX campaign)
                ('topstepx', FALSE, '6E', '15m', 'native', 1, 1, 'H27', 'M27', ?, ?, 'COMMITTED', 'INELIGIBLE', 'v1', 86400, 'fx')
            """,
            [
                r_ts, r_ts + 60,
                r_ts, r_ts + 60,
                r_ts, r_ts + 60,
                r_ts, r_ts + 86400,
                r_ts, r_ts + 60,
            ],
        )
    finally:
        conn.close()

    progs = {p.campaign_id: p for p in ma.compute_all_v3_campaign_progress(cfg.duckdb_path, observation_cutoff_utc=r_ts + 3600)}
    assert progs[fut_camp.campaign_id].rolls_completed == 1
    assert progs[fx_camp.campaign_id].rolls_completed == 1
