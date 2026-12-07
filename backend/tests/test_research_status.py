"""Value-first tests for WP4 GET /api/research/status and ResearchStatusService."""

from __future__ import annotations

import asyncio
import json
import os
import threading
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

if os.name == "nt":
    import msvcrt
else:
    import fcntl

import duckdb
import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.main import create_app
from app.services import research_service as rs_mod

NY_TZ = ZoneInfo("America/New_York")
TEST_PASSWORD = "research-status-password-123"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)


@asynccontextmanager
async def _authed_client(settings: Settings):
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(settings=settings, http_client=upstream, telegram_http_client=tg_client)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                yield app, client
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def _login(client: httpx.AsyncClient) -> None:
    resp = await client.post("/api/auth/login", json={"password": TEST_PASSWORD})
    assert resp.status_code == 200


def _seed_full_warehouse(
    wh_dir: Path,
    *,
    clean_count: int = 32,
    include_oct_dec_count: int = 40,
    cusum_outcome: str | None = None,
    gdrive_state: str = "LOCAL_EXPORT_READY",
) -> Path:
    (wh_dir / "catalog").mkdir(parents=True, exist_ok=True)
    (wh_dir / "manifests").mkdir(parents=True, exist_ok=True)
    (wh_dir / "ops" / "daily_receipts").mkdir(parents=True, exist_ok=True)

    duckdb_path = wh_dir / "catalog" / "warehouse.duckdb"
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute(
            """
            CREATE TABLE archive_generations (
                generation_id VARCHAR PRIMARY KEY,
                created_at_utc BIGINT NOT NULL,
                is_active BOOLEAN NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO archive_generations VALUES ('gen_20270201T140000Z_0005', 1801490400, TRUE)"
        )
        conn.execute(
            """
            CREATE TABLE evaluation_campaigns (
                campaign_id VARCHAR PRIMARY KEY,
                campaign_name VARCHAR NOT NULL,
                status VARCHAR NOT NULL,
                champion_policy_id VARCHAR NOT NULL,
                eligibility_policy_sha256 VARCHAR NOT NULL,
                excluded_windows_json VARCHAR NOT NULL,
                frozen_at_utc BIGINT,
                created_at_utc BIGINT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO evaluation_campaigns VALUES (
                'camp_bt7h_oos_2027q1',
                'BT_7H Clean OOS Shadow Campaign 2027 Q1',
                'FROZEN',
                'CHAMPION_PURE_135M',
                'elig_sha_1234',
                '["INSPECTED_OCT_DEC_2026"]',
                1798761600,
                1798761600
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE policy_definitions (
                policy_id VARCHAR PRIMARY KEY,
                policy_version VARCHAR NOT NULL,
                policy_status VARCHAR NOT NULL,
                is_executable BOOLEAN NOT NULL,
                spec_completeness_status VARCHAR NOT NULL,
                mgc_role VARCHAR NOT NULL,
                incompleteness_reason VARCHAR,
                updated_at_utc BIGINT NOT NULL
            )
            """
        )
        conn.executemany(
            "INSERT INTO policy_definitions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    "CHAMPION_PURE_135M",
                    "1.0.0",
                    "ENABLED",
                    True,
                    "COMPLETE",
                    "DESCRIPTIVE_NON_EXECUTABLE",
                    None,
                    1798761600,
                ),
                (
                    "CHAMPION_ADAPT_TF",
                    "1.0.0",
                    "ENABLED",
                    True,
                    "COMPLETE",
                    "DESCRIPTIVE_NON_EXECUTABLE",
                    None,
                    1798761600,
                ),
                (
                    "CHALLENGER_C3_BAR45_IDX",
                    "1.0.0",
                    "ENABLED",
                    True,
                    "COMPLETE",
                    "DESCRIPTIVE_NON_EXECUTABLE",
                    None,
                    1798761600,
                ),
                (
                    "CHALLENGER_C3_BAR45_4ROOT",
                    "1.0.0",
                    "DISABLED",
                    False,
                    "INCOMPLETE_POLICY_SPEC",
                    "EXECUTABLE_UNSPECIFIED",
                    "INCOMPLETE_POLICY_SPEC: missing portfolio_rules.mgc_slot_concurrency",
                    1798761600,
                ),
            ],
        )
        conn.execute(
            """
            CREATE TABLE strategy_registry (
                registry_entry_id VARCHAR PRIMARY KEY,
                campaign_id VARCHAR NOT NULL,
                policy_id VARCHAR NOT NULL,
                state VARCHAR NOT NULL,
                transition_reason VARCHAR NOT NULL,
                updated_at_utc BIGINT NOT NULL
            )
            """
        )
        conn.executemany(
            "INSERT INTO strategy_registry VALUES (?, ?, ?, ?, ?, ?)",
            [
                (
                    "reg_1",
                    "camp_bt7h_oos_2027q1",
                    "CHAMPION_ADAPT_TF",
                    "EVALUATING",
                    "Frozen in EVALUATING",
                    1798761600,
                ),
                (
                    "reg_2",
                    "camp_bt7h_oos_2027q1",
                    "CHALLENGER_C3_BAR45_IDX",
                    "EVALUATING",
                    "Frozen in EVALUATING",
                    1798761600,
                ),
            ],
        )
        conn.execute(
            """
            CREATE TABLE action_outcomes (
                campaign_id VARCHAR NOT NULL,
                run_id VARCHAR NOT NULL,
                opportunity_id VARCHAR NOT NULL,
                policy_id VARCHAR NOT NULL,
                provider VARCHAR NOT NULL,
                live_mode BOOLEAN NOT NULL,
                decision_time_utc BIGINT NOT NULL,
                outcome_status VARCHAR NOT NULL,
                net_pnl_dollars DOUBLE,
                created_at_utc BIGINT NOT NULL
            )
            """
        )
        # Oct-Dec 2026 rows that must be permanently excluded
        for i in range(include_oct_dec_count):
            d = date(2026, 10, 2) + timedelta(days=i * 2)
            ts = int(datetime(d.year, d.month, d.day, 10, 0, tzinfo=NY_TZ).timestamp())
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'run_1', ?, 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED', 200.0, ?)",
                [f"oct_dec_{i}", ts, ts],
            )
        # Clean 2027+ rows
        for i in range(clean_count):
            d = date(2027, 1, 5) + timedelta(days=i * 2)
            ts = int(datetime(d.year, d.month, d.day, 10, 0, tzinfo=NY_TZ).timestamp())
            pnl = 250.0 if i % 2 == 0 else -125.0
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'run_1', ?, 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED', ?, ?)",
                [f"clean_{i}", ts, pnl, ts],
            )

        conn.execute(
            """
            CREATE TABLE contract_rollover_ledger (
                provider VARCHAR NOT NULL,
                live_mode BOOLEAN NOT NULL,
                root_symbol VARCHAR NOT NULL,
                timeframe VARCHAR NOT NULL,
                source_kind VARCHAR NOT NULL,
                roll_seq INTEGER NOT NULL,
                revision_seq INTEGER NOT NULL,
                roll_decision_utc BIGINT NOT NULL,
                roll_status VARCHAR NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES "
            "('topstepx', FALSE, 'MES', '1m', 'native', 1, 1, ?, 'COMPLETED')",
            [int(datetime(2026, 12, 14, 15, 0, tzinfo=UTC).timestamp())],
        )
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES "
            "('topstepx', FALSE, 'MES', '1m', 'native', 2, 1, ?, 'COMPLETED')",
            [int(datetime(2027, 3, 12, 15, 0, tzinfo=UTC).timestamp())],
        )
        # Superseded rollover (rev 1 COMMITTED -> rev 2 INELIGIBLE) must NOT count
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES "
            "('topstepx', FALSE, 'MNQ', '1m', 'native', 3, 1, ?, 'COMMITTED'), "
            "('topstepx', FALSE, 'MNQ', '1m', 'native', 3, 2, ?, 'INELIGIBLE')",
            [
                int(datetime(2027, 4, 1, 15, 0, tzinfo=UTC).timestamp()),
                int(datetime(2027, 4, 1, 15, 0, tzinfo=UTC).timestamp()),
            ],
        )

        conn.execute(
            """
            CREATE TABLE evaluation_runs (
                eval_run_id VARCHAR PRIMARY KEY,
                campaign_id VARCHAR NOT NULL,
                run_kind VARCHAR NOT NULL,
                champion_policy_id VARCHAR NOT NULL,
                challenger_policy_id VARCHAR,
                outcome_status VARCHAR NOT NULL,
                n_groups INTEGER NOT NULL,
                pbo_value DOUBLE,
                pbo_status VARCHAR NOT NULL,
                psi_value DOUBLE,
                psi_status VARCHAR NOT NULL,
                summary_json VARCHAR NOT NULL,
                created_at_utc BIGINT NOT NULL
            )
            """
        )
        v09_summary = json.dumps(
            {
                "claim_id": "v09_champion_pure_135m_oct_dec_2026",
                "provenance_label": "PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION",
                "blocks_fresh_shadow_capture": False,
                "legacy_filled": 23,
                "legacy_net_pnl": 2778.0,
                "active_filled": 24,
                "active_net_pnl": 2951.56,
                "cutoff_divergence_count": 8,
                "mismatch_reasons": ["Legacy filled count 23 != expected 20"],
            }
        )
        conn.execute(
            """
            INSERT INTO evaluation_runs VALUES (
                'erun_v09_1', 'camp_bt7h_oos_2027q1', 'V09_HISTORICAL_REPLAY',
                'CHAMPION_PURE_135M', NULL, 'NOT_REPRODUCED', 0,
                NULL, 'NOT_ESTIMABLE', NULL, 'NOT_ESTIMABLE', ?, 1796640000
            )
            """,
            [v09_summary],
        )
        if cusum_outcome is not None:
            csum_summary = json.dumps(
                {
                    "status": cusum_outcome,
                    "k_allowance": 0.5,
                    "h_threshold": 3.45,
                    "first_alert_index": 58 if cusum_outcome.startswith("DRIFT") else None,
                    "max_c_pos": 0.8,
                    "max_c_neg": 3.9 if cusum_outcome.startswith("DRIFT") else 1.1,
                    "auto_mutate_strategy": False,
                    "requires_owner_review": True,
                }
            )
            conn.execute(
                """
                INSERT INTO evaluation_runs VALUES (
                    'erun_s05_1', 'camp_bt7h_oos_2027q1', 'S05_CUSUM_MONITOR',
                    'CHAMPION_PURE_135M', NULL, ?, ?,
                    NULL, 'NOT_ESTIMABLE', NULL, 'NOT_ESTIMABLE', ?, 1805000000
                )
                """,
                [cusum_outcome, clean_count, csum_summary],
            )
    finally:
        conn.close()

    (wh_dir / "CURRENT.json").write_text(
        json.dumps(
            {
                "generation_id": "gen_20270201T140000Z_0005",
                "updated_at_utc": 1801490400,
            }
        ),
        encoding="utf-8",
    )
    (wh_dir / "ops" / "daily_receipts" / "daily_20270201T140000Z_abc12345.json").write_text(
        json.dumps(
            {
                "status": "COMPLETED",
                "finished_at_utc": 1801490455,
                "peak_rss_bytes": 160 * 1024 * 1024,
                "mirror": {
                    "status": "MIRRORED",
                    "metadata": {
                        "mirrored_generation_id": "gen_20270201T140000Z_0005",
                        "verified_files": 12,
                        "retained_generations": ["gen_0004", "gen_20270201T140000Z_0005"],
                        "topology_class": "LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN",
                    },
                },
                "gdrive_export": {
                    "status": gdrive_state,
                    "metadata": {"off_device_protected": gdrive_state == "REMOTE_CONFIRMED"},
                },
            }
        ),
        encoding="utf-8",
    )
    (wh_dir / "manifests" / "offdevice_backup_state.json").write_text(
        json.dumps(
            {
                "exports": {
                    "gen_20270201T140000Z_0005": {
                        "generation_id": "gen_20270201T140000Z_0005",
                        "state": gdrive_state,
                        "off_device_protected": gdrive_state == "REMOTE_CONFIRMED",
                    }
                },
                "last_remote_confirmed": {
                    "generation_id": "gen_0004",
                    "state": "REMOTE_CONFIRMED",
                    "off_device_protected": True,
                    "confirmed_at_utc": 1801400000,
                },
            }
        ),
        encoding="utf-8",
    )
    (wh_dir / "ops" / "milestone_alerts_sent.json").write_text(
        json.dumps(
            {
                "schema_version": "bt7h.ops.milestone_alerts_sent.v1",
                "campaigns": {
                    "camp_bt7h_oos_2027q1": {
                        "S01_READY": {
                            "milestone": "S01_READY",
                            "sent_at_utc": 1801490500,
                            "channels": {
                                "telegram": {"status": "SENT"},
                                "windows_toast": {"status": "SENT"},
                            },
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return duckdb_path


async def test_research_status_requires_auth(tmp_path: Path) -> None:
    """Contract: Unauthenticated callers to GET /api/research/status get 401 without metadata.
    Defect caught: Exposing internal ML/research warehouse status without caller session auth.
    """
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=tmp_path / "warehouse",
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        resp = await client.get("/api/research/status")
        assert resp.status_code == 401
        assert "camp_bt7h" not in resp.text
        assert "warehouse_status" not in resp.text


async def test_research_status_missing_and_lock_busy_graceful(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Missing warehouse or DuckDB lock returns HTTP 200 with redacted errors.
    Defect caught: Raising HTTP 500 or leaking secrets when DuckDB is absent or locked.
    """
    wh_dir = tmp_path / "missing_wh"
    secret_tok = "112233:SECRET_TG_TOKEN_VALUE"
    secret_key = "TOPSTEP_SECRET_API_KEY_999"
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
        telegram_bot_token=secret_tok,
        topstepx_api_key=secret_key,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        resp_missing = await client.get("/api/research/status")
        assert resp_missing.status_code == 200
        body_missing = resp_missing.json()
        assert body_missing["heartbeat"]["warehouse_status"] == "NOT_FOUND"
        assert body_missing["evaluations"]["auto_mutate_strategy"] is False
        assert secret_tok not in resp_missing.text
        assert secret_key not in resp_missing.text

        # Now create warehouse.duckdb file and simulate DuckDB writer lock error containing secrets
        (wh_dir / "catalog").mkdir(parents=True, exist_ok=True)
        (wh_dir / "catalog" / "warehouse.duckdb").write_bytes(b"locked")

        class FakeDuckDb:
            @staticmethod
            def connect(*_args: Any, **_kwargs: Any) -> Any:
                raise duckdb.IOException(
                    "IO Error: Conflicting lock is held in python.exe "
                    f"token={secret_tok} apiKey={secret_key}"
                )

        monkeypatch.setattr(rs_mod, "_duckdb_mod", FakeDuckDb)
        resp_busy = await client.get("/api/research/status")
        assert resp_busy.status_code == 200
        body_busy = resp_busy.json()
        assert body_busy["heartbeat"]["warehouse_status"] == "LOCK_BUSY"
        assert body_busy["evaluations"]["wp5b_cusum"]["auto_mutate_strategy"] is False
        assert secret_tok not in resp_busy.text
        assert secret_key not in resp_busy.text


async def test_research_status_full_warehouse_payload_and_inspected_exclusion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: GET /api/research/status reads read_only=True and excludes INSPECTED_OCT_DEC_2026.
    Defect caught: Writable DuckDB open, counting Oct-Dec 2026 rows, or hiding barred policy.
    """
    wh_dir = tmp_path / "full_wh"
    _seed_full_warehouse(wh_dir, clean_count=32, include_oct_dec_count=40)

    connect_calls: list[bool] = []
    real_duckdb = duckdb

    class SpyDuckDb:
        @staticmethod
        def connect(path: str, *, read_only: bool = False, **kwargs: Any) -> Any:
            connect_calls.append(read_only)
            return real_duckdb.connect(path, read_only=read_only, **kwargs)

    monkeypatch.setattr(rs_mod, "_duckdb_mod", SpyDuckDb)

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=20.0,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        resp = await client.get("/api/research/status")
        assert resp.status_code == 200
        assert connect_calls == [True]

        data = resp.json()
        assert data["heartbeat"]["warehouse_status"] == "OK"
        assert data["heartbeat"]["active_generation_id"] == "gen_20270201T140000Z_0005"
        assert data["heartbeat"]["storage_tiers"]["e_mirror"]["status"] == "MIRRORED"
        assert data["heartbeat"]["storage_tiers"]["gdrive"]["status"] == "LOCAL_EXPORT_READY"
        assert data["heartbeat"]["storage_tiers"]["gdrive"]["off_device_protected"] is False

        camp = data["campaign"]
        assert camp["campaign_id"] == "camp_bt7h_oos_2027q1"
        assert camp["n_groups"] == 32
        assert camp["excluded_oct_dec_2026_count"] == 40
        assert camp["rolls_completed"] == 1
        assert camp["milestones_ready"]["S01_READY"] is True
        assert camp["milestones_ready"]["WP5B_READY"] is False
        assert "S01_READY" in camp["milestone_alerts_sent"]

        policies_by_id = {p["policy_id"]: p for p in data["policies"]}
        assert policies_by_id["CHAMPION_PURE_135M"]["state"] == "ACTIVE"
        assert policies_by_id["CHAMPION_ADAPT_TF"]["state"] == "EVALUATING"
        assert policies_by_id["CHALLENGER_C3_BAR45_4ROOT"]["barred"] is True
        assert (
            policies_by_id["CHALLENGER_C3_BAR45_4ROOT"]["spec_completeness_status"]
            == "INCOMPLETE_POLICY_SPEC"
        )

        evals = data["evaluations"]
        assert evals["v09_replay"]["outcome_status"] == "NOT_REPRODUCED"
        assert evals["rolling_20_25"]["sample_size"] == 25
        assert evals["rolling_20_25"]["auto_mutate_strategy"] is False
        assert evals["wp5b_cusum"]["status"] == "DATA_GATED"
        assert evals["wp5b_cusum"]["auto_mutate_strategy"] is False
        assert evals["auto_mutate_strategy"] is False


async def test_research_status_ttl_cache_avoids_reopen(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Repeated GET /api/research/status calls within TTL avoid reopening DuckDB.
    Defect caught: Opening DuckDB on every request and contending with 21:00 VN writer lock.
    """
    wh_dir = tmp_path / "cached_wh"
    _seed_full_warehouse(
        wh_dir,
        clean_count=65,
        include_oct_dec_count=10,
        cusum_outcome="DRIFT_ALERT_NEGATIVE",
    )

    open_count = 0
    real_duckdb = duckdb

    class CountingDuckDb:
        @staticmethod
        def connect(path: str, *, read_only: bool = False, **kwargs: Any) -> Any:
            nonlocal open_count
            open_count += 1
            return real_duckdb.connect(path, read_only=read_only, **kwargs)

    monkeypatch.setattr(rs_mod, "_duckdb_mod", CountingDuckDb)

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=20.0,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        responses = await asyncio.gather(*(client.get("/api/research/status") for _ in range(5)))
        for r in responses:
            assert r.status_code == 200
            assert r.json()["evaluations"]["wp5b_cusum"]["status"] == "DRIFT_ALERT"
            assert r.json()["evaluations"]["wp5b_cusum"]["auto_mutate_strategy"] is False
        assert open_count == 1

        # Explicit refresh=true bypasses cache
        r_refresh = await client.get("/api/research/status?refresh=true")
        assert r_refresh.status_code == 200
        assert open_count == 2


async def test_cusum_pending_run_v09_beyond_limit_and_summary_redaction(
    tmp_path: Path,
) -> None:
    """Contract: n_groups>=60 without S05 returns PENDING_RUN, V09 is found past 20 newer runs,
    rolling 20/25 checks windows independently, and summary_json strips unknown/secret keys.
    Defect caught: False IN_CONTROL without S05, V09 dropped past LIMIT 20, or secret leak.
    """
    wh_dir = tmp_path / "adv_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=62, include_oct_dec_count=5)

    secret_val = "987654:LEAKED_EVAL_SUMMARY_SECRET"
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        # Add Sep 2026 row (must be excluded from clean OOS) and FILLED_CLOSED row (must count)
        sep_ts = int(datetime(2026, 9, 10, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            "INSERT INTO action_outcomes VALUES "
            "('camp_bt7h_oos_2027q1', 'run_1', 'sep_old', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, ?, 'FILLED_CLOSED', 500.0, ?)",
            [sep_ts, sep_ts],
        )
        # Replace clean outcomes: 37x +50, 5x +1000, 12x -100, 8x +30 (62 total)
        conn.execute("DELETE FROM action_outcomes WHERE opportunity_id LIKE 'clean_%'")
        pnls = [50.0] * 37 + [1000.0] * 5 + [-100.0] * 12 + [30.0] * 8
        for idx, pnl in enumerate(pnls):
            d = date(2027, 1, 5) + timedelta(days=idx)
            ts = int(datetime(d.year, d.month, d.day, 10, 0, tzinfo=NY_TZ).timestamp())
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'run_1', ?, 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED_CLOSED', ?, ?)",
                [f"trade_{idx:03d}", ts, pnl, ts],
            )

        # Inject 25 newer evaluation runs pushing V09 beyond LIMIT 20, plus secret in summary_json
        for idx in range(25):
            bad_sum = json.dumps(
                {
                    "status": "OK",
                    "auto_mutate_strategy": True,
                    "reasons": [f"note token={secret_val}"],
                    "telegram_bot_token": secret_val,
                    "secret_blob": secret_val,
                }
            )
            conn.execute(
                """
                INSERT INTO evaluation_runs VALUES (
                    ?, 'camp_bt7h_oos_2027q1', 'S01_DECISION',
                    'CHAMPION_PURE_135M', 'CHALLENGER_C3_BAR45_IDX', 'REJECTED', 62,
                    NULL, 'NOT_ESTIMABLE', NULL, 'NOT_ESTIMABLE', ?, ?
                )
                """,
                [f"erun_s01_{idx:02d}", bad_sum, 1806000000 + idx],
            )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
        telegram_bot_token=secret_val,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        resp = await client.get("/api/research/status")
        assert resp.status_code == 200
        assert secret_val not in resp.text

        data = resp.json()
        assert data["campaign"]["n_groups"] == 62
        assert data["evaluations"]["v09_replay"] is not None
        assert data["evaluations"]["v09_replay"]["outcome_status"] == "NOT_REPRODUCED"
        assert data["evaluations"]["wp5b_cusum"]["status"] == "DATA_GATED"
        assert data["evaluations"]["wp5b_cusum"]["detail_status"] == "PENDING_RUN"
        assert data["evaluations"]["wp5b_cusum"]["auto_mutate_strategy"] is False

        rolling = data["evaluations"]["rolling_20_25"]
        assert rolling["window_25"]["rolling_net_pnl_dollars"] > 0.0
        assert rolling["window_25"]["status"] == "OK"
        assert rolling["window_20"]["rolling_net_pnl_dollars"] < 0.0
        assert rolling["window_20"]["status"] == "DESCRIPTIVE_WARNING"
        assert rolling["status"] == "DESCRIPTIVE_WARNING"

        for run in data["evaluations"]["latest_runs"]:
            assert "telegram_bot_token" not in run["summary"]
            assert "secret_blob" not in run["summary"]
            assert run["summary"].get("auto_mutate_strategy") is False


async def test_non_finite_receipt_stale_export_and_consecutive_lock_busy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Non-finite JSON (1e309) never 500s, unexported active generation reports
    STALE_EXPORT, and consecutive LOCK_BUSY refreshes preserve last OK snapshot.
    Defect caught: OverflowError on 1e309, false REMOTE_CONFIRMED on stale export, or
    losing last OK snapshot on 2nd LOCK_BUSY.
    """
    wh_dir = tmp_path / "stale_wh"
    _seed_full_warehouse(wh_dir, clean_count=32, include_oct_dec_count=5)

    # Write non-finite 1e309 in receipt and make CURRENT.json point to unexported gen_0006
    (wh_dir / "CURRENT.json").write_text(
        json.dumps({"generation_id": "gen_20270210T140000Z_0006", "updated_at_utc": 1802000000}),
        encoding="utf-8",
    )
    conn = duckdb.connect(str(wh_dir / "catalog" / "warehouse.duckdb"), read_only=False)
    try:
        conn.execute("UPDATE archive_generations SET is_active = FALSE")
        conn.execute(
            "INSERT INTO archive_generations VALUES ('gen_20270210T140000Z_0006', 1802000000, TRUE)"
        )
    finally:
        conn.close()

    (wh_dir / "ops" / "daily_receipts" / "daily_20270210T140000Z_badnum.json").write_text(
        '{"status": "COMPLETED", "finished_at_utc": 1e309, "peak_rss_bytes": 1e309, '
        '"local_sync": {"metadata": {"generation_id": "gen_20270210T140000Z_0006"}}, '
        '"gdrive_export": {"status": "SKIPPED_UNCONFIGURED"}}',
        encoding="utf-8",
    )

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        r1 = await client.get("/api/research/status")
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["heartbeat"]["warehouse_status"] == "OK"
        assert d1["heartbeat"]["peak_rss_mb"] is None
        assert d1["heartbeat"]["storage_tiers"]["gdrive"]["status"] == "STALE_EXPORT"
        assert d1["heartbeat"]["storage_tiers"]["gdrive"]["off_device_protected"] is False
        assert (
            d1["heartbeat"]["storage_tiers"]["gdrive"]["exported_generation_id"]
            == "gen_20270201T140000Z_0005"
        )

        # Simulate two consecutive LOCK_BUSY refreshes -> last OK campaign/policies preserved
        class BusyDuckDb:
            @staticmethod
            def connect(*_args: Any, **_kwargs: Any) -> Any:
                raise duckdb.IOException("IO Error: Conflicting lock is held")

        monkeypatch.setattr(rs_mod, "_duckdb_mod", BusyDuckDb)
        r_busy_1 = await client.get("/api/research/status")
        r_busy_2 = await client.get("/api/research/status")
        for r_busy in (r_busy_1, r_busy_2):
            assert r_busy.status_code == 200
            db = r_busy.json()
            assert db["heartbeat"]["warehouse_status"] == "LOCK_BUSY"
            assert db["heartbeat"]["stale_cache"] is True
            assert db["campaign"]["campaign_id"] == "camp_bt7h_oos_2027q1"
            assert db["campaign"]["n_groups"] == 32
            assert len(db["policies"]) == 4


async def test_held_warehouse_lock_returns_lock_busy_without_calling_duckdb_connect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Held warehouse.lock yields LOCK_BUSY without calling duckdb.connect.
    Defect caught: Calling duckdb.connect on a writer-locked warehouse instead of OS lock.
    """
    wh_dir = tmp_path / "locked_wh"
    _seed_full_warehouse(wh_dir, clean_count=32, include_oct_dec_count=5)
    lock_dir = wh_dir / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock_file = lock_dir / "warehouse.lock"
    lock_file.write_bytes(b"\n")

    connect_calls = 0

    class ForbiddenDuckDb:
        @staticmethod
        def connect(*_args: Any, **_kwargs: Any) -> Any:
            nonlocal connect_calls
            connect_calls += 1
            raise AssertionError("duckdb.connect must not be called while warehouse.lock is held")

    monkeypatch.setattr(rs_mod, "_duckdb_mod", ForbiddenDuckDb)

    fd = os.open(lock_file, os.O_RDWR)
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        if os.name == "nt":
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

        settings = Settings(
            app_password_hash=TEST_PASSWORD_HASH,
            data_dir=tmp_path / "data",
            bt7h_warehouse_dir=wh_dir,
            research_status_cache_ttl_sec=0.0,
            signalr_enabled=False,
            alert_scanner_enabled=False,
            alert_dispatcher_enabled=False,
        )
        async with _authed_client(settings) as (_app, client):
            await _login(client)
            resp = await client.get("/api/research/status")
            assert resp.status_code == 200
            assert resp.json()["heartbeat"]["warehouse_status"] == "LOCK_BUSY"
            assert connect_calls == 0
    finally:
        os.lseek(fd, 0, os.SEEK_SET)
        if os.name == "nt":
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


async def test_concurrent_async_refresh_coalesces_single_flight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Concurrent async get_status(force_refresh=True) calls coalesce single-flight.
    Defect caught: Spawning N worker threads on N simultaneous Refresh requests.
    """
    wh_dir = tmp_path / "singleflight_wh"
    _seed_full_warehouse(wh_dir, clean_count=32, include_oct_dec_count=5)
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=20.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    orig_extract = svc._extract_duckdb_rows
    extract_calls = 0

    def slow_extract(w_dir: Path, d_path: Path) -> dict[str, Any]:
        nonlocal extract_calls
        extract_calls += 1
        import time

        time.sleep(0.08)
        return orig_extract(w_dir, d_path)

    monkeypatch.setattr(svc, "_extract_duckdb_rows", slow_extract)
    results = await asyncio.gather(*(svc.get_status(force_refresh=True) for _ in range(8)))
    assert len(results) == 8
    assert extract_calls == 1
    assert all(r["campaign"]["n_groups"] == 32 for r in results)


async def test_nanosecond_timestamp_dedup_mode_isolation_and_recursive_redaction(
    tmp_path: Path,
) -> None:
    """Contract: Nanosecond timestamps never 500, duplicate opps dedup, live_mode=True rollovers
    stay isolated, and secrets inside campaign_name/excluded_windows/ledger are redacted.
    Defect caught: OverflowError on ns timestamps, double counting, or unredacted campaign metadata.
    """
    wh_dir = tmp_path / "edge_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=30, include_oct_dec_count=2)
    secret_tok = "888777:GLOBAL_PAYLOAD_SECRET"
    secret_key = "TOPSTEP_GLOBAL_KEY_SECRET"

    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute(
            "UPDATE evaluation_campaigns SET campaign_name = ?, excluded_windows_json = ?",
            [f"Camp {secret_tok}", json.dumps(["INSPECTED_OCT_DEC_2026", f"win_{secret_key}"])],
        )
        # Duplicate opp clean_00 in run_2 (newer loss) + nanosecond timestamp row
        ts0 = int(datetime(2027, 1, 5, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            "INSERT INTO action_outcomes VALUES "
            "('camp_bt7h_oos_2027q1', 'run_2', 'clean_0', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, ?, 'FILLED_CLOSED', -99.0, ?), "
            "('camp_bt7h_oos_2027q1', 'run_1', 'ns_bad', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, 1800000000000000000, 'FILLED', 10.0, ?)",
            [ts0, ts0 + 500, ts0],
        )
        # live_mode=True rollover must NOT count toward (topstepx, False) campaign
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES "
            "('topstepx', TRUE, 'ES', '1m', 'native', 9, 1, ?, 'COMMITTED')",
            [int(datetime(2027, 4, 5, 15, 0, tzinfo=UTC).timestamp())],
        )
    finally:
        conn.close()

    (wh_dir / "ops" / "milestone_alerts_sent.json").write_text(
        json.dumps(
            {
                "schema_version": "bt7h.ops.milestone_alerts_sent.v1",
                "campaigns": {
                    "camp_bt7h_oos_2027q1": {
                        f"S01_READY_{secret_tok}": {
                            "milestone": f"S01_READY_{secret_tok}",
                            "sent_at_utc": 1801490500,
                            "channels": {"telegram": {"status": "SENT"}},
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
        telegram_bot_token=secret_tok,
        topstepx_api_key=secret_key,
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
    )
    async with _authed_client(settings) as (_app, client):
        await _login(client)
        resp = await client.get("/api/research/status")
        assert resp.status_code == 200
        assert secret_tok not in resp.text
        assert secret_key not in resp.text
        data = resp.json()
        assert data["campaign"]["n_groups"] == 30
        assert data["campaign"]["wins"] == 14
        assert data["campaign"]["losses"] == 16
        assert data["campaign"]["rolls_completed"] == 1


async def test_single_flight_caller_cancellation_does_not_abort_sibling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Cancelling one caller awaiting a shared refresh never cancels sibling callers.
    Defect caught: Attaching single-flight refresh to first caller coroutine causing sibling cancel.
    """
    wh_dir = tmp_path / "shield_wh"
    _seed_full_warehouse(wh_dir, clean_count=30)
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=20.0,
    )
    svc = rs_mod.ResearchStatusService(settings)

    orig_extract = svc._extract_duckdb_rows
    started = threading.Event()
    release = threading.Event()
    extract_calls = 0

    def slow_extract(w_dir: Path, d_path: Path) -> dict[str, Any]:
        nonlocal extract_calls
        extract_calls += 1
        started.set()
        release.wait(timeout=2.0)
        return orig_extract(w_dir, d_path)

    monkeypatch.setattr(svc, "_extract_duckdb_rows", slow_extract)

    t1 = asyncio.create_task(svc.get_status(force_refresh=True))
    t2 = asyncio.create_task(svc.get_status(force_refresh=True))
    while not started.is_set():
        await asyncio.sleep(0.005)
    await asyncio.sleep(0.01)

    t1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t1

    release.set()
    res2 = await t2
    assert extract_calls == 1
    assert res2["campaign"]["n_groups"] == 30


async def test_zero_hold_warehouse_lock_probe_does_not_hold_lock_across_duckdb_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Zero-hold lock probe frees warehouse.lock before duckdb.connect or stops if held.
    Defect caught: Holding warehouse.lock across DuckDB open blocking writer locks or deadlock.
    """
    wh_dir = tmp_path / "probe_wh"
    _seed_full_warehouse(wh_dir, clean_count=30)
    lock_file = wh_dir / "locks" / "warehouse.lock"
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    lock_file.write_bytes(b"0")

    real_duckdb = duckdb
    connect_calls: list[bool] = []

    class ProbeCheckDuckDb:
        @staticmethod
        def connect(path: str, *, read_only: bool = False, **kwargs: Any) -> Any:
            connect_calls.append(read_only)
            fd = os.open(lock_file, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                if os.name == "nt":
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
            return real_duckdb.connect(path, read_only=read_only, **kwargs)

    monkeypatch.setattr(rs_mod, "_duckdb_mod", ProbeCheckDuckDb)
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    ok_res = await svc.get_status(force_refresh=True)
    assert ok_res["heartbeat"]["warehouse_status"] == "OK"
    assert connect_calls == [True]

    # When writer holds exclusive lock, probe returns LOCK_BUSY without calling duckdb.connect
    connect_calls.clear()
    writer_fd = os.open(lock_file, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if os.name == "nt":
            os.lseek(writer_fd, 0, os.SEEK_SET)
            msvcrt.locking(writer_fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(writer_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        busy_res = await svc.get_status(force_refresh=True)
        assert busy_res["heartbeat"]["warehouse_status"] == "LOCK_BUSY"
        assert connect_calls == []
    finally:
        if os.name == "nt":
            os.lseek(writer_fd, 0, os.SEEK_SET)
            msvcrt.locking(writer_fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(writer_fd, fcntl.LOCK_UN)
        os.close(writer_fd)


async def test_scope_derivation_ignores_inspected_oct_dec_and_filters_live_mode(
    tmp_path: Path,
) -> None:
    """Contract: Scope derivation skips INSPECTED_OCT_DEC_2026 and main query filters scope.
    Defect caught: Oct-Dec 2026 rows hijacking (provider, live_mode) or live rows leaking into sim.
    """
    wh_dir = tmp_path / "scope_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=30, include_oct_dec_count=0)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        oct_ts = int(datetime(2026, 11, 15, 10, 0, tzinfo=NY_TZ).timestamp())
        jan_ts = int(datetime(2027, 1, 20, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            "INSERT INTO action_outcomes VALUES "
            "('camp_bt7h_oos_2027q1', 'run_0', 'oct_other', 'CHAMPION_PURE_135M', "
            "'other', TRUE, ?, 'FILLED', 50.0, ?), "
            "('camp_bt7h_oos_2027q1', 'run_live', 'live_1', 'CHAMPION_PURE_135M', "
            "'topstepx', TRUE, ?, 'FILLED', 50.0, ?), "
            "('camp_bt7h_oos_2027q1', 'run_ns', 'ns_other', 'CHAMPION_PURE_135M', "
            "'other', TRUE, 1800000000000000000, 'FILLED', 50.0, 9999999999)",
            [oct_ts, oct_ts, jan_ts, jan_ts],
        )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    assert res["campaign"]["n_groups"] == 30
    assert res["campaign"]["rolls_completed"] == 1


async def test_rolling_20_25_orders_trades_by_exit_bar_utc_close_order(
    tmp_path: Path,
) -> None:
    """Contract: rolling_20_25 orders closed trades by COALESCE(exit_bar_utc, decision_time_utc).
    Defect caught: Ordering by decision_time_utc pushing a late-closing early entry out of 20/25.
    """
    wh_dir = tmp_path / "exit_order_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=0, include_oct_dec_count=0)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute("ALTER TABLE action_outcomes ADD COLUMN exit_bar_utc BIGINT")
        # Trade 0: earliest decision_time_utc, net_pnl = -100.0, but CLOSES LAST (feb 25)
        dec0 = int(datetime(2027, 1, 5, 10, 0, tzinfo=NY_TZ).timestamp())
        exit_last = int(datetime(2027, 2, 25, 15, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            "INSERT INTO action_outcomes VALUES "
            "('camp_bt7h_oos_2027q1', 'run_1', 'late_close', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, ?, 'FILLED_CLOSED', -100.0, ?, ?)",
            [dec0, dec0, exit_last],
        )
        # Trades 1..25: later decision times, all +50.0 wins, closing earlier than exit_last
        for i in range(1, 26):
            dec_i = int(datetime(2027, 1, 6, 10, 0, tzinfo=NY_TZ).timestamp()) + i * 86400
            exit_i = dec_i + 3600
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'run_1', ?, 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED_CLOSED', 50.0, ?, ?)",
                [f"win_{i}", dec_i, dec_i, exit_i],
            )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    rolling = res["evaluations"]["rolling_20_25"]
    # late_close (-100.0) closed last, so it MUST be in both rolling 20 and rolling 25 windows
    assert rolling["window_20"]["observed_trades"] == 20
    assert rolling["window_20"]["win_rate_pct"] == 95.0
    assert rolling["window_20"]["rolling_net_pnl_dollars"] == 850.0
    assert rolling["window_25"]["observed_trades"] == 25
    assert rolling["window_25"]["win_rate_pct"] == 96.0
    assert rolling["window_25"]["rolling_net_pnl_dollars"] == 1100.0
    assert rolling["net_pnl_dollars"] == 1100.0


async def test_missing_contract_rollover_ledger_marks_warehouse_degraded(
    tmp_path: Path,
) -> None:
    """Contract: Missing contract_rollover_ledger sets warehouse_status='DEGRADED'.
    Defect caught: Reporting OK when contract_rollover_ledger is missing and hiding roll gaps.
    """
    wh_dir = tmp_path / "missing_roll_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=30)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute("DROP TABLE contract_rollover_ledger")
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    assert res["heartbeat"]["warehouse_status"] == "DEGRADED"
    assert "contract_rollover_ledger" in (res["heartbeat"]["error"] or "")


async def test_stripped_contract_rollover_ledger_schema_fails_closed_degraded(
    tmp_path: Path,
) -> None:
    """Contract: contract_rollover_ledger lacking revision/scope columns fails closed (0/DEGRADED).
    Defect caught: Unsafe fallback SQL counting across providers/revisions on stripped schema.
    """
    wh_dir = tmp_path / "stripped_roll_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=30)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute("DROP TABLE contract_rollover_ledger")
        conn.execute(
            "CREATE TABLE contract_rollover_ledger ("
            "root_symbol VARCHAR, roll_seq INTEGER, "
            "roll_decision_utc BIGINT, roll_status VARCHAR)"
        )
        roll_ts = int(datetime(2027, 2, 10, 10, 0, tzinfo=UTC).timestamp())
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES ('MES', 1, ?, 'COMMITTED')",
            [roll_ts],
        )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    assert res["heartbeat"]["warehouse_status"] == "DEGRADED"
    assert res["campaign"]["rolls_completed"] == 0
    assert "contract_rollover_ledger" in (res["heartbeat"]["error"] or "")


async def test_pinned_scope_ignores_mismatched_profile_and_policy_spec_sha256(
    tmp_path: Path,
) -> None:
    """Contract: Scope pins to (topstepx, FALSE, profile_id, champion_policy_sha256).
    Defect caught: Newer live_mode=True or mismatched profile/policy_sha hijacking scope.
    """
    wh_dir = tmp_path / "pinned_scope_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=30, include_oct_dec_count=0)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute(
            "ALTER TABLE evaluation_campaigns "
            "ADD COLUMN profile_id VARCHAR DEFAULT 'topstep_50k'"
        )
        conn.execute(
            "ALTER TABLE evaluation_campaigns "
            "ADD COLUMN champion_policy_sha256 VARCHAR DEFAULT 'policy_sha'"
        )
        conn.execute(
            "ALTER TABLE action_outcomes "
            "ADD COLUMN profile_id VARCHAR DEFAULT 'topstep_50k'"
        )
        conn.execute(
            "ALTER TABLE action_outcomes "
            "ADD COLUMN policy_spec_sha256 VARCHAR DEFAULT 'policy_sha'"
        )
        jan_ts = int(datetime(2027, 1, 20, 10, 0, tzinfo=NY_TZ).timestamp())
        conn.execute(
            "INSERT INTO action_outcomes VALUES "
            "('camp_bt7h_oos_2027q1', 'run_hi', 'live_row', 'CHAMPION_PURE_135M', "
            "'topstepx', TRUE, ?, 'FILLED', 50.0, 9999999999, 'topstep_50k', 'policy_sha'), "
            "('camp_bt7h_oos_2027q1', 'run_hi', 'prof_row', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, ?, 'FILLED', 50.0, 9999999999, 'other_prof', 'policy_sha'), "
            "('camp_bt7h_oos_2027q1', 'run_hi', 'sha_row', 'CHAMPION_PURE_135M', "
            "'topstepx', FALSE, ?, 'FILLED', 50.0, 9999999999, 'topstep_50k', 'other_sha'), "
            "('camp_bt7h_oos_2027q1', 'run_hi', 'prov_row', 'CHAMPION_PURE_135M', "
            "'other', FALSE, ?, 'FILLED', 50.0, 9999999999, 'topstep_50k', 'policy_sha')",
            [jan_ts, jan_ts, jan_ts, jan_ts],
        )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    assert res["heartbeat"]["warehouse_status"] == "OK"
    assert res["campaign"]["n_groups"] == 30
    assert res["campaign"]["wins"] == 15
    assert res["campaign"]["losses"] == 15


async def test_missing_dedup_columns_in_action_outcomes_fails_closed_degraded(
    tmp_path: Path,
) -> None:
    """Contract: action_outcomes lacking run_id/created_at_utc fails closed (0/DEGRADED).
    Defect caught: Non-dedup SQL double-counting duplicate outcomes on stripped schemas.
    """
    wh_dir = tmp_path / "no_dedup_wh"
    duckdb_path = _seed_full_warehouse(wh_dir, clean_count=0, include_oct_dec_count=0)
    conn = duckdb.connect(str(duckdb_path), read_only=False)
    try:
        conn.execute("DROP TABLE action_outcomes")
        conn.execute(
            "CREATE TABLE action_outcomes ("
            "campaign_id VARCHAR, opportunity_id VARCHAR, policy_id VARCHAR, "
            "provider VARCHAR, live_mode BOOLEAN, decision_time_utc BIGINT, "
            "outcome_status VARCHAR, net_pnl_dollars DOUBLE)"
        )
        jan_ts = int(datetime(2027, 1, 20, 10, 0, tzinfo=NY_TZ).timestamp())
        for _ in range(5):
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', 'dup_opp', 'CHAMPION_PURE_135M', "
                "'topstepx', FALSE, ?, 'FILLED', 50.0)",
                [jan_ts],
            )
    finally:
        conn.close()

    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        bt7h_warehouse_dir=wh_dir,
        research_status_cache_ttl_sec=0.0,
    )
    svc = rs_mod.ResearchStatusService(settings)
    res = await svc.get_status(force_refresh=True)
    assert res["heartbeat"]["warehouse_status"] == "DEGRADED"
    assert res["campaign"]["n_groups"] == 0
    assert res["campaign"]["wins"] == 0
    assert res["campaign"]["losses"] == 0
    assert "action_outcomes" in (res["heartbeat"]["error"] or "")
