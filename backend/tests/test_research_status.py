"""Value-first tests for WP4 GET /api/research/status and ResearchStatusService."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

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
                opportunity_id VARCHAR NOT NULL,
                policy_id VARCHAR NOT NULL,
                decision_time_utc BIGINT NOT NULL,
                outcome_status VARCHAR NOT NULL,
                net_pnl_dollars DOUBLE
            )
            """
        )
        # Oct-Dec 2026 rows that must be permanently excluded
        for i in range(include_oct_dec_count):
            d = date(2026, 10, 2) + timedelta(days=i * 2)
            ts = int(datetime(d.year, d.month, d.day, 10, 0, tzinfo=NY_TZ).timestamp())
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', ?, 'CHAMPION_PURE_135M', ?, 'FILLED', 200.0)",
                [f"oct_dec_{i}", ts],
            )
        # Clean 2027+ rows
        for i in range(clean_count):
            d = date(2027, 1, 5) + timedelta(days=i * 2)
            ts = int(datetime(d.year, d.month, d.day, 10, 0, tzinfo=NY_TZ).timestamp())
            pnl = 250.0 if i % 2 == 0 else -125.0
            conn.execute(
                "INSERT INTO action_outcomes VALUES "
                "('camp_bt7h_oos_2027q1', ?, 'CHAMPION_PURE_135M', ?, 'FILLED', ?)",
                [f"clean_{i}", ts, pnl],
            )

        conn.execute(
            """
            CREATE TABLE contract_rollover_ledger (
                root_symbol VARCHAR NOT NULL,
                roll_seq INTEGER NOT NULL,
                roll_decision_utc BIGINT NOT NULL,
                roll_status VARCHAR NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES ('MES', 1, ?, 'COMPLETED')",
            [int(datetime(2026, 12, 14, 15, 0, tzinfo=UTC).timestamp())],
        )
        conn.execute(
            "INSERT INTO contract_rollover_ledger VALUES ('MES', 2, ?, 'COMPLETED')",
            [int(datetime(2027, 3, 12, 15, 0, tzinfo=UTC).timestamp())],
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
