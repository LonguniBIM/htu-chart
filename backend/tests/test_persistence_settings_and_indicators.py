"""Restart durability tests for Chart Settings, Custom Intervals, Templates, and Indicators."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.main import create_app

TEST_PASSWORD = "persistence-test-password-123"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)
NY_TZ = ZoneInfo("America/New_York")


def _ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


@asynccontextmanager
async def _async_client(tmp_path: Path):
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        agent_enabled=True,
        agent_custom_code_enabled=False,
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(404, json={}))
    )
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(
        settings=settings,
        http_client=upstream,
        telegram_http_client=tg_client,
    )
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                yield client, app
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def _login(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/auth/login", json={"password": TEST_PASSWORD})
    assert resp.status_code == 200
    return {"X-CSRF-Token": str(resp.json()["csrf_token"])}


async def test_chart_settings_templates_and_custom_intervals_survive_server_restart(
    tmp_path: Path,
) -> None:
    """Contract: Chart Settings, custom intervals, flags, and templates persist across restarts.

    Defect caught: Settings/templates/custom timeframes lost on page reload or uvicorn restart.
    """
    sample_settings: dict[str, Any] = {
        "symbol": {"colorBarsOnPrevClose": True, "precision": "1/100"},
        "statusLine": {"showBarChange": True},
        "scales": {"invertScale": True},
        "canvas": {"watermarkVisible": True, "watermarkColor": "#334155"},
    }

    async with _async_client(tmp_path) as (client, _app):
        # Auth & CSRF enforcement (F01)
        assert (await client.get("/api/chart-settings")).status_code == 401
        assert (
            await client.put(
                "/api/chart-settings",
                json={"settings": sample_settings, "custom_timeframes": ["7h"]},
            )
        ).status_code == 401

        headers = await _login(client)
        assert (
            await client.put(
                "/api/chart-settings",
                json={"settings": sample_settings, "custom_timeframes": ["7h"]},
            )
        ).status_code == 403

        # Invalid custom timeframe rejected with 422
        bad = await client.put(
            "/api/chart-settings",
            json={"settings": sample_settings, "custom_timeframes": ["999h"]},
            headers=headers,
        )
        assert bad.status_code == 422

        # Invalid history_lookback_days rejected with 422
        for bad_lookback in (0, 366):
            bad_lb = await client.put(
                "/api/chart-settings",
                json={"settings": sample_settings, "history_lookback_days": bad_lookback},
                headers=headers,
            )
            assert bad_lb.status_code == 422

        # Save settings + custom intervals + UI flags + history_lookback_days
        put_resp = await client.put(
            "/api/chart-settings",
            json={
                "settings": sample_settings,
                "custom_timeframes": ["7h", "135m", "7H"],
                "crosshair_magnet_locked": True,
                "hide_bar_marks": True,
                "history_lookback_days": 90,
            },
            headers=headers,
        )
        assert put_resp.status_code == 200
        body = put_resp.json()
        assert body["custom_timeframes"] == ["7h", "135m"]
        assert body["crosshair_magnet_locked"] is True
        assert body["hide_bar_marks"] is True
        assert body["history_lookback_days"] == 90

        # Create & upsert named template (case-insensitive)
        tpl1 = await client.post(
            "/api/chart-settings/templates",
            json={"name": "Tape Dark", "settings": sample_settings},
            headers=headers,
        )
        assert tpl1.status_code == 200
        tpl_id = tpl1.json()["template"]["id"]
        tpl2 = await client.post(
            "/api/chart-settings/templates",
            json={"name": "tape dark", "settings": {"canvas": {"watermarkVisible": False}}},
            headers=headers,
        )
        assert tpl2.status_code == 200
        assert tpl2.json()["template"]["id"] == tpl_id
        assert len(tpl2.json()["templates"]) == 1

    # Simulate full backend restart on the same data_dir
    async with _async_client(tmp_path) as (client2, _app2):
        headers2 = await _login(client2)
        loaded = await client2.get("/api/chart-settings")
        assert loaded.status_code == 200
        data = loaded.json()
        assert data["settings"] == sample_settings
        assert data["custom_timeframes"] == ["7h", "135m"]
        assert data["crosshair_magnet_locked"] is True
        assert data["hide_bar_marks"] is True
        assert data["history_lookback_days"] == 90
        assert len(data["templates"]) == 1
        assert data["templates"][0]["name"] == "tape dark"

        del_resp = await client2.delete(
            f"/api/chart-settings/templates/{data['templates'][0]['id']}",
            headers=headers2,
        )
        assert del_resp.status_code == 200
        assert del_resp.json()["templates"] == []

        missing_del = await client2.delete(
            "/api/chart-settings/templates/does-not-exist",
            headers=headers2,
        )
        assert missing_del.status_code == 404


async def test_active_agent_indicators_survive_server_restart_and_delete(
    tmp_path: Path,
) -> None:
    """Contract: Applied Agent indicators persist in SQLite and re-evaluate after server restart.

    Defect caught: Session Breaks / EMA indicators disappearing whenever uvicorn restarts.
    """
    rule_spec = {
        "spec_version": "1.0",
        "indicator_id": "agent-session-breaks",
        "name": "Session Breaks (Globex 18:00 ET)",
        "mode": "live_indicator",
        "confirmation_timing": "on_bar_close",
        "repaint_allowed": False,
        "detection_rule": {"kind": "session_breaks", "color": "#3b82f6"},
    }

    async with _async_client(tmp_path) as (client1, app1):
        headers1 = await _login(client1)
        start_ts = _ts(2026, 3, 10, 15, 45)
        end_ts = _ts(2026, 3, 10, 20, 15)
        source_bars: list[OHLCVBar] = []
        ts = start_ts
        price = 26000.0
        while ts <= end_ts:
            source_bars.append(
                OHLCVBar(
                    time=ts,
                    open=price,
                    high=price + 5.0,
                    low=price - 5.0,
                    close=price + 2.0,
                    volume=100.0,
                    is_closed=True,
                )
            )
            ts += 900
            price += 1.0
        await app1.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, "CON.F.US.MNQ.Z26", "15m"),
            source_bars,
            root_symbol="MNQ",
        )

        ctx_resp = await client1.put(
            "/api/agent/context",
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-2",
                "panes": [
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": "CON.F.US.MNQ.Z26",
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
            headers=headers1,
        )
        assert ctx_resp.status_code == 200

        val = await client1.post(
            "/api/agent/indicators/validate",
            json={"tier": "rule_spec", "rule_spec": rule_spec},
            headers=headers1,
        )
        assert val.status_code == 200
        digest = val.json()["spec_digest"]

        prev = await client1.post(
            "/api/agent/indicators/preview",
            json={
                "workspace_id": "default",
                "pane_id": "pane-2",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": digest,
            },
            headers=headers1,
        )
        assert prev.status_code == 200

        applied = await client1.post(
            "/api/agent/indicators/apply",
            json={
                "workspace_id": "default",
                "pane_id": "pane-2",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": digest,
            },
            headers=headers1,
        )
        assert applied.status_code == 200
        assert len(applied.json()["outputs"]["boxes"]) == 1

    # Restart backend on same data_dir; client bootstraps first with contract_id=None, then resolved
    async with _async_client(tmp_path) as (client2, _app2):
        headers2 = await _login(client2)
        boot_ctx = await client2.put(
            "/api/agent/context",
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-2",
                "panes": [
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": None,
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
            headers=headers2,
        )
        assert boot_ctx.status_code == 200

        resolved_ctx = await client2.put(
            "/api/agent/context",
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-2",
                "panes": [
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": "CON.F.US.MNQ.Z26",
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
            headers=headers2,
        )
        assert resolved_ctx.status_code == 200

        listed = await client2.get("/api/agent/indicators?workspace_id=default&pane_id=pane-2")
        assert listed.status_code == 200
        inds = listed.json()["indicators"]
        assert len(inds) == 1
        assert inds[0]["indicator_id"] == "agent-session-breaks"
        assert inds[0]["outputs"]["boxes"][0]["kind"] == "session_break"
        assert inds[0]["outputs"]["boxes"][0]["start_time"] == _ts(2026, 3, 10, 18, 0)

        removed = await client2.delete(
            "/api/agent/indicators/agent-session-breaks?workspace_id=default&pane_id=pane-2",
            headers=headers2,
        )
        assert removed.status_code == 200

    # Confirm removal persists across a 3rd restart
    async with _async_client(tmp_path) as (client3, _app3):
        headers3 = await _login(client3)
        await client3.put(
            "/api/agent/context",
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-2",
                "panes": [
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": "CON.F.US.MNQ.Z26",
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
            headers=headers3,
        )
        listed3 = await client3.get("/api/agent/indicators?workspace_id=default&pane_id=pane-2")
        assert listed3.status_code == 200
        assert listed3.json()["indicators"] == []


async def test_chart_settings_trend_magic_mtf_migration_partial_put_and_restart(
    tmp_path: Path,
) -> None:
    """Contract: Legacy chart_settings JSON defaults Trend Magic MTF visibility/position cleanly,
    partial PUT preserves existing values, and explicit updates/null resets survive restarts.

    Defect caught: Missing migration defaults, partial PUT clobbering saved MTF position/visibility,
    or inability to reset trend_magic_table_position back to null.
    """
    sample_settings: dict[str, Any] = {
        "symbol": {"precision": "1/100"},
        "statusLine": {"showTitle": True},
    }

    # 1. Seed legacy SQLite JSON lacking trend_magic_table_visible & trend_magic_table_position
    async with _async_client(tmp_path) as (client1, app1):
        headers1 = await _login(client1)
        await app1.state.sqlite_store.upsert_user_preference(
            "chart_settings_state",
            {
                "settings": sample_settings,
                "custom_timeframes": ["135m"],
                "crosshair_magnet_locked": True,
                "hide_bar_marks": False,
            },
        )

        legacy_get = await client1.get("/api/chart-settings")
        assert legacy_get.status_code == 200
        legacy_data = legacy_get.json()
        assert legacy_data["trend_magic_table_visible"] is True
        assert legacy_data["trend_magic_table_position"] is None

        # Reject invalid position values with 422
        bad_pos = await client1.put(
            "/api/chart-settings",
            json={"settings": sample_settings, "trend_magic_table_position": "bottom_left"},
            headers=headers1,
        )
        assert bad_pos.status_code == 422

        # Save explicit visibility=False and position="bottom_right"
        put_bottom = await client1.put(
            "/api/chart-settings",
            json={
                "settings": sample_settings,
                "trend_magic_table_visible": False,
                "trend_magic_table_position": "bottom_right",
            },
            headers=headers1,
        )
        assert put_bottom.status_code == 200
        assert put_bottom.json()["trend_magic_table_visible"] is False
        assert put_bottom.json()["trend_magic_table_position"] == "bottom_right"

        # Partial PUT omitting both fields must preserve False and "bottom_right"
        partial_put = await client1.put(
            "/api/chart-settings",
            json={"settings": {"symbol": {"precision": "1/1000"}}},
            headers=headers1,
        )
        assert partial_put.status_code == 200
        assert partial_put.json()["trend_magic_table_visible"] is False
        assert partial_put.json()["trend_magic_table_position"] == "bottom_right"

    # 2. Restart backend and verify persisted False / "bottom_right" survive
    async with _async_client(tmp_path) as (client2, _app2):
        headers2 = await _login(client2)
        reloaded = await client2.get("/api/chart-settings")
        assert reloaded.status_code == 200
        assert reloaded.json()["trend_magic_table_visible"] is False
        assert reloaded.json()["trend_magic_table_position"] == "bottom_right"

        # Update to "top_right", then explicitly reset back to None + True
        put_top = await client2.put(
            "/api/chart-settings",
            json={
                "settings": sample_settings,
                "trend_magic_table_visible": True,
                "trend_magic_table_position": "top_right",
            },
            headers=headers2,
        )
        assert put_top.status_code == 200
        assert put_top.json()["trend_magic_table_visible"] is True
        assert put_top.json()["trend_magic_table_position"] == "top_right"

        reset_null = await client2.put(
            "/api/chart-settings",
            json={
                "settings": sample_settings,
                "trend_magic_table_position": None,
            },
            headers=headers2,
        )
        assert reset_null.status_code == 200
        assert reset_null.json()["trend_magic_table_visible"] is True
        assert reset_null.json()["trend_magic_table_position"] is None

    # 3. Restart again and verify None + True persist
    async with _async_client(tmp_path) as (client3, _app3):
        await _login(client3)
        final_get = await client3.get("/api/chart-settings")
        assert final_get.status_code == 200
        assert final_get.json()["trend_magic_table_visible"] is True
        assert final_get.json()["trend_magic_table_position"] is None
