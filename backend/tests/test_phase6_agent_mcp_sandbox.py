"""Value-first tests for Phase 6 Part 1: ChartContext, MCP, Rule Spec DSL, and R01 sandbox."""

from __future__ import annotations

import asyncio
import base64
import io
import json
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pytest
from argon2 import PasswordHasher

from app.agent.context_service import (
    ChartContextService,
    IndicatorWorkflowOrderError,
    _filter_outputs_at_cursor,
)
from app.agent.sandbox import (
    ContainerExecutionResult,
    SandboxDisabledError,
    SandboxExecutionError,
    SandboxRunner,
    SandboxUnavailableError,
    SandboxValidationError,
    SubprocessContainerExecutor,
)
from app.config import Settings
from app.engine.indicators import evaluate_rule_spec, validate_rule_spec
from app.engine.instruments import INSTRUMENTS, StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_bounds,
    first_bucket_open_at_or_after,
)
from app.main import create_app
from app.mcp.server import BRIDGE_FILENAME, McpServer, _run_stdio_cli
from app.services.command_service import CommandService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore

TEST_PASSWORD = "phase6-agent-mcp-test-password-123"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)
CID_MES = "CON.F.US.MES.H26"
CID_MNQ = "CON.F.US.MNQ.H26"
BASE_TS = 1735776000  # 2025-01-02T00:00:00Z
NY_TZ = ZoneInfo("America/New_York")
TINY_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n"
    b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15c4"
    b"\x00\x00\x00\rIDATx\x9cc`\x00\x00\x00\x02\x00\x01H\xaf\xa4q\x00\x00\x00\x00IEND\xaeB`\x82"
)
TINY_PNG_DATA_URL = "data:image/png;base64," + base64.b64encode(TINY_PNG_BYTES).decode("ascii")


def _make_bar(
    ts: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    volume: float = 100.0,
    *,
    is_closed: bool = True,
) -> OHLCVBar:
    return OHLCVBar(
        time=ts,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
        is_closed=is_closed,
    )


def _sample_5m_bars(start_ts: int = BASE_TS, count: int = 12) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    price = 5900.0
    for idx in range(count):
        ts = start_ts + idx * 300
        if idx == 2:
            # Strong bullish displacement creating an FVG between bar 0 high and bar 2 low.
            bars.append(_make_bar(ts, price + 3.5, price + 8.0, price + 3.0, price + 7.5, 250.0))
            price += 7.5
        elif idx == 4:
            # Wick touches midpoint of FVG without invalidating bottom.
            bars.append(_make_bar(ts, price, price + 1.0, 5903.5, price - 1.0, 180.0))
        else:
            bars.append(_make_bar(ts, price, price + 1.5, price - 1.0, price + 0.5, 120.0))
            price += 0.5
    return bars


@asynccontextmanager
async def _async_client(
    tmp_path: Path,
    *,
    agent_enabled: bool = True,
    agent_custom_code_enabled: bool = False,
    agent_sandbox_runtime: str = "auto",
    agent_sandbox_timeout_sec: float = 5.0,
    agent_sandbox_max_output_bytes: int = 2_000_000,
    sandbox_container_executor: Any = None,
    extra_settings: dict[str, Any] | None = None,
):
    cfg: dict[str, Any] = {
        "app_password_hash": TEST_PASSWORD_HASH,
        "data_dir": tmp_path / "data",
        "signalr_enabled": False,
        "agent_enabled": agent_enabled,
        "agent_custom_code_enabled": agent_custom_code_enabled,
        "agent_sandbox_runtime": agent_sandbox_runtime,
        "agent_sandbox_timeout_sec": agent_sandbox_timeout_sec,
        "agent_sandbox_max_output_bytes": agent_sandbox_max_output_bytes,
    }
    if extra_settings:
        cfg.update(extra_settings)
    settings = Settings(**cfg)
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
        sandbox_container_executor=sandbox_container_executor,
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


class _PythonIsolatedContainerExecutor:
    """Test ContainerExecutor running CONTAINER_BOOTSTRAP_SCRIPT in real `python -I -S`."""

    def __init__(self, *, available: bool = True, delay_sec: float = 0.0) -> None:
        self.available = available
        self.delay_sec = delay_sec
        self.recorded_argv: list[list[str]] = []
        self.recorded_envs: list[dict[str, str]] = []
        self.started_event = threading.Event()
        self._delegate = SubprocessContainerExecutor()

    def probe(self, runtime_bin: str, *, env: dict[str, str], timeout_sec: float) -> bool:
        self.recorded_envs.append(dict(env))
        return self.available

    def run(
        self,
        argv: list[str],
        *,
        stdin_bytes: bytes,
        env: dict[str, str],
        timeout_sec: float,
        max_output_bytes: int,
        container_name: str,
        runtime_bin: str,
        cancel_event: threading.Event,
    ) -> ContainerExecutionResult:
        self.recorded_argv.append(list(argv))
        self.recorded_envs.append(dict(env))
        script = argv[-1]
        assert argv[-5:-1] == ["python3", "-I", "-S", "-c"]
        self.started_event.set()
        if self.delay_sec > 0.0:
            code = f"import time; time.sleep({self.delay_sec})\n" + script
        else:
            code = script
        isolated_argv = [sys.executable, "-I", "-S", "-c", code]
        return self._delegate.run(
            isolated_argv,
            stdin_bytes=stdin_bytes,
            env=env,
            timeout_sec=timeout_sec,
            max_output_bytes=max_output_bytes,
            container_name=container_name,
            runtime_bin=runtime_bin,
            cancel_event=cancel_event,
        )


def test_config_phase6_settings_defaults_and_validators() -> None:
    """Contract: AGENT_CUSTOM_CODE_ENABLED defaults False and sandbox settings validate strictly.

    Defect caught: Unsafe default enabling custom code or accepting malformed container flags.
    """
    default_cfg = Settings()
    assert default_cfg.agent_enabled is True
    assert default_cfg.agent_custom_code_enabled is False
    assert default_cfg.agent_sandbox_runtime == "auto"
    assert default_cfg.agent_sandbox_image == "python:3.12-slim"
    assert default_cfg.agent_sandbox_memory_limit == "256m"
    assert default_cfg.agent_sandbox_cpus == 0.5
    assert default_cfg.agent_sandbox_pids_limit == 32

    normalized = Settings(
        agent_sandbox_runtime="PODMAN",
        agent_sandbox_memory_limit="512M",
    )
    assert normalized.agent_sandbox_runtime == "podman"
    assert normalized.agent_sandbox_memory_limit == "512m"

    with pytest.raises(ValueError):
        Settings(agent_sandbox_runtime="host-exec")
    with pytest.raises(ValueError):
        Settings(agent_sandbox_image="python:3.12 --privileged")
    with pytest.raises(ValueError):
        Settings(agent_sandbox_image="-bad-flag")
    with pytest.raises(ValueError):
        Settings(agent_sandbox_memory_limit="0m")
    with pytest.raises(ValueError):
        Settings(agent_sandbox_memory_limit="256kb")


def test_tier1_rule_spec_dsl_validation_and_all_kinds() -> None:
    """Contract: Tier 1 RuleSpec rejects invalid inputs/intrabar and evaluates 8 kinds.

    Defect caught: Silent NaN/bool coercion, implicit intrabar repainting, or non-causal zones.
    """
    # Intrabar without explicit repaint_allowed=True must fail.
    with pytest.raises(ValueError, match="repaint_allowed=True"):
        validate_rule_spec(
            {
                "name": "Intrabar FVG",
                "confirmation_timing": "intrabar",
                "repaint_allowed": False,
                "detection_rule": {"kind": "fvg"},
            }
        )

    # Reject extra keys, bool-as-number, and NaN.
    with pytest.raises(ValueError):
        validate_rule_spec(
            {"name": "Bad", "unknown_field": 1, "detection_rule": {"kind": "ema", "period": 10}}
        )
    with pytest.raises(ValueError):
        validate_rule_spec(
            {"name": "Bool period", "detection_rule": {"kind": "ema", "period": True}}
        )
    with pytest.raises(ValueError):
        validate_rule_spec(
            {
                "name": "NaN threshold",
                "detection_rule": {"kind": "price_threshold", "op": "gt", "level": float("nan")},
            }
        )

    # Test FVG extension modes: fixed_bars, until_50pct_touch, until_invalidation.
    fvg_bars = [
        _make_bar(BASE_TS + 0, 5000.0, 5002.0, 4999.0, 5001.0),
        _make_bar(BASE_TS + 300, 5001.0, 5005.0, 5001.0, 5004.5),
        _make_bar(BASE_TS + 600, 5005.0, 5008.0, 5004.0, 5007.5),  # Bull FVG [5002, 5004], mid 5003
        _make_bar(BASE_TS + 900, 5007.5, 5008.0, 5003.5, 5006.0),  # Not touching 5003
        _make_bar(BASE_TS + 1200, 5006.0, 5006.5, 5002.5, 5005.0),  # Touches midpoint 5003
        _make_bar(BASE_TS + 1500, 5005.0, 5005.5, 5001.5, 5002.25),  # Wick crosses bottom 5002
        _make_bar(BASE_TS + 1800, 5002.25, 5003.0, 5000.5, 5001.0),  # Close through bottom 5002
    ]

    fixed = evaluate_rule_spec(
        {
            "name": "FVG Fixed",
            "mode": "one_off_draw",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
            "extension_policy": {"mode": "fixed_bars", "max_bars": 2},
        },
        fvg_bars,
        tick_size=0.25,
    )
    assert len(fixed["boxes"]) == 1
    assert fixed["boxes"][0]["end_time"] == BASE_TS + 1200
    assert fixed["boxes"][0]["detected_at_time"] == BASE_TS + 600
    assert len(fixed["drawing_candidates"]) == 1
    assert fixed["drawing_candidates"][0]["type"] == "fvg_box"
    assert fixed["drawing_candidates"][0]["created_by"] == "agent"

    mitigated = evaluate_rule_spec(
        {
            "name": "FVG 50pct",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
            "extension_policy": {"mode": "until_50pct_touch", "max_bars": 10},
        },
        fvg_bars,
        tick_size=0.25,
    )
    assert mitigated["boxes"][0]["mitigated"] is True
    assert mitigated["boxes"][0]["end_time"] == BASE_TS + 1200

    wick_inv = evaluate_rule_spec(
        {
            "name": "FVG Wick Inv",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
            "extension_policy": {"mode": "until_invalidation", "max_bars": 10},
            "touch_invalidation_rule": "wick_cross",
        },
        fvg_bars,
        tick_size=0.25,
    )
    assert wick_inv["boxes"][0]["invalidated"] is True
    assert wick_inv["boxes"][0]["end_time"] == BASE_TS + 1500

    close_inv = evaluate_rule_spec(
        {
            "name": "FVG Close Inv",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
            "extension_policy": {"mode": "until_invalidation", "max_bars": 10},
            "touch_invalidation_rule": "close_through",
        },
        fvg_bars,
        tick_size=0.25,
    )
    assert close_inv["boxes"][0]["invalidated"] is True
    assert close_inv["boxes"][0]["end_time"] == BASE_TS + 1800

    # Order Block open_close vs high_low anchors
    ob_bars = [
        _make_bar(BASE_TS + 0, 5000.0, 5003.0, 4998.0, 4999.0),
        _make_bar(BASE_TS + 300, 4999.0, 5001.0, 4997.0, 4998.0),  # Bearish candle
        _make_bar(BASE_TS + 600, 4998.0, 5006.0, 4997.5, 5005.0),  # Displacement
    ]
    ob_res = evaluate_rule_spec(
        {
            "name": "OB Body",
            "detection_rule": {"kind": "order_block", "direction": "bullish", "lookback": 2},
            "zone_coordinates": {"price_anchors": "open_close", "include_midpoint": False},
        },
        ob_bars,
    )
    assert len(ob_res["boxes"]) == 1
    assert ob_res["boxes"][0]["top"] == 4999.0
    assert ob_res["boxes"][0]["bottom"] == 4998.0
    assert ob_res["boxes"][0]["midpoint"] is None

    # Liquidity sweep, EMA, RSI, EMA crossover, Price Threshold
    sweep_bars = [
        _make_bar(BASE_TS + i * 300, 5000.0 + i, 5002.0 + i, 4999.0 + i, 5001.0 + i)
        for i in range(6)
    ]
    sweep_bars.append(_make_bar(BASE_TS + 6 * 300, 5001.0, 5003.0, 4997.5, 5002.0))
    sweep_res = evaluate_rule_spec(
        {"name": "Sweeps", "detection_rule": {"kind": "liquidity_sweep", "swing_lookback": 5}},
        sweep_bars,
    )
    assert len(sweep_res["markers"]) == 1
    assert sweep_res["markers"][0]["direction"] == "bullish"

    # Monotonic uptrend -> exact Wilder RSI = 100.0; oscillating series -> overbought/oversold.
    uptrend_bars = [
        _make_bar(
            BASE_TS + i * 300,
            5000.0 + i * 2.0,
            5003.0 + i * 2.0,
            4999.0 + i * 2.0,
            5002.0 + i * 2.0,
        )
        for i in range(10)
    ]
    rsi_up = evaluate_rule_spec(
        {
            "name": "RSI Up",
            "detection_rule": {"kind": "rsi", "period": 3, "overbought": 70.0, "oversold": 30.0},
        },
        uptrend_bars,
    )
    assert rsi_up["lines"][0]["kind"] == "rsi"
    assert len(rsi_up["lines"][0]["points"]) == 7
    assert rsi_up["lines"][0]["points"][0]["value"] == pytest.approx(100.0)

    osc_closes = [
        5000.0, 5004.0, 5001.0, 4997.0, 4993.0, 4990.0,
        4995.0, 5001.0, 5008.0, 5015.0, 5010.0, 5003.0, 4994.0,
    ]
    osc_bars = [
        _make_bar(BASE_TS + i * 300, c, c + 1.0, c - 1.0, c)
        for i, c in enumerate(osc_closes)
    ]
    rsi_res = evaluate_rule_spec(
        {
            "name": "RSI Osc",
            "detection_rule": {"kind": "rsi", "period": 3, "overbought": 70.0, "oversold": 30.0},
        },
        osc_bars,
    )
    thresholds = {m["threshold"] for m in rsi_res["markers"]}
    assert thresholds == {"overbought", "oversold"}

    cross_bars = [
        _make_bar(BASE_TS + i * 300, 5010.0 - i, 5011.0 - i, 5009.0 - i, 5010.0 - i)
        for i in range(8)
    ] + [
        _make_bar(
            BASE_TS + (8 + i) * 300,
            5002.0 + i * 3.0,
            5004.0 + i * 3.0,
            5001.0 + i * 3.0,
            5003.0 + i * 3.0,
        )
        for i in range(8)
    ]
    cross_res = evaluate_rule_spec(
        {
            "name": "EMA Cross",
            "detection_rule": {"kind": "ema_crossover", "fast_period": 2, "slow_period": 5},
        },
        cross_bars,
    )
    assert len(cross_res["lines"]) == 2
    assert any(m["direction"] == "bullish" for m in cross_res["markers"])

    thresh_res = evaluate_rule_spec(
        {
            "name": "Thresh",
            "detection_rule": {
                "kind": "price_threshold",
                "field": "close",
                "op": "crosses_above",
                "level": 5005.0,
            },
        },
        cross_bars,
    )
    assert len(thresh_res["markers"]) == 1
    assert thresh_res["drawing_candidates"][0]["type"] == "hline"


def test_tier1_session_vwap_resets_at_1800_new_york_not_0000_utc() -> None:
    """Contract: Tier 1 session_vwap uses CME Globex 18:00 America/New_York reset (R05).

    Defect caught: Naive 00:00 UTC bucket reset instead of 18:00 ET CME Globex session boundary.
    """
    # 2025-01-02 in EST (UTC-5): 18:00 ET = 23:00 UTC (1735858800).
    # 00:00 UTC on 2025-01-03 is 19:00 ET on 2025-01-02 (same CME session!).
    et_1700 = int(datetime(2025, 1, 2, 17, 0, tzinfo=NY_TZ).astimezone(UTC).timestamp())
    et_1800 = int(datetime(2025, 1, 2, 18, 0, tzinfo=NY_TZ).astimezone(UTC).timestamp())
    utc_0000_next = int(datetime(2025, 1, 3, 0, 0, tzinfo=UTC).timestamp())  # 19:00 ET same session

    b1 = _make_bar(et_1700, 5000.0, 5000.0, 5000.0, 5000.0, 100.0)
    b2 = _make_bar(et_1800, 5010.0, 5010.0, 5010.0, 5010.0, 100.0)
    b3 = _make_bar(utc_0000_next, 5020.0, 5020.0, 5020.0, 5020.0, 100.0)

    res = evaluate_rule_spec(
        {"name": "CME VWAP", "detection_rule": {"kind": "vwap"}},
        [b1, b2, b3],
    )
    pts = res["lines"][0]["points"]
    assert [p["time"] for p in pts] == [et_1700, et_1800, utc_0000_next]
    # At 18:00 ET, VWAP resets cleanly to 5010.0 (ignoring 5000.0 from prior session).
    assert pts[1]["value"] == pytest.approx(5010.0)
    # At 00:00 UTC (19:00 ET), VWAP stays cumulative with 18:00 ET: (5010+5020)/2.
    expected_cum = float(
        (Decimal("5010") * Decimal("100") + Decimal("5020") * Decimal("100"))
        / Decimal("200")
    )
    assert pts[2]["value"] == pytest.approx(expected_cum)


async def test_mcp_and_ui_share_command_service_occ_idempotency_and_undo_redo(
    tmp_path: Path,
) -> None:
    """Contract: Agent MCP mutations route through CommandService OCC, idempotency, and Undo/Redo.

    Defect caught: Agent bypassing CommandService revision check or breaking shared Undo/Redo.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        ctx_resp = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
        )
        assert ctx_resp.status_code == 200

        mcp: McpServer = app.state.mcp_server
        create_res = await mcp.call_tool(
            "create_chart_objects",
            {
                "pane_id": "pane-1",
                "expected_revision": 0,
                "idempotency_key": "agent-batch-1",
                "objects": [
                    {
                        "id": "agent-hline-1",
                        "type": "hline",
                        "source_bar_refs": [BASE_TS],
                        "coordinates": {
                            "anchors": [{"role": "level", "time": BASE_TS, "price": 5910.25}]
                        },
                    }
                ],
            },
        )
        assert create_res["isError"] is False
        created_payload = create_res["structuredContent"]
        assert created_payload["scope_revision"] == 1
        assert created_payload["affected_ids"] == ["agent-hline-1"]

        # Retry with identical idempotency_key deduplicates without bumping revision.
        retry_res = await mcp.call_tool(
            "create_chart_objects",
            {
                "pane_id": "pane-1",
                "expected_revision": 0,
                "idempotency_key": "agent-batch-1",
                "objects": [
                    {
                        "id": "agent-hline-1",
                        "type": "hline",
                        "source_bar_refs": [BASE_TS],
                        "coordinates": {
                            "anchors": [{"role": "level", "time": BASE_TS, "price": 5910.25}]
                        },
                    }
                ],
            },
        )
        assert retry_res["isError"] is False
        assert retry_res["structuredContent"]["deduplicated"] is True
        assert retry_res["structuredContent"]["scope_revision"] == 1

        # UI GET /api/drawings/{symbol} observes identical object_id and scope_revision.
        ui_get = await client.get(
            "/api/drawings/MES",
            params={"contract_id": CID_MES, "pane_id": "pane-1"},
        )
        assert ui_get.status_code == 200
        ui_data = ui_get.json()
        assert ui_data["scope_revision"] == 1
        assert ui_data["drawings"][0]["id"] == "agent-hline-1"
        assert ui_data["drawings"][0]["created_by"] == "agent"

        # Stale expected_revision fails 409 via UI and revision_conflict via MCP.
        stale_ui = await client.post(
            "/api/drawings/MES",
            headers=csrf,
            json={
                "action": "delete",
                "expected_revision": 0,
                "contract_id": CID_MES,
                "pane_id": "pane-1",
                "drawing_id": "agent-hline-1",
            },
        )
        assert stale_ui.status_code == 409
        assert stale_ui.json()["detail"]["code"] == "revision_conflict"

        stale_mcp = await mcp.call_tool(
            "update_chart_objects",
            {
                "pane_id": "pane-1",
                "expected_revision": 0,
                "updates": [
                    {
                        "drawing_id": "agent-hline-1",
                        "coordinates": {
                            "anchors": [{"role": "level", "time": BASE_TS, "price": 5920.0}]
                        },
                    }
                ],
            },
        )
        assert stale_mcp["isError"] is True
        assert stale_mcp["structuredContent"]["code"] == "revision_conflict"

        # Agent Undo / Redo reverts and restores atomically.
        undo_resp = await client.post(
            "/api/agent/objects/undo",
            headers=csrf,
            json={"pane_id": "pane-1", "expected_revision": 1},
        )
        assert undo_resp.status_code == 200
        assert undo_resp.json()["scope_revision"] == 2
        assert undo_resp.json()["drawings"] == []

        redo_resp = await client.post(
            "/api/agent/objects/redo",
            headers=csrf,
            json={"pane_id": "pane-1", "expected_revision": 2},
        )
        assert redo_resp.status_code == 200
        assert redo_resp.json()["scope_revision"] == 3
        assert len(redo_resp.json()["drawings"]) == 1

        # Unknown pane_id fails 404 (no phantom pane) and symbol mismatch fails.
        unknown_pane = await client.get("/api/agent/context", params={"pane_id": "pane-999"})
        assert unknown_pane.status_code == 404
        mismatch_res = await mcp.call_tool(
            "list_chart_objects",
            {"pane_id": "pane-1", "symbol": "MNQ"},
        )
        assert mismatch_res["isError"] is True
        assert mismatch_res["structuredContent"]["code"] == "validation_error"


async def test_f08_replay_isolation_bars_resample_objects_captures_and_prefix_invariance(
    tmp_path: Path,
) -> None:
    """Contract: F08 replay blocks future bars, resampled ticks, objects, and captures.

    Defect caught: Post-cursor bars/ticks leaking via 1m->5m resampling, drawings, or live PNG.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m1_key = StorageDatasetKey("topstepx", False, CID_MES, "1m")

        # 10 one-minute bars spanning two 5m buckets: [0, 300) and [300, 600).
        one_min_bars = [
            _make_bar(
                BASE_TS + i * 60,
                5900.0 + i,
                5901.0 + i,
                5899.0 + i,
                5900.5 + i,
                100.0,
            )
            for i in range(10)
        ]
        await parquet_store.upsert_bars(m1_key, one_min_bars, root_symbol="MES")

        # Replay without replay_cursor_time must be rejected.
        bad_ctx = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                    }
                ]
            },
        )
        assert bad_ctx.status_code == 422

        # Cursor sits mid-bucket at BASE_TS + 120 (minute 2 of the first 5m bar [0..240]).
        cursor_t = BASE_TS + 120
        ok_ctx = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_t,
                        "selected_object_ids": ["past-draw", "future-draw"],
                    }
                ],
            },
        )
        assert ok_ctx.status_code == 200

        mcp: McpServer = app.state.mcp_server
        # Caller attempting to pass replay_cursor_time > pane.replay_cursor_time cannot bypass F08.
        resampled = await mcp.call_tool(
            "get_bars",
            {
                "pane_id": "pane-1",
                "timeframe": "5m",
                "resample_from": "1m",
                "include_partial": True,
                "replay_cursor_time": BASE_TS + 540,
            },
        )
        assert resampled["isError"] is False
        bars_out = resampled["structuredContent"]["bars"]
        assert len(bars_out) == 1
        assert bars_out[0]["time"] == BASE_TS
        # Only minutes 0..2 (high=5903.0, close=5902.5, vol=300) contribute—never 3..4!
        assert bars_out[0]["high"] == pytest.approx(5903.0)
        assert bars_out[0]["close"] == pytest.approx(5902.5)
        assert bars_out[0]["volume"] == pytest.approx(300.0)
        assert bars_out[0]["is_closed"] is False

        # Prefix invariance: mutate bars strictly > cursor_t, verify identical resampled prefix.
        mutated_future = [
            _make_bar(BASE_TS + 180, 6100.0, 6200.0, 6090.0, 6150.0, 9999.0),
            _make_bar(BASE_TS + 240, 6150.0, 6250.0, 6140.0, 6200.0, 9999.0),
        ]
        await parquet_store.upsert_bars(m1_key, mutated_future, root_symbol="MES")
        resampled_after = await mcp.call_tool(
            "get_bars",
            {
                "pane_id": "pane-1",
                "timeframe": "5m",
                "resample_from": "1m",
                "include_partial": True,
            },
        )
        assert resampled_after["structuredContent"]["bars"] == bars_out

        # Seed a past drawing and a future drawing via CommandService (UI prior state).
        cmd_svc = app.state.command_service
        await cmd_svc.execute_command(
            "MES",
            {
                "action": "batch",
                "expected_revision": 0,
                "contract_id": CID_MES,
                "pane_id": "pane-1",
                "created_by": "user",
                "operations": [
                    {
                        "action": "create",
                        "drawing": {
                            "id": "past-draw",
                            "type": "hline",
                            "source_bar_refs": [BASE_TS],
                            "coordinates": {
                                "anchors": [{"role": "level", "time": BASE_TS, "price": 5900.0}]
                            },
                            "metadata": {"detected_at_time": BASE_TS + 60},
                        },
                    },
                    {
                        "action": "create",
                        "drawing": {
                            "id": "future-draw",
                            "type": "hline",
                            "source_bar_refs": [BASE_TS + 300],
                            "coordinates": {
                                "anchors": [
                                    {"role": "level", "time": BASE_TS + 300, "price": 5950.0}
                                ]
                            },
                            "metadata": {"detected_at_time": BASE_TS + 300},
                        },
                    },
                ],
            },
        )

        # list_chart_objects and get_selected_objects hide future-draw.
        objs_res = await mcp.call_tool("list_chart_objects", {"pane_id": "pane-1"})
        assert [d["id"] for d in objs_res["structuredContent"]["drawings"]] == ["past-draw"]

        sel_res = await mcp.call_tool("get_selected_objects", {"pane_id": "pane-1"})
        assert sel_res["structuredContent"]["selected_object_ids"] == ["past-draw"]

        # Agent cannot create/update/delete objects referencing > cursor_t or hidden future objects.
        future_create = await mcp.call_tool(
            "create_chart_objects",
            {
                "pane_id": "pane-1",
                "expected_revision": 1,
                "objects": [
                    {
                        "type": "hline",
                        "source_bar_refs": [BASE_TS + 300],
                        "coordinates": {
                            "anchors": [{"role": "level", "time": BASE_TS + 300, "price": 5999.0}]
                        },
                    }
                ],
            },
        )
        assert future_create["isError"] is True
        assert future_create["structuredContent"]["code"] == "validation_error"

        future_del = await mcp.call_tool(
            "delete_chart_objects",
            {"pane_id": "pane-1", "expected_revision": 1, "object_ids": ["future-draw"]},
        )
        assert future_del["isError"] is True
        assert future_del["structuredContent"]["code"] == "validation_error"

        # Capture suppression: live capture or post-cursor capture is suppressed during replay.
        live_cap = await client.post(
            "/api/agent/capture",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "image_data_url": TINY_PNG_DATA_URL,
                "width": 800,
                "height": 600,
                "playback_mode": "live",
            },
        )
        assert live_cap.status_code == 200
        cap_suppressed = await mcp.call_tool("capture_chart", {"pane_id": "pane-1"})
        cap_sc = cap_suppressed["structuredContent"]
        assert cap_sc["source_of_truth"] == "structured_time_price_json"
        assert cap_sc["supplementary_visual_only"] is True
        assert cap_sc["capture"] is None

        # Replay capture <= cursor_t IS returned.
        replay_cap = await client.post(
            "/api/agent/capture",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "image_data_url": TINY_PNG_DATA_URL,
                "width": 800,
                "height": 600,
                "playback_mode": "replay",
                "replay_cursor_time": cursor_t,
            },
        )
        assert replay_cap.status_code == 200
        cap_ok = await mcp.call_tool("capture_chart", {"pane_id": "pane-1"})
        assert cap_ok["structuredContent"]["capture"]["replay_cursor_time"] == cursor_t


async def test_mandatory_indicator_gate_and_corrupted_coverage_rejection(tmp_path: Path) -> None:
    """Contract: validate->preview->apply rejects unpreviewed/modified specs & CORRUPTED data.

    Defect caught: Bypassing preview gate, applying modified spec, or running on CORRUPTED bars.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        sqlite_store = app.state.sqlite_store
        m5_key = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        bars = _sample_5m_bars(BASE_TS, 8)
        await parquet_store.upsert_bars(m5_key, bars, root_symbol="MES")

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                    }
                ],
            },
        )

        spec = {
            "indicator_id": "fvg-live-1",
            "name": "Bull FVG Live",
            "mode": "live_indicator",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
        }

        # Apply before validate/preview -> 409 indicator_workflow_order.
        premature = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
        )
        assert premature.status_code == 409
        assert premature.json()["detail"]["code"] == "indicator_workflow_order"

        # Step 1: validate
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        val_data = val_resp.json()
        assert val_data["valid"] is True
        digest = val_data["spec_digest"]

        # Step 2: preview
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert prev_resp.status_code == 200
        prev_data = prev_resp.json()
        assert len(prev_data["boxes"]) >= 1
        preview_token = prev_data["preview_token"]

        # Modified spec after preview must fail 409.
        modified_spec = dict(spec)
        modified_spec["name"] = "Modified FVG"
        mod_apply = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": modified_spec,
                "preview_token": preview_token,
            },
        )
        assert mod_apply.status_code == 409

        # Step 3: apply live_indicator -> active indicator registered + removable.
        apply_resp = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "preview_token": preview_token,
            },
        )
        assert apply_resp.status_code == 200
        assert apply_resp.json()["applied"] is True
        assert apply_resp.json()["indicator_id"] == "fvg-live-1"

        ind_list = await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        assert ind_list.status_code == 200
        assert [i["indicator_id"] for i in ind_list.json()["indicators"]] == ["fvg-live-1"]

        del_resp = await client.delete(
            "/api/agent/indicators/fvg-live-1",
            headers=csrf,
            params={"pane_id": "pane-1"},
        )
        assert del_resp.status_code == 200
        assert del_resp.json()["indicators"] == []

        # one_off_draw commits through CommandService OCC.
        one_off_spec = {
            "indicator_id": "fvg-draw-1",
            "name": "Bull FVG Draw",
            "mode": "one_off_draw",
            "detection_rule": {"kind": "fvg", "direction": "bullish", "min_gap_ticks": 1.0},
        }
        v2 = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": one_off_spec},
        )
        assert v2.status_code == 200
        p2 = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": one_off_spec},
        )
        assert p2.status_code == 200
        a2 = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": one_off_spec,
                "expected_revision": 0,
            },
        )
        assert a2.status_code == 200
        assert a2.json()["mode"] == "one_off_draw"
        assert a2.json()["scope_revision"] == 1
        assert len(a2.json()["affected_ids"]) >= 1

        # CORRUPTED coverage blocks indicator preview/eval (R04).
        await sqlite_store.record_coverage(
            m5_key,
            BASE_TS,
            BASE_TS + 1500,
            status="CORRUPTED",
            quarantined_count=2,
        )
        corrupt_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
        )
        assert corrupt_prev.status_code == 422
        assert corrupt_prev.json()["detail"]["code"] == "DataQualityError"


async def test_tier2_sandbox_fails_closed_when_disabled_or_runtime_absent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Tier 2 custom Python fails closed (403/503) with zero host fallback.

    Defect caught: Executing arbitrary Python on host when disabled or container runtime missing.
    """
    sentinel = tmp_path / "pwned_sentinel.txt"
    code = (
        "def compute_indicator(bars, params=None):\n"
        f"    open({str(sentinel)!r}, 'w').write('executed')\n"
        "    return {'lines': [], 'markers': [], 'boxes': []}\n"
    )
    bars = _sample_5m_bars(BASE_TS, 5)
    inst = INSTRUMENTS["MES"]

    # 1) Disabled by default -> SandboxDisabledError + sentinel absent.
    disabled_runner = SandboxRunner(Settings(agent_custom_code_enabled=False))
    with pytest.raises(SandboxDisabledError):
        await disabled_runner.run_custom_indicator(code, bars, {}, inst)
    assert not sentinel.exists()

    # 2) Enabled, but docker/podman unavailable -> SandboxUnavailableError + sentinel absent.
    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda _name: None)
    unavailable_runner = SandboxRunner(
        Settings(agent_custom_code_enabled=True, agent_sandbox_runtime="auto")
    )
    with pytest.raises(SandboxUnavailableError):
        await unavailable_runner.run_custom_indicator(code, bars, {}, inst)
    assert not sentinel.exists()

    # HTTP route checks 403 when disabled and 503 when enabled without runtime.
    async with _async_client(tmp_path, agent_custom_code_enabled=False) as (client, app):
        csrf = await _login(client)
        await app.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "root_symbol": "MES", "contract_id": CID_MES}]},
        )
        val = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "custom_code", "code": code},
        )
        assert val.status_code == 200
        assert val.json()["valid"] is True
        prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "custom_code", "code": code},
        )
        assert prev.status_code == 403
        assert prev.json()["detail"]["code"] == "sandbox_disabled"
        assert not sentinel.exists()

    async with _async_client(tmp_path / "rt", agent_custom_code_enabled=True) as (client2, app2):
        csrf2 = await _login(client2)
        await app2.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        await client2.put(
            "/api/agent/context",
            headers=csrf2,
            json={"panes": [{"pane_id": "pane-1", "root_symbol": "MES", "contract_id": CID_MES}]},
        )
        await client2.post(
            "/api/agent/indicators/validate",
            headers=csrf2,
            json={"tier": "custom_code", "code": code},
        )
        prev2 = await client2.post(
            "/api/agent/indicators/preview",
            headers=csrf2,
            json={"pane_id": "pane-1", "tier": "custom_code", "code": code},
        )
        assert prev2.status_code == 503
        assert prev2.json()["detail"]["code"] == "sandbox_unavailable"
        assert not sentinel.exists()


async def test_tier2_sandbox_isolation_flags_env_timeout_overflow_causality_and_health(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Tier 2 sandbox enforces flags, secret stripping, timeout/cap kills, F08, R02.

    Defect caught: Secret env leak, missing isolation flags, orphaned timeout, or loop block.
    """
    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setenv("TOPSTEPX_API_KEY", "topstepx-super-secret-value-123456")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "999999:telegram-super-secret-token")
    monkeypatch.setenv("APP_PASSWORD_HASH", "argon2-secret-hash")
    monkeypatch.setenv("APP_SESSION_SECRET", "session-secret-value")

    import subprocess

    real_subprocess_run = subprocess.run
    rm_invocations: list[list[str]] = []

    def _spy_subprocess_run(cmd: Any, *args: Any, **kwargs: Any) -> Any:
        if isinstance(cmd, (list, tuple)) and len(cmd) >= 3 and cmd[1:3] == ["rm", "-f"]:
            rm_invocations.append(list(cmd))
            return subprocess.CompletedProcess(cmd, 0, b"", b"")
        return real_subprocess_run(cmd, *args, **kwargs)

    monkeypatch.setattr("app.agent.sandbox.subprocess.run", _spy_subprocess_run)

    bars = _sample_5m_bars(BASE_TS, 5)
    inst = INSTRUMENTS["MES"]
    executor = _PythonIsolatedContainerExecutor()
    settings = Settings(
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        agent_sandbox_timeout_sec=1.5,
        agent_sandbox_max_output_bytes=2048,
    )
    runner = SandboxRunner(settings, container_executor=executor)

    good_code = (
        "def compute_indicator(bars, params=None):\n"
        "    pts = [{'time': b['time'], 'value': b['close'] + 1.0} for b in bars]\n"
        "    return {'lines': [{'id': 'c1', 'points': pts}], 'markers': [], 'boxes': []}\n"
    )
    res = await runner.run_custom_indicator(
        good_code,
        bars,
        {"offset": 1.0},
        inst,
        max_allowed_time=bars[-1].time,
    )
    assert len(res["lines"][0]["points"]) == 5

    # Verify hardened container CLI flags & zero host mounts.
    argv = executor.recorded_argv[0]
    for required_flag in (
        "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=256m",
        "--cpus=0.5",
        "--pids-limit=32",
    ):
        assert required_flag in argv
    assert "--user" in argv and argv[argv.index("--user") + 1] == "65534:65534"
    assert not any(
        flag == "-v" or flag.startswith(("--volume", "--mount", "--env-file"))
        for flag in argv
    )

    # Verify secret env stripping.
    for captured_env in executor.recorded_envs:
        upper_keys = {k.upper() for k in captured_env}
        assert "TOPSTEPX_API_KEY" not in upper_keys
        assert "TELEGRAM_BOT_TOKEN" not in upper_keys
        assert "APP_PASSWORD_HASH" not in upper_keys
        assert "APP_SESSION_SECRET" not in upper_keys

    # Causality violation (time > max_allowed_time) -> SandboxValidationError.
    future_code = (
        "def compute_indicator(bars, params=None):\n"
        "    t = bars[-1]['time'] + 600\n"
        "    return {\n"
        "        'lines': [],\n"
        "        'markers': [{'time': t, 'detected_at_time': t, 'text': 'leak'}],\n"
        "        'boxes': [],\n"
        "    }\n"
    )
    with pytest.raises(SandboxValidationError, match="F08 causality violation"):
        await runner.run_custom_indicator(
            future_code,
            bars,
            {},
            inst,
            max_allowed_time=bars[-1].time,
        )

    # Output byte cap overflow -> SandboxExecutionError.
    flood_code = (
        "def compute_indicator(bars, params=None):\n"
        "    pts = [{'time': bars[0]['time'], 'value': float(i)} for i in range(500)]\n"
        "    return {'lines': [{'id': 'flood', 'points': pts}], 'markers': [], 'boxes': []}\n"
    )
    with pytest.raises(SandboxExecutionError, match="max_output_bytes"):
        await runner.run_custom_indicator(
            flood_code,
            bars,
            {},
            inst,
            max_allowed_time=bars[-1].time,
        )

    # Timeout kill + event-loop /api/health responsiveness (< 0.5s while sleeping sandbox runs).
    slow_executor = _PythonIsolatedContainerExecutor()
    async with _async_client(
        tmp_path / "timeout_app",
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        agent_sandbox_timeout_sec=0.6,
        sandbox_container_executor=slow_executor,
    ) as (client, app):
        csrf = await _login(client)
        await app.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "root_symbol": "MES", "contract_id": CID_MES}]},
        )
        sleep_code = (
            "def compute_indicator(bars, params=None):\n"
            "    import time; time.sleep(5.0)\n"
            "    return {'lines': [], 'markers': [], 'boxes': []}\n"
        )
        await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "custom_code", "code": sleep_code},
        )
        preview_task = asyncio.create_task(
            client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={"pane_id": "pane-1", "tier": "custom_code", "code": sleep_code},
            )
        )
        await asyncio.to_thread(slow_executor.started_event.wait, 2.0)
        t0 = time.monotonic()
        health = await client.get("/api/health")
        health_elapsed = time.monotonic() - t0
        assert health.status_code == 200
        assert health_elapsed < 0.5
        prev_resp = await preview_task
        assert prev_resp.status_code == 504
        assert prev_resp.json()["detail"]["code"] == "sandbox_timeout"
        assert any(
            cmd[0] == "/usr/bin/docker"
            and cmd[1:3] == ["rm", "-f"]
            and cmd[3].startswith("topstep-sbx-")
            for cmd in rm_invocations
        )


async def test_mcp_jsonrpc_stdio_http_auth_csrf_status_and_redaction(tmp_path: Path) -> None:
    """Contract: MCP exposes 12 tools, JSON-RPC/stdio work, /api/agent enforces F01 & redacts.

    Defect caught: Missing tool, unauthenticated route bypass, or secret leak in status/errors.
    """
    secret_api_key = "topstepx-live-api-key-9876543210"
    async with _async_client(
        tmp_path,
        extra_settings={"topstepx_api_key": secret_api_key},
    ) as (client, app):
        # Unauthenticated /api/agent GET -> 401; POST -> 401; missing CSRF -> 403.
        assert (await client.get("/api/agent/context")).status_code == 401
        assert (await client.get("/api/agent/mcp/tools")).status_code == 401
        unauth_call = await client.post(
            "/api/agent/mcp/call",
            json={"name": "get_chart_context"},
        )
        assert unauth_call.status_code == 401

        csrf = await _login(client)
        no_csrf = await client.post("/api/agent/mcp/call", json={"name": "get_chart_context"})
        assert no_csrf.status_code == 403

        # Exact 12 MCP tools with strict additionalProperties=False.
        mcp: McpServer = app.state.mcp_server
        tools = mcp.list_tools()
        tool_names = [t["name"] for t in tools]
        expected_tool_names = [
            "get_chart_context",
            "get_bars",
            "list_chart_objects",
            "get_selected_objects",
            "create_chart_objects",
            "update_chart_objects",
            "delete_chart_objects",
            "capture_chart",
            "validate_indicator",
            "run_indicator_preview",
            "apply_indicator",
            "remove_indicator",
        ]
        assert tool_names == expected_tool_names
        assert len(tool_names) == 12
        for tool in tools:
            assert tool["inputSchema"].get("additionalProperties") is False
            assert "order" not in tool["name"].lower()
            assert "position" not in tool["name"].lower()

        # JSON-RPC 2.0 initialize, notifications/initialized, ping, tools/list, tools/call, errors.
        init_resp = await mcp.handle_jsonrpc({"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        assert isinstance(init_resp, dict)
        assert init_resp["result"]["serverInfo"]["name"] == "topstep-chart-mcp"

        notif_resp = await mcp.handle_jsonrpc(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        assert notif_resp is None

        bad_json = await mcp.handle_jsonrpc("{bad json")
        assert bad_json["error"]["code"] == -32700

        unknown_tool = await mcp.handle_jsonrpc(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "forbidden_unknown_tool", "arguments": {}},
            }
        )
        assert unknown_tool["error"]["code"] == -32601

        bad_params = await mcp.handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": "not-an-object"}
        )
        assert bad_params["error"]["code"] == -32602

        # Stdio serve_stdio roundtrip
        stdin_buf = io.StringIO(
            json.dumps({"jsonrpc": "2.0", "id": 10, "method": "ping"})
            + "\n"
            + json.dumps({"jsonrpc": "2.0", "id": 11, "method": "tools/list"})
            + "\n"
        )
        stdout_buf = io.StringIO()
        await mcp.serve_stdio(stdin_buf, stdout_buf)
        lines = [json.loads(line) for line in stdout_buf.getvalue().splitlines() if line.strip()]
        assert len(lines) == 2
        assert lines[0] == {"jsonrpc": "2.0", "id": 10, "result": {}}
        assert len(lines[1]["result"]["tools"]) == 12

        # Authenticated HTTP MCP mirror & /api/status agent summary (zero secrets).
        http_tools = await client.get("/api/agent/mcp/tools")
        assert http_tools.status_code == 200
        assert len(http_tools.json()["tools"]) == 12

        http_rpc = await client.post(
            "/api/agent/mcp",
            headers=csrf,
            json={
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/call",
                "params": {"name": "get_chart_context", "arguments": {}},
            },
        )
        assert http_rpc.status_code == 200
        assert http_rpc.json()["result"]["isError"] is False

        status_resp = await client.get("/api/status")
        assert status_resp.status_code == 200
        status_json = status_resp.json()
        assert "agent" in status_json
        assert status_json["agent"]["enabled"] is True
        assert status_json["agent"]["custom_code_enabled"] is False
        assert secret_api_key not in status_resp.text

        # Secret redaction in MCP error payload.
        err_call = await mcp.call_tool(
            "get_chart_context",
            {"pane_id": f"bad-{secret_api_key}"},
        )
        assert err_call["isError"] is True
        assert secret_api_key not in json.dumps(err_call)


class _DummyWsTransport:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        _ = (code, reason)


async def test_ws_broadcasts_and_agent_disabled_kill_switch(tmp_path: Path) -> None:
    """Contract: WS broadcasts context/indicator updates and AGENT_ENABLED=false returns 503.

    Defect caught: Missing WS agent events or kill-switch failing to block /api/agent & MCP.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        bars = _sample_5m_bars(BASE_TS, 6)
        await app.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        transport = _DummyWsTransport()
        session = app.state.ws_broadcaster.register(transport)
        try:
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": "5m",
                        }
                    ]
                },
            )
            spec = {
                "indicator_id": "ema-ws-1",
                "name": "EMA 3",
                "detection_rule": {"kind": "ema", "period": 3},
            }
            await client.post(
                "/api/agent/indicators/validate",
                headers=csrf,
                json={"tier": "rule_spec", "rule_spec": spec},
            )
            await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
            )
            await client.post(
                "/api/agent/indicators/apply",
                headers=csrf,
                json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
            )
            await client.delete(
                "/api/agent/indicators/ema-ws-1",
                headers=csrf,
                params={"pane_id": "pane-1"},
            )
            await asyncio.sleep(0.05)
            event_types = [msg["type"] for msg in transport.sent]
            assert "agent_context_update" in event_types
            assert event_types.count("agent_indicators_update") == 2
        finally:
            await app.state.ws_broadcaster.unregister(session.client_id)

    async with _async_client(tmp_path / "disabled", agent_enabled=False) as (client2, app2):
        await _login(client2)
        assert (await client2.get("/api/agent/context")).status_code == 503
        assert (await client2.get("/api/agent/mcp/tools")).status_code == 503
        mcp_res = await app2.state.mcp_server.call_tool("get_chart_context", {})
        assert mcp_res["isError"] is True
        assert mcp_res["structuredContent"]["code"] == "agent_disabled"


async def test_p2_001_005_006_cached_midbucket_coverage_and_bounded_resample(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Mid-bucket replay hides/reconstructs 5m cache, checks gaps, bounds resample.

    Defect caught: Cached 5m bar leaking future 1m ticks, partial coverage marked complete,
    or unbounded 1m history read blocking event loop.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        sqlite_store = app.state.sqlite_store
        m1_key = StorageDatasetKey("topstepx", False, CID_MES, "1m")
        m5_key = StorageDatasetKey("topstepx", False, CID_MES, "5m")

        # 1) P2-001 with 1m source bars: cached 5m bar at BASE_TS has high=5999 (from minute 4),
        #    while 1m bars 0..2 have high=5903.0, volume=300.0.
        cached_5m = [_make_bar(BASE_TS, 5900.0, 5999.0, 5899.0, 5950.0, 900.0)]
        one_min = [
            _make_bar(BASE_TS + i * 60, 5900.0 + i, 5901.0 + i, 5899.0 + i, 5900.5 + i, 100.0)
            for i in range(5)
        ]
        await parquet_store.upsert_bars(m5_key, cached_5m, root_symbol="MES")
        await parquet_store.upsert_bars(m1_key, one_min, root_symbol="MES")

        cursor_t = BASE_TS + 120
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_t,
                    }
                ]
            },
        )
        mcp: McpServer = app.state.mcp_server
        # Calling get_bars WITHOUT resample_from must reconstruct strictly from 1m 0..2.
        direct_res = await mcp.call_tool(
            "get_bars",
            {"pane_id": "pane-1", "include_partial": True},
        )
        assert direct_res["isError"] is False
        bars_out = direct_res["structuredContent"]["bars"]
        assert len(bars_out) == 1
        assert bars_out[0]["time"] == BASE_TS
        assert bars_out[0]["high"] == pytest.approx(5903.0)
        assert bars_out[0]["volume"] == pytest.approx(300.0)
        assert bars_out[0]["is_closed"] is False

        # 2) P2-001 without 1m bars for a different contract (MNQ): straddling cached 5m excluded.
        mnq_5m_key = StorageDatasetKey("topstepx", False, CID_MNQ, "5m")
        await parquet_store.upsert_bars(
            mnq_5m_key,
            [_make_bar(BASE_TS, 20000.0, 20100.0, 19950.0, 20080.0, 500.0)],
            root_symbol="MNQ",
        )
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": CID_MNQ,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_t,
                    }
                ]
            },
        )
        mnq_res = await mcp.call_tool(
            "get_bars",
            {"pane_id": "pane-2", "include_partial": True},
        )
        assert mnq_res["isError"] is False
        assert mnq_res["structuredContent"]["bars"] == []

        # 3) P2-005: gapped COMPLETE intervals -> is_complete=False; contiguous -> True.
        await sqlite_store.record_coverage(m1_key, BASE_TS, BASE_TS + 60, status="COMPLETE")
        await sqlite_store.record_coverage(m1_key, BASE_TS + 180, BASE_TS + 240, status="COMPLETE")
        q_gapped = await mcp.call_tool(
            "get_bars",
            {
                "pane_id": "pane-1",
                "timeframe": "5m",
                "resample_from": "1m",
                "start_time": BASE_TS,
                "end_time": BASE_TS + 240,
                "include_partial": True,
            },
        )
        assert q_gapped["structuredContent"]["quality"]["is_complete"] is False

        await sqlite_store.record_coverage(m1_key, BASE_TS, BASE_TS + 300, status="COMPLETE")
        await sqlite_store.record_coverage(m5_key, BASE_TS, BASE_TS + 300, status="COMPLETE")
        q_full = await mcp.call_tool(
            "get_bars",
            {
                "pane_id": "pane-1",
                "timeframe": "5m",
                "resample_from": "1m",
                "start_time": BASE_TS,
                "end_time": BASE_TS + 240,
                "include_partial": True,
            },
        )
        assert q_full["structuredContent"]["quality"]["is_complete"] is True

        # 4) P2-006: bounded source_limit on large 1m history + non-blocking concurrent /api/health.
        large_1m = [
            _make_bar(BASE_TS + 600 + i * 60, 5910.0, 5912.0, 5909.0, 5911.0, 50.0)
            for i in range(60)
        ]
        await parquet_store.upsert_bars(m1_key, large_1m, root_symbol="MES")
        end_large = BASE_TS + 600 + 59 * 60
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                        "replay_cursor_time": end_large,
                    }
                ]
            },
        )
        recorded_limits: list[int | None] = []
        orig_read_bars = parquet_store.read_bars

        async def _spy_read_bars(*args: Any, **kwargs: Any) -> list[OHLCVBar]:
            recorded_limits.append(kwargs.get("limit"))
            return await orig_read_bars(*args, **kwargs)

        monkeypatch.setattr(parquet_store, "read_bars", _spy_read_bars)
        bars_task = asyncio.create_task(
            mcp.call_tool(
                "get_bars",
                {"pane_id": "pane-1", "timeframe": "5m", "resample_from": "1m", "limit": 2},
            )
        )
        t0 = time.monotonic()
        health = await client.get("/api/health")
        assert health.status_code == 200
        assert (time.monotonic() - t0) < 0.5
        bounded_res = await bars_task
        assert bounded_res["isError"] is False
        assert len(bounded_res["structuredContent"]["bars"]) == 2
        assert len(recorded_limits) == 1
        assert recorded_limits[0] is not None
        assert recorded_limits[0] <= app.state.settings.agent_sandbox_max_bars


async def test_concurrency_toctou_atomic_context_resolved_contract_and_stop_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Context/sandbox guards prevent TOCTOU, partial updates, lost contracts, stop race.

    Defect caught: Stale indicator committed after pane symbol switch, partial update_context
    mutation on error, lost explicit contract_id, or container launched after SandboxRunner.stop().
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        bars = _sample_5m_bars(BASE_TS, 6)
        await app.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        set_tf = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "root_symbol": "MES", "timeframe": "5m"}]},
        )
        assert set_tf.status_code == 200
        # P1-003 / P2-004: atomic rollback of update_context on invalid 2nd pane / active_pane_id.
        before_ctx = (await client.get("/api/agent/context")).json()
        bad_multi = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {"pane_id": "pane-1", "root_symbol": "MNQ"},
                    {"pane_id": "pane-2", "root_symbol": "BAD_SYM"},
                ]
            },
        )
        assert bad_multi.status_code == 422
        after_bad = (await client.get("/api/agent/context")).json()
        assert after_bad["context_revision"] == before_ctx["context_revision"]
        assert after_bad["panes"][0]["root_symbol"] == "MES"

        bad_active = await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-missing",
                "panes": [{"pane_id": "pane-1", "root_symbol": "MNQ"}],
            },
        )
        assert bad_active.status_code == 404
        after_active = (await client.get("/api/agent/context")).json()
        assert after_active["context_revision"] == before_ctx["context_revision"]
        assert after_active["panes"][0]["root_symbol"] == "MES"

        # P1-005: pane with contract_id=None + explicit contract_id in preview/apply retains output.
        spec = {
            "indicator_id": "ema-explicit-cid",
            "name": "EMA Explicit CID",
            "detection_rule": {"kind": "ema", "period": 3},
        }
        assert (
            await client.post(
                "/api/agent/indicators/validate",
                headers=csrf,
                json={"tier": "rule_spec", "rule_spec": spec},
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "contract_id": CID_MES,
                },
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/agent/indicators/apply",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "contract_id": CID_MES,
                },
            )
        ).status_code == 200
        inds = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        assert len(inds["indicators"]) == 1
        assert len(inds["indicators"][0]["outputs"]["lines"][0]["points"]) == 4

        # P2-002 / P1-001: TOCTOU race between apply_indicator and update_context symbol switch.
        ctx_svc = app.state.chart_context_service
        eval_entered = asyncio.Event()
        release_eval = asyncio.Event()
        from app.engine.indicators import evaluate_rule_spec as real_eval

        def _slow_eval(*args: Any, **kwargs: Any) -> dict[str, Any]:
            eval_entered.set()
            while not release_eval.is_set():
                time.sleep(0.01)
            return real_eval(*args, **kwargs)

        monkeypatch.setattr("app.agent.context_service.evaluate_rule_spec", _slow_eval)
        apply_task = asyncio.create_task(
            ctx_svc.apply_indicator(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                contract_id=CID_MES,
                indicator_id="ema-toctou",
            )
        )
        await eval_entered.wait()
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "root_symbol": "MNQ"}]},
        )
        release_eval.set()
        with pytest.raises(IndicatorWorkflowOrderError):
            await apply_task
        mnq_inds = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        assert mnq_inds["indicators"] == []

    # P1-004: SandboxRunner.stop() racing with probe_runtime fails closed and skips executor.run.
    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda name: f"/usr/bin/{name}")
    probe_entered = threading.Event()
    release_probe = threading.Event()
    run_calls: list[list[str]] = []

    class _RacingExecutor:
        def probe(self, runtime_bin: str, *, env: dict[str, str], timeout_sec: float) -> bool:
            _ = (runtime_bin, env, timeout_sec)
            probe_entered.set()
            release_probe.wait(timeout=2.0)
            return True

        def run(self, argv: list[str], **kwargs: Any) -> ContainerExecutionResult:
            _ = kwargs
            run_calls.append(list(argv))
            return ContainerExecutionResult(0, b'{"lines":[],"markers":[],"boxes":[]}', b"")

    race_runner = SandboxRunner(
        Settings(agent_custom_code_enabled=True, agent_sandbox_runtime="docker"),
        container_executor=_RacingExecutor(),
    )
    code = (
        "def compute_indicator(bars, params=None):\n"
        "    return {'lines':[],'markers':[],'boxes':[]}\n"
    )
    run_task = asyncio.create_task(
        race_runner.run_custom_indicator(code, _sample_5m_bars(BASE_TS, 3), {}, INSTRUMENTS["MES"])
    )
    await asyncio.to_thread(probe_entered.wait, 2.0)
    stop_task = asyncio.create_task(race_runner.stop())
    await asyncio.sleep(0.05)
    release_probe.set()
    await stop_task
    with pytest.raises(SandboxUnavailableError, match="stopped"):
        await run_task
    assert run_calls == []


async def test_live_mcp_loopback_bridge_and_stdio_cli_fail_closed(tmp_path: Path) -> None:
    """Contract: _run_stdio_cli shares live replay/indicators/WS via bridge and fails closed.

    Defect caught: Stdio CLI creating isolated workspace bypassing replay cursor or missing WS sync.
    """
    data_dir = tmp_path / "data"
    bridge_path = data_dir / BRIDGE_FILENAME

    # 1) Offline without --standalone -> fail closed on tools/call (-32002).
    offline_in = io.StringIO(
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "get_chart_context", "arguments": {}},
            }
        )
        + "\n"
    )
    offline_out = io.StringIO()
    await _run_stdio_cli(["--data-dir", str(data_dir)], stdin=offline_in, stdout=offline_out)
    offline_resp = json.loads(offline_out.getvalue().strip())
    assert offline_resp["error"]["code"] == -32002
    assert "Live backend MCP bridge unavailable" in offline_resp["error"]["message"]

    # 2) Live app lifespan starts bridge, shares replay_cursor_time, indicators, and WS broadcasts.
    async with _async_client(tmp_path) as (client, app):
        assert bridge_path.is_file()
        bridge_data = json.loads(bridge_path.read_text(encoding="utf-8"))
        assert bridge_data["host"] == "127.0.0.1"

        # Bad auth token on bridge is rejected (-32001).
        reader, writer = await asyncio.open_connection(bridge_data["host"], bridge_data["port"])
        try:
            bad_frame = json.dumps(
                {
                    "auth_token": "wrong-token",
                    "request": {"jsonrpc": "2.0", "id": 7, "method": "ping"},
                }
            )
            writer.write((bad_frame + "\n").encode("utf-8"))
            await writer.drain()
            raw_err = await reader.readline()
            err_frame = json.loads(raw_err.decode("utf-8"))
            assert err_frame["response"]["error"]["code"] == -32001
        finally:
            writer.close()
            await writer.wait_closed()

        csrf = await _login(client)
        bars = _sample_5m_bars(BASE_TS, 6)
        await app.state.parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars,
            root_symbol="MES",
        )
        cursor_t = bars[3].time
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_t,
                    }
                ],
            },
        )
        spec = {
            "indicator_id": "ema-bridge-1",
            "name": "EMA Bridge",
            "detection_rule": {"kind": "ema", "period": 2},
        }
        await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
        )
        await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={"pane_id": "pane-1", "tier": "rule_spec", "rule_spec": spec},
        )
        await client.post(
            "/api/agent/capture",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "image_data_url": TINY_PNG_DATA_URL,
                "width": 640,
                "height": 480,
                "playback_mode": "replay",
                "replay_cursor_time": cursor_t,
            },
        )

        transport = _DummyWsTransport()
        ws_session = app.state.ws_broadcaster.register(transport)
        try:
            stdio_reqs = [
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "get_chart_context", "arguments": {"pane_id": "pane-1"}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "get_bars", "arguments": {"pane_id": "pane-1"}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "create_chart_objects",
                        "arguments": {
                            "pane_id": "pane-1",
                            "expected_revision": 0,
                            "objects": [
                                {
                                    "id": "stdio-hline-1",
                                    "type": "hline",
                                    "source_bar_refs": [bars[0].time],
                                    "coordinates": {
                                        "anchors": [
                                            {
                                                "role": "level",
                                                "time": bars[0].time,
                                                "price": 5905.0,
                                            }
                                        ]
                                    },
                                }
                            ],
                        },
                    },
                },
            ]
            live_in = io.StringIO("\n".join(json.dumps(r) for r in stdio_reqs) + "\n")
            live_out = io.StringIO()
            await _run_stdio_cli(["--data-dir", str(data_dir)], stdin=live_in, stdout=live_out)
            resps = [json.loads(line) for line in live_out.getvalue().splitlines() if line.strip()]
            assert len(resps) == 3

            ctx_sc = resps[0]["result"]["structuredContent"]
            assert ctx_sc["has_capture"] is True
            assert [i["indicator_id"] for i in ctx_sc["active_indicators"]] == ["ema-bridge-1"]

            bars_sc = resps[1]["result"]["structuredContent"]
            assert bars_sc["replay_cursor_time"] == cursor_t
            assert all(b["time"] <= cursor_t for b in bars_sc["bars"])
            assert len(bars_sc["bars"]) == 4

            assert resps[2]["result"]["isError"] is False
            await asyncio.sleep(0.05)
            assert any(
                msg["type"] == "drawings_update"
                and msg["drawings"][0]["id"] == "stdio-hline-1"
                for msg in transport.sent
            )
        finally:
            await app.state.ws_broadcaster.unregister(ws_session.client_id)

    # Bridge file must be unlinked cleanly after app lifespan exits.
    assert not bridge_path.exists()


@pytest.mark.asyncio
async def test_bt7h_mtf_overlay_uses_canonical_405m_bars_and_replay_causality(
    tmp_path: Path,
) -> None:
    """Contract: ChartContextService evaluates bt7h using canonical 405m closed bars across
    15m/45m/135m/405m panes without replay look-ahead leaks.

    Defect caught: Evaluating bt7h on LTF 15m/45m/135m bars instead of 405m, chopping 405m
    history to display lookback, or revealing a 405m zone before activated_at_close_utc.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        # Build two consecutive 405m buckets from 15m bars (27 bars each = 54 bars) plus
        # two 15m bars into a 3rd 405m bucket:
        # - 405m bar1: [18:00 ET, 00:45 ET) -> Red (5920 -> 5900)
        # - 405m bar2: [00:45 ET, 07:30 ET) -> Green (5902 -> 5930), gaps from bar1.close=5900
        #   => BT_7H_LOW: bot=5900.0, top=5930.0, mid=5915.0, activated_at_close_utc = 07:30 ET
        # - 405m bar3 (in progress, unclosed at 07:45 ET): [07:30 ET, 14:15 ET)
        t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
        t_open_2 = t_close_1
        _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")

        m15_bars: list[OHLCVBar] = []
        # Bucket 1: 27 x 15m bars (net Red: open 5920, close 5900)
        for idx in range(27):
            ts = t_open_1 + idx * 900
            o = 5920.0 if idx == 0 else 5910.0
            c = 5900.0 if idx == 26 else 5912.0
            m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 50.0))

        # Bucket 2: 27 x 15m bars (net Green: open 5902, close 5930)
        for idx in range(27):
            ts = t_open_2 + idx * 900
            o = 5902.0 if idx == 0 else 5915.0
            c = 5930.0 if idx == 26 else 5917.0
            m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 60.0))

        # Bucket 3 partial 15m bars at t_close_2 and t_close_2 + 900 (future vs t_close_2 - 900)
        m15_bars.append(_make_bar(t_close_2, 5930.0, 5932.0, 5928.0, 5931.0, 40.0))
        m15_bars.append(_make_bar(t_close_2 + 900, 5931.0, 5935.0, 5929.0, 5934.0, 40.0))

        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        assert val_resp.json()["valid"] is True
        digest = val_resp.json()["spec_digest"]

        # 1. Evaluate across 15m, 45m, 135m, 405m in live mode -> identical 405m BT_7H_LOW bounds.
        for pane_tf in ("15m", "45m", "135m", "405m"):
            ctx_resp = await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": pane_tf,
                            "playback_mode": "live",
                        }
                    ],
                },
            )
            assert ctx_resp.status_code == 200

            prev_resp = await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "spec_digest": digest,
                },
            )
            assert prev_resp.status_code == 200
            prev_body = prev_resp.json()
            assert prev_body["bar_count"] == 2
            assert len(prev_body["boxes"]) == 1
            box = prev_body["boxes"][0]
            assert box["kind"] == "bt7h_low"
            assert box["bottom"] == pytest.approx(5902.0)
            assert box["top"] == pytest.approx(5930.0)
            assert box["midpoint"] == pytest.approx(5916.0)
            assert box["start_time"] == t_open_2
            assert box["detected_at_time"] == t_close_2
            assert box["color"] == "#a855f7"
            assert box["invalidated"] is False

        # 2. Replay causality on 15m: 15m bar before t_close_2 MUST NOT leak the zone.
        pre_close_cursor = t_close_2 - 900
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": pre_close_cursor,
                    }
                ],
            },
        )
        pre_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert pre_prev.status_code == 200
        assert pre_prev.json()["boxes"] == []

        # 3. Replay causality at exact t_close_2: zone becomes visible & applies cleanly.
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": t_close_2,
                    }
                ],
            },
        )
        at_close_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert at_close_prev.status_code == 200
        at_boxes = at_close_prev.json()["boxes"]
        assert len(at_boxes) == 1
        assert at_boxes[0]["detected_at_time"] == t_close_2
        assert at_boxes[0]["end_time"] <= t_close_2

        app_resp = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
                "preview_token": at_close_prev.json()["preview_token"],
            },
        )
        assert app_resp.status_code == 200
        assert len(app_resp.json()["outputs"]["boxes"]) == 1


@pytest.mark.asyncio
async def test_bt7h_preserves_full_contract_405m_prefix_beyond_max_bars_and_rewind_close_causality(
    tmp_path: Path,
) -> None:
    """Contract: Canonical 405m loading ignores agent_sandbox_max_bars chopping, propagates
    history_truncated, and replay filtering clamps BT_7H boxes until invalidated_at_close_utc.

    Defect caught: Losing early 405m BT_7H zones when source 15m bars exceed max_bars,
    or prematurely showing invalidated=True inside [closed_by_bar_time_utc, invalidated_at_close).
    """
    async with _async_client(
        tmp_path,
        extra_settings={"agent_sandbox_max_bars": 40},
    ) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        sqlite_store = app.state.sqlite_store
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        # 3 consecutive 405m buckets from 81 x 15m bars (> agent_sandbox_max_bars=40!):
        # - 405m bar1: [18:00 ET, 00:45 ET) -> Red (5920 -> 5900)
        # - 405m bar2: [00:45 ET, 07:30 ET) -> Green (5902 -> 5930) => LOW [5900, 5930], mid=5915
        # - 405m bar3: [07:30 ET, 14:15 ET) -> Red (5930 -> 5910) => closes LOW at t_close_3
        t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
        t_open_2 = t_close_1
        _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
        t_open_3 = t_close_2
        _, t_close_3 = bucket_bounds(t_open_3, "405m", root_symbol="MES")

        m15_bars: list[OHLCVBar] = []
        for idx in range(27):
            ts = t_open_1 + idx * 900
            o = 5920.0 if idx == 0 else 5910.0
            c = 5900.0 if idx == 26 else 5912.0
            m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 50.0))
        for idx in range(27):
            ts = t_open_2 + idx * 900
            o = 5902.0 if idx == 0 else 5915.0
            c = 5930.0 if idx == 26 else 5917.0
            m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 60.0))
        for idx in range(27):
            ts = t_open_3 + idx * 900
            o = 5930.0 if idx == 0 else 5920.0
            c = 5910.0 if idx == 26 else 5918.0
            m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 55.0))

        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")
        await sqlite_store.record_coverage(
            m15_key,
            t_open_1,
            t_close_3,
            status="TRUNCATED",
            truncated=True,
        )

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        # 1. Live mode on 15m with 81 source bars (> max_bars=40): earliest LOW zone MUST survive!
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        live_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert live_prev.status_code == 200
        live_body = live_prev.json()
        assert live_body["bar_count"] == 3
        assert live_body["history_truncated"] is True
        low_boxes = [b for b in live_body["boxes"] if b["kind"] == "bt7h_low"]
        assert len(low_boxes) == 1
        closed_low = low_boxes[0]
        assert closed_low["bottom"] == pytest.approx(5902.0)
        assert closed_low["top"] == pytest.approx(5930.0)
        assert closed_low["end_time"] == t_open_3
        assert closed_low["invalidated"] is True
        assert closed_low["invalidated_at_close_utc"] == t_close_3
        assert closed_low["history_truncated"] is True

        # 2. _filter_outputs_at_cursor rewind into [closed_by_bar_time_utc, invalidated_at_close)
        mid_closing_bar = t_open_3 + 1800
        assert t_open_3 <= mid_closing_bar < t_close_3
        rewound = _filter_outputs_at_cursor(
            {"lines": [], "markers": [], "boxes": [closed_low], "history_truncated": True},
            mid_closing_bar,
        )
        assert len(rewound["boxes"]) == 1
        assert rewound["boxes"][0]["invalidated"] is False
        assert rewound["boxes"][0]["end_time"] == mid_closing_bar
        assert rewound["boxes"][0]["invalidated_at_close_utc"] is None
        assert rewound["history_truncated"] is True

        # Malformed Tier-2 invalidated_at_close_utc must be skipped without TypeError/ValueError
        malformed_filtered = _filter_outputs_at_cursor(
            {
                "lines": [],
                "markers": [],
                "boxes": [
                    {
                        "kind": "custom_zone",
                        "direction": "bullish",
                        "top": 5930.0,
                        "bottom": 5900.0,
                        "midpoint": 5915.0,
                        "start_time": t_open_2,
                        "end_time": t_open_3,
                        "detected_at_time": t_close_2,
                        "invalidated_at_close_utc": "not-a-timestamp",
                    },
                    {
                        "kind": "custom_zone",
                        "direction": "bullish",
                        "top": 5930.0,
                        "bottom": 5900.0,
                        "midpoint": 5915.0,
                        "start_time": t_open_2,
                        "end_time": t_open_3,
                        "detected_at_time": t_close_2,
                        "invalidated_at_close_utc": True,
                    },
                ],
            },
            mid_closing_bar,
        )
        assert malformed_filtered["boxes"] == []

        at_invalidation = _filter_outputs_at_cursor(
            {"lines": [], "markers": [], "boxes": [closed_low], "history_truncated": True},
            t_close_3,
        )
        assert at_invalidation["boxes"][0]["invalidated"] is True
        assert at_invalidation["boxes"][0]["end_time"] == t_open_3

        # 3. End-to-end replay preview at mid_closing_bar and at t_close_3
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": mid_closing_bar,
                    }
                ],
            },
        )
        mid_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert mid_prev.status_code == 200
        mid_low = [b for b in mid_prev.json()["boxes"] if b["kind"] == "bt7h_low"][0]
        assert mid_low["invalidated"] is False
        # At on_bar_close cursor mid_closing_bar (exact open of [mid_closing_bar, +900)), the
        # straddling 15m bar is not yet closed, so right-edge anchors on the prior closed 15m bar.
        assert mid_low["end_time"] == mid_closing_bar - 900
        assert mid_low["invalidated_at_close_utc"] is None

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": t_close_3,
                    }
                ],
            },
        )
        close_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert close_prev.status_code == 200
        close_low = [b for b in close_prev.json()["boxes"] if b["kind"] == "bt7h_low"][0]
        assert close_low["invalidated"] is True
        assert close_low["end_time"] == t_open_3
        assert close_low["invalidated_at_close_utc"] == t_close_3


@pytest.mark.asyncio
async def test_bt7h_merges_older_1m_5m_prefix_with_newer_15m_and_direct_405m_bars(
    tmp_path: Path,
) -> None:
    """Contract: Canonical 405m loading merges 1m -> 5m -> 15m -> direct 405m without dropping
    older 1m/5m prefix zones when newer 15m or direct 405m bars arrive.

    Defect caught: Skipping 1m/5m prefix sources whenever 15m or direct 405m has any bars.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m5_key = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")

        # Bucket 1 (5m only): [18:00 ET, 00:45 ET) -> Red (5920 -> 5900)
        # Bucket 2 (5m only): [00:45 ET, 07:30 ET) -> Green (5902 -> 5930) => LOW [5900, 5930]
        # Bucket 3 (15m): [07:30 ET, 14:15 ET) -> Green above mid=5915 (5925 -> 5932)
        # Bucket 4 (direct 405m): [14:15 ET, 17:00 ET) -> Green above mid=5915 (5932 -> 5936)
        t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
        t_open_2 = t_close_1
        _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
        t_open_3 = t_close_2
        _, t_close_3 = bucket_bounds(t_open_3, "405m", root_symbol="MES")
        t_open_4 = t_close_3

        m5_bars: list[OHLCVBar] = []
        for idx in range(81):
            ts = t_open_1 + idx * 300
            o = 5920.0 if idx == 0 else 5910.0
            c = 5900.0 if idx == 80 else 5912.0
            m5_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 20.0))
        for idx in range(81):
            ts = t_open_2 + idx * 300
            o = 5902.0 if idx == 0 else 5916.0
            c = 5930.0 if idx == 80 else 5918.0
            m5_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 25.0))
        await parquet_store.upsert_bars(m5_key, m5_bars, root_symbol="MES")

        m15_bars = [
            _make_bar(
                t_open_3 + idx * 900,
                5925.0 if idx == 0 else 5928.0,
                5935.0,
                5922.0,
                5932.0 if idx == 26 else 5929.0,
                30.0,
            )
            for idx in range(27)
        ]
        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")
        await parquet_store.upsert_bars(
            m405_key,
            [_make_bar(t_open_4, 5932.0, 5938.0, 5930.0, 5936.0, 40.0)],
            root_symbol="MES",
        )

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert prev_resp.status_code == 200
        body = prev_resp.json()
        assert body["bar_count"] == 4
        low_boxes = [b for b in body["boxes"] if b["kind"] == "bt7h_low"]
        assert len(low_boxes) == 1
        assert low_boxes[0]["bottom"] == pytest.approx(5902.0)
        assert low_boxes[0]["top"] == pytest.approx(5930.0)
        assert low_boxes[0]["start_time"] == t_open_2
        assert low_boxes[0]["invalidated"] is False


@pytest.mark.asyncio
async def test_bt7h_bounded_eval_bootstraps_initial_state_across_45_closed_405m_bars(
    tmp_path: Path,
) -> None:
    """Contract: When closed 405m bars exceed agent_sandbox_max_bars=40 (e.g. 45 bars),
    ChartContextService folds prefix[:-40] into BT7HState, evaluates only the bounded 40-bar
    tail, preserves early ACTIVE zones, and flags history_truncated=True.

    Defect caught: Unbounded limit=None reads or losing early ACTIVE zones past max_bars.
    """
    async with _async_client(
        tmp_path,
        extra_settings={"agent_sandbox_max_bars": 40},
    ) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")

        # Build 45 consecutive closed 405m Globex bars starting Sun 2025-01-05 18:00 ET.
        bars_405m: list[OHLCVBar] = []
        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        while len(bars_405m) < 45:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            idx = len(bars_405m)
            if idx == 0:
                # Bar 0: Red (5920 -> 5900)
                bars_405m.append(_make_bar(b_open, 5920.0, 5922.0, 5898.0, 5900.0))
            elif idx == 1:
                # Bar 1: Green (5902 -> 5930) => ACTIVE LOW [5900, 5930], mid=5915
                bars_405m.append(_make_bar(b_open, 5902.0, 5932.0, 5900.0, 5930.0))
            else:
                # Bars 2..44: stay strictly above mid=5915 (5925 -> 5935)
                bars_405m.append(_make_bar(b_open, 5925.0, 5937.0, 5923.0, 5935.0))

            # Advance to next valid Globex 405m bucket open (skip weekend gap).
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                # Friday 17:00 ET -> Sunday 18:00 ET
                next_ts = int(
                    datetime(
                        ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ
                    ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "405m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert prev_resp.status_code == 200
        prev_body = prev_resp.json()
        assert prev_body["bar_count"] == 40
        assert prev_body["history_truncated"] is True
        low_boxes = [b for b in prev_body["boxes"] if b["kind"] == "bt7h_low"]
        assert len(low_boxes) == 1
        assert low_boxes[0]["bottom"] == pytest.approx(5902.0)
        assert low_boxes[0]["top"] == pytest.approx(5930.0)
        assert low_boxes[0]["start_time"] == bars_405m[1].time
        assert low_boxes[0]["history_truncated"] is True

        app_resp = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
                "preview_token": prev_body["preview_token"],
            },
        )
        assert app_resp.status_code == 200
        assert app_resp.json()["outputs"]["history_truncated"] is True
        assert len(app_resp.json()["outputs"]["boxes"]) == 1

        list_resp = await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        assert list_resp.status_code == 200
        ind_out = list_resp.json()["indicators"][0]["outputs"]
        assert ind_out["history_truncated"] is True
        assert len(ind_out["boxes"]) == 1
        assert ind_out["boxes"][0]["start_time"] == bars_405m[1].time


@pytest.mark.asyncio
async def test_bt7h_quarantines_corrupted_15m_to_405m_resample_overflow_and_blocks_eval(
    tmp_path: Path,
) -> None:
    """Contract: Post-resample Float64 overflow (1e308 + 1e308 volume) on 15m -> 405m is
    quarantined to SQLite quality issues / CORRUPTED coverage and fails with DataQualityError.

    Defect caught: Silently discarding ResampleResult.issues when loading 405m bars for BT_7H.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        sqlite_store = app.state.sqlite_store
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")

        t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")

        m15_bars = [
            _make_bar(t_open_1, 5910.0, 5912.0, 5908.0, 5911.0, 1e308),
            _make_bar(t_open_1 + 900, 5911.0, 5913.0, 5909.0, 5912.0, 1e308),
        ]
        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        fail_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert fail_resp.status_code == 422
        assert fail_resp.json()["detail"]["code"] == "DataQualityError"

        issues = await sqlite_store.list_quality_issues(m405_key)
        assert len(issues) == 1
        assert issues[0]["bar_time"] == t_open_1
        cov = await sqlite_store.get_coverage_intervals(m405_key)
        assert any(iv.status == "CORRUPTED" and iv.start_ts == t_open_1 for iv in cov)

        # Also test replay cursor path when 405m coverage isn't yet corrupted (use CID_MNQ).
        mnq_15m = StorageDatasetKey("topstepx", False, CID_MNQ, "15m")
        mnq_405m = StorageDatasetKey("topstepx", False, CID_MNQ, "405m")
        await parquet_store.upsert_bars(mnq_15m, m15_bars, root_symbol="MNQ")
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MNQ",
                        "contract_id": CID_MNQ,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": t_close_1,
                    }
                ],
            },
        )
        replay_fail = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert replay_fail.status_code == 422
        assert replay_fail.json()["detail"]["code"] == "DataQualityError"
        mnq_issues = await sqlite_store.list_quality_issues(mnq_405m)
        assert len(mnq_issues) == 1


@pytest.mark.asyncio
async def test_bt7h_incomplete_15m_boundary_fragment_does_not_overwrite_complete_5m_bucket(
    tmp_path: Path,
) -> None:
    """Contract: Partial/incomplete resampled 405m boundary buckets are excluded so a mid-bucket
    15m fragment never overwrites a complete 5m 405m bucket, and an uncovered leading mid-bucket
    fragment sets history_truncated=True.

    Defect caught: Partial 15m head/tail bars marked is_closed=True and overwriting complete 5m
    405m buckets during lowest-to-highest fidelity merge.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m5_key = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
        t_open_2 = t_close_1
        _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
        t_open_3 = t_close_2
        _, t_close_3 = bucket_bounds(t_open_3, "405m", root_symbol="MES")

        # 5m has complete Bucket 1 (Red 5920->5900) and complete Bucket 2 (Green 5902->5930).
        m5_bars: list[OHLCVBar] = []
        for idx in range(81):
            ts = t_open_1 + idx * 300
            o = 5920.0 if idx == 0 else 5910.0
            c = 5900.0 if idx == 80 else 5912.0
            m5_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 20.0))
        for idx in range(81):
            ts = t_open_2 + idx * 300
            o = 5902.0 if idx == 0 else 5916.0
            c = 5930.0 if idx == 80 else 5918.0
            m5_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 25.0))
        await parquet_store.upsert_bars(m5_key, m5_bars, root_symbol="MES")

        # 15m starts mid-bucket inside Bucket 2 (missing first 5 x 15m bars, conflicting 5800->5810)
        # followed by complete Bucket 3 (27 x 15m bars, Green 5925->5935).
        m15_bars = [
            _make_bar(t_open_2 + idx * 900, 5800.0, 5812.0, 5798.0, 5810.0, 15.0)
            for idx in range(5, 27)
        ] + [
            _make_bar(
                t_open_3 + idx * 900,
                5925.0 if idx == 0 else 5928.0,
                5936.0,
                5923.0,
                5935.0 if idx == 26 else 5930.0,
                30.0,
            )
            for idx in range(27)
        ]
        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert prev_resp.status_code == 200
        body = prev_resp.json()
        # Buckets 1, 2 (from complete 5m) and 3 (from complete 15m) -> 3 closed 405m bars.
        assert body["bar_count"] == 3
        # Bucket 2 was filled completely by 5m, so history_truncated remains False.
        assert body["history_truncated"] is False
        low_boxes = [b for b in body["boxes"] if b["kind"] == "bt7h_low"]
        assert len(low_boxes) == 1
        assert low_boxes[0]["bottom"] == pytest.approx(5902.0)
        assert low_boxes[0]["top"] == pytest.approx(5930.0)

        # Now test an uncovered leading mid-bucket 15m fragment on CID_MNQ (no 5m fallback):
        # Partial Bucket 2 is dropped and history_truncated=True is flagged.
        mnq_15m = StorageDatasetKey("topstepx", False, CID_MNQ, "15m")
        mnq_bars = m15_bars + [
            _make_bar(
                t_close_3 + idx * 900,
                5935.0,
                5940.0,
                5930.0,
                5938.0,
                25.0,
            )
            for idx in range(11)  # Complete [14:15, 17:00) bucket (11 x 15m bars)
        ]
        await parquet_store.upsert_bars(mnq_15m, mnq_bars, root_symbol="MNQ")
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MNQ",
                        "contract_id": CID_MNQ,
                        "timeframe": "15m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        mnq_prev = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert mnq_prev.status_code == 200
        mnq_body = mnq_prev.json()
        assert mnq_body["bar_count"] == 2
        assert mnq_body["history_truncated"] is True
        assert mnq_body["boxes"] == []


@pytest.mark.asyncio
async def test_bt7h_v2_context_right_edge_direct_405m_2_above_2_below_and_show_closed_default(
    tmp_path: Path,
) -> None:
    """Contract: ChartContextService defaults show_closed=False, caps chart overlay at 2-above
    + 2-below nearest to latest bar price, and extends right edge to newer direct_405m / 1m bars.

    Defect caught: Returning closed zones by default, returning >2 boxes per side, or leaving
    active box end_time on a stale 15m bar when direct_405m or 1m bars are newer.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        b_opens: list[int] = []
        while len(b_opens) < 10:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            b_opens.append(b_open)
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                next_ts = int(
                    datetime(
                        ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ
                    ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        # Build 9 closed 405m bars creating 1 CLOSED LOW + 3 stacked ACTIVE HIGHs + pending LOW.
        # Include a stale 15m bar at b_opens[1] and a newer unclosed direct_405m at b_opens[9].
        bars_405m = [
            _make_bar(b_opens[0], 6210.0, 6212.0, 6190.0, 6192.0),  # Red
            # Green -> LOW #0 (mid 6205.5, later closed)
            _make_bar(b_opens[1], 6193.0, 6220.0, 6192.0, 6218.0),
            # Red -> closes LOW #0, opens HIGH #1 [6198,6216] mid 6207
            _make_bar(b_opens[2], 6216.0, 6217.0, 6195.0, 6198.0),
            _make_bar(b_opens[3], 6145.0, 6162.0, 6140.0, 6160.0),  # Green
            # Red -> HIGH #2 [6140,6158] mid 6149
            _make_bar(b_opens[4], 6158.0, 6159.0, 6138.0, 6140.0),
            _make_bar(b_opens[5], 6095.0, 6112.0, 6090.0, 6110.0),  # Green
            # Red -> HIGH #3 [6090,6108] mid 6099
            _make_bar(b_opens[6], 6108.0, 6109.0, 6088.0, 6090.0),
            # Green -> mid_body(b6)=6099 -> pending LOW
            _make_bar(b_opens[7], 6040.0, 6058.0, 6038.0, 6055.0),
            _make_bar(b_opens[8], 6055.0, 6080.0, 6054.0, 6075.0),  # Green -> still <= 6099
            # Newer unclosed direct_405m
            _make_bar(b_opens[9], 6076.0, 6085.0, 6072.0, 6080.0, is_closed=False),
        ]
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")
        # Stale 15m bar way back at b_opens[1] (so 405m resample sees partial/old 15m only).
        await parquet_store.upsert_bars(
            m15_key,
            [_make_bar(b_opens[1], 6193.0, 6195.0, 6191.0, 6194.0)],
            root_symbol="MES",
        )

        # Omit show_closed in detection_rule to verify default False hides closed LOW #0.
        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "405m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
            },
        )
        assert prev_resp.status_code == 200
        boxes = prev_resp.json()["boxes"]
        # Closed LOW #0 is hidden (show_closed=False default), and 3 active HIGHs are capped to
        # the 2 nearest above reference_price=6080.0 (mids 6099.0 and 6149.0, NOT 6207.0).
        assert len(boxes) == 2
        assert all(b["invalidated"] is False for b in boxes)
        assert all(b["label"] == "BT7H_H" for b in boxes)
        assert sorted(b["midpoint"] for b in boxes) == [
            pytest.approx(6099.0),
            pytest.approx(6149.0),
        ]
        assert all(b["end_time"] >= b_opens[9] for b in boxes)


@pytest.mark.asyncio
async def test_bt7h_v2_preview_with_resample_from_still_checks_direct_405m_cache(
    tmp_path: Path,
) -> None:
    """Contract (P1-002): run_indicator_preview(..., resample_from='15m') on a 405m pane
    still inspects direct 405m cache for newer anchor timestamp and reference_price when 15m lags.

    Defect caught: Gating direct_key read on `resample_from is None` ignores a fresher unclosed
    direct 405m bar when previewing with explicit `resample_from='15m'`.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        b_opens: list[int] = []
        while len(b_opens) < 10:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            b_opens.append(b_open)
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                next_ts = int(
                    datetime(
                        ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ
                    ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        # 3 stacked ACTIVE HIGHs (mids 6207.0, 6149.0, 6099.0); last closed bar close=6075.0,
        # while newer unclosed direct 405m bar at b_opens[9] has close=6205.0.
        bars_405m = [
            _make_bar(b_opens[0], 6210.0, 6212.0, 6190.0, 6192.0),
            _make_bar(b_opens[1], 6193.0, 6220.0, 6192.0, 6218.0),
            _make_bar(b_opens[2], 6216.0, 6217.0, 6195.0, 6198.0),
            _make_bar(b_opens[3], 6145.0, 6162.0, 6140.0, 6160.0),
            _make_bar(b_opens[4], 6158.0, 6159.0, 6138.0, 6140.0),
            _make_bar(b_opens[5], 6095.0, 6112.0, 6090.0, 6110.0),
            _make_bar(b_opens[6], 6108.0, 6109.0, 6088.0, 6090.0),
            _make_bar(b_opens[7], 6040.0, 6058.0, 6038.0, 6055.0),
            _make_bar(b_opens[8], 6055.0, 6080.0, 6054.0, 6075.0),
            _make_bar(b_opens[9], 6076.0, 6210.0, 6072.0, 6205.0, is_closed=False),
        ]
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")
        # Lagging 15m cache back at b_opens[1] with close=6090.0.
        await parquet_store.upsert_bars(
            m15_key,
            [_make_bar(b_opens[1], 6088.0, 6092.0, 6085.0, 6090.0)],
            root_symbol="MES",
        )

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "405m",
                        "playback_mode": "live",
                    }
                ],
            },
        )
        prev_resp = await client.post(
            "/api/agent/indicators/preview",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": spec,
                "spec_digest": digest,
                "resample_from": "15m",
            },
        )
        assert prev_resp.status_code == 200
        boxes = prev_resp.json()["boxes"]
        assert len(boxes) == 2
        assert all(b["end_time"] >= b_opens[9] for b in boxes)
        # Newer direct 405m close=6205.0 selects mids 6207.0 and 6149.0 (not 6099.0).
        assert sorted(b["midpoint"] for b in boxes) == [
            pytest.approx(6149.0),
            pytest.approx(6207.0),
        ]


@pytest.mark.asyncio
async def test_bt7h_v2_replay_does_not_leak_straddling_closed_15m_reference_price(
    tmp_path: Path,
) -> None:
    """Contract (P2-F08-001): In replay mode when replay_cursor_time falls inside a stored
    is_closed=True 15m bar (b_end > replay_cursor_time), _resolve_pane_right_edge_anchor
    rejects the straddling bar under both on_bar_close and intrabar and uses the prior
    closed 15m bar's close as reference_price.

    Defect caught: Calling _consider without tf_for_bounds (or with limit=1) allows a
    historical closed 15m bar straddling replay_cursor_time to leak its future close price
    into reference_price and alter BT_7H zone selection.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        b_opens: list[int] = []
        while len(b_opens) < 8:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            b_opens.append(b_open)
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                next_ts = int(
                    datetime(
                        ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ
                    ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        # 3 stacked ACTIVE HIGHs (mids 6207.0, 6149.0, 6099.0).
        bars_405m = [
            _make_bar(b_opens[0], 6210.0, 6212.0, 6190.0, 6192.0),
            _make_bar(b_opens[1], 6193.0, 6220.0, 6192.0, 6218.0),
            _make_bar(b_opens[2], 6216.0, 6217.0, 6195.0, 6198.0),
            _make_bar(b_opens[3], 6145.0, 6162.0, 6140.0, 6160.0),
            _make_bar(b_opens[4], 6158.0, 6159.0, 6138.0, 6140.0),
            _make_bar(b_opens[5], 6095.0, 6112.0, 6090.0, 6110.0),
            _make_bar(b_opens[6], 6108.0, 6109.0, 6088.0, 6090.0),
        ]
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")

        # Inside b_opens[7], seed a prior closed 15m bar (close=6095.0 -> nearest to 6099, 6149)
        # followed by a stored closed 15m bar straddling replay_cursor_time whose future close
        # at b_end=t_straddle+900 is 6205.0 (which would falsely select 6207, 6149 if leaked).
        t_prev_15m = b_opens[7] + 900
        t_straddle_15m = b_opens[7] + 1800
        replay_cursor = t_straddle_15m + 300
        await parquet_store.upsert_bars(
            m15_key,
            [
                _make_bar(t_prev_15m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True),
                _make_bar(t_straddle_15m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=True),
            ],
            root_symbol="MES",
        )

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": replay_cursor,
                    }
                ],
            },
        )

        for timing in ("on_bar_close", "intrabar"):
            repaint = timing == "intrabar"
            spec = {
                "indicator_id": f"agent-bt7h-{timing}",
                "name": "BT_7H (405m POI)",
                "mode": "live_indicator",
                "confirmation_timing": timing,
                "repaint_allowed": repaint,
                "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
            }
            val_resp = await client.post(
                "/api/agent/indicators/validate",
                headers=csrf,
                json={"tier": "rule_spec", "rule_spec": spec},
            )
            assert val_resp.status_code == 200
            digest = val_resp.json()["spec_digest"]

            prev_resp = await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "spec_digest": digest,
                    "confirmation_timing": timing,
                    "repaint_allowed": repaint,
                },
            )
            assert prev_resp.status_code == 200
            boxes = prev_resp.json()["boxes"]
            assert len(boxes) == 2
            assert sorted(b["midpoint"] for b in boxes) == [
                pytest.approx(6099.0),
                pytest.approx(6149.0),
            ]
            assert all(b["end_time"] <= t_prev_15m for b in boxes)


def _three_stacked_highs_405m_fixture() -> tuple[list[int], list[OHLCVBar]]:
    """Build 7 canonical Globex 405m bars yielding 3 stacked ACTIVE HIGHs (6207, 6149, 6099)."""
    t0 = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
    b_opens: list[int] = [t0]
    while len(b_opens) < 8:
        _, b_close = bucket_bounds(b_opens[-1], "405m", root_symbol="MES")
        b_opens.append(first_bucket_open_at_or_after(b_close, "405m"))
    bars_405m = [
        _make_bar(b_opens[0], 6210.0, 6212.0, 6190.0, 6192.0),
        _make_bar(b_opens[1], 6193.0, 6220.0, 6192.0, 6218.0),
        _make_bar(b_opens[2], 6216.0, 6217.0, 6195.0, 6198.0),  # HIGH #1 mid 6207.0
        _make_bar(b_opens[3], 6145.0, 6162.0, 6140.0, 6160.0),
        _make_bar(b_opens[4], 6158.0, 6159.0, 6138.0, 6140.0),  # HIGH #2 mid 6149.0
        _make_bar(b_opens[5], 6095.0, 6112.0, 6090.0, 6110.0),
        _make_bar(b_opens[6], 6108.0, 6109.0, 6088.0, 6090.0),  # HIGH #3 mid 6099.0
    ]
    return b_opens, bars_405m


@pytest.mark.asyncio
async def test_bt7h_v2_replay_at_exact_straddling_open_excludes_closed_15m_without_1m(
    tmp_path: Path,
) -> None:
    """Contract (P1-F08-001): On a 15m pane with no 1m bars, replay_cursor_time == straddling_open
    rejects the stored is_closed=True 15m bar whose b_end > replay_cursor_time under both
    on_bar_close and intrabar, falling back to the prior closed 15m bar's close.

    Defect caught: Calling _load_pane_bars(limit=1) and _consider(pane_bars[-1], 0) without
    tf_for_bounds allows a closed 15m bar opening at replay_cursor_time to leak its future close.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")

        b_opens, bars_405m = _three_stacked_highs_405m_fixture()
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")

        t_prev_15m = b_opens[7] + 900
        t_straddle_15m = t_prev_15m + 900
        await parquet_store.upsert_bars(
            m15_key,
            [
                _make_bar(t_prev_15m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True),
                _make_bar(t_straddle_15m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=True),
            ],
            root_symbol="MES",
        )

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": t_straddle_15m,
                    }
                ],
            },
        )

        for timing in ("on_bar_close", "intrabar"):
            repaint = timing == "intrabar"
            spec = {
                "indicator_id": f"agent-bt7h-open-{timing}",
                "name": "BT_7H (405m POI)",
                "mode": "live_indicator",
                "confirmation_timing": timing,
                "repaint_allowed": repaint,
                "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
            }
            val_resp = await client.post(
                "/api/agent/indicators/validate",
                headers=csrf,
                json={"tier": "rule_spec", "rule_spec": spec},
            )
            assert val_resp.status_code == 200
            prev_resp = await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "spec_digest": val_resp.json()["spec_digest"],
                    "confirmation_timing": timing,
                    "repaint_allowed": repaint,
                },
            )
            assert prev_resp.status_code == 200
            boxes = prev_resp.json()["boxes"]
            assert len(boxes) == 2
            assert sorted(b["midpoint"] for b in boxes) == [
                pytest.approx(6099.0),
                pytest.approx(6149.0),
            ]
            assert all(b["end_time"] <= t_prev_15m for b in boxes)


@pytest.mark.asyncio
async def test_bt7h_v2_replay_intrabar_inside_closed_1m_bar_excludes_future_close(
    tmp_path: Path,
) -> None:
    """Contract (P2-F08-001): In intrabar replay when replay_cursor_time = t_1m + 30 falls inside
    a stored is_closed=True 1m bar [t_1m, t_1m + 60), _resolve_pane_right_edge_anchor rejects
    the closed 1m bar and uses the prior closed 1m bar's close as reference_price.

    Defect caught: Exempting 1m from the b_end > effective_cursor check via `tf_for_bounds != '1m'`
    allows a stored closed 1m bar's future T+60 close to shift BT_7H zone selection at T+30.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m1_key = StorageDatasetKey("topstepx", False, CID_MES, "1m")

        b_opens, bars_405m = _three_stacked_highs_405m_fixture()
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")

        # t_1m opens on a 15m boundary inside b_opens[7]; t_prev_1m closed just before it.
        t_1m = b_opens[7] + 900
        t_prev_1m = t_1m - 60
        replay_cursor = t_1m + 30
        await parquet_store.upsert_bars(
            m1_key,
            [
                _make_bar(t_prev_1m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True),
                _make_bar(t_1m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=True),
            ],
            root_symbol="MES",
        )

        spec = {
            "indicator_id": "agent-bt7h-1m-intrabar",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        for pane_tf in ("15m", "1m"):
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": pane_tf,
                            "playback_mode": "replay",
                            "replay_cursor_time": replay_cursor,
                        }
                    ],
                },
            )
            prev_resp = await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "spec_digest": digest,
                    "confirmation_timing": "intrabar",
                    "repaint_allowed": True,
                },
            )
            assert prev_resp.status_code == 200
            boxes = prev_resp.json()["boxes"]
            assert len(boxes) == 2
            assert sorted(b["midpoint"] for b in boxes) == [
                pytest.approx(6099.0),
                pytest.approx(6149.0),
            ]
            assert all(b["end_time"] <= t_prev_1m for b in boxes)


@pytest.mark.asyncio
async def test_bt7h_v2_replay_intrabar_inside_provisional_1m_bar_excludes_future_close(
    tmp_path: Path,
) -> None:
    """Contract (P2-F08-001 / P1-F08-001): In intrabar replay when replay_cursor_time = t_1m + 30
    falls inside a stored provisional (is_closed=False) 1m bar [t_1m, t_1m + 60),
    _resolve_pane_right_edge_anchor rejects the provisional bar and uses the prior closed 1m bar's
    close (6095.0) as reference_price.

    Defect caught: Setting include_partial = effective_cursor is None or confirmation_timing ==
    'intrabar' and exempting `not bar.is_closed` in _consider allows a stored provisional 1m bar
    updated with future T+50s ticks to leak into reference_price and shift BT_7H zone selection.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m405_key = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m1_key = StorageDatasetKey("topstepx", False, CID_MES, "1m")

        b_opens, bars_405m = _three_stacked_highs_405m_fixture()
        await parquet_store.upsert_bars(m405_key, bars_405m, root_symbol="MES")

        # t_1m opens on a 15m boundary inside b_opens[7]; t_prev_1m closed just before it.
        # t_1m is stored as provisional (is_closed=False) holding an extreme future close 6205.0.
        t_1m = b_opens[7] + 900
        t_prev_1m = t_1m - 60
        replay_cursor = t_1m + 30
        await parquet_store.upsert_bars(
            m1_key,
            [
                _make_bar(t_prev_1m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True),
                _make_bar(t_1m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=False),
            ],
            root_symbol="MES",
        )

        spec = {
            "indicator_id": "agent-bt7h-1m-provisional-intrabar",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

        for pane_tf in ("15m", "1m"):
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": pane_tf,
                            "playback_mode": "replay",
                            "replay_cursor_time": replay_cursor,
                        }
                    ],
                },
            )
            prev_resp = await client.post(
                "/api/agent/indicators/preview",
                headers=csrf,
                json={
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec,
                    "spec_digest": digest,
                    "confirmation_timing": "intrabar",
                    "repaint_allowed": True,
                },
            )
            assert prev_resp.status_code == 200
            boxes = prev_resp.json()["boxes"]
            assert len(boxes) == 2
            assert sorted(b["midpoint"] for b in boxes) == [
                pytest.approx(6099.0),
                pytest.approx(6149.0),
            ]
            assert all(b["end_time"] <= t_prev_1m for b in boxes)


@pytest.mark.asyncio
async def test_bt7h_v2_live_skips_corrupted_1m_and_5m_in_forming_405m_without_shifting_zones(
    tmp_path: Path,
) -> None:
    """Contract (P2-R04-001): In live mode, CORRUPTED coverage (status='CORRUPTED' or
    quarantined_count > 0) on 1m or 5m bars inside the forming 405m bucket does NOT raise
    DataQualityError and excludes those bars from _resolve_pane_right_edge_anchor so extreme
    corrupted prices never shift BT_7H zone selection or right_edge_time_utc.

    Defect caught: Reading supplemental 1m/5m anchor bars directly from Parquet without checking
    sqlite_store.get_coverage_intervals allows quarantined/corrupted bars to set reference_price.
    """
    b_opens, bars_405m = _three_stacked_highs_405m_fixture()
    now_utc = b_opens[7] + 900

    settings = Settings(data_dir=tmp_path / "data", agent_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        command_service = CommandService(sqlite_store)
        ctx = ChartContextService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            command_service=command_service,
            clock=lambda: now_utc,
        )

        # Case A: live_mode=True has clean 1m bar at b_opens[7]+60 (close=6095.0) and a newer
        # CORRUPTED 1m bar at b_opens[7]+120 with extreme close=6205.0.
        m405_live = StorageDatasetKey("topstepx", True, CID_MES, "405m")
        m15_live = StorageDatasetKey("topstepx", True, CID_MES, "15m")
        m1_live = StorageDatasetKey("topstepx", True, CID_MES, "1m")
        await parquet_store.upsert_bars(m405_live, bars_405m, root_symbol="MES")
        await sqlite_store.record_coverage(m405_live, b_opens[0], b_opens[7], status="COMPLETE")
        t_clean_15m = b_opens[7]
        await parquet_store.upsert_bars(
            m15_live,
            [_make_bar(t_clean_15m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True)],
            root_symbol="MES",
        )
        t_clean_1m = b_opens[7] + 60
        t_bad_1m = b_opens[7] + 120
        await parquet_store.upsert_bars(
            m1_live,
            [
                _make_bar(t_clean_1m, 6092.0, 6097.0, 6090.0, 6095.0, is_closed=True),
                _make_bar(t_bad_1m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        await sqlite_store.record_coverage(
            m1_live,
            t_bad_1m,
            t_bad_1m + 60,
            status="CORRUPTED",
            quarantined_count=1,
        )

        # Case B: live_mode=False has clean 15m bar at b_opens[7] (close=6095.0) and a newer
        # CORRUPTED 5m bar at b_opens[7]+300 with extreme close=6205.0.
        m405_sim = StorageDatasetKey("topstepx", False, CID_MES, "405m")
        m15_sim = StorageDatasetKey("topstepx", False, CID_MES, "15m")
        m5_sim = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        await parquet_store.upsert_bars(m405_sim, bars_405m, root_symbol="MES")
        await sqlite_store.record_coverage(m405_sim, b_opens[0], b_opens[7], status="COMPLETE")
        await parquet_store.upsert_bars(
            m15_sim,
            [_make_bar(t_clean_15m, 6090.0, 6098.0, 6088.0, 6095.0, is_closed=True)],
            root_symbol="MES",
        )
        t_bad_5m = b_opens[7] + 300
        await parquet_store.upsert_bars(
            m5_sim,
            [_make_bar(t_bad_5m, 6095.0, 6208.0, 6094.0, 6205.0, is_closed=True)],
            root_symbol="MES",
        )
        await sqlite_store.record_coverage(
            m5_sim,
            t_bad_5m,
            t_bad_5m + 300,
            status="CORRUPTED",
            quarantined_count=1,
        )

        spec = {
            "indicator_id": "agent-bt7h-quarantine",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7"},
        }
        val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
        assert val["valid"] is True

        await ctx.update_context(
            panes=[
                {
                    "pane_id": "pane-live-1m",
                    "root_symbol": "MES",
                    "contract_id": CID_MES,
                    "timeframe": "405m",
                    "live_mode": True,
                    "playback_mode": "live",
                },
                {
                    "pane_id": "pane-sim-5m",
                    "root_symbol": "MES",
                    "contract_id": CID_MES,
                    "timeframe": "405m",
                    "live_mode": False,
                    "playback_mode": "live",
                },
            ],
            active_pane_id="pane-live-1m",
        )

        prev_1m = await ctx.run_indicator_preview(
            pane_id="pane-live-1m",
            tier="rule_spec",
            rule_spec=spec,
            spec_digest=val["spec_digest"],
        )
        boxes_1m = prev_1m["boxes"]
        assert len(boxes_1m) == 2
        assert sorted(b["midpoint"] for b in boxes_1m) == [
            pytest.approx(6099.0),
            pytest.approx(6149.0),
        ]
        assert all(b["end_time"] <= t_clean_1m for b in boxes_1m)

        prev_5m = await ctx.run_indicator_preview(
            pane_id="pane-sim-5m",
            tier="rule_spec",
            rule_spec=spec,
            spec_digest=val["spec_digest"],
        )
        boxes_5m = prev_5m["boxes"]
        assert len(boxes_5m) == 2
        assert sorted(b["midpoint"] for b in boxes_5m) == [
            pytest.approx(6099.0),
            pytest.approx(6149.0),
        ]
        assert all(b["end_time"] <= t_clean_15m for b in boxes_5m)
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_cross_tf_indicator_retention_reeval_show_closed_override_and_causality(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Switching only pane timeframe retains active indicators in memory and SQLite,
    clears stale captures, dynamically re-evaluates BT_7H/RuleSpec/custom_code on the new TF,
    respects GET /api/agent/indicators?show_closed_bt7h without mutating persisted spec, and
    enforces replay causality across TF switches while clearing on symbol/contract/live change.

    Defect caught: Deleting active indicators on TF switch, returning stale 405m EMA/custom outputs
    on 15m, mutating persisted show_closed on query override, or leaking future replay bars.
    """

    class _TfCustomExecutor:
        def __init__(self) -> None:
            self.fail_next = False
            self.seen_bar_counts: list[int] = []

        def probe(self, runtime_bin: str, *, env: dict[str, str], timeout_sec: float) -> bool:
            _ = (runtime_bin, env, timeout_sec)
            return True

        def run(self, argv: list[str], **kwargs: Any) -> ContainerExecutionResult:
            _ = argv
            raw_in = kwargs.get("stdin_bytes", b"{}")
            payload = json.loads(raw_in.decode("utf-8"))
            bars_in = payload["bars"]
            self.seen_bar_counts.append(len(bars_in))
            if self.fail_next:
                return ContainerExecutionResult(1, b"", b"simulated sandbox failure")
            pts = [{"time": int(b["time"]), "value": float(b["close"])} for b in bars_in]
            out = {
                "lines": [
                    {
                        "id": "custom-close",
                        "name": "Custom Close",
                        "kind": "custom",
                        "pane": "main",
                        "color": "#38bdf8",
                        "points": pts,
                    }
                ],
                "markers": [],
                "boxes": [],
            }
            return ContainerExecutionResult(0, json.dumps(out).encode("utf-8"), b"")

    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda name: f"/usr/bin/{name}")
    executor = _TfCustomExecutor()

    async with _async_client(
        tmp_path,
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        sandbox_container_executor=executor,
    ) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store

        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        b_opens: list[int] = []
        while len(b_opens) < 5:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            b_opens.append(b_open)
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                next_ts = int(
                    datetime(
                        ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ
                    ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        # Bar 0 Red, Bar 1 Green -> LOW #0 [5900, 5930] mid=5915 (closed at Bar 2)
        # Bar 2 Red [5950->5910] -> closes LOW #0, opens active HIGH #1 [5910, 5948] mid=5929
        # Bar 3 Green [5908->5920] -> HIGH #1 stays active (5920 <= 5929)
        bars_405m = [
            _make_bar(b_opens[0], 5920.0, 5922.0, 5898.0, 5900.0),
            _make_bar(b_opens[1], 5900.0, 5932.0, 5899.0, 5930.0),
            _make_bar(b_opens[2], 5948.0, 5950.0, 5908.0, 5910.0),
            _make_bar(b_opens[3], 5908.0, 5922.0, 5906.0, 5920.0),
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "405m"),
            bars_405m,
            root_symbol="MES",
        )

        # Populate 54 15m bars across b_opens[2] and b_opens[3] so 405m, 135m, 45m, and 15m
        # each evaluate cleanly with distinct bar counts.
        bars_15m = [
            _make_bar(
                bucket_open + i * 900,
                5910.0 + idx,
                5912.0 + idx,
                5908.0 + idx,
                5911.0 + idx,
            )
            for idx, (bucket_open, i) in enumerate(
                [(b_opens[2], j) for j in range(27)] + [(b_opens[3], j) for j in range(27)]
            )
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"), bars_15m, root_symbol="MES"
        )

        # Start on 405m
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "405m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
        )
        # Upload a PNG capture on 405m
        cap_resp = await client.post(
            "/api/agent/capture",
            headers=csrf,
            json={
                "pane_id": "pane-1",
                "image_data_url": TINY_PNG_DATA_URL,
                "width": 1,
                "height": 1,
                "playback_mode": "live",
            },
        )
        assert cap_resp.status_code == 200
        assert (await client.get("/api/agent/context", params={"pane_id": "pane-1"})).json()[
            "has_capture"
        ] is True

        # Apply BT_7H (show_closed=False default), EMA(2), and custom_code on 405m
        bt7h_spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": False},
        }
        ema_spec = {
            "indicator_id": "agent-ema-2",
            "name": "EMA (2)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        custom_code = (
            "def compute_indicator(bars, params=None):\n"
            "    return {'lines': [], 'markers': [], 'boxes': []}\n"
        )

        for ind_id, tier, spec_obj, code_str in [
            ("agent-bt7h", "rule_spec", bt7h_spec, None),
            ("agent-ema-2", "rule_spec", ema_spec, None),
            ("custom-close-ind", "custom_code", None, custom_code),
        ]:
            val_body = (
                {"tier": "rule_spec", "rule_spec": spec_obj}
                if tier == "rule_spec"
                else {
                    "tier": "custom_code",
                    "code": code_str,
                    "params": {},
                    "confirmation_timing": "on_bar_close",
                    "repaint_allowed": False,
                }
            )
            v = await client.post("/api/agent/indicators/validate", headers=csrf, json=val_body)
            assert v.status_code == 200
            prev_body = {
                "pane_id": "pane-1",
                "spec_digest": v.json()["spec_digest"],
                **val_body,
            }
            p = await client.post("/api/agent/indicators/preview", headers=csrf, json=prev_body)
            assert p.status_code == 200
            a = await client.post(
                "/api/agent/indicators/apply",
                headers=csrf,
                json={
                    **prev_body,
                    "indicator_id": ind_id,
                    "preview_token": p.json()["preview_token"],
                },
            )
            assert a.status_code == 200

        # Switch 405m -> 135m -> 45m -> 15m: captures cleared, indicators retained & re-evaluated
        # b_opens[2] (07:30-14:15 ET) + b_opens[3] (14:15-17:00, 18:00-22:00 ET) span:
        #   135m: 3 + 4 = 7 buckets (18:00 ET session reset splits b_opens[3] across 4 buckets)
        #   45m:  9 + 9 = 18 buckets
        #   15m:  27 + 27 = 54 buckets
        seen_custom_counts: list[int] = []
        for tf, expected_tf_bars in (("135m", 7), ("45m", 18), ("15m", 54)):
            upd = await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "panes": [{"pane_id": "pane-1", "timeframe": tf}],
                },
            )
            assert upd.status_code == 200
            ctx_now = (
                await client.get("/api/agent/context", params={"pane_id": "pane-1"})
            ).json()
            assert ctx_now["has_capture"] is False

            listed = (
                await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
            ).json()
            by_id = {ind["indicator_id"]: ind for ind in listed["indicators"]}
            assert set(by_id.keys()) == {"agent-bt7h", "agent-ema-2", "custom-close-ind"}

            # BT_7H default omits closed LOW #0 and shows active HIGH #1
            bt_boxes = by_id["agent-bt7h"]["outputs"]["boxes"]
            assert len(bt_boxes) == 1
            assert bt_boxes[0]["kind"] == "bt7h_high"
            assert bt_boxes[0]["invalidated"] is False

            # EMA(2) re-evaluated on current TF bars (count - 1 points)
            ema_pts = by_id["agent-ema-2"]["outputs"]["lines"][0]["points"]
            assert len(ema_pts) == expected_tf_bars - 1

            # custom_code re-ran on new TF bars
            custom_pts = by_id["custom-close-ind"]["outputs"]["lines"][0]["points"]
            assert len(custom_pts) == expected_tf_bars
            assert custom_pts[-1]["value"] == pytest.approx(bars_15m[-1].close)
            seen_custom_counts.append(len(custom_pts))
        assert seen_custom_counts[0] < seen_custom_counts[1] < seen_custom_counts[2]

        # show_closed_bt7h=true returns closed LOW #0 + active HIGH #1 without mutating spec
        with_closed = (
            await client.get(
                "/api/agent/indicators",
                params={"pane_id": "pane-1", "show_closed_bt7h": "true"},
            )
        ).json()
        bt_with_closed = next(
            i for i in with_closed["indicators"] if i["indicator_id"] == "agent-bt7h"
        )
        assert {b["kind"] for b in bt_with_closed["outputs"]["boxes"]} == {"bt7h_low", "bt7h_high"}

        omitted_after = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        bt_omitted_after = next(
            i for i in omitted_after["indicators"] if i["indicator_id"] == "agent-bt7h"
        )
        assert [b["kind"] for b in bt_omitted_after["outputs"]["boxes"]] == ["bt7h_high"]

        # custom_code sandbox failure during cross-TF re-eval (15m -> 45m) fails closed cleanly
        # and does not poison cache so subsequent recovery succeeds
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "timeframe": "45m"}]},
        )
        executor.fail_next = True
        failed_custom_list = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        failed_custom = next(
            i for i in failed_custom_list["indicators"] if i["indicator_id"] == "custom-close-ind"
        )
        assert failed_custom["outputs"] == {"lines": [], "markers": [], "boxes": []}
        assert failed_custom["computed_replay_cursor_time"] is None
        executor.fail_next = False
        recovered_custom_list = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        recovered_custom = next(
            ind
            for ind in recovered_custom_list["indicators"]
            if ind["indicator_id"] == "custom-close-ind"
        )
        assert len(recovered_custom["outputs"]["lines"][0]["points"]) == 18

        # Replay causality across TF switches (cursor at b_opens[2] + 3000: 50m into Bar 2).
        # LOW #0 is active (Bar 1 closed) and not yet closed; HIGH #1 has not formed; only the
        # first 3 closed 15m bars (+0, +900, +1800) are visible while +2700+ must not leak.
        replay_cursor = b_opens[2] + 3000
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "15m",
                        "playback_mode": "replay",
                        "replay_cursor_time": replay_cursor,
                    }
                ]
            },
        )
        replay_inds = (
            await client.get(
                "/api/agent/indicators",
                params={"pane_id": "pane-1", "show_closed_bt7h": "true"},
            )
        ).json()
        replay_by_id = {ind["indicator_id"]: ind for ind in replay_inds["indicators"]}
        assert [b["kind"] for b in replay_by_id["agent-bt7h"]["outputs"]["boxes"]] == ["bt7h_low"]
        assert replay_by_id["agent-bt7h"]["outputs"]["boxes"][0]["invalidated"] is False
        assert replay_by_id["agent-bt7h"]["outputs"]["boxes"][0]["end_time"] <= replay_cursor
        ema_replay_pts = replay_by_id["agent-ema-2"]["outputs"]["lines"][0]["points"]
        assert len(ema_replay_pts) == 2
        assert all(pt["time"] <= replay_cursor for pt in ema_replay_pts)
        custom_replay_pts = replay_by_id["custom-close-ind"]["outputs"]["lines"][0]["points"]
        assert len(custom_replay_pts) == 3
        assert all(pt["time"] <= replay_cursor for pt in custom_replay_pts)
        assert replay_by_id["custom-close-ind"]["computed_replay_cursor_time"] == replay_cursor

        persisted_rows = await app.state.sqlite_store.list_agent_indicators("default")
        assert len(persisted_rows) == 3

    # SQLite persistence check across fresh FastAPI app / ChartContextService reload with TF=135m
    async with _async_client(
        tmp_path,
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        sandbox_container_executor=executor,
    ) as (fresh_client, fresh_app):
        fresh_csrf = await _login(fresh_client)
        expected_135m_bars = 7
        await fresh_client.put(
            "/api/agent/context",
            headers=fresh_csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ]
            },
        )
        reloaded_inds = (
            await fresh_client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        reloaded_by_id = {ind["indicator_id"]: ind for ind in reloaded_inds["indicators"]}
        assert set(reloaded_by_id.keys()) == {"agent-bt7h", "agent-ema-2", "custom-close-ind"}
        bt_reloaded_boxes = reloaded_by_id["agent-bt7h"]["outputs"]["boxes"]
        assert [b["kind"] for b in bt_reloaded_boxes] == ["bt7h_high"]
        assert len(reloaded_by_id["agent-ema-2"]["outputs"]["lines"][0]["points"]) == (
            expected_135m_bars - 1
        )
        reloaded_custom_pts = reloaded_by_id["custom-close-ind"]["outputs"]["lines"][0]["points"]
        assert len(reloaded_custom_pts) == expected_135m_bars
        assert reloaded_custom_pts[-1]["value"] == pytest.approx(bars_15m[-1].close)
        assert reloaded_by_id["custom-close-ind"]["computed_replay_cursor_time"] is None

        # Unresolved contract_id=None with same (root_symbol, live_mode) preserves indicators
        await fresh_client.put(
            "/api/agent/context",
            headers=fresh_csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": None,
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ]
            },
        )
        unresolved_inds = (
            await fresh_client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert len(unresolved_inds["indicators"]) == 3

        # Switching symbol (MES -> MNQ) clears active indicators from memory and SQLite
        await fresh_client.put(
            "/api/agent/context",
            headers=fresh_csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MNQ",
                        "contract_id": CID_MNQ,
                        "timeframe": "135m",
                        "live_mode": False,
                    }
                ]
            },
        )
        mnq_inds = (
            await fresh_client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert mnq_inds["indicators"] == []
        assert await fresh_app.state.sqlite_store.list_agent_indicators("default") == []


@pytest.mark.asyncio
async def test_custom_code_a_b_a_and_live_to_replay_invalidates_stale_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P2-F08-001 / P1-001): Applying custom_code in live mode on TF A (405m),
    switching A -> B -> A (405m -> 15m -> 405m), and entering replay at cursor c (or rewinding
    replay cursor c2 -> c1) MUST re-run the sandbox causally with only bars <= c instead of
    reusing stale live cached_outputs, and MUST return computed_replay_cursor_time == c.

    Defect caught: Checking only `rec.scope_key[2] != pane.timeframe` skips re-evaluation on
    A -> B -> A and live -> replay transitions, leaking future live bar counts/prices.
    """

    class _CountingCustomExecutor:
        def __init__(self) -> None:
            self.invocations: list[list[int]] = []

        def probe(self, runtime_bin: str, *, env: dict[str, str], timeout_sec: float) -> bool:
            _ = (runtime_bin, env, timeout_sec)
            return True

        def run(self, argv: list[str], **kwargs: Any) -> ContainerExecutionResult:
            _ = argv
            payload = json.loads(kwargs.get("stdin_bytes", b"{}").decode("utf-8"))
            bars_in = payload["bars"]
            self.invocations.append([int(b["time"]) for b in bars_in])
            # Encode total input bar count on every point so any future-bar leakage into an
            # earlier timestamp is immediately detectable even after timestamp filtering.
            count_val = float(len(bars_in))
            pts = [{"time": int(b["time"]), "value": count_val} for b in bars_in]
            out = {
                "lines": [
                    {
                        "id": "custom-count",
                        "name": "Custom Bar Count",
                        "kind": "custom",
                        "pane": "main",
                        "color": "#38bdf8",
                        "points": pts,
                    }
                ],
                "markers": [],
                "boxes": [],
            }
            return ContainerExecutionResult(0, json.dumps(out).encode("utf-8"), b"")

    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda name: f"/usr/bin/{name}")
    executor = _CountingCustomExecutor()

    async with _async_client(
        tmp_path,
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        sandbox_container_executor=executor,
    ) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store

        cursor_ts = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        b_ranges: list[tuple[int, int]] = []
        while len(b_ranges) < 4:
            b_open, b_close = bucket_bounds(cursor_ts, "405m", root_symbol="MES")
            b_ranges.append((b_open, b_close))
            next_ts = b_close
            ny_dt = datetime.fromtimestamp(next_ts, tz=NY_TZ)
            if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
                next_ts = int(
                    datetime(ny_dt.year, ny_dt.month, ny_dt.day, 18, 0, tzinfo=NY_TZ).timestamp()
                ) + 2 * 86400
            elif ny_dt.hour == 17:
                next_ts = next_ts + 3600
            cursor_ts = next_ts

        b_opens = [pair[0] for pair in b_ranges]
        bars_405m = [
            _make_bar(b_opens[i], 5900.0 + i, 5905.0 + i, 5895.0 + i, 5902.0 + i)
            for i in range(4)
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "405m"),
            bars_405m,
            root_symbol="MES",
        )
        bars_15m: list[OHLCVBar] = []
        idx_15m = 0
        for b_open, b_close in b_ranges:
            t_cur = b_open
            while t_cur < b_close:
                bars_15m.append(
                    _make_bar(
                        t_cur,
                        5900.0 + idx_15m,
                        5902.0 + idx_15m,
                        5898.0 + idx_15m,
                        5901.0 + idx_15m,
                    )
                )
                idx_15m += 1
                t_cur += 900
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"),
            bars_15m,
            root_symbol="MES",
        )

        # Start in live mode on 405m and apply custom_code (4 live bars)
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "405m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
        )
        custom_code = (
            "def compute_indicator(bars, params=None):\n"
            "    return {'lines': [], 'markers': [], 'boxes': []}\n"
        )
        val_body = {
            "tier": "custom_code",
            "code": custom_code,
            "params": {},
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
        }
        v = await client.post("/api/agent/indicators/validate", headers=csrf, json=val_body)
        assert v.status_code == 200
        prev_body = {"pane_id": "pane-1", "spec_digest": v.json()["spec_digest"], **val_body}
        p = await client.post("/api/agent/indicators/preview", headers=csrf, json=prev_body)
        assert p.status_code == 200
        a = await client.post(
            "/api/agent/indicators/apply",
            headers=csrf,
            json={
                **prev_body,
                "indicator_id": "custom-aba-ind",
                "preview_token": p.json()["preview_token"],
            },
        )
        assert a.status_code == 200
        assert len(a.json()["outputs"]["lines"][0]["points"]) == 4
        assert a.json()["outputs"]["lines"][0]["points"][0]["value"] == pytest.approx(4.0)

        # Switch A -> B (405m -> 15m) and evaluate
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={"panes": [{"pane_id": "pane-1", "timeframe": "15m"}]},
        )
        b_list = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert len(b_list["indicators"][0]["outputs"]["lines"][0]["points"]) == len(bars_15m)

        # Switch B -> A (15m -> 405m) and enter replay at cursor_c1 (only bars 0 & 1 closed)
        _, bar1_end = bucket_bounds(b_opens[1], "405m", root_symbol="MES")
        cursor_c1 = bar1_end
        invocations_before = len(executor.invocations)
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "405m",
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_c1,
                    }
                ]
            },
        )
        replay_c1 = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert len(executor.invocations) == invocations_before + 1
        assert executor.invocations[-1] == [b_opens[0], b_opens[1]]
        ind_c1 = replay_c1["indicators"][0]
        assert ind_c1["computed_replay_cursor_time"] == cursor_c1
        pts_c1 = ind_c1["outputs"]["lines"][0]["points"]
        assert len(pts_c1) == 2
        # Must reflect causal count=2.0, NOT stale live count=4.0!
        assert pts_c1[0]["value"] == pytest.approx(2.0)

        # Advance cursor to c2 (bar 2 closed), then rewind back to c0 (only bar 0 closed) on same TF
        _, bar2_end = bucket_bounds(b_opens[2], "405m", root_symbol="MES")
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "405m",
                        "playback_mode": "replay",
                        "replay_cursor_time": bar2_end,
                    }
                ]
            },
        )
        replay_c2 = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert replay_c2["indicators"][0]["computed_replay_cursor_time"] == bar2_end
        c2_pts = replay_c2["indicators"][0]["outputs"]["lines"][0]["points"]
        assert c2_pts[0]["value"] == pytest.approx(3.0)

        _, bar0_end = bucket_bounds(b_opens[0], "405m", root_symbol="MES")
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "405m",
                        "playback_mode": "replay",
                        "replay_cursor_time": bar0_end,
                    }
                ]
            },
        )
        replay_c0 = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert replay_c0["indicators"][0]["computed_replay_cursor_time"] == bar0_end
        assert executor.invocations[-1] == [b_opens[0]]
        c0_pts = replay_c0["indicators"][0]["outputs"]["lines"][0]["points"]
        assert c0_pts[0]["value"] == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_cross_tf_to_1m_replay_excludes_straddling_closed_1m_bar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P2-F08-002): Switching to timeframe='1m' in replay at mid-candle T+30 when a
    stored 1m bar [T, T+60) (is_closed=True or False) is present in Parquet MUST exclude [T, T+60)
    from _load_causal_bars_for_indicator and sandbox inputs under both on_bar_close and intrabar.

    Defect caught: Skipping bucket_bounds(..., '1m')[1] <= effective_cursor lets a closed 1m
    bar [T, T+60) leak its future T+60 close into custom_code evaluation at T+30.
    """

    class _Inspect1mExecutor:
        def __init__(self) -> None:
            self.seen_bars: list[list[dict[str, Any]]] = []

        def probe(self, runtime_bin: str, *, env: dict[str, str], timeout_sec: float) -> bool:
            _ = (runtime_bin, env, timeout_sec)
            return True

        def run(self, argv: list[str], **kwargs: Any) -> ContainerExecutionResult:
            _ = argv
            payload = json.loads(kwargs.get("stdin_bytes", b"{}").decode("utf-8"))
            bars_in = list(payload["bars"])
            self.seen_bars.append(bars_in)
            pts = [{"time": int(b["time"]), "value": float(b["close"])} for b in bars_in]
            out = {
                "lines": [
                    {
                        "id": "custom-1m",
                        "name": "Custom 1m",
                        "kind": "custom",
                        "pane": "main",
                        "color": "#38bdf8",
                        "points": pts,
                    }
                ],
                "markers": [],
                "boxes": [],
            }
            return ContainerExecutionResult(0, json.dumps(out).encode("utf-8"), b"")

    monkeypatch.setattr("app.agent.sandbox.shutil.which", lambda name: f"/usr/bin/{name}")
    executor = _Inspect1mExecutor()

    async with _async_client(
        tmp_path,
        agent_custom_code_enabled=True,
        agent_sandbox_runtime="docker",
        sandbox_container_executor=executor,
    ) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store

        t_straddle = int(datetime(2025, 1, 5, 18, 15, tzinfo=NY_TZ).timestamp())
        t_prev_1m = t_straddle - 60
        t_prev_15m = t_straddle - 900
        replay_cursor = t_straddle + 30

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"),
            [_make_bar(t_prev_15m, 5900.0, 5905.0, 5898.0, 5902.0, is_closed=True)],
            root_symbol="MES",
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [
                _make_bar(t_prev_1m, 5900.0, 5903.0, 5899.0, 5901.0, is_closed=True),
                _make_bar(t_straddle, 5901.0, 5999.0, 5900.0, 5995.0, is_closed=True),
            ],
            root_symbol="MES",
        )

        for timing, ind_id in (("on_bar_close", "custom-1m-obc"), ("intrabar", "custom-1m-intra")):
            repaint = timing == "intrabar"
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": "15m",
                            "live_mode": False,
                            "playback_mode": "replay",
                            "replay_cursor_time": replay_cursor,
                        }
                    ],
                },
            )
            custom_code = (
                "def compute_indicator(bars, params=None):\n"
                "    return {'lines': [], 'markers': [], 'boxes': []}\n"
            )
            val_body = {
                "tier": "custom_code",
                "code": custom_code,
                "params": {},
                "confirmation_timing": timing,
                "repaint_allowed": repaint,
            }
            v = await client.post("/api/agent/indicators/validate", headers=csrf, json=val_body)
            assert v.status_code == 200
            prev_body = {"pane_id": "pane-1", "spec_digest": v.json()["spec_digest"], **val_body}
            p = await client.post("/api/agent/indicators/preview", headers=csrf, json=prev_body)
            assert p.status_code == 200
            a = await client.post(
                "/api/agent/indicators/apply",
                headers=csrf,
                json={
                    **prev_body,
                    "indicator_id": ind_id,
                    "preview_token": p.json()["preview_token"],
                },
            )
            assert a.status_code == 200

        # Cross-TF switch 15m -> 1m in replay at T+30
        executor.seen_bars.clear()
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "1m",
                        "playback_mode": "replay",
                        "replay_cursor_time": replay_cursor,
                    }
                ]
            },
        )
        listed = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        by_id = {ind["indicator_id"]: ind for ind in listed["indicators"]}
        assert set(by_id.keys()) == {"custom-1m-obc", "custom-1m-intra"}
        assert len(executor.seen_bars) == 2
        for seen in executor.seen_bars:
            assert [int(b["time"]) for b in seen] == [t_prev_1m]
        for ind_id in ("custom-1m-obc", "custom-1m-intra"):
            assert by_id[ind_id]["computed_replay_cursor_time"] == replay_cursor
            assert by_id[ind_id]["detection_kind"] is None
            pts = by_id[ind_id]["outputs"]["lines"][0]["points"]
            assert pts == [{"time": t_prev_1m, "value": 5901.0}]


@pytest.mark.asyncio
async def test_rule_spec_cross_tf_to_1m_replay_prefix_invariance(
    tmp_path: Path,
) -> None:
    """Contract (P2-F08-001): Switching a RuleSpec (EMA(2)) from 15m -> 1m in replay at T+30
    must exclude the straddling 1m bar [T, T+60) even when stored with is_closed=True, so
    mutating future OHLC on [T, T+60) leaves EMA(2) outputs bit-identical.

    Defect caught: Direct _load_pane_bars call in _evaluate_active_indicators_for_pane without
    causal_closed_bounds=True and bucket_bounds(..., '1m')[1] <= effective_cursor filtering.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store

        # 2025-01-05 18:15:00 ET = 1736118900 UTC; cursor at T+30 = 1736118930
        t_straddle = 1736118900
        t_prev2_1m = t_straddle - 120
        t_prev1_1m = t_straddle - 60
        t_prev_15m = t_straddle - 900
        replay_cursor = t_straddle + 30

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"),
            [
                _make_bar(t_prev_15m - 900, 5895.0, 5899.0, 5894.0, 5898.0, is_closed=True),
                _make_bar(t_prev_15m, 5900.0, 5905.0, 5898.0, 5902.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [
                _make_bar(t_prev2_1m, 5899.0, 5901.0, 5898.0, 5900.0, is_closed=True),
                _make_bar(t_prev1_1m, 5900.0, 5905.0, 5899.0, 5904.0, is_closed=True),
                _make_bar(t_straddle, 5904.0, 5999.0, 5900.0, 5995.0, is_closed=True),
            ],
            root_symbol="MES",
        )

        for timing, ind_id in (("on_bar_close", "rule-ema-obc"), ("intrabar", "rule-ema-intra")):
            repaint = timing == "intrabar"
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": CID_MES,
                            "timeframe": "15m",
                            "live_mode": False,
                            "playback_mode": "replay",
                            "replay_cursor_time": replay_cursor,
                        }
                    ],
                },
            )
            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": ind_id,
                "name": "EMA (2)",
                "mode": "live_indicator",
                "confirmation_timing": timing,
                "repaint_allowed": repaint,
                "detection_rule": {"kind": "ema", "period": 2},
            }
            val_body = {
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "confirmation_timing": timing,
                "repaint_allowed": repaint,
            }
            v = await client.post("/api/agent/indicators/validate", headers=csrf, json=val_body)
            assert v.status_code == 200
            prev_body = {"pane_id": "pane-1", "spec_digest": v.json()["spec_digest"], **val_body}
            p = await client.post("/api/agent/indicators/preview", headers=csrf, json=prev_body)
            assert p.status_code == 200
            assert p.json()["detection_kind"] == "ema"
            a = await client.post(
                "/api/agent/indicators/apply",
                headers=csrf,
                json={
                    **prev_body,
                    "indicator_id": ind_id,
                    "preview_token": p.json()["preview_token"],
                },
            )
            assert a.status_code == 200
            assert a.json()["detection_kind"] == "ema"

        # Switch 15m -> 1m at replay cursor T+30
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "timeframe": "1m",
                        "playback_mode": "replay",
                        "replay_cursor_time": replay_cursor,
                    }
                ]
            },
        )
        run_a = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        by_id_a = {ind["indicator_id"]: ind for ind in run_a["indicators"]}
        assert set(by_id_a.keys()) == {"rule-ema-obc", "rule-ema-intra"}
        for ind_id in ("rule-ema-obc", "rule-ema-intra"):
            assert by_id_a[ind_id]["detection_kind"] == "ema"
            pts = by_id_a[ind_id]["outputs"]["lines"][0]["points"]
            assert len(pts) == 1
            assert pts[0]["time"] == t_prev1_1m
            assert pts[0]["value"] == pytest.approx(5902.0)

        # Mutate ONLY future 1m bar [T, T+60) close 5995 -> 5950; outputs must remain bit-identical
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [_make_bar(t_straddle, 5904.0, 5960.0, 5890.0, 5950.0, is_closed=True)],
            root_symbol="MES",
        )
        run_b = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        by_id_b = {ind["indicator_id"]: ind for ind in run_b["indicators"]}
        for ind_id in ("rule-ema-obc", "rule-ema-intra"):
            assert by_id_b[ind_id]["outputs"] == by_id_a[ind_id]["outputs"]


@pytest.mark.asyncio
async def test_bar_open_stepped_replay_cursor_includes_exact_bar_5m_and_1m(
    tmp_path: Path,
) -> None:
    """Contract: Canonical bar-open stepped Bar Replay (replay_cursor_time == bars[i].time)
    on both 5m and 1m panes MUST include bars[i] (and exclude bars[i+1..]) across
    run_indicator_preview, apply_indicator, and GET /api/agent/indicators.

    Defect caught: Blanket bucket_bounds(b.time, tf)[1] <= effective_cursor post-filtering
    in _load_causal_bars_for_indicator wrongly drops the exact stepped bar bars[i].
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        mcp = app.state.mcp_server

        # 2025-01-05 18:00:00 ET
        t_5m_start = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        closes_5m = [5900.0, 5902.0, 5904.0, 5906.0, 5908.0, 5910.0, 5950.0, 5999.0]
        bars_5m = [
            _make_bar(t_5m_start + idx * 300, c - 1.0, c + 1.0, c - 2.0, c, is_closed=True)
            for idx, c in enumerate(closes_5m)
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            bars_5m,
            root_symbol="MES",
        )

        # Also store an overlapping 1m bar at bars_5m[6].time on MES to ensure 5m stepped cursor
        # still keeps bars_5m[6], and store a dedicated 1m series on MNQ for the 1m replay test.
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [_make_bar(bars_5m[6].time, 5949.0, 5951.0, 5948.0, 5950.0, is_closed=True)],
            root_symbol="MES",
        )
        t_1m_start = t_5m_start + 3600
        closes_1m = [5910.0, 5912.0, 5914.0, 5916.0, 5918.0, 5920.0, 5960.0, 5999.0]
        bars_1m = [
            _make_bar(t_1m_start + idx * 60, c - 1.0, c + 1.0, c - 2.0, c, is_closed=True)
            for idx, c in enumerate(closes_1m)
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MNQ, "1m"),
            bars_1m,
            root_symbol="MNQ",
        )

        for tf, root_sym, cid, bars_tf, ind_id, expected_last_ema in (
            ("5m", "MES", CID_MES, bars_5m, "step-ema-5m", 5950.0 * (2 / 3) + 5909.0 / 3),
            ("1m", "MNQ", CID_MNQ, bars_1m, "step-ema-1m", 5960.0 * (2 / 3) + 5919.0 / 3),
        ):
            cursor_time = bars_tf[6].time
            await client.put(
                "/api/agent/context",
                headers=csrf,
                json={
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": root_sym,
                            "contract_id": cid,
                            "timeframe": tf,
                            "live_mode": False,
                            "playback_mode": "replay",
                            "replay_cursor_time": cursor_time,
                        }
                    ],
                },
            )
            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": ind_id,
                "name": f"Step EMA {tf}",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {"kind": "ema", "period": 2},
            }
            val_res = await mcp.call_tool(
                "validate_indicator",
                {"tier": "rule_spec", "rule_spec": rule_spec},
            )
            assert val_res["isError"] is False
            spec_digest = val_res["structuredContent"]["spec_digest"]

            prev_res = await mcp.call_tool(
                "run_indicator_preview",
                {
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule_spec,
                    "spec_digest": spec_digest,
                },
            )
            assert prev_res["isError"] is False
            prev_pts = prev_res["structuredContent"]["lines"][0]["points"]
            expected_times = [b.time for b in bars_tf[1:7]]
            assert [p["time"] for p in prev_pts] == expected_times
            assert bars_tf[6].time == prev_pts[-1]["time"]
            assert prev_pts[-1]["value"] == pytest.approx(expected_last_ema)
            assert bars_tf[7].time not in {p["time"] for p in prev_pts}

            app_res = await mcp.call_tool(
                "apply_indicator",
                {
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule_spec,
                    "spec_digest": spec_digest,
                    "preview_token": prev_res["structuredContent"]["preview_token"],
                    "indicator_id": ind_id,
                },
            )
            assert app_res["isError"] is False
            app_pts = app_res["structuredContent"]["outputs"]["lines"][0]["points"]
            assert [p["time"] for p in app_pts] == expected_times

            listed = (
                await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
            ).json()
            by_id = {ind["indicator_id"]: ind for ind in listed["indicators"]}
            assert by_id[ind_id]["detection_kind"] == "ema"
            listed_pts = by_id[ind_id]["outputs"]["lines"][0]["points"]
            assert [p["time"] for p in listed_pts] == expected_times
            assert listed_pts == prev_pts


@pytest.mark.asyncio
async def test_mid_candle_intrabar_replay_reconstructs_partial_bar_and_excludes_future_1m(
    tmp_path: Path,
) -> None:
    """Contract: Mid-candle intrabar replay (b.time < effective_cursor < b_end) on 5m
    backed by 1m sub-bars MUST reconstruct a causal partial is_closed=False bar using only
    closed 1m sub-bars closing <= effective_cursor, while excluding any 1m sub-bar closing
    > effective_cursor (closed or provisional is_closed=False) and any provisional 1m source bar.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        ctx_svc = app.state.chart_context_service
        mcp = app.state.mcp_server

        t_b0 = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        t_b1 = t_b0 + 300
        t_b2 = t_b0 + 600
        replay_cursor = t_b2 + 150  # 18:12:30 ET, mid-candle inside [18:10, 18:15)

        # Stored 5m bars include future-contaminated b2 close=5999.0 that must be replaced.
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            [
                _make_bar(t_b0, 5899.0, 5902.0, 5898.0, 5900.0, 100.0, is_closed=True),
                _make_bar(t_b1, 5900.0, 5912.0, 5899.0, 5910.0, 120.0, is_closed=True),
                _make_bar(t_b2, 5910.0, 5999.0, 5850.0, 5999.0, 999.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        # 1m sub-bars inside [18:10, 18:15):
        # - m0 (18:10..18:11, closed) -> included
        # - m1 (18:11..18:12, closed) -> included
        # - m2 (18:12..18:13, provisional is_closed=False) -> excluded (closes > cursor)
        # - m3 (18:13..18:14, closed) -> excluded (closes > cursor)
        m0 = _make_bar(t_b2, 5910.0, 5913.0, 5909.0, 5912.0, 30.0, is_closed=True)
        m1 = _make_bar(t_b2 + 60, 5912.0, 5916.0, 5911.0, 5914.0, 40.0, is_closed=True)
        m2_prov = _make_bar(t_b2 + 120, 5914.0, 5980.0, 5913.0, 5975.0, 200.0, is_closed=False)
        m3_future = _make_bar(t_b2 + 180, 5975.0, 5999.0, 5970.0, 5995.0, 300.0, is_closed=True)
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [m0, m1, m2_prov, m3_future],
            root_symbol="MES",
        )

        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": replay_cursor,
                    }
                ],
            },
        )

        pane_snap = {"root_symbol": "MES", "live_mode": False, "timeframe": "5m"}
        causal_bars = await ctx_svc._load_causal_bars_for_indicator(
            pane_snapshot=pane_snap,
            contract_id=CID_MES,
            effective_cursor=replay_cursor,
            confirmation_timing="intrabar",
            limit=None,
            resample_from=None,
        )
        assert [b.time for b in causal_bars] == [t_b0, t_b1, t_b2]
        partial = causal_bars[-1]
        assert partial.is_closed is False
        assert partial.open == pytest.approx(5910.0)
        assert partial.high == pytest.approx(5916.0)
        assert partial.low == pytest.approx(5909.0)
        assert partial.close == pytest.approx(5914.0)
        assert partial.volume == pytest.approx(70.0)

        rule_spec = {
            "spec_version": "1.0",
            "indicator_id": "intra-partial-ema",
            "name": "Intrabar Partial EMA",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        val_res = await mcp.call_tool(
            "validate_indicator",
            {"tier": "rule_spec", "rule_spec": rule_spec},
        )
        assert val_res["isError"] is False
        spec_digest = val_res["structuredContent"]["spec_digest"]

        prev_res = await mcp.call_tool(
            "run_indicator_preview",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": spec_digest,
            },
        )
        assert prev_res["isError"] is False
        prev_pts = prev_res["structuredContent"]["lines"][0]["points"]
        # EMA(2): t_b1 = (5900+5910)/2 = 5905.0; t_b2 = 5914*(2/3) + 5905*(1/3) = 5911.0
        assert [p["time"] for p in prev_pts] == [t_b1, t_b2]
        assert prev_pts[0]["value"] == pytest.approx(5905.0)
        assert prev_pts[1]["value"] == pytest.approx(5911.0)

        app_res = await mcp.call_tool(
            "apply_indicator",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": spec_digest,
                "preview_token": prev_res["structuredContent"]["preview_token"],
                "indicator_id": "intra-partial-ema",
            },
        )
        assert app_res["isError"] is False

        listed_a = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        pts_a = listed_a["indicators"][0]["outputs"]["lines"][0]["points"]
        assert pts_a == prev_pts

        # Provisional 1m bar (m2_prov, is_closed=False) whose close t_b2+180 <= cursor_180
        # MUST still be excluded from causal reconstruction because is_closed is False.
        causal_after_prov = await ctx_svc._load_causal_bars_for_indicator(
            pane_snapshot=pane_snap,
            contract_id=CID_MES,
            effective_cursor=t_b2 + 180,
            confirmation_timing="intrabar",
            limit=None,
            resample_from=None,
        )
        assert causal_after_prov[-1].time == t_b2
        assert causal_after_prov[-1].is_closed is False
        assert causal_after_prov[-1].close == pytest.approx(5914.0)
        assert causal_after_prov[-1].volume == pytest.approx(70.0)

        # Mutate future 1m bars (m2 closed with future end > cursor, m3 closed) -> bit-identical
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [
                _make_bar(t_b2 + 120, 5914.0, 5988.0, 5880.0, 5985.0, 500.0, is_closed=True),
                _make_bar(t_b2 + 180, 5985.0, 6020.0, 5980.0, 6010.0, 600.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        listed_b = (await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})).json()
        assert listed_b["indicators"][0]["outputs"] == listed_a["indicators"][0]["outputs"]


@pytest.mark.asyncio
async def test_5m_mid_candle_final_subbar_window_causal_closed_bounds(
    tmp_path: Path,
) -> None:
    """Contract: On 5m backed by 1m during [b_end - 60, b_end) replay cursors,
    on_bar_close excludes the incomplete 5m bar (zero repaint if final 1m mutates),
    and intrabar includes it with is_closed=False built solely from the first 4 closed 1m bars.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        ctx_svc = app.state.chart_context_service
        mcp = app.state.mcp_server

        t_b0 = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        t_b1 = t_b0 + 300
        t_b2 = t_b0 + 600

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "5m"),
            [
                _make_bar(t_b0, 5899.0, 5902.0, 5898.0, 5900.0, 100.0, is_closed=True),
                _make_bar(t_b1, 5900.0, 5912.0, 5899.0, 5910.0, 120.0, is_closed=True),
                _make_bar(t_b2, 5910.0, 5999.0, 5850.0, 5999.0, 999.0, is_closed=True),
            ],
            root_symbol="MES",
        )
        m_bars = [
            _make_bar(t_b2, 5910.0, 5913.0, 5909.0, 5912.0, 20.0, is_closed=True),
            _make_bar(t_b2 + 60, 5912.0, 5915.0, 5911.0, 5914.0, 25.0, is_closed=True),
            _make_bar(t_b2 + 120, 5914.0, 5918.0, 5913.0, 5916.0, 30.0, is_closed=True),
            _make_bar(t_b2 + 180, 5916.0, 5920.0, 5915.0, 5919.0, 35.0, is_closed=True),
            # Final 1m sub-bar [t_b2 + 240, t_b2 + 300) closes at b_end > cursor.
            _make_bar(t_b2 + 240, 5919.0, 5995.0, 5918.0, 5990.0, 500.0, is_closed=True),
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            m_bars,
            root_symbol="MES",
        )

        pane_snap = {"root_symbol": "MES", "live_mode": False, "timeframe": "5m"}

        for cursor in (t_b2 + 240, t_b2 + 270):
            obc_bars = await ctx_svc._load_causal_bars_for_indicator(
                pane_snapshot=pane_snap,
                contract_id=CID_MES,
                effective_cursor=cursor,
                confirmation_timing="on_bar_close",
                limit=None,
                resample_from=None,
            )
            assert [b.time for b in obc_bars] == [t_b0, t_b1]

            intra_bars = await ctx_svc._load_causal_bars_for_indicator(
                pane_snapshot=pane_snap,
                contract_id=CID_MES,
                effective_cursor=cursor,
                confirmation_timing="intrabar",
                limit=None,
                resample_from=None,
            )
            assert [b.time for b in intra_bars] == [t_b0, t_b1, t_b2]
            partial = intra_bars[-1]
            assert partial.is_closed is False
            assert partial.open == pytest.approx(5910.0)
            assert partial.high == pytest.approx(5920.0)
            assert partial.low == pytest.approx(5909.0)
            assert partial.close == pytest.approx(5919.0)
            assert partial.volume == pytest.approx(110.0)

        # Verify end-to-end indicator persistence and zero repaint when final 1m bar mutates.
        cursor = t_b2 + 270
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor,
                    }
                ],
            },
        )
        obc_spec = {
            "spec_version": "1.0",
            "indicator_id": "obc-5m-final-subbar",
            "name": "OBC 5m Final Subbar EMA",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        val_obc = await mcp.call_tool(
            "validate_indicator",
            {"tier": "rule_spec", "rule_spec": obc_spec},
        )
        assert val_obc["isError"] is False
        obc_digest = val_obc["structuredContent"]["spec_digest"]
        prev_obc = await mcp.call_tool(
            "run_indicator_preview",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": obc_spec,
                "spec_digest": obc_digest,
            },
        )
        assert prev_obc["isError"] is False
        assert [p["time"] for p in prev_obc["structuredContent"]["lines"][0]["points"]] == [t_b1]
        app_obc = await mcp.call_tool(
            "apply_indicator",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": obc_spec,
                "spec_digest": obc_digest,
                "preview_token": prev_obc["structuredContent"]["preview_token"],
                "indicator_id": "obc-5m-final-subbar",
            },
        )
        assert app_obc["isError"] is False

        intra_spec = {
            "spec_version": "1.0",
            "indicator_id": "intra-5m-final-subbar",
            "name": "Intra 5m Final Subbar EMA",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        val_intra = await mcp.call_tool(
            "validate_indicator",
            {"tier": "rule_spec", "rule_spec": intra_spec},
        )
        assert val_intra["isError"] is False
        intra_digest = val_intra["structuredContent"]["spec_digest"]
        prev_intra = await mcp.call_tool(
            "run_indicator_preview",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": intra_spec,
                "spec_digest": intra_digest,
            },
        )
        assert prev_intra["isError"] is False
        # EMA(2): t_b1 = 5905.0; t_b2 (from m0..m3 close=5919) = 5919*(2/3) + 5905*(1/3)
        intra_pts = prev_intra["structuredContent"]["lines"][0]["points"]
        assert [p["time"] for p in intra_pts] == [t_b1, t_b2]
        assert intra_pts[1]["value"] == pytest.approx(5919.0 * (2.0 / 3.0) + 5905.0 * (1.0 / 3.0))
        app_intra = await mcp.call_tool(
            "apply_indicator",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": intra_spec,
                "spec_digest": intra_digest,
                "preview_token": prev_intra["structuredContent"]["preview_token"],
                "indicator_id": "intra-5m-final-subbar",
            },
        )
        assert app_intra["isError"] is False

        listed_before = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()

        # Mutate the final [t_b2 + 240, t_b2 + 300) 1m bar -> zero repaint for both indicators.
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            [_make_bar(t_b2 + 240, 5919.0, 6100.0, 5800.0, 6080.0, 9999.0, is_closed=True)],
            root_symbol="MES",
        )
        listed_after = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert listed_after["indicators"] == listed_before["indicators"]


@pytest.mark.asyncio
async def test_45m_resampled_final_subbar_window_causal_closed_bounds(
    tmp_path: Path,
) -> None:
    """Contract: On resampled 45m (backed by 15m) during [b_end - 900, b_end) replay cursors,
    on_bar_close excludes the incomplete 45m bar (zero repaint if final 15m mutates),
    and intrabar includes it with is_closed=False built solely from the first 2 closed 15m bars.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        ctx_svc = app.state.chart_context_service
        mcp = app.state.mcp_server

        t_b0 = int(datetime(2025, 1, 5, 18, 0, tzinfo=NY_TZ).timestamp())
        t_b1 = t_b0 + 2700
        t_b2 = t_b0 + 5400

        bars_15m = [
            # b0: [t_b0, t_b0 + 2700) -> close 5900.0
            _make_bar(t_b0, 5898.0, 5901.0, 5897.0, 5899.0, 50.0, is_closed=True),
            _make_bar(t_b0 + 900, 5899.0, 5902.0, 5898.0, 5900.0, 50.0, is_closed=True),
            _make_bar(t_b0 + 1800, 5900.0, 5903.0, 5899.0, 5900.0, 50.0, is_closed=True),
            # b1: [t_b1, t_b1 + 2700) -> close 5910.0
            _make_bar(t_b1, 5900.0, 5905.0, 5899.0, 5904.0, 60.0, is_closed=True),
            _make_bar(t_b1 + 900, 5904.0, 5908.0, 5903.0, 5907.0, 60.0, is_closed=True),
            _make_bar(t_b1 + 1800, 5907.0, 5912.0, 5906.0, 5910.0, 60.0, is_closed=True),
            # b2: [t_b2, t_b2 + 2700) -> first 2 closed 15m bars + final 15m bar closing at b_end
            _make_bar(t_b2, 5910.0, 5915.0, 5908.0, 5913.0, 40.0, is_closed=True),
            _make_bar(t_b2 + 900, 5913.0, 5918.0, 5911.0, 5916.0, 55.0, is_closed=True),
            _make_bar(t_b2 + 1800, 5916.0, 5995.0, 5915.0, 5990.0, 700.0, is_closed=True),
        ]
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"),
            bars_15m,
            root_symbol="MES",
        )

        pane_snap = {"root_symbol": "MES", "live_mode": False, "timeframe": "45m"}

        for cursor in (t_b2 + 1800, t_b2 + 2100):
            obc_bars = await ctx_svc._load_causal_bars_for_indicator(
                pane_snapshot=pane_snap,
                contract_id=CID_MES,
                effective_cursor=cursor,
                confirmation_timing="on_bar_close",
                limit=None,
                resample_from=None,
            )
            assert [b.time for b in obc_bars] == [t_b0, t_b1]

            intra_bars = await ctx_svc._load_causal_bars_for_indicator(
                pane_snapshot=pane_snap,
                contract_id=CID_MES,
                effective_cursor=cursor,
                confirmation_timing="intrabar",
                limit=None,
                resample_from=None,
            )
            assert [b.time for b in intra_bars] == [t_b0, t_b1, t_b2]
            partial = intra_bars[-1]
            assert partial.is_closed is False
            assert partial.open == pytest.approx(5910.0)
            assert partial.high == pytest.approx(5918.0)
            assert partial.low == pytest.approx(5908.0)
            assert partial.close == pytest.approx(5916.0)
            assert partial.volume == pytest.approx(95.0)

        cursor = t_b2 + 2100
        await client.put(
            "/api/agent/context",
            headers=csrf,
            json={
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "45m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor,
                    }
                ],
            },
        )
        obc_spec = {
            "spec_version": "1.0",
            "indicator_id": "obc-45m-final-subbar",
            "name": "OBC 45m Final Subbar EMA",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        val_obc = await mcp.call_tool(
            "validate_indicator",
            {"tier": "rule_spec", "rule_spec": obc_spec},
        )
        assert val_obc["isError"] is False
        obc_digest = val_obc["structuredContent"]["spec_digest"]
        prev_obc = await mcp.call_tool(
            "run_indicator_preview",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": obc_spec,
                "spec_digest": obc_digest,
            },
        )
        assert prev_obc["isError"] is False
        assert [p["time"] for p in prev_obc["structuredContent"]["lines"][0]["points"]] == [t_b1]
        app_obc = await mcp.call_tool(
            "apply_indicator",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": obc_spec,
                "spec_digest": obc_digest,
                "preview_token": prev_obc["structuredContent"]["preview_token"],
                "indicator_id": "obc-45m-final-subbar",
            },
        )
        assert app_obc["isError"] is False

        intra_spec = {
            "spec_version": "1.0",
            "indicator_id": "intra-45m-final-subbar",
            "name": "Intra 45m Final Subbar EMA",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {"kind": "ema", "period": 2},
        }
        val_intra = await mcp.call_tool(
            "validate_indicator",
            {"tier": "rule_spec", "rule_spec": intra_spec},
        )
        assert val_intra["isError"] is False
        intra_digest = val_intra["structuredContent"]["spec_digest"]
        prev_intra = await mcp.call_tool(
            "run_indicator_preview",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": intra_spec,
                "spec_digest": intra_digest,
            },
        )
        assert prev_intra["isError"] is False
        # EMA(2): t_b1 = 5905.0; t_b2 (from s0..s1 close=5916) = 5916*(2/3) + 5905*(1/3)
        intra_pts = prev_intra["structuredContent"]["lines"][0]["points"]
        assert [p["time"] for p in intra_pts] == [t_b1, t_b2]
        assert intra_pts[1]["value"] == pytest.approx(5916.0 * (2.0 / 3.0) + 5905.0 * (1.0 / 3.0))
        app_intra = await mcp.call_tool(
            "apply_indicator",
            {
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": intra_spec,
                "spec_digest": intra_digest,
                "preview_token": prev_intra["structuredContent"]["preview_token"],
                "indicator_id": "intra-45m-final-subbar",
            },
        )
        assert app_intra["isError"] is False

        listed_before = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()

        # Mutate the final [t_b2 + 1800, t_b2 + 2700) 15m bar -> zero repaint for both indicators.
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, CID_MES, "15m"),
            [_make_bar(t_b2 + 1800, 5916.0, 6100.0, 5800.0, 6080.0, 9999.0, is_closed=True)],
            root_symbol="MES",
        )
        listed_after = (
            await client.get("/api/agent/indicators", params={"pane_id": "pane-1"})
        ).json()
        assert listed_after["indicators"] == listed_before["indicators"]










