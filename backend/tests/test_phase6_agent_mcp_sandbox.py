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

from app.agent.sandbox import (
    ContainerExecutionResult,
    SandboxDisabledError,
    SandboxExecutionError,
    SandboxRunner,
    SandboxTimeoutError,
    SandboxUnavailableError,
    SandboxValidationError,
    SubprocessContainerExecutor,
)
from app.config import Settings
from app.engine.indicators import evaluate_rule_spec, validate_rule_spec
from app.engine.instruments import INSTRUMENTS, StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.main import create_app
from app.mcp.server import ALLOWED_MCP_TOOLS, McpServer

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
            bars.append(_make_bar(ts, price, price + 8.0, price + 3.0, price + 7.5, 250.0))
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
        self.removed_containers: list[str] = []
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
        try:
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
        except (SandboxTimeoutError, SandboxExecutionError):
            self.removed_containers.append(container_name)
            raise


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

    osc_bars = [
        _make_bar(
            BASE_TS + i * 300,
            5000.0 + i * 2.0,
            5003.0 + i * 2.0,
            4999.0 + i * 2.0,
            5002.0 + i * 2.0,
        )
        for i in range(25)
    ]
    rsi_res = evaluate_rule_spec(
        {
            "name": "RSI",
            "detection_rule": {"kind": "rsi", "period": 3, "overbought": 70.0, "oversold": 30.0},
        },
        osc_bars,
    )
    assert rsi_res["lines"][0]["kind"] == "rsi"
    assert len(rsi_res["lines"][0]["points"]) > 0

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
        assert len(slow_executor.removed_containers) == 1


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
        assert tool_names == list(ALLOWED_MCP_TOOLS)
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
